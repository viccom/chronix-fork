//! The built-in maintenance thread.
//!
//! A `Chronix` maintains itself: one dedicated flush thread per open database
//! drains a memtable as soon as it crosses its threshold, and every
//! [`ChronixConfig::maintenance_interval`](chronix_core::ChronixConfig::maintenance_interval)
//! runs the background passes — compaction (which materialises rollups),
//! garbage collection, retention. The embedded caller starts nothing;
//! `chronixd` starts nothing either.
//!
//! Before this thread existed, flushes were signalled to a scheduler that
//! only a caller could start — and `chronixd` never started it, so a
//! memtable grew until admission control refused writes, and stayed refused
//! until a 30-second compaction tick (backing off to four minutes when idle)
//! happened to flush it. An embedded database with no scheduler at all
//! never flushed, compacted, materialised or expired anything, whatever its
//! configuration said. "No background daemons required" meant "no
//! background work happens".
//!
//! The thread holds only a `Weak` reference, so it never keeps a database
//! alive; it takes a handle for the duration of each pass and lets go.

use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use tracing::{debug, warn};

use crate::db::{Chronix, DbInner};
use crate::error::{DbError, Result};

/// How often the thread wakes on its own when nothing signals it.
const IDLE_TICK: Duration = Duration::from_secs(1);

/// How long the flush thread waits before retrying a failed flush.
///
/// A failed flush leaves the memtable frozen and the WAL above the floor.
/// Retrying on a fixed clock is independent of `memtable_flush_threshold`:
/// memory can only stay over the threshold once it was already over, and a
/// failure during a low-rate age-triggered flush must not wait for a size
/// threshold that may never arrive.
const FLUSH_RETRY_BACKOFF: Duration = Duration::from_secs(2);

/// Clears the liveness flag however the thread leaves — return or panic.
struct AliveGuard(Arc<std::sync::atomic::AtomicBool>);

impl Drop for AliveGuard {
    fn drop(&mut self) {
        self.0.store(false, std::sync::atomic::Ordering::Release);
        metrics::gauge!("chronix_maintenance_running").set(0.0);
    }
}

/// Spawn the maintenance thread for a freshly opened database.
///
/// # Errors
///
/// Returns [`DbError::Internal`] if the operating system refuses to create the
/// thread. `Chronix::open` propagates that error instead of panicking, so an
/// embedded host can enter its fail-soft `init_failed` path.
pub(crate) fn spawn(db: &Chronix) -> Result<()> {
    let weak = Arc::downgrade(&db.inner);
    let lifecycle = Arc::clone(&db.lifecycle);
    let wake = Arc::clone(&db.maintenance_wake);
    let stop = Arc::clone(&db.stop_maintenance);
    let alive = Arc::clone(&db.maintenance_alive);
    let interval = db.config.maintenance_interval;
    alive.store(true, std::sync::atomic::Ordering::Release);
    let handle = std::thread::Builder::new()
        .name("chronix::maintenance".into())
        .spawn(move || {
            let _alive = AliveGuard(alive);
            run(&weak, &lifecycle, &wake, &stop, interval);
        })
        .map_err(|error| {
            db.maintenance_alive
                .store(false, std::sync::atomic::Ordering::Release);
            DbError::Internal(format!("spawning the maintenance thread: {error}"))
        })?;
    let _ = db.maintenance_thread_id.set(handle.thread().id());
    *db.maintenance_thread.lock() = Some(handle);
    spawn_flush(db)
}

/// Clears the flush liveness flag however the thread leaves.
struct FlushAliveGuard(Arc<std::sync::atomic::AtomicBool>);

impl Drop for FlushAliveGuard {
    fn drop(&mut self) {
        self.0.store(false, std::sync::atomic::Ordering::Release);
        metrics::gauge!("chronix_flush_running").set(0.0);
    }
}

/// Spawn the dedicated flush thread.
///
/// The maintenance thread runs compaction synchronously. A memtable that
/// crosses its threshold while compaction is in flight must still be able to
/// drain, so flush gets its own thread instead of sharing the maintenance
/// pass. `flush()` already has its own `flush_gate`, so the two threads can
/// only ever run one flush at a time.
///
/// # Errors
///
/// Returns [`DbError::Internal`] if the operating system refuses to create the
/// thread; [`spawn`] propagates the same fail-soft path.
fn spawn_flush(db: &Chronix) -> Result<()> {
    let weak = Arc::downgrade(&db.inner);
    let wake = Arc::clone(&db.flush_wake);
    let stop = Arc::clone(&db.stop_flush);
    let alive = Arc::clone(&db.flush_alive);
    let threshold = db.config.memtable_flush_threshold;
    let max_unflushed_age = db.config.max_unflushed_age;
    alive.store(true, std::sync::atomic::Ordering::Release);
    let handle = std::thread::Builder::new()
        .name("chronix::flush".into())
        .spawn(move || {
            let _alive = FlushAliveGuard(alive);
            run_flush(&weak, &wake, &stop, threshold, max_unflushed_age);
        })
        .map_err(|error| {
            db.flush_alive
                .store(false, std::sync::atomic::Ordering::Release);
            DbError::Internal(format!("spawning the flush thread: {error}"))
        })?;
    *db.flush_thread.lock() = Some(handle);
    Ok(())
}

fn run_flush(
    weak: &Weak<DbInner>,
    wake: &(parking_lot::Mutex<bool>, parking_lot::Condvar),
    stop: &std::sync::atomic::AtomicBool,
    flush_threshold: usize,
    max_unflushed_age: Option<Duration>,
) {
    let mut retry_at: Option<Instant> = None;
    let tick = max_unflushed_age.map_or(IDLE_TICK, |age| age.min(IDLE_TICK));
    loop {
        {
            let (flag, cv) = wake;
            let mut requested = flag.lock();
            if !*requested {
                cv.wait_for(&mut requested, tick);
            }
            *requested = false;
        }
        if stop.load(std::sync::atomic::Ordering::Acquire) || weak.strong_count() == 0 {
            return;
        }
        let Some(probe) = weak.upgrade() else {
            return;
        };
        let db = Chronix {
            inner: probe,
            background: true,
        };
        let now = Instant::now();
        let oldest_unflushed = db.shards.oldest_unflushed_age();
        metrics::gauge!("chronix_oldest_unflushed_wal_age_seconds")
            .set(oldest_unflushed.map_or(0.0, |age| age.as_secs_f64()));
        let over_threshold = db.shards.total_memory() > flush_threshold;
        let max_group = db
            .catalog
            .read()
            .max_segments_per_shard_measurement_for_backpressure();
        let backpressure_active = db.compaction_picker.backpressure_delay_ms(max_group) > 0;
        let aged_due = max_unflushed_age
            .is_some_and(|max_age| oldest_unflushed.is_some_and(|age| age >= max_age));
        let aged_cap_exceeded = max_unflushed_age.is_some_and(|max_age| {
            oldest_unflushed.is_some_and(|age| age >= max_age.saturating_mul(10))
        });
        let aged = aged_due && (!backpressure_active || aged_cap_exceeded);
        if aged_due && !aged {
            debug!(
                max_group,
                "flush worker: aged flush deferred by write backpressure"
            );
        }
        let should_attempt = retry_at.map_or(over_threshold || aged, |at| now >= at);
        if should_attempt {
            match db.flush() {
                Ok(results) => {
                    retry_at = None;
                    debug!(segments = results.len(), "flush worker: flushed");
                }
                Err(crate::error::DbError::Closed) => return,
                Err(error) => {
                    metrics::counter!("chronix_flush_failures_total").increment(1);
                    retry_at = Some(now + FLUSH_RETRY_BACKOFF);
                    warn!(error = %error, "flush worker: flush failed; retrying after backoff");
                }
            }
        }
    }
}

fn run(
    weak: &Weak<DbInner>,
    lifecycle: &parking_lot::Mutex<()>,
    wake: &(parking_lot::Mutex<bool>, parking_lot::Condvar),
    stop: &std::sync::atomic::AtomicBool,
    interval: Duration,
) {
    let mut last_pass = Instant::now();
    // Not `Instant::now()`: a scheduled checkpoint is wanted *at* startup as
    // well as every interval after it, because the commonest reason a
    // gateway has no recent backup is that it was restarted more often than
    // the interval.
    let mut last_checkpoint: Option<Instant> = None;
    let tick = if interval.is_zero() {
        IDLE_TICK
    } else {
        interval.min(IDLE_TICK)
    };
    loop {
        // Sleep until a writer wakes us or the tick elapses — without a
        // handle: a strong reference held here would inflate the count a
        // user's `Drop` reads.
        {
            let (flag, cv) = wake;
            let mut requested = flag.lock();
            if !*requested {
                cv.wait_for(&mut requested, tick);
            }
            *requested = false;
        }
        // Reported from the loop rather than once at spawn: `Chronix::open`
        // runs before `chronixd` installs its Prometheus recorder, so a
        // gauge set at spawn is written to no recorder at all and the metric
        // never appears — which is the failure mode this gauge exists to
        // catch, arrived at from the inside. Refreshed at most once a tick,
        // so an absence longer than that means the same as a zero.
        metrics::gauge!("chronix_maintenance_running").set(1.0);
        // The stop flag is checked *before* the lifecycle lock: a user's
        // `Drop` holds that lock while `close()` joins this thread, so a
        // check that needed the lock would spin forever.
        if stop.load(std::sync::atomic::Ordering::Acquire) || weak.strong_count() == 0 {
            return;
        }
        // Take and drop the handle under the lifecycle lock, so a user's
        // `Drop` never sees a count this handle inflated. `try_lock`, never
        // `lock`: a user closing under that lock is joining this thread.
        let Some(_lifecycle) = lifecycle.try_lock() else {
            continue;
        };
        let Some(probe) = weak.upgrade() else { return };
        if stop.load(std::sync::atomic::Ordering::Acquire) {
            return;
        }
        let db = Chronix {
            inner: probe,
            background: true,
        };

        // A panic in one pass must not end the thread and with it every
        // later flush, compaction, rollup and retention pass. `AliveGuard`
        // covers the loop leaving for any reason this does not catch.
        let closed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            one_pass(&db, &mut last_pass, &mut last_checkpoint, interval)
        }));
        match closed {
            Ok(true) => return,
            Ok(false) => {}
            Err(_) => {
                metrics::counter!("chronix_maintenance_panics_total").increment(1);
                warn!(
                    "maintenance: a pass panicked; the thread continues, but something \
                     is wrong — see the panic above"
                );
            }
        }
        // `db` drops here (inert: the maintenance handle never closes),
        // still under the lifecycle lock.
        drop(db);
    }
}

/// One maintenance pass. Returns `true` when the database has closed and the
/// thread should stop.
fn one_pass(
    db: &Chronix,
    last_pass: &mut Instant,
    last_checkpoint: &mut Option<Instant>,
    interval: Duration,
) -> bool {
    if !interval.is_zero() && last_pass.elapsed() >= interval {
        match db.compact() {
            Ok(tasks) if tasks > 0 => debug!(tasks, "maintenance: compacted"),
            Ok(_) => {}
            Err(crate::error::DbError::Closed) => return true,
            Err(e) => warn!(error = %e, "maintenance: compaction failed"),
        }
        if let Err(e) = db.gc() {
            warn!(error = %e, "maintenance: gc failed");
        }
        // After compaction, which materialises the rollups: a detector may
        // watch a rollup's target, and it should see this pass's buckets.
        #[cfg(feature = "analytics")]
        match db.advance_detectors() {
            Ok(n) if n > 0 => debug!(verdicts = n, "maintenance: detectors advanced"),
            Ok(_) => {}
            Err(crate::error::DbError::Closed) => return true,
            Err(e) => warn!(error = %e, "maintenance: detector pass failed"),
        }
        // Every configured rule, not only a global one: per-measurement
        // retention and a rollup's own retention are enforced here too.
        if db.has_retention_rules() {
            match db.enforce_configured_retention() {
                Ok(r) if r.segments_deleted > 0 => {
                    tracing::info!(
                        shards = r.shards_dropped,
                        segments = r.segments_deleted,
                        bytes = r.bytes_freed,
                        "maintenance: retention enforced"
                    );
                }
                Ok(_) => {}
                Err(crate::error::DbError::Closed) => return true,
                Err(e) => warn!(error = %e, "maintenance: retention failed"),
            }
        }
        *last_pass = Instant::now();
    }

    // Checkpoints run on their own schedule, not the maintenance interval:
    // one is seconds and the other is hours, and tying them together would
    // mean either checkpointing far too often or compacting far too rarely.
    if let Some(every) = db.config.checkpoints.interval() {
        let due = last_checkpoint.is_none_or(|t| t.elapsed() >= every);
        if due {
            *last_checkpoint = Some(Instant::now());
            match db.scheduled_checkpoint() {
                Ok(Some(path)) => {
                    tracing::info!(path = %path.display(), "maintenance: checkpoint taken");
                }
                Ok(None) => {}
                Err(crate::error::DbError::Closed) => return true,
                // Not fatal to the thread: a backup target that has gone
                // away must not stop flushing, compacting and expiring.
                // `chronix_backup_failures_total` is what an alert reads.
                Err(e) => warn!(error = %e, "maintenance: checkpoint failed"),
            }
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::time::Duration;

    use chronix_core::{ChronixConfig, FieldValue, Point, SeriesKey};
    use tempfile::TempDir;

    use crate::db::Chronix;

    fn test_point(measurement: &str, host: &str, ts: i64, value: f64) -> Point {
        let tags = BTreeMap::from([("host".to_string(), host.to_string())]);
        let fields = BTreeMap::from([("value".to_string(), FieldValue::F64(value))]);
        let key = SeriesKey::new(measurement, tags).unwrap();
        Point::new(key, fields, ts).unwrap()
    }

    fn wait_until(deadline: Duration, mut cond: impl FnMut() -> bool) -> bool {
        let end = std::time::Instant::now() + deadline;
        while std::time::Instant::now() < end {
            if cond() {
                return true;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        cond()
    }

    fn build_segment_pile(path: &std::path::Path, segments: usize) {
        let config = ChronixConfig::builder()
            .data_dir(path)
            .memtable_flush_threshold(64 * 1024 * 1024)
            .max_memtable_memory(64 * 1024 * 1024)
            .maintenance_interval(Duration::ZERO)
            .compaction_count_trigger(2)
            .max_unflushed_age(None)
            .build()
            .unwrap();
        let db = Chronix::open(config).unwrap();
        for i in 0..segments {
            db.insert(&test_point(
                "cpu",
                "srv-1",
                1_700_000_000_000_000_000 + i as i64 * 1_000_000_000,
                1.0,
            ))
            .unwrap();
            db.flush().unwrap();
        }
        assert_eq!(db.segments_of("cpu").len(), segments);
        db.close().unwrap();
    }

    /// A database that has lost its maintenance thread says so, before the
    /// memtable fills and after it.
    ///
    /// The maintenance thread no longer flushes, but losing it still stops
    /// compaction, rollup materialisation and retention, so the database has a
    /// finite write runway. Historically nothing reported that: writes were
    /// accepted until the memtable filled and then refused as
    /// `TransientOverload`, while `/ready` answered `200` throughout.
    #[test]
    fn a_database_without_its_maintenance_thread_is_not_writable() {
        let tmp = TempDir::new().unwrap();
        let config = ChronixConfig::builder()
            .data_dir(tmp.path())
            .memtable_flush_threshold(64 * 1024)
            .max_memtable_memory(64 * 1024)
            .build()
            .unwrap();
        let db = Chronix::open(config).unwrap();
        db.check_writable()
            .expect("a freshly opened database is writable");

        // Stop the thread the way its own death would.
        db.stop_maintenance
            .store(true, std::sync::atomic::Ordering::Release);
        db.wake_maintenance();
        assert!(
            wait_until(Duration::from_secs(5), || !db
                .maintenance_alive
                .load(std::sync::atomic::Ordering::Acquire)),
            "the thread clears the liveness flag as it leaves"
        );

        // Reported *before* the memtable fills, which is the point: there is
        // still time to restart.
        let err = db
            .check_writable()
            .expect_err("a database with no maintenance thread is not writable");
        assert!(
            matches!(err, crate::error::DbError::PersistentOverload { .. }),
            "expected a persistent overload, got {err}"
        );
        assert!(
            err.to_string().contains("maintenance thread"),
            "the reason names what is missing: {err}"
        );

        // …and once it fills, the refusal is persistent rather than the
        // "back off, a flush is coming" that nothing would deliver.
        let mut ts = 1_700_000_000_000_000_000i64;
        let mut saw_persistent = false;
        for round in 0..200 {
            let batch: Vec<Point> = (0..200)
                .map(|i| {
                    ts += 1_000_000;
                    test_point("cpu", &format!("h{}", round * 200 + i), ts, 1.5)
                })
                .collect();
            match db.insert_batch(&batch) {
                Ok(_) => {}
                Err(crate::error::DbError::PersistentOverload { .. }) => {
                    saw_persistent = true;
                    break;
                }
                Err(e) => panic!("expected a persistent overload, got {e}"),
            }
        }
        assert!(
            saw_persistent,
            "a full memtable with no thread to flush it is not transient"
        );
        db.close().unwrap();
    }

    /// The flush thread is a distinct failure: compaction can continue while
    /// a full memtable has nothing left to drain it. The diagnosis must name
    /// that thread, not report the still-running maintenance thread.
    #[test]
    fn a_database_without_its_flush_thread_is_not_writable() {
        let tmp = TempDir::new().unwrap();
        let db = Chronix::open(
            ChronixConfig::builder()
                .data_dir(tmp.path())
                .maintenance_interval(Duration::ZERO)
                .build()
                .unwrap(),
        )
        .unwrap();

        db.stop_flush
            .store(true, std::sync::atomic::Ordering::Release);
        db.wake_flush();
        assert!(
            wait_until(Duration::from_secs(5), || !db
                .flush_alive
                .load(std::sync::atomic::Ordering::Acquire)),
            "the flush thread clears the liveness flag as it leaves"
        );

        let err = db
            .check_writable()
            .expect_err("a database with no flush thread is not writable");
        assert!(
            err.to_string().contains("flush thread"),
            "the reason names the lost thread: {err}"
        );
        assert!(
            err.to_string().contains("cannot drain"),
            "the reason names the consequence: {err}"
        );
        db.close().unwrap();
    }

    /// A memtable over its threshold is flushed without anybody calling
    /// `flush()`.
    #[test]
    fn a_full_memtable_is_flushed_by_the_thread() {
        let tmp = TempDir::new().unwrap();
        let config = ChronixConfig::builder()
            .data_dir(tmp.path())
            .memtable_flush_threshold(4 * 1024)
            .maintenance_interval(Duration::ZERO)
            .build()
            .unwrap();
        let db = Chronix::open(config).unwrap();
        for i in 0..200u64 {
            db.insert(&test_point(
                "cpu",
                "srv-1",
                (i * 1_000_000_000) as i64,
                i as f64,
            ))
            .unwrap();
        }
        assert!(
            wait_until(Duration::from_secs(10), || {
                !db.segments_of("cpu").is_empty()
            }),
            "the dedicated flush thread should have flushed"
        );
        let plan = db
            .query()
            .measurement("cpu")
            .range(0, i64::MAX)
            .build()
            .unwrap();
        assert_eq!(db.execute(&plan).unwrap().num_rows(), 200);
        db.close().unwrap();
    }

    /// The maintenance cadence only schedules periodic passes; it is not an
    /// implicit flush deadline.
    #[test]
    fn maintenance_cadence_does_not_age_flush_a_low_rate_memtable() {
        let tmp = TempDir::new().unwrap();
        let config = ChronixConfig::builder()
            .data_dir(tmp.path())
            .memtable_flush_threshold(1024 * 1024)
            .maintenance_interval(Duration::from_millis(50))
            .max_unflushed_age(None)
            .build()
            .unwrap();
        let db = Chronix::open(config).unwrap();
        let now_ns = i64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
        )
        .unwrap();
        db.insert(&test_point("cpu", "slow-device", now_ns, 1.0))
            .unwrap();

        assert!(
            !wait_until(Duration::from_secs(2), || !db.segments_of("cpu").is_empty()),
            "only the size threshold or max_unflushed_age may flush a low-rate memtable"
        );
        db.close().unwrap();
    }

    /// Low-rate data must not wait for a size threshold it may never reach.
    ///
    /// The age trigger is independent of `maintenance_interval`: a zero
    /// maintenance interval (no periodic passes) must still flush once the
    /// configured unflushed-data age is reached.
    #[test]
    fn a_low_rate_memtable_is_flushed_on_the_age_trigger() {
        let tmp = TempDir::new().unwrap();
        let config = ChronixConfig::builder()
            .data_dir(tmp.path())
            .memtable_flush_threshold(1024 * 1024)
            .maintenance_interval(Duration::ZERO)
            .max_unflushed_age(Some(Duration::from_millis(100)))
            .build()
            .unwrap();
        let db = Chronix::open(config).unwrap();
        let now_ns = i64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
        )
        .unwrap();
        db.insert(&test_point("cpu", "slow-device", now_ns, 1.0))
            .unwrap();

        assert!(
            wait_until(Duration::from_secs(2), || {
                !db.segments_of("cpu").is_empty()
            }),
            "a point below the size threshold must reach a segment when max_unflushed_age elapses"
        );
        db.close().unwrap();
    }

    /// The age trigger yields to write backpressure, but only until its hard
    /// cap. Without the cap, a compaction backlog could keep data in the WAL
    /// forever.
    #[test]
    fn aged_flush_yields_to_backpressure_until_the_age_cap() {
        let tmp = TempDir::new().unwrap();
        build_segment_pile(tmp.path(), 20);

        let config = ChronixConfig::builder()
            .data_dir(tmp.path())
            .memtable_flush_threshold(64 * 1024 * 1024)
            .max_memtable_memory(64 * 1024 * 1024)
            .maintenance_interval(Duration::ZERO)
            .compaction_count_trigger(2)
            .max_unflushed_age(Some(Duration::from_millis(100)))
            .build()
            .unwrap();
        let db = Chronix::open(config).unwrap();
        let now_ns = i64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
        )
        .unwrap();
        db.insert(&test_point("cpu", "slow-device", now_ns, 1.0))
            .unwrap();

        std::thread::sleep(Duration::from_millis(350));
        assert_eq!(
            db.segments_of("cpu").len(),
            20,
            "aged flush must yield while the group is under backpressure"
        );
        assert!(
            db.shards.total_memory() > 0,
            "the memtable must keep the point while the aged flush is deferred"
        );
        assert!(
            wait_until(Duration::from_secs(3), || db.segments_of("cpu").len() > 20),
            "the 10x age cap must force a flush despite backpressure"
        );
        db.close().unwrap();
    }

    /// A full memtable is not a candidate for backpressure deferral: it must
    /// flush even when the group is above the heavy threshold.
    #[test]
    fn over_threshold_flush_ignores_backpressure() {
        let tmp = TempDir::new().unwrap();
        build_segment_pile(tmp.path(), 20);

        let config = ChronixConfig::builder()
            .data_dir(tmp.path())
            .memtable_flush_threshold(1024)
            .max_memtable_memory(1024 * 1024)
            .maintenance_interval(Duration::ZERO)
            .compaction_count_trigger(2)
            .max_unflushed_age(Some(Duration::from_secs(60)))
            .build()
            .unwrap();
        let db = Chronix::open(config).unwrap();
        let base = i64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
        )
        .unwrap();
        let batch: Vec<Point> = (0..200)
            .map(|i| test_point("cpu", "bulk-device", base + i, i as f64))
            .collect();
        let inserted = db.insert_batch(&batch).unwrap();
        assert!(
            inserted.is_complete(),
            "the test batch must be fully accepted"
        );

        assert!(
            wait_until(Duration::from_secs(5), || db.segments_of("cpu").len() > 20),
            "a memtable over its size threshold must flush despite backpressure"
        );
        db.close().unwrap();
    }

    /// The configured retention is enforced by the background pass.
    #[test]
    fn the_configured_retention_is_enforced_by_the_thread() {
        let tmp = TempDir::new().unwrap();
        let config = ChronixConfig::builder()
            .data_dir(tmp.path())
            .retention(Some(Duration::from_secs(3600)))
            .maintenance_interval(Duration::from_millis(50))
            .build()
            .unwrap();
        let db = Chronix::open(config).unwrap();

        // Data far in the past, so it is expired, and one recent point so
        // the out-of-order window has closed over the old shard.
        for i in 0..5u64 {
            db.insert(&test_point(
                "cpu",
                "srv-1",
                (i * 1_000_000_000) as i64,
                i as f64,
            ))
            .unwrap();
        }
        let now_ns = i64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
        )
        .unwrap();
        db.insert(&test_point("cpu", "srv-1", now_ns, 99.0))
            .unwrap();
        db.flush().unwrap();

        assert!(
            wait_until(Duration::from_secs(10), || {
                db.segments_of("cpu").len() == 1
            }),
            "the expired shard must have been dropped by the maintenance thread"
        );
        let plan = db
            .query()
            .measurement("cpu")
            .range(0, i64::MAX)
            .build()
            .unwrap();
        assert_eq!(db.execute(&plan).unwrap().num_rows(), 1);
        db.close().unwrap();
    }

    /// Compaction happens on the interval, and dropping the last handle
    /// while the thread runs closes cleanly.
    #[test]
    fn compaction_runs_on_the_interval_and_drop_is_clean() {
        let tmp = TempDir::new().unwrap();
        // Build the segments with the periodic passes off, so the count is
        // known before the thread under test gets to compact them.
        {
            let db = Chronix::open(
                ChronixConfig::builder()
                    .data_dir(tmp.path())
                    .maintenance_interval(Duration::ZERO)
                    .build()
                    .unwrap(),
            )
            .unwrap();
            for i in 0..10u64 {
                db.insert(&test_point(
                    "cpu",
                    "srv-1",
                    (i * 1_000_000_000) as i64,
                    i as f64,
                ))
                .unwrap();
                db.flush().unwrap();
            }
            db.close().unwrap();
        }
        let config = ChronixConfig::builder()
            .data_dir(tmp.path())
            .maintenance_interval(Duration::from_millis(50))
            .build()
            .unwrap();
        let db = Chronix::open(config).unwrap();
        let before = 10;
        assert!(
            wait_until(Duration::from_secs(10), || {
                db.segments_of("cpu").len() < before
            }),
            "compaction should have reduced the segment count"
        );
        let plan = db
            .query()
            .measurement("cpu")
            .range(0, i64::MAX)
            .build()
            .unwrap();
        assert_eq!(db.execute(&plan).unwrap().num_rows(), 10);
        drop(db);
        // Reopening proves the drop released the lock and left a clean state.
        let db = Chronix::open(
            ChronixConfig::builder()
                .data_dir(tmp.path())
                .build()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(db.wal_replayed_records(), 0);
        db.close().unwrap();
    }

    /// A background handle must not make the last user drop skip `close()`.
    ///
    /// The dedicated flush thread upgrades its weak reference outside the
    /// lifecycle lock, so it can hold a strong handle at the moment the last
    /// user handle drops. Testing against `Arc::strong_count` would read that
    /// transient handle and silently leak the WAL snapshot and directory
    /// lock. Hold a background handle for the whole test to make the race
    /// deterministic: only `user_handles` can distinguish it from a user.
    #[test]
    fn last_user_drop_closes_with_a_background_handle_alive() {
        let tmp = TempDir::new().unwrap();
        let path = tmp.path().to_path_buf();
        let db = Chronix::open(
            ChronixConfig::builder()
                .data_dir(&path)
                .maintenance_interval(Duration::ZERO)
                .build()
                .unwrap(),
        )
        .unwrap();
        db.insert(&test_point("cpu", "srv-1", 1_000_000_000, 1.0))
            .unwrap();

        let background = Chronix {
            inner: std::sync::Arc::clone(&db.inner),
            background: true,
        };
        drop(db);

        // close() released the directory lock and emptied the WAL. Reopening
        // would fail (or replay a record) if the background handle had made
        // Drop mistake itself for a remaining user.
        let reopened = Chronix::open(
            ChronixConfig::builder()
                .data_dir(&path)
                .maintenance_interval(Duration::ZERO)
                .build()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(reopened.wal_replayed_records(), 0);
        reopened.close().unwrap();
        drop(background);
    }
}
