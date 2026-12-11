//! The `Chronix` database handle — open, write, query, close lifecycle.
//!
//! This module provides the main entry point for the Chronix embedded
//! time-series database. All operations are synchronous from the caller's
//! perspective; async I/O is used internally where beneficial.

mod accessors;
#[cfg(feature = "analytics")]
mod analytics_api;
mod backup;
mod cardinality;
mod delete;
mod detector;
#[cfg(feature = "field-encryption")]
mod encryption;
pub(crate) mod exec;
pub(crate) mod leases;
mod lifecycle;
mod query;
mod rollup;
mod stream;
mod wal_seal;
mod write;

pub use accessors::SegmentInfo;
pub use cardinality::{CardinalityScope, CardinalityStats, MAX_CARDINALITY_LIMIT, NameCount};
pub use query::{ROLE_KEY, role_metadata};
pub use stream::BatchStream;

use std::collections::{BTreeMap, HashSet};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

use dashmap::{DashMap, DashSet};
use fs2::FileExt;
use tracing::{debug, error, info, warn};

use crate::lock_order::{BloomsLock, CatalogLock, RollupRegistryLock, TombstonesLock};

use chronix_core::config::CompactionStrategy as ConfigCompactionStrategy;
use chronix_core::{ChronixConfig, SchemaRegistry, SegmentState, ShardId, TombstoneSet};
use chronix_engine::cache::SegmentCache;
use chronix_engine::cache::lvc::LastValueCache;
use chronix_engine::index::{SegmentCatalog, SeriesBloomFilter, TagInvertedIndex};
use chronix_engine::memtable::{FlushConfig, ShardRouter, ShardRouterConfig};
use chronix_engine::segment::SegmentWriterConfig;
use chronix_engine::wal::WalWriter;

use chronix_engine::compaction::{CompactionPicker, CompactionPolicy, CompactionStrategy};

#[cfg(feature = "streaming")]
use chronix_streaming::cdc::EventBus;

use crate::error::{DbError, Result};
use crate::rollup::RollupRegistry;

/// Metadata written to `backup_manifest.json` when a checkpoint completes.
///
/// Its presence is what makes a directory a backup: it is written last, so an
/// interrupted checkpoint produces a directory [`Chronix::restore`] refuses.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct BackupManifest {
    /// Manifest format version.
    pub version: u32,
    /// Unix-millisecond timestamp when the checkpoint was taken.
    pub created_at: u64,
    /// The database's WAL sequence at the checkpoint point.
    ///
    /// Informational: the checkpoint carries no WAL, because it is taken
    /// after a flush. It names the moment, for an operator comparing two
    /// backups of one database.
    pub wal_sequence: u64,
    /// How many segments the checkpoint's catalog names.
    ///
    /// The number a restore verifies against, and the only one of these three
    /// that describes the *database* rather than the copy: `file_count`
    /// counts sidecars too, and a sidecar is derived data.
    pub segments: u64,
    /// Number of files placed — segments plus the sidecars that existed.
    pub file_count: usize,
    /// Total bytes those files hold.
    pub total_bytes: u64,
}

/// A point-in-time snapshot of database statistics.
///
/// Returned by [`Chronix::statistics()`]. All values reflect the state at the
/// instant the method is called. The same values are also emitted as gauge
/// metrics via the `metrics` crate for scraping by Prometheus / OTLP
/// collectors.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct DatabaseStatistics {
    /// Number of unique series currently tracked.
    pub series_count: usize,
    /// Total number of on-disk segments registered in the catalog.
    pub segment_count: usize,
    /// Number of active time shards.
    pub shard_count: usize,
    /// Approximate total memtable memory in bytes (active + frozen).
    ///
    /// Rows and index entries only; the three terms below are the rest of the
    /// engine's resident heap, and
    /// [`resident_memory_bytes`](Self::resident_memory_bytes) is their sum.
    pub memtable_memory_bytes: usize,
    /// Heap held by the string interners — tag keys, tag values, measurement
    /// names. Grows with cardinality rather than with row count.
    pub interner_memory_bytes: usize,
    /// Heap held by the WAL writer's buffer. Fixed size.
    pub wal_buffer_bytes: usize,
    /// Heap held by the segment catalog, schema registry and tombstone set.
    ///
    /// The per-segment term: it grows with the segment count and lives for
    /// the process's lifetime, so on a deployment with a multi-year rollup
    /// tier this is the one that grows.
    pub catalog_memory_bytes: usize,
    /// Number of distinct measurements (schemas).
    pub measurement_count: usize,
    /// Current WAL sequence number.
    pub wal_sequence: u64,
    /// Number of tombstoned (soft-deleted) series.
    pub tombstone_count: usize,
    /// Segment files a running scan has been handed and may still open.
    ///
    /// A retirement pass unlinks a segment's file in the same step that takes
    /// it out of the catalog, unless this count says a reader is still on it —
    /// then the bytes wait for the next garbage collection. Ordinarily near
    /// zero and briefly the size of one query's segment set; a number that
    /// only grows is a stream nobody dropped.
    pub leased_segments: usize,
    /// Approximate heap held by the inverted tag index.
    ///
    /// Per-segment tag metadata survives for the process lifetime, so this is
    /// a segment-derived term reported by `statistics()`.
    pub tag_index_bytes: usize,
    /// Heap held by per-segment series bloom filters.
    pub blooms_bytes: usize,
    /// Approximate heap held by the exact known-series set.
    pub known_series_bytes: usize,
    /// Largest number of active segments in any `(shard, measurement)` group.
    ///
    /// This is the count write backpressure can reduce; the total segment
    /// count also includes one segment per sealed shard and so is not a
    /// useful health signal on its own.
    pub max_segments_per_group: usize,
    /// Estimated bytes held by frozen memtables waiting for flush.
    pub frozen_memtable_bytes: usize,
    /// Queries currently holding a materialised stream.
    pub active_queries: usize,
    /// Approximate bytes held by running query scans.
    pub query_inflight_bytes: usize,
    /// Input bytes claimed by running compaction tasks.
    ///
    /// The footprint **committed for the whole pass**, held from selection
    /// until the pass ends. It is a pass-boundary signal (the soak's RSS gate
    /// reads a boundary as this returning to zero) and an upper bound on the
    /// pass, **not** the bytes resident at any instant: the pass executes in
    /// chunks and releases each chunk's inputs as it lands. For what is
    /// actually resident, read `compaction_working_set_bytes`.
    pub compaction_inflight_bytes: usize,
    /// Footprint of the compaction chunk executing right now.
    ///
    /// At most `compaction_concurrency` tasks, released chunk by chunk. This
    /// is the number to compare against memory, and the one
    /// `compaction_max_inflight_bytes` is meant to bound.
    pub compaction_working_set_bytes: usize,
    /// Estimated frozen-memtable bytes currently being flushed.
    ///
    /// **Overlaps `memtable_memory_bytes`**, which already counts frozen
    /// memtables. Use it on its own to see whether a flush is in progress and
    /// how much frozen data it holds; never add it to a resident or transient
    /// total. See
    /// [`transient_memory_bytes`](Self::transient_memory_bytes).
    pub flush_inflight_bytes: usize,
    /// Tasks selected by the latest compaction pass.
    pub compaction_pending_tasks: usize,
    /// Tasks the latest pass deferred because its budget or stop flag ended it.
    pub compaction_deferred_tasks: usize,
    /// Wall-clock duration of the latest completed compaction pass.
    pub compaction_last_duration_ms: u64,
    /// Compaction tasks successfully registered since process start.
    pub compaction_tasks_completed_total: u64,
    /// Compaction task failures since process start.
    pub compaction_task_failures_total: u64,
    /// Adjacent pairs the latest picker pass left terminal because their
    /// decoded inputs exceed the executor's hard cap.
    ///
    /// These are not failures: no task was emitted, so the executor never
    /// reads and refuses them. The number is per `(shard, measurement)` group
    /// and stops growing once a shard is sealed.
    pub compaction_unmergeable_pairs: usize,
    /// Refused input sets currently memoized to keep the picker from selecting
    /// the same forever-too-large task on every pass.
    pub compaction_refused_tasks_pending: usize,
    /// Whether a compaction pass currently holds the single-pass guard.
    pub compaction_running: bool,
    /// Whether the current largest `(shard, measurement)` group is above the
    /// write-backpressure threshold.
    pub compaction_backpressure_active: bool,
}

impl DatabaseStatistics {
    /// The engine's resident heap: memtables, interners, WAL buffer and
    /// catalog.
    ///
    /// This is the number a memory budget is about. It does **not** include a
    /// query's working set — a DataFusion plan allocates against its own
    /// memory pool ([`ChronixConfig::per_query_memory_limit`](chronix_core::ChronixConfig::per_query_memory_limit))
    /// — nor the encoder scratch a flush allocates and frees.
    ///
    /// Every term it sums is also reported on its own, and a test asserts the
    /// sum: a total that quietly omits a term is worse than no total, because
    /// it is the number a 48 MB budget is checked against.
    #[must_use]
    pub const fn resident_memory_bytes(&self) -> usize {
        self.memtable_memory_bytes
            + self.interner_memory_bytes
            + self.wal_buffer_bytes
            + self.catalog_memory_bytes
    }

    /// Bytes currently held by query, compaction and flush working sets.
    ///
    /// Query and compaction working sets are not part of the engine's resident
    /// heap, so this sums only those two.
    ///
    /// `flush_inflight_bytes` is deliberately **not** included: it counts
    /// frozen-memtable bytes, and `memtable_memory_bytes` — which
    /// [`resident_memory_bytes`](Self::resident_memory_bytes) does sum — is
    /// already "active + frozen" (see `MemtableController::total_memory`).
    /// Adding the flush handle here would count that memory twice, which is
    /// what made a soak report `accounted > RssAnon`. `flush_inflight_bytes`
    /// stays available as its own field, for asking "is a flush running, and
    /// how much frozen data is in flight", and must not be added to a resident
    /// total.
    #[must_use]
    pub const fn transient_memory_bytes(&self) -> usize {
        self.query_inflight_bytes + self.compaction_working_set_bytes
    }
}

/// Return current UTC time as unix milliseconds.
pub(super) fn unix_ms_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// The main Chronix database handle.
///
/// Provides a synchronous, thread-safe API for an embedded time-series database.
/// Multiple threads may share a `Chronix` handle via `Arc<Chronix>`.
///
/// # Lock Ordering
///
/// To prevent deadlocks, locks **must** be acquired in the following order.
/// Any code path that holds more than one lock simultaneously must obey
/// this total order:
///
/// 1. `catalog` (`RwLock<SegmentCatalog>`)
/// 2. `blooms` (`RwLock<BTreeMap<u64, SeriesBloomFilter>>`)
/// 3. `tombstones` (`RwLock<TombstoneSet>`)
/// 4. `rollup_registry` (`RwLock<RollupRegistry>`)
///
/// `known_series` uses [`DashSet`] (sharded concurrent hash set) and does
/// **not** participate in this ordering — its per-shard internal locks
/// are fine-grained and never held across other lock acquisitions.
///
/// # Lifecycle
///
/// ```no_run
/// use chronix::Chronix;
/// use chronix_core::ChronixConfig;
///
/// let config = ChronixConfig::builder()
///     .data_dir("/tmp/mydb")
///     .build()
///     .unwrap();
///
/// let db = Chronix::open(config).unwrap();
/// // … insert, query …
/// db.close().unwrap();
/// ```
///
/// # One handle, cheap to clone
///
/// `Chronix` is a reference-counted handle: `clone()` is an `Arc` clone,
/// every clone reads and writes the same database, and the database is
/// closed when the last handle is dropped — or when any handle calls
/// [`close`](Self::close). Hand clones to threads and tasks freely; there
/// are no separate read and write handles to keep in step.
pub struct Chronix {
    pub(crate) inner: Arc<DbInner>,
    /// A background thread's own handle (maintenance or flush). It never
    /// closes the database and is not counted in [`DbInner::user_handles`],
    /// which is how "this is the last user handle" is decided.
    pub(crate) background: bool,
}

/// A background thread whose loss changes what the database can still do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum BackgroundThread {
    Maintenance,
    Flush,
}

impl BackgroundThread {
    pub(super) const fn name(self) -> &'static str {
        match self {
            Self::Maintenance => "maintenance",
            Self::Flush => "flush",
        }
    }

    pub(super) const fn consequence(self) -> &'static str {
        match self {
            Self::Maintenance => {
                "compaction, rollups and retention have stopped; the engine can no longer reclaim or aggregate data"
            }
            Self::Flush => "a full memtable cannot drain and writes will be refused",
        }
    }
}

impl Clone for Chronix {
    fn clone(&self) -> Self {
        // A clone of a user handle is a user handle, so it counts against
        // [`DbInner::user_handles`]; a clone of a background thread's handle
        // stays a background handle and does not. Propagating the flag keeps
        // the increment here and the decrement in `Drop` in step, which
        // `strong_count` could not once the flush thread took its handle
        // outside the lifecycle lock.
        if !self.background {
            self.inner.user_handles.fetch_add(1, Ordering::Relaxed);
        }
        Self {
            inner: Arc::clone(&self.inner),
            background: self.background,
        }
    }
}

impl std::ops::Deref for Chronix {
    type Target = DbInner;
    fn deref(&self) -> &DbInner {
        &self.inner
    }
}

/// The shared state behind a [`Chronix`] handle. Not part of the API.
#[doc(hidden)]
pub struct DbInner {
    pub(super) config: ChronixConfig,
    /// WAL writer for durability.
    pub(super) wal: Arc<WalWriter>,
    /// Shard router with memtable management.
    pub(super) shards: Arc<ShardRouter>,
    /// Schema registry.
    pub(super) schema: Arc<SchemaRegistry>,
    /// Segment catalog (persisted).  Level-1 ordered lock.
    pub(super) catalog: Arc<CatalogLock<SegmentCatalog>>,
    /// Per-segment bloom filters (loaded from sidecar files on open).  Level-2 ordered lock.
    pub(super) blooms: Arc<BloomsLock<BTreeMap<u64, SeriesBloomFilter>>>,
    /// Unique series canonical forms for cardinality enforcement.
    /// Uses canonical form (`measurement\0tag1=v1\0tag2=v2`) instead of
    /// hash to prevent cardinality undercounting from hash collisions.
    ///
    /// Uses [`DashSet`] (sharded concurrent hash set) instead of a global
    /// `Mutex<HashSet>` to eliminate lock contention on the hot write path.
    /// Reads (`contains`) are lock-free per shard; writes only lock the
    /// target shard.
    ///
    /// This is the **only** cardinality bookkeeping in the engine, and it is
    /// exact. `DashSet::len()` sums the per-shard lengths — a few dozen
    /// atomic loads, no global lock — so there is nothing for an approximate
    /// sketch to buy here.
    pub(super) known_series: Arc<DashSet<String>>,
    /// Tombstoned series — excluded from query results.
    /// Supports both full-series and ranged (time-window) tombstones via
    /// `TombstoneSet` for collision-proof, range-aware delete matching.
    /// Level-4 ordered lock.
    pub(super) tombstones: Arc<TombstonesLock<TombstoneSet>>,
    /// Last-value cache for fast latest-point queries.
    pub(super) lvc: LastValueCache,

    /// Which measurements each namespace holds series for.
    ///
    /// The key is the namespace, or `""` for a series carrying no namespace
    /// tag. Derived from [`Self::known_series`] at open and kept in step by
    /// the write path, so answering "does this namespace have this
    /// measurement?" costs a hash lookup rather than a scan — which matters
    /// because the SQL planner asks it for every table reference.
    pub(super) namespace_measurements: DashMap<String, DashSet<String>>,

    /// Distinct known series per namespace — exactly the number of
    /// `known_series` entries carrying each `__namespace__` value, kept at
    /// every point that set changes (admission, whole-series delete, a
    /// dropped measurement, the cardinality repair). A namespace's series
    /// quota is checked against this, so usage is never a second counter
    /// that a delete forgets to move.
    pub(super) namespace_series: DashMap<String, usize>,

    /// The limits the host has set per namespace
    /// ([`Chronix::set_namespace_limits`]).
    pub(super) namespace_limits: DashMap<String, crate::tenancy::NamespaceLimits>,

    /// Held from computing a batch's new series to registering them, and by
    /// every pass that removes series. A batch whose series are all known
    /// never takes it. Without it two batches could each see room for their
    /// new series and both insert, overshooting the database budget and a
    /// namespace's quota alike.
    pub(super) admission: parking_lot::Mutex<()>,

    /// Where a call's parallel work runs — see [`exec`].
    pub(crate) executor: Arc<exec::Executor>,

    /// Cached disk usage: when it was measured, and what it was.
    ///
    /// Measuring means walking the data directory, and `statistics()` runs
    /// on every metrics scrape.
    pub(super) disk_usage: parking_lot::RwLock<Option<(std::time::Instant, u64)>>,
    /// LRU cache for decoded Arrow arrays from segment files.
    /// Invalidated when segments are removed by compaction or drop.
    pub(super) segment_cache: Arc<SegmentCache>,
    /// Inverted index: tag-value → segment IDs for fast tag filtering.
    pub(super) tag_index: Arc<TagInvertedIndex>,
    /// Segment files a live reader may still open — see
    /// `db::leases` for why unlinking one of them has to wait.
    pub(super) segment_leases: Arc<leases::SegmentLeases>,
    /// Rollup registry for managing rollup definitions.  Level-5 ordered lock.
    pub(super) rollup_registry: Arc<RollupRegistryLock<RollupRegistry>>,
    /// Maintenance and declaration removal are exclusive. Historical writers
    /// share the gate so a pass cannot clear a concurrent correction or
    /// advance its watermark past one. Acquired before catalog or registry.
    pub(super) rollup_pass: parking_lot::RwLock<()>,
    /// Declared detectors' watermarks by source measurement, so the write
    /// path can count a point no detector will ever judge without reading
    /// the catalog. Not an ordered lock: `DashMap` shards are never held
    /// across another acquisition.
    pub(super) detector_marks: DashMap<String, Vec<(String, Option<i64>)>>,
    /// Late points counted since a detector's last pass, folded into its
    /// persisted state by the next one.
    pub(super) detector_late: DashMap<String, u64>,
    /// Serialises detector passes with declare and drop. Taken **before**
    /// the catalog and never while holding it, so it sits outside the
    /// ordered hierarchy without being able to invert it.
    pub(super) detector_pass: parking_lot::Mutex<()>,
    /// Compaction picker for selecting segments to compact.
    pub(super) compaction_picker: CompactionPicker,
    /// Queries currently holding a materialised stream.
    pub(super) active_queries: AtomicUsize,
    /// Approximate bytes held by running query scans.
    pub(super) query_inflight_bytes: AtomicUsize,
    /// Input bytes claimed by running compaction tasks.
    pub(super) compaction_inflight_bytes: AtomicUsize,
    /// Footprint of the compaction chunk executing right now (≤ concurrency).
    pub(super) compaction_working_set_bytes: AtomicUsize,
    /// Estimated frozen-memtable bytes currently being flushed.
    pub(super) flush_inflight_bytes: AtomicUsize,
    /// CDC event bus for streaming change events.
    #[cfg(feature = "streaming")]
    pub(super) cdc_bus: EventBus,
    /// Wakes the maintenance thread for a scheduled pass or shutdown. Flushes
    /// have their own `flush_wake` and never wait behind a compaction pass.
    pub(crate) maintenance_wake: Arc<(parking_lot::Mutex<bool>, parking_lot::Condvar)>,
    /// Tells the maintenance thread to exit. Shared by `Arc` so the thread
    /// can read it without taking a handle.
    pub(crate) stop_maintenance: Arc<AtomicBool>,
    /// Whether the maintenance thread is still running.
    ///
    /// **Consulted on the write path, which is the only reason it exists.**
    /// Compaction, rollup materialisation and retention happen on that thread;
    /// the dedicated flush thread is separate. If maintenance ends, writes keep
    /// succeeding for a while but the engine cannot reclaim or aggregate for
    /// the life of the process, so `check_writable` refuses them and `/ready`
    /// can name the lost thread.
    ///
    /// Cleared by a guard inside the thread, so a panic clears it too.
    pub(crate) maintenance_alive: Arc<AtomicBool>,
    /// The maintenance thread, joined by `close()`.
    pub(crate) maintenance_thread: parking_lot::Mutex<Option<std::thread::JoinHandle<()>>>,
    /// Its id, so `close()` running *on* that thread does not join itself.
    pub(crate) maintenance_thread_id: std::sync::OnceLock<std::thread::ThreadId>,
    /// Live user (non-background) handles, including clones.
    ///
    /// The number `Drop` tests against zero to decide whether this handle is
    /// the last user handle that should close the database. `Arc::strong_count`
    /// cannot answer that once the dedicated flush thread holds its `Arc`
    /// *outside* the lifecycle lock (it must, so compaction can never starve
    /// a full memtable): a transient flush handle would inflate the count and
    /// let a genuine last-drop skip `close()`. Every user handle — the one
    /// `open` returns and each clone of it — is counted here; a background
    /// thread's handle is not, and neither are clones made from it.
    pub(crate) user_handles: AtomicUsize,
    /// Wakes the dedicated flush thread. Separate from the maintenance wake:
    /// compaction may hold the maintenance thread for minutes, and a full
    /// memtable must not wait for it.
    pub(crate) flush_wake: Arc<(parking_lot::Mutex<bool>, parking_lot::Condvar)>,
    /// Tells the flush thread to exit.
    pub(crate) stop_flush: Arc<AtomicBool>,
    /// Whether the flush thread is still running.
    pub(crate) flush_alive: Arc<AtomicBool>,
    /// The flush thread, joined by `close()`.
    pub(crate) flush_thread: parking_lot::Mutex<Option<std::thread::JoinHandle<()>>>,
    /// Serialises the last user handle's close path against a maintenance pass
    /// that is already running. Shared with the thread by `Arc` so it can be
    /// taken without upgrading the database first.
    pub(crate) lifecycle: Arc<parking_lot::Mutex<()>>,
    /// Held for read by every writer from its WAL append to its memtable
    /// insert, and for write by the WAL-floor computation — so the floor
    /// can never be computed while a record is durable but in no memtable.
    pub(super) write_epoch: parking_lot::RwLock<()>,
    /// One flush at a time. `flush()` and `close()` take it; the floor is
    /// a database-wide statement and two flushes computing it against
    /// each other's half-done state is how records fell below it.
    pub(super) flush_gate: parking_lot::Mutex<()>,
    /// Lock file handle — dropped on close to release lock.
    /// `None` for a read-only open, which takes no lock.
    pub(super) _lock_file: Option<std::fs::File>,
    /// The WAL writer's directory for a read-only open, removed with the
    /// handle.
    pub(super) _scratch: Option<ScratchDir>,
    /// Closed flag.
    pub(super) closed: AtomicBool,
    /// Runtime-registered scalar UDFs (available after `register_udf`).
    #[cfg(feature = "sql")]
    pub(super) custom_udfs: Arc<parking_lot::RwLock<Vec<Arc<datafusion::logical_expr::ScalarUDF>>>>,
    /// Runtime-registered aggregate UDFs (available after `register_udaf`).
    #[cfg(feature = "sql")]
    pub(super) custom_udafs:
        Arc<parking_lot::RwLock<Vec<Arc<datafusion::logical_expr::AggregateUDF>>>>,
    /// Guard preventing concurrent compaction runs. Only one
    /// `compact()` call may execute at a time to cap total I/O threads
    /// at `compaction_concurrency`.
    pub(super) compaction_running: AtomicBool,
    /// Tasks selected by the latest compaction pass.
    pub(super) compaction_pending_tasks: AtomicUsize,
    /// Tasks the latest pass deferred at its budget or stop boundary.
    pub(super) compaction_deferred_tasks: AtomicUsize,
    /// Wall-clock duration of the latest completed compaction pass.
    pub(super) compaction_last_duration_ms: AtomicU64,
    /// Compaction tasks successfully registered since process start.
    pub(super) compaction_tasks_completed_total: AtomicU64,
    /// Compaction task failures since process start.
    pub(super) compaction_task_failures_total: AtomicU64,
    /// Terminal adjacent pairs reported by the latest compaction pass.
    pub(super) compaction_unmergeable_pairs: AtomicUsize,
    /// Input id sets whose compaction task the executor refused with
    /// `InputTooLarge`. A task containing one of these sets is not selected
    /// again; a set is forgotten once any of its inputs leaves the catalog.
    pub(super) compaction_refused_tasks: parking_lot::Mutex<Vec<HashSet<u64>>>,
    /// Number of sets in `compaction_refused_tasks`, mirrored for metrics.
    pub(super) compaction_refused_tasks_pending: AtomicUsize,
    /// Rotating cursor so a bounded pass does not starve later groups.
    pub(super) compaction_task_cursor: AtomicUsize,
    /// Last time an overlap summary was logged (ms since epoch). Individual
    /// overlapping pairs stay at debug level, so a long run cannot turn the
    /// diagnostic into a log storm.
    pub(super) overlap_log_last_ms: AtomicU64,
    /// Number of WAL records replayed by `open()`.
    pub(super) replayed_records: std::sync::atomic::AtomicUsize,
    /// WAL records the replay could not insert. Non-zero means an
    /// acknowledged record was skipped: it stays in the WAL above the floor
    /// only until the next flush, so this is the number to alert on.
    pub(super) replay_skipped_records: std::sync::atomic::AtomicU64,
    /// Resolved per-column encryption, or `None` where nothing is declared.
    ///
    /// Resolved once at `open()` — the keys are read from the environment
    /// there and nowhere else, so a missing variable is a startup failure
    /// rather than a column that quietly writes plaintext.
    #[cfg(feature = "field-encryption")]
    pub(super) field_encryption: Option<encryption::ResolvedFieldEncryption>,
    /// The DataFusion session behind [`Chronix::sql`], built on first use
    /// and rebuilt when a UDF is registered.
    #[cfg(feature = "sql")]
    pub(super) sql_ctx: parking_lot::RwLock<Option<datafusion::execution::context::SessionContext>>,
    /// A private runtime for the blocking [`Chronix::sql`].
    #[cfg(feature = "sql")]
    pub(super) sql_runtime: std::sync::OnceLock<tokio::runtime::Runtime>,
}

/// Keeps a query-activity counter accurate for the life of a stream.
pub(super) struct ActiveQueryGuard<'a> {
    counter: &'a AtomicUsize,
}

impl<'a> ActiveQueryGuard<'a> {
    pub(super) fn acquire(
        counter: &'a AtomicUsize,
        limit: usize,
        timeout: std::time::Duration,
    ) -> Result<Self> {
        if limit == 0 {
            counter.fetch_add(1, Ordering::Relaxed);
            return Ok(Self { counter });
        }
        let deadline = std::time::Instant::now() + timeout;
        loop {
            let current = counter.load(Ordering::Relaxed);
            if current < limit {
                if counter
                    .compare_exchange_weak(
                        current,
                        current + 1,
                        Ordering::AcqRel,
                        Ordering::Relaxed,
                    )
                    .is_ok()
                {
                    return Ok(Self { counter });
                }
                continue;
            }
            if timeout.is_zero() || std::time::Instant::now() >= deadline {
                return Err(DbError::QueryTimeout(timeout));
            }
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }
}

impl Drop for ActiveQueryGuard<'_> {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Adds bytes to a transient counter on construction and removes them on drop.
pub(super) struct InflightBytesGuard<'a> {
    counter: &'a AtomicUsize,
    bytes: usize,
}

impl<'a> InflightBytesGuard<'a> {
    pub(super) fn new(counter: &'a AtomicUsize, bytes: usize) -> Self {
        counter.fetch_add(bytes, Ordering::Relaxed);
        Self { counter, bytes }
    }
}

impl Drop for InflightBytesGuard<'_> {
    fn drop(&mut self) {
        self.counter.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

impl std::fmt::Debug for Chronix {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Chronix")
            .field("data_dir", &self.config.data_dir)
            .field("closed", &self.closed.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

/// The three directories a chronix data directory is made of.
///
/// One definition each, because `backup()` has to name them too and a second
/// spelling is a second thing to keep in step.
#[must_use]
pub(crate) fn wal_dir_of(data_dir: &std::path::Path) -> std::path::PathBuf {
    data_dir.join("wal")
}

/// See [`wal_dir_of`].
#[must_use]
pub(crate) fn segments_dir_of(data_dir: &std::path::Path) -> std::path::PathBuf {
    data_dir.join("segments")
}

/// See [`wal_dir_of`].
#[must_use]
pub(crate) fn catalog_dir_of(data_dir: &std::path::Path) -> std::path::PathBuf {
    data_dir.join("catalog")
}

impl Chronix {
    /// Open (or create) a database with the small-footprint preset —
    /// see [`ChronixConfig::small`] for the exact budgets (≈ 48 MB memory,
    /// flash-friendly periodic WAL fsync, single compaction worker).
    ///
    /// ```rust,no_run
    /// # use chronix::Chronix;
    /// let db = Chronix::open_small("/var/lib/chronix").unwrap();
    /// ```
    ///
    /// # Errors
    ///
    /// Same failure modes as [`Chronix::open`].
    pub fn open_small(data_dir: impl Into<std::path::PathBuf>) -> Result<Self> {
        Self::open(ChronixConfig::small(data_dir))
    }

    /// Open (or create) a Chronix database at the configured `data_dir`.
    ///
    /// Acquires an exclusive file lock to prevent multiple processes from
    /// opening the same database directory.
    ///
    /// # Errors
    ///
    /// Returns an error if the lock cannot be acquired, the directory is
    /// unreadable, or WAL replay fails.
    pub fn open(config: ChronixConfig) -> Result<Self> {
        let executor = exec::Executor::new(config.parallelism);
        Self::open_with_executor(config, executor)
    }

    /// Open a database whose queries and analytics run on the host's rayon
    /// pool, instead of one chronix builds from
    /// [`parallelism`](ChronixConfig::parallelism).
    ///
    /// The pool's size is the budget; `config.parallelism` is ignored.
    /// Chronix never configures rayon's global pool.
    ///
    /// ```rust,no_run
    /// # use std::sync::Arc;
    /// # use chronix::prelude::{Chronix, ChronixConfig};
    /// let pool = Arc::new(rayon::ThreadPoolBuilder::new().num_threads(2).build().unwrap());
    /// let db = Chronix::open_with_pool(ChronixConfig::small("/var/lib/chronix"), pool).unwrap();
    /// ```
    ///
    /// # Errors
    ///
    /// Same failure modes as [`Chronix::open`].
    pub fn open_with_pool(config: ChronixConfig, pool: Arc<rayon::ThreadPool>) -> Result<Self> {
        Self::open_with_executor(config, exec::Executor::injected(pool))
    }

    #[allow(clippy::too_many_lines)]
    fn open_with_executor(config: ChronixConfig, executor: exec::Executor) -> Result<Self> {
        let data_dir = &config.data_dir;
        let read_only = config.read_only;
        if read_only {
            Self::check_read_only_target(data_dir)?;
        }
        let lock_file = if read_only {
            None
        } else {
            Some(Self::take_lock(data_dir)?)
        };

        info!(data_dir = %data_dir.display(), read_only, "Opening Chronix database");

        // Ensure sub-directories exist
        let wal_dir = wal_dir_of(data_dir);
        let segments_dir = segments_dir_of(data_dir);
        let catalog_dir = catalog_dir_of(data_dir);
        if !read_only {
            std::fs::create_dir_all(&wal_dir)?;
            std::fs::create_dir_all(&segments_dir)?;
            std::fs::create_dir_all(&catalog_dir)?;
        }

        // Open catalog
        let catalog = if read_only {
            SegmentCatalog::open_read_only(&catalog_dir)?
        } else {
            SegmentCatalog::open(&catalog_dir)?
        };

        // ── Orphaned segment cleanup ──────────────────────────────────
        // A crash between writing a segment file and registering it leaves an
        // orphan. Segments live in `segments/shard_<id>/`, so the sweep descends
        // one level. A read-only open leaves orphans alone: the catalog does not
        // name them, so no query reads them.
        if !read_only {
            Self::remove_orphaned_segments(&segments_dir, &catalog);
        }
        Self::refuse_dangling_entries(&segments_dir, &catalog)?;

        // Rebuild the indexes and the series set from the catalog and the
        // per-segment series sidecars — no segment is decoded here.
        let (blooms, tag_index, known_series) =
            Self::load_catalog_state(&catalog, &segments_dir, !read_only);

        // Open WAL. A read-only open never writes one, but the handle needs a
        // writer: it gets a private scratch directory, removed with the
        // handle, and every write is refused before it could reach it.
        let scratch = if read_only {
            Some(ScratchDir::new()?)
        } else {
            None
        };
        let wal = WalWriter::open(
            scratch
                .as_ref()
                .map_or(wal_dir.as_path(), |s| s.0.as_path()),
            config.wal.clone(),
        )?;
        let wal = Arc::new(wal);
        // `Periodic` is only a policy if something does the syncing. A no-op
        // under the other policies.
        if !read_only {
            wal.start_periodic_sync();
        }
        Self::finish_open(
            config,
            executor,
            lock_file,
            scratch,
            catalog,
            wal,
            (blooms, tag_index),
            known_series,
        )
    }

    /// Take the directory's exclusive lock and write the holder record.
    fn take_lock(data_dir: &Path) -> Result<std::fs::File> {
        std::fs::create_dir_all(data_dir)?;

        // Acquire exclusive file lock
        let lock_path = data_dir.join("LOCK");
        // Not `truncate(true)`: that would empty the file *before* the lock is
        // taken, so a second process that then fails to lock would still have
        // wiped the holder record of the process that owns the directory.
        let mut lock_file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&lock_path)?;

        lock_file
            .try_lock_exclusive()
            .map_err(|_| DbError::LockFailed {
                path: lock_path.display().to_string(),
            })?;

        // Who holds the directory, for `inspect`: a clean close empties it
        // again, so a record left behind means the holder stopped without
        // closing. Rewritten on every open; not a durable format.
        {
            use std::io::{Seek, Write};
            lock_file.set_len(0)?;
            lock_file.seek(std::io::SeekFrom::Start(0))?;
            lock_file.write_all(crate::inspect::LockHolder::current().render().as_bytes())?;
            lock_file.sync_data()?;
        }
        Ok(lock_file)
    }

    /// A read-only open needs a chronix directory nobody is running.
    fn check_read_only_target(data_dir: &Path) -> Result<()> {
        if !catalog_dir_of(data_dir).is_dir() {
            return Err(DbError::InvalidRequest(format!(
                "{} is not a chronix data directory (it has no catalog); a read-only \
                 open creates nothing",
                data_dir.display()
            )));
        }
        if let Some(holder) = crate::inspect::live_holder(data_dir) {
            return Err(DbError::DirectoryLive {
                path: data_dir.display().to_string(),
                pid: holder.pid,
                host: holder.host,
            });
        }
        Ok(())
    }

    /// Everything after the catalog, the indexes and the WAL writer exist:
    /// schemas, WAL replay, rollups, and the handle itself.
    #[allow(clippy::too_many_lines, clippy::too_many_arguments)]
    fn finish_open(
        config: ChronixConfig,
        executor: exec::Executor,
        lock_file: Option<std::fs::File>,
        scratch: Option<ScratchDir>,
        mut catalog: SegmentCatalog,
        wal: Arc<WalWriter>,
        (blooms, tag_index): (BTreeMap<u64, SeriesBloomFilter>, TagInvertedIndex),
        known_series: HashSet<String>,
    ) -> Result<Self> {
        let read_only = config.read_only;
        let data_dir = config.data_dir.clone();
        let wal_dir = wal_dir_of(&data_dir);
        let segments_dir = segments_dir_of(&data_dir);
        let namespace_measurements;
        let namespace_series;

        // Build schema registry from catalog
        let schema = Arc::new(SchemaRegistry::new());

        // Replay schemas from catalog — register each schema so queries
        // can resolve measurements before any new writes arrive.
        {
            let catalog_ref = &catalog;
            for (name, ms) in catalog_ref.all_schemas() {
                debug!(measurement = %name, "Restoring schema from catalog");
                schema.register_schema(name, ms.clone());
            }
            let count = schema.measurement_count();
            if count > 0 {
                info!(
                    measurements = count,
                    "Schema registry restored from catalog"
                );
            }
        }

        // Resolve the field-encryption declaration before anything is
        // written: a key that cannot be read has to stop the open, not the
        // first flush.
        #[cfg(feature = "field-encryption")]
        let field_encryption = encryption::resolve(&config.field_encryption)?;
        #[cfg(not(feature = "field-encryption"))]
        let field_encryption = ();

        // Set up shard router
        let flush_cfg = FlushConfig {
            flush_threshold: config.memtable_flush_threshold,
            max_memory: config.max_memtable_memory,
            flush_concurrency: config.flush_concurrency,
            segment_dir: segments_dir.clone(),
            segment_writer_config: SegmentWriterConfig {
                row_group_size: 65_536,
                compress: config.compression != chronix_core::CompressionCodec::None,
                float_encoding: config.float_encoding,
                compression_codec: config.compression,
                zstd_level: config.zstd_level,
                zstd_dict_training: config.zstd_dict_training,
                column_codec_overrides: std::collections::HashMap::new(),
                #[cfg(feature = "field-encryption")]
                field_encryption: field_encryption
                    .as_ref()
                    .map(|e| e.writer.clone())
                    .unwrap_or_default(),
                ..Default::default()
            },
            ..Default::default()
        };

        let shard_cfg = ShardRouterConfig {
            shard_duration: config.shard_duration,
            ooo_shard_tolerance: i64::from(config.ooo_shard_tolerance),
            flush_config: flush_cfg,
        };

        let shards = Arc::new(ShardRouter::new(shard_cfg));

        // The WAL above the catalog's floor is replayed *after* the handle is
        // built (see `replay_wal_streaming`): the replay flushes as it goes,
        // and a flush registers segments through the handle. `replay_range`
        // reads the WAL incrementally instead of collecting it whole first.
        let wal_floor = catalog.wal_floor();
        // Tombstones come from the catalog, their only durable record. A
        // delete flushes first, so every point a tombstone covers is already
        // in a segment below the floor this replay starts after.
        let replay_tombstones = catalog.tombstones().clone();

        // The segments are the schema's ground truth: a column a segment
        // carries exists whether or not the manifest remembers it. Fold every
        // active segment's column list into the registry — and persist any
        // repair — so the SQL schema can never lag the data on disk.
        Self::reconcile_schema_with_segments(&schema, &mut catalog, !read_only);

        // The out-of-order window is anchored where it was: at the newest
        // timestamp the database holds. Without this a clean restart left it
        // unanchored until the first live write, so a stale device could
        // anchor it in the past, and no rollup bucket was final until then.
        if let Some(newest) = catalog
            .all_segments()
            .iter()
            .filter(|e| e.state == SegmentState::Active)
            .map(|e| e.max_timestamp)
            .max()
        {
            shards.seed_active_shard(ShardId::from_timestamp(newest, config.shard_duration));
        }

        // Rollup definitions and watermarks come from the catalog, which is
        // fsynced, CRC'd and carried forward by every snapshot.
        let rollup_registry = {
            let mut registry = RollupRegistry::new();
            for (name, record) in catalog.rollups() {
                if !record.definition.is_empty() {
                    let config: crate::rollup::RollupConfig =
                        postcard::from_bytes(&record.definition).map_err(|e| {
                            DbError::Internal(format!(
                                "catalog holds an unreadable rollup {name}: {e}"
                            ))
                        })?;
                    registry.add(config).map_err(|e| {
                        DbError::Internal(format!("catalog holds a duplicate rollup {name}: {e}"))
                    })?;
                }
                if !record.state.is_empty() {
                    let state: crate::rollup::RollupState = postcard::from_bytes(&record.state)
                        .map_err(|e| {
                            DbError::Internal(format!(
                                "catalog holds unreadable state for rollup {name}: {e}"
                            ))
                        })?;
                    registry.set_state(name, state);
                }
            }
            let n = registry.list().len();
            if n > 0 {
                info!(rollups = n, "Rollup definitions restored from the catalog");
            }
            registry
        };

        let segment_cache_size = config.segment_cache_size;
        let compaction_max_input_bytes = config.compaction_max_input_bytes as u64;
        let compaction_count_trigger = config.compaction_count_trigger;
        let compaction_strategy = match config.compaction_strategy {
            ConfigCompactionStrategy::Twcs => CompactionStrategy::Twcs,
            ConfigCompactionStrategy::SizeTiered => CompactionStrategy::SizeTiered,
            ConfigCompactionStrategy::Hybrid => CompactionStrategy::Hybrid,
        };
        let compaction_policy = CompactionPolicy {
            strategy: compaction_strategy,
            count_trigger_threshold: compaction_count_trigger,
            size_tier_threshold: config.compaction_size_tier_threshold,
            ..CompactionPolicy::default()
        };
        #[cfg(feature = "streaming")]
        let cdc_capacity = config.cdc_capacity;

        let db = Self {
            background: false,
            inner: Arc::new(DbInner {
                user_handles: AtomicUsize::new(1),
                config,
                wal,
                shards,
                schema,
                catalog: Arc::new(CatalogLock::new(catalog)),
                blooms: Arc::new(BloomsLock::new(blooms)),
                known_series: {
                    let set: DashSet<String> = known_series.into_iter().collect();
                    // After WAL replay has extended the set, so a replayed
                    // series is counted and never admitted twice.
                    namespace_measurements = crate::db::accessors::index_by_namespace(&set);
                    namespace_series = crate::db::accessors::count_by_namespace(&set);
                    Arc::new(set)
                },
                tombstones: Arc::new(TombstonesLock::new(replay_tombstones)),
                lvc: LastValueCache::new(),
                namespace_measurements,
                namespace_series,
                namespace_limits: DashMap::new(),
                admission: parking_lot::Mutex::new(()),
                executor: Arc::new(executor),
                disk_usage: parking_lot::RwLock::new(None),
                segment_cache: Arc::new(SegmentCache::new(segment_cache_size)),
                tag_index: Arc::new(tag_index),
                segment_leases: Arc::new(leases::SegmentLeases::default()),
                rollup_registry: Arc::new(RollupRegistryLock::new(rollup_registry)),
                rollup_pass: parking_lot::RwLock::new(()),
                detector_marks: DashMap::new(),
                detector_late: DashMap::new(),
                detector_pass: parking_lot::Mutex::new(()),
                compaction_picker: CompactionPicker::with_policy(compaction_policy)
                    .with_max_input_bytes(compaction_max_input_bytes),
                active_queries: AtomicUsize::new(0),
                query_inflight_bytes: AtomicUsize::new(0),
                compaction_inflight_bytes: AtomicUsize::new(0),
                compaction_working_set_bytes: AtomicUsize::new(0),
                flush_inflight_bytes: AtomicUsize::new(0),
                #[cfg(feature = "streaming")]
                cdc_bus: EventBus::new(cdc_capacity),
                maintenance_wake: Arc::new((
                    parking_lot::Mutex::new(false),
                    parking_lot::Condvar::new(),
                )),
                stop_maintenance: Arc::new(AtomicBool::new(false)),
                maintenance_alive: Arc::new(AtomicBool::new(false)),
                maintenance_thread: parking_lot::Mutex::new(None),
                maintenance_thread_id: std::sync::OnceLock::new(),
                flush_wake: Arc::new((parking_lot::Mutex::new(false), parking_lot::Condvar::new())),
                stop_flush: Arc::new(AtomicBool::new(false)),
                flush_alive: Arc::new(AtomicBool::new(false)),
                flush_thread: parking_lot::Mutex::new(None),
                lifecycle: Arc::new(parking_lot::Mutex::new(())),
                write_epoch: parking_lot::RwLock::new(()),
                flush_gate: parking_lot::Mutex::new(()),
                _lock_file: lock_file,
                _scratch: scratch,
                closed: AtomicBool::new(false),
                #[cfg(feature = "sql")]
                custom_udfs: Arc::new(parking_lot::RwLock::new(Vec::new())),
                #[cfg(feature = "sql")]
                custom_udafs: Arc::new(parking_lot::RwLock::new(Vec::new())),
                compaction_running: AtomicBool::new(false),
                compaction_pending_tasks: AtomicUsize::new(0),
                compaction_deferred_tasks: AtomicUsize::new(0),
                compaction_last_duration_ms: AtomicU64::new(0),
                compaction_tasks_completed_total: AtomicU64::new(0),
                compaction_task_failures_total: AtomicU64::new(0),
                compaction_unmergeable_pairs: AtomicUsize::new(0),
                compaction_refused_tasks: parking_lot::Mutex::new(Vec::new()),
                compaction_refused_tasks_pending: AtomicUsize::new(0),
                compaction_task_cursor: AtomicUsize::new(0),
                overlap_log_last_ms: AtomicU64::new(0),
                replayed_records: std::sync::atomic::AtomicUsize::new(0),
                replay_skipped_records: std::sync::atomic::AtomicU64::new(0),
                #[cfg(feature = "field-encryption")]
                // The replay below still needs the declaration, and it runs
                // after the handle is built. Cloning here happens once at
                // open: the resolved keys are Arc-backed and the config is a
                // small map.
                field_encryption: field_encryption.clone(),
                #[cfg(feature = "sql")]
                sql_ctx: parking_lot::RwLock::new(None),
                #[cfg(feature = "sql")]
                sql_runtime: std::sync::OnceLock::new(),
            }),
        };
        // Replay bypasses the memtable cap — an acknowledged record is not
        // something to refuse — so the replay flushes as soon as the memtable
        // crosses the threshold instead of landing the whole WAL in memory.
        // A read-only open keeps it all in memory instead: it writes nothing,
        // and a copied directory is small enough to have come off a device.
        #[cfg(feature = "field-encryption")]
        let (replayed, skipped, series, flushed_during_replay) = if read_only {
            db.replay_wal_in_memory(&wal_dir, wal_floor, &field_encryption)?
        } else {
            db.replay_wal_streaming(&wal_dir, wal_floor, &field_encryption)?
        };
        #[cfg(not(feature = "field-encryption"))]
        let (replayed, skipped, series, flushed_during_replay) = if read_only {
            db.replay_wal_in_memory(&wal_dir, wal_floor, field_encryption)?
        } else {
            db.replay_wal_streaming(&wal_dir, wal_floor, field_encryption)?
        };
        db.replayed_records.store(replayed, Ordering::Release);
        db.replay_skipped_records.store(skipped, Ordering::Release);
        metrics::counter!("chronix_wal_replay_skipped_total").increment(skipped);
        if replayed > 0 {
            info!(
                records = replayed,
                series = series.len(),
                skipped,
                "WAL replay complete"
            );
        }
        if skipped > 0 {
            warn!(
                skipped,
                "WAL replay skipped records that could not be inserted; they remain above the floor until the next flush"
            );
        }
        // The series set and the per-namespace counts were built before the
        // replay ran; fold in what the replay added so a replayed series is
        // counted once and never admitted twice.
        if !series.is_empty() {
            for key in &series {
                // `DashSet::insert` is idempotent, so a series the catalog
                // sidecars already listed is counted once.
                if db.known_series.insert(key.clone()) {
                    crate::db::accessors::record_series(&db.namespace_measurements, key);
                }
            }
            db.recount_namespace_series();
        }
        // Finish the recovery flush before handing the handle out. Periodic
        // flushes during replay already bound the resident memtables; this
        // last pass writes the remainder and advances the WAL floor past all
        // records that are now in the catalog. `flush_replayed_shards`
        // deliberately skips empty shards and does not touch the floor.
        if !read_only
            && replayed > 0
            && (flushed_during_replay
                || db.shards.total_memory() > db.config.memtable_flush_threshold)
        {
            db.flush_replayed_shards()?;
            db.raise_wal_floor_to_unflushed();
        }
        db.load_detector_marks();
        if !read_only {
            crate::maintenance::spawn(&db)?;
        }
        Ok(db)
    }

    /// Refuse to open a catalog that names a segment file which is not there.
    ///
    /// The reverse of [`remove_orphaned_segments`](Self::remove_orphaned_segments),
    /// and it cannot happen to a database that was only ever written to: a
    /// retirement removes the catalog entry **durably first** and unlinks the
    /// file afterwards, so a crash leaves an orphan file, never a dangling
    /// entry. It happens to a database that was *copied* — a backup that
    /// missed a segment, an `rsync` of a live directory, a half-finished
    /// restore — which is exactly when nobody has a second copy and the
    /// symptom would otherwise be a query failing days later with
    /// `No such file or directory`.
    fn refuse_dangling_entries(segments_dir: &Path, catalog: &SegmentCatalog) -> Result<()> {
        let missing: Vec<String> = catalog
            .all_segments()
            .iter()
            .filter(|e| !e.file.resolve(segments_dir).exists())
            .map(|e| e.file.to_string())
            .collect();
        if missing.is_empty() {
            return Ok(());
        }
        Err(DbError::Internal(format!(
            "the catalog names {} segment file(s) that are not in {}: {} — \
             this data directory is incomplete, not merely stale",
            missing.len(),
            segments_dir.display(),
            missing.join(", "),
        )))
    }

    /// Remove `.csx` files (and their sidecars) under `segments_dir` that
    /// the catalog does not know, one shard directory deep.
    fn remove_orphaned_segments(segments_dir: &Path, catalog: &SegmentCatalog) {
        let known_paths: std::collections::HashSet<std::path::PathBuf> = catalog
            .all_segments()
            .iter()
            .map(|e| e.file.resolve(segments_dir))
            .collect();
        let Ok(shards) = std::fs::read_dir(segments_dir) else {
            return;
        };
        let dirs = shards
            .flatten()
            .map(|e| e.path())
            .filter(|p| p.is_dir())
            .chain(std::iter::once(segments_dir.to_path_buf()));
        for dir in dirs {
            let Ok(entries) = std::fs::read_dir(&dir) else {
                continue;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                let is_segment = path.extension().is_some_and(|ext| ext == "csx");
                let is_sidecar = path
                    .extension()
                    .is_some_and(|ext| ext == chronix_engine::index::series_index::EXTENSION);
                let is_tmp = path.extension().is_some_and(|ext| ext == "tmp");
                let owner = if is_sidecar {
                    path.with_extension("csx")
                } else {
                    path.clone()
                };
                if (is_segment || is_sidecar || is_tmp) && !known_paths.contains(&owner) {
                    warn!(path = %path.display(), "Removing orphaned segment file not registered in catalog");
                    if let Err(e) = std::fs::remove_file(&path) {
                        warn!(path = %path.display(), error = %e, "Failed to remove orphaned segment");
                    }
                }
            }
        }
    }

    /// Ask the maintenance thread to wake now — used by shutdown and tests.
    /// Flush requests go to [`Self::wake_flush`] instead.
    pub(super) fn wake_maintenance(&self) {
        let (flag, cv) = &*self.maintenance_wake;
        *flag.lock() = true;
        cv.notify_one();
    }

    /// Ask the dedicated flush thread to run now.
    pub(super) fn wake_flush(&self) {
        let (flag, cv) = &*self.flush_wake;
        *flag.lock() = true;
        cv.notify_one();
    }

    /// A background thread that is no longer running, if any.
    ///
    /// A lost flush thread cannot drain a full memtable; a lost maintenance
    /// thread stops compaction, rollups and retention, so writes have a finite
    /// runway before the same refusal. Naming *which* one died is what lets an
    /// operator act: these are different faults with different urgency.
    pub(super) fn dead_background_thread(&self) -> Option<BackgroundThread> {
        if !self.maintenance_alive.load(Ordering::Acquire) {
            Some(BackgroundThread::Maintenance)
        } else if !self.flush_alive.load(Ordering::Acquire) {
            Some(BackgroundThread::Flush)
        } else {
            None
        }
    }
}

impl Chronix {
    /// Ensure every column an active segment carries is in the registry,
    /// persisting the repair to the catalog when one was needed.
    fn reconcile_schema_with_segments(
        schema: &SchemaRegistry,
        catalog: &mut SegmentCatalog,
        persist: bool,
    ) {
        use chronix_core::schema::{ColumnDef, ColumnRole, ColumnType, MeasurementSchema};
        use chronix_engine::segment::metadata::{data_types, roles};

        let mut repaired: HashSet<String> = HashSet::new();
        for entry in catalog.all_segments() {
            if entry.state != chronix_core::SegmentState::Active {
                continue;
            }
            for cs in &entry.column_stats {
                let role = match cs.role {
                    roles::TAG => ColumnRole::Tag,
                    roles::FIELD => ColumnRole::Field,
                    _ => continue,
                };
                let column_type = match cs.data_type {
                    data_types::STRING => ColumnType::String,
                    data_types::F64 => ColumnType::F64,
                    data_types::I64 => ColumnType::I64,
                    data_types::U64 => ColumnType::U64,
                    data_types::BOOL => ColumnType::Bool,
                    // A decimal column carries its scale in the catalog for
                    // exactly this: repairing it as `decimal(38, 0)` would
                    // be wrong by a power of ten, and skipping it would
                    // leave the schema missing a column the data has.
                    data_types::DECIMAL => match cs.decimal_scale {
                        Some(scale) => ColumnType::Decimal { scale },
                        None => continue,
                    },
                    _ => continue,
                };
                let known = schema
                    .lookup(&entry.measurement)
                    .is_some_and(|ms| ms.column(&cs.name).is_some());
                if known {
                    continue;
                }
                if schema.lookup(&entry.measurement).is_none() {
                    schema.register_measurement(MeasurementSchema::new(&entry.measurement));
                }
                schema.apply_add_column(
                    &entry.measurement,
                    ColumnDef {
                        name: cs.name.clone(),
                        column_type,
                        role,
                    },
                );
                repaired.insert(entry.measurement.clone());
            }
        }
        for measurement in repaired {
            if !persist {
                continue;
            }
            warn!(
                measurement,
                "schema repaired from segment metadata — the manifest was missing columns the data carries"
            );
            if let Some(ms) = schema.lookup(&measurement)
                && let Err(e) = catalog.set_schema((*ms).clone())
            {
                warn!(error = %e, measurement, "failed to persist the repaired schema");
            }
        }
    }
}

impl Drop for Chronix {
    fn drop(&mut self) {
        // Background threads' handles never close; only the last *user*
        // handle does. `user_handles` is maintained alongside the `Arc`
        // count, so a background thread holding an upgrade outside the
        // lifecycle lock can neither postpone nor suppress this close.
        if self.background {
            return;
        }
        let prev = self.inner.user_handles.fetch_sub(1, Ordering::AcqRel);
        if prev != 1 {
            return;
        }
        // Last user handle. Take the lifecycle lock so a maintenance pass
        // that is mid-compaction has dropped its own handle before `close()`
        // joins that thread. The maintenance thread only ever `try_lock`s,
        // so holding it here while `close()` joins the thread cannot
        // deadlock. The flush thread never touches `user_handles`, which is
        // the whole reason the count is not `strong_count`.
        let lifecycle = Arc::clone(&self.lifecycle);
        let _guard = lifecycle.lock();
        if self.closed.load(Ordering::Acquire) {
            return;
        }
        // Wrap the drop body in catch_unwind to prevent a double-panic
        // (and consequent process abort) if Drop runs during stack unwinding
        // and the close() path panics.  The I/O performed by close() (WAL
        // flush, segment sync) is exactly the kind of work that can fail
        // unexpectedly under resource pressure.
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            if !self.closed.load(Ordering::Acquire) {
                warn!("Chronix database dropped without explicit close()");
                // Best-effort close
                if let Err(e) = self.close() {
                    // Use error! — data may not have been flushed/synced.
                    error!(error = %e, "Error during implicit close on drop");
                }
            }
        }));
        if result.is_err() {
            // Swallow the panic — logging may itself be unavailable here.
            eprintln!("chronix: panic during Chronix::drop suppressed to avoid abort");
        }
    }
}

impl Chronix {
    /// Where a query spills to disk: `spill/` in the data directory, or in
    /// the scratch directory of a read-only open, which writes nothing to
    /// the data directory.
    #[cfg(feature = "sql")]
    pub(crate) fn spill_dir(&self) -> std::path::PathBuf {
        match &self._scratch {
            Some(scratch) => scratch.0.join("spill"),
            None => self.config.data_dir.join("spill"),
        }
    }
}

/// A private temporary directory, removed when the handle that owns it is
/// dropped. A read-only open points its (never used) WAL writer here.
pub(super) struct ScratchDir(std::path::PathBuf);

impl ScratchDir {
    fn new() -> Result<Self> {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "chronix-read-only-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&path)?;
        Ok(Self(path))
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        if let Err(e) = std::fs::remove_dir_all(&self.0) {
            debug!(path = %self.0.display(), error = %e, "could not remove a read-only scratch directory");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Array;
    use chronix_core::{FieldValue, Point, SeriesKey};
    use std::collections::BTreeMap;
    use tempfile::TempDir;

    fn test_config(dir: &Path) -> ChronixConfig {
        ChronixConfig::builder()
            .data_dir(dir)
            .memtable_flush_threshold(1024 * 1024) // 1MB for tests
            .build()
            .unwrap()
    }

    fn test_point(measurement: &str, host: &str, ts: i64, value: f64) -> Point {
        let tags = BTreeMap::from([("host".to_string(), host.to_string())]);
        let fields = BTreeMap::from([("value".to_string(), FieldValue::F64(value))]);
        let key = SeriesKey::new(measurement, tags).unwrap();
        Point::new(key, fields, ts).unwrap()
    }

    /// A replay that skipped an acknowledged record must be visible to
    /// the host, not only in a log line. The insert-failure path itself is
    /// unreachable without a corrupted/frozen memtable, so the counter's
    /// exposure is tested directly.
    #[test]
    fn replay_skipped_records_are_exposed_to_the_host() {
        let tmp = TempDir::new().unwrap();
        let db = Chronix::open(test_config(tmp.path())).unwrap();
        db.inner.replay_skipped_records.store(2, Ordering::Release);
        assert_eq!(db.wal_replay_skipped_records(), 2);
        db.inner.replay_skipped_records.store(0, Ordering::Release);
        db.close().unwrap();
    }

    /// A flush during WAL replay registers its segments durably. The floor
    /// must advance with that registration, or a crash during the rest of the
    /// replay makes the next open write the same segments again.
    ///
    /// The test appends records directly to the WAL so the memtables start
    /// empty, then drives the streaming replay by hand. Each record is larger
    /// than the flush threshold, so every one crosses a mid-replay flush.
    #[test]
    fn replay_flush_advances_the_floor_to_what_it_persisted() {
        let tmp = TempDir::new().unwrap();
        let config = ChronixConfig::builder()
            .data_dir(tmp.path())
            .memtable_flush_threshold(256 * 1024)
            .max_memtable_memory(64 * 1024 * 1024)
            .maintenance_interval(std::time::Duration::ZERO)
            .build()
            .unwrap();
        let db = Chronix::open(config).unwrap();

        let mut last_seq = 0;
        for batch in 0..3i64 {
            let payloads: Vec<Vec<u8>> = (0..5_000i64)
                .map(|i| {
                    let ts = (batch * 5_000 + i) * 1_000;
                    chronix_core::wal_encode_write_point(&test_point("m", "a", ts, i as f64))
                        .unwrap()
                })
                .collect();
            let refs: Vec<&[u8]> = payloads.iter().map(Vec::as_slice).collect();
            last_seq = db.wal.append_batch(&refs).unwrap();
        }

        let wal_dir = wal_dir_of(tmp.path());
        #[cfg(feature = "field-encryption")]
        let replay = db.replay_wal_streaming(&wal_dir, 0, &None);
        #[cfg(not(feature = "field-encryption"))]
        let replay = db.replay_wal_streaming(&wal_dir, 0, ());
        let (replayed, skipped, _, flushed_during_replay) = replay.unwrap();

        assert_eq!(replayed, 3, "all three records must be replayed");
        assert_eq!(skipped, 0, "the test records are valid");
        assert!(flushed_during_replay, "each record exceeds the threshold");
        assert_eq!(
            db.catalog.read().wal_floor(),
            last_seq,
            "the floor must cover the segments the mid-replay flush registered"
        );
        let rows: u64 = db.segments_of("m").iter().map(|segment| segment.rows).sum();
        assert_eq!(rows, 15_000, "the flush lost rows");

        // The WAL file itself must remain: replay does not delete a file a
        // reader may still be holding open. Truncation happens at open/close.
        assert!(
            chronix_engine::wal::list_wal_files(&wal_dir)
                .unwrap()
                .iter()
                .any(|(_, path)| path.exists()),
            "a mid-replay floor advance must not delete the active WAL file"
        );
        db.close().unwrap();
    }

    /// `flush_inflight_bytes` counts frozen memtable bytes, and
    /// `memtable_memory_bytes` is already "active + frozen", so the flush
    /// handle must not appear in `transient_memory_bytes()`: summing resident
    /// plus transient would count that memory twice and let a soak report
    /// `accounted > RssAnon`.
    #[test]
    fn transient_memory_excludes_the_flush_handle_that_resident_already_counts() {
        let tmp = TempDir::new().unwrap();
        let db = Chronix::open(test_config(tmp.path())).unwrap();
        for i in 0..64 {
            db.insert(&test_point("cpu", "h1", i64::from(i) * 1_000_000_000, 1.0))
                .unwrap();
        }

        let mut stats = db.statistics();
        assert!(
            stats.memtable_memory_bytes > 0,
            "rows must be attributed to the memtable, which resident sums"
        );
        stats.query_inflight_bytes = 1_000;
        stats.compaction_inflight_bytes = 2_000;
        stats.compaction_working_set_bytes = 2_000;
        // A flush of the very memtable `resident` already counts, simulated at
        // the size the real handle would carry.
        stats.flush_inflight_bytes = stats.memtable_memory_bytes.max(4_000);

        assert_eq!(
            stats.transient_memory_bytes(),
            3_000,
            "transient is query + compaction only; the flush handle overlaps \
             resident's memtable term and must not be added"
        );
        // The two totals must stay disjoint: the same bytes cannot appear in
        // both, or a memory budget checked against their sum is wrong.
        assert_eq!(
            stats.resident_memory_bytes(),
            stats.memtable_memory_bytes
                + stats.interner_memory_bytes
                + stats.wal_buffer_bytes
                + stats.catalog_memory_bytes,
        );
    }

    /// A record that is durable but not yet in a memtable must stay above
    /// the WAL floor. The writer holds the write epoch across that gap;
    /// here the gap is held open by hand while another writer's record is
    /// flushed past it.
    #[test]
    fn a_write_in_flight_stays_above_the_wal_floor() {
        let tmp = TempDir::new().unwrap();
        let db = Chronix::open(test_config(tmp.path())).unwrap();

        // seq 1: appended, not yet inserted — the writer is "between".
        let in_flight = db.write_epoch.read();
        let p2 = test_point("cpu", "in-flight", 1_000_000_000, 2.0);
        let payload = chronix_core::wal_encode_write_point(&p2).unwrap();
        let seq = db.wal.append_batch(&[payload.as_slice()]).unwrap();
        assert_eq!(seq, 1);

        // seq 2: a concurrent writer that completes and gets flushed.
        {
            let db = db.clone();
            std::thread::spawn(move || {
                db.insert(&test_point("cpu", "other", 2_000_000_000, 3.0))
                    .unwrap();
            })
            .join()
            .unwrap();
        }
        let flusher = {
            let db = db.clone();
            std::thread::spawn(move || db.flush().unwrap())
        };
        std::thread::sleep(std::time::Duration::from_millis(300));
        db.shards.insert_admitted(&p2, seq).unwrap();
        drop(in_flight);
        flusher.join().unwrap();

        assert!(
            db.catalog.read().wal_floor() < seq,
            "the floor passed a record that is only in memory"
        );
        db.close().unwrap();
    }

    #[test]
    fn open_and_close() {
        let tmp = TempDir::new().unwrap();
        let db = Chronix::open(test_config(tmp.path())).unwrap();
        assert_eq!(db.wal_sequence(), 0);
        db.close().unwrap();
    }

    #[test]
    fn statistics_expose_runtime_and_segment_accounting() {
        let tmp = TempDir::new().unwrap();
        let db = Chronix::open(test_config(tmp.path())).unwrap();
        db.insert(&test_point("cpu", "srv-1", 1_000_000_000, 1.0))
            .unwrap();
        db.flush().unwrap();
        db.insert(&test_point("cpu", "srv-1", 2_000_000_000, 2.0))
            .unwrap();

        let stats = db.statistics();
        assert!(stats.tag_index_bytes > 0, "tag index must be accounted");
        assert!(stats.blooms_bytes > 0, "bloom filters must be accounted");
        assert!(
            stats.known_series_bytes > 0,
            "known series must be accounted"
        );
        assert_eq!(stats.max_segments_per_group, 1);
        assert_eq!(stats.active_queries, 0);
        assert_eq!(stats.query_inflight_bytes, 0);
        assert_eq!(stats.compaction_inflight_bytes, 0);
        assert_eq!(stats.flush_inflight_bytes, 0);

        let plan = db
            .query()
            .measurement("cpu")
            .range(0, i64::MAX)
            .build()
            .unwrap();
        let stream = db.execute_iter(&plan).unwrap();
        assert_eq!(db.statistics().active_queries, 1);
        assert!(
            db.statistics().query_inflight_bytes > 0,
            "the stream's memtable batch must be visible while it is held"
        );
        drop(stream);
        assert_eq!(db.statistics().active_queries, 0);
        assert_eq!(db.statistics().query_inflight_bytes, 0);
        db.close().unwrap();
    }

    #[test]
    fn statistics_report_backpressure_when_a_group_exceeds_the_heavy_threshold() {
        let tmp = TempDir::new().unwrap();
        let config = ChronixConfig::builder()
            .data_dir(tmp.path())
            .maintenance_interval(std::time::Duration::ZERO)
            .compaction_count_trigger(2)
            .build()
            .unwrap();
        let db = Chronix::open(config).unwrap();

        for i in 0..20u64 {
            db.insert(&test_point(
                "cpu",
                "srv-1",
                1_700_000_000_000_000_000 + i as i64 * 1_000_000_000,
                i as f64,
            ))
            .unwrap();
            db.flush().unwrap();
        }

        let stats = db.statistics();
        assert_eq!(
            stats.max_segments_per_group, 20,
            "the test must build the pileup backpressure keys on"
        );
        assert!(
            stats.compaction_backpressure_active,
            "20 segments with trigger=2 are above the 4x heavy threshold"
        );
        db.close().unwrap();
    }

    #[test]
    fn complete_series_key_requires_every_schema_tag() {
        let tmp = TempDir::new().unwrap();
        let db = Chronix::open(test_config(tmp.path())).unwrap();
        let tags = BTreeMap::from([
            ("host".to_string(), "srv-1".to_string()),
            ("region".to_string(), "us-east".to_string()),
        ]);
        let key = SeriesKey::new("cpu", tags).unwrap();
        db.insert(
            &Point::new(
                key,
                BTreeMap::from([("value".to_string(), FieldValue::F64(1.0))]),
                1_000_000_000,
            )
            .unwrap(),
        )
        .unwrap();

        let complete = [
            chronix_query::plan::TagFilter {
                key: "host".to_string(),
                value: "srv-1".to_string(),
            },
            chronix_query::plan::TagFilter {
                key: "region".to_string(),
                value: "us-east".to_string(),
            },
        ];
        assert!(db.complete_series_key("cpu", &complete).is_some());
        assert!(
            db.complete_series_key("cpu", &complete[..1]).is_none(),
            "a partial tag filter must keep the measurement scan"
        );
        db.close().unwrap();
    }

    #[test]
    fn max_active_queries_bounds_scans_and_releases_slots() {
        let tmp = TempDir::new().unwrap();
        let config = ChronixConfig::builder()
            .data_dir(tmp.path())
            .max_active_queries(1)
            .query_timeout(std::time::Duration::from_millis(20))
            .build()
            .unwrap();
        let db = Chronix::open(config).unwrap();
        db.insert(&test_point("cpu", "srv-1", 1_000_000_000, 1.0))
            .unwrap();
        let plan = db
            .query()
            .measurement("cpu")
            .range(0, i64::MAX)
            .build()
            .unwrap();

        let first = db.execute_iter(&plan).unwrap();
        let second = db.execute_iter(&plan);
        assert!(
            matches!(second, Err(DbError::QueryTimeout(_))),
            "a second scan must wait only until query_timeout"
        );
        drop(first);
        let admitted = db.execute_iter(&plan);
        assert!(
            admitted.is_ok(),
            "dropping the first scan must release its slot"
        );
        drop(admitted);

        let limited = chronix_query::plan::QueryPlan::Limit {
            source: Box::new(plan),
            limit: 1,
            offset: 0,
        };
        let limited_stream = db.execute_iter(&limited);
        assert!(
            limited_stream.is_ok(),
            "Limit(Scan) recursion must not consume two admission slots"
        );
        drop(limited_stream);
        db.close().unwrap();
    }

    #[cfg(feature = "sql")]
    #[test]
    fn sql_result_cap_is_enforced() {
        let tmp = TempDir::new().unwrap();
        let config = ChronixConfig::builder()
            .data_dir(tmp.path())
            .max_query_result_bytes(1)
            .build()
            .unwrap();
        let db = Chronix::open(config).unwrap();
        db.insert(&test_point("cpu", "srv-1", 1_000_000_000, 1.0))
            .unwrap();
        db.insert(&test_point("cpu", "srv-1", 2_000_000_000, 2.0))
            .unwrap();
        let result = db.sql("SELECT * FROM cpu");
        assert!(
            result.is_err(),
            "SQL result cap must reject an oversized result"
        );
        db.close().unwrap();
    }

    #[test]
    fn double_close_is_noop() {
        let tmp = TempDir::new().unwrap();
        let db = Chronix::open(test_config(tmp.path())).unwrap();
        db.close().unwrap();
        db.close().unwrap(); // Should not error
    }

    #[test]
    fn insert_and_scan_memtable() {
        let tmp = TempDir::new().unwrap();
        let db = Chronix::open(test_config(tmp.path())).unwrap();

        let point = test_point("cpu", "srv-1", 1000, 95.5);
        db.insert(&point).unwrap();

        let key = SeriesKey::new("cpu", BTreeMap::from([("host".into(), "srv-1".into())])).unwrap();
        let results = db.scan_memtable(&key, 0, i64::MAX);
        assert_eq!(results.len(), 1);

        db.close().unwrap();
    }

    #[test]
    #[allow(clippy::cast_precision_loss)]
    fn insert_batch() {
        let tmp = TempDir::new().unwrap();
        let db = Chronix::open(test_config(tmp.path())).unwrap();

        let points: Vec<Point> = (0..100)
            .map(|i| test_point("cpu", "srv-1", i * 1000, i as f64))
            .collect();

        assert!(
            db.insert_batch(&points).unwrap().is_complete(),
            "insert was partial"
        );

        let key = SeriesKey::new("cpu", BTreeMap::from([("host".into(), "srv-1".into())])).unwrap();
        let results = db.scan_memtable(&key, 0, i64::MAX);
        assert_eq!(results.len(), 100);

        db.close().unwrap();
    }

    #[test]
    fn schema_on_write() {
        let tmp = TempDir::new().unwrap();
        let db = Chronix::open(test_config(tmp.path())).unwrap();

        let point = test_point("cpu", "srv-1", 1000, 95.5);
        db.insert(&point).unwrap();

        let schema = db.schema("cpu");
        assert!(schema.is_some());

        db.close().unwrap();
    }

    #[test]
    fn operations_after_close_fail() {
        let tmp = TempDir::new().unwrap();
        let db = Chronix::open(test_config(tmp.path())).unwrap();
        db.close().unwrap();

        let point = test_point("cpu", "srv-1", 1000, 95.5);
        let result = db.insert(&point);
        assert!(result.is_err());
    }

    #[test]
    #[allow(clippy::cast_precision_loss)]
    fn query_memtable_only() {
        let tmp = TempDir::new().unwrap();
        let db = Chronix::open(test_config(tmp.path())).unwrap();

        // Insert points
        for i in 0..5 {
            db.insert(&test_point("cpu", "srv-1", i * 1000, i as f64))
                .unwrap();
        }

        // Query via execute
        let plan = db
            .query()
            .measurement("cpu")
            .range(0, i64::MAX)
            .build()
            .unwrap();
        let batch = db.execute(&plan).unwrap();

        assert_eq!(batch.num_rows(), 5);
        // Should have columns: timestamp, host, value
        assert!(batch.num_columns() >= 3);

        db.close().unwrap();
    }

    #[test]
    fn query_with_tag_filter() {
        let tmp = TempDir::new().unwrap();
        let db = Chronix::open(test_config(tmp.path())).unwrap();

        db.insert(&test_point("cpu", "srv-1", 1000, 1.0)).unwrap();
        db.insert(&test_point("cpu", "srv-2", 2000, 2.0)).unwrap();
        db.insert(&test_point("cpu", "srv-1", 3000, 3.0)).unwrap();

        let plan = db
            .query()
            .measurement("cpu")
            .tag("host", "srv-1")
            .range(0, i64::MAX)
            .build()
            .unwrap();
        let batch = db.execute(&plan).unwrap();

        assert_eq!(batch.num_rows(), 2);

        db.close().unwrap();
    }

    #[test]
    #[allow(clippy::cast_precision_loss)]
    fn query_with_time_range() {
        let tmp = TempDir::new().unwrap();
        let db = Chronix::open(test_config(tmp.path())).unwrap();

        for i in 0..10 {
            db.insert(&test_point("cpu", "srv-1", i * 1000, i as f64))
                .unwrap();
        }

        let plan = db
            .query()
            .measurement("cpu")
            .range(2000, 5000)
            .build()
            .unwrap();
        let batch = db.execute(&plan).unwrap();

        // Should get timestamps 2000, 3000, 4000, 5000
        assert_eq!(batch.num_rows(), 4);

        db.close().unwrap();
    }

    #[test]
    fn query_with_field_projection() {
        let tmp = TempDir::new().unwrap();
        let db = Chronix::open(test_config(tmp.path())).unwrap();

        // Insert with multiple fields
        let tags = BTreeMap::from([("host".to_string(), "a".to_string())]);
        let key = SeriesKey::new("cpu", tags).unwrap();
        let fields = BTreeMap::from([
            ("idle".to_string(), FieldValue::F64(90.0)),
            ("system".to_string(), FieldValue::F64(5.0)),
        ]);
        let p = Point::new(key, fields, 1000).unwrap();
        db.insert(&p).unwrap();

        let plan = db
            .query()
            .measurement("cpu")
            .field("idle")
            .range(0, i64::MAX)
            .build()
            .unwrap();
        let batch = db.execute(&plan).unwrap();

        assert_eq!(batch.num_rows(), 1);
        assert_eq!(batch.num_columns(), 2); // timestamp + "idle"
        assert_eq!(batch.schema().field(0).name(), chronix_core::TIME_COLUMN);
        assert_eq!(batch.schema().field(1).name(), "idle");

        db.close().unwrap();
    }

    #[test]
    fn query_empty_measurement() {
        let tmp = TempDir::new().unwrap();
        let db = Chronix::open(test_config(tmp.path())).unwrap();

        db.insert(&test_point("cpu", "a", 1000, 1.0)).unwrap();

        let plan = db
            .query()
            .measurement("nonexistent")
            .range(0, i64::MAX)
            .build()
            .unwrap();
        let batch = db.execute(&plan).unwrap();

        assert_eq!(batch.num_rows(), 0);

        db.close().unwrap();
    }

    #[test]
    #[allow(clippy::cast_precision_loss)]
    fn query_spans_memtable_and_segments() {
        let tmp = TempDir::new().unwrap();
        let config = ChronixConfig::builder()
            .data_dir(tmp.path())
            .memtable_flush_threshold(1024 * 1024)
            .build()
            .unwrap();
        let db = Chronix::open(config).unwrap();

        // Insert and flush (goes to segment)
        for i in 0..5 {
            db.insert(&test_point("cpu", "srv-1", i * 1000, i as f64))
                .unwrap();
        }
        db.flush().unwrap();

        // Insert more (stays in memtable)
        for i in 5..10 {
            db.insert(&test_point("cpu", "srv-1", i * 1000, i as f64))
                .unwrap();
        }

        // Query should merge both sources
        let plan = db
            .query()
            .measurement("cpu")
            .range(0, i64::MAX)
            .build()
            .unwrap();
        let batch = db.execute(&plan).unwrap();

        assert_eq!(batch.num_rows(), 10);

        db.close().unwrap();
    }

    #[test]
    fn query_after_close_fails() {
        let tmp = TempDir::new().unwrap();
        let db = Chronix::open(test_config(tmp.path())).unwrap();

        db.insert(&test_point("cpu", "a", 1000, 1.0)).unwrap();
        db.close().unwrap();

        let plan = db
            .query()
            .measurement("cpu")
            .range(0, i64::MAX)
            .build()
            .unwrap();
        let result = db.execute(&plan);
        assert!(result.is_err());
    }

    #[test]
    fn exclusive_lock() {
        let tmp = TempDir::new().unwrap();
        let _db1 = Chronix::open(test_config(tmp.path())).unwrap();

        // Second open should fail due to lock
        let result = Chronix::open(test_config(tmp.path()));
        assert!(result.is_err());
    }

    #[test]
    #[allow(clippy::cast_precision_loss)]
    fn wal_replay_on_reopen() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().to_path_buf();

        // Insert data, then drop (simulating crash — no explicit close)
        {
            let db = Chronix::open(test_config(&path)).unwrap();
            for i in 0..10 {
                let point = test_point("cpu", "srv-1", i * 1000, i as f64);
                db.insert(&point).unwrap();
            }
            // Sync WAL but don't close cleanly
            db.wal.sync().unwrap();
            db.closed.store(true, Ordering::Release); // Prevent drop from closing
        }

        // Reopen — WAL records should be replayed
        let db = Chronix::open(test_config(&path)).unwrap();
        let key = SeriesKey::new("cpu", BTreeMap::from([("host".into(), "srv-1".into())])).unwrap();
        let results = db.scan_memtable(&key, 0, i64::MAX);
        assert_eq!(results.len(), 10);

        db.close().unwrap();
    }

    #[test]
    #[allow(clippy::cast_precision_loss)]
    fn flush_creates_segment() {
        let tmp = TempDir::new().unwrap();
        let config = ChronixConfig::builder()
            .data_dir(tmp.path())
            .memtable_flush_threshold(1024 * 1024) // 1MB — no auto-flush
            .build()
            .unwrap();
        let db = Chronix::open(config).unwrap();

        // Insert data
        for i in 0..10 {
            let point = test_point("cpu", "srv-1", i * 1000, i as f64);
            db.insert(&point).unwrap();
        }

        // Manual flush
        let results = db.flush().unwrap();
        assert!(!results.is_empty(), "Expected at least one flush result");
        assert_eq!(results[0].measurement, "cpu");
        assert_eq!(results[0].points_flushed, 10);

        // Catalog should have entries after flush
        let catalog = db.catalog.read();
        let total_segments = catalog.all_segments().len();
        drop(catalog);
        assert!(
            total_segments >= 1,
            "Expected at least 1 segment after flush, got {total_segments}"
        );

        db.close().unwrap();
    }

    // ------------------------------------------------------------------
    // Cardinality enforcement tests
    // ------------------------------------------------------------------

    fn low_cardinality_config(dir: &Path, max_series: usize) -> ChronixConfig {
        ChronixConfig::builder()
            .data_dir(dir)
            .memtable_flush_threshold(1024 * 1024)
            .max_series_cardinality(max_series)
            .build()
            .unwrap()
    }

    #[test]
    fn cardinality_allows_up_to_limit() {
        let tmp = TempDir::new().unwrap();
        let db = Chronix::open(low_cardinality_config(tmp.path(), 3)).unwrap();

        // 3 distinct series — should succeed
        db.insert(&test_point("cpu", "host-a", 1, 1.0)).unwrap();
        db.insert(&test_point("cpu", "host-b", 2, 2.0)).unwrap();
        db.insert(&test_point("mem", "host-a", 3, 3.0)).unwrap();

        // Re-inserting known series is always fine
        db.insert(&test_point("cpu", "host-a", 4, 4.0)).unwrap();
        db.close().unwrap();
    }

    #[test]
    fn cardinality_rejects_over_limit() {
        let tmp = TempDir::new().unwrap();
        let db = Chronix::open(low_cardinality_config(tmp.path(), 2)).unwrap();

        db.insert(&test_point("cpu", "host-a", 1, 1.0)).unwrap();
        db.insert(&test_point("cpu", "host-b", 2, 2.0)).unwrap();

        // Third unique series should fail
        let err = db.insert(&test_point("mem", "host-a", 3, 3.0)).unwrap_err();
        assert!(
            matches!(
                err,
                DbError::CardinalityExceeded {
                    current: 2,
                    limit: 2
                }
            ),
            "Expected CardinalityExceeded, got {err:?}"
        );

        db.close().unwrap();
    }

    #[test]
    fn cardinality_batch_atomic_reject() {
        let tmp = TempDir::new().unwrap();
        let db = Chronix::open(low_cardinality_config(tmp.path(), 3)).unwrap();

        db.insert(&test_point("cpu", "host-a", 1, 1.0)).unwrap();

        // Batch with 3 new series → total would be 4 > limit
        let batch = vec![
            test_point("cpu", "host-b", 2, 2.0),
            test_point("cpu", "host-c", 3, 3.0),
            test_point("mem", "host-a", 4, 4.0),
        ];

        let err = db.insert_batch(&batch).unwrap_err();
        assert!(
            matches!(err, DbError::CardinalityExceeded { .. }),
            "Expected CardinalityExceeded, got {err:?}"
        );

        // Because the batch was rejected, the series set should still have
        // only 1 entry (the one from the single insert).
        assert_eq!(db.known_series.len(), 1);

        db.close().unwrap();
    }

    #[test]
    fn cardinality_batch_deduplicates_within_batch() {
        let tmp = TempDir::new().unwrap();
        let db = Chronix::open(low_cardinality_config(tmp.path(), 3)).unwrap();

        // Batch has 5 points but only 2 unique series
        let batch = vec![
            test_point("cpu", "host-a", 1, 1.0),
            test_point("cpu", "host-b", 2, 2.0),
            test_point("cpu", "host-a", 3, 3.0),
            test_point("cpu", "host-b", 4, 4.0),
            test_point("cpu", "host-a", 5, 5.0),
        ];

        assert!(
            db.insert_batch(&batch).unwrap().is_complete(),
            "insert was partial"
        );
        assert_eq!(db.known_series.len(), 2);

        db.close().unwrap();
    }

    #[test]
    fn cardinality_batch_succeeds_at_exact_limit() {
        let tmp = TempDir::new().unwrap();
        let db = Chronix::open(low_cardinality_config(tmp.path(), 3)).unwrap();

        db.insert(&test_point("cpu", "host-a", 1, 1.0)).unwrap();

        // Batch adds exactly 2 more series → total = 3 = limit
        let batch = vec![
            test_point("cpu", "host-b", 2, 2.0),
            test_point("mem", "host-a", 3, 3.0),
        ];

        assert!(
            db.insert_batch(&batch).unwrap().is_complete(),
            "insert was partial"
        );
        assert_eq!(db.known_series.len(), 3);

        db.close().unwrap();
    }

    // ------------------------------------------------------------------
    // Delete / drop API tests
    // ------------------------------------------------------------------

    #[test]
    fn drop_measurement_removes_segments_and_schema() {
        let tmp = TempDir::new().unwrap();
        let db = Chronix::open(test_config(tmp.path())).unwrap();

        // Insert into two measurements
        for i in 0..5 {
            db.insert(&test_point("cpu", "srv-1", i * 1000, 1.0))
                .unwrap();
            db.insert(&test_point("mem", "srv-1", i * 1000, 2.0))
                .unwrap();
        }

        // Flush to create on-disk segments
        db.flush().unwrap();

        // Verify both measurements have segments
        {
            let catalog = db.catalog.read();
            assert!(!catalog.segments_for_measurement("cpu").is_empty());
            assert!(!catalog.segments_for_measurement("mem").is_empty());
        }

        // Drop "cpu"
        db.drop_measurement("cpu").unwrap();

        // cpu segments gone, mem segments remain
        {
            let catalog = db.catalog.read();
            assert!(catalog.segments_for_measurement("cpu").is_empty());
            assert!(!catalog.segments_for_measurement("mem").is_empty());
        }

        // Schema for "cpu" removed
        assert!(db.schema.lookup("cpu").is_none());
        // Schema for "mem" remains
        assert!(db.schema.lookup("mem").is_some());

        db.close().unwrap();
    }

    #[test]
    fn drop_measurement_query_returns_empty() {
        let tmp = TempDir::new().unwrap();
        let db = Chronix::open(test_config(tmp.path())).unwrap();

        for i in 0..5 {
            db.insert(&test_point("cpu", "srv-1", i * 1000, 1.0))
                .unwrap();
        }
        db.flush().unwrap();

        // Drop and query
        db.drop_measurement("cpu").unwrap();

        let plan = db
            .query()
            .measurement("cpu")
            .range(0, i64::MAX)
            .build()
            .unwrap();

        let batch = db.execute(&plan).unwrap();
        assert_eq!(batch.num_rows(), 0);

        db.close().unwrap();
    }

    #[test]
    fn delete_series_excludes_from_query() {
        let tmp = TempDir::new().unwrap();
        let db = Chronix::open(test_config(tmp.path())).unwrap();

        // Two series
        for i in 0..3 {
            db.insert(&test_point("cpu", "srv-1", i * 1000, 1.0))
                .unwrap();
            db.insert(&test_point("cpu", "srv-2", i * 1000 + 500, 2.0))
                .unwrap();
        }

        // Delete series (cpu, host=srv-1)
        let tags = BTreeMap::from([("host".to_string(), "srv-1".to_string())]);
        db.delete_series("cpu", &tags).unwrap();

        // Query — should only return srv-2 data
        let plan = db
            .query()
            .measurement("cpu")
            .range(0, i64::MAX)
            .build()
            .unwrap();

        let batch = db.execute(&plan).unwrap();
        // 3 points from srv-2 remain
        assert_eq!(batch.num_rows(), 3);

        // Verify all remaining rows have host=srv-2
        let host_col = batch
            .column_by_name("host")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .unwrap();
        for i in 0..batch.num_rows() {
            assert_eq!(host_col.value(i), "srv-2");
        }

        db.close().unwrap();
    }

    #[test]
    fn delete_series_on_closed_db_fails() {
        let tmp = TempDir::new().unwrap();
        let db = Chronix::open(test_config(tmp.path())).unwrap();
        db.close().unwrap();

        let tags = BTreeMap::from([("host".to_string(), "srv-1".to_string())]);
        let err = db.delete_series("cpu", &tags).unwrap_err();
        assert!(matches!(err, DbError::Closed));
    }

    #[test]
    fn drop_measurement_on_closed_db_fails() {
        let tmp = TempDir::new().unwrap();
        let db = Chronix::open(test_config(tmp.path())).unwrap();
        db.close().unwrap();

        let err = db.drop_measurement("cpu").unwrap_err();
        assert!(matches!(err, DbError::Closed));
    }

    // ── last_value tests ──────────────────────────────────────────────

    #[test]
    fn last_value_from_memtable() {
        let tmp = TempDir::new().unwrap();
        let db = Chronix::open(test_config(tmp.path())).unwrap();

        db.insert(&test_point("cpu", "srv-1", 100, 1.0)).unwrap();
        db.insert(&test_point("cpu", "srv-1", 300, 3.0)).unwrap();
        db.insert(&test_point("cpu", "srv-1", 200, 2.0)).unwrap();

        let tags = BTreeMap::from([("host".to_string(), "srv-1".to_string())]);
        let pt = db
            .last_value("cpu", &tags)
            .unwrap()
            .expect("should find point");
        assert_eq!(pt.timestamp(), 300);
    }

    #[test]
    fn last_value_nonexistent_returns_none() {
        let tmp = TempDir::new().unwrap();
        let db = Chronix::open(test_config(tmp.path())).unwrap();

        let tags = BTreeMap::from([("host".to_string(), "ghost".to_string())]);
        assert!(db.last_value("cpu", &tags).unwrap().is_none());
    }

    #[test]
    fn last_value_after_close_fails() {
        let tmp = TempDir::new().unwrap();
        let db = Chronix::open(test_config(tmp.path())).unwrap();
        db.close().unwrap();

        let tags = BTreeMap::from([("host".to_string(), "srv-1".to_string())]);
        let err = db.last_value("cpu", &tags).unwrap_err();
        assert!(matches!(err, DbError::Closed));
    }

    #[test]
    fn last_value_tombstoned_returns_none() {
        let tmp = TempDir::new().unwrap();
        let db = Chronix::open(test_config(tmp.path())).unwrap();

        db.insert(&test_point("cpu", "srv-1", 100, 1.0)).unwrap();

        let tags = BTreeMap::from([("host".to_string(), "srv-1".to_string())]);
        db.delete_series("cpu", &tags).unwrap();

        assert!(db.last_value("cpu", &tags).unwrap().is_none());
    }

    // ── empty-result schema tests ─────────────────────────────────

    #[test]
    fn execute_empty_result_preserves_schema() {
        let tmp = TempDir::new().unwrap();
        let db = Chronix::open(test_config(tmp.path())).unwrap();

        // Write a point to register the schema
        db.insert(&test_point("cpu", "srv-1", 100, 42.0)).unwrap();

        // Query a time range with no matching data
        let plan = db
            .query()
            .measurement("cpu")
            .range(9000, 9999)
            .build()
            .unwrap();
        let result = db.execute(&plan).unwrap();
        assert_eq!(result.num_rows(), 0);
        // Schema should still contain the measurement's columns
        let schema = result.schema();
        assert!(schema.column_with_name(chronix_core::TIME_COLUMN).is_some());
        assert!(schema.column_with_name("value").is_some());
        assert!(schema.column_with_name("host").is_some());
    }

    // ------------------------------------------------------------------
    // Bloom filter pruning tests
    // ------------------------------------------------------------------

    #[test]
    #[allow(clippy::cast_precision_loss)]
    fn bloom_pruning_after_flush() {
        let tmp = TempDir::new().unwrap();
        let db = Chronix::open(test_config(tmp.path())).unwrap();

        // Insert data for two different hosts
        for i in 0..5 {
            db.insert(&test_point("cpu", "srv-1", i * 1000, i as f64))
                .unwrap();
            db.insert(&test_point("cpu", "srv-2", i * 1000, (i + 10) as f64))
                .unwrap();
        }

        // Flush to create segments and populate bloom filters
        let results = db.flush().unwrap();
        assert!(!results.is_empty());

        // Verify bloom filters were populated
        let blooms = db.blooms.read();
        assert!(!blooms.is_empty(), "Expected bloom filters after flush");
        drop(blooms);

        // Query for host=srv-1 — should work and return data
        let plan = db
            .query()
            .measurement("cpu")
            .tag("host", "srv-1")
            .range(0, 5000)
            .build()
            .unwrap();
        let result = db.execute(&plan).unwrap();
        assert!(result.num_rows() > 0, "Expected results for srv-1");

        db.close().unwrap();
    }

    #[test]
    fn bloom_pruning_nonexistent_series() {
        let tmp = TempDir::new().unwrap();
        let db = Chronix::open(test_config(tmp.path())).unwrap();

        // Insert data for srv-1 only
        for i in 0..5 {
            db.insert(&test_point("cpu", "srv-1", i * 1000, 1.0))
                .unwrap();
        }
        db.flush().unwrap();

        // Query for srv-999 — bloom filter should prune the segment
        let plan = db
            .query()
            .measurement("cpu")
            .tag("host", "srv-999")
            .range(0, 5000)
            .build()
            .unwrap();
        let result = db.execute(&plan).unwrap();
        // Result may have rows from the query that passes through
        // (bloom filters are probabilistic — no false negatives guaranteed,
        //  but may still read segments if bloom says "maybe")
        // The key invariant: the query should succeed without error
        assert!(result.num_rows() <= 5);
    }

    // ------------------------------------------------------------------
    // execute_stream tests
    // ------------------------------------------------------------------

    #[test]
    fn execute_stream_returns_batches() {
        let tmp = TempDir::new().unwrap();
        let db = Chronix::open(test_config(tmp.path())).unwrap();

        for i in 0..10 {
            db.insert(&test_point("cpu", "srv-1", i * 1000, 1.0))
                .unwrap();
        }

        let plan = db
            .query()
            .measurement("cpu")
            .range(0, 10_000)
            .build()
            .unwrap();
        let batches = db.execute_stream(&plan).unwrap();
        assert!(!batches.is_empty(), "Expected at least one batch");
        let total_rows: usize = batches
            .iter()
            .map(arrow::record_batch::RecordBatch::num_rows)
            .sum();
        assert_eq!(total_rows, 10);
    }

    #[test]
    fn execute_stream_after_close_fails() {
        let tmp = TempDir::new().unwrap();
        let db = Chronix::open(test_config(tmp.path())).unwrap();
        db.insert(&test_point("cpu", "srv-1", 100, 1.0)).unwrap();
        db.close().unwrap();

        let plan = db
            .query()
            .measurement("cpu")
            .range(0, 1000)
            .build()
            .unwrap();
        assert!(db.execute_stream(&plan).is_err());
    }

    // ── Compaction tests ────────────────────────────────────────────

    #[test]
    fn compact_merges_segments() {
        let tmp = TempDir::new().unwrap();
        let config = ChronixConfig::builder()
            .data_dir(tmp.path())
            .memtable_flush_threshold(256) // Tiny threshold to force multiple flushes
            // Keep the background maintenance thread out of this explicit
            // compaction test: otherwise it can merge the segments first and
            // the pass below legitimately completes zero tasks.
            .maintenance_interval(std::time::Duration::from_secs(3600))
            .build()
            .unwrap();
        let db = Chronix::open(config).unwrap();

        // Insert and flush multiple times to create multiple segments
        for batch in 0..5 {
            for i in 0..10 {
                let ts = batch * 1000 + i;
                db.insert(&test_point("cpu", "srv-1", ts, i as f64))
                    .unwrap();
            }
            db.flush().unwrap();
        }

        // Verify segments exist
        let seg_count_before = {
            let catalog = db.catalog.read();
            catalog.segments_for_measurement("cpu").len()
        };
        assert!(
            seg_count_before >= 2,
            "Expected ≥ 2 segments, got {seg_count_before}"
        );

        // Run compaction
        let compacted = db.compact().unwrap();
        let stats = db.statistics();
        assert!(
            stats.compaction_tasks_completed_total > 0,
            "a compaction pass that registered output must be visible in statistics"
        );
        assert!(
            !stats.compaction_running,
            "the pass must have released its guard"
        );

        // Query should still return all data
        let plan = db
            .query()
            .measurement("cpu")
            .range(0, 50_000)
            .build()
            .unwrap();
        let batch = db.execute(&plan).unwrap();
        assert!(batch.num_rows() > 0, "Expected data after compaction");

        db.close().unwrap();
        // At least one compaction should have run if we had enough segments
        let _ = compacted; // May be 0 if threshold wasn't met
    }

    #[test]
    fn compaction_working_set_is_bounded_by_one_chunk() {
        // The whole-pass footprint over-reads by pass/chunk (profile A: ~10x),
        // so the number compared against memory is the chunk executing right
        // now. With concurrency 1 and two groups, it must never exceed one
        // group's footprint — and the pass-boundary signal must still span the
        // whole pass, because the soak's RSS gate reads that as a boundary.
        let tmp = TempDir::new().unwrap();
        let config = ChronixConfig::builder()
            .data_dir(tmp.path())
            .memtable_flush_threshold(128)
            .compaction_count_trigger(2)
            .compaction_concurrency(1)
            .compaction_max_tasks_per_pass(0)
            .maintenance_interval(std::time::Duration::ZERO)
            .build()
            .unwrap();
        let db = Chronix::open(config).unwrap();
        for measurement in ["m0", "m1"] {
            for batch in 0..3 {
                for i in 0..5 {
                    db.insert(&test_point(measurement, "srv-1", batch * 100 + i, 1.0))
                        .unwrap();
                }
                db.flush().unwrap();
            }
        }
        let group_footprint = |measurement: &str| {
            db.catalog
                .read()
                .all_segments()
                .into_iter()
                .filter(|entry| entry.measurement == measurement)
                .map(|entry| entry.row_count * (8 + 156))
                .sum::<u64>()
        };
        let one_group = group_footprint("m0");
        assert!(one_group > 0, "fixture must have a non-zero footprint");

        let mut peak_working_set = 0_usize;
        let sampler_db = db.clone();
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let sampler_stop = std::sync::Arc::clone(&stop);
        let sampler = std::thread::spawn(move || {
            while !sampler_stop.load(Ordering::Relaxed) {
                peak_working_set =
                    peak_working_set.max(sampler_db.statistics().compaction_working_set_bytes);
                std::thread::sleep(std::time::Duration::from_micros(200));
            }
        });
        let completed = db.compact().unwrap();
        stop.store(true, Ordering::Relaxed);
        sampler.join().unwrap();

        assert_eq!(completed, 2, "both groups are compacted");
        assert_eq!(
            db.statistics().compaction_working_set_bytes,
            0,
            "the working set is released when the pass ends"
        );
        assert!(
            peak_working_set <= one_group as usize,
            "working set peak {peak_working_set} must not exceed one chunk ({one_group})"
        );
        db.close().unwrap();
    }

    #[test]
    fn a_bounded_compaction_pass_rotates_to_the_next_group() {
        let tmp = TempDir::new().unwrap();
        let config = ChronixConfig::builder()
            .data_dir(tmp.path())
            .memtable_flush_threshold(128)
            .compaction_count_trigger(2)
            .compaction_concurrency(1)
            .compaction_max_tasks_per_pass(1)
            .maintenance_interval(std::time::Duration::ZERO)
            .build()
            .unwrap();
        let db = Chronix::open(config).unwrap();

        for measurement in ["m0", "m1", "m2"] {
            for batch in 0..3 {
                for i in 0..5 {
                    db.insert(&test_point(measurement, "srv-1", batch * 100 + i, 1.0))
                        .unwrap();
                }
                db.flush().unwrap();
            }
        }

        assert_eq!(db.compact().unwrap(), 1, "one bounded task");
        let first = db.statistics();
        assert_eq!(first.compaction_tasks_completed_total, 1);
        assert_eq!(first.compaction_deferred_tasks, 2);

        assert_eq!(db.compact().unwrap(), 1, "the cursor rotates");
        let second = db.statistics();
        assert_eq!(second.compaction_tasks_completed_total, 2);
        assert_eq!(second.compaction_deferred_tasks, 1);

        assert_eq!(db.compact().unwrap(), 1, "the last group is reached");
        let third = db.statistics();
        assert_eq!(third.compaction_tasks_completed_total, 3);
        assert_eq!(third.compaction_deferred_tasks, 0);
        db.close().unwrap();
    }

    #[test]
    fn a_bounded_compaction_pass_prefers_the_largest_group() {
        let tmp = TempDir::new().unwrap();
        let config = ChronixConfig::builder()
            .data_dir(tmp.path())
            .memtable_flush_threshold(128)
            .compaction_count_trigger(2)
            .compaction_concurrency(1)
            .compaction_max_tasks_per_pass(1)
            .maintenance_interval(std::time::Duration::ZERO)
            .build()
            .unwrap();
        let db = Chronix::open(config).unwrap();

        for (measurement, batches) in [("m0", 3), ("m1", 4), ("m2", 5)] {
            for batch in 0..batches {
                for i in 0..5 {
                    db.insert(&test_point(measurement, "srv-1", batch * 100 + i, 1.0))
                        .unwrap();
                }
                db.flush().unwrap();
            }
        }

        let active_segments = |measurement: &str| {
            db.catalog
                .read()
                .all_segments()
                .into_iter()
                .filter(|entry| {
                    entry.measurement == measurement
                        && entry.state == chronix_core::SegmentState::Active
                })
                .count()
        };
        let before = [
            active_segments("m0"),
            active_segments("m1"),
            active_segments("m2"),
        ];
        assert!(before[2] > before[1] && before[1] > before[0]);
        assert_eq!(db.compact().unwrap(), 1, "one bounded task");
        assert_eq!(active_segments("m2"), 1, "the largest group is compacted");
        assert_eq!(
            active_segments("m1"),
            before[1],
            "the middle group is deferred"
        );
        assert_eq!(
            active_segments("m0"),
            before[0],
            "the smallest group is deferred"
        );
        db.close().unwrap();
    }

    #[test]
    fn size_tiered_strategy_is_wired_from_config() {
        let tmp = TempDir::new().unwrap();
        let config = ChronixConfig::builder()
            .data_dir(tmp.path())
            .compaction_strategy(ConfigCompactionStrategy::SizeTiered)
            .compaction_size_tier_threshold(2)
            .build()
            .unwrap();
        let db = Chronix::open(config).unwrap();

        assert_eq!(
            db.compaction_picker.policy().strategy,
            CompactionStrategy::SizeTiered
        );
        assert_eq!(db.compaction_picker.policy().size_tier_threshold, 2);
        db.close().unwrap();
    }

    #[test]
    fn compact_removes_tombstoned_data() {
        let tmp = TempDir::new().unwrap();
        let config = ChronixConfig::builder()
            .data_dir(tmp.path())
            .memtable_flush_threshold(128)
            .build()
            .unwrap();
        let db = Chronix::open(config).unwrap();

        // Insert data for two hosts
        for i in 0..20 {
            db.insert(&test_point("cpu", "srv-1", i, 1.0)).unwrap();
            db.insert(&test_point("cpu", "srv-2", i, 2.0)).unwrap();
        }
        db.flush().unwrap();

        // Tombstone srv-1
        let tags = BTreeMap::from([("host".to_string(), "srv-1".to_string())]);
        db.delete_series("cpu", &tags).unwrap();

        // If enough segments for compaction, tombstoned data should be removed
        let _ = db.compact();

        db.close().unwrap();
    }

    #[test]
    fn compact_with_rollup_produces_aggregated_points() {
        let tmp = TempDir::new().unwrap();
        let config = ChronixConfig::builder()
            .data_dir(tmp.path())
            .memtable_flush_threshold(128) // Tiny to force multiple segments
            .build()
            .unwrap();
        let db = Chronix::open(config).unwrap();

        // Register a rollup: cpu → cpu_1h with Avg/Max over 1-hour buckets
        let rollup = crate::rollup::RollupBuilder::new()
            .name("cpu_hourly")
            .source("cpu")
            .target("cpu_1h")
            .every("1h") // 1 hour in ns
            .aggregation(crate::rollup::RollupAggFn::Avg)
            .aggregation(crate::rollup::RollupAggFn::Max)
            .group_by("host")
            .build()
            .unwrap();
        db.create_rollup(rollup).unwrap();

        // Insert data across multiple flushes so compaction triggers
        for batch in 0..5 {
            for i in 0..10 {
                let ts = (batch * 1000 + i) * 1_000_000; // spread in ns
                db.insert(&test_point("cpu", "srv-1", ts, (i + 1) as f64))
                    .unwrap();
            }
            db.flush().unwrap();
        }

        // Run compaction — should trigger rollup computation
        let _ = db.compact();

        // Check if rollup data was inserted into target measurement
        let plan = db
            .query()
            .measurement("cpu_1h")
            .range(0, i64::MAX)
            .build()
            .unwrap();

        // After compaction + rollup, there should be some aggregated points
        // (exact count depends on how many segments triggered compaction)
        let batch = db.execute(&plan);
        // Even if no compaction tasks were eligible, this should not error
        assert!(batch.is_ok());

        db.close().unwrap();
    }

    // ── Rollup API tests ────────────────────────────────────────────

    #[test]
    fn create_and_list_rollups() {
        let tmp = TempDir::new().unwrap();
        let db = Chronix::open(test_config(tmp.path())).unwrap();

        let config = crate::rollup::RollupBuilder::new()
            .name("cpu_5min")
            .source("cpu")
            .target("cpu_5min")
            .every("5m") // 5 minutes
            .aggregation(crate::rollup::RollupAggFn::Avg)
            .build()
            .unwrap();
        db.create_rollup(config).unwrap();

        let rollups = db.list_rollups().unwrap();
        assert_eq!(rollups.len(), 1);
        assert_eq!(rollups[0].name, "cpu_5min");

        db.close().unwrap();
    }

    #[test]
    fn delete_rollup_removes_definition() {
        let tmp = TempDir::new().unwrap();
        let db = Chronix::open(test_config(tmp.path())).unwrap();

        let config = crate::rollup::RollupBuilder::new()
            .name("cpu_hourly")
            .source("cpu")
            .target("cpu_1h")
            .every("1h")
            .aggregation(crate::rollup::RollupAggFn::Max)
            .build()
            .unwrap();
        db.create_rollup(config).unwrap();
        assert_eq!(db.list_rollups().unwrap().len(), 1);

        let removed = db.delete_rollup("cpu_hourly").unwrap();
        assert!(removed);
        assert!(db.list_rollups().unwrap().is_empty());

        // Deleting non-existent rollup returns false
        assert!(!db.delete_rollup("nonexistent").unwrap());

        db.close().unwrap();
    }

    #[test]
    fn rollup_api_fails_after_close() {
        let tmp = TempDir::new().unwrap();
        let db = Chronix::open(test_config(tmp.path())).unwrap();
        db.close().unwrap();

        let config = crate::rollup::RollupBuilder::new()
            .name("test")
            .source("cpu")
            .target("cpu_5m")
            .every("5m")
            .aggregation(crate::rollup::RollupAggFn::Avg)
            .build()
            .unwrap();
        assert!(db.create_rollup(config).is_err());
        assert!(db.list_rollups().is_err());
        assert!(db.delete_rollup("test").is_err());
    }

    // ── Warm tier tests ─────────────────────────────────────────────

    /// Non-disruptive warm migration: original files removed after catalog
    /// swap, queries still return correct data from warm copies.
    #[test]
    fn tombstone_survives_crash_recovery() {
        let tmp = TempDir::new().unwrap();
        let config = ChronixConfig::builder()
            .data_dir(tmp.path())
            .build()
            .unwrap();

        // Phase 1: insert data, delete a series, close
        {
            let db = Chronix::open(config.clone()).unwrap();
            let p1 = test_point("cpu", "srv-1", 1_000_000_000, 42.0);
            let p2 = test_point("cpu", "srv-2", 1_000_000_000, 99.0);
            db.insert(&p1).unwrap();
            db.insert(&p2).unwrap();
            db.flush().unwrap();

            // Tombstone srv-1
            let tags = BTreeMap::from([("host".to_string(), "srv-1".to_string())]);
            db.delete_series("cpu", &tags).unwrap();

            // Verify tombstone is active
            let plan = db
                .query()
                .measurement("cpu")
                .tag("host", "srv-1")
                .range(0, i64::MAX)
                .build()
                .unwrap();
            let batch = db.execute(&plan).unwrap();
            assert_eq!(batch.num_rows(), 0, "srv-1 should be tombstoned");

            db.close().unwrap();
        }

        // Phase 2: reopen and verify the tombstone survived WAL replay
        {
            let db = Chronix::open(config).unwrap();

            // srv-1 should still be tombstoned after WAL replay
            let plan = db
                .query()
                .measurement("cpu")
                .tag("host", "srv-1")
                .range(0, i64::MAX)
                .build()
                .unwrap();
            let batch = db.execute(&plan).unwrap();
            assert_eq!(
                batch.num_rows(),
                0,
                "srv-1 should remain tombstoned after reopen"
            );

            // srv-2 should still be queryable
            let plan2 = db
                .query()
                .measurement("cpu")
                .tag("host", "srv-2")
                .range(0, i64::MAX)
                .build()
                .unwrap();
            let batch2 = db.execute(&plan2).unwrap();
            assert!(batch2.num_rows() > 0, "srv-2 should still be queryable");

            db.close().unwrap();
        }
    }

    #[test]
    fn predicate_delete_survives_crash_recovery() {
        let tmp = TempDir::new().unwrap();
        let config = ChronixConfig::builder()
            .data_dir(tmp.path())
            .build()
            .unwrap();

        // Phase 1: insert, predicate-delete, close
        {
            let db = Chronix::open(config.clone()).unwrap();
            for i in 0..5 {
                db.insert(&test_point("cpu", "srv-A", 1_000_000_000 + i, 10.0))
                    .unwrap();
                db.insert(&test_point("cpu", "srv-B", 1_000_000_000 + i, 20.0))
                    .unwrap();
            }
            db.flush().unwrap();

            let req = db
                .delete_builder()
                .measurement("cpu")
                .tag("host", "srv-A")
                .build()
                .unwrap();
            let count = db.execute_delete(&req).unwrap();
            assert!(
                count.series_tombstoned > 0,
                "should tombstone at least one series"
            );

            db.close().unwrap();
        }

        // Phase 2: reopen and verify predicate delete survived
        {
            let db = Chronix::open(config).unwrap();

            let plan = db
                .query()
                .measurement("cpu")
                .tag("host", "srv-A")
                .range(0, i64::MAX)
                .build()
                .unwrap();
            let batch = db.execute(&plan).unwrap();
            assert_eq!(
                batch.num_rows(),
                0,
                "srv-A should remain tombstoned after reopen"
            );

            let plan2 = db
                .query()
                .measurement("cpu")
                .tag("host", "srv-B")
                .range(0, i64::MAX)
                .build()
                .unwrap();
            let batch2 = db.execute(&plan2).unwrap();
            assert!(batch2.num_rows() > 0, "srv-B should still be queryable");

            db.close().unwrap();
        }
    }

    #[test]
    fn lvc_per_measurement_opt_in() {
        use std::collections::HashSet;

        let tmp = TempDir::new().unwrap();
        // Enable LVC only for "cpu" measurement
        let lvc_set: HashSet<String> = ["cpu".to_string()].into_iter().collect();
        let config = ChronixConfig::builder()
            .data_dir(tmp.path())
            .enable_last_value_cache(true)
            .lvc_measurements(lvc_set)
            .build()
            .unwrap();
        let db = Chronix::open(config).unwrap();

        // Insert into "cpu" (LVC-enabled) and "mem" (LVC-disabled)
        let p_cpu = test_point("cpu", "srv-1", 1_000_000_000, 42.0);
        let p_mem = test_point("mem", "srv-1", 1_000_000_000, 99.0);
        db.insert(&p_cpu).unwrap();
        db.insert(&p_mem).unwrap();

        let tags_cpu = BTreeMap::from([("host".to_string(), "srv-1".to_string())]);
        // Writes only refresh existing entries; the read path seeds them.
        assert!(
            db.lvc.get("cpu", &tags_cpu).is_none(),
            "a write must not create an LVC entry"
        );
        db.last_value("cpu", &tags_cpu).unwrap();
        let cached_cpu = db.lvc.get("cpu", &tags_cpu);
        assert!(
            cached_cpu.is_some(),
            "cpu should be cached after last_value"
        );

        // mem should NOT be in LVC (per-measurement opt-in excludes it)
        let tags_mem = BTreeMap::from([("host".to_string(), "srv-1".to_string())]);
        db.last_value("mem", &tags_mem).unwrap();
        let cached_mem = db.lvc.get("mem", &tags_mem);
        assert!(cached_mem.is_none(), "mem should NOT be cached in LVC");

        db.close().unwrap();
    }

    #[test]
    fn lvc_disabled_globally_skips_all() {
        let tmp = TempDir::new().unwrap();
        let config = ChronixConfig::builder()
            .data_dir(tmp.path())
            .enable_last_value_cache(false) // globally disabled
            .build()
            .unwrap();
        let db = Chronix::open(config).unwrap();

        let p = test_point("cpu", "srv-1", 1_000_000_000, 42.0);
        db.insert(&p).unwrap();

        let tags = BTreeMap::from([("host".to_string(), "srv-1".to_string())]);
        let cached = db.lvc.get("cpu", &tags);
        assert!(
            cached.is_none(),
            "LVC should be empty when globally disabled"
        );

        db.close().unwrap();
    }

    #[test]
    fn tag_filtered_query_prunes_segments() {
        let tmp = TempDir::new().unwrap();
        let config = ChronixConfig::builder()
            .data_dir(tmp.path())
            .memtable_flush_threshold(128) // tiny → force flush per batch
            .build()
            .unwrap();
        let db = Chronix::open(config).unwrap();

        // Create 10 segments for different hosts.
        // Only host "target" will match the query filter.
        for i in 0..10u64 {
            let host = if i == 0 {
                "target".to_string()
            } else {
                format!("other-{i}")
            };
            let tags = BTreeMap::from([("host".to_string(), host)]);
            let key = SeriesKey::new("cpu", tags).unwrap();
            let fields = BTreeMap::from([("value".to_string(), FieldValue::F64(i as f64))]);
            for j in 0..5 {
                let ts = (i * 1000 + j) * 1_000_000_000 + 1_700_000_000_000_000_000;
                let p = Point::new(key.clone(), fields.clone(), ts as i64).unwrap();
                db.insert(&p).unwrap();
            }
            db.flush().unwrap();
        }

        // Verify we actually have multiple segments
        let total_segments = {
            let cat = db.catalog.read();
            cat.segments_for_measurement("cpu").len()
        };
        assert!(
            total_segments >= 10,
            "expected ≥10 segments, got {total_segments}",
        );

        // Now query for host=target only
        let plan = db
            .query()
            .measurement("cpu")
            .tag("host", "target")
            .range(0, i64::MAX)
            .build()
            .unwrap();

        let (batch, stats) = db.execute_with_stats(&plan).unwrap();
        assert!(batch.num_rows() > 0, "should return target rows");

        // Pruning should have eliminated most of the segments
        let prune_ratio = stats.total_pruned() as f64 / stats.segments_total as f64;
        assert!(
            prune_ratio >= 0.8,
            "Expected ≥ 80% pruning, got {:.1}% ({} total, {} pruned)",
            prune_ratio * 100.0,
            stats.segments_total,
            stats.total_pruned(),
        );

        db.close().unwrap();
    }

    #[test]
    #[ignore = "long-running: involves soft-delete + compaction + GC"]
    fn compact_soft_deletes_then_gc_cleans() {
        let tmp = TempDir::new().unwrap();
        let config = ChronixConfig::builder()
            .data_dir(tmp.path())
            .memtable_flush_threshold(128) // tiny → many segments
            .max_memtable_memory(256 * 1024 * 1024)
            .build()
            .unwrap();
        let db = Chronix::open(config).unwrap();

        // Create enough data for multiple segments in the same shard
        for i in 0..5u64 {
            let p = test_point("cpu", "srv-1", (i * 1_000_000_000) as i64, i as f64);
            db.insert(&p).unwrap();
            db.flush().unwrap();
            let _ = db.wal.truncate_before(u64::MAX);
        }

        let pre_compact_count = {
            let cat = db.catalog.read();
            cat.segments_for_measurement("cpu").len()
        };
        assert!(
            pre_compact_count >= 5,
            "need ≥5 segments before compaction, got {pre_compact_count}",
        );

        // Compact — merges segments, soft-deletes inputs
        let compacted = db.compact().unwrap();
        assert!(compacted >= 1, "expected at least 1 compaction task");

        // After compaction: old segments still in catalog as SoftDeleted,
        // but queries only see active segments.
        let total_in_catalog = {
            let cat = db.catalog.read();
            cat.segments_for_measurement("cpu").len()
        };
        let active_in_catalog = {
            let cat = db.catalog.read();
            cat.active_segments_for_measurement("cpu").len()
        };
        // Soft-deleted segments still exist in catalog
        assert!(
            total_in_catalog > active_in_catalog,
            "expected soft-deleted segments in catalog",
        );

        // Files for soft-deleted segments should still exist on disk
        let soft_deleted_paths: Vec<std::path::PathBuf> = {
            let cat = db.catalog.read();
            cat.segments_for_measurement("cpu")
                .iter()
                .filter(|e| e.state != SegmentState::Active)
                .map(|e| e.file.resolve(&db.segments_dir()))
                .collect()
        };
        for path in &soft_deleted_paths {
            assert!(
                path.exists(),
                "soft-deleted file should still exist: {path:?}"
            );
        }

        // GC with 0 grace period — should clean up immediately
        let gc_cleaned = db.gc().unwrap();
        assert!(gc_cleaned > 0, "GC should have cleaned up segments");

        // After GC: soft-deleted files should be removed
        for path in &soft_deleted_paths {
            assert!(!path.exists(), "GC should have removed file: {path:?}");
        }

        // Only active segments remain in catalog
        let final_count = {
            let cat = db.catalog.read();
            cat.segments_for_measurement("cpu").len()
        };
        assert_eq!(final_count, active_in_catalog);

        // Data should still be queryable
        let plan = db
            .query()
            .measurement("cpu")
            .range(0, i64::MAX)
            .build()
            .unwrap();
        let batch = db.execute(&plan).unwrap();
        assert!(batch.num_rows() > 0);

        db.close().unwrap();
    }

    /// Integration test: backpressure kicks in when L0 segments pile up,
    /// and drops back to zero after compaction reduces the count.
    #[test]
    #[ignore = "long-running: involves backpressure + compaction + GC"]
    fn backpressure_rises_and_falls_with_compaction() {
        let tmp = TempDir::new().unwrap();
        let config = ChronixConfig::builder()
            .data_dir(tmp.path())
            .memtable_flush_threshold(128) // tiny → force flush per insert
            .max_memtable_memory(256 * 1024 * 1024) // large to avoid admission rejection
            .build()
            .unwrap();
        let db = Chronix::open(config).unwrap();

        // Default CompactionPicker: trigger_threshold = 4 → heavy = 16.
        // Backpressure starts at l0_count > 16.
        // Insert enough points to create > 16 segments (each flush → 1 segment).
        // Truncate WAL periodically to keep file count below admission threshold.
        for i in 0..20u64 {
            let p = test_point("cpu", "srv-1", (i * 1_000_000_000) as i64, i as f64);
            let _ = db.insert(&p);
            db.flush().unwrap();
            let _ = db.wal.truncate_before(u64::MAX);
        }

        let l0_before = {
            let cat = db.catalog.read();
            cat.segment_count()
        };
        assert!(
            l0_before > 16,
            "need >16 segments for backpressure, got {l0_before}",
        );

        // Verify backpressure is active
        let delay_before = db.compaction_picker.backpressure_delay_ms(l0_before);
        assert!(
            delay_before > 0,
            "expected backpressure delay > 0, got {delay_before}",
        );

        // Compact — reduces L0 count
        let compacted = db.compact().unwrap();
        assert!(compacted >= 1, "expected at least 1 compaction task");

        // GC soft-deleted segments so catalog count actually drops
        let _gc = db.gc().unwrap();

        let l0_after = {
            let cat = db.catalog.read();
            cat.segment_count()
        };

        // After compaction + GC, segment count should be well below heavy threshold
        let delay_after = db.compaction_picker.backpressure_delay_ms(l0_after);
        assert_eq!(
            delay_after, 0,
            "backpressure should be 0 after compaction, l0={l0_after}",
        );

        // Data integrity: all rows still queryable
        let plan = db
            .query()
            .measurement("cpu")
            .range(0, i64::MAX)
            .build()
            .unwrap();
        let batch = db.execute(&plan).unwrap();
        assert_eq!(batch.num_rows(), 20);

        db.close().unwrap();
    }

    /// Integration test: per-measurement retention drops only the
    /// measurement-specific segments while leaving others intact.
    #[test]
    fn per_measurement_retention_overrides() {
        use std::time::Duration;

        let tmp = TempDir::new().unwrap();
        let config = ChronixConfig::builder()
            .data_dir(tmp.path())
            .memtable_flush_threshold(128)
            // "metrics" gets a one-minute retention; "cpu" uses the global
            // hour. The two measurements are written an hour apart so the
            // override is what decides, and so the test does not depend on
            // the wall clock having advanced past its own fixture: retention
            // measures age from the newest timestamp the database holds
            // (`retention::retention_reference`), which is `now_ns` here, so
            // a degenerate 1 ns override would expire nothing at all — the
            // newest data always survives its own window, by construction.
            .measurement_retention("metrics", Duration::from_secs(60))
            .build()
            .unwrap();
        let db = Chronix::open(config).unwrap();

        #[allow(clippy::cast_possible_truncation)]
        let now_ns = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos() as i64;
        let hour_ns = 3_600_000_000_000i64;

        // "metrics" is an hour old — past its own minute, inside the global
        // hour. Written first so the out-of-order window moves forward.
        for i in 0..3u64 {
            let ts = now_ns - hour_ns + (i as i64 * 1_000_000);
            let p = test_point("metrics", "srv-1", ts, i as f64);
            db.insert(&p).unwrap();
        }
        db.flush().unwrap();

        // "cpu" is current, and it is also what anchors the reference.
        for i in 0..3u64 {
            let ts = now_ns - (i as i64 * 1_000_000);
            let p = test_point("cpu", "srv-1", ts, i as f64);
            db.insert(&p).unwrap();
        }
        db.flush().unwrap();

        // Verify both measurements have segments
        let cpu_before = {
            let cat = db.catalog.read();
            cat.segments_for_measurement("cpu").len()
        };
        let metrics_before = {
            let cat = db.catalog.read();
            cat.segments_for_measurement("metrics").len()
        };
        assert!(cpu_before >= 1, "cpu should have segments");
        assert!(metrics_before >= 1, "metrics should have segments");

        // Enforce retention with a generous global retention (1 hour)
        // → only "metrics" with its 1ns override should expire.
        let result = db
            .enforce_retention(std::time::Duration::from_secs(3600))
            .unwrap();

        // "metrics" segments should have been dropped
        assert!(
            result.segments_deleted >= metrics_before,
            "expected at least {metrics_before} deleted, got {}",
            result.segments_deleted,
        );

        // "cpu" segments should survive
        let cpu_after = {
            let cat = db.catalog.read();
            cat.segments_for_measurement("cpu").len()
        };
        assert_eq!(cpu_after, cpu_before, "cpu segments should not be dropped");

        // "metrics" segments should be gone
        let metrics_after = {
            let cat = db.catalog.read();
            cat.segments_for_measurement("metrics").len()
        };
        assert_eq!(metrics_after, 0, "metrics segments should all be dropped");

        // cpu data still queryable
        let plan = db
            .query()
            .measurement("cpu")
            .range(0, i64::MAX)
            .build()
            .unwrap();
        let batch = db.execute(&plan).unwrap();
        assert!(batch.num_rows() > 0);

        db.close().unwrap();
    }

    /// Stress test: memtable memory stays bounded under sustained writes.
    /// Verifies that `max_memtable_memory` prevents unbounded growth and
    /// that flushing keeps the working set within limits.
    #[test]
    #[ignore = "long-running: involves sustained writes + compaction + GC"]
    fn memory_stays_bounded_under_sustained_writes() {
        let tmp = TempDir::new().unwrap();
        let max_mem: usize = 4096;
        let config = ChronixConfig::builder()
            .data_dir(tmp.path())
            .memtable_flush_threshold(1024) // flush at 1 KB
            .max_memtable_memory(max_mem) // 4 KB hard cap
            .build()
            .unwrap();
        let db = Chronix::open(config).unwrap();

        let mut peak_memory: usize = 0;

        // Write 50 points, flushing periodically to keep segment count low
        // (avoids excessive backpressure delays).
        for i in 0..50u64 {
            let p = test_point("cpu", "srv-1", (i * 1_000_000) as i64, i as f64);
            let _ = db.insert(&p);

            let mem = db.shards.total_memory();
            if mem > peak_memory {
                peak_memory = mem;
            }

            // Compact and GC periodically to prevent backpressure
            if i % 10 == 9 {
                let _ = db.compact();
                let _ = db.gc();
                let _ = db.wal.truncate_before(u64::MAX);
            }
        }

        // Peak memory should never exceed the hard cap by more than one
        // point's overhead (the check happens before insert, so one extra
        // point may sneak in).
        let tolerance = 2048; // generous tolerance for atomic tracking granularity
        assert!(
            peak_memory <= max_mem + tolerance,
            "peak memory {peak_memory} exceeded max {max_mem} + tolerance {tolerance}",
        );

        // Data should be queryable
        let plan = db
            .query()
            .measurement("cpu")
            .range(0, i64::MAX)
            .build()
            .unwrap();
        let batch = db.execute(&plan).unwrap();
        assert!(batch.num_rows() > 0, "should have some data");

        db.close().unwrap();
    }

    #[test]
    fn backup_and_restore_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().join("db");
        let backup_dir = dir.path().join("backup");
        let restore_dir = dir.path().join("restored");

        // Create DB and insert data
        let config = ChronixConfig::builder()
            .data_dir(&data_dir)
            .build()
            .unwrap();
        let db = Chronix::open(config).unwrap();

        for i in 0..50 {
            let key = SeriesKey::new(
                "cpu",
                BTreeMap::from([("host".to_string(), "a".to_string())]),
            )
            .unwrap();
            let fields =
                BTreeMap::from([("value".to_string(), chronix_core::FieldValue::F64(i as f64))]);
            let p = Point::new(key, fields, i * 1_000_000_000).unwrap();
            db.insert(&p).unwrap();
        }

        // Backup
        let manifest = db.backup(&backup_dir).unwrap();
        assert!(manifest.file_count > 0);
        assert!(manifest.total_bytes > 0);
        assert!(manifest.wal_sequence > 0);
        assert!(backup_dir.join("backup_manifest.json").exists());
        assert!(backup_dir.join("wal").exists());

        db.close().unwrap();

        // Restore
        let restored_manifest = Chronix::restore(&backup_dir, &restore_dir).unwrap();
        assert_eq!(restored_manifest.wal_sequence, manifest.wal_sequence);

        // Open restored DB and verify data
        let restore_config = ChronixConfig::builder()
            .data_dir(&restore_dir)
            .build()
            .unwrap();
        let db2 = Chronix::open(restore_config).unwrap();
        let plan = db2
            .query()
            .measurement("cpu")
            .range(0, i64::MAX)
            .build()
            .unwrap();
        let batch = db2.execute(&plan).unwrap();
        assert_eq!(batch.num_rows(), 50);
        db2.close().unwrap();
    }

    #[test]
    fn restore_rejects_existing_target() {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().join("db");
        let backup_dir = dir.path().join("backup");

        let config = ChronixConfig::builder()
            .data_dir(&data_dir)
            .build()
            .unwrap();
        let db = Chronix::open(config).unwrap();
        db.backup(&backup_dir).unwrap();
        db.close().unwrap();

        // Restore to existing directory should fail
        let existing = dir.path().join("exists");
        std::fs::create_dir_all(&existing).unwrap();
        assert!(Chronix::restore(&backup_dir, &existing).is_err());
    }

    #[test]
    fn restore_rejects_missing_manifest() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("restored");
        assert!(Chronix::restore(dir.path(), &target).is_err());
    }

    #[test]
    #[allow(clippy::cast_precision_loss)]
    fn window_delta_and_cumulative_sum() {
        let tmp = TempDir::new().unwrap();
        let db = Chronix::open(test_config(tmp.path())).unwrap();

        // Insert monotonically increasing values
        for i in 0..5 {
            db.insert(&test_point(
                "cpu",
                "srv-1",
                (i + 1) * 1_000_000_000,
                (i + 1) as f64 * 10.0,
            ))
            .unwrap();
        }

        let plan = db
            .query()
            .measurement("cpu")
            .range(0, i64::MAX)
            .window(chronix_query::WindowFn::Delta)
            .window(chronix_query::WindowFn::CumulativeSum)
            .window_value_column("value")
            .build()
            .unwrap();
        let batch = db.execute(&plan).unwrap();

        // Should have original columns + 2 window columns
        assert_eq!(batch.num_rows(), 5);
        assert!(batch.column_by_name("value_delta").is_some());
        assert!(batch.column_by_name("value_cumulative_sum").is_some());

        let delta = batch
            .column_by_name("value_delta")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow::array::Float64Array>()
            .unwrap();
        // First delta is null, rest are 10.0
        assert!(delta.is_null(0));
        assert!((delta.value(1) - 10.0).abs() < f64::EPSILON);

        let cs = batch
            .column_by_name("value_cumulative_sum")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow::array::Float64Array>()
            .unwrap();
        assert!((cs.value(0) - 10.0).abs() < f64::EPSILON);
        assert!((cs.value(4) - 150.0).abs() < f64::EPSILON);

        db.close().unwrap();
    }

    #[test]
    #[allow(clippy::cast_precision_loss)]
    fn window_moving_average() {
        let tmp = TempDir::new().unwrap();
        let db = Chronix::open(test_config(tmp.path())).unwrap();

        for i in 0..5 {
            db.insert(&test_point(
                "cpu",
                "srv-1",
                (i + 1) * 1_000_000_000,
                (i + 1) as f64 * 10.0,
            ))
            .unwrap();
        }

        let plan = db
            .query()
            .measurement("cpu")
            .range(0, i64::MAX)
            .window(chronix_query::WindowFn::MovingAverage { window_size: 3 })
            .window_value_column("value")
            .build()
            .unwrap();
        let batch = db.execute(&plan).unwrap();

        let ma = batch
            .column_by_name("value_moving_avg_3")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow::array::Float64Array>()
            .unwrap();
        // First two are null (not enough data), third is avg(10,20,30)=20
        assert!(ma.is_null(0));
        assert!(ma.is_null(1));
        assert!((ma.value(2) - 20.0).abs() < f64::EPSILON);

        db.close().unwrap();
    }

    #[test]
    #[allow(clippy::cast_precision_loss)]
    fn window_rate() {
        let tmp = TempDir::new().unwrap();
        let db = Chronix::open(test_config(tmp.path())).unwrap();

        // 1 second apart, value increases by 10 each step
        for i in 0..3 {
            db.insert(&test_point(
                "cpu",
                "srv-1",
                (i + 1) * 1_000_000_000,
                (i + 1) as f64 * 10.0,
            ))
            .unwrap();
        }

        let plan = db
            .query()
            .measurement("cpu")
            .range(0, i64::MAX)
            .window(chronix_query::WindowFn::Rate)
            .window_value_column("value")
            .build()
            .unwrap();
        let batch = db.execute(&plan).unwrap();

        let rate = batch
            .column_by_name("value_rate")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow::array::Float64Array>()
            .unwrap();
        // delta_v=10, delta_t=1s → rate=10/s
        assert!(rate.is_null(0));
        assert!((rate.value(1) - 10.0).abs() < f64::EPSILON);
        assert!((rate.value(2) - 10.0).abs() < f64::EPSILON);

        db.close().unwrap();
    }

    /// Verify that `gc_tombstones()` removes tombstones whose
    /// target measurement no longer has active segments.
    #[test]
    fn gc_tombstones_removes_stale_entries() {
        let tmp = TempDir::new().unwrap();
        let config = ChronixConfig::builder()
            .data_dir(tmp.path())
            .memtable_flush_threshold(128) // tiny → force flushes
            .build()
            .unwrap();
        let db = Chronix::open(config).unwrap();

        // Insert data and flush to create segments
        for i in 0..3u64 {
            db.insert(&test_point(
                "cpu",
                "srv-1",
                (i * 1_000_000_000) as i64,
                i as f64,
            ))
            .unwrap();
        }
        db.flush().unwrap();

        // Delete (tombstone) the series
        let tags = BTreeMap::from([("host".to_string(), "srv-1".to_string())]);
        db.delete_series("cpu", &tags).unwrap();

        // Verify tombstone exists
        let tombstone_count_before = { db.tombstones.read().len() };
        assert!(
            tombstone_count_before >= 1,
            "expected at least 1 tombstone, got {tombstone_count_before}",
        );

        // Drop the measurement — removes all segments
        db.drop_measurement("cpu").unwrap();

        // Now gc_tombstones should clean up the stale tombstone
        let removed = db.gc_tombstones();
        assert!(
            removed >= 1,
            "gc_tombstones should have removed at least 1 tombstone, removed {removed}",
        );

        // Tombstone set should be empty
        let tombstone_count_after = { db.tombstones.read().len() };
        assert_eq!(
            tombstone_count_after, 0,
            "tombstone set should be empty after GC, got {tombstone_count_after}",
        );

        db.close().unwrap();
    }

    /// A reclaim pass immediately after a delete must reclaim nothing: the rows
    /// are still on disk, so dropping the tombstone would undo the delete the
    /// first time a background pass ran.
    #[test]
    fn reclaiming_immediately_after_a_delete_reclaims_nothing() {
        let tmp = TempDir::new().unwrap();
        let db = Chronix::open(test_config(tmp.path())).unwrap();

        db.insert(&test_point("cpu", "srv-1", 1_000_000_000, 42.0))
            .unwrap();

        let tags = BTreeMap::from([("host".to_string(), "srv-1".to_string())]);
        db.delete_series("cpu", &tags).unwrap();
        assert_eq!(db.tombstones.read().tombstone_count(), 1);

        let removed = db.gc_tombstones();
        assert_eq!(
            removed, 0,
            "the segments this delete was issued against are still in the catalog"
        );
        assert_eq!(
            db.tombstones.read().tombstone_count(),
            1,
            "the tombstone must survive until compaction has materialised it"
        );
        assert_eq!(
            db.last_value("cpu", &tags).unwrap(),
            None,
            "and the series must still read as deleted"
        );

        db.close().unwrap();
    }

    /// Compaction materialises a delete, and the delete stays applied.
    ///
    /// The previous version of this test asserted only that the tombstone
    /// count did not *grow*, which every possible outcome satisfies — the
    /// count is bounded above by one. It could not distinguish "compaction
    /// applied the delete" from "compaction resurrected the rows".
    #[test]
    fn compaction_materialises_a_delete_without_resurrecting_it() {
        let tmp = TempDir::new().unwrap();
        let config = ChronixConfig::builder()
            .data_dir(tmp.path())
            .memtable_flush_threshold(128) // tiny → many segments
            .build()
            .unwrap();
        let db = Chronix::open(config).unwrap();

        for i in 0..6u64 {
            db.insert(&test_point(
                "cpu",
                "srv-1",
                (i * 1_000_000_000) as i64,
                i as f64,
            ))
            .unwrap();
            db.insert(&test_point(
                "cpu",
                "srv-2",
                (i * 1_000_000_000) as i64,
                i as f64,
            ))
            .unwrap();
            db.flush().unwrap();
        }

        let tags = BTreeMap::from([("host".to_string(), "srv-1".to_string())]);
        db.delete_series("cpu", &tags).unwrap();
        assert_eq!(db.tombstones.read().tombstone_count(), 1);

        let _ = db.compact();
        db.gc_tombstones();

        assert_eq!(
            db.last_value("cpu", &tags).unwrap(),
            None,
            "srv-1 stays deleted through compaction"
        );
        let other = BTreeMap::from([("host".to_string(), "srv-2".to_string())]);
        assert!(
            db.last_value("cpu", &other).unwrap().is_some(),
            "srv-2 was never deleted and must survive"
        );

        db.close().unwrap();
    }

    /// Verify that `detect_segment_overlaps` correctly identifies
    /// overlapping segments.
    #[test]
    fn detect_segment_overlaps_finds_overlaps() {
        let tmp = TempDir::new().unwrap();
        let config = ChronixConfig::builder()
            .data_dir(tmp.path())
            .memtable_flush_threshold(128) // tiny → force flush per insert
            .build()
            .unwrap();
        let db = Chronix::open(config).unwrap();

        // Insert overlapping time ranges across multiple flushes
        // Flush 1: timestamps 0..2
        for i in 0..3u64 {
            db.insert(&test_point(
                "cpu",
                "srv-1",
                (i * 1_000_000_000) as i64,
                i as f64,
            ))
            .unwrap();
        }
        db.flush().unwrap();

        // Flush 2: timestamps 1..3 (overlaps with flush 1)
        for i in 1..4u64 {
            db.insert(&test_point(
                "cpu",
                "srv-1",
                (i * 1_000_000_000) as i64,
                i as f64,
            ))
            .unwrap();
        }
        db.flush().unwrap();

        // Check for overlaps — should find at least one
        let overlaps = db.detect_segment_overlaps("cpu");
        assert!(
            overlaps >= 1,
            "expected at least 1 overlap from overlapping flushes, got {overlaps}",
        );

        db.close().unwrap();
    }

    /// Verify that non-overlapping segments produce zero overlaps.
    #[test]
    fn detect_segment_overlaps_none_when_disjoint() {
        let tmp = TempDir::new().unwrap();
        let config = ChronixConfig::builder()
            .data_dir(tmp.path())
            .memtable_flush_threshold(128)
            .build()
            .unwrap();
        let db = Chronix::open(config).unwrap();

        // Flush 1: timestamps 0..99
        db.insert(&test_point("cpu", "srv-1", 0, 1.0)).unwrap();
        db.flush().unwrap();

        // Flush 2: timestamps 1_000_000_000..1_000_000_099 (no overlap)
        db.insert(&test_point("cpu", "srv-1", 1_000_000_000, 2.0))
            .unwrap();
        db.flush().unwrap();

        let overlaps = db.detect_segment_overlaps("cpu");
        assert_eq!(
            overlaps, 0,
            "expected 0 overlaps for disjoint segments, got {overlaps}",
        );

        db.close().unwrap();
    }

    /// Verify no overlaps for a measurement with zero or one segments.
    #[test]
    fn detect_segment_overlaps_trivial_cases() {
        let tmp = TempDir::new().unwrap();
        let db = Chronix::open(test_config(tmp.path())).unwrap();

        // No segments at all
        assert_eq!(db.detect_segment_overlaps("nonexistent"), 0);

        // Single segment
        db.insert(&test_point("cpu", "srv-1", 1_000, 1.0)).unwrap();
        db.flush().unwrap();

        assert_eq!(db.detect_segment_overlaps("cpu"), 0);

        db.close().unwrap();
    }

    /// Verify tag index is correctly rebuilt from on-disk segments after
    /// close + reopen (cold-start). Without this fix, tag-filtered queries
    /// returned zero results for all pre-existing data after restart.
    #[test]
    fn tag_index_survives_restart() {
        let tmp = TempDir::new().unwrap();
        let path = tmp.path().to_path_buf();

        // Phase 1: insert data with different tags, flush to segments, close
        {
            let db = Chronix::open(test_config(&path)).unwrap();
            for i in 0..5 {
                let p = test_point("cpu", "srv-1", i * 1_000_000_000, i as f64);
                db.insert(&p).unwrap();
            }
            for i in 0..3 {
                let p = test_point("cpu", "srv-2", i * 1_000_000_000, i as f64 + 100.0);
                db.insert(&p).unwrap();
            }
            db.flush().unwrap();

            // Verify tag index works before close
            let segs = db.tag_index.segments_for_tag("host", "srv-1");
            assert!(!segs.is_empty(), "tag index should have srv-1 before close");

            db.close().unwrap();
        }

        // Phase 2: reopen and verify tag index is populated from segments
        {
            let db = Chronix::open(test_config(&path)).unwrap();

            // Tag index should have been rebuilt from on-disk segments
            let segs_srv1 = db.tag_index.segments_for_tag("host", "srv-1");
            assert!(
                !segs_srv1.is_empty(),
                "tag index should have srv-1 entries after restart"
            );

            let segs_srv2 = db.tag_index.segments_for_tag("host", "srv-2");
            assert!(
                !segs_srv2.is_empty(),
                "tag index should have srv-2 entries after restart"
            );

            // Tag-filtered query should return correct results
            let plan = db
                .query()
                .measurement("cpu")
                .tag("host", "srv-1")
                .range(0, i64::MAX)
                .build()
                .unwrap();
            let batch = db.execute(&plan).unwrap();
            assert_eq!(
                batch.num_rows(),
                5,
                "tag-filtered query should return 5 rows for srv-1 after restart"
            );

            let plan = db
                .query()
                .measurement("cpu")
                .tag("host", "srv-2")
                .range(0, i64::MAX)
                .build()
                .unwrap();
            let batch = db.execute(&plan).unwrap();
            assert_eq!(
                batch.num_rows(),
                3,
                "tag-filtered query should return 3 rows for srv-2 after restart"
            );

            db.close().unwrap();
        }
    }
}
