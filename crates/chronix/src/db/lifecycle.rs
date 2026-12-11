//! Lifecycle methods for [`Chronix`] — flush, close, compaction, GC, retention.

use std::collections::{BTreeMap, HashSet};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};

use metrics::{counter, gauge, histogram};
use tracing::{debug, info, warn};

/// Return free glibc arenas to the OS after a large transient working set.
///
/// This is Linux-only and deliberately a no-op elsewhere: macOS/Windows do
/// not expose `malloc_trim`, and the allocator A/B showed the glibc retained
/// high-water mark is a Linux deployment concern.
#[cfg(target_os = "linux")]
#[expect(unsafe_code, reason = "glibc malloc_trim is an FFI allocator call")]
fn trim_allocator() {
    // SAFETY: `malloc_trim` is a glibc allocator housekeeping call with no
    // Rust-owned pointers crossing the boundary; a zero argument means
    // "release all possible free pages".
    unsafe {
        libc::malloc_trim(0);
    }
}

#[cfg(not(target_os = "linux"))]
fn trim_allocator() {}

use chronix_core::{SegmentState, ShardId};
use chronix_engine::index::{CatalogColumnStats, SegmentCatalogEntry};
use chronix_engine::memtable::FlushResult;
use chronix_query::plan::QueryPlan;

use chronix_engine::compaction::CompactionExecutor;

use crate::error::{DbError, Result};
use crate::export::ParquetExportConfig;
use crate::retention;

impl super::Chronix {
    /// Flush every memtable to segment files and advance the WAL floor.
    ///
    /// Normally the dedicated flush thread does this when a memtable crosses
    /// its threshold; call it to make everything durable in segments now.
    /// One flush runs at a time; a concurrent caller waits for it.
    ///
    /// # Errors
    ///
    /// Returns [`DbError::Closed`] if the database is already closed, or
    /// the first flush error. A shard whose flush failed keeps its
    /// memtable — and its WAL records — for the next attempt; nothing is
    /// lost by a failed flush.
    #[must_use = "flush errors may indicate data not persisted"]
    pub fn flush(&self) -> Result<Vec<FlushResult>> {
        self.ensure_writable("flush")?;
        let start = std::time::Instant::now();
        self.check_open()?;
        let _gate = self.flush_gate.lock();

        let mut all_results = Vec::new();
        let mut first_error: Option<DbError> = None;
        for shard_id in self.shards.shard_ids() {
            match self.flush_shard(shard_id) {
                Ok(results) => all_results.extend(results),
                Err(e) => {
                    warn!(shard = %shard_id, error = %e, "Flush failed for shard");
                    first_error.get_or_insert(e);
                }
            }
        }
        // The floor is what the memtables say it is, so it can be raised
        // after a partial failure too: the failed shard's records are
        // still unflushed and still cap it.
        self.raise_wal_floor_to_unflushed();
        self.shards.retire_idle_shards();
        trim_allocator();

        histogram!("chronix_flush_duration_seconds").record(start.elapsed().as_secs_f64());
        match first_error {
            Some(e) => Err(e),
            None => Ok(all_results),
        }
    }

    /// Record in the catalog that every WAL record below the oldest unflushed
    /// one is in a segment, and drop the WAL files that hold nothing newer.
    ///
    /// **The floor is derived from what is unflushed, never from what was just
    /// flushed:** `floor = min_unflushed_seq − 1`, or the newest sequence number
    /// when nothing is unflushed. "Unflushed" covers every memtable — active or
    /// frozen, in any shard — and every write between its WAL append and its
    /// memtable insert, which the write epoch excludes: writers hold it for read
    /// across that gap, and this takes it for write. A record below the floor is
    /// never replayed, so the floor must never pass an acknowledged write.
    ///
    /// The floor lives in the catalog because the active WAL file is never
    /// deleted; without it every open would replay that file in full.
    pub(super) fn raise_wal_floor_to_unflushed(&self) {
        let floor = {
            let _no_writer_in_flight = self.write_epoch.write();
            match self.shards.min_unflushed_wal_seq() {
                Some(oldest) => oldest.saturating_sub(1),
                None => self.wal.current_sequence(),
            }
        };
        if floor == 0 {
            return;
        }
        if let Err(e) = self.catalog.write().set_wal_floor(floor) {
            warn!(error = %e, "Failed to record the WAL floor in the catalog");
            return;
        }
        if let Err(e) = self.wal.truncate_before(floor) {
            warn!(error = %e, "Failed to truncate WAL after flush");
        }
    }

    /// Record how far a replay has durably reached without truncating the
    /// WAL file the replay is still reading.
    ///
    /// A mid-replay flush registers its segments and fsyncs their catalog
    /// entries. From that point those records no longer need replaying, so a
    /// crash during the rest of the replay must not rewrite the same segment
    /// files. The floor is capped at `replayed_through` and at the oldest
    /// record still in a memtable; file deletion stays with the open/close
    /// truncation path because a reader may still hold the active WAL open.
    pub(super) fn advance_replay_wal_floor(&self, replayed_through: u64) {
        if replayed_through == 0 {
            return;
        }
        let floor = match self.shards.min_unflushed_wal_seq() {
            Some(oldest) => oldest.saturating_sub(1).min(replayed_through),
            None => replayed_through,
        };
        if floor == 0 {
            return;
        }
        if let Err(e) = self.catalog.write().set_wal_floor(floor) {
            warn!(error = %e, floor, "Failed to record the replay WAL floor in the catalog");
        }
    }

    /// Close the database, flushing all pending data.
    ///
    /// After closing, all subsequent operations will return
    /// [`DbError::Closed`].
    ///
    /// # Errors
    ///
    /// Returns any error encountered while flushing shards or syncing
    /// the WAL during shutdown. A failed close can be retried.
    #[must_use = "close errors may indicate data not persisted"]
    pub fn close(&self) -> Result<()> {
        if self.closed.load(Ordering::Acquire) {
            return Ok(()); // Already closed
        }
        // A read-only open wrote nothing and holds no lock, so closing it
        // flushes, rotates and snapshots nothing either.
        if self.config.read_only {
            self.closed.store(true, Ordering::Release);
            info!("Chronix database closed (read-only)");
            return Ok(());
        }

        info!("Closing Chronix database");

        // Stop the maintenance thread first so no pass runs under a closing
        // database. A close that runs *on* that thread — the last handle
        // dropped there — must not join itself.
        self.stop_maintenance.store(true, Ordering::Release);
        self.wake_maintenance();
        let on_maintenance_thread = self
            .maintenance_thread_id
            .get()
            .is_some_and(|id| *id == std::thread::current().id());
        if !on_maintenance_thread {
            let handle = self.maintenance_thread.lock().take();
            if let Some(handle) = handle
                && handle.join().is_err()
            {
                warn!("maintenance thread panicked");
            }
        }

        // Stop the flush worker too. It may be inside `flush()` holding the
        // flush gate; join before taking that gate below so the close path
        // cannot deadlock with it.
        self.stop_flush.store(true, Ordering::Release);
        self.wake_flush();
        let flush_handle = self.flush_thread.lock().take();
        if let Some(handle) = flush_handle
            && handle.join().is_err()
        {
            warn!("flush thread panicked");
        }

        {
            let _gate = self.flush_gate.lock();
            let mut any_failed = false;
            for shard_id in self.shards.shard_ids() {
                if let Err(e) = self.flush_shard(shard_id) {
                    warn!(shard = %shard_id, error = %e, "Error flushing shard during close");
                    any_failed = true;
                }
            }
            // Everything is in segments now, so the floor reaches the newest
            // record — including a delete record, which needs no replay
            // because its tombstones live in the catalog. Then leave an
            // *empty* active WAL file behind: rotate, and drop the file that
            // held the flushed records, so the next open reads nothing.
            self.raise_wal_floor_to_unflushed();
            if !any_failed {
                match self.wal.rotate() {
                    Ok(()) => self.raise_wal_floor_to_unflushed(),
                    Err(e) => warn!(error = %e, "Failed to rotate WAL during close"),
                }
            }
        }

        // Force catalog snapshot
        let mut catalog = self.catalog.write();
        catalog.force_snapshot()?;

        // Sync WAL
        self.wal.sync()?;

        // Mark as closed only after everything has been persisted
        // successfully, so a failed close can be retried.
        self.closed.store(true, Ordering::Release);

        // A closed database is not this process's any more: release the
        // directory lock now rather than when the last handle drops, so
        // `close()` followed by `open()` of the same directory works.
        // An empty LOCK is how `inspect` tells a clean close from a crash.
        if let Some(lock_file) = &self._lock_file {
            if let Err(e) = lock_file.set_len(0).and_then(|()| lock_file.sync_data()) {
                warn!(error = %e, "Failed to clear the database lock file's holder record");
            }
            if let Err(e) = fs2::FileExt::unlock(lock_file) {
                warn!(error = %e, "Failed to release the database lock file");
            }
        }

        info!("Chronix database closed");
        Ok(())
    }

    /// Whether the database can accept writes at all, and why not.
    ///
    /// Persistent conditions only: closed, a WAL poisoned by a failed `fsync`,
    /// or a background thread (maintenance or flush) that has ended — each
    /// refuses every write until the database is reopened. A full memtable
    /// waiting on a flush is transient back-pressure and is not reported. A lost
    /// background thread is reported while writes still succeed, so an
    /// orchestrator can restart the process before the memtable fills.
    /// `chronixd`'s `/ready` is the caller.
    ///
    /// # Errors
    ///
    /// [`DbError::Closed`] or [`DbError::PersistentOverload`], with the reason.
    pub fn check_writable(&self) -> Result<()> {
        self.check_open()?;
        self.ensure_writable("writing")?;
        if self.wal.is_poisoned() {
            return Err(DbError::PersistentOverload {
                reason: "the WAL writer is poisoned after a failed fsync; the \
                         database must be closed and reopened"
                    .into(),
            });
        }
        if let Some(thread) = self.dead_background_thread() {
            return Err(DbError::PersistentOverload {
                reason: format!(
                    "the {} thread is not running, so {}; the database must be \
                     closed and reopened",
                    thread.name(),
                    thread.consequence(),
                ),
            });
        }
        Ok(())
    }

    /// Refuse `operation` on a database opened
    /// [`read_only`](chronix_core::ChronixConfig::read_only).
    pub(super) fn ensure_writable(&self, operation: &'static str) -> Result<()> {
        if self.config.read_only {
            return Err(DbError::ReadOnly { operation });
        }
        Ok(())
    }

    /// Check if the database is open.
    pub(super) fn check_open(&self) -> Result<()> {
        if self.closed.load(Ordering::Acquire) {
            return Err(DbError::Closed);
        }
        Ok(())
    }

    /// Export query results to a Parquet file.
    ///
    /// For a `Scan` plan the export is genuinely streaming end to end: the
    /// query is driven by [`execute_iter`](Self::execute_iter), which reads
    /// one time-disjoint bucket of segments at a time, and each batch is
    /// written and dropped before the next is read. Peak memory is bounded by
    /// the busiest time bucket, not by the size of the export — a gateway can
    /// export a window far larger than its RAM.
    ///
    /// Aggregate, downsample and window plans have to see their whole input,
    /// so those fall back to materialised execution.
    ///
    /// # Errors
    ///
    /// Returns an error if the database is closed, the query fails,
    /// or the Parquet file cannot be written.
    pub fn export_parquet(
        &self,
        plan: &QueryPlan,
        output_path: &std::path::Path,
        parquet_config: &ParquetExportConfig,
    ) -> Result<crate::export::ParquetExportResult> {
        self.check_open()?;

        // An export writes a plaintext Parquet file; an encrypted column
        // does not leave the segment format.
        #[cfg(feature = "field-encryption")]
        {
            let names = self.column_names_of(&scan_measurement(plan));
            self.refuse_encrypted_columns(names.iter().map(String::as_str), "a Parquet export")?;
        }

        let result = if matches!(plan, QueryPlan::Scan { .. }) {
            // An export is explicitly for a window larger than RAM, so it is
            // *meant* to outlast a request deadline; `query_timeout` is a
            // bound on somebody's patience and there is nobody here.
            crate::export::write_parquet(
                self.execute_iter(plan)?.without_deadline(),
                output_path,
                parquet_config,
            )?
        } else {
            let batches = self.execute_stream(plan)?.into_iter().map(Ok);
            crate::export::write_parquet(batches, output_path, parquet_config)?
        };
        info!(
            path = %output_path.display(),
            rows = result.rows_written,
            bytes = result.bytes_written,
            truncated = result.truncated,
            "Parquet export complete"
        );
        if result.truncated {
            warn!(
                path = %output_path.display(),
                rows = result.rows_written,
                "Parquet export hit its size budget and is incomplete"
            );
        }
        Ok(result)
    }

    /// Enforce a retention policy, dropping every shard whose data falls
    /// entirely before `now - retention`.
    ///
    /// Takes a [`Duration`](std::time::Duration), as
    /// [`ChronixConfig::retention`](chronix_core::ChronixConfig) does. It used
    /// to take a bare `i64` of **nanoseconds**, so the natural reading of the
    /// configuration — `retention(Duration::from_secs(86_400))` — translated
    /// to `enforce_retention(86_400)`, which is 86 microseconds of retention
    /// and deletes the database. A unit a caller has to remember is not a
    /// unit; this one cannot be got wrong.
    ///
    /// Returns the number of segments deleted.
    ///
    /// # Errors
    ///
    /// Returns an error if the database is closed.
    #[must_use = "retention errors must be handled"]
    pub fn enforce_retention(
        &self,
        retention: std::time::Duration,
    ) -> Result<retention::RetentionResult> {
        self.ensure_writable("enforcing retention")?;
        let ns = i64::try_from(retention.as_nanos()).unwrap_or(i64::MAX);
        self.enforce_retention_inner(Some(ns))
    }

    /// Enforce every configured retention rule — the global one if there is
    /// one, plus every per-measurement and per-rollup rule. The maintenance
    /// thread calls this.
    ///
    /// # Errors
    ///
    /// Returns an error if the database is closed.
    #[must_use = "retention errors must be handled"]
    pub fn enforce_configured_retention(&self) -> Result<retention::RetentionResult> {
        self.ensure_writable("enforcing retention")?;
        let global = self
            .config
            .retention
            .map(|d| i64::try_from(d.as_nanos()).unwrap_or(i64::MAX));
        self.enforce_retention_inner(global)
    }

    /// Is any retention rule configured at all?
    #[must_use]
    pub(crate) fn has_retention_rules(&self) -> bool {
        self.config.retention.is_some()
            || !self.config.measurement_retention.is_empty()
            || self
                .rollup_registry
                .read()
                .list()
                .iter()
                .any(|c| c.retention_ns.is_some())
    }

    #[allow(clippy::too_many_lines)]
    fn enforce_retention_inner(
        &self,
        global_retention_ns: Option<i64>,
    ) -> Result<retention::RetentionResult> {
        self.check_open()?;

        // Rollups first: a shard may only be dropped once every rollup its
        // measurements feed has been materialised past it.
        if let Err(e) = self.materialise_rollups() {
            warn!(error = %e, "retention: rollup materialisation failed — raw data that feeds a rollup is preserved");
        }

        // Shard bounds and the segments in each shard come from one snapshot of
        // the catalog, taken under one lock: a flush or compaction can never put a
        // segment in a shard this pass believes is entirely expired.
        let (shard_bounds, segments_by_shard) = {
            let catalog = self.catalog.read();
            let mut bounds: BTreeMap<ShardId, (i64, i64)> = BTreeMap::new();
            let mut by_shard: BTreeMap<ShardId, Vec<SegmentCatalogEntry>> = BTreeMap::new();
            for entry in catalog.all_segments() {
                if entry.state != SegmentState::Active {
                    continue;
                }
                let b = bounds.entry(entry.shard_id).or_insert((i64::MAX, i64::MIN));
                b.0 = b.0.min(entry.min_timestamp);
                b.1 = b.1.max(entry.max_timestamp);
                by_shard
                    .entry(entry.shard_id)
                    .or_default()
                    .push(entry.clone());
            }
            (bounds, by_shard)
        };

        // Every cutoff is measured from here, and it is deliberately *not*
        // the wall clock: it is the clock capped by the newest timestamp the
        // database holds, so one bad reading of the clock cannot delete
        // everything and a gateway whose sensors went quiet keeps its
        // history. See `retention::retention_reference`.
        //
        // Computed from the same snapshot the bounds came from, plus the
        // shard live writes are landing in — a database whose newest data is
        // still unflushed must not read as one that stopped writing. The
        // shard's *start* is used rather than its end, which is the
        // conservative direction: it can only hold data back.
        let now_ns = Self::now_ns();
        let newest_data_ns = self.newest_data_ns(shard_bounds.values().map(|b| b.1).max());
        let reference_ns = retention::retention_reference(now_ns, newest_data_ns);

        // Without a global rule nothing expires by age alone; the
        // per-measurement pass below still runs.
        let global_cutoff = global_retention_ns
            .map_or(i64::MIN, |ns| retention::retention_cutoff(reference_ns, ns));

        // Build per-measurement cutoffs from config overrides, plus the
        // retention each rollup declares for its own target measurement.
        let mut per_measurement_cutoffs: std::collections::HashMap<String, i64> = self
            .config
            .measurement_retention
            .iter()
            .map(|(m, dur)| {
                let retention_ns_m = i64::try_from(dur.as_nanos()).unwrap_or(i64::MAX);
                (
                    m.clone(),
                    retention::retention_cutoff(reference_ns, retention_ns_m),
                )
            })
            .collect();
        for rollup in self.rollup_registry.read().list() {
            if let Some(r) = rollup.retention_ns {
                per_measurement_cutoffs
                    .entry(rollup.target_measurement.clone())
                    .or_insert_with(|| retention::retention_cutoff(reference_ns, r));
            }
        }

        // Use the global cutoff for whole-shard drops.
        let expired = retention::shards_to_drop(&shard_bounds, global_cutoff);

        let mut total_segments: usize = 0;
        let mut total_bytes: u64 = 0;
        // Shards this pass actually removed, and segments it kept because a rollup
        // still needs them — what was done, not what was looked at.
        let mut shards_dropped: usize = 0;
        let mut segments_preserved: usize = 0;
        let mut segments_awaiting_readers: usize = 0;

        for &shard_id in &expired {
            // From the same snapshot the bounds came from.
            let entries: Vec<SegmentCatalogEntry> = segments_by_shard
                .get(&shard_id)
                .cloned()
                .unwrap_or_default();

            // Rollup-aware retention: raw data is dropped only once every
            // rollup it feeds — the whole chain — has been materialised
            // past this shard. A segment that is still needed is preserved
            // and counted; the next pass tries again.
            let shard_end = shard_bounds.get(&shard_id).map_or(i64::MIN, |b| b.1);
            let mut protected: std::collections::HashSet<chronix_core::SegmentId> =
                std::collections::HashSet::new();
            for entry in &entries {
                // A measurement with its own retention — a rollup tier kept
                // for years beside raw data kept for days — is judged by
                // that, not by the global cutoff that expired the shard.
                if let Some(&own_cutoff) = per_measurement_cutoffs.get(&entry.measurement)
                    && entry.max_timestamp >= own_cutoff
                {
                    protected.insert(entry.segment_id);
                    continue;
                }
                if !self.rollups_materialised_past(&entry.measurement, shard_end.saturating_add(1))
                {
                    segments_preserved += 1;
                    warn!(
                        segment_id = ?entry.segment_id,
                        measurement = %entry.measurement,
                        "retention: rollups not yet materialised past this shard — preserving segment"
                    );
                    counter!("chronix_retention_segments_awaiting_rollup_total").increment(1);
                    protected.insert(entry.segment_id);
                }
            }

            let doomed: Vec<SegmentCatalogEntry> = entries
                .iter()
                .filter(|e| !protected.contains(&e.segment_id))
                .cloned()
                .collect();
            let retired = self.retire_segments(&doomed);
            total_segments += retired.total();
            total_bytes += retired.bytes_freed;
            segments_awaiting_readers += retired.deferred;

            // A shard counts as dropped only when nothing in it survived —
            // and only when the retirement actually took, so a manifest that
            // could not be written does not report a shard as dropped.
            if protected.is_empty() && retired.total() == doomed.len() {
                shards_dropped += 1;
            }
        }

        // Per-measurement retention: drop individual segments in
        // non-expired shards when a measurement has a shorter retention.
        if !per_measurement_cutoffs.is_empty() {
            let seg_to_drop: Vec<SegmentCatalogEntry> = {
                let catalog = self.catalog.read();
                catalog
                    .all_segments()
                    .into_iter()
                    .filter(|e| {
                        if let Some(&m_cutoff) = per_measurement_cutoffs.get(&e.measurement) {
                            e.max_timestamp < m_cutoff
                        } else {
                            false
                        }
                    })
                    .cloned()
                    .collect()
            };

            // A measurement's own retention is still subject to the rollup
            // gate: dropping raw data whose 15-minute tier has not been
            // computed destroys exactly what the tier was traded for. The
            // whole-shard pass above checks this; this one did not.
            let seg_to_drop: Vec<SegmentCatalogEntry> = seg_to_drop
                .into_iter()
                .filter(|e| {
                    if self.rollups_materialised_past(
                        &e.measurement,
                        e.max_timestamp.saturating_add(1),
                    ) {
                        true
                    } else {
                        warn!(
                            segment_id = ?e.segment_id,
                            measurement = %e.measurement,
                            "retention: rollups not yet materialised past this segment — preserving it"
                        );
                        counter!("chronix_retention_segments_awaiting_rollup_total").increment(1);
                        false
                    }
                })
                .collect();

            let retired = self.retire_segments(&seg_to_drop);
            total_segments += retired.total();
            total_bytes += retired.bytes_freed;
            segments_awaiting_readers += retired.deferred;
        }

        // A pass that removed segments changed what the database holds, so
        // every value derived from that has to be repaired — the cardinality
        // budget above all, because it is an admission limit.
        if total_segments > 0 {
            self.repair_live_series();
        }

        let result = retention::RetentionResult {
            shards_dropped,
            segments_deleted: total_segments,
            segments_preserved,
            segments_awaiting_readers,
            bytes_freed: total_bytes,
        };

        if result.shards_dropped > 0 || result.segments_deleted > 0 {
            counter!("chronix_retention_shards_dropped_total")
                .increment(result.shards_dropped as u64);
            info!(
                shards = result.shards_dropped,
                segments = result.segments_deleted,
                preserved = result.segments_preserved,
                awaiting_readers = result.segments_awaiting_readers,
                bytes = result.bytes_freed,
                "Retention enforced"
            );
        } else if result.segments_preserved > 0 {
            // Nothing was deleted *and* something was held back: the one
            // case an operator investigating disk usage needs to see.
            info!(
                preserved = result.segments_preserved,
                "Retention preserved every expired segment — rollups have not caught up"
            );
        }

        Ok(result)
    }

    /// Re-derive the cardinality budget from what the database still holds.
    ///
    /// `known_series` is the counter `max_series_cardinality` is checked
    /// against on every write. It was maintained by writes and by whole-series
    /// deletes, and **not by retention** — so a deployment with any tag churn
    /// climbed towards the limit for ever and eventually refused every write,
    /// with the data it was counting long since deleted. A restart healed it,
    /// which is the tell: the admission decision depended on process uptime.
    ///
    /// A repair rather than a second counter, because this is a derived value
    /// whose input keeps moving. It runs only on a pass that actually deleted
    /// something, so the cost — one sidecar read per surviving segment, no
    /// segment decoded — is paid once per shard rotation rather than per tick.
    ///
    /// The live set is the segments on disk **plus the memtables**: a series
    /// written a second ago is in no segment yet.
    pub(crate) fn repair_live_series(&self) {
        let started = std::time::Instant::now();
        // Memtables first, then the catalog — the order is load-bearing.
        // Data only ever moves one way, memtable → segment, so a flush
        // landing between the two reads is seen by the *second* one. Reading
        // the catalog first would leave a window in which a series had been
        // flushed out of the memtable and its segment had not yet been read,
        // and the repair would release a series whose data is on disk.
        let in_memory = self.shards.live_series();
        // The sidecars are read *outside* the catalog lock, under a lease.
        // Holding the read lock across that I/O blocked every `catalog.write()`
        // — which is where a flush registers its segment — for the whole pass,
        // and the pass is measured in seconds on a large instance. The lease
        // gives the same guarantee the lock did, that these files are still
        // there, without stopping the write path (see `db::leases`).
        let (entries, _lease) = {
            let catalog = self.catalog.read();
            let entries: Vec<SegmentCatalogEntry> = catalog
                .all_segments()
                .into_iter()
                .filter(|e| e.state == SegmentState::Active)
                .cloned()
                .collect();
            let lease = self
                .segment_leases
                .acquire(entries.iter().map(|e| e.segment_id));
            (entries, lease)
        };
        let on_disk = Self::series_on_disk(&entries, &self.segments_dir());
        let before = self.known_series.len();
        self.known_series
            .retain(|k| on_disk.contains(k.as_str()) || in_memory.contains(k.as_str()));
        let released = before.saturating_sub(self.known_series.len());
        if released == 0 {
            return;
        }
        // A released series releases its namespace's quota too.
        self.recount_namespace_series();

        // The last-value cache is a copy of each series' newest row, so it
        // has to forget the series the data no longer holds — otherwise a
        // device offline for longer than the retention window went on
        // answering `last_value()` with a reading nothing else can return.
        // Asked as a predicate rather than handed a set, so a million-series
        // budget is not copied to prune a cache.
        self.lvc
            .retain_series(|canonical| self.known_series.contains(canonical));

        // The namespace index is deliberately *not* pruned here. It answers
        // "may this namespace see this measurement", and a tenant whose
        // sensor went quiet for longer than the retention window must still
        // be able to query the table — a scoped `table_exist` that says no
        // turns an empty graph into a planning error. The index follows the
        // measurement, so it is pruned where a measurement is *dropped*.

        metrics::counter!("chronix_series_released_total").increment(released as u64);
        // The duration is reported because the pass is linear in the total
        // number of series entries across every surviving segment's sidecar,
        // and it runs on the maintenance thread, which can delay compaction and
        // retention even though flushes have their own thread. Measured at 25 ms
        // for 500 segments × 50
        // series and 2.0 s for 8 000 × 500, so an operator seeing the latter
        // is seeing a real stall rather than guessing about one.
        info!(
            released,
            remaining = self.known_series.len(),
            duration_ms = started.elapsed().as_millis(),
            "Cardinality budget released for series whose data is gone"
        );
    }

    /// The canonical form of every series the active segments hold, read from
    /// the per-segment series sidecars — no segment is decoded.
    fn series_on_disk(
        entries: &[SegmentCatalogEntry],
        segments_dir: &std::path::Path,
    ) -> std::collections::HashSet<String> {
        let mut known = std::collections::HashSet::new();
        for entry in entries {
            for key in Self::series_keys_of(&entry.file.resolve(segments_dir), &entry.measurement) {
                known.insert(key.canonical_form().to_string());
            }
        }
        known
    }

    // ── Compaction ──────────────────────────────────────────────────

    /// Remember one task the executor refused because its decoded inputs
    /// exceeded `compaction_max_input_bytes`.
    ///
    /// The memo is keyed by the exact input-id set. The new planner predicts
    /// the same cap from `row_count × columns × 8`, so a refusal means the
    /// estimate was too low for this schema (for example a wide string
    /// column). Without the memo the picker would emit the same task on every
    /// pass and the executor would read and refuse it forever.
    fn remember_refused_task(&self, task: &chronix_engine::compaction::CompactionTask) {
        let ids: HashSet<u64> = task
            .input_segments
            .iter()
            .map(|segment| segment.segment_id.0)
            .collect();
        if ids.is_empty() {
            return;
        }
        let mut refused = self.compaction_refused_tasks.lock();
        if refused.iter().any(|known| known == &ids) {
            return;
        }
        refused.push(ids);
        self.compaction_refused_tasks_pending
            .store(refused.len(), Ordering::Relaxed);
    }

    /// Drop tasks that repeat a refused input set, forgetting any set whose
    /// inputs have left the active catalog.
    ///
    /// A set is forgotten as soon as **any** of its inputs is gone: it can no
    /// longer describe a future task, and keeping it would only grow the memo.
    fn drop_refused_tasks(
        &self,
        segments: &[SegmentCatalogEntry],
        tasks: Vec<chronix_engine::compaction::CompactionTask>,
    ) -> Vec<chronix_engine::compaction::CompactionTask> {
        let active: HashSet<u64> = segments
            .iter()
            .map(|segment| segment.segment_id.0)
            .collect();
        let mut refused = self.compaction_refused_tasks.lock();
        refused.retain(|ids| ids.iter().all(|id| active.contains(id)));
        self.compaction_refused_tasks_pending
            .store(refused.len(), Ordering::Relaxed);
        if refused.is_empty() {
            return tasks;
        }
        tasks
            .into_iter()
            .filter(|task| {
                let ids: HashSet<u64> = task
                    .input_segments
                    .iter()
                    .map(|segment| segment.segment_id.0)
                    .collect();
                !refused.iter().any(|known| known.is_subset(&ids))
            })
            .collect()
    }

    /// Run compaction on all eligible shards.
    ///
    /// Uses the `CompactionPicker` to identify shards with enough L0
    /// segments to merit compaction, then runs the
    /// [`CompactionExecutor`] for each task. Input segments are removed
    /// from the catalog and disk after successful compaction.
    ///
    /// # Returns
    ///
    /// The number of compaction tasks executed.
    ///
    /// # Errors
    ///
    /// Returns an error if the database is closed or I/O fails.
    #[allow(clippy::too_many_lines)]
    pub fn compact(&self) -> Result<usize> {
        self.ensure_writable("compaction")?;
        self.check_open()?;

        // Prevent concurrent compaction runs. If another thread
        // is already compacting, return immediately with 0 tasks.
        if self.compaction_running.swap(true, Ordering::AcqRel) {
            return Ok(0);
        }
        // Ensure the flag is cleared even on panic / early return.
        struct CompactionGuard<'a>(&'a AtomicBool);
        impl Drop for CompactionGuard<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::Release);
            }
        }
        let _guard = CompactionGuard(&self.compaction_running);

        // Rollups ride on the background pass whether or not anything gets
        // compacted: a bucket becomes final by time passing, not by segment
        // count — and a gateway writing a few megabytes an hour never
        // reaches the compaction trigger at all. This runs *before* the
        // early return below for exactly that reason; it once ran after it,
        // and the `storage_lifecycle` example showed an empty rollup table.
        if let Err(e) = self.materialise_rollups() {
            warn!(error = %e, "Rollup materialisation failed");
        }

        // Leased for the merge: a task opens its inputs on a worker thread,
        // minutes after this snapshot on a large shard, and retention or a
        // drop running beside it would otherwise unlink one and fail the
        // task. Released before the results are processed, because this pass
        // *retires* those same inputs and a pass holding its own lease would
        // defer its own reclamation. See `db::leases`.
        let (segments, input_lease) = {
            let catalog = self.catalog.read();
            let segs: Vec<SegmentCatalogEntry> = catalog
                .all_segments()
                .into_iter()
                .filter(|e| e.state == SegmentState::Active)
                .cloned()
                .collect();
            let lease = self
                .segment_leases
                .acquire(segs.iter().map(|e| e.segment_id));
            (segs, lease)
        };

        let segments_dir = self.config.data_dir.join("segments");
        let outcome = self.compaction_picker.plan_with_active_shard(
            &segments,
            &segments_dir,
            self.shards.active_shard(),
        );
        self.compaction_unmergeable_pairs
            .store(outcome.unmergeable_pairs, Ordering::Relaxed);
        let tasks = self.drop_refused_tasks(&segments, outcome.tasks);
        // Bound the pass **by group**: a group split into chunks by the picker
        // must be registered in ascending segment order, because registration
        // order is what the read path resolves last-write-wins on. Sorting or
        // rotating individual tasks, or letting one chunk of a group run while
        // another waits for the next pass, would make an older value win a
        // query. See `select_pass_tasks`.
        let total_candidates = tasks.len();
        let cursor = if self.config.compaction_max_tasks_per_pass > 0 {
            self.compaction_task_cursor
                .fetch_add(self.config.compaction_max_tasks_per_pass, Ordering::Relaxed)
        } else {
            0
        };
        let tasks = select_pass_tasks(
            tasks,
            self.config.compaction_max_tasks_per_pass,
            cursor,
            self.config.compaction_max_inflight_bytes,
        );
        // Emit compaction backlog metrics.
        let pending_input_segments: usize = tasks.iter().map(|t| t.input_segments.len()).sum();
        gauge!("chronix_compaction_pending_segments").set(pending_input_segments as f64);
        gauge!("chronix_compaction_pending_tasks").set(tasks.len() as f64);
        self.compaction_pending_tasks
            .store(tasks.len(), Ordering::Relaxed);
        self.compaction_deferred_tasks.store(0, Ordering::Relaxed);

        if tasks.is_empty() {
            return Ok(0);
        }

        // A **memory** signal has to be denominated in the bytes a merge
        // actually holds, not in the compressed size of its inputs on disk.
        // Measured on profile A at 100k/s: while a pass ran, this counter read
        // ~8 MiB (median) against a ~707 MiB RSS increment over the quiet
        // baseline, i.e. 86x low, so neither this gauge nor the
        // `compaction_max_inflight_bytes` budget it shares could say anything
        // about memory at any setting an operator would pick. See DEV-9.
        //
        // Registered for the **whole pass**, matching how
        // `compaction_max_inflight_bytes` bounds selection: it is the footprint
        // this pass committed, not the subset executing in the current chunk. It
        // is therefore an upper bound for the pass, and it over-reads mid-pass —
        // per-chunk registration releases each chunk's inputs as it lands, so
        // actual RSS declines while this counter holds its pass total.
        //
        // Do not "fix" that by moving the guard into the chunk loop: the soak
        // test's RSS-growth gate defines a compaction *pass* boundary by this
        // counter returning to zero, and its threshold (400 MiB/h) was calibrated
        // on that once-per-pass shape. Making the guard per-chunk would multiply
        // those boundaries and invalidate the calibration.
        //
        // What is resident *right now* is the chunk executing, registered
        // separately below as `compaction_working_set_bytes`. The two differ by
        // pass/chunk — profile A, run E4: 3.6–23.8 GiB committed against
        // 0.17–1.24 GiB resident, about 19x (154 groups / concurrency 8) — so
        // neither can stand in for the other.
        let compaction_bytes = tasks
            .iter()
            .map(|task| {
                usize::try_from(task.estimated_task_footprint_bytes()).unwrap_or(usize::MAX)
            })
            .fold(0_usize, usize::saturating_add);
        let _compaction_inflight =
            super::InflightBytesGuard::new(&self.compaction_inflight_bytes, compaction_bytes);

        let executor = CompactionExecutor::new(
            self.config.compression != chronix_core::CompressionCodec::None,
            self.config.float_encoding,
            65_536,
            self.config.compression,
            3,
        )
        .with_max_input_bytes(self.config.compaction_max_input_bytes as u64)
        .with_deferred_sync(cfg!(target_os = "linux"));
        // A compaction reads segments and writes a new one, so it has to
        // carry both halves of the encryption or it decrypts the inputs and
        // writes the column back in plaintext.
        #[cfg(feature = "field-encryption")]
        let executor = match &self.field_encryption {
            Some(enc) => executor
                .with_field_encryption(enc.writer.clone(), std::sync::Arc::clone(&enc.reader)),
            None => executor,
        };
        let tombstones = self.tombstones.read().clone();
        let mut completed = 0;
        let mut merged_segments = 0;
        let mut input_lease = input_lease;
        let compaction_start = std::time::Instant::now();

        // Ensure output directories exist before spawning threads.
        for task in &tasks {
            if let Some(parent) = task.output_path().parent() {
                std::fs::create_dir_all(parent)?;
            }
        }

        // Run compaction I/O in parallel — each task operates on a unique
        // (shard_id, measurement) combination, so there is zero data overlap.
        let max_par = self.config.compaction_concurrency.max(1);
        let mut processed = 0usize;
        let pass_result: Result<()> = std::thread::scope(|s| {
            for (chunk_index, chunk) in tasks.chunks(max_par).enumerate() {
                if self.stop_maintenance.load(Ordering::Relaxed)
                    || (!self.config.compaction_pass_budget.is_zero()
                        && compaction_start.elapsed() >= self.config.compaction_pass_budget)
                {
                    self.compaction_deferred_tasks.store(
                        tasks.len().saturating_sub(chunk_index * max_par),
                        Ordering::Relaxed,
                    );
                    debug!("compaction pass stopped; deferring remaining tasks");
                    break;
                }
                let chunk_bytes = chunk
                    .iter()
                    .map(|task| {
                        usize::try_from(task.estimated_task_footprint_bytes()).unwrap_or(usize::MAX)
                    })
                    .fold(0_usize, usize::saturating_add);
                let _chunk_inflight =
                    super::InflightBytesGuard::new(&self.compaction_working_set_bytes, chunk_bytes);
                let handles: Vec<_> = chunk
                    .iter()
                    .map(|task| {
                        let executor = &executor;
                        let tombstones = &tombstones;
                        s.spawn(move || executor.execute(task, tombstones))
                    })
                    .collect();
                let mut chunk_results = Vec::with_capacity(chunk.len());
                for h in handles {
                    chunk_results.push(h.join().unwrap_or_else(|_| {
                        Err(chronix_engine::compaction::CompactionError::Internal(
                            "compaction thread panicked".into(),
                        ))
                    }));
                }
                self.apply_compaction_results(
                    chunk,
                    chunk_results,
                    &mut input_lease,
                    &mut completed,
                    &mut merged_segments,
                )?;
                processed += chunk.len();
            }
            Ok(())
        });
        drop(input_lease);
        self.compaction_last_duration_ms.store(
            u64::try_from(compaction_start.elapsed().as_millis()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        self.compaction_tasks_completed_total
            .fetch_add(completed as u64, Ordering::Relaxed);
        self.compaction_pending_tasks.store(0, Ordering::Relaxed);
        self.compaction_deferred_tasks.store(
            total_candidates.saturating_sub(processed),
            Ordering::Relaxed,
        );
        pass_result?;

        if completed > 0 {
            info!(tasks = completed, "Compaction pass completed");

            // Emit compaction metrics.
            counter!("chronix_compaction_segments_merged_total").increment(merged_segments as u64);
            counter!("chronix_compaction_tasks_completed_total").increment(completed as u64);
            histogram!("chronix_compaction_duration_seconds")
                .record(compaction_start.elapsed().as_secs_f64());
            // Reset pending gauge after compaction completes.
            gauge!("chronix_compaction_pending_segments").set(0.0);
            gauge!("chronix_compaction_pending_tasks").set(0.0);

            // Compaction is what materialises a delete: the merge drops
            // tombstoned rows as it writes the output segment. Reclaiming
            // afterwards is therefore the one moment a tombstone can be
            // proven dead.
            self.gc_tombstones();
            trim_allocator();
        }

        if completed > 0 {
            // After compaction, check for overlapping segments in
            // all measurements that were compacted.
            let compacted_measurements: HashSet<&str> = tasks
                .iter()
                .filter_map(|task| task.input_segments.first())
                .map(|segment| segment.measurement.as_str())
                .collect();
            self.detect_segment_overlaps_batch(&compacted_measurements);
        }

        Ok(completed)
    }

    /// Replay the WAL above `floor` into the memtables, flushing as it goes.
    ///
    /// The old path (`replay_range`) collected every record above the floor
    /// into one `Vec` before inserting any of it, and then flushed once at
    /// the end — so a crash with a large unflushed WAL took the process down
    /// at open, and an OOM here is a restart loop (R2). This reads the WAL
    /// file by file and record by record, and whenever a shard's memtable
    /// crosses the flush threshold it writes that shard out through
    /// `register_flushed`, exactly as the flush thread would.
    ///
    /// **The WAL floor advances after every successful mid-replay flush.**
    /// The segments and their catalog entries are durable before the floor
    /// moves, so advancing it cannot lose a record; it only stops the next
    /// crash from replaying and rewriting the same segments. The floor is
    /// capped at the last record read and at the oldest record still in a
    /// memtable. WAL file truncation stays at open/close, after this reader
    /// is done with the files.
    ///
    /// # Errors
    ///
    /// A WAL read error, or a segment write / catalog registration error on
    /// the mid-replay flush. The latter leaves the memtable frozen and its
    /// records above the floor, so the open fails and the next attempt
    /// replays them again rather than dropping them.
    pub(super) fn replay_wal_streaming(
        &self,
        wal_dir: &Path,
        floor: u64,
        #[cfg(feature = "field-encryption")] field_encryption: &Option<
            super::encryption::ResolvedFieldEncryption,
        >,
        #[cfg(not(feature = "field-encryption"))] _field_encryption: &(),
    ) -> Result<(usize, u64, std::collections::HashSet<String>, bool)> {
        if !wal_dir.is_dir() {
            return Ok((0, 0, std::collections::HashSet::new(), false));
        }
        let files = chronix_engine::wal::list_wal_files(wal_dir)?;
        let threshold = self.config.memtable_flush_threshold;
        let mut replayed = 0_usize;
        let mut skipped = 0_u64;
        let mut series = std::collections::HashSet::new();
        let mut flushed_during_replay = false;
        let mut floor_eligible = true;

        let mut last_seq = 0_u64;
        for (_, path) in &files {
            let mut reader = chronix_engine::wal::WalReader::open(path)?;
            loop {
                let record = match reader.read_next() {
                    Ok(Some(record)) => record,
                    Ok(None) => break,
                    Err(chronix_core::WalError::Corruption {
                        offset,
                        path,
                        detail,
                    }) => {
                        floor_eligible = false;
                        warn!(
                            wal_path = %path.display(),
                            corrupt_offset = offset,
                            detail = %detail,
                            "WAL corruption — skipping record during replay"
                        );
                        continue;
                    }
                    Err(e) => return Err(e.into()),
                };
                if record.sequence_no <= floor {
                    continue;
                }
                if record.sequence_no <= last_seq && last_seq > 0 {
                    floor_eligible = false;
                    warn!(
                        seq = record.sequence_no,
                        expected_gt = last_seq,
                        "WAL sequence monotonicity violation — skipping record during replay"
                    );
                    continue;
                }
                last_seq = record.sequence_no;
                let payloads: Vec<Vec<u8>> =
                    match chronix_engine::wal::decode_batch_payload(&record.payload) {
                        Some(sub) => sub,
                        None => vec![record.payload],
                    };
                #[cfg(feature = "field-encryption")]
                let keys = field_encryption.as_ref().map(|e| e.reader.as_ref());
                #[cfg(not(feature = "field-encryption"))]
                let keys = None;
                let points = super::wal_seal::open_record(&payloads, record.sequence_no, keys)?;
                replayed += 1;
                let mut record_skipped = false;
                for point in points {
                    series.insert(point.series_key().canonical_form().to_string());
                    if let Err(e) = self.shards.insert_replay(&point, record.sequence_no) {
                        record_skipped = true;
                        warn!(seq = record.sequence_no, error = %e, "Skipping WAL record during replay");
                    }
                }
                // Counted (R5): a skipped record is an acknowledged write
                // that did not make it into a memtable, and it stays above
                // the floor until the next flush.
                if record_skipped {
                    floor_eligible = false;
                    skipped += 1;
                }
                // Same gauge the flush thread uses, so "flush now" means the
                // same thing here as it does in steady state.
                if self.shards.total_memory() >= threshold {
                    self.flush_replayed_shards()?;
                    flushed_during_replay = true;
                    if floor_eligible {
                        self.advance_replay_wal_floor(last_seq);
                    }
                }
            }
        }
        Ok((replayed, skipped, series, flushed_during_replay))
    }

    /// The read-only counterpart: no writes, so the whole replay stays in
    /// memory — but still one record at a time, never as one `Vec` of the
    /// entire WAL.
    pub(super) fn replay_wal_in_memory(
        &self,
        wal_dir: &Path,
        floor: u64,
        #[cfg(feature = "field-encryption")] field_encryption: &Option<
            super::encryption::ResolvedFieldEncryption,
        >,
        #[cfg(not(feature = "field-encryption"))] _field_encryption: &(),
    ) -> Result<(usize, u64, std::collections::HashSet<String>, bool)> {
        if !wal_dir.is_dir() {
            return Ok((0, 0, std::collections::HashSet::new(), false));
        }
        let files = chronix_engine::wal::list_wal_files(wal_dir)?;
        let mut replayed = 0_usize;
        let mut skipped = 0_u64;
        let mut series = std::collections::HashSet::new();
        let mut last_seq = 0_u64;
        for (_, path) in &files {
            let mut reader = chronix_engine::wal::WalReader::open(path)?;
            loop {
                let record = match reader.read_next() {
                    Ok(Some(record)) => record,
                    Ok(None) => break,
                    Err(chronix_core::WalError::Corruption {
                        offset,
                        path,
                        detail,
                    }) => {
                        warn!(
                            wal_path = %path.display(),
                            corrupt_offset = offset,
                            detail = %detail,
                            "WAL corruption — skipping record during read-only replay"
                        );
                        continue;
                    }
                    Err(e) => return Err(e.into()),
                };
                if record.sequence_no <= floor {
                    continue;
                }
                if record.sequence_no <= last_seq && last_seq > 0 {
                    warn!(
                        seq = record.sequence_no,
                        expected_gt = last_seq,
                        "WAL sequence monotonicity violation — skipping record during read-only replay"
                    );
                    continue;
                }
                last_seq = record.sequence_no;
                let payloads: Vec<Vec<u8>> =
                    match chronix_engine::wal::decode_batch_payload(&record.payload) {
                        Some(sub) => sub,
                        None => vec![record.payload],
                    };
                #[cfg(feature = "field-encryption")]
                let keys = field_encryption.as_ref().map(|e| e.reader.as_ref());
                #[cfg(not(feature = "field-encryption"))]
                let keys = None;
                let points = super::wal_seal::open_record(&payloads, record.sequence_no, keys)?;
                replayed += 1;
                let mut record_skipped = false;
                for point in points {
                    series.insert(point.series_key().canonical_form().to_string());
                    if let Err(e) = self.shards.insert_replay(&point, record.sequence_no) {
                        record_skipped = true;
                        warn!(seq = record.sequence_no, error = %e, "Skipping WAL record during replay");
                    }
                }
                if record_skipped {
                    skipped += 1;
                }
            }
        }
        Ok((replayed, skipped, series, false))
    }

    /// Write out every shard that holds replayed rows, without touching the
    /// WAL floor. See [`Self::replay_wal_streaming`].
    pub(super) fn flush_replayed_shards(&self) -> Result<()> {
        for shard_id in self.shards.shard_ids() {
            match self.shards.flush_shard_with(shard_id, |results| {
                self.register_flushed(shard_id, results)
                    .map_err(|e| chronix_engine::memtable::MemtableError::Flush(e.to_string()))
            }) {
                Ok(_) => {}
                Err(chronix_engine::memtable::MemtableError::NoFrozenMemtable)
                | Err(chronix_engine::memtable::MemtableError::NoSuchShard(_)) => {}
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }

    /// Register and reclaim one completed compaction chunk.
    ///
    /// Catalog/index writes stay serial, but a finished chunk no longer waits
    /// for the slowest task in the pass. Releasing its input lease before
    /// `retire_segments`/`reclaim_retired` lets the catalog and filesystem
    /// drop those inputs while later chunks are still running.
    fn apply_compaction_results(
        &self,
        tasks: &[chronix_engine::compaction::CompactionTask],
        results: Vec<
            std::result::Result<
                chronix_engine::segment::writer::SegmentMeta,
                chronix_engine::compaction::CompactionError,
            >,
        >,
        input_lease: &mut super::leases::SegmentLease<'_>,
        completed: &mut usize,
        merged_segments: &mut usize,
    ) -> Result<()> {
        let output_count = results
            .iter()
            .filter(|result| matches!(result, Ok(meta) if meta.row_count > 0))
            .count();
        let segment_ids = if output_count == 0 {
            Vec::new()
        } else {
            self.catalog.write().reserve_segment_ids(output_count)
        };
        let mut segment_ids = segment_ids.into_iter();
        let now_ms = super::unix_ms_now();
        let mut outputs = Vec::with_capacity(output_count);
        let mut successes: Vec<(
            &chronix_engine::compaction::CompactionTask,
            chronix_engine::segment::writer::SegmentMeta,
            chronix_core::SegmentId,
            Vec<chronix_core::SegmentId>,
        )> = Vec::with_capacity(output_count);
        let mut zero_rows = Vec::new();
        let mut zero_row_tasks = 0usize;

        for (task, result) in tasks.iter().zip(results) {
            let inputs: Vec<chronix_core::SegmentId> =
                task.input_segments.iter().map(|s| s.segment_id).collect();
            match result {
                Ok(meta) if meta.row_count == 0 => {
                    // All rows tombstoned — no output segment to register,
                    // so the inputs are simply retired. Releasing the lease
                    // before the batched retirement lets the files go now.
                    input_lease.release(&inputs);
                    *merged_segments += inputs.len();
                    zero_row_tasks += 1;
                    zero_rows.extend(task.input_segments.iter().cloned());
                }
                Ok(meta) => {
                    let Some(segment_id) = segment_ids.next() else {
                        return Err(DbError::Internal(
                            "compaction reserved fewer segment ids than outputs".into(),
                        ));
                    };
                    let col_stats: Vec<CatalogColumnStats> = match self.open_segment(&meta.path) {
                        Ok(reader) => reader
                            .column_metadata()
                            .iter()
                            .map(|cm| CatalogColumnStats {
                                name: cm.name.clone(),
                                data_type: cm.data_type,
                                role: cm.role,
                                decimal_scale: cm.decimal_scale,
                                stats: cm.stats.clone(),
                            })
                            .collect(),
                        Err(e) => {
                            warn!(
                                segment = %meta.path.display(),
                                error = %e,
                                "Could not read column stats for compacted segment"
                            );
                            Vec::new()
                        }
                    };
                    let entry = SegmentCatalogEntry {
                        segment_id,
                        shard_id: task.shard_id,
                        measurement: task.input_segments[0].measurement.clone(),
                        file: task.output.clone(),
                        min_timestamp: meta.min_timestamp,
                        max_timestamp: meta.max_timestamp,
                        row_count: meta.row_count,
                        series_count: meta.series_count,
                        byte_size: meta.byte_size,
                        row_group_count: meta.row_group_count,
                        column_count: meta.column_count,
                        column_stats: col_stats,
                        state: SegmentState::Active,
                    };
                    outputs.push((entry, inputs.clone(), now_ms));
                    successes.push((task, meta, segment_id, inputs));
                }
                Err(e) => {
                    self.compaction_task_failures_total
                        .fetch_add(1, Ordering::Relaxed);
                    if matches!(
                        e,
                        chronix_engine::compaction::CompactionError::InputTooLarge { .. }
                    ) {
                        self.remember_refused_task(task);
                    }
                    warn!(
                        shard = %task.shard_id,
                        error = %e,
                        "Compaction task failed"
                    );
                }
            }
        }

        // One durable catalog transition per completed chunk. Per-output
        // `complete_compaction` paid one fsync per measurement, which made a
        // 154-measurement pass take tens of seconds on a mechanical disk.
        if !outputs.is_empty() {
            if cfg!(target_os = "linux") {
                chronix_engine::segment::writer::sync_directory(&self.segments_dir())?;
            }
            self.catalog.write().complete_compactions(&outputs)?;
        }

        if !zero_rows.is_empty() {
            self.retire_segments(&zero_rows);
            *completed += zero_row_tasks;
            info!(
                tasks = zero_row_tasks,
                "Compaction: tombstoned chunks cleaned up"
            );
        }

        for (task, meta, segment_id, inputs) in successes {
            // The writer already knows the compacted segment's series;
            // persist them beside it before the old index entries go, so a
            // concurrent tag-filtered query never sees a window with neither.
            if let Err(e) = chronix_engine::index::series_index::write(
                &meta.path,
                &meta.series_keys,
                chronix_engine::index::series_index::SegmentStamp::of(&meta.header),
            ) {
                warn!(
                    segment = %meta.path.display(),
                    error = %e,
                    "Failed to write series index for compacted segment"
                );
            }

            {
                let mut blooms = self.blooms.write();
                for input in &task.input_segments {
                    blooms.remove(&input.segment_id.0);
                    self.segment_cache.invalidate_segment(input.segment_id);
                }
            }

            let tag_pairs = chronix_engine::index::series_index::tag_pairs(&meta.series_keys);
            if !tag_pairs.is_empty() {
                self.tag_index
                    .replace_segments(&inputs, segment_id, &tag_pairs);
            }
            if let Some(bloom) = chronix_engine::index::series_index::bloom(&meta.series_keys) {
                self.blooms.write().insert(segment_id.0, bloom);
            }

            // `complete_compactions` already retired the inputs in the same
            // transaction as the output; release this chunk's claim before
            // trying to unlink them.
            input_lease.release(&inputs);
            *merged_segments += inputs.len();
            self.reclaim_retired(&task.input_segments);

            info!(
                shard = %task.shard_id,
                input = task.input_segments.len(),
                output_rows = meta.row_count,
                output_bytes = meta.byte_size,
                "Compaction task completed"
            );
            *completed += 1;
        }
        Ok(())
    }

    /// Retire a set of segments.
    ///
    /// **Their rows leave the database now; their files leave when the last
    /// reader that could open them is gone.** Every pass that removes a
    /// segment goes through here — retention, a measurement drop, cold-tier
    /// archiving, the inputs of a compaction — so the four of them cannot
    /// disagree about the order of the catalog write, the index cleanup and
    /// the unlink, and none of them can pull a file out from under a scan
    /// that has already snapshotted its path (see `db::leases`).
    ///
    /// A segment a reader still holds is marked
    /// [`SegmentState::SoftDeleted`] — invisible to every query from this
    /// moment — and its file is unlinked by the next [`gc`](Self::gc).
    ///
    /// The caller must hold no catalog or bloom lock.
    pub(crate) fn retire_segments(&self, entries: &[SegmentCatalogEntry]) -> Retired {
        let mut out = Retired::default();
        if entries.is_empty() {
            return out;
        }
        let now_ms = super::unix_ms_now();
        let segments_dir = self.segments_dir();
        let mut to_unlink: Vec<std::path::PathBuf> = Vec::with_capacity(entries.len());

        {
            let mut catalog = self.catalog.write();
            let mut blooms = self.blooms.write();

            // The derived indexes go unconditionally and first: a retired
            // segment is invisible to queries whether or not its bytes can go
            // yet.
            for entry in entries {
                blooms.remove(&entry.segment_id.0);
                self.tag_index.remove_segment(entry.segment_id);
                self.segment_cache.invalidate_segment(entry.segment_id);
            }

            // One fsync for the whole retirement rather than one per segment:
            // on flash-backed storage the fsync rate is the wear rate, and a
            // retention pass expiring a day of shards is dozens of them.
            let synced = catalog.in_one_sync(|cat| {
                for entry in entries {
                    // Asked while the catalog write lock is held, so no reader
                    // can take a lease between the answer and the unlink it
                    // decides.
                    if self.segment_leases.is_leased(entry.segment_id) {
                        match cat.soft_delete_segment(entry.segment_id, now_ms) {
                            // Not in the catalog any more: another pass took
                            // it between this one's snapshot and its write
                            // lock, so it is not this pass's to report.
                            Ok(false) => {}
                            Ok(true) => out.deferred += 1,
                            Err(e) => {
                                warn!(segment_id = ?entry.segment_id, error = %e, "retire: failed to mark a segment a reader still holds");
                            }
                        }
                        continue;
                    }
                    match cat.remove_segment(entry.segment_id) {
                        // Already gone: another pass retired it between this
                        // one's snapshot and its write lock. Not this pass's
                        // segment to count, and not its file to unlink.
                        Ok(None) => continue,
                        Ok(Some(_)) => {}
                        Err(e) => {
                            warn!(segment_id = ?entry.segment_id, error = %e, "retire: failed to remove catalog entry");
                            continue;
                        }
                    }
                    to_unlink.push(entry.file.resolve(&segments_dir));
                    out.removed += 1;
                    out.bytes_freed += entry.byte_size;
                }
                Ok(())
            });
            if let Err(e) = synced {
                warn!(error = %e, "retire: manifest sync failed — the files stay until the next pass");
                return Retired::default();
            }
        }

        // Only now: the catalog no longer names these paths, durably, so a
        // crash here leaves a file nothing points at, which `open()` removes.
        for path in &to_unlink {
            Self::unlink_segment_files(path);
        }

        if out.deferred > 0 {
            debug!(
                segments = out.deferred,
                "retire: segments held by a running scan — their files go on the next GC"
            );
            counter!("chronix_segments_retired_awaiting_readers_total")
                .increment(out.deferred as u64);
        }
        out
    }

    /// Remove a segment's file and its series sidecar, tolerating a file that
    /// is already gone.
    fn unlink_segment_files(path: &std::path::Path) {
        if let Err(e) = std::fs::remove_file(path)
            && e.kind() != std::io::ErrorKind::NotFound
        {
            warn!(path = %path.display(), error = %e, "failed to remove segment file");
        }
        if let Err(e) = chronix_engine::index::series_index::remove(path) {
            warn!(path = %path.display(), error = %e, "failed to remove series index");
        }
    }

    /// Unlink the files of segments the catalog has already retired, skipping
    /// any a reader still holds.
    ///
    /// Returns the number of files removed.
    fn reclaim_retired(&self, entries: &[SegmentCatalogEntry]) -> usize {
        if entries.is_empty() {
            return 0;
        }
        let segments_dir = self.segments_dir();
        let mut to_unlink: Vec<std::path::PathBuf> = Vec::with_capacity(entries.len());
        {
            let mut catalog = self.catalog.write();
            let synced = catalog.in_one_sync(|cat| {
                for entry in entries {
                    if self.segment_leases.is_leased(entry.segment_id) {
                        continue;
                    }
                    match cat.remove_segment(entry.segment_id) {
                        Ok(None) => continue,
                        Ok(Some(_)) => {}
                        Err(e) => {
                            warn!(segment_id = ?entry.segment_id, error = %e, "gc: failed to remove catalog entry");
                            continue;
                        }
                    }
                    to_unlink.push(entry.file.resolve(&segments_dir));
                }
                Ok(())
            });
            if let Err(e) = synced {
                warn!(error = %e, "gc: manifest sync failed — the files stay until the next pass");
                return 0;
            }
        }
        for path in &to_unlink {
            Self::unlink_segment_files(path);
        }
        to_unlink.len()
    }

    /// Unlink the files of segments that were retired while a reader still
    /// held them.
    ///
    /// Returns the number of segment files removed.
    ///
    /// A retirement pass — retention, a drop, archiving, a compaction's
    /// inputs — takes a segment out of the catalog and unlinks it in one
    /// step, unless a running scan has leased the path; then the entry is
    /// marked [`SegmentState::SoftDeleted`], the rows are gone from every
    /// query, and the bytes wait here for the reader to finish. This is a
    /// step of every maintenance pass, so the wait is bounded by the
    /// maintenance interval rather than by anything the reader does.
    ///
    /// # Errors
    ///
    /// Returns an error if the database is closed.
    pub fn gc(&self) -> Result<usize> {
        self.ensure_writable("garbage collection")?;
        self.check_open()?;

        let retired: Vec<SegmentCatalogEntry> = {
            let catalog = self.catalog.read();
            catalog.retired_segments().into_iter().cloned().collect()
        };

        let removed = self.reclaim_retired(&retired);
        if removed > 0 {
            counter!("chronix_gc_segments_deleted_total").increment(removed as u64);
            info!(
                segments = removed,
                "GC: removed the files of segments a reader had been holding"
            );
            // Removing the last segment a series had is the moment it stops
            // existing, and the cardinality budget is an admission limit.
            self.repair_live_series();
        }

        // Unconditionally, because this is the only caller: a tombstone is
        // reclaimable once every segment it was issued against has left the
        // catalog, and segments now leave through `retire_segments` without
        // passing through here at all. Gating it on `removed > 0` — which it
        // was, when every retirement was a soft delete this pass collected —
        // would leave the set growing for ever on a database whose reads
        // never collide with its retirements, which is most of them.
        let tombstones_removed = self.gc_tombstones();
        if tombstones_removed > 0 {
            info!(
                tombstones = tombstones_removed,
                "GC: cleaned up stale tombstones"
            );
        }

        // Hard-delete measurements whose soft-delete TTL has elapsed.
        let measurement_drops = self.gc_pending_measurement_drops()?;
        if measurement_drops > 0 {
            info!(
                measurements = measurement_drops,
                "GC: hard-deleted pending measurement drops"
            );
        }

        Ok(removed)
    }

    /// The newest timestamp this database holds, on disk or in memory.
    ///
    /// `on_disk` is the maximum over active segments, which the caller
    /// supplies from whatever catalog snapshot it already holds — retention
    /// derives its shard bounds from the same one, and taking a second read
    /// would let a flush land between them.
    ///
    /// The in-memory term matters: a database whose newest data is still
    /// unflushed must not read as one that stopped writing. The active
    /// shard's *start* is used rather than its end, which can only hold the
    /// reference back — the conservative direction.
    fn newest_data_ns(&self, on_disk: Option<i64>) -> Option<i64> {
        let shard_ns = i64::try_from(self.config.shard_duration.as_nanos()).unwrap_or(i64::MAX);
        let in_memory = self
            .shards
            .active_shard()
            .map(|s| s.0.saturating_mul(shard_ns));
        match (on_disk, in_memory) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (a, b) => a.or(b),
        }
    }

    /// Hard-delete measurements whose soft-delete TTL has elapsed.
    ///
    /// Scans the catalog's pending-drop set and hard-deletes any entry whose
    /// deadline is in the past. Each hard delete cancels its own pending-drop
    /// entry once it has actually removed the data (`hard_delete_measurement`),
    /// so a delete that fails part-way leaves the entry pending for the next
    /// pass to retry rather than forgetting it.
    ///
    /// Returns the number of measurements hard-deleted.
    ///
    /// The deadline is measured against the same reference retention uses,
    /// not the raw wall clock: see the comment in the body.
    pub fn gc_pending_measurement_drops(&self) -> Result<usize> {
        self.ensure_writable("garbage collection")?;
        // The same reference retention measures age from, for the same
        // reason: this pass is irreversible, and a soft delete's whole
        // purpose is to leave a window in which a mistake can be undone.
        // Reading `SystemTime::now()` alone means one bad reading — a
        // gateway with no battery-backed RTC, an NTP server handing out a
        // date in the next century — closes that window instantly and
        // destroys the data it existed to protect.
        //
        // The cost is retention's, stated the same way: a database that has
        // stopped receiving data stops reclaiming this disk. That is the
        // conservative direction for an undo window, and a live server's
        // newest write is a moment old, so the clock decides in practice.
        let reference_ns = retention::retention_reference(
            Self::now_ns(),
            self.newest_data_ns(
                self.catalog
                    .read()
                    .all_segments()
                    .into_iter()
                    .filter(|e| e.state == SegmentState::Active)
                    .map(|e| e.max_timestamp)
                    .max(),
            ),
        );
        let reference_ms = u64::try_from(reference_ns / 1_000_000).unwrap_or(0);

        let expired: Vec<String> = self
            .catalog
            .read()
            .pending_measurement_drops()
            .iter()
            .filter(|&(_, &deadline)| reference_ms >= deadline)
            .map(|(m, _)| m.clone())
            .collect();

        if expired.is_empty() {
            return Ok(0);
        }

        for measurement in &expired {
            info!(measurement, "GC: hard-deleting soft-deleted measurement");
            self.hard_delete_measurement(measurement)?;
        }

        Ok(expired.len())
    }

    /// Restore a measurement that was soft-deleted but whose TTL hasn't
    /// elapsed yet.
    ///
    /// Cancels the pending drop, durably, so it becomes visible in queries
    /// again. Returns `true` if the measurement was pending deletion and was
    /// restored, `false` if it was not pending.
    ///
    /// # Errors
    ///
    /// Returns an error if the database is closed, or the manifest cannot be
    /// written.
    pub fn restore_measurement(&self, measurement: &str) -> Result<bool> {
        self.ensure_writable("restoring a measurement")?;
        self.check_open()?;
        let was_pending = self
            .catalog
            .write()
            .cancel_measurement_pending_drop(measurement)?;
        if was_pending {
            info!(measurement, "Measurement restored from soft-delete");
        }
        Ok(was_pending)
    }

    /// Check whether a measurement is pending soft-delete.
    #[must_use]
    pub fn is_measurement_pending_drop(&self, measurement: &str) -> bool {
        self.catalog.read().is_measurement_pending_drop(measurement)
    }

    /// Flush a single shard to per-measurement segment files.
    ///
    /// Registration — catalog, indexes, sidecar — runs *inside* the engine's
    /// flush window, so the memtable is released only once every segment it
    /// produced is in the catalog. A failure at any step keeps the memtable
    /// frozen for the next attempt and removes the files of this attempt.
    #[allow(clippy::too_many_lines)]
    pub fn flush_shard(&self, shard_id: ShardId) -> Result<Vec<FlushResult>> {
        self.ensure_writable("flush")?;
        let flush_bytes = self.shards.total_memory();
        let _flush_inflight =
            super::InflightBytesGuard::new(&self.flush_inflight_bytes, flush_bytes);
        let shard_flush_start = std::time::Instant::now();
        let outcome = self.shards.flush_shard_with(shard_id, |results| {
            self.register_flushed(shard_id, results)
                .map_err(|e| chronix_engine::memtable::MemtableError::Flush(e.to_string()))
        });
        match outcome {
            Ok(results) => {
                let flushed_measurements: HashSet<&str> =
                    results.iter().map(|r| r.measurement.as_str()).collect();
                self.detect_segment_overlaps_batch(&flushed_measurements);
                let shard_label = shard_id.to_string();
                histogram!("chronix_flush_shard_duration_seconds", "shard" => shard_label.clone())
                    .record(shard_flush_start.elapsed().as_secs_f64());
                let rows: u64 = results.iter().map(|r| r.segment_meta.row_count).sum();
                let bytes: u64 = results.iter().map(|r| r.segment_meta.byte_size).sum();
                counter!("chronix_flush_shard_rows_total", "shard" => shard_label.clone())
                    .increment(rows);
                counter!("chronix_flush_shard_bytes_total", "shard" => shard_label)
                    .increment(bytes);
                Ok(results)
            }
            Err(chronix_engine::memtable::MemtableError::NoFrozenMemtable) => Ok(Vec::new()),
            Err(e) => Err(e.into()),
        }
    }

    /// Register freshly written segments: catalog entry, metadata cache,
    /// series sidecar, bloom and tag index.
    pub(super) fn register_flushed(
        &self,
        shard_id: ShardId,
        results: &[FlushResult],
    ) -> Result<()> {
        if results.is_empty() {
            return Ok(());
        }
        let segments_dir = self.segments_dir();
        // One reservation for the whole flush: IDs are unique across
        // concurrent flushes, and a failed write only leaves an ID gap.
        let segment_ids = {
            let mut catalog = self.catalog.write();
            catalog.reserve_segment_ids(results.len())
        };
        let mut entries = Vec::with_capacity(results.len());
        for (result, &segment_id) in results.iter().zip(&segment_ids) {
            let meta = &result.segment_meta;
            // The writer is handed an absolute path and the catalog stores a
            // relative one, so this is the one place the two meet. A segment
            // written outside the segments directory is a bug in the flush
            // configuration, not a row to record.
            let segment_file = chronix_core::SegmentFile::from_absolute(&meta.path, &segments_dir)
                .map_err(|e| {
                    DbError::Internal(format!(
                        "flushed segment is not in the segments directory: {e}"
                    ))
                })?;
            debug!(
                shard = %shard_id,
                measurement = %result.measurement,
                segment = %meta.path.display(),
                rows = meta.row_count,
                "Shard flushed to segment"
            );
            if meta.uncompressed_bytes > 0 && meta.byte_size > 0 {
                histogram!("chronix_segment_compression_ratio")
                    .record(meta.uncompressed_bytes as f64 / meta.byte_size as f64);
            }

            // The sidecar first: it is derived data, and a segment without
            // one is rebuilt at open, but the catalog entry is the moment the
            // segment exists as far as anyone else is concerned.
            chronix_engine::index::series_index::write(
                &meta.path,
                &result.series_keys,
                chronix_engine::index::series_index::SegmentStamp::of(&meta.header),
            )?;

            let col_stats: Vec<CatalogColumnStats> = meta
                .column_metas
                .iter()
                .map(|cm| CatalogColumnStats {
                    name: cm.name.clone(),
                    data_type: cm.data_type,
                    role: cm.role,
                    decimal_scale: cm.decimal_scale,
                    stats: cm.stats.clone(),
                })
                .collect();

            entries.push(SegmentCatalogEntry {
                segment_id,
                shard_id,
                measurement: result.measurement.clone(),
                file: segment_file,
                min_timestamp: meta.min_timestamp,
                max_timestamp: meta.max_timestamp,
                row_count: meta.row_count,
                series_count: meta.series_count,
                byte_size: meta.byte_size,
                row_group_count: meta.row_group_count,
                column_count: meta.column_count,
                column_stats: col_stats,
                state: SegmentState::Active,
            });
        }

        {
            let mut catalog = self.catalog.write();
            catalog.add_segments(entries)?;
        }

        {
            let mut blooms = self.blooms.write();
            for (result, &segment_id) in results.iter().zip(&segment_ids) {
                Self::index_series_keys(
                    &mut blooms,
                    &self.tag_index,
                    segment_id,
                    &result.series_keys,
                );
            }
        }
        Ok(())
    }

    /// Detect overlapping segments at the same compaction level
    /// for a given measurement.
    ///
    /// After compaction or flush, segments for the same measurement
    /// should ideally have non-overlapping time ranges.  Overlapping
    /// segments are not an error (sort-merge dedup handles them), but
    /// they indicate potential compaction bugs or excessive out-of-order
    /// writes.
    ///
    /// Emits a warning log and increments a metric counter for each
    /// overlap detected.  Returns the number of overlapping segment
    /// pairs found.
    #[cfg(test)]
    pub(super) fn detect_segment_overlaps(&self, measurement: &str) -> usize {
        let catalog = self.catalog.read();
        let entries = catalog.active_segments_for_measurement(measurement);
        let count = Self::count_segment_overlaps(&entries);
        if count > 0 {
            counter!("chronix_segment_overlaps_detected_total").increment(count as u64);
            gauge!("chronix_segment_overlaps_current").set(count as f64);
            self.log_overlap_summary(Some(measurement), 1, count);
        }
        count
    }

    /// The same check for every measurement a flush produced, under one
    /// catalog read lock. A 1,000-measurement flush otherwise took and
    /// released the lock 1,000 times.
    fn detect_segment_overlaps_batch(&self, measurements: &HashSet<&str>) -> usize {
        let catalog = self.catalog.read();
        let mut total = 0;
        let mut groups = 0;
        for measurement in measurements {
            let entries = catalog.active_segments_for_measurement(measurement);
            let count = Self::count_segment_overlaps(&entries);
            if count > 0 {
                total += count;
                groups += 1;
            }
        }
        if total > 0 {
            counter!("chronix_segment_overlaps_detected_total").increment(total as u64);
            gauge!("chronix_segment_overlaps_current").set(total as f64);
            self.log_overlap_summary(None, groups, total);
        }
        total
    }

    fn count_segment_overlaps(entries: &[&SegmentCatalogEntry]) -> usize {
        let mut segments: Vec<(chronix_core::SegmentId, i64, i64)> = entries
            .iter()
            .map(|e| (e.segment_id, e.min_timestamp, e.max_timestamp))
            .collect();

        if segments.len() < 2 {
            return 0;
        }

        // Sort by min_timestamp for efficient overlap detection.
        segments.sort_by_key(|s| s.1);

        let mut overlap_count = 0usize;
        for i in 0..segments.len() - 1 {
            let (id_a, _min_a, max_a) = segments[i];
            let (id_b, min_b, _max_b) = segments[i + 1];
            // Overlap: segment A's max >= segment B's min
            if max_a >= min_b {
                overlap_count += 1;
                debug!(
                    segment_a = ?id_a,
                    segment_b = ?id_b,
                    overlap_start = min_b,
                    overlap_end = max_a,
                    "overlapping segment pair"
                );
            }
        }
        overlap_count
    }

    /// Log at most one overlap summary per minute, whatever the number of
    /// measurements or passes. Per-pair detail stays at debug level.
    fn log_overlap_summary(&self, measurement: Option<&str>, groups: usize, overlaps: usize) {
        let now = super::unix_ms_now();
        let last = self.overlap_log_last_ms.load(Ordering::Relaxed);
        if now.saturating_sub(last) < 60_000 {
            return;
        }
        if self
            .overlap_log_last_ms
            .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
            .is_err()
        {
            return;
        }
        if let Some(measurement) = measurement {
            warn!(
                measurement,
                overlaps,
                "overlapping segments detected at same level (summary; per-pair details at debug)"
            );
        } else {
            warn!(
                groups,
                overlaps,
                "overlapping segments detected at same level (summary; per-pair details at debug)"
            );
        }
    }
}

/// What one call to [`Chronix::retire_segments`] did.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Retired {
    /// Segments whose catalog entry and file are both gone.
    pub(crate) removed: usize,
    /// Segments taken out of every query but whose file a running scan still
    /// holds. Unlinked by the next [`Chronix::gc`].
    pub(crate) deferred: usize,
    /// Bytes actually reclaimed — the deferred segments' bytes are not
    /// counted, because they are still on the disk.
    pub(crate) bytes_freed: u64,
}

impl Retired {
    /// Segments this pass removed from the database, whether or not their
    /// bytes have gone yet.
    pub(crate) const fn total(self) -> usize {
        self.removed + self.deferred
    }
}

/// The `(shard, measurement)` a compaction task belongs to.
///
/// The picker emits a split group as consecutive tasks in ascending input
/// segment order, and registration order is what the read path uses to decide
/// last-write-wins (`sort_merge_dedup` lets the higher batch index win, and
/// batch index follows the order `reserve_segment_ids()` handed out ids). So
/// two tasks of one group must never be reordered relative to each other,
/// and one must never run in a pass the other misses.
#[must_use]
fn task_group_key(task: &chronix_engine::compaction::CompactionTask) -> (ShardId, &str) {
    (
        task.shard_id,
        task.input_segments
            .first()
            .map(|s| s.measurement.as_str())
            .unwrap_or_default(),
    )
}

/// Bound one compaction pass to `max_tasks` tasks **without splitting a group**.
///
/// Groups are ordered by how much backlog they carry (most segments first, so
/// write backpressure eases soonest); within a band of equal backlog the
/// rotation `cursor` advances so no group is starved, and the band as a whole
/// rotates — rotating individual tasks would separate a group's chunks.
///
/// `max_inflight_bytes` is likewise applied a group at a time: it stops at a
/// group boundary, so a group that starts gets finished. Returns the selected
/// tasks in dispatch order.
///
/// `max_inflight_bytes` is denominated in the task's **estimated decoded
/// footprint** (`estimated_task_footprint_bytes`), matching the unit the cap is
/// split on and the unit `compaction_inflight_bytes` reports. It is deliberately
/// *not* the compressed on-disk `byte_size`: that made the knob inert, since a
/// pass whose real working set measured ~707 MiB reported ~8 MiB and could
/// therefore never reach any byte budget an operator would set. See DEV-9.
#[must_use]
pub(crate) fn select_pass_tasks(
    tasks: Vec<chronix_engine::compaction::CompactionTask>,
    max_tasks: usize,
    cursor: usize,
    max_inflight_bytes: usize,
) -> Vec<chronix_engine::compaction::CompactionTask> {
    // Group while preserving each group's internal (ascending segment) order.
    let mut order: Vec<(ShardId, String)> = Vec::new();
    let mut groups: BTreeMap<(ShardId, String), Vec<chronix_engine::compaction::CompactionTask>> =
        BTreeMap::new();
    for task in tasks {
        // Owned key: `task_group_key` borrows the measurement out of the task.
        let (shard, measurement) = task_group_key(&task);
        let key = (shard, measurement.to_string());
        if !groups.contains_key(&key) {
            order.push(key.clone());
        }
        groups.entry(key).or_default().push(task);
    }

    let backlog = |tasks: &[_]| -> usize {
        tasks
            .iter()
            .map(|t: &chronix_engine::compaction::CompactionTask| t.input_segments.len())
            .sum()
    };
    // Stable sort by descending backlog; `order` keeps ties in picker order so
    // the rotation below is the only thing that can change tie order.
    order.sort_by(|a, b| backlog(&groups[b]).cmp(&backlog(&groups[a])));

    // Rotate whole groups inside each equal-backlog band.
    let mut band_start = 0;
    while band_start < order.len() {
        let severity = backlog(&groups[&order[band_start]]);
        let mut band_end = band_start + 1;
        while band_end < order.len() && backlog(&groups[&order[band_end]]) == severity {
            band_end += 1;
        }
        let len = band_end - band_start;
        let shift = cursor % len;
        order[band_start..band_end].rotate_left(shift);
        band_start = band_end;
    }

    let mut selected = Vec::new();
    let mut inflight = 0_u64;
    for key in order {
        let group = groups
            .remove(&key)
            .expect("every key came from a group that was just inserted");
        let bytes: u64 = group
            .iter()
            .map(chronix_engine::compaction::CompactionTask::estimated_task_footprint_bytes)
            .sum();
        // `max_tasks` and `max_inflight_bytes` are soft bounds with a floor of
        // one whole group. A bound smaller than the smallest group must not
        // starve the queue: refusing everything makes every pass return zero
        // forever, and the split groups cannot be trimmed to fit without
        // reordering a group's chunks, which is the bug this function exists to
        // prevent. A slightly long pass beats a database that never converges.
        let room = selected.is_empty()
            || (max_tasks == 0 || selected.len() + group.len() <= max_tasks)
                && (max_inflight_bytes == 0
                    || inflight.saturating_add(bytes) <= max_inflight_bytes as u64);
        if !room {
            break;
        }
        inflight = inflight.saturating_add(bytes);
        selected.extend(group);
    }
    selected
}

/// The measurement a plan ultimately scans.
///
/// `QueryPlan` is a plain enum with no accessors, and every shape wraps a
/// `Scan` at the bottom, so this walks down to it. An empty name for a plan
/// that has no scan under it, which no export can produce.
#[cfg(feature = "field-encryption")]
fn scan_measurement(plan: &QueryPlan) -> String {
    match plan {
        QueryPlan::Scan { measurement, .. } => measurement.clone(),
        QueryPlan::Limit { source, .. }
        | QueryPlan::Aggregate { source, .. }
        | QueryPlan::Downsample { source, .. } => scan_measurement(source),
        _ => String::new(),
    }
}

#[cfg(test)]
mod pass_selection_tests {
    use super::select_pass_tasks;
    use chronix_core::{SegmentFile, SegmentId, ShardId};
    use chronix_engine::compaction::{CompactionLevel, CompactionTask};
    use chronix_engine::index::SegmentCatalogEntry;

    fn entry(id: u64, shard: i64, measurement: &str, bytes: u64) -> SegmentCatalogEntry {
        SegmentCatalogEntry {
            segment_id: SegmentId(id),
            shard_id: ShardId(shard),
            measurement: measurement.to_string(),
            file: SegmentFile::new(ShardId(shard), &format!("seg_{id}.csx")).unwrap(),
            min_timestamp: 0,
            max_timestamp: 100,
            row_count: 10,
            series_count: 1,
            byte_size: bytes,
            row_group_count: 1,
            column_count: 1,
            column_stats: Vec::new(),
            state: chronix_core::SegmentState::Active,
        }
    }

    /// One chunk of a split group. `segments` are ascending input ids, which is
    /// the order the picker emits and the order registration must follow.
    fn task(shard: i64, measurement: &str, ids: &[u64]) -> CompactionTask {
        CompactionTask {
            shard_id: ShardId(shard),
            input_segments: ids
                .iter()
                .map(|&id| entry(id, shard, measurement, 100))
                .collect(),
            source_level: CompactionLevel::L0,
            target_level: CompactionLevel::L1,
            segments_dir: std::path::PathBuf::from("/out"),
            output: SegmentFile::new(ShardId(shard), "merged.csx").unwrap(),
        }
    }

    fn keys(tasks: &[CompactionTask]) -> Vec<(i64, String, Vec<u64>)> {
        tasks
            .iter()
            .map(|t| {
                (
                    t.shard_id.0,
                    t.input_segments[0].measurement.clone(),
                    t.input_segments.iter().map(|s| s.segment_id.0).collect(),
                )
            })
            .collect()
    }

    /// A group the picker split into chunks must stay contiguous **and** in
    /// ascending segment order after bounding the pass. Registration order is
    /// what the read path uses for last-write-wins (`sort_merge_dedup` lets the
    /// higher batch index win), so reordering chunks makes an older value win
    /// a query. This is the invariant the previous per-task sort/rotate broke.
    #[test]
    fn a_split_group_stays_contiguous_and_in_segment_order() {
        // The **newer** chunk is the bigger one, which is the shape that broke:
        // sorting tasks by descending segment count hoisted `[3, 4, 5]` (newest
        // data) in front of `[1, 2]` (oldest), so the older chunk registered
        // later and won reads. Under the group-atomic rule the picker's
        // ascending order survives.
        let tasks = vec![
            task(0, "hot", &[1, 2]),
            task(0, "hot", &[3, 4, 5]),
            task(0, "cold", &[6]),
            task(0, "cold", &[7]),
        ];
        let out = select_pass_tasks(tasks, 4, 0, 0);
        let got = keys(&out);
        let hot: Vec<usize> = got
            .iter()
            .enumerate()
            .filter(|(_, (_, m, _))| m == "hot")
            .map(|(i, _)| i)
            .collect();
        assert_eq!(hot.len(), 2, "both chunks of `hot` must run in this pass");
        assert_eq!(
            hot[1],
            hot[0] + 1,
            "a group's chunks must stay adjacent or a later chunk registers first: {got:?}"
        );
        assert_eq!(
            got[hot[0]].2,
            vec![1, 2],
            "the older chunk must be dispatched before the newer one: {got:?}"
        );
    }

    /// Pins down *why* the group-atomic rule exists, by running the comparator
    /// this function replaced over the same fixture and showing it picks the
    /// wrong order. Without this, the passing test above could be read as
    /// "the new code happens to work" rather than "the old code was broken".
    ///
    /// The legacy selection sorted individual tasks by descending segment count
    /// (`tasks.sort_by_key(|t| Reverse(t.input_segments.len()))`). A newer chunk
    /// is normally the bigger one, because that is what accumulated more
    /// flushes, so that comparator systematically hoisted newer data ahead of
    /// older data within a split group.
    #[test]
    fn the_legacy_per_task_sort_is_what_broke_last_write_wins() {
        // An array, not a `vec!`: clippy's `useless_vec` flags a `vec!` whose
        // only mutation is in-place sorting, which an array supports too.
        let mut tasks = [
            task(0, "hot", &[1, 2]),
            task(0, "hot", &[3, 4, 5]),
            task(0, "cold", &[6]),
            task(0, "cold", &[7]),
        ];

        // Legacy behaviour, verbatim.
        tasks.sort_by_key(|t| std::cmp::Reverse(t.input_segments.len()));
        let legacy: Vec<Vec<u64>> = tasks
            .iter()
            .map(|t| t.input_segments.iter().map(|s| s.segment_id.0).collect())
            .collect();
        assert_eq!(
            legacy,
            vec![vec![3, 4, 5], vec![1, 2], vec![6], vec![7]],
            "the comparator must hoist the newer `hot` chunk first; if this ever \
             stops being true the fixture no longer demonstrates the hazard"
        );
        // Registration order is what the read path resolves last-write-wins on,
        // so [3,4,5] (new value) registering before [1,2] (old value) means the
        // OLD value wins the duplicate. That is the bug.
        let hot_first_old = legacy
            .iter()
            .position(|ids| ids == &vec![1_u64, 2])
            .expect("old chunk present");
        let hot_first_new = legacy
            .iter()
            .position(|ids| ids == &vec![3_u64, 4, 5])
            .expect("new chunk present");
        assert!(
            hot_first_new < hot_first_old,
            "legacy order put the older chunk first, so it no longer reproduces \
             the bug this test exists to document: {legacy:?}"
        );

        // Fixed behaviour on the identical input: the group keeps picker order.
        let fixed = keys(&select_pass_tasks(
            vec![
                task(0, "hot", &[1, 2]),
                task(0, "hot", &[3, 4, 5]),
                task(0, "cold", &[6]),
                task(0, "cold", &[7]),
            ],
            4,
            0,
            0,
        ));
        let fixed_ids: Vec<Vec<u64>> = fixed.iter().map(|(_, _, ids)| ids.clone()).collect();
        assert_eq!(
            fixed_ids,
            vec![vec![1_u64, 2], vec![3, 4, 5], vec![6], vec![7]],
            "group-atomic selection must dispatch old-then-new"
        );
    }

    /// Truncating to `max_tasks` must never take one chunk of a group and leave
    /// its sibling for the next pass: the sibling would then be registered
    /// later and win reads despite being the older data.
    #[test]
    fn a_group_is_never_split_across_passes() {
        let tasks = vec![
            task(0, "a", &[1, 2]),
            task(0, "a", &[3, 4]),
            task(0, "a", &[5, 6]),
            task(1, "b", &[7, 8]),
        ];
        // `max = 1` is the interesting one: no group fits, so the floor has to
        // let the most-backlogged group through whole rather than return empty.
        let key = |t: &CompactionTask| (t.shard_id.0, t.input_segments[0].measurement.clone());
        let mut totals: std::collections::HashMap<(i64, String), usize> =
            std::collections::HashMap::new();
        for t in &tasks {
            *totals.entry(key(t)).or_default() += 1;
        }
        for max in [1_usize, 2, 3, 4, 5] {
            let out = select_pass_tasks(tasks.clone(), max, 0, 0);
            assert!(
                !out.is_empty(),
                "cap={max}: a bounded pass must never return zero work while groups are ready"
            );
            let mut per_group: std::collections::HashMap<(i64, String), usize> =
                std::collections::HashMap::new();
            for t in &out {
                *per_group.entry(key(t)).or_default() += 1;
            }
            for (group, taken) in per_group {
                assert_eq!(
                    taken, totals[&group],
                    "cap={max} took {taken} of group {group:?}'s {} chunks: {out:?}",
                    totals[&group],
                );
            }
        }
    }

    /// Rotation exists so a starved band gets its turn, and it must move whole
    /// groups: rotating inside a band is fine, rotating tasks is not.
    #[test]
    fn rotation_moves_groups_not_chunks_and_covers_every_group_across_passes() {
        let tasks: Vec<CompactionTask> = (0..4)
            .flat_map(|g| {
                let m = format!("m{g}");
                vec![
                    task(0, &m, &[g * 10 + 1, g * 10 + 2]),
                    task(0, &m, &[g * 10 + 3]),
                ]
            })
            .collect();
        let mut seen = std::collections::HashSet::new();
        for cursor in 0..4 {
            let out = select_pass_tasks(tasks.clone(), 4, cursor, 0);
            assert_eq!(out.len(), 4, "cursor={cursor} must take both groups whole");
            for t in &out {
                seen.insert(t.input_segments[0].measurement.clone());
            }
        }
        assert_eq!(seen.len(), 4, "every group must get a turn");
    }

    /// Footprint estimate for one fixture segment: `row_count` is 10 and
    /// `column_count` is 1, so `10 * (1 * 8 + 156)`.
    const FIXTURE_FOOTPRINT_PER_SEGMENT: u64 = 10 * (8 + 156);

    /// The inflight budget is applied a group at a time for the same reason,
    /// and the first group still gets through when it alone exceeds the budget
    /// — refusing everything would stop convergence entirely.
    #[test]
    fn inflight_budget_stops_at_group_boundaries() {
        let tasks = vec![
            task(0, "a", &[1, 2]),
            task(0, "a", &[3, 4]),
            task(1, "b", &[5, 6]),
        ];
        // Group `a` is 4 segments, `b` is 2, in *footprint* units — the budget is
        // deliberately **not** denominated in the compressed `byte_size` the
        // fixture also carries (100/segment), because that is what made the knob
        // inert: 6 compressed segments = 600 bytes would fit almost any real
        // budget, while the working set those segments actually take is the
        // footprint. `FIXTURE_FOOTPRINT_PER_SEGMENT * 4` is `a`, `* 6` is `a`+`b`.
        let a_foot = FIXTURE_FOOTPRINT_PER_SEGMENT * 4;
        let ab_foot = FIXTURE_FOOTPRINT_PER_SEGMENT * 6;
        assert!(
            a_foot > 600 && ab_foot > 600,
            "fixture must keep the two units distinguishable, otherwise this test              cannot tell footprint from compressed bytes"
        );

        // A budget that fits `a` but not `a`+`b` stops at the group boundary.
        let out = select_pass_tasks(tasks.clone(), 0, 0, usize::try_from(a_foot).unwrap());
        let got = keys(&out);
        assert!(
            got.iter().all(|(_, m, _)| m == "a"),
            "budget must stop at the group boundary: {got:?}"
        );
        assert_eq!(got.len(), 2, "both chunks of `a` run together");

        // The discriminating case: 600 is above the *compressed* total of every
        // task (6 x 100), so a compressed-basis budget would admit all three
        // tasks. Under the footprint basis it cannot even fit the first group,
        // which still runs whole, and excludes `b`.
        let out = select_pass_tasks(tasks.clone(), 0, 0, 600);
        let got = keys(&out);
        assert!(
            got.iter().all(|(_, m, _)| m == "a"),
            "a budget that only fits under the compressed reading must not let `b`              through under the footprint reading: {got:?}"
        );
        assert_eq!(got.len(), 2, "the first group runs whole regardless");

        // A budget that fits everything admits everything.
        let out = select_pass_tasks(tasks, 0, 0, usize::try_from(ab_foot).unwrap());
        assert_eq!(out.len(), 3, "a=budget>=a+b takes every group");

        // A budget that cannot even fit the first group still runs it.
        let out = select_pass_tasks(vec![task(0, "a", &[1, 2]), task(1, "b", &[3, 4])], 0, 0, 1);
        let got = keys(&out);
        // `a` is one task here (two segments, so the picker would not split it),
        // and `b` must be excluded even though the budget cannot fit `a` either.
        assert_eq!(got.len(), 1, "the first group must not be starved");
        assert!(
            got.iter().all(|(_, m, _)| m == "a"),
            "an impossible budget still runs the first group whole: {got:?}"
        );
    }

    /// With no bound every task still runs, and dispatch order is still
    /// most-backlogged-group-first (S3-2) — zero bounds mean "do not truncate",
    /// not "skip the ordering". A group's own chunks keep ascending order.
    #[test]
    fn zero_bounds_run_everything_but_still_order_by_backlog() {
        let tasks = vec![
            task(1, "b", &[5]),
            task(0, "a", &[1, 2]),
            task(0, "a", &[3, 4, 5]),
        ];
        let out = keys(&select_pass_tasks(tasks, 0, 0, 0));
        assert_eq!(
            out,
            vec![
                (0, "a".to_string(), vec![1, 2]),
                (0, "a".to_string(), vec![3, 4, 5]),
                (1, "b".to_string(), vec![5]),
            ],
            "group `a` (5 segments) before `b` (1), chunks ascending inside",
        );
    }
}

/// Manual catalog diagnostics.
///
/// These do not run in CI: they need a database directory and write a file
/// outside the test's temporary tree. The compaction model consumes the CSV
/// this produces, so the column names are part of the contract with
/// `examples/compaction_policy_model.rs`.
#[cfg(test)]
mod diagnostic_tests {
    use std::io::Write;

    use chronix_core::{ChronixConfig, SegmentState};

    use crate::Chronix;

    fn csv_field(value: &str) -> String {
        if value.contains([',', '"', '\n', '\r']) {
            format!("\"{}\"", value.replace('"', "\"\""))
        } else {
            value.to_owned()
        }
    }

    /// Dump every active segment, oldest id first, as the CSV the policy
    /// model's `--snapshot` mode reads.
    ///
    /// ```bash
    /// CHRONIX_DUMP_DIR=/path/to/data CHRONIX_DUMP_OUT=/tmp/segments.csv \
    ///   cargo test -j 2 -p chronix --lib dump_active_segments_csv -- --ignored --nocapture
    /// ```
    #[test]
    #[ignore = "manual diagnostic: set CHRONIX_DUMP_DIR and CHRONIX_DUMP_OUT"]
    fn dump_active_segments_csv() {
        let dir = std::env::var("CHRONIX_DUMP_DIR")
            .expect("CHRONIX_DUMP_DIR must name a Chronix data directory");
        let out = std::env::var("CHRONIX_DUMP_OUT").expect("CHRONIX_DUMP_OUT must name the CSV");
        let db = Chronix::open(ChronixConfig {
            data_dir: dir.into(),
            read_only: true,
            ..ChronixConfig::default()
        })
        .expect("the read-only open must succeed");

        let catalog = db.catalog.read();
        let mut segments: Vec<_> = catalog
            .all_segments()
            .into_iter()
            .filter(|entry| entry.state == SegmentState::Active)
            .collect();
        segments.sort_by_key(|entry| entry.segment_id);

        let file = std::fs::File::create(&out).expect("the output CSV must be creatable");
        let mut writer = std::io::BufWriter::new(file);
        writeln!(
            writer,
            "segment_id,shard,measurement,row_count,byte_size,column_count,min_ts,max_ts"
        )
        .expect("the header write must succeed");
        for entry in &segments {
            writeln!(
                writer,
                "{},{},{},{},{},{},{},{}",
                entry.segment_id.0,
                entry.shard_id.0,
                csv_field(&entry.measurement),
                entry.row_count,
                entry.byte_size,
                entry.column_count,
                entry.min_timestamp,
                entry.max_timestamp
            )
            .expect("a segment row write must succeed");
        }
        writer.flush().expect("the CSV flush must succeed");
        eprintln!("wrote {} active segments to {out}", segments.len());
    }
}

/// Compaction convergence: terminal pairs and the refusal memo.
#[cfg(test)]
mod refusal_tests {
    use std::path::PathBuf;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use chronix_core::{ChronixConfig, SegmentFile, SegmentId, SegmentState, ShardId};
    use chronix_engine::compaction::{CompactionError, CompactionLevel, CompactionTask};
    use chronix_engine::index::SegmentCatalogEntry;

    use crate::prelude::*;
    use crate::{Chronix, fields, tags};

    fn open_db(dir: &tempfile::TempDir, max_input_bytes: usize) -> Chronix {
        let config = ChronixConfig::builder()
            .data_dir(dir.path())
            .compaction_count_trigger(2)
            .compaction_size_tier_threshold(2)
            .compaction_max_input_bytes(max_input_bytes)
            .maintenance_interval(Duration::ZERO)
            .build()
            .expect("test config");
        Chronix::open(config).expect("test database")
    }

    fn failed_task(ids: &[u64]) -> CompactionTask {
        let input_segments = ids
            .iter()
            .map(|&id| SegmentCatalogEntry {
                segment_id: SegmentId(id),
                shard_id: ShardId(0),
                measurement: "m".to_owned(),
                file: SegmentFile::new(ShardId(0), &format!("seg_{id}.csx")).expect("fixture name"),
                min_timestamp: 0,
                max_timestamp: 0,
                row_count: 10,
                series_count: 1,
                byte_size: 100,
                row_group_count: 1,
                column_count: 1,
                column_stats: Vec::new(),
                state: SegmentState::Active,
            })
            .collect();
        CompactionTask {
            shard_id: ShardId(0),
            input_segments,
            source_level: CompactionLevel::L0,
            target_level: CompactionLevel::L1,
            segments_dir: PathBuf::from("/out"),
            output: SegmentFile::new(ShardId(0), "merged.csx").expect("fixture name"),
        }
    }

    #[test]
    fn a_refused_input_set_is_not_selected_again() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = open_db(&dir, 256 * 1024 * 1024);
        let key = SeriesKey::new("m", tags! { "h" => "a" }).expect("series");
        for point in 0..2 {
            db.insert(&Point::new(key.clone(), fields! { "v" => 1.0 }, point + 1).expect("point"))
                .expect("insert");
            db.flush().expect("flush");
        }

        let ids: Vec<u64> = db
            .catalog
            .read()
            .all_segments()
            .into_iter()
            .filter(|entry| entry.state == SegmentState::Active)
            .map(|entry| entry.segment_id.0)
            .collect();
        assert_eq!(ids.len(), 2, "one segment per flush");
        {
            let mut refused = db.compaction_refused_tasks.lock();
            refused.push(ids.iter().copied().collect());
            db.compaction_refused_tasks_pending
                .store(refused.len(), Ordering::Relaxed);
        }

        let completed = db.compact().expect("compact");
        assert_eq!(completed, 0, "the only task repeats a refused set");
        assert_eq!(db.statistics().compaction_refused_tasks_pending, 1);
    }

    #[test]
    fn an_input_too_large_result_is_memoized() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = open_db(&dir, 256 * 1024 * 1024);
        let task = failed_task(&[1, 2]);
        let mut lease = db.segment_leases.acquire(std::iter::empty::<SegmentId>());
        let mut completed = 0;
        let mut merged = 0;

        db.apply_compaction_results(
            &[task],
            vec![Err(CompactionError::InputTooLarge {
                loaded_bytes: 100,
                limit_bytes: 10,
            })],
            &mut lease,
            &mut completed,
            &mut merged,
        )
        .expect("apply failure");

        assert_eq!(db.statistics().compaction_task_failures_total, 1);
        assert_eq!(db.statistics().compaction_refused_tasks_pending, 1);
    }

    #[test]
    fn unmergeable_pairs_are_reported_from_the_last_pass() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = open_db(&dir, 8_000);
        let key = SeriesKey::new("m", tags! { "h" => "a" }).expect("series");
        for segment in 0..3 {
            for row in 0..300 {
                db.insert(
                    &Point::new(key.clone(), fields! { "v" => 1.0 }, segment * 1_000 + row)
                        .expect("point"),
                )
                .expect("insert");
            }
            db.flush().expect("flush");
        }

        let completed = db.compact().expect("compact");
        assert_eq!(completed, 0);
        assert_eq!(db.statistics().compaction_unmergeable_pairs, 2);
    }
}
