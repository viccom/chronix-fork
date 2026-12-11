//! Write-path methods for [`Chronix`] — admission, schema, durability, memtable.
//!
//! The order is the design:
//!
//! 1. **Admission** decides, for every point, whether it is accepted at all:
//!    the database is open, the memtable and WAL have room, the timestamp is
//!    inside the out-of-order window, and the series fits the cardinality
//!    budget. Nothing is durable yet, so a rejection costs nothing — and a
//!    rejected point cannot come back. That ordering is load-bearing:
//!    replay bypasses the window check (the active shard is unknown at that
//!    point), so anything appended to the WAL *is* accepted, whatever the
//!    caller was told.
//! 2. **Schema** registration is transactional per batch, and the columns a
//!    batch adds are persisted to the catalog manifest before any data that
//!    needs them is written. The manifest is the schema's only durable
//!    record; there is no schema entry in the data WAL.
//! 3. **WAL** append — one record for the batch — is the acknowledgement.
//! 4. **Memtable** insertion of what the WAL holds, unconditionally.

use std::collections::{HashMap, HashSet};

use metrics::{counter, gauge, histogram};
use tracing::{debug, warn};

use chronix_core::{Point, SeriesKey, Timestamp, wal_encode_write_point};
#[cfg(feature = "streaming")]
use chronix_streaming::cdc::CdcEvent;

use crate::error::{DbError, InsertResult, Result};

/// A batch's claim on the cardinality budget, released unless committed.
///
/// Admission runs before the schema check and before the WAL append, and a
/// batch can still be refused after it has taken its slots — a field whose
/// type conflicts with the column is the ordinary case, and a device that
/// retries such a write every cycle would otherwise ratchet the counter
/// upward until the database refused every *new* series while holding no
/// data for the ones it had charged. Dropping an uncommitted reservation
/// returns exactly what this batch added, and nothing else.
pub(super) struct SeriesReservation<'a> {
    db: &'a super::Chronix,
    /// The series this batch added to `known_series`.
    reserved: Vec<String>,
    /// `(measurement, namespace)` pairs this batch newly added to the
    /// namespace index. Only a pair this batch introduced may be removed, so
    /// a measurement another namespace holder already knew about survives.
    new_measurements: Vec<(String, String)>,
    committed: bool,
}

impl SeriesReservation<'_> {
    /// A reservation that claimed nothing — the steady-state batch.
    fn empty(db: &super::Chronix) -> SeriesReservation<'_> {
        SeriesReservation {
            db,
            reserved: Vec::new(),
            new_measurements: Vec::new(),
            committed: false,
        }
    }

    /// Keep the claim. The write path calls this the moment the WAL has
    /// taken the record: the points are then acknowledged, and whatever
    /// fails afterwards still has to leave them counted.
    fn commit(&mut self) {
        self.committed = true;
    }
}

impl Drop for SeriesReservation<'_> {
    fn drop(&mut self) {
        if self.committed || self.reserved.is_empty() {
            return;
        }
        // The same lock admission is taken under, so no concurrent batch can
        // be counted against a half-rolled-back set.
        let _admission = self.db.admission.lock();
        for canonical in &self.reserved {
            self.db.known_series.remove(canonical.as_str());
            if let Some((_, namespace)) = crate::db::accessors::split_canonical(canonical) {
                if let Some(mut count) = self.db.namespace_series.get_mut(namespace) {
                    *count = count.saturating_sub(1);
                }
                self.db
                    .namespace_series
                    .remove_if(namespace, |_, count| *count == 0);
            }
        }
        for (measurement, namespace) in &self.new_measurements {
            if let Some(set) = self.db.namespace_measurements.get(namespace) {
                set.remove(measurement.as_str());
            }
            self.db
                .namespace_measurements
                .remove_if(namespace, |_, set| set.is_empty());
        }
        metrics::counter!("chronix_cardinality_reservation_rolled_back_total")
            .increment(self.reserved.len() as u64);
    }
}

impl super::Chronix {
    /// Insert a single data point.
    ///
    /// Equivalent to [`insert_batch`](Self::insert_batch) with one point,
    /// with a rejection reported as the error rather than as a partial
    /// result.
    ///
    /// # Deduplication
    ///
    /// Writes are not deduplicated. If the same `(series, timestamp)` is
    /// written twice, the later write wins at read time — on every read
    /// path — and compaction drops the older copy.
    ///
    /// # Errors
    ///
    /// Returns an error if the database is closed, the write is refused by
    /// admission control, the point's timestamp is outside the out-of-order
    /// window, the series would exceed the cardinality budget, a field's
    /// type conflicts with the schema, or the WAL append fails. In every
    /// case nothing was written.
    #[must_use = "insert errors indicate data loss"]
    pub fn insert(&self, point: &Point) -> Result<()> {
        let result = self.insert_batch(std::slice::from_ref(point))?;
        match result.rejected.into_iter().next() {
            None => Ok(()),
            Some((_, err)) => Err(err),
        }
    }

    /// Insert a batch of data points.
    ///
    /// The accepted points are written to the WAL as **one** record and
    /// then inserted into the memtable; the rejected ones are reported in
    /// [`InsertResult::rejected`] with their reasons. This is significantly
    /// cheaper than calling [`insert`](Self::insert) in a loop — one fsync
    /// under `FsyncPolicy::PerBatch` instead of one per point.
    ///
    /// # Errors
    ///
    /// Returns an error — and writes nothing — if the database is closed,
    /// admission control refuses the write, the batch would exceed the
    /// cardinality budget, any field's type conflicts with the schema, or
    /// the WAL append fails. Under `FsyncPolicy::Periodic` "written" means
    /// in the operating system's buffers; the periodic sync makes it
    /// durable.
    #[must_use = "insert_batch errors indicate data loss"]
    pub fn insert_batch(&self, points: &[Point]) -> Result<InsertResult> {
        self.write_batch(points, true)
    }

    /// Insert points **outside** the out-of-order window.
    ///
    /// Live ingestion is held to `±ooo_shard_tolerance` shards of the newest
    /// write, which keeps segments time-partitioned and open memtables bounded.
    /// Importing history — a migration, a device's offline backlog, a rollup
    /// materialised for a closed window — goes through here instead; the shards
    /// it touches are opened, flushed and compacted like any other.
    ///
    /// Admission control, the cardinality budget, the schema and one WAL record
    /// per call apply exactly as for [`insert_batch`](Self::insert_batch). The
    /// only per-point rejection is a timestamp beyond `future_write_tolerance`,
    /// and it is reported. Backfilling a rollup's source below its watermark
    /// marks those buckets for re-materialisation (see
    /// [`materialise_rollups`](Self::materialise_rollups)).
    ///
    /// # Errors
    ///
    /// As [`insert_batch`](Self::insert_batch).
    #[must_use = "backfill errors indicate data loss"]
    pub fn backfill(&self, points: &[Point]) -> Result<InsertResult> {
        let _writer = self.rollup_pass.read();
        self.backfill_in_pass(points)
    }

    /// The caller holds the rollup gate for a correction or materialisation.
    pub(super) fn backfill_in_pass(&self, points: &[Point]) -> Result<InsertResult> {
        self.write_batch(points, false)
    }

    /// Declare a field column before anything is written to it.
    ///
    /// Chronix is schema-on-write: a measurement's columns appear as the
    /// first point that carries them is written, and for a float or a
    /// counter that is all anyone needs. A **decimal** column is the
    /// exception, because its scale is part of its type and is fixed by
    /// whatever creates the column. Letting the first meter reading decide
    /// how many fractional digits a settlement register keeps is a coin
    /// toss: a device that happens to report `231.4` first pins the column
    /// at one digit, and `231.45` is then refused for ever.
    ///
    /// Declaring it makes that a decision:
    ///
    /// ```no_run
    /// # use chronix::Chronix;
    /// # use chronix_core::{ChronixConfig, ColumnType};
    /// # let config = ChronixConfig::builder().data_dir("/tmp/d").build().unwrap();
    /// # let db = Chronix::open(config).unwrap();
    /// // A quarter-hour register under BK 618-25-02, in kWh to four places.
    /// db.declare_field("meter", "z1nb_q", ColumnType::Decimal { scale: 4 })?;
    /// # Ok::<(), chronix::DbError>(())
    /// ```
    ///
    /// The measurement is created if it does not exist. Declaring a column
    /// that already exists with exactly this type is a no-op; declaring one
    /// that exists with a different type — including a different decimal
    /// scale — is an error, because that is a type change and Chronix does
    /// not have those.
    ///
    /// # Errors
    ///
    /// Returns an error if the database is closed, the column exists with a
    /// different type, the name is invalid or reserved, or the catalog
    /// cannot be written.
    pub fn declare_field(
        &self,
        measurement: &str,
        field: &str,
        column_type: chronix_core::ColumnType,
    ) -> Result<()> {
        self.ensure_writable("declaring a field")?;
        self.check_open()?;
        let actions = self.schema.declare_field(measurement, field, column_type)?;
        if !actions.is_empty() {
            self.persist_schema_actions(&actions)?;
        }
        Ok(())
    }

    /// Write the schemas the given actions touched to the catalog manifest.
    ///
    /// The manifest is a schema's only durable record, and it is written
    /// before any data that needs it.
    fn persist_schema_actions(&self, actions: &[chronix_core::schema::SchemaAction]) -> Result<()> {
        let measurements: HashSet<&str> = actions
            .iter()
            .map(|a| match a {
                chronix_core::schema::SchemaAction::CreateMeasurement(ms) => ms.measurement(),
                chronix_core::schema::SchemaAction::AddColumn { measurement, .. } => {
                    measurement.as_str()
                }
            })
            .collect();
        let mut catalog = self.catalog.write();
        for measurement in measurements {
            if let Some(ms) = self.schema.lookup(measurement) {
                catalog
                    .set_schema((*ms).clone())
                    .map_err(|e| DbError::Internal(format!("persisting schema: {e}")))?;
            }
        }
        Ok(())
    }

    /// The write path. `enforce_window` is the only difference between a
    /// live insert and a backfill.
    fn write_batch(&self, points: &[Point], enforce_window: bool) -> Result<InsertResult> {
        self.ensure_writable("insert")?;
        let start = std::time::Instant::now();
        self.check_open()?;
        if points.is_empty() {
            return Ok(InsertResult::default());
        }
        self.apply_backpressure();
        self.check_admission()?;

        // ── 1. Admission, per point, before anything is durable ────────
        //
        // A timestamp ahead of the wall clock is refused first, whether or not the
        // window is enforced: admitting one would anchor the out-of-order window
        // there and reject every real write after it.
        let future_limit = Self::now_ns().saturating_add(
            i64::try_from(self.config.future_write_tolerance.as_nanos()).unwrap_or(i64::MAX),
        );
        let mut rejected: Vec<(usize, DbError)> = Vec::new();
        let mut admitted: Vec<&Point> = Vec::with_capacity(points.len());
        for (i, point) in points.iter().enumerate() {
            if point.timestamp() > future_limit {
                rejected.push((
                    i,
                    DbError::FutureTimestamp {
                        timestamp: point.timestamp(),
                        limit: future_limit,
                    },
                ));
                continue;
            }
            if !enforce_window {
                admitted.push(point);
                continue;
            }
            match self.shards.admit(point.timestamp()) {
                Ok(_) => admitted.push(point),
                Err(e) => rejected.push((i, e.into())),
            }
        }
        if admitted.is_empty() {
            counter!("chronix_write_rejected_points_total").increment(rejected.len() as u64);
            return Ok(InsertResult {
                accepted: 0,
                rejected,
            });
        }
        // Reserved here, committed when the WAL takes the record: everything
        // between this call and that append can still refuse the batch, and a
        // refused batch must not keep the slots it claimed.
        let mut series_reservation = self.check_cardinality(&admitted)?;

        // ── 2. Schema: all of the batch or none of it, persisted first ──
        let actions = match self.schema.register_batch(&admitted) {
            Ok(actions) => actions,
            Err(e @ chronix_core::SchemaError::TypeConflict { .. }) => {
                counter!("chronix_field_type_conflicts_total").increment(1);
                warn!(error = %e, "field type conflict — rejecting batch");
                return Err(e.into());
            }
            Err(e) => return Err(e.into()),
        };
        if !actions.is_empty() {
            self.persist_schema_actions(&actions)?;
        }

        // ── 2b. Decimals take their column's scale, before the WAL ─────
        //
        // A decimal column stores one number of fractional digits. A value
        // that arrived with fewer is widened here — `1.5` into a scale-4
        // column becomes `1.5000` — so that the WAL record, the memtable
        // batch and every segment written from it agree. Without it two
        // segments of the same column could carry different scales, and a
        // scan across them could not produce one Arrow schema.
        //
        // A batch with no decimal fields returns `None` and copies nothing,
        // which is every batch on the ordinary metrics path.
        let normalized = self.schema.normalize_decimals(&admitted)?;
        let admitted: Vec<&Point> = match &normalized {
            Some(points) => points.iter().collect(),
            None => admitted,
        };

        // ── 3. WAL: one record, one acknowledgement ────────────────────
        // An encrypted column's values are sealed before they reach the
        // log, so the WAL never holds them in the clear.
        #[cfg(feature = "field-encryption")]
        let sealed = match &self.field_encryption {
            Some(e) => super::wal_seal::seal_batch(&admitted, &e.writer)?,
            None => None,
        };
        #[cfg(not(feature = "field-encryption"))]
        let sealed: Option<Vec<Vec<u8>>> = None;
        let payloads: Vec<Vec<u8>> = if let Some(sealed) = sealed {
            sealed
        } else {
            let mut payloads = Vec::with_capacity(admitted.len());
            for point in &admitted {
                payloads.push(wal_encode_write_point(point).map_err(|e| {
                    DbError::Internal(format!("Failed to serialize WAL entry: {e}"))
                })?);
            }
            payloads
        };
        let refs: Vec<&[u8]> = payloads.iter().map(Vec::as_slice).collect();
        // The write epoch covers the gap between the WAL append and the
        // memtable insert. A flush computing the WAL floor takes it for
        // write, so it can never see a record that is durable but in no
        // memtable yet — the state in which a floor raised past it loses
        // the record at the next crash.
        let _in_flight = self.write_epoch.read();
        let wal_seq = self.wal.append_batch(&refs)?;
        // The acknowledgement happened. From here the points are durable and
        // will be replayed if the process dies before the memtable insert, so
        // the series are real and the reservation commits — an insert failure
        // after this point must *not* release them, or the next flush's floor
        // could pass records that are no longer counted.
        series_reservation.commit();

        // ── 4. Memtable: what the WAL holds is inserted ───────────────
        #[cfg(feature = "streaming")]
        let has_cdc_subscribers = self.cdc_bus.subscriber_count() > 0;
        #[cfg(feature = "streaming")]
        let mut cdc_events: Vec<CdcEvent> = Vec::new();
        for point in &admitted {
            self.shards.insert_admitted(point, wal_seq)?;
            #[cfg(feature = "streaming")]
            if has_cdc_subscribers {
                cdc_events.push(CdcEvent::PointWritten {
                    measurement: point.series_key().measurement().to_string(),
                    tags: point
                        .series_key()
                        .tags()
                        .iter()
                        .map(|(k, v)| (k.to_string(), v.to_string()))
                        .collect(),
                    fields: point
                        .fields()
                        .iter()
                        .map(|(k, v)| (k.to_string(), v.clone()))
                        .collect(),
                    timestamp: point.timestamp(),
                    seq: 0,
                });
            }
            if self.lvc_enabled_for(point.series_key().measurement()) {
                // Create cache entries only on the read path: a cold restart
                // followed by an out-of-order point must not make that older
                // point the cached answer (see `LastValueCache::update_if_present`).
                self.lvc.update_if_present(point);
            }
        }
        #[cfg(feature = "streaming")]
        if !cdc_events.is_empty() {
            self.cdc_bus.publish_batch(&mut cdc_events);
        }

        drop(_in_flight);

        // A write below a rollup's watermark changes a bucket that has
        // already been aggregated. Record the range so the next
        // materialisation pass recomputes exactly those buckets: without
        // it, importing history or replaying a device's offline backlog
        // left the rollup tiers silently stale for ever, and retention then
        // dropped the raw data they were supposed to summarise.
        // A detector judges each point once, when it has settled; one that
        // lands at or below a detector's watermark is never judged, and is
        // counted so the silence is visible.
        self.count_late_detector_points(&admitted);
        if !enforce_window {
            self.invalidate_rollups_for(&admitted);
        }

        self.maybe_flush();

        if !rejected.is_empty() {
            counter!("chronix_write_rejected_points_total").increment(rejected.len() as u64);
            debug!(
                accepted = admitted.len(),
                rejected = rejected.len(),
                "partial insert: some points fell outside the out-of-order window"
            );
        }
        histogram!("chronix_write_duration_seconds").record(start.elapsed().as_secs_f64());
        Ok(InsertResult {
            accepted: admitted.len(),
            rejected,
        })
    }

    /// Scan the memtable for points in the given time range.
    ///
    /// This is a low-level method that only reads from the in-memory
    /// buffers, not from persisted segments. For full queries, use
    /// [`execute`](Self::execute).
    pub fn scan_memtable(
        &self,
        series_key: &SeriesKey,
        min_ts: Timestamp,
        max_ts: Timestamp,
    ) -> Vec<Point> {
        self.shards.scan(series_key, min_ts, max_ts)
    }

    /// Apply compaction back-pressure when L0 segments pile up.
    ///
    /// Yields for a linearly escalating delay once the segment count
    /// exceeds the heavy threshold; the delay drops back to zero as
    /// compaction catches up.
    ///
    /// This blocks the current OS thread. Callers from async code must use
    /// `spawn_blocking` or `block_in_place` so a tokio worker is not
    /// stalled.
    fn apply_backpressure(&self) {
        // The count that compaction can reduce: the most segments any one (shard,
        // measurement) has. The catalog's total only grows, one per shard, so it
        // would throttle writes with nothing to compact.
        let l0_count = {
            let catalog = self.catalog.read();
            // Rate-capped on purpose: this runs on every write batch, and the
            // exact count is O(total segments) (103 ms at the 30-day shape).
            // Staleness is bounded by GROUP_MAX_SCAN_INTERVAL_MS and the value
            // only picks a sleep. Reporting paths must use the exact accessor
            // instead -- see that method's doc for why the split exists.
            catalog.max_segments_per_shard_measurement_for_backpressure()
        };
        let delay = self.compaction_picker.backpressure_delay_ms(l0_count);
        gauge!("chronix_compaction_backpressure_active").set(f64::from(u8::from(delay > 0)));
        if delay > 0 {
            debug!(l0_count, delay_ms = delay, "Write backpressure applied");
            std::thread::park_timeout(std::time::Duration::from_millis(delay));
        }
    }

    /// Write admission control — reject writes when the system is
    /// overloaded rather than accepting them and degrading.
    ///
    /// Returns [`DbError::TransientOverload`] when memtable memory is at
    /// `max_memtable_memory` (a flush is signalled and will resolve it) and
    /// [`DbError::PersistentOverload`] when the WAL writer is poisoned by an
    /// fsync failure, which needs the database reopened. A WAL that is full
    /// (`max_unflushed_wals` files) surfaces as the append error itself.
    ///
    /// **Which of the two a full memtable is depends on the background
    /// threads.** `TransientOverload` is a promise — "back off, the flush that
    /// clears this is already signalled" — and it is only true while the flush
    /// thread is left to perform the flush. If a background thread has ended,
    /// the database is degraded and has to be reopened, so the honest answer is
    /// the persistent one. The server renders the two differently on purpose:
    /// `Retry-After: 1` against `Retry-After: 60` and a message naming the
    /// remedy.
    fn check_admission(&self) -> Result<()> {
        let mem = self.shards.total_memory();
        let max_mem = self.config.max_memtable_memory;
        if mem >= max_mem {
            warn!(
                memtable_bytes = mem,
                max_memtable_memory = max_mem,
                "write rejected — memtable memory at capacity"
            );
            counter!("chronix_write_admission_rejected_total", "reason" => "memtable_full")
                .increment(1);
            if let Some(thread) = self.dead_background_thread() {
                return Err(DbError::PersistentOverload {
                    reason: format!(
                        "memtable memory at capacity ({mem} bytes >= {max_mem} bytes limit) and \
                         the {} thread is not running, so {}; reopen the database",
                        thread.name(),
                        thread.consequence(),
                    ),
                });
            }
            self.wake_flush();
            return Err(DbError::TransientOverload {
                reason: format!(
                    "memtable memory at capacity ({mem} bytes >= {max_mem} bytes limit)"
                ),
            });
        }

        if self.wal.is_poisoned() {
            counter!("chronix_write_admission_rejected_total", "reason" => "wal_poisoned")
                .increment(1);
            return Err(DbError::PersistentOverload {
                reason: "the WAL writer is poisoned after an fsync failure; reopen the database"
                    .into(),
            });
        }
        Ok(())
    }

    /// Admit the net-new series of a batch against the namespace limits and
    /// the cardinality budget, atomically: either every new series is
    /// registered or none is.
    ///
    /// `known_series` is the only cardinality bookkeeping in the engine, and
    /// it is exact — rebuilt from the segment sidecars at open and kept in
    /// step by writes and whole-series deletes, which rewrite the sidecars
    /// so the count survives a restart. A namespace's usage is the same set
    /// counted by its `__namespace__` tag, so the two limits can never
    /// disagree about what exists.
    ///
    /// A batch whose series are all known — every steady-state write — does
    /// the containment check and returns, taking no lock. Otherwise the
    /// admission lock is held from recomputing the new set to inserting it:
    /// without it two batches could each see room and both insert.
    ///
    /// The registration is a **reservation**: the returned guard releases
    /// what this batch claimed unless it commits it with
    /// [`SeriesReservation::commit`], which the write path does the moment the
    /// WAL takes the record. Admission runs before the schema check and
    /// before the WAL, so a batch can be refused after it has consumed slots,
    /// and the series it claimed hold no data — the budget would ratchet
    /// upward on every retry of a rejected write.
    fn check_cardinality(&self, points: &[&Point]) -> Result<SeriesReservation<'_>> {
        let is_new = |p: &&&Point| !self.known_series.contains(p.series_key().canonical_form());
        if !points.iter().any(|p| is_new(&p)) {
            return Ok(SeriesReservation::empty(self));
        }
        let _admission = self.admission.lock();

        // Recomputed under the lock: another writer may have admitted some.
        let new_canonicals: HashSet<&str> = points
            .iter()
            .filter(is_new)
            .map(|p| p.series_key().canonical_form())
            .collect();
        if new_canonicals.is_empty() {
            return Ok(SeriesReservation::empty(self));
        }

        // ── Namespace limits first: the refusal a writer can act on ──
        if !self.namespace_limits.is_empty() {
            let mut per_namespace: HashMap<&str, (u64, HashSet<&str>)> = HashMap::new();
            for canonical in &new_canonicals {
                let Some((measurement, namespace)) =
                    crate::db::accessors::split_canonical(canonical)
                else {
                    continue;
                };
                if namespace.is_empty() {
                    continue; // an untagged series is never namespace-limited
                }
                let entry = per_namespace.entry(namespace).or_default();
                entry.0 += 1;
                let known = self
                    .namespace_measurements
                    .get(namespace)
                    .is_some_and(|set| set.contains(measurement));
                if !known {
                    entry.1.insert(measurement);
                }
            }
            for (namespace, (new_series, new_measurements)) in &per_namespace {
                let Some(limits) = self.namespace_limits.get(*namespace).map(|l| *l) else {
                    continue;
                };
                let current = self
                    .namespace_series
                    .get(*namespace)
                    .map_or(0, |n| *n as u64);
                if current + new_series > limits.max_series {
                    counter!("chronix_namespace_quota_refusals_total", "resource" => "series_count")
                        .increment(1);
                    return Err(DbError::NamespaceQuotaExceeded {
                        namespace: (*namespace).to_string(),
                        resource: crate::error::QuotaResource::SeriesCount,
                        current,
                        limit: limits.max_series,
                    });
                }
                let current = self
                    .namespace_measurements
                    .get(*namespace)
                    .map_or(0, |set| set.len() as u64);
                let limit = u64::from(limits.max_measurements);
                if !new_measurements.is_empty() && current + new_measurements.len() as u64 > limit {
                    counter!("chronix_namespace_quota_refusals_total", "resource" => "measurements")
                        .increment(1);
                    return Err(DbError::NamespaceQuotaExceeded {
                        namespace: (*namespace).to_string(),
                        resource: crate::error::QuotaResource::Measurements,
                        current,
                        limit,
                    });
                }
            }
        }

        // ── Then the database budget ──
        let limit = self.config.max_series_cardinality;
        let current = self.known_series.len();
        let new_total = current + new_canonicals.len();
        if new_total > limit {
            return Err(DbError::CardinalityExceeded { current, limit });
        }
        Self::cardinality_early_warning(new_total, limit);
        let mut reserved = Vec::with_capacity(new_canonicals.len());
        let mut new_measurements = Vec::new();
        for canonical in new_canonicals {
            // Insert first and charge only what this call actually added. The
            // namespace count must stay "the number of known_series entries
            // carrying this namespace", and a series a concurrent pass already
            // owns was charged by that pass, not by us.
            if !self.known_series.insert(canonical.to_string()) {
                continue;
            }
            // The namespace indexes are derived from the same set, so they are
            // maintained at the one point a series becomes known rather than
            // recomputed — otherwise the SQL planner's per-reference lookup
            // would be a scan of every series.
            let measurement_is_new = match crate::db::accessors::split_canonical(canonical) {
                Some((measurement, namespace)) => {
                    let known = self
                        .namespace_measurements
                        .get(namespace)
                        .is_some_and(|set| set.contains(measurement));
                    *self
                        .namespace_series
                        .entry(namespace.to_string())
                        .or_insert(0) += 1;
                    !known
                }
                None => false,
            };
            crate::db::accessors::record_series(&self.namespace_measurements, canonical);
            if measurement_is_new
                && let Some((measurement, namespace)) =
                    crate::db::accessors::split_canonical(canonical)
            {
                new_measurements.push((measurement.to_string(), namespace.to_string()));
            }
            reserved.push(canonical.to_string());
        }
        Ok(SeriesReservation {
            db: self,
            reserved,
            new_measurements,
            committed: false,
        })
    }

    /// Mark the rollup buckets covering these points as needing
    /// recomputation, if any rollup is fed by their measurement and has
    /// already passed them.
    fn invalidate_rollups_for(&self, points: &[&Point]) {
        let mut ranges: HashMap<&str, (i64, i64)> = HashMap::new();
        for point in points {
            let entry = ranges
                .entry(point.series_key().measurement())
                .or_insert((point.timestamp(), point.timestamp()));
            entry.0 = entry.0.min(point.timestamp());
            entry.1 = entry.1.max(point.timestamp());
        }
        let mut changed: Vec<String> = Vec::new();
        {
            let mut reg = self.rollup_registry.write();
            for (measurement, (lo, hi)) in ranges {
                changed.extend(reg.invalidate_source_range(measurement, lo, hi.saturating_add(1)));
            }
        }
        if changed.is_empty() {
            return;
        }
        if let Err(e) = self.persist_rollup_states(&changed) {
            warn!(error = %e, "could not persist rollup invalidations");
        } else {
            counter!("chronix_rollup_invalidations_total").increment(changed.len() as u64);
        }
    }

    /// The wall clock in nanoseconds since the epoch.
    pub(super) fn now_ns() -> i64 {
        i64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos(),
        )
        .unwrap_or(i64::MAX)
    }

    /// Emit early-warning logs when cardinality approaches the limit.
    fn cardinality_early_warning(current: usize, limit: usize) {
        let pct = (current as f64 / limit as f64) * 100.0;
        if pct >= 90.0 {
            tracing::error!(
                current,
                limit,
                "series cardinality at {pct:.0}% of limit — writes will soon be rejected"
            );
            metrics::gauge!("chronix_cardinality_pct").set(pct);
        } else if pct >= 80.0 {
            tracing::warn!(
                current,
                limit,
                "series cardinality at {pct:.0}% of limit — approaching rejection threshold"
            );
            metrics::gauge!("chronix_cardinality_pct").set(pct);
        }
    }

    /// Wake the dedicated flush thread when the memtable is over its flush
    /// threshold. Non-blocking: the flush happens on that thread.
    fn maybe_flush(&self) {
        let mem = self.shards.total_memory();
        gauge!("chronix_memtable_memory_bytes").set(mem as f64);
        if mem > self.config.memtable_flush_threshold {
            self.wake_flush();
        }
        // Past 90 % of the hard limit, say so: the next writes will be
        // refused by admission control until the flush lands.
        let emergency_threshold = self.config.max_memtable_memory * 9 / 10;
        if mem > emergency_threshold {
            warn!(
                memtable_bytes = mem,
                max_memtable_memory = self.config.max_memtable_memory,
                "memtable memory exceeds 90% of max — triggering emergency flush"
            );
            counter!("chronix_memtable_emergency_flush_total").increment(1);
            self.wake_flush();
        }
    }
}
