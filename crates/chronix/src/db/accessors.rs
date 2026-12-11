//! Accessor methods (getters / setters) for [`Chronix`].

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use crate::error::{DbError, Result};

use metrics::gauge;

use chronix_core::{ChronixConfig, MeasurementSchema, SchemaRegistry};
#[cfg(feature = "streaming")]
use chronix_streaming::cdc::{EventBus, FilteredSubscription, SubscriptionFilter};

use super::{Chronix, DatabaseStatistics};

/// A read-only snapshot of one active segment.
///
/// Returned by [`Chronix::segments`] and [`Chronix::segments_of`]. It is an
/// owned copy taken under the catalog lock and handed back after it is
/// released, so holding one cannot block a flush, a compaction or a
/// retention pass — and cannot deadlock against them.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SegmentInfo {
    /// The measurement whose rows this segment holds.
    pub measurement: String,
    /// Absolute path to the `.csx` file.
    pub path: std::path::PathBuf,
    /// Rows in the segment, before deduplication and tombstones.
    ///
    /// A query may return fewer: a later segment can overwrite a point
    /// (last-write-wins) and a tombstone can mask one. This is what the
    /// file holds, not what a `SELECT count(*)` answers.
    pub rows: u64,
    /// Distinct series in the segment.
    pub series: u32,
    /// Oldest timestamp held, inclusive (nanoseconds since the epoch).
    pub min_time: i64,
    /// Newest timestamp held, inclusive (nanoseconds since the epoch).
    pub max_time: i64,
    /// Size of the file on disk, in bytes.
    pub bytes: u64,
}

impl SegmentInfo {
    fn from_entry(e: &chronix_engine::index::SegmentCatalogEntry, segments_dir: &Path) -> Self {
        Self {
            measurement: e.measurement.clone(),
            path: e.file.resolve(segments_dir),
            rows: e.row_count,
            series: e.series_count,
            min_time: e.min_timestamp,
            max_time: e.max_timestamp,
            bytes: e.byte_size,
        }
    }
}

impl Chronix {
    #[cfg(feature = "sql")]
    /// Register a custom scalar UDF that will be available in SQL queries.
    pub fn register_udf(&self, udf: Arc<datafusion::logical_expr::ScalarUDF>) {
        *self.sql_ctx.write() = None;
        self.custom_udfs.write().push(udf);
    }

    #[cfg(feature = "sql")]
    /// Register a custom aggregate UDF that will be available in SQL queries.
    pub fn register_udaf(&self, udaf: Arc<datafusion::logical_expr::AggregateUDF>) {
        *self.sql_ctx.write() = None;
        self.custom_udafs.write().push(udaf);
    }

    #[cfg(feature = "sql")]
    /// Run a SQL query and collect the result.
    ///
    /// The whole SQL surface — DataFusion with Chronix's measurements as
    /// tables, `time_bucket`, `rate`, `forecast` and the rest of the
    /// analytics functions — from one call:
    ///
    /// ```no_run
    /// # use chronix::Chronix;
    /// # let db = Chronix::open_small("/tmp/db").unwrap();
    /// let batches = db.sql(
    ///     "SELECT time_bucket('5m', _time) AS t, avg(usage) FROM cpu GROUP BY t ORDER BY t",
    /// )?;
    /// # Ok::<(), chronix::DbError>(())
    /// ```
    ///
    /// Queries are read-only, verified before they are planned: `SET`,
    /// DDL and `COPY` are rejected, exactly as on the server. Writes go
    /// through [`insert_batch`](Self::insert_batch).
    ///
    /// This call **blocks**: on a private runtime from synchronous code, or
    /// by stepping the current worker aside on a multi-thread tokio runtime.
    /// On a current-thread runtime it is an error rather than a deadlock —
    /// use [`sql_async`](Self::sql_async) there.
    ///
    /// # Errors
    ///
    /// Returns [`DbError::Sql`] for a query that does not parse, plan or
    /// execute, and [`DbError::Internal`] when called from inside a
    /// current-thread async runtime.
    pub fn sql(&self, query: &str) -> Result<Vec<arrow::record_batch::RecordBatch>> {
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            // On a multi-thread runtime the worker can step aside for the
            // duration; on a current-thread runtime blocking would deadlock
            // the only worker, so that is an error rather than a hang.
            if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread {
                return tokio::task::block_in_place(|| handle.block_on(self.sql_async(query)));
            }
            return Err(DbError::Internal(
                "Chronix::sql() blocks and was called inside a current-thread async runtime; \
                 use sql_async()"
                    .into(),
            ));
        }
        let runtime = self.sql_runtime.get_or_init(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("a current-thread tokio runtime can always be built")
        });
        runtime.block_on(self.sql_async(query))
    }

    #[cfg(feature = "sql")]
    /// [`sql`](Self::sql) for async callers.
    ///
    /// # Errors
    ///
    /// As [`sql`](Self::sql).
    pub async fn sql_async(&self, query: &str) -> Result<Vec<arrow::record_batch::RecordBatch>> {
        let ctx = self.session_context();
        let df = crate::sql::sql_read_only(&ctx, query).await?;
        Ok(df.collect().await?)
    }

    #[cfg(feature = "sql")]
    /// The DataFusion [`SessionContext`](datafusion::execution::context::SessionContext)
    /// behind [`sql`](Self::sql): every measurement as a table, all
    /// analytics functions registered. For callers that want DataFusion's
    /// own API — `DataFrame`, `EXPLAIN`, streaming execution.
    ///
    /// Built on first use and shared; rebuilt after
    /// [`register_udf`](Self::register_udf) / [`register_udaf`](Self::register_udaf).
    /// Multi-tenant servers scope their own contexts with
    /// [`create_namespaced_session_context`](crate::sql::create_namespaced_session_context).
    pub fn session_context(&self) -> datafusion::execution::context::SessionContext {
        if let Some(ctx) = self.sql_ctx.read().as_ref() {
            return ctx.clone();
        }
        let mut slot = self.sql_ctx.write();
        if let Some(ctx) = slot.as_ref() {
            return ctx.clone();
        }
        let ctx = crate::sql::create_session_context(Arc::new(self.clone()));
        *slot = Some(ctx.clone());
        ctx
    }

    /// Evaluate a PromQL instant query at `at_ns`.
    ///
    /// Measurements are metrics and tags are labels, exactly as
    /// `chronixd` serves them to Grafana; the evaluator tracks Prometheus
    /// 3.x semantics.
    ///
    /// ```no_run
    /// # use chronix::Chronix;
    /// # let db = Chronix::open_small("/tmp/db").unwrap();
    /// let now = 1_700_000_000_000_000_000;
    /// let value = db.promql(r#"rate(requests{host="a"}[5m])"#, now)?;
    /// # Ok::<(), chronix::DbError>(())
    /// ```
    ///
    /// # Errors
    ///
    /// Returns [`DbError::PromQl`] for a query that does not parse or
    /// evaluate.
    pub fn promql(&self, query: &str, at_ns: i64) -> Result<crate::promql::ast::PromQLValue> {
        let expr = crate::promql::parse(query).map_err(DbError::from)?;
        let params = crate::promql::eval::QueryParams {
            time: at_ns,
            ..Default::default()
        };
        crate::promql::PromQLEvaluator::new(Arc::new(self.clone()))
            .instant_query(&expr, &params)
            .map_err(|e| DbError::promql(e.0))
    }

    /// Evaluate a PromQL range query over `[start_ns, end_ns]` at `step_ns`.
    ///
    /// The result is one series per label set, one sample per step; the
    /// window is read once, not once per step.
    ///
    /// # Errors
    ///
    /// As [`promql`](Self::promql); a non-positive step is an error.
    pub fn promql_range(
        &self,
        query: &str,
        start_ns: i64,
        end_ns: i64,
        step_ns: i64,
    ) -> Result<crate::promql::ast::PromQLValue> {
        let expr = crate::promql::parse(query).map_err(DbError::from)?;
        let params = crate::promql::eval::QueryParams {
            time: end_ns,
            start: Some(start_ns),
            end: Some(end_ns),
            step: Some(step_ns),
            ..Default::default()
        };
        crate::promql::PromQLEvaluator::new(Arc::new(self.clone()))
            .range_query(&expr, &params)
            .map_err(|e| DbError::promql(e.0))
    }

    /// The query as a tree of sub-expressions; with `analyze`, each one
    /// evaluated on its own and annotated with the series and samples it
    /// produced.
    ///
    /// `step_ns` makes it a range query over `[start_ns, end_ns]`; `None`
    /// evaluates at `end_ns`. A range-vector node (`m[5m]`, a subquery) has
    /// no value at every step, so under a range query it is evaluated at
    /// `end_ns`.
    ///
    /// ```rust,no_run
    /// # let db = chronix::Chronix::open_small("./data").unwrap();
    /// let t = 1_700_000_000_000_000_000;
    /// let plan = db.promql_explain("sum by (host) (rate(cpu_usage[5m]))", t, t, None, true)?;
    /// println!("{}", serde_json::to_string_pretty(&plan.tree).unwrap());
    /// # Ok::<(), chronix::DbError>(())
    /// ```
    ///
    /// # Errors
    ///
    /// The query does not parse. An evaluation error under `analyze` is
    /// reported on its node, not returned.
    pub fn promql_explain(
        &self,
        query: &str,
        start_ns: i64,
        end_ns: i64,
        step_ns: Option<i64>,
        analyze: bool,
    ) -> Result<crate::promql::PromqlExplain> {
        let expr = crate::promql::parse(query).map_err(DbError::from)?;
        let evaluator = crate::promql::PromQLEvaluator::new(Arc::new(self.clone()));
        let params = crate::promql::eval::QueryParams {
            time: end_ns,
            ..Default::default()
        };
        let range = step_ns.map(|step| crate::promql::eval::QueryParams {
            time: end_ns,
            start: Some(start_ns),
            end: Some(end_ns),
            step: Some(step),
            ..Default::default()
        });
        Ok(crate::promql::explain_tree(
            &evaluator,
            &expr,
            &params,
            range.as_ref(),
            analyze,
        ))
    }

    #[cfg(feature = "sql")]
    /// Return a snapshot of all runtime-registered scalar UDFs.
    pub fn custom_udfs(&self) -> Vec<Arc<datafusion::logical_expr::ScalarUDF>> {
        self.custom_udfs.read().clone()
    }

    #[cfg(feature = "sql")]
    /// Return a snapshot of all runtime-registered aggregate UDFs.
    pub fn custom_udafs(&self) -> Vec<Arc<datafusion::logical_expr::AggregateUDF>> {
        self.custom_udafs.read().clone()
    }

    /// Return the schema for a measurement, if it exists.
    ///
    /// `None` for a measurement pending a soft-delete, exactly as for one
    /// that never existed: a "drop" that leaves the data fully readable for
    /// its whole grace period is not a drop. The segments and the schema
    /// registry entry are untouched, so a restore before the deadline is
    /// instant and lossless.
    #[must_use]
    pub fn schema(&self, measurement: &str) -> Option<Arc<MeasurementSchema>> {
        if self.catalog.read().is_measurement_pending_drop(measurement) {
            return None;
        }
        self.schema.lookup(measurement)
    }

    /// Return a snapshot of the schema registry.
    #[must_use]
    pub fn schema_registry(&self) -> &SchemaRegistry {
        &self.schema
    }

    /// Return the database configuration.
    #[must_use]
    pub fn config(&self) -> &ChronixConfig {
        &self.config
    }

    /// Return a snapshot of current database statistics.
    ///
    /// Provides on-demand database metrics including series
    /// cardinality, segment counts, memory usage, and WAL position.
    /// Also emits the values as gauge metrics via the `metrics` crate.
    ///
    /// `series_count` is the **exact** number of live series — the same
    /// number the write-path cardinality limit is checked against, so the
    /// gauge and the admission decision cannot disagree.
    #[must_use]
    pub fn statistics(&self) -> DatabaseStatistics {
        let series_count = self.known_series.len();
        let segment_count = {
            let catalog = self.catalog.read();
            catalog.segment_count()
        };
        let shard_count = self.catalog.read().shard_count();
        let memtable_memory_bytes = self.shards.total_memory();
        let interner_memory_bytes = self.shards.total_interner_memory();
        let wal_buffer_bytes = self.wal.memory_bytes();
        let catalog_memory_bytes = self.catalog.read().memory_bytes();
        let measurement_count = self.schema.measurement_count();
        let wal_sequence = self.wal.current_sequence();
        let tombstone_count = {
            let ts = self.tombstones.read();
            ts.len()
        };
        let leased_segments = self.segment_leases.len();
        let tag_index_bytes = self.tag_index.memory_bytes();
        let blooms_bytes = self
            .blooms
            .read()
            .values()
            .map(chronix_engine::index::SeriesBloomFilter::memory_bytes)
            .sum();
        let known_series_bytes = estimated_known_series_bytes(&self.known_series);
        let max_segments_per_group = self.catalog.read().max_segments_per_shard_measurement();
        let compaction_backpressure_active = self
            .compaction_picker
            .backpressure_delay_ms(max_segments_per_group)
            > 0;
        let frozen_memtable_bytes = self.shards.frozen_memory();
        let active_queries = self
            .active_queries
            .load(std::sync::atomic::Ordering::Relaxed);
        let query_inflight_bytes = self
            .query_inflight_bytes
            .load(std::sync::atomic::Ordering::Relaxed);
        let compaction_inflight_bytes = self
            .compaction_inflight_bytes
            .load(std::sync::atomic::Ordering::Relaxed);
        let compaction_working_set_bytes = self
            .compaction_working_set_bytes
            .load(std::sync::atomic::Ordering::Relaxed);
        let flush_inflight_bytes = self
            .flush_inflight_bytes
            .load(std::sync::atomic::Ordering::Relaxed);
        let compaction_pending_tasks = self
            .compaction_pending_tasks
            .load(std::sync::atomic::Ordering::Relaxed);
        let compaction_deferred_tasks = self
            .compaction_deferred_tasks
            .load(std::sync::atomic::Ordering::Relaxed);
        let compaction_last_duration_ms = self
            .compaction_last_duration_ms
            .load(std::sync::atomic::Ordering::Relaxed);
        let compaction_tasks_completed_total = self
            .compaction_tasks_completed_total
            .load(std::sync::atomic::Ordering::Relaxed);
        let compaction_task_failures_total = self
            .compaction_task_failures_total
            .load(std::sync::atomic::Ordering::Relaxed);
        let compaction_unmergeable_pairs = self
            .compaction_unmergeable_pairs
            .load(std::sync::atomic::Ordering::Relaxed);
        let compaction_refused_tasks_pending = self
            .compaction_refused_tasks_pending
            .load(std::sync::atomic::Ordering::Relaxed);
        let compaction_running = self
            .compaction_running
            .load(std::sync::atomic::Ordering::Relaxed);

        // Emit gauge metrics so Prometheus/OTLP scrapers pick them up.
        gauge!("chronix_series_count").set(series_count as f64);
        gauge!("chronix_segment_count").set(segment_count as f64);
        gauge!("chronix_shard_count").set(shard_count as f64);
        gauge!("chronix_memtable_memory_bytes").set(memtable_memory_bytes as f64);
        gauge!("chronix_interner_memory_bytes").set(interner_memory_bytes as f64);
        gauge!("chronix_wal_buffer_bytes").set(wal_buffer_bytes as f64);
        gauge!("chronix_catalog_memory_bytes").set(catalog_memory_bytes as f64);
        gauge!("chronix_measurement_count").set(measurement_count as f64);
        gauge!("chronix_wal_sequence").set(wal_sequence as f64);
        gauge!("chronix_tombstone_count").set(tombstone_count as f64);
        gauge!("chronix_leased_segments").set(leased_segments as f64);
        gauge!("chronix_tag_index_bytes").set(tag_index_bytes as f64);
        gauge!("chronix_blooms_bytes").set(blooms_bytes as f64);
        gauge!("chronix_known_series_bytes").set(known_series_bytes as f64);
        gauge!("chronix_max_segments_per_group").set(max_segments_per_group as f64);
        gauge!("chronix_compaction_backpressure_active")
            .set(f64::from(u8::from(compaction_backpressure_active)));
        gauge!("chronix_frozen_memtable_bytes").set(frozen_memtable_bytes as f64);
        gauge!("chronix_active_queries").set(active_queries as f64);
        gauge!("chronix_query_inflight_bytes").set(query_inflight_bytes as f64);
        gauge!("chronix_compaction_inflight_bytes").set(compaction_inflight_bytes as f64);
        gauge!("chronix_compaction_working_set_bytes").set(compaction_working_set_bytes as f64);
        gauge!("chronix_flush_inflight_bytes").set(flush_inflight_bytes as f64);
        gauge!("chronix_compaction_pending_tasks").set(compaction_pending_tasks as f64);
        gauge!("chronix_compaction_deferred_tasks").set(compaction_deferred_tasks as f64);
        gauge!("chronix_compaction_last_duration_ms").set(compaction_last_duration_ms as f64);
        gauge!("chronix_compaction_unmergeable_pairs").set(compaction_unmergeable_pairs as f64);
        gauge!("chronix_compaction_refused_tasks_pending")
            .set(compaction_refused_tasks_pending as f64);
        gauge!("chronix_storage_disk_usage_bytes").set(self.disk_usage_bytes() as f64);

        DatabaseStatistics {
            series_count,
            segment_count,
            shard_count,
            memtable_memory_bytes,
            interner_memory_bytes,
            wal_buffer_bytes,
            catalog_memory_bytes,
            measurement_count,
            wal_sequence,
            tombstone_count,
            leased_segments,
            tag_index_bytes,
            blooms_bytes,
            known_series_bytes,
            max_segments_per_group,
            frozen_memtable_bytes,
            active_queries,
            query_inflight_bytes,
            compaction_inflight_bytes,
            compaction_working_set_bytes,
            flush_inflight_bytes,
            compaction_pending_tasks,
            compaction_deferred_tasks,
            compaction_last_duration_ms,
            compaction_tasks_completed_total,
            compaction_task_failures_total,
            compaction_unmergeable_pairs,
            compaction_refused_tasks_pending,
            compaction_running,
            compaction_backpressure_active,
        }
    }

    /// Bytes the database occupies on disk, cached for a minute.
    ///
    /// Disk usage is the storage number an operator actually alerts on, and
    /// nothing exported it. It needs a directory walk, so the result is
    /// cached: `statistics()` runs on every metrics scrape, and a walk per
    /// scrape would make the exporter the most expensive thing in the
    /// process once a deployment holds many segments.
    #[must_use]
    pub fn disk_usage_bytes(&self) -> u64 {
        const TTL: Duration = Duration::from_secs(60);

        {
            let cached = self.disk_usage.read();
            if let Some((measured_at, bytes)) = *cached
                && measured_at.elapsed() < TTL
            {
                return bytes;
            }
        }

        let bytes = directory_size(self.data_dir());
        *self.disk_usage.write() = Some((Instant::now(), bytes));
        bytes
    }

    /// Measurement names this namespace holds series for.
    ///
    /// `None` means unscoped — every measurement, which is what a single-tenant
    /// deployment and the embedded API want.
    ///
    /// The SQL catalog answers from this, not from the process-wide schema
    /// registry, so a tenant cannot enumerate other tenants' measurements by
    /// probing names. A measurement pending a whole-measurement drop is filtered
    /// out on both branches.
    #[must_use]
    pub fn measurement_names_in(&self, namespace: Option<&str>) -> Vec<String> {
        let pending = self.catalog.read().pending_measurement_drops().clone();
        let Some(namespace) = namespace else {
            return self
                .schema
                .measurement_names()
                .into_iter()
                .filter(|m| !pending.contains_key(m))
                .collect();
        };
        let mut names: Vec<String> = self
            .namespace_measurements
            .get(namespace)
            .map(|set| {
                set.iter()
                    .filter(|m| !pending.contains_key(m.as_str()))
                    .map(|m| m.clone())
                    .collect()
            })
            .unwrap_or_default();
        names.sort_unstable();
        names
    }

    /// Whether `namespace` holds any series of `measurement`.
    ///
    /// `None` means unscoped, and then only the measurement's existence matters.
    /// A measurement pending a drop exists for nobody, on either branch.
    #[must_use]
    pub fn has_measurement_in(&self, namespace: Option<&str>, measurement: &str) -> bool {
        if self.is_measurement_pending_drop(measurement) {
            return false;
        }
        match namespace {
            None => self.schema(measurement).is_some(),
            Some(namespace) => self
                .namespace_measurements
                .get(namespace)
                .is_some_and(|set| set.contains(measurement)),
        }
    }

    /// What `err`, raised for `query`, is about and what was probably meant.
    ///
    /// As [`DbError::diagnosis`], plus a suggestion for an unknown SQL table,
    /// drawn from the tables `namespace` may see (`None`: all of them) — so a
    /// near name that exists only in another namespace is never offered.
    #[must_use]
    pub fn diagnose(
        &self,
        err: &DbError,
        query: &str,
        namespace: Option<&str>,
    ) -> crate::diagnostics::Diagnosis {
        match err {
            #[cfg(feature = "sql")]
            DbError::Sql(e) => {
                let tables = self.measurement_names_in(namespace);
                crate::sql::diagnose::sql_diagnosis(e, query, Some(&tables))
            }
            other => {
                let _ = namespace;
                other.diagnosis(query)
            }
        }
    }

    /// Return the path to the data directory.
    #[must_use]
    pub fn data_dir(&self) -> &Path {
        &self.config.data_dir
    }

    // ── Segment inspection ──────────────────────────────────────────
    //
    // These replace a `catalog()` accessor that handed callers the
    // `RwLock` the engine's own lock hierarchy is built on. Three things
    // were wrong with that and only the third is obvious. The lock's type
    // lives in a `pub(crate)` module, so a caller could call the method and
    // could not name what it returned. The hierarchy is documented as "an
    // invariant of this crate's own implementation, not a contract with
    // callers" — and was then enforced on callers by a debug-build panic
    // naming levels they had no way to read. And in release the assertions
    // compile away, so the same two reads deadlock against the maintenance
    // thread instead.
    //
    // Every caller in this repository wanted one of three facts. They get
    // exactly those, as owned values, with the lock taken and released
    // inside.

    /// How many active segments the database holds.
    #[must_use]
    pub fn segment_count(&self) -> usize {
        self.catalog.read().segment_count()
    }

    /// A snapshot of every active segment.
    ///
    /// Ordered by measurement, then by start time, so two calls on an
    /// unchanged database compare equal. The paths are absolute and
    /// resolved against this database's directory.
    #[must_use]
    pub fn segments(&self) -> Vec<SegmentInfo> {
        let dir = self.config.data_dir.join("segments");
        let mut out: Vec<SegmentInfo> = self
            .catalog
            .read()
            .all_segments()
            .iter()
            .map(|e| SegmentInfo::from_entry(e, &dir))
            .collect();
        out.sort_by(|a, b| {
            a.measurement
                .cmp(&b.measurement)
                .then(a.min_time.cmp(&b.min_time))
                .then(a.path.cmp(&b.path))
        });
        out
    }

    /// A snapshot of the active segments holding data for `measurement`.
    #[must_use]
    pub fn segments_of(&self, measurement: &str) -> Vec<SegmentInfo> {
        let dir = self.config.data_dir.join("segments");
        let mut out: Vec<SegmentInfo> = self
            .catalog
            .read()
            .active_segments_for_measurement(measurement)
            .iter()
            .map(|e| SegmentInfo::from_entry(e, &dir))
            .collect();
        out.sort_by(|a, b| a.min_time.cmp(&b.min_time).then(a.path.cmp(&b.path)));
        out
    }

    /// Refuse to write an encrypted column's plaintext outside the segment
    /// format.
    ///
    /// Three paths take a decrypted `RecordBatch` and write it elsewhere —
    /// the Parquet export, the cold archive, and a rollup's materialised
    /// aggregate — where the segment's protection does not reach. Each calls
    /// this first.
    ///
    /// # Errors
    ///
    /// [`DbError::InvalidRequest`] naming the first encrypted column found.
    #[cfg(feature = "field-encryption")]
    pub(crate) fn refuse_encrypted_columns<'a>(
        &self,
        columns: impl IntoIterator<Item = &'a str>,
        operation: &str,
    ) -> Result<()> {
        if self.field_encryption.is_none() {
            return Ok(());
        }
        for column in columns {
            if self.config.field_encryption.covers(column) {
                return Err(DbError::InvalidRequest(format!(
                    "{operation} would write column '{column}' in plaintext, and it is \
                     declared encrypted. An encrypted column does not leave the segment \
                     format: project it away, or drop the declaration if this data does not \
                     need it"
                )));
            }
        }
        Ok(())
    }

    /// The columns of `measurement`, or an empty list if it is unknown.
    #[cfg(feature = "field-encryption")]
    pub(crate) fn column_names_of(&self, measurement: &str) -> Vec<String> {
        self.schema(measurement)
            .map(|s| s.columns().iter().map(|c| c.name.clone()).collect())
            .unwrap_or_default()
    }

    /// Open a segment for reading, with this database's decryption keys.
    ///
    /// **The only way a read path opens a segment.** A `SegmentReader` with
    /// no key provider fails loudly on an encrypted column rather than
    /// returning ciphertext — which is the right default and a bad thing to
    /// reach by forgetting, because whether it fires depends on which of
    /// seven call sites a query happened to take. One function, so a reader
    /// added tomorrow cannot forget.
    pub(crate) fn open_segment(
        &self,
        path: impl AsRef<std::path::Path>,
    ) -> std::result::Result<
        chronix_engine::segment::SegmentReader,
        chronix_engine::segment::SegmentError,
    > {
        #[allow(unused_mut)]
        let mut reader = chronix_engine::segment::SegmentReader::open(path)?;
        #[cfg(feature = "field-encryption")]
        if let Some(enc) = &self.field_encryption {
            reader.set_key_provider(std::sync::Arc::clone(&enc.reader));
        }
        Ok(reader)
    }

    /// Where this database's segment files live. Every
    /// [`SegmentFile`](chronix_core::SegmentFile) in the catalog is relative to
    /// this, so a moved data directory still opens.
    #[must_use]
    pub(crate) fn segments_dir(&self) -> std::path::PathBuf {
        super::segments_dir_of(&self.config.data_dir)
    }

    /// Number of WAL records `open()` replayed into the memtable.
    ///
    /// Zero after a graceful `close()`: everything acknowledged was already
    /// in a segment, and the catalog records the WAL floor so replay has
    /// nothing to do.
    #[must_use]
    pub fn wal_replayed_records(&self) -> usize {
        self.replayed_records.load(Ordering::Acquire)
    }

    /// Number of WAL records that could not be inserted during replay.
    ///
    /// A non-zero value means an acknowledged record was skipped. It remains
    /// above the WAL floor until the next successful flush, but it is still a
    /// recovery defect and should be alerted on rather than only logged.
    #[must_use]
    pub fn wal_replay_skipped_records(&self) -> u64 {
        self.replay_skipped_records.load(Ordering::Acquire)
    }

    /// Return the current WAL sequence number.
    #[must_use]
    pub fn wal_sequence(&self) -> u64 {
        self.wal.current_sequence()
    }

    /// Every distinct tag key this database holds.
    ///
    /// **Both halves.** The inverted index is built at flush, so it knows
    /// only the segments on disk; a series written a second ago is in no
    /// segment and therefore in no index. Answering from the index alone —
    /// which this did — meant a freshly started gateway reported *no labels
    /// at all* until its first flush, and a tag that only ever appears in
    /// recent data was permanently invisible. The server's `/labels` never
    /// had the bug because it scans; this is the embedded answer to the same
    /// question, and the two must agree.
    ///
    /// Sorted, and deduplicated across the two sources.
    #[must_use]
    pub fn tag_keys(&self) -> Vec<String> {
        let mut keys: std::collections::BTreeSet<String> =
            self.tag_index.all_keys().into_iter().collect();
        for (key, _) in self.shards.live_tag_pairs() {
            keys.insert(key);
        }
        keys.into_iter().collect()
    }

    /// Every distinct value of `key` this database holds.
    ///
    /// Segments and memtables both, for the reason in
    /// [`tag_keys`](Self::tag_keys). Sorted.
    #[must_use]
    pub fn tag_values(&self, key: &str) -> Vec<String> {
        let mut values: std::collections::BTreeSet<String> =
            self.tag_index.values_for_key(key).into_iter().collect();
        for (k, value) in self.shards.live_tag_pairs() {
            if k == key {
                values.insert(value);
            }
        }
        values.into_iter().collect()
    }

    /// Access the underlying CDC event bus.
    ///
    /// Use this to create raw [`chronix_streaming::cdc::Subscription`]s or inspect
    /// bus statistics (published/lagged counts).
    #[cfg(feature = "streaming")]
    pub fn event_bus(&self) -> &EventBus {
        &self.cdc_bus
    }

    /// Create a filtered CDC subscription.
    ///
    /// Returns a [`FilteredSubscription`] that only delivers events matching
    /// the provided filter criteria (measurement, tags, event type).
    ///
    /// # Example
    ///
    /// ```no_run
    /// use chronix_streaming::cdc::SubscriptionFilter;
    /// use chronix::Chronix;
    /// # let db: Chronix = todo!();
    ///
    /// let filter = SubscriptionFilter::all()
    ///     .measurement("cpu")
    ///     .event_type("point_written");
    /// let sub = db.subscribe(filter);
    /// ```
    #[cfg(feature = "streaming")]
    pub fn subscribe(&self, filter: SubscriptionFilter) -> FilteredSubscription {
        FilteredSubscription::new(&self.cdc_bus, filter)
    }
}

/// Total size of every regular file under `root`, following no symlinks.
///
/// Errors are skipped rather than propagated: a file that vanished
/// mid-walk (a compaction finishing) is normal, and a disk-usage figure
/// that is a little stale is more useful than none.
fn directory_size(root: &Path) -> u64 {
    let mut total = 0u64;
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let Ok(meta) = entry.metadata() else { continue };
            if meta.is_dir() {
                stack.push(entry.path());
            } else if meta.is_file() {
                total += meta.len();
            }
        }
    }
    total
}

/// Build the namespace → measurements index from a set of canonical series
/// keys.
///
/// A canonical key is `measurement\0k1\0v1\0k2\0v2…` with the tags sorted,
/// so both halves are already here — the index only makes the lookup cheap
/// enough for the SQL planner to ask on every table reference.
pub(super) fn index_by_namespace(
    known_series: &dashmap::DashSet<String>,
) -> dashmap::DashMap<String, dashmap::DashSet<String>> {
    let index = dashmap::DashMap::new();
    for key in known_series.iter() {
        record_series(&index, key.as_str());
    }
    index
}

impl Chronix {
    /// Limit a namespace's series and measurements.
    ///
    /// Takes effect on the next batch. Series the namespace already holds
    /// stay writable when a limit is lowered below its usage; only new series
    /// are refused, and [`namespace_usage`](Self::namespace_usage) reports
    /// the usage above the limit as it is. A namespace without limits is
    /// bounded only by the database's cardinality budget, and a series with
    /// no `__namespace__` tag is never namespace-limited.
    ///
    /// Limits are configuration, not data: they are not persisted, and a
    /// host sets them again after opening — `chronixd` does so from its
    /// namespace registry before it accepts a connection.
    pub fn set_namespace_limits(&self, namespace: &str, limits: crate::tenancy::NamespaceLimits) {
        if namespace.is_empty() {
            return;
        }
        self.namespace_limits.insert(namespace.to_string(), limits);
    }

    /// Remove a namespace's limits.
    pub fn clear_namespace_limits(&self, namespace: &str) {
        self.namespace_limits.remove(namespace);
    }

    /// A namespace's usage — exact, from the set admission compares against.
    ///
    /// `series` is the number of known series tagged with the namespace,
    /// released by a whole-series delete, a dropped measurement and a
    /// retention pass; `measurements` the measurements it has written to and
    /// not dropped. Reading it takes no lock.
    #[must_use]
    pub fn namespace_usage(&self, namespace: &str) -> crate::tenancy::NamespaceUsage {
        crate::tenancy::NamespaceUsage {
            series: self
                .namespace_series
                .get(namespace)
                .map_or(0, |n| *n as u64),
            measurements: self
                .namespace_measurements
                .get(namespace)
                .map_or(0, |set| u32::try_from(set.len()).unwrap_or(u32::MAX)),
        }
    }

    /// Re-derive the per-namespace series counts from `known_series`, under
    /// the admission lock so no concurrent admission is lost.
    ///
    /// Called by the passes that remove many series at once — a dropped
    /// measurement, the cardinality repair — where decrementing one by one
    /// would mean collecting what was removed.
    pub(super) fn recount_namespace_series(&self) {
        let _admission = self.admission.lock();
        let fresh = count_by_namespace(&self.known_series);
        self.namespace_series
            .retain(|namespace, _| fresh.contains_key(namespace));
        for (namespace, count) in fresh {
            self.namespace_series.insert(namespace, count);
        }
    }

    /// Release one series from its namespace's count — the whole-series
    /// delete, which removes series one at a time.
    pub(super) fn release_namespace_series(&self, canonical: &str) {
        let Some((_, namespace)) = split_canonical(canonical) else {
            return;
        };
        let _admission = self.admission.lock();
        if let Some(mut count) = self.namespace_series.get_mut(namespace) {
            *count = count.saturating_sub(1);
        }
        self.namespace_series
            .remove_if(namespace, |_, count| *count == 0);
    }
}

/// Estimate the known-series set's heap footprint without walking every key.
fn estimated_known_series_bytes(known_series: &dashmap::DashSet<String>) -> usize {
    let mut sampled = 0_usize;
    let mut chars = 0_usize;
    for key in known_series.iter().take(256) {
        sampled += 1;
        chars += key.len();
    }
    let average_chars = chars.checked_div(sampled).unwrap_or(0);
    known_series.len() * (std::mem::size_of::<String>() + average_chars + 8)
}

/// The number of known series per namespace, built in one pass over the set.
pub(super) fn count_by_namespace(
    known_series: &dashmap::DashSet<String>,
) -> dashmap::DashMap<String, usize> {
    let counts = dashmap::DashMap::new();
    for key in known_series.iter() {
        if let Some((_, namespace)) = split_canonical(key.as_str()) {
            *counts.entry(namespace.to_string()).or_insert(0) += 1;
        }
    }
    counts
}

/// Record one canonical series key in the index.
pub(super) fn record_series(
    index: &dashmap::DashMap<String, dashmap::DashSet<String>>,
    canonical: &str,
) {
    let Some((measurement, namespace)) = split_canonical(canonical) else {
        return;
    };
    index
        .entry(namespace.to_string())
        .or_default()
        .insert(measurement.to_string());
}

/// The measurement and namespace of a canonical series key.
///
/// A canonical key is `measurement` then, for each tag in sorted key order,
/// [`TAG_SEPARATOR`], the key, [`KV_SEPARATOR`], the value. Both separators
/// are control characters that [`SeriesKey::validate_name`] rejects in user
/// data, so splitting on them is unambiguous.
///
/// The namespace is `""` when the series carries no namespace tag, which is
/// every series on a single-tenant deployment.
///
/// [`TAG_SEPARATOR`]: chronix_core::TAG_SEPARATOR
/// [`KV_SEPARATOR`]: chronix_core::KV_SEPARATOR
/// [`SeriesKey::validate_name`]: chronix_core::SeriesKey::validate_name
pub(super) fn split_canonical(canonical: &str) -> Option<(&str, &str)> {
    let mut parts = canonical.split(chronix_core::TAG_SEPARATOR);
    let measurement = parts.next()?;
    let namespace = parts
        .find_map(|tag| {
            let (key, value) = tag.split_once(chronix_core::KV_SEPARATOR)?;
            (key == chronix_core::NAMESPACE_TAG).then_some(value)
        })
        .unwrap_or("");
    Some((measurement, namespace))
}
