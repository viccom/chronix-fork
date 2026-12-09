//! Database configuration types with builder pattern.
//!
//! All configuration is loadable from TOML files, environment variables, and
//! programmatic builders. The builder validates constraints before construction.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::error::ConfigError;

/// WAL fsync policy — controls the durability vs. performance trade-off.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub enum FsyncPolicy {
    /// Call `fsync()` after every single write. Maximum durability, lowest throughput.
    PerWrite,
    /// Call `fsync()` after each batch commit. Balances durability and throughput (default).
    #[default]
    PerBatch,
    /// Call `fsync()` periodically at the given interval. Highest throughput, risk of data loss
    /// on crash up to one interval.
    Periodic(Duration),
}

impl fmt::Display for FsyncPolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::PerWrite => write!(f, "per-write"),
            Self::PerBatch => write!(f, "per-batch"),
            Self::Periodic(d) => write!(f, "periodic({d:?})"),
        }
    }
}

/// How many threads chronix may use for one call: the segment scan, the
/// analytics kernels and SQL's partitions all draw on this one budget.
///
/// - `Serial` — run on the caller's thread only; chronix starts no thread for
///   a query or a forecast. [`ChronixConfig::small`] uses it.
/// - `Threads(n)` — at most `n` threads, from a pool chronix builds on first
///   use (or the pool a host injects with `Chronix::open_with_pool`).
/// - `Auto` — one thread per available core (the default).
///
/// A scan fans out only when the budget is above one **and** a query spans
/// at least four segments; below that the coordination costs more than it
/// saves.
///
/// In TOML: `parallelism = "serial"`, `"auto"` or a thread count.
///
/// ```
/// use chronix_core::{ChronixConfig, Parallelism};
///
/// let config = ChronixConfig::builder()
///     .data_dir("/tmp/chronix-doc")
///     .parallelism(Parallelism::threads(2))
///     .build()
///     .unwrap();
/// assert_eq!(config.parallelism.budget(), 2);
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Parallelism {
    /// The caller's thread only.
    Serial,
    /// At most this many threads (always ≥ 2; one thread is `Serial`).
    Threads(std::num::NonZeroUsize),
    /// One thread per available core.
    #[default]
    Auto,
}

impl Parallelism {
    /// `n` threads; `0` and `1` both mean [`Parallelism::Serial`].
    #[must_use]
    pub fn threads(n: usize) -> Self {
        match std::num::NonZeroUsize::new(n) {
            Some(n) if n.get() > 1 => Self::Threads(n),
            _ => Self::Serial,
        }
    }

    /// The number of threads this budget allows, resolving `Auto` against
    /// the machine. Always ≥ 1.
    #[must_use]
    pub fn budget(self) -> usize {
        match self {
            Self::Serial => 1,
            Self::Threads(n) => n.get(),
            Self::Auto => {
                std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get)
            }
        }
    }
}

impl fmt::Display for Parallelism {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Serial => write!(f, "serial"),
            Self::Threads(n) => write!(f, "{n}"),
            Self::Auto => write!(f, "auto"),
        }
    }
}

impl Serialize for Parallelism {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Serial => s.serialize_str("serial"),
            Self::Threads(n) => s.serialize_u64(n.get() as u64),
            Self::Auto => s.serialize_str("auto"),
        }
    }
}

impl<'de> Deserialize<'de> for Parallelism {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl serde::de::Visitor<'_> for V {
            type Value = Parallelism;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, r#"parallelism: "serial", "auto" or a thread count ≥ 1"#)
            }
            fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Parallelism, E> {
                match v {
                    "serial" => Ok(Parallelism::Serial),
                    "auto" => Ok(Parallelism::Auto),
                    other => Err(E::custom(format!(
                        r#"parallelism = "{other}" is not a setting: use "serial", "auto" or a thread count ≥ 1"#
                    ))),
                }
            }
            fn visit_i64<E: serde::de::Error>(self, v: i64) -> Result<Parallelism, E> {
                if v < 1 {
                    return Err(E::custom(format!(
                        r#"parallelism = {v} is not a thread count: use a number ≥ 1, or "serial""#
                    )));
                }
                self.visit_u64(v.unsigned_abs())
            }
            fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<Parallelism, E> {
                if v == 0 {
                    return Err(E::custom(
                        r#"parallelism = 0 is not a thread count: use a number ≥ 1, or "serial""#,
                    ));
                }
                Ok(Parallelism::threads(
                    usize::try_from(v).unwrap_or(usize::MAX),
                ))
            }
        }
        d.deserialize_any(V)
    }
}

/// Compression codec for segment files.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum CompressionCodec {
    /// LZ4 — fast compression, moderate ratio (default).
    #[default]
    Lz4,
    /// Zstandard — slower compression, higher ratio.
    Zstd,
    /// No compression.
    None,
}

impl fmt::Display for CompressionCodec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Lz4 => write!(f, "lz4"),
            Self::Zstd => write!(f, "zstd"),
            Self::None => write!(f, "none"),
        }
    }
}

/// A hint for which XOR codec to trial on `f64` columns.
///
/// The encoder trial-encodes pco, ALP and the hinted codec per block and keeps
/// the smallest, so the stored codec is usually pco, whatever the hint.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum FloatEncoding {
    /// Chimp (default).
    #[default]
    Chimp,
    /// Gorilla.
    Gorilla,
    /// Plain IEEE 754 — no compression.
    Plain,
}

impl fmt::Display for FloatEncoding {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Chimp => write!(f, "chimp"),
            Self::Gorilla => write!(f, "gorilla"),
            Self::Plain => write!(f, "plain"),
        }
    }
}

/// Compaction strategy selected by the picker.
///
/// `Hybrid` preserves the historical TWCS-first behaviour. `SizeTiered`
/// merges only segments in the same size class, which avoids rewriting the
/// entire history of a measurement on every count-triggered merge.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum CompactionStrategy {
    /// Count-based TWCS only.
    Twcs,
    /// Size-tiered only.
    SizeTiered,
    /// TWCS followed by size-tiered for groups TWCS did not select.
    #[default]
    Hybrid,
}

/// WAL configuration.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WalConfig {
    /// Fsync policy: `PerWrite`, `PerBatch`, or `Periodic(Duration)`.
    pub fsync_policy: FsyncPolicy,
    /// Maximum WAL file size before rotation (default: 32 MB).
    pub max_file_size: usize,
    /// Maximum number of unflushed WAL files before backpressure (default: 4).
    pub max_unflushed_wals: usize,
    /// Enable LZ4 compression for WAL payloads (default: true).
    /// Reduces WAL size significantly with minimal CPU cost.
    #[serde(default = "default_compress_wal")]
    pub compress: bool,
    /// Group-commit sync timeout in seconds (default: 30).
    /// Controls how long a waiter blocks before promoting itself to sync leader.
    #[serde(default = "default_group_sync_timeout_secs")]
    pub group_sync_timeout_secs: u64,
    /// Optional delay before a group-commit leader flushes and fsyncs.
    ///
    /// Zero preserves upstream behaviour: the leader syncs immediately. A
    /// small delay lets writers that arrive while the leader sleeps append to
    /// the same WAL buffer, so one small write + fsync covers several batches.
    /// It adds at most this much acknowledgement latency; the default is zero.
    #[serde(default)]
    pub group_commit_delay: Duration,
}

/// Default CDC event-bus capacity, in events.
const fn default_cdc_capacity() -> usize {
    65_536
}

fn default_maintenance_interval() -> Duration {
    Duration::from_secs(30)
}

fn default_compress_wal() -> bool {
    true
}

fn default_group_sync_timeout_secs() -> u64 {
    30
}

impl Default for WalConfig {
    fn default() -> Self {
        Self {
            fsync_policy: FsyncPolicy::default(),
            max_file_size: 32 * 1024 * 1024, // 32 MB
            max_unflushed_wals: 4,
            compress: true,
            group_sync_timeout_secs: 30,
            group_commit_delay: Duration::ZERO,
        }
    }
}

// ─── Analytics Configuration ────────────────────────────────────────

/// Analytics engine configuration: the bounds on what one call may ask for.
///
/// Configurable via TOML under the `[analytics]` section.
///
/// **Both fields are bounds, and that is the whole section on purpose.** The
/// model, the detector, the confidence level and the threshold are arguments
/// to the analytics API — `ForecastConfig` and `AnomalyConfig`, passed per
/// call — and no deployment-wide default could reach them anyway: `chronixd`
/// serves no forecasting or anomaly endpoint, and SQL splits the choice
/// across two named functions.
///
/// Four `default_*` keys for exactly those once sat here with a serde
/// default, a validated type and no reader. Their absence is load-bearing
/// rather than tidy: `deny_unknown_fields` is the same mechanism that refuses
/// a typo, so a key that parses reads as a key that works.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AnalyticsConfig {
    /// Maximum forecast horizon in data points.
    #[serde(default = "default_max_horizon")]
    pub max_forecast_horizon: usize,
    /// Maximum number of training points fed to a model.
    #[serde(default = "default_max_training")]
    pub max_training_points: usize,
}

fn default_max_horizon() -> usize {
    8760
}
fn default_max_training() -> usize {
    1_000_000
}
fn default_max_query_result_bytes() -> usize {
    256 * 1024 * 1024 // 256 MB
}
fn default_compaction_max_input_bytes() -> usize {
    256 * 1024 * 1024 // 256 MiB
}
fn default_compaction_max_inflight_bytes() -> usize {
    2 * 1024 * 1024 * 1024 // 2 GiB
}
fn default_compaction_max_tasks_per_pass() -> usize {
    0 // 0 = unlimited, preserving the historical pass shape
}
fn default_compaction_pass_budget() -> Duration {
    Duration::from_secs(30)
}
fn default_compaction_count_trigger() -> usize {
    4
}
fn default_compaction_strategy() -> CompactionStrategy {
    CompactionStrategy::Hybrid
}
fn default_compaction_size_tier_threshold() -> usize {
    4
}
fn default_per_query_memory_limit() -> usize {
    256 * 1024 * 1024 // 256 MiB
}
fn default_query_timeout() -> Duration {
    Duration::from_secs(60)
}
fn default_future_write_tolerance() -> Duration {
    Duration::from_secs(3600)
}

impl Default for AnalyticsConfig {
    fn default() -> Self {
        Self {
            max_forecast_horizon: default_max_horizon(),
            max_training_points: default_max_training(),
        }
    }
}

// ─── Per-measurement Analytics Overrides ────────────────────────────

/// Default Zstd compression level.
const fn default_zstd_level() -> i32 {
    3
}

/// Taking a checkpoint on a schedule, and keeping the last few.
///
/// Run by the maintenance thread, alongside the dedicated flush thread and the
/// compaction, rollup and retention passes — the deployments this is for have
/// no scheduler of their own. Off unless `interval_secs` is set.
///
/// ```toml
/// [database.checkpoints]
/// interval_secs = 21600      # every six hours
/// directory     = "/mnt/backup/chronix"
/// keep          = 4          # a day of history
/// ```
///
/// Each run writes `<directory>/<timestamp>`; the oldest are removed once
/// more than `keep` remain, and a run with no manifest is removed on sight.
/// A failed run leaves the existing checkpoints alone and increments
/// `chronix_backup_failures_total`.
///
/// `directory` must be outside the data directory's `segments/` tree. On the
/// same filesystem the segments are hard-linked, so the checkpoint is not a
/// second copy of the bytes — point it at a different volume if surviving
/// that volume is the aim.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Checkpoints {
    /// How often to take one. `None` — the default — is off.
    #[serde(default)]
    pub interval_secs: Option<u64>,
    /// Where they go. Required when `interval_secs` is set.
    #[serde(default)]
    pub directory: Option<PathBuf>,
    /// How many to keep. Default 3; `0` keeps only the newest.
    #[serde(default = "default_checkpoints_keep")]
    pub keep: usize,
}

/// Three, so a corrupt or half-finished one is never the only copy.
const fn default_checkpoints_keep() -> usize {
    3
}

impl Checkpoints {
    /// The interval, when scheduled checkpoints are on.
    #[must_use]
    pub fn interval(&self) -> Option<Duration> {
        self.interval_secs
            .filter(|s| *s > 0)
            .map(Duration::from_secs)
    }

    /// Check the declaration is usable.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Validation`] if an interval is set without a
    /// directory — the one combination that reads as "on" and does nothing.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.interval().is_some() && self.directory.is_none() {
            return Err(ConfigError::Validation {
                message: "checkpoints.interval_secs is set but checkpoints.directory is not — \
                          a schedule with nowhere to write is a backup that silently never \
                          happens"
                    .into(),
            });
        }
        Ok(())
    }
}

/// Which columns are encrypted in the `.csx` format, and where their keys
/// come from.
///
/// **The keys are named, never written here.** A `keys` entry is the name of
/// an environment variable holding the base64 of 32 bytes, so the
/// configuration file carries no secret — which is what makes this worth
/// having over full-disk encryption, whose key is on the machine too.
///
/// ```toml
/// [database.field_encryption]
/// columns = { patient_id = "phi-2026", diagnosis = "phi-2026" }
/// keys    = { phi-2026 = "CHRONIX_FIELD_KEY_PHI" }
/// ```
///
/// Column names are **global**, not per measurement. Only a field may be
/// encrypted: a tag is part of the series key, which is stored in plaintext
/// beside the segment, and every scan ranges on the time column.
///
/// Declaring several key ids at once is a rotation — segments written under
/// the old one stay readable. Every declared key must resolve at startup,
/// including one no column currently names.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FieldEncryption {
    /// Column name → the id of the key that encrypts it.
    #[serde(default)]
    pub columns: BTreeMap<String, String>,
    /// Key id → the environment variable holding its base64-encoded 32 bytes.
    #[serde(default)]
    pub keys: BTreeMap<String, String>,
}

impl FieldEncryption {
    /// Whether anything is encrypted at all.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.columns.is_empty()
    }

    /// Whether `column` is declared encrypted.
    #[must_use]
    pub fn covers(&self, column: &str) -> bool {
        self.columns.contains_key(column)
    }

    /// Check the declaration is self-consistent.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Validation`] if a column names a key that is not
    /// declared, if a name is empty, or if the time column is named — a
    /// timestamp cannot be encrypted, because every scan ranges on it and
    /// every retention decision reads it.
    pub fn validate(&self) -> Result<(), ConfigError> {
        for (column, key_id) in &self.columns {
            if column.is_empty() || key_id.is_empty() {
                return Err(ConfigError::Validation {
                    message: "field_encryption.columns: column names and key ids must not be empty"
                        .into(),
                });
            }
            if crate::types::RESERVED_COLUMN_NAMES.contains(&column.as_str()) {
                return Err(ConfigError::Validation {
                    message: format!(
                        "field_encryption.columns: '{column}' is a column the engine owns and \
                         cannot be encrypted — every scan ranges on the time column and every \
                         retention decision reads it"
                    ),
                });
            }
            if !self.keys.contains_key(key_id) {
                return Err(ConfigError::Validation {
                    message: format!(
                        "field_encryption: column '{column}' names key '{key_id}', which is \
                         not declared under [field_encryption.keys]"
                    ),
                });
            }
        }
        for (key_id, var) in &self.keys {
            if key_id.is_empty() || var.is_empty() {
                return Err(ConfigError::Validation {
                    message:
                        "field_encryption.keys: key ids and environment variable names must not \
                         be empty"
                            .into(),
                });
            }
        }
        Ok(())
    }
}

/// Top-level database configuration.
///
/// Constructed via the builder pattern: `ChronixConfig::builder()`.
/// Every field defaults, so a TOML file may set only what it changes.
///
/// Without this, `from_toml` required **all twenty-five** settings to be
/// present and answered a file that set only `data_dir` with `TOML parse
/// error at line 1, column 1` — no field named, no hint. There is no such
/// thing as a config file a person writes that lists every setting, so the
/// loader could not load anything anybody would write.
///
/// `deny_unknown_fields` stays: a key that is *misspelled* must still be an
/// error, because a silently ignored setting is the failure this whole file
/// has been bitten by.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct ChronixConfig {
    /// Path to the data directory.
    pub data_dir: PathBuf,
    /// WAL configuration.
    pub wal: WalConfig,
    /// Memtable flush threshold in bytes (default: 64 MB).
    pub memtable_flush_threshold: usize,
    /// Maximum total memtable memory across active + frozen (default: 256 MB).
    pub max_memtable_memory: usize,
    /// Number of measurement segments a flush writes concurrently.
    ///
    /// Chronix writes one segment per measurement; at 1000 measurements a
    /// single-threaded flush is the write-path bottleneck. Default 4 keeps
    /// peak flush memory bounded while using the host's cores.
    pub flush_concurrency: usize,
    /// Time-shard duration (default: 1 hour).
    pub shard_duration: Duration,
    /// Out-of-order tolerance in shard units (default: 2).
    pub ooo_shard_tolerance: u32,
    /// Retention period, enforced by the background compaction pass.
    ///
    /// `None` — the default — keeps data forever. A database that deletes
    /// data by default is a database that deletes data nobody asked it to;
    /// retention is opt-in, exactly as it is in InfluxDB and SQLite-shaped
    /// stores, and unlike a scrape server.
    pub retention: Option<Duration>,
    /// Per-measurement retention overrides.
    pub measurement_retention: HashMap<String, Duration>,
    /// Compression codec for segments (default: LZ4).
    pub compression: CompressionCodec,
    /// Zstd compression level for new segments (1–22, default: 3).
    ///
    /// Only meaningful when `compression` is `Zstd`. Higher is smaller and
    /// slower; cold-tier re-compression uses 9.
    #[serde(default = "default_zstd_level")]
    pub zstd_level: i32,
    /// Train a Zstd dictionary from the first row group of each segment
    /// (default: false).
    ///
    /// The writer collects the first row group's encoded blocks as training
    /// samples and, if there is enough of them (≥ 8 blocks, ≥ 16 KiB),
    /// compresses every later row group against the trained dictionary,
    /// storing it in the segment metadata for the reader. It helps most where
    /// blocks are small and repetitive, and costs a training pass per segment.
    ///
    /// Only meaningful when `compression` is `Zstd`.
    #[serde(default)]
    pub zstd_dict_training: bool,
    /// Float codec hint (default: Chimp); see [`FloatEncoding`].
    pub float_encoding: FloatEncoding,
    /// Segment cache size in bytes (default: 512 MB).
    pub segment_cache_size: usize,
    /// CDC event-bus capacity — events buffered before the oldest are dropped
    /// for a slow subscriber (default: 65 536).
    ///
    /// The ring costs `capacity` × ~112 bytes and is allocated on the first
    /// subscription, so a deployment that never reads the CDC stream pays
    /// nothing. The default is ~7 MiB, sized for a server;
    /// [`ChronixConfig::small`] sets 4 096.
    #[serde(default = "default_cdc_capacity")]
    pub cdc_capacity: usize,
    /// Enable Last Value Cache (default: false).
    pub enable_last_value_cache: bool,
    /// Per-measurement LVC opt-in. When `Some`, only listed measurements
    /// participate in the LVC. When `None`, all measurements use the LVC
    /// (provided `enable_last_value_cache` is `true`).
    pub lvc_measurements: Option<HashSet<String>>,
    /// Maximum concurrent compaction tasks (default: 2).
    pub compaction_concurrency: usize,
    /// Maximum input bytes one compaction task may read (default: 256 MiB,
    /// 0 = unlimited). The picker splits larger groups into multiple tasks.
    #[serde(default = "default_compaction_max_input_bytes")]
    pub compaction_max_input_bytes: usize,
    /// Maximum compaction working set one pass may dispatch (default: 2 GiB,
    /// 0 = unlimited). The remaining tasks are left for the next pass.
    ///
    /// Denominated in the **estimated decoded footprint**
    /// (`CompactionTask::estimated_task_footprint_bytes`), *not* in the
    /// compressed on-disk size of the inputs. A pass merges whole shards, so its
    /// rows were only ~0.13 B/row on disk while the running task holds ~188 B/row
    /// of side index: measuring the budget in compressed bytes let a ~707 MiB
    /// working set read as 8 MiB, so no setting of this knob could ever bind.
    /// The estimate is conservative (it over-reads the measured working set by
    /// ~1.6x), which means a pass is split slightly early rather than being
    /// admitted over its memory budget.
    #[serde(default = "default_compaction_max_inflight_bytes")]
    pub compaction_max_inflight_bytes: usize,
    /// Maximum tasks one compaction pass may dispatch (0 = unlimited).
    ///
    /// A bounded pass keeps its duration below the flush interval; the rest
    /// are deferred to the next pass. The picker cursor rotates so no group
    /// is permanently starved.
    #[serde(default = "default_compaction_max_tasks_per_pass")]
    pub compaction_max_tasks_per_pass: usize,
    /// Wall-clock budget for one compaction pass (default: 30s, zero = no cap).
    #[serde(default = "default_compaction_pass_budget")]
    pub compaction_pass_budget: Duration,
    /// Number of active segments that triggers a TWCS merge (default: 4).
    #[serde(default = "default_compaction_count_trigger")]
    pub compaction_count_trigger: usize,
    /// Compaction strategy: `twcs`, `size-tiered` or `hybrid` (default).
    #[serde(default = "default_compaction_strategy")]
    pub compaction_strategy: CompactionStrategy,
    /// Segments in one size tier needed to trigger a size-tiered merge
    /// (default: 4, range 2..=32).
    #[serde(default = "default_compaction_size_tier_threshold")]
    pub compaction_size_tier_threshold: usize,
    /// How often the built-in maintenance thread compacts, materialises
    /// rollups, collects garbage and enforces retention (default: 30 s).
    ///
    /// This is polling cadence, not a flush deadline. Flushes happen as soon
    /// as a memtable crosses `memtable_flush_threshold`, or when unflushed
    /// data reaches [`Self::max_unflushed_age`]. `Duration::ZERO` disables
    /// the periodic passes (flush-on-demand stays), for a caller that runs
    /// `compact()` and `enforce_retention()` on its own schedule.
    #[serde(default = "default_maintenance_interval")]
    pub maintenance_interval: Duration,
    /// Maximum age of unflushed data before the flush thread drains the
    /// memtable (default: `None`, disabled).
    ///
    /// Independent of [`Self::maintenance_interval`]. `None` leaves a
    /// low-rate memtable in the WAL until it reaches
    /// `memtable_flush_threshold` or the caller flushes explicitly. A
    /// configured duration must be greater than zero.
    #[serde(default)]
    pub max_unflushed_age: Option<Duration>,
    /// Maximum number of distinct series in the database (default: 1M).
    pub max_series_cardinality: usize,
    /// Maximum query result size in bytes (default: 256 MB, 0 = unlimited).
    /// Queries whose intermediate batches exceed this are aborted early.
    #[serde(default = "default_max_query_result_bytes")]
    pub max_query_result_bytes: usize,
    /// Maximum queries that may hold a materialised scan at once.
    ///
    /// `0` keeps the historical unbounded behaviour. A positive value makes
    /// `execute_iter` wait for a slot up to `query_timeout`, then return
    /// `QueryTimeout`; it is an admission bound, not a query-time bound.
    #[serde(default)]
    pub max_active_queries: usize,
    /// Per-query memory budget in bytes (default: 256 MiB, 0 = unlimited).
    ///
    /// Each query execution creates a `MemoryTracker` with this
    /// budget.  Intermediate allocations (collected `RecordBatch`es)
    /// are charged against the tracker; if the budget is exceeded the
    /// query fails with `QueryMemoryExceeded` instead of causing OOM.
    #[serde(default = "default_per_query_memory_limit")]
    pub per_query_memory_limit: usize,
    /// Query execution timeout (default: 60s, `Duration::ZERO` = no timeout).
    ///
    /// Queries that exceed this duration are aborted with a
    /// `QueryTimeout` error to prevent runaway scans.
    #[serde(default = "default_query_timeout")]
    pub query_timeout: Duration,
    /// How many threads one call may use — see [`Parallelism`]
    /// (default: `Auto`, one per core; [`ChronixConfig::small`]: `Serial`).
    #[serde(default)]
    pub parallelism: Parallelism,
    /// Analytics engine configuration.
    #[serde(default)]
    pub analytics: AnalyticsConfig,
    /// Soft-delete TTL for dropped measurements.
    ///
    /// When set, `drop_measurement` marks the measurement as "pending
    /// deletion" with a deadline instead of immediately removing its
    /// segments. A background GC pass hard-deletes measurements that
    /// have been pending longer than this TTL, allowing accidental drops
    /// to be recovered within the grace window.
    ///
    /// Default: `None` (immediate hard-delete, original behaviour).
    #[serde(default)]
    pub soft_delete_ttl: Option<Duration>,
    /// How far ahead of the wall clock a point's timestamp may be
    /// (default: 1 hour).
    ///
    /// A point beyond this is rejected before admission, on every write
    /// path including `backfill`. The out-of-order window is anchored on
    /// the newest *admitted* timestamp, so without this bound one point
    /// from a device with a broken clock would move the window years into
    /// the future and every real write after it would be rejected until
    /// the next restart.
    #[serde(default = "default_future_write_tolerance")]
    pub future_write_tolerance: Duration,
    /// Per-column encryption in the segment format — see [`FieldEncryption`].
    ///
    /// Empty by default: nothing is encrypted, and the data directory is the
    /// filesystem's job.
    #[serde(default)]
    pub field_encryption: FieldEncryption,
    /// Take a checkpoint on a schedule — see [`Checkpoints`].
    ///
    /// Off by default. A backup is a policy decision, and a database that
    /// starts writing copies of itself somewhere the operator did not ask
    /// for is worse than one that does nothing.
    #[serde(default)]
    pub checkpoints: Checkpoints,
    /// Open the directory for queries only (default: `false`).
    ///
    /// Nothing is created, locked or written: the WAL is replayed into memory
    /// and left on disk, no maintenance thread starts, and every write is
    /// refused with `ReadOnly`. A directory a running process holds is
    /// refused too — query that process instead. For a directory copied off
    /// a device, where opening it normally would change the evidence.
    #[serde(default)]
    pub read_only: bool,
}

impl Default for ChronixConfig {
    fn default() -> Self {
        // Through the builder, so the defaults have one definition rather
        // than two that can disagree. `data_dir` matches the server's own
        // default, which is what an operator who omits it expects.
        ChronixConfigBuilder::default()
            .data_dir("./chronix-data")
            .build()
            .expect("the builder's own defaults must be valid")
    }
}

impl ChronixConfig {
    /// A configuration preset for small-footprint deployments — IoT
    /// gateways and edge devices with 512 MB–1 GB of RAM and flash (eMMC/SD)
    /// storage.
    ///
    /// Compared to the default configuration:
    ///
    /// - **Memory budget ≈ 48 MB** — 8 MB memtable flush threshold,
    ///   24 MB total memtable budget, 16 MB segment cache.
    /// - **Flash-friendly WAL** — `Periodic(5s)` fsync coalesces syncs to
    ///   reduce write amplification and flash wear; up to ~5 s of the most
    ///   recent writes may be lost on power failure. Choose
    ///   [`FsyncPolicy::PerBatch`] instead if that is not acceptable.
    /// - **Single compaction worker** — bounds background CPU and I/O.
    /// - **Serial queries and analytics** — [`Parallelism::Serial`]: a scan
    ///   or forecast runs on the caller's thread and starts no other.
    ///
    /// All fields remain overridable after construction.
    #[must_use]
    pub fn small(data_dir: impl Into<PathBuf>) -> Self {
        Self::builder()
            .data_dir(data_dir)
            .memtable_flush_threshold(8 * 1024 * 1024) // 8 MB
            .max_memtable_memory(24 * 1024 * 1024) // 24 MB
            .segment_cache_size(16 * 1024 * 1024) // 16 MB
            // 4 096 events ≈ 450 KiB, and at a gateway's 50 points/s
            // still eighty seconds of tolerance for a slow subscriber. The
            // 65 536 default is a server's number.
            .cdc_capacity(4_096)
            .compaction_concurrency(1)
            .parallelism(Parallelism::Serial)
            .maintenance_interval(Duration::from_secs(60))
            .max_unflushed_age(Some(Duration::from_secs(60)))
            .wal_fsync_policy(FsyncPolicy::Periodic(Duration::from_secs(5)))
            .wal_max_file_size(8 * 1024 * 1024) // 8 MB — bounded replay on tiny devices
            .build()
            .expect("BUG: the small-footprint preset must always validate")
    }

    /// Returns a builder with sensible defaults.
    #[must_use]
    pub fn builder() -> ChronixConfigBuilder {
        ChronixConfigBuilder::default()
    }

    /// Load configuration from a TOML file, then apply builder overrides.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError`] if the file cannot be read, parsed, or fails
    /// validation.
    pub fn from_toml(path: &Path) -> Result<Self, ConfigError> {
        let content = std::fs::read_to_string(path)?;
        let config: Self = toml::from_str(&content)?;
        config.validate()?;
        Ok(config)
    }

    /// Validate configuration invariants.
    ///
    /// Called by `from_toml` and [`ChronixConfigBuilder::build`] to enforce
    /// structural invariants on the final configuration.
    /// # Errors
    ///
    /// Returns [`ConfigError`] when any field is out of range or
    /// internally inconsistent (see the individual checks).
    pub fn validate(&self) -> Result<(), ConfigError> {
        self.field_encryption.validate()?;
        self.checkpoints.validate()?;
        if self.memtable_flush_threshold == 0 {
            return Err(ConfigError::Validation {
                message: "memtable_flush_threshold must be > 0".into(),
            });
        }
        if self.max_memtable_memory == 0 {
            return Err(ConfigError::Validation {
                message: "max_memtable_memory must be > 0".into(),
            });
        }
        if self.max_memtable_memory < self.memtable_flush_threshold {
            return Err(ConfigError::Validation {
                message: format!(
                    "max_memtable_memory ({}) must be >= memtable_flush_threshold ({})",
                    self.max_memtable_memory, self.memtable_flush_threshold
                ),
            });
        }
        if self.flush_concurrency == 0 {
            return Err(ConfigError::Validation {
                message: "flush_concurrency must be > 0".into(),
            });
        }
        if self.shard_duration.is_zero() {
            return Err(ConfigError::Validation {
                message: "shard_duration must be > 0".into(),
            });
        }
        if let Some(retention) = &self.retention
            && *retention < self.shard_duration
        {
            return Err(ConfigError::Validation {
                message: format!(
                    "retention ({retention:?}) must be >= shard_duration ({:?})",
                    self.shard_duration
                ),
            });
        }
        if self.compaction_concurrency == 0 {
            return Err(ConfigError::Validation {
                message: "compaction_concurrency must be > 0".into(),
            });
        }
        if self.max_unflushed_age.is_some_and(|age| age.is_zero()) {
            return Err(ConfigError::Validation {
                message: "max_unflushed_age must be > 0 when set; omit it to disable".into(),
            });
        }
        if self.compaction_max_tasks_per_pass > 4096 {
            return Err(ConfigError::Validation {
                message: format!(
                    "compaction_max_tasks_per_pass must be <= 4096, got {}",
                    self.compaction_max_tasks_per_pass
                ),
            });
        }
        if !(2..=32).contains(&self.compaction_count_trigger) {
            return Err(ConfigError::Validation {
                message: format!(
                    "compaction_count_trigger must be in 2..=32, got {}",
                    self.compaction_count_trigger
                ),
            });
        }
        if !(2..=32).contains(&self.compaction_size_tier_threshold) {
            return Err(ConfigError::Validation {
                message: format!(
                    "compaction_size_tier_threshold must be in 2..=32, got {}",
                    self.compaction_size_tier_threshold
                ),
            });
        }
        if self.max_series_cardinality == 0 {
            return Err(ConfigError::Validation {
                message: "max_series_cardinality must be > 0".into(),
            });
        }
        if self.wal.max_file_size == 0 {
            return Err(ConfigError::Validation {
                message: "WAL max_file_size must be > 0".into(),
            });
        }
        if self.wal.max_unflushed_wals == 0 {
            return Err(ConfigError::Validation {
                message: "WAL max_unflushed_wals must be > 0".into(),
            });
        }

        // Validate compaction and analytics settings at startup
        // to surface misconfigurations early.
        if self.analytics.max_forecast_horizon == 0 {
            return Err(ConfigError::Validation {
                message: "analytics.max_forecast_horizon must be > 0".into(),
            });
        }
        if self.analytics.max_training_points == 0 {
            return Err(ConfigError::Validation {
                message: "analytics.max_training_points must be > 0".into(),
            });
        }
        Ok(())
    }
}

/// Builder for [`ChronixConfig`] with validation on `build()`.
#[derive(Debug, Clone)]
pub struct ChronixConfigBuilder {
    data_dir: Option<PathBuf>,
    wal: WalConfig,
    memtable_flush_threshold: usize,
    max_memtable_memory: usize,
    flush_concurrency: usize,
    shard_duration: Duration,
    ooo_shard_tolerance: u32,
    retention: Option<Duration>,
    measurement_retention: HashMap<String, Duration>,
    compression: CompressionCodec,
    zstd_level: i32,
    zstd_dict_training: bool,
    float_encoding: FloatEncoding,
    segment_cache_size: usize,
    cdc_capacity: usize,
    enable_last_value_cache: bool,
    lvc_measurements: Option<HashSet<String>>,
    compaction_concurrency: usize,
    maintenance_interval: Duration,
    max_unflushed_age: Option<Duration>,
    field_encryption: FieldEncryption,
    checkpoints: Checkpoints,
    read_only: bool,
    max_series_cardinality: usize,
    max_query_result_bytes: usize,
    max_active_queries: usize,
    compaction_max_input_bytes: usize,
    compaction_max_inflight_bytes: usize,
    compaction_max_tasks_per_pass: usize,
    compaction_pass_budget: Duration,
    compaction_count_trigger: usize,
    compaction_strategy: CompactionStrategy,
    compaction_size_tier_threshold: usize,
    per_query_memory_limit: usize,
    query_timeout: Duration,
    parallelism: Parallelism,
    analytics: AnalyticsConfig,
    soft_delete_ttl: Option<Duration>,
    future_write_tolerance: Duration,
}

impl Default for ChronixConfigBuilder {
    fn default() -> Self {
        Self {
            data_dir: None,
            wal: WalConfig::default(),
            memtable_flush_threshold: 64 * 1024 * 1024, // 64 MB
            max_memtable_memory: 256 * 1024 * 1024,     // 256 MB
            flush_concurrency: 4,
            shard_duration: Duration::from_secs(3600), // 1 hour
            ooo_shard_tolerance: 2,
            retention: None,
            measurement_retention: HashMap::new(),
            compression: CompressionCodec::default(),
            zstd_level: default_zstd_level(),
            zstd_dict_training: false,
            float_encoding: FloatEncoding::default(),
            segment_cache_size: 512 * 1024 * 1024, // 512 MB
            cdc_capacity: default_cdc_capacity(),
            enable_last_value_cache: false,
            lvc_measurements: None,
            compaction_concurrency: 2,
            maintenance_interval: default_maintenance_interval(),
            max_unflushed_age: None,
            field_encryption: FieldEncryption::default(),
            checkpoints: Checkpoints::default(),
            read_only: false,
            max_series_cardinality: 1_000_000,
            max_query_result_bytes: default_max_query_result_bytes(),
            max_active_queries: 0,
            compaction_max_input_bytes: default_compaction_max_input_bytes(),
            compaction_max_inflight_bytes: default_compaction_max_inflight_bytes(),
            compaction_max_tasks_per_pass: default_compaction_max_tasks_per_pass(),
            compaction_pass_budget: default_compaction_pass_budget(),
            compaction_count_trigger: default_compaction_count_trigger(),
            compaction_strategy: default_compaction_strategy(),
            compaction_size_tier_threshold: default_compaction_size_tier_threshold(),
            per_query_memory_limit: default_per_query_memory_limit(),
            query_timeout: default_query_timeout(),
            parallelism: Parallelism::Auto,
            analytics: AnalyticsConfig::default(),
            soft_delete_ttl: None,
            future_write_tolerance: default_future_write_tolerance(),
        }
    }
}

impl ChronixConfigBuilder {
    /// Set the data directory path (required).
    #[must_use]
    pub fn data_dir(mut self, path: impl Into<PathBuf>) -> Self {
        self.data_dir = Some(path.into());
        self
    }

    /// Set the WAL fsync policy.
    #[must_use]
    pub fn wal_fsync_policy(mut self, policy: FsyncPolicy) -> Self {
        self.wal.fsync_policy = policy;
        self
    }

    /// Set the maximum WAL file size.
    #[must_use]
    pub fn wal_max_file_size(mut self, size: usize) -> Self {
        self.wal.max_file_size = size;
        self
    }

    /// Set the maximum number of unflushed WAL files.
    #[must_use]
    pub fn wal_max_unflushed(mut self, count: usize) -> Self {
        self.wal.max_unflushed_wals = count;
        self
    }

    /// Set an optional delay before a group-commit leader flushes and fsyncs.
    ///
    /// Zero (the default) keeps immediate group commit. A small delay trades
    /// acknowledgement latency for fewer WAL writes and fsyncs under a burst
    /// of small batches.
    #[must_use]
    pub fn wal_group_commit_delay(mut self, delay: Duration) -> Self {
        self.wal.group_commit_delay = delay;
        self
    }

    /// Set how long a group-commit waiter blocks before it promotes itself
    /// to sync leader.
    ///
    /// The upstream default is 30 seconds — far longer than an embedded
    /// gateway's query timeout. A deployment should keep this at or below the
    /// latency it is willing to expose to a writer when the disk stalls.
    /// Sub-second values are rounded up to one second because the underlying
    /// configuration is in whole seconds.
    #[must_use]
    pub fn wal_group_sync_timeout(mut self, timeout: Duration) -> Self {
        self.wal.group_sync_timeout_secs = timeout
            .as_secs()
            .saturating_add(u64::from(timeout.subsec_nanos() > 0))
            .max(1);
        self
    }

    /// Set the memtable flush threshold in bytes.
    #[must_use]
    pub fn memtable_flush_threshold(mut self, size: usize) -> Self {
        self.memtable_flush_threshold = size;
        self
    }

    /// Set the maximum total memtable memory.
    #[must_use]
    pub fn max_memtable_memory(mut self, size: usize) -> Self {
        self.max_memtable_memory = size;
        self
    }

    /// Set how many measurement segments a flush writes concurrently.
    #[must_use]
    pub fn flush_concurrency(mut self, concurrency: usize) -> Self {
        self.flush_concurrency = concurrency;
        self
    }

    /// Set the time-shard duration.
    #[must_use]
    pub fn shard_duration(mut self, duration: Duration) -> Self {
        self.shard_duration = duration;
        self
    }

    /// Set the retention period (None for infinite).
    #[must_use]
    pub fn retention(mut self, duration: Option<Duration>) -> Self {
        self.retention = duration;
        self
    }

    /// Set the compression codec.
    #[must_use]
    pub fn compression(mut self, codec: CompressionCodec) -> Self {
        self.compression = codec;
        self
    }

    /// Set the Zstd compression level for new segments (1–22).
    #[must_use]
    pub fn zstd_level(mut self, level: i32) -> Self {
        self.zstd_level = level;
        self
    }

    /// Enable Zstd dictionary training for new segments.
    #[must_use]
    pub fn zstd_dict_training(mut self, enabled: bool) -> Self {
        self.zstd_dict_training = enabled;
        self
    }

    /// Set the float encoding algorithm.
    #[must_use]
    pub fn float_encoding(mut self, encoding: FloatEncoding) -> Self {
        self.float_encoding = encoding;
        self
    }

    /// Set the out-of-order shard tolerance (in shard units).
    #[must_use]
    pub fn ooo_shard_tolerance(mut self, tolerance: u32) -> Self {
        self.ooo_shard_tolerance = tolerance;
        self
    }

    /// Add a per-measurement retention override.
    #[must_use]
    pub fn measurement_retention(
        mut self,
        measurement: impl Into<String>,
        duration: Duration,
    ) -> Self {
        self.measurement_retention
            .insert(measurement.into(), duration);
        self
    }

    /// Set the maximum concurrent compaction tasks.
    #[must_use]
    pub fn compaction_concurrency(mut self, concurrency: usize) -> Self {
        self.compaction_concurrency = concurrency;
        self
    }

    /// Declare which columns are encrypted and where their keys live.
    ///
    /// See [`FieldEncryption`]. The declaration is checked at
    /// [`build`](Self::build); the keys themselves are resolved from the
    /// environment when the database is opened, so a missing variable is a
    /// startup error rather than a column that silently writes plaintext.
    #[must_use]
    pub fn field_encryption(mut self, settings: FieldEncryption) -> Self {
        self.field_encryption = settings;
        self
    }

    /// Open for queries only — see [`ChronixConfig::read_only`].
    #[must_use]
    pub fn read_only(mut self, read_only: bool) -> Self {
        self.read_only = read_only;
        self
    }

    /// Take a checkpoint on a schedule — see [`Checkpoints`].
    #[must_use]
    pub fn checkpoints(mut self, settings: Checkpoints) -> Self {
        self.checkpoints = settings;
        self
    }

    /// Set how often the built-in maintenance thread compacts, materialises
    /// rollups and enforces retention. `Duration::ZERO` disables the
    /// periodic passes.
    #[must_use]
    pub fn maintenance_interval(mut self, interval: Duration) -> Self {
        self.maintenance_interval = interval;
        self
    }

    /// Set the maximum age of unflushed data before a time-triggered flush.
    ///
    /// `None` disables the age trigger. This is independent of
    /// [`Self::maintenance_interval`], which only schedules periodic passes.
    #[must_use]
    pub fn max_unflushed_age(mut self, age: Option<Duration>) -> Self {
        self.max_unflushed_age = age;
        self
    }

    /// Enable or disable the Last Value Cache.
    #[must_use]
    pub fn enable_last_value_cache(mut self, enable: bool) -> Self {
        self.enable_last_value_cache = enable;
        self
    }

    /// Restrict the Last Value Cache to specific measurements.
    ///
    /// When set, only the listed measurements participate in the LVC.
    /// Requires `enable_last_value_cache(true)` to have any effect.
    #[must_use]
    pub fn lvc_measurements(mut self, measurements: HashSet<String>) -> Self {
        self.lvc_measurements = Some(measurements);
        self
    }

    /// CDC event-bus capacity, in events.
    ///
    /// The ring is allocated on the first subscription; a deployment that
    /// never reads the CDC stream pays nothing for this.
    #[must_use]
    pub fn cdc_capacity(mut self, events: usize) -> Self {
        self.cdc_capacity = events;
        self
    }

    /// Set the segment cache size in bytes.
    #[must_use]
    pub fn segment_cache_size(mut self, size: usize) -> Self {
        self.segment_cache_size = size;
        self
    }

    /// Set the maximum series cardinality per shard.
    #[must_use]
    pub fn max_series_cardinality(mut self, max: usize) -> Self {
        self.max_series_cardinality = max;
        self
    }

    /// Set the maximum query result size in bytes (0 = unlimited).
    #[must_use]
    pub fn max_query_result_bytes(mut self, max: usize) -> Self {
        self.max_query_result_bytes = max;
        self
    }

    /// Set the maximum number of concurrently active scans (0 = unlimited).
    #[must_use]
    pub fn max_active_queries(mut self, max: usize) -> Self {
        self.max_active_queries = max;
        self
    }

    /// Set the maximum input bytes one compaction task may read (0 = unlimited).
    #[must_use]
    pub fn compaction_max_input_bytes(mut self, max: usize) -> Self {
        self.compaction_max_input_bytes = max;
        self
    }

    /// Set the maximum input bytes one compaction pass may dispatch (0 = unlimited).
    #[must_use]
    pub fn compaction_max_inflight_bytes(mut self, max: usize) -> Self {
        self.compaction_max_inflight_bytes = max;
        self
    }

    /// Set the maximum tasks one compaction pass may dispatch (0 = unlimited).
    #[must_use]
    pub fn compaction_max_tasks_per_pass(mut self, max: usize) -> Self {
        self.compaction_max_tasks_per_pass = max;
        self
    }

    /// Set the wall-clock budget for one compaction pass (zero = no cap).
    #[must_use]
    pub fn compaction_pass_budget(mut self, budget: Duration) -> Self {
        self.compaction_pass_budget = budget;
        self
    }

    /// Set the number of active segments that triggers a TWCS merge.
    #[must_use]
    pub fn compaction_count_trigger(mut self, count: usize) -> Self {
        self.compaction_count_trigger = count;
        self
    }

    /// Set the compaction strategy.
    #[must_use]
    pub fn compaction_strategy(mut self, strategy: CompactionStrategy) -> Self {
        self.compaction_strategy = strategy;
        self
    }

    /// Set the number of segments in one size tier that triggers a merge.
    #[must_use]
    pub fn compaction_size_tier_threshold(mut self, count: usize) -> Self {
        self.compaction_size_tier_threshold = count;
        self
    }

    /// Set the per-query memory budget in bytes (0 = unlimited).
    #[must_use]
    pub fn per_query_memory_limit(mut self, limit: usize) -> Self {
        self.per_query_memory_limit = limit;
        self
    }

    /// Set the query execution timeout (`Duration::ZERO` = no timeout).
    #[must_use]
    pub fn query_timeout(mut self, timeout: Duration) -> Self {
        self.query_timeout = timeout;
        self
    }

    /// Set how many threads one call may use — see [`Parallelism`].
    #[must_use]
    pub fn parallelism(mut self, parallelism: Parallelism) -> Self {
        self.parallelism = parallelism;
        self
    }

    /// Set the analytics engine configuration.
    #[must_use]
    pub fn analytics(mut self, config: AnalyticsConfig) -> Self {
        self.analytics = config;
        self
    }

    /// Set the soft-delete TTL for dropped measurements.
    ///
    /// When set, `drop_measurement` marks the measurement as pending
    /// deletion instead of immediately removing data.
    #[must_use]
    pub fn soft_delete_ttl(mut self, ttl: Option<Duration>) -> Self {
        self.soft_delete_ttl = ttl;
        self
    }

    /// Set how far ahead of the wall clock a timestamp may be (default: 1 h).
    #[must_use]
    pub fn future_write_tolerance(mut self, tolerance: Duration) -> Self {
        self.future_write_tolerance = tolerance;
        self
    }

    /// Build the configuration, validating all constraints.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError`] if a required field is missing or a constraint
    /// is violated.
    pub fn build(self) -> Result<ChronixConfig, ConfigError> {
        let data_dir = self
            .data_dir
            .ok_or(ConfigError::MissingField { field: "data_dir" })?;

        // Construct the config first, then validate shared invariants via
        // the single `ChronixConfig::validate()` method.
        let config = ChronixConfig {
            data_dir,
            wal: self.wal,
            memtable_flush_threshold: self.memtable_flush_threshold,
            max_memtable_memory: self.max_memtable_memory,
            flush_concurrency: self.flush_concurrency,
            shard_duration: self.shard_duration,
            ooo_shard_tolerance: self.ooo_shard_tolerance,
            retention: self.retention,
            measurement_retention: self.measurement_retention,
            compression: self.compression,
            zstd_level: self.zstd_level,
            zstd_dict_training: self.zstd_dict_training,
            float_encoding: self.float_encoding,
            segment_cache_size: self.segment_cache_size,
            cdc_capacity: self.cdc_capacity,
            enable_last_value_cache: self.enable_last_value_cache,
            lvc_measurements: self.lvc_measurements,
            compaction_concurrency: self.compaction_concurrency,
            maintenance_interval: self.maintenance_interval,
            max_unflushed_age: self.max_unflushed_age,
            max_series_cardinality: self.max_series_cardinality,
            max_query_result_bytes: self.max_query_result_bytes,
            max_active_queries: self.max_active_queries,
            compaction_max_input_bytes: self.compaction_max_input_bytes,
            compaction_max_inflight_bytes: self.compaction_max_inflight_bytes,
            compaction_max_tasks_per_pass: self.compaction_max_tasks_per_pass,
            compaction_pass_budget: self.compaction_pass_budget,
            compaction_count_trigger: self.compaction_count_trigger,
            compaction_strategy: self.compaction_strategy,
            compaction_size_tier_threshold: self.compaction_size_tier_threshold,
            per_query_memory_limit: self.per_query_memory_limit,
            query_timeout: self.query_timeout,
            parallelism: self.parallelism,
            analytics: self.analytics,
            soft_delete_ttl: self.soft_delete_ttl,
            future_write_tolerance: self.future_write_tolerance,
            field_encryption: self.field_encryption,
            checkpoints: self.checkpoints,
            read_only: self.read_only,
        };

        // Shared structural validation (same checks as from_toml path).
        config.validate()?;

        // Builder-only checks below.

        // Warn when segment_cache_size is zero.
        if config.segment_cache_size == 0 {
            tracing::warn!("segment_cache_size is 0 — segment caching is effectively disabled");
        }

        Ok(config)
    }
}

#[cfg(test)]
mod tests {
    use super::Parallelism;

    #[derive(serde::Deserialize)]
    struct P {
        parallelism: Parallelism,
    }

    fn parse(v: &str) -> Result<Parallelism, String> {
        toml::from_str::<P>(&format!("parallelism = {v}"))
            .map(|p| p.parallelism)
            .map_err(|e| e.to_string())
    }

    #[test]
    fn parallelism_parses_the_three_spellings() {
        assert_eq!(parse(r#""serial""#).unwrap(), Parallelism::Serial);
        assert_eq!(parse(r#""auto""#).unwrap(), Parallelism::Auto);
        assert_eq!(parse("4").unwrap(), Parallelism::threads(4));
        assert_eq!(parse("4").unwrap().budget(), 4);
    }

    #[test]
    fn one_thread_is_serial_and_zero_is_refused_by_name() {
        assert_eq!(parse("1").unwrap(), Parallelism::Serial);
        assert_eq!(Parallelism::threads(1), Parallelism::Serial);
        let err = parse("0").unwrap_err();
        assert!(err.contains("parallelism"), "{err}");
        let err = parse(r#""lots""#).unwrap_err();
        assert!(
            err.contains("parallelism") && err.contains("serial"),
            "{err}"
        );
    }

    #[test]
    fn small_is_serial_and_the_default_is_auto() {
        assert_eq!(
            super::ChronixConfig::small("/tmp/x").parallelism,
            Parallelism::Serial
        );
        assert_eq!(
            super::ChronixConfig::default().parallelism,
            Parallelism::Auto
        );
        assert!(Parallelism::Auto.budget() >= 1);
    }

    #[test]
    fn parallelism_round_trips_through_toml() {
        for p in [
            Parallelism::Serial,
            Parallelism::Auto,
            Parallelism::threads(3),
        ] {
            #[derive(serde::Serialize)]
            struct W {
                parallelism: Parallelism,
            }
            let text = toml::to_string(&W { parallelism: p }).unwrap();
            assert_eq!(toml::from_str::<P>(&text).unwrap().parallelism, p);
        }
    }

    /// A setting the section does not act on is not a setting it accepts.
    ///
    /// `scripts/check-docs.sh` asks the same question of every config struct
    /// in the tree — a `pub` field nothing ever writes `.name` against is a
    /// key a file may set and be ignored on. This pins the consequence for
    /// the four that were found that way.
    #[test]
    fn the_section_refuses_a_key_it_would_not_act_on() {
        let ok: AnalyticsConfig =
            toml::from_str("max_forecast_horizon = 100\nmax_training_points = 500\n")
                .expect("the documented keys must load");
        assert_eq!(ok.max_forecast_horizon, 100);
        assert_eq!(ok.max_training_points, 500);

        for key in [
            "default_forecast_model = \"holt\"",
            "default_anomaly_method = \"iqr\"",
            "default_confidence_level = 0.99",
            "default_anomaly_threshold = 4.0",
        ] {
            let err = toml::from_str::<AnalyticsConfig>(key)
                .expect_err("a key the section does not act on must be refused")
                .to_string();
            assert!(
                err.contains("unknown field"),
                "`{key}` was refused for the wrong reason: {err}"
            );
        }
    }

    use super::*;

    /// A TOML file may set only what it changes; everything else defaults.
    #[test]
    fn a_partial_toml_file_loads_with_defaults_for_the_rest() {
        let toml = r#"
            data_dir = "/var/lib/chronix"
            memtable_flush_threshold = 8388608

            [analytics]
            max_forecast_horizon = 720
        "#;
        let config: ChronixConfig = toml::from_str(toml).expect("a partial file must load");
        assert_eq!(config.data_dir, PathBuf::from("/var/lib/chronix"));
        assert_eq!(config.memtable_flush_threshold, 8 * 1024 * 1024);
        assert_eq!(config.analytics.max_forecast_horizon, 720);
        // Untouched settings keep their defaults.
        assert_eq!(config.shard_duration, Duration::from_secs(3600));
        assert_eq!(config.analytics.max_training_points, 1_000_000);
    }

    /// A *misspelled* key is still an error, because a silently ignored
    /// setting is the failure this file has been bitten by.
    #[test]
    fn a_misspelled_key_is_refused() {
        let toml = "data_dir = \"/tmp\"\nmemtable_flush_threshhold = 1\n";
        assert!(toml::from_str::<ChronixConfig>(toml).is_err());
    }

    #[test]
    fn builder_defaults_valid() {
        let config = ChronixConfig::builder().data_dir("./data").build().unwrap();

        assert_eq!(config.data_dir, PathBuf::from("./data"));
        assert_eq!(config.wal.fsync_policy, FsyncPolicy::PerBatch);
        assert_eq!(config.wal.max_file_size, 32 * 1024 * 1024);
        assert_eq!(config.wal.max_unflushed_wals, 4);
        assert_eq!(config.memtable_flush_threshold, 64 * 1024 * 1024);
        assert_eq!(config.max_memtable_memory, 256 * 1024 * 1024);
        assert_eq!(config.shard_duration, Duration::from_secs(3600));
        assert_eq!(config.compression, CompressionCodec::Lz4);
        assert_eq!(config.float_encoding, FloatEncoding::Chimp);
        assert!(!config.enable_last_value_cache);
        assert_eq!(config.compaction_concurrency, 2);
        assert_eq!(config.compaction_count_trigger, 4);
        assert_eq!(config.compaction_strategy, CompactionStrategy::Hybrid);
        assert_eq!(config.compaction_size_tier_threshold, 4);
        assert_eq!(config.compaction_max_input_bytes, 256 * 1024 * 1024);
        assert_eq!(config.compaction_max_inflight_bytes, 2 * 1024 * 1024 * 1024);
        assert_eq!(config.compaction_pass_budget, Duration::from_secs(30));
        assert_eq!(config.max_active_queries, 0);
        assert_eq!(config.max_series_cardinality, 1_000_000);
        assert_eq!(config.max_unflushed_age, None);
    }

    #[test]
    fn max_unflushed_age_is_independent_of_maintenance_interval() {
        let config = ChronixConfig::builder()
            .data_dir("./data")
            .maintenance_interval(Duration::from_millis(50))
            .max_unflushed_age(Some(Duration::from_millis(250)))
            .build()
            .unwrap();

        assert_eq!(config.maintenance_interval, Duration::from_millis(50));
        assert_eq!(config.max_unflushed_age, Some(Duration::from_millis(250)));
    }

    #[test]
    fn builder_refuses_zero_max_unflushed_age() {
        let err = ChronixConfig::builder()
            .data_dir("./data")
            .max_unflushed_age(Some(Duration::ZERO))
            .build()
            .unwrap_err();
        assert!(err.to_string().contains("max_unflushed_age"), "{err}");
    }

    #[test]
    fn max_unflushed_age_round_trips_through_toml() {
        let config = ChronixConfig::builder()
            .data_dir("./data")
            .max_unflushed_age(Some(Duration::from_millis(250)))
            .build()
            .unwrap();
        let text = toml::to_string_pretty(&config).unwrap();
        let back: ChronixConfig = toml::from_str(&text).unwrap();
        assert_eq!(back.max_unflushed_age, Some(Duration::from_millis(250)));
    }

    #[test]
    fn builder_accepts_explicit_compaction_and_query_limits() {
        let config = ChronixConfig::builder()
            .data_dir("./data")
            .max_active_queries(8)
            .compaction_max_input_bytes(128 * 1024 * 1024)
            .compaction_max_inflight_bytes(512 * 1024 * 1024)
            .compaction_pass_budget(Duration::from_secs(7))
            .compaction_count_trigger(2)
            .compaction_strategy(CompactionStrategy::SizeTiered)
            .compaction_size_tier_threshold(2)
            .build()
            .unwrap();

        assert_eq!(config.max_active_queries, 8);
        assert_eq!(config.compaction_max_input_bytes, 128 * 1024 * 1024);
        assert_eq!(config.compaction_max_inflight_bytes, 512 * 1024 * 1024);
        assert_eq!(config.compaction_pass_budget, Duration::from_secs(7));
        assert_eq!(config.compaction_count_trigger, 2);
        assert_eq!(config.compaction_strategy, CompactionStrategy::SizeTiered);
        assert_eq!(config.compaction_size_tier_threshold, 2);
    }

    #[test]
    fn builder_refuses_out_of_range_compaction_count_trigger() {
        for trigger in [0, 1, 33] {
            let err = ChronixConfig::builder()
                .data_dir("./data")
                .compaction_count_trigger(trigger)
                .build()
                .unwrap_err();
            assert!(
                err.to_string().contains("compaction_count_trigger"),
                "trigger {trigger} was refused for the wrong reason: {err}"
            );
        }
    }

    #[test]
    fn builder_missing_data_dir() {
        let err = ChronixConfig::builder().build().unwrap_err();
        assert!(matches!(
            err,
            ConfigError::MissingField { field: "data_dir" }
        ));
    }

    #[test]
    fn builder_zero_flush_threshold() {
        let err = ChronixConfig::builder()
            .data_dir("./data")
            .memtable_flush_threshold(0)
            .build()
            .unwrap_err();
        assert!(err.to_string().contains("memtable_flush_threshold"));
    }

    #[test]
    fn builder_memory_less_than_threshold() {
        let err = ChronixConfig::builder()
            .data_dir("./data")
            .memtable_flush_threshold(100)
            .max_memtable_memory(50)
            .build()
            .unwrap_err();
        assert!(err.to_string().contains("max_memtable_memory"));
    }

    #[test]
    fn builder_retention_less_than_shard() {
        let err = ChronixConfig::builder()
            .data_dir("./data")
            .shard_duration(Duration::from_secs(3600))
            .retention(Some(Duration::from_secs(60)))
            .build()
            .unwrap_err();
        assert!(err.to_string().contains("retention"));
    }

    #[test]
    fn builder_zero_shard_duration() {
        let err = ChronixConfig::builder()
            .data_dir("./data")
            .shard_duration(Duration::ZERO)
            .build()
            .unwrap_err();
        assert!(err.to_string().contains("shard_duration"));
    }

    #[test]
    fn builder_no_retention() {
        let config = ChronixConfig::builder()
            .data_dir("./data")
            .retention(None)
            .build()
            .unwrap();
        assert!(config.retention.is_none());
    }

    #[test]
    fn builder_custom_wal() {
        let config = ChronixConfig::builder()
            .data_dir("./data")
            .wal_fsync_policy(FsyncPolicy::PerWrite)
            .wal_max_file_size(16 * 1024 * 1024)
            .wal_max_unflushed(8)
            .wal_group_sync_timeout(Duration::from_secs(3))
            .build()
            .unwrap();
        assert_eq!(config.wal.fsync_policy, FsyncPolicy::PerWrite);
        assert_eq!(config.wal.max_file_size, 16 * 1024 * 1024);
        assert_eq!(config.wal.max_unflushed_wals, 8);
        assert_eq!(config.wal.group_sync_timeout_secs, 3);

        let sub_second = ChronixConfig::builder()
            .data_dir("./data")
            .wal_group_sync_timeout(Duration::from_millis(10))
            .build()
            .unwrap();
        assert_eq!(sub_second.wal.group_sync_timeout_secs, 1);
    }

    #[test]
    fn config_serde_roundtrip() {
        let config = ChronixConfig::builder().data_dir("./data").build().unwrap();
        let json = serde_json::to_string(&config).unwrap();
        let back: ChronixConfig = serde_json::from_str(&json).unwrap();
        assert_eq!(config.data_dir, back.data_dir);
        assert_eq!(config.wal.max_file_size, back.wal.max_file_size);
    }

    /// Miri runs with filesystem isolation, so the three tests that reach the
    /// filesystem carry their own `ignore` rather than being named in the CI
    /// command: a `--skip` list has to be edited every time such a test is
    /// added, and the one nobody remembered to add is the one that breaks the
    /// job.
    #[test]
    #[cfg_attr(miri, ignore = "reaches the filesystem")]
    fn config_toml_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");

        let config = ChronixConfig::builder().data_dir("./data").build().unwrap();

        let toml_str = toml::to_string_pretty(&config).unwrap();
        std::fs::write(&path, &toml_str).unwrap();

        let loaded = ChronixConfig::from_toml(&path).unwrap();
        assert_eq!(config.data_dir, loaded.data_dir);
    }

    #[test]
    fn fsync_policy_default() {
        assert_eq!(FsyncPolicy::default(), FsyncPolicy::PerBatch);
    }

    #[test]
    fn compression_codec_default() {
        assert_eq!(CompressionCodec::default(), CompressionCodec::Lz4);
    }

    #[test]
    fn float_encoding_default() {
        assert_eq!(FloatEncoding::default(), FloatEncoding::Chimp);
    }

    #[test]
    fn builder_zero_max_memtable_memory() {
        let err = ChronixConfig::builder()
            .data_dir("./data")
            .max_memtable_memory(0)
            .build()
            .unwrap_err();
        assert!(err.to_string().contains("max_memtable_memory"));
    }

    #[test]
    fn builder_zero_compaction_concurrency() {
        let err = ChronixConfig::builder()
            .data_dir("./data")
            .compaction_concurrency(0)
            .build()
            .unwrap_err();
        assert!(err.to_string().contains("compaction_concurrency"));
    }

    #[test]
    fn builder_zero_flush_concurrency() {
        let err = ChronixConfig::builder()
            .data_dir("./data")
            .flush_concurrency(0)
            .build()
            .unwrap_err();
        assert!(err.to_string().contains("flush_concurrency"));
    }

    #[test]
    fn builder_zero_wal_max_file_size() {
        let err = ChronixConfig::builder()
            .data_dir("./data")
            .wal_max_file_size(0)
            .build()
            .unwrap_err();
        assert!(err.to_string().contains("max_file_size"));
    }

    #[test]
    fn builder_zero_wal_max_unflushed() {
        let err = ChronixConfig::builder()
            .data_dir("./data")
            .wal_max_unflushed(0)
            .build()
            .unwrap_err();
        assert!(err.to_string().contains("max_unflushed"));
    }

    #[test]
    #[cfg_attr(miri, ignore = "reaches the filesystem")]
    fn from_toml_nonexistent_file() {
        let err = ChronixConfig::from_toml(std::path::Path::new("/no/such/file.toml")).unwrap_err();
        assert!(matches!(err, ConfigError::Io(_)));
    }

    #[test]
    #[cfg_attr(miri, ignore = "reaches the filesystem")]
    fn from_toml_invalid_content() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bad.toml");
        std::fs::write(&path, "this is not valid toml [[[").unwrap();
        let err = ChronixConfig::from_toml(&path).unwrap_err();
        assert!(matches!(err, ConfigError::Parse(_)));
    }

    #[test]
    fn fsync_policy_display() {
        assert_eq!(FsyncPolicy::PerWrite.to_string(), "per-write");
        assert_eq!(FsyncPolicy::PerBatch.to_string(), "per-batch");
        let periodic = FsyncPolicy::Periodic(Duration::from_millis(500));
        assert!(periodic.to_string().contains("500"));
    }

    #[test]
    fn compression_codec_display() {
        assert_eq!(CompressionCodec::Lz4.to_string(), "lz4");
        assert_eq!(CompressionCodec::Zstd.to_string(), "zstd");
        assert_eq!(CompressionCodec::None.to_string(), "none");
    }

    #[test]
    fn float_encoding_display() {
        assert_eq!(FloatEncoding::Chimp.to_string(), "chimp");
        assert_eq!(FloatEncoding::Gorilla.to_string(), "gorilla");
        assert_eq!(FloatEncoding::Plain.to_string(), "plain");
    }

    #[test]
    fn wal_config_serde_roundtrip() {
        let config = WalConfig {
            fsync_policy: FsyncPolicy::Periodic(Duration::from_secs(5)),
            max_file_size: 16 * 1024 * 1024,
            max_unflushed_wals: 8,
            compress: true,
            group_sync_timeout_secs: 5,
            group_commit_delay: Duration::from_millis(1),
        };
        let json = serde_json::to_string(&config).unwrap();
        let back: WalConfig = serde_json::from_str(&json).unwrap();
        assert_eq!(config, back);
    }

    // ── Analytics validation ─────────────────────────────────────

    #[test]
    fn validate_zero_max_forecast_horizon() {
        let analytics = AnalyticsConfig {
            max_forecast_horizon: 0,
            ..AnalyticsConfig::default()
        };
        let err = ChronixConfig::builder()
            .data_dir("./data")
            .analytics(analytics)
            .build()
            .unwrap_err();
        assert!(err.to_string().contains("max_forecast_horizon"));
    }

    #[test]
    fn validate_zero_max_training_points() {
        let analytics = AnalyticsConfig {
            max_training_points: 0,
            ..AnalyticsConfig::default()
        };
        let err = ChronixConfig::builder()
            .data_dir("./data")
            .analytics(analytics)
            .build()
            .unwrap_err();
        assert!(err.to_string().contains("max_training_points"));
    }

    #[test]
    fn small_preset_is_valid_and_bounded() {
        let cfg = ChronixConfig::small("/tmp/chronix-small");
        assert!(cfg.validate().is_ok());
        assert_eq!(cfg.memtable_flush_threshold, 8 * 1024 * 1024);
        assert_eq!(cfg.max_memtable_memory, 24 * 1024 * 1024);
        assert_eq!(cfg.segment_cache_size, 16 * 1024 * 1024);
        assert_eq!(cfg.compaction_concurrency, 1);
        assert!(matches!(cfg.wal.fsync_policy, FsyncPolicy::Periodic(_)));
        assert_eq!(cfg.wal.max_file_size, 8 * 1024 * 1024);
    }
}
