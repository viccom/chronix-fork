//! Server configuration for chronixd.
//!
//! Extends the embedded `ChronixConfig` with server-specific settings:
//! bind addresses, TLS, gRPC, Prometheus metrics, and ingestion connectors.

use std::net::SocketAddr;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

/// Top-level server configuration — loaded from TOML or CLI arguments.
///
/// The file is a set of named sections: `[server]` holds the scalars the
/// process itself needs, `[database]` maps to [`chronix_core::ChronixConfig`],
/// and every other table switches a subsystem on by being present.
///
/// **Every struct in this file is `deny_unknown_fields`.** serde drops a table
/// it does not recognise as silently as a misspelt key, and this file's whole
/// purpose is to change behaviour — so a key it cannot act on is a startup
/// error naming it, never a default applied in silence.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerConfig {
    /// Process-level settings: listen addresses, limits, logging.
    #[serde(default)]
    pub server: ServerSettings,

    /// Distributed tracing export (optional — logging only if absent).
    #[serde(default)]
    pub tracing: Option<TracingSettings>,

    /// TLS configuration (optional — plaintext if absent).
    #[serde(default)]
    pub tls: Option<TlsConfig>,

    /// Signal triggers (optional — the endpoints 404 if absent).
    #[serde(default)]
    pub triggers: Option<TriggersConfig>,

    /// Periodic cold archiving (optional — nothing runs if absent).
    #[serde(default)]
    pub cold_archive: Option<ColdArchiveConfig>,

    /// Kafka ingestion connector configuration (optional).
    #[serde(default)]
    pub kafka: Option<crate::connector::KafkaConfig>,

    /// MQTT ingestion connector configuration (optional).
    #[serde(default)]
    pub mqtt: Option<crate::connector::MqttConfig>,

    /// Authentication configuration (optional — unauthenticated if absent).
    #[serde(default)]
    pub auth: Option<AuthConfig>,

    /// Audit log configuration.
    ///
    /// Absent means the audit trail exists only in the process log, which
    /// is not an audit trail: it does not survive a restart and nothing
    /// can prove it was not edited.
    #[serde(default)]
    pub audit: Option<AuditConfig>,

    /// Cluster configuration (optional — standalone if absent).
    #[serde(default)]
    pub cluster: Option<ClusterConfig>,

    /// The MCP server at `/mcp`.
    #[serde(default)]
    pub mcp: McpConfig,

    /// The console page at `/console`.
    #[serde(default)]
    pub console: ConsoleConfig,

    /// Embedded database configuration.
    #[serde(default)]
    pub database: DatabaseConfig,
}

/// The `[server]` section: everything the process needs that is not a
/// subsystem of its own.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerSettings {
    /// HTTP bind address (REST + Prometheus + health).
    #[serde(default = "default_http_addr")]
    pub http_addr: SocketAddr,

    /// gRPC bind address, or `None` to take the host from `http_addr`.
    ///
    /// Unset is not the same as the default: unset, the host follows `http_addr`
    /// and only the port is this endpoint's own, so `chronixd --bind
    /// 127.0.0.1:8086` keeps every listener on loopback. Set, it is used exactly
    /// as written.
    #[serde(default)]
    pub grpc_addr: Option<SocketAddr>,

    /// Flight SQL bind address, or `None` to take the host from `http_addr`.
    ///
    /// See [`grpc_addr`](Self::grpc_addr).
    #[serde(default)]
    pub flight_addr: Option<SocketAddr>,

    /// Absolute base URL clients use to reach this server, e.g.
    /// `https://metrics.example.com/chronix`.
    ///
    /// Only affects the `servers` entry of the generated OpenAPI document.
    /// Leave unset unless the spec is published somewhere it cannot be
    /// resolved relative to the server itself — the default relative `/` is
    /// correct behind reverse proxies and for wildcard bind addresses, both of
    /// which an absolute URL derived from `http_addr` would get wrong.
    #[serde(default)]
    pub public_url: Option<String>,

    /// Prometheus metrics path.
    #[serde(default = "default_metrics_path")]
    pub metrics_path: String,

    /// Whether the metrics endpoint requires authentication (default: true).
    /// Set to `false` to allow unauthenticated Prometheus scraping.
    /// When `false` and auth is enabled, the metrics path is automatically
    /// added to `auth.exempt_paths`.
    #[serde(default = "default_metrics_require_auth")]
    pub metrics_require_auth: bool,

    /// Maximum HTTP request body size in bytes (default: 10 MB).
    #[serde(default = "default_max_body_size")]
    pub max_body_size: usize,

    /// Logging format.
    ///
    /// An enum rather than a `String`: the reader matched `"json"` and fell
    /// through to the text formatter for everything else, so `log_format =
    /// "jsom"` started the server with plain-text logs and said nothing —
    /// and a log pipeline expecting JSON silently got none.
    #[serde(default)]
    pub log_format: LogFormat,

    /// Log level filter (e.g., "info", "debug", "chronixd=debug,chronix=info").
    #[serde(default = "default_log_level")]
    pub log_level: String,

    /// Enable gRPC server reflection (default: false).
    ///
    /// When enabled, the gRPC reflection service is registered **without**
    /// authentication, allowing tools like `grpcurl` to introspect the API.
    /// Disable in production to avoid exposing the service schema.
    #[serde(default)]
    pub grpc_reflection: bool,

    /// gRPC keepalive interval in seconds (0 = disabled).
    #[serde(default = "default_grpc_keepalive_secs")]
    pub grpc_keepalive_secs: u64,

    /// gRPC keepalive timeout in seconds.
    #[serde(default = "default_grpc_keepalive_timeout_secs")]
    pub grpc_keepalive_timeout_secs: u64,

    /// Server-side batch size for `StreamWrite` RPC (default: 10 000 points).
    #[serde(default = "default_stream_batch_size")]
    pub stream_batch_size: usize,

    /// Server-side batch interval in milliseconds for `StreamWrite` RPC (default: 100 ms).
    #[serde(default = "default_stream_batch_interval_ms")]
    pub stream_batch_interval_ms: u64,

    /// Deduplication window in seconds for `StreamWrite` RPC (0 = disabled, default: 300 s / 5 min).
    #[serde(default = "default_dedup_window_secs")]
    pub dedup_window_secs: u64,

    /// Maximum number of dedup-cache entries before oldest-quarter eviction kicks in
    /// (default: 1 000 000).  Each entry costs ~24 bytes (u64 hash + Instant).
    #[serde(default = "default_max_dedup_entries")]
    pub max_dedup_entries: usize,

    /// Startup attempts per ingestion connector before the server gives up.
    ///
    /// `0` (default) is fail-fast: a connector that cannot reach its broker
    /// stops the server rather than leaving it running with a dead ingestion
    /// path. Raise it when connectors and brokers start concurrently.
    #[serde(default)]
    pub connector_start_retries: u32,

    /// Initial backoff between connector start attempts, milliseconds.
    /// Doubles on each retry.
    #[serde(default = "default_connector_backoff_ms")]
    pub connector_start_retry_backoff_ms: u64,

    /// Root directory that backup and restore paths are confined to.
    ///
    /// Defaults to `backups/` inside the data directory. Everything the
    /// admin API reads or writes on the filesystem stays under this root:
    /// the endpoints take a path from the caller, and an absolute path used
    /// to be accepted anywhere, so a restore could read `/etc` and a backup
    /// could write over it.
    #[serde(default)]
    pub backup_root: Option<PathBuf>,

    /// Authorization — a directory of `.cedar` policy files.
    ///
    /// Setting it turns on policy evaluation; leaving it unset means no
    /// engine, which is **not** an empty policy set — an empty set denies
    /// everything. Policies are validated against the compiled-in schema at
    /// startup, so a rule naming an action or entity type this server never
    /// asks about is a startup error rather than a rule that never fires.
    ///
    /// Requires `[auth]`: a policy is written about a principal, and without
    /// authentication there is no principal to write one about.
    #[serde(default)]
    pub authz_policy_dir: Option<PathBuf>,

    /// Enable multi-tenant namespace isolation.
    ///
    /// When `true`, every ingested point is stamped with the namespace of the
    /// request that wrote it (`X-Namespace`, or `x-namespace` metadata for
    /// gRPC and Flight SQL), and every read — REST, SQL, PromQL, Flight SQL,
    /// gRPC, Prometheus remote read — is confined to that namespace.
    ///
    /// **Decide before ingesting.** Points written with tenancy off carry no
    /// namespace and are invisible to a scoped read; points written with it on
    /// are not addressable with it off. Switching a populated server is a
    /// re-ingest, not a config change.
    #[serde(default)]
    pub multi_tenancy: bool,

    /// CORS allowed origins. Empty or absent means restrictive (same-origin only).
    /// Use `["*"]` to allow all origins — requires `allow_unsafe_cors: true`.
    ///
    /// Wildcard CORS is rejected at startup unless explicitly opted-in
    /// via `allow_unsafe_cors`, preventing accidental misconfiguration.
    #[serde(default)]
    pub cors_allowed_origins: Vec<String>,

    /// Set to `true` to allow wildcard (`"*"`) CORS origins.
    /// This is a safety switch — without it, configuring `cors_allowed_origins: ["*"]`
    /// causes a startup error.
    #[serde(default)]
    pub allow_unsafe_cors: bool,

    /// SQL query timeout in seconds (default: 30). 0 = no timeout.
    #[serde(default = "default_sql_query_timeout_secs")]
    pub sql_query_timeout_secs: u64,

    /// PromQL query timeout in seconds (default: 30). 0 = no timeout.
    #[serde(default = "default_prom_query_timeout_secs")]
    pub prom_query_timeout_secs: u64,

    /// How many SQL, PromQL and Flight SQL queries may execute at once
    /// (default `0`: one less than the database's parallelism budget, at
    /// least one). A query waits for a slot within its own timeout, then is
    /// answered `503`. Writes and health checks never wait.
    #[serde(default)]
    pub max_concurrent_queries: usize,

    /// Maximum number of rows returned by a single SQL query (default: 100 000).
    #[serde(default = "default_sql_max_rows")]
    pub sql_max_rows: usize,

    /// Maximum number of points accepted in a single write batch (default: 50 000).
    #[serde(default = "default_max_write_batch_size")]
    pub max_write_batch_size: usize,

    /// Write operation timeout in seconds (default: 30). 0 = no timeout.
    ///
    /// All write paths (`insert_batch`) are wrapped with this timeout
    /// so that a stuck downstream operation cannot exhaust the thread pool.
    #[serde(default = "default_write_timeout_secs")]
    pub write_timeout_secs: u64,

    /// Maximum evaluation points for a PromQL range query (default: 11 000, the
    /// Prometheus server default). Set a lower value for memory-constrained
    /// deployments.
    #[serde(default = "default_max_range_query_points")]
    pub max_range_query_points: u64,

    /// Maximum number of label-sets returned by `/api/v1/prom/series` (default: 10 000).
    #[serde(default = "default_prom_series_limit")]
    pub prom_series_limit: usize,

    /// Byte budget for a PromQL range query's accumulated result
    /// (default: 256 MiB, 0 = unlimited).
    ///
    /// `max_range_query_points` and `prom_series_limit` bound the two
    /// dimensions separately, and their product is not a bound anybody would
    /// choose: 11 000 points × 10 000 series × 16 bytes is ~1.8 GB. The
    /// evaluator has always checked this budget — it was simply never set by
    /// any caller, so it read `0` and meant "unlimited".
    #[serde(default = "default_prom_max_result_bytes")]
    pub prom_max_result_bytes: usize,

    /// Graceful shutdown drain timeout in seconds (default: 30).
    ///
    /// All servers (HTTP, gRPC, Flight SQL) use this timeout to drain
    /// in-flight requests before forcefully terminating. Must be less
    /// than the Kubernetes `terminationGracePeriodSeconds` (default 30s)
    /// to avoid SIGKILL while writes are still in progress.
    #[serde(default = "default_shutdown_timeout_secs")]
    pub shutdown_timeout_secs: u64,

    /// Global rate limit: maximum requests per second (default: 0 = unlimited).
    /// When set, an HTTP 429 is returned once the burst is exhausted.
    #[serde(default)]
    pub rate_limit_rps: u64,

    /// Burst size for rate limiting (default: equals `rate_limit_rps`).
    /// Allows short bursts beyond the steady-state rate.
    #[serde(default)]
    pub rate_limit_burst: u32,

    /// Per-user rate limit — maximum requests per second per
    /// authenticated principal (default: 0 = disabled).
    ///
    /// When set, each authenticated user gets an independent token
    /// bucket so that heavy users cannot crowd out others.
    #[serde(default)]
    pub per_user_rate_limit_rps: u64,

    /// Per-user rate limit burst size (default: equals `per_user_rate_limit_rps`).
    #[serde(default)]
    pub per_user_rate_limit_burst: u32,
}

/// The `[tracing]` section: distributed trace export.
///
/// Log *format* and *level* are not here — they are `[server] log_format` and
/// `[server] log_level`, so one setting has one home. This section only says
/// where traces go.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TracingSettings {
    /// Service name attached to every exported span.
    #[serde(default = "default_service_name")]
    pub service_name: String,

    /// OTLP export target. A `[tracing]` section naming none is refused at
    /// startup rather than accepted and ignored.
    #[serde(default)]
    pub otlp: Option<crate::otel::OtlpConfig>,
}

fn default_service_name() -> String {
    "chronix".to_string()
}

/// Database-specific configuration — mirrors `ChronixConfig` fields.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DatabaseConfig {
    /// Data directory.
    pub data_dir: PathBuf,

    /// WAL fsync policy: "per_write", "per_batch", or "`periodic_<ms>`".
    #[serde(default = "default_wal_fsync")]
    pub wal_fsync_policy: String,

    /// WAL max file size in bytes.
    #[serde(default = "default_wal_max_size")]
    pub wal_max_file_size: usize,

    /// Memtable flush threshold in bytes.
    #[serde(default = "default_memtable_flush")]
    pub memtable_flush_threshold: usize,

    /// Max total memtable memory in bytes.
    #[serde(default = "default_max_memtable_memory")]
    pub max_memtable_memory: usize,

    /// Shard duration in seconds.
    #[serde(default = "default_shard_duration_secs")]
    pub shard_duration_secs: u64,

    /// Retention period in seconds (0 = 30 days default).
    #[serde(default)]
    pub retention_secs: u64,

    // ── Engine settings the server could not reach ──────────────────
    //
    // Each of these governs how a *server* deployment behaves, and each was
    // settable only through the embedded builder — so an operator reading
    // "live ingestion is held to ±`ooo_shard_tolerance` shards" or "every
    // `maintenance_interval` (30 s)" in the server documentation was being
    // told the name of a knob they had no way to turn.
    //
    // They are `Option`, and unset means *leave the engine's default alone*.
    // Repeating the numbers here would give every one of them two
    // definitions that can disagree, which is the mistake
    // `ChronixConfigBuilder` was itself restructured to avoid.
    /// How often the maintenance thread compacts, materialises rollups,
    /// collects garbage and enforces retention. Unset uses the engine
    /// default; `0` disables the periodic passes.
    ///
    /// This is polling cadence only. It does not flush a low-rate memtable;
    /// `max_unflushed_age_secs` does.
    #[serde(default)]
    pub maintenance_interval_secs: Option<u64>,

    /// Maximum age of unflushed data before the flush thread drains the
    /// memtable. Unset uses the engine default (`None` — no age trigger, so a
    /// low-rate memtable waits for its size threshold); `0` disables it.
    ///
    /// Independent of `maintenance_interval_secs`. Under write backpressure the
    /// flush yields until ten times this age, so the real worst-case residence
    /// is `10 ×` the configured value.
    #[serde(default)]
    pub max_unflushed_age_secs: Option<u64>,

    /// Past shards that still accept live, out-of-order writes. Anything
    /// older needs `?backfill=true`.
    #[serde(default)]
    pub ooo_shard_tolerance: Option<u32>,

    /// How far ahead of the wall clock a timestamp may be, on every write
    /// path including backfill.
    #[serde(default)]
    pub future_write_tolerance_secs: Option<u64>,

    /// CDC events buffered for a slow subscriber. The ring is allocated on
    /// the first subscription, so a deployment that never reads the change
    /// stream pays nothing for it.
    #[serde(default)]
    pub cdc_capacity: Option<usize>,

    /// Unflushed WAL files tolerated before writes are held back.
    #[serde(default)]
    pub wal_max_unflushed: Option<usize>,

    /// Grace period before a dropped measurement is hard-deleted. Unset
    /// means a drop is immediate and irreversible; with it set, the
    /// measurement is recoverable until the deadline passes.
    #[serde(default)]
    pub soft_delete_ttl_secs: Option<u64>,

    /// Measurements the last-value cache covers. Empty means all of them,
    /// which is also what omitting the key means.
    #[serde(default)]
    pub lvc_measurements: Vec<String>,

    /// Per-column encryption in the segment format.
    ///
    /// ```toml
    /// [database.field_encryption]
    /// columns = { patient_id = "phi-2026" }
    /// keys    = { phi-2026 = "CHRONIX_FIELD_KEY_PHI" }
    /// ```
    ///
    /// The `keys` values are **environment variable names**, never key
    /// material: a key in the configuration file sits beside the data it
    /// protects, which is the one place it is worth nothing. Every declared
    /// key must resolve at startup.
    #[serde(default)]
    pub field_encryption: chronix_core::FieldEncryption,

    /// Take a checkpoint on a schedule, and keep the last few.
    ///
    /// ```toml
    /// [database.checkpoints]
    /// interval_secs = 21600
    /// directory     = "/mnt/backup/chronix"
    /// keep          = 4
    /// ```
    ///
    /// Off by default. The server has an admin endpoint for taking one on
    /// demand; this is for the deployment that has no scheduler to call it.
    #[serde(default)]
    pub checkpoints: chronix_core::Checkpoints,

    /// Zstd compression level (1–22). Only used when `compression = "zstd"`.
    #[serde(default = "default_zstd_level")]
    pub zstd_level: i32,

    /// Train a Zstd dictionary per segment. Only used when
    /// `compression = "zstd"`.
    #[serde(default)]
    pub zstd_dict_training: bool,

    /// Compression codec: "lz4", "zstd", or "none".
    #[serde(default = "default_compression")]
    pub compression: String,

    /// Float encoding: "chimp", "gorilla", or "plain".
    #[serde(default = "default_float_encoding")]
    pub float_encoding: String,

    /// Segment cache size in bytes.
    #[serde(default = "default_segment_cache_size")]
    pub segment_cache_size: usize,

    /// Enable last-value cache.
    #[serde(default)]
    pub enable_last_value_cache: bool,

    /// Compaction concurrency.
    #[serde(default = "default_compaction_concurrency")]
    pub compaction_concurrency: usize,

    /// Threads one query or forecast may use: `"serial"`, `"auto"` (one per
    /// core, the default) or a count.
    #[serde(default)]
    pub parallelism: chronix_core::Parallelism,

    /// Max series cardinality.
    #[serde(default = "default_max_cardinality")]
    pub max_series_cardinality: usize,

    /// Deadline for one native read, in seconds (`0` disables it).
    ///
    /// Bounds the engine's own scan — `/api/v1/chronix/query`, `export`,
    /// every `execute_iter` consumer — and is checked before each time
    /// bucket's segment I/O, so it stops the reading rather than describing
    /// it afterwards. Distinct from `server.sql_query_timeout_secs`, which
    /// bounds DataFusion, and from `server.prom_query_timeout_secs`, which
    /// bounds the PromQL evaluator.
    ///
    /// This and the two budgets below were fields of `ChronixConfig` that
    /// `to_chronix_config` never set, so every `chronixd` ran the library
    /// default whatever the operator wrote — while the performance guide
    /// told them to tune `per_query_memory_limit` per box.
    #[serde(default = "default_query_timeout_secs")]
    pub query_timeout_secs: u64,

    /// Memory budget for one query's intermediate state, in bytes
    /// (`0` disables it).
    #[serde(default = "default_per_query_memory_limit")]
    pub per_query_memory_limit: usize,

    /// Ceiling on the bytes one collected query result may hold
    /// (`0` disables it).
    #[serde(default = "default_max_query_result_bytes")]
    pub max_query_result_bytes: usize,
}

/// TLS configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TlsConfig {
    /// Path to PEM-encoded certificate file.
    pub cert: PathBuf,
    /// Path to PEM-encoded private key file.
    pub key: PathBuf,
    /// Optional path to PEM-encoded CA certificate for client verification
    /// (mutual TLS).  When set, the server will require connecting clients
    /// to present a certificate signed by this CA.
    #[serde(default)]
    pub client_ca: Option<PathBuf>,
    /// Seconds between checks for a changed certificate or key. `0` disables
    /// it; the default is 60.
    ///
    /// On by default because every certificate expires: a server that does not
    /// reload serves the old certificate until somebody restarts it. A
    /// certificate that fails to parse — a file caught half-written — leaves the
    /// running configuration in place, counts
    /// `chronix_tls_reloads_total{status="error"}` and retries on the next tick.
    /// The cost when nothing changes is two `stat` calls a minute.
    #[serde(default = "default_tls_reload_interval_secs")]
    pub reload_interval_secs: u64,
}

/// Periodic cold-archiving configuration.
///
/// Absent means nothing archives. Archiving was an embedded API call with no
/// trigger anywhere in the server, so a deployment that wanted it had to write
/// its own scheduler around `Chronix::archive_cold_segments` — and a
/// maintenance operation nobody runs is one that runs for the first time when
/// the disk is already full.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ColdArchiveConfig {
    /// Object-store URL to archive into (`s3://`, `gs://`, `az://`, `file://`).
    pub remote_url: String,

    /// How old the newest point in a `(measurement, shard)` group must be
    /// before it is archived, in seconds.
    #[serde(default = "default_cold_after_secs")]
    pub cold_after_secs: u64,

    /// How often to run a pass, in seconds.
    ///
    /// A pass reads, encodes and uploads whole groups, so this is deliberately
    /// long by default: it is a background reclamation, not a hot path.
    #[serde(default = "default_archive_interval_secs")]
    pub interval_secs: u64,

    /// Maximum archive objects to write in one pass.
    ///
    /// Bounds the stall a pass can cause on a small machine; the next pass
    /// picks up where this one stopped.
    #[serde(default = "default_max_objects_per_run")]
    pub max_objects_per_run: usize,
}

const fn default_cold_after_secs() -> u64 {
    30 * 86_400
}

const fn default_archive_interval_secs() -> u64 {
    3_600
}

const fn default_max_objects_per_run() -> usize {
    8
}

/// Signal-trigger configuration.
///
/// Absent means the trigger endpoints are not served. Triggers were embedded
/// -only for their whole existence: `Pipeline` — which owns the trigger
/// engine, the delivery router and the signal store — was never constructed by
/// this server, so `CREATE TRIGGER` could not be reached from any protocol
/// surface however well it worked.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TriggersConfig {
    /// Where trigger definitions are persisted so they survive a restart.
    ///
    /// Relative paths are resolved against the data directory. `None` keeps
    /// triggers in memory, which means a restart silently stops alerting.
    #[serde(default)]
    pub catalog_path: Option<PathBuf>,

    /// HMAC-SHA256 secret every `DELIVER webhook(…)` channel signs with.
    ///
    /// Without it a `DELIVER webhook(…)` is **refused** rather than accepted
    /// and dropped. Signing is mandatory — an unsigned webhook is a payload
    /// anyone can forge — and the secret is configured here rather than
    /// written in SQL so it stays out of the trigger catalog on disk and out
    /// of `SHOW TRIGGERS`. `${VAR}` or `$VAR` resolves against the
    /// environment at startup, so it need not be in the file either.
    /// A **list**, newest first. Rotating a single secret is an outage:
    /// every in-flight delivery fails the moment either side changes.
    /// Signing with all of them produces the space-delimited
    /// `webhook-signature` the Standard Webhooks spec defines for exactly
    /// this, so the sender and its receivers can be updated in either order.
    /// The ordinary case is one entry.
    #[serde(default)]
    pub webhook_signing_secrets: Vec<String>,

    /// Timeout for one webhook request, in seconds.
    #[serde(default = "default_webhook_timeout_secs")]
    pub webhook_timeout_secs: u64,

    /// Permit a webhook target that resolves inside this deployment's network.
    ///
    /// Off by default. The legitimate case is an alerting endpoint on the
    /// operator's own network — `https://alertmanager.corp.example/` resolving
    /// to 10.x — which is indistinguishable, at the connection, from a URL a
    /// tenant pointed at the cloud metadata service. So it is a switch rather
    /// than a guess.
    #[serde(default)]
    pub webhook_allow_private_targets: bool,

    /// How many fired signals to keep for `GET /api/v1/signals`.
    #[serde(default = "default_signal_store_capacity")]
    pub signal_store_capacity: usize,
}

impl Default for TriggersConfig {
    fn default() -> Self {
        Self {
            catalog_path: None,
            webhook_signing_secrets: Vec::new(),
            webhook_timeout_secs: default_webhook_timeout_secs(),
            webhook_allow_private_targets: false,
            signal_store_capacity: default_signal_store_capacity(),
        }
    }
}

const fn default_webhook_timeout_secs() -> u64 {
    10
}

const fn default_signal_store_capacity() -> usize {
    10_000
}

/// Resolve a `${VAR}` or `$VAR` reference against the environment.
///
/// A value that is not a reference is returned unchanged, so a literal secret
/// still works — this is a way to keep credentials out of a config file, not a
/// requirement to.
///
/// # Errors
///
/// Returns the variable name if it is referenced and not set. Failing to start
/// is the right answer there: the alternative is a server that runs with a
/// credential it silently does not have.
pub fn resolve_env_reference(value: &str) -> std::result::Result<String, String> {
    let var = if let Some(inner) = value.strip_prefix("${").and_then(|v| v.strip_suffix('}')) {
        inner
    } else if let Some(inner) = value.strip_prefix('$') {
        // `$argon2…` is a PHC hash, not a variable.
        if inner.starts_with("argon2") {
            return Ok(value.to_string());
        }
        inner
    } else {
        return Ok(value.to_string());
    };
    std::env::var(var).map_err(|_| var.to_string())
}

/// Serde default for boolean fields that default to `true`.
const fn default_true() -> bool {
    true
}

/// Every tool the MCP server has, in the order `tools/list` returns them.
pub const MCP_TOOLS: [&str; 8] = [
    "list_metrics",
    "label_values",
    "query_promql",
    "query_sql",
    "explain",
    "cardinality",
    "forecast",
    "detect_anomalies",
];

/// The `[console]` section: the page at `/console`.
///
/// The page holds no data and every request it makes is authenticated and
/// authorised like any other client's, so turning it off removes a page, not
/// an access path.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConsoleConfig {
    /// Serve `/console` (default: `true`; needs the `console` feature, which
    /// is on in a default build).
    #[serde(default = "default_true")]
    pub enabled: bool,
}

impl Default for ConsoleConfig {
    fn default() -> Self {
        Self { enabled: true }
    }
}

/// The `[mcp]` section: the MCP server at `/mcp`.
///
/// Every tool reads; none writes. They go through the same authentication,
/// namespace and Cedar checks as `/api/v1/query` (`Read`), so a key that may
/// read a namespace may ask an agent's questions of it.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct McpConfig {
    /// Serve `/mcp` (default: `true`; needs the `mcp` feature, which is on
    /// in a default build).
    #[serde(default = "default_true")]
    pub enabled: bool,

    /// The tools offered, by name (default: all of them). A tool left out is
    /// neither listed nor callable. Names are checked at startup.
    #[serde(default = "default_mcp_tools")]
    pub tools: Vec<String>,

    /// The largest result a tool returns, in bytes of JSON (default: 256 KiB).
    /// A larger one is cut, and says so.
    #[serde(default = "default_mcp_max_result_bytes")]
    pub max_result_bytes: usize,

    /// The `Host` headers `/mcp` accepts.
    ///
    /// Unset: loopback names only when the server has no authentication — a
    /// page in a browser cannot rebind a public name onto a local server
    /// that answers without a key — and any host when it has. Set it to the
    /// names a proxy serves the server under.
    #[serde(default)]
    pub allowed_hosts: Option<Vec<String>>,
}

impl Default for McpConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            tools: default_mcp_tools(),
            max_result_bytes: default_mcp_max_result_bytes(),
            allowed_hosts: None,
        }
    }
}

fn default_mcp_tools() -> Vec<String> {
    MCP_TOOLS.iter().map(|t| (*t).to_owned()).collect()
}

fn default_mcp_max_result_bytes() -> usize {
    256 * 1024
}

/// Audit log configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuditConfig {
    /// Path to the append-only JSON-lines audit file.
    pub path: PathBuf,

    /// Environment variable holding the HMAC key that seals the chain.
    ///
    /// Without a key the chain is plain SHA-256, which anyone who can write
    /// the file can recompute — so it detects corruption, not tampering.
    /// The key is read from the environment rather than the file so that
    /// reading the config does not hand over the ability to forge history.
    #[serde(default)]
    pub hmac_key_env: Option<String>,

    /// `fsync` after every event.
    ///
    /// On by default: the events worth having are the ones written just
    /// before the machine went down.
    #[serde(default = "default_true")]
    pub sync_each: bool,
}

impl Default for AuditConfig {
    fn default() -> Self {
        Self {
            path: PathBuf::from("audit.jsonl"),
            hmac_key_env: None,
            sync_each: true,
        }
    }
}

/// Authentication configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuthConfig {
    /// API key authentication — if present, API-key auth is enabled.
    #[serde(default)]
    pub api_keys: Vec<ApiKeyEntry>,

    /// JWT/OIDC authentication configuration.
    #[serde(default)]
    pub jwt: Option<JwtAuthConfig>,

    /// Paths exempt from authentication (e.g., "/health", "/ready", "/metrics").
    #[serde(default = "default_exempt_paths")]
    pub exempt_paths: Vec<String>,
}

/// A pre-configured API key entry.
///
/// **Security:** `Debug` output redacts the raw key to prevent credential
/// leakage in log output or config dumps.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApiKeyEntry {
    /// Human-readable name for this key.
    pub name: String,
    /// The raw API key value (will be hashed on load).
    pub key: String,
    /// Namespaces this key may act in.
    ///
    /// Empty means unrestricted, which a multi-tenant server rejects at
    /// startup: an unconfined key erases the tenant boundary, and it fails
    /// open, so nothing in normal operation would surface the mistake.
    #[serde(default)]
    pub namespaces: Vec<String>,
    /// Whether this key may perform administrative operations (restore,
    /// namespace management, key management).
    ///
    /// The capability, not the policy: with Cedar configured a request needs
    /// **both** this and a policy permitting the specific capability the
    /// route asks for, so adding policies can only narrow what a key can do.
    #[serde(default)]
    pub admin: bool,
    /// Cedar roles this key carries.
    ///
    /// Every policy in the security guide is written
    /// `principal in Chronix::Role::"…"`, and a key had no way to be in one:
    /// roles came from a JWT claim or from nowhere, so on the credential
    /// `chronixd` is usually deployed with, those policies matched nothing.
    #[serde(default)]
    pub roles: Vec<String>,
}

impl std::fmt::Debug for ApiKeyEntry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ApiKeyEntry")
            .field("name", &self.name)
            .field("key", &"[REDACTED]")
            .finish()
    }
}

/// JWT authentication configuration.
///
/// **Security:** `Debug` output redacts the secret to prevent credential
/// leakage in log output or config dumps.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JwtAuthConfig {
    /// Secret or PEM public key for validation.
    ///
    /// Only the HMAC family (`HS*`) uses this. Leave it empty for the
    /// asymmetric families and set `public_key_pem_file` instead.
    #[serde(default)]
    pub secret: String,
    /// Path to a PEM file holding the public key, for the asymmetric
    /// families (`RS*`, `PS*`, `ES*`, `EdDSA`).
    ///
    /// A path rather than inline PEM, so the key can be mounted as a file
    /// and rotated without rewriting the config.
    #[serde(default)]
    pub public_key_pem_file: Option<PathBuf>,
    /// OIDC JWKS endpoint, for providers that publish and rotate their own
    /// keys.
    ///
    /// Takes the place of `public_key_pem_file` when set.
    #[serde(default)]
    pub jwks_url: Option<String>,
    /// Algorithm: "HS256", "RS256", etc.
    #[serde(default = "default_jwt_algorithm")]
    pub algorithm: String,
    /// Expected issuer (optional).
    #[serde(default)]
    pub issuer: Option<String>,
    /// Expected audience (optional).
    #[serde(default)]
    pub audience: Option<String>,
    /// Claim name or dot-separated path for role extraction.
    ///
    /// Defaults to `"roles"`. Use dot notation for nested claims,
    /// e.g. `"realm_access.roles"` (Keycloak) or
    /// `"https://example.com/roles"` (Auth0 custom namespace).
    #[serde(default)]
    pub role_claim: Option<String>,
}

impl std::fmt::Debug for JwtAuthConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JwtAuthConfig")
            .field("secret", &"[REDACTED]")
            .field("algorithm", &self.algorithm)
            .field("issuer", &self.issuer)
            .field("audience", &self.audience)
            .field("role_claim", &self.role_claim)
            .finish()
    }
}

fn default_exempt_paths() -> Vec<String> {
    vec![
        "/health".to_string(),
        "/healthz".to_string(),
        "/ready".to_string(),
        "/readyz".to_string(),
        // `/metrics` deliberately omitted — operational metrics
        // require authentication by default. Set `metrics_require_auth = false`
        // or add "/metrics" to `auth.exempt_paths` to allow unauthenticated
        // Prometheus scraping.
    ]
}

fn default_jwt_algorithm() -> String {
    "HS256".to_string()
}

/// Cluster operating mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ClusterMode {
    /// MetaNode — runs Raft consensus for cluster metadata.
    Meta,
    /// DataNode — hosts region data, registers with MetaNodes.
    Data,
}

/// Cluster configuration — present only when running in cluster mode.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClusterConfig {
    /// Operating mode of this node.
    pub mode: ClusterMode,

    /// Unique numeric identifier for this node within the cluster.
    pub node_id: u64,

    /// Bind address for the Raft/admin gRPC service (meta mode only).
    #[serde(default)]
    pub raft_bind_addr: String,

    /// MetaNode peer addresses for cluster bootstrap (meta mode).
    /// Format: `["host1:port", "host2:port"]`
    #[serde(default)]
    pub cluster_peers: Vec<String>,

    /// MetaNode addresses for DataNode registration and heartbeat (data mode).
    /// Format: `["host1:port", "host2:port"]`
    #[serde(default)]
    pub meta_addrs: Vec<String>,

    /// Optional mTLS configuration for inter-node communication.
    /// When present, all inter-node gRPC traffic uses mTLS.
    #[serde(default)]
    pub tls: Option<ClusterTlsConfig>,
}

/// mTLS configuration for inter-node cluster communication.
///
/// All fields must point to PEM-encoded files. The CA certificate is used
/// to verify peer certificates, and the client cert/key pair is presented
/// during TLS handshake for mutual authentication.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClusterTlsConfig {
    /// Path to the PEM-encoded CA certificate used to verify peer certs.
    pub ca_cert: PathBuf,
    /// Path to this node's PEM-encoded certificate.
    pub cert: PathBuf,
    /// Path to this node's PEM-encoded private key.
    pub key: PathBuf,
}

impl ServerSettings {
    /// The gRPC address this server binds: the configured one, or the port
    /// gRPC owns on whatever host `http_addr` names.
    #[must_use]
    pub fn grpc_addr(&self) -> SocketAddr {
        self.grpc_addr
            .unwrap_or_else(|| SocketAddr::new(self.http_addr.ip(), default_grpc_addr().port()))
    }

    /// The Flight SQL address this server binds — see
    /// [`grpc_addr`](Self::grpc_addr).
    #[must_use]
    pub fn flight_addr(&self) -> SocketAddr {
        self.flight_addr
            .unwrap_or_else(|| SocketAddr::new(self.http_addr.ip(), default_flight_addr().port()))
    }
}

impl Default for ServerSettings {
    fn default() -> Self {
        Self {
            http_addr: default_http_addr(),
            grpc_addr: None,
            flight_addr: None,
            multi_tenancy: false,
            connector_start_retries: 0,
            connector_start_retry_backoff_ms: default_connector_backoff_ms(),
            public_url: None,
            metrics_path: default_metrics_path(),
            metrics_require_auth: default_metrics_require_auth(),
            max_body_size: default_max_body_size(),
            log_format: LogFormat::default(),
            log_level: default_log_level(),
            grpc_keepalive_secs: default_grpc_keepalive_secs(),
            grpc_keepalive_timeout_secs: default_grpc_keepalive_timeout_secs(),
            grpc_reflection: false,
            stream_batch_size: default_stream_batch_size(),
            stream_batch_interval_ms: default_stream_batch_interval_ms(),
            dedup_window_secs: default_dedup_window_secs(),
            max_dedup_entries: default_max_dedup_entries(),
            authz_policy_dir: None,
            cors_allowed_origins: Vec::new(),
            allow_unsafe_cors: false,
            sql_query_timeout_secs: default_sql_query_timeout_secs(),
            prom_query_timeout_secs: default_prom_query_timeout_secs(),
            max_concurrent_queries: 0,
            sql_max_rows: default_sql_max_rows(),
            max_write_batch_size: default_max_write_batch_size(),
            max_range_query_points: default_max_range_query_points(),
            prom_series_limit: default_prom_series_limit(),
            prom_max_result_bytes: default_prom_max_result_bytes(),
            rate_limit_rps: 0,
            rate_limit_burst: 0,
            per_user_rate_limit_rps: 0,
            per_user_rate_limit_burst: 0,
            write_timeout_secs: default_write_timeout_secs(),
            shutdown_timeout_secs: default_shutdown_timeout_secs(),
            backup_root: None,
        }
    }
}

impl Default for DatabaseConfig {
    fn default() -> Self {
        Self {
            data_dir: PathBuf::from("./chronix-data"),
            wal_fsync_policy: default_wal_fsync(),
            zstd_level: default_zstd_level(),
            zstd_dict_training: false,
            wal_max_file_size: default_wal_max_size(),
            memtable_flush_threshold: default_memtable_flush(),
            max_memtable_memory: default_max_memtable_memory(),
            shard_duration_secs: default_shard_duration_secs(),
            retention_secs: 0,
            // `None` is "leave the engine's default", so the default lives
            // in exactly one place.
            maintenance_interval_secs: None,
            max_unflushed_age_secs: None,
            ooo_shard_tolerance: None,
            future_write_tolerance_secs: None,
            cdc_capacity: None,
            wal_max_unflushed: None,
            soft_delete_ttl_secs: None,
            field_encryption: chronix_core::FieldEncryption::default(),
            checkpoints: chronix_core::Checkpoints::default(),
            lvc_measurements: Vec::new(),
            compression: default_compression(),
            float_encoding: default_float_encoding(),
            segment_cache_size: default_segment_cache_size(),
            enable_last_value_cache: false,
            compaction_concurrency: default_compaction_concurrency(),
            parallelism: chronix_core::Parallelism::Auto,
            max_series_cardinality: default_max_cardinality(),
            query_timeout_secs: default_query_timeout_secs(),
            per_query_memory_limit: default_per_query_memory_limit(),
            max_query_result_bytes: default_max_query_result_bytes(),
        }
    }
}

impl ServerConfig {
    /// Reject duplicate fixed addresses. Port zero asks the OS to assign a port.
    ///
    /// # Errors
    ///
    /// Returns [`ServerConfigError::Invalid`] describing the conflicting ports.
    pub fn validate_ports(&self) -> Result<(), ServerConfigError> {
        let http = self.server.http_addr;
        let grpc = self.server.grpc_addr();
        let flight = self.server.flight_addr();
        if http.port() != 0 && http == grpc {
            return Err(ServerConfigError::Invalid(format!(
                "HTTP and gRPC addresses must be distinct, both set to {http}",
            )));
        }
        if http.port() != 0 && http == flight {
            return Err(ServerConfigError::Invalid(format!(
                "HTTP and Flight SQL addresses must be distinct, both set to {http}",
            )));
        }
        if grpc.port() != 0 && grpc == flight {
            return Err(ServerConfigError::Invalid(format!(
                "gRPC and Flight SQL addresses must be distinct, both set to {grpc}",
            )));
        }
        Ok(())
    }

    /// Validate CORS configuration.
    ///
    /// Rejects wildcard CORS (`["*"]`) unless `allow_unsafe_cors` is
    /// explicitly set to `true`, preventing accidental misconfiguration.
    pub fn validate_cors(&self) -> Result<(), ServerConfigError> {
        if self.server.cors_allowed_origins.len() == 1
            && self.server.cors_allowed_origins[0] == "*"
            && !self.server.allow_unsafe_cors
        {
            return Err(ServerConfigError::Invalid(
                "CORS wildcard origin ('*') requires `allow_unsafe_cors = true` in config"
                    .to_string(),
            ));
        }
        Ok(())
    }

    /// Validate the authentication configuration.
    ///
    /// An `[auth]` section with no key and no JWT configuration builds a
    /// middleware with no provider, which then rejects **every** request.
    /// The section looks configured and the server starts, so the first
    /// sign of trouble is a deployment where nothing works and the logs say
    /// only "authentication required".
    ///
    /// # Errors
    ///
    /// Returns an error when authentication is configured with no way to
    /// authenticate anyone.
    pub fn validate_auth(&self) -> Result<(), ServerConfigError> {
        let Some(auth) = &self.auth else {
            return Ok(());
        };
        if auth.api_keys.is_empty() && auth.jwt.is_none() {
            return Err(ServerConfigError::Invalid(
                "the [auth] section configures no way to authenticate: add at \
                 least one [[auth.api_keys]] entry or an [auth.jwt] section. \
                 As written, every request would be rejected. To run without \
                 authentication, remove the [auth] section entirely."
                    .to_string(),
            ));
        }
        Ok(())
    }

    /// Validate the authorization configuration.
    ///
    /// Policies are about principals, and a deployment with no `[auth]`
    /// section has none: every request would reach the gate anonymous, the
    /// gate would have nobody to decide about, and it would pass. So a
    /// policy directory without authentication is a set of rules that cannot
    /// apply — the failure mode this whole subsystem keeps producing, and
    /// the one moment the server can still say so.
    ///
    /// # Errors
    ///
    /// Returns an error when `authz_policy_dir` is set and `[auth]` is not.
    pub fn validate_authz(&self) -> Result<(), ServerConfigError> {
        if self.server.authz_policy_dir.is_some() && self.auth.is_none() {
            return Err(ServerConfigError::Invalid(
                "server.authz_policy_dir is set but there is no [auth] section. \
                 Cedar policies name principals, and without authentication \
                 every request is anonymous, so no policy could ever apply. \
                 Add an [auth] section, or remove authz_policy_dir."
                    .to_string(),
            ));
        }
        Ok(())
    }

    /// Validate the tenant isolation configuration.
    ///
    /// A multi-tenant server rejects an API key that names no namespaces.
    /// Namespace confinement fails **open** — an unconfined key works
    /// perfectly for its own tenant and also reads every other one — so
    /// nothing short of an audit would surface the mistake in operation.
    /// Starting is the only moment the server can still refuse.
    ///
    /// # Errors
    ///
    /// Returns an error naming every unconfined key.
    pub fn validate_tenancy(&self) -> Result<(), ServerConfigError> {
        if !self.server.multi_tenancy {
            return Ok(());
        }
        let Some(auth) = &self.auth else {
            return Ok(());
        };
        let unconfined: Vec<&str> = auth
            .api_keys
            .iter()
            .filter(|k| k.namespaces.is_empty())
            .map(|k| k.name.as_str())
            .collect();
        if !unconfined.is_empty() {
            return Err(ServerConfigError::Invalid(format!(
                "multi-tenancy is on but these API keys name no namespaces, so each \
                 one can read and delete every tenant's data: {}. Add \
                 `namespaces = [\"...\"]` to each key.",
                unconfined.join(", ")
            )));
        }
        Ok(())
    }

    /// The tracing configuration `otel::init_tracing` takes.
    ///
    /// Composed rather than deserialised whole: the log format and level are
    /// `[server]` settings, and having a second home for them under
    /// `[tracing]` is how one setting comes to mean two things.
    #[must_use]
    pub fn tracing_config(&self) -> crate::otel::TracingConfig {
        crate::otel::TracingConfig {
            service_name: self
                .tracing
                .as_ref()
                .map_or_else(default_service_name, |t| t.service_name.clone()),
            log_format: self.server.log_format,
            log_filter: self.server.log_level.clone(),
            otlp: self.tracing.as_ref().and_then(|t| t.otlp.clone()),
        }
    }

    /// `[mcp] tools` names only tools that exist, and the result bound is
    /// usable.
    ///
    /// # Errors
    ///
    /// An unknown tool name, or a `max_result_bytes` under 1 KiB.
    pub fn validate_mcp(&self) -> Result<(), ServerConfigError> {
        for tool in &self.mcp.tools {
            if !MCP_TOOLS.contains(&tool.as_str()) {
                return Err(ServerConfigError::Invalid(format!(
                    "[mcp] tools names \"{tool}\", which is not a tool; the tools are {}",
                    MCP_TOOLS.join(", ")
                )));
            }
        }
        if self.mcp.max_result_bytes < 1024 {
            return Err(ServerConfigError::Invalid(format!(
                "[mcp] max_result_bytes is {}; it must be at least 1024",
                self.mcp.max_result_bytes
            )));
        }
        Ok(())
    }

    /// Refuse a `[tracing]` section this build cannot honour.
    ///
    /// Without the `otlp` feature the exporter is not compiled in and
    /// `init_tracing` falls through to logging only, so a configured
    /// collector would receive nothing in silence.
    ///
    /// # Errors
    ///
    /// Returns an error when `[tracing]` names no `[tracing.otlp]` target, or
    /// when it names one and this binary was built without the `otlp`
    /// feature.
    pub fn validate_tracing(&self) -> Result<(), ServerConfigError> {
        let Some(tracing) = &self.tracing else {
            return Ok(());
        };
        if tracing.otlp.is_none() {
            return Err(ServerConfigError::Invalid(
                "the [tracing] section names no export target: add a \
                 [tracing.otlp] section with an `endpoint`, or remove \
                 [tracing]. Log format and level are [server] settings."
                    .into(),
            ));
        }
        #[cfg(not(feature = "otlp"))]
        return Err(ServerConfigError::Invalid(
            "[tracing.otlp] is configured but this chronixd was built without \
             the `otlp` feature, so nothing would be exported. Rebuild with \
             `--features otlp`, or remove the section."
                .into(),
        ));
        #[cfg(feature = "otlp")]
        Ok(())
    }

    /// Load configuration from a TOML file.
    ///
    /// # Errors
    ///
    /// Returns an error if the file cannot be read or parsed.
    pub fn from_toml(path: &std::path::Path) -> Result<Self, ServerConfigError> {
        let content = std::fs::read_to_string(path)
            .map_err(|e| ServerConfigError::Io(path.display().to_string(), e))?;
        toml::from_str(&content)
            .map_err(|e| ServerConfigError::Parse(path.display().to_string(), e.to_string()))
    }

    /// Apply `CHRONIX_*` environment overrides in place.
    ///
    /// Precedence is file, then environment, then CLI flags: a container image
    /// carries a config file, a deployment overrides the settings that differ
    /// per environment, and a flag still wins when debugging by hand.
    /// `documented_env_vars` checks the documented variables against this code.
    ///
    /// # Errors
    ///
    /// Returns [`ServerConfigError::Invalid`] if a variable cannot be parsed:
    /// failing to start is better than running with a value the operator did not
    /// ask for.
    pub fn apply_env_overrides(&mut self) -> Result<(), ServerConfigError> {
        self.apply_overrides_from(|name| std::env::var(name).ok())
    }

    /// The body of [`apply_env_overrides`](Self::apply_env_overrides), against
    /// an arbitrary lookup.
    ///
    /// Taking the lookup as a parameter is what makes this testable: the
    /// process environment is global and the test harness is threaded, so
    /// tests that set variables have to take turns and can still be defeated
    /// by anything else in the binary that reads one.
    ///
    /// # Errors
    ///
    /// Returns [`ServerConfigError::Invalid`] if a value cannot be parsed, or
    /// if `CHRONIX_JWT_SECRET` is set with no `[auth.jwt]` section to apply it
    /// to.
    pub fn apply_overrides_from(
        &mut self,
        get: impl Fn(&str) -> Option<String>,
    ) -> Result<(), ServerConfigError> {
        if let Some(dir) = get("CHRONIX_DATA_DIR") {
            self.database.data_dir = PathBuf::from(dir);
        }
        if let Some(level) = get("CHRONIX_LOG_LEVEL") {
            self.server.log_level = level;
        }
        if let Some(addr) = get("CHRONIX_HTTP_ADDR") {
            self.server.http_addr = addr.parse().map_err(|e| {
                ServerConfigError::Invalid(format!(
                    "CHRONIX_HTTP_ADDR {addr:?} is not an address: {e}"
                ))
            })?;
        }
        if let Some(secret) = get("CHRONIX_JWT_SECRET") {
            // Overrides a JWT configuration that exists; it does not conjure
            // one. An environment variable that silently *enables*
            // authentication with everything else defaulted is a worse
            // outcome than refusing to start, and an operator who set this
            // variable plainly expects JWT auth to be on — so the absence is
            // an error rather than a no-op.
            let jwt = self
                .auth
                .as_mut()
                .and_then(|a| a.jwt.as_mut())
                .ok_or_else(|| {
                    ServerConfigError::Invalid(
                        "CHRONIX_JWT_SECRET is set but there is no [auth.jwt] section to \
                         override: add one, or unset the variable"
                            .into(),
                    )
                })?;
            jwt.secret = secret;
        }
        // Comma-separated, newest first, so a rotation can be driven entirely
        // from the environment without touching the file.
        if let Some(secrets) = get("CHRONIX_WEBHOOK_SIGNING_SECRET") {
            self.triggers
                .get_or_insert_with(TriggersConfig::default)
                .webhook_signing_secrets = secrets
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .collect();
        }
        Ok(())
    }

    /// Convert to a [`chronix_core::ChronixConfig`] for opening the database.
    ///
    /// # Errors
    ///
    /// Returns an error if the database configuration is invalid.
    pub fn to_chronix_config(&self) -> Result<chronix_core::ChronixConfig, ServerConfigError> {
        use chronix_core::{ChronixConfig, CompressionCodec, FloatEncoding, FsyncPolicy};
        use std::time::Duration;

        let fsync_policy = match self.database.wal_fsync_policy.as_str() {
            "per_write" => FsyncPolicy::PerWrite,
            "per_batch" => FsyncPolicy::PerBatch,
            s if s.starts_with("periodic_") => {
                let ms: u64 = s
                    .strip_prefix("periodic_")
                    .expect("starts_with guard ensures prefix exists")
                    .parse()
                    .map_err(|_| {
                        ServerConfigError::Invalid(format!("invalid periodic fsync interval: {s}"))
                    })?;
                FsyncPolicy::Periodic(Duration::from_millis(ms))
            }
            other => {
                return Err(ServerConfigError::Invalid(format!(
                    "unknown wal_fsync_policy: {other}"
                )));
            }
        };

        let compression = match self.database.compression.as_str() {
            "lz4" => CompressionCodec::Lz4,
            "zstd" => CompressionCodec::Zstd,
            "none" => CompressionCodec::None,
            other => {
                return Err(ServerConfigError::Invalid(format!(
                    "unknown compression codec: {other}"
                )));
            }
        };

        let float_encoding = match self.database.float_encoding.as_str() {
            "chimp" => FloatEncoding::Chimp,
            "gorilla" => FloatEncoding::Gorilla,
            "plain" => FloatEncoding::Plain,
            other => {
                return Err(ServerConfigError::Invalid(format!(
                    "unknown float encoding: {other}"
                )));
            }
        };

        let retention = if self.database.retention_secs > 0 {
            Some(Duration::from_secs(self.database.retention_secs))
        } else {
            None
        };

        let mut builder = ChronixConfig::builder()
            .data_dir(&self.database.data_dir)
            .wal_fsync_policy(fsync_policy)
            .wal_max_file_size(self.database.wal_max_file_size)
            .memtable_flush_threshold(self.database.memtable_flush_threshold)
            .max_memtable_memory(self.database.max_memtable_memory)
            .shard_duration(Duration::from_secs(self.database.shard_duration_secs))
            .compression(compression)
            .zstd_level(self.database.zstd_level)
            .zstd_dict_training(self.database.zstd_dict_training)
            .float_encoding(float_encoding)
            .segment_cache_size(self.database.segment_cache_size)
            .enable_last_value_cache(self.database.enable_last_value_cache)
            .compaction_concurrency(self.database.compaction_concurrency)
            .parallelism(self.database.parallelism)
            .max_series_cardinality(self.database.max_series_cardinality)
            .query_timeout(Duration::from_secs(self.database.query_timeout_secs))
            .per_query_memory_limit(self.database.per_query_memory_limit)
            .max_query_result_bytes(self.database.max_query_result_bytes);

        if let Some(retention) = retention {
            builder = builder.retention(Some(retention));
        }
        if let Some(secs) = self.database.maintenance_interval_secs {
            builder = builder.maintenance_interval(Duration::from_secs(secs));
        }
        match self.database.max_unflushed_age_secs {
            // `0` is "off"; unset is "engine default". They differ exactly
            // when the engine default is `Some`, which it may become.
            Some(0) => builder = builder.max_unflushed_age(None),
            Some(secs) => builder = builder.max_unflushed_age(Some(Duration::from_secs(secs))),
            None => {}
        }
        if let Some(tolerance) = self.database.ooo_shard_tolerance {
            builder = builder.ooo_shard_tolerance(tolerance);
        }
        if let Some(secs) = self.database.future_write_tolerance_secs {
            builder = builder.future_write_tolerance(Duration::from_secs(secs));
        }
        if let Some(capacity) = self.database.cdc_capacity {
            builder = builder.cdc_capacity(capacity);
        }
        if let Some(max) = self.database.wal_max_unflushed {
            builder = builder.wal_max_unflushed(max);
        }
        if let Some(secs) = self.database.soft_delete_ttl_secs {
            builder = builder.soft_delete_ttl(Some(Duration::from_secs(secs)));
        }
        if !self.database.lvc_measurements.is_empty() {
            builder =
                builder.lvc_measurements(self.database.lvc_measurements.iter().cloned().collect());
        }
        if !self.database.field_encryption.columns.is_empty()
            || !self.database.field_encryption.keys.is_empty()
        {
            builder = builder.field_encryption(self.database.field_encryption.clone());
        }
        if self.database.checkpoints.interval_secs.is_some() {
            builder = builder.checkpoints(self.database.checkpoints.clone());
        }

        builder
            .build()
            .map_err(|e| ServerConfigError::Invalid(e.to_string()))
    }
}

/// Configuration errors.
#[derive(Debug, thiserror::Error)]
pub enum ServerConfigError {
    /// I/O error reading config file.
    #[error("failed to read config file '{0}': {1}")]
    Io(String, #[source] std::io::Error),
    /// TOML parse error.
    #[error("failed to parse config file '{0}': {1}")]
    Parse(String, String),
    /// Invalid configuration value.
    #[error("invalid configuration: {0}")]
    Invalid(String),
}

// ── Defaults ───────────────────────────────────────────────────────────

fn default_http_addr() -> SocketAddr {
    "0.0.0.0:8086".parse().expect("valid address literal")
}

fn default_grpc_addr() -> SocketAddr {
    "0.0.0.0:8087".parse().expect("valid address literal")
}

fn default_flight_addr() -> SocketAddr {
    "0.0.0.0:8817".parse().expect("valid address literal")
}

fn default_metrics_path() -> String {
    "/metrics".to_string()
}

fn default_metrics_require_auth() -> bool {
    true
}

fn default_max_body_size() -> usize {
    10 * 1024 * 1024 // 10 MB
}

fn default_sql_query_timeout_secs() -> u64 {
    30 // 30 seconds
}

fn default_prom_query_timeout_secs() -> u64 {
    30 // 30 seconds
}

fn default_sql_max_rows() -> usize {
    100_000 // 100k rows
}

/// Poll for a rotated certificate every minute.
///
/// Short enough that a rotation is picked up before a monitoring system
/// would notice, long enough to be two `stat` calls a minute.
pub(crate) fn default_tls_reload_interval_secs() -> u64 {
    60
}

fn default_max_write_batch_size() -> usize {
    50_000 // 50k points per batch
}

fn default_write_timeout_secs() -> u64 {
    30 // 30 seconds — matches SQL query timeout default
}

fn default_shutdown_timeout_secs() -> u64 {
    30 // 30 seconds — should be ≤ Kubernetes terminationGracePeriodSeconds
}

fn default_max_range_query_points() -> u64 {
    11_000 // matches Prometheus default
}

fn default_prom_series_limit() -> usize {
    10_000 // sane default for /series cardinality cap
}

fn default_prom_max_result_bytes() -> usize {
    256 * 1024 * 1024 // matches ChronixConfig::max_query_result_bytes
}

/// How `chronixd` renders its logs.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Default,
    serde::Serialize,
    serde::Deserialize,
    clap::ValueEnum,
)]
#[serde(rename_all = "snake_case")]
pub enum LogFormat {
    /// Human-readable, the default.
    #[default]
    Text,
    /// One JSON object per line, for a log pipeline.
    Json,
    /// One dense line per event — the same fields as `text`, without the
    /// multi-line spans.
    Compact,
}

fn default_log_level() -> String {
    "info".to_string()
}

fn default_grpc_keepalive_secs() -> u64 {
    60 // 60 seconds
}

fn default_grpc_keepalive_timeout_secs() -> u64 {
    20 // 20 seconds
}

fn default_stream_batch_size() -> usize {
    10_000 // 10 000 points
}

fn default_stream_batch_interval_ms() -> u64 {
    100 // 100 ms
}

fn default_dedup_window_secs() -> u64 {
    300 // 5 minutes
}

fn default_max_dedup_entries() -> usize {
    1_000_000
}

/// Default Zstd compression level.
const fn default_zstd_level() -> i32 {
    3
}

/// Default initial backoff between connector start attempts.
const fn default_connector_backoff_ms() -> u64 {
    1000
}

fn default_wal_fsync() -> String {
    "per_batch".to_string()
}

fn default_wal_max_size() -> usize {
    32 * 1024 * 1024 // 32 MB
}

fn default_memtable_flush() -> usize {
    64 * 1024 * 1024 // 64 MB
}

fn default_max_memtable_memory() -> usize {
    256 * 1024 * 1024 // 256 MB
}

fn default_shard_duration_secs() -> u64 {
    3600 // 1 hour
}

fn default_compression() -> String {
    "lz4".to_string()
}

fn default_float_encoding() -> String {
    "chimp".to_string()
}

fn default_segment_cache_size() -> usize {
    512 * 1024 * 1024 // 512 MB
}

fn default_compaction_concurrency() -> usize {
    2
}

fn default_max_cardinality() -> usize {
    1_000_000
}

// The three below mirror `ChronixConfig`'s own defaults, so a `chronixd.toml`
// that says nothing gets exactly what the embedded library gets.
fn default_query_timeout_secs() -> u64 {
    60
}

fn default_per_query_memory_limit() -> usize {
    256 * 1024 * 1024 // 256 MiB
}

fn default_max_query_result_bytes() -> usize {
    256 * 1024 * 1024 // 256 MiB
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `chronixd --bind 127.0.0.1:8086` binds all three listeners to loopback.
    #[test]
    fn an_unset_grpc_address_follows_the_http_host() {
        let mut config = ServerConfig::default();
        config.server.http_addr = "127.0.0.1:8086".parse().unwrap();
        assert_eq!(
            config.server.grpc_addr().to_string(),
            "127.0.0.1:8087",
            "gRPC keeps its own port and takes the host it was asked for"
        );
        assert_eq!(config.server.flight_addr().to_string(), "127.0.0.1:8817");
        config.validate_ports().expect("three distinct ports");
    }

    /// An address that *is* set is used exactly as written — a deployment
    /// wanting HTTP local and gRPC public can still say so.
    #[test]
    fn a_set_grpc_address_is_not_derived() {
        let mut config = ServerConfig::default();
        config.server.http_addr = "127.0.0.1:8086".parse().unwrap();
        config.server.grpc_addr = Some("0.0.0.0:9090".parse().unwrap());
        assert_eq!(config.server.grpc_addr().to_string(), "0.0.0.0:9090");
        assert_eq!(config.server.flight_addr().to_string(), "127.0.0.1:8817");
    }

    #[test]
    fn default_config_is_valid() {
        let config = ServerConfig::default();
        assert_eq!(config.server.http_addr.port(), 8086);
        assert_eq!(config.server.grpc_addr().port(), 8087);
        assert_eq!(config.server.flight_addr().port(), 8817);
        assert!(config.tls.is_none());
        assert_eq!(config.server.max_body_size, 10 * 1024 * 1024);
        assert_eq!(config.server.log_format, LogFormat::Text);
    }

    #[test]
    fn parse_toml_config() {
        let toml_str = r#"
            [server]
            http_addr = "127.0.0.1:9086"
            grpc_addr = "127.0.0.1:9087"
            flight_addr = "127.0.0.1:9817"
            log_format = "json"
            log_level = "debug"
            max_body_size = 5242880

            [database]
            data_dir = "/var/lib/chronix"
            compression = "zstd"
            float_encoding = "gorilla"
            retention_secs = 86400
            enable_last_value_cache = true
        "#;

        let config: ServerConfig = toml::from_str(toml_str).unwrap();
        assert_eq!(config.server.http_addr.port(), 9086);
        assert_eq!(config.server.grpc_addr().port(), 9087);
        assert_eq!(config.server.flight_addr().port(), 9817);
        assert_eq!(config.server.log_format, LogFormat::Json);
        assert_eq!(config.server.log_level, "debug");
        assert_eq!(config.server.max_body_size, 5 * 1024 * 1024);
        assert_eq!(config.database.data_dir, PathBuf::from("/var/lib/chronix"));
        assert_eq!(config.database.compression, "zstd");
        assert_eq!(config.database.retention_secs, 86400);
        assert!(config.database.enable_last_value_cache);
    }

    #[test]
    fn parse_toml_with_tls() {
        let toml_str = r#"
            [tls]
            cert = "/etc/chronix/server.crt"
            key = "/etc/chronix/server.key"

            [database]
            data_dir = "/tmp/db"
        "#;

        let config: ServerConfig = toml::from_str(toml_str).unwrap();
        let tls = config.tls.as_ref().unwrap();
        assert_eq!(tls.cert, PathBuf::from("/etc/chronix/server.crt"));
        assert_eq!(tls.key, PathBuf::from("/etc/chronix/server.key"));
    }

    #[test]
    fn to_chronix_config_happy_path() {
        let toml_str = r#"
            [database]
            data_dir = "/tmp/test-db"
            compression = "lz4"
            float_encoding = "chimp"
            retention_secs = 7200
        "#;

        let config: ServerConfig = toml::from_str(toml_str).unwrap();
        let cc = config.to_chronix_config().unwrap();
        assert_eq!(cc.data_dir.display().to_string(), "/tmp/test-db");
    }

    #[test]
    fn invalid_compression_codec() {
        let toml_str = r#"
            [database]
            data_dir = "/tmp/db"
            compression = "brotli"
        "#;

        let config: ServerConfig = toml::from_str(toml_str).unwrap();
        let err = config.to_chronix_config().unwrap_err();
        assert!(err.to_string().contains("brotli"), "{err}");
    }

    #[test]
    fn invalid_float_encoding() {
        let toml_str = r#"
            [database]
            data_dir = "/tmp/db"
            float_encoding = "elf"
        "#;

        let config: ServerConfig = toml::from_str(toml_str).unwrap();
        let err = config.to_chronix_config().unwrap_err();
        assert!(err.to_string().contains("elf"), "{err}");
    }

    #[test]
    fn invalid_fsync_policy() {
        let toml_str = r#"
            [database]
            data_dir = "/tmp/db"
            wal_fsync_policy = "never"
        "#;

        let config: ServerConfig = toml::from_str(toml_str).unwrap();
        let err = config.to_chronix_config().unwrap_err();
        assert!(err.to_string().contains("never"), "{err}");
    }

    #[test]
    fn periodic_fsync_policy() {
        let toml_str = r#"
            [database]
            data_dir = "/tmp/db"
            wal_fsync_policy = "periodic_500"
        "#;

        let config: ServerConfig = toml::from_str(toml_str).unwrap();
        let cc = config.to_chronix_config().unwrap();
        // Just verify it doesn't error — the policy is valid.
        assert_eq!(cc.data_dir.display().to_string(), "/tmp/db");
    }

    #[test]
    fn validate_ports_default_ok() {
        let config = ServerConfig::default();
        config.validate_ports().unwrap();
    }

    #[test]
    fn validate_ports_http_grpc_conflict() {
        let mut config = ServerConfig::default();
        config.server.grpc_addr = Some(config.server.http_addr); // same as HTTP
        let err = config.validate_ports().unwrap_err();
        assert!(err.to_string().contains("HTTP and gRPC"), "{err}");
    }

    #[test]
    fn validate_ports_http_flight_conflict() {
        let mut config = ServerConfig::default();
        config.server.flight_addr = Some(config.server.http_addr);
        let err = config.validate_ports().unwrap_err();
        assert!(err.to_string().contains("HTTP and Flight SQL"), "{err}");
    }

    #[test]
    fn validate_ports_grpc_flight_conflict() {
        let mut config = ServerConfig::default();
        config.server.flight_addr = Some(config.server.grpc_addr());
        let err = config.validate_ports().unwrap_err();
        assert!(err.to_string().contains("gRPC and Flight SQL"), "{err}");
    }

    /// An `[auth]` section with no provider builds a middleware that
    /// rejects everything, and the server starts happily — so the first
    /// symptom is a deployment where nothing works and the log says only
    /// "authentication required". The site documented exactly this shape.
    #[test]
    fn an_auth_section_that_authenticates_nobody_is_refused() {
        let config = ServerConfig {
            auth: Some(AuthConfig {
                api_keys: Vec::new(),
                jwt: None,
                exempt_paths: vec!["/health".to_string()],
            }),
            ..Default::default()
        };
        let err = config
            .validate_auth()
            .expect_err("an auth section with no provider must not start");
        assert!(
            err.to_string().contains("remove the [auth] section"),
            "the error must say how to fix it: {err}"
        );

        assert!(
            ServerConfig::default().validate_auth().is_ok(),
            "no [auth] section at all is a deliberate open deployment"
        );
    }
}
