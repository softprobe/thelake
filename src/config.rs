use serde::{Deserialize, Serialize};
use std::net::IpAddr;
use std::path::{Path, PathBuf};

/// Softprobe runtime configuration.
///
/// Secrets for object storage are **not** stored in YAML. Resolve them from the
/// environment (`AWS_*` for `s3://`, `GCS_HMAC_*` / `GCP_HMAC_*` for `gs://`).
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default)]
    pub server: ServerConfig,
    #[serde(default)]
    pub object_store: ObjectStoreConfig,
    #[serde(default)]
    pub query: QueryConfig,
    #[serde(default)]
    pub maintenance: MaintenanceConfig,
    /// Shared async job runner + lease settings (maintenance, future session-summary).
    #[serde(default)]
    pub async_jobs: AsyncJobsConfig,
    /// Required DuckLake catalog + data warehouse settings.
    pub ducklake: DuckLakeConfig,
    /// Optional soft coalesce for OTLP ingest (ack-on-enqueue when interval > 0).
    #[serde(default)]
    pub ingest: IngestConfig,
    /// Derived session list summary + dirty queue.
    #[serde(default)]
    pub session_summary: SessionSummaryConfig,
    /// Self-monitoring ops lake (Design 2). Disabled by default.
    #[serde(default)]
    pub self_monitoring: SelfMonitoringConfig,
}

/// Session list summary knobs; dirty + reduce + rebuild + hot-attrs share the same runtime.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionSummaryConfig {
    /// Wake interval for the unleased dirty-row reduce loop.
    #[serde(default = "default_reducer_interval_ms")]
    pub reducer_interval_ms: u64,
    /// Claim recovery window; set above normal p99 reduce batch duration.
    #[serde(default = "default_dirty_claim_ttl_seconds")]
    pub dirty_claim_ttl_seconds: u64,
    /// Wake interval for `session_summary.rebuild` (periodic heal lookback).
    #[serde(default = "default_rebuild_interval_ms")]
    pub rebuild_interval_ms: u64,
    /// Max dirty sessions claimed per reduce pass.
    #[serde(default = "default_max_sessions_per_reduce")]
    pub max_sessions_per_reduce: u64,
    /// Maximum explicit/periodic summary rebuild window (seconds).
    #[serde(default = "default_max_reduce_span_seconds")]
    pub max_reduce_span_seconds: u64,
}

impl Default for SessionSummaryConfig {
    fn default() -> Self {
        Self {
            reducer_interval_ms: default_reducer_interval_ms(),
            dirty_claim_ttl_seconds: default_dirty_claim_ttl_seconds(),
            rebuild_interval_ms: default_rebuild_interval_ms(),
            max_sessions_per_reduce: default_max_sessions_per_reduce(),
            max_reduce_span_seconds: default_max_reduce_span_seconds(),
        }
    }
}

fn default_reducer_interval_ms() -> u64 {
    10_000
}

fn default_dirty_claim_ttl_seconds() -> u64 {
    300
}

fn default_rebuild_interval_ms() -> u64 {
    86_400_000
}

fn default_max_sessions_per_reduce() -> u64 {
    1000
}

fn default_max_reduce_span_seconds() -> u64 {
    604_800
}

impl SessionSummaryConfig {
    /// Positive reducer/rebuild knobs are required on the normal runtime path.
    /// `ingest.flush_interval_seconds` may be 0 (immediate coalesce drain) or >0
    /// (timer); both mark dirty on the same coalesce write path.
    pub fn validate(&self) -> anyhow::Result<()> {
        if self.reducer_interval_ms == 0 {
            anyhow::bail!("session_summary.reducer_interval_ms must be > 0");
        }
        if self.dirty_claim_ttl_seconds == 0 {
            anyhow::bail!("session_summary.dirty_claim_ttl_seconds must be > 0");
        }
        if self.rebuild_interval_ms == 0 {
            anyhow::bail!("session_summary.rebuild_interval_ms must be > 0");
        }
        if self.max_sessions_per_reduce == 0 {
            anyhow::bail!("session_summary.max_sessions_per_reduce must be > 0");
        }
        if self.max_reduce_span_seconds == 0 {
            anyhow::bail!("session_summary.max_reduce_span_seconds must be > 0");
        }
        Ok(())
    }
}

/// Cross-replica job leasing for the shared async job runner.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AsyncJobsConfig {
    /// Stable process id; default `thelake-{pid}-{uuid}` when null/empty.
    #[serde(default)]
    pub instance_id: Option<String>,
    #[serde(default = "default_lease_ttl_seconds")]
    pub lease_ttl_seconds: u64,
    /// Heartbeat period while holding a lease. Keep well below `lease_ttl_seconds`
    /// (e.g. ttl ≥ 3× heartbeat) so a slow DB round-trip cannot leave the row stealable.
    #[serde(default = "default_heartbeat_seconds")]
    pub heartbeat_seconds: u64,
}

impl Default for AsyncJobsConfig {
    fn default() -> Self {
        Self {
            instance_id: None,
            lease_ttl_seconds: default_lease_ttl_seconds(),
            heartbeat_seconds: default_heartbeat_seconds(),
        }
    }
}

fn default_lease_ttl_seconds() -> u64 {
    120
}

fn default_heartbeat_seconds() -> u64 {
    30
}

impl AsyncJobsConfig {
    /// Resolved holder id for lease rows.
    pub fn resolved_instance_id(&self) -> String {
        if let Some(id) = self
            .instance_id
            .as_ref()
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
        {
            return id.to_string();
        }
        format!("thelake-{}-{}", std::process::id(), uuid::Uuid::new_v4())
    }

    /// Reject configs where heartbeat cannot land before the lease expires.
    pub fn validate(&self) -> anyhow::Result<()> {
        let ttl = self.lease_ttl_seconds.max(1);
        let hb = self.heartbeat_seconds.max(1);
        if hb >= ttl {
            anyhow::bail!(
                "async_jobs.heartbeat_seconds ({hb}) must be < async_jobs.lease_ttl_seconds ({ttl})"
            );
        }
        Ok(())
    }
}

/// Process instrument export (standard OTLP; never into DuckLake).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SelfMonitoringConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_self_monitoring_export_interval_seconds")]
    pub export_interval_seconds: u64,
}

impl Default for SelfMonitoringConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            export_interval_seconds: default_self_monitoring_export_interval_seconds(),
        }
    }
}

fn default_self_monitoring_export_interval_seconds() -> u64 {
    60
}

/// Soft coalesce window for OTLP ingest.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IngestConfig {
    /// Seconds to hold rows before a DuckLake drain. `0` = drain as soon as pending.
    #[serde(default = "default_ingest_flush_interval_seconds")]
    pub flush_interval_seconds: u64,
    /// Soft in-memory coalesce budget in MiB (OTLP body bytes). Clamped to the
    /// absolute 256 MiB ceiling. Eager flush fires at half of the effective max.
    #[serde(default = "default_ingest_buffer_size_mb")]
    pub buffer_size_mb: u64,
    /// Soft wall-clock limit for one DuckLake ingest write. `0` disables.
    /// Clamped to 3600s. Prevents a hung INSERT from stalling a signal forever.
    #[serde(default = "default_ingest_write_timeout_seconds")]
    pub write_timeout_seconds: u64,
    /// Maximum concurrent background flushes per signal worker (`1..=16`).
    #[serde(default = "default_ingest_max_concurrent_flushes")]
    pub max_concurrent_flushes: usize,
}

impl Default for IngestConfig {
    fn default() -> Self {
        Self {
            flush_interval_seconds: default_ingest_flush_interval_seconds(),
            buffer_size_mb: default_ingest_buffer_size_mb(),
            write_timeout_seconds: default_ingest_write_timeout_seconds(),
            max_concurrent_flushes: default_ingest_max_concurrent_flushes(),
        }
    }
}

fn default_ingest_flush_interval_seconds() -> u64 {
    0
}

fn default_ingest_buffer_size_mb() -> u64 {
    256
}

fn default_ingest_write_timeout_seconds() -> u64 {
    60
}

fn default_ingest_max_concurrent_flushes() -> usize {
    2
}

/// Absolute ceiling for [`IngestConfig::write_timeout_seconds`].
pub const ABSOLUTE_MAX_WRITE_TIMEOUT_SECONDS: u64 = 3600;

/// Absolute ceiling for [`IngestConfig::max_concurrent_flushes`].
pub const ABSOLUTE_MAX_CONCURRENT_FLUSHES: usize = 16;

/// Clamp soft write timeout (`0` = disabled).
pub fn resolve_write_timeout_seconds(secs: u64) -> u64 {
    secs.min(ABSOLUTE_MAX_WRITE_TIMEOUT_SECONDS)
}

/// Clamp concurrent background flushes per signal worker (`1..=16`).
pub fn resolve_max_concurrent_flushes(n: usize) -> usize {
    n.clamp(1, ABSOLUTE_MAX_CONCURRENT_FLUSHES)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerConfig {
    #[serde(default = "default_server_port")]
    pub port: u16,
    #[serde(default = "default_server_host")]
    pub host: IpAddr,
    #[serde(default = "default_server_max_body_size")]
    pub max_body_size: usize,
    #[serde(default)]
    pub worker_threads: Option<usize>,
    #[serde(default)]
    pub roles: Option<String>,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            port: default_server_port(),
            host: default_server_host(),
            max_body_size: default_server_max_body_size(),
            worker_threads: None,
            roles: None,
        }
    }
}

fn default_server_port() -> u16 {
    8090
}

fn default_server_host() -> IpAddr {
    "0.0.0.0".parse().expect("valid default host")
}

fn default_server_max_body_size() -> usize {
    100 * 1024 * 1024
}

/// Non-secret object-store connection settings (region / custom endpoint).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectStoreConfig {
    #[serde(default = "default_object_store_region")]
    pub region: String,
    /// Custom S3-compatible endpoint (MinIO, R2). Omit for AWS/GCS native paths.
    #[serde(default)]
    pub endpoint: Option<String>,
}

impl Default for ObjectStoreConfig {
    fn default() -> Self {
        Self {
            region: default_object_store_region(),
            endpoint: None,
        }
    }
}

fn default_object_store_region() -> String {
    "us-east-1".to_string()
}

/// DuckDB query-engine worker settings.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueryConfig {
    #[serde(default = "default_query_max_connections")]
    pub max_connections: usize,
    /// Directory for DuckDB `cache_httpfs` on-disk cache (query path).
    #[serde(default = "default_query_cache_dir")]
    pub cache_dir: Option<String>,
    /// When true, the query worker runs the full fact-scan gate (`EXPLAIN` +
    /// source checks) before executing.
    #[serde(default = "default_false")]
    pub sql_gate: bool,
}

impl Default for QueryConfig {
    fn default() -> Self {
        Self {
            max_connections: default_query_max_connections(),
            cache_dir: default_query_cache_dir(),
            sql_gate: false,
        }
    }
}

fn default_query_max_connections() -> usize {
    10
}

fn default_query_cache_dir() -> Option<String> {
    Some("/var/tmp/softprobe/duckdb".to_string())
}

/// Compaction + metadata maintenance (one leased job).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MaintenanceConfig {
    /// Enable the SQL-owned compaction step in each maintenance pass.
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// How often the maintenance job tries to run (acquire → pass → release).
    #[serde(default = "default_interval_seconds")]
    pub interval_seconds: u64,
    /// Run snapshot expiration and scheduled-file cleanup in each maintenance pass.
    #[serde(default = "default_true")]
    pub metadata_enabled: bool,
    /// Retain expired snapshots and scheduled deletions while existing readers finish.
    #[serde(default = "default_reader_safety_grace_seconds")]
    pub reader_safety_grace_seconds: u64,
    /// Enable replay-aware daily partition row-level TTL before snapshot expiration (Spec B §6.1).
    #[serde(default = "default_false")]
    pub daily_partition_ttl_enabled: bool,
    /// Retention window in days for daily partition row-level TTL.
    #[serde(default = "default_daily_partition_ttl_days")]
    pub daily_partition_ttl_days: u64,
    /// Qualified attached PG `rolling_case_index` table (required fail-closed for `traces` TTL).
    #[serde(default)]
    pub rolling_case_index_table: Option<String>,
    /// Qualified attached PG `pinned_mocker` table (required fail-closed for `traces` TTL).
    #[serde(default)]
    pub pinned_mocker_table: Option<String>,
    /// Qualified attached PG active replay traces table/view (required fail-closed for `traces` TTL).
    #[serde(default)]
    pub active_replay_traces_table: Option<String>,
}

impl Default for MaintenanceConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            interval_seconds: default_interval_seconds(),
            metadata_enabled: true,
            reader_safety_grace_seconds: default_reader_safety_grace_seconds(),
            daily_partition_ttl_enabled: false,
            daily_partition_ttl_days: default_daily_partition_ttl_days(),
            rolling_case_index_table: None,
            pinned_mocker_table: None,
            active_replay_traces_table: None,
        }
    }
}

fn default_daily_partition_ttl_days() -> u64 {
    30
}

fn default_interval_seconds() -> u64 {
    60
}

fn default_true() -> bool {
    true
}

fn default_false() -> bool {
    false
}

fn default_reader_safety_grace_seconds() -> u64 {
    300
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DuckLakeConfig {
    /// Catalog location: SQLite path/`sqlite:` URI or Postgres KV/URL connection string.
    #[serde(default = "default_ducklake_metadata_path")]
    pub metadata_path: String,
    #[serde(default = "default_ducklake_data_path")]
    pub data_path: String,
    #[serde(default = "default_ducklake_catalog_alias")]
    pub catalog_alias: String,
    #[serde(default = "default_ducklake_metadata_schema")]
    pub metadata_schema: String,
    /// Pinned DuckLake extension built against the embedded DuckDB ABI.
    #[serde(default = "default_ducklake_extension_path")]
    pub extension_path: String,
    /// Workspace storage mode (`shared` | `isolated`). Default: isolated.
    #[serde(default)]
    pub workspace_scope_mode: crate::workspace_scope::WorkspaceScopeMode,
    /// Rows per INSERT at or below this limit may stay catalog-inlined.
    /// Default `Some(500)` (DuckLake-aligned). Periodic maintenance flushes
    /// accumulated inline rows to Parquet before merging adjacent files.
    /// Set `Some(0)` only when a fixture needs Parquet-per-batch (small-file stress).
    #[serde(default = "default_data_inlining_row_limit")]
    pub data_inlining_row_limit: Option<u64>,
    /// Number of reused ATTACH'd DuckDB writer connections per catalog scope key.
    #[serde(default = "default_writer_pool_size")]
    pub writer_pool_size: usize,
}

impl Default for DuckLakeConfig {
    fn default() -> Self {
        Self {
            metadata_path: default_ducklake_metadata_path(),
            data_path: default_ducklake_data_path(),
            catalog_alias: default_ducklake_catalog_alias(),
            metadata_schema: default_ducklake_metadata_schema(),
            extension_path: default_ducklake_extension_path(),
            workspace_scope_mode: crate::workspace_scope::WorkspaceScopeMode::default(),
            data_inlining_row_limit: default_data_inlining_row_limit(),
            writer_pool_size: default_writer_pool_size(),
        }
    }
}

pub(crate) fn default_ducklake_metadata_path() -> String {
    "host=localhost port=5432 dbname=ducklake user=ducklake password=ducklake".to_string()
}

pub(crate) fn default_ducklake_data_path() -> String {
    "./warehouse/ducklake/data/".to_string()
}

pub(crate) fn default_ducklake_catalog_alias() -> String {
    "softprobe".to_string()
}

pub(crate) fn default_ducklake_metadata_schema() -> String {
    "softprobe".to_string()
}

fn default_ducklake_extension_path() -> String {
    "./target/ducklake-extension/ducklake.duckdb_extension".to_string()
}

fn default_data_inlining_row_limit() -> Option<u64> {
    // DuckLake-aligned default. Softprobe briefly used 10_000; that left too
    // many live spans in Postgres inlined chunks (slow session detail scans).
    // Maintenance does not force a flush before merge.
    // Override to Some(0) only when a fixture needs Parquet-per-batch.
    Some(500)
}

fn default_writer_pool_size() -> usize {
    4
}

/// Parsed DuckLake catalog backend configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CatalogConfig {
    Sqlite { path: PathBuf },
    Postgres { url: String, schema: String },
}

/// Parsed DuckLake warehouse backend configuration (`LocalFs`, `S3`, or `Gcs`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WarehouseConfig {
    LocalFs {
        root: PathBuf,
    },
    S3 {
        bucket: String,
        prefix: String,
        region: String,
        endpoint: Option<String>,
    },
    Gcs {
        bucket: String,
        prefix: String,
    },
}

pub(crate) fn postgres_catalog_dsn(raw: &str) -> &str {
    let raw = raw.trim();
    if raw.starts_with("postgres://") || raw.starts_with("postgresql://") {
        return raw;
    }
    raw.strip_prefix("postgres:").map(str::trim).unwrap_or(raw)
}

impl DuckLakeConfig {
    /// Local SQLite catalog + local filesystem warehouse configuration.
    pub fn sqlite(catalog_path: impl AsRef<Path>, data_path: impl AsRef<Path>) -> Self {
        Self {
            metadata_path: format!("sqlite:{}", catalog_path.as_ref().display()),
            data_path: data_path.as_ref().to_string_lossy().into_owned(),
            catalog_alias: default_ducklake_catalog_alias(),
            metadata_schema: "main".to_string(),
            writer_pool_size: 1,
            ..Self::default()
        }
    }

    /// Effective DuckLake metadata schema: `"main"` for SQLite catalogs, `metadata_schema` otherwise.
    pub fn effective_metadata_schema(&self) -> &str {
        if extract_sqlite_catalog_path(&self.metadata_path).is_some() {
            "main"
        } else {
            &self.metadata_schema
        }
    }

    /// Parse `metadata_path` and `metadata_schema` into a typed [`CatalogConfig`].
    pub fn catalog_config(&self) -> anyhow::Result<CatalogConfig> {
        let raw = self.metadata_path.trim();
        if raw.is_empty() {
            anyhow::bail!("ducklake.metadata_path must not be empty");
        }
        if raw.starts_with("sqlite://") && raw["sqlite://".len()..].trim().is_empty() {
            anyhow::bail!("sqlite:// catalog URI must include a path");
        }
        if raw.starts_with("sqlite:")
            && !raw.starts_with("sqlite://")
            && raw["sqlite:".len()..].trim().is_empty()
        {
            anyhow::bail!("sqlite: catalog URI must include a path");
        }
        if raw.starts_with("postgres:") || raw.starts_with("postgresql://") {
            let url = postgres_catalog_dsn(raw);
            if url.is_empty() {
                anyhow::bail!("postgres: catalog URI must include connection parameters");
            }
            return Ok(CatalogConfig::Postgres {
                url: url.to_string(),
                schema: self.metadata_schema.clone(),
            });
        }
        if looks_like_postgres_kv(raw) {
            return Ok(CatalogConfig::Postgres {
                url: raw.to_string(),
                schema: self.metadata_schema.clone(),
            });
        }
        if let Some(path) = extract_sqlite_catalog_path(raw) {
            return Ok(CatalogConfig::Sqlite {
                path: PathBuf::from(path),
            });
        }
        anyhow::bail!(
            "unsupported ducklake.metadata_path `{raw}`; expected sqlite:<path>, a .sqlite/.db path, or a postgres connection string"
        );
    }

    /// Parse `data_path` + object store settings into a typed [`WarehouseConfig`].
    pub fn warehouse_config(
        &self,
        object_store: &ObjectStoreConfig,
    ) -> anyhow::Result<WarehouseConfig> {
        let raw = self.data_path.trim();
        if raw.is_empty() {
            anyhow::bail!("ducklake.data_path must not be empty");
        }
        let trimmed = raw.trim_end_matches('/');
        if let Some(rest) = trimmed.strip_prefix("s3://") {
            let (bucket, prefix) = split_bucket_prefix_parts(rest)?;
            return Ok(WarehouseConfig::S3 {
                bucket: bucket.to_string(),
                prefix: prefix.to_string(),
                region: object_store.region.clone(),
                endpoint: object_store.endpoint.clone(),
            });
        }
        if let Some(rest) = trimmed.strip_prefix("gs://") {
            let (bucket, prefix) = split_bucket_prefix_parts(rest)?;
            return Ok(WarehouseConfig::Gcs {
                bucket: bucket.to_string(),
                prefix: prefix.to_string(),
            });
        }
        let local_root = extract_local_warehouse_path(raw).unwrap_or(raw);
        Ok(WarehouseConfig::LocalFs {
            root: PathBuf::from(local_root),
        })
    }

    /// Effective writer pool size, serialized to `1` for SQLite or clamped to `1..=16` for Postgres.
    pub fn effective_writer_pool_size(&self) -> usize {
        if extract_sqlite_catalog_path(&self.metadata_path).is_some() {
            return 1;
        }
        self.writer_pool_size.clamp(1, 16)
    }
}

pub(crate) fn split_bucket_prefix_parts(rest: &str) -> anyhow::Result<(&str, &str)> {
    let trimmed = rest.trim_matches('/');
    if trimmed.is_empty() {
        anyhow::bail!("object store URI is missing bucket name");
    }
    match trimmed.split_once('/') {
        Some((bucket, prefix)) => Ok((bucket, prefix.trim_matches('/'))),
        None => Ok((trimmed, "")),
    }
}

fn looks_like_postgres_kv(raw: &str) -> bool {
    raw.split_whitespace().any(|part| {
        let Some((key, _)) = part.split_once('=') else {
            return false;
        };
        matches!(
            key,
            "host"
                | "hostaddr"
                | "port"
                | "dbname"
                | "database"
                | "user"
                | "username"
                | "password"
                | "sslmode"
                | "options"
                | "service"
        )
    })
}

fn looks_like_sqlite_path(raw: &str) -> bool {
    let lower = raw.to_ascii_lowercase();
    lower.ends_with(".sqlite")
        || lower.ends_with(".sqlite3")
        || lower.ends_with(".db")
        || raw.starts_with('/')
        || raw.starts_with("./")
        || raw.starts_with("../")
}

pub(crate) fn extract_sqlite_catalog_path(raw: &str) -> Option<&str> {
    let raw = raw.trim();
    if let Some(rest) = raw.strip_prefix("sqlite://") {
        let path = rest.trim();
        return (!path.is_empty()).then_some(path);
    }
    if let Some(rest) = raw.strip_prefix("sqlite:") {
        let path = rest.trim();
        return (!path.is_empty()).then_some(path);
    }
    if !raw.starts_with("postgres") && !looks_like_postgres_kv(raw) && looks_like_sqlite_path(raw) {
        return Some(raw);
    }
    None
}

pub(crate) fn extract_local_warehouse_path(raw: &str) -> Option<&str> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.starts_with("s3://") || trimmed.starts_with("gs://") {
        return None;
    }
    if let Some(rest) = trimmed.strip_prefix("file://localhost") {
        let rest = rest.trim();
        if !rest.is_empty() {
            return Some(rest);
        }
    }
    if let Some(rest) = trimmed.strip_prefix("file://") {
        let rest = rest.trim();
        if !rest.is_empty() {
            return Some(rest);
        }
    }
    Some(trimmed)
}

pub(crate) fn canonicalize_local_path(raw: &Path) -> PathBuf {
    if let Ok(canon) = std::fs::canonicalize(raw) {
        return canon;
    }
    let abs = if raw.is_absolute() {
        raw.to_path_buf()
    } else if let Ok(cwd) = std::env::current_dir() {
        cwd.join(raw)
    } else {
        raw.to_path_buf()
    };
    let normalized = lexically_normalize_path(&abs);
    if let Ok(canon) = std::fs::canonicalize(&normalized) {
        return canon;
    }
    let mut existing = normalized.as_path();
    let mut tail = Vec::new();
    while !existing.exists() {
        let Some(name) = existing.file_name() else {
            return normalized;
        };
        tail.push(name.to_os_string());
        let Some(parent) = existing.parent() else {
            return normalized;
        };
        existing = parent;
    }
    let mut resolved = std::fs::canonicalize(existing).unwrap_or_else(|_| existing.to_path_buf());
    for component in tail.into_iter().rev() {
        resolved.push(component);
    }
    resolved
}

fn lexically_normalize_path(path: &Path) -> PathBuf {
    use std::path::Component;
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::Prefix(p) => out.push(p.as_os_str()),
            Component::RootDir => out.push(comp.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                if matches!(out.components().next_back(), Some(Component::Normal(_))) {
                    out.pop();
                } else if !out.has_root() {
                    out.push(comp.as_os_str());
                }
            }
            Component::Normal(seg) => out.push(seg),
        }
    }
    out
}

/// Resolved object-store credentials (never loaded from YAML).
#[derive(Debug, Clone, Default)]
pub struct ObjectStoreCredentials {
    pub access_key_id: Option<String>,
    pub secret_access_key: Option<String>,
    pub session_token: Option<String>,
}

impl ObjectStoreCredentials {
    pub fn is_complete(&self) -> bool {
        self.access_key_id
            .as_deref()
            .map(|s| !s.trim().is_empty())
            .unwrap_or(false)
            && self
                .secret_access_key
                .as_deref()
                .map(|s| !s.trim().is_empty())
                .unwrap_or(false)
    }
}

impl Config {
    /// Zero-Docker local SQLite catalog + local filesystem warehouse configuration.
    pub fn local_sqlite(catalog_path: impl AsRef<Path>, data_path: impl AsRef<Path>) -> Self {
        Self {
            ducklake: DuckLakeConfig::sqlite(catalog_path, data_path),
            // Local warehouse reads from disk without requiring remote cache_httpfs.
            query: QueryConfig {
                cache_dir: None,
                ..Default::default()
            },
            ..Default::default()
        }
    }

    /// Single query worker + single writer connection for in-process / local tests.
    /// Keeps production defaults (`max_connections=10`, `writer_pool_size=4`) elsewhere.
    pub fn shrink_pools_for_tests(&mut self) {
        self.query.max_connections = 1;
        self.ducklake.writer_pool_size = 1;
    }

    pub fn load() -> anyhow::Result<Self> {
        let config_file =
            std::env::var("CONFIG_FILE").unwrap_or_else(|_| "config.yaml".to_string());

        let mut config = if std::path::Path::new(&config_file).exists() {
            let config_str = std::fs::read_to_string(&config_file)?;
            serde_yaml::from_str(&config_str)?
        } else if std::env::var("CONFIG_FILE").is_ok() {
            anyhow::bail!(
                "CONFIG_FILE={config_file} does not exist. Provide a valid path or unset CONFIG_FILE."
            );
        } else {
            Config::default()
        };

        config.apply_env_overrides()?;
        config.async_jobs.validate()?;
        config.session_summary.validate()?;
        Ok(config)
    }

    fn apply_env_overrides(&mut self) -> anyhow::Result<()> {
        if let Ok(port) = std::env::var("PORT") {
            self.server.port = port
                .parse()
                .map_err(|e| anyhow::anyhow!("invalid PORT={port}: {e}"))?;
        }

        if let Ok(region) = std::env::var("S3_REGION") {
            if region.trim().is_empty() {
                anyhow::bail!("S3_REGION is set but empty");
            }
            self.object_store.region = region;
        }

        if let Ok(raw) = std::env::var("SOFTPROBE_MAX_HTTP_BODY_BYTES") {
            let n: usize = raw
                .trim()
                .parse()
                .map_err(|e| anyhow::anyhow!("invalid SOFTPROBE_MAX_HTTP_BODY_BYTES={raw}: {e}"))?;
            if n == 0 {
                anyhow::bail!("SOFTPROBE_MAX_HTTP_BODY_BYTES must be > 0");
            }
            self.server.max_body_size = n;
        }

        if let Ok(raw) = std::env::var("THELAKE_ROLES") {
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                self.server.roles = Some(trimmed.to_string());
            }
        }
        Ok(())
    }

    pub fn resolved_roles(&self) -> anyhow::Result<crate::roles::ThelakeRoleSet> {
        match self.server.roles.as_deref() {
            Some(raw) => crate::roles::ThelakeRoleSet::parse(raw),
            None => Ok(crate::roles::ThelakeRoleSet::all()),
        }
    }

    /// Resolve credentials for `data_path` from the environment (never from YAML).
    ///
    /// - `gs://` → `GCS_HMAC_ACCESS_KEY_ID` / `GCS_HMAC_SECRET` (or `GCP_HMAC_*`)
    /// - `s3://` → `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` [/ `AWS_SESSION_TOKEN`],
    ///   then EC2 instance metadata when unset
    pub fn resolve_object_store_credentials(&self, data_path: &str) -> ObjectStoreCredentials {
        if data_path.starts_with("gs://") {
            return ObjectStoreCredentials {
                access_key_id: std::env::var("GCS_HMAC_ACCESS_KEY_ID")
                    .or_else(|_| std::env::var("GCP_HMAC_ACCESS_KEY_ID"))
                    .ok(),
                secret_access_key: std::env::var("GCS_HMAC_SECRET")
                    .or_else(|_| std::env::var("GCP_HMAC_SECRET"))
                    .ok(),
                session_token: None,
            };
        }
        if data_path.starts_with("s3://") || self.object_store.endpoint.is_some() {
            let access_key_id = std::env::var("AWS_ACCESS_KEY_ID").ok();
            let secret_access_key = std::env::var("AWS_SECRET_ACCESS_KEY").ok();
            let session_token = std::env::var("AWS_SESSION_TOKEN").ok();
            if access_key_id.is_some() && secret_access_key.is_some() {
                return ObjectStoreCredentials {
                    access_key_id,
                    secret_access_key,
                    session_token,
                };
            }
            return fetch_instance_metadata_credentials().unwrap_or_default();
        }
        ObjectStoreCredentials::default()
    }
}

/// AWS EC2 Instance Metadata Service (IMDS) IAM credentials endpoint.
///
/// `169.254.169.254` is AWS's fixed link-local address for IMDS — not
/// region-specific and only reachable from an EC2 instance (or an IMDS
/// emulator). Listing this URL returns the instance-profile role name;
/// appending the role name returns temporary credentials.
///
/// Reference:
/// <https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/iam-roles-for-amazon-ec2.html#instance-metadata-security-credentials>
const AWS_EC2_IMDS_IAM_CREDENTIALS_URL: &str =
    "http://169.254.169.254/latest/meta-data/iam/security-credentials/";

fn fetch_instance_metadata_credentials() -> anyhow::Result<ObjectStoreCredentials> {
    let client = reqwest::blocking::Client::builder()
        .timeout(std::time::Duration::from_secs(2))
        .build()?;

    let role_response = match client.get(AWS_EC2_IMDS_IAM_CREDENTIALS_URL).send() {
        Ok(resp) => resp,
        Err(_) => return Ok(ObjectStoreCredentials::default()),
    };

    let role_name = role_response.text()?.trim().to_string();
    if role_name.is_empty() {
        return Ok(ObjectStoreCredentials::default());
    }

    let creds_url = format!("{AWS_EC2_IMDS_IAM_CREDENTIALS_URL}{role_name}");
    let creds_response = client.get(&creds_url).send()?;
    let creds_json: serde_json::Value = creds_response.json()?;

    Ok(ObjectStoreCredentials {
        access_key_id: creds_json["AccessKeyId"].as_str().map(|s| s.to_string()),
        secret_access_key: creds_json["SecretAccessKey"]
            .as_str()
            .map(|s| s.to_string()),
        session_token: creds_json["Token"].as_str().map(|s| s.to_string()),
    })
}

#[cfg(test)]
mod tests {
    use super::{
        resolve_write_timeout_seconds, Config, DuckLakeConfig, ABSOLUTE_MAX_WRITE_TIMEOUT_SECONDS,
        AWS_EC2_IMDS_IAM_CREDENTIALS_URL,
    };
    use std::sync::Mutex;

    static CONFIG_TEST_MUTEX: Mutex<()> = Mutex::new(());

    #[test]
    fn aws_ec2_imds_iam_credentials_url_is_the_documented_link_local_endpoint() {
        assert_eq!(
            AWS_EC2_IMDS_IAM_CREDENTIALS_URL,
            "http://169.254.169.254/latest/meta-data/iam/security-credentials/"
        );
    }

    #[test]
    fn default_roundtrip_yaml() {
        let c = Config::default();
        let yaml = serde_yaml::to_string(&c).expect("serialize");
        let parsed: Config = serde_yaml::from_str(&yaml).expect("deserialize");
        assert_eq!(parsed.server.port, c.server.port);
        assert_eq!(parsed.object_store.region, c.object_store.region);
        assert_eq!(parsed.ducklake.metadata_path, c.ducklake.metadata_path);
    }

    #[test]
    fn maintenance_defaults_use_sql_pass_and_reader_grace() {
        let c = Config::default();
        assert_eq!(c.maintenance.interval_seconds, 60);
        assert!(c.maintenance.enabled);
        assert!(c.maintenance.metadata_enabled);
        assert_eq!(c.maintenance.reader_safety_grace_seconds, 300);
    }

    /// Cleanup uses one configured safety grace for both DuckLake operations.
    #[test]
    fn default_reader_safety_grace_is_five_minutes() {
        let c = Config::default();
        assert_eq!(c.maintenance.reader_safety_grace_seconds, 300);
        assert_eq!(c.ducklake.data_inlining_row_limit, Some(500));
    }

    /// AC-F7 / T-F7: default inlining is 500 (DuckLake-aligned; was 10_000).
    #[test]
    fn default_data_inlining_row_limit_is_five_hundred() {
        let c = Config::default();
        assert_eq!(c.ducklake.data_inlining_row_limit, Some(500));
    }

    #[test]
    fn minimal_yaml_only_requires_ducklake() {
        let yaml = r#"
ducklake:
  metadata_path: /tmp/meta.sqlite
  data_path: /tmp/data/
"#;
        let c: Config = serde_yaml::from_str(yaml).expect("minimal ok");
        assert_eq!(c.server.port, 8090);
        assert_eq!(c.query.max_connections, 10);
        assert!(!c.query.sql_gate, "sql_gate defaults off");
        assert_eq!(c.ducklake.metadata_path, "/tmp/meta.sqlite");
        assert_eq!(c.ingest.flush_interval_seconds, 0);
        assert_eq!(c.ingest.buffer_size_mb, 256);
        assert_eq!(c.ingest.write_timeout_seconds, 60);
        assert_eq!(c.ingest.max_concurrent_flushes, 2);
    }

    #[test]
    fn query_sql_gate_can_be_enabled() {
        let yaml = r#"
ducklake:
  metadata_path: /tmp/meta.sqlite
  data_path: /tmp/data/
query:
  sql_gate: true
"#;
        let c: Config = serde_yaml::from_str(yaml).expect("sql_gate on");
        assert!(c.query.sql_gate);
    }

    #[test]
    fn ingest_flush_interval_parses() {
        let yaml = r#"
ducklake:
  metadata_path: /tmp/meta.sqlite
  data_path: /tmp/data/
ingest:
  flush_interval_seconds: 2
"#;
        let c: Config = serde_yaml::from_str(yaml).expect("ingest ok");
        assert_eq!(c.ingest.flush_interval_seconds, 2);
        assert_eq!(c.ingest.buffer_size_mb, 256);
        assert_eq!(c.ingest.write_timeout_seconds, 60);
        assert_eq!(c.ingest.max_concurrent_flushes, 2);
    }

    #[test]
    fn ingest_buffer_size_mb_parses() {
        let yaml = r#"
ducklake:
  metadata_path: /tmp/meta.sqlite
  data_path: /tmp/data/
ingest:
  flush_interval_seconds: 60
  buffer_size_mb: 1
"#;
        let c: Config = serde_yaml::from_str(yaml).expect("ingest ok");
        assert_eq!(c.ingest.flush_interval_seconds, 60);
        assert_eq!(c.ingest.buffer_size_mb, 1);
    }

    #[test]
    fn ingest_write_timeout_parses_and_clamps() {
        let yaml = r#"
ducklake:
  metadata_path: /tmp/meta.sqlite
  data_path: /tmp/data/
ingest:
  write_timeout_seconds: 15
"#;
        let c: Config = serde_yaml::from_str(yaml).expect("ingest ok");
        assert_eq!(c.ingest.write_timeout_seconds, 15);
        assert_eq!(resolve_write_timeout_seconds(15), 15);
        assert_eq!(
            resolve_write_timeout_seconds(ABSOLUTE_MAX_WRITE_TIMEOUT_SECONDS + 10),
            ABSOLUTE_MAX_WRITE_TIMEOUT_SECONDS
        );
        assert_eq!(resolve_write_timeout_seconds(0), 0);
    }

    #[test]
    fn ingest_max_concurrent_flushes_parses_and_clamps() {
        let yaml = r#"
ducklake:
  metadata_path: /tmp/meta.sqlite
  data_path: /tmp/data/
ingest:
  max_concurrent_flushes: 4
"#;
        let c: Config = serde_yaml::from_str(yaml).expect("ingest ok");
        assert_eq!(c.ingest.max_concurrent_flushes, 4);
        assert_eq!(super::resolve_max_concurrent_flushes(0), 1);
        assert_eq!(super::resolve_max_concurrent_flushes(4), 4);
        assert_eq!(
            super::resolve_max_concurrent_flushes(super::ABSOLUTE_MAX_CONCURRENT_FLUSHES + 10),
            super::ABSOLUTE_MAX_CONCURRENT_FLUSHES
        );
    }

    #[test]
    fn reject_legacy_top_level_keys() {
        let yaml = r#"
storage:
  s3_region: us-east-1
ducklake:
  metadata_path: /tmp/reject-legacy.sqlite
"#;
        let err = serde_yaml::from_str::<Config>(yaml).expect_err("legacy rejected");
        let msg = err.to_string();
        assert!(
            msg.contains("unknown field") || msg.contains("storage"),
            "unexpected: {msg}"
        );
    }

    #[test]
    fn reject_unused_duckdb_knobs() {
        let yaml = r#"
query:
  max_connections: 2
  max_memory_per_query: "2GB"
ducklake:
  metadata_path: /tmp/reject-unused.sqlite
"#;
        let err = serde_yaml::from_str::<Config>(yaml).expect_err("unused knobs rejected");
        assert!(err.to_string().contains("unknown field"));
    }

    #[test]
    fn load_reads_config_file_from_env() {
        let _lock = CONFIG_TEST_MUTEX.lock().expect("lock");
        let dir = tempfile::TempDir::new().expect("tempdir");
        let path = dir.path().join("unit-test-config.yaml");
        let original = Config::default();
        std::fs::write(&path, serde_yaml::to_string(&original).expect("yaml")).expect("write");

        let prev = std::env::var("CONFIG_FILE").ok();
        std::env::set_var("CONFIG_FILE", path.to_str().expect("utf8 path"));
        let loaded = Config::load().expect("load");
        match prev {
            Some(p) => std::env::set_var("CONFIG_FILE", p),
            None => std::env::remove_var("CONFIG_FILE"),
        }

        assert_eq!(loaded.server.port, original.server.port);
        assert_eq!(loaded.ducklake.data_path, original.ducklake.data_path);
    }

    #[test]
    fn load_fails_when_config_file_missing() {
        let _lock = CONFIG_TEST_MUTEX.lock().expect("lock");
        let prev = std::env::var("CONFIG_FILE").ok();
        std::env::set_var("CONFIG_FILE", "/tmp/does-not-exist-softprobe-config.yaml");
        let err = Config::load().expect_err("missing file");
        match prev {
            Some(p) => std::env::set_var("CONFIG_FILE", p),
            None => std::env::remove_var("CONFIG_FILE"),
        }
        assert!(err.to_string().contains("does not exist"));
    }

    #[test]
    fn env_overrides_port_and_region() {
        let _lock = CONFIG_TEST_MUTEX.lock().expect("lock");
        let prev_port = std::env::var("PORT").ok();
        let prev_region = std::env::var("S3_REGION").ok();
        let prev_body = std::env::var("SOFTPROBE_MAX_HTTP_BODY_BYTES").ok();

        std::env::set_var("PORT", "9191");
        std::env::set_var("S3_REGION", "eu-west-1");
        std::env::remove_var("SOFTPROBE_MAX_HTTP_BODY_BYTES");

        let mut c = Config::default();
        c.apply_env_overrides().expect("overrides");

        match prev_port {
            Some(p) => std::env::set_var("PORT", p),
            None => std::env::remove_var("PORT"),
        }
        match prev_region {
            Some(p) => std::env::set_var("S3_REGION", p),
            None => std::env::remove_var("S3_REGION"),
        }
        match prev_body {
            Some(p) => std::env::set_var("SOFTPROBE_MAX_HTTP_BODY_BYTES", p),
            None => std::env::remove_var("SOFTPROBE_MAX_HTTP_BODY_BYTES"),
        }

        assert_eq!(c.server.port, 9191);
        assert_eq!(c.object_store.region, "eu-west-1");
    }

    #[test]
    fn env_overrides_max_http_body_bytes() {
        let _lock = CONFIG_TEST_MUTEX.lock().expect("lock");
        let prev = std::env::var("SOFTPROBE_MAX_HTTP_BODY_BYTES").ok();
        std::env::set_var("SOFTPROBE_MAX_HTTP_BODY_BYTES", "5242880");
        let mut c = Config::default();
        c.apply_env_overrides().expect("overrides");
        match prev {
            Some(p) => std::env::set_var("SOFTPROBE_MAX_HTTP_BODY_BYTES", p),
            None => std::env::remove_var("SOFTPROBE_MAX_HTTP_BODY_BYTES"),
        }
        assert_eq!(c.server.max_body_size, 5 * 1024 * 1024);
    }

    #[test]
    fn shared_workspace_scope_defaults_to_isolated() {
        let c = Config::default();
        assert_eq!(
            c.ducklake.workspace_scope_mode,
            crate::workspace_scope::WorkspaceScopeMode::Isolated
        );
    }

    #[test]
    fn shared_workspace_scope_is_allowed_with_postgres_catalog() {
        let mut c = Config::default();
        c.ducklake.metadata_path = "postgres:host=localhost dbname=ducklake".to_string();
        c.ducklake.workspace_scope_mode = crate::workspace_scope::WorkspaceScopeMode::Shared;
        c.session_summary
            .validate()
            .expect("valid summary defaults");
    }

    #[test]
    fn workspace_scope_mode_parses_from_yaml() {
        let yaml = r#"
ducklake:
  metadata_path: postgres:host=localhost dbname=ducklake
  data_path: s3://warehouse/
  workspace_scope_mode: shared
"#;
        let c: Config = serde_yaml::from_str(yaml).expect("shared mode parses");
        assert_eq!(
            c.ducklake.workspace_scope_mode,
            crate::workspace_scope::WorkspaceScopeMode::Shared
        );
    }

    #[test]
    fn unknown_workspace_scope_mode_is_rejected() {
        let yaml = r#"
ducklake:
  workspace_scope_mode: per_user
"#;
        let error = serde_yaml::from_str::<Config>(yaml).expect_err("unknown mode");
        assert!(error.to_string().contains("workspace_scope_mode"));
    }

    #[test]
    fn async_jobs_validate_rejects_heartbeat_ge_ttl() {
        let mut c = Config::default();
        c.async_jobs.lease_ttl_seconds = 30;
        c.async_jobs.heartbeat_seconds = 30;
        let err = c.async_jobs.validate().expect_err("hb == ttl");
        assert!(err.to_string().contains("heartbeat_seconds"));
        c.async_jobs.heartbeat_seconds = 10;
        c.async_jobs.validate().expect("hb < ttl ok");
    }

    #[test]
    fn session_summary_defaults_reducer_knobs() {
        let c = Config::default();
        assert_eq!(c.session_summary.reducer_interval_ms, 10_000);
        assert_eq!(c.session_summary.dirty_claim_ttl_seconds, 300);
        assert_eq!(c.session_summary.rebuild_interval_ms, 86_400_000);
        assert_eq!(c.session_summary.max_sessions_per_reduce, 1000);
        assert_eq!(c.session_summary.max_reduce_span_seconds, 604_800);
    }

    #[test]
    fn session_summary_postgres_rejects_zero_reducer_interval() {
        let mut c = Config::default();
        c.ducklake.metadata_path = "postgres:host=localhost dbname=ducklake".to_string();
        c.ingest.flush_interval_seconds = 2;
        c.session_summary.reducer_interval_ms = 0;
        let err = c.session_summary.validate().expect_err("interval 0");
        assert!(err.to_string().contains("reducer_interval_ms"));
    }

    #[test]
    fn session_summary_rejects_zero_dirty_claim_ttl() {
        let mut c = Config::default();
        c.session_summary.dirty_claim_ttl_seconds = 0;
        let err = c.session_summary.validate().expect_err("claim TTL 0");
        assert!(err.to_string().contains("dirty_claim_ttl_seconds"));
    }

    #[test]
    fn session_summary_postgres_ok_with_immediate_flush() {
        let mut c = Config::default();
        c.ducklake.metadata_path = "postgres:host=localhost dbname=ducklake".to_string();
        c.ingest.flush_interval_seconds = 0;
        c.session_summary
            .validate()
            .expect("flush 0 uses same coalesce path");
    }

    #[test]
    fn session_summary_postgres_ok_with_coalesce() {
        let mut c = Config::default();
        c.ducklake.metadata_path = "postgres:host=localhost dbname=ducklake".to_string();
        c.ingest.flush_interval_seconds = 2;
        c.session_summary.validate().expect("ok");
    }

    #[test]
    fn reject_config_file_without_ducklake_block() {
        let _lock = CONFIG_TEST_MUTEX.lock().expect("lock");
        let dir = tempfile::TempDir::new().expect("tempdir");
        let path = dir.path().join("no-ducklake.yaml");
        let yaml = r#"
server:
  port: 8090
object_store:
  region: us-east-1
"#;
        std::fs::write(&path, yaml).expect("write");
        let prev = std::env::var("CONFIG_FILE").ok();
        std::env::set_var("CONFIG_FILE", path.to_str().expect("utf8"));
        let err = Config::load().expect_err("missing ducklake must fail");
        match prev {
            Some(p) => std::env::set_var("CONFIG_FILE", p),
            None => std::env::remove_var("CONFIG_FILE"),
        }
        let msg = err.to_string();
        assert!(
            msg.contains("ducklake") || msg.contains("missing field"),
            "unexpected error: {msg}"
        );
    }

    #[test]
    fn resolve_gcs_credentials_from_env() {
        let _lock = CONFIG_TEST_MUTEX.lock().expect("lock");
        let prev_id = std::env::var("GCS_HMAC_ACCESS_KEY_ID").ok();
        let prev_secret = std::env::var("GCS_HMAC_SECRET").ok();
        std::env::set_var("GCS_HMAC_ACCESS_KEY_ID", "gcs-key");
        std::env::set_var("GCS_HMAC_SECRET", "gcs-secret");
        let c = Config::default();
        let creds = c.resolve_object_store_credentials("gs://bucket/path/");
        match prev_id {
            Some(p) => std::env::set_var("GCS_HMAC_ACCESS_KEY_ID", p),
            None => std::env::remove_var("GCS_HMAC_ACCESS_KEY_ID"),
        }
        match prev_secret {
            Some(p) => std::env::set_var("GCS_HMAC_SECRET", p),
            None => std::env::remove_var("GCS_HMAC_SECRET"),
        }
        assert_eq!(creds.access_key_id.as_deref(), Some("gcs-key"));
        assert_eq!(creds.secret_access_key.as_deref(), Some("gcs-secret"));
        assert!(creds.is_complete());
    }

    #[test]
    fn catalog_config_parses_sqlite_uris_and_paths() {
        let mut dl = DuckLakeConfig {
            metadata_path: "sqlite:/tmp/blackbox/catalog.sqlite".to_string(),
            ..Default::default()
        };
        assert_eq!(
            dl.catalog_config().expect("sqlite: parses"),
            super::CatalogConfig::Sqlite {
                path: std::path::PathBuf::from("/tmp/blackbox/catalog.sqlite"),
            }
        );

        dl.metadata_path = "sqlite:///var/lib/blackbox/cat.db".to_string();
        assert_eq!(
            dl.catalog_config().expect("sqlite:// parses"),
            super::CatalogConfig::Sqlite {
                path: std::path::PathBuf::from("/var/lib/blackbox/cat.db"),
            }
        );

        dl.metadata_path = "/tmp/meta.sqlite".to_string();
        assert_eq!(
            dl.catalog_config().expect("bare sqlite path parses"),
            super::CatalogConfig::Sqlite {
                path: std::path::PathBuf::from("/tmp/meta.sqlite"),
            }
        );
    }

    #[test]
    fn catalog_config_parses_postgres_kv_and_urls() {
        let mut dl = DuckLakeConfig::default();
        assert_eq!(
            dl.catalog_config().expect("default pg kv"),
            super::CatalogConfig::Postgres {
                url: dl.metadata_path.clone(),
                schema: "softprobe".to_string(),
            }
        );

        dl.metadata_path = "postgres:host=localhost dbname=ducklake".to_string();
        assert_eq!(
            dl.catalog_config().expect("postgres: prefix stripped"),
            super::CatalogConfig::Postgres {
                url: "host=localhost dbname=ducklake".to_string(),
                schema: "softprobe".to_string(),
            }
        );

        dl.metadata_path = "postgresql://ducklake:pw@localhost:5432/ducklake".to_string();
        assert_eq!(
            dl.catalog_config().expect("postgresql:// url"),
            super::CatalogConfig::Postgres {
                url: "postgresql://ducklake:pw@localhost:5432/ducklake".to_string(),
                schema: "softprobe".to_string(),
            }
        );
    }

    #[test]
    fn catalog_config_rejects_empty_and_unknown_values() {
        let mut dl = DuckLakeConfig {
            metadata_path: "   ".to_string(),
            ..Default::default()
        };
        assert!(dl.catalog_config().is_err());

        dl.metadata_path = "mysql://localhost/db".to_string();
        assert!(dl.catalog_config().is_err());
    }

    #[test]
    fn warehouse_config_parses_local_s3_and_gcs() {
        let mut cfg = Config::default();
        assert_eq!(
            cfg.ducklake
                .warehouse_config(&cfg.object_store)
                .expect("local warehouse"),
            super::WarehouseConfig::LocalFs {
                root: std::path::PathBuf::from("./warehouse/ducklake/data/"),
            }
        );

        cfg.object_store.endpoint = Some("http://localhost:9000".to_string());
        cfg.object_store.region = "eu-central-1".to_string();
        cfg.ducklake.data_path = "s3://telemetry-bucket/prod/v1/".to_string();
        assert_eq!(
            cfg.ducklake
                .warehouse_config(&cfg.object_store)
                .expect("s3 warehouse"),
            super::WarehouseConfig::S3 {
                bucket: "telemetry-bucket".to_string(),
                prefix: "prod/v1".to_string(),
                region: "eu-central-1".to_string(),
                endpoint: Some("http://localhost:9000".to_string()),
            }
        );

        cfg.ducklake.data_path = "file:///var/lib/softprobe/warehouse/".to_string();
        assert_eq!(
            cfg.ducklake
                .warehouse_config(&cfg.object_store)
                .expect("file:// local warehouse"),
            super::WarehouseConfig::LocalFs {
                root: std::path::PathBuf::from("/var/lib/softprobe/warehouse/"),
            }
        );

        cfg.ducklake.data_path = "gs://gcs-bucket/warehouse".to_string();
        assert_eq!(
            cfg.ducklake
                .warehouse_config(&cfg.object_store)
                .expect("gcs warehouse"),
            super::WarehouseConfig::Gcs {
                bucket: "gcs-bucket".to_string(),
                prefix: "warehouse".to_string(),
            }
        );
    }

    #[test]
    fn local_sqlite_constructor_sets_single_writer_and_main_schema() {
        let mut cfg = Config::local_sqlite("/tmp/bb/catalog.sqlite", "/tmp/bb/data");
        assert_eq!(cfg.ducklake.effective_writer_pool_size(), 1);
        assert_eq!(cfg.ducklake.metadata_schema, "main");
        assert!(cfg.query.cache_dir.is_none());
        cfg.ducklake.writer_pool_size = 8;
        assert_eq!(
            cfg.ducklake.effective_writer_pool_size(),
            1,
            "SQLite must stay single-writer even if writer_pool_size is raised"
        );
    }
}
