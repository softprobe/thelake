use super::physical_scope::CatalogAttachTarget;
use super::{DuckLakeAccess, PhysicalScope};
use crate::config::Config;
use crate::storage::duckdb::init::{apply_duckdb_init, CatalogDriver, DuckDbInitParams};
use anyhow::{Context, Result};
use duckdb::Connection;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};

use super::object_store::configure_object_store;
use super::util::escape_sql_literal;

const ATTACH_CATALOG_SQL: &str = include_str!("sql/attach_catalog.sql");

static ATTACH_LOCKS: OnceLock<Mutex<HashMap<String, Arc<Mutex<()>>>>> = OnceLock::new();

fn attach_lock(scope: &PhysicalScope) -> Arc<Mutex<()>> {
    let key = scope.attach_serialization_key();
    let locks = ATTACH_LOCKS.get_or_init(|| Mutex::new(HashMap::new()));
    let mut locks = locks
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    locks
        .entry(key)
        .or_insert_with(|| Arc::new(Mutex::new(())))
        .clone()
}

const POSTGRES_ATTACH_LOCK_ALIAS: &str = "__thelake_attach_lock";

struct PostgresAttachLock<'a> {
    conn: &'a Connection,
}

impl<'a> PostgresAttachLock<'a> {
    fn acquire(conn: &'a Connection, scope: &PhysicalScope) -> Result<Self> {
        let target = crate::config::postgres_catalog_dsn(scope.catalog_dsn());
        let scope_key = scope.attach_serialization_key();
        let remote_lock = format!(
            "SELECT pg_advisory_xact_lock(hashtextextended('{}', 0))",
            escape_sql_literal(&scope_key)
        );
        let sql = crate::sql::ducklake::attach_lock_acquire_sql(
            POSTGRES_ATTACH_LOCK_ALIAS,
            &escape_sql_literal(target),
            &escape_sql_literal(&remote_lock),
        );
        conn.execute_batch(&sql)?;
        Ok(Self { conn })
    }
}

impl Drop for PostgresAttachLock<'_> {
    fn drop(&mut self) {
        let commit_sql = crate::sql::ducklake::attach_lock_commit_sql(POSTGRES_ATTACH_LOCK_ALIAS);
        if self.conn.execute_batch(&commit_sql).is_err() {
            let detach_if_exists =
                crate::sql::ducklake::detach_sql(POSTGRES_ATTACH_LOCK_ALIAS, true);
            let _ = self.conn.execute_batch(&detach_if_exists);
            return;
        }
        let detach = crate::sql::ducklake::detach_sql(POSTGRES_ATTACH_LOCK_ALIAS, false);
        let _ = self.conn.execute_batch(&detach);
    }
}

pub(super) fn with_scope_ddl_lock<T>(
    conn: &Connection,
    scope: &PhysicalScope,
    mut f: impl FnMut() -> Result<T>,
) -> Result<T> {
    let lock = attach_lock(scope);
    let _guard = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    let _postgres_lock = if scope.is_sqlite_catalog() {
        None
    } else {
        Some(PostgresAttachLock::acquire(conn, scope)?)
    };
    let mut attempt = 0u8;
    loop {
        match f() {
            Ok(value) => return Ok(value),
            Err(err) if attempt < 3 && err.to_string().contains("Transaction conflict") => {
                attempt += 1;
                std::thread::sleep(std::time::Duration::from_millis(50));
            }
            Err(err) => return Err(err),
        }
    }
}

pub(super) fn lock_sqlite_browser_span_writes(
    scope: &PhysicalScope,
) -> Result<Option<std::fs::File>> {
    let CatalogAttachTarget::Sqlite { db_path } = scope.catalog_target() else {
        return Ok(None);
    };
    let mut lock_path = Path::new(db_path).canonicalize()?.into_os_string();
    lock_path.push(".span-writes.lock");
    let lock_file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(lock_path)?;
    lock_file.lock()?;
    Ok(Some(lock_file))
}

pub(super) fn catalog_is_attached(conn: &Connection, alias: &str) -> bool {
    let sql = format!(
        "SELECT 1 FROM duckdb_databases() WHERE database_name = '{}' LIMIT 1;",
        escape_sql_literal(alias)
    );
    conn.query_row(&sql, [], |_| Ok(())).is_ok()
}

/// Query workers: cap DuckDB threads per connection to avoid thread explosion
/// across concurrent query slots while still parallelizing remote Parquet reads.
pub(crate) const QUERY_DUCKDB_THREADS: i64 = 4;
pub(crate) const QUERY_DUCKDB_MEMORY: &str = "512MB";
/// Writers / maintenance: classic Prom dual-write + live OTEL need more than 512MB.
pub(crate) const WRITER_DUCKDB_THREADS: i64 = 1;
pub(crate) const WRITER_DUCKDB_MEMORY: &str = "1GB";
/// Compaction merges hundreds of Parquet and postings files; 512MB OOMs and
/// leaves Grafana scans with 200–500 files per PromQL. One compact connection.
pub(crate) const COMPACTION_DUCKDB_THREADS: i64 = 2;
pub(crate) const COMPACTION_DUCKDB_MEMORY: &str = "2GB";

/// Connection profile for the three production DuckDB access modes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DuckLakeSessionKind {
    Query,
    Writer,
    Maintenance,
}

impl DuckLakeSessionKind {
    fn resources(self) -> (i64, &'static str) {
        match self {
            Self::Query => (QUERY_DUCKDB_THREADS, QUERY_DUCKDB_MEMORY),
            Self::Writer => (WRITER_DUCKDB_THREADS, WRITER_DUCKDB_MEMORY),
            Self::Maintenance => (COMPACTION_DUCKDB_THREADS, COMPACTION_DUCKDB_MEMORY),
        }
    }
}

/// Internal factory for every production DuckDB session.
///
/// It owns the common ordering of open, extension loading, object-store
/// configuration, retry settings, resource caps, and catalog attach. The
/// caller still owns the operation-specific connection lifetime and SQL.
pub(crate) struct DuckLakeSessionFactory<'a> {
    config: &'a Config,
}

impl<'a> DuckLakeSessionFactory<'a> {
    pub(crate) fn new(config: &'a Config) -> Self {
        Self { config }
    }

    pub(crate) fn open(
        &self,
        access: &DuckLakeAccess,
        kind: DuckLakeSessionKind,
    ) -> Result<Connection> {
        let scope = access.physical_scope();
        let (threads, memory_limit) = kind.resources();
        let cache_dir = self.query_cache_httpfs_dir(kind)?;
        self.open_with_resources(scope, kind, threads, memory_limit, cache_dir.as_deref())
    }

    fn query_cache_httpfs_dir(&self, kind: DuckLakeSessionKind) -> Result<Option<PathBuf>> {
        if !matches!(kind, DuckLakeSessionKind::Query) {
            return Ok(None);
        }
        if crate::storage::ducklake::cache_httpfs_disabled_by_env() {
            return Ok(None);
        }
        let Some(base) = self.config.query.cache_dir.as_ref() else {
            return Ok(None);
        };
        let cache_path = PathBuf::from(base).join("duckdb_http_cache");
        std::fs::create_dir_all(&cache_path).with_context(|| {
            format!(
                "create DuckDB cache_httpfs directory {}",
                cache_path.display()
            )
        })?;
        Ok(Some(cache_path))
    }

    fn duckdb_temp_dir(&self) -> Result<Option<PathBuf>> {
        let Some(base) = self.config.query.cache_dir.as_ref() else {
            return Ok(None);
        };
        let temp_path = PathBuf::from(base).join("duckdb_tmp");
        std::fs::create_dir_all(&temp_path).with_context(|| {
            format!("create DuckDB temp spill directory {}", temp_path.display())
        })?;
        Ok(Some(temp_path))
    }

    fn open_with_resources(
        &self,
        scope: &PhysicalScope,
        kind: DuckLakeSessionKind,
        threads: i64,
        memory_limit: &str,
        cache_directory: Option<&Path>,
    ) -> Result<Connection> {
        let temp_dir = self.duckdb_temp_dir()?;
        let mut params = match kind {
            DuckLakeSessionKind::Query => {
                DuckDbInitParams::query(threads, memory_limit, cache_directory)
            }
            DuckLakeSessionKind::Writer | DuckLakeSessionKind::Maintenance => {
                DuckDbInitParams::session(threads, memory_limit)
            }
        };
        params.ducklake_extension_path = Some(Path::new(&self.config.ducklake.extension_path));
        params.temp_directory = temp_dir.as_deref();
        params.catalog_driver = catalog_driver_for_scope(scope);
        let conn = open_in_memory_capped(&params).context("DuckDB open failed")?;
        apply_duckdb_init(&conn, &params).context("DuckDB init")?;
        configure_object_store(&conn, self.config, scope.warehouse_uri())
            .context("configure object store")?;
        Ok(conn)
    }

    pub(crate) fn attach(&self, conn: &Connection, access: &DuckLakeAccess) -> Result<()> {
        self.attach_ducklake(conn, access.physical_scope())
    }

    fn attach_ducklake(&self, conn: &Connection, scope: &PhysicalScope) -> Result<()> {
        // DuckLake catalog creation is a cross-connection operation. Serialize
        // first attach attempts within this process so two engines cannot both
        // enter the extension's non-idempotent CREATE TABLE path. The
        // CREATE_IF_NOT_EXISTS=false-first flow below still makes later
        // connections attach read/write catalogs without reinitializing them.
        let lock = attach_lock(scope);
        let _guard = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let _postgres_lock = if scope.is_sqlite_catalog() {
            None
        } else {
            Some(PostgresAttachLock::acquire(conn, scope)?)
        };
        // DuckLake's default ATTACH mode initializes a catalog when it is
        // missing. That initialization is not idempotent across independent
        // DuckDB connections: a second connection can race or re-enter the
        // CREATE TABLE path and report `ducklake_metadata already exists`.
        // Connect to an existing catalog first; only a genuinely missing
        // catalog is allowed to take the creation path.
        match self.attach_ducklake_once(conn, scope, false) {
            Ok(()) => Ok(()),
            Err(existing_error) if ducklake_catalog_is_missing(&existing_error.to_string()) => {
                self.attach_ducklake_once(conn, scope, true)
            }
            Err(error) => Err(error),
        }
    }

    fn attach_ducklake_once(
        &self,
        conn: &Connection,
        scope: &PhysicalScope,
        create_if_not_exists: bool,
    ) -> Result<()> {
        prepare_local_ducklake_paths(scope)?;
        let options = ducklake_attach_options_for_scope(
            scope,
            create_if_not_exists,
            self.config.ducklake.data_inlining_row_limit,
        );
        let sql = render_attach_catalog_sql(scope, &options);
        match conn.execute_batch(&sql) {
            Ok(()) => {}
            Err(err) => {
                let message = err.to_string();
                if catalog_is_attached(conn, scope.attach_alias()) {
                    return Ok(());
                }
                if message.to_lowercase().contains("already exists")
                    || (message.contains("ducklake_metadata")
                        && !message.contains("does not exist"))
                {
                    std::thread::sleep(std::time::Duration::from_millis(50));
                    match conn.execute_batch(&sql) {
                        Ok(()) => {}
                        Err(_retry_err) if catalog_is_attached(conn, scope.attach_alias()) => {
                            return Ok(());
                        }
                        Err(retry_err) => {
                            return Err(anyhow::anyhow!(
                                "DuckLake attach failed after retry: {retry_err} (first: {message})"
                            ));
                        }
                    }
                } else if message.contains("__ducklake_metadata_")
                    && message.contains("does not exist")
                {
                    // Keep full scope identity (METADATA_SCHEMA / META_SCHEMA). A
                    // DATA_PATH-only fallback attaches the default catalog while
                    // callers still qualify as alias.schema.table → empty probes
                    // and "table does not exist" on every shared/non-main scope.
                    let fallback_options = ducklake_attach_options_for_scope(
                        scope,
                        false,
                        self.config.ducklake.data_inlining_row_limit,
                    );
                    let fallback_sql = render_attach_catalog_sql(scope, &fallback_options);
                    conn.execute_batch(&fallback_sql).map_err(|fallback_err| {
                        anyhow::anyhow!("DuckDB ATTACH failed: {fallback_err}")
                    })?;
                } else {
                    return Err(anyhow::anyhow!("DuckDB ATTACH failed: {err}"));
                }
            }
        }

        Ok(())
    }
}

fn ducklake_catalog_is_missing(message: &str) -> bool {
    let message = message.to_lowercase();
    message.contains("existing ducklake") && message.contains("does not exist")
}

/// Open in-memory DuckDB with thread/memory caps applied at database create
/// time. `SET threads` after INSTALL/LOAD does not fully shrink an nproc-wide
/// TaskScheduler (self-mon inventory spiked to ~40 Running threads / ~5 cores).
fn open_in_memory_capped(params: &DuckDbInitParams<'_>) -> Result<Connection> {
    let config = duckdb::Config::default()
        .threads(params.threads)?
        .max_memory(params.memory_limit)?;
    let config = if params.bundled_sqlite_extension_dir().is_some() {
        config.with("autoinstall_known_extensions", "false")?
    } else {
        config.allow_unsigned_extensions()?
    };
    Connection::open_in_memory_with_flags(config)
        .map_err(|e| anyhow::anyhow!("DuckDB open failed: {e}"))
}

fn catalog_driver_for_scope(scope: &PhysicalScope) -> CatalogDriver {
    if scope.is_sqlite_catalog() {
        CatalogDriver::Sqlite
    } else {
        CatalogDriver::Postgres
    }
}

fn ducklake_attach_target(scope: &PhysicalScope) -> String {
    match scope.catalog_target() {
        CatalogAttachTarget::Sqlite { db_path } => format!("ducklake:sqlite:{db_path}"),
        CatalogAttachTarget::Postgres { dsn, .. } => format!("ducklake:postgres:{dsn}"),
    }
}

fn render_attach_catalog_sql(scope: &PhysicalScope, options: &[String]) -> String {
    ATTACH_CATALOG_SQL
        .replace(
            "{{attach_target}}",
            &escape_sql_literal(&ducklake_attach_target(scope)),
        )
        .replace("{{alias}}", scope.attach_alias())
        .replace("{{options}}", &options.join(", "))
}

/// ATTACH options from an opaque scope + inlining policy.
pub(crate) fn ducklake_attach_options_for_scope(
    scope: &PhysicalScope,
    create_if_not_exists: bool,
    data_inlining_row_limit: Option<u64>,
) -> Vec<String> {
    let warehouse_uri = crate::config::extract_local_warehouse_path(scope.warehouse_uri())
        .unwrap_or(scope.warehouse_uri());
    let mut options = vec![format!("DATA_PATH '{}'", escape_sql_literal(warehouse_uri))];
    options.push(format!(
        "CREATE_IF_NOT_EXISTS {}",
        if create_if_not_exists {
            "true"
        } else {
            "false"
        }
    ));
    match scope.catalog_target() {
        CatalogAttachTarget::Postgres { schema, .. } => {
            let schema = escape_sql_literal(schema);
            options.push(format!("METADATA_SCHEMA '{}'", schema));
            options.push(format!("META_SCHEMA '{}'", schema));
        }
        CatalogAttachTarget::Sqlite { .. } => {
            options.push("META_JOURNAL_MODE 'WAL'".to_string());
            options.push("META_BUSY_TIMEOUT 5000".to_string());
        }
    }
    if let Some(limit) = data_inlining_row_limit {
        options.push(format!("DATA_INLINING_ROW_LIMIT {}", limit));
    }
    options
}

/// Ensure local filesystem paths exist before ATTACH.
///
/// Local warehouse paths (`file://` or plain paths) and SQLite catalog parent directories
/// must exist before ATTACH.
pub(crate) fn prepare_local_ducklake_paths(scope: &PhysicalScope) -> Result<()> {
    if let CatalogAttachTarget::Sqlite { db_path } = scope.catalog_target() {
        if let Some(parent) = Path::new(db_path)
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
        {
            std::fs::create_dir_all(parent)?;
        }
    }
    if let Some(local_dir) = crate::config::extract_local_warehouse_path(scope.warehouse_uri()) {
        std::fs::create_dir_all(local_dir)?;
    }
    Ok(())
}

/// Fully qualified DuckLake table name used for CREATE / INSERT.
pub(crate) fn ducklake_qualified_table_name(scope: &PhysicalScope, bare_table: &str) -> String {
    scope.qualified_table(bare_table)
}

/// Opaque DuckDB session returned by catalog attach helpers.
pub type AttachedSession = duckdb::Connection;

/// Open an attached DuckDB session for the configured DuckLake POJO identity.
///
/// Public façade for integration/ops — does not expose [`PhysicalScope`].
pub fn open_attached_from_config(
    config: &crate::config::DuckLakeConfig,
    data_inlining_row_limit: Option<u64>,
) -> AttachedSession {
    open_attached_connection(
        &PhysicalScope::from_ducklake(config),
        data_inlining_row_limit,
        Some(&config.extension_path),
        false,
    )
}

/// Attach an existing DuckLake catalog with `AUTOMATIC_MIGRATION true` so
/// DuckLake upgrades its metadata catalog tables (e.g. `1.0` -> `1.1`) in place.
pub fn migrate_ducklake_catalog_from_config(
    config: &crate::config::DuckLakeConfig,
) -> AttachedSession {
    open_attached_connection(
        &PhysicalScope::from_ducklake(config),
        config.data_inlining_row_limit,
        Some(&config.extension_path),
        true,
    )
}

/// Open an attached DuckDB session for explicit warehouse path/schema identity.
///
/// Public façade for isolation checks — does not expose [`PhysicalScope`].
pub fn open_attached_from_warehouse(
    metadata_path: impl Into<String>,
    data_path: impl Into<String>,
    metadata_schema: impl Into<String>,
    catalog_alias: impl Into<String>,
    data_inlining_row_limit: Option<u64>,
) -> AttachedSession {
    let default_ext = crate::config::DuckLakeConfig::default().extension_path;
    open_attached_connection(
        &PhysicalScope::new(metadata_path, data_path, catalog_alias, metadata_schema),
        data_inlining_row_limit,
        Some(&default_ext),
        false,
    )
}

/// Test/ops helper: in-memory DuckDB with extensions loaded, catalog attached, and
/// schema selected so callers can use bare table names.
pub(crate) fn open_attached_connection(
    scope: &PhysicalScope,
    data_inlining_row_limit: Option<u64>,
    extension_path: Option<&str>,
    automatic_migration: bool,
) -> AttachedSession {
    let mut init_params = DuckDbInitParams::session(QUERY_DUCKDB_THREADS, "512MB")
        .with_catalog_driver(catalog_driver_for_scope(scope));
    init_params.ducklake_extension_path = extension_path.map(Path::new);
    let connection = open_in_memory_capped(&init_params).expect("duckdb");
    apply_duckdb_init(&connection, &init_params).expect("DuckDB init");
    prepare_local_ducklake_paths(scope).expect("prepare local paths");
    let warehouse = scope.warehouse_uri();
    if warehouse.contains("://") {
        let mut config = crate::config::Config::default();
        if std::env::var("AWS_ACCESS_KEY_ID").is_ok() {
            config.object_store.endpoint = Some(
                std::env::var("AWS_S3_ENDPOINT")
                    .unwrap_or_else(|_| "http://localhost:9000".to_string()),
            );
        }
        configure_object_store(&connection, &config, warehouse).expect("object store");
    }
    let opts = ducklake_attach_options_for_scope(scope, false, data_inlining_row_limit);
    let mut opts: Vec<String> = opts
        .into_iter()
        .filter(|o| !o.starts_with("CREATE_IF_NOT_EXISTS"))
        .collect();
    if automatic_migration {
        opts.push("AUTOMATIC_MIGRATION true".to_string());
    }
    if scope.is_sqlite_catalog() {
        let create_opts: Vec<String> = opts
            .iter()
            .cloned()
            .chain(std::iter::once("CREATE_IF_NOT_EXISTS true".to_string()))
            .collect();
        if let Err(_err) = connection.execute_batch(&render_attach_catalog_sql(scope, &opts)) {
            connection
                .execute_batch(&render_attach_catalog_sql(scope, &create_opts))
                .expect("sqlite ducklake session");
        }
    } else {
        connection
            .execute_batch(&render_attach_catalog_sql(scope, &opts))
            .expect("attach");
    }
    let alias = scope.attach_alias();
    let schema = scope.pg_namespace();
    if !scope.is_sqlite_catalog() {
        connection
            .execute_batch(&format!("CREATE SCHEMA IF NOT EXISTS {alias}.{schema};"))
            .expect("create schema");
    }
    connection
        .execute_batch(&format!("USE {alias}.{schema};"))
        .expect("use schema");
    connection
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::ducklake::physical_scope::{
        DuckLakeAccess, PhysicalScope, WorkspaceBinding, WorkspaceScopeMode,
    };

    #[test]
    fn query_resource_caps_pin_single_thread() {
        let mut config = Config::default();
        // Unit tests do not require community cache_httpfs.
        config.query.cache_dir = None;
        let scope = PhysicalScope::from_ducklake(&config.ducklake);
        let access = DuckLakeAccess::Workspace(
            WorkspaceBinding::new("query-test", scope, WorkspaceScopeMode::Isolated)
                .expect("binding"),
        );
        let conn = DuckLakeSessionFactory::new(&config)
            .open(&access, DuckLakeSessionKind::Query)
            .expect("duckdb");
        let threads: i64 = conn
            .query_row("SELECT current_setting('threads')", [], |row| row.get(0))
            .expect("threads setting");
        assert_eq!(threads, QUERY_DUCKDB_THREADS);
    }

    #[test]
    fn session_factory_opens_all_resource_profiles() {
        let mut config = Config::default();
        config.query.cache_dir = None;
        let access = DuckLakeAccess::Physical(PhysicalScope::from_ducklake(&config.ducklake));
        for (kind, expected_threads, expected_memory) in [
            (
                DuckLakeSessionKind::Query,
                QUERY_DUCKDB_THREADS,
                "488.2 MiB",
            ),
            (
                DuckLakeSessionKind::Writer,
                WRITER_DUCKDB_THREADS,
                "953.6 MiB",
            ),
            (
                DuckLakeSessionKind::Maintenance,
                COMPACTION_DUCKDB_THREADS,
                "1.8 GiB",
            ),
        ] {
            let conn = DuckLakeSessionFactory::new(&config)
                .open(&access, kind)
                .expect("session profile");
            let threads: i64 = conn
                .query_row("SELECT current_setting('threads')", [], |row| row.get(0))
                .expect("threads setting");
            assert_eq!(threads, expected_threads);
            let memory: String = conn
                .query_row("SELECT current_setting('memory_limit')", [], |row| {
                    row.get(0)
                })
                .expect("memory setting");
            assert_eq!(memory, expected_memory, "memory cap for {kind:?}");
        }
    }

    #[test]
    fn maintenance_memory_cap_exceeds_writer_for_compaction() {
        const {
            assert!(
                COMPACTION_DUCKDB_THREADS >= WRITER_DUCKDB_THREADS,
                "compaction must not be thinner than writers"
            );
        }
        assert_ne!(COMPACTION_DUCKDB_MEMORY, WRITER_DUCKDB_MEMORY);
        assert!(
            COMPACTION_DUCKDB_MEMORY.ends_with("GB"),
            "merge of metric_series OOM'd at writer 512MB"
        );
    }

    #[test]
    fn object_store_ducklake_connection_installs_gcs_secret() {
        let prev_id = std::env::var("GCS_HMAC_ACCESS_KEY_ID").ok();
        let prev_secret = std::env::var("GCS_HMAC_SECRET").ok();
        std::env::set_var("GCS_HMAC_ACCESS_KEY_ID", "attach-test-key");
        std::env::set_var("GCS_HMAC_SECRET", "attach-test-secret");

        let mut config = Config::default();
        config.query.cache_dir = None;
        config.ducklake.data_path = "gs://softprobe-test/ducklake/".to_string();
        let access = DuckLakeAccess::Physical(PhysicalScope::from_ducklake(&config.ducklake));
        let result = DuckLakeSessionFactory::new(&config).open(&access, DuckLakeSessionKind::Query);

        match prev_id {
            Some(v) => std::env::set_var("GCS_HMAC_ACCESS_KEY_ID", v),
            None => std::env::remove_var("GCS_HMAC_ACCESS_KEY_ID"),
        }
        match prev_secret {
            Some(v) => std::env::set_var("GCS_HMAC_SECRET", v),
            None => std::env::remove_var("GCS_HMAC_SECRET"),
        }

        let conn = result.expect("open query session");
        let n: i64 = conn
            .query_row(
                "SELECT count(*) FROM duckdb_secrets() WHERE name = 'gcs_hmac'",
                [],
                |row| row.get(0),
            )
            .expect("duckdb_secrets");
        assert_eq!(n, 1, "gs:// paths require a GCS secret before Parquet I/O");
    }

    #[test]
    fn object_store_ducklake_connection_sets_s3_endpoint() {
        let prev_id = std::env::var("AWS_ACCESS_KEY_ID").ok();
        let prev_secret = std::env::var("AWS_SECRET_ACCESS_KEY").ok();
        std::env::set_var("AWS_ACCESS_KEY_ID", "minioadmin");
        std::env::set_var("AWS_SECRET_ACCESS_KEY", "minioadmin");

        let mut config = Config::default();
        config.query.cache_dir = None;
        config.object_store.endpoint = Some("http://localhost:9000".to_string());
        config.object_store.region = "us-east-1".to_string();
        config.ducklake.data_path = "s3://warehouse/ducklake/".to_string();
        let access = DuckLakeAccess::Physical(PhysicalScope::from_ducklake(&config.ducklake));
        let result = DuckLakeSessionFactory::new(&config).open(&access, DuckLakeSessionKind::Query);

        match prev_id {
            Some(v) => std::env::set_var("AWS_ACCESS_KEY_ID", v),
            None => std::env::remove_var("AWS_ACCESS_KEY_ID"),
        }
        match prev_secret {
            Some(v) => std::env::set_var("AWS_SECRET_ACCESS_KEY", v),
            None => std::env::remove_var("AWS_SECRET_ACCESS_KEY"),
        }

        let conn = result.expect("open query session");
        let endpoint: String = conn
            .query_row("SELECT current_setting('s3_endpoint')", [], |row| {
                row.get(0)
            })
            .expect("s3_endpoint");
        assert!(
            endpoint.contains("localhost:9000"),
            "expected minio endpoint, got {endpoint}"
        );
    }

    #[test]
    fn session_factory_opens_and_attaches_catalog() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let suffix = uuid::Uuid::new_v4().to_string().replace('-', "_");
        let mut config = Config::default();
        config.query.cache_dir = None;
        config.ducklake.metadata_schema = format!("thelake_attach_{suffix}");
        config.ducklake.data_path = dir.path().join("data").to_string_lossy().into_owned();

        let access = DuckLakeAccess::Physical(PhysicalScope::from_ducklake(&config.ducklake));
        let factory = DuckLakeSessionFactory::new(&config);
        let conn = factory
            .open(&access, DuckLakeSessionKind::Query)
            .expect("open session");
        factory.attach(&conn, &access).expect("attach catalog");
        assert!(catalog_is_attached(&conn, "softprobe"));
        let retry_count: i64 = conn
            .query_row(
                "SELECT current_setting('ducklake_max_retry_count')",
                [],
                |row| row.get(0),
            )
            .expect("retry setting");
        assert_eq!(retry_count, 10);
        let retry_backoff: f64 = conn
            .query_row(
                "SELECT current_setting('ducklake_retry_backoff')",
                [],
                |row| row.get(0),
            )
            .expect("retry backoff setting");
        assert_eq!(retry_backoff, 1.5);
        let retry_wait_ms: i64 = conn
            .query_row(
                "SELECT current_setting('ducklake_retry_wait_ms')",
                [],
                |row| row.get(0),
            )
            .expect("retry wait setting");
        assert_eq!(retry_wait_ms, 100);
    }

    #[test]
    fn session_factory_reports_attach_failure() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let suffix = uuid::Uuid::new_v4().to_string().replace('-', "_");
        let mut config = Config::default();
        config.query.cache_dir = None;
        config.ducklake.metadata_schema = format!("thelake_attach_fail_{suffix}");
        config.ducklake.data_path = dir.path().join("data").to_string_lossy().into_owned();
        config.ducklake.catalog_alias = "bad-alias".to_string();

        let access = DuckLakeAccess::Physical(PhysicalScope::from_ducklake(&config.ducklake));
        let factory = DuckLakeSessionFactory::new(&config);
        let conn = factory
            .open(&access, DuckLakeSessionKind::Query)
            .expect("open session");
        let error = factory
            .attach(&conn, &access)
            .expect_err("invalid catalog alias must fail attach");
        assert!(error.to_string().contains("ATTACH"));
    }

    #[test]
    fn sqlite_catalog_attaches_writes_and_persists_without_postgres() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let db_path = dir.path().join("nested").join("catalog.sqlite");
        let data_path = dir.path().join("data");
        let config = Config::local_sqlite(&db_path, &data_path);

        let scope = PhysicalScope::from_ducklake(&config.ducklake);
        assert!(scope.is_sqlite_catalog());
        let access = DuckLakeAccess::Physical(scope.clone());
        let factory = DuckLakeSessionFactory::new(&config);

        let writer = factory
            .open(&access, DuckLakeSessionKind::Writer)
            .expect("open sqlite writer");
        factory
            .attach(&writer, &access)
            .expect("attach sqlite writer");
        assert!(catalog_is_attached(&writer, "softprobe"));
        writer
            .execute_batch(&format!(
                "CREATE TABLE IF NOT EXISTS {} (id INTEGER, label VARCHAR); \
                 INSERT INTO {} VALUES (1, 'hello');",
                scope.qualified_table("items"),
                scope.qualified_table("items")
            ))
            .expect("write sqlite ducklake table");

        let reader = factory
            .open(&access, DuckLakeSessionKind::Query)
            .expect("open sqlite reader");
        factory
            .attach(&reader, &access)
            .expect("attach sqlite reader");
        let label: String = reader
            .query_row(
                &format!("SELECT label FROM {}", scope.qualified_table("items")),
                [],
                |row| row.get(0),
            )
            .expect("read sqlite ducklake table");
        assert_eq!(label, "hello");
    }
}
