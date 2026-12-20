use super::{DuckLakeAccess, PhysicalScope};
use crate::config::Config;
use crate::storage::duckdb::init::{apply_duckdb_init, DuckDbInitParams};
use anyhow::{Context, Result};
use duckdb::Connection;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};

use super::object_store::configure_object_store;
use super::util::escape_sql_literal;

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

pub(super) struct PostgresCatalogTx {
    cmd_tx: Option<std::sync::mpsc::Sender<PgTxCmd>>,
    worker: Option<std::thread::JoinHandle<()>>,
    finished: bool,
}

pub(super) type TelemetryPromotionSpecRow = (String, String, String, String);

enum PgTxCmd {
    TableExists {
        pg_schema: String,
        table_name: String,
        reply: std::sync::mpsc::Sender<Result<bool>>,
    },
    ReadMarker {
        pg_schema: String,
        key: String,
        reply: std::sync::mpsc::Sender<Result<Option<String>>>,
    },
    WriteMarker {
        pg_schema: String,
        key: String,
        value: String,
        reply: std::sync::mpsc::Sender<Result<()>>,
    },
    ListTelemetryPromotionSpecs {
        pg_schema: String,
        reply: std::sync::mpsc::Sender<Result<Vec<TelemetryPromotionSpecRow>>>,
    },
    Commit {
        reply: std::sync::mpsc::Sender<Result<()>>,
    },
    Rollback {
        reply: std::sync::mpsc::Sender<()>,
    },
}

fn build_postgres_config(dsn: &str) -> Result<tokio_postgres::Config> {
    let trimmed = dsn.trim();
    let bare = trimmed.strip_prefix("postgres:").unwrap_or(trimmed);
    if bare.starts_with("postgres://") || bare.starts_with("postgresql://") {
        bare.parse::<tokio_postgres::Config>()
            .context("parse postgres URL catalog DSN")
    } else {
        let mut cfg = tokio_postgres::Config::new();
        super::util::parse_postgres_kv_config(&mut cfg, bare)?;
        Ok(cfg)
    }
}

impl PostgresCatalogTx {
    /// Open a dedicated real PostgreSQL connection and `BEGIN` a transaction holding
    /// `pg_advisory_xact_lock(hashtextextended(scope.catalog_lock_key(), 0))` for the entire
    /// lifetime of the guard until explicit `commit()` or `rollback()` (R2 P0-03).
    pub(super) fn acquire(scope: &PhysicalScope) -> Result<Self> {
        let pg_cfg = build_postgres_config(scope.catalog_dsn())?;
        let lock_key = scope.catalog_lock_key();
        let (init_tx, init_rx) = std::sync::mpsc::channel::<Result<()>>();
        let (cmd_tx, cmd_rx) = std::sync::mpsc::channel::<PgTxCmd>();

        let worker = std::thread::Builder::new()
            .name("thelake-pg-catalog-tx".to_string())
            .spawn(move || {
                let rt = match tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                {
                    Ok(rt) => rt,
                    Err(err) => {
                        let _ = init_tx
                            .send(Err(anyhow::anyhow!("build postgres tx runtime: {err}")));
                        return;
                    }
                };
                rt.block_on(async move {
                    let (mut client, connection) = match pg_cfg.connect(tokio_postgres::NoTls).await
                    {
                        Ok(pair) => pair,
                        Err(err) => {
                            let _ = init_tx.send(Err(anyhow::anyhow!(
                                "connect Postgres for catalog lock transaction failed: {err}"
                            )));
                            return;
                        }
                    };
                    let conn_task = tokio::spawn(async move {
                        let _ = connection.await;
                    });
                    let tx = match client.transaction().await {
                        Ok(tx) => tx,
                        Err(err) => {
                            let _ = init_tx.send(Err(anyhow::anyhow!(
                                "BEGIN Postgres catalog lock transaction failed: {err}"
                            )));
                            conn_task.abort();
                            return;
                        }
                    };
                    if let Err(err) = tx
                        .execute(crate::sql::ducklake::pg_lock_acquire_sql(), &[&lock_key])
                        .await
                    {
                        let _ = tx.rollback().await;
                        let _ = init_tx.send(Err(anyhow::anyhow!(
                            "acquire pg_advisory_xact_lock failed: {err}"
                        )));
                        conn_task.abort();
                        return;
                    }
                    if init_tx.send(Ok(())).is_err() {
                        let _ = tx.rollback().await;
                        conn_task.abort();
                        return;
                    }

                    let mut tx = Some(tx);
                    while let Ok(cmd) = cmd_rx.recv() {
                        match cmd {
                            PgTxCmd::TableExists {
                                pg_schema,
                                table_name,
                                reply,
                            } => {
                                let res = tx
                                    .as_ref()
                                    .expect("active tx")
                                    .query_one(
                                        crate::sql::ducklake::pg_table_exists_sql(),
                                        &[&pg_schema, &table_name],
                                    )
                                    .await
                                    .map(|row| row.get::<_, bool>(0))
                                    .map_err(|err| {
                                        anyhow::anyhow!(
                                            "check Postgres table {pg_schema}.{table_name}: {}",
                                            format_pg_error(&err)
                                        )
                                    });
                                let _ = reply.send(res);
                            }
                            PgTxCmd::ReadMarker {
                                pg_schema,
                                key,
                                reply,
                            } => {
                                let sql =
                                    crate::sql::ducklake::catalog_metadata_read_sql(&pg_schema);
                                let res = tx
                                    .as_ref()
                                    .expect("active tx")
                                    .query_opt(&sql, &[&key])
                                    .await
                                    .map(|opt| opt.map(|row| row.get::<_, String>(0)))
                                    .map_err(|err| {
                                        anyhow::anyhow!(
                                            "read catalog schema marker in '{pg_schema}': {}",
                                            format_pg_error(&err)
                                        )
                                    });
                                let _ = reply.send(res);
                            }
                            PgTxCmd::WriteMarker {
                                pg_schema,
                                key,
                                value,
                                reply,
                            } => {
                                let ensure_schema =
                                    crate::sql::ducklake::catalog_metadata_ensure_schema_sql(
                                        &pg_schema,
                                    );
                                let ensure_table =
                                    crate::sql::ducklake::catalog_metadata_ensure_table_sql(
                                        &pg_schema,
                                    );
                                let upsert =
                                    crate::sql::ducklake::catalog_metadata_upsert_sql(&pg_schema);
                                let tx_ref = tx.as_ref().expect("active tx");
                                let res = async {
                                    tx_ref.execute(&ensure_schema, &[]).await?;
                                    tx_ref.execute(&ensure_table, &[]).await?;
                                    tx_ref.execute(&upsert, &[&key, &value]).await?;
                                    Ok::<(), tokio_postgres::Error>(())
                                }
                                .await
                                .map_err(|err| {
                                    anyhow::anyhow!(
                                        "persist catalog schema marker {key}={value} in '{pg_schema}': {}",
                                        format_pg_error(&err)
                                    )
                                });
                                let _ = reply.send(res);
                            }
                            PgTxCmd::ListTelemetryPromotionSpecs { pg_schema, reply } => {
                                let sql = crate::sql::ducklake::promotion_specs_all_telemetry_sql(
                                    &pg_schema,
                                );
                                let res = tx
                                    .as_ref()
                                    .expect("active tx")
                                    .query(&sql, &[])
                                    .await
                                    .map(|rows| {
                                        rows.into_iter()
                                            .map(|row| {
                                                (
                                                    row.get::<_, String>(0),
                                                    row.get::<_, String>(1),
                                                    row.get::<_, String>(2),
                                                    row.get::<_, String>(3),
                                                )
                                            })
                                            .collect::<Vec<_>>()
                                    })
                                    .map_err(|err| {
                                        anyhow::anyhow!(
                                            "query promotion_specs in '{pg_schema}': {}",
                                            format_pg_error(&err)
                                        )
                                    });
                                let _ = reply.send(res);
                            }
                            PgTxCmd::Commit { reply } => {
                                let res = match tx.take() {
                                    Some(active_tx) => active_tx.commit().await.map_err(|err| {
                                        anyhow::anyhow!(
                                            "DuckLake Postgres catalog transaction COMMIT failed: {}",
                                            format_pg_error(&err)
                                        )
                                    }),
                                    None => Ok(()),
                                };
                                let _ = reply.send(res);
                                break;
                            }
                            PgTxCmd::Rollback { reply } => {
                                if let Some(active_tx) = tx.take() {
                                    let _ = active_tx.rollback().await;
                                }
                                let _ = reply.send(());
                                break;
                            }
                        }
                    }
                    if let Some(active_tx) = tx.take() {
                        let _ = active_tx.rollback().await;
                    }
                    conn_task.abort();
                });
            })
            .context("spawn Postgres catalog lock thread")?;

        match init_rx.recv() {
            Ok(Ok(())) => Ok(Self {
                cmd_tx: Some(cmd_tx),
                worker: Some(worker),
                finished: false,
            }),
            Ok(Err(err)) => {
                let _ = worker.join();
                Err(err)
            }
            Err(_) => {
                let _ = worker.join();
                Err(anyhow::anyhow!(
                    "Postgres catalog lock worker exited unexpectedly during initialization"
                ))
            }
        }
    }

    pub(super) fn table_exists(&self, pg_schema: &str, table_name: &str) -> Result<bool> {
        let (reply, rx) = std::sync::mpsc::channel();
        self.send_cmd(PgTxCmd::TableExists {
            pg_schema: pg_schema.to_string(),
            table_name: table_name.to_string(),
            reply,
        })?;
        rx.recv()
            .map_err(|_| anyhow::anyhow!("Postgres catalog tx worker disconnected"))?
    }

    pub(super) fn read_marker(&self, pg_schema: &str, key: &str) -> Result<Option<String>> {
        let (reply, rx) = std::sync::mpsc::channel();
        self.send_cmd(PgTxCmd::ReadMarker {
            pg_schema: pg_schema.to_string(),
            key: key.to_string(),
            reply,
        })?;
        rx.recv()
            .map_err(|_| anyhow::anyhow!("Postgres catalog tx worker disconnected"))?
    }

    pub(super) fn write_marker(&self, pg_schema: &str, key: &str, value: &str) -> Result<()> {
        let (reply, rx) = std::sync::mpsc::channel();
        self.send_cmd(PgTxCmd::WriteMarker {
            pg_schema: pg_schema.to_string(),
            key: key.to_string(),
            value: value.to_string(),
            reply,
        })?;
        rx.recv()
            .map_err(|_| anyhow::anyhow!("Postgres catalog tx worker disconnected"))?
    }

    pub(super) fn list_telemetry_promotion_specs(
        &self,
        pg_schema: &str,
    ) -> Result<Vec<TelemetryPromotionSpecRow>> {
        let (reply, rx) = std::sync::mpsc::channel();
        self.send_cmd(PgTxCmd::ListTelemetryPromotionSpecs {
            pg_schema: pg_schema.to_string(),
            reply,
        })?;
        rx.recv()
            .map_err(|_| anyhow::anyhow!("Postgres catalog tx worker disconnected"))?
    }

    fn send_cmd(&self, cmd: PgTxCmd) -> Result<()> {
        self.cmd_tx
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("Postgres catalog tx already finished"))?
            .send(cmd)
            .map_err(|_| anyhow::anyhow!("Postgres catalog tx worker disconnected"))
    }

    pub(super) fn commit(mut self) -> Result<()> {
        self.finished = true;
        let (reply, rx) = std::sync::mpsc::channel();
        let send_res = self
            .cmd_tx
            .take()
            .ok_or_else(|| anyhow::anyhow!("Postgres catalog tx already finished"))?
            .send(PgTxCmd::Commit { reply });
        let commit_res = match send_res {
            Ok(()) => rx
                .recv()
                .map_err(|_| anyhow::anyhow!("Postgres catalog tx worker closed during COMMIT"))?,
            Err(_) => Err(anyhow::anyhow!(
                "Postgres catalog tx worker disconnected before COMMIT"
            )),
        };
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
        commit_res
    }

    pub(super) fn rollback(&mut self) {
        if self.finished {
            return;
        }
        self.finished = true;
        if let Some(tx) = self.cmd_tx.take() {
            let (reply, rx) = std::sync::mpsc::channel();
            if tx.send(PgTxCmd::Rollback { reply }).is_ok() {
                let _ = rx.recv();
            }
        }
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

impl Drop for PostgresCatalogTx {
    fn drop(&mut self) {
        self.rollback();
    }
}

fn format_pg_error(err: &tokio_postgres::Error) -> String {
    if let Some(db) = err.as_db_error() {
        format!("{}: {}", db.code().code(), db.message())
    } else {
        err.to_string()
    }
}

/// Immediately delete the clean-catalog control marker on an autocommit Postgres connection
/// (invoked ONLY while `PostgresCatalogTx` already holds the catalog advisory lock during
/// destructive dev reset, BEFORE dropping DuckLake tables, so an aborted reset cannot leave a
/// stale marker behind after rolling back `pg_tx`).
pub(super) fn delete_catalog_schema_marker_immediately(
    scope: &PhysicalScope,
    key: &str,
) -> Result<()> {
    let pg_cfg = build_postgres_config(scope.catalog_dsn())?;
    let pg_schema = scope.pg_namespace().to_string();
    let key = key.to_string();
    std::thread::spawn(move || -> Result<()> {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .context("build marker-delete runtime")?;
        rt.block_on(async move {
            let (client, connection) = pg_cfg
                .connect(tokio_postgres::NoTls)
                .await
                .context("connect Postgres to clear schema marker")?;
            let driver = tokio::spawn(async move {
                let _ = connection.await;
            });
            let exists: bool = client
                .query_one(
                    crate::sql::ducklake::pg_table_exists_sql(),
                    &[&pg_schema, &"softprobe_catalog_metadata"],
                )
                .await
                .map(|row| row.get(0))
                .context("check softprobe_catalog_metadata existence")?;
            if exists {
                let sql = crate::sql::ducklake::catalog_metadata_delete_sql(&pg_schema);
                client
                    .execute(&sql, &[&key])
                    .await
                    .context("delete catalog schema marker")?;
            }
            driver.abort();
            Ok(())
        })
    })
    .join()
    .map_err(|_| anyhow::anyhow!("marker-delete thread panicked"))?
}

pub(super) fn with_scope_ddl_lock<T>(
    scope: &PhysicalScope,
    mut f: impl FnMut(&mut PostgresCatalogTx) -> Result<T>,
) -> Result<T> {
    let lock = attach_lock(scope);
    let _guard = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    let mut attempt = 0u8;
    loop {
        let mut pg_tx = PostgresCatalogTx::acquire(scope)?;
        match f(&mut pg_tx) {
            Ok(value) => {
                pg_tx.commit()?;
                return Ok(value);
            }
            Err(err) if attempt < 3 && err.to_string().contains("Transaction conflict") => {
                pg_tx.rollback();
                attempt += 1;
                std::thread::sleep(std::time::Duration::from_millis(50));
            }
            Err(err) => {
                pg_tx.rollback();
                return Err(err);
            }
        }
    }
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
        let conn = open_in_memory_capped(threads, memory_limit).context("DuckDB open failed")?;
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
        // Normal runtime path: hold a genuine dedicated PostgreSQL transaction + advisory lock
        // keyed by the physical catalog namespace for the entire attach operation.
        let mut pg_tx = PostgresCatalogTx::acquire(scope)?;
        // DuckLake's default ATTACH mode initializes a catalog when it is
        // missing. That initialization is not idempotent across independent
        // DuckDB connections: a second connection can race or re-enter the
        // CREATE TABLE path and report `ducklake_metadata already exists`.
        // Connect to an existing catalog first; only a genuinely missing
        // catalog is allowed to take the creation path.
        let attach_res = match self.attach_ducklake_once(conn, scope, false) {
            Ok(()) => Ok(()),
            Err(existing_error) if ducklake_catalog_is_missing(&existing_error.to_string()) => {
                self.attach_ducklake_once(conn, scope, true)
            }
            Err(error) => Err(error),
        };
        match attach_res {
            Ok(()) => pg_tx.commit(),
            Err(error) => {
                pg_tx.rollback();
                Err(error)
            }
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
        let sql = format!(
            "ATTACH 'ducklake:postgres:{target}' AS {alias} ({opts});",
            target = escape_sql_literal(scope.catalog_dsn()),
            alias = scope.attach_alias(),
            opts = options.join(", ")
        );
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
                    let fallback_sql = format!(
                        "ATTACH 'ducklake:postgres:{target}' AS {alias} ({opts});",
                        target = escape_sql_literal(scope.catalog_dsn()),
                        alias = scope.attach_alias(),
                        opts = fallback_options.join(", ")
                    );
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
pub(crate) fn open_in_memory_capped(threads: i64, memory_limit: &str) -> Result<Connection> {
    let config = duckdb::Config::default()
        .threads(threads)?
        .max_memory(memory_limit)?
        .allow_unsigned_extensions()?;
    Connection::open_in_memory_with_flags(config)
        .map_err(|e| anyhow::anyhow!("DuckDB open failed: {e}"))
}

/// ATTACH options from an opaque scope + inlining policy.
pub(crate) fn ducklake_attach_options_for_scope(
    scope: &PhysicalScope,
    create_if_not_exists: bool,
    data_inlining_row_limit: Option<u64>,
) -> Vec<String> {
    let mut options = vec![format!(
        "DATA_PATH '{}'",
        escape_sql_literal(scope.warehouse_uri())
    )];
    options.push(format!(
        "CREATE_IF_NOT_EXISTS {}",
        if create_if_not_exists {
            "true"
        } else {
            "false"
        }
    ));
    let schema = escape_sql_literal(scope.pg_namespace());
    options.push(format!("METADATA_SCHEMA '{}'", schema));
    options.push(format!("META_SCHEMA '{}'", schema));
    if let Some(limit) = data_inlining_row_limit {
        options.push(format!("DATA_INLINING_ROW_LIMIT {}", limit));
    }
    options
}

/// Ensure local filesystem paths exist before ATTACH.
///
/// Local (non-URI) warehouse paths must exist so DuckLake can create files under them.
pub(crate) fn prepare_local_ducklake_paths(scope: &PhysicalScope) -> Result<()> {
    let data_path = scope.warehouse_uri();
    if !data_path.contains("://") {
        std::fs::create_dir_all(data_path)?;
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
    let connection = open_in_memory_capped(QUERY_DUCKDB_THREADS, "512MB").expect("duckdb");
    let mut init_params = DuckDbInitParams::session(QUERY_DUCKDB_THREADS, "512MB");
    init_params.ducklake_extension_path = extension_path.map(Path::new);
    apply_duckdb_init(&connection, &init_params).expect("DuckDB init");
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
    connection
        .execute_batch(&format!(
            "ATTACH 'ducklake:postgres:{}' AS {} ({});",
            escape_sql_literal(scope.catalog_dsn()),
            scope.attach_alias(),
            opts.join(", "),
        ))
        .expect("attach");
    let alias = scope.attach_alias();
    let schema = scope.pg_namespace();
    connection
        .execute_batch(&format!("CREATE SCHEMA IF NOT EXISTS {alias}.{schema};"))
        .expect("create schema");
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

    /// Codex R2 P0-03: Verify from an independent PostgreSQL backend that `with_scope_ddl_lock`
    /// holds a genuine `pg_advisory_xact_lock` keyed by `scope.catalog_lock_key()` across the
    /// entire callback and releases it upon commit/rollback!
    #[test]
    fn postgres_catalog_tx_holds_real_advisory_lock_across_callback_and_releases_on_finish() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let suffix = uuid::Uuid::new_v4().to_string().replace('-', "_");
        let mut config = Config::default();
        config.query.cache_dir = None;
        config.ducklake.metadata_schema = format!("thelake_tx_lock_{suffix}");
        config.ducklake.data_path = dir.path().join("data").to_string_lossy().into_owned();
        let scope = PhysicalScope::from_ducklake(&config.ducklake);
        let lock_key = scope.catalog_lock_key();
        let dsn = scope.catalog_dsn().to_string();

        let probe_try_lock = |dsn: &str, key: &str| -> bool {
            let cfg = build_postgres_config(dsn).expect("pg cfg");
            let key = key.to_string();
            std::thread::spawn(move || {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                rt.block_on(async move {
                    let (mut client, connection) =
                        cfg.connect(tokio_postgres::NoTls).await.expect("connect");
                    let driver = tokio::spawn(async move {
                        let _ = connection.await;
                    });
                    let tx = client.transaction().await.expect("begin probe tx");
                    let acquired: bool = tx
                        .query_one(
                            "SELECT pg_try_advisory_xact_lock(hashtextextended($1, 0))",
                            &[&key],
                        )
                        .await
                        .expect("try lock")
                        .get(0);
                    let _ = tx.rollback().await;
                    driver.abort();
                    acquired
                })
            })
            .join()
            .expect("probe join")
        };

        // Before acquiring: independent backend can acquire lock.
        assert!(probe_try_lock(&dsn, &lock_key));

        // While inside `with_scope_ddl_lock`: independent backend MUST see lock HELD (`false`)!
        with_scope_ddl_lock(&scope, |_pg_tx| {
            assert!(
                !probe_try_lock(&dsn, &lock_key),
                "independent PG backend acquired lock while PostgresCatalogTx was active!"
            );
            Ok(())
        })
        .expect("with_scope_ddl_lock");

        // After commit: independent backend can acquire lock again.
        assert!(probe_try_lock(&dsn, &lock_key));
    }

    /// Codex R3 P0-03: Two equivalent PostgreSQL DSNs with differently ordered connection
    /// parameters MUST produce the exact same database-local `catalog_lock_key()` and serialize on
    /// the exact same PostgreSQL `pg_advisory_xact_lock`!
    #[test]
    fn codex_r3_p0_03_equivalent_differently_ordered_dsns_share_same_advisory_lock() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let suffix = uuid::Uuid::new_v4().to_string().replace('-', "_");
        let schema = format!("thelake_dsn_order_{suffix}");
        let data_path = dir.path().join("data").to_string_lossy().into_owned();

        let dsn_a = "host=localhost port=5432 dbname=ducklake user=ducklake password=ducklake";
        let dsn_b = "password=ducklake user=ducklake dbname=ducklake port=5432 host=localhost";

        let scope_a = PhysicalScope::new(dsn_a, &data_path, "softprobe_a", &schema);
        let scope_b = PhysicalScope::new(dsn_b, &data_path, "softprobe_b", &schema);

        assert_eq!(
            scope_a.catalog_lock_key(),
            scope_b.catalog_lock_key(),
            "equivalent DSNs with different parameter order/alias MUST share one database-local lock key"
        );
        assert!(
            !scope_a.catalog_lock_key().contains("password")
                && !scope_a.catalog_lock_key().contains("localhost"),
            "catalog_lock_key must never embed raw DSN strings or credentials"
        );

        let try_lock_on_dsn = |dsn: &str, key: &str| -> bool {
            let cfg = build_postgres_config(dsn).expect("pg cfg");
            let key = key.to_string();
            std::thread::spawn(move || {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                rt.block_on(async move {
                    let (mut client, connection) =
                        cfg.connect(tokio_postgres::NoTls).await.expect("connect");
                    let driver = tokio::spawn(async move {
                        let _ = connection.await;
                    });
                    let tx = client.transaction().await.expect("begin tx");
                    let acquired: bool = tx
                        .query_one(
                            "SELECT pg_try_advisory_xact_lock(hashtextextended($1, 0))",
                            &[&key],
                        )
                        .await
                        .expect("try lock")
                        .get(0);
                    let _ = tx.rollback().await;
                    driver.abort();
                    acquired
                })
            })
            .join()
            .expect("join")
        };

        let key_b = scope_b.catalog_lock_key();
        assert!(try_lock_on_dsn(dsn_b, &key_b));
        with_scope_ddl_lock(&scope_a, |_pg_tx| {
            assert!(
                !try_lock_on_dsn(dsn_b, &key_b),
                "backend connecting with differently-ordered DSN MUST block on scope_a's advisory lock!"
            );
            Ok(())
        })
        .expect("with_scope_ddl_lock");
        assert!(try_lock_on_dsn(dsn_b, &key_b));
    }
}
