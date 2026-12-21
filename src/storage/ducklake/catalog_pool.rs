//! One attached DuckLake catalog and every DuckDB session that serves it.
//!
//! A [`CatalogPool`] owns private lanes sized from config for writer sessions,
//! query slots, maintenance, and session-summary reduction. Workspaces are
//! filters over the catalog, never owners of sessions. Query slots follow
//! [`SlotBinding`] so user SQL runs only after a slot serves the calling
//! workspace.

use super::{
    DuckLakeAccess, DuckLakeSessionFactory, DuckLakeSessionKind, DuckLakeWriter, PhysicalScope,
    WorkspaceScopeMode,
};
use crate::config::Config;
use crate::promotion::{BusinessTableManifest, TelemetryColumnsManifest};
use crate::roles::ThelakeRoleSet;
use crate::storage::duckdb::cache::{
    cache_httpfs_disabled_by_env, wrap_one, CacheSettings, WrapAttempt,
};
use anyhow::{anyhow, bail, Result};
use duckdb::{Connection, InterruptHandle};
use once_cell::sync::Lazy;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot, Notify, OwnedSemaphorePermit, Semaphore};
use tracing::{info, warn};

pub(crate) const QUERY_CANCELLED_MESSAGE: &str = "DuckDB query cancelled";

struct CancelTokenInner {
    cancelled: AtomicBool,
    done: AtomicBool,
    notify: Notify,
    active_interrupt: Mutex<Option<Arc<InterruptHandle>>>,
}

pub(crate) struct InterruptBindingGuard {
    inner: Arc<CancelTokenInner>,
}

impl Drop for InterruptBindingGuard {
    fn drop(&mut self) {
        *lock_ignoring_poison(&self.inner.active_interrupt) = None;
    }
}

/// Cooperative + DuckDB `InterruptHandle` cancellation token for one query execution.
#[derive(Clone)]
pub(crate) struct QueryCancelToken {
    inner: Arc<CancelTokenInner>,
}

impl QueryCancelToken {
    pub(crate) fn new() -> Self {
        Self {
            inner: Arc::new(CancelTokenInner {
                cancelled: AtomicBool::new(false),
                done: AtomicBool::new(false),
                notify: Notify::new(),
                active_interrupt: Mutex::new(None),
            }),
        }
    }

    pub(crate) fn is_cancelled(&self) -> bool {
        self.inner.cancelled.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub(crate) fn is_done(&self) -> bool {
        self.inner.done.load(Ordering::Acquire)
    }

    pub(crate) fn mark_done(&self) {
        self.inner.done.store(true, Ordering::Release);
    }

    pub(crate) async fn wait_cancelled(&self) {
        let notified = self.inner.notify.notified();
        if self.is_cancelled() {
            return;
        }
        notified.await;
    }

    pub(crate) fn bind_interrupt(
        &self,
        handle: Arc<InterruptHandle>,
    ) -> Result<InterruptBindingGuard> {
        let mut active = lock_ignoring_poison(&self.inner.active_interrupt);
        if self.is_cancelled() {
            return Err(anyhow!(QUERY_CANCELLED_MESSAGE));
        }
        *active = Some(handle);
        drop(active);
        if self.is_cancelled() {
            *lock_ignoring_poison(&self.inner.active_interrupt) = None;
            return Err(anyhow!(QUERY_CANCELLED_MESSAGE));
        }
        Ok(InterruptBindingGuard {
            inner: Arc::clone(&self.inner),
        })
    }

    pub(crate) fn cancel(&self) {
        if self.inner.cancelled.swap(true, Ordering::AcqRel) {
            return;
        }
        self.inner.notify.notify_waiters();
        let had_active_handle = {
            let active = lock_ignoring_poison(&self.inner.active_interrupt);
            if let Some(ref handle) = *active {
                handle.interrupt();
                true
            } else {
                false
            }
        };
        if had_active_handle && !self.inner.done.load(Ordering::Acquire) {
            if let Ok(rt) = tokio::runtime::Handle::try_current() {
                let inner = Arc::clone(&self.inner);
                rt.spawn(async move {
                    let mut delay = Duration::from_millis(5);
                    while !inner.done.load(Ordering::Acquire) {
                        tokio::time::sleep(delay).await;
                        if inner.done.load(Ordering::Acquire) {
                            break;
                        }
                        let active = lock_ignoring_poison(&inner.active_interrupt);
                        let Some(ref handle) = *active else {
                            break;
                        };
                        handle.interrupt();
                        delay = next_cancel_backoff_delay(delay);
                    }
                });
            }
        }
    }
}

fn next_cancel_backoff_delay(current: Duration) -> Duration {
    current.saturating_mul(2).min(Duration::from_millis(50))
}

struct MarkDoneOnDrop {
    token: Option<QueryCancelToken>,
}

impl MarkDoneOnDrop {
    fn new(token: QueryCancelToken) -> Self {
        Self { token: Some(token) }
    }

    fn take_into_worker(&mut self) -> Self {
        Self {
            token: self.token.take(),
        }
    }
}

impl Drop for MarkDoneOnDrop {
    fn drop(&mut self) {
        if let Some(ref token) = self.token {
            token.mark_done();
        }
    }
}

pub(crate) struct CancelOnDrop {
    token: QueryCancelToken,
    armed: bool,
}

impl CancelOnDrop {
    pub(crate) fn new(token: QueryCancelToken) -> Self {
        Self { token, armed: true }
    }

    pub(crate) fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if self.armed {
            self.token.cancel();
        }
    }
}

pub(crate) static CACHE_HTTPFS_CONFIG_WARNED: Lazy<AtomicBool> =
    Lazy::new(|| AtomicBool::new(false));

/// Bounded wait. Pool creation runs on a blocking thread and workspace builds
/// hold a per-scope lock across it, so a slot wedged inside ATTACH (a Postgres
/// host that completes the TCP handshake and then goes silent) must surface as
/// a failure instead of hanging startup.
const SLOT_READY_TIMEOUT: Duration = Duration::from_secs(30);
const WORKER_STOP_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_STALE_INLINED_RETRIES: usize = 5;

static STALE_INLINED_PG_COPY_RE: Lazy<regex::Regex> = Lazy::new(|| {
    regex::Regex::new(
        r#"(?i)\brelation\s+(?:"[^"]*"\.)?"(?:[^"]*\.)?ducklake_inlined_data_[0-9]+_[0-9]+"\s+does\s+not\s+exist\b"#,
    )
    .expect("valid PG stale inlined regex")
});
static STALE_INLINED_DUCKDB_CATALOG_RE: Lazy<regex::Regex> = Lazy::new(|| {
    regex::Regex::new(
        r#"(?i)\btable\s+with\s+name\s+["']?(?:[A-Za-z0-9_."']*\.)?ducklake_inlined_data_[0-9]+_[0-9]+["']?\s+does\s+not\s+exist\b"#,
    )
    .expect("valid DuckDB stale inlined regex")
});
static STALE_INLINED_SQLITE_CATALOG_RE: Lazy<regex::Regex> = Lazy::new(|| {
    regex::Regex::new(
        r#"(?i)\bno\s+such\s+table:\s*["']?(?:[A-Za-z0-9_."']*\.)?ducklake_inlined_data_[0-9]+_[0-9]+\b["']?"#,
    )
    .expect("valid SQLite stale inlined regex")
});

fn diagnostic_lines_before_sql_echo(message: &str) -> impl Iterator<Item = &str> {
    message
        .trim_start()
        .lines()
        .map(str::trim)
        .take_while(|line| {
            !line.starts_with("LINE ") && !line.starts_with("QUERY:") && !line.starts_with('^')
        })
}

/// Validate recognized DuckLake disappeared inlined-data table signatures on a `duckdb::Error`
/// message (shared by both writer and query recovery — R16 P1-01):
/// - First line starts with `Catalog Error: Failed to read inlined data from DuckLake` OR
///   `Invalid Error: Failed to read inlined data from DuckLake: Failed to prepare COPY`; AND
/// - A non-echoed diagnostic line explicitly associates a disappeared `ducklake_inlined_data_<n>_<n>`
///   relation (`relation "...ducklake_inlined_data_..." does not exist`, `Table with name ...
///   ducklake_inlined_data_... does not exist`, or `no such table: ...ducklake_inlined_data_...`).
pub(crate) fn is_stale_ducklake_inlined_data_message(message: &str) -> bool {
    let mut lines = diagnostic_lines_before_sql_echo(message);
    let Some(head) = lines.next() else {
        return false;
    };
    let is_catalog = head.starts_with("Catalog Error: Failed to read inlined data from DuckLake");
    let is_copy = head.starts_with(
        "Invalid Error: Failed to read inlined data from DuckLake: Failed to prepare COPY",
    );
    if !is_catalog && !is_copy {
        return false;
    }
    let line_has_missing_inlined_relation = |line: &str| {
        STALE_INLINED_PG_COPY_RE.is_match(line)
            || STALE_INLINED_DUCKDB_CATALOG_RE.is_match(line)
            || STALE_INLINED_SQLITE_CATALOG_RE.is_match(line)
    };
    if line_has_missing_inlined_relation(head) {
        return true;
    }
    lines.any(line_has_missing_inlined_relation)
}

/// Strictly typed `duckdb::Error`-only classifier for transient DuckLake stale-inlined-table
/// errors (shared by writer and query recovery — R16 P1-01).
///
/// Untyped `anyhow` strings, misleading context wrappers, permission errors, unrelated missing
/// tables, and deterministic inlined-reader failures NEVER match.
pub(crate) fn is_stale_ducklake_inlined_data_error(err: &anyhow::Error) -> bool {
    err.chain().any(|cause| {
        cause
            .downcast_ref::<duckdb::Error>()
            .is_some_and(|ddb| is_stale_ducklake_inlined_data_message(&ddb.to_string()))
    })
}

/// Context wrapper attached when `ROLLBACK;` itself fails after a transactional writer error:
/// preserves the original write failure as the underlying cause while signaling `CatalogPool`
/// to invalidate and rebuild the affected writer slot (R16 P2-02).
#[derive(Debug)]
pub(crate) struct RollbackInvalidatedSlot(pub(crate) String);

impl std::fmt::Display for RollbackInvalidatedSlot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

pub(crate) fn writer_conn_needs_rebuild(err: &anyhow::Error) -> bool {
    err.is::<RollbackInvalidatedSlot>()
        || is_stale_ducklake_inlined_data_error(err)
        || err.chain().any(|cause| {
            cause.downcast_ref::<duckdb::Error>().is_some_and(|ddb| {
                let msg = ddb.to_string();
                let head = msg.trim_start().lines().next().unwrap_or("");
                head.starts_with("FATAL Error") || head.starts_with("INTERNAL Error")
            })
        })
}

fn stale_inlined_retry_backoff(attempt: usize) -> Duration {
    Duration::from_millis(25u64.saturating_mul(1u64 << attempt.min(3)))
}

fn lock_ignoring_poison<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Manifests replayed after the dev reset drops the lake tables.
pub(crate) struct DevReset {
    pub(crate) telemetry: Vec<TelemetryColumnsManifest>,
    pub(crate) business: Vec<BusinessTableManifest>,
}

/// Which persistent DuckDB lanes a [`CatalogPool`] opens.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CatalogPoolLanes {
    pub(crate) writer_pool: bool,
    pub(crate) query_lane: bool,
    pub(crate) maintenance_lane: bool,
}

impl CatalogPoolLanes {
    pub(crate) fn all() -> Self {
        Self {
            writer_pool: true,
            query_lane: true,
            maintenance_lane: true,
        }
    }

    pub(crate) fn for_roles(roles: &ThelakeRoleSet) -> Self {
        Self {
            writer_pool: roles.has_ingest(),
            query_lane: roles.has_query(),
            maintenance_lane: roles.has_maintenance(),
        }
    }
}

pub(crate) struct CatalogPool {
    config: Config,
    access: DuckLakeAccess,
    mode: WorkspaceScopeMode,
    lanes: CatalogPoolLanes,
    writers: WriterPool,
    queries: QueryLane,
    maintenance: MaintenanceLane,
    session_summary: MaintenanceLane,
    warehouse_store: tokio::sync::OnceCell<super::direct_parquet::WarehouseStore>,
    direct_registrar: tokio::sync::OnceCell<super::direct_register::DirectCatalogRegistrar>,
}

impl CatalogPool {
    pub(crate) fn dev_reset_requested() -> bool {
        std::env::var("SPLAKE_RESET_DUCKLAKE").ok().as_deref() == Some("1")
    }

    /// Attach the catalog, run schema compatibility (and the dev reset when
    /// one is supplied) exactly once, then open all lanes.
    pub(crate) async fn open(
        config: &Config,
        scope: &PhysicalScope,
        reset: Option<DevReset>,
    ) -> Result<Arc<Self>> {
        Self::open_with_lanes(config, scope, reset, CatalogPoolLanes::all()).await
    }

    /// Open only the DuckDB lanes required by `lanes`.
    pub(crate) async fn open_with_lanes(
        config: &Config,
        scope: &PhysicalScope,
        reset: Option<DevReset>,
        lanes: CatalogPoolLanes,
    ) -> Result<Arc<Self>> {
        let config = config.clone();
        let scope = scope.clone();
        tokio::task::spawn_blocking(move || Self::open_blocking(&config, scope, reset, lanes))
            .await
            .map_err(|error| anyhow!("catalog pool open join: {error}"))?
    }

    fn open_blocking(
        config: &Config,
        scope: PhysicalScope,
        reset: Option<DevReset>,
        lanes: CatalogPoolLanes,
    ) -> Result<Arc<Self>> {
        let access = DuckLakeAccess::Physical(scope.clone());
        let mode = config.ducklake.workspace_scope_mode;
        let writers = if lanes.writer_pool || reset.is_some() {
            let opened = WriterPool::open(config, &access)?;
            if let Some(reset) = &reset {
                opened.with_conn_blocking(config, &access, |conn| {
                    DuckLakeWriter::reset_lake(conn, &scope, reset)
                })?;
                opened.clear_ready();
                for table_name in ["traces", "logs"] {
                    opened.mark_table_ready(table_name);
                }
            }
            opened.with_conn_retrying_stale_inlined_blocking(config, &access, |conn| {
                DuckLakeWriter::ensure_shared_schema(conn, &scope)
            })?;
            if lanes.writer_pool {
                opened
            } else {
                WriterPool::empty()
            }
        } else {
            // Even read-only/maintenance pools must fail closed on unupgraded existing catalogs.
            // Retry with a fresh catalog attachment ONLY on transient DuckLake stale-inlined-table
            // disappearance during concurrent startup maintenance flushes.
            let mut last_err = None;
            for attempt in 0..MAX_STALE_INLINED_RETRIES {
                let factory = DuckLakeSessionFactory::new(config);
                let preflight_conn = factory.open(&access, DuckLakeSessionKind::Maintenance)?;
                factory.attach(&preflight_conn, &access)?;
                match DuckLakeWriter::verify_existing_traces_preflight(&preflight_conn, &scope) {
                    Ok(()) => {
                        last_err = None;
                        break;
                    }
                    Err(err)
                        if is_stale_ducklake_inlined_data_error(&err)
                            && attempt + 1 < MAX_STALE_INLINED_RETRIES =>
                    {
                        tracing::warn!(
                            attempt = attempt + 1,
                            max_attempts = MAX_STALE_INLINED_RETRIES,
                            error = %err,
                            "DuckLake read-only startup preflight hit stale inlined-data table; reattaching fresh snapshot and retrying"
                        );
                        std::thread::sleep(stale_inlined_retry_backoff(attempt));
                        last_err = Some(err);
                    }
                    Err(err) => return Err(err),
                }
            }
            if let Some(err) = last_err {
                return Err(err);
            }
            WriterPool::empty()
        };
        let maintenance = if lanes.maintenance_lane {
            MaintenanceLane::open(config, &access)?
        } else {
            MaintenanceLane::empty()
        };
        let queries = if lanes.query_lane {
            QueryLane::open(config, &access, mode)?
        } else {
            QueryLane::empty()
        };
        info!(
            "DuckLake catalog pool opened (writer_slots={}, query_slots={}, maintenance_lane={})",
            writers.conns.len(),
            queries.workers.len(),
            lanes.maintenance_lane,
        );
        Ok(Arc::new(Self {
            config: config.clone(),
            access,
            mode,
            lanes,
            writers,
            queries,
            maintenance,
            session_summary: MaintenanceLane::empty(),
            warehouse_store: tokio::sync::OnceCell::new(),
            direct_registrar: tokio::sync::OnceCell::new(),
        }))
    }

    pub(crate) fn scope(&self) -> &PhysicalScope {
        self.access.physical_scope()
    }

    pub(crate) fn lanes(&self) -> CatalogPoolLanes {
        self.lanes
    }

    pub(crate) async fn probe_non_query_ready(self: &Arc<Self>, readiness_sql: &str) -> Result<()> {
        let sql = readiness_sql.to_owned();
        if self.lanes.writer_pool {
            self.with_writer(move |conn| {
                conn.execute_batch(&sql)?;
                Ok(())
            })
            .await?;
            return Ok(());
        }
        if self.lanes.maintenance_lane {
            // A worker-only pod has one maintenance DuckDB connection. Probe it
            // directly when idle, skip queuing when an open pass holds the
            // permit, and await reconnect only if the connection is closed.
            if let Ok(permit) = Arc::clone(&self.maintenance.permit).try_acquire_owned() {
                let pool = Arc::clone(self);
                return tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    let ((), _cold, _elapsed) = pool.maintenance.with_conn_cancellable_blocking(
                        &pool.config,
                        &pool.access,
                        None,
                        move |conn| {
                            conn.execute_batch(&sql)?;
                            Ok(())
                        },
                    )?;
                    Ok(())
                })
                .await
                .map_err(|error| anyhow!("DuckLake readiness probe join failed: {error}"))?;
            }
            if self.maintenance.is_open() {
                return Ok(());
            }
            self.with_maintenance(move |conn| {
                conn.execute_batch(&sql)?;
                Ok(())
            })
            .await?;
            return Ok(());
        }
        Ok(())
    }

    pub(crate) fn config(&self) -> &Config {
        &self.config
    }

    pub(super) async fn warehouse_store(&self) -> Result<&super::direct_parquet::WarehouseStore> {
        let data_path = self.scope().warehouse_uri().trim_end_matches('/');
        self.warehouse_store
            .get_or_try_init(|| async {
                super::direct_parquet::build_warehouse_store(&self.config, data_path)
            })
            .await
    }

    pub(super) async fn direct_registrar(
        &self,
    ) -> Result<&super::direct_register::DirectCatalogRegistrar> {
        self.direct_registrar
            .get_or_try_init(|| async {
                let pool_size = self.config.ducklake.writer_pool_size.max(4) * 2;
                super::direct_register::DirectCatalogRegistrar::from_metadata_path(
                    &self.config.ducklake.metadata_path,
                    pool_size,
                )
            })
            .await
    }

    pub(super) fn is_table_ready(&self, table_name: &str) -> bool {
        self.writers.is_table_ready(table_name)
    }

    pub(super) fn mark_table_ready(&self, table_name: &str) {
        self.writers.mark_table_ready(table_name);
    }

    pub(super) fn table_lock(&self, table_name: &str) -> Arc<tokio::sync::Mutex<()>> {
        self.writers.table_lock(table_name)
    }

    pub(crate) async fn with_writer<R: Send + 'static>(
        self: &Arc<Self>,
        f: impl FnOnce(&Connection) -> Result<R> + Send + 'static,
    ) -> Result<R> {
        if self.writers.conns.is_empty() {
            bail!("DuckLake writer pool is empty");
        }
        let permit = Arc::clone(&self.writers.permits)
            .acquire_owned()
            .await
            .map_err(|_| anyhow!("DuckLake writer pool closed"))?;
        let pool = Arc::clone(self);
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            pool.writers
                .with_conn_blocking(&pool.config, &pool.access, f)
        })
        .await
        .map_err(|error| anyhow!("DuckLake writer blocking task join failed: {error}"))?
    }

    /// Execute an idempotent writer operation (e.g. clean-catalog preflight, `ensure_table`,
    /// additive promotion `ALTER TABLE ... ADD COLUMN IF NOT EXISTS`) with bounded rebuild+retry
    /// strictly when DuckLake surfaces a transient stale-inlined-data error from concurrent
    /// maintenance flushes. All deterministic/fail-closed errors propagate immediately on attempt 0.
    pub(crate) async fn with_writer_retrying_stale_inlined<R: Send + 'static>(
        self: &Arc<Self>,
        f: impl Fn(&Connection) -> Result<R> + Send + 'static,
    ) -> Result<R> {
        if self.writers.conns.is_empty() {
            bail!("DuckLake writer pool is empty");
        }
        let permit = Arc::clone(&self.writers.permits)
            .acquire_owned()
            .await
            .map_err(|_| anyhow!("DuckLake writer pool closed"))?;
        let pool = Arc::clone(self);
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            pool.writers
                .with_conn_retrying_stale_inlined_blocking(&pool.config, &pool.access, f)
        })
        .await
        .map_err(|error| anyhow!("DuckLake writer blocking task join failed: {error}"))?
    }

    /// Run `job` on a query slot that serves `workspace_id`.
    ///
    /// Cancelling `cancel_token` interrupts an active DuckDB query on the slot
    /// or skips execution if the request is still queued before slot checkout.
    pub(crate) async fn with_query<R: Send + 'static>(
        &self,
        workspace_id: &str,
        cancel_token: QueryCancelToken,
        job: impl FnOnce(&mut QuerySlot, &QueryCaller, &QueryCancelToken) -> R + Send + 'static,
    ) -> Result<R> {
        if !self.lanes.query_lane {
            bail!("DuckLake query lane is disabled for this role");
        }
        let caller = match self.mode {
            WorkspaceScopeMode::Shared => QueryCaller::Workspace(workspace_id.to_string()),
            WorkspaceScopeMode::Isolated => QueryCaller::Catalog,
        };
        self.queries.run(caller, cancel_token, job).await
    }

    /// Returns `(result, cold_open, checkout_elapsed)`. On a catalog or
    /// connection failure the session is dropped so the next borrow reopens it.
    pub(crate) async fn with_maintenance<R: Send + 'static>(
        self: &Arc<Self>,
        f: impl FnOnce(&Connection) -> Result<R> + Send + 'static,
    ) -> Result<(R, bool, Duration)> {
        if !self.lanes.maintenance_lane {
            bail!("DuckLake maintenance lane is disabled for this role");
        }
        self.run_maintenance_lane(false, None, f).await
    }

    pub(crate) async fn with_session_summary_cancellable<R: Send + 'static>(
        self: &Arc<Self>,
        cancel_token: Option<QueryCancelToken>,
        f: impl FnOnce(&Connection) -> Result<R> + Send + 'static,
    ) -> Result<(R, bool, Duration)> {
        self.run_maintenance_lane(true, cancel_token, f).await
    }

    async fn run_maintenance_lane<R: Send + 'static>(
        self: &Arc<Self>,
        use_session_summary: bool,
        cancel_token: Option<QueryCancelToken>,
        f: impl FnOnce(&Connection) -> Result<R> + Send + 'static,
    ) -> Result<(R, bool, Duration)> {
        let token = cancel_token.unwrap_or_else(QueryCancelToken::new);
        let mut cancel_on_drop = CancelOnDrop::new(token.clone());
        let mut done_on_drop = MarkDoneOnDrop::new(token.clone());
        let lane = if use_session_summary {
            &self.session_summary
        } else {
            &self.maintenance
        };
        let queued_at = Instant::now();
        let permit = tokio::select! {
            biased;
            _ = token.wait_cancelled() => {
                return Err(anyhow!(QUERY_CANCELLED_MESSAGE));
            }
            res = Arc::clone(&lane.permit).acquire_owned() => {
                res.map_err(|_| anyhow!("DuckLake maintenance lane closed"))?
            }
        };
        if token.is_cancelled() {
            return Err(anyhow!(QUERY_CANCELLED_MESSAGE));
        }
        let wait_elapsed = queued_at.elapsed();
        let pool = Arc::clone(self);
        let worker_token = token.clone();
        let worker_done = done_on_drop.take_into_worker();
        let handle = tokio::task::spawn_blocking(move || {
            // Hold the lane permit inside the blocking closure so a cancelled
            // caller cannot hand the DuckDB connection to a next caller until
            // the interrupted C++ call unwinds.
            let _permit = permit;
            let _worker_done = worker_done;
            let lane = if use_session_summary {
                &pool.session_summary
            } else {
                &pool.maintenance
            };
            let (value, cold, checkout_elapsed) = lane.with_conn_cancellable_blocking(
                &pool.config,
                &pool.access,
                Some(&worker_token),
                f,
            )?;
            Ok((value, cold, wait_elapsed + checkout_elapsed))
        });
        let res = handle
            .await
            .map_err(|error| anyhow!("DuckLake maintenance blocking task join failed: {error}"))?;
        cancel_on_drop.disarm();
        res
    }

    /// Opened eager DuckDB sessions across writer, query, and maintenance lanes.
    pub(crate) fn session_count_for_test(&self) -> usize {
        self.writers.active_session_count()
            + self.queries.shared.sessions.load(Ordering::Relaxed)
            + usize::from(self.maintenance.is_open())
    }

    #[cfg(test)]
    pub(crate) fn writer_slot_generation_for_test(&self, index: usize) -> Option<u64> {
        self.writers
            .conns
            .get(index)
            .map(|slot| lock_ignoring_poison(slot).generation)
    }
}

impl Drop for CatalogPool {
    fn drop(&mut self) {
        // Extension connections must not outlive their threads while the
        // process or test binary exits: close every channel, then join.
        self.queries.stop_workers(true);
    }
}

pub(super) struct TableReadinessRegistry {
    ready_tables: std::sync::RwLock<std::collections::HashSet<String>>,
}

impl TableReadinessRegistry {
    fn new() -> Self {
        Self {
            ready_tables: std::sync::RwLock::new(std::collections::HashSet::new()),
        }
    }

    fn is_ready(&self, table_name: &str) -> bool {
        self.ready_tables
            .read()
            .map(|ready| ready.contains(table_name))
            .unwrap_or(false)
    }

    fn mark_ready(&self, table_name: &str) {
        if let Ok(mut ready) = self.ready_tables.write() {
            ready.insert(table_name.to_string());
        }
    }

    fn clear(&self) {
        if let Ok(mut ready) = self.ready_tables.write() {
            ready.clear();
        }
    }
}

struct WriterSlot {
    conn: Option<Connection>,
    #[cfg_attr(not(test), allow(dead_code))]
    generation: u64,
}

struct WriterPool {
    conns: Vec<Mutex<WriterSlot>>,
    permits: Arc<Semaphore>,
    next: AtomicUsize,
    registry: TableReadinessRegistry,
    table_locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
}

impl WriterPool {
    fn empty() -> Self {
        Self {
            conns: Vec::new(),
            permits: Arc::new(Semaphore::new(0)),
            next: AtomicUsize::new(0),
            registry: TableReadinessRegistry::new(),
            table_locks: Mutex::new(HashMap::new()),
        }
    }

    fn open_fresh_connection(config: &Config, access: &DuckLakeAccess) -> Result<Connection> {
        let factory = DuckLakeSessionFactory::new(config);
        let fresh = factory.open(access, DuckLakeSessionKind::Writer)?;
        factory.attach(&fresh, access)?;
        DuckLakeWriter::ensure_schema_for(&fresh, access.physical_scope())?;
        Ok(fresh)
    }

    /// Attach sequentially: the first session initializes DuckLake metadata
    /// tables; later ones ATTACH the already-initialized catalog schema.
    fn open(config: &Config, access: &DuckLakeAccess) -> Result<Self> {
        let size = config.ducklake.effective_writer_pool_size();
        let mut conns = Vec::with_capacity(size);
        for _ in 0..size {
            let conn = Self::open_fresh_connection(config, access)?;
            conns.push(Mutex::new(WriterSlot {
                conn: Some(conn),
                generation: 1,
            }));
        }
        Ok(Self {
            conns,
            permits: Arc::new(Semaphore::new(size)),
            next: AtomicUsize::new(0),
            registry: TableReadinessRegistry::new(),
            table_locks: Mutex::new(HashMap::new()),
        })
    }

    fn active_session_count(&self) -> usize {
        self.conns
            .iter()
            .filter(|slot| lock_ignoring_poison(slot).conn.is_some())
            .count()
    }

    fn ensure_slot_connected<'a>(
        slot: &'a mut WriterSlot,
        config: &Config,
        access: &DuckLakeAccess,
    ) -> Result<&'a Connection> {
        if slot.conn.is_none() {
            let fresh = Self::open_fresh_connection(config, access)?;
            slot.conn = Some(fresh);
            slot.generation = slot.generation.saturating_add(1);
        }
        Ok(slot
            .conn
            .as_ref()
            .expect("writer slot connection populated"))
    }

    /// Invalidate the affected writer slot BEFORE attempting replacement (R15 P1-02).
    /// If opening/attaching the replacement fails, `slot.conn` stays `None` so the poisoned
    /// connection can NEVER be reused by a subsequent checkout.
    fn invalidate_and_rebuild_slot(
        slot: &mut WriterSlot,
        config: &Config,
        access: &DuckLakeAccess,
    ) -> Result<()> {
        slot.conn = None;
        let fresh = Self::open_fresh_connection(config, access)?;
        slot.conn = Some(fresh);
        slot.generation = slot.generation.saturating_add(1);
        Ok(())
    }

    fn checkout_slot(&self) -> Result<MutexGuard<'_, WriterSlot>> {
        let n = self.conns.len();
        if n == 0 {
            return Err(anyhow!("DuckLake writer pool is empty"));
        }
        let start = self.next.fetch_add(1, Ordering::Relaxed) % n;
        for i in 0..n {
            let idx = (start + i) % n;
            if let Ok(guard) = self.conns[idx].try_lock() {
                return Ok(guard);
            }
        }
        self.conns[start]
            .lock()
            .map_err(|_| anyhow!("DuckLake writer connection lock poisoned"))
    }

    fn with_conn_blocking<R>(
        &self,
        config: &Config,
        access: &DuckLakeAccess,
        f: impl FnOnce(&Connection) -> Result<R>,
    ) -> Result<R> {
        let mut guard = self.checkout_slot()?;
        let res = {
            let conn = Self::ensure_slot_connected(&mut guard, config, access)?;
            f(conn)
        };
        if let Err(err) = &res {
            if writer_conn_needs_rebuild(err) {
                if let Err(rebuild_err) =
                    Self::invalidate_and_rebuild_slot(&mut guard, config, access)
                {
                    tracing::warn!(
                        error = %rebuild_err,
                        trigger = %err,
                        "DuckLake writer slot invalidated; replacement failed and slot remains closed until next checkout"
                    );
                } else {
                    tracing::info!(
                        trigger = %err,
                        "DuckLake writer slot rebuilt its connection after stale/fatal error"
                    );
                }
            }
        }
        res
    }

    fn with_conn_retrying_stale_inlined_blocking<R>(
        &self,
        config: &Config,
        access: &DuckLakeAccess,
        f: impl Fn(&Connection) -> Result<R>,
    ) -> Result<R> {
        let mut guard = self.checkout_slot()?;
        for attempt in 0..MAX_STALE_INLINED_RETRIES {
            let res = {
                let conn = Self::ensure_slot_connected(&mut guard, config, access)?;
                f(conn)
            };
            match res {
                Ok(val) => return Ok(val),
                Err(err)
                    if is_stale_ducklake_inlined_data_error(&err)
                        && attempt + 1 < MAX_STALE_INLINED_RETRIES =>
                {
                    tracing::warn!(
                        attempt = attempt + 1,
                        max_attempts = MAX_STALE_INLINED_RETRIES,
                        error = %err,
                        "DuckLake writer slot hit stale inlined-data table; invalidating and rebuilding fresh catalog attachment"
                    );
                    if let Err(rebuild_err) =
                        Self::invalidate_and_rebuild_slot(&mut guard, config, access)
                    {
                        tracing::warn!(
                            error = %rebuild_err,
                            "DuckLake writer slot rebuild failed during stale-inlined retry; slot left invalidated"
                        );
                        return Err(err);
                    }
                    std::thread::sleep(stale_inlined_retry_backoff(attempt));
                }
                Err(err) => {
                    if writer_conn_needs_rebuild(&err) {
                        if let Err(rebuild_err) =
                            Self::invalidate_and_rebuild_slot(&mut guard, config, access)
                        {
                            tracing::warn!(
                                error = %rebuild_err,
                                trigger = %err,
                                "DuckLake writer slot invalidated on final error; replacement failed and slot remains closed"
                            );
                        }
                    }
                    return Err(err);
                }
            }
        }
        unreachable!("loop returns on final attempt")
    }

    fn is_table_ready(&self, table_name: &str) -> bool {
        self.registry.is_ready(table_name)
    }

    fn mark_table_ready(&self, table_name: &str) {
        self.registry.mark_ready(table_name);
    }

    fn clear_ready(&self) {
        self.registry.clear();
    }

    fn table_lock(&self, table_name: &str) -> Arc<tokio::sync::Mutex<()>> {
        lock_ignoring_poison(&self.table_locks)
            .entry(table_name.to_string())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }
}

struct MaintenanceSession {
    conn: Option<Connection>,
    cold: bool,
}

struct MaintenanceLane {
    permit: Arc<Semaphore>,
    open: AtomicBool,
    session: Mutex<MaintenanceSession>,
}

impl MaintenanceLane {
    fn empty() -> Self {
        Self {
            permit: Arc::new(Semaphore::new(1)),
            open: AtomicBool::new(false),
            session: Mutex::new(MaintenanceSession {
                conn: None,
                cold: true,
            }),
        }
    }

    fn open(config: &Config, access: &DuckLakeAccess) -> Result<Self> {
        let conn = Self::open_attached(config, access)?;
        Ok(Self {
            permit: Arc::new(Semaphore::new(1)),
            open: AtomicBool::new(true),
            session: Mutex::new(MaintenanceSession {
                conn: Some(conn),
                cold: true,
            }),
        })
    }

    fn open_attached(config: &Config, access: &DuckLakeAccess) -> Result<Connection> {
        let factory = DuckLakeSessionFactory::new(config);
        let conn = factory
            .open(access, DuckLakeSessionKind::Maintenance)
            .map_err(|e| anyhow!("maintenance DuckDB open: {e}"))?;
        factory
            .attach(&conn, access)
            .map_err(|e| anyhow!("maintenance DuckDB attach: {e}"))?;
        if !access.physical_scope().is_sqlite_catalog() {
            let registry_dsn = crate::config::postgres_catalog_dsn(&config.ducklake.metadata_path);
            let registry_target = crate::sql::literal::sql_string_literal(registry_dsn);
            conn.execute_batch(&format!(
                "ATTACH {registry_target} AS __thelake_registry (TYPE postgres);"
            ))
            .map_err(|e| anyhow!("maintenance registry attach: {e}"))?;
        }
        Ok(conn)
    }

    fn is_open(&self) -> bool {
        self.open.load(Ordering::Acquire)
    }

    fn with_conn_cancellable_blocking<R>(
        &self,
        config: &Config,
        access: &DuckLakeAccess,
        cancel_token: Option<&QueryCancelToken>,
        f: impl FnOnce(&Connection) -> Result<R>,
    ) -> Result<(R, bool, Duration)> {
        let started = Instant::now();
        let mut session = self
            .session
            .lock()
            .map_err(|_| anyhow!("maintenance connection lock poisoned"))?;
        if let Some(token) = cancel_token {
            if token.is_cancelled() {
                return Err(anyhow!(QUERY_CANCELLED_MESSAGE));
            }
        }
        if session.conn.is_none() {
            session.conn = Some(Self::open_attached(config, access)?);
            session.cold = true;
            self.open.store(true, Ordering::Release);
        }
        let cold = std::mem::take(&mut session.cold);
        let checkout = started.elapsed();
        let conn = session.conn.as_ref().expect("opened above");
        let _interrupt_guard = match cancel_token {
            Some(token) => Some(token.bind_interrupt(conn.interrupt_handle())?),
            None => None,
        };
        match f(conn) {
            Ok(value) => Ok((value, cold, checkout)),
            Err(err) => {
                let msg = err.to_string().to_lowercase();
                if msg.contains("connection")
                    || msg.contains("catalog")
                    || msg.contains("detach")
                    || msg.contains("not open")
                {
                    session.conn = None;
                    self.open.store(false, Ordering::Release);
                }
                Err(err)
            }
        }
    }
}

/// What a query slot is currently pointed at.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum SlotBinding {
    /// Fresh or rebuilt session: no workspace views installed.
    Unbound,
    /// The four logical views filter to this workspace.
    Shared(String),
    /// The catalog belongs to one workspace; bare names are qualified in SQL.
    IsolatedCatalog,
}

/// Who a query slot must serve before user SQL runs on it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum QueryCaller {
    Workspace(String),
    Catalog,
}

impl SlotBinding {
    fn initial(mode: WorkspaceScopeMode) -> Self {
        match mode {
            WorkspaceScopeMode::Shared => Self::Unbound,
            WorkspaceScopeMode::Isolated => Self::IsolatedCatalog,
        }
    }

    fn serves(&self, caller: &QueryCaller) -> bool {
        match (self, caller) {
            (Self::Shared(bound), QueryCaller::Workspace(workspace)) => bound == workspace,
            (Self::IsolatedCatalog, QueryCaller::Catalog) => true,
            _ => false,
        }
    }
}

/// One query-lane DuckDB session plus its cache_httpfs wrap progress.
pub(crate) struct QuerySession {
    pub(crate) conn: Connection,
    pub(crate) interrupt_handle: Arc<InterruptHandle>,
    cache_httpfs_wrap_supported: bool,
    cache_httpfs_wrapped_s3: bool,
    cache_httpfs_wrapped_httpfs: bool,
}

impl QuerySession {
    pub(crate) fn new(conn: Connection) -> Self {
        let interrupt_handle = conn.interrupt_handle();
        Self {
            conn,
            interrupt_handle,
            cache_httpfs_wrap_supported: true,
            cache_httpfs_wrapped_s3: false,
            cache_httpfs_wrapped_httpfs: false,
        }
    }

    /// Wrap lazily and best-effort: the s3/httpfs filesystems only register
    /// after the first real I/O.
    pub(crate) fn try_wrap_cache_httpfs_filesystems(&mut self, cache: &CacheSettings) {
        if cache.cache_dir.is_none() || cache_httpfs_disabled_by_env() {
            return;
        }
        if !self.cache_httpfs_wrap_supported {
            return;
        }

        if !self.cache_httpfs_wrapped_s3 {
            match wrap_one(&self.conn, "s3") {
                Ok(WrapAttempt::Wrapped) => {
                    self.cache_httpfs_wrapped_s3 = true;
                    info!("cache_httpfs wrapped filesystem: s3");
                }
                Ok(WrapAttempt::NotReady) => {}
                Ok(WrapAttempt::Unsupported) => {
                    self.cache_httpfs_wrap_supported = false;
                    warn!(
                        "cache_httpfs wrap function not available in this DuckDB build; disk cache will remain unused"
                    );
                }
                Err(err) => {
                    if !CACHE_HTTPFS_CONFIG_WARNED.swap(true, Ordering::Relaxed) {
                        warn!("Failed to wrap cache_httpfs filesystem s3: {err}");
                    }
                }
            }
        }

        if !self.cache_httpfs_wrapped_httpfs && self.cache_httpfs_wrap_supported {
            match wrap_one(&self.conn, "httpfs") {
                Ok(WrapAttempt::Wrapped) => {
                    self.cache_httpfs_wrapped_httpfs = true;
                    info!("cache_httpfs wrapped filesystem: httpfs");
                }
                Ok(WrapAttempt::NotReady) => {}
                Ok(WrapAttempt::Unsupported) => {
                    self.cache_httpfs_wrap_supported = false;
                    warn!(
                        "cache_httpfs wrap function not available in this DuckDB build; disk cache will remain unused"
                    );
                }
                Err(err) => {
                    if !CACHE_HTTPFS_CONFIG_WARNED.swap(true, Ordering::Relaxed) {
                        warn!("Failed to wrap cache_httpfs filesystem httpfs: {err}");
                    }
                }
            }
        }
    }
}

struct SlotCell {
    busy: bool,
    binding: SlotBinding,
}

struct QueryLaneShared {
    cells: Mutex<Vec<SlotCell>>,
    interrupts: Mutex<Vec<Option<Arc<InterruptHandle>>>>,
    shutting_down: AtomicBool,
    permits: Arc<Semaphore>,
    sessions: AtomicUsize,
}

impl QueryLaneShared {
    /// A permit guarantees a free cell. Prefer one already serving the caller,
    /// then an unbound one, so a rebind never evicts a bound slot needlessly.
    fn take_free(&self, caller: &QueryCaller) -> Option<usize> {
        let mut cells = lock_ignoring_poison(&self.cells);
        let index = cells
            .iter()
            .position(|cell| !cell.busy && cell.binding.serves(caller))
            .or_else(|| {
                cells
                    .iter()
                    .position(|cell| !cell.busy && cell.binding == SlotBinding::Unbound)
            })
            .or_else(|| cells.iter().position(|cell| !cell.busy))?;
        cells[index].busy = true;
        Some(index)
    }
}

/// Exclusive hold on one slot. Dropping it frees the cell, then returns the
/// permit.
struct QueryLease {
    shared: Arc<QueryLaneShared>,
    index: usize,
    _permit: OwnedSemaphorePermit,
}

impl Drop for QueryLease {
    fn drop(&mut self) {
        lock_ignoring_poison(&self.shared.cells)[self.index].busy = false;
    }
}

struct SlotEnv {
    config: Config,
    access: DuckLakeAccess,
    mode: WorkspaceScopeMode,
    cache: CacheSettings,
}

/// The thread-owned half of a query slot. The binding lives in the lane's
/// cell table so the scheduler and the thread never disagree.
pub(crate) struct QuerySlot {
    index: usize,
    env: Arc<SlotEnv>,
    lane: Arc<QueryLaneShared>,
    session: Option<QuerySession>,
}

impl QuerySlot {
    pub(crate) fn session(&mut self) -> Result<&mut QuerySession> {
        self.session
            .as_mut()
            .ok_or_else(|| anyhow!("DuckDB query slot has no open session"))
    }

    fn set_binding(&self, binding: SlotBinding) {
        lock_ignoring_poison(&self.lane.cells)[self.index].binding = binding;
    }

    fn serves(&self, caller: &QueryCaller) -> bool {
        lock_ignoring_poison(&self.lane.cells)[self.index]
            .binding
            .serves(caller)
    }

    fn install_session(&mut self, session: Option<QuerySession>) {
        let interrupt = session.as_ref().map(|s| Arc::clone(&s.interrupt_handle));
        lock_ignoring_poison(&self.lane.interrupts)[self.index] = interrupt;
        match (self.session.is_some(), session.is_some()) {
            (false, true) => {
                self.lane.sessions.fetch_add(1, Ordering::Relaxed);
            }
            (true, false) => {
                self.lane.sessions.fetch_sub(1, Ordering::Relaxed);
            }
            _ => {}
        }
        self.session = session;
        self.set_binding(SlotBinding::initial(self.env.mode));
    }

    fn open_session(&self) -> Result<QuerySession> {
        let factory = DuckLakeSessionFactory::new(&self.env.config);
        let conn = factory.open(&self.env.access, DuckLakeSessionKind::Query)?;
        if let Err(err) = self.env.cache.wrap_filesystems(&conn) {
            if !CACHE_HTTPFS_CONFIG_WARNED.swap(true, Ordering::Relaxed) {
                warn!("Failed to wrap cache_httpfs filesystems: {}", err);
            }
        }
        factory.attach(&conn, &self.env.access)?;
        Ok(QuerySession::new(conn))
    }

    /// Drop the current session and install a fresh one in its initial
    /// binding. When the open fails the slot stays sessionless and the next
    /// checkout retries.
    fn replace_session(&mut self) -> Result<()> {
        self.install_session(None);
        let fresh = self.open_session()?;
        self.install_session(Some(fresh));
        Ok(())
    }

    /// Make this slot serve `caller`. No user SQL may run before this
    /// returns Ok. A failed view replace discards the connection so a
    /// half-rebound session is never reused.
    pub(crate) fn bind(&mut self, caller: &QueryCaller) -> Result<()> {
        if self.session.is_none() {
            self.replace_session()?;
        }
        if self.serves(caller) {
            return Ok(());
        }
        let QueryCaller::Workspace(workspace_id) = caller else {
            bail!("isolated catalog caller reached a shared query slot");
        };
        let session = self
            .session
            .as_ref()
            .ok_or_else(|| anyhow!("DuckDB query slot has no open session"))?;
        let installed = super::workspace_views::install(
            &session.conn,
            self.env.access.physical_scope(),
            workspace_id,
        );
        match installed {
            Ok(()) => {
                self.set_binding(SlotBinding::Shared(workspace_id.clone()));
                Ok(())
            }
            Err(error) => {
                if let Err(reopen) = self.replace_session() {
                    warn!("DuckDB query slot could not replace its connection: {reopen}");
                }
                Err(error)
            }
        }
    }

    /// Rebuild a poisoned session and rebind it to `caller`, so a collateral
    /// retry sees the same workspace the failed attempt did.
    pub(crate) fn recover(&mut self, caller: &QueryCaller) -> Result<()> {
        self.replace_session()?;
        self.bind(caller)
    }
}

type SlotJob = Box<dyn FnOnce(&mut QuerySlot) + Send>;

struct SlotWorker {
    sender: Option<mpsc::UnboundedSender<SlotJob>>,
    join: Option<std::thread::JoinHandle<()>>,
}

struct QueryLane {
    shared: Arc<QueryLaneShared>,
    workers: Vec<SlotWorker>,
}

impl QueryLane {
    fn empty() -> Self {
        Self {
            shared: Arc::new(QueryLaneShared {
                cells: Mutex::new(Vec::new()),
                interrupts: Mutex::new(Vec::new()),
                shutting_down: AtomicBool::new(false),
                permits: Arc::new(Semaphore::new(0)),
                sessions: AtomicUsize::new(0),
            }),
            workers: Vec::new(),
        }
    }

    fn open(config: &Config, access: &DuckLakeAccess, mode: WorkspaceScopeMode) -> Result<Self> {
        let slot_count = std::cmp::max(1, config.query.max_connections);
        crate::self_monitoring::gauge_store::QUERY_WORKERS.store(slot_count, Ordering::Relaxed);
        let shared = Arc::new(QueryLaneShared {
            cells: Mutex::new(
                (0..slot_count)
                    .map(|_| SlotCell {
                        busy: false,
                        binding: SlotBinding::initial(mode),
                    })
                    .collect(),
            ),
            interrupts: Mutex::new(vec![None; slot_count]),
            shutting_down: AtomicBool::new(false),
            permits: Arc::new(Semaphore::new(slot_count)),
            sessions: AtomicUsize::new(0),
        });
        let env = Arc::new(SlotEnv {
            config: config.clone(),
            access: access.clone(),
            mode,
            cache: CacheSettings::new(config),
        });
        let mut lane = Self {
            shared,
            workers: Vec::with_capacity(slot_count),
        };

        // A slot that cannot open must not stay in the lane: round-robin onto
        // a dead slot used to fail a fixed fraction of requests as a bare 503.
        let (ready_tx, ready_rx) = std::sync::mpsc::channel::<Result<usize, String>>();
        for index in 0..slot_count {
            let (tx, rx) = mpsc::unbounded_channel::<SlotJob>();
            let slot = QuerySlot {
                index,
                env: Arc::clone(&env),
                lane: Arc::clone(&lane.shared),
                session: None,
            };
            let ready_tx = ready_tx.clone();
            let spawned = std::thread::Builder::new()
                .name("softprobe-duckdb-query-worker".to_string())
                .spawn(move || run_slot(slot, rx, ready_tx));
            match spawned {
                Ok(join) => lane.workers.push(SlotWorker {
                    sender: Some(tx),
                    join: Some(join),
                }),
                Err(err) => {
                    lane.stop_workers(true);
                    return Err(anyhow!("DuckDB worker spawn failed: {err}"));
                }
            }
        }
        drop(ready_tx);

        let mut failures = Vec::new();
        let mut wedged = false;
        for _ in 0..slot_count {
            match ready_rx.recv_timeout(SLOT_READY_TIMEOUT) {
                Ok(Ok(_)) => {}
                Ok(Err(msg)) => failures.push(msg),
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                    failures.push(format!(
                        "worker did not report readiness within {}s",
                        SLOT_READY_TIMEOUT.as_secs()
                    ));
                    wedged = true;
                    break;
                }
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                    failures.push("worker exited before reporting readiness".to_string());
                    break;
                }
            }
        }
        if failures.is_empty() {
            return Ok(lane);
        }
        warn!(
            "DuckDB query lane: {}/{} slots failed to start",
            failures.len(),
            slot_count
        );
        // Joining a slot wedged inside ATTACH would block forever, trading a
        // thread leak for a hang. Leak deliberately; the timeout above is
        // what makes the failure visible.
        lane.stop_workers(!wedged);
        if wedged {
            warn!(
                "leaving {} DuckDB worker thread(s) detached: at least one is wedged in startup",
                lane.workers.len()
            );
        }
        Err(anyhow!(
            "DuckDB query lane failed to start {} of {} slots: {}",
            failures.len(),
            slot_count,
            failures.join("; ")
        ))
    }

    fn interrupt_all(&self) {
        let handles: Vec<Arc<InterruptHandle>> = lock_ignoring_poison(&self.shared.interrupts)
            .iter()
            .filter_map(|h| h.as_ref().map(Arc::clone))
            .collect();
        for handle in handles {
            handle.interrupt();
        }
    }

    fn stop_workers(&mut self, join: bool) {
        self.shared.shutting_down.store(true, Ordering::Release);
        for worker in &mut self.workers {
            worker.sender.take();
        }
        self.interrupt_all();
        if !join {
            for worker in &mut self.workers {
                worker.join.take();
            }
            return;
        }
        let deadline = Instant::now() + WORKER_STOP_TIMEOUT;
        loop {
            let mut pending = 0usize;
            for worker in &mut self.workers {
                let finished = worker
                    .join
                    .as_ref()
                    .is_some_and(std::thread::JoinHandle::is_finished);
                if finished {
                    if let Some(handle) = worker.join.take() {
                        if let Err(err) = handle.join() {
                            warn!("DuckDB query worker panicked during shutdown: {:?}", err);
                        }
                    }
                } else if worker.join.is_some() {
                    pending += 1;
                }
            }
            if pending == 0 {
                break;
            }
            if Instant::now() >= deadline {
                for worker in &mut self.workers {
                    worker.join.take();
                }
                warn!(
                    "detaching {pending} DuckDB query worker thread(s) after {}s shutdown timeout",
                    WORKER_STOP_TIMEOUT.as_secs()
                );
                break;
            }
            self.interrupt_all();
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    async fn checkout(&self, caller: &QueryCaller) -> Result<QueryLease> {
        let permit = Arc::clone(&self.shared.permits)
            .acquire_owned()
            .await
            .map_err(|_| anyhow!("DuckDB query lane closed"))?;
        let index = self
            .shared
            .take_free(caller)
            .ok_or_else(|| anyhow!("DuckDB query lane has no free slot despite a permit"))?;
        Ok(QueryLease {
            shared: Arc::clone(&self.shared),
            index,
            _permit: permit,
        })
    }

    async fn run<R: Send + 'static>(
        &self,
        caller: QueryCaller,
        cancel_token: QueryCancelToken,
        job: impl FnOnce(&mut QuerySlot, &QueryCaller, &QueryCancelToken) -> R + Send + 'static,
    ) -> Result<R> {
        let mut done_guard = MarkDoneOnDrop::new(cancel_token.clone());
        let lease = tokio::select! {
            biased;
            _ = cancel_token.wait_cancelled() => {
                return Err(anyhow!(QUERY_CANCELLED_MESSAGE));
            }
            res = self.checkout(&caller) => res?,
        };
        if cancel_token.is_cancelled() {
            return Err(anyhow!(QUERY_CANCELLED_MESSAGE));
        }
        let sender = self.workers[lease.index]
            .sender
            .as_ref()
            .ok_or_else(|| anyhow!("DuckDB worker channel closed"))?;
        let (tx, rx) = oneshot::channel();
        let worker_token = cancel_token.clone();
        let worker_done_guard = done_guard.take_into_worker();
        sender
            .send(Box::new(move |slot| {
                let _lease = lease;
                let _worker_done_guard = worker_done_guard;
                if worker_token.is_cancelled() {
                    let _ = tx.send(Err(anyhow!(QUERY_CANCELLED_MESSAGE)));
                    return;
                }
                let outcome = slot
                    .bind(&caller)
                    .map(|()| job(slot, &caller, &worker_token));
                let _ = tx.send(outcome);
            }))
            .map_err(|_| anyhow!("DuckDB worker channel closed"))?;
        rx.await
            .map_err(|_| anyhow!("DuckDB worker dropped response"))?
    }
}

fn run_slot(
    mut slot: QuerySlot,
    mut jobs: mpsc::UnboundedReceiver<SlotJob>,
    ready: std::sync::mpsc::Sender<Result<usize, String>>,
) {
    let index = slot.index;
    if let Err(err) = slot.replace_session() {
        let _ = ready.send(Err(format!("worker {index} open: {err}")));
        return;
    }
    if ready.send(Ok(index)).is_err() {
        return;
    }
    drop(ready);
    while let Some(job) = jobs.blocking_recv() {
        if slot.lane.shutting_down.load(Ordering::Acquire) {
            break;
        }
        job(&mut slot);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_pool_lanes_match_runtime_roles() {
        let query = CatalogPoolLanes::for_roles(&ThelakeRoleSet::parse("query").unwrap());
        assert_eq!(
            query,
            CatalogPoolLanes {
                writer_pool: false,
                query_lane: true,
                maintenance_lane: false,
            }
        );

        let ingest = CatalogPoolLanes::for_roles(&ThelakeRoleSet::parse("ingest").unwrap());
        assert_eq!(
            ingest,
            CatalogPoolLanes {
                writer_pool: true,
                query_lane: false,
                maintenance_lane: false,
            }
        );

        let worker = CatalogPoolLanes::for_roles(&ThelakeRoleSet::parse("worker").unwrap());
        assert_eq!(
            worker,
            CatalogPoolLanes {
                writer_pool: false,
                query_lane: false,
                maintenance_lane: true,
            }
        );

        let admin = CatalogPoolLanes::for_roles(&ThelakeRoleSet::parse("admin").unwrap());
        assert_eq!(
            admin,
            CatalogPoolLanes {
                writer_pool: false,
                query_lane: false,
                maintenance_lane: false,
            }
        );

        assert_eq!(
            CatalogPoolLanes::for_roles(&ThelakeRoleSet::all()),
            CatalogPoolLanes::all()
        );
    }

    #[test]
    fn cancel_backoff_doubles_from_5ms_and_caps_at_50ms() {
        let d1 = next_cancel_backoff_delay(Duration::from_millis(5));
        let d2 = next_cancel_backoff_delay(d1);
        let d3 = next_cancel_backoff_delay(d2);
        let d4 = next_cancel_backoff_delay(d3);
        let d5 = next_cancel_backoff_delay(d4);
        assert_eq!(d1, Duration::from_millis(10));
        assert_eq!(d2, Duration::from_millis(20));
        assert_eq!(d3, Duration::from_millis(40));
        assert_eq!(d4, Duration::from_millis(50));
        assert_eq!(d5, Duration::from_millis(50));
    }

    #[tokio::test]
    async fn dropping_catalog_pool_interrupts_active_query_worker_and_returns_promptly() {
        let temp = tempfile::TempDir::new().expect("tempdir");
        let mut config = crate::test_support::file_backed_test_config(&temp);
        config.query.max_connections = 1;
        let scope = PhysicalScope::from_ducklake(&config.ducklake);
        let pool = CatalogPool::open_with_lanes(
            &config,
            &scope,
            None,
            CatalogPoolLanes {
                writer_pool: false,
                query_lane: true,
                maintenance_lane: false,
            },
        )
        .await
        .expect("open query pool");

        let (entered_tx, entered_rx) = oneshot::channel::<()>();
        let pool_in_query = Arc::clone(&pool);
        let query_task = tokio::spawn(async move {
            pool_in_query
                .with_query(
                    "ws-drop",
                    QueryCancelToken::new(),
                    move |slot, caller, _| {
                        slot.bind(caller).expect("bind slot");
                        let _ = entered_tx.send(());
                        let _ = slot
                            .session()
                            .expect("session")
                            .conn
                            .execute_batch("SELECT sum(range) FROM range(10000000000);");
                    },
                )
                .await
        });

        entered_rx.await.expect("query worker entered DuckDB");
        tokio::time::sleep(Duration::from_millis(25)).await;
        query_task.abort();
        let _ = query_task.await;

        let started = Instant::now();
        drop(pool);
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "CatalogPool::drop must interrupt active query workers promptly, took {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn stale_ducklake_inlined_data_classifier_matches_exact_inlined_errors_only() {
        let pg_copy_err = duckdb::Error::DuckDBFailure(
            duckdb::ffi::Error {
                code: duckdb::ffi::ErrorCode::Unknown,
                extended_code: 1,
            },
            Some(
                "Invalid Error: Failed to read inlined data from DuckLake: Failed to prepare COPY:\n\
                 ERROR: relation \"softprobe.ducklake_inlined_data_2_2\" does not exist"
                    .to_string(),
            ),
        );
        let wrapped_preflight = anyhow::Error::new(pg_copy_err).context(
            "clean-catalog startup preflight failed validating ingest_provenance values on softprobe.softprobe.traces",
        );
        assert!(is_stale_ducklake_inlined_data_error(&wrapped_preflight));

        let catalog_err = duckdb::Error::DuckDBFailure(
            duckdb::ffi::Error {
                code: duckdb::ffi::ErrorCode::Unknown,
                extended_code: 1,
            },
            Some(
                "Catalog Error: Failed to read inlined data from DuckLake: Table with name ducklake_inlined_data_28_28 does not exist!"
                    .to_string(),
            ),
        );
        let wrapped_plan =
            anyhow::Error::new(catalog_err).context("could not plan fact scan: Catalog Error");
        assert!(is_stale_ducklake_inlined_data_error(&wrapped_plan));

        let sqlite_quoted_err = duckdb::Error::DuckDBFailure(
            duckdb::ffi::Error {
                code: duckdb::ffi::ErrorCode::Unknown,
                extended_code: 1,
            },
            Some(
                "Catalog Error: Failed to read inlined data from DuckLake: no such table: \"ducklake_inlined_data_4_4\""
                    .to_string(),
            ),
        );
        assert!(is_stale_ducklake_inlined_data_error(&anyhow::Error::new(
            sqlite_quoted_err
        )));

        let pg_two_part_quoted_err = duckdb::Error::DuckDBFailure(
            duckdb::ffi::Error {
                code: duckdb::ffi::ErrorCode::Unknown,
                extended_code: 1,
            },
            Some(
                "Invalid Error: Failed to read inlined data from DuckLake: Failed to prepare COPY:\n\
                 ERROR: relation \"softprobe\".\"ducklake_inlined_data_5_5\" does not exist"
                    .to_string(),
            ),
        );
        assert!(is_stale_ducklake_inlined_data_error(&anyhow::Error::new(
            pg_two_part_quoted_err
        )));

        // R15 P1-01 negative checks: untyped strings, misleading contexts wrapping non-DuckDB
        // errors, and genuine DuckDB inlined-reader errors WITHOUT a disappeared
        // `ducklake_inlined_data_` table MUST ALL return `false`.
        let untyped_copy = anyhow!(
            "Invalid Error: Failed to read inlined data from DuckLake: Failed to prepare COPY:\n\
             ERROR: relation \"softprobe.ducklake_inlined_data_2_2\" does not exist"
        );
        assert!(
            !is_stale_ducklake_inlined_data_error(&untyped_copy),
            "untyped anyhow string MUST NOT classify as typed DuckDB stale inlined error"
        );

        let misleading_io_ctx = anyhow::Error::new(std::io::Error::other("disk full")).context(
            "Invalid Error: Failed to read inlined data from DuckLake: Failed to prepare COPY: \
             ERROR: relation \"softprobe.ducklake_inlined_data_2_2\" does not exist",
        );
        assert!(
            !is_stale_ducklake_inlined_data_error(&misleading_io_ctx),
            "misleading context over non-DuckDB error MUST NOT match"
        );

        let deterministic_inlined_reader_err = duckdb::Error::DuckDBFailure(
            duckdb::ffi::Error {
                code: duckdb::ffi::ErrorCode::Unknown,
                extended_code: 1,
            },
            Some(
                "Invalid Error: Failed to read inlined data from DuckLake: invalid UTF-8 sequence in column 3"
                    .to_string(),
            ),
        );
        assert!(
            !is_stale_ducklake_inlined_data_error(&anyhow::Error::new(
                deterministic_inlined_reader_err
            )),
            "inlined-reader error without disappeared ducklake_inlined_data_ table MUST NOT match"
        );

        let permission_denied_copy = duckdb::Error::DuckDBFailure(
            duckdb::ffi::Error {
                code: duckdb::ffi::ErrorCode::Unknown,
                extended_code: 1,
            },
            Some(
                "Invalid Error: Failed to read inlined data from DuckLake: Failed to prepare COPY:\n\
                 ERROR: permission denied for table ducklake_inlined_data_2_2"
                    .to_string(),
            ),
        );
        assert!(
            !is_stale_ducklake_inlined_data_error(&anyhow::Error::new(permission_denied_copy)),
            "COPY permission denied MUST NOT match disappeared-table signature"
        );

        let bare_copy_without_missing_relation = duckdb::Error::DuckDBFailure(
            duckdb::ffi::Error {
                code: duckdb::ffi::ErrorCode::Unknown,
                extended_code: 1,
            },
            Some(
                "Invalid Error: Failed to read inlined data from DuckLake: Failed to prepare COPY \
                 \"COPY (SELECT ... FROM \\\"__ducklake_metadata_softprobe\\\".\\\"ducklake_inlined_data_8_8\\\") TO STDOUT\""
                    .to_string(),
            ),
        );
        assert!(
            !is_stale_ducklake_inlined_data_error(&anyhow::Error::new(
                bare_copy_without_missing_relation
            )),
            "bare COPY without missing-relation diagnostic MUST NOT match"
        );

        let unrelated_missing_table_with_sql_echo = duckdb::Error::DuckDBFailure(
            duckdb::ffi::Error {
                code: duckdb::ffi::ErrorCode::Unknown,
                extended_code: 1,
            },
            Some(
                "Catalog Error: Failed to read inlined data from DuckLake: Table with name other_table does not exist!\n\
                 LINE 1: SELECT 'ducklake_inlined_data_2_2'"
                    .to_string(),
            ),
        );
        assert!(
            !is_stale_ducklake_inlined_data_error(&anyhow::Error::new(
                unrelated_missing_table_with_sql_echo
            )),
            "unrelated missing table with SQL echo mentioning ducklake_inlined_data_ MUST NOT match"
        );

        let unrelated_pg_missing_relation_with_sql_echo = duckdb::Error::DuckDBFailure(
            duckdb::ffi::Error {
                code: duckdb::ffi::ErrorCode::Unknown,
                extended_code: 1,
            },
            Some(
                "Invalid Error: Failed to read inlined data from DuckLake: Failed to prepare COPY:\n\
                 ERROR: relation \"softprobe.other_table\" does not exist\n\
                 LINE 1: SELECT 'ducklake_inlined_data_2_2'"
                    .to_string(),
            ),
        );
        assert!(
            !is_stale_ducklake_inlined_data_error(&anyhow::Error::new(
                unrelated_pg_missing_relation_with_sql_echo
            )),
            "unrelated PG missing relation MUST NOT match"
        );

        let permission_denied_inlined = duckdb::Error::DuckDBFailure(
            duckdb::ffi::Error {
                code: duckdb::ffi::ErrorCode::Unknown,
                extended_code: 1,
            },
            Some(
                "Catalog Error: Failed to read inlined data from DuckLake: permission denied for ducklake_inlined_data_2_2"
                    .to_string(),
            ),
        );
        assert!(
            !is_stale_ducklake_inlined_data_error(&anyhow::Error::new(permission_denied_inlined)),
            "Catalog Error without does-not-exist/not-found MUST NOT match"
        );

        // Deterministic Fail-Closed preflight errors and caller-literal errors MUST NOT match.
        for non_retryable in [
            anyhow!(
                "clean-catalog startup preflight failed for softprobe.traces: missing control marker softprobe_schema_version='telemetry.v1'"
            ),
            anyhow!(
                "clean-catalog startup preflight failed for softprobe.traces: column 'ingest_provenance' is nullable (expected VARCHAR NOT NULL)"
            ),
            anyhow!(
                "clean-catalog startup preflight failed for softprobe.traces: found 3 row(s) with NULL or invalid ingest_provenance"
            ),
            anyhow!(
                "Catalog Error: Table with name upstream does not exist!\nLINE 1: SELECT 'Invalid Error: Failed to read inlined data from DuckLake'"
            ),
        ] {
            assert!(
                !is_stale_ducklake_inlined_data_error(&non_retryable),
                "must NOT classify deterministic error as stale inlined-data error: {non_retryable}"
            );
        }
    }

    fn make_typed_stale_inlined_err() -> anyhow::Error {
        let ddb = duckdb::Error::DuckDBFailure(
            duckdb::ffi::Error {
                code: duckdb::ffi::ErrorCode::Unknown,
                extended_code: 1,
            },
            Some(
                "Invalid Error: Failed to read inlined data from DuckLake: Failed to prepare COPY:\n\
                 ERROR: relation \"softprobe.ducklake_inlined_data_2_2\" does not exist"
                    .to_string(),
            ),
        );
        let msg = ddb.to_string();
        anyhow::Error::new(ddb).context(format!(
            "clean-catalog startup preflight failed validating ingest_provenance values on softprobe.main.traces: {msg}"
        ))
    }

    #[test]
    fn writer_slot_failed_rebuild_invalidates_slot_and_recovers_lazily_on_next_checkout() {
        let temp = tempfile::TempDir::new().expect("tempdir");
        let mut config = Config::local_sqlite(
            temp.path().join("writer_rebuild.sqlite"),
            temp.path().join("data"),
        );
        config.ducklake.writer_pool_size = 1;
        let scope = PhysicalScope::from_ducklake(&config.ducklake);
        let access = DuckLakeAccess::Physical(scope.clone());

        let pool = WriterPool::open(&config, &access).expect("open 1-slot sqlite writer pool");
        assert_eq!(pool.active_session_count(), 1);
        assert_eq!(lock_ignoring_poison(&pool.conns[0]).generation, 1);

        // Trigger typed stale-inlined failure with a broken attachment config so rebuild FAILS.
        let mut broken_cfg = config.clone();
        broken_cfg.ducklake.metadata_path =
            "postgres:host=127.0.0.1 port=1 dbname=invalid user=invalid".to_string();
        let broken_scope = PhysicalScope::from_ducklake(&broken_cfg.ducklake);
        let broken_access = DuckLakeAccess::Physical(broken_scope);

        let calls = AtomicUsize::new(0);
        let err = pool
            .with_conn_blocking(&broken_cfg, &broken_access, |_conn| {
                calls.fetch_add(1, Ordering::SeqCst);
                let stale = make_typed_stale_inlined_err();
                let msg = stale.to_string();
                Err::<(), _>(stale.context(format!("DuckLake write failed for traces: {msg}")))
            })
            .expect_err("non-idempotent write must return error");
        assert!(is_stale_ducklake_inlined_data_error(&err));
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "non-idempotent transactional write must NOT auto-replay"
        );
        assert_eq!(
            pool.active_session_count(),
            0,
            "failed rebuild MUST leave writer slot invalidated (None), never reusing poisoned conn"
        );

        // Subsequent checkout with valid config lazily establishes a brand-new connection!
        let val: i64 = pool
            .with_conn_blocking(&config, &access, |conn| {
                let n: i64 = conn.query_row("SELECT 42", [], |r| r.get(0))?;
                Ok(n)
            })
            .expect("lazy recovery on next checkout");
        assert_eq!(val, 42);
        assert_eq!(pool.active_session_count(), 1);
        assert_eq!(
            lock_ignoring_poison(&pool.conns[0]).generation,
            2,
            "recovered slot must have incremented generation"
        );
    }

    #[test]
    fn writer_pool_deterministic_stale_inlined_recovery_and_exact_once_fail_closed() {
        let temp = tempfile::TempDir::new().expect("tempdir");
        let mut config = Config::local_sqlite(
            temp.path().join("writer_det.sqlite"),
            temp.path().join("data"),
        );
        config.ducklake.writer_pool_size = 1;
        let scope = PhysicalScope::from_ducklake(&config.ducklake);
        let access = DuckLakeAccess::Physical(scope.clone());

        let pool = WriterPool::open(&config, &access).expect("open 1-slot sqlite writer pool");
        pool.with_conn_retrying_stale_inlined_blocking(&config, &access, |conn| {
            DuckLakeWriter::ensure_table_with_conn(conn, &scope, "traces", None)
        })
        .expect("ensure initial v1 traces table");
        assert_eq!(lock_ignoring_poison(&pool.conns[0]).generation, 1);

        // 1–4) Inject genuine typed stale-inlined DuckDB error on attempt 1 -> slot rebuilds ->
        //      attempt 2 runs additive promotion DDL and succeeds!
        let attempts = AtomicUsize::new(0);
        let scope_for_promo = scope.clone();
        pool.with_conn_retrying_stale_inlined_blocking(&config, &access, move |conn| {
            let n = attempts.fetch_add(1, Ordering::SeqCst) + 1;
            if n == 1 {
                return Err(make_typed_stale_inlined_err());
            }
            DuckLakeWriter::ensure_table_with_conn(conn, &scope_for_promo, "traces", None)?;
            let qualified =
                crate::storage::ducklake::ducklake_qualified_table_name(&scope_for_promo, "traces");
            conn.execute_batch(&crate::sql::writer::add_column_sql(
                &qualified,
                "\"ws_custom_tier\"",
                "VARCHAR",
            ))?;
            Ok(n)
        })
        .map(|final_attempt| {
            assert_eq!(final_attempt, 2, "must succeed on retry attempt 2");
        })
        .expect("retried promotion must succeed after slot rebuild");

        assert_eq!(
            lock_ignoring_poison(&pool.conns[0]).generation,
            2,
            "affected writer slot must have received a fresh attachment (generation 1 -> 2)"
        );

        // 4–5) Subsequent request reuses the recovered slot (generation stays 2) and observes
        //      physical promoted column `ws_custom_tier` on `traces`!
        let follow_up_attempts = AtomicUsize::new(0);
        let scope_for_check = scope.clone();
        let has_col = pool
            .with_conn_retrying_stale_inlined_blocking(&config, &access, move |conn| {
                follow_up_attempts.fetch_add(1, Ordering::SeqCst);
                let qualified = crate::storage::ducklake::ducklake_qualified_table_name(
                    &scope_for_check,
                    "traces",
                );
                let cols = crate::storage::schema::describe_table_column_details(conn, &qualified)?;
                Ok(cols.contains_key("ws_custom_tier"))
            })
            .expect("follow-up describe on recovered slot");
        assert!(
            has_col,
            "physical promoted column ws_custom_tier must exist"
        );
        assert_eq!(
            lock_ignoring_poison(&pool.conns[0]).generation,
            2,
            "healthy follow-up request must reuse recovered slot without rebuilding"
        );

        // 6) Deterministic §1.4 Fail-Closed error executes STRICTLY ONCE (0 retries, 0 rebuilds)!
        let fail_closed_attempts = AtomicUsize::new(0);
        let err = pool
            .with_conn_retrying_stale_inlined_blocking(&config, &access, |_conn| {
                fail_closed_attempts.fetch_add(1, Ordering::SeqCst);
                Err::<(), _>(anyhow!(
                    "clean-catalog startup preflight failed for softprobe.main.traces: found 1 row(s) with NULL or invalid ingest_provenance"
                ))
            })
            .expect_err("deterministic §1.4 error must fail closed");
        assert!(err
            .to_string()
            .contains("NULL or invalid ingest_provenance"));
        assert_eq!(
            fail_closed_attempts.load(Ordering::SeqCst),
            1,
            "deterministic §1.4 Fail-Closed violation MUST execute strictly 1 attempt (0 retries)"
        );
        assert_eq!(
            lock_ignoring_poison(&pool.conns[0]).generation,
            2,
            "deterministic §1.4 violation MUST NOT rebuild writer slot"
        );
    }

    #[test]
    fn rollback_failure_invalidates_writer_slot_while_preserving_original_cause() {
        let orig = duckdb::Error::DuckDBFailure(
            duckdb::ffi::Error {
                code: duckdb::ffi::ErrorCode::Unknown,
                extended_code: 1,
            },
            Some("Constraint Error: NOT NULL constraint failed".to_string()),
        );
        let wrapped = anyhow::Error::new(orig).context(RollbackInvalidatedSlot(
            "DuckLake write failed for traces: Constraint Error (rollback failed: Connection Error)"
                .to_string(),
        ));
        assert!(
            writer_conn_needs_rebuild(&wrapped),
            "failed ROLLBACK must force writer slot invalidation"
        );
        assert!(
            !is_stale_ducklake_inlined_data_error(&wrapped),
            "ordinary write error with failed rollback must not be misclassified as stale inlined table"
        );
        let ddb = wrapped
            .chain()
            .find_map(|cause| cause.downcast_ref::<duckdb::Error>())
            .expect("original typed duckdb::Error must survive RollbackInvalidatedSlot wrapper");
        assert!(ddb.to_string().contains("Constraint Error"));
    }
}
