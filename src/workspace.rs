// ============================================================================
// WORKSPACE BINDING CONSTITUTION (HARD RULE)
// Workspace identity appears only at auth -> WorkspaceContext mapping.
// Operational APIs MUST NOT accept workspace_id or scope parameters.
// ============================================================================

//! Per-workspace [`WorkspaceContext`] cache and lifecycle management.

use crate::authn::WorkspaceAuth;
use crate::catalog_sessions::CatalogSessions;
use crate::config::{Config, DuckLakeConfig};
use crate::control_plane::{AdminEngine, ControlPlaneRuntime};
use crate::ingest::IngestEngine;
use crate::promotion::{
    business_manifest_from_row, business_spec_activation, ensure_promotion_metadata_tables,
    load_active_telemetry_columns_manifests, run_business_apply, run_telemetry_apply,
    telemetry_spec_activation, BusinessApplyError, BusinessTableManifest, PromotionSpecActivation,
    PromotionSpecLoadError, TelemetryColumnsManifest,
};
use crate::query::QueryEngine;
use crate::storage::ducklake::{DuckLakeAccess, PhysicalScope};
use crate::workspace_scope::{effective_workspace_id, WorkspaceBinding, WorkspaceScopeMode};
use anyhow::{anyhow, bail, Context, Result};
use dashmap::DashMap;
use deadpool_postgres::{Manager, ManagerConfig, Pool, RecyclingMethod};
use std::future::Future;
#[cfg(test)]
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::sync::Mutex;
use tokio_postgres::NoTls;

pub type WorkspaceId = String;

const POSTGRES_IDENTIFIER_MAX_BYTES: usize = 63;

fn validate_metadata_schema_name(schema: &str) -> Result<()> {
    if schema.len() > POSTGRES_IDENTIFIER_MAX_BYTES {
        bail!(
            "ducklake metadata schema exceeds PostgreSQL's {}-byte identifier limit",
            POSTGRES_IDENTIFIER_MAX_BYTES
        );
    }
    Ok(())
}

/// One workspace's canonical bound ingest, admin, and query surfaces.
pub struct WorkspaceContext {
    workspace_id: String,
    binding: WorkspaceBinding,
    /// Stashed at build — never re-derived via a binding getter.
    physical: PhysicalScope,
    catalog_pool: Pool,
    ingest: Arc<IngestEngine>,
    admin: Arc<AdminEngine>,
    query: Arc<QueryEngine>,
}

/// Private catalog binding for session-summary SQL.
struct WorkspaceSummaryScope {
    pool: Pool,
    physical: PhysicalScope,
    workspace_id: Option<String>,
}

impl WorkspaceContext {
    /// Stable logical identity of this workspace-bound context.
    pub fn workspace_id(&self) -> &str {
        &self.workspace_id
    }

    pub fn ingest(&self) -> &Arc<IngestEngine> {
        &self.ingest
    }

    pub fn query(&self) -> &Arc<QueryEngine> {
        &self.query
    }

    pub fn admin(&self) -> &Arc<AdminEngine> {
        &self.admin
    }

    pub(crate) fn tag_index_reader(&self) -> crate::tag_index::TagIndexReader {
        crate::tag_index::TagIndexReader::new(
            self.catalog_pool.clone(),
            self.physical.pg_namespace(),
            &self.workspace_id,
        )
    }

    fn session_summary_scope(&self) -> WorkspaceSummaryScope {
        WorkspaceSummaryScope {
            pool: self.catalog_pool.clone(),
            physical: self.physical.clone(),
            workspace_id: (self.binding.mode == WorkspaceScopeMode::Shared)
                .then(|| self.binding.workspace_id.clone()),
        }
    }

    /// Lookup `[start_time, end_time]` for a session from Postgres `session_summary`.
    pub(crate) async fn lookup_session_summary_window(
        &self,
        session_id: &str,
    ) -> Result<
        Option<(chrono::DateTime<chrono::Utc>, chrono::DateTime<chrono::Utc>)>,
        crate::session_summary::SessionSummaryListError,
    > {
        let scope = self.session_summary_scope();
        crate::session_summary::lookup_session_summary_window_for_workspace(
            &scope.pool,
            scope.physical.pg_namespace(),
            scope.workspace_id.as_deref(),
            session_id,
        )
        .await
    }

    /// List sessions from Postgres `session_summary` for this workspace binding.
    pub(crate) async fn search_session_summary(
        &self,
        request: &crate::session_summary::list_query::SessionSearchRequest,
        limit: usize,
    ) -> Result<
        crate::session_summary::list_query::SessionSearchResponse,
        crate::session_summary::SessionSummaryListError,
    > {
        let scope = self.session_summary_scope();
        crate::session_summary::search_session_summary_for_workspace(
            &scope.pool,
            scope.physical.pg_namespace(),
            scope.workspace_id.as_deref(),
            request,
            limit,
        )
        .await
    }
}

/// Global cache: workspace_id -> workspace-bound context (unbounded until restart).
pub struct WorkspaceManager {
    config: Arc<Config>,
    workspaces: DashMap<String, Arc<WorkspaceContext>>,
    creation_locks: DashMap<String, Arc<Mutex<()>>>,
    scope_locks: DashMap<String, Arc<Mutex<()>>>,
    scope_initialization_lock: Mutex<()>,
    control_plane: Option<ControlPlaneRuntime>,
    scope_registry: DuckLakeScopeResolver,
    catalog_sessions: CatalogSessions,
    promotion_usage: Arc<crate::promotion_recommendations::AttrUsageTracker>,
    #[cfg(test)]
    build_counter: AtomicUsize,
}

impl WorkspaceManager {
    #[cfg(test)]
    pub(crate) fn for_auth_middleware_test() -> Self {
        let config = Arc::new(Config::default());
        let scope_registry = DuckLakeScopeResolver::build_pool(&config.ducklake)
            .expect("test PostgreSQL config should build without connecting");
        Self {
            catalog_sessions: CatalogSessions::new(Arc::clone(&config), scope_registry.clone()),
            promotion_usage: Arc::new(crate::promotion_recommendations::AttrUsageTracker::new()),
            config,
            workspaces: DashMap::new(),
            creation_locks: DashMap::new(),
            scope_locks: DashMap::new(),
            scope_initialization_lock: Mutex::new(()),
            control_plane: None,
            scope_registry,
            build_counter: AtomicUsize::new(0),
        }
    }

    /// Connect the catalog registry and build the process-wide workspace cache.
    pub async fn connect(
        config: Arc<Config>,
        control_plane: Option<ControlPlaneRuntime>,
    ) -> Result<Self> {
        Self::connect_with_roles(config, control_plane, &crate::roles::ThelakeRoleSet::all()).await
    }

    /// Connect the catalog registry and build a role-scoped workspace cache.
    pub async fn connect_with_roles(
        config: Arc<Config>,
        control_plane: Option<ControlPlaneRuntime>,
        roles: &crate::roles::ThelakeRoleSet,
    ) -> Result<Self> {
        let scope_registry = DuckLakeScopeResolver::connect(config.as_ref()).await?;
        Ok(Self {
            catalog_sessions: CatalogSessions::new_with_roles(
                Arc::clone(&config),
                scope_registry.clone(),
                roles,
            ),
            promotion_usage: Arc::new(crate::promotion_recommendations::AttrUsageTracker::new()),
            config,
            workspaces: DashMap::new(),
            creation_locks: DashMap::new(),
            scope_locks: DashMap::new(),
            scope_initialization_lock: Mutex::new(()),
            control_plane,
            scope_registry,
            #[cfg(test)]
            build_counter: AtomicUsize::new(0),
        })
    }

    pub fn promotion_usage(&self) -> &Arc<crate::promotion_recommendations::AttrUsageTracker> {
        &self.promotion_usage
    }

    pub fn control_plane(&self) -> Option<&ControlPlaneRuntime> {
        self.control_plane.as_ref()
    }

    pub fn config(&self) -> &Config {
        self.config.as_ref()
    }

    /// Role-aware readiness probe: probes `query` when enabled, otherwise
    /// `writer` or `maintenance` when enabled.
    pub(crate) async fn probe_ready(
        &self,
        ws: &WorkspaceContext,
        readiness_sql: crate::sql::trusted::TrustedSql,
    ) -> Result<()> {
        let pool = self.catalog_sessions.pool_for(&ws.physical).await?;
        if pool.lanes().query_lane {
            ws.query().execute_trusted(readiness_sql).await?;
            return Ok(());
        }
        pool.probe_non_query_ready(readiness_sql.as_str()).await
    }

    /// Open the physical lake from process config. Shared mode has one lake;
    /// this prepares it before any workspace is bound.
    pub async fn open_configured_lake(&self) -> Result<()> {
        self.ensure_scope_tables_locked(self.scope_registry.default_physical_scope())
            .await
    }

    /// Postgres lease store for the process catalog registry.
    pub fn lease_store(&self) -> crate::async_jobs::PostgresLeaseStore {
        crate::async_jobs::PostgresLeaseStore::from_resolver(&self.scope_registry)
    }

    /// Construct the process maintenance façade (owns a registry clone).
    pub async fn maintenance_engine(&self) -> Result<crate::compaction::MaintenanceEngine> {
        Ok(crate::compaction::MaintenanceEngine::new(
            self.config(),
            self.scope_registry.clone(),
            self.catalog_sessions.clone(),
        ))
    }

    /// Idempotently create or verify a workspace → physical-scope binding.
    ///
    /// Returns warehouse hints only — callers never receive [`PhysicalScope`].
    pub async fn provision_scope(
        &self,
        request: ScopeProvisioningRequest,
    ) -> Result<ScopeStorageHints> {
        let bound_id = effective_workspace_id(&request.scope_id).to_string();
        let scope = self.scope_registry.scope_for_provision(&request)?;
        let lock = self
            .scope_locks
            .entry(scope.id().registry_token().to_string())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone();
        let _scope_hold = lock.lock().await;
        self.with_scope_initialization_lock(&scope, async {
            let scope = self
                .scope_registry
                .provision_scope(request, scope.clone())
                .await?;
            self.scope_registry.ensure_scope_tables(&scope).await?;
            self.catalog_sessions.bind_workspace(&bound_id, &scope);
            Ok(ScopeStorageHints::from_physical(&scope))
        })
        .await
    }

    /// Resolve warehouse hints for an existing workspace binding.
    ///
    /// Prefer this over digging into physical-scope codecs from handlers.
    pub async fn scope_storage_hints(&self, scope_id: &str) -> Result<ScopeStorageHints> {
        let scope = self
            .scope_registry
            .resolve_scope_without_tables(scope_id)
            .await?;
        self.ensure_scope_tables_locked(&scope).await?;
        Ok(ScopeStorageHints::from_physical(&scope))
    }

    /// Resolve an existing workspace binding's physical scope (crate-internal).
    pub(crate) async fn resolve_scope(&self, scope_id: &str) -> Result<PhysicalScope> {
        let scope = self
            .scope_registry
            .resolve_scope_without_tables(scope_id)
            .await?;
        self.ensure_scope_tables_locked(&scope).await?;
        Ok(scope)
    }

    async fn ensure_scope_tables_locked(&self, scope: &PhysicalScope) -> Result<()> {
        self.ensure_scope_tables_with_lock_token(scope, scope.id().registry_token().to_string())
            .await
    }

    async fn ensure_scope_tables_with_lock_token(
        &self,
        scope: &PhysicalScope,
        lock_token: String,
    ) -> Result<()> {
        let lock = self.scope_lock(lock_token);
        let _scope_hold = lock.lock().await;
        self.with_scope_initialization_lock(scope, self.scope_registry.ensure_scope_tables(scope))
            .await
    }

    async fn with_scope_initialization_lock<T>(
        &self,
        scope: &PhysicalScope,
        action: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        let _manager_initialization = self.scope_initialization_lock.lock().await;
        self.scope_registry
            .with_scope_initialization_lock(scope, action)
            .await
    }

    fn scope_lock(&self, lock_token: String) -> Arc<Mutex<()>> {
        self.scope_locks
            .entry(lock_token)
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }

    /// Build DuckLake connection material for isolated-mode workspaces.
    ///
    /// Shared mode refuses — direct catalog credentials are not exposed.
    pub async fn ducklake_connection_material_for(
        &self,
        auth: &WorkspaceAuth,
    ) -> Result<DuckLakeConnectionMaterial, String> {
        if self.config.ducklake.workspace_scope_mode == WorkspaceScopeMode::Shared {
            return Err(
                "direct DuckLake connection material is unavailable in shared scope mode".into(),
            );
        }
        let scope = self
            .resolve_scope(&auth.workspace_id)
            .await
            .map_err(|err| err.to_string())?;
        DuckLakeConnectionMaterial::from_workspace_scope(auth, &scope, self.config.as_ref())
    }

    pub fn list_cached_workspace_ids(&self) -> Vec<String> {
        self.workspaces.iter().map(|e| e.key().clone()).collect()
    }

    /// Return a cached workspace context without building (for opportunistic gauges).
    pub fn cached_workspace(&self, workspace_id: &str) -> Option<Arc<WorkspaceContext>> {
        self.workspaces.get(workspace_id).map(|e| e.clone())
    }

    /// Drop cached workspace context and evict any isolated catalog pool.
    pub fn invalidate(&self, workspace_id: &str) {
        let bound_id = effective_workspace_id(workspace_id);
        if let Some((_, ws)) = self.workspaces.remove(workspace_id) {
            self.catalog_sessions.evict(&ws.physical);
        }
        if bound_id != workspace_id {
            if let Some((_, ws)) = self.workspaces.remove(bound_id) {
                self.catalog_sessions.evict(&ws.physical);
            }
        }
        self.catalog_sessions.evict_workspace(bound_id);
    }

    /// Mark one workspace for deletion without waiting for physical cleanup.
    ///
    /// The durable registry tombstone is also the purge queue. A background
    /// leased job completes the physical purge after the configured reader
    /// safety grace, including after a process restart.
    pub async fn request_shared_workspace_deletion(&self, workspace_id: &str) -> Result<String> {
        if self.config.ducklake.workspace_scope_mode != WorkspaceScopeMode::Shared {
            bail!("workspace data deletion requires shared workspace scope mode");
        }

        let scope = self.scope_registry.default_physical_scope.clone();
        let lock_token = scope.id().registry_token().to_string();
        let lock = self.scope_lock(lock_token);
        let _scope_hold = lock.lock().await;

        // Transition the binding to a durable tombstone first. This makes
        // retries safe even if a prior purge stopped halfway through.
        {
            let mut client = self.scope_registry.pool.get().await?;
            let transaction = client.transaction().await?;
            let physical_scope_id = self
                .scope_registry
                .insert_physical_scope(&transaction, &scope)
                .await?;
            let tombstone_sql =
                crate::sql::maintenance::workspace_purge::workspace_binding_tombstone_sql(
                    self.scope_registry.registry_schema(),
                );
            transaction
                .execute(&tombstone_sql, &[&workspace_id, &physical_scope_id])
                .await?;
            transaction.commit().await?;
        }
        self.invalidate(workspace_id);

        self.shared_workspace_deletion_status(workspace_id)
            .await?
            .ok_or_else(|| anyhow!("workspace deletion tombstone was not recorded: {workspace_id}"))
    }

    /// Durable lifecycle status for a shared workspace deletion.
    pub async fn shared_workspace_deletion_status(
        &self,
        workspace_id: &str,
    ) -> Result<Option<String>> {
        if self.config.ducklake.workspace_scope_mode != WorkspaceScopeMode::Shared {
            bail!("workspace deletion status requires shared workspace scope mode");
        }
        let client = self.scope_registry.pool.get().await?;
        let status_sql =
            crate::sql::maintenance::workspace_purge::workspace_binding_deletion_status_sql(
                self.scope_registry.registry_schema(),
            );
        let row = client.query_opt(&status_sql, &[&workspace_id]).await?;
        Ok(row.map(|row| row.get::<_, String>(0)))
    }

    /// Workspaces whose tombstones still need background physical cleanup.
    pub async fn pending_shared_workspace_deletions(&self) -> Result<Vec<String>> {
        if self.config.ducklake.workspace_scope_mode != WorkspaceScopeMode::Shared {
            return Ok(Vec::new());
        }
        let client = self.scope_registry.pool.get().await?;
        let pending_sql =
            crate::sql::maintenance::workspace_purge::workspace_binding_pending_deletions_sql(
                self.scope_registry.registry_schema(),
            );
        Ok(client
            .query(&pending_sql, &[])
            .await?
            .into_iter()
            .map(|row| row.get::<_, String>(0))
            .collect())
    }

    /// Finish the physical and summary-index cleanup for a durable tombstone.
    /// Safe to retry after process interruption; the tombstone is only marked
    /// deleted after every cleanup step succeeds.
    pub async fn process_shared_workspace_deletion(&self, workspace_id: &str) -> Result<()> {
        if self.config.ducklake.workspace_scope_mode != WorkspaceScopeMode::Shared {
            bail!("workspace data deletion requires shared workspace scope mode");
        }
        let scope = self.scope_registry.default_physical_scope.clone();
        let status = self
            .shared_workspace_deletion_status(workspace_id)
            .await?
            .ok_or_else(|| anyhow!("workspace deletion was not requested: {workspace_id}"))?;
        if status == "deleted" {
            return Ok(());
        }
        if status != "deleting" {
            bail!("workspace is not pending deletion: {workspace_id}");
        }

        let maintenance = self.maintenance_engine().await?;
        maintenance.purge_shared_workspace(workspace_id).await?;

        // Session search has a Postgres summary index alongside DuckLake.
        // Keep its cleanup in the same operation and make retries harmless.
        let mut client = self.scope_registry.pool.get().await?;
        let transaction = client.transaction().await?;
        for table in [
            "session_summary",
            "session_summary_dirty",
            "tag_index",
            "tag_value_index",
        ] {
            let delete_sql = crate::sql::maintenance::workspace_purge::workspace_summary_delete_sql(
                scope.pg_namespace(),
                table,
            );
            transaction.execute(&delete_sql, &[&workspace_id]).await?;
        }
        let mark_deleted_sql =
            crate::sql::maintenance::workspace_purge::workspace_binding_mark_deleted_sql(
                self.scope_registry.registry_schema(),
            );
        transaction
            .execute(&mark_deleted_sql, &[&workspace_id])
            .await?;
        transaction.commit().await?;

        Ok(())
    }

    #[doc(hidden)]
    pub fn catalog_pool_count_for_test(&self) -> usize {
        self.catalog_sessions.pool_count_for_test()
    }

    #[doc(hidden)]
    pub fn catalog_session_count_for_test(&self) -> usize {
        self.catalog_sessions.session_count_for_test()
    }

    #[cfg(test)]
    pub fn build_count(&self) -> usize {
        self.build_counter.load(Ordering::Relaxed)
    }

    /// Resolve registry scope (when configured) and return or construct a cached [`WorkspaceContext`].
    pub async fn workspace_for(&self, workspace_id: &str) -> Result<Arc<WorkspaceContext>> {
        if let Some(r) = self.workspaces.get(workspace_id) {
            return Ok(r.clone());
        }
        let lock = self
            .creation_locks
            .entry(workspace_id.to_string())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone();
        let _hold = lock.lock().await;
        if let Some(r) = self.workspaces.get(workspace_id) {
            return Ok(r.clone());
        }
        let ws = self.build_workspace(workspace_id).await?;
        self.workspaces.insert(workspace_id.to_string(), ws.clone());
        Ok(ws)
    }

    pub async fn workspace_for_auth(&self, auth: &WorkspaceAuth) -> Result<Arc<WorkspaceContext>> {
        self.workspace_for(&auth.workspace_id).await
    }

    async fn build_workspace(&self, workspace_id: &str) -> Result<Arc<WorkspaceContext>> {
        #[cfg(test)]
        self.build_counter.fetch_add(1, Ordering::Relaxed);

        let bound_workspace_id = effective_workspace_id(workspace_id);

        let resolver = &self.scope_registry;
        let binding = resolver
            .resolve_or_create_binding(bound_workspace_id)
            .await?;
        let physical = DuckLakeAccess::Workspace(binding.clone())
            .physical_scope()
            .clone();
        let scope_lock = self.scope_lock(binding.registry_lock_token());
        let _scope_hold = scope_lock.lock().await;
        self.with_scope_initialization_lock(&physical, async {
            resolver.ensure_scope_tables(&physical).await?;
            let counts_toward_liveness = true;

            let pool = self.catalog_sessions.pool_for(&physical).await?;
            let ingest = IngestEngine::bound(
                self.config.as_ref(),
                resolver.clone(),
                binding.clone(),
                Arc::clone(&pool),
            )?;
            let query = Arc::new(QueryEngine::bind(
                pool,
                bound_workspace_id,
                counts_toward_liveness,
            )?);
            let admin = Arc::new(AdminEngine::new(
                ingest.writer_handle().clone(),
                resolver.clone(),
            ));
            self.catalog_sessions
                .bind_workspace(bound_workspace_id, &physical);
            Ok(Arc::new(WorkspaceContext {
                workspace_id: bound_workspace_id.to_string(),
                binding,
                physical: physical.clone(),
                catalog_pool: resolver.pool().clone(),
                ingest,
                admin,
                query,
            }))
        })
        .await
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScopeProvisioningRequest {
    pub scope_id: String,
    pub metadata_schema: String,
    pub data_path: String,
}

/// Public warehouse hints for a provisioned workspace (no physical-scope codecs).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScopeStorageHints {
    pub metadata_schema: String,
    pub data_path: String,
}

impl ScopeStorageHints {
    fn from_physical(scope: &PhysicalScope) -> Self {
        Self {
            metadata_schema: scope.pg_namespace().to_string(),
            data_path: scope.warehouse_uri().to_string(),
        }
    }

    pub fn matches_warehouse_hints(&self, metadata_schema: &str, data_path: &str) -> bool {
        self.metadata_schema == metadata_schema && self.data_path == data_path
    }
}

/// DuckLake connection credentials returned by the control API (isolated mode).
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DuckLakeConnectionMaterial {
    pub version: u8,
    pub workspace_id: String,
    pub ducklake_pg_uri: String,
    pub ducklake_metadata_schema: String,
    pub ducklake_data_path: String,
    pub gcs_bucket: String,
    /// Object-store access key (`GCS_HMAC_*` for `gs://`, `AWS_ACCESS_KEY_ID` for `s3://`).
    pub gcs_hmac_access_key_id: String,
    /// Object-store secret (`GCS_HMAC_SECRET` / `AWS_SECRET_ACCESS_KEY`).
    pub gcs_hmac_secret: String,
    /// Optional STS / EC2 role session token for `s3://` (`AWS_SESSION_TOKEN`).
    pub session_token: String,
    pub schema_version: String,
}

impl DuckLakeConnectionMaterial {
    pub(crate) fn from_workspace_scope(
        auth: &WorkspaceAuth,
        scope: &PhysicalScope,
        config: &Config,
    ) -> Result<Self, String> {
        let ducklake_pg_uri = if scope.catalog_dsn().trim().is_empty() {
            strip_postgres_uri_prefix(&config.ducklake.metadata_path)
        } else {
            strip_postgres_uri_prefix(scope.catalog_dsn())
        };
        let ducklake_data_path = scope.warehouse_uri().to_owned();
        let ducklake_metadata_schema = scope.pg_namespace().to_owned();
        let creds = config.resolve_object_store_credentials(&ducklake_data_path);

        if ducklake_pg_uri.trim().is_empty() {
            return Err("DuckLake Postgres metadata path is required".to_string());
        }
        if ducklake_data_path.trim().is_empty() {
            return Err("DuckLake data path is required".to_string());
        }
        if path_requires_object_store_creds(&ducklake_data_path) && !creds.is_complete() {
            return Err(
                "GCS/S3 DuckLake data path requires object-store credentials in the environment \
                 (GCS_HMAC_ACCESS_KEY_ID/GCS_HMAC_SECRET for gs://, or AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY for s3://)"
                    .to_string(),
            );
        }
        if auth.bucket_name.trim().is_empty() {
            return Err("auth is missing bucket_name".to_string());
        }

        Ok(Self {
            version: 1,
            workspace_id: auth.workspace_id.clone(),
            ducklake_pg_uri,
            ducklake_metadata_schema,
            ducklake_data_path,
            gcs_bucket: auth.bucket_name.clone(),
            gcs_hmac_access_key_id: creds.access_key_id.unwrap_or_default(),
            gcs_hmac_secret: creds.secret_access_key.unwrap_or_default(),
            session_token: creds.session_token.unwrap_or_default(),
            schema_version: "1".to_string(),
        })
    }
}

fn strip_postgres_uri_prefix(metadata_path: &str) -> String {
    let metadata_path = metadata_path.trim();
    if metadata_path.starts_with("postgres:") {
        metadata_path.trim_start_matches("postgres:").to_string()
    } else {
        metadata_path.to_string()
    }
}

fn path_requires_object_store_creds(data_path: &str) -> bool {
    let p = data_path.trim();
    p.starts_with("gs://") || p.starts_with("s3://")
}

/// Process-wide Postgres registry for workspace → physical-scope bindings.
///
/// Owned only by [`WorkspaceManager`]. Not part of the public crate API —
/// request handlers use [`WorkspaceManager::workspace_for`]; admin/ops use the
/// manager facades (`provision_scope`, `catalog_pool`, …).
#[derive(Clone)]
pub(crate) struct DuckLakeScopeResolver {
    pool: Pool,
    default_physical_scope: PhysicalScope,
    workspace_scope_mode: WorkspaceScopeMode,
}

fn is_transient_postgres_startup_error(error: &anyhow::Error) -> bool {
    let msg = format!("{error:#}").to_ascii_lowercase();
    msg.contains("connection refused")
        || msg.contains("error connecting to server")
        || msg.contains("starting up")
        || msg.contains("connection reset")
        || msg.contains("closed")
        || msg.contains("timed out")
        || msg.contains("timeout")
        || msg.contains("dns")
        || msg.contains("failed to lookup address")
        || msg.contains("broken pipe")
}

impl DuckLakeScopeResolver {
    pub(crate) fn default_physical_scope(&self) -> &PhysicalScope {
        &self.default_physical_scope
    }

    pub(crate) fn pool(&self) -> &Pool {
        &self.pool
    }

    pub(crate) fn registry_schema(&self) -> &str {
        self.default_physical_scope.pg_namespace()
    }

    /// Always connects on the normal runtime path: `metadata_path` is the
    /// Postgres connection string for both the control-plane registry and the
    /// DuckLake catalog. There is no config flag to opt out.
    pub(crate) async fn connect(config: &Config) -> Result<Self> {
        let dl = &config.ducklake;
        let resolver = Self::build_pool(dl)?;
        let default_scope = resolver.default_physical_scope.clone();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        let mut backoff = std::time::Duration::from_millis(250);
        loop {
            let attempt = async {
                resolver
                    .with_scope_initialization_lock(&default_scope, async {
                        resolver.ensure_registry().await?;
                        resolver.ensure_scope().await
                    })
                    .await?;
                Ok::<(), anyhow::Error>(())
            }
            .await;
            match attempt {
                Ok(()) => return Ok(resolver),
                Err(error)
                    if is_transient_postgres_startup_error(&error)
                        && std::time::Instant::now() < deadline =>
                {
                    tracing::warn!(
                        error = %error,
                        retry_in_ms = backoff.as_millis() as u64,
                        "Postgres registry not ready yet; retrying connect"
                    );
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(std::time::Duration::from_secs(2));
                }
                Err(error) => return Err(error),
            }
        }
    }

    fn build_pool(dl: &DuckLakeConfig) -> Result<Self> {
        let mut pg = tokio_postgres::Config::new();
        parse_postgres_kv_config(&mut pg, &dl.metadata_path)?;
        let mgr_config = ManagerConfig {
            recycling_method: RecyclingMethod::Fast,
        };
        let mgr = Manager::from_config(pg.clone(), NoTls, mgr_config.clone());
        let pool = Pool::builder(mgr).max_size(8).build()?;
        Ok(Self {
            pool,
            default_physical_scope: PhysicalScope::from_ducklake(dl),
            workspace_scope_mode: dl.workspace_scope_mode,
        })
    }

    async fn ensure_scope(&self) -> Result<()> {
        self.ensure_scope_tables(&self.default_physical_scope).await
    }

    async fn with_scope_initialization_lock<T>(
        &self,
        scope: &PhysicalScope,
        action: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        let mut client = self.pool.get().await?;
        let transaction = client.transaction().await?;
        let scope_token = scope.id().registry_token().to_string();
        transaction
            .query_one(
                "SELECT pg_advisory_xact_lock(hashtextextended($1, 0));",
                &[&scope_token],
            )
            .await?;
        let result = action.await;
        transaction.commit().await?;
        result
    }

    async fn ensure_registry(&self) -> Result<()> {
        let client = self.pool.get().await?;
        let registry_ddl = include_str!("sql/schema/runtime_control.sql")
            .replace("{{schema}}", &quote_pg_ident(self.registry_schema()));
        client.batch_execute(&registry_ddl).await.map_err(|error| {
            anyhow!(
                "failed to initialize registry schema {}: {error}",
                self.registry_schema()
            )
        })?;
        Ok(())
    }

    async fn insert_physical_scope(
        &self,
        client: &impl deadpool_postgres::GenericClient,
        physical: &PhysicalScope,
    ) -> Result<String> {
        let physical_scope_id = physical.id().registry_token().to_string();
        let inserted = client
            .query_opt(
                &format!(
                    r#"INSERT INTO {}.physical_scope
  (physical_scope_id, metadata_path, ducklake_metadata_schema, data_path, catalog_alias)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT DO NOTHING
RETURNING physical_scope_id;"#,
                    quote_pg_ident(self.registry_schema())
                ),
                &[
                    &physical_scope_id,
                    &physical.catalog_dsn(),
                    &physical.pg_namespace(),
                    &physical.warehouse_uri(),
                    &physical.attach_alias(),
                ],
            )
            .await?;
        if let Some(row) = inserted {
            return Ok(row.get(0));
        }
        let existing = client
            .query_opt(
                &format!(
                    "SELECT physical_scope_id FROM {}.physical_scope \
                     WHERE metadata_path = $1 AND catalog_alias = $2 \
                       AND ducklake_metadata_schema = $3 AND data_path = $4;",
                    quote_pg_ident(self.registry_schema())
                ),
                &[
                    &physical.catalog_dsn(),
                    &physical.attach_alias(),
                    &physical.pg_namespace(),
                    &physical.warehouse_uri(),
                ],
            )
            .await?;
        let Some(row) = existing else {
            bail!("physical-scope identity token conflicts with other scope data");
        };
        let existing_id: String = row.get(0);
        client
            .execute(
                &format!(
                    "UPDATE {}.physical_scope SET updated_at = NOW() WHERE physical_scope_id = $1;",
                    quote_pg_ident(self.registry_schema())
                ),
                &[&existing_id],
            )
            .await?;
        Ok(existing_id)
    }

    async fn ensure_scope_tables(&self, scope: &PhysicalScope) -> Result<()> {
        let client = self.pool.get().await?;
        ensure_promotion_metadata_tables(&client, scope.pg_namespace())
            .await
            .context("failed to initialize promotion metadata tables")?;
        if self.workspace_scope_mode == WorkspaceScopeMode::Shared {
            crate::session_summary::ensure_shared_session_summary_tables(
                &client,
                scope.pg_namespace(),
            )
            .await?;
            crate::session_summary::validate_shared_session_summary_tables(
                &client,
                scope.pg_namespace(),
            )
            .await?;
        } else {
            crate::session_summary::ensure_session_summary_tables(&client, scope.pg_namespace())
                .await
                .context("failed to initialize session summary tables")?;
        }
        crate::tag_index::ensure_tag_index_table(&client, scope.pg_namespace())
            .await
            .context("failed to initialize tag_index table")?;
        drop(client);
        // Product-hot activation belongs to scope initialization so summary
        // jobs remain correct even when periodic maintenance is disabled.
        crate::session_summary::ensure_product_hot_attrs_for_scope(self, scope).await?;
        Ok(())
    }

    /// Resolve a workspace binding. Every id requires a `workspace_scope_binding` row.
    pub async fn resolve_or_create_binding(&self, workspace_id: &str) -> Result<WorkspaceBinding> {
        self.resolve_binding(workspace_id).await
    }

    async fn resolve_binding(&self, workspace_id: &str) -> Result<WorkspaceBinding> {
        let client = self.pool.get().await?;
        let sql = crate::sql::maintenance::workspace_purge::workspace_binding_resolve_sql(
            self.registry_schema(),
        );
        let row = client.query_opt(&sql, &[&workspace_id]).await?;
        let Some(row) = row else {
            bail!("unknown scope: {workspace_id}");
        };
        let physical =
            PhysicalScope::from_registry_row(row.get(0), row.get(1), row.get(2), row.get(3));
        WorkspaceBinding::new(workspace_id, physical, self.workspace_scope_mode).map_err(Into::into)
    }

    async fn resolve_scope_legacy(&self, scope_id: &str) -> Result<PhysicalScope> {
        Ok(
            DuckLakeAccess::Workspace(self.resolve_binding(scope_id).await?)
                .physical_scope()
                .clone(),
        )
    }

    pub(crate) async fn resolve_scope_without_tables(
        &self,
        scope_id: &str,
    ) -> Result<PhysicalScope> {
        self.resolve_scope_legacy(scope_id).await
    }

    /// Idempotently create or verify a scope registry entry and its metadata tables.
    fn scope_for_provision(&self, request: &ScopeProvisioningRequest) -> Result<PhysicalScope> {
        if request.scope_id.trim().is_empty() {
            bail!("scope_id is required");
        }
        if request.metadata_schema.trim().is_empty() {
            bail!("ducklake metadata schema is required");
        }
        validate_metadata_schema_name(&request.metadata_schema)?;
        if request.data_path.trim().is_empty() {
            bail!("ducklake data path is required");
        }

        Ok(match self.workspace_scope_mode {
            WorkspaceScopeMode::Isolated => PhysicalScope::from_provision(
                &self.default_physical_scope,
                request.metadata_schema.clone(),
                request.data_path.clone(),
            ),
            WorkspaceScopeMode::Shared => self.default_physical_scope.clone(),
        })
    }

    pub async fn provision_scope(
        &self,
        request: ScopeProvisioningRequest,
        scope: PhysicalScope,
    ) -> Result<PhysicalScope> {
        // Records workspace_scope_binding. Shared mode points the row at the
        // configured physical scope. Request resolution reads this row.
        let mut client = self.pool.get().await?;
        let physical = scope.clone();
        let transaction = client.transaction().await?;
        let physical_scope_id = self.insert_physical_scope(&transaction, &physical).await?;
        let provision_sql =
            crate::sql::maintenance::workspace_purge::workspace_binding_provision_sql(
                self.registry_schema(),
            );
        let row = transaction
            .query_opt(&provision_sql, &[&request.scope_id, &physical_scope_id])
            .await?;
        if row.is_none() {
            bail!("scope conflict for scope {}", request.scope_id);
        }
        transaction.commit().await?;

        Ok(scope)
    }

    /// List all provisioned DuckLake scopes from the registry (for maintenance).
    /// Returns `(scope_id, scope)` — `scope_id` is the tenant id used for ops labels.
    pub async fn list_scopes(&self) -> Result<Vec<(String, PhysicalScope)>> {
        let client = self.pool.get().await?;
        let list_sql = crate::sql::maintenance::workspace_purge::workspace_binding_list_sql(
            self.registry_schema(),
        );
        let rows = client.query(&list_sql, &[]).await?;
        Ok(rows
            .into_iter()
            .map(|row| {
                (
                    row.get::<_, String>(0),
                    PhysicalScope::from_registry_row(
                        row.get(1),
                        row.get(2),
                        row.get(3),
                        row.get(4),
                    ),
                )
            })
            .collect())
    }

    /// Load active telemetry promotion manifests for a bound metadata schema.
    pub(crate) async fn load_active_telemetry_columns_manifests_for_scope(
        &self,
        metadata_schema: &str,
    ) -> Result<Vec<TelemetryColumnsManifest>> {
        let client = self.pool.get().await?;
        let manifests = load_active_telemetry_columns_manifests(&client, metadata_schema)
            .await
            .map_err(map_spec_load_error)?;
        Ok(manifests)
    }

    /// Load every active business-table promotion for a bound metadata schema.
    pub(crate) async fn load_active_business_table_manifests_for_scope(
        &self,
        metadata_schema: &str,
    ) -> Result<Vec<BusinessTableManifest>> {
        let client = self.pool.get().await?;
        let schema = quote_pg_ident(metadata_schema);
        let rows = client
            .query(
                &format!(
                    r#"SELECT spec_id, manifest_json FROM {schema}.promotion_specs
WHERE status = 'active' AND target_kind = 'business_table';"#
                ),
                &[],
            )
            .await?;
        let manifests = rows
            .into_iter()
            .map(|row| {
                let spec_id: String = row.get(0);
                let manifest_json: String = row.get(1);
                business_manifest_from_row(&spec_id, &manifest_json).map_err(map_spec_load_error)
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(manifests.into_iter().flatten().collect())
    }

    async fn activate_spec_tx(
        tx: &deadpool_postgres::Transaction<'_>,
        metadata_schema: &str,
        manifest_yaml: &str,
        activation: &PromotionSpecActivation,
        superseded_spec_ids: &[String],
    ) -> Result<String> {
        let schema = metadata_schema.replace('"', "\"\"");
        if !superseded_spec_ids.is_empty() {
            tx.execute(
                &include_str!("sql/schema/promotion_specs_deactivate_by_ids.sql")
                    .replace("{{schema}}", &schema),
                &[
                    &activation.target_kind,
                    &superseded_spec_ids,
                    &activation.spec_id,
                ],
            )
            .await?;
        }
        tx.execute(
            &include_str!("sql/schema/promotion_specs_deactivate.sql")
                .replace("{{schema}}", &schema),
            &[
                &activation.target_kind,
                &activation.target_tables,
                &activation.spec_id,
            ],
        )
        .await?;
        tx.execute(
            &format!(
                r#"INSERT INTO "{schema}".promotion_specs
  (spec_id, spec_version, target_kind, target_tables, manifest_json, manifest_hash, status)
VALUES ($1, 'softprobe.promotion.v1', $2, $3, $4, $5, 'active')
ON CONFLICT (spec_id) DO UPDATE SET
  target_kind = EXCLUDED.target_kind,
  target_tables = EXCLUDED.target_tables,
  manifest_json = EXCLUDED.manifest_json,
  manifest_hash = EXCLUDED.manifest_hash,
  status = 'active',
  applied_at = NOW();"#
            ),
            &[
                &activation.spec_id,
                &activation.target_kind,
                &activation.target_tables,
                &manifest_yaml,
                &activation.manifest_hash,
            ],
        )
        .await?;
        Ok(activation.spec_id.clone())
    }

    async fn load_business_manifest_tx(
        tx: &deadpool_postgres::Transaction<'_>,
        metadata_schema: &str,
        table_name: &str,
    ) -> Result<Option<BusinessTableManifest>> {
        let schema = metadata_schema.replace('"', "\"\"");
        let rows = tx
            .query(
                &format!(
                    r#"SELECT spec_id, manifest_json FROM "{schema}".promotion_specs
WHERE status = 'active' AND target_kind = 'business_table' AND target_tables = $1
ORDER BY applied_at DESC
LIMIT 1;"#
                ),
                &[&table_name],
            )
            .await?;
        let Some(row) = rows.first() else {
            return Ok(None);
        };
        let spec_id: String = row.get(0);
        let manifest_json: String = row.get(1);
        business_manifest_from_row(&spec_id, &manifest_json).map_err(map_spec_load_error)
    }

    async fn lock_promotion_tx(
        tx: &deadpool_postgres::Transaction<'_>,
        metadata_schema: &str,
        lock_suffix: &str,
    ) -> Result<()> {
        tx.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended($1, 0));",
            &[&format!("{metadata_schema}:{lock_suffix}")],
        )
        .await?;
        Ok(())
    }

    /// Low-level metadata operation used by resolver-isolation tests and maintenance tooling.
    /// Runtime apply uses [`Self::apply_telemetry_promotion_guarded`] instead.
    pub(crate) async fn record_active_telemetry_promotion_spec(
        &self,
        metadata_schema: &str,
        manifest_yaml: &str,
        target_tables: &[String],
    ) -> Result<String> {
        let mut client = self.pool.get().await?;
        let tx = client.transaction().await?;
        Self::lock_promotion_tx(&tx, metadata_schema, "telemetry_columns").await?;
        let activation = telemetry_spec_activation(manifest_yaml, target_tables);
        let existing_rows = Self::load_active_telemetry_manifests_tx(&tx, metadata_schema).await?;
        let superseded_spec_ids =
            if let Ok(crate::promotion::PromotionManifest::TelemetryColumns(incoming)) =
                crate::promotion::parse_promotion_manifest(manifest_yaml)
            {
                let target_family =
                    crate::promotion::canonicalize_telemetry_tables(&incoming.target.tables);
                existing_rows
                    .iter()
                    .filter(|(sid, m)| {
                        sid != &activation.spec_id
                            && crate::promotion::canonicalize_telemetry_tables(&m.target.tables)
                                == target_family
                    })
                    .map(|(sid, _)| sid.clone())
                    .collect::<Vec<_>>()
            } else {
                Vec::new()
            };
        let spec_id = Self::activate_spec_tx(
            &tx,
            metadata_schema,
            manifest_yaml,
            &activation,
            &superseded_spec_ids,
        )
        .await?;
        let final_rows = Self::load_active_telemetry_manifests_tx(&tx, metadata_schema).await?;
        let final_manifests: Vec<TelemetryColumnsManifest> =
            final_rows.into_iter().map(|(_, m)| m).collect();
        crate::promotion::validate_active_telemetry_manifests_consistent(&final_manifests)
            .map_err(anyhow::Error::new)?;
        tx.commit().await?;
        Ok(spec_id)
    }

    async fn load_active_telemetry_manifests_tx(
        tx: &deadpool_postgres::Transaction<'_>,
        metadata_schema: &str,
    ) -> Result<Vec<(String, TelemetryColumnsManifest)>> {
        let schema = metadata_schema.replace('"', "\"\"");
        let rows = tx
            .query(
                &include_str!("sql/schema/promotion_specs_load_active_telemetry.sql")
                    .replace("{{schema}}", &schema),
                &[],
            )
            .await?;
        let mut manifests = Vec::new();
        for row in rows {
            let spec_id: String = row.get(0);
            let manifest_json: String = row.get(1);
            if let Some(manifest) =
                crate::promotion::telemetry_manifest_from_row(&spec_id, &manifest_json)
                    .map_err(map_spec_load_error)?
            {
                manifests.push((spec_id, manifest));
            }
        }
        Ok(manifests)
    }

    /// Apply telemetry DDL and activation through the shared lifecycle under a Postgres lock.
    ///
    /// Preserves compatible existing custom workspace promotions for the same target table family
    /// before executing pre-activation `DESCRIBE` checks and DDL (§4.1.A Step 5).
    pub(crate) async fn apply_telemetry_promotion_guarded<F, Fut>(
        &self,
        metadata_schema: &str,
        spec: &TelemetryColumnsManifest,
        target_tables: &[String],
        apply_ddl: F,
    ) -> Result<String>
    where
        F: FnOnce(TelemetryColumnsManifest) -> Fut,
        Fut: std::future::Future<Output = Result<()>>,
    {
        self.apply_telemetry_promotion_guarded_inner(
            metadata_schema,
            spec,
            target_tables,
            false,
            apply_ddl,
        )
        .await
    }

    /// Apply a strict column-delta telemetry promotion inside the Postgres transaction lock so
    /// concurrent approvals never carry a stale snapshot of unrelated existing columns (R2 P1-15).
    pub(crate) async fn apply_telemetry_promotion_delta_guarded<F, Fut>(
        &self,
        metadata_schema: &str,
        delta: &TelemetryColumnsManifest,
        target_tables: &[String],
        apply_ddl: F,
    ) -> Result<String>
    where
        F: FnOnce(TelemetryColumnsManifest) -> Fut,
        Fut: std::future::Future<Output = Result<()>>,
    {
        self.apply_telemetry_promotion_guarded_inner(
            metadata_schema,
            delta,
            target_tables,
            true,
            apply_ddl,
        )
        .await
    }

    async fn apply_telemetry_promotion_guarded_inner<F, Fut>(
        &self,
        metadata_schema: &str,
        spec: &TelemetryColumnsManifest,
        target_tables: &[String],
        strict_delta: bool,
        apply_ddl: F,
    ) -> Result<String>
    where
        F: FnOnce(TelemetryColumnsManifest) -> Fut,
        Fut: std::future::Future<Output = Result<()>>,
    {
        let mut client = self.pool.get().await?;
        let tx = client.transaction().await?;
        Self::lock_promotion_tx(&tx, metadata_schema, "telemetry_columns").await?;
        let existing_rows = Self::load_active_telemetry_manifests_tx(&tx, metadata_schema).await?;
        let existing: Vec<TelemetryColumnsManifest> =
            existing_rows.iter().map(|(_, m)| m.clone()).collect();
        // Validate the original live active set under lock BEFORE merging (R3 P1-09).
        crate::promotion::validate_active_telemetry_manifests_consistent(&existing)
            .map_err(anyhow::Error::new)?;
        let merged = if strict_delta {
            crate::promotion::merge_telemetry_promotion_delta(&existing, spec)
                .map_err(anyhow::Error::new)?
        } else {
            crate::promotion::merge_telemetry_promotion_preserving_custom(&existing, spec)
                .map_err(anyhow::Error::new)?
        };
        let merged_yaml = crate::promotion::telemetry_columns_manifest_to_yaml(&merged);
        let activation = telemetry_spec_activation(&merged_yaml, target_tables);
        // Resolve superseded row `spec_id`s using the EXACT SAME canonical parsed YAML table-family
        // identity used by merge so legacy active rows with blank or uncanonical PG `target_tables`
        // are cleanly deactivated instead of surviving as conflicting active rows (R3 P1-09).
        let canonical_merged_family =
            crate::promotion::canonicalize_telemetry_tables(&merged.target.tables);
        let superseded_spec_ids: Vec<String> = existing_rows
            .iter()
            .filter(|(sid, m)| {
                sid != &activation.spec_id
                    && crate::promotion::canonicalize_telemetry_tables(&m.target.tables)
                        == canonical_merged_family
            })
            .map(|(sid, _)| sid.clone())
            .collect();
        let merged_for_ddl = merged.clone();
        let spec_id = run_telemetry_apply(
            || apply_ddl(merged_for_ddl),
            || async {
                Self::activate_spec_tx(
                    &tx,
                    metadata_schema,
                    &merged_yaml,
                    &activation,
                    &superseded_spec_ids,
                )
                .await
            },
        )
        .await?;
        // Re-load and validate the ACTUAL resulting active manifest set inside `tx` before COMMIT
        // so conflicting active manifests can never be committed (R3 P1-09).
        let final_rows = Self::load_active_telemetry_manifests_tx(&tx, metadata_schema).await?;
        let final_manifests: Vec<TelemetryColumnsManifest> =
            final_rows.into_iter().map(|(_, m)| m).collect();
        crate::promotion::validate_active_telemetry_manifests_consistent(&final_manifests)
            .map_err(anyhow::Error::new)?;
        tx.commit().await?;
        Ok(spec_id)
    }

    /// Apply business load/validate/DDL/activation through the Postgres lifecycle.
    pub(crate) async fn apply_business_promotion_guarded<F, Fut>(
        &self,
        metadata_schema: &str,
        manifest_yaml: &str,
        spec: &BusinessTableManifest,
        apply_ddl: F,
    ) -> std::result::Result<String, BusinessApplyError>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<()>>,
    {
        let table_name = spec.target.table.as_str();
        let mut client = self.pool.get().await.map_err(anyhow_other)?;
        let tx = client.transaction().await.map_err(anyhow_other)?;
        Self::lock_promotion_tx(
            &tx,
            metadata_schema,
            &format!("business_table:{table_name}"),
        )
        .await
        .map_err(BusinessApplyError::Other)?;
        let activation = business_spec_activation(table_name, manifest_yaml);
        let spec_id = run_business_apply(
            spec,
            || async { Self::load_business_manifest_tx(&tx, metadata_schema, table_name).await },
            apply_ddl,
            || async {
                Self::activate_spec_tx(&tx, metadata_schema, manifest_yaml, &activation, &[]).await
            },
        )
        .await?;
        tx.commit().await.map_err(anyhow_other)?;
        Ok(spec_id)
    }
}

fn anyhow_other<E: std::error::Error + Send + Sync + 'static>(err: E) -> BusinessApplyError {
    BusinessApplyError::Other(anyhow!(err))
}

fn map_spec_load_error(err: PromotionSpecLoadError) -> anyhow::Error {
    match err {
        PromotionSpecLoadError::Postgres(e) => anyhow!(e),
        PromotionSpecLoadError::Backend(e) => anyhow!(e),
        PromotionSpecLoadError::InvalidRowManifest { spec_id, source } => {
            anyhow!("promotion spec {spec_id} is invalid: {source}")
        }
    }
}

pub(crate) use crate::storage::ducklake::{parse_postgres_kv_config, quote_pg_ident};

/// Config → [`PhysicalScope`] ingress only. Does not open a registry pool.
///
/// Prefer [`DuckLakeScopeResolver::default_physical_scope`] when a resolver
/// already exists; use this for bootstrap paths that only need identity.
pub(crate) fn physical_scope_from_config(config: &Config) -> PhysicalScope {
    PhysicalScope::from_ducklake(&config.ducklake)
}

#[cfg(test)]
mod tests {
    use super::validate_metadata_schema_name;
    use super::{AdminEngine, DuckLakeScopeResolver, IngestEngine, QueryEngine, WorkspaceContext};
    use crate::catalog_sessions::CatalogSessions;
    use crate::config::Config;
    use crate::workspace_scope::WorkspaceScopeMode;
    use std::sync::Arc;

    #[test]
    fn workspace_context_exposes_logical_accessors() {
        let _workspace_id: fn(&WorkspaceContext) -> &str = WorkspaceContext::workspace_id;
        let _query: fn(&WorkspaceContext) -> &Arc<QueryEngine> = WorkspaceContext::query;
        let _ingest: fn(&WorkspaceContext) -> &Arc<IngestEngine> = WorkspaceContext::ingest;
        let _admin: fn(&WorkspaceContext) -> &Arc<AdminEngine> = WorkspaceContext::admin;
    }

    #[test]
    fn metadata_schema_name_respects_postgres_identifier_limit() {
        assert!(validate_metadata_schema_name(&"a".repeat(63)).is_ok());
        assert!(validate_metadata_schema_name(&"a".repeat(64)).is_err());
        assert!(validate_metadata_schema_name(&"é".repeat(32)).is_err());
    }

    #[tokio::test]
    async fn shared_sessions_refuse_a_second_physical_catalog_without_opening_one() {
        let mut config = Config::default();
        config.ducklake.workspace_scope_mode = WorkspaceScopeMode::Shared;
        let resolver = DuckLakeScopeResolver::build_pool(&config.ducklake)
            .expect("default postgres config parses");
        let sessions = CatalogSessions::new(Arc::new(config), resolver.clone());
        let foreign = resolver
            .default_physical_scope()
            .with_catalog_dsn("host=other dbname=other user=other");
        assert_ne!(foreign.id(), resolver.default_physical_scope().id());

        let error = match sessions.pool_for(&foreign).await {
            Ok(_) => panic!("a second physical catalog is not a shared-mode pool"),
            Err(error) => error.to_string(),
        };

        assert!(
            error.contains("one physical scope"),
            "callers must see the shared-catalog refusal, got {error}"
        );
        assert_eq!(sessions.pool_count_for_test(), 0);
        assert_eq!(sessions.session_count_for_test(), 0);
    }
}
