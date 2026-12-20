// ============================================================================
// WORKSPACE BINDING CONSTITUTION (HARD RULE)
// Workspace identity appears only at auth -> WorkspaceContext mapping.
// Operational APIs MUST NOT accept workspace_id or scope parameters.
// ============================================================================

//! Per-workspace [`WorkspaceContext`] cache and lifecycle management.

use crate::authn::WorkspaceAuth;
use crate::catalog_sessions::CatalogSessions;
use crate::config::Config;
#[cfg(test)]
use crate::config::DuckLakeConfig;
use crate::control_plane::{AdminEngine, ControlPlaneRuntime};
use crate::ingest::IngestEngine;
#[cfg(test)]
use crate::metadata::build_metadata_store_without_connect;
use crate::metadata::{connect_metadata_store, ApplyDdlFn, MetadataStore};
use crate::promotion::{BusinessApplyError, BusinessTableManifest, TelemetryColumnsManifest};
use crate::query::QueryEngine;
use crate::storage::ducklake::{DuckLakeAccess, PhysicalScope};
use crate::workspace_scope::{effective_workspace_id, WorkspaceBinding, WorkspaceScopeMode};
use anyhow::{anyhow, bail, Result};
use dashmap::DashMap;
use deadpool_postgres::Pool;
use std::future::Future;
#[cfg(test)]
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::sync::Mutex;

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
    metadata: Arc<dyn MetadataStore>,
    ingest: Arc<IngestEngine>,
    admin: Arc<AdminEngine>,
    query: Arc<QueryEngine>,
}

/// Private catalog binding for session-summary SQL.
struct WorkspaceSummaryScope {
    metadata: Arc<dyn MetadataStore>,
    physical: PhysicalScope,
    workspace_id: String,
    workspace_scoped: bool,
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

    pub(crate) fn tag_index_reader(&self) -> Option<crate::tag_index::TagIndexReader> {
        self.metadata.pg_pool().map(|pool| {
            crate::tag_index::TagIndexReader::new(
                pool.clone(),
                self.physical.pg_namespace(),
                &self.workspace_id,
            )
        })
    }

    fn session_summary_scope(&self) -> WorkspaceSummaryScope {
        WorkspaceSummaryScope {
            metadata: Arc::clone(&self.metadata),
            physical: self.physical.clone(),
            workspace_id: self.binding.workspace_id.clone(),
            workspace_scoped: self.binding.mode == WorkspaceScopeMode::Shared,
        }
    }

    /// Lookup `[start_time, end_time]` for a session from `session_summary`.
    pub(crate) async fn lookup_session_summary_window(
        &self,
        session_id: &str,
    ) -> Result<
        Option<(chrono::DateTime<chrono::Utc>, chrono::DateTime<chrono::Utc>)>,
        crate::session_summary::SessionSummaryListError,
    > {
        let scope = self.session_summary_scope();
        scope
            .metadata
            .lookup_session_summary_window(
                scope.physical.pg_namespace(),
                &scope.workspace_id,
                scope.workspace_scoped,
                session_id,
            )
            .await
    }

    /// List sessions from `session_summary` for this workspace binding.
    pub(crate) async fn search_session_summary(
        &self,
        request: &crate::session_summary::list_query::SessionSearchRequest,
        limit: usize,
    ) -> Result<
        crate::session_summary::list_query::SessionSearchResponse,
        crate::session_summary::SessionSummaryListError,
    > {
        let scope = self.session_summary_scope();
        scope
            .metadata
            .search_session_summary(
                scope.physical.pg_namespace(),
                &scope.workspace_id,
                scope.workspace_scoped,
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
    span_hooks: Vec<Arc<dyn crate::ingest::SpanCommitHook>>,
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
            span_hooks: Vec::new(),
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
        Self::connect_with_roles_and_hooks(config, control_plane, roles, Vec::new()).await
    }

    pub(crate) async fn connect_with_roles_and_hooks(
        config: Arc<Config>,
        control_plane: Option<ControlPlaneRuntime>,
        roles: &crate::roles::ThelakeRoleSet,
        span_hooks: Vec<Arc<dyn crate::ingest::SpanCommitHook>>,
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
            span_hooks,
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

    /// Job coordination for the configured catalog registry.
    pub fn lease_store(&self) -> Arc<dyn crate::async_jobs::LeaseStore> {
        self.scope_registry.metadata().lease_store()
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

    async fn with_scope_initialization_lock<T: Send>(
        &self,
        scope: &PhysicalScope,
        action: impl Future<Output = Result<T>> + Send,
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
        if self.scope_registry.is_sqlite() {
            return Err(
                "direct DuckLake connection material is unavailable for SQLite catalogs".into(),
            );
        }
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
        self.scope_registry
            .metadata()
            .request_workspace_deletion(workspace_id, &scope)
            .await?;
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
        self.scope_registry
            .metadata()
            .workspace_deletion_status(workspace_id)
            .await
    }

    /// Workspaces whose tombstones still need background physical cleanup.
    pub async fn pending_shared_workspace_deletions(&self) -> Result<Vec<String>> {
        if self.config.ducklake.workspace_scope_mode != WorkspaceScopeMode::Shared {
            return Ok(Vec::new());
        }
        self.scope_registry
            .metadata()
            .pending_workspace_deletions()
            .await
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

        self.scope_registry
            .metadata()
            .complete_workspace_deletion(scope.pg_namespace(), workspace_id)
            .await?;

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
                &self.span_hooks,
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
                metadata: Arc::clone(resolver.metadata()),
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
        let catalog_dsn = if scope.catalog_dsn().trim().is_empty() {
            &config.ducklake.metadata_path
        } else {
            scope.catalog_dsn()
        };
        let ducklake_pg_uri = crate::config::postgres_catalog_dsn(catalog_dsn).to_string();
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

fn path_requires_object_store_creds(data_path: &str) -> bool {
    let p = data_path.trim();
    p.starts_with("gs://") || p.starts_with("s3://")
}

/// Process-wide metadata registry for workspace → physical-scope bindings.
///
/// Owned only by [`WorkspaceManager`]. Not part of the public crate API —
/// request handlers use [`WorkspaceManager::workspace_for`]; admin/ops use the
/// manager facades (`provision_scope`, `catalog_pool`, …).
#[derive(Clone)]
pub(crate) struct DuckLakeScopeResolver {
    metadata: Arc<dyn MetadataStore>,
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

    pub(crate) fn metadata(&self) -> &Arc<dyn MetadataStore> {
        &self.metadata
    }

    pub(crate) fn pg_pool(&self) -> Option<&Pool> {
        self.metadata.pg_pool()
    }

    pub(crate) fn registry_schema(&self) -> &str {
        self.metadata.registry_schema()
    }

    pub(crate) fn is_sqlite(&self) -> bool {
        self.metadata.is_sqlite()
    }

    pub(crate) async fn connect(config: &Config) -> Result<Self> {
        let dl = &config.ducklake;
        let catalog = dl.catalog_config()?;
        if dl.workspace_scope_mode == WorkspaceScopeMode::Shared
            && matches!(catalog, crate::config::CatalogConfig::Sqlite { .. })
        {
            return Err(anyhow!(crate::workspace_scope::SharedScopeError::new(
                crate::workspace_scope::SharedScopeErrorCode::UnsupportedBackend,
                "shared workspace_scope_mode is only supported with PostgreSQL catalogs",
            )));
        }
        let default_scope = PhysicalScope::from_ducklake(dl);
        let metadata = connect_metadata_store(catalog, default_scope.pg_namespace()).await?;
        let resolver = Self {
            metadata,
            default_physical_scope: default_scope.clone(),
            workspace_scope_mode: dl.workspace_scope_mode,
        };
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        let mut backoff = std::time::Duration::from_millis(250);
        loop {
            let attempt = async {
                resolver
                    .with_scope_initialization_lock(&default_scope, async {
                        resolver.metadata.ensure_registry().await?;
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

    #[cfg(test)]
    fn build_pool(dl: &DuckLakeConfig) -> Result<Self> {
        let default_physical_scope = PhysicalScope::from_ducklake(dl);
        let metadata = build_metadata_store_without_connect(
            dl.catalog_config()?,
            default_physical_scope.pg_namespace(),
        )?;
        Ok(Self {
            metadata,
            default_physical_scope,
            workspace_scope_mode: dl.workspace_scope_mode,
        })
    }

    async fn ensure_scope(&self) -> Result<()> {
        self.ensure_scope_tables(&self.default_physical_scope).await
    }

    async fn with_scope_initialization_lock<T: Send>(
        &self,
        scope: &PhysicalScope,
        action: impl Future<Output = Result<T>> + Send,
    ) -> Result<T> {
        let slot = Arc::new(std::sync::Mutex::new(None));
        let slot_write = Arc::clone(&slot);
        self.metadata
            .run_with_scope_init_lock(
                scope,
                Box::pin(async move {
                    let value = action.await?;
                    *slot_write.lock().expect("scope init slot") = Some(value);
                    Ok(())
                }),
            )
            .await?;
        let value = slot
            .lock()
            .expect("scope init slot")
            .take()
            .expect("scope init value");
        Ok(value)
    }

    async fn ensure_scope_tables(&self, scope: &PhysicalScope) -> Result<()> {
        self.metadata
            .ensure_scope_tables(scope, self.workspace_scope_mode)
            .await?;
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
        self.metadata
            .resolve_binding(workspace_id, self.workspace_scope_mode)
            .await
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
        self.metadata
            .provision_scope(&request.scope_id, &scope)
            .await
    }

    /// List all provisioned DuckLake scopes from the registry (for maintenance).
    /// Returns `(scope_id, scope)` — `scope_id` is the tenant id used for ops labels.
    pub async fn list_scopes(&self) -> Result<Vec<(String, PhysicalScope)>> {
        self.metadata.list_scopes().await
    }

    /// Load active telemetry promotion manifests for a bound metadata schema.
    pub(crate) async fn load_active_telemetry_columns_manifests_for_scope(
        &self,
        metadata_schema: &str,
    ) -> Result<Vec<TelemetryColumnsManifest>> {
        self.metadata
            .load_active_telemetry_columns_manifests(metadata_schema)
            .await
    }

    /// Load every active business-table promotion for a bound metadata schema.
    pub(crate) async fn load_active_business_table_manifests_for_scope(
        &self,
        metadata_schema: &str,
    ) -> Result<Vec<BusinessTableManifest>> {
        self.metadata
            .load_active_business_table_manifests(metadata_schema)
            .await
    }

    /// Low-level metadata operation used by resolver-isolation tests and maintenance tooling.
    /// Runtime apply uses [`Self::apply_telemetry_promotion_guarded`] instead.
    pub(crate) async fn record_active_telemetry_promotion_spec(
        &self,
        metadata_schema: &str,
        manifest_yaml: &str,
        target_tables: &[String],
    ) -> Result<String> {
        self.metadata
            .record_active_telemetry_promotion_spec(metadata_schema, manifest_yaml, target_tables)
            .await
    }

    /// Apply telemetry DDL and activation through the shared lifecycle, preserving compatible
    /// existing custom workspace promotions for the same target table family (§4.1.A Step 5).
    pub(crate) async fn apply_telemetry_promotion_guarded(
        &self,
        metadata_schema: &str,
        spec: &TelemetryColumnsManifest,
        target_tables: &[String],
        apply_ddl: crate::metadata::ApplyTelemetryDdlFn,
    ) -> Result<String> {
        self.metadata
            .apply_telemetry_promotion_guarded(
                metadata_schema,
                spec,
                target_tables,
                false,
                apply_ddl,
            )
            .await
    }

    /// Apply a strict column-delta telemetry promotion inside the metadata transaction lock so
    /// concurrent approvals never carry a stale snapshot of unrelated existing columns (R2 P1-15).
    pub(crate) async fn apply_telemetry_promotion_delta_guarded(
        &self,
        metadata_schema: &str,
        delta: &TelemetryColumnsManifest,
        target_tables: &[String],
        apply_ddl: crate::metadata::ApplyTelemetryDdlFn,
    ) -> Result<String> {
        self.metadata
            .apply_telemetry_promotion_guarded(
                metadata_schema,
                delta,
                target_tables,
                true,
                apply_ddl,
            )
            .await
    }

    /// Apply business load/validate/DDL/activation through the shared lifecycle.
    pub(crate) async fn apply_business_promotion_guarded(
        &self,
        metadata_schema: &str,
        manifest_yaml: &str,
        spec: &BusinessTableManifest,
        apply_ddl: ApplyDdlFn,
    ) -> std::result::Result<String, BusinessApplyError> {
        self.metadata
            .apply_business_promotion_guarded(metadata_schema, manifest_yaml, spec, apply_ddl)
            .await
    }
}

pub(crate) use crate::storage::ducklake::{parse_postgres_catalog_config, quote_pg_ident};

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
