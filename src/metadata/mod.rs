pub mod postgres;
pub mod sqlite;

pub use postgres::PostgresMetadataStore;
pub use sqlite::SqliteMetadataStore;

use crate::async_jobs::LeaseStore;
use crate::config::CatalogConfig;
use crate::promotion::{BusinessApplyError, BusinessTableManifest, TelemetryColumnsManifest};
use crate::session_summary::{
    DirtyClaim, DirtyHint, SessionSearchRequest, SessionSearchResponse, SessionSummaryListError,
    SummaryRow,
};
use crate::storage::ducklake::PhysicalScope;
use crate::workspace_scope::{WorkspaceBinding, WorkspaceScopeMode};
use anyhow::Result;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use deadpool_postgres::Pool;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

pub(crate) type MetadataFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
pub(crate) type ApplyDdlFn = Box<dyn FnOnce() -> MetadataFuture<'static, Result<()>> + Send>;
pub(crate) type ApplyTelemetryDdlFn =
    Box<dyn Fn(TelemetryColumnsManifest) -> MetadataFuture<'static, Result<()>> + Send + Sync>;

#[async_trait]
pub(crate) trait MetadataStore: Send + Sync {
    fn lease_store(&self) -> Arc<dyn LeaseStore>;
    fn pg_pool(&self) -> Option<&Pool>;
    fn registry_schema(&self) -> &str;
    fn is_sqlite(&self) -> bool;

    async fn ensure_registry(&self) -> Result<()>;
    async fn ensure_scope_tables(
        &self,
        scope: &PhysicalScope,
        mode: WorkspaceScopeMode,
    ) -> Result<()>;

    async fn run_with_scope_init_lock(
        &self,
        scope: &PhysicalScope,
        action: MetadataFuture<'_, Result<()>>,
    ) -> Result<()>;

    async fn provision_scope(
        &self,
        workspace_id: &str,
        physical: &PhysicalScope,
    ) -> Result<PhysicalScope>;

    async fn resolve_binding(
        &self,
        workspace_id: &str,
        mode: WorkspaceScopeMode,
    ) -> Result<WorkspaceBinding>;

    async fn list_scopes(&self) -> Result<Vec<(String, PhysicalScope)>>;

    async fn request_workspace_deletion(
        &self,
        workspace_id: &str,
        physical: &PhysicalScope,
    ) -> Result<()>;
    async fn workspace_deletion_status(&self, workspace_id: &str) -> Result<Option<String>>;
    async fn pending_workspace_deletions(&self) -> Result<Vec<String>>;
    async fn complete_workspace_deletion(
        &self,
        metadata_schema: &str,
        workspace_id: &str,
    ) -> Result<()>;

    async fn load_active_telemetry_columns_manifests(
        &self,
        metadata_schema: &str,
    ) -> Result<Vec<TelemetryColumnsManifest>>;

    async fn load_active_business_table_manifests(
        &self,
        metadata_schema: &str,
    ) -> Result<Vec<BusinessTableManifest>>;

    async fn record_active_telemetry_promotion_spec(
        &self,
        metadata_schema: &str,
        manifest_yaml: &str,
        target_tables: &[String],
    ) -> Result<String>;

    async fn apply_telemetry_promotion_guarded(
        &self,
        metadata_schema: &str,
        spec: &TelemetryColumnsManifest,
        target_tables: &[String],
        strict_delta: bool,
        apply_ddl: ApplyTelemetryDdlFn,
    ) -> Result<String>;

    async fn apply_business_promotion_guarded(
        &self,
        metadata_schema: &str,
        manifest_yaml: &str,
        spec: &BusinessTableManifest,
        apply_ddl: ApplyDdlFn,
    ) -> std::result::Result<String, BusinessApplyError>;

    async fn upsert_dirty(
        &self,
        metadata_schema: &str,
        workspace_id: &str,
        workspace_scoped: bool,
        hints: &[DirtyHint],
    ) -> Result<()>;

    async fn dirty_depth(
        &self,
        metadata_schema: &str,
        workspace_id: &str,
        workspace_scoped: bool,
    ) -> Result<i64>;

    async fn claim_dirty(
        &self,
        metadata_schema: &str,
        workspace_id: &str,
        workspace_scoped: bool,
        limit: u64,
        claim_ttl: Duration,
    ) -> Result<(Vec<DirtyClaim>, DateTime<Utc>)>;

    async fn load_summary_bounds(
        &self,
        metadata_schema: &str,
        workspace_id: &str,
        workspace_scoped: bool,
        session_ids: &[String],
    ) -> Result<HashMap<String, (i64, Option<i64>)>>;

    async fn upsert_summary_rows(
        &self,
        metadata_schema: &str,
        workspace_id: &str,
        workspace_scoped: bool,
        rows: &[SummaryRow],
    ) -> Result<()>;

    async fn publish_claimed_summary_rows(
        &self,
        metadata_schema: &str,
        workspace_id: &str,
        workspace_scoped: bool,
        claims: &[DirtyClaim],
        claim_token: &str,
        rows: &[SummaryRow],
    ) -> Result<(u64, Duration, Duration)>;

    async fn search_session_summary(
        &self,
        metadata_schema: &str,
        workspace_id: &str,
        workspace_scoped: bool,
        request: &SessionSearchRequest,
        limit: usize,
    ) -> Result<SessionSearchResponse, SessionSummaryListError>;

    async fn lookup_session_summary_window(
        &self,
        metadata_schema: &str,
        workspace_id: &str,
        workspace_scoped: bool,
        session_id: &str,
    ) -> Result<Option<(DateTime<Utc>, DateTime<Utc>)>, SessionSummaryListError>;
}

pub(crate) async fn connect_metadata_store(
    catalog: CatalogConfig,
    registry_schema: &str,
) -> Result<Arc<dyn MetadataStore>> {
    match catalog {
        CatalogConfig::Sqlite { path } => {
            let meta_path = sqlite::sidecar_metadata_db_path(&path);
            let store = SqliteMetadataStore::open(&meta_path, registry_schema).await?;
            Ok(Arc::new(store))
        }
        CatalogConfig::Postgres { url, schema } => {
            let effective_schema = if schema.trim().is_empty() {
                registry_schema
            } else {
                &schema
            };
            let pool = postgres::build_pg_pool(&url)?;
            Ok(Arc::new(PostgresMetadataStore::new(pool, effective_schema)))
        }
    }
}

#[cfg(test)]
pub(crate) fn build_metadata_store_without_connect(
    catalog: CatalogConfig,
    registry_schema: &str,
) -> Result<Arc<dyn MetadataStore>> {
    match catalog {
        CatalogConfig::Postgres { url, schema } => {
            let effective_schema = if schema.trim().is_empty() {
                registry_schema
            } else {
                &schema
            };
            let pool = postgres::build_pg_pool(&url)?;
            Ok(Arc::new(PostgresMetadataStore::new(pool, effective_schema)))
        }
        CatalogConfig::Sqlite { .. } => anyhow::bail!(
            "cannot construct disconnected SQLite MetadataStore synchronously; use connect_metadata_store"
        ),
    }
}
