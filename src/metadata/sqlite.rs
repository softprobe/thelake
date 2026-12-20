use super::{ApplyDdlFn, ApplyTelemetryDdlFn, MetadataFuture, MetadataStore};
use crate::async_jobs::{LeaseStore, MemoryLeaseStore};
use crate::promotion::{
    business_manifest_from_row, business_spec_activation, run_business_apply,
    telemetry_manifest_from_row, telemetry_spec_activation, BusinessApplyError,
    BusinessTableManifest, PromotionSpecActivation, PromotionSpecLoadError,
    TelemetryColumnsManifest,
};
use crate::session_summary::list_query::{
    build_session_search_response, validate_session_search, SessionOrderBy, SessionSearchRequest,
    SessionSearchResponse, SessionSummary, SortDirection,
};
use crate::session_summary::{DirtyClaim, DirtyHint, SessionSummaryListError, SummaryRow};
use crate::storage::ducklake::PhysicalScope;
use crate::workspace_scope::{WorkspaceBinding, WorkspaceScopeMode};
use anyhow::{anyhow, bail, Context, Result};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use deadpool_postgres::Pool;
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use sqlx::{Row, SqlitePool};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

const SCHEMA_SQL: &str = include_str!("../sql/metadata_sqlite/schema.sql");
const BEGIN_IMMEDIATE_SQL: &str = include_str!("../sql/metadata_sqlite/begin_immediate.sql");
const SCOPE_UPSERT_PHYSICAL_SQL: &str =
    include_str!("../sql/metadata_sqlite/scope_upsert_physical.sql");
const SCOPE_BIND_WORKSPACE_SQL: &str =
    include_str!("../sql/metadata_sqlite/scope_bind_workspace.sql");
const SCOPE_RESOLVE_BINDING_SQL: &str =
    include_str!("../sql/metadata_sqlite/scope_resolve_binding.sql");
const SCOPE_LIST_BINDINGS_SQL: &str =
    include_str!("../sql/metadata_sqlite/scope_list_bindings.sql");
const SCOPE_TOMBSTONE_BINDING_SQL: &str =
    include_str!("../sql/metadata_sqlite/scope_tombstone_binding.sql");
const SCOPE_MARK_DELETED_SQL: &str = include_str!("../sql/metadata_sqlite/scope_mark_deleted.sql");
const SCOPE_DELETION_STATUS_SQL: &str =
    include_str!("../sql/metadata_sqlite/scope_deletion_status.sql");
const SCOPE_PENDING_DELETIONS_SQL: &str =
    include_str!("../sql/metadata_sqlite/scope_pending_deletions.sql");
const SCOPE_DELETE_SUMMARY_ROWS_SQL: &str =
    include_str!("../sql/metadata_sqlite/scope_delete_summary_rows.sql");
const SCOPE_DELETE_DIRTY_ROWS_SQL: &str =
    include_str!("../sql/metadata_sqlite/scope_delete_dirty_rows.sql");

const PROMOTION_LOAD_ACTIVE_SQL: &str =
    include_str!("../sql/metadata_sqlite/promotion_load_active.sql");
const PROMOTION_LOAD_BUSINESS_BY_TABLE_SQL: &str =
    include_str!("../sql/metadata_sqlite/promotion_load_business_by_table.sql");
const PROMOTION_DEACTIVATE_SQL: &str =
    include_str!("../sql/metadata_sqlite/promotion_deactivate.sql");
const PROMOTION_DEACTIVATE_BY_ID_SQL: &str =
    include_str!("../sql/metadata_sqlite/promotion_deactivate_by_id.sql");
const PROMOTION_UPSERT_SQL: &str = include_str!("../sql/metadata_sqlite/promotion_upsert.sql");

const DIRTY_UPSERT_SQL: &str = include_str!("../sql/metadata_sqlite/dirty_upsert.sql");
const DIRTY_DEPTH_SQL: &str = include_str!("../sql/metadata_sqlite/dirty_depth.sql");
const DIRTY_CLAIM_SQL: &str = include_str!("../sql/metadata_sqlite/dirty_claim.sql");
const DIRTY_LOAD_OWNED_SQL: &str = include_str!("../sql/metadata_sqlite/dirty_load_owned.sql");
const DIRTY_ACK_ONE_SQL: &str = include_str!("../sql/metadata_sqlite/dirty_ack_one.sql");
const DIRTY_CLEAR_CLAIMS_SQL: &str = include_str!("../sql/metadata_sqlite/dirty_clear_claims.sql");

const SUMMARY_LOAD_BOUNDS_SQL: &str =
    include_str!("../sql/metadata_sqlite/summary_load_bounds.sql");
const SUMMARY_UPSERT_SQL: &str = include_str!("../sql/metadata_sqlite/summary_upsert.sql");
const SUMMARY_WINDOW_LOOKUP_SQL: &str =
    include_str!("../sql/metadata_sqlite/summary_window_lookup.sql");
const SUMMARY_SEARCH_SQL: &str = include_str!("../sql/metadata_sqlite/summary_search.sql");

pub(crate) fn sidecar_metadata_db_path(catalog_db_path: &Path) -> PathBuf {
    let file_name = catalog_db_path
        .file_name()
        .and_then(|s| s.to_str())
        .filter(|s| !s.is_empty())
        .unwrap_or("catalog");
    let lower = file_name.to_ascii_lowercase();
    let stem_len = [".sqlite3", ".sqlite", ".ducklake", ".db"]
        .into_iter()
        .find(|suffix| lower.ends_with(suffix))
        .map(|suffix| file_name.len() - suffix.len())
        .unwrap_or(file_name.len());
    let stem = &file_name[..stem_len];
    catalog_db_path.with_file_name(format!("{stem}.meta.sqlite"))
}

pub struct SqliteMetadataStore {
    pool: SqlitePool,
    registry_schema: String,
    leases: Arc<MemoryLeaseStore>,
    write_lock: Mutex<()>,
    init_lock: Mutex<()>,
    promotion_lock: Mutex<()>,
}

const MAX_SQLITE_PROMOTION_ATTEMPTS: usize = 8;

enum ActivateSpecError {
    StaleSnapshot,
    IncompatibleBusiness(crate::promotion::PromotionValidationError),
    Other(anyhow::Error),
}

impl From<anyhow::Error> for ActivateSpecError {
    fn from(err: anyhow::Error) -> Self {
        Self::Other(err)
    }
}

impl From<sqlx::Error> for ActivateSpecError {
    fn from(err: sqlx::Error) -> Self {
        Self::Other(err.into())
    }
}

fn canonical_snapshot_from_raw(mut rows: Vec<(String, String)>) -> Vec<(String, String)> {
    rows.sort();
    rows
}

impl SqliteMetadataStore {
    pub async fn open(db_path: impl AsRef<Path>, registry_schema: &str) -> Result<Self> {
        let db_path = db_path.as_ref();
        if let Some(parent) = db_path.parent().filter(|p| !p.as_os_str().is_empty()) {
            std::fs::create_dir_all(parent).with_context(|| {
                format!("create SQLite metadata directory {}", parent.display())
            })?;
        }
        let options = SqliteConnectOptions::new()
            .filename(db_path)
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Normal)
            .busy_timeout(Duration::from_secs(5))
            .foreign_keys(true);
        let pool = SqlitePoolOptions::new()
            .max_connections(4)
            .connect_with(options)
            .await
            .with_context(|| format!("open SQLite metadata store {}", db_path.display()))?;
        let store = Self {
            pool,
            registry_schema: registry_schema.to_string(),
            leases: Arc::new(MemoryLeaseStore::new()),
            write_lock: Mutex::new(()),
            init_lock: Mutex::new(()),
            promotion_lock: Mutex::new(()),
        };
        store.ensure_registry().await?;
        Ok(store)
    }

    async fn begin_immediate(&self) -> Result<sqlx::Transaction<'_, sqlx::Sqlite>> {
        self.pool
            .begin_with(BEGIN_IMMEDIATE_SQL.trim().trim_end_matches(';'))
            .await
            .context("sqlite begin immediate tx")
    }

    async fn load_business_manifest_by_table(
        &self,
        table_name: &str,
    ) -> Result<Option<BusinessTableManifest>> {
        let row = sqlx::query(PROMOTION_LOAD_BUSINESS_BY_TABLE_SQL)
            .bind(table_name)
            .fetch_optional(&self.pool)
            .await
            .context("sqlite load active business manifest")?;
        let Some(row) = row else {
            return Ok(None);
        };
        let spec_id: String = row.try_get(0)?;
        let manifest_json: String = row.try_get(1)?;
        business_manifest_from_row(&spec_id, &manifest_json).map_err(map_spec_load_error)
    }

    async fn load_active_telemetry_rows_with_snapshot(
        &self,
    ) -> Result<(
        Vec<(String, TelemetryColumnsManifest)>,
        Vec<(String, String)>,
    )> {
        let rows = sqlx::query(PROMOTION_LOAD_ACTIVE_SQL)
            .bind("telemetry_columns")
            .fetch_all(&self.pool)
            .await
            .context("sqlite load active telemetry promotions")?;
        let mut out = Vec::with_capacity(rows.len());
        let mut snapshot = Vec::with_capacity(rows.len());
        for row in rows {
            let spec_id: String = row.try_get(0)?;
            let manifest_json: String = row.try_get(1)?;
            snapshot.push((spec_id.clone(), manifest_json.clone()));
            if let Some(m) = telemetry_manifest_from_row(&spec_id, &manifest_json)
                .map_err(map_spec_load_error)?
            {
                out.push((spec_id, m));
            }
        }
        Ok((out, canonical_snapshot_from_raw(snapshot)))
    }

    async fn load_active_telemetry_snapshot_in_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    ) -> Result<Vec<(String, String)>> {
        let rows = sqlx::query(PROMOTION_LOAD_ACTIVE_SQL)
            .bind("telemetry_columns")
            .fetch_all(&mut **tx)
            .await
            .context("sqlite reload active telemetry snapshot inside tx")?;
        let mut snapshot = Vec::with_capacity(rows.len());
        for row in rows {
            snapshot.push((row.try_get::<String, _>(0)?, row.try_get::<String, _>(1)?));
        }
        Ok(canonical_snapshot_from_raw(snapshot))
    }

    async fn activate_spec(
        &self,
        manifest_yaml: &str,
        activation: &PromotionSpecActivation,
        superseded_spec_ids: &[String],
        expected_telemetry_snapshot: Option<&[(String, String)]>,
        expected_business_table: Option<(&str, &BusinessTableManifest)>,
    ) -> std::result::Result<String, ActivateSpecError> {
        let _write_guard = self.write_lock.lock().await;
        let mut tx = self
            .begin_immediate()
            .await
            .context("sqlite activate spec tx")?;
        if let Some(expected) = expected_telemetry_snapshot {
            let current = Self::load_active_telemetry_snapshot_in_tx(&mut tx).await?;
            if current.as_slice() != expected {
                return Err(ActivateSpecError::StaleSnapshot);
            }
        }
        if let Some((table_name, incoming_spec)) = expected_business_table {
            if let Some(row) = sqlx::query(PROMOTION_LOAD_BUSINESS_BY_TABLE_SQL)
                .bind(table_name)
                .fetch_optional(&mut *tx)
                .await
                .context("sqlite recheck active business manifest inside tx")?
            {
                let sid: String = row.try_get(0)?;
                let mjson: String = row.try_get(1)?;
                if let Some(current) =
                    business_manifest_from_row(&sid, &mjson).map_err(map_spec_load_error)?
                {
                    crate::promotion::validate_business_table_compatible(&current, incoming_spec)
                        .map_err(ActivateSpecError::IncompatibleBusiness)?;
                }
            }
        }
        let now_ms = Utc::now().timestamp_millis();
        for superseded_id in superseded_spec_ids {
            sqlx::query(PROMOTION_DEACTIVATE_BY_ID_SQL)
                .bind(activation.target_kind)
                .bind(superseded_id)
                .bind(&activation.spec_id)
                .execute(&mut *tx)
                .await
                .context("sqlite deactivate superseded promotion by id")?;
        }
        sqlx::query(PROMOTION_DEACTIVATE_SQL)
            .bind(activation.target_kind)
            .bind(&activation.target_tables)
            .bind(&activation.spec_id)
            .execute(&mut *tx)
            .await
            .context("sqlite deactivate superseded promotions")?;
        sqlx::query(PROMOTION_UPSERT_SQL)
            .bind(&activation.spec_id)
            .bind(activation.target_kind)
            .bind(&activation.target_tables)
            .bind(manifest_yaml)
            .bind(&activation.manifest_hash)
            .bind(now_ms)
            .execute(&mut *tx)
            .await
            .context("sqlite upsert active promotion")?;
        if expected_telemetry_snapshot.is_some() {
            let final_rows = sqlx::query(PROMOTION_LOAD_ACTIVE_SQL)
                .bind("telemetry_columns")
                .fetch_all(&mut *tx)
                .await
                .context("sqlite reload active telemetry promotions before commit")?;
            let mut final_manifests = Vec::with_capacity(final_rows.len());
            for row in final_rows {
                let sid: String = row.try_get(0)?;
                let mjson: String = row.try_get(1)?;
                if let Some(m) =
                    telemetry_manifest_from_row(&sid, &mjson).map_err(map_spec_load_error)?
                {
                    final_manifests.push(m);
                }
            }
            crate::promotion::validate_active_telemetry_manifests_consistent(&final_manifests)
                .map_err(anyhow::Error::new)?;
        }
        tx.commit()
            .await
            .context("sqlite commit active promotion")?;
        Ok(activation.spec_id.clone())
    }
    async fn record_active_telemetry_promotion_spec_with_hook<F, Fut>(
        &self,
        manifest_yaml: &str,
        target_tables: &[String],
        mut before_activate: F,
    ) -> Result<String>
    where
        F: FnMut(usize) -> Fut,
        Fut: std::future::Future<Output = ()>,
    {
        let _promo_guard = self.promotion_lock.lock().await;
        for attempt in 0..MAX_SQLITE_PROMOTION_ATTEMPTS {
            let (existing_rows, expected_snapshot) =
                self.load_active_telemetry_rows_with_snapshot().await?;
            let (merged_yaml, activation, superseded_spec_ids) =
                match super::plan_telemetry_seed_activation(
                    &existing_rows,
                    manifest_yaml,
                    target_tables,
                )? {
                    super::TelemetrySeedPlan::AlreadySatisfied(spec_id) => return Ok(spec_id),
                    super::TelemetrySeedPlan::Activate {
                        merged_yaml,
                        activation,
                        superseded_spec_ids,
                    } => (merged_yaml, activation, superseded_spec_ids),
                };
            before_activate(attempt).await;
            match self
                .activate_spec(
                    &merged_yaml,
                    &activation,
                    &superseded_spec_ids,
                    Some(&expected_snapshot),
                    None,
                )
                .await
            {
                Ok(spec_id) => return Ok(spec_id),
                Err(ActivateSpecError::StaleSnapshot) => continue,
                Err(ActivateSpecError::IncompatibleBusiness(err)) => {
                    return Err(anyhow::Error::new(err));
                }
                Err(ActivateSpecError::Other(err)) => return Err(err),
            }
        }
        Err(anyhow::Error::new(
            crate::promotion::PromotionValidationError::new(
                "concurrent_promotion_conflict",
                "target",
                "concurrent telemetry promotion update conflicted across retries; please retry",
            ),
        ))
    }
}

#[async_trait]
impl MetadataStore for SqliteMetadataStore {
    fn lease_store(&self) -> Arc<dyn LeaseStore> {
        self.leases.clone()
    }

    fn pg_pool(&self) -> Option<&Pool> {
        None
    }

    fn registry_schema(&self) -> &str {
        &self.registry_schema
    }

    fn is_sqlite(&self) -> bool {
        true
    }

    async fn ensure_registry(&self) -> Result<()> {
        let _write_guard = self.write_lock.lock().await;
        sqlx::raw_sql(SCHEMA_SQL)
            .execute(&self.pool)
            .await
            .context("initialize SQLite metadata schema")?;
        Ok(())
    }

    async fn ensure_scope_tables(
        &self,
        _scope: &PhysicalScope,
        _mode: WorkspaceScopeMode,
    ) -> Result<()> {
        Ok(())
    }

    async fn run_with_scope_init_lock(
        &self,
        _scope: &PhysicalScope,
        action: MetadataFuture<'_, Result<()>>,
    ) -> Result<()> {
        let _guard = self.init_lock.lock().await;
        action.await
    }

    async fn provision_scope(
        &self,
        workspace_id: &str,
        physical: &PhysicalScope,
    ) -> Result<PhysicalScope> {
        let _write_guard = self.write_lock.lock().await;
        let mut tx = self
            .begin_immediate()
            .await
            .context("sqlite provision_scope tx")?;
        let physical_scope_id = physical.id().registry_token().to_string();
        let now_ms = Utc::now().timestamp_millis();
        let persisted_id: String = sqlx::query_scalar(SCOPE_UPSERT_PHYSICAL_SQL)
            .bind(&physical_scope_id)
            .bind(physical.catalog_dsn())
            .bind(physical.pg_namespace())
            .bind(physical.warehouse_uri())
            .bind(physical.attach_alias())
            .bind(now_ms)
            .fetch_one(&mut *tx)
            .await
            .context("sqlite upsert physical_scope")?;
        let bound: Option<String> = sqlx::query_scalar(SCOPE_BIND_WORKSPACE_SQL)
            .bind(workspace_id)
            .bind(&persisted_id)
            .bind(now_ms)
            .fetch_optional(&mut *tx)
            .await
            .context("sqlite bind workspace")?;
        if bound.is_none() {
            bail!("scope conflict for scope {workspace_id}");
        }
        tx.commit().await.context("sqlite provision_scope commit")?;
        Ok(physical.clone())
    }

    async fn resolve_binding(
        &self,
        workspace_id: &str,
        mode: WorkspaceScopeMode,
    ) -> Result<WorkspaceBinding> {
        let row = sqlx::query(SCOPE_RESOLVE_BINDING_SQL)
            .bind(workspace_id)
            .fetch_optional(&self.pool)
            .await
            .context("sqlite resolve_binding")?;
        let Some(row) = row else {
            bail!("unknown scope: {workspace_id}");
        };
        let physical = PhysicalScope::from_registry_row(
            row.try_get(0)?,
            row.try_get(1)?,
            row.try_get(2)?,
            row.try_get(3)?,
        );
        WorkspaceBinding::new(workspace_id, physical, mode).map_err(Into::into)
    }

    async fn list_scopes(&self) -> Result<Vec<(String, PhysicalScope)>> {
        let rows = sqlx::query(SCOPE_LIST_BINDINGS_SQL)
            .fetch_all(&self.pool)
            .await
            .context("sqlite list_scopes")?;
        rows.into_iter()
            .map(|row| {
                Ok((
                    row.try_get(0)?,
                    PhysicalScope::from_registry_row(
                        row.try_get(1)?,
                        row.try_get(2)?,
                        row.try_get(3)?,
                        row.try_get(4)?,
                    ),
                ))
            })
            .collect()
    }

    async fn request_workspace_deletion(
        &self,
        workspace_id: &str,
        physical: &PhysicalScope,
    ) -> Result<()> {
        let _write_guard = self.write_lock.lock().await;
        let mut tx = self
            .begin_immediate()
            .await
            .context("sqlite request deletion tx")?;
        let physical_scope_id = physical.id().registry_token().to_string();
        let now_ms = Utc::now().timestamp_millis();
        let persisted_id: String = sqlx::query_scalar(SCOPE_UPSERT_PHYSICAL_SQL)
            .bind(&physical_scope_id)
            .bind(physical.catalog_dsn())
            .bind(physical.pg_namespace())
            .bind(physical.warehouse_uri())
            .bind(physical.attach_alias())
            .bind(now_ms)
            .fetch_one(&mut *tx)
            .await
            .context("sqlite upsert physical_scope for deletion")?;
        sqlx::query(SCOPE_TOMBSTONE_BINDING_SQL)
            .bind(workspace_id)
            .bind(&persisted_id)
            .bind(now_ms)
            .execute(&mut *tx)
            .await
            .context("sqlite tombstone binding")?;
        tx.commit()
            .await
            .context("sqlite request deletion commit")?;
        Ok(())
    }

    async fn workspace_deletion_status(&self, workspace_id: &str) -> Result<Option<String>> {
        sqlx::query_scalar(SCOPE_DELETION_STATUS_SQL)
            .bind(workspace_id)
            .fetch_optional(&self.pool)
            .await
            .context("sqlite workspace_deletion_status")
    }

    async fn pending_workspace_deletions(&self) -> Result<Vec<String>> {
        sqlx::query_scalar(SCOPE_PENDING_DELETIONS_SQL)
            .fetch_all(&self.pool)
            .await
            .context("sqlite pending_workspace_deletions")
    }

    async fn complete_workspace_deletion(
        &self,
        _metadata_schema: &str,
        workspace_id: &str,
    ) -> Result<()> {
        let _write_guard = self.write_lock.lock().await;
        let mut tx = self
            .begin_immediate()
            .await
            .context("sqlite complete deletion tx")?;
        let now_ms = Utc::now().timestamp_millis();
        sqlx::query(SCOPE_DELETE_SUMMARY_ROWS_SQL)
            .bind(workspace_id)
            .execute(&mut *tx)
            .await
            .context("sqlite delete summary rows")?;
        sqlx::query(SCOPE_DELETE_DIRTY_ROWS_SQL)
            .bind(workspace_id)
            .execute(&mut *tx)
            .await
            .context("sqlite delete dirty rows")?;
        sqlx::query(SCOPE_MARK_DELETED_SQL)
            .bind(workspace_id)
            .bind(now_ms)
            .execute(&mut *tx)
            .await
            .context("sqlite mark binding deleted")?;
        tx.commit()
            .await
            .context("sqlite complete deletion commit")?;
        Ok(())
    }

    async fn load_active_telemetry_columns_manifests(
        &self,
        _metadata_schema: &str,
    ) -> Result<Vec<TelemetryColumnsManifest>> {
        let manifests: Vec<TelemetryColumnsManifest> = self
            .load_active_telemetry_rows_with_snapshot()
            .await?
            .0
            .into_iter()
            .map(|(_, m)| m)
            .collect();
        crate::promotion::validate_active_telemetry_manifests_consistent(&manifests)
            .map_err(anyhow::Error::new)?;
        Ok(manifests)
    }

    async fn load_active_business_table_manifests(
        &self,
        _metadata_schema: &str,
    ) -> Result<Vec<BusinessTableManifest>> {
        let rows = sqlx::query(PROMOTION_LOAD_ACTIVE_SQL)
            .bind("business_table")
            .fetch_all(&self.pool)
            .await
            .context("sqlite load active business promotions")?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let spec_id: String = row.try_get(0)?;
            let manifest_json: String = row.try_get(1)?;
            if let Some(m) =
                business_manifest_from_row(&spec_id, &manifest_json).map_err(map_spec_load_error)?
            {
                out.push(m);
            }
        }
        Ok(out)
    }

    async fn record_active_telemetry_promotion_spec(
        &self,
        _metadata_schema: &str,
        manifest_yaml: &str,
        target_tables: &[String],
    ) -> Result<String> {
        self.record_active_telemetry_promotion_spec_with_hook(
            manifest_yaml,
            target_tables,
            |_| async {},
        )
        .await
    }

    async fn apply_telemetry_promotion_guarded(
        &self,
        _metadata_schema: &str,
        spec: &TelemetryColumnsManifest,
        target_tables: &[String],
        strict_delta: bool,
        apply_ddl: ApplyTelemetryDdlFn,
    ) -> Result<String> {
        let _promo_guard = self.promotion_lock.lock().await;
        // R11 P1-02: Optimistic snapshot verification inside SQLite `BEGIN IMMEDIATE` prevents
        // two independent `SqliteMetadataStore` instances from reading the same live snapshot `S`,
        // racing through DDL, and silently overwriting `S+A` with `S+B`.
        for _ in 0..MAX_SQLITE_PROMOTION_ATTEMPTS {
            let (existing_rows, expected_snapshot) =
                self.load_active_telemetry_rows_with_snapshot().await?;
            let existing: Vec<TelemetryColumnsManifest> =
                existing_rows.iter().map(|(_, m)| m.clone()).collect();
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
            apply_ddl(merged).await?;
            match self
                .activate_spec(
                    &merged_yaml,
                    &activation,
                    &superseded_spec_ids,
                    Some(&expected_snapshot),
                    None,
                )
                .await
            {
                Ok(spec_id) => return Ok(spec_id),
                Err(ActivateSpecError::StaleSnapshot) => continue,
                Err(ActivateSpecError::IncompatibleBusiness(err)) => {
                    return Err(anyhow::Error::new(err));
                }
                Err(ActivateSpecError::Other(err)) => return Err(err),
            }
        }
        Err(anyhow::Error::new(
            crate::promotion::PromotionValidationError::new(
                "concurrent_promotion_conflict",
                "columns",
                "concurrent telemetry promotion update conflicted across retries; please retry",
            ),
        ))
    }

    async fn apply_business_promotion_guarded(
        &self,
        _metadata_schema: &str,
        manifest_yaml: &str,
        spec: &BusinessTableManifest,
        apply_ddl: ApplyDdlFn,
    ) -> std::result::Result<String, BusinessApplyError> {
        let _promo_guard = self.promotion_lock.lock().await;
        let table_name = spec.target.table.as_str();
        let activation = business_spec_activation(table_name, manifest_yaml);
        run_business_apply(
            spec,
            || async { self.load_business_manifest_by_table(table_name).await },
            apply_ddl,
            || async {
                self.activate_spec(
                    manifest_yaml,
                    &activation,
                    &[],
                    None,
                    Some((table_name, spec)),
                )
                .await
                .map_err(|err| match err {
                    ActivateSpecError::IncompatibleBusiness(v) => anyhow::Error::new(v),
                    ActivateSpecError::StaleSnapshot => {
                        anyhow!("unexpected stale telemetry snapshot during business promotion")
                    }
                    ActivateSpecError::Other(e) => e,
                })
            },
        )
        .await
        .map_err(|err| match err {
            BusinessApplyError::Incompatible(v) => BusinessApplyError::Incompatible(v),
            BusinessApplyError::Other(e) => {
                match e.downcast::<crate::promotion::PromotionValidationError>() {
                    Ok(v) => BusinessApplyError::Incompatible(v),
                    Err(e) => BusinessApplyError::Other(e),
                }
            }
        })
    }

    async fn upsert_dirty(
        &self,
        _metadata_schema: &str,
        workspace_id: &str,
        _workspace_scoped: bool,
        hints: &[DirtyHint],
    ) -> Result<()> {
        if hints.is_empty() {
            return Ok(());
        }
        let _write_guard = self.write_lock.lock().await;
        let mut tx = self
            .begin_immediate()
            .await
            .context("sqlite upsert_dirty tx")?;
        let now_ms = Utc::now().timestamp_millis();
        for hint in hints {
            sqlx::query(DIRTY_UPSERT_SQL)
                .bind(workspace_id)
                .bind(&hint.session_id)
                .bind(hint.min_ts_ns)
                .bind(hint.max_ts_ns)
                .bind(now_ms)
                .execute(&mut *tx)
                .await
                .context("sqlite upsert_dirty row")?;
        }
        tx.commit().await.context("sqlite upsert_dirty commit")?;
        Ok(())
    }

    async fn dirty_depth(
        &self,
        _metadata_schema: &str,
        workspace_id: &str,
        _workspace_scoped: bool,
    ) -> Result<i64> {
        let count: i64 = sqlx::query_scalar(DIRTY_DEPTH_SQL)
            .bind(workspace_id)
            .fetch_one(&self.pool)
            .await
            .context("sqlite dirty_depth")?;
        Ok(count)
    }

    async fn claim_dirty(
        &self,
        _metadata_schema: &str,
        workspace_id: &str,
        _workspace_scoped: bool,
        limit: u64,
        claim_ttl: Duration,
    ) -> Result<(Vec<DirtyClaim>, DateTime<Utc>)> {
        let _write_guard = self.write_lock.lock().await;
        let mut tx = self
            .begin_immediate()
            .await
            .context("sqlite claim_dirty tx")?;
        let snapshot = Utc::now();
        let now_ms = snapshot.timestamp_millis();
        let ttl_ms = claim_ttl.as_millis().max(1).min(i64::MAX as u128) as i64;
        let claim_until_ms = now_ms.saturating_add(ttl_ms);
        let limit = limit.min(i64::MAX as u64) as i64;
        let token = uuid::Uuid::new_v4().to_string();
        let rows = sqlx::query(DIRTY_CLAIM_SQL)
            .bind(workspace_id)
            .bind(&token)
            .bind(claim_until_ms)
            .bind(now_ms)
            .bind(limit)
            .fetch_all(&mut *tx)
            .await
            .context("sqlite claim_dirty")?;
        tx.commit().await.context("sqlite claim_dirty commit")?;
        let claims = rows
            .into_iter()
            .map(|row| {
                let updated_at_ms: i64 = row.try_get(3)?;
                let updated_at = DateTime::from_timestamp_millis(updated_at_ms).unwrap_or(snapshot);
                Ok(DirtyClaim {
                    session_id: row.try_get(0)?,
                    min_ts_ns: row.try_get(1)?,
                    max_ts_ns: row.try_get(2)?,
                    updated_at,
                    generation: row.try_get(4)?,
                    claim_token: token.clone(),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok((claims, snapshot))
    }

    async fn load_summary_bounds(
        &self,
        _metadata_schema: &str,
        workspace_id: &str,
        _workspace_scoped: bool,
        session_ids: &[String],
    ) -> Result<HashMap<String, (i64, Option<i64>)>> {
        let mut out = HashMap::new();
        if session_ids.is_empty() {
            return Ok(out);
        }
        let ids_json = serde_json::to_string(session_ids)?;
        let rows = sqlx::query(SUMMARY_LOAD_BOUNDS_SQL)
            .bind(workspace_id)
            .bind(&ids_json)
            .fetch_all(&self.pool)
            .await
            .context("sqlite load_summary_bounds")?;
        for row in rows {
            out.insert(row.try_get(0)?, (row.try_get(1)?, row.try_get(2)?));
        }
        Ok(out)
    }

    async fn upsert_summary_rows(
        &self,
        _metadata_schema: &str,
        workspace_id: &str,
        _workspace_scoped: bool,
        rows: &[SummaryRow],
    ) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let _write_guard = self.write_lock.lock().await;
        let mut tx = self
            .begin_immediate()
            .await
            .context("sqlite upsert_summary_rows tx")?;
        upsert_summary_rows_in_tx(&mut tx, workspace_id, rows).await?;
        tx.commit()
            .await
            .context("sqlite upsert_summary_rows commit")?;
        Ok(())
    }

    async fn publish_claimed_summary_rows(
        &self,
        _metadata_schema: &str,
        workspace_id: &str,
        _workspace_scoped: bool,
        claims: &[DirtyClaim],
        claim_token: &str,
        rows: &[SummaryRow],
    ) -> Result<(u64, Duration, Duration)> {
        if claims.is_empty() {
            return Ok((0, Duration::ZERO, Duration::ZERO));
        }
        let ids: Vec<String> = claims.iter().map(|c| c.session_id.clone()).collect();
        let ids_json = serde_json::to_string(&ids)?;

        let _write_guard = self.write_lock.lock().await;
        let mut tx = self
            .begin_immediate()
            .await
            .context("sqlite publish_claimed_summary_rows tx")?;
        let now_ms = Utc::now().timestamp_millis();
        let owned_rows = sqlx::query(DIRTY_LOAD_OWNED_SQL)
            .bind(workspace_id)
            .bind(claim_token)
            .bind(now_ms)
            .bind(&ids_json)
            .fetch_all(&mut *tx)
            .await
            .context("sqlite load owned dirty rows")?;
        let mut owned_generations = HashMap::with_capacity(owned_rows.len());
        for row in owned_rows {
            owned_generations.insert(row.try_get::<String, _>(0)?, row.try_get::<i64, _>(1)?);
        }

        let still_owned_ids: HashSet<String> = claims
            .iter()
            .filter(|claim| {
                owned_generations
                    .get(&claim.session_id)
                    .is_some_and(|generation| *generation == claim.generation)
            })
            .map(|claim| claim.session_id.clone())
            .collect();
        if still_owned_ids.is_empty() {
            sqlx::query(DIRTY_CLEAR_CLAIMS_SQL)
                .bind(workspace_id)
                .bind(claim_token)
                .bind(&ids_json)
                .execute(&mut *tx)
                .await
                .context("sqlite clear expired dirty claims")?;
            tx.commit()
                .await
                .context("sqlite clear expired dirty claims commit")?;
            bail!("dirty-row claim expired or was reclaimed before summary publication");
        }

        let still_owned_claims: Vec<DirtyClaim> = claims
            .iter()
            .filter(|claim| still_owned_ids.contains(&claim.session_id))
            .cloned()
            .collect();
        let still_owned_rows: Vec<SummaryRow> = rows
            .iter()
            .filter(|row| still_owned_ids.contains(&row.session_id))
            .cloned()
            .collect();

        let upsert_started = Instant::now();
        upsert_summary_rows_in_tx(&mut tx, workspace_id, &still_owned_rows).await?;
        let upsert_elapsed = upsert_started.elapsed();

        let ack_started = Instant::now();
        let mut acked = 0u64;
        for claim in &still_owned_claims {
            let res = sqlx::query(DIRTY_ACK_ONE_SQL)
                .bind(workspace_id)
                .bind(claim_token)
                .bind(&claim.session_id)
                .bind(claim.generation)
                .execute(&mut *tx)
                .await
                .context("sqlite ack dirty row")?;
            acked += res.rows_affected();
        }
        sqlx::query(DIRTY_CLEAR_CLAIMS_SQL)
            .bind(workspace_id)
            .bind(claim_token)
            .bind(&ids_json)
            .execute(&mut *tx)
            .await
            .context("sqlite clear surviving dirty claims")?;
        let ack_elapsed = ack_started.elapsed();

        tx.commit()
            .await
            .context("sqlite publish_claimed_summary_rows commit")?;
        Ok((acked, upsert_elapsed, ack_elapsed))
    }

    async fn search_session_summary(
        &self,
        _metadata_schema: &str,
        workspace_id: &str,
        _workspace_scoped: bool,
        request: &SessionSearchRequest,
        limit: usize,
    ) -> Result<SessionSearchResponse, SessionSummaryListError> {
        let validated =
            validate_session_search(request).map_err(SessionSummaryListError::BadRequest)?;

        let has_errors = request.has_errors.map(|b| if b { 1_i64 } else { 0_i64 });
        let (cursor_ts_ns, cursor_session_id) = match validated.cursor {
            Some((ts, id)) => (Some(ts), Some(id)),
            None => (None, None),
        };
        let fetch = (limit.saturating_add(1)).min(i64::MAX as usize) as i64;
        let sql = SUMMARY_SEARCH_SQL.replace(
            "{{order_sql}}",
            order_by_sql(request.order_by, request.order),
        );

        let rows = sqlx::query(&sql)
            .bind(workspace_id)
            .bind(validated.from_ns)
            .bind(validated.to_ns)
            .bind(has_errors)
            .bind(validated.agent_name)
            .bind(validated.user_id)
            .bind(validated.model_name)
            .bind(cursor_ts_ns)
            .bind(cursor_session_id)
            .bind(fetch)
            .fetch_all(&self.pool)
            .await
            .context("sqlite session_summary search")
            .map_err(SessionSummaryListError::Storage)?;

        let mut items = Vec::with_capacity(rows.len());
        for row in rows {
            items.push(
                map_sqlite_summary_row(&row)
                    .map_err(|e| SessionSummaryListError::Storage(e.into()))?,
            );
        }
        Ok(build_session_search_response(items, request, limit))
    }

    async fn lookup_session_summary_window(
        &self,
        _metadata_schema: &str,
        workspace_id: &str,
        _workspace_scoped: bool,
        session_id: &str,
    ) -> Result<Option<(DateTime<Utc>, DateTime<Utc>)>, SessionSummaryListError> {
        let row = sqlx::query(SUMMARY_WINDOW_LOOKUP_SQL)
            .bind(workspace_id)
            .bind(session_id)
            .fetch_optional(&self.pool)
            .await
            .context("sqlite session_summary window lookup")
            .map_err(SessionSummaryListError::Storage)?;
        let Some(row) = row else {
            return Ok(None);
        };
        let start_ns: i64 = row
            .try_get(0)
            .map_err(|e| SessionSummaryListError::Storage(e.into()))?;
        let end_ns: i64 = row
            .try_get(1)
            .map_err(|e| SessionSummaryListError::Storage(e.into()))?;
        Ok(Some((
            crate::models::event_time::from_ns(start_ns),
            crate::models::event_time::from_ns(end_ns),
        )))
    }
}

async fn upsert_summary_rows_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    workspace_id: &str,
    rows: &[SummaryRow],
) -> Result<()> {
    let now_ms = Utc::now().timestamp_millis();
    for row in rows {
        sqlx::query(SUMMARY_UPSERT_SQL)
            .bind(workspace_id)
            .bind(&row.session_id)
            .bind(row.start_time_ns)
            .bind(row.end_time_ns)
            .bind(row.observation_count)
            .bind(row.error_count)
            .bind(row.input_tokens)
            .bind(row.output_tokens)
            .bind(row.total_tokens)
            .bind(row.total_cost)
            .bind(&row.agent_name)
            .bind(&row.user_id)
            .bind(&row.model_name)
            .bind(now_ms)
            .execute(&mut **tx)
            .await
            .context("sqlite upsert summary row")?;
    }
    Ok(())
}

fn map_sqlite_summary_row(row: &sqlx::sqlite::SqliteRow) -> Result<SessionSummary, sqlx::Error> {
    let user_id: Option<String> = row.try_get("user_id")?;
    let model_name: Option<String> = row.try_get("model_name")?;
    let user_ids = user_id.filter(|v| !v.is_empty()).into_iter().collect();
    let models = model_name.filter(|v| !v.is_empty()).into_iter().collect();
    Ok(SessionSummary {
        session_id: row.try_get("session_id")?,
        start_time: crate::models::event_time::from_ns(row.try_get("start_time_ns")?),
        end_time: row
            .try_get::<Option<i64>, _>("end_time_ns")?
            .map(crate::models::event_time::from_ns),
        trace_count: 0,
        span_count: row.try_get("observation_count")?,
        error_count: row.try_get("error_count")?,
        input_tokens: row.try_get("input_tokens")?,
        output_tokens: row.try_get("output_tokens")?,
        total_tokens: row.try_get("total_tokens")?,
        total_cost: row.try_get("total_cost")?,
        agent_name: row.try_get("agent_name")?,
        user_ids,
        models,
    })
}

fn order_by_sql(order_by: SessionOrderBy, order: SortDirection) -> &'static str {
    match (order_by, order) {
        (SessionOrderBy::StartTime, SortDirection::Asc) => "start_time_ns ASC, session_id ASC",
        (SessionOrderBy::StartTime, SortDirection::Desc) => "start_time_ns DESC, session_id DESC",
        (SessionOrderBy::ErrorCount, SortDirection::Asc) => {
            "error_count ASC, start_time_ns DESC, session_id DESC"
        }
        (SessionOrderBy::ErrorCount, SortDirection::Desc) => {
            "error_count DESC, start_time_ns DESC, session_id DESC"
        }
        (SessionOrderBy::Duration, SortDirection::Asc) => {
            "(COALESCE(end_time_ns, start_time_ns) - start_time_ns) ASC, start_time_ns DESC, session_id DESC"
        }
        (SessionOrderBy::Duration, SortDirection::Desc) => {
            "(COALESCE(end_time_ns, start_time_ns) - start_time_ns) DESC, start_time_ns DESC, session_id DESC"
        }
        (SessionOrderBy::TotalTokens, SortDirection::Asc) => {
            "total_tokens ASC NULLS LAST, start_time_ns DESC, session_id DESC"
        }
        (SessionOrderBy::TotalTokens, SortDirection::Desc) => {
            "total_tokens DESC NULLS LAST, start_time_ns DESC, session_id DESC"
        }
        (SessionOrderBy::TotalCost, SortDirection::Asc) => {
            "total_cost ASC NULLS LAST, start_time_ns DESC, session_id DESC"
        }
        (SessionOrderBy::TotalCost, SortDirection::Desc) => {
            "total_cost DESC NULLS LAST, start_time_ns DESC, session_id DESC"
        }
    }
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::DuckLakeConfig;
    use crate::promotion::{parse_promotion_manifest, PromotionManifest};
    use chrono::TimeZone;
    use tempfile::TempDir;

    async fn open_temp_store() -> (SqliteMetadataStore, TempDir) {
        let dir = TempDir::new().expect("tempdir");
        let meta_db = sidecar_metadata_db_path(&dir.path().join("catalog.sqlite"));
        let store = SqliteMetadataStore::open(&meta_db, "main")
            .await
            .expect("open sqlite metadata");
        (store, dir)
    }

    #[test]
    fn sidecar_path_uses_meta_sqlite_suffix() {
        assert_eq!(
            sidecar_metadata_db_path(Path::new("/tmp/bb/catalog.sqlite")),
            PathBuf::from("/tmp/bb/catalog.meta.sqlite")
        );
        assert_eq!(
            sidecar_metadata_db_path(Path::new("/tmp/bb/local.ducklake")),
            PathBuf::from("/tmp/bb/local.meta.sqlite")
        );
        assert_eq!(
            sidecar_metadata_db_path(Path::new("/tmp/bb/cat.sqlite3")),
            PathBuf::from("/tmp/bb/cat.meta.sqlite")
        );
        assert_eq!(
            sidecar_metadata_db_path(Path::new("/tmp/bb/cat.db")),
            PathBuf::from("/tmp/bb/cat.meta.sqlite")
        );
    }

    #[tokio::test]
    async fn sqlite_open_handles_query_and_fragment_characters_in_path() {
        let dir = TempDir::new().expect("tempdir");
        let unusual = dir.path().join("dir?x=1#frag").join("catalog.meta.sqlite");
        let store = SqliteMetadataStore::open(&unusual, "main")
            .await
            .expect("open path with ? and #");
        assert!(unusual.exists());
        assert_eq!(store.list_scopes().await.expect("list").len(), 0);
    }

    #[tokio::test]
    async fn sqlite_scope_provisioning_and_deletion_lifecycle() {
        let (store, dir) = open_temp_store().await;
        let dl = DuckLakeConfig::sqlite(dir.path().join("catalog.sqlite"), dir.path().join("data"));
        let scope = PhysicalScope::from_ducklake(&dl);
        store
            .provision_scope("ws-a", &scope)
            .await
            .expect("provision ws-a");
        store
            .provision_scope("ws-a", &scope)
            .await
            .expect("re-provision ws-a");

        let other_dl = DuckLakeConfig::sqlite(
            dir.path().join("catalog.sqlite"),
            dir.path().join("other-warehouse"),
        );
        let other_scope = PhysicalScope::from_ducklake(&other_dl);
        let conflict = store.provision_scope("ws-a", &other_scope).await;
        assert!(conflict.is_err(), "conflicting provision must fail");

        let binding = store
            .resolve_binding("ws-a", WorkspaceScopeMode::Isolated)
            .await
            .expect("resolve ws-a");
        assert_eq!(binding.workspace_id, "ws-a");
        assert_eq!(store.list_scopes().await.expect("list").len(), 1);

        store
            .upsert_dirty(
                "main",
                "ws-a",
                true,
                &[DirtyHint {
                    session_id: "s1".into(),
                    min_ts_ns: 100,
                    max_ts_ns: 200,
                }],
            )
            .await
            .expect("dirty");
        store
            .request_workspace_deletion("ws-a", &scope)
            .await
            .expect("tombstone");
        assert_eq!(
            store
                .workspace_deletion_status("ws-a")
                .await
                .expect("status")
                .as_deref(),
            Some("deleting")
        );
        assert_eq!(
            store.pending_workspace_deletions().await.expect("pending"),
            vec!["ws-a".to_string()]
        );
        store
            .complete_workspace_deletion("main", "ws-a")
            .await
            .expect("complete deletion");
        assert_eq!(
            store
                .workspace_deletion_status("ws-a")
                .await
                .expect("status after")
                .as_deref(),
            Some("deleted")
        );
        assert_eq!(
            store
                .dirty_depth("main", "ws-a", true)
                .await
                .expect("depth"),
            0
        );
        assert!(
            store
                .resolve_binding("ws-a", WorkspaceScopeMode::Isolated)
                .await
                .is_err(),
            "deleted workspace must not resolve active binding"
        );
    }

    #[tokio::test]
    async fn sqlite_promotion_apply_deactivates_prior_and_rejects_incompatible_business() {
        let (store, _dir) = open_temp_store().await;
        let t1 = r#"
specVersion: softprobe.promotion.v1
target:
  kind: telemetry_columns
  tables: [traces]
columns:
  - name: cust_tag
    type: string
    nullable: true
    source:
      from: attribute
      key: cust.tag
"#;
        let t2 = r#"
specVersion: softprobe.promotion.v1
target:
  kind: telemetry_columns
  tables: [traces]
columns:
  - name: cust_tag_v2
    type: string
    nullable: true
    source:
      from: attribute
      key: cust.tag.v2
"#;
        let PromotionManifest::TelemetryColumns(spec_t1) =
            parse_promotion_manifest(t1).expect("parse t1")
        else {
            panic!("expected telemetry manifest t1");
        };
        let PromotionManifest::TelemetryColumns(spec_t2) =
            parse_promotion_manifest(t2).expect("parse t2")
        else {
            panic!("expected telemetry manifest t2");
        };
        store
            .apply_telemetry_promotion_guarded(
                "main",
                &spec_t1,
                &["traces".into()],
                false,
                Box::new(|_| Box::pin(async { Ok(()) })),
            )
            .await
            .expect("apply t1");
        store
            .apply_telemetry_promotion_guarded(
                "main",
                &spec_t2,
                &["traces".into()],
                false,
                Box::new(|_| Box::pin(async { Ok(()) })),
            )
            .await
            .expect("apply t2");
        let active_t = store
            .load_active_telemetry_columns_manifests("main")
            .await
            .expect("load active telemetry");
        assert_eq!(active_t.len(), 1);
        let col_names: Vec<&str> = active_t[0]
            .columns
            .iter()
            .map(|c| c.name.as_str())
            .collect();
        assert_eq!(col_names, vec!["cust_tag", "cust_tag_v2"]);

        let b1 = r#"
specVersion: softprobe.promotion.v1
target:
  kind: business_table
  table: orders
  version: 1
rowSelector:
  attribute:
    key: event.name
    equals: order.created
columns:
  - name: order_id
    type: string
    nullable: false
    source:
      from: attribute
      key: order.id
"#;
        let b2_incompatible = r#"
specVersion: softprobe.promotion.v1
target:
  kind: business_table
  table: orders
  version: 1
rowSelector:
  attribute:
    key: event.name
    equals: order.created
columns:
  - name: other_col
    type: string
    nullable: false
    source:
      from: attribute
      key: other
"#;
        let PromotionManifest::BusinessTable(spec1) = parse_promotion_manifest(b1).unwrap() else {
            panic!("expected business manifest");
        };
        let PromotionManifest::BusinessTable(spec2) =
            parse_promotion_manifest(b2_incompatible).unwrap()
        else {
            panic!("expected business manifest");
        };
        store
            .apply_business_promotion_guarded(
                "main",
                b1,
                &spec1,
                Box::new(|| Box::pin(async { Ok(()) })),
            )
            .await
            .map_err(|_| "apply b1 failed")
            .expect("apply b1");
        let err = store
            .apply_business_promotion_guarded(
                "main",
                b2_incompatible,
                &spec2,
                Box::new(|| Box::pin(async { Ok(()) })),
            )
            .await;
        assert!(matches!(err, Err(BusinessApplyError::Incompatible(_))));
    }

    #[tokio::test]
    async fn sqlite_dirty_generation_fence_and_summary_search_filters() {
        let (store, _dir) = open_temp_store().await;
        let t0 = Utc.with_ymd_and_hms(2026, 7, 1, 10, 0, 0).unwrap();
        let t1 = Utc.with_ymd_and_hms(2026, 7, 1, 11, 0, 0).unwrap();
        let t0_ns = crate::models::event_time::to_ns(t0);
        let t1_ns = crate::models::event_time::to_ns(t1);

        store
            .upsert_dirty(
                "main",
                "_default",
                false,
                &[DirtyHint {
                    session_id: "s1".into(),
                    min_ts_ns: t0_ns,
                    max_ts_ns: t0_ns + 1_000,
                }],
            )
            .await
            .expect("dirty 1");
        assert_eq!(
            store.dirty_depth("main", "_default", false).await.unwrap(),
            1
        );

        let (claims, _) = store
            .claim_dirty("main", "_default", false, 10, Duration::from_secs(30))
            .await
            .expect("claim");
        assert_eq!(claims.len(), 1);
        assert_eq!(claims[0].generation, 1);

        store
            .upsert_dirty(
                "main",
                "_default",
                false,
                &[DirtyHint {
                    session_id: "s1".into(),
                    min_ts_ns: t0_ns,
                    max_ts_ns: t1_ns,
                }],
            )
            .await
            .expect("dirty 2");

        let rows = [
            SummaryRow {
                session_id: "s1".into(),
                start_time_ns: t0_ns,
                end_time_ns: Some(t0_ns + 500),
                observation_count: 3,
                error_count: 1,
                input_tokens: Some(10),
                output_tokens: Some(20),
                total_tokens: Some(30),
                total_cost: Some(0.5),
                agent_name: Some("coder".into()),
                user_id: Some("u1".into()),
                model_name: Some("claude".into()),
            },
            SummaryRow {
                session_id: "s2".into(),
                start_time_ns: t1_ns,
                end_time_ns: Some(t1_ns + 9_000),
                observation_count: 2,
                error_count: 0,
                input_tokens: Some(5),
                output_tokens: Some(5),
                total_tokens: Some(10),
                total_cost: Some(0.1),
                agent_name: Some("reviewer".into()),
                user_id: Some("u2".into()),
                model_name: Some("gpt-4o".into()),
            },
        ];

        let stale_res = store
            .publish_claimed_summary_rows(
                "main",
                "_default",
                false,
                &claims,
                &claims[0].claim_token,
                &rows[..1],
            )
            .await;
        assert!(
            stale_res.is_err(),
            "stale generation must reject publication"
        );
        assert!(
            store
                .lookup_session_summary_window("main", "_default", false, "s1")
                .await
                .unwrap()
                .is_none(),
            "stale summary must not be published"
        );
        assert_eq!(
            store.dirty_depth("main", "_default", false).await.unwrap(),
            1
        );

        let (claims2, _) = store
            .claim_dirty("main", "_default", false, 10, Duration::from_secs(30))
            .await
            .expect("re-claim");
        assert_eq!(claims2.len(), 1);
        assert_eq!(claims2[0].generation, 2);
        let (acked2, _, _) = store
            .publish_claimed_summary_rows(
                "main",
                "_default",
                false,
                &claims2,
                &claims2[0].claim_token,
                &rows[..1],
            )
            .await
            .expect("publish");
        assert_eq!(acked2, 1);
        store
            .upsert_summary_rows("main", "_default", false, &rows[1..])
            .await
            .expect("upsert s2");
        assert_eq!(
            store.dirty_depth("main", "_default", false).await.unwrap(),
            0
        );

        let window = store
            .lookup_session_summary_window("main", "_default", false, "s1")
            .await
            .expect("window")
            .expect("s1 window");
        assert_eq!(window.0, t0);

        let req = SessionSearchRequest {
            from: t0 - chrono::Duration::hours(1),
            to: t1 + chrono::Duration::hours(1),
            has_errors: None,
            user_id: None,
            model_name: None,
            agent_name: None,
            roots_only: true,
            order_by: SessionOrderBy::StartTime,
            order: SortDirection::Desc,
            limit: Some(1),
            cursor: None,
        };
        let page1 = store
            .search_session_summary("main", "_default", false, &req, 1)
            .await
            .expect("page1");
        assert_eq!(page1.items.len(), 1);
        assert_eq!(page1.items[0].session_id, "s2");
        assert!(page1.next_cursor.is_some());

        let mut req2 = req.clone();
        req2.cursor = page1.next_cursor.clone();
        let page2 = store
            .search_session_summary("main", "_default", false, &req2, 1)
            .await
            .expect("page2");
        assert_eq!(page2.items.len(), 1);
        assert_eq!(page2.items[0].session_id, "s1");
        assert!(page2.next_cursor.is_none());

        let mut filtered = req.clone();
        filtered.has_errors = Some(true);
        filtered.agent_name = Some("coder".into());
        filtered.user_id = Some("u1".into());
        filtered.model_name = Some("claude".into());
        filtered.limit = Some(10);
        let res = store
            .search_session_summary("main", "_default", false, &filtered, 10)
            .await
            .expect("filtered");
        assert_eq!(res.items.len(), 1);
        assert_eq!(res.items[0].session_id, "s1");
    }

    #[tokio::test]
    async fn sqlite_two_stores_preserve_concurrent_promotions_and_reject_delta_conflicts() {
        use crate::promotion::{parse_promotion_manifest, PromotionManifest};
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::sync::{Barrier, Notify};

        let dir = TempDir::new().expect("tempdir");
        let db_path = dir.path().join("concurrent.meta.sqlite");
        let store_a = Arc::new(
            SqliteMetadataStore::open(&db_path, "main")
                .await
                .expect("open store A"),
        );
        let store_b = Arc::new(
            SqliteMetadataStore::open(&db_path, "main")
                .await
                .expect("open store B"),
        );

        let parse_tel = |yaml: &str| match parse_promotion_manifest(yaml).expect("parse yaml") {
            PromotionManifest::TelemetryColumns(spec) => spec,
            _ => panic!("expected telemetry_columns"),
        };

        let base_spec = parse_tel(
            r#"
specVersion: softprobe.promotion.v1
target:
  kind: telemetry_columns
  tables: [traces]
columns:
  - name: col_base
    type: string
    nullable: true
    source:
      from: attribute
      key: custom.base
"#,
        );
        let spec_a = parse_tel(
            r#"
specVersion: softprobe.promotion.v1
target:
  kind: telemetry_columns
  tables: [traces]
columns:
  - name: col_a
    type: string
    nullable: true
    source:
      from: attribute
      key: custom.a
"#,
        );
        let spec_b = parse_tel(
            r#"
specVersion: softprobe.promotion.v1
target:
  kind: telemetry_columns
  tables: [traces]
columns:
  - name: col_b
    type: string
    nullable: true
    source:
      from: attribute
      key: custom.b
"#,
        );

        store_a
            .apply_telemetry_promotion_guarded(
                "main",
                &base_spec,
                &["traces".into()],
                false,
                Box::new(|_| Box::pin(async { Ok(()) })),
            )
            .await
            .expect("seed base S");

        // Force Store A and Store B to BOTH read the exact same initial snapshot `S` before either commits:
        // - Both arrive at `both_read_s` barrier inside their first `apply_ddl` call.
        // - Store A proceeds immediately to commit `S + A`, then notifies `a_committed`.
        // - Store B waits for `a_committed` before attempting activation of its stale `S + B` snapshot,
        //   detects StaleSnapshot inside `BEGIN IMMEDIATE`, retries against `S + A`, and commits `S + A + B`!
        let both_read_s = Arc::new(Barrier::new(2));
        let a_committed = Arc::new(Notify::new());
        let b_ddl_calls = Arc::new(AtomicUsize::new(0));

        let store_a_task = {
            let store = Arc::clone(&store_a);
            let barrier = Arc::clone(&both_read_s);
            let notify = Arc::clone(&a_committed);
            let spec = spec_a.clone();
            tokio::spawn(async move {
                let barrier_ddl = Arc::clone(&barrier);
                let res = store
                    .apply_telemetry_promotion_guarded(
                        "main",
                        &spec,
                        &["traces".into()],
                        false,
                        Box::new(move |_| {
                            let b = Arc::clone(&barrier_ddl);
                            Box::pin(async move {
                                b.wait().await;
                                Ok(())
                            })
                        }),
                    )
                    .await;
                notify.notify_one();
                res
            })
        };

        let store_b_task = {
            let store = Arc::clone(&store_b);
            let barrier = Arc::clone(&both_read_s);
            let notify = Arc::clone(&a_committed);
            let calls = Arc::clone(&b_ddl_calls);
            let spec = spec_b.clone();
            tokio::spawn(async move {
                store
                    .apply_telemetry_promotion_guarded(
                        "main",
                        &spec,
                        &["traces".into()],
                        false,
                        Box::new(move |_| {
                            let b = Arc::clone(&barrier);
                            let n = Arc::clone(&notify);
                            let c = Arc::clone(&calls);
                            Box::pin(async move {
                                if c.fetch_add(1, Ordering::SeqCst) == 0 {
                                    b.wait().await;
                                    n.notified().await;
                                }
                                Ok(())
                            })
                        }),
                    )
                    .await
            })
        };

        store_a_task
            .await
            .expect("join A")
            .expect("store A apply S+A");
        store_b_task
            .await
            .expect("join B")
            .expect("store B retry-merge S+A+B");
        assert!(
            b_ddl_calls.load(Ordering::SeqCst) >= 2,
            "store B must observe StaleSnapshot and retry against S+A"
        );

        let active = store_a
            .load_active_telemetry_columns_manifests("main")
            .await
            .expect("reload final active manifest");
        assert_eq!(active.len(), 1);
        let mut names: Vec<&str> = active[0].columns.iter().map(|c| c.name.as_str()).collect();
        names.sort();
        assert_eq!(
            names,
            vec!["col_a", "col_b", "col_base"],
            "concurrent two-store activations MUST preserve S, A, and B without losing A"
        );

        // Second check: strict_delta conflict across two independent stores on the same new column
        // name with different sources -> Store A commits `col_x -> src.a`, Store B detects stale
        // snapshot, retries against live `S+A+B+col_x(src.a)`, and rejects with conflict leaving
        // Store A's mapping intact!
        let delta_a = parse_tel(
            r#"
specVersion: softprobe.promotion.v1
target:
  kind: telemetry_columns
  tables: [traces]
columns:
  - name: col_x
    type: string
    nullable: true
    source:
      from: attribute
      key: src.a
"#,
        );
        let delta_b = parse_tel(
            r#"
specVersion: softprobe.promotion.v1
target:
  kind: telemetry_columns
  tables: [traces]
columns:
  - name: col_x
    type: string
    nullable: true
    source:
      from: attribute
      key: src.b
"#,
        );

        let both_read_delta = Arc::new(Barrier::new(2));
        let delta_a_done = Arc::new(Notify::new());
        let delta_b_calls = Arc::new(AtomicUsize::new(0));

        let da_task = {
            let store = Arc::clone(&store_a);
            let barrier = Arc::clone(&both_read_delta);
            let notify = Arc::clone(&delta_a_done);
            tokio::spawn(async move {
                let res = store
                    .apply_telemetry_promotion_guarded(
                        "main",
                        &delta_a,
                        &["traces".into()],
                        true,
                        Box::new(move |_| {
                            let b = Arc::clone(&barrier);
                            Box::pin(async move {
                                b.wait().await;
                                Ok(())
                            })
                        }),
                    )
                    .await;
                notify.notify_one();
                res
            })
        };
        let db_task = {
            let store = Arc::clone(&store_b);
            let barrier = Arc::clone(&both_read_delta);
            let notify = Arc::clone(&delta_a_done);
            let calls = Arc::clone(&delta_b_calls);
            tokio::spawn(async move {
                store
                    .apply_telemetry_promotion_guarded(
                        "main",
                        &delta_b,
                        &["traces".into()],
                        true,
                        Box::new(move |_| {
                            let b = Arc::clone(&barrier);
                            let n = Arc::clone(&notify);
                            let c = Arc::clone(&calls);
                            Box::pin(async move {
                                if c.fetch_add(1, Ordering::SeqCst) == 0 {
                                    b.wait().await;
                                    n.notified().await;
                                }
                                Ok(())
                            })
                        }),
                    )
                    .await
            })
        };

        da_task
            .await
            .expect("join delta A")
            .expect("delta A commits col_x -> src.a");
        let db_err = db_task
            .await
            .expect("join delta B")
            .expect_err("delta B must fail closed on conflicting col_x source after stale retry");
        assert!(
            format!("{db_err:#}").contains("already declared with a different source"),
            "unexpected delta conflict error: {db_err:#}"
        );

        let final_active = store_b
            .load_active_telemetry_columns_manifests("main")
            .await
            .expect("reload after delta conflict");
        let col_x = final_active[0]
            .columns
            .iter()
            .find(|c| c.name == "col_x")
            .expect("col_x preserved");
        assert_eq!(
            col_x.source,
            crate::promotion::PromotionSource::Attribute {
                key: "src.a".to_string()
            },
            "Store A's committed mapping must remain intact after Store B's stale conflict"
        );
    }

    #[tokio::test]
    async fn sqlite_startup_seed_retry_preserves_concurrently_approved_custom_columns_and_rejects_conflicts(
    ) {
        use crate::promotion::{parse_promotion_manifest, PromotionManifest};
        use tokio::sync::Barrier;

        let dir = TempDir::new().expect("tempdir");
        let db_path = dir.path().join("startup_seed_race.meta.sqlite");
        let store_a = Arc::new(
            SqliteMetadataStore::open(&db_path, "main")
                .await
                .expect("open store A"),
        );
        let store_b = Arc::new(
            SqliteMetadataStore::open(&db_path, "main")
                .await
                .expect("open store B"),
        );

        let seed_yaml = include_str!("../../docs/promotion/traces-query-hot-attrs.yaml");
        let custom_spec = match parse_promotion_manifest(
            r#"
specVersion: softprobe.promotion.v1
target:
  kind: telemetry_columns
  tables: [traces]
columns:
  - name: col_a
    type: string
    nullable: true
    source:
      from: attribute
      key: custom.a
"#,
        )
        .expect("parse col_a")
        {
            PromotionManifest::TelemetryColumns(spec) => spec,
            _ => panic!("expected telemetry manifest"),
        };

        // Case 1: Store B reads empty initial snapshot `[]`, pauses before activate;
        // Store A commits canonical seed + approves `col_a`;
        // Store B resumes -> hits `StaleSnapshot`, re-evaluates live active manifest,
        // sees canonical seed is already satisfied, and exits as a no-op preserving `col_a`!
        let b_read_empty = Arc::new(Barrier::new(2));
        let a_finished = Arc::new(Barrier::new(2));

        let b_task = {
            let store = Arc::clone(&store_b);
            let read_bar = Arc::clone(&b_read_empty);
            let done_bar = Arc::clone(&a_finished);
            tokio::spawn(async move {
                store
                    .record_active_telemetry_promotion_spec_with_hook(
                        seed_yaml,
                        &["traces".into()],
                        move |attempt| {
                            let rb = Arc::clone(&read_bar);
                            let db = Arc::clone(&done_bar);
                            async move {
                                if attempt == 0 {
                                    rb.wait().await;
                                    db.wait().await;
                                }
                            }
                        },
                    )
                    .await
            })
        };

        b_read_empty.wait().await;
        store_a
            .record_active_telemetry_promotion_spec("main", seed_yaml, &["traces".into()])
            .await
            .expect("Store A seeds canonical hot attrs");
        store_a
            .apply_telemetry_promotion_guarded(
                "main",
                &custom_spec,
                &["traces".into()],
                false,
                Box::new(|_| Box::pin(async { Ok(()) })),
            )
            .await
            .expect("Store A approves custom col_a");
        a_finished.wait().await;

        b_task
            .await
            .expect("join Store B")
            .expect("Store B startup seed converges without overwriting col_a");

        let active = store_a
            .load_active_telemetry_columns_manifests("main")
            .await
            .expect("load active after startup seed race");
        assert_eq!(active.len(), 1);
        assert!(
            active[0].columns.iter().any(|c| c.name == "col_a"),
            "concurrently approved custom column `col_a` MUST survive Store B's startup seed retry: {:?}",
            active[0].columns.iter().map(|c| &c.name).collect::<Vec<_>>()
        );
        assert!(
            active[0].columns.iter().any(|c| c.name == "model_name"),
            "canonical hot attr columns must also remain active"
        );

        // Case 2: Fresh store where Store A only approved custom `col_only` (without hot attrs)
        // while Store B paused on empty snapshot -> Store B retries, merges `col_only + seed`,
        // preserving `col_only` AND activating canonical hot attrs!
        let db_path2 = dir.path().join("startup_seed_merge.meta.sqlite");
        let store_a2 = Arc::new(SqliteMetadataStore::open(&db_path2, "main").await.unwrap());
        let store_b2 = Arc::new(SqliteMetadataStore::open(&db_path2, "main").await.unwrap());
        let b2_read = Arc::new(Barrier::new(2));
        let a2_done = Arc::new(Barrier::new(2));
        let b2_task = {
            let store = Arc::clone(&store_b2);
            let rb = Arc::clone(&b2_read);
            let db = Arc::clone(&a2_done);
            tokio::spawn(async move {
                store
                    .record_active_telemetry_promotion_spec_with_hook(
                        seed_yaml,
                        &["traces".into()],
                        move |attempt| {
                            let rb = Arc::clone(&rb);
                            let db = Arc::clone(&db);
                            async move {
                                if attempt == 0 {
                                    rb.wait().await;
                                    db.wait().await;
                                }
                            }
                        },
                    )
                    .await
            })
        };
        b2_read.wait().await;
        store_a2
            .apply_telemetry_promotion_guarded(
                "main",
                &custom_spec,
                &["traces".into()],
                false,
                Box::new(|_| Box::pin(async { Ok(()) })),
            )
            .await
            .expect("Store A2 approves col_a before seed");
        a2_done.wait().await;
        b2_task
            .await
            .expect("join B2")
            .expect("Store B2 merges seed while preserving col_a");
        let active2 = store_a2
            .load_active_telemetry_columns_manifests("main")
            .await
            .unwrap();
        assert_eq!(active2.len(), 1);
        assert!(active2[0].columns.iter().any(|c| c.name == "col_a"));
        assert!(active2[0].columns.iter().any(|c| c.name == "model_name"));

        // Case 3: Operator approved a conflicting source for a seed column (`model_name`) ->
        // startup seed MUST fail closed instead of overwriting operator mapping!
        let db_path3 = dir.path().join("startup_seed_conflict.meta.sqlite");
        let store_c = SqliteMetadataStore::open(&db_path3, "main").await.unwrap();
        let conflicting_operator = match parse_promotion_manifest(
            r#"
specVersion: softprobe.promotion.v1
target:
  kind: telemetry_columns
  tables: [traces]
columns:
  - name: model_name
    type: string
    nullable: true
    source:
      from: attribute
      key: operator.custom.model
"#,
        )
        .unwrap()
        {
            PromotionManifest::TelemetryColumns(spec) => spec,
            _ => panic!("expected telemetry manifest"),
        };
        store_c
            .apply_telemetry_promotion_guarded(
                "main",
                &conflicting_operator,
                &["traces".into()],
                false,
                Box::new(|_| Box::pin(async { Ok(()) })),
            )
            .await
            .unwrap();
        let err = store_c
            .record_active_telemetry_promotion_spec("main", seed_yaml, &["traces".into()])
            .await
            .expect_err("startup seed must fail closed on conflicting operator source");
        assert!(
            format!("{err:#}").contains("already declared with a different source"),
            "unexpected conflict error: {err:#}"
        );
        let after_conflict = store_c
            .load_active_telemetry_columns_manifests("main")
            .await
            .unwrap();
        assert_eq!(
            after_conflict[0].columns[0].source,
            crate::promotion::PromotionSource::Attribute {
                key: "operator.custom.model".to_string()
            }
        );
    }
}
