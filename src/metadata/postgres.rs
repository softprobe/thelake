use super::{ApplyDdlFn, ApplyTelemetryDdlFn, MetadataFuture, MetadataStore};
use crate::async_jobs::{LeaseStore, PostgresLeaseStore};
use crate::promotion::{
    business_manifest_from_row, business_spec_activation, ensure_promotion_metadata_tables,
    load_active_telemetry_columns_manifests, run_business_apply, run_telemetry_apply,
    telemetry_spec_activation, BusinessApplyError, BusinessTableManifest, PromotionSpecActivation,
    PromotionSpecLoadError, TelemetryColumnsManifest,
};
use crate::session_summary::list_query::{SessionSearchRequest, SessionSearchResponse};
use crate::session_summary::reduce::{
    claim_dirty, claim_dirty_for_workspace, dirty_depth, dirty_depth_for_workspace,
    load_summary_bounds, load_summary_bounds_for_workspace, publish_claimed_summary_rows,
    upsert_summary_rows, upsert_summary_rows_for_workspace,
};
use crate::session_summary::{
    lookup_session_summary_window_for_workspace, search_session_summary_for_workspace, DirtyClaim,
    DirtyHint, SessionSummaryDirty, SessionSummaryListError, SummaryRow,
};
use crate::storage::ducklake::PhysicalScope;
use crate::workspace::{parse_postgres_catalog_config, quote_pg_ident};
use crate::workspace_scope::{WorkspaceBinding, WorkspaceScopeMode};
use anyhow::{anyhow, bail, Context, Result};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use deadpool_postgres::{Manager, ManagerConfig, Pool, RecyclingMethod};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio_postgres::NoTls;

#[derive(Clone)]
pub struct PostgresMetadataStore {
    pool: Pool,
    registry_schema: String,
    leases: Arc<PostgresLeaseStore>,
}

impl PostgresMetadataStore {
    pub fn new(pool: Pool, registry_schema: impl Into<String>) -> Self {
        let registry_schema = registry_schema.into();
        let leases = Arc::new(PostgresLeaseStore::new(pool.clone(), &registry_schema));
        Self {
            pool,
            registry_schema,
            leases,
        }
    }

    async fn insert_physical_scope(
        &self,
        client: &impl deadpool_postgres::GenericClient,
        physical: &PhysicalScope,
    ) -> Result<String> {
        let physical_scope_id = physical.id().registry_token().to_string();
        let inserted = client
            .query_opt(
                &crate::sql::metadata_postgres::physical_scope_insert_sql(&self.registry_schema),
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
                &crate::sql::metadata_postgres::physical_scope_lookup_sql(&self.registry_schema),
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
                &crate::sql::metadata_postgres::physical_scope_touch_sql(&self.registry_schema),
                &[&existing_id],
            )
            .await?;
        Ok(existing_id)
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
                &include_str!("../sql/schema/promotion_specs_deactivate_by_ids.sql")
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
            &include_str!("../sql/schema/promotion_specs_deactivate.sql")
                .replace("{{schema}}", &schema),
            &[
                &activation.target_kind,
                &activation.target_tables,
                &activation.spec_id,
            ],
        )
        .await?;
        tx.execute(
            &crate::sql::metadata_postgres::promotion_specs_upsert_sql(metadata_schema),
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

    async fn load_active_telemetry_manifests_tx(
        tx: &deadpool_postgres::Transaction<'_>,
        metadata_schema: &str,
    ) -> Result<Vec<(String, TelemetryColumnsManifest)>> {
        let schema = metadata_schema.replace('"', "\"\"");
        let rows = tx
            .query(
                &include_str!("../sql/schema/promotion_specs_load_active_telemetry.sql")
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

    async fn load_business_manifest_tx(
        tx: &deadpool_postgres::Transaction<'_>,
        metadata_schema: &str,
        table_name: &str,
    ) -> Result<Option<BusinessTableManifest>> {
        let rows = tx
            .query(
                &crate::sql::metadata_postgres::promotion_load_business_by_table_sql(
                    metadata_schema,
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
            crate::sql::metadata_postgres::ADVISORY_XACT_LOCK_SQL,
            &[&format!("{metadata_schema}:{lock_suffix}")],
        )
        .await?;
        Ok(())
    }
}

#[async_trait]
impl MetadataStore for PostgresMetadataStore {
    fn lease_store(&self) -> Arc<dyn LeaseStore> {
        self.leases.clone()
    }

    fn pg_pool(&self) -> Option<&Pool> {
        Some(&self.pool)
    }

    fn registry_schema(&self) -> &str {
        &self.registry_schema
    }

    fn is_sqlite(&self) -> bool {
        false
    }

    async fn ensure_registry(&self) -> Result<()> {
        let client = self.pool.get().await?;
        let registry_ddl = include_str!("../sql/schema/runtime_control.sql")
            .replace("{{schema}}", &quote_pg_ident(&self.registry_schema));
        client.batch_execute(&registry_ddl).await.map_err(|error| {
            anyhow!(
                "failed to initialize registry schema {}: {error}",
                self.registry_schema
            )
        })?;
        Ok(())
    }

    async fn ensure_scope_tables(
        &self,
        scope: &PhysicalScope,
        mode: WorkspaceScopeMode,
    ) -> Result<()> {
        let client = self.pool.get().await?;
        ensure_promotion_metadata_tables(&client, scope.pg_namespace())
            .await
            .context("failed to initialize promotion metadata tables")?;
        if mode == WorkspaceScopeMode::Shared {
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
        Ok(())
    }

    async fn run_with_scope_init_lock(
        &self,
        scope: &PhysicalScope,
        action: MetadataFuture<'_, Result<()>>,
    ) -> Result<()> {
        let mut client = self.pool.get().await?;
        let transaction = client.transaction().await?;
        let scope_token = scope.id().registry_token().to_string();
        transaction
            .query_one(
                crate::sql::metadata_postgres::ADVISORY_XACT_LOCK_SQL,
                &[&scope_token],
            )
            .await?;
        let result = action.await;
        transaction.commit().await?;
        result
    }

    async fn provision_scope(
        &self,
        workspace_id: &str,
        physical: &PhysicalScope,
    ) -> Result<PhysicalScope> {
        let mut client = self.pool.get().await?;
        let transaction = client.transaction().await?;
        let physical_scope_id = self.insert_physical_scope(&transaction, physical).await?;
        let provision_sql =
            crate::sql::maintenance::workspace_purge::workspace_binding_provision_sql(
                &self.registry_schema,
            );
        let row = transaction
            .query_opt(&provision_sql, &[&workspace_id, &physical_scope_id])
            .await?;
        if row.is_none() {
            bail!("scope conflict for scope {}", workspace_id);
        }
        transaction.commit().await?;
        Ok(physical.clone())
    }

    async fn resolve_binding(
        &self,
        workspace_id: &str,
        mode: WorkspaceScopeMode,
    ) -> Result<WorkspaceBinding> {
        let client = self.pool.get().await?;
        let sql = crate::sql::maintenance::workspace_purge::workspace_binding_resolve_sql(
            &self.registry_schema,
        );
        let row = client.query_opt(&sql, &[&workspace_id]).await?;
        let Some(row) = row else {
            bail!("unknown scope: {workspace_id}");
        };
        let physical =
            PhysicalScope::from_registry_row(row.get(0), row.get(1), row.get(2), row.get(3));
        WorkspaceBinding::new(workspace_id, physical, mode).map_err(Into::into)
    }

    async fn list_scopes(&self) -> Result<Vec<(String, PhysicalScope)>> {
        let client = self.pool.get().await?;
        let list_sql = crate::sql::maintenance::workspace_purge::workspace_binding_list_sql(
            &self.registry_schema,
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

    async fn request_workspace_deletion(
        &self,
        workspace_id: &str,
        physical: &PhysicalScope,
    ) -> Result<()> {
        let mut client = self.pool.get().await?;
        let transaction = client.transaction().await?;
        let physical_scope_id = self.insert_physical_scope(&transaction, physical).await?;
        let tombstone_sql =
            crate::sql::maintenance::workspace_purge::workspace_binding_tombstone_sql(
                &self.registry_schema,
            );
        transaction
            .execute(&tombstone_sql, &[&workspace_id, &physical_scope_id])
            .await?;
        transaction.commit().await?;
        Ok(())
    }

    async fn workspace_deletion_status(&self, workspace_id: &str) -> Result<Option<String>> {
        let client = self.pool.get().await?;
        let status_sql =
            crate::sql::maintenance::workspace_purge::workspace_binding_deletion_status_sql(
                &self.registry_schema,
            );
        let row = client.query_opt(&status_sql, &[&workspace_id]).await?;
        Ok(row.map(|row| row.get::<_, String>(0)))
    }

    async fn pending_workspace_deletions(&self) -> Result<Vec<String>> {
        let client = self.pool.get().await?;
        let pending_sql =
            crate::sql::maintenance::workspace_purge::workspace_binding_pending_deletions_sql(
                &self.registry_schema,
            );
        Ok(client
            .query(&pending_sql, &[])
            .await?
            .into_iter()
            .map(|row| row.get::<_, String>(0))
            .collect())
    }

    async fn complete_workspace_deletion(
        &self,
        metadata_schema: &str,
        workspace_id: &str,
    ) -> Result<()> {
        let mut client = self.pool.get().await?;
        let transaction = client.transaction().await?;
        for table in [
            "session_summary",
            "session_summary_dirty",
            "tag_index",
            "tag_value_index",
        ] {
            let delete_sql = crate::sql::maintenance::workspace_purge::workspace_summary_delete_sql(
                metadata_schema,
                table,
            );
            transaction.execute(&delete_sql, &[&workspace_id]).await?;
        }
        let mark_deleted_sql =
            crate::sql::maintenance::workspace_purge::workspace_binding_mark_deleted_sql(
                &self.registry_schema,
            );
        transaction
            .execute(&mark_deleted_sql, &[&workspace_id])
            .await?;
        transaction.commit().await?;
        Ok(())
    }

    async fn load_active_telemetry_columns_manifests(
        &self,
        metadata_schema: &str,
    ) -> Result<Vec<TelemetryColumnsManifest>> {
        let client = self.pool.get().await?;
        load_active_telemetry_columns_manifests(&client, metadata_schema)
            .await
            .map_err(map_spec_load_error)
    }

    async fn load_active_business_table_manifests(
        &self,
        metadata_schema: &str,
    ) -> Result<Vec<BusinessTableManifest>> {
        let client = self.pool.get().await?;
        let rows = client
            .query(
                &crate::sql::metadata_postgres::promotion_load_active_business_sql(metadata_schema),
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

    async fn record_active_telemetry_promotion_spec(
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

    async fn apply_telemetry_promotion_guarded(
        &self,
        metadata_schema: &str,
        spec: &TelemetryColumnsManifest,
        target_tables: &[String],
        strict_delta: bool,
        apply_ddl: ApplyTelemetryDdlFn,
    ) -> Result<String> {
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
        // Re-load and validate the ACTUAL resulting active manifest set inside `tx` before COMMIT (R3 P1-09).
        let final_rows = Self::load_active_telemetry_manifests_tx(&tx, metadata_schema).await?;
        let final_manifests: Vec<TelemetryColumnsManifest> =
            final_rows.into_iter().map(|(_, m)| m).collect();
        crate::promotion::validate_active_telemetry_manifests_consistent(&final_manifests)
            .map_err(anyhow::Error::new)?;
        tx.commit().await?;
        Ok(spec_id)
    }

    async fn apply_business_promotion_guarded(
        &self,
        metadata_schema: &str,
        manifest_yaml: &str,
        spec: &BusinessTableManifest,
        apply_ddl: ApplyDdlFn,
    ) -> std::result::Result<String, BusinessApplyError> {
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

    async fn upsert_dirty(
        &self,
        metadata_schema: &str,
        workspace_id: &str,
        workspace_scoped: bool,
        hints: &[DirtyHint],
    ) -> Result<()> {
        let writer = if workspace_scoped {
            SessionSummaryDirty::new_for_workspace(self.pool.clone(), metadata_schema, workspace_id)
        } else {
            SessionSummaryDirty::new(self.pool.clone(), metadata_schema, workspace_id)
        };
        writer.upsert_dirty_pg(hints).await
    }

    async fn dirty_depth(
        &self,
        metadata_schema: &str,
        workspace_id: &str,
        workspace_scoped: bool,
    ) -> Result<i64> {
        if workspace_scoped {
            dirty_depth_for_workspace(&self.pool, metadata_schema, workspace_id).await
        } else {
            dirty_depth(&self.pool, metadata_schema).await
        }
    }

    async fn claim_dirty(
        &self,
        metadata_schema: &str,
        workspace_id: &str,
        workspace_scoped: bool,
        limit: u64,
        claim_ttl: Duration,
    ) -> Result<(Vec<DirtyClaim>, DateTime<Utc>)> {
        if workspace_scoped {
            claim_dirty_for_workspace(&self.pool, metadata_schema, workspace_id, limit, claim_ttl)
                .await
        } else {
            claim_dirty(&self.pool, metadata_schema, limit, claim_ttl).await
        }
    }

    async fn load_summary_bounds(
        &self,
        metadata_schema: &str,
        workspace_id: &str,
        workspace_scoped: bool,
        session_ids: &[String],
    ) -> Result<HashMap<String, (i64, Option<i64>)>> {
        if workspace_scoped {
            load_summary_bounds_for_workspace(
                &self.pool,
                metadata_schema,
                workspace_id,
                session_ids,
            )
            .await
        } else {
            load_summary_bounds(&self.pool, metadata_schema, session_ids).await
        }
    }

    async fn upsert_summary_rows(
        &self,
        metadata_schema: &str,
        workspace_id: &str,
        workspace_scoped: bool,
        rows: &[SummaryRow],
    ) -> Result<()> {
        if workspace_scoped {
            upsert_summary_rows_for_workspace(&self.pool, metadata_schema, workspace_id, rows).await
        } else {
            upsert_summary_rows(&self.pool, metadata_schema, rows).await
        }
    }

    async fn publish_claimed_summary_rows(
        &self,
        metadata_schema: &str,
        workspace_id: &str,
        workspace_scoped: bool,
        claims: &[DirtyClaim],
        claim_token: &str,
        rows: &[SummaryRow],
    ) -> Result<(u64, Duration, Duration)> {
        publish_claimed_summary_rows(
            &self.pool,
            metadata_schema,
            workspace_scoped.then_some(workspace_id),
            claims,
            claim_token,
            rows,
        )
        .await
    }

    async fn search_session_summary(
        &self,
        metadata_schema: &str,
        workspace_id: &str,
        workspace_scoped: bool,
        request: &SessionSearchRequest,
        limit: usize,
    ) -> Result<SessionSearchResponse, SessionSummaryListError> {
        search_session_summary_for_workspace(
            &self.pool,
            metadata_schema,
            workspace_scoped.then_some(workspace_id),
            request,
            limit,
        )
        .await
    }

    async fn lookup_session_summary_window(
        &self,
        metadata_schema: &str,
        workspace_id: &str,
        workspace_scoped: bool,
        session_id: &str,
    ) -> Result<Option<(DateTime<Utc>, DateTime<Utc>)>, SessionSummaryListError> {
        lookup_session_summary_window_for_workspace(
            &self.pool,
            metadata_schema,
            workspace_scoped.then_some(workspace_id),
            session_id,
        )
        .await
    }
}

pub(crate) fn build_pg_pool(metadata_path: &str) -> Result<Pool> {
    let mut pg = tokio_postgres::Config::new();
    parse_postgres_catalog_config(&mut pg, metadata_path)?;
    let mgr_config = ManagerConfig {
        recycling_method: RecyclingMethod::Fast,
    };
    let mgr = Manager::from_config(pg, NoTls, mgr_config);
    Pool::builder(mgr).max_size(8).build().map_err(Into::into)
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
