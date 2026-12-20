use super::catalog_pool::{CatalogPool, DevReset};
use super::{
    DuckLakeAccess, PhysicalScope, SharedScopeError, SharedScopeErrorCode, WorkspaceBinding,
    WorkspaceScopeMode,
};
use crate::promotion::{BusinessTableManifest, TelemetryColumnsManifest, TelemetryTable};
use crate::sql::schema::{
    base_table_ddl, insert_order_by, is_otlp_table, LOGS, SCORES, SCORE_CONFIGS, TRACES,
};
use crate::storage::schema::attribute_map::parquet_select_for_table;
use crate::storage::schema::otlp_layout::ensure_otlp_table_partition_sort;
use crate::storage::schema::tables::{ScoreConfigTable, ScoreTable};
use ::arrow::datatypes::Schema;
use ::arrow::record_batch::RecordBatch;
use anyhow::{anyhow, Result};
use duckdb::Connection;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use tracing::info;

/// Serializes dev resets per physical catalog across pools in one process.
static RESET_LOCKS: OnceLock<Mutex<HashMap<String, Arc<Mutex<()>>>>> = OnceLock::new();

#[cfg(test)]
pub(crate) mod preflight_test_hooks {
    use super::PhysicalScope;
    use anyhow::Result;
    use std::collections::HashMap;
    use std::sync::{Mutex, OnceLock};

    #[derive(Default)]
    struct ScopeHookState {
        attempts: usize,
        inject_stale_inlined_remaining: usize,
    }

    static HOOKS: OnceLock<Mutex<HashMap<String, ScopeHookState>>> = OnceLock::new();

    pub(crate) struct ScopedPreflightHookGuard {
        scope_key: String,
    }

    impl ScopedPreflightHookGuard {
        pub(crate) fn arm(scope_key: String, inject_stale_inlined: usize) -> Self {
            let mut map = HOOKS
                .get_or_init(|| Mutex::new(HashMap::new()))
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            map.insert(
                scope_key.clone(),
                ScopeHookState {
                    attempts: 0,
                    inject_stale_inlined_remaining: inject_stale_inlined,
                },
            );
            Self { scope_key }
        }

        pub(crate) fn reset(&self, inject_stale_inlined: usize) {
            let mut map = HOOKS
                .get_or_init(|| Mutex::new(HashMap::new()))
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            map.insert(
                self.scope_key.clone(),
                ScopeHookState {
                    attempts: 0,
                    inject_stale_inlined_remaining: inject_stale_inlined,
                },
            );
        }

        pub(crate) fn attempts(&self) -> usize {
            let map = HOOKS
                .get_or_init(|| Mutex::new(HashMap::new()))
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            map.get(&self.scope_key).map(|s| s.attempts).unwrap_or(0)
        }
    }

    impl Drop for ScopedPreflightHookGuard {
        fn drop(&mut self) {
            let mut map = HOOKS
                .get_or_init(|| Mutex::new(HashMap::new()))
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            map.remove(&self.scope_key);
        }
    }

    pub(super) fn on_preflight_scan(scope: &PhysicalScope, qualified_table: &str) -> Result<()> {
        let Some(hooks) = HOOKS.get() else {
            return Ok(());
        };
        let mut map = hooks.lock().unwrap_or_else(|p| p.into_inner());
        let Some(state) = map.get_mut(&scope.writer_pool_key()) else {
            return Ok(());
        };
        state.attempts += 1;
        if state.inject_stale_inlined_remaining > 0 {
            state.inject_stale_inlined_remaining -= 1;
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
            return Err(anyhow::Error::new(ddb).context(format!(
                "clean-catalog startup preflight failed validating ingest_provenance values on \
                 {qualified_table}: {msg}"
            )));
        }
        Ok(())
    }
}

use super::attach::ducklake_qualified_table_name;
use super::util::escape_sql_literal;

pub(super) struct TempParquetGuard(pub(super) PathBuf);

impl Drop for TempParquetGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PromotionSpecTracesTarget {
    TargetsTraces,
    OtherTablesOnly,
    InconsistentMetadata {
        pg_tables: Vec<String>,
        yaml_tables: Vec<String>,
    },
    MalformedManifest {
        reason: String,
    },
}

pub(crate) struct DuckLakeWriter {
    /// Single write-path identity token (workspace + physical scope + mode).
    pub(super) binding: WorkspaceBinding,
    /// ATTACH capability built once from [`Self::binding`] at construction.
    pub(super) access: DuckLakeAccess,
    /// Shared catalog sessions; the writer lane serves every workspace.
    pub(super) pool: Arc<CatalogPool>,
}

impl DuckLakeWriter {
    /// Ducklake-internal physical identity (scores/otlp/promotion only).
    pub(super) fn physical_scope(&self) -> &PhysicalScope {
        self.access.physical_scope()
    }

    /// Bound catalog metadata schema — the only codec engines need upward.
    pub(crate) fn metadata_schema(&self) -> &str {
        self.access.physical_scope().pg_namespace()
    }

    pub(crate) fn workspace_scope_mode(&self) -> WorkspaceScopeMode {
        self.binding.mode
    }

    #[cfg(test)]
    pub(crate) fn writer_slot_generation_for_test(&self, index: usize) -> Option<u64> {
        self.pool.writer_slot_generation_for_test(index)
    }

    #[cfg(test)]
    pub(crate) fn arm_preflight_stale_inlined_hook_for_test(
        &self,
        inject_stale_inlined: usize,
    ) -> preflight_test_hooks::ScopedPreflightHookGuard {
        preflight_test_hooks::ScopedPreflightHookGuard::arm(
            self.physical_scope().writer_pool_key(),
            inject_stale_inlined,
        )
    }

    #[cfg(test)]
    pub(crate) async fn describe_traces_columns_for_test(&self) -> Result<HashMap<String, String>> {
        let qt = ducklake_qualified_table_name(self.physical_scope(), "traces");
        self.pool
            .with_writer(move |conn| crate::storage::schema::describe_table_columns(conn, &qt))
            .await
    }

    #[cfg(test)]
    pub(crate) async fn corrupt_traces_provenance_for_test(
        &self,
        span_ts: chrono::DateTime<chrono::Utc>,
        span_id: &str,
    ) -> Result<()> {
        let qt = ducklake_qualified_table_name(self.physical_scope(), "traces");
        let corrupt_tpl = include_str!(
            "../../../tests/fixtures/sqlite_preflight_corrupt_qualified_provenance.sql"
        );
        let from_ts = (span_ts - chrono::Duration::minutes(5))
            .format("%Y-%m-%d %H:%M:%S")
            .to_string();
        let to_ts = (span_ts + chrono::Duration::minutes(5))
            .format("%Y-%m-%d %H:%M:%S")
            .to_string();
        let corrupt_sql = corrupt_tpl
            .replace("{{table}}", &qt)
            .replace("{{from_ts}}", &from_ts)
            .replace("{{to_ts}}", &to_ts)
            .replace("{{span_id}}", span_id);
        self.pool
            .with_writer(move |conn| {
                conn.execute_batch("BEGIN TRANSACTION;")?;
                conn.execute_batch(&corrupt_sql)?;
                conn.execute_batch("COMMIT;")?;
                Ok(())
            })
            .await
    }

    pub(super) fn shared_workspace_id(&self) -> Result<Option<&str>> {
        if self.workspace_scope_mode() != WorkspaceScopeMode::Shared {
            return Ok(None);
        }
        Ok(Some(self.binding.workspace_id.as_str()))
    }

    pub(super) fn validate_shared_ownership(
        &self,
        record_workspace_id: Option<&str>,
        record_kind: &str,
    ) -> Result<()> {
        let Some(expected) = self.shared_workspace_id()? else {
            return Ok(());
        };
        if record_workspace_id != Some(expected) {
            return Err(anyhow!(
                "shared {record_kind} writes require workspace_id to match the authenticated workspace"
            ));
        }
        Ok(())
    }

    /// Construct a writer permanently bound to one [`WorkspaceBinding`] over a
    /// catalog pool that already attached that binding's physical scope.
    pub(crate) fn new(binding: WorkspaceBinding, pool: Arc<CatalogPool>) -> Result<Self> {
        let access = DuckLakeAccess::Workspace(binding.clone());
        if access.physical_scope() != pool.scope() {
            return Err(anyhow!(
                "workspace {} is bound to a different physical scope than the catalog pool",
                binding.workspace_id
            ));
        }
        info!(
            "DuckLake writer initialized (workspace_id={})",
            binding.workspace_id
        );
        Ok(Self {
            binding,
            access,
            pool,
        })
    }

    pub(super) fn reset_lake(
        conn: &Connection,
        scope: &PhysicalScope,
        reset: &DevReset,
    ) -> Result<()> {
        let lock = {
            let mut locks = RESET_LOCKS
                .get_or_init(|| Mutex::new(HashMap::new()))
                .lock()
                .map_err(|_| anyhow!("DuckLake reset lock map poisoned"))?;
            locks
                .entry(scope.writer_pool_key())
                .or_insert_with(|| Arc::new(Mutex::new(())))
                .clone()
        };
        let _reset_guard = lock
            .lock()
            .map_err(|_| anyhow!("DuckLake reset lock poisoned"))?;
        // Run the entire destructive dev reset under a single real Postgres catalog lock
        // transaction, clearing any old marker BEFORE dropping tables and publishing the fresh
        // `softprobe_schema_version = 'telemetry.v1'` marker strictly AFTER all four base tables,
        // reapplied promotions, and shared `workspace_id` checks all succeed (R2 P0-03).
        super::attach::with_scope_ddl_lock(scope, |catalog_tx| {
            catalog_tx.clear_marker_immediately(
                scope,
                crate::payload_policy::CATALOG_SCHEMA_MARKER_KEY,
            )?;
            Self::drop_lake_tables(conn, scope)?;
            for table_name in ["traces", "logs", "scores", "score_configs"] {
                Self::ensure_table_with_conn_inner(
                    conn, catalog_tx, scope, table_name, None, false,
                )?;
            }
            Self::reapply_promotions(conn, scope, &reset.telemetry, &reset.business)?;
            crate::storage::ducklake::validate_shared_workspace_schema(conn, scope)?;
            Self::write_catalog_schema_marker_locked(catalog_tx, scope)?;
            Ok(())
        })
    }

    fn reapply_promotions(
        conn: &Connection,
        scope: &PhysicalScope,
        telemetry: &[TelemetryColumnsManifest],
        business: &[BusinessTableManifest],
    ) -> Result<()> {
        let prefix = scope.catalog_prefix();
        for manifest in telemetry {
            for ddl in crate::promotion::telemetry_column_add_ddls(&prefix, manifest)
                .map_err(|err| anyhow!("failed to rebuild telemetry promotion: {err}"))?
            {
                conn.execute_batch(&ddl)
                    .map_err(|err| anyhow!("failed to rebuild telemetry promotion: {err}"))?;
            }
        }
        for manifest in business {
            let ddls = crate::promotion::business_table_create_ddls(&prefix, manifest)
                .map_err(|err| anyhow!("failed to rebuild business promotion: {err}"))?;
            for ddl in ddls {
                conn.execute_batch(&ddl)
                    .map_err(|err| anyhow!("failed to rebuild business promotion: {err}"))?;
            }
        }
        Ok(())
    }

    /// DuckDB type for promotion columns added from the active manifests.
    ///
    /// MAP bags must not fall through to `VARCHAR`. LIST columns (e.g. events)
    /// are owned by fidelity helpers — refuse here rather than invent a wrong type.
    fn arrow_field_to_duck_add_type(field: &::arrow::datatypes::Field) -> Result<&'static str> {
        use ::arrow::datatypes::DataType;
        match field.data_type() {
            DataType::Utf8 => Ok("VARCHAR"),
            DataType::Boolean => Ok("BOOLEAN"),
            DataType::Int64 => Ok("BIGINT"),
            DataType::Int32 => Ok("INTEGER"),
            DataType::Float64 => Ok("DOUBLE"),
            DataType::Date32 => Ok("DATE"),
            DataType::Timestamp(_, _) => Ok("TIMESTAMP_NS"),
            DataType::Map(_, _) => Ok("MAP(VARCHAR, VARCHAR)"),
            DataType::List(_) => Err(anyhow!(
                "skip LIST field '{}' in generic ADD COLUMN — fidelity helpers own it",
                field.name()
            )),
            other => Err(anyhow!(
                "refusing ADD COLUMN for field '{}' with unsupported Arrow type {other:?} \
                 (do not default to VARCHAR)",
                field.name()
            )),
        }
    }

    pub(super) fn ensure_table_with_conn(
        conn: &Connection,
        scope: &PhysicalScope,
        table_name: &str,
        custom_schema: Option<&Arc<Schema>>,
    ) -> Result<()> {
        super::attach::with_scope_ddl_lock(scope, |pg_tx| {
            Self::ensure_table_with_conn_inner(
                conn,
                pg_tx,
                scope,
                table_name,
                custom_schema,
                true,
            )?;
            Ok(())
        })
    }

    pub(super) fn verify_existing_traces_preflight(
        conn: &Connection,
        scope: &PhysicalScope,
    ) -> Result<()> {
        super::attach::with_scope_ddl_lock(scope, |pg_tx| {
            let qualified_table = ducklake_qualified_table_name(scope, "traces");
            match crate::storage::schema::describe_table_column_details(conn, &qualified_table) {
                Ok(existing_cols) => Self::verify_traces_clean_catalog_preflight_locked(
                    conn,
                    pg_tx,
                    scope,
                    &qualified_table,
                    &existing_cols,
                ),
                Err(err)
                    if crate::sql::is_confirmed_missing_relation(conn, &err, &qualified_table) =>
                {
                    Self::verify_no_reserved_traces_promotion_specs_locked(pg_tx, scope)
                }
                Err(err) => Err(err),
            }
        })
    }

    fn write_catalog_schema_marker_locked(
        pg_tx: &super::attach::CatalogTx,
        scope: &PhysicalScope,
    ) -> Result<()> {
        pg_tx.write_marker(
            scope.pg_namespace(),
            crate::payload_policy::CATALOG_SCHEMA_MARKER_KEY,
            crate::payload_policy::CATALOG_SCHEMA_MARKER_VALUE,
        )
    }

    /// Structurally classify a `promotion_specs` row's target tables by parsing BOTH PostgreSQL
    /// `target_tables` metadata AND structured YAML `target.tables`/`target.table` (R2 P1-14, R3 P0-05).
    ///
    /// - Rejects disagreement between PG metadata and YAML target declarations (fail-closed!).
    /// - Preserves valid logs-only promotions whose `source.key` mentions `traces.*`.
    /// - Fails closed when non-empty YAML cannot be structurally parsed.
    pub(crate) fn classify_promotion_spec_traces_target(
        target_tables: &str,
        manifest_json: &str,
    ) -> PromotionSpecTracesTarget {
        let pg_set: Option<std::collections::BTreeSet<String>> = {
            let set: std::collections::BTreeSet<String> = target_tables
                .split(',')
                .map(|t| t.trim().to_ascii_lowercase())
                .filter(|t| !t.is_empty())
                .collect();
            if set.is_empty() {
                None
            } else {
                Some(set)
            }
        };
        let yaml_set: Option<std::collections::BTreeSet<String>> =
            if manifest_json.trim().is_empty() {
                None
            } else {
                let doc = match serde_yaml::from_str::<serde_yaml::Value>(manifest_json) {
                    Ok(doc) => doc,
                    Err(err) => {
                        return PromotionSpecTracesTarget::MalformedManifest {
                            reason: format!("invalid YAML/JSON manifest: {err}"),
                        };
                    }
                };
                if !doc.is_mapping() {
                    return PromotionSpecTracesTarget::MalformedManifest {
                        reason: "telemetry promotion manifest must be a YAML/JSON mapping"
                            .to_string(),
                    };
                }
                doc.get("target").and_then(|target| {
                    if let Some(tables) = target.get("tables").and_then(|v| v.as_sequence()) {
                        let set: std::collections::BTreeSet<String> = tables
                            .iter()
                            .filter_map(|item| item.as_str())
                            .map(|s| s.trim().to_ascii_lowercase())
                            .filter(|s| !s.is_empty())
                            .collect();
                        if set.is_empty() {
                            None
                        } else {
                            Some(set)
                        }
                    } else if let Some(table) = target.get("table").and_then(|v| v.as_str()) {
                        let trimmed = table.trim().to_ascii_lowercase();
                        if trimmed.is_empty() {
                            None
                        } else {
                            Some(std::collections::BTreeSet::from([trimmed]))
                        }
                    } else {
                        None
                    }
                })
            };

        match (pg_set, yaml_set) {
            (Some(pg), Some(yaml)) if pg != yaml => {
                PromotionSpecTracesTarget::InconsistentMetadata {
                    pg_tables: pg.into_iter().collect(),
                    yaml_tables: yaml.into_iter().collect(),
                }
            }
            (Some(pg), Some(_)) => {
                if pg.contains("traces") {
                    PromotionSpecTracesTarget::TargetsTraces
                } else {
                    PromotionSpecTracesTarget::OtherTablesOnly
                }
            }
            (None, Some(yaml)) => {
                if yaml.contains("traces") {
                    PromotionSpecTracesTarget::TargetsTraces
                } else {
                    PromotionSpecTracesTarget::OtherTablesOnly
                }
            }
            (Some(pg), None) if manifest_json.trim().is_empty() => {
                if pg.contains("traces") {
                    PromotionSpecTracesTarget::TargetsTraces
                } else {
                    PromotionSpecTracesTarget::OtherTablesOnly
                }
            }
            // Fail closed when non-empty YAML lacks a target declaration or both are absent.
            _ => PromotionSpecTracesTarget::TargetsTraces,
        }
    }

    #[cfg(test)]
    pub(crate) fn promotion_spec_targets_traces(target_tables: &str, manifest_json: &str) -> bool {
        !matches!(
            Self::classify_promotion_spec_traces_target(target_tables, manifest_json),
            PromotionSpecTracesTarget::OtherTablesOnly
        )
    }

    fn verify_no_reserved_traces_promotion_specs_locked(
        pg_tx: &super::attach::CatalogTx,
        scope: &PhysicalScope,
    ) -> Result<()> {
        let pg_schema = scope.pg_namespace();
        if !pg_tx.table_exists(pg_schema, "promotion_specs")? {
            return Ok(());
        }
        let reserved = crate::promotion::reserved_telemetry_column_names(&TelemetryTable::Traces);
        let rows = pg_tx.list_telemetry_promotion_specs(pg_schema)?;
        for (spec_id, status, target_tables, manifest_json) in rows {
            match Self::classify_promotion_spec_traces_target(&target_tables, &manifest_json) {
                PromotionSpecTracesTarget::OtherTablesOnly => continue,
                PromotionSpecTracesTarget::InconsistentMetadata {
                    pg_tables,
                    yaml_tables,
                } => {
                    return Err(anyhow!(
                        "clean-catalog startup preflight failed for schema '{}': promotion_specs row '{}' \
                         (status='{}') has inconsistent target metadata (target_tables={:?} vs manifest target={:?}); \
                         initialize a fresh v1 catalog or reconcile legacy promotion_specs before starting",
                        pg_schema,
                        spec_id,
                        status,
                        pg_tables,
                        yaml_tables
                    ));
                }
                PromotionSpecTracesTarget::MalformedManifest { reason } => {
                    return Err(anyhow!(
                        "clean-catalog startup preflight failed for schema '{}': promotion_specs row '{}' \
                         (status='{}') has unparseable manifest_json ({}); \
                         initialize a fresh v1 catalog or purge damaged legacy promotion_specs before starting",
                        pg_schema,
                        spec_id,
                        status,
                        reason
                    ));
                }
                PromotionSpecTracesTarget::TargetsTraces => {}
            }
            let declared_columns =
                crate::promotion::extract_manifest_column_names_for_preflight(&manifest_json)
                    .map_err(|reason| {
                        anyhow!(
                            "clean-catalog startup preflight failed for schema '{}': promotion_specs row '{}' \
                             (status='{}') has malformed column declarations ({}); \
                             initialize a fresh v1 catalog or purge damaged legacy promotion_specs before starting",
                            pg_schema,
                            spec_id,
                            status,
                            reason
                        )
                    })?;
            for col_name in declared_columns {
                if reserved
                    .iter()
                    .any(|res| res.eq_ignore_ascii_case(&col_name))
                {
                    return Err(anyhow!(
                        "clean-catalog startup preflight failed for schema '{}': promotion_specs row '{}' \
                         (status='{}') declares reserved traces column '{}'; initialize a fresh v1 catalog \
                         or purge legacy promotion_specs before starting",
                        pg_schema,
                        spec_id,
                        status,
                        col_name
                    ));
                }
            }
        }
        Ok(())
    }

    fn verify_traces_ingest_provenance_schema_locked(
        conn: &Connection,
        scope: &PhysicalScope,
        qualified_table: &str,
        cols: &HashMap<String, crate::storage::schema::ColumnDescribe>,
    ) -> Result<()> {
        let pg_schema = scope.pg_namespace();
        let prov_col = cols
            .get(crate::payload_policy::INGEST_PROVENANCE_COLUMN)
            .ok_or_else(|| {
                anyhow!(
                    "clean-catalog startup preflight failed for {qualified_table}: physical base column \
                     'ingest_provenance' is missing; initialize a fresh v1 catalog"
                )
            })?;
        if normalize_duck_type(&prov_col.data_type) != "VARCHAR" {
            return Err(anyhow!(
                "clean-catalog startup preflight failed for {qualified_table}: column 'ingest_provenance' \
                 has type '{}', expected VARCHAR; initialize a fresh v1 catalog",
                prov_col.data_type
            ));
        }
        if prov_col.nullable {
            return Err(anyhow!(
                "clean-catalog startup preflight failed for {qualified_table}: column 'ingest_provenance' \
                 is nullable (expected VARCHAR NOT NULL); initialize a fresh v1 catalog"
            ));
        }
        // Double-check DuckLake catalog metadata `ducklake_column.nulls_allowed` so nullable columns
        // are caught even when DuckDB DESCRIBE omits nullability or there are 0 NULL rows.
        let meta_catalog = format!("__ducklake_metadata_{}", scope.attach_alias());
        let nullability_sql = crate::sql::ducklake::column_nullability_sql(
            &meta_catalog,
            pg_schema,
            "traces",
            crate::payload_policy::INGEST_PROVENANCE_COLUMN,
        );
        let (meta_type, nulls_allowed): (String, bool) = conn
            .query_row(&nullability_sql, [], |row| Ok((row.get(0)?, row.get(1)?)))
            .map_err(|err| {
                anyhow!(
                    "clean-catalog startup preflight failed inspecting ducklake_column metadata for \
                     {qualified_table}.ingest_provenance: {err}"
                )
            })?;
        if normalize_duck_type(&meta_type) != "VARCHAR" || nulls_allowed {
            return Err(anyhow!(
                "clean-catalog startup preflight failed for {qualified_table}: ducklake_column metadata \
                 for 'ingest_provenance' is type='{}' nulls_allowed={} (expected VARCHAR NOT NULL); \
                 initialize a fresh v1 catalog",
                meta_type,
                nulls_allowed
            ));
        }
        Ok(())
    }

    fn verify_traces_clean_catalog_preflight_locked(
        conn: &Connection,
        pg_tx: &super::attach::CatalogTx,
        scope: &PhysicalScope,
        qualified_table: &str,
        existing_cols: &HashMap<String, crate::storage::schema::ColumnDescribe>,
    ) -> Result<()> {
        let pg_schema = scope.pg_namespace();

        // 1) Control marker softprobe_schema_version = 'telemetry.v1' in physical metadata schema.
        if !pg_tx.table_exists(pg_schema, "softprobe_catalog_metadata")? {
            return Err(anyhow!(
                "clean-catalog startup preflight failed for {qualified_table}: missing control marker \
                 {}='{}' (metadata table '{pg_schema}.softprobe_catalog_metadata' does not exist); \
                 refusing to open legacy catalog — initialize a fresh v1 catalog",
                crate::payload_policy::CATALOG_SCHEMA_MARKER_KEY,
                crate::payload_policy::CATALOG_SCHEMA_MARKER_VALUE,
            ));
        }
        let marker =
            pg_tx.read_marker(pg_schema, crate::payload_policy::CATALOG_SCHEMA_MARKER_KEY)?;
        if marker.as_deref() != Some(crate::payload_policy::CATALOG_SCHEMA_MARKER_VALUE) {
            return Err(anyhow!(
                "clean-catalog startup preflight failed for {qualified_table}: control marker {}={:?}, \
                 expected '{}'; refusing to open unupgraded catalog — initialize a fresh v1 catalog",
                crate::payload_policy::CATALOG_SCHEMA_MARKER_KEY,
                marker,
                crate::payload_policy::CATALOG_SCHEMA_MARKER_VALUE,
            ));
        }

        // 2) Physical column `ingest_provenance` exists, is VARCHAR, and is NOT NULL (even with 0 NULL rows),
        //    and `timestamp` is TIMESTAMP_NS NOT NULL so the checked conjunctive full-domain scan below
        //    covers 100% of possible rows with zero NULL timestamps (R2 P1-08).
        Self::verify_traces_ingest_provenance_schema_locked(
            conn,
            scope,
            qualified_table,
            existing_cols,
        )?;
        let ts_col = existing_cols.get("timestamp").ok_or_else(|| {
            anyhow!(
                "clean-catalog startup preflight failed for {qualified_table}: physical base column \
                 'timestamp' is missing; initialize a fresh v1 catalog"
            )
        })?;
        if normalize_duck_type(&ts_col.data_type) != "TIMESTAMP_NS" || ts_col.nullable {
            return Err(anyhow!(
                "clean-catalog startup preflight failed for {qualified_table}: column 'timestamp' \
                 is type='{}' nullable={} (expected TIMESTAMP_NS NOT NULL); initialize a fresh v1 catalog",
                ts_col.data_type,
                ts_col.nullable
            ));
        }

        // 3) No active OR inactive promotion_specs declaring `ingest_provenance` or any other reserved Traces column.
        Self::verify_no_reserved_traces_promotion_specs_locked(pg_tx, scope)?;

        // 4) Every existing row in `traces` has valid non-NULL `ingest_provenance` — executed
        //    through the repository's checked fact-scan SQL gate (`prepare_checked`) spanning the
        //    complete representable signed-64-bit TIMESTAMP_NS domain (`INT64_MIN` .. `infinity`) (R2 P1-08).
        #[cfg(test)]
        preflight_test_hooks::on_preflight_scan(scope, qualified_table)?;
        let invalid_sql =
            crate::sql::ducklake::traces_invalid_provenance_count_sql(qualified_table);
        let mut stmt = crate::sql::prepare_checked(conn, &invalid_sql).map_err(|err| {
            let msg = err.to_string();
            err.context(format!(
                "clean-catalog startup preflight failed planning checked ingest_provenance scan on \
                 {qualified_table}: {msg}"
            ))
        })?;
        let invalid_rows: i64 = stmt.query_row([], |row| row.get(0)).map_err(|err| {
            let msg = err.to_string();
            anyhow::Error::new(err).context(format!(
                "clean-catalog startup preflight failed validating ingest_provenance values on \
                 {qualified_table}: {msg}"
            ))
        })?;
        if invalid_rows > 0 {
            return Err(anyhow!(
                "clean-catalog startup preflight failed for {qualified_table}: found {invalid_rows} \
                 row(s) with NULL or invalid ingest_provenance (allowed: AUTHORIZED_RECORDING, OBSERVATION); \
                 initialize a fresh v1 catalog"
            ));
        }
        Ok(())
    }

    fn ensure_table_with_conn_inner(
        conn: &Connection,
        pg_tx: &super::attach::CatalogTx,
        scope: &PhysicalScope,
        table_name: &str,
        custom_schema: Option<&Arc<Schema>>,
        publish_fresh_traces_marker: bool,
    ) -> Result<bool> {
        let qualified_table = ducklake_qualified_table_name(scope, table_name);
        let traces_existed_before = if table_name == "traces" {
            match crate::storage::schema::describe_table_column_details(conn, &qualified_table) {
                Ok(existing_cols) => {
                    Self::verify_traces_clean_catalog_preflight_locked(
                        conn,
                        pg_tx,
                        scope,
                        &qualified_table,
                        &existing_cols,
                    )?;
                    true
                }
                Err(err)
                    if crate::sql::is_confirmed_missing_relation(conn, &err, &qualified_table) =>
                {
                    Self::verify_no_reserved_traces_promotion_specs_locked(pg_tx, scope)?;
                    false
                }
                Err(err) => return Err(err),
            }
        } else {
            false
        };

        let base_ddl = base_table_ddl(table_name)
            .ok_or_else(|| anyhow!("unsupported table for DuckLake ensure: {table_name}"))?
            .replacen(
                &format!("CREATE TABLE IF NOT EXISTS {table_name}"),
                &format!("CREATE TABLE IF NOT EXISTS {qualified_table}"),
                1,
            );
        let ddl = super::layout::otlp_create_table_ddl(conn, &base_ddl, table_name)?;
        conn.execute_batch(&ddl).map_err(|error| {
            let msg = error.to_string();
            anyhow::Error::new(error).context(format!(
                "DuckLake base DDL failed for {qualified_table}: {msg}"
            ))
        })?;

        // IF NOT EXISTS preserves a live table. Verify the live base types and nullability
        // BEFORE publishing the v1 schema marker so an incomplete or mismatched physical table
        // can never be marked valid.
        let found_details =
            crate::storage::schema::describe_table_column_details(conn, &qualified_table)?;
        let found = found_details
            .iter()
            .map(|(k, v)| (k.clone(), v.data_type.clone()))
            .collect::<HashMap<_, _>>();
        let base = crate::storage::schema::tables::base_schema(table_name);
        let base_names = base
            .fields()
            .iter()
            .map(|field| field.name().to_ascii_lowercase())
            .collect::<HashSet<_>>();
        for field in base.fields() {
            let actual = found
                .get(&field.name().to_ascii_lowercase())
                .ok_or_else(|| {
                    anyhow!(
                        "base column {} is missing from {qualified_table}; clean cutover is required",
                        field.name()
                    )
                })?;
            let expected = if crate::storage::schema::attribute_map::is_variant_column(
                table_name,
                field.name(),
            ) {
                "VARIANT"
            } else {
                Self::arrow_field_to_duck_add_type(field)?
            };
            if normalize_duck_type(actual) != normalize_duck_type(expected) {
                return Err(anyhow!(
                    "base column {} on {qualified_table} has type {actual}, expected {expected}; clean cutover is required",
                    field.name()
                ));
            }
        }
        if table_name == "traces" && !traces_existed_before {
            Self::verify_traces_ingest_provenance_schema_locked(
                conn,
                scope,
                &qualified_table,
                &found_details,
            )?;
        }

        // Only active promotion manifests may extend the SQL-owned base.
        if let Some(schema) = custom_schema {
            let promoted_names = schema
                .fields()
                .iter()
                .map(|field| field.name().to_ascii_lowercase())
                .filter(|name| !base_names.contains(name))
                .collect::<HashSet<_>>();
            for (name, detail) in &found_details {
                if !base_names.contains(name) && !promoted_names.contains(name) {
                    // Compatible extra nullable physical columns (e.g., an incompatible physical
                    // column left behind after a 409-rejected promotion apply, or a previously
                    // deactivated promotion column) must NOT break cold-reopen writes with the
                    // valid active manifest; DuckLake reads absent Parquet columns as SQL NULL
                    // while Step 5 never extracts unapproved columns (R2 P1-13). Reject only
                    // non-nullable extra physical columns whose omission would break Parquet reads.
                    if !detail.nullable {
                        return Err(anyhow!(
                            "non-nullable runtime column {name} on {qualified_table} is absent from the active promotion schema"
                        ));
                    }
                }
            }
            for field in schema.fields() {
                if let Some(actual) = found.get(&field.name().to_ascii_lowercase()) {
                    if !base_names.contains(&field.name().to_ascii_lowercase()) {
                        let expected = if crate::storage::schema::attribute_map::is_variant_column(
                            table_name,
                            field.name(),
                        ) {
                            "VARIANT"
                        } else {
                            Self::arrow_field_to_duck_add_type(field)?
                        };
                        if normalize_duck_type(actual) != normalize_duck_type(expected) {
                            return Err(anyhow!(
                                "promoted column {} on {qualified_table} has type {actual}, expected {expected}",
                                field.name()
                            ));
                        }
                    }
                    continue;
                }
                if base_names.contains(&field.name().to_ascii_lowercase()) {
                    return Err(anyhow!(
                        "base column {} is missing from {qualified_table}; clean cutover is required",
                        field.name()
                    ));
                }
                // Custom schemas arrive only from active promotion manifests.
                let duck_type = Self::arrow_field_to_duck_add_type(field)?;
                conn.execute_batch(&crate::sql::writer::add_column_sql(
                    &qualified_table,
                    &super::util::quote_duckdb_ident(field.name()),
                    duck_type,
                ))
                .map_err(|error| {
                    let msg = error.to_string();
                    anyhow::Error::new(error).context(format!(
                        "failed to apply promoted column {}: {msg}",
                        field.name()
                    ))
                })?;
            }
        }

        if is_otlp_table(table_name) {
            ensure_otlp_table_partition_sort(conn, &qualified_table)?;
            super::layout::apply_otlp_writer_session(conn, table_name)?;
        }

        let created_fresh_traces = table_name == "traces" && !traces_existed_before;
        if created_fresh_traces && publish_fresh_traces_marker {
            // Publish the control marker strictly AFTER base DDL, type/nullability verification,
            // custom columns, and partition/sort layout all succeed; the enclosing PG lock
            // transaction commits this write only if the entire initialization returns Ok.
            Self::write_catalog_schema_marker_locked(pg_tx, scope)?;
        }
        Ok(created_fresh_traces)
    }

    pub(super) async fn ensure_telemetry_table_for(&self, table: &TelemetryTable) -> Result<()> {
        let table_name = match table {
            TelemetryTable::Traces => "traces",
            TelemetryTable::Logs => "logs",
        };
        let scope = self.physical_scope().clone();
        let table_name_owned = table_name.to_string();
        self.pool
            .with_writer_retrying_stale_inlined(move |conn| {
                Self::ensure_table_with_conn(conn, &scope, &table_name_owned, None)
            })
            .await?;
        self.pool.mark_table_ready(table_name);
        Ok(())
    }

    /// Create the complete shared physical schema before query slots install
    /// workspace-filtered views. Base columns come from SQL DDL; active
    /// manifests add only their declared promotion columns.
    ///
    /// Runs under a single Postgres DDL lock transaction and publishes the v1
    /// control marker strictly after ALL four shared tables, their types,
    /// `traces.ingest_provenance VARCHAR NOT NULL`, OTLP partition/sort layout,
    /// and shared `workspace_id` ownership validation all succeed.
    pub(super) fn ensure_shared_schema(conn: &Connection, scope: &PhysicalScope) -> Result<()> {
        super::attach::with_scope_ddl_lock(scope, |pg_tx| {
            let mut created_fresh_traces = false;
            for table_name in ["traces", "logs", "scores", "score_configs"] {
                let qualified_table = ducklake_qualified_table_name(scope, table_name);
                match crate::storage::schema::describe_table_columns(conn, &qualified_table) {
                    Ok(columns) if !columns.contains_key("workspace_id") => {
                        return Err(anyhow::anyhow!(
                            "{}: table {table_name} is missing workspace_id; recreate it during clean cutover",
                            SharedScopeError::new(
                                SharedScopeErrorCode::SchemaIncompatible,
                                format!(
                                    "shared workspace table {table_name} has no ownership column"
                                ),
                            )
                        ));
                    }
                    Ok(_) => {}
                    Err(error)
                        if crate::sql::is_confirmed_missing_relation(
                            conn,
                            &error,
                            &qualified_table,
                        ) => {}
                    Err(error) => return Err(error),
                }
                if Self::ensure_table_with_conn_inner(conn, pg_tx, scope, table_name, None, false)?
                {
                    created_fresh_traces = true;
                }
            }
            crate::storage::ducklake::validate_shared_workspace_schema(conn, scope)?;
            if created_fresh_traces {
                Self::write_catalog_schema_marker_locked(pg_tx, scope)?;
            }
            Ok(())
        })
    }

    async fn ensure_write_table(
        &self,
        scope: &PhysicalScope,
        table_name: &str,
        schema: Arc<Schema>,
    ) -> Result<()> {
        let pool = &self.pool;
        if !pool.is_table_ready(table_name) {
            let lock = pool.table_lock(table_name);
            let _guard = lock.lock().await;
            if !pool.is_table_ready(table_name) {
                let scope = scope.clone();
                let table_name_owned = table_name.to_string();
                pool.with_writer_retrying_stale_inlined(move |conn| {
                    Self::ensure_table_with_conn(conn, &scope, &table_name_owned, Some(&schema))
                })
                .await?;
                pool.mark_table_ready(table_name);
            }
        }
        Ok(())
    }

    fn spawn_browser_commit_and_hooks<F>(
        write_and_commit: F,
        tenant: String,
        commit_started: std::time::Instant,
    ) -> (
        tokio::sync::oneshot::Receiver<Result<()>>,
        tokio::task::JoinHandle<()>,
    )
    where
        F: std::future::Future<Output = Result<(u64, Vec<crate::ingest::CommitWrite>)>>
            + Send
            + 'static,
    {
        let (commit_tx, commit_rx) = tokio::sync::oneshot::channel::<Result<()>>();
        let hook_handle = tokio::spawn(async move {
            match write_and_commit.await {
                Ok((accepted_rows, pending_writes)) => {
                    // Signal DuckLake commit completion BEFORE awaiting async post-commit hooks so
                    // `write_timeout_seconds` covers strictly DuckLake persistence (R13 P1-01).
                    let _ = commit_tx.send(Ok(()));
                    if accepted_rows > 0 {
                        crate::ingest::maybe_after_traces_commit(
                            true,
                            &tenant,
                            accepted_rows,
                            true,
                            commit_started.elapsed(),
                            pending_writes,
                        )
                        .await;
                    }
                }
                Err(err) => {
                    let _ = commit_tx.send(Err(err));
                }
            }
        });
        (commit_rx, hook_handle)
    }

    pub(super) async fn write_browser_span_batches(
        &self,
        daily_batches: Vec<(crate::sql::QueryWindow, RecordBatch)>,
        deduped_spans: Vec<crate::models::Span>,
        post_commit: crate::ingest::PostCommitHooks,
        tenant: String,
        commit_started: std::time::Instant,
    ) -> Result<Option<tokio::task::JoinHandle<()>>> {
        let Some((_, first)) = daily_batches.first() else {
            return Ok(None);
        };
        let scope = self.physical_scope();
        self.ensure_write_table(scope, "traces", first.schema())
            .await?;
        let staged = tokio::task::spawn_blocking(move || {
            daily_batches
                .into_iter()
                .map(|(window, batch)| {
                    Self::write_temp_parquet("traces", &[batch]).map(|file| (window, file))
                })
                .collect::<Result<Vec<_>>>()
        })
        .await??;

        let scope = scope.clone();
        let schema = scope.pg_namespace().to_string();
        let pool = Arc::clone(&self.pool);
        let is_sqlite = scope.is_sqlite_catalog();
        let write_pool = Arc::clone(&pool);
        let write = async move {
            write_pool
                .with_writer(move |conn| {
                    let _catalog_lock = super::attach::lock_sqlite_browser_span_writes(&scope)?;
                    super::layout::apply_otlp_writer_session(conn, "traces")?;
                    let table = ducklake_qualified_table_name(&scope, "traces");
                    let select = parquet_select_for_table("traces");
                    let transaction = conn.unchecked_transaction()?;
                    let mut existing_keys = HashSet::new();
                    for (window, file) in &staged {
                        let path = escape_sql_literal(&file.0.to_string_lossy());
                        let existing_sql =
                            crate::sql::writer::select_existing_browser_span_keys_sql(
                                &table, &path, window,
                            );
                        {
                            let mut stmt = crate::sql::prepare_for_parquet_ingest(
                                &transaction,
                                &existing_sql,
                            )?;
                            let mut rows = stmt.query([])?;
                            while let Some(row) = rows.next()? {
                                existing_keys.insert((
                                    row.get::<_, Option<String>>(0)?,
                                    row.get::<_, i64>(1)?,
                                    row.get::<_, String>(2)?,
                                    row.get::<_, String>(3)?,
                                ));
                            }
                        }
                        let sql = crate::sql::writer::insert_new_browser_spans_sql(
                            &table,
                            &select,
                            &path,
                            window,
                            insert_order_by("traces"),
                        );
                        crate::sql::execute_batch_for_parquet_ingest(&transaction, &sql)?;
                    }
                    // R12 P1-02 (§4.1.A Steps 7–8): Compute accepted browser spans inside the
                    // exclusive write lock & open transaction and prepare immutable derived writes
                    // STRICTLY BEFORE DuckLake COMMIT. If COMMIT fails, `pending_writes` is dropped.
                    let accepted: Vec<crate::models::Span> = deduped_spans
                        .into_iter()
                        .filter(|span| {
                            !existing_keys.contains(&super::otlp::browser_span_key(span))
                        })
                        .collect();
                    let accepted_rows = accepted.len() as u64;
                    let pending_writes = if accepted.is_empty() {
                        Vec::new()
                    } else {
                        post_commit.prepare(&[accepted])
                    };
                    transaction.commit()?;
                    Ok((accepted_rows, pending_writes))
                })
                .await
        };

        // R12 P1-03 + R13 P1-01/P2-01: Single shared completion spawner across SQLite & PG.
        // `commit_rx` resolves strictly on DuckLake commit so `write_timeout_seconds` never wraps
        // async post-commit hooks, while `hook_handle` remains owned by Tokio if the caller times out.
        let (commit_rx, hook_handle) = if is_sqlite {
            Self::spawn_browser_commit_and_hooks(write, tenant, commit_started)
        } else {
            let registrar = pool.direct_registrar().await?.clone();
            Self::spawn_browser_commit_and_hooks(
                async move { registrar.with_browser_span_write_lock(&schema, write).await },
                tenant,
                commit_started,
            )
        };
        commit_rx
            .await
            .map_err(|_| anyhow!("browser span commit task exited unexpectedly"))??;
        Ok(Some(hook_handle))
    }

    pub(super) async fn write_record_batches_internal_with_ducklake(
        &self,
        scope: &PhysicalScope,
        table_name: &str,
        record_batches: Vec<RecordBatch>,
        dedupe_timestamp_window: Option<crate::sql::QueryWindow>,
    ) -> Result<()> {
        if record_batches.is_empty() {
            return Ok(());
        }

        self.ensure_write_table(scope, table_name, record_batches[0].schema())
            .await?;
        let pool = Arc::clone(&self.pool);
        let qualified_table = ducklake_qualified_table_name(scope, table_name);

        let deduplicate_scores =
            table_name == ScoreTable::table_name() || table_name == ScoreConfigTable::table_name();
        let rows: usize = record_batches.iter().map(|b| b.num_rows()).sum();
        let is_sqlite = scope.is_sqlite_catalog();
        let inlining_limit = pool
            .config()
            .ducklake
            .data_inlining_row_limit
            .unwrap_or(500);
        if !deduplicate_scores
            && is_otlp_table(table_name)
            && (!is_sqlite || inlining_limit == 0 || rows as u64 > inlining_limit)
        {
            let t_total = std::time::Instant::now();
            let table_name_for_encode = table_name.to_string();
            let t_encode = std::time::Instant::now();
            let encoded_partitions = tokio::task::spawn_blocking(move || {
                record_batches
                    .iter()
                    .map(|batch| {
                        super::direct_parquet::encode_otlp_variant_parquet(
                            &table_name_for_encode,
                            batch,
                            1,
                        )
                    })
                    .collect::<Result<Vec<_>>>()
            })
            .await
            .map_err(|e| anyhow!("direct Parquet encode task join failed: {e}"))??;
            let encode_ms = t_encode.elapsed().as_millis();
            let parquet_bytes: usize = encoded_partitions.iter().map(|p| p.bytes.len()).sum();
            let t_upload = std::time::Instant::now();
            let warehouse = pool.warehouse_store().await?;
            let uploaded_files =
                futures::future::try_join_all(encoded_partitions.into_iter().map(|encoded| {
                    super::direct_parquet::upload_parquet_to_warehouse(
                        warehouse, scope, table_name, encoded,
                    )
                }))
                .await?;
            let upload_ms = t_upload.elapsed().as_millis();
            let t_register = std::time::Instant::now();
            use super::direct_register::DirectRegisterOutcome;
            let outcome = if is_sqlite {
                None
            } else {
                Some(
                    pool.direct_registrar()
                        .await?
                        .register_files(scope, table_name, &uploaded_files)
                        .await?,
                )
            };
            let (register_mode, res) =
                if matches!(outcome, Some(DirectRegisterOutcome::Committed { .. })) {
                    ("direct_pg", Ok(()))
                } else {
                    if let Some(DirectRegisterOutcome::Fallback(reason)) = outcome {
                        tracing::info!(
                            table = table_name,
                            reason,
                            "direct_catalog_register_fallback_to_duckdb"
                        );
                    }
                    let sqls = uploaded_files
                        .iter()
                        .map(|uploaded| {
                            crate::sql::writer::add_data_files_sql(
                                scope.attach_alias(),
                                scope.pg_namespace(),
                                table_name,
                                &escape_sql_literal(&uploaded.file_uri),
                            )
                        })
                        .collect::<Vec<_>>();
                    let res = pool
                        .with_writer(move |conn| {
                            let transaction = conn.unchecked_transaction()?;
                            for sql in &sqls {
                                crate::sql::execute_batch_for_parquet_ingest(&transaction, sql)?;
                            }
                            transaction.commit()?;
                            Ok(())
                        })
                        .await;
                    ("duckdb", res)
                };
            let register_ms = t_register.elapsed().as_millis();
            tracing::info!(
                table = table_name,
                rows,
                parquet_bytes,
                encode_ms,
                upload_ms,
                register_ms,
                register_mode,
                total_ms = t_total.elapsed().as_millis(),
                "direct_parquet_ingest"
            );
            return res;
        }

        let table_for_temp = table_name.to_string();
        let temp_guard = tokio::task::spawn_blocking(move || {
            Self::write_temp_parquet(&table_for_temp, &record_batches)
        })
        .await
        .map_err(|e| anyhow!("temp Parquet stage task join failed: {e}"))??;
        let escaped_path = escape_sql_literal(temp_guard.0.to_string_lossy().as_ref());
        let order_clause = self.insert_order_clause(table_name);
        let select_prefix = parquet_select_for_table(table_name);
        let dedupe_id_column: Option<&'static str> = if !deduplicate_scores {
            None
        } else if table_name == ScoreConfigTable::table_name() {
            Some("config_id")
        } else {
            Some("score_id")
        };

        let shared_scope = self.workspace_scope_mode() == WorkspaceScopeMode::Shared;
        let table_name_owned = table_name.to_string();
        let qualified_table_owned = qualified_table.clone();
        let select_prefix_owned = select_prefix.clone();
        let order_clause_owned = order_clause.to_string();

        // Serialize deduped `scores` / `score_configs` inserts across the pool so
        // concurrent writers cannot run `WHERE NOT EXISTS` against the same snapshot
        // and append duplicate rows for the same `score_id` / `config_id`.
        let dedupe_guard = if deduplicate_scores {
            Some(pool.table_lock(table_name).lock_owned().await)
        } else {
            None
        };

        pool.with_writer(move |conn| {
            // Keep the staged Parquet file and dedupe lock alive until the blocking
            // DuckDB transaction finishes, including when the caller drops the future.
            let _temp_guard = temp_guard;
            let _dedupe_guard = dedupe_guard;
            super::layout::apply_otlp_writer_session(conn, &table_name_owned)?;
            crate::sql::execute_batch_checked(conn, "BEGIN TRANSACTION;")?;
            let insert_result = (|| {
                let insert = if let Some(id_column) = dedupe_id_column {
                    if shared_scope {
                        crate::sql::writer::insert_deduped_parquet_sql_for_workspace(
                            &qualified_table_owned,
                            &select_prefix_owned,
                            &escaped_path,
                            id_column,
                            &order_clause_owned,
                            dedupe_timestamp_window.as_ref(),
                        )
                    } else {
                        crate::sql::writer::insert_deduped_parquet_sql(
                            &qualified_table_owned,
                            &select_prefix_owned,
                            &escaped_path,
                            id_column,
                            &order_clause_owned,
                            dedupe_timestamp_window.as_ref(),
                        )
                    }
                } else {
                    crate::sql::writer::insert_batch_sql(
                        &qualified_table_owned,
                        &select_prefix_owned,
                        Some(&escaped_path),
                        &order_clause_owned,
                    )
                };
                crate::sql::execute_batch_for_parquet_ingest(conn, &insert)?;
                Ok::<(), anyhow::Error>(())
            })();
            match insert_result {
                Ok(()) => {
                    crate::sql::execute_batch_checked(conn, "COMMIT;")?;
                    Ok(())
                }
                Err(err) => {
                    let msg = err.to_string();
                    if let Err(rb_err) = crate::sql::execute_batch_checked(conn, "ROLLBACK;") {
                        return Err(err.context(super::RollbackInvalidatedSlot(format!(
                            "DuckLake write failed for {qualified_table}: {msg} (rollback failed: {rb_err})"
                        ))));
                    }
                    Err(err.context(format!(
                        "DuckLake write failed for {qualified_table}: {msg}"
                    )))
                }
            }
        })
        .await
    }

    pub(super) fn write_temp_parquet(
        table_name: &str,
        batches: &[RecordBatch],
    ) -> Result<TempParquetGuard> {
        let base_dir = std::env::temp_dir().join("splake-ducklake");
        std::fs::create_dir_all(&base_dir)?;
        // The staging dir is shared by every engine in the process (and other
        // processes on the host). Nanosecond timestamps alone collided under
        // concurrent writers, truncating a peer's open parquet mid-write and
        // failing its CREATE TABLE with "TProtocolException: Invalid data";
        // PID + monotonic sequence make the name collision-free.
        static TEMP_PARQUET_SEQ: AtomicUsize = AtomicUsize::new(0);
        let seq = TEMP_PARQUET_SEQ.fetch_add(1, Ordering::Relaxed);
        let temp_path = base_dir.join(format!(
            "{}-{}-{}-{}.parquet",
            table_name,
            std::process::id(),
            chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0),
            seq
        ));
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let file = options.open(&temp_path)?;
        let staged = TempParquetGuard(temp_path);
        let mut writer = ArrowWriter::try_new(
            file,
            batches[0].schema(),
            Some(WriterProperties::builder().build()),
        )?;
        for batch in batches {
            writer.write(batch)?;
        }
        writer.close()?;
        Ok(staged)
    }

    pub(super) fn ensure_schema_for(conn: &Connection, scope: &PhysicalScope) -> Result<()> {
        if scope.is_sqlite_catalog() {
            return Ok(());
        }
        super::attach::with_scope_ddl_lock(scope, |_catalog_tx| {
            conn.execute_batch(&format!(
                "CREATE SCHEMA IF NOT EXISTS {}.{};",
                scope.attach_alias(),
                scope.pg_namespace()
            ))?;
            Ok(())
        })
    }

    pub(super) fn insert_order_clause(&self, table_name: &str) -> &'static str {
        insert_order_by(table_name)
    }

    fn drop_lake_tables(conn: &Connection, scope: &PhysicalScope) -> Result<()> {
        for table in [TRACES.name, LOGS.name, SCORES.name, SCORE_CONFIGS.name] {
            let qualified = ducklake_qualified_table_name(scope, table);
            conn.execute_batch(&format!("DROP TABLE IF EXISTS {qualified};"))?;
        }
        info!("DuckLake tables reset because SPLAKE_RESET_DUCKLAKE=1");
        Ok(())
    }
}

fn normalize_duck_type(value: &str) -> String {
    value
        .chars()
        .filter(|character| !character.is_whitespace())
        .flat_map(char::to_uppercase)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::Log;
    use crate::storage::schema::arrow;
    use crate::storage::schema::OtlpLogsTable;
    use std::collections::HashMap;

    #[cfg(unix)]
    #[test]
    fn staged_http_payloads_are_private_and_cleaned_up() {
        use ::arrow::array::{ArrayRef, StringArray};
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        use std::os::unix::fs::PermissionsExt;

        let table = format!("staged-payload-{}", uuid::Uuid::new_v4());
        let batch = RecordBatch::try_from_iter([
            (
                "http_request_body",
                Arc::new(StringArray::from(vec![r#"{"origin":"SFO"}"#])) as ArrayRef,
            ),
            (
                "http_response_body",
                Arc::new(StringArray::from(vec![r#"{"flights":["SP1"]}"#])) as ArrayRef,
            ),
        ])
        .unwrap();
        let staged =
            DuckLakeWriter::write_temp_parquet(&table, std::slice::from_ref(&batch)).unwrap();
        let path = staged.0.clone();
        let file = std::fs::File::open(&path).unwrap();
        assert_eq!(file.metadata().unwrap().permissions().mode() & 0o777, 0o600);
        let read_back = ParquetRecordBatchReaderBuilder::try_new(file)
            .unwrap()
            .build()
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        assert_eq!(read_back, batch);
        drop(staged);
        assert!(!path.exists());

        // Null bodies cannot be encoded under the first batch's non-null schema.
        let invalid = RecordBatch::try_from_iter([
            (
                "http_request_body",
                Arc::new(StringArray::from(vec![None::<&str>])) as ArrayRef,
            ),
            (
                "http_response_body",
                Arc::new(StringArray::from(vec![None::<&str>])) as ArrayRef,
            ),
        ])
        .unwrap();
        assert!(DuckLakeWriter::write_temp_parquet(&table, &[batch, invalid]).is_err());
        let staging = path.parent().unwrap();
        assert!(!std::fs::read_dir(staging).unwrap().any(|entry| entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with(&table)));
    }

    #[test]
    fn arrow_field_to_duck_add_type_maps_bags_and_dates() {
        use ::arrow::datatypes::{DataType, Field, Fields, TimeUnit};
        use std::sync::Arc;

        let utf8 = Field::new("user_id", DataType::Utf8, true);
        assert_eq!(
            DuckLakeWriter::arrow_field_to_duck_add_type(&utf8).unwrap(),
            "VARCHAR"
        );
        let date = Field::new("calendar_day", DataType::Date32, false);
        assert_eq!(
            DuckLakeWriter::arrow_field_to_duck_add_type(&date).unwrap(),
            "DATE"
        );
        let entries = Field::new(
            "entries",
            DataType::Struct(Fields::from(vec![
                Field::new("key", DataType::Utf8, false),
                Field::new("value", DataType::Utf8, false),
            ])),
            false,
        );
        let map = Field::new("attributes", DataType::Map(Arc::new(entries), false), true);
        assert_eq!(
            DuckLakeWriter::arrow_field_to_duck_add_type(&map).unwrap(),
            "MAP(VARCHAR, VARCHAR)"
        );
        let list = Field::new(
            "events",
            DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
            true,
        );
        assert!(DuckLakeWriter::arrow_field_to_duck_add_type(&list)
            .unwrap_err()
            .to_string()
            .contains("LIST"));
        // ensure_table skips LIST fields rather than erroring (fidelity helpers).
        let _ = TimeUnit::Nanosecond;
    }

    #[test]
    fn base_trace_schema_has_no_process_global_promoted_columns() {
        let schema = crate::storage::schema::tables::TraceTable::schema();
        assert!(
            schema.field_with_name("division_name").is_err(),
            "promoted telemetry columns come from runtime-scoped promotion apply, not process config"
        );
    }

    #[test]
    fn duckdb_read_parquet_preserves_log_nanoseconds() {
        let timestamp_ns = 1_700_000_000_000_000_001;
        let log = Log {
            session_id: None,
            timestamp: chrono::DateTime::from_timestamp_nanos(timestamp_ns),
            observed_timestamp: None,
            severity_number: 9,
            severity_text: "INFO".into(),
            body: "one".into(),
            attributes: HashMap::new(),
            resource_attributes: HashMap::new(),
            trace_id: None,
            span_id: None,
            workspace_id: None,
            agent_id: None,
            agent_name: None,
        };
        let batch = arrow::logs_to_record_batch(&[log], &OtlpLogsTable::schema()).unwrap();
        let path = std::env::temp_dir().join(format!(
            "softprobe-log-timestamp-regression-{}.parquet",
            timestamp_ns
        ));
        let file = std::fs::File::create(&path).unwrap();
        let mut parquet = ArrowWriter::try_new(
            file,
            batch.schema(),
            Some(WriterProperties::builder().build()),
        )
        .unwrap();
        parquet.write(&batch).unwrap();
        parquet.close().unwrap();

        let escaped_path = escape_sql_literal(path.to_string_lossy().as_ref());
        let conn = Connection::open_in_memory().unwrap();
        let observed: (String, i64) = conn
            .query_row(
                &format!(
                    "SELECT typeof(timestamp), epoch_ns(timestamp) FROM read_parquet('{escaped_path}')"
                ),
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        let _ = std::fs::remove_file(path);

        assert_eq!(observed, ("TIMESTAMP_NS".into(), timestamp_ns));
    }

    /// Codex R2 P0-03: `reset_lake()` clears any prior schema marker BEFORE dropping tables and
    /// publishes the fresh `softprobe_schema_version = 'telemetry.v1'` marker ONLY AFTER all 4 base
    /// tables, reapplied promotions, and shared schema checks succeed inside the single real PG lock
    /// transaction. When final marker COMMIT fails, 0 markers remain and subsequent preflight fails closed!
    #[test]
    fn codex_r2_p0_03_reset_lake_defers_marker_and_clears_old_marker_on_failure() {
        let temp = tempfile::TempDir::new().expect("tempdir");
        let suffix = uuid::Uuid::new_v4().simple().to_string();
        let schema = format!("v1_reset_p003_{}", &suffix[..8]);
        let mut config = crate::config::Config::default();
        config.query.cache_dir = None;
        config.ducklake.metadata_schema = schema.clone();
        config.ducklake.data_path = temp.path().join("data").to_string_lossy().into_owned();
        config.ducklake.data_inlining_row_limit = Some(0);
        let scope = PhysicalScope::from_ducklake(&config.ducklake);
        let access = DuckLakeAccess::Physical(scope.clone());

        let factory = super::super::attach::DuckLakeSessionFactory::new(&config);
        let conn = factory
            .open(&access, super::super::attach::DuckLakeSessionKind::Writer)
            .expect("open writer conn");
        factory.attach(&conn, &access).expect("attach");
        DuckLakeWriter::ensure_schema_for(&conn, &scope).expect("ensure schema");

        // 1) Initial clean reset creates all 4 tables + publishes `softprobe_schema_version = 'telemetry.v1'`.
        let empty_reset = DevReset {
            telemetry: Vec::new(),
            business: Vec::new(),
        };
        DuckLakeWriter::reset_lake(&conn, &scope, &empty_reset).expect("initial reset_lake");
        DuckLakeWriter::verify_existing_traces_preflight(&conn, &scope)
            .expect("preflight after clean reset_lake");

        // 2) Install a deferred PG commit trigger on `softprobe_catalog_metadata` so `reset_lake()`
        // clears the old marker, drops/recreates tables, and fails on final marker COMMIT!
        let pg_dsn = scope.catalog_dsn().to_string();
        let schema_for_pg = schema.clone();
        let run_pg = |sql: String| {
            let dsn = pg_dsn.clone();
            std::thread::spawn(move || {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                rt.block_on(async move {
                    let (client, connection) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
                        .await
                        .expect("pg connect");
                    let driver = tokio::spawn(async move {
                        let _ = connection.await;
                    });
                    client.batch_execute(&sql).await.expect("pg batch_execute");
                    driver.abort();
                });
            })
            .join()
            .expect("pg thread");
        };
        run_pg(format!(
            r#"CREATE OR REPLACE FUNCTION "{schema_for_pg}".fail_reset_marker() RETURNS trigger AS $$
BEGIN
    RAISE EXCEPTION 'injected_reset_marker_commit_failure';
END;
$$ LANGUAGE plpgsql;
CREATE CONSTRAINT TRIGGER trg_fail_reset_marker
    AFTER INSERT OR UPDATE ON "{schema_for_pg}".softprobe_catalog_metadata
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION "{schema_for_pg}".fail_reset_marker();"#
        ));

        let err = DuckLakeWriter::reset_lake(&conn, &scope, &empty_reset)
            .expect_err("reset_lake must propagate marker COMMIT failure");
        let msg = format!("{err:#}");
        assert!(
            msg.contains("DuckLake Postgres catalog transaction COMMIT failed")
                && msg.contains("injected_reset_marker_commit_failure"),
            "unexpected reset_lake error: {msg}"
        );

        // Old marker was cleared and new marker rolled back -> subsequent preflight MUST fail closed!
        run_pg(format!(
            r#"DROP TRIGGER trg_fail_reset_marker ON "{schema_for_pg}".softprobe_catalog_metadata;"#
        ));
        let preflight_err = DuckLakeWriter::verify_existing_traces_preflight(&conn, &scope)
            .expect_err("preflight must fail closed after failed reset_lake");
        assert!(
            format!("{preflight_err:#}").contains("softprobe_schema_version"),
            "unexpected preflight error: {preflight_err:#}"
        );
    }
}
