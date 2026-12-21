//! Promotion DDL apply methods on DuckLakeWriter.
//!
//! Specs persist in the physical scope's Postgres DuckLake metadata schema.
//! Guarded apply (advisory lock + activation) lives on AdminEngine / the resolver;
//! this module only runs additive DuckLake DDL against the bound writer scope.

use super::attach::ducklake_qualified_table_name;
use super::util::quote_duckdb_ident;
use super::DuckLakeWriter;
use crate::promotion::{
    business_table_create_ddls, promotion_data_type_sql, telemetry_column_add_ddls,
    BusinessTableManifest, PromotionValidationError, TelemetryColumnsManifest, TelemetryTable,
};
use anyhow::{anyhow, Result};

fn normalize_duck_type(ty: &str) -> String {
    match ty.trim().to_ascii_uppercase().as_str() {
        "TEXT" | "STRING" => "VARCHAR".to_string(),
        "INT" | "INT4" => "INTEGER".to_string(),
        "INT8" => "BIGINT".to_string(),
        "FLOAT8" => "DOUBLE".to_string(),
        "BOOL" => "BOOLEAN".to_string(),
        "TIMESTAMP_NANOSECONDS" => "TIMESTAMP_NS".to_string(),
        other => other.to_string(),
    }
}

impl DuckLakeWriter {
    /// Apply additive telemetry promotion DDL inside the bound DuckLake scope.
    ///
    /// `promotion apply` owns schema changes for promoted telemetry columns. Before running any
    /// `ALTER TABLE`, it inspects `DESCRIBE` on the physical table to verify existing columns have
    /// compatible types and nullability, failing with `PromotionValidationError` (HTTP 409/422)
    /// on any conflict without modifying the catalog or active manifest (§4.1.A Step 5).
    pub async fn apply_telemetry_column_promotion(
        &self,
        spec: &TelemetryColumnsManifest,
    ) -> Result<Vec<String>> {
        for table in &spec.target.tables {
            self.ensure_telemetry_table_for(table).await?;
        }
        let scope = self.physical_scope().clone();
        let prefix = scope.catalog_prefix();
        let ddls = telemetry_column_add_ddls(&prefix, spec).map_err(anyhow::Error::new)?;
        let spec_cloned = spec.clone();
        self.pool
            .with_writer_retrying_stale_inlined(move |conn| {
                super::attach::with_scope_ddl_lock(&scope, |_pg_tx| {
                    for table in &spec_cloned.target.tables {
                        let table_name = match table {
                            TelemetryTable::Traces => "traces",
                            TelemetryTable::Logs => "logs",
                        };
                        let qualified = ducklake_qualified_table_name(&scope, table_name);
                        let found = crate::storage::schema::describe_table_column_details(
                            conn, &qualified,
                        )?;
                        for (idx, col) in spec_cloned.columns.iter().enumerate() {
                            if let Some(existing) = found.get(&col.name.to_ascii_lowercase()) {
                                let expected_ty = promotion_data_type_sql(&col.data_type);
                                if normalize_duck_type(&existing.data_type)
                                    != normalize_duck_type(expected_ty)
                                {
                                    return Err(anyhow::Error::new(PromotionValidationError::new(
                                        "column_type_conflict",
                                        format!("columns[{idx}].type"),
                                        format!(
                                            "physical column '{}' on {} has type {}, incompatible with requested type {}",
                                            col.name, table_name, existing.data_type, expected_ty
                                        ),
                                    )));
                                }
                                if col.nullable && !existing.nullable {
                                    return Err(anyhow::Error::new(PromotionValidationError::new(
                                        "column_nullability_conflict",
                                        format!("columns[{idx}].nullable"),
                                        format!(
                                            "physical column '{}' on {} is NOT NULL, incompatible with nullable promotion",
                                            col.name, table_name
                                        ),
                                    )));
                                }
                            }
                        }
                    }
                    for ddl in &ddls {
                        conn.execute_batch(ddl)?;
                    }
                    Ok(())
                })?;
                Ok(ddls.clone())
            })
            .await
    }

    /// Apply generated business table DDL inside the bound DuckLake scope.
    ///
    /// Business promotion manifests own the physical table and current view. The runtime executes
    /// generated DDL in order so agents do not need to write tenant-specific `CREATE TABLE` SQL.
    pub async fn apply_business_table_promotion(
        &self,
        spec: &BusinessTableManifest,
    ) -> Result<Vec<String>> {
        let scope = self.physical_scope().clone();
        let prefix = format!(
            "{}.{}",
            quote_duckdb_ident(scope.attach_alias()),
            quote_duckdb_ident(scope.pg_namespace())
        );
        let ddls = business_table_create_ddls(&prefix, spec)
            .map_err(|err| anyhow!("business table promotion validation failed: {err}"))?;
        self.pool
            .with_writer_retrying_stale_inlined(move |conn| {
                super::attach::with_scope_ddl_lock(&scope, |_pg_tx| {
                    for ddl in &ddls {
                        conn.execute_batch(ddl).map_err(|err| {
                            let msg = err.to_string();
                            anyhow::Error::new(err).context(format!(
                                "business table promotion failed with prefix {prefix}: {msg}"
                            ))
                        })?;
                    }
                    Ok(())
                })?;
                Ok(ddls.clone())
            })
            .await
    }
}
