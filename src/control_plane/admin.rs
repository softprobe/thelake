//! Administrative schema/promotion surface for one bound workspace.
//!
//! Promotion changes are deliberately separate from the ingest data path:
//! callers cannot reach schema DDL through the ordinary signal-write facade.
//! In shared mode the bound physical scope makes these changes global to every
//! workspace using that scope.

use crate::promotion::{BusinessApplyError, BusinessTableManifest, TelemetryColumnsManifest};
use crate::storage::ducklake::DuckLakeWriter;
use crate::workspace::DuckLakeScopeResolver;
use anyhow::Result;
use std::sync::Arc;

#[derive(Clone)]
pub struct AdminEngine {
    writer: Arc<DuckLakeWriter>,
    resolver: DuckLakeScopeResolver,
}

impl AdminEngine {
    pub(crate) fn new(writer: Arc<DuckLakeWriter>, resolver: DuckLakeScopeResolver) -> Self {
        Self { writer, resolver }
    }

    pub async fn load_active_telemetry_promotions(&self) -> Result<Vec<TelemetryColumnsManifest>> {
        self.resolver
            .load_active_telemetry_columns_manifests_for_scope(self.writer.metadata_schema())
            .await
    }

    pub async fn apply_and_record_telemetry_promotion(
        &self,
        _manifest_yaml: &str,
        spec: &TelemetryColumnsManifest,
        target_tables: &[String],
    ) -> Result<String> {
        let writer = Arc::clone(&self.writer);
        self.resolver
            .apply_telemetry_promotion_guarded(
                self.writer.metadata_schema(),
                spec,
                target_tables,
                Box::new(move |merged_spec| {
                    let writer = Arc::clone(&writer);
                    Box::pin(async move {
                        writer
                            .apply_telemetry_column_promotion(&merged_spec)
                            .await
                            .map(|_| ())
                    })
                }),
            )
            .await
    }

    /// Strict delta promotion apply for recommendation approval: merges only the newly approved
    /// column(s) against the latest active manifest inside the metadata transaction lock (R2 P1-15).
    pub async fn apply_and_record_telemetry_promotion_delta(
        &self,
        delta: &TelemetryColumnsManifest,
        target_tables: &[String],
    ) -> Result<String> {
        let writer = Arc::clone(&self.writer);
        self.resolver
            .apply_telemetry_promotion_delta_guarded(
                self.writer.metadata_schema(),
                delta,
                target_tables,
                Box::new(move |merged_spec| {
                    let writer = Arc::clone(&writer);
                    Box::pin(async move {
                        writer
                            .apply_telemetry_column_promotion(&merged_spec)
                            .await
                            .map(|_| ())
                    })
                }),
            )
            .await
    }

    pub async fn apply_business_promotion_guarded(
        &self,
        manifest_yaml: &str,
        spec: &BusinessTableManifest,
    ) -> std::result::Result<String, BusinessApplyError> {
        let writer = Arc::clone(&self.writer);
        let owned_spec = spec.clone();
        self.resolver
            .apply_business_promotion_guarded(
                self.writer.metadata_schema(),
                manifest_yaml,
                spec,
                Box::new(move || {
                    Box::pin(async move {
                        writer
                            .apply_business_table_promotion(&owned_spec)
                            .await
                            .map(|_| ())
                    })
                }),
            )
            .await
    }
}
