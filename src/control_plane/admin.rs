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

    #[cfg(test)]
    pub(crate) fn writer_for_test(&self) -> &Arc<DuckLakeWriter> {
        &self.writer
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

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    #[tokio::test]
    async fn production_promotion_path_recovers_from_injected_stale_inlined_and_fails_closed_once()
    {
        let temp = tempfile::TempDir::new().expect("tempdir");
        let mut config = crate::config::Config::local_sqlite(
            temp.path().join("catalog.sqlite"),
            temp.path().join("data"),
        );
        config.ducklake.writer_pool_size = 1;
        config.ducklake.data_inlining_row_limit = Some(0);
        config.query.cache_dir = None;
        config.ingest.flush_interval_seconds = 0;

        let metadata_schema = config.ducklake.effective_metadata_schema().to_string();
        let data_path = config.ducklake.data_path.clone();
        let ducklake_cfg = config.ducklake.clone();
        let manager = crate::workspace::WorkspaceManager::connect(Arc::new(config), None)
            .await
            .expect("connect sqlite WorkspaceManager");
        manager
            .provision_scope(crate::workspace::ScopeProvisioningRequest {
                scope_id: crate::workspace_scope::DEFAULT_WORKSPACE_ID.to_string(),
                metadata_schema,
                data_path,
            })
            .await
            .expect("provision default scope");
        let ws = manager
            .workspace_for(crate::workspace_scope::DEFAULT_WORKSPACE_ID)
            .await
            .expect("open default workspace");

        // Ingest one real valid Observation span so `traces` exists physically and is stamped
        // with `softprobe_schema_version = 'telemetry.v1'`.
        let span_ts = chrono::Utc::now();
        let span = crate::models::Span {
            session_id: "sess-prod-promo-r16".to_string(),
            trace_id: "0102030405060708090a0b0c0d0e0f10".to_string(),
            span_id: "0102030405060708".to_string(),
            parent_span_id: None,
            app_id: "r16-app".to_string(),
            organization_id: None,
            workspace_id: Some(crate::workspace_scope::DEFAULT_WORKSPACE_ID.to_string()),
            agent_id: None,
            agent_name: None,
            message_type: "GET /r16".to_string(),
            span_kind: Some("SPAN_KIND_SERVER".to_string()),
            timestamp: span_ts,
            end_timestamp: Some(span_ts + chrono::Duration::milliseconds(5)),
            attributes: HashMap::new(),
            resource_attributes: HashMap::new(),
            events: Vec::new(),
            status_code: Some("OK".to_string()),
            status_message: None,
            http_request_method: None,
            http_request_path: None,
            http_request_headers: None,
            http_request_body: None,
            http_response_status_code: None,
            http_response_headers: None,
            http_response_body: None,
            ingest_provenance: crate::payload_policy::IngestProvenance::Observation,
        };
        ws.ingest()
            .add_spans(vec![span], 0)
            .await
            .expect("enqueue initial span");
        ws.ingest()
            .force_flush_spans()
            .await
            .expect("flush initial span");

        let writer = ws.admin().writer_for_test();
        assert_eq!(
            writer.writer_slot_generation_for_test(0),
            Some(1),
            "initial writer slot generation must be 1"
        );

        let parse_manifest = |yaml: &str| match crate::promotion::parse_promotion_manifest(yaml)
            .expect("valid promotion yaml")
        {
            crate::promotion::PromotionManifest::TelemetryColumns(spec) => spec,
            other => panic!("expected TelemetryColumns manifest, got {other:?}"),
        };

        // 1) Arm ONE injected typed DuckDB stale-inlined error inside the REAL production
        //    `verify_traces_clean_catalog_preflight_locked` path, then run the full production
        //    `AdminEngine::apply_and_record_telemetry_promotion` flow.
        let yaml_1 = r#"
specVersion: softprobe.promotion.v1
target:
  kind: telemetry_columns
  tables: [traces]
columns:
  - name: ws_custom_tier
    type: string
    nullable: true
    source:
      from: attribute
      key: custom.tier
"#;
        let spec_1 = parse_manifest(yaml_1);
        let hook = writer.arm_preflight_stale_inlined_hook_for_test(1);
        ws.admin()
            .apply_and_record_telemetry_promotion(yaml_1, &spec_1, &["traces".to_string()])
            .await
            .expect("production promotion must recover from transient stale inlined error");

        assert_eq!(
            hook.attempts(),
            2,
            "preflight must run attempt 1 (injected stale error) and attempt 2 (clean recovery)"
        );
        assert_eq!(
            writer.writer_slot_generation_for_test(0),
            Some(2),
            "writer slot must be invalidated and rebuilt to generation 2"
        );

        // 2) Verify BOTH physical DuckLake column AND persisted active manifest consistency.
        let cols_after_1 = writer
            .describe_traces_columns_for_test()
            .await
            .expect("describe traces after promotion 1");
        assert!(
            cols_after_1.contains_key("ws_custom_tier"),
            "physical traces table must contain recovered promoted column ws_custom_tier"
        );
        let active_after_1 = ws
            .admin()
            .load_active_telemetry_promotions()
            .await
            .expect("load active telemetry promotions after promotion 1");
        assert!(
            active_after_1
                .iter()
                .flat_map(|m| m.columns.iter())
                .any(|c| c.name == "ws_custom_tier"),
            "persisted active manifest must contain recovered promoted column ws_custom_tier"
        );

        // 3) Follow-up production promotion reuses the recovered generation-2 connection cleanly.
        let yaml_2 = r#"
specVersion: softprobe.promotion.v1
target:
  kind: telemetry_columns
  tables: [traces]
columns:
  - name: ws_custom_tier
    type: string
    nullable: true
    source:
      from: attribute
      key: custom.tier
  - name: ws_custom_region
    type: string
    nullable: true
    source:
      from: attribute
      key: custom.region
"#;
        let spec_2 = parse_manifest(yaml_2);
        hook.reset(0);
        ws.admin()
            .apply_and_record_telemetry_promotion(yaml_2, &spec_2, &["traces".to_string()])
            .await
            .expect("follow-up promotion must reuse recovered connection");
        assert_eq!(
            hook.attempts(),
            1,
            "follow-up promotion must succeed in a single attempt"
        );
        assert_eq!(
            writer.writer_slot_generation_for_test(0),
            Some(2),
            "follow-up promotion must reuse generation-2 slot without rebuilding"
        );
        let cols_after_2 = writer
            .describe_traces_columns_for_test()
            .await
            .expect("describe traces after promotion 2");
        assert!(cols_after_2.contains_key("ws_custom_tier"));
        assert!(cols_after_2.contains_key("ws_custom_region"));
        let active_after_2 = ws
            .admin()
            .load_active_telemetry_promotions()
            .await
            .expect("load active telemetry promotions after promotion 2");
        assert!(
            active_after_2
                .iter()
                .flat_map(|m| m.columns.iter())
                .any(|c| c.name == "ws_custom_tier")
                && active_after_2
                    .iter()
                    .flat_map(|m| m.columns.iter())
                    .any(|c| c.name == "ws_custom_region"),
            "persisted active manifest must contain both ws_custom_tier and ws_custom_region"
        );

        // 4) Corrupt `ingest_provenance` on the persisted row via the shared regression fixture
        //    (using `open_attached_from_config` per `docs/architecture/ducklake-access.md`) and
        //    verify genuine §1.4 Fail-Closed rejection executes strictly ONCE (0 retries, no slot
        //    rebuild, no physical or manifest mutation, and previously active manifest preserved).
        {
            let from_sql = (span_ts - chrono::Duration::minutes(5))
                .format("%Y-%m-%d %H:%M:%S")
                .to_string();
            let to_sql = (span_ts + chrono::Duration::minutes(5))
                .format("%Y-%m-%d %H:%M:%S")
                .to_string();
            let corrupt_sql =
                include_str!("../../tests/fixtures/sqlite_preflight_corrupt_provenance.sql")
                    .replace("{{from_ts}}", &from_sql)
                    .replace("{{to_ts}}", &to_sql)
                    .replace("{{span_id}}", "0102030405060708");
            let attached =
                crate::storage::ducklake::open_attached_from_config(&ducklake_cfg, Some(0));
            attached
                .execute_batch(&corrupt_sql)
                .expect("corrupt ingest_provenance row for fail-closed check");
        }

        let yaml_3 = r#"
specVersion: softprobe.promotion.v1
target:
  kind: telemetry_columns
  tables: [traces]
columns:
  - name: ws_custom_tier
    type: string
    nullable: true
    source:
      from: attribute
      key: custom.tier
  - name: ws_custom_region
    type: string
    nullable: true
    source:
      from: attribute
      key: custom.region
  - name: ws_blocked_col
    type: string
    nullable: true
    source:
      from: attribute
      key: custom.blocked
"#;
        let spec_3 = parse_manifest(yaml_3);
        hook.reset(0);
        let err = ws
            .admin()
            .apply_and_record_telemetry_promotion(yaml_3, &spec_3, &["traces".to_string()])
            .await
            .expect_err("corrupted ingest_provenance row must fail closed on production promotion");
        let err_msg = format!("{err:#}");
        assert!(
            err_msg.contains("clean-catalog startup preflight failed")
                && err_msg.contains("NULL or invalid ingest_provenance"),
            "unexpected fail-closed error: {err_msg}"
        );
        assert_eq!(
            hook.attempts(),
            1,
            "deterministic §1.4 Fail-Closed error must execute strictly once (0 retries)"
        );
        assert_eq!(
            writer.writer_slot_generation_for_test(0),
            Some(2),
            "deterministic §1.4 Fail-Closed error must not rebuild the writer slot"
        );
        let cols_after_3 = writer
            .describe_traces_columns_for_test()
            .await
            .expect("describe traces after fail-closed promotion");
        assert!(
            !cols_after_3.contains_key("ws_blocked_col"),
            "rejected promotion column must not be added physically"
        );
        let active_after_3 = ws
            .admin()
            .load_active_telemetry_promotions()
            .await
            .expect("load active telemetry promotions after fail-closed promotion");
        assert_eq!(
            active_after_3, active_after_2,
            "rejected promotion must preserve the previously active manifest unchanged"
        );
        assert!(
            active_after_3
                .iter()
                .flat_map(|m| m.columns.iter())
                .any(|c| c.name == "ws_custom_tier")
                && active_after_3
                    .iter()
                    .flat_map(|m| m.columns.iter())
                    .any(|c| c.name == "ws_custom_region")
                && !active_after_3
                    .iter()
                    .flat_map(|m| m.columns.iter())
                    .any(|c| c.name == "ws_blocked_col"),
            "previously active columns must stay active and rejected column must stay absent"
        );
    }
}
