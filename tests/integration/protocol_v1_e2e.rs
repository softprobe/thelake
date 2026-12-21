//! Real Postgres + real DuckLake + real HTTP Router E2E integration tests for
//! `softprobe.telemetry.v1` (v3.1) §5.2 & §6 (G2, G4, G6, G7, G9, G13, G15).

#[cfg(test)]
mod protocol_v1_e2e_tests {
    use axum::body::Body;
    use axum::http::{header, Request, StatusCode};
    use axum::Router;
    use chrono::{Duration as ChronoDuration, Utc};
    use deadpool_postgres::{Manager, ManagerConfig, RecyclingMethod};
    use http_body_util::BodyExt;
    use serde_json::{json, Value};
    use softprobe_runtime::api::ingest::{
        decode_and_normalize_otlp_traces, decode_otlp_traces_json,
    };
    use softprobe_runtime::api::{create_router, AppState};
    use softprobe_runtime::authn::WorkspaceAuth;
    use softprobe_runtime::config::Config;
    use softprobe_runtime::payload_policy::{
        IngestProvenance, PayloadPolicy, CATALOG_SCHEMA_MARKER_KEY, CATALOG_SCHEMA_MARKER_VALUE,
    };
    use softprobe_runtime::promotion::ensure_promotion_metadata_tables;
    use softprobe_runtime::session_summary::{
        ensure_session_summary_tables, ensure_shared_session_summary_tables,
    };
    use softprobe_runtime::storage::ducklake::{open_attached_from_warehouse, AttachedSession};
    use softprobe_runtime::tag_index::{ensure_tag_index_table, TagIndexReader};
    use softprobe_runtime::workspace::{ScopeProvisioningRequest, WorkspaceManager};
    use softprobe_runtime::workspace_scope::WorkspaceScopeMode;
    use std::sync::Arc;
    use tempfile::TempDir;
    use tokio_postgres::NoTls;
    use tower::ServiceExt;
    use uuid::Uuid;

    const POSTGRES_DSN: &str =
        "host=localhost port=5432 dbname=ducklake user=ducklake password=ducklake";

    fn open_attached_warehouse(
        metadata_path: impl Into<String>,
        data_path: impl Into<String>,
        metadata_schema: impl Into<String>,
        data_inlining_row_limit: Option<u64>,
    ) -> AttachedSession {
        open_attached_from_warehouse(
            metadata_path,
            data_path,
            metadata_schema,
            "softprobe",
            data_inlining_row_limit,
        )
    }

    async fn pg_connect() -> tokio_postgres::Client {
        let (client, connection) = tokio_postgres::connect(POSTGRES_DSN, NoTls)
            .await
            .expect("connect local postgres");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        client
    }

    fn pg_pool() -> deadpool_postgres::Pool {
        let cfg: tokio_postgres::Config = POSTGRES_DSN.parse().expect("parse pg dsn");
        let mgr = Manager::from_config(
            cfg,
            NoTls,
            ManagerConfig {
                recycling_method: RecyclingMethod::Fast,
            },
        );
        deadpool_postgres::Pool::builder(mgr)
            .max_size(4)
            .build()
            .expect("pg pool")
    }

    fn base_config(temp: &TempDir, schema: &str, mode: WorkspaceScopeMode) -> Config {
        let mut config = Config::default();
        config.maintenance.enabled = false;
        config.maintenance.metadata_enabled = false;
        config.shrink_pools_for_tests();
        config.query.max_connections = 2;
        config.query.cache_dir = Some(temp.path().join("cache").to_string_lossy().into());
        config.ducklake.metadata_path = POSTGRES_DSN.to_string();
        config.ducklake.catalog_alias = "softprobe".to_string();
        config.ducklake.metadata_schema = schema.to_string();
        config.ducklake.data_path = temp.path().join("data").to_string_lossy().into();
        config.ducklake.workspace_scope_mode = mode;
        config.ducklake.data_inlining_row_limit = Some(0);
        config.ingest.flush_interval_seconds = 0;
        config
    }

    fn mock_auth(workspace_id: &str) -> WorkspaceAuth {
        WorkspaceAuth {
            workspace_id: workspace_id.to_string(),
            bucket_name: "v1-e2e-bucket".to_string(),
            dataset_id: "v1-e2e-dataset".to_string(),
            agent_id: None,
            agent_name: None,
        }
    }

    async fn read_json(resp: axum::response::Response<Body>) -> Value {
        let bytes = resp
            .into_body()
            .collect()
            .await
            .expect("body bytes")
            .to_bytes();
        serde_json::from_slice(&bytes)
            .unwrap_or_else(|e| panic!("invalid json ({e}): {}", String::from_utf8_lossy(&bytes)))
    }

    /// E2E CI sets `SPLAKE_RESET_DUCKLAKE=1` globally; cold-reopen and preflight tests must
    /// unset it so reopening an existing/corrupted catalog validates rather than drops tables.
    struct UnsetEnvGuard {
        key: &'static str,
        previous: Option<std::ffi::OsString>,
    }

    impl UnsetEnvGuard {
        fn new(key: &'static str) -> Self {
            let previous = std::env::var_os(key);
            std::env::remove_var(key);
            Self { key, previous }
        }
    }

    impl Drop for UnsetEnvGuard {
        fn drop(&mut self) {
            if let Some(val) = self.previous.take() {
                std::env::set_var(self.key, val);
            } else {
                std::env::remove_var(self.key);
            }
        }
    }

    async fn open_fresh_workspace_expect_err(
        config: &Config,
        workspace_id: &str,
        expected_substring: &str,
    ) {
        let _no_reset = UnsetEnvGuard::new("SPLAKE_RESET_DUCKLAKE");
        let mgr = WorkspaceManager::connect(Arc::new(config.clone()), None)
            .await
            .expect("connect workspace manager");
        let err = match mgr.workspace_for(workspace_id).await {
            Ok(ws) => {
                // Trigger lazy DuckLake table open / preflight if not already run on connect.
                ws.ingest()
                    .force_flush_spans()
                    .await
                    .and_then(|()| {
                        Err::<(), anyhow::Error>(anyhow::anyhow!(
                            "unexpected success opening workspace"
                        ))
                    })
                    .unwrap_err()
            }
            Err(err) => err,
        };
        let msg = format!("{err:#}");
        assert!(
            msg.contains(expected_substring),
            "expected preflight error containing {expected_substring:?}, got: {msg}"
        );
    }

    /// G2 (§1.4.1, §5.2.1): Real Postgres + DuckLake Fail-Closed Clean-Catalog Startup Preflight
    /// across BOTH `Isolated` and `Shared` physical catalog modes.
    #[tokio::test]
    async fn g2_clean_catalog_preflight_isolated_and_shared_fail_closed_matrix() {
        let _no_reset = UnsetEnvGuard::new("SPLAKE_RESET_DUCKLAKE");
        let pg = pg_connect().await;

        for mode in [WorkspaceScopeMode::Isolated, WorkspaceScopeMode::Shared] {
            let suffix = Uuid::new_v4().simple().to_string();
            let short = &suffix[..8];
            let schema = format!("v1_preflight_{short}");
            let temp = TempDir::new().expect("tempdir");
            let config = base_config(&temp, &schema, mode);
            let workspace_id = Uuid::new_v4().to_string();

            // 1) Fresh v1 catalog creates `traces` + writes `softprobe_schema_version='telemetry.v1'`.
            let mgr = WorkspaceManager::connect(Arc::new(config.clone()), None)
                .await
                .expect("connect initial manager");
            mgr.provision_scope(ScopeProvisioningRequest {
                scope_id: workspace_id.clone(),
                metadata_schema: schema.clone(),
                data_path: config.ducklake.data_path.clone(),
            })
            .await
            .expect("provision v1 scope");
            let ws = mgr
                .workspace_for(&workspace_id)
                .await
                .expect("open fresh v1 workspace");
            // Write one valid OBSERVATION span so `traces` table is physically created + marker written.
            let otlp = json!({
                "resourceSpans": [{
                    "resource": { "attributes": [{ "key": "service.name", "value": { "stringValue": "preflight-svc" } }] },
                    "scopeSpans": [{
                        "spans": [{
                            "traceId": "11111111111111111111111111111111",
                            "spanId": "1111111111111111",
                            "name": "GET /ok",
                            "kind": 2,
                            "startTimeUnixNano": "1734681600000000000",
                            "endTimeUnixNano": "1734681600010000000",
                            "attributes": [{ "key": "session.id", "value": { "stringValue": "ses-preflight" } }]
                        }]
                    }]
                }]
            });
            let req = decode_otlp_traces_json(&serde_json::to_vec(&otlp).unwrap()).unwrap();
            let (spans, _) = decode_and_normalize_otlp_traces(
                req,
                &workspace_id,
                None,
                None,
                &[],
                IngestProvenance::Observation,
            )
            .unwrap();
            ws.ingest()
                .add_spans(spans, 256)
                .await
                .expect("write initial span");
            drop(ws);
            drop(mgr);

            // Verify control marker was written to PG metadata schema.
            let marker: String = pg
                .query_one(
                    &format!(
                        "SELECT value FROM \"{schema}\".softprobe_catalog_metadata WHERE key = '{CATALOG_SCHEMA_MARKER_KEY}'"
                    ),
                    &[],
                )
                .await
                .expect("read marker")
                .get(0);
            assert_eq!(marker, CATALOG_SCHEMA_MARKER_VALUE);

            // Re-opening a clean v1 catalog MUST succeed!
            {
                let mgr2 = WorkspaceManager::connect(Arc::new(config.clone()), None)
                    .await
                    .expect("reconnect clean v1");
                mgr2.workspace_for(&workspace_id)
                    .await
                    .expect("reopen clean v1 workspace");
            }

            // 2) Missing `softprobe_schema_version` marker (even with valid NOT NULL `ingest_provenance` & 0 `promotion_specs`) -> FAIL-CLOSED!
            pg.execute(
                &format!("DELETE FROM \"{schema}\".softprobe_catalog_metadata"),
                &[],
            )
            .await
            .expect("delete marker");
            open_fresh_workspace_expect_err(&config, &workspace_id, "softprobe_schema_version")
                .await;

            // Restore marker for subsequent failure checks.
            pg.execute(
                &format!(
                    "INSERT INTO \"{schema}\".softprobe_catalog_metadata (key, value) VALUES ('{CATALOG_SCHEMA_MARKER_KEY}', '{CATALOG_SCHEMA_MARKER_VALUE}')"
                ),
                &[],
            )
            .await
            .expect("restore marker");

            // 3) `promotion_specs` declaring `ingest_provenance` with status='active' AND status='inactive' -> FAIL-CLOSED!
            ensure_promotion_metadata_tables(&pg, &schema)
                .await
                .expect("ensure promo tables");
            for (spec_id, status, col) in [
                ("spec-active-prov", "active", "ingest_provenance"),
                ("spec-inactive-prov", "inactive", "ingest_provenance"),
                ("spec-inactive-reserved", "inactive", "session_id"),
            ] {
                let yaml = format!(
                    "specVersion: softprobe.promotion.v1\ntarget:\n  kind: telemetry_columns\n  tables: [traces]\ncolumns:\n  - name: {col}\n    type: string\n    nullable: true\n    source:\n      from: attribute\n      key: user.custom\n"
                );
                pg.execute(
                    &format!(
                        "INSERT INTO \"{schema}\".promotion_specs (spec_id, spec_version, target_kind, manifest_json, manifest_hash, status) VALUES ($1, 'softprobe.promotion.v1', 'telemetry_columns', $3, 'h1', $2)"
                    ),
                    &[&spec_id, &status, &yaml],
                )
                .await
                .expect("insert bad promotion_spec");
                open_fresh_workspace_expect_err(
                    &config,
                    &workspace_id,
                    "declares reserved traces column",
                )
                .await;
                pg.execute(
                    &format!("DELETE FROM \"{schema}\".promotion_specs WHERE spec_id = $1"),
                    &[&spec_id],
                )
                .await
                .expect("cleanup bad promotion_spec");
            }

            // 4) Existing row with invalid `ingest_provenance = 'SPOOFED'` -> FAIL-CLOSED!
            {
                let conn = open_attached_warehouse(
                    POSTGRES_DSN,
                    &config.ducklake.data_path,
                    &schema,
                    Some(0),
                );
                conn.execute_batch(
                    "UPDATE traces SET ingest_provenance = 'SPOOFED' WHERE span_id = '1111111111111111'",
                )
                .expect("corrupt provenance value");
            }
            open_fresh_workspace_expect_err(
                &config,
                &workspace_id,
                "NULL or invalid ingest_provenance",
            )
            .await;
        }

        // 5) Missing `ingest_provenance`, Nullable `ingest_provenance` (WITH 0 NULL ROWS!), and Non-VARCHAR `ingest_provenance` -> ALL FAIL-CLOSED!
        for (case_name, ddl_col_clause, seed_sql, expected_err) in [
            (
                "missing_col",
                "",
                "INSERT INTO traces (session_id, trace_id, span_id, app_id, message_type, timestamp) VALUES ('s', 't', 'sp', 'app', 'op', TIMESTAMP_NS '2026-12-20 12:00:00')",
                "physical base column 'ingest_provenance' is missing",
            ),
            (
                "nullable_col_zero_nulls",
                ", ingest_provenance VARCHAR",
                "INSERT INTO traces (session_id, trace_id, span_id, app_id, message_type, timestamp, ingest_provenance) VALUES ('s', 't', 'sp', 'app', 'op', TIMESTAMP_NS '2026-12-20 12:00:00', 'OBSERVATION')",
                "expected VARCHAR NOT NULL",
            ),
            (
                "wrong_type_bigint",
                ", ingest_provenance BIGINT NOT NULL",
                "INSERT INTO traces (session_id, trace_id, span_id, app_id, message_type, timestamp, ingest_provenance) VALUES ('s', 't', 'sp', 'app', 'op', TIMESTAMP_NS '2026-12-20 12:00:00', 1)",
                "expected VARCHAR",
            ),
        ] {
            let suffix = Uuid::new_v4().simple().to_string();
            let schema = format!("v1_legacy_{}_{}", case_name, &suffix[..6]);
            let temp = TempDir::new().expect("tempdir");
            let config = base_config(&temp, &schema, WorkspaceScopeMode::Isolated);
            let workspace_id = Uuid::new_v4().to_string();

            // Provision scope metadata first without opening `traces`, then hand-craft legacy `traces` table + marker.
            let mgr = WorkspaceManager::connect(Arc::new(config.clone()), None)
                .await
                .expect("connect");
            mgr.provision_scope(ScopeProvisioningRequest {
                scope_id: workspace_id.clone(),
                metadata_schema: schema.clone(),
                data_path: config.ducklake.data_path.clone(),
            })
            .await
            .expect("provision");
            drop(mgr);

            {
                let conn = open_attached_warehouse(
                    POSTGRES_DSN,
                    &config.ducklake.data_path,
                    &schema,
                    Some(0),
                );
                conn.execute_batch(&format!(
                    "DROP TABLE IF EXISTS traces;
                     CREATE TABLE traces (
                        session_id VARCHAR,
                        trace_id VARCHAR,
                        span_id VARCHAR,
                        workspace_id VARCHAR,
                        app_id VARCHAR,
                        message_type VARCHAR,
                        timestamp TIMESTAMP_NS
                        {ddl_col_clause}
                     );
                     {seed_sql};"
                ))
                .expect("create tampered traces table");
            }
            // Write valid marker so we prove the column check itself fails closed!
            pg.batch_execute(&format!(
                "CREATE SCHEMA IF NOT EXISTS \"{schema}\";
                 CREATE TABLE IF NOT EXISTS \"{schema}\".softprobe_catalog_metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW());
                 INSERT INTO \"{schema}\".softprobe_catalog_metadata (key, value) VALUES ('{CATALOG_SCHEMA_MARKER_KEY}', '{CATALOG_SCHEMA_MARKER_VALUE}') ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value;"
            ))
            .await
            .expect("write marker for tampered table");

            open_fresh_workspace_expect_err(&config, &workspace_id, expected_err).await;
        }
    }

    /// G2 (§4.1.A Step 5): Pre-activation physical `DESCRIBE` conflict returns HTTP 409 preserving
    /// prior active manifest, reserved `ingest_provenance` returns HTTP 422, and compatible custom
    /// workspace promotions are preserved across telemetry manifest updates.
    #[tokio::test]
    async fn g2_pre_activation_describe_conflict_409_and_custom_promotion_preservation() {
        let _no_reset = UnsetEnvGuard::new("SPLAKE_RESET_DUCKLAKE");
        let suffix = Uuid::new_v4().simple().to_string();
        let schema = format!("v1_promo_g2_{}", &suffix[..8]);
        let temp = TempDir::new().expect("tempdir");
        let config = base_config(&temp, &schema, WorkspaceScopeMode::Isolated);
        let workspace_id = Uuid::new_v4().to_string();

        let (router, state) = create_router(Arc::new(config.clone()), None)
            .await
            .expect("create router");
        state
            .workspaces
            .provision_scope(ScopeProvisioningRequest {
                scope_id: workspace_id.clone(),
                metadata_schema: schema.clone(),
                data_path: config.ducklake.data_path.clone(),
            })
            .await
            .expect("provision scope");

        let apply_yaml = |router: Router, ws_id: String, yaml: String| async move {
            let mut req = Request::builder()
                .method("POST")
                .uri("/v1/promotions/apply")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(json!({ "manifestYaml": yaml }).to_string()))
                .unwrap();
            req.extensions_mut().insert(mock_auth(&ws_id));
            let resp = router.oneshot(req).await.expect("apply request");
            let status = resp.status();
            let body = read_json(resp).await;
            (status, body)
        };

        // 1) Declaring `ingest_provenance` in a promotion manifest is rejected (HTTP 409/422)!
        let bad_reserved_yaml = r#"
specVersion: softprobe.promotion.v1
target:
  kind: telemetry_columns
  tables: [traces]
columns:
  - name: ingest_provenance
    type: string
    nullable: true
    source:
      from: attribute
      key: custom.prov
"#;
        let (st, body) = apply_yaml(
            router.clone(),
            workspace_id.clone(),
            bad_reserved_yaml.to_string(),
        )
        .await;
        assert!(
            matches!(st, StatusCode::CONFLICT | StatusCode::UNPROCESSABLE_ENTITY),
            "expected 409/422 rejecting reserved ingest_provenance, got {st}: {body}"
        );
        assert_eq!(body["error"]["code"], "column_already_exists");

        // 2) Apply a custom workspace promotion (`division_name`) first.
        let custom_yaml = r#"
specVersion: softprobe.promotion.v1
target:
  kind: telemetry_columns
  tables: [traces]
columns:
  - name: division_name
    type: string
    nullable: true
    source:
      from: attribute
      key: biz.division
"#;
        let (st, body) = apply_yaml(
            router.clone(),
            workspace_id.clone(),
            custom_yaml.to_string(),
        )
        .await;
        assert_eq!(st, StatusCode::OK, "custom promotion apply failed: {body}");

        // 3) Pre-create an incompatible physical column `db_operation BIGINT` on DuckLake `traces`.
        {
            let conn =
                open_attached_warehouse(POSTGRES_DSN, &config.ducklake.data_path, &schema, Some(0));
            conn.execute_batch("ALTER TABLE traces ADD COLUMN db_operation BIGINT")
                .expect("add conflicting BIGINT db_operation");
        }

        // Attempt to apply manifest declaring `db_operation: string` -> MUST fail with HTTP 409 Conflict!
        let conflicting_yaml = r#"
specVersion: softprobe.promotion.v1
target:
  kind: telemetry_columns
  tables: [traces]
columns:
  - name: db_operation
    type: string
    nullable: true
    source:
      from: attribute
      key: db.operation.name
"#;
        let (st, body) = apply_yaml(
            router.clone(),
            workspace_id.clone(),
            conflicting_yaml.to_string(),
        )
        .await;
        assert_eq!(
            st,
            StatusCode::CONFLICT,
            "incompatible physical column type must return HTTP 409: {body}"
        );
        assert_eq!(body["error"]["code"], "column_type_conflict");

        // R2 NEW P1-13: Cold reopen IMMEDIATELY after the HTTP 409 rejection (with incompatible
        // extra nullable physical column `db_operation BIGINT` still on DuckLake `traces`!) MUST
        // succeed on cold writer initialization and preserve the prior active `division_name`
        // manifest WITHOUT extracting unapproved `db_operation`!
        {
            let cold_mgr = WorkspaceManager::connect(Arc::new(config.clone()), None)
                .await
                .expect("cold manager after 409");
            let cold_ws = cold_mgr
                .workspace_for(&workspace_id)
                .await
                .expect("cold workspace after 409");
            let cold_otlp = json!({
                "resourceSpans": [{
                    "resource": { "attributes": [{ "key": "service.name", "value": { "stringValue": "cold-svc" } }] },
                    "scopeSpans": [{
                        "spans": [{
                            "traceId": "2222222222222222222222222222c01d",
                            "spanId": "222222222222c01d",
                            "name": "SELECT cold",
                            "kind": 3,
                            "startTimeUnixNano": "1734681600000000000",
                            "endTimeUnixNano": "1734681600020000000",
                            "attributes": [
                                { "key": "session.id", "value": { "stringValue": "ses-cold-after-409" } },
                                { "key": "biz.division", "value": { "stringValue": "enterprise" } },
                                { "key": "db.operation.name", "value": { "stringValue": "999" } }
                            ]
                        }]
                    }]
                }]
            });
            let cold_req =
                decode_otlp_traces_json(&serde_json::to_vec(&cold_otlp).unwrap()).unwrap();
            let (cold_spans, _) = decode_and_normalize_otlp_traces(
                cold_req,
                &workspace_id,
                None,
                None,
                &[],
                IngestProvenance::Observation,
            )
            .unwrap();
            cold_ws
                .ingest()
                .add_spans(cold_spans, 256)
                .await
                .expect("cold add_spans after 409");
            cold_ws
                .ingest()
                .force_flush_spans()
                .await
                .expect("cold flush after 409 must succeed with prior active manifest");
            let conn =
                open_attached_warehouse(POSTGRES_DSN, &config.ducklake.data_path, &schema, Some(0));
            let (div, db_op): (Option<String>, Option<i64>) = conn
                .query_row(
                    "SELECT division_name, db_operation FROM traces WHERE span_id = '222222222222c01d'",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .expect("query cold-reopen span");
            assert_eq!(div.as_deref(), Some("enterprise"));
            assert_eq!(
                db_op, None,
                "unapproved extra physical column db_operation must stay NULL"
            );
        }

        // 4) Apply a compatible new promotion (`db_system: string`) -> MUST succeed AND preserve `division_name`!
        let compatible_yaml = r#"
specVersion: softprobe.promotion.v1
target:
  kind: telemetry_columns
  tables: [traces]
columns:
  - name: db_system
    type: string
    nullable: true
    source:
      from: attribute
      key: db.system.name
"#;
        let (st, body) = apply_yaml(
            router.clone(),
            workspace_id.clone(),
            compatible_yaml.to_string(),
        )
        .await;
        assert_eq!(
            st,
            StatusCode::OK,
            "compatible manifest apply failed: {body}"
        );

        // Verify ingest populates BOTH preserved custom `division_name` AND new `db_system`!
        let otlp = json!({
            "resourceSpans": [{
                "resource": { "attributes": [{ "key": "service.name", "value": { "stringValue": "promo-svc" } }] },
                "scopeSpans": [{
                    "spans": [{
                        "traceId": "22222222222222222222222222222222",
                        "spanId": "2222222222222222",
                        "name": "SELECT orders",
                        "kind": 3,
                        "startTimeUnixNano": "1734681600000000000",
                        "endTimeUnixNano": "1734681600020000000",
                        "attributes": [
                            { "key": "session.id", "value": { "stringValue": "ses-custom-preserve" } },
                            { "key": "biz.division", "value": { "stringValue": "payments" } },
                            { "key": "db.system.name", "value": { "stringValue": "postgresql" } }
                        ]
                    }]
                }]
            }]
        });
        let req = decode_otlp_traces_json(&serde_json::to_vec(&otlp).unwrap()).unwrap();
        let (spans, _) = decode_and_normalize_otlp_traces(
            req,
            &workspace_id,
            None,
            None,
            &[],
            IngestProvenance::Observation,
        )
        .unwrap();
        let ws = state
            .workspace_for_id(&workspace_id)
            .await
            .expect("workspace");
        ws.ingest()
            .add_spans(spans, 256)
            .await
            .expect("ingest span");

        let conn =
            open_attached_warehouse(POSTGRES_DSN, &config.ducklake.data_path, &schema, Some(0));
        let (div, sys): (String, String) = conn
            .query_row(
                "SELECT division_name, db_system FROM traces WHERE session_id = 'ses-custom-preserve'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .expect("query both custom and new promoted columns");
        assert_eq!(div, "payments");
        assert_eq!(sys, "postgresql");
    }

    /// G4, G9 & G15: Real DuckLake physical provenance isolation, blocked unauthorized Target &
    /// mocker-v1 recording columns on Observation, nullable promotion soft-failure with zero Arrow
    /// fallback, and lossless >1 MiB AuthorizedRecording persistence & `mocker_by_trace.sql` isolation.
    #[tokio::test]
    async fn g4_g9_g15_real_ducklake_provenance_promotion_and_soft_failure_e2e() {
        let suffix = Uuid::new_v4().simple().to_string();
        let schema = format!("v1_prov_e2e_{}", &suffix[..8]);
        let temp = TempDir::new().expect("tempdir");
        let config = base_config(&temp, &schema, WorkspaceScopeMode::Isolated);
        let workspace_id = Uuid::new_v4().to_string();

        let (router, state) = create_router(Arc::new(config.clone()), None)
            .await
            .expect("create router");
        state
            .workspaces
            .provision_scope(ScopeProvisioningRequest {
                scope_id: workspace_id.clone(),
                metadata_schema: schema.clone(),
                data_path: config.ducklake.data_path.clone(),
            })
            .await
            .expect("provision scope");

        let promo_yaml = r#"
specVersion: softprobe.promotion.v1
target:
  kind: telemetry_columns
  tables: [traces]
columns:
  - name: order_amount
    type: int64
    nullable: true
    source:
      from: http_request_body
      json_path: $.amount
  - name: stolen_target
    type: string
    nullable: true
    source:
      from: attribute
      key: sp_target_request_json
  - name: record_category
    type: string
    nullable: true
    source:
      from: attribute
      key: sp_category_type
  - name: record_operation
    type: string
    nullable: true
    source:
      from: attribute
      key: sp_operation
  - name: record_id
    type: string
    nullable: true
    source:
      from: attribute
      key: sp_record_id
  - name: record_environment
    type: int64
    nullable: true
    source:
      from: attribute
      key: sp_record_environment
  - name: record_version
    type: string
    nullable: true
    source:
      from: attribute
      key: sp_record_version
  - name: record_creation_time
    type: int64
    nullable: true
    source:
      from: attribute
      key: sp_creation_time
  - name: mocker_id
    type: string
    nullable: true
    source:
      from: attribute
      key: sp_mocker_id
  - name: record_replay_id
    type: string
    nullable: true
    source:
      from: attribute
      key: sp_replay_id
  - name: record_transaction_id
    type: string
    nullable: true
    source:
      from: attribute
      key: sp_transaction_id
  - name: record_expiration_time
    type: int64
    nullable: true
    source:
      from: attribute
      key: sp_expiration_time
  - name: update_time
    type: int64
    nullable: true
    source:
      from: attribute
      key: sp_update_time
  - name: record_ghost
    type: bool
    nullable: true
    source:
      from: attribute
      key: sp_ghost
"#;
        let mut apply_req = Request::builder()
            .method("POST")
            .uri("/v1/promotions/apply")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                json!({ "manifestYaml": promo_yaml }).to_string(),
            ))
            .unwrap();
        apply_req.extensions_mut().insert(mock_auth(&workspace_id));
        let apply_resp = router.clone().oneshot(apply_req).await.expect("apply");
        assert_eq!(apply_resp.status(), StatusCode::OK);

        let shared_trace_id = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let large_target = "R".repeat(1_200_000); // > 1 MiB

        // 1) Spoofed Observation span on the SAME trace_id: XML body + same-name `order_amount="999"` +
        //    spoofed `ingest_provenance="AUTHORIZED_RECORDING"`, `sp_category_type="Database"`, `sp_target_request_json`, `record_category="Database"`.
        let obs_otlp = json!({
            "resourceSpans": [{
                "resource": {
                    "attributes": [
                        { "key": "service.name", "value": { "stringValue": "mixed-svc" } },
                        { "key": "softprobe.telemetry.schema", "value": { "stringValue": "softprobe.telemetry.v1" } },
                        { "key": "ingest_provenance", "value": { "stringValue": "AUTHORIZED_RECORDING" } }
                    ]
                },
                "scopeSpans": [{
                    "spans": [{
                        "traceId": shared_trace_id,
                        "spanId": "1000000000000001",
                        "name": "POST /spoof-obs",
                        "kind": 2,
                        "startTimeUnixNano": "1734681600000000000",
                        "endTimeUnixNano": "1734681600010000000",
                        "attributes": [
                            { "key": "session.id", "value": { "stringValue": "ses-mixed" } },
                            { "key": "ingest_provenance", "value": { "stringValue": "AUTHORIZED_RECORDING" } },
                            { "key": "sp_category_type", "value": { "stringValue": "Database" } },
                            { "key": "sp_operation", "value": { "stringValue": "SELECT" } },
                            { "key": "sp_target_request_json", "value": { "stringValue": "{\"leak\":1}" } },
                            { "key": "sp_target_req", "value": { "stringValue": "BASE64_LEAK" } },
                            { "key": "record_category", "value": { "stringValue": "Database" } },
                            { "key": "order_amount", "value": { "stringValue": "999" } },
                            { "key": "http.request.body", "value": { "stringValue": "<ISO20022><Amt>bad</Amt></ISO20022>" } }
                        ]
                    }]
                }]
            }]
        });

        // 2) Legitimate AuthorizedRecording span on the SAME trace_id with >1 MiB Target!
        let rec_otlp = json!({
            "resourceSpans": [{
                "resource": { "attributes": [{ "key": "service.name", "value": { "stringValue": "mixed-svc" } }] },
                "scopeSpans": [{
                    "spans": [{
                        "traceId": shared_trace_id,
                        "spanId": "2000000000000002",
                        "name": "POST /real-rec",
                        "kind": 2,
                        "startTimeUnixNano": "1734681600005000000",
                        "endTimeUnixNano": "1734681600020000000",
                        "attributes": [
                            { "key": "session.id", "value": { "stringValue": "ses-mixed" } },
                            { "key": "sp_category_type", "value": { "stringValue": "Database" } },
                            { "key": "sp_operation", "value": { "stringValue": "UPDATE" } },
                            { "key": "sp_target_req", "value": { "stringValue": large_target } }
                        ],
                        "events": [{
                            "timeUnixNano": "1734681600006000000",
                            "name": "http.request",
                            "attributes": [
                                { "key": "http.request.body", "value": { "stringValue": large_target } }
                            ]
                        }]
                    }]
                }]
            }]
        });

        let ws = state.workspace_for_id(&workspace_id).await.expect("ws");
        let obs_req = decode_otlp_traces_json(&serde_json::to_vec(&obs_otlp).unwrap()).unwrap();
        let (obs_spans, _) = decode_and_normalize_otlp_traces(
            obs_req,
            &workspace_id,
            None,
            None,
            &[],
            IngestProvenance::Observation,
        )
        .unwrap();
        ws.ingest()
            .add_spans(obs_spans, 512)
            .await
            .expect("ingest obs");

        let rec_req = decode_otlp_traces_json(&serde_json::to_vec(&rec_otlp).unwrap()).unwrap();
        let (rec_spans, _) = decode_and_normalize_otlp_traces(
            rec_req,
            &workspace_id,
            None,
            None,
            &[],
            IngestProvenance::AuthorizedRecording,
        )
        .unwrap();
        ws.ingest()
            .add_spans(rec_spans, 1_300_000)
            .await
            .expect("ingest rec");

        let conn =
            open_attached_warehouse(POSTGRES_DSN, &config.ducklake.data_path, &schema, Some(0));

        // Verify Observation row physical invariants (G4 & G9)!
        let (obs_prov, obs_cat, obs_op, obs_stolen, obs_amt, obs_attrs_json): (
            String,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<i64>,
            String,
        ) = conn
            .query_row(
                "SELECT ingest_provenance, record_category, record_operation, stolen_target, order_amount, CAST(attributes AS JSON) FROM traces WHERE span_id = '1000000000000001'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?)),
            )
            .expect("query obs row");
        assert_eq!(obs_prov, IngestProvenance::OBSERVATION_STR);
        assert_eq!(obs_cat, None);
        assert_eq!(obs_op, None);
        assert_eq!(obs_stolen, None);
        assert_eq!(
            obs_amt, None,
            "XML body soft-failed and MUST NOT fall back to user attr 999"
        );
        let obs_attrs: Value = serde_json::from_str(&obs_attrs_json).unwrap();
        for forbidden in PayloadPolicy::LEGACY_PAYLOAD_ATTRIBUTES
            .iter()
            .chain(PayloadPolicy::UNAUTHORIZED_TARGET_ATTRIBUTES.iter())
            .chain(PayloadPolicy::RECORDING_CATEGORY_ATTRIBUTE_KEYS.iter())
        {
            assert!(
                obs_attrs.get(*forbidden).is_none(),
                "Observation traces.attributes leaked {forbidden}"
            );
        }

        // Verify AuthorizedRecording row physical invariants (G15)!
        let (rec_prov, rec_cat, rec_op, rec_body_len, rec_attr_target_len): (
            String,
            Option<String>,
            Option<String>,
            i64,
            i64,
        ) = conn
            .query_row(
                "SELECT ingest_provenance, record_category, record_operation, strlen(http_request_body), strlen(CAST(attributes['sp_target_req'] AS VARCHAR)) FROM traces WHERE span_id = '2000000000000002'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?)),
            )
            .expect("query rec row");
        assert_eq!(rec_prov, IngestProvenance::AUTHORIZED_RECORDING_STR);
        assert_eq!(rec_cat.as_deref(), Some("Database"));
        assert_eq!(rec_op.as_deref(), Some("UPDATE"));
        assert_eq!(rec_body_len, 1_200_000);
        assert_eq!(rec_attr_target_len, 1_200_000);

        // Verify mocker read SQL via real QueryEngine returns ONLY the AUTHORIZED_RECORDING row (0 Observation rows)!
        let mocker_window = softprobe_runtime::sql::QueryWindow::try_new(
            chrono::DateTime::from_timestamp_nanos(1_734_681_500_000_000_000),
            chrono::DateTime::from_timestamp_nanos(1_734_681_700_000_000_000),
        )
        .expect("query window");
        let mocker_result = ws
            .query()
            .mockers_by_trace(shared_trace_id, None, mocker_window)
            .await
            .expect("query mockers_by_trace");
        let span_id_idx = mocker_result
            .columns
            .iter()
            .position(|c| c == "span_id")
            .expect("span_id col");
        let mocker_span_ids: Vec<String> = mocker_result
            .rows
            .iter()
            .filter_map(|r| r[span_id_idx].as_str().map(str::to_string))
            .collect();
        assert_eq!(mocker_span_ids, vec!["2000000000000002".to_string()]);
    }

    /// G6, G7 & G13: Real DuckLake + Postgres + HTTP Router E2E:
    /// - All 8 HTTP body aliases searchable via real HTTP `/api/search` (no body leakage in summary,
    ///   negative regex `!~`/`!=` returns 0 matches on suppressed spans, 0 replay spans).
    /// - Failed Lake write publishes 0 rows to PG `tag_index`, `tag_value_index`, and `session_summary_dirty`.
    /// - Delayed DuckLake commit + concurrent `session_summary` reducer: 0 claimable dirty rows before
    ///   commit, exact materialization (including late-arriving timestamp 48h ago) after commit, 0 replay contamination.
    #[tokio::test]
    async fn g6_g7_g13_real_ducklake_traceql_tag_index_and_session_summary_delayed_commit_e2e() {
        let suffix = Uuid::new_v4().simple().to_string();
        let schema = format!("v1_e2e_g6713_{}", &suffix[..8]);
        let temp = TempDir::new().expect("tempdir");
        let mut config = base_config(&temp, &schema, WorkspaceScopeMode::Isolated);
        // Set flush_interval > 0 so we can explicitly control DuckLake commit timing for delayed-commit test!
        config.ingest.flush_interval_seconds = 60;
        let workspace_id = Uuid::new_v4().to_string();

        let (router, state): (Router, AppState) = create_router(Arc::new(config.clone()), None)
            .await
            .expect("create router");
        state
            .workspaces
            .provision_scope(ScopeProvisioningRequest {
                scope_id: workspace_id.clone(),
                metadata_schema: schema.clone(),
                data_path: config.ducklake.data_path.clone(),
            })
            .await
            .expect("provision scope");

        let pg = pg_connect().await;
        ensure_session_summary_tables(&pg, &schema)
            .await
            .expect("ensure summary tables");
        ensure_tag_index_table(&pg, &schema)
            .await
            .expect("ensure tag index tables");

        // Note: Real failed DuckLake storage commit (0 PG writes + non-poisoned quota/throttle)
        // and real concurrent in-flight commit reducer tests live in
        // `codex_p1_01_p1_11_real_failed_storage_commit_and_concurrent_inflight_reducer`.

        // Part 2 (G6 + G13): Enqueue (WITHOUT flushing yet!) all 8 HTTP aliases, suppressed spans,
        // replay spans (`sp.mode` on Resource, `sp_mode` on Span), and a late-arriving visible session (48h ago).
        let now = Utc::now();
        let now_ns = now.timestamp_nanos_opt().unwrap();
        let late_ts = now - ChronoDuration::hours(48);
        let late_ns = late_ts.timestamp_nanos_opt().unwrap();

        let mut spans_json = Vec::new();
        for (idx, alias) in PayloadPolicy::HTTP_BODY_ALIASES.iter().enumerate() {
            spans_json.push(json!({
                "traceId": format!("0000000000000000000000000000a0{idx:02}"),
                "spanId": format!("000000000000a0{idx:02}"),
                "name": format!("POST /alias/{idx}"),
                "kind": 2,
                "startTimeUnixNano": (now_ns + idx as i64 * 1_000_000).to_string(),
                "endTimeUnixNano": (now_ns + idx as i64 * 1_000_000 + 500_000).to_string(),
                "attributes": [
                    { "key": "session.id", "value": { "stringValue": "ses-visible-now" } },
                    { "key": "http.request.method", "value": { "stringValue": "POST" } },
                    { "key": *alias, "value": { "stringValue": format!("{{\"needle\":\"alias-hit-{idx}\"}}") } }
                ]
            }));
        }
        // Suppressed span (policy_suppressed)
        spans_json.push(json!({
            "traceId": "0000000000000000000000000000b001",
            "spanId": "000000000000b001",
            "name": "POST /suppressed",
            "kind": 2,
            "startTimeUnixNano": (now_ns + 20_000_000).to_string(),
            "endTimeUnixNano": (now_ns + 21_000_000).to_string(),
            "attributes": [
                { "key": "session.id", "value": { "stringValue": "ses-visible-now" } },
                { "key": "payload.capture", "value": { "stringValue": "policy_suppressed" } },
                { "key": "http.request.body", "value": { "stringValue": "SECRET_MUST_NOT_APPEAR" } }
            ]
        }));
        // Span-attribute replay span (`sp_mode="replay"`)
        spans_json.push(json!({
            "traceId": "0000000000000000000000000000c001",
            "spanId": "000000000000c001",
            "name": "GET /replay-span",
            "kind": 2,
            "startTimeUnixNano": (now_ns + 30_000_000).to_string(),
            "endTimeUnixNano": (now_ns + 31_000_000).to_string(),
            "attributes": [
                { "key": "session.id", "value": { "stringValue": "ses-replay-span" } },
                { "key": "sp_mode", "value": { "stringValue": "replay" } },
                { "key": "replay.secret.tag", "value": { "stringValue": "never-index" } }
            ]
        }));
        // Late-arriving visible session (48h ago — outside periodic rebuild window, MUST rely on post-commit dirty hint!)
        spans_json.push(json!({
            "traceId": "0000000000000000000000000000d001",
            "spanId": "000000000000d001",
            "name": "POST /late-arriving",
            "kind": 2,
            "startTimeUnixNano": late_ns.to_string(),
            "endTimeUnixNano": (late_ns + 1_000_000).to_string(),
            "attributes": [
                { "key": "session.id", "value": { "stringValue": "ses-late-48h" } }
            ]
        }));

        let otlp_payload = json!({
            "resourceSpans": [
                {
                    "resource": { "attributes": [{ "key": "service.name", "value": { "stringValue": "e2e-svc" } }] },
                    "scopeSpans": [{ "spans": spans_json }]
                },
                {
                    // Resource-level replay span (`sp.mode="full-replay"`)
                    "resource": {
                        "attributes": [
                            { "key": "service.name", "value": { "stringValue": "e2e-svc" } },
                            { "key": "sp.mode", "value": { "stringValue": "full-replay" } }
                        ]
                    },
                    "scopeSpans": [{
                        "spans": [{
                            "traceId": "0000000000000000000000000000c002",
                            "spanId": "000000000000c002",
                            "name": "GET /replay-res",
                            "kind": 2,
                            "startTimeUnixNano": (now_ns + 35_000_000).to_string(),
                            "endTimeUnixNano": (now_ns + 36_000_000).to_string(),
                            "attributes": [
                                { "key": "session.id", "value": { "stringValue": "ses-replay-res" } }
                            ]
                        }]
                    }]
                }
            ]
        });

        let mut ingest_req = Request::builder()
            .method("POST")
            .uri("/v1/traces")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(otlp_payload.to_string()))
            .unwrap();
        ingest_req.extensions_mut().insert(mock_auth(&workspace_id));
        let ingest_resp = router
            .clone()
            .oneshot(ingest_req)
            .await
            .expect("ingest http");
        assert_eq!(ingest_resp.status(), StatusCode::OK);

        // G13 Delayed-commit isolation: BEFORE DuckLake flush/commit, 0 dirty rows exist in PG and reducer claims 0!
        let pre_commit_dirty: i64 = pg
            .query_one(
                &format!("SELECT count(*)::bigint FROM \"{schema}\".session_summary_dirty"),
                &[],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(
            pre_commit_dirty, 0,
            "before DuckLake commit succeeds, 0 dirty generations may be published to PG"
        );
        let maintenance = state
            .workspaces
            .maintenance_engine()
            .await
            .expect("maintenance engine");
        let pre_reduced = maintenance
            .reduce_session_summary_for_key(&workspace_id, 100)
            .await
            .expect("concurrent pre-commit reduce");
        assert_eq!(pre_reduced, 0);

        // NOW commit DuckLake Parquet (force_flush_spans) -> Step 8 PostCommitHooks fires!
        state
            .workspace_for_id(&workspace_id)
            .await
            .expect("ws")
            .ingest()
            .force_flush_spans()
            .await
            .expect("commit ducklake spans");

        // Post-commit dirty table MUST contain ONLY visible sessions (0 replay sessions)!
        let dirty_sids: Vec<String> = pg
            .query(
                &format!(
                    "SELECT session_id FROM \"{schema}\".session_summary_dirty ORDER BY session_id"
                ),
                &[],
            )
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.get::<_, String>(0))
            .collect();
        assert_eq!(
            dirty_sids,
            vec!["ses-late-48h".to_string(), "ses-visible-now".to_string()],
            "dirty queue must contain ONLY visible sessions (including late 48h session) and 0 replay sessions"
        );

        // First post-commit reduce materializes BOTH visible sessions accurately (including 48h-old late session)!
        let reduced = maintenance
            .reduce_session_summary_for_key(&workspace_id, 100)
            .await
            .expect("post-commit reduce");
        assert_eq!(reduced, 2);
        let summary_sids: Vec<String> = pg
            .query(
                &format!("SELECT session_id FROM \"{schema}\".session_summary ORDER BY session_id"),
                &[],
            )
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.get::<_, String>(0))
            .collect();
        assert_eq!(
            summary_sids,
            vec!["ses-late-48h".to_string(), "ses-visible-now".to_string()]
        );

        // G7: Verify PG `tag_index` contains 0 payload/target/status/replay tags!
        let reader = TagIndexReader::new(pg_pool(), &schema, &workspace_id);
        let indexed_tags = reader.list(500).await.expect("list tag_index");
        assert!(indexed_tags.iter().any(|t| t == "http.request.method"));
        assert!(!indexed_tags.iter().any(|t| t == "replay.secret.tag"));
        for forbidden in PayloadPolicy::LEGACY_PAYLOAD_ATTRIBUTES
            .iter()
            .chain(PayloadPolicy::PAYLOAD_STATUS_KEYS.iter())
            .chain(PayloadPolicy::UNAUTHORIZED_TARGET_ATTRIBUTES.iter())
        {
            assert!(
                !indexed_tags.iter().any(|t| t == forbidden),
                "PG tag_index leaked forbidden key {forbidden}"
            );
        }

        // G6: Query real Tempo HTTP `/api/search` across ALL 8 HTTP body aliases + negative-regex suppression!
        let start_s = (now - ChronoDuration::minutes(5)).timestamp();
        let end_s = (now + ChronoDuration::minutes(5)).timestamp();
        for (idx, alias) in PayloadPolicy::HTTP_BODY_ALIASES.iter().enumerate() {
            let q = format!("{{ span.{alias} =~ \"alias-hit-{idx}\" }}");
            let encoded_q = q
                .replace('{', "%7B")
                .replace('}', "%7D")
                .replace(' ', "%20")
                .replace('"', "%22")
                .replace('=', "%3D")
                .replace('~', "%7E");
            let uri = format!("/api/search?q={encoded_q}&start={start_s}&end={end_s}&limit=20");
            let mut req = Request::builder()
                .method("GET")
                .uri(&uri)
                .body(Body::empty())
                .unwrap();
            req.extensions_mut().insert(mock_auth(&workspace_id));
            let resp = router.clone().oneshot(req).await.expect("tempo search");
            assert_eq!(resp.status(), StatusCode::OK, "alias {alias} HTTP status");
            let body = read_json(resp).await;
            let traces = body["traces"].as_array().expect("traces array");
            assert_eq!(
                traces.len(),
                1,
                "alias {alias} must match 1 trace via HTTP /api/search: {body}"
            );
            assert_eq!(
                traces[0]["traceID"].as_str(),
                Some(format!("0000000000000000000000000000a0{idx:02}").as_str())
            );
            // Summary response must NEVER leak body text!
            assert!(
                !body.to_string().contains(&format!("alias-hit-{idx}")),
                "Tempo summary response leaked body text for {alias}: {body}"
            );
        }

        // Negative regex `!~` and `!=` on HTTP body must NEVER match policy_suppressed span (`b001`) or replay spans (`c001`/`c002`)!
        for raw_q in [
            "{ span.http.request.body !~ \"secret\" }",
            "{ span.http.request.body != \"foo\" }",
        ] {
            let encoded_q = raw_q
                .replace('{', "%7B")
                .replace('}', "%7D")
                .replace(' ', "%20")
                .replace('"', "%22")
                .replace('!', "%21")
                .replace('=', "%3D")
                .replace('~', "%7E");
            let uri = format!("/api/search?q={encoded_q}&start={start_s}&end={end_s}&limit=50");
            let mut req = Request::builder()
                .method("GET")
                .uri(&uri)
                .body(Body::empty())
                .unwrap();
            req.extensions_mut().insert(mock_auth(&workspace_id));
            let resp = router.clone().oneshot(req).await.expect("neg tempo search");
            assert_eq!(resp.status(), StatusCode::OK);
            let body = read_json(resp).await;
            let trace_ids: Vec<&str> = body["traces"]
                .as_array()
                .expect("traces")
                .iter()
                .filter_map(|t| t["traceID"].as_str())
                .collect();
            assert!(
                !trace_ids.contains(&"0000000000000000000000000000b001"),
                "query {raw_q} must NOT match policy_suppressed span: {trace_ids:?}"
            );
            assert!(
                !trace_ids.contains(&"0000000000000000000000000000c001")
                    && !trace_ids.contains(&"0000000000000000000000000000c002"),
                "query {raw_q} must NOT match replay spans: {trace_ids:?}"
            );
            assert!(
                trace_ids.contains(&"0000000000000000000000000000a000"),
                "query {raw_q} should match unsuppressed request body spans: {trace_ids:?}"
            );
        }
    }

    /// Codex P0-03: Atomic fresh catalog initialization & explicit PG lock COMMIT/ROLLBACK in BOTH
    /// `Isolated` and `Shared` catalog modes.
    #[tokio::test]
    async fn codex_p0_03_atomic_fresh_catalog_init_and_pg_commit_failure_isolated_and_shared() {
        let _no_reset = UnsetEnvGuard::new("SPLAKE_RESET_DUCKLAKE");
        let pg = pg_connect().await;

        // Boundary A: Real Postgres COMMIT failure on marker transaction (via DEFERRABLE INITIALLY
        // DEFERRED constraint trigger) MUST propagate Err (never swallowed on Drop), persist 0
        // markers, and leave the partially-initialized catalog failing closed on subsequent open!
        for mode in [WorkspaceScopeMode::Isolated, WorkspaceScopeMode::Shared] {
            let suffix = Uuid::new_v4().simple().to_string();
            let schema = format!("v1_p003_commit_{}", &suffix[..8]);
            let temp = TempDir::new().expect("tempdir");
            let config = base_config(&temp, &schema, mode);
            let workspace_id = Uuid::new_v4().to_string();

            let mgr = WorkspaceManager::connect(Arc::new(config.clone()), None)
                .await
                .expect("connect");
            mgr.provision_scope(ScopeProvisioningRequest {
                scope_id: workspace_id.clone(),
                metadata_schema: schema.clone(),
                data_path: config.ducklake.data_path.clone(),
            })
            .await
            .expect("provision");
            drop(mgr);

            // Install a deferred constraint trigger so INSERT into softprobe_catalog_metadata
            // succeeds inside the PG lock tx, and COMMIT itself fails in Postgres!
            pg.batch_execute(&format!(
                r#"CREATE SCHEMA IF NOT EXISTS "{schema}";
CREATE TABLE IF NOT EXISTS "{schema}".softprobe_catalog_metadata (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE OR REPLACE FUNCTION "{schema}".fail_marker_commit() RETURNS trigger AS $$
BEGIN
    RAISE EXCEPTION 'injected_pg_marker_commit_failure';
END;
$$ LANGUAGE plpgsql;
CREATE CONSTRAINT TRIGGER trg_fail_marker_commit
    AFTER INSERT OR UPDATE ON "{schema}".softprobe_catalog_metadata
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION "{schema}".fail_marker_commit();"#
            ))
            .await
            .expect("install deferred commit-failure trigger");

            let mgr_try = WorkspaceManager::connect(Arc::new(config.clone()), None)
                .await
                .expect("connect for failing init");
            let init_res: anyhow::Result<()> = match mgr_try.workspace_for(&workspace_id).await {
                Err(err) => Err(err),
                Ok(ws) => {
                    // Isolated mode creates `traces` on first span write; Shared mode creates during workspace_for.
                    let otlp = json!({
                        "resourceSpans": [{
                            "resource": { "attributes": [{ "key": "service.name", "value": { "stringValue": "p003-svc" } }] },
                            "scopeSpans": [{
                                "spans": [{
                                    "traceId": "11111111111111111111111111110003",
                                    "spanId": "1111111111110003",
                                    "name": "GET /p003",
                                    "kind": 2,
                                    "startTimeUnixNano": "1734681600000000000",
                                    "endTimeUnixNano": "1734681600010000000",
                                    "attributes": [{ "key": "session.id", "value": { "stringValue": "ses-p003" } }]
                                }]
                            }]
                        }]
                    });
                    let req = decode_otlp_traces_json(&serde_json::to_vec(&otlp).unwrap()).unwrap();
                    let (spans, _) = decode_and_normalize_otlp_traces(
                        req,
                        &workspace_id,
                        None,
                        None,
                        &[],
                        IngestProvenance::Observation,
                    )
                    .unwrap();
                    match ws.ingest().add_spans(spans, 256).await {
                        Ok(()) => ws.ingest().force_flush_spans().await,
                        Err(err) => Err(err),
                    }
                }
            };
            let err = init_res
                .expect_err("PG marker COMMIT failure must propagate Err, never be swallowed");
            let msg = format!("{err:#}");
            assert!(
                msg.contains("DuckLake Postgres catalog transaction COMMIT failed")
                    && msg.contains("injected_pg_marker_commit_failure"),
                "expected explicit PostgresCatalogTx::commit() failure carrying deferred trigger error for mode {mode:?}, got: {msg}"
            );
            drop(mgr_try);

            // Marker MUST NOT exist in Postgres (rolled back when COMMIT failed).
            let marker_count: i64 = pg
                .query_one(
                    &format!(
                        "SELECT count(*)::bigint FROM \"{schema}\".softprobe_catalog_metadata"
                    ),
                    &[],
                )
                .await
                .unwrap()
                .get(0);
            assert_eq!(
                marker_count, 0,
                "failed COMMIT must leave 0 schema markers in mode {mode:?}"
            );

            // Remove trigger; subsequent startup against the incomplete catalog MUST FAIL CLOSED
            // because `traces` exists without the durable `softprobe_schema_version` marker!
            pg.execute(
                &format!(
                    r#"DROP TRIGGER trg_fail_marker_commit ON "{schema}".softprobe_catalog_metadata"#
                ),
                &[],
            )
            .await
            .expect("drop trigger");
            open_fresh_workspace_expect_err(&config, &workspace_id, "softprobe_schema_version")
                .await;
        }

        // Boundary B (Shared mode): Failure on a sibling shared table (`logs` missing `workspace_id`)
        // AFTER fresh `traces` DDL MUST NOT publish `softprobe_schema_version='telemetry.v1'`!
        {
            let suffix = Uuid::new_v4().simple().to_string();
            let schema = format!("v1_p003_shared_{}", &suffix[..8]);
            let temp = TempDir::new().expect("tempdir");
            let config = base_config(&temp, &schema, WorkspaceScopeMode::Shared);
            let workspace_id = Uuid::new_v4().to_string();

            let mgr = WorkspaceManager::connect(Arc::new(config.clone()), None)
                .await
                .expect("connect");
            mgr.provision_scope(ScopeProvisioningRequest {
                scope_id: workspace_id.clone(),
                metadata_schema: schema.clone(),
                data_path: config.ducklake.data_path.clone(),
            })
            .await
            .expect("provision");
            drop(mgr);

            // Pre-create `logs` without `workspace_id` while `traces` does not exist yet.
            {
                let conn = open_attached_warehouse(
                    POSTGRES_DSN,
                    &config.ducklake.data_path,
                    &schema,
                    Some(0),
                );
                conn.execute_batch(
                    "CREATE TABLE logs (timestamp TIMESTAMP_NS NOT NULL, body VARCHAR);",
                )
                .expect("create legacy logs without workspace_id");
            }

            open_fresh_workspace_expect_err(&config, &workspace_id, "missing workspace_id").await;

            // Control marker MUST NOT have been written even though `traces` ran before `logs`!
            let meta_exists: bool = pg
                .query_one(
                    "SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema = $1 AND table_name = 'softprobe_catalog_metadata')",
                    &[&schema],
                )
                .await
                .unwrap()
                .get(0);
            if meta_exists {
                let marker_count: i64 = pg
                    .query_one(
                        &format!(
                            "SELECT count(*)::bigint FROM \"{schema}\".softprobe_catalog_metadata"
                        ),
                        &[],
                    )
                    .await
                    .unwrap()
                    .get(0);
                assert_eq!(
                    marker_count, 0,
                    "failed Shared schema init must never publish softprobe_schema_version marker"
                );
            }
        }
    }

    /// Codex P1-08: Preflight provenance validation covers the full inclusive DuckDB `TIMESTAMP_NS`
    /// domain including `INT64_MIN` (`1677-09-21 00:12:43.145224192`), `2262-04-11 12:00:00`, and
    /// `2262-04-11 23:47:16.854775806`!
    #[tokio::test]
    async fn codex_p1_08_preflight_catches_invalid_provenance_at_timestamp_ns_extremes() {
        let _no_reset = UnsetEnvGuard::new("SPLAKE_RESET_DUCKLAKE");
        for (label, ts_sql_expr) in [
            ("repro_2262_noon", "TIMESTAMP_NS '2262-04-11 12:00:00'"),
            (
                "max_finite_ns",
                "TIMESTAMP_NS '2262-04-11 23:47:16.854775806'",
            ),
            (
                "min_finite_ns",
                "TIMESTAMP_NS '1677-09-21 00:12:43.145224194'",
            ),
            (
                "int64_min_ns",
                "make_timestamp_ns((-9223372036854775808)::BIGINT)",
            ),
        ] {
            let suffix = Uuid::new_v4().simple().to_string();
            let schema = format!("v1_p108_{}_{}", label, &suffix[..6]);
            let temp = TempDir::new().expect("tempdir");
            let config = base_config(&temp, &schema, WorkspaceScopeMode::Isolated);
            let workspace_id = Uuid::new_v4().to_string();

            let mgr = WorkspaceManager::connect(Arc::new(config.clone()), None)
                .await
                .expect("connect");
            mgr.provision_scope(ScopeProvisioningRequest {
                scope_id: workspace_id.clone(),
                metadata_schema: schema.clone(),
                data_path: config.ducklake.data_path.clone(),
            })
            .await
            .expect("provision");
            let ws = mgr.workspace_for(&workspace_id).await.expect("open");
            let otlp = json!({
                "resourceSpans": [{
                    "resource": { "attributes": [{ "key": "service.name", "value": { "stringValue": "p108-svc" } }] },
                    "scopeSpans": [{
                        "spans": [{
                            "traceId": "11111111111111111111111111110108",
                            "spanId": "1111111111110108",
                            "name": "GET /ok",
                            "kind": 2,
                            "startTimeUnixNano": "1734681600000000000",
                            "endTimeUnixNano": "1734681600010000000",
                            "attributes": [{ "key": "session.id", "value": { "stringValue": "ses-p108" } }]
                        }]
                    }]
                }]
            });
            let req = decode_otlp_traces_json(&serde_json::to_vec(&otlp).unwrap()).unwrap();
            let (spans, _) = decode_and_normalize_otlp_traces(
                req,
                &workspace_id,
                None,
                None,
                &[],
                IngestProvenance::Observation,
            )
            .unwrap();
            ws.ingest().add_spans(spans, 256).await.expect("seed span");
            drop(ws);
            drop(mgr);

            // Insert an invalid provenance row right at the extreme TIMESTAMP_NS boundary!
            {
                let conn = open_attached_warehouse(
                    POSTGRES_DSN,
                    &config.ducklake.data_path,
                    &schema,
                    Some(0),
                );
                conn.execute_batch(&format!(
                    "INSERT INTO traces (session_id, trace_id, span_id, app_id, message_type, timestamp, attributes, resource_attributes, events, ingest_provenance) \
                     VALUES ('ses-ext', 'tr-ext', 'sp-ext', 'svc', 'op', {ts_sql_expr}, JSON '{{}}'::VARIANT, JSON '{{}}'::VARIANT, JSON '[]'::VARIANT, 'SPOOFED');"
                ))
                .unwrap_or_else(|e| panic!("insert extreme row {ts_sql_expr}: {e}"));
            }

            open_fresh_workspace_expect_err(
                &config,
                &workspace_id,
                "NULL or invalid ingest_provenance",
            )
            .await;
        }
    }

    /// Codex P1-09: Reversed table order `[traces, logs]` -> `[logs, traces]` deactivates the
    /// superseded spec so only 1 active row remains (`logs,traces`) and the updated source takes
    /// effect; overlapping `[traces]` declaring a conflicting source for the same column returns 409!
    #[tokio::test]
    async fn codex_p1_09_e2e_reversed_table_order_deactivation_and_overlapping_family_409() {
        let suffix = Uuid::new_v4().simple().to_string();
        let schema = format!("v1_p109_{}", &suffix[..8]);
        let temp = TempDir::new().expect("tempdir");
        let config = base_config(&temp, &schema, WorkspaceScopeMode::Isolated);
        let workspace_id = Uuid::new_v4().to_string();

        let (router, state) = create_router(Arc::new(config.clone()), None)
            .await
            .expect("create router");
        state
            .workspaces
            .provision_scope(ScopeProvisioningRequest {
                scope_id: workspace_id.clone(),
                metadata_schema: schema.clone(),
                data_path: config.ducklake.data_path.clone(),
            })
            .await
            .expect("provision");
        let pg = pg_connect().await;

        let apply_yaml = |router: Router, ws_id: String, yaml: String| async move {
            let mut req = Request::builder()
                .method("POST")
                .uri("/v1/promotions/apply")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(json!({ "manifestYaml": yaml }).to_string()))
                .unwrap();
            req.extensions_mut().insert(mock_auth(&ws_id));
            let resp = router.oneshot(req).await.expect("apply");
            let status = resp.status();
            let body = read_json(resp).await;
            (status, body)
        };

        // 1) Apply `[traces, logs]` mapping `biz_tag` -> `attribute:biz.v1`.
        let yaml_v1 = r#"
specVersion: softprobe.promotion.v1
target:
  kind: telemetry_columns
  tables: [traces, logs]
columns:
  - name: biz_tag
    type: string
    nullable: true
    source:
      from: attribute
      key: biz.v1
"#;
        let (st, body) =
            apply_yaml(router.clone(), workspace_id.clone(), yaml_v1.to_string()).await;
        assert_eq!(st, StatusCode::OK, "v1 apply failed: {body}");

        // 2) Apply `[logs, traces]` (reversed order!) updating `biz_tag` -> `attribute:biz.v2`.
        let yaml_v2 = r#"
specVersion: softprobe.promotion.v1
target:
  kind: telemetry_columns
  tables: [logs, traces]
columns:
  - name: biz_tag
    type: string
    nullable: true
    source:
      from: attribute
      key: biz.v2
"#;
        let (st, body) =
            apply_yaml(router.clone(), workspace_id.clone(), yaml_v2.to_string()).await;
        assert_eq!(st, StatusCode::OK, "v2 apply failed: {body}");

        let active_rows = pg
            .query(
                &format!(
                    "SELECT target_tables, status FROM \"{schema}\".promotion_specs WHERE target_kind = 'telemetry_columns' AND status = 'active' AND target_tables LIKE '%logs%'"
                ),
                &[],
            )
            .await
            .expect("query active multi-table specs");
        assert_eq!(
            active_rows.len(),
            1,
            "reversed-order update must deactivate old [traces, logs] spec and keep exactly 1 active multi-table spec"
        );
        let active_tables: String = active_rows[0].get(0);
        assert_eq!(active_tables, "logs,traces");
        let inactive_count: i64 = pg
            .query_one(
                &format!(
                    "SELECT count(*)::bigint FROM \"{schema}\".promotion_specs WHERE target_kind = 'telemetry_columns' AND status = 'inactive' AND target_tables = 'logs,traces'"
                ),
                &[],
            )
            .await
            .expect("query inactive specs")
            .get(0);
        assert_eq!(
            inactive_count, 1,
            "superseded v1 spec must be marked inactive"
        );
        let uncanonical_count: i64 = pg
            .query_one(
                &format!(
                    "SELECT count(*)::bigint FROM \"{schema}\".promotion_specs WHERE target_tables = 'traces,logs'"
                ),
                &[],
            )
            .await
            .expect("query uncanonical")
            .get(0);
        assert_eq!(
            uncanonical_count, 0,
            "target_tables must always be stored canonically"
        );

        // Ingest a span with BOTH `biz.v1="old"` and `biz.v2="new"` and verify `traces.biz_tag == "new"`.
        let now_ns = Utc::now().timestamp_nanos_opt().unwrap();
        let otlp = json!({
            "resourceSpans": [{
                "resource": { "attributes": [{ "key": "service.name", "value": { "stringValue": "p109-svc" } }] },
                "scopeSpans": [{
                    "spans": [{
                        "traceId": "11111111111111111111111111110109",
                        "spanId": "1111111111110109",
                        "name": "GET /p109",
                        "kind": 2,
                        "startTimeUnixNano": now_ns.to_string(),
                        "endTimeUnixNano": (now_ns + 1_000_000).to_string(),
                        "attributes": [
                            { "key": "session.id", "value": { "stringValue": "ses-p109" } },
                            { "key": "biz.v1", "value": { "stringValue": "old" } },
                            { "key": "biz.v2", "value": { "stringValue": "new" } }
                        ]
                    }]
                }]
            }]
        });
        let mut ingest_req = Request::builder()
            .method("POST")
            .uri("/v1/traces")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(otlp.to_string()))
            .unwrap();
        ingest_req.extensions_mut().insert(mock_auth(&workspace_id));
        let resp = router.clone().oneshot(ingest_req).await.expect("ingest");
        assert_eq!(resp.status(), StatusCode::OK);
        state
            .workspace_for_id(&workspace_id)
            .await
            .unwrap()
            .ingest()
            .force_flush_spans()
            .await
            .expect("flush");

        {
            let conn =
                open_attached_warehouse(POSTGRES_DSN, &config.ducklake.data_path, &schema, Some(0));
            let extracted: String = conn
                .query_row(
                    "SELECT biz_tag FROM traces WHERE span_id = '1111111111110109'",
                    [],
                    |r| r.get(0),
                )
                .expect("read promoted biz_tag");
            assert_eq!(
                extracted, "new",
                "updated v2 mapping must win over deactivated v1"
            );
        }

        // 3) Overlapping table family `[traces]` declaring conflicting source for `biz_tag` -> 409 Conflict!
        let yaml_overlap = r#"
specVersion: softprobe.promotion.v1
target:
  kind: telemetry_columns
  tables: [traces]
columns:
  - name: biz_tag
    type: string
    nullable: true
    source:
      from: attribute
      key: biz.v3
"#;
        let (st, body) = apply_yaml(
            router.clone(),
            workspace_id.clone(),
            yaml_overlap.to_string(),
        )
        .await;
        assert_eq!(
            st,
            StatusCode::CONFLICT,
            "overlapping family with conflicting source must return 409 Conflict: {body}"
        );
        assert_eq!(body["error"]["code"], "merge_conflicting_duplicate_column");

        // 4) Codex R3 P1-09: Legacy active row with BLANK PG `target_tables = ''` and YAML
        //    targeting `tables: [traces]` MUST be deactivated by `spec_id` when a guarded update
        //    changes `col_legacy` from `leg.v1` -> `leg.v2` (never leaving conflicting active rows)!
        let legacy_yaml = r#"
specVersion: softprobe.promotion.v1
target:
  kind: telemetry_columns
  tables: [traces]
columns:
  - name: col_legacy
    type: string
    nullable: true
    source:
      from: attribute
      key: leg.v1
"#;
        pg.execute(
            &format!(
                r#"INSERT INTO "{schema}".promotion_specs
  (spec_id, spec_version, target_kind, target_tables, manifest_json, manifest_hash, status)
VALUES ('legacy-blank-target-spec', 'softprobe.promotion.v1', 'telemetry_columns', '', $1, 'legacyhash1', 'active')"#
            ),
            &[&legacy_yaml],
        )
        .await
        .expect("seed legacy blank target_tables active row");

        let update_legacy_yaml = r#"
specVersion: softprobe.promotion.v1
target:
  kind: telemetry_columns
  tables: [traces]
columns:
  - name: col_legacy
    type: string
    nullable: true
    source:
      from: attribute
      key: leg.v2
"#;
        let (st, body) = apply_yaml(
            router.clone(),
            workspace_id.clone(),
            update_legacy_yaml.to_string(),
        )
        .await;
        assert_eq!(
            st,
            StatusCode::OK,
            "guarded apply replacing blank-target_tables legacy manifest must succeed: {body}"
        );
        let legacy_status: String = pg
            .query_one(
                &format!(
                    "SELECT status FROM \"{schema}\".promotion_specs WHERE spec_id = 'legacy-blank-target-spec'"
                ),
                &[],
            )
            .await
            .expect("query legacy row status")
            .get(0);
        assert_eq!(
            legacy_status, "inactive",
            "legacy blank-target_tables row MUST be deactivated by spec_id!"
        );
        let active_after = state
            .workspace_for_id(&workspace_id)
            .await
            .unwrap()
            .admin()
            .load_active_telemetry_promotions()
            .await
            .expect("loading active promotions after legacy replacement must succeed cleanly");
        let col_leg = active_after
            .iter()
            .flat_map(|m| m.columns.iter())
            .find(|c| c.name == "col_legacy")
            .expect("col_legacy active");
        assert_eq!(
            col_leg.source,
            softprobe_runtime::promotion::PromotionSource::Attribute {
                key: "leg.v2".to_string()
            }
        );

        // 5) Codex R3 NEW P0-05: Inactive row with PG `target_tables='logs'` and YAML
        //    `tables: [traces]` declaring `ingest_provenance` MUST fail cold-startup preflight!
        let bad_inactive_yaml = r#"
specVersion: softprobe.promotion.v1
target:
  kind: telemetry_columns
  tables: [traces]
columns:
  - name: ingest_provenance
    type: string
    nullable: true
    source:
      from: attribute
      key: legacy.src
"#;
        pg.execute(
            &format!(
                r#"INSERT INTO "{schema}".promotion_specs
  (spec_id, spec_version, target_kind, target_tables, manifest_json, manifest_hash, status)
VALUES ('legacy-disagreed-inactive', 'softprobe.promotion.v1', 'telemetry_columns', 'logs', $1, 'badhash1', 'inactive')"#
            ),
            &[&bad_inactive_yaml],
        )
        .await
        .expect("seed disagreed inactive promotion_specs row");
        open_fresh_workspace_expect_err(&config, &workspace_id, "inconsistent target metadata")
            .await;

        // 6) Codex R4 NEW P1-19: Damaged/unparseable nonempty telemetry `manifest_json` on an
        //    inactive row MUST ALSO fail cold-startup preflight (never silently return 0 columns)!
        pg.execute(
            &format!(
                "DELETE FROM \"{schema}\".promotion_specs WHERE spec_id = 'legacy-disagreed-inactive'"
            ),
            &[],
        )
        .await
        .expect("remove disagreed row");
        let damaged_yaml = "target: {tables: [traces]}\ncolumns: [{name: ingest_provenance}";
        pg.execute(
            &format!(
                r#"INSERT INTO "{schema}".promotion_specs
  (spec_id, spec_version, target_kind, target_tables, manifest_json, manifest_hash, status)
VALUES ('legacy-damaged-inactive', 'softprobe.promotion.v1', 'telemetry_columns', 'traces', $1, 'dmg1', 'inactive')"#
            ),
            &[&damaged_yaml],
        )
        .await
        .expect("seed damaged inactive row");
        open_fresh_workspace_expect_err(&config, &workspace_id, "unparseable manifest_json").await;
    }

    /// Codex P0-02 + P1-06 E2E (BOTH Isolated & Shared modes): Real DuckLake promoted
    /// `record_replay_id` / `record_environment` visibility exclusion (incl. Step 5 BEFORE Step 7
    /// with `custom.env_num="02"` -> `BIGINT 2`), PLUS duplicate `(trace_id, span_id)` physical rows
    /// over real Tempo HTTP `/api/search` (`!=`/`!~`).
    #[tokio::test]
    async fn codex_p0_02_p1_06_e2e_promoted_replay_visibility_and_duplicate_span_id_traceql() {
        for mode in [WorkspaceScopeMode::Isolated, WorkspaceScopeMode::Shared] {
            let suffix = Uuid::new_v4().simple().to_string();
            let mode_tag = match mode {
                WorkspaceScopeMode::Isolated => "iso",
                WorkspaceScopeMode::Shared => "shr",
            };
            let schema = format!("v1_p002_{mode_tag}_{}", &suffix[..8]);
            let temp = TempDir::new().expect("tempdir");
            let config = base_config(&temp, &schema, mode);
            let workspace_id = Uuid::new_v4().to_string();

            let (router, state) = create_router(Arc::new(config.clone()), None)
                .await
                .expect("create router");
            state
                .workspaces
                .provision_scope(ScopeProvisioningRequest {
                    scope_id: workspace_id.clone(),
                    metadata_schema: schema.clone(),
                    data_path: config.ducklake.data_path.clone(),
                })
                .await
                .expect("provision");
            let pg = pg_connect().await;
            match mode {
                WorkspaceScopeMode::Isolated => {
                    ensure_session_summary_tables(&pg, &schema)
                        .await
                        .expect("ensure isolated summary tables");
                }
                WorkspaceScopeMode::Shared => {
                    ensure_shared_session_summary_tables(&pg, &schema)
                        .await
                        .expect("ensure shared summary tables");
                }
            }
            ensure_tag_index_table(&pg, &schema)
                .await
                .expect("ensure tag index");

            // Promote `record_environment` (int64) and `record_replay_id` (string).
            let promo_yaml = r#"
specVersion: softprobe.promotion.v1
target:
  kind: telemetry_columns
  tables: [traces]
columns:
  - name: record_environment
    type: int64
    nullable: true
    source:
      from: attribute
      key: custom.env_num
  - name: record_replay_id
    type: string
    nullable: true
    source:
      from: attribute
      key: custom.rid
"#;
            let mut promo_req = Request::builder()
                .method("POST")
                .uri("/v1/promotions/apply")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({ "manifestYaml": promo_yaml }).to_string(),
                ))
                .unwrap();
            promo_req.extensions_mut().insert(mock_auth(&workspace_id));
            let promo_resp = router
                .clone()
                .oneshot(promo_req)
                .await
                .expect("apply promo");
            assert_eq!(promo_resp.status(), StatusCode::OK);

            let now = Utc::now();
            let now_ns = now.timestamp_nanos_opt().unwrap();

            // Ingest an AuthorizedRecording span with `custom.env_num="02"` (promoted to `BIGINT 2`
            // in Step 5 BEFORE Step 7!) AND one plain visible Observation span.
            let ws = state.workspace_for_id(&workspace_id).await.expect("ws");
            let auth_otlp = json!({
                "resourceSpans": [{
                    "resource": { "attributes": [{ "key": "service.name", "value": { "stringValue": "p002-svc" } }] },
                    "scopeSpans": [{
                        "spans": [{
                            "traceId": "0000000000000000000000000002e001",
                            "spanId": "000000000002e001",
                            "name": "POST /replay-02",
                            "kind": 2,
                            "startTimeUnixNano": now_ns.to_string(),
                            "endTimeUnixNano": (now_ns + 1_000_000).to_string(),
                            "attributes": [
                                { "key": "session.id", "value": { "stringValue": "ses-promoted-02" } },
                                { "key": "custom.env_num", "value": { "stringValue": "02" } },
                                { "key": "promoted.replay.tag", "value": { "stringValue": "must-not-index" } }
                            ]
                        }]
                    }]
                }]
            });
            let auth_req =
                decode_otlp_traces_json(&serde_json::to_vec(&auth_otlp).unwrap()).unwrap();
            let (auth_spans, _) = decode_and_normalize_otlp_traces(
                auth_req,
                &workspace_id,
                None,
                None,
                &[],
                IngestProvenance::AuthorizedRecording,
            )
            .unwrap();
            ws.ingest()
                .add_spans(auth_spans, 256)
                .await
                .expect("add auth span");

            let obs_otlp = json!({
                "resourceSpans": [{
                    "resource": { "attributes": [{ "key": "service.name", "value": { "stringValue": "p002-svc" } }] },
                    "scopeSpans": [{
                        "spans": [{
                            "traceId": "0000000000000000000000000002e002",
                            "spanId": "000000000002e002",
                            "name": "POST /visible",
                            "kind": 2,
                            "startTimeUnixNano": (now_ns + 2_000_000).to_string(),
                            "endTimeUnixNano": (now_ns + 3_000_000).to_string(),
                            "attributes": [
                                { "key": "session.id", "value": { "stringValue": "ses-vis-p002" } },
                                { "key": "http.request.body", "value": { "stringValue": "bar" } }
                            ]
                        }]
                    }]
                }]
            });
            let obs_req = decode_otlp_traces_json(&serde_json::to_vec(&obs_otlp).unwrap()).unwrap();
            let (obs_spans, _) = decode_and_normalize_otlp_traces(
                obs_req,
                &workspace_id,
                None,
                None,
                &[],
                IngestProvenance::Observation,
            )
            .unwrap();
            ws.ingest()
                .add_spans(obs_spans, 256)
                .await
                .expect("add obs span");
            ws.ingest().force_flush_spans().await.expect("flush");

            // Step 5 ran BEFORE Step 7: PG `session_summary_dirty` and `tag_index` MUST exclude `ses-promoted-02`!
            let dirty_sids: Vec<String> = pg
                .query(
                    &format!(
                        "SELECT session_id FROM \"{schema}\".session_summary_dirty ORDER BY session_id"
                    ),
                    &[],
                )
                .await
                .unwrap()
                .into_iter()
                .map(|r| r.get(0))
                .collect();
            assert_eq!(dirty_sids, vec!["ses-vis-p002".to_string()]);
            let reader = TagIndexReader::new(pg_pool(), &schema, &workspace_id);
            let tags = reader.list(200).await.expect("list tags");
            assert!(
                !tags.iter().any(|t| t == "promoted.replay.tag"),
                "tag_index must exclude span hidden by Step 5 promoted record_environment=2 (mode={mode:?})"
            );

            // Also seed direct DuckLake rows with:
            // (a) `record_replay_id = 'r123'` and empty attributes `{}` (MUST be hidden!)
            // (b) `record_environment = 2` and empty attributes `{}` (MUST be hidden!)
            // (c) Duplicate `(trace_id, span_id)` trace `...0002d001`: 1 matching + 1 disabled + 1 policy_suppressed
            // (d) Duplicate `(trace_id, span_id)` trace `...0002d002`: 1 disabled + 1 policy_suppressed (0 matching!)
            let ts_sql = now.format("%Y-%m-%d %H:%M:%S").to_string();
            let (ws_col, ws_val) = match mode {
                WorkspaceScopeMode::Isolated => ("", "".to_string()),
                WorkspaceScopeMode::Shared => ("workspace_id, ", format!("'{workspace_id}', ")),
            };
            {
                let conn = open_attached_warehouse(
                    POSTGRES_DSN,
                    &config.ducklake.data_path,
                    &schema,
                    Some(0),
                );
                conn.execute_batch(&format!(
                    "INSERT INTO traces ({ws_col}session_id, trace_id, span_id, app_id, message_type, timestamp, end_timestamp, attributes, resource_attributes, events, ingest_provenance, record_replay_id, record_environment, http_request_body) VALUES
                     ({ws_val}'ses-direct-rid', '0000000000000000000000000002e003', '000000000002e003', 'p002-svc', 'op', TIMESTAMP_NS '{ts_sql}', TIMESTAMP_NS '{ts_sql}', JSON '{{}}'::VARIANT, JSON '{{}}'::VARIANT, JSON '[]'::VARIANT, 'AUTHORIZED_RECORDING', 'r123', NULL, 'bar'),
                     ({ws_val}'ses-direct-env2', '0000000000000000000000000002e004', '000000000002e004', 'p002-svc', 'op', TIMESTAMP_NS '{ts_sql}', TIMESTAMP_NS '{ts_sql}', JSON '{{}}'::VARIANT, JSON '{{}}'::VARIANT, JSON '[]'::VARIANT, 'AUTHORIZED_RECORDING', NULL, 2, 'bar'),
                     ({ws_val}'ses-dup-mixed', '0000000000000000000000000002d001', '000000000002d001', 'p002-svc', 'op', TIMESTAMP_NS '{ts_sql}', TIMESTAMP_NS '{ts_sql}', JSON '{{}}'::VARIANT, JSON '{{}}'::VARIANT, JSON '[]'::VARIANT, 'OBSERVATION', NULL, NULL, 'bar'),
                     ({ws_val}'ses-dup-mixed', '0000000000000000000000000002d001', '000000000002d001', 'p002-svc', 'op', TIMESTAMP_NS '{ts_sql}', TIMESTAMP_NS '{ts_sql}', JSON '{{\"payload.capture\":\"disabled\"}}'::VARIANT, JSON '{{}}'::VARIANT, JSON '[]'::VARIANT, 'OBSERVATION', NULL, NULL, NULL),
                     ({ws_val}'ses-dup-mixed', '0000000000000000000000000002d001', '000000000002d001', 'p002-svc', 'op', TIMESTAMP_NS '{ts_sql}', TIMESTAMP_NS '{ts_sql}', JSON '{{\"payload.capture\":\"policy_suppressed\"}}'::VARIANT, JSON '{{}}'::VARIANT, JSON '[]'::VARIANT, 'OBSERVATION', NULL, NULL, NULL),
                     ({ws_val}'ses-dup-suppressed', '0000000000000000000000000002d002', '000000000002d002', 'p002-svc', 'op', TIMESTAMP_NS '{ts_sql}', TIMESTAMP_NS '{ts_sql}', JSON '{{\"payload.capture\":\"disabled\"}}'::VARIANT, JSON '{{}}'::VARIANT, JSON '[]'::VARIANT, 'OBSERVATION', NULL, NULL, NULL),
                     ({ws_val}'ses-dup-suppressed', '0000000000000000000000000002d002', '000000000002d002', 'p002-svc', 'op', TIMESTAMP_NS '{ts_sql}', TIMESTAMP_NS '{ts_sql}', JSON '{{\"payload.capture\":\"policy_suppressed\"}}'::VARIANT, JSON '{{}}'::VARIANT, JSON '[]'::VARIANT, 'OBSERVATION', NULL, NULL, NULL);"
                ))
                .expect("seed promoted & duplicate rows");
            }

            // Verify real Tempo HTTP `/api/search` excludes ALL 3 promoted-replay traces AND the
            // suppressed-only duplicate trace on BOTH `!=` and `!~`!
            let start_s = (now - ChronoDuration::minutes(5)).timestamp();
            let end_s = (now + ChronoDuration::minutes(5)).timestamp();
            for raw_q in [
                "{ span.http.request.body != \"foo\" }",
                "{ span.http.request.body !~ \"foo\" }",
            ] {
                let encoded_q = raw_q
                    .replace('{', "%7B")
                    .replace('}', "%7D")
                    .replace(' ', "%20")
                    .replace('"', "%22")
                    .replace('!', "%21")
                    .replace('=', "%3D")
                    .replace('~', "%7E");
                let uri = format!("/api/search?q={encoded_q}&start={start_s}&end={end_s}&limit=50");
                let mut req = Request::builder()
                    .method("GET")
                    .uri(&uri)
                    .body(Body::empty())
                    .unwrap();
                req.extensions_mut().insert(mock_auth(&workspace_id));
                let resp = router.clone().oneshot(req).await.expect("tempo search");
                assert_eq!(resp.status(), StatusCode::OK);
                let body = read_json(resp).await;
                let trace_ids: Vec<&str> = body["traces"]
                    .as_array()
                    .expect("traces")
                    .iter()
                    .filter_map(|t| t["traceID"].as_str())
                    .collect();
                for hidden in [
                    "0000000000000000000000000002e001",
                    "0000000000000000000000000002e003",
                    "0000000000000000000000000002e004",
                    "0000000000000000000000000002d002",
                ] {
                    assert!(
                        !trace_ids.contains(&hidden),
                        "query {raw_q} (mode={mode:?}) leaked hidden/suppressed trace {hidden}: {trace_ids:?}"
                    );
                }
                assert!(trace_ids.contains(&"0000000000000000000000000002e002"));
                assert!(trace_ids.contains(&"0000000000000000000000000002d001"));
            }

            // Also verify `session_summary` lake reducer excludes direct promoted `record_replay_id` and `record_environment=2` rows!
            let maintenance = state
                .workspaces
                .maintenance_engine()
                .await
                .expect("maintenance engine");
            match mode {
                WorkspaceScopeMode::Isolated => {
                    pg.batch_execute(&format!(
                        "INSERT INTO \"{schema}\".session_summary_dirty (session_id, min_ts_ns, max_ts_ns, updated_at, generation) VALUES \
                         ('ses-direct-rid', {now_ns}, {now_ns}, NOW(), 1), \
                         ('ses-direct-env2', {now_ns}, {now_ns}, NOW(), 1) \
                         ON CONFLICT (session_id) DO NOTHING;"
                    ))
                    .await
                    .expect("seed isolated dirty hints");
                }
                WorkspaceScopeMode::Shared => {
                    pg.batch_execute(&format!(
                        "INSERT INTO \"{schema}\".session_summary_dirty (workspace_id, session_id, min_ts_ns, max_ts_ns, updated_at, generation) VALUES \
                         ('{workspace_id}', 'ses-direct-rid', {now_ns}, {now_ns}, NOW(), 1), \
                         ('{workspace_id}', 'ses-direct-env2', {now_ns}, {now_ns}, NOW(), 1) \
                         ON CONFLICT (workspace_id, session_id) DO NOTHING;"
                    ))
                    .await
                    .expect("seed shared dirty hints");
                }
            }
            maintenance
                .reduce_session_summary_for_key(&workspace_id, 100)
                .await
                .expect("reduce session summary");
            let summary_sids: Vec<String> = pg
                .query(
                    &format!(
                        "SELECT session_id FROM \"{schema}\".session_summary ORDER BY session_id"
                    ),
                    &[],
                )
                .await
                .unwrap()
                .into_iter()
                .map(|r| r.get(0))
                .collect();
            assert!(
                !summary_sids
                    .iter()
                    .any(|s| s == "ses-direct-rid" || s == "ses-direct-env2" || s == "ses-promoted-02"),
                "session_summary lake reducer (mode={mode:?}) must exclude promoted record_replay_id & record_environment=2 rows: {summary_sids:?}"
            );
            assert!(summary_sids.iter().any(|s| s == "ses-vis-p002"));

            // R2 P0-02 failure injection: corrupting DuckLake catalog metadata (`ducklake_column`)
            // forces `probe_traces_visibility_columns` to error on BOTH QueryEngine AND the
            // `session_summary` lake reducer — BOTH MUST fail closed (never fall back to default)!
            match mode {
                WorkspaceScopeMode::Isolated => {
                    pg.batch_execute(&format!(
                        "INSERT INTO \"{schema}\".session_summary_dirty (session_id, min_ts_ns, max_ts_ns, updated_at, generation) VALUES \
                         ('ses-probe-fail', {now_ns}, {now_ns}, NOW(), 1) \
                         ON CONFLICT (session_id) DO NOTHING;"
                    ))
                    .await
                    .expect("seed dirty row for probe failure injection");
                }
                WorkspaceScopeMode::Shared => {
                    pg.batch_execute(&format!(
                        "INSERT INTO \"{schema}\".session_summary_dirty (workspace_id, session_id, min_ts_ns, max_ts_ns, updated_at, generation) VALUES \
                         ('{workspace_id}', 'ses-probe-fail', {now_ns}, {now_ns}, NOW(), 1) \
                         ON CONFLICT (workspace_id, session_id) DO NOTHING;"
                    ))
                    .await
                    .expect("seed shared dirty row for probe failure injection");
                }
            }
            pg.execute(
                &format!(
                    r#"ALTER TABLE "{schema}".ducklake_snapshot RENAME TO ducklake_snapshot_broken"#
                ),
                &[],
            )
            .await
            .expect("break ducklake_snapshot to inject probe failure");

            let fail_uri = format!(
                "/api/search?q=%7B%20span.http.request.body%20!%3D%20%22foo%22%20%7D&start={start_s}&end={end_s}&limit=50"
            );
            let mut fail_req = Request::builder()
                .method("GET")
                .uri(&fail_uri)
                .body(Body::empty())
                .unwrap();
            fail_req.extensions_mut().insert(mock_auth(&workspace_id));
            let fail_resp = router.clone().oneshot(fail_req).await.expect("fail search");
            let fail_status = fail_resp.status();
            let fail_bytes = fail_resp
                .into_body()
                .collect()
                .await
                .expect("fail body")
                .to_bytes();
            let fail_body = String::from_utf8_lossy(&fail_bytes);
            assert!(
                !fail_status.is_success()
                    && (fail_body.contains("failed probing traces visibility columns")
                        || fail_body.contains("ducklake_snapshot")),
                "QueryEngine must fail closed when visibility probe errors (mode={mode:?}), got status={fail_status} body={fail_body}"
            );

            let reducer_err = maintenance
                .reduce_session_summary_for_key(&workspace_id, 100)
                .await
                .expect_err(
                    "session_summary reducer must fail closed when visibility probe errors",
                );
            assert!(
                format!("{reducer_err:#}").contains("probe traces visibility columns")
                    || format!("{reducer_err:#}").contains("ducklake_snapshot"),
                "unexpected reducer probe-failure error (mode={mode:?}): {reducer_err:#}"
            );

            pg.execute(
                &format!(
                    r#"ALTER TABLE "{schema}".ducklake_snapshot_broken RENAME TO ducklake_snapshot"#
                ),
                &[],
            )
            .await
            .expect("restore ducklake_snapshot");
        }
    }

    /// Codex P1-01 + P1-11: REAL failed DuckLake storage commit (0 PG writes + non-poisoned
    /// 1,024-session dirty quota & tag throttle on immediately following late-session commit)
    /// AND REAL concurrent `session_summary` reducer running while a DuckLake commit is actively
    /// blocked in flight on Postgres `ducklake_snapshot`!
    #[tokio::test]
    async fn codex_p1_01_p1_11_real_failed_storage_commit_and_concurrent_inflight_reducer() {
        let suffix = Uuid::new_v4().simple().to_string();
        let schema = format!("v1_p111_{}", &suffix[..8]);
        let temp = TempDir::new().expect("tempdir");
        let mut config = base_config(&temp, &schema, WorkspaceScopeMode::Isolated);
        config.ingest.flush_interval_seconds = 60;
        let workspace_id = Uuid::new_v4().to_string();

        let (_router, state) = create_router(Arc::new(config.clone()), None)
            .await
            .expect("create router");
        state
            .workspaces
            .provision_scope(ScopeProvisioningRequest {
                scope_id: workspace_id.clone(),
                metadata_schema: schema.clone(),
                data_path: config.ducklake.data_path.clone(),
            })
            .await
            .expect("provision");
        let pg = pg_connect().await;
        ensure_session_summary_tables(&pg, &schema)
            .await
            .expect("ensure summary tables");
        ensure_tag_index_table(&pg, &schema)
            .await
            .expect("ensure tag index");

        let ws = state.workspace_for_id(&workspace_id).await.expect("ws");
        let now = Utc::now();
        let now_ns = now.timestamp_nanos_opt().unwrap();

        // Bootstrap clean v1 catalog by committing 1 seed span so `traces` table & warehouse dirs exist.
        {
            let seed_otlp = json!({
                "resourceSpans": [{
                    "resource": { "attributes": [{ "key": "service.name", "value": { "stringValue": "p111-svc" } }] },
                    "scopeSpans": [{
                        "spans": [{
                            "traceId": "99999999999999999999999999990000",
                            "spanId": "9999999999990000",
                            "name": "GET /bootstrap",
                            "kind": 2,
                            "startTimeUnixNano": now_ns.to_string(),
                            "endTimeUnixNano": (now_ns + 1_000_000).to_string(),
                            "attributes": [{ "key": "session.id", "value": { "stringValue": "ses-bootstrap" } }]
                        }]
                    }]
                }]
            });
            let req = decode_otlp_traces_json(&serde_json::to_vec(&seed_otlp).unwrap()).unwrap();
            let (spans, _) = decode_and_normalize_otlp_traces(
                req,
                &workspace_id,
                None,
                None,
                &[],
                IngestProvenance::Observation,
            )
            .unwrap();
            ws.ingest().add_spans(spans, 256).await.unwrap();
            ws.ingest()
                .force_flush_spans()
                .await
                .expect("bootstrap flush");
            // Clear PG derived tables so Part A assertions start from exact 0.
            pg.batch_execute(&format!(
                "TRUNCATE \"{schema}\".session_summary_dirty, \"{schema}\".tag_index, \"{schema}\".tag_value_index;"
            ))
            .await
            .expect("truncate derived tables");
        }

        // === Part A: REAL failed DuckLake catalog-registration commit AFTER Parquet upload ===
        // Inject a Postgres BEFORE INSERT trigger on `ducklake_data_file` so Parquet upload
        // succeeds and catalog registration fails inside the PG transaction (R2 P1-11)!
        // Pass explicit `agent_id = Some("agent-quota-real")` on BOTH failed & recovery batches!
        pg.batch_execute(&format!(
            r#"CREATE OR REPLACE FUNCTION "{schema}".fail_catalog_register() RETURNS trigger AS $$
BEGIN
    RAISE EXCEPTION 'injected_catalog_commit_failure';
END;
$$ LANGUAGE plpgsql;
CREATE TRIGGER trg_fail_catalog_register
    BEFORE INSERT ON "{schema}".ducklake_data_file
    FOR EACH ROW EXECUTE FUNCTION "{schema}".fail_catalog_register();"#
        ))
        .await
        .expect("install catalog-registration commit failure trigger");

        let failed_spans_json: Vec<Value> = (0..1024)
            .map(|i| {
                json!({
                    "traceId": format!("8888888888888888888888888888{i:04x}"),
                    "spanId": format!("888888888888{i:04x}"),
                    "name": "POST /fail-quota",
                    "kind": 2,
                    "startTimeUnixNano": (now_ns + 10_000_000 + i as i64 * 1000).to_string(),
                    "endTimeUnixNano": (now_ns + 10_000_500 + i as i64 * 1000).to_string(),
                    "attributes": [
                        { "key": "session.id", "value": { "stringValue": format!("ses-fail-quota-{i:04}") } },
                        { "key": "sp.agent.name", "value": { "stringValue": "agent-quota-real" } },
                        { "key": "custom.never_committed", "value": { "stringValue": "nope" } }
                    ]
                })
            })
            .collect();
        let fail_otlp = json!({
            "resourceSpans": [{
                "resource": { "attributes": [{ "key": "service.name", "value": { "stringValue": "p111-svc" } }] },
                "scopeSpans": [{ "spans": failed_spans_json }]
            }]
        });
        let fail_req = decode_otlp_traces_json(&serde_json::to_vec(&fail_otlp).unwrap()).unwrap();
        let (fail_spans, _) = decode_and_normalize_otlp_traces(
            fail_req,
            &workspace_id,
            Some("agent-quota-real".to_string()),
            Some("agent-quota-real".to_string()),
            &[],
            IngestProvenance::Observation,
        )
        .unwrap();
        ws.ingest().add_spans(fail_spans, 64_000).await.unwrap();

        let flush_err = ws.ingest().force_flush_spans().await;
        pg.execute(
            &format!(r#"DROP TRIGGER trg_fail_catalog_register ON "{schema}".ducklake_data_file"#),
            &[],
        )
        .await
        .expect("drop catalog-registration trigger");
        let err_obj = flush_err.expect_err("real catalog-registration commit must fail");
        let err_msg = format!("{err_obj:#}");
        let err_dbg = format!("{err_obj:?}");
        assert!(
            (err_msg.contains("direct catalog atomic commit CTE")
                || err_msg.contains("insert_data_file"))
                && err_dbg.contains("injected_catalog_commit_failure"),
            "expected failure specifically at PG catalog registration after Parquet upload, got display={err_msg} debug={err_dbg}"
        );

        // Verify 0 rows published to PG `session_summary_dirty`, `tag_index`, `tag_value_index`!
        for tbl in ["session_summary_dirty", "tag_index", "tag_value_index"] {
            let cnt: i64 = pg
                .query_one(
                    &format!("SELECT count(*)::bigint FROM \"{schema}\".{tbl}"),
                    &[],
                )
                .await
                .unwrap()
                .get(0);
            assert_eq!(
                cnt, 0,
                "real failed catalog commit must publish 0 rows to {tbl}"
            );
        }

        // Immediately commit a NEW late visible session (48h ago!) for the EXACT SAME explicit
        // `agent_id = Some("agent-quota-real")` & tag!
        let late_ns = (now - ChronoDuration::hours(48))
            .timestamp_nanos_opt()
            .unwrap();
        let late_otlp = json!({
            "resourceSpans": [{
                "resource": { "attributes": [{ "key": "service.name", "value": { "stringValue": "p111-svc" } }] },
                "scopeSpans": [{
                    "spans": [{
                        "traceId": "99999999999999999999999999994800",
                        "spanId": "9999999999994800",
                        "name": "POST /late-recovered",
                        "kind": 2,
                        "startTimeUnixNano": late_ns.to_string(),
                        "endTimeUnixNano": (late_ns + 1_000_000).to_string(),
                        "attributes": [
                            { "key": "session.id", "value": { "stringValue": "ses-late-after-fail" } },
                            { "key": "sp.agent.name", "value": { "stringValue": "agent-quota-real" } },
                            { "key": "custom.never_committed", "value": { "stringValue": "committed-now" } }
                        ]
                    }]
                }]
            }]
        });
        let late_req = decode_otlp_traces_json(&serde_json::to_vec(&late_otlp).unwrap()).unwrap();
        let (late_spans, _) = decode_and_normalize_otlp_traces(
            late_req,
            &workspace_id,
            Some("agent-quota-real".to_string()),
            Some("agent-quota-real".to_string()),
            &[],
            IngestProvenance::Observation,
        )
        .unwrap();
        ws.ingest().add_spans(late_spans, 256).await.unwrap();
        ws.ingest()
            .force_flush_spans()
            .await
            .expect("recovery commit must succeed");

        let dirty_late: i64 = pg
            .query_one(
                &format!("SELECT count(*)::bigint FROM \"{schema}\".session_summary_dirty WHERE session_id = 'ses-late-after-fail'"),
                &[],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(
            dirty_late, 1,
            "1,024 failed sessions for explicit agent-quota-real must NOT poison rolling quota"
        );
        let reader = TagIndexReader::new(pg_pool(), &schema, &workspace_id);
        let tags = reader.list(100).await.expect("list tags");
        assert!(
            tags.iter().any(|t| t == "custom.never_committed"),
            "failed commit must NOT poison TagFlushThrottle for subsequent commit"
        );

        let maintenance = state
            .workspaces
            .maintenance_engine()
            .await
            .expect("maintenance engine");
        let reduced_late = maintenance
            .reduce_session_summary_for_key(&workspace_id, 100)
            .await
            .expect("reduce late session");
        assert!(reduced_late >= 1);
        let late_summary_cnt: i64 = pg
            .query_one(
                &format!("SELECT count(*)::bigint FROM \"{schema}\".session_summary WHERE session_id = 'ses-late-after-fail'"),
                &[],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(
            late_summary_cnt, 1,
            "late 48h session must materialize into session_summary"
        );

        // Positive quota-exhaustion control (R2 P1-11): committing 1,024 distinct sessions for
        // explicit `agent_id = Some("agent-quota-control")` DOES exhaust the rolling quota so the
        // 1,025th committed session is dropped by the limiter — proving the test genuinely engages
        // the per-agent quota!
        let ctrl_spans_json: Vec<Value> = (0..1024)
            .map(|i| {
                json!({
                    "traceId": format!("7777777777777777777777777777{i:04x}"),
                    "spanId": format!("777777777777{i:04x}"),
                    "name": "POST /ctrl-quota",
                    "kind": 2,
                    "startTimeUnixNano": (now_ns + 20_000_000 + i as i64 * 1000).to_string(),
                    "endTimeUnixNano": (now_ns + 20_000_500 + i as i64 * 1000).to_string(),
                    "attributes": [
                        { "key": "session.id", "value": { "stringValue": format!("ses-ctrl-quota-{i:04}") } }
                    ]
                })
            })
            .collect();
        let ctrl_otlp = json!({
            "resourceSpans": [{
                "resource": { "attributes": [{ "key": "service.name", "value": { "stringValue": "p111-svc" } }] },
                "scopeSpans": [{ "spans": ctrl_spans_json }]
            }]
        });
        let ctrl_req = decode_otlp_traces_json(&serde_json::to_vec(&ctrl_otlp).unwrap()).unwrap();
        let (ctrl_spans, _) = decode_and_normalize_otlp_traces(
            ctrl_req,
            &workspace_id,
            Some("agent-quota-control".to_string()),
            Some("agent-quota-control".to_string()),
            &[],
            IngestProvenance::Observation,
        )
        .unwrap();
        ws.ingest().add_spans(ctrl_spans, 64_000).await.unwrap();
        ws.ingest()
            .force_flush_spans()
            .await
            .expect("commit 1,024 control sessions");

        let overflow_otlp = json!({
            "resourceSpans": [{
                "resource": { "attributes": [{ "key": "service.name", "value": { "stringValue": "p111-svc" } }] },
                "scopeSpans": [{
                    "spans": [{
                        "traceId": "7777777777777777777777777777ffff",
                        "spanId": "777777777777ffff",
                        "name": "POST /ctrl-overflow",
                        "kind": 2,
                        "startTimeUnixNano": (now_ns + 30_000_000).to_string(),
                        "endTimeUnixNano": (now_ns + 30_001_000).to_string(),
                        "attributes": [
                            { "key": "session.id", "value": { "stringValue": "ses-ctrl-overflow-1025" } }
                        ]
                    }]
                }]
            }]
        });
        let overflow_req =
            decode_otlp_traces_json(&serde_json::to_vec(&overflow_otlp).unwrap()).unwrap();
        let (overflow_spans, _) = decode_and_normalize_otlp_traces(
            overflow_req,
            &workspace_id,
            Some("agent-quota-control".to_string()),
            Some("agent-quota-control".to_string()),
            &[],
            IngestProvenance::Observation,
        )
        .unwrap();
        ws.ingest().add_spans(overflow_spans, 256).await.unwrap();
        ws.ingest()
            .force_flush_spans()
            .await
            .expect("commit 1,025th control session");
        let overflow_dirty: i64 = pg
            .query_one(
                &format!("SELECT count(*)::bigint FROM \"{schema}\".session_summary_dirty WHERE session_id = 'ses-ctrl-overflow-1025'"),
                &[],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(
            overflow_dirty, 0,
            "positive control: 1,025th committed session for agent-quota-control MUST be rejected by rolling quota"
        );
        pg.execute(
            &format!("DELETE FROM \"{schema}\".session_summary_dirty"),
            &[],
        )
        .await
        .expect("clear control dirty rows");

        // === Part B: REAL concurrent reducer while a DuckLake commit is actively IN FLIGHT ===
        let inflight_otlp = json!({
            "resourceSpans": [{
                "resource": { "attributes": [{ "key": "service.name", "value": { "stringValue": "p111-svc" } }] },
                "scopeSpans": [{
                    "spans": [{
                        "traceId": "9999999999999999999999999999ffff",
                        "spanId": "999999999999ffff",
                        "name": "POST /inflight",
                        "kind": 2,
                        "startTimeUnixNano": (now_ns + 50_000_000).to_string(),
                        "endTimeUnixNano": (now_ns + 51_000_000).to_string(),
                        "attributes": [
                            { "key": "session.id", "value": { "stringValue": "ses-inflight-real" } }
                        ]
                    }]
                }]
            }]
        });
        let inflight_req =
            decode_otlp_traces_json(&serde_json::to_vec(&inflight_otlp).unwrap()).unwrap();
        let (inflight_spans, _) = decode_and_normalize_otlp_traces(
            inflight_req,
            &workspace_id,
            None,
            None,
            &[],
            IngestProvenance::Observation,
        )
        .unwrap();
        ws.ingest().add_spans(inflight_spans, 256).await.unwrap();

        // Block DuckLake's real catalog snapshot commit inside Postgres and record exact locker PID!
        let pg_locker = pg_connect().await;
        let locker_pid: i32 = pg_locker
            .query_one("SELECT pg_backend_pid()", &[])
            .await
            .expect("locker pid")
            .get(0);
        pg_locker
            .batch_execute(&format!(
                "BEGIN; LOCK TABLE \"{schema}\".ducklake_snapshot IN ACCESS EXCLUSIVE MODE;"
            ))
            .await
            .expect("acquire ACCESS EXCLUSIVE lock on ducklake_snapshot");

        let ws_for_flush = Arc::clone(&ws);
        let flush_handle =
            tokio::spawn(async move { ws_for_flush.ingest().force_flush_spans().await });

        // Wait until `pg_stat_activity` proves a real DuckLake commit backend is blocked
        // SPECIFICALLY by our `locker_pid` on THIS test's schema!
        let mut observed_blocked = false;
        let schema_pattern = format!("%{schema}%");
        for _ in 0..100 {
            let blocked_cnt: i64 = pg
                .query_one(
                    "SELECT count(*)::bigint FROM pg_stat_activity \
                     WHERE wait_event_type = 'Lock' \
                       AND $1 = ANY(pg_blocking_pids(pid)) \
                       AND query ILIKE $2",
                    &[&locker_pid, &schema_pattern],
                )
                .await
                .unwrap()
                .get(0);
            if blocked_cnt > 0 {
                observed_blocked = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        assert!(
            observed_blocked,
            "expected real DuckLake commit to be blocked specifically by locker_pid={locker_pid} on schema {schema}"
        );

        // Run the reducer CONCURRENTLY while the real DuckLake commit is actively in flight!
        let concurrent_reduced = maintenance
            .reduce_session_summary_for_key(&workspace_id, 100)
            .await
            .expect("concurrent reducer while commit in flight");
        assert_eq!(
            concurrent_reduced, 0,
            "reducer running concurrently during an in-flight DuckLake commit must claim 0 dirty rows"
        );
        let inflight_dirty: i64 = pg
            .query_one(
                &format!("SELECT count(*)::bigint FROM \"{schema}\".session_summary_dirty WHERE session_id = 'ses-inflight-real'"),
                &[],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(
            inflight_dirty, 0,
            "in-flight uncommitted DuckLake flush must publish 0 dirty hints"
        );

        // Release the PG lock so the real in-flight DuckLake commit completes!
        pg_locker
            .batch_execute("COMMIT;")
            .await
            .expect("release lock");
        flush_handle
            .await
            .expect("join flush task")
            .expect("in-flight commit must complete cleanly after lock release");

        // Now the post-commit dirty hint is published and reducer materializes the session accurately!
        let after_reduced = maintenance
            .reduce_session_summary_for_key(&workspace_id, 100)
            .await
            .expect("post-commit reduce");
        assert!(after_reduced >= 1);
        let inflight_summary: i64 = pg
            .query_one(
                &format!("SELECT count(*)::bigint FROM \"{schema}\".session_summary WHERE session_id = 'ses-inflight-real'"),
                &[],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(
            inflight_summary, 1,
            "session must materialize cleanly once in-flight commit succeeds"
        );
    }

    /// Codex R2 NEW P0-04 E2E: Suppressed AuthorizedRecording rows (BOTH dedicated-attribute
    /// `sp_target_req`/`sp_target_resp` AND direct-Event `http.request` forms) MUST NEVER expose
    /// Target bytes through real Tempo `/api/traces/{id}` or `/v1/traces/{id}` observation detail
    /// responses, while keeping raw stored recording bytes 100% lossless in DuckLake for Backend.
    #[tokio::test]
    async fn codex_r2_p0_04_e2e_suppressed_authorized_targets_scrubbed_on_all_observation_details()
    {
        let suffix = Uuid::new_v4().simple().to_string();
        let schema = format!("v1_r2p04_{}", &suffix[..8]);
        let temp = TempDir::new().expect("tempdir");
        let config = base_config(&temp, &schema, WorkspaceScopeMode::Isolated);
        let workspace_id = Uuid::new_v4().to_string();

        let (router, state) = create_router(Arc::new(config.clone()), None)
            .await
            .expect("create router");
        state
            .workspaces
            .provision_scope(ScopeProvisioningRequest {
                scope_id: workspace_id.clone(),
                metadata_schema: schema.clone(),
                data_path: config.ducklake.data_path.clone(),
            })
            .await
            .expect("provision");

        let now = Utc::now();
        let now_ns = now.timestamp_nanos_opt().unwrap();
        let ws = state.workspace_for_id(&workspace_id).await.expect("ws");

        let trace_ded = "0000000000000000000000000004d001";
        let trace_ev = "0000000000000000000000000004e001";
        let trace_dup_res = "0000000000000000000000000004f001";
        let trace_rpc_only = "0000000000000000000000000004f101";
        let trace_p1_23 = "0000000000000000000000000004f201";
        let trace_r8_p1_23 = "0000000000000000000000000004f301";
        let otlp = json!({
            "resourceSpans": [
                {
                    "resource": { "attributes": [{ "key": "service.name", "value": { "stringValue": "p04-rec-svc" } }] },
                    "scopeSpans": [{
                        "spans": [
                            {
                                "traceId": trace_ded,
                                "spanId": "000000000004d001",
                                "name": "POST /dedicated-rec",
                                "kind": 2,
                                "startTimeUnixNano": now_ns.to_string(),
                                "endTimeUnixNano": (now_ns + 1_000_000).to_string(),
                                "attributes": [
                                    { "key": "session.id", "value": { "stringValue": "ses-p04-ded" } },
                                    { "key": "payload.capture", "value": { "stringValue": "policy_suppressed" } },
                                    { "key": "sp_target_req", "value": { "stringValue": "SECRET_DEDICATED_REQ" } },
                                    { "key": "sp_target_resp", "value": { "stringValue": "SECRET_DEDICATED_RESP" } }
                                ]
                            },
                            {
                                "traceId": trace_ev,
                                "spanId": "000000000004e001",
                                "name": "POST /event-rec",
                                "kind": 2,
                                "startTimeUnixNano": (now_ns + 2_000_000).to_string(),
                                "endTimeUnixNano": (now_ns + 3_000_000).to_string(),
                                "attributes": [
                                    { "key": "session.id", "value": { "stringValue": "ses-p04-ev" } },
                                    { "key": "payload.capture", "value": { "stringValue": "policy_suppressed" } }
                                ],
                                "events": [
                                    {
                                        "name": "http.request",
                                        "timeUnixNano": (now_ns + 2_100_000).to_string(),
                                        "attributes": [
                                            { "key": "http.request.body", "value": { "stringValue": "SECRET_EVENT_REQ" } }
                                        ]
                                    },
                                    {
                                        "name": "http.response",
                                        "timeUnixNano": (now_ns + 2_200_000).to_string(),
                                        "attributes": [
                                            { "key": "http.response.body", "value": { "stringValue": "SECRET_EVENT_RESP" } }
                                        ]
                                    }
                                ]
                            }
                        ]
                    }]
                },
                {
                    // Codex R3/R4 P0-04: Duplicate same-side Events (`http.request` #1 carries
                    // `payload.omitted_reason`, `http.request` #2 carries `SECRET_DUP_EVENT_REQ`),
                    // Resource-level `sp_target_req` + `db.statement`, AND Scope/Link Targets!
                    "resource": {
                        "attributes": [
                            { "key": "service.name", "value": { "stringValue": "p04-dup-res-svc" } },
                            { "key": "sp_target_req", "value": { "stringValue": "SECRET_RESOURCE_TARGET_REQ" } },
                            { "key": "db.statement", "value": { "stringValue": "SECRET_RESOURCE_DB_STMT" } }
                        ]
                    },
                    "scopeSpans": [{
                        "scope": {
                            "name": "p04-scope",
                            "attributes": [
                                { "key": "sp_target_req", "value": { "stringValue": "SECRET_SCOPE_TARGET_REQ" } }
                            ]
                        },
                        "spans": [{
                            "traceId": trace_dup_res,
                            "spanId": "000000000004f001",
                            "name": "POST /dup-and-res-rec",
                            "kind": 2,
                            "startTimeUnixNano": (now_ns + 4_000_000).to_string(),
                            "endTimeUnixNano": (now_ns + 5_000_000).to_string(),
                            "attributes": [
                                { "key": "session.id", "value": { "stringValue": "ses-p04-dup" } }
                            ],
                            "links": [{
                                "traceId": trace_ded,
                                "spanId": "000000000004d001",
                                "attributes": [
                                    { "key": "sp_target_req", "value": { "stringValue": "SECRET_LINK_TARGET_REQ" } }
                                ]
                            }],
                            "events": [
                                {
                                    "name": "http.request",
                                    "timeUnixNano": (now_ns + 4_100_000).to_string(),
                                    "attributes": [
                                        { "key": "payload.omitted_reason", "value": { "stringValue": "policy_suppressed" } }
                                    ]
                                },
                                {
                                    "name": "http.request",
                                    "timeUnixNano": (now_ns + 4_200_000).to_string(),
                                    "attributes": [
                                        { "key": "http.request.body", "value": { "stringValue": "SECRET_DUP_EVENT_REQ" } }
                                    ]
                                },
                                {
                                    "name": "db.query",
                                    "timeUnixNano": (now_ns + 4_300_000).to_string(),
                                    "attributes": [
                                        { "key": "payload.omitted_reason", "value": { "stringValue": "policy_suppressed" } }
                                    ]
                                },
                                {
                                    "name": "diagnostic",
                                    "timeUnixNano": (now_ns + 4_400_000).to_string(),
                                    "attributes": [
                                        { "key": "http.request.body", "value": { "stringValue": "SECRET_DIAG_EVENT_REQ" } },
                                        { "key": "__softprobe.omitted.http_req_body", "value": { "stringValue": "true" } }
                                    ]
                                }
                            ]
                        }]
                    }]
                },
                {
                    // Codex R6 P0-07: RPC-only omitted span with Resource Target + visible HTTP Resource body!
                    "resource": {
                        "attributes": [
                            { "key": "service.name", "value": { "stringValue": "p07-rpc-only-svc" } },
                            { "key": "sp_target_req", "value": { "stringValue": "SECRET_RPC_ONLY_TARGET_REQ" } },
                            { "key": "sp_target_resp", "value": { "stringValue": "SECRET_RPC_ONLY_TARGET_RESP" } },
                            { "key": "http.request.body", "value": { "stringValue": "VISIBLE_HTTP_ON_RPC_OMIT" } }
                        ]
                    },
                    "scopeSpans": [{
                        "scope": { "name": "p07-rpc-scope" },
                        "spans": [{
                            "traceId": trace_rpc_only,
                            "spanId": "000000000004f101",
                            "name": "RPC /secret-call",
                            "kind": 2,
                            "startTimeUnixNano": (now_ns + 6_000_000).to_string(),
                            "endTimeUnixNano": (now_ns + 7_000_000).to_string(),
                            "attributes": [
                                { "key": "session.id", "value": { "stringValue": "ses-p07-rpc" } }
                            ],
                            "events": [
                                {
                                    "name": "rpc.request",
                                    "timeUnixNano": (now_ns + 6_100_000).to_string(),
                                    "attributes": [
                                        { "key": "payload.omitted_reason", "value": { "stringValue": "policy_suppressed" } }
                                    ]
                                },
                                {
                                    "name": "rpc.response",
                                    "timeUnixNano": (now_ns + 6_200_000).to_string(),
                                    "attributes": [
                                        { "key": "payload.omitted_reason", "value": { "stringValue": "policy_suppressed" } }
                                    ]
                                }
                            ]
                        }]
                    }]
                },
                {
                    // Codex R6 P1-23: Same-trace two-span negative-regex parity (Span A has Resource
                    // `http.request.body = "X"`, Span B has NO Resource `http.request.body`).
                    "resource": {
                        "attributes": [
                            { "key": "service.name", "value": { "stringValue": "p123-svc" } },
                            { "key": "http.request.body", "value": { "stringValue": "X" } }
                        ]
                    },
                    "scopeSpans": [{
                        "spans": [{
                            "traceId": trace_p1_23,
                            "spanId": "000000000004f201",
                            "name": "GET /with-res-body",
                            "kind": 2,
                            "status": { "code": 1 },
                            "startTimeUnixNano": (now_ns + 8_000_000).to_string(),
                            "endTimeUnixNano": (now_ns + 9_000_000).to_string(),
                            "attributes": [
                                { "key": "session.id", "value": { "stringValue": "ses-p123" } }
                            ]
                        }]
                    }]
                },
                {
                    "resource": {
                        "attributes": [
                            { "key": "service.name", "value": { "stringValue": "p123-svc" } }
                        ]
                    },
                    "scopeSpans": [{
                        "spans": [{
                            "traceId": trace_p1_23,
                            "spanId": "000000000004f202",
                            "parentSpanId": "000000000004f201",
                            "name": "GET /missing-res-body",
                            "kind": 2,
                            "startTimeUnixNano": (now_ns + 8_200_000).to_string(),
                            "endTimeUnixNano": (now_ns + 8_800_000).to_string(),
                            "attributes": [
                                { "key": "session.id", "value": { "stringValue": "ses-p123" } }
                            ]
                        }]
                    }]
                },
                {
                    // Codex R8 P1-23: Same-trace three-span live HTTP parity covering mixed-case
                    // `"Error"` status attribute, conflicting non-numeric `"unknown"` status
                    // attribute, and promoted `resource.agent.name` -> `resource.gen_ai.agent.name`.
                    "resource": {
                        "attributes": [
                            { "key": "service.name", "value": { "stringValue": "r8-p123-svc" } },
                            { "key": "agent.name", "value": { "stringValue": "travel-bot" } }
                        ]
                    },
                    "scopeSpans": [{
                        "spans": [{
                            "traceId": trace_r8_p1_23,
                            "spanId": "000000000004f301",
                            "name": "GET /ok-with-agent",
                            "kind": 2,
                            "status": { "code": 1 },
                            "startTimeUnixNano": (now_ns + 10_000_000).to_string(),
                            "endTimeUnixNano": (now_ns + 11_000_000).to_string(),
                            "attributes": [
                                { "key": "session.id", "value": { "stringValue": "ses-r8-p123" } }
                            ]
                        }]
                    }]
                },
                {
                    "resource": {
                        "attributes": [
                            { "key": "service.name", "value": { "stringValue": "r8-p123-svc" } }
                        ]
                    },
                    "scopeSpans": [{
                        "spans": [
                            {
                                "traceId": trace_r8_p1_23,
                                "spanId": "000000000004f302",
                                "parentSpanId": "000000000004f301",
                                "name": "GET /mixed-case-error",
                                "kind": 2,
                                "startTimeUnixNano": (now_ns + 10_100_000).to_string(),
                                "endTimeUnixNano": (now_ns + 10_400_000).to_string(),
                                "attributes": [
                                    { "key": "session.id", "value": { "stringValue": "ses-r8-p123" } },
                                    { "key": "status", "value": { "stringValue": "OK" } },
                                    { "key": "status_code", "value": { "stringValue": "Error" } }
                                ]
                            },
                            {
                                "traceId": trace_r8_p1_23,
                                "spanId": "000000000004f303",
                                "parentSpanId": "000000000004f301",
                                "name": "GET /unknown-status",
                                "kind": 2,
                                "startTimeUnixNano": (now_ns + 10_500_000).to_string(),
                                "endTimeUnixNano": (now_ns + 10_800_000).to_string(),
                                "attributes": [
                                    { "key": "session.id", "value": { "stringValue": "ses-r8-p123" } },
                                    { "key": "status", "value": { "stringValue": "ERROR" } },
                                    { "key": "status_code", "value": { "stringValue": "unknown" } }
                                ]
                            }
                        ]
                    }]
                }
            ]
        });
        let req = decode_otlp_traces_json(&serde_json::to_vec(&otlp).unwrap()).unwrap();
        let (spans, _) = decode_and_normalize_otlp_traces(
            req,
            &workspace_id,
            None,
            None,
            &[],
            IngestProvenance::AuthorizedRecording,
        )
        .unwrap();
        ws.ingest().add_spans(spans, 256).await.unwrap();
        ws.ingest().force_flush_spans().await.expect("flush");

        let start_s = (now - ChronoDuration::minutes(5)).timestamp();
        let end_s = (now + ChronoDuration::minutes(5)).timestamp();
        let from_iso = (now - ChronoDuration::minutes(5)).to_rfc3339();
        let to_iso = (now + ChronoDuration::minutes(5)).to_rfc3339();

        for (trace_id, session_id) in [
            (trace_ded, "ses-p04-ded"),
            (trace_ev, "ses-p04-ev"),
            (trace_dup_res, "ses-p04-dup"),
        ] {
            let mut tempo_req = Request::builder()
                .method("GET")
                .uri(format!(
                    "/api/traces/{trace_id}?start={start_s}&end={end_s}"
                ))
                .body(Body::empty())
                .unwrap();
            tempo_req.extensions_mut().insert(mock_auth(&workspace_id));
            let tempo_resp = router
                .clone()
                .oneshot(tempo_req)
                .await
                .expect("tempo detail");
            assert_eq!(tempo_resp.status(), StatusCode::OK);
            let tempo_body = read_json(tempo_resp).await.to_string();
            assert!(
                !tempo_body.contains("SECRET_") && !tempo_body.contains("__softprobe.omitted"),
                "Tempo /api/traces/{trace_id} leaked suppressed Target or internal flag: {tempo_body}"
            );

            let mut api_req = Request::builder()
                .method("GET")
                .uri(format!(
                    "/v1/traces/{trace_id}?from={}&to={}",
                    from_iso.replace('+', "%2B"),
                    to_iso.replace('+', "%2B")
                ))
                .body(Body::empty())
                .unwrap();
            api_req.extensions_mut().insert(mock_auth(&workspace_id));
            let api_resp = router
                .clone()
                .oneshot(api_req)
                .await
                .expect("v1 trace detail");
            assert_eq!(api_resp.status(), StatusCode::OK);
            let api_body = read_json(api_resp).await.to_string();
            assert!(
                !api_body.contains("SECRET_") && !api_body.contains("__softprobe.omitted"),
                "/v1/traces/{trace_id} leaked suppressed Target or internal flag: {api_body}"
            );

            let mut ses_req = Request::builder()
                .method("GET")
                .uri(format!(
                    "/v1/sessions/{session_id}?from={}&to={}",
                    from_iso.replace('+', "%2B"),
                    to_iso.replace('+', "%2B")
                ))
                .body(Body::empty())
                .unwrap();
            ses_req.extensions_mut().insert(mock_auth(&workspace_id));
            let ses_resp = router
                .clone()
                .oneshot(ses_req)
                .await
                .expect("v1 session detail");
            assert_eq!(ses_resp.status(), StatusCode::OK);
            let ses_body = read_json(ses_resp).await.to_string();
            assert!(
                !ses_body.contains("SECRET_") && !ses_body.contains("__softprobe.omitted"),
                "/v1/sessions/{session_id} leaked suppressed Target or internal flag: {ses_body}"
            );
        }

        // Codex R4/R5 P0-07 + P1-21 E2E: Real Tempo `/api/search` MUST return 0 matches on
        // positive/negative HTTP request-body predicates, Resource-scoped predicates, AND mixed
        // Resource/Span `OR` selectors for `trace_dup_res` — with ZERO `events` scans!
        for raw_q in [
            r#"{ span.http.request.body = "SECRET_DUP_EVENT_REQ" }"#,
            r#"{ span.http.request.body != "other" }"#,
            r#"{ resource.sp_target_req = "SECRET_RESOURCE_TARGET_REQ" || span.http.request.body = "absent" }"#,
            r#"{ resource.db.statement = "SECRET_RESOURCE_DB_STMT" }"#,
        ] {
            let encoded_q = raw_q
                .replace('{', "%7B")
                .replace('}', "%7D")
                .replace(' ', "%20")
                .replace('"', "%22")
                .replace('!', "%21")
                .replace('=', "%3D")
                .replace('|', "%7C");
            let mut search_req = Request::builder()
                .method("GET")
                .uri(format!(
                    "/api/search?q={encoded_q}&start={start_s}&end={end_s}&limit=50"
                ))
                .body(Body::empty())
                .unwrap();
            search_req.extensions_mut().insert(mock_auth(&workspace_id));
            let search_resp = router
                .clone()
                .oneshot(search_req)
                .await
                .expect("tempo search p07");
            assert_eq!(search_resp.status(), StatusCode::OK);
            let search_body = read_json(search_resp).await;
            let matched_ids: Vec<&str> = search_body["traces"]
                .as_array()
                .expect("traces")
                .iter()
                .filter_map(|t| t["traceID"].as_str())
                .collect();
            assert!(
                !matched_ids.contains(&trace_dup_res),
                "Tempo /api/search {raw_q} matched Event-level omitted recording trace {trace_dup_res}: {matched_ids:?}"
            );
        }

        // Codex R6/R7 P0-07 + P2-06 E2E: RPC-only omitted `trace_rpc_only` MUST NOT match ANY of
        // the 16 mixed Target selectors ({Request, Response} × {Summary, Full} × {=, !=, =~, !~}),
        // while independent Resource HTTP body stays visible!
        let encode_traceql = |raw_q: &str| {
            raw_q
                .replace('{', "%7B")
                .replace('}', "%7D")
                .replace('(', "%28")
                .replace(')', "%29")
                .replace(' ', "%20")
                .replace('"', "%22")
                .replace('!', "%21")
                .replace('=', "%3D")
                .replace('~', "%7E")
                .replace('^', "%5E")
                .replace('$', "%24")
                .replace('|', "%7C")
                .replace('&', "%26")
        };
        for (target_key, body_key, val) in [
            (
                "sp_target_req",
                "http.request.body",
                "SECRET_RPC_ONLY_TARGET_REQ",
            ),
            (
                "sp_target_resp",
                "http.response.body",
                "SECRET_RPC_ONLY_TARGET_RESP",
            ),
        ] {
            for op_expr in [
                format!(r#"resource.{target_key} = "{val}""#),
                format!(r#"resource.{target_key} != "OTHER""#),
                format!(r#"resource.{target_key} =~ "^{val}$""#),
                format!(r#"resource.{target_key} !~ "OTHER""#),
            ] {
                let summary_q = format!(r#"{{ {op_expr} || span.{body_key} = "absent" }}"#);
                let full_q = format!(
                    r#"{{ ({op_expr} || span.{body_key} = "absent") && instrumentation.name = "p07-rpc-scope" }}"#
                );
                for raw_q in [&summary_q, &full_q] {
                    let encoded_q = encode_traceql(raw_q);
                    let mut search_req = Request::builder()
                        .method("GET")
                        .uri(format!(
                            "/api/search?q={encoded_q}&start={start_s}&end={end_s}&limit=50"
                        ))
                        .body(Body::empty())
                        .unwrap();
                    search_req.extensions_mut().insert(mock_auth(&workspace_id));
                    let search_resp = router.clone().oneshot(search_req).await.expect("rpc p07");
                    assert_eq!(search_resp.status(), StatusCode::OK);
                    let search_body = read_json(search_resp).await;
                    let matched_ids: Vec<&str> = search_body["traces"]
                        .as_array()
                        .expect("traces")
                        .iter()
                        .filter_map(|t| t["traceID"].as_str())
                        .collect();
                    assert!(
                        !matched_ids.contains(&trace_rpc_only),
                        "RPC-only omitted Target trace {trace_rpc_only} leaked via {raw_q}: {matched_ids:?}"
                    );
                }
            }
        }
        {
            let encoded_q =
                encode_traceql(r#"{ resource.http.request.body = "VISIBLE_HTTP_ON_RPC_OMIT" }"#);
            let mut search_req = Request::builder()
                .method("GET")
                .uri(format!(
                    "/api/search?q={encoded_q}&start={start_s}&end={end_s}&limit=50"
                ))
                .body(Body::empty())
                .unwrap();
            search_req.extensions_mut().insert(mock_auth(&workspace_id));
            let search_resp = router.clone().oneshot(search_req).await.expect("http vis");
            assert_eq!(search_resp.status(), StatusCode::OK);
            let search_body = read_json(search_resp).await;
            let matched_ids: Vec<&str> = search_body["traces"]
                .as_array()
                .expect("traces")
                .iter()
                .filter_map(|t| t["traceID"].as_str())
                .collect();
            assert!(
                matched_ids.contains(&trace_rpc_only),
                "HTTP Resource body MUST stay visible when only RPC is omitted: {matched_ids:?}"
            );
        }

        // Codex R6/R7 P1-23 E2E: Same-trace two-span SQL vs Stage 3 Rust parity across BOTH
        // missing Resource body AND missing `status_code` — pure selector and mixed
        // `|| span.http.request.body = "absent"` MUST yield identical `spanSet.matched` counts!
        for (raw_q, expected_matched) in [
            (r#"{ resource.http.request.body !~ "^$" }"#, 1usize),
            (r#"{ resource.http.request.body !~ "foo" }"#, 2usize),
            (r#"{ span.status_code !~ "^$" }"#, 1usize),
            (
                r#"{ span.status_code !~ "^$" || span.http.request.body = "absent" }"#,
                1usize,
            ),
            (r#"{ span.status_code !~ "error" }"#, 2usize),
            (
                r#"{ span.status_code !~ "error" || span.http.request.body = "absent" }"#,
                2usize,
            ),
            (r#"{ span.status_code != "ERROR" }"#, 1usize),
            (
                r#"{ span.status_code != "ERROR" || span.http.request.body = "absent" }"#,
                1usize,
            ),
        ] {
            let encoded_q = encode_traceql(raw_q);
            let mut search_req = Request::builder()
                .method("GET")
                .uri(format!(
                    "/api/search?q={encoded_q}&start={start_s}&end={end_s}&limit=50"
                ))
                .body(Body::empty())
                .unwrap();
            search_req.extensions_mut().insert(mock_auth(&workspace_id));
            let search_resp = router.clone().oneshot(search_req).await.expect("p123");
            assert_eq!(search_resp.status(), StatusCode::OK);
            let search_body = read_json(search_resp).await;
            let hit = search_body["traces"]
                .as_array()
                .expect("traces")
                .iter()
                .find(|t| t["traceID"].as_str() == Some(trace_p1_23))
                .unwrap_or_else(|| {
                    panic!("missing trace {trace_p1_23} for {raw_q}: {search_body}")
                });
            let matched_count =
                hit["spanSet"]["matched"].as_u64().expect("spanSet.matched") as usize;
            let spans_len = hit["spanSet"]["spans"]
                .as_array()
                .expect("spanSet.spans")
                .len();
            assert_eq!(
                matched_count, expected_matched,
                "SQL & Stage 3 Rust MUST agree on matched span count for {raw_q}: {hit}"
            );
            assert_eq!(spans_len, expected_matched);
        }

        // Codex R8 P1-23 E2E: Pure vs mixed `|| span.http.request.body = "absent"` MUST produce
        // identical `spanSet.matched` counts on live `/api/search` for mixed-case `"Error"`,
        // conflicting non-numeric `"unknown"`, and promoted `resource.gen_ai.agent.name` alias!
        for (raw_q, expected_matched) in [
            (r#"{ span.status_code !~ "error" }"#, 2usize),
            (
                r#"{ span.status_code !~ "error" || span.http.request.body = "absent" }"#,
                2usize,
            ),
            (r#"{ span.status_code != "ERROR" }"#, 1usize),
            (
                r#"{ span.status_code != "ERROR" || span.http.request.body = "absent" }"#,
                1usize,
            ),
            (r#"{ resource.gen_ai.agent.name !~ "^$" }"#, 1usize),
            (
                r#"{ resource.gen_ai.agent.name !~ "^$" || span.http.request.body = "absent" }"#,
                1usize,
            ),
        ] {
            let encoded_q = encode_traceql(raw_q);
            let mut search_req = Request::builder()
                .method("GET")
                .uri(format!(
                    "/api/search?q={encoded_q}&start={start_s}&end={end_s}&limit=50"
                ))
                .body(Body::empty())
                .unwrap();
            search_req.extensions_mut().insert(mock_auth(&workspace_id));
            let search_resp = router.clone().oneshot(search_req).await.expect("r8 p123");
            assert_eq!(search_resp.status(), StatusCode::OK);
            let search_body = read_json(search_resp).await;
            let hit = search_body["traces"]
                .as_array()
                .expect("traces")
                .iter()
                .find(|t| t["traceID"].as_str() == Some(trace_r8_p1_23))
                .unwrap_or_else(|| {
                    panic!("missing trace {trace_r8_p1_23} for {raw_q}: {search_body}")
                });
            let matched_count =
                hit["spanSet"]["matched"].as_u64().expect("spanSet.matched") as usize;
            let spans_len = hit["spanSet"]["spans"]
                .as_array()
                .expect("spanSet.spans")
                .len();
            assert_eq!(
                matched_count, expected_matched,
                "R8 pure vs mixed MUST agree on matched span count for {raw_q}: {hit}"
            );
            assert_eq!(spans_len, expected_matched);
        }

        // Raw DuckLake storage STILL preserves 100% lossless recording bytes for Backend!
        {
            let conn =
                open_attached_warehouse(POSTGRES_DSN, &config.ducklake.data_path, &schema, Some(0));
            let ded_req: String = conn
                .query_row(
                    "SELECT CAST(attributes['sp_target_req'] AS VARCHAR) FROM traces WHERE span_id = '000000000004d001'",
                    [],
                    |r| r.get(0),
                )
                .expect("raw dedicated req");
            assert_eq!(ded_req, "SECRET_DEDICATED_REQ");
            let ev_req: String = conn
                .query_row(
                    "SELECT http_request_body FROM traces WHERE span_id = '000000000004e001'",
                    [],
                    |r| r.get(0),
                )
                .expect("raw event req");
            assert_eq!(ev_req, "SECRET_EVENT_REQ");
            let dup_res_req: (String, String) = conn
                .query_row(
                    "SELECT CAST(resource_attributes['sp_target_req'] AS VARCHAR), http_request_body FROM traces WHERE span_id = '000000000004f001'",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .expect("raw dup/res req");
            assert_eq!(dup_res_req.0, "SECRET_RESOURCE_TARGET_REQ");
            assert_eq!(dup_res_req.1, "SECRET_DUP_EVENT_REQ");
        }
    }

    /// Codex R2 NEW P1-15 E2E: Concurrent `POST /v1/promotions/approve` (column `col_y`) racing
    /// with `POST /v1/promotions/apply` (updating `col_x` from `x.v1` -> `x.v2`) MUST NEVER
    /// revert `col_x` back to `x.v1`!
    #[tokio::test]
    async fn codex_r2_p1_15_e2e_concurrent_approve_never_reverts_mapping_update() {
        let suffix = Uuid::new_v4().simple().to_string();
        let schema = format!("v1_r2p115_{}", &suffix[..8]);
        let temp = TempDir::new().expect("tempdir");
        let config = base_config(&temp, &schema, WorkspaceScopeMode::Isolated);
        let workspace_id = Uuid::new_v4().to_string();

        let (router, state) = create_router(Arc::new(config.clone()), None)
            .await
            .expect("create router");
        state
            .workspaces
            .provision_scope(ScopeProvisioningRequest {
                scope_id: workspace_id.clone(),
                metadata_schema: schema.clone(),
                data_path: config.ducklake.data_path.clone(),
            })
            .await
            .expect("provision");

        // 1) Seed `col_x -> attribute:x.v1`.
        let yaml_v1 = "specVersion: softprobe.promotion.v1\ntarget:\n  kind: telemetry_columns\n  tables: [traces]\ncolumns:\n  - name: col_x\n    type: string\n    nullable: true\n    source: { from: attribute, key: x.v1 }\n";
        let mut req_v1 = Request::builder()
            .method("POST")
            .uri("/v1/promotions/apply")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(json!({ "manifestYaml": yaml_v1 }).to_string()))
            .unwrap();
        req_v1.extensions_mut().insert(mock_auth(&workspace_id));
        assert_eq!(
            router.clone().oneshot(req_v1).await.unwrap().status(),
            StatusCode::OK
        );

        // 2) Concurrently fire `apply` (`col_x -> x.v2`) and `approve` (`col_y -> y.v1`)!
        let yaml_v2 = "specVersion: softprobe.promotion.v1\ntarget:\n  kind: telemetry_columns\n  tables: [traces]\ncolumns:\n  - name: col_x\n    type: string\n    nullable: true\n    source: { from: attribute, key: x.v2 }\n";
        let r_apply = router.clone();
        let ws_apply = workspace_id.clone();
        let h_apply = tokio::spawn(async move {
            let mut req = Request::builder()
                .method("POST")
                .uri("/v1/promotions/apply")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(json!({ "manifestYaml": yaml_v2 }).to_string()))
                .unwrap();
            req.extensions_mut().insert(mock_auth(&ws_apply));
            r_apply.oneshot(req).await.unwrap().status()
        });

        let r_approve = router.clone();
        let ws_approve = workspace_id.clone();
        let h_approve = tokio::spawn(async move {
            let mut req = Request::builder()
                .method("POST")
                .uri("/v1/promotions/recommendations/approve")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "table": "traces",
                        "source": "attribute",
                        "attributeKey": "y.v1",
                        "columnName": "col_y",
                        "dataType": "string"
                    })
                    .to_string(),
                ))
                .unwrap();
            req.extensions_mut().insert(mock_auth(&ws_approve));
            r_approve.oneshot(req).await.unwrap().status()
        });

        assert_eq!(h_apply.await.unwrap(), StatusCode::OK);
        assert_eq!(h_approve.await.unwrap(), StatusCode::OK);

        // 3) Verify final active manifest has BOTH `col_x -> x.v2` AND `col_y -> y.v1`!
        let ws = state.workspace_for_id(&workspace_id).await.unwrap();
        let active = ws
            .admin()
            .load_active_telemetry_promotions()
            .await
            .expect("load active");
        let cols: Vec<_> = active.iter().flat_map(|m| m.columns.iter()).collect();
        let col_x = cols.iter().find(|c| c.name == "col_x").expect("col_x");
        let col_y = cols.iter().find(|c| c.name == "col_y").expect("col_y");
        assert_eq!(
            col_x.source,
            softprobe_runtime::promotion::PromotionSource::Attribute {
                key: "x.v2".to_string()
            },
            "concurrent approve MUST NEVER revert col_x from x.v2 back to x.v1!"
        );
        assert_eq!(
            col_y.source,
            softprobe_runtime::promotion::PromotionSource::Attribute {
                key: "y.v1".to_string()
            }
        );
    }

    #[tokio::test]
    async fn promotion_apply_with_writer_pool_4_and_concurrent_inlined_flush_never_returns_503() {
        let _no_reset = UnsetEnvGuard::new("SPLAKE_RESET_DUCKLAKE");
        let pg = pg_connect().await;
        let suffix = Uuid::new_v4().simple().to_string();
        let schema = format!("v1_inlined_{}", &suffix[..8]);
        let temp = TempDir::new().expect("tempdir");
        let mut config = base_config(&temp, &schema, WorkspaceScopeMode::Isolated);
        // Production defaults that trigger DuckLake inlined tables + 4 pooled writer connections.
        config.ducklake.writer_pool_size = 4;
        config.ducklake.data_inlining_row_limit = Some(500);
        config.maintenance.enabled = true;
        config.maintenance.metadata_enabled = true;
        config.maintenance.reader_safety_grace_seconds = 0;

        let workspace_id = Uuid::new_v4().to_string();
        let (router, state) = create_router(Arc::new(config.clone()), None)
            .await
            .expect("router");
        state
            .workspaces
            .provision_scope(ScopeProvisioningRequest {
                scope_id: workspace_id.clone(),
                metadata_schema: schema.clone(),
                data_path: config.ducklake.data_path.clone(),
            })
            .await
            .expect("provision");

        // 1) Ingest one small Observation span so `traces` + initial inlined table exist.
        let seed_otlp = json!({
            "resourceSpans": [{
                "resource": { "attributes": [{ "key": "service.name", "value": { "stringValue": "svc-g2-pool4" } }] },
                "scopeSpans": [{
                    "spans": [{
                        "traceId": "44444444444444444444444444444444",
                        "spanId": "4444444444444444",
                        "name": "GET /seed",
                        "kind": 2,
                        "startTimeUnixNano": "1734681600000000000",
                        "endTimeUnixNano": "1734681600010000000",
                        "attributes": [{ "key": "session.id", "value": { "stringValue": "ses-pool4-seed" } }]
                    }]
                }]
            }]
        });
        let seed_req = decode_otlp_traces_json(&serde_json::to_vec(&seed_otlp).unwrap()).unwrap();
        let (seed_spans, _) = decode_and_normalize_otlp_traces(
            seed_req,
            &workspace_id,
            None,
            None,
            &[],
            IngestProvenance::Observation,
        )
        .unwrap();
        state
            .workspace_for_id(&workspace_id)
            .await
            .expect("ws")
            .ingest()
            .add_spans(seed_spans, 256)
            .await
            .expect("ingest seed span");

        // 2) Apply a multi-column promotion (20 columns including `db_operation`) just like
        //    startup `softprobe-promotion.yaml`, bumping schema_version & generating many
        //    `ducklake_inlined_data_*` tables in PostgreSQL.
        let mut bulk_yaml = String::from(
            "specVersion: softprobe.promotion.v1\ntarget:\n  kind: telemetry_columns\n  tables: [traces]\ncolumns:\n  - name: db_operation\n    type: string\n    nullable: true\n    source:\n      from: attribute\n      key: db.operation.name\n",
        );
        for idx in 0..20 {
            bulk_yaml.push_str(&format!(
                "  - name: startup_promo_{idx}\n    type: string\n    nullable: true\n    source:\n      from: attribute\n      key: startup.promo.{idx}\n"
            ));
        }
        let mut bulk_req = Request::builder()
            .method("POST")
            .uri("/v1/promotions/apply")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(json!({ "manifestYaml": bulk_yaml }).to_string()))
            .unwrap();
        bulk_req.extensions_mut().insert(mock_auth(&workspace_id));
        let bulk_resp = router.clone().oneshot(bulk_req).await.unwrap();
        assert_eq!(bulk_resp.status(), StatusCode::OK);

        let count_inlined_sql = include_str!("../fixtures/pg_count_inlined_data_tables.sql")
            .replace("{{schema}}", &schema);
        let inlined_before: i64 = pg
            .query_one(&count_inlined_sql, &[])
            .await
            .expect("count inlined tables before maintenance")
            .get(0);
        assert!(
            inlined_before >= 15,
            "expected >=15 ducklake_inlined_data_* tables before maintenance, got {inlined_before}"
        );

        // 0) Verify /ready == 200 right before immediate promotion apply wave.
        let ready_resp = router
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/ready")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            ready_resp.status(),
            StatusCode::OK,
            "/ready must return 200"
        );

        // 3) Run maintenance (`ducklake_flush_inlined_data` + `ducklake_expire_snapshots` +
        //    `ducklake_cleanup_old_files`) CONCURRENTLY with immediate `POST /v1/promotions/apply`
        //    requests across all 4 writer slots!
        let maintenance = state
            .workspaces
            .maintenance_engine()
            .await
            .expect("maintenance engine");
        let maint_task = tokio::spawn(async move { maintenance.run_pass().await });

        let mut apply_tasks = Vec::new();
        for col in [
            "ws_custom_tier",
            "ws_custom_region",
            "ws_custom_env",
            "ws_custom_plan",
        ] {
            let r = router.clone();
            let ws_id = workspace_id.clone();
            apply_tasks.push(tokio::spawn(async move {
                let yaml = format!(
                    "specVersion: softprobe.promotion.v1\ntarget:\n  kind: telemetry_columns\n  tables: [traces]\ncolumns:\n  - name: {col}\n    type: string\n    nullable: true\n    source:\n      from: attribute\n      key: custom.{col}\n"
                );
                let mut req = Request::builder()
                    .method("POST")
                    .uri("/v1/promotions/apply")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(json!({ "manifestYaml": yaml }).to_string()))
                    .unwrap();
                req.extensions_mut().insert(mock_auth(&ws_id));
                let resp = r.oneshot(req).await.unwrap();
                let status = resp.status();
                let body = read_json(resp).await;
                (col, status, body)
            }));
        }

        maint_task
            .await
            .expect("join maintenance")
            .expect("maintenance pass must succeed");
        for task in apply_tasks {
            let (col, status, body) = task.await.expect("join apply task");
            assert_eq!(
                status,
                StatusCode::OK,
                "immediate POST /v1/promotions/apply for {col} must NEVER return 503 during concurrent inlined-table cleanup: {body}"
            );
            assert_eq!(
                body["applied"], true,
                "expected applied=true for {col}: {body}"
            );
        }

        let inlined_after: i64 = pg
            .query_one(&count_inlined_sql, &[])
            .await
            .expect("count inlined tables after maintenance")
            .get(0);
        assert!(
            inlined_after < inlined_before,
            "expected maintenance to drop superseded inlined tables ({inlined_before} -> {inlined_after})"
        );

        // 4) Negative control: real invalid `ingest_provenance` rows MUST still fail closed!
        drop(router);
        drop(state);
        {
            let conn = open_attached_warehouse(
                POSTGRES_DSN,
                &config.ducklake.data_path,
                &schema,
                Some(500),
            );
            let corrupt_sql = include_str!("../fixtures/pg_corrupt_trace_provenance.sql")
                .replace("{{from_ts}}", "2024-12-19 00:00:00")
                .replace("{{to_ts}}", "2024-12-21 00:00:00")
                .replace("{{span_id}}", "4444444444444444");
            conn.execute_batch(&corrupt_sql)
                .expect("corrupt provenance value for fail-closed negative control");
        }
        open_fresh_workspace_expect_err(
            &config,
            &workspace_id,
            "NULL or invalid ingest_provenance",
        )
        .await;
    }
}
