//! Lib-only coverage that is not duplicated by `tests/integration/http_api.rs`.
//! HTTP status/envelope smoke lives in `http_api`; keep WorkspaceContext, score
//! validation, OpenAPI schema, SQL-error, and pure telemetry compile checks here.

use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use serde_json::json;
use tower::ServiceExt;

use crate::authn::WorkspaceAuth;
use crate::sql::telemetry::{
    compile_details_sql, compile_search_sql, TelemetryDetailsTarget, TelemetryFilter,
    TelemetryFilterExpr, TelemetrySearchRequest, TelemetrySearchScope, TelemetrySort,
    TelemetrySortDirection, TelemetryTimeRange,
};
use crate::test_support::local_router_and_state;
use crate::workspace::ScopeProvisioningRequest;
use std::sync::Arc;

struct RestoredEnvVar {
    name: &'static str,
    previous: Option<std::ffi::OsString>,
}

impl RestoredEnvVar {
    fn set(name: &'static str, value: &str) -> Self {
        let previous = std::env::var_os(name);
        std::env::set_var(name, value);
        Self { name, previous }
    }
}

impl Drop for RestoredEnvVar {
    fn drop(&mut self) {
        match self.previous.take() {
            Some(value) => std::env::set_var(self.name, value),
            None => std::env::remove_var(self.name),
        }
    }
}

fn test_auth() -> WorkspaceAuth {
    WorkspaceAuth {
        workspace_id: "11111111-1111-1111-1111-111111111111".to_string(),
        bucket_name: "unit-bucket".to_string(),
        dataset_id: "unit-dataset".to_string(),
        agent_id: None,
        agent_name: None,
    }
}

/// Register `workspace_id` in the durable scope registry, reusing this
/// process's default physical scope (isolated mode allows a workspace to
/// share the configured metadata schema/data path).
async fn provision_test_scope(state: &crate::api::AppState, workspace_id: &str) {
    let ducklake = state.workspaces.config().ducklake.clone();
    state
        .workspaces
        .provision_scope(ScopeProvisioningRequest {
            scope_id: workspace_id.to_string(),
            metadata_schema: ducklake.metadata_schema,
            data_path: ducklake.data_path,
        })
        .await
        .expect("provision test scope");
}

#[tokio::test]
async fn unit_workspace_manager_cache_hit_same_arc() {
    let (_router, state, _t) = local_router_and_state().await.expect("router");
    let t = test_auth();
    provision_test_scope(&state, &t.workspace_id).await;
    let e1 = state
        .workspace_for_auth(&t)
        .await
        .expect("workspace context");
    let e2 = state
        .workspace_for_auth(&t)
        .await
        .expect("workspace context");
    assert!(Arc::ptr_eq(&e1, &e2));
}

#[tokio::test]
async fn unit_workspace_manager_single_flight_build_once() {
    let (_router, state, _t) = local_router_and_state().await.expect("router");
    let workspace_id = "22222222-2222-2222-2222-222222222222".to_string();
    provision_test_scope(&state, &workspace_id).await;
    let (a, b, c, d) = tokio::join!(
        state.workspace_for_id(&workspace_id),
        state.workspace_for_id(&workspace_id),
        state.workspace_for_id(&workspace_id),
        state.workspace_for_id(&workspace_id),
    );
    let e1 = a.expect("workspace context");
    let e2 = b.expect("workspace context");
    let e3 = c.expect("workspace context");
    let e4 = d.expect("workspace context");
    assert!(Arc::ptr_eq(&e1, &e2));
    assert!(Arc::ptr_eq(&e1, &e3));
    assert!(Arc::ptr_eq(&e1, &e4));
    assert_eq!(state.workspaces.build_count(), 1);
}

#[tokio::test]
async fn unit_score_create_is_validated_and_idempotent() {
    let (router, _state, _t) = local_router_and_state().await.expect("router");
    let body = json!({
        "score_id": "score-unit-1",
        "timestamp": "2026-07-18T23:22:00Z",
        "trace_id": "trace-unit-1",
        "span_id": null,
        "session_id": null,
        "name": "correctness",
        "data_type": "numeric",
        "numeric_value": 0.9,
        "string_value": null,
        "boolean_value": null,
        "source": "evaluator",
        "metadata": { "evaluator": "unit-test" }
    })
    .to_string();

    let create = || {
        Request::builder()
            .method("POST")
            .uri("/v1/scores")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.clone()))
            .unwrap()
    };
    let first = router
        .clone()
        .oneshot(create())
        .await
        .expect("first score request");
    assert_eq!(first.status(), StatusCode::CREATED);

    let retry = router.clone().oneshot(create()).await.expect("score retry");
    assert_eq!(retry.status(), StatusCode::OK);

    let invalid = Request::builder()
        .method("POST")
        .uri("/v1/scores")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({
                "score_id": "score-unit-invalid",
                "timestamp": "2026-07-18T23:22:00Z",
                "name": "correctness",
                "data_type": "numeric",
                "numeric_value": 0.9,
                "source": "evaluator"
            })
            .to_string(),
        ))
        .unwrap();
    let invalid_response = router
        .oneshot(invalid)
        .await
        .expect("invalid score request");
    assert_eq!(invalid_response.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn unit_score_config_list_seeds_defaults_and_validates_scores() {
    let (router, _state, _t) = local_router_and_state().await.expect("router");

    let list_req = Request::builder()
        .method("GET")
        .uri("/v1/score-configs")
        .body(Body::empty())
        .unwrap();
    let list_resp = router
        .clone()
        .oneshot(list_req)
        .await
        .expect("list score configs");
    assert_eq!(list_resp.status(), StatusCode::OK);
    let list_body = axum::body::to_bytes(list_resp.into_body(), usize::MAX)
        .await
        .expect("list body");
    let list_json: serde_json::Value = serde_json::from_slice(&list_body).expect("list json");
    let items = list_json["items"].as_array().expect("items");
    assert!(items.len() >= 3, "expected seeded defaults, got {items:?}");

    let config_id = items
        .iter()
        .find(|item| item["name"] == "correctness")
        .and_then(|item| item["config_id"].as_str())
        .expect("correctness config")
        .to_string();

    let ok_score = Request::builder()
        .method("POST")
        .uri("/v1/scores")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({
                "score_id": "score-anno-1",
                "timestamp": "2026-07-18T23:22:00Z",
                "session_id": "sess-unit-1",
                "span_id": "span-unit-1",
                "name": "correctness",
                "data_type": "boolean",
                "boolean_value": true,
                "source": "annotation",
                "config_id": config_id,
            })
            .to_string(),
        ))
        .unwrap();
    let ok_resp = router.clone().oneshot(ok_score).await.expect("anno score");
    assert_eq!(ok_resp.status(), StatusCode::CREATED);

    let bad_score = Request::builder()
        .method("POST")
        .uri("/v1/scores")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({
                "score_id": "score-anno-bad",
                "timestamp": "2026-07-18T23:22:00Z",
                "session_id": "sess-unit-1",
                "span_id": "span-unit-1",
                "name": "correctness",
                "data_type": "boolean",
                "boolean_value": true,
                "source": "annotation",
                "config_id": "missing-config",
            })
            .to_string(),
        ))
        .unwrap();
    let bad_resp = router.oneshot(bad_score).await.expect("bad config score");
    assert_eq!(bad_resp.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn unit_openapi_llm_schema_contracts() {
    // Deeper than http_api openapi smoke: pin LLM operationIds / schemas for codegen.
    let (router, _state, _t) = local_router_and_state().await.expect("router");

    let req = Request::builder()
        .uri("/openapi.json")
        .body(Body::empty())
        .unwrap();
    let resp = router.clone().oneshot(req).await.expect("oneshot");
    assert_eq!(resp.status(), StatusCode::OK);
    let openapi_body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .expect("openapi body");
    let openapi: serde_json::Value =
        serde_json::from_slice(&openapi_body).expect("valid openapi json");
    let score_post = &openapi["paths"]["/v1/scores"]["post"];
    assert_eq!(score_post["operationId"], "createScore");
    assert_eq!(
        score_post["requestBody"]["content"]["application/json"]["schema"]["$ref"],
        "#/components/schemas/CreateScoreRequest"
    );
    assert_eq!(
        openapi["components"]["schemas"]["CreateScoreRequest"]["properties"]["data_type"]["enum"],
        json!(["numeric", "categorical", "boolean", "text"])
    );
    assert_eq!(
        openapi["paths"]["/v1/spans/search"]["post"]["operationId"],
        "searchSpans"
    );
    assert_eq!(
        openapi["paths"]["/v1/score-configs"]["get"]["operationId"],
        "listScoreConfigs"
    );
    assert_eq!(
        openapi["paths"]["/v1/score-configs"]["post"]["operationId"],
        "createScoreConfig"
    );
    assert_eq!(
        openapi["paths"]["/v1/spans/{span_id}"]["get"]["operationId"],
        "getSpan"
    );
    assert_eq!(
        openapi["paths"]["/v1/traces/{trace_id}"]["get"]["operationId"],
        "getTrace"
    );
    assert_eq!(
        openapi["paths"]["/v1/sessions/{session_id}"]["get"]["operationId"],
        "getSession"
    );
    assert_eq!(
        openapi["paths"]["/v1/sessions/search"]["post"]["operationId"],
        "searchSessions"
    );
    assert_eq!(
        openapi["paths"]["/v1/sessions/search"]["post"]["requestBody"]["content"]
            ["application/json"]["schema"]["$ref"],
        "#/components/schemas/SessionSearchRequest"
    );
    assert_eq!(
        openapi["paths"]["/v1/sessions/summary/rebuild"]["post"]["operationId"],
        "rebuildSessionSummary"
    );
    assert_eq!(openapi["info"]["title"], "thelake API");
    assert_eq!(
        openapi["info"]["version"],
        env!("CARGO_PKG_VERSION"),
        "served OpenAPI version must track the crate"
    );
    assert_eq!(
        openapi["components"]["schemas"]["SessionSearchRequest"]["required"],
        json!(["from", "to"])
    );
    assert_eq!(
        openapi["components"]["schemas"]["SessionSearchRequest"]["properties"]["order_by"]["enum"],
        json!([
            "start_time",
            "error_count",
            "duration",
            "total_tokens",
            "total_cost"
        ])
    );
    assert_eq!(
        openapi["components"]["schemas"]["SessionSearchResponse"]["required"],
        json!(["items", "cursor_supported"])
    );
    assert!(openapi["components"]["schemas"]["SessionSummary"].is_object());
    assert!(
        openapi["components"]["schemas"]["SessionSummary"]["properties"]["span_count"].is_object()
    );
    assert!(
        openapi["components"]["schemas"]["SessionSummary"]["properties"]["observation_count"]
            .is_null()
    );
    assert_eq!(
        openapi["components"]["schemas"]["SessionSummaryRebuildResponse"]["required"],
        json!(["sessions_upserted"])
    );
    let session_params = openapi["paths"]["/v1/sessions/{session_id}"]["get"]["parameters"]
        .as_array()
        .expect("session params");
    let session_param_names: Vec<&str> = session_params
        .iter()
        .filter_map(|p| p["name"].as_str())
        .collect();
    assert!(
        !session_param_names.contains(&"from") && !session_param_names.contains(&"to"),
        "session detail must not take query from/to (D7): {session_param_names:?}"
    );
    let recording_params = openapi["paths"]["/v1/sessions/{session_id}/recording"]["get"]
        ["parameters"]
        .as_array()
        .expect("recording params");
    let recording_param_names: Vec<&str> = recording_params
        .iter()
        .filter_map(|p| p["name"].as_str())
        .collect();
    assert!(
        !recording_param_names.contains(&"from") && !recording_param_names.contains(&"to"),
        "recording must not take query from/to (D7): {recording_param_names:?}"
    );
    assert!(
        !session_param_names.contains(&"limit") && !session_param_names.contains(&"cursor"),
        "session detail must not expose paging controls"
    );
    assert_eq!(
        openapi["paths"]["/v1/sessions/{session_id}/recording"]["get"]["operationId"],
        "getSessionRecording"
    );
    assert!(openapi["paths"]["/v1/observations/search"].is_null());
    assert!(openapi["paths"]["/v1/sessions/{session_id}/observations"].is_null());
    assert!(openapi["components"]["schemas"]["TraceDetail"].is_object());
    assert!(openapi["components"]["schemas"]["SessionDetail"].is_object());
    assert!(
        openapi["components"]["schemas"]["SessionDetail"]["properties"]["spans"].is_object(),
        "session detail must include full spans in the same response"
    );
    assert!(
        openapi["components"]["schemas"]["SessionDetail"]["properties"]["events_complete"]
            .is_null(),
        "session detail must not advertise partial event responses"
    );
    assert!(openapi["components"]["schemas"]["SpanDetail"].is_object());
    assert!(openapi["components"]["schemas"]["SessionSearchRequest"].is_object());
    assert!(openapi["components"]["schemas"]["SessionSearchResponse"].is_object());
    assert!(openapi["paths"]["/v1/fields"]["get"].is_object());
    assert!(openapi["paths"]["/v1/fields/{field}/values"]["get"].is_object());
    assert!(openapi["paths"]["/v1/sessions/{session_id}"]["get"].is_object());
    assert!(openapi["paths"]["/v1/traces/{trace_id}"]["get"].is_object());
    assert!(openapi["paths"]["/v1/query/sql"]["post"].is_object());
    assert!(openapi["paths"]["/health"]["get"].is_object());
}

#[tokio::test]
async fn unit_query_sql_invalid_returns_500() {
    // http_api covers empty SQL (400) and SELECT 1 (200); this pins engine error mapping.
    let (router, _t) = crate::test_support::local_router().await.expect("router");
    let req = Request::builder()
        .method("POST")
        .uri("/v1/query/sql")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({ "sql": "SELECT )syntax_error(" }).to_string(),
        ))
        .unwrap();
    let resp = router.oneshot(req).await.expect("oneshot");
    assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
}

#[tokio::test]
async fn unit_provision_rejects_non_uuid_workspace_id() {
    let _env_lock = crate::softprobe_assertion::AUTH_ENV_TEST_LOCK.lock().await;
    let _admin_key = RestoredEnvVar::set("SOFTPROBE_ADMIN_API_KEY", "unit-admin-key");
    let (router, _state, _t) = local_router_and_state().await.expect("router");
    let req = Request::builder()
        .method("POST")
        .uri("/v1/workspaces")
        .header(header::AUTHORIZATION, "Bearer unit-admin-key")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({
                "workspaceId": "local-dev-tenant",
                "storageHints": {
                    "ducklakeMetadataSchema": "unit_schema",
                    "ducklakeDataPath": "/tmp/unit-data/"
                }
            })
            .to_string(),
        ))
        .unwrap();
    let resp = router.oneshot(req).await.expect("oneshot");
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .expect("body");
    let value: serde_json::Value = serde_json::from_slice(&body).expect("json");
    assert_eq!(value["error"]["code"], "invalid_request");
    assert!(
        value["error"]["message"]
            .as_str()
            .unwrap_or_default()
            .contains("UUID"),
        "message={}",
        value["error"]["message"]
    );
}

#[test]
fn unit_telemetry_search_compiles_session_summary_with_safe_filters() {
    let request = TelemetrySearchRequest {
        version: 1,
        scope: TelemetrySearchScope::Sessions,
        time_range: Some(TelemetryTimeRange {
            from: "2026-05-03T10:00:00Z".to_string(),
            to: "2026-05-03T11:00:00Z".to_string(),
        }),
        filter: Some(TelemetryFilterExpr::And {
            and: vec![
                TelemetryFilterExpr::Predicate(TelemetryFilter {
                    field: "service.name".to_string(),
                    op: "eq".to_string(),
                    value: Some(json!("checkout-api")),
                }),
                TelemetryFilterExpr::Predicate(TelemetryFilter {
                    field: "http_request_path".to_string(),
                    op: "prefix".to_string(),
                    value: Some(json!("/api/checkout")),
                }),
                TelemetryFilterExpr::Predicate(TelemetryFilter {
                    field: "http_response_status_code".to_string(),
                    op: "gte".to_string(),
                    value: Some(json!(500)),
                }),
            ],
        }),
        columns: vec!["session_id".to_string(), "trace_count".to_string()],
        sort: vec![TelemetrySort {
            field: "timestamp".to_string(),
            direction: TelemetrySortDirection::Desc,
        }],
        limit: Some(50),
        cursor: None,
    };

    let sql = compile_search_sql(&request).expect("compile search");

    assert!(sql.contains("FROM traces"));
    assert!(sql.contains("GROUP BY session_id"));
    assert!(sql.contains("app_id = 'checkout-api'"));
    assert!(sql.contains("http_request_path LIKE '/api/checkout%'"));
    assert!(sql.contains("http_response_status_code >= 500"));
    assert!(sql.contains("LIMIT 50"));
}

#[test]
fn unit_telemetry_search_rejects_unknown_fields_and_sql_fragments() {
    let mut request = TelemetrySearchRequest {
        version: 1,
        scope: TelemetrySearchScope::Traces,
        time_range: Some(TelemetryTimeRange {
            from: "2026-05-03T10:00:00Z".to_string(),
            to: "2026-05-03T11:00:00Z".to_string(),
        }),
        filter: Some(TelemetryFilterExpr::Predicate(TelemetryFilter {
            field: "attributes['x']; DROP TABLE traces; --".to_string(),
            op: "eq".to_string(),
            value: Some(json!("bad")),
        })),
        columns: vec![],
        sort: vec![],
        limit: Some(10),
        cursor: None,
    };

    assert!(compile_search_sql(&request).is_err());

    request.filter = Some(TelemetryFilterExpr::Predicate(TelemetryFilter {
        field: "session_id".to_string(),
        op: "contains".to_string(),
        value: Some(json!("sess")),
    }));
    assert!(compile_search_sql(&request).is_err());
}

#[test]
fn unit_telemetry_details_compiles_correlated_signal_queries() {
    let target = TelemetryDetailsTarget {
        kind: "session".to_string(),
        id: "sess_abc".to_string(),
    };
    let range = TelemetryTimeRange {
        from: "2023-11-14T22:13:20Z".into(),
        to: "2023-11-14T22:13:21Z".into(),
    };

    let compiled = compile_details_sql(&target, &range, 100).expect("compile details");

    assert!(compiled.spans.contains("FROM traces"));
    assert!(compiled.spans.contains("http_request_body"));
    assert!(compiled.spans.contains("http_response_body"));
    assert!(compiled.logs.contains("FROM logs"));
    assert!(compiled.spans.contains("session_id = 'sess_abc'"));
    assert!(compiled.logs.contains("session_id = 'sess_abc'"));
    assert!(compiled.spans.contains("timestamp"));
    assert!(!compiled.spans.contains("record_date"));
}

#[test]
fn map_missing_optional_table_returns_empty_for_known_tables() {
    for name in ["traces", "logs", "scores", "score_configs"] {
        let err = anyhow::anyhow!("Catalog Error: Table with name {name} does not exist!");
        let result = super::map_missing_optional_table(err).expect("mapped to empty");
        assert_eq!(result.row_count, 0);
        assert!(result.columns.is_empty());
        assert!(result.rows.is_empty());
    }
}

#[test]
fn map_missing_optional_table_preserves_other_errors() {
    let err = anyhow::anyhow!("Catalog Error: Table with name spans does not exist!");
    match super::map_missing_optional_table(err) {
        Ok(_) => panic!("unrelated missing table must not map to empty"),
        Err(mapped) => assert!(mapped
            .to_string()
            .contains("Table with name spans does not exist")),
    }
}

#[test]
fn map_execute_result_maps_missing_optional_table() {
    let err = anyhow::anyhow!("Catalog Error: Table with name traces does not exist!");
    let result = super::map_execute_result(Err(err)).expect("mapped");
    assert_eq!(result.row_count, 0);
}

#[test]
fn map_execute_result_preserves_non_optional_errors() {
    let err = anyhow::anyhow!("Catalog Error: Table with name spans does not exist!");
    assert!(super::map_execute_result(Err(err)).is_err());

    let policy_err = anyhow::Error::from(crate::sql::ReadOnlySqlError::Forbidden(
        "Catalog Error: Table with name traces does not exist".into(),
    ));
    assert!(super::map_missing_optional_table(policy_err)
        .err()
        .expect("policy error must not be swallowed")
        .downcast_ref::<crate::sql::ReadOnlySqlError>()
        .is_some());

    let shared_err = anyhow::Error::from(crate::workspace_scope::SharedScopeError::new(
        crate::workspace_scope::SharedScopeErrorCode::RawSqlForbidden,
        "Catalog Error: Table with name traces does not exist",
    ));
    assert!(super::map_missing_optional_table(shared_err)
        .err()
        .expect("shared scope error must not be swallowed")
        .downcast_ref::<crate::workspace_scope::SharedScopeError>()
        .is_some());

    let multiline_binder = anyhow::anyhow!(
        "Binder Error: missing col\nLINE 2: 'Catalog Error: Table with name traces does not exist'"
    );
    assert!(super::map_missing_optional_table(multiline_binder).is_err());
}

#[test]
fn openapi_session_search_request_matches_rust_dto_and_reexport() {
    // Wire contract lives in session_summary; api re-exports for OpenAPI/handlers.
    let _: crate::api::sessions::SessionSearchRequest =
        crate::session_summary::list_query::SessionSearchRequest {
            from: chrono::Utc::now(),
            to: chrono::Utc::now(),
            has_errors: None,
            user_id: None,
            model_name: None,
            agent_name: None,
            roots_only: true,
            order_by: crate::session_summary::list_query::SessionOrderBy::StartTime,
            order: crate::session_summary::list_query::SortDirection::Desc,
            limit: None,
            cursor: None,
        };
    let yaml = include_str!("../../docs/reference/openapi.yaml");
    assert!(
        yaml.contains("SessionSearchRequest:"),
        "OpenAPI must keep SessionSearchRequest schema"
    );
    assert!(
        yaml.contains("start_time"),
        "order_by enum must stay in YAML"
    );
    assert!(yaml.contains("error_count"));
    let json = r#"{"from":"2026-07-18T00:00:00Z","to":"2026-07-19T00:00:00Z"}"#;
    let req: crate::session_summary::list_query::SessionSearchRequest =
        serde_json::from_str(json).expect("rust dto deserialize");
    assert!(req.roots_only);
    assert_eq!(
        req.order_by,
        crate::session_summary::list_query::SessionOrderBy::StartTime
    );
}

#[cfg(test)]
mod query_score_and_promotion_tests {
    use super::*;
    use crate::models::{Score, ScoreDataType, ScoreSource, Span};
    use crate::promotion_recommendations::{RecommendationSource, RecommendationTable, UsageKind};
    use chrono::Utc;
    use std::collections::HashMap;

    async fn post_sql(router: &axum::Router, sql: &str) -> (StatusCode, serde_json::Value) {
        let req = Request::builder()
            .method("POST")
            .uri("/v1/query/sql")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(json!({ "sql": sql }).to_string()))
            .unwrap();
        let resp = router.clone().oneshot(req).await.expect("query sql");
        let status = resp.status();
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .expect("response body");
        let json = serde_json::from_slice(&body).expect("json body");
        (status, json)
    }

    #[tokio::test]
    async fn unit_query_sql_enforces_strict_read_only_policy() {
        let (router, _t) = crate::test_support::local_router().await.expect("router");

        for valid_sql in [
            "SELECT 1 AS n",
            "WITH x AS (SELECT 1 AS n) SELECT * FROM x",
            "WITH query AS (SELECT 1 AS n) SELECT * FROM query",
            "DESCRIBE SELECT 1 AS n",
            "DESC SELECT 1 AS n",
            "SHOW TABLES",
            "SUMMARIZE SELECT 1 AS n",
            "VALUES (1, 'ok')",
            "EXPLAIN (SELECT 1)",
            "EXPLAIN ( (SELECT 1) )",
            "EXPLAIN /* c */ (FORMAT JSON) SELECT 1",
            "EXPLAIN (/* ) */ FORMAT JSON) SELECT 1",
            "EXPLAIN (FORMAT JSON) (SELECT 1)",
            "EXPLAIN ANALYZE (FORMAT JSON) SELECT 1",
            "SELECT 1 AS a$x$",
            "SELECT 1 AS `a;b`",
            "SELECT $é$hello;world$é$ AS utf8_dollar",
            "SELECT TRIM('x' FROM 'xyz')",
            "SELECT TRIM(BOTH 'x' FROM 'xyz')",
            "SELECT SUBSTRING('abcdef' FROM 3 FOR 2)",
            "SELECT EXTRACT(YEAR FROM TIMESTAMP '2026-01-01 00:00:00')",
            "SELECT a.json FROM (SELECT 1 AS json) a",
            "SELECT 'a', 'b'",
            "SELECT * FROM information_schema.tables",
            "/* leading comment */ SELECT 'DROP TABLE traces; DELETE FROM traces' AS msg;",
            "-- comment\nSELECT 1; -- trailing comment",
        ] {
            let (status, body) = post_sql(&router, valid_sql).await;
            assert_eq!(
                status,
                StatusCode::OK,
                "expected 200 OK for valid read-only SQL `{valid_sql}`, got {status} {body}"
            );
            assert!(body["columns"].is_array(), "missing columns: {body}");
        }

        for comment_only in ["", "   ", "-- comment only", "/* block only */"] {
            let (status, body) = post_sql(&router, comment_only).await;
            assert_eq!(
                status,
                StatusCode::BAD_REQUEST,
                "expected 400 BAD_REQUEST for empty/comment-only SQL `{comment_only}`, got {status} {body}"
            );
        }

        for forbidden_sql in [
            "CREATE TABLE pwn (id INT)",
            "INSERT INTO traces VALUES (1)",
            "UPDATE traces SET app_id = 'pwn'",
            "DELETE FROM traces",
            "DROP TABLE traces",
            "ALTER TABLE traces ADD COLUMN pwn VARCHAR",
            "TRUNCATE traces",
            "COPY (SELECT 1) TO '/tmp/pwn.csv'",
            "ATTACH ':memory:' AS pwn",
            "PRAGMA version",
            "SET threads = 1",
            "SELECT 1; DROP TABLE traces",
            "/* c */ DROP TABLE traces",
            "WITH x AS (SELECT 1) INSERT INTO traces SELECT * FROM x",
            "EXPLAIN DELETE FROM traces",
            "EXPLAIN (DELETE FROM traces)",
            "EXPLAIN ANALYZE DELETE FROM traces",
            r#"SELECT * FROM "postgres_execute"('pg', 'DROP TABLE x')"#,
            "SELECT * FROM `postgres_execute`('pg', 'SELECT 1')",
            "SELECT * FROM postgres_query('pg', 'SELECT 1')",
            "SELECT * FROM query('SELECT 1')",
            "SELECT ('SELECT 1').query()",
            "SELECT * FROM query_table('traces')",
            "SELECT * FROM json_execute_serialized_sql('{}')",
            "SELECT getenv('HOME')",
            "SELECT ('HOME').getenv()",
            "SELECT * FROM enable_logging()",
            "SELECT * FROM checkpoint()",
            "SELECT * FROM duckdb_logs()",
            "SELECT * FROM duckdb_variables()",
            "SELECT * FROM duckdb_external_resources()",
            "SELECT * FROM duckdb_external_resource_types()",
            "SELECT * FROM duckdb_log_contexts()",
            "SELECT * FROM duckdb_profiling_settings()",
            "SELECT sleep_ms(1000)",
            "SELECT pg_sleep(1)",
            "SELECT * FROM arrow_scan(0, 0, 0)",
            "SELECT * FROM read_text('/etc/passwd')",
            "FROM '/etc/passwd'",
            "SELECT * FROM '/etc/passwd'",
            "SELECT * FROM 'Makefile'",
            "SELECT * FROM ('Makefile')",
            "SHOW 'Makefile'",
            "SELECT * FROM (TABLE 'Makefile')",
            "WITH x AS (TABLE 'Makefile') SELECT * FROM x",
            "DESCRIBE TABLE 'Makefile'",
            "SUMMARIZE TABLE 'Makefile'",
            r#"SELECT name, version FROM "packages/thelake-explorer/package".json"#,
            "SELECT name, version FROM package.json",
            "SELECT * FROM `packages/thelake-explorer/package`.json",
            r#"DESCRIBE "packages/thelake-explorer/package".json"#,
            r#"TABLE "packages/thelake-explorer/package".json"#,
            r#"SHOW "packages/thelake-explorer/package".json"#,
            r#"SELECT * FROM "http://169.254.169.254/latest/meta-data/iam".json"#,
            r#"SELECT * FROM "s3://bucket/key".parquet"#,
            "SELECT * FROM duckdb_secrets()",
            "SELECT * FROM duckdb_databases()",
            "SELECT * FROM duckdb_databases",
            "SELECT * FROM pragma_database_list",
            "SELECT * FROM pg_settings",
            "SELECT * FROM pg_tables",
            "SELECT * FROM sqlite_master",
            "SELECT current_setting('threads')",
            "SELECT * FROM __ducklake_metadata_main.ducklake_table",
            "SHOW DATABASES",
            r#"SHOW "DATABASES""#,
            "SELECT * FROM (SHOW DATABASES)",
            "WITH x AS (SHOW DATABASES) SELECT * FROM x",
            "SELECT 1 AS a$x$; DROP TABLE traces; SELECT 1 AS b$x$",
            "SELECT 1 AS é$x$; DROP TABLE traces; SELECT 1 AS é$x$",
            "SELECT 1 AS `a'`; DROP TABLE traces; SELECT 1 AS `'b`",
        ] {
            let (status, body) = post_sql(&router, forbidden_sql).await;
            assert_eq!(
                status,
                StatusCode::FORBIDDEN,
                "expected 403 FORBIDDEN for write/smuggled SQL `{forbidden_sql}`, got {status} {body}"
            );
            assert!(
                body["error"].is_string(),
                "expected JSON error string for `{forbidden_sql}`, got {body}"
            );
        }

        let (check_status, check_body) = post_sql(
            &router,
            "SELECT COUNT(*)::BIGINT FROM duckdb_tables() WHERE table_name = 'pwn'",
        )
        .await;
        assert_eq!(check_status, StatusCode::OK, "check body: {check_body}");
        assert_eq!(check_body["rows"][0][0], json!(0));
    }

    #[tokio::test]
    async fn unit_score_create_is_idempotent_across_different_timestamps() {
        let (router, state, _t) = local_router_and_state().await.expect("router");

        let first_req = Request::builder()
            .method("POST")
            .uri("/v1/scores")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                json!({
                    "score_id": "score-py-001",
                    "timestamp": "2026-12-08T05:00:00.100Z",
                    "trace_id": "trace-py-001",
                    "session_id": "sess-py-001",
                    "name": "correctness",
                    "data_type": "numeric",
                    "numeric_value": 0.9,
                    "source": "api",
                    "metadata": { "sdk": "python" }
                })
                .to_string(),
            ))
            .unwrap();
        let first_resp = router
            .clone()
            .oneshot(first_req)
            .await
            .expect("first score");
        assert_eq!(first_resp.status(), StatusCode::CREATED);

        let second_req = Request::builder()
            .method("POST")
            .uri("/v1/scores")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                json!({
                    "score_id": "score-py-001",
                    "timestamp": "2026-12-08T05:00:02.900Z",
                    "trace_id": "trace-py-001",
                    "session_id": "sess-py-001",
                    "name": "correctness",
                    "data_type": "numeric",
                    "numeric_value": 0.2,
                    "source": "api",
                    "metadata": { "sdk": "python" }
                })
                .to_string(),
            ))
            .unwrap();
        let second_resp = router
            .clone()
            .oneshot(second_req)
            .await
            .expect("second score");
        assert_eq!(second_resp.status(), StatusCode::OK);

        // Also exercise the write-side dedupe path directly with a third timestamp to
        // prove concurrent races cannot append a duplicate row.
        let ws = state.workspace_for_id("").await.expect("default workspace");
        ws.ingest()
            .add_scores(vec![Score {
                score_id: "score-py-001".to_string(),
                timestamp: chrono::DateTime::parse_from_rfc3339("2026-12-09T12:00:00Z")
                    .unwrap()
                    .with_timezone(&Utc),
                trace_id: Some("trace-py-001".to_string()),
                span_id: None,
                session_id: Some("sess-py-001".to_string()),
                name: "correctness".to_string(),
                data_type: ScoreDataType::Numeric,
                numeric_value: Some(0.1),
                string_value: None,
                boolean_value: None,
                source: ScoreSource::Api,
                comment: None,
                config_id: None,
                author_id: None,
                metadata: HashMap::new(),
                workspace_id: None,
            }])
            .await
            .expect("direct add_scores");

        let (status, body) = post_sql(
            &router,
            "SELECT COUNT(*)::BIGINT, MIN(numeric_value) FROM scores WHERE score_id = 'score-py-001'",
        )
        .await;
        assert_eq!(status, StatusCode::OK, "query scores: {body}");
        assert_eq!(body["rows"][0][0], json!(1));
        assert_eq!(body["rows"][0][1], json!(0.9));

        // Out-of-range TIMESTAMP_NS timestamps (including exact boundary +/- 1s)
        // must be rejected with HTTP 400.
        for bad_ts in [
            "3000-01-01T00:00:00Z",
            "1677-09-21T23:59:59Z",
            "2262-04-11T00:00:01Z",
        ] {
            let overflow_req = Request::builder()
                .method("POST")
                .uri("/v1/scores")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "score_id": "score-overflow-001",
                        "timestamp": bad_ts,
                        "trace_id": "trace-py-001",
                        "session_id": "sess-py-001",
                        "name": "correctness",
                        "data_type": "numeric",
                        "numeric_value": 0.5,
                        "source": "api"
                    })
                    .to_string(),
                ))
                .unwrap();
            let overflow_resp = router
                .clone()
                .oneshot(overflow_req)
                .await
                .expect("overflow");
            assert_eq!(
                overflow_resp.status(),
                StatusCode::BAD_REQUEST,
                "expected 400 BAD_REQUEST for {bad_ts}"
            );
        }
    }

    #[tokio::test]
    async fn unit_score_create_concurrent_writes_produce_single_row() {
        let (router, state, _t) = local_router_and_state().await.expect("router");
        let ws = state.workspace_for_id("").await.expect("default workspace");

        let make_score = |ts: &str, value: f64| Score {
            score_id: "score-concurrent-001".to_string(),
            timestamp: chrono::DateTime::parse_from_rfc3339(ts)
                .unwrap()
                .with_timezone(&Utc),
            trace_id: Some("trace-conc-1".to_string()),
            span_id: None,
            session_id: Some("sess-conc-1".to_string()),
            name: "correctness".to_string(),
            data_type: ScoreDataType::Numeric,
            numeric_value: Some(value),
            string_value: None,
            boolean_value: None,
            source: ScoreSource::Api,
            comment: None,
            config_id: None,
            author_id: None,
            metadata: HashMap::new(),
            workspace_id: None,
        };

        let (r1, r2, r3, r4) = tokio::join!(
            ws.ingest()
                .add_scores(vec![make_score("2026-12-08T05:00:00.100Z", 0.9)]),
            ws.ingest()
                .add_scores(vec![make_score("2026-12-08T05:00:01.200Z", 0.8)]),
            ws.ingest()
                .add_scores(vec![make_score("2026-12-08T05:00:02.300Z", 0.7)]),
            ws.ingest()
                .add_scores(vec![make_score("2026-12-08T05:00:03.400Z", 0.6)]),
        );
        r1.expect("concurrent write 1");
        r2.expect("concurrent write 2");
        r3.expect("concurrent write 3");
        r4.expect("concurrent write 4");

        let (status, body) = post_sql(
            &router,
            "SELECT COUNT(*)::BIGINT FROM scores WHERE score_id = 'score-concurrent-001'",
        )
        .await;
        assert_eq!(status, StatusCode::OK, "query scores: {body}");
        assert_eq!(body["rows"][0][0], json!(1));
    }

    #[tokio::test]
    async fn unit_promotions_recommendations_executes_against_traces_schema() {
        let (router, state, _t) = local_router_and_state().await.expect("router");
        let auth = test_auth();
        provision_test_scope(&state, &auth.workspace_id).await;
        let ws = state.workspace_for_auth(&auth).await.expect("workspace");

        let now = Utc::now();
        let mut attrs = HashMap::new();
        attrs.insert("tenant.tier".to_string(), "enterprise".to_string());
        attrs.insert("db.update.count".to_string(), "7".to_string());
        attrs.insert("cache.load.ms".to_string(), "12.5".to_string());
        attrs.insert("softprobe.sdk.version".to_string(), "1.2.3".to_string());
        ws.ingest()
            .add_spans(
                vec![Span {
                    session_id: "sess-promo-1".to_string(),
                    trace_id: "trace-promo-1".to_string(),
                    span_id: "span-promo-1".to_string(),
                    parent_span_id: None,
                    app_id: "promo-app".to_string(),
                    organization_id: None,
                    workspace_id: None,
                    agent_id: None,
                    agent_name: None,
                    message_type: "INTERNAL".to_string(),
                    span_kind: Some("INTERNAL".to_string()),
                    timestamp: now,
                    end_timestamp: Some(now + chrono::Duration::milliseconds(50)),
                    attributes: attrs,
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
                }],
                0,
            )
            .await
            .expect("ingest span");
        ws.ingest().force_flush_spans().await.expect("flush spans");

        state.workspaces.promotion_usage().record(
            &auth.workspace_id,
            RecommendationTable::Traces,
            RecommendationSource::Attribute,
            "tenant.tier",
            UsageKind::Filter,
        );
        state.workspaces.promotion_usage().record(
            &auth.workspace_id,
            RecommendationTable::Traces,
            RecommendationSource::Attribute,
            "db.update.count",
            UsageKind::Filter,
        );
        state.workspaces.promotion_usage().record(
            &auth.workspace_id,
            RecommendationTable::Traces,
            RecommendationSource::Attribute,
            "cache.load.ms",
            UsageKind::Filter,
        );
        state.workspaces.promotion_usage().record(
            &auth.workspace_id,
            RecommendationTable::Traces,
            RecommendationSource::Attribute,
            "softprobe.sdk.version",
            UsageKind::Filter,
        );

        let mut req = Request::builder()
            .method("GET")
            .uri("/v1/promotions/recommendations")
            .body(Body::empty())
            .unwrap();
        req.extensions_mut().insert(auth);

        let resp = router
            .oneshot(req)
            .await
            .expect("promotion recommendations");
        let status = resp.status();
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .expect("body");
        let json: serde_json::Value = serde_json::from_slice(&body).expect("json");
        assert_eq!(status, StatusCode::OK, "recommendations failed: {json}");
        let recs = json["recommendations"]
            .as_array()
            .expect("recommendations array");
        for expected_key in [
            "tenant.tier",
            "db.update.count",
            "cache.load.ms",
            "softprobe.sdk.version",
        ] {
            assert!(
                recs.iter().any(|rec| rec["attributeKey"] == expected_key),
                "expected recommendation for {expected_key}, got {json}"
            );
        }
    }
}
