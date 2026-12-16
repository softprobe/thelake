//! HTTP contract: ingest → dirty → `reduce_workspace` → `sessions/search`.
//!
//! Covers every list filter against rows the reducer wrote (not hand-seeded
//! SQL). Summary path must not return spans/details; detail still reads lake.
//!
//! Requires ducklake-postgres (`make setup` / `make test-e2e`).

use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use axum::Router;
use chrono::{Duration as ChronoDuration, Utc};
use http_body_util::BodyExt;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::InstrumentationScope;
use opentelemetry_proto::tonic::resource::v1::Resource;
use opentelemetry_proto::tonic::trace::v1::{span, ResourceSpans, ScopeSpans, Span, Status};
use prost::Message;
use serde_json::{json, Value};
use softprobe_runtime::api::AppState;
use softprobe_runtime::authn::WorkspaceAuth;
use softprobe_runtime::config::Config;
use softprobe_runtime::models::attr_keys::{gen_ai, resource, sp};
use softprobe_runtime::session_summary::ensure_session_summary_tables;
use softprobe_runtime::workspace::ScopeProvisioningRequest;
use softprobe_runtime::workspace_scope::{WorkspaceScopeMode, DEFAULT_WORKSPACE_ID};
use std::sync::Arc;
use tempfile::TempDir;
use tower::ServiceExt;
use uuid::Uuid;

use crate::util::config::apply_workspace_scope_mode;
use crate::util::otlp::{double_kv, int_kv, string_kv};

fn postgres_summary_config(temp: &TempDir, metadata_schema: String) -> Config {
    let mut config = Config::default();
    config.maintenance.enabled = false;
    config.shrink_pools_for_tests();
    config.query.cache_dir = Some(temp.path().join("cache").to_string_lossy().into());

    config.ducklake.metadata_path =
        "host=localhost port=5432 dbname=ducklake user=ducklake password=ducklake".to_string();
    config.ducklake.catalog_alias = "softprobe".to_string();
    config.ducklake.metadata_schema = metadata_schema;
    config.ducklake.data_path = temp.path().join("data").to_string_lossy().into();
    config.ducklake.data_inlining_row_limit = Some(0);
    apply_workspace_scope_mode(&mut config);

    config.ingest.flush_interval_seconds = 2;
    // Postgres catalog ⇒ session_summary always active.
    config
}

async fn pg_reachable() -> bool {
    matches!(
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            tokio_postgres::connect(
                "host=localhost port=5432 dbname=ducklake user=ducklake password=ducklake",
                tokio_postgres::NoTls,
            ),
        )
        .await,
        Ok(Ok(_))
    )
}

async fn catalog_client(state: &AppState) -> tokio_postgres::Client {
    let metadata_path = state.workspaces.config().ducklake.metadata_path.clone();
    let (client, connection) = tokio_postgres::connect(&metadata_path, tokio_postgres::NoTls)
        .await
        .expect("connect ducklake postgres");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
}

async fn build_summary_router(
    metadata_schema: String,
) -> Option<(Router, AppState, TempDir, String)> {
    build_summary_router_with_inlining(metadata_schema, 0).await
}

async fn build_summary_router_with_inlining(
    metadata_schema: String,
    data_inlining_row_limit: u64,
) -> Option<(Router, AppState, TempDir, String)> {
    if !pg_reachable().await {
        return None;
    }
    let temp = TempDir::new().expect("tempdir");
    let mut config = postgres_summary_config(&temp, metadata_schema.clone());
    config.ducklake.data_inlining_row_limit = Some(data_inlining_row_limit);
    let config = Arc::new(config);
    let (router, state) = softprobe_runtime::api::create_router(config, None)
        .await
        .expect("router");

    let client = catalog_client(&state).await;
    ensure_session_summary_tables(&client, &metadata_schema)
        .await
        .expect("ensure summary ddl");
    let q = format!("\"{}\"", metadata_schema.replace('"', "\"\""));
    let _ = client
        .execute(
            &format!("TRUNCATE {q}.session_summary, {q}.session_summary_dirty"),
            &[],
        )
        .await;

    Some((router, state, temp, metadata_schema))
}

async fn response_json(resp: axum::response::Response<Body>) -> Value {
    let body = resp
        .into_body()
        .collect()
        .await
        .expect("read body")
        .to_bytes();
    serde_json::from_slice(&body).expect("json body")
}

async fn ingest(router: &Router, req: ExportTraceServiceRequest) {
    let mut buf = Vec::new();
    req.encode(&mut buf).unwrap();
    let http = Request::builder()
        .method("POST")
        .uri("/v1/traces")
        .header(header::CONTENT_TYPE, "application/x-protobuf")
        .body(Body::from(buf))
        .unwrap();
    assert_eq!(
        router.clone().oneshot(http).await.unwrap().status(),
        StatusCode::OK
    );
}

fn test_workspace_auth(workspace_id: &str, agent_id: Option<&str>) -> WorkspaceAuth {
    WorkspaceAuth {
        workspace_id: workspace_id.to_string(),
        bucket_name: "capture-test".to_string(),
        dataset_id: "capture-test".to_string(),
        agent_id: agent_id.map(str::to_string),
        agent_name: agent_id.map(|_| "Agent A".to_string()),
    }
}

async fn ingest_as_agent(router: &Router, workspace_id: &str, req: ExportTraceServiceRequest) {
    let mut buf = Vec::new();
    req.encode(&mut buf).unwrap();
    let mut http = Request::builder()
        .method("POST")
        .uri("/v1/traces")
        .header(header::CONTENT_TYPE, "application/x-protobuf")
        .body(Body::from(buf))
        .unwrap();
    http.extensions_mut()
        .insert(test_workspace_auth(workspace_id, Some("agent-a")));
    let response = router.clone().oneshot(http).await.unwrap();
    let status = response.status();
    let body = response_json(response).await;
    assert_eq!(status, StatusCode::OK, "Agent OTLP ingest: {body}");
}

async fn flush(state: &AppState) {
    flush_for_workspace(state, "").await;
}

async fn flush_for_workspace(state: &AppState, workspace_id: &str) {
    state
        .workspace_for_id(workspace_id)
        .await
        .expect("workspace context")
        .ingest()
        .force_flush_spans()
        .await
        .expect("flush");
}

/// Run the same pipeline the leased job runs (claim dirty → lake agg → UPSERT).
async fn run_reduce(state: &AppState) -> usize {
    run_reduce_for_workspace(state, DEFAULT_WORKSPACE_ID).await
}

async fn run_reduce_for_workspace(state: &AppState, workspace_id: &str) -> usize {
    let cfg = &state.workspaces.config().session_summary;
    let maintenance = state
        .workspaces
        .maintenance_engine()
        .await
        .expect("maintenance engine");
    maintenance
        .reduce_session_summary_for_key(workspace_id, cfg.max_sessions_per_reduce)
        .await
        .expect("reduce_session_summary")
}

async fn dirty_count(state: &AppState, schema: &str) -> i64 {
    let client = catalog_client(&state).await;
    let q = format!("\"{}\"", schema.replace('"', "\"\""));
    client
        .query_one(
            &format!("SELECT count(*)::bigint FROM {q}.session_summary_dirty"),
            &[],
        )
        .await
        .expect("dirty count")
        .get(0)
}

async fn search(router: &Router, body: Value) -> Value {
    let (status, v) = search_raw(router, body.clone()).await;
    assert_eq!(status, StatusCode::OK, "{body} → {v}");
    v
}

async fn search_as_workspace(router: &Router, body: Value, workspace_id: &str) -> Value {
    let mut req = Request::builder()
        .method("POST")
        .uri("/v1/sessions/search")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    req.extensions_mut()
        .insert(test_workspace_auth(workspace_id, None));
    let resp = router.clone().oneshot(req).await.expect("search");
    let status = resp.status();
    let value = response_json(resp).await;
    assert_eq!(status, StatusCode::OK, "{body} → {value}");
    value
}

async fn search_raw(router: &Router, body: Value) -> (StatusCode, Value) {
    let req = Request::builder()
        .method("POST")
        .uri("/v1/sessions/search")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let resp = router.clone().oneshot(req).await.expect("search");
    let status = resp.status();
    (status, response_json(resp).await)
}

fn session_ids(v: &Value) -> Vec<&str> {
    v["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| i["session_id"].as_str().unwrap())
        .collect()
}

fn assert_summary_only_item(item: &Value) {
    assert!(item.get("session_id").is_some());
    assert!(item.get("span_count").is_some());
    assert!(item.get("error_count").is_some());
    assert!(item.get("traces").is_none(), "list must not return traces");
    assert!(item.get("scores").is_none(), "list must not return scores");
    assert!(
        item.get("observations").is_none(),
        "list must not return observations"
    );
    assert!(item.get("spans").is_none(), "list must not return spans");
}

/// Search window covering the recent fixture (and excluding sess-old).
fn window() -> Value {
    let now = Utc::now();
    json!({
        "from": (now - ChronoDuration::hours(2)).to_rfc3339(),
        "to": (now + ChronoDuration::minutes(5)).to_rfc3339(),
        "order_by": "start_time",
        "order": "desc",
        "limit": 50
    })
}

struct SpanSpec {
    session_id: &'static str,
    trace: u8,
    /// Seconds before `now` for start (larger = older).
    start_ago_s: i64,
    duration_s: i64,
    error: bool,
    agent: &'static str,
    user: &'static str,
    model: &'static str,
    tokens: i64,
    cost: f64,
}

fn llm_span(spec: &SpanSpec) -> ExportTraceServiceRequest {
    let end = Utc::now() - ChronoDuration::seconds(spec.start_ago_s);
    let start = end - ChronoDuration::seconds(spec.duration_s);
    ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(Resource {
                attributes: vec![string_kv(resource::SERVICE_NAME, "llm-gateway")],
                ..Default::default()
            }),
            scope_spans: vec![ScopeSpans {
                scope: Some(InstrumentationScope {
                    name: "softprobe.llm".to_string(),
                    ..Default::default()
                }),
                spans: vec![Span {
                    trace_id: vec![spec.trace; 16],
                    span_id: vec![spec.trace.wrapping_add(0x40); 8],
                    parent_span_id: vec![],
                    name: "chat.completions".to_string(),
                    kind: span::SpanKind::Client as i32,
                    start_time_unix_nano: start.timestamp_nanos_opt().unwrap() as u64,
                    end_time_unix_nano: end.timestamp_nanos_opt().unwrap() as u64,
                    attributes: vec![
                        string_kv(sp::SESSION_ID, spec.session_id),
                        string_kv(sp::OBSERVATION_TYPE, "generation"),
                        string_kv(sp::AGENT_NAME, spec.agent),
                        string_kv(sp::USER_ID, spec.user),
                        string_kv(gen_ai::REQUEST_MODEL, spec.model),
                        string_kv(gen_ai::PROVIDER_NAME, "test"),
                        int_kv(gen_ai::USAGE_INPUT_TOKENS, spec.tokens / 2),
                        int_kv(gen_ai::USAGE_OUTPUT_TOKENS, spec.tokens / 2),
                        int_kv(gen_ai::USAGE_TOTAL_TOKENS, spec.tokens),
                        double_kv(sp::COST_TOTAL, spec.cost),
                    ],
                    status: Some(Status {
                        code: if spec.error { 2 } else { 1 },
                        message: if spec.error {
                            "boom".into()
                        } else {
                            String::new()
                        },
                    }),
                    ..Default::default()
                }],
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    }
}

/// In-window sessions for filter matrix; sess-old is far outside `window()`.
fn filter_fixture() -> [SpanSpec; 4] {
    [
        SpanSpec {
            session_id: "sess-ok",
            trace: 0xa1,
            start_ago_s: 300,
            duration_s: 50,
            error: false,
            agent: "agent-a",
            user: "u1",
            model: "gpt-4o",
            tokens: 100,
            cost: 0.1,
        },
        SpanSpec {
            session_id: "sess-err",
            trace: 0xa2,
            start_ago_s: 200,
            duration_s: 100,
            error: true,
            agent: "agent-b",
            user: "u2",
            model: "claude",
            tokens: 200,
            cost: 0.2,
        },
        SpanSpec {
            session_id: "sess-mix",
            trace: 0xa3,
            start_ago_s: 100,
            duration_s: 50,
            error: true,
            agent: "agent-a",
            user: "u1",
            model: "claude",
            tokens: 50,
            cost: 0.05,
        },
        SpanSpec {
            session_id: "sess-old",
            trace: 0xa4,
            // Outside the 2h search window but same UTC day as the others so a
            // coalesced DuckLake flush (same record_date) still succeeds.
            start_ago_s: 3 * 3600,
            duration_s: 10,
            error: true,
            agent: "agent-a",
            user: "u1",
            model: "gpt-4o",
            tokens: 999,
            cost: 9.0,
        },
    ]
}

async fn ingest_filter_fixture(router: &Router) {
    for (i, spec) in filter_fixture().iter().enumerate() {
        let mut req = llm_span(spec);
        let span = &mut req.resource_spans[0].scope_spans[0].spans[0];
        span.span_id = vec![0xb0 + i as u8; 8];
        ingest(router, req).await;

        // Reduce resolves agent_name from typed `agent_name` or an agent span's
        // message_type (not attributes['sp.agent.name']). Emit an agent span
        // without usage attrs so token SUMs stay generation-only.
        let mut agent = llm_span(spec);
        {
            let span = &mut agent.resource_spans[0].scope_spans[0].spans[0];
            span.name = spec.agent.to_string();
            span.span_id = vec![0xc0 + i as u8; 8];
            span.attributes.retain(|kv| {
                kv.key == sp::SESSION_ID
                    || kv.key == sp::OBSERVATION_TYPE
                    || kv.key == sp::AGENT_NAME
            });
            for kv in &mut span.attributes {
                if kv.key == sp::OBSERVATION_TYPE {
                    *kv = string_kv(sp::OBSERVATION_TYPE, "agent");
                }
            }
        }
        ingest(router, agent).await;

        // sess-err gets a second ERROR generation so error_count=2.
        if spec.session_id == "sess-err" {
            let mut extra = llm_span(spec);
            let span = &mut extra.resource_spans[0].scope_spans[0].spans[0];
            span.span_id = vec![0xee; 8];
            span.trace_id = vec![0xa2; 16];
            span.trace_id[0] = 0x02;
            let end = Utc::now() - ChronoDuration::seconds(spec.start_ago_s - 10);
            let start = end - ChronoDuration::seconds(5);
            span.start_time_unix_nano = start.timestamp_nanos_opt().unwrap() as u64;
            span.end_time_unix_nano = end.timestamp_nanos_opt().unwrap() as u64;
            ingest(router, extra).await;
        }
    }
}

#[tokio::test]
async fn http_session_summary_empty_before_reduce_ignores_lake() {
    let suffix = Uuid::new_v4().to_string().replace('-', "_");
    let schema = format!("thelake_ss_http_empty_{suffix}");
    let Some((router, state, _temp, schema)) = build_summary_router(schema).await else {
        eprintln!("skip: ducklake-postgres not reachable");
        return;
    };

    ingest(&router, llm_span(&filter_fixture()[0])).await;
    flush(&state).await;
    assert!(
        dirty_count(&state, &schema).await >= 1,
        "flush must dirty the session before reduce"
    );

    let v = search(&router, window()).await;
    assert!(
        v["items"].as_array().unwrap().is_empty(),
        "pre-reduce must not fall back to lake: {v}"
    );
}

#[tokio::test]
async fn http_session_summary_writer_reducer_rebuild_and_maintenance_overlap() {
    let suffix = Uuid::new_v4().simple().to_string();
    let schema = format!("thelake_ss_overlap_{suffix}");
    let Some((router, state, _temp, schema)) = build_summary_router(schema).await else {
        eprintln!("skip: ducklake-postgres not reachable");
        return;
    };
    let mut initial = filter_fixture().into_iter().next().expect("fixture");
    initial.session_id = "overlap-initial";
    initial.trace = 0xb1;
    ingest(&router, llm_span(&initial)).await;
    flush(&state).await;

    let late = SpanSpec {
        session_id: "overlap-late",
        trace: 0xb2,
        start_ago_s: 20,
        duration_s: 5,
        error: false,
        agent: "agent-overlap",
        user: "u-overlap",
        model: "gpt-4o",
        tokens: 12,
        cost: 0.01,
    };
    let maintenance = state
        .workspaces
        .maintenance_engine()
        .await
        .expect("maintenance engine");
    let cfg = state.workspaces.config().session_summary.clone();
    let rebuild_from = Utc::now() - ChronoDuration::hours(2);
    let rebuild_to = Utc::now() + ChronoDuration::minutes(5);
    let reduce_engine = maintenance.clone();
    let rebuild_engine = maintenance.clone();
    let writer_router = router.clone();
    let writer_state = state.clone();
    let writer = async move {
        ingest(&writer_router, llm_span(&late)).await;
        flush(&writer_state).await;
    };
    let (reduced, rebuilt, maintained, ()) = tokio::join!(
        reduce_engine.reduce_session_summary_for_key(
            softprobe_runtime::workspace_scope::DEFAULT_WORKSPACE_ID,
            cfg.max_sessions_per_reduce,
        ),
        rebuild_engine.rebuild_session_summary_for_key(
            softprobe_runtime::workspace_scope::DEFAULT_WORKSPACE_ID,
            rebuild_from,
            rebuild_to,
            cfg.max_reduce_span_seconds
        ),
        maintenance.run_pass(),
        writer,
    );
    reduced.expect("overlapping reducer");
    rebuilt.expect("overlapping rebuild");
    maintained.expect("overlapping maintenance");

    let registry = catalog_client(&state).await;
    let maintenance_scope = registry
        .query_one(
            &format!(
                "SELECT scope_key, compaction_enabled, metadata_enabled, reader_safety_grace_seconds \
                 FROM {schema}.maintenance_scope_config WHERE lease_epoch = 0"
            ),
            &[],
        )
        .await
        .expect("read maintenance configuration");
    let scope_key: String = maintenance_scope.get(0);
    assert!(!maintenance_scope.get::<_, bool>(1));
    assert!(maintenance_scope.get::<_, bool>(2));
    assert_eq!(
        maintenance_scope.get::<_, i64>(3),
        state
            .workspaces
            .config()
            .maintenance
            .reader_safety_grace_seconds as i64
    );
    for (table_name, action, expected_status) in [
        ("traces", "merge", "skipped"),
        ("*", "expire_snapshots", "completed"),
        ("*", "cleanup_scheduled_files", "completed"),
    ] {
        let status: String = registry
            .query_one(
                &format!(
                    "SELECT status FROM {schema}.maintenance_outcome \
                     WHERE scope_key = $1 AND table_name = $2 AND action = $3"
                ),
                &[&scope_key, &table_name, &action],
            )
            .await
            .unwrap_or_else(|error| panic!("read maintenance outcome {action}: {error}"))
            .get(0);
        assert_eq!(status, expected_status, "unexpected {action} outcome");
    }

    // Drain any dirty row created while the first reducer/rebuild was in
    // flight. A write racing publication must remain visible to a later pass.
    for _ in 0..4 {
        run_reduce(&state).await;
        if dirty_count(&state, &schema).await == 0 {
            break;
        }
    }
    assert_eq!(
        dirty_count(&state, &schema).await,
        0,
        "dirty work must drain after overlap"
    );
    let results = search(&router, window()).await;
    let ids = session_ids(&results);
    assert!(
        ids.contains(&"overlap-initial"),
        "initial session missing: {results}"
    );
    assert!(
        ids.contains(&"overlap-late"),
        "concurrent write missing: {results}"
    );
}

#[tokio::test]
async fn http_ingest_reduce_list_every_filter() {
    let suffix = Uuid::new_v4().to_string().replace('-', "_");
    let schema = format!("thelake_ss_http_filt_{suffix}");
    let Some((router, state, _temp, schema)) = build_summary_router(schema).await else {
        eprintln!("skip: ducklake-postgres not reachable");
        return;
    };

    ingest_filter_fixture(&router).await;
    flush(&state).await;
    let dirty_n = dirty_count(&state, &schema).await;
    assert!(
        dirty_n >= 3,
        "expected dirty rows for in-window sessions, got {dirty_n}"
    );

    let reduced = run_reduce(&state).await;
    assert!(
        reduced >= 3,
        "reduce must write in-window sessions, got {reduced} (dirty was {dirty_n})"
    );

    let all = search(&router, window()).await;
    assert_eq!(
        session_ids(&all),
        vec!["sess-mix", "sess-err", "sess-ok"],
        "time range must exclude sess-old; got {all}"
    );
    for item in all["items"].as_array().unwrap() {
        assert_summary_only_item(item);
    }

    let ok = all["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["session_id"] == "sess-ok")
        .expect("sess-ok");
    assert_eq!(ok["error_count"], 0);
    assert_eq!(ok["agent_name"], "agent-a");
    assert_eq!(ok["user_ids"], json!(["u1"]));
    assert_eq!(ok["models"], json!(["gpt-4o"]));
    assert_eq!(ok["total_tokens"], 100);
    assert!((ok["total_cost"].as_f64().unwrap() - 0.1).abs() < 1e-9);
    assert!(ok["span_count"].as_i64().unwrap() >= 1);

    let mut body = window();
    body["has_errors"] = json!(true);
    assert_eq!(
        session_ids(&search(&router, body).await),
        vec!["sess-mix", "sess-err"]
    );

    let mut body = window();
    body["has_errors"] = json!(false);
    assert_eq!(session_ids(&search(&router, body).await), vec!["sess-ok"]);

    let mut body = window();
    body["agent_name"] = json!("agent-a");
    assert_eq!(
        session_ids(&search(&router, body).await),
        vec!["sess-mix", "sess-ok"]
    );

    let mut body = window();
    body["user_id"] = json!("u2");
    assert_eq!(session_ids(&search(&router, body).await), vec!["sess-err"]);

    let mut body = window();
    body["model_name"] = json!("claude");
    assert_eq!(
        session_ids(&search(&router, body).await),
        vec!["sess-mix", "sess-err"]
    );

    let mut body = window();
    body["agent_name"] = json!("agent-a");
    body["user_id"] = json!("u1");
    body["model_name"] = json!("claude");
    body["has_errors"] = json!(true);
    let hit = search(&router, body).await;
    assert_eq!(session_ids(&hit), vec!["sess-mix"]);
    assert_summary_only_item(&hit["items"][0]);

    let mut body = window();
    body["limit"] = json!(1);
    let p1 = search(&router, body.clone()).await;
    assert_eq!(session_ids(&p1), vec!["sess-mix"]);
    body["cursor"] = json!(p1["next_cursor"].as_str().expect("next_cursor"));
    assert_eq!(session_ids(&search(&router, body).await), vec!["sess-err"]);

    // sess-err wins: error_count=2, tokens=200, cost=0.2, duration=100s.
    for (order_by, expect_first) in [
        ("error_count", "sess-err"),
        ("total_tokens", "sess-err"),
        ("total_cost", "sess-err"),
        ("duration", "sess-err"),
    ] {
        let mut body = window();
        body["order_by"] = json!(order_by);
        body["order"] = json!("desc");
        let v = search(&router, body).await;
        assert_eq!(v["cursor_supported"], false);
        assert_eq!(
            v["items"][0]["session_id"], expect_first,
            "order_by={order_by}: {v}"
        );
    }
}

#[tokio::test]
async fn http_session_detail_still_reads_lake_after_summary_reduce() {
    let suffix = Uuid::new_v4().to_string().replace('-', "_");
    let schema = format!("thelake_ss_http_detail_{suffix}");
    // Reproduce production's catalog-inlined MAP score metadata path.
    let Some((router, state, temp, schema)) = build_summary_router_with_inlining(schema, 500).await
    else {
        eprintln!("skip: ducklake-postgres not reachable");
        return;
    };

    let spec = SpanSpec {
        session_id: "detail-sess",
        trace: 0xd1,
        start_ago_s: 60,
        duration_s: 50,
        error: false,
        agent: "agent-a",
        user: "u1",
        model: "gpt-4o",
        tokens: 100,
        cost: 0.1,
    };
    let second_spec = SpanSpec {
        session_id: "detail-sess",
        trace: 0xd2,
        start_ago_s: 35,
        duration_s: 15,
        error: false,
        agent: "agent-a",
        user: "u1",
        model: "gpt-4o",
        tokens: 40,
        cost: 0.02,
    };
    let mut first_span = llm_span(&spec);
    let span = &mut first_span.resource_spans[0].scope_spans[0].spans[0];
    span.events.push(span::Event {
        time_unix_nano: span.start_time_unix_nano + 123,
        name: "gen_ai.content.prompt".to_string(),
        attributes: vec![string_kv("content", "inline-safe-event")],
        dropped_attributes_count: 0,
    });
    let expected_event_timestamp =
        chrono::DateTime::<Utc>::from_timestamp_nanos(span.start_time_unix_nano as i64 + 123)
            .to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
    ingest(&router, first_span).await;
    ingest(&router, llm_span(&second_spec)).await;
    flush(&state).await;
    assert!(dirty_count(&state, &schema).await >= 1);
    assert!(run_reduce(&state).await >= 1);

    let list = search(&router, window()).await;
    assert!(
        session_ids(&list).contains(&"detail-sess"),
        "summary list missing detail-sess: {list}"
    );
    assert_summary_only_item(&list["items"][0]);

    let summary_from = list["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["session_id"] == "detail-sess")
        .unwrap()["start_time"]
        .as_str()
        .unwrap()
        .to_string();
    let summary_to = list["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["session_id"] == "detail-sess")
        .unwrap()["end_time"]
        .as_str()
        .unwrap()
        .to_string();

    let from = chrono::DateTime::parse_from_rfc3339(&summary_from)
        .unwrap()
        .with_timezone(&Utc);
    let to = chrono::DateTime::parse_from_rfc3339(&summary_to)
        .unwrap()
        .with_timezone(&Utc);
    let score_id = "detail-session-score";
    let score = json!({
        "score_id": score_id,
        "timestamp": (from + (to - from) / 2).to_rfc3339(),
        "trace_id": hex::encode([spec.trace; 16]),
        "span_id": hex::encode([spec.trace.wrapping_add(0x40); 8]),
        "session_id": "detail-sess",
        "name": "quality",
        "data_type": "numeric",
        "numeric_value": 0.91,
        "source": "evaluator",
        "metadata": {"suite": "holistic-session"}
    });
    let score_req = Request::builder()
        .method("POST")
        .uri("/v1/scores")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(score.to_string()))
        .unwrap();
    let score_resp = router.clone().oneshot(score_req).await.expect("score");
    assert_eq!(score_resp.status(), StatusCode::CREATED);
    let score_data = temp.path().join("data").join(&schema).join("scores");
    fn parquet_files(path: &std::path::Path) -> usize {
        std::fs::read_dir(path)
            .into_iter()
            .flatten()
            .flatten()
            .map(|entry| entry.path())
            .map(|path| {
                if path.is_dir() {
                    parquet_files(&path)
                } else {
                    usize::from(
                        path.extension()
                            .is_some_and(|extension| extension == "parquet"),
                    )
                }
            })
            .sum()
    }
    assert_eq!(
        parquet_files(&score_data),
        0,
        "score MAP row must be catalog-inlined for this regression"
    );
    let trace_data = temp.path().join("data").join(&schema).join("traces");
    assert_eq!(
        parquet_files(&trace_data),
        0,
        "trace events are JSON payloads and should remain eligible for catalog inlining"
    );

    let trace_uri = format!(
        "/v1/traces/{}?from={}&to={}",
        hex::encode([spec.trace; 16]),
        from.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true),
        to.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true),
    );
    let trace_req = Request::builder()
        .method("GET")
        .uri(trace_uri)
        .body(Body::empty())
        .unwrap();
    let trace_resp = router
        .clone()
        .oneshot(trace_req)
        .await
        .expect("trace detail");
    assert_eq!(trace_resp.status(), StatusCode::OK);
    let trace_body = response_json(trace_resp).await;
    assert_eq!(
        trace_body["scores"].as_array().unwrap().len(),
        1,
        "trace detail should find the session's bounded score: {trace_body}"
    );

    // Reviewers may label a session long after its final span was captured.
    let late_score = json!({
        "score_id": "late-session-label",
        "timestamp": (to + chrono::Duration::hours(1)).to_rfc3339(),
        "session_id": "detail-sess",
        "name": "review",
        "data_type": "boolean",
        "boolean_value": true,
        "source": "annotation"
    });
    let request = Request::builder()
        .method("POST")
        .uri("/v1/scores")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(late_score.to_string()))
        .unwrap();
    assert_eq!(
        router.clone().oneshot(request).await.unwrap().status(),
        StatusCode::CREATED
    );

    // D7: lake window comes from session_summary only — no query from/to.
    let detail = Request::builder()
        .method("GET")
        .uri("/v1/sessions/detail-sess")
        .body(Body::empty())
        .unwrap();
    let resp = router.clone().oneshot(detail).await.expect("detail");
    assert_eq!(resp.status(), StatusCode::OK);
    let body = response_json(resp).await;
    assert_eq!(body["session_id"], "detail-sess");
    assert_eq!(body["from"], summary_from);
    assert_eq!(body["to"], summary_to);
    assert_eq!(
        body["spans"].as_array().unwrap().len(),
        2,
        "holistic detail must include full spans: {body}"
    );
    assert_eq!(body["span_count"], 2);
    assert_eq!(body["trace_count"], 2);
    assert_eq!(body["total_tokens"], 140);
    assert!((body["total_cost"].as_f64().unwrap() - 0.12).abs() < 1e-9);
    assert!(body["spans"][0]["attributes"].is_object());
    assert!(body["spans"][0]["events"].is_array());
    let event_span = body["spans"]
        .as_array()
        .unwrap()
        .iter()
        .find(|span| !span["events"].as_array().unwrap().is_empty())
        .expect("event-bearing span survives trace detail");
    assert_eq!(event_span["events"].as_array().unwrap().len(), 1);
    assert_eq!(
        event_span["events"][0]["attributes"]["content"], "inline-safe-event",
        "event payload survives trace detail"
    );
    assert_eq!(
        event_span["events"][0]["timestamp"], expected_event_timestamp,
        "event timestamps retain nanosecond precision"
    );
    let scores = body["scores"].as_array().unwrap();
    assert_eq!(scores.len(), 2, "late labels should be visible: {body}");
    assert!(scores
        .iter()
        .any(|score| score["score_id"] == "late-session-label"));
    let original_score = scores
        .iter()
        .find(|score| score["score_id"] == score_id)
        .unwrap();
    assert_eq!(original_score["numeric_value"], 0.91);
    assert_eq!(
        original_score["metadata"]["suite"], "holistic-session",
        "inlined MAP metadata must survive session detail serialization"
    );

    // Session-summary bounds must preserve the lake timestamp at nanosecond
    // precision so a point session remains within its own lookup window.
    let point_spec = SpanSpec {
        session_id: "single-point-session",
        trace: 0xd7,
        start_ago_s: 60,
        duration_s: 0,
        error: false,
        agent: "agent-a",
        user: "u1",
        model: "gpt-4o",
        tokens: 1,
        cost: 0.0,
    };
    let mut point_request = llm_span(&point_spec);
    let point = &mut point_request.resource_spans[0].scope_spans[0].spans[0];
    let timestamp_ns = (point.start_time_unix_nano / 1_000) * 1_000 + 123;
    point.start_time_unix_nano = timestamp_ns;
    point.end_time_unix_nano = timestamp_ns;
    ingest(&router, point_request).await;
    flush(&state).await;
    assert!(run_reduce(&state).await >= 1);

    let point_detail = Request::builder()
        .method("GET")
        .uri("/v1/sessions/single-point-session")
        .body(Body::empty())
        .unwrap();
    let point_response = router.clone().oneshot(point_detail).await.unwrap();
    let point_status = point_response.status();
    let point_body = response_json(point_response).await;
    assert_eq!(
        point_status,
        StatusCode::OK,
        "single-point session detail failed: {point_body}"
    );
    assert_eq!(point_body["span_count"], 1);
    assert_eq!(point_body["spans"].as_array().unwrap().len(), 1);
    assert_eq!(
        point_body["spans"][0]["start_time"],
        chrono::DateTime::<Utc>::from_timestamp_nanos(timestamp_ns as i64)
            .to_rfc3339_opts(chrono::SecondsFormat::Nanos, true)
    );

    let missing = Request::builder()
        .method("GET")
        .uri("/v1/sessions/no-such-session")
        .body(Body::empty())
        .unwrap();
    let missing_resp = router.clone().oneshot(missing).await.expect("missing");
    assert_eq!(missing_resp.status(), StatusCode::NOT_FOUND);

    let removed_observations_route = Request::builder()
        .method("GET")
        .uri("/v1/sessions/no-such-session/observations")
        .body(Body::empty())
        .unwrap();
    let removed_route_resp = router
        .oneshot(removed_observations_route)
        .await
        .expect("removed route");
    assert_eq!(removed_route_resp.status(), StatusCode::NOT_FOUND);
}

fn recording_batch_span(
    session_id: &str,
    trace: u8,
    batch_index: i64,
    start_ago_s: i64,
    events_json: &str,
) -> ExportTraceServiceRequest {
    let start = Utc::now() - ChronoDuration::seconds(start_ago_s);
    let end = start + ChronoDuration::milliseconds(500);
    ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(Resource {
                attributes: vec![string_kv(resource::SERVICE_NAME, "softprobe-web")],
                ..Default::default()
            }),
            scope_spans: vec![ScopeSpans {
                scope: Some(InstrumentationScope {
                    name: "softprobe.web.record".to_string(),
                    ..Default::default()
                }),
                spans: vec![Span {
                    trace_id: vec![trace; 16],
                    span_id: vec![trace.wrapping_add(0x10 + batch_index as u8); 8],
                    parent_span_id: vec![],
                    name: "softprobe.web.recording".to_string(),
                    kind: span::SpanKind::Internal as i32,
                    start_time_unix_nano: start.timestamp_nanos_opt().unwrap() as u64,
                    end_time_unix_nano: end.timestamp_nanos_opt().unwrap() as u64,
                    attributes: vec![
                        string_kv(sp::SESSION_ID, session_id),
                        string_kv(sp::OBSERVATION_TYPE, "recording"),
                        int_kv("sp.recording.batch_index", batch_index),
                    ],
                    events: vec![span::Event {
                        time_unix_nano: start.timestamp_nanos_opt().unwrap() as u64,
                        name: "sp.recording.batch".to_string(),
                        attributes: vec![string_kv("sp.recording.events", events_json)],
                        dropped_attributes_count: 0,
                    }],
                    status: Some(Status {
                        code: 1,
                        message: String::new(),
                    }),
                    ..Default::default()
                }],
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    }
}

#[tokio::test]
async fn http_session_recording_uses_summary_window() {
    let suffix = Uuid::new_v4().to_string().replace('-', "_");
    let schema = format!("thelake_ss_http_rec_{suffix}");
    let Some((router, state, temp, schema)) = build_summary_router(schema).await else {
        eprintln!("skip: ducklake-postgres not reachable");
        return;
    };
    let workspace_id = Uuid::new_v4().to_string();
    let ducklake = state.workspaces.config().ducklake.clone();
    let agent_schema = if ducklake.workspace_scope_mode == WorkspaceScopeMode::Isolated {
        format!("{schema}_agent")
    } else {
        schema.clone()
    };
    let agent_data_path = if ducklake.workspace_scope_mode == WorkspaceScopeMode::Isolated {
        temp.path()
            .join("agent_data")
            .to_string_lossy()
            .into_owned()
    } else {
        ducklake.data_path.clone()
    };
    state
        .workspaces
        .provision_scope(ScopeProvisioningRequest {
            scope_id: workspace_id.clone(),
            metadata_schema: agent_schema.clone(),
            data_path: agent_data_path,
        })
        .await
        .expect("provision Agent workspace");
    let (client, connection) =
        tokio_postgres::connect(&ducklake.metadata_path, tokio_postgres::NoTls)
            .await
            .expect("connect Agent workspace catalog");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    ensure_session_summary_tables(&client, &agent_schema)
        .await
        .expect("ensure Agent workspace summary tables");

    // Generation span creates session_summary (recording is excluded from reduce).
    // Window must cover recording batch timestamps below.
    let gen = SpanSpec {
        session_id: "rec-sess",
        trace: 0xe1,
        start_ago_s: 20,
        duration_s: 100,
        error: false,
        agent: "agent-a",
        user: "u1",
        model: "gpt-4o",
        tokens: 10,
        cost: 0.01,
    };
    ingest_as_agent(&router, &workspace_id, llm_span(&gen)).await;
    ingest_as_agent(
        &router,
        &workspace_id,
        recording_batch_span(
            "rec-sess",
            0xe2,
            0,
            70,
            r#"[{"type":4,"timestamp":1000,"eventIndex":1},{"type":2,"timestamp":1100,"eventIndex":2}]"#,
        ),
    )
    .await;
    ingest_as_agent(
        &router,
        &workspace_id,
        recording_batch_span(
            "rec-sess",
            0xe3,
            1,
            50,
            r#"[{"type":3,"timestamp":2000,"eventIndex":3}]"#,
        ),
    )
    .await;
    flush_for_workspace(&state, &workspace_id).await;
    assert!(
        dirty_count(&state, &agent_schema).await > 0,
        "Agent trace ingest should mark the session summary dirty"
    );

    let mut unreduced = Request::builder()
        .method("GET")
        .uri("/v1/sessions/rec-sess/recording")
        .body(Body::empty())
        .unwrap();
    unreduced
        .extensions_mut()
        .insert(test_workspace_auth(&workspace_id, None));
    let unreduced_resp = router
        .clone()
        .oneshot(unreduced)
        .await
        .expect("unreduced recording");
    assert_eq!(unreduced_resp.status(), StatusCode::NOT_FOUND);

    assert!(run_reduce_for_workspace(&state, &workspace_id).await >= 1);

    let list = search_as_workspace(&router, window(), &workspace_id).await;
    let item = list["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["session_id"] == "rec-sess")
        .expect("rec-sess summary");
    let summary_from = item["start_time"].as_str().unwrap().to_string();
    let summary_to = item["end_time"].as_str().unwrap().to_string();

    let mut req = Request::builder()
        .method("GET")
        .uri("/v1/sessions/rec-sess/recording")
        .body(Body::empty())
        .unwrap();
    req.extensions_mut()
        .insert(test_workspace_auth(&workspace_id, None));
    let resp = router.clone().oneshot(req).await.expect("recording");
    assert_eq!(resp.status(), StatusCode::OK);
    let body = response_json(resp).await;
    assert_eq!(body["session_id"], "rec-sess");
    assert_eq!(body["from"], summary_from);
    assert_eq!(body["to"], summary_to);
    assert_eq!(body["batches"].as_array().unwrap().len(), 2);
    assert_eq!(body["events"].as_array().unwrap().len(), 3);
    assert_eq!(body["events"][0]["timestamp"], 1000);
    assert_eq!(body["events"][2]["timestamp"], 2000);
    assert_eq!(body["batches"][0]["batch_index"], 0);
    assert_eq!(body["batches"][1]["batch_index"], 1);

    // Empty recording with summary still present → 200 empty batches.
    let empty_sess = SpanSpec {
        session_id: "rec-empty",
        trace: 0xe4,
        start_ago_s: 40,
        duration_s: 10,
        error: false,
        agent: "agent-a",
        user: "u1",
        model: "gpt-4o",
        tokens: 10,
        cost: 0.01,
    };
    ingest_as_agent(&router, &workspace_id, llm_span(&empty_sess)).await;
    flush_for_workspace(&state, &workspace_id).await;
    assert!(run_reduce_for_workspace(&state, &workspace_id).await >= 1);

    let mut empty = Request::builder()
        .method("GET")
        .uri("/v1/sessions/rec-empty/recording")
        .body(Body::empty())
        .unwrap();
    empty
        .extensions_mut()
        .insert(test_workspace_auth(&workspace_id, None));
    let empty_resp = router
        .clone()
        .oneshot(empty)
        .await
        .expect("empty recording");
    assert_eq!(empty_resp.status(), StatusCode::OK);
    let empty_body = response_json(empty_resp).await;
    assert_eq!(empty_body["batches"].as_array().unwrap().len(), 0);
    assert_eq!(empty_body["events"].as_array().unwrap().len(), 0);

    let mut missing = Request::builder()
        .method("GET")
        .uri("/v1/sessions/no-rec-session/recording")
        .body(Body::empty())
        .unwrap();
    missing
        .extensions_mut()
        .insert(test_workspace_auth(&workspace_id, None));
    let missing_resp = router.oneshot(missing).await.expect("missing recording");
    assert_eq!(missing_resp.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn http_session_summary_invalid_cursor_and_order_return_400() {
    let suffix = Uuid::new_v4().to_string().replace('-', "_");
    let schema = format!("thelake_ss_http_400_{suffix}");
    let Some((router, _state, _temp, _schema)) = build_summary_router(schema).await else {
        eprintln!("skip: ducklake-postgres not reachable");
        return;
    };

    let mut body = window();
    let to = body["to"].clone();
    body["to"] = body["from"].clone();
    body["from"] = to;
    let (status, v) = search_raw(&router, body).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "from>to: {v}");

    let mut body = window();
    body["cursor"] = json!("not-a-cursor");
    let (status, v) = search_raw(&router, body).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "bad cursor: {v}");

    let cursor = {
        use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
        URL_SAFE_NO_PAD.encode(
            serde_json::to_vec(&json!({
                "t": Utc::now().to_rfc3339(),
                "id": "x"
            }))
            .unwrap(),
        )
    };

    let mut body = window();
    body["order_by"] = json!("error_count");
    body["order"] = json!("desc");
    body["cursor"] = json!(cursor.clone());
    let (status, v) = search_raw(&router, body).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "cursor+error_count: {v}");

    let mut body = window();
    body["order"] = json!("asc");
    body["cursor"] = json!(cursor);
    let (status, v) = search_raw(&router, body).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "cursor+asc: {v}");
}

#[tokio::test]
async fn http_session_summary_rereduce_refreshes_counts() {
    let suffix = Uuid::new_v4().to_string().replace('-', "_");
    let schema = format!("thelake_ss_http_rr_{suffix}");
    let Some((router, state, _temp, schema)) = build_summary_router(schema).await else {
        eprintln!("skip: ducklake-postgres not reachable");
        return;
    };

    let spec = SpanSpec {
        session_id: "rr-sess",
        trace: 0xe1,
        start_ago_s: 90,
        duration_s: 40,
        error: false,
        agent: "agent-rr",
        user: "u-rr",
        model: "gpt-4o",
        tokens: 100,
        cost: 0.1,
    };
    // Generation + agent span (agent without usage).
    ingest(&router, llm_span(&spec)).await;
    {
        let mut agent = llm_span(&spec);
        let span = &mut agent.resource_spans[0].scope_spans[0].spans[0];
        span.name = "agent-rr".into();
        span.span_id = vec![0xc1; 8];
        span.attributes.retain(|kv| {
            kv.key == sp::SESSION_ID || kv.key == sp::OBSERVATION_TYPE || kv.key == sp::AGENT_NAME
        });
        for kv in &mut span.attributes {
            if kv.key == sp::OBSERVATION_TYPE {
                *kv = string_kv(sp::OBSERVATION_TYPE, "agent");
            }
        }
        ingest(&router, agent).await;
    }
    flush(&state).await;
    assert!(run_reduce(&state).await >= 1);

    let first = search(&router, window()).await;
    let item = first["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["session_id"] == "rr-sess")
        .expect("rr-sess after first reduce");
    let spans1 = item["span_count"].as_i64().unwrap();
    let tokens1 = item["total_tokens"].as_i64().unwrap();
    assert!(spans1 >= 2, "gen+agent: {item}");
    assert_eq!(tokens1, 100);

    // Late span: another generation → dirty → re-reduce must refresh.
    let mut late = llm_span(&spec);
    {
        let span = &mut late.resource_spans[0].scope_spans[0].spans[0];
        span.span_id = vec![0xe9; 8];
        span.trace_id = vec![0xe2; 16];
        // Slightly newer end so dirty max_ts moves.
        let end = Utc::now() - ChronoDuration::seconds(20);
        let start = end - ChronoDuration::seconds(5);
        span.start_time_unix_nano = start.timestamp_nanos_opt().unwrap() as u64;
        span.end_time_unix_nano = end.timestamp_nanos_opt().unwrap() as u64;
    }
    ingest(&router, late).await;
    flush(&state).await;
    assert!(
        dirty_count(&state, &schema).await >= 1,
        "late span must re-dirty"
    );
    assert!(run_reduce(&state).await >= 1);

    let second = search(&router, window()).await;
    let item = second["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["session_id"] == "rr-sess")
        .expect("rr-sess after re-reduce");
    let spans2 = item["span_count"].as_i64().unwrap();
    let tokens2 = item["total_tokens"].as_i64().unwrap();
    assert!(
        spans2 > spans1,
        "re-reduce must raise span_count ({spans1} → {spans2}): {item}"
    );
    assert_eq!(tokens2, 200, "two generations × 100 tokens: {item}");
}

#[tokio::test]
async fn http_session_summary_list_independent_of_span_volume() {
    // The list reads session_summary only; latency must not track lake
    // span volume in the window.
    let suffix = Uuid::new_v4().to_string().replace('-', "_");
    let schema = format!("thelake_ss_http_vol_{suffix}");
    let Some((router, state, _temp, _schema)) = build_summary_router(schema).await else {
        eprintln!("skip: ducklake-postgres not reachable");
        return;
    };

    let sparse = SpanSpec {
        session_id: "vol-sparse",
        trace: 0xf1,
        start_ago_s: 120,
        duration_s: 30,
        error: false,
        agent: "agent-vol",
        user: "u-vol",
        model: "gpt-4o",
        tokens: 10,
        cost: 0.01,
    };
    ingest(&router, llm_span(&sparse)).await;

    const FAT_SPANS: usize = 120;
    let fat = SpanSpec {
        session_id: "vol-fat",
        trace: 0xf2,
        start_ago_s: 80,
        duration_s: 20,
        error: false,
        agent: "agent-vol",
        user: "u-vol",
        model: "gpt-4o",
        tokens: 1,
        cost: 0.001,
    };
    for i in 0..FAT_SPANS {
        let mut req = llm_span(&fat);
        let span = &mut req.resource_spans[0].scope_spans[0].spans[0];
        span.span_id = vec![0x10 + (i % 200) as u8; 8];
        span.span_id[0] = (i / 200) as u8;
        span.trace_id = vec![0xf2; 16];
        span.trace_id[0] = (i % 255) as u8;
        span.trace_id[1] = (i / 255) as u8;
        // Stagger within the session so they are distinct.
        let end = Utc::now() - ChronoDuration::seconds(80 - (i as i64 % 40));
        let start = end - ChronoDuration::seconds(1);
        span.start_time_unix_nano = start.timestamp_nanos_opt().unwrap() as u64;
        span.end_time_unix_nano = end.timestamp_nanos_opt().unwrap() as u64;
        ingest(&router, req).await;
    }

    flush(&state).await;
    assert!(run_reduce(&state).await >= 2);

    let body = window();
    let t0 = std::time::Instant::now();
    let list = search(&router, body).await;
    let elapsed = t0.elapsed();

    let ids = session_ids(&list);
    assert!(ids.contains(&"vol-sparse"), "{list}");
    assert!(ids.contains(&"vol-fat"), "{list}");
    let fat_item = list["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["session_id"] == "vol-fat")
        .unwrap();
    assert!(
        fat_item["span_count"].as_i64().unwrap() >= FAT_SPANS as i64,
        "fat summary must count lake spans: {fat_item}"
    );
    assert_summary_only_item(fat_item);

    // Absolute bound: if list scanned 120 lake spans it would be far slower /
    // flaky. Summary SELECT must stay snappy.
    assert!(
        elapsed.as_millis() < 750,
        "list must be independent of lake span volume (took {elapsed:?})"
    );

    // Second identical list should also be fast (warm + still summary-only).
    let t1 = std::time::Instant::now();
    let _ = search(&router, window()).await;
    assert!(
        t1.elapsed().as_millis() < 750,
        "repeat list still slow: {:?}",
        t1.elapsed()
    );
}

#[tokio::test]
async fn truncate_summary_rebuild_restores_list_parquet_intact() {
    let schema = format!("ss_rebuild_{}", Uuid::new_v4().simple());
    let Some((router, state, _temp, schema)) = build_summary_router(schema).await else {
        eprintln!("skip: postgres unreachable");
        return;
    };

    ingest_filter_fixture(&router).await;
    flush(&state).await;
    let reduced = run_reduce(&state).await;
    assert!(reduced >= 3, "expected reduce to populate summary");

    let before = search(&router, window()).await;
    let before_ids = session_ids(&before);
    assert!(before_ids.contains(&"sess-ok"), "{before}");
    assert!(before_ids.contains(&"sess-err"), "{before}");
    let before_count = before["items"].as_array().unwrap().len();

    // Detail requires summary (D7); works while summary is populated.
    let detail_before = {
        let req = Request::builder()
            .method("GET")
            .uri("/v1/sessions/sess-ok")
            .body(Body::empty())
            .unwrap();
        let resp = router.clone().oneshot(req).await.expect("detail");
        assert_eq!(resp.status(), StatusCode::OK);
        response_json(resp).await
    };
    assert_eq!(detail_before["session_id"], "sess-ok");

    let client = catalog_client(&state).await;
    let q = format!("\"{}\"", schema.replace('"', "\"\""));
    client
        .execute(&format!("TRUNCATE {q}.session_summary"), &[])
        .await
        .expect("truncate summary");

    let empty = search(&router, window()).await;
    assert_eq!(
        empty["items"].as_array().unwrap().len(),
        0,
        "list empty after truncate: {empty}"
    );

    // Without summary row, detail is 404 even though Parquet still has spans.
    let detail_missing = {
        let req = Request::builder()
            .method("GET")
            .uri("/v1/sessions/sess-ok")
            .body(Body::empty())
            .unwrap();
        router.clone().oneshot(req).await.expect("detail missing")
    };
    assert_eq!(detail_missing.status(), StatusCode::NOT_FOUND);

    // Reject inverted / oversized windows.
    let now = Utc::now();
    let bad_inv = Request::builder()
        .method("POST")
        .uri("/v1/sessions/summary/rebuild")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({
                "from": (now + ChronoDuration::hours(1)).to_rfc3339(),
                "to": now.to_rfc3339(),
            })
            .to_string(),
        ))
        .unwrap();
    let inv_resp = router.clone().oneshot(bad_inv).await.unwrap();
    assert_eq!(inv_resp.status(), StatusCode::BAD_REQUEST);

    let max_span = state
        .workspaces
        .config()
        .session_summary
        .max_reduce_span_seconds;
    let bad_big = Request::builder()
        .method("POST")
        .uri("/v1/sessions/summary/rebuild")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({
                "from": (now - ChronoDuration::seconds((max_span as i64) + 3600)).to_rfc3339(),
                "to": now.to_rfc3339(),
            })
            .to_string(),
        ))
        .unwrap();
    let big_resp = router.clone().oneshot(bad_big).await.unwrap();
    assert_eq!(big_resp.status(), StatusCode::BAD_REQUEST);

    let rebuild_req = Request::builder()
        .method("POST")
        .uri("/v1/sessions/summary/rebuild")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({
                "from": (now - ChronoDuration::hours(6)).to_rfc3339(),
                "to": (now + ChronoDuration::minutes(5)).to_rfc3339(),
            })
            .to_string(),
        ))
        .unwrap();
    let rebuild_resp = router.clone().oneshot(rebuild_req).await.unwrap();
    assert_eq!(rebuild_resp.status(), StatusCode::OK, "rebuild failed");
    let rebuild_body = response_json(rebuild_resp).await;
    assert!(
        rebuild_body["sessions_upserted"].as_u64().unwrap() >= before_count as u64,
        "{rebuild_body}"
    );

    let after = search(&router, window()).await;
    let after_ids = session_ids(&after);
    assert!(after_ids.contains(&"sess-ok"), "{after}");
    assert!(after_ids.contains(&"sess-err"), "{after}");
    assert!(
        after["items"].as_array().unwrap().len() >= before_count,
        "list restored: before={before_count} after={after}"
    );

    // Parquet / lake still has the session after rebuild (detail path).
    let detail_after = {
        let req = Request::builder()
            .method("GET")
            .uri("/v1/sessions/sess-ok")
            .body(Body::empty())
            .unwrap();
        let resp = router.clone().oneshot(req).await.expect("detail");
        assert_eq!(resp.status(), StatusCode::OK);
        response_json(resp).await
    };
    assert_eq!(detail_after["session_id"], "sess-ok");
    assert!(
        detail_after["span_count"].as_i64().unwrap_or(0) > 0,
        "lake detail still populated: {detail_after}"
    );
}

fn minio_live() -> bool {
    std::net::TcpStream::connect_timeout(
        &"127.0.0.1:9000".parse().expect("addr"),
        std::time::Duration::from_secs(1),
    )
    .is_ok()
}

/// Same as [`build_summary_router`] but Parquet lands on MinIO (`s3://`).
///
/// Local-temp `data_path` cannot catch a missing `configure_object_store` on the
/// reduce/rebuild DuckDB connection — production GCS can. This path is the
/// regression gate for that class of bug.
async fn build_summary_router_on_minio(
    metadata_schema: String,
) -> Option<(Router, AppState, TempDir, String)> {
    if !pg_reachable().await {
        return None;
    }
    if !minio_live() {
        eprintln!("skip: minio unreachable on :9000 (make setup)");
        return None;
    }
    if std::env::var_os("AWS_ACCESS_KEY_ID").is_none() {
        std::env::set_var("AWS_ACCESS_KEY_ID", "minioadmin");
        std::env::set_var("AWS_SECRET_ACCESS_KEY", "minioadmin");
    }

    let temp = TempDir::new().expect("tempdir");
    let mut config = postgres_summary_config(&temp, metadata_schema.clone());
    let run_id = Uuid::new_v4();
    config.object_store.endpoint = Some("http://localhost:9000".to_string());
    config.object_store.region = "us-east-1".to_string();
    config.ducklake.data_path = format!("s3://warehouse/ss-summary-e2e/{run_id}/");
    // Force object-store Parquet (no catalog inlining) so rebuild must use httpfs.
    config.ducklake.data_inlining_row_limit = Some(0);

    let config = Arc::new(config);
    let (router, state) = softprobe_runtime::api::create_router(config, None)
        .await
        .expect("router");

    let client = catalog_client(&state).await;
    ensure_session_summary_tables(&client, &metadata_schema)
        .await
        .expect("ensure summary ddl");
    let q = format!("\"{}\"", metadata_schema.replace('"', "\"\""));
    let _ = client
        .execute(
            &format!("TRUNCATE {q}.session_summary, {q}.session_summary_dirty"),
            &[],
        )
        .await;

    Some((router, state, temp, metadata_schema))
}

#[tokio::test]
async fn rebuild_reads_parquet_from_minio_object_store() {
    let schema = format!("ss_s3_rebuild_{}", Uuid::new_v4().simple());
    let Some((router, state, _temp, schema)) = build_summary_router_on_minio(schema).await else {
        eprintln!("skip: postgres/minio unreachable");
        return;
    };

    assert!(
        state
            .workspaces
            .config()
            .ducklake
            .data_path
            .starts_with("s3://"),
        "test must use object-store data_path"
    );

    ingest_filter_fixture(&router).await;
    flush(&state).await;
    let reduced = run_reduce(&state).await;
    assert!(
        reduced >= 3,
        "reduce over s3:// Parquet must succeed (missing object-store config on reduce conn?)"
    );

    let client = catalog_client(&state).await;
    let q = format!("\"{}\"", schema.replace('"', "\"\""));
    client
        .execute(&format!("TRUNCATE {q}.session_summary"), &[])
        .await
        .expect("truncate summary");

    let now = Utc::now();
    let rebuild_req = Request::builder()
        .method("POST")
        .uri("/v1/sessions/summary/rebuild")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({
                "from": (now - ChronoDuration::hours(6)).to_rfc3339(),
                "to": (now + ChronoDuration::minutes(5)).to_rfc3339(),
            })
            .to_string(),
        ))
        .unwrap();
    let rebuild_resp = router.clone().oneshot(rebuild_req).await.unwrap();
    assert_eq!(
        rebuild_resp.status(),
        StatusCode::OK,
        "rebuild over s3:// Parquet must succeed — this is the regression for \
         reduce/rebuild DuckDB missing configure_object_store (prod GCS failure mode)"
    );
    let rebuild_body = response_json(rebuild_resp).await;
    assert!(
        rebuild_body["sessions_upserted"].as_u64().unwrap_or(0) >= 3,
        "{rebuild_body}"
    );

    let after = search(&router, window()).await;
    let after_ids = session_ids(&after);
    assert!(after_ids.contains(&"sess-ok"), "{after}");
    assert!(after_ids.contains(&"sess-err"), "{after}");
}

#[tokio::test]
async fn http_otel_genai_hierarchy_reduces_leaf_tokens_and_serves_session_detail() {
    use opentelemetry_proto::tonic::common::v1::{any_value, AnyValue, ArrayValue, KeyValue};

    let schema = format!("ss_otel_genai_{}", Uuid::new_v4().simple());
    let Some((router, state, _temp, schema)) = build_summary_router(schema).await else {
        eprintln!("skip: ducklake-postgres not reachable");
        return;
    };

    let now_ns = Utc::now().timestamp_nanos_opt().unwrap() as u64;
    let start_ns = now_ns - 60_000_000_000;
    let trace_bytes = [0xcd; 16];
    let agent_bytes = [0x11; 8];
    let gen_bytes = [0x22; 8];
    let tool_bytes = [0x33; 8];
    let body_bytes = [0x44; 8];
    let trace_hex = hex::encode(trace_bytes);
    let gen_hex = hex::encode(gen_bytes);
    let session_id = "ses_otel_genai_reduced";

    let finish_reasons = KeyValue {
        key: "gen_ai.response.finish_reasons".to_string(),
        value: Some(AnyValue {
            value: Some(any_value::Value::ArrayValue(ArrayValue {
                values: vec![AnyValue {
                    value: Some(any_value::Value::StringValue("tool_calls".to_string())),
                }],
            })),
        }),
    };

    let req = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(Resource {
                attributes: vec![string_kv(resource::SERVICE_NAME, "travel-agent")],
                ..Default::default()
            }),
            scope_spans: vec![ScopeSpans {
                scope: Some(InstrumentationScope {
                    name: "otel.genai".to_string(),
                    ..Default::default()
                }),
                spans: vec![
                    Span {
                        trace_id: trace_bytes.to_vec(),
                        span_id: agent_bytes.to_vec(),
                        parent_span_id: vec![],
                        name: "invoke_agent concierge".to_string(),
                        kind: span::SpanKind::Internal as i32,
                        start_time_unix_nano: start_ns,
                        end_time_unix_nano: start_ns + 4_000_000_000,
                        attributes: vec![
                            string_kv("gen_ai.operation.name", "invoke_agent"),
                            string_kv("gen_ai.agent.name", "concierge"),
                            string_kv("gen_ai.conversation.id", session_id),
                            string_kv("user.id", "usr_otel_42"),
                            int_kv(gen_ai::USAGE_INPUT_TOKENS, 25854),
                            int_kv(gen_ai::USAGE_OUTPUT_TOKENS, 2447),
                            int_kv(gen_ai::USAGE_TOTAL_TOKENS, 29000),
                        ],
                        status: Some(Status {
                            code: 1,
                            message: String::new(),
                        }),
                        ..Default::default()
                    },
                    Span {
                        trace_id: trace_bytes.to_vec(),
                        span_id: gen_bytes.to_vec(),
                        parent_span_id: agent_bytes.to_vec(),
                        name: "chat gemini-2.5-flash".to_string(),
                        kind: span::SpanKind::Client as i32,
                        start_time_unix_nano: start_ns + 500_000_000,
                        end_time_unix_nano: start_ns + 3_000_000_000,
                        attributes: vec![
                            string_kv("gen_ai.operation.name", "chat"),
                            string_kv("gen_ai.conversation.id", session_id),
                            string_kv("user.id", "usr_otel_42"),
                            string_kv(gen_ai::REQUEST_MODEL, "gemini-2.5-flash"),
                            string_kv(gen_ai::PROVIDER_NAME, "gcp.vertex.agent"),
                            int_kv(gen_ai::USAGE_INPUT_TOKENS, 25854),
                            int_kv(gen_ai::USAGE_OUTPUT_TOKENS, 2447),
                            int_kv(gen_ai::USAGE_TOTAL_TOKENS, 29000),
                            finish_reasons,
                        ],
                        status: Some(Status {
                            code: 1,
                            message: "reasoning budget applied".to_string(),
                        }),
                        ..Default::default()
                    },
                    Span {
                        trace_id: trace_bytes.to_vec(),
                        span_id: tool_bytes.to_vec(),
                        parent_span_id: agent_bytes.to_vec(),
                        name: "execute_tool travel_search".to_string(),
                        kind: span::SpanKind::Internal as i32,
                        start_time_unix_nano: start_ns + 3_100_000_000,
                        end_time_unix_nano: start_ns + 3_800_000_000,
                        attributes: vec![
                            string_kv("gen_ai.operation.name", "execute_tool"),
                            string_kv("gen_ai.conversation.id", session_id),
                            string_kv("gen_ai.tool.name", "travel_search"),
                        ],
                        ..Default::default()
                    },
                    Span {
                        trace_id: trace_bytes.to_vec(),
                        span_id: body_bytes.to_vec(),
                        parent_span_id: tool_bytes.to_vec(),
                        name: "softprobe.http.body.capture".to_string(),
                        kind: span::SpanKind::Unspecified as i32,
                        start_time_unix_nano: start_ns + 3_900_000_000,
                        end_time_unix_nano: start_ns + 4_500_000_000,
                        attributes: vec![string_kv("gen_ai.conversation.id", session_id)],
                        ..Default::default()
                    },
                ],
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    };

    ingest(&router, req).await;
    flush(&state).await;
    assert!(dirty_count(&state, &schema).await >= 1);
    assert_eq!(run_reduce(&state).await, 1);

    let list = search(&router, window()).await;
    let item = list["items"]
        .as_array()
        .expect("items")
        .iter()
        .find(|item| item["session_id"] == session_id)
        .expect("session summary row");
    assert_eq!(item["agent_name"], "concierge");
    assert_eq!(item["user_ids"], json!(["usr_otel_42"]));
    assert_eq!(item["models"], json!(["gemini-2.5-flash"]));
    assert_eq!(
        item["span_count"], 3,
        "http_body excluded from observation_count: {item}"
    );
    assert_eq!(item["input_tokens"], 25854);
    assert_eq!(item["output_tokens"], 2447);
    assert_eq!(item["total_tokens"], 29000);

    let detail_resp = router
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!("/v1/sessions/{session_id}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("session detail");
    let detail_status = detail_resp.status();
    let detail = response_json(detail_resp).await;
    assert_eq!(detail_status, StatusCode::OK, "{detail}");
    assert_eq!(detail["session_id"], session_id);
    assert_eq!(detail["user_ids"], json!(["usr_otel_42"]));
    assert_eq!(
        detail["span_count"], 3,
        "http_body excluded from session_span_count: {detail}"
    );
    assert_eq!(detail["input_tokens"], 25854);
    assert_eq!(detail["output_tokens"], 2447);
    assert_eq!(detail["total_tokens"], 29000);
    let spans = detail["spans"].as_array().expect("detail spans");
    assert_eq!(
        spans.len(),
        4,
        "SessionDetail.spans still returns trailing http_body row for Explorer body coalescing"
    );
    let gen_span = spans
        .iter()
        .find(|s| s["span_id"] == gen_hex)
        .expect("generation span in session detail");
    assert_eq!(gen_span["span_type"], "generation");
    assert_eq!(gen_span["service_name"], "travel-agent");
    assert_eq!(gen_span["span_kind"], "CLIENT");
    assert_eq!(gen_span["status_message"], "reasoning budget applied");
    assert_eq!(gen_span["app_id"], "travel-agent");
    assert_eq!(
        gen_span["attributes"]["gen_ai.response.finish_reasons"],
        "[\"tool_calls\"]"
    );
    assert_eq!(
        gen_span["resource_attributes"]["service.name"],
        "travel-agent"
    );

    let session_param = "session_id";
    let trace_resp = router
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!(
                    "/v1/traces/{trace_hex}?{session_param}={session_id}"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("trace detail via session summary window");
    assert_eq!(trace_resp.status(), StatusCode::OK);
    let trace_detail = response_json(trace_resp).await;
    assert_eq!(trace_detail["trace"]["input_tokens"], 25854);
    assert_eq!(trace_detail["trace"]["output_tokens"], 2447);
    assert_eq!(trace_detail["trace"]["total_tokens"], 29000);
    let gen_detail = trace_detail["spans"]
        .as_array()
        .expect("trace spans")
        .iter()
        .find(|s| s["span_id"] == gen_hex)
        .expect("generation detail");
    assert_eq!(
        gen_detail["attributes"]["gen_ai.response.finish_reasons"],
        "[\"tool_calls\"]"
    );
    assert_eq!(
        gen_detail["resource_attributes"]["service.name"],
        "travel-agent"
    );
    assert_eq!(gen_detail["app_id"], "travel-agent");
}
