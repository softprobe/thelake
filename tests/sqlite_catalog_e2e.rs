use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use axum::Router;
use chrono::{Duration as ChronoDuration, Utc};
use http_body_util::BodyExt;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::trace_service_client::TraceServiceClient;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::{any_value, AnyValue, InstrumentationScope, KeyValue};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::resource::v1::Resource;
use opentelemetry_proto::tonic::trace::v1::{span, ResourceSpans, ScopeSpans, Span, Status};
use prost::Message;
use serde_json::{json, Value};
use softprobe_runtime::authn::WorkspaceAuth;
use softprobe_runtime::config::Config;
use softprobe_runtime::ingest::{CommitWrite, SpanCommitHook};
use softprobe_runtime::roles::ThelakeRoleSet;
use softprobe_runtime::workspace_scope::{WorkspaceScopeMode, DEFAULT_WORKSPACE_ID};
use std::path::Path;
use std::sync::Arc;
use tempfile::TempDir;
use tokio::task::JoinSet;
use tower::ServiceExt;

fn kv_str(key: &str, value: &str) -> KeyValue {
    KeyValue {
        key: key.to_string(),
        value: Some(AnyValue {
            value: Some(any_value::Value::StringValue(value.to_string())),
        }),
    }
}

fn kv_int(key: &str, value: i64) -> KeyValue {
    KeyValue {
        key: key.to_string(),
        value: Some(AnyValue {
            value: Some(any_value::Value::IntValue(value)),
        }),
    }
}

fn kv_double(key: &str, value: f64) -> KeyValue {
    KeyValue {
        key: key.to_string(),
        value: Some(AnyValue {
            value: Some(any_value::Value::DoubleValue(value)),
        }),
    }
}

fn count_parquet_files(root: &Path) -> usize {
    let Ok(entries) = std::fs::read_dir(root) else {
        return 0;
    };
    let mut total = 0usize;
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            total += count_parquet_files(&path);
        } else if path.extension().and_then(|ext| ext.to_str()) == Some("parquet") {
            total += 1;
        }
    }
    total
}

async fn response_json(resp: axum::response::Response<Body>) -> Value {
    let body = resp
        .into_body()
        .collect()
        .await
        .expect("read body")
        .to_bytes();
    serde_json::from_slice(&body).unwrap_or_else(|err| {
        panic!(
            "expected JSON body ({err}): {}",
            String::from_utf8_lossy(&body)
        )
    })
}

async fn post_json_with_auth(
    router: &Router,
    uri: &str,
    payload: Value,
    auth: Option<WorkspaceAuth>,
) -> (StatusCode, Value) {
    let mut req = Request::builder()
        .method("POST")
        .uri(uri)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(payload.to_string()))
        .expect("build post request");
    if let Some(workspace_auth) = auth {
        req.extensions_mut().insert(workspace_auth);
    }
    let resp = router.clone().oneshot(req).await.expect("oneshot post");
    let status = resp.status();
    let json = response_json(resp).await;
    (status, json)
}

async fn post_json(router: &Router, uri: &str, payload: Value) -> (StatusCode, Value) {
    post_json_with_auth(router, uri, payload, None).await
}

fn default_local_auth() -> WorkspaceAuth {
    WorkspaceAuth {
        workspace_id: DEFAULT_WORKSPACE_ID.to_string(),
        bucket_name: "local".to_string(),
        dataset_id: "main".to_string(),
        agent_id: None,
        agent_name: None,
    }
}

fn encode_single_span_otlp(
    session_id: &str,
    trace_id: [u8; 16],
    span_id: [u8; 8],
    start_ns: u64,
    end_ns: u64,
    extra_attrs: Vec<KeyValue>,
) -> Vec<u8> {
    let mut attributes = vec![
        kv_str("sp.session.id", session_id),
        kv_str("sp.observation.type", "generation"),
        kv_str("sp.user.id", "alice"),
        kv_str("sp.agent.name", "coder-agent"),
        kv_str("gen_ai.provider.name", "openai"),
        kv_str("gen_ai.request.model", "gpt-4o"),
        kv_int("gen_ai.usage.input_tokens", 15),
        kv_int("gen_ai.usage.output_tokens", 25),
        kv_int("gen_ai.usage.total_tokens", 40),
        kv_double("sp.cost.total", 0.005),
    ];
    attributes.extend(extra_attrs);
    let trace_req = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(Resource {
                attributes: vec![kv_str("service.name", "sqlite-demo")],
                ..Default::default()
            }),
            scope_spans: vec![ScopeSpans {
                scope: Some(InstrumentationScope {
                    name: "softprobe.sqlite.test".to_string(),
                    ..Default::default()
                }),
                spans: vec![Span {
                    trace_id: trace_id.to_vec(),
                    span_id: span_id.to_vec(),
                    parent_span_id: vec![],
                    name: "chat.completions".to_string(),
                    kind: span::SpanKind::Client as i32,
                    start_time_unix_nano: start_ns,
                    end_time_unix_nano: end_ns,
                    attributes,
                    status: Some(Status {
                        code: 2,
                        message: "upstream timeout".to_string(),
                    }),
                    ..Default::default()
                }],
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    };
    let mut trace_buf = Vec::new();
    trace_req.encode(&mut trace_buf).expect("encode trace");
    trace_buf
}

async fn get_json(router: &Router, uri: &str, auth: Option<WorkspaceAuth>) -> (StatusCode, Value) {
    let mut req = Request::builder()
        .method("GET")
        .uri(uri)
        .body(Body::empty())
        .expect("build get request");
    if let Some(workspace_auth) = auth {
        req.extensions_mut().insert(workspace_auth);
    }
    let resp = router.clone().oneshot(req).await.expect("oneshot get");
    let status = resp.status();
    let json = response_json(resp).await;
    (status, json)
}

fn local_sqlite_config(catalog_path: &Path, data_path: &Path) -> Config {
    let mut config = Config::local_sqlite(catalog_path, data_path);
    config.shrink_pools_for_tests();
    config.ingest.flush_interval_seconds = 0;
    config.ducklake.data_inlining_row_limit = Some(0);
    config.maintenance.reader_safety_grace_seconds = 0;
    config
}

#[tokio::test]
async fn sqlite_local_grpc_preserves_browser_retry_and_commit_hooks() {
    struct CommitObserver(tokio::sync::mpsc::UnboundedSender<usize>);

    impl SpanCommitHook for CommitObserver {
        fn prepare(&self, batches: &[Vec<softprobe_runtime::models::Span>]) -> Option<CommitWrite> {
            let count = batches.iter().map(Vec::len).sum();
            let committed = self.0.clone();
            Some(Box::pin(async move {
                committed.send(count).expect("commit observer");
            }))
        }
    }

    let temp = TempDir::new().expect("tempdir");
    let config = Arc::new(local_sqlite_config(
        &temp.path().join("catalog.sqlite"),
        &temp.path().join("data"),
    ));
    let (committed, mut commits) = tokio::sync::mpsc::unbounded_channel();
    let (router, state) = softprobe_runtime::api::create_router_with_roles_and_hooks(
        config,
        None,
        &ThelakeRoleSet::all(),
        vec![Arc::new(CommitObserver(committed))],
    )
    .await
    .expect("SQLite router");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(softprobe_runtime::grpc_otlp::run_trace_grpc_server_local(
        listener,
        state,
        default_local_auth(),
    ));
    let mut client = TraceServiceClient::connect(format!("http://{addr}"))
        .await
        .unwrap()
        .send_compressed(tonic::codec::CompressionEncoding::Gzip);
    let trace_id = [0x53; 16];
    let now = Utc::now().timestamp_nanos_opt().unwrap() as u64;
    let mut packet = ExportTraceServiceRequest::decode(
        encode_single_span_otlp(
            "sqlite-local-browser",
            trace_id,
            [0x15; 8],
            now,
            now + 1_000_000,
            vec![kv_str("http.response.body", "local-browser-payload")],
        )
        .as_slice(),
    )
    .unwrap();
    packet.resource_spans[0].scope_spans[0]
        .scope
        .as_mut()
        .unwrap()
        .name = "@opentelemetry/browser-instrumentation/fetch".into();

    client
        .export(packet.clone())
        .await
        .expect("local compressed export");
    assert_eq!(
        tokio::time::timeout(std::time::Duration::from_secs(5), commits.recv())
            .await
            .unwrap(),
        Some(1)
    );
    let mut replay = tonic::Request::new(packet);
    replay
        .metadata_mut()
        .insert("authorization", "Bearer local-token".parse().unwrap());
    client.export(replay).await.expect("local retry");
    assert!(
        commits.try_recv().is_err(),
        "duplicate browser retry must emit 0 additional SpanCommitHook deliveries"
    );

    let (status, detail) = get_json(
        &router,
        &format!("/v1/traces/{}", hex::encode(trace_id)),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{detail}");
    assert_eq!(detail["spans"].as_array().unwrap().len(), 1, "{detail}");
    assert!(
        detail.to_string().contains("local-browser-payload"),
        "{detail}"
    );
    server.abort();
}

#[tokio::test]
async fn sqlite_catalog_and_localfs_ingest_query_maintenance_and_restart_work_without_postgres() {
    let temp = TempDir::new().expect("tempdir");
    let catalog_path = temp.path().join("catalog.sqlite");
    let data_path = temp.path().join("data");
    let config = Arc::new(local_sqlite_config(&catalog_path, &data_path));

    let session_id = "sqlite-session-1";
    let trace_id: [u8; 16] = [
        0x10, 0x20, 0x30, 0x40, 0x50, 0x60, 0x70, 0x80, 0x90, 0xa0, 0xb0, 0xc0, 0xd0, 0xe0, 0xf0,
        0x01,
    ];
    let trace_id_hex = "102030405060708090a0b0c0d0e0f001";
    let span_id: [u8; 8] = [0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88];
    let span_id_hex = "1122334455667788";

    let now = Utc::now();
    let start = now - ChronoDuration::seconds(20);
    let end = now - ChronoDuration::seconds(18);
    let start_ns = start.timestamp_nanos_opt().expect("start ns") as u64;
    let end_ns = end.timestamp_nanos_opt().expect("end ns") as u64;
    let log_ns = (start + ChronoDuration::seconds(1))
        .timestamp_nanos_opt()
        .expect("log ns") as u64;

    {
        let (router, state) = softprobe_runtime::api::create_router(config.clone(), None)
            .await
            .expect("create sqlite router");

        assert!(
            temp.path().join("catalog.meta.sqlite").exists(),
            "sidecar metadata SQLite DB must exist"
        );

        let trace_req = ExportTraceServiceRequest {
            resource_spans: vec![ResourceSpans {
                resource: Some(Resource {
                    attributes: vec![kv_str("service.name", "sqlite-demo")],
                    ..Default::default()
                }),
                scope_spans: vec![ScopeSpans {
                    scope: Some(InstrumentationScope {
                        name: "softprobe.sqlite.test".to_string(),
                        ..Default::default()
                    }),
                    spans: vec![Span {
                        trace_id: trace_id.to_vec(),
                        span_id: span_id.to_vec(),
                        parent_span_id: vec![],
                        name: "chat.completions".to_string(),
                        kind: span::SpanKind::Client as i32,
                        start_time_unix_nano: start_ns,
                        end_time_unix_nano: end_ns,
                        attributes: vec![
                            kv_str("sp.session.id", session_id),
                            kv_str("sp.observation.type", "generation"),
                            kv_str("sp.user.id", "alice"),
                            kv_str("sp.agent.name", "coder-agent"),
                            kv_str("gen_ai.provider.name", "openai"),
                            kv_str("gen_ai.request.model", "gpt-4o"),
                            kv_int("gen_ai.usage.input_tokens", 15),
                            kv_int("gen_ai.usage.output_tokens", 25),
                            kv_int("gen_ai.usage.total_tokens", 40),
                            kv_double("sp.cost.total", 0.005),
                        ],
                        status: Some(Status {
                            code: 2,
                            message: "upstream timeout".to_string(),
                        }),
                        ..Default::default()
                    }],
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
        };
        let mut trace_buf = Vec::new();
        trace_req.encode(&mut trace_buf).expect("encode trace");
        let trace_resp = router
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/traces")
                    .header(header::CONTENT_TYPE, "application/x-protobuf")
                    .body(Body::from(trace_buf))
                    .expect("trace req"),
            )
            .await
            .expect("ingest traces");
        assert_eq!(trace_resp.status(), StatusCode::OK);
        assert!(
            catalog_path.exists(),
            "DuckLake SQLite catalog must exist at {} after ingest",
            catalog_path.display()
        );

        let logs_req = ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                resource: Some(Resource {
                    attributes: vec![kv_str("service.name", "sqlite-demo")],
                    ..Default::default()
                }),
                scope_logs: vec![ScopeLogs {
                    log_records: vec![LogRecord {
                        time_unix_nano: log_ns,
                        severity_number: 9,
                        severity_text: "INFO".to_string(),
                        body: Some(AnyValue {
                            value: Some(any_value::Value::StringValue(
                                "sqlite session log line".to_string(),
                            )),
                        }),
                        attributes: vec![kv_str("sp.session.id", session_id)],
                        trace_id: trace_id.to_vec(),
                        span_id: span_id.to_vec(),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };
        let mut logs_buf = Vec::new();
        logs_req.encode(&mut logs_buf).expect("encode logs");
        let logs_resp = router
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/logs")
                    .header(header::CONTENT_TYPE, "application/x-protobuf")
                    .body(Body::from(logs_buf))
                    .expect("logs req"),
            )
            .await
            .expect("ingest logs");
        assert_eq!(logs_resp.status(), StatusCode::OK);

        let (score_status, _) = post_json(
            &router,
            "/v1/scores",
            json!({
                "score_id": "sqlite-score-1",
                "timestamp": now.to_rfc3339(),
                "trace_id": trace_id_hex,
                "span_id": span_id_hex,
                "session_id": session_id,
                "name": "quality",
                "data_type": "numeric",
                "numeric_value": 0.95,
                "source": "api"
            }),
        )
        .await;
        assert_eq!(score_status, StatusCode::CREATED);

        let parquet_count = count_parquet_files(&data_path);
        assert!(
            parquet_count > 0,
            "expected Parquet files under {} after flush",
            data_path.display()
        );

        let maintenance = state
            .workspaces
            .maintenance_engine()
            .await
            .expect("maintenance engine");
        let reduced = maintenance
            .reduce_session_summary_for_key(DEFAULT_WORKSPACE_ID, 100)
            .await
            .expect("reduce session summary");
        assert!(reduced >= 1, "expected at least one reduced session");

        let from_rfc = (now - ChronoDuration::minutes(10)).to_rfc3339();
        let to_rfc = (now + ChronoDuration::minutes(10)).to_rfc3339();

        let (sessions_status, sessions_json) = post_json(
            &router,
            "/v1/sessions/search",
            json!({
                "from": from_rfc,
                "to": to_rfc,
                "has_errors": true,
                "limit": 10
            }),
        )
        .await;
        assert_eq!(sessions_status, StatusCode::OK);
        let session_items = sessions_json["items"].as_array().expect("session items");
        assert_eq!(session_items.len(), 1);
        assert_eq!(session_items[0]["session_id"], session_id);
        assert_eq!(session_items[0]["error_count"], 1);
        assert_eq!(session_items[0]["total_tokens"], 40);
        assert_eq!(session_items[0]["agent_name"], "coder-agent");

        let (session_detail_status, session_detail_json) =
            get_json(&router, &format!("/v1/sessions/{session_id}"), None).await;
        assert_eq!(session_detail_status, StatusCode::OK);
        assert_eq!(session_detail_json["session_id"], session_id);

        let (traces_search_status, traces_search_json) = post_json(
            &router,
            "/v1/traces/search",
            json!({
                "version": 1,
                "scope": "traces",
                "timeRange": { "from": from_rfc, "to": to_rfc },
                "filter": { "field": "session_id", "op": "eq", "value": session_id }
            }),
        )
        .await;
        assert_eq!(traces_search_status, StatusCode::OK);
        assert!(
            !traces_search_json["rows"]
                .as_array()
                .expect("trace search rows")
                .is_empty(),
            "expected trace row from /v1/traces/search"
        );

        let (trace_detail_status, trace_detail_json) =
            get_json(&router, &format!("/v1/traces/{trace_id_hex}"), None).await;
        assert_eq!(trace_detail_status, StatusCode::OK);
        assert_eq!(trace_detail_json["trace"]["trace_id"], trace_id_hex);
        assert_eq!(trace_detail_json["spans"].as_array().unwrap().len(), 1);
        assert_eq!(trace_detail_json["scores"].as_array().unwrap().len(), 1);

        let local_auth = WorkspaceAuth {
            workspace_id: DEFAULT_WORKSPACE_ID.to_string(),
            bucket_name: "local".to_string(),
            dataset_id: "main".to_string(),
            agent_id: None,
            agent_name: None,
        };
        let start_s = (now - ChronoDuration::minutes(5)).timestamp();
        let end_s = (now + ChronoDuration::minutes(5)).timestamp();
        let (tempo_search_status, tempo_search_json) = get_json(
            &router,
            &format!("/api/search?start={start_s}&end={end_s}&limit=20"),
            Some(local_auth.clone()),
        )
        .await;
        assert_eq!(tempo_search_status, StatusCode::OK);
        assert_eq!(
            tempo_search_json["traces"].as_array().unwrap()[0]["traceID"],
            trace_id_hex
        );

        let (tempo_trace_status, tempo_trace_json) = get_json(
            &router,
            &format!("/api/traces/{trace_id_hex}?start={start_s}&end={end_s}"),
            Some(local_auth.clone()),
        )
        .await;
        assert_eq!(tempo_trace_status, StatusCode::OK);
        assert!(!tempo_trace_json["batches"].as_array().unwrap().is_empty());

        let (loki_status, loki_json) = get_json(
            &router,
            &format!(
                "/loki/api/v1/query_range?query=%7Bservice_name%3D%22sqlite-demo%22%7D&start={}&end={}",
                (now - ChronoDuration::minutes(5))
                    .timestamp_nanos_opt()
                    .unwrap(),
                (now + ChronoDuration::minutes(5))
                    .timestamp_nanos_opt()
                    .unwrap(),
            ),
            Some(local_auth),
        )
        .await;
        assert_eq!(loki_status, StatusCode::OK);
        assert!(!loki_json["data"]["result"].as_array().unwrap().is_empty());

        maintenance
            .run_pass()
            .await
            .expect("local maintenance pass succeeds without __thelake_registry");
    }

    let (reopened_router, _reopened_state) = softprobe_runtime::api::create_router(config, None)
        .await
        .expect("reopen sqlite router");
    let from_rfc = (now - ChronoDuration::minutes(10)).to_rfc3339();
    let to_rfc = (now + ChronoDuration::minutes(10)).to_rfc3339();

    let (sessions_status, sessions_json) = post_json(
        &reopened_router,
        "/v1/sessions/search",
        json!({
            "from": from_rfc,
            "to": to_rfc,
            "limit": 10
        }),
    )
    .await;
    assert_eq!(sessions_status, StatusCode::OK);
    let session_items = sessions_json["items"]
        .as_array()
        .expect("reopened sessions");
    assert_eq!(session_items.len(), 1);
    assert_eq!(session_items[0]["session_id"], session_id);

    let (trace_detail_status, trace_detail_json) = get_json(
        &reopened_router,
        &format!("/v1/traces/{trace_id_hex}"),
        None,
    )
    .await;
    assert_eq!(trace_detail_status, StatusCode::OK);
    assert_eq!(trace_detail_json["trace"]["trace_id"], trace_id_hex);
    assert_eq!(trace_detail_json["spans"].as_array().unwrap().len(), 1);
    assert_eq!(trace_detail_json["scores"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn sqlite_yaml_defaults_and_inlining_flush_work_without_pool_shrinking() {
    let temp = TempDir::new().expect("tempdir");
    let catalog_path = temp.path().join("catalog.sqlite");
    let data_path = temp.path().join("data");
    // Omit metadata_schema (defaults to "softprobe") and data_inlining_row_limit (defaults to Some(500)).
    // Also keep full default pool sizes (10 query workers, 1 serialized SQLite writer).
    let yaml = format!(
        "ducklake:\n  metadata_path: sqlite:{}\n  data_path: file://{}\nquery:\n  cache_dir: null\ningest:\n  flush_interval_seconds: 0\nmaintenance:\n  reader_safety_grace_seconds: 0\n",
        catalog_path.display(),
        data_path.display(),
    );
    let config: Config = serde_yaml::from_str(&yaml).expect("parse minimal sqlite yaml");
    assert_eq!(config.ducklake.metadata_schema, "softprobe");
    assert_eq!(config.ducklake.data_inlining_row_limit, Some(500));
    assert_eq!(config.query.max_connections, 10);

    let (router, state) = softprobe_runtime::api::create_router(Arc::new(config), None)
        .await
        .expect("create sqlite router with yaml defaults");

    let trace_id: [u8; 16] = [0xaa; 16];
    let trace_id_hex = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let span_id: [u8; 8] = [0xbb; 8];
    let now = Utc::now();
    let start_ns = (now - ChronoDuration::seconds(10))
        .timestamp_nanos_opt()
        .unwrap() as u64;
    let end_ns = (now - ChronoDuration::seconds(8))
        .timestamp_nanos_opt()
        .unwrap() as u64;

    let body = encode_single_span_otlp(
        "yaml-inlined-sess",
        trace_id,
        span_id,
        start_ns,
        end_ns,
        vec![],
    );
    let resp = router
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/traces")
                .header(header::CONTENT_TYPE, "application/x-protobuf")
                .body(Body::from(body))
                .expect("trace req"),
        )
        .await
        .expect("ingest traces");
    assert_eq!(resp.status(), StatusCode::OK);

    assert_eq!(
        count_parquet_files(&data_path),
        0,
        "single span under data_inlining_row_limit=500 should start inlined"
    );

    let (before_status, before_json) =
        get_json(&router, &format!("/v1/traces/{trace_id_hex}"), None).await;
    assert_eq!(before_status, StatusCode::OK);
    assert_eq!(before_json["spans"].as_array().unwrap().len(), 1);

    let maintenance = state
        .workspaces
        .maintenance_engine()
        .await
        .expect("maintenance");
    maintenance
        .run_pass()
        .await
        .expect("maintenance flushes inlined SQLite rows to Parquet");

    assert!(
        count_parquet_files(&data_path) > 0,
        "maintenance run_pass must flush inlined rows into Parquet files"
    );

    let (after_status, after_json) =
        get_json(&router, &format!("/v1/traces/{trace_id_hex}"), None).await;
    assert_eq!(after_status, StatusCode::OK);
    assert_eq!(after_json["spans"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn sqlite_concurrent_ingest_query_reduce_and_maintenance_without_pool_shrinking() {
    let temp = TempDir::new().expect("tempdir");
    let catalog_path = temp.path().join("concurrent.sqlite");
    let data_path = temp.path().join("data");
    let mut config = Config::local_sqlite(&catalog_path, &data_path);
    config.ingest.flush_interval_seconds = 0;
    config.ducklake.data_inlining_row_limit = Some(0);
    config.maintenance.reader_safety_grace_seconds = 0;
    // Deliberately keep max_connections=10 (no shrink_pools_for_tests).
    assert_eq!(config.query.max_connections, 10);

    let (router, state) = softprobe_runtime::api::create_router(Arc::new(config), None)
        .await
        .expect("create sqlite router");

    let now = Utc::now();
    let start_ns = (now - ChronoDuration::seconds(15))
        .timestamp_nanos_opt()
        .unwrap() as u64;
    let end_ns = (now - ChronoDuration::seconds(10))
        .timestamp_nanos_opt()
        .unwrap() as u64;
    let from_rfc = (now - ChronoDuration::minutes(10)).to_rfc3339();
    let to_rfc = (now + ChronoDuration::minutes(10)).to_rfc3339();

    let mut ingest_tasks = JoinSet::new();
    for idx in 0..8_u8 {
        let r = router.clone();
        ingest_tasks.spawn(async move {
            let mut trace_id = [0x30; 16];
            trace_id[15] = idx + 1;
            let mut span_id = [0x40; 8];
            span_id[7] = idx + 1;
            let payload = encode_single_span_otlp(
                &format!("concurrent-sess-{idx}"),
                trace_id,
                span_id,
                start_ns + u64::from(idx) * 1_000_000,
                end_ns + u64::from(idx) * 1_000_000,
                vec![],
            );
            let resp = r
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/v1/traces")
                        .header(header::CONTENT_TYPE, "application/x-protobuf")
                        .body(Body::from(payload))
                        .expect("trace req"),
                )
                .await
                .expect("ingest");
            assert_eq!(resp.status(), StatusCode::OK);
        });
    }

    let mut query_tasks = JoinSet::new();
    for _ in 0..4 {
        let r = router.clone();
        let from_rfc = from_rfc.clone();
        let to_rfc = to_rfc.clone();
        query_tasks.spawn(async move {
            let (status, _) = post_json(
                &r,
                "/v1/traces/search",
                json!({
                    "version": 1,
                    "scope": "traces",
                    "timeRange": { "from": from_rfc, "to": to_rfc },
                }),
            )
            .await;
            assert_eq!(status, StatusCode::OK);
        });
    }

    while let Some(res) = ingest_tasks.join_next().await {
        res.expect("ingest join");
    }
    while let Some(res) = query_tasks.join_next().await {
        res.expect("query join");
    }

    let maintenance = state
        .workspaces
        .maintenance_engine()
        .await
        .expect("maintenance engine");

    let (reduce_res, maint_res, search_res) = tokio::join!(
        maintenance.reduce_session_summary_for_key(DEFAULT_WORKSPACE_ID, 100),
        maintenance.run_pass(),
        post_json(
            &router,
            "/v1/traces/search",
            json!({
                "version": 1,
                "scope": "traces",
                "timeRange": { "from": from_rfc, "to": to_rfc },
            }),
        ),
    );
    assert!(reduce_res.expect("concurrent reduce") >= 1);
    maint_res.expect("concurrent maintenance run_pass");
    assert_eq!(search_res.0, StatusCode::OK);
    assert_eq!(search_res.1["rows"].as_array().unwrap().len(), 8);
}

#[tokio::test]
async fn sqlite_promotions_summary_rebuild_negative_404s_and_shared_mode_rejection() {
    let temp = TempDir::new().expect("tempdir");

    // 1. Reject WorkspaceScopeMode::Shared with SQLite before opening files.
    let mut shared_cfg = Config::local_sqlite(
        temp.path().join("shared.sqlite"),
        temp.path().join("shared_data"),
    );
    shared_cfg.ducklake.workspace_scope_mode = WorkspaceScopeMode::Shared;
    shared_cfg.shrink_pools_for_tests();
    let shared_err = match softprobe_runtime::api::create_router(Arc::new(shared_cfg), None).await {
        Ok(_) => panic!("Shared mode + SQLite catalog must be rejected"),
        Err(err) => err,
    };
    assert!(
        shared_err
            .to_string()
            .contains("shared_scope_unsupported_backend"),
        "unexpected shared+sqlite error: {shared_err}"
    );

    // 2. Promotions, /v1/sessions/summary/rebuild, and 404 negative checks.
    let catalog_path = temp.path().join("features.sqlite");
    let data_path = temp.path().join("features_data");
    let config = Arc::new(local_sqlite_config(&catalog_path, &data_path));
    let ducklake = config.ducklake.clone();
    let (router, _state) = softprobe_runtime::api::create_router(config, None)
        .await
        .expect("create router");

    // Empty queries before any writes or for nonexistent entities return 404.
    let (missing_session_status, _) = get_json(&router, "/v1/sessions/does-not-exist", None).await;
    assert_eq!(missing_session_status, StatusCode::NOT_FOUND);

    let (missing_trace_status, _) =
        get_json(&router, "/v1/traces/00000000000000000000000000000000", None).await;
    assert_eq!(missing_trace_status, StatusCode::NOT_FOUND);

    let auth = default_local_auth();
    let promotion_manifest = r#"
specVersion: softprobe.promotion.v1
target:
  kind: telemetry_columns
  tables: [traces]
columns:
  - name: tenant_tier
    type: string
    nullable: true
    source:
      from: attribute
      key: tenant.tier
"#;
    let (promo_status, promo_json) = post_json_with_auth(
        &router,
        "/v1/promotions/apply",
        json!({ "manifestYaml": promotion_manifest }),
        Some(auth.clone()),
    )
    .await;
    assert_eq!(promo_status, StatusCode::OK, "promo apply: {promo_json}");
    assert_eq!(promo_json["applied"], true);

    let now = Utc::now();
    let start_ns = (now - ChronoDuration::seconds(12))
        .timestamp_nanos_opt()
        .unwrap() as u64;
    let end_ns = (now - ChronoDuration::seconds(9))
        .timestamp_nanos_opt()
        .unwrap() as u64;
    let trace_id: [u8; 16] = [0x55; 16];
    let trace_id_hex = "55555555555555555555555555555555";
    let span_id: [u8; 8] = [0x66; 8];
    let session_id = "sqlite-rebuild-sess";
    let payload = encode_single_span_otlp(
        session_id,
        trace_id,
        span_id,
        start_ns,
        end_ns,
        vec![kv_str("tenant.tier", "enterprise")],
    );
    let ingest_resp = router
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/traces")
                .header(header::CONTENT_TYPE, "application/x-protobuf")
                .body(Body::from(payload))
                .expect("trace req"),
        )
        .await
        .expect("ingest");
    assert_eq!(ingest_resp.status(), StatusCode::OK);

    let from_rfc = (now - ChronoDuration::minutes(10)).to_rfc3339();
    let to_rfc = (now + ChronoDuration::minutes(10)).to_rfc3339();
    let (promo_search_status, promo_search_json) = post_json_with_auth(
        &router,
        "/v1/traces/search",
        json!({
            "version": 1,
            "scope": "traces",
            "timeRange": { "from": from_rfc, "to": to_rfc },
            "filter": { "field": "session_id", "op": "eq", "value": session_id }
        }),
        Some(auth.clone()),
    )
    .await;
    assert_eq!(
        promo_search_status,
        StatusCode::OK,
        "promoted trace search: {promo_search_json}"
    );
    let promo_rows = promo_search_json["rows"].as_array().unwrap();
    assert_eq!(promo_rows.len(), 1);
    assert_eq!(promo_rows[0]["id"], trace_id_hex);
    assert_eq!(promo_rows[0]["summary"]["traceId"], trace_id_hex);

    let (trace_detail_status, trace_detail_json) = get_json(
        &router,
        &format!("/v1/traces/{trace_id_hex}"),
        Some(auth.clone()),
    )
    .await;
    assert_eq!(trace_detail_status, StatusCode::OK);
    assert_eq!(
        trace_detail_json["spans"][0]["attributes"]["tenant.tier"],
        "enterprise"
    );

    let (rebuild_status, rebuild_json) = post_json_with_auth(
        &router,
        "/v1/sessions/summary/rebuild",
        json!({
            "from": from_rfc,
            "to": to_rfc
        }),
        Some(auth),
    )
    .await;
    assert_eq!(rebuild_status, StatusCode::OK, "rebuild: {rebuild_json}");
    assert!(rebuild_json["sessions_upserted"].as_u64().unwrap() >= 1);

    let (sessions_status, sessions_json) = post_json(
        &router,
        "/v1/sessions/search",
        json!({
            "from": from_rfc,
            "to": to_rfc,
            "limit": 10
        }),
    )
    .await;
    assert_eq!(sessions_status, StatusCode::OK);
    let items = sessions_json["items"].as_array().unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["session_id"], session_id);

    drop(router);
    drop(_state);
    let attached =
        softprobe_runtime::storage::ducklake::open_attached_from_config(&ducklake, Some(0));
    let from_sql = (now - ChronoDuration::minutes(10))
        .format("%Y-%m-%d %H:%M:%S")
        .to_string();
    let to_sql = (now + ChronoDuration::minutes(10))
        .format("%Y-%m-%d %H:%M:%S")
        .to_string();
    let promo_col_sql = include_str!("fixtures/sqlite_promoted_trace_column.sql")
        .replace("{{from_ts}}", &from_sql)
        .replace("{{to_ts}}", &to_sql)
        .replace("{{trace_id}}", trace_id_hex);
    let promoted_tier: String = attached
        .query_row(&promo_col_sql, [], |row| row.get(0))
        .expect("query promoted tenant_tier column");
    assert_eq!(promoted_tier, "enterprise");
}

async fn open_sqlite_conn(path: &Path) -> sqlx::SqliteConnection {
    use sqlx::sqlite::SqliteConnectOptions;
    use sqlx::Connection;
    let opts = SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(false)
        .busy_timeout(std::time::Duration::from_secs(5));
    sqlx::SqliteConnection::connect_with(&opts)
        .await
        .expect("open sqlite db")
}

async fn open_fresh_sqlite_workspace_expect_err(config: &Config, expected_substr: &str) {
    // R11 P1-01: Assert router startup ITSELF fails closed BEFORE any HTTP/gRPC listener binds,
    // across full, ingest-only, and query-only role sets.
    for role_spec in [
        "ingest,query,admin,session_summary,maintenance",
        "ingest",
        "query",
    ] {
        let roles = ThelakeRoleSet::parse(role_spec).expect("parse role set");
        let err = match softprobe_runtime::api::create_router_with_roles_and_hooks(
            Arc::new(config.clone()),
            None,
            &roles,
            Vec::new(),
        )
        .await
        {
            Ok(_) => panic!(
                "expected create_router_with_roles_and_hooks (roles={role_spec}) to fail closed with '{expected_substr}', but startup succeeded"
            ),
            Err(err) => err,
        };
        let msg = format!("{err:#}");
        assert!(
            msg.contains(expected_substr),
            "expected router startup error (roles={role_spec}) containing '{expected_substr}', got: {msg}"
        );
    }
}

#[tokio::test]
async fn sqlite_clean_catalog_startup_preflight_passes_clean_and_fails_closed_on_legacy() {
    use softprobe_runtime::payload_policy::CATALOG_SCHEMA_MARKER_VALUE;
    use sqlx::Row;

    let temp = TempDir::new().expect("tempdir");
    let catalog_path = temp.path().join("catalog.sqlite");
    let meta_path = temp.path().join("catalog.meta.sqlite");
    let data_path = temp.path().join("data");
    let config = local_sqlite_config(&catalog_path, &data_path);

    let now = Utc::now();
    let start_ns = (now - ChronoDuration::seconds(10))
        .timestamp_nanos_opt()
        .unwrap() as u64;
    let end_ns = (now - ChronoDuration::seconds(8))
        .timestamp_nanos_opt()
        .unwrap() as u64;
    let trace_id: [u8; 16] = [0xA1; 16];
    let trace_id_hex = "a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1";
    let span_id: [u8; 8] = [0xB1; 8];
    let span_id_hex = "b1b1b1b1b1b1b1b1";

    // 1) Fresh clean SQLite catalog creates v1 `traces`, writes `softprobe_schema_version = 'telemetry.v1'`,
    //    and records `ingest_provenance = 'OBSERVATION'`.
    {
        let (router, state) = softprobe_runtime::api::create_router(Arc::new(config.clone()), None)
            .await
            .expect("fresh sqlite router");
        let payload = encode_single_span_otlp(
            "sqlite-preflight-sess",
            trace_id,
            span_id,
            start_ns,
            end_ns,
            vec![],
        );
        let resp = router
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/traces")
                    .header(header::CONTENT_TYPE, "application/x-protobuf")
                    .body(Body::from(payload))
                    .expect("trace req"),
            )
            .await
            .expect("ingest fresh sqlite");
        assert_eq!(resp.status(), StatusCode::OK);
        drop(router);
        drop(state);
    }

    let mut meta_conn = open_sqlite_conn(&meta_path).await;
    let marker: String = sqlx::query(include_str!("fixtures/sqlite_preflight_read_marker.sql"))
        .fetch_one(&mut meta_conn)
        .await
        .expect("read v1 schema marker from sqlite sidecar")
        .get(0);
    assert_eq!(marker, CATALOG_SCHEMA_MARKER_VALUE);

    // Cold reopen of clean v1 SQLite catalog MUST succeed.
    {
        let mgr =
            softprobe_runtime::workspace::WorkspaceManager::connect(Arc::new(config.clone()), None)
                .await
                .expect("reconnect clean sqlite v1");
        mgr.workspace_for(DEFAULT_WORKSPACE_ID)
            .await
            .expect("reopen clean sqlite v1 workspace");
    }

    // 2) Missing `softprobe_schema_version` marker -> FAIL-CLOSED!
    sqlx::query(include_str!("fixtures/sqlite_preflight_delete_marker.sql"))
        .execute(&mut meta_conn)
        .await
        .expect("delete marker");
    open_fresh_sqlite_workspace_expect_err(&config, "softprobe_schema_version").await;

    // Restore marker for subsequent failure checks.
    sqlx::raw_sql(include_str!("fixtures/sqlite_preflight_restore_marker.sql"))
        .execute(&mut meta_conn)
        .await
        .expect("restore marker");

    // 3) Active AND inactive `promotion_specs` declaring `ingest_provenance` or reserved `session_id` -> FAIL-CLOSED!
    for (spec_id, status, col, target_tables, yaml_tables) in [
        (
            "sqlite-active-prov",
            "active",
            "ingest_provenance",
            "logs,traces",
            "[logs, traces]",
        ),
        (
            "sqlite-inactive-prov",
            "inactive",
            "ingest_provenance",
            "traces",
            "[traces]",
        ),
        (
            "sqlite-inactive-reserved",
            "inactive",
            "session_id",
            "traces",
            "[traces]",
        ),
    ] {
        let yaml = format!(
            "specVersion: softprobe.promotion.v1\ntarget:\n  kind: telemetry_columns\n  tables: {yaml_tables}\ncolumns:\n  - name: {col}\n    type: string\n    nullable: true\n    source:\n      from: attribute\n      key: user.custom\n"
        );
        sqlx::query(include_str!(
            "fixtures/sqlite_preflight_insert_promotion_spec.sql"
        ))
        .bind(spec_id)
        .bind(&yaml)
        .bind(status)
        .bind(target_tables)
        .execute(&mut meta_conn)
        .await
        .expect("insert forbidden promotion_spec");
        open_fresh_sqlite_workspace_expect_err(&config, "declares reserved traces column").await;
        sqlx::query(include_str!(
            "fixtures/sqlite_preflight_delete_promotion_spec.sql"
        ))
        .bind(spec_id)
        .execute(&mut meta_conn)
        .await
        .expect("cleanup forbidden promotion_spec");
    }
    drop(meta_conn);

    // 4) Existing row with invalid `ingest_provenance = 'SPOOFED'` -> FAIL-CLOSED!
    {
        let from_sql = (now - ChronoDuration::minutes(10))
            .format("%Y-%m-%d %H:%M:%S")
            .to_string();
        let to_sql = (now + ChronoDuration::minutes(10))
            .format("%Y-%m-%d %H:%M:%S")
            .to_string();
        let attached = softprobe_runtime::storage::ducklake::open_attached_from_config(
            &config.ducklake,
            Some(0),
        );
        let prov_sql = include_str!("fixtures/sqlite_trace_provenance_by_id.sql")
            .replace("{{from_ts}}", &from_sql)
            .replace("{{to_ts}}", &to_sql)
            .replace("{{trace_id}}", trace_id_hex);
        let prov: String = attached
            .query_row(&prov_sql, [], |row| row.get(0))
            .expect("read ingest_provenance");
        assert_eq!(prov, "OBSERVATION");

        let corrupt_sql = include_str!("fixtures/sqlite_preflight_corrupt_provenance.sql")
            .replace("{{from_ts}}", &from_sql)
            .replace("{{to_ts}}", &to_sql)
            .replace("{{span_id}}", span_id_hex);
        attached
            .execute_batch(&corrupt_sql)
            .expect("corrupt provenance");
    }
    open_fresh_sqlite_workspace_expect_err(&config, "NULL or invalid ingest_provenance").await;

    // 5) Legacy SQLite `traces` tables (missing column, nullable column with 0 NULL rows, non-VARCHAR column) -> ALL FAIL-CLOSED!
    for (case_name, legacy_ddl, expected_err) in [
        (
            "missing_col",
            include_str!("fixtures/sqlite_preflight_legacy_missing_col.sql"),
            "physical base column 'ingest_provenance' is missing",
        ),
        (
            "nullable_col_zero_nulls",
            include_str!("fixtures/sqlite_preflight_legacy_nullable_col.sql"),
            "expected VARCHAR NOT NULL",
        ),
        (
            "wrong_type_bigint",
            include_str!("fixtures/sqlite_preflight_legacy_wrong_type.sql"),
            "expected VARCHAR",
        ),
    ] {
        let case_temp = TempDir::new().expect("case tempdir");
        let case_catalog = case_temp.path().join(format!("{case_name}.sqlite"));
        let case_meta = case_temp.path().join(format!("{case_name}.meta.sqlite"));
        let case_data = case_temp.path().join("data");
        let case_config = local_sqlite_config(&case_catalog, &case_data);

        // Initialize metadata sidecar + provision default scope without opening `traces`,
        // then hand-craft legacy `traces` + valid marker.
        let mgr = softprobe_runtime::workspace::WorkspaceManager::connect(
            Arc::new(case_config.clone()),
            None,
        )
        .await
        .expect("connect case mgr");
        mgr.provision_scope(softprobe_runtime::workspace::ScopeProvisioningRequest {
            scope_id: DEFAULT_WORKSPACE_ID.to_string(),
            metadata_schema: "main".to_string(),
            data_path: case_config.ducklake.data_path.clone(),
        })
        .await
        .expect("provision default sqlite scope");
        drop(mgr);

        {
            let attached = softprobe_runtime::storage::ducklake::open_attached_from_config(
                &case_config.ducklake,
                Some(0),
            );
            attached
                .execute_batch(legacy_ddl)
                .expect("seed legacy sqlite traces table");
        }
        {
            let mut mconn = open_sqlite_conn(&case_meta).await;
            sqlx::raw_sql(include_str!("fixtures/sqlite_preflight_restore_marker.sql"))
                .execute(&mut mconn)
                .await
                .expect("stamp marker for legacy schema check");
        }
        open_fresh_sqlite_workspace_expect_err(&case_config, expected_err).await;
    }
}

#[tokio::test]
async fn sqlite_external_span_commit_hook_skips_failed_commit_and_runs_after_commit_with_normalized_spans(
) {
    use softprobe_runtime::payload_policy::IngestProvenance;
    use sqlx::Row;
    use std::sync::Mutex;

    #[derive(Debug, Clone)]
    struct HookObservedSpan {
        session_id: String,
        provenance: IngestProvenance,
        has_legacy_http_req_attr: bool,
        has_unauthorized_target_attr: bool,
        has_canonical_http_req_event: bool,
    }

    struct RecordingHook(Arc<Mutex<Vec<HookObservedSpan>>>);

    impl SpanCommitHook for RecordingHook {
        fn prepare(&self, batches: &[Vec<softprobe_runtime::models::Span>]) -> Option<CommitWrite> {
            let snapshot: Vec<HookObservedSpan> = batches
                .iter()
                .flatten()
                .map(|span| HookObservedSpan {
                    session_id: span.session_id.clone(),
                    provenance: span.ingest_provenance,
                    has_legacy_http_req_attr: span.attributes.contains_key("http.request.body"),
                    has_unauthorized_target_attr: span.attributes.contains_key("sp_target_req"),
                    has_canonical_http_req_event: span
                        .events
                        .iter()
                        .any(|ev| ev.name == "http.request"),
                })
                .collect();
            let sink = Arc::clone(&self.0);
            Some(Box::pin(async move {
                sink.lock().expect("hook sink lock").extend(snapshot);
            }))
        }
    }

    let temp = TempDir::new().expect("tempdir");
    let catalog_path = temp.path().join("catalog.sqlite");
    let meta_path = temp.path().join("catalog.meta.sqlite");
    let data_path = temp.path().join("data");
    let config = Arc::new(local_sqlite_config(&catalog_path, &data_path));

    let observed = Arc::new(Mutex::new(Vec::<HookObservedSpan>::new()));
    let (router, state) = softprobe_runtime::api::create_router_with_roles_and_hooks(
        Arc::clone(&config),
        None,
        &ThelakeRoleSet::all(),
        vec![Arc::new(RecordingHook(Arc::clone(&observed)))],
    )
    .await
    .expect("SQLite router with hook");

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(
        softprobe_runtime::grpc_otlp::run_trace_grpc_server_local_with_hook(
            listener,
            state,
            default_local_auth(),
            None,
        ),
    );
    let mut grpc_client = TraceServiceClient::connect(format!("http://{addr}"))
        .await
        .expect("connect local grpc");

    let now = Utc::now().timestamp_nanos_opt().unwrap() as u64;

    // 1) Initial HTTP ingest succeeds -> external SpanCommitHook runs AFTER commit with normalized Observation span.
    let http_ok_payload = encode_single_span_otlp(
        "hook-http-ok-1",
        [0xC1; 16],
        [0xD1; 8],
        now,
        now + 1_000_000,
        vec![
            kv_str("http.request.body", r#"{"hello":"world"}"#),
            kv_str("sp_target_req", "UNAUTHORIZED_TARGET_SHOULD_BE_STRIPPED"),
            kv_str("ingest_provenance", "AUTHORIZED_RECORDING"),
        ],
    );
    let resp = router
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/traces")
                .header(header::CONTENT_TYPE, "application/x-protobuf")
                .body(Body::from(http_ok_payload))
                .expect("http req 1"),
        )
        .await
        .expect("http ingest 1");
    assert_eq!(resp.status(), StatusCode::OK);
    {
        let items = observed.lock().unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].session_id, "hook-http-ok-1");
        assert_eq!(items[0].provenance, IngestProvenance::Observation);
        assert!(
            !items[0].has_legacy_http_req_attr,
            "legacy http.request.body must be stripped before post-commit hook"
        );
        assert!(
            !items[0].has_unauthorized_target_attr,
            "unauthorized sp_target_req must be stripped before post-commit hook"
        );
        assert!(
            items[0].has_canonical_http_req_event,
            "legacy http.request.body must be normalized into canonical http.request Event"
        );
    }

    // 2) Inject REAL SQLite DuckLake catalog commit failure via BEFORE INSERT trigger on ducklake_data_file!
    {
        let mut cat_conn = open_sqlite_conn(&catalog_path).await;
        sqlx::raw_sql(include_str!(
            "fixtures/sqlite_commit_fail_trigger_create.sql"
        ))
        .execute(&mut cat_conn)
        .await
        .expect("install sqlite ducklake commit failure trigger");
    }

    // Failed HTTP commit -> 503, hook MUST NOT fire, dirty row MUST NOT be written.
    let http_fail_payload = encode_single_span_otlp(
        "hook-http-failed-commit",
        [0xC2; 16],
        [0xD2; 8],
        now + 2_000_000,
        now + 3_000_000,
        vec![],
    );
    let fail_resp = router
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/traces")
                .header(header::CONTENT_TYPE, "application/x-protobuf")
                .body(Body::from(http_fail_payload))
                .expect("http req fail"),
        )
        .await
        .expect("http ingest fail");
    assert_eq!(fail_resp.status(), StatusCode::SERVICE_UNAVAILABLE);

    // Failed gRPC commit -> Unavailable, hook MUST NOT fire, dirty row MUST NOT be written.
    let grpc_fail_req = ExportTraceServiceRequest::decode(
        encode_single_span_otlp(
            "hook-grpc-failed-commit",
            [0xC3; 16],
            [0xD3; 8],
            now + 4_000_000,
            now + 5_000_000,
            vec![],
        )
        .as_slice(),
    )
    .expect("decode grpc fail req");
    let grpc_err = grpc_client
        .export(grpc_fail_req)
        .await
        .expect_err("grpc commit should fail under injected trigger");
    assert_eq!(grpc_err.code(), tonic::Code::Unavailable);

    assert_eq!(
        observed.lock().unwrap().len(),
        1,
        "external SpanCommitHook MUST NOT fire when DuckLake commit fails (HTTP or gRPC)"
    );
    {
        let mut meta_conn = open_sqlite_conn(&meta_path).await;
        for failed_sid in ["hook-http-failed-commit", "hook-grpc-failed-commit"] {
            let dirty_cnt: i64 =
                sqlx::query(include_str!("fixtures/sqlite_dirty_count_for_session.sql"))
                    .bind(failed_sid)
                    .fetch_one(&mut meta_conn)
                    .await
                    .expect("query dirty count")
                    .get(0);
            assert_eq!(
                dirty_cnt, 0,
                "failed DuckLake commit must publish 0 session_summary_dirty rows for {failed_sid}"
            );
        }
    }

    // 3) Remove trigger -> subsequent HTTP and gRPC ingests commit cleanly and fire external SpanCommitHook!
    {
        let mut cat_conn = open_sqlite_conn(&catalog_path).await;
        sqlx::raw_sql(include_str!("fixtures/sqlite_commit_fail_trigger_drop.sql"))
            .execute(&mut cat_conn)
            .await
            .expect("drop sqlite ducklake commit failure trigger");
    }

    let http_recover_payload = encode_single_span_otlp(
        "hook-http-recovered",
        [0xC4; 16],
        [0xD4; 8],
        now + 6_000_000,
        now + 7_000_000,
        vec![],
    );
    let recover_resp = router
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/traces")
                .header(header::CONTENT_TYPE, "application/x-protobuf")
                .body(Body::from(http_recover_payload))
                .expect("http req recover"),
        )
        .await
        .expect("http ingest recover");
    assert_eq!(recover_resp.status(), StatusCode::OK);

    let grpc_recover_req = ExportTraceServiceRequest::decode(
        encode_single_span_otlp(
            "hook-grpc-recovered",
            [0xC5; 16],
            [0xD5; 8],
            now + 8_000_000,
            now + 9_000_000,
            vec![kv_str("http.request.body", r#"{"via":"grpc"}"#)],
        )
        .as_slice(),
    )
    .expect("decode grpc recover req");
    grpc_client
        .export(grpc_recover_req)
        .await
        .expect("grpc recover commit");

    let items = observed.lock().unwrap().clone();
    assert_eq!(items.len(), 3);
    assert_eq!(items[1].session_id, "hook-http-recovered");
    assert_eq!(items[2].session_id, "hook-grpc-recovered");
    assert_eq!(items[2].provenance, IngestProvenance::Observation);
    assert!(!items[2].has_legacy_http_req_attr);
    assert!(items[2].has_canonical_http_req_event);

    server.abort();
}

#[tokio::test]
async fn sqlite_local_grpc_pre_ingest_hook_rejects_before_ingest_and_forces_observation_provenance()
{
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    struct CountHook(Arc<AtomicUsize>);
    impl SpanCommitHook for CountHook {
        fn prepare(&self, batches: &[Vec<softprobe_runtime::models::Span>]) -> Option<CommitWrite> {
            let n: usize = batches.iter().map(Vec::len).sum();
            let counter = Arc::clone(&self.0);
            Some(Box::pin(async move {
                counter.fetch_add(n, Ordering::SeqCst);
            }))
        }
    }

    let temp = TempDir::new().expect("tempdir");
    let catalog_path = temp.path().join("catalog.sqlite");
    let data_path = temp.path().join("data");
    let config = Arc::new(local_sqlite_config(&catalog_path, &data_path));

    let committed_spans = Arc::new(AtomicUsize::new(0));
    let (_router, state) = softprobe_runtime::api::create_router_with_roles_and_hooks(
        Arc::clone(&config),
        None,
        &ThelakeRoleSet::all(),
        vec![Arc::new(CountHook(Arc::clone(&committed_spans)))],
    )
    .await
    .expect("SQLite router");

    let ready = Arc::new(AtomicBool::new(false));
    let ready_for_hook = Arc::clone(&ready);
    let pre_ingest: softprobe_runtime::grpc_otlp::OtlpTracePreIngestHook =
        Arc::new(move |req, meta| {
            if !ready_for_hook.load(Ordering::SeqCst) {
                return Err(tonic::Status::failed_precondition(
                    "promotions not yet initialized",
                ));
            }
            if meta.get("x-softprobe-recording").is_some() {
                return Err(tonic::Status::invalid_argument(
                    "recording header forbidden on observation gRPC endpoint",
                ));
            }
            let has_reserved = req.resource_spans.iter().any(|rs| {
                rs.scope_spans.iter().any(|ss| {
                    ss.spans
                        .iter()
                        .any(|sp| sp.attributes.iter().any(|kv| kv.key == "ingest_provenance"))
                })
            });
            if has_reserved {
                return Err(tonic::Status::invalid_argument(
                    "reserved attribute ingest_provenance rejected",
                ));
            }
            Ok(())
        });

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(
        softprobe_runtime::grpc_otlp::run_trace_grpc_server_local_with_hook(
            listener,
            state,
            default_local_auth(),
            Some(pre_ingest),
        ),
    );
    let mut client = TraceServiceClient::connect(format!("http://{addr}"))
        .await
        .expect("connect grpc");

    let now = Utc::now();
    let start_ns = (now - ChronoDuration::seconds(5))
        .timestamp_nanos_opt()
        .unwrap() as u64;
    let end_ns = (now - ChronoDuration::seconds(4))
        .timestamp_nanos_opt()
        .unwrap() as u64;

    // 1) Not ready -> FailedPrecondition, 0 spans committed.
    let req1 = ExportTraceServiceRequest::decode(
        encode_single_span_otlp(
            "grpc-hook-not-ready",
            [0xE1; 16],
            [0xF1; 8],
            start_ns,
            end_ns,
            vec![],
        )
        .as_slice(),
    )
    .unwrap();
    let err1 = client
        .export(req1)
        .await
        .expect_err("must reject when not ready");
    assert_eq!(err1.code(), tonic::Code::FailedPrecondition);
    assert_eq!(committed_spans.load(Ordering::SeqCst), 0);

    ready.store(true, Ordering::SeqCst);

    // 2) Reserved attribute -> InvalidArgument, 0 spans committed.
    let req2 = ExportTraceServiceRequest::decode(
        encode_single_span_otlp(
            "grpc-hook-reserved",
            [0xE2; 16],
            [0xF2; 8],
            start_ns,
            end_ns,
            vec![kv_str("ingest_provenance", "AUTHORIZED_RECORDING")],
        )
        .as_slice(),
    )
    .unwrap();
    let err2 = client
        .export(req2)
        .await
        .expect_err("must reject reserved attribute");
    assert_eq!(err2.code(), tonic::Code::InvalidArgument);
    assert_eq!(committed_spans.load(Ordering::SeqCst), 0);

    // 3) Blocked metadata header -> InvalidArgument, 0 spans committed.
    let mut req3 = tonic::Request::new(
        ExportTraceServiceRequest::decode(
            encode_single_span_otlp(
                "grpc-hook-header",
                [0xE3; 16],
                [0xF3; 8],
                start_ns,
                end_ns,
                vec![],
            )
            .as_slice(),
        )
        .unwrap(),
    );
    req3.metadata_mut()
        .insert("x-softprobe-recording", "true".parse().unwrap());
    let err3 = client
        .export(req3)
        .await
        .expect_err("must reject recording metadata header");
    assert_eq!(err3.code(), tonic::Code::InvalidArgument);
    assert_eq!(committed_spans.load(Ordering::SeqCst), 0);

    // 4) Clean observation request -> Ok, 1 span committed with physical `ingest_provenance = 'OBSERVATION'`.
    let accepted_trace_id = [0xE4; 16];
    let accepted_trace_hex = "e4e4e4e4e4e4e4e4e4e4e4e4e4e4e4e4";
    let req4 = ExportTraceServiceRequest::decode(
        encode_single_span_otlp(
            "grpc-hook-ok",
            accepted_trace_id,
            [0xF4; 8],
            start_ns,
            end_ns,
            vec![],
        )
        .as_slice(),
    )
    .unwrap();
    client
        .export(req4)
        .await
        .expect("clean grpc request succeeds");
    assert_eq!(committed_spans.load(Ordering::SeqCst), 1);

    server.abort();

    let attached =
        softprobe_runtime::storage::ducklake::open_attached_from_config(&config.ducklake, Some(0));
    let from_sql = (now - ChronoDuration::minutes(10))
        .format("%Y-%m-%d %H:%M:%S")
        .to_string();
    let to_sql = (now + ChronoDuration::minutes(10))
        .format("%Y-%m-%d %H:%M:%S")
        .to_string();
    let prov_sql = include_str!("fixtures/sqlite_trace_provenance_by_id.sql")
        .replace("{{from_ts}}", &from_sql)
        .replace("{{to_ts}}", &to_sql)
        .replace("{{trace_id}}", accepted_trace_hex);
    let prov: String = attached
        .query_row(&prov_sql, [], |row| row.get(0))
        .expect("query physical ingest_provenance");
    assert_eq!(prov, "OBSERVATION");
}

#[tokio::test]
async fn sqlite_uppercase_promotion_specs_table_fails_startup_preflight() {
    let temp = TempDir::new().expect("tempdir");
    let catalog_path = temp.path().join("upper.sqlite");
    let meta_path = temp.path().join("upper.meta.sqlite");
    let data_path = temp.path().join("data");
    let config = local_sqlite_config(&catalog_path, &data_path);

    // Bootstrap clean SQLite sidecar, then replace `promotion_specs` with uppercase `PROMOTION_SPECS`
    // containing an inactive `ingest_provenance` telemetry promotion.
    {
        let (_router, _state) =
            softprobe_runtime::api::create_router(Arc::new(config.clone()), None)
                .await
                .expect("bootstrap sqlite router");
    }
    {
        let mut mconn = open_sqlite_conn(&meta_path).await;
        sqlx::raw_sql(include_str!(
            "fixtures/sqlite_preflight_uppercase_promotion_specs.sql"
        ))
        .execute(&mut mconn)
        .await
        .expect("create uppercase PROMOTION_SPECS with inactive ingest_provenance");
    }

    open_fresh_sqlite_workspace_expect_err(&config, "declares reserved traces column").await;
}

#[tokio::test]
async fn browser_within_batch_and_retry_duplicates_emit_zero_hook_and_dirty_writes() {
    use sqlx::Row;
    use std::sync::Mutex;

    struct SessionRecordingHook(Arc<Mutex<Vec<String>>>);
    impl SpanCommitHook for SessionRecordingHook {
        fn prepare(&self, batches: &[Vec<softprobe_runtime::models::Span>]) -> Option<CommitWrite> {
            let sessions: Vec<String> = batches
                .iter()
                .flatten()
                .map(|s| s.session_id.clone())
                .collect();
            let sink = Arc::clone(&self.0);
            Some(Box::pin(async move {
                sink.lock().expect("lock hook sessions").extend(sessions);
            }))
        }
    }

    type BrowserSpanSpec<'a> = (&'a str, [u8; 16], [u8; 8], u64, u64);
    let make_browser_packet = |spans_spec: &[BrowserSpanSpec<'_>]| {
        let spans: Vec<Span> = spans_spec
            .iter()
            .map(|(sid, tid, spid, start_ns, end_ns)| Span {
                trace_id: tid.to_vec(),
                span_id: spid.to_vec(),
                parent_span_id: vec![],
                name: "browser.fetch".to_string(),
                kind: span::SpanKind::Client as i32,
                start_time_unix_nano: *start_ns,
                end_time_unix_nano: *end_ns,
                attributes: vec![kv_str("sp.session.id", sid)],
                ..Default::default()
            })
            .collect();
        ExportTraceServiceRequest {
            resource_spans: vec![ResourceSpans {
                resource: Some(Resource {
                    attributes: vec![kv_str("service.name", "browser-web")],
                    ..Default::default()
                }),
                scope_spans: vec![ScopeSpans {
                    scope: Some(InstrumentationScope {
                        name: "@opentelemetry/browser-instrumentation/fetch".to_string(),
                        ..Default::default()
                    }),
                    spans,
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
        }
    };

    let temp = TempDir::new().expect("tempdir");
    let catalog_path = temp.path().join("browser_dedupe.sqlite");
    let meta_path = temp.path().join("browser_dedupe.meta.sqlite");
    let data_path = temp.path().join("data");
    let config = Arc::new(local_sqlite_config(&catalog_path, &data_path));

    let hook_sessions = Arc::new(Mutex::new(Vec::<String>::new()));
    let (router, state) = softprobe_runtime::api::create_router_with_roles_and_hooks(
        Arc::clone(&config),
        None,
        &ThelakeRoleSet::all(),
        vec![Arc::new(SessionRecordingHook(Arc::clone(&hook_sessions)))],
    )
    .await
    .expect("SQLite router with browser dedupe hook");

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(
        softprobe_runtime::grpc_otlp::run_trace_grpc_server_local_with_hook(
            listener,
            state,
            default_local_auth(),
            None,
        ),
    );
    let mut grpc_client = TraceServiceClient::connect(format!("http://{addr}"))
        .await
        .expect("connect local grpc");

    let now = Utc::now().timestamp_nanos_opt().unwrap() as u64;

    // --- HTTP path ---
    // 1) Initial HTTP request containing 1 original + 1 within-batch duplicate (different session_id).
    let http_tid = [0x71; 16];
    let http_spid = [0x81; 8];
    let http_initial = make_browser_packet(&[
        (
            "browser-orig-http",
            http_tid,
            http_spid,
            now,
            now + 1_000_000,
        ),
        (
            "browser-dup-batch-http",
            http_tid,
            http_spid,
            now,
            now + 1_000_000,
        ),
    ]);
    let mut buf = Vec::new();
    http_initial.encode(&mut buf).unwrap();
    let resp1 = router
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/traces")
                .header(header::CONTENT_TYPE, "application/x-protobuf")
                .body(Body::from(buf))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp1.status(), StatusCode::OK);
    assert_eq!(
        hook_sessions.lock().unwrap().as_slice(),
        &["browser-orig-http"]
    );

    // 2) Cross-request HTTP retry with identical (workspace, timestamp, trace_id, span_id)
    //    but DIFFERENT session_id -> 0 additional hook deliveries & 0 dirty rows for retry session!
    let http_retry = make_browser_packet(&[(
        "browser-retry-http",
        http_tid,
        http_spid,
        now,
        now + 1_000_000,
    )]);
    let mut buf_retry = Vec::new();
    http_retry.encode(&mut buf_retry).unwrap();
    let resp2 = router
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/traces")
                .header(header::CONTENT_TYPE, "application/x-protobuf")
                .body(Body::from(buf_retry))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp2.status(), StatusCode::OK);
    assert_eq!(
        hook_sessions.lock().unwrap().as_slice(),
        &["browser-orig-http"],
        "HTTP browser retry must deliver 0 additional SpanCommitHook notifications"
    );

    // --- gRPC path ---
    // 3) Initial gRPC request with 1 original + 1 within-batch duplicate.
    let grpc_tid = [0x72; 16];
    let grpc_spid = [0x82; 8];
    let grpc_initial = make_browser_packet(&[
        (
            "browser-orig-grpc",
            grpc_tid,
            grpc_spid,
            now + 2_000_000,
            now + 3_000_000,
        ),
        (
            "browser-dup-batch-grpc",
            grpc_tid,
            grpc_spid,
            now + 2_000_000,
            now + 3_000_000,
        ),
    ]);
    grpc_client
        .export(grpc_initial)
        .await
        .expect("grpc browser initial");
    assert_eq!(
        hook_sessions.lock().unwrap().as_slice(),
        &["browser-orig-http", "browser-orig-grpc"]
    );

    // 4) Cross-request gRPC retry with DIFFERENT session_id -> 0 additional hook deliveries & 0 dirty rows!
    let grpc_retry = make_browser_packet(&[(
        "browser-retry-grpc",
        grpc_tid,
        grpc_spid,
        now + 2_000_000,
        now + 3_000_000,
    )]);
    grpc_client
        .export(grpc_retry)
        .await
        .expect("grpc browser retry");
    assert_eq!(
        hook_sessions.lock().unwrap().as_slice(),
        &["browser-orig-http", "browser-orig-grpc"],
        "gRPC browser retry must deliver 0 additional SpanCommitHook notifications"
    );

    // Verify `session_summary_dirty` contains ONLY the 2 persisted original sessions, and 0 for all 4 rejected duplicates/retries!
    let mut meta_conn = open_sqlite_conn(&meta_path).await;
    for expected_present in ["browser-orig-http", "browser-orig-grpc"] {
        let cnt: i64 = sqlx::query(include_str!("fixtures/sqlite_dirty_count_for_session.sql"))
            .bind(expected_present)
            .fetch_one(&mut meta_conn)
            .await
            .unwrap()
            .get(0);
        assert_eq!(
            cnt, 1,
            "expected 1 dirty row for persisted {expected_present}"
        );
    }
    for expected_absent in [
        "browser-dup-batch-http",
        "browser-retry-http",
        "browser-dup-batch-grpc",
        "browser-retry-grpc",
    ] {
        let cnt: i64 = sqlx::query(include_str!("fixtures/sqlite_dirty_count_for_session.sql"))
            .bind(expected_absent)
            .fetch_one(&mut meta_conn)
            .await
            .unwrap()
            .get(0);
        assert_eq!(
            cnt, 0,
            "rejected duplicate/retry browser span MUST NOT publish session_summary_dirty for {expected_absent}"
        );
    }

    server.abort();
}

#[tokio::test]
async fn browser_hook_prepares_before_ducklake_commit_and_applies_after_commit() {
    use sqlx::Row;
    use std::sync::Mutex;

    #[derive(Debug, Clone)]
    struct LifecycleRecord {
        snapshot_at_prepare: i64,
        snapshot_at_apply: i64,
        session_ids: Vec<String>,
    }

    struct SnapshotProbingHook {
        catalog_path: std::path::PathBuf,
        records: Arc<Mutex<Vec<LifecycleRecord>>>,
    }

    impl SpanCommitHook for SnapshotProbingHook {
        fn prepare(&self, batches: &[Vec<softprobe_runtime::models::Span>]) -> Option<CommitWrite> {
            // Query the live physical `ducklake_snapshot` table on a separate SQLite connection
            // while inside synchronous `prepare()` — DuckLake MUST NOT have committed yet!
            let catalog_path = self.catalog_path.clone();
            let snapshot_at_prepare: i64 = std::thread::spawn(move || {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("probe rt");
                rt.block_on(async move {
                    let mut conn = open_sqlite_conn(&catalog_path).await;
                    sqlx::query(include_str!("fixtures/sqlite_ducklake_max_snapshot.sql"))
                        .fetch_one(&mut conn)
                        .await
                        .expect("read snapshot at prepare")
                        .get(0)
                })
            })
            .join()
            .expect("join snapshot prepare probe");

            let session_ids: Vec<String> = batches
                .iter()
                .flatten()
                .map(|s| s.session_id.clone())
                .collect();
            let catalog_for_apply = self.catalog_path.clone();
            let records = Arc::clone(&self.records);
            Some(Box::pin(async move {
                let mut conn = open_sqlite_conn(&catalog_for_apply).await;
                let snapshot_at_apply: i64 =
                    sqlx::query(include_str!("fixtures/sqlite_ducklake_max_snapshot.sql"))
                        .fetch_one(&mut conn)
                        .await
                        .expect("read snapshot at apply")
                        .get(0);
                records.lock().unwrap().push(LifecycleRecord {
                    snapshot_at_prepare,
                    snapshot_at_apply,
                    session_ids,
                });
            }))
        }
    }

    let temp = TempDir::new().expect("tempdir");
    let catalog_path = temp.path().join("browser_order.sqlite");
    let data_path = temp.path().join("data");
    let config = Arc::new(local_sqlite_config(&catalog_path, &data_path));

    // Seed initial non-browser span so `traces` table + baseline snapshot already exist.
    let records = Arc::new(Mutex::new(Vec::<LifecycleRecord>::new()));
    let (router, _state) = softprobe_runtime::api::create_router_with_roles_and_hooks(
        Arc::clone(&config),
        None,
        &ThelakeRoleSet::all(),
        vec![Arc::new(SnapshotProbingHook {
            catalog_path: catalog_path.clone(),
            records: Arc::clone(&records),
        })],
    )
    .await
    .expect("SQLite router");

    let now = Utc::now().timestamp_nanos_opt().unwrap() as u64;
    let seed_payload = encode_single_span_otlp(
        "seed-regular",
        [0x90; 16],
        [0x91; 8],
        now,
        now + 1_000,
        vec![],
    );
    let seed_resp = router
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/traces")
                .header(header::CONTENT_TYPE, "application/x-protobuf")
                .body(Body::from(seed_payload))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(seed_resp.status(), StatusCode::OK);
    records.lock().unwrap().clear();

    let mut cat_conn = open_sqlite_conn(&catalog_path).await;
    let snapshot_before: i64 =
        sqlx::query(include_str!("fixtures/sqlite_ducklake_max_snapshot.sql"))
            .fetch_one(&mut cat_conn)
            .await
            .expect("read baseline snapshot")
            .get(0);
    drop(cat_conn);

    // Send a browser span + within-batch duplicate -> `prepare()` must run BEFORE DuckLake commits
    // (snapshot_at_prepare == snapshot_before) with ONLY the 1 accepted span, and `apply()` must
    // run AFTER DuckLake commits (snapshot_at_apply > snapshot_before)!
    let browser_req = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(Resource {
                attributes: vec![kv_str("service.name", "web")],
                ..Default::default()
            }),
            scope_spans: vec![ScopeSpans {
                scope: Some(InstrumentationScope {
                    name: "@opentelemetry/browser-instrumentation/fetch".to_string(),
                    ..Default::default()
                }),
                spans: vec![
                    Span {
                        trace_id: [0x92; 16].to_vec(),
                        span_id: [0x93; 8].to_vec(),
                        name: "browser.order".to_string(),
                        kind: span::SpanKind::Client as i32,
                        start_time_unix_nano: now + 5_000,
                        end_time_unix_nano: now + 6_000,
                        attributes: vec![kv_str("sp.session.id", "browser-order-orig")],
                        ..Default::default()
                    },
                    Span {
                        trace_id: [0x92; 16].to_vec(),
                        span_id: [0x93; 8].to_vec(),
                        name: "browser.order".to_string(),
                        kind: span::SpanKind::Client as i32,
                        start_time_unix_nano: now + 5_000,
                        end_time_unix_nano: now + 6_000,
                        attributes: vec![kv_str("sp.session.id", "browser-order-dup")],
                        ..Default::default()
                    },
                ],
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    };
    let mut buf = Vec::new();
    browser_req.encode(&mut buf).unwrap();
    let resp = router
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/traces")
                .header(header::CONTENT_TYPE, "application/x-protobuf")
                .body(Body::from(buf))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let rec = records.lock().unwrap().clone();
    assert_eq!(rec.len(), 1);
    assert_eq!(rec[0].session_ids, vec!["browser-order-orig"]);
    assert_eq!(
        rec[0].snapshot_at_prepare, snapshot_before,
        "SpanCommitHook::prepare() MUST execute strictly BEFORE DuckLake COMMIT"
    );
    assert!(
        rec[0].snapshot_at_apply > snapshot_before,
        "CommitWrite apply MUST execute strictly AFTER DuckLake COMMIT (before={}, apply={})",
        snapshot_before,
        rec[0].snapshot_at_apply
    );
}

#[tokio::test]
async fn browser_delayed_commit_after_caller_timeout_delivers_hook_exactly_once_across_retry() {
    use sqlx::Row;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Mutex;

    struct DelayedFirstPrepareHook {
        armed: AtomicBool,
        prepared_tx: Mutex<Option<std::sync::mpsc::Sender<()>>>,
        release_rx: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
        delivered_tx: tokio::sync::mpsc::UnboundedSender<String>,
    }

    impl SpanCommitHook for DelayedFirstPrepareHook {
        fn prepare(&self, batches: &[Vec<softprobe_runtime::models::Span>]) -> Option<CommitWrite> {
            let sessions: Vec<String> = batches
                .iter()
                .flatten()
                .map(|s| s.session_id.clone())
                .collect();
            if self.armed.swap(false, Ordering::SeqCst) {
                if let Some(tx) = self.prepared_tx.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                if let Some(rx) = self.release_rx.lock().unwrap().take() {
                    let _ = rx.recv();
                }
            }
            let tx = self.delivered_tx.clone();
            Some(Box::pin(async move {
                for sid in sessions {
                    let _ = tx.send(sid);
                }
            }))
        }
    }

    let temp = TempDir::new().expect("tempdir");
    let catalog_path = temp.path().join("browser_timeout.sqlite");
    let meta_path = temp.path().join("browser_timeout.meta.sqlite");
    let data_path = temp.path().join("data");
    let mut cfg = local_sqlite_config(&catalog_path, &data_path);
    cfg.ingest.write_timeout_seconds = 1;
    let config = Arc::new(cfg);

    let (prepared_tx, prepared_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let (delivered_tx, mut delivered_rx) = tokio::sync::mpsc::unbounded_channel();

    let (router, _state) = softprobe_runtime::api::create_router_with_roles_and_hooks(
        Arc::clone(&config),
        None,
        &ThelakeRoleSet::all(),
        vec![Arc::new(DelayedFirstPrepareHook {
            armed: AtomicBool::new(true),
            prepared_tx: Mutex::new(Some(prepared_tx)),
            release_rx: Mutex::new(Some(release_rx)),
            delivered_tx,
        })],
    )
    .await
    .expect("SQLite router with 1s write timeout");

    let now = Utc::now().timestamp_nanos_opt().unwrap() as u64;
    let tid = [0x95; 16];
    let spid = [0x96; 8];
    let make_req = |sid: &str| {
        let req = ExportTraceServiceRequest {
            resource_spans: vec![ResourceSpans {
                resource: Some(Resource {
                    attributes: vec![kv_str("service.name", "web-timeout")],
                    ..Default::default()
                }),
                scope_spans: vec![ScopeSpans {
                    scope: Some(InstrumentationScope {
                        name: "@opentelemetry/browser-instrumentation/fetch".to_string(),
                        ..Default::default()
                    }),
                    spans: vec![Span {
                        trace_id: tid.to_vec(),
                        span_id: spid.to_vec(),
                        name: "browser.timeout".to_string(),
                        kind: span::SpanKind::Client as i32,
                        start_time_unix_nano: now,
                        end_time_unix_nano: now + 2_000,
                        attributes: vec![kv_str("sp.session.id", sid)],
                        ..Default::default()
                    }],
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
        };
        let mut buf = Vec::new();
        req.encode(&mut buf).unwrap();
        buf
    };

    // 1) Launch initial browser ingest; it enters DuckLake transaction + prepare() and pauses.
    let router_for_req = router.clone();
    let initial_buf = make_req("timeout-browser-orig");
    let req_task = tokio::spawn(async move {
        router_for_req
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/traces")
                    .header(header::CONTENT_TYPE, "application/x-protobuf")
                    .body(Body::from(initial_buf))
                    .unwrap(),
            )
            .await
            .unwrap()
    });

    // Wait until writer is inside pre-commit prepare(), then let the 1s caller timeout expire.
    tokio::task::spawn_blocking(move || {
        prepared_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("writer must enter pre-commit prepare()");
    })
    .await
    .unwrap();

    let timed_out_resp = req_task.await.expect("join timed out request");
    assert_eq!(
        timed_out_resp.status(),
        StatusCode::SERVICE_UNAVAILABLE,
        "caller ingest request must time out at 1s"
    );
    assert!(
        delivered_rx.try_recv().is_err(),
        "hook must NOT deliver before DuckLake transaction actually commits"
    );

    // 2) Release the paused writer -> DuckLake commits AND the owned commit task delivers the
    //    prepared hook continuation for "timeout-browser-orig" despite caller timeout!
    release_tx.send(()).expect("release paused commit");
    let delivered = tokio::time::timeout(std::time::Duration::from_secs(5), delivered_rx.recv())
        .await
        .expect("timed out waiting for late-commit hook delivery")
        .expect("channel closed");
    assert_eq!(delivered, "timeout-browser-orig");

    // 3) Client retries the exact same browser span with a different session_id ->
    //    DuckLake deduplicates it (still 1 persisted row) and delivers 0 additional hooks!
    let retry_resp = router
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/traces")
                .header(header::CONTENT_TYPE, "application/x-protobuf")
                .body(Body::from(make_req("timeout-browser-retry")))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(retry_resp.status(), StatusCode::OK);
    assert!(
        delivered_rx.try_recv().is_err(),
        "retry of late-committed browser span MUST NOT produce a second hook delivery"
    );

    // Verify exactly 1 physical span stored and session_summary_dirty has ONLY the committed original!
    let (detail_status, detail) =
        get_json(&router, &format!("/v1/traces/{}", hex::encode(tid)), None).await;
    assert_eq!(detail_status, StatusCode::OK, "{detail}");
    assert_eq!(detail["spans"].as_array().unwrap().len(), 1, "{detail}");

    let mut meta_conn = open_sqlite_conn(&meta_path).await;
    let orig_dirty: i64 = sqlx::query(include_str!("fixtures/sqlite_dirty_count_for_session.sql"))
        .bind("timeout-browser-orig")
        .fetch_one(&mut meta_conn)
        .await
        .unwrap()
        .get(0);
    let retry_dirty: i64 = sqlx::query(include_str!("fixtures/sqlite_dirty_count_for_session.sql"))
        .bind("timeout-browser-retry")
        .fetch_one(&mut meta_conn)
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        orig_dirty, 1,
        "late-committed browser span must still record session_summary_dirty"
    );
    assert_eq!(
        retry_dirty, 0,
        "deduplicated retry must not record session_summary_dirty"
    );
}

#[tokio::test]
async fn browser_slow_post_commit_hook_does_not_timeout_or_drop_ordinary_spans_in_mixed_batch() {
    use sqlx::Row;
    use std::sync::Mutex;

    struct SlowBrowserAsyncHook {
        delivered: Arc<Mutex<Vec<String>>>,
    }

    impl SpanCommitHook for SlowBrowserAsyncHook {
        fn prepare(&self, batches: &[Vec<softprobe_runtime::models::Span>]) -> Option<CommitWrite> {
            let sessions: Vec<String> = batches
                .iter()
                .flatten()
                .map(|s| s.session_id.clone())
                .collect();
            let is_slow_browser = sessions.iter().any(|s| s == "mixed-browser-sess");
            let sink = Arc::clone(&self.delivered);
            Some(Box::pin(async move {
                if is_slow_browser {
                    // Exceed write_timeout_seconds (1s) AFTER DuckLake commit succeeds!
                    tokio::time::sleep(std::time::Duration::from_millis(1_500)).await;
                }
                sink.lock().unwrap().extend(sessions);
            }))
        }
    }

    let temp = TempDir::new().expect("tempdir");
    let catalog_path = temp.path().join("browser_mixed_slow_hook.sqlite");
    let meta_path = temp.path().join("browser_mixed_slow_hook.meta.sqlite");
    let data_path = temp.path().join("data");
    let mut cfg = local_sqlite_config(&catalog_path, &data_path);
    cfg.ingest.write_timeout_seconds = 1;
    let config = Arc::new(cfg);

    let delivered = Arc::new(Mutex::new(Vec::<String>::new()));
    let (router, _state) = softprobe_runtime::api::create_router_with_roles_and_hooks(
        Arc::clone(&config),
        None,
        &ThelakeRoleSet::all(),
        vec![Arc::new(SlowBrowserAsyncHook {
            delivered: Arc::clone(&delivered),
        })],
    )
    .await
    .expect("SQLite router with 1s write timeout");

    let now = Utc::now().timestamp_nanos_opt().unwrap() as u64;
    let browser_tid = [0x98; 16];
    let ordinary_tid = [0x99; 16];
    let mixed_req = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(Resource {
                attributes: vec![kv_str("service.name", "mixed-svc")],
                ..Default::default()
            }),
            scope_spans: vec![
                ScopeSpans {
                    scope: Some(InstrumentationScope {
                        name: "@opentelemetry/browser-instrumentation/fetch".to_string(),
                        ..Default::default()
                    }),
                    spans: vec![Span {
                        trace_id: browser_tid.to_vec(),
                        span_id: [0xA8; 8].to_vec(),
                        name: "browser.mixed".to_string(),
                        kind: span::SpanKind::Client as i32,
                        start_time_unix_nano: now,
                        end_time_unix_nano: now + 1_000,
                        attributes: vec![kv_str("sp.session.id", "mixed-browser-sess")],
                        ..Default::default()
                    }],
                    schema_url: String::new(),
                },
                ScopeSpans {
                    scope: Some(InstrumentationScope {
                        name: "app.backend".to_string(),
                        ..Default::default()
                    }),
                    spans: vec![Span {
                        trace_id: ordinary_tid.to_vec(),
                        span_id: [0xA9; 8].to_vec(),
                        name: "backend.mixed".to_string(),
                        kind: span::SpanKind::Server as i32,
                        start_time_unix_nano: now + 2_000,
                        end_time_unix_nano: now + 3_000,
                        attributes: vec![kv_str("sp.session.id", "mixed-ordinary-sess")],
                        ..Default::default()
                    }],
                    schema_url: String::new(),
                },
            ],
            schema_url: String::new(),
        }],
    };
    let mut buf = Vec::new();
    mixed_req.encode(&mut buf).unwrap();

    // Mixed batch MUST succeed with 200 OK (no false DuckLake write timeout) even though the
    // browser post-commit hook takes 1.5s (> 1s write_timeout_seconds).
    let resp = router
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/traces")
                .header(header::CONTENT_TYPE, "application/x-protobuf")
                .body(Body::from(buf))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        resp.status(),
        StatusCode::OK,
        "slow async browser post-commit hook must NOT trigger a DuckLake write timeout or drop ordinary spans"
    );

    // Verify BOTH browser span B and ordinary span N persisted exactly once!
    for (label, tid) in [("browser", browser_tid), ("ordinary", ordinary_tid)] {
        let (st, detail) =
            get_json(&router, &format!("/v1/traces/{}", hex::encode(tid)), None).await;
        assert_eq!(st, StatusCode::OK, "{label} trace detail: {detail}");
        assert_eq!(
            detail["spans"].as_array().unwrap().len(),
            1,
            "{label} span must persist exactly once: {detail}"
        );
    }

    // Verify BOTH hooks delivered exactly once and BOTH sessions recorded dirty hints!
    let mut got_sessions = delivered.lock().unwrap().clone();
    got_sessions.sort();
    assert_eq!(
        got_sessions,
        vec!["mixed-browser-sess", "mixed-ordinary-sess"],
        "both browser and ordinary post-commit hooks must deliver exactly once"
    );

    let mut meta_conn = open_sqlite_conn(&meta_path).await;
    for sid in ["mixed-browser-sess", "mixed-ordinary-sess"] {
        let cnt: i64 = sqlx::query(include_str!("fixtures/sqlite_dirty_count_for_session.sql"))
            .bind(sid)
            .fetch_one(&mut meta_conn)
            .await
            .unwrap()
            .get(0);
        assert_eq!(cnt, 1, "expected 1 dirty row for {sid}");
    }
}
