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
use std::path::{Path, PathBuf};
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

fn local_sqlite_config(catalog_path: &PathBuf, data_path: &PathBuf) -> Config {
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
