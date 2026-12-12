//! OTLP/gRPC trace ingest (`TraceService/Export`) — mirrors HTTP `/v1/traces` behavior.
//!
//! Requires gRPC metadata `authorization: Bearer <api_key>` (same as HTTP).
//! Listens on `OTEL_GRPC_PORT` (default **4317**) unless the process sets `SOFTPROBE_GRPC_DISABLE=1`.

use crate::api::auth::parse_bearer;
use crate::api::ingest::process_traces_with_baggage;
use crate::api::AppState;
use opentelemetry_proto::tonic::collector::trace::v1::trace_service_server::{
    TraceService, TraceServiceServer,
};
use opentelemetry_proto::tonic::collector::trace::v1::{
    ExportTraceServiceRequest, ExportTraceServiceResponse,
};
use prost::Message;
use tonic::codec::CompressionEncoding;
use tonic::transport::Server;
use tonic::{Request, Response, Status};

/// gRPC [`TraceService`] implementation; exposed for `integration-e2e` tests that assert OTLP/gRPC parity with HTTP ingest.
pub struct GrpcTraceService {
    pub state: AppState,
}

#[tonic::async_trait]
impl TraceService for GrpcTraceService {
    async fn export(
        &self,
        request: Request<ExportTraceServiceRequest>,
    ) -> Result<Response<ExportTraceServiceResponse>, Status> {
        export_traces_with_default_workspace(&self.state, None, request).await
    }
}

struct GrpcLocalTraceService {
    state: AppState,
    default_workspace: crate::authn::WorkspaceAuth,
}

#[tonic::async_trait]
impl TraceService for GrpcLocalTraceService {
    async fn export(
        &self,
        request: Request<ExportTraceServiceRequest>,
    ) -> Result<Response<ExportTraceServiceResponse>, Status> {
        export_traces_with_default_workspace(&self.state, Some(&self.default_workspace), request)
            .await
    }
}

#[allow(clippy::result_large_err)]
async fn export_traces_with_default_workspace(
    state: &AppState,
    default_workspace: Option<&crate::authn::WorkspaceAuth>,
    request: Request<ExportTraceServiceRequest>,
) -> Result<Response<ExportTraceServiceResponse>, Status> {
    let metadata = request.metadata().clone();
    let inner = request.into_inner();
    let body_size = inner.encoded_len();
    let baggage_headers: Vec<String> = metadata
        .get_all("baggage")
        .iter()
        .filter_map(|v| v.to_str().ok().map(str::to_owned))
        .collect();

    let auth = match default_workspace {
        Some(ws) => ws.clone(),
        None => extract_grpc_workspace_auth(state, &metadata).await?,
    };
    process_traces_with_baggage(
        state.clone(),
        inner,
        body_size,
        Some(auth),
        &baggage_headers,
    )
    .await
    .map_err(|e| {
        if let Some(val_err) = e.downcast_ref::<crate::models::span::SpanValidationError>() {
            return Status::invalid_argument(val_err.to_string());
        }
        let msg = e.to_string();
        if msg.contains("payload exceeds") || msg.contains("max_spans_per_request") {
            return Status::resource_exhausted(msg);
        }
        Status::unavailable(msg)
    })?;
    Ok(Response::new(ExportTraceServiceResponse::default()))
}

#[allow(clippy::result_large_err)]
pub async fn extract_grpc_workspace_auth(
    state: &AppState,
    metadata: &tonic::metadata::MetadataMap,
) -> Result<crate::authn::WorkspaceAuth, Status> {
    if let Some(raw_assertion) = metadata
        .get(crate::softprobe_assertion::ASSERTION_HEADER)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return verify_grpc_assertion_auth(raw_assertion).map_err(|e| *e);
    }

    let auth_val = metadata.get("authorization").and_then(|v| v.to_str().ok());
    let token = auth_val
        .and_then(parse_bearer)
        .ok_or_else(|| Status::unauthenticated("missing or invalid authorization metadata"))?;

    if token.chars().filter(|c| *c == '.').count() == 2 {
        if let Some(secret) = crate::softprobe_assertion::assertion_hmac_secret() {
            let now = chrono::Utc::now().timestamp();
            if let Ok(claims) =
                crate::softprobe_assertion::verify_softprobe_assertion(&token, &secret, now)
            {
                crate::api::auth::authorize_agent_assertion_request(
                    &claims,
                    &http::Method::POST,
                    "/v1/traces",
                )
                .map_err(|_| {
                    Status::permission_denied("agent assertion lacks ingest capability")
                })?;
                return crate::softprobe_assertion::workspace_auth_from_assertion(&claims)
                    .map_err(|_| Status::permission_denied("invalid workspace_id in assertion"));
            }
        }
    }

    if token.starts_with("spk_") {
        if !crate::softprobe_assertion::is_ingestion_key_resolve_configured() {
            return Err(Status::unauthenticated("invalid ingestion key"));
        }
        let claims = crate::softprobe_assertion::resolve_ingestion_key(&token)
            .await
            .map_err(|err| match err {
                crate::softprobe_assertion::IngestionKeyResolveError::Unauthorized
                | crate::softprobe_assertion::IngestionKeyResolveError::Unconfigured => {
                    Status::unauthenticated("invalid ingestion key")
                }
                crate::softprobe_assertion::IngestionKeyResolveError::Upstream(msg) => {
                    Status::unavailable(msg)
                }
            })?;
        crate::api::auth::authorize_agent_assertion_request(
            &claims,
            &http::Method::POST,
            "/v1/traces",
        )
        .map_err(|_| Status::permission_denied("agent assertion lacks ingest capability"))?;
        return crate::softprobe_assertion::workspace_auth_from_assertion(&claims)
            .map_err(|_| Status::permission_denied("invalid workspace_id in assertion"));
    }

    let control_plane = state
        .workspaces
        .control_plane()
        .ok_or_else(|| Status::internal("gRPC ingest requires control-plane runtime"))?;
    control_plane
        .resolver
        .resolve(&token)
        .await
        .map_err(|_| Status::permission_denied("workspace auth resolution failed"))
}

fn verify_grpc_assertion_auth(raw: &str) -> Result<crate::authn::WorkspaceAuth, Box<Status>> {
    let secret = crate::softprobe_assertion::assertion_hmac_secret()
        .ok_or_else(|| Box::new(Status::unauthenticated("missing assertion HMAC secret")))?;
    let now = chrono::Utc::now().timestamp();
    let claims = crate::softprobe_assertion::verify_softprobe_assertion(raw, &secret, now)
        .map_err(|_| Box::new(Status::unauthenticated("invalid softprobe assertion")))?;
    crate::api::auth::authorize_agent_assertion_request(&claims, &http::Method::POST, "/v1/traces")
        .map_err(|_| {
            Box::new(Status::permission_denied(
                "agent assertion lacks ingest capability",
            ))
        })?;
    crate::softprobe_assertion::workspace_auth_from_assertion(&claims).map_err(|_| {
        Box::new(Status::permission_denied(
            "invalid workspace_id in assertion",
        ))
    })
}

fn grpc_trace_service<T: TraceService>(service: T) -> TraceServiceServer<T> {
    TraceServiceServer::new(service).accept_compressed(CompressionEncoding::Gzip)
}

pub async fn run_trace_grpc_server(
    addr: std::net::SocketAddr,
    state: AppState,
) -> anyhow::Result<()> {
    if state.workspaces.control_plane().is_none() {
        anyhow::bail!("gRPC ingest requires control-plane runtime");
    }
    let svc = GrpcTraceService { state };
    Server::builder()
        .add_service(grpc_trace_service(svc))
        .serve(addr)
        .await?;
    Ok(())
}

/// Serve OTLP/gRPC traces on a pre-bound listener in local zero-auth mode,
/// assigning unauthenticated exports to `default_workspace`.
pub async fn run_trace_grpc_server_local(
    listener: tokio::net::TcpListener,
    state: AppState,
    default_workspace: crate::authn::WorkspaceAuth,
) -> anyhow::Result<()> {
    let incoming = tonic::transport::server::TcpIncoming::from(listener).with_nodelay(Some(true));
    let svc = GrpcLocalTraceService {
        state,
        default_workspace,
    };
    Server::builder()
        .add_service(grpc_trace_service(svc))
        .serve_with_incoming(incoming)
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn grpc_export_empty_trace_without_auth_is_unauthenticated() {
        let (_r, state, _t) = crate::test_support::local_router_and_state()
            .await
            .expect("state");
        assert!(state.workspaces.control_plane().is_none());
        let svc = GrpcTraceService { state };
        let req = Request::new(ExportTraceServiceRequest::default());
        let got = TraceService::export(&svc, req).await;
        let err = got.expect_err("gRPC export should fail without auth");
        assert_eq!(err.code(), tonic::Code::Unauthenticated);
        assert!(
            err.message()
                .contains("missing or invalid authorization metadata"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn grpc_export_with_auth_without_control_plane_is_internal_error() {
        let (_r, state, _t) = crate::test_support::local_router_and_state()
            .await
            .expect("state");
        assert!(state.workspaces.control_plane().is_none());
        let svc = GrpcTraceService { state };
        let mut req = Request::new(ExportTraceServiceRequest::default());
        req.metadata_mut()
            .insert("authorization", "Bearer test-key".parse().unwrap());
        let got = TraceService::export(&svc, req).await;
        let err = got.expect_err("gRPC export needs control-plane auth wiring");
        assert_eq!(err.code(), tonic::Code::Internal);
        assert!(err.message().contains("control-plane"), "{err}");
    }

    #[tokio::test]
    async fn grpc_export_accepts_softprobe_assertion_and_rejects_missing_ingest_cap() {
        use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
        use hmac::{Hmac, Mac};
        use sha2::Sha256;

        let _env_lock = crate::softprobe_assertion::AUTH_ENV_TEST_LOCK.lock().await;
        let prev_secret = std::env::var("ASSERTION_HMAC_SECRET").ok();
        let secret = "grpc-test-assertion-secret-012345";
        std::env::set_var("ASSERTION_HMAC_SECRET", secret);

        let sign = |caps: &[&str]| {
            let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"HS256","typ":"JWT"}"#);
            let payload = URL_SAFE_NO_PAD.encode(
                serde_json::json!({
                    "iss": "softprobe-edge",
                    "aud": "sp-backend",
                    "sub": "grpc-agent",
                    "workspace_id": "550e8400-e29b-41d4-a716-446655440000",
                    "agent_id": "agent-grpc-1",
                    "capabilities": caps,
                    "exp": chrono::Utc::now().timestamp() + 300,
                })
                .to_string()
                .as_bytes(),
            );
            let signing_input = format!("{header}.{payload}");
            let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).unwrap();
            mac.update(signing_input.as_bytes());
            let sig = URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes());
            format!("{signing_input}.{sig}")
        };

        let (_r, state, _t) = crate::test_support::local_router_and_state()
            .await
            .expect("state");
        let svc = GrpcTraceService { state };

        let mut md_header = tonic::metadata::MetadataMap::new();
        md_header.insert(
            crate::softprobe_assertion::ASSERTION_HEADER,
            sign(&["ingest"]).parse().unwrap(),
        );
        let auth_hdr = extract_grpc_workspace_auth(&svc.state, &md_header)
            .await
            .expect("x-softprobe-assertion should authenticate gRPC export");
        assert_eq!(
            auth_hdr.workspace_id,
            "550e8400-e29b-41d4-a716-446655440000"
        );

        let mut md_bearer = tonic::metadata::MetadataMap::new();
        md_bearer.insert(
            "authorization",
            format!("Bearer {}", sign(&["ingest"])).parse().unwrap(),
        );
        let auth_bearer = extract_grpc_workspace_auth(&svc.state, &md_bearer)
            .await
            .expect("Bearer assertion JWT should authenticate gRPC export");
        assert_eq!(
            auth_bearer.workspace_id,
            "550e8400-e29b-41d4-a716-446655440000"
        );

        let mut md_read_only = tonic::metadata::MetadataMap::new();
        md_read_only.insert(
            crate::softprobe_assertion::ASSERTION_HEADER,
            sign(&["read"]).parse().unwrap(),
        );
        let err = extract_grpc_workspace_auth(&svc.state, &md_read_only)
            .await
            .expect_err("assertion without ingest capability must fail");
        assert_eq!(err.code(), tonic::Code::PermissionDenied);

        match prev_secret {
            Some(v) => std::env::set_var("ASSERTION_HMAC_SECRET", v),
            None => std::env::remove_var("ASSERTION_HMAC_SECRET"),
        }
    }

    #[tokio::test]
    async fn grpc_export_forwards_baggage_metadata_and_rejects_invalid_recording() {
        use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
        use hmac::{Hmac, Mac};
        use opentelemetry_proto::tonic::common::v1::{any_value, AnyValue, KeyValue};
        use opentelemetry_proto::tonic::resource::v1::Resource;
        use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span as OtlpSpan};
        use sha2::Sha256;

        let _env_lock = crate::softprobe_assertion::AUTH_ENV_TEST_LOCK.lock().await;
        let prev_secret = std::env::var("ASSERTION_HMAC_SECRET").ok();
        let secret = "grpc-test-baggage-secret-0123456";
        std::env::set_var("ASSERTION_HMAC_SECRET", secret);

        let ws_id = "550e8400-e29b-41d4-a716-446655440000";
        let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"HS256","typ":"JWT"}"#);
        let payload = URL_SAFE_NO_PAD.encode(
            serde_json::json!({
                "iss": "softprobe-edge",
                "aud": "sp-backend",
                "sub": "grpc-agent",
                "workspace_id": ws_id,
                "agent_id": "agent-grpc-baggage",
                "capabilities": ["ingest"],
                "exp": chrono::Utc::now().timestamp() + 300,
            })
            .to_string()
            .as_bytes(),
        );
        let signing_input = format!("{header}.{payload}");
        let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).unwrap();
        mac.update(signing_input.as_bytes());
        let assertion = format!(
            "{signing_input}.{}",
            URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes())
        );

        let (_r, state, _t) = crate::test_support::local_router_and_state()
            .await
            .expect("state");
        let ducklake = state.workspaces.config().ducklake.clone();
        state
            .workspaces
            .provision_scope(crate::workspace::ScopeProvisioningRequest {
                scope_id: ws_id.to_string(),
                metadata_schema: ducklake.metadata_schema,
                data_path: ducklake.data_path,
            })
            .await
            .expect("provision scope");
        let svc = GrpcTraceService {
            state: state.clone(),
        };

        let trace_id = vec![0x91u8; 16];
        let now_ns = chrono::Utc::now().timestamp_nanos_opt().unwrap() as u64;
        let mut req = Request::new(ExportTraceServiceRequest {
            resource_spans: vec![ResourceSpans {
                resource: Some(Resource {
                    attributes: vec![KeyValue {
                        key: "service.name".into(),
                        value: Some(AnyValue {
                            value: Some(any_value::Value::StringValue("grpc-svc".into())),
                        }),
                    }],
                    ..Default::default()
                }),
                scope_spans: vec![ScopeSpans {
                    spans: vec![OtlpSpan {
                        trace_id: trace_id.clone(),
                        span_id: vec![0x12u8; 8],
                        name: "GET /grpc-baggage".into(),
                        start_time_unix_nano: now_ns,
                        end_time_unix_nano: now_ns + 1_000_000,
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        });
        req.metadata_mut().insert(
            crate::softprobe_assertion::ASSERTION_HEADER,
            assertion.parse().unwrap(),
        );
        req.metadata_mut().insert(
            "baggage",
            "other=1,sp.session.id=sess-grpc-hdr".parse().unwrap(),
        );

        TraceService::export(&svc, req)
            .await
            .expect("gRPC export with baggage");

        let ws = state.workspace_for_id(ws_id).await.expect("workspace");
        ws.ingest().force_flush_spans().await.expect("flush");
        let trace_hex = hex::encode(&trace_id);
        let auth_ext = crate::authn::WorkspaceAuth {
            workspace_id: ws_id.to_string(),
            bucket_name: String::new(),
            dataset_id: String::new(),
            agent_id: None,
            agent_name: None,
        };
        let detail = crate::api::traces::get_trace(
            axum::extract::State(state.clone()),
            Some(axum::extract::Extension(auth_ext)),
            axum::extract::Path(trace_hex),
            axum::extract::Query(crate::api::traces::DetailQuery {
                from: None,
                to: None,
                limit: Some(10),
                cursor: None,
                session_id: None,
            }),
        )
        .await
        .expect("query trace")
        .0;
        assert_eq!(detail.spans.len(), 1);
        assert_eq!(
            detail.spans[0].summary.session_id.as_deref(),
            Some("sess-grpc-hdr")
        );
        assert_eq!(
            detail.spans[0]
                .attributes
                .get("sp.session.id")
                .map(String::as_str),
            Some("sess-grpc-hdr")
        );

        let mut bad_rec_req = Request::new(ExportTraceServiceRequest {
            resource_spans: vec![ResourceSpans {
                resource: None,
                scope_spans: vec![ScopeSpans {
                    spans: vec![OtlpSpan {
                        trace_id: vec![0x92u8; 16],
                        span_id: vec![0x13u8; 8],
                        name: "softprobe.recording".into(),
                        start_time_unix_nano: now_ns,
                        end_time_unix_nano: now_ns + 1_000,
                        attributes: vec![KeyValue {
                            key: "sp.observation.type".into(),
                            value: Some(AnyValue {
                                value: Some(any_value::Value::StringValue("recording".into())),
                            }),
                        }],
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        });
        bad_rec_req.metadata_mut().insert(
            crate::softprobe_assertion::ASSERTION_HEADER,
            assertion.parse().unwrap(),
        );
        bad_rec_req
            .metadata_mut()
            .insert("baggage", "sp.session.id=sess-ignored".parse().unwrap());
        let err = TraceService::export(&svc, bad_rec_req)
            .await
            .expect_err("recording without span session.id must fail");
        assert_eq!(err.code(), tonic::Code::InvalidArgument);

        match prev_secret {
            Some(v) => std::env::set_var("ASSERTION_HMAC_SECRET", v),
            None => std::env::remove_var("ASSERTION_HMAC_SECRET"),
        }
    }

    #[tokio::test]
    async fn local_grpc_server_accepts_gzip_trace_into_default_workspace() {
        use opentelemetry_proto::tonic::collector::trace::v1::trace_service_client::TraceServiceClient;
        use opentelemetry_proto::tonic::common::v1::{any_value, AnyValue, KeyValue};
        use opentelemetry_proto::tonic::resource::v1::Resource;
        use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span as OtlpSpan};

        let (_r, state, _t) = crate::test_support::local_router_and_state()
            .await
            .expect("state");
        let ws_id = "550e8400-e29b-41d4-a716-446655440000";
        let ducklake = state.workspaces.config().ducklake.clone();
        state
            .workspaces
            .provision_scope(crate::workspace::ScopeProvisioningRequest {
                scope_id: ws_id.to_string(),
                metadata_schema: ducklake.effective_metadata_schema().to_string(),
                data_path: ducklake.data_path,
            })
            .await
            .expect("provision scope");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        let default_ws = crate::authn::WorkspaceAuth {
            workspace_id: ws_id.to_string(),
            bucket_name: String::new(),
            dataset_id: String::new(),
            agent_id: None,
            agent_name: None,
        };

        let srv_state = state.clone();
        let server_task = tokio::spawn(async move {
            let _ = run_trace_grpc_server_local(listener, srv_state, default_ws).await;
        });

        let endpoint = format!("http://{addr}");
        let client = TraceServiceClient::connect(endpoint)
            .await
            .expect("connect gRPC client");

        let trace_id = vec![0x71u8; 16];
        let now_ns = chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0).max(0) as u64;
        let req = ExportTraceServiceRequest {
            resource_spans: vec![ResourceSpans {
                resource: Some(Resource {
                    attributes: vec![KeyValue {
                        key: "service.name".into(),
                        value: Some(AnyValue {
                            value: Some(any_value::Value::StringValue("grpc-local-svc".into())),
                        }),
                    }],
                    ..Default::default()
                }),
                scope_spans: vec![ScopeSpans {
                    spans: vec![OtlpSpan {
                        trace_id: trace_id.clone(),
                        span_id: vec![0x22u8; 8],
                        name: "local.grpc.op".into(),
                        start_time_unix_nano: now_ns,
                        end_time_unix_nano: now_ns + 1_000_000,
                        attributes: vec![KeyValue {
                            key: "session.id".into(),
                            value: Some(AnyValue {
                                value: Some(any_value::Value::StringValue(
                                    "sess-local-grpc".into(),
                                )),
                            }),
                        }],
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };

        // Local zero-auth gRPC ingest must accept both unauthenticated requests and requests
        // carrying an arbitrary SDK authorization header (matching local HTTP ingest parity).
        let mut plain_req = req.clone();
        plain_req.resource_spans[0].scope_spans[0].spans[0].span_id = vec![0x23u8; 8];
        client
            .clone()
            .export(plain_req)
            .await
            .expect("uncompressed local gRPC export");
        let mut req_with_header = tonic::Request::new(req);
        req_with_header.metadata_mut().insert(
            "authorization",
            "Bearer local-dev-token".parse().expect("ascii header"),
        );
        client
            .send_compressed(CompressionEncoding::Gzip)
            .export(req_with_header)
            .await
            .expect("local zero-auth gRPC export");

        let ws = state.workspace_for_id(ws_id).await.expect("workspace");
        ws.ingest().force_flush_spans().await.expect("flush");
        let trace_hex = hex::encode(&trace_id);
        let detail = crate::api::traces::get_trace(
            axum::extract::State(state.clone()),
            Some(axum::extract::Extension(crate::authn::WorkspaceAuth {
                workspace_id: ws_id.to_string(),
                bucket_name: String::new(),
                dataset_id: String::new(),
                agent_id: None,
                agent_name: None,
            })),
            axum::extract::Path(trace_hex),
            axum::extract::Query(crate::api::traces::DetailQuery {
                from: None,
                to: None,
                limit: Some(10),
                cursor: None,
                session_id: None,
            }),
        )
        .await
        .expect("query local gRPC trace")
        .0;
        assert_eq!(detail.spans.len(), 2);
        for span in &detail.spans {
            assert_eq!(span.summary.session_id.as_deref(), Some("sess-local-grpc"));
        }

        server_task.abort();
    }
}
