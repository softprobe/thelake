use crate::api::AppState;
use crate::authn::WorkspaceAuth;
use crate::models::{Log as LogData, Span as SpanData};
use anyhow::Result;
use axum::extract::{Extension, State};
use axum::http::{header::CONTENT_TYPE, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use serde::{Deserialize, Serialize};
use std::time::Instant;
use tracing::{error, info};

#[derive(Debug, Serialize, Deserialize)]
pub struct IngestResponse {
    pub success: bool,
    pub ingested_count: usize,
    pub message: String,
}

/// Durable write failed after DuckLake's own conflict retries — ask exporters to retry.
pub(crate) fn ingest_write_failed(message: String) -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(IngestResponse {
            success: false,
            ingested_count: 0,
            message,
        }),
    )
        .into_response()
}

/// Count a failed OTLP decode toward `thelake_ingest_errors_total` (customer tenants only).
pub(crate) fn record_ingest_decode_failure(
    tenant: Option<&WorkspaceAuth>,
    signal: &str,
    start: Instant,
) {
    let Some(t) = tenant else {
        return;
    };
    if crate::self_monitoring::instrument_customer_workspace(&t.workspace_id) {
        crate::self_monitoring::record_ingest(
            &t.workspace_id,
            signal,
            false,
            None,
            start.elapsed(),
        );
    }
}

fn extract_http_baggage(headers: &HeaderMap) -> Vec<String> {
    headers
        .get_all("baggage")
        .iter()
        .filter_map(|v| v.to_str().ok().map(str::to_owned))
        .collect()
}

/// Unified OTLP /v1/traces handler that switches on Content-Type
pub async fn ingest_traces(
    State(state): State<AppState>,
    tenant: Option<Extension<WorkspaceAuth>>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    let start = Instant::now();
    let body_size = body.len();
    let tenant_info = tenant.map(|t| t.0);
    let baggage_headers = extract_http_baggage(&headers);
    let content_type = headers
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_ascii_lowercase();

    if content_type.contains("protobuf") || content_type.contains("application/x-protobuf") {
        let decode_res = tokio::task::spawn_blocking(move || {
            <ExportTraceServiceRequest as prost::Message>::decode(body.as_ref())
        })
        .await;
        match decode_res {
            Ok(Ok(request)) => {
                match process_traces_with_capture(
                    state,
                    request,
                    body_size,
                    tenant_info.clone(),
                    &baggage_headers,
                    crate::payload_policy::IngestProvenance::Observation,
                )
                .await
                {
                    Ok(count) => Json(IngestResponse {
                        success: true,
                        ingested_count: count,
                        message: format!("Successfully ingested {} spans", count),
                    })
                    .into_response(),
                    Err(e) => {
                        if let Some(val_err) =
                            e.downcast_ref::<crate::models::span::SpanValidationError>()
                        {
                            return (StatusCode::BAD_REQUEST, val_err.to_string()).into_response();
                        }
                        error!("Failed to process OTLP traces: {}", e);
                        ingest_write_failed(format!("Ingestion failed: {}", e))
                    }
                }
            }
            Err(e) => {
                record_ingest_decode_failure(tenant_info.as_ref(), "traces", start);
                error!("Failed to decode protobuf: {}", e);
                (StatusCode::BAD_REQUEST, "Protobuf decode failed").into_response()
            }
            Ok(Err(e)) => {
                record_ingest_decode_failure(tenant_info.as_ref(), "traces", start);
                error!("Failed to decode protobuf: {}", e);
                (StatusCode::BAD_REQUEST, "Protobuf decode failed").into_response()
            }
        }
    } else {
        let decode_res = tokio::task::spawn_blocking(move || decode_otlp_traces_json(&body)).await;
        match decode_res {
            Ok(Ok(request)) => {
                match process_traces_with_capture(
                    state,
                    request,
                    body_size,
                    tenant_info.clone(),
                    &baggage_headers,
                    crate::payload_policy::IngestProvenance::Observation,
                )
                .await
                {
                    Ok(count) => Json(IngestResponse {
                        success: true,
                        ingested_count: count,
                        message: format!("Successfully ingested {} spans", count),
                    })
                    .into_response(),
                    Err(e) => {
                        if let Some(val_err) =
                            e.downcast_ref::<crate::models::span::SpanValidationError>()
                        {
                            return (StatusCode::BAD_REQUEST, val_err.to_string()).into_response();
                        }
                        error!("Failed to process OTLP traces: {}", e);
                        ingest_write_failed(format!("Ingestion failed: {}", e))
                    }
                }
            }
            Ok(Err(_)) | Err(_) => {
                record_ingest_decode_failure(tenant_info.as_ref(), "traces", start);
                (StatusCode::BAD_REQUEST, "Invalid JSON").into_response()
            }
        }
    }
}

/// Unified OTLP /v1/logs handler that switches on Content-Type
pub async fn ingest_logs(
    State(state): State<AppState>,
    auth: Option<Extension<WorkspaceAuth>>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    let start = Instant::now();
    let body_size = body.len();
    let workspace_auth = auth.map(|t| t.0);
    let content_type = headers
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_ascii_lowercase();

    if content_type.contains("protobuf") || content_type.contains("application/x-protobuf") {
        let decode_res = tokio::task::spawn_blocking(move || {
            <ExportLogsServiceRequest as prost::Message>::decode(body.as_ref())
        })
        .await;
        match decode_res {
            Ok(Ok(request)) => {
                match process_logs(state, request, body_size, workspace_auth.clone()).await {
                    Ok(count) => Json(IngestResponse {
                        success: true,
                        ingested_count: count,
                        message: format!("Successfully ingested {} log records", count),
                    })
                    .into_response(),
                    Err(e) => {
                        error!("Failed to process OTLP logs: {}", e);
                        ingest_write_failed(format!("Ingestion failed: {}", e))
                    }
                }
            }
            Ok(Err(e)) => {
                record_ingest_decode_failure(workspace_auth.as_ref(), "logs", start);
                error!("Failed to decode protobuf: {}", e);
                (StatusCode::BAD_REQUEST, "Protobuf decode failed").into_response()
            }
            Err(e) => {
                record_ingest_decode_failure(workspace_auth.as_ref(), "logs", start);
                error!("Failed to decode protobuf: {}", e);
                (StatusCode::BAD_REQUEST, "Protobuf decode failed").into_response()
            }
        }
    } else {
        let decode_res = tokio::task::spawn_blocking(move || decode_otlp_logs_json(&body)).await;
        match decode_res {
            Ok(Ok(request)) => {
                match process_logs(state, request, body_size, workspace_auth.clone()).await {
                    Ok(count) => Json(IngestResponse {
                        success: true,
                        ingested_count: count,
                        message: format!("Successfully ingested {} log records", count),
                    })
                    .into_response(),
                    Err(e) => {
                        error!("Failed to process OTLP logs: {}", e);
                        ingest_write_failed(format!("Ingestion failed: {}", e))
                    }
                }
            }
            Ok(Err(e)) => {
                record_ingest_decode_failure(workspace_auth.as_ref(), "logs", start);
                error!("Failed to decode JSON: {}", e);
                (StatusCode::BAD_REQUEST, format!("Invalid JSON: {}", e)).into_response()
            }
            Err(e) => {
                record_ingest_decode_failure(workspace_auth.as_ref(), "logs", start);
                error!("Failed to decode JSON: {}", e);
                (StatusCode::BAD_REQUEST, format!("Invalid JSON: {}", e)).into_response()
            }
        }
    }
}

/// Core OTLP processing logic (shared by HTTP and gRPC ingest).
pub async fn process_traces(
    state: AppState,
    request: ExportTraceServiceRequest,
    body_size: usize,
    auth_tenant: Option<WorkspaceAuth>,
) -> Result<usize> {
    process_traces_with_baggage(
        state,
        request,
        body_size,
        auth_tenant,
        &[],
        crate::payload_policy::IngestProvenance::Observation,
    )
    .await
}

/// Core OTLP trace ingest entry point accepting trusted [`IngestProvenance`] from the caller/gateway.
///
/// Any caller-supplied `ingest_provenance` Span/Resource attribute is unconditionally stripped
/// and ignored (§1.2, §4.1, §5.2.1).
pub async fn process_traces_with_baggage(
    state: AppState,
    request: ExportTraceServiceRequest,
    body_size: usize,
    auth_tenant: Option<WorkspaceAuth>,
    baggage_headers: &[String],
    provenance: crate::payload_policy::IngestProvenance,
) -> Result<usize> {
    process_traces_with_capture(
        state,
        request,
        body_size,
        auth_tenant,
        baggage_headers,
        provenance,
    )
    .await
}

async fn process_traces_with_capture(
    state: AppState,
    request: ExportTraceServiceRequest,
    body_size: usize,
    auth_tenant: Option<WorkspaceAuth>,
    baggage_headers: &[String],
    provenance: crate::payload_policy::IngestProvenance,
) -> Result<usize> {
    let start = std::time::Instant::now();
    let tid_hint = auth_tenant
        .as_ref()
        .map(|t| t.workspace_id.clone())
        .unwrap_or_default();
    let result = process_traces_inner(
        state,
        request,
        body_size,
        auth_tenant,
        baggage_headers,
        provenance,
    )
    .await;
    if crate::self_monitoring::instrument_customer_workspace(&tid_hint) {
        let (ok, app) = match &result {
            Ok((_, app)) => (true, app.clone()),
            Err(_) => (false, None),
        };
        crate::self_monitoring::record_ingest(
            &tid_hint,
            "traces",
            ok,
            app.as_deref(),
            start.elapsed(),
        );
        return result.map(|(n, _)| n);
    }
    result.map(|(n, _)| n)
}

/// Decode an OTLP [`ExportTraceServiceRequest`] and run Steps 1, 2, 3, 4 & 6 of the
/// `softprobe.telemetry.v1` ingest lifecycle according to the trusted [`IngestProvenance`].
pub fn decode_and_normalize_otlp_traces(
    request: ExportTraceServiceRequest,
    workspace_id: &str,
    agent_id: Option<String>,
    agent_name: Option<String>,
    baggage_headers: &[String],
    provenance: crate::payload_policy::IngestProvenance,
) -> Result<(Vec<SpanData>, Option<String>)> {
    let mut spans = Vec::new();
    let mut truncated_per_span = Vec::new();
    let mut app: Option<String> = None;

    for resource_spans in request.resource_spans {
        let resource_attributes =
            SpanData::extract_resource_attributes_with_provenance(&resource_spans, provenance);
        if app.is_none() {
            app = resource_attributes.get("service.name").cloned();
        }

        for scope_spans in resource_spans.scope_spans {
            let instrumentation_scope = scope_spans.scope.as_ref().map(|scope| {
                crate::models::span::encode_instrumentation_scope_with_provenance(scope, provenance)
            });
            for span in scope_spans.spans {
                let links =
                    crate::models::span::encode_links_with_provenance(&span.links, provenance);
                // Step 1: Decode with provenance-aware anti-OOM limits (Observation) or lossless (AuthorizedRecording).
                let (mut span_data, truncated_keys) =
                    SpanData::from_otlp_with_provenance(span, &resource_attributes, provenance)?;
                span_data.attributes.retain(|key, _| {
                    !key.starts_with(crate::models::span::RESERVED_ATTRIBUTE_PREFIX)
                });
                if let Some(scope) = &instrumentation_scope {
                    span_data.attributes.insert(
                        crate::models::span::INSTRUMENTATION_SCOPE_ATTRIBUTE.into(),
                        scope.clone(),
                    );
                }
                if links != "[]" {
                    span_data
                        .attributes
                        .insert(crate::models::span::LINKS_ATTRIBUTE.into(), links);
                }
                span_data.workspace_id = Some(workspace_id.to_string());
                span_data.agent_id = agent_id.clone();
                if let Some(ref stamped_agent_name) = agent_name {
                    span_data.agent_name = Some(stamped_agent_name.clone());
                }
                spans.push(span_data);
                truncated_per_span.push(truncated_keys);
            }
        }
    }

    // Step 2: Resolve session_id & baggage while http.request.headers is still intact.
    crate::models::span::validate_and_normalize_ingest_batch_with_baggage(
        &mut spans,
        baggage_headers,
    )?;

    // Steps 3, 4 & 6: Provenance-branching normalization.
    for (span_data, truncated_keys) in spans.iter_mut().zip(truncated_per_span.iter()) {
        match provenance {
            crate::payload_policy::IngestProvenance::Observation => {
                crate::ingest::normalize::normalize_observation_span(span_data, truncated_keys);
            }
            crate::payload_policy::IngestProvenance::AuthorizedRecording => {
                crate::ingest::normalize::normalize_authorized_recording_span(span_data);
            }
        }
    }
    Ok((spans, app))
}

async fn process_traces_inner(
    state: AppState,
    request: ExportTraceServiceRequest,
    body_size: usize,
    auth_tenant: Option<WorkspaceAuth>,
    baggage_headers: &[String],
    provenance: crate::payload_policy::IngestProvenance,
) -> Result<(usize, Option<String>)> {
    let tid = auth_tenant
        .as_ref()
        .map(|t| t.workspace_id.clone())
        .unwrap_or_default();
    let agent_id = auth_tenant.as_ref().and_then(|t| t.agent_id.clone());
    let agent_name = auth_tenant.as_ref().and_then(|t| t.agent_name.clone());
    let baggage_owned = baggage_headers.to_vec();
    let tid_clone = tid.clone();

    let (spans, app) = tokio::task::spawn_blocking(move || {
        decode_and_normalize_otlp_traces(
            request,
            &tid_clone,
            agent_id,
            agent_name,
            &baggage_owned,
            provenance,
        )
    })
    .await
    .map_err(|e| anyhow::anyhow!("ingest trace conversion task failed: {e}"))??;

    let span_count = spans.len();

    let ws = state.workspace_for_id(&tid).await?;
    let write_start = std::time::Instant::now();
    ws.ingest().add_spans(spans, body_size).await?;
    if crate::self_monitoring::instrument_customer_workspace(&tid) {
        crate::self_monitoring::record_write(&tid, "traces", app.as_deref(), write_start.elapsed());
    }

    info!(
        "Processed {} spans from OTLP request ({} bytes)",
        span_count, body_size
    );
    Ok((span_count, app))
}

async fn process_logs(
    state: AppState,
    request: ExportLogsServiceRequest,
    body_size: usize,
    tenant: Option<WorkspaceAuth>,
) -> Result<usize> {
    let start = std::time::Instant::now();
    let tid = tenant
        .as_ref()
        .map(|t| t.workspace_id.clone())
        .unwrap_or_default();
    let result = process_logs_inner(state, request, body_size, tenant).await;
    if crate::self_monitoring::instrument_customer_workspace(&tid) {
        let (ok, app) = match &result {
            Ok((_, app)) => (true, app.clone()),
            Err(_) => (false, None),
        };
        crate::self_monitoring::record_ingest(&tid, "logs", ok, app.as_deref(), start.elapsed());
        return result.map(|(n, _)| n);
    }
    result.map(|(n, _)| n)
}

async fn process_logs_inner(
    state: AppState,
    request: ExportLogsServiceRequest,
    body_size: usize,
    tenant: Option<WorkspaceAuth>,
) -> Result<(usize, Option<String>)> {
    let mut logs = Vec::new();
    let mut app: Option<String> = None;

    for resource_logs in request.resource_logs {
        let resource_attributes = LogData::extract_resource_attributes(&resource_logs);
        if app.is_none() {
            app = resource_attributes.get("service.name").cloned();
        }

        for scope_logs in resource_logs.scope_logs {
            let scope_name = scope_logs
                .scope
                .as_ref()
                .map(|s| s.name.trim())
                .filter(|s| !s.is_empty())
                .map(|s| s.to_string());
            for log_record in scope_logs.log_records {
                let mut log_data = LogData::from_otlp(log_record, &resource_attributes)?;
                LogData::promote_scope_logger_name(&mut log_data.attributes, scope_name.as_deref());
                logs.push(log_data);
            }
        }
    }

    let log_count = logs.len();

    let workspace_id = tenant
        .as_ref()
        .map(|t| t.workspace_id.clone())
        .unwrap_or_default();
    let agent_id = tenant.as_ref().and_then(|t| t.agent_id.clone());
    let agent_name = tenant.as_ref().and_then(|t| t.agent_name.clone());
    for log in &mut logs {
        log.agent_id = agent_id.clone();
        if let Some(ref stamped_agent_name) = agent_name {
            log.agent_name = Some(stamped_agent_name.clone());
        }
    }
    let mut codex_spans = crate::models::codex::synthesize_codex_spans_from_logs(
        &logs,
        &workspace_id,
        agent_id.as_deref(),
        agent_name.as_deref(),
    );
    let ws = state.workspace_for_id(&workspace_id).await?;
    let write_start = std::time::Instant::now();
    ws.ingest().add_logs(logs, body_size).await?;
    if !codex_spans.is_empty() {
        crate::models::span::validate_and_normalize_ingest_batch(&mut codex_spans)?;
        ws.ingest().add_spans(codex_spans, 0).await?;
    }
    if crate::self_monitoring::instrument_customer_workspace(&workspace_id) {
        crate::self_monitoring::record_write(
            &workspace_id,
            "logs",
            app.as_deref(),
            write_start.elapsed(),
        );
    }

    info!(
        "Processed {} log records from OTLP request ({} bytes)",
        log_count, body_size
    );
    Ok((log_count, app))
}

pub fn decode_otlp_traces_json(body: &[u8]) -> serde_json::Result<ExportTraceServiceRequest> {
    super::otlp_json::decode_otlp_traces_json(body)
}

fn decode_otlp_logs_json(body: &[u8]) -> serde_json::Result<ExportLogsServiceRequest> {
    super::otlp_json::decode_otlp_logs_json(body)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::any_value::key_values_to_map;

    #[test]
    fn decode_otlp_traces_json_preserves_nested_arrays_kvlists_and_int_values() {
        let payload = serde_json::json!({
            "resourceSpans": [{
                "resource": {
                    "attributes": [
                        {"key": "service.name", "value": {"stringValue": "svc"}},
                        {"key": "args", "value": {"arrayValue": {"values": [{"stringValue": "a"}, {}]}}}
                    ]
                },
                "scopeSpans": [{
                    "spans": [{
                        "traceId": "0102030405060708090a0b0c0d0e0f10",
                        "spanId": "0102030405060708",
                        "name": "chat",
                        "startTimeUnixNano": "1000",
                        "endTimeUnixNano": "2000",
                        "attributes": [
                            {"key": "gen_ai.usage.input_tokens", "value": {"intValue": 42}},
                            {
                                "key": "gen_ai.response.finish_reasons",
                                "value": {"arrayValue": {"values": [{"stringValue": "tool_calls"}]}}
                            },
                            {
                                "key": "counts",
                                "value": {"arrayValue": {"values": [{"intValue": "7"}, {"intValue": 8}]}}
                            }
                        ]
                    }]
                }]
            }]
        });

        let decoded = decode_otlp_traces_json(payload.to_string().as_bytes()).expect("decode json");
        let rs = &decoded.resource_spans[0];
        let res_map = key_values_to_map(&rs.resource.as_ref().unwrap().attributes);
        let p = crate::models::NESTED_JSON_PREFIX;
        assert_eq!(
            res_map.get("args").map(String::as_str),
            Some(format!(r#"{p}["a",null]"#).as_str())
        );

        let span = &rs.scope_spans[0].spans[0];
        let attr_map = key_values_to_map(&span.attributes);
        assert_eq!(
            attr_map
                .get("gen_ai.usage.input_tokens")
                .map(String::as_str),
            Some("42")
        );
        assert_eq!(
            attr_map
                .get("gen_ai.response.finish_reasons")
                .map(String::as_str),
            Some(format!(r#"{p}["tool_calls"]"#).as_str())
        );
        assert_eq!(
            attr_map.get("counts").map(String::as_str),
            Some(format!("{p}[7,8]").as_str())
        );
    }

    #[test]
    fn decode_otlp_logs_json_preserves_structured_body_and_attributes() {
        let payload = serde_json::json!({
            "resourceLogs": [{
                "scopeLogs": [{
                    "logRecords": [{
                        "timeUnixNano": "1000",
                        "observedTimeUnixNano": "1000",
                        "body": {
                            "arrayValue": {
                                "values": [{"stringValue": "line1"}, {"intValue": "9"}]
                            }
                        },
                        "attributes": [
                            {"key": "tags", "value": {"arrayValue": {"values": [{"stringValue": "llm"}]}}}
                        ]
                    }]
                }]
            }]
        });

        let decoded = decode_otlp_logs_json(payload.to_string().as_bytes()).expect("decode logs");
        let lr = &decoded.resource_logs[0].scope_logs[0].log_records[0];
        let body_json = crate::models::any_value::any_value_to_json(lr.body.as_ref().unwrap());
        assert_eq!(body_json, Some(serde_json::json!(["line1", 9])));
        let attr_map = key_values_to_map(&lr.attributes);
        assert_eq!(
            attr_map.get("tags").map(String::as_str),
            Some(format!(r#"{}["llm"]"#, crate::models::NESTED_JSON_PREFIX).as_str())
        );
    }

    #[test]
    fn decode_otlp_json_normalizes_empty_null_omitted_any_values_and_base64_bytes() {
        let trace_payload = serde_json::json!({
            "resourceSpans": [{
                "resource": {
                    "attributes": [
                        {"key": "empty_obj", "value": {}},
                        {"key": "null_val", "value": null},
                        {"key": "omitted_val"},
                        {"key": "raw_bytes", "value": {"bytesValue": "AQID"}}
                    ]
                },
                "scopeSpans": [{
                    "spans": [{
                        "traceId": "0102030405060708090a0b0c0d0e0f10",
                        "spanId": "0102030405060708",
                        "name": "chat",
                        "startTimeUnixNano": "1000",
                        "endTimeUnixNano": "2000",
                        "attributes": [
                            {
                                "key": "nested_kv",
                                "value": {
                                    "kvlistValue": {
                                        "values": [
                                            {"key": "empty_child", "value": {}},
                                            {"key": "null_child", "value": null},
                                            {"key": "omitted_child"},
                                            {"key": "child_bytes", "value": {"bytesValue": "AQID"}}
                                        ]
                                    }
                                }
                            },
                            {
                                "key": "bytes_array",
                                "value": {
                                    "arrayValue": {
                                        "values": [{"bytesValue": "AQID"}]
                                    }
                                }
                            }
                        ]
                    }]
                }]
            }]
        });

        let decoded_traces =
            decode_otlp_traces_json(trace_payload.to_string().as_bytes()).expect("decode traces");
        let rs = &decoded_traces.resource_spans[0];
        let res_map = key_values_to_map(&rs.resource.as_ref().unwrap().attributes);
        assert_eq!(res_map.get("empty_obj").map(String::as_str), Some(""));
        assert_eq!(res_map.get("null_val").map(String::as_str), Some(""));
        assert_eq!(res_map.get("omitted_val").map(String::as_str), Some(""));
        assert_eq!(res_map.get("raw_bytes").map(String::as_str), Some("AQID"));

        let span = &rs.scope_spans[0].spans[0];
        let span_map = key_values_to_map(&span.attributes);
        let nested_kv: serde_json::Value = serde_json::from_str(
            crate::models::strip_nested_json_prefix(span_map.get("nested_kv").unwrap()).unwrap(),
        )
        .expect("nested_kv json");
        assert_eq!(
            nested_kv,
            serde_json::json!({
                "empty_child": "",
                "null_child": "",
                "omitted_child": "",
                "child_bytes": "AQID"
            })
        );
        assert_eq!(
            span_map.get("bytes_array").map(String::as_str),
            Some(format!(r#"{}["AQID"]"#, crate::models::NESTED_JSON_PREFIX).as_str())
        );

        let log_payload = serde_json::json!({
            "resourceLogs": [{
                "scopeLogs": [{
                    "logRecords": [
                        {
                            "timeUnixNano": "1000",
                            "observedTimeUnixNano": "1000",
                            "body": {},
                            "attributes": [{"key": "empty_attr", "value": {}}]
                        },
                        {
                            "timeUnixNano": "2000",
                            "observedTimeUnixNano": "2000",
                            "body": null,
                            "attributes": [{"key": "omitted_attr"}]
                        },
                        {
                            "timeUnixNano": "3000",
                            "observedTimeUnixNano": "3000",
                            "body": {"bytesValue": "AQID"}
                        }
                    ]
                }]
            }]
        });

        let decoded_logs =
            decode_otlp_logs_json(log_payload.to_string().as_bytes()).expect("decode logs");
        let records = &decoded_logs.resource_logs[0].scope_logs[0].log_records;
        assert!(records[0].body.is_none());
        assert_eq!(
            key_values_to_map(&records[0].attributes)
                .get("empty_attr")
                .map(String::as_str),
            Some("")
        );
        assert!(records[1].body.is_none());
        assert_eq!(
            key_values_to_map(&records[1].attributes)
                .get("omitted_attr")
                .map(String::as_str),
            Some("")
        );
        assert_eq!(
            crate::models::any_value::any_value_to_json(records[2].body.as_ref().unwrap()),
            Some(serde_json::json!("AQID"))
        );
    }
}
