use anyhow::Result;
use std::cmp::Ordering;
use std::collections::HashMap;

/// Internal JSON carriers used only while the canonical span model is persisted.
/// They keep OTLP scope/link metadata out of the user attribute namespace on read.
pub const INSTRUMENTATION_SCOPE_ATTRIBUTE: &str = "__softprobe.instrumentation_scope";
pub const LINKS_ATTRIBUTE: &str = "__softprobe.links";
/// Namespace prefix reserved for internal carriers; client telemetry must not use it.
pub const RESERVED_ATTRIBUTE_PREFIX: &str = "__softprobe.";
pub const RESERVED_PROMOTED_ATTRIBUTE_PREFIX: &str = "__softprobe.promoted.";
/// Transient in-memory carrier carrying Step 3 pre-truncation MQ first-message (`index == 0`)
/// eligibility into Step 5 telemetry & business promotions (R9 P1-20a/b). Stripped from untrusted
/// OTLP input, stripped before Arrow/Parquet serialization (never persisted), and scrubbed on read.
pub const MQ_FIRST_MESSAGE_ELIGIBILITY_ATTRIBUTE: &str = "__softprobe.mq_first_message_eligibility";
/// Internal persisted Event-omission flags stored inside `traces.attributes` so TraceQL HTTP/DB/RPC/MQ
/// and Resource-scoped suppression checks execute with ZERO `events` scans (§1.1, R5 P0-07/P1-21).
/// Always stripped from user-facing API/Tempo responses and blocked from `tag_index`.
pub const RESERVED_OMITTED_ATTRIBUTE_PREFIX: &str = "__softprobe.omitted.";
pub const OMITTED_HTTP_REQ_BODY_ATTRIBUTE: &str = "__softprobe.omitted.http_req_body";
pub const OMITTED_HTTP_RESP_BODY_ATTRIBUTE: &str = "__softprobe.omitted.http_resp_body";
pub const OMITTED_HTTP_REQ_HEADERS_ATTRIBUTE: &str = "__softprobe.omitted.http_req_headers";
pub const OMITTED_HTTP_RESP_HEADERS_ATTRIBUTE: &str = "__softprobe.omitted.http_resp_headers";
pub const OMITTED_DB_BODY_ATTRIBUTE: &str = "__softprobe.omitted.db_body";
pub const OMITTED_RPC_REQ_BODY_ATTRIBUTE: &str = "__softprobe.omitted.rpc_req_body";
pub const OMITTED_RPC_RESP_BODY_ATTRIBUTE: &str = "__softprobe.omitted.rpc_resp_body";
pub const OMITTED_MQ_BODY_ATTRIBUTE: &str = "__softprobe.omitted.mq_body";

pub fn is_persisted_omission_attribute(key: &str) -> bool {
    key.starts_with(RESERVED_OMITTED_ATTRIBUTE_PREFIX)
}

/// Derive the exact set of persisted `__softprobe.omitted.*` boolean keys from a Span's `events`
/// so both SQL (`attributes['__softprobe.omitted.*']`) and summary-row Rust readers know
/// side-specific Event omission state WITHOUT scanning `events` (R5 P0-07, R5 P1-21).
pub fn compute_event_omission_flags(events: &[SpanEvent]) -> Vec<&'static str> {
    use crate::payload_policy::{canonical_events, status_keys};
    let mut req_body = false;
    let mut req_hdr = false;
    let mut resp_body = false;
    let mut resp_hdr = false;
    let mut db_body = false;
    let mut rpc_req = false;
    let mut rpc_resp = false;
    let mut mq_total = 0usize;
    let mut mq_omitted = 0usize;

    for ev in events {
        let body_omitted = ev
            .attributes
            .get(status_keys::PAYLOAD_OMITTED_REASON)
            .is_some_and(|v| !v.trim().is_empty());
        let hdr_omitted = ev
            .attributes
            .get(status_keys::PAYLOAD_HEADERS_OMITTED_REASON)
            .is_some_and(|v| !v.trim().is_empty());
        match ev.name.as_str() {
            canonical_events::HTTP_REQUEST => {
                req_body |= body_omitted;
                req_hdr |= hdr_omitted;
            }
            canonical_events::HTTP_RESPONSE => {
                resp_body |= body_omitted;
                resp_hdr |= hdr_omitted;
            }
            canonical_events::DB_QUERY => db_body |= body_omitted,
            canonical_events::RPC_REQUEST => rpc_req |= body_omitted,
            canonical_events::RPC_RESPONSE => rpc_resp |= body_omitted,
            canonical_events::MESSAGING_MESSAGE => {
                mq_total += 1;
                if body_omitted {
                    mq_omitted += 1;
                }
            }
            _ => {}
        }
    }

    let mut out = Vec::new();
    if req_body {
        out.push(OMITTED_HTTP_REQ_BODY_ATTRIBUTE);
    }
    if req_hdr {
        out.push(OMITTED_HTTP_REQ_HEADERS_ATTRIBUTE);
    }
    if resp_body {
        out.push(OMITTED_HTTP_RESP_BODY_ATTRIBUTE);
    }
    if resp_hdr {
        out.push(OMITTED_HTTP_RESP_HEADERS_ATTRIBUTE);
    }
    if db_body {
        out.push(OMITTED_DB_BODY_ATTRIBUTE);
    }
    if rpc_req {
        out.push(OMITTED_RPC_REQ_BODY_ATTRIBUTE);
    }
    if rpc_resp {
        out.push(OMITTED_RPC_RESP_BODY_ATTRIBUTE);
    }
    if mq_total > 0 && mq_omitted == mq_total {
        out.push(OMITTED_MQ_BODY_ATTRIBUTE);
    }
    out
}

/// Stamp trusted `__softprobe.omitted.*` internal flags into `span.attributes` from `span.events`
/// (clearing any prior/untrusted `__softprobe.omitted.*` entries first) (R5 P0-07, R5 P1-21).
pub fn stamp_event_omission_flags(span: &mut Span) {
    span.attributes
        .retain(|k, _| !is_persisted_omission_attribute(k));
    for key in compute_event_omission_flags(&span.events) {
        span.attributes.insert(key.to_string(), "true".to_string());
    }
}

pub fn encode_instrumentation_scope(
    scope: &opentelemetry_proto::tonic::common::v1::InstrumentationScope,
) -> String {
    encode_instrumentation_scope_with_provenance(
        scope,
        crate::payload_policy::IngestProvenance::AuthorizedRecording,
    )
}

pub fn encode_instrumentation_scope_with_provenance(
    scope: &opentelemetry_proto::tonic::common::v1::InstrumentationScope,
    provenance: crate::payload_policy::IngestProvenance,
) -> String {
    use crate::payload_policy::budgets;
    let (name, version, attr_map) = if provenance.is_observation() {
        let (name_b, _) = crate::ingest::normalize::truncate_utf8_bytes(
            &scope.name,
            budgets::NORMALIZED_DEFAULT_VALUE_MAX_BYTES,
        );
        let (ver_b, _) = crate::ingest::normalize::truncate_utf8_bytes(
            &scope.version,
            budgets::NORMALIZED_DEFAULT_VALUE_MAX_BYTES,
        );
        let (attrs, _) = crate::ingest::normalize::decode_otlp_key_values_bounded(
            &scope.attributes,
            budgets::NORMALIZED_MAX_ATTRIBUTES,
            budgets::NORMALIZED_DEFAULT_VALUE_MAX_BYTES,
        );
        (name_b.to_string(), ver_b.to_string(), attrs)
    } else {
        (
            scope.name.clone(),
            scope.version.clone(),
            crate::models::key_values_to_map(&scope.attributes),
        )
    };
    let attributes = attr_map
        .into_iter()
        .map(|(key, value)| {
            serde_json::json!({
                "key": key,
                "value": {"stringValue": crate::models::decode_stored_text(&value)},
            })
        })
        .collect::<Vec<_>>();
    serde_json::json!({
        "name": name,
        "version": version,
        "attributes": attributes,
    })
    .to_string()
}

pub fn encode_links(links: &[opentelemetry_proto::tonic::trace::v1::span::Link]) -> String {
    encode_links_with_provenance(
        links,
        crate::payload_policy::IngestProvenance::AuthorizedRecording,
    )
}

pub fn encode_links_with_provenance(
    links: &[opentelemetry_proto::tonic::trace::v1::span::Link],
    provenance: crate::payload_policy::IngestProvenance,
) -> String {
    use crate::payload_policy::budgets;
    let slice = if provenance.is_observation() && links.len() > budgets::NORMALIZED_MAX_EVENTS {
        &links[..budgets::NORMALIZED_MAX_EVENTS]
    } else {
        links
    };
    serde_json::json!(slice
        .iter()
        .map(|link| {
            let (trace_state, attr_map) = if provenance.is_observation() {
                let (ts_b, _) = crate::ingest::normalize::truncate_utf8_bytes(
                    &link.trace_state,
                    budgets::NORMALIZED_DEFAULT_VALUE_MAX_BYTES,
                );
                let (attrs, _) = crate::ingest::normalize::decode_otlp_key_values_bounded(
                    &link.attributes,
                    budgets::NORMALIZED_MAX_ATTRIBUTES,
                    budgets::NORMALIZED_DEFAULT_VALUE_MAX_BYTES,
                );
                (ts_b.to_string(), attrs)
            } else {
                (
                    link.trace_state.clone(),
                    crate::models::key_values_to_map(&link.attributes),
                )
            };
            let attributes = attr_map
                .into_iter()
                .map(|(key, value)| {
                    serde_json::json!({
                        "key": key,
                        "value": {"stringValue": crate::models::decode_stored_text(&value)},
                    })
                })
                .collect::<Vec<_>>();
            serde_json::json!({
                "traceId": hex::encode(&link.trace_id),
                "spanId": hex::encode(&link.span_id),
                "traceState": trace_state,
                "attributes": attributes,
                "flags": link.flags,
            })
        })
        .collect::<Vec<_>>())
    .to_string()
}

/// Span domain model - unified representation across all layers
/// Used for: OTLP ingestion → DuckLake storage → query results → JSON responses
///
/// This struct matches the telemetry schema in `src/storage/schema/tables.rs`
/// (legacy path; Arrow/DuckLake column order).
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct Span {
    // Field 1: session_id (REQUIRED)
    // Extracted from sp.session.id attribute or defaults to trace_id
    pub session_id: String,

    // Field 2-4: Primary identifiers
    pub trace_id: String,
    pub span_id: String,
    pub parent_span_id: Option<String>,

    // Field 5-7: Application context
    pub app_id: String,
    pub organization_id: Option<String>,
    pub workspace_id: Option<String>,
    /// Softprobe agent id from assertion auth (not client OTLP).
    pub agent_id: Option<String>,
    /// Softprobe agent display name from assertion auth (not client OTLP).
    pub agent_name: Option<String>,

    // Field 8-11: Span metadata
    pub message_type: String,
    pub span_kind: Option<String>,
    pub timestamp: chrono::DateTime<chrono::Utc>,
    pub end_timestamp: Option<chrono::DateTime<chrono::Utc>>,

    // Field 12: Attributes MAP<STRING, STRING>
    // Includes user-provided sp.* business attributes for search
    pub attributes: HashMap<String, String>,

    // Resource attributes retained for Tempo resource projection and promotion extraction.
    pub resource_attributes: HashMap<String, String>,

    // Field 13: Events ARRAY<STRUCT<name, timestamp, attributes>>
    // Contains http.request and http.response events with full bodies
    pub events: Vec<SpanEvent>,

    // Field 14-15: Status
    pub status_code: Option<String>,
    pub status_message: Option<String>,

    // Field 25-31: HTTP data (extracted from span events)
    // These are populated by extract_http_data_from_events() method
    // Stored separately from events for columnar I/O efficiency (per ADR-003)
    pub http_request_method: Option<String>,
    pub http_request_path: Option<String>,
    pub http_request_headers: Option<String>,
    pub http_request_body: Option<String>,
    pub http_response_status_code: Option<i32>,
    pub http_response_headers: Option<String>,
    pub http_response_body: Option<String>,
    /// Infrastructure-owned physical ingest provenance (`traces.ingest_provenance VARCHAR NOT NULL`).
    /// Never sourced from caller OTLP attributes or custom promotions (§1.2, §5.2.1).
    #[serde(default)]
    pub ingest_provenance: crate::payload_policy::IngestProvenance,
    // Partition day is derived from `timestamp` at write (year/month/day hive keys).
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct SpanEvent {
    pub name: String,
    pub timestamp: chrono::DateTime<chrono::Utc>,
    pub attributes: HashMap<String, String>,
}

impl Span {
    pub fn partition_key(&self) -> chrono::NaiveDate {
        crate::models::partition_day_from_event_time(self.timestamp)
    }

    pub fn grouping_key(&self) -> String {
        self.session_id.clone()
    }

    pub fn compare_for_sort(&self, other: &Self) -> Ordering {
        self.session_id
            .cmp(&other.session_id)
            .then_with(|| self.timestamp.cmp(&other.timestamp))
            .then_with(|| self.trace_id.cmp(&other.trace_id))
    }

    /// Convert a batch of Spans to Arrow RecordBatch for DuckLake storage
    ///
    /// This is a batch operation delegated to the arrow module since RecordBatch
    /// creation requires schema context and columnar array building
    pub fn to_record_batch(
        spans: &[Span],
        schema: &arrow::datatypes::Schema,
    ) -> anyhow::Result<arrow::record_batch::RecordBatch> {
        crate::storage::schema::arrow::spans_to_record_batch(spans, schema)
    }

    /// Split by UTC calendar day of `timestamp` before building Arrow batches.
    pub fn to_record_batches_by_date(
        spans: Vec<Span>,
        schema: &arrow::datatypes::Schema,
    ) -> anyhow::Result<Vec<arrow::record_batch::RecordBatch>> {
        crate::storage::schema::arrow::spans_to_record_batches_by_date(spans, schema)
    }

    /// Split by UTC calendar day and build `attributes` / `resource_attributes`
    /// directly as Arrow `VariantArray`s for Parquet encoding.
    pub fn to_variant_record_batches_by_date(
        spans: Vec<Span>,
        schema: &arrow::datatypes::Schema,
    ) -> anyhow::Result<Vec<arrow::record_batch::RecordBatch>> {
        crate::storage::schema::arrow::spans_to_variant_record_batches_by_date(spans, schema)
    }

    /// Create a Span from an OTLP span and resource attributes (defaults to `Observation` provenance).
    pub fn from_otlp(
        otlp_span: opentelemetry_proto::tonic::trace::v1::Span,
        resource_attributes: &HashMap<String, String>,
    ) -> Result<Self> {
        let (span, _) = Self::from_otlp_with_provenance(
            otlp_span,
            resource_attributes,
            crate::payload_policy::IngestProvenance::Observation,
        )?;
        Ok(span)
    }

    /// Create a Span from an OTLP span under an explicit trusted [`IngestProvenance`].
    ///
    /// For `Observation`, enforces §4.1.A Step 1 raw decode anti-OOM caps (`512` attrs, `256` events,
    /// `1 MiB` raw value with UTF-8 boundary truncation) and returns the set of span attribute keys
    /// truncated during Step 1 so Step 3 can stamp `payload.truncated = "true"` when migrating them.
    /// For `AuthorizedRecording` (§4.1.B), skips Step 1 observation truncation completely so >1 MiB
    /// Target payloads stay 100% lossless.
    pub fn from_otlp_with_provenance(
        otlp_span: opentelemetry_proto::tonic::trace::v1::Span,
        resource_attributes: &HashMap<String, String>,
        provenance: crate::payload_policy::IngestProvenance,
    ) -> Result<(Self, std::collections::HashSet<String>)> {
        use crate::payload_policy::{budgets, status_keys, INGEST_PROVENANCE_COLUMN};

        // Reject timestamps outside the signed-nanosecond range so they can
        // never silently persist as epoch/null downstream.
        for label in [
            ("start_time_unix_nano", otlp_span.start_time_unix_nano),
            ("end_time_unix_nano", otlp_span.end_time_unix_nano),
        ] {
            anyhow::ensure!(
                label.1 <= i64::MAX as u64,
                "span {} exceeds signed nanosecond range ({})",
                label.0,
                label.1
            );
        }
        for event in &otlp_span.events {
            anyhow::ensure!(
                event.time_unix_nano <= i64::MAX as u64,
                "span event time exceeds signed nanosecond range ({})",
                event.time_unix_nano
            );
        }
        let (mut attributes, truncated_span_attrs) = if provenance.is_observation() {
            crate::ingest::normalize::decode_otlp_key_values_bounded(
                &otlp_span.attributes,
                budgets::RAW_DECODE_MAX_ATTRIBUTES,
                budgets::RAW_DECODE_MAX_VALUE_BYTES,
            )
        } else {
            (
                crate::models::key_values_to_map(&otlp_span.attributes),
                std::collections::HashSet::new(),
            )
        };
        // Strip spoofed caller `ingest_provenance` attribute unconditionally.
        attributes.retain(|k, _| !k.eq_ignore_ascii_case(INGEST_PROVENANCE_COLUMN));
        let mut clean_resource_attributes = resource_attributes.clone();
        clean_resource_attributes.retain(|k, _| !k.eq_ignore_ascii_case(INGEST_PROVENANCE_COLUMN));

        let canonical = canonicalize_multi_standard_llm_attributes(
            &otlp_span.name,
            &mut attributes,
            &clean_resource_attributes,
        );

        let raw_events = if provenance.is_observation() {
            &otlp_span.events[..otlp_span.events.len().min(budgets::RAW_DECODE_MAX_EVENTS)]
        } else {
            &otlp_span.events[..]
        };
        let events = raw_events
            .iter()
            .map(|event| {
                let event_timestamp = if event.time_unix_nano > 0 {
                    chrono::DateTime::from_timestamp(
                        (event.time_unix_nano / 1_000_000_000) as i64,
                        (event.time_unix_nano % 1_000_000_000) as u32,
                    )
                    .unwrap_or_else(chrono::Utc::now)
                } else {
                    chrono::Utc::now()
                };

                let mut ev_attrs = if provenance.is_observation() {
                    let (mut decoded, truncated_ev) =
                        crate::ingest::normalize::decode_otlp_key_values_bounded(
                            &event.attributes,
                            budgets::RAW_DECODE_MAX_ATTRIBUTES,
                            budgets::RAW_DECODE_MAX_VALUE_BYTES,
                        );
                    if !truncated_ev.is_empty() {
                        decoded.insert(
                            status_keys::PAYLOAD_TRUNCATED.to_string(),
                            "true".to_string(),
                        );
                    }
                    decoded
                } else {
                    crate::models::key_values_to_map(&event.attributes)
                };
                ev_attrs.retain(|k, _| !k.eq_ignore_ascii_case(INGEST_PROVENANCE_COLUMN));

                SpanEvent {
                    name: event.name.clone(),
                    timestamp: event_timestamp,
                    attributes: ev_attrs,
                }
            })
            .collect();

        // Convert timestamps
        let timestamp = if otlp_span.start_time_unix_nano > 0 {
            chrono::DateTime::from_timestamp(
                (otlp_span.start_time_unix_nano / 1_000_000_000) as i64,
                (otlp_span.start_time_unix_nano % 1_000_000_000) as u32,
            )
            .unwrap_or_else(chrono::Utc::now)
        } else {
            chrono::Utc::now()
        };

        let end_timestamp = if otlp_span.end_time_unix_nano > 0 {
            Some(
                chrono::DateTime::from_timestamp(
                    (otlp_span.end_time_unix_nano / 1_000_000_000) as i64,
                    (otlp_span.end_time_unix_nano % 1_000_000_000) as u32,
                )
                .unwrap_or_else(chrono::Utc::now),
            )
        } else {
            None
        };

        // Explicit Softprobe app identity before generic OTEL `service.name`, with
        // legacy `appId` / `app_id` fallbacks mapped onto the same service field.
        let non_empty = |v: Option<&String>| -> Option<String> {
            v.map(|s| s.trim())
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
        };
        let app_id = non_empty(clean_resource_attributes.get("sp.app.id"))
            .or_else(|| non_empty(clean_resource_attributes.get("sp_app_id")))
            .or_else(|| non_empty(attributes.get("sp_app_id")))
            .or_else(|| non_empty(attributes.get("sp.app.id")))
            .or_else(|| non_empty(clean_resource_attributes.get("service.name")))
            .or_else(|| non_empty(clean_resource_attributes.get("service_name")))
            .or_else(|| non_empty(attributes.get("service.name")))
            .or_else(|| non_empty(attributes.get("service_name")))
            .or_else(|| non_empty(clean_resource_attributes.get("appId")))
            .or_else(|| non_empty(clean_resource_attributes.get("app_id")))
            .or_else(|| non_empty(attributes.get("appId")))
            .or_else(|| non_empty(attributes.get("app_id")))
            .unwrap_or_else(|| "unknown".to_string());

        let trace_id = hex::encode(&otlp_span.trace_id);

        let session_id = canonical.session_id.unwrap_or_default();

        let mut span = Self {
            session_id,
            trace_id,
            span_id: hex::encode(&otlp_span.span_id),
            parent_span_id: if otlp_span.parent_span_id.is_empty() {
                None
            } else {
                Some(hex::encode(&otlp_span.parent_span_id))
            },
            app_id,
            organization_id: clean_resource_attributes.get("sp.organization.id").cloned(),
            workspace_id: clean_resource_attributes.get("sp.tenant.id").cloned(),
            agent_id: None,
            agent_name: canonical.agent_name,
            message_type: otlp_span.name.clone(),
            span_kind: Some(format!("{:?}", otlp_span.kind())),
            timestamp,
            end_timestamp,
            attributes,
            resource_attributes: clean_resource_attributes,
            events,
            // HTTP fields will be populated by extract_http_data_from_events() (and refined in Step 3-4)
            http_request_method: None,
            http_request_path: None,
            http_request_headers: None,
            http_request_body: None,
            http_response_status_code: None,
            http_response_headers: None,
            http_response_body: None,
            ingest_provenance: provenance,
            status_code: otlp_span
                .status
                .as_ref()
                .map(|s| format!("{:?}", s.code()).to_uppercase()),
            status_message: otlp_span.status.as_ref().and_then(|s| {
                if s.message.is_empty() {
                    None
                } else {
                    Some(s.message.clone())
                }
            }),
        };

        // Extract HTTP data from span events and attributes
        span.extract_http_data_from_events();

        Ok((span, truncated_span_attrs))
    }

    /// Extract resource attributes from OTLP ResourceSpans (unrestricted compatibility wrapper).
    pub fn extract_resource_attributes(
        resource_spans: &opentelemetry_proto::tonic::trace::v1::ResourceSpans,
    ) -> HashMap<String, String> {
        Self::extract_resource_attributes_with_provenance(
            resource_spans,
            crate::payload_policy::IngestProvenance::AuthorizedRecording,
        )
    }

    /// Extract resource attributes with provenance-aware raw OTLP anti-OOM limits (§4.1.A Step 1):
    /// `Observation` enforces raw decode caps (`512` attrs, `1 MiB` value); `AuthorizedRecording`
    /// remains 100% lossless. Spoofed `ingest_provenance` is always stripped.
    pub fn extract_resource_attributes_with_provenance(
        resource_spans: &opentelemetry_proto::tonic::trace::v1::ResourceSpans,
        provenance: crate::payload_policy::IngestProvenance,
    ) -> HashMap<String, String> {
        use crate::payload_policy::{budgets, IngestProvenance};

        let mut map = match (&resource_spans.resource, provenance) {
            (Some(resource), IngestProvenance::Observation) => {
                let (decoded, _) = crate::ingest::normalize::decode_otlp_key_values_bounded(
                    &resource.attributes,
                    budgets::RAW_DECODE_MAX_ATTRIBUTES,
                    budgets::RAW_DECODE_MAX_VALUE_BYTES,
                );
                decoded
            }
            (Some(resource), IngestProvenance::AuthorizedRecording) => {
                crate::models::key_values_to_map(&resource.attributes)
            }
            (None, _) => HashMap::new(),
        };
        map.retain(|k, _| !k.eq_ignore_ascii_case(crate::payload_policy::INGEST_PROVENANCE_COLUMN));
        map
    }

    /// Extract HTTP data across ALL same-side `http.request` / `http.response` Events and attribute
    /// aliases (all 8 shared HTTP body aliases) for `AuthorizedRecording` (§4.1.B, P0-04).
    ///
    /// - Resolves request and response bodies independently across every same-side Event (so a
    ///   headers-only first Event never masks a body-bearing second Event with >1 MiB Target).
    /// - If >1 same-side Events carry a body, leaves the physical body column `None` while retaining
    ///   all original Events intact so downstream `MockerRowMapper` detects `UNKNOWN_OR_AMBIGUOUS`.
    pub(crate) fn extract_http_data_from_events(&mut self) {
        use crate::payload_policy::{canonical_events, PayloadPolicy};

        // Request side: scan ALL `http.request` events independently.
        let mut req_bodies: Vec<String> = Vec::new();
        let mut req_headers: Option<String> = None;
        for ev in self
            .events
            .iter()
            .filter(|e| e.name == canonical_events::HTTP_REQUEST)
        {
            if req_headers.is_none() {
                if let Some(h) = ev.attributes.get(canonical_events::HTTP_REQUEST_HEADERS) {
                    req_headers = Some(crate::models::decode_stored_text(h).to_owned());
                }
            }
            if let Some(body) = PayloadPolicy::HTTP_REQUEST_BODY_ALIASES
                .iter()
                .find_map(|alias| ev.attributes.get(*alias))
            {
                req_bodies.push(crate::models::decode_stored_text(body).to_owned());
            }
        }
        self.http_request_headers = req_headers.or_else(|| {
            self.attributes
                .get(canonical_events::HTTP_REQUEST_HEADERS)
                .map(|v| crate::models::decode_stored_text(v).to_owned())
        });
        self.http_request_body = match req_bodies.len() {
            1 => req_bodies.into_iter().next(),
            0 => PayloadPolicy::HTTP_REQUEST_BODY_ALIASES
                .iter()
                .find_map(|alias| self.attributes.get(*alias))
                .map(|v| crate::models::decode_stored_text(v).to_owned()),
            _ => None, // Preserve Backend UNKNOWN_OR_AMBIGUOUS detection for competing same-side bodies.
        };

        // Response side: scan ALL `http.response` events independently.
        let mut resp_bodies: Vec<String> = Vec::new();
        let mut resp_headers: Option<String> = None;
        for ev in self
            .events
            .iter()
            .filter(|e| e.name == canonical_events::HTTP_RESPONSE)
        {
            if resp_headers.is_none() {
                if let Some(h) = ev.attributes.get(canonical_events::HTTP_RESPONSE_HEADERS) {
                    resp_headers = Some(crate::models::decode_stored_text(h).to_owned());
                }
            }
            if let Some(body) = PayloadPolicy::HTTP_RESPONSE_BODY_ALIASES
                .iter()
                .find_map(|alias| ev.attributes.get(*alias))
            {
                resp_bodies.push(crate::models::decode_stored_text(body).to_owned());
            }
        }
        self.http_response_headers = resp_headers.or_else(|| {
            self.attributes
                .get(canonical_events::HTTP_RESPONSE_HEADERS)
                .map(|v| crate::models::decode_stored_text(v).to_owned())
        });
        self.http_response_body = match resp_bodies.len() {
            1 => resp_bodies.into_iter().next(),
            0 => PayloadPolicy::HTTP_RESPONSE_BODY_ALIASES
                .iter()
                .find_map(|alias| self.attributes.get(*alias))
                .map(|v| crate::models::decode_stored_text(v).to_owned()),
            _ => None, // Preserve Backend UNKNOWN_OR_AMBIGUOUS detection for competing same-side bodies.
        };

        // Extract standard HTTP attributes from span attributes
        self.http_request_method = self
            .attributes
            .get("http.request.method")
            .map(|v| crate::models::decode_stored_text(v).to_owned());
        self.http_request_path = self
            .attributes
            .get("http.request.path")
            .or_else(|| self.attributes.get("http.target"))
            .or_else(|| self.attributes.get("url.path"))
            .or_else(|| self.attributes.get("http.route"))
            .map(|v| crate::models::decode_stored_text(v).to_owned());

        // Extract response status code from span attributes
        if let Some(status_code_str) = self.attributes.get("http.response.status_code") {
            self.http_response_status_code = status_code_str.parse::<i32>().ok();
        } else if let Some(status_code_str) = self.attributes.get("http.status_code") {
            self.http_response_status_code = status_code_str.parse::<i32>().ok();
        }
    }
}

struct CanonicalIngestFields {
    session_id: Option<String>,
    agent_name: Option<String>,
}

fn first_non_empty<'a>(attrs: &'a HashMap<String, String>, keys: &[&str]) -> Option<&'a str> {
    keys.iter()
        .find_map(|key| attrs.get(*key).map(|v| v.trim()).filter(|v| !v.is_empty()))
}

fn populate_if_absent(attrs: &mut HashMap<String, String>, precedence: &[&str]) {
    let Some((&target_key, candidate_keys)) = precedence.split_first() else {
        return;
    };
    if first_non_empty(attrs, &[target_key]).is_some() {
        return;
    }
    if let Some(value) = first_non_empty(attrs, candidate_keys).map(str::to_owned) {
        attrs.insert(target_key.to_string(), value);
    }
}

fn populate_int64_if_absent(attrs: &mut HashMap<String, String>, precedence: &[&str]) {
    let Some((&target_key, candidate_keys)) = precedence.split_first() else {
        return;
    };
    if let Some(existing) = first_non_empty(attrs, &[target_key]) {
        if let Ok(parsed) = existing.parse::<i64>() {
            let normalized = parsed.to_string();
            if attrs.get(target_key).map(String::as_str) != Some(normalized.as_str()) {
                attrs.insert(target_key.to_string(), normalized);
            }
        }
        return;
    }
    for key in candidate_keys {
        if let Some(parsed) = attrs
            .get(*key)
            .map(|v| v.trim())
            .filter(|v| !v.is_empty())
            .and_then(|v| v.parse::<i64>().ok())
        {
            attrs.insert(target_key.to_string(), parsed.to_string());
            return;
        }
    }
}

fn derive_canonical_observation_type(
    span_name: &str,
    attrs: &HashMap<String, String>,
) -> Option<&'static str> {
    use crate::models::attr_keys::{
        gen_ai, openinference, sp, traceloop, vercel_ai, GEN_AI_OPERATION_TO_OBS_TYPE,
        OPENINFERENCE_KIND_TO_OBS_TYPE, TRACELOOP_KIND_TO_OBS_TYPE,
    };

    if span_name.trim() == sp::HTTP_BODY_CAPTURE_SPAN_NAME {
        return Some("http_body");
    }

    if let Some(op) = first_non_empty(attrs, &[gen_ai::OPERATION_NAME]) {
        let lower = op.to_ascii_lowercase();
        if let Some((_, mapped)) = GEN_AI_OPERATION_TO_OBS_TYPE
            .iter()
            .find(|(candidate, _)| *candidate == lower)
        {
            return Some(*mapped);
        }
    }

    if let Some(kind) = first_non_empty(attrs, &[openinference::SPAN_KIND]) {
        let upper = kind.to_ascii_uppercase();
        if let Some((_, mapped)) = OPENINFERENCE_KIND_TO_OBS_TYPE
            .iter()
            .find(|(candidate, _)| *candidate == upper)
        {
            return Some(*mapped);
        }
    }

    if let Some(kind) = first_non_empty(attrs, &[traceloop::SPAN_KIND]) {
        let lower = kind.to_ascii_lowercase();
        if let Some((_, mapped)) = TRACELOOP_KIND_TO_OBS_TYPE
            .iter()
            .find(|(candidate, _)| *candidate == lower)
        {
            return Some(*mapped);
        }
    }

    if let Some(op_id) = first_non_empty(attrs, &[vercel_ai::OPERATION_ID]) {
        if op_id == vercel_ai::TOOL_CALL_OPERATION {
            return Some("tool");
        }
        if op_id.starts_with(vercel_ai::EMBED_OPERATION_PREFIX) {
            return Some("embedding");
        }
        if op_id.ends_with(vercel_ai::DO_STREAM_SUFFIX)
            || op_id.ends_with(vercel_ai::DO_GENERATE_SUFFIX)
            || vercel_ai::GENERATION_OPERATIONS.contains(&op_id)
        {
            return Some("generation");
        }
    }

    None
}

/// Populate promotion source keys only when absent so DuckLake promoted columns and
/// promoted-only `session_summary` compaction read non-`sp.*` spans.
fn canonicalize_multi_standard_llm_attributes(
    span_name: &str,
    attrs: &mut HashMap<String, String>,
    resource_attributes: &HashMap<String, String>,
) -> CanonicalIngestFields {
    use crate::models::attr_keys::{
        sp, traceloop, AGENT_NAME_PRECEDENCE, INPUT_TOKENS_PRECEDENCE, MODEL_NAME_PRECEDENCE,
        MODEL_PROVIDER_PRECEDENCE, OUTPUT_TOKENS_PRECEDENCE, SESSION_ID_PRECEDENCE,
        TOTAL_TOKENS_PRECEDENCE, USER_ID_PRECEDENCE,
    };

    let is_recording = first_non_empty(attrs, &[sp::OBSERVATION_TYPE])
        .or_else(|| first_non_empty(resource_attributes, &[sp::OBSERVATION_TYPE]))
        == Some("recording");

    let resolved_obs_type = match first_non_empty(attrs, &[sp::OBSERVATION_TYPE]) {
        Some(existing) => Some(existing.to_owned()),
        None => derive_canonical_observation_type(span_name, attrs).map(|derived| {
            attrs.insert(sp::OBSERVATION_TYPE.to_string(), derived.to_string());
            derived.to_string()
        }),
    };

    // Strict raw `session.id` extraction without pre-validation trimming (§2, P1-02).
    let session_id = if is_recording {
        [
            sp::SESSION_ID,
            sp::SESSION_ID_UNDERSCORE,
            crate::models::attr_keys::otel::SESSION_ID,
        ]
        .iter()
        .find_map(|key| attrs.get(*key).filter(|val| is_valid_session_id(val)))
        .cloned()
    } else {
        SESSION_ID_PRECEDENCE
            .iter()
            .find_map(|key| attrs.get(*key).filter(|val| is_valid_session_id(val)))
            .cloned()
    };
    if let Some(ref sid) = session_id {
        if attrs
            .get(sp::SESSION_ID)
            .is_none_or(|val| !is_valid_session_id(val))
        {
            attrs.insert(sp::SESSION_ID.to_string(), sid.clone());
        }
    }

    populate_if_absent(attrs, USER_ID_PRECEDENCE);
    populate_if_absent(attrs, MODEL_NAME_PRECEDENCE);
    populate_if_absent(attrs, MODEL_PROVIDER_PRECEDENCE);
    populate_int64_if_absent(attrs, INPUT_TOKENS_PRECEDENCE);
    populate_int64_if_absent(attrs, OUTPUT_TOKENS_PRECEDENCE);
    populate_int64_if_absent(attrs, TOTAL_TOKENS_PRECEDENCE);

    let agent_name = first_non_empty(attrs, AGENT_NAME_PRECEDENCE)
        .or_else(|| first_non_empty(resource_attributes, AGENT_NAME_PRECEDENCE))
        .map(str::to_owned)
        .or_else(|| {
            if resolved_obs_type.as_deref() == Some("agent") {
                first_non_empty(attrs, &[traceloop::ENTITY_NAME]).map(str::to_owned)
            } else {
                None
            }
        });

    CanonicalIngestFields {
        session_id,
        agent_name,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpanValidationError(pub String);

impl std::fmt::Display for SpanValidationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for SpanValidationError {}

/// Validate raw `session.id` against the frozen §2 cross-repo syntax WITHOUT trimming:
/// exact `1..=128` bytes, every byte in printable non-whitespace ASCII `0x21..=0x7E`.
pub fn is_valid_session_id(raw: &str) -> bool {
    use crate::payload_policy::{
        SESSION_ID_ASCII_MAX, SESSION_ID_ASCII_MIN, SESSION_ID_MAX_BYTES, SESSION_ID_MIN_BYTES,
    };
    let bytes = raw.as_bytes();
    (SESSION_ID_MIN_BYTES..=SESSION_ID_MAX_BYTES).contains(&bytes.len())
        && bytes
            .iter()
            .all(|&b| (SESSION_ID_ASCII_MIN..=SESSION_ID_ASCII_MAX).contains(&b))
}

pub fn is_recording_span(span: &Span) -> bool {
    use crate::models::attr_keys::sp;
    span.attributes
        .get(sp::OBSERVATION_TYPE)
        .or_else(|| span.resource_attributes.get(sp::OBSERVATION_TYPE))
        .is_some_and(|v| v.trim() == "recording")
}

/// Unified §1.2 `isObservationVisible` predicate (fail-closed across all observation readers &
/// materializers).
///
/// A span is observation-visible iff:
/// 1. `sp.obs.mode` is absent or exact `"legacy"` (checked on both Span and Resource attributes), AND
/// 2. No replay ID is non-empty across all 6 replay ID keys (Span/Resource/promoted carrier), AND
/// 3. No replay environment equals `2` across all 4 replay env keys (Span/Resource/promoted carrier), AND
/// 4. No replay mode (`sp.mode` OR `sp_mode`, trimmed & case-insensitive) is in `{"replay", "full-replay"}`
///    across both Span and Resource attributes.
pub fn is_observation_visible_span(span: &Span) -> bool {
    use crate::payload_policy::visibility;

    // 1) sp.obs.mode must be absent or exact "legacy".
    if let Some(mode) = span.attributes.get(visibility::OBS_MODE_KEY) {
        if mode != visibility::OBS_MODE_ALLOWED_VISIBLE {
            return false;
        }
    }
    if let Some(mode) = span.resource_attributes.get(visibility::OBS_MODE_KEY) {
        if mode != visibility::OBS_MODE_ALLOWED_VISIBLE {
            return false;
        }
    }

    // 2) Replay ID keys (all 6) on Span, Resource, or promoted carrier.
    for key in visibility::REPLAY_ID_KEYS {
        if span
            .attributes
            .get(*key)
            .is_some_and(|v| !v.trim().is_empty())
            || span
                .resource_attributes
                .get(*key)
                .is_some_and(|v| !v.trim().is_empty())
        {
            return false;
        }
    }
    let promoted_replay_id = format!("{RESERVED_PROMOTED_ATTRIBUTE_PREFIX}record_replay_id");
    if span
        .attributes
        .get(&promoted_replay_id)
        .is_some_and(|v| !v.trim().is_empty())
    {
        return false;
    }

    // 3) Replay environment == 2 (all 4 keys) on Span, Resource, or promoted carrier.
    // Use numeric parsing matching SQL `TRY_CAST(trimmed AS BIGINT) = 2` (covers `"2"`, `"02"`, `"\r2\n"`).
    let is_replay_env_two = |raw: &str| raw.trim().parse::<i64>().ok() == Some(2);
    for key in visibility::REPLAY_ENVIRONMENT_KEYS {
        if span
            .attributes
            .get(*key)
            .is_some_and(|v| is_replay_env_two(v))
            || span
                .resource_attributes
                .get(*key)
                .is_some_and(|v| is_replay_env_two(v))
        {
            return false;
        }
    }
    let promoted_env = format!("{RESERVED_PROMOTED_ATTRIBUTE_PREFIX}record_environment");
    if span
        .attributes
        .get(&promoted_env)
        .is_some_and(|v| is_replay_env_two(v))
    {
        return false;
    }

    // 4) Replay mode (BOTH `sp.mode` and `sp_mode`, trimmed case-insensitive) IN ('replay', 'full-replay').
    for key in visibility::REPLAY_MODE_KEYS {
        for map in [&span.attributes, &span.resource_attributes] {
            if let Some(raw) = map.get(*key) {
                let norm = raw.trim().to_ascii_lowercase();
                if visibility::REPLAY_MODE_VALUES.contains(&norm.as_str()) {
                    return false;
                }
            }
        }
    }

    true
}

fn recording_span_session_id(span: &Span) -> Option<String> {
    use crate::models::attr_keys::sp;
    [sp::SESSION_ID, "sp_session_id", "session.id"]
        .into_iter()
        .find_map(|key| {
            span.attributes
                .get(key)
                .filter(|val| is_valid_session_id(val))
        })
        .cloned()
}

fn strip_invalid_session_aliases(attrs: &mut std::collections::HashMap<String, String>) {
    use crate::models::attr_keys::SESSION_ID_PRECEDENCE;
    for key in SESSION_ID_PRECEDENCE {
        if attrs.get(*key).is_some_and(|val| !is_valid_session_id(val)) {
            attrs.remove(*key);
        }
    }
}

pub fn stamp_span_session(span: &mut Span, sid: &str) {
    use crate::models::attr_keys::{otel, sp};
    if sid.is_empty() {
        return;
    }
    span.session_id = sid.to_string();
    span.attributes
        .insert(sp::SESSION_ID.to_string(), sid.to_string());
    let otel_missing = span
        .attributes
        .get(otel::SESSION_ID)
        .is_none_or(|v| v.trim().is_empty());
    if otel_missing {
        span.attributes
            .insert(otel::SESSION_ID.to_string(), sid.to_string());
    }
}

fn percent_decode_strict(raw: &str) -> Option<String> {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return None;
            }
            let hi = (bytes[i + 1] as char).to_digit(16)?;
            let lo = (bytes[i + 2] as char).to_digit(16)?;
            out.push(((hi << 4) | lo) as u8);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

fn parse_baggage_header_pair(header: &str) -> (Option<String>, Option<String>) {
    let mut fallback: Option<String> = None;
    for member in header.split(',') {
        let kv_part = member.split(';').next().unwrap_or("");
        let Some((raw_k, raw_v)) = kv_part.split_once('=') else {
            continue;
        };
        let key = raw_k.trim();
        if key != "sp.session.id" && key != "session.id" {
            continue;
        }
        let Some(decoded) = percent_decode_strict(raw_v) else {
            continue;
        };
        if !is_valid_session_id(&decoded) {
            continue;
        }
        let sid = decoded;
        if key == "sp.session.id" {
            return (Some(sid), fallback);
        }
        if fallback.is_none() {
            fallback = Some(sid);
        }
    }
    (None, fallback)
}

pub fn extract_baggage_from_headers<'a, I>(headers: I) -> Option<String>
where
    I: IntoIterator<Item = &'a str>,
{
    let mut fallback: Option<String> = None;
    for header in headers {
        let (preferred, candidate_fallback) = parse_baggage_header_pair(header);
        if preferred.is_some() {
            return preferred;
        }
        if fallback.is_none() {
            fallback = candidate_fallback;
        }
    }
    fallback
}

fn extract_baggage_from_raw_value(raw: &str) -> (Option<String>, Option<String>) {
    let stripped = crate::models::decode_stored_text(raw);
    if stripped.trim_start().starts_with('[') {
        if let Ok(items) = serde_json::from_str::<Vec<String>>(stripped) {
            let mut fallback: Option<String> = None;
            for item in items {
                let (preferred, candidate_fallback) = parse_baggage_header_pair(&item);
                if preferred.is_some() {
                    return (preferred, fallback);
                }
                if fallback.is_none() {
                    fallback = candidate_fallback;
                }
            }
            return (None, fallback);
        }
    }
    parse_baggage_header_pair(stripped)
}

fn extract_baggage_from_map(attrs: &HashMap<String, String>) -> Option<String> {
    let mut fallback: Option<String> = None;
    for key in ["http.request.header.baggage", "http.request.header.Baggage"] {
        if let Some(raw) = attrs.get(key) {
            let (preferred, candidate_fallback) = extract_baggage_from_raw_value(raw);
            if preferred.is_some() {
                return preferred;
            }
            if fallback.is_none() {
                fallback = candidate_fallback;
            }
        }
    }
    if let Some(raw_headers) = attrs.get("http.request.headers") {
        let stripped = crate::models::decode_stored_text(raw_headers);
        if let Ok(obj) = serde_json::from_str::<HashMap<String, serde_json::Value>>(stripped) {
            for (k, v) in obj {
                if !k.eq_ignore_ascii_case("baggage") {
                    continue;
                }
                match v {
                    serde_json::Value::String(s) => {
                        let (preferred, candidate_fallback) = parse_baggage_header_pair(&s);
                        if preferred.is_some() {
                            return preferred;
                        }
                        if fallback.is_none() {
                            fallback = candidate_fallback;
                        }
                    }
                    serde_json::Value::Array(items) => {
                        for item in items.into_iter().filter_map(|v| match v {
                            serde_json::Value::String(s) => Some(s),
                            _ => None,
                        }) {
                            let (preferred, candidate_fallback) = parse_baggage_header_pair(&item);
                            if preferred.is_some() {
                                return preferred;
                            }
                            if fallback.is_none() {
                                fallback = candidate_fallback;
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
    }
    fallback
}

fn extract_baggage_from_span(span: &Span) -> Option<String> {
    if let Some(sid) = extract_baggage_from_map(&span.attributes) {
        return Some(sid);
    }
    for event in &span.events {
        if event.name == "http.request" {
            if let Some(sid) = extract_baggage_from_map(&event.attributes) {
                return Some(sid);
            }
        }
    }
    None
}

pub fn validate_and_normalize_ingest_batch(spans: &mut [Span]) -> Result<(), SpanValidationError> {
    validate_and_normalize_ingest_batch_with_baggage(spans, &[])
}

pub fn validate_and_normalize_ingest_batch_with_baggage(
    spans: &mut [Span],
    request_baggage: &[String],
) -> Result<(), SpanValidationError> {
    use crate::models::attr_keys::{sp, SESSION_ID_PRECEDENCE};

    let header_baggage = extract_baggage_from_headers(request_baggage.iter().map(String::as_str));

    for span in spans.iter() {
        if !is_recording_span(span) {
            continue;
        }
        if recording_span_session_id(span).is_none() {
            return Err(SpanValidationError(
                "recording requires a valid span-level session.id".to_string(),
            ));
        }
    }

    for span in spans.iter_mut() {
        if is_recording_span(span) {
            let sid = recording_span_session_id(span);
            strip_invalid_session_aliases(&mut span.attributes);
            strip_invalid_session_aliases(&mut span.resource_attributes);
            if let Some(sid) = sid {
                span.session_id = sid.clone();
                span.attributes.insert(sp::SESSION_ID.to_string(), sid);
            }
            continue;
        }

        let resolved = SESSION_ID_PRECEDENCE
            .iter()
            .find_map(|key| {
                span.attributes
                    .get(*key)
                    .filter(|val| is_valid_session_id(val))
            })
            .or_else(|| {
                SESSION_ID_PRECEDENCE.iter().find_map(|key| {
                    span.resource_attributes
                        .get(*key)
                        .filter(|val| is_valid_session_id(val))
                })
            })
            .cloned();

        strip_invalid_session_aliases(&mut span.attributes);
        strip_invalid_session_aliases(&mut span.resource_attributes);

        let resolved = resolved
            .or_else(|| extract_baggage_from_span(span))
            .or_else(|| header_baggage.clone());

        if let Some(sid) = resolved {
            stamp_span_session(span, &sid);
        } else {
            span.session_id.clear();
            span.attributes.remove(sp::SESSION_ID);
        }
    }

    Ok(())
}

/// Tempo and Grafana 11.2 compare span kind with `server`, `client`, `internal`,
/// `producer`, `consumer`, and `unspecified`. Stored OTLP values (`Server`,
/// `SPAN_KIND_SERVER`) collapse to those words.
pub fn canonical_tempo_kind_value(value: &str) -> Option<String> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return None;
    }
    let upper = trimmed.to_ascii_uppercase();
    let bare = upper.strip_prefix("SPAN_KIND_").unwrap_or(upper.as_str());
    Some(match bare {
        "SERVER" | "CLIENT" | "INTERNAL" | "PRODUCER" | "CONSUMER" | "UNSPECIFIED" => {
            bare.to_ascii_lowercase()
        }
        _ => trimmed.to_string(),
    })
}

/// Tempo and Grafana 11.2 compare status with `error`, `ok`, and `unset`.
pub fn canonical_tempo_status_value(value: &str) -> Option<String> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return None;
    }
    let upper = trimmed.to_ascii_uppercase();
    let bare = upper.strip_prefix("STATUS_CODE_").unwrap_or(upper.as_str());
    Some(match bare {
        "ERROR" | "2" => "error".to_string(),
        "OK" | "1" => "ok".to_string(),
        "UNSET" | "0" => "unset".to_string(),
        _ => trimmed.to_ascii_lowercase(),
    })
}

#[cfg(test)]
mod tests {
    use super::{encode_instrumentation_scope, encode_links, Span, SpanEvent};
    use opentelemetry_proto::tonic::common::v1::{AnyValue, InstrumentationScope, KeyValue};
    use opentelemetry_proto::tonic::trace::v1::span::Link;
    use std::collections::HashMap;

    fn base_span() -> Span {
        Span {
            session_id: "s".to_string(),
            trace_id: "t".to_string(),
            span_id: "sp".to_string(),
            parent_span_id: None,
            app_id: "app".to_string(),
            organization_id: None,
            workspace_id: None,
            agent_id: None,
            agent_name: None,
            message_type: "msg".to_string(),
            span_kind: None,
            timestamp: chrono::Utc::now(),
            end_timestamp: None,
            attributes: HashMap::new(),
            resource_attributes: HashMap::new(),
            events: Vec::new(),
            status_code: None,
            status_message: None,
            http_request_method: None,
            http_request_path: None,
            http_request_headers: None,
            http_request_body: None,
            http_response_status_code: None,
            http_response_headers: None,
            http_response_body: None,
            ingest_provenance: crate::payload_policy::IngestProvenance::Observation,
        }
    }

    #[test]
    fn from_otlp_prefers_span_sp_app_id_over_service_name() {
        use opentelemetry_proto::tonic::common::v1::any_value;
        use opentelemetry_proto::tonic::trace::v1::Span as OtlpSpan;

        let mut resource = HashMap::new();
        resource.insert("service.name".to_string(), "demo-ota".to_string());

        let otlp = OtlpSpan {
            trace_id: vec![1; 16],
            span_id: vec![2; 8],
            start_time_unix_nano: 1_000_000_000,
            end_time_unix_nano: 2_000_000_000,
            attributes: vec![KeyValue {
                key: "sp_app_id".into(),
                value: Some(AnyValue {
                    value: Some(any_value::Value::StringValue("travel-ota".into())),
                }),
            }],
            ..Default::default()
        };

        let span = Span::from_otlp(otlp, &resource).expect("from_otlp");
        assert_eq!(span.app_id, "travel-ota");
    }

    #[test]
    fn from_otlp_prefers_resource_sp_app_id_over_service_name() {
        use opentelemetry_proto::tonic::trace::v1::Span as OtlpSpan;

        let mut resource = HashMap::new();
        resource.insert("service.name".to_string(), "demo-ota".to_string());
        resource.insert("sp.app.id".to_string(), "travel-ota".to_string());

        let otlp = OtlpSpan {
            trace_id: vec![1; 16],
            span_id: vec![2; 8],
            start_time_unix_nano: 1_000_000_000,
            end_time_unix_nano: 2_000_000_000,
            ..Default::default()
        };

        let span = Span::from_otlp(otlp, &resource).expect("from_otlp");
        assert_eq!(span.app_id, "travel-ota");
    }

    #[test]
    fn from_otlp_uses_resource_underscore_sp_app_id() {
        use opentelemetry_proto::tonic::trace::v1::Span as OtlpSpan;

        let mut resource = HashMap::new();
        resource.insert("sp_app_id".to_string(), "travel-ota".to_string());
        resource.insert("service.name".to_string(), "demo-ota".to_string());

        let otlp = OtlpSpan {
            trace_id: vec![1; 16],
            span_id: vec![2; 8],
            start_time_unix_nano: 1_000_000_000,
            end_time_unix_nano: 2_000_000_000,
            ..Default::default()
        };
        assert_eq!(
            Span::from_otlp(otlp, &resource).expect("from_otlp").app_id,
            "travel-ota"
        );
    }

    #[test]
    fn from_otlp_uses_span_dotted_sp_app_id() {
        use opentelemetry_proto::tonic::common::v1::any_value;
        use opentelemetry_proto::tonic::trace::v1::Span as OtlpSpan;

        let mut resource = HashMap::new();
        resource.insert("service.name".to_string(), "demo-ota".to_string());

        let otlp = OtlpSpan {
            trace_id: vec![1; 16],
            span_id: vec![2; 8],
            start_time_unix_nano: 1_000_000_000,
            end_time_unix_nano: 2_000_000_000,
            attributes: vec![KeyValue {
                key: "sp.app.id".into(),
                value: Some(AnyValue {
                    value: Some(any_value::Value::StringValue("travel-ota".into())),
                }),
            }],
            ..Default::default()
        };
        assert_eq!(
            Span::from_otlp(otlp, &resource).expect("from_otlp").app_id,
            "travel-ota"
        );
    }

    #[test]
    fn from_otlp_uses_gen_ai_conversation_id_as_session() {
        use opentelemetry_proto::tonic::common::v1::any_value;
        use opentelemetry_proto::tonic::trace::v1::Span as OtlpSpan;

        let resource = HashMap::new();
        let otlp = OtlpSpan {
            trace_id: vec![9; 16],
            span_id: vec![2; 8],
            start_time_unix_nano: 1_000_000_000,
            end_time_unix_nano: 2_000_000_000,
            attributes: vec![KeyValue {
                key: "gen_ai.conversation.id".into(),
                value: Some(AnyValue {
                    value: Some(any_value::Value::StringValue("conv-only".into())),
                }),
            }],
            ..Default::default()
        };
        assert_eq!(
            Span::from_otlp(otlp, &resource)
                .expect("from_otlp")
                .session_id,
            "conv-only"
        );
    }

    #[test]
    fn from_otlp_normalizes_otel_session_id() {
        use opentelemetry_proto::tonic::common::v1::any_value;
        use opentelemetry_proto::tonic::trace::v1::Span as OtlpSpan;

        let resource = HashMap::new();
        let otlp = OtlpSpan {
            trace_id: vec![8; 16],
            span_id: vec![3; 8],
            start_time_unix_nano: 1_000_000_000,
            end_time_unix_nano: 2_000_000_000,
            attributes: vec![KeyValue {
                key: "session.id".into(),
                value: Some(AnyValue {
                    value: Some(any_value::Value::StringValue("browser-session".into())),
                }),
            }],
            ..Default::default()
        };

        assert_eq!(
            Span::from_otlp(otlp, &resource)
                .expect("from_otlp")
                .session_id,
            "browser-session"
        );
    }

    #[test]
    fn from_otlp_falls_back_to_service_name() {
        use opentelemetry_proto::tonic::trace::v1::Span as OtlpSpan;

        let mut resource = HashMap::new();
        resource.insert("service.name".to_string(), "demo-ota".to_string());

        let otlp = OtlpSpan {
            trace_id: vec![1; 16],
            span_id: vec![2; 8],
            start_time_unix_nano: 1_000_000_000,
            end_time_unix_nano: 2_000_000_000,
            ..Default::default()
        };
        assert_eq!(
            Span::from_otlp(otlp, &resource).expect("from_otlp").app_id,
            "demo-ota"
        );
    }

    #[test]
    fn from_otlp_resource_sp_app_id_wins_over_span() {
        use opentelemetry_proto::tonic::common::v1::any_value;
        use opentelemetry_proto::tonic::trace::v1::Span as OtlpSpan;

        let mut resource = HashMap::new();
        resource.insert("sp.app.id".to_string(), "from-resource".to_string());

        let otlp = OtlpSpan {
            trace_id: vec![1; 16],
            span_id: vec![2; 8],
            start_time_unix_nano: 1_000_000_000,
            end_time_unix_nano: 2_000_000_000,
            attributes: vec![KeyValue {
                key: "sp_app_id".into(),
                value: Some(AnyValue {
                    value: Some(any_value::Value::StringValue("from-span".into())),
                }),
            }],
            ..Default::default()
        };
        assert_eq!(
            Span::from_otlp(otlp, &resource).expect("from_otlp").app_id,
            "from-resource"
        );
    }

    #[test]
    fn from_otlp_maps_legacy_app_id_when_service_name_missing() {
        use opentelemetry_proto::tonic::common::v1::any_value;
        use opentelemetry_proto::tonic::trace::v1::Span as OtlpSpan;

        let otlp = OtlpSpan {
            trace_id: vec![1; 16],
            span_id: vec![2; 8],
            start_time_unix_nano: 1_000_000_000,
            end_time_unix_nano: 2_000_000_000,
            attributes: vec![KeyValue {
                key: "appId".into(),
                value: Some(AnyValue {
                    value: Some(any_value::Value::StringValue("legacy-orders".into())),
                }),
            }],
            ..Default::default()
        };
        let span = Span::from_otlp(otlp, &HashMap::new()).expect("from_otlp");
        assert_eq!(span.app_id, "legacy-orders");
    }

    #[test]
    fn from_otlp_extracts_agent_name_from_attributes_and_resource_attributes() {
        use opentelemetry_proto::tonic::common::v1::any_value;
        use opentelemetry_proto::tonic::trace::v1::Span as OtlpSpan;

        let mut resource = HashMap::new();
        resource.insert("service.name".to_string(), "travel-ota".to_string());
        resource.insert("agent.name".to_string(), "resource-agent".to_string());

        let span_from_res = Span::from_otlp(
            OtlpSpan {
                trace_id: vec![1; 16],
                span_id: vec![2; 8],
                start_time_unix_nano: 1_000_000_000,
                end_time_unix_nano: 2_000_000_000,
                ..Default::default()
            },
            &resource,
        )
        .expect("from_otlp");
        assert_eq!(span_from_res.agent_name.as_deref(), Some("resource-agent"));
        assert_eq!(span_from_res.app_id, "travel-ota");

        let span_prefers_otel_agent_name = Span::from_otlp(
            OtlpSpan {
                trace_id: vec![1; 16],
                span_id: vec![3; 8],
                start_time_unix_nano: 1_000_000_000,
                end_time_unix_nano: 2_000_000_000,
                attributes: vec![
                    KeyValue {
                        key: "sp.agent.name".into(),
                        value: Some(AnyValue {
                            value: Some(any_value::Value::StringValue("legacy-sp-agent".into())),
                        }),
                    },
                    KeyValue {
                        key: "gen_ai.agent.name".into(),
                        value: Some(AnyValue {
                            value: Some(any_value::Value::StringValue("genai-agent".into())),
                        }),
                    },
                    KeyValue {
                        key: "agent.name".into(),
                        value: Some(AnyValue {
                            value: Some(any_value::Value::StringValue("span-agent".into())),
                        }),
                    },
                ],
                ..Default::default()
            },
            &HashMap::new(),
        )
        .expect("from_otlp");
        assert_eq!(
            span_prefers_otel_agent_name.agent_name.as_deref(),
            Some("span-agent")
        );
    }

    #[test]
    fn otlp_scope_and_link_carriers_keep_key_value_shape() {
        let scope = InstrumentationScope {
            name: "otel-rust".into(),
            version: "1.0".into(),
            attributes: vec![KeyValue {
                key: "scope.attr".into(),
                value: Some(AnyValue {
                    value: Some(
                        opentelemetry_proto::tonic::common::v1::any_value::Value::StringValue(
                            "yes".into(),
                        ),
                    ),
                }),
            }],
            dropped_attributes_count: 0,
        };
        let scope_json: serde_json::Value =
            serde_json::from_str(&encode_instrumentation_scope(&scope)).unwrap();
        assert_eq!(scope_json["attributes"][0]["key"], "scope.attr");

        let links_json: serde_json::Value = serde_json::from_str(&encode_links(&[Link {
            trace_id: vec![1, 2],
            span_id: vec![3, 4],
            trace_state: "vendor=value".into(),
            attributes: vec![],
            dropped_attributes_count: 0,
            flags: 1,
        }]))
        .unwrap();
        assert_eq!(links_json[0]["traceState"], "vendor=value");
        assert!(links_json[0]["attributes"].is_array());
    }

    #[test]
    fn extract_http_data_falls_back_to_attributes_for_headers_and_bodies() {
        let mut span = base_span();
        span.attributes.insert(
            "http.request.headers".to_string(),
            "{\"x-a\":\"1\"}".to_string(),
        );
        span.attributes
            .insert("http.request.body".to_string(), "{\"in\":true}".to_string());
        span.attributes.insert(
            "http.response.headers".to_string(),
            "{\"content-type\":\"application/json\"}".to_string(),
        );
        span.attributes.insert(
            "http.response.body".to_string(),
            "{\"ok\":true}".to_string(),
        );

        span.extract_http_data_from_events();

        assert_eq!(
            span.http_request_headers.as_deref(),
            Some("{\"x-a\":\"1\"}")
        );
        assert_eq!(span.http_request_body.as_deref(), Some("{\"in\":true}"));
        assert_eq!(
            span.http_response_headers.as_deref(),
            Some("{\"content-type\":\"application/json\"}")
        );
        assert_eq!(span.http_response_body.as_deref(), Some("{\"ok\":true}"));
    }

    #[test]
    fn extract_http_data_prefers_event_values_over_attribute_fallback() {
        let mut span = base_span();
        span.attributes.insert(
            "http.request.body".to_string(),
            "from-attribute".to_string(),
        );
        span.attributes.insert(
            "http.response.body".to_string(),
            "from-attribute".to_string(),
        );

        let mut request_attrs = HashMap::new();
        request_attrs.insert("http.request.body".to_string(), "from-event".to_string());
        let mut response_attrs = HashMap::new();
        response_attrs.insert("http.response.body".to_string(), "from-event".to_string());
        span.events = vec![
            SpanEvent {
                name: "http.request".to_string(),
                timestamp: chrono::Utc::now(),
                attributes: request_attrs,
            },
            SpanEvent {
                name: "http.response".to_string(),
                timestamp: chrono::Utc::now(),
                attributes: response_attrs,
            },
        ];

        span.extract_http_data_from_events();

        assert_eq!(span.http_request_body.as_deref(), Some("from-event"));
        assert_eq!(span.http_response_body.as_deref(), Some("from-event"));
    }

    #[test]
    fn extract_http_data_accepts_obi_body_content_on_span_attributes() {
        let mut span = base_span();
        span.attributes.insert(
            "http.request.body.content".to_string(),
            "{\"obi-req\":true}".to_string(),
        );
        span.attributes.insert(
            "http.response.body.content".to_string(),
            "{\"obi-res\":1}".to_string(),
        );

        span.extract_http_data_from_events();

        assert_eq!(
            span.http_request_body.as_deref(),
            Some("{\"obi-req\":true}")
        );
        assert_eq!(span.http_response_body.as_deref(), Some("{\"obi-res\":1}"));
    }

    #[test]
    fn extract_http_data_accepts_obi_body_content_on_http_events() {
        let mut span = base_span();
        let mut request_attrs = HashMap::new();
        request_attrs.insert(
            "http.request.body.content".to_string(),
            "{\"from-obi-req\":true}".to_string(),
        );
        let mut response_attrs = HashMap::new();
        response_attrs.insert(
            "http.response.body.content".to_string(),
            "{\"from-obi-res\":2}".to_string(),
        );
        span.events = vec![
            SpanEvent {
                name: "http.request".to_string(),
                timestamp: chrono::Utc::now(),
                attributes: request_attrs,
            },
            SpanEvent {
                name: "http.response".to_string(),
                timestamp: chrono::Utc::now(),
                attributes: response_attrs,
            },
        ];

        span.extract_http_data_from_events();

        assert_eq!(
            span.http_request_body.as_deref(),
            Some("{\"from-obi-req\":true}")
        );
        assert_eq!(
            span.http_response_body.as_deref(),
            Some("{\"from-obi-res\":2}")
        );
    }

    #[test]
    fn extract_http_data_prefers_legacy_body_keys_when_both_conventions_present() {
        let mut span = base_span();
        span.attributes
            .insert("http.request.body".to_string(), "legacy-req".to_string());
        span.attributes.insert(
            "http.request.body.content".to_string(),
            "obi-req".to_string(),
        );
        span.attributes
            .insert("http.response.body".to_string(), "legacy-res".to_string());
        span.attributes.insert(
            "http.response.body.content".to_string(),
            "obi-res".to_string(),
        );

        span.extract_http_data_from_events();

        assert_eq!(span.http_request_body.as_deref(), Some("legacy-req"));
        assert_eq!(span.http_response_body.as_deref(), Some("legacy-res"));

        let mut span2 = base_span();
        let mut request_attrs = HashMap::new();
        request_attrs.insert("http.request.body".to_string(), "legacy-req-ev".to_string());
        request_attrs.insert(
            "http.request.body.content".to_string(),
            "obi-req-ev".to_string(),
        );
        let mut response_attrs = HashMap::new();
        response_attrs.insert(
            "http.response.body".to_string(),
            "legacy-res-ev".to_string(),
        );
        response_attrs.insert(
            "http.response.body.content".to_string(),
            "obi-res-ev".to_string(),
        );
        span2.events = vec![
            SpanEvent {
                name: "http.request".to_string(),
                timestamp: chrono::Utc::now(),
                attributes: request_attrs,
            },
            SpanEvent {
                name: "http.response".to_string(),
                timestamp: chrono::Utc::now(),
                attributes: response_attrs,
            },
        ];

        span2.extract_http_data_from_events();

        assert_eq!(span2.http_request_body.as_deref(), Some("legacy-req-ev"));
        assert_eq!(span2.http_response_body.as_deref(), Some("legacy-res-ev"));
    }

    fn str_kv(key: &str, value: &str) -> KeyValue {
        use opentelemetry_proto::tonic::common::v1::any_value;
        KeyValue {
            key: key.to_string(),
            value: Some(AnyValue {
                value: Some(any_value::Value::StringValue(value.to_string())),
            }),
        }
    }

    fn i64_kv(key: &str, value: i64) -> KeyValue {
        use opentelemetry_proto::tonic::common::v1::any_value;
        KeyValue {
            key: key.to_string(),
            value: Some(AnyValue {
                value: Some(any_value::Value::IntValue(value)),
            }),
        }
    }

    fn otlp_span_with_attrs(
        name: &str,
        attributes: Vec<KeyValue>,
    ) -> opentelemetry_proto::tonic::trace::v1::Span {
        opentelemetry_proto::tonic::trace::v1::Span {
            trace_id: vec![0xaa; 16],
            span_id: vec![0xbb; 8],
            name: name.to_string(),
            start_time_unix_nano: 1_721_349_720_000_000_000,
            end_time_unix_nano: 1_721_349_721_000_000_000,
            attributes,
            ..Default::default()
        }
    }

    #[test]
    fn from_otlp_canonicalizes_otel_genai_conventions() {
        let resource = HashMap::new();
        for (op, expected) in [
            ("chat", "generation"),
            ("generate_content", "generation"),
            ("text_completion", "generation"),
            ("embeddings", "embedding"),
            ("execute_tool", "tool"),
            ("invoke_agent", "agent"),
            ("create_agent", "agent"),
            ("invoke_workflow", "agent"),
        ] {
            let span = Span::from_otlp(
                otlp_span_with_attrs(op, vec![str_kv("gen_ai.operation.name", op)]),
                &resource,
            )
            .expect("from_otlp");
            assert_eq!(
                span.attributes
                    .get("sp.observation.type")
                    .map(String::as_str),
                Some(expected),
                "op={op}"
            );
        }

        let span = Span::from_otlp(
            otlp_span_with_attrs(
                "chat gemini-2.5-flash",
                vec![
                    str_kv("gen_ai.operation.name", "chat"),
                    str_kv("gen_ai.conversation.id", "ses_otel_1"),
                    str_kv("user.id", "usr_otel_9"),
                    str_kv("gen_ai.response.model", "gemini-2.5-flash-001"),
                    str_kv("gen_ai.system", "gcp.vertex.agent"),
                    i64_kv("gen_ai.usage.prompt_tokens", 120),
                    i64_kv("gen_ai.usage.completion_tokens", 35),
                ],
            ),
            &resource,
        )
        .expect("from_otlp");

        assert_eq!(span.session_id, "ses_otel_1");
        assert_eq!(
            span.attributes.get("sp.session.id").map(String::as_str),
            Some("ses_otel_1")
        );
        assert_eq!(
            span.attributes.get("sp.user.id").map(String::as_str),
            Some("usr_otel_9")
        );
        assert_eq!(
            span.attributes
                .get("gen_ai.request.model")
                .map(String::as_str),
            Some("gemini-2.5-flash-001")
        );
        assert_eq!(
            span.attributes
                .get("gen_ai.provider.name")
                .map(String::as_str),
            Some("gcp.vertex.agent")
        );
        assert_eq!(
            span.attributes
                .get("gen_ai.usage.input_tokens")
                .map(String::as_str),
            Some("120")
        );
        assert_eq!(
            span.attributes
                .get("gen_ai.usage.output_tokens")
                .map(String::as_str),
            Some("35")
        );
    }

    #[test]
    fn from_otlp_canonicalizes_openinference_conventions() {
        let resource = HashMap::new();
        for (kind, expected) in [
            ("LLM", "generation"),
            ("llm", "generation"),
            ("EMBEDDING", "embedding"),
            ("Tool", "tool"),
            ("AGENT", "agent"),
            ("chain", "chain"),
            ("RETRIEVER", "retriever"),
            ("Reranker", "retriever"),
            ("GUARDRAIL", "guardrail"),
            ("evaluator", "evaluator"),
        ] {
            let span = Span::from_otlp(
                otlp_span_with_attrs("oi", vec![str_kv("openinference.span.kind", kind)]),
                &resource,
            )
            .expect("from_otlp");
            assert_eq!(
                span.attributes
                    .get("sp.observation.type")
                    .map(String::as_str),
                Some(expected),
                "kind={kind}"
            );
        }

        let span = Span::from_otlp(
            otlp_span_with_attrs(
                "ChatOpenAI",
                vec![
                    str_kv("openinference.span.kind", "LLM"),
                    str_kv("enduser.id", "oi_user_1"),
                    str_kv("llm.model_name", "claude-sonnet-4"),
                    str_kv("llm.provider", "anthropic"),
                    i64_kv("llm.token_count.prompt", 400),
                    i64_kv("llm.token_count.completion", 80),
                    i64_kv("llm.token_count.total", 510),
                ],
            ),
            &resource,
        )
        .expect("from_otlp");

        assert_eq!(
            span.attributes.get("sp.user.id").map(String::as_str),
            Some("oi_user_1")
        );
        assert_eq!(
            span.attributes
                .get("gen_ai.request.model")
                .map(String::as_str),
            Some("claude-sonnet-4")
        );
        assert_eq!(
            span.attributes
                .get("gen_ai.provider.name")
                .map(String::as_str),
            Some("anthropic")
        );
        assert_eq!(
            span.attributes
                .get("gen_ai.usage.input_tokens")
                .map(String::as_str),
            Some("400")
        );
        assert_eq!(
            span.attributes
                .get("gen_ai.usage.output_tokens")
                .map(String::as_str),
            Some("80")
        );
        assert_eq!(
            span.attributes
                .get("gen_ai.usage.total_tokens")
                .map(String::as_str),
            Some("510")
        );
    }

    #[test]
    fn from_otlp_canonicalizes_openllmetry_and_vercel_ai_conventions() {
        let resource = HashMap::new();
        for (kind, expected) in [
            ("agent", "agent"),
            ("TOOL", "tool"),
            ("Workflow", "chain"),
            ("task", "chain"),
        ] {
            let span = Span::from_otlp(
                otlp_span_with_attrs("tl", vec![str_kv("traceloop.span.kind", kind)]),
                &resource,
            )
            .expect("from_otlp");
            assert_eq!(
                span.attributes
                    .get("sp.observation.type")
                    .map(String::as_str),
                Some(expected),
                "traceloop kind={kind}"
            );
        }

        let tl = Span::from_otlp(
            otlp_span_with_attrs(
                "planner.agent",
                vec![
                    str_kv("traceloop.span.kind", "agent"),
                    str_kv("traceloop.association.properties.session_id", "ses_tl_7"),
                    str_kv("traceloop.association.properties.user_id", "usr_tl_7"),
                ],
            ),
            &resource,
        )
        .expect("from_otlp");
        assert_eq!(tl.session_id, "ses_tl_7");
        assert_eq!(
            tl.attributes.get("sp.session.id").map(String::as_str),
            Some("ses_tl_7")
        );
        assert_eq!(
            tl.attributes.get("sp.user.id").map(String::as_str),
            Some("usr_tl_7")
        );

        for (op_id, expected) in [
            ("ai.toolCall", "tool"),
            ("ai.embed", "embedding"),
            ("ai.embedMany.doEmbed", "embedding"),
            ("ai.streamText.doStream", "generation"),
            ("ai.generateText.doGenerate", "generation"),
            ("ai.streamText", "generation"),
            ("ai.generateText", "generation"),
            ("ai.streamObject", "generation"),
            ("ai.generateObject", "generation"),
        ] {
            let span = Span::from_otlp(
                otlp_span_with_attrs(op_id, vec![str_kv("ai.operationId", op_id)]),
                &resource,
            )
            .expect("from_otlp");
            assert_eq!(
                span.attributes
                    .get("sp.observation.type")
                    .map(String::as_str),
                Some(expected),
                "ai.operationId={op_id}"
            );
        }

        let vercel = Span::from_otlp(
            otlp_span_with_attrs(
                "ai.streamText.doStream",
                vec![
                    str_kv("ai.operationId", "ai.streamText.doStream"),
                    str_kv("ai.telemetry.metadata.sessionId", "ses_ai_3"),
                    str_kv("ai.telemetry.metadata.userId", "usr_ai_3"),
                    str_kv("ai.model.id", "gpt-4.1"),
                    str_kv("ai.model.provider", "openai.responses"),
                    i64_kv("ai.usage.inputTokens", 50),
                    i64_kv("ai.usage.outputTokens", 15),
                    i64_kv("ai.usage.totalTokens", 80),
                ],
            ),
            &resource,
        )
        .expect("from_otlp");
        assert_eq!(vercel.session_id, "ses_ai_3");
        assert_eq!(
            vercel
                .attributes
                .get("gen_ai.request.model")
                .map(String::as_str),
            Some("gpt-4.1")
        );
        assert_eq!(
            vercel
                .attributes
                .get("gen_ai.provider.name")
                .map(String::as_str),
            Some("openai.responses")
        );
        assert_eq!(
            vercel
                .attributes
                .get("gen_ai.usage.input_tokens")
                .map(String::as_str),
            Some("50")
        );
        assert_eq!(
            vercel
                .attributes
                .get("gen_ai.usage.output_tokens")
                .map(String::as_str),
            Some("15")
        );
        assert_eq!(
            vercel
                .attributes
                .get("gen_ai.usage.total_tokens")
                .map(String::as_str),
            Some("80")
        );
    }

    #[test]
    fn from_otlp_preserves_explicit_sp_attrs_and_leaves_plain_http_unclassified() {
        let resource = HashMap::new();

        let body_capture = Span::from_otlp(
            otlp_span_with_attrs("softprobe.http.body.capture", vec![]),
            &resource,
        )
        .expect("from_otlp");
        assert_eq!(
            body_capture
                .attributes
                .get("sp.observation.type")
                .map(String::as_str),
            Some("http_body")
        );

        let preserved = Span::from_otlp(
            otlp_span_with_attrs(
                "custom-span",
                vec![
                    str_kv("sp.observation.type", "recording"),
                    str_kv("gen_ai.operation.name", "chat"),
                    str_kv("sp.user.id", "explicit-user"),
                    str_kv("user.id", "other-user"),
                    str_kv("gen_ai.request.model", "explicit-model"),
                    str_kv("llm.model_name", "other-model"),
                    i64_kv("gen_ai.usage.input_tokens", 10),
                    i64_kv("llm.token_count.prompt", 999),
                ],
            ),
            &resource,
        )
        .expect("from_otlp");
        assert_eq!(
            preserved
                .attributes
                .get("sp.observation.type")
                .map(String::as_str),
            Some("recording")
        );
        assert_eq!(
            preserved.attributes.get("sp.user.id").map(String::as_str),
            Some("explicit-user")
        );
        assert_eq!(
            preserved
                .attributes
                .get("gen_ai.request.model")
                .map(String::as_str),
            Some("explicit-model")
        );
        assert_eq!(
            preserved
                .attributes
                .get("gen_ai.usage.input_tokens")
                .map(String::as_str),
            Some("10")
        );

        let plain_http = Span::from_otlp(
            otlp_span_with_attrs(
                "GET /api/flights",
                vec![str_kv("http.request.method", "GET")],
            ),
            &resource,
        )
        .expect("from_otlp");
        assert!(
            !plain_http.attributes.contains_key("sp.observation.type"),
            "ordinary HTTP spans must not be tagged with sp.observation.type at ingest"
        );
        assert_eq!(plain_http.session_id, "");
        assert!(
            !plain_http.attributes.contains_key("sp.session.id"),
            "missing session.id must not synthesize sp.session.id"
        );
    }

    #[test]
    fn from_otlp_validates_and_trims_int64_vendor_token_strings() {
        let resource = HashMap::new();

        let trimmed = Span::from_otlp(
            otlp_span_with_attrs(
                "ai.streamText.doStream",
                vec![
                    str_kv("ai.operationId", "ai.streamText.doStream"),
                    str_kv("ai.usage.promptTokens", " 120 "),
                    str_kv("ai.usage.completionTokens", " 35\n"),
                    str_kv("ai.usage.totalTokens", "\t155 "),
                ],
            ),
            &resource,
        )
        .expect("from_otlp trimmed");
        assert_eq!(
            trimmed
                .attributes
                .get("gen_ai.usage.input_tokens")
                .map(String::as_str),
            Some("120")
        );
        assert_eq!(
            trimmed
                .attributes
                .get("gen_ai.usage.output_tokens")
                .map(String::as_str),
            Some("35")
        );
        assert_eq!(
            trimmed
                .attributes
                .get("gen_ai.usage.total_tokens")
                .map(String::as_str),
            Some("155")
        );

        let invalid_vendor = Span::from_otlp(
            otlp_span_with_attrs(
                "ai.streamText.doStream",
                vec![
                    str_kv("ai.operationId", "ai.streamText.doStream"),
                    str_kv("ai.usage.promptTokens", "120.5"),
                    str_kv("llm.token_count.completion", "unknown"),
                    str_kv("ai.usage.totalTokens", "NaN"),
                ],
            ),
            &resource,
        )
        .expect("from_otlp invalid vendor");
        assert!(!invalid_vendor
            .attributes
            .contains_key("gen_ai.usage.input_tokens"));
        assert!(!invalid_vendor
            .attributes
            .contains_key("gen_ai.usage.output_tokens"));
        assert!(!invalid_vendor
            .attributes
            .contains_key("gen_ai.usage.total_tokens"));
        assert_eq!(
            invalid_vendor
                .attributes
                .get("ai.usage.promptTokens")
                .map(String::as_str),
            Some("120.5")
        );
        assert_eq!(
            invalid_vendor
                .attributes
                .get("llm.token_count.completion")
                .map(String::as_str),
            Some("unknown")
        );

        let fallback = Span::from_otlp(
            otlp_span_with_attrs(
                "ai.streamText.doStream",
                vec![
                    str_kv("ai.operationId", "ai.streamText.doStream"),
                    str_kv("ai.usage.inputTokens", "120.5"),
                    str_kv("ai.usage.promptTokens", " 95 "),
                ],
            ),
            &resource,
        )
        .expect("from_otlp fallback");
        assert_eq!(
            fallback
                .attributes
                .get("gen_ai.usage.input_tokens")
                .map(String::as_str),
            Some("95")
        );
    }

    #[test]
    fn ingest_batch_normalizes_sessions_extracts_baggage_and_guards_recording() {
        use super::{
            is_valid_session_id, validate_and_normalize_ingest_batch,
            validate_and_normalize_ingest_batch_with_baggage,
        };
        use chrono::Utc;

        assert!(is_valid_session_id("sess-123_ABC:ok+plus=eq"));
        assert!(!is_valid_session_id("  trimmed-ok  "));
        assert!(!is_valid_session_id(" abc "));
        assert!(!is_valid_session_id("\tabc\n"));
        assert!(!is_valid_session_id(""));
        assert!(!is_valid_session_id("   "));
        assert!(!is_valid_session_id("has space"));
        assert!(!is_valid_session_id("bad\nnewline"));
        assert!(!is_valid_session_id("non-ascii-é"));
        assert!(!is_valid_session_id(&"x".repeat(129)));

        let mut slice_baggage_span = base_span();
        slice_baggage_span.session_id.clear();
        slice_baggage_span.trace_id = "1111".to_string();
        slice_baggage_span.span_id = "02".to_string();
        slice_baggage_span.attributes.insert(
            "http.request.header.baggage".to_string(),
            format!(
                r#"{}["other=1","sp.session.id=sess%3Aslice+ok;ttl=30,session.id=fallback"]"#,
                crate::models::NESTED_JSON_PREFIX
            ),
        );

        let mut headers_baggage_span = base_span();
        headers_baggage_span.session_id.clear();
        headers_baggage_span.trace_id = "1111".to_string();
        headers_baggage_span.span_id = "03".to_string();
        headers_baggage_span.attributes.insert(
            "http.request.headers".to_string(),
            format!(
                r#"{}{{"Baggage":["foo=bar","session.id=sess-from-json;p=1"]}}"#,
                crate::models::NESTED_JSON_PREFIX
            ),
        );

        let mut event_baggage_span = base_span();
        event_baggage_span.session_id.clear();
        event_baggage_span.trace_id = "1111".to_string();
        event_baggage_span.span_id = "04".to_string();
        event_baggage_span.events.push(SpanEvent {
            name: "http.request".to_string(),
            timestamp: Utc::now(),
            attributes: HashMap::from([(
                "http.request.header.Baggage".to_string(),
                "sp.session.id=sess-from-event".to_string(),
            )]),
        });

        let mut invalid_attr_with_sibling_none = base_span();
        invalid_attr_with_sibling_none.trace_id = "2222".to_string();
        invalid_attr_with_sibling_none.span_id = "05".to_string();
        invalid_attr_with_sibling_none
            .attributes
            .insert("sp.session.id".to_string(), "bad session id".to_string());

        let mut batch = vec![
            slice_baggage_span,
            headers_baggage_span,
            event_baggage_span,
            invalid_attr_with_sibling_none,
        ];
        validate_and_normalize_ingest_batch(&mut batch).expect("ordinary batch succeeds");

        assert_eq!(batch[0].session_id, "sess:slice+ok");
        assert_eq!(
            batch[0].attributes.get("sp.session.id").map(String::as_str),
            Some("sess:slice+ok")
        );
        assert_eq!(
            batch[0].attributes.get("session.id").map(String::as_str),
            Some("sess:slice+ok")
        );
        assert_eq!(batch[1].session_id, "sess-from-json");
        assert_eq!(batch[2].session_id, "sess-from-event");
        assert_eq!(batch[3].session_id, "");
        assert!(!batch[3].attributes.contains_key("sp.session.id"));

        let mut req_fallback = base_span();
        req_fallback.session_id.clear();
        let headers = vec![
            "other=1,session.id=sess-hdr-fallback".to_string(),
            "sp.session.id=sess-hdr-primary".to_string(),
        ];
        validate_and_normalize_ingest_batch_with_baggage(
            std::slice::from_mut(&mut req_fallback),
            &headers,
        )
        .expect("header baggage");
        assert_eq!(req_fallback.session_id, "sess-hdr-primary");

        let mut bad_recording = base_span();
        bad_recording.session_id.clear();
        bad_recording
            .attributes
            .insert("sp.observation.type".to_string(), "recording".to_string());
        bad_recording
            .attributes
            .insert("gen_ai.conversation.id".to_string(), "conv-123".to_string());
        bad_recording.attributes.insert(
            "http.request.header.baggage".to_string(),
            "sp.session.id=sess-from-baggage".to_string(),
        );
        assert!(
            validate_and_normalize_ingest_batch_with_baggage(&mut [bad_recording], &headers)
                .is_err()
        );

        let mut good_recording = base_span();
        good_recording.session_id.clear();
        good_recording
            .attributes
            .insert("sp.observation.type".to_string(), "recording".to_string());
        good_recording
            .attributes
            .insert("session.id".to_string(), "sess-rec-ok".to_string());
        validate_and_normalize_ingest_batch(&mut [good_recording]).expect("valid recording");
    }
}
