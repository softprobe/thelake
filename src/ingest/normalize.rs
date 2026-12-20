//! `softprobe.telemetry.v1` 8-Step `Observation` ingest normalization (§4.1.A) and
//! lossless `AuthorizedRecording` path (§4.1.B).

use crate::models::{Span, SpanEvent};
use crate::payload_policy::{
    budgets, canonical_events, status_keys, visibility, IngestProvenance, PayloadPolicy,
    INGEST_PROVENANCE_COLUMN,
};
use opentelemetry_proto::tonic::common::v1::KeyValue;
use serde_json::{Map as JsonMap, Value as JsonValue};
use std::collections::{BTreeMap, HashMap, HashSet};

/// Truncate `value` to at most `max_bytes` on a valid UTF-8 character boundary.
/// Returns `(slice, was_truncated)`.
pub fn truncate_utf8_bytes(value: &str, max_bytes: usize) -> (&str, bool) {
    if value.len() <= max_bytes {
        return (value, false);
    }
    let mut end = max_bytes;
    while end > 0 && !value.is_char_boundary(end) {
        end -= 1;
    }
    (&value[..end], true)
}

/// Decode OTLP `KeyValue` attributes with Step 1 anti-OOM caps (`Observation` only).
///
/// Returns `(decoded_map, truncated_keys)` so Step 3 can mark `payload.truncated = "true"`
/// on any canonical Event receiving a Step-1-truncated legacy payload value.
pub fn decode_otlp_key_values_bounded(
    attrs: &[KeyValue],
    max_attrs: usize,
    max_value_bytes: usize,
) -> (HashMap<String, String>, HashSet<String>) {
    let mut out = HashMap::new();
    let mut truncated_keys = HashSet::new();
    for attr in attrs.iter().take(max_attrs) {
        if attr.key.is_empty() {
            continue;
        }
        if let Some(raw) = attr
            .value
            .as_ref()
            .and_then(crate::models::any_value_to_stored_string)
        {
            let (slice, was_truncated) = truncate_utf8_bytes(&raw, max_value_bytes);
            if was_truncated {
                truncated_keys.insert(attr.key.clone());
                out.insert(attr.key.clone(), slice.to_owned());
            } else {
                out.insert(attr.key.clone(), raw);
            }
        }
    }
    (out, truncated_keys)
}

/// Result of shrinking an HTTP headers JSON string to a byte budget.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HeaderShrinkResult {
    /// Original JSON already fit within `max_bytes` (or was already valid JSON within budget).
    Kept(String),
    /// Rebuilt valid closed JSON object fitting within `max_bytes` after dropping entries.
    Truncated(String),
    /// Remaining budget is `< 2` bytes (cannot even hold `{}`) or input is not a valid JSON object;
    /// headers must be omitted with ONLY `payload.headers.omitted_reason = "budget_exceeded"`.
    OmittedBudgetExceeded,
}

/// Shrink an HTTP headers JSON object to at most `max_bytes` bytes while guaranteeing valid closed JSON.
///
/// Per §4.1.A Step 3:
/// - If `max_bytes < 2`, returns `OmittedBudgetExceeded` (caller writes ONLY
///   `payload.headers.omitted_reason = "budget_exceeded"` and NEVER body-level `payload.omitted_reason`).
/// - Otherwise rebuilds a valid closed JSON object by greedily adding key-value pairs in sorted key
///   order while the serialized UTF-8 byte length stays `<= max_bytes`.
pub fn shrink_headers_json_to_budget(raw: &str, max_bytes: usize) -> HeaderShrinkResult {
    if max_bytes < 2 {
        return HeaderShrinkResult::OmittedBudgetExceeded;
    }
    let parsed: JsonValue = match serde_json::from_str(raw) {
        Ok(v @ JsonValue::Object(_)) => v,
        _ => {
            if raw.len() <= max_bytes {
                // Non-object string already within budget: only reject if shrinking is needed.
                return HeaderShrinkResult::Kept(raw.to_owned());
            }
            return HeaderShrinkResult::OmittedBudgetExceeded;
        }
    };
    if raw.len() <= max_bytes {
        return HeaderShrinkResult::Kept(raw.to_owned());
    }
    let JsonValue::Object(map) = parsed else {
        unreachable!();
    };
    let sorted: BTreeMap<String, JsonValue> = map.into_iter().collect();
    let mut rebuilt = JsonMap::new();
    let mut best = "{}".to_string();
    for (k, v) in sorted {
        rebuilt.insert(k.clone(), v);
        let candidate = JsonValue::Object(rebuilt.clone()).to_string();
        if candidate.len() <= max_bytes {
            best = candidate;
        } else {
            rebuilt.remove(&k);
        }
    }
    HeaderShrinkResult::Truncated(best)
}

/// Normalize a span for `IngestProvenance::AuthorizedRecording` (§4.1.B).
///
/// Skips Step 1 observation truncation, Step 3 Target/category stripping, and Step 6 observation
/// attribute stripping so Target bytes remain 100% lossless. Still enforces physical provenance
/// ownership by stripping any spoofed caller `ingest_provenance` attribute.
pub fn normalize_authorized_recording_span(span: &mut Span) {
    span.ingest_provenance = IngestProvenance::AuthorizedRecording;
    strip_spoofed_provenance_attrs(span);
    span.extract_http_data_from_events();
}

/// Normalize an `IngestProvenance::Observation` span through Steps 3, 4, and 6 (§4.1.A).
///
/// Assumes Step 1 (raw decode) and Step 2 (`session_id`/baggage resolution) have already run.
pub fn normalize_observation_span(span: &mut Span, raw_truncated_span_attrs: &HashSet<String>) {
    span.ingest_provenance = IngestProvenance::Observation;

    // Step 3a: Strip spoofed `ingest_provenance`, all 6 unauthorized legacy Target attributes,
    // and recording category discriminator keys strictly BEFORE Step 5 promotion.
    strip_spoofed_provenance_attrs(span);
    for key in PayloadPolicy::UNAUTHORIZED_TARGET_ATTRIBUTES {
        span.attributes.remove(*key);
    }
    for key in PayloadPolicy::RECORDING_CATEGORY_ATTRIBUTE_KEYS {
        span.attributes.remove(*key);
    }
    for event in &mut span.events {
        for key in PayloadPolicy::UNAUTHORIZED_TARGET_ATTRIBUTES {
            event.attributes.remove(*key);
        }
        event
            .attributes
            .retain(|k, _| !k.eq_ignore_ascii_case(INGEST_PROVENANCE_COLUMN));
    }

    // Step 3b: Evaluate span-level global suppression flags.
    let global_suppressed = span
        .attributes
        .get(status_keys::PAYLOAD_CAPTURE)
        .is_some_and(|v| PayloadPolicy::is_global_payload_suppressed_value(v));
    let headers_disabled = span
        .attributes
        .get(status_keys::PAYLOAD_HEADERS_CAPTURE)
        .is_some_and(|v| PayloadPolicy::is_headers_capture_disabled_value(v));

    // Partition incoming events into canonical protocol buckets vs non-canonical diagnostic events.
    let mut http_req_events = Vec::new();
    let mut http_resp_events = Vec::new();
    let mut db_query_events = Vec::new();
    let mut rpc_req_events = Vec::new();
    let mut rpc_resp_events = Vec::new();
    let mut mq_events = Vec::new();
    let mut non_canonical_events = Vec::new();

    for ev in std::mem::take(&mut span.events) {
        match ev.name.as_str() {
            canonical_events::HTTP_REQUEST => http_req_events.push(ev),
            canonical_events::HTTP_RESPONSE => http_resp_events.push(ev),
            canonical_events::DB_QUERY => db_query_events.push(ev),
            canonical_events::RPC_REQUEST => rpc_req_events.push(ev),
            canonical_events::RPC_RESPONSE => rpc_resp_events.push(ev),
            canonical_events::MESSAGING_MESSAGE => mq_events.push(ev),
            _ => non_canonical_events.push(ev),
        }
    }

    let req_ts = span.timestamp;
    let resp_ts = span.end_timestamp.unwrap_or(span.timestamp);

    // Step 3c: 4-way independent existence & suppression precedence + 15-key normalization.
    let mut http_req_event = merge_http_event(
        canonical_events::HTTP_REQUEST,
        req_ts,
        http_req_events,
        &span.attributes,
        raw_truncated_span_attrs,
        PayloadPolicy::HTTP_REQUEST_BODY_ALIASES,
        canonical_events::HTTP_REQUEST_BODY,
        canonical_events::HTTP_REQUEST_HEADERS,
        global_suppressed,
        headers_disabled,
    );
    let mut http_resp_event = merge_http_event(
        canonical_events::HTTP_RESPONSE,
        resp_ts,
        http_resp_events,
        &span.attributes,
        raw_truncated_span_attrs,
        PayloadPolicy::HTTP_RESPONSE_BODY_ALIASES,
        canonical_events::HTTP_RESPONSE_BODY,
        canonical_events::HTTP_RESPONSE_HEADERS,
        global_suppressed,
        headers_disabled,
    );
    let mut db_query_event = merge_single_body_event(
        canonical_events::DB_QUERY,
        req_ts,
        db_query_events,
        &span.attributes,
        raw_truncated_span_attrs,
        &[canonical_events::DB_QUERY_TEXT, "db.statement"],
        canonical_events::DB_QUERY_TEXT,
        global_suppressed,
    );
    let mut rpc_req_event = merge_single_body_event(
        canonical_events::RPC_REQUEST,
        req_ts,
        rpc_req_events,
        &span.attributes,
        raw_truncated_span_attrs,
        &[canonical_events::RPC_REQUEST_BODY],
        canonical_events::RPC_REQUEST_BODY,
        global_suppressed,
    );
    let mut rpc_resp_event = merge_single_body_event(
        canonical_events::RPC_RESPONSE,
        resp_ts,
        rpc_resp_events,
        &span.attributes,
        raw_truncated_span_attrs,
        &[canonical_events::RPC_RESPONSE_BODY],
        canonical_events::RPC_RESPONSE_BODY,
        global_suppressed,
    );

    // Step 3c (MQ): Complete-inbound mutually exclusive 3-branch MQ batch accounting.
    let (mut retained_mq_events, mq_settlement) = normalize_mq_events(
        mq_events,
        &mut span.attributes,
        raw_truncated_span_attrs,
        req_ts,
        global_suppressed,
    );

    // Step 3e (part 1): Per-attribute default cap (512 KiB) & per-HTTP-event cap (544 KiB)
    // + valid-JSON header shrinking (16 KiB).
    if let Some(ev) = http_req_event.as_mut() {
        enforce_http_event_caps(
            ev,
            canonical_events::HTTP_REQUEST_BODY,
            canonical_events::HTTP_REQUEST_HEADERS,
        );
    }
    if let Some(ev) = http_resp_event.as_mut() {
        enforce_http_event_caps(
            ev,
            canonical_events::HTTP_RESPONSE_BODY,
            canonical_events::HTTP_RESPONSE_HEADERS,
        );
    }
    if let Some(ev) = db_query_event.as_mut() {
        enforce_single_body_event_cap(ev, canonical_events::DB_QUERY_TEXT);
    }
    if let Some(ev) = rpc_req_event.as_mut() {
        enforce_single_body_event_cap(ev, canonical_events::RPC_REQUEST_BODY);
    }
    if let Some(ev) = rpc_resp_event.as_mut() {
        enforce_single_body_event_cap(ev, canonical_events::RPC_RESPONSE_BODY);
    }
    for ev in &mut retained_mq_events {
        enforce_single_body_event_cap(ev, canonical_events::MESSAGING_MESSAGE_BODY);
    }

    // Step 3e (part 2): Span aggregate observation payload budget (1,114,112 B = 2 * 544 KiB).
    let newly_omitted_retained_mq_bodies = enforce_span_aggregate_payload_budget(
        http_req_event.as_mut(),
        http_resp_event.as_mut(),
        db_query_event.as_mut(),
        rpc_req_event.as_mut(),
        rpc_resp_event.as_mut(),
        &mut retained_mq_events,
    );

    // Finalize MQ `messaging.batch.omitted_body_count` AFTER aggregate budget trimming!
    finalize_mq_batch_omitted_count(
        &mut span.attributes,
        &retained_mq_events,
        mq_settlement,
        newly_omitted_retained_mq_bodies,
    );

    // Step 4: Populate in-memory HTTP physical columns strictly from Step 3 independent resolution.
    // Explicit empty `""` stays `Some("")`; omitted or suppressed fields are `None`.
    span.http_request_body = http_req_event.as_ref().and_then(|ev| {
        ev.attributes
            .get(canonical_events::HTTP_REQUEST_BODY)
            .cloned()
    });
    span.http_request_headers = http_req_event.as_ref().and_then(|ev| {
        ev.attributes
            .get(canonical_events::HTTP_REQUEST_HEADERS)
            .cloned()
    });
    span.http_response_body = http_resp_event.as_ref().and_then(|ev| {
        ev.attributes
            .get(canonical_events::HTTP_RESPONSE_BODY)
            .cloned()
    });
    span.http_response_headers = http_resp_event.as_ref().and_then(|ev| {
        ev.attributes
            .get(canonical_events::HTTP_RESPONSE_HEADERS)
            .cloned()
    });

    // Extract standard HTTP metadata columns from span.attributes.
    span.http_request_method = span.attributes.get("http.request.method").cloned();
    span.http_request_path = span
        .attributes
        .get("http.request.path")
        .or_else(|| span.attributes.get("http.target"))
        .or_else(|| span.attributes.get("url.path"))
        .or_else(|| span.attributes.get("http.route"))
        .cloned();
    if let Some(status_code_str) = span.attributes.get("http.response.status_code") {
        span.http_response_status_code = status_code_str.parse::<i32>().ok();
    } else if let Some(status_code_str) = span.attributes.get("http.status_code") {
        span.http_response_status_code = status_code_str.parse::<i32>().ok();
    }

    // Step 3d: Reassemble canonical + non-canonical events with <= 128 cap preserving all canonical events.
    let mut canonical_list = Vec::new();
    if let Some(ev) = http_req_event {
        canonical_list.push(ev);
    }
    if let Some(ev) = http_resp_event {
        canonical_list.push(ev);
    }
    if let Some(ev) = db_query_event {
        canonical_list.push(ev);
    }
    if let Some(ev) = rpc_req_event {
        canonical_list.push(ev);
    }
    if let Some(ev) = rpc_resp_event {
        canonical_list.push(ev);
    }
    canonical_list.extend(retained_mq_events);

    let max_non_canonical = budgets::NORMALIZED_MAX_EVENTS.saturating_sub(canonical_list.len());
    if non_canonical_events.len() > max_non_canonical {
        let evicted = non_canonical_events.len() - max_non_canonical;
        non_canonical_events.truncate(max_non_canonical);
        crate::self_monitoring::record_ingest_evicted_non_canonical_events(evicted as u64);
    }
    canonical_list.extend(non_canonical_events);
    span.events = canonical_list;

    // Step 6: Unconditionally strip all 15 legacy payload attribute keys from `span.attributes`
    // while retaining `payload.capture`, `payload.headers.capture`, and replay exclusion keys.
    for key in PayloadPolicy::LEGACY_PAYLOAD_ATTRIBUTES {
        span.attributes.remove(*key);
    }

    // Enforce normalized Span attribute count limit (<= 256) without dropping protected keys.
    enforce_normalized_span_attr_cap(&mut span.attributes);
}

fn strip_spoofed_provenance_attrs(span: &mut Span) {
    span.attributes
        .retain(|k, _| !k.eq_ignore_ascii_case(INGEST_PROVENANCE_COLUMN));
    span.resource_attributes
        .retain(|k, _| !k.eq_ignore_ascii_case(INGEST_PROVENANCE_COLUMN));
}

fn is_non_empty_attr(attrs: &HashMap<String, String>, key: &str) -> bool {
    attrs.get(key).is_some_and(|v| !v.trim().is_empty())
}

fn is_truthy_flag(attrs: &HashMap<String, String>, key: &str) -> bool {
    attrs
        .get(key)
        .is_some_and(|v| v.trim().eq_ignore_ascii_case("true") || v.trim() == "1")
}

#[allow(clippy::too_many_arguments)]
fn merge_http_event(
    event_name: &str,
    default_timestamp: chrono::DateTime<chrono::Utc>,
    incoming_events: Vec<SpanEvent>,
    span_attrs: &HashMap<String, String>,
    raw_truncated_span_attrs: &HashSet<String>,
    body_aliases: &[&str],
    canonical_body_key: &str,
    canonical_headers_key: &str,
    global_suppressed: bool,
    headers_disabled: bool,
) -> Option<SpanEvent> {
    let mut timestamp = default_timestamp;
    let mut have_timestamp = false;
    let mut merged_attrs: HashMap<String, String> = HashMap::new();

    // Merge duplicate events in appearance order, preserving status flags and explicit keys.
    let mut event_body: Option<String> = None;
    let mut event_headers: Option<String> = None;
    let mut body_omitted_reason: Option<String> = None;
    let mut headers_omitted_reason: Option<String> = None;
    let mut truncated = false;
    let mut redacted = false;

    for ev in incoming_events {
        if !have_timestamp {
            timestamp = ev.timestamp;
            have_timestamp = true;
        }
        if is_truthy_flag(&ev.attributes, status_keys::PAYLOAD_TRUNCATED) {
            truncated = true;
        }
        if is_truthy_flag(&ev.attributes, status_keys::PAYLOAD_REDACTED) {
            redacted = true;
        }
        if let Some(reason) = ev
            .attributes
            .get(status_keys::PAYLOAD_OMITTED_REASON)
            .filter(|v| !v.trim().is_empty())
        {
            body_omitted_reason = Some(reason.clone());
        }
        if let Some(reason) = ev
            .attributes
            .get(status_keys::PAYLOAD_HEADERS_OMITTED_REASON)
            .filter(|v| !v.trim().is_empty())
        {
            headers_omitted_reason = Some(reason.clone());
        }
        // Check body aliases on this event in strict precedence order (short key wins, explicit "" wins!).
        if event_body.is_none() {
            for alias in body_aliases {
                if let Some(val) = ev.attributes.get(*alias) {
                    event_body = Some(val.clone());
                    break;
                }
            }
        }
        if event_headers.is_none() {
            if let Some(val) = ev.attributes.get(canonical_headers_key) {
                event_headers = Some(val.clone());
            }
        }
        // Keep any other non-payload, non-status event attributes (e.g. diagnostic metadata).
        for (k, v) in ev.attributes {
            if body_aliases.contains(&k.as_str())
                || k == canonical_headers_key
                || PayloadPolicy::is_payload_status_key(&k)
            {
                continue;
            }
            merged_attrs.entry(k).or_insert(v);
        }
    }

    // 4-way independent resolution for Body:
    let resolved_body: Option<String> = if global_suppressed || body_omitted_reason.is_some() {
        None
    } else if let Some(b) = event_body {
        Some(b)
    } else {
        // Fallback to legacy span attributes in strict precedence order (short key first; "" wins!).
        let mut found = None;
        for alias in body_aliases {
            if let Some(val) = span_attrs.get(*alias) {
                if raw_truncated_span_attrs.contains(*alias) {
                    truncated = true;
                }
                found = Some(val.clone());
                break;
            }
        }
        found
    };

    // 4-way independent resolution for Headers:
    let resolved_headers: Option<String> =
        if global_suppressed || headers_disabled || headers_omitted_reason.is_some() {
            None
        } else if let Some(h) = event_headers {
            Some(h)
        } else if let Some(val) = span_attrs.get(canonical_headers_key) {
            if raw_truncated_span_attrs.contains(canonical_headers_key) {
                truncated = true;
            }
            Some(val.clone())
        } else {
            None
        };

    if global_suppressed {
        // §3.2: 0 plaintext payload events when global payload.capture is disabled/policy_suppressed.
        return None;
    }

    if let Some(body) = resolved_body {
        merged_attrs.insert(canonical_body_key.to_string(), body);
    }
    if let Some(headers) = resolved_headers {
        merged_attrs.insert(canonical_headers_key.to_string(), headers);
    }
    if let Some(reason) = body_omitted_reason {
        merged_attrs.insert(status_keys::PAYLOAD_OMITTED_REASON.to_string(), reason);
    }
    if let Some(reason) = headers_omitted_reason {
        merged_attrs.insert(
            status_keys::PAYLOAD_HEADERS_OMITTED_REASON.to_string(),
            reason,
        );
    }
    if truncated {
        merged_attrs.insert(
            status_keys::PAYLOAD_TRUNCATED.to_string(),
            "true".to_string(),
        );
    }
    if redacted {
        merged_attrs.insert(
            status_keys::PAYLOAD_REDACTED.to_string(),
            "true".to_string(),
        );
    }

    if merged_attrs.is_empty() {
        return None;
    }

    Some(SpanEvent {
        name: event_name.to_string(),
        timestamp,
        attributes: merged_attrs,
    })
}

#[allow(clippy::too_many_arguments)]
fn merge_single_body_event(
    event_name: &str,
    default_timestamp: chrono::DateTime<chrono::Utc>,
    incoming_events: Vec<SpanEvent>,
    span_attrs: &HashMap<String, String>,
    raw_truncated_span_attrs: &HashSet<String>,
    body_aliases: &[&str],
    canonical_body_key: &str,
    global_suppressed: bool,
) -> Option<SpanEvent> {
    let mut timestamp = default_timestamp;
    let mut have_timestamp = false;
    let mut merged_attrs: HashMap<String, String> = HashMap::new();
    let mut event_body: Option<String> = None;
    let mut omitted_reason: Option<String> = None;
    let mut truncated = false;
    let mut redacted = false;

    for ev in incoming_events {
        if !have_timestamp {
            timestamp = ev.timestamp;
            have_timestamp = true;
        }
        if is_truthy_flag(&ev.attributes, status_keys::PAYLOAD_TRUNCATED) {
            truncated = true;
        }
        if is_truthy_flag(&ev.attributes, status_keys::PAYLOAD_REDACTED) {
            redacted = true;
        }
        if let Some(reason) = ev
            .attributes
            .get(status_keys::PAYLOAD_OMITTED_REASON)
            .filter(|v| !v.trim().is_empty())
        {
            omitted_reason = Some(reason.clone());
        }
        if event_body.is_none() {
            for alias in body_aliases {
                if let Some(val) = ev.attributes.get(*alias) {
                    event_body = Some(val.clone());
                    break;
                }
            }
        }
        for (k, v) in ev.attributes {
            if body_aliases.contains(&k.as_str()) || PayloadPolicy::is_payload_status_key(&k) {
                continue;
            }
            merged_attrs.entry(k).or_insert(v);
        }
    }

    if global_suppressed {
        return None;
    }

    let resolved_body: Option<String> = if omitted_reason.is_some() {
        None
    } else if let Some(b) = event_body {
        Some(b)
    } else {
        let mut found = None;
        for alias in body_aliases {
            if let Some(val) = span_attrs.get(*alias) {
                if raw_truncated_span_attrs.contains(*alias) {
                    truncated = true;
                }
                found = Some(val.clone());
                break;
            }
        }
        found
    };

    if let Some(body) = resolved_body {
        merged_attrs.insert(canonical_body_key.to_string(), body);
    }
    if let Some(reason) = omitted_reason {
        merged_attrs.insert(status_keys::PAYLOAD_OMITTED_REASON.to_string(), reason);
    }
    if truncated {
        merged_attrs.insert(
            status_keys::PAYLOAD_TRUNCATED.to_string(),
            "true".to_string(),
        );
    }
    if redacted {
        merged_attrs.insert(
            status_keys::PAYLOAD_REDACTED.to_string(),
            "true".to_string(),
        );
    }

    if merged_attrs.is_empty() {
        return None;
    }

    Some(SpanEvent {
        name: event_name.to_string(),
        timestamp,
        attributes: merged_attrs,
    })
}

/// Deferred MQ batch accounting settled after receiver-side aggregate payload budget trimming.
#[derive(Debug, Clone, Copy)]
enum MqBatchSettlement {
    /// Non-MQ or compliant single-message MQ span (Branch 0): exempt from batch diagnostics.
    Branch0,
    /// Strictly valid batch MQ span (Branch A): `final_omitted = total - distinct_retained_with_body`.
    BranchA { total: i64 },
    /// Anomaly batch MQ span (Branch B): saturating `i64` arithmetic fallback.
    BranchB {
        prior_omitted: i64,
        newly_removed_present_bodies: i64,
    },
}

fn parse_optional_i64_attr(attrs: &HashMap<String, String>, key: &str) -> Option<Result<i64, ()>> {
    attrs
        .get(key)
        .map(|raw| raw.trim().parse::<i64>().map_err(|_| ()))
}

fn normalize_mq_events(
    mut incoming_mq_events: Vec<SpanEvent>,
    span_attrs: &mut HashMap<String, String>,
    raw_truncated_span_attrs: &HashSet<String>,
    default_timestamp: chrono::DateTime<chrono::Utc>,
    global_suppressed: bool,
) -> (Vec<SpanEvent>, MqBatchSettlement) {
    if global_suppressed {
        return (Vec::new(), MqBatchSettlement::Branch0);
    }

    // Migrate legacy `messaging.message.body` span attribute when no MQ events were sent.
    if incoming_mq_events.is_empty() {
        if let Some(body) = span_attrs.get(canonical_events::MESSAGING_MESSAGE_BODY) {
            let mut ev_attrs = HashMap::new();
            ev_attrs.insert(
                canonical_events::MESSAGING_MESSAGE_BODY.to_string(),
                body.clone(),
            );
            if let Some(msg_id) = span_attrs.get(canonical_events::MESSAGING_MESSAGE_ID) {
                ev_attrs.insert(
                    canonical_events::MESSAGING_MESSAGE_ID.to_string(),
                    msg_id.clone(),
                );
            }
            if raw_truncated_span_attrs.contains(canonical_events::MESSAGING_MESSAGE_BODY) {
                ev_attrs.insert(
                    status_keys::PAYLOAD_TRUNCATED.to_string(),
                    "true".to_string(),
                );
            }
            incoming_mq_events.push(SpanEvent {
                name: canonical_events::MESSAGING_MESSAGE.to_string(),
                timestamp: default_timestamp,
                attributes: ev_attrs,
            });
        }
    }

    // Respect per-event `payload.omitted_reason` on incoming MQ events before accounting.
    for ev in &mut incoming_mq_events {
        if is_non_empty_attr(&ev.attributes, status_keys::PAYLOAD_OMITTED_REASON) {
            ev.attributes
                .remove(canonical_events::MESSAGING_MESSAGE_BODY);
        }
    }

    let raw_total =
        parse_optional_i64_attr(span_attrs, canonical_events::MESSAGING_BATCH_MESSAGE_COUNT);
    let raw_existing_omitted = parse_optional_i64_attr(
        span_attrs,
        canonical_events::MESSAGING_BATCH_OMITTED_BODY_COUNT,
    );

    // Non-MQ span with no MQ events and no batch attributes at all.
    if incoming_mq_events.is_empty() && raw_total.is_none() && raw_existing_omitted.is_none() {
        return (Vec::new(), MqBatchSettlement::Branch0);
    }

    // Branch 0: compliant single-message MQ Span (exempt from batch diagnostics).
    let single_index_ok = match incoming_mq_events.as_slice() {
        [] => true,
        [only] => match parse_optional_i64_attr(
            &only.attributes,
            canonical_events::MESSAGING_MESSAGE_INDEX,
        ) {
            None => true,
            Some(Ok(0)) => true,
            Some(_) => false,
        },
        _ => false,
    };
    let total_single_ok = matches!(raw_total, None | Some(Ok(1)));
    let omitted_single_ok = matches!(raw_existing_omitted, None | Some(Ok(0)));
    if incoming_mq_events.len() <= 1 && single_index_ok && total_single_ok && omitted_single_ok {
        // Explicit replacement semantics: ensure zero value is not left behind.
        if matches!(raw_existing_omitted, Some(Ok(0))) {
            span_attrs.remove(canonical_events::MESSAGING_BATCH_OMITTED_BODY_COUNT);
        }
        return (incoming_mq_events, MqBatchSettlement::Branch0);
    }

    // Branch A check on the COMPLETE inbound list BEFORE any cardinality trimming!
    let case_a_total = match raw_total {
        Some(Ok(t)) if t >= 1 && (incoming_mq_events.len() as i64) <= t => Some(t),
        _ => None,
    };
    let mut parsed_indices: Vec<i64> = Vec::with_capacity(incoming_mq_events.len());
    let mut case_a_valid = case_a_total.is_some();
    if let Some(total) = case_a_total {
        let mut seen = HashSet::with_capacity(incoming_mq_events.len());
        for ev in &incoming_mq_events {
            match parse_optional_i64_attr(&ev.attributes, canonical_events::MESSAGING_MESSAGE_INDEX)
            {
                Some(Ok(idx)) if (0..total).contains(&idx) && seen.insert(idx) => {
                    parsed_indices.push(idx);
                }
                _ => {
                    case_a_valid = false;
                    break;
                }
            }
        }
    }

    if case_a_valid {
        let total = case_a_total.expect("validated total");
        let mut indexed: Vec<(i64, SpanEvent)> =
            parsed_indices.into_iter().zip(incoming_mq_events).collect();
        indexed.sort_by_key(|(idx, _)| *idx);
        let retained: Vec<SpanEvent> = indexed
            .into_iter()
            .take(budgets::NORMALIZED_MAX_MQ_EVENTS)
            .map(|(_, ev)| ev)
            .collect();
        return (retained, MqBatchSettlement::BranchA { total });
    }

    // Branch B: All other batch MQ inputs — increment anomaly metric without rejecting Span.
    crate::self_monitoring::record_ingest_mq_batch_metadata_anomaly();

    let incoming_metadata_only_events: i64 = incoming_mq_events
        .iter()
        .filter(|ev| {
            !ev.attributes
                .contains_key(canonical_events::MESSAGING_MESSAGE_BODY)
        })
        .count() as i64;
    let existing_omitted = match raw_existing_omitted {
        Some(Ok(v)) => v.max(0),
        _ => 0,
    };
    let prior_omitted = existing_omitted.max(incoming_metadata_only_events);

    let mut retained = Vec::with_capacity(
        incoming_mq_events
            .len()
            .min(budgets::NORMALIZED_MAX_MQ_EVENTS),
    );
    let mut newly_removed_present_bodies: i64 = 0;
    for (idx, ev) in incoming_mq_events.into_iter().enumerate() {
        if idx < budgets::NORMALIZED_MAX_MQ_EVENTS {
            retained.push(ev);
        } else if ev
            .attributes
            .contains_key(canonical_events::MESSAGING_MESSAGE_BODY)
        {
            newly_removed_present_bodies = newly_removed_present_bodies.saturating_add(1);
        }
    }

    (
        retained,
        MqBatchSettlement::BranchB {
            prior_omitted,
            newly_removed_present_bodies,
        },
    )
}

fn finalize_mq_batch_omitted_count(
    span_attrs: &mut HashMap<String, String>,
    retained_mq_events: &[SpanEvent],
    settlement: MqBatchSettlement,
    newly_omitted_retained_bodies: i64,
) {
    let final_omitted = match settlement {
        MqBatchSettlement::Branch0 => {
            // Single-message compliant MQ span: if its body was stripped by aggregate budget,
            // don't fabricate batch attributes.
            return;
        }
        MqBatchSettlement::BranchA { total } => {
            let distinct_retained_with_body: i64 = retained_mq_events
                .iter()
                .filter(|ev| {
                    ev.attributes
                        .contains_key(canonical_events::MESSAGING_MESSAGE_BODY)
                })
                .count() as i64;
            total.saturating_sub(distinct_retained_with_body).max(0)
        }
        MqBatchSettlement::BranchB {
            prior_omitted,
            newly_removed_present_bodies,
        } => prior_omitted
            .saturating_add(newly_removed_present_bodies)
            .saturating_add(newly_omitted_retained_bodies)
            .max(0),
    };

    if final_omitted > 0 {
        span_attrs.insert(
            canonical_events::MESSAGING_BATCH_OMITTED_BODY_COUNT.to_string(),
            final_omitted.to_string(),
        );
    } else {
        span_attrs.remove(canonical_events::MESSAGING_BATCH_OMITTED_BODY_COUNT);
    }
}

fn enforce_single_body_event_cap(ev: &mut SpanEvent, body_key: &str) {
    if let Some(body) = ev.attributes.get(body_key).cloned() {
        let (trimmed, was_truncated) =
            truncate_utf8_bytes(&body, budgets::NORMALIZED_DEFAULT_VALUE_MAX_BYTES);
        if was_truncated {
            ev.attributes
                .insert(body_key.to_string(), trimmed.to_owned());
            ev.attributes.insert(
                status_keys::PAYLOAD_TRUNCATED.to_string(),
                "true".to_string(),
            );
        }
    }
}

fn enforce_http_event_caps(ev: &mut SpanEvent, body_key: &str, headers_key: &str) {
    // 1) Enforce individual caps: 512 KiB Body, 16 KiB Headers (valid JSON).
    enforce_single_body_event_cap(ev, body_key);
    if let Some(headers) = ev.attributes.get(headers_key).cloned() {
        apply_header_shrink(ev, headers_key, &headers, budgets::HEADERS_MAX_BYTES);
    }

    // 2) Enforce single HTTP Event total cap: 557,056 B (544 KiB = 512 KiB Body + 16 KiB Headers + 16 KiB headroom).
    let total_bytes = event_payload_bytes(ev);
    if total_bytes <= budgets::NORMALIZED_HTTP_EVENT_MAX_BYTES {
        return;
    }
    let mut excess = total_bytes - budgets::NORMALIZED_HTTP_EVENT_MAX_BYTES;

    // Trim body first if needed.
    if excess > 0 {
        if let Some(body) = ev.attributes.get(body_key).cloned() {
            let new_limit = body.len().saturating_sub(excess);
            let (trimmed, was_truncated) = truncate_utf8_bytes(&body, new_limit);
            if was_truncated {
                let saved = body.len() - trimmed.len();
                ev.attributes
                    .insert(body_key.to_string(), trimmed.to_owned());
                ev.attributes.insert(
                    status_keys::PAYLOAD_TRUNCATED.to_string(),
                    "true".to_string(),
                );
                excess = excess.saturating_sub(saved);
            }
        }
    }

    // If still over, shrink headers via valid-JSON shrinking (or omit headers if < 2 B budget left).
    if excess > 0 {
        if let Some(headers) = ev.attributes.get(headers_key).cloned() {
            let remaining_budget = headers.len().saturating_sub(excess);
            apply_header_shrink(ev, headers_key, &headers, remaining_budget);
        }
    }
}

fn apply_header_shrink(ev: &mut SpanEvent, headers_key: &str, headers: &str, max_bytes: usize) {
    match shrink_headers_json_to_budget(headers, max_bytes) {
        HeaderShrinkResult::Kept(_) => {}
        HeaderShrinkResult::Truncated(shrunk) => {
            ev.attributes.insert(headers_key.to_string(), shrunk);
            ev.attributes.insert(
                status_keys::PAYLOAD_TRUNCATED.to_string(),
                "true".to_string(),
            );
        }
        HeaderShrinkResult::OmittedBudgetExceeded => {
            ev.attributes.remove(headers_key);
            // Write ONLY headers-level omitted reason — NEVER body-level `payload.omitted_reason`!
            ev.attributes.insert(
                status_keys::PAYLOAD_HEADERS_OMITTED_REASON.to_string(),
                status_keys::OMITTED_BUDGET_EXCEEDED.to_string(),
            );
        }
    }
}

fn event_payload_bytes(ev: &SpanEvent) -> usize {
    ev.attributes
        .iter()
        .map(|(k, v)| k.len().saturating_add(v.len()))
        .sum()
}

/// Enforce the Span aggregate observation payload cap (1,114,112 B = 2 * 544 KiB).
///
/// Returns the count of retained MQ events whose `messaging.message.body` was stripped
/// due to aggregate budget pressure (`newly_omitted_retained_bodies`).
fn enforce_span_aggregate_payload_budget(
    mut http_req: Option<&mut SpanEvent>,
    mut http_resp: Option<&mut SpanEvent>,
    mut db_query: Option<&mut SpanEvent>,
    mut rpc_req: Option<&mut SpanEvent>,
    mut rpc_resp: Option<&mut SpanEvent>,
    mq_events: &mut [SpanEvent],
) -> i64 {
    let total_bytes = || -> usize {
        let mut sum = 0usize;
        if let Some(ref ev) = http_req {
            sum = sum.saturating_add(event_payload_bytes(ev));
        }
        if let Some(ref ev) = http_resp {
            sum = sum.saturating_add(event_payload_bytes(ev));
        }
        if let Some(ref ev) = db_query {
            sum = sum.saturating_add(event_payload_bytes(ev));
        }
        if let Some(ref ev) = rpc_req {
            sum = sum.saturating_add(event_payload_bytes(ev));
        }
        if let Some(ref ev) = rpc_resp {
            sum = sum.saturating_add(event_payload_bytes(ev));
        }
        for ev in mq_events.iter() {
            sum = sum.saturating_add(event_payload_bytes(ev));
        }
        sum
    };

    let current = total_bytes();
    if current <= budgets::NORMALIZED_SPAN_AGGREGATE_MAX_BYTES {
        return 0;
    }
    let mut excess = current - budgets::NORMALIZED_SPAN_AGGREGATE_MAX_BYTES;
    let mut newly_omitted_mq_bodies: i64 = 0;

    // 1) Strip MQ bodies from the tail downwards first (preserves earliest messages in batch).
    for ev in mq_events.iter_mut().rev() {
        if excess == 0 {
            break;
        }
        if let Some(body) = ev
            .attributes
            .remove(canonical_events::MESSAGING_MESSAGE_BODY)
        {
            let saved = canonical_events::MESSAGING_MESSAGE_BODY.len() + body.len();
            ev.attributes.insert(
                status_keys::PAYLOAD_OMITTED_REASON.to_string(),
                status_keys::OMITTED_BUDGET_EXCEEDED.to_string(),
            );
            newly_omitted_mq_bodies = newly_omitted_mq_bodies.saturating_add(1);
            excess = excess.saturating_sub(saved);
        }
    }

    // 2) Trim non-HTTP and HTTP bodies deterministically if still over aggregate cap.
    let mut trim_body = |ev_opt: &mut Option<&mut SpanEvent>, body_key: &str| {
        if excess == 0 {
            return;
        }
        let Some(ev) = ev_opt.as_deref_mut() else {
            return;
        };
        if let Some(body) = ev.attributes.get(body_key).cloned() {
            let target_len = body.len().saturating_sub(excess);
            let (trimmed, was_truncated) = truncate_utf8_bytes(&body, target_len);
            if was_truncated {
                let saved = body.len() - trimmed.len();
                ev.attributes
                    .insert(body_key.to_string(), trimmed.to_owned());
                ev.attributes.insert(
                    status_keys::PAYLOAD_TRUNCATED.to_string(),
                    "true".to_string(),
                );
                excess = excess.saturating_sub(saved);
            }
        }
    };

    trim_body(&mut rpc_resp, canonical_events::RPC_RESPONSE_BODY);
    trim_body(&mut rpc_req, canonical_events::RPC_REQUEST_BODY);
    trim_body(&mut db_query, canonical_events::DB_QUERY_TEXT);
    trim_body(&mut http_resp, canonical_events::HTTP_RESPONSE_BODY);
    trim_body(&mut http_req, canonical_events::HTTP_REQUEST_BODY);

    // 3) Finally shrink HTTP headers if still over aggregate cap (preserving valid JSON or omitting headers only).
    let mut trim_headers = |ev_opt: &mut Option<&mut SpanEvent>, headers_key: &str| {
        if excess == 0 {
            return;
        }
        let Some(ev) = ev_opt.as_deref_mut() else {
            return;
        };
        if let Some(headers) = ev.attributes.get(headers_key).cloned() {
            let remaining = headers.len().saturating_sub(excess);
            let before = headers.len();
            apply_header_shrink(ev, headers_key, &headers, remaining);
            let after = ev.attributes.get(headers_key).map(String::len).unwrap_or(0);
            excess = excess.saturating_sub(before.saturating_sub(after));
        }
    };
    trim_headers(&mut http_resp, canonical_events::HTTP_RESPONSE_HEADERS);
    trim_headers(&mut http_req, canonical_events::HTTP_REQUEST_HEADERS);

    newly_omitted_mq_bodies
}

fn is_protected_span_attribute(key: &str) -> bool {
    key.starts_with(crate::models::span::RESERVED_ATTRIBUTE_PREFIX)
        || key == status_keys::PAYLOAD_CAPTURE
        || key == status_keys::PAYLOAD_HEADERS_CAPTURE
        || key == visibility::OBS_MODE_KEY
        || visibility::REPLAY_MODE_KEYS.contains(&key)
        || visibility::REPLAY_ID_KEYS.contains(&key)
        || visibility::REPLAY_ENVIRONMENT_KEYS.contains(&key)
        || key == "session.id"
        || key == "sp.session.id"
        || key == canonical_events::MESSAGING_BATCH_MESSAGE_COUNT
        || key == canonical_events::MESSAGING_BATCH_OMITTED_BODY_COUNT
}

fn enforce_normalized_span_attr_cap(attrs: &mut HashMap<String, String>) {
    let user_count = attrs
        .keys()
        .filter(|k| !k.starts_with(crate::models::span::RESERVED_ATTRIBUTE_PREFIX))
        .count();
    if user_count <= budgets::NORMALIZED_MAX_ATTRIBUTES {
        return;
    }
    let to_drop = user_count - budgets::NORMALIZED_MAX_ATTRIBUTES;
    let mut droppable: Vec<String> = attrs
        .keys()
        .filter(|k| !is_protected_span_attribute(k))
        .cloned()
        .collect();
    droppable.sort();
    for key in droppable.into_iter().rev().take(to_drop) {
        attrs.remove(&key);
    }
}
