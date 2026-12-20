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

/// Truncate a stored-attribute value (preserving reversible `ESCAPED_STRING_PREFIX` for native
/// strings starting with `U+001E`) so the underlying UTF-8 payload never exceeds `max_bytes`.
pub fn truncate_stored_attr_value(raw: &str, max_bytes: usize) -> (String, bool) {
    match crate::models::decode_stored_attr(raw) {
        crate::models::DecodedStoredAttr::String(plain) => {
            let (slice, was_truncated) = truncate_utf8_bytes(plain, max_bytes);
            if was_truncated {
                (crate::models::encode_native_stored_string(slice), true)
            } else {
                (raw.to_owned(), false)
            }
        }
        crate::models::DecodedStoredAttr::StructuredJson(json) => {
            let (slice, was_truncated) = truncate_utf8_bytes(json, max_bytes);
            if was_truncated {
                // Truncated structured JSON is no longer valid JSON; store safely as plain text.
                (crate::models::encode_native_stored_string(slice), true)
            } else {
                (raw.to_owned(), false)
            }
        }
    }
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
            let (bounded, was_truncated) = truncate_stored_attr_value(&raw, max_value_bytes);
            if was_truncated {
                truncated_keys.insert(attr.key.clone());
            }
            out.insert(attr.key.clone(), bounded);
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
    // P2-02: O(n) incremental escaped-size tracking — serialize the rebuilt map ONCE at the end.
    let sorted: BTreeMap<String, JsonValue> = map.into_iter().collect();
    let mut rebuilt = JsonMap::new();
    let mut current_bytes: usize = 2; // `{}`
    for (k, v) in sorted {
        let Ok(key_json) = serde_json::to_string(&k) else {
            continue;
        };
        let Ok(val_json) = serde_json::to_string(&v) else {
            continue;
        };
        let sep_bytes: usize = if rebuilt.is_empty() { 0 } else { 1 }; // `,`
        let entry_bytes = sep_bytes
            .saturating_add(key_json.len())
            .saturating_add(1) // `:`
            .saturating_add(val_json.len());
        if current_bytes.saturating_add(entry_bytes) <= max_bytes {
            rebuilt.insert(k, v);
            current_bytes = current_bytes.saturating_add(entry_bytes);
        }
    }
    let final_json = JsonValue::Object(rebuilt).to_string();
    debug_assert!(final_json.len() <= max_bytes);
    HeaderShrinkResult::Truncated(final_json)
}

/// Normalize a span for `IngestProvenance::AuthorizedRecording` (§4.1.B).
///
/// Skips Step 1 observation truncation, Step 3 Target/category stripping, and Step 6 observation
/// attribute stripping so Target bytes remain 100% lossless. Still enforces physical provenance
/// ownership by stripping any spoofed caller `ingest_provenance` attribute.
pub fn normalize_authorized_recording_span(span: &mut Span) {
    span.ingest_provenance = IngestProvenance::AuthorizedRecording;
    strip_spoofed_provenance_attrs(span);
    span.attributes
        .remove(crate::models::span::MQ_FIRST_MESSAGE_ELIGIBILITY_ATTRIBUTE);
    span.extract_http_data_from_events();
    crate::models::span::stamp_event_omission_flags(span);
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
    let (mut retained_mq_events, mq_settlement, mq_eligibility) = normalize_mq_events(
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
    // Decode stored text once so escaped native strings starting with U+001E stay exact.
    span.http_request_body = http_req_event.as_ref().and_then(|ev| {
        ev.attributes
            .get(canonical_events::HTTP_REQUEST_BODY)
            .map(|v| crate::models::decode_stored_text(v).to_owned())
    });
    span.http_request_headers = http_req_event.as_ref().and_then(|ev| {
        ev.attributes
            .get(canonical_events::HTTP_REQUEST_HEADERS)
            .map(|v| crate::models::decode_stored_text(v).to_owned())
    });
    span.http_response_body = http_resp_event.as_ref().and_then(|ev| {
        ev.attributes
            .get(canonical_events::HTTP_RESPONSE_BODY)
            .map(|v| crate::models::decode_stored_text(v).to_owned())
    });
    span.http_response_headers = http_resp_event.as_ref().and_then(|ev| {
        ev.attributes
            .get(canonical_events::HTTP_RESPONSE_HEADERS)
            .map(|v| crate::models::decode_stored_text(v).to_owned())
    });

    // Extract standard HTTP metadata columns from span.attributes.
    span.http_request_method = span
        .attributes
        .get("http.request.method")
        .map(|v| crate::models::decode_stored_text(v).to_owned());
    span.http_request_path = span
        .attributes
        .get("http.request.path")
        .or_else(|| span.attributes.get("http.target"))
        .or_else(|| span.attributes.get("url.path"))
        .or_else(|| span.attributes.get("http.route"))
        .map(|v| crate::models::decode_stored_text(v).to_owned());
    if let Some(status_code_str) = span.attributes.get("http.response.status_code") {
        span.http_response_status_code = status_code_str.parse::<i32>().ok();
    } else if let Some(status_code_str) = span.attributes.get("http.status_code") {
        span.http_response_status_code = status_code_str.parse::<i32>().ok();
    }

    // Enforce normalized per-value byte cap (512 KiB; status keys <= 1 KiB) on all non-canonical
    // diagnostic events with ZERO `__softprobe.*` exemption (R2 P1-04).
    for ev in &mut non_canonical_events {
        enforce_normalized_external_attr_value_caps(&mut ev.attributes);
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

    // Enforce normalized attribute count (<= 256) and per-value byte cap (<= 512 KiB; status keys
    // <= 1 KiB) across both `span.attributes` (exempting ONLY trusted internal carriers) and
    // `span.resource_attributes` (ZERO `__softprobe.*` exemption) (R2 P1-04).
    enforce_normalized_span_attr_cap(&mut span.attributes);
    enforce_normalized_span_attr_value_caps(&mut span.attributes);
    enforce_normalized_resource_attr_cap(&mut span.resource_attributes);
    enforce_normalized_external_attr_value_caps(&mut span.resource_attributes);
    crate::models::span::stamp_event_omission_flags(span);
    if mq_eligibility != crate::payload_policy::MqFirstMessageEligibility::Infer {
        span.attributes.insert(
            crate::models::span::MQ_FIRST_MESSAGE_ELIGIBILITY_ATTRIBUTE.to_string(),
            mq_eligibility.as_attr_value().to_string(),
        );
    } else {
        span.attributes
            .remove(crate::models::span::MQ_FIRST_MESSAGE_ELIGIBILITY_ATTRIBUTE);
    }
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
) -> (
    Vec<SpanEvent>,
    MqBatchSettlement,
    crate::payload_policy::MqFirstMessageEligibility,
) {
    use crate::payload_policy::MqFirstMessageEligibility;
    span_attrs.remove(crate::models::span::MQ_FIRST_MESSAGE_ELIGIBILITY_ATTRIBUTE);
    let raw_total =
        parse_optional_i64_attr(span_attrs, canonical_events::MESSAGING_BATCH_MESSAGE_COUNT);
    let raw_existing_omitted = parse_optional_i64_attr(
        span_attrs,
        canonical_events::MESSAGING_BATCH_OMITTED_BODY_COUNT,
    );

    // P1-05 (Fix A): Migrate legacy `messaging.message.body` when `!global_suppressed`:
    // - If 0 MQ Events exist, synthesize the single canonical `messaging.message` Event.
    // - If exactly 1 unambiguous single-message metadata-only MQ Event exists (without an omission
    //   reason and without `messaging.message.body`), merge the legacy body into it before Step 6
    //   removes `messaging.message.body` from `span.attributes`.
    if !global_suppressed {
        if let Some(body) = span_attrs
            .get(canonical_events::MESSAGING_MESSAGE_BODY)
            .cloned()
        {
            if incoming_mq_events.is_empty() {
                let mut ev_attrs = HashMap::new();
                ev_attrs.insert(canonical_events::MESSAGING_MESSAGE_BODY.to_string(), body);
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
            } else if incoming_mq_events.len() == 1 {
                let single_total_ok = matches!(raw_total, None | Some(Ok(1)));
                let ev = &mut incoming_mq_events[0];
                let single_idx_ok = matches!(
                    parse_optional_i64_attr(
                        &ev.attributes,
                        canonical_events::MESSAGING_MESSAGE_INDEX
                    ),
                    None | Some(Ok(0))
                );
                if single_total_ok
                    && single_idx_ok
                    && !ev
                        .attributes
                        .contains_key(canonical_events::MESSAGING_MESSAGE_BODY)
                    && !is_non_empty_attr(&ev.attributes, status_keys::PAYLOAD_OMITTED_REASON)
                {
                    ev.attributes
                        .insert(canonical_events::MESSAGING_MESSAGE_BODY.to_string(), body);
                    if raw_truncated_span_attrs.contains(canonical_events::MESSAGING_MESSAGE_BODY) {
                        ev.attributes.insert(
                            status_keys::PAYLOAD_TRUNCATED.to_string(),
                            "true".to_string(),
                        );
                    }
                }
            }
        }
    }

    // R2 P1-05: Capture an immutable snapshot of original inbound body presence BEFORE stripping
    // bodies for `payload.omitted_reason` or global suppression so Branch B accounting always uses
    // the exact pre-mutation inbound body-presence facts (e.g., max(existing, inbound_metadata_only)
    // + newly_removed_present_bodies).
    let had_inbound_body: Vec<bool> = incoming_mq_events
        .iter()
        .map(|ev| {
            ev.attributes
                .contains_key(canonical_events::MESSAGING_MESSAGE_BODY)
        })
        .collect();
    let inbound_metadata_only_events: i64 =
        had_inbound_body.iter().filter(|&&has| !has).count() as i64;
    let total_inbound_present_bodies: i64 =
        had_inbound_body.iter().filter(|&&has| has).count() as i64;

    // Respect per-event `payload.omitted_reason` on incoming MQ events after snapshotting inbound presence.
    for ev in &mut incoming_mq_events {
        if is_non_empty_attr(&ev.attributes, status_keys::PAYLOAD_OMITTED_REASON) {
            ev.attributes
                .remove(canonical_events::MESSAGING_MESSAGE_BODY);
        }
    }

    // Non-MQ span with no MQ events and no batch attributes at all.
    if incoming_mq_events.is_empty() && raw_total.is_none() && raw_existing_omitted.is_none() {
        return (
            Vec::new(),
            MqBatchSettlement::Branch0,
            MqFirstMessageEligibility::Infer,
        );
    }

    // P1-05 (Fix B): Execute complete-inbound mutually exclusive 3-branch classification BEFORE
    // applying global suppression or cardinality reduction, while keeping global suppression
    // strictly authoritative over emitted payloads (0 emitted MQ Events when suppressed).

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
        if matches!(raw_existing_omitted, Some(Ok(0))) {
            span_attrs.remove(canonical_events::MESSAGING_BATCH_OMITTED_BODY_COUNT);
        }
        let emitted = if global_suppressed {
            Vec::new()
        } else {
            incoming_mq_events
        };
        return (
            emitted,
            MqBatchSettlement::Branch0,
            MqFirstMessageEligibility::Branch0Eligible,
        );
    }

    // Branch A check on the COMPLETE inbound list BEFORE any cardinality trimming or suppression!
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
        if global_suppressed {
            return (
                Vec::new(),
                MqBatchSettlement::BranchA { total },
                MqFirstMessageEligibility::ExplicitIndexZeroOnly,
            );
        }
        let mut indexed: Vec<(i64, SpanEvent)> =
            parsed_indices.into_iter().zip(incoming_mq_events).collect();
        indexed.sort_by_key(|(idx, _)| *idx);
        let retained: Vec<SpanEvent> = indexed
            .into_iter()
            .take(budgets::NORMALIZED_MAX_MQ_EVENTS)
            .map(|(_, ev)| ev)
            .collect();
        return (
            retained,
            MqBatchSettlement::BranchA { total },
            MqFirstMessageEligibility::ExplicitIndexZeroOnly,
        );
    }

    // Branch B: All other batch MQ inputs — increment anomaly metric without rejecting Span.
    // R9 P1-20a/b: Evaluate complete-inbound `index == 0` uniqueness and index validity BEFORE
    // 64-event cardinality reduction or `omitted_body_count` settlement erases anomaly evidence!
    let mut inbound_index_zero_count = 0usize;
    let mut any_missing_or_invalid_index = false;
    for ev in &incoming_mq_events {
        match parse_optional_i64_attr(&ev.attributes, canonical_events::MESSAGING_MESSAGE_INDEX) {
            Some(Ok(0)) => inbound_index_zero_count += 1,
            Some(Ok(idx)) if idx > 0 => {}
            _ => any_missing_or_invalid_index = true,
        }
    }
    let branch_b_eligibility = if inbound_index_zero_count == 1 && !any_missing_or_invalid_index {
        MqFirstMessageEligibility::ExplicitIndexZeroOnly
    } else {
        MqFirstMessageEligibility::Disqualified
    };

    crate::self_monitoring::record_ingest_mq_batch_metadata_anomaly();

    let existing_omitted = match raw_existing_omitted {
        Some(Ok(v)) => v.max(0),
        _ => 0,
    };
    let prior_omitted = existing_omitted.max(inbound_metadata_only_events);

    if global_suppressed {
        return (
            Vec::new(),
            MqBatchSettlement::BranchB {
                prior_omitted,
                newly_removed_present_bodies: total_inbound_present_bodies,
            },
            branch_b_eligibility,
        );
    }

    let mut retained = Vec::with_capacity(
        incoming_mq_events
            .len()
            .min(budgets::NORMALIZED_MAX_MQ_EVENTS),
    );
    let mut newly_removed_present_bodies: i64 = 0;
    for (idx, (ev, had_body)) in incoming_mq_events
        .into_iter()
        .zip(had_inbound_body)
        .enumerate()
    {
        if idx < budgets::NORMALIZED_MAX_MQ_EVENTS {
            // Retained MQ Events are NOT discarded; per v3.1 lines 243-248, Branch B's
            // `newly_removed_present_bodies` counts ONLY discarded body-bearing Events (while
            // receiver budget stripping on retained Events is tracked separately in
            // `newly_omitted_retained_bodies`) (R3 P1-05).
            retained.push(ev);
        } else if had_body {
            // Inbound body was dropped because this Event was discarded by the 64-event MQ cap.
            newly_removed_present_bodies = newly_removed_present_bodies.saturating_add(1);
        }
    }

    (
        retained,
        MqBatchSettlement::BranchB {
            prior_omitted,
            newly_removed_present_bodies,
        },
        branch_b_eligibility,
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

const TRUNCATED_FLAG_BYTES: usize = status_keys::PAYLOAD_TRUNCATED.len() + "true".len();
/// Tight upper bound for canonical payload status values (`payload.omitted_reason`, etc.) and MQ
/// message identifiers/indices so protected metadata can NEVER bypass hard event/aggregate budgets
/// (R2 P1-03, P1-04).
const MAX_PROTECTED_STATUS_OR_ID_VALUE_BYTES: usize = 1_024;

fn is_trusted_internal_span_carrier(key: &str) -> bool {
    key == crate::models::span::INSTRUMENTATION_SCOPE_ATTRIBUTE
        || key == crate::models::span::LINKS_ATTRIBUTE
        || key.starts_with(crate::models::span::RESERVED_PROMOTED_ATTRIBUTE_PREFIX)
}

fn cap_single_attr_value(key: &str, value: &mut String, max_bytes: usize) {
    let (bounded, was_truncated) = truncate_stored_attr_value(value, max_bytes);
    if was_truncated {
        *value = bounded;
    }
    let _ = key;
}

/// Cap values in `span.attributes`, exempting ONLY trusted internal carriers (`__softprobe.links`,
/// `__softprobe.instrumentation_scope`, `__softprobe.promoted.*`) created by TheLake itself.
fn enforce_normalized_span_attr_value_caps(attrs: &mut HashMap<String, String>) {
    for (key, value) in attrs.iter_mut() {
        if is_trusted_internal_span_carrier(key) {
            continue;
        }
        let limit = if PayloadPolicy::is_payload_status_key(key) {
            MAX_PROTECTED_STATUS_OR_ID_VALUE_BYTES
        } else {
            budgets::NORMALIZED_DEFAULT_VALUE_MAX_BYTES
        };
        cap_single_attr_value(key, value, limit);
    }
}

/// Cap ALL values in externally supplied maps (`resource_attributes`, non-canonical diagnostic
/// Events) with ZERO `__softprobe.*` exemption (R2 P1-04).
fn enforce_normalized_external_attr_value_caps(attrs: &mut HashMap<String, String>) {
    for (key, value) in attrs.iter_mut() {
        let limit = if PayloadPolicy::is_payload_status_key(key) {
            MAX_PROTECTED_STATUS_OR_ID_VALUE_BYTES
        } else {
            budgets::NORMALIZED_DEFAULT_VALUE_MAX_BYTES
        };
        cap_single_attr_value(key, value, limit);
    }
}

fn enforce_single_body_event_cap(ev: &mut SpanEvent, body_key: &str) {
    // Enforce strict caps on ALL non-body attributes too — including status keys (<= 1 KiB) and
    // MQ `messaging.message.id`/`index` (<= 1 KiB) so protected metadata cannot bypass budgets
    // (R2 P1-03, P1-04).
    for (k, v) in ev.attributes.iter_mut() {
        if k == body_key {
            continue;
        }
        let limit = if PayloadPolicy::is_payload_status_key(k)
            || k == canonical_events::MESSAGING_MESSAGE_ID
            || k == canonical_events::MESSAGING_MESSAGE_INDEX
        {
            MAX_PROTECTED_STATUS_OR_ID_VALUE_BYTES
        } else {
            budgets::NORMALIZED_DEFAULT_VALUE_MAX_BYTES
        };
        cap_single_attr_value(k, v, limit);
    }
    if let Some(body) = ev.attributes.get(body_key).cloned() {
        let (trimmed, was_truncated) =
            truncate_stored_attr_value(&body, budgets::NORMALIZED_DEFAULT_VALUE_MAX_BYTES);
        if was_truncated {
            ev.attributes.insert(body_key.to_string(), trimmed);
            ev.attributes.insert(
                status_keys::PAYLOAD_TRUNCATED.to_string(),
                "true".to_string(),
            );
        }
    }
}

/// Trim an event's body attribute by enough bytes to absorb `excess` PLUS the cost of adding
/// `payload.truncated = "true"` if not yet present (P1-03 hard upper bound).
///
/// Never inflates an Event whose body is shorter than or equal to the net truncation-flag cost
/// (`plain.len() <= flag_cost`), preventing aggregate trimming from pushing an already-full HTTP
/// Event above its 544 KiB hard cap (R3 P1-03).
fn trim_event_body_accounting_for_status(ev: &mut SpanEvent, body_key: &str, excess: usize) {
    if excess == 0 {
        return;
    }
    let Some(body) = ev.attributes.get(body_key).cloned() else {
        return;
    };
    let flag_cost = if ev.attributes.contains_key(status_keys::PAYLOAD_TRUNCATED) {
        0
    } else {
        TRUNCATED_FLAG_BYTES
    };
    let plain = crate::models::decode_stored_text(&body);
    if plain.len() <= flag_cost {
        // Truncating this body would save at most `flag_cost` bytes while inserting
        // `payload.truncated="true"`, yielding zero or negative net reduction.
        return;
    }
    let needed = excess.saturating_add(flag_cost);
    let target_len = plain.len().saturating_sub(needed);
    let (trimmed_plain, was_truncated) = truncate_utf8_bytes(plain, target_len);
    if was_truncated {
        ev.attributes.insert(
            body_key.to_string(),
            crate::models::encode_native_stored_string(trimmed_plain),
        );
        ev.attributes.insert(
            status_keys::PAYLOAD_TRUNCATED.to_string(),
            "true".to_string(),
        );
    }
}

/// Trim or remove non-payload/non-status extra attributes on a canonical event until its total
/// byte count drops by at least `excess` bytes (never removes status/omission keys).
fn trim_canonical_event_extra_metadata(
    ev: &mut SpanEvent,
    protected_keys: &[&str],
    mut excess: usize,
) {
    if excess == 0 {
        return;
    }
    let mut extra_keys: Vec<String> = ev
        .attributes
        .keys()
        .filter(|k| {
            !protected_keys.contains(&k.as_str()) && !PayloadPolicy::is_payload_status_key(k)
        })
        .cloned()
        .collect();
    extra_keys.sort();
    for key in extra_keys.into_iter().rev() {
        if excess == 0 {
            break;
        }
        let Some(val) = ev.attributes.get(&key).cloned() else {
            continue;
        };
        let plain_len = crate::models::decode_stored_text(&val).len();
        if plain_len > excess {
            let new_len = plain_len - excess;
            let (bounded, _) = truncate_stored_attr_value(&val, new_len);
            let new_plain = crate::models::decode_stored_text(&bounded).len();
            let saved = plain_len.saturating_sub(new_plain);
            ev.attributes.insert(key, bounded);
            excess = excess.saturating_sub(saved);
        } else {
            let saved = key.len().saturating_add(plain_len);
            ev.attributes.remove(&key);
            excess = excess.saturating_sub(saved);
        }
    }
}

fn enforce_http_event_caps(ev: &mut SpanEvent, body_key: &str, headers_key: &str) {
    // 1) Enforce individual caps: 512 KiB Body, 16 KiB Headers (valid JSON), 512 KiB non-body attrs.
    enforce_single_body_event_cap(ev, body_key);
    if let Some(headers) = ev.attributes.get(headers_key).cloned() {
        let plain_headers = crate::models::decode_stored_text(&headers).to_owned();
        apply_header_shrink(ev, headers_key, &plain_headers, budgets::HEADERS_MAX_BYTES);
    }

    // 2) Enforce hard single HTTP Event total cap: <= 557,056 B (544 KiB) charging all status deltas (P1-03).
    let cap = budgets::NORMALIZED_HTTP_EVENT_MAX_BYTES;
    if event_payload_bytes(ev) > cap {
        let excess = event_payload_bytes(ev) - cap;
        trim_event_body_accounting_for_status(ev, body_key, excess);
    }

    // If still over, shrink headers via valid-JSON shrinking (charging flag cost) or omit headers if < 2 B left.
    if event_payload_bytes(ev) > cap {
        if let Some(headers) = ev.attributes.get(headers_key).cloned() {
            let excess = event_payload_bytes(ev) - cap;
            let flag_cost = if ev.attributes.contains_key(status_keys::PAYLOAD_TRUNCATED) {
                0
            } else {
                TRUNCATED_FLAG_BYTES
            };
            let plain_headers = crate::models::decode_stored_text(&headers).to_owned();
            let remaining_budget = plain_headers
                .len()
                .saturating_sub(excess.saturating_add(flag_cost));
            apply_header_shrink(ev, headers_key, &plain_headers, remaining_budget);
        }
    }

    // Final release-mode hard bound (R2 P1-03): if rogue metadata still pushes this HTTP Event
    // above 544 KiB, trim/drop extra metadata, then fall back to stripping remaining body/headers
    // or shrinking oversized non-essential keys until `event_payload_bytes(ev) <= cap` holds in
    // release builds as well as debug builds.
    if event_payload_bytes(ev) > cap {
        let excess = event_payload_bytes(ev) - cap;
        trim_canonical_event_extra_metadata(ev, &[body_key, headers_key], excess);
    }
    if event_payload_bytes(ev) > cap {
        ev.attributes.remove(headers_key);
        ev.attributes.insert(
            status_keys::PAYLOAD_HEADERS_OMITTED_REASON.to_string(),
            status_keys::OMITTED_BUDGET_EXCEEDED.to_string(),
        );
    }
    if event_payload_bytes(ev) > cap {
        let excess = event_payload_bytes(ev) - cap;
        trim_event_body_accounting_for_status(ev, body_key, excess);
        if event_payload_bytes(ev) > cap {
            ev.attributes.remove(body_key);
        }
    }
    if event_payload_bytes(ev) > cap {
        let excess = event_payload_bytes(ev) - cap;
        force_trim_any_event_attributes(ev, excess);
    }
    debug_assert!(
        event_payload_bytes(ev) <= cap,
        "HTTP event exceeded hard 544 KiB cap: {}",
        event_payload_bytes(ev)
    );
}

/// Release-mode absolute last-resort byte trim guaranteeing an Event never exceeds its hard cap
/// even under adversarial pathological inputs (R2 P1-03).
fn force_trim_any_event_attributes(ev: &mut SpanEvent, mut excess: usize) {
    if excess == 0 {
        return;
    }
    let mut keys: Vec<String> = ev.attributes.keys().cloned().collect();
    keys.sort();
    for key in keys.into_iter().rev() {
        if excess == 0 {
            break;
        }
        let Some(val) = ev.attributes.get(&key).cloned() else {
            continue;
        };
        let plain_len = crate::models::decode_stored_text(&val).len();
        if plain_len > excess {
            let (bounded, _) = truncate_stored_attr_value(&val, plain_len - excess);
            let new_plain = crate::models::decode_stored_text(&bounded).len();
            let saved = plain_len.saturating_sub(new_plain);
            ev.attributes.insert(key, bounded);
            excess = excess.saturating_sub(saved);
        } else {
            let saved = key.len().saturating_add(plain_len);
            ev.attributes.remove(&key);
            excess = excess.saturating_sub(saved);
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

pub(crate) fn event_payload_bytes(ev: &SpanEvent) -> usize {
    ev.attributes
        .iter()
        .map(|(k, v)| {
            k.len()
                .saturating_add(crate::models::decode_stored_text(v).len())
        })
        .sum()
}

/// Enforce the hard Span aggregate observation payload cap (`<= 1,114,112 B = 2 * 544 KiB`) (P1-03).
///
/// Recomputes live byte totals after every stage so newly added status attributes (`payload.truncated`,
/// `payload.omitted_reason`, `payload.headers.omitted_reason`) can never push the span over cap.
/// Returns the count of retained MQ events whose `messaging.message.body` was stripped.
fn enforce_span_aggregate_payload_budget(
    mut http_req: Option<&mut SpanEvent>,
    mut http_resp: Option<&mut SpanEvent>,
    mut db_query: Option<&mut SpanEvent>,
    mut rpc_req: Option<&mut SpanEvent>,
    mut rpc_resp: Option<&mut SpanEvent>,
    mq_events: &mut [SpanEvent],
) -> i64 {
    let cap = budgets::NORMALIZED_SPAN_AGGREGATE_MAX_BYTES;
    let total_bytes = |http_req: &Option<&mut SpanEvent>,
                       http_resp: &Option<&mut SpanEvent>,
                       db_query: &Option<&mut SpanEvent>,
                       rpc_req: &Option<&mut SpanEvent>,
                       rpc_resp: &Option<&mut SpanEvent>,
                       mq_events: &[SpanEvent]|
     -> usize {
        let mut sum = 0usize;
        if let Some(ev) = http_req.as_deref() {
            sum = sum.saturating_add(event_payload_bytes(ev));
        }
        if let Some(ev) = http_resp.as_deref() {
            sum = sum.saturating_add(event_payload_bytes(ev));
        }
        if let Some(ev) = db_query.as_deref() {
            sum = sum.saturating_add(event_payload_bytes(ev));
        }
        if let Some(ev) = rpc_req.as_deref() {
            sum = sum.saturating_add(event_payload_bytes(ev));
        }
        if let Some(ev) = rpc_resp.as_deref() {
            sum = sum.saturating_add(event_payload_bytes(ev));
        }
        for ev in mq_events.iter() {
            sum = sum.saturating_add(event_payload_bytes(ev));
        }
        sum
    };

    if total_bytes(
        &http_req, &http_resp, &db_query, &rpc_req, &rpc_resp, mq_events,
    ) <= cap
    {
        return 0;
    }
    let mut newly_omitted_mq_bodies: i64 = 0;

    // 1) Strip MQ bodies from the tail downwards first (preserves earliest messages in batch).
    for idx in (0..mq_events.len()).rev() {
        if total_bytes(
            &http_req, &http_resp, &db_query, &rpc_req, &rpc_resp, mq_events,
        ) <= cap
        {
            break;
        }
        if mq_events[idx]
            .attributes
            .remove(canonical_events::MESSAGING_MESSAGE_BODY)
            .is_some()
        {
            mq_events[idx].attributes.insert(
                status_keys::PAYLOAD_OMITTED_REASON.to_string(),
                status_keys::OMITTED_BUDGET_EXCEEDED.to_string(),
            );
            newly_omitted_mq_bodies = newly_omitted_mq_bodies.saturating_add(1);
        }
    }

    // 2) Trim non-HTTP and HTTP bodies deterministically, charging net status-key deltas.
    macro_rules! trim_body_stage {
        ($ev_opt:ident, $body_key:expr) => {
            let current = total_bytes(
                &http_req, &http_resp, &db_query, &rpc_req, &rpc_resp, mq_events,
            );
            if current > cap {
                let excess = current - cap;
                if let Some(ev) = $ev_opt.as_deref_mut() {
                    trim_event_body_accounting_for_status(ev, $body_key, excess);
                }
            }
        };
    }

    trim_body_stage!(rpc_resp, canonical_events::RPC_RESPONSE_BODY);
    trim_body_stage!(rpc_req, canonical_events::RPC_REQUEST_BODY);
    trim_body_stage!(db_query, canonical_events::DB_QUERY_TEXT);
    trim_body_stage!(http_resp, canonical_events::HTTP_RESPONSE_BODY);
    trim_body_stage!(http_req, canonical_events::HTTP_REQUEST_BODY);

    // 3) Shrink HTTP headers if still over aggregate cap (valid JSON or headers-only omission).
    macro_rules! trim_headers_stage {
        ($ev_opt:ident, $headers_key:expr) => {
            let current = total_bytes(
                &http_req, &http_resp, &db_query, &rpc_req, &rpc_resp, mq_events,
            );
            if current > cap {
                let excess = current - cap;
                if let Some(ev) = $ev_opt.as_deref_mut() {
                    if let Some(headers) = ev.attributes.get($headers_key).cloned() {
                        let flag_cost =
                            if ev.attributes.contains_key(status_keys::PAYLOAD_TRUNCATED) {
                                0
                            } else {
                                TRUNCATED_FLAG_BYTES
                            };
                        let plain_headers = crate::models::decode_stored_text(&headers).to_owned();
                        let remaining = plain_headers
                            .len()
                            .saturating_sub(excess.saturating_add(flag_cost));
                        apply_header_shrink(ev, $headers_key, &plain_headers, remaining);
                    }
                }
            }
        };
    }

    trim_headers_stage!(http_resp, canonical_events::HTTP_RESPONSE_HEADERS);
    trim_headers_stage!(http_req, canonical_events::HTTP_REQUEST_HEADERS);

    // 4) Final hard bound: trim non-payload extra metadata on canonical events if still over cap.
    macro_rules! trim_extra_stage {
        ($ev_opt:ident, $protected:expr) => {
            let current = total_bytes(
                &http_req, &http_resp, &db_query, &rpc_req, &rpc_resp, mq_events,
            );
            if current > cap {
                let excess = current - cap;
                if let Some(ev) = $ev_opt.as_deref_mut() {
                    trim_canonical_event_extra_metadata(ev, $protected, excess);
                }
            }
        };
    }

    for idx in (0..mq_events.len()).rev() {
        let current = total_bytes(
            &http_req, &http_resp, &db_query, &rpc_req, &rpc_resp, mq_events,
        );
        if current <= cap {
            break;
        }
        trim_canonical_event_extra_metadata(
            &mut mq_events[idx],
            &[
                canonical_events::MESSAGING_MESSAGE_BODY,
                canonical_events::MESSAGING_MESSAGE_INDEX,
                canonical_events::MESSAGING_MESSAGE_ID,
            ],
            current - cap,
        );
    }
    trim_extra_stage!(rpc_resp, &[canonical_events::RPC_RESPONSE_BODY]);
    trim_extra_stage!(rpc_req, &[canonical_events::RPC_REQUEST_BODY]);
    trim_extra_stage!(db_query, &[canonical_events::DB_QUERY_TEXT]);
    trim_extra_stage!(
        http_resp,
        &[
            canonical_events::HTTP_RESPONSE_BODY,
            canonical_events::HTTP_RESPONSE_HEADERS,
        ]
    );
    trim_extra_stage!(
        http_req,
        &[
            canonical_events::HTTP_REQUEST_BODY,
            canonical_events::HTTP_REQUEST_HEADERS,
        ]
    );

    // 5) Release-mode hard aggregate invariant (R2 P1-03): if adversarial protected attributes still
    //    push aggregate bytes over `cap`, shed protected MQ IDs/non-index attrs from tail downwards
    //    and then any remaining event attrs until `total_bytes <= cap` holds unconditionally.
    for idx in (0..mq_events.len()).rev() {
        let current = total_bytes(
            &http_req, &http_resp, &db_query, &rpc_req, &rpc_resp, mq_events,
        );
        if current <= cap {
            break;
        }
        trim_canonical_event_extra_metadata(
            &mut mq_events[idx],
            &[canonical_events::MESSAGING_MESSAGE_INDEX],
            current - cap,
        );
        let after = total_bytes(
            &http_req, &http_resp, &db_query, &rpc_req, &rpc_resp, mq_events,
        );
        if after > cap {
            force_trim_any_event_attributes(&mut mq_events[idx], after - cap);
        }
    }
    macro_rules! force_trim_stage {
        ($ev_opt:ident) => {
            let current = total_bytes(
                &http_req, &http_resp, &db_query, &rpc_req, &rpc_resp, mq_events,
            );
            if current > cap {
                if let Some(ev) = $ev_opt.as_deref_mut() {
                    force_trim_any_event_attributes(ev, current - cap);
                }
            }
        };
    }
    force_trim_stage!(rpc_resp);
    force_trim_stage!(rpc_req);
    force_trim_stage!(db_query);
    force_trim_stage!(http_resp);
    force_trim_stage!(http_req);

    // 6) Release-mode final per-HTTP-Event hard cap enforcement AFTER aggregate trimming (R3 P1-03):
    //    any status flag added during aggregate header/body shrinking can NEVER leave either HTTP
    //    Event above `NORMALIZED_HTTP_EVENT_MAX_BYTES` (557,056 B). `force_trim_any_event_attributes`
    //    is strictly monotonic downward (never inserts keys), preserving `total_bytes <= cap` too.
    let http_cap = budgets::NORMALIZED_HTTP_EVENT_MAX_BYTES;
    if let Some(ev) = http_resp.as_deref_mut() {
        if event_payload_bytes(ev) > http_cap {
            let excess = event_payload_bytes(ev) - http_cap;
            trim_canonical_event_extra_metadata(
                ev,
                &[
                    canonical_events::HTTP_RESPONSE_BODY,
                    canonical_events::HTTP_RESPONSE_HEADERS,
                ],
                excess,
            );
        }
        if event_payload_bytes(ev) > http_cap {
            force_trim_any_event_attributes(ev, event_payload_bytes(ev) - http_cap);
        }
    }
    if let Some(ev) = http_req.as_deref_mut() {
        if event_payload_bytes(ev) > http_cap {
            let excess = event_payload_bytes(ev) - http_cap;
            trim_canonical_event_extra_metadata(
                ev,
                &[
                    canonical_events::HTTP_REQUEST_BODY,
                    canonical_events::HTTP_REQUEST_HEADERS,
                ],
                excess,
            );
        }
        if event_payload_bytes(ev) > http_cap {
            force_trim_any_event_attributes(ev, event_payload_bytes(ev) - http_cap);
        }
    }

    debug_assert!(
        http_req
            .as_deref()
            .is_none_or(|ev| event_payload_bytes(ev) <= http_cap),
        "HTTP request event exceeded hard 544 KiB cap after aggregate pass"
    );
    debug_assert!(
        http_resp
            .as_deref()
            .is_none_or(|ev| event_payload_bytes(ev) <= http_cap),
        "HTTP response event exceeded hard 544 KiB cap after aggregate pass"
    );
    debug_assert!(
        total_bytes(&http_req, &http_resp, &db_query, &rpc_req, &rpc_resp, mq_events) <= cap,
        "span aggregate payload exceeded hard cap {cap}"
    );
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

fn is_protected_resource_attribute(key: &str) -> bool {
    key == "service.name"
        || key == "service.version"
        || key == "softprobe.telemetry.schema"
        || key == visibility::OBS_MODE_KEY
        || visibility::REPLAY_MODE_KEYS.contains(&key)
        || visibility::REPLAY_ID_KEYS.contains(&key)
        || visibility::REPLAY_ENVIRONMENT_KEYS.contains(&key)
        || key == "session.id"
        || key == "sp.session.id"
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

fn enforce_normalized_resource_attr_cap(attrs: &mut HashMap<String, String>) {
    if attrs.len() <= budgets::NORMALIZED_MAX_ATTRIBUTES {
        return;
    }
    let to_drop = attrs.len() - budgets::NORMALIZED_MAX_ATTRIBUTES;
    let mut droppable: Vec<String> = attrs
        .keys()
        .filter(|k| !is_protected_resource_attribute(k))
        .cloned()
        .collect();
    droppable.sort();
    for key in droppable.into_iter().rev().take(to_drop) {
        attrs.remove(&key);
    }
}
