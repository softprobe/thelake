//! Centralized `softprobe.telemetry.v1` payload policy, ingest provenance, and protocol constants.
//!
//! Enforces three gates across the runtime:
//! 1. **Write gate**: `tag_index` / `tag_value_index` admission across Span, Resource, Event, and Link sources.
//! 2. **Promotion gate**: blocks unauthorized legacy Target source keys and enforces recording-only column isolation.
//! 3. **Read gate**: defense-in-depth filtering on tag discovery and observation payload suppression.

use std::fmt;

/// Protocol schema version wire hint (`resource_attributes['softprobe.telemetry.schema']`).
/// Wire-format hint only; NEVER trusted for provenance or recording eligibility.
pub const PROTOCOL_SCHEMA_VERSION: &str = "softprobe.telemetry.v1";

/// Physical catalog/schema clean-cutover control marker key & value (§1.4.1).
pub const CATALOG_SCHEMA_MARKER_KEY: &str = "softprobe_schema_version";
pub const CATALOG_SCHEMA_MARKER_VALUE: &str = "telemetry.v1";

/// Infrastructure-owned physical base column on `traces`.
pub const INGEST_PROVENANCE_COLUMN: &str = "ingest_provenance";

/// Canonical `session.id` byte bounds (printable non-whitespace ASCII `0x21..=0x7E`, `1..=128` B).
pub const SESSION_ID_ASCII_MIN: u8 = 0x21;
pub const SESSION_ID_ASCII_MAX: u8 = 0x7E;
pub const SESSION_ID_MIN_BYTES: usize = 1;
pub const SESSION_ID_MAX_BYTES: usize = 128;

/// Trusted two-state physical ingest provenance stored in `traces.ingest_provenance VARCHAR NOT NULL`.
///
/// Assigned strictly by the authenticated ingest gateway/route — caller OTLP attributes and
/// custom promotions are never allowed to supply or override this value.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize, Default,
)]
pub enum IngestProvenance {
    /// Granted solely by the dedicated authenticated recording route/credentials.
    AuthorizedRecording,
    /// Assigned to all ordinary observation OTLP traffic and generic forwarders.
    #[default]
    Observation,
}

/// Complete-inbound pre-truncation MQ first-message (`index == 0`) eligibility captured during
/// Step 3 normalization so Step 5 telemetry & business promotions cannot lose duplicate-`index=0`
/// (position 65+) or Branch 0 omission-count failure evidence after 64-event cardinality reduction
/// or `messaging.batch.omitted_body_count` settlement (R9 P1-20a/b).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum MqFirstMessageEligibility {
    /// Un-normalized row/span (e.g., direct unit-test construction or `AuthorizedRecording`):
    /// infer strictly from the row's attributes and complete event slice (enforcing all 4 Branch 0 conditions).
    #[default]
    Infer,
    /// Normalized Branch 0 (all 4 frozen §4.1.A line 230 conditions met on complete inbound input):
    /// compliant single unindexed or explicit `index == 0` Event is eligible.
    Branch0Eligible,
    /// Normalized Branch A (or Branch B where every inbound MQ Event had a valid non-negative integer
    /// index and `index == 0` appeared strictly once): ONLY explicit `index == 0` is eligible.
    ExplicitIndexZeroOnly,
    /// Normalized Branch B where inbound `index == 0` was missing or duplicated (even if discarded
    /// at position 65+) or any inbound Event was unindexed/malformed: promotion MUST return `None`.
    Disqualified,
}

impl MqFirstMessageEligibility {
    pub const fn as_attr_value(self) -> &'static str {
        match self {
            Self::Infer => "infer",
            Self::Branch0Eligible => "branch0",
            Self::ExplicitIndexZeroOnly => "explicit_index_zero",
            Self::Disqualified => "disqualified",
        }
    }

    pub fn from_span_attrs(attrs: &std::collections::HashMap<String, String>) -> Self {
        match attrs
            .get(crate::models::span::MQ_FIRST_MESSAGE_ELIGIBILITY_ATTRIBUTE)
            .map(|raw| crate::models::decode_stored_text(raw))
        {
            Some("branch0") => Self::Branch0Eligible,
            Some("explicit_index_zero") => Self::ExplicitIndexZeroOnly,
            Some("disqualified") => Self::Disqualified,
            _ => Self::Infer,
        }
    }
}

/// Aggregated two-pass observation payload suppression flags collected across Span capture
/// attributes, persisted `__softprobe.omitted.*` internal flags, and ALL Span Events before
/// scrubbing any Event or attribute bag (R4/R5 P0-04).
#[derive(Debug, Clone, Copy, Default)]
pub struct ObservationSuppressionFlags {
    pub global_suppressed: bool,
    pub headers_disabled: bool,
    pub req_body_omitted: bool,
    pub req_headers_omitted: bool,
    pub resp_body_omitted: bool,
    pub resp_headers_omitted: bool,
    pub db_body_omitted: bool,
    pub rpc_req_body_omitted: bool,
    pub rpc_resp_body_omitted: bool,
    pub mq_body_omitted: bool,
}

impl ObservationSuppressionFlags {
    /// Merge persisted internal `__softprobe.omitted.*` flags from `attributes` so summary rows
    /// (which intentionally omit `events`) still enforce full Event-level omission authority
    /// (R5 P0-07, R5 P1-21).
    pub fn merge_internal_omission_flag(&mut self, key: &str, value: &str) {
        if !value.trim().eq_ignore_ascii_case("true") {
            return;
        }
        use crate::models::span::*;
        match key {
            OMITTED_HTTP_REQ_BODY_ATTRIBUTE => self.req_body_omitted = true,
            OMITTED_HTTP_REQ_HEADERS_ATTRIBUTE => self.req_headers_omitted = true,
            OMITTED_HTTP_RESP_BODY_ATTRIBUTE => self.resp_body_omitted = true,
            OMITTED_HTTP_RESP_HEADERS_ATTRIBUTE => self.resp_headers_omitted = true,
            OMITTED_DB_BODY_ATTRIBUTE => self.db_body_omitted = true,
            OMITTED_RPC_REQ_BODY_ATTRIBUTE => self.rpc_req_body_omitted = true,
            OMITTED_RPC_RESP_BODY_ATTRIBUTE => self.rpc_resp_body_omitted = true,
            OMITTED_MQ_BODY_ATTRIBUTE => self.mq_body_omitted = true,
            _ => {}
        }
    }
}

impl IngestProvenance {
    pub const AUTHORIZED_RECORDING_STR: &'static str = "AUTHORIZED_RECORDING";
    pub const OBSERVATION_STR: &'static str = "OBSERVATION";

    pub const ALL_VALUES: &'static [&'static str] =
        &[Self::AUTHORIZED_RECORDING_STR, Self::OBSERVATION_STR];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AuthorizedRecording => Self::AUTHORIZED_RECORDING_STR,
            Self::Observation => Self::OBSERVATION_STR,
        }
    }

    pub fn from_exact_str(raw: &str) -> Option<Self> {
        match raw {
            Self::AUTHORIZED_RECORDING_STR => Some(Self::AuthorizedRecording),
            Self::OBSERVATION_STR => Some(Self::Observation),
            _ => None,
        }
    }

    pub const fn is_authorized_recording(self) -> bool {
        matches!(self, Self::AuthorizedRecording)
    }

    pub const fn is_observation(self) -> bool {
        matches!(self, Self::Observation)
    }
}

impl fmt::Display for IngestProvenance {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Tag attribute source evaluated by Gate 1 (`PayloadPolicy::allow_tag_key`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TagSource {
    Span,
    Resource,
    Event,
    Link,
}

/// Receiver-side decode & post-normalization observation budgets (§4.1.A).
pub mod budgets {
    // Raw OTLP decode anti-OOM limits (Step 1)
    pub const RAW_DECODE_MAX_ATTRIBUTES: usize = 512;
    pub const RAW_DECODE_MAX_EVENTS: usize = 256;
    pub const RAW_DECODE_MAX_VALUE_BYTES: usize = 1_048_576; // 1 MiB

    // Normalized observation limits (Step 3)
    pub const NORMALIZED_MAX_ATTRIBUTES: usize = 256;
    pub const NORMALIZED_MAX_EVENTS: usize = 128;
    pub const NORMALIZED_MAX_MQ_EVENTS: usize = 64;
    pub const NORMALIZED_DEFAULT_VALUE_MAX_BYTES: usize = 524_288; // 512 KiB
    pub const NORMALIZED_HTTP_EVENT_MAX_BYTES: usize = 557_056; // 544 KiB = 512 KiB Body + 16 KiB Headers + 16 KiB metadata headroom
    pub const NORMALIZED_SPAN_AGGREGATE_MAX_BYTES: usize = 1_114_112; // 2 * 544 KiB
    pub const HEADERS_MAX_BYTES: usize = 16_384; // 16 KiB per side
}

/// Authoritative observation visibility & replay exclusion keys (§1.2).
pub mod visibility {
    pub const OBS_MODE_KEY: &str = "sp.obs.mode";
    pub const OBS_MODE_ALLOWED_VISIBLE: &str = "legacy";

    pub const REPLAY_ID_KEYS: &[&str] = &[
        "record_replay_id",
        "sp_replay_id",
        "sp.replay.id",
        "sp.replay_id",
        "sp.record.replay_id",
        "sp.rec.replay_id",
    ];

    pub const REPLAY_ENVIRONMENT_KEYS: &[&str] = &[
        "record_environment",
        "sp_record_environment",
        "sp.record.environment",
        "sp.rec.env",
    ];

    pub const REPLAY_MODE_KEYS: &[&str] = &["sp.mode", "sp_mode"];

    pub const REPLAY_MODE_VALUES: &[&str] = &["replay", "full-replay"];
}

/// Payload status & suppression attribute keys (§3.2).
pub mod status_keys {
    pub const PAYLOAD_CAPTURE: &str = "payload.capture";
    pub const PAYLOAD_HEADERS_CAPTURE: &str = "payload.headers.capture";
    pub const PAYLOAD_OMITTED_REASON: &str = "payload.omitted_reason";
    pub const PAYLOAD_HEADERS_OMITTED_REASON: &str = "payload.headers.omitted_reason";
    pub const PAYLOAD_TRUNCATED: &str = "payload.truncated";
    pub const PAYLOAD_REDACTED: &str = "payload.redacted";

    pub const CAPTURE_DISABLED: &str = "disabled";
    pub const CAPTURE_POLICY_SUPPRESSED: &str = "policy_suppressed";
    pub const OMITTED_BUDGET_EXCEEDED: &str = "budget_exceeded";
}

/// Canonical v1 Span Event names and attribute keys (§3.1).
pub mod canonical_events {
    pub const HTTP_REQUEST: &str = "http.request";
    pub const HTTP_REQUEST_BODY: &str = "http.request.body";
    pub const HTTP_REQUEST_HEADERS: &str = "http.request.headers";

    pub const HTTP_RESPONSE: &str = "http.response";
    pub const HTTP_RESPONSE_BODY: &str = "http.response.body";
    pub const HTTP_RESPONSE_HEADERS: &str = "http.response.headers";

    pub const DB_QUERY: &str = "db.query";
    pub const DB_QUERY_TEXT: &str = "db.query.text";

    pub const RPC_REQUEST: &str = "rpc.request";
    pub const RPC_REQUEST_BODY: &str = "rpc.request.body";

    pub const RPC_RESPONSE: &str = "rpc.response";
    pub const RPC_RESPONSE_BODY: &str = "rpc.response.body";

    pub const MESSAGING_MESSAGE: &str = "messaging.message";
    pub const MESSAGING_MESSAGE_BODY: &str = "messaging.message.body";
    pub const MESSAGING_MESSAGE_INDEX: &str = "messaging.message.index";
    pub const MESSAGING_MESSAGE_ID: &str = "messaging.message.id";
    pub const MESSAGING_BATCH_MESSAGE_COUNT: &str = "messaging.batch.message_count";
    pub const MESSAGING_BATCH_OMITTED_BODY_COUNT: &str = "messaging.batch.omitted_body_count";

    pub const ALL_NAMES: &[&str] = &[
        HTTP_REQUEST,
        HTTP_RESPONSE,
        DB_QUERY,
        RPC_REQUEST,
        RPC_RESPONSE,
        MESSAGING_MESSAGE,
    ];
}

/// Centralized 3-gate `PayloadPolicy` (write, promotion, read).
pub struct PayloadPolicy;

impl PayloadPolicy {
    /// Single source of truth for the frozen 8-key HTTP body alias → physical column mapping (§4.1.C).
    /// Request aliases appear first (indices 0..4), response aliases second (indices 4..8),
    /// each in strict precedence order (short canonical key first).
    pub const HTTP_BODY_ALIAS_SPECS: &'static [(&'static str, &'static str)] = &[
        ("http.request.body", "http_request_body"),
        ("http.request.body.content", "http_request_body"),
        ("http.request_body", "http_request_body"),
        ("sp.http.request.body", "http_request_body"),
        ("http.response.body", "http_response_body"),
        ("http.response.body.content", "http_response_body"),
        ("http.response_body", "http_response_body"),
        ("sp.http.response.body", "http_response_body"),
    ];

    /// Shared 4-key HTTP request body aliases in precedence order (derived from `HTTP_BODY_ALIAS_SPECS`).
    pub const HTTP_REQUEST_BODY_ALIASES: &'static [&'static str] = &[
        Self::HTTP_BODY_ALIAS_SPECS[0].0,
        Self::HTTP_BODY_ALIAS_SPECS[1].0,
        Self::HTTP_BODY_ALIAS_SPECS[2].0,
        Self::HTTP_BODY_ALIAS_SPECS[3].0,
    ];

    /// Shared 4-key HTTP response body aliases in precedence order (derived from `HTTP_BODY_ALIAS_SPECS`).
    pub const HTTP_RESPONSE_BODY_ALIASES: &'static [&'static str] = &[
        Self::HTTP_BODY_ALIAS_SPECS[4].0,
        Self::HTTP_BODY_ALIAS_SPECS[5].0,
        Self::HTTP_BODY_ALIAS_SPECS[6].0,
        Self::HTTP_BODY_ALIAS_SPECS[7].0,
    ];

    /// Frozen 8-key shared HTTP body alias table used by normalization, TraceQL 3-stage routing,
    /// promotion canonical lookup, and read-side normalization (§4.1.C; derived from `HTTP_BODY_ALIAS_SPECS`).
    pub const HTTP_BODY_ALIASES: &'static [&'static str] = &[
        Self::HTTP_BODY_ALIAS_SPECS[0].0,
        Self::HTTP_BODY_ALIAS_SPECS[1].0,
        Self::HTTP_BODY_ALIAS_SPECS[2].0,
        Self::HTTP_BODY_ALIAS_SPECS[3].0,
        Self::HTTP_BODY_ALIAS_SPECS[4].0,
        Self::HTTP_BODY_ALIAS_SPECS[5].0,
        Self::HTTP_BODY_ALIAS_SPECS[6].0,
        Self::HTTP_BODY_ALIAS_SPECS[7].0,
    ];

    /// All 15 legacy payload attribute keys migrated into canonical Span Events and stripped from
    /// normalized observation `span.attributes` (§4.1.A Step 3 & Step 6; HTTP body keys derived
    /// from `HTTP_BODY_ALIAS_SPECS`).
    pub const LEGACY_PAYLOAD_ATTRIBUTES: &'static [&'static str] = &[
        Self::HTTP_BODY_ALIAS_SPECS[0].0,
        Self::HTTP_BODY_ALIAS_SPECS[1].0,
        Self::HTTP_BODY_ALIAS_SPECS[2].0,
        Self::HTTP_BODY_ALIAS_SPECS[3].0,
        canonical_events::HTTP_REQUEST_HEADERS,
        Self::HTTP_BODY_ALIAS_SPECS[4].0,
        Self::HTTP_BODY_ALIAS_SPECS[5].0,
        Self::HTTP_BODY_ALIAS_SPECS[6].0,
        Self::HTTP_BODY_ALIAS_SPECS[7].0,
        canonical_events::HTTP_RESPONSE_HEADERS,
        canonical_events::DB_QUERY_TEXT,
        "db.statement",
        canonical_events::RPC_REQUEST_BODY,
        canonical_events::RPC_RESPONSE_BODY,
        canonical_events::MESSAGING_MESSAGE_BODY,
    ];

    /// All 6 unauthorized legacy Target attribute keys stripped from `Observation` spans before
    /// Step 5 promotion and blocked by the promotion gate (§4.1.A Step 3 & Step 5).
    pub const UNAUTHORIZED_TARGET_ATTRIBUTES: &'static [&'static str] = &[
        "sp_target_request_json",
        "sp_target_response_json",
        "sp.target.request.json",
        "sp.target.response.json",
        "sp_target_req",
        "sp_target_resp",
    ];

    /// Dedicated request-side Target aliases scrubbed on read-side observation suppression (R2 P0-04).
    pub const SUPPRESSED_REQUEST_TARGET_KEYS: &'static [&'static str] = &[
        "sp_target_request_json",
        "sp.target.request.json",
        "sp_target_req",
        "sp.target.req",
        "sp_request_body",
    ];

    /// Dedicated response-side Target aliases scrubbed on read-side observation suppression (R2 P0-04).
    pub const SUPPRESSED_RESPONSE_TARGET_KEYS: &'static [&'static str] = &[
        "sp_target_response_json",
        "sp.target.response.json",
        "sp_target_resp",
        "sp.target.resp",
        "sp_response_body",
    ];

    /// True if `key` is a payload or dedicated Target key that MUST be scrubbed from observation
    /// detail views whenever global payload suppression (`payload.capture` = `disabled` /
    /// `policy_suppressed`) applies (§1.2, §3.2, §4.1.B, R2 P0-04).
    pub fn is_suppressed_read_payload_or_target_key(key: &str) -> bool {
        Self::is_legacy_payload_attribute(key)
            || Self::UNAUTHORIZED_TARGET_ATTRIBUTES.contains(&key)
            || Self::SUPPRESSED_REQUEST_TARGET_KEYS.contains(&key)
            || Self::SUPPRESSED_RESPONSE_TARGET_KEYS.contains(&key)
    }

    pub fn is_suppressed_request_body_or_target_key(key: &str) -> bool {
        Self::HTTP_REQUEST_BODY_ALIASES.contains(&key)
            || Self::SUPPRESSED_REQUEST_TARGET_KEYS.contains(&key)
    }

    pub fn is_suppressed_response_body_or_target_key(key: &str) -> bool {
        Self::HTTP_RESPONSE_BODY_ALIASES.contains(&key)
            || Self::SUPPRESSED_RESPONSE_TARGET_KEYS.contains(&key)
    }

    pub fn is_suppressed_db_payload_key(key: &str) -> bool {
        key == canonical_events::DB_QUERY_TEXT || key == "db.statement"
    }

    pub fn is_suppressed_rpc_request_payload_key(key: &str) -> bool {
        key == canonical_events::RPC_REQUEST_BODY
            || Self::SUPPRESSED_REQUEST_TARGET_KEYS.contains(&key)
    }

    pub fn is_suppressed_rpc_response_payload_key(key: &str) -> bool {
        key == canonical_events::RPC_RESPONSE_BODY
            || Self::SUPPRESSED_RESPONSE_TARGET_KEYS.contains(&key)
    }

    /// Aggregated two-pass observation payload suppression flags applied across ALL exposed
    /// attribute bags (`attributes`, `resource_attributes`, `instrumentation_scope.attributes`,
    /// `links[*].attributes`) and Events (R2/R3/R4/R6 P0-04, P2-05).
    /// Always removes the internal `__softprobe.omitted.*` namespace from every exposed container.
    pub fn should_scrub_attribute_bag_key(flags: &ObservationSuppressionFlags, key: &str) -> bool {
        if crate::models::span::is_persisted_omission_attribute(key)
            || key == crate::models::span::MQ_FIRST_MESSAGE_ELIGIBILITY_ATTRIBUTE
        {
            return true;
        }
        if flags.global_suppressed {
            return Self::is_suppressed_read_payload_or_target_key(key);
        }
        if (flags.headers_disabled || flags.req_headers_omitted)
            && key == canonical_events::HTTP_REQUEST_HEADERS
        {
            return true;
        }
        if (flags.headers_disabled || flags.resp_headers_omitted)
            && key == canonical_events::HTTP_RESPONSE_HEADERS
        {
            return true;
        }
        if flags.req_body_omitted && Self::is_suppressed_request_body_or_target_key(key) {
            return true;
        }
        if flags.resp_body_omitted && Self::is_suppressed_response_body_or_target_key(key) {
            return true;
        }
        if flags.db_body_omitted && Self::is_suppressed_db_payload_key(key) {
            return true;
        }
        if flags.rpc_req_body_omitted && Self::is_suppressed_rpc_request_payload_key(key) {
            return true;
        }
        if flags.rpc_resp_body_omitted && Self::is_suppressed_rpc_response_payload_key(key) {
            return true;
        }
        if flags.mq_body_omitted && key == canonical_events::MESSAGING_MESSAGE_BODY {
            return true;
        }
        false
    }

    /// Scrub an OTLP JSON attribute container (`Object` map, `Array` of `{"key": ...}` KeyValues,
    /// or JSON-encoded string of either) using `flags` (R4 P0-04).
    pub fn scrub_otlp_json_attribute_container(
        val: &mut serde_json::Value,
        flags: &ObservationSuppressionFlags,
    ) {
        match val {
            serde_json::Value::Object(map) => {
                map.retain(|k, _| !Self::should_scrub_attribute_bag_key(flags, k));
            }
            serde_json::Value::Array(items) => {
                items.retain(|item| {
                    item.get("key")
                        .and_then(serde_json::Value::as_str)
                        .is_none_or(|k| !Self::should_scrub_attribute_bag_key(flags, k))
                });
            }
            serde_json::Value::String(encoded) => {
                if let Ok(mut parsed) = serde_json::from_str::<serde_json::Value>(encoded) {
                    if parsed.is_object() || parsed.is_array() {
                        Self::scrub_otlp_json_attribute_container(&mut parsed, flags);
                        if let Ok(reencoded) = serde_json::to_string(&parsed) {
                            *encoded = reencoded;
                        }
                    }
                }
            }
            _ => {}
        }
    }

    /// Scrub `attributes` inside an `instrumentation_scope` JSON object or JSON-encoded string (R4 P0-04).
    pub fn scrub_instrumentation_scope_value(
        scope: &mut serde_json::Value,
        flags: &ObservationSuppressionFlags,
    ) {
        match scope {
            serde_json::Value::Object(obj) => {
                if let Some(attrs) = obj.get_mut("attributes") {
                    Self::scrub_otlp_json_attribute_container(attrs, flags);
                }
            }
            serde_json::Value::String(encoded) => {
                if let Ok(mut parsed) = serde_json::from_str::<serde_json::Value>(encoded) {
                    if parsed.is_object() {
                        Self::scrub_instrumentation_scope_value(&mut parsed, flags);
                        if let Ok(reencoded) = serde_json::to_string(&parsed) {
                            *encoded = reencoded;
                        }
                    }
                }
            }
            _ => {}
        }
    }

    /// Scrub `attributes` inside every Link element of a `links` JSON array or slice (R4 P0-04).
    pub fn scrub_links_slice(links: &mut [serde_json::Value], flags: &ObservationSuppressionFlags) {
        for link in links.iter_mut() {
            if let Some(obj) = link.as_object_mut() {
                if let Some(attrs) = obj.get_mut("attributes") {
                    Self::scrub_otlp_json_attribute_container(attrs, flags);
                }
            }
        }
    }

    /// Scrub `links` when stored as a JSON `Value` (either `Array` or JSON-encoded `String`) (R4 P0-04).
    pub fn scrub_links_value(links: &mut serde_json::Value, flags: &ObservationSuppressionFlags) {
        match links {
            serde_json::Value::Array(items) => Self::scrub_links_slice(items, flags),
            serde_json::Value::String(encoded) => {
                if let Ok(mut parsed) = serde_json::from_str::<serde_json::Value>(encoded) {
                    if let Some(items) = parsed.as_array_mut() {
                        Self::scrub_links_slice(items, flags);
                        if let Ok(reencoded) = serde_json::to_string(&parsed) {
                            *encoded = reencoded;
                        }
                    }
                }
            }
            _ => {}
        }
    }

    /// Recording category discriminator attribute keys stripped from `Observation` spans before
    /// Step 5 promotion (§1.2, §4.1.A Step 3).
    pub const RECORDING_CATEGORY_ATTRIBUTE_KEYS: &'static [&'static str] =
        &["sp_category_type", "sp.category.type"];

    /// All 12 `mocker-v1` recording-owned promoted columns forced physical `NULL` on `Observation`
    /// rows (§1.2, §4.1.A Step 5).
    pub const MOCKER_RECORDING_PROMOTED_COLUMNS: &'static [&'static str] = &[
        "record_category",
        "record_operation",
        "record_id",
        "record_environment",
        "record_version",
        "record_creation_time",
        "mocker_id",
        "record_replay_id",
        "record_transaction_id",
        "record_expiration_time",
        "update_time",
        "record_ghost",
    ];

    /// All 6 payload status / suppression / omission keys that must NEVER enter `tag_index` (§3.2, §4.2).
    pub const PAYLOAD_STATUS_KEYS: &'static [&'static str] = &[
        status_keys::PAYLOAD_CAPTURE,
        status_keys::PAYLOAD_HEADERS_CAPTURE,
        status_keys::PAYLOAD_OMITTED_REASON,
        status_keys::PAYLOAD_HEADERS_OMITTED_REASON,
        status_keys::PAYLOAD_TRUNCATED,
        status_keys::PAYLOAD_REDACTED,
    ];

    /// Additional non-payload-table oversized / blob keys blocked from tag indexing.
    pub const EXTRA_BLOCKED_TAG_KEYS: &'static [&'static str] = &[
        INGEST_PROVENANCE_COLUMN,
        "gen_ai.input.messages",
        "gen_ai.output.messages",
        "gen_ai.prompt",
        "gen_ai.completion",
        "sp.rrweb.events",
        "sp.recording.events",
        "sp_tags_json",
    ];

    /// Explicit low-cardinality metadata whitelist for Span Event tag indexing (§4.2).
    /// Any Event attribute key outside this whitelist is rejected by Gate 1.
    pub const ALLOWED_EVENT_TAG_KEYS: &'static [&'static str] = &[
        "exception.type",
        "exception.message",
        "exception.escaped",
        "event.name",
        "event.domain",
        "otel.status_code",
        "error.type",
        "messaging.message.index",
    ];

    /// Map any of the 8 shared HTTP body aliases to its physical column on `traces`.
    pub fn http_body_physical_column(key: &str) -> Option<&'static str> {
        Self::HTTP_BODY_ALIAS_SPECS
            .iter()
            .find_map(|&(alias, col)| (alias == key).then_some(col))
    }

    pub fn is_http_body_alias(key: &str) -> bool {
        Self::http_body_physical_column(key).is_some()
    }

    pub fn is_legacy_payload_attribute(key: &str) -> bool {
        Self::LEGACY_PAYLOAD_ATTRIBUTES.contains(&key)
    }

    pub fn is_unauthorized_target_attribute(key: &str) -> bool {
        Self::UNAUTHORIZED_TARGET_ATTRIBUTES.contains(&key)
    }

    pub fn is_recording_category_attribute(key: &str) -> bool {
        Self::RECORDING_CATEGORY_ATTRIBUTE_KEYS.contains(&key)
    }

    pub fn is_recording_only_promoted_column(column_name: &str) -> bool {
        Self::MOCKER_RECORDING_PROMOTED_COLUMNS
            .iter()
            .any(|col| col.eq_ignore_ascii_case(column_name))
    }

    pub fn is_payload_status_key(key: &str) -> bool {
        Self::PAYLOAD_STATUS_KEYS.contains(&key)
    }

    pub fn is_canonical_event_name(name: &str) -> bool {
        canonical_events::ALL_NAMES.contains(&name)
    }

    pub fn is_global_payload_suppressed_value(value: &str) -> bool {
        matches!(
            value,
            status_keys::CAPTURE_DISABLED | status_keys::CAPTURE_POLICY_SUPPRESSED
        )
    }

    pub fn is_headers_capture_disabled_value(value: &str) -> bool {
        value == status_keys::CAPTURE_DISABLED
    }

    /// True if `key` is never permitted in tag discovery / tag_index across any source.
    fn is_globally_blocked_tag_key(key: &str) -> bool {
        if key.is_empty()
            || key.starts_with(crate::models::span::RESERVED_ATTRIBUTE_PREFIX)
            || Self::is_legacy_payload_attribute(key)
            || Self::is_unauthorized_target_attribute(key)
            || Self::is_payload_status_key(key)
            || Self::EXTRA_BLOCKED_TAG_KEYS.contains(&key)
        {
            return true;
        }
        // Strip leading `link.` / `event.` qualifier to block aliased payload/target/status keys too.
        if let Some(rest) = key
            .strip_prefix("event.")
            .or_else(|| key.strip_prefix("link."))
        {
            if rest.starts_with(crate::models::span::RESERVED_ATTRIBUTE_PREFIX)
                || Self::is_legacy_payload_attribute(rest)
                || Self::is_unauthorized_target_attribute(rest)
                || Self::is_payload_status_key(rest)
                || Self::EXTRA_BLOCKED_TAG_KEYS.contains(&rest)
            {
                return true;
            }
        }
        false
    }

    /// Gate 1 (Write): decide whether a tag key from `source` may enter `tag_index` / `tag_value_index`.
    pub fn allow_tag_key(source: TagSource, key: &str) -> bool {
        if Self::is_globally_blocked_tag_key(key) {
            return false;
        }
        match source {
            TagSource::Event => Self::ALLOWED_EVENT_TAG_KEYS.contains(&key),
            TagSource::Span | TagSource::Resource | TagSource::Link => true,
        }
    }

    /// Gate 1 (Write): decide whether a `(key, value)` pair from `source` may enter `tag_value_index`.
    pub fn allow_tag_value(source: TagSource, key: &str, value: &str, max_bytes: usize) -> bool {
        Self::allow_tag_key(source, key) && !value.trim().is_empty() && value.len() <= max_bytes
    }

    /// Gate 2 (Promotion): block unauthorized Target source keys on `Observation` spans.
    pub fn is_blocked_observation_promotion_source(key: &str) -> bool {
        Self::is_unauthorized_target_attribute(key)
            || Self::is_recording_category_attribute(key)
            || key.eq_ignore_ascii_case(INGEST_PROVENANCE_COLUMN)
    }

    /// Gate 3 (Read): defense-in-depth filter before returning tag names to callers.
    pub fn allow_read_tag_key(key: &str) -> bool {
        !Self::is_globally_blocked_tag_key(key)
    }

    /// Gate 3 (Read): defense-in-depth filter before returning tag values to callers.
    pub fn allow_read_tag_value(key: &str, value: &str) -> bool {
        Self::allow_read_tag_key(key) && !value.is_empty()
    }
}
