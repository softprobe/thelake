use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD, URL_SAFE, URL_SAFE_NO_PAD};
use base64::Engine;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::any_value::Value as ProtoAnyValue;
use opentelemetry_proto::tonic::common::v1::{
    AnyValue, ArrayValue, InstrumentationScope, KeyValue, KeyValueList,
};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::resource::v1::Resource;
use opentelemetry_proto::tonic::trace::v1::span::{Event, Link};
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span, Status};
use serde::de::{self, Deserializer, SeqAccess, Visitor};
use serde::Deserialize;
use std::fmt;

pub(crate) fn decode_otlp_traces_json(
    body: &[u8],
) -> serde_json::Result<ExportTraceServiceRequest> {
    let parsed: JsonExportTraceServiceRequest = serde_json::from_slice(body)?;
    Ok(parsed.into_proto())
}

pub(crate) fn decode_otlp_logs_json(body: &[u8]) -> serde_json::Result<ExportLogsServiceRequest> {
    let parsed: JsonExportLogsServiceRequest = serde_json::from_slice(body)?;
    Ok(parsed.into_proto())
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct JsonExportTraceServiceRequest {
    resource_spans: Vec<JsonResourceSpans>,
}

impl JsonExportTraceServiceRequest {
    fn into_proto(self) -> ExportTraceServiceRequest {
        ExportTraceServiceRequest {
            resource_spans: self
                .resource_spans
                .into_iter()
                .map(JsonResourceSpans::into_proto)
                .collect(),
        }
    }
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct JsonExportLogsServiceRequest {
    resource_logs: Vec<JsonResourceLogs>,
}

impl JsonExportLogsServiceRequest {
    fn into_proto(self) -> ExportLogsServiceRequest {
        ExportLogsServiceRequest {
            resource_logs: self
                .resource_logs
                .into_iter()
                .map(JsonResourceLogs::into_proto)
                .collect(),
        }
    }
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct JsonResource {
    attributes: Vec<JsonKeyValue>,
    dropped_attributes_count: u32,
}

impl JsonResource {
    fn into_proto(self) -> Resource {
        Resource {
            attributes: self
                .attributes
                .into_iter()
                .map(JsonKeyValue::into_proto)
                .collect(),
            dropped_attributes_count: self.dropped_attributes_count,
            ..Default::default()
        }
    }
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct JsonInstrumentationScope {
    name: String,
    version: String,
    attributes: Vec<JsonKeyValue>,
    dropped_attributes_count: u32,
}

impl JsonInstrumentationScope {
    fn into_proto(self) -> InstrumentationScope {
        InstrumentationScope {
            name: self.name,
            version: self.version,
            attributes: self
                .attributes
                .into_iter()
                .map(JsonKeyValue::into_proto)
                .collect(),
            dropped_attributes_count: self.dropped_attributes_count,
        }
    }
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct JsonResourceSpans {
    resource: Option<JsonResource>,
    scope_spans: Vec<JsonScopeSpans>,
    schema_url: String,
}

impl JsonResourceSpans {
    fn into_proto(self) -> ResourceSpans {
        ResourceSpans {
            resource: self.resource.map(JsonResource::into_proto),
            scope_spans: self
                .scope_spans
                .into_iter()
                .map(JsonScopeSpans::into_proto)
                .collect(),
            schema_url: self.schema_url,
        }
    }
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct JsonScopeSpans {
    scope: Option<JsonInstrumentationScope>,
    spans: Vec<JsonSpan>,
    schema_url: String,
}

impl JsonScopeSpans {
    fn into_proto(self) -> ScopeSpans {
        ScopeSpans {
            scope: self.scope.map(JsonInstrumentationScope::into_proto),
            spans: self.spans.into_iter().map(JsonSpan::into_proto).collect(),
            schema_url: self.schema_url,
        }
    }
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct JsonSpan {
    trace_id: JsonHexBytes,
    span_id: JsonHexBytes,
    trace_state: String,
    parent_span_id: JsonHexBytes,
    flags: u32,
    name: String,
    kind: JsonEnumI32,
    start_time_unix_nano: JsonU64,
    end_time_unix_nano: JsonU64,
    attributes: Vec<JsonKeyValue>,
    dropped_attributes_count: u32,
    events: Vec<JsonEvent>,
    dropped_events_count: u32,
    links: Vec<JsonLink>,
    dropped_links_count: u32,
    status: Option<JsonStatus>,
}

impl JsonSpan {
    fn into_proto(self) -> Span {
        Span {
            trace_id: self.trace_id.0,
            span_id: self.span_id.0,
            trace_state: self.trace_state,
            parent_span_id: self.parent_span_id.0,
            flags: self.flags,
            name: self.name,
            kind: self.kind.0,
            start_time_unix_nano: self.start_time_unix_nano.0,
            end_time_unix_nano: self.end_time_unix_nano.0,
            attributes: self
                .attributes
                .into_iter()
                .map(JsonKeyValue::into_proto)
                .collect(),
            dropped_attributes_count: self.dropped_attributes_count,
            events: self.events.into_iter().map(JsonEvent::into_proto).collect(),
            dropped_events_count: self.dropped_events_count,
            links: self.links.into_iter().map(JsonLink::into_proto).collect(),
            dropped_links_count: self.dropped_links_count,
            status: self.status.map(JsonStatus::into_proto),
        }
    }
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct JsonEvent {
    time_unix_nano: JsonU64,
    name: String,
    attributes: Vec<JsonKeyValue>,
    dropped_attributes_count: u32,
}

impl JsonEvent {
    fn into_proto(self) -> Event {
        Event {
            time_unix_nano: self.time_unix_nano.0,
            name: self.name,
            attributes: self
                .attributes
                .into_iter()
                .map(JsonKeyValue::into_proto)
                .collect(),
            dropped_attributes_count: self.dropped_attributes_count,
        }
    }
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct JsonLink {
    trace_id: JsonHexBytes,
    span_id: JsonHexBytes,
    trace_state: String,
    attributes: Vec<JsonKeyValue>,
    dropped_attributes_count: u32,
    flags: u32,
}

impl JsonLink {
    fn into_proto(self) -> Link {
        Link {
            trace_id: self.trace_id.0,
            span_id: self.span_id.0,
            trace_state: self.trace_state,
            attributes: self
                .attributes
                .into_iter()
                .map(JsonKeyValue::into_proto)
                .collect(),
            dropped_attributes_count: self.dropped_attributes_count,
            flags: self.flags,
        }
    }
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct JsonStatus {
    message: String,
    code: JsonEnumI32,
}

impl JsonStatus {
    fn into_proto(self) -> Status {
        Status {
            message: self.message,
            code: self.code.0,
        }
    }
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct JsonResourceLogs {
    resource: Option<JsonResource>,
    scope_logs: Vec<JsonScopeLogs>,
    schema_url: String,
}

impl JsonResourceLogs {
    fn into_proto(self) -> ResourceLogs {
        ResourceLogs {
            resource: self.resource.map(JsonResource::into_proto),
            scope_logs: self
                .scope_logs
                .into_iter()
                .map(JsonScopeLogs::into_proto)
                .collect(),
            schema_url: self.schema_url,
        }
    }
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct JsonScopeLogs {
    scope: Option<JsonInstrumentationScope>,
    log_records: Vec<JsonLogRecord>,
    schema_url: String,
}

impl JsonScopeLogs {
    fn into_proto(self) -> ScopeLogs {
        ScopeLogs {
            scope: self.scope.map(JsonInstrumentationScope::into_proto),
            log_records: self
                .log_records
                .into_iter()
                .map(JsonLogRecord::into_proto)
                .collect(),
            schema_url: self.schema_url,
        }
    }
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct JsonLogRecord {
    time_unix_nano: JsonU64,
    observed_time_unix_nano: JsonU64,
    severity_number: JsonEnumI32,
    severity_text: String,
    body: Option<JsonAnyValue>,
    attributes: Vec<JsonKeyValue>,
    dropped_attributes_count: u32,
    flags: u32,
    trace_id: JsonHexBytes,
    span_id: JsonHexBytes,
}

impl JsonLogRecord {
    fn into_proto(self) -> LogRecord {
        let body = self
            .body
            .map(JsonAnyValue::into_proto)
            .filter(|any| any.value.is_some());
        LogRecord {
            time_unix_nano: self.time_unix_nano.0,
            observed_time_unix_nano: self.observed_time_unix_nano.0,
            severity_number: self.severity_number.0,
            severity_text: self.severity_text,
            body,
            attributes: self
                .attributes
                .into_iter()
                .map(JsonKeyValue::into_proto)
                .collect(),
            dropped_attributes_count: self.dropped_attributes_count,
            flags: self.flags,
            trace_id: self.trace_id.0,
            span_id: self.span_id.0,
            ..Default::default()
        }
    }
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct JsonKeyValue {
    key: String,
    value: Option<JsonAnyValue>,
}

impl JsonKeyValue {
    fn into_proto(self) -> KeyValue {
        let value = match self.value.map(JsonAnyValue::into_proto) {
            Some(any) if any.value.is_some() => Some(any),
            _ => Some(AnyValue {
                value: Some(ProtoAnyValue::StringValue(String::new())),
            }),
        };
        KeyValue {
            key: self.key,
            value,
        }
    }
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct JsonArrayValue {
    values: Vec<JsonAnyValue>,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct JsonKeyValueList {
    values: Vec<JsonKeyValue>,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct JsonAnyValue {
    string_value: Option<String>,
    bool_value: Option<bool>,
    int_value: Option<JsonInt64>,
    double_value: Option<JsonDouble>,
    array_value: Option<JsonArrayValue>,
    kvlist_value: Option<JsonKeyValueList>,
    bytes_value: Option<JsonBase64Bytes>,
    value: Option<Box<JsonAnyValue>>,
}

impl JsonAnyValue {
    fn into_proto(self) -> AnyValue {
        if let Some(inner) = self.value {
            return inner.into_proto();
        }
        let value = if let Some(s) = self.string_value {
            Some(ProtoAnyValue::StringValue(s))
        } else if let Some(b) = self.bool_value {
            Some(ProtoAnyValue::BoolValue(b))
        } else if let Some(i) = self.int_value {
            Some(ProtoAnyValue::IntValue(i.0))
        } else if let Some(d) = self.double_value {
            Some(ProtoAnyValue::DoubleValue(d.0))
        } else if let Some(arr) = self.array_value {
            Some(ProtoAnyValue::ArrayValue(ArrayValue {
                values: arr
                    .values
                    .into_iter()
                    .map(JsonAnyValue::into_proto)
                    .collect(),
            }))
        } else if let Some(kv) = self.kvlist_value {
            Some(ProtoAnyValue::KvlistValue(KeyValueList {
                values: kv
                    .values
                    .into_iter()
                    .map(JsonKeyValue::into_proto)
                    .collect(),
            }))
        } else {
            self.bytes_value
                .map(|bytes| ProtoAnyValue::BytesValue(bytes.0))
        };
        AnyValue { value }
    }
}

#[derive(Default)]
struct JsonU64(u64);

impl<'de> Deserialize<'de> for JsonU64 {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct U64Visitor;
        impl<'de> Visitor<'de> for U64Visitor {
            type Value = JsonU64;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("u64 or decimal string")
            }

            fn visit_u64<E: de::Error>(self, v: u64) -> Result<Self::Value, E> {
                Ok(JsonU64(v))
            }

            fn visit_i64<E: de::Error>(self, v: i64) -> Result<Self::Value, E> {
                u64::try_from(v)
                    .map(JsonU64)
                    .map_err(|_| E::custom("negative u64"))
            }

            fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
                if v.is_empty() {
                    return Ok(JsonU64(0));
                }
                v.parse::<u64>().map(JsonU64).map_err(E::custom)
            }

            fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
                Ok(JsonU64(0))
            }
        }
        deserializer.deserialize_any(U64Visitor)
    }
}

struct JsonInt64(i64);

impl<'de> Deserialize<'de> for JsonInt64 {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Int64Visitor;
        impl<'de> Visitor<'de> for Int64Visitor {
            type Value = JsonInt64;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("i64 or decimal string")
            }

            fn visit_i64<E: de::Error>(self, v: i64) -> Result<Self::Value, E> {
                Ok(JsonInt64(v))
            }

            fn visit_u64<E: de::Error>(self, v: u64) -> Result<Self::Value, E> {
                i64::try_from(v)
                    .map(JsonInt64)
                    .map_err(|_| E::custom("i64 overflow"))
            }

            fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
                v.parse::<i64>().map(JsonInt64).map_err(E::custom)
            }
        }
        deserializer.deserialize_any(Int64Visitor)
    }
}

struct JsonDouble(f64);

impl<'de> Deserialize<'de> for JsonDouble {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct DoubleVisitor;
        impl<'de> Visitor<'de> for DoubleVisitor {
            type Value = JsonDouble;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("f64 or numeric string")
            }

            fn visit_f64<E: de::Error>(self, v: f64) -> Result<Self::Value, E> {
                Ok(JsonDouble(v))
            }

            fn visit_i64<E: de::Error>(self, v: i64) -> Result<Self::Value, E> {
                Ok(JsonDouble(v as f64))
            }

            fn visit_u64<E: de::Error>(self, v: u64) -> Result<Self::Value, E> {
                Ok(JsonDouble(v as f64))
            }

            fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
                v.parse::<f64>().map(JsonDouble).map_err(E::custom)
            }
        }
        deserializer.deserialize_any(DoubleVisitor)
    }
}

#[derive(Default)]
struct JsonHexBytes(Vec<u8>);

impl<'de> Deserialize<'de> for JsonHexBytes {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct HexBytesVisitor;
        impl<'de> Visitor<'de> for HexBytesVisitor {
            type Value = JsonHexBytes;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("hex string or byte array")
            }

            fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
                let trimmed = v.trim();
                if trimmed.is_empty() {
                    return Ok(JsonHexBytes(Vec::new()));
                }
                hex::decode(trimmed).map(JsonHexBytes).map_err(E::custom)
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let mut out = Vec::with_capacity(seq.size_hint().unwrap_or(0));
                while let Some(byte) = seq.next_element::<u8>()? {
                    out.push(byte);
                }
                Ok(JsonHexBytes(out))
            }

            fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
                Ok(JsonHexBytes(Vec::new()))
            }
        }
        deserializer.deserialize_any(HexBytesVisitor)
    }
}

struct JsonBase64Bytes(Vec<u8>);

impl<'de> Deserialize<'de> for JsonBase64Bytes {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Base64Visitor;
        impl<'de> Visitor<'de> for Base64Visitor {
            type Value = JsonBase64Bytes;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("base64 string or byte array")
            }

            fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
                let trimmed = v.trim();
                STANDARD
                    .decode(trimmed)
                    .or_else(|_| STANDARD_NO_PAD.decode(trimmed))
                    .or_else(|_| URL_SAFE.decode(trimmed))
                    .or_else(|_| URL_SAFE_NO_PAD.decode(trimmed))
                    .map(JsonBase64Bytes)
                    .map_err(E::custom)
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let mut out = Vec::with_capacity(seq.size_hint().unwrap_or(0));
                while let Some(byte) = seq.next_element::<u8>()? {
                    out.push(byte);
                }
                Ok(JsonBase64Bytes(out))
            }
        }
        deserializer.deserialize_any(Base64Visitor)
    }
}

#[derive(Default)]
struct JsonEnumI32(i32);

impl<'de> Deserialize<'de> for JsonEnumI32 {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct EnumVisitor;
        impl<'de> Visitor<'de> for EnumVisitor {
            type Value = JsonEnumI32;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("enum integer or OTLP enum name")
            }

            fn visit_i64<E: de::Error>(self, v: i64) -> Result<Self::Value, E> {
                i32::try_from(v)
                    .map(JsonEnumI32)
                    .map_err(|_| E::custom("i32 overflow"))
            }

            fn visit_u64<E: de::Error>(self, v: u64) -> Result<Self::Value, E> {
                i32::try_from(v)
                    .map(JsonEnumI32)
                    .map_err(|_| E::custom("i32 overflow"))
            }

            fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
                let n = match v {
                    "SPAN_KIND_UNSPECIFIED"
                    | "STATUS_CODE_UNSET"
                    | "SEVERITY_NUMBER_UNSPECIFIED" => 0,
                    "SPAN_KIND_INTERNAL" | "STATUS_CODE_OK" | "SEVERITY_NUMBER_TRACE" => 1,
                    "SPAN_KIND_SERVER" | "STATUS_CODE_ERROR" | "SEVERITY_NUMBER_TRACE2" => 2,
                    "SPAN_KIND_CLIENT" | "SEVERITY_NUMBER_TRACE3" => 3,
                    "SPAN_KIND_PRODUCER" | "SEVERITY_NUMBER_TRACE4" => 4,
                    "SPAN_KIND_CONSUMER" | "SEVERITY_NUMBER_DEBUG" => 5,
                    "SEVERITY_NUMBER_DEBUG2" => 6,
                    "SEVERITY_NUMBER_DEBUG3" => 7,
                    "SEVERITY_NUMBER_DEBUG4" => 8,
                    "SEVERITY_NUMBER_INFO" => 9,
                    "SEVERITY_NUMBER_INFO2" => 10,
                    "SEVERITY_NUMBER_INFO3" => 11,
                    "SEVERITY_NUMBER_INFO4" => 12,
                    "SEVERITY_NUMBER_WARN" => 13,
                    "SEVERITY_NUMBER_WARN2" => 14,
                    "SEVERITY_NUMBER_WARN3" => 15,
                    "SEVERITY_NUMBER_WARN4" => 16,
                    "SEVERITY_NUMBER_ERROR" => 17,
                    "SEVERITY_NUMBER_ERROR2" => 18,
                    "SEVERITY_NUMBER_ERROR3" => 19,
                    "SEVERITY_NUMBER_ERROR4" => 20,
                    "SEVERITY_NUMBER_FATAL" => 21,
                    "SEVERITY_NUMBER_FATAL2" => 22,
                    "SEVERITY_NUMBER_FATAL3" => 23,
                    "SEVERITY_NUMBER_FATAL4" => 24,
                    other => other.parse::<i32>().map_err(E::custom)?,
                };
                Ok(JsonEnumI32(n))
            }

            fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
                Ok(JsonEnumI32(0))
            }
        }
        deserializer.deserialize_any(EnumVisitor)
    }
}
