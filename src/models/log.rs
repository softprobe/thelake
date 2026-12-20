use anyhow::Result;
use std::cmp::Ordering;
use std::collections::HashMap;

/// Log domain model - unified representation across all layers
/// Used for: OTLP ingestion → DuckLake storage → query results → JSON responses
///
/// This struct matches the telemetry schema in `src/storage/schema/tables.rs`
/// (legacy path; Arrow/DuckLake column order).
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct Log {
    // Field 1: session_id (OPTIONAL)
    // Extracted from log attributes (session.id, session_id, sp.session.id) or resource attributes
    pub session_id: Option<String>,

    // Field 2-3: Timestamps
    pub timestamp: chrono::DateTime<chrono::Utc>,
    pub observed_timestamp: Option<chrono::DateTime<chrono::Utc>>,

    // Field 4-5: Severity
    pub severity_number: i32,
    pub severity_text: String,

    // Field 6: Log content
    pub body: String,

    // Field 7: Attributes MAP<STRING, STRING>
    // Log-level attributes from OTLP LogRecord
    pub attributes: HashMap<String, String>,

    // Field 8: Resource attributes MAP<STRING, STRING>
    // Service-level attributes (service.name, host.name, etc.)
    pub resource_attributes: HashMap<String, String>,

    // Field 9-10: Trace correlation
    // Links logs to traces for distributed tracing
    pub trace_id: Option<String>,
    pub span_id: Option<String>,
    /// Authenticated workspace ownership, stamped by `IngestEngine`.
    #[serde(default, skip_serializing)]
    pub workspace_id: Option<String>,
    /// Softprobe agent id from assertion auth (not client OTLP).
    pub agent_id: Option<String>,
    /// Softprobe agent display name from assertion auth (not client OTLP).
    pub agent_name: Option<String>,
    // Partition day is derived from `timestamp` at write (year/month/day hive keys).
}

impl Log {
    pub fn partition_key(&self) -> chrono::NaiveDate {
        crate::models::partition_day_from_event_time(self.timestamp)
    }

    pub fn grouping_key(&self) -> String {
        self.session_id
            .clone()
            .unwrap_or_else(|| "unknown".to_string())
    }

    pub fn compare_for_sort(&self, other: &Self) -> Ordering {
        self.session_id
            .cmp(&other.session_id)
            .then_with(|| self.timestamp.cmp(&other.timestamp))
            .then_with(|| self.trace_id.cmp(&other.trace_id))
    }

    /// Convert a batch of Logs to Arrow RecordBatch for DuckLake storage
    pub fn to_record_batch(
        logs: &[Log],
        schema: &arrow::datatypes::Schema,
    ) -> anyhow::Result<arrow::record_batch::RecordBatch> {
        crate::storage::schema::arrow::logs_to_record_batch(logs, schema)
    }

    /// Create a Log from an OTLP LogRecord and resource attributes
    pub fn from_otlp(
        log_record: opentelemetry_proto::tonic::logs::v1::LogRecord,
        resource_attributes: &HashMap<String, String>,
    ) -> Result<Self> {
        // Reject timestamps outside the signed-nanosecond range so they can
        // never silently persist as epoch/null downstream.
        for label in [
            ("time_unix_nano", log_record.time_unix_nano),
            (
                "observed_time_unix_nano",
                log_record.observed_time_unix_nano,
            ),
        ] {
            anyhow::ensure!(
                label.1 <= i64::MAX as u64,
                "log {} exceeds signed nanosecond range ({})",
                label.0,
                label.1
            );
        }

        // Extract timestamp (nanoseconds since epoch)
        let timestamp = if log_record.time_unix_nano > 0 {
            chrono::DateTime::from_timestamp_nanos(log_record.time_unix_nano as i64)
        } else {
            chrono::Utc::now()
        };

        // Extract observed timestamp
        let observed_timestamp = if log_record.observed_time_unix_nano > 0 {
            Some(chrono::DateTime::from_timestamp_nanos(
                log_record.observed_time_unix_nano as i64,
            ))
        } else {
            None
        };

        // Extract severity
        let severity_text = if !log_record.severity_text.is_empty() {
            log_record.severity_text.clone()
        } else {
            format!("SEVERITY_{:?}", log_record.severity_number())
        };

        // Extract body
        let body = Self::extract_log_body(&log_record).unwrap_or_default();

        let mut attributes = crate::models::key_values_to_map(&log_record.attributes);
        let mut clean_resource_attributes = resource_attributes.clone();
        // Unified session.id precedence and syntax validation (`0x21..=0x7E`, `1..=128` B) (§2, §4.1.A Step 2).
        let session_id =
            Self::extract_session_id_from_maps(&attributes, &clean_resource_attributes);
        for key in crate::models::attr_keys::SESSION_ID_PRECEDENCE {
            if attributes
                .get(*key)
                .is_some_and(|v| !crate::models::span::is_valid_session_id(v))
            {
                attributes.remove(*key);
            }
            if clean_resource_attributes
                .get(*key)
                .is_some_and(|v| !crate::models::span::is_valid_session_id(v))
            {
                clean_resource_attributes.remove(*key);
            }
        }
        let agent_name = crate::models::attr_keys::AGENT_NAME_PRECEDENCE
            .iter()
            .find_map(|key| {
                attributes
                    .get(*key)
                    .map(|v| v.trim())
                    .filter(|v| !v.is_empty())
            })
            .or_else(|| {
                crate::models::attr_keys::AGENT_NAME_PRECEDENCE
                    .iter()
                    .find_map(|key| {
                        clean_resource_attributes
                            .get(*key)
                            .map(|v| v.trim())
                            .filter(|v| !v.is_empty())
                    })
            })
            .map(str::to_owned);

        // Extract trace context
        let trace_id = if !log_record.trace_id.is_empty() {
            Some(hex::encode(&log_record.trace_id))
        } else {
            None
        };

        let span_id = if !log_record.span_id.is_empty() {
            Some(hex::encode(&log_record.span_id))
        } else {
            None
        };

        Ok(Log {
            session_id,
            timestamp,
            observed_timestamp,
            severity_number: log_record.severity_number,
            severity_text,
            body,
            attributes,
            resource_attributes: clean_resource_attributes,
            trace_id,
            span_id,
            workspace_id: None,
            agent_id: None,
            agent_name,
        })
    }

    /// SoftProbe product filters use `attributes['logger_name']`. OTEL stores the
    /// logger name on instrumentation scope; promote when the record MAP omits it.
    pub fn promote_scope_logger_name(
        attributes: &mut HashMap<String, String>,
        scope_name: Option<&str>,
    ) {
        let Some(name) = scope_name.map(str::trim).filter(|s| !s.is_empty()) else {
            return;
        };
        attributes
            .entry("logger_name".to_string())
            .or_insert_with(|| name.to_string());
    }

    /// Extract resource attributes from OTLP ResourceLogs
    pub fn extract_resource_attributes(
        resource_logs: &opentelemetry_proto::tonic::logs::v1::ResourceLogs,
    ) -> HashMap<String, String> {
        match &resource_logs.resource {
            Some(resource) => crate::models::key_values_to_map(&resource.attributes),
            None => HashMap::new(),
        }
    }

    /// Extract and validate `session_id` using the unified `SESSION_ID_PRECEDENCE` and
    /// `is_valid_session_id` (`0x21..=0x7E`, `1..=128` B) shared with `span.rs` (§2, §5.2.6).
    pub(crate) fn extract_session_id_from_maps(
        attributes: &HashMap<String, String>,
        resource_attributes: &HashMap<String, String>,
    ) -> Option<String> {
        use crate::models::attr_keys::SESSION_ID_PRECEDENCE;
        use crate::models::span::is_valid_session_id;

        // Strict raw `0x21..=0x7E`, `1..=128` B validation without trimming (§2, §5.2.6).
        SESSION_ID_PRECEDENCE
            .iter()
            .find_map(|key| attributes.get(*key).filter(|val| is_valid_session_id(val)))
            .or_else(|| {
                SESSION_ID_PRECEDENCE.iter().find_map(|key| {
                    resource_attributes
                        .get(*key)
                        .filter(|val| is_valid_session_id(val))
                })
            })
            .cloned()
    }

    /// Extract log body as string (preserves non-scalar AnyValues as JSON text).
    fn extract_log_body(
        log_record: &opentelemetry_proto::tonic::logs::v1::LogRecord,
    ) -> Option<String> {
        log_record
            .body
            .as_ref()
            .and_then(|value| match value.value.as_ref() {
                Some(
                    opentelemetry_proto::tonic::common::v1::any_value::Value::ArrayValue(_)
                    | opentelemetry_proto::tonic::common::v1::any_value::Value::KvlistValue(_),
                ) => crate::models::any_value_to_json(value)
                    .and_then(|json| serde_json::to_string(&json).ok()),
                _ => crate::models::any_value_to_stored_string(value),
            })
    }
}

#[cfg(test)]
mod tests {
    use super::Log;
    use chrono::{TimeZone, Utc};
    use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs};
    use std::cmp::Ordering;
    use std::collections::HashMap;

    fn sample_log(ts_nano: i64) -> Log {
        Log {
            session_id: Some("sid".into()),
            timestamp: chrono::DateTime::from_timestamp_nanos(ts_nano),
            observed_timestamp: None,
            severity_number: 9,
            severity_text: "INFO".into(),
            body: "hello".into(),
            attributes: HashMap::new(),
            resource_attributes: [("service.name".into(), "api".into())]
                .into_iter()
                .collect(),
            trace_id: None,
            span_id: None,
            workspace_id: None,
            agent_id: None,
            agent_name: None,
        }
    }

    #[test]
    fn bufferable_partition_and_grouping() {
        let t = Utc.with_ymd_and_hms(2024, 1, 2, 3, 4, 5).unwrap();
        let mut l = sample_log(t.timestamp_nanos_opt().unwrap());
        l.session_id = Some("a".into());
        assert_eq!(l.partition_key(), t.date_naive());
        assert_eq!(l.grouping_key(), "a");
        l.session_id = None;
        assert_eq!(l.grouping_key(), "unknown");
    }

    #[test]
    fn bufferable_compare_orders_by_session_then_time() {
        let t0 = Utc.with_ymd_and_hms(2024, 1, 1, 0, 0, 0).unwrap();
        let t1 = Utc.with_ymd_and_hms(2024, 1, 1, 0, 0, 1).unwrap();
        let mut a = sample_log(t0.timestamp_nanos_opt().unwrap());
        a.session_id = Some("b".into());
        let mut b = sample_log(t1.timestamp_nanos_opt().unwrap());
        b.session_id = Some("a".into());
        assert_eq!(a.compare_for_sort(&b), Ordering::Greater);
    }

    #[test]
    fn extract_resource_attributes_empty_and_nonempty() {
        let empty = ResourceLogs {
            resource: None,
            ..Default::default()
        };
        assert!(Log::extract_resource_attributes(&empty).is_empty());
        use opentelemetry_proto::tonic::common::v1::AnyValue;
        use opentelemetry_proto::tonic::resource::v1::Resource;
        let with = ResourceLogs {
            resource: Some(Resource {
                attributes: vec![opentelemetry_proto::tonic::common::v1::KeyValue {
                    key: "k".into(),
                    value: Some(AnyValue {
                        value: Some(
                            opentelemetry_proto::tonic::common::v1::any_value::Value::StringValue(
                                "v".into(),
                            ),
                        ),
                    }),
                }],
                dropped_attributes_count: 0,
            }),
            ..Default::default()
        };
        let m = Log::extract_resource_attributes(&with);
        assert_eq!(m.get("k"), Some(&"v".to_string()));
    }

    #[test]
    fn from_otlp_minimal_string_body() {
        let lr = LogRecord {
            time_unix_nano: 1,
            body: Some(opentelemetry_proto::tonic::common::v1::AnyValue {
                value: Some(
                    opentelemetry_proto::tonic::common::v1::any_value::Value::StringValue(
                        "body".into(),
                    ),
                ),
            }),
            ..Default::default()
        };
        let ra = HashMap::new();
        let log = Log::from_otlp(lr, &ra).expect("from_otlp");
        assert_eq!(log.body, "body");
    }

    #[test]
    fn from_otlp_structured_body_is_plain_json() {
        use opentelemetry_proto::tonic::common::v1::{
            any_value, AnyValue, ArrayValue, KeyValue, KeyValueList,
        };
        let lr = LogRecord {
            time_unix_nano: 1,
            body: Some(AnyValue {
                value: Some(any_value::Value::KvlistValue(KeyValueList {
                    values: vec![KeyValue {
                        key: "attempt".into(),
                        value: Some(AnyValue {
                            value: Some(any_value::Value::ArrayValue(ArrayValue {
                                values: vec![AnyValue {
                                    value: Some(any_value::Value::IntValue(1)),
                                }],
                            })),
                        }),
                    }],
                })),
            }),
            ..Default::default()
        };
        let log = Log::from_otlp(lr, &HashMap::new()).expect("from_otlp");
        assert_eq!(log.body, r#"{"attempt":[1]}"#);
        assert!(!log.body.starts_with(crate::models::NESTED_JSON_PREFIX));
    }

    #[test]
    fn promote_scope_logger_name_fills_missing_attribute() {
        let mut attrs = HashMap::new();
        attrs.insert("sp.source".into(), "agent".into());
        Log::promote_scope_logger_name(&mut attrs, Some("agent.transform.success"));
        assert_eq!(
            attrs.get("logger_name").map(String::as_str),
            Some("agent.transform.success")
        );
        // Do not overwrite an explicit attribute.
        Log::promote_scope_logger_name(&mut attrs, Some("other.logger"));
        assert_eq!(
            attrs.get("logger_name").map(String::as_str),
            Some("agent.transform.success")
        );
    }
}
