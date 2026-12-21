//! Comprehensive unit and in-memory DuckDB contract tests for `softprobe.telemetry.v1` (v3.1).
//!
//! Directly validates every constant and OTLP vector in the frozen golden files alongside all
//! §5.2 TheLake requirements (G2, G4, G5, G6, G7, G8, G9, G13, G14, G15).

#[cfg(test)]
mod protocol_v1_tests_body {
    use crate::api::ingest::{decode_and_normalize_otlp_traces, decode_otlp_traces_json};
    use crate::api::mapping::rows_to_objects;
    use crate::compat::tempo::traceql::parse_traceql;
    use crate::ingest::normalize::{
        normalize_observation_span, shrink_headers_json_to_budget, HeaderShrinkResult,
    };
    use crate::models::{Log, Span, SpanEvent};
    use crate::payload_policy::{
        budgets, canonical_events, status_keys, visibility, IngestProvenance, PayloadPolicy,
        CATALOG_SCHEMA_MARKER_KEY, CATALOG_SCHEMA_MARKER_VALUE, INGEST_PROVENANCE_COLUMN,
        PROTOCOL_SCHEMA_VERSION, SESSION_ID_ASCII_MAX, SESSION_ID_ASCII_MIN, SESSION_ID_MAX_BYTES,
        SESSION_ID_MIN_BYTES,
    };
    use crate::promotion::{
        extract_telemetry_promoted_value, reserved_telemetry_column_names, PromotionColumn,
        PromotionDataType, PromotionSource, TelemetryPromotionEvent, TelemetryPromotionRow,
        TelemetryTable,
    };
    use crate::query::QueryResult;
    use crate::self_monitoring::{
        ingest_evicted_non_canonical_events_total, ingest_mq_batch_metadata_anomaly_total,
        promotion_soft_failures_total,
    };
    use crate::session_summary::test_span::span_at;
    use crate::sql::telemetry::{
        compile_details_sql, compile_field_values_sql, compile_search_sql, TelemetryDetailsTarget,
        TelemetrySearchRequest, TelemetrySearchScope, TelemetryTimeRange,
    };
    use crate::sql::tempo::{tag_event_link_rows_sql, trace_scan_sql, TraceScanParams};
    use crate::storage::ducklake::DuckLakeWriter;
    use crate::storage::schema::tables::TraceTable;
    use crate::tag_index::{fold_tag_entries, fold_tag_values, TagIndexWriter};
    use arrow::array::{Array, Int64Array, StringArray};
    use chrono::{TimeZone, Utc};
    use deadpool_postgres::{Manager, ManagerConfig, RecyclingMethod};
    use duckdb::Connection;
    use serde_json::Value;
    use std::collections::{BTreeMap, HashMap, HashSet};
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use tokio_postgres::NoTls;

    fn load_golden_json(filename: &str) -> Value {
        let local_fixture = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/protocol-v1-golden")
            .join(filename);
        let local_bytes = std::fs::read(&local_fixture).unwrap_or_else(|e| {
            panic!(
                "failed to read local fixture {}: {e}",
                local_fixture.display()
            )
        });

        // When the cross-repo blackbox golden source exists alongside this worktree, verify byte-for-byte parity.
        let canonical_blackbox =
            Path::new("/Users/dongzq/code/softprobe/wt-v1-blackbox/docs/protocol-v1-golden")
                .join(filename);
        if canonical_blackbox.is_file() {
            let canonical_bytes = std::fs::read(&canonical_blackbox).unwrap_or_else(|e| {
                panic!(
                    "failed to read canonical golden file {}: {e}",
                    canonical_blackbox.display()
                )
            });
            assert_eq!(
                local_bytes,
                canonical_bytes,
                "fixture {} drifted from canonical golden source {}",
                local_fixture.display(),
                canonical_blackbox.display()
            );
        }
        serde_json::from_slice(&local_bytes)
            .unwrap_or_else(|e| panic!("invalid JSON in {filename}: {e}"))
    }

    fn json_str_vec(v: &Value) -> Vec<String> {
        v.as_array()
            .expect("json array")
            .iter()
            .map(|item| item.as_str().expect("json string").to_string())
            .collect()
    }

    fn str_slice_vec(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| (*s).to_string()).collect()
    }

    fn make_mq_event(index: Option<i64>, body: Option<&str>) -> SpanEvent {
        let mut attrs = HashMap::new();
        if let Some(i) = index {
            attrs.insert(
                canonical_events::MESSAGING_MESSAGE_INDEX.to_string(),
                i.to_string(),
            );
        }
        if let Some(b) = body {
            attrs.insert(
                canonical_events::MESSAGING_MESSAGE_BODY.to_string(),
                b.to_string(),
            );
        }
        SpanEvent {
            name: canonical_events::MESSAGING_MESSAGE.to_string(),
            timestamp: Utc.with_ymd_and_hms(2026, 12, 20, 10, 0, 0).unwrap(),
            attributes: attrs,
        }
    }

    fn insert_span_into_duckdb(conn: &Connection, span: &Span) {
        let mut persisted_attrs = span.attributes.clone();
        for key in crate::models::span::compute_event_omission_flags(&span.events) {
            persisted_attrs.insert(key.to_string(), "true".to_string());
        }
        let attrs_json = serde_json::to_string(&persisted_attrs).expect("attrs json");
        let res_json = serde_json::to_string(&span.resource_attributes).expect("res json");
        let events_json = serde_json::to_string(
            &span
                .events
                .iter()
                .map(|ev| {
                    serde_json::json!({
                        "name": ev.name,
                        "timestamp": ev.timestamp.to_rfc3339(),
                        "attributes": ev.attributes,
                    })
                })
                .collect::<Vec<_>>(),
        )
        .expect("events json");
        let start_iso = span.timestamp.to_rfc3339();
        let end_iso = span.end_timestamp.unwrap_or(span.timestamp).to_rfc3339();
        conn.execute(
            "INSERT INTO traces (
                session_id, trace_id, span_id, parent_span_id, app_id, message_type, span_kind,
                timestamp, end_timestamp, attributes, resource_attributes, events,
                http_request_method, http_request_path, http_request_headers, http_request_body,
                http_response_status_code, http_response_headers, http_response_body,
                ingest_provenance, status_code, status_message, service_name
            ) VALUES (
                ?, ?, ?, ?, ?, ?, ?,
                CAST(? AS TIMESTAMP_NS), CAST(? AS TIMESTAMP_NS),
                CAST(? AS JSON)::VARIANT, CAST(? AS JSON)::VARIANT, CAST(? AS JSON)::VARIANT,
                ?, ?, ?, ?,
                ?, ?, ?,
                ?, ?, ?, ?
            )",
            duckdb::params![
                span.session_id,
                span.trace_id,
                span.span_id,
                span.parent_span_id,
                span.app_id,
                span.message_type,
                span.span_kind,
                start_iso,
                end_iso,
                attrs_json,
                res_json,
                events_json,
                span.http_request_method,
                span.http_request_path,
                span.http_request_headers,
                span.http_request_body,
                span.http_response_status_code,
                span.http_response_headers,
                span.http_response_body,
                span.ingest_provenance.as_str(),
                span.status_code,
                span.status_message,
                span.app_id,
            ],
        )
        .expect("insert span into duckdb traces");
    }

    #[test]
    fn golden_constants_json_matches_thelake_policy_verbatim() {
        let c = load_golden_json("constants.json");

        assert_eq!(
            c["protocol_schema_version"].as_str(),
            Some(PROTOCOL_SCHEMA_VERSION)
        );
        assert_eq!(
            c["catalog_schema_marker"].as_str(),
            Some(CATALOG_SCHEMA_MARKER_VALUE)
        );
        assert_eq!(
            c["catalog_schema_marker_key"].as_str(),
            Some(CATALOG_SCHEMA_MARKER_KEY)
        );
        assert_eq!(
            c["ingest_provenance_column"].as_str(),
            Some(INGEST_PROVENANCE_COLUMN)
        );
        assert_eq!(
            json_str_vec(&c["ingest_provenance_values"]),
            str_slice_vec(IngestProvenance::ALL_VALUES)
        );

        assert_eq!(
            c["session_id_ascii_min"].as_u64(),
            Some(SESSION_ID_ASCII_MIN as u64)
        );
        assert_eq!(
            c["session_id_ascii_max"].as_u64(),
            Some(SESSION_ID_ASCII_MAX as u64)
        );
        assert_eq!(
            c["session_id_min_bytes"].as_u64(),
            Some(SESSION_ID_MIN_BYTES as u64)
        );
        assert_eq!(
            c["session_id_max_bytes"].as_u64(),
            Some(SESSION_ID_MAX_BYTES as u64)
        );

        assert_eq!(
            json_str_vec(&c["replay_id_keys"]),
            str_slice_vec(visibility::REPLAY_ID_KEYS)
        );
        assert_eq!(
            json_str_vec(&c["replay_environment_keys"]),
            str_slice_vec(visibility::REPLAY_ENVIRONMENT_KEYS)
        );
        assert_eq!(
            json_str_vec(&c["replay_mode_keys"]),
            str_slice_vec(visibility::REPLAY_MODE_KEYS)
        );
        assert_eq!(
            json_str_vec(&c["replay_mode_values"]),
            str_slice_vec(visibility::REPLAY_MODE_VALUES)
        );
        assert_eq!(c["obs_mode_key"].as_str(), Some(visibility::OBS_MODE_KEY));
        assert_eq!(
            json_str_vec(&c["obs_mode_allowed_visible"]),
            vec![visibility::OBS_MODE_ALLOWED_VISIBLE.to_string()]
        );

        assert_eq!(
            json_str_vec(&c["http_body_aliases"]["request"]),
            str_slice_vec(PayloadPolicy::HTTP_REQUEST_BODY_ALIASES)
        );
        assert_eq!(
            json_str_vec(&c["http_body_aliases"]["response"]),
            str_slice_vec(PayloadPolicy::HTTP_RESPONSE_BODY_ALIASES)
        );
        assert_eq!(PayloadPolicy::HTTP_BODY_ALIASES.len(), 8);
        assert_eq!(
            json_str_vec(&c["legacy_payload_attributes"]),
            str_slice_vec(PayloadPolicy::LEGACY_PAYLOAD_ATTRIBUTES)
        );
        assert_eq!(
            json_str_vec(&c["unauthorized_target_attributes"]),
            str_slice_vec(PayloadPolicy::UNAUTHORIZED_TARGET_ATTRIBUTES)
        );
        assert_eq!(
            json_str_vec(&c["recording_category_attribute_keys"]),
            str_slice_vec(PayloadPolicy::RECORDING_CATEGORY_ATTRIBUTE_KEYS)
        );
        assert_eq!(
            json_str_vec(&c["mocker_recording_promoted_columns"]),
            str_slice_vec(PayloadPolicy::MOCKER_RECORDING_PROMOTED_COLUMNS)
        );

        // Status keys
        assert_eq!(
            c["payload_status_keys"]["capture"].as_str(),
            Some(status_keys::PAYLOAD_CAPTURE)
        );
        assert_eq!(
            c["payload_status_keys"]["headers_capture"].as_str(),
            Some(status_keys::PAYLOAD_HEADERS_CAPTURE)
        );
        assert_eq!(
            c["payload_status_keys"]["omitted_reason"].as_str(),
            Some(status_keys::PAYLOAD_OMITTED_REASON)
        );
        assert_eq!(
            c["payload_status_keys"]["headers_omitted_reason"].as_str(),
            Some(status_keys::PAYLOAD_HEADERS_OMITTED_REASON)
        );
        assert_eq!(
            c["payload_status_keys"]["truncated"].as_str(),
            Some(status_keys::PAYLOAD_TRUNCATED)
        );
        assert_eq!(
            c["payload_status_keys"]["redacted"].as_str(),
            Some(status_keys::PAYLOAD_REDACTED)
        );

        // Receiver budgets
        assert_eq!(
            c["budgets"]["receiver_raw_decode"]["max_attributes"].as_u64(),
            Some(budgets::RAW_DECODE_MAX_ATTRIBUTES as u64)
        );
        assert_eq!(
            c["budgets"]["receiver_raw_decode"]["max_events"].as_u64(),
            Some(budgets::RAW_DECODE_MAX_EVENTS as u64)
        );
        assert_eq!(
            c["budgets"]["receiver_raw_decode"]["max_value_bytes"].as_u64(),
            Some(budgets::RAW_DECODE_MAX_VALUE_BYTES as u64)
        );
        assert_eq!(
            c["budgets"]["receiver_normalized"]["max_attributes"].as_u64(),
            Some(budgets::NORMALIZED_MAX_ATTRIBUTES as u64)
        );
        assert_eq!(
            c["budgets"]["receiver_normalized"]["max_events"].as_u64(),
            Some(budgets::NORMALIZED_MAX_EVENTS as u64)
        );
        assert_eq!(
            c["budgets"]["receiver_normalized"]["max_mq_events"].as_u64(),
            Some(budgets::NORMALIZED_MAX_MQ_EVENTS as u64)
        );
        assert_eq!(
            c["budgets"]["receiver_normalized"]["default_value_max_bytes"].as_u64(),
            Some(budgets::NORMALIZED_DEFAULT_VALUE_MAX_BYTES as u64)
        );
        assert_eq!(
            c["budgets"]["receiver_normalized"]["http_event_max_bytes"].as_u64(),
            Some(budgets::NORMALIZED_HTTP_EVENT_MAX_BYTES as u64)
        );
        assert_eq!(
            c["budgets"]["receiver_normalized"]["span_aggregate_max_bytes"].as_u64(),
            Some(budgets::NORMALIZED_SPAN_AGGREGATE_MAX_BYTES as u64)
        );

        // §5.2.1 permanent reservation of `ingest_provenance` on Traces
        let reserved = reserved_telemetry_column_names(&TelemetryTable::Traces);
        assert!(
            reserved.contains(&INGEST_PROVENANCE_COLUMN),
            "reserved_telemetry_column_names(Traces) must permanently contain ingest_provenance"
        );
    }

    #[test]
    fn golden_otlp_spans_json_end_to_end_ingest_normalization_and_visibility() {
        let _diag_lock = crate::self_monitoring::global_diag_counter_test_lock();
        let golden = load_golden_json("golden_otlp_spans.json");
        let cases = golden["cases"].as_array().expect("cases array");
        assert_eq!(cases.len(), 6);

        let by_id = |id: &str| -> &Value {
            cases
                .iter()
                .find(|c| c["id"].as_str() == Some(id))
                .unwrap_or_else(|| panic!("missing golden case {id}"))
        };

        // Case 1: canonical_http_server_json_and_headers
        {
            let case = by_id("canonical_http_server_json_and_headers");
            let req = decode_otlp_traces_json(&serde_json::to_vec(&case["otlp"]).unwrap())
                .expect("decode case 1");
            let (spans, _) = decode_and_normalize_otlp_traces(
                req,
                "ws-golden",
                None,
                None,
                &[],
                IngestProvenance::Observation,
            )
            .expect("normalize case 1");
            assert_eq!(spans.len(), 1);
            let s = &spans[0];
            assert_eq!(s.ingest_provenance, IngestProvenance::Observation);
            assert!(crate::models::span::is_observation_visible_span(s));
            assert_eq!(s.session_id, case["expect_session_id"].as_str().unwrap());
            assert_eq!(
                s.http_request_body.as_deref(),
                case["expect_http_request_body"].as_str()
            );
            assert_eq!(
                s.http_response_body.as_deref(),
                case["expect_http_response_body"].as_str()
            );
            assert_eq!(
                s.http_request_headers.as_deref(),
                case["expect_http_request_headers"].as_str()
            );
            assert_eq!(
                s.http_response_headers.as_deref(),
                case["expect_http_response_headers"].as_str()
            );
            for legacy in PayloadPolicy::LEGACY_PAYLOAD_ATTRIBUTES {
                assert!(!s.attributes.contains_key(*legacy), "leaked {legacy}");
            }
        }

        // Case 2: opaque_canonical_literals_exact_preservation
        {
            let case = by_id("opaque_canonical_literals_exact_preservation");
            let req = decode_otlp_traces_json(&serde_json::to_vec(&case["otlp"]).unwrap())
                .expect("decode case 2");
            let (spans, _) = decode_and_normalize_otlp_traces(
                req,
                "ws-golden",
                None,
                None,
                &[],
                IngestProvenance::Observation,
            )
            .expect("normalize case 2");
            assert_eq!(spans.len(), 2);
            assert_eq!(spans[0].http_request_body.as_deref(), Some("sp.json:hello"));
            assert_eq!(spans[0].http_response_body.as_deref(), Some("  hello  "));
            assert_eq!(spans[1].http_request_body.as_deref(), Some("SGVsbG8="));
            assert_eq!(spans[1].http_response_body.as_deref(), Some(""));
            // Also verify `sp-json:hello` through AnyValue + rows_to_objects (§2, §5.2.5)
            let dash = opentelemetry_proto::tonic::common::v1::AnyValue {
                value: Some(
                    opentelemetry_proto::tonic::common::v1::any_value::Value::StringValue(
                        "sp-json:hello".to_string(),
                    ),
                ),
            };
            let stored = crate::models::any_value_to_stored_string(&dash).unwrap();
            assert_eq!(stored, "sp-json:hello");
            let qr = QueryResult {
                columns: vec!["body".to_string()],
                rows: vec![vec![serde_json::json!(stored)]],
                row_count: 1,
            };
            let objs = rows_to_objects(&qr.columns, &qr.rows);
            assert_eq!(objs[0]["body"], "sp-json:hello");
        }

        // Case 3: independent_body_headers_omission_and_suppression
        {
            let case = by_id("independent_body_headers_omission_and_suppression");
            let req = decode_otlp_traces_json(&serde_json::to_vec(&case["otlp"]).unwrap())
                .expect("decode case 3");
            let (spans, _) = decode_and_normalize_otlp_traces(
                req,
                "ws-golden",
                None,
                None,
                &[],
                IngestProvenance::Observation,
            )
            .expect("normalize case 3");
            assert_eq!(spans.len(), 3);

            // Span 0: req body binary omitted (legacy attr blocked), req headers preserved;
            //         resp headers budget_exceeded omitted (legacy attr blocked), resp body preserved.
            assert_eq!(spans[0].http_request_body, None);
            assert_eq!(
                spans[0].http_request_headers.as_deref(),
                Some("{\"content-type\":\"application/octet-stream\"}")
            );
            assert_eq!(
                spans[0].http_response_body.as_deref(),
                Some("{\"ok\":true}")
            );
            assert_eq!(spans[0].http_response_headers, None);

            // Span 1: global payload.capture="policy_suppressed" -> 0 bodies, 0 headers, 0 plaintext events,
            //         payload.capture retained on span.attributes for read/TraceQL suppression.
            assert_eq!(spans[1].http_request_body, None);
            assert_eq!(spans[1].http_response_body, None);
            assert_eq!(spans[1].http_request_headers, None);
            assert_eq!(spans[1].http_response_headers, None);
            assert!(spans[1].events.is_empty());
            assert_eq!(
                spans[1]
                    .attributes
                    .get(status_keys::PAYLOAD_CAPTURE)
                    .map(String::as_str),
                Some(status_keys::CAPTURE_POLICY_SUPPRESSED)
            );
            assert!(!spans[1].attributes.contains_key("sp.http.request.body"));

            // Span 2: payload.headers.capture="disabled" -> headers None, body preserved, flag retained.
            assert_eq!(
                spans[2].http_request_body.as_deref(),
                Some("{\"keep\":\"me\"}")
            );
            assert_eq!(spans[2].http_request_headers, None);
            assert_eq!(
                spans[2]
                    .attributes
                    .get(status_keys::PAYLOAD_HEADERS_CAPTURE)
                    .map(String::as_str),
                Some(status_keys::CAPTURE_DISABLED)
            );
        }

        // Case 4: spoofed_observation_with_recording_and_target_attrs
        {
            let case = by_id("spoofed_observation_with_recording_and_target_attrs");
            let req = decode_otlp_traces_json(&serde_json::to_vec(&case["otlp"]).unwrap())
                .expect("decode case 4");
            let (spans, _) = decode_and_normalize_otlp_traces(
                req,
                "ws-golden",
                None,
                None,
                &[],
                IngestProvenance::Observation,
            )
            .expect("normalize case 4");
            assert_eq!(spans.len(), 1);
            let s = &spans[0];
            assert_eq!(s.ingest_provenance, IngestProvenance::Observation);
            assert!(!s.attributes.contains_key(INGEST_PROVENANCE_COLUMN));
            assert!(!s.resource_attributes.contains_key(INGEST_PROVENANCE_COLUMN));
            for key in json_str_vec(&case["expect_stripped_attrs"]) {
                assert!(!s.attributes.contains_key(&key), "spoofed key {key} leaked");
            }
            // Normal http.request.body migrated into canonical event & physical column.
            assert_eq!(s.http_request_body.as_deref(), Some("{\"normal\":1}"));
        }

        // Case 5: replay_isolation_sp_mode_and_resource_variants
        {
            let case = by_id("replay_isolation_sp_mode_and_resource_variants");
            let req = decode_otlp_traces_json(&serde_json::to_vec(&case["otlp"]).unwrap())
                .expect("decode case 5");
            let (spans, _) = decode_and_normalize_otlp_traces(
                req,
                "ws-golden",
                None,
                None,
                &[],
                IngestProvenance::Observation,
            )
            .expect("normalize case 5");
            assert_eq!(spans.len(), 2);
            for s in &spans {
                assert!(
                    !crate::models::span::is_observation_visible_span(s),
                    "replay span {} must be hidden from observation",
                    s.span_id
                );
            }
        }

        // Case 6: db_rpc_mq_canonical_events
        {
            let case = by_id("db_rpc_mq_canonical_events");
            let req = decode_otlp_traces_json(&serde_json::to_vec(&case["otlp"]).unwrap())
                .expect("decode case 6");
            let (spans, _) = decode_and_normalize_otlp_traces(
                req,
                "ws-golden",
                None,
                None,
                &[],
                IngestProvenance::Observation,
            )
            .expect("normalize case 6");
            assert_eq!(spans.len(), 3);
            assert!(spans[0]
                .events
                .iter()
                .any(|e| e.name == canonical_events::DB_QUERY
                    && e.attributes
                        .get(canonical_events::DB_QUERY_TEXT)
                        .map(String::as_str)
                        == Some("UPDATE orders SET status='PAID' WHERE id=?")));
            assert!(spans[1]
                .events
                .iter()
                .any(|e| e.name == canonical_events::RPC_REQUEST
                    && e.attributes
                        .get(canonical_events::RPC_REQUEST_BODY)
                        .map(String::as_str)
                        == Some("{\"orderId\":\"ORD-1001\"}")));
            assert!(spans[1]
                .events
                .iter()
                .any(|e| e.name == canonical_events::RPC_RESPONSE
                    && e.attributes
                        .get(canonical_events::RPC_RESPONSE_BODY)
                        .map(String::as_str)
                        == Some("{\"status\":\"OK\"}")));
            assert!(spans[2]
                .events
                .iter()
                .any(|e| e.name == canonical_events::MESSAGING_MESSAGE
                    && e.attributes
                        .get(canonical_events::MESSAGING_MESSAGE_BODY)
                        .map(String::as_str)
                        == Some("{\"event\":\"ORDER_CREATED\"}")));
        }
    }

    #[test]
    fn g4_g14_mq_three_branch_accounting_zero_removal_and_saturation() {
        let _diag_lock = crate::self_monitoring::global_diag_counter_test_lock();
        let empty_trunc = HashSet::new();

        // Branch 0: compliant single-message MQ span -> 0 anomalies, existing_omitted=0 removed.
        {
            let before = ingest_mq_batch_metadata_anomaly_total();
            let mut s = span_at("mq-b0", 1_764_790_000);
            s.attributes.insert(
                canonical_events::MESSAGING_BATCH_OMITTED_BODY_COUNT.to_string(),
                "0".to_string(),
            );
            s.events.push(make_mq_event(None, Some("hello")));
            normalize_observation_span(&mut s, &empty_trunc);
            assert_eq!(ingest_mq_batch_metadata_anomaly_total(), before);
            assert_eq!(s.events.len(), 1);
            assert!(!s
                .attributes
                .contains_key(canonical_events::MESSAGING_BATCH_OMITTED_BODY_COUNT));
        }

        // Branch A: valid batch sizes 65->1, 100->36, 128->64, 200->136 (sorted ASC by index, 0 anomaly).
        for (total, expected_omitted) in [(65i64, 1i64), (100, 36), (128, 64), (200, 136)] {
            let before = ingest_mq_batch_metadata_anomaly_total();
            let mut s = span_at("mq-ba", 1_764_790_000);
            s.attributes.insert(
                canonical_events::MESSAGING_BATCH_MESSAGE_COUNT.to_string(),
                total.to_string(),
            );
            // Push in reverse order to verify index ASC sorting retains 0..64.
            for idx in (0..total).rev() {
                s.events.push(make_mq_event(Some(idx), Some("payload")));
            }
            normalize_observation_span(&mut s, &empty_trunc);
            assert_eq!(ingest_mq_batch_metadata_anomaly_total(), before);
            assert_eq!(s.events.len(), 64);
            let retained_indices: Vec<i64> = s
                .events
                .iter()
                .map(|e| {
                    e.attributes[canonical_events::MESSAGING_MESSAGE_INDEX]
                        .parse::<i64>()
                        .unwrap()
                })
                .collect();
            assert_eq!(retained_indices, (0..64).collect::<Vec<_>>());
            assert_eq!(
                s.attributes
                    .get(canonical_events::MESSAGING_BATCH_OMITTED_BODY_COUNT)
                    .map(String::as_str),
                Some(expected_omitted.to_string().as_str())
            );
        }

        // Branch A: valid total=3 + unique indices + 1 metadata-only event + absent existing_omitted -> 1, 0 anomaly.
        {
            let before = ingest_mq_batch_metadata_anomaly_total();
            let mut s = span_at("mq-ba-meta", 1_764_790_000);
            s.attributes.insert(
                canonical_events::MESSAGING_BATCH_MESSAGE_COUNT.to_string(),
                "3".to_string(),
            );
            s.events.push(make_mq_event(Some(0), Some("a")));
            s.events.push(make_mq_event(Some(1), None)); // metadata-only
            s.events.push(make_mq_event(Some(2), Some(""))); // explicit empty counts as present!
            normalize_observation_span(&mut s, &empty_trunc);
            assert_eq!(ingest_mq_batch_metadata_anomaly_total(), before);
            assert_eq!(
                s.attributes
                    .get(canonical_events::MESSAGING_BATCH_OMITTED_BODY_COUNT)
                    .map(String::as_str),
                Some("1")
            );
        }

        // Branch A: existing_omitted=1 settled to final_omitted=0 -> attribute REMOVED!
        {
            let before = ingest_mq_batch_metadata_anomaly_total();
            let mut s = span_at("mq-ba-zero-rm", 1_764_790_000);
            s.attributes.insert(
                canonical_events::MESSAGING_BATCH_MESSAGE_COUNT.to_string(),
                "2".to_string(),
            );
            s.attributes.insert(
                canonical_events::MESSAGING_BATCH_OMITTED_BODY_COUNT.to_string(),
                "1".to_string(),
            );
            s.events.push(make_mq_event(Some(0), Some("m0")));
            s.events.push(make_mq_event(Some(1), Some("m1")));
            normalize_observation_span(&mut s, &empty_trunc);
            assert_eq!(ingest_mq_batch_metadata_anomaly_total(), before);
            assert!(!s
                .attributes
                .contains_key(canonical_events::MESSAGING_BATCH_OMITTED_BODY_COUNT));
        }

        // Branch B: >=2 events + missing total + 1 metadata-only + absent existing_omitted -> 1, +1 anomaly.
        {
            let before = ingest_mq_batch_metadata_anomaly_total();
            let mut s = span_at("mq-bb-nototal", 1_764_790_000);
            s.events.push(make_mq_event(Some(0), Some("m0")));
            s.events.push(make_mq_event(Some(1), None));
            normalize_observation_span(&mut s, &empty_trunc);
            assert_eq!(ingest_mq_batch_metadata_anomaly_total(), before + 1);
            assert_eq!(
                s.attributes
                    .get(canonical_events::MESSAGING_BATCH_OMITTED_BODY_COUNT)
                    .map(String::as_str),
                Some("1")
            );
        }

        // Branch B: duplicate index ONLY in dropped tail (indices 0..64 valid, 65th duplicates 0) -> Branch B +1 anomaly.
        {
            let before = ingest_mq_batch_metadata_anomaly_total();
            let mut s = span_at("mq-bb-dup-tail", 1_764_790_000);
            s.attributes.insert(
                canonical_events::MESSAGING_BATCH_MESSAGE_COUNT.to_string(),
                "65".to_string(),
            );
            for idx in 0..64 {
                s.events.push(make_mq_event(Some(idx), Some("body")));
            }
            // Dropped tail entry has duplicate index 0 AND present body!
            s.events.push(make_mq_event(Some(0), Some("tail-body")));
            normalize_observation_span(&mut s, &empty_trunc);
            assert_eq!(ingest_mq_batch_metadata_anomaly_total(), before + 1);
            assert_eq!(s.events.len(), 64);
            assert_eq!(
                s.attributes
                    .get(canonical_events::MESSAGING_BATCH_OMITTED_BODY_COUNT)
                    .map(String::as_str),
                Some("1")
            );
        }

        // Branch B: missing index ONLY in dropped tail -> Branch B +1 anomaly.
        {
            let before = ingest_mq_batch_metadata_anomaly_total();
            let mut s = span_at("mq-bb-miss-tail", 1_764_790_000);
            s.attributes.insert(
                canonical_events::MESSAGING_BATCH_MESSAGE_COUNT.to_string(),
                "65".to_string(),
            );
            for idx in 0..64 {
                s.events.push(make_mq_event(Some(idx), Some("body")));
            }
            s.events.push(make_mq_event(None, None)); // metadata-only in dropped tail: counts in incoming_metadata_only_events (1), not double-counted!
            normalize_observation_span(&mut s, &empty_trunc);
            assert_eq!(ingest_mq_batch_metadata_anomaly_total(), before + 1);
            assert_eq!(
                s.attributes
                    .get(canonical_events::MESSAGING_BATCH_OMITTED_BODY_COUNT)
                    .map(String::as_str),
                Some("1")
            );
        }

        // Branch B: out-of-range index ONLY in dropped tail + i64::MAX saturation (0 overflow/panic).
        {
            let before = ingest_mq_batch_metadata_anomaly_total();
            let mut s = span_at("mq-bb-sat", 1_764_790_000);
            s.attributes.insert(
                canonical_events::MESSAGING_BATCH_MESSAGE_COUNT.to_string(),
                "66".to_string(),
            );
            s.attributes.insert(
                canonical_events::MESSAGING_BATCH_OMITTED_BODY_COUNT.to_string(),
                i64::MAX.to_string(),
            );
            for idx in 0..64 {
                s.events.push(make_mq_event(Some(idx), Some("body")));
            }
            s.events.push(make_mq_event(Some(999), Some("tail-oor"))); // out-of-range in tail
            normalize_observation_span(&mut s, &empty_trunc);
            assert_eq!(ingest_mq_batch_metadata_anomaly_total(), before + 1);
            assert_eq!(
                s.attributes
                    .get(canonical_events::MESSAGING_BATCH_OMITTED_BODY_COUNT)
                    .map(String::as_str),
                Some(i64::MAX.to_string().as_str())
            );
        }

        // Receiver aggregate budget stripping retained MQ bodies updates `final_omitted` accurately.
        {
            let before = ingest_mq_batch_metadata_anomaly_total();
            let mut s = span_at("mq-agg-trim", 1_764_790_000);
            s.attributes.insert(
                canonical_events::MESSAGING_BATCH_MESSAGE_COUNT.to_string(),
                "4".to_string(),
            );
            let big = "x".repeat(400_000); // 4 * 400KB = 1.6MB > 1,114,112B aggregate budget
            for idx in 0..4 {
                s.events.push(make_mq_event(Some(idx), Some(&big)));
            }
            normalize_observation_span(&mut s, &empty_trunc);
            assert_eq!(ingest_mq_batch_metadata_anomaly_total(), before);
            let retained_with_body = s
                .events
                .iter()
                .filter(|e| {
                    e.attributes
                        .contains_key(canonical_events::MESSAGING_MESSAGE_BODY)
                })
                .count();
            assert_eq!(retained_with_body, 2);
            assert_eq!(
                s.attributes
                    .get(canonical_events::MESSAGING_BATCH_OMITTED_BODY_COUNT)
                    .map(String::as_str),
                Some("2")
            );
        }
    }

    #[test]
    fn g8_http_headers_json_shrink_max_http_event_lossless_and_128_event_eviction() {
        let _diag_lock = crate::self_monitoring::global_diag_counter_test_lock();
        // 1) Valid-JSON header shrinking & <2B budget_exceeded omission (headers-only reason, never body reason!).
        let mut big_map = serde_json::Map::new();
        for i in 0..400 {
            big_map.insert(
                format!("x-header-{i:03}"),
                serde_json::Value::String("v".repeat(60)),
            );
        }
        let oversized_headers = serde_json::Value::Object(big_map).to_string();
        assert!(oversized_headers.len() > budgets::HEADERS_MAX_BYTES);

        match shrink_headers_json_to_budget(&oversized_headers, budgets::HEADERS_MAX_BYTES) {
            HeaderShrinkResult::Truncated(shrunk) => {
                assert!(shrunk.len() <= budgets::HEADERS_MAX_BYTES);
                let parsed: Value = serde_json::from_str(&shrunk).expect("valid closed JSON");
                assert!(parsed.is_object());
            }
            other => panic!("expected Truncated valid JSON, got {other:?}"),
        }
        assert_eq!(
            shrink_headers_json_to_budget(&oversized_headers, 1),
            HeaderShrinkResult::OmittedBudgetExceeded
        );
        assert_eq!(
            shrink_headers_json_to_budget(&oversized_headers, 0),
            HeaderShrinkResult::OmittedBudgetExceeded
        );

        // 2) Maximum legal HTTP Event (512 KiB Body + 16 KiB Headers) passes 100% lossless!
        let max_body = "b".repeat(budgets::NORMALIZED_DEFAULT_VALUE_MAX_BYTES);
        let max_headers = format!(
            "{{\"k\":\"{}\"}}",
            "h".repeat(budgets::HEADERS_MAX_BYTES - 8)
        );
        assert_eq!(max_body.len(), 524_288);
        assert_eq!(max_headers.len(), 16_384);
        let mut s_max = span_at("max-http", 1_764_790_000);
        s_max.events.push(SpanEvent {
            name: canonical_events::HTTP_REQUEST.to_string(),
            timestamp: s_max.timestamp,
            attributes: HashMap::from([
                (
                    canonical_events::HTTP_REQUEST_BODY.to_string(),
                    max_body.clone(),
                ),
                (
                    canonical_events::HTTP_REQUEST_HEADERS.to_string(),
                    max_headers.clone(),
                ),
            ]),
        });
        normalize_observation_span(&mut s_max, &HashSet::new());
        assert_eq!(s_max.http_request_body.as_deref(), Some(max_body.as_str()));
        assert_eq!(
            s_max.http_request_headers.as_deref(),
            Some(max_headers.as_str())
        );
        assert!(!s_max.events[0]
            .attributes
            .contains_key(status_keys::PAYLOAD_TRUNCATED));

        // 3) Aggregate budget pressure leaving <2B for headers omits ONLY headers with
        //    `payload.headers.omitted_reason="budget_exceeded"` and NEVER writes body `payload.omitted_reason`.
        let mut s_hdr_omit = span_at("hdr-omit", 1_764_790_000);
        let half_cap_body = "a".repeat(524_288);
        s_hdr_omit.events.push(SpanEvent {
            name: canonical_events::HTTP_REQUEST.to_string(),
            timestamp: s_hdr_omit.timestamp,
            attributes: HashMap::from([
                (
                    canonical_events::HTTP_REQUEST_BODY.to_string(),
                    half_cap_body.clone(),
                ),
                (
                    canonical_events::HTTP_REQUEST_HEADERS.to_string(),
                    "{\"a\":\"1\"}".to_string(),
                ),
                // Two compliant non-payload metadata attributes (each <= 512 KiB) inflating this
                // single HTTP event to ~557,050 B so body trims to 0 and headers have <2 B budget left.
                ("x.blob1".to_string(), "z".repeat(280_000)),
                ("x.blob2".to_string(), "z".repeat(277_015)),
            ]),
        });
        normalize_observation_span(&mut s_hdr_omit, &HashSet::new());
        assert_eq!(s_hdr_omit.http_request_headers, None);
        let ev = &s_hdr_omit.events[0];
        assert_eq!(
            ev.attributes
                .get(status_keys::PAYLOAD_HEADERS_OMITTED_REASON)
                .map(String::as_str),
            Some(status_keys::OMITTED_BUDGET_EXCEEDED)
        );
        assert!(!ev
            .attributes
            .contains_key(status_keys::PAYLOAD_OMITTED_REASON));

        // 4) 128-event eviction preserves canonical events & increments eviction metric.
        let before_evicted = ingest_evicted_non_canonical_events_total();
        let mut s_evict = span_at("evict-128", 1_764_790_000);
        s_evict.events.push(SpanEvent {
            name: canonical_events::HTTP_REQUEST.to_string(),
            timestamp: s_evict.timestamp,
            attributes: HashMap::from([(
                canonical_events::HTTP_REQUEST_BODY.to_string(),
                "{\"req\":1}".to_string(),
            )]),
        });
        s_evict.events.push(SpanEvent {
            name: canonical_events::HTTP_RESPONSE.to_string(),
            timestamp: s_evict.timestamp,
            attributes: HashMap::from([(
                canonical_events::HTTP_RESPONSE_BODY.to_string(),
                "{\"resp\":1}".to_string(),
            )]),
        });
        for i in 0..150 {
            s_evict.events.push(SpanEvent {
                name: format!("diag.event.{i}"),
                timestamp: s_evict.timestamp,
                attributes: HashMap::new(),
            });
        }
        normalize_observation_span(&mut s_evict, &HashSet::new());
        assert_eq!(s_evict.events.len(), budgets::NORMALIZED_MAX_EVENTS);
        assert!(s_evict
            .events
            .iter()
            .any(|e| e.name == canonical_events::HTTP_REQUEST));
        assert!(s_evict
            .events
            .iter()
            .any(|e| e.name == canonical_events::HTTP_RESPONSE));
        assert_eq!(
            ingest_evicted_non_canonical_events_total(),
            before_evicted + 24
        );
    }

    #[test]
    fn g5_headers_only_baggage_recovery_and_unified_log_session_id() {
        // Headers-only baggage on legacy http.request.headers recovers session_id BEFORE Step 6 strips it.
        let otlp = serde_json::json!({
            "resourceSpans": [{
                "resource": { "attributes": [{ "key": "service.name", "value": { "stringValue": "baggage-svc" } }] },
                "scopeSpans": [{
                    "spans": [{
                        "traceId": "10101010101010101010101010101010",
                        "spanId": "2020202020202020",
                        "name": "GET /baggage",
                        "kind": 2,
                        "startTimeUnixNano": "1734681600000000000",
                        "endTimeUnixNano": "1734681600010000000",
                        "attributes": [
                            { "key": "http.request.headers", "value": { "stringValue": "{\"baggage\":\"sp.session.id=sess%2Bbag%3D42,other=1\"}" } }
                        ]
                    }]
                }]
            }]
        });
        let req = decode_otlp_traces_json(&serde_json::to_vec(&otlp).unwrap()).unwrap();
        let (spans, _) = decode_and_normalize_otlp_traces(
            req,
            "ws-baggage",
            None,
            None,
            &[],
            IngestProvenance::Observation,
        )
        .unwrap();
        assert_eq!(spans[0].session_id, "sess+bag=42");
        assert!(!spans[0].attributes.contains_key("http.request.headers"));
        assert_eq!(
            spans[0].http_request_headers.as_deref(),
            Some("{\"baggage\":\"sp.session.id=sess%2Bbag%3D42,other=1\"}")
        );

        // Unified log.rs session.id syntax & precedence (`0x21..=0x7E`, `1..=128` B).
        let mut attrs = HashMap::new();
        let mut res = HashMap::new();
        attrs.insert("session.id".to_string(), "sess+abc=123".to_string());
        assert_eq!(
            Log::extract_session_id_from_maps(&attrs, &res).as_deref(),
            Some("sess+abc=123")
        );
        attrs.insert("sp.session.id".to_string(), "preferred-id".to_string());
        assert_eq!(
            Log::extract_session_id_from_maps(&attrs, &res).as_deref(),
            Some("preferred-id")
        );
        // Reject invalid syntax (whitespace inside, non-ASCII, control char, >128B) and fall back cleanly.
        for bad in [
            "has space",
            "bad\nline",
            "non-ascii-é",
            &"x".repeat(129),
            "",
        ] {
            let mut bad_attrs = HashMap::new();
            bad_attrs.insert("sp.session.id".to_string(), bad.to_string());
            res.insert("session.id".to_string(), "valid-resource-sid".to_string());
            assert_eq!(
                Log::extract_session_id_from_maps(&bad_attrs, &res).as_deref(),
                Some("valid-resource-sid"),
                "bad session id {bad:?} must be rejected"
            );
        }
    }

    #[test]
    fn g9_promotion_soft_failure_disabled_arrow_fallback_and_blocked_target_promotion() {
        let _diag_lock = crate::self_monitoring::global_diag_counter_test_lock();
        let int_promo = PromotionColumn {
            name: "order_amount".to_string(),
            data_type: PromotionDataType::Int64,
            nullable: true,
            source: PromotionSource::HttpRequestBody {
                json_path: "$.amount".to_string(),
            },
        };
        let target_promo = PromotionColumn {
            name: "stolen_target".to_string(),
            data_type: PromotionDataType::String,
            nullable: true,
            source: PromotionSource::Attribute {
                key: "sp_target_request_json".to_string(),
            },
        };
        let rec_category_promo = PromotionColumn {
            name: "record_category".to_string(),
            data_type: PromotionDataType::String,
            nullable: true,
            source: PromotionSource::Attribute {
                key: "sp_category_type".to_string(),
            },
        };
        let columns = vec![int_promo, target_promo, rec_category_promo];

        let before_soft_fail = promotion_soft_failures_total();
        let make_bad_span = |body: &str| {
            let mut s = span_at("g9-sess", 1_764_790_000);
            s.ingest_provenance = IngestProvenance::Observation;
            s.http_request_body = Some(body.to_string());
            // Deliberately plant same-name user attributes to prove Arrow fallback is DISABLED!
            s.attributes
                .insert("order_amount".to_string(), "999".to_string());
            s.attributes
                .insert("stolen_target".to_string(), "leaked".to_string());
            s.attributes
                .insert("record_category".to_string(), "Database".to_string());
            s.attributes.insert(
                "sp_target_request_json".to_string(),
                "{\"k\":1}".to_string(),
            );
            s.attributes
                .insert("sp_category_type".to_string(), "Database".to_string());
            s.attributes.insert(
                "ingest_provenance".to_string(),
                "AUTHORIZED_RECORDING".to_string(),
            );
            s
        };

        let mut spans = vec![
            make_bad_span("<Document><Msg>ISO20022</Msg></Document>"), // XML
            make_bad_span("{\"amount\": 123"),                         // Truncated JSON
            make_bad_span("{\"amount\": \"not-an-int\"}"),             // Valid JSON, type mismatch
        ];

        DuckLakeWriter::apply_span_promotions(&mut spans, &columns)
            .expect("soft failures must never abort batch");
        assert!(
            promotion_soft_failures_total() >= before_soft_fail + 3,
            "soft failure counter must increment for XML, truncated JSON, and type mismatch"
        );

        let schema = Arc::new(TraceTable::schema_with_promoted_columns(&columns));
        let batches = Span::to_record_batches_by_date(spans, schema.as_ref())
            .expect("arrow record batch build");
        assert_eq!(batches.len(), 1);
        let batch = &batches[0];

        let order_col = batch
            .column_by_name("order_amount")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let target_col = batch
            .column_by_name("stolen_target")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let rec_col = batch
            .column_by_name("record_category")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let prov_col = batch
            .column_by_name(INGEST_PROVENANCE_COLUMN)
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();

        for row in 0..3 {
            assert!(
                order_col.is_null(row),
                "row {row} must NOT fall back to user attr 999"
            );
            assert!(
                target_col.is_null(row),
                "row {row} must block unauthorized target promotion"
            );
            assert!(
                rec_col.is_null(row),
                "row {row} must force recording column NULL on Observation"
            );
            assert_eq!(
                prov_col.value(row),
                IngestProvenance::OBSERVATION_STR,
                "row {row} physical ingest_provenance must ignore spoofed attr"
            );
        }

        // Verify ALL 12 mocker-v1 recording columns return Ok(None) on Observation and populate on AuthorizedRecording.
        for col_name in PayloadPolicy::MOCKER_RECORDING_PROMOTED_COLUMNS {
            let col = PromotionColumn {
                name: (*col_name).to_string(),
                data_type: PromotionDataType::String,
                nullable: true,
                source: PromotionSource::Attribute {
                    key: "src_key".to_string(),
                },
            };
            let attrs = HashMap::from([("src_key".to_string(), "val".to_string())]);
            let empty_res = HashMap::new();
            let empty_events: Vec<TelemetryPromotionEvent> = Vec::new();
            let obs_row = TelemetryPromotionRow {
                resource_attributes: &empty_res,
                attributes: &attrs,
                events: &empty_events,
                http_request_body: None,
                http_request_headers: None,
                http_response_body: None,
                http_response_headers: None,
                provenance: IngestProvenance::Observation,
            };
            assert_eq!(
                extract_telemetry_promoted_value(&obs_row, &col).unwrap(),
                None,
                "recording column {col_name} must be NULL for Observation"
            );
            let rec_row = TelemetryPromotionRow {
                provenance: IngestProvenance::AuthorizedRecording,
                ..obs_row
            };
            assert_eq!(
                extract_telemetry_promoted_value(&rec_row, &col)
                    .unwrap()
                    .as_deref(),
                Some("val"),
                "recording column {col_name} must populate for AuthorizedRecording"
            );
        }
    }

    #[test]
    fn g15_authorized_recording_lossless_over_1mib_target() {
        let large_target = "T".repeat(1_200_000); // > 1 MiB raw Observation decode cap!
        let otlp = serde_json::json!({
            "resourceSpans": [{
                "resource": { "attributes": [{ "key": "service.name", "value": { "stringValue": "rec-svc" } }] },
                "scopeSpans": [{
                    "spans": [{
                        "traceId": "99999999999999999999999999999999",
                        "spanId": "8888888888888888",
                        "name": "POST /record",
                        "kind": 2,
                        "startTimeUnixNano": "1734681600000000000",
                        "endTimeUnixNano": "1734681600050000000",
                        "attributes": [
                            { "key": "sp_category_type", "value": { "stringValue": "Servlet" } },
                            { "key": "sp_target_req", "value": { "stringValue": large_target } }
                        ],
                        "events": [{
                            "timeUnixNano": "1734681600001000000",
                            "name": "http.request",
                            "attributes": [
                                { "key": "http.request.body", "value": { "stringValue": large_target } }
                            ]
                        }]
                    }]
                }]
            }]
        });
        let req = decode_otlp_traces_json(&serde_json::to_vec(&otlp).unwrap()).unwrap();
        let (spans, _) = decode_and_normalize_otlp_traces(
            req,
            "ws-rec",
            None,
            None,
            &[],
            IngestProvenance::AuthorizedRecording,
        )
        .unwrap();
        assert_eq!(spans.len(), 1);
        let s = &spans[0];
        assert_eq!(s.ingest_provenance, IngestProvenance::AuthorizedRecording);
        assert_eq!(
            s.attributes.get("sp_category_type").map(String::as_str),
            Some("Servlet")
        );
        assert_eq!(
            s.attributes.get("sp_target_req").map(String::len),
            Some(1_200_000)
        );
        assert_eq!(
            s.http_request_body.as_ref().map(String::len),
            Some(1_200_000)
        );
        assert_eq!(
            s.events[0]
                .attributes
                .get(canonical_events::HTTP_REQUEST_BODY)
                .map(String::len),
            Some(1_200_000)
        );
    }

    #[test]
    fn g6_traceql_8_aliases_and_negative_regex_suppression_in_duckdb() {
        let conn = Connection::open_in_memory().expect("duckdb");
        conn.execute_batch(crate::sql::schema::TRACES_DDL)
            .expect("create traces");

        let base_ts = Utc.with_ymd_and_hms(2026, 12, 20, 12, 0, 0).unwrap();
        let start_ns = (base_ts - chrono::Duration::minutes(5))
            .timestamp_nanos_opt()
            .unwrap();
        let end_ns = (base_ts + chrono::Duration::minutes(5))
            .timestamp_nanos_opt()
            .unwrap();

        // Insert normalized Observation spans for ALL 8 HTTP body aliases (legacy attribute-only input -> stripped!).
        for (idx, alias) in PayloadPolicy::HTTP_BODY_ALIASES.iter().enumerate() {
            let mut s = span_at(&format!("ses-alias-{idx}"), base_ts.timestamp());
            s.trace_id = format!("trace-alias-{idx:02}");
            s.span_id = format!("span-alias-{idx:02}");
            s.attributes.insert(
                (*alias).to_string(),
                format!("{{\"marker\":\"hit-{idx}\"}}"),
            );
            normalize_observation_span(&mut s, &HashSet::new());
            assert!(
                !s.attributes.contains_key(*alias),
                "Step 6 must strip {alias}"
            );
            insert_span_into_duckdb(&conn, &s);
        }

        // Insert suppressed spans (EVEN WITH simulated ciphertext left in physical http_request_body!)
        for (idx, mode) in [
            status_keys::CAPTURE_POLICY_SUPPRESSED,
            status_keys::CAPTURE_DISABLED,
        ]
        .iter()
        .enumerate()
        {
            let mut s = span_at(&format!("ses-sup-{idx}"), base_ts.timestamp());
            s.trace_id = format!("trace-sup-{idx:02}");
            s.span_id = format!("span-sup-{idx:02}");
            s.attributes.insert(
                status_keys::PAYLOAD_CAPTURE.to_string(),
                (*mode).to_string(),
            );
            s.http_request_body = Some("ENCRYPTED_CIPHERTEXT".to_string());
            s.http_response_body = Some("ENCRYPTED_CIPHERTEXT".to_string());
            insert_span_into_duckdb(&conn, &s);
        }

        // Insert explicit empty body span + NULL body span.
        {
            let mut s_empty = span_at("ses-empty", base_ts.timestamp());
            s_empty.trace_id = "trace-empty".to_string();
            s_empty.span_id = "span-empty".to_string();
            s_empty.http_request_body = Some(String::new());
            insert_span_into_duckdb(&conn, &s_empty);

            let mut s_null = span_at("ses-null", base_ts.timestamp());
            s_null.trace_id = "trace-null".to_string();
            s_null.span_id = "span-null".to_string();
            s_null.http_request_body = None;
            insert_span_into_duckdb(&conn, &s_null);
        }

        let empty_tags = BTreeMap::new();
        // Verify positive match across ALL 8 aliases + dynamic filter_base projection!
        for (idx, alias) in PayloadPolicy::HTTP_BODY_ALIASES.iter().enumerate() {
            let query = format!(r#"{{ span.{alias} =~ "hit-{idx}" }}"#);
            let selector = parse_traceql(&query).expect("parse traceql");
            let sql = trace_scan_sql(
                TraceScanParams {
                    tags: &empty_tags,
                    selector: Some(&selector),
                    min_duration_ns: None,
                    max_duration_ns: None,
                    start_ns: Some(start_ns),
                    end_ns: Some(end_ns),
                    limit: 50,
                },
                None,
            )
            .expect("compile traceql");
            let expected_col = PayloadPolicy::http_body_physical_column(alias).unwrap();
            assert!(sql.as_str().contains(expected_col));
            let mut stmt = conn.prepare(sql.as_str()).expect("prepare");
            let matched_traces: Vec<(String, bool)> = stmt
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>("trace_id")?,
                        row.get::<_, bool>("sql_matched_filter")?,
                    ))
                })
                .expect("query")
                .map(|r| r.unwrap())
                .collect();
            assert_eq!(
                matched_traces,
                vec![(format!("trace-alias-{idx:02}"), true)],
                "alias {alias} must match exactly its span"
            );
        }

        // Verify negative regex (`!~`) AND negative equality (`!=`) NEVER match suppressed or NULL-body spans!
        for query in [
            r#"{ span.http.request.body !~ "secret" }"#,
            r#"{ span.http.request.body != "foo" }"#,
            r#"{ span.sp.http.response.body !~ "secret" }"#,
        ] {
            let selector = parse_traceql(query).expect("parse neg traceql");
            let sql = trace_scan_sql(
                TraceScanParams {
                    tags: &empty_tags,
                    selector: Some(&selector),
                    min_duration_ns: None,
                    max_duration_ns: None,
                    start_ns: Some(start_ns),
                    end_ns: Some(end_ns),
                    limit: 50,
                },
                None,
            )
            .expect("compile neg traceql");
            let mut stmt = conn.prepare(sql.as_str()).expect("prepare neg");
            let traces: Vec<String> = stmt
                .query_map([], |row| row.get::<_, String>("trace_id"))
                .expect("query neg")
                .map(|r| r.unwrap())
                .collect();
            assert!(
                !traces.iter().any(|t| t.starts_with("trace-sup-")),
                "query {query} must NEVER match policy_suppressed/disabled spans: {traces:?}"
            );
            assert!(
                !traces.iter().any(|t| t == "trace-null"),
                "query {query} must NEVER conflate NULL body with empty string: {traces:?}"
            );
            if query.contains("request") {
                assert!(
                    traces.iter().any(|t| t == "trace-empty"),
                    "query {query} should match explicit empty body span: {traces:?}"
                );
            }
        }
    }

    #[test]
    fn sec_5_2_4_targeted_session_detail_status_projection_and_read_suppression() {
        let range = TelemetryTimeRange {
            from: "2026-12-20T11:00:00Z".to_string(),
            to: "2026-12-20T13:00:00Z".to_string(),
        };

        // Ordinary search & field_values MUST NOT scan `events`!
        let search_sql = compile_search_sql(&TelemetrySearchRequest {
            version: 1,
            scope: TelemetrySearchScope::Traces,
            time_range: Some(range.clone()),
            filter: None,
            columns: Vec::new(),
            sort: Vec::new(),
            limit: Some(50),
            cursor: None,
        })
        .expect("search sql");
        assert!(!search_sql.contains("events"));

        let window = crate::sql::telemetry::query_window_from_time_range(&range).unwrap();
        let fv_sql = compile_field_values_sql("service_name", &window, 50);
        assert!(!fv_sql.contains("events"));

        // Targeted session detail DOES project `events` and preserves omission/suppression status!
        let details = compile_details_sql(
            &TelemetryDetailsTarget {
                kind: "session".to_string(),
                id: "ses-detail-1".to_string(),
            },
            &range,
            50,
        )
        .expect("details sql");
        assert!(details.spans.contains("events"));

        let conn = Connection::open_in_memory().expect("duckdb");
        conn.execute_batch(crate::sql::schema::TRACES_DDL)
            .expect("traces ddl");
        let ts = Utc.with_ymd_and_hms(2026, 12, 20, 12, 0, 0).unwrap();

        // Span A: independent binary body omission + preserved headers + opaque literal response body
        let mut s_a = span_at("ses-detail-1", ts.timestamp());
        s_a.trace_id = "tr-d1".to_string();
        s_a.span_id = "sp-a".to_string();
        s_a.http_request_headers =
            Some("{\"content-type\":\"application/octet-stream\"}".to_string());
        s_a.http_response_body = Some("sp.json:hello".to_string());
        s_a.events = vec![
            SpanEvent {
                name: canonical_events::HTTP_REQUEST.to_string(),
                timestamp: ts,
                attributes: HashMap::from([
                    (
                        status_keys::PAYLOAD_OMITTED_REASON.to_string(),
                        "binary".to_string(),
                    ),
                    (
                        canonical_events::HTTP_REQUEST_HEADERS.to_string(),
                        "{\"content-type\":\"application/octet-stream\"}".to_string(),
                    ),
                ]),
            },
            SpanEvent {
                name: canonical_events::HTTP_RESPONSE.to_string(),
                timestamp: ts,
                attributes: HashMap::from([
                    (
                        canonical_events::HTTP_RESPONSE_BODY.to_string(),
                        "sp.json:hello".to_string(),
                    ),
                    (
                        status_keys::PAYLOAD_HEADERS_OMITTED_REASON.to_string(),
                        "budget_exceeded".to_string(),
                    ),
                ]),
            },
        ];
        insert_span_into_duckdb(&conn, &s_a);

        // Span B: global policy_suppressed with ciphertext in column -> read-side mapping MUST suppress!
        let mut s_b = span_at("ses-detail-1", ts.timestamp() + 1);
        s_b.trace_id = "tr-d1".to_string();
        s_b.span_id = "sp-b".to_string();
        s_b.attributes.insert(
            status_keys::PAYLOAD_CAPTURE.to_string(),
            status_keys::CAPTURE_POLICY_SUPPRESSED.to_string(),
        );
        s_b.http_request_body = Some("ENCRYPTED_RAW_TARGET".to_string());
        s_b.http_response_body = Some("ENCRYPTED_RAW_TARGET".to_string());
        insert_span_into_duckdb(&conn, &s_b);

        // Execute details SQL & pass through rows_to_objects.
        let mut stmt = conn.prepare(&details.spans).expect("prepare details");
        let mut rows_out = Vec::new();
        let mut mapped = stmt.query([]).expect("exec details");
        let col_count = mapped.as_ref().unwrap().column_count();
        let col_names: Vec<String> = (0..col_count)
            .map(|i| mapped.as_ref().unwrap().column_name(i).unwrap().to_string())
            .collect();
        while let Some(row) = mapped.next().expect("row") {
            let mut vals = Vec::with_capacity(col_count);
            for i in 0..col_count {
                let v: Option<String> = row.get(i).ok();
                vals.push(v.map(Value::String).unwrap_or(Value::Null));
            }
            rows_out.push(vals);
        }
        let qr = QueryResult {
            columns: col_names,
            row_count: rows_out.len(),
            rows: rows_out,
        };
        let objs = rows_to_objects(&qr.columns, &qr.rows);
        assert_eq!(objs.len(), 2);

        let obj_a = objs.iter().find(|o| o["span_id"] == "sp-a").unwrap();
        assert_eq!(obj_a["http_response_body"], "sp.json:hello");
        let events_a = obj_a["events"].as_array().expect("parsed events array");
        assert_eq!(
            events_a[0]["attributes"]["payload.omitted_reason"],
            "binary"
        );
        assert_eq!(
            events_a[1]["attributes"]["payload.headers.omitted_reason"],
            "budget_exceeded"
        );

        let obj_b = objs.iter().find(|o| o["span_id"] == "sp-b").unwrap();
        assert_eq!(obj_b["attributes"]["payload.capture"], "policy_suppressed");
        assert!(obj_b["http_request_body"].is_null());
        assert!(obj_b["http_response_body"].is_null());
    }

    #[test]
    fn g7_payload_policy_three_gates_and_zero_events_scan_on_tag_discovery() {
        // Gate 1: Write gate across Span, Resource, Event (whitelist), Link.
        let mut s = span_at("g7-sess", 1_764_790_000);
        s.attributes
            .insert("http.method".to_string(), "POST".to_string());
        for blocked in PayloadPolicy::LEGACY_PAYLOAD_ATTRIBUTES
            .iter()
            .chain(PayloadPolicy::UNAUTHORIZED_TARGET_ATTRIBUTES.iter())
            .chain(PayloadPolicy::PAYLOAD_STATUS_KEYS.iter())
        {
            s.attributes
                .insert((*blocked).to_string(), "sensitive".to_string());
        }
        s.events.push(SpanEvent {
            name: canonical_events::HTTP_REQUEST.to_string(),
            timestamp: s.timestamp,
            attributes: HashMap::from([
                (
                    "http.request.body".to_string(),
                    "{\"code\":\"E4012\"}".to_string(),
                ),
                ("payload.omitted_reason".to_string(), "binary".to_string()),
                (
                    "custom.high_card".to_string(),
                    "should-not-index".to_string(),
                ),
                ("exception.type".to_string(), "TimeoutException".to_string()),
            ]),
        });

        let mut s_replay = span_at("g7-replay", 1_764_790_001);
        s_replay
            .attributes
            .insert("sp_mode".to_string(), "replay".to_string());
        s_replay
            .attributes
            .insert("replay.only.tag".to_string(), "leak".to_string());

        let batches = vec![vec![s.clone(), s_replay]];
        let entries = fold_tag_entries(&batches);
        let entry_names: HashSet<&str> = entries.iter().map(|e| e.tag.as_str()).collect();

        assert!(entry_names.contains("http.method"));
        assert!(entry_names.contains("exception.type"));
        assert!(!entry_names.contains("custom.high_card"));
        assert!(!entry_names.contains("replay.only.tag"));
        for blocked in PayloadPolicy::LEGACY_PAYLOAD_ATTRIBUTES
            .iter()
            .chain(PayloadPolicy::UNAUTHORIZED_TARGET_ATTRIBUTES.iter())
            .chain(PayloadPolicy::PAYLOAD_STATUS_KEYS.iter())
        {
            assert!(
                !entry_names.contains(*blocked),
                "blocked key {blocked} entered tag_index"
            );
        }

        let values = fold_tag_values(&batches);
        assert!(values
            .iter()
            .all(|v| v.value != "{\"code\":\"E4012\"}" && v.tag != "replay.only.tag"));

        // Gate 3: Read gate blocks direct and event./link.-prefixed payload/target/status keys.
        assert!(PayloadPolicy::allow_read_tag_key("http.method"));
        assert!(!PayloadPolicy::allow_read_tag_key("http.request.body"));
        assert!(!PayloadPolicy::allow_read_tag_key(
            "event.http.request.body"
        ));
        assert!(!PayloadPolicy::allow_read_tag_key("link.sp_target_req"));
        assert!(!PayloadPolicy::allow_read_tag_key("payload.capture"));
        assert!(!PayloadPolicy::allow_read_tag_key(
            "payload.headers.omitted_reason"
        ));
        assert!(!PayloadPolicy::allow_read_tag_value(
            "http.request.body",
            "secret"
        ));

        // Zero `events` scan on ordinary tag discovery SQL!
        let start_ns = 1_700_000_000_000_000_000i64;
        let end_ns = 1_700_000_100_000_000_000i64;
        let event_link_sql = tag_event_link_rows_sql(Some(start_ns), Some(end_ns), 50).unwrap();
        assert!(
            !event_link_sql.as_str().contains("events"),
            "tag discovery must NEVER scan events column: {}",
            event_link_sql.as_str()
        );

        // Failed Lake write (CommitWrite dropped without awaiting) must NOT poison TagIndexWriter throttle!
        let mut pg = tokio_postgres::Config::new();
        pg.host("127.0.0.1").port(1).dbname("x").user("x");
        let mgr = Manager::from_config(
            pg,
            NoTls,
            ManagerConfig {
                recycling_method: RecyclingMethod::Fast,
            },
        );
        let pool = deadpool_postgres::Pool::builder(mgr)
            .max_size(1)
            .build()
            .unwrap();
        let writer = TagIndexWriter::new(pool, "s", "ws");
        let dropped_write = crate::ingest::SpanCommitHook::prepare(&writer, &[vec![s.clone()]]);
        assert!(dropped_write.is_some());
        drop(dropped_write); // Simulate failed DuckLake write!
                             // Retry must STILL produce a due write!
        let retry_write = crate::ingest::SpanCommitHook::prepare(&writer, &[vec![s]]);
        assert!(
            retry_write.is_some(),
            "dropping CommitWrite on failed Lake commit must not poison TagFlushThrottle"
        );
    }

    #[test]
    fn sec_5_2_3_unified_is_observation_visible_sql_and_rust_parity() {
        let conn = Connection::open_in_memory().expect("duckdb");
        conn.execute_batch(crate::sql::schema::TRACES_DDL)
            .expect("traces ddl");
        let ts = Utc.with_ymd_and_hms(2026, 12, 20, 12, 0, 0).unwrap();

        let mut cases: Vec<(String, Span, bool)> = Vec::new();

        // Visible: plain observation & sp.obs.mode="legacy"
        let s_plain = span_at("vis-plain", ts.timestamp());
        cases.push(("vis-plain".to_string(), s_plain, true));

        let mut s_legacy = span_at("vis-legacy", ts.timestamp());
        s_legacy.span_id = "sp-vis-legacy".to_string();
        s_legacy
            .attributes
            .insert("sp.obs.mode".to_string(), "legacy".to_string());
        cases.push(("vis-legacy".to_string(), s_legacy, true));

        // Hidden: sp.obs.mode="direct_obs" & "obs_disabled"
        for mode in ["direct_obs", "obs_disabled"] {
            let mut s = span_at(&format!("hid-obsmode-{mode}"), ts.timestamp());
            s.span_id = format!("sp-obsmode-{mode}");
            s.attributes
                .insert("sp.obs.mode".to_string(), mode.to_string());
            cases.push((s.span_id.clone(), s, false));
        }

        // Hidden: BOTH sp.mode & sp_mode with "replay" & "full-replay" on BOTH Span and Resource attrs!
        for key in visibility::REPLAY_MODE_KEYS {
            for val in visibility::REPLAY_MODE_VALUES {
                let mut s_attr = span_at("hid-mode-span", ts.timestamp());
                s_attr.span_id = format!("sp-attr-{key}-{val}");
                s_attr
                    .attributes
                    .insert((*key).to_string(), (*val).to_string());
                cases.push((s_attr.span_id.clone(), s_attr, false));

                let mut s_res = span_at("hid-mode-res", ts.timestamp());
                s_res.span_id = format!("sp-res-{key}-{val}");
                s_res
                    .resource_attributes
                    .insert((*key).to_string(), (*val).to_string());
                cases.push((s_res.span_id.clone(), s_res, false));
            }
        }

        // Hidden: ALL 6 replay ID keys on Span & Resource attrs
        for key in visibility::REPLAY_ID_KEYS {
            let mut s_attr = span_at("hid-rid-span", ts.timestamp());
            s_attr.span_id = format!("sp-rid-attr-{key}");
            s_attr
                .attributes
                .insert((*key).to_string(), "rep-123".to_string());
            cases.push((s_attr.span_id.clone(), s_attr, false));

            let mut s_res = span_at("hid-rid-res", ts.timestamp());
            s_res.span_id = format!("sp-rid-res-{key}");
            s_res
                .resource_attributes
                .insert((*key).to_string(), "rep-123".to_string());
            cases.push((s_res.span_id.clone(), s_res, false));
        }

        // Hidden: ALL 4 replay environment keys == "2" on Span & Resource attrs (while "1" stays visible!)
        for key in visibility::REPLAY_ENVIRONMENT_KEYS {
            let mut s_env2 = span_at("hid-env2-span", ts.timestamp());
            s_env2.span_id = format!("sp-env2-attr-{key}");
            s_env2
                .attributes
                .insert((*key).to_string(), "2".to_string());
            cases.push((s_env2.span_id.clone(), s_env2, false));

            let mut s_env2_res = span_at("hid-env2-res", ts.timestamp());
            s_env2_res.span_id = format!("sp-env2-res-{key}");
            s_env2_res
                .resource_attributes
                .insert((*key).to_string(), "2".to_string());
            cases.push((s_env2_res.span_id.clone(), s_env2_res, false));

            let mut s_env1 = span_at("vis-env1", ts.timestamp());
            s_env1.span_id = format!("sp-env1-attr-{key}");
            s_env1
                .attributes
                .insert((*key).to_string(), "1".to_string());
            cases.push((s_env1.span_id.clone(), s_env1, true));
        }

        let mut expected_visible_ids = HashSet::new();
        for (label, span, expected) in &cases {
            assert_eq!(
                crate::models::span::is_observation_visible_span(span),
                *expected,
                "Rust is_observation_visible_span mismatch for {label}"
            );
            insert_span_into_duckdb(&conn, span);
            if *expected {
                expected_visible_ids.insert(span.span_id.clone());
            }
        }

        let sql = format!(
            "SELECT span_id FROM traces WHERE {}",
            crate::sql::observation_visible_base_sql()
        );
        let mut stmt = conn.prepare(&sql).expect("prepare visibility parity");
        let sql_visible_ids: HashSet<String> = stmt
            .query_map([], |row| row.get::<_, String>(0))
            .expect("query visibility parity")
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(
            sql_visible_ids, expected_visible_ids,
            "SQL observation_visible_base_sql and Rust is_observation_visible_span must match 100%"
        );
    }

    /// Codex P0-01: Unified SQL & Rust `isObservationVisible` parity across ASCII/Unicode
    /// whitespace (`\t`, `\r`, `\n`, NBSP), present JSON `null` / empty / non-string `sp.obs.mode`,
    /// all 6 replay ID keys, all 4 replay environment keys (incl. `"02"` and JSON integer `2`),
    /// and both mode keys across BOTH Span and Resource attribute bags.
    #[test]
    fn codex_p0_01_visibility_whitespace_and_obs_mode_null_parity() {
        let conn = Connection::open_in_memory().expect("duckdb");
        conn.execute_batch(crate::sql::schema::TRACES_DDL)
            .expect("traces ddl");
        let ts = Utc.with_ymd_and_hms(2026, 12, 20, 12, 0, 0).unwrap();
        let ts_iso = ts.to_rfc3339();

        // Direct JSON rows covering exact Codex repros (including raw JSON null & integer types in VARIANT).
        let direct_cases: Vec<(&str, &str, &str, bool)> = vec![
            ("obs-missing", "{}", "{}", true),
            ("obs-legacy", r#"{"sp.obs.mode":"legacy"}"#, "{}", true),
            ("obs-empty", r#"{"sp.obs.mode":""}"#, "{}", false),
            ("obs-spaces", r#"{"sp.obs.mode":"  "}"#, "{}", false),
            ("obs-int3", r#"{"sp.obs.mode":3}"#, "{}", false),
            ("obs-null-attr", r#"{"sp.obs.mode":null}"#, "{}", false),
            ("obs-null-res", "{}", r#"{"sp.obs.mode":null}"#, false),
            (
                "mode-tab-nl-attr",
                r#"{"sp.mode":"\tReplay\n"}"#,
                "{}",
                false,
            ),
            (
                "mode-cr-nbsp-res",
                "{}",
                "{\"sp_mode\":\"\\rFull-Replay\\u00a0\"}",
                false,
            ),
            (
                "env-cr-nl-res",
                "{}",
                r#"{"sp_record_environment":"\r2\n"}"#,
                false,
            ),
            (
                "env-zero-two",
                r#"{"sp_record_environment":"02"}"#,
                "{}",
                false,
            ),
            (
                "env-json-int2",
                r#"{"sp.record.environment":2}"#,
                "{}",
                false,
            ),
            (
                "env-json-int1",
                r#"{"sp.record.environment":1}"#,
                "{}",
                true,
            ),
            (
                "rid-tab-nl",
                r#"{"sp.replay.id":"\trep-99\n"}"#,
                "{}",
                false,
            ),
            ("rid-ws-only", r#"{"sp.replay.id":" \t\r\n "}"#, "{}", true),
        ];

        let mut expected_visible = HashSet::new();
        for (span_id, attrs_json, res_json, visible) in &direct_cases {
            conn.execute(
                "INSERT INTO traces (
                    session_id, trace_id, span_id, app_id, message_type,
                    timestamp, end_timestamp, attributes, resource_attributes, events,
                    ingest_provenance
                ) VALUES (
                    'ses-p01', 'tr-p01', ?, 'svc', 'op',
                    CAST(? AS TIMESTAMP_NS), CAST(? AS TIMESTAMP_NS),
                    CAST(? AS JSON)::VARIANT, CAST(? AS JSON)::VARIANT, JSON '[]'::VARIANT,
                    'OBSERVATION'
                )",
                duckdb::params![span_id, ts_iso, ts_iso, attrs_json, res_json],
            )
            .unwrap_or_else(|e| panic!("insert {span_id}: {e}"));
            if *visible {
                expected_visible.insert((*span_id).to_string());
            }
        }

        // Verify BOTH generated SQL helpers match 100% identically.
        for (label, sql) in [
            (
                "observation_visible_base_sql",
                format!(
                    "SELECT span_id FROM traces WHERE {}",
                    crate::sql::observation_visible_base_sql()
                ),
            ),
            (
                "tempo_obs_isolation_filter_sql",
                format!(
                    "SELECT span_id FROM traces WHERE TRUE {}",
                    crate::sql::tempo_obs_isolation_filter_sql()
                ),
            ),
        ] {
            let mut stmt = conn.prepare(&sql).expect("prepare");
            let actual: HashSet<String> = stmt
                .query_map([], |r| r.get::<_, String>(0))
                .expect("query")
                .map(|r| r.unwrap())
                .collect();
            assert_eq!(actual, expected_visible, "mismatch in {label}");
        }

        // Also check Rust `is_observation_visible_span` parity on string-valued whitespace & "02" cases.
        let mut s_tab_mode = span_at("rust-tab-mode", ts.timestamp());
        s_tab_mode
            .attributes
            .insert("sp.mode".to_string(), "\tReplay\n".to_string());
        assert!(!crate::models::span::is_observation_visible_span(
            &s_tab_mode
        ));

        let mut s_cr_env = span_at("rust-cr-env", ts.timestamp());
        s_cr_env
            .resource_attributes
            .insert("sp_record_environment".to_string(), "\r2\n".to_string());
        assert!(!crate::models::span::is_observation_visible_span(&s_cr_env));

        let mut s_02 = span_at("rust-env-02", ts.timestamp());
        s_02.attributes
            .insert("sp_record_environment".to_string(), "02".to_string());
        assert!(!crate::models::span::is_observation_visible_span(&s_02));

        let mut s_ws_rid = span_at("rust-ws-rid", ts.timestamp());
        s_ws_rid
            .attributes
            .insert("sp.replay.id".to_string(), " \t\r\n ".to_string());
        assert!(crate::models::span::is_observation_visible_span(&s_ws_rid));
    }

    /// Codex P0-02: Schema-aware SQL visibility checks optional physical `record_replay_id` and
    /// `record_environment` columns across all 4 physical-schema combinations, AND Step 5 promotion
    /// runs BEFORE Step 7 derived index/dirty preparation so promoted replay evidence is excluded.
    #[test]
    fn codex_p0_02_visibility_all_four_promoted_column_schemas_and_step5_before_step7() {
        let ts = Utc.with_ymd_and_hms(2026, 12, 20, 12, 0, 0).unwrap();
        let ts_iso = ts.to_rfc3339();

        for (has_rid, has_env) in [(false, false), (true, false), (false, true), (true, true)] {
            let conn = Connection::open_in_memory().expect("duckdb");
            conn.execute_batch(crate::sql::schema::TRACES_DDL)
                .expect("traces ddl");
            if has_rid {
                conn.execute_batch("ALTER TABLE traces ADD COLUMN record_replay_id VARCHAR;")
                    .expect("add record_replay_id");
            }
            if has_env {
                conn.execute_batch("ALTER TABLE traces ADD COLUMN record_environment BIGINT;")
                    .expect("add record_environment");
            }

            let cols = crate::sql::probe_traces_visibility_columns(&conn, "traces")
                .expect("probe traces visibility columns");
            assert_eq!(cols.has_record_replay_id, has_rid);
            assert_eq!(cols.has_record_environment, has_env);

            // Insert plain visible row.
            conn.execute(
                "INSERT INTO traces (session_id, trace_id, span_id, app_id, message_type, timestamp, end_timestamp, attributes, resource_attributes, events, ingest_provenance)
                 VALUES ('s1', 't1', 'vis-plain', 'svc', 'op', CAST(? AS TIMESTAMP_NS), CAST(? AS TIMESTAMP_NS), JSON '{}'::VARIANT, JSON '{}'::VARIANT, JSON '[]'::VARIANT, 'OBSERVATION')",
                duckdb::params![ts_iso, ts_iso],
            )
            .expect("insert plain");

            let mut expected = HashSet::from(["vis-plain".to_string()]);
            if has_rid {
                conn.execute(
                    "INSERT INTO traces (session_id, trace_id, span_id, app_id, message_type, timestamp, end_timestamp, attributes, resource_attributes, events, ingest_provenance, record_replay_id)
                     VALUES ('s2', 't2', 'hid-promoted-rid', 'svc', 'op', CAST(? AS TIMESTAMP_NS), CAST(? AS TIMESTAMP_NS), JSON '{}'::VARIANT, JSON '{}'::VARIANT, JSON '[]'::VARIANT, 'AUTHORIZED_RECORDING', 'r123')",
                    duckdb::params![ts_iso, ts_iso],
                )
                .expect("insert promoted rid");
                conn.execute(
                    "INSERT INTO traces (session_id, trace_id, span_id, app_id, message_type, timestamp, end_timestamp, attributes, resource_attributes, events, ingest_provenance, record_replay_id)
                     VALUES ('s2b', 't2b', 'vis-blank-rid', 'svc', 'op', CAST(? AS TIMESTAMP_NS), CAST(? AS TIMESTAMP_NS), JSON '{}'::VARIANT, JSON '{}'::VARIANT, JSON '[]'::VARIANT, 'AUTHORIZED_RECORDING', ' \t ')",
                    duckdb::params![ts_iso, ts_iso],
                )
                .expect("insert blank rid");
                expected.insert("vis-blank-rid".to_string());
            }
            if has_env {
                conn.execute(
                    "INSERT INTO traces (session_id, trace_id, span_id, app_id, message_type, timestamp, end_timestamp, attributes, resource_attributes, events, ingest_provenance, record_environment)
                     VALUES ('s3', 't3', 'hid-promoted-env2', 'svc', 'op', CAST(? AS TIMESTAMP_NS), CAST(? AS TIMESTAMP_NS), JSON '{}'::VARIANT, JSON '{}'::VARIANT, JSON '[]'::VARIANT, 'AUTHORIZED_RECORDING', 2)",
                    duckdb::params![ts_iso, ts_iso],
                )
                .expect("insert promoted env2");
                conn.execute(
                    "INSERT INTO traces (session_id, trace_id, span_id, app_id, message_type, timestamp, end_timestamp, attributes, resource_attributes, events, ingest_provenance, record_environment)
                     VALUES ('s3b', 't3b', 'vis-promoted-env1', 'svc', 'op', CAST(? AS TIMESTAMP_NS), CAST(? AS TIMESTAMP_NS), JSON '{}'::VARIANT, JSON '{}'::VARIANT, JSON '[]'::VARIANT, 'AUTHORIZED_RECORDING', 1)",
                    duckdb::params![ts_iso, ts_iso],
                )
                .expect("insert promoted env1");
                expected.insert("vis-promoted-env1".to_string());
            }

            let base_sql = format!(
                "SELECT span_id FROM traces WHERE {}",
                crate::sql::observation_visible_base_sql()
            );
            let specialized = crate::sql::specialize_observation_visibility_sql(&base_sql, cols);
            let mut stmt = conn.prepare(&specialized).expect("prepare specialized");
            let actual: HashSet<String> = stmt
                .query_map([], |r| r.get::<_, String>(0))
                .expect("query specialized")
                .map(|r| r.unwrap())
                .collect();
            assert_eq!(
                actual, expected,
                "schema (has_rid={has_rid}, has_env={has_env}) visibility mismatch"
            );
        }

        // Verify Step 5 promotion produces promoted replay carrier BEFORE Step 7 visibility check.
        let mut s = span_at("promoted-02", ts.timestamp());
        s.ingest_provenance = IngestProvenance::AuthorizedRecording;
        s.attributes
            .insert("custom.env_carrier".to_string(), "02".to_string());
        let env_col = PromotionColumn {
            name: "record_environment".to_string(),
            data_type: PromotionDataType::Int64,
            nullable: true,
            source: PromotionSource::Attribute {
                key: "custom.env_carrier".to_string(),
            },
        };
        assert!(
            crate::models::span::is_observation_visible_span(&s),
            "before promotion custom carrier is not a replay key"
        );
        let mut batch = vec![s];
        DuckLakeWriter::apply_span_promotions(&mut batch, &[env_col])
            .expect("apply_span_promotions");
        assert!(
            !crate::models::span::is_observation_visible_span(&batch[0]),
            "after Step 5 promotion, promoted record_environment=\"02\" MUST hide span before Step 7"
        );
    }

    /// Codex P0-04: Authorized recording resolves request/response bodies independently across ALL
    /// same-side Events, preserving >1 MiB sole Targets regardless of Event order and setting
    /// physical body to None when multiple competing bodies exist so Backend detects ambiguity.
    #[test]
    fn codex_p0_04_authorized_recording_multi_event_target_extraction() {
        let large_req_target = "E".repeat(1_200_000);
        let large_resp_target = "R".repeat(1_150_000);

        let build_otlp = |events: Vec<Value>| {
            serde_json::json!({
                "resourceSpans": [{
                    "resource": { "attributes": [{ "key": "service.name", "value": { "stringValue": "rec-svc" } }] },
                    "scopeSpans": [{
                        "spans": [{
                            "traceId": "44444444444444444444444444444444",
                            "spanId": "4444444444444444",
                            "name": "POST /orders",
                            "kind": 2,
                            "startTimeUnixNano": "1734681600000000000",
                            "endTimeUnixNano": "1734681600010000000",
                            "attributes": [{ "key": "session.id", "value": { "stringValue": "ses-auth-multi" } }],
                            "events": events
                        }]
                    }]
                }]
            })
        };

        let req_headers_ev = serde_json::json!({
            "name": "http.request",
            "timeUnixNano": "1734681600001000000",
            "attributes": [{ "key": "http.request.headers", "value": { "stringValue": "{\"x-id\":\"1\"}" } }]
        });
        let req_body_ev = serde_json::json!({
            "name": "http.request",
            "timeUnixNano": "1734681600002000000",
            "attributes": [{ "key": "http.request.body", "value": { "stringValue": large_req_target } }]
        });
        let resp_headers_ev = serde_json::json!({
            "name": "http.response",
            "timeUnixNano": "1734681600003000000",
            "attributes": [{ "key": "http.response.headers", "value": { "stringValue": "{\"ct\":\"json\"}" } }]
        });
        let resp_body_ev = serde_json::json!({
            "name": "http.response",
            "timeUnixNano": "1734681600004000000",
            "attributes": [{ "key": "http.response.body", "value": { "stringValue": large_resp_target } }]
        });

        // 1) Headers-only Event FIRST, >1 MiB body Event SECOND.
        let req1 = decode_otlp_traces_json(
            &serde_json::to_vec(&build_otlp(vec![
                req_headers_ev.clone(),
                req_body_ev.clone(),
                resp_headers_ev.clone(),
                resp_body_ev.clone(),
            ]))
            .unwrap(),
        )
        .unwrap();
        let (spans1, _) = decode_and_normalize_otlp_traces(
            req1,
            "ws-1",
            None,
            None,
            &[],
            IngestProvenance::AuthorizedRecording,
        )
        .unwrap();
        assert_eq!(
            spans1[0].http_request_body.as_deref(),
            Some(large_req_target.as_str())
        );
        assert_eq!(
            spans1[0].http_request_headers.as_deref(),
            Some("{\"x-id\":\"1\"}")
        );
        assert_eq!(
            spans1[0].http_response_body.as_deref(),
            Some(large_resp_target.as_str())
        );
        assert_eq!(
            spans1[0].http_response_headers.as_deref(),
            Some("{\"ct\":\"json\"}")
        );
        assert_eq!(
            spans1[0].events.len(),
            4,
            "all original events must be retained"
        );

        // 2) Reversed order: >1 MiB body Event FIRST, headers-only Event SECOND.
        let req2 = decode_otlp_traces_json(
            &serde_json::to_vec(&build_otlp(vec![
                req_body_ev.clone(),
                req_headers_ev.clone(),
                resp_body_ev.clone(),
                resp_headers_ev.clone(),
            ]))
            .unwrap(),
        )
        .unwrap();
        let (spans2, _) = decode_and_normalize_otlp_traces(
            req2,
            "ws-1",
            None,
            None,
            &[],
            IngestProvenance::AuthorizedRecording,
        )
        .unwrap();
        assert_eq!(
            spans2[0].http_request_body.as_deref(),
            Some(large_req_target.as_str())
        );
        assert_eq!(
            spans2[0].http_request_headers.as_deref(),
            Some("{\"x-id\":\"1\"}")
        );
        assert_eq!(
            spans2[0].http_response_body.as_deref(),
            Some(large_resp_target.as_str())
        );
        assert_eq!(
            spans2[0].http_response_headers.as_deref(),
            Some("{\"ct\":\"json\"}")
        );
        assert_eq!(spans2[0].events.len(), 4);

        // 3) Multiple competing body-bearing Events on same side -> physical body MUST be None
        //    while both Events stay intact so Backend MockerRowMapper detects UNKNOWN_OR_AMBIGUOUS.
        let competing_req_body_ev = serde_json::json!({
            "name": "http.request",
            "timeUnixNano": "1734681600002500000",
            "attributes": [{ "key": "http.request.body", "value": { "stringValue": "SECOND_BODY" } }]
        });
        let req3 = decode_otlp_traces_json(
            &serde_json::to_vec(&build_otlp(vec![
                req_body_ev,
                competing_req_body_ev,
                resp_body_ev,
            ]))
            .unwrap(),
        )
        .unwrap();
        let (spans3, _) = decode_and_normalize_otlp_traces(
            req3,
            "ws-1",
            None,
            None,
            &[],
            IngestProvenance::AuthorizedRecording,
        )
        .unwrap();
        assert_eq!(
            spans3[0].http_request_body, None,
            "competing request bodies must leave physical body None for Backend ambiguity handling"
        );
        assert_eq!(
            spans3[0].http_response_body.as_deref(),
            Some(large_resp_target.as_str())
        );
        assert_eq!(spans3[0].events.len(), 3);
    }

    /// Codex P1-01: `SessionSummaryDirty::prepare` filters visibility first and does NOT mutate
    /// the rolling per-agent session quota before DuckLake commit succeeds.
    #[test]
    fn codex_p1_01_dirty_quota_not_consumed_before_commit_or_by_replay_spans() {
        let cfg: tokio_postgres::Config = "host=127.0.0.1 port=1 dbname=none user=none"
            .parse()
            .unwrap();
        let mgr = Manager::from_config(
            cfg,
            NoTls,
            ManagerConfig {
                recycling_method: RecyclingMethod::Fast,
            },
        );
        let pool = deadpool_postgres::Pool::builder(mgr)
            .max_size(1)
            .build()
            .unwrap();
        let dirty = crate::session_summary::SessionSummaryDirty::new(pool, "s", "ws");
        let ts = Utc
            .with_ymd_and_hms(2026, 12, 20, 12, 0, 0)
            .unwrap()
            .timestamp();

        // Prepare 1,024 distinct visible sessions for one agent and DROP the prepared CommitWrite
        // (simulating a failed DuckLake write).
        let failed_batch: Vec<Span> = (0..1024)
            .map(|i| {
                let mut s = span_at(&format!("failed-ses-{i}"), ts);
                s.agent_name = Some("quota-agent".to_string());
                s
            })
            .collect();
        let prepared = crate::ingest::SpanCommitHook::prepare(&dirty, &[failed_batch]);
        assert!(prepared.is_some());
        drop(prepared);

        // Immediately preparing another visible session for the SAME agent MUST succeed (0 quota consumed!).
        let mut late_visible = span_at("late-visible-after-fail", ts - 48 * 3600);
        late_visible.agent_name = Some("quota-agent".to_string());
        let retry = crate::ingest::SpanCommitHook::prepare(&dirty, &[vec![late_visible]]);
        assert!(
            retry.is_some(),
            "failed commit must not consume dirty-session rolling quota"
        );
        drop(retry);

        // Hidden replay spans must produce None (filtered before admission).
        let mut replay = span_at("replay-only-ses", ts);
        replay.agent_name = Some("quota-agent".to_string());
        replay
            .attributes
            .insert("sp.mode".to_string(), "\tReplay\n".to_string());
        assert!(
            crate::ingest::SpanCommitHook::prepare(&dirty, &[vec![replay]]).is_none(),
            "hidden replay spans must never emit dirty hints"
        );
    }

    /// Codex P1-02: Strict raw `session.id` validation (1..=128 bytes, every byte 0x21..=0x7E)
    /// WITHOUT trimming across `span.rs`, `log.rs`, canonicalization, and baggage decoding.
    #[test]
    fn codex_p1_02_session_id_strict_raw_no_trimming() {
        for invalid in [" abc ", "\tabc\n", "  trimmed-ok  ", "abc\r", "a b", ""] {
            assert!(
                !crate::models::span::is_valid_session_id(invalid),
                "raw session.id {invalid:?} must be rejected without trimming"
            );
        }
        for valid in ["abc", "ses+1=ok", "a-b_c.d:e/f", "!~"] {
            assert!(
                crate::models::span::is_valid_session_id(valid),
                "valid session.id {valid:?} must be accepted"
            );
        }

        // Span ingest must reject outer-whitespace `session.id` and percent-decoded outer spaces in baggage.
        let otlp = serde_json::json!({
            "resourceSpans": [{
                "resource": { "attributes": [{ "key": "service.name", "value": { "stringValue": "sid-svc" } }] },
                "scopeSpans": [{
                    "spans": [
                        {
                            "traceId": "55555555555555555555555555555501",
                            "spanId": "5555555555555501",
                            "name": "GET /trimmed",
                            "kind": 2,
                            "startTimeUnixNano": "1734681600000000000",
                            "endTimeUnixNano": "1734681600010000000",
                            "attributes": [
                                { "key": "session.id", "value": { "stringValue": "  trimmed-ok  " } },
                                { "key": "http.request.header.baggage", "value": { "stringValue": "sp.session.id=%20abc%20" } }
                            ]
                        },
                        {
                            "traceId": "55555555555555555555555555555502",
                            "spanId": "5555555555555502",
                            "name": "GET /valid-baggage",
                            "kind": 2,
                            "startTimeUnixNano": "1734681600000000000",
                            "endTimeUnixNano": "1734681600010000000",
                            "attributes": [
                                { "key": "http.request.header.baggage", "value": { "stringValue": "sp.session.id=ses%2B1%3Dok" } }
                            ]
                        }
                    ]
                }]
            }]
        });
        let req = decode_otlp_traces_json(&serde_json::to_vec(&otlp).unwrap()).unwrap();
        let (spans, _) = decode_and_normalize_otlp_traces(
            req,
            "ws-1",
            None,
            None,
            &[],
            IngestProvenance::Observation,
        )
        .unwrap();
        assert_eq!(
            spans[0].session_id, "",
            "outer-whitespace session.id and %20-padded baggage must NOT be trimmed into acceptance"
        );
        assert_eq!(
            spans[1].session_id, "ses+1=ok",
            "valid percent-decoded printable ASCII with + and = must be preserved"
        );

        // Log `session.id` must also reject outer whitespace without trimming!
        let mut log_rec = opentelemetry_proto::tonic::logs::v1::LogRecord {
            time_unix_nano: 1_734_681_600_000_000_000,
            ..Default::default()
        };
        log_rec
            .attributes
            .push(opentelemetry_proto::tonic::common::v1::KeyValue {
                key: "session.id".to_string(),
                value: Some(opentelemetry_proto::tonic::common::v1::AnyValue {
                    value: Some(
                        opentelemetry_proto::tonic::common::v1::any_value::Value::StringValue(
                            " abc ".to_string(),
                        ),
                    ),
                }),
            });
        let log = Log::from_otlp(log_rec, &HashMap::new()).expect("log from_otlp");
        assert_eq!(
            log.session_id, None,
            "log session.id with outer spaces must be rejected without trimming"
        );
    }

    /// Codex P1-03 & P2-02: Hard upper-bound receiver byte budgets (`<= 544 KiB` HTTP Event,
    /// `<= 1,114,112 B` span aggregate including inserted status keys) + `O(n)` header shrinking.
    #[test]
    fn codex_p1_03_p2_02_hard_byte_budgets_and_linear_header_shrink() {
        let mut s = span_at("exact-repro-1114112", 1_764_790_000);
        s.events.push(SpanEvent {
            name: canonical_events::HTTP_REQUEST.to_string(),
            timestamp: s.timestamp,
            attributes: HashMap::from([(
                canonical_events::HTTP_REQUEST_BODY.to_string(),
                "a".repeat(524_288),
            )]),
        });
        s.events.push(SpanEvent {
            name: canonical_events::HTTP_RESPONSE.to_string(),
            timestamp: s.timestamp,
            attributes: HashMap::from([(
                canonical_events::HTTP_RESPONSE_BODY.to_string(),
                "b".repeat(524_288),
            )]),
        });
        s.events.push(SpanEvent {
            name: canonical_events::DB_QUERY.to_string(),
            timestamp: s.timestamp,
            attributes: HashMap::from([(
                canonical_events::DB_QUERY_TEXT.to_string(),
                "c".repeat(65_536),
            )]),
        });

        normalize_observation_span(&mut s, &HashSet::new());

        let event_bytes = |ev: &SpanEvent| -> usize {
            ev.attributes.iter().map(|(k, v)| k.len() + v.len()).sum()
        };
        let total_canonical_bytes: usize = s.events.iter().map(event_bytes).sum();
        assert!(
            total_canonical_bytes <= budgets::NORMALIZED_SPAN_AGGREGATE_MAX_BYTES,
            "span aggregate canonical bytes {total_canonical_bytes} exceeded hard cap {}",
            budgets::NORMALIZED_SPAN_AGGREGATE_MAX_BYTES
        );
        for ev in &s.events {
            if ev.name == canonical_events::HTTP_REQUEST
                || ev.name == canonical_events::HTTP_RESPONSE
            {
                assert!(
                    event_bytes(ev) <= budgets::NORMALIZED_HTTP_EVENT_MAX_BYTES,
                    "HTTP event {} bytes {} exceeded hard cap {}",
                    ev.name,
                    event_bytes(ev),
                    budgets::NORMALIZED_HTTP_EVENT_MAX_BYTES
                );
            }
        }

        // P2-02: Shrink a large 2,500-entry valid JSON header object cleanly within budget.
        let mut big_headers = serde_json::Map::new();
        for i in 0..2500 {
            big_headers.insert(
                format!("x-hdr-{i:04}"),
                Value::String(format!("val-{i:04}-payload")),
            );
        }
        let raw_big = serde_json::to_string(&big_headers).unwrap();
        assert!(raw_big.len() > 60_000);
        let shrunk = shrink_headers_json_to_budget(&raw_big, 16_384);
        match shrunk {
            HeaderShrinkResult::Truncated(json_out) => {
                assert!(
                    json_out.len() <= 16_384,
                    "shrunk JSON {} > 16384",
                    json_out.len()
                );
                let parsed: serde_json::Map<String, Value> =
                    serde_json::from_str(&json_out).expect("must remain valid JSON");
                assert!(!parsed.is_empty());
            }
            other => panic!("expected HeaderShrinkResult::Truncated, got {other:?}"),
        }
    }

    /// Codex P1-04: Observation enforces bounded Resource decoding (512 -> normalized 256 attrs,
    /// 1 MiB -> normalized 512 KiB values) and normalized 512 KiB non-body caps across diagnostic
    /// Events & Span attributes, while AuthorizedRecording remains 100% lossless.
    #[test]
    fn codex_p1_04_bounded_resource_decoding_and_non_body_limits() {
        let mut res_attrs = vec![serde_json::json!({
            "key": "service.name",
            "value": { "stringValue": "res-cap-svc" }
        })];
        res_attrs.push(serde_json::json!({
            "key": "res.giant",
            "value": { "stringValue": "R".repeat(1_200_000) }
        }));
        for i in 0..515 {
            res_attrs.push(serde_json::json!({
                "key": format!("res.k.{i:04}"),
                "value": { "stringValue": format!("v{i}") }
            }));
        }
        let otlp = serde_json::json!({
            "resourceSpans": [{
                "resource": { "attributes": res_attrs },
                "scopeSpans": [{
                    "spans": [{
                        "traceId": "66666666666666666666666666666666",
                        "spanId": "6666666666666666",
                        "name": "GET /caps",
                        "kind": 2,
                        "startTimeUnixNano": "1734681600000000000",
                        "endTimeUnixNano": "1734681600010000000",
                        "attributes": [
                            { "key": "session.id", "value": { "stringValue": "ses-caps" } },
                            { "key": "span.giant.note", "value": { "stringValue": "S".repeat(600_000) } }
                        ],
                        "events": [{
                            "name": "exception",
                            "timeUnixNano": "1734681600005000000",
                            "attributes": [
                                { "key": "exception.stacktrace", "value": { "stringValue": "D".repeat(700_000) } }
                            ]
                        }]
                    }]
                }]
            }]
        });

        let req_obs = decode_otlp_traces_json(&serde_json::to_vec(&otlp).unwrap()).unwrap();
        let (obs_spans, _) = decode_and_normalize_otlp_traces(
            req_obs,
            "ws-1",
            None,
            None,
            &[],
            IngestProvenance::Observation,
        )
        .unwrap();
        let obs = &obs_spans[0];
        assert!(
            obs.resource_attributes.len() <= budgets::NORMALIZED_MAX_ATTRIBUTES,
            "resource attrs {} > {}",
            obs.resource_attributes.len(),
            budgets::NORMALIZED_MAX_ATTRIBUTES
        );
        for (k, v) in &obs.resource_attributes {
            assert!(
                v.len() <= budgets::NORMALIZED_DEFAULT_VALUE_MAX_BYTES,
                "resource attr {k} len {} > 512 KiB",
                v.len()
            );
        }
        assert!(
            obs.attributes["span.giant.note"].len() <= budgets::NORMALIZED_DEFAULT_VALUE_MAX_BYTES
        );
        assert!(
            obs.events[0].attributes["exception.stacktrace"].len()
                <= budgets::NORMALIZED_DEFAULT_VALUE_MAX_BYTES
        );

        // AuthorizedRecording MUST stay 100% lossless!
        let req_auth = decode_otlp_traces_json(&serde_json::to_vec(&otlp).unwrap()).unwrap();
        let (auth_spans, _) = decode_and_normalize_otlp_traces(
            req_auth,
            "ws-1",
            None,
            None,
            &[],
            IngestProvenance::AuthorizedRecording,
        )
        .unwrap();
        assert_eq!(auth_spans[0].resource_attributes.len(), 517);
        assert_eq!(
            auth_spans[0].resource_attributes["res.giant"].len(),
            1_200_000
        );
        assert_eq!(
            auth_spans[0].events[0].attributes["exception.stacktrace"].len(),
            700_000
        );
    }

    /// Codex P1-05: Single-message MQ span merges legacy `messaging.message.body` into an existing
    /// metadata-only `messaging.message` Event before Step 6 strips the attribute, AND globally
    /// suppressed MQ batches still execute full-inbound Branch B anomaly accounting.
    #[test]
    fn codex_p1_05_mq_metadata_only_event_merge_and_pre_suppression_accounting() {
        let _diag_lock = crate::self_monitoring::global_diag_counter_test_lock();
        // Repro A: Single metadata-only `messaging.message` Event + legacy body attribute.
        let mut s_a = span_at("mq-meta-only", 1_764_790_000);
        s_a.attributes.insert(
            canonical_events::MESSAGING_MESSAGE_BODY.to_string(),
            "{\"order\":\"m1\"}".to_string(),
        );
        s_a.events.push(SpanEvent {
            name: canonical_events::MESSAGING_MESSAGE.to_string(),
            timestamp: s_a.timestamp,
            attributes: HashMap::from([("messaging.message.id".to_string(), "msg-1".to_string())]),
        });
        normalize_observation_span(&mut s_a, &HashSet::new());
        assert!(
            !s_a.attributes
                .contains_key(canonical_events::MESSAGING_MESSAGE_BODY),
            "Step 6 must strip legacy messaging.message.body attribute"
        );
        let mq_events: Vec<&SpanEvent> = s_a
            .events
            .iter()
            .filter(|e| e.name == canonical_events::MESSAGING_MESSAGE)
            .collect();
        assert_eq!(mq_events.len(), 1);
        assert_eq!(
            mq_events[0]
                .attributes
                .get(canonical_events::MESSAGING_MESSAGE_BODY)
                .map(String::as_str),
            Some("{\"order\":\"m1\"}")
        );
        assert_eq!(
            mq_events[0]
                .attributes
                .get("messaging.message.id")
                .map(String::as_str),
            Some("msg-1")
        );

        // Repro B: Globally suppressed batch with 3 MQ Events and missing `messaging.batch.message_count`.
        let before_anomaly = ingest_mq_batch_metadata_anomaly_total();
        let mut s_b = span_at("mq-suppressed-anomaly", 1_764_790_000);
        s_b.attributes.insert(
            status_keys::PAYLOAD_CAPTURE.to_string(),
            status_keys::CAPTURE_POLICY_SUPPRESSED.to_string(),
        );
        s_b.events.push(make_mq_event(Some(0), Some("b0")));
        s_b.events.push(make_mq_event(Some(1), Some("b1")));
        s_b.events.push(make_mq_event(Some(2), Some("b2")));
        normalize_observation_span(&mut s_b, &HashSet::new());
        assert!(
            ingest_mq_batch_metadata_anomaly_total() > before_anomaly,
            "globally suppressed MQ batch with missing total MUST still run Branch B anomaly accounting"
        );
        assert_eq!(
            s_b.events
                .iter()
                .filter(|e| e.name == canonical_events::MESSAGING_MESSAGE)
                .count(),
            0,
            "global suppression must still suppress all emitted MQ Events"
        );
        assert_eq!(
            s_b.attributes
                .get(canonical_events::MESSAGING_BATCH_OMITTED_BODY_COUNT)
                .map(String::as_str),
            Some("3")
        );
    }

    /// Codex P1-06: Duplicate physical rows sharing the EXACT SAME `(trace_id, span_id)` must
    /// receive per-row `sql_matched_filter` flags (NEVER leaking `true` onto disabled or
    /// `policy_suppressed` rows on `!=` or `!~`).
    #[test]
    fn codex_p1_06_traceql_duplicate_span_id_per_row_match_flags() {
        let conn = Connection::open_in_memory().expect("duckdb");
        conn.execute_batch(crate::sql::schema::TRACES_DDL)
            .expect("traces ddl");
        let ts = Utc.with_ymd_and_hms(2026, 12, 20, 12, 0, 0).unwrap();
        let ts_ns = ts.timestamp_nanos_opt().unwrap();

        // Insert 3 physical rows with the EXACT SAME `(trace_id, span_id)`.
        let mut s_match = span_at("ses-dup", ts.timestamp());
        s_match.trace_id = "77777777777777777777777777777777".to_string();
        s_match.span_id = "7777777777777777".to_string();
        s_match.app_id = "row-match".to_string();
        s_match.http_request_body = Some("bar".to_string());
        s_match
            .attributes
            .insert("otel.scope.name".to_string(), "my-scope".to_string());

        let mut s_disabled = s_match.clone();
        s_disabled.app_id = "row-disabled".to_string();
        s_disabled.http_request_body = None;
        s_disabled.attributes.insert(
            status_keys::PAYLOAD_CAPTURE.to_string(),
            status_keys::CAPTURE_DISABLED.to_string(),
        );

        let mut s_suppressed = s_match.clone();
        s_suppressed.app_id = "row-suppressed".to_string();
        s_suppressed.http_request_body = None;
        s_suppressed.attributes.insert(
            status_keys::PAYLOAD_CAPTURE.to_string(),
            status_keys::CAPTURE_POLICY_SUPPRESSED.to_string(),
        );

        insert_span_into_duckdb(&conn, &s_match);
        insert_span_into_duckdb(&conn, &s_disabled);
        insert_span_into_duckdb(&conn, &s_suppressed);
        conn.execute_batch(
            "UPDATE traces SET instrumentation_scope = JSON '{\"name\":\"otel-rust\"}'::VARIANT;",
        )
        .expect("set instrumentation_scope");

        for (query_str, expect_summary_template) in [
            (r#"{ span.http.request.body != "foo" }"#, true),
            (r#"{ span.http.request.body !~ "foo" }"#, true),
            (
                r#"{ span.http.request.body != "foo" && instrumentation.name != "never" }"#,
                false,
            ),
            (
                r#"{ span.http.request.body !~ "foo" && instrumentation.name != "never" }"#,
                false,
            ),
        ] {
            let sel = parse_traceql(query_str).expect("parse traceql");
            let params = TraceScanParams {
                tags: &BTreeMap::new(),
                selector: Some(&sel),
                min_duration_ns: None,
                max_duration_ns: None,
                start_ns: Some(ts_ns - 60_000_000_000),
                end_ns: Some(ts_ns + 60_000_000_000),
                limit: 10,
            };
            let trusted = trace_scan_sql(params, None).expect("compile trace scan");
            let sql = trusted.as_str();
            if expect_summary_template {
                assert!(
                    !sql.contains("events_json"),
                    "summary template must not project events_json"
                );
            }
            let mut stmt = conn.prepare(sql).expect("prepare trace scan");
            let mut rows = stmt.query([]).expect("execute trace scan");
            let col_count = rows.as_ref().unwrap().column_count();
            let col_names: Vec<String> = (0..col_count)
                .map(|i| rows.as_ref().unwrap().column_name(i).unwrap().clone())
                .collect();
            let svc_idx = col_names
                .iter()
                .position(|c| c == "service_name")
                .expect("service_name col");
            let flag_idx = col_names
                .iter()
                .position(|c| c == "sql_matched_filter")
                .expect("sql_matched_filter col");

            let mut flags_by_row = HashMap::new();
            while let Some(row) = rows.next().expect("next row") {
                let svc: String = row.get(svc_idx).expect("svc");
                let matched: bool = row.get(flag_idx).expect("flag");
                flags_by_row.insert(svc, matched);
            }
            assert_eq!(
                flags_by_row.get("row-match"),
                Some(&true),
                "query {query_str}"
            );
            assert_eq!(
                flags_by_row.get("row-disabled"),
                Some(&false),
                "disabled duplicate row leaked true on {query_str}: {flags_by_row:?}"
            );
            assert_eq!(
                flags_by_row.get("row-suppressed"),
                Some(&false),
                "policy_suppressed duplicate row leaked true on {query_str}: {flags_by_row:?}"
            );
        }
    }

    /// Codex P1-07: Native OTLP `StringValue` literals starting with `U+001E`, `sp.json:`,
    /// `sp-json:`, `"\u{001e}sp.structured:..."`, `"\u{001e}j:[1,2]"`, `"\u{001e}s:nested"`
    /// round-trip byte-for-byte intact across Arrow VARIANT & every detail mapper, while genuine
    /// OTLP `ArrayValue`/`KvlistValue` decode as structured JSON.
    #[test]
    fn codex_p1_07_collision_free_opaque_sentinel_round_trip() {
        let sentinel_plain = "\u{001e}sp.structured:hello";
        let sentinel_json_arr = "\u{001e}sp.structured:[1,2]";
        let sentinel_j = "\u{001e}j:[1,2]";
        let sentinel_s = "\u{001e}s:nested";
        let legacy_dot = "sp.json:{\"a\":1}";
        let legacy_dash = "sp-json:[1,2]";

        let otlp = serde_json::json!({
            "resourceSpans": [{
                "resource": { "attributes": [{ "key": "service.name", "value": { "stringValue": "opaque-svc" } }] },
                "scopeSpans": [{
                    "spans": [{
                        "traceId": "88888888888888888888888888888888",
                        "spanId": "8888888888888888",
                        "name": "POST /opaque",
                        "kind": 2,
                        "startTimeUnixNano": "1734681600000000000",
                        "endTimeUnixNano": "1734681600010000000",
                        "attributes": [
                            { "key": "session.id", "value": { "stringValue": "ses-opaque" } },
                            { "key": "lit.plain", "value": { "stringValue": sentinel_plain } },
                            { "key": "lit.arr", "value": { "stringValue": sentinel_json_arr } },
                            { "key": "lit.j", "value": { "stringValue": sentinel_j } },
                            { "key": "lit.s", "value": { "stringValue": sentinel_s } },
                            { "key": "lit.dot", "value": { "stringValue": legacy_dot } },
                            { "key": "lit.dash", "value": { "stringValue": legacy_dash } },
                            { "key": "real.array", "value": { "arrayValue": { "values": [ { "intValue": "1" }, { "intValue": "2" } ] } } },
                            { "key": "real.kv", "value": { "kvlistValue": { "values": [ { "key": "k", "value": { "stringValue": "v" } } ] } } },
                            { "key": "http.request.body", "value": { "stringValue": sentinel_plain } }
                        ]
                    }]
                }]
            }]
        });

        let req = decode_otlp_traces_json(&serde_json::to_vec(&otlp).unwrap()).unwrap();
        let (spans, _) = decode_and_normalize_otlp_traces(
            req,
            "ws-1",
            None,
            None,
            &[],
            IngestProvenance::Observation,
        )
        .unwrap();
        // Verify `attributes` VARIANT JSON on the actual decoded OTLP span keeps all native literals
        // as strings and genuine structured values as JSON!
        let attrs_json_str =
            crate::storage::schema::attribute_map::encode_attributes_json(&spans[0].attributes);
        let parsed: Value = serde_json::from_str(&attrs_json_str).expect("valid attrs json");
        assert_eq!(
            parsed["lit.plain"],
            Value::String(sentinel_plain.to_string())
        );
        assert_eq!(
            parsed["lit.arr"],
            Value::String(sentinel_json_arr.to_string())
        );
        assert_eq!(parsed["lit.j"], Value::String(sentinel_j.to_string()));
        assert_eq!(parsed["lit.s"], Value::String(sentinel_s.to_string()));
        assert_eq!(parsed["lit.dot"], Value::String(legacy_dot.to_string()));
        assert_eq!(parsed["lit.dash"], Value::String(legacy_dash.to_string()));
        assert_eq!(parsed["real.array"], serde_json::json!([1, 2]));
        assert_eq!(parsed["real.kv"], serde_json::json!({"k": "v"}));

        let schema = TraceTable::schema_with_promoted_columns(&[]);
        let batches = Span::to_variant_record_batches_by_date(spans, &schema).expect("arrow batch");
        let batch = &batches[0];

        // Extract decoded Arrow column values for `http_request_body` and `events`.
        let req_body_col = batch
            .column_by_name("http_request_body")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(req_body_col.value(0), sentinel_plain);
        let events_col = batch
            .column_by_name("events")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let events_parsed: Value = serde_json::from_str(events_col.value(0)).expect("events json");
        assert_eq!(
            events_parsed[0]["attributes"]["http.request.body"],
            Value::String(sentinel_plain.to_string())
        );

        // Verify `rows_to_objects` never strips sentinel or legacy prefixes on read!
        let columns = vec![
            "attributes".to_string(),
            "http_request_body".to_string(),
            "lit_j".to_string(),
        ];
        let rows = vec![vec![
            serde_json::json!({
                "lit.plain": sentinel_plain,
                "lit.arr": sentinel_json_arr,
                "lit.j": sentinel_j,
                "lit.s": sentinel_s,
                "lit.dot": legacy_dot,
                "lit.dash": legacy_dash,
                "real.array": [1, 2],
                "real.kv": {"k": "v"}
            }),
            Value::String(sentinel_plain.to_string()),
            Value::String(sentinel_j.to_string()),
        ]];
        let mapped = rows_to_objects(&columns, &rows);
        assert_eq!(mapped[0]["http_request_body"], sentinel_plain);
        assert_eq!(mapped[0]["lit_j"], sentinel_j);
        assert_eq!(mapped[0]["attributes"]["lit.plain"], sentinel_plain);
        assert_eq!(mapped[0]["attributes"]["lit.arr"], sentinel_json_arr);
        assert_eq!(mapped[0]["attributes"]["lit.j"], sentinel_j);
        assert_eq!(mapped[0]["attributes"]["lit.s"], sentinel_s);
        assert_eq!(mapped[0]["attributes"]["lit.dot"], legacy_dot);
        assert_eq!(mapped[0]["attributes"]["lit.dash"], legacy_dash);
        assert_eq!(
            mapped[0]["attributes"]["real.array"],
            serde_json::json!([1, 2])
        );
        assert_eq!(
            mapped[0]["attributes"]["real.kv"],
            serde_json::json!({"k": "v"})
        );
    }

    /// Codex P1-09: Canonical table-family identity (`[traces, logs]` == `[logs, traces]`) and
    /// overlapping-family conflicting source detection.
    #[test]
    fn codex_p1_09_canonical_table_family_and_overlapping_conflict() {
        let yaml_tl = r#"
specVersion: softprobe.promotion.v1
target: { kind: telemetry_columns, tables: [traces, logs] }
columns:
  - name: biz_tag
    type: string
    nullable: true
    source: { from: attribute, key: biz.v1 }
"#;
        let yaml_lt = r#"
specVersion: softprobe.promotion.v1
target: { kind: telemetry_columns, tables: [logs, traces] }
columns:
  - name: biz_tag
    type: string
    nullable: true
    source: { from: attribute, key: biz.v1 }
"#;
        let crate::promotion::PromotionManifest::TelemetryColumns(m_tl) =
            crate::promotion::parse_promotion_manifest(yaml_tl).unwrap()
        else {
            panic!();
        };
        let crate::promotion::PromotionManifest::TelemetryColumns(m_lt) =
            crate::promotion::parse_promotion_manifest(yaml_lt).unwrap()
        else {
            panic!();
        };
        assert_eq!(
            m_tl.target.tables,
            vec![TelemetryTable::Logs, TelemetryTable::Traces]
        );
        assert_eq!(m_tl.target.tables, m_lt.target.tables);
        let canon_tl = crate::promotion::telemetry_columns_manifest_to_yaml(&m_tl);
        let canon_lt = crate::promotion::telemetry_columns_manifest_to_yaml(&m_lt);
        assert_eq!(canon_tl, canon_lt);
        let act_tl = crate::promotion::telemetry_spec_activation(
            &canon_tl,
            &["traces".to_string(), "logs".to_string()],
        );
        let act_lt = crate::promotion::telemetry_spec_activation(
            &canon_lt,
            &["logs".to_string(), "traces".to_string()],
        );
        assert_eq!(act_tl, act_lt);
        assert_eq!(act_tl.target_tables, "logs,traces");

        // Overlapping active family `[traces]` vs incoming `[logs, traces]` with different source -> CONFLICT!
        let yaml_traces_only = r#"
specVersion: softprobe.promotion.v1
target: { kind: telemetry_columns, tables: [traces] }
columns:
  - name: biz_tag
    type: string
    nullable: true
    source: { from: attribute, key: biz.v2 }
"#;
        let crate::promotion::PromotionManifest::TelemetryColumns(m_traces) =
            crate::promotion::parse_promotion_manifest(yaml_traces_only).unwrap()
        else {
            panic!();
        };
        let err = crate::promotion::merge_telemetry_promotion_preserving_custom(&[m_tl], &m_traces)
            .expect_err("overlapping table family with conflicting source must fail");
        assert_eq!(err.code(), "merge_conflicting_duplicate_column");
    }

    /// Codex P1-10: Missing JSON path within an existing parsed JSON body increments
    /// `thelake.promotion.soft_failures` and emits SQL NULL, while absent or deliberately
    /// suppressed bodies emit SQL NULL with 0 soft-failure increments.
    #[test]
    fn codex_p1_10_missing_json_path_increments_soft_failures() {
        let _diag_lock = crate::self_monitoring::global_diag_counter_test_lock();
        let col = PromotionColumn {
            name: "order_amount".to_string(),
            data_type: PromotionDataType::Int64,
            nullable: true,
            source: PromotionSource::HttpResponseBody {
                json_path: "$.order.amount".to_string(),
            },
        };
        let empty = HashMap::new();

        // 1) Existing parsed JSON body missing `$.order.amount` -> Ok(None) AND +1 soft failure!
        let before = promotion_soft_failures_total();
        let row_missing_path = TelemetryPromotionRow {
            resource_attributes: &empty,
            attributes: &empty,
            events: &[],
            http_request_body: None,
            http_request_headers: None,
            http_response_body: Some(r#"{"order":{}}"#),
            http_response_headers: None,
            provenance: IngestProvenance::Observation,
        };
        let val = extract_telemetry_promoted_value(&row_missing_path, &col)
            .expect("nullable missing path must soft-fail to None");
        assert_eq!(val, None);
        assert_eq!(
            promotion_soft_failures_total(),
            before + 1,
            "missing JSON path inside parsed JSON must increment thelake.promotion.soft_failures"
        );

        // 2) Absent body -> Ok(None) AND +0 soft failures!
        let before_absent = promotion_soft_failures_total();
        let row_absent = TelemetryPromotionRow {
            resource_attributes: &empty,
            attributes: &empty,
            events: &[],
            http_request_body: None,
            http_request_headers: None,
            http_response_body: None,
            http_response_headers: None,
            provenance: IngestProvenance::Observation,
        };
        assert_eq!(
            extract_telemetry_promoted_value(&row_absent, &col).unwrap(),
            None
        );
        assert_eq!(promotion_soft_failures_total(), before_absent);

        // 3) Deliberately suppressed (`payload.capture=disabled` OR `payload.omitted_reason=disabled`) -> +0 soft failures!
        let suppressed_attrs = HashMap::from([(
            status_keys::PAYLOAD_CAPTURE.to_string(),
            status_keys::CAPTURE_DISABLED.to_string(),
        )]);
        let row_suppressed = TelemetryPromotionRow {
            resource_attributes: &empty,
            attributes: &suppressed_attrs,
            events: &[],
            http_request_body: None,
            http_request_headers: None,
            http_response_body: Some(r#"{"order":{}}"#),
            http_response_headers: None,
            provenance: IngestProvenance::Observation,
        };
        assert_eq!(
            extract_telemetry_promoted_value(&row_suppressed, &col).unwrap(),
            None
        );
        assert_eq!(promotion_soft_failures_total(), before_absent);
    }

    /// Codex P2-01: Single source of truth for frozen HTTP body aliases in `PayloadPolicy`.
    #[test]
    fn codex_p2_01_single_source_http_body_aliases() {
        assert_eq!(PayloadPolicy::HTTP_BODY_ALIAS_SPECS.len(), 8);
        assert_eq!(PayloadPolicy::HTTP_BODY_ALIASES.len(), 8);
        for (alias, phys_col) in PayloadPolicy::HTTP_BODY_ALIAS_SPECS {
            assert_eq!(
                PayloadPolicy::http_body_physical_column(alias),
                Some(*phys_col)
            );
            assert!(PayloadPolicy::HTTP_BODY_ALIASES.contains(alias));
            assert!(PayloadPolicy::LEGACY_PAYLOAD_ATTRIBUTES.contains(alias));
        }
    }

    /// Codex R2 P0-01: Full 25-codepoint Unicode White_Space (incl. U+0085 NEL, excl. U+FEFF BOM)
    /// and strict ASCII integer grammar for replay env (`"2.4"`, `"2.0"`, `"2e0"` visible; `"02"`,
    /// `"+2"` hidden) across ALL 12 replay keys × BOTH attribute bags in DuckDB 2.0.1 vs Rust!
    #[test]
    fn codex_r2_p0_01_full_unicode_whitespace_bom_and_integer_env_parity_matrix() {
        let conn = Connection::open_in_memory().expect("duckdb");
        conn.execute_batch(crate::sql::schema::TRACES_DDL)
            .expect("traces ddl");
        let ts = Utc.with_ymd_and_hms(2026, 12, 20, 12, 0, 0).unwrap();
        let ts_iso = ts.to_rfc3339();

        let ws_samples: &[(&str, &str)] = &[
            ("nel", "\u{0085}"),
            ("bom", "\u{FEFF}"),
            ("tab_nl", "\t\n"),
            ("cr_vt_ff", "\r\x0b\x0c"),
            ("nbsp", "\u{00A0}"),
            ("em_space", "\u{2003}"),
            ("ideographic", "\u{3000}"),
        ];

        let mut expected_visible = HashSet::new();
        let mut idx = 0usize;

        let mut add_case = |bag_is_resource: bool, key: &str, value: &str| {
            idx += 1;
            let span_id = format!("r2p01-{idx:04}");
            let mut s = span_at("ses-r2p01", ts.timestamp());
            s.span_id = span_id.clone();
            if bag_is_resource {
                s.resource_attributes
                    .insert(key.to_string(), value.to_string());
            } else {
                s.attributes.insert(key.to_string(), value.to_string());
            }
            let rust_vis = crate::models::span::is_observation_visible_span(&s);
            if rust_vis {
                expected_visible.insert(span_id.clone());
            }
            let attrs_json = serde_json::to_string(&s.attributes).unwrap();
            let res_json = serde_json::to_string(&s.resource_attributes).unwrap();
            conn.execute(
                "INSERT INTO traces (session_id, trace_id, span_id, app_id, message_type, timestamp, end_timestamp, attributes, resource_attributes, events, ingest_provenance) \
                 VALUES ('ses-r2p01', 'tr-r2p01', ?, 'svc', 'op', CAST(? AS TIMESTAMP_NS), CAST(? AS TIMESTAMP_NS), CAST(? AS JSON)::VARIANT, CAST(? AS JSON)::VARIANT, JSON '[]'::VARIANT, 'OBSERVATION')",
                duckdb::params![span_id, ts_iso, ts_iso, attrs_json, res_json],
            )
            .expect("insert parity row");
            rust_vis
        };

        for bag_is_resource in [false, true] {
            // All 6 replay ID keys × whitespace-only vs BOM-only vs wrapped token
            for key in visibility::REPLAY_ID_KEYS {
                for (name, ws) in ws_samples {
                    let vis_only = add_case(bag_is_resource, key, ws);
                    if *name == "bom" {
                        assert!(
                            !vis_only,
                            "U+FEFF BOM is NOT whitespace, so BOM-only replay ID must hide"
                        );
                    } else {
                        assert!(
                            vis_only,
                            "whitespace-only {name} replay ID must stay visible"
                        );
                    }
                    let vis_wrapped = add_case(bag_is_resource, key, &format!("{ws}rep-1{ws}"));
                    assert!(!vis_wrapped);
                }
            }
            // All 2 replay mode keys × whitespace/BOM wrapping
            for key in visibility::REPLAY_MODE_KEYS {
                for (name, ws) in ws_samples {
                    let vis = add_case(bag_is_resource, key, &format!("{ws}Replay{ws}"));
                    if *name == "bom" {
                        assert!(
                            vis,
                            "U+FEFF BOM around Replay must stay visible (not trimmed)"
                        );
                    } else {
                        assert!(!vis, "whitespace {name} around Replay must hide");
                    }
                }
            }
            // All 4 replay env keys × whitespace/BOM wrapping AND strict integer grammar
            for key in visibility::REPLAY_ENVIRONMENT_KEYS {
                for (name, ws) in ws_samples {
                    let vis = add_case(bag_is_resource, key, &format!("{ws}2{ws}"));
                    if *name == "bom" {
                        assert!(vis, "U+FEFF BOM around 2 must stay visible");
                    } else {
                        assert!(!vis, "whitespace {name} around 2 must hide");
                    }
                }
                for (val, expect_vis) in [
                    ("2", false),
                    ("02", false),
                    ("+2", false),
                    ("+0002", false),
                    ("2.4", true),
                    ("2.0", true),
                    ("2e0", true),
                    ("2E0", true),
                    ("-2", true),
                    ("1", true),
                ] {
                    let vis = add_case(bag_is_resource, key, val);
                    assert_eq!(vis, expect_vis, "Rust env {key}={val:?} parity");
                }
            }
        }

        let sql = format!(
            "SELECT span_id FROM traces WHERE {}",
            crate::sql::observation_visible_base_sql()
        );
        let mut stmt = conn.prepare(&sql).expect("prepare");
        let sql_visible: HashSet<String> = stmt
            .query_map([], |r| r.get::<_, String>(0))
            .expect("query")
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(
            sql_visible, expected_visible,
            "SQL and Rust visibility MUST agree on 100% of {idx} Unicode whitespace/BOM/integer cases"
        );
    }

    /// Codex R2 P0-02: `probe_traces_visibility_columns` MUST propagate non-missing-table errors
    /// (fail closed!) instead of silently defaulting to `(false, false)`.
    #[test]
    fn codex_r2_p0_02_probe_traces_visibility_columns_fails_closed_on_error() {
        let conn = Connection::open_in_memory().expect("duckdb");
        // Missing table -> Ok(default)
        let missing = crate::sql::probe_traces_visibility_columns(&conn, "traces")
            .expect("missing table should return Ok(default)");
        assert!(!missing.has_record_replay_id && !missing.has_record_environment);

        // Non-missing-table error (invalid SQL syntax / broken catalog reference) -> MUST Err!
        let err = crate::sql::probe_traces_visibility_columns(&conn, "bad;syntax")
            .expect_err("non-missing-table probe error must fail closed");
        assert!(
            err.to_string()
                .contains("failed probing traces visibility columns"),
            "unexpected error: {err}"
        );
    }

    /// Codex R2 NEW P0-04: Read-side observation suppression MUST scrub dedicated Target attributes
    /// (`sp_target_req`, `sp_target_resp`, `sp_target_request_json`, etc.) AND Events AND projected
    /// HTTP columns across ALL observation detail mappers (Tempo, SpanDetail, telemetry details)
    /// for BOTH dedicated-attribute and direct-Event authorized recordings.
    #[test]
    fn codex_r2_p0_04_suppressed_authorized_targets_never_leak_through_observation_details() {
        // 1) SpanDetail (`map_span_detail` used by `/v1/traces/{id}` & `/v1/sessions/{id}`)
        let cols = vec![
            "trace_id".to_string(),
            "span_id".to_string(),
            "name".to_string(),
            "start_time".to_string(),
            "attributes".to_string(),
            "resource_attributes".to_string(),
            "events".to_string(),
        ];
        // Case A: Dedicated-attribute authorized recording carrying `payload.capture="policy_suppressed"`
        let row_dedicated = vec![
            Value::String("tr-p04-ded".to_string()),
            Value::String("sp-p04-ded".to_string()),
            Value::String("POST /checkout".to_string()),
            Value::String("2026-12-20T12:00:00Z".to_string()),
            serde_json::json!({
                "payload.capture": "policy_suppressed",
                "sp_target_req": "SECRET_DEDICATED_REQ",
                "sp_target_resp": "SECRET_DEDICATED_RESP",
                "sp_target_request_json": "SECRET_JSON_REQ",
                "http.request.method": "POST"
            }),
            serde_json::json!({}),
            serde_json::json!([
                {
                    "name": "http.request",
                    "attributes": { "http.request.body": "SECRET_EV_REQ" }
                }
            ]),
        ];
        let detail_a =
            crate::api::traces::map_span_detail(&cols, &row_dedicated).expect("detail A");
        assert!(!detail_a.attributes.contains_key("sp_target_req"));
        assert!(!detail_a.attributes.contains_key("sp_target_resp"));
        assert!(!detail_a.attributes.contains_key("sp_target_request_json"));
        assert_eq!(
            detail_a
                .attributes
                .get("http.request.method")
                .map(String::as_str),
            Some("POST")
        );
        assert_eq!(
            detail_a
                .attributes
                .get("payload.capture")
                .map(String::as_str),
            Some("policy_suppressed")
        );
        assert!(!serde_json::to_string(&detail_a)
            .unwrap()
            .contains("SECRET_"));

        // Case B: Direct-Event authorized recording with request-side `payload.omitted_reason="policy"`
        let row_event_omit = vec![
            Value::String("tr-p04-ev".to_string()),
            Value::String("sp-p04-ev".to_string()),
            Value::String("POST /pay".to_string()),
            Value::String("2026-12-20T12:00:00Z".to_string()),
            serde_json::json!({
                "sp_target_req": "SECRET_REQ_TARGET",
                "sp_target_resp": "VISIBLE_RESP_TARGET"
            }),
            serde_json::json!({}),
            serde_json::json!([
                {
                    "name": "http.request",
                    "attributes": {
                        "payload.omitted_reason": "policy",
                        "http.request.body": "SECRET_EV_BODY"
                    }
                },
                {
                    "name": "http.response",
                    "attributes": { "http.response.body": "VISIBLE_EV_RESP" }
                }
            ]),
        ];
        let detail_b =
            crate::api::traces::map_span_detail(&cols, &row_event_omit).expect("detail B");
        assert!(!detail_b.attributes.contains_key("sp_target_req"));
        assert_eq!(
            detail_b
                .attributes
                .get("sp_target_resp")
                .map(String::as_str),
            Some("VISIBLE_RESP_TARGET")
        );
        assert!(!serde_json::to_string(&detail_b)
            .unwrap()
            .contains("SECRET_"));

        // 2) Telemetry detail mapper (`rows_to_objects` used by `/v1/telemetry/details`)
        let obj_cols = vec![
            "attributes".to_string(),
            "events".to_string(),
            "http_request_body".to_string(),
            "http_response_body".to_string(),
        ];
        let obj_rows = vec![vec![
            serde_json::json!({
                "payload.capture": "policy_suppressed",
                "sp_target_req": "SECRET_DEDICATED_REQ",
                "sp_target_resp": "SECRET_DEDICATED_RESP",
                "keep.tag": "ok"
            }),
            serde_json::json!([{
                "name": "http.request",
                "attributes": { "http.request.body": "SECRET_EVENT_REQ" }
            }]),
            Value::String("SECRET_COL_REQ".to_string()),
            Value::String("SECRET_COL_RESP".to_string()),
        ]];
        let mapped = rows_to_objects(&obj_cols, &obj_rows);
        let serialized = serde_json::to_string(&mapped[0]).unwrap();
        assert!(
            !serialized.contains("SECRET_"),
            "rows_to_objects leaked target: {serialized}"
        );
        assert!(mapped[0]["http_request_body"].is_null());
        assert!(mapped[0]["http_response_body"].is_null());
        assert_eq!(mapped[0]["attributes"]["keep.tag"], "ok");
    }

    /// Codex R2 P1-03: Adversarial oversized protected status (`payload.omitted_reason` 700 KB)
    /// and MQ IDs (3 × 524 KB `messaging.message.id`) MUST NEVER exceed hard event/aggregate caps.
    #[test]
    fn codex_r2_p1_03_adversarial_status_and_mq_id_metadata_cannot_exceed_hard_caps() {
        let _diag_lock = crate::self_monitoring::global_diag_counter_test_lock();
        // Counterexample 1: 700,000-byte `payload.omitted_reason` on an HTTP Event.
        let mut s_http = span_at("adv-status-700k", 1_764_790_000);
        s_http.events.push(SpanEvent {
            name: canonical_events::HTTP_REQUEST.to_string(),
            timestamp: s_http.timestamp,
            attributes: HashMap::from([(
                status_keys::PAYLOAD_OMITTED_REASON.to_string(),
                "x".repeat(700_000),
            )]),
        });
        normalize_observation_span(&mut s_http, &HashSet::new());
        let http_ev = s_http
            .events
            .iter()
            .find(|e| e.name == canonical_events::HTTP_REQUEST)
            .expect("http.request event");
        let http_bytes = crate::ingest::normalize::event_payload_bytes(http_ev);
        assert!(
            http_bytes <= budgets::NORMALIZED_HTTP_EVENT_MAX_BYTES,
            "adversarial status pushed HTTP event to {http_bytes} > {}",
            budgets::NORMALIZED_HTTP_EVENT_MAX_BYTES
        );
        assert!(
            http_ev.attributes[status_keys::PAYLOAD_OMITTED_REASON].len() <= 1_024,
            "payload.omitted_reason must be bounded <= 1024 B"
        );

        // Counterexample 2: 3 metadata-only MQ Events each carrying 524,288-byte `messaging.message.id`.
        let mut s_mq = span_at("adv-mq-ids", 1_764_790_000);
        for i in 0..3 {
            s_mq.events.push(SpanEvent {
                name: canonical_events::MESSAGING_MESSAGE.to_string(),
                timestamp: s_mq.timestamp,
                attributes: HashMap::from([
                    (
                        canonical_events::MESSAGING_MESSAGE_INDEX.to_string(),
                        i.to_string(),
                    ),
                    (
                        canonical_events::MESSAGING_MESSAGE_ID.to_string(),
                        "m".repeat(524_288),
                    ),
                ]),
            });
        }
        normalize_observation_span(&mut s_mq, &HashSet::new());
        let total_bytes: usize = s_mq
            .events
            .iter()
            .map(crate::ingest::normalize::event_payload_bytes)
            .sum();
        assert!(
            total_bytes <= budgets::NORMALIZED_SPAN_AGGREGATE_MAX_BYTES,
            "adversarial MQ IDs pushed aggregate to {total_bytes} > {}",
            budgets::NORMALIZED_SPAN_AGGREGATE_MAX_BYTES
        );
    }

    /// Codex R2 P1-04: Externally supplied `__softprobe.*` keys in Resource & diagnostic Events,
    /// plus Instrumentation Scope & Link attributes, MUST obey Observation normalized caps while
    /// `AuthorizedRecording` stays lossless.
    #[test]
    fn codex_r2_p1_04_external_reserved_prefix_scope_and_link_limits() {
        let mut scope_attrs = Vec::new();
        scope_attrs.push(serde_json::json!({
            "key": "scope.giant",
            "value": { "stringValue": "G".repeat(700_000) }
        }));
        for i in 0..270 {
            scope_attrs.push(serde_json::json!({
                "key": format!("sc.k.{i:03}"),
                "value": { "stringValue": "v" }
            }));
        }
        let otlp = serde_json::json!({
            "resourceSpans": [{
                "resource": {
                    "attributes": [
                        { "key": "service.name", "value": { "stringValue": "ext-cap-svc" } },
                        { "key": "__softprobe.note", "value": { "stringValue": "N".repeat(700_000) } }
                    ]
                },
                "scopeSpans": [{
                    "scope": { "name": "s", "version": "1", "attributes": scope_attrs },
                    "spans": [{
                        "traceId": "66666666666666666666666666666604",
                        "spanId": "6666666666666604",
                        "name": "GET /ext-caps",
                        "kind": 2,
                        "startTimeUnixNano": "1734681600000000000",
                        "endTimeUnixNano": "1734681600010000000",
                        "attributes": [{ "key": "session.id", "value": { "stringValue": "ses-ext-caps" } }],
                        "links": [{
                            "traceId": "77777777777777777777777777777777",
                            "spanId": "7777777777777777",
                            "attributes": [
                                { "key": "link.giant", "value": { "stringValue": "L".repeat(700_000) } }
                            ]
                        }],
                        "events": [{
                            "name": "diagnostic",
                            "timeUnixNano": "1734681600005000000",
                            "attributes": [
                                { "key": "__softprobe.diag", "value": { "stringValue": "D".repeat(700_000) } }
                            ]
                        }]
                    }]
                }]
            }]
        });

        let req_obs = decode_otlp_traces_json(&serde_json::to_vec(&otlp).unwrap()).unwrap();
        let (obs_spans, _) = decode_and_normalize_otlp_traces(
            req_obs,
            "ws-1",
            None,
            None,
            &[],
            IngestProvenance::Observation,
        )
        .unwrap();
        let obs = &obs_spans[0];
        assert!(
            obs.resource_attributes["__softprobe.note"].len()
                <= budgets::NORMALIZED_DEFAULT_VALUE_MAX_BYTES,
            "Resource __softprobe.note bypassed 512 KiB normalized limit"
        );
        assert!(
            obs.events[0].attributes["__softprobe.diag"].len()
                <= budgets::NORMALIZED_DEFAULT_VALUE_MAX_BYTES,
            "diagnostic Event __softprobe.diag bypassed 512 KiB normalized limit"
        );
        let scope_json: Value = serde_json::from_str(
            &obs.attributes[crate::models::span::INSTRUMENTATION_SCOPE_ATTRIBUTE],
        )
        .unwrap();
        let scope_arr = scope_json["attributes"].as_array().unwrap();
        assert!(scope_arr.len() <= budgets::NORMALIZED_MAX_ATTRIBUTES);
        for item in scope_arr {
            let val = item["value"]["stringValue"].as_str().unwrap();
            assert!(val.len() <= budgets::NORMALIZED_DEFAULT_VALUE_MAX_BYTES);
        }
        let links_json: Value =
            serde_json::from_str(&obs.attributes[crate::models::span::LINKS_ATTRIBUTE]).unwrap();
        let link_val = links_json[0]["attributes"][0]["value"]["stringValue"]
            .as_str()
            .unwrap();
        assert!(link_val.len() <= budgets::NORMALIZED_DEFAULT_VALUE_MAX_BYTES);

        // AuthorizedRecording MUST remain 100% lossless!
        let req_auth = decode_otlp_traces_json(&serde_json::to_vec(&otlp).unwrap()).unwrap();
        let (auth_spans, _) = decode_and_normalize_otlp_traces(
            req_auth,
            "ws-1",
            None,
            None,
            &[],
            IngestProvenance::AuthorizedRecording,
        )
        .unwrap();
        assert_eq!(
            auth_spans[0].resource_attributes["__softprobe.note"].len(),
            700_000
        );
        let auth_links: Value =
            serde_json::from_str(&auth_spans[0].attributes[crate::models::span::LINKS_ATTRIBUTE])
                .unwrap();
        assert_eq!(
            auth_links[0]["attributes"][0]["value"]["stringValue"]
                .as_str()
                .unwrap()
                .len(),
            700_000
        );
    }

    /// Codex R2 P1-05: Exact Branch B counterexample proving immutable pre-mutation inbound
    /// body-presence snapshot (`max(1, 0) + 2 = 3` under global suppression; `max(1, 0) + 1 = 2`
    /// without global suppression).
    #[test]
    fn codex_r2_p1_05_mq_branch_b_immutable_inbound_snapshot_counterexample() {
        let _diag_lock = crate::self_monitoring::global_diag_counter_test_lock();

        // Suppressed case: 2 incoming MQ events BOTH carrying explicit body, 1 ALSO carrying
        // `payload.omitted_reason`, missing total, existing omitted=1, global suppression=true.
        let mut s_sup = span_at("mq-r2-b-sup", 1_764_790_000);
        s_sup.attributes.insert(
            status_keys::PAYLOAD_CAPTURE.to_string(),
            status_keys::CAPTURE_POLICY_SUPPRESSED.to_string(),
        );
        s_sup.attributes.insert(
            canonical_events::MESSAGING_BATCH_OMITTED_BODY_COUNT.to_string(),
            "1".to_string(),
        );
        let mut ev0 = make_mq_event(Some(0), Some("body-0"));
        ev0.attributes.insert(
            status_keys::PAYLOAD_OMITTED_REASON.to_string(),
            "policy".to_string(),
        );
        let ev1 = make_mq_event(Some(1), Some("body-1"));
        s_sup.events.push(ev0.clone());
        s_sup.events.push(ev1.clone());
        normalize_observation_span(&mut s_sup, &HashSet::new());
        assert_eq!(
            s_sup
                .attributes
                .get(canonical_events::MESSAGING_BATCH_OMITTED_BODY_COUNT)
                .map(String::as_str),
            Some("3"),
            "Branch B immutable inbound snapshot MUST yield max(1, 0) + 2 = 3"
        );

        // Unsuppressed case (R3 P1-05): per frozen v3.1 lines 243-248, Branch B's
        // `newly_removed_present_bodies` counts ONLY discarded body-bearing Events (NOT retained
        // Events whose body was stripped via `payload.omitted_reason`) -> max(1, 0) + 0 = 1!
        let mut s_unsup = span_at("mq-r2-b-unsup", 1_764_790_000);
        s_unsup.attributes.insert(
            canonical_events::MESSAGING_BATCH_OMITTED_BODY_COUNT.to_string(),
            "1".to_string(),
        );
        s_unsup.events.push(ev0);
        s_unsup.events.push(ev1);
        normalize_observation_span(&mut s_unsup, &HashSet::new());
        assert_eq!(
            s_unsup
                .attributes
                .get(canonical_events::MESSAGING_BATCH_OMITTED_BODY_COUNT)
                .map(String::as_str),
            Some("1"),
            "Branch B unsuppressed MUST yield max(1, 0) + 0 = 1 (retained Events are not discarded)"
        );

        // Discarded-event case (65 body-bearing Events -> Event #65 discarded by 64-event cap):
        // max(1, 0) + 1 = 2!
        let mut s_discard = span_at("mq-r3-b-discard", 1_764_790_000);
        s_discard.attributes.insert(
            canonical_events::MESSAGING_BATCH_OMITTED_BODY_COUNT.to_string(),
            "1".to_string(),
        );
        for i in 0..65 {
            s_discard.events.push(make_mq_event(Some(i), Some("b")));
        }
        normalize_observation_span(&mut s_discard, &HashSet::new());
        assert_eq!(
            s_discard
                .attributes
                .get(canonical_events::MESSAGING_BATCH_OMITTED_BODY_COUNT)
                .map(String::as_str),
            Some("2"),
            "Branch B with 1 discarded body-bearing Event MUST yield max(1, 0) + 1 = 2"
        );
    }

    /// Codex R2 P1-07: Literal `\u{001e}j:[1,2]` and `\u{001e}s:hi` as actual HTTP request/response
    /// bodies MUST decode ONCE (never double-decoded in Arrow) across BOTH Observation & AuthorizedRecording!
    #[test]
    fn codex_r2_p1_07_physical_http_columns_single_decode_for_sentinel_prefixes() {
        let lit_j = "\u{001e}j:[1,2]";
        let lit_s = "\u{001e}s:hi";
        let otlp = serde_json::json!({
            "resourceSpans": [{
                "resource": { "attributes": [{ "key": "service.name", "value": { "stringValue": "sentinel-http-svc" } }] },
                "scopeSpans": [{
                    "spans": [{
                        "traceId": "88888888888888888888888888888807",
                        "spanId": "8888888888888807",
                        "name": "POST /sentinel-http",
                        "kind": 2,
                        "startTimeUnixNano": "1734681600000000000",
                        "endTimeUnixNano": "1734681600010000000",
                        "attributes": [{ "key": "session.id", "value": { "stringValue": "ses-sent-http" } }],
                        "events": [
                            {
                                "name": "http.request",
                                "timeUnixNano": "1734681600001000000",
                                "attributes": [
                                    { "key": "http.request.body", "value": { "stringValue": lit_j } }
                                ]
                            },
                            {
                                "name": "http.response",
                                "timeUnixNano": "1734681600002000000",
                                "attributes": [
                                    { "key": "http.response.body", "value": { "stringValue": lit_s } }
                                ]
                            }
                        ]
                    }]
                }]
            }]
        });

        for provenance in [
            IngestProvenance::Observation,
            IngestProvenance::AuthorizedRecording,
        ] {
            let req = decode_otlp_traces_json(&serde_json::to_vec(&otlp).unwrap()).unwrap();
            let (spans, _) =
                decode_and_normalize_otlp_traces(req, "ws-1", None, None, &[], provenance).unwrap();
            assert_eq!(spans[0].http_request_body.as_deref(), Some(lit_j));
            assert_eq!(spans[0].http_response_body.as_deref(), Some(lit_s));

            let schema = TraceTable::schema_with_promoted_columns(&[]);
            let batches =
                Span::to_variant_record_batches_by_date(spans, &schema).expect("arrow batch");
            let req_col = batches[0]
                .column_by_name("http_request_body")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let resp_col = batches[0]
                .column_by_name("http_response_body")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            assert_eq!(
                req_col.value(0),
                lit_j,
                "Arrow double-decoded \\u{{001e}}j: on provenance {provenance:?}"
            );
            assert_eq!(
                resp_col.value(0),
                lit_s,
                "Arrow double-decoded \\u{{001e}}s: on provenance {provenance:?}"
            );
        }
    }

    /// Codex R2 P1-08: Preflight invalid-provenance query passes `prepare_checked` AND catches
    /// ALL 6 boundary timestamps including `make_timestamp_ns((-9223372036854775808)::BIGINT)`.
    #[test]
    fn codex_r2_p1_08_preflight_checked_sql_catches_int64_min_and_infinities() {
        let conn = Connection::open_in_memory().expect("duckdb");
        conn.execute_batch(crate::sql::schema::TRACES_DDL)
            .expect("traces ddl");
        conn.execute_batch(
            "INSERT INTO traces (session_id, trace_id, span_id, app_id, message_type, timestamp, attributes, resource_attributes, events, ingest_provenance) VALUES \
             ('s', 't', 'b1', 'svc', 'op', make_timestamp_ns((-9223372036854775808)::BIGINT), JSON '{}'::VARIANT, JSON '{}'::VARIANT, JSON '[]'::VARIANT, 'BAD1'), \
             ('s', 't', 'b2', 'svc', 'op', TIMESTAMP_NS '1677-09-21 00:12:43.145224194', JSON '{}'::VARIANT, JSON '{}'::VARIANT, JSON '[]'::VARIANT, 'BAD2'), \
             ('s', 't', 'b3', 'svc', 'op', TIMESTAMP_NS '2262-04-11 12:00:00', JSON '{}'::VARIANT, JSON '{}'::VARIANT, JSON '[]'::VARIANT, 'BAD3'), \
             ('s', 't', 'b4', 'svc', 'op', TIMESTAMP_NS '2262-04-11 23:47:16.854775806', JSON '{}'::VARIANT, JSON '{}'::VARIANT, JSON '[]'::VARIANT, 'BAD4'), \
             ('s', 't', 'b5', 'svc', 'op', CAST('-infinity' AS TIMESTAMP_NS), JSON '{}'::VARIANT, JSON '{}'::VARIANT, JSON '[]'::VARIANT, 'BAD5'), \
             ('s', 't', 'b6', 'svc', 'op', CAST('infinity' AS TIMESTAMP_NS), JSON '{}'::VARIANT, JSON '{}'::VARIANT, JSON '[]'::VARIANT, 'BAD6'), \
             ('s', 't', 'ok', 'svc', 'op', TIMESTAMP_NS '2026-12-20 00:00:00', JSON '{}'::VARIANT, JSON '{}'::VARIANT, JSON '[]'::VARIANT, 'OBSERVATION');",
        )
        .expect("insert boundary rows");

        let sql = crate::sql::ducklake::traces_invalid_provenance_count_sql("traces");
        let mut stmt = crate::sql::prepare_checked(&conn, &sql)
            .expect("preflight scan MUST pass repository checked SQL gate");
        let count: i64 = stmt.query_row([], |r| r.get(0)).expect("count invalid");
        assert_eq!(
            count, 6,
            "preflight scan must detect all 6 extreme TIMESTAMP_NS rows including INT64_MIN"
        );
    }

    /// Codex R2 P1-09: Raw YAML activation hashing canonicalizes table order, AND preserved custom
    /// columns colliding with an overlapping active family are rejected before activation.
    #[test]
    fn codex_r2_p1_09_raw_activation_hash_and_preserved_overlap_validation() {
        let raw_tl = "specVersion: softprobe.promotion.v1\ntarget:\n  kind: telemetry_columns\n  tables: [traces, logs]\ncolumns:\n  - name: biz_tag\n    type: string\n    nullable: true\n    source: { from: attribute, key: biz.v1 }\n";
        let raw_lt = "specVersion: softprobe.promotion.v1\ntarget:\n  kind: telemetry_columns\n  tables: [logs, traces]\ncolumns:\n  - name: biz_tag\n    type: string\n    nullable: true\n    source: { from: attribute, key: biz.v1 }\n";
        let act_tl = crate::promotion::telemetry_spec_activation(
            raw_tl,
            &["traces".to_string(), "logs".to_string()],
        );
        let act_lt = crate::promotion::telemetry_spec_activation(
            raw_lt,
            &["logs".to_string(), "traces".to_string()],
        );
        assert_eq!(
            act_tl, act_lt,
            "raw uncanonicalized [traces, logs] and [logs, traces] YAML MUST hash identically"
        );

        // Existing active families: `[logs, traces]` has custom `col_x` from `a.v1`, AND `[traces]`
        // already has `col_x` from `a.v2`. Updating `[logs, traces]` with unrelated `col_y` MUST
        // reject the conflicting preserved `col_x` rather than activating an inconsistent active set!
        let crate::promotion::PromotionManifest::TelemetryColumns(m_lt) =
            crate::promotion::parse_promotion_manifest(
                "specVersion: softprobe.promotion.v1\ntarget: { kind: telemetry_columns, tables: [logs, traces] }\ncolumns:\n  - name: col_x\n    type: string\n    nullable: true\n    source: { from: attribute, key: a.v1 }\n",
            )
            .unwrap()
        else {
            panic!();
        };
        let crate::promotion::PromotionManifest::TelemetryColumns(m_t) =
            crate::promotion::parse_promotion_manifest(
                "specVersion: softprobe.promotion.v1\ntarget: { kind: telemetry_columns, tables: [traces] }\ncolumns:\n  - name: col_x\n    type: string\n    nullable: true\n    source: { from: attribute, key: a.v2 }\n",
            )
            .unwrap()
        else {
            panic!();
        };
        let crate::promotion::PromotionManifest::TelemetryColumns(incoming_y) =
            crate::promotion::parse_promotion_manifest(
                "specVersion: softprobe.promotion.v1\ntarget: { kind: telemetry_columns, tables: [logs, traces] }\ncolumns:\n  - name: col_y\n    type: string\n    nullable: true\n    source: { from: attribute, key: b.v1 }\n",
            )
            .unwrap()
        else {
            panic!();
        };
        let err = crate::promotion::merge_telemetry_promotion_preserving_custom(
            &[m_lt, m_t],
            &incoming_y,
        )
        .expect_err("preserved custom column conflicting with overlapping active family must fail");
        assert_eq!(err.code(), "merge_conflicting_duplicate_column");
    }

    /// Codex R2 NEW P1-12: Structural TraceQL timestamp rendering MUST NOT corrupt quoted user
    /// string literals like `"start_time_unix_nano"` or `"end_time_unix_nano"`.
    #[test]
    fn codex_r2_p1_12_traceql_literal_start_time_unix_nano_preserved() {
        let conn = Connection::open_in_memory().expect("duckdb");
        conn.execute_batch(crate::sql::schema::TRACES_DDL)
            .expect("traces ddl");
        let ts = Utc.with_ymd_and_hms(2026, 12, 20, 12, 0, 0).unwrap();
        let ts_ns = ts.timestamp_nanos_opt().unwrap();

        let mut s_match = span_at("ses-lit", ts.timestamp());
        s_match.trace_id = "77777777777777777777777777771212".to_string();
        s_match.span_id = "7777777777771212".to_string();
        s_match.app_id = "row-lit-match".to_string();
        s_match.http_request_body = Some("start_time_unix_nano".to_string());

        let mut s_disabled = s_match.clone();
        s_disabled.app_id = "row-lit-disabled".to_string();
        s_disabled.http_request_body = None;
        s_disabled.attributes.insert(
            status_keys::PAYLOAD_CAPTURE.to_string(),
            status_keys::CAPTURE_DISABLED.to_string(),
        );

        let mut s_suppressed = s_match.clone();
        s_suppressed.app_id = "row-lit-suppressed".to_string();
        s_suppressed.http_request_body = None;
        s_suppressed.attributes.insert(
            status_keys::PAYLOAD_CAPTURE.to_string(),
            status_keys::CAPTURE_POLICY_SUPPRESSED.to_string(),
        );

        insert_span_into_duckdb(&conn, &s_match);
        insert_span_into_duckdb(&conn, &s_disabled);
        insert_span_into_duckdb(&conn, &s_suppressed);
        conn.execute_batch(
            "UPDATE traces SET instrumentation_scope = JSON '{\"name\":\"otel-rust\"}'::VARIANT;",
        )
        .expect("set scope");

        for query_str in [
            r#"{ span.http.request.body = "start_time_unix_nano" }"#,
            r#"{ span.http.request.body = "start_time_unix_nano" && instrumentation.name = "otel-rust" }"#,
        ] {
            let sel = parse_traceql(query_str).expect("parse");
            let params = TraceScanParams {
                tags: &BTreeMap::new(),
                selector: Some(&sel),
                min_duration_ns: None,
                max_duration_ns: None,
                start_ns: Some(ts_ns - 60_000_000_000),
                end_ns: Some(ts_ns + 60_000_000_000),
                limit: 10,
            };
            let trusted = trace_scan_sql(params, None).expect("compile");
            let mut stmt = conn.prepare(trusted.as_str()).expect("prepare");
            let mut rows = stmt.query([]).expect("execute");
            let col_count = rows.as_ref().unwrap().column_count();
            let col_names: Vec<String> = (0..col_count)
                .map(|i| rows.as_ref().unwrap().column_name(i).unwrap().clone())
                .collect();
            let svc_idx = col_names.iter().position(|c| c == "service_name").unwrap();
            let flag_idx = col_names
                .iter()
                .position(|c| c == "sql_matched_filter")
                .unwrap();
            let mut flags = HashMap::new();
            while let Some(row) = rows.next().unwrap() {
                flags.insert(
                    row.get::<_, String>(svc_idx).unwrap(),
                    row.get::<_, bool>(flag_idx).unwrap(),
                );
            }
            assert_eq!(flags.get("row-lit-match"), Some(&true), "query {query_str}");
            assert_eq!(
                flags.get("row-lit-disabled"),
                Some(&false),
                "query {query_str}"
            );
            assert_eq!(
                flags.get("row-lit-suppressed"),
                Some(&false),
                "query {query_str}"
            );
        }
    }

    /// Codex R2 NEW P1-14: Structural `promotion_spec_targets_traces` must NOT misclassify a valid
    /// logs-only promotion named `message_type` sourced from `traces.kind` as targeting `traces`!
    #[test]
    fn codex_r2_p1_14_logs_only_promotion_with_traces_substring_does_not_block_preflight() {
        let logs_yaml = r#"
specVersion: softprobe.promotion.v1
target:
  kind: telemetry_columns
  tables: [logs]
columns:
  - name: message_type
    type: string
    nullable: true
    source:
      from: attribute
      key: traces.kind
"#;
        assert!(
            !DuckLakeWriter::promotion_spec_targets_traces("logs", logs_yaml),
            "logs-only spec with target_tables='logs' and key 'traces.kind' MUST NOT target traces"
        );
        assert!(
            !DuckLakeWriter::promotion_spec_targets_traces("", logs_yaml),
            "legacy logs-only spec with empty target_tables MUST parse target.tables structurally"
        );
        assert!(DuckLakeWriter::promotion_spec_targets_traces(
            "logs,traces",
            logs_yaml
        ));
        assert!(DuckLakeWriter::promotion_spec_targets_traces(
            "",
            "unparseable: [yaml"
        ));
    }

    /// Codex R2 NEW P1-15: `merge_telemetry_promotion_delta` appends only the new column against
    /// the latest active manifest (never reverting a newer mapping on an unrelated column).
    #[test]
    fn codex_r2_p1_15_strict_delta_merge_preserves_newer_mapping_and_rejects_conflict() {
        let crate::promotion::PromotionManifest::TelemetryColumns(latest) =
            crate::promotion::parse_promotion_manifest(
                "specVersion: softprobe.promotion.v1\ntarget: { kind: telemetry_columns, tables: [traces] }\ncolumns:\n  - name: col_x\n    type: string\n    nullable: true\n    source: { from: attribute, key: x.v2 }\n",
            )
            .unwrap()
        else {
            panic!();
        };
        let crate::promotion::PromotionManifest::TelemetryColumns(delta_y) =
            crate::promotion::parse_promotion_manifest(
                "specVersion: softprobe.promotion.v1\ntarget: { kind: telemetry_columns, tables: [traces] }\ncolumns:\n  - name: col_y\n    type: string\n    nullable: true\n    source: { from: attribute, key: y.v1 }\n",
            )
            .unwrap()
        else {
            panic!();
        };
        let merged = crate::promotion::merge_telemetry_promotion_delta(
            std::slice::from_ref(&latest),
            &delta_y,
        )
        .expect("delta merge");
        assert_eq!(merged.columns.len(), 2);
        assert_eq!(
            merged.columns[0].source,
            PromotionSource::Attribute {
                key: "x.v2".to_string()
            }
        );
        assert_eq!(
            merged.columns[1].source,
            PromotionSource::Attribute {
                key: "y.v1".to_string()
            }
        );

        let crate::promotion::PromotionManifest::TelemetryColumns(conflicting_x) =
            crate::promotion::parse_promotion_manifest(
                "specVersion: softprobe.promotion.v1\ntarget: { kind: telemetry_columns, tables: [traces] }\ncolumns:\n  - name: col_x\n    type: string\n    nullable: true\n    source: { from: attribute, key: x.v1 }\n",
            )
            .unwrap()
        else {
            panic!();
        };
        let err = crate::promotion::merge_telemetry_promotion_delta(&[latest], &conflicting_x)
            .expect_err("delta conflicting with existing source must be rejected");
        assert_eq!(err.code(), "merge_conflicting_duplicate_column");
    }

    /// Codex R3 P0-04: Two-pass Event suppression (closing duplicate same-side Event exposure) AND
    /// `resource_attributes` Target scrubbing across `map_span_detail`, `rows_to_objects`, and
    /// Tempo `TraceData` encoding!
    #[test]
    fn codex_r3_p0_04_duplicate_same_side_events_and_resource_targets_scrubbed() {
        let cols = vec![
            "trace_id".to_string(),
            "span_id".to_string(),
            "name".to_string(),
            "start_time".to_string(),
            "attributes".to_string(),
            "resource_attributes".to_string(),
            "events".to_string(),
        ];
        // Duplicate same-side Events (`http.request` #1 carries `payload.omitted_reason`,
        // `http.request` #2 carries `http.request.body="SECRET_DUP_REQ"`) + Resource Target!
        let row_dup = vec![
            Value::String("00000000000000000000000000040001".to_string()),
            Value::String("0000000000040001".to_string()),
            Value::String("POST /dup".to_string()),
            Value::String("2026-12-20T12:00:00Z".to_string()),
            serde_json::json!({ "http.request.method": "POST" }),
            serde_json::json!({
                "service.name": "r3-p04-svc",
                "sp_target_req": "SECRET_RES_REQ_TARGET",
                "sp_target_resp": "VISIBLE_RES_RESP"
            }),
            serde_json::json!([
                {
                    "name": "http.request",
                    "attributes": { "payload.omitted_reason": "policy_suppressed" }
                },
                {
                    "name": "http.request",
                    "attributes": { "http.request.body": "SECRET_DUP_EVENT_REQ" }
                },
                {
                    "name": "http.response",
                    "attributes": { "http.response.body": "VISIBLE_EV_RESP" }
                }
            ]),
        ];
        let detail = crate::api::traces::map_span_detail(&cols, &row_dup).expect("detail");
        let detail_json = serde_json::to_string(&detail).unwrap();
        assert!(
            !detail_json.contains("SECRET_"),
            "map_span_detail leaked duplicate same-side Event or Resource Target: {detail_json}"
        );
        assert!(detail_json.contains("VISIBLE_EV_RESP"));
        assert!(detail_json.contains("VISIBLE_RES_RESP"));

        // `rows_to_objects` (`/v1/telemetry/details`) with global suppression & Resource Target
        let obj_cols = vec![
            "attributes".to_string(),
            "resource_attributes".to_string(),
            "events".to_string(),
            "http_request_body".to_string(),
        ];
        let obj_rows = vec![
            vec![
                serde_json::json!({ "payload.capture": "policy_suppressed" }),
                serde_json::json!({
                    "service.name": "r3-p04-svc",
                    "sp_target_req": "SECRET_GLOBAL_RES_REQ",
                    "sp_target_resp": "SECRET_GLOBAL_RES_RESP"
                }),
                serde_json::json!([
                    { "name": "http.request", "attributes": { "http.request.body": "SECRET_G_EV" } }
                ]),
                Value::String("SECRET_COL".to_string()),
            ],
            vec![
                serde_json::json!({}),
                serde_json::json!({ "sp_target_req": "SECRET_DUP_RES_REQ" }),
                serde_json::json!([
                    { "name": "http.request", "attributes": { "payload.omitted_reason": "policy" } },
                    { "name": "http.request", "attributes": { "http.request.body": "SECRET_DUP_OBJ" } }
                ]),
                Value::String("SECRET_DUP_COL".to_string()),
            ],
        ];
        let mapped = rows_to_objects(&obj_cols, &obj_rows);
        for (i, obj) in mapped.iter().enumerate() {
            let s = serde_json::to_string(obj).unwrap();
            assert!(
                !s.contains("SECRET_"),
                "rows_to_objects row {i} leaked suppressed Target/dup Event: {s}"
            );
            assert!(obj["http_request_body"].is_null());
        }
    }

    /// Codex R3 NEW P0-05: Inconsistent PG `target_tables='logs'` vs YAML `tables: [traces]` on
    /// an inactive row declaring `ingest_provenance` MUST be detected & rejected by preflight,
    /// while valid logs-only rows referencing `traces.kind` remain permitted!
    #[test]
    fn codex_r3_p0_05_inconsistent_pg_and_yaml_target_tables_rejected_in_preflight() {
        let inconsistent_yaml = r#"
specVersion: softprobe.promotion.v1
target:
  kind: telemetry_columns
  tables: [traces]
columns:
  - name: ingest_provenance
    type: string
    nullable: true
    source:
      from: attribute
      key: legacy.source
"#;
        let classification =
            DuckLakeWriter::classify_promotion_spec_traces_target("logs", inconsistent_yaml);
        assert_eq!(
            classification,
            crate::storage::ducklake::PromotionSpecTracesTarget::InconsistentMetadata {
                pg_tables: vec!["logs".to_string()],
                yaml_tables: vec!["traces".to_string()],
            },
            "disagreement between PG target_tables='logs' and YAML tables=[traces] MUST classify as InconsistentMetadata"
        );
        assert!(
            DuckLakeWriter::promotion_spec_targets_traces("logs", inconsistent_yaml),
            "inconsistent metadata must fail closed"
        );

        let valid_logs_yaml = r#"
specVersion: softprobe.promotion.v1
target:
  kind: telemetry_columns
  tables: [logs]
columns:
  - name: message_type
    type: string
    nullable: true
    source:
      from: attribute
      key: traces.kind
"#;
        assert_eq!(
            DuckLakeWriter::classify_promotion_spec_traces_target("logs", valid_logs_yaml),
            crate::storage::ducklake::PromotionSpecTracesTarget::OtherTablesOnly
        );
    }

    /// Codex R3 NEW P0-06: Shared `is_missing_target_table_error` MUST reject broken views whose
    /// backing relation is missing (`Table with name upstream does not exist!`), preventing
    /// startup/init from treating a broken `traces` relation as absent!
    #[test]
    fn codex_r3_p0_06_broken_traces_view_missing_upstream_fails_closed() {
        let conn = Connection::open_in_memory().expect("duckdb");
        conn.execute_batch(
            "CREATE TABLE upstream (x INT);
             CREATE VIEW traces AS SELECT x FROM upstream;
             DROP TABLE upstream;",
        )
        .expect("create broken traces view");

        let desc_err = crate::storage::schema::describe_table_column_details(&conn, "traces")
            .expect_err("DESCRIBE on broken view must fail");
        assert!(
            desc_err.to_string().contains("does not exist"),
            "expected upstream does-not-exist error, got: {desc_err}"
        );
        assert!(
            !crate::sql::is_missing_target_table_error(&desc_err, "traces"),
            "missing upstream relation MUST NOT be classified as missing `traces` table: {desc_err}"
        );
        assert!(
            crate::sql::probe_traces_visibility_columns(&conn, "traces").is_err(),
            "probe_traces_visibility_columns must fail closed on broken traces view"
        );

        // Positive control: genuinely absent `traces` table IS classified as missing target!
        let conn_empty = Connection::open_in_memory().expect("duckdb");
        let missing_err =
            crate::storage::schema::describe_table_column_details(&conn_empty, "traces")
                .expect_err("absent traces must error");
        assert!(crate::sql::is_missing_target_table_error(
            &missing_err,
            "traces"
        ));
    }

    /// Codex R3 P1-03: Exact arithmetic counterexample (`http_req = 557,056` + `http_resp = 557,056`
    /// with 1-byte body + `mq = 24 B` = `1,114,136 B`): aggregate trimming MUST NEVER leave either
    /// HTTP Event above `557,056 B` OR aggregate above `1,114,112 B`!
    #[test]
    fn codex_r3_p1_03_aggregate_trim_preserves_per_http_event_hard_cap() {
        let _diag_lock = crate::self_monitoring::global_diag_counter_test_lock();
        let mut s = span_at("r3-p103-exact", 1_764_790_000);

        // Build `http.request` totaling EXACTLY 557,056 B:
        // body key "http.request.body" (17 B) + 524,288 B body = 524,305 B
        // pad key "p" (1 B) + 32,750 B = 32,751 B -> 524,305 + 32,751 = 557,056 B!
        let req_ev = SpanEvent {
            name: canonical_events::HTTP_REQUEST.to_string(),
            timestamp: s.timestamp,
            attributes: HashMap::from([
                (
                    canonical_events::HTTP_REQUEST_BODY.to_string(),
                    "a".repeat(524_288),
                ),
                ("p".to_string(), "r".repeat(32_750)),
            ]),
        };
        assert_eq!(
            crate::ingest::normalize::event_payload_bytes(&req_ev),
            budgets::NORMALIZED_HTTP_EVENT_MAX_BYTES
        );

        // Build `http.response` totaling EXACTLY 557,056 B with a 1-byte body:
        // body key "http.response.body" (18 B) + 1 B body = 19 B
        // p1 (2 B) + 524,288 B = 524,290 B
        // p2 (2 B) + 32,745 B = 32,747 B -> 19 + 524,290 + 32,747 = 557,056 B!
        let resp_ev = SpanEvent {
            name: canonical_events::HTTP_RESPONSE.to_string(),
            timestamp: s.timestamp,
            attributes: HashMap::from([
                (canonical_events::HTTP_RESPONSE_BODY.to_string(), "x".into()),
                ("p1".to_string(), "y".repeat(524_288)),
                ("p2".to_string(), "z".repeat(32_745)),
            ]),
        };
        assert_eq!(
            crate::ingest::normalize::event_payload_bytes(&resp_ev),
            budgets::NORMALIZED_HTTP_EVENT_MAX_BYTES
        );

        // MQ metadata-only Event with index "0" -> "messaging.message.index" (23 B) + "0" (1 B) = 24 B!
        let mq_ev = make_mq_event(Some(0), None);
        assert_eq!(crate::ingest::normalize::event_payload_bytes(&mq_ev), 24);

        s.events.push(req_ev);
        s.events.push(resp_ev);
        s.events.push(mq_ev);
        normalize_observation_span(&mut s, &HashSet::new());

        let mut total = 0usize;
        for ev in &s.events {
            let bytes = crate::ingest::normalize::event_payload_bytes(ev);
            total += bytes;
            if ev.name == canonical_events::HTTP_REQUEST
                || ev.name == canonical_events::HTTP_RESPONSE
            {
                assert!(
                    bytes <= budgets::NORMALIZED_HTTP_EVENT_MAX_BYTES,
                    "HTTP event {} exceeded hard 544 KiB cap after aggregate pass: {bytes} > {}",
                    ev.name,
                    budgets::NORMALIZED_HTTP_EVENT_MAX_BYTES
                );
            }
        }
        assert!(
            total <= budgets::NORMALIZED_SPAN_AGGREGATE_MAX_BYTES,
            "aggregate bytes {total} exceeded hard cap {}",
            budgets::NORMALIZED_SPAN_AGGREGATE_MAX_BYTES
        );
    }

    /// Codex R3 P1-09: `merge_telemetry_promotion_preserving_custom` MUST validate the original
    /// active set first and reject conflicting legacy same-family rows instead of silently
    /// deduplicating them!
    #[test]
    fn codex_r3_p1_09_merge_rejects_conflicting_original_legacy_same_family_rows() {
        let crate::promotion::PromotionManifest::TelemetryColumns(m1) =
            crate::promotion::parse_promotion_manifest(
                "specVersion: softprobe.promotion.v1\ntarget: { kind: telemetry_columns, tables: [traces, logs] }\ncolumns:\n  - name: col_a\n    type: string\n    nullable: true\n    source: { from: attribute, key: a.v1 }\n",
            )
            .unwrap()
        else {
            panic!();
        };
        let crate::promotion::PromotionManifest::TelemetryColumns(m2) =
            crate::promotion::parse_promotion_manifest(
                "specVersion: softprobe.promotion.v1\ntarget: { kind: telemetry_columns, tables: [logs, traces] }\ncolumns:\n  - name: col_a\n    type: string\n    nullable: true\n    source: { from: attribute, key: a.v2 }\n",
            )
            .unwrap()
        else {
            panic!();
        };
        let crate::promotion::PromotionManifest::TelemetryColumns(incoming) =
            crate::promotion::parse_promotion_manifest(
                "specVersion: softprobe.promotion.v1\ntarget: { kind: telemetry_columns, tables: [traces, logs] }\ncolumns:\n  - name: col_b\n    type: string\n    nullable: true\n    source: { from: attribute, key: b.v1 }\n",
            )
            .unwrap()
        else {
            panic!();
        };
        let err = crate::promotion::merge_telemetry_promotion_preserving_custom(&[m1, m2], &incoming)
            .expect_err("conflicting same-family legacy active manifests must be rejected, never silently deduplicated");
        assert_eq!(err.code(), "merge_conflicting_duplicate_column");
    }

    /// Codex R3 NEW P1-17: Single-pass TraceQL template placeholder rendering MUST preserve literal
    /// template placeholders like `"{{cap}}"`, `"{{trace_limit}}"`, and `"{{duration_predicate}}"`
    /// in BOTH summary and full-scan templates!
    #[test]
    fn codex_r3_p1_17_traceql_literal_template_placeholders_preserved() {
        let conn = Connection::open_in_memory().expect("duckdb");
        conn.execute_batch(crate::sql::schema::TRACES_DDL)
            .expect("traces ddl");
        let base_ts = 1_764_790_000i64;
        for (idx, literal) in ["{{cap}}", "{{trace_limit}}", "{{duration_predicate}}"]
            .into_iter()
            .enumerate()
        {
            let mut s = span_at(&format!("tpl-lit-{idx}"), base_ts);
            s.trace_id = format!("0000000000000000000000000017000{idx}");
            s.span_id = format!("000000000017000{idx}");
            s.http_request_body = Some(literal.to_string());
            insert_span_into_duckdb(&conn, &s);
            conn.execute_batch(
                "UPDATE traces SET instrumentation_scope = JSON '{\"name\":\"otel-rust\"}'::VARIANT;",
            )
            .expect("set scope");

            let tql = format!("{{ span.http.request.body = \"{literal}\" }}");
            let selector = crate::compat::tempo::traceql::parse_traceql(&tql).expect("parse tql");
            let start_ns = Some((base_ts - 60) * 1_000_000_000);
            let end_ns = Some((base_ts + 60) * 1_000_000_000);

            // 1) Summary template (`TRACE_SEARCH_SUMMARY_SCAN_SQL`)
            let summary_sql = trace_scan_sql(
                TraceScanParams {
                    tags: &BTreeMap::new(),
                    selector: Some(&selector),
                    min_duration_ns: None,
                    max_duration_ns: None,
                    start_ns,
                    end_ns,
                    limit: 10,
                },
                None,
            )
            .expect("compile summary sql");
            let summary_cnt: i64 = conn
                .query_row(
                    &format!("SELECT count(*) FROM ({}) sub", summary_sql.as_str()),
                    [],
                    |r| r.get(0),
                )
                .unwrap_or_else(|e| panic!("summary sql failed for {literal}: {e}"));
            assert_eq!(
                summary_cnt, 1,
                "summary template corrupted literal {literal}!"
            );

            // 2) Full-scan template (`TRACE_SCAN_SQL`)
            let full_tql = format!(
                "{{ span.http.request.body = \"{literal}\" && instrumentation.name = \"otel-rust\" }}"
            );
            let full_sel = crate::compat::tempo::traceql::parse_traceql(&full_tql).expect("full");
            let full_sql = trace_scan_sql(
                TraceScanParams {
                    tags: &BTreeMap::new(),
                    selector: Some(&full_sel),
                    min_duration_ns: None,
                    max_duration_ns: None,
                    start_ns,
                    end_ns,
                    limit: 10,
                },
                None,
            )
            .expect("compile full sql");
            let full_cnt: i64 = conn
                .query_row(
                    &format!(
                        "SELECT count(*) FROM ({}) sub WHERE sql_matched_filter = TRUE",
                        full_sql.as_str()
                    ),
                    [],
                    |r| r.get(0),
                )
                .unwrap_or_else(|e| panic!("full sql failed for {literal}: {e}"));
            assert_eq!(
                full_cnt, 1,
                "full-scan template corrupted literal {literal}!"
            );
        }
    }

    /// Codex R4 P0-04: Observation suppression MUST scrub Scope & Link attribute bags (in addition
    /// to Span & Resource bags) AND apply DB/RPC side-specific omission decisions to legacy DB/RPC
    /// payload aliases (`db.statement`, `db.query.text`, `rpc.request.body`, `rpc.response.body`)!
    #[test]
    fn codex_r4_p0_04_scope_link_and_db_rpc_omission_scrubbing() {
        // 1) Globally suppressed Span with Scope & Link Targets in `rows_to_objects` and `map_span_detail`
        let obj_cols = vec![
            "attributes".to_string(),
            "resource_attributes".to_string(),
            "instrumentation_scope".to_string(),
            "links".to_string(),
            "events".to_string(),
        ];
        let obj_rows = vec![
            // Row 0: global suppression with Scope & Link `sp_target_req`
            vec![
                serde_json::json!({
                    "payload.capture": "disabled",
                    "__softprobe.instrumentation_scope": serde_json::json!({
                        "name": "otel-scope",
                        "attributes": [
                            { "key": "sp_target_req", "value": { "stringValue": "SCOPE_EMBED_SECRET" } },
                            { "key": "scope.ok", "value": { "stringValue": "keep-scope" } }
                        ]
                    }).to_string(),
                    "__softprobe.links": serde_json::json!([{
                        "traceId": "00000000000000000000000000000001",
                        "spanId": "0000000000000001",
                        "attributes": [
                            { "key": "sp_target_req", "value": { "stringValue": "LINK_EMBED_SECRET" } },
                            { "key": "link.ok", "value": { "stringValue": "keep-link" } }
                        ]
                    }]).to_string()
                }),
                serde_json::json!({
                    "service.name": "r4-p04-svc",
                    "sp_target_req": "RES_SECRET"
                }),
                serde_json::json!({
                    "name": "otel-scope",
                    "attributes": [
                        { "key": "sp_target_req", "value": { "stringValue": "SCOPE_SECRET" } },
                        { "key": "scope.ok", "value": { "stringValue": "keep-scope" } }
                    ]
                }),
                serde_json::json!([{
                    "traceId": "00000000000000000000000000000001",
                    "spanId": "0000000000000001",
                    "attributes": [
                        { "key": "sp_target_req", "value": { "stringValue": "LINK_SECRET" } },
                        { "key": "link.ok", "value": { "stringValue": "keep-link" } }
                    ]
                }]),
                serde_json::json!([]),
            ],
            // Row 1: DB & RPC omission scrubbing Resource/Span/Scope/Link legacy aliases
            vec![
                serde_json::json!({
                    "db.query.text": "DB_ATTR_SECRET",
                    "rpc.request.body": "RPC_REQ_SECRET",
                    "rpc.response.body": "RPC_RESP_SECRET",
                    "keep.attr": "ok"
                }),
                serde_json::json!({
                    "db.statement": "DB_RES_SECRET",
                    "rpc.request.body": "RPC_RES_SECRET",
                    "service.name": "r4-db-svc"
                }),
                serde_json::json!({
                    "name": "db-scope",
                    "attributes": [
                        { "key": "db.statement", "value": { "stringValue": "DB_SCOPE_SECRET" } }
                    ]
                }),
                serde_json::json!([{
                    "traceId": "00000000000000000000000000000002",
                    "spanId": "0000000000000002",
                    "attributes": [
                        { "key": "db.statement", "value": { "stringValue": "DB_LINK_SECRET" } }
                    ]
                }]),
                serde_json::json!([
                    { "name": "db.query", "attributes": { "payload.omitted_reason": "policy_suppressed" } },
                    { "name": "rpc.request", "attributes": { "payload.omitted_reason": "policy_suppressed" } },
                    { "name": "rpc.response", "attributes": { "payload.omitted_reason": "policy_suppressed" } }
                ]),
            ],
        ];
        let mapped = rows_to_objects(&obj_cols, &obj_rows);
        for (idx, obj) in mapped.iter().enumerate() {
            let text = serde_json::to_string(obj).unwrap();
            assert!(
                !text.contains("SECRET"),
                "rows_to_objects row {idx} leaked suppressed Scope/Link/DB/RPC payload: {text}"
            );
        }
        assert!(serde_json::to_string(&mapped[0])
            .unwrap()
            .contains("keep-scope"));
        assert!(serde_json::to_string(&mapped[0])
            .unwrap()
            .contains("keep-link"));
        assert_eq!(mapped[1]["attributes"]["keep.attr"], "ok");

        // 2) `map_span_detail` (`/v1/traces/{id}` & `/v1/sessions/{id}`) DB omission on Resource bag
        let detail_cols = vec![
            "trace_id".to_string(),
            "span_id".to_string(),
            "name".to_string(),
            "start_time".to_string(),
            "attributes".to_string(),
            "resource_attributes".to_string(),
            "events".to_string(),
        ];
        let detail_row = vec![
            Value::String("00000000000000000000000000040099".to_string()),
            Value::String("0000000000040099".to_string()),
            Value::String("SELECT orders".to_string()),
            Value::String("2026-12-20T12:00:00Z".to_string()),
            serde_json::json!({ "db.statement": "DB_SPAN_SECRET", "db.system": "postgresql" }),
            serde_json::json!({ "db.statement": "DB_RES_SECRET", "service.name": "db-svc" }),
            serde_json::json!([
                { "name": "db.query", "attributes": { "payload.omitted_reason": "policy_suppressed" } }
            ]),
        ];
        let detail =
            crate::api::traces::map_span_detail(&detail_cols, &detail_row).expect("detail");
        let detail_str = serde_json::to_string(&detail).unwrap();
        assert!(
            !detail_str.contains("SECRET"),
            "map_span_detail leaked DB omitted Resource/Span payload: {detail_str}"
        );
        assert_eq!(
            detail.attributes.get("db.system").map(String::as_str),
            Some("postgresql")
        );
    }

    /// Codex R4 P0-06: Exact same-name backing relation counterexample (`CREATE VIEW main.traces
    /// AS SELECT * FROM aux.traces; DROP TABLE aux.traces;`): DuckDB's `DESCRIBE` error literally
    /// says `Table with name traces does not exist!`, yet `duckdb_views()` proves `main.traces`
    /// STILL EXISTS -> MUST propagate fail-closed!
    #[test]
    fn codex_r4_p0_06_broken_same_name_backing_traces_view_fails_closed() {
        let conn = Connection::open_in_memory().expect("duckdb");
        conn.execute_batch(
            "CREATE SCHEMA aux;
             CREATE TABLE aux.traces(i INTEGER);
             CREATE VIEW main.traces AS SELECT * FROM aux.traces;
             DROP TABLE aux.traces;",
        )
        .expect("create broken same-name backing traces view");

        for target in ["main.traces", "traces"] {
            let err = crate::storage::schema::describe_table_column_details(&conn, target)
                .expect_err("DESCRIBE on broken main.traces view must fail");
            assert!(
                err.to_string()
                    .to_ascii_lowercase()
                    .contains("table with name traces does not exist"),
                "expected bare traces missing error, got: {err}"
            );
            assert!(
                !crate::sql::is_confirmed_missing_relation(&conn, &err, target),
                "broken existing view `{target}` MUST NOT be classified as absent!"
            );
            assert!(
                crate::sql::probe_traces_visibility_columns(&conn, target).is_err(),
                "probe_traces_visibility_columns must propagate error on broken `{target}` view"
            );
        }

        // Positive control: genuinely absent `main.traces` IS confirmed missing!
        let empty = Connection::open_in_memory().expect("empty duckdb");
        let missing_err =
            crate::storage::schema::describe_table_column_details(&empty, "main.traces")
                .expect_err("absent traces must error");
        assert!(crate::sql::is_confirmed_missing_relation(
            &empty,
            &missing_err,
            "main.traces"
        ));
        assert!(crate::sql::probe_traces_visibility_columns(&empty, "main.traces").is_ok());
    }

    /// Codex R4 NEW P0-07: Side-specific Event-level `payload.omitted_reason` on an
    /// `AuthorizedRecording` span MUST block BOTH positive (`=`/`=~`) AND negative (`!=`/`!~`)
    /// TraceQL HTTP body predicates in BOTH summary and full-scan templates, while keeping the
    /// independent non-omitted side searchable and keeping ordinary metadata queries off `events`!
    #[test]
    fn codex_r4_p0_07_event_level_http_omission_blocks_traceql_pos_and_neg_queries() {
        let conn = Connection::open_in_memory().expect("duckdb");
        conn.execute_batch(crate::sql::schema::TRACES_DDL)
            .expect("traces ddl");
        let base_ts = 1_764_790_000i64;

        let mut s = span_at("ses-r4-p07", base_ts);
        s.trace_id = "00000000000000000000000000070001".to_string();
        s.span_id = "0000000000070001".to_string();
        s.ingest_provenance = IngestProvenance::AuthorizedRecording;
        s.http_request_body = Some("SECRET_DUP_EVENT_REQ".to_string());
        s.http_response_body = Some("VISIBLE_RESP_OK".to_string());
        s.events.push(SpanEvent {
            name: canonical_events::HTTP_REQUEST.to_string(),
            timestamp: s.timestamp,
            attributes: HashMap::from([(
                status_keys::PAYLOAD_OMITTED_REASON.to_string(),
                "policy_suppressed".to_string(),
            )]),
        });
        s.events.push(SpanEvent {
            name: canonical_events::HTTP_REQUEST.to_string(),
            timestamp: s.timestamp,
            attributes: HashMap::from([(
                canonical_events::HTTP_REQUEST_BODY.to_string(),
                "SECRET_DUP_EVENT_REQ".to_string(),
            )]),
        });
        insert_span_into_duckdb(&conn, &s);
        conn.execute_batch(
            "UPDATE traces SET instrumentation_scope = JSON '{\"name\":\"otel-rust\"}'::VARIANT;",
        )
        .expect("set scope");

        let start_ns = Some((base_ts - 60) * 1_000_000_000);
        let end_ns = Some((base_ts + 60) * 1_000_000_000);

        // Request side omitted -> ALL positive and negative request-body queries return 0 matches!
        for q in [
            r#"{ span.http.request.body = "SECRET_DUP_EVENT_REQ" }"#,
            r#"{ span.http.request.body =~ "SECRET_DUP" }"#,
            r#"{ span.http.request.body != "something-else" }"#,
            r#"{ span.http.request.body !~ "something-else" }"#,
            r#"{ span.http.request.body = "SECRET_DUP_EVENT_REQ" && instrumentation.name = "otel-rust" }"#,
            r#"{ span.http.request.body != "something-else" && instrumentation.name = "otel-rust" }"#,
        ] {
            let sel = parse_traceql(q).expect("parse");
            let sql = trace_scan_sql(
                TraceScanParams {
                    tags: &BTreeMap::new(),
                    selector: Some(&sel),
                    min_duration_ns: None,
                    max_duration_ns: None,
                    start_ns,
                    end_ns,
                    limit: 10,
                },
                None,
            )
            .expect("compile");
            let cnt: i64 = conn
                .query_row(
                    &format!(
                        "SELECT count(*) FROM ({}) sub WHERE sql_matched_filter = TRUE",
                        sql.as_str()
                    ),
                    [],
                    |r| r.get(0),
                )
                .unwrap_or_else(|e| panic!("query failed for {q}: {e}"));
            assert_eq!(cnt, 0, "omitted request body leaked match for query: {q}");
        }

        // Independent response side NOT omitted -> STILL matches cleanly on BOTH templates!
        for q in [
            r#"{ span.http.response.body = "VISIBLE_RESP_OK" }"#,
            r#"{ span.http.response.body = "VISIBLE_RESP_OK" && instrumentation.name = "otel-rust" }"#,
        ] {
            let sel = parse_traceql(q).expect("parse");
            let sql = trace_scan_sql(
                TraceScanParams {
                    tags: &BTreeMap::new(),
                    selector: Some(&sel),
                    min_duration_ns: None,
                    max_duration_ns: None,
                    start_ns,
                    end_ns,
                    limit: 10,
                },
                None,
            )
            .expect("compile");
            let cnt: i64 = conn
                .query_row(
                    &format!(
                        "SELECT count(*) FROM ({}) sub WHERE sql_matched_filter = TRUE",
                        sql.as_str()
                    ),
                    [],
                    |r| r.get(0),
                )
                .expect("resp query");
            assert_eq!(cnt, 1, "un-omitted response side must still match: {q}");
        }

        // Ordinary metadata query MUST NOT project or scan `events`!
        let meta_sel = parse_traceql(r#"{ resource.service.name = "svc" }"#).expect("meta");
        let meta_sql = trace_scan_sql(
            TraceScanParams {
                tags: &BTreeMap::new(),
                selector: Some(&meta_sel),
                min_duration_ns: None,
                max_duration_ns: None,
                start_ns,
                end_ns,
                limit: 10,
            },
            None,
        )
        .expect("meta compile");
        assert!(
            !meta_sql.as_str().contains("events"),
            "ordinary metadata query must NEVER touch `events`: {}",
            meta_sql.as_str()
        );
    }

    /// Codex R4 NEW P1-18: `PromotionSource::ResourceAttribute` MUST obey canonical payload
    /// suppression (`payload.capture="policy_suppressed"`) and side-specific Event omission
    /// (`payload.omitted_reason`) on Observation rows!
    #[test]
    fn codex_r4_p1_18_resource_attribute_custom_promotion_obeys_payload_suppression() {
        let yaml = r#"
specVersion: softprobe.promotion.v1
target:
  kind: telemetry_columns
  tables: [traces]
columns:
  - name: custom_request_payload
    type: string
    nullable: true
    source:
      from: resource_attribute
      key: http.request.body
  - name: custom_db_stmt
    type: string
    nullable: true
    source:
      from: resource_attribute
      key: db.statement
"#;
        let crate::promotion::PromotionManifest::TelemetryColumns(manifest) =
            crate::promotion::parse_promotion_manifest(yaml).expect("parse")
        else {
            panic!();
        };
        let req_col = &manifest.columns[0];
        let db_col = &manifest.columns[1];

        let res_attrs = HashMap::from([
            (
                "http.request.body".to_string(),
                "RESOURCE_SENTINEL".to_string(),
            ),
            ("db.statement".to_string(), "SELECT secret".to_string()),
        ]);

        // 1) Global suppression -> BOTH return Ok(None) (SQL NULL)
        let suppressed_attrs = HashMap::from([(
            status_keys::PAYLOAD_CAPTURE.to_string(),
            status_keys::CAPTURE_POLICY_SUPPRESSED.to_string(),
        )]);
        let row_sup = crate::promotion::TelemetryPromotionRow {
            provenance: IngestProvenance::Observation,
            attributes: &suppressed_attrs,
            resource_attributes: &res_attrs,
            events: &[],
            http_request_body: None,
            http_request_headers: None,
            http_response_body: None,
            http_response_headers: None,
        };
        assert_eq!(
            crate::promotion::extract_telemetry_promoted_value(&row_sup, req_col).unwrap(),
            None,
            "ResourceAttribute custom promotion MUST return NULL when globally suppressed"
        );
        assert_eq!(
            crate::promotion::extract_telemetry_promoted_value(&row_sup, db_col).unwrap(),
            None
        );

        // 2) Side-specific `db.query` omission -> `db.statement` NULL, `http.request.body` intact
        let empty_attrs = HashMap::new();
        let db_omit_events = vec![crate::promotion::TelemetryPromotionEvent {
            name: canonical_events::DB_QUERY.to_string(),
            attributes: HashMap::from([(
                status_keys::PAYLOAD_OMITTED_REASON.to_string(),
                "policy_suppressed".to_string(),
            )]),
        }];
        let row_db_omit = crate::promotion::TelemetryPromotionRow {
            provenance: IngestProvenance::Observation,
            attributes: &empty_attrs,
            resource_attributes: &res_attrs,
            events: &db_omit_events,
            http_request_body: None,
            http_request_headers: None,
            http_response_body: None,
            http_response_headers: None,
        };
        assert_eq!(
            crate::promotion::extract_telemetry_promoted_value(&row_db_omit, db_col).unwrap(),
            None,
            "ResourceAttribute db.statement MUST return NULL when db.query carries payload.omitted_reason"
        );
        assert_eq!(
            crate::promotion::extract_telemetry_promoted_value(&row_db_omit, req_col).unwrap(),
            Some("RESOURCE_SENTINEL".to_string())
        );
    }

    /// Codex R4 NEW P1-19: Damaged / unparseable nonempty telemetry `manifest_json` MUST fail
    /// closed in clean-catalog startup preflight rather than silently yielding 0 declared columns!
    #[test]
    fn codex_r4_p1_19_damaged_nonempty_manifest_fails_preflight_closed() {
        let damaged_yaml = "target: {tables: [traces]}\ncolumns: [{name: ingest_provenance}";
        assert!(
            matches!(
                DuckLakeWriter::classify_promotion_spec_traces_target("traces", damaged_yaml),
                crate::storage::ducklake::PromotionSpecTracesTarget::MalformedManifest { .. }
            ),
            "damaged YAML MUST classify as MalformedManifest"
        );
        assert!(
            crate::promotion::extract_manifest_column_names_for_preflight(damaged_yaml).is_err(),
            "damaged nonempty YAML MUST return Err from preflight column extraction"
        );
        // Valid logs-only and blank-PG-target manifests still work cleanly!
        let valid_logs = "specVersion: softprobe.promotion.v1\ntarget:\n  kind: telemetry_columns\n  tables: [logs]\ncolumns:\n  - name: message_type\n    type: string\n    nullable: true\n    source: { from: attribute, key: traces.kind }\n";
        assert_eq!(
            DuckLakeWriter::classify_promotion_spec_traces_target("", valid_logs),
            crate::storage::ducklake::PromotionSpecTracesTarget::OtherTablesOnly
        );
        assert_eq!(
            crate::promotion::extract_manifest_column_names_for_preflight(valid_logs).unwrap(),
            vec!["message_type".to_string()]
        );
    }

    /// Codex R5 P0-07 + P1-21:
    /// 1. Explicit HTTP body summary search MUST have ZERO `events` scan projections in DuckDB
    ///    `EXPLAIN (FORMAT JSON)` (strictly obeying frozen §1.1!).
    /// 2. Resource-scoped and mixed `OR` TraceQL selectors (`resource.http.request.body`,
    ///    `resource.db.statement`, `resource.sp_target_req`, mixed with `span.http.request.body`)
    ///    MUST exclude globally suppressed AND Event-omitted rows on BOTH summary and full-scan
    ///    templates via persisted `attributes['__softprobe.omitted.*']`!
    #[test]
    fn codex_r5_p0_07_p1_21_zero_events_scan_explain_and_resource_mixed_or_traceql() {
        let conn = Connection::open_in_memory().expect("duckdb");
        conn.execute_batch(crate::sql::schema::TRACES_DDL)
            .expect("traces ddl");
        let base_ts = 1_764_790_000i64;

        // Row 1: Duplicate-Event omitted AuthorizedRecording
        let mut r1 = span_at("ses-r5-1", base_ts);
        r1.trace_id = "00000000000000000000000000500001".to_string();
        r1.span_id = "0000000000500001".to_string();
        r1.ingest_provenance = IngestProvenance::AuthorizedRecording;
        r1.http_request_body = Some("SECRET_DUP_EVENT_REQ".to_string());
        r1.events.push(SpanEvent {
            name: canonical_events::HTTP_REQUEST.to_string(),
            timestamp: r1.timestamp,
            attributes: HashMap::from([(
                status_keys::PAYLOAD_OMITTED_REASON.to_string(),
                "policy_suppressed".to_string(),
            )]),
        });
        insert_span_into_duckdb(&conn, &r1);

        // Row 2: Resource payload + Event-level omission (`http.request` & `db.query` omitted)
        let mut r2 = span_at("ses-r5-2", base_ts);
        r2.trace_id = "00000000000000000000000000500002".to_string();
        r2.span_id = "0000000000500002".to_string();
        r2.resource_attributes.insert(
            "http.request.body".to_string(),
            "RESOURCE_SECRET".to_string(),
        );
        r2.resource_attributes
            .insert("db.statement".to_string(), "RES_DB_SECRET".to_string());
        r2.resource_attributes
            .insert("sp_target_req".to_string(), "RES_TARGET_SECRET".to_string());
        r2.events.push(SpanEvent {
            name: canonical_events::HTTP_REQUEST.to_string(),
            timestamp: r2.timestamp,
            attributes: HashMap::from([(
                status_keys::PAYLOAD_OMITTED_REASON.to_string(),
                "policy_suppressed".to_string(),
            )]),
        });
        r2.events.push(SpanEvent {
            name: canonical_events::DB_QUERY.to_string(),
            timestamp: r2.timestamp,
            attributes: HashMap::from([(
                status_keys::PAYLOAD_OMITTED_REASON.to_string(),
                "policy_suppressed".to_string(),
            )]),
        });
        insert_span_into_duckdb(&conn, &r2);

        // Row 3: Resource payload + Span-level `payload.capture="disabled"`
        let mut r3 = span_at("ses-r5-3", base_ts);
        r3.trace_id = "00000000000000000000000000500003".to_string();
        r3.span_id = "0000000000500003".to_string();
        r3.attributes.insert(
            status_keys::PAYLOAD_CAPTURE.to_string(),
            status_keys::CAPTURE_DISABLED.to_string(),
        );
        r3.resource_attributes.insert(
            "http.request.body".to_string(),
            "RESOURCE_SECRET".to_string(),
        );
        r3.resource_attributes
            .insert("db.statement".to_string(), "RES_DB_SECRET".to_string());
        r3.resource_attributes
            .insert("sp_target_req".to_string(), "RES_TARGET_SECRET".to_string());
        insert_span_into_duckdb(&conn, &r3);

        // Row 4: Unsuppressed visible control!
        let mut r4 = span_at("ses-r5-4", base_ts);
        r4.trace_id = "00000000000000000000000000500004".to_string();
        r4.span_id = "0000000000500004".to_string();
        r4.resource_attributes.insert(
            "http.request.body".to_string(),
            "RESOURCE_SECRET".to_string(),
        );
        r4.resource_attributes
            .insert("db.statement".to_string(), "RES_DB_SECRET".to_string());
        r4.resource_attributes
            .insert("sp_target_req".to_string(), "RES_TARGET_SECRET".to_string());
        insert_span_into_duckdb(&conn, &r4);

        conn.execute_batch(
            "UPDATE traces SET instrumentation_scope = JSON '{\"name\":\"otel-rust\"}'::VARIANT;",
        )
        .expect("set scope");

        let start_ns = Some((base_ts - 60) * 1_000_000_000);
        let end_ns = Some((base_ts + 60) * 1_000_000_000);

        // 1) EXPLAIN (FORMAT JSON) check for explicit HTTP body summary search -> ZERO `events` scans!
        let body_sel = parse_traceql(r#"{ span.http.request.body = "foo" }"#).expect("body sel");
        let body_sql = trace_scan_sql(
            TraceScanParams {
                tags: &BTreeMap::new(),
                selector: Some(&body_sel),
                min_duration_ns: None,
                max_duration_ns: None,
                start_ns,
                end_ns,
                limit: 10,
            },
            None,
        )
        .expect("compile body sql");
        assert!(
            !body_sql.as_str().contains("events"),
            "explicit HTTP body summary SQL must NEVER reference `events` (§1.1, R5 P1-21): {}",
            body_sql.as_str()
        );
        let explain_json: String = conn
            .query_row(
                &format!("EXPLAIN (FORMAT JSON) {}", body_sql.as_str()),
                [],
                |r| r.get(1),
            )
            .expect("explain body sql");
        assert!(
            !explain_json.contains("\"events\""),
            "EXPLAIN (FORMAT JSON) for explicit HTTP body summary search MUST have 0 `events` projections: {explain_json}"
        );

        // 2) Mixed `OR` & pure Resource selectors on BOTH Summary AND Full-scan templates:
        //    ONLY Row 4 (`0000000000500004`) may match!
        for q in [
            r#"{ resource.http.request.body = "RESOURCE_SECRET" || span.http.request.body = "absent" }"#,
            r#"{ resource.http.request.body = "RESOURCE_SECRET" }"#,
            r#"{ resource.db.statement = "RES_DB_SECRET" || span.http.request.body = "absent" }"#,
            r#"{ resource.sp_target_req = "RES_TARGET_SECRET" || span.http.request.body = "absent" }"#,
            r#"{ (resource.http.request.body = "RESOURCE_SECRET" || span.http.request.body = "absent") && instrumentation.name = "otel-rust" }"#,
            r#"{ (resource.db.statement = "RES_DB_SECRET" || span.http.request.body = "absent") && instrumentation.name = "otel-rust" }"#,
            r#"{ (resource.sp_target_req = "RES_TARGET_SECRET" || span.http.request.body = "absent") && instrumentation.name = "otel-rust" }"#,
        ] {
            let sel = parse_traceql(q).expect("parse");
            let sql = trace_scan_sql(
                TraceScanParams {
                    tags: &BTreeMap::new(),
                    selector: Some(&sel),
                    min_duration_ns: None,
                    max_duration_ns: None,
                    start_ns,
                    end_ns,
                    limit: 10,
                },
                None,
            )
            .expect("compile");
            let mut stmt = conn
                .prepare(&format!(
                    "SELECT span_id FROM ({}) sub WHERE sql_matched_filter = TRUE ORDER BY span_id",
                    sql.as_str()
                ))
                .expect("prepare");
            let matched: Vec<String> = stmt
                .query_map([], |r| r.get(0))
                .expect("query")
                .map(|r| r.unwrap())
                .collect();
            assert_eq!(
                matched,
                vec!["0000000000500004".to_string()],
                "query {q} MUST match ONLY unsuppressed Row 4, got {matched:?}"
            );
        }

        // 3) Negative Resource regex (`!~`) MUST exclude Row 2 (Event-omitted) and Row 3 (globally suppressed)
        //    AND internal `__softprobe.omitted.*` keys MUST NEVER be queryable via TraceQL!
        for blocked_q in [
            r#"{ span.__softprobe.omitted.http_req_body = "true" }"#,
            r#"{ span.__softprobe.omitted.http_req_body != "false" }"#,
            r#"{ .__softprobe.omitted.http_req_body !~ "false" }"#,
        ] {
            let sel = parse_traceql(blocked_q).expect("parse blocked");
            let sql = trace_scan_sql(
                TraceScanParams {
                    tags: &BTreeMap::new(),
                    selector: Some(&sel),
                    min_duration_ns: None,
                    max_duration_ns: None,
                    start_ns,
                    end_ns,
                    limit: 10,
                },
                None,
            )
            .expect("compile blocked");
            let mut stmt = conn
                .prepare(&format!(
                    "SELECT span_id FROM ({}) sub WHERE sql_matched_filter = TRUE ORDER BY span_id",
                    sql.as_str()
                ))
                .expect("prepare");
            let matched: Vec<String> = stmt
                .query_map([], |r| r.get(0))
                .expect("query")
                .map(|r| r.unwrap())
                .collect();
            assert!(
                matched.is_empty(),
                "internal omission probe {blocked_q} MUST match 0 rows, got {matched:?}"
            );
        }
        let neg_res_sel =
            parse_traceql(r#"{ resource.http.request.body !~ "OTHER" }"#).expect("parse neg_res");
        let neg_res_sql = trace_scan_sql(
            TraceScanParams {
                tags: &BTreeMap::new(),
                selector: Some(&neg_res_sel),
                min_duration_ns: None,
                max_duration_ns: None,
                start_ns,
                end_ns,
                limit: 10,
            },
            None,
        )
        .expect("compile neg_res");
        let mut neg_stmt = conn
            .prepare(&format!(
                "SELECT span_id FROM ({}) sub WHERE sql_matched_filter = TRUE ORDER BY span_id",
                neg_res_sql.as_str()
            ))
            .expect("prepare neg_res");
        let neg_matched: Vec<String> = neg_stmt
            .query_map([], |r| r.get(0))
            .expect("query neg_res")
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(
            neg_matched,
            vec!["0000000000500004".to_string()],
            "negative Resource regex MUST exclude omitted Row 1/Row 2 and suppressed Row 3, got {neg_matched:?}"
        );
    }

    /// Codex R5 P0-04: Single-message MQ omission scrubs `messaging.message.body` from Resource/Span
    /// bags (while preserving independent visible messages in mixed MQ batches), AND non-canonical
    /// `diagnostic` Events carrying omitted payload aliases (`http.request.body`) are scrubbed across
    /// ALL observation detail mappers, AND `__softprobe.omitted.*` flags are stripped from output!
    #[test]
    fn codex_r5_p0_04_mq_single_omission_and_noncanonical_diagnostic_event_scrubbing() {
        let cols = vec![
            "trace_id".to_string(),
            "span_id".to_string(),
            "name".to_string(),
            "start_time".to_string(),
            "attributes".to_string(),
            "resource_attributes".to_string(),
            "events".to_string(),
        ];

        // Case A: Single omitted MQ Event + Resource `messaging.message.body="MQ_SENTINEL"`
        let row_mq_single = vec![
            Value::String("00000000000000000000000000540001".to_string()),
            Value::String("0000000000540001".to_string()),
            Value::String("mq.consume".to_string()),
            Value::String("2026-12-20T12:00:00Z".to_string()),
            serde_json::json!({ "__softprobe.omitted.mq_body": "true", "keep.k": "ok" }),
            serde_json::json!({ "messaging.message.body": "MQ_SENTINEL", "service.name": "mq-svc" }),
            serde_json::json!([
                { "name": "messaging.message", "attributes": { "payload.omitted_reason": "policy_suppressed" } }
            ]),
        ];
        let d_mq = crate::api::traces::map_span_detail(&cols, &row_mq_single).expect("d_mq");
        let d_mq_str = serde_json::to_string(&d_mq).unwrap();
        assert!(
            !d_mq_str.contains("MQ_SENTINEL"),
            "leaked MQ_SENTINEL: {d_mq_str}"
        );
        assert!(
            !d_mq_str.contains("__softprobe.omitted"),
            "leaked internal omitted flag: {d_mq_str}"
        );
        assert_eq!(
            d_mq.attributes.get("keep.k").map(String::as_str),
            Some("ok")
        );

        // Case B: Mixed MQ batch (`index=0` visible `"VISIBLE_MQ_0"`, `index=1` omitted) -> Event 0 preserved!
        let row_mq_mixed = vec![
            Value::String("00000000000000000000000000540002".to_string()),
            Value::String("0000000000540002".to_string()),
            Value::String("mq.batch".to_string()),
            Value::String("2026-12-20T12:00:00Z".to_string()),
            serde_json::json!({}),
            serde_json::json!({}),
            serde_json::json!([
                { "name": "messaging.message", "attributes": { "messaging.message.index": "0", "messaging.message.body": "VISIBLE_MQ_0" } },
                { "name": "messaging.message", "attributes": { "messaging.message.index": "1", "payload.omitted_reason": "policy_suppressed", "messaging.message.body": "SECRET_MQ_1" } }
            ]),
        ];
        let d_mixed = crate::api::traces::map_span_detail(&cols, &row_mq_mixed).expect("d_mixed");
        let d_mixed_str = serde_json::to_string(&d_mixed).unwrap();
        assert!(d_mixed_str.contains("VISIBLE_MQ_0"));
        assert!(!d_mixed_str.contains("SECRET_MQ_1"));

        // Case C: Omitted canonical `http.request` + non-canonical `diagnostic` Event carrying `http.request.body="DIAG_SENTINEL"`
        let row_diag = vec![
            Value::String("00000000000000000000000000540003".to_string()),
            Value::String("0000000000540003".to_string()),
            Value::String("POST /diag".to_string()),
            Value::String("2026-12-20T12:00:00Z".to_string()),
            serde_json::json!({ "__softprobe.omitted.http_req_body": "true" }),
            serde_json::json!({}),
            serde_json::json!([
                { "name": "http.request", "attributes": { "payload.omitted_reason": "policy_suppressed" } },
                { "name": "diagnostic", "attributes": { "http.request.body": "DIAG_SENTINEL", "diag.note": "keep" } }
            ]),
        ];
        let d_diag = crate::api::traces::map_span_detail(&cols, &row_diag).expect("d_diag");
        let d_diag_str = serde_json::to_string(&d_diag).unwrap();
        assert!(
            !d_diag_str.contains("DIAG_SENTINEL"),
            "diagnostic Event leaked omitted HTTP body: {d_diag_str}"
        );
        assert!(d_diag_str.contains("diag.note"));

        // Same check through `rows_to_objects` (`/v1/telemetry/details`)
        let obj_cols = vec![
            "attributes".to_string(),
            "resource_attributes".to_string(),
            "events".to_string(),
        ];
        let mapped = rows_to_objects(
            &obj_cols,
            &[
                vec![
                    serde_json::json!({ "__softprobe.omitted.mq_body": "true" }),
                    serde_json::json!({ "messaging.message.body": "MQ_SENTINEL" }),
                    serde_json::json!([{ "name": "messaging.message", "attributes": { "payload.omitted_reason": "policy_suppressed" } }]),
                ],
                vec![
                    serde_json::json!({ "__softprobe.omitted.http_req_body": "true" }),
                    serde_json::json!({}),
                    serde_json::json!([
                        { "name": "http.request", "attributes": { "payload.omitted_reason": "policy_suppressed" } },
                        { "name": "diagnostic", "attributes": { "http.request.body": "DIAG_SENTINEL" } }
                    ]),
                ],
            ],
        );
        for (i, obj) in mapped.iter().enumerate() {
            let s = serde_json::to_string(obj).unwrap();
            assert!(
                !s.contains("SENTINEL") && !s.contains("__softprobe.omitted"),
                "rows_to_objects row {i} leaked: {s}"
            );
        }
    }

    /// Codex R5 P1-20: MQ (`messaging.message`) promotion MUST preserve first-message (`index=0`)
    /// semantics for both `EventAttribute` and canonical `Attribute` sources!
    #[test]
    fn codex_r5_p1_20_mq_promotion_preserves_first_message_index_0_semantics() {
        let yaml = r#"
specVersion: softprobe.promotion.v1
target:
  kind: telemetry_columns
  tables: [traces]
columns:
  - name: mq_ev_body
    type: string
    nullable: true
    source:
      from: event_attribute
      event_name: messaging.message
      key: messaging.message.body
  - name: mq_attr_body
    type: string
    nullable: true
    source:
      from: attribute
      key: messaging.message.body
"#;
        let crate::promotion::PromotionManifest::TelemetryColumns(manifest) =
            crate::promotion::parse_promotion_manifest(yaml).expect("parse")
        else {
            panic!();
        };
        let ev_col = &manifest.columns[0];
        let attr_col = &manifest.columns[1];
        let empty = HashMap::new();

        let eval = |events: &[crate::promotion::TelemetryPromotionEvent]| {
            let row = crate::promotion::TelemetryPromotionRow {
                provenance: IngestProvenance::Observation,
                attributes: &empty,
                resource_attributes: &empty,
                events,
                http_request_body: None,
                http_request_headers: None,
                http_response_body: None,
                http_response_headers: None,
            };
            (
                crate::promotion::extract_telemetry_promoted_value(&row, ev_col).unwrap(),
                crate::promotion::extract_telemetry_promoted_value(&row, attr_col).unwrap(),
            )
        };

        // Row 1: index=0 body "A", index=1 omitted -> MUST promote "A"!
        let case1 = vec![
            crate::promotion::TelemetryPromotionEvent {
                name: canonical_events::MESSAGING_MESSAGE.to_string(),
                attributes: HashMap::from([
                    ("messaging.message.index".to_string(), "0".to_string()),
                    ("messaging.message.body".to_string(), "A".to_string()),
                ]),
            },
            crate::promotion::TelemetryPromotionEvent {
                name: canonical_events::MESSAGING_MESSAGE.to_string(),
                attributes: HashMap::from([
                    ("messaging.message.index".to_string(), "1".to_string()),
                    (
                        status_keys::PAYLOAD_OMITTED_REASON.to_string(),
                        "policy".to_string(),
                    ),
                ]),
            },
        ];
        assert_eq!(eval(&case1), (Some("A".to_string()), Some("A".to_string())));

        // Row 2: index=0 metadata-only (no omission reason), index=1 body "B" -> MUST promote NULL!
        let case2 = vec![
            crate::promotion::TelemetryPromotionEvent {
                name: canonical_events::MESSAGING_MESSAGE.to_string(),
                attributes: HashMap::from([(
                    "messaging.message.index".to_string(),
                    "0".to_string(),
                )]),
            },
            crate::promotion::TelemetryPromotionEvent {
                name: canonical_events::MESSAGING_MESSAGE.to_string(),
                attributes: HashMap::from([
                    ("messaging.message.index".to_string(), "1".to_string()),
                    ("messaging.message.body".to_string(), "B".to_string()),
                ]),
            },
        ];
        assert_eq!(eval(&case2), (None, None));

        // Row 3: index=0 omitted, index=1 body "B" -> MUST promote NULL!
        let case3 = vec![
            crate::promotion::TelemetryPromotionEvent {
                name: canonical_events::MESSAGING_MESSAGE.to_string(),
                attributes: HashMap::from([
                    ("messaging.message.index".to_string(), "0".to_string()),
                    (
                        status_keys::PAYLOAD_OMITTED_REASON.to_string(),
                        "policy".to_string(),
                    ),
                    ("messaging.message.body".to_string(), "A".to_string()),
                ]),
            },
            crate::promotion::TelemetryPromotionEvent {
                name: canonical_events::MESSAGING_MESSAGE.to_string(),
                attributes: HashMap::from([
                    ("messaging.message.index".to_string(), "1".to_string()),
                    ("messaging.message.body".to_string(), "B".to_string()),
                ]),
            },
        ];
        assert_eq!(eval(&case3), (None, None));
    }

    /// Codex R5 P1-22 (+ P1-18 direct request-side omission): Custom `diagnostic` Event promotion
    /// sourcing `http.request.body` (and Resource promotion sourcing `http.request.body`) MUST
    /// obey canonical `http.request` Event omission!
    #[test]
    fn codex_r5_p1_22_custom_diagnostic_event_promotion_obeys_canonical_omission() {
        let yaml = r#"
specVersion: softprobe.promotion.v1
target:
  kind: telemetry_columns
  tables: [traces]
columns:
  - name: diag_req_body
    type: string
    nullable: true
    source:
      from: event_attribute
      event_name: diagnostic
      key: http.request.body
  - name: res_req_body
    type: string
    nullable: true
    source:
      from: resource_attribute
      key: http.request.body
"#;
        let crate::promotion::PromotionManifest::TelemetryColumns(manifest) =
            crate::promotion::parse_promotion_manifest(yaml).expect("parse")
        else {
            panic!();
        };
        let diag_col = &manifest.columns[0];
        let res_col = &manifest.columns[1];
        let empty = HashMap::new();
        let res_attrs = HashMap::from([(
            "http.request.body".to_string(),
            "RESOURCE_REQ_SENTINEL".to_string(),
        )]);

        let omitted_req_events = vec![
            crate::promotion::TelemetryPromotionEvent {
                name: canonical_events::HTTP_REQUEST.to_string(),
                attributes: HashMap::from([(
                    status_keys::PAYLOAD_OMITTED_REASON.to_string(),
                    "policy_suppressed".to_string(),
                )]),
            },
            crate::promotion::TelemetryPromotionEvent {
                name: "diagnostic".to_string(),
                attributes: HashMap::from([(
                    "http.request.body".to_string(),
                    "DIAG_SENTINEL".to_string(),
                )]),
            },
        ];
        let row_omitted = crate::promotion::TelemetryPromotionRow {
            provenance: IngestProvenance::Observation,
            attributes: &empty,
            resource_attributes: &res_attrs,
            events: &omitted_req_events,
            http_request_body: None,
            http_request_headers: None,
            http_response_body: None,
            http_response_headers: None,
        };
        assert_eq!(
            crate::promotion::extract_telemetry_promoted_value(&row_omitted, diag_col).unwrap(),
            None,
            "custom diagnostic Event promotion MUST return NULL when canonical http.request is omitted"
        );
        assert_eq!(
            crate::promotion::extract_telemetry_promoted_value(&row_omitted, res_col).unwrap(),
            None,
            "ResourceAttribute http.request.body promotion MUST return NULL when canonical http.request is omitted"
        );

        // Independent response omission MUST NOT block unsuppressed request-side promotion!
        let only_resp_omitted = vec![
            crate::promotion::TelemetryPromotionEvent {
                name: canonical_events::HTTP_RESPONSE.to_string(),
                attributes: HashMap::from([(
                    status_keys::PAYLOAD_OMITTED_REASON.to_string(),
                    "policy_suppressed".to_string(),
                )]),
            },
            crate::promotion::TelemetryPromotionEvent {
                name: "diagnostic".to_string(),
                attributes: HashMap::from([(
                    "http.request.body".to_string(),
                    "DIAG_OK".to_string(),
                )]),
            },
        ];
        let row_resp_only = crate::promotion::TelemetryPromotionRow {
            provenance: IngestProvenance::Observation,
            attributes: &empty,
            resource_attributes: &res_attrs,
            events: &only_resp_omitted,
            http_request_body: None,
            http_request_headers: None,
            http_response_body: None,
            http_response_headers: None,
        };
        assert_eq!(
            crate::promotion::extract_telemetry_promoted_value(&row_resp_only, diag_col).unwrap(),
            Some("DIAG_OK".to_string())
        );
        assert_eq!(
            crate::promotion::extract_telemetry_promoted_value(&row_resp_only, res_col).unwrap(),
            Some("RESOURCE_REQ_SENTINEL".to_string())
        );
    }

    /// Codex R6 P0-07: RPC-only Event omission (`rpc.request` / `rpc.response` carrying
    /// `payload.omitted_reason`) MUST block dedicated Target aliases (`sp_target_req`,
    /// `sp_target_resp`, etc.) across ALL 16 combinations (`{Request, Response} × {Summary, Full}
    /// × {=, !=, =~, !~}`) in mixed `OR` TraceQL selectors — while preserving independent
    /// HTTP-only (`resource.http.request.body` / `resource.http.response.body`) AND RPC-only
    /// (`resource.rpc.request.body`) visibility!
    #[test]
    fn codex_r6_p0_07_rpc_only_omission_blocks_dedicated_targets_but_keeps_http_body() {
        let conn = Connection::open_in_memory().expect("duckdb");
        conn.execute_batch(crate::sql::schema::TRACES_DDL)
            .expect("traces ddl");
        let base_ts = 1_764_792_000i64;

        let make_row = |id_suffix: &str, ts_offset: i64| {
            let mut s = span_at(&format!("ses-r6-{id_suffix}"), base_ts + ts_offset);
            s.trace_id = format!("0000000000000000000000000060000{id_suffix}");
            s.span_id = format!("000000000060000{id_suffix}");
            s.resource_attributes
                .insert("sp_target_req".into(), "X".into());
            s.resource_attributes
                .insert("sp_target_resp".into(), "Y".into());
            s.resource_attributes
                .insert("http.request.body".into(), "HTTP_X".into());
            s.resource_attributes
                .insert("http.response.body".into(), "HTTP_Y".into());
            s.resource_attributes
                .insert("rpc.request.body".into(), "RPC_X".into());
            s.resource_attributes
                .insert("rpc.response.body".into(), "RPC_Y".into());
            s
        };

        // Row 1: RPC-only omission (`rpc.request` + `rpc.response` omitted; NO HTTP omission)
        let mut r1 = make_row("1", 0);
        r1.events.push(SpanEvent {
            name: canonical_events::RPC_REQUEST.into(),
            timestamp: r1.timestamp,
            attributes: HashMap::from([(
                status_keys::PAYLOAD_OMITTED_REASON.into(),
                "policy_suppressed".into(),
            )]),
        });
        r1.events.push(SpanEvent {
            name: canonical_events::RPC_RESPONSE.into(),
            timestamp: r1.timestamp,
            attributes: HashMap::from([(
                status_keys::PAYLOAD_OMITTED_REASON.into(),
                "policy_suppressed".into(),
            )]),
        });
        insert_span_into_duckdb(&conn, &r1);

        // Row 2: HTTP-only omission (`http.request` + `http.response` omitted; NO RPC omission)
        let mut r2 = make_row("2", 1);
        r2.events.push(SpanEvent {
            name: canonical_events::HTTP_REQUEST.into(),
            timestamp: r2.timestamp,
            attributes: HashMap::from([(
                status_keys::PAYLOAD_OMITTED_REASON.into(),
                "policy_suppressed".into(),
            )]),
        });
        r2.events.push(SpanEvent {
            name: canonical_events::HTTP_RESPONSE.into(),
            timestamp: r2.timestamp,
            attributes: HashMap::from([(
                status_keys::PAYLOAD_OMITTED_REASON.into(),
                "policy_suppressed".into(),
            )]),
        });
        insert_span_into_duckdb(&conn, &r2);

        // Row 3: Global suppression (`payload.capture = "policy_suppressed"`)
        let mut r3 = make_row("3", 2);
        r3.attributes.insert(
            status_keys::PAYLOAD_CAPTURE.into(),
            status_keys::CAPTURE_POLICY_SUPPRESSED.into(),
        );
        insert_span_into_duckdb(&conn, &r3);

        // Row 4: Unsuppressed visible control
        let r4 = make_row("4", 3);
        insert_span_into_duckdb(&conn, &r4);

        conn.execute_batch(
            "UPDATE traces SET instrumentation_scope = JSON '{\"name\":\"otel-rust\"}'::VARIANT;",
        )
        .expect("set scope");

        let start_ns = Some((base_ts - 60) * 1_000_000_000);
        let end_ns = Some((base_ts + 60) * 1_000_000_000);
        let run_query = |q: &str| -> Vec<String> {
            let sel = parse_traceql(q).expect("parse");
            let sql = trace_scan_sql(
                TraceScanParams {
                    tags: &BTreeMap::new(),
                    selector: Some(&sel),
                    min_duration_ns: None,
                    max_duration_ns: None,
                    start_ns,
                    end_ns,
                    limit: 20,
                },
                None,
            )
            .expect("compile");
            let mut stmt = conn
                .prepare(&format!(
                    "SELECT span_id FROM ({}) sub WHERE sql_matched_filter = TRUE ORDER BY span_id",
                    sql.as_str()
                ))
                .expect("prepare");
            stmt.query_map([], |r| r.get(0))
                .expect("query")
                .map(|r| r.unwrap())
                .collect()
        };

        // 1) All 16/16 dedicated Target cases (Request & Response × Summary & Full × =, !=, =~, !~):
        //    ONLY Row 4 (unsuppressed control) may match!
        for (target_key, body_key, val) in [
            ("sp_target_req", "http.request.body", "X"),
            ("sp_target_resp", "http.response.body", "Y"),
        ] {
            for op_expr in [
                format!(r#"resource.{target_key} = "{val}""#),
                format!(r#"resource.{target_key} != "OTHER""#),
                format!(r#"resource.{target_key} =~ "^{val}$""#),
                format!(r#"resource.{target_key} !~ "OTHER""#),
            ] {
                let summary_q = format!(r#"{{ {op_expr} || span.{body_key} = "absent" }}"#);
                let full_q = format!(
                    r#"{{ ({op_expr} || span.{body_key} = "absent") && instrumentation.name = "otel-rust" }}"#
                );
                for q in [&summary_q, &full_q] {
                    assert_eq!(
                        run_query(q),
                        vec!["0000000000600004".to_string()],
                        "RPC-only omitted Target MUST NOT match {q}"
                    );
                }
            }
        }

        // 2) All 16/16 independent HTTP Resource control probes: Row 1 (RPC-only omitted) AND
        //    Row 4 (unsuppressed) BOTH match, proving HTTP stays visible when only RPC is omitted!
        for (http_key, val) in [
            ("http.request.body", "HTTP_X"),
            ("http.response.body", "HTTP_Y"),
        ] {
            for op_expr in [
                format!(r#"resource.{http_key} = "{val}""#),
                format!(r#"resource.{http_key} != "OTHER""#),
                format!(r#"resource.{http_key} =~ "^{val}$""#),
                format!(r#"resource.{http_key} !~ "OTHER""#),
            ] {
                let summary_q = format!(r#"{{ {op_expr} || span.{http_key} = "absent" }}"#);
                let full_q = format!(
                    r#"{{ ({op_expr} || span.{http_key} = "absent") && instrumentation.name = "otel-rust" }}"#
                );
                for q in [&summary_q, &full_q] {
                    assert_eq!(
                        run_query(q),
                        vec![
                            "0000000000600001".to_string(),
                            "0000000000600004".to_string(),
                        ],
                        "HTTP Resource body MUST stay visible when only RPC is omitted for {q}"
                    );
                }
            }
        }

        // 3) Independent RPC body control: Row 2 (HTTP-only omitted) AND Row 4 BOTH match!
        assert_eq!(
            run_query(
                r#"{ resource.rpc.request.body = "RPC_X" || span.http.request.body = "absent" }"#
            ),
            vec![
                "0000000000600002".to_string(),
                "0000000000600004".to_string(),
            ],
            "RPC body MUST stay visible when only HTTP is omitted"
        );
    }

    /// Codex R6 P1-20: Strict `index == 0` selection for indexed MQ batches — sparse batches with
    /// `messaging.batch.message_count = "2"` and only `messaging.message.index = "1"` MUST promote
    /// `NULL` (never index 1!), while out-of-order `[index=1, index=0]` promotes index 0 and
    /// unindexed single-message Branch 0 keeps working!
    #[test]
    fn codex_r6_p1_20_sparse_mq_batch_missing_index_0_promotes_null() {
        let yaml = r#"
specVersion: softprobe.promotion.v1
target:
  kind: telemetry_columns
  tables: [traces]
columns:
  - name: mq_ev_body
    type: string
    nullable: true
    source:
      from: event_attribute
      event_name: messaging.message
      key: messaging.message.body
  - name: mq_attr_body
    type: string
    nullable: true
    source:
      from: attribute
      key: messaging.message.body
"#;
        let crate::promotion::PromotionManifest::TelemetryColumns(manifest) =
            crate::promotion::parse_promotion_manifest(yaml).expect("parse")
        else {
            panic!();
        };
        let ev_col = &manifest.columns[0];
        let attr_col = &manifest.columns[1];
        let empty = HashMap::new();
        let eval = |attrs: &HashMap<String, String>,
                    events: &[crate::promotion::TelemetryPromotionEvent]| {
            let row = crate::promotion::TelemetryPromotionRow {
                provenance: IngestProvenance::Observation,
                attributes: attrs,
                resource_attributes: &empty,
                events,
                http_request_body: None,
                http_request_headers: None,
                http_response_body: None,
                http_response_headers: None,
            };
            (
                crate::promotion::extract_telemetry_promoted_value(&row, ev_col).unwrap(),
                crate::promotion::extract_telemetry_promoted_value(&row, attr_col).unwrap(),
            )
        };

        // Row 4 of Codex table: Sparse indexed batch (`total=2`, ONLY `index=1, body="B"`) -> NULL!
        let batch_attrs = HashMap::from([(
            canonical_events::MESSAGING_BATCH_MESSAGE_COUNT.to_string(),
            "2".to_string(),
        )]);
        let sparse_only_idx1 = vec![crate::promotion::TelemetryPromotionEvent {
            name: canonical_events::MESSAGING_MESSAGE.to_string(),
            attributes: HashMap::from([
                (
                    canonical_events::MESSAGING_MESSAGE_INDEX.to_string(),
                    "1".to_string(),
                ),
                (
                    canonical_events::MESSAGING_MESSAGE_BODY.to_string(),
                    "B".to_string(),
                ),
            ]),
        }];
        assert_eq!(
            eval(&batch_attrs, &sparse_only_idx1),
            (None, None),
            "sparse batch missing index 0 MUST promote NULL across both EventAttribute and Attribute"
        );
        // Even without explicit batch count, a lone Event carrying `messaging.message.index = "1"` is indexed!
        assert_eq!(eval(&empty, &sparse_only_idx1), (None, None));

        // Out-of-order `[index=1 "B", index=0 "A"]` explicitly selects index 0 ("A")!
        let out_of_order = vec![
            crate::promotion::TelemetryPromotionEvent {
                name: canonical_events::MESSAGING_MESSAGE.to_string(),
                attributes: HashMap::from([
                    (
                        canonical_events::MESSAGING_MESSAGE_INDEX.to_string(),
                        "1".to_string(),
                    ),
                    (
                        canonical_events::MESSAGING_MESSAGE_BODY.to_string(),
                        "B".to_string(),
                    ),
                ]),
            },
            crate::promotion::TelemetryPromotionEvent {
                name: canonical_events::MESSAGING_MESSAGE.to_string(),
                attributes: HashMap::from([
                    (
                        canonical_events::MESSAGING_MESSAGE_INDEX.to_string(),
                        "0".to_string(),
                    ),
                    (
                        canonical_events::MESSAGING_MESSAGE_BODY.to_string(),
                        "A".to_string(),
                    ),
                ]),
            },
        ];
        assert_eq!(
            eval(&batch_attrs, &out_of_order),
            (Some("A".to_string()), Some("A".to_string()))
        );

        // Legitimate unindexed single-message Event (Branch 0) promotes its body normally!
        let single_unindexed = vec![crate::promotion::TelemetryPromotionEvent {
            name: canonical_events::MESSAGING_MESSAGE.to_string(),
            attributes: HashMap::from([(
                canonical_events::MESSAGING_MESSAGE_BODY.to_string(),
                "SINGLE".to_string(),
            )]),
        }];
        assert_eq!(
            eval(&empty, &single_unindexed),
            (Some("SINGLE".to_string()), Some("SINGLE".to_string()))
        );
    }

    /// Codex R6 P1-22: Cross-protocol custom promotion `event_name: messaging.message,
    /// key: http.request.body` MUST obey canonical `http.request` omission (returning `NULL`),
    /// while canonical MQ body promotion on the same span remains intact!
    #[test]
    fn codex_r6_p1_22_mq_event_cross_protocol_payload_key_obeys_canonical_omission() {
        let yaml = r#"
specVersion: softprobe.promotion.v1
target:
  kind: telemetry_columns
  tables: [traces]
columns:
  - name: mq_cross_http_req
    type: string
    nullable: true
    source:
      from: event_attribute
      event_name: messaging.message
      key: http.request.body
  - name: mq_native_body
    type: string
    nullable: true
    source:
      from: event_attribute
      event_name: messaging.message
      key: messaging.message.body
"#;
        let crate::promotion::PromotionManifest::TelemetryColumns(manifest) =
            crate::promotion::parse_promotion_manifest(yaml).expect("parse")
        else {
            panic!();
        };
        let cross_col = &manifest.columns[0];
        let mq_col = &manifest.columns[1];
        let empty = HashMap::new();
        let events = vec![
            crate::promotion::TelemetryPromotionEvent {
                name: canonical_events::HTTP_REQUEST.to_string(),
                attributes: HashMap::from([(
                    status_keys::PAYLOAD_OMITTED_REASON.to_string(),
                    "policy_suppressed".to_string(),
                )]),
            },
            crate::promotion::TelemetryPromotionEvent {
                name: canonical_events::MESSAGING_MESSAGE.to_string(),
                attributes: HashMap::from([
                    (
                        canonical_events::MESSAGING_MESSAGE_INDEX.to_string(),
                        "0".to_string(),
                    ),
                    (
                        "http.request.body".to_string(),
                        "OMITTED_HTTP_VALUE".to_string(),
                    ),
                    (
                        canonical_events::MESSAGING_MESSAGE_BODY.to_string(),
                        "VISIBLE_MQ_0".to_string(),
                    ),
                ]),
            },
        ];
        let row = crate::promotion::TelemetryPromotionRow {
            provenance: IngestProvenance::Observation,
            attributes: &empty,
            resource_attributes: &empty,
            events: &events,
            http_request_body: None,
            http_request_headers: None,
            http_response_body: None,
            http_response_headers: None,
        };
        assert_eq!(
            crate::promotion::extract_telemetry_promoted_value(&row, cross_col).unwrap(),
            None,
            "cross-protocol `messaging.message` -> `http.request.body` MUST obey canonical http.request omission"
        );
        assert_eq!(
            crate::promotion::extract_telemetry_promoted_value(&row, mq_col).unwrap(),
            Some("VISIBLE_MQ_0".to_string()),
            "canonical MQ body promotion on the same span MUST remain intact"
        );
    }

    /// Codex R6 P2-05: Caller-supplied `__softprobe.omitted.*` keys inside nested Event, Scope,
    /// and Link attribute bags MUST be centrally removed across ALL observation detail mappers.
    #[test]
    fn codex_r6_p2_05_caller_supplied_internal_omission_keys_stripped_from_nested_bags() {
        let cols = vec![
            "trace_id".to_string(),
            "span_id".to_string(),
            "name".to_string(),
            "start_time".to_string(),
            "attributes".to_string(),
            "resource_attributes".to_string(),
            "instrumentation_scope".to_string(),
            "links".to_string(),
            "events".to_string(),
        ];
        let row = vec![
            Value::String("00000000000000000000000000650001".to_string()),
            Value::String("0000000000650001".to_string()),
            Value::String("GET /spoof-nested".to_string()),
            Value::String("2026-12-20T12:00:00Z".to_string()),
            serde_json::json!({
                "keep.span": "ok",
                "__softprobe.omitted.http_req_body": "true",
                "__softprobe.instrumentation_scope": serde_json::json!({
                    "name": "spoof-scope",
                    "attributes": [
                        { "key": "__softprobe.omitted.rpc_req_body", "value": { "stringValue": "true" } },
                        { "key": "scope.keep", "value": { "stringValue": "yes" } }
                    ]
                }).to_string(),
                "__softprobe.links": serde_json::json!([{
                    "traceId": "00000000000000000000000000650002",
                    "spanId": "0000000000650002",
                    "attributes": {
                        "__softprobe.omitted.db_body": "true",
                        "link.keep": "yes"
                    }
                }]).to_string()
            }),
            serde_json::json!({
                "service.name": "spoof-svc",
                "__softprobe.omitted.mq_body": "true"
            }),
            serde_json::json!({
                "name": "spoof-scope-col",
                "attributes": {
                    "__softprobe.omitted.http_resp_body": "true",
                    "scope.col.keep": "yes"
                }
            }),
            serde_json::json!([{
                "traceId": "00000000000000000000000000650003",
                "spanId": "0000000000650003",
                "attributes": [
                    { "key": "__softprobe.omitted.rpc_resp_body", "value": { "stringValue": "true" } },
                    { "key": "link.col.keep", "value": { "stringValue": "yes" } }
                ]
            }]),
            serde_json::json!([{
                "name": "diagnostic",
                "attributes": {
                    "__softprobe.omitted.http_req_body": "true",
                    "diag.keep": "yes"
                }
            }]),
        ];

        // 1) `/v1/traces/{id}` & `/v1/sessions/{id}` mapper (`map_span_detail`)
        let detail = crate::api::traces::map_span_detail(&cols, &row).expect("detail");
        let detail_json = serde_json::to_string(&detail).unwrap();
        assert!(
            !detail_json.contains("__softprobe.omitted"),
            "map_span_detail leaked __softprobe.omitted.*: {detail_json}"
        );
        assert!(detail_json.contains("diag.keep"));
        assert!(detail_json.contains("scope.keep"));
        assert!(detail_json.contains("link.keep"));

        // 2) Generic `rows_to_objects` mapper
        let objs = crate::api::mapping::rows_to_objects(&cols, &[row]);
        let obj_json = serde_json::to_string(&objs[0]).unwrap();
        assert!(
            !obj_json.contains("__softprobe.omitted"),
            "rows_to_objects leaked __softprobe.omitted.*: {obj_json}"
        );
        assert!(obj_json.contains("diag.keep"));
        assert!(obj_json.contains("scope.col.keep"));
        assert!(obj_json.contains("link.col.keep"));
    }

    /// Codex R7 P1-20: Strict `index == 0` selection applies to ALL `event_name == messaging.message`
    /// promotion sources — body, metadata (`messaging.message.id`, `messaging.message.index`),
    /// cross-protocol payload keys (NO fallback from index 0 to index 1), AuthorizedRecording, AND
    /// business table promotions!
    #[test]
    fn codex_r7_p1_20_sparse_mq_batch_blocks_metadata_and_cross_message_fallback() {
        let yaml = r#"
specVersion: softprobe.promotion.v1
target:
  kind: telemetry_columns
  tables: [traces]
columns:
  - name: mq_body
    type: string
    nullable: true
    source:
      from: event_attribute
      event_name: messaging.message
      key: messaging.message.body
  - name: mq_id
    type: string
    nullable: true
    source:
      from: event_attribute
      event_name: messaging.message
      key: messaging.message.id
  - name: mq_index
    type: string
    nullable: true
    source:
      from: event_attribute
      event_name: messaging.message
      key: messaging.message.index
  - name: mq_cross_http
    type: string
    nullable: true
    source:
      from: event_attribute
      event_name: messaging.message
      key: http.request.body
"#;
        let crate::promotion::PromotionManifest::TelemetryColumns(manifest) =
            crate::promotion::parse_promotion_manifest(yaml).expect("parse")
        else {
            panic!();
        };
        let empty = HashMap::new();
        let batch_attrs = HashMap::from([(
            canonical_events::MESSAGING_BATCH_MESSAGE_COUNT.to_string(),
            "2".to_string(),
        )]);

        // 1) Sparse batch (`total=2`, ONLY `index=1`): body, id, index, cross-protocol ALL -> None
        //    across BOTH Observation AND AuthorizedRecording!
        let sparse_events = vec![crate::promotion::TelemetryPromotionEvent {
            name: canonical_events::MESSAGING_MESSAGE.to_string(),
            attributes: HashMap::from([
                (
                    canonical_events::MESSAGING_MESSAGE_INDEX.to_string(),
                    "1".to_string(),
                ),
                ("messaging.message.id".to_string(), "ID_B".to_string()),
                (
                    canonical_events::MESSAGING_MESSAGE_BODY.to_string(),
                    "B".to_string(),
                ),
                ("http.request.body".to_string(), "CROSS_B".to_string()),
            ]),
        }];
        for prov in [
            IngestProvenance::Observation,
            IngestProvenance::AuthorizedRecording,
        ] {
            let row = crate::promotion::TelemetryPromotionRow {
                provenance: prov,
                attributes: &batch_attrs,
                resource_attributes: &empty,
                events: &sparse_events,
                http_request_body: None,
                http_request_headers: None,
                http_response_body: None,
                http_response_headers: None,
            };
            for col in &manifest.columns {
                assert_eq!(
                    crate::promotion::extract_telemetry_promoted_value(&row, col).unwrap(),
                    None,
                    "sparse batch missing index 0 MUST return NULL for {} ({prov:?})",
                    col.name
                );
            }
        }

        // 2) Cross-message fallback: index 0 lacks `http.request.body`, index 1 has `"B"` ->
        //    `mq_cross_http` MUST return `None`, while `mq_id` returns `Some("ID_A")` and `mq_index` returns `Some("0")`!
        let cross_events = vec![
            crate::promotion::TelemetryPromotionEvent {
                name: canonical_events::MESSAGING_MESSAGE.to_string(),
                attributes: HashMap::from([
                    (
                        canonical_events::MESSAGING_MESSAGE_INDEX.to_string(),
                        "0".to_string(),
                    ),
                    ("messaging.message.id".to_string(), "ID_A".to_string()),
                ]),
            },
            crate::promotion::TelemetryPromotionEvent {
                name: canonical_events::MESSAGING_MESSAGE.to_string(),
                attributes: HashMap::from([
                    (
                        canonical_events::MESSAGING_MESSAGE_INDEX.to_string(),
                        "1".to_string(),
                    ),
                    ("messaging.message.id".to_string(), "ID_B".to_string()),
                    ("http.request.body".to_string(), "B".to_string()),
                ]),
            },
        ];
        let row_cross = crate::promotion::TelemetryPromotionRow {
            provenance: IngestProvenance::Observation,
            attributes: &batch_attrs,
            resource_attributes: &empty,
            events: &cross_events,
            http_request_body: None,
            http_request_headers: None,
            http_response_body: None,
            http_response_headers: None,
        };
        assert_eq!(
            crate::promotion::extract_telemetry_promoted_value(&row_cross, &manifest.columns[1])
                .unwrap(),
            Some("ID_A".to_string())
        );
        assert_eq!(
            crate::promotion::extract_telemetry_promoted_value(&row_cross, &manifest.columns[2])
                .unwrap(),
            Some("0".to_string())
        );
        assert_eq!(
            crate::promotion::extract_telemetry_promoted_value(&row_cross, &manifest.columns[3])
                .unwrap(),
            None,
            "index 0 missing http.request.body MUST NOT fall back to index 1"
        );

        // 3) Out-of-order `[index=1 ID_B, index=0 ID_A]` explicitly selects index 0 (`ID_A`)!
        let reordered = vec![cross_events[1].clone(), cross_events[0].clone()];
        let row_reordered = crate::promotion::TelemetryPromotionRow {
            provenance: IngestProvenance::Observation,
            attributes: &batch_attrs,
            resource_attributes: &empty,
            events: &reordered,
            http_request_body: None,
            http_request_headers: None,
            http_response_body: None,
            http_response_headers: None,
        };
        assert_eq!(
            crate::promotion::extract_telemetry_promoted_value(
                &row_reordered,
                &manifest.columns[1]
            )
            .unwrap(),
            Some("ID_A".to_string())
        );

        // 4) Unindexed single-message Event (Branch 0) keeps promoting metadata cleanly!
        let single_unindexed = vec![crate::promotion::TelemetryPromotionEvent {
            name: canonical_events::MESSAGING_MESSAGE.to_string(),
            attributes: HashMap::from([(
                "messaging.message.id".to_string(),
                "ID_SINGLE".to_string(),
            )]),
        }];
        let row_single = crate::promotion::TelemetryPromotionRow {
            provenance: IngestProvenance::Observation,
            attributes: &empty,
            resource_attributes: &empty,
            events: &single_unindexed,
            http_request_body: None,
            http_request_headers: None,
            http_response_body: None,
            http_response_headers: None,
        };
        assert_eq!(
            crate::promotion::extract_telemetry_promoted_value(&row_single, &manifest.columns[1])
                .unwrap(),
            Some("ID_SINGLE".to_string())
        );
    }

    /// Codex R7 P1-23: Exhaustive DuckDB SQL parity test for missing `status_code` / `status` /
    /// `kind` / custom numeric status `"500"` — pure selectors and mixed `|| span.http.request.body
    /// = "absent"` selectors produce 100% identical matched Span sets!
    #[test]
    fn codex_r7_p1_23_sql_missing_status_and_kind_match_stage3_rust_parity() {
        let conn = Connection::open_in_memory().expect("duckdb");
        conn.execute_batch(crate::sql::schema::TRACES_DDL)
            .expect("traces ddl");
        let base_ts = 1_764_794_000i64;
        let trace_id = "00000000000000000000000000730001";

        // Span A: status_code = "OK", span_kind = "SERVER"
        let mut span_a = span_at("ses-r7-p123", base_ts);
        span_a.trace_id = trace_id.to_string();
        span_a.span_id = "0000000000730001".to_string();
        span_a.status_code = Some("OK".to_string());
        span_a.span_kind = Some("SERVER".to_string());
        insert_span_into_duckdb(&conn, &span_a);

        // Span B: missing status_code (NULL) AND missing span_kind (NULL)
        let mut span_b = span_at("ses-r7-p123", base_ts + 1);
        span_b.trace_id = trace_id.to_string();
        span_b.span_id = "0000000000730002".to_string();
        span_b.status_code = None;
        span_b.span_kind = None;
        insert_span_into_duckdb(&conn, &span_b);

        // Span C: custom numeric status_code = "500" (tests `ELSE CAST(actual AS VARCHAR)`)
        let mut span_c = span_at("ses-r7-p123", base_ts + 2);
        span_c.trace_id = trace_id.to_string();
        span_c.span_id = "0000000000730003".to_string();
        span_c.status_code = Some("500".to_string());
        span_c.span_kind = Some("CLIENT".to_string());
        insert_span_into_duckdb(&conn, &span_c);

        let start_ns = Some((base_ts - 60) * 1_000_000_000);
        let end_ns = Some((base_ts + 60) * 1_000_000_000);
        let run_sql = |q: &str| -> Vec<String> {
            let sel = parse_traceql(q).expect("parse");
            let sql = trace_scan_sql(
                TraceScanParams {
                    tags: &BTreeMap::new(),
                    selector: Some(&sel),
                    min_duration_ns: None,
                    max_duration_ns: None,
                    start_ns,
                    end_ns,
                    limit: 20,
                },
                None,
            )
            .expect("compile");
            let mut stmt = conn
                .prepare(&format!(
                    "SELECT span_id FROM ({}) sub WHERE sql_matched_filter = TRUE ORDER BY span_id",
                    sql.as_str()
                ))
                .expect("prepare");
            stmt.query_map([], |r| r.get(0))
                .expect("query")
                .map(|r| r.unwrap())
                .collect()
        };

        let a = "0000000000730001".to_string();
        let b = "0000000000730002".to_string();
        let c = "0000000000730003".to_string();

        for (base_q, expected) in [
            (r#"span.status_code !~ "^$""#, vec![a.clone(), c.clone()]),
            (r#"status !~ "^$""#, vec![a.clone(), c.clone()]),
            (
                r#"span.status_code !~ "error""#,
                vec![a.clone(), b.clone(), c.clone()],
            ),
            (r#"span.status_code != "OK""#, vec![c.clone()]),
            (r#"span.status_code != "ERROR""#, vec![a.clone(), c.clone()]),
            (r#"span.status_code =~ "^$""#, vec![]),
            (r#"kind !~ "^$""#, vec![a.clone(), c.clone()]),
            (r#"kind !~ "client""#, vec![a.clone(), b.clone()]),
            (r#"kind != "server""#, vec![c.clone()]),
        ] {
            let pure = format!("{{ {base_q} }}");
            let mixed = format!(r#"{{ {base_q} || span.http.request.body = "absent" }}"#);
            assert_eq!(run_sql(&pure), expected, "pure SQL mismatch for {pure}");
            assert_eq!(run_sql(&mixed), expected, "mixed SQL mismatch for {mixed}");
        }
    }

    /// Codex R8 P1-20 + P2-07: Unindexed multi-message MQ batches (Branch B, missing or
    /// contradictory counts, both arrival orders) and duplicate `index=0` anomalies MUST promote
    /// `NULL` across BOTH `extract_telemetry_promoted_value` AND `extract_business_promoted_row`,
    /// while compliant unindexed single-message Branch 0 and unique explicit `index=0` batches work!
    #[test]
    fn codex_r8_p1_20_p2_07_unindexed_multi_mq_batch_and_business_promotion() {
        let telemetry_yaml = r#"
specVersion: softprobe.promotion.v1
target:
  kind: telemetry_columns
  tables: [traces]
columns:
  - name: mq_body
    type: string
    nullable: true
    source:
      from: event_attribute
      event_name: messaging.message
      key: messaging.message.body
  - name: mq_id
    type: string
    nullable: true
    source:
      from: event_attribute
      event_name: messaging.message
      key: messaging.message.id
  - name: mq_index
    type: string
    nullable: true
    source:
      from: event_attribute
      event_name: messaging.message
      key: messaging.message.index
"#;
        let business_yaml = r#"
specVersion: softprobe.promotion.v1
target:
  kind: business_table
  table: mq_orders
  version: 1
rowSelector:
  attribute:
    key: sp.workflow
    equals: mq
columns:
  - name: mq_body
    type: string
    nullable: true
    source:
      from: event_attribute
      event_name: messaging.message
      key: messaging.message.body
  - name: mq_id
    type: string
    nullable: true
    source:
      from: event_attribute
      event_name: messaging.message
      key: messaging.message.id
  - name: mq_index
    type: string
    nullable: true
    source:
      from: event_attribute
      event_name: messaging.message
      key: messaging.message.index
"#;
        let crate::promotion::PromotionManifest::TelemetryColumns(t_manifest) =
            crate::promotion::parse_promotion_manifest(telemetry_yaml).expect("telemetry parse")
        else {
            panic!();
        };
        let crate::promotion::PromotionManifest::BusinessTable(b_manifest) =
            crate::promotion::parse_promotion_manifest(business_yaml).expect("business parse")
        else {
            panic!();
        };

        let empty = HashMap::new();
        let eval_both = |extra_attrs: &[(&str, &str)],
                         events: &[crate::promotion::TelemetryPromotionEvent]|
         -> ([Option<String>; 3], [Option<String>; 3]) {
            let mut attrs = HashMap::from([("sp.workflow".to_string(), "mq".to_string())]);
            for &(k, v) in extra_attrs {
                attrs.insert(k.to_string(), v.to_string());
            }
            let t_row = crate::promotion::TelemetryPromotionRow {
                provenance: IngestProvenance::Observation,
                attributes: &attrs,
                resource_attributes: &empty,
                events,
                http_request_body: None,
                http_request_headers: None,
                http_response_body: None,
                http_response_headers: None,
            };
            let t_vals = [
                crate::promotion::extract_telemetry_promoted_value(&t_row, &t_manifest.columns[0])
                    .unwrap(),
                crate::promotion::extract_telemetry_promoted_value(&t_row, &t_manifest.columns[1])
                    .unwrap(),
                crate::promotion::extract_telemetry_promoted_value(&t_row, &t_manifest.columns[2])
                    .unwrap(),
            ];
            let b_input = crate::promotion::BusinessPromotionInput {
                session_id: "ses-r8-mq",
                trace_id: "00000000000000000000000000800001",
                span_id: "0000000000800001",
                event_name: None,
                event_timestamp: None,
                service_name: Some("mq-svc"),
                source_signal: "traces",
                source_timestamp: "2026-12-20T12:00:00Z",
                attributes: &attrs,
                events,
                http_request_body: None,
                http_response_body: None,
            };
            let b_row = crate::promotion::extract_business_promoted_row(&b_manifest, &b_input)
                .expect("business extract")
                .expect("selector matched");
            let b_vals = [
                b_row.values.get("mq_body").cloned(),
                b_row.values.get("mq_id").cloned(),
                b_row.values.get("mq_index").cloned(),
            ];
            (t_vals, b_vals)
        };

        let ev_b_unindexed = crate::promotion::TelemetryPromotionEvent {
            name: canonical_events::MESSAGING_MESSAGE.to_string(),
            attributes: HashMap::from([
                ("messaging.message.id".to_string(), "ID_B".to_string()),
                (
                    canonical_events::MESSAGING_MESSAGE_BODY.to_string(),
                    "B".to_string(),
                ),
            ]),
        };
        let ev_a_unindexed = crate::promotion::TelemetryPromotionEvent {
            name: canonical_events::MESSAGING_MESSAGE.to_string(),
            attributes: HashMap::from([
                ("messaging.message.id".to_string(), "ID_A".to_string()),
                (
                    canonical_events::MESSAGING_MESSAGE_BODY.to_string(),
                    "A".to_string(),
                ),
            ]),
        };

        // 1) Branch B unindexed 2-event batch (both arrival orders, missing & contradictory count="1") -> ALL NULL!
        for events in [
            vec![ev_b_unindexed.clone(), ev_a_unindexed.clone()],
            vec![ev_a_unindexed.clone(), ev_b_unindexed.clone()],
        ] {
            for extra in [
                &[][..],
                &[(canonical_events::MESSAGING_BATCH_MESSAGE_COUNT, "1")][..],
                &[(canonical_events::MESSAGING_BATCH_MESSAGE_COUNT, "2")][..],
            ] {
                let (t_vals, b_vals) = eval_both(extra, &events);
                assert_eq!(
                    t_vals,
                    [None, None, None],
                    "telemetry unindexed multi-MQ MUST be NULL"
                );
                assert_eq!(
                    b_vals,
                    [None, None, None],
                    "business unindexed multi-MQ MUST be NULL"
                );
            }
        }

        // 2) Duplicate `index=0` anomalous batch -> ALL NULL!
        let dup_idx0 = vec![
            crate::promotion::TelemetryPromotionEvent {
                name: canonical_events::MESSAGING_MESSAGE.to_string(),
                attributes: HashMap::from([
                    (
                        canonical_events::MESSAGING_MESSAGE_INDEX.to_string(),
                        "0".to_string(),
                    ),
                    ("messaging.message.id".to_string(), "ID_0A".to_string()),
                    (
                        canonical_events::MESSAGING_MESSAGE_BODY.to_string(),
                        "0A".to_string(),
                    ),
                ]),
            },
            crate::promotion::TelemetryPromotionEvent {
                name: canonical_events::MESSAGING_MESSAGE.to_string(),
                attributes: HashMap::from([
                    (
                        canonical_events::MESSAGING_MESSAGE_INDEX.to_string(),
                        "0".to_string(),
                    ),
                    ("messaging.message.id".to_string(), "ID_0B".to_string()),
                    (
                        canonical_events::MESSAGING_MESSAGE_BODY.to_string(),
                        "0B".to_string(),
                    ),
                ]),
            },
        ];
        assert_eq!(
            eval_both(&[], &dup_idx0),
            ([None, None, None], [None, None, None])
        );

        // 3) Sparse indexed batch (`total=2, only index=1`) -> ALL NULL in BOTH telemetry & business!
        let sparse_idx1 = vec![crate::promotion::TelemetryPromotionEvent {
            name: canonical_events::MESSAGING_MESSAGE.to_string(),
            attributes: HashMap::from([
                (
                    canonical_events::MESSAGING_MESSAGE_INDEX.to_string(),
                    "1".to_string(),
                ),
                ("messaging.message.id".to_string(), "ID_1".to_string()),
                (
                    canonical_events::MESSAGING_MESSAGE_BODY.to_string(),
                    "B".to_string(),
                ),
            ]),
        }];
        assert_eq!(
            eval_both(
                &[(canonical_events::MESSAGING_BATCH_MESSAGE_COUNT, "2")],
                &sparse_idx1
            ),
            ([None, None, None], [None, None, None])
        );

        // 4) Reordered valid indexed batch `[index=1, index=0]` -> promotes index 0 in BOTH telemetry & business!
        let reordered = vec![
            sparse_idx1[0].clone(),
            crate::promotion::TelemetryPromotionEvent {
                name: canonical_events::MESSAGING_MESSAGE.to_string(),
                attributes: HashMap::from([
                    (
                        canonical_events::MESSAGING_MESSAGE_INDEX.to_string(),
                        "0".to_string(),
                    ),
                    ("messaging.message.id".to_string(), "ID_0".to_string()),
                    (
                        canonical_events::MESSAGING_MESSAGE_BODY.to_string(),
                        "A".to_string(),
                    ),
                ]),
            },
        ];
        let expected_idx0 = [
            Some("A".to_string()),
            Some("ID_0".to_string()),
            Some("0".to_string()),
        ];
        assert_eq!(
            eval_both(
                &[(canonical_events::MESSAGING_BATCH_MESSAGE_COUNT, "2")],
                &reordered
            ),
            (expected_idx0.clone(), expected_idx0)
        );

        // 5) Compliant unindexed single-message Branch 0 (absent count & count="1") -> promotes single message!
        let single_expected = [Some("A".to_string()), Some("ID_A".to_string()), None];
        for extra in [
            &[][..],
            &[(canonical_events::MESSAGING_BATCH_MESSAGE_COUNT, "1")][..],
        ] {
            assert_eq!(
                eval_both(extra, std::slice::from_ref(&ev_a_unindexed)),
                (single_expected.clone(), single_expected.clone())
            );
        }
        // Single unindexed Event with contradictory count="2" is NOT Branch 0 -> NULL!
        assert_eq!(
            eval_both(
                &[(canonical_events::MESSAGING_BATCH_MESSAGE_COUNT, "2")],
                std::slice::from_ref(&ev_a_unindexed)
            ),
            ([None, None, None], [None, None, None])
        );
    }

    /// Codex R8 P1-23: DuckDB SQL parity for mixed-case `"Error"` status attribute, conflicting
    /// non-numeric `"unknown"` status attribute, and promoted `resource.gen_ai.agent.name` alias
    /// when only `resource.agent.name` is present (pure vs mixed `|| span.http.request.body = "absent"`).
    #[test]
    fn codex_r8_p1_23_attribute_status_normalization_and_promoted_resource_alias_parity() {
        let conn = Connection::open_in_memory().expect("duckdb");
        conn.execute_batch(crate::sql::schema::TRACES_DDL)
            .expect("traces ddl");
        let base_ts = 1_764_796_000i64;
        let trace_id = "00000000000000000000000000830001";

        // Span A: physical OK + resource `agent.name = "travel-bot"`
        let mut span_a = span_at("ses-r8-p123", base_ts);
        span_a.trace_id = trace_id.to_string();
        span_a.span_id = "0000000000830001".to_string();
        span_a.status_code = Some("OK".to_string());
        span_a
            .resource_attributes
            .insert("agent.name".to_string(), "travel-bot".to_string());
        insert_span_into_duckdb(&conn, &span_a);

        // Span B: Counterexample A — missing physical status, attributes `{"status":"OK","status_code":"Error"}`
        let mut span_b = span_at("ses-r8-p123", base_ts + 1);
        span_b.trace_id = trace_id.to_string();
        span_b.span_id = "0000000000830002".to_string();
        span_b.status_code = None;
        span_b
            .attributes
            .insert("status".to_string(), "OK".to_string());
        span_b
            .attributes
            .insert("status_code".to_string(), "Error".to_string());
        insert_span_into_duckdb(&conn, &span_b);

        // Span C: Counterexample B — missing physical status, attributes `{"status":"ERROR","status_code":"unknown"}`
        let mut span_c = span_at("ses-r8-p123", base_ts + 2);
        span_c.trace_id = trace_id.to_string();
        span_c.span_id = "0000000000830003".to_string();
        span_c.status_code = None;
        span_c
            .attributes
            .insert("status".to_string(), "ERROR".to_string());
        span_c
            .attributes
            .insert("status_code".to_string(), "unknown".to_string());
        insert_span_into_duckdb(&conn, &span_c);

        let start_ns = Some((base_ts - 60) * 1_000_000_000);
        let end_ns = Some((base_ts + 60) * 1_000_000_000);
        let run_sql = |q: &str| -> Vec<String> {
            let sel = parse_traceql(q).expect("parse");
            let sql = trace_scan_sql(
                TraceScanParams {
                    tags: &BTreeMap::new(),
                    selector: Some(&sel),
                    min_duration_ns: None,
                    max_duration_ns: None,
                    start_ns,
                    end_ns,
                    limit: 20,
                },
                None,
            )
            .expect("compile");
            let mut stmt = conn
                .prepare(&format!(
                    "SELECT span_id FROM ({}) sub WHERE sql_matched_filter = TRUE ORDER BY span_id",
                    sql.as_str()
                ))
                .expect("prepare");
            stmt.query_map([], |r| r.get(0))
                .expect("query")
                .map(|r| r.unwrap())
                .collect()
        };

        let a = "0000000000830001".to_string();
        let b = "0000000000830002".to_string();
        let c = "0000000000830003".to_string();

        for (base_q, expected) in [
            // Mixed-case "Error" canonicalizes to 2 ('error') -> Span B excluded from `!~ "error"`!
            (r#"span.status_code !~ "error""#, vec![a.clone(), c.clone()]),
            (r#"span.status_code = "error""#, vec![b.clone()]),
            // Non-numeric "unknown" fails numeric parse -> Span C excluded from `!= "ERROR"`!
            (r#"span.status_code != "ERROR""#, vec![a.clone()]),
            (r#"span.status_code != "OK""#, vec![b.clone()]),
            // Promoted resource alias `resource.gen_ai.agent.name` resolves `resource.agent.name`!
            (r#"resource.gen_ai.agent.name !~ "^$""#, vec![a.clone()]),
        ] {
            let pure = format!("{{ {base_q} }}");
            let mixed = format!(r#"{{ {base_q} || span.http.request.body = "absent" }}"#);
            assert_eq!(run_sql(&pure), expected, "pure SQL mismatch for {pure}");
            assert_eq!(run_sql(&mixed), expected, "mixed SQL mismatch for {mixed}");
        }

        // R9 P2-08: Exact Rust `str::trim()` + `to_ascii_uppercase()` parity on `"\tError\n"` (2)
        // and Unicode long-s `"un\u{017f}et"` (NULL / None, NOT 0!).
        let mut span_d = span_at("ses-r8-p123", base_ts + 3);
        span_d.trace_id = trace_id.to_string();
        span_d.span_id = "0000000000830004".to_string();
        span_d.status_code = None;
        span_d
            .attributes
            .insert("status_code".to_string(), "\tError\n".to_string());
        insert_span_into_duckdb(&conn, &span_d);

        let mut span_e = span_at("ses-r8-p123", base_ts + 4);
        span_e.trace_id = trace_id.to_string();
        span_e.span_id = "0000000000830005".to_string();
        span_e.status_code = None;
        span_e
            .attributes
            .insert("status_code".to_string(), "un\u{017f}et".to_string());
        insert_span_into_duckdb(&conn, &span_e);

        assert_eq!(
            crate::compat::tempo::traceql::canonical_status_code("\tError\n"),
            Some(2)
        );
        assert_eq!(
            crate::compat::tempo::traceql::canonical_status_code("un\u{017f}et"),
            None
        );
        assert_eq!(
            run_sql(r#"{ span.status_code = "error" }"#),
            vec![b.clone(), "0000000000830004".to_string()],
            "tab/newline-wrapped Error must canonicalize to 2 in SQL"
        );
        assert_eq!(
            run_sql(r#"{ span.status_code = "unset" }"#),
            Vec::<String>::new(),
            "Unicode long-s 'unſet' MUST NOT canonicalize to 0 in SQL"
        );
    }

    /// Codex R9 P1-20a + P1-20b: Full `normalize_observation_span` -> writer promotion
    /// (`DuckLakeWriter::apply_span_promotions` + `extract_telemetry_promoted_value` +
    /// `extract_business_promoted_row`) preserving pre-truncation MQ classification:
    /// 1) P1-20a: 65-event batch with duplicate `index=0` at position 65 (discarded by 64-event
    ///    cap) MUST still return `NULL` across both telemetry & business promotion!
    /// 2) P1-20b: Single unindexed MQ Event with `messaging.batch.omitted_body_count` = `"1"`,
    ///    `"-1"`, or `"not-a-number"` MUST return `NULL` across both telemetry & business
    ///    promotion even after normalization settles/clears malformed counts (while absent or
    ///    `"0"` still promotes cleanly)!
    /// 3) Transient `__softprobe.mq_first_message_eligibility` carrier is NEVER persisted to Arrow!
    #[test]
    fn codex_r9_p1_20_normalized_pre_truncation_mq_eligibility_across_telemetry_and_business() {
        let _diag_guard = crate::self_monitoring::global_diag_counter_test_lock();
        let telemetry_yaml = r#"
specVersion: softprobe.promotion.v1
target:
  kind: telemetry_columns
  tables: [traces]
columns:
  - name: mq_body
    type: string
    nullable: true
    source:
      from: event_attribute
      event_name: messaging.message
      key: messaging.message.body
  - name: mq_id
    type: string
    nullable: true
    source:
      from: event_attribute
      event_name: messaging.message
      key: messaging.message.id
  - name: mq_index
    type: string
    nullable: true
    source:
      from: event_attribute
      event_name: messaging.message
      key: messaging.message.index
"#;
        let business_yaml = r#"
specVersion: softprobe.promotion.v1
target:
  kind: business_table
  table: mq_orders
  version: 1
rowSelector:
  attribute:
    key: sp.workflow
    equals: mq
columns:
  - name: mq_body
    type: string
    nullable: true
    source:
      from: event_attribute
      event_name: messaging.message
      key: messaging.message.body
  - name: mq_id
    type: string
    nullable: true
    source:
      from: event_attribute
      event_name: messaging.message
      key: messaging.message.id
  - name: mq_index
    type: string
    nullable: true
    source:
      from: event_attribute
      event_name: messaging.message
      key: messaging.message.index
"#;
        let crate::promotion::PromotionManifest::TelemetryColumns(t_manifest) =
            crate::promotion::parse_promotion_manifest(telemetry_yaml).expect("t parse")
        else {
            panic!();
        };
        let crate::promotion::PromotionManifest::BusinessTable(b_manifest) =
            crate::promotion::parse_promotion_manifest(business_yaml).expect("b parse")
        else {
            panic!();
        };

        let eval_normalized = |mut span: Span| -> ([Option<String>; 3], [Option<String>; 3], Span) {
            span.attributes
                .insert("sp.workflow".to_string(), "mq".to_string());
            normalize_observation_span(&mut span, &HashSet::new());

            // Production writer path (`DuckLakeWriter::apply_span_promotions`)
            let mut promoted_spans = vec![span.clone()];
            DuckLakeWriter::apply_span_promotions(&mut promoted_spans, &t_manifest.columns)
                .expect("apply_span_promotions");
            let t_vals = [
                promoted_spans[0]
                    .attributes
                    .get("__softprobe.promoted.mq_body")
                    .cloned(),
                promoted_spans[0]
                    .attributes
                    .get("__softprobe.promoted.mq_id")
                    .cloned(),
                promoted_spans[0]
                    .attributes
                    .get("__softprobe.promoted.mq_index")
                    .cloned(),
            ];

            // Business promotion path (`extract_business_promoted_row`)
            let b_events: Vec<crate::promotion::TelemetryPromotionEvent> = span
                .events
                .iter()
                .map(|ev| crate::promotion::TelemetryPromotionEvent {
                    name: ev.name.clone(),
                    attributes: ev.attributes.clone(),
                })
                .collect();
            let b_input = crate::promotion::BusinessPromotionInput {
                session_id: &span.session_id,
                trace_id: &span.trace_id,
                span_id: &span.span_id,
                event_name: None,
                event_timestamp: None,
                service_name: Some("mq-svc"),
                source_signal: "traces",
                source_timestamp: "2026-12-20T12:00:00Z",
                attributes: &span.attributes,
                events: &b_events,
                http_request_body: span.http_request_body.as_deref(),
                http_response_body: span.http_response_body.as_deref(),
            };
            let b_row = crate::promotion::extract_business_promoted_row(&b_manifest, &b_input)
                .expect("business extract")
                .expect("selector matched");
            let b_vals = [
                b_row.values.get("mq_body").cloned(),
                b_row.values.get("mq_id").cloned(),
                b_row.values.get("mq_index").cloned(),
            ];
            (t_vals, b_vals, promoted_spans.remove(0))
        };

        // 1) P1-20a: 65 body-bearing MQ events (`message_count = 65`), duplicate `index = 0` at
        //    position 65 (index 64) discarded by 64-event cap -> MUST STILL promote NULL!
        let mut span_65 = span_at("ses-r9-p120a", 1_764_797_000);
        span_65.attributes.insert(
            canonical_events::MESSAGING_BATCH_MESSAGE_COUNT.to_string(),
            "65".to_string(),
        );
        for i in 0..64usize {
            let mut ev_attrs = HashMap::from([
                (
                    canonical_events::MESSAGING_MESSAGE_INDEX.to_string(),
                    i.to_string(),
                ),
                (
                    canonical_events::MESSAGING_MESSAGE_ID.to_string(),
                    format!("ID_{i}"),
                ),
                (
                    canonical_events::MESSAGING_MESSAGE_BODY.to_string(),
                    if i == 0 {
                        "FIRST".to_string()
                    } else {
                        format!("MSG_{i}")
                    },
                ),
            ]);
            if i == 0 {
                ev_attrs.insert(
                    canonical_events::MESSAGING_MESSAGE_ID.to_string(),
                    "ID_FIRST".to_string(),
                );
            }
            span_65.events.push(SpanEvent {
                name: canonical_events::MESSAGING_MESSAGE.to_string(),
                timestamp: span_65.timestamp,
                attributes: ev_attrs,
            });
        }
        // Position 65 (64th zero-based): duplicate `index = 0`!
        span_65.events.push(SpanEvent {
            name: canonical_events::MESSAGING_MESSAGE.to_string(),
            timestamp: span_65.timestamp,
            attributes: HashMap::from([
                (
                    canonical_events::MESSAGING_MESSAGE_INDEX.to_string(),
                    "0".to_string(),
                ),
                (
                    canonical_events::MESSAGING_MESSAGE_ID.to_string(),
                    "ID_DUP".to_string(),
                ),
                (
                    canonical_events::MESSAGING_MESSAGE_BODY.to_string(),
                    "DUPLICATE".to_string(),
                ),
            ]),
        });
        let (t65, b65, norm_65) = eval_normalized(span_65);
        assert_eq!(
            norm_65.events.len(),
            64,
            "65th duplicate event must be truncated by normalization"
        );
        assert_eq!(
            t65,
            [None, None, None],
            "P1-20a: telemetry promotion MUST return NULL when duplicate index=0 was at pos 65"
        );
        assert_eq!(
            b65,
            [None, None, None],
            "P1-20a: business promotion MUST return NULL when duplicate index=0 was at pos 65"
        );

        // Verify transient `__softprobe.mq_first_message_eligibility` is NEVER persisted to Arrow!
        let batch = Span::to_record_batch(
            std::slice::from_ref(&norm_65),
            &crate::storage::schema::tables::TraceTable::schema(),
        )
        .expect("arrow batch");
        let attr_col = batch
            .column_by_name("attributes")
            .expect("attributes")
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .expect("utf8 attributes");
        assert!(
            !attr_col
                .value(0)
                .contains(crate::models::span::MQ_FIRST_MESSAGE_ELIGIBILITY_ATTRIBUTE),
            "transient MQ eligibility carrier MUST NOT be persisted into Arrow: {}",
            attr_col.value(0)
        );

        // 2) P1-20b: Single unindexed MQ Event with positive, negative, or malformed
        //    `messaging.batch.omitted_body_count` MUST return NULL across BOTH telemetry & business
        //    (even when normalization clears `-1` / `"not-a-number"`, and even if caller tried to
        //    spoof `__softprobe.mq_first_message_eligibility = "branch0"`!).
        for bad_omitted in ["1", "-1", "not-a-number"] {
            let mut s = span_at("ses-r9-p120b", 1_764_797_001);
            s.attributes.insert(
                canonical_events::MESSAGING_BATCH_MESSAGE_COUNT.to_string(),
                "1".to_string(),
            );
            s.attributes.insert(
                canonical_events::MESSAGING_BATCH_OMITTED_BODY_COUNT.to_string(),
                bad_omitted.to_string(),
            );
            s.attributes.insert(
                crate::models::span::MQ_FIRST_MESSAGE_ELIGIBILITY_ATTRIBUTE.to_string(),
                "branch0".to_string(),
            );
            s.events.push(SpanEvent {
                name: canonical_events::MESSAGING_MESSAGE.to_string(),
                timestamp: s.timestamp,
                attributes: HashMap::from([
                    (
                        canonical_events::MESSAGING_MESSAGE_ID.to_string(),
                        "ID_A".to_string(),
                    ),
                    (
                        canonical_events::MESSAGING_MESSAGE_BODY.to_string(),
                        "A".to_string(),
                    ),
                ]),
            });
            let (t_bad, b_bad, _) = eval_normalized(s);
            assert_eq!(
                t_bad,
                [None, None, None],
                "P1-20b: telemetry promotion MUST return NULL for omitted_body_count={bad_omitted}"
            );
            assert_eq!(
                b_bad,
                [None, None, None],
                "P1-20b: business promotion MUST return NULL for omitted_body_count={bad_omitted}"
            );
        }

        // Control: Compliant Branch 0 (omitted_body_count absent OR "0") STILL promotes cleanly!
        for ok_omitted in [None, Some("0")] {
            let mut s = span_at("ses-r9-p120b-ok", 1_764_797_002);
            s.attributes.insert(
                canonical_events::MESSAGING_BATCH_MESSAGE_COUNT.to_string(),
                "1".to_string(),
            );
            if let Some(v) = ok_omitted {
                s.attributes.insert(
                    canonical_events::MESSAGING_BATCH_OMITTED_BODY_COUNT.to_string(),
                    v.to_string(),
                );
            }
            s.events.push(SpanEvent {
                name: canonical_events::MESSAGING_MESSAGE.to_string(),
                timestamp: s.timestamp,
                attributes: HashMap::from([
                    (
                        canonical_events::MESSAGING_MESSAGE_ID.to_string(),
                        "ID_A".to_string(),
                    ),
                    (
                        canonical_events::MESSAGING_MESSAGE_BODY.to_string(),
                        "A".to_string(),
                    ),
                ]),
            });
            let expected = [Some("A".to_string()), Some("ID_A".to_string()), None];
            let (t_ok, b_ok, _) = eval_normalized(s);
            assert_eq!(
                t_ok, expected,
                "Branch 0 control failed for omitted={ok_omitted:?}"
            );
            assert_eq!(
                b_ok, expected,
                "Branch 0 business control failed for omitted={ok_omitted:?}"
            );
        }
    }
}
