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
        let attrs_json = serde_json::to_string(&span.attributes).expect("attrs json");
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
                // Add non-payload metadata inflating this single HTTP event past 544 KiB so body trims to 0 and headers < 2B
                ("x.blob".to_string(), "z".repeat(557_056)),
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
            crate::sql::MIXED_FLEET_OBS_ISOLATION_SQL
        );
        let mut stmt = conn.prepare(&sql).expect("prepare visibility parity");
        let sql_visible_ids: HashSet<String> = stmt
            .query_map([], |row| row.get::<_, String>(0))
            .expect("query visibility parity")
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(
            sql_visible_ids, expected_visible_ids,
            "SQL MIXED_FLEET_OBS_ISOLATION_SQL and Rust is_observation_visible_span must match 100%"
        );
    }
}
