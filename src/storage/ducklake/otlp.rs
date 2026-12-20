use crate::models::span::{INSTRUMENTATION_SCOPE_ATTRIBUTE, RESERVED_PROMOTED_ATTRIBUTE_PREFIX};
use crate::models::{Log, Span};
use crate::promotion::{
    extract_telemetry_promoted_value, PromotionColumn, TelemetryColumnsManifest,
    TelemetryPromotionEvent, TelemetryPromotionRow, TelemetryTable,
};
use crate::storage::schema::arrow;
use crate::storage::schema::tables::{OtlpLogsTable, TraceTable};
use anyhow::Result;
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use super::DuckLakeWriter;

fn is_browser_span(span: &Span) -> bool {
    #[derive(serde::Deserialize)]
    struct InstrumentationScope<'a> {
        name: &'a str,
    }

    span.attributes
        .get(INSTRUMENTATION_SCOPE_ATTRIBUTE)
        .and_then(|scope| serde_json::from_str::<InstrumentationScope<'_>>(scope).ok())
        .is_some_and(|scope| {
            scope.name == "softprobe.web.record"
                || scope
                    .name
                    .starts_with("@opentelemetry/browser-instrumentation/")
        })
}

fn browser_span_batches(
    spans: Vec<Span>,
    schema: &::arrow::datatypes::Schema,
) -> Result<Vec<(crate::sql::QueryWindow, ::arrow::record_batch::RecordBatch)>> {
    let mut days = BTreeMap::<_, Vec<Span>>::new();
    let mut seen = HashSet::new();
    for span in spans {
        if seen.insert((
            span.workspace_id.clone(),
            span.timestamp,
            span.trace_id.clone(),
            span.span_id.clone(),
        )) {
            days.entry(span.timestamp.date_naive())
                .or_default()
                .push(span);
        }
    }
    days.into_values()
        .map(|spans| {
            let from = spans.iter().map(|span| span.timestamp).min().unwrap();
            let to = spans.iter().map(|span| span.timestamp).max().unwrap();
            // DuckDB folds identical bounds into equality. Keep an interval so
            // the fact-scan gate can verify both bounds in the optimized plan.
            let from = if from == to {
                from - chrono::Duration::nanoseconds(1)
            } else {
                from
            };
            let window = crate::sql::QueryWindow { from, to };
            Span::to_record_batch(&spans, schema).map(|batch| (window, batch))
        })
        .collect()
}

impl DuckLakeWriter {
    pub(super) fn flatten_spans(batches: Vec<Vec<Span>>) -> Vec<Span> {
        batches.into_iter().flatten().collect()
    }

    pub(super) fn flatten_logs(batches: Vec<Vec<Log>>) -> Vec<Log> {
        batches.into_iter().flatten().collect()
    }

    pub(crate) fn telemetry_columns_for_table(
        manifests: &[TelemetryColumnsManifest],
        table: TelemetryTable,
    ) -> Vec<PromotionColumn> {
        let mut seen = std::collections::HashSet::new();
        manifests
            .iter()
            .filter(|manifest| manifest.target.tables.contains(&table))
            .flat_map(|manifest| manifest.columns.iter().cloned())
            .filter(|column| seen.insert(column.name.to_ascii_lowercase()))
            .collect()
    }

    pub(crate) fn apply_span_promotions(
        spans: &mut [Span],
        columns: &[PromotionColumn],
    ) -> Result<()> {
        for span in spans {
            let events = span
                .events
                .iter()
                .map(|event| TelemetryPromotionEvent {
                    name: event.name.clone(),
                    attributes: event.attributes.clone(),
                })
                .collect::<Vec<_>>();
            let row = TelemetryPromotionRow {
                resource_attributes: &span.resource_attributes,
                attributes: &span.attributes,
                events: &events,
                http_request_body: span.http_request_body.as_deref(),
                http_request_headers: span.http_request_headers.as_deref(),
                http_response_body: span.http_response_body.as_deref(),
                http_response_headers: span.http_response_headers.as_deref(),
                provenance: span.ingest_provenance,
            };
            let mut promoted = Vec::new();
            for column in columns {
                if let Some(value) = extract_telemetry_promoted_value(&row, column)? {
                    promoted.push((
                        format!("{RESERVED_PROMOTED_ATTRIBUTE_PREFIX}{}", column.name),
                        value,
                    ));
                }
            }
            span.attributes.extend(promoted);
        }
        Ok(())
    }

    pub(super) fn apply_log_promotions(
        logs: &mut [Log],
        columns: &[PromotionColumn],
    ) -> Result<()> {
        for log in logs {
            let row = TelemetryPromotionRow {
                resource_attributes: &log.resource_attributes,
                attributes: &log.attributes,
                events: &[],
                http_request_body: None,
                http_request_headers: None,
                http_response_body: None,
                http_response_headers: None,
                provenance: crate::payload_policy::IngestProvenance::Observation,
            };
            let mut promoted = Vec::new();
            for column in columns {
                if let Some(value) = extract_telemetry_promoted_value(&row, column)? {
                    promoted.push((
                        format!("{RESERVED_PROMOTED_ATTRIBUTE_PREFIX}{}", column.name),
                        value,
                    ));
                }
            }
            log.attributes.extend(promoted);
        }
        Ok(())
    }

    pub(crate) async fn write_promoted_span_batches(
        &self,
        columns: &[PromotionColumn],
        batches: Vec<Vec<Span>>,
    ) -> Result<()> {
        if batches.is_empty() {
            return Ok(());
        }
        for batch in &batches {
            for span in batch {
                self.validate_shared_ownership(span.workspace_id.as_deref(), "span")?;
            }
        }
        let spans = Self::flatten_spans(batches);
        if spans.is_empty() {
            return Ok(());
        }
        let schema = TraceTable::schema_with_promoted_columns(columns);
        let (browser_spans, other_spans): (Vec<_>, Vec<_>) =
            spans.into_iter().partition(is_browser_span);
        // Commit retries separately first. If the regular append fails, a
        // subsequent attempt can safely re-submit the browser spans.
        self.write_browser_span_batches(browser_span_batches(browser_spans, &schema)?)
            .await?;
        let record_batches = Span::to_variant_record_batches_by_date(other_spans, &schema)?;
        self.write_record_batches_internal_with_ducklake(
            self.physical_scope(),
            "traces",
            record_batches,
            None,
        )
        .await
    }

    pub(crate) async fn write_log_batches(
        &self,
        manifests: &[TelemetryColumnsManifest],
        batches: Vec<Vec<Log>>,
    ) -> Result<()> {
        if batches.is_empty() {
            return Ok(());
        }
        let mut logs = Self::flatten_logs(batches);
        if logs.is_empty() {
            return Ok(());
        }
        for log in &logs {
            self.validate_shared_ownership(log.workspace_id.as_deref(), "log")?;
        }
        let columns = Self::telemetry_columns_for_table(manifests, TelemetryTable::Logs);
        Self::apply_log_promotions(&mut logs, &columns)?;
        let schema = Arc::new(OtlpLogsTable::schema_with_promoted_columns(&columns));
        let record_batches = arrow::logs_to_record_batches_by_date(logs, schema.as_ref())?;
        self.write_record_batches_internal_with_ducklake(
            self.physical_scope(),
            "logs",
            record_batches,
            None,
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::promotion::{PromotionDataType, PromotionSource};
    use crate::session_summary::test_span::span_at;
    use ::arrow::array::{Array, StringArray};
    use std::collections::HashMap;

    #[test]
    fn promoted_columns_are_not_duplicated_in_attributes_json() {
        let mut attrs = HashMap::new();
        attrs.insert("sp.user.id".to_string(), "user-42".to_string());
        attrs.insert("keep.me".to_string(), "yes".to_string());

        let mut span = span_at("sess-1", 1_764_790_000);
        span.attributes = attrs;
        span.http_request_body = Some(r#"{"prompt":"hello world"}"#.to_string());

        let columns = vec![
            PromotionColumn {
                name: "promoted_user".to_string(),
                data_type: PromotionDataType::String,
                nullable: true,
                source: PromotionSource::Attribute {
                    key: "sp.user.id".to_string(),
                },
            },
            PromotionColumn {
                name: "promoted_prompt".to_string(),
                data_type: PromotionDataType::String,
                nullable: true,
                source: PromotionSource::HttpRequestBody {
                    json_path: "$.prompt".to_string(),
                },
            },
        ];

        let mut spans = vec![span];
        DuckLakeWriter::apply_span_promotions(&mut spans, &columns).unwrap();
        let schema = Arc::new(TraceTable::schema_with_promoted_columns(&columns));
        let batches = Span::to_record_batches_by_date(spans, schema.as_ref()).unwrap();
        assert_eq!(batches.len(), 1);
        let batch = &batches[0];

        let user_col = batch
            .column_by_name("promoted_user")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(user_col.value(0), "user-42");

        let prompt_col = batch
            .column_by_name("promoted_prompt")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(prompt_col.value(0), "hello world");

        let attrs_col = batch
            .column_by_name("attributes")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let attrs_json: serde_json::Value = serde_json::from_str(attrs_col.value(0)).unwrap();
        let obj = attrs_json.as_object().unwrap();
        assert_eq!(obj.get("keep.me").and_then(|v| v.as_str()), Some("yes"));
        assert!(!obj.contains_key("promoted_user"));
        assert!(!obj.contains_key("promoted_prompt"));
    }
}
