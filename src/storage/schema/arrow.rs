use crate::models::{
    partition_day_from_event_time, Log, Score, ScoreConfig, ScoreDataType, ScoreSource, Span,
};
use anyhow::Result;
use arrow::array::{
    ArrayRef, BooleanArray, Float64Array, Int32Array, Int64Array, StringArray,
    TimestampNanosecondArray,
};
use arrow::datatypes::{Field, Schema};
use arrow::record_batch::RecordBatch;
use chrono::NaiveDate;
use parquet_variant::{
    BuilderSpecificState, ListBuilder, ObjectBuilder, Variant, VariantBuilderExt,
};
use parquet_variant_compute::VariantArrayBuilder;
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use tracing::{debug, trace};

pub fn scores_to_record_batch(scores: &[Score], schema: &Schema) -> Result<RecordBatch> {
    let arrow_schema = Arc::new(schema.clone());
    let metadata_field = Arc::new(
        schema
            .field_with_name("metadata")
            .map_err(|e| anyhow::anyhow!("metadata field not found in score schema: {}", e))?
            .clone(),
    );

    let score_ids: ArrayRef = Arc::new(StringArray::from(
        scores
            .iter()
            .map(|score| score.score_id.as_str())
            .collect::<Vec<_>>(),
    ));
    let timestamps: ArrayRef = Arc::new(TimestampNanosecondArray::from(
        scores
            .iter()
            .map(|score| {
                score
                    .timestamp
                    .timestamp_nanos_opt()
                    .ok_or_else(|| anyhow::anyhow!("score timestamp is outside TIMESTAMP_NS range"))
            })
            .collect::<Result<Vec<_>>>()?,
    ));
    let trace_ids: ArrayRef = Arc::new(StringArray::from(
        scores
            .iter()
            .map(|score| score.trace_id.as_deref())
            .collect::<Vec<_>>(),
    ));
    let span_ids: ArrayRef = Arc::new(StringArray::from(
        scores
            .iter()
            .map(|score| score.span_id.as_deref())
            .collect::<Vec<_>>(),
    ));
    let session_ids: ArrayRef = Arc::new(StringArray::from(
        scores
            .iter()
            .map(|score| score.session_id.as_deref())
            .collect::<Vec<_>>(),
    ));
    let names: ArrayRef = Arc::new(StringArray::from(
        scores
            .iter()
            .map(|score| score.name.as_str())
            .collect::<Vec<_>>(),
    ));
    let data_types: ArrayRef = Arc::new(StringArray::from(
        scores
            .iter()
            .map(|score| match score.data_type {
                ScoreDataType::Numeric => "numeric",
                ScoreDataType::Categorical => "categorical",
                ScoreDataType::Boolean => "boolean",
                ScoreDataType::Text => "text",
            })
            .collect::<Vec<_>>(),
    ));
    let numeric_values: ArrayRef = Arc::new(Float64Array::from(
        scores
            .iter()
            .map(|score| score.numeric_value)
            .collect::<Vec<_>>(),
    ));
    let string_values: ArrayRef = Arc::new(StringArray::from(
        scores
            .iter()
            .map(|score| score.string_value.as_deref())
            .collect::<Vec<_>>(),
    ));
    let boolean_values: ArrayRef = Arc::new(BooleanArray::from(
        scores
            .iter()
            .map(|score| score.boolean_value)
            .collect::<Vec<_>>(),
    ));
    let sources: ArrayRef = Arc::new(StringArray::from(
        scores
            .iter()
            .map(|score| match score.source {
                ScoreSource::Api => "api",
                ScoreSource::User => "user",
                ScoreSource::Evaluator => "evaluator",
                ScoreSource::Annotation => "annotation",
            })
            .collect::<Vec<_>>(),
    ));
    let comments: ArrayRef = Arc::new(StringArray::from(
        scores
            .iter()
            .map(|score| score.comment.as_deref())
            .collect::<Vec<_>>(),
    ));
    let config_ids: ArrayRef = Arc::new(StringArray::from(
        scores
            .iter()
            .map(|score| score.config_id.as_deref())
            .collect::<Vec<_>>(),
    ));
    let author_ids: ArrayRef = Arc::new(StringArray::from(
        scores
            .iter()
            .map(|score| score.author_id.as_deref())
            .collect::<Vec<_>>(),
    ));
    let metadata = build_score_metadata_array(scores, &metadata_field)?;
    let tenant_ids: ArrayRef = Arc::new(StringArray::from(
        scores
            .iter()
            .map(|score| score.workspace_id.as_deref())
            .collect::<Vec<_>>(),
    ));

    Ok(RecordBatch::try_new(
        arrow_schema,
        vec![
            score_ids,
            timestamps,
            trace_ids,
            span_ids,
            session_ids,
            names,
            data_types,
            numeric_values,
            string_values,
            boolean_values,
            sources,
            comments,
            config_ids,
            author_ids,
            metadata,
            tenant_ids,
        ],
    )?)
}

pub fn score_configs_to_record_batch(
    configs: &[ScoreConfig],
    schema: &Schema,
) -> Result<RecordBatch> {
    let arrow_schema = Arc::new(schema.clone());
    let metadata_field = Arc::new(
        schema
            .field_with_name("metadata")
            .map_err(|e| anyhow::anyhow!("metadata field not found in score config schema: {}", e))?
            .clone(),
    );

    let config_ids: ArrayRef = Arc::new(StringArray::from(
        configs
            .iter()
            .map(|c| c.config_id.as_str())
            .collect::<Vec<_>>(),
    ));
    let timestamps: ArrayRef = Arc::new(TimestampNanosecondArray::from(
        configs
            .iter()
            .map(|config| {
                config.timestamp.timestamp_nanos_opt().ok_or_else(|| {
                    anyhow::anyhow!("score config timestamp is outside TIMESTAMP_NS range")
                })
            })
            .collect::<Result<Vec<_>>>()?,
    ));
    let names: ArrayRef = Arc::new(StringArray::from(
        configs.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
    ));
    let data_types: ArrayRef = Arc::new(StringArray::from(
        configs
            .iter()
            .map(|c| match c.data_type {
                ScoreDataType::Numeric => "numeric",
                ScoreDataType::Categorical => "categorical",
                ScoreDataType::Boolean => "boolean",
                ScoreDataType::Text => "text",
            })
            .collect::<Vec<_>>(),
    ));
    let descriptions: ArrayRef = Arc::new(StringArray::from(
        configs
            .iter()
            .map(|c| c.description.as_deref())
            .collect::<Vec<_>>(),
    ));
    let min_values: ArrayRef = Arc::new(Float64Array::from(
        configs.iter().map(|c| c.min_value).collect::<Vec<_>>(),
    ));
    let max_values: ArrayRef = Arc::new(Float64Array::from(
        configs.iter().map(|c| c.max_value).collect::<Vec<_>>(),
    ));
    let category_strings: Vec<Option<String>> = configs
        .iter()
        .map(|c| {
            if c.categories.is_empty() {
                None
            } else {
                Some(serde_json::to_string(&c.categories).unwrap_or_else(|_| "[]".to_string()))
            }
        })
        .collect();
    let categories: ArrayRef = Arc::new(StringArray::from(
        category_strings
            .iter()
            .map(|value| value.as_deref())
            .collect::<Vec<_>>(),
    ));
    let author_ids: ArrayRef = Arc::new(StringArray::from(
        configs
            .iter()
            .map(|c| c.author_id.as_deref())
            .collect::<Vec<_>>(),
    ));
    let metadata =
        build_string_metadata_array(configs.iter().map(|c| &c.metadata), &metadata_field)?;
    let tenant_ids: ArrayRef = Arc::new(StringArray::from(
        configs
            .iter()
            .map(|config| config.workspace_id.as_deref())
            .collect::<Vec<_>>(),
    ));

    Ok(RecordBatch::try_new(
        arrow_schema,
        vec![
            config_ids,
            timestamps,
            names,
            data_types,
            descriptions,
            min_values,
            max_values,
            categories,
            author_ids,
            metadata,
            tenant_ids,
        ],
    )?)
}

fn build_score_metadata_array(
    scores: &[Score],
    metadata_field: &arrow::datatypes::FieldRef,
) -> Result<ArrayRef> {
    build_string_metadata_array(scores.iter().map(|score| &score.metadata), metadata_field)
}

fn build_string_metadata_array<'a, I>(
    maps: I,
    _metadata_field: &arrow::datatypes::FieldRef,
) -> Result<ArrayRef>
where
    I: IntoIterator<Item = &'a std::collections::HashMap<String, String>>,
{
    let encoded: Vec<String> = maps
        .into_iter()
        .map(crate::storage::schema::encode_attributes_json)
        .collect();
    Ok(Arc::new(StringArray::from(encoded)))
}

/// Base field names for traces table (used to identify promoted columns)
const TRACES_BASE_FIELDS: &[&str] = &[
    "session_id",
    "trace_id",
    "span_id",
    "parent_span_id",
    "app_id",
    "organization_id",
    "workspace_id",
    "message_type",
    "span_kind",
    "timestamp",
    "end_timestamp",
    "attributes",
    "resource_attributes",
    "instrumentation_scope",
    "links",
    "events",
    "status_code",
    "status_message",
    "http_request_method",
    "http_request_path",
    "http_request_headers",
    "http_request_body",
    "http_response_status_code",
    "http_response_headers",
    "http_response_body",
    "ingest_provenance",
];

const LOGS_BASE_FIELDS: &[&str] = &[
    "session_id",
    "timestamp",
    "observed_timestamp",
    "severity_number",
    "severity_text",
    "body",
    "attributes",
    "resource_attributes",
    "trace_id",
    "span_id",
    "workspace_id",
];

fn promoted_array_from_values(
    field: &arrow::datatypes::Field,
    values: Vec<Option<String>>,
) -> ArrayRef {
    match field.data_type() {
        arrow::datatypes::DataType::Utf8 => Arc::new(StringArray::from(values)),
        arrow::datatypes::DataType::Int32 => Arc::new(Int32Array::from(
            values
                .iter()
                .map(|v| v.as_ref().and_then(|s| s.parse::<i32>().ok()))
                .collect::<Vec<_>>(),
        )),
        arrow::datatypes::DataType::Int64 => Arc::new(Int64Array::from(
            values
                .iter()
                .map(|v| v.as_ref().and_then(|s| s.parse::<i64>().ok()))
                .collect::<Vec<_>>(),
        )),
        arrow::datatypes::DataType::Float64 => Arc::new(Float64Array::from(
            values
                .iter()
                .map(|v| v.as_ref().and_then(|s| s.parse::<f64>().ok()))
                .collect::<Vec<_>>(),
        )),
        arrow::datatypes::DataType::Boolean => Arc::new(BooleanArray::from(
            values
                .iter()
                .map(|v| v.as_ref().and_then(|s| s.parse::<bool>().ok()))
                .collect::<Vec<_>>(),
        )),
        arrow::datatypes::DataType::Timestamp(_, _) => Arc::new(TimestampNanosecondArray::from(
            values
                .iter()
                .map(|value| {
                    value.as_ref().and_then(|raw| {
                        chrono::DateTime::parse_from_rfc3339(raw)
                            .ok()
                            .and_then(|timestamp| timestamp.timestamp_nanos_opt())
                    })
                })
                .collect::<Vec<_>>(),
        )),
        _ => Arc::new(StringArray::from(values)),
    }
}

/// Build arrays for extra promoted fields (e.g. tenant-applied promoted columns) in schema order.
/// Attribute keys default to the Arrow column name.
fn build_promoted_columns_for_spans(
    spans: &[Span],
    arrow_schema: &Schema,
) -> Result<Vec<ArrayRef>> {
    let mut promoted_arrays = Vec::new();

    for field in arrow_schema.fields() {
        let field_name = field.name();
        // Skip base fields
        if TRACES_BASE_FIELDS.contains(&field_name.as_str()) {
            continue;
        }

        let values: Vec<Option<String>> = match field_name.as_str() {
            // Auth-stamped Softprobe agent identity — never trust client attributes.
            "agent_id" => spans.iter().map(|span| span.agent_id.clone()).collect(),
            "agent_name" => spans.iter().map(|span| span.agent_name.clone()).collect(),
            "service_name" => {
                let reserved_key = format!(
                    "{}service_name",
                    crate::models::span::RESERVED_PROMOTED_ATTRIBUTE_PREFIX
                );
                spans
                    .iter()
                    .map(|span| {
                        span.attributes
                            .get(&reserved_key)
                            .map(|s| s.trim())
                            .filter(|s| !s.is_empty())
                            .map(str::to_owned)
                            .or_else(|| {
                                let app_id = span.app_id.trim();
                                (!app_id.is_empty() && app_id != "unknown")
                                    .then(|| app_id.to_owned())
                            })
                    })
                    .collect()
            }
            _ => {
                // Disable same-name user attribute fallback (§4.1.A Step 5): promoted columns
                // come strictly from canonical Step 5 promotion extraction (`__softprobe.promoted.*`).
                let reserved_key = format!(
                    "{}{}",
                    crate::models::span::RESERVED_PROMOTED_ATTRIBUTE_PREFIX,
                    field_name
                );
                spans
                    .iter()
                    .map(|span| span.attributes.get(&reserved_key).cloned())
                    .collect()
            }
        };

        promoted_arrays.push(promoted_array_from_values(field, values));
    }

    Ok(promoted_arrays)
}

fn build_promoted_columns_from_attribute_maps_with_overrides(
    maps: &[&std::collections::HashMap<String, String>],
    arrow_schema: &Schema,
    base_fields: &[&str],
    field_overrides: &[(&str, &[Option<String>])],
) -> Vec<ArrayRef> {
    let mut promoted_arrays = Vec::new();
    for field in arrow_schema.fields() {
        let field_name = field.name();
        if base_fields.contains(&field_name.as_str()) {
            continue;
        }
        let values = if let Some((_, override_values)) = field_overrides
            .iter()
            .find(|(name, _)| *name == field_name.as_str())
        {
            override_values.to_vec()
        } else {
            let reserved_key = format!(
                "{}{}",
                crate::models::span::RESERVED_PROMOTED_ATTRIBUTE_PREFIX,
                field_name
            );
            maps.iter()
                .map(|attrs| attrs.get(&reserved_key).cloned())
                .collect::<Vec<_>>()
        };
        promoted_arrays.push(promoted_array_from_values(field, values));
    }
    promoted_arrays
}

/// Convert Span batch to Arrow RecordBatch using telemetry Arrow schema
/// One Arrow batch per UTC calendar day — DuckLake partitions by
/// `year/month/day(timestamp)`; coalesce may flush spans that straddle midnight.
pub fn spans_to_record_batches_by_date(
    spans: Vec<Span>,
    schema: &Schema,
) -> Result<Vec<RecordBatch>> {
    if spans.is_empty() {
        return Ok(Vec::new());
    }
    let mut by_day: BTreeMap<NaiveDate, Vec<Span>> = BTreeMap::new();
    for span in spans {
        by_day
            .entry(partition_day_from_event_time(span.timestamp))
            .or_default()
            .push(span);
    }
    by_day
        .into_values()
        .map(|day| spans_to_record_batch(&day, schema))
        .collect()
}

/// Same partition rule as [`spans_to_record_batches_by_date`], building
/// `attributes` and `resource_attributes` directly as Arrow `VariantArray`s
/// so Parquet encoding skips intermediate JSON serialization and re-parsing.
pub fn spans_to_variant_record_batches_by_date(
    spans: Vec<Span>,
    schema: &Schema,
) -> Result<Vec<RecordBatch>> {
    if spans.is_empty() {
        return Ok(Vec::new());
    }
    let mut by_day: BTreeMap<NaiveDate, Vec<Span>> = BTreeMap::new();
    for span in spans {
        by_day
            .entry(partition_day_from_event_time(span.timestamp))
            .or_default()
            .push(span);
    }
    by_day
        .into_values()
        .map(|day| spans_to_record_batch_inner(&day, schema, true))
        .collect()
}

/// Same partition rule as [`spans_to_record_batches_by_date`] for logs.
pub fn logs_to_record_batches_by_date(logs: Vec<Log>, schema: &Schema) -> Result<Vec<RecordBatch>> {
    if logs.is_empty() {
        return Ok(Vec::new());
    }
    let mut by_day: BTreeMap<NaiveDate, Vec<Log>> = BTreeMap::new();
    for log in logs {
        by_day
            .entry(partition_day_from_event_time(log.timestamp))
            .or_default()
            .push(log);
    }
    by_day
        .into_values()
        .map(|day| logs_to_record_batch(&day, schema))
        .collect()
}

pub fn spans_to_record_batch(spans: &[Span], schema: &Schema) -> Result<RecordBatch> {
    spans_to_record_batch_inner(spans, schema, false)
}

fn spans_to_record_batch_inner(
    spans: &[Span],
    schema: &Schema,
    direct_variant: bool,
) -> Result<RecordBatch> {
    let mut schema_fields: Vec<Field> =
        schema.fields().iter().map(|f| f.as_ref().clone()).collect();
    let schema_metadata = schema.metadata().clone();

    let num_spans = spans.len();
    debug!("Converting {} spans to Arrow RecordBatch", num_spans);
    trace!("Arrow schema field count: {}", schema_fields.len());
    for (i, f) in schema_fields.iter().enumerate() {
        trace!("Field[{}]: {} : {:?}", i, f.name(), f.data_type());
    }

    // Extract field definitions from schema to preserve field IDs
    let attributes_idx = schema
        .index_of("attributes")
        .map_err(|e| anyhow::anyhow!("attributes field not found in schema: {}", e))?;
    let attributes_field = Arc::new(schema_fields[attributes_idx].clone());

    // Build arrays for each column
    // Use explicit session_id field (already populated in Span model)
    let session_ids: ArrayRef = Arc::new(StringArray::from(
        spans
            .iter()
            .map(|s| s.session_id.as_str())
            .collect::<Vec<_>>(),
    ));

    let trace_ids: ArrayRef = Arc::new(StringArray::from(
        spans
            .iter()
            .map(|s| s.trace_id.as_str())
            .collect::<Vec<_>>(),
    ));

    let span_ids: ArrayRef = Arc::new(StringArray::from(
        spans.iter().map(|s| s.span_id.as_str()).collect::<Vec<_>>(),
    ));

    let parent_span_ids: ArrayRef = Arc::new(StringArray::from(
        spans
            .iter()
            .map(|s| s.parent_span_id.as_deref())
            .collect::<Vec<_>>(),
    ));

    let app_ids: ArrayRef = Arc::new(StringArray::from(
        spans.iter().map(|s| s.app_id.as_str()).collect::<Vec<_>>(),
    ));

    let organization_ids: ArrayRef = Arc::new(StringArray::from(
        spans
            .iter()
            .map(|s| s.organization_id.as_deref())
            .collect::<Vec<_>>(),
    ));

    let tenant_ids: ArrayRef = Arc::new(StringArray::from(
        spans
            .iter()
            .map(|s| s.workspace_id.as_deref())
            .collect::<Vec<_>>(),
    ));

    let message_types: ArrayRef = Arc::new(StringArray::from(
        spans
            .iter()
            .map(|s| s.message_type.as_str())
            .collect::<Vec<_>>(),
    ));

    let span_kinds: ArrayRef = Arc::new(StringArray::from(
        spans
            .iter()
            .map(|s| s.span_kind.as_deref())
            .collect::<Vec<_>>(),
    ));

    // Tempo exposes Unix nanoseconds and the trace table preserves them as TIMESTAMP_NS.
    let timestamps: ArrayRef = Arc::new(TimestampNanosecondArray::from(
        spans
            .iter()
            .map(|s| s.timestamp.timestamp_nanos_opt().unwrap_or(0))
            .collect::<Vec<_>>(),
    ));

    let end_timestamps: ArrayRef = Arc::new(TimestampNanosecondArray::from(
        spans
            .iter()
            .map(|s| s.end_timestamp.and_then(|t| t.timestamp_nanos_opt()))
            .collect::<Vec<_>>(),
    ));

    // Build attributes (direct VariantArray for Parquet ingest, or JSON Utf8 otherwise)
    let attributes_array = if direct_variant {
        let (variant_field, array) = build_span_attributes_variant_array(
            spans.iter().map(|s| &s.attributes),
            spans.len(),
            "attributes",
            true,
        );
        schema_fields[attributes_idx] = variant_field;
        array
    } else {
        build_span_attributes_array(spans, &attributes_field)?
    };

    let resource_attributes_idx = schema
        .index_of("resource_attributes")
        .map_err(|e| anyhow::anyhow!("resource_attributes field not found in schema: {e}"))?;
    let resource_attributes_field = Arc::new(schema_fields[resource_attributes_idx].clone());
    let resource_attributes_array = if direct_variant {
        let (variant_field, array) = build_span_attributes_variant_array(
            spans.iter().map(|s| &s.resource_attributes),
            spans.len(),
            "resource_attributes",
            false,
        );
        schema_fields[resource_attributes_idx] = variant_field;
        array
    } else {
        build_string_metadata_array(
            spans.iter().map(|span| &span.resource_attributes),
            &resource_attributes_field,
        )?
    };

    let arrow_schema = Arc::new(Schema::new_with_metadata(schema_fields, schema_metadata));

    let instrumentation_scope_field = Arc::new(
        arrow_schema
            .field_with_name("instrumentation_scope")
            .map_err(|e| anyhow::anyhow!("instrumentation_scope field not found in schema: {e}"))?
            .clone(),
    );
    let instrumentation_scope_array = build_reserved_metadata_array(
        spans,
        "__softprobe.instrumentation_scope",
        &instrumentation_scope_field,
    )?;

    let links_field = Arc::new(
        arrow_schema
            .field_with_name("links")
            .map_err(|e| anyhow::anyhow!("links field not found in schema: {e}"))?
            .clone(),
    );
    let links_array = build_reserved_metadata_array(spans, "__softprobe.links", &links_field)?;

    // Events are nested payload values. Decode each stored attribute value once (rehydrating
    // structured OTLP values while keeping escaped native strings opaque) before JSON staging.
    let events_array: ArrayRef = Arc::new(StringArray::from(
        spans
            .iter()
            .map(|span| encode_span_events_json(&span.events))
            .collect::<Result<Vec<_>>>()?,
    ));

    // HTTP body fields (extracted from span events / aliases; unescaped once from stored representation).
    let http_request_methods: ArrayRef = Arc::new(StringArray::from(
        spans
            .iter()
            .map(|s| {
                s.http_request_method
                    .as_deref()
                    .map(crate::models::decode_stored_text)
            })
            .collect::<Vec<_>>(),
    ));

    let http_request_paths: ArrayRef = Arc::new(StringArray::from(
        spans
            .iter()
            .map(|s| {
                s.http_request_path
                    .as_deref()
                    .map(crate::models::decode_stored_text)
            })
            .collect::<Vec<_>>(),
    ));

    let http_request_headers: ArrayRef = Arc::new(StringArray::from(
        spans
            .iter()
            .map(|s| {
                s.http_request_headers
                    .as_deref()
                    .map(crate::models::decode_stored_text)
            })
            .collect::<Vec<_>>(),
    ));

    let http_request_bodies: ArrayRef = Arc::new(StringArray::from(
        spans
            .iter()
            .map(|s| {
                s.http_request_body
                    .as_deref()
                    .map(crate::models::decode_stored_text)
            })
            .collect::<Vec<_>>(),
    ));

    let http_response_status_codes: ArrayRef = Arc::new(Int32Array::from(
        spans
            .iter()
            .map(|s| s.http_response_status_code)
            .collect::<Vec<_>>(),
    ));

    let http_response_headers: ArrayRef = Arc::new(StringArray::from(
        spans
            .iter()
            .map(|s| {
                s.http_response_headers
                    .as_deref()
                    .map(crate::models::decode_stored_text)
            })
            .collect::<Vec<_>>(),
    ));

    let http_response_bodies: ArrayRef = Arc::new(StringArray::from(
        spans
            .iter()
            .map(|s| {
                s.http_response_body
                    .as_deref()
                    .map(crate::models::decode_stored_text)
            })
            .collect::<Vec<_>>(),
    ));

    // Infrastructure-owned physical provenance column — never sourced from caller attributes.
    let ingest_provenances: ArrayRef = Arc::new(StringArray::from(
        spans
            .iter()
            .map(|s| s.ingest_provenance.as_str())
            .collect::<Vec<_>>(),
    ));

    let status_codes: ArrayRef = Arc::new(StringArray::from(
        spans
            .iter()
            .map(|s| s.status_code.as_deref())
            .collect::<Vec<_>>(),
    ));

    let status_messages: ArrayRef = Arc::new(StringArray::from(
        spans
            .iter()
            .map(|s| s.status_message.as_deref())
            .collect::<Vec<_>>(),
    ));

    // Same-day batch locality: DuckLake year/month/day(timestamp) partition
    // still benefits from single-day Arrow flushes.
    let day_values: Vec<_> = spans
        .iter()
        .map(|s| partition_day_from_event_time(s.timestamp))
        .collect();
    if let Some(first) = day_values.first() {
        if day_values.iter().any(|d| d != first) {
            let unique: std::collections::HashSet<_> = day_values.iter().copied().collect();
            return Err(anyhow::anyhow!(
                "All spans in a batch must share one calendar day for partition locality. Found {} days: {:?}",
                unique.len(),
                unique
            ));
        }
    }

    // Build promoted columns (in schema order, after base fields)
    let promoted_arrays = build_promoted_columns_for_spans(spans, &arrow_schema)?;

    // Assemble all arrays in schema order
    let mut all_arrays: Vec<ArrayRef> = vec![
        session_ids,
        trace_ids,
        span_ids,
        parent_span_ids,
        app_ids,
        organization_ids,
        tenant_ids,
        message_types,
        span_kinds,
        timestamps,
        end_timestamps,
        attributes_array,
        resource_attributes_array,
        instrumentation_scope_array,
        links_array,
        events_array,
        status_codes,
        status_messages,
        http_request_methods,
        http_request_paths,
        http_request_headers,
        http_request_bodies,
        http_response_status_codes,
        http_response_headers,
        http_response_bodies,
        ingest_provenances,
    ];
    all_arrays.extend(promoted_arrays);

    let record_batch = RecordBatch::try_new(arrow_schema, all_arrays)?;

    debug!(
        "Created Arrow RecordBatch with {} rows for spans",
        record_batch.num_rows()
    );
    Ok(record_batch)
}

/// Build attributes MAP array for spans (reserved internal carriers excluded).
fn build_span_attributes_array(
    spans: &[Span],
    attributes_field: &arrow::datatypes::FieldRef,
) -> Result<ArrayRef> {
    // Internal carriers live in dedicated columns; keep them out of the
    // user-facing attributes MAP.
    let filtered: Vec<HashMap<String, String>> = spans
        .iter()
        .map(|s| {
            s.attributes
                .iter()
                .filter(|(key, _)| !key.starts_with(crate::models::span::RESERVED_ATTRIBUTE_PREFIX))
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect()
        })
        .collect();
    build_string_metadata_array(filtered.iter(), attributes_field)
}

fn variant_number<'m, 'v>(n: &serde_json::Number) -> Variant<'m, 'v> {
    if let Some(i) = n.as_i64() {
        if i as i8 as i64 == i {
            (i as i8).into()
        } else if i as i16 as i64 == i {
            (i as i16).into()
        } else if i as i32 as i64 == i {
            (i as i32).into()
        } else {
            i.into()
        }
    } else if let Some(u) = n.as_u64() {
        if u <= i64::MAX as u64 {
            (u as i64).into()
        } else {
            (u as f64).into()
        }
    } else {
        n.as_f64().unwrap_or(0.0).into()
    }
}

fn append_json_list_values<S: BuilderSpecificState>(
    list: &mut ListBuilder<'_, S>,
    items: &[Value],
) {
    for item in items {
        match item {
            Value::Null => list.append_value(Variant::Null),
            Value::Bool(b) => list.append_value(*b),
            Value::Number(n) => list.append_value(variant_number(n)),
            Value::String(s) => list.append_value(s.as_str()),
            Value::Array(nested) => {
                let mut child = list.new_list();
                append_json_list_values(&mut child, nested);
                child.finish();
            }
            Value::Object(map) => {
                let mut child = list.new_object();
                for (k, v) in map {
                    insert_json_value_into_object(&mut child, k, v);
                }
                child.finish();
            }
        }
    }
}

fn insert_json_value_into_object<S: BuilderSpecificState>(
    obj: &mut ObjectBuilder<'_, S>,
    key: &str,
    value: &Value,
) {
    match value {
        Value::Null => obj.insert(key, Variant::Null),
        Value::Bool(b) => obj.insert(key, *b),
        Value::Number(n) => obj.insert(key, variant_number(n)),
        Value::String(s) => obj.insert(key, s.as_str()),
        Value::Array(items) => {
            let mut list = obj.new_list(key);
            append_json_list_values(&mut list, items);
            list.finish();
        }
        Value::Object(map) => {
            let mut nested = obj.new_object(key);
            for (k, v) in map {
                insert_json_value_into_object(&mut nested, k, v);
            }
            nested.finish();
        }
    }
}

fn encode_span_events_json(events: &[crate::models::SpanEvent]) -> Result<String> {
    let encoded: Vec<Value> = events
        .iter()
        .map(|ev| {
            let attrs: serde_json::Map<String, Value> = ev
                .attributes
                .iter()
                .map(|(k, v)| {
                    (
                        k.clone(),
                        crate::storage::schema::attribute_map::typed_json_value(v),
                    )
                })
                .collect();
            serde_json::json!({
                "name": ev.name,
                "timestamp": ev.timestamp,
                "attributes": Value::Object(attrs),
            })
        })
        .collect();
    Ok(serde_json::to_string(&encoded)?)
}

fn build_span_attributes_variant_array<'a, I>(
    maps: I,
    row_capacity: usize,
    field_name: &str,
    filter_reserved: bool,
) -> (Field, ArrayRef)
where
    I: IntoIterator<Item = &'a HashMap<String, String>>,
{
    let mut builder = VariantArrayBuilder::new(row_capacity);
    for map in maps {
        let mut obj = builder.new_object();
        for (key, value) in map {
            if filter_reserved && key.starts_with(crate::models::span::RESERVED_ATTRIBUTE_PREFIX) {
                continue;
            }
            match crate::models::decode_stored_attr(value) {
                crate::models::DecodedStoredAttr::StructuredJson(payload) => {
                    match serde_json::from_str::<Value>(payload) {
                        Ok(parsed) => insert_json_value_into_object(&mut obj, key, &parsed),
                        Err(_) => obj.insert(key.as_str(), payload),
                    }
                }
                crate::models::DecodedStoredAttr::String(plain) => {
                    obj.insert(key.as_str(), plain);
                }
            }
        }
        obj.finish();
    }
    let variant_arr = builder.build();
    let field = variant_arr.field(field_name);
    (field, Arc::new(variant_arr.into_inner()))
}

/// Convert Log batch to Arrow RecordBatch using telemetry Arrow schema
pub fn logs_to_record_batch(logs: &[Log], schema: &Schema) -> Result<RecordBatch> {
    let arrow_schema = Arc::new(schema.clone());

    debug!("Converting {} logs to Arrow RecordBatch", logs.len());
    trace!("Arrow schema field count: {}", arrow_schema.fields().len());

    // Extract field definitions from schema to preserve field IDs
    let attributes_field = Arc::new(
        arrow_schema
            .field_with_name("attributes")
            .map_err(|e| anyhow::anyhow!("attributes field not found in schema: {}", e))?
            .clone(),
    );

    let resource_attributes_field = Arc::new(
        arrow_schema
            .field_with_name("resource_attributes")
            .map_err(|e| anyhow::anyhow!("resource_attributes field not found in schema: {}", e))?
            .clone(),
    );

    // Build arrays for each column
    let session_ids: ArrayRef = Arc::new(StringArray::from(
        logs.iter()
            .map(|l| l.session_id.as_deref())
            .collect::<Vec<_>>(),
    ));

    let timestamps: ArrayRef = Arc::new(TimestampNanosecondArray::from(
        logs.iter()
            .map(|l| l.timestamp.timestamp_nanos_opt().unwrap_or(0))
            .collect::<Vec<_>>(),
    ));

    let observed_timestamps: ArrayRef = Arc::new(TimestampNanosecondArray::from(
        logs.iter()
            .map(|l| {
                l.observed_timestamp
                    .map(|t| t.timestamp_nanos_opt().unwrap_or(0))
            })
            .collect::<Vec<_>>(),
    ));

    let severity_numbers: ArrayRef = Arc::new(Int32Array::from(
        logs.iter().map(|l| l.severity_number).collect::<Vec<_>>(),
    ));

    let severity_texts: ArrayRef = Arc::new(StringArray::from(
        logs.iter()
            .map(|l| l.severity_text.as_str())
            .collect::<Vec<_>>(),
    ));

    let bodies: ArrayRef = Arc::new(StringArray::from(
        logs.iter().map(|l| l.body.as_str()).collect::<Vec<_>>(),
    ));

    // Build attributes MAP(VARCHAR, VARCHAR)
    let filtered_attributes: Vec<HashMap<String, String>> = logs
        .iter()
        .map(|l| {
            l.attributes
                .iter()
                .filter(|(key, _)| !key.starts_with(crate::models::span::RESERVED_ATTRIBUTE_PREFIX))
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect()
        })
        .collect();
    let attributes_array = build_log_map_array(
        filtered_attributes.iter().collect::<Vec<_>>().as_slice(),
        &attributes_field,
    )?;

    // Build resource_attributes MAP(VARCHAR, VARCHAR)
    let resource_attributes_array = build_log_map_array(
        logs.iter()
            .map(|l| &l.resource_attributes)
            .collect::<Vec<_>>()
            .as_slice(),
        &resource_attributes_field,
    )?;

    let trace_ids: ArrayRef = Arc::new(StringArray::from(
        logs.iter()
            .map(|l| l.trace_id.as_deref())
            .collect::<Vec<_>>(),
    ));

    let span_ids: ArrayRef = Arc::new(StringArray::from(
        logs.iter()
            .map(|l| l.span_id.as_deref())
            .collect::<Vec<_>>(),
    ));

    let tenant_ids: ArrayRef = Arc::new(StringArray::from(
        logs.iter()
            .map(|l| l.workspace_id.as_deref())
            .collect::<Vec<_>>(),
    ));

    let day_values: Vec<_> = logs
        .iter()
        .map(|l| partition_day_from_event_time(l.timestamp))
        .collect();
    if let Some(first) = day_values.first() {
        if day_values.iter().any(|d| d != first) {
            let unique: std::collections::HashSet<_> = day_values.iter().copied().collect();
            return Err(anyhow::anyhow!(
                "All logs in a batch must share one calendar day for partition locality. Found {} days: {:?}",
                unique.len(),
                unique
            ));
        }
    }

    let agent_ids: Vec<Option<String>> = logs.iter().map(|l| l.agent_id.clone()).collect();
    let agent_names: Vec<Option<String>> = logs.iter().map(|l| l.agent_name.clone()).collect();
    let service_names: Vec<Option<String>> = logs.iter().map(resolve_log_service_name).collect();
    let attr_maps: Vec<&HashMap<String, String>> = logs.iter().map(|l| &l.attributes).collect();
    let promoted_arrays = build_promoted_columns_from_attribute_maps_with_overrides(
        &attr_maps,
        &arrow_schema,
        LOGS_BASE_FIELDS,
        &[
            ("agent_id", agent_ids.as_slice()),
            ("agent_name", agent_names.as_slice()),
            ("service_name", service_names.as_slice()),
        ],
    );

    let mut arrays = vec![
        session_ids,
        timestamps,
        observed_timestamps,
        severity_numbers,
        severity_texts,
        bodies,
        attributes_array,
        resource_attributes_array,
        trace_ids,
        span_ids,
        tenant_ids,
    ];
    arrays.extend(promoted_arrays);

    let record_batch = RecordBatch::try_new(arrow_schema, arrays)?;

    debug!(
        "Created Arrow RecordBatch with {} rows for logs",
        record_batch.num_rows()
    );
    Ok(record_batch)
}

fn resolve_log_service_name(log: &Log) -> Option<String> {
    let pick = |map: &HashMap<String, String>, key: &str| {
        map.get(key)
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    };
    let reserved_key = format!(
        "{}service_name",
        crate::models::span::RESERVED_PROMOTED_ATTRIBUTE_PREFIX
    );
    pick(&log.attributes, &reserved_key)
        .or_else(|| pick(&log.attributes, "service_name"))
        .or_else(|| pick(&log.resource_attributes, "service.name"))
        .or_else(|| pick(&log.resource_attributes, "service_name"))
        .or_else(|| pick(&log.attributes, "service.name"))
        .or_else(|| pick(&log.attributes, "sp.app.id"))
        .or_else(|| pick(&log.resource_attributes, "sp.app.id"))
        .or_else(|| pick(&log.attributes, "appId"))
        .or_else(|| pick(&log.resource_attributes, "appId"))
        .or_else(|| pick(&log.attributes, "app_id"))
        .or_else(|| pick(&log.resource_attributes, "app_id"))
}

/// Build a MAP(VARCHAR, VARCHAR) array for log attribute columns.
fn build_log_map_array(
    maps: &[&HashMap<String, String>],
    map_field: &arrow::datatypes::FieldRef,
) -> Result<ArrayRef> {
    build_string_metadata_array(maps.iter().copied(), map_field)
}

fn build_reserved_metadata_array(
    spans: &[Span],
    key: &str,
    _field: &arrow::datatypes::FieldRef,
) -> Result<ArrayRef> {
    let default_json = if key == "__softprobe.links" {
        "[]"
    } else {
        "{}"
    };
    let encoded: Vec<String> = spans
        .iter()
        .map(|span| match span.attributes.get(key) {
            Some(raw) if serde_json::from_str::<Value>(raw).is_ok() => raw.clone(),
            Some(raw) => serde_json::json!({ "_raw": raw }).to_string(),
            None => default_json.to_string(),
        })
        .collect();
    Ok(Arc::new(StringArray::from(encoded)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::{Span, SpanEvent};
    use crate::storage::schema::tables::{OtlpLogsTable, ScoreTable};
    use arrow::array::TimestampNanosecondArray;
    use std::collections::HashMap;

    fn span_at(start_ns: i64, event_ns: i64) -> Span {
        Span {
            session_id: "session".into(),
            trace_id: "trace".into(),
            span_id: "span".into(),
            parent_span_id: None,
            app_id: "api".into(),
            organization_id: None,
            workspace_id: Some("tenant".into()),
            agent_id: None,
            agent_name: None,
            message_type: "GET /".into(),
            span_kind: Some("SPAN_KIND_SERVER".into()),
            timestamp: chrono::DateTime::from_timestamp_nanos(start_ns),
            end_timestamp: Some(chrono::DateTime::from_timestamp_nanos(
                start_ns + 2_000_000_001,
            )),
            attributes: HashMap::new(),
            resource_attributes: HashMap::from([
                ("service.name".into(), "api".into()),
                ("deployment.environment".into(), "prod".into()),
            ]),
            events: vec![SpanEvent {
                name: "exception".into(),
                timestamp: chrono::DateTime::from_timestamp_nanos(event_ns),
                attributes: HashMap::new(),
            }],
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
    fn traces_round_trip_nanosecond_timestamps_and_metadata_columns() {
        let start_ns = 1_700_000_000_000_000_001;
        let event_ns = 1_700_000_000_000_000_999;
        let batch = spans_to_record_batch(
            &[span_at(start_ns, event_ns)],
            &crate::storage::schema::tables::TraceTable::schema(),
        )
        .unwrap();

        let start = batch
            .column(9)
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .expect("trace timestamp must use nanoseconds");
        assert_eq!(start.value(0), start_ns);
        let events = batch
            .column(15)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("events must be staged as JSON text");
        let events: serde_json::Value = serde_json::from_str(events.value(0)).unwrap();
        assert_eq!(events[0]["name"], "exception");
        assert_eq!(
            events[0]["timestamp"],
            chrono::DateTime::from_timestamp_nanos(event_ns)
                .to_rfc3339_opts(chrono::SecondsFormat::Nanos, true)
        );
        assert_eq!(batch.schema().field(12).name(), "resource_attributes");
        assert_eq!(batch.schema().field(13).name(), "instrumentation_scope");
        assert_eq!(batch.schema().field(14).name(), "links");
    }

    #[test]
    fn spans_by_date_splits_midnight_straddle() {
        let schema = crate::storage::schema::tables::TraceTable::schema();
        // 2024-01-01 23:00 UTC and 2024-01-02 01:00 UTC
        let day1 = span_at(1_704_146_400_000_000_000, 1_704_146_400_000_000_001);
        let day2 = span_at(1_704_153_600_000_000_000, 1_704_153_600_000_000_001);
        let batches = spans_to_record_batches_by_date(vec![day1, day2], &schema).unwrap();
        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0].num_rows(), 1);
        assert_eq!(batches[1].num_rows(), 1);
        let one = spans_to_record_batches_by_date(
            vec![span_at(
                1_704_146_400_000_000_000,
                1_704_146_400_000_000_001,
            )],
            &schema,
        )
        .unwrap();
        assert_eq!(one.len(), 1);
    }

    fn log_at(timestamp_ns: i64, observed_timestamp_ns: Option<i64>, body: &str) -> Log {
        Log {
            session_id: None,
            timestamp: chrono::DateTime::from_timestamp_nanos(timestamp_ns),
            observed_timestamp: observed_timestamp_ns.map(chrono::DateTime::from_timestamp_nanos),
            severity_number: 9,
            severity_text: "INFO".into(),
            body: body.into(),
            attributes: HashMap::new(),
            resource_attributes: HashMap::new(),
            trace_id: None,
            span_id: None,
            workspace_id: Some("workspace-a".into()),
            agent_id: None,
            agent_name: None,
        }
    }

    #[test]
    fn logs_round_trip_nanosecond_timestamps() {
        let timestamp_ns = 1_700_000_000_000_000_001;
        let observed_timestamp_ns = 1_700_000_000_000_000_002;
        let batch = logs_to_record_batch(
            &[log_at(timestamp_ns, Some(observed_timestamp_ns), "one")],
            &OtlpLogsTable::schema(),
        )
        .unwrap();

        let timestamps = batch
            .column(1)
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .expect("log timestamp column must use nanoseconds");
        let observed_timestamps = batch
            .column(2)
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .expect("observed log timestamp column must use nanoseconds");

        assert_eq!(timestamps.value(0), timestamp_ns);
        assert_eq!(observed_timestamps.value(0), observed_timestamp_ns);
        let tenant_ids = batch
            .column_by_name("workspace_id")
            .expect("logs must carry workspace_id")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("workspace_id must be a string column");
        assert_eq!(tenant_ids.value(0), "workspace-a");
    }

    #[test]
    fn logs_preserve_distinct_timestamps_within_one_microsecond() {
        let first_ns = 1_700_000_000_000_000_001;
        let second_ns = 1_700_000_000_000_000_999;
        let batch = logs_to_record_batch(
            &[
                log_at(first_ns, None, "first"),
                log_at(second_ns, None, "second"),
            ],
            &OtlpLogsTable::schema(),
        )
        .unwrap();

        let timestamps = batch
            .column(1)
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .expect("log timestamp column must use nanoseconds");

        assert_eq!(timestamps.values(), &[first_ns, second_ns]);
    }

    #[test]
    fn traces_and_logs_populate_promoted_service_name_from_service_name_and_legacy_app_id() {
        let mut trace_legacy = span_at(1_700_000_000_000_000_001, 1_700_000_000_000_000_002);
        trace_legacy.app_id = "legacy-app".into();
        trace_legacy.resource_attributes.clear();

        let trace_batch = spans_to_record_batch(
            &[
                span_at(1_700_000_000_000_000_001, 1_700_000_000_000_000_002),
                trace_legacy,
            ],
            &crate::storage::schema::tables::TraceTable::schema(),
        )
        .unwrap();
        let trace_svcs = trace_batch
            .column_by_name("service_name")
            .expect("traces schema must have service_name")
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(trace_svcs.value(0), "api");
        assert_eq!(trace_svcs.value(1), "legacy-app");

        let mut log_otel = log_at(1_700_000_000_000_000_001, None, "otel");
        log_otel
            .resource_attributes
            .insert("service.name".into(), "svc-otel".into());
        let mut log_legacy = log_at(1_700_000_000_000_000_002, None, "legacy");
        log_legacy
            .resource_attributes
            .insert("appId".into(), "svc-legacy".into());

        let log_batch =
            logs_to_record_batch(&[log_otel, log_legacy], &OtlpLogsTable::schema()).unwrap();
        let log_svcs = log_batch
            .column_by_name("service_name")
            .expect("logs schema must have service_name")
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(log_svcs.value(0), "svc-otel");
        assert_eq!(log_svcs.value(1), "svc-legacy");
    }

    #[test]
    fn score_arrow_timestamp_keeps_nanoseconds() {
        let timestamp = chrono::DateTime::from_timestamp_nanos(1_800_000_000_123_456_789);
        let score = Score {
            score_id: "score-1".into(),
            timestamp,
            trace_id: Some("trace-1".into()),
            span_id: None,
            session_id: None,
            name: "quality".into(),
            data_type: ScoreDataType::Numeric,
            numeric_value: Some(0.9),
            string_value: None,
            boolean_value: None,
            source: ScoreSource::Evaluator,
            comment: None,
            config_id: None,
            author_id: None,
            metadata: HashMap::new(),
            workspace_id: None,
        };
        let batch = scores_to_record_batch(&[score], &ScoreTable::schema()).unwrap();
        let timestamps = batch
            .column(1)
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .expect("score timestamp column must use nanoseconds");
        assert_eq!(
            timestamps.value(0),
            timestamp.timestamp_nanos_opt().unwrap()
        );
    }

    #[test]
    fn direct_variant_attributes_match_json_variant_roundtrip() {
        use parquet_variant::Variant;
        use parquet_variant_compute::{json_to_variant, VariantArray};

        let mut span = span_at(1_700_000_000_000_000_000, 1_700_000_000_000_000_001);
        span.attributes.insert("http.method".into(), "GET".into());
        span.attributes
            .insert("__softprobe.links".into(), r#"[{"traceId":"abc"}]"#.into());
        span.attributes.insert(
            "gen_ai.usage".into(),
            format!(
                r#"{}{{"input_tokens":42,"ok":true,"tags":["a",1]}}"#,
                crate::models::NESTED_JSON_PREFIX
            ),
        );
        span.attributes
            .insert("opaque.dot".into(), "sp.json:hello".into());
        span.attributes
            .insert("opaque.dash".into(), "sp-json:hello".into());

        let schema = crate::storage::schema::tables::TraceTable::schema();
        let json_batch = spans_to_record_batch(&[span.clone()], &schema).unwrap();
        let variant_batches = spans_to_variant_record_batches_by_date(vec![span], &schema).unwrap();
        assert_eq!(variant_batches.len(), 1);
        let direct_batch = &variant_batches[0];

        let expected_attrs = json_to_variant(json_batch.column(11)).unwrap();
        let actual_attrs = VariantArray::try_new(direct_batch.column(11).as_ref()).unwrap();
        let actual_val = actual_attrs.value(0);
        let actual_obj = actual_val.as_object().unwrap();
        let expected_val = expected_attrs.value(0);
        let expected_obj = expected_val.as_object().unwrap();
        assert_eq!(actual_obj.get("http.method"), Some(Variant::from("GET")));
        assert_eq!(actual_obj.get("__softprobe.links"), None);
        assert_eq!(
            actual_obj
                .get("gen_ai.usage")
                .unwrap()
                .as_object()
                .unwrap()
                .get("input_tokens"),
            expected_obj
                .get("gen_ai.usage")
                .unwrap()
                .as_object()
                .unwrap()
                .get("input_tokens")
        );

        let expected_res = json_to_variant(json_batch.column(12)).unwrap();
        let actual_res = VariantArray::try_new(direct_batch.column(12).as_ref()).unwrap();
        let actual_res_val = actual_res.value(0);
        let expected_res_val = expected_res.value(0);
        assert_eq!(
            actual_res_val.as_object().unwrap().get("service.name"),
            expected_res_val.as_object().unwrap().get("service.name")
        );
    }
}
