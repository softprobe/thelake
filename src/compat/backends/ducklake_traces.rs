//! Typed DuckLake trace query backend for the Tempo adapter.

use super::traces::{
    persisted_status_code_numeric_value, visible_span_attributes, TraceAttribute, TraceData,
    TraceEvent, TraceLookupBounds, TraceQueryBackend, TraceSearchHit, TraceSearchRequest,
    TraceServiceStats, TraceSpan, TraceSpanSet, TraceSpanSummary,
};
use crate::compat::errors::{CompatError, CompatErrorCode};
use crate::compat::projection::tempo::{project_tempo_link_attributes, project_tempo_tags};
use crate::compat::tempo::traceql::{is_numeric_field, TraceField, TracePredicate, TraceSelector};
use crate::compat::workspace::CompatWorkspaceContext;
use crate::query::{QueryEngine, QueryResult};
use crate::sql::tempo::{
    scan_reached_cap, tag_event_link_rows_sql, tag_names_map_keys_sql, tag_values_sql,
    trace_scan_cap, trace_scan_sql,
};
use crate::sql::trusted::TrustedSql;
use crate::storage::schema::attribute_map::attribute_map_json_to_string_map;
use async_trait::async_trait;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

pub struct DuckLakeTraceBackend {
    query: Arc<QueryEngine>,
    tag_index: Option<crate::tag_index::TagIndexReader>,
}

impl DuckLakeTraceBackend {
    pub fn new(query: Arc<QueryEngine>) -> Self {
        Self {
            query,
            tag_index: None,
        }
    }

    pub fn with_tag_index(
        query: Arc<QueryEngine>,
        tag_index: crate::tag_index::TagIndexReader,
    ) -> Self {
        Self {
            query,
            tag_index: Some(tag_index),
        }
    }

    async fn execute(
        &self,
        ctx: &CompatWorkspaceContext,
        trusted: TrustedSql,
    ) -> Result<QueryResult, CompatError> {
        if ctx.remaining().is_zero() {
            return Err(deadline());
        }
        match tokio::time::timeout(ctx.remaining(), self.query.execute_trusted(trusted)).await {
            Err(_) => Err(deadline()),
            Ok(Ok(result)) => Ok(result),
            Ok(Err(err)) => {
                let message = err.to_string();
                if message.contains("Table with name traces does not exist") {
                    Ok(QueryResult {
                        columns: Vec::new(),
                        rows: Vec::new(),
                        row_count: 0,
                    })
                } else if message.starts_with("Interrupt Error")
                    || message.contains("DuckDB query cancelled")
                {
                    Err(deadline())
                } else {
                    Err(CompatError::new(
                        CompatErrorCode::BadRequest,
                        format!("trace query failed: {message}"),
                    ))
                }
            }
        }
    }

    async fn scan(
        &self,
        ctx: &CompatWorkspaceContext,
        request: &TraceSearchRequest,
        trace_id: Option<&str>,
    ) -> Result<Vec<TraceSpan>, CompatError> {
        Ok(self
            .scan_with_match_flags(ctx, request, trace_id)
            .await?
            .into_iter()
            .map(|(span, _)| span)
            .collect())
    }

    async fn scan_with_match_flags(
        &self,
        ctx: &CompatWorkspaceContext,
        request: &TraceSearchRequest,
        trace_id: Option<&str>,
    ) -> Result<Vec<(TraceSpan, Option<bool>)>, CompatError> {
        if let (Some(start), Some(end)) = (request.start_ns, request.end_ns) {
            if start == end {
                return Ok(Vec::new());
            }
        }
        let trusted = trace_scan_sql(request.scan_params(), trace_id)
            .map_err(|msg| CompatError::new(CompatErrorCode::BadRequest, msg))?;
        let result = self.execute(ctx, trusted).await?;
        let scan_cap = trace_scan_cap(request.limit);
        if scan_reached_cap(result.rows.len(), scan_cap) {
            return Err(CompatError::new(
                CompatErrorCode::LimitExceeded,
                format!(
                    "trace scan reaches bounded scan cap {} before post-filtering",
                    scan_cap
                ),
            ));
        }
        parse_rows_with_match_flags(&result)
    }

    fn tags_for(&self, span: &TraceSpan, max_tags: usize) -> BTreeMap<String, String> {
        let mut resource = span
            .resource_attributes
            .iter()
            .map(|attribute| (attribute.key.clone(), attribute.value.clone()))
            .collect::<HashMap<_, _>>();
        if let Some(service) = &span.service_name {
            resource
                .entry("service.name".into())
                .or_insert_with(|| service.clone());
        }
        let attributes = visible_span_attributes(span)
            .iter()
            .map(|attribute| (attribute.key.clone(), attribute.value.clone()))
            .collect::<HashMap<_, _>>();
        let mut additional = HashMap::new();
        for event in &span.events {
            for attribute in &event.attributes {
                additional.insert(attribute.key.clone(), attribute.value.clone());
            }
        }
        additional.extend(project_tempo_link_attributes(&span.links));
        project_tempo_tags(&resource, &attributes, &additional, max_tags)
    }

    fn matches_tags(
        &self,
        span: &TraceSpan,
        suppression_flags: &crate::payload_policy::ObservationSuppressionFlags,
        request: &TraceSearchRequest,
    ) -> bool {
        if request.tags.is_empty() {
            return true;
        }
        let tags = self.tags_for(span, usize::MAX);
        request.tags.iter().all(|(key, expected)| {
            if key.starts_with(crate::models::span::RESERVED_ATTRIBUTE_PREFIX)
                || crate::payload_policy::PayloadPolicy::should_scrub_attribute_bag_key(
                    suppression_flags,
                    key,
                )
            {
                return false;
            }
            tags.get(key)
                .map(|actual| {
                    actual
                        .to_ascii_lowercase()
                        .contains(&expected.to_ascii_lowercase())
                })
                .unwrap_or(false)
        })
    }

    #[cfg(test)]
    fn matches_selector(selector: &TraceSelector, span: &TraceSpan) -> bool {
        let flags = compute_trace_span_suppression_flags(span);
        Self::matches_selector_with_flags(selector, span, &flags)
    }

    fn matches_selector_with_flags(
        selector: &TraceSelector,
        span: &TraceSpan,
        suppression_flags: &crate::payload_policy::ObservationSuppressionFlags,
    ) -> bool {
        match selector {
            TraceSelector::All => true,
            TraceSelector::Predicate(predicate) => {
                Self::matches_predicate(predicate, span, suppression_flags)
            }
            TraceSelector::And(left, right) => {
                Self::matches_selector_with_flags(left, span, suppression_flags)
                    && Self::matches_selector_with_flags(right, span, suppression_flags)
            }
            TraceSelector::Or(left, right) => {
                Self::matches_selector_with_flags(left, span, suppression_flags)
                    || Self::matches_selector_with_flags(right, span, suppression_flags)
            }
        }
    }

    fn matches_predicate(
        predicate: &TracePredicate,
        span: &TraceSpan,
        suppression_flags: &crate::payload_policy::ObservationSuppressionFlags,
    ) -> bool {
        use crate::compat::tempo::traceql::{canonical_status_code, is_status_field};

        let (field, operation, expected) = match predicate {
            TracePredicate::Eq(field, value) => (field, "eq", value),
            TracePredicate::NotEq(field, value) => (field, "ne", value),
            TracePredicate::Regex(field, value) => (field, "regex", value),
            TracePredicate::NotRegex(field, value) => (field, "not_regex", value),
            TracePredicate::Greater(field, value) => (field, "gt", value),
            TracePredicate::GreaterOrEqual(field, value) => (field, "gte", value),
            TracePredicate::Less(field, value) => (field, "lt", value),
            TracePredicate::LessOrEqual(field, value) => (field, "lte", value),
        };
        // Defense-in-depth §4.1.C suppression guard for ALL payload, Target, and internal
        // `__softprobe.*` predicates across Span, Unscoped, Resource, and Instrumentation scopes
        // (R4/R5 P0-07, P1-21). Evaluated against pre-scrub `suppression_flags` so summary rows
        // (which omit `events`) retain `__softprobe.omitted.*` knowledge for `!=` / `!~`!
        if let TraceField::Span(key)
        | TraceField::Unscoped(key)
        | TraceField::Resource(key)
        | TraceField::Instrumentation(key) = field
        {
            if key.starts_with(crate::models::span::RESERVED_ATTRIBUTE_PREFIX)
                || crate::payload_policy::PayloadPolicy::should_scrub_attribute_bag_key(
                    suppression_flags,
                    key,
                )
            {
                return false;
            }
        }
        let actual = field_value(field, span);
        if is_status_field(field) {
            // R7 P1-23: Exact 1:1 missing-value parity with SQL (`src/sql/tempo/mod.rs:914-960`):
            // - On missing status (`None`), `=`, `!=`, `=~`, `>`, `>=`, `<`, `<=` are ALL `false`
            //   (matching SQL `{missing_guard} AND ...`).
            // - On missing status (`None`), `!~` coerces to `""` (`!re.is_match("")`), matching
            //   SQL `COALESCE(CAST(actual AS VARCHAR), '')`.
            let Some(actual_val) = actual.as_deref() else {
                return if operation == "not_regex" {
                    let matched = regex::Regex::new(expected.as_str())
                        .ok()
                        .map(|re| re.is_match(""))
                        .unwrap_or(false);
                    !matched
                } else {
                    false
                };
            };
            let actual_code = canonical_status_code(actual_val);
            let expected_code = canonical_status_code(expected.as_str());
            match operation {
                "eq" => matches!((actual_code, expected_code), (Some(a), Some(e)) if a == e),
                "ne" => matches!((actual_code, expected_code), (Some(a), Some(e)) if a != e),
                "regex" | "not_regex" => {
                    let canonical_name = match actual_code {
                        Some(0) => "unset",
                        Some(1) => "ok",
                        Some(2) => "error",
                        _ => actual_val,
                    };
                    let matched = regex::Regex::new(expected.as_str())
                        .ok()
                        .map(|re| re.is_match(actual_val) || re.is_match(canonical_name))
                        .unwrap_or(false);
                    if operation == "regex" {
                        matched
                    } else {
                        !matched
                    }
                }
                "gt" | "gte" | "lt" | "lte" => match (actual_code, expected_code) {
                    (Some(a), Some(e)) => match operation {
                        "gt" => a > e,
                        "gte" => a >= e,
                        "lt" => a < e,
                        _ => a <= e,
                    },
                    _ => false,
                },
                _ => false,
            }
        } else if is_kind_field(field) {
            let actual_kind = actual
                .as_deref()
                .and_then(crate::models::canonical_tempo_kind_value);
            let expected_kind = crate::models::canonical_tempo_kind_value(expected.as_str());
            match operation {
                "eq" => actual_kind.is_some() && actual_kind == expected_kind,
                "ne" => actual_kind.is_some() && actual_kind != expected_kind,
                "regex" => actual_kind
                    .as_deref()
                    .and_then(|value| {
                        regex::Regex::new(expected.as_str())
                            .ok()
                            .map(|re| re.is_match(value))
                    })
                    .unwrap_or(false),
                "not_regex" => {
                    let matched = regex::Regex::new(expected.as_str())
                        .ok()
                        .map(|re| re.is_match(actual_kind.as_deref().unwrap_or("")))
                        .unwrap_or(false);
                    !matched
                }
                "gt" | "gte" | "lt" | "lte" => {
                    let right = expected_kind.as_deref().unwrap_or(expected.as_str());
                    actual_kind.as_deref().is_some_and(|left| match operation {
                        "gt" => left > right,
                        "gte" => left >= right,
                        "lt" => left < right,
                        _ => left <= right,
                    })
                }
                _ => false,
            }
        } else {
            match operation {
                "eq" => actual.as_deref() == Some(expected.as_str()),
                "ne" => actual
                    .as_deref()
                    .is_some_and(|value| value != expected.as_str()),
                "regex" => actual
                    .as_deref()
                    .and_then(|value| {
                        regex::Regex::new(expected.as_str())
                            .ok()
                            .map(|re| re.is_match(value))
                    })
                    .unwrap_or(false),
                // Align Stage 3 `!~` missing-attribute semantics 1:1 with SQL
                // (`src/sql/tempo/mod.rs:921-931`, R6 P1-23):
                // - Physical HTTP body aliases on Span/Unscoped require a non-null body (`IS NOT NULL`).
                // - All other attributes (including Resource/Instrumentation/Span metadata) coerce
                //   missing values to `""` (`COALESCE(CAST(actual AS VARCHAR), '')`), so `!~ "^$"`
                //   is `false` on missing values while `!~ ".+"` / `!~ "foo"` is `true`.
                "not_regex" => {
                    let is_http_body_field = matches!(
                        field,
                        TraceField::Span(key) | TraceField::Unscoped(key)
                            if crate::payload_policy::PayloadPolicy::is_http_body_alias(key)
                    );
                    if is_http_body_field {
                        actual.as_deref().is_some_and(|value| {
                            regex::Regex::new(expected.as_str())
                                .ok()
                                .is_some_and(|re| !re.is_match(value))
                        })
                    } else {
                        let matched = regex::Regex::new(expected.as_str())
                            .ok()
                            .map(|re| re.is_match(actual.as_deref().unwrap_or("")))
                            .unwrap_or(false);
                        !matched
                    }
                }
                "gt" | "gte" | "lt" | "lte" => actual
                    .as_deref()
                    .and_then(|value| compare_value(field, value, expected.as_str()))
                    .map(|ordering| match operation {
                        "gt" => ordering.is_gt(),
                        "gte" => ordering.is_ge(),
                        "lt" => ordering.is_lt(),
                        _ => ordering.is_le(),
                    })
                    .unwrap_or(false),
                _ => false,
            }
        }
    }

    async fn event_link_tags(
        &self,
        ctx: &CompatWorkspaceContext,
        bounds: TraceLookupBounds,
    ) -> Result<Vec<(String, String)>, CompatError> {
        // §4.2 & G7: Ordinary tag discovery MUST NOT scan `events` VARIANT column; only `links` is scanned.
        let trusted =
            tag_event_link_rows_sql(bounds.start_ns, bounds.end_ns, ctx.limits.max_series)
                .map_err(|msg| CompatError::new(CompatErrorCode::BadRequest, msg))?;
        let result = self.execute(ctx, trusted).await?;
        if result.rows.is_empty() {
            return Ok(Vec::new());
        }
        let links_col = result.columns.iter().position(|c| c == "links");
        let mut pairs = Vec::new();
        for (row_index, row) in result.rows.iter().enumerate() {
            if let Some(value) = optional_cell(row, links_col, row_index, "links")? {
                let links = parse_links(value, row_index)?;
                for (key, val) in project_tempo_link_attributes(&links) {
                    if crate::payload_policy::PayloadPolicy::allow_read_tag_value(&key, &val) {
                        pairs.push((key, val));
                    }
                }
            }
        }
        Ok(pairs)
    }
}

const TRAILING_WINDOW_SLACK_NS: i64 = 120_000_000_000;

fn trailing_tag_index_min_last_seen_ns(bounds: TraceLookupBounds, now_ns: i64) -> Option<i64> {
    if let Some(end) = bounds.end_ns {
        if end < now_ns.saturating_sub(TRAILING_WINDOW_SLACK_NS) {
            return None;
        }
    }
    Some(bounds.start_ns.map_or(i64::MIN, |start| {
        start.saturating_sub(crate::tag_index::TAG_FLUSH_WINDOW_NS)
    }))
}

async fn try_read_tag_values(
    tag_index: Option<&crate::tag_index::TagIndexReader>,
    tag: &str,
    bounds: TraceLookupBounds,
    limit: usize,
) -> Option<Vec<String>> {
    let reader = tag_index?;
    let now_ns = chrono::Utc::now().timestamp_nanos_opt().unwrap_or(i64::MAX);
    let min_last_seen_ns = trailing_tag_index_min_last_seen_ns(bounds, now_ns)?;
    match reader.list_values(tag, min_last_seen_ns, limit).await {
        Ok(values) => Some(values),
        Err(err) => {
            tracing::warn!(error = %err, "tag_value_index read failed; falling back to DuckLake scan");
            None
        }
    }
}

async fn try_read_tag_index(
    tag_index: Option<&crate::tag_index::TagIndexReader>,
    bounds: TraceLookupBounds,
    max_series: usize,
) -> Option<Vec<String>> {
    let reader = tag_index?;
    let now_ns = chrono::Utc::now().timestamp_nanos_opt().unwrap_or(i64::MAX);
    let min_last_seen_ns = trailing_tag_index_min_last_seen_ns(bounds, now_ns)?;
    match reader.list_since(min_last_seen_ns, max_series).await {
        Ok(Some(tags)) => Some(tags),
        Ok(None) => None,
        Err(err) => {
            tracing::warn!(error = %err, "tag_index read failed; falling back to DuckLake scan");
            None
        }
    }
}

async fn should_scan_event_link_tags(
    tag_index: Option<&crate::tag_index::TagIndexReader>,
    tag: &str,
) -> bool {
    let Some(reader) = tag_index else {
        return true;
    };
    match reader.source_mask(tag).await {
        Ok(Some(mask)) => (mask & crate::tag_index::TAG_SOURCE_EVENT_OR_LINK) != 0,
        Ok(None) => true,
        Err(err) => {
            tracing::warn!(error = %err, "tag_index source_mask failed; scanning event/link tags");
            true
        }
    }
}

#[async_trait]
impl TraceQueryBackend for DuckLakeTraceBackend {
    async fn get_trace(
        &self,
        ctx: &CompatWorkspaceContext,
        trace_id: &str,
        bounds: TraceLookupBounds,
    ) -> Result<Option<TraceData>, CompatError> {
        let request = TraceSearchRequest {
            tags: BTreeMap::new(),
            selector: None,
            min_duration_ns: None,
            max_duration_ns: None,
            start_ns: bounds.start_ns,
            end_ns: bounds.end_ns,
            limit: ctx.limits.max_series,
        };
        let mut spans = self.scan(ctx, &request, Some(trace_id)).await?;
        if spans.is_empty() {
            return Ok(None);
        }
        for span in &mut spans {
            apply_observation_suppression_to_trace_span(span);
        }
        Ok(Some(TraceData { spans }))
    }

    async fn search(
        &self,
        ctx: &CompatWorkspaceContext,
        request: TraceSearchRequest,
    ) -> Result<Vec<TraceSearchHit>, CompatError> {
        let spans_with_flags = self.scan_with_match_flags(ctx, &request, None).await?;
        let mut by_trace: BTreeMap<
            String,
            Vec<(
                TraceSpan,
                Option<bool>,
                crate::payload_policy::ObservationSuppressionFlags,
            )>,
        > = BTreeMap::new();
        for (mut span, sql_matched) in spans_with_flags {
            let suppression_flags = compute_trace_span_suppression_flags(&span);
            apply_observation_suppression_to_trace_span_with_flags(&mut span, &suppression_flags);
            by_trace.entry(span.trace_id.clone()).or_default().push((
                span,
                sql_matched,
                suppression_flags,
            ));
        }

        let mut hits = Vec::new();
        for (trace_id, span_pairs) in by_trace {
            let spans: Vec<&TraceSpan> = span_pairs.iter().map(|(s, _, _)| s).collect();
            let matched_spans = span_pairs
                .iter()
                .filter_map(|(span, sql_matched, suppression_flags)| {
                    // R8 P1-23: Always trust the SQL per-row `sql_matched_filter` whenever the
                    // filtered SQL template computed it, eliminating pure-vs-mixed split-brain!
                    // Fall back to Stage 3 Rust evaluation only when no SQL match flag is present
                    // (e.g. unfiltered scans or unit tests).
                    let matched = if let Some(flag) = sql_matched {
                        *flag
                    } else {
                        self.matches_tags(span, suppression_flags, &request)
                            && request
                                .selector
                                .as_ref()
                                .map(|selector| {
                                    Self::matches_selector_with_flags(
                                        selector,
                                        span,
                                        suppression_flags,
                                    )
                                })
                                .unwrap_or(true)
                    };
                    matched.then_some(span)
                })
                .collect::<Vec<_>>();
            if matched_spans.is_empty() {
                continue;
            }
            let start = spans
                .iter()
                .map(|span| span.start_time_unix_nano)
                .min()
                .unwrap_or(0);
            let end = spans
                .iter()
                .map(|span| span.end_time_unix_nano.unwrap_or(span.start_time_unix_nano))
                .max()
                .unwrap_or(start);
            let duration = end.saturating_sub(start);
            if request.min_duration_ns.is_some_and(|min| duration < min)
                || request.max_duration_ns.is_some_and(|max| duration > max)
            {
                continue;
            }
            let span_ids = spans
                .iter()
                .map(|span| span.span_id.as_str())
                .collect::<BTreeSet<_>>();
            let root = spans
                .iter()
                .copied()
                .find(|span| span.parent_span_id.is_none())
                .or_else(|| {
                    spans.iter().copied().find(|span| {
                        span.parent_span_id
                            .as_deref()
                            .is_some_and(|pid| !span_ids.contains(pid))
                    })
                })
                .or_else(|| spans.first().copied());
            let orphan_parent = root.and_then(|span| {
                span.parent_span_id
                    .as_deref()
                    .filter(|pid| !span_ids.contains(*pid))
            });
            let owned_spans: Vec<TraceSpan> = spans.iter().map(|s| (*s).clone()).collect();
            let service_stats = summarize_service_stats(&owned_spans);
            let span_set = build_span_set(&matched_spans, root, orphan_parent);
            hits.push(TraceSearchHit {
                trace_id,
                root_service_name: root.and_then(|span| span.service_name.clone()),
                root_trace_name: root.map(|span| span.name.clone()),
                start_time_unix_nano: start,
                duration_ms: duration / 1_000_000,
                service_stats,
                span_set,
            });
        }
        if hits.len() > request.limit {
            hits.sort_by(|left, right| {
                right
                    .start_time_unix_nano
                    .cmp(&left.start_time_unix_nano)
                    .then_with(|| right.trace_id.cmp(&left.trace_id))
            });
            hits.truncate(request.limit);
        }
        hits.sort_by(|left, right| {
            left.start_time_unix_nano
                .cmp(&right.start_time_unix_nano)
                .then_with(|| left.trace_id.cmp(&right.trace_id))
        });
        Ok(hits)
    }

    async fn search_tags(
        &self,
        ctx: &CompatWorkspaceContext,
        bounds: TraceLookupBounds,
    ) -> Result<Vec<String>, CompatError> {
        if let (Some(start), Some(end)) = (bounds.start_ns, bounds.end_ns) {
            if start == end {
                return Ok(Vec::new());
            }
            if start > end {
                return Err(CompatError::new(
                    CompatErrorCode::BadRequest,
                    "`start` must be <= `end`",
                ));
            }
        }
        if let Some(tags) =
            try_read_tag_index(self.tag_index.as_ref(), bounds, ctx.limits.max_series).await
        {
            // Gate 3 defense-in-depth read filtering (§4.2).
            let filtered = tags
                .into_iter()
                .filter(|k| crate::payload_policy::PayloadPolicy::allow_read_tag_key(k))
                .take(ctx.limits.max_series)
                .collect();
            return Ok(filtered);
        }
        let trusted = tag_names_map_keys_sql(bounds.start_ns, bounds.end_ns, ctx.limits.max_series)
            .map_err(|msg| CompatError::new(CompatErrorCode::BadRequest, msg))?;
        let result = self.execute(ctx, trusted).await?;
        let mut names = BTreeSet::new();
        for row in &result.rows {
            if let Some(key) = row.first().and_then(cell_string) {
                if key != crate::models::span::INSTRUMENTATION_SCOPE_ATTRIBUTE
                    && key != crate::models::span::LINKS_ATTRIBUTE
                    && crate::payload_policy::PayloadPolicy::allow_read_tag_key(&key)
                {
                    names.insert(key);
                }
            }
        }
        for (key, _) in self.event_link_tags(ctx, bounds).await? {
            if crate::payload_policy::PayloadPolicy::allow_read_tag_key(&key) {
                names.insert(key);
            }
        }
        Ok(names.into_iter().take(ctx.limits.max_series).collect())
    }

    async fn search_tag_values(
        &self,
        ctx: &CompatWorkspaceContext,
        tag: &str,
        bounds: TraceLookupBounds,
    ) -> Result<Vec<String>, CompatError> {
        if let (Some(start), Some(end)) = (bounds.start_ns, bounds.end_ns) {
            if start == end {
                return Ok(Vec::new());
            }
            if start > end {
                return Err(CompatError::new(
                    CompatErrorCode::BadRequest,
                    "`start` must be <= `end`",
                ));
            }
        }
        // Gate 3 defense-in-depth read filtering (§4.2): blocked payload/target/status keys return empty.
        if !crate::payload_policy::PayloadPolicy::allow_read_tag_key(tag) {
            return Ok(Vec::new());
        }
        if let Some(values) =
            try_read_tag_values(self.tag_index.as_ref(), tag, bounds, ctx.limits.max_series).await
        {
            let filtered = values
                .into_iter()
                .filter(|v| crate::payload_policy::PayloadPolicy::allow_read_tag_value(tag, v))
                .take(ctx.limits.max_series)
                .collect();
            return Ok(filtered);
        }
        let trusted = tag_values_sql(tag, bounds.start_ns, bounds.end_ns, ctx.limits.max_series)
            .map_err(|msg| CompatError::new(CompatErrorCode::BadRequest, msg))?;
        let result = self.execute(ctx, trusted).await?;
        let mut values = BTreeSet::new();
        for row in &result.rows {
            if let Some(value) = row.first().and_then(cell_string) {
                if crate::payload_policy::PayloadPolicy::allow_read_tag_value(tag, &value) {
                    values.insert(value);
                }
            }
        }
        if should_scan_event_link_tags(self.tag_index.as_ref(), tag).await {
            for (key, value) in self.event_link_tags(ctx, bounds).await? {
                if key == tag
                    && crate::payload_policy::PayloadPolicy::allow_read_tag_value(&key, &value)
                {
                    values.insert(value);
                }
            }
        }
        Ok(values.into_iter().take(ctx.limits.max_series).collect())
    }
}

fn span_is_payload_suppressed(span: &TraceSpan) -> bool {
    span.attributes.iter().any(|attr| {
        attr.key == crate::payload_policy::status_keys::PAYLOAD_CAPTURE
            && crate::payload_policy::PayloadPolicy::is_global_payload_suppressed_value(&attr.value)
    })
}

fn compute_trace_span_suppression_flags(
    span: &TraceSpan,
) -> crate::payload_policy::ObservationSuppressionFlags {
    use crate::payload_policy::{
        canonical_events, status_keys, ObservationSuppressionFlags, PayloadPolicy,
    };
    let mut flags = ObservationSuppressionFlags {
        global_suppressed: span_is_payload_suppressed(span),
        headers_disabled: span.attributes.iter().any(|attr| {
            attr.key == status_keys::PAYLOAD_HEADERS_CAPTURE
                && PayloadPolicy::is_headers_capture_disabled_value(&attr.value)
        }),
        ..Default::default()
    };
    for attr in &span.attributes {
        flags.merge_internal_omission_flag(&attr.key, &attr.value);
    }

    // Pass 1: aggregate side-specific suppression decisions across ALL Events first (R3/R4/R5 P0-04).
    let mut mq_total = 0usize;
    let mut mq_omitted = 0usize;
    for ev in &span.events {
        let body_omitted = ev.attributes.iter().any(|attr| {
            attr.key == status_keys::PAYLOAD_OMITTED_REASON && !attr.value.trim().is_empty()
        });
        let hdr_omitted = ev.attributes.iter().any(|attr| {
            attr.key == status_keys::PAYLOAD_HEADERS_OMITTED_REASON && !attr.value.trim().is_empty()
        });
        match ev.name.as_str() {
            canonical_events::HTTP_REQUEST => {
                flags.req_body_omitted |= body_omitted;
                flags.req_headers_omitted |= hdr_omitted;
            }
            canonical_events::HTTP_RESPONSE => {
                flags.resp_body_omitted |= body_omitted;
                flags.resp_headers_omitted |= hdr_omitted;
            }
            canonical_events::DB_QUERY => flags.db_body_omitted |= body_omitted,
            canonical_events::RPC_REQUEST => flags.rpc_req_body_omitted |= body_omitted,
            canonical_events::RPC_RESPONSE => flags.rpc_resp_body_omitted |= body_omitted,
            canonical_events::MESSAGING_MESSAGE => {
                mq_total += 1;
                if body_omitted {
                    mq_omitted += 1;
                }
            }
            _ => {}
        }
    }
    if mq_total > 0 && mq_omitted == mq_total {
        flags.mq_body_omitted = true;
    }
    flags
}

fn apply_observation_suppression_to_trace_span(span: &mut TraceSpan) {
    let flags = compute_trace_span_suppression_flags(span);
    apply_observation_suppression_to_trace_span_with_flags(span, &flags);
}

fn apply_observation_suppression_to_trace_span_with_flags(
    span: &mut TraceSpan,
    flags: &crate::payload_policy::ObservationSuppressionFlags,
) {
    use crate::payload_policy::{canonical_events, status_keys, PayloadPolicy};

    // Pass 2: scrub EVERY Event (canonical AND non-canonical/diagnostic) using aggregated flags + local omission.
    for ev in &mut span.events {
        let local_body_omitted = ev.attributes.iter().any(|attr| {
            attr.key == status_keys::PAYLOAD_OMITTED_REASON && !attr.value.trim().is_empty()
        });
        let local_hdr_omitted = ev.attributes.iter().any(|attr| {
            attr.key == status_keys::PAYLOAD_HEADERS_OMITTED_REASON && !attr.value.trim().is_empty()
        });
        ev.attributes
            .retain(|attr| !PayloadPolicy::should_scrub_attribute_bag_key(flags, &attr.key));
        if local_hdr_omitted {
            ev.attributes.retain(|attr| {
                attr.key != canonical_events::HTTP_REQUEST_HEADERS
                    && attr.key != canonical_events::HTTP_RESPONSE_HEADERS
            });
        }
        if local_body_omitted {
            ev.attributes.retain(|attr| {
                !PayloadPolicy::is_suppressed_request_body_or_target_key(&attr.key)
                    && !PayloadPolicy::is_suppressed_response_body_or_target_key(&attr.key)
                    && !PayloadPolicy::is_suppressed_db_payload_key(&attr.key)
                    && attr.key != canonical_events::RPC_REQUEST_BODY
                    && attr.key != canonical_events::RPC_RESPONSE_BODY
                    && attr.key != canonical_events::MESSAGING_MESSAGE_BODY
            });
        }
    }

    // Pass 3: scrub ALL exposed attribute bags (`attributes`, `resource_attributes`,
    // `instrumentation_scope`, `links`) and strip internal `__softprobe.omitted.*` flags.
    for bag in [&mut span.attributes, &mut span.resource_attributes] {
        bag.retain(|attr| {
            !crate::models::span::is_persisted_omission_attribute(&attr.key)
                && !PayloadPolicy::should_scrub_attribute_bag_key(flags, &attr.key)
        });
        for attr in bag.iter_mut() {
            if attr.key == crate::models::span::INSTRUMENTATION_SCOPE_ATTRIBUTE {
                if let Ok(mut parsed) = serde_json::from_str::<Value>(&attr.value) {
                    PayloadPolicy::scrub_instrumentation_scope_value(&mut parsed, flags);
                    if let Ok(reencoded) = serde_json::to_string(&parsed) {
                        attr.value = reencoded;
                    }
                }
            } else if attr.key == crate::models::span::LINKS_ATTRIBUTE {
                if let Ok(mut parsed) = serde_json::from_str::<Value>(&attr.value) {
                    PayloadPolicy::scrub_links_value(&mut parsed, flags);
                    if let Ok(reencoded) = serde_json::to_string(&parsed) {
                        attr.value = reencoded;
                    }
                }
            }
        }
    }
    if let Some(scope) = span.instrumentation_scope.as_mut() {
        PayloadPolicy::scrub_instrumentation_scope_value(scope, flags);
    }
    PayloadPolicy::scrub_links_slice(&mut span.links, flags);
}

fn cell_bool(value: &Value) -> Option<bool> {
    match value {
        Value::Bool(b) => Some(*b),
        Value::Number(n) => n.as_i64().map(|v| v != 0),
        Value::String(s) => match s.trim().to_ascii_lowercase().as_str() {
            "true" | "1" | "t" => Some(true),
            "false" | "0" | "f" => Some(false),
            _ => None,
        },
        _ => None,
    }
}

#[cfg(test)]
fn parse_rows(result: &QueryResult) -> Result<Vec<TraceSpan>, CompatError> {
    Ok(parse_rows_with_match_flags(result)?
        .into_iter()
        .map(|(span, _)| span)
        .collect())
}

fn parse_rows_with_match_flags(
    result: &QueryResult,
) -> Result<Vec<(TraceSpan, Option<bool>)>, CompatError> {
    if result.rows.is_empty() {
        return Ok(Vec::new());
    }

    let index = |name: &str| result.columns.iter().position(|column| column == name);
    let (
        Some(trace_id),
        Some(span_id),
        parent_span_id,
        Some(name),
        kind,
        Some(app_id),
        Some(start),
        end,
        attributes,
        resource_attributes,
        instrumentation_scope,
        links,
        status_code,
        status_message,
        events,
    ) = (
        index("trace_id"),
        index("span_id"),
        index("parent_span_id"),
        index("message_type"),
        index("span_kind"),
        index("app_id"),
        index("start_time_unix_nano"),
        index("end_time_unix_nano"),
        index("attributes"),
        index("resource_attributes"),
        index("instrumentation_scope"),
        index("links"),
        index("status_code"),
        index("status_message"),
        index("events"),
    )
    else {
        return Err(malformed_rows(
            "trace query result is missing required columns",
        ));
    };
    let agent_id_col = index("agent_id");
    let agent_name_col = index("agent_name");
    let session_id_col = index("session_id");
    let session_attr_col = index("session_attr_id");
    let sql_matched_col = index("sql_matched_filter");

    result
        .rows
        .iter()
        .enumerate()
        .map(|(row_index, row)| {
            let trace_id = required_string(row, trace_id, row_index, "trace_id")?;
            let span_id = required_string(row, span_id, row_index, "span_id")?;
            let name = required_string(row, name, row_index, "message_type")?;
            let start_time_unix_nano = required_i64(row, start, row_index, "start_time_unix_nano")?;
            let end_time_unix_nano = optional_i64(row, end, row_index, "end_timestamp")?;
            let mut attributes = optional_cell(row, attributes, row_index, "attributes")?
                .map(|value| parse_attributes(value, row_index, "attributes"))
                .transpose()?
                .unwrap_or_default();
            let mut resource_attributes =
                optional_cell(row, resource_attributes, row_index, "resource_attributes")?
                    .map(|value| parse_attributes(value, row_index, "resource_attributes"))
                    .transpose()?
                    .unwrap_or_default();
            let row_agent_id = agent_id_col
                .and_then(|idx| row.get(idx))
                .and_then(cell_string)
                .filter(|v| !v.is_empty());
            let row_session_id = session_id_col
                .and_then(|idx| row.get(idx))
                .and_then(cell_string)
                .unwrap_or_default();
            if let Some(aid) = row_agent_id {
                if !resource_attributes.iter().any(|a| a.key == "sp.agent.id") {
                    resource_attributes.push(TraceAttribute {
                        key: "sp.agent.id".into(),
                        value: aid,
                    });
                }
            }
            if let Some(aname) = agent_name_col
                .and_then(|idx| row.get(idx))
                .and_then(cell_string)
                .filter(|v| !v.is_empty())
            {
                if !resource_attributes.iter().any(|a| a.key == "agent.name") {
                    resource_attributes.push(TraceAttribute {
                        key: "agent.name".into(),
                        value: aname.clone(),
                    });
                }
                if !resource_attributes.iter().any(|a| a.key == "sp.agent.name") {
                    resource_attributes.push(TraceAttribute {
                        key: "sp.agent.name".into(),
                        value: aname,
                    });
                }
            }
            if !resource_attributes.is_empty() {
                resource_attributes.sort_by(|left, right| left.key.cmp(&right.key));
            }
            let stored_session = (!row_session_id.is_empty())
                .then_some(row_session_id)
                .or_else(|| {
                    session_attr_col
                        .and_then(|idx| row.get(idx))
                        .and_then(cell_string)
                        .filter(|v| !v.is_empty())
                });
            if let Some(sid) = stored_session {
                upsert_attribute(&mut attributes, "sp.session.id", sid);
            }
            let sql_matched = sql_matched_col
                .and_then(|idx| row.get(idx))
                .and_then(cell_bool);
            Ok((
                TraceSpan {
                    trace_id,
                    span_id,
                    parent_span_id: parent_span_id
                        .and_then(|idx| row.get(idx))
                        .and_then(cell_string)
                        .filter(|v| !v.is_empty()),
                    name,
                    kind: kind.and_then(|idx| row.get(idx)).and_then(cell_string),
                    start_time_unix_nano,
                    end_time_unix_nano,
                    attributes,
                    resource_attributes,
                    instrumentation_scope: optional_cell(
                        row,
                        instrumentation_scope,
                        row_index,
                        "instrumentation_scope",
                    )?
                    .map(|value| parse_json_object(value, row_index, "instrumentation_scope"))
                    .transpose()?,
                    status_code: status_code
                        .and_then(|idx| row.get(idx))
                        .and_then(cell_string),
                    status_message: status_message
                        .and_then(|idx| row.get(idx))
                        .and_then(cell_string),
                    links: optional_cell(row, links, row_index, "links")?
                        .map(|value| parse_links(value, row_index))
                        .transpose()?
                        .unwrap_or_default(),
                    events: optional_cell(row, events, row_index, "events")?
                        .map(|value| parse_events(value, start_time_unix_nano, row_index))
                        .transpose()?
                        .unwrap_or_default(),
                    service_name: row.get(app_id).and_then(cell_string),
                },
                sql_matched,
            ))
        })
        .collect()
}

fn required_string(
    row: &[Value],
    column: usize,
    row_index: usize,
    field: &str,
) -> Result<String, CompatError> {
    match row.get(column) {
        Some(Value::String(value)) if !value.is_empty() => Ok(value.clone()),
        _ => Err(malformed_row(row_index, field)),
    }
}

fn required_i64(
    row: &[Value],
    column: usize,
    row_index: usize,
    field: &str,
) -> Result<i64, CompatError> {
    row.get(column)
        .and_then(cell_i64)
        .ok_or_else(|| malformed_row(row_index, field))
}

fn optional_cell<'a>(
    row: &'a [Value],
    column: Option<usize>,
    row_index: usize,
    field: &str,
) -> Result<Option<&'a Value>, CompatError> {
    let Some(column) = column else {
        return Ok(None);
    };
    match row.get(column) {
        Some(Value::Null) => Ok(None),
        Some(Value::String(value)) if value.is_empty() || value.trim() == "null" => Ok(None),
        Some(value) => Ok(Some(value)),
        None => Err(malformed_row(row_index, field)),
    }
}

fn optional_i64(
    row: &[Value],
    column: Option<usize>,
    row_index: usize,
    field: &str,
) -> Result<Option<i64>, CompatError> {
    optional_cell(row, column, row_index, field)?
        .map(|value| cell_i64(value).ok_or_else(|| malformed_row(row_index, field)))
        .transpose()
}

fn malformed_row(row_index: usize, field: &str) -> CompatError {
    malformed_rows(format!(
        "trace query row {row_index} has invalid required field '{field}'"
    ))
}

fn malformed_rows(message: impl Into<String>) -> CompatError {
    CompatError::new(CompatErrorCode::BadRequest, message)
}

fn parse_attributes(
    value: &Value,
    row_index: usize,
    field: &str,
) -> Result<Vec<TraceAttribute>, CompatError> {
    let value = parse_json_object(value, row_index, field)?;
    let mut values = attribute_map_json_to_string_map(&value)
        .into_iter()
        .filter(|(key, _)| {
            key != crate::models::span::INSTRUMENTATION_SCOPE_ATTRIBUTE
                && key != crate::models::span::LINKS_ATTRIBUTE
        })
        .map(|(key, value)| TraceAttribute { key, value })
        .collect::<Vec<_>>();
    values.sort_by(|left, right| left.key.cmp(&right.key));
    Ok(values)
}

fn parse_events(
    value: &Value,
    fallback_timestamp: i64,
    row_index: usize,
) -> Result<Vec<TraceEvent>, CompatError> {
    let value = strict_json_value(value, row_index, "events")?;
    let Value::Array(events) = value else {
        return Err(malformed_row(row_index, "events"));
    };
    events
        .into_iter()
        .map(|event| {
            let Value::Object(event) = event else {
                return Err(malformed_row(row_index, "events"));
            };
            let name = event
                .get("name")
                .and_then(|value| match value {
                    Value::String(value) if !value.is_empty() => Some(value.clone()),
                    _ => None,
                })
                .ok_or_else(|| malformed_row(row_index, "events"))?;
            let timestamp_unix_nano = event
                .get("timestamp")
                .and_then(|value| parse_timestamp_value(value, fallback_timestamp))
                .ok_or_else(|| malformed_row(row_index, "events"))?;
            let attributes = event
                .get("attributes")
                .filter(|value| !value.is_null())
                .map(|value| parse_attributes(value, row_index, "events"))
                .transpose()?
                .unwrap_or_default();
            Ok(TraceEvent {
                name,
                timestamp_unix_nano,
                attributes,
            })
        })
        .collect()
}

fn parse_json_object(value: &Value, row_index: usize, field: &str) -> Result<Value, CompatError> {
    let value = strict_json_value(value, row_index, field)?;
    let value = crate::storage::schema::parse_projected_json_value(value);
    if value.is_object() {
        Ok(value)
    } else {
        Err(malformed_row(row_index, field))
    }
}

fn strict_json_value(value: &Value, row_index: usize, field: &str) -> Result<Value, CompatError> {
    match value {
        Value::String(text) => {
            serde_json::from_str(text).map_err(|_| malformed_row(row_index, field))
        }
        other => Ok(other.clone()),
    }
}

fn upsert_attribute(attributes: &mut Vec<TraceAttribute>, key: &str, value: String) {
    if let Some(existing) = attributes.iter_mut().find(|a| a.key == key) {
        existing.value = value;
    } else {
        attributes.push(TraceAttribute {
            key: key.to_string(),
            value,
        });
        attributes.sort_by(|left, right| left.key.cmp(&right.key));
    }
}

fn is_http_body_helper(span: &TraceSpan) -> bool {
    span.name == "softprobe.http.body.capture"
        || span
            .attributes
            .iter()
            .any(|a| a.key == "sp.observation.type" && a.value == "http_body")
}

fn is_error_span(span: &TraceSpan) -> bool {
    span.status_code
        .as_deref()
        .and_then(persisted_status_code_numeric_value)
        == Some(2)
        || span.attributes.iter().any(|a| {
            matches!(
                a.key.as_str(),
                "http.response.status_code" | "http.status_code"
            ) && a.value.parse::<i64>().is_ok_and(|code| code >= 500)
        })
}

fn summarize_service_stats(spans: &[TraceSpan]) -> BTreeMap<String, TraceServiceStats> {
    let non_helper = spans
        .iter()
        .filter(|span| !is_http_body_helper(span))
        .collect::<Vec<_>>();
    let source = if non_helper.is_empty() {
        spans.iter().collect::<Vec<_>>()
    } else {
        non_helper
    };
    let mut stats = BTreeMap::<String, TraceServiceStats>::new();
    for span in source {
        let service = span
            .service_name
            .as_deref()
            .filter(|s| !s.is_empty())
            .unwrap_or("unknown");
        let entry = stats.entry(service.to_string()).or_default();
        entry.span_count += 1;
        if is_error_span(span) {
            entry.error_count += 1;
        }
    }
    stats
}

fn build_span_set(
    matched_spans: &[&TraceSpan],
    root: Option<&TraceSpan>,
    orphan_parent: Option<&str>,
) -> TraceSpanSet {
    let non_helper_matched = matched_spans
        .iter()
        .copied()
        .filter(|span| !is_http_body_helper(span))
        .collect::<Vec<_>>();
    let candidates = if non_helper_matched.is_empty() {
        matched_spans.to_vec()
    } else {
        non_helper_matched
    };
    let matched = candidates.len();
    let mut chosen: Vec<&TraceSpan> = Vec::with_capacity(3);
    if let Some(root_span) = root {
        chosen.push(root_span);
    }
    for span in candidates.iter().copied().filter(|s| is_error_span(s)) {
        if chosen.len() >= 3 {
            break;
        }
        if !chosen
            .iter()
            .any(|existing| existing.span_id == span.span_id)
        {
            chosen.push(span);
        }
    }
    for span in &candidates {
        if chosen.len() >= 3 {
            break;
        }
        if !chosen
            .iter()
            .any(|existing| existing.span_id == span.span_id)
        {
            chosen.push(span);
        }
    }
    let summaries = chosen
        .into_iter()
        .map(|span| {
            let is_root = root.is_some_and(|r| r.span_id == span.span_id);
            let mut attrs = BTreeMap::<String, String>::new();
            if let Some(svc) = span.service_name.as_deref().filter(|s| !s.is_empty()) {
                attrs.insert("service.name".into(), svc.to_string());
            }
            for attr in &span.resource_attributes {
                if is_summary_safe_attribute(&attr.key, &attr.value) {
                    attrs.insert(attr.key.clone(), attr.value.clone());
                }
            }
            for attr in visible_span_attributes(span) {
                if is_summary_safe_attribute(&attr.key, &attr.value) {
                    attrs.insert(attr.key, attr.value);
                }
            }
            if is_root {
                if let Some(pid) = orphan_parent {
                    attrs.insert("sp.orphan_parent_span_id".into(), pid.to_string());
                }
            }
            TraceSpanSummary {
                span_id: span.span_id.clone(),
                name: span.name.clone(),
                start_time_unix_nano: span.start_time_unix_nano,
                duration_nanos: span
                    .end_time_unix_nano
                    .unwrap_or(span.start_time_unix_nano)
                    .saturating_sub(span.start_time_unix_nano),
                attributes: attrs
                    .into_iter()
                    .map(|(key, value)| TraceAttribute { key, value })
                    .collect(),
            }
        })
        .collect();
    TraceSpanSet {
        spans: summaries,
        matched,
    }
}

fn is_summary_safe_attribute(key: &str, value: &str) -> bool {
    value.len() <= 256 && crate::payload_policy::PayloadPolicy::allow_read_tag_key(key)
}

fn span_or_session_attr(span: &TraceSpan, key: &str) -> Option<String> {
    span.attributes
        .iter()
        .find(|attribute| attribute.key == key)
        .map(|attribute| attribute.value.clone())
        .or_else(|| {
            if key == "session.id" {
                span.attributes
                    .iter()
                    .find(|attribute| attribute.key == "sp.session.id")
                    .map(|attribute| attribute.value.clone())
            } else if key == "sp.session.id" {
                span.attributes
                    .iter()
                    .find(|attribute| attribute.key == "session.id")
                    .map(|attribute| attribute.value.clone())
            } else {
                None
            }
        })
}

fn is_kind_field(field: &TraceField) -> bool {
    matches!(
        field,
        TraceField::Intrinsic(key) if matches!(key.as_str(), "kind" | "span:kind" | "span.kind")
    )
}

fn field_value(field: &TraceField, span: &TraceSpan) -> Option<String> {
    match field {
        TraceField::Span(key) | TraceField::Unscoped(key)
            if key == "status_code" || key == "status" =>
        {
            span_status_code_value(span)
        }
        TraceField::Span(key) => span_or_session_attr(span, key),
        TraceField::Unscoped(key) => {
            if matches!(
                key.as_str(),
                "agent.name" | "gen_ai.agent.name" | "sp.agent.name"
            ) {
                unscoped_agent_name_value(span)
            } else {
                span_or_session_attr(span, key)
                    .or_else(|| {
                        span.resource_attributes
                            .iter()
                            .find(|attribute| attribute.key == *key)
                            .map(|attribute| attribute.value.clone())
                    })
                    .or_else(|| {
                        (key == "service.name")
                            .then(|| span.service_name.clone())
                            .flatten()
                    })
            }
        }
        TraceField::Resource(key) => {
            if matches!(
                key.as_str(),
                "agent.name" | "gen_ai.agent.name" | "sp.agent.name"
            ) {
                resource_agent_name_value(span)
            } else {
                span.resource_attributes
                    .iter()
                    .find(|attribute| attribute.key == *key)
                    .map(|attribute| attribute.value.clone())
                    .or_else(|| {
                        (key == "service.name")
                            .then(|| span.service_name.clone())
                            .flatten()
                    })
            }
        }
        TraceField::Instrumentation(key) => {
            instrumentation_scope_value(span.instrumentation_scope.as_ref(), key)
        }
        TraceField::Intrinsic(key) => match key.as_str() {
            "name" | "span:name" | "span.name" => Some(span.name.clone()),
            "kind" | "span:kind" | "span.kind" => span.kind.clone(),
            "status" | "span:status" | "span.status" => {
                span.status_code.clone().filter(|s| !s.is_empty())
            }
            "status_code" | "span:status_code" | "span.status_code" => span_status_code_value(span),
            "statusMessage" | "span:statusMessage" | "span.statusMessage" => {
                span.status_message.clone()
            }
            "duration" | "span:duration" | "span.duration" | "traceDuration" | "trace:duration"
            | "trace.duration" => Some(
                span.end_time_unix_nano
                    .unwrap_or(span.start_time_unix_nano)
                    .saturating_sub(span.start_time_unix_nano)
                    .to_string(),
            ),
            _ => None,
        },
    }
}

fn resource_agent_name_value(span: &TraceSpan) -> Option<String> {
    ["agent.name", "gen_ai.agent.name", "sp.agent.name"]
        .iter()
        .find_map(|alias| {
            span.resource_attributes
                .iter()
                .find(|attribute| attribute.key == *alias)
                .map(|attribute| attribute.value.clone())
        })
}

fn unscoped_agent_name_value(span: &TraceSpan) -> Option<String> {
    ["agent.name", "gen_ai.agent.name", "sp.agent.name"]
        .iter()
        .find_map(|alias| {
            span.attributes
                .iter()
                .find(|attribute| attribute.key == *alias)
                .or_else(|| {
                    span.resource_attributes
                        .iter()
                        .find(|attribute| attribute.key == *alias)
                })
                .map(|attribute| attribute.value.clone())
        })
}

fn span_status_code_value(span: &TraceSpan) -> Option<String> {
    span.attributes
        .iter()
        .find(|attribute| attribute.key == "status_code")
        .or_else(|| {
            span.attributes
                .iter()
                .find(|attribute| attribute.key == "status")
        })
        .map(|attribute| attribute.value.clone())
        .or_else(|| span.status_code.clone().filter(|s| !s.is_empty()))
}

fn instrumentation_scope_value(scope: Option<&Value>, key: &str) -> Option<String> {
    let scope = scope?;
    match key {
        "name" | "version" => scope
            .get(key)
            .and_then(|value| value.as_str())
            .map(str::to_string),
        _ => None,
    }
}

fn compare_value(field: &TraceField, actual: &str, expected: &str) -> Option<std::cmp::Ordering> {
    if is_numeric_field(field) {
        let actual = if is_persisted_status_code_field(field) {
            persisted_status_code_numeric_value(actual)?.to_string()
        } else {
            actual.to_string()
        };
        return actual
            .parse::<i64>()
            .ok()?
            .partial_cmp(&expected.parse::<i64>().ok()?);
    }
    if crate::compat::tempo::traceql::is_duration_field(field) {
        return actual
            .parse::<i64>()
            .ok()?
            .partial_cmp(&crate::compat::tempo::traceql::parse_duration_ns(expected)?);
    }
    Some(actual.cmp(expected))
}

fn is_persisted_status_code_field(field: &TraceField) -> bool {
    crate::compat::tempo::traceql::is_status_field(field)
}

fn parse_timestamp_value(value: &Value, _fallback: i64) -> Option<i64> {
    match value {
        Value::Number(number) => number.as_i64(),
        Value::String(value) => chrono::DateTime::parse_from_rfc3339(value)
            .ok()
            .and_then(|timestamp| timestamp.timestamp_nanos_opt())
            .or_else(|| {
                ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%dT%H:%M:%S%.f"]
                    .into_iter()
                    .find_map(|format| {
                        chrono::NaiveDateTime::parse_from_str(value, format)
                            .ok()
                            .and_then(|timestamp| timestamp.and_utc().timestamp_nanos_opt())
                    })
            })
            .or_else(|| value.parse::<i64>().ok()),
        _ => None,
    }
}

fn parse_links(value: &Value, row_index: usize) -> Result<Vec<Value>, CompatError> {
    let value = strict_json_value(value, row_index, "links")?;
    // MAP(VARCHAR,VARCHAR) storage: empty maps CAST to `{}`; JSON arrays that
    // cannot flatten are stored under `_raw` by `reserved_json_to_string_map`.
    let value = unwrap_map_encoded_json_array(value);
    match value {
        Value::Array(values) if values.iter().all(Value::is_object) => Ok(values),
        Value::Object(map) if map.is_empty() => Ok(Vec::new()),
        _ => Err(malformed_row(row_index, "links")),
    }
}

/// Recover a JSON array from MAP-bag encoding (`{}` or `{ "_raw": "<json>" }`).
fn unwrap_map_encoded_json_array(value: Value) -> Value {
    let Value::Object(mut map) = value else {
        return value;
    };
    if map.is_empty() {
        return Value::Array(Vec::new());
    }
    if map.len() == 1 {
        if let Some(raw) = map.remove("_raw") {
            let parsed = crate::storage::schema::parse_projected_json_value(raw);
            return match parsed {
                Value::Array(_) => parsed,
                Value::String(text) => serde_json::from_str(&text).unwrap_or(Value::String(text)),
                other => other,
            };
        }
    }
    Value::Object(map)
}

fn cell_string(value: &Value) -> Option<String> {
    match value {
        Value::Null => None,
        Value::String(value) => Some(value.clone()),
        other => Some(other.to_string()),
    }
}

fn cell_i64(value: &Value) -> Option<i64> {
    match value {
        Value::Number(number) => number.as_i64(),
        Value::String(value) => value.parse::<i64>().ok(),
        _ => None,
    }
}

fn deadline() -> CompatError {
    CompatError::new(CompatErrorCode::LimitExceeded, "query deadline exceeded")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compat::errors::CompatErrorCode;

    #[test]
    fn selector_matches_span_and_resource_intrinsics() {
        let span = TraceSpan {
            trace_id: "t".into(),
            span_id: "s".into(),
            parent_span_id: None,
            name: "GET /users".into(),
            kind: Some("SPAN_KIND_SERVER".into()),
            start_time_unix_nano: 10,
            end_time_unix_nano: Some(20),
            attributes: vec![TraceAttribute {
                key: "http.method".into(),
                value: "GET".into(),
            }],
            status_code: Some("STATUS_CODE_OK".into()),
            status_message: None,
            events: Vec::new(),
            service_name: Some("api".into()),
            resource_attributes: vec![TraceAttribute {
                key: "deployment.environment".into(),
                value: "prod".into(),
            }],
            instrumentation_scope: Some(serde_json::json!({"name": "otel-rust"})),
            links: vec![serde_json::json!({"traceId": "linked", "spanId": "span"})],
        };
        let selector = crate::compat::tempo::traceql::parse_traceql(
            r#"{ resource.service.name = "api" && span.http.method =~ "G.*" }"#,
        )
        .unwrap();
        assert!(DuckLakeTraceBackend::matches_selector(&selector, &span));

        let selector = crate::compat::tempo::traceql::parse_traceql(
            r#"{ instrumentation.name = "otel-rust" }"#,
        )
        .unwrap();
        assert!(DuckLakeTraceBackend::matches_selector(&selector, &span));

        let mut numeric_span = span.clone();
        numeric_span.status_code = Some("500".into());
        let selector =
            crate::compat::tempo::traceql::parse_traceql(r#"{ status_code >= 500 }"#).unwrap();
        assert!(DuckLakeTraceBackend::matches_selector(
            &selector,
            &numeric_span
        ));
    }

    #[test]
    fn numeric_status_code_intrinsic_aliases_match() {
        let span = TraceSpan {
            trace_id: "t".into(),
            span_id: "s".into(),
            parent_span_id: None,
            name: "root".into(),
            kind: None,
            start_time_unix_nano: 1,
            end_time_unix_nano: Some(2),
            attributes: Vec::new(),
            status_code: Some("500".into()),
            status_message: None,
            events: Vec::new(),
            service_name: None,
            resource_attributes: Vec::new(),
            instrumentation_scope: None,
            links: Vec::new(),
        };

        for query in [
            r#"{ status_code >= 500 }"#,
            r#"{ span:status_code >= 500 }"#,
            r#"{ span.status_code >= 500 }"#,
        ] {
            let selector = crate::compat::tempo::traceql::parse_traceql(query).unwrap();
            assert!(
                DuckLakeTraceBackend::matches_selector(&selector, &span),
                "query should match: {query}"
            );
        }
    }

    #[test]
    fn status_and_duration_filters_match_in_memory() {
        let error_span = TraceSpan {
            trace_id: "t1".into(),
            span_id: "s1".into(),
            parent_span_id: None,
            name: "checkout".into(),
            kind: Some("SPAN_KIND_SERVER".into()),
            start_time_unix_nano: 1_000_000_000,
            end_time_unix_nano: Some(2_500_000_000), // 1.5s duration
            attributes: Vec::new(),
            status_code: Some("STATUS_CODE_ERROR".into()),
            status_message: Some("timeout".into()),
            events: Vec::new(),
            service_name: Some("api".into()),
            resource_attributes: Vec::new(),
            instrumentation_scope: None,
            links: Vec::new(),
        };

        let ok_span = TraceSpan {
            trace_id: "t2".into(),
            span_id: "s2".into(),
            parent_span_id: None,
            name: "query".into(),
            kind: Some("SPAN_KIND_CLIENT".into()),
            start_time_unix_nano: 1_000_000_000,
            end_time_unix_nano: Some(1_100_000_000), // 100ms duration
            attributes: Vec::new(),
            status_code: Some("STATUS_CODE_OK".into()),
            status_message: None,
            events: Vec::new(),
            service_name: Some("api".into()),
            resource_attributes: Vec::new(),
            instrumentation_scope: None,
            links: Vec::new(),
        };

        // Status filters
        for query in [
            r#"{ status = error }"#,
            r#"{ status = "error" }"#,
            r#"{ status = "ERROR" }"#,
            r#"{ status != ok }"#,
            r#"{ span:status = error }"#,
            r#"{ span.status = error }"#,
            r#"{ status_code = 2 }"#,
            r#"{ span.status_code >= 2 }"#,
        ] {
            let selector = crate::compat::tempo::traceql::parse_traceql(query).unwrap();
            assert!(
                DuckLakeTraceBackend::matches_selector(&selector, &error_span),
                "error span should match: {query}"
            );
            assert!(
                !DuckLakeTraceBackend::matches_selector(&selector, &ok_span),
                "ok span should NOT match error query: {query}"
            );
        }

        // OK status filters
        for query in [
            r#"{ status = ok }"#,
            r#"{ status = "ok" }"#,
            r#"{ status = "OK" }"#,
            r#"{ status != error }"#,
            r#"{ span.status = ok }"#,
            r#"{ status_code = 1 }"#,
        ] {
            let selector = crate::compat::tempo::traceql::parse_traceql(query).unwrap();
            assert!(
                DuckLakeTraceBackend::matches_selector(&selector, &ok_span),
                "ok span should match: {query}"
            );
            assert!(
                !DuckLakeTraceBackend::matches_selector(&selector, &error_span),
                "error span should NOT match ok query: {query}"
            );
        }

        // Duration filters
        let slow_sel =
            crate::compat::tempo::traceql::parse_traceql(r#"{ duration >= 1.5s }"#).unwrap();
        assert!(DuckLakeTraceBackend::matches_selector(
            &slow_sel,
            &error_span
        ));
        assert!(!DuckLakeTraceBackend::matches_selector(&slow_sel, &ok_span));

        let fast_sel =
            crate::compat::tempo::traceql::parse_traceql(r#"{ duration < 500ms }"#).unwrap();
        assert!(!DuckLakeTraceBackend::matches_selector(
            &fast_sel,
            &error_span
        ));
        assert!(DuckLakeTraceBackend::matches_selector(&fast_sel, &ok_span));
    }

    #[test]
    fn numeric_status_code_intrinsics_share_span_alias_field_value() {
        let span = TraceSpan {
            trace_id: "t".into(),
            span_id: "s".into(),
            parent_span_id: None,
            name: "root".into(),
            kind: None,
            start_time_unix_nano: 1,
            end_time_unix_nano: Some(2),
            attributes: vec![TraceAttribute {
                key: "status_code".into(),
                value: "500".into(),
            }],
            status_code: Some("STATUS_CODE_OK".into()),
            status_message: None,
            events: Vec::new(),
            service_name: None,
            resource_attributes: Vec::new(),
            instrumentation_scope: None,
            links: Vec::new(),
        };

        for query in [
            r#"{ status_code >= 500 }"#,
            r#"{ span:status_code >= 500 }"#,
            r#"{ span.status_code >= 500 }"#,
        ] {
            let selector = crate::compat::tempo::traceql::parse_traceql(query).unwrap();
            assert!(
                DuckLakeTraceBackend::matches_selector(&selector, &span),
                "query should use the same post-filter field value: {query}"
            );
        }
    }

    #[test]
    fn pure_status_intrinsic_ignores_custom_status_attribute_while_scoped_aliases_read_attribute() {
        let span = TraceSpan {
            trace_id: "t".into(),
            span_id: "s".into(),
            parent_span_id: None,
            name: "root".into(),
            kind: None,
            start_time_unix_nano: 1,
            end_time_unix_nano: Some(2),
            attributes: vec![TraceAttribute {
                key: "status".into(),
                value: "error".into(),
            }],
            status_code: Some("STATUS_CODE_OK".into()),
            status_message: None,
            events: Vec::new(),
            service_name: None,
            resource_attributes: Vec::new(),
            instrumentation_scope: None,
            links: Vec::new(),
        };

        for intrinsic_ok in [r#"{ status = ok }"#, r#"{ span:status = ok }"#] {
            let selector = crate::compat::tempo::traceql::parse_traceql(intrinsic_ok).unwrap();
            assert!(
                DuckLakeTraceBackend::matches_selector(&selector, &span),
                "OTLP status intrinsic must read scalar status_code: {intrinsic_ok}"
            );
        }
        for intrinsic_err in [r#"{ status = error }"#, r#"{ span:status = error }"#] {
            let selector = crate::compat::tempo::traceql::parse_traceql(intrinsic_err).unwrap();
            assert!(
                !DuckLakeTraceBackend::matches_selector(&selector, &span),
                "OTLP status intrinsic must not be shadowed by custom attributes['status']: {intrinsic_err}"
            );
        }
        for scoped_err in [r#"{ span.status = error }"#, r#"{ .status = error }"#] {
            let selector = crate::compat::tempo::traceql::parse_traceql(scoped_err).unwrap();
            assert!(
                DuckLakeTraceBackend::matches_selector(&selector, &span),
                "scoped .status / span.status should match custom attribute: {scoped_err}"
            );
        }
    }

    #[test]
    fn persisted_otlp_error_status_is_numeric_for_span_status_code() {
        let span = TraceSpan {
            trace_id: "t".into(),
            span_id: "s".into(),
            parent_span_id: None,
            name: "root".into(),
            kind: None,
            start_time_unix_nano: 1,
            end_time_unix_nano: Some(2),
            attributes: Vec::new(),
            status_code: Some("ERROR".into()),
            status_message: None,
            events: Vec::new(),
            service_name: None,
            resource_attributes: Vec::new(),
            instrumentation_scope: None,
            links: Vec::new(),
        };

        let numeric =
            crate::compat::tempo::traceql::parse_traceql(r#"{ span.status_code >= 2 }"#).unwrap();
        assert!(DuckLakeTraceBackend::matches_selector(&numeric, &span));

        let exact_status =
            crate::compat::tempo::traceql::parse_traceql(r#"{ status = "ERROR" }"#).unwrap();
        assert!(DuckLakeTraceBackend::matches_selector(&exact_status, &span));
    }

    #[test]
    fn resource_predicates_use_all_resource_attributes() {
        let span = TraceSpan {
            trace_id: "t".into(),
            span_id: "s".into(),
            parent_span_id: None,
            name: "root".into(),
            kind: None,
            start_time_unix_nano: 1,
            end_time_unix_nano: Some(2),
            attributes: Vec::new(),
            status_code: None,
            status_message: None,
            events: Vec::new(),
            service_name: Some("api".into()),
            resource_attributes: vec![TraceAttribute {
                key: "deployment.environment".into(),
                value: "prod".into(),
            }],
            instrumentation_scope: None,
            links: Vec::new(),
        };
        let selector = crate::compat::tempo::traceql::parse_traceql(
            r#"{ resource.deployment.environment = "prod" }"#,
        )
        .unwrap();
        assert!(DuckLakeTraceBackend::matches_selector(&selector, &span));
    }

    #[test]
    fn parses_duckdb_json_timestamp_without_timezone() {
        assert_eq!(
            parse_timestamp_value(&Value::String("2023-11-14 22:13:21.123456789".into()), 0,),
            Some(1_700_000_001_123_456_789)
        );
    }

    #[test]
    fn malformed_required_trace_rows_return_an_explicit_error() {
        let result = QueryResult {
            columns: vec![
                "trace_id".into(),
                "span_id".into(),
                "parent_span_id".into(),
                "message_type".into(),
                "span_kind".into(),
                "app_id".into(),
                "start_time_unix_nano".into(),
                "end_time_unix_nano".into(),
                "attributes".into(),
                "resource_attributes".into(),
                "instrumentation_scope".into(),
                "links".into(),
                "status_code".into(),
                "status_message".into(),
                "events".into(),
            ],
            rows: vec![vec![
                Value::String("trace".into()),
                Value::String("span".into()),
                Value::Null,
                Value::String("root".into()),
                Value::Null,
                Value::String("api".into()),
                Value::String("not-a-timestamp".into()),
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
            ]],
            row_count: 1,
        };

        let err = match parse_rows(&result) {
            Ok(_) => panic!("malformed rows must not be dropped"),
            Err(err) => err,
        };
        assert_eq!(err.code, CompatErrorCode::BadRequest);
        assert!(err.message.contains("start_time_unix_nano"));
    }

    #[test]
    fn parse_rows_synthesizes_agent_name_and_session_id_without_agent_id() {
        let result = QueryResult {
            columns: vec![
                "trace_id".into(),
                "span_id".into(),
                "parent_span_id".into(),
                "message_type".into(),
                "span_kind".into(),
                "app_id".into(),
                "start_time_unix_nano".into(),
                "end_time_unix_nano".into(),
                "attributes".into(),
                "resource_attributes".into(),
                "instrumentation_scope".into(),
                "links".into(),
                "status_code".into(),
                "status_message".into(),
                "events".into(),
                "agent_id".into(),
                "agent_name".into(),
                "session_id".into(),
                "session_attr_id".into(),
            ],
            rows: vec![vec![
                Value::String("trace".into()),
                Value::String("span".into()),
                Value::Null,
                Value::String("root".into()),
                Value::Null,
                Value::String("api".into()),
                Value::Number(10.into()),
                Value::Number(20.into()),
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::String(String::new()),
                Value::String("planner-agent".into()),
                Value::String("ses-ws-1".into()),
                Value::Null,
            ]],
            row_count: 1,
        };

        let span = parse_rows(&result)
            .expect("workspace-key row")
            .pop()
            .expect("span");
        assert!(
            span.resource_attributes
                .iter()
                .any(|a| a.key == "agent.name" && a.value == "planner-agent"),
            "missing agent.name in resource_attributes: {:?}",
            span.resource_attributes
        );
        assert!(
            span.attributes
                .iter()
                .any(|a| a.key == "sp.session.id" && a.value == "ses-ws-1"),
            "missing sp.session.id in attributes: {:?}",
            span.attributes
        );
    }

    #[tokio::test]
    async fn empty_query_result_is_valid_empty_trace_data_for_encoders() {
        let result = QueryResult {
            columns: Vec::new(),
            rows: Vec::new(),
            row_count: 0,
        };

        let spans = parse_rows(&result).expect("empty result");
        assert!(spans.is_empty());

        let data = TraceData { spans };
        assert_eq!(
            crate::compat::tempo::encode::trace_v1_response(&data, 1024)
                .expect("v1 response")
                .status(),
            axum::http::StatusCode::OK
        );
        assert_eq!(
            crate::compat::tempo::encode::trace_v2_response(&data, 1024)
                .expect("v2 response")
                .status(),
            axum::http::StatusCode::OK
        );
    }

    #[test]
    fn older_trace_schema_without_optional_columns_uses_defaults() {
        let result = QueryResult {
            columns: vec![
                "trace_id".into(),
                "span_id".into(),
                "message_type".into(),
                "app_id".into(),
                "start_time_unix_nano".into(),
            ],
            rows: vec![vec![
                Value::String("trace".into()),
                Value::String("span".into()),
                Value::String("root".into()),
                Value::String("api".into()),
                Value::Number(10.into()),
            ]],
            row_count: 1,
        };

        let span = parse_rows(&result)
            .expect("legacy schema")
            .pop()
            .expect("legacy span");
        assert_eq!(span.end_time_unix_nano, None);
        assert!(span.attributes.is_empty());
        assert!(span.resource_attributes.is_empty());
        assert_eq!(span.instrumentation_scope, None);
        assert!(span.links.is_empty());
        assert!(span.events.is_empty());
        assert_eq!(span.service_name.as_deref(), Some("api"));
    }

    fn valid_trace_result() -> QueryResult {
        QueryResult {
            columns: vec![
                "trace_id".into(),
                "span_id".into(),
                "parent_span_id".into(),
                "message_type".into(),
                "span_kind".into(),
                "app_id".into(),
                "start_time_unix_nano".into(),
                "end_time_unix_nano".into(),
                "attributes".into(),
                "resource_attributes".into(),
                "instrumentation_scope".into(),
                "links".into(),
                "status_code".into(),
                "status_message".into(),
                "events".into(),
            ],
            rows: vec![vec![
                Value::String("trace".into()),
                Value::String("span".into()),
                Value::Null,
                Value::String("root".into()),
                Value::Null,
                Value::String("api".into()),
                Value::Number(10.into()),
                Value::Number(20.into()),
                Value::String(r#"{"http.status_code":"2"}"#.into()),
                Value::String(r#"{"service.name":"api"}"#.into()),
                Value::String(r#"{"name":"scope"}"#.into()),
                Value::String("[]".into()),
                Value::String("OK".into()),
                Value::Null,
                Value::String(r#"[{"name":"event","timestamp":20,"attributes":{}}]"#.into()),
            ]],
            row_count: 1,
        }
    }

    #[test]
    fn null_and_empty_optional_trace_fields_are_absent() {
        let optional_fields = [
            ("end_time_unix_nano", "end_timestamp"),
            ("attributes", "attributes"),
            ("resource_attributes", "resource_attributes"),
            ("instrumentation_scope", "instrumentation_scope"),
            ("links", "links"),
            ("events", "events"),
        ];

        for (column_name, field) in optional_fields {
            for value in [
                Value::Null,
                Value::String(String::new()),
                Value::String("null".into()),
            ] {
                let mut result = valid_trace_result();
                let column = result
                    .columns
                    .iter()
                    .position(|column| column == column_name)
                    .expect("test field column");
                result.rows[0][column] = value;

                let span = parse_rows(&result)
                    .unwrap_or_else(|err| panic!("{field} should be absent: {err:?}"))
                    .pop()
                    .expect("test span");
                match field {
                    "end_timestamp" => assert_eq!(span.end_time_unix_nano, None),
                    "attributes" => assert!(span.attributes.is_empty()),
                    "resource_attributes" => assert!(span.resource_attributes.is_empty()),
                    "instrumentation_scope" => assert_eq!(span.instrumentation_scope, None),
                    "links" => assert!(span.links.is_empty()),
                    "events" => assert!(span.events.is_empty()),
                    _ => unreachable!("test field must be handled"),
                }
            }
        }
    }

    #[test]
    fn map_encoded_empty_and_raw_links_round_trip() {
        let mut empty = valid_trace_result();
        let links_col = empty
            .columns
            .iter()
            .position(|c| c == "links")
            .expect("links");
        empty.rows[0][links_col] = Value::String("{}".into());
        let span = parse_rows(&empty)
            .expect("empty MAP links")
            .pop()
            .expect("span");
        assert!(span.links.is_empty());

        let mut raw = valid_trace_result();
        let payload = r#"[{"traceId":"aa","spanId":"bb"}]"#;
        raw.rows[0][links_col] = serde_json::json!({ "_raw": payload });
        let span = parse_rows(&raw)
            .expect("_raw MAP links")
            .pop()
            .expect("span");
        assert_eq!(span.links.len(), 1);
        assert_eq!(span.links[0]["traceId"], "aa");
    }

    #[test]
    fn malformed_optional_trace_fields_return_bad_request() {
        let malformed = [
            (
                "end_time_unix_nano",
                "end_timestamp",
                Value::String("not-a-timestamp".into()),
            ),
            ("attributes", "attributes", Value::String("{".into())),
            (
                "resource_attributes",
                "resource_attributes",
                Value::String("[]".into()),
            ),
            (
                "instrumentation_scope",
                "instrumentation_scope",
                Value::String("not-json".into()),
            ),
            // Empty MAP `{}` is a valid no-links encoding for attribute maps.
            ("links", "links", Value::String("[1]".into())),
            ("events", "events", Value::String("{}".into())),
        ];

        for (column_name, field, value) in malformed {
            let mut result = valid_trace_result();
            let column = result
                .columns
                .iter()
                .position(|column| column == column_name)
                .expect("test field column");
            result.rows[0][column] = value;

            let err = parse_rows(&result).expect_err(field);
            assert_eq!(err.code, CompatErrorCode::BadRequest, "{field}: {err:?}");
            assert!(err.message.contains(field), "{field}: {err:?}");
        }
    }

    #[test]
    fn tag_discovery_scan_sql_uses_default_lookback_window() {
        use crate::sql::assert_sql_has_otlp_time_predicates;
        let request = TraceSearchRequest {
            tags: BTreeMap::new(),
            selector: None,
            min_duration_ns: None,
            max_duration_ns: None,
            start_ns: None,
            end_ns: None,
            limit: 5,
        };
        let sql = trace_scan_sql(request.scan_params(), None).expect("default lookback");
        assert_sql_has_otlp_time_predicates(sql.as_str());
    }

    #[tokio::test]
    async fn try_read_tag_values_uses_index_only_for_trailing_windows() {
        assert!(
            try_read_tag_values(None, "agent.name", TraceLookupBounds::default(), 10)
                .await
                .is_none()
        );

        let mut pg = tokio_postgres::Config::new();
        pg.host("127.0.0.1");
        pg.port(1);
        pg.dbname("x");
        pg.user("x");
        let mgr = deadpool_postgres::Manager::from_config(
            pg,
            tokio_postgres::NoTls,
            deadpool_postgres::ManagerConfig {
                recycling_method: deadpool_postgres::RecyclingMethod::Fast,
            },
        );
        let pool = deadpool_postgres::Pool::builder(mgr)
            .max_size(1)
            .build()
            .unwrap();
        let reader = crate::tag_index::TagIndexReader::new(pool, "s", "ws");
        let historical = TraceLookupBounds {
            start_ns: Some(1),
            end_ns: Some(2),
        };
        assert!(
            try_read_tag_values(Some(&reader), "agent.name", historical, 10)
                .await
                .is_none(),
            "a closed historical window must keep the DuckLake scan"
        );
    }

    #[tokio::test]
    async fn try_read_tag_index_returns_none_when_absent_or_unreachable() {
        assert!(try_read_tag_index(None, TraceLookupBounds::default(), 100)
            .await
            .is_none());

        let mut pg = tokio_postgres::Config::new();
        pg.host("127.0.0.1");
        pg.port(1);
        pg.dbname("x");
        pg.user("x");
        let mgr = deadpool_postgres::Manager::from_config(
            pg,
            tokio_postgres::NoTls,
            deadpool_postgres::ManagerConfig {
                recycling_method: deadpool_postgres::RecyclingMethod::Fast,
            },
        );
        let pool = deadpool_postgres::Pool::builder(mgr)
            .max_size(1)
            .build()
            .unwrap();
        let reader = crate::tag_index::TagIndexReader::new(pool, "s", "ws");
        assert!(
            try_read_tag_index(Some(&reader), TraceLookupBounds::default(), 100)
                .await
                .is_none()
        );
    }

    #[tokio::test]
    #[ignore = "requires ducklake-postgres; make test-lease-pg / make test-e2e"]
    async fn postgres_try_read_tag_index_returns_none_when_empty_and_some_when_populated() {
        let schema = "thelake_tag_idx_backend_test";
        let mut pg = tokio_postgres::Config::new();
        pg.host("localhost");
        pg.port(5432);
        pg.dbname("ducklake");
        pg.user("ducklake");
        pg.password("ducklake");
        let mgr = deadpool_postgres::Manager::from_config(
            pg,
            tokio_postgres::NoTls,
            deadpool_postgres::ManagerConfig {
                recycling_method: deadpool_postgres::RecyclingMethod::Fast,
            },
        );
        let pool = deadpool_postgres::Pool::builder(mgr)
            .max_size(2)
            .build()
            .unwrap();
        let client = pool.get().await.expect("ducklake-postgres required");
        crate::tag_index::ensure_tag_index_table(&client, schema)
            .await
            .unwrap();
        client
            .execute(&format!("TRUNCATE \"{schema}\".tag_index"), &[])
            .await
            .unwrap();

        let reader = crate::tag_index::TagIndexReader::new(pool.clone(), schema, "ws-backend");
        assert!(
            try_read_tag_index(Some(&reader), TraceLookupBounds::default(), 100)
                .await
                .is_none()
        );

        let writer = crate::tag_index::TagIndexWriter::new(pool, schema, "ws-backend");
        writer
            .upsert_entries(&[crate::tag_index::TagEntry {
                tag: "http.method".into(),
                last_seen_ns: 42,
                source_mask: crate::tag_index::TAG_SOURCE_SPAN_OR_RESOURCE,
            }])
            .await
            .unwrap();
        assert_eq!(
            try_read_tag_index(Some(&reader), TraceLookupBounds::default(), 100).await,
            Some(vec!["http.method".to_string()])
        );
        assert!(
            !should_scan_event_link_tags(Some(&reader), "http.method").await,
            "span-only tag must skip event/link DuckLake scan"
        );
        assert!(
            should_scan_event_link_tags(Some(&reader), "unindexed.tag").await,
            "unindexed tag must fall back to event/link scan"
        );
        writer
            .upsert_entries(&[crate::tag_index::TagEntry {
                tag: "http.method".into(),
                last_seen_ns: 43,
                source_mask: crate::tag_index::TAG_SOURCE_EVENT_OR_LINK,
            }])
            .await
            .unwrap();
        assert!(
            should_scan_event_link_tags(Some(&reader), "http.method").await,
            "tag with event/link bit must scan event/link tags"
        );
    }

    #[tokio::test]
    async fn should_scan_event_link_tags_defaults_to_true_when_absent_or_unreachable() {
        assert!(should_scan_event_link_tags(None, "http.method").await);
        let mut pg = tokio_postgres::Config::new();
        pg.host("127.0.0.1");
        pg.port(1);
        pg.dbname("x");
        pg.user("x");
        let mgr = deadpool_postgres::Manager::from_config(
            pg,
            tokio_postgres::NoTls,
            deadpool_postgres::ManagerConfig {
                recycling_method: deadpool_postgres::RecyclingMethod::Fast,
            },
        );
        let pool = deadpool_postgres::Pool::builder(mgr)
            .max_size(1)
            .build()
            .unwrap();
        let reader = crate::tag_index::TagIndexReader::new(pool, "s", "ws");
        assert!(should_scan_event_link_tags(Some(&reader), "http.method").await);
    }

    #[test]
    fn trailing_tag_index_min_last_seen_ns_handles_live_and_historical_windows() {
        let now_ns = 1_700_000_000_000_000_000i64;
        assert_eq!(
            trailing_tag_index_min_last_seen_ns(TraceLookupBounds::default(), now_ns),
            Some(i64::MIN)
        );
        let start = now_ns - 3_600_000_000_000;
        assert_eq!(
            trailing_tag_index_min_last_seen_ns(
                TraceLookupBounds {
                    start_ns: Some(start),
                    end_ns: Some(now_ns - 30_000_000_000),
                },
                now_ns,
            ),
            Some(start - crate::tag_index::TAG_FLUSH_WINDOW_NS)
        );
        assert_eq!(
            trailing_tag_index_min_last_seen_ns(
                TraceLookupBounds {
                    start_ns: Some(start),
                    end_ns: None,
                },
                now_ns,
            ),
            Some(start - crate::tag_index::TAG_FLUSH_WINDOW_NS)
        );
        assert_eq!(
            trailing_tag_index_min_last_seen_ns(
                TraceLookupBounds {
                    start_ns: Some(start),
                    end_ns: Some(now_ns - 300_000_000_000),
                },
                now_ns,
            ),
            None
        );
        assert_eq!(
            trailing_tag_index_min_last_seen_ns(
                TraceLookupBounds {
                    start_ns: None,
                    end_ns: Some(now_ns - 300_000_000_000),
                },
                now_ns,
            ),
            None
        );
    }

    #[test]
    fn stage3_summary_row_retains_omission_flags_for_negative_regex_after_scrubbing() {
        let mut span = TraceSpan {
            trace_id: "00000000000000000000000000599901".into(),
            span_id: "0000000000599901".into(),
            parent_span_id: None,
            name: "GET /secret".into(),
            kind: None,
            service_name: Some("svc".into()),
            start_time_unix_nano: 1_700_000_000_000_000_000,
            end_time_unix_nano: Some(1_700_000_001_000_000_000),
            status_code: None,
            status_message: None,
            attributes: vec![TraceAttribute {
                key: crate::models::span::OMITTED_HTTP_REQ_BODY_ATTRIBUTE.into(),
                value: "true".into(),
            }],
            resource_attributes: vec![TraceAttribute {
                key: "http.request.body".into(),
                value: "RESOURCE_SECRET".into(),
            }],
            instrumentation_scope: None,
            // Summary scan omits `events` intentionally (ZERO `events` scan!).
            events: Vec::new(),
            links: Vec::new(),
        };
        let flags = compute_trace_span_suppression_flags(&span);
        apply_observation_suppression_to_trace_span_with_flags(&mut span, &flags);

        assert!(
            span.attributes.is_empty(),
            "__softprobe.omitted.* must be stripped from output attributes"
        );
        assert!(
            span.resource_attributes.is_empty(),
            "omitted resource http.request.body must be scrubbed"
        );

        let neg_res = crate::compat::tempo::traceql::parse_traceql(
            r#"{ resource.http.request.body !~ "OTHER" }"#,
        )
        .unwrap();
        assert!(
            !DuckLakeTraceBackend::matches_selector_with_flags(&neg_res, &span, &flags),
            "Stage 3 !~ on summary row MUST stay false when __softprobe.omitted.http_req_body was set"
        );

        let probe_internal = crate::compat::tempo::traceql::parse_traceql(
            r#"{ span.__softprobe.omitted.http_req_body = "true" }"#,
        )
        .unwrap();
        assert!(
            !DuckLakeTraceBackend::matches_selector_with_flags(&probe_internal, &span, &flags),
            "Stage 3 MUST block internal __softprobe.* probes"
        );
    }

    #[test]
    fn stage3_not_regex_missing_value_matches_sql_semantics_and_strips_nested_omission_keys() {
        let trace_id = "00000000000000000000000000630001";
        let span_a = TraceSpan {
            trace_id: trace_id.into(),
            span_id: "0000000000630001".into(),
            parent_span_id: None,
            name: "GET /with-res".into(),
            kind: None,
            service_name: Some("svc".into()),
            start_time_unix_nano: 1_700_000_000_000_000_000,
            end_time_unix_nano: Some(1_700_000_001_000_000_000),
            status_code: None,
            status_message: None,
            attributes: Vec::new(),
            resource_attributes: vec![TraceAttribute {
                key: "http.request.body".into(),
                value: "X".into(),
            }],
            instrumentation_scope: None,
            events: Vec::new(),
            links: Vec::new(),
        };
        let mut span_b = TraceSpan {
            trace_id: trace_id.into(),
            span_id: "0000000000630002".into(),
            parent_span_id: Some("0000000000630001".into()),
            name: "GET /missing-res".into(),
            kind: None,
            service_name: Some("svc".into()),
            start_time_unix_nano: 1_700_000_000_100_000_000,
            end_time_unix_nano: Some(1_700_000_000_500_000_000),
            status_code: None,
            status_message: None,
            attributes: Vec::new(),
            resource_attributes: Vec::new(),
            instrumentation_scope: Some(serde_json::json!({
                "name": "scope-p205",
                "attributes": {
                    "__softprobe.omitted.http_req_body": "true",
                    "keep.scope": "1"
                }
            })),
            events: vec![TraceEvent {
                name: "diagnostic".into(),
                timestamp_unix_nano: 1_700_000_000_200_000_000,
                attributes: vec![
                    TraceAttribute {
                        key: crate::models::span::OMITTED_HTTP_REQ_BODY_ATTRIBUTE.into(),
                        value: "true".into(),
                    },
                    TraceAttribute {
                        key: "keep.diag".into(),
                        value: "1".into(),
                    },
                ],
            }],
            links: vec![serde_json::json!({
                "traceId": trace_id,
                "spanId": "0000000000630001",
                "attributes": {
                    "__softprobe.omitted.db_body": "true",
                    "keep.link": "1"
                }
            })],
        };

        // P2-05: nested caller-supplied `__softprobe.omitted.*` in Event/Scope/Link stripped by Tempo mapper!
        let flags_b = compute_trace_span_suppression_flags(&span_b);
        apply_observation_suppression_to_trace_span_with_flags(&mut span_b, &flags_b);
        let b_debug = format!("{span_b:?}");
        assert!(
            !b_debug.contains("__softprobe.omitted"),
            "Tempo mapper leaked nested __softprobe.omitted.*: {b_debug}"
        );
        assert!(
            b_debug.contains("keep.scope")
                && b_debug.contains("keep.diag")
                && b_debug.contains("keep.link")
        );

        // P1-23: Same-trace two-span `{ resource.http.request.body !~ "^$" }` matches ONLY Span A (count == 1)!
        let sel_nonempty = crate::compat::tempo::traceql::parse_traceql(
            r#"{ resource.http.request.body !~ "^$" }"#,
        )
        .unwrap();
        let matched_nonempty: Vec<&TraceSpan> = [&span_a, &span_b]
            .into_iter()
            .filter(|s| {
                let flags = compute_trace_span_suppression_flags(s);
                DuckLakeTraceBackend::matches_selector_with_flags(&sel_nonempty, s, &flags)
            })
            .collect();
        assert_eq!(matched_nonempty.len(), 1);
        assert_eq!(matched_nonempty[0].span_id, "0000000000630001");
        let span_set = build_span_set(&matched_nonempty, Some(&span_a), None);
        assert_eq!(span_set.matched, 1);

        // Missing unsuppressed Resource attribute matches `!~ "foo"` (matching SQL `COALESCE(..., '')`)!
        let sel_not_foo = crate::compat::tempo::traceql::parse_traceql(
            r#"{ resource.http.request.body !~ "foo" }"#,
        )
        .unwrap();
        assert!(DuckLakeTraceBackend::matches_selector(
            &sel_not_foo,
            &span_a
        ));
        assert!(DuckLakeTraceBackend::matches_selector(
            &sel_not_foo,
            &span_b
        ));

        // Missing Resource attribute does NOT match `!= "X"` (matching SQL `IS NOT NULL`)!
        let sel_ne = crate::compat::tempo::traceql::parse_traceql(
            r#"{ resource.http.request.body != "X" }"#,
        )
        .unwrap();
        assert!(!DuckLakeTraceBackend::matches_selector(&sel_ne, &span_a));
        assert!(!DuckLakeTraceBackend::matches_selector(&sel_ne, &span_b));

        // Missing physical Span HTTP body does NOT match `!~ "foo"` (matching SQL `IS NOT NULL`)!
        let sel_span_body =
            crate::compat::tempo::traceql::parse_traceql(r#"{ span.http.request.body !~ "foo" }"#)
                .unwrap();
        assert!(!DuckLakeTraceBackend::matches_selector(
            &sel_span_body,
            &span_b
        ));
    }

    #[test]
    fn stage3_status_and_kind_missing_value_parity_with_sql() {
        let make = |span_id: &str, status: Option<&str>, kind: Option<&str>| TraceSpan {
            trace_id: "00000000000000000000000000730001".into(),
            span_id: span_id.into(),
            parent_span_id: None,
            name: "op".into(),
            kind: kind.map(str::to_string),
            service_name: Some("svc".into()),
            start_time_unix_nano: 1_700_000_000_000_000_000,
            end_time_unix_nano: Some(1_700_000_001_000_000_000),
            status_code: status.map(str::to_string),
            status_message: None,
            attributes: Vec::new(),
            resource_attributes: Vec::new(),
            instrumentation_scope: None,
            events: Vec::new(),
            links: Vec::new(),
        };
        let span_a = make("0000000000730001", Some("OK"), Some("SERVER"));
        let span_b = make("0000000000730002", None, None);
        let span_c = make("0000000000730003", Some("500"), Some("CLIENT"));
        let all = [&span_a, &span_b, &span_c];

        let eval = |q: &str| -> Vec<&str> {
            let sel = crate::compat::tempo::traceql::parse_traceql(q).unwrap();
            all.iter()
                .filter(|s| DuckLakeTraceBackend::matches_selector(&sel, s))
                .map(|s| s.span_id.as_str())
                .collect()
        };

        // Must match `codex_r7_p1_23_sql_missing_status_and_kind_match_stage3_rust_parity` 1:1!
        for (q, expected) in [
            (
                r#"{ span.status_code !~ "^$" }"#,
                vec!["0000000000730001", "0000000000730003"],
            ),
            (
                r#"{ status !~ "^$" }"#,
                vec!["0000000000730001", "0000000000730003"],
            ),
            (
                r#"{ span.status_code !~ "error" }"#,
                vec!["0000000000730001", "0000000000730002", "0000000000730003"],
            ),
            (r#"{ span.status_code != "OK" }"#, vec!["0000000000730003"]),
            (
                r#"{ span.status_code != "ERROR" }"#,
                vec!["0000000000730001", "0000000000730003"],
            ),
            (r#"{ span.status_code =~ "^$" }"#, vec![]),
            (
                r#"{ kind !~ "^$" }"#,
                vec!["0000000000730001", "0000000000730003"],
            ),
            (
                r#"{ kind !~ "client" }"#,
                vec!["0000000000730001", "0000000000730002"],
            ),
            (r#"{ kind != "server" }"#, vec!["0000000000730003"]),
        ] {
            assert_eq!(eval(q), expected, "Stage 3 Rust mismatch for {q}");
        }

        // R8 P1-23: Exact 1:1 Stage 3 Rust parity with `codex_r8_p1_23_attribute_status_normalization_and_promoted_resource_alias_parity`!
        let mut r8_a = make("0000000000830001", Some("OK"), Some("SERVER"));
        r8_a.resource_attributes.push(TraceAttribute {
            key: "agent.name".into(),
            value: "travel-bot".into(),
        });
        let mut r8_b = make("0000000000830002", None, None);
        r8_b.attributes.push(TraceAttribute {
            key: "status".into(),
            value: "OK".into(),
        });
        r8_b.attributes.push(TraceAttribute {
            key: "status_code".into(),
            value: "Error".into(),
        });
        let mut r8_c = make("0000000000830003", None, None);
        r8_c.attributes.push(TraceAttribute {
            key: "status".into(),
            value: "ERROR".into(),
        });
        r8_c.attributes.push(TraceAttribute {
            key: "status_code".into(),
            value: "unknown".into(),
        });
        let r8_all = [&r8_a, &r8_b, &r8_c];
        let eval_r8 = |q: &str| -> Vec<&str> {
            let sel = crate::compat::tempo::traceql::parse_traceql(q).unwrap();
            r8_all
                .iter()
                .filter(|s| DuckLakeTraceBackend::matches_selector(&sel, s))
                .map(|s| s.span_id.as_str())
                .collect()
        };
        for (q, expected) in [
            (
                r#"{ span.status_code !~ "error" }"#,
                vec!["0000000000830001", "0000000000830003"],
            ),
            (
                r#"{ span.status_code = "error" }"#,
                vec!["0000000000830002"],
            ),
            (
                r#"{ span.status_code != "ERROR" }"#,
                vec!["0000000000830001"],
            ),
            (r#"{ span.status_code != "OK" }"#, vec!["0000000000830002"]),
            (
                r#"{ resource.gen_ai.agent.name !~ "^$" }"#,
                vec!["0000000000830001"],
            ),
        ] {
            assert_eq!(eval_r8(q), expected, "R8 Stage 3 Rust mismatch for {q}");
        }
    }
}
