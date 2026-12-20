//! Lake read recipes used by the tenant-bound query engine.
//!
//! Predicate assembly and [`approved_query`] live here so the query engine stays
//! execute-only: call a recipe, then `execute_trusted`.

use crate::sql::literal::sql_string_literal;
use crate::sql::trusted::{approved_query, TrustedSql, TrustedSqlError};
use crate::sql::QueryWindow;
use crate::storage::schema::attribute_map::attribute_map_varchar;

#[derive(Debug, Clone)]
pub struct LogCountFilter {
    pub time_window: QueryWindow,
    pub session_id: Option<String>,
    pub body: Option<String>,
    pub trace_id: Option<String>,
}

#[derive(Debug, Clone)]
pub struct TraceCountFilter {
    pub time_window: QueryWindow,
    pub session_id: Option<String>,
    pub app_id: Option<String>,
    pub span_id: Option<String>,
}

pub(crate) fn count_logs(filter: &LogCountFilter) -> Result<TrustedSql, TrustedSqlError> {
    let mut predicates = timestamp_predicates(filter.time_window);
    if let Some(session_id) = &filter.session_id {
        predicates.push(format!("session_id = {}", sql_string_literal(session_id)));
    }
    if let Some(body) = &filter.body {
        predicates.push(format!("body = {}", sql_string_literal(body)));
    }
    if let Some(trace_id) = &filter.trace_id {
        predicates.push(format!("trace_id = {}", sql_string_literal(trace_id)));
    }
    approved_query(count_logs_sql(&predicates.join(" AND ")))
}

pub(crate) fn count_traces(filter: &TraceCountFilter) -> Result<TrustedSql, TrustedSqlError> {
    let mut predicates = timestamp_predicates(filter.time_window);
    add_trace_filter_predicates(&mut predicates, filter);
    approved_query(count_traces_sql(&predicates.join(" AND ")))
}

pub(crate) fn find_http_span(
    session_id: &str,
    time_window: QueryWindow,
) -> Result<TrustedSql, TrustedSqlError> {
    let mut predicates = timestamp_predicates(time_window);
    predicates.push(format!("session_id = {}", sql_string_literal(session_id)));
    predicates.push("http_request_method IS NOT NULL".to_string());
    approved_query(find_http_span_sql(&predicates.join(" AND ")))
}

pub(crate) fn count_trace_days(
    session_id: &str,
    time_window: QueryWindow,
) -> Result<TrustedSql, TrustedSqlError> {
    let mut predicates = timestamp_predicates(time_window);
    predicates.push(format!("session_id = {}", sql_string_literal(session_id)));
    approved_query(count_trace_days_sql(&predicates.join(" AND ")))
}

pub(crate) fn count_traces_by_attribute(
    session_id: &str,
    key: &str,
    value: &str,
    time_window: QueryWindow,
) -> Result<TrustedSql, TrustedSqlError> {
    let mut predicates = timestamp_predicates(time_window);
    predicates.push(format!("session_id = {}", sql_string_literal(session_id)));
    predicates.push(format!(
        "{} = {}",
        attribute_map_varchar("attributes", key),
        sql_string_literal(value)
    ));
    count_rows("traces", &predicates)
}

pub(crate) fn count_logs_by_attribute(
    key: &str,
    value: &str,
    time_window: QueryWindow,
) -> Result<TrustedSql, TrustedSqlError> {
    let mut predicates = timestamp_predicates(time_window);
    predicates.push(format!(
        "{} = {}",
        attribute_map_varchar("attributes", key),
        sql_string_literal(value)
    ));
    count_rows("logs", &predicates)
}

pub(crate) fn trace_attributes_by_attribute(
    session_id: &str,
    key: &str,
    value: &str,
    time_window: QueryWindow,
) -> Result<TrustedSql, TrustedSqlError> {
    let mut predicates = timestamp_predicates(time_window);
    predicates.push(format!("session_id = {}", sql_string_literal(session_id)));
    predicates.push(format!(
        "{} = {}",
        attribute_map_varchar("attributes", key),
        sql_string_literal(value)
    ));
    approved_query(trace_attributes_sql(&predicates.join(" AND ")))
}

pub(crate) fn trace_attributes_for_span(
    span_id: &str,
    time_window: QueryWindow,
) -> Result<TrustedSql, TrustedSqlError> {
    let mut predicates = timestamp_predicates(time_window);
    predicates.push(format!("span_id = {}", sql_string_literal(span_id)));
    approved_query(trace_attributes_sql(&predicates.join(" AND ")))
}

const SCORE_EXISTS_SQL: &str = include_str!("scores/score_exists.sql");
const SCORE_CONFIG_EXISTS_SQL: &str = include_str!("scores/score_config_exists.sql");
const LIST_SCORE_CONFIGS_SQL: &str = include_str!("scores/list_score_configs.sql");
const GET_SCORE_CONFIG_SQL: &str = include_str!("scores/get_score_config.sql");

pub(crate) fn score_exists(
    score_id: &str,
    time_window: QueryWindow,
) -> Result<TrustedSql, TrustedSqlError> {
    let mut predicates = timestamp_predicates(time_window);
    predicates.push(format!("score_id = {}", sql_string_literal(score_id)));
    approved_query(
        SCORE_EXISTS_SQL
            .trim()
            .replace("{{predicates}}", &predicates.join(" AND ")),
    )
}

pub(crate) fn score_config_exists(config_id: &str) -> Result<TrustedSql, TrustedSqlError> {
    approved_query(
        SCORE_CONFIG_EXISTS_SQL
            .trim()
            .replace("{{config_id}}", &sql_string_literal(config_id)),
    )
}

pub(crate) fn list_score_configs() -> Result<TrustedSql, TrustedSqlError> {
    approved_query(LIST_SCORE_CONFIGS_SQL.trim().to_string())
}

pub(crate) fn get_score_config(config_id: &str) -> Result<TrustedSql, TrustedSqlError> {
    approved_query(
        GET_SCORE_CONFIG_SQL
            .trim()
            .replace("{{config_id}}", &sql_string_literal(config_id)),
    )
}

const LOGS_BY_TRACE_SQL: &str = include_str!("lake_reads/logs_by_trace.sql");
const LOGS_BY_SOURCE_SQL: &str = include_str!("lake_reads/logs_by_source.sql");
const METRICS_BY_NAME_SQL: &str = include_str!("lake_reads/metrics_by_name.sql");
const OBSERVED_KEYS_LOGS_SQL: &str = include_str!("lake_reads/observed_keys_logs.sql");
const OBSERVED_KEYS_METRICS_SQL: &str = include_str!("lake_reads/observed_keys_metrics.sql");
const MOCKER_BY_TRACE_SQL: &str = include_str!("lake_reads/mocker_by_trace.sql");
const MOCKER_BY_SPAN_SQL: &str = include_str!("lake_reads/mocker_by_span.sql");
const MOCKER_DEP_OPS_SQL: &str = include_str!("lake_reads/mocker_dep_ops.sql");
const SESSION_TRACES_SQL: &str = include_str!("lake_reads/session_traces.sql");

pub(crate) fn logs_by_trace(
    trace_id: &str,
    time_window: QueryWindow,
) -> Result<TrustedSql, TrustedSqlError> {
    let sql = time_window.scan_with_timestamp_filter("", |timestamp_filter| {
        LOGS_BY_TRACE_SQL
            .trim()
            .replace("{{timestamp_filter}}", timestamp_filter)
            .replace("{{trace_id}}", &sql_string_literal(trace_id))
    });
    approved_query(sql.into_sql())
}

pub(crate) fn logs_by_source(
    source: &str,
    time_window: QueryWindow,
) -> Result<TrustedSql, TrustedSqlError> {
    let sql = time_window.scan_with_timestamp_filter("", |timestamp_filter| {
        LOGS_BY_SOURCE_SQL
            .trim()
            .replace("{{timestamp_filter}}", timestamp_filter)
            .replace("{{source}}", &sql_string_literal(source))
    });
    approved_query(sql.into_sql())
}

pub(crate) fn metrics_by_name(
    metric_name: &str,
    time_window: QueryWindow,
) -> Result<TrustedSql, TrustedSqlError> {
    let sql = time_window.scan_with_timestamp_filter("", |timestamp_filter| {
        METRICS_BY_NAME_SQL
            .trim()
            .replace("{{timestamp_filter}}", timestamp_filter)
            .replace("{{metric_name}}", &sql_string_literal(metric_name))
    });
    approved_query(sql.into_sql())
}

pub(crate) fn observed_attribute_keys(
    is_metrics: bool,
    time_window: QueryWindow,
) -> Result<TrustedSql, TrustedSqlError> {
    let tmpl = if is_metrics {
        OBSERVED_KEYS_METRICS_SQL
    } else {
        OBSERVED_KEYS_LOGS_SQL
    };
    let sql = time_window.scan_with_timestamp_filter("", |timestamp_filter| {
        tmpl.trim()
            .replace("{{timestamp_filter}}", timestamp_filter)
    });
    approved_query(sql.into_sql())
}

pub(crate) fn mockers_by_trace(
    trace_id: &str,
    service_name: Option<&str>,
    time_window: QueryWindow,
) -> Result<TrustedSql, TrustedSqlError> {
    let service_filter = service_name
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|svc| {
            let quoted = sql_string_literal(svc);
            format!("AND (service_name = {quoted} OR app_id = {quoted})")
        })
        .unwrap_or_default();
    let sql = time_window.scan_with_timestamp_filter("", |timestamp_filter| {
        MOCKER_BY_TRACE_SQL
            .trim()
            .replace("{{trace_id}}", &sql_string_literal(trace_id))
            .replace("{{service_filter}}", &service_filter)
            .replace("{{timestamp_filter}}", timestamp_filter)
    });
    approved_query(sql.into_sql())
}

pub(crate) fn mocker_by_span(
    span_id: &str,
    time_window: QueryWindow,
) -> Result<TrustedSql, TrustedSqlError> {
    let sql = time_window.scan_with_timestamp_filter("", |timestamp_filter| {
        MOCKER_BY_SPAN_SQL
            .trim()
            .replace("{{span_id}}", &sql_string_literal(span_id))
            .replace("{{timestamp_filter}}", timestamp_filter)
    });
    approved_query(sql.into_sql())
}

pub(crate) fn mocker_dep_ops(
    app_id: &str,
    time_window: QueryWindow,
) -> Result<TrustedSql, TrustedSqlError> {
    let sql = time_window.scan_with_timestamp_filter("", |timestamp_filter| {
        MOCKER_DEP_OPS_SQL
            .trim()
            .replace("{{app_id}}", &sql_string_literal(app_id))
            .replace("{{timestamp_filter}}", timestamp_filter)
    });
    approved_query(sql.into_sql())
}

pub(crate) fn session_traces(
    session_id: &str,
    time_window: QueryWindow,
) -> Result<TrustedSql, TrustedSqlError> {
    let sql = time_window.scan_with_timestamp_filter("", |timestamp_filter| {
        SESSION_TRACES_SQL
            .trim()
            .replace("{{session_id}}", &sql_string_literal(session_id))
            .replace("{{timestamp_filter}}", timestamp_filter)
            .replace(
                "{{obs_isolation_filter}}",
                crate::sql::observation_visible_base_sql(),
            )
    });
    approved_query(sql.into_sql())
}

fn count_rows(table: &str, predicates: &[String]) -> Result<TrustedSql, TrustedSqlError> {
    approved_query(count_rows_sql(table, &predicates.join(" AND ")))
}

fn timestamp_predicates(window: QueryWindow) -> Vec<String> {
    window
        .timestamp_filter_sql("")
        .split(" AND ")
        .map(str::to_owned)
        .collect()
}

fn add_trace_filter_predicates(predicates: &mut Vec<String>, filter: &TraceCountFilter) {
    for (column, value) in [
        ("session_id", filter.session_id.as_deref()),
        ("app_id", filter.app_id.as_deref()),
        ("span_id", filter.span_id.as_deref()),
    ] {
        if let Some(value) = value {
            predicates.push(format!("{column} = {}", sql_string_literal(value)));
        }
    }
}

fn count_logs_sql(predicates: &str) -> String {
    format!("SELECT COUNT(*)::BIGINT AS count FROM logs WHERE {predicates}")
}

fn count_traces_sql(predicates: &str) -> String {
    format!("SELECT COUNT(*)::BIGINT AS count FROM traces WHERE {predicates}")
}

fn find_http_span_sql(predicates: &str) -> String {
    format!(
        "SELECT http_request_method, http_request_path, http_request_headers, http_request_body, http_response_status_code, http_response_headers, http_response_body FROM traces WHERE {predicates} LIMIT 1"
    )
}

fn count_trace_days_sql(predicates: &str) -> String {
    format!(
        "SELECT COUNT(*)::BIGINT FROM (SELECT strftime(timestamp, '%Y-%m-%d') FROM traces WHERE {predicates} GROUP BY 1) days"
    )
}

fn trace_attributes_sql(predicates: &str) -> String {
    format!("SELECT CAST(attributes AS JSON) FROM traces WHERE {predicates} LIMIT 1")
}

fn count_rows_sql(table: &str, predicates: &str) -> String {
    format!("SELECT COUNT(*)::BIGINT FROM {table} WHERE {predicates}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{TimeZone, Utc};

    fn sample_window() -> QueryWindow {
        QueryWindow::try_new(
            Utc.with_ymd_and_hms(2026, 7, 18, 0, 0, 0).unwrap(),
            Utc.with_ymd_and_hms(2026, 7, 19, 0, 0, 0).unwrap(),
        )
        .unwrap()
    }

    fn assert_bare_timestamp_bounds(sql: &str) {
        assert!(sql.contains("timestamp >="), "missing lower bound: {sql}");
        assert!(sql.contains("timestamp <="), "missing upper bound: {sql}");
        assert!(
            !sql.contains("make_timestamp_ns(epoch_ns(timestamp))"),
            "wrapped timestamp breaks day prune: {sql}"
        );
    }

    #[test]
    fn count_logs_recipe_bounds_and_escapes_filters() {
        let sql = count_logs(&LogCountFilter {
            time_window: sample_window(),
            session_id: Some("ses_O'Brien".into()),
            body: Some("it's fine".into()),
            trace_id: Some("tr1".into()),
        })
        .expect("trusted")
        .as_str()
        .to_string();
        assert!(sql.contains("FROM logs"));
        assert_bare_timestamp_bounds(&sql);
        assert!(sql.contains("session_id = 'ses_O''Brien'"));
        assert!(sql.contains("body = 'it''s fine'"));
        assert!(sql.contains("trace_id = 'tr1'"));
    }

    #[test]
    fn count_traces_and_http_span_recipes_are_bounded() {
        let count = count_traces(&TraceCountFilter {
            time_window: sample_window(),
            session_id: Some("s1".into()),
            app_id: Some("app".into()),
            span_id: None,
        })
        .expect("trusted")
        .as_str()
        .to_string();
        assert!(count.contains("FROM traces"));
        assert_bare_timestamp_bounds(&count);
        assert!(count.contains("session_id = 's1'"));
        assert!(count.contains("app_id = 'app'"));

        let http = find_http_span("s1", sample_window())
            .expect("trusted")
            .as_str()
            .to_string();
        assert!(http.contains("FROM traces"));
        assert!(http.contains("http_request_method IS NOT NULL"));
        assert!(http.contains("LIMIT 1"));
        assert_bare_timestamp_bounds(&http);
    }

    #[test]
    fn attribute_count_recipes_use_attribute_map_varchar() {
        let sql = count_traces_by_attribute("s1", "sp.user.id", "u'1", sample_window())
            .expect("trusted")
            .as_str()
            .to_string();
        assert!(sql.contains("FROM traces"));
        assert_bare_timestamp_bounds(&sql);
        assert!(sql.contains(&attribute_map_varchar("attributes", "sp.user.id")));
        assert!(sql.contains("'u''1'"));
    }

    #[test]
    fn score_recipes_render_valid_sql_and_bounds() {
        let exists = score_exists("score-1", sample_window())
            .expect("trusted")
            .as_str()
            .to_string();
        assert!(exists.contains("SELECT EXISTS(SELECT 1 FROM scores WHERE"));
        assert!(exists.contains("score_id = 'score-1'"));
        assert_bare_timestamp_bounds(&exists);

        let cfg_exists = score_config_exists("cfg-1")
            .expect("trusted")
            .as_str()
            .to_string();
        assert_eq!(
            cfg_exists,
            "SELECT EXISTS(SELECT 1 FROM score_configs WHERE config_id = 'cfg-1' LIMIT 1)"
        );

        let list = list_score_configs().expect("trusted").as_str().to_string();
        assert!(list.contains("FROM score_configs") && list.contains("ORDER BY timestamp DESC"));

        let get = get_score_config("cfg-1")
            .expect("trusted")
            .as_str()
            .to_string();
        assert!(
            get.contains("FROM score_configs")
                && get.contains("WHERE config_id = 'cfg-1'")
                && get.contains("LIMIT 1")
        );
    }

    #[test]
    fn telemetry_and_mocker_recipes_render_bounded_trusted_sql() {
        let w = sample_window();
        for sql in [
            logs_by_trace("tr'1", w).expect("logs_by_trace"),
            logs_by_source("ap'p", w).expect("logs_by_source"),
            metrics_by_name("http.server.requests", w).expect("metrics_by_name"),
            observed_attribute_keys(false, w).expect("observed_logs"),
            observed_attribute_keys(true, w).expect("observed_metrics"),
            mockers_by_trace("tr1", Some("svc'1"), w).expect("mockers_by_trace filtered"),
            mockers_by_trace("tr1", None, w).expect("mockers_by_trace unfiltered"),
            mocker_by_span("sp1", w).expect("mocker_by_span"),
            mocker_dep_ops("svc'1", w).expect("mocker_dep_ops"),
            session_traces("ses'1", w).expect("session_traces"),
        ] {
            assert_bare_timestamp_bounds(sql.as_str());
        }
        let mbt = mockers_by_trace("tr1", Some("svc'1"), w)
            .unwrap()
            .as_str()
            .to_string();
        assert!(mbt.contains("service_name = 'svc''1'"));
        let unfilt = mockers_by_trace("tr1", None, w)
            .unwrap()
            .as_str()
            .to_string();
        assert!(!unfilt.contains("AND (service_name ="));
    }
}
