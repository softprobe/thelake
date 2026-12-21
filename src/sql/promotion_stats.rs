//! Sample recent DuckLake attribute statistics for promotion recommendations.

use crate::sql::bounds::push_otlp_ns_window_predicates;
use crate::sql::literal::sql_string_literal;
use crate::sql::trusted::{approved_query, TrustedSql, TrustedSqlError};

const PROMOTION_STATS_TEMPLATE: &str = include_str!("promotion_stats.sql");
const SAMPLE_ROW_LIMIT: usize = 10_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum StatsTable {
    Traces,
    Logs,
}

impl StatsTable {
    pub(crate) fn table_name(self) -> &'static str {
        match self {
            Self::Traces => "traces",
            Self::Logs => "logs",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum StatsSource {
    Attribute,
    ResourceAttribute,
}

impl StatsSource {
    fn map_column(self) -> &'static str {
        match self {
            Self::Attribute => "attributes",
            Self::ResourceAttribute => "resource_attributes",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StatsCandidateKey {
    pub source: StatsSource,
    pub key: String,
}

pub(crate) fn compile_attribute_stats_query(
    table: StatsTable,
    start_ns: i64,
    end_ns: i64,
    candidates: &[StatsCandidateKey],
) -> Result<TrustedSql, TrustedSqlError> {
    if candidates.is_empty() {
        return Err(TrustedSqlError::Empty);
    }

    let mut time_predicates = Vec::new();
    push_otlp_ns_window_predicates(&mut time_predicates, start_ns, end_ns, std::iter::empty())
        .map_err(|_| TrustedSqlError::Forbidden("invalid time window"))?;
    let where_clause = if time_predicates.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", time_predicates.join(" AND "))
    };

    let mut sample_projections = Vec::with_capacity(candidates.len());
    let mut agg_projections = Vec::with_capacity(1 + candidates.len() * 6);
    agg_projections.push("CAST(COUNT(*) AS BIGINT) AS total_rows".to_string());

    for (idx, candidate) in candidates.iter().enumerate() {
        let map_col = candidate.source.map_column();
        let key_lit = sql_string_literal(&candidate.key);
        let col_alias = format!("c_{idx}");
        sample_projections.push(format!(
            "CAST({map_col}[{key_lit}] AS VARCHAR) AS {col_alias}"
        ));
        agg_projections.push(format!(
            "CAST(COUNT({col_alias}) AS BIGINT) AS non_null_{idx}"
        ));
        agg_projections.push(format!(
            "CAST(approx_count_distinct({col_alias}) AS BIGINT) AS distinct_{idx}"
        ));
        agg_projections.push(format!(
            "CAST(COALESCE(AVG(strlen({col_alias})), 0.0) AS DOUBLE) AS avg_bytes_{idx}"
        ));
        agg_projections.push(format!(
            "CAST(COUNT(CASE WHEN {col_alias} IN ('true', 'false') THEN 1 END) AS BIGINT) AS bool_{idx}"
        ));
        agg_projections.push(format!(
            "CAST(COUNT(CASE WHEN TRY_CAST({col_alias} AS BIGINT) IS NOT NULL AND NOT regexp_matches({col_alias}, '^-?0[0-9]+$') THEN 1 END) AS BIGINT) AS int_{idx}"
        ));
        agg_projections.push(format!(
            "CAST(COUNT(CASE WHEN TRY_CAST({col_alias} AS DOUBLE) IS NOT NULL AND isfinite(TRY_CAST({col_alias} AS DOUBLE)) THEN 1 END) AS BIGINT) AS double_{idx}"
        ));
    }

    let sql = PROMOTION_STATS_TEMPLATE
        .replace("{{sample_cols}}", &sample_projections.join(", "))
        .replace("{{table_name}}", table.table_name())
        .replace("{{where_clause}}", &where_clause)
        .replace("{{sample_limit}}", &SAMPLE_ROW_LIMIT.to_string())
        .replace("{{agg_cols}}", &agg_projections.join(", "));
    approved_query(sql)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compiles_bounded_attribute_stats_query_with_escaped_keys() {
        let query = compile_attribute_stats_query(
            StatsTable::Traces,
            1_700_000_000_000_000_000,
            1_700_086_400_000_000_000,
            &[
                StatsCandidateKey {
                    source: StatsSource::Attribute,
                    key: "tenant.tier".to_string(),
                },
                StatsCandidateKey {
                    source: StatsSource::ResourceAttribute,
                    key: "o'reilly.env".to_string(),
                },
            ],
        )
        .expect("trusted sql");
        let sql = query.as_str();
        assert!(sql.contains("FROM traces"));
        assert!(sql.contains("WHERE "));
        assert!(!sql.contains("start_time"));
        crate::sql::assert_sql_has_otlp_time_predicates(sql);
        assert!(sql.contains("LIMIT 10000"));
        assert!(sql.contains("CAST(attributes['tenant.tier'] AS VARCHAR) AS c_0"));
        assert!(sql.contains("CAST(resource_attributes['o''reilly.env'] AS VARCHAR) AS c_1"));
        assert!(sql.contains("strlen(c_0)"));
        assert!(sql.contains("approx_count_distinct(c_1)"));
    }

    #[test]
    fn compiled_stats_queries_execute_against_real_traces_and_logs_schemas() {
        let conn = duckdb::Connection::open_in_memory().expect("duckdb");
        conn.execute_batch(crate::sql::schema::TRACES_DDL)
            .expect("create traces");
        conn.execute_batch(crate::sql::schema::LOGS_DDL)
            .expect("create logs");
        conn.execute_batch(
            "INSERT INTO traces (session_id, trace_id, span_id, app_id, message_type, timestamp, attributes, resource_attributes, ingest_provenance) \
             VALUES ('s1', 't1', 'sp1', 'app', 'INTERNAL', '2026-12-05T10:00:00.000000000Z'::TIMESTAMP_NS, \
                     {'tenant.tier': 'enterprise', 'retry.count': '3', 'is.vip': 'true'}::VARIANT, \
                     {'o''reilly.env': 'prod'}::VARIANT, 'OBSERVATION'); \
             INSERT INTO logs (timestamp, severity_number, severity_text, body, attributes, resource_attributes) \
             VALUES ('2026-12-05T10:00:00.000000000Z'::TIMESTAMP_NS, 9, 'INFO', 'hello', \
                     {'mcp.tool.name': 'search'}::VARIANT, {'deploy.env': 'staging'}::VARIANT);",
        )
        .expect("seed rows");

        let start_ns = chrono::DateTime::parse_from_rfc3339("2026-12-01T00:00:00Z")
            .unwrap()
            .timestamp_nanos_opt()
            .unwrap();
        let end_ns = chrono::DateTime::parse_from_rfc3339("2026-12-08T00:00:00Z")
            .unwrap()
            .timestamp_nanos_opt()
            .unwrap();

        let traces_query = compile_attribute_stats_query(
            StatsTable::Traces,
            start_ns,
            end_ns,
            &[
                StatsCandidateKey {
                    source: StatsSource::Attribute,
                    key: "tenant.tier".to_string(),
                },
                StatsCandidateKey {
                    source: StatsSource::ResourceAttribute,
                    key: "o'reilly.env".to_string(),
                },
                StatsCandidateKey {
                    source: StatsSource::Attribute,
                    key: "retry.count".to_string(),
                },
                StatsCandidateKey {
                    source: StatsSource::Attribute,
                    key: "is.vip".to_string(),
                },
            ],
        )
        .expect("traces query");
        crate::sql::ensure_fact_scan_uses_timestamp_pruning(&conn, traces_query.as_str())
            .expect("traces query must satisfy timestamp pruning gate");
        let (total_rows, non_null_0, non_null_1, int_2, bool_3): (i64, i64, i64, i64, i64) = conn
            .query_row(traces_query.as_str(), [], |row| {
                Ok((
                    row.get("total_rows")?,
                    row.get("non_null_0")?,
                    row.get("non_null_1")?,
                    row.get("int_2")?,
                    row.get("bool_3")?,
                ))
            })
            .expect("traces stats query must execute");
        assert_eq!(
            (total_rows, non_null_0, non_null_1, int_2, bool_3),
            (1, 1, 1, 1, 1)
        );

        let logs_query = compile_attribute_stats_query(
            StatsTable::Logs,
            start_ns,
            end_ns,
            &[
                StatsCandidateKey {
                    source: StatsSource::Attribute,
                    key: "mcp.tool.name".to_string(),
                },
                StatsCandidateKey {
                    source: StatsSource::ResourceAttribute,
                    key: "deploy.env".to_string(),
                },
            ],
        )
        .expect("logs query");
        crate::sql::ensure_fact_scan_uses_timestamp_pruning(&conn, logs_query.as_str())
            .expect("logs query must satisfy timestamp pruning gate");
        let (log_rows, log_attr, log_res): (i64, i64, i64) = conn
            .query_row(logs_query.as_str(), [], |row| {
                Ok((
                    row.get("total_rows")?,
                    row.get("non_null_0")?,
                    row.get("non_null_1")?,
                ))
            })
            .expect("logs stats query must execute");
        assert_eq!((log_rows, log_attr, log_res), (1, 1, 1));
    }

    #[test]
    fn compiles_attribute_stats_query_for_keys_containing_sql_keywords() {
        let query = compile_attribute_stats_query(
            StatsTable::Traces,
            1_700_000_000_000_000_000,
            1_700_086_400_000_000_000,
            &[
                StatsCandidateKey {
                    source: StatsSource::Attribute,
                    key: "http.set_cookie".to_string(),
                },
                StatsCandidateKey {
                    source: StatsSource::Attribute,
                    key: "http.set.cookie".to_string(),
                },
                StatsCandidateKey {
                    source: StatsSource::Attribute,
                    key: "db.update.count".to_string(),
                },
                StatsCandidateKey {
                    source: StatsSource::Attribute,
                    key: "cache.load.ms".to_string(),
                },
                StatsCandidateKey {
                    source: StatsSource::ResourceAttribute,
                    key: "record.create.ts".to_string(),
                },
            ],
        )
        .expect("attribute keys containing SQL keywords must not be rejected by TrustedSql");
        let sql = query.as_str();
        assert!(sql.contains("'http.set_cookie'"));
        assert!(sql.contains("'http.set.cookie'"));
        assert!(sql.contains("'db.update.count'"));
        assert!(sql.contains("'cache.load.ms'"));
        assert!(sql.contains("'record.create.ts'"));
    }
}
