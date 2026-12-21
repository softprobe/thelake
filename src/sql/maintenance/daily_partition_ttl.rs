//! Replay-aware daily partition row-level TTL SQL builder (Spec B §5.4 & §6.1).
//!
//! Before deleting daily-partition rows older than `cutoff`, reconciles live
//! against attached PG `rolling_case_index`, `pinned_mocker`, and active replay
//! tables (plus row-level expiration and pinned-tag guards) directly inside the
//! `DELETE` statement so live replay, dedup (`NEVER_EXPIRE_MILLIS`), and pinned
//! rows are NEVER prematurely deleted. Matches `t.trace_id`,
//! `t.attributes['sp_trace_id']`, and `t.attributes['sp.rec.trace_id']`.
//! Designed to execute strictly before `ducklake_expire_snapshots` +
//! `ducklake_cleanup_old_files`.

use crate::sql::literal::{sql_string_literal, timestamp_ns_literal, timestamptz_literal};
use chrono::{DateTime, Utc};

const DAILY_PARTITION_TTL_SQL: &str = include_str!("daily_partition_ttl.sql");
const LEASE_FENCE_SQL: &str = include_str!("daily_partition_ttl_lease_fence.sql");
const PREFLIGHT_PG_ROLLING_SQL: &str = include_str!("daily_partition_ttl_preflight_pg_rolling.sql");
const PREFLIGHT_PG_SQL: &str = include_str!("daily_partition_ttl_preflight_pg.sql");
const GUARD_ROLLING_SQL: &str = include_str!("daily_partition_ttl_guard_rolling.sql");
const GUARD_TRACE_SET_SQL: &str = include_str!("daily_partition_ttl_guard_trace_set.sql");
const GUARD_ROLLING_BY_TRACE_ID_SQL: &str =
    include_str!("daily_partition_ttl_guard_rolling_by_trace_id.sql");
const GUARD_TRACE_SET_BY_TRACE_ID_SQL: &str =
    include_str!("daily_partition_ttl_guard_trace_set_by_trace_id.sql");
const GUARD_PROMOTED_EXP_SQL: &str = include_str!("daily_partition_ttl_guard_promoted_exp.sql");
const DELETE_TRACES_SQL: &str = include_str!("daily_partition_ttl_delete_traces.sql");
const DELETE_NON_TRACES_SQL: &str = include_str!("daily_partition_ttl_delete_non_traces.sql");
const REWRITE_DATA_FILES_SQL: &str = include_str!("daily_partition_ttl_rewrite.sql");
const TABLE_TTL_METADATA_SQL: &str = include_str!("table_ttl_metadata.sql");

/// Query template checking table existence and whether promoted
/// `record_expiration_time` exists on a DuckLake physical table.
pub(crate) fn table_ttl_metadata_sql() -> &'static str {
    TABLE_TTL_METADATA_SQL
}

/// Distributed maintenance lease fence checked before DELETE and before `ducklake_rewrite_data_files`.
#[derive(Debug, Clone, Copy)]
pub struct DailyPartitionTtlFence<'a> {
    pub registry_schema: &'a str,
    pub scope_key: &'a str,
    /// Holder ID for leased runs (`lease_epoch > 0`), or `None` for manual runs (`lease_epoch == 0`),
    /// which still verify no competing active maintenance lease exists.
    pub holder_id: Option<&'a str>,
    pub lease_epoch: i64,
}

/// Attached PostgreSQL tables used to reconcile active replay/rolling/pinned retention
/// before deleting expired rows from DuckLake daily partitions.
#[derive(Debug, Clone, Copy)]
pub struct ReplayRetentionSources<'a> {
    /// Qualified PG `rolling_case_index` table (must expose `app_id`, `trace_id`, `expiration_time`).
    pub rolling_case_index_table: &'a str,
    /// Qualified PG `pinned_mocker` table (must expose `app_id`, `trace_id`).
    /// Required fail-closed when `require_replay_reconciliation == true` on `traces`.
    pub pinned_mocker_table: Option<&'a str>,
    /// Qualified PG active replay table/view (must expose `app_id`, `trace_id`).
    /// Required fail-closed when `require_replay_reconciliation == true` on `traces`.
    pub active_replay_traces_table: Option<&'a str>,
}

/// Parameters for rendering a replay-aware daily partition row-level TTL pass.
pub struct DailyPartitionTtlParams<'a> {
    /// Qualified DuckLake table (e.g. `"softprobe"."shared"."traces"` or `traces`).
    pub physical_table: &'a str,
    /// DuckLake catalog alias passed to `ducklake_rewrite_data_files`.
    pub catalog: &'a str,
    /// DuckLake schema passed to `ducklake_rewrite_data_files`.
    pub schema: &'a str,
    /// Logical table name (`traces`, `logs`, or `scores`).
    pub table: &'a str,
    /// Exclusive upper bound: rows with `timestamp < cutoff` in daily partitions
    /// `DATE(timestamp) <= DATE(cutoff)` are eligible for deletion unless protected.
    pub cutoff: DateTime<Utc>,
    /// Evaluation wall-clock timestamp used to check active `expiration_time` / `record_expiration_time`.
    pub now: DateTime<Utc>,
    /// Whether `traces` has promoted mocker columns (`record_expiration_time`).
    pub has_mocker_columns: bool,
    /// Fail-closed guard: when `true` on `traces`, returns `Err` unless ALL THREE
    /// PG reconciliation tables (`rolling_case_index`, `pinned_mocker`, `active_replay_traces`)
    /// are provided and valid.
    pub require_replay_reconciliation: bool,
    /// PG reconciliation sources (all 3 required when `require_replay_reconciliation` is `true` on `traces`).
    pub replay_retention: Option<ReplayRetentionSources<'a>>,
    /// Optional distributed maintenance lease fence checked before DELETE and before rewrite.
    pub fence: Option<DailyPartitionTtlFence<'a>>,
    /// Whether to append `CALL ducklake_rewrite_data_files(...)` after row-level DELETE.
    pub rewrite_data_files: bool,
}

/// Render a replay-aware daily partition row-level TTL SQL script.
pub fn render_daily_partition_ttl_sql(
    params: &DailyPartitionTtlParams<'_>,
) -> Result<String, String> {
    if !matches!(params.table, "traces" | "logs" | "scores") {
        return Err(format!(
            "unsupported TTL table '{}': expected traces, logs, or scores",
            params.table
        ));
    }
    if params.cutoff > params.now {
        return Err(format!(
            "TTL cutoff {} cannot be in the future relative to now {}",
            params.cutoff, params.now
        ));
    }
    validate_table_ref("physical_table", params.physical_table)?;

    let is_traces = params.table == "traces";
    if params.require_replay_reconciliation {
        let Some(sources) = params.replay_retention else {
            return Err(
                "replay-aware daily partition TTL requires PG rolling_case_index, pinned_mocker, and active_replay_traces reconciliation (fail-closed)"
                    .to_string(),
            );
        };
        if sources.pinned_mocker_table.is_none() {
            return Err(
                "replay-aware daily partition TTL requires PG pinned_mocker reconciliation table (fail-closed)"
                    .to_string(),
            );
        }
        if sources.active_replay_traces_table.is_none() {
            return Err(
                "replay-aware daily partition TTL requires PG active_replay_traces reconciliation table (fail-closed)"
                    .to_string(),
            );
        }
    }

    if let Some(sources) = params.replay_retention {
        validate_table_ref("rolling_case_index_table", sources.rolling_case_index_table)?;
        if let Some(pinned) = sources.pinned_mocker_table {
            validate_table_ref("pinned_mocker_table", pinned)?;
        }
        if let Some(active_replay) = sources.active_replay_traces_table {
            validate_table_ref("active_replay_traces_table", active_replay)?;
        }
    }

    let cutoff_ts = timestamp_ns_literal(&params.cutoff);
    let now_ts = timestamp_ns_literal(&params.now);
    let now_tz = timestamptz_literal(&params.now);
    let now_ms = params.now.timestamp_millis();

    let fence_sql = params
        .fence
        .as_ref()
        .map(render_lease_fence_sql)
        .unwrap_or_default();

    let preflight_sql = if is_traces || params.require_replay_reconciliation {
        render_preflight_pg_sql(params.replay_retention)
    } else {
        String::new()
    };

    let delete_sql = if is_traces {
        render_traces_delete_sql(
            params.physical_table,
            &cutoff_ts,
            &now_ts,
            &now_tz,
            now_ms,
            params.has_mocker_columns,
            params.replay_retention,
        )
    } else {
        render_non_traces_delete_sql(
            params.physical_table,
            &cutoff_ts,
            now_ms,
            params.replay_retention,
        )
    };

    let rewrite_sql = if params.rewrite_data_files {
        REWRITE_DATA_FILES_SQL
            .replace("{{catalog}}", &sql_string_literal(params.catalog))
            .replace("{{table}}", &sql_string_literal(params.table))
            .replace("{{schema}}", &sql_string_literal(params.schema))
    } else {
        String::new()
    };

    Ok(DAILY_PARTITION_TTL_SQL
        .replace("{{pre_delete_fence}}", &fence_sql)
        .replace("{{preflight_pg_sources}}", &preflight_sql)
        .replace("{{delete_expired_rows}}", &delete_sql)
        .replace("{{post_delete_fence}}", &fence_sql)
        .replace("{{rewrite_data_files}}", &rewrite_sql))
}

fn render_lease_fence_sql(fence: &DailyPartitionTtlFence<'_>) -> String {
    let holder_literal = match fence.holder_id {
        Some(holder) => sql_string_literal(holder),
        None => "NULL".to_string(),
    };
    LEASE_FENCE_SQL
        .replace(
            "{{registry_schema}}",
            &quote_identifier(fence.registry_schema),
        )
        .replace("{{scope_key}}", &sql_string_literal(fence.scope_key))
        .replace("{{holder_id}}", &holder_literal)
        .replace("{{lease_epoch}}", &fence.lease_epoch.to_string())
}

fn render_preflight_pg_sql(sources: Option<ReplayRetentionSources<'_>>) -> String {
    let Some(src) = sources else {
        return String::new();
    };
    let mut stmts =
        vec![PREFLIGHT_PG_ROLLING_SQL.replace("{{source_table}}", src.rolling_case_index_table)];
    if let Some(pinned) = src.pinned_mocker_table {
        stmts.push(PREFLIGHT_PG_SQL.replace("{{source_table}}", pinned));
    }
    if let Some(active_replay) = src.active_replay_traces_table {
        stmts.push(PREFLIGHT_PG_SQL.replace("{{source_table}}", active_replay));
    }
    stmts.join("\n")
}

fn render_non_traces_delete_sql(
    physical_table: &str,
    cutoff_ts: &str,
    now_ms: i64,
    sources: Option<ReplayRetentionSources<'_>>,
) -> String {
    let now_ms_str = now_ms.to_string();
    let rolling_guard = sources
        .map(|src| {
            GUARD_ROLLING_BY_TRACE_ID_SQL
                .replace("{{rolling_table}}", src.rolling_case_index_table)
                .replace("{{now_ms}}", &now_ms_str)
        })
        .unwrap_or_default();
    let pinned_guard = sources
        .and_then(|src| src.pinned_mocker_table)
        .map(|table| GUARD_TRACE_SET_BY_TRACE_ID_SQL.replace("{{source_table}}", table))
        .unwrap_or_default();
    let active_replay_guard = sources
        .and_then(|src| src.active_replay_traces_table)
        .map(|table| GUARD_TRACE_SET_BY_TRACE_ID_SQL.replace("{{source_table}}", table))
        .unwrap_or_default();

    DELETE_NON_TRACES_SQL
        .replace("{{physical_table}}", physical_table)
        .replace("{{cutoff_ts}}", cutoff_ts)
        .replace("{{rolling_case_guard}}", &rolling_guard)
        .replace("{{pinned_mocker_guard}}", &pinned_guard)
        .replace("{{active_replay_guard}}", &active_replay_guard)
}

fn render_traces_delete_sql(
    physical_table: &str,
    cutoff_ts: &str,
    now_ts: &str,
    now_tz: &str,
    now_ms: i64,
    has_mocker_columns: bool,
    sources: Option<ReplayRetentionSources<'_>>,
) -> String {
    let now_ms_str = now_ms.to_string();
    let rolling_guard = sources
        .map(|src| {
            GUARD_ROLLING_SQL
                .replace("{{rolling_table}}", src.rolling_case_index_table)
                .replace("{{now_ms}}", &now_ms_str)
        })
        .unwrap_or_default();
    let pinned_guard = sources
        .and_then(|src| src.pinned_mocker_table)
        .map(|table| GUARD_TRACE_SET_SQL.replace("{{source_table}}", table))
        .unwrap_or_default();
    let active_replay_guard = sources
        .and_then(|src| src.active_replay_traces_table)
        .map(|table| GUARD_TRACE_SET_SQL.replace("{{source_table}}", table))
        .unwrap_or_default();
    let promoted_exp_guard = if has_mocker_columns {
        GUARD_PROMOTED_EXP_SQL.replace("{{now_ts}}", now_ts)
    } else {
        String::new()
    };

    DELETE_TRACES_SQL
        .replace("{{physical_table}}", physical_table)
        .replace("{{cutoff_ts}}", cutoff_ts)
        .replace("{{rolling_case_guard}}", &rolling_guard)
        .replace("{{pinned_mocker_guard}}", &pinned_guard)
        .replace("{{active_replay_guard}}", &active_replay_guard)
        .replace("{{promoted_exp_guard}}", &promoted_exp_guard)
        .replace("{{now_ms}}", &now_ms_str)
        .replace("{{now_tz}}", now_tz)
}

fn validate_table_ref(field: &str, value: &str) -> Result<(), String> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(format!("{field} must not be empty"));
    }
    if trimmed.contains(';')
        || trimmed.contains('\'')
        || trimmed.contains("--")
        || trimmed.contains("/*")
        || trimmed.contains("*/")
    {
        return Err(format!("{field} contains disallowed SQL characters"));
    }
    for segment in trimmed.split('.') {
        if segment.is_empty() {
            return Err(format!("{field} contains empty identifier segment"));
        }
        let unquoted = if segment.starts_with('"') && segment.ends_with('"') && segment.len() >= 2 {
            &segment[1..segment.len() - 1]
        } else {
            segment
        };
        if unquoted.is_empty()
            || !unquoted
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '$'))
        {
            return Err(format!(
                "{field} contains invalid SQL identifier segment '{segment}'"
            ));
        }
    }
    Ok(())
}

fn quote_identifier(value: &str) -> String {
    format!("\"{}\"", value.replace('"', "\"\""))
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    const NEVER_EXPIRE_MILLIS: i64 = 253_402_271_999_000;

    #[test]
    fn fail_closed_when_traces_ttl_lacks_any_pg_reconciliation_source_or_has_future_cutoff() {
        let now = Utc.with_ymd_and_hms(2026, 12, 19, 12, 0, 0).unwrap();
        let cutoff = Utc.with_ymd_and_hms(2026, 12, 17, 12, 0, 0).unwrap();

        let err_none = render_daily_partition_ttl_sql(&DailyPartitionTtlParams {
            physical_table: "softprobe.shared.traces",
            catalog: "softprobe",
            schema: "shared",
            table: "traces",
            cutoff,
            now,
            has_mocker_columns: true,
            require_replay_reconciliation: true,
            replay_retention: None,
            fence: None,
            rewrite_data_files: true,
        })
        .expect_err("must fail closed without PG reconciliation sources");
        assert!(err_none.contains("rolling_case_index"));

        let err_missing_pinned = render_daily_partition_ttl_sql(&DailyPartitionTtlParams {
            physical_table: "softprobe.shared.traces",
            catalog: "softprobe",
            schema: "shared",
            table: "traces",
            cutoff,
            now,
            has_mocker_columns: true,
            require_replay_reconciliation: true,
            replay_retention: Some(ReplayRetentionSources {
                rolling_case_index_table: "pg.public.rolling_case_index",
                pinned_mocker_table: None,
                active_replay_traces_table: Some("pg.public.active_replay_traces"),
            }),
            fence: None,
            rewrite_data_files: true,
        })
        .expect_err("must fail closed without pinned_mocker_table");
        assert!(err_missing_pinned.contains("pinned_mocker"));

        let err_missing_active_replay = render_daily_partition_ttl_sql(&DailyPartitionTtlParams {
            physical_table: "softprobe.shared.traces",
            catalog: "softprobe",
            schema: "shared",
            table: "traces",
            cutoff,
            now,
            has_mocker_columns: true,
            require_replay_reconciliation: true,
            replay_retention: Some(ReplayRetentionSources {
                rolling_case_index_table: "pg.public.rolling_case_index",
                pinned_mocker_table: Some("pg.public.pinned_mocker"),
                active_replay_traces_table: None,
            }),
            fence: None,
            rewrite_data_files: true,
        })
        .expect_err("must fail closed without active_replay_traces_table");
        assert!(err_missing_active_replay.contains("active_replay_traces"));

        let future_err = render_daily_partition_ttl_sql(&DailyPartitionTtlParams {
            physical_table: "softprobe.shared.traces",
            catalog: "softprobe",
            schema: "shared",
            table: "traces",
            cutoff: now + chrono::Duration::hours(1),
            now,
            has_mocker_columns: true,
            require_replay_reconciliation: false,
            replay_retention: None,
            fence: None,
            rewrite_data_files: false,
        })
        .expect_err("future cutoff must fail closed");
        assert!(future_err.contains("future"));
    }

    #[test]
    fn daily_partition_ttl_preserves_live_rolling_pinned_dedup_sp_trace_id_and_active_replay_rows_in_duckdb(
    ) {
        let conn = duckdb::Connection::open_in_memory().expect("open duckdb");
        conn.execute_batch(
            r#"
            CREATE TABLE traces (
                app_id VARCHAR NOT NULL,
                trace_id VARCHAR NOT NULL,
                span_id VARCHAR NOT NULL,
                timestamp TIMESTAMP_NS NOT NULL,
                record_category VARCHAR,
                record_expiration_time TIMESTAMP_NS,
                attributes MAP(VARCHAR, VARCHAR)
            );
            CREATE TABLE pg_rolling_case_index (
                app_id VARCHAR NOT NULL,
                trace_id VARCHAR NOT NULL,
                expiration_time BIGINT
            );
            CREATE TABLE pg_pinned_mocker (
                app_id VARCHAR NOT NULL,
                trace_id VARCHAR NOT NULL
            );
            CREATE TABLE pg_active_replay_traces (
                app_id VARCHAR NOT NULL,
                trace_id VARCHAR NOT NULL
            );

            -- 1) Expired pure observation row (< cutoff, not referenced) -> MUST DELETE
            INSERT INTO traces VALUES (
                'app-a', 'tr-expired-obs', 'sp-1', TIMESTAMP '2026-12-10 01:00:00',
                NULL, NULL, MAP {}
            );
            -- 2) Fresh observation row (>= cutoff) -> MUST KEEP
            INSERT INTO traces VALUES (
                'app-a', 'tr-fresh-obs', 'sp-2', TIMESTAMP '2026-12-18 01:00:00',
                NULL, NULL, MAP {}
            );
            -- 3) Old row (< cutoff) still live in PG rolling_case_index (unexpired) -> MUST KEEP
            INSERT INTO traces VALUES (
                'app-a', 'tr-live-rolling', 'sp-3', TIMESTAMP '2026-12-10 02:00:00',
                'Servlet', TIMESTAMP '2026-12-15 00:00:00', MAP {}
            );
            INSERT INTO pg_rolling_case_index VALUES ('app-a', 'tr-live-rolling', 1797800000000);

            -- 4) Old row (< cutoff) whose PG rolling_case_index entry is EXPIRED -> MUST DELETE
            INSERT INTO traces VALUES (
                'app-a', 'tr-expired-rolling', 'sp-4', TIMESTAMP '2026-12-10 03:00:00',
                'Servlet', TIMESTAMP '2026-12-15 00:00:00', MAP {}
            );
            INSERT INTO pg_rolling_case_index VALUES ('app-a', 'tr-expired-rolling', 1700000000000);

            -- 5) Old row (< cutoff) in PG pinned_mocker -> MUST KEEP
            INSERT INTO traces VALUES (
                'app-a', 'tr-pg-pinned', 'sp-5', TIMESTAMP '2026-12-01 00:00:00',
                'Servlet', NULL, MAP {}
            );
            INSERT INTO pg_pinned_mocker VALUES ('app-a', 'tr-pg-pinned');

            -- 6) Old row (< cutoff) referenced by active replay plan -> MUST KEEP
            INSERT INTO traces VALUES (
                'app-a', 'tr-active-replay', 'sp-6', TIMESTAMP '2026-12-05 00:00:00',
                'Servlet', NULL, MAP {}
            );
            INSERT INTO pg_active_replay_traces VALUES ('app-a', 'tr-active-replay');

            -- 7) Old Dedup row (< cutoff) with NEVER_EXPIRE record_expiration_time -> MUST KEEP
            INSERT INTO traces VALUES (
                'app-a', 'tr-dedup-col', 'sp-7', TIMESTAMP '2026-12-01 00:00:00',
                'Servlet', TIMESTAMP '2200-01-01 00:00:00', MAP {}
            );

            -- 8) Old Dedup row (< cutoff) with v1 sp.rec.expiration_ms = NEVER_EXPIRE_MILLIS -> MUST KEEP
            INSERT INTO traces VALUES (
                'app-a', 'tr-dedup-v1-attr', 'sp-8', TIMESTAMP '2026-12-01 00:00:00',
                'Servlet', NULL, MAP {'sp.rec.expiration_ms': '253402271999000'}
            );

            -- 9) Old Pinned row (< cutoff) with spPinnedNote in sp_tags_json -> MUST KEEP
            INSERT INTO traces VALUES (
                'app-a', 'tr-pinned-tag', 'sp-9', TIMESTAMP '2026-12-01 00:00:00',
                'Servlet', NULL, MAP {'sp_tags_json': '{"spPinnedNote":"keep forever"}'}
            );

            -- 10) Cross-app isolation: app-b has same trace_id as app-a's live rolling case -> app-b expired row MUST DELETE
            INSERT INTO traces VALUES (
                'app-b', 'tr-live-rolling', 'sp-10', TIMESTAMP '2026-12-10 02:00:00',
                NULL, NULL, MAP {}
            );

            -- 11) Old row (< cutoff) whose normalized OTel trace_id differs from PG's original non-32-hex sp_trace_id -> MUST KEEP
            INSERT INTO traces VALUES (
                'app-a', 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', 'sp-11', TIMESTAMP '2026-12-01 00:00:00',
                'Servlet', NULL, MAP {'sp_trace_id': 'arex-uuid-9999-live'}
            );
            INSERT INTO pg_rolling_case_index VALUES ('app-a', 'arex-uuid-9999-live', 1797800000000);

            -- 12) Old row (< cutoff) protected via sp.rec.trace_id in active replay -> MUST KEEP
            INSERT INTO traces VALUES (
                'app-a', 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb', 'sp-12', TIMESTAMP '2026-12-01 00:00:00',
                'Servlet', NULL, MAP {'sp.rec.trace_id': 'rec-nonhex-replay-42'}
            );
            INSERT INTO pg_active_replay_traces VALUES ('app-a', 'rec-nonhex-replay-42');
            "#,
        )
        .expect("seed tables");

        assert_eq!(NEVER_EXPIRE_MILLIS, 253_402_271_999_000);

        let now = Utc.with_ymd_and_hms(2026, 12, 19, 12, 0, 0).unwrap();
        let cutoff = Utc.with_ymd_and_hms(2026, 12, 17, 12, 0, 0).unwrap();
        let sql = render_daily_partition_ttl_sql(&DailyPartitionTtlParams {
            physical_table: "traces",
            catalog: "softprobe",
            schema: "shared",
            table: "traces",
            cutoff,
            now,
            has_mocker_columns: true,
            require_replay_reconciliation: true,
            replay_retention: Some(ReplayRetentionSources {
                rolling_case_index_table: "pg_rolling_case_index",
                pinned_mocker_table: Some("pg_pinned_mocker"),
                active_replay_traces_table: Some("pg_active_replay_traces"),
            }),
            fence: None,
            rewrite_data_files: false,
        })
        .expect("render TTL SQL");

        // Must evaluate NOT EXISTS directly against PG tables (no stale temp table snapshot)
        assert!(!sql.contains("CREATE OR REPLACE TEMP TABLE"));
        assert!(sql.contains("FROM pg_rolling_case_index AS r"));
        assert!(sql.contains("FROM pg_pinned_mocker AS p"));
        assert!(sql.contains("FROM pg_active_replay_traces AS p"));

        conn.execute_batch(&sql).expect("execute TTL SQL in DuckDB");

        let mut stmt = conn
            .prepare("SELECT span_id FROM traces ORDER BY span_id")
            .expect("prepare");
        let surviving: Vec<String> = stmt
            .query_map([], |r| r.get(0))
            .expect("query")
            .map(|r| r.unwrap())
            .collect();

        assert_eq!(
            surviving,
            vec![
                "sp-11", // protected via attributes['sp_trace_id'] in PG rolling_case_index
                "sp-12", // protected via attributes['sp.rec.trace_id'] in PG active_replay_traces
                "sp-2",  // fresh observation >= cutoff
                "sp-3",  // live in PG rolling_case_index
                "sp-5",  // in PG pinned_mocker
                "sp-6",  // in PG active_replay_traces
                "sp-7",  // dedup NEVER_EXPIRE column
                "sp-8",  // dedup v1 sp.rec.expiration_ms attribute
                "sp-9",  // spPinnedNote tag
            ],
            "only expired unprotected rows (sp-1, sp-4, sp-10) may be deleted"
        );
    }

    #[test]
    fn ttl_sql_includes_lease_fences_and_rewrite_data_files_in_order() {
        let now = Utc.with_ymd_and_hms(2026, 12, 19, 12, 0, 0).unwrap();
        let cutoff = Utc.with_ymd_and_hms(2026, 12, 17, 12, 0, 0).unwrap();
        let sql = render_daily_partition_ttl_sql(&DailyPartitionTtlParams {
            physical_table: "\"softprobe\".\"shared\".\"traces\"",
            catalog: "softprobe",
            schema: "shared",
            table: "traces",
            cutoff,
            now,
            has_mocker_columns: false,
            require_replay_reconciliation: true,
            replay_retention: Some(ReplayRetentionSources {
                rolling_case_index_table: "__pg.public.rolling_case_index",
                pinned_mocker_table: Some("__pg.public.pinned_mocker"),
                active_replay_traces_table: Some("__pg.public.active_replay_traces"),
            }),
            fence: Some(DailyPartitionTtlFence {
                registry_schema: "softprobe",
                scope_key: "default",
                holder_id: Some("node-1"),
                lease_epoch: 7,
            }),
            rewrite_data_files: true,
        })
        .expect("render SQL");

        assert_eq!(sql.matches("error('maintenance lease lost')").count(), 2);
        let preflight_pos = sql
            .find("SELECT app_id, trace_id, expiration_time FROM __pg.public.rolling_case_index LIMIT 0")
            .unwrap();
        let delete_pos = sql
            .find("DELETE FROM \"softprobe\".\"shared\".\"traces\"")
            .unwrap();
        let rewrite_pos = sql.find("CALL ducklake_rewrite_data_files(").unwrap();
        assert!(preflight_pos < delete_pos);
        assert!(delete_pos < rewrite_pos);
        assert!(!sql.contains("record_expiration_time"));
    }

    #[test]
    fn daily_partition_ttl_preserves_logs_and_scores_for_live_rolling_pinned_and_active_replay_traces(
    ) {
        let conn = duckdb::Connection::open_in_memory().expect("open duckdb");
        conn.execute_batch(
            r#"
            CREATE TABLE logs (
                trace_id VARCHAR,
                body VARCHAR,
                timestamp TIMESTAMP_NS NOT NULL
            );
            CREATE TABLE scores (
                score_id VARCHAR,
                trace_id VARCHAR,
                timestamp TIMESTAMP_NS NOT NULL
            );
            CREATE TABLE pg_rolling_case_index (
                app_id VARCHAR NOT NULL,
                trace_id VARCHAR NOT NULL,
                expiration_time BIGINT
            );
            CREATE TABLE pg_pinned_mocker (
                app_id VARCHAR NOT NULL,
                trace_id VARCHAR NOT NULL
            );
            CREATE TABLE pg_active_replay_traces (
                app_id VARCHAR NOT NULL,
                trace_id VARCHAR NOT NULL
            );

            INSERT INTO pg_rolling_case_index VALUES ('app-a', 'tr-live', 1797800000000);
            INSERT INTO pg_pinned_mocker VALUES ('app-a', 'tr-pinned');
            INSERT INTO pg_active_replay_traces VALUES ('app-a', 'tr-replay');

            INSERT INTO logs VALUES
              ('tr-expired', 'drop', TIMESTAMP '2026-12-01 00:00:00'),
              ('tr-live', 'keep-live', TIMESTAMP '2026-12-01 00:00:00'),
              ('tr-pinned', 'keep-pinned', TIMESTAMP '2026-12-01 00:00:00'),
              ('tr-replay', 'keep-replay', TIMESTAMP '2026-12-01 00:00:00'),
              ('tr-fresh', 'keep-fresh', TIMESTAMP '2026-12-18 00:00:00');

            INSERT INTO scores VALUES
              ('sc-expired', 'tr-expired', TIMESTAMP '2026-12-01 00:00:00'),
              ('sc-live', 'tr-live', TIMESTAMP '2026-12-01 00:00:00'),
              ('sc-pinned', 'tr-pinned', TIMESTAMP '2026-12-01 00:00:00'),
              ('sc-replay', 'tr-replay', TIMESTAMP '2026-12-01 00:00:00'),
              ('sc-fresh', 'tr-fresh', TIMESTAMP '2026-12-18 00:00:00');
            "#,
        )
        .expect("seed");

        let now = Utc.with_ymd_and_hms(2026, 12, 19, 12, 0, 0).unwrap();
        let cutoff = Utc.with_ymd_and_hms(2026, 12, 17, 12, 0, 0).unwrap();
        let sources = ReplayRetentionSources {
            rolling_case_index_table: "pg_rolling_case_index",
            pinned_mocker_table: Some("pg_pinned_mocker"),
            active_replay_traces_table: Some("pg_active_replay_traces"),
        };

        for table in ["logs", "scores"] {
            let sql = render_daily_partition_ttl_sql(&DailyPartitionTtlParams {
                physical_table: table,
                catalog: "softprobe",
                schema: "shared",
                table,
                cutoff,
                now,
                has_mocker_columns: false,
                require_replay_reconciliation: true,
                replay_retention: Some(sources),
                fence: None,
                rewrite_data_files: false,
            })
            .expect("render non-traces TTL");
            conn.execute_batch(&sql).expect("execute non-traces TTL");
        }

        let mut stmt = conn
            .prepare("SELECT body FROM logs ORDER BY body")
            .expect("prep logs");
        let surviving_logs: Vec<String> = stmt
            .query_map([], |r| r.get(0))
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(
            surviving_logs,
            vec!["keep-fresh", "keep-live", "keep-pinned", "keep-replay"]
        );

        let mut stmt = conn
            .prepare("SELECT score_id FROM scores ORDER BY score_id")
            .expect("prep scores");
        let surviving_scores: Vec<String> = stmt
            .query_map([], |r| r.get(0))
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(
            surviving_scores,
            vec!["sc-fresh", "sc-live", "sc-pinned", "sc-replay"]
        );
    }
}
