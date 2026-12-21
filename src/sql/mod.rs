//! Production lake SQL — recipes, bounds, literals, schema registry.
//!
//! Design: [`docs/architecture/sql-and-schema.md`](../../docs/architecture/sql-and-schema.md).
//! Callers outside this package must not embed SQL verbs.

pub mod bounds;
pub(crate) mod ducklake;
pub mod health;
pub mod lake_reads;
pub mod literal;
pub mod llm;
pub mod logs;
pub mod maintenance;
pub(crate) mod metadata_postgres;
pub(crate) mod paging;
pub mod promotion;
pub(crate) mod promotion_stats;
pub mod schema;
pub mod session_summary;
pub mod telemetry;
pub mod tempo;
// The typed boundary is introduced before its first engine consumer so the
// contract can be reviewed independently of the query migration.
#[allow(dead_code)]
pub(crate) mod trusted;
pub mod writer;

#[cfg(test)]
pub(crate) use bounds::assert_sql_has_otlp_time_predicates;
pub(crate) use bounds::ensure_fact_scan_uses_timestamp_pruning;
#[cfg(test)]
pub(crate) use bounds::ensure_sql_has_bare_timestamp_predicate;
pub(crate) use bounds::push_otlp_ns_window_predicates;
pub(crate) use bounds::verify_read_only_with_duckdb;
pub(crate) use bounds::{
    execute_batch_checked, execute_batch_for_parquet_ingest, execute_maintenance_script,
    prepare_checked, prepare_for_parquet_ingest,
};
pub use bounds::{
    push_otlp_time_predicates, query_window_from_exclusive_ns, validate_read_only_sql, QueryWindow,
    ReadOnlySqlError, TimestampFilteredSql, ValidatedReadOnlySql,
};
pub use literal::{sql_string_literal, timestamp_ns_literal, timestamptz_literal};

pub use schema::{
    fact_table_specs, insert_order_by, is_otlp_table, qualified_table_name, table_spec, TableSpec,
    LOGS, OTLP_TABLES, SCORES, SCORE_CONFIGS, TRACES,
};

const USAGE_LEAF_CTE_SQL: &str = include_str!("usage_leaf_cte.sql");

/// Schema-awareness flags for optional physical promoted replay columns on `traces` (§1.2, P0-02).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ObservationVisibilityColumns {
    pub has_record_replay_id: bool,
    pub has_record_environment: bool,
}

impl ObservationVisibilityColumns {
    pub const fn has_any_promoted_replay_col(self) -> bool {
        self.has_record_replay_id || self.has_record_environment
    }
}

/// DuckDB SQL expression stripping the exact 25-codepoint Rust `char::is_whitespace()`
/// (`Unicode White_Space` property: ASCII `\t\n\x0b\x0c\r `, U+0085 NEL, U+00A0 NBSP,
/// U+1680, U+2000..=U+200A, U+2028, U+2029, U+202F, U+205F, U+3000 — explicitly
/// excluding U+FEFF BOM which Rust `str::trim()` preserves).
pub(crate) fn sql_trim_ws(expr: &str) -> String {
    format!(
        "regexp_replace({expr}, '^[\\t\\n\\x0b\\x0c\\r \\x{{0085}}\\x{{00A0}}\\x{{1680}}\\x{{2000}}-\\x{{200A}}\\x{{2028}}\\x{{2029}}\\x{{202F}}\\x{{205F}}\\x{{3000}}]+|[\\t\\n\\x0b\\x0c\\r \\x{{0085}}\\x{{00A0}}\\x{{1680}}\\x{{2000}}-\\x{{200A}}\\x{{2028}}\\x{{2029}}\\x{{202F}}\\x{{205F}}\\x{{3000}}]+$', '', 'g')"
    )
}

/// DuckDB SQL expression matching Rust `trimmed.parse::<i64>().ok() == Some(2)` strictly
/// (ASCII integer grammar `^[+-]?[0-9]+$`; rejects `"2.4"`, `"2.0"`, `"2e0"` that DuckDB
/// `TRY_CAST(... AS BIGINT)` otherwise rounds/coerces to `2`).
fn sql_env_not_replay_2(trimmed_expr: &str) -> String {
    format!(
        "CASE WHEN regexp_matches({trimmed_expr}, '^[+-]?[0-9]+$') THEN COALESCE(TRY_CAST({trimmed_expr} AS BIGINT), 0) ELSE 0 END <> 2"
    )
}

/// Single shared generator for the unified §1.2 `isObservationVisible` SQL predicate (P0-01, P0-02).
///
/// Guarantees exact Rust/SQL parity across ALL readers & materializers:
/// - `sp.obs.mode` strictly absent OR exact VARCHAR `'legacy'` on BOTH `attributes` and
///   `resource_attributes` (distinguishes absent key from present JSON `null`, empty `""`,
///   whitespace-only, numeric, or unknown values)
/// - All 6 replay ID keys (Span & Resource) + optional physical `record_replay_id` column
///   normalized with full Unicode/ASCII whitespace trimming (`\t`, `\r`, `\n`, space, etc.)
/// - All 4 replay environment keys (Span & Resource) + optional physical `record_environment`
///   column compared numerically (`COALESCE(TRY_CAST(trimmed AS BIGINT), 0) <> 2`)
/// - Both `sp.mode` and `sp_mode` (Span & Resource) trimmed + lowercased `NOT IN ('replay', 'full-replay')`
pub fn observation_visible_sql_for_columns(
    table_prefix: &str,
    cols: ObservationVisibilityColumns,
) -> String {
    use crate::payload_policy::visibility;

    let p = table_prefix;
    let mut parts: Vec<String> = Vec::with_capacity(28);

    // 1) Fail-closed `sp.obs.mode`: ONLY absent key OR exact JSON VARCHAR `'legacy'` is visible.
    for bag in ["attributes", "resource_attributes"] {
        parts.push(format!(
            "(COALESCE(json_exists(CAST({p}{bag} AS JSON), '$.\"{key}\"'), FALSE) = FALSE \
             OR (json_type(CAST({p}{bag} AS JSON), '$.\"{key}\"') = 'VARCHAR' \
                 AND COALESCE(TRY_CAST({p}{bag}['{key}'] AS VARCHAR), '') = '{legacy}'))",
            key = visibility::OBS_MODE_KEY,
            legacy = visibility::OBS_MODE_ALLOWED_VISIBLE,
        ));
    }

    // 2) Replay ID keys (all 6 across Span & Resource) + optional physical `record_replay_id`.
    if cols.has_record_replay_id {
        let trimmed = sql_trim_ws(&format!("CAST({p}record_replay_id AS VARCHAR)"));
        parts.push(format!("COALESCE({trimmed}, '') = ''"));
    }
    for bag in ["attributes", "resource_attributes"] {
        for key in visibility::REPLAY_ID_KEYS {
            let trimmed = sql_trim_ws(&format!("CAST({p}{bag}['{key}'] AS VARCHAR)"));
            parts.push(format!("COALESCE({trimmed}, '') = ''"));
        }
    }

    // 3) Replay environment == 2 (all 4 across Span & Resource) + optional physical `record_environment`.
    if cols.has_record_environment {
        let trimmed = sql_trim_ws(&format!("CAST({p}record_environment AS VARCHAR)"));
        parts.push(sql_env_not_replay_2(&trimmed));
    }
    for bag in ["attributes", "resource_attributes"] {
        for key in visibility::REPLAY_ENVIRONMENT_KEYS {
            let trimmed = sql_trim_ws(&format!("CAST({p}{bag}['{key}'] AS VARCHAR)"));
            parts.push(sql_env_not_replay_2(&trimmed));
        }
    }

    // 4) Replay mode (`sp.mode` and `sp_mode` across Span & Resource).
    for bag in ["attributes", "resource_attributes"] {
        for key in visibility::REPLAY_MODE_KEYS {
            let trimmed = sql_trim_ws(&format!("CAST({p}{bag}['{key}'] AS VARCHAR)"));
            parts.push(format!(
                "LOWER(COALESCE({trimmed}, '')) NOT IN ('replay', 'full-replay')"
            ));
        }
    }

    format!("({})", parts.join(" AND "))
}

/// Cached unqualified base-schema `isObservationVisible` SQL predicate generated from the single
/// shared [`observation_visible_sql_for_columns`] implementation.
pub fn observation_visible_base_sql() -> &'static str {
    static BASE: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    BASE.get_or_init(|| {
        observation_visible_sql_for_columns("", ObservationVisibilityColumns::default())
    })
}

/// Cached Tempo ` AND (<isObservationVisible>)` base-schema filter generated from the single shared
/// implementation (eliminating drift between `observation_visible.sql` and Tempo's filter).
pub fn tempo_obs_isolation_filter_sql() -> &'static str {
    static TEMPO_BASE: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    TEMPO_BASE.get_or_init(|| format!(" AND {}", observation_visible_base_sql()))
}

/// Table-qualified variant of [`observation_visible_base_sql`] (e.g. `table_prefix = "traces."`).
pub fn observation_visible_sql_qualified(table_prefix: &str) -> String {
    observation_visible_sql_for_columns(table_prefix, ObservationVisibilityColumns::default())
}

/// Fast-path check whether a compiled SQL query contains the base `isObservationVisible` predicate
/// and should be specialized with live physical promoted replay columns on the connection.
pub(crate) fn sql_contains_observation_visibility_predicate(sql: &str) -> bool {
    sql.contains(observation_visible_base_sql())
        || sql.contains(&observation_visible_sql_qualified("traces."))
}

/// Shared fail-closed classifier identifying ONLY a genuine missing target table `DESCRIBE` error
/// for `table_ref` itself — never matching broken views whose backing relation is missing
/// (`Table with name upstream does not exist!`) or unrelated catalog errors (R2 P0-02, R3 P0-06).
pub(crate) fn is_missing_target_table_error(err: &dyn std::fmt::Display, table_ref: &str) -> bool {
    let parts: Vec<String> = table_ref
        .split('.')
        .map(|s| s.trim().trim_matches('"').to_ascii_lowercase())
        .filter(|s| !s.is_empty())
        .collect();
    let Some(bare_table) = parts.last() else {
        return false;
    };
    let lower = err.to_string().to_ascii_lowercase();
    if lower.contains(&format!("table with name {bare_table} does not exist"))
        || lower.contains(&format!("table with name \"{bare_table}\" does not exist"))
    {
        return true;
    }
    if parts.len() >= 2 {
        let schema_table = format!("{}.{}", parts[parts.len() - 2], bare_table);
        if lower.contains(&format!("table with name {schema_table} does not exist"))
            || lower.contains(&format!(
                "table with name \"{schema_table}\" does not exist"
            ))
        {
            return true;
        }
    }
    false
}

/// Confirm via DuckDB catalog metadata (`duckdb_tables()` and `duckdb_views()`) that `table_ref`
/// truly does NOT exist before downgrading a `DESCRIBE` error to "table absent" (R4 P0-06).
///
/// If the target relation DOES exist (e.g., a broken `main.traces` view referencing a dropped
/// `aux.traces` backing table, whose `DESCRIBE` error literally says `Table with name traces does
/// not exist!`), OR if catalog inspection itself fails, returns `false` so callers propagate the
/// original `DESCRIBE` error fail-closed.
pub(crate) fn is_confirmed_missing_relation(
    conn: &duckdb::Connection,
    err: &dyn std::fmt::Display,
    table_ref: &str,
) -> bool {
    if !is_missing_target_table_error(err, table_ref) {
        return false;
    }
    let parts: Vec<String> = table_ref
        .split('.')
        .map(|s| s.trim().trim_matches('"').to_ascii_lowercase())
        .filter(|s| !s.is_empty())
        .collect();
    let (db_opt, schema_opt, rel_name): (Option<&str>, Option<&str>, &str) = match parts.as_slice()
    {
        [rel] => (None, None, rel.as_str()),
        [schema, rel] => (None, Some(schema.as_str()), rel.as_str()),
        [.., db, schema, rel] => (Some(db.as_str()), Some(schema.as_str()), rel.as_str()),
        [] => return false,
    };
    const RELATION_EXISTS_SQL: &str = include_str!("ducklake/relation_exists.sql");
    match conn.query_row(
        RELATION_EXISTS_SQL,
        duckdb::params![db_opt, schema_opt, rel_name],
        |row| row.get::<_, bool>(0),
    ) {
        Ok(exists) => !exists,
        Err(_) => false,
    }
}

/// Inspect physical `traces` columns on an attached DuckDB connection to detect optional promoted
/// replay columns (`record_replay_id`, `record_environment`).
///
/// Fail-closed (R2 P0-02, R4 P0-06): ONLY a confirmed absent relation (`DESCRIBE` missing-target
/// error AND absent from `duckdb_tables()` / `duckdb_views()`) maps to
/// `ObservationVisibilityColumns::default()`. Every other catalog/metadata error is propagated so
/// broken views or transient probe failures can NEVER silently bypass physical replay isolation.
pub(crate) fn probe_traces_visibility_columns(
    conn: &duckdb::Connection,
    table_ref: &str,
) -> anyhow::Result<ObservationVisibilityColumns> {
    match crate::storage::schema::describe_table_columns(conn, table_ref) {
        Ok(cols) => Ok(ObservationVisibilityColumns {
            has_record_replay_id: cols.contains_key("record_replay_id"),
            has_record_environment: cols.contains_key("record_environment"),
        }),
        Err(err) if is_confirmed_missing_relation(conn, &err, table_ref) => {
            Ok(ObservationVisibilityColumns::default())
        }
        Err(err) => Err(anyhow::anyhow!(
            "failed probing traces visibility columns on {table_ref}: {err}"
        )),
    }
}

/// Specialize any compiled query containing the base `isObservationVisible` predicate to also
/// enforce whichever physical promoted replay columns exist on the live `traces` table (P0-02).
pub(crate) fn specialize_observation_visibility_sql(
    sql: &str,
    cols: ObservationVisibilityColumns,
) -> String {
    if !cols.has_any_promoted_replay_col() {
        return sql.to_string();
    }
    let base_unqual = observation_visible_base_sql();
    let base_qual = observation_visible_sql_qualified("traces.");
    let spec_unqual = observation_visible_sql_for_columns("", cols);
    let spec_qual = observation_visible_sql_for_columns("traces.", cols);
    sql.replace(&base_qual, &spec_qual)
        .replace(base_unqual, &spec_unqual)
}

/// Schema-aware variant of [`observation_visible_base_sql`].
pub fn mixed_fleet_obs_isolation_sql(_has_record_category_column: bool) -> &'static str {
    observation_visible_base_sql()
}

pub(crate) fn render_usage_leaf_ctes(scope_col: &str, dedup_order_col: &str) -> String {
    USAGE_LEAF_CTE_SQL
        .replace("{{scope_col}}", scope_col)
        .replace("{{dedup_order_col}}", dedup_order_col)
}

#[cfg(test)]
mod locality_tests {
    use std::fs;
    use std::path::Path;

    /// SQL verb tokens that must not appear as string literals outside `src/sql/` (+ tests).
    fn looks_like_sql_verb_literal(line: &str) -> bool {
        let t = line.trim();
        // Heuristic: assignment or format! / concat building SELECT/INSERT/…
        let upper = t.to_ascii_uppercase();
        let has_verb = [
            "SELECT ",
            "INSERT ",
            "UPDATE ",
            "DELETE ",
            "CREATE TABLE",
            "ALTER TABLE",
            "ATTACH ",
            "COPY ",
            "EXPLAIN ",
        ]
        .iter()
        .any(|v| upper.contains(v));
        if !has_verb {
            return false;
        }
        // Ignore comments and this test module's own needles.
        if t.starts_with("//") || t.starts_with("///") || t.contains("looks_like_sql_verb") {
            return false;
        }
        // String literal containing SQL
        t.contains('"') || t.contains('\'')
    }

    /// Drop `#[cfg(test)] mod … { … }` bodies so embedded unit-test SQL is not flagged.
    fn without_cfg_test_modules(text: &str) -> String {
        let lines: Vec<&str> = text.lines().collect();
        let mut out = Vec::with_capacity(lines.len());
        let mut i = 0;
        while i < lines.len() {
            let trimmed = lines[i].trim();
            if trimmed.starts_with("#[cfg(test)]") {
                // Skip attribute + following `mod name { ... }` (or inline attrs).
                i += 1;
                while i < lines.len() && lines[i].trim().starts_with("#[") {
                    i += 1;
                }
                if i < lines.len() && lines[i].trim().starts_with("mod ") {
                    let mut depth = 0i32;
                    let mut started = false;
                    while i < lines.len() {
                        for ch in lines[i].chars() {
                            if ch == '{' {
                                depth += 1;
                                started = true;
                            } else if ch == '}' {
                                depth -= 1;
                            }
                        }
                        i += 1;
                        if started && depth <= 0 {
                            break;
                        }
                    }
                    continue;
                }
                continue;
            }
            out.push(lines[i]);
            i += 1;
        }
        out.join("\n")
    }

    fn walk_rs(dir: &Path, hits: &mut Vec<String>) {
        let Ok(entries) = fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                if path.file_name().and_then(|n| n.to_str()) == Some("sql") {
                    continue; // allowed
                }
                walk_rs(&path, hits);
            } else if path.extension().and_then(|e| e.to_str()) == Some("rs") {
                let text = without_cfg_test_modules(&fs::read_to_string(&path).unwrap_or_default());
                for (i, line) in text.lines().enumerate() {
                    if looks_like_sql_verb_literal(line) {
                        // Allow re-exports / thin wrappers that only mention verbs in docs —
                        // still flag real string literals with SQL.
                        if line.contains("format!(")
                            || line.contains("concat!(")
                            || (line.contains('"') && line.to_ascii_uppercase().contains("SELECT "))
                            || (line.contains('"') && line.to_ascii_uppercase().contains("INSERT "))
                            || (line.contains('"')
                                && line.to_ascii_uppercase().contains("ALTER TABLE"))
                            || (line.contains('"')
                                && line.to_ascii_uppercase().contains("CREATE TABLE"))
                        {
                            hits.push(format!("{}:{}:{}", path.display(), i + 1, line.trim()));
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn production_sql_only_under_src_sql() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut hits = Vec::new();
        walk_rs(&root, &mut hits);
        // Test fixtures and explicitly classified connection/bootstrap SQL are
        // the only exceptions. Keep this file-level list narrow: directory-wide
        // exemptions hide production fact SQL regressions.
        //
        // STOP: make sure you fully understand this list before adding to it. You must be careful to add
        // an exemption only when the SQL is absolutely safe to skip the gate check!!!
        let allowed = [
            "/bin/",
            "_tests.rs",
            "/tests.rs",
            "/unit_tests.rs",
            "/promotion.rs",
            "/workspace.rs",
            "/async_jobs/tests.rs",
            "/session_summary/ddl.rs",
            "/session_summary/dirty.rs",
            "/session_summary/reduce.rs",
            "/session_summary/tests.rs",
            "/api/health.rs",
            "/storage/schema/ducklake_partition.rs",
            "/storage/schema/otlp_layout.rs",
            "/storage/schema/attribute_map.rs",
            "/storage/ducklake/attach.rs",
            "/storage/ducklake/layout.rs",
            "/storage/ducklake/promotion.rs",
            "/storage/ducklake/writer.rs",
            "/storage/duckdb/cache.rs",
            "/query/engine.rs",
            "/storage/ducklake/workspace_views.rs",
        ];
        let hard: Vec<_> = hits
            .into_iter()
            .filter(|h| !allowed.iter().any(|t| h.contains(t)))
            .collect();
        assert!(
            hard.is_empty(),
            "SQL verb literals outside src/sql/:\n{}",
            hard.join("\n")
        );
    }

    #[test]
    fn representative_trace_log_recipes_are_gate_checked() {
        let bounded_trace = crate::sql::telemetry::details_spans_sql(
            "*",
            "timestamp >= '2026-09-10'::TIMESTAMP_NS",
            10,
        );
        let bounded_log = crate::sql::logs::scan_sql(
            " AND timestamp <= '2026-09-11'::TIMESTAMP_NS",
            "NULL::VARCHAR AS promoted",
            10,
        );
        for sql in [bounded_trace, bounded_log] {
            assert!(
                crate::sql::ensure_sql_has_bare_timestamp_predicate(&sql).is_ok(),
                "recipe must carry its timestamp predicate:\n{sql}"
            );
        }
        assert!(crate::sql::ensure_sql_has_bare_timestamp_predicate(
            &crate::sql::telemetry::details_spans_sql("*", "trace_id = 'x'", 10)
        )
        .is_err());
    }

    #[test]
    fn lower_layers_must_not_depend_on_api() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut violations = Vec::new();
        for subtree in ["sql", "session_summary", "query"] {
            let dir = root.join(subtree);
            walk_api_refs(&dir, &mut violations);
        }
        assert!(
            violations.is_empty(),
            "sql/session_summary/query must not reference crate::api:\n{}",
            violations.join("\n")
        );
    }

    fn walk_api_refs(path: &Path, violations: &mut Vec<String>) {
        let Ok(entries) = fs::read_dir(path) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk_api_refs(&path, violations);
                continue;
            }
            if path.extension().and_then(|e| e.to_str()) != Some("rs") {
                continue;
            }
            let name = path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or_default();
            if name.ends_with("_tests.rs") || name == "tests.rs" || name == "unit_tests.rs" {
                continue;
            }
            let text = without_cfg_test_modules(&fs::read_to_string(&path).unwrap_or_default());
            for (i, line) in text.lines().enumerate() {
                let trimmed = line.trim();
                if trimmed.starts_with("//") {
                    continue;
                }
                if trimmed.contains("crate::api::") || trimmed.contains("use crate::api") {
                    violations.push(format!("{}:{}:{}", path.display(), i + 1, trimmed));
                }
            }
        }
    }

    #[test]
    fn query_engine_must_not_embed_sql_verb_literals() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/query");
        let mut hits = Vec::new();
        walk_rs(&root, &mut hits);
        assert!(
            hits.is_empty(),
            "QueryEngine is execute-only; SQL verbs belong in sql/:\n{}",
            hits.join("\n")
        );
    }

    #[test]
    fn appstate_trusted_sql_helper_must_not_exist() {
        let api_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/api");
        let mut violations = Vec::new();
        walk_forbidden_token(
            &api_root,
            "execute_tenant_scoped_trusted_sql",
            &mut violations,
        );
        assert!(
            violations.is_empty(),
            "AppState::execute_tenant_scoped_trusted_sql must be removed; product handlers use WorkspaceContext / QueryEngine typed methods:\n{}",
            violations.join("\n")
        );
    }

    fn walk_forbidden_token(path: &Path, token: &str, violations: &mut Vec<String>) {
        let Ok(entries) = fs::read_dir(path) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk_forbidden_token(&path, token, violations);
                continue;
            }
            if path.extension().and_then(|e| e.to_str()) != Some("rs") {
                continue;
            }
            let name = path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or_default();
            if name.ends_with("_tests.rs") || name == "tests.rs" || name == "unit_tests.rs" {
                continue;
            }
            let text = without_cfg_test_modules(&fs::read_to_string(&path).unwrap_or_default());
            for (i, line) in text.lines().enumerate() {
                let trimmed = line.trim();
                if trimmed.starts_with("//") {
                    continue;
                }
                if trimmed.contains(token) {
                    violations.push(format!("{}:{}:{}", path.display(), i + 1, trimmed));
                }
            }
        }
    }

    #[test]
    fn approved_query_minting_stays_inside_sql() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut violations = Vec::new();
        walk_approved_query(&root, &mut violations);
        assert!(
            violations.is_empty(),
            "approved_query may only appear under src/sql/:\n{}",
            violations.join("\n")
        );
    }

    fn walk_approved_query(path: &Path, violations: &mut Vec<String>) {
        let Ok(entries) = fs::read_dir(path) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                if path.file_name().and_then(|n| n.to_str()) == Some("sql") {
                    continue;
                }
                walk_approved_query(&path, violations);
                continue;
            }
            if path.extension().and_then(|e| e.to_str()) != Some("rs") {
                continue;
            }
            let name = path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or_default();
            if name.ends_with("_tests.rs") || name == "tests.rs" || name == "unit_tests.rs" {
                continue;
            }
            let text = without_cfg_test_modules(&fs::read_to_string(&path).unwrap_or_default());
            for (i, line) in text.lines().enumerate() {
                let trimmed = line.trim();
                if trimmed.starts_with("//") {
                    continue;
                }
                if trimmed.contains("approved_query") {
                    violations.push(format!("{}:{}:{}", path.display(), i + 1, trimmed));
                }
            }
        }
    }

    #[test]
    fn domain_duckdb_connections_stay_inside_approved_engines() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut violations = Vec::new();
        let approved = [
            "/ingest/",
            "/control_plane/",
            "/query/",
            "/compaction/",
            "/storage/",
            "/sql/bounds/",
            "/sql/mod.rs",
        ];

        fn walk(path: &Path, approved: &[&str], violations: &mut Vec<String>) {
            let Ok(entries) = fs::read_dir(path) else {
                return;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    walk(&path, approved, violations);
                    continue;
                }
                if path.extension().and_then(|e| e.to_str()) != Some("rs") {
                    continue;
                }
                let file_name = path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .unwrap_or("");
                if file_name.ends_with("_tests.rs") || file_name == "tests.rs" {
                    continue;
                }
                let text = without_cfg_test_modules(&fs::read_to_string(&path).unwrap_or_default());
                let uses_connection = text.lines().any(|line| {
                    line.contains("duckdb::Connection")
                        || line.contains("use duckdb::Connection")
                        || line.contains("use duckdb::{Connection")
                });
                let uses_writer = text.contains("DuckLakeWriter");
                if (uses_connection || uses_writer)
                    && !approved
                        .iter()
                        .any(|fragment| path.to_string_lossy().contains(fragment))
                {
                    violations.push(path.display().to_string());
                }
            }
        }

        walk(&root, &approved, &mut violations);
        assert!(
            violations.is_empty(),
            "domain DuckDB connection access outside approved engines:\n{}",
            violations.join("\n")
        );
    }
}
