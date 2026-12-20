//! DuckLake catalog attachment, lock, and clean-catalog preflight SQL templates.

fn escape_duckdb_str(value: &str) -> String {
    value.replace('\'', "''")
}

/// Escape a value interpolated inside a single-quoted PG literal that is itself inside
/// a single-quoted DuckDB `postgres_query` / `postgres_execute` string argument.
fn escape_nested_pg_literal(value: &str) -> String {
    escape_duckdb_str(&value.replace('\'', "''"))
}

/// Escape a PG double-quoted identifier inside a single-quoted DuckDB string argument.
fn escape_nested_pg_ident(value: &str) -> String {
    escape_duckdb_str(&value.replace('"', "\"\""))
}

pub(crate) fn attach_lock_acquire_sql(
    alias: &str,
    escaped_target: &str,
    escaped_remote_lock: &str,
) -> String {
    include_str!("lock_acquire.sql")
        .replace("{{alias}}", alias)
        .replace("{{target}}", escaped_target)
        .replace("{{remote_lock}}", escaped_remote_lock)
}

pub(crate) fn attach_lock_commit_sql(alias: &str) -> String {
    include_str!("lock_commit.sql").replace("{{alias}}", alias)
}

pub(crate) fn attach_lock_rollback_sql(alias: &str) -> String {
    include_str!("lock_rollback.sql").replace("{{alias}}", alias)
}

pub(crate) fn detach_sql(alias: &str, if_exists: bool) -> String {
    let clause = if if_exists { "IF EXISTS " } else { "" };
    include_str!("release_alias.sql")
        .replace("{{if_exists}}", clause)
        .replace("{{alias}}", alias)
}

pub(crate) fn pg_table_exists_sql(alias: &str, pg_schema: &str, table_name: &str) -> String {
    include_str!("pg_table_exists.sql")
        .replace("{{alias}}", alias)
        .replace("{{schema_lit}}", &escape_nested_pg_literal(pg_schema))
        .replace("{{table_lit}}", &escape_nested_pg_literal(table_name))
}

pub(crate) fn catalog_metadata_read_sql(alias: &str, pg_schema: &str, marker_key: &str) -> String {
    include_str!("catalog_metadata_read.sql")
        .replace("{{alias}}", alias)
        .replace("{{schema_ident}}", &escape_nested_pg_ident(pg_schema))
        .replace("{{marker_key}}", &escape_nested_pg_literal(marker_key))
}

pub(crate) fn catalog_metadata_upsert_sql(
    alias: &str,
    pg_schema: &str,
    marker_key: &str,
    marker_value: &str,
) -> String {
    include_str!("catalog_metadata_upsert.sql")
        .replace("{{alias}}", alias)
        .replace("{{schema_ident}}", &escape_nested_pg_ident(pg_schema))
        .replace("{{marker_key}}", &escape_nested_pg_literal(marker_key))
        .replace("{{marker_value}}", &escape_nested_pg_literal(marker_value))
}

pub(crate) fn catalog_metadata_delete_sql(
    alias: &str,
    pg_schema: &str,
    marker_key: &str,
) -> String {
    include_str!("catalog_metadata_delete.sql")
        .replace("{{alias}}", alias)
        .replace("{{schema_ident}}", &escape_nested_pg_ident(pg_schema))
        .replace("{{marker_key}}", &escape_nested_pg_literal(marker_key))
}

pub(crate) fn promotion_specs_all_telemetry_sql(alias: &str, pg_schema: &str) -> String {
    include_str!("promotion_specs_all_telemetry.sql")
        .replace("{{alias}}", alias)
        .replace("{{schema_ident}}", &escape_nested_pg_ident(pg_schema))
}

pub(crate) fn column_nullability_sql(
    meta_catalog: &str,
    schema_name: &str,
    table_name: &str,
    column_name: &str,
) -> String {
    include_str!("column_nullability.sql")
        .replace("{{meta_catalog}}", meta_catalog)
        .replace("{{schema_name}}", &escape_duckdb_str(schema_name))
        .replace("{{table_name}}", &escape_duckdb_str(table_name))
        .replace("{{column_name}}", &escape_duckdb_str(column_name))
}

pub(crate) fn traces_invalid_provenance_count_sql(qualified_table: &str) -> String {
    include_str!("traces_invalid_provenance_count.sql")
        .replace("{{qualified_table}}", qualified_table)
}
