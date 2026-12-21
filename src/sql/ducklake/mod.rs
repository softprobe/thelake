//! DuckLake catalog attachment, real PostgreSQL transaction lock, and clean-catalog preflight SQL templates.

fn escape_duckdb_str(value: &str) -> String {
    value.replace('\'', "''")
}

fn escape_pg_ident(value: &str) -> String {
    value.replace('"', "\"\"")
}

pub(crate) fn pg_lock_acquire_sql() -> &'static str {
    include_str!("lock_acquire.sql")
}

pub(crate) fn pg_table_exists_sql() -> &'static str {
    include_str!("pg_table_exists.sql")
}

pub(crate) fn catalog_metadata_ensure_schema_sql(pg_schema: &str) -> String {
    include_str!("catalog_metadata_ensure_schema.sql")
        .replace("{{schema_ident}}", &escape_pg_ident(pg_schema))
}

pub(crate) fn catalog_metadata_ensure_table_sql(pg_schema: &str) -> String {
    include_str!("catalog_metadata_ensure_table.sql")
        .replace("{{schema_ident}}", &escape_pg_ident(pg_schema))
}

pub(crate) fn catalog_metadata_read_sql(pg_schema: &str) -> String {
    include_str!("catalog_metadata_read.sql")
        .replace("{{schema_ident}}", &escape_pg_ident(pg_schema))
}

pub(crate) fn catalog_metadata_upsert_sql(pg_schema: &str) -> String {
    include_str!("catalog_metadata_upsert.sql")
        .replace("{{schema_ident}}", &escape_pg_ident(pg_schema))
}

pub(crate) fn catalog_metadata_delete_sql(pg_schema: &str) -> String {
    include_str!("catalog_metadata_delete.sql")
        .replace("{{schema_ident}}", &escape_pg_ident(pg_schema))
}

pub(crate) fn promotion_specs_all_telemetry_sql(pg_schema: &str) -> String {
    include_str!("promotion_specs_all_telemetry.sql")
        .replace("{{schema_ident}}", &escape_pg_ident(pg_schema))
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

pub(crate) fn sqlite_table_exists_sql() -> &'static str {
    include_str!("sqlite_table_exists.sql")
}

pub(crate) fn sqlite_catalog_metadata_ensure_table_sql() -> &'static str {
    include_str!("sqlite_catalog_metadata_ensure_table.sql")
}

pub(crate) fn sqlite_catalog_metadata_read_sql() -> &'static str {
    include_str!("sqlite_catalog_metadata_read.sql")
}

pub(crate) fn sqlite_catalog_metadata_upsert_sql() -> &'static str {
    include_str!("sqlite_catalog_metadata_upsert.sql")
}

pub(crate) fn sqlite_catalog_metadata_delete_sql() -> &'static str {
    include_str!("sqlite_catalog_metadata_delete.sql")
}

pub(crate) fn sqlite_promotion_specs_all_telemetry_sql() -> &'static str {
    include_str!("sqlite_promotion_specs_all_telemetry.sql")
}
