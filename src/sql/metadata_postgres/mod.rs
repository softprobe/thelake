//! PostgreSQL registry and promotion SQL recipes loaded from checked-in `.sql` templates.

use crate::workspace::quote_pg_ident;

pub(crate) const ADVISORY_XACT_LOCK_SQL: &str = include_str!("advisory_xact_lock.sql");

pub(crate) fn physical_scope_insert_sql(registry_schema: &str) -> String {
    include_str!("physical_scope_insert.sql")
        .replace("{{registry_schema}}", &quote_pg_ident(registry_schema))
}

pub(crate) fn physical_scope_lookup_sql(registry_schema: &str) -> String {
    include_str!("physical_scope_lookup.sql")
        .replace("{{registry_schema}}", &quote_pg_ident(registry_schema))
}

pub(crate) fn physical_scope_touch_sql(registry_schema: &str) -> String {
    include_str!("physical_scope_touch.sql")
        .replace("{{registry_schema}}", &quote_pg_ident(registry_schema))
}

pub(crate) fn promotion_specs_upsert_sql(metadata_schema: &str) -> String {
    include_str!("promotion_specs_upsert.sql")
        .replace("{{metadata_schema}}", &quote_pg_ident(metadata_schema))
}

pub(crate) fn promotion_load_business_by_table_sql(metadata_schema: &str) -> String {
    include_str!("promotion_load_business_by_table.sql")
        .replace("{{metadata_schema}}", &quote_pg_ident(metadata_schema))
}

pub(crate) fn promotion_load_active_business_sql(metadata_schema: &str) -> String {
    include_str!("promotion_load_active_business.sql")
        .replace("{{metadata_schema}}", &quote_pg_ident(metadata_schema))
}
