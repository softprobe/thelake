//! Parameterized PostgreSQL templates for direct DuckLake catalog file registration.

fn render_schema(template: &str, quoted_schema: &str) -> String {
    template.replace("{{schema}}", quoted_schema)
}

pub fn acquire_snapshot_lock_sql() -> &'static str {
    include_str!("acquire_snapshot_lock.sql")
}

pub fn load_metadata_sql(quoted_schema: &str) -> String {
    render_schema(include_str!("load_metadata.sql"), quoted_schema)
}

pub fn load_table_identity_sql(quoted_schema: &str) -> String {
    render_schema(include_str!("load_table_identity.sql"), quoted_schema)
}

pub fn load_active_columns_sql(quoted_schema: &str) -> String {
    render_schema(include_str!("load_active_columns.sql"), quoted_schema)
}

pub fn load_active_partition_sql(quoted_schema: &str) -> String {
    render_schema(include_str!("load_active_partition.sql"), quoted_schema)
}

pub fn load_latest_snapshot_sql(quoted_schema: &str) -> String {
    render_schema(include_str!("load_latest_snapshot.sql"), quoted_schema)
}

pub fn load_column_mappings_sql(quoted_schema: &str) -> String {
    render_schema(include_str!("load_column_mappings.sql"), quoted_schema)
}

pub fn insert_column_mapping_sql(quoted_schema: &str) -> String {
    render_schema(include_str!("insert_column_mapping.sql"), quoted_schema)
}

pub fn insert_name_mappings_sql(quoted_schema: &str) -> String {
    render_schema(include_str!("insert_name_mappings.sql"), quoted_schema)
}

pub fn insert_snapshot_sql(quoted_schema: &str) -> String {
    render_schema(include_str!("insert_snapshot.sql"), quoted_schema)
}

pub fn insert_snapshot_changes_sql(quoted_schema: &str) -> String {
    render_schema(include_str!("insert_snapshot_changes.sql"), quoted_schema)
}

pub fn insert_data_file_sql(quoted_schema: &str) -> String {
    render_schema(include_str!("insert_data_file.sql"), quoted_schema)
}

pub fn insert_file_partition_values_sql(quoted_schema: &str) -> String {
    render_schema(
        include_str!("insert_file_partition_values.sql"),
        quoted_schema,
    )
}

pub fn insert_file_column_stats_sql(quoted_schema: &str) -> String {
    render_schema(include_str!("insert_file_column_stats.sql"), quoted_schema)
}

pub fn load_table_stats_sql(quoted_schema: &str) -> String {
    render_schema(include_str!("load_table_stats.sql"), quoted_schema)
}

pub fn update_table_stats_sql(quoted_schema: &str) -> String {
    render_schema(include_str!("update_table_stats.sql"), quoted_schema)
}

pub fn insert_table_stats_sql(quoted_schema: &str) -> String {
    render_schema(include_str!("insert_table_stats.sql"), quoted_schema)
}

pub fn load_table_column_stats_sql(quoted_schema: &str) -> String {
    render_schema(include_str!("load_table_column_stats.sql"), quoted_schema)
}

pub fn delete_table_column_stats_sql(quoted_schema: &str) -> String {
    render_schema(include_str!("delete_table_column_stats.sql"), quoted_schema)
}

pub fn insert_table_column_stats_sql(quoted_schema: &str) -> String {
    render_schema(include_str!("insert_table_column_stats.sql"), quoted_schema)
}
