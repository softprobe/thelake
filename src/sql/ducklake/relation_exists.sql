SELECT EXISTS (
    SELECT 1
    FROM duckdb_tables()
    WHERE lower(database_name) = COALESCE(?1, lower(current_database()))
      AND lower(schema_name) = COALESCE(?2, lower(current_schema()))
      AND lower(table_name) = ?3
    UNION ALL
    SELECT 1
    FROM duckdb_views()
    WHERE lower(database_name) = COALESCE(?1, lower(current_database()))
      AND lower(schema_name) = COALESCE(?2, lower(current_schema()))
      AND lower(view_name) = ?3
)
