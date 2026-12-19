SELECT
  EXISTS (
    SELECT 1
    FROM duckdb_tables()
    WHERE database_name = ?
      AND schema_name = ?
      AND table_name = ?
  ) AS table_exists,
  EXISTS (
    SELECT 1
    FROM duckdb_columns()
    WHERE database_name = ?
      AND schema_name = ?
      AND table_name = ?
      AND column_name = 'record_expiration_time'
  ) AS has_record_expiration_time
