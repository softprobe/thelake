DELETE FROM {{schema}}.ducklake_table_column_stats
WHERE table_id = $1;
