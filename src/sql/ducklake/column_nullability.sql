SELECT c.column_type::VARCHAR, c.nulls_allowed::BOOLEAN
FROM {{meta_catalog}}.ducklake_column c
JOIN {{meta_catalog}}.ducklake_table t ON t.table_id = c.table_id
JOIN {{meta_catalog}}.ducklake_schema s ON s.schema_id = t.schema_id
WHERE LOWER(t.table_name) = LOWER('{{table_name}}')
  AND LOWER(s.schema_name) = LOWER('{{schema_name}}')
  AND LOWER(c.column_name) = LOWER('{{column_name}}')
  AND t.end_snapshot IS NULL
  AND s.end_snapshot IS NULL
  AND c.end_snapshot IS NULL
LIMIT 1;
