SELECT column_id, column_order, column_name, column_type, parent_column
FROM {{schema}}.ducklake_column
WHERE table_id = $1
  AND end_snapshot IS NULL
ORDER BY column_id;
