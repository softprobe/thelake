SELECT s.schema_id,
       s.path AS schema_path,
       s.path_is_relative AS schema_rel,
       t.table_id,
       t.path AS table_path,
       t.path_is_relative AS table_rel
FROM {{schema}}.ducklake_schema s
JOIN {{schema}}.ducklake_table t ON t.schema_id = s.schema_id
WHERE s.schema_name = $1
  AND s.end_snapshot IS NULL
  AND t.table_name = $2
  AND t.end_snapshot IS NULL;
