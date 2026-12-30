SELECT t.table_name, coalesce(s.record_count, 0)
FROM {{schema}}.ducklake_table t
LEFT JOIN {{schema}}.ducklake_table_stats s USING (table_id)
WHERE t.end_snapshot IS NULL;
