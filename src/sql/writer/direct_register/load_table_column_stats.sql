SELECT column_id,
       contains_null,
       contains_nan,
       min_value,
       max_value,
       extra_stats,
       min_is_exact,
       max_is_exact
FROM {{schema}}.ducklake_table_column_stats
WHERE table_id = $1
ORDER BY column_id;
