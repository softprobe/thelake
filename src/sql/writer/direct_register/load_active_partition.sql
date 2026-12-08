SELECT pi.partition_id,
       pc.partition_key_index,
       pc.column_id,
       pc.transform
FROM {{schema}}.ducklake_partition_info pi
LEFT JOIN {{schema}}.ducklake_partition_column pc
  ON pc.partition_id = pi.partition_id
 AND pc.table_id = pi.table_id
WHERE pi.table_id = $1
  AND pi.end_snapshot IS NULL
ORDER BY pc.partition_key_index;
