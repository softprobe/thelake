SELECT cm.mapping_id,
       nm.column_id,
       nm.source_name,
       nm.target_field_id,
       nm.parent_column,
       nm.is_partition
FROM {{schema}}.ducklake_column_mapping cm
JOIN {{schema}}.ducklake_name_mapping nm
  ON nm.mapping_id = cm.mapping_id
WHERE cm.table_id = $1
  AND cm.type = 'map_by_name'
ORDER BY cm.mapping_id, nm.column_id;
