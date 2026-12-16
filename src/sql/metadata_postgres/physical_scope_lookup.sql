SELECT physical_scope_id
FROM {{registry_schema}}.physical_scope
WHERE metadata_path = $1
  AND catalog_alias = $2
  AND ducklake_metadata_schema = $3
  AND data_path = $4;
