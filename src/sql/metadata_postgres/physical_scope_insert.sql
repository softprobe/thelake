INSERT INTO {{registry_schema}}.physical_scope
  (physical_scope_id, metadata_path, ducklake_metadata_schema, data_path, catalog_alias)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT DO NOTHING
RETURNING physical_scope_id;
