INSERT INTO physical_scope (
  physical_scope_id,
  metadata_path,
  ducklake_metadata_schema,
  data_path,
  catalog_alias,
  created_at_ms,
  updated_at_ms
)
VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?6)
ON CONFLICT (metadata_path, catalog_alias, ducklake_metadata_schema, data_path) DO UPDATE SET
  updated_at_ms = excluded.updated_at_ms
RETURNING physical_scope_id;
