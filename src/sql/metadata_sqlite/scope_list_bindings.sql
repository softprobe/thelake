SELECT wb.workspace_id, ps.metadata_path, ps.ducklake_metadata_schema, ps.data_path, ps.catalog_alias
FROM workspace_scope_binding wb
JOIN physical_scope ps ON ps.physical_scope_id = wb.physical_scope_id
WHERE wb.lifecycle_status = 'active'
ORDER BY wb.workspace_id;
