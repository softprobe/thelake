INSERT INTO workspace_scope_binding (
  workspace_id,
  physical_scope_id,
  lifecycle_status,
  provisioned_at_ms,
  updated_at_ms
)
VALUES (?1, ?2, 'deleting', ?3, ?3)
ON CONFLICT (workspace_id) DO UPDATE SET
  physical_scope_id = excluded.physical_scope_id,
  lifecycle_status = 'deleting',
  updated_at_ms = excluded.updated_at_ms
WHERE workspace_scope_binding.lifecycle_status <> 'deleted';
