INSERT INTO workspace_scope_binding (
  workspace_id,
  physical_scope_id,
  lifecycle_status,
  provisioned_at_ms,
  updated_at_ms
)
VALUES (?1, ?2, 'active', ?3, ?3)
ON CONFLICT (workspace_id) DO UPDATE SET
  updated_at_ms = excluded.updated_at_ms
WHERE workspace_scope_binding.physical_scope_id = excluded.physical_scope_id
  AND workspace_scope_binding.lifecycle_status = 'active'
RETURNING workspace_id;
