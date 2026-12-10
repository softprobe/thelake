UPDATE workspace_scope_binding
SET lifecycle_status = 'deleted',
    updated_at_ms = ?2
WHERE workspace_id = ?1
  AND lifecycle_status = 'deleting';
