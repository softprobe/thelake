SELECT workspace_id
FROM workspace_scope_binding
WHERE lifecycle_status = 'deleting'
ORDER BY updated_at_ms, workspace_id;
