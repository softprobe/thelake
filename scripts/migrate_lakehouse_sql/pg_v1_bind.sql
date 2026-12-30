INSERT INTO {{dst_schema}}.workspace_scope_binding
    (workspace_id, physical_scope_id, lifecycle_status, provisioned_at, updated_at)
SELECT workspace_id, %s, lifecycle_status, provisioned_at, updated_at
FROM {{src_schema}}.workspace_scope_binding
ON CONFLICT (workspace_id) DO NOTHING;
