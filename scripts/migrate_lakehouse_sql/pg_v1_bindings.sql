SELECT count(s.workspace_id),
       count(*) FILTER (WHERE s.lifecycle_status = 'deleting' OR s.workspace_id IS NULL),
       count(*) FILTER (WHERE d.workspace_id IS NULL),
       count(*) FILTER (WHERE d.lifecycle_status <> s.lifecycle_status
                           OR d.physical_scope_id <> %s)
FROM {{src_schema}}.workspace_scope_binding s
FULL OUTER JOIN {{dst_schema}}.workspace_scope_binding d USING (workspace_id);
