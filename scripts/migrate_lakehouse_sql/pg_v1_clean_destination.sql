SELECT NOT EXISTS (SELECT 1 FROM {{dst_schema}}.session_summary)
   AND NOT EXISTS (SELECT 1 FROM {{dst_schema}}.tag_index)
   AND NOT EXISTS (SELECT 1 FROM {{dst_schema}}.tag_value_index)
   AND NOT EXISTS (
       SELECT 1 FROM {{dst_schema}}.session_summary_dirty d
       LEFT JOIN {{dst_schema}}.workspace_scope_binding b USING (workspace_id)
       WHERE b.lifecycle_status IS DISTINCT FROM 'active'
   );
