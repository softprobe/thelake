SELECT count(*)
FROM unnest(%s::text[], %s::text[], %s::bigint[], %s::bigint[])
  AS batch(workspace_id, session_id, lo, hi)
JOIN {{dst_schema}}.workspace_scope_binding wb USING (workspace_id)
LEFT JOIN {{dst_schema}}.session_summary_dirty d USING (workspace_id, session_id)
WHERE wb.lifecycle_status = 'active'
  AND (d.session_id IS NULL OR d.min_ts_ns > batch.lo OR d.max_ts_ns < batch.hi);
