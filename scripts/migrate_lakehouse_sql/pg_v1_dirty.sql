INSERT INTO {{dst_schema}}.session_summary_dirty
  (workspace_id, session_id, min_ts_ns, max_ts_ns, updated_at)
SELECT batch.workspace_id, batch.session_id, batch.lo, batch.hi, clock_timestamp()
FROM unnest(%s::text[], %s::text[], %s::bigint[], %s::bigint[])
  AS batch(workspace_id, session_id, lo, hi)
JOIN {{dst_schema}}.workspace_scope_binding wb USING (workspace_id)
WHERE wb.lifecycle_status = 'active'
ON CONFLICT (workspace_id, session_id) DO UPDATE SET
  min_ts_ns = least(session_summary_dirty.min_ts_ns, excluded.min_ts_ns),
  max_ts_ns = greatest(session_summary_dirty.max_ts_ns, excluded.max_ts_ns),
  updated_at = excluded.updated_at
WHERE session_summary_dirty.min_ts_ns > excluded.min_ts_ns
   OR session_summary_dirty.max_ts_ns < excluded.max_ts_ns;
