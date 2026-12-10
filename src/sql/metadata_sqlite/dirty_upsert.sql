INSERT INTO session_summary_dirty
  (workspace_id, session_id, min_ts_ns, max_ts_ns, updated_at_ms, generation)
VALUES (?1, ?2, ?3, ?4, ?5, 1)
ON CONFLICT (workspace_id, session_id) DO UPDATE SET
  min_ts_ns = MIN(session_summary_dirty.min_ts_ns, excluded.min_ts_ns),
  max_ts_ns = MAX(session_summary_dirty.max_ts_ns, excluded.max_ts_ns),
  updated_at_ms = excluded.updated_at_ms,
  generation = session_summary_dirty.generation + 1;
