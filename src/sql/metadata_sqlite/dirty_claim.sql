UPDATE session_summary_dirty
SET claim_holder = ?2,
    claim_until_ms = ?3
WHERE rowid IN (
  SELECT rowid
  FROM session_summary_dirty
  WHERE workspace_id = ?1
    AND (claim_until_ms IS NULL OR claim_until_ms <= ?4)
  ORDER BY min_ts_ns ASC, updated_at_ms ASC
  LIMIT ?5
)
RETURNING session_id, min_ts_ns, max_ts_ns, updated_at_ms, generation;
