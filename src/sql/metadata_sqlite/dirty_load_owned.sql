SELECT session_id, generation
FROM session_summary_dirty
WHERE workspace_id = ?1
  AND claim_holder = ?2
  AND claim_until_ms > ?3
  AND session_id IN (SELECT value FROM json_each(?4));
