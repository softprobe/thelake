UPDATE session_summary_dirty
SET claim_holder = NULL,
    claim_until_ms = NULL
WHERE workspace_id = ?1
  AND claim_holder = ?2
  AND session_id IN (SELECT value FROM json_each(?3));
