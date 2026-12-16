DELETE FROM session_summary_dirty
WHERE workspace_id = ?1
  AND claim_holder = ?2
  AND session_id = ?3
  AND generation = ?4;
