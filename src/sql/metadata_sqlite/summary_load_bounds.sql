SELECT session_id, start_time_ns, end_time_ns
FROM session_summary
WHERE workspace_id = ?1
  AND session_id IN (SELECT value FROM json_each(?2));
