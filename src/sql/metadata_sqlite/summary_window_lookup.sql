SELECT start_time_ns, COALESCE(end_time_ns, start_time_ns) AS end_time_ns
FROM session_summary
WHERE workspace_id = ?1
  AND session_id = ?2
LIMIT 1;
