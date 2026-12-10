SELECT
  session_id,
  start_time_ns,
  end_time_ns,
  observation_count,
  error_count,
  input_tokens,
  output_tokens,
  total_tokens,
  total_cost,
  agent_name,
  user_id,
  model_name
FROM session_summary
WHERE workspace_id = ?1
  AND start_time_ns >= ?2
  AND start_time_ns <= ?3
  AND (?4 IS NULL OR (?4 = 1 AND error_count > 0) OR (?4 = 0 AND error_count = 0))
  AND (?5 IS NULL OR agent_name = ?5)
  AND (?6 IS NULL OR user_id = ?6)
  AND (?7 IS NULL OR model_name = ?7)
  AND (?8 IS NULL OR start_time_ns < ?8 OR (start_time_ns = ?8 AND session_id < ?9))
ORDER BY {{order_sql}}
LIMIT ?10;
