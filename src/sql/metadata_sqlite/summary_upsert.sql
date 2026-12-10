INSERT INTO session_summary (
  workspace_id,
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
  model_name,
  updated_at_ms
)
VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)
ON CONFLICT (workspace_id, session_id) DO UPDATE SET
  start_time_ns = excluded.start_time_ns,
  end_time_ns = excluded.end_time_ns,
  observation_count = excluded.observation_count,
  error_count = excluded.error_count,
  input_tokens = excluded.input_tokens,
  output_tokens = excluded.output_tokens,
  total_tokens = excluded.total_tokens,
  total_cost = excluded.total_cost,
  agent_name = excluded.agent_name,
  user_id = excluded.user_id,
  model_name = excluded.model_name,
  updated_at_ms = excluded.updated_at_ms;
