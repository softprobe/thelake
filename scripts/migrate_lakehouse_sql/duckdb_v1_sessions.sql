SELECT workspace_id, session_id, min(epoch_ns(timestamp)), max(epoch_ns(timestamp))
FROM {{db}}.traces
WHERE timestamp >= '{{start_ts}}'::TIMESTAMP_NS AND timestamp < '{{end_ts}}'::TIMESTAMP_NS
  AND workspace_id IS NOT NULL AND session_id <> ''
GROUP BY workspace_id, session_id;
