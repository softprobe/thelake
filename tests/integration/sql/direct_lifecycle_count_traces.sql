SELECT COUNT(*), COUNT(DISTINCT session_id)
FROM {{table}}
WHERE timestamp >= '{{from_ts}}'::TIMESTAMP_NS
  AND timestamp <= '{{to_ts}}'::TIMESTAMP_NS;
