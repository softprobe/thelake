EXPLAIN (FORMAT JSON)
SELECT session_id, CAST(attributes['http.method'] AS VARCHAR)
FROM {{table}}
WHERE timestamp >= '{{from_ts}}'::TIMESTAMP_NS
  AND timestamp <= '{{to_ts}}'::TIMESTAMP_NS
  AND session_id = '{{session_id}}';
