SELECT shared_scope_test_column
FROM softprobe.{{schema}}.logs
WHERE timestamp >= TIMESTAMP_NS '{{from}}'
  AND timestamp <= TIMESTAMP_NS '{{to}}'
  AND trace_id = ?
LIMIT 1
