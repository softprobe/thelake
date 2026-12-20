SELECT
    trace_id,
    MIN(timestamp) AS start_time,
    COUNT(*) AS span_count
FROM traces
WHERE session_id = {{session_id}}
  AND {{timestamp_filter}}
  AND {{obs_isolation_filter}}
GROUP BY trace_id
ORDER BY start_time ASC
LIMIT 500
