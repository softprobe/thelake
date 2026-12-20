SELECT {{projection}}
FROM traces
WHERE span_id = {{span_id}}
  AND {{timestamp_filter}}
  AND {{obs_isolation_filter}}
LIMIT 1
