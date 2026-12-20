SELECT {{projection}}
FROM traces
WHERE {{identity_sql}}
  AND {{timestamp_filter}}{{cursor_suffix}}
  AND {{obs_isolation_filter}}
ORDER BY timestamp DESC, span_id DESC
LIMIT {{fetch}}
