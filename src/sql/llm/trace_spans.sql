SELECT {{projection}}
FROM traces
WHERE {{identity_sql}}
  AND {{timestamp_filter}}{{cursor_suffix}}
  AND COALESCE(CAST(attributes['sp.obs.mode'] AS VARCHAR), 'legacy') = 'legacy'
ORDER BY timestamp DESC, span_id DESC
LIMIT {{fetch}}
