SELECT {{projection}}
FROM traces
WHERE span_id = {{span_id}}
  AND {{timestamp_filter}}
  AND COALESCE(CAST(attributes['sp.obs.mode'] AS VARCHAR), 'legacy') = 'legacy'
LIMIT 1
