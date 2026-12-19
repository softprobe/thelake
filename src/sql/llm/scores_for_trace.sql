SELECT {{score_columns}}
FROM scores
WHERE (
  (
    trace_id = {{trace_id}}
    AND (span_id IS NULL OR span_id = '')
  )
  OR (
    (trace_id IS NULL OR trace_id = '' OR trace_id = {{trace_id}})
    AND span_id IN (
      SELECT span_id
      FROM traces
      WHERE trace_id = {{trace_id}}
        AND {{timestamp_filter}}
        AND COALESCE(CAST(attributes['sp.obs.mode'] AS VARCHAR), 'legacy') = 'legacy'
    )
  )
)
  AND {{timestamp_filter}}
ORDER BY timestamp DESC, score_id DESC
