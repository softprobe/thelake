SELECT {{score_columns}}
FROM scores
WHERE span_id = {{span_id}}
  AND {{timestamp_filter}}
  AND EXISTS (
    SELECT 1
    FROM traces
    WHERE traces.span_id = scores.span_id
      AND (scores.trace_id IS NULL OR scores.trace_id = '' OR scores.trace_id = traces.trace_id)
      AND {{traces_timestamp_filter}}
      AND COALESCE(CAST(traces.attributes['sp.obs.mode'] AS VARCHAR), 'legacy') = 'legacy'
  )
ORDER BY timestamp DESC, score_id DESC
