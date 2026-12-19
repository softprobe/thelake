  AND NOT EXISTS (
    SELECT 1
    FROM {{rolling_table}} AS r
    WHERE r.trace_id IS NOT NULL
      AND r.trace_id <> ''
      AND (r.expiration_time IS NULL OR r.expiration_time > {{now_ms}})
      AND r.trace_id = t.trace_id
  )