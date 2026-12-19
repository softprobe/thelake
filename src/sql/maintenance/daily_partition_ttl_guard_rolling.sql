  AND NOT EXISTS (
    SELECT 1
    FROM {{rolling_table}} AS r
    WHERE r.trace_id IS NOT NULL
      AND r.trace_id <> ''
      AND (r.expiration_time IS NULL OR r.expiration_time > {{now_ms}})
      AND (r.app_id IS NULL OR r.app_id = '' OR r.app_id = t.app_id)
      AND (
        r.trace_id = t.trace_id
        OR r.trace_id = CAST(t.attributes['sp_trace_id'] AS VARCHAR)
        OR r.trace_id = CAST(t.attributes['sp.rec.trace_id'] AS VARCHAR)
      )
  )