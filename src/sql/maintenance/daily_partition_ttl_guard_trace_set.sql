  AND NOT EXISTS (
    SELECT 1
    FROM {{source_table}} AS p
    WHERE p.trace_id IS NOT NULL
      AND p.trace_id <> ''
      AND (p.app_id IS NULL OR p.app_id = '' OR p.app_id = t.app_id)
      AND (
        p.trace_id = t.trace_id
        OR p.trace_id = CAST(t.attributes['sp_trace_id'] AS VARCHAR)
        OR p.trace_id = CAST(t.attributes['sp.rec.trace_id'] AS VARCHAR)
      )
  )