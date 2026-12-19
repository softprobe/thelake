  AND NOT EXISTS (
    SELECT 1
    FROM {{source_table}} AS p
    WHERE p.trace_id IS NOT NULL
      AND p.trace_id <> ''
      AND p.trace_id = t.trace_id
  )