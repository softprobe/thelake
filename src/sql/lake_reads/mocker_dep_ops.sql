SELECT
    record_category,
    record_operation,
    COUNT(DISTINCT COALESCE(record_id, span_id)) AS row_count
FROM traces
WHERE record_category IS NOT NULL
  AND ingest_provenance = 'AUTHORIZED_RECORDING'
  AND COALESCE(record_ghost, false) = false
  AND COALESCE(record_replay_id, '') = ''
  AND (app_id = {{app_id}} OR service_name = {{app_id}})
  AND {{timestamp_filter}}
GROUP BY record_category, record_operation
ORDER BY record_category ASC, record_operation ASC
