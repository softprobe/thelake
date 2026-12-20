SELECT
    COALESCE(record_id, span_id) AS record_id,
    trace_id,
    span_id,
    COALESCE(parent_span_id, '') AS parent_span_id,
    COALESCE(app_id, service_name, '') AS app_id,
    COALESCE(session_id, '') AS session_id,
    COALESCE(span_kind, '') AS span_kind,
    COALESCE(record_category, '') AS record_category,
    COALESCE(record_operation, '') AS record_operation,
    COALESCE(record_environment, 0) AS record_environment,
    COALESCE(record_version, '') AS record_version,
    COALESCE(record_creation_time, CAST(epoch_ns(timestamp) // 1000000 AS BIGINT)) AS record_creation_time,
    COALESCE(CAST(attributes['sp_tags_json'] AS VARCHAR), '') AS tags_json,
    COALESCE(CAST(attributes['sp_segment_id'] AS VARCHAR), '') AS segment_id,
    COALESCE(http_request_body, '') AS http_request_body,
    COALESCE(http_response_body, '') AS http_response_body
FROM traces
WHERE record_category IS NOT NULL
  AND ingest_provenance = 'AUTHORIZED_RECORDING'
  AND COALESCE(record_ghost, false) = false
  AND COALESCE(record_replay_id, '') = ''
  AND trace_id = {{trace_id}}
  {{service_filter}}
  AND {{timestamp_filter}}
ORDER BY record_creation_time ASC, span_id ASC
LIMIT 2000
