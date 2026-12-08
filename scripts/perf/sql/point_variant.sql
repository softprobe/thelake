SELECT session_id, trace_id, span_id, http_request_body, http_response_body
FROM traces
WHERE timestamp >= TIMESTAMP '{from_ts}'
  AND timestamp <= TIMESTAMP '{to_ts}'
  AND CAST(attributes['sp.user.id'] AS VARCHAR) = '{target_user}'
