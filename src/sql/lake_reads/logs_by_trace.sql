SELECT
    CAST(timestamp AS VARCHAR) AS timestamp,
    COALESCE(severity_text, 'INFO') AS severity_text,
    COALESCE(body, '') AS body,
    COALESCE(trace_id, '') AS trace_id,
    COALESCE(span_id, '') AS span_id,
    COALESCE(logger_name, '') AS logger_name,
    COALESCE(service_name, '') AS service_name,
    COALESCE(deployment_environment, '') AS deployment_environment,
    COALESCE(CAST(attributes AS VARCHAR), '{}') AS attributes,
    COALESCE(CAST(resource_attributes AS VARCHAR), '{}') AS resource_attributes
FROM logs
WHERE COALESCE(CAST(attributes['sp.signal'] AS VARCHAR), '') <> 'metric'
  AND {{timestamp_filter}}
  AND (trace_id = {{trace_id}} OR strpos(CAST(attributes AS VARCHAR), {{trace_id}}) > 0)
ORDER BY timestamp ASC
LIMIT 5000
