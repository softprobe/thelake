SELECT
    CAST(timestamp AS VARCHAR) AS timestamp,
    COALESCE(CAST(attributes['sp.metric.name'] AS VARCHAR), '') AS metric_name,
    COALESCE(CAST(attributes['sp.metric.type'] AS VARCHAR), 'sum') AS metric_type,
    TRY_CAST(CAST(attributes['sp.metric.value'] AS VARCHAR) AS DOUBLE) AS value,
    COALESCE(CAST(attributes['sp.metric.unit'] AS VARCHAR), '') AS unit,
    COALESCE(service_name, '') AS service_name,
    COALESCE(CAST(attributes AS VARCHAR), '{}') AS attributes,
    COALESCE(CAST(resource_attributes AS VARCHAR), '{}') AS resource_attributes
FROM logs
WHERE CAST(attributes['sp.signal'] AS VARCHAR) = 'metric'
  AND CAST(attributes['sp.metric.name'] AS VARCHAR) = {{metric_name}}
  AND {{timestamp_filter}}
ORDER BY timestamp ASC
LIMIT 5000
