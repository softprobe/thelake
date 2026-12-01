SELECT
    COALESCE(CAST(attributes AS VARCHAR), '{}') AS attributes,
    COALESCE(CAST(resource_attributes AS VARCHAR), '{}') AS resource_attributes
FROM logs
WHERE COALESCE(CAST(attributes['sp.signal'] AS VARCHAR), '') <> 'metric'
  AND {{timestamp_filter}}
LIMIT 500
