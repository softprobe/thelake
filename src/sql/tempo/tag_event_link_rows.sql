SELECT DISTINCT
    CAST(links AS JSON) AS links
FROM traces
WHERE {{timestamp_filter}}{{obs_isolation_filter}}
  AND links IS NOT NULL
  AND json_array_length(CAST(links AS JSON)) > 0
LIMIT {{limit}}
