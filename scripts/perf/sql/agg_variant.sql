SELECT CAST(attributes['sp.workflow'] AS VARCHAR) AS workflow, COUNT(*) AS spans
FROM traces
WHERE timestamp >= TIMESTAMP '{from_ts}'
  AND timestamp <= TIMESTAMP '{to_ts}'
GROUP BY 1
ORDER BY spans DESC
