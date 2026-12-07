SELECT workflow, COUNT(*) AS spans
FROM traces
WHERE timestamp >= TIMESTAMP '{from_ts}'
  AND timestamp <= TIMESTAMP '{to_ts}'
GROUP BY workflow
ORDER BY spans DESC
