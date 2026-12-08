SELECT workflow, COUNT(*) AS cnt
FROM traces
WHERE timestamp >= TIMESTAMP '{from_ts}'
  AND timestamp <= TIMESTAMP '{to_ts}'
GROUP BY 1
ORDER BY 2 DESC
LIMIT 10
