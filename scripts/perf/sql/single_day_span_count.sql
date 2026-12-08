SELECT COUNT(*) AS spans
FROM traces
WHERE timestamp >= TIMESTAMP '{from_ts}'
  AND timestamp <= TIMESTAMP '{to_ts}'
  AND user_id = '{target_user}'
