SELECT strftime(timestamp, '%Y-%m-%d') AS day, workspace_id, count(*)
FROM {{db}}.{{table}}
WHERE timestamp >= '1970-01-01'::TIMESTAMP_NS
  AND timestamp < '2262-01-01'::TIMESTAMP_NS
GROUP BY day, workspace_id;
