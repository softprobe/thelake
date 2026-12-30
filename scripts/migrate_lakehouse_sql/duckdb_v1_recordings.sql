SELECT count(*) FROM {{db}}.traces
WHERE timestamp >= '1970-01-01'::TIMESTAMP_NS
  AND timestamp < '2262-01-01'::TIMESTAMP_NS
  AND ({{populated}});
