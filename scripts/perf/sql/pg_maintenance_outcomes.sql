SELECT scope_key, pass_started_at, table_name, action, status, files_processed, files_created
FROM thelake_bench.maintenance_outcome
ORDER BY pass_started_at DESC, table_name
LIMIT 30;
