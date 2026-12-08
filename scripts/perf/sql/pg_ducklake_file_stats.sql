DO $$
DECLARE
  s text;
BEGIN
  FOR s IN
    SELECT table_schema FROM information_schema.tables
    WHERE table_name = 'ducklake_data_file' AND table_schema LIKE 'bench_%'
  LOOP
    RAISE NOTICE '=== Schema: % ===', s;
    EXECUTE format('CREATE OR REPLACE TEMP VIEW _v_df AS SELECT * FROM %I.ducklake_data_file', s);
  END LOOP;
END $$;
SELECT
  count(*) FILTER (WHERE end_snapshot IS NULL) AS active_files,
  count(*) FILTER (WHERE end_snapshot IS NOT NULL) AS expired_files,
  round(sum(file_size_bytes) FILTER (WHERE end_snapshot IS NULL) / 1048576.0, 2) AS active_mb,
  round(min(file_size_bytes) FILTER (WHERE end_snapshot IS NULL) / 1048576.0, 2) AS min_mb,
  round((percentile_cont(0.5) WITHIN GROUP (ORDER BY file_size_bytes) FILTER (WHERE end_snapshot IS NULL))::numeric / 1048576.0, 2) AS p50_mb,
  round((percentile_cont(0.95) WITHIN GROUP (ORDER BY file_size_bytes) FILTER (WHERE end_snapshot IS NULL))::numeric / 1048576.0, 2) AS p95_mb,
  round(max(file_size_bytes) FILTER (WHERE end_snapshot IS NULL) / 1048576.0, 2) AS max_mb
FROM _v_df;
SELECT
  CASE
    WHEN file_size_bytes < 1048576 THEN '<1MB'
    WHEN file_size_bytes < 10485760 THEN '1-10MB'
    WHEN file_size_bytes < 52428800 THEN '10-50MB'
    WHEN file_size_bytes < 104857600 THEN '50-100MB'
    ELSE '>=100MB'
  END AS size_bucket,
  count(*) AS files,
  round(sum(file_size_bytes) / 1048576.0, 2) AS total_mb,
  sum(record_count) AS total_rows
FROM _v_df
WHERE end_snapshot IS NULL
GROUP BY 1
ORDER BY min(file_size_bytes);
SELECT
  regexp_replace(path, '/[^/]+$', '') AS partition_dir,
  count(*) FILTER (WHERE end_snapshot IS NULL) AS active_files,
  count(*) FILTER (WHERE end_snapshot IS NOT NULL) AS expired_files,
  round(sum(file_size_bytes) FILTER (WHERE end_snapshot IS NULL) / 1048576.0, 2) AS active_mb,
  round(avg(file_size_bytes) FILTER (WHERE end_snapshot IS NULL) / 1048576.0, 2) AS avg_mb,
  sum(record_count) FILTER (WHERE end_snapshot IS NULL) AS active_rows
FROM _v_df
GROUP BY 1
ORDER BY 1 DESC
LIMIT 20;
