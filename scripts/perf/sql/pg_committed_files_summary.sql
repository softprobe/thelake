DO $$
DECLARE s text;
BEGIN
  FOR s IN
    SELECT table_schema
    FROM information_schema.tables
    WHERE table_name = 'ducklake_data_file' AND table_schema LIKE 'bench_%'
  LOOP
    EXECUTE format('CREATE OR REPLACE TEMP VIEW _v_df AS SELECT * FROM %I.ducklake_data_file', s);
  END LOOP;
END $$;
SELECT
  count(*) AS files,
  sum(record_count) AS total_rows,
  round(sum(file_size_bytes) / 1048576.0, 2) AS total_parquet_mb
FROM _v_df
WHERE end_snapshot IS NULL;
