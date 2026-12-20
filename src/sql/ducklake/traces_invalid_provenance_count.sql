SELECT COUNT(*)::BIGINT
FROM {{qualified_table}}
WHERE (
    (
      timestamp >= TIMESTAMP_NS '1677-09-21 00:12:43.145224194'
      AND timestamp <= TIMESTAMP_NS '2262-04-11 23:47:16.854775806'
    )
    OR timestamp = CAST('-infinity' AS TIMESTAMP_NS)
    OR timestamp = CAST('infinity' AS TIMESTAMP_NS)
    OR timestamp IS NULL
  )
  AND (
    ingest_provenance IS NULL
    OR ingest_provenance NOT IN ('AUTHORIZED_RECORDING', 'OBSERVATION')
  );
