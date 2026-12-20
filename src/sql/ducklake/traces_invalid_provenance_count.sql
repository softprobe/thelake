SELECT COUNT(*)::BIGINT
FROM {{qualified_table}}
WHERE timestamp >= TIMESTAMP_NS '1677-09-22 00:00:00'
  AND timestamp <= TIMESTAMP_NS '2262-04-11 00:00:00'
  AND (
    ingest_provenance IS NULL
    OR ingest_provenance NOT IN ('AUTHORIZED_RECORDING', 'OBSERVATION')
  );
