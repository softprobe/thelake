SELECT COUNT(*)::BIGINT
FROM {{qualified_table}}
WHERE timestamp >= make_timestamp_ns((-9223372036854775808)::BIGINT)
  AND timestamp <= CAST('infinity' AS TIMESTAMP_NS)
  AND (
    ingest_provenance IS NULL
    OR ingest_provenance NOT IN ('AUTHORIZED_RECORDING', 'OBSERVATION')
  );
