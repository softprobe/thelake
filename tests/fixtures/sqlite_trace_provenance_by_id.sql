SELECT ingest_provenance
FROM traces
WHERE timestamp >= TIMESTAMP '{{from_ts}}'
  AND timestamp <= TIMESTAMP '{{to_ts}}'
  AND trace_id = '{{trace_id}}'
LIMIT 1;
