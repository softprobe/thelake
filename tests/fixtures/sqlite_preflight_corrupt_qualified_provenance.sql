UPDATE {{table}}
SET ingest_provenance = 'SPOOFED'
WHERE timestamp >= TIMESTAMP '{{from_ts}}'
  AND timestamp <= TIMESTAMP '{{to_ts}}'
  AND span_id = '{{span_id}}';
