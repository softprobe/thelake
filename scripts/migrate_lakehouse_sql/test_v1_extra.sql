INSERT INTO lake.green.traces
  (workspace_id, session_id, trace_id, span_id, app_id, message_type, timestamp, ingest_provenance)
VALUES ('tenant', 'session', 'unexpected', 'span', 'app', 'HTTP', '2026-11-01T01:00:00'::TIMESTAMP_NS, 'OBSERVATION');
