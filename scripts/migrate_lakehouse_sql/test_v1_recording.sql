INSERT INTO lake.blue.traces
  (workspace_id, session_id, trace_id, span_id, app_id, message_type, timestamp, record_id)
VALUES ('tenant', 'session', 'opaque', 'span', 'app', 'HTTP', '2026-11-01T01:00:00'::TIMESTAMP_NS, 'untrusted');
