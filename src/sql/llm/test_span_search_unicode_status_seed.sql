INSERT INTO traces
  (span_id, trace_id, session_id, message_type, app_id, status_code, timestamp, ingest_provenance)
VALUES
  ('ascii-unset', 'trace-u', 'sess-u', 'op', 'svc', 'UNSET', TIMESTAMP_NS '2026-07-18 12:00:01', 'OBSERVATION'),
  ('unicode-long-s-unset', 'trace-u', 'sess-u', 'op', 'svc', 'unſet', TIMESTAMP_NS '2026-07-18 12:00:02', 'OBSERVATION'),
  ('tab-newline-error', 'trace-u', 'sess-u', 'op', 'svc', E'\tError\n', TIMESTAMP_NS '2026-07-18 12:00:03', 'OBSERVATION');
