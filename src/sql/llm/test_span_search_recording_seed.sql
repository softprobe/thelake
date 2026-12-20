INSERT INTO traces
  (span_id, trace_id, session_id, message_type, app_id, status_code, timestamp, observation_type, ingest_provenance)
VALUES
  ('recording-batch', 'trace-rec', 'trip', 'softprobe.web.recording', 'travel-ota-web',
    'OK', TIMESTAMP_NS '2026-07-18 12:00:02', 'recording', 'OBSERVATION');
