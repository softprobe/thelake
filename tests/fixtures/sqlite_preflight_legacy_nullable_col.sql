DROP TABLE IF EXISTS traces;
CREATE TABLE traces (
  workspace_id VARCHAR,
  session_id VARCHAR,
  trace_id VARCHAR,
  span_id VARCHAR,
  app_id VARCHAR,
  message_type VARCHAR,
  timestamp TIMESTAMP_NS NOT NULL,
  ingest_provenance VARCHAR
);
INSERT INTO traces (workspace_id, session_id, trace_id, span_id, app_id, message_type, timestamp, ingest_provenance)
VALUES ('_default', 's', 't', 'sp', 'app', 'op', TIMESTAMP_NS '2026-12-20 12:00:00', 'OBSERVATION');
