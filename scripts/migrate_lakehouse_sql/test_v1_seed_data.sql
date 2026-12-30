INSERT INTO lake.blue.traces
  (workspace_id, session_id, trace_id, span_id, app_id, message_type, timestamp, attributes, events, http_request_body, environment)
SELECT 'tenant', 'session', 'trace', 'span', 'app', 'HTTP', '2026-11-01T00:00:00.000000123'::TIMESTAMP_NS,
       '{"ingest_provenance":"AUTHORIZED_RECORDING","nested":[1,true]}'::JSON::VARIANT,
       '[{"name":"http.request","attributes":{"body":"payload"}}]'::JSON::VARIANT, 'payload', 'test-env'
FROM range(2);
INSERT INTO lake.blue.logs
  (workspace_id, session_id, timestamp, severity_number, severity_text, body)
VALUES ('tenant', 'session', '2026-11-02T00:00:00', 1, 'DEBUG', 'test log');
INSERT INTO lake.blue.scores
  (workspace_id, score_id, timestamp, name, data_type, source)
VALUES ('tenant', 'a', '2026-11-03T00:00:00', 'test', 'numeric', 'test');
INSERT INTO lake.blue.score_configs
  (workspace_id, config_id, timestamp, name, data_type)
VALUES ('tenant', 'a', '2026-11-04T00:00:00', 'test', 'numeric');
