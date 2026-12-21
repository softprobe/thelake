INSERT INTO traces
  (span_id, trace_id, session_id, message_type, app_id, resource_attributes, status_code, timestamp, ingest_provenance)
VALUES
  ('other-status', 'trace-1', 'trip', 'traveler''s flight search', 'travel-ota', NULL,
    'OK', TIMESTAMP_NS '2026-07-18 12:00:05', 'OBSERVATION'),
  ('other-service', 'trace-1', 'trip', 'traveler''s flight search', 'travel-ota-web', NULL,
    'ERROR', TIMESTAMP_NS '2026-07-18 12:00:04', 'OBSERVATION'),
  ('other-name', 'trace-1', 'trip', 'POST /api/orders', 'travel-ota', NULL,
    'ERROR', TIMESTAMP_NS '2026-07-18 12:00:03', 'OBSERVATION'),
  ('matching-2', 'trace-1', 'trip', 'traveler''s flight search', 'backend',
    JSON '{"service.name":"travel-ota"}'::VARIANT, 'STATUS_CODE_ERROR', TIMESTAMP_NS '2026-07-18 12:00:01', 'OBSERVATION'),
  ('matching-1', 'trace-1', 'trip', 'traveler''s flight search', 'travel-ota', NULL,
    '2', TIMESTAMP_NS '2026-07-18 12:00:01', 'OBSERVATION');
