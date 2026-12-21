INSERT INTO {{catalog}}.{{schema}}.traces
    (session_id, trace_id, span_id, app_id, message_type, timestamp, resource_attributes, ingest_provenance)
VALUES (
    'session-next-day',
    'trace-next-day',
    'span-next-day',
    'maintenance-layout',
    'INTERNAL',
    TIMESTAMP_NS '2026-01-02 12:00:00',
    MAP {'wide_payload': 'next-day'},
    'OBSERVATION'
);
