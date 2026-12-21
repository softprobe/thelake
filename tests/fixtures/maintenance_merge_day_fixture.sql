INSERT INTO {{catalog}}.{{schema}}.traces
    (session_id, trace_id, span_id, app_id, message_type, timestamp, resource_attributes, ingest_provenance)
SELECT 'session-' || lpad(({{offset}} - i)::VARCHAR, 4, '0'),
       'trace-' || ({{offset}} - i)::VARCHAR,
       'span-' || ({{offset}} - i)::VARCHAR,
       'maintenance-layout',
       'INTERNAL',
       TIMESTAMP_NS '2026-01-{{day}} 12:00:00',
       MAP {'wide_payload': repeat(md5((i + {{offset}})::VARCHAR), 128)},
       'OBSERVATION'
FROM range(2501) AS rows(i);
