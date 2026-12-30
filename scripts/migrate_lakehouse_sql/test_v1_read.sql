SELECT workspace_id, session_id, trace_id, span_id, epoch_ns(timestamp), ingest_provenance,
       attributes['nested']::JSON, events::JSON, http_request_body, environment, record_deleted, db_operation
FROM lake.green.traces
WHERE timestamp >= '2026-11-01'::TIMESTAMP_NS AND timestamp < '2026-11-02'::TIMESTAMP_NS
ORDER BY epoch_ns(timestamp);
