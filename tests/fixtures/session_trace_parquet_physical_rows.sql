SELECT
    session_id,
    epoch_ns(timestamp) AS ts_ns,
    trace_id
FROM read_parquet(?);
