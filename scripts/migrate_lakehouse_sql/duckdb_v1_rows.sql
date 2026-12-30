SELECT {{columns}} FROM {{db}}.{{table}}
WHERE timestamp >= '{{start_ts}}'::TIMESTAMP_NS AND timestamp < '{{end_ts}}'::TIMESTAMP_NS
