INSERT INTO {{table}} BY NAME
SELECT incoming.*
FROM (
    {{select}} FROM read_parquet('{{path}}')
) AS incoming
WHERE NOT EXISTS (
    SELECT 1 FROM {{table}} AS existing
    WHERE {{timestamp_filter}}
      AND existing.timestamp = incoming.timestamp
      AND existing.workspace_id IS NOT DISTINCT FROM incoming.workspace_id
      AND existing.trace_id = incoming.trace_id
      AND existing.span_id = incoming.span_id
)
{{order}};
