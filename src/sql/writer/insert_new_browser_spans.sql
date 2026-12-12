INSERT INTO {{table}} BY NAME
SELECT incoming.*
FROM (
    {{select}} FROM read_parquet('{{path}}')
) AS incoming
WHERE NOT EXISTS (
    SELECT 1
    FROM (
        SELECT timestamp, workspace_id, trace_id, span_id
        FROM {{table}} AS existing
        WHERE {{timestamp_filter}}
    ) AS candidates
    WHERE candidates.timestamp = incoming.timestamp
      AND candidates.workspace_id IS NOT DISTINCT FROM incoming.workspace_id
      AND candidates.trace_id = incoming.trace_id
      AND candidates.span_id = incoming.span_id
)
{{order}};
