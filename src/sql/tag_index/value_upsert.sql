WITH input AS (
  SELECT tag, value, last_seen_ns, source_mask
  FROM UNNEST($2::text[], $3::text[], $4::bigint[], $5::smallint[])
    AS i(tag, value, last_seen_ns, source_mask)
),
counts AS (
  SELECT tag, COUNT(*)::integer AS n
  FROM {{schema_quoted}}.tag_value_index
  WHERE workspace_id = $1::text
    AND tag IN (SELECT tag FROM input)
  GROUP BY tag
),
marked AS (
  SELECT
    input.tag,
    input.value,
    input.last_seen_ns,
    input.source_mask,
    EXISTS (
      SELECT 1
      FROM {{schema_quoted}}.tag_value_index current
      WHERE current.workspace_id = $1::text
        AND current.tag = input.tag
        AND current.value = input.value
    ) AS already_present,
    COALESCE(counts.n, 0) AS existing_count
  FROM input
  LEFT JOIN counts ON counts.tag = input.tag
),
fresh AS (
  SELECT
    tag,
    value,
    last_seen_ns,
    source_mask,
    existing_count,
    ROW_NUMBER() OVER (PARTITION BY tag ORDER BY value) AS rn
  FROM marked
  WHERE NOT already_present
)
INSERT INTO {{schema_quoted}}.tag_value_index
  (workspace_id, tag, value, last_seen_ns, source_mask, updated_at)
SELECT $1::text, tag, value, last_seen_ns, source_mask, clock_timestamp()
FROM (
  SELECT tag, value, last_seen_ns, source_mask
  FROM marked
  WHERE already_present
  UNION ALL
  SELECT tag, value, last_seen_ns, source_mask
  FROM fresh
  WHERE existing_count + rn <= $6::integer
) AS accepted
ON CONFLICT (workspace_id, tag, value) DO UPDATE SET
  last_seen_ns = GREATEST(tag_value_index.last_seen_ns, EXCLUDED.last_seen_ns),
  source_mask = tag_value_index.source_mask | EXCLUDED.source_mask,
  updated_at = EXCLUDED.updated_at
