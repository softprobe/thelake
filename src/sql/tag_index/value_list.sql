SELECT value
FROM {{schema_quoted}}.tag_value_index
WHERE workspace_id = $1::text
  AND tag = $2::text
  AND last_seen_ns >= $3::bigint
ORDER BY value ASC
LIMIT $4::bigint
