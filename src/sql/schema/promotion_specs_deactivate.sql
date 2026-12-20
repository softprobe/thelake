UPDATE "{{schema}}".promotion_specs
SET status = 'inactive'
WHERE status = 'active'
  AND target_kind = $1
  AND (
    SELECT COALESCE(
      string_agg(DISTINCT lower(btrim(t)), ',' ORDER BY lower(btrim(t))),
      ''
    )
    FROM unnest(string_to_array(COALESCE(target_tables, target_table, ''), ',')) AS t
    WHERE btrim(t) <> ''
  ) = (
    SELECT COALESCE(
      string_agg(DISTINCT lower(btrim(t)), ',' ORDER BY lower(btrim(t))),
      ''
    )
    FROM unnest(string_to_array($2, ',')) AS t
    WHERE btrim(t) <> ''
  )
  AND spec_id <> $3;
