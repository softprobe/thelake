UPDATE promotion_specs
SET status = 'inactive'
WHERE status = 'active'
  AND target_kind = ?1
  AND spec_id = ?2
  AND spec_id <> ?3;
