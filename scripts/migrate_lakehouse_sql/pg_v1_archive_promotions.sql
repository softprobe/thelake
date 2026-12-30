-- A v1 bootstrap owns the active manifest. Retain superseded history without
-- granting a legacy promotion write access to observation fields.
INSERT INTO {{dst_schema}}.promotion_specs
  (spec_id, spec_version, target_kind, target_table, target_tables, business_version,
   manifest_json, manifest_hash, applied_at, applied_by, status)
SELECT spec_id, spec_version, target_kind, target_table, target_tables, business_version,
       manifest_json, manifest_hash, applied_at, applied_by, 'inactive'
FROM {{src_schema}}.promotion_specs
ON CONFLICT (spec_id) DO NOTHING;
