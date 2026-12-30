SELECT count(*),
       count(*) FILTER (WHERE s.target_kind <> 'telemetry_columns'
                           OR coalesce(s.target_tables, s.target_table, '') <> 'traces'
                           OR s.manifest_json ILIKE '%ingest_provenance%'
                           OR (s.status = 'active' AND NOT EXISTS (
                              SELECT 1 FROM {{dst_schema}}.promotion_specs
                              WHERE target_kind = 'telemetry_columns' AND status = 'active'
                                AND coalesce(target_tables, target_table, '') = 'traces'
                           ))),
       count(*) FILTER (WHERE d.spec_id IS NULL),
       count(*) FILTER (WHERE d.manifest_hash <> s.manifest_hash OR d.manifest_json <> s.manifest_json)
FROM {{src_schema}}.promotion_specs s
LEFT JOIN {{dst_schema}}.promotion_specs d USING (spec_id);
