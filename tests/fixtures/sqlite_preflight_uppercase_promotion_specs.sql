DROP TABLE IF EXISTS promotion_specs;
CREATE TABLE PROMOTION_SPECS (
  spec_id TEXT PRIMARY KEY,
  spec_version TEXT NOT NULL,
  target_kind TEXT NOT NULL,
  target_table TEXT,
  target_tables TEXT,
  business_version INTEGER,
  manifest_json TEXT NOT NULL,
  manifest_hash TEXT NOT NULL,
  applied_at_ms INTEGER NOT NULL,
  applied_by TEXT,
  status TEXT NOT NULL
);
INSERT INTO PROMOTION_SPECS (
  spec_id, spec_version, target_kind, target_tables,
  manifest_json, manifest_hash, applied_at_ms, status
) VALUES (
  'upper-inactive-prov',
  'softprobe.promotion.v1',
  'telemetry_columns',
  'traces',
  'specVersion: softprobe.promotion.v1
target:
  kind: telemetry_columns
  tables: [traces]
columns:
  - name: ingest_provenance
    type: string
    nullable: true
    source:
      from: attribute
      key: user.custom
',
  'h_upper',
  0,
  'inactive'
);
