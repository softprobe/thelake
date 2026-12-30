INSERT INTO blue.workspace_scope_binding (workspace_id, physical_scope_id)
VALUES ('tenant', 'blue');
INSERT INTO blue.session_summary
  (workspace_id, session_id, start_time_ns, observation_count, updated_at)
VALUES ('tenant', 'old-cache', 1, 2, NOW());
INSERT INTO blue.tag_index (workspace_id, tag, last_seen_ns)
VALUES ('tenant', 'http.request.body', 1);
INSERT INTO green.softprobe_catalog_metadata (key, value)
VALUES ('softprobe_schema_version', 'telemetry.v1');
INSERT INTO blue.workspace_scope_binding (workspace_id, physical_scope_id, lifecycle_status)
VALUES ('deleted', 'blue', 'deleted');
INSERT INTO blue.promotion_specs (spec_id, spec_version, target_kind, target_tables,
                                 manifest_json, manifest_hash, status)
VALUES ('old', '1', 'telemetry_columns', 'traces', 'specVersion: softprobe.promotion.v1
target:
  kind: telemetry_columns
  tables: [traces]
columns:
  - name: environment
    type: string
    nullable: true
    source:
      from: resource_attribute
      key: deployment.environment.name', 'old', 'active');
INSERT INTO green.promotion_specs (spec_id, spec_version, target_kind, target_tables,
                                  manifest_json, manifest_hash, status)
VALUES ('new', '1', 'telemetry_columns', 'traces', 'specVersion: softprobe.promotion.v1
target:
  kind: telemetry_columns
  tables: [traces]
columns:
  - name: environment
    type: string
    nullable: true
    source:
      from: resource_attribute
      key: deployment.environment.name
  - name: db_operation
    type: string
    nullable: true
    source:
      from: attribute
      key: db.operation.name
  - name: session_attr_id
    type: string
    nullable: true
    source:
      from: attribute
      key: sp.session.id', 'new', 'active');
