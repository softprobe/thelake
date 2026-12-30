INSERT INTO {{schema}}.physical_scope
  (physical_scope_id, metadata_path, ducklake_metadata_schema, data_path, catalog_alias)
VALUES ('{{schema}}', %s, '{{schema}}', %s, 'test_catalog');
