SELECT CASE WHEN ({{lease_epoch}} = 0 AND NOT EXISTS (
  SELECT 1 FROM __thelake_registry.{{registry_schema}}.thelake_job_lease
  WHERE job_name = 'physical_scope_maintenance'
    AND scope_key = {{scope_key}}
    AND lease_until > now()
)) OR EXISTS (
  SELECT 1 FROM __thelake_registry.{{registry_schema}}.thelake_job_lease
  WHERE job_name = 'physical_scope_maintenance'
    AND scope_key = {{scope_key}}
    AND holder_id = {{holder_id}}
    AND epoch = {{lease_epoch}}
    AND lease_until > now()
) THEN TRUE ELSE error('maintenance lease lost') END;
