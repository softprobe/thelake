UPDATE {{registry_schema}}.physical_scope
SET updated_at = NOW()
WHERE physical_scope_id = $1;
