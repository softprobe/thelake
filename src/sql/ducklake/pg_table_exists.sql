SELECT table_exists::BOOLEAN
FROM postgres_query(
    '{{alias}}',
    'SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema = ''{{schema_lit}}'' AND table_name = ''{{table_lit}}'') AS table_exists'
);
