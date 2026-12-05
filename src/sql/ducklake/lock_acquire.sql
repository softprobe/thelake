ATTACH '{{target}}' AS {{alias}} (TYPE postgres);
SELECT * FROM postgres_execute('{{alias}}', 'BEGIN');
SELECT * FROM postgres_execute('{{alias}}', '{{remote_lock}}');
