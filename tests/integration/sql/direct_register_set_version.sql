UPDATE {{schema}}.ducklake_metadata
SET value = $1
WHERE scope IS NULL AND key = 'version';
