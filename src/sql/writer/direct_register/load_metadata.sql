SELECT key, value
FROM {{schema}}.ducklake_metadata
WHERE scope IS NULL
  AND key IN ('version', 'encrypted');
