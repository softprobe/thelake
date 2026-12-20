SELECT 1
FROM sqlite_master
WHERE type = 'table'
  AND name = ?1
LIMIT 1;
