SELECT 1
FROM sqlite_master
WHERE type = 'table'
  AND LOWER(name) = LOWER(?1)
LIMIT 1;
