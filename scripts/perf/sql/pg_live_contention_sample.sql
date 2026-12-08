SELECT 'ACT', state, coalesce(wait_event_type, 'none'), coalesce(wait_event, 'none'), count(*)
FROM pg_stat_activity
WHERE datname = 'ducklake' AND pid <> pg_backend_pid()
GROUP BY 1, 2, 3, 4
ORDER BY 5 DESC;
SELECT 'LOCKS_WAITING', mode, locktype, count(*)
FROM pg_locks
WHERE NOT granted
GROUP BY 1, 2, 3;
SELECT 'DB', xact_commit, xact_rollback, tup_inserted
FROM pg_stat_database
WHERE datname = 'ducklake';
