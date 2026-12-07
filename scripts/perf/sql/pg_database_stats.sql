SELECT pg_size_pretty(pg_database_size('ducklake')) AS db_size,
       xact_commit, xact_rollback, blks_read, blks_hit, tup_returned, tup_fetched, tup_inserted
FROM pg_stat_database
WHERE datname = 'ducklake';
