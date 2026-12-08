SELECT state, wait_event_type, wait_event, count(*)
FROM pg_stat_activity
WHERE datname = 'ducklake'
GROUP BY 1, 2, 3
ORDER BY count(*) DESC;
