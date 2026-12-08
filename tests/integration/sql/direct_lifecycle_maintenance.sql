CALL ducklake_merge_adjacent_files('{{catalog}}');
CALL ducklake_expire_snapshots('{{catalog}}', older_than => NOW());
CALL ducklake_cleanup_old_files('{{catalog}}', cleanup_all => true);
