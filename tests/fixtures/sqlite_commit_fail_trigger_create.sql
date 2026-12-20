CREATE TRIGGER fail_ducklake_data_file_commit
BEFORE INSERT ON ducklake_data_file
BEGIN
  SELECT RAISE(ABORT, 'injected_sqlite_ducklake_commit_failure');
END;
