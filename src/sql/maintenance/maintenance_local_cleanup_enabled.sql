SET VARIABLE thelake_cleanup_older_than =
  current_timestamp - getvariable('thelake_reader_safety_grace_seconds') * INTERVAL '1 second';

CREATE OR REPLACE TEMP TABLE thelake_expired_snapshots AS
SELECT * FROM ducklake_expire_snapshots(
  getvariable('thelake_catalog_alias'), older_than => getvariable('thelake_cleanup_older_than'));

INSERT INTO thelake_maintenance_result
SELECT '*', 'expire_snapshots', 'completed', count(*), 0 FROM thelake_expired_snapshots;

CREATE OR REPLACE TEMP TABLE thelake_cleaned_scheduled_files AS
SELECT * FROM ducklake_cleanup_old_files(
  getvariable('thelake_catalog_alias'), older_than => getvariable('thelake_cleanup_older_than'));

INSERT INTO thelake_maintenance_result
SELECT '*', 'cleanup_scheduled_files', 'completed', count(*), 0 FROM thelake_cleaned_scheduled_files;
