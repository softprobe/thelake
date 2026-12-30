SELECT
  (SELECT MAX(snapshot_id) FROM blue.ducklake_snapshot),
  (SELECT MAX(snapshot_id) FROM green.ducklake_snapshot),
  (SELECT count(*) FROM green.workspace_scope_binding WHERE physical_scope_id='green'),
  (SELECT count(*) FROM green.tag_index),
  (SELECT count(*) FROM green.session_summary),
  (SELECT count(*) FROM green.session_summary_dirty),
  (SELECT count(*) FROM green.workspace_scope_binding WHERE lifecycle_status='deleted'),
  (SELECT count(*) FROM green.promotion_specs WHERE status='active' AND spec_id='new'),
  (SELECT count(*) FROM green.promotion_specs WHERE status='inactive' AND spec_id='old'),
  (SELECT max(max_ts_ns) FROM green.session_summary_dirty);
