CREATE TABLE IF NOT EXISTS physical_scope (
  physical_scope_id TEXT PRIMARY KEY,
  metadata_path TEXT NOT NULL,
  ducklake_metadata_schema TEXT NOT NULL,
  data_path TEXT NOT NULL,
  catalog_alias TEXT NOT NULL,
  created_at_ms INTEGER NOT NULL,
  updated_at_ms INTEGER NOT NULL,
  UNIQUE (metadata_path, catalog_alias, ducklake_metadata_schema, data_path)
);

CREATE TABLE IF NOT EXISTS workspace_scope_binding (
  workspace_id TEXT PRIMARY KEY,
  physical_scope_id TEXT NOT NULL REFERENCES physical_scope(physical_scope_id),
  lifecycle_status TEXT NOT NULL DEFAULT 'active'
    CHECK (lifecycle_status IN ('active', 'deleting', 'deleted')),
  provisioned_at_ms INTEGER NOT NULL,
  updated_at_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS promotion_specs (
  spec_id TEXT PRIMARY KEY,
  spec_version TEXT NOT NULL,
  target_kind TEXT NOT NULL,
  target_table TEXT,
  target_tables TEXT,
  business_version INTEGER,
  manifest_json TEXT NOT NULL,
  manifest_hash TEXT NOT NULL,
  applied_at_ms INTEGER NOT NULL,
  applied_by TEXT,
  status TEXT NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS promotion_specs_one_active_per_target_idx
  ON promotion_specs (target_kind, COALESCE(target_tables, target_table, ''))
  WHERE status = 'active';

CREATE TABLE IF NOT EXISTS session_summary (
  workspace_id TEXT NOT NULL,
  session_id TEXT NOT NULL,
  start_time_ns INTEGER NOT NULL,
  end_time_ns INTEGER,
  observation_count INTEGER NOT NULL DEFAULT 0,
  error_count INTEGER NOT NULL DEFAULT 0,
  input_tokens INTEGER,
  output_tokens INTEGER,
  total_tokens INTEGER,
  total_cost REAL,
  agent_name TEXT,
  user_id TEXT,
  model_name TEXT,
  updated_at_ms INTEGER NOT NULL,
  PRIMARY KEY (workspace_id, session_id)
);

CREATE INDEX IF NOT EXISTS session_summary_recent
  ON session_summary (workspace_id, start_time_ns DESC, session_id);

CREATE INDEX IF NOT EXISTS session_summary_agent
  ON session_summary (workspace_id, agent_name, start_time_ns DESC, session_id)
  WHERE agent_name IS NOT NULL;

CREATE INDEX IF NOT EXISTS session_summary_errors
  ON session_summary (workspace_id, start_time_ns DESC, session_id)
  WHERE error_count > 0;

CREATE TABLE IF NOT EXISTS session_summary_dirty (
  workspace_id TEXT NOT NULL,
  session_id TEXT NOT NULL,
  min_ts_ns INTEGER NOT NULL,
  max_ts_ns INTEGER NOT NULL,
  updated_at_ms INTEGER NOT NULL,
  generation INTEGER NOT NULL DEFAULT 1,
  claim_holder TEXT,
  claim_until_ms INTEGER,
  PRIMARY KEY (workspace_id, session_id)
);

CREATE INDEX IF NOT EXISTS session_summary_dirty_claim
  ON session_summary_dirty (claim_until_ms)
  WHERE claim_holder IS NOT NULL;
