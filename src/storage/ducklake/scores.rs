use crate::models::{Score, ScoreConfig};
use crate::storage::schema::arrow;
use crate::storage::schema::tables::{ScoreConfigTable, ScoreTable};
use anyhow::{anyhow, Result};
use std::collections::HashSet;

use super::DuckLakeWriter;

fn dedupe_scores_in_batch(scores: Vec<Score>) -> Vec<Score> {
    let mut seen = HashSet::with_capacity(scores.len());
    let mut out = Vec::with_capacity(scores.len());
    for score in scores {
        if seen.insert((score.workspace_id.clone(), score.score_id.clone())) {
            out.push(score);
        }
    }
    out
}

fn dedupe_score_configs_in_batch(configs: Vec<ScoreConfig>) -> Vec<ScoreConfig> {
    let mut seen = HashSet::with_capacity(configs.len());
    let mut out = Vec::with_capacity(configs.len());
    for config in configs {
        if seen.insert((config.workspace_id.clone(), config.config_id.clone())) {
            out.push(config);
        }
    }
    out
}

impl DuckLakeWriter {
    fn validate_shared_score_ownership(&self, scores: &[Score]) -> Result<()> {
        for score in scores {
            self.validate_shared_ownership(score.workspace_id.as_deref(), "score")?;
        }
        Ok(())
    }

    fn validate_shared_score_config_ownership(&self, configs: &[ScoreConfig]) -> Result<()> {
        for config in configs {
            self.validate_shared_ownership(config.workspace_id.as_deref(), "score config")?;
        }
        Ok(())
    }

    pub(crate) async fn write_score_batches(&self, batches: Vec<Vec<Score>>) -> Result<()> {
        let scores: Vec<Score> = batches.into_iter().flatten().collect();
        if scores.is_empty() {
            return Ok(());
        }
        self.validate_shared_score_ownership(&scores)?;
        for score in &scores {
            score
                .validate()
                .map_err(|message| anyhow!("invalid score: {message}"))?;
        }
        let scores = dedupe_scores_in_batch(scores);

        let dedupe_window = crate::sql::bounds::score_idempotency_window();
        let schema = ScoreTable::schema();
        let record_batch = arrow::scores_to_record_batch(&scores, &schema)?;
        self.write_record_batches_internal_with_ducklake(
            self.physical_scope(),
            ScoreTable::table_name(),
            vec![record_batch],
            Some(dedupe_window),
        )
        .await
    }

    pub(crate) async fn write_score_config_batches(
        &self,
        batches: Vec<Vec<ScoreConfig>>,
    ) -> Result<()> {
        let configs: Vec<ScoreConfig> = batches.into_iter().flatten().collect();
        if configs.is_empty() {
            return Ok(());
        }
        self.validate_shared_score_config_ownership(&configs)?;
        for config in &configs {
            config
                .validate()
                .map_err(|message| anyhow!("invalid score config: {message}"))?;
        }
        let configs = dedupe_score_configs_in_batch(configs);

        let schema = ScoreConfigTable::schema();
        let record_batch = arrow::score_configs_to_record_batch(&configs, &schema)?;
        self.write_record_batches_internal_with_ducklake(
            self.physical_scope(),
            ScoreConfigTable::table_name(),
            vec![record_batch],
            None,
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::{ScoreDataType, ScoreSource};
    use crate::storage::ducklake::util::escape_sql_literal;
    use crate::storage::schema::attribute_map::parquet_select_for_table;
    use chrono::{TimeZone, Utc};
    use std::collections::HashMap;

    fn sample_score(
        score_id: &str,
        timestamp: chrono::DateTime<Utc>,
        numeric_value: f64,
        workspace_id: Option<&str>,
    ) -> Score {
        Score {
            score_id: score_id.to_string(),
            timestamp,
            trace_id: Some("trace-1".to_string()),
            span_id: None,
            session_id: Some("session-1".to_string()),
            name: "correctness".to_string(),
            data_type: ScoreDataType::Numeric,
            numeric_value: Some(numeric_value),
            string_value: None,
            boolean_value: None,
            source: ScoreSource::Api,
            comment: None,
            config_id: None,
            author_id: None,
            metadata: HashMap::new(),
            workspace_id: workspace_id.map(str::to_string),
        }
    }

    #[test]
    fn dedupe_scores_in_batch_keeps_first_per_workspace_and_score_id() {
        let t1 = Utc.with_ymd_and_hms(2026, 12, 8, 5, 0, 0).unwrap();
        let t2 = Utc.with_ymd_and_hms(2026, 12, 8, 5, 0, 5).unwrap();
        let deduped = dedupe_scores_in_batch(vec![
            sample_score("score-py-001", t1, 0.9, Some("ws-a")),
            sample_score("score-py-001", t2, 0.1, Some("ws-a")),
            sample_score("score-py-001", t2, 0.5, Some("ws-b")),
        ]);
        assert_eq!(deduped.len(), 2);
        assert_eq!(deduped[0].workspace_id.as_deref(), Some("ws-a"));
        assert_eq!(deduped[0].numeric_value, Some(0.9));
        assert_eq!(deduped[1].workspace_id.as_deref(), Some("ws-b"));
        assert_eq!(deduped[1].numeric_value, Some(0.5));
    }

    #[test]
    fn dedupe_score_configs_in_batch_keeps_first_per_workspace_and_config_id() {
        let t1 = Utc.with_ymd_and_hms(2026, 12, 8, 5, 0, 0).unwrap();
        let t2 = Utc.with_ymd_and_hms(2026, 12, 8, 5, 0, 5).unwrap();
        let make_cfg = |id: &str, name: &str, ts, ws: Option<&str>| ScoreConfig {
            config_id: id.to_string(),
            name: name.to_string(),
            data_type: ScoreDataType::Numeric,
            min_value: Some(0.0),
            max_value: Some(1.0),
            categories: Vec::new(),
            description: None,
            author_id: None,
            timestamp: ts,
            metadata: HashMap::new(),
            workspace_id: ws.map(str::to_string),
        };
        let deduped = dedupe_score_configs_in_batch(vec![
            make_cfg("cfg-1", "first", t1, Some("ws-a")),
            make_cfg("cfg-1", "duplicate", t2, Some("ws-a")),
            make_cfg("cfg-1", "other-tenant", t2, Some("ws-b")),
        ]);
        assert_eq!(deduped.len(), 2);
        assert_eq!(deduped[0].workspace_id.as_deref(), Some("ws-a"));
        assert_eq!(deduped[0].name, "first");
        assert_eq!(deduped[1].workspace_id.as_deref(), Some("ws-b"));
        assert_eq!(deduped[1].name, "other-tenant");
    }

    #[test]
    fn score_idempotency_dedupes_same_score_id_across_different_timestamps() {
        let conn = duckdb::Connection::open_in_memory().expect("duckdb");
        conn.execute_batch(crate::sql::schema::SCORES_DDL)
            .expect("create scores");

        let t_early = Utc.with_ymd_and_hms(1677, 10, 1, 0, 0, 0).unwrap();
        let t_now = Utc.with_ymd_and_hms(2026, 12, 8, 5, 0, 0).unwrap();
        let t_late = Utc.with_ymd_and_hms(2262, 3, 1, 0, 0, 0).unwrap();
        let schema = ScoreTable::schema();
        let select_prefix = parquet_select_for_table(ScoreTable::table_name());

        for (ts, value) in [(t_early, 0.9), (t_now, 0.2), (t_late, 0.1)] {
            let batch = arrow::scores_to_record_batch(
                &[sample_score("score-py-001", ts, value, None)],
                &schema,
            )
            .expect("record batch");
            let temp_path =
                DuckLakeWriter::write_temp_parquet("scores", &[batch]).expect("temp parquet");
            let escaped = escape_sql_literal(temp_path.to_string_lossy().as_ref());
            let window = crate::sql::bounds::score_idempotency_window();
            let insert_sql = crate::sql::writer::insert_deduped_parquet_sql(
                "scores",
                &select_prefix,
                &escaped,
                "score_id",
                "",
                Some(&window),
            );
            let res = crate::sql::execute_batch_for_parquet_ingest(&conn, &insert_sql);
            let _ = std::fs::remove_file(&temp_path);
            res.expect("deduped score insert");
        }

        let count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM scores WHERE score_id = 'score-py-001'",
                [],
                |row| row.get(0),
            )
            .expect("count scores");
        assert_eq!(
            count, 1,
            "duplicate score_id across timestamps (including 1677 -> 2026 -> 2262) must leave 1 row"
        );

        let stored_val: f64 = conn
            .query_row(
                "SELECT numeric_value FROM scores WHERE score_id = 'score-py-001'",
                [],
                |row| row.get(0),
            )
            .expect("stored value");
        assert!((stored_val - 0.9).abs() < f64::EPSILON);

        let exists_sql = crate::sql::lake_reads::score_exists(
            "score-py-001",
            crate::sql::bounds::score_idempotency_window(),
        )
        .expect("score_exists sql");
        crate::sql::ensure_fact_scan_uses_timestamp_pruning(&conn, exists_sql.as_str())
            .expect("score_exists must pass execute gate");
        let exists: bool = conn
            .query_row(exists_sql.as_str(), [], |row| row.get(0))
            .expect("run score_exists");
        assert!(
            exists,
            "score_exists must find prior score even across extreme epochs"
        );
    }

    #[test]
    fn shared_scope_score_idempotency_isolates_tenants_across_timestamps() {
        let conn = duckdb::Connection::open_in_memory().expect("duckdb");
        conn.execute_batch(crate::sql::schema::SCORES_DDL)
            .expect("create scores");

        let t1 = Utc.with_ymd_and_hms(2026, 12, 8, 5, 0, 0).unwrap();
        let t2 = Utc.with_ymd_and_hms(2026, 12, 9, 12, 30, 0).unwrap();
        let schema = ScoreTable::schema();
        let select_prefix = parquet_select_for_table(ScoreTable::table_name());

        for (ws, ts, val) in [("ws-a", t1, 0.9), ("ws-a", t2, 0.1), ("ws-b", t2, 0.8)] {
            let batch = arrow::scores_to_record_batch(
                &[sample_score("shared-score-id", ts, val, Some(ws))],
                &schema,
            )
            .expect("record batch");
            let temp_path =
                DuckLakeWriter::write_temp_parquet("scores", &[batch]).expect("temp parquet");
            let escaped = escape_sql_literal(temp_path.to_string_lossy().as_ref());
            let window = crate::sql::bounds::score_idempotency_window();
            let insert_sql = crate::sql::writer::insert_deduped_parquet_sql_for_workspace(
                "scores",
                &select_prefix,
                &escaped,
                "score_id",
                "",
                Some(&window),
            );
            let res = crate::sql::execute_batch_for_parquet_ingest(&conn, &insert_sql);
            let _ = std::fs::remove_file(&temp_path);
            res.expect("shared deduped score insert");
        }

        let total: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM scores WHERE score_id = 'shared-score-id'",
                [],
                |row| row.get(0),
            )
            .expect("count");
        assert_eq!(
            total, 2,
            "one row per workspace, deduped within ws-a across timestamps"
        );
    }
}
