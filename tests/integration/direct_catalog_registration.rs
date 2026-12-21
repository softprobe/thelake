//! End-to-end DuckLake lifecycle verification for direct PostgreSQL file registration.

use crate::util::pipeline::TestPipeline;
use crate::util::storage_config::load_test_config;
use chrono::{DateTime, Utc};
use softprobe_runtime::models::{Log as LogData, Span};
use softprobe_runtime::query::LogCountFilter;
use softprobe_runtime::storage::ducklake::open_attached_from_config;
use std::collections::HashMap;
use std::sync::Arc;

fn make_span(session_id: &str, span_id: &str, ts_secs: i64, method: &str) -> Span {
    let ts = DateTime::from_timestamp(ts_secs, 123_456_789).expect("valid ts");
    let mut attributes = HashMap::new();
    attributes.insert("http.method".to_string(), method.to_string());
    Span {
        session_id: session_id.to_string(),
        trace_id: format!("trace-{session_id}"),
        span_id: span_id.to_string(),
        parent_span_id: None,
        app_id: "direct-lifecycle-app".to_string(),
        organization_id: None,
        workspace_id: None,
        message_type: "http.request".to_string(),
        span_kind: Some("Server".to_string()),
        timestamp: ts,
        end_timestamp: Some(ts + chrono::TimeDelta::milliseconds(20)),
        attributes,
        resource_attributes: HashMap::new(),
        events: vec![],
        status_code: Some("OK".to_string()),
        status_message: None,
        http_request_method: Some(method.to_string()),
        http_request_path: Some("/v1/chat".to_string()),
        http_request_headers: None,
        http_request_body: Some("x".repeat(128)),
        http_response_status_code: Some(200),
        http_response_headers: None,
        http_response_body: Some("y".repeat(128)),
        ingest_provenance: softprobe_runtime::payload_policy::IngestProvenance::Observation,
        agent_id: None,
        agent_name: None,
    }
}

#[tokio::test]
async fn direct_registration_supports_full_ducklake_lifecycle_and_concurrent_writes() {
    let mut config = load_test_config();
    config.ingest.flush_interval_seconds = 60;
    let test_pipeline = TestPipeline::new(config.clone()).await;
    let pipeline = Arc::clone(&test_pipeline.ingest);

    // 1. Ingest 2 batches of traces on two different dates + 1 batch of logs.
    let day1 = Utc::now().timestamp() - 86_400;
    let day2 = Utc::now().timestamp();

    pipeline
        .add_spans(vec![make_span("sess-day1", "sp-1", day1, "GET")], 512)
        .await
        .expect("enqueue day1");
    pipeline.force_flush_spans().await.expect("flush day1");

    pipeline
        .add_spans(vec![make_span("sess-day2", "sp-2", day2, "POST")], 512)
        .await
        .expect("enqueue day2");
    pipeline.force_flush_spans().await.expect("flush day2");

    let log = LogData {
        session_id: Some("sess-day2".to_string()),
        timestamp: DateTime::from_timestamp(day2, 0).expect("ts"),
        observed_timestamp: None,
        severity_number: 9,
        severity_text: "INFO".to_string(),
        body: "direct-reg-log".to_string(),
        attributes: HashMap::new(),
        resource_attributes: HashMap::new(),
        trace_id: Some("trace-sess-day2".to_string()),
        span_id: Some("sp-2".to_string()),
        workspace_id: None,
        agent_id: None,
        agent_name: None,
    };
    pipeline
        .add_logs(vec![log], 256)
        .await
        .expect("enqueue log");
    pipeline.force_flush_logs().await.expect("flush log");

    let log_count = test_pipeline
        .query_engine()
        .count_logs(LogCountFilter {
            body: Some("direct-reg-log".to_string()),
            time_window: crate::util::query_window(),
            session_id: None,
            trace_id: None,
        })
        .await
        .expect("count logs");
    assert_eq!(log_count, 1, "directly registered log must be queryable");

    // 2. Concurrent writers flushing simultaneously into the same workspace.
    let mut tasks = Vec::new();
    for i in 0..6 {
        let p = Arc::clone(&pipeline);
        tasks.push(tokio::spawn(async move {
            let sid = format!("sess-conc-{i}");
            let sp = format!("sp-conc-{i}");
            p.add_spans(vec![make_span(&sid, &sp, day2 + i, "PUT")], 512)
                .await
                .expect("enqueue concurrent");
            p.force_flush_spans().await.expect("flush concurrent");
        }));
    }
    for t in tasks {
        t.await.expect("join concurrent flush");
    }

    // 3. Verify DuckDB EXPLAIN pruning, ALTER TABLE ADD COLUMN, merge_adjacent_files,
    //    expire_snapshots, and cleanup_old_files on top of directly registered files.
    let conn = open_attached_from_config(&test_pipeline.config.ducklake, Some(0));
    let qualified = format!(
        "{}.{}.traces",
        test_pipeline.config.ducklake.catalog_alias, test_pipeline.config.ducklake.metadata_schema
    );
    let from_ts = DateTime::from_timestamp(day1 - 3600, 0)
        .unwrap()
        .format("%Y-%m-%d %H:%M:%S")
        .to_string();
    let to_ts = DateTime::from_timestamp(day2 + 3600, 0)
        .unwrap()
        .format("%Y-%m-%d %H:%M:%S")
        .to_string();

    let count_sql = include_str!("sql/direct_lifecycle_count_traces.sql")
        .replace("{{table}}", &qualified)
        .replace("{{from_ts}}", &from_ts)
        .replace("{{to_ts}}", &to_ts);
    let (before_rows, before_sessions): (i64, i64) = conn
        .query_row(&count_sql, [], |r| Ok((r.get(0)?, r.get(1)?)))
        .expect("count traces before maintenance");
    assert_eq!(
        before_rows, 8,
        "all 8 directly registered spans must be readable"
    );
    assert_eq!(before_sessions, 8);

    let explain_sql = include_str!("sql/direct_lifecycle_explain_prune.sql")
        .replace("{{table}}", &qualified)
        .replace("{{from_ts}}", &from_ts)
        .replace("{{to_ts}}", &to_ts)
        .replace("{{session_id}}", "sess-day1");
    let explain_json: String = conn
        .query_row(&explain_sql, [], |r| r.get(1))
        .expect("query plan inspection");
    assert!(
        explain_json.contains("sess-day1") && explain_json.contains("DUCKLAKE_SCAN"),
        "expected DuckLake scan with session_id filter in query plan: {explain_json}"
    );

    // Schema evolution via adding a promoted column followed by another direct registration.
    let alter_sql = softprobe_runtime::sql::writer::add_column_sql(
        &qualified,
        "\"custom_promoted_tag\"",
        "VARCHAR",
    );
    conn.execute_batch(&alter_sql)
        .expect("add promoted column on directly registered table");

    pipeline
        .add_spans(
            vec![make_span(
                "sess-post-alter",
                "sp-alter",
                day2 + 10,
                "DELETE",
            )],
            512,
        )
        .await
        .expect("enqueue post-alter");
    pipeline
        .force_flush_spans()
        .await
        .expect("flush post-alter");

    // Run full DuckLake maintenance lifecycle (merge_adjacent_files, expire_snapshots, cleanup_old_files).
    let maint_sql = include_str!("sql/direct_lifecycle_maintenance.sql")
        .replace("{{catalog}}", &test_pipeline.config.ducklake.catalog_alias);
    conn.execute_batch(&maint_sql)
        .expect("ducklake maintenance on directly registered snapshots");

    let (after_rows, after_sessions): (i64, i64) = conn
        .query_row(&count_sql, [], |r| Ok((r.get(0)?, r.get(1)?)))
        .expect("count traces after maintenance");
    assert_eq!(
        after_rows, 9,
        "row count must be preserved across column addition, merge_adjacent_files, expire, and cleanup"
    );
    assert_eq!(after_sessions, 9);
}
