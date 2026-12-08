use softprobe_runtime::config::Config;
use softprobe_runtime::ingest::IngestEngine;
use softprobe_runtime::query::{self, QueryEngine};
use std::sync::Arc;
use tempfile::TempDir;
use uuid::Uuid;

pub struct TestPipeline {
    pub cache_dir: TempDir,
    pub config: Config,
    pub ingest: Arc<IngestEngine>,
    query_engine: QueryEngine,
}

impl TestPipeline {
    pub async fn new(mut config: Config) -> Self {
        let cache_dir = TempDir::new().expect("tempdir");
        config.query.cache_dir = Some(cache_dir.path().to_string_lossy().to_string());
        let run_id = Uuid::new_v4();
        // Isolate concurrent test runs in the shared local Postgres catalog.
        config.ducklake.metadata_schema = format!("perf_{}", run_id.simple());
        if config.ducklake.data_path.contains("://") {
            // Keep object-storage-backed paths for integration validation, but isolate each run.
            let base = config.ducklake.data_path.trim_end_matches('/');
            config.ducklake.data_path = format!("{}/tests/{}/", base, run_id);
        } else {
            let data_dir = cache_dir.path().join("ducklake_data");
            std::fs::create_dir_all(&data_dir).expect("ducklake data dir");
            config.ducklake.data_path = format!("{}/", data_dir.display());
        }
        let ingest = IngestEngine::bound_default(&config)
            .await
            .expect("ingest engine");

        // Query-engine worker start can flake under CI load (ATTACH / Postgres
        // catalog busy after a long suite). One retry is enough in practice.
        let query_engine = match query::create_query_engine(&config).await {
            Ok(engine) => engine,
            Err(first) => {
                eprintln!("query engine start failed ({first}); retrying once...");
                tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                query::create_query_engine(&config)
                    .await
                    .unwrap_or_else(|second| {
                        panic!("query engine: {first}; retry: {second}");
                    })
            }
        };

        Self {
            cache_dir,
            config,
            ingest,
            query_engine,
        }
    }

    pub fn query_engine(&self) -> &QueryEngine {
        &self.query_engine
    }
}
