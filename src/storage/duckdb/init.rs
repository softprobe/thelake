//! Render and apply the single DuckDB init SQL script.
//!
//! Template syntax (intentionally tiny — no external crate):
//! - `{{name}}` → string substitution (SQL-safe values supplied by caller)
//! - `{{#name}}...{{/name}}` → include block when section is enabled
//!
//! When optional sections are requested they are part of the same rendered
//! batch and fail hard with the rest of init.

use anyhow::{Context, Result};
use duckdb::Connection;
use std::path::{Path, PathBuf};

const DUCKDB_INIT_SQL: &str = include_str!("sql/duckdb_init.sql");

/// DuckLake catalog metadata engine installed on the DuckDB session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CatalogDriver {
    #[default]
    Postgres,
    Sqlite,
}

/// Parameters for [`apply_duckdb_init`].
#[derive(Debug, Clone)]
pub struct DuckDbInitParams<'a> {
    pub threads: i64,
    pub memory_limit: &'a str,
    /// Pinned DuckLake build. `None` is reserved for isolated SQL/unit tests.
    pub ducklake_extension_path: Option<&'a Path>,
    /// Query-worker native cache SETs (`enable_object_cache`, …).
    pub enable_query_tuning: bool,
    /// When set, INSTALL/LOAD `cache_httpfs` and point it at this directory.
    pub cache_directory: Option<&'a Path>,
    /// Optional DuckDB out-of-core spill directory (`SET temp_directory`).
    pub temp_directory: Option<&'a Path>,
    /// Metadata catalog extension loaded on this session.
    pub catalog_driver: CatalogDriver,
}

impl<'a> DuckDbInitParams<'a> {
    pub fn session(threads: i64, memory_limit: &'a str) -> Self {
        Self {
            threads,
            memory_limit,
            ducklake_extension_path: None,
            enable_query_tuning: false,
            cache_directory: None,
            temp_directory: None,
            catalog_driver: CatalogDriver::Postgres,
        }
    }

    pub fn query(threads: i64, memory_limit: &'a str, cache_directory: Option<&'a Path>) -> Self {
        Self {
            threads,
            memory_limit,
            ducklake_extension_path: None,
            enable_query_tuning: true,
            cache_directory,
            temp_directory: None,
            catalog_driver: CatalogDriver::Postgres,
        }
    }

    pub fn with_catalog_driver(mut self, driver: CatalogDriver) -> Self {
        self.catalog_driver = driver;
        self
    }

    pub(crate) fn bundled_sqlite_extension_dir(&self) -> Option<PathBuf> {
        if self.catalog_driver != CatalogDriver::Sqlite {
            return None;
        }
        let dir = self.ducklake_extension_path?.parent()?.join("duckdb-core");
        dir.is_dir().then_some(dir)
    }
}

/// Render [`DUCKDB_INIT_SQL`] with `params` (no DuckDB I/O).
pub fn render_duckdb_init(params: &DuckDbInitParams<'_>) -> String {
    let cache_dir_sql = params.cache_directory.map(escape_sql_path);
    let temp_dir_sql = params.temp_directory.map(escape_sql_path);
    let core_extension_dir = params.bundled_sqlite_extension_dir();
    let bundled_sqlite = core_extension_dir.is_some();
    let sqlite = params.catalog_driver == CatalogDriver::Sqlite;
    let mut sql = DUCKDB_INIT_SQL.to_string();
    sql = render_section(&sql, "enable_query_tuning", params.enable_query_tuning);
    sql = render_section(&sql, "cache_directory", cache_dir_sql.is_some());
    sql = render_section(&sql, "temp_directory", temp_dir_sql.is_some());
    sql = render_section(
        &sql,
        "custom_ducklake",
        params.ducklake_extension_path.is_some(),
    );
    sql = render_section(
        &sql,
        "repository_ducklake",
        params.ducklake_extension_path.is_none(),
    );
    sql = render_section(
        &sql,
        "postgres_catalog",
        matches!(params.catalog_driver, CatalogDriver::Postgres),
    );
    sql = render_section(&sql, "bundled_sqlite", bundled_sqlite);
    sql = render_section(&sql, "repository_httpfs", !bundled_sqlite);
    sql = render_section(&sql, "repository_sqlite", sqlite && !bundled_sqlite);
    sql = sql.replace("{{threads}}", &params.threads.to_string());
    sql = sql.replace("{{memory_limit}}", params.memory_limit);
    if let Some(dir) = &cache_dir_sql {
        sql = sql.replace("{{cache_directory}}", dir);
    }
    if let Some(dir) = &temp_dir_sql {
        sql = sql.replace("{{temp_directory}}", dir);
    }
    if let Some(dir) = core_extension_dir.as_deref() {
        sql = sql.replace("{{core_extension_directory}}", &escape_sql_path(dir));
    }
    if let Some(path) = params.ducklake_extension_path {
        sql = sql.replace("{{ducklake_extension_path}}", &escape_sql_path(path));
    }
    sql
}

/// Execute the rendered init script on `conn` (single batch, fail-hard).
pub fn apply_duckdb_init(conn: &Connection, params: &DuckDbInitParams<'_>) -> Result<()> {
    let sql = render_duckdb_init(params);
    conn.execute_batch(&sql)
        .with_context(|| format!("DuckDB init SQL failed (threads={})", params.threads))?;
    Ok(())
}

fn escape_sql_path(path: &Path) -> String {
    path.to_string_lossy()
        .replace('\'', "''")
        .replace('\\', "\\\\")
}

fn render_section(template: &str, name: &str, enabled: bool) -> String {
    let start_tag = format!("{{{{#{name}}}}}");
    let end_tag = format!("{{{{/{name}}}}}");
    let mut out = String::with_capacity(template.len());
    let mut rest = template;
    while let Some(start) = rest.find(&start_tag) {
        out.push_str(&rest[..start]);
        let after_start = &rest[start + start_tag.len()..];
        let Some(end) = after_start.find(&end_tag) else {
            out.push_str(&rest[start..]);
            return out;
        };
        let body = &after_start[..end];
        if enabled {
            out.push_str(body);
        }
        rest = &after_start[end + end_tag.len()..];
    }
    out.push_str(rest);
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    #[test]
    fn render_includes_extensions_and_resources() {
        let sql = render_duckdb_init(&DuckDbInitParams::session(1, "512MB"));
        for ext in ["httpfs", "ducklake", "postgres"] {
            let install = sql.find(&format!("INSTALL {ext}")).expect("INSTALL");
            let load = sql.find(&format!("LOAD {ext}")).expect("LOAD");
            assert!(install < load, "{ext}");
        }
        assert!(sql.contains("SET threads = 1;"));
        assert!(sql.contains("SET memory_limit = '512MB';"));
        assert!(!sql.contains("unsafe_enable_version_guessing"));
        assert!(!sql.contains("INSTALL cache_httpfs"));
        assert!(!sql.contains("SET enable_object_cache"));
        assert!(!sql.contains("{{threads}}"));
        assert!(!sql.contains("{{#"));
        assert!(!sql.contains("{{/"));
        assert!(!sql.contains("{{cache_directory}}"));
    }

    #[test]
    fn render_query_tuning_and_cache_directory() {
        let dir = PathBuf::from("/tmp/thelake_cache");
        let sql = render_duckdb_init(&DuckDbInitParams::query(1, "512MB", Some(dir.as_path())));
        assert!(sql.contains("SET enable_object_cache = true;"));
        assert!(sql.contains("INSTALL cache_httpfs FROM community;"));
        assert!(sql.contains("SET cache_httpfs_cache_directory = '/tmp/thelake_cache';"));
        let quoted = PathBuf::from("/tmp/o'brian");
        let sql = render_duckdb_init(&DuckDbInitParams::query(1, "512MB", Some(quoted.as_path())));
        assert!(sql.contains("SET cache_httpfs_cache_directory = '/tmp/o''brian';"));
    }

    #[test]
    fn render_temp_directory_spill_setting() {
        let dir = PathBuf::from("/var/cache/thelake/duckdb_tmp");
        let mut params = DuckDbInitParams::query(1, "512MB", None);
        params.temp_directory = Some(dir.as_path());
        let sql = render_duckdb_init(&params);
        assert!(sql.contains("SET temp_directory = '/var/cache/thelake/duckdb_tmp';"));
        assert!(!sql.contains("{{temp_directory}}"));
    }

    #[test]
    fn cache_httpfs_init_sql_installs_before_loads() {
        let dir = PathBuf::from("/tmp/thelake_cache");
        let sql = render_duckdb_init(&DuckDbInitParams::query(1, "512MB", Some(dir.as_path())));
        let install = sql
            .find("INSTALL cache_httpfs")
            .expect("expected INSTALL cache_httpfs in duckdb_init.sql");
        let load = sql
            .find("LOAD cache_httpfs")
            .expect("expected LOAD cache_httpfs in duckdb_init.sql");
        assert!(
            install < load,
            "expected INSTALL cache_httpfs to appear before LOAD cache_httpfs"
        );
        assert!(
            sql.contains("SET cache_httpfs_type = 'on_disk';"),
            "cache_httpfs on-disk settings must ship in the single init script"
        );
        assert!(sql.contains("SET cache_httpfs_enable_glob_cache = true;"));
    }

    #[test]
    fn render_section_helper_ignores_disabled_blocks() {
        let t = "A{{#x}}B{{/x}}C";
        assert_eq!(render_section(t, "x", false), "AC");
        assert_eq!(render_section(t, "x", true), "ABC");
    }

    #[test]
    fn apply_session_init_on_live_connection() {
        let conn = Connection::open_in_memory().expect("duckdb");
        apply_duckdb_init(&conn, &DuckDbInitParams::session(1, "512MB")).expect("init");
        let threads: i64 = conn
            .query_row("SELECT current_setting('threads')", [], |row| row.get(0))
            .expect("threads");
        assert_eq!(threads, 1);
    }

    #[test]
    fn apply_query_tuning_on_live_connection() {
        let conn = Connection::open_in_memory().expect("duckdb");
        apply_duckdb_init(&conn, &DuckDbInitParams::query(1, "512MB", None)).expect("init");
        let object_cache: bool = conn
            .query_row("SELECT current_setting('enable_object_cache')", [], |row| {
                row.get(0)
            })
            .expect("object cache");
        assert!(object_cache);
    }

    #[test]
    fn apply_temp_directory_on_live_connection() {
        let dir = tempfile::tempdir().expect("tempdir");
        let conn = Connection::open_in_memory().expect("duckdb");
        let mut params = DuckDbInitParams::query(1, "512MB", None);
        params.temp_directory = Some(dir.path());
        apply_duckdb_init(&conn, &params).expect("init with temp_directory");
        let temp_dir: String = conn
            .query_row("SELECT current_setting('temp_directory')", [], |row| {
                row.get(0)
            })
            .expect("temp_directory");
        assert!(temp_dir.contains(&dir.path().to_string_lossy().to_string()));
    }

    #[test]
    fn native_sqlite_archive_loads_only_its_bundled_extensions() {
        let archive = tempfile::tempdir().expect("archive directory");
        let core = archive.path().join("duckdb-core");
        std::fs::create_dir(&core).expect("core extension directory");
        let ducklake = archive.path().join("ducklake.duckdb_extension");
        let mut params =
            DuckDbInitParams::session(1, "512MB").with_catalog_driver(CatalogDriver::Sqlite);
        params.ducklake_extension_path = Some(&ducklake);

        let sql = render_duckdb_init(&params);
        for extension in ["httpfs", "sqlite_scanner"] {
            assert!(sql.contains(&format!(
                "LOAD '{}/{}.duckdb_extension';",
                escape_sql_path(&core),
                extension
            )));
        }
        assert!(!sql.contains("INSTALL "));
        assert!(!sql.contains("unsafe_enable_version_guessing"));
    }

    #[test]
    fn sqlite_catalog_driver_omits_postgres_and_loads_sqlite() {
        let sql = render_duckdb_init(
            &DuckDbInitParams::session(1, "512MB").with_catalog_driver(CatalogDriver::Sqlite),
        );
        assert!(!sql.contains("postgres"));
        assert!(sql.contains("INSTALL sqlite;"));
        assert!(sql.contains("LOAD sqlite;"));
    }

    #[test]
    fn apply_sqlite_catalog_init_on_live_connection() {
        let conn = Connection::open_in_memory().expect("duckdb");
        apply_duckdb_init(
            &conn,
            &DuckDbInitParams::session(1, "512MB").with_catalog_driver(CatalogDriver::Sqlite),
        )
        .expect("sqlite init");
    }
}
