use anyhow::{anyhow, Result};
use duckdb::Connection;
use once_cell::sync::Lazy;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime};

use crate::config::Config;
pub(crate) use crate::storage::ducklake::cache_httpfs_disabled_by_env;

#[derive(Clone)]
pub(crate) struct CacheSettings {
    pub(crate) cache_dir: Option<PathBuf>,
}

impl CacheSettings {
    pub(crate) fn new(config: &Config) -> Self {
        Self {
            cache_dir: config.query.cache_dir.as_ref().map(PathBuf::from),
        }
    }

    /// Wrap S3/httpfs with cache_httpfs after the extension was loaded by duckdb_init.sql.
    pub(crate) fn wrap_filesystems(&self, conn: &Connection) -> Result<()> {
        let Some(cache_dir) = self.cache_dir.as_ref() else {
            return Ok(());
        };
        if cache_httpfs_disabled_by_env() {
            return Ok(());
        }
        ensure_disk_cache_reaper(cache_dir);
        for name in ["s3", "httpfs"] {
            match wrap_one(conn, name)? {
                WrapAttempt::Wrapped | WrapAttempt::NotReady => {}
                WrapAttempt::Unsupported => {
                    return Err(anyhow!(
                        "cache_httpfs wrap function not available in this DuckDB build"
                    ));
                }
            }
        }
        enable_cache_profile_if_requested(conn)?;
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WrapAttempt {
    Wrapped,
    NotReady,
    Unsupported,
}

/// One wrap attempt for `s3` or `httpfs`. Callers decide hard-fail vs soft-disable.
pub(crate) fn wrap_one(conn: &Connection, filesystem: &str) -> Result<WrapAttempt> {
    match conn.execute(
        &format!("SELECT cache_httpfs_wrap_cache_filesystem('{filesystem}');"),
        [],
    ) {
        Ok(_) => Ok(WrapAttempt::Wrapped),
        Err(err) => {
            let message = err.to_string();
            if message.contains("already wrapped") {
                Ok(WrapAttempt::Wrapped)
            } else if message.contains("hasn't been registered yet") {
                Ok(WrapAttempt::NotReady)
            } else if message.contains("does not exist")
                || (message.contains("Catalog Error")
                    && message.contains("cache_httpfs_wrap_cache_filesystem"))
            {
                Ok(WrapAttempt::Unsupported)
            } else {
                Err(anyhow!(
                    "Failed to wrap {filesystem} filesystem with cache_httpfs: {err}. \
                     Unexpected error - ensure DuckDB 1.4.3+ with cache_httpfs support."
                ))
            }
        }
    }
}

fn enable_cache_profile_if_requested(conn: &Connection) -> Result<()> {
    if std::env::var("PERF_CACHE_PROFILE").ok().as_deref() != Some("1") {
        return Ok(());
    }
    let first = !CACHE_PROFILE_INIT.swap(true, Ordering::Relaxed);
    if first {
        conn.execute("SET cache_httpfs_profile_type = 'temp';", [])?;
        conn.execute("SELECT cache_httpfs_clear_profile();", [])?;
    }
    Ok(())
}

static CACHE_PROFILE_INIT: Lazy<AtomicBool> = Lazy::new(|| AtomicBool::new(false));
static CACHE_REAPER_STARTED: Lazy<AtomicBool> = Lazy::new(|| AtomicBool::new(false));

const MAX_DISK_CACHE_BYTES: u64 = 3 * 1024 * 1024 * 1024;
const TARGET_DISK_CACHE_BYTES: u64 = 2 * 1024 * 1024 * 1024 + 512 * 1024 * 1024;
const DISK_CACHE_REAP_INTERVAL: Duration = Duration::from_secs(15);
const DISK_CACHE_MIN_EVICT_AGE: Duration = Duration::from_secs(10);

/// `cache_httpfs` checks host-node free disk rather than container `emptyDir` quotas.
/// Reap oldest cache blocks when `duckdb_http_cache` exceeds 3 GiB so pods stay under 8 GiB.
fn ensure_disk_cache_reaper(base_cache_dir: &Path) {
    let http_cache_dir = base_cache_dir.join("duckdb_http_cache");
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        return;
    };
    if CACHE_REAPER_STARTED.swap(true, Ordering::Relaxed) {
        return;
    }
    handle.spawn(async move {
        let mut interval = tokio::time::interval(DISK_CACHE_REAP_INTERVAL);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            let dir = http_cache_dir.clone();
            let _ = tokio::task::spawn_blocking(move || {
                evict_oldest_cache_files(
                    &dir,
                    MAX_DISK_CACHE_BYTES,
                    TARGET_DISK_CACHE_BYTES,
                    DISK_CACHE_MIN_EVICT_AGE,
                )
            })
            .await;
        }
    });
}

fn collect_files_recursive(
    dir: &Path,
    total_bytes: &mut u64,
    files: &mut Vec<(PathBuf, u64, SystemTime)>,
) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        if meta.is_dir() {
            collect_files_recursive(&path, total_bytes, files);
            continue;
        }
        if !meta.is_file() {
            continue;
        }
        let len = meta.len();
        *total_bytes = total_bytes.saturating_add(len);
        let modified = meta.modified().unwrap_or(SystemTime::UNIX_EPOCH);
        files.push((path, len, modified));
    }
}

fn evict_oldest_cache_files(
    dir: &Path,
    max_bytes: u64,
    target_bytes: u64,
    min_age: Duration,
) -> usize {
    let now = SystemTime::now();
    let mut total_bytes: u64 = 0;
    let mut files: Vec<(PathBuf, u64, SystemTime)> = Vec::new();
    collect_files_recursive(dir, &mut total_bytes, &mut files);
    if total_bytes <= max_bytes {
        return 0;
    }
    files.sort_by_key(|(_, _, modified)| *modified);
    let mut evicted = 0usize;
    for (path, len, modified) in files {
        if total_bytes <= target_bytes {
            break;
        }
        if now.duration_since(modified).unwrap_or_default() < min_age {
            continue;
        }
        if std::fs::remove_file(&path).is_ok() {
            total_bytes = total_bytes.saturating_sub(len);
            evicted += 1;
        }
    }
    if evicted > 0 {
        tracing::info!(
            evicted_files = evicted,
            remaining_bytes = total_bytes,
            "reaped duckdb_http_cache to stay under disk limit"
        );
    }
    evicted
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn evict_oldest_cache_files_caps_directory_size() {
        let dir = tempfile::tempdir().unwrap();
        let nested = dir.path().join("nested");
        std::fs::create_dir_all(&nested).unwrap();
        let old1 = nested.join("old1.bin");
        let old2 = dir.path().join("old2.bin");
        std::fs::write(&old1, vec![b'a'; 600]).unwrap();
        std::fs::write(&old2, vec![b'b'; 600]).unwrap();
        let evicted = evict_oldest_cache_files(dir.path(), 1000, 700, Duration::ZERO);
        assert_eq!(evicted, 1);
    }
}
