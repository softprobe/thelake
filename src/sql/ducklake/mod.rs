//! DuckLake catalog attachment & lock SQL templates.

pub(crate) fn attach_lock_acquire_sql(
    alias: &str,
    escaped_target: &str,
    escaped_remote_lock: &str,
) -> String {
    include_str!("lock_acquire.sql")
        .replace("{{alias}}", alias)
        .replace("{{target}}", escaped_target)
        .replace("{{remote_lock}}", escaped_remote_lock)
}

pub(crate) fn attach_lock_commit_sql(alias: &str) -> String {
    include_str!("lock_commit.sql").replace("{{alias}}", alias)
}

pub(crate) fn detach_sql(alias: &str, if_exists: bool) -> String {
    let clause = if if_exists { "IF EXISTS " } else { "" };
    include_str!("release_alias.sql")
        .replace("{{if_exists}}", clause)
        .replace("{{alias}}", alias)
}
