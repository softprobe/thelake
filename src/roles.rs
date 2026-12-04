use std::collections::BTreeSet;
use std::fmt;

/// Individual execution roles supported by `thelake` / `softprobe_runtime`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ThelakeRole {
    Ingest,
    Query,
    Admin,
    SessionSummary,
    Maintenance,
}

impl ThelakeRole {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ingest => "ingest",
            Self::Query => "query",
            Self::Admin => "admin",
            Self::SessionSummary => "session-summary",
            Self::Maintenance => "maintenance",
        }
    }
}

/// Composable set of runtime roles enabled for a `thelake` process.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThelakeRoleSet {
    roles: BTreeSet<ThelakeRole>,
}

impl Default for ThelakeRoleSet {
    fn default() -> Self {
        Self::all()
    }
}

impl ThelakeRoleSet {
    pub fn empty() -> Self {
        Self {
            roles: BTreeSet::new(),
        }
    }

    pub fn all() -> Self {
        let mut roles = BTreeSet::new();
        roles.insert(ThelakeRole::Ingest);
        roles.insert(ThelakeRole::Query);
        roles.insert(ThelakeRole::Admin);
        roles.insert(ThelakeRole::SessionSummary);
        roles.insert(ThelakeRole::Maintenance);
        Self { roles }
    }

    pub fn insert(&mut self, role: ThelakeRole) {
        self.roles.insert(role);
    }

    pub fn parse(raw: &str) -> anyhow::Result<Self> {
        let mut set = Self::empty();
        for token in raw.split(',') {
            let trimmed = token.trim().to_ascii_lowercase();
            if trimmed.is_empty() {
                continue;
            }
            match trimmed.as_str() {
                "all" => return Ok(Self::all()),
                "api" => {
                    set.insert(ThelakeRole::Ingest);
                    set.insert(ThelakeRole::Query);
                    set.insert(ThelakeRole::Admin);
                }
                "worker" | "workers" => {
                    set.insert(ThelakeRole::SessionSummary);
                    set.insert(ThelakeRole::Maintenance);
                }
                "ingest" => set.insert(ThelakeRole::Ingest),
                "query" => set.insert(ThelakeRole::Query),
                "admin" => set.insert(ThelakeRole::Admin),
                "session-summary" | "session_summary" => set.insert(ThelakeRole::SessionSummary),
                "maintenance" => set.insert(ThelakeRole::Maintenance),
                other => {
                    anyhow::bail!(
                        "unknown thelake role '{other}' (expected one of: all, api, worker, ingest, query, admin, session-summary, maintenance)"
                    );
                }
            }
        }
        if set.is_empty() {
            anyhow::bail!("thelake roles cannot be empty");
        }
        Ok(set)
    }

    pub fn is_empty(&self) -> bool {
        self.roles.is_empty()
    }

    pub fn has(&self, role: ThelakeRole) -> bool {
        self.roles.contains(&role)
    }

    pub fn has_ingest(&self) -> bool {
        self.has(ThelakeRole::Ingest)
    }

    pub fn has_query(&self) -> bool {
        self.has(ThelakeRole::Query)
    }

    pub fn has_admin(&self) -> bool {
        self.has(ThelakeRole::Admin)
    }

    pub fn has_session_summary(&self) -> bool {
        self.has(ThelakeRole::SessionSummary)
    }

    pub fn has_maintenance(&self) -> bool {
        self.has(ThelakeRole::Maintenance)
    }
}

impl fmt::Display for ThelakeRoleSet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names: Vec<&str> = self.roles.iter().map(|r| r.as_str()).collect();
        f.write_str(&names.join(","))
    }
}

#[cfg(test)]
mod tests {
    use super::{ThelakeRole, ThelakeRoleSet};

    #[test]
    fn parse_supports_single_presets_and_comma_lists() {
        let all = ThelakeRoleSet::parse("all").expect("all");
        assert!(
            all.has_ingest()
                && all.has_query()
                && all.has_admin()
                && all.has_session_summary()
                && all.has_maintenance()
        );

        let api = ThelakeRoleSet::parse("api").expect("api");
        assert!(api.has_ingest() && api.has_query() && api.has_admin());
        assert!(!api.has_session_summary() && !api.has_maintenance());

        let worker = ThelakeRoleSet::parse("worker").expect("worker");
        assert!(!worker.has_ingest() && !worker.has_query());
        assert!(worker.has_session_summary() && worker.has_maintenance());

        let custom = ThelakeRoleSet::parse("ingest, session_summary").expect("custom");
        assert!(custom.has(ThelakeRole::Ingest));
        assert!(custom.has(ThelakeRole::SessionSummary));
        assert!(!custom.has(ThelakeRole::Query));
        assert!(!custom.has(ThelakeRole::Maintenance));
    }

    #[test]
    fn parse_rejects_empty_and_unknown_roles() {
        assert!(ThelakeRoleSet::parse("").is_err());
        assert!(ThelakeRoleSet::parse("  , ").is_err());
        assert!(ThelakeRoleSet::parse("ingest,bogus").is_err());
    }
}
