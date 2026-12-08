//! Strict read-only SQL enforcement for `/v1/query/sql`.
//!
//! Two defense-in-depth layers:
//! 1. [`validate_read_only_sql`]: pure Rust DuckDB-aware lexical and structural
//!    validation that strips line and nested block comments, respects standard,
//!    escape (`E'...'`), and dollar-quoted (`$tag$...$tag$`, including UTF-8
//!    tags) string literals as well as double-quoted (`"..."`) and backtick
//!    (`` `...` ``) identifiers (including `$` and UTF-8 bytes in identifier
//!    continuations), rejects multi-statement smuggling, enforces a strict
//!    read-only leading statement allowlist, rejects write keywords, catalog
//!    metadata leaks, system views, replacement scans, and dangerous functions
//!    (both unquoted and quoted), and recursively validates `EXPLAIN` inner
//!    statements.
//! 2. [`verify_read_only_with_duckdb`]: invokes DuckDB's built-in C++ parser
//!    via `json_serialize_sql(?)` right before query preparation and recursively
//!    walks the entire JSON AST (with an explicit depth ceiling) to guarantee a
//!    single pure `SELECT`-family AST with zero forbidden functions, built-in
//!    system views, replacement scans, or metadata catalog references. DuckDB
//!    engine/poison/interrupt errors are returned untouched so slot recovery and
//!    cancellation handling remain intact.

use crate::sql::bounds::execute_gate::EXPLAIN_KEYWORD;
use crate::sql::bounds::lex::{
    is_escape_string_start, is_sql_ident_continue, is_sql_ident_start, match_dollar_quote_tag,
};
use crate::sql::trusted::FORBIDDEN_WRITE_KEYWORDS;
use anyhow::Result;
use std::fmt;

const SERIALIZE_SQL: &str = include_str!("serialize_sql.sql");
const MAX_AST_DEPTH: usize = 128;

/// Additional non-read keywords not already in [`FORBIDDEN_WRITE_KEYWORDS`].
const EXTRA_FORBIDDEN_WRITE_KEYWORDS: &[&str] = &[
    "RESET",
    "CHECKPOINT",
    "BEGIN",
    "COMMIT",
    "ROLLBACK",
    "SAVEPOINT",
    "PREPARE",
    "DEALLOCATE",
    "GRANT",
    "REVOKE",
];

/// Case-insensitive function name prefixes blocked for read-only `/v1/query/sql`
/// (dynamic SQL/AST execution, external DB bridges, file/network I/O, SSRF,
/// session-state mutators, external resources, catalog/extension/pragma hooks).
const FORBIDDEN_FUNCTION_PREFIXES: &[&str] = &[
    "POSTGRES_",
    "DUCKLAKE_",
    "SQLITE_",
    "MYSQL_",
    "READ_",
    "PARQUET_",
    "PRAGMA_",
    "CACHE_HTTPFS_",
    "ICEBERG_",
    "DELTA_",
    "EXCEL_",
    "SPATIAL_",
    "ENABLE_",
    "DISABLE_",
    "JSON_EXECUTE_",
    "JSON_SERIALIZE_",
    "JSON_DESERIALIZE_",
    "REGISTER_EXTERNAL_RESOURCE",
    "CREATE_EXTERNAL_RESOURCE",
    "DESTROY_EXTERNAL_RESOURCE",
    "DEREGISTER_EXTERNAL_RESOURCE",
];

/// Exact case-insensitive function names blocked for read-only `/v1/query/sql`
/// (dynamic SQL, process env/secret/log/memory/session disclosure, unsafe
/// pointer scans, globbing, mutating/sequence/checkpoint procedures).
const FORBIDDEN_FUNCTION_NAMES: &[&str] = &[
    "QUERY",
    "QUERY_TABLE",
    "DUCKDB_TABLE_SAMPLE",
    "TRUNCATE_DUCKDB_LOGS",
    "WRITE_LOG",
    "CHECKPOINT",
    "FORCE_CHECKPOINT",
    "GETENV",
    "GETVARIABLE",
    "DUCKDB_LOGS",
    "DUCKDB_LOGS_PARSED",
    "DUCKDB_VARIABLES",
    "DUCKDB_EXTERNAL_FILE_CACHE",
    "DUCKDB_TEMPORARY_FILES",
    "DUCKDB_PREPARED_STATEMENTS",
    "DUCKDB_EXTERNAL_RESOURCES",
    "DUCKDB_EXTERNAL_RESOURCE_TYPES",
    "DUCKDB_LOG_CONTEXTS",
    "DUCKDB_PROFILING_SETTINGS",
    "SLEEP_MS",
    "PG_SLEEP",
    "SHELL_HISTORY",
    "ARROW_SCAN",
    "ARROW_SCAN_DUMB",
    "ADD_PARQUET_KEY",
    "DATABASE_LIST",
    "SHOW_DATABASES",
    "GLOB",
    "SNIFF_CSV",
    "DUCKDB_SECRETS",
    "WHICH_SECRET",
    "DUCKDB_DATABASES",
    "CURRENT_SETTING",
    "DUCKDB_SETTINGS",
    "SET_OPTION",
    "SETVAL",
    "NEXTVAL",
    "COPY_DATABASE",
    "EXPORT_DATABASE",
    "IMPORT_DATABASE",
    "ST_READ",
    "ST_READOSM",
    "ST_READSHP",
];

/// Built-in DuckDB / PG / SQLite system views that resolve as bare `BASE_TABLE`
/// references without parentheses or schema qualifiers.
const FORBIDDEN_SYSTEM_TABLE_PREFIXES: &[&str] =
    &["PG_", "SQLITE_", "PRAGMA_", "__DUCKLAKE_METADATA"];

const FORBIDDEN_SYSTEM_TABLE_NAMES: &[&str] = &[
    "DUCKDB_DATABASES",
    "DUCKDB_SECRETS",
    "DUCKDB_SETTINGS",
    "DUCKDB_LOGS",
    "DUCKDB_LOGS_PARSED",
    "DUCKDB_VARIABLES",
    "DUCKDB_EXTERNAL_FILE_CACHE",
    "DUCKDB_TEMPORARY_FILES",
    "DUCKDB_PREPARED_STATEMENTS",
    "DUCKDB_EXTERNAL_RESOURCES",
    "DUCKDB_EXTERNAL_RESOURCE_TYPES",
    "DUCKDB_LOG_CONTEXTS",
    "DUCKDB_PROFILING_SETTINGS",
    "DATABASE_LIST",
    "SHOW_DATABASES",
    "SHELL_HISTORY",
];

/// File extensions that trigger DuckDB replacement scans when referenced as a
/// table name (including under `SHOW`/`TABLE`/`DESCRIBE`/`SUMMARIZE`, or via
/// dotted identifiers like `"path/to/package".json` or `package.json`).
const FORBIDDEN_FILE_EXTENSIONS: &[&str] = &[
    ".parquet", ".pq", ".parq", ".csv", ".tsv", ".tbl", ".json", ".jsonl", ".ndjson", ".txt",
    ".db", ".duckdb", ".sqlite", ".sqlite3", ".xlsx", ".xls", ".arrow", ".ipc", ".avro", ".orc",
    ".xml", ".gz", ".bz2", ".xz", ".lz4", ".br", ".snappy", ".zst", ".zip", ".log", ".yaml",
    ".yml", ".toml", ".ini", ".conf", ".env",
];

/// SQL scalar functions that legitimately accept `FROM <string-literal>` syntax
/// (e.g. `TRIM('x' FROM 'xyz')`, `SUBSTRING('abc' FROM 'b.*')`, `EXTRACT(...)`).
const SCALAR_FROM_FUNCTIONS: &[&str] = &[
    "EXTRACT",
    "TRIM",
    "BTRIM",
    "LTRIM",
    "RTRIM",
    "SUBSTRING",
    "SUBSTR",
    "OVERLAY",
];

const ALLOWED_DUCKDB_AST_NODES: &[&str] = &[
    "SELECT_NODE",
    "SET_OPERATION_NODE",
    "CTE_NODE",
    "RECURSIVE_CTE_NODE",
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadOnlySqlError {
    Empty,
    MultipleStatements,
    Forbidden(String),
}

impl fmt::Display for ReadOnlySqlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => write!(f, "SQL query cannot be empty"),
            Self::MultipleStatements => {
                write!(
                    f,
                    "Read-only SQL endpoint only allows a single SQL statement"
                )
            }
            Self::Forbidden(reason) => {
                write!(f, "Read-only SQL endpoint forbids {reason}")
            }
        }
    }
}

impl std::error::Error for ReadOnlySqlError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidatedReadOnlySql {
    statement_for_parser_check: String,
}

impl ValidatedReadOnlySql {
    /// Single statement slice suitable for DuckDB's `json_serialize_sql` check
    /// (with any leading `EXPLAIN [ANALYZE] [(...)]` prefix stripped).
    pub fn statement_for_parser_check(&self) -> &str {
        &self.statement_for_parser_check
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum TokenKind {
    Word(String),
    QuotedIdent(String),
    StringLiteral,
    Semicolon,
    LParen,
    RParen,
    LBracket,
    RBracket,
    LBrace,
    RBrace,
    Dot,
    Comma,
    Other,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Token {
    kind: TokenKind,
    start: usize,
    end: usize,
}

fn is_forbidden_write_keyword(upper: &str) -> bool {
    FORBIDDEN_WRITE_KEYWORDS.contains(&upper) || EXTRA_FORBIDDEN_WRITE_KEYWORDS.contains(&upper)
}

fn is_forbidden_function_name(name: &str) -> bool {
    let upper = name.trim().to_ascii_uppercase();
    if upper.is_empty() {
        return false;
    }
    FORBIDDEN_FUNCTION_NAMES.contains(&upper.as_str())
        || FORBIDDEN_FUNCTION_PREFIXES
            .iter()
            .any(|prefix| upper.starts_with(prefix))
}

fn is_forbidden_system_table(name: &str) -> bool {
    let upper = name.trim().to_ascii_uppercase();
    if upper.is_empty() {
        return false;
    }
    FORBIDDEN_SYSTEM_TABLE_NAMES.contains(&upper.as_str())
        || FORBIDDEN_SYSTEM_TABLE_PREFIXES
            .iter()
            .any(|prefix| upper.starts_with(prefix))
}

fn is_forbidden_catalog_or_schema(name: &str) -> bool {
    let lower = name.trim().to_ascii_lowercase();
    if lower.is_empty() {
        return false;
    }
    lower.starts_with("__ducklake_metadata")
        || matches!(lower.as_str(), "pg_catalog" | "system" | "temp")
}

fn looks_like_file_or_uri(name: &str) -> bool {
    let trimmed = name.trim();
    if trimmed.is_empty() {
        return false;
    }
    if trimmed.contains('/')
        || trimmed.contains('\\')
        || trimmed.contains("://")
        || trimmed.contains('*')
        || trimmed.contains('?')
        || trimmed.starts_with('.')
        || trimmed.starts_with('~')
    {
        return true;
    }
    let lower = trimmed.to_ascii_lowercase();
    FORBIDDEN_FILE_EXTENSIONS
        .iter()
        .any(|ext| lower.ends_with(ext))
}

fn is_allowed_leading_keyword(upper: &str) -> bool {
    matches!(
        upper,
        "SELECT"
            | "WITH"
            | "VALUES"
            | "TABLE"
            | "FROM"
            | "SHOW"
            | "DESCRIBE"
            | "DESC"
            | "SUMMARIZE"
    )
}

fn is_allowed_parenthesized_leading_keyword(upper: &str) -> bool {
    matches!(upper, "SELECT" | "WITH" | "VALUES" | "TABLE" | "FROM")
}

fn starts_with_parenthesized_query(tokens: &[Token]) -> bool {
    if !matches!(tokens.first().map(|t| &t.kind), Some(TokenKind::LParen)) {
        return false;
    }
    let Some(first_inner) = tokens
        .iter()
        .find(|tok| !matches!(tok.kind, TokenKind::LParen))
    else {
        return false;
    };
    matches!(
        &first_inner.kind,
        TokenKind::Word(word) if is_allowed_parenthesized_leading_keyword(&word.to_ascii_uppercase())
    )
}

fn token_ident_text(kind: &TokenKind) -> Option<&str> {
    match kind {
        TokenKind::Word(w) | TokenKind::QuotedIdent(w) => Some(w.as_str()),
        _ => None,
    }
}

fn is_table_position_predecessor(tokens: &[Token], idx: usize) -> bool {
    let mut prev_idx = idx;
    while prev_idx > 0 {
        prev_idx -= 1;
        match &tokens[prev_idx].kind {
            TokenKind::LParen => continue,
            TokenKind::Dot | TokenKind::Comma => return true,
            TokenKind::Word(w) => {
                return matches!(
                    w.to_ascii_uppercase().as_str(),
                    "FROM" | "JOIN" | "TABLE" | "SHOW" | "DESCRIBE" | "DESC" | "SUMMARIZE"
                );
            }
            _ => return false,
        }
    }
    false
}

/// Advance past any leading `(` tokens and optional `ONLY` keyword before a
/// relation name or string literal (e.g. `FROM ONLY package.json`,
/// `TABLE ONLY "path/package".json`, `FROM ('Makefile')`).
fn skip_relation_prefix(tokens: &[Token], mut idx: usize) -> usize {
    loop {
        match tokens.get(idx).map(|t| &t.kind) {
            Some(TokenKind::LParen) => idx += 1,
            Some(TokenKind::Word(w)) if w.eq_ignore_ascii_case("ONLY") => idx += 1,
            _ => return idx,
        }
    }
}

/// True when the first non-`(` / non-`ONLY` token after `idx` is a SQL string literal.
fn followed_by_string_literal_ignoring_parens(tokens: &[Token], idx: usize) -> bool {
    matches!(
        tokens
            .get(skip_relation_prefix(tokens, idx + 1))
            .map(|t| &t.kind),
        Some(TokenKind::StringLiteral)
    )
}

/// Scan an identifier or dotted identifier chain (`ident (. ident)*`) starting
/// at `start_idx` (ignoring leading `(` and optional `ONLY`) and reject if any
/// segment or the `.`-joined chain looks like a file path, URI, or
/// replacement-scan extension.
fn check_table_ident_chain(
    tokens: &[Token],
    start_idx: usize,
) -> std::result::Result<(), ReadOnlySqlError> {
    let mut cur = skip_relation_prefix(tokens, start_idx);
    let mut segments: Vec<&str> = Vec::new();
    while let Some(text) = tokens.get(cur).and_then(|t| token_ident_text(&t.kind)) {
        if looks_like_file_or_uri(text) {
            return Err(ReadOnlySqlError::Forbidden(format!(
                "file/URI replacement scan `{text}`"
            )));
        }
        segments.push(text);
        if matches!(tokens.get(cur + 1).map(|t| &t.kind), Some(TokenKind::Dot)) {
            cur += 2;
        } else {
            break;
        }
    }
    if segments.len() >= 2 {
        let joined = segments.join(".");
        if looks_like_file_or_uri(&joined) {
            return Err(ReadOnlySqlError::Forbidden(format!(
                "file/URI replacement scan `{joined}`"
            )));
        }
    }
    Ok(())
}

/// Reject DuckDB file/URI replacement-scan string literals and dotted/quoted
/// file-path identifier chains in relation positions (`TABLE`, `SHOW`,
/// `DESCRIBE`, `DESC`, `SUMMARIZE`, `JOIN`, `PIVOT`/`UNPIVOT`, comma-joins
/// inside `FROM`, and `FROM` outside scalar `FROM`-bearing functions like
/// `TRIM`/`SUBSTRING`/`EXTRACT`/`OVERLAY`).
fn check_replacement_scan_tokens(tokens: &[Token]) -> std::result::Result<(), ReadOnlySqlError> {
    // Per-nesting-depth state (`(...)`, `[...]`, `{...}`):
    // `(inside_scalar_from_fn, inside_from_clause)`.
    let mut scope_stack: Vec<(bool, bool)> = vec![(false, false)];
    for (idx, token) in tokens.iter().enumerate() {
        let prev_kind = idx.checked_sub(1).map(|p| &tokens[p].kind);
        match &token.kind {
            TokenKind::LParen => {
                let is_scalar_from_fn = prev_kind.and_then(token_ident_text).is_some_and(|name| {
                    SCALAR_FROM_FUNCTIONS.contains(&name.to_ascii_uppercase().as_str())
                });
                scope_stack.push((is_scalar_from_fn, false));
            }
            TokenKind::LBracket | TokenKind::LBrace => {
                scope_stack.push((false, false));
            }
            TokenKind::RParen | TokenKind::RBracket | TokenKind::RBrace => {
                if scope_stack.len() > 1 {
                    scope_stack.pop();
                }
            }
            TokenKind::Comma => {
                if scope_stack.last().is_some_and(|&(_, in_from)| in_from) {
                    if followed_by_string_literal_ignoring_parens(tokens, idx) {
                        return Err(ReadOnlySqlError::Forbidden(
                            "file/URI replacement scan".to_string(),
                        ));
                    }
                    check_table_ident_chain(tokens, idx + 1)?;
                }
            }
            TokenKind::Word(word) if !matches!(prev_kind, Some(TokenKind::Dot)) => {
                let upper = word.to_ascii_uppercase();
                if matches!(
                    upper.as_str(),
                    "TABLE" | "SHOW" | "DESCRIBE" | "DESC" | "SUMMARIZE" | "JOIN"
                ) {
                    if followed_by_string_literal_ignoring_parens(tokens, idx) {
                        return Err(ReadOnlySqlError::Forbidden(
                            "file/URI replacement scan".to_string(),
                        ));
                    }
                    check_table_ident_chain(tokens, idx + 1)?;
                    if upper == "JOIN" {
                        scope_stack.last_mut().expect("root scope").1 = true;
                    }
                } else if upper == "FROM" {
                    if scope_stack
                        .last()
                        .is_some_and(|&(is_scalar_from, _)| !is_scalar_from)
                    {
                        if followed_by_string_literal_ignoring_parens(tokens, idx) {
                            return Err(ReadOnlySqlError::Forbidden(
                                "file/URI replacement scan".to_string(),
                            ));
                        }
                        check_table_ident_chain(tokens, idx + 1)?;
                        scope_stack.last_mut().expect("root scope").1 = true;
                    }
                } else if matches!(upper.as_str(), "PIVOT" | "UNPIVOT") {
                    if followed_by_string_literal_ignoring_parens(tokens, idx) {
                        return Err(ReadOnlySqlError::Forbidden(
                            "file/URI replacement scan".to_string(),
                        ));
                    }
                    check_table_ident_chain(tokens, idx + 1)?;
                } else if matches!(
                    upper.as_str(),
                    "WHERE"
                        | "GROUP"
                        | "HAVING"
                        | "ORDER"
                        | "LIMIT"
                        | "OFFSET"
                        | "QUALIFY"
                        | "WINDOW"
                        | "UNION"
                        | "INTERSECT"
                        | "EXCEPT"
                        | "SELECT"
                        | "RETURNING"
                        | "FETCH"
                        | "FOR"
                ) {
                    scope_stack.last_mut().expect("root scope").1 = false;
                }
            }
            _ => {}
        }
    }
    Ok(())
}

fn scan_quoted_ident(
    sql: &str,
    start: usize,
    quote: u8,
) -> std::result::Result<(Token, usize), ReadOnlySqlError> {
    let bytes = sql.as_bytes();
    let mut i = start + 1;
    let mut unquoted = String::new();
    let mut closed = false;
    while i < bytes.len() {
        if bytes[i] == quote {
            if bytes.get(i + 1) == Some(&quote) {
                unquoted.push(quote as char);
                i += 2;
                continue;
            }
            i += 1;
            closed = true;
            break;
        }
        let next_ch = sql[i..].chars().next().expect("valid utf-8");
        unquoted.push(next_ch);
        i += next_ch.len_utf8();
    }
    if !closed {
        return Err(ReadOnlySqlError::Forbidden(
            "unterminated quoted identifier".to_string(),
        ));
    }
    Ok((
        Token {
            kind: TokenKind::QuotedIdent(unquoted),
            start,
            end: i,
        },
        i,
    ))
}

fn tokenize_sql(sql: &str) -> std::result::Result<Vec<Token>, ReadOnlySqlError> {
    let bytes = sql.as_bytes();
    let mut tokens = Vec::new();
    let mut i = 0usize;

    while i < bytes.len() {
        let ch = sql[i..].chars().next().expect("valid utf-8 boundary");
        if ch.is_whitespace() {
            i += ch.len_utf8();
            continue;
        }

        // Line comment: `-- ... \n`
        if bytes[i] == b'-' && bytes.get(i + 1) == Some(&b'-') {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }

        // Block comment: `/* ... */` with DuckDB/PostgreSQL nesting support.
        if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
            let mut depth = 1usize;
            i += 2;
            while i < bytes.len() && depth > 0 {
                if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
                    depth += 1;
                    i += 2;
                } else if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            if depth > 0 {
                return Err(ReadOnlySqlError::Forbidden(
                    "unterminated block comment".to_string(),
                ));
            }
            continue;
        }

        // Escape string literal: `E'...'` or `e'...'` (backslash + doubled-quote escapes).
        if is_escape_string_start(bytes, i) {
            let start = i;
            i += 2;
            let mut closed = false;
            while i < bytes.len() {
                if bytes[i] == b'\\' {
                    i += 1;
                    if i < bytes.len() {
                        let escaped = sql[i..].chars().next().expect("valid utf-8");
                        i += escaped.len_utf8();
                    }
                    continue;
                }
                if bytes[i] == b'\'' {
                    if bytes.get(i + 1) == Some(&b'\'') {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    closed = true;
                    break;
                }
                i += 1;
            }
            if !closed {
                return Err(ReadOnlySqlError::Forbidden(
                    "unterminated escape string literal".to_string(),
                ));
            }
            tokens.push(Token {
                kind: TokenKind::StringLiteral,
                start,
                end: i,
            });
            continue;
        }

        // Standard SQL single-quoted string literal (`''` escapes `'`; `\` is literal).
        if bytes[i] == b'\'' {
            let start = i;
            i += 1;
            let mut closed = false;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    if bytes.get(i + 1) == Some(&b'\'') {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    closed = true;
                    break;
                }
                i += 1;
            }
            if !closed {
                return Err(ReadOnlySqlError::Forbidden(
                    "unterminated string literal".to_string(),
                ));
            }
            tokens.push(Token {
                kind: TokenKind::StringLiteral,
                start,
                end: i,
            });
            continue;
        }

        // Dollar-quoted string literal (`$$...$$` or `$tag$...$tag$`, including UTF-8 tags).
        if bytes[i] == b'$' {
            if let Some(tag) = match_dollar_quote_tag(sql, i) {
                let start = i;
                let body_start = i + tag.len();
                let Some(rel_end) = sql[body_start..].find(tag) else {
                    return Err(ReadOnlySqlError::Forbidden(
                        "unterminated dollar-quoted string".to_string(),
                    ));
                };
                i = body_start + rel_end + tag.len();
                tokens.push(Token {
                    kind: TokenKind::StringLiteral,
                    start,
                    end: i,
                });
                continue;
            }
        }

        // Double-quoted (`"..."`) or DuckDB backtick (`` `...` ``) identifier.
        if bytes[i] == b'"' || bytes[i] == b'`' {
            let (tok, next_i) = scan_quoted_ident(sql, i, bytes[i])?;
            tokens.push(tok);
            i = next_i;
            continue;
        }

        // Unquoted word (keyword or identifier; `$` and UTF-8 >= 0x80 are valid in PG/DuckDB).
        if is_sql_ident_start(bytes[i]) {
            let start = i;
            i += 1;
            while i < bytes.len() && is_sql_ident_continue(bytes[i]) {
                i += 1;
            }
            tokens.push(Token {
                kind: TokenKind::Word(sql[start..i].to_string()),
                start,
                end: i,
            });
            continue;
        }

        // Single-byte punctuation / other tokens.
        let start = i;
        let kind = match bytes[i] {
            b';' => {
                i += 1;
                TokenKind::Semicolon
            }
            b'(' => {
                i += 1;
                TokenKind::LParen
            }
            b')' => {
                i += 1;
                TokenKind::RParen
            }
            b'[' => {
                i += 1;
                TokenKind::LBracket
            }
            b']' => {
                i += 1;
                TokenKind::RBracket
            }
            b'{' => {
                i += 1;
                TokenKind::LBrace
            }
            b'}' => {
                i += 1;
                TokenKind::RBrace
            }
            b'.' => {
                i += 1;
                TokenKind::Dot
            }
            b',' => {
                i += 1;
                TokenKind::Comma
            }
            _ => {
                i += ch.len_utf8();
                TokenKind::Other
            }
        };
        tokens.push(Token {
            kind,
            start,
            end: i,
        });
    }

    Ok(tokens)
}

fn validate_statement_tokens(
    tokens: &[Token],
    original_sql: &str,
    allow_explain: bool,
) -> std::result::Result<ValidatedReadOnlySql, ReadOnlySqlError> {
    if tokens.is_empty() {
        return Err(ReadOnlySqlError::Empty);
    }

    match &tokens[0].kind {
        TokenKind::LParen => {
            let Some(first_inner) = tokens
                .iter()
                .find(|tok| !matches!(tok.kind, TokenKind::LParen))
            else {
                return Err(ReadOnlySqlError::Forbidden(
                    "parenthesized empty statement".to_string(),
                ));
            };
            match &first_inner.kind {
                TokenKind::Word(word) => {
                    let upper = word.to_ascii_uppercase();
                    if !is_allowed_parenthesized_leading_keyword(&upper) {
                        return Err(ReadOnlySqlError::Forbidden(format!(
                            "statement starting with `{upper}`"
                        )));
                    }
                }
                _ => {
                    return Err(ReadOnlySqlError::Forbidden(
                        "non-read-only parenthesized statement".to_string(),
                    ));
                }
            }
        }
        TokenKind::Word(word) => {
            let upper = word.to_ascii_uppercase();
            if upper == EXPLAIN_KEYWORD {
                if !allow_explain {
                    return Err(ReadOnlySqlError::Forbidden(
                        "nested plan inspection statement".to_string(),
                    ));
                }
                let mut idx = 1usize;
                let mut saw_option_list = false;
                while idx < tokens.len() {
                    match &tokens[idx].kind {
                        TokenKind::Word(opt) if opt.eq_ignore_ascii_case("ANALYZE") => {
                            idx += 1;
                        }
                        TokenKind::LParen => {
                            if starts_with_parenthesized_query(&tokens[idx..]) {
                                break;
                            }
                            if saw_option_list {
                                return Err(ReadOnlySqlError::Forbidden(
                                    "unexpected parenthesized plan option list".to_string(),
                                ));
                            }
                            saw_option_list = true;
                            let mut depth = 0usize;
                            let mut closed = false;
                            while idx < tokens.len() {
                                match &tokens[idx].kind {
                                    TokenKind::LParen => depth += 1,
                                    TokenKind::RParen => {
                                        depth -= 1;
                                        idx += 1;
                                        if depth == 0 {
                                            closed = true;
                                            break;
                                        }
                                        continue;
                                    }
                                    TokenKind::Word(inner_word) => {
                                        let inner_upper = inner_word.to_ascii_uppercase();
                                        if is_forbidden_write_keyword(&inner_upper) {
                                            return Err(ReadOnlySqlError::Forbidden(format!(
                                                "keyword `{inner_upper}`"
                                            )));
                                        }
                                    }
                                    _ => {}
                                }
                                idx += 1;
                            }
                            if !closed {
                                return Err(ReadOnlySqlError::Forbidden(
                                    "unterminated option list".to_string(),
                                ));
                            }
                        }
                        _ => break,
                    }
                }
                if idx >= tokens.len() {
                    return Err(ReadOnlySqlError::Forbidden(
                        "plan inspection without a read-only statement".to_string(),
                    ));
                }
                return validate_statement_tokens(&tokens[idx..], original_sql, false);
            } else if !is_allowed_leading_keyword(&upper) {
                return Err(ReadOnlySqlError::Forbidden(format!(
                    "statement starting with `{upper}`"
                )));
            }
        }
        _ => {
            return Err(ReadOnlySqlError::Forbidden(
                "unsupported leading SQL token".to_string(),
            ));
        }
    }

    check_replacement_scan_tokens(tokens)?;

    for (idx, token) in tokens.iter().enumerate() {
        let prev_kind = idx.checked_sub(1).map(|p| &tokens[p].kind);
        let next_kind = tokens.get(idx + 1).map(|n| &n.kind);
        let preceded_by_dot = matches!(prev_kind, Some(TokenKind::Dot));
        let followed_by_lparen = matches!(next_kind, Some(TokenKind::LParen));

        match &token.kind {
            TokenKind::Word(word) => {
                let upper = word.to_ascii_uppercase();
                if upper == "SHOW"
                    && next_kind
                        .and_then(token_ident_text)
                        .is_some_and(|w| w.eq_ignore_ascii_case("DATABASES"))
                {
                    return Err(ReadOnlySqlError::Forbidden(
                        "catalog disclosure (`SHOW DATABASES`)".to_string(),
                    ));
                }
                if followed_by_lparen && is_forbidden_function_name(&upper) {
                    return Err(ReadOnlySqlError::Forbidden(format!("function `{upper}`")));
                }
                if word.to_ascii_lowercase().starts_with("__ducklake_metadata") {
                    return Err(ReadOnlySqlError::Forbidden(format!(
                        "internal metadata catalog `{word}`"
                    )));
                }
                if !preceded_by_dot && is_forbidden_write_keyword(&upper) {
                    return Err(ReadOnlySqlError::Forbidden(format!("keyword `{upper}`")));
                }
                if !followed_by_lparen
                    && is_table_position_predecessor(tokens, idx)
                    && is_forbidden_system_table(&upper)
                {
                    return Err(ReadOnlySqlError::Forbidden(format!(
                        "system table/view `{word}`"
                    )));
                }
            }
            TokenKind::QuotedIdent(ident) => {
                if followed_by_lparen && is_forbidden_function_name(ident) {
                    return Err(ReadOnlySqlError::Forbidden(format!("function `{ident}`")));
                }
                if ident
                    .to_ascii_lowercase()
                    .starts_with("__ducklake_metadata")
                {
                    return Err(ReadOnlySqlError::Forbidden(format!(
                        "internal metadata catalog `{ident}`"
                    )));
                }
                if !followed_by_lparen
                    && is_table_position_predecessor(tokens, idx)
                    && is_forbidden_system_table(ident)
                {
                    return Err(ReadOnlySqlError::Forbidden(format!(
                        "system table/view `{ident}`"
                    )));
                }
            }
            _ => {}
        }
    }

    let start = tokens.first().expect("non-empty tokens").start;
    let end = tokens.last().expect("non-empty tokens").end;
    Ok(ValidatedReadOnlySql {
        statement_for_parser_check: original_sql[start..end].to_string(),
    })
}

/// Validate that `sql` is a single strictly read-only SQL query.
pub fn validate_read_only_sql(
    sql: &str,
) -> std::result::Result<ValidatedReadOnlySql, ReadOnlySqlError> {
    let mut tokens = tokenize_sql(sql)?;
    if tokens.is_empty() {
        return Err(ReadOnlySqlError::Empty);
    }

    let semicolon_positions: Vec<usize> = tokens
        .iter()
        .enumerate()
        .filter_map(|(idx, tok)| matches!(tok.kind, TokenKind::Semicolon).then_some(idx))
        .collect();

    match semicolon_positions.as_slice() {
        [] => {}
        [pos] if *pos == tokens.len() - 1 => {
            tokens.pop();
        }
        _ => return Err(ReadOnlySqlError::MultipleStatements),
    }

    if tokens.is_empty() {
        return Err(ReadOnlySqlError::Empty);
    }

    validate_statement_tokens(&tokens, sql, true)
}

/// Strip double-quote and backtick delimiters per `.`-separated segment so
/// AST strings such as `"\"package\".\"json\""` normalize cleanly to
/// `"package.json"`.
fn normalize_ast_ident(raw: &str) -> String {
    raw.split('.')
        .map(|seg| seg.trim_matches(|c| c == '"' || c == '`'))
        .collect::<Vec<_>>()
        .join(".")
}

fn check_relation_components_for_file_or_uri(
    map: &serde_json::Map<String, serde_json::Value>,
) -> std::result::Result<(), ReadOnlySqlError> {
    let mut parts: Vec<String> = Vec::new();
    for field in ["catalog_name", "schema_name", "table_name"] {
        if let Some(val) = map.get(field).and_then(serde_json::Value::as_str) {
            let cleaned = normalize_ast_ident(val);
            if cleaned.is_empty() {
                continue;
            }
            if looks_like_file_or_uri(&cleaned) {
                return Err(ReadOnlySqlError::Forbidden(format!(
                    "file/URI replacement scan `{cleaned}`"
                )));
            }
            parts.push(cleaned);
        }
    }
    if parts.len() >= 2 {
        let joined = parts.join(".");
        if looks_like_file_or_uri(&joined) {
            return Err(ReadOnlySqlError::Forbidden(format!(
                "file/URI replacement scan `{joined}`"
            )));
        }
    }
    Ok(())
}

fn check_qualified_path(
    map: &serde_json::Map<String, serde_json::Value>,
    check_file_or_uri: bool,
) -> std::result::Result<(), ReadOnlySqlError> {
    let Some(path) = map
        .get("qualified_name")
        .and_then(|q| q.get("path"))
        .and_then(serde_json::Value::as_array)
    else {
        return Ok(());
    };
    let last_idx = path.len().saturating_sub(1);
    let mut segments: Vec<String> = Vec::new();
    for (idx, seg) in path.iter().enumerate() {
        let Some(text) = seg.as_str() else {
            continue;
        };
        let cleaned = normalize_ast_ident(text);
        if cleaned.is_empty() {
            continue;
        }
        if cleaned
            .to_ascii_lowercase()
            .starts_with("__ducklake_metadata")
        {
            return Err(ReadOnlySqlError::Forbidden(format!(
                "internal metadata catalog `{cleaned}`"
            )));
        }
        if idx < last_idx && is_forbidden_catalog_or_schema(&cleaned) {
            return Err(ReadOnlySqlError::Forbidden(format!(
                "catalog/schema `{cleaned}`"
            )));
        }
        if check_file_or_uri && looks_like_file_or_uri(&cleaned) {
            return Err(ReadOnlySqlError::Forbidden(format!(
                "file/URI replacement scan `{cleaned}`"
            )));
        }
        segments.push(cleaned);
    }
    if check_file_or_uri && segments.len() >= 2 {
        let joined = segments.join(".");
        if looks_like_file_or_uri(&joined) {
            return Err(ReadOnlySqlError::Forbidden(format!(
                "file/URI replacement scan `{joined}`"
            )));
        }
    }
    Ok(())
}

fn check_query_location_for_string_literal(
    map: &serde_json::Map<String, serde_json::Value>,
    statement_sql: &str,
) -> std::result::Result<(), ReadOnlySqlError> {
    let Some(loc) = map
        .get("query_location")
        .and_then(serde_json::Value::as_u64)
    else {
        return Ok(());
    };
    let Ok(offset) = usize::try_from(loc) else {
        return Ok(());
    };
    if offset < statement_sql.len() && statement_sql.is_char_boundary(offset) {
        let slice = statement_sql[offset..].trim_start();
        if slice.starts_with('\'')
            || slice.starts_with("E'")
            || slice.starts_with("e'")
            || slice.starts_with('$')
        {
            return Err(ReadOnlySqlError::Forbidden(
                "file/URI replacement scan".to_string(),
            ));
        }
    }
    Ok(())
}

fn inspect_ast_value(
    value: &serde_json::Value,
    statement_sql: &str,
    depth: usize,
) -> std::result::Result<(), ReadOnlySqlError> {
    if depth > MAX_AST_DEPTH {
        return Err(ReadOnlySqlError::Forbidden(
            "excessively nested SQL AST".to_string(),
        ));
    }

    match value {
        serde_json::Value::Array(items) => {
            for item in items {
                inspect_ast_value(item, statement_sql, depth + 1)?;
            }
            Ok(())
        }
        serde_json::Value::Object(map) => {
            let node_type = map
                .get("type")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("");
            let node_class = map
                .get("class")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("");

            // Any function call (scalar, aggregate, window, dot-method, or table function).
            if node_class == "FUNCTION"
                || node_type == "FUNCTION"
                || map.contains_key("function_name")
            {
                if let Some(fn_name) = map.get("function_name").and_then(serde_json::Value::as_str)
                {
                    if is_forbidden_function_name(fn_name) {
                        return Err(ReadOnlySqlError::Forbidden(format!("function `{fn_name}`")));
                    }
                }
                for field in ["catalog", "schema"] {
                    if let Some(val) = map.get(field).and_then(serde_json::Value::as_str) {
                        if is_forbidden_catalog_or_schema(val) {
                            return Err(ReadOnlySqlError::Forbidden(format!(
                                "catalog/schema `{val}`"
                            )));
                        }
                    }
                }
                check_qualified_path(map, false)?;
            }

            if node_type == "TABLE_FUNCTION" && !map.get("function").is_some_and(|v| v.is_object())
            {
                return Err(ReadOnlySqlError::Forbidden(
                    "malformed table function AST node".to_string(),
                ));
            }

            // Base table, system view, or file/URI replacement scan.
            if node_type == "BASE_TABLE" {
                check_query_location_for_string_literal(map, statement_sql)?;
                for field in ["catalog_name", "schema_name"] {
                    if let Some(val) = map.get(field).and_then(serde_json::Value::as_str) {
                        if is_forbidden_catalog_or_schema(val) {
                            return Err(ReadOnlySqlError::Forbidden(format!(
                                "catalog/schema `{val}`"
                            )));
                        }
                    }
                }
                check_relation_components_for_file_or_uri(map)?;
                if let Some(table_name) = map.get("table_name").and_then(serde_json::Value::as_str)
                {
                    if is_forbidden_system_table(table_name) {
                        return Err(ReadOnlySqlError::Forbidden(format!(
                            "system table/view `{table_name}`"
                        )));
                    }
                }
                check_qualified_path(map, true)?;
            }

            // `SHOW` / `DESCRIBE` / `SUMMARIZE`.
            if node_type == "SHOW_REF" {
                check_query_location_for_string_literal(map, statement_sql)?;
                let show_type = map
                    .get("show_type")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("");
                for field in ["catalog_name", "schema_name"] {
                    if let Some(val) = map.get(field).and_then(serde_json::Value::as_str) {
                        if is_forbidden_catalog_or_schema(val) {
                            return Err(ReadOnlySqlError::Forbidden(format!(
                                "catalog/schema `{val}`"
                            )));
                        }
                    }
                }
                if show_type != "SHOW_SPECIAL" {
                    check_relation_components_for_file_or_uri(map)?;
                }
                if let Some(table_name) = map.get("table_name").and_then(serde_json::Value::as_str)
                {
                    let cleaned = normalize_ast_ident(table_name);
                    if cleaned.eq_ignore_ascii_case("databases") {
                        return Err(ReadOnlySqlError::Forbidden(
                            "catalog disclosure (`SHOW DATABASES`)".to_string(),
                        ));
                    }
                    if show_type != "SHOW_SPECIAL" && is_forbidden_system_table(&cleaned) {
                        return Err(ReadOnlySqlError::Forbidden(format!(
                            "system table/view `{cleaned}`"
                        )));
                    }
                }
                check_qualified_path(map, show_type != "SHOW_SPECIAL")?;
            }

            for child in map.values() {
                inspect_ast_value(child, statement_sql, depth + 1)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

/// Defense-in-depth check using DuckDB's own SQL parser (`json_serialize_sql`).
///
/// DuckDB only serializes pure `SELECT`-family AST statements (including `WITH ... SELECT`,
/// `VALUES`, `TABLE`, `FROM`, `SHOW`, `DESCRIBE`, `SUMMARIZE`, and set operations). Every
/// DDL, DML, transaction, catalog, or session statement returns `"error": true` with
/// `"error_type": "not implemented"` and is rejected before `prepare()`.
///
/// The parsed JSON AST is then walked recursively (up to [`MAX_AST_DEPTH`]) to block
/// forbidden functions (even when double-quoted, backtick-quoted, dot-method, or
/// schema-qualified), built-in system views, replacement scans, and internal metadata
/// catalog references.
///
/// DuckDB connection/engine/poison/interrupt errors from `query_row` are propagated
/// directly as raw `anyhow::Error` (NOT `ReadOnlySqlError`) so self-heal poison
/// detection, cancellation handling, and HTTP 500 mapping remain intact.
pub(crate) fn verify_read_only_with_duckdb(
    conn: &duckdb::Connection,
    statement_sql: &str,
) -> Result<()> {
    // Propagate raw DuckDB engine / poison / interrupt errors untouched.
    let serialized: String = conn.query_row(SERIALIZE_SQL, [statement_sql], |row| row.get(0))?;

    let parsed: serde_json::Value = serde_json::from_str(&serialized).map_err(|err| {
        anyhow::Error::from(ReadOnlySqlError::Forbidden(format!(
            "DuckDB parser verification returned unreadable output: {err}"
        )))
    })?;

    if parsed
        .get("error")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(true)
    {
        let error_type = parsed
            .get("error_type")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("unknown");
        if error_type.eq_ignore_ascii_case("parser") {
            return Ok(());
        }
        let message = parsed
            .get("error_message")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("non-read-only SQL statement");
        return Err(anyhow::Error::from(ReadOnlySqlError::Forbidden(format!(
            "non-read-only SQL ({error_type}: {message})"
        ))));
    }

    let Some(statements) = parsed
        .get("statements")
        .and_then(serde_json::Value::as_array)
    else {
        return Err(anyhow::Error::from(ReadOnlySqlError::Forbidden(
            "unexpected DuckDB AST shape".to_string(),
        )));
    };

    if statements.is_empty() {
        return Err(anyhow::Error::from(ReadOnlySqlError::Empty));
    }
    if statements.len() > 1 {
        return Err(anyhow::Error::from(ReadOnlySqlError::MultipleStatements));
    }

    let node_type = statements[0]
        .get("node")
        .and_then(|node| node.get("type"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or("");
    if !ALLOWED_DUCKDB_AST_NODES.contains(&node_type) {
        return Err(anyhow::Error::from(ReadOnlySqlError::Forbidden(format!(
            "unsupported AST node `{node_type}`"
        ))));
    }

    inspect_ast_value(&statements[0], statement_sql, 0).map_err(anyhow::Error::from)?;

    // DuckDB omits `query_location` (`u64::MAX`) on desugared `SHOW 'x'`,
    // `TABLE 'x'`, `DESCRIBE TABLE 'x'`, and `SUMMARIZE TABLE 'x'` AST nodes,
    // so pair the AST walk with the replacement-scan token check.
    let tokens = tokenize_sql(statement_sql).map_err(anyhow::Error::from)?;
    check_replacement_scan_tokens(&tokens).map_err(anyhow::Error::from)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allows_valid_read_only_statements_and_duckdb_parser_confirms() {
        let conn = duckdb::Connection::open_in_memory().expect("duckdb");
        conn.execute_batch(
            "CREATE TABLE traces (id INTEGER, status_message VARCHAR, query VARCHAR);",
        )
        .expect("create table");

        let valid_queries = [
            "SELECT 1",
            "SELECT * FROM traces LIMIT 10;",
            "SELECT query FROM traces",
            "WITH query AS (SELECT 1 AS n) SELECT * FROM query",
            "SELECT 1; -- trailing comment",
            "/* leading comment */ SELECT 1",
            "/* outer /* nested */ still comment */ SELECT 1",
            "-- line comment\nSELECT * FROM traces",
            "WITH x AS (SELECT 1 AS n) SELECT * FROM x",
            "WITH RECURSIVE t(n) AS (VALUES (1) UNION ALL SELECT n + 1 FROM t WHERE n < 3) SELECT * FROM t",
            "SELECT 1 UNION ALL SELECT 2",
            "(SELECT 1) INTERSECT (SELECT 1)",
            "DESCRIBE traces",
            "DESC traces",
            "DESCRIBE SELECT 1",
            "SHOW TABLES",
            "SHOW ALL TABLES",
            "SHOW traces",
            "SUMMARIZE traces",
            "SUMMARIZE SELECT 1",
            "VALUES (1, 'a'), (2, 'b')",
            "TABLE traces",
            "FROM traces LIMIT 5",
            "EXPLAIN SELECT * FROM traces",
            "EXPLAIN (SELECT 1)",
            "EXPLAIN (FORMAT JSON) SELECT * FROM traces",
            "EXPLAIN (FORMAT JSON) (SELECT 1)",
            "EXPLAIN ANALYZE SELECT 1",
            "EXPLAIN ANALYZE (FORMAT JSON) SELECT 1",
            "SELECT 'DROP TABLE traces' AS msg",
            "SELECT * FROM traces WHERE status_message = 'DELETE FROM traces; INSERT INTO x'",
            "SELECT 'it''s a DROP TABLE test; -- not a comment' AS s",
            "SELECT $$DROP TABLE traces; DELETE FROM traces$$ AS dollar_str",
            "SELECT $tag$CREATE TABLE pwn(a INT);$tag$ AS tagged_str",
            "SELECT $é$hello;world$é$ AS utf8_dollar_str",
            r#"SELECT E'escaped\' ; DROP TABLE traces' AS esc_str"#,
            r#"SELECT 1 AS "DROP", 2 AS "DELETE", 3 AS "CREATE""#,
            "SELECT 1 AS `a;b`",
            "SELECT 1 AS a$x$, 2 AS b$x$",
            "SELECT TRIM('x' FROM 'xyz')",
            "SELECT SUBSTRING('abcdef' FROM 'c.*')",
            "SELECT EXTRACT(YEAR FROM TIMESTAMP '2026-01-01 00:00:00')",
            "SELECT json_extract('{\"a\":1}', '$.a')",
            "SELECT t.update FROM (SELECT 1 AS \"update\") t",
            "SELECT a.json FROM (SELECT 1 AS json) a",
            "SELECT 'a', 'b'",
            "SELECT * FROM information_schema.tables",
            r#"SELECT t.from, 'ok' FROM (SELECT 1 AS "from") t"#,
            r#"SELECT range.from, 'label' FROM (SELECT 1 AS "from") range"#,
            "SELECT * FROM (SELECT ['a', 'b'] AS tags) t JOIN (SELECT ['a', 'b'] AS tags) l ON t.tags = ['a', 'b']",
            "SELECT * FROM (SELECT {'a': 'b'} AS obj) t JOIN (SELECT {'a': 'b'} AS obj) l ON t.obj = {'a': 'b'}",
        ];

        for sql in valid_queries {
            let validated = validate_read_only_sql(sql).unwrap_or_else(|err| {
                panic!("expected valid read-only SQL to pass: {sql} ({err})")
            });
            verify_read_only_with_duckdb(&conn, validated.statement_for_parser_check())
                .unwrap_or_else(|err| {
                    panic!(
                        "expected DuckDB parser verification to accept: {sql} (inner={}) ({err})",
                        validated.statement_for_parser_check()
                    )
                });
        }
    }

    #[test]
    fn rejects_empty_and_comment_only_queries() {
        for sql in ["", "   ", "\n\t", "-- just a comment", "/* block */", ";"] {
            assert_eq!(
                validate_read_only_sql(sql),
                Err(ReadOnlySqlError::Empty),
                "expected Empty for {sql:?}"
            );
        }
    }

    #[test]
    fn rejects_all_ddl_dml_admin_and_smuggled_write_statements() {
        let forbidden_queries = [
            "CREATE TABLE pwn (id INT)",
            "CREATE TEMP TABLE pwn AS SELECT 1",
            "CREATE VIEW v AS SELECT 1",
            "INSERT INTO traces VALUES (1, 'a', 'q')",
            "UPDATE traces SET status_message = 'pwn'",
            "DELETE FROM traces",
            "DROP TABLE traces",
            "DROP TABLE IF EXISTS traces",
            "ALTER TABLE traces ADD COLUMN pwn VARCHAR",
            "TRUNCATE traces",
            "TRUNCATE TABLE traces",
            "COPY traces TO '/tmp/pwn.csv'",
            "COPY (SELECT 1) TO '/tmp/pwn.csv'",
            "ATTACH ':memory:' AS other",
            "DETACH other",
            "CALL ducklake_merge_adjacent_files('softprobe', 'traces')",
            "PRAGMA database_list",
            "PRAGMA version",
            "SET threads = 1",
            "RESET threads",
            "LOAD httpfs",
            "INSTALL httpfs",
            "EXPORT DATABASE '/tmp/pwn'",
            "IMPORT DATABASE '/tmp/pwn'",
            "MERGE INTO traces USING (SELECT 1) s ON true WHEN MATCHED THEN DELETE",
            "VACUUM",
            "CHECKPOINT",
            "USE main",
            "BEGIN",
            "BEGIN TRANSACTION",
            "COMMIT",
            "ROLLBACK",
            "PREPARE p AS SELECT 1",
            "EXECUTE p",
            "DEALLOCATE p",
            // Comment smuggling
            "/* c */ DROP TABLE traces",
            "/* outer /* inner */ */ DELETE FROM traces",
            "-- comment\nINSERT INTO traces VALUES (1, 'x', 'q')",
            "/* unterminated comment SELECT 1",
            // Multi-statement smuggling & UTF-8 / backtick / dollar-ident desync attempts
            "SELECT 1; DROP TABLE traces",
            "SELECT 1; SELECT 2",
            "; DROP TABLE traces",
            "SELECT 1;;",
            "SELECT $$'$$; DROP TABLE traces; SELECT $$'$$",
            "SELECT 1 AS a$x$; DROP TABLE traces; SELECT 1 AS b$x$",
            "SELECT 1 AS é$x$; DROP TABLE traces; SELECT 1 AS é$x$",
            "SELECT 1 AS `a'`; DROP TABLE traces; SELECT 1 AS `'b`",
            r"SELECT 'foo\' ; DROP TABLE traces",
            // Writable / mutating CTEs
            "WITH x AS (SELECT 1) INSERT INTO traces SELECT 1, 'a', 'q' FROM x",
            "WITH x AS (SELECT 1) DELETE FROM traces",
            "WITH x AS (SELECT 1) UPDATE traces SET id = 2",
            "WITH x AS (SELECT 1) COPY (SELECT * FROM x) TO '/tmp/x'",
            "WITH x AS (INSERT INTO traces VALUES (1, 'a', 'q') RETURNING *) SELECT * FROM x",
            // EXPLAIN wrapping writes (including parenthesized)
            "EXPLAIN DELETE FROM traces",
            "EXPLAIN (DELETE FROM traces)",
            "EXPLAIN ANALYZE DELETE FROM traces",
            "EXPLAIN ANALYZE (DELETE FROM traces)",
            "EXPLAIN (FORMAT JSON) DROP TABLE traces",
            "EXPLAIN (FORMAT JSON) (DELETE FROM traces)",
            "EXPLAIN (ANALYZE TRUE) INSERT INTO traces VALUES (1, 'a', 'q')",
            "EXPLAIN CREATE TABLE pwn (a INT)",
            "EXPLAIN EXPLAIN SELECT 1",
            // Replacement scans across all clauses & statements
            "FROM '/etc/passwd'",
            "SELECT * FROM '/etc/passwd'",
            "SELECT * FROM 'Makefile'",
            "SELECT * FROM ('Makefile')",
            "(FROM 'Makefile')",
            "SELECT TRIM((SELECT * FROM 'Makefile') FROM 'xyz')",
            "SHOW 'Makefile'",
            "TABLE 'Makefile'",
            "(TABLE 'Makefile')",
            "SELECT * FROM (TABLE 'Makefile')",
            "WITH x AS (TABLE 'Makefile') SELECT * FROM x",
            "DESCRIBE '/etc/passwd'",
            "DESCRIBE TABLE 'Makefile'",
            "SUMMARIZE '/etc/passwd'",
            "SUMMARIZE TABLE 'Makefile'",
            "DESCRIBE DELETE FROM traces",
            "SUMMARIZE INSERT INTO traces VALUES (1, 'a', 'q')",
            // Dotted / quoted-prefix replacement scans (local file read & SSRF)
            r#"SELECT name, version FROM "packages/thelake-explorer/package".json"#,
            "SELECT name, version FROM package.json",
            "SELECT * FROM `packages/thelake-explorer/package`.json",
            r#"DESCRIBE "packages/thelake-explorer/package".json"#,
            r#"TABLE "packages/thelake-explorer/package".json"#,
            r#"SHOW "packages/thelake-explorer/package".json"#,
            r#"SELECT * FROM "http://169.254.169.254/latest/meta-data/iam".json"#,
            r#"SELECT * FROM "s3://bucket/key".parquet"#,
            "SELECT * FROM traces, package.json",
            "SELECT * FROM traces, 'Makefile'",
            "SELECT * FROM ONLY package.json",
            r#"TABLE ONLY "path/package".json"#,
            "SELECT * FROM traces JOIN traces t2 ON traces.id = t2.id, 'Makefile'",
            "SELECT * FROM traces JOIN traces t2 ON traces.id = t2.id, package.json",
            "SELECT * FROM traces JOIN traces t2 USING (id), package.json",
            "SELECT * FROM traces TABLESAMPLE 10%, package.json",
            "SELECT * FROM (PIVOT 'Makefile' ON id)",
            "SELECT * FROM (UNPIVOT package.json ON id)",
            "SELECT * FROM traces PIVOT (count(*) FOR id IN (1, 2)), 'Makefile'",
            "SELECT * FROM traces PIVOT (count(*) FOR id IN (1, 2)), package.json",
            "SELECT * FROM traces VALUES, 'Makefile'",
            "SELECT * FROM traces AS VALUES, package.json",
            // Catalog & system-view disclosure (unquoted, quoted, nested)
            "SHOW DATABASES",
            r#"SHOW "DATABASES""#,
            "SELECT * FROM (SHOW DATABASES)",
            r#"SELECT * FROM (SHOW "DATABASES")"#,
            "WITH x AS (SHOW DATABASES) SELECT * FROM x",
            "SELECT * FROM duckdb_databases",
            "SELECT * FROM (duckdb_databases)",
            "SELECT * FROM pragma_database_list",
            "SELECT * FROM pg_settings",
            "SELECT * FROM pg_tables",
            "SELECT * FROM pg_database",
            "SELECT * FROM pg_prepared_statements",
            "SELECT * FROM duckdb_logs",
            "SELECT * FROM duckdb_external_resources",
            "SELECT * FROM duckdb_external_resource_types",
            "SELECT * FROM duckdb_log_contexts",
            "SELECT * FROM duckdb_profiling_settings",
            "SELECT * FROM sqlite_master",
            "SELECT * FROM sqlite_schema",
            "SELECT * FROM __ducklake_metadata_main.ducklake_table",
            r#"SELECT * FROM "__ducklake_metadata_main"."ducklake_table""#,
            // Dynamic SQL, AST exec, session mutators, process secrets, slot-blocking, unsafe pointer scans
            "SELECT * FROM query('SELECT 1')",
            "SELECT ('SELECT 1').query()",
            "SELECT * FROM query_table('traces')",
            "SELECT * FROM duckdb_table_sample('traces')",
            "SELECT * FROM json_execute_serialized_sql('{}')",
            "SELECT json_serialize_sql('SELECT 1')",
            "SELECT getenv('HOME')",
            "SELECT ('HOME').getenv()",
            "SELECT getvariable('x')",
            "SELECT * FROM enable_logging()",
            "SELECT * FROM disable_logging()",
            "SELECT * FROM enable_profiling()",
            "SELECT * FROM disable_profiling()",
            "SELECT * FROM truncate_duckdb_logs()",
            "SELECT * FROM write_log('pwn')",
            "SELECT * FROM checkpoint()",
            "SELECT * FROM force_checkpoint()",
            "SELECT * FROM duckdb_logs()",
            "SELECT * FROM duckdb_logs_parsed()",
            "SELECT * FROM duckdb_variables()",
            "SELECT * FROM duckdb_external_file_cache()",
            "SELECT * FROM duckdb_temporary_files()",
            "SELECT * FROM duckdb_prepared_statements()",
            "SELECT * FROM duckdb_external_resources()",
            "SELECT * FROM duckdb_external_resource_types()",
            "SELECT * FROM duckdb_log_contexts()",
            "SELECT * FROM duckdb_profiling_settings()",
            "SELECT sleep_ms(1000)",
            "SELECT pg_sleep(1)",
            "SELECT * FROM shell_history()",
            "SELECT * FROM arrow_scan(0, 0, 0)",
            "SELECT * FROM arrow_scan_dumb(0, 0, 0)",
            "SELECT * FROM add_parquet_key('k', 'v')",
            "SELECT * FROM register_external_resource('x')",
            "SELECT * FROM create_external_resource('x')",
            // Side-effecting / file I/O / SSRF / secret disclosure functions (unquoted, double-quoted, backtick)
            "SELECT * FROM ducklake_flush_inlined_data('softprobe')",
            r#"SELECT * FROM "ducklake_flush_inlined_data"('softprobe')"#,
            "SELECT * FROM postgres_execute('pg', 'DROP TABLE x')",
            r#"SELECT * FROM "postgres_execute"('pg', 'DROP TABLE x')"#,
            "SELECT * FROM `postgres_execute`('pg', 'SELECT 1')",
            "SELECT * FROM postgres_query('pg', 'SELECT 1')",
            r#"SELECT * FROM "postgres_query"('pg', 'SELECT 1')"#,
            "SELECT * FROM softprobe.set_option('data_inlining_row_limit', 0)",
            "SELECT * FROM read_text('/etc/passwd')",
            "SELECT * FROM read_csv('http://169.254.169.254/latest/meta-data/')",
            "SELECT * FROM read_parquet('/tmp/a.parquet')",
            "SELECT * FROM parquet_scan('/tmp/a.parquet')",
            "SELECT * FROM glob('/etc/*')",
            "SELECT * FROM sniff_csv('/etc/passwd')",
            "SELECT * FROM duckdb_secrets()",
            "SELECT * FROM which_secret('s3://bucket', 's3')",
            "SELECT * FROM duckdb_databases()",
            "SELECT current_setting('threads')",
            "SELECT * FROM duckdb_settings()",
            "SELECT * FROM pragma_database_list()",
            "SELECT * FROM cache_httpfs_cache_status_query()",
            "SELECT * FROM sqlite_scan('/tmp/a.db', 't')",
            "SELECT * FROM mysql_query('m', 'SELECT 1')",
            "SELECT * FROM iceberg_scan('/tmp/iceberg')",
            "SELECT * FROM delta_scan('/tmp/delta')",
            "SELECT * FROM st_read('/etc/passwd')",
        ];

        for sql in forbidden_queries {
            let res = validate_read_only_sql(sql);
            assert!(
                res.is_err() && !matches!(res, Err(ReadOnlySqlError::Empty)),
                "expected forbidden/multi-statement error for: {sql}, got {res:?}"
            );
        }
    }

    #[test]
    fn duckdb_ast_defense_in_depth_rejects_bypasses_and_preserves_read_only_error_type() {
        let conn = duckdb::Connection::open_in_memory().expect("duckdb");
        let must_reject = [
            // Non-SELECT statements
            "CREATE TABLE pwn (a INT)",
            "INSERT INTO pwn VALUES (1)",
            "DELETE FROM pwn",
            "DROP TABLE pwn",
            "COPY (SELECT 1) TO '/tmp/x'",
            "ATTACH ':memory:' AS x",
            "PRAGMA version",
            "SET threads = 1",
            "WITH x AS (SELECT 1) INSERT INTO pwn SELECT * FROM x",
            "SELECT 1; SELECT 2",
            "SELECT 1; DROP TABLE pwn",
            // Dynamic SQL, AST execution, state mutators, secrets, unsafe pointer scans
            "SELECT * FROM query('SELECT 1')",
            "SELECT ('SELECT 1').query()",
            "SELECT * FROM query_table('traces')",
            "SELECT * FROM json_execute_serialized_sql('{}')",
            "SELECT getenv('HOME')",
            "SELECT ('HOME').getenv()",
            "SELECT * FROM enable_logging()",
            "SELECT * FROM checkpoint()",
            "SELECT * FROM duckdb_logs()",
            "SELECT * FROM duckdb_variables()",
            "SELECT * FROM duckdb_external_resources()",
            "SELECT * FROM duckdb_external_resource_types()",
            "SELECT * FROM duckdb_log_contexts()",
            "SELECT * FROM duckdb_profiling_settings()",
            "SELECT sleep_ms(1000)",
            "SELECT pg_sleep(1)",
            "SELECT * FROM arrow_scan(0, 0, 0)",
            // Quoted, backtick, & schema-qualified forbidden functions
            r#"SELECT * FROM "postgres_execute"('pg', 'DROP TABLE x')"#,
            "SELECT * FROM `postgres_execute`('pg', 'SELECT 1')",
            "SELECT * FROM main.postgres_query('pg', 'SELECT 1')",
            r#"SELECT * FROM "duckdb_secrets"()"#,
            "SELECT * FROM main.duckdb_secrets()",
            "SELECT * FROM read_text('/etc/passwd')",
            "SELECT * FROM (SELECT * FROM read_csv('/etc/passwd'))",
            "SELECT current_setting('threads')",
            "SELECT * FROM duckdb_databases()",
            "SELECT * FROM duckdb_settings()",
            "SELECT * FROM pragma_database_list()",
            // Built-in DuckDB/PG/SQLite views without parens
            "SELECT * FROM duckdb_databases",
            "SELECT * FROM (TABLE duckdb_databases)",
            "SELECT * FROM pragma_database_list",
            "SELECT * FROM pg_settings",
            "SELECT * FROM pg_tables",
            "SELECT * FROM duckdb_logs",
            "SELECT * FROM duckdb_external_resources",
            "SELECT * FROM duckdb_external_resource_types",
            "SELECT * FROM duckdb_log_contexts",
            "SELECT * FROM duckdb_profiling_settings",
            "SELECT * FROM sqlite_master",
            "SELECT * FROM sqlite_schema",
            // Replacement scans (file path, bare filename, dotted/quoted prefix, URI, comma-join, CTE, TABLE, SHOW, DESCRIBE, SUMMARIZE)
            "FROM '/etc/passwd'",
            "SELECT * FROM '/etc/passwd'",
            "SELECT * FROM 'Makefile'",
            "(FROM 'Makefile')",
            "SHOW 'Makefile'",
            "TABLE 'Makefile'",
            "(TABLE 'Makefile')",
            "SELECT * FROM (TABLE 'Makefile')",
            "WITH x AS (TABLE 'Makefile') SELECT * FROM x",
            "DESCRIBE TABLE 'Makefile'",
            "SUMMARIZE TABLE 'Makefile'",
            "SELECT * FROM traces, 'Makefile'",
            "SELECT * FROM 's3://bucket/data.parquet'",
            "SELECT * FROM 'data.csv'",
            "SELECT * FROM 'config.yaml'",
            r#"SELECT name, version FROM "packages/thelake-explorer/package".json"#,
            "SELECT name, version FROM package.json",
            "SELECT * FROM `packages/thelake-explorer/package`.json",
            r#"DESCRIBE "packages/thelake-explorer/package".json"#,
            r#"TABLE "packages/thelake-explorer/package".json"#,
            r#"SHOW "packages/thelake-explorer/package".json"#,
            r#"SELECT * FROM "http://169.254.169.254/latest/meta-data/iam".json"#,
            r#"SELECT * FROM "s3://bucket/key".parquet"#,
            "SELECT * FROM traces, package.json",
            "SELECT * FROM traces JOIN traces t2 ON traces.id = t2.id, 'Makefile'",
            "SELECT * FROM traces JOIN traces t2 ON traces.id = t2.id, package.json",
            "SELECT * FROM traces JOIN traces t2 USING (id), package.json",
            "SELECT * FROM traces TABLESAMPLE 10%, package.json",
            "SELECT * FROM (PIVOT 'Makefile' ON id)",
            "SELECT * FROM (UNPIVOT package.json ON id)",
            "SELECT * FROM traces PIVOT (count(*) FOR id IN (1, 2)), 'Makefile'",
            "SELECT * FROM traces PIVOT (count(*) FOR id IN (1, 2)), package.json",
            "SELECT * FROM traces VALUES, 'Makefile'",
            "SELECT * FROM traces AS VALUES, package.json",
            "WITH x AS (SELECT * FROM '/etc/passwd') SELECT * FROM x",
            "DESCRIBE '/etc/passwd'",
            "SUMMARIZE '/etc/passwd'",
            // Catalog / metadata disclosure
            "SELECT * FROM __ducklake_metadata_main.ducklake_table",
            "SELECT * FROM pg_catalog.pg_tables",
            "SELECT * FROM system.main.duckdb_secrets()",
            "SHOW DATABASES",
            r#"SHOW "DATABASES""#,
            "SELECT * FROM (SHOW DATABASES)",
            "WITH x AS (SHOW DATABASES) SELECT * FROM x",
        ];

        for sql in must_reject {
            let err = match verify_read_only_with_duckdb(&conn, sql) {
                Ok(()) => {
                    let raw: String = conn
                        .query_row(SERIALIZE_SQL, [sql], |row| row.get(0))
                        .unwrap_or_default();
                    panic!("DuckDB AST defense-in-depth must reject: {sql}\nserialized={raw}");
                }
                Err(e) => e,
            };
            assert!(
                err.downcast_ref::<ReadOnlySqlError>().is_some(),
                "expected ReadOnlySqlError for `{sql}`, got {err:?}"
            );
        }

        // Syntax error in a SELECT passes parser verification so prepare() returns the
        // normal DuckDB syntax error (500), matching existing API behavior.
        assert!(verify_read_only_with_duckdb(&conn, "SELECT )syntax_error(").is_ok());
    }

    #[test]
    fn ast_walker_enforces_max_recursion_depth_ceiling() {
        let mut nested = serde_json::json!({ "type": "EMPTY" });
        for _ in 0..=MAX_AST_DEPTH + 2 {
            nested = serde_json::json!({ "child": nested });
        }
        let err = inspect_ast_value(&nested, "SELECT 1", 0).unwrap_err();
        assert!(
            matches!(err, ReadOnlySqlError::Forbidden(ref msg) if msg.contains("nested")),
            "expected nesting ceiling error, got {err:?}"
        );
    }

    #[test]
    fn ast_show_ref_normalizes_internally_quoted_dotted_table_names() {
        let show_ref = serde_json::json!({
            "type": "SHOW_REF",
            "show_type": "SHOW",
            "catalog_name": "",
            "schema_name": "",
            "table_name": "\"package\".\"json\"",
            "qualified_name": { "path": ["\"package\".\"json\""] }
        });
        let err = inspect_ast_value(&show_ref, "SHOW package.json", 0).unwrap_err();
        assert!(
            matches!(err, ReadOnlySqlError::Forbidden(ref msg) if msg.contains("package.json")),
            "expected normalized dotted file extension rejection, got {err:?}"
        );
    }
}
