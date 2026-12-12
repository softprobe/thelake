//! Shared DuckDB/PostgreSQL-aware SQL lexical scanning helpers.
//!
//! Recognizes `--` line comments, nested `/* /* */ */` block comments, standard
//! `'...'` strings (`''` escapes), `E'...'`/`e'...'` escape strings (`\'`/`\\`),
//! `$tag$...$tag$` dollar-quoted strings (never starting immediately after an
//! identifier character, including `$` and non-ASCII UTF-8 bytes `>= 0x80`),
//! `"..."` double-quoted identifiers (`""` escapes), and `` `...` `` backtick
//! identifiers (`` `` `` escapes).

#[inline]
pub(crate) fn is_sql_ident_start(b: u8) -> bool {
    b.is_ascii_alphabetic() || b == b'_' || b >= 0x80
}

#[inline]
pub(crate) fn is_sql_ident_continue(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'$' || b >= 0x80
}

#[inline]
pub(crate) fn is_sql_ident_continue_char(ch: char) -> bool {
    ch.is_ascii_alphanumeric() || ch == '_' || ch == '$' || !ch.is_ascii()
}

/// Match a PostgreSQL/DuckDB dollar-quote opening tag (`$$` or `$tag$`) at `sql[start..]`.
///
/// Never starts a dollar quote immediately after an identifier character (`a$x$` and
/// `é$x$` are single identifiers in DuckDB's PG lexer, not an identifier followed by
/// `$x$`). Non-ASCII UTF-8 bytes (`>= 0x80`) are valid tag characters.
pub(crate) fn match_dollar_quote_tag(sql: &str, start: usize) -> Option<&str> {
    let bytes = sql.as_bytes();
    if bytes.get(start) != Some(&b'$') {
        return None;
    }
    if start > 0 && is_sql_ident_continue(bytes[start - 1]) {
        return None;
    }
    let mut i = start + 1;
    if bytes.get(i) == Some(&b'$') {
        return Some(&sql[start..=i]);
    }
    let first = *bytes.get(i)?;
    if !is_sql_ident_start(first) {
        return None;
    }
    i += 1;
    while i < bytes.len()
        && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_' || bytes[i] >= 0x80)
    {
        i += 1;
    }
    if bytes.get(i) == Some(&b'$') {
        Some(&sql[start..=i])
    } else {
        None
    }
}

/// True when `sql[start..]` starts an escape string literal (`E'...'` or `e'...'`).
#[inline]
pub(crate) fn is_escape_string_start(bytes: &[u8], start: usize) -> bool {
    matches!(bytes.get(start), Some(b'E' | b'e'))
        && bytes.get(start + 1) == Some(&b'\'')
        && (start == 0 || !is_sql_ident_continue(bytes[start - 1]))
}

#[inline]
fn blank_range_preserving_newlines(out: &mut [u8], start: usize, end: usize) {
    for byte in &mut out[start..end] {
        if *byte != b'\n' {
            *byte = b' ';
        }
    }
}

/// Advance past a quoted identifier delimited by `quote` (`"` or `` ` ``), handling
/// doubled quote escapes. Starts with `bytes[start] == quote`.
fn skip_quoted_ident(bytes: &[u8], start: usize, quote: u8) -> usize {
    let mut i = start + 1;
    while i < bytes.len() {
        if bytes[i] == quote {
            if bytes.get(i + 1) == Some(&quote) {
                i += 2;
                continue;
            }
            i += 1;
            break;
        }
        i += 1;
    }
    i
}

/// Replace string literals and comments with ASCII spaces (preserving `\n` and
/// byte offsets) while keeping double-quoted and backtick identifiers intact.
pub(crate) fn blank_sql_literals_and_comments(sql: &str) -> String {
    let bytes = sql.as_bytes();
    let mut out = bytes.to_vec();
    let mut i = 0usize;

    while i < bytes.len() {
        // Line comment: `-- ... \n`
        if bytes[i] == b'-' && bytes.get(i + 1) == Some(&b'-') {
            let start = i;
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            blank_range_preserving_newlines(&mut out, start, i);
            continue;
        }

        // Nested block comment: `/* ... /* ... */ ... */`
        if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
            let start = i;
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
            blank_range_preserving_newlines(&mut out, start, i);
            continue;
        }

        // Double-quoted or backtick identifier: keep intact, skip contents so
        // quotes/comments inside identifiers never toggle string/comment state.
        if bytes[i] == b'"' || bytes[i] == b'`' {
            i = skip_quoted_ident(bytes, i, bytes[i]);
            continue;
        }

        // Escape string literal: `E'...'` / `e'...'`
        if is_escape_string_start(bytes, i) {
            let start = i;
            i += 2;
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
                    break;
                }
                i += 1;
            }
            blank_range_preserving_newlines(&mut out, start, i);
            continue;
        }

        // Standard SQL single-quoted string literal: `'...'`
        if bytes[i] == b'\'' {
            let start = i;
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    if bytes.get(i + 1) == Some(&b'\'') {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                i += 1;
            }
            blank_range_preserving_newlines(&mut out, start, i);
            continue;
        }

        // Dollar-quoted string literal: `$$...$$` / `$tag$...$tag$`
        if bytes[i] == b'$' {
            if let Some(tag) = match_dollar_quote_tag(sql, i) {
                let start = i;
                let body_start = i + tag.len();
                i = match sql[body_start..].find(tag) {
                    Some(rel) => body_start + rel + tag.len(),
                    None => bytes.len(),
                };
                blank_range_preserving_newlines(&mut out, start, i);
                continue;
            }
        }

        i += 1;
    }

    String::from_utf8(out).expect("SQL remains valid UTF-8 after ASCII blanking")
}
