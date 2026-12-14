// Copyright (c) 2024-2026 Elias Bachaalany
// SPDX-License-Identifier: LicenseRef-Human-Origin-Source-1.0
//
// This file is licensed under the Human-Origin Source License v1.0.
// See LICENSE.

//! Safe single-statement SQL preflight helpers (mirrors C++ `detail/statement_sql.hpp`).

use libsqlite3_sys as ffi;
use std::ffi::CString;

/// Skip leading SQL whitespace, semicolons, UTF-8 BOMs, and line/block comments.
pub(crate) fn skip_prepared_sql_trivia(sql: &str, mut pos: usize) -> usize {
    let bytes = sql.as_bytes();
    while pos < bytes.len() {
        let b = bytes[pos];
        if matches!(b, b' ' | b'\t' | b'\r' | b'\n' | b'\x0c' | b';') {
            pos += 1;
        } else if bytes[pos..].starts_with(b"\xEF\xBB\xBF") {
            pos += 3;
        } else if bytes[pos..].starts_with(b"--") {
            pos = match bytes[pos + 2..].iter().position(|&c| c == b'\n') {
                Some(offset) => pos + 2 + offset + 1,
                None => bytes.len(),
            };
        } else if bytes[pos..].starts_with(b"/*") {
            pos = match sql[pos + 2..].find("*/") {
                Some(offset) => pos + 2 + offset + 2,
                None => bytes.len(),
            };
        } else {
            break;
        }
    }
    pos
}

fn is_id_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'$' || b >= 0x80
}

fn is_space_byte(b: u8) -> bool {
    matches!(b, b' ' | b'\t' | b'\r' | b'\n' | b'\x0c')
}

/// Returns `true` when `sql` starts with `PRAGMA` (optionally wrapped in
/// `EXPLAIN` or `EXPLAIN QUERY PLAN`).
pub(crate) fn prepared_sql_is_pragma(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    let mut pos = 0usize;
    let mut next_token = || -> String {
        pos = skip_prepared_sql_trivia(sql, pos);
        let start = pos;
        while pos < bytes.len() && is_id_byte(bytes[pos]) {
            pos += 1;
        }
        sql[start..pos].to_ascii_lowercase()
    };
    let mut word = next_token();
    if word == "explain" {
        word = next_token();
        if word == "query" {
            if next_token() != "plan" {
                return false;
            }
            word = next_token();
        }
    }
    word == "pragma"
}

fn sqlite_complete_bytes(sql: &str) -> bool {
    let Ok(cstr) = CString::new(sql) else {
        return false;
    };
    unsafe { ffi::sqlite3_complete(cstr.as_ptr()) != 0 }
}

/// Validate and extract exactly one non-PRAGMA, NUL-free SQL statement without
/// preparing it (PRAGMAs can have prepare-time side effects).
pub(crate) fn collect_safe_prepared_statement(
    sql: &str,
    interrupted: Option<&dyn Fn() -> bool>,
) -> std::result::Result<String, String> {
    if sql.as_bytes().contains(&0) {
        return Err("Prepared SQL cannot contain NUL bytes".to_string());
    }
    if prepared_sql_is_pragma(sql) {
        return Err("Prepared SQL does not support PRAGMA statements".to_string());
    }
    let start = skip_prepared_sql_trivia(sql, 0);
    if start == sql.len() {
        return Err("Prepared SQL requires exactly one statement".to_string());
    }
    let bytes = sql.as_bytes();
    let mut completion_sql = String::with_capacity(sql.len() - start);
    let mut i = start;
    while i < bytes.len() {
        if interrupted.is_some_and(|check| check()) {
            return Err("Statement preflight interrupted".to_string());
        }
        let begin = i;
        let b = bytes[i];
        let mut parameter = false;
        if matches!(b, b'$' | b':' | b'@' | b'#') {
            parameter = true;
            i += 1;
            let mut names = 0usize;
            while i < bytes.len() {
                if is_id_byte(bytes[i]) {
                    names += 1;
                    i += 1;
                } else if bytes[i..].starts_with(b"::") {
                    i += 2;
                } else if bytes[i] == b'(' && names > 0 {
                    i += 1;
                    while i < bytes.len() && !is_space_byte(bytes[i]) && bytes[i] != b')' {
                        i += 1;
                    }
                    if i == bytes.len() || bytes[i] != b')' {
                        return Err("Invalid prepared SQL parameter token".to_string());
                    }
                    i += 1;
                    break;
                } else {
                    break;
                }
            }
            if names == 0 {
                return Err("Invalid prepared SQL parameter token".to_string());
            }
        } else if is_id_byte(b) {
            i += 1;
            while i < bytes.len() && is_id_byte(bytes[i]) {
                i += 1;
            }
        } else if matches!(b, b'\'' | b'"' | b'`' | b'[') {
            let close = if b == b'[' { b']' } else { b };
            i += 1;
            while i < bytes.len() {
                let ch = bytes[i];
                i += 1;
                if ch != close {
                    continue;
                }
                if close != b']' && i < bytes.len() && bytes[i] == close {
                    i += 1;
                } else {
                    break;
                }
            }
        } else if bytes[i..].starts_with(b"--") {
            i = match bytes[i + 2..].iter().position(|&c| c == b'\n') {
                Some(offset) => i + 2 + offset + 1,
                None => bytes.len(),
            };
        } else if bytes[i..].starts_with(b"/*") {
            i = match sql[i + 2..].find("*/") {
                Some(offset) => i + 2 + offset + 2,
                None => bytes.len(),
            };
        } else {
            i += 1;
        }
        if parameter {
            completion_sql.push('?');
        } else {
            completion_sql.push_str(&sql[begin..i]);
        }
        if b == b';' && sqlite_complete_bytes(&completion_sql) {
            if skip_prepared_sql_trivia(sql, i) != sql.len() {
                return Err("Prepared SQL requires exactly one statement".to_string());
            }
            return Ok(sql[start..i].to_string());
        }
    }
    Ok(sql[start..].to_string())
}
