// Copyright (c) 2024-2026 Elias Bachaalany
// SPDX-License-Identifier: LicenseRef-Human-Origin-Source-1.0
//
// This file is licensed under the Human-Origin Source License v1.0.
// See LICENSE.

//! Prepare-only SQL statement access inspection (mirrors C++ `statement_inspection.hpp`).

use libsqlite3_sys as ffi;
use std::ffi::CStr;
use std::os::raw::{c_char, c_int};
use std::sync::Arc;

/// High-level category of a SQLite authorizer action observed during prepare.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Hash)]
pub enum StatementAccessKind {
    /// Table/column read (`SQLITE_READ`).
    Read,
    /// Table insert (`SQLITE_INSERT`).
    Insert,
    /// Table/column update (`SQLITE_UPDATE`).
    Update,
    /// Table delete (`SQLITE_DELETE`).
    Delete,
    /// SQL function invocation (`SQLITE_FUNCTION`).
    Function,
    /// Schema DDL/analysis action (`CREATE`/`DROP`/`ALTER`/`REINDEX`/`ANALYZE`).
    Schema,
    /// Session/transaction/attachment/pragma control action.
    Control,
    /// Any unrecognized SQLite authorizer action code.
    #[default]
    Unknown,
}

/// One resolved authorizer event observed while preparing a statement.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct StatementAccess {
    /// Classified access kind.
    pub kind: StatementAccessKind,
    /// Raw SQLite authorizer action code (`SQLITE_READ`, etc.).
    pub sqlite_action: i32,
    /// Database/schema name (e.g. `"main"`, `"temp"`), or empty if absent.
    pub schema: String,
    /// Target table, function, or schema object name.
    pub object: String,
    /// Column name (for `Read`/`Update`), or empty.
    pub column: String,
    /// Additional schema argument when supplied by SQLite.
    pub argument: String,
    /// Innermost view or trigger origin when SQLite supplies it.
    pub origin: String,
}

/// Allowed table verbs for one `(schema, table)` entry in [`StatementAccessPolicy`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StatementTablePermission {
    /// Schema name (case-insensitive ASCII match; defaults to `"main"`).
    pub schema: String,
    /// Table name (case-insensitive ASCII match).
    pub table: String,
    /// Allow `SELECT`/read access (defaults to `true`).
    pub read: bool,
    /// Allow `INSERT` access (defaults to `false`).
    pub insert: bool,
    /// Allow `UPDATE` access (defaults to `false`).
    pub update: bool,
    /// Allow `DELETE` access (defaults to `false`).
    pub delete: bool,
}

impl Default for StatementTablePermission {
    fn default() -> Self {
        Self {
            schema: "main".to_string(),
            table: String::new(),
            read: true,
            insert: false,
            update: false,
            delete: false,
        }
    }
}

/// Explicit allowlist enforced during [`crate::Database::inspect_statement`].
///
/// An empty policy permits no table or function access. Schema, control, and
/// unknown actions are always denied by a policy.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct StatementAccessPolicy {
    /// Permitted table accesses by schema and verb.
    pub tables: Vec<StatementTablePermission>,
    /// Permitted SQL function names (case-insensitive ASCII match).
    pub functions: Vec<String>,
}

/// Controls and bounds for [`crate::Database::inspect_statement`].
#[derive(Clone)]
pub struct StatementInspectionOptions {
    /// Optional access policy. When `None`, inspection describes all accesses;
    /// when `Some`, unlisted tables/functions and all schema/control/unknown
    /// actions are denied.
    pub policy: Option<StatementAccessPolicy>,
    /// Maximum input SQL size in bytes (default 65,536).
    pub max_sql_bytes: usize,
    /// Maximum captured authorizer events (default 256).
    pub max_events: usize,
    /// Maximum cumulative captured string bytes across all events (default 65,536).
    pub max_text_bytes: usize,
    /// Cooperative deadline in milliseconds (`0` disables this inspection's deadline;
    /// default 1,000).
    pub timeout_ms: i32,
    /// Optional cooperative cancellation predicate.
    pub should_cancel: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
}

impl Default for StatementInspectionOptions {
    fn default() -> Self {
        Self {
            policy: None,
            max_sql_bytes: 65536,
            max_events: 256,
            max_text_bytes: 65536,
            timeout_ms: 1000,
            should_cancel: None,
        }
    }
}

impl std::fmt::Debug for StatementInspectionOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StatementInspectionOptions")
            .field("policy", &self.policy)
            .field("max_sql_bytes", &self.max_sql_bytes)
            .field("max_events", &self.max_events)
            .field("max_text_bytes", &self.max_text_bytes)
            .field("timeout_ms", &self.timeout_ms)
            .field(
                "should_cancel",
                &self.should_cancel.as_ref().map(|_| "<fn>"),
            )
            .finish()
    }
}

/// Result of a prepare-only [`crate::Database::inspect_statement`] call.
///
/// Only `complete == true` is a proof; partial traces on denial, errors,
/// interruption, or exhausted bounds must never authorize execution.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct StatementInspection {
    /// `true` only when one complete statement prepared and finalized cleanly
    /// within all bounds and policy rules.
    pub complete: bool,
    /// SQLite's `sqlite3_stmt_readonly` flag (not a function-purity guarantee).
    pub readonly: bool,
    /// Captured authorizer events in observation order.
    pub accesses: Vec<StatementAccess>,
    /// Error message when `complete` is `false`, empty on success.
    pub error: String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum InspectionFailure {
    None,
    Denied,
    Limit,
    Unknown,
    Exception,
}

pub(crate) struct StatementInspectionCapture<'a> {
    pub(crate) options: &'a StatementInspectionOptions,
    pub(crate) result: &'a mut StatementInspection,
    pub(crate) text_bytes: usize,
    pub(crate) failure: InspectionFailure,
}

impl<'a> StatementInspectionCapture<'a> {
    pub(crate) fn new(
        options: &'a StatementInspectionOptions,
        result: &'a mut StatementInspection,
    ) -> Self {
        Self {
            options,
            result,
            text_bytes: 0,
            failure: InspectionFailure::None,
        }
    }

    fn allowed(&self, access: &StatementAccess) -> bool {
        let Some(policy) = self.options.policy.as_ref() else {
            return access.kind != StatementAccessKind::Unknown;
        };
        if access.kind == StatementAccessKind::Function {
            return policy
                .functions
                .iter()
                .any(|name| name.eq_ignore_ascii_case(&access.object));
        }
        for table in &policy.tables {
            if !table.schema.eq_ignore_ascii_case(&access.schema)
                || !table.table.eq_ignore_ascii_case(&access.object)
            {
                continue;
            }
            let permitted = match access.kind {
                StatementAccessKind::Read => table.read,
                StatementAccessKind::Insert => table.insert,
                StatementAccessKind::Update => table.update,
                StatementAccessKind::Delete => table.delete,
                _ => false,
            };
            if permitted {
                return true;
            }
        }
        false
    }

    pub(crate) unsafe fn authorize(
        &mut self,
        action: c_int,
        a1: *const c_char,
        a2: *const c_char,
        mut schema: *const c_char,
        origin: *const c_char,
    ) -> c_int {
        if self.failure != InspectionFailure::None {
            return ffi::SQLITE_DENY;
        }
        if action == ffi::SQLITE_SELECT || action == ffi::SQLITE_RECURSIVE {
            return ffi::SQLITE_OK;
        }
        let mut kind = StatementAccessKind::Unknown;
        let mut object = a1;
        let mut column: *const c_char = std::ptr::null();
        let mut argument: *const c_char = std::ptr::null();
        match action {
            ffi::SQLITE_READ => {
                kind = StatementAccessKind::Read;
                column = a2;
            }
            ffi::SQLITE_INSERT => kind = StatementAccessKind::Insert,
            ffi::SQLITE_UPDATE => {
                kind = StatementAccessKind::Update;
                column = a2;
            }
            ffi::SQLITE_DELETE => kind = StatementAccessKind::Delete,
            ffi::SQLITE_FUNCTION => {
                kind = StatementAccessKind::Function;
                object = a2;
            }
            ffi::SQLITE_CREATE_INDEX
            | ffi::SQLITE_CREATE_TABLE
            | ffi::SQLITE_CREATE_TEMP_INDEX
            | ffi::SQLITE_CREATE_TEMP_TABLE
            | ffi::SQLITE_CREATE_TEMP_TRIGGER
            | ffi::SQLITE_CREATE_TEMP_VIEW
            | ffi::SQLITE_CREATE_TRIGGER
            | ffi::SQLITE_CREATE_VIEW
            | ffi::SQLITE_DROP_INDEX
            | ffi::SQLITE_DROP_TABLE
            | ffi::SQLITE_DROP_TEMP_INDEX
            | ffi::SQLITE_DROP_TEMP_TABLE
            | ffi::SQLITE_DROP_TEMP_TRIGGER
            | ffi::SQLITE_DROP_TEMP_VIEW
            | ffi::SQLITE_DROP_TRIGGER
            | ffi::SQLITE_DROP_VIEW
            | ffi::SQLITE_REINDEX
            | ffi::SQLITE_ANALYZE
            | ffi::SQLITE_CREATE_VTABLE
            | ffi::SQLITE_DROP_VTABLE => {
                kind = StatementAccessKind::Schema;
                argument = a2;
            }
            ffi::SQLITE_ALTER_TABLE => {
                kind = StatementAccessKind::Schema;
                schema = a1;
                object = a2;
            }
            ffi::SQLITE_PRAGMA
            | ffi::SQLITE_TRANSACTION
            | ffi::SQLITE_ATTACH
            | ffi::SQLITE_DETACH
            | ffi::SQLITE_SAVEPOINT => {
                kind = StatementAccessKind::Control;
                if action != ffi::SQLITE_TRANSACTION && action != ffi::SQLITE_SAVEPOINT {
                    object = std::ptr::null();
                }
            }
            _ => {
                object = std::ptr::null();
            }
        }
        if self.result.accesses.len() >= self.options.max_events {
            self.failure = InspectionFailure::Limit;
            return ffi::SQLITE_DENY;
        }

        let mut remaining = self.options.max_text_bytes.saturating_sub(self.text_bytes);
        for ptr in [schema, object, column, argument, origin] {
            if !ptr.is_null() {
                let len = unsafe { CStr::from_ptr(ptr) }.to_bytes().len();
                if len > remaining {
                    self.failure = InspectionFailure::Limit;
                    return ffi::SQLITE_DENY;
                }
                remaining -= len;
            }
        }
        self.text_bytes = self.options.max_text_bytes - remaining;

        let to_str = |ptr: *const c_char| -> String {
            if ptr.is_null() {
                String::new()
            } else {
                unsafe { CStr::from_ptr(ptr) }
                    .to_string_lossy()
                    .into_owned()
            }
        };
        let schema_s = to_str(schema);
        let object_s = to_str(object);
        let column_s = to_str(column);
        let argument_s = to_str(argument);
        let origin_s = to_str(origin);

        let access = StatementAccess {
            kind,
            sqlite_action: action,
            schema: schema_s,
            object: object_s,
            column: column_s,
            argument: argument_s,
            origin: origin_s,
        };
        let ok = action != ffi::SQLITE_PRAGMA && self.allowed(&access);
        self.result.accesses.push(access);
        if !ok {
            self.failure = if kind == StatementAccessKind::Unknown {
                InspectionFailure::Unknown
            } else {
                InspectionFailure::Denied
            };
            return ffi::SQLITE_DENY;
        }
        ffi::SQLITE_OK
    }
}
