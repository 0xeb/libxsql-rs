// Copyright (c) 2024-2026 Elias Bachaalany
// SPDX-License-Identifier: LicenseRef-Human-Origin-Source-1.0
//
// This file is licensed under the Human-Origin Source License v1.0.
// See LICENSE.

//! Validated provider-owned JSON metadata attached to buffered statement results.
//!
//! Mirrors C++ `xsql::StatementExtensions` (`statement_extensions.hpp`).

#[cfg(any(feature = "serde", feature = "thinclient"))]
use serde_json::{Map, Value};
#[cfg(any(feature = "serde", feature = "thinclient"))]
use std::sync::Arc;

/// Maximum serialized JSON size permitted across all extension namespaces.
pub const STATEMENT_EXTENSIONS_MAX_BYTES: usize = 65536;
/// Maximum number of extension namespaces in one [`StatementExtensions`] store.
pub const STATEMENT_EXTENSIONS_MAX_NAMESPACES: usize = 16;
/// Maximum JSON nesting depth permitted (root object is depth 1).
pub const STATEMENT_EXTENSIONS_MAX_DEPTH: usize = 16;
/// Maximum total JSON nodes (values and containers, including root) permitted.
pub const STATEMENT_EXTENSIONS_MAX_NODES: usize = 4096;

/// Validate an extension namespace name: `[A-Za-z][A-Za-z0-9_.-]*\.v[1-9][0-9]*`
/// with length `<= 128`.
#[cfg(any(feature = "serde", feature = "thinclient"))]
pub(crate) fn is_valid_extension_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    if bytes.is_empty() || bytes.len() > 128 || !bytes[0].is_ascii_alphabetic() {
        return false;
    }
    if !bytes
        .iter()
        .all(|&b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
    {
        return false;
    }
    let Some(version) = name.rfind(".v") else {
        return false;
    };
    if version + 2 >= bytes.len() || !(b'1'..=b'9').contains(&bytes[version + 2]) {
        return false;
    }
    bytes[version + 3..].iter().all(u8::is_ascii_digit)
}

/// Verify depth, node count, string/key byte budget, and finite numbers.
#[cfg(any(feature = "serde", feature = "thinclient"))]
pub(crate) fn is_bounded_extension_json(
    value: &Value,
    depth: usize,
    nodes: &mut usize,
    bytes: &mut usize,
) -> bool {
    if depth > STATEMENT_EXTENSIONS_MAX_DEPTH {
        return false;
    }
    *nodes += 1;
    if *nodes > STATEMENT_EXTENSIONS_MAX_NODES {
        return false;
    }
    match value {
        Value::Null | Value::Bool(_) => true,
        Value::Number(num) => num.as_f64().is_none_or(f64::is_finite),
        Value::String(s) => {
            if s.len() > STATEMENT_EXTENSIONS_MAX_BYTES - *bytes {
                return false;
            }
            *bytes += s.len();
            true
        }
        Value::Array(items) => items
            .iter()
            .all(|child| is_bounded_extension_json(child, depth + 1, nodes, bytes)),
        Value::Object(map) => {
            for (k, v) in map {
                if k.len() > STATEMENT_EXTENSIONS_MAX_BYTES - *bytes {
                    return false;
                }
                *bytes += k.len();
                if !is_bounded_extension_json(v, depth + 1, nodes, bytes) {
                    return false;
                }
            }
            true
        }
    }
}

/// Opaque provider-owned JSON object metadata owned by one buffered statement
/// result.
///
/// Enforces versioned namespace names (positive `.vN` suffix), at most 16
/// namespaces, 64 KiB of serialized JSON, 16 nesting levels, and 4096 JSON
/// nodes. When neither `serde` nor `thinclient` is enabled, this type is a
/// zero-sized empty placeholder so [`crate::StatementResult`] keeps an
/// identical field layout across Cargo feature combinations.
#[cfg(any(feature = "serde", feature = "thinclient"))]
#[derive(Clone, Debug)]
pub struct StatementExtensions {
    values: Value,
    frozen: Option<Arc<Value>>,
}

#[cfg(any(feature = "serde", feature = "thinclient"))]
impl Default for StatementExtensions {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(any(feature = "serde", feature = "thinclient"))]
impl PartialEq for StatementExtensions {
    fn eq(&self, other: &Self) -> bool {
        self.value() == other.value()
    }
}

#[cfg(any(feature = "serde", feature = "thinclient"))]
impl StatementExtensions {
    /// Maximum serialized JSON byte limit (64 KiB).
    pub const MAX_BYTES: usize = STATEMENT_EXTENSIONS_MAX_BYTES;

    /// Create an empty mutable extension store.
    pub fn new() -> Self {
        Self {
            values: Value::Object(Map::new()),
            frozen: None,
        }
    }

    /// Returns `true` when no extension namespaces are set.
    pub fn is_empty(&self) -> bool {
        self.value().as_object().is_none_or(Map::is_empty)
    }

    /// Alias for [`Self::is_empty`], matching C++ `StatementExtensions::empty()`.
    pub fn empty(&self) -> bool {
        self.is_empty()
    }

    /// Returns `true` if this store holds immutable frozen extensions.
    pub fn is_frozen(&self) -> bool {
        self.frozen.is_some()
    }

    /// Borrow the underlying JSON object mapping namespace -> JSON object value.
    pub fn value(&self) -> &Value {
        match &self.frozen {
            Some(frozen) => frozen.as_ref(),
            None => &self.values,
        }
    }

    /// Insert or replace one versioned extension namespace transactionally.
    ///
    /// On error, leaves existing metadata untouched and returns a diagnostic.
    pub fn set(&mut self, name: &str, value: Value) -> std::result::Result<(), String> {
        if self.frozen.is_some() {
            return Err("frozen statement extensions cannot be changed".to_string());
        }
        if !is_valid_extension_name(name) || !value.is_object() {
            return Err(
                "statement extensions require a versioned namespace and object value".to_string(),
            );
        }
        let existing_len = self.values.as_object().map_or(0, Map::len);
        let already_present = self
            .values
            .as_object()
            .is_some_and(|map| map.contains_key(name));
        if !already_present && existing_len >= STATEMENT_EXTENSIONS_MAX_NAMESPACES {
            return Err("statement extensions exceed namespace limit".to_string());
        }
        let mut nodes = 0usize;
        let mut bytes = 0usize;
        if !is_bounded_extension_json(&value, 2, &mut nodes, &mut bytes) {
            return Err(
                "statement extensions exceed depth/node limits or contain non-JSON values"
                    .to_string(),
            );
        }
        let mut candidate = self.values.clone();
        if let Value::Object(map) = &mut candidate {
            map.insert(name.to_string(), value);
        }
        let mut total_nodes = 0usize;
        let mut total_bytes = 0usize;
        if !is_bounded_extension_json(&candidate, 1, &mut total_nodes, &mut total_bytes) {
            return Err("statement extensions exceed size/complexity limit".to_string());
        }
        let serialized = serde_json::to_string(&candidate)
            .map_err(|_| "statement extensions contain invalid JSON text".to_string())?;
        if serialized.len() > Self::MAX_BYTES {
            return Err("statement extensions exceed size/complexity limit".to_string());
        }
        self.values = candidate;
        Ok(())
    }

    /// Adopt immutable frozen storage into an empty, non-frozen destination.
    pub(crate) fn adopt_frozen_arc(&mut self, frozen: Arc<Value>) -> bool {
        if self.frozen.is_some() || !self.is_empty() {
            return false;
        }
        self.values = Value::Null;
        self.frozen = Some(frozen);
        true
    }
}

/// Empty placeholder [`StatementExtensions`] when neither `serde` nor
/// `thinclient` is enabled, keeping [`crate::StatementResult`] Cargo-additive.
#[cfg(not(any(feature = "serde", feature = "thinclient")))]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StatementExtensions {
    _private: (),
}

#[cfg(not(any(feature = "serde", feature = "thinclient")))]
impl StatementExtensions {
    /// Maximum serialized JSON byte limit (64 KiB).
    pub const MAX_BYTES: usize = STATEMENT_EXTENSIONS_MAX_BYTES;

    /// Create an empty extension store.
    pub fn new() -> Self {
        Self { _private: () }
    }

    /// Returns `true` when no extension namespaces are set.
    pub fn is_empty(&self) -> bool {
        true
    }

    /// Alias for [`Self::is_empty`], matching C++ `StatementExtensions::empty()`.
    pub fn empty(&self) -> bool {
        true
    }

    /// Returns `true` if this store holds immutable frozen extensions.
    pub fn is_frozen(&self) -> bool {
        false
    }
}
