// Copyright (c) 2024-2026 Elias Bachaalany
// SPDX-License-Identifier: LicenseRef-Human-Origin-Source-1.0
//
// This file is licensed under the Human-Origin Source License v1.0.
// See LICENSE.

//! Bound HTTP query parameter codec and request envelope builders.
//!
//! Mirrors C++ `query_parameters.hpp` and `bound_query_request.hpp`.

use crate::{Error, OwnedValue, Result};
use serde_json::{Map, Value, json};

/// Wire protocol identifier for bound HTTP queries.
pub const BOUND_QUERY_PROTOCOL: &str = "xsql.bound-query.v1";

/// Optional fields for [`make_bound_query_request`].
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct BoundQueryRequestOptions {
    /// Optional opaque nonempty expected source token.
    pub expected_source: Option<String>,
    /// Optional `include_sql` boolean flag.
    pub include_sql: Option<bool>,
}

const BASE64_ALPHABET: &[u8; 64] =
    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

const BASE64_DECODE: [i8; 256] = {
    let mut table = [-1i8; 256];
    let mut i = 0usize;
    while i < 64 {
        table[BASE64_ALPHABET[i] as usize] = i as i8;
        i += 1;
    }
    table
};

pub(crate) fn encode_base64(bytes: &[u8]) -> String {
    let groups = bytes.len().div_ceil(3);
    let mut out = String::with_capacity(groups * 4);
    for chunk in bytes.chunks(3) {
        let a = u32::from(chunk[0]);
        let b = if chunk.len() > 1 {
            u32::from(chunk[1])
        } else {
            0
        };
        let c = if chunk.len() > 2 {
            u32::from(chunk[2])
        } else {
            0
        };
        out.push(BASE64_ALPHABET[(a >> 2) as usize] as char);
        out.push(BASE64_ALPHABET[(((a & 3) << 4) | (b >> 4)) as usize] as char);
        out.push(if chunk.len() > 1 {
            BASE64_ALPHABET[(((b & 15) << 2) | (c >> 6)) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            BASE64_ALPHABET[(c & 63) as usize] as char
        } else {
            '='
        });
    }
    out
}

pub(crate) fn decode_base64(value: &str) -> Result<Vec<u8>> {
    let raw = value.as_bytes();
    if !raw.len().is_multiple_of(4) {
        return Err(Error::Message("invalid base64 parameter".to_string()));
    }
    let mut bytes = Vec::with_capacity((raw.len() / 4) * 3);
    let mut i = 0usize;
    while i < raw.len() {
        let mut word = 0u32;
        let mut padding = 0u32;
        for j in 0..4 {
            let c = raw[i + j];
            if c == b'=' {
                if i + 4 != raw.len() || j < 2 {
                    return Err(Error::Message("invalid base64 parameter".to_string()));
                }
                padding += 1;
                word <<= 6;
            } else {
                let digit = BASE64_DECODE[c as usize];
                if padding > 0 || digit < 0 {
                    return Err(Error::Message("invalid base64 parameter".to_string()));
                }
                word = (word << 6) | (digit as u32);
            }
        }
        if padding > 2
            || (padding == 2 && (word & 0xffff) != 0)
            || (padding == 1 && (word & 0xff) != 0)
        {
            return Err(Error::Message("invalid base64 parameter".to_string()));
        }
        bytes.push((word >> 16) as u8);
        if padding < 2 {
            bytes.push((word >> 8) as u8);
        }
        if padding == 0 {
            bytes.push(word as u8);
        }
        i += 4;
    }
    Ok(bytes)
}

fn format_float64(value: f64) -> Result<String> {
    if !value.is_finite() {
        return Err(Error::Message(
            "float64 parameter must be finite".to_string(),
        ));
    }
    if value == 0.0 {
        return Ok(if value.is_sign_negative() {
            "-0".to_string()
        } else {
            "0".to_string()
        });
    }
    Ok(value.to_string())
}

/// Encode owned query parameters into the `xsql.bound-query.v1` JSON array.
pub fn encode_query_parameters(params: &[OwnedValue]) -> Result<Value> {
    let mut out = Vec::with_capacity(params.len());
    for param in params {
        let item = match param {
            OwnedValue::Null => json!({ "type": "null" }),
            OwnedValue::Integer(n) => json!({ "type": "int64", "value": n.to_string() }),
            OwnedValue::Real(f) => json!({ "type": "float64", "value": format_float64(*f)? }),
            OwnedValue::Text(s) => json!({ "type": "text", "value": s }),
            OwnedValue::Blob(b) => json!({ "type": "blob", "base64": encode_base64(b) }),
        };
        out.push(item);
    }
    Ok(Value::Array(out))
}

/// Decode a `xsql.bound-query.v1` JSON parameter array into typed [`OwnedValue`]s
/// without evaluating SQL or leaking supplied parameter values in diagnostics.
pub fn decode_query_parameters(params: &Value) -> Result<Vec<OwnedValue>> {
    let Some(array) = params.as_array() else {
        return Err(Error::Message("params must be an array".to_string()));
    };
    let mut out = Vec::with_capacity(array.len());
    for entry in array {
        let Some(obj) = entry.as_object() else {
            return Err(Error::Message("parameter requires a type".to_string()));
        };
        let Some(kind) = obj.get("type").and_then(Value::as_str) else {
            return Err(Error::Message("parameter requires a type".to_string()));
        };
        if kind == "null" {
            if obj.len() != 1 {
                return Err(Error::Message(
                    "null parameter has extra fields".to_string(),
                ));
            }
            out.push(OwnedValue::Null);
            continue;
        }
        let key = if kind == "blob" { "base64" } else { "value" };
        let Some(raw) = obj.get(key).and_then(Value::as_str) else {
            return Err(Error::Message(
                "parameter requires exactly one string value".to_string(),
            ));
        };
        if obj.len() != 2 {
            return Err(Error::Message(
                "parameter requires exactly one string value".to_string(),
            ));
        }
        match kind {
            "text" => out.push(OwnedValue::Text(raw.to_string())),
            "int64" => {
                if raw.is_empty()
                    || raw.starts_with('+')
                    || raw.bytes().any(|b| b.is_ascii_whitespace())
                {
                    return Err(Error::Message("invalid int64 parameter".to_string()));
                }
                let parsed = raw
                    .parse::<i64>()
                    .map_err(|_| Error::Message("invalid int64 parameter".to_string()))?;
                out.push(OwnedValue::Integer(parsed));
            }
            "float64" => {
                if raw.is_empty()
                    || raw.starts_with('+')
                    || raw.bytes().any(|b| b.is_ascii_whitespace())
                {
                    return Err(Error::Message("invalid float64 parameter".to_string()));
                }
                let parsed = raw
                    .parse::<f64>()
                    .map_err(|_| Error::Message("invalid float64 parameter".to_string()))?;
                let sig = raw.split(['e', 'E']).next().unwrap_or("");
                let nonzero_sig = sig.bytes().any(|b| (b'1'..=b'9').contains(&b));
                if !parsed.is_finite() || (nonzero_sig && parsed == 0.0) {
                    return Err(Error::Message("invalid float64 parameter".to_string()));
                }
                out.push(OwnedValue::Real(parsed));
            }
            "blob" => {
                out.push(OwnedValue::Blob(decode_base64(raw)?));
            }
            _ => {
                return Err(Error::Message("unsupported parameter type".to_string()));
            }
        }
    }
    Ok(out)
}

/// Build a canonical `xsql.bound-query.v1` JSON request object.
///
/// An explicit empty `params` slice still selects the bound protocol. SQL is
/// preserved verbatim (not parsed or admitted here).
pub fn make_bound_query_request(
    sql: &str,
    params: &[OwnedValue],
    options: &BoundQueryRequestOptions,
) -> Result<Value> {
    let mut map = Map::new();
    map.insert(
        "protocol".to_string(),
        Value::String(BOUND_QUERY_PROTOCOL.to_string()),
    );
    map.insert("sql".to_string(), Value::String(sql.to_string()));
    map.insert("params".to_string(), encode_query_parameters(params)?);
    if let Some(expected_source) = options.expected_source.as_ref() {
        if expected_source.is_empty() {
            return Err(Error::Message(
                "expected source must be nonempty".to_string(),
            ));
        }
        map.insert(
            "expected_source".to_string(),
            Value::String(expected_source.clone()),
        );
    }
    if let Some(include_sql) = options.include_sql {
        map.insert("include_sql".to_string(), Value::Bool(include_sql));
    }
    Ok(Value::Object(map))
}
