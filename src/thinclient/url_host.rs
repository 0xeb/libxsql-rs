// Copyright (c) 2024-2026 Elias Bachaalany
// SPDX-License-Identifier: LicenseRef-Human-Origin-Source-1.0
//
// This file is licensed under the Human-Origin Source License v1.0.
// See LICENSE.

//! Render a bind address as the host part of an `http://` URL. Shared by the
//! HTTP server, the client and the banners.

/// Return `host` unchanged, or `127.0.0.1` if it is empty.
pub fn normalize_url_host(host: &str) -> String {
    if host.is_empty() {
        "127.0.0.1".to_string()
    } else {
        host.to_string()
    }
}

/// Normalize `host` and wrap bare IPv6 literals in `[...]` for use in a URL.
pub fn format_url_host(host: &str) -> String {
    let normalized = normalize_url_host(host);
    if normalized.contains(':') && !normalized.starts_with('[') {
        format!("[{normalized}]")
    } else {
        normalized
    }
}

/// The host a client should dial to reach a server bound to `bind_host`,
/// rendered for a URL. A wildcard bind (`0.0.0.0`, `::`) accepts connections
/// but is not a dialable address (curl on Windows refuses both), so it is
/// advertised as the matching loopback; every other host goes through
/// [`format_url_host`].
pub fn format_connect_url_host(bind_host: &str) -> String {
    match normalize_url_host(bind_host).as_str() {
        "0.0.0.0" => "127.0.0.1".to_string(),
        "::" | "[::]" => "[::1]".to_string(),
        host => format_url_host(host),
    }
}
