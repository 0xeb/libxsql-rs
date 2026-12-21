// Copyright (c) 2024-2026 Elias Bachaalany
// SPDX-License-Identifier: LicenseRef-Human-Origin-Source-1.0
//
// This file is licensed under the Human-Origin Source License v1.0.
// See LICENSE.

//! HTTP server startup and status banners.

use super::url_host::{format_connect_url_host, format_url_host};

/// Render the multi-line HTTP server startup banner (URL, endpoint listing, curl
/// example, and `stop_hint`).
///
/// The tool name is shown on the `GET /` landing page (see
/// [`crate::thinclient::HttpQueryServerConfig::tool_name`]), not in this banner —
/// matching the C++ reference.
pub fn format_http_info(port: u16, bind_addr: &str, stop_hint: &str) -> String {
    let rendered_host = format_url_host(bind_addr);
    let connect_host = format_connect_url_host(bind_addr);
    format!(
        "HTTP server started on port {port}\n\
         URL: http://{rendered_host}:{port}\n\n\
         Endpoints:\n\
         \x20 GET  /help     - API documentation\n\
         \x20 POST /query    - Execute SQL query\n\
         \x20 GET  /status   - Health check\n\
         \x20 POST /shutdown - Stop server\n\n\
         Example:\n\
         \x20 curl -X POST http://{connect_host}:{port}/query --data-binary \"SELECT name FROM sqlite_master WHERE type='table' LIMIT 10\"\n\n\
         {stop_hint}\n"
    )
}

/// [`format_http_info`] with the bind address fixed to `127.0.0.1`.
pub fn format_http_info_default(port: u16, stop_hint: &str) -> String {
    format_http_info(port, "127.0.0.1", stop_hint)
}

/// Render a one/two-line status string reporting whether the HTTP server is
/// running and, if so, its URL.
pub fn format_http_status(port: u16, running: bool, bind_addr: &str) -> String {
    let rendered_host = format_url_host(bind_addr);
    if running {
        format!("HTTP server running on port {port}\nURL: http://{rendered_host}:{port}\n")
    } else {
        "HTTP server not running\nUse '.http start' to start\n".to_string()
    }
}

/// [`format_http_status`] with the bind address fixed to `127.0.0.1`.
pub fn format_http_status_default(port: u16, running: bool) -> String {
    format_http_status(port, running, "127.0.0.1")
}
