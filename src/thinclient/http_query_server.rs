// Copyright (c) 2024-2026 Elias Bachaalany
// SPDX-License-Identifier: LicenseRef-Human-Origin-Source-1.0
//
// This file is licensed under the Human-Origin Source License v1.0.
// See LICENSE.

use crate::bound_query::{BOUND_QUERY_PROTOCOL, decode_query_parameters};
use crate::statement_sql::collect_safe_prepared_statement;
use crate::{
    Error, Result, ScriptOptions, ScriptResult, json_to_script_result, run_script_with_executor,
    script_result_to_csv, script_result_to_json_with_sql, script_result_to_jsonl,
    script_result_to_text, script_result_to_tsv,
};
use serde_json::{Map, Value, json};
use std::collections::{BTreeMap, VecDeque};
use std::net::{SocketAddr, TcpListener};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};
use tiny_http::{
    Header as TinyHeader, Request as TinyRequest, Response as TinyResponse, Server as TinyServer,
};

use super::clipboard::format_url_host;
use super::compress;
use super::json::{json_error, json_error_with_hint};
use super::streaming::{StreamJob, respond_streaming};
use super::{
    BufferedHttpResponse, BufferedResponseRecoveryFactoryFn, CancelFn, DurationFn, HttpRequest,
    InterruptFn, QueryFn, RouteFn, ScriptExecutorFn, SizeFn, StatementExecutorFn, StatusFn,
    StreamingExecutorFn, bind_address_port, ensure_secure_bind, io_error, split_target,
};

/// HTTP query server settings.
#[derive(Clone)]
pub struct HttpQueryServerConfig {
    /// Tool name reported in `/status` and the `GET /` landing page.
    pub tool_name: String,
    /// Body returned by `GET /help`.
    pub help_text: String,
    /// Address to bind the listener to (default `127.0.0.1`).
    pub bind_address: String,
    /// Port to bind; `0` picks a random free port in `[8100, 8999]`.
    pub port: u16,
    /// Optional auth token required on `/query`, `/cancel`, `/shutdown`, and by
    /// default `/status`.
    pub auth_token: Option<String>,
    /// Allow binding a non-loopback address without an auth token. Default
    /// `false`: [`HttpQueryServer::start`] refuses to bind a public address
    /// unless an auth token is set or this is explicitly enabled. Mirrors the
    /// `ServerConfig` policy so both thinclient servers behave consistently.
    pub allow_insecure_no_auth: bool,
    /// Extra string fields merged into the `/status` JSON object.
    pub status_fields: BTreeMap<String, String>,
    /// Optional callback whose JSON is merge-patched onto the `/status` body.
    pub status_fn: Option<Arc<StatusFn>>,
    /// Require [`Self::auth_token`] on `/status`. Defaults to `true`; set this
    /// explicitly to `false` only for an intentionally public liveness probe.
    pub status_requires_auth: bool,
    /// Additional non-standard routes appended after the built-in routes.
    pub extra_routes: Vec<ExtraRoute>,
    /// When `true`, queries are enqueued for an owner thread instead of run on
    /// the connection thread.
    pub queue_mode: bool,
    /// How long a queued request waits for admission before timing out.
    pub queue_admission_timeout: Duration,
    /// Maximum admitted commands (waiting plus currently processing); `0` means
    /// unbounded.
    pub max_queue: usize,
    /// Optional dynamic override for [`Self::queue_admission_timeout`].
    pub queue_admission_timeout_fn: Option<Arc<DurationFn>>,
    /// Optional dynamic override for [`Self::max_queue`].
    pub max_queue_fn: Option<Arc<SizeFn>>,
    /// Optional callback polled to request a cooperative server shutdown.
    pub interrupt_check: Option<Arc<InterruptFn>>,
    /// Preferred executor: runs a single statement and fills its result. When
    /// set, the server owns multi-statement orchestration
    /// ([`run_script_with_executor`]), option parsing
    /// (`continue_on_error`/`include_sql` from the query string or a JSON body),
    /// and output formatting from the [`ScriptResult`]
    /// — no JSON round-trip. Takes precedence over the `query_fn` passed to
    /// [`HttpQueryServer::new`]. Honors [`Self::queue_mode`].
    pub statement_executor: Option<Arc<StatementExecutorFn>>,
    /// Whole-script executor: the server parses options/format and hands the
    /// entire script to this callback (for batch/atomic semantics where a later
    /// statement must not read stale data after an earlier mutation). The
    /// returned [`ScriptResult`] is formatted by the server. This is the only
    /// executor shape that receives request cancellation through
    /// [`ScriptOptions::should_cancel`].
    /// Takes precedence over [`Self::statement_executor`] and the `query_fn`.
    pub script_executor: Option<Arc<ScriptExecutorFn>>,
    /// When `true` (and [`Self::queue_mode`] is `false`), serialize `/query`
    /// execution under an internal lock so requests run one at a time, honoring
    /// [`Self::max_queue`] (503) and the admission timeout (408). For executors
    /// that are not concurrency-safe yet run on the HTTP worker rather than a
    /// main-thread queue. Ignored when `queue_mode` is `true`.
    pub serialize_requests: bool,
    /// Maximum accepted request-body size in bytes; a request whose
    /// `Content-Length` exceeds this is rejected with `413 Payload Too Large`
    /// before the body is read. `0` disables the limit. Defaults to 64 MiB,
    /// matching the C++ `http_query_server_config::max_request_body_bytes`.
    pub max_request_body_bytes: usize,
    /// Optional out-of-band cancellation hook. `POST /cancel` advances the local
    /// cooperative-cancel epoch first, then calls this so an adapter blocked
    /// inside a downstream call (an RPC to an analysis engine) can forward the
    /// cancellation without waiting for that call to return. An `Err` (or a
    /// panic) turns the reply into `502` naming the failure: the local epoch
    /// moved, but the downstream work may still be running. The hook must be
    /// thread-safe and must not block beyond its own bounded control request.
    ///
    /// Only `POST /cancel` calls it, and only when a
    /// [`Self::script_executor`] is set (otherwise `/cancel` is a 409).
    /// [`HttpQueryServerHandle::cancel`] moves the local epoch only; an
    /// embedder that cancels in-process already owns the downstream side.
    pub cancel_fn: Option<Arc<CancelFn>>,
    /// Optional chunked-response executor, for an engine that can stream a
    /// result row by row with bounded memory instead of building a whole
    /// [`ScriptResult`] first. It receives `(script, options, ndjson, sink)` and
    /// writes its output through the [`StreamSink`](super::StreamSink);
    /// [`crate::stream_database_script_json`] and
    /// [`crate::stream_database_script_ndjson`] fit it directly.
    ///
    /// Used only when a `POST /query` sends `X-XSQL-Stream: 1` (or `true`) for the
    /// JSON envelope streamed row by row, or `X-XSQL-Stream: ndjson` for one JSON
    /// object per line, and only outside [`Self::queue_mode`]. Otherwise the
    /// header is ignored and the request takes the materialized executors. While
    /// streaming, `?format=` must be `json`, or `jsonl` with an `ndjson` stream;
    /// anything else is a 400 before the executor runs. The response is sent
    /// chunked (`application/json` or `application/x-ndjson`), its writes
    /// coalesced into 64 KiB batches ([`super::StreamWriteCoalescer`]), and
    /// [`Self::serialize_requests`] holds its lock until the stream ends.
    /// Takes precedence over every other executor for a streaming request.
    pub streaming_executor: Option<Arc<StreamingExecutorFn>>,
    /// Opt in only when [`Self::script_executor`] forwards
    /// [`ScriptOptions::parameters`] to a prepared-query execution path.
    pub bound_parameters: bool,
    /// Opt in only when [`Self::script_executor`] validates
    /// [`ScriptOptions::expected_source`] against its active source context.
    pub expected_source: bool,
    /// Optional buffered-only response recovery factory invoked before execution
    /// so a caller can retain the [`ScriptResult`] through formatting or
    /// execution errors.
    pub prepare_buffered_response_recovery: Option<Arc<BufferedResponseRecoveryFactoryFn>>,
}

impl Default for HttpQueryServerConfig {
    fn default() -> Self {
        Self {
            tool_name: "xsql".to_string(),
            help_text: "xsql HTTP query server".to_string(),
            bind_address: "127.0.0.1".to_string(),
            // 0 matches the C++ http_query_server_config default: pick a random
            // port from [8100, 8999].
            port: 0,
            auth_token: None,
            allow_insecure_no_auth: false,
            status_fields: BTreeMap::new(),
            status_fn: None,
            status_requires_auth: true,
            extra_routes: Vec::new(),
            queue_mode: false,
            queue_admission_timeout: Duration::from_secs(60),
            max_queue: 0,
            queue_admission_timeout_fn: None,
            max_queue_fn: None,
            interrupt_check: None,
            statement_executor: None,
            script_executor: None,
            serialize_requests: false,
            max_request_body_bytes: 64 * 1024 * 1024,
            cancel_fn: None,
            streaming_executor: None,
            bound_parameters: false,
            expected_source: false,
            prepare_buffered_response_recovery: None,
        }
    }
}

/// Extra HTTP route registered beside the standard query routes.
#[derive(Clone)]
pub struct ExtraRoute {
    /// HTTP method the route matches (e.g. `GET`, `POST`).
    pub method: String,
    /// Request path the route matches (e.g. `/decompile`).
    pub path: String,
    /// `Content-Type` used for the route's successful response.
    pub content_type: String,
    pub(crate) handler: Arc<RouteFn>,
}

impl ExtraRoute {
    /// Build a route for `method`+`path` whose `handler` receives the request
    /// body and returns the response body served with `content_type`.
    pub fn new<F>(
        method: impl Into<String>,
        path: impl Into<String>,
        content_type: impl Into<String>,
        handler: F,
    ) -> Self
    where
        F: Fn(&str) -> Result<String> + Send + Sync + 'static,
    {
        Self {
            method: method.into(),
            path: path.into(),
            content_type: content_type.into(),
            handler: Arc::new(handler),
        }
    }
}

/// Blocking HTTP query server with optional owner-thread queue mode.
pub struct HttpQueryServer {
    config: HttpQueryServerConfig,
    query: Arc<QueryFn>,
    shutdown: Arc<AtomicBool>,
    cancel_epoch: Arc<AtomicU64>,
}

impl HttpQueryServer {
    /// Build a server from `config` whose `query` callback executes each SQL
    /// request and returns the JSON response body.
    pub fn new<F>(config: HttpQueryServerConfig, query: F) -> Self
    where
        F: Fn(&str) -> Result<String> + Send + Sync + 'static,
    {
        Self {
            config,
            query: Arc::new(query),
            shutdown: Arc::new(AtomicBool::new(false)),
            cancel_epoch: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Bind a listener per `config` and start serving on a background thread,
    /// returning a handle to the running server.
    ///
    /// Refuses to bind a non-loopback `bind_address` unless `config.auth_token`
    /// is set or `config.allow_insecure_no_auth` is `true`. Use
    /// [`Self::start_with_listener`] to serve on a caller-provided listener,
    /// which bypasses this policy (a caller-supplied listener cannot be
    /// reliably policy-checked).
    pub fn start(self) -> Result<HttpQueryServerHandle> {
        let listener = bind_listener(&self.config)?;
        self.start_with_listener(listener)
    }

    /// Start serving on a caller-provided listener instead of binding from
    /// `config.port`. Useful for embedding in an existing listener, or to hold a
    /// unique, collision-free port for the server's lifetime.
    ///
    /// **Security:** unlike [`Self::start`], this does not apply the secure-bind
    /// policy — the listener is caller-provided, so enforcing loopback-only or an
    /// auth token on its bind address is the caller's responsibility.
    pub fn start_with_listener(self, listener: TcpListener) -> Result<HttpQueryServerHandle> {
        let local_addr = listener.local_addr().map_err(io_error)?;
        let http = Arc::new(
            TinyServer::from_listener(listener, None)
                .map_err(|err| Error::Message(format!("tiny_http server: {err}")))?,
        );
        let config = self.config.clone();
        let shutdown = self.shutdown.clone();
        let thread_shutdown = shutdown.clone();
        let cancel_epoch = self.cancel_epoch.clone();
        let thread_cancel_epoch = cancel_epoch.clone();
        let queue = self
            .config
            .queue_mode
            .then(|| Arc::new(CommandQueue::default()));
        let executor = match queue.as_ref() {
            Some(queue) => QueryExecutor::Queue(queue.clone()),
            None => QueryExecutor::Direct {
                query: self.query.clone(),
                gate: self
                    .config
                    .serialize_requests
                    .then(|| Arc::new(SerializeGate::new())),
            },
        };
        let thread_http = http.clone();
        let join = thread::spawn(move || {
            serve_loop(
                thread_http,
                local_addr,
                config,
                executor,
                thread_shutdown,
                thread_cancel_epoch,
            );
        });
        let interrupt_check = Arc::new(Mutex::new(self.config.interrupt_check.clone()));
        Ok(HttpQueryServerHandle {
            local_addr,
            shutdown,
            http,
            query: self.query,
            script_executor: self.config.script_executor.clone(),
            statement_executor: self.config.statement_executor.clone(),
            recovery_factory: self.config.prepare_buffered_response_recovery.clone(),
            queue,
            interrupt_check,
            cancel_epoch,
            join: Some(join),
        })
    }

    /// Start the server and block the current thread, draining queued commands
    /// and honoring the interrupt check until shutdown, then join.
    pub fn serve(self) -> Result<()> {
        let mut handle = self.start()?;
        while !handle.shutdown.load(Ordering::SeqCst) {
            if handle.interrupt_requested() {
                handle.shutdown();
                break;
            }
            handle.process_one_command_for(Duration::from_millis(100));
        }
        handle.join()
    }
}

/// Running HTTP query server handle.
pub struct HttpQueryServerHandle {
    local_addr: SocketAddr,
    shutdown: Arc<AtomicBool>,
    http: Arc<TinyServer>,
    query: Arc<QueryFn>,
    script_executor: Option<Arc<ScriptExecutorFn>>,
    statement_executor: Option<Arc<StatementExecutorFn>>,
    recovery_factory: Option<Arc<BufferedResponseRecoveryFactoryFn>>,
    queue: Option<Arc<CommandQueue>>,
    interrupt_check: Arc<Mutex<Option<Arc<InterruptFn>>>>,
    cancel_epoch: Arc<AtomicU64>,
    join: Option<JoinHandle<()>>,
}

impl HttpQueryServerHandle {
    /// Local socket address the server is bound to.
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Port the server is bound to.
    pub fn port(&self) -> u16 {
        self.local_addr.port()
    }

    /// `http://host:port` base URL for the server, bracketing IPv6 hosts.
    pub fn url(&self) -> String {
        format!(
            "http://{}:{}",
            format_url_host(&self.local_addr.ip().to_string()),
            self.port()
        )
    }

    /// Return `true` until shutdown has been requested.
    pub fn is_running(&self) -> bool {
        !self.shutdown.load(Ordering::SeqCst)
    }

    /// Request shutdown: set the flag, unblock the accept loop, and fail any
    /// pending queued commands.
    pub fn shutdown(&self) {
        self.shutdown.store(true, Ordering::SeqCst);
        self.http.unblock();
        if let Some(queue) = &self.queue {
            queue.drain_pending();
        }
    }

    /// Run one queued command without blocking; returns `false` if none was
    /// ready (or the server is not in queue mode).
    pub fn process_one_command(&self) -> bool {
        self.process_one_command_for(Duration::ZERO)
    }

    /// Run one queued command, waiting up to `timeout` for one to arrive;
    /// returns `false` on timeout or when not in queue mode.
    pub fn process_one_command_for(&self, timeout: Duration) -> bool {
        let Some(queue) = &self.queue else {
            return false;
        };
        process_queued_command(
            queue,
            self.script_executor.as_ref(),
            self.statement_executor.as_ref(),
            &self.query,
            self.recovery_factory.as_ref(),
            timeout,
            &self.shutdown,
            &self.cancel_epoch,
        )
    }

    /// Block, draining queued commands and polling the interrupt check, until
    /// shutdown is requested.
    pub fn run_until_stopped(&self) {
        while !self.shutdown.load(Ordering::SeqCst) {
            if self.interrupt_requested() {
                self.shutdown();
                break;
            }
            self.process_one_command_for(Duration::from_millis(100));
        }
    }

    /// Install a callback polled by the blocking loops to request a cooperative
    /// shutdown when it returns `true`.
    pub fn set_interrupt_check<F>(&self, check: F)
    where
        F: Fn() -> bool + Send + Sync + 'static,
    {
        let mut slot = self
            .interrupt_check
            .lock()
            .expect("interrupt check lock poisoned");
        *slot = Some(Arc::new(check));
    }

    /// Remove any installed interrupt check.
    pub fn clear_interrupt_check(&self) {
        let mut slot = self
            .interrupt_check
            .lock()
            .expect("interrupt check lock poisoned");
        *slot = None;
    }

    /// Cooperatively cancel requests that were admitted before this call.
    ///
    /// This is effective only when a script executor is configured; statement
    /// executors and the legacy string callback have no in-flight cancellation
    /// seam. Unlike `POST /cancel`, this does not run
    /// [`HttpQueryServerConfig::cancel_fn`]: it moves the local epoch only.
    pub fn cancel(&self) -> bool {
        if self.script_executor.is_none() {
            return false;
        }
        self.cancel_epoch.fetch_add(1, Ordering::SeqCst);
        true
    }

    /// Join the server thread, returning an error if it panicked. Idempotent.
    pub fn join(&mut self) -> Result<()> {
        if let Some(join) = self.join.take() {
            join.join()
                .map_err(|_| Error::Message("thinclient server thread panicked".to_string()))?;
        }
        Ok(())
    }

    fn interrupt_requested(&self) -> bool {
        self.interrupt_check
            .lock()
            .expect("interrupt check lock poisoned")
            .as_ref()
            .map(|check| check())
            .unwrap_or(false)
    }
}

#[derive(Clone)]
enum QueryExecutor {
    Direct {
        query: Arc<QueryFn>,
        gate: Option<Arc<SerializeGate>>,
    },
    Queue(Arc<CommandQueue>),
}

/// One-at-a-time admission gate for `serialize_requests`: a single-permit timed
/// semaphore with bounded waiting (`max_queue`) and an admission timeout.
struct SerializeGate {
    state: Mutex<GateState>,
    available: Condvar,
}

#[derive(Default)]
struct GateState {
    busy: bool,
    waiting: usize,
}

/// Result of a denied [`SerializeGate::acquire`].
enum Admit {
    QueueFull,
    Timeout,
}

struct SerializeGuard<'a>(&'a SerializeGate);

impl Drop for SerializeGuard<'_> {
    fn drop(&mut self) {
        let mut state = self.0.state.lock().expect("serialize gate poisoned");
        state.busy = false;
        self.0.available.notify_one();
    }
}

impl SerializeGate {
    fn new() -> Self {
        Self {
            state: Mutex::new(GateState::default()),
            available: Condvar::new(),
        }
    }

    /// Block until the single permit is free, returning a guard that releases it
    /// on drop. `max_queue == 0` is unbounded; `timeout` zero waits indefinitely.
    fn acquire(
        &self,
        timeout: Duration,
        max_queue: usize,
    ) -> std::result::Result<SerializeGuard<'_>, Admit> {
        let mut state = self.state.lock().expect("serialize gate poisoned");
        if max_queue > 0 && state.waiting + usize::from(state.busy) >= max_queue {
            return Err(Admit::QueueFull);
        }
        state.waiting += 1;
        let deadline = (!timeout.is_zero()).then(|| Instant::now() + timeout);
        loop {
            if !state.busy {
                state.busy = true;
                state.waiting -= 1;
                return Ok(SerializeGuard(self));
            }
            match deadline {
                None => {
                    state = self.available.wait(state).expect("serialize gate poisoned");
                }
                Some(deadline) => {
                    let now = Instant::now();
                    if now >= deadline {
                        state.waiting -= 1;
                        return Err(Admit::Timeout);
                    }
                    let (guard, _) = self
                        .available
                        .wait_timeout(state, deadline - now)
                        .expect("serialize gate poisoned");
                    state = guard;
                }
            }
        }
    }
}

#[derive(Default)]
struct CommandQueue {
    state: Mutex<CommandQueueState>,
    available: Condvar,
}

#[derive(Default)]
struct CommandQueueState {
    pending: VecDeque<Arc<QueuedCommand>>,
    /// Queued plus currently processing commands.
    admitted: usize,
}

struct QueuedCommand {
    sql: String,
    opts: ScriptOptions,
    format: String,
    state: Mutex<QueuedCommandState>,
    done: Condvar,
    /// The `/cancel` epoch snapshot for this request, armed to the current epoch
    /// at execution start (not at receipt). `opts.should_cancel` compares the live
    /// epoch against this cell, so a `/cancel` that arrives while the command is
    /// still queued does not abort it — only an actually-running query. Mirrors the
    /// C++ `cancel_epoch_cell`.
    cancel_cell: Arc<AtomicU64>,
}

enum QueuedCommandState {
    Queued,
    Started,
    Finished(QueryHttpResponse),
    Cancelled,
}

impl CommandQueue {
    /// Enqueue a request and wait only for admission. Once the owner thread
    /// marks it started, the admission deadline no longer applies.
    fn enqueue_and_wait(
        &self,
        sql: &str,
        opts: &ScriptOptions,
        format: &str,
        config: &HttpQueryServerConfig,
        shutdown: &AtomicBool,
        cancel_cell: Arc<AtomicU64>,
    ) -> QueryHttpResponse {
        let json_response =
            |status, body| QueryHttpResponse::plain(status, "application/json", body);
        if shutdown.load(Ordering::SeqCst) {
            return json_response(503, json_error("HTTP server stopped"));
        }
        let command = Arc::new(QueuedCommand {
            sql: sql.to_string(),
            opts: opts.clone(),
            format: format.to_string(),
            state: Mutex::new(QueuedCommandState::Queued),
            done: Condvar::new(),
            cancel_cell,
        });
        let wait_timeout = config
            .queue_admission_timeout_fn
            .as_ref()
            .map(|timeout| timeout())
            .unwrap_or(config.queue_admission_timeout);
        let max_queue = config
            .max_queue_fn
            .as_ref()
            .map(|max_queue| max_queue())
            .unwrap_or(config.max_queue);
        {
            let mut state = self.state.lock().expect("queue lock poisoned");
            if shutdown.load(Ordering::SeqCst) {
                return json_response(503, json_error("HTTP server stopped"));
            }
            if max_queue > 0 && state.admitted >= max_queue {
                return json_response(
                    503,
                    json_error_with_hint("Queue full", "Reduce concurrency or increase max_queue"),
                );
            }
            state.admitted += 1;
            state.pending.push_back(command.clone());
        }
        self.available.notify_one();

        let deadline = (!wait_timeout.is_zero()).then(|| Instant::now() + wait_timeout);
        loop {
            let mut state = command.state.lock().expect("command lock poisoned");
            match &*state {
                QueuedCommandState::Finished(_) => {
                    let QueuedCommandState::Finished(response) =
                        std::mem::replace(&mut *state, QueuedCommandState::Cancelled)
                    else {
                        unreachable!()
                    };
                    return response;
                }
                QueuedCommandState::Started => {
                    state = command.done.wait(state).expect("command wait poisoned");
                    drop(state);
                }
                QueuedCommandState::Queued => {
                    let Some(deadline) = deadline else {
                        state = command.done.wait(state).expect("command wait poisoned");
                        drop(state);
                        continue;
                    };
                    let now = Instant::now();
                    if now >= deadline {
                        drop(state);
                        if self.cancel_queued(&command) {
                            return json_response(
                                408,
                                json_error_with_hint(
                                    "Request timed out while waiting in queue",
                                    "Reduce concurrency or increase queue_admission_timeout_ms",
                                ),
                            );
                        }
                        continue;
                    }
                    let (guard, _) = command
                        .done
                        .wait_timeout(state, deadline - now)
                        .expect("command wait poisoned");
                    drop(guard);
                }
                QueuedCommandState::Cancelled => {
                    return json_response(503, json_error("HTTP server stopped"));
                }
            }
        }
    }

    fn cancel_queued(&self, command: &Arc<QueuedCommand>) -> bool {
        let mut queue = self.state.lock().expect("queue lock poisoned");
        let Some(position) = queue
            .pending
            .iter()
            .position(|pending| Arc::ptr_eq(pending, command))
        else {
            return false;
        };
        queue.pending.remove(position);
        queue.admitted = queue.admitted.saturating_sub(1);
        let mut state = command.state.lock().expect("command lock poisoned");
        *state = QueuedCommandState::Cancelled;
        command.done.notify_all();
        true
    }

    fn finish(&self, command: &QueuedCommand, response: QueryHttpResponse) {
        {
            let mut queue = self.state.lock().expect("queue lock poisoned");
            queue.admitted = queue.admitted.saturating_sub(1);
        }
        let mut state = command.state.lock().expect("command lock poisoned");
        *state = QueuedCommandState::Finished(response);
        command.done.notify_all();
    }

    fn drain_pending(&self) {
        let commands = {
            let mut queue = self.state.lock().expect("queue lock poisoned");
            let commands = queue.pending.drain(..).collect::<Vec<_>>();
            queue.admitted = queue.admitted.saturating_sub(commands.len());
            commands
        };
        for command in commands {
            let mut state = command.state.lock().expect("command lock poisoned");
            *state = QueuedCommandState::Finished(QueryHttpResponse::plain(
                503,
                "application/json",
                json_error("HTTP server stopped"),
            ));
            command.done.notify_all();
        }
    }
}

impl Drop for HttpQueryServerHandle {
    fn drop(&mut self) {
        self.shutdown();
        let _ = self.join();
    }
}

fn serve_loop(
    http: Arc<TinyServer>,
    local_addr: SocketAddr,
    config: HttpQueryServerConfig,
    executor: QueryExecutor,
    shutdown: Arc<AtomicBool>,
    cancel_epoch: Arc<AtomicU64>,
) {
    // tiny_http parks the accept thread until a request arrives; shutdown() calls
    // http.unblock(), which ends incoming_requests() and exits this loop.
    for request in http.incoming_requests() {
        if shutdown.load(Ordering::SeqCst) {
            break;
        }
        let config = config.clone();
        let executor = executor.clone();
        let shutdown = shutdown.clone();
        let cancel_epoch = cancel_epoch.clone();
        let http = http.clone();
        thread::spawn(move || {
            let _ = handle_connection(
                request,
                local_addr,
                &config,
                executor,
                shutdown,
                cancel_epoch,
                &http,
            );
        });
    }
    shutdown.store(true, Ordering::SeqCst);
}

fn handle_connection(
    mut request: TinyRequest,
    local_addr: SocketAddr,
    config: &HttpQueryServerConfig,
    executor: QueryExecutor,
    shutdown: Arc<AtomicBool>,
    cancel_epoch: Arc<AtomicU64>,
    http: &Arc<TinyServer>,
) -> Result<()> {
    // Reject an oversized body before reading it into memory, mirroring the C++
    // `set_payload_max_length` 413 (transport-level, ahead of auth).
    if config.max_request_body_bytes > 0
        && request
            .body_length()
            .is_some_and(|len| len > config.max_request_body_bytes)
    {
        return respond(
            request,
            413,
            "application/json",
            &json_error("request body exceeds maximum allowed size"),
        );
    }
    let req = to_http_request(&mut request);
    if !auth_ok(config, &req) {
        return respond(
            request,
            401,
            "application/json",
            &json_error("Unauthorized"),
        );
    }
    match (req.method.as_str(), req.path.as_str()) {
        ("GET", "/") => respond(
            request,
            200,
            "text/plain",
            &root_welcome(
                &config.tool_name,
                local_addr.port(),
                config.script_executor.is_some(),
            ),
        ),
        ("GET", "/help") => respond(request, 200, "text/plain", &config.help_text),
        ("POST", "/query") => {
            match handle_query(config, &executor, &shutdown, &cancel_epoch, &req) {
                QueryReply::Buffered(response) => respond_with_headers(
                    request,
                    response.status,
                    &response.content_type,
                    &response.headers,
                    &response.body,
                ),
                // The serialize guard (if any) lives in `stream` and is dropped
                // only after the executor has finished streaming.
                QueryReply::Stream(stream) => respond_streaming(request, &stream.job),
            }
        }
        ("GET", "/status") => match status_json(config) {
            Ok(body) => respond(request, 200, "application/json", &body),
            Err(err) => respond(
                request,
                500,
                "application/json",
                &json_error(err.to_string()),
            ),
        },
        ("POST", "/cancel") => {
            if config.script_executor.is_none() {
                return respond(
                    request,
                    409,
                    "application/json",
                    &json_error("cancellation is not supported by the configured query callback"),
                );
            }
            cancel_epoch.fetch_add(1, Ordering::SeqCst);
            if let Some(error) = run_cancel_hook(config) {
                return respond(
                    request,
                    502,
                    "application/json",
                    &json_error(format!(
                        "local cancellation requested, but downstream propagation failed{error}"
                    )),
                );
            }
            respond(
                request,
                200,
                "application/json",
                &json!({"success": true, "message": "cancel requested"}).to_string(),
            )
        }
        ("POST", "/shutdown") => {
            shutdown.store(true, Ordering::SeqCst);
            http.unblock();
            if let QueryExecutor::Queue(queue) = &executor {
                queue.drain_pending();
            }
            respond(
                request,
                200,
                "application/json",
                &json!({"success": true, "message": "Shutting down"}).to_string(),
            )
        }
        _ => {
            if let Some(route) = config
                .extra_routes
                .iter()
                .find(|route| route.method == req.method && route.path == req.path)
            {
                match (route.handler)(&req.body) {
                    Ok(body) => respond(request, 200, &route.content_type, &body),
                    Err(err) => respond(
                        request,
                        500,
                        "application/json",
                        &json_error(err.to_string()),
                    ),
                }
            } else {
                respond(request, 404, "text/plain", "not found")
            }
        }
    }
}

/// Build the internal [`HttpRequest`] from a `tiny_http` request: method, the
/// split path + query params, headers, and the body read to a string.
pub(crate) fn to_http_request(request: &mut TinyRequest) -> HttpRequest {
    let method = request.method().as_str().to_string();
    let (path, params) = split_target(request.url());
    let headers = request
        .headers()
        .iter()
        .map(|header| {
            (
                header.field.as_str().as_str().to_string(),
                header.value.as_str().to_string(),
            )
        })
        .collect();
    let mut body = String::new();
    let _ = request.as_reader().read_to_string(&mut body);
    HttpRequest {
        method,
        path,
        params,
        headers,
        body,
    }
}

/// A `Content-Type` response header.
pub(crate) fn content_type_header(content_type: &str) -> Result<TinyHeader> {
    TinyHeader::from_bytes(b"Content-Type".as_slice(), content_type.as_bytes())
        .map_err(|_| Error::Message("invalid content-type header".to_string()))
}

/// Send a `tiny_http` response with the given status, `Content-Type`, and body,
/// gzip'd when the client accepts it and the media type is compressible. Every
/// route of both thinclient servers answers through here.
pub(crate) fn respond(
    request: TinyRequest,
    status: u16,
    content_type: &str,
    body: &str,
) -> Result<()> {
    respond_with_headers(request, status, content_type, &[], body)
}

fn respond_with_headers(
    request: TinyRequest,
    status: u16,
    content_type: &str,
    extra_headers: &[(String, String)],
    body: &str,
) -> Result<()> {
    let compressible = compress::can_compress_content_type(content_type);
    let gzip = compressible && compress::accepts_gzip(request.headers());
    let data = if gzip {
        compress::gzip(body.as_bytes()).map_err(io_error)?
    } else {
        body.as_bytes().to_vec()
    };
    let mut response = TinyResponse::from_data(data)
        .with_status_code(status)
        .with_header(content_type_header(content_type)?);
    for (name, value) in extra_headers {
        if let Ok(header) = TinyHeader::from_bytes(name.as_bytes(), value.as_bytes()) {
            response.add_header(header);
        }
    }
    if compressible {
        for header in compress::encoding_headers(gzip) {
            response.add_header(header);
        }
    }
    request.respond(response).map_err(io_error)
}

struct QueryHttpResponse {
    status: u16,
    content_type: String,
    body: String,
    headers: Vec<(String, String)>,
}

impl QueryHttpResponse {
    fn plain(status: u16, content_type: impl Into<String>, body: impl Into<String>) -> Self {
        Self {
            status,
            content_type: content_type.into(),
            body: body.into(),
            headers: Vec::new(),
        }
    }
}

/// What `/query` resolved to: a materialized response, or a stream to run.
enum QueryReply<'a> {
    Buffered(QueryHttpResponse),
    Stream(StreamReply<'a>),
}

struct StreamReply<'a> {
    job: StreamJob,
    /// Held for the whole stream when `serialize_requests` is set.
    _guard: Option<SerializeGuard<'a>>,
}

impl From<QueryHttpResponse> for QueryReply<'_> {
    fn from(response: QueryHttpResponse) -> Self {
        Self::Buffered(response)
    }
}

/// Parse `X-XSQL-Timeout: <ms>` the way the C++ server's `std::stol` does:
/// leading whitespace, an optional sign, then digits, with any trailing text
/// ignored. Nonnegative values clamp to i32::MAX; negatives and unparsable values are ignored.
fn parse_timeout_header(value: &str) -> Option<u64> {
    let text = value.trim_start();
    let (negative, digits) = match text.as_bytes().first() {
        Some(b'-') => (true, &text[1..]),
        Some(b'+') => (false, &text[1..]),
        _ => (false, text),
    };
    let end = digits
        .bytes()
        .position(|byte| !byte.is_ascii_digit())
        .unwrap_or(digits.len());
    if end == 0 {
        return None;
    }
    let magnitude = digits[..end].bytes().fold(0_u64, |value, digit| {
        (value * 10 + u64::from(digit - b'0')).min(i32::MAX as u64)
    });
    if negative && magnitude != 0 {
        return None;
    }
    Some(magnitude)
}

/// The `?format=` values `/query` accepts; anything else is a 400.
const QUERY_FORMATS: [&str; 5] = ["json", "jsonl", "text", "csv", "tsv"];

/// Render a [`ScriptResult`] per the `format` query param
/// (json/jsonl/text/csv/tsv; validated against [`QUERY_FORMATS`] on receipt).
fn format_script_result(result: &ScriptResult, format: &str, include_sql: bool) -> Result<String> {
    Ok(match format {
        "text" => script_result_to_text(result),
        "csv" => script_result_to_csv(result),
        "tsv" => script_result_to_tsv(result),
        "jsonl" => script_result_to_jsonl(result),
        _ => script_result_to_json_with_sql(result, include_sql)?,
    })
}

/// `Content-Type` for a `format` query param; non-json formats are for terminal
/// or pipe use, while json stays the canonical response format.
fn content_type_for(format: &str) -> &'static str {
    match format {
        "text" => "text/plain",
        "csv" => "text/csv",
        "tsv" => "text/tab-separated-values",
        "jsonl" => "application/x-ndjson",
        _ => "application/json",
    }
}

fn inject_request_protocol(body: &mut String) -> Result<()> {
    if !body.ends_with('}') {
        return Err(Error::Message(
            "Bound query formatter produced invalid JSON envelope".to_string(),
        ));
    }
    let member = format!(",\"request_protocol\":\"{BOUND_QUERY_PROTOCOL}\"");
    body.insert_str(body.len() - 1, &member);
    Ok(())
}

fn validate_bound_script_result(script: &ScriptResult) -> Result<()> {
    let mut finite = script.elapsed_ms_total.is_finite();
    for statement in &script.results {
        finite = finite && statement.elapsed_ms.is_finite();
    }
    if !finite {
        return Err(Error::Message(
            "Bound query result has non-finite elapsed time".to_string(),
        ));
    }
    Ok(())
}

/// Execute one resolved request by executor precedence:
/// `script_executor` > `statement_executor` > `query_fn`, honoring optional
/// buffered response recovery and bound-query `request_protocol` injection.
fn execute_buffered_query(
    script_executor: Option<&Arc<ScriptExecutorFn>>,
    statement_executor: Option<&Arc<StatementExecutorFn>>,
    query: &Arc<QueryFn>,
    recovery_factory: Option<&Arc<BufferedResponseRecoveryFactoryFn>>,
    sql: &str,
    opts: &ScriptOptions,
    format: &str,
) -> QueryHttpResponse {
    let mut response = BufferedHttpResponse {
        status: 200,
        content_type: content_type_for(format).to_string(),
        body: String::new(),
        headers: Vec::new(),
    };
    let mut recovery = None;
    let mut script = ScriptResult::default();
    let try_recover = |recovery: &Option<Box<super::BufferedResponseRecoveryFn>>,
                       script: &ScriptResult,
                       message: &str,
                       response: &mut BufferedHttpResponse|
     -> bool {
        let Some(cb) = recovery.as_ref() else {
            return false;
        };
        catch_unwind(AssertUnwindSafe(|| cb(script, message, response))).unwrap_or(false)
    };

    let outcome: Result<String> = (|| {
        if let Some(script_executor) = script_executor {
            if let Some(factory) = recovery_factory {
                recovery = catch_unwind(AssertUnwindSafe(|| {
                    factory(sql, opts, format, &mut response)
                }))
                .map_err(|_| {
                    Error::Message("buffered response recovery factory panicked".to_string())
                })?;
            }
            script = catch_unwind(AssertUnwindSafe(|| script_executor(sql, opts)))
                .map_err(|_| Error::Message("thinclient script executor panicked".to_string()))?;
            if opts.parameters.is_some() {
                validate_bound_script_result(&script)?;
            }
            let mut body = format_script_result(&script, format, opts.include_sql)?;
            if opts.parameters.is_some() {
                inject_request_protocol(&mut body)?;
            }
            Ok(body)
        } else if let Some(statement_executor) = statement_executor {
            if let Some(factory) = recovery_factory {
                recovery = catch_unwind(AssertUnwindSafe(|| {
                    factory(sql, opts, format, &mut response)
                }))
                .map_err(|_| {
                    Error::Message("buffered response recovery factory panicked".to_string())
                })?;
            }
            let statement_executor = statement_executor.clone();
            let opts_owned = opts.clone();
            script = catch_unwind(AssertUnwindSafe(|| {
                run_script_with_executor(sql, opts_owned, |stmt, out| statement_executor(stmt, out))
            }))
            .map_err(|_| Error::Message("thinclient statement executor panicked".to_string()))?;
            format_script_result(&script, format, opts.include_sql)
        } else {
            let json = run_query_callback(query, sql)?;
            if format == "json" {
                Ok(json)
            } else {
                format_script_result(&json_to_script_result(&json), format, false)
            }
        }
    })();

    match outcome {
        Ok(body) => QueryHttpResponse {
            status: 200,
            content_type: content_type_for(format).to_string(),
            body,
            headers: response.headers,
        },
        Err(err) => {
            let msg = err.to_string();
            if try_recover(&recovery, &script, &msg, &mut response) {
                QueryHttpResponse {
                    status: response.status,
                    content_type: response.content_type,
                    body: response.body,
                    headers: response.headers,
                }
            } else {
                QueryHttpResponse::plain(500, "application/json", json_error(msg))
            }
        }
    }
}

fn coded_json_error(code: &str, message: impl AsRef<str>) -> String {
    json!({
        "success": false,
        "code": code,
        "error": message.as_ref(),
    })
    .to_string()
}

/// Read a boolean-ish flag from a JSON request body (bool, number, `"1"`/`"true"`).
fn read_json_flag(map: &Map<String, Value>, key: &str) -> bool {
    match map.get(key) {
        Some(Value::Bool(value)) => *value,
        Some(Value::Number(value)) => value.as_f64().map(|n| n != 0.0).unwrap_or(false),
        Some(Value::String(value)) => value == "1" || value == "true",
        _ => false,
    }
}

/// Resolve the SQL text from the request body, applying any JSON-body options
/// (including `xsql.bound-query.v1` bound parameters and `expected_source`) to
/// `opts`. Returns `(http_status, json_error_body)` on validation failure.
fn resolve_query_sql(
    config: &HttpQueryServerConfig,
    format: &str,
    request: &HttpRequest,
    opts: &mut ScriptOptions,
) -> std::result::Result<String, (u16, String)> {
    let ctype = request.header("content-type").unwrap_or_default();
    let json_declared = ctype.contains("application/json");
    let looks_json = json_declared || request.body.trim_start().starts_with('{');
    if looks_json {
        match serde_json::from_str::<Value>(&request.body) {
            Ok(Value::Object(map)) if map.get("sql").and_then(Value::as_str).is_some() => {
                let sql = map["sql"].as_str().unwrap_or_default().to_string();
                if map.contains_key("params")
                    || map.contains_key("protocol")
                    || map.contains_key("expected_source")
                {
                    if map.get("protocol").and_then(Value::as_str) != Some(BOUND_QUERY_PROTOCOL)
                        || !map.contains_key("params")
                    {
                        return Err((
                            400,
                            coded_json_error(
                                "invalid_query_request",
                                "Require supported protocol and params",
                            ),
                        ));
                    }
                    for key in map.keys() {
                        if !matches!(
                            key.as_str(),
                            "protocol"
                                | "sql"
                                | "params"
                                | "expected_source"
                                | "include_sql"
                                | "continue_on_error"
                        ) {
                            return Err((
                                400,
                                coded_json_error(
                                    "invalid_query_request",
                                    "Unknown bound-query request field",
                                ),
                            ));
                        }
                    }
                    if !config.bound_parameters || config.script_executor.is_none() {
                        return Err((
                            422,
                            coded_json_error(
                                "binding_not_supported",
                                "Executor does not support bound queries",
                            ),
                        ));
                    }
                    if format != "json" || request.header("x-xsql-stream").is_some() {
                        return Err((
                            400,
                            coded_json_error(
                                "invalid_query_request",
                                "Bound queries require buffered JSON",
                            ),
                        ));
                    }
                    if let Err(split_error) = collect_safe_prepared_statement(&sql, None) {
                        return Err((400, coded_json_error("invalid_query_request", split_error)));
                    }
                    let params = decode_query_parameters(&map["params"]).map_err(|err| {
                        (
                            400,
                            coded_json_error("invalid_query_request", err.to_string()),
                        )
                    })?;
                    opts.parameters = Some(params);
                    if let Some(source_val) = map.get("expected_source") {
                        if !config.expected_source {
                            return Err((
                                422,
                                coded_json_error(
                                    "context_not_supported",
                                    "Executor does not support expected source context",
                                ),
                            ));
                        }
                        let Some(source) = source_val.as_str().filter(|s| !s.is_empty()) else {
                            return Err((
                                400,
                                coded_json_error(
                                    "invalid_query_request",
                                    "Expected source must be a nonempty opaque string",
                                ),
                            ));
                        };
                        opts.expected_source = Some(source.to_string());
                    }
                }
                if read_json_flag(&map, "continue_on_error") {
                    opts.continue_on_error = true;
                }
                if read_json_flag(&map, "include_sql") {
                    opts.include_sql = true;
                }
                return Ok(sql);
            }
            _ if json_declared => {
                return Err((
                    400,
                    json_error("JSON request body must be an object with a string \"sql\""),
                ));
            }
            // Undeclared leading-'{' that isn't valid JSON-with-sql: raw SQL.
            _ => {}
        }
    }
    Ok(request.body.clone())
}

/// Resolve `/query` into (sql, opts, format) and dispatch by execution mode.
fn handle_query<'a>(
    config: &HttpQueryServerConfig,
    executor: &'a QueryExecutor,
    shutdown: &AtomicBool,
    cancel_epoch: &Arc<AtomicU64>,
    request: &HttpRequest,
) -> QueryReply<'a> {
    let json_response = |status: u16, body: String| {
        QueryReply::Buffered(QueryHttpResponse::plain(status, "application/json", body))
    };
    if shutdown.load(Ordering::SeqCst) {
        return json_response(503, json_error("HTTP server stopped"));
    }

    let format = request
        .param("format")
        .filter(|format| !format.is_empty())
        .unwrap_or("json")
        .to_string();
    // An unrecognized value is a 400, never a silent fallback to json (C++
    // http_query_server, same message).
    if !QUERY_FORMATS.contains(&format.as_str()) {
        return json_response(
            400,
            json_error(format!(
                "unrecognized ?format '{format}' (expected json, jsonl, text, csv, or tsv)"
            )),
        );
    }

    let mut opts = ScriptOptions::default();
    let cancel_cell = Arc::new(AtomicU64::new(cancel_epoch.load(Ordering::SeqCst)));
    let should_cancel_epoch = cancel_epoch.clone();
    let should_cancel_cell = cancel_cell.clone();
    opts.should_cancel = Some(Arc::new(move || {
        should_cancel_epoch.load(Ordering::SeqCst) != should_cancel_cell.load(Ordering::SeqCst)
    }));
    let sql_text = match resolve_query_sql(config, &format, request, &mut opts) {
        Ok(sql) => sql,
        Err((status, body)) => return json_response(status, body),
    };
    if sql_text.is_empty() {
        return json_response(400, json_error("Empty query"));
    }
    if request.param("continue_on_error") == Some("1") {
        opts.continue_on_error = true;
    }
    if request.param("include_sql") == Some("1") {
        opts.include_sql = true;
    }
    if opts.parameters.is_some() && opts.continue_on_error {
        return json_response(
            400,
            coded_json_error(
                "invalid_query_request",
                "continue_on_error is not supported for bound queries",
            ),
        );
    }
    if let Some(timeout_ms) = request
        .header("x-xsql-timeout")
        .and_then(|value| parse_timeout_header(&value))
    {
        opts.timeout_ms = timeout_ms;
    }

    // Real chunked streaming: only with a streaming executor, only outside
    // queue mode, only when not a bound query, and only with X-XSQL-Stream.
    let stream_header = request.header("x-xsql-stream").unwrap_or_default();
    let stream_ndjson = stream_header == "ndjson";
    let streaming_executor = config
        .streaming_executor
        .as_ref()
        .filter(|_| opts.parameters.is_none() && !config.queue_mode)
        .filter(|_| stream_ndjson || stream_header == "1" || stream_header == "true");
    if streaming_executor.is_some() && !(format == "json" || (format == "jsonl" && stream_ndjson)) {
        return json_response(
            400,
            json_error(format!(
                "?format={format} is incompatible with X-XSQL-Stream: {stream_header} \
                 (streaming only supports json, or jsonl with X-XSQL-Stream: ndjson \
                 -- drop ?format= or X-XSQL-Stream to use the other)"
            )),
        );
    }

    match executor {
        QueryExecutor::Queue(queue) => queue
            .enqueue_and_wait(&sql_text, &opts, &format, config, shutdown, cancel_cell)
            .into(),
        QueryExecutor::Direct { query, gate } => {
            let guard = match gate {
                Some(gate) => match admit(config, gate) {
                    Ok(guard) => Some(guard),
                    Err(response) => return response.into(),
                },
                None => None,
            };
            cancel_cell.store(cancel_epoch.load(Ordering::SeqCst), Ordering::SeqCst);
            if let Some(streaming_executor) = streaming_executor {
                return QueryReply::Stream(StreamReply {
                    job: StreamJob {
                        executor: streaming_executor.clone(),
                        sql: sql_text,
                        opts,
                        ndjson: stream_ndjson,
                    },
                    _guard: guard,
                });
            }
            QueryReply::Buffered(execute_buffered_query(
                config.script_executor.as_ref(),
                config.statement_executor.as_ref(),
                query,
                config.prepare_buffered_response_recovery.as_ref(),
                &sql_text,
                &opts,
                &format,
            ))
        }
    }
}

/// Take the `serialize_requests` permit, or the 503/408 response that refuses it.
fn admit<'a>(
    config: &HttpQueryServerConfig,
    gate: &'a SerializeGate,
) -> std::result::Result<SerializeGuard<'a>, QueryHttpResponse> {
    let timeout = config
        .queue_admission_timeout_fn
        .as_ref()
        .map(|timeout| timeout())
        .unwrap_or(config.queue_admission_timeout);
    let max_queue = config
        .max_queue_fn
        .as_ref()
        .map(|max_queue| max_queue())
        .unwrap_or(config.max_queue);
    let refusal = |status, body| QueryHttpResponse::plain(status, "application/json", body);
    gate.acquire(timeout, max_queue)
        .map_err(|admit| match admit {
            Admit::QueueFull => refusal(
                503,
                json_error_with_hint("Queue full", "Reduce concurrency or increase max_queue"),
            ),
            Admit::Timeout => refusal(
                408,
                json_error_with_hint(
                    "Request timed out while waiting for serialization",
                    "Reduce concurrency or increase queue_admission_timeout",
                ),
            ),
        })
}

#[allow(clippy::too_many_arguments)]
fn process_queued_command(
    queue: &CommandQueue,
    script_executor: Option<&Arc<ScriptExecutorFn>>,
    statement_executor: Option<&Arc<StatementExecutorFn>>,
    query: &Arc<QueryFn>,
    recovery_factory: Option<&Arc<BufferedResponseRecoveryFactoryFn>>,
    timeout: Duration,
    shutdown: &AtomicBool,
    cancel_epoch: &Arc<AtomicU64>,
) -> bool {
    let command = {
        let mut state = queue.state.lock().expect("queue lock poisoned");
        if state.pending.is_empty() && !timeout.is_zero() {
            let (guard, _) = queue
                .available
                .wait_timeout_while(state, timeout, |state| {
                    state.pending.is_empty() && !shutdown.load(Ordering::SeqCst)
                })
                .expect("queue wait poisoned");
            state = guard;
        }
        let command = state.pending.pop_front();
        if let Some(command) = command.as_ref() {
            let mut command_state = command.state.lock().expect("command lock poisoned");
            // Execution starts now: arm the /cancel epoch snapshot so only a
            // /cancel that arrives from here on aborts this request.
            command
                .cancel_cell
                .store(cancel_epoch.load(Ordering::SeqCst), Ordering::SeqCst);
            *command_state = QueuedCommandState::Started;
            command.done.notify_all();
        }
        command
    };

    let Some(command) = command else {
        return false;
    };
    let response = execute_buffered_query(
        script_executor,
        statement_executor,
        query,
        recovery_factory,
        &command.sql,
        &command.opts,
        &command.format,
    );
    queue.finish(&command, response);
    true
}

/// Run the configured downstream cancel hook. `None` means it succeeded (or
/// none is set); `Some(detail)` is the `": <reason>"` suffix for the 502 body
/// (empty when a panic carried no message).
fn run_cancel_hook(config: &HttpQueryServerConfig) -> Option<String> {
    let hook = config.cancel_fn.as_ref()?;
    match catch_unwind(AssertUnwindSafe(|| hook())) {
        Ok(Ok(())) => None,
        Ok(Err(error)) => Some(format!(": {error}")),
        Err(payload) => Some(
            payload
                .downcast_ref::<&str>()
                .map(|message| format!(": {message}"))
                .or_else(|| {
                    payload
                        .downcast_ref::<String>()
                        .map(|message| format!(": {message}"))
                })
                .unwrap_or_default(),
        ),
    }
}

fn run_query_callback(query: &Arc<QueryFn>, sql: &str) -> Result<String> {
    match catch_unwind(AssertUnwindSafe(|| query(sql))) {
        Ok(result) => result,
        Err(_) => Err(Error::Message(
            "thinclient query callback panicked".to_string(),
        )),
    }
}

fn auth_ok(config: &HttpQueryServerConfig, request: &HttpRequest) -> bool {
    let Some(token) = &config.auth_token else {
        return true;
    };
    if request.method == "GET"
        && (request.path == "/"
            || request.path == "/help"
            || (request.path == "/status" && !config.status_requires_auth))
    {
        return true;
    }
    request
        .header("x-xsql-token")
        .map(|value| super::timing_safe_equal(&value, token))
        .unwrap_or(false)
        || request
            .header("authorization")
            .map(|value| super::timing_safe_equal(&value, &format!("Bearer {token}")))
            .unwrap_or(false)
}

/// Build the `GET /` landing page, matching the C++ reference: the tool name is
/// uppercased and followed by the endpoint listing and a curl example. `/cancel`
/// is listed (with its own curl line) only when it can succeed, i.e. with a
/// script executor; otherwise the route answers 409.
fn root_welcome(tool: &str, port: u16, cancel_supported: bool) -> String {
    let display = tool.to_uppercase();
    let mut welcome = format!(
        "{display} HTTP Server\n\nEndpoints:\n\
         \x20 GET  /help     - API documentation\n\
         \x20 POST /query    - Execute SQL query\n"
    );
    if cancel_supported {
        welcome.push_str("  POST /cancel   - Cancel the in-flight query\n");
    }
    welcome.push_str(&format!(
        "  GET  /status   - Health check\n\
         \x20 POST /shutdown - Stop server\n\n\
         Example: curl -X POST http://localhost:{port}/query --data-binary \
         \"SELECT name FROM sqlite_master WHERE type='table' LIMIT 10\"\n"
    ));
    if cancel_supported {
        // -d '' sends Content-Length: 0, so the bodyless POST is framed.
        welcome.push_str(&format!(
            "Cancel:  curl -X POST -d '' http://localhost:{port}/cancel\n"
        ));
    }
    welcome
}

fn status_json(config: &HttpQueryServerConfig) -> Result<String> {
    let mut fields = Map::new();
    fields.insert("success".to_string(), Value::Bool(true));
    fields.insert("status".to_string(), Value::String("ok".to_string()));
    fields.insert("tool".to_string(), Value::String(config.tool_name.clone()));
    for (key, value) in &config.status_fields {
        fields.insert(key.clone(), Value::String(value.clone()));
    }
    let mut status = Value::Object(fields);
    if let Some(status_fn) = &config.status_fn {
        merge_patch(&mut status, status_fn()?);
    }
    if let Value::Object(map) = &mut status {
        let mut protocols = Vec::new();
        if config.bound_parameters && config.script_executor.is_some() {
            protocols.push(Value::String(BOUND_QUERY_PROTOCOL.to_string()));
        }
        map.insert("query_protocols".to_string(), Value::Array(protocols));
    }
    Ok(status.to_string())
}

/// Apply an RFC 7386 (JSON Merge Patch) update of `patch` onto `target`, matching
/// the C++ reference's `nlohmann::json::merge_patch`. Object patches deep-merge;
/// a member set to JSON null removes that key; any non-object patch replaces the
/// whole target.
fn merge_patch(target: &mut Value, patch: Value) {
    match patch {
        Value::Object(patch_map) => {
            if !target.is_object() {
                *target = Value::Object(Map::new());
            }
            let target_map = target.as_object_mut().expect("target is object");
            for (key, value) in patch_map {
                if value.is_null() {
                    target_map.remove(&key);
                } else {
                    merge_patch(target_map.entry(key).or_insert(Value::Null), value);
                }
            }
        }
        other => *target = other,
    }
}

fn bind_listener(config: &HttpQueryServerConfig) -> Result<TcpListener> {
    ensure_secure_bind(
        &config.bind_address,
        config.auth_token.as_deref(),
        config.allow_insecure_no_auth,
    )?;
    bind_address_port(&config.bind_address, config.port)
}
