//! Real-HTTP tests for the `/v1/harness` host surface (T5a).
//!
//! Every assertion goes over a TCP socket to an `axum::serve` instance built by
//! `typecrate_harness::server::router` - no in-process fake - because what this stage owns is
//! transport facts as much as logic facts: which headers are stamped, which body cap applies to
//! which route, what the mount/404/405 sentences say, and whether a refusal left the state alone.
//!
//! Pinned, in the stage brief's order:
//!
//! 1. the bootstrap document, and the 405 for a verb the root does not declare;
//! 2. health;
//! 3. a legacy `/api/...` prefix, which must NAME the canonical root rather than alias it;
//! 4. an unknown route under the mount, and the honest non-upgrade answer for `/stream`;
//! 5. `GET`/`PATCH /config`: the document shape, the null semantics, the three credential
//!    channels, the atomic-refusal rule, "no secret in `state.json`", and durability across a
//!    restart;
//! 6. the harness definition surface, including the tombstone a built-in delete leaves;
//! 7. the agent catalogue surface, including the instruction ladder an override moves;
//! 8. the tool catalogue reads and their filters;
//! 9. model discovery against a local provider: the parse rules, the credential scope, and the
//!    status every failure kind maps to;
//! 10. the body policy: the media-type rule, the per-route cap, the 16 MiB submit route, and the
//!     fact that a route which refuses first never reads a body;
//! 11. the Origin gate;
//! 12. the paging parameters and the `limit` echo.
//!
//! Fixtures live in `Temp/typecrate-harness/http-host/<pid>-<test>/` per the repo scratch rule, and
//! every test owns its own DATABASE ROOT: the runtime cache is keyed by root, so an isolated root is
//! what keeps the revision counters a parallel test asserts from being shared state.

use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderName, StatusCode};
use axum::response::Response;
use axum::routing::get;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use typecrate_harness::agents::AgentCatalogue;
use typecrate_harness::config::{self, ServerConfig};
use typecrate_harness::contract;
use typecrate_harness::environment;
use typecrate_harness::events;
use typecrate_harness::paging;
use typecrate_harness::persistence;
use typecrate_harness::ports::ToolRuntime as _;
use typecrate_harness::registry::HarnessRegistry;
use typecrate_harness::runtime;
use typecrate_harness::server;
use typecrate_harness::tools::ToolRegistry;

/// Seconds a graceful shutdown may take before the test calls it hung. Every handler here is
/// sub-millisecond, so 5s only catches a real hang.
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);

/// The contract headers, lowercased the way `http::HeaderMap` stores them.
const EPOCH_HEADER: HeaderName = HeaderName::from_static("x-harness-epoch");
const REVISION_HEADER: HeaderName = HeaderName::from_static("x-harness-revision");

/// The eight shipped presets, in the listing order `presets.ts:522-528` fixes (`general` first).
/// Card order is the contract: it is the order `GET /harnesses` returns, the order a picker
/// renders, and the order the frontend palette assigns tones by (`presets.ts:522-538`).
const SHIPPED_HARNESSES: [&str; 8] = [
    "general",
    "instruct",
    "research",
    "workspace",
    "reviewer",
    "planner",
    "debugger",
    "chat",
];

/// The eight trusted profiles, in catalogue order (`agents/index.ts` `AGENT_PROFILE_NAMES`): the
/// seven selectable roles, DEFAULT FIRST, then the delegated condenser.
const SHIPPED_AGENTS: [&str; 8] = [
    "general",
    "instruct",
    "research",
    "workspace",
    "reviewer",
    "planner",
    "debugger",
    "summarizer",
];

/// The refusal `api-paging.ts:99` prints for every unusable `?limit=`, naming the new published
/// ceiling (the JS-safe sentinel) rather than the retired 100-item cap.
const LIMIT_MESSAGE: &str =
    "Query parameter \"limit\" must be an integer between 1 and 9007199254740991.";

// ---------------------------------------------------------------------------
// Fixtures and the test listener
// ---------------------------------------------------------------------------

/// A database root that starts empty and is removed on `Drop`.
///
/// The pid prefix separates concurrent `cargo test` processes and the name separates the tests
/// inside one process, so no two tests share a runtime cache entry, a `state.json`, or a journal.
struct Root {
    path: PathBuf,
}

impl Root {
    fn new(test: &str) -> Self {
        let path = typecrate_harness::package_root::normalize_lexically(
            &Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
                "../../../Temp/typecrate-harness/http-host/{}-{test}",
                std::process::id()
            )),
        );

        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path)
            .unwrap_or_else(|error| panic!("could not create `{}`: {error}", path.display()));

        Self { path }
    }

    /// `<root>/harness/index.json` - the v2 document header, the file whose absence means
    /// "first run" (`persistence::index_file_path`).
    fn state_file(&self) -> PathBuf {
        self.path
            .join("harness")
            .join(typecrate_harness::persistence::HARNESS_INDEX_FILE)
    }

    /// `<root>/harness/agents.json` (`persistence::agent_file_path`).
    fn agent_file(&self) -> PathBuf {
        self.path.join("harness").join("agents.json")
    }

    /// The durable tree read from DISK as ONE merged document (index header fields + every
    /// `session.json` record with its transcripts re-attached). A test that asserts durability
    /// reads the tree rather than making another round trip, because the point is that the bytes
    /// landed.
    fn state(&self) -> Value {
        read_fixture_document(&self.path)
    }

    /// The tree's raw text - the index first, then every session shard - which is what "no secret
    /// anywhere in the tree" is asserted against.
    fn state_text(&self) -> String {
        let mut text = fs::read_to_string(self.state_file()).unwrap_or_else(|error| {
            panic!("`{}` must exist: {error}", self.state_file().display())
        });

        let sessions = self.path.join("harness").join("sessions");

        if let Ok(entries) = fs::read_dir(&sessions) {
            for entry in entries.flatten() {
                let file = entry.path().join("session.json");

                if let Ok(shard) = fs::read_to_string(&file) {
                    text.push('\n');
                    text.push_str(&shard);
                }
            }
        }

        text
    }

    fn agent_records(&self) -> Value {
        let text = fs::read_to_string(self.agent_file()).unwrap_or_else(|error| {
            panic!("`{}` must exist: {error}", self.agent_file().display())
        });

        serde_json::from_str(&text).expect("agents.json is JSON")
    }

    /// The names on the durable registry rows, in document order.
    fn saved_registry_names(&self) -> Vec<String> {
        self.state()["registry"]
            .as_array()
            .expect("registry rows")
            .iter()
            .map(|row| row["name"].as_str().unwrap_or_default().to_owned())
            .collect()
    }

    /// The names one HTTP page carries, in page order. Every collection page names its row `name`
    /// (`HarnessDescriptor`, `AgentCard`, `ToolSummary`), which is what `SHIPPED_AGENTS` and the tool
    /// catalogue compare against.
    fn page_names(body: &Value) -> Vec<String> {
        Root::page_field(body, "name")
    }

    /// The same helper for a page whose rows are keyed differently. The instruction index is a list of
    /// `HarnessInstructionSummaryEntry` (`harness-api.ts`, `contract.rs:1206`), whose member field is
    /// `agent` - the row is about an agent inside a harness, not about a harness.
    fn page_field(body: &Value, field: &str) -> Vec<String> {
        body["items"]
            .as_array()
            .expect("an items array")
            .iter()
            .map(|row| row[field].as_str().unwrap_or_default().to_owned())
            .collect()
    }
}

impl Drop for Root {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

/// One harness listener on an ephemeral loopback port, serving the LIBRARY router - the same
/// function the executable binds, so a passing test is evidence about the real surface.
struct TestServer {
    base: String,
    shutdown: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<()>>,
}

impl TestServer {
    async fn start(root: &Root) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("an ephemeral loopback port is available");
        let local: SocketAddr = listener
            .local_addr()
            .expect("the bound listener reports its address");

        let path = root.path.clone();
        let (sender, receiver) = oneshot::channel::<()>();

        let task = tokio::spawn(async move {
            // The receiver is awaited by value: tokio's `OneshotReceiver` polls itself in place.
            server::serve_on(listener, path, async move {
                let _ = receiver.await;
            })
            .await
            .expect("the harness listener serves until it is told to stop");
        });

        let base = format!("http://{local}");

        // One health probe proves the socket is accepting before any assertion runs. The listener
        // is bound before `serve_on` is polled, so the wait is a scheduling race, not a timeout.
        let probe = client();

        for _ in 0..200 {
            if probe
                .get(format!("{base}/v1/harness/health"))
                .send()
                .await
                .is_ok()
            {
                break;
            }

            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        Self {
            base,
            shutdown: Some(sender),
            task: Some(task),
        }
    }

    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.base)
    }

    /// Stops the listener and waits for it, which is what makes the restart test's second
    /// `serve_on` the only writer of that root's document.
    async fn stop(mut self) {
        if let Some(sender) = self.shutdown.take() {
            let _ = sender.send(());
        }

        if let Some(task) = self.task.take() {
            tokio::time::timeout(SHUTDOWN_TIMEOUT, task)
                .await
                .expect("the listener stops on the shutdown signal")
                .expect("the serve task does not panic");
        }
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        // A test that never reaches `stop()` - an assertion fired first - still releases the socket
        // here, because dropping the sender ends the graceful-shutdown future.
        self.shutdown.take();
    }
}

/// A client with pooling disabled, so a keep-alive socket from one test cannot be reused against a
/// port another test has taken over.
fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .pool_idle_timeout(Duration::ZERO)
        .pool_max_idle_per_host(0)
        .timeout(Duration::from_secs(60))
        .build()
        .expect("a plain HTTP client builds")
}

/// A response reduced to the three things the contract pins.
struct Reply {
    status: StatusCode,
    headers: HeaderMap,
    body: Value,
}

impl Reply {
    async fn read(response: reqwest::Response) -> Self {
        let status = response.status();
        let headers = response.headers().clone();
        let text = response
            .text()
            .await
            .unwrap_or_else(|error| panic!("the body is readable: {error}"));

        let body = if text.is_empty() {
            Value::Null
        } else {
            serde_json::from_str(&text)
                .unwrap_or_else(|error| panic!("a JSON body is expected, got `{text}`: {error}"))
        };

        Self {
            status,
            headers,
            body,
        }
    }

    /// Sends one request and reads the reply, so a refused write is asserted in one expression.
    async fn send(request: reqwest::RequestBuilder) -> Self {
        Self::read(
            request
                .send()
                .await
                .unwrap_or_else(|error| panic!("the request completes: {error}")),
        )
        .await
    }

    /// The error envelope's message, which every refusal test asserts verbatim.
    fn message(&self) -> &str {
        self.body
            .pointer("/error/message")
            .and_then(Value::as_str)
            .unwrap_or_else(|| {
                panic!(
                    "an `{{\"error\":{{\"message\":...}}}}` body, got `{}`",
                    self.body
                )
            })
    }

    fn header(&self, name: &HeaderName) -> Option<String> {
        self.headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned)
    }

    /// The epoch header a SUCCESSFUL JSON response carries, so nearly every test asserts it on the
    /// way past. Wave 1 criterion (iii) takes the header off error responses - `api.ts`'s
    /// `sendError` writes the body plus the cache/content headers only, and `stampContractHeaders`
    /// is reached from the success writers - so this accessor reads the 2xx/3xx half, and
    /// `assert_contract_headers` pins the absence half.
    fn epoch(&self) -> String {
        self.header(&EPOCH_HEADER)
            .expect("X-Harness-Epoch on every successful JSON response")
    }
}

/// The headers every JSON response carries. `revision` is what `X-Harness-Revision` must say, or
/// `None` when the route has no revision to stamp (`api.ts:1224-1230`).
fn assert_contract_headers(reply: &Reply, revision: Option<u64>) {
    assert_eq!(
        reply.headers["content-type"].to_str().unwrap(),
        "application/json; charset=utf-8",
        "`handler.ts:86` sets the content type, charset included"
    );
    assert_eq!(
        reply.headers["cache-control"].to_str().unwrap(),
        "no-store",
        "a control-plane read is never cacheable"
    );

    // Wave 1 criterion (iii): a refusal carries NEITHER contract header. Checked first, because a
    // caller that asks an error reply for a revision is itself a contract break.
    if reply.status.as_u16() >= 400 {
        assert_eq!(
            revision, None,
            "an error response has no revision to stamp, so a caller must not name one"
        );
        assert_eq!(
            reply.header(&EPOCH_HEADER),
            None,
            "`sendError` never reaches `stampContractHeaders`, so a 4xx/5xx body carries no \
             X-Harness-Epoch (`api.ts`'s error writer)"
        );
        assert_eq!(
            reply.header(&REVISION_HEADER),
            None,
            "and no X-Harness-Revision either"
        );

        return;
    }

    let epoch = reply.epoch();
    let tail = epoch.rsplit('-').next().unwrap_or_default().to_owned();

    assert_eq!(
        tail.len(),
        12,
        "the epoch suffix is 12 base36 characters (`api-events.ts:65-80`): `{epoch}`"
    );
    assert!(
        tail.bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit()),
        "the epoch suffix is `[0-9a-z]{{12}}`: `{epoch}`"
    );

    assert_eq!(
        reply.header(&REVISION_HEADER).is_some(),
        revision.is_some(),
        "X-Harness-Revision appears exactly when the route has a revision, and a receipt without \
         one carries none (`api.ts:1640-1643`)"
    );

    if let Some(expected) = revision {
        assert_eq!(
            reply.header(&REVISION_HEADER).unwrap(),
            expected.to_string(),
            "the header quotes the counter the route owns"
        );
    }
}

/// The boot document this process resolves from the environment: the reset target `PATCH /config`
/// nulls point at. Read through the library loader, because the CONTRACT rule under test is "a null
/// restores the boot pair" - not one machine's `HARNESS_*` values.
fn boot_config() -> ServerConfig {
    config::load_server_config(&environment::harness_runtime_env())
        .expect("the test host's HARNESS_* values are valid")
}

/// The `defaults` block the boot document must report.
fn boot_defaults(boot: &ServerConfig) -> Value {
    json!({
        "base_url": boot.base_url,
        "model": boot.model,
        "has_api_key": !boot.api_key.trim().is_empty(),
    })
}

// ---------------------------------------------------------------------------
// 1 - the bootstrap document
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_boot_document_advertises_the_contract() {
    let root = Root::new("boot");
    let server = TestServer::start(&root).await;

    let before = events::now_millis();
    let reply = Reply::send(client().get(server.url("/v1/harness"))).await;
    let after = events::now_millis();

    assert_eq!(reply.status, StatusCode::OK);
    // A boot document carries no revision: `api.ts:1316` calls `json(200, info)` without one.
    assert_contract_headers(&reply, None);

    let epoch = reply.epoch();

    assert_eq!(reply.body["api_root"], contract::HARNESS_API_ROOT);
    assert_eq!(
        reply.body["service"], "noobscript-harness",
        "`api.ts:1307` advertises the published service name"
    );
    assert_eq!(reply.body["api_version"], "v1");
    assert_eq!(reply.body["build_version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(reply.body["epoch"], epoch.as_str());

    let server_time = reply.body["server_time"]
        .as_u64()
        .expect("server_time is a millisecond clock");
    assert!(
        (before..=after).contains(&server_time),
        "server_time is this process' clock: {server_time} not in {before}..={after}"
    );

    // The boot document's numeric envelope: the nine admission figures whose caps were removed
    // by the unrestricted-admission wave publish the JS-safe sentinel; the enforced roster/ledger
    // bounds keep their own numbers.
    assert_eq!(
        reply.body["limits"],
        json!({
            "body_bytes": 9_007_199_254_740_991_u64,
            "submit_body_bytes": 9_007_199_254_740_991_u64,
            "input_chars": 9_007_199_254_740_991_u64,
            "pending_tasks": 9_007_199_254_740_991_u64,
            "thread_records": 256,
            "attachments_per_turn": 9_007_199_254_740_991_u64,
            "attachment_bytes": 9_007_199_254_740_991_u64,
            "total_attachment_bytes": 9_007_199_254_740_991_u64,
            "result_references": 9_007_199_254_740_991_u64,
            "pending_actions": 10,
            "steer_records": 64,
            "created_tools": 32,
            // `harness-api.ts:231` / `harness-server.swagger.yaml:296`: the contract publishes
            // **32768**, and advertised AND enforced are the same number in this build
            // (`contract::MODEL_TOOL_RESULT_BUDGET_BYTES`); `tests/foundation.rs` pins both
            // figures and their equality.
            "tool_result_bytes": 32_768,
            "page_limit_default": 25,
            "page_limit_max": 9_007_199_254_740_991_u64,
        })
    );

    // `harness-api.ts:216-226`: every advertised capability has a backing route in this build.
    assert_eq!(
        reply.body["capabilities"],
        json!({
            "websocket_stream": true,
            "tool_execution": true,
            "tool_registration": true,
            "transcript_editing": true,
            "command_dispatch": true,
            "model_discovery": true,
            "harness_definition_writes": true,
            "agent_writes": true,
            "persistent_threads": true,
        })
    );

    // The link map is keyed by route id and follows the mount (`api.ts:1293-1303`).
    assert_eq!(
        reply.body["links"],
        json!({
            "self": "/v1/harness",
            "health": "/v1/harness/health",
            "config": "/v1/harness/config",
            "harnesses": "/v1/harness/harnesses",
            "agents": "/v1/harness/agents",
            "tools": "/v1/harness/tools",
            // T10: the plugin collection the front-end's Plugins pane reads. A missing link is a
            // pane that never loads, which is exactly the failure this uplift is about.
            "plugins": "/v1/harness/plugins",
            "models": "/v1/harness/models",
            "knowledge_call": "/v1/harness/knowledge/call",
            "knowledge_snapshot": "/v1/harness/knowledge/snapshot",
            "knowledge_flush": "/v1/harness/knowledge/flush",
            "knowledge_dispose": "/v1/harness/knowledge/dispose",
            "sessions": "/v1/harness/sessions",
            "stream": "/v1/harness/stream",
        })
    );
    assert_eq!(reply.body["links"].as_object().expect("links").len(), 14);

    // A verb the route does not declare is a 405 naming the allowed list (`api.ts:4010-4013`).
    let wrong = Reply::send(client().post(server.url("/v1/harness"))).await;

    assert_eq!(wrong.status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(wrong.message(), "Use GET for /v1/harness.");
    assert_contract_headers(&wrong, None);

    server.stop().await;
}

// ---------------------------------------------------------------------------
// 2 - health
// ---------------------------------------------------------------------------

#[tokio::test]
async fn health_reports_the_live_session_count() {
    let root = Root::new("health");
    let server = TestServer::start(&root).await;

    let reply = Reply::send(client().get(server.url("/v1/harness/health"))).await;

    assert_eq!(reply.status, StatusCode::OK);
    assert_contract_headers(&reply, None);

    // `api.ts:1319-1324`: exactly three members, and `sessions` is the live store count. Nothing a
    // T5a route can do creates a session, so the honest figure on a fresh root is 0.
    assert_eq!(
        reply.body,
        json!({ "ok": true, "sessions": 0, "epoch": reply.epoch() })
    );
    assert_eq!(reply.body.as_object().expect("a closed object").len(), 3);

    server.stop().await;
}

// ---------------------------------------------------------------------------
// 3 - the mount guard
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_legacy_prefix_is_a_404_that_names_the_canonical_root() {
    let root = Root::new("legacy-mount");
    let server = TestServer::start(&root).await;

    // T13 removed the `/api` mount. An alias would keep the old surface alive behind a flag nobody
    // can see, so the answer names the root this server DOES serve (`api.ts:3987-3989`).
    for (path, mount) in [
        ("/api/sessions", "/api"),
        ("/api", "/api"),
        ("/", "/"),
        ("/health", "/health"),
        ("/v1/harnesss", "/v1"),
    ] {
        let reply = Reply::send(client().get(server.url(path))).await;

        assert_eq!(
            reply.status,
            StatusCode::NOT_FOUND,
            "`{path}` is not mounted"
        );
        assert_eq!(
            reply.message(),
            format!("This server serves /v1/harness; \"{mount}\" is not mounted.")
        );
        assert_contract_headers(&reply, None);
    }

    server.stop().await;
}

// ---------------------------------------------------------------------------
// 4 - unknown routes, wrong verbs, and the stream mount
// ---------------------------------------------------------------------------

#[tokio::test]
async fn an_unknown_route_names_the_request_and_the_stream_answers_400() {
    let root = Root::new("unknown");
    let server = TestServer::start(&root).await;

    for path in [
        "/v1/harness/nope",
        "/v1/harness/harnesses/instruct/nope",
        "/v1/harness/sessions/a/b/c/d/e",
        "/v1/harness/sessions/a/turns/b/nope",
    ] {
        let reply = Reply::send(client().get(server.url(path))).await;

        assert_eq!(
            reply.status,
            StatusCode::NOT_FOUND,
            "`{path}` has no template"
        );
        assert_eq!(
            reply.message(),
            format!("Unknown API route: GET {path}"),
            "the refusal quotes the method and the path the caller used"
        );
        assert_contract_headers(&reply, None);
    }

    // A path that exists but not for this verb lists EVERY method the route declares, in the order
    // the route table declares them (`api.ts:3925-3974`).
    let deleted = Reply::send(client().delete(server.url("/v1/harness/health"))).await;

    assert_eq!(deleted.status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(deleted.message(), "Use GET for /v1/harness/health.");

    let sessions = Reply::send(client().put(server.url("/v1/harness/sessions"))).await;

    assert_eq!(sessions.status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(
        sessions.message(),
        "Use GET, POST for /v1/harness/sessions."
    );

    let transcript = Reply::send(client().delete(server.url("/v1/harness/config"))).await;

    assert_eq!(transcript.status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(
        transcript.message(),
        "Use GET, PATCH for /v1/harness/config."
    );

    // The stream mount: a plain GET that reaches the JSON dispatcher asked for an upgrade it did
    // not send (`api.ts:3906-3912`, the sentence `queue.test.ts:1090` pins).
    let stream = Reply::send(client().get(server.url("/v1/harness/stream"))).await;

    assert_eq!(stream.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        stream.message(),
        "GET /stream expects a WebSocket upgrade (Sec-WebSocket-Key/Version) for the harness.v1 subprotocol."
    );

    // WAVE 2-C: parity, not deviation. TypeScript's handshake refusals are written by
    // `rejectUpgrade` (`stream/transport.ts:134-146`), which writes the JSON body plus
    // `Content-Type`/`Content-Length`/`Connection: close` and the caller's extra lines and NOTHING
    // else — the mount's `X-Harness-Epoch` rides the 101 lines only (`transport.ts:655-666` from
    // `mount.ts:146`). The dispatcher's own error writer agrees (`sendError` never reaches
    // `stampContractHeaders`), so this refusal is now an ordinary error response and the shared
    // helper proves it: content type, `no-store`, and NEITHER contract header.
    assert_contract_headers(&stream, None);
    assert_eq!(
        stream.header(&EPOCH_HEADER),
        None,
        "a handshake refusal names no epoch - the client has not been told which server refused it \
         (`stream/transport.ts:134-146`); the header appears only on the 101 (`tests/stream.rs`)"
    );
    assert_eq!(
        stream.header(&REVISION_HEADER),
        None,
        "and never a revision - the record store did not move"
    );

    server.stop().await;
}

// ---------------------------------------------------------------------------
// 5 - configuration
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_config_document_reports_defaults_runtime_and_writable_fields() {
    let root = Root::new("config-shape");
    let server = TestServer::start(&root).await;
    let boot = boot_config();

    let reply = Reply::send(client().get(server.url("/v1/harness/config"))).await;

    assert_eq!(reply.status, StatusCode::OK);
    // A read stamps the counter it landed at, and a fresh runtime has never written config.
    assert_contract_headers(&reply, Some(0));

    assert_eq!(
        reply.body["writable_fields"],
        json!(["settings.base_url", "settings.model", "settings.api_key"]),
        "`api.ts:1332` - the only three writable paths over HTTP"
    );

    // Key-free by contract: the value never appears, only its presence.
    assert_eq!(reply.body["defaults"], boot_defaults(&boot));
    assert!(
        reply.body["defaults"].get("api_key").is_none(),
        "the credential is never serialized on the wire"
    );

    // The runtime block is deployment-owned and always present (`api-reads.ts:155-164`).
    assert_eq!(
        reply.body["runtime"],
        json!({
            "thread_execution": boot.thread_execution,
            "worker_idle_ms": boot.worker_idle_ms,
            "max_lane_workers": boot.max_lane_workers,
            "worker_handshake_ms": boot.worker_handshake_ms,
        })
    );
    assert_eq!(reply.body["revision"], 0);
    assert_eq!(reply.body.as_object().expect("a closed object").len(), 4);

    server.stop().await;
}

#[tokio::test]
async fn a_config_patch_moves_the_defaults_and_survives_a_restart() {
    let root = Root::new("config-patch");
    let server = TestServer::start(&root).await;
    let boot = boot_config();

    let patched = Reply::send(
        client()
            .patch(server.url("/v1/harness/config"))
            .json(&json!({
                "settings": {
                    "base_url": "http://provider.test/v1",
                    "model": "provider/model-x",
                }
            })),
    )
    .await;

    assert_eq!(patched.status, StatusCode::OK);
    // The document comes back on the NEW revision, because the route bumps first and THEN builds it
    // (`api.ts:1457-1461`).
    assert_contract_headers(&patched, Some(1));
    assert_eq!(patched.body["revision"], 1);
    assert_eq!(
        patched.body["defaults"],
        json!({
            "base_url": "http://provider.test/v1",
            "model": "provider/model-x",
            "has_api_key": !boot.api_key.trim().is_empty(),
        })
    );

    let again = Reply::send(client().get(server.url("/v1/harness/config"))).await;

    assert_eq!(
        again.body["defaults"]["base_url"],
        "http://provider.test/v1"
    );
    assert_eq!(
        again.body["revision"], 1,
        "a read never advances the counter"
    );

    // DURABILITY, from the file: exactly the two keys TS writes, with `baseURL` spelled capital-URL
    // (`sessions.ts:2691`), and no tombstone list while nothing was deleted (`:2688`).
    let state = root.state();

    assert_eq!(
        state["globalSettings"],
        json!({ "baseURL": "http://provider.test/v1", "model": "provider/model-x" })
    );
    // The v2 header stamps the shard-split version (`persistence.ts:223`), not the v1 figure.
    assert_eq!(state["version"], persistence::HARNESS_DATABASE_VERSION);
    assert_eq!(state["sessions"], json!([]));
    assert_eq!(
        root.saved_registry_names(),
        SHIPPED_HARNESSES
            .iter()
            .map(|name| (*name).to_string())
            .collect::<Vec<_>>(),
        "`sessions.ts:2681` writes every registry entry, unmodified built-ins included"
    );
    assert!(
        state.get("deleted").is_none(),
        "an empty tombstone list stays absent"
    );
    assert!(
        !root.state_text().contains("apiKey"),
        "the document has no credential member at all (`persistence.ts:1241` refuses one)"
    );

    server.stop().await;

    // A SECOND runtime over the same root - the restart the per-root cache would otherwise hide -
    // must read the saved pair off the disk.
    runtime::evict_runtime(&root.path);
    let restarted = TestServer::start(&root).await;

    let after_restart = Reply::send(client().get(restarted.url("/v1/harness/config"))).await;

    assert_eq!(
        after_restart.body["defaults"],
        json!({
            "base_url": "http://provider.test/v1",
            "model": "provider/model-x",
            "has_api_key": !boot.api_key.trim().is_empty(),
        }),
        "a saved `PATCH /config` result is applied at construction (`api.ts:840-849`)"
    );
    assert_eq!(
        after_restart.body["revision"], 0,
        "the counter is per-process, which is exactly why a cursor is only comparable inside one \
         epoch (`harness-api.ts:15-23`)"
    );

    restarted.stop().await;
}

#[tokio::test]
async fn config_null_semantics_and_the_three_credential_channels() {
    let root = Root::new("config-credential");
    let server = TestServer::start(&root).await;
    let boot = boot_config();
    let boot_has_key = !boot.api_key.trim().is_empty();

    let patch = |body: Value| {
        let url = server.url("/v1/harness/config");
        async move { Reply::send(client().patch(url).json(&body)).await }
    };

    // 1. A base URL move does NOT move the credential's home: `api.ts:831-833` states the scope
    //    follows only an explicit `api_key` write, so the advertised claim is unchanged.
    let moved = patch(json!({"settings": {"base_url": "http://elsewhere.test/v1"}})).await;

    assert_eq!(moved.status, StatusCode::OK);
    assert_eq!(
        moved.body["defaults"]["base_url"],
        "http://elsewhere.test/v1"
    );
    assert_eq!(
        moved.body["defaults"]["has_api_key"], boot_has_key,
        "a `base_url` patch changes where sessions GO, not what this process holds"
    );

    // 2. An explicit key issues a NEW process-only credential, and the claim follows it.
    let issued = patch(json!({"settings": {"api_key": "sk-test-credential"}})).await;

    assert_eq!(issued.status, StatusCode::OK);
    assert_eq!(issued.body["defaults"]["has_api_key"], true);

    // 3. The key is never echoed, and it never reaches the document.
    assert!(issued.body["defaults"].get("api_key").is_none());
    assert!(
        !root.state_text().contains("sk-test-credential"),
        "state.json holds no secret, so an api key set over HTTP stays process-only"
    );

    // 4. An explicit empty string means "no key" - the credential rule and the advertisement both
    //    enforce it (`api.ts:1441-1445`).
    let cleared = patch(json!({"settings": {"api_key": ""}})).await;

    assert_eq!(cleared.body["defaults"]["has_api_key"], false);

    // 5. `null` restores the SHIPPED credential together with the provider it belongs to - not
    //    "no key" (`api.ts:1428-1431`).
    let reset = patch(json!({"settings": {"api_key": null}})).await;

    assert_eq!(
        reset.body["defaults"]["has_api_key"], boot_has_key,
        "a null key write restores the boot claim, whatever the boot claim was"
    );

    // 6. `null` on the endpoint pair restores the BOOT document, not the previous patch
    //    (`api.ts:1384-1385`, whose reset target is `defaults`).
    let restored = patch(json!({"settings": {"base_url": null, "model": null}})).await;

    assert_eq!(restored.body["defaults"], boot_defaults(&boot));
    assert_eq!(
        root.state()["globalSettings"],
        json!({ "baseURL": boot.base_url, "model": boot.model }),
        "the restored pair is what the next restart boots with"
    );

    server.stop().await;
}

#[tokio::test]
async fn every_refused_config_patch_leaves_the_settings_untouched() {
    let root = Root::new("config-atomic");
    let server = TestServer::start(&root).await;
    let boot = boot_config();

    // The T39 regression: a write-as-you-go loop answered 400 for a late key while the EARLIER keys
    // had already moved the live defaults. Every case below must be a refusal AND a no-op. The
    // 2048/256 length caps are gone (unrestricted-admission wave), so a long value is no longer a
    // refusal case; the long-value ACCEPTANCE is asserted at the end of this test instead.
    let long_url = "http://provider.test/".repeat(200);
    let long_model = "m".repeat(257);

    assert_eq!(long_url.chars().count(), 4_200);

    let cases: Vec<(Value, u16, &str)> = vec![
        (
            json!({ "title": "x" }),
            400,
            "Unknown field \"title\". Allowed fields: settings.",
        ),
        (
            json!({}),
            400,
            "A config patch requires a \"settings\" object.",
        ),
        (
            json!({ "settings": {} }),
            400,
            "A config patch must change at least one setting.",
        ),
        (
            json!({ "settings": null }),
            400,
            "A config patch requires a \"settings\" object.",
        ),
        (
            json!({ "settings": [] }),
            400,
            "A config patch requires a \"settings\" object.",
        ),
        (
            // A deployment-only knob stays enforceable rather than being prose: the allowed set
            // refuses it by name (`api.ts:1376-1378`).
            json!({ "settings": { "thread_execution": "worker" } }),
            400,
            "Unknown field \"thread_execution\". Allowed fields: base_url, model, api_key.",
        ),
        (
            json!({ "settings": { "worker_idle_ms": 5 } }),
            400,
            "Unknown field \"worker_idle_ms\". Allowed fields: base_url, model, api_key.",
        ),
        (
            json!({ "settings": { "base_url": 5 } }),
            400,
            "\"settings.base_url\" must be a string or null.",
        ),
        (
            json!({ "settings": { "api_key": true } }),
            400,
            "\"settings.api_key\" must be a string or null.",
        ),
        (
            json!({ "settings": { "base_url": "   " } }),
            400,
            "A provider base URL cannot be empty.",
        ),
        (
            // The second defect: the refusal is for the FIRST key, but `model` was already
            // assigned by the time it ran. A refused patch must move nothing.
            json!({ "settings": { "base_url": "", "model": "moved-by-a-refused-patch" } }),
            400,
            "A provider base URL cannot be empty.",
        ),
        (json!([]), 400, "The request body must be a JSON object."),
        (
            json!("text"),
            400,
            "The request body must be a JSON object.",
        ),
        (json!(7), 400, "The request body must be a JSON object."),
        (Value::Null, 400, "The request body must be a JSON object."),
    ];

    for (body, status, message) in &cases {
        let reply = Reply::send(client().patch(server.url("/v1/harness/config")).json(body)).await;

        assert_eq!(
            reply.status.as_u16(),
            *status,
            "`{body}` answers {status}: got `{}`",
            reply.body
        );
        assert_eq!(reply.message(), *message, "`{body}` states the refusal");
        assert_eq!(
            reply.header(&REVISION_HEADER),
            None,
            "a refusal never carries a revision"
        );
    }

    // Nothing moved: the same defaults, the same revision, and no document written by a refused
    // patch.
    let after = Reply::send(client().get(server.url("/v1/harness/config"))).await;

    assert_eq!(after.body["defaults"], boot_defaults(&boot));
    assert_eq!(
        after.body["revision"], 0,
        "a refused patch never bumps the counter"
    );
    assert!(
        !root.path.join("harness").join("state.json").exists(),
        "every write in this test was refused, so nothing was committed"
    );

    // The retired length caps are not a refusal case: a long-but-valid pair is ACCEPTED and moves
    // the live defaults, which is the proof the cap was removed rather than renamed.
    let long_accepted = Reply::send(client().patch(server.url("/v1/harness/config")).json(
        &json!({ "settings": { "base_url": long_url.clone(), "model": long_model.clone() } }),
    ))
    .await;

    assert_eq!(long_accepted.status, StatusCode::OK);
    assert_eq!(long_accepted.body["defaults"]["base_url"], json!(long_url));
    assert_eq!(long_accepted.body["defaults"]["model"], json!(long_model));

    server.stop().await;
}

// ---------------------------------------------------------------------------
// 6 - harness definitions
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_definition_catalogue_is_listed_read_and_described() {
    let root = Root::new("harness-read");
    let server = TestServer::start(&root).await;

    let page = Reply::send(client().get(server.url("/v1/harness/harnesses"))).await;

    assert_eq!(page.status, StatusCode::OK);
    // T7b: `GET /harnesses` is the ONE page route that stamps no `X-Harness-Revision`. TS calls
    // `json(200, pageMeta(...))` with two arguments (`api.ts:1503-1509`), so the collection
    // revision lives only in the page BODY - while every other page route passes the third
    // argument (`/tools` at `api.ts:1842`, `/agents` at `:1696-1704`).
    assert_contract_headers(&page, None);
    assert!(
        page.header(&REVISION_HEADER).is_none(),
        "the harness list carries no revision header (`api.ts:1503-1509`)"
    );
    assert_eq!(page.body["revision"], 0, "the figure still rides the body");
    assert_eq!(
        Root::page_names(&page.body),
        SHIPPED_HARNESSES,
        "the shipped catalogue, in `presets.ts:529-538` order"
    );
    // Public cards carry no deployment-only required metadata; every card is deletable.
    for row in page.body["items"].as_array().expect("catalogue rows") {
        assert!(
            row.get("required").is_none(),
            "a public card omits `required`"
        );
    }

    // Eight rows on one page, and `limit` echoes the EFFECTIVE size - the served count, not
    // the requested cap (`api-paging.ts:142-153`).
    assert_eq!(page.body["limit"], 8);
    assert_eq!(page.body["next_cursor"], Value::Null);
    assert!(page.body["observed_at"].is_u64());

    // The filter is a case-insensitive substring over `name title description` joined with single
    // spaces (`api.ts:1494-1499`), and `?q=` is absent, not empty (`paramOf`).
    for (query, expected) in [
        ("q=research", vec!["instruct", "research", "planner"]),
        ("q=REVIEW", vec!["instruct", "reviewer", "planner"]),
        ("q=Explore", vec!["research"]),
        ("q=Analyst", vec!["workspace"]),
        // The retired visible title and the old Rust prose are gone: nothing in the shipped
        // eight says "Coder" or "Skeptical" any more.
        ("q=Coder", Vec::<&str>::new()),
        ("q=Skeptical", Vec::<&str>::new()),
        // `summarizer` is a MEMBER of every live harness but appears in none of the three
        // fields the filter reads, which is what proves the field set (`api.ts:1497-1499`).
        ("q=summarizer", Vec::<&str>::new()),
        ("q=", SHIPPED_HARNESSES.to_vec()),
        ("q=nothing-matches-this", Vec::<&str>::new()),
    ] {
        let filtered =
            Reply::send(client().get(server.url(&format!("/v1/harness/harnesses?{query}")))).await;

        assert_eq!(
            filtered.status,
            StatusCode::OK,
            "`{query}` is a filter, not a refusal"
        );
        assert_eq!(
            Root::page_names(&filtered.body),
            expected,
            "`{query}` selects exactly this set"
        );
    }

    // The identified read: a card plus the per-agent maps, the resolved core tools, and the
    // instruction SUMMARY (`api.ts:1474-1486`).
    let one = Reply::send(client().get(server.url("/v1/harness/harnesses/instruct"))).await;

    assert_eq!(one.status, StatusCode::OK);
    assert_contract_headers(&one, Some(0));

    let harness = &one.body["harness"];
    let instruct = harness.as_object().expect("a flat card");

    assert_eq!(harness["name"], "instruct");
    assert_eq!(harness["title"], "Instruct");
    assert_eq!(harness["entry"], "instruct");
    assert_eq!(harness["builtin"], true);
    assert!(
        harness.get("required").is_none(),
        "definition omits `required`"
    );
    assert_eq!(harness["requires_endpoint"], true);
    assert_eq!(harness["definition_revision"], 0);
    // The roster is DECLARATION order - the subject, then the other specialists WITHOUT the
    // Manager (only the Manager card may delegate to the Manager), then `summarizer`
    // (`presets.ts:232-260`).
    assert_eq!(
        harness["agents"],
        json!([
            "instruct",
            "general",
            "research",
            "workspace",
            "reviewer",
            "debugger",
            "summarizer"
        ]),
        "the shipped roster"
    );
    assert_eq!(
        harness["ranks"],
        json!({
            "instruct": "A",
            "general": "B",
            "research": "B",
            "workspace": "B",
            "reviewer": "B",
            "debugger": "B",
            "summarizer": "B"
        }),
        "the entry is Rank A and every delegate is Rank B (`presets.ts` `ENTRY_RANK`/`TEAM_RANK`)"
    );
    assert!(harness["core_tools"].is_array());
    assert!(
        harness.get("agent_models").is_none(),
        "the map is emitted only when the harness overrides something"
    );
    assert_eq!(
        harness["instruction_summary"]
            .as_array()
            .expect("rows")
            .len(),
        // One row per roster member of the shipped `instruct` card (the entry plus its six
        // delegates), each stamped with the layer its text came from.
        7
    );
    assert_eq!(harness["instruction_summary"][0]["source"], "catalogue");
    assert_eq!(
        instruct.keys().cloned().collect::<Vec<_>>().len(),
        // Ten card members, plus the three only a DEFINITION read adds: `agent_models`,
        // `agent_instructions`, and the preset-history map `agent_prefixes` - the field this build
        // moved onto the definition so a read can tell a seeded band from an operator band.
        13,
        "a card's ten members, plus the three only a definition read adds"
    );

    let required_card = Reply::send(client().get(server.url("/v1/harness/harnesses/chat"))).await;
    assert_eq!(required_card.status, StatusCode::OK);
    assert!(required_card.body["harness"].get("required").is_none());

    // The instruction index and one member's text (`api.ts:1646-1678`).
    let index =
        Reply::send(client().get(server.url("/v1/harness/harnesses/instruct/instructions"))).await;
    let text = Reply::send(
        client().get(server.url("/v1/harness/harnesses/instruct/instructions/research")),
    )
    .await;

    let catalogue = AgentCatalogue::builtin();
    let research = catalogue.effective("research").expect("a shipped profile");
    let research_chars = u64::try_from(research.instruction.chars().count()).unwrap();

    assert_eq!(index.status, StatusCode::OK);
    assert_contract_headers(&index, None);
    assert_eq!(index.body["harness_name"], "instruct");
    // One row per ROSTER member, in ROSTER ORDER (`api.ts:1646-1678` projects the definition's
    // own list, it does not re-sort it): the shipped `instruct` card's seven members.
    assert_eq!(index.body["total"], 7);
    assert_eq!(
        Root::page_field(&index.body, "agent"),
        [
            "instruct",
            "general",
            "research",
            "workspace",
            "reviewer",
            "debugger",
            "summarizer",
        ],
        "an instruction index row is keyed `agent`, not `name`"
    );
    assert_eq!(
        index.body["items"][0],
        json!({
            "agent": "instruct",
            "source": "catalogue",
            "overridden": false,
            "chars": u64::try_from(
                catalogue
                    .effective("instruct")
                    .expect("a shipped profile")
                    .instruction
                    .chars()
                    .count()
            )
            .unwrap(),
        }),
        "one row per member, with provenance and LENGTH - never the text"
    );
    assert_eq!(
        // The second row is the card's first delegate. R2 ported the `general` profile, so this row
        // is no longer an empty placeholder: it resolves the shipped identity text like every other
        // member (`presets.ts` names `general` on the `instruct` card's roster).
        index.body["items"][1],
        json!({
            "agent": "general",
            "source": "catalogue",
            "overridden": false,
            "chars": u64::try_from(
                catalogue
                    .effective("general")
                    .expect("the ported general profile")
                    .instruction
                    .chars()
                    .count()
            )
            .unwrap(),
        })
    );

    assert_eq!(text.status, StatusCode::OK);
    assert_contract_headers(&text, None);
    assert_eq!(
        text.body,
        json!({
            "harness_name": "instruct",
            "agent": "research",
            "source": "catalogue",
            "instruction": research.instruction,
            "guidelines": research.guidelines,
            "chars": research_chars,
        })
    );

    // An unknown harness, and a member this definition does not select.
    let missing_harness = Reply::send(client().get(server.url("/v1/harness/harnesses/nope"))).await;

    assert_eq!(missing_harness.status, StatusCode::NOT_FOUND);
    assert_eq!(missing_harness.message(), "Unknown harness \"nope\".");

    let not_member =
        Reply::send(client().get(server.url("/v1/harness/harnesses/instruct/instructions/ghost")))
            .await;

    assert_eq!(not_member.status, StatusCode::NOT_FOUND);
    assert_eq!(
        not_member.message(),
        "Agent \"ghost\" is not a member of harness \"instruct\"."
    );

    server.stop().await;
}

#[tokio::test]
async fn a_harness_write_round_trips_persists_and_deletes() {
    let root = Root::new("harness-write");
    let server = TestServer::start(&root).await;

    let created = Reply::send(
        client()
            .post(server.url("/v1/harness/harnesses"))
            .json(&json!({
                "name": "t5a-suite",
                "title": "T5a Suite",
                "description": "A harness this test owns.",
                "agents": ["planner", "research"],
                "entry": "planner",
                "agent_models": { "research": "provider/model-y" },
                "agent_instructions": { "research": "Suite-specific prose." },
                // T7b: the third map of the same shape (`api.ts:1523`, `harness-api.ts:484`). The
                // padded value is stored TRIMMED (`registry.ts:577`), and `#abc` is a legal 3-digit
                // hex color (`registry.ts:164`).
                "agent_colors": { "research": "  #0A86FF  ", "planner": "#abc" },
            })),
    )
    .await;

    assert_eq!(created.status, StatusCode::CREATED);
    assert_contract_headers(&created, Some(1));
    assert_eq!(created.body["harness"]["name"], "t5a-suite");
    assert_eq!(created.body["harness"]["builtin"], false);
    assert_eq!(created.body["harness"]["entry"], "planner");
    assert_eq!(
        created.body["harness"]["ranks"],
        json!({ "planner": "A", "research": "B" }),
        "an omitted `ranks` fills the entry at A and every other member at B (`toolbox.ts resolveRosterRanks`)"
    );
    assert_eq!(
        created.body["harness"]["agents"],
        json!(["planner", "research"]),
        "the roster is the DECLARATION order the body stated, not a derived set"
    );
    assert_eq!(
        created.body["harness"]["agent_models"],
        json!({ "research": "provider/model-y" })
    );
    assert_eq!(
        created.body["harness"]["agent_colors"],
        json!({ "planner": "#abc", "research": "#0A86FF" }),
        "the color map round-trips through the definition read, trimmed"
    );
    assert_eq!(created.body["harness"]["definition_revision"], 1);

    // A CARD never carries the maps: `harnessCardOf` (`api-reads.ts:1070-1081`) emits identity,
    // membership and tools only, so the colors live on the identified read alone.
    let card = Reply::send(client().get(server.url("/v1/harness/harnesses/t5a-suite"))).await;

    assert_eq!(card.status, StatusCode::OK);
    assert_eq!(
        card.body["harness"].get("agent_colors"),
        created.body["harness"].get("agent_colors"),
        "the identified read answers the same map"
    );
    let listed = Reply::send(client().get(server.url("/v1/harness/harnesses?limit=100"))).await;
    let listed_row = listed.body["items"]
        .as_array()
        .unwrap_or(&Vec::new())
        .iter()
        .find(|row| row["name"] == "t5a-suite")
        .cloned()
        .expect("the created card is listed");

    assert!(
        listed_row.get("agent_colors").is_none()
            && listed_row.get("agent_models").is_none()
            && listed_row.get("instruction_summary").is_none(),
        "a card omits every map (`api-reads.ts:1070-1081`): {listed_row}"
    );

    // The duplicate refusal is the registry's, and it is a CONFLICT (`api.ts:1534-1535`).
    let duplicate = Reply::send(
        client()
            .post(server.url("/v1/harness/harnesses"))
            .json(&json!({ "name": "t5a-suite", "agents": ["planner"] })),
    )
    .await;

    assert_eq!(duplicate.status, StatusCode::CONFLICT);
    assert_eq!(duplicate.message(), "Harness \"t5a-suite\" already exists.");

    // An unknown roster member is a 400 that lists the known names: the registry's selectability
    // gate (`registry.ts:329-353`), and the field it names is the field that carried the id.
    let unknown_primary = Reply::send(
        client()
            .post(server.url("/v1/harness/harnesses"))
            .json(&json!({ "name": "t5a-ghost", "agents": ["ghost"] })),
    )
    .await;

    assert_eq!(unknown_primary.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        unknown_primary.message(),
        "`agents` names unknown agent \"ghost\". Known agents: general, instruct, research, workspace, reviewer, planner, debugger, summarizer."
    );

    // The refusals this ROUTE owns, all before any typed decode (`api.ts:1515-1532`).
    for (body, message) in [
        (
            json!({ "agents": ["planner"] }),
            "A harness definition requires a \"name\".",
        ),
        (
            // The retired "requires a primary" sentence is gone with the field: an omitted roster
            // is the roster's own refusal, which is what `normalizeRoster` answers for a body
            // that never named an agent (`registry.ts:517-552`).
            json!({ "name": "t5a-no-agents" }),
            "`agents` must be a non-empty array of agent names.",
        ),
        (
            json!({ "name": "t5a bad!", "agents": ["planner"] }),
            "`name` must start with a letter and contain only letters, digits, \"_\" or \"-\", at most 64 characters.",
        ),
        (
            json!({ "name": "x", "agents": ["planner"], "color": "red" }),
            // The accepted set is the contract's ELEVEN create fields IN DECLARATION ORDER,
            // because the sentence prints them as declared (`api.ts` postHarness +
            // `requireBodyFields`). T6 added `default_model` between `agent_models` and
            // `agent_instructions`.
            "Unknown field \"color\". Allowed fields: name, title, description, agents, entry, ranks, agent_models, default_model, agent_instructions, agent_prefixes, agent_colors.",
        ),
        (
            json!({"name": "t5a-color", "agents": ["planner"], "agent_colors": {"ghost": "#fff"}}),
            "`agentColors` names \"ghost\", which is not a member of this harness. Members: planner.",
        ),
        (
            json!({"name": "t5a-color", "agents": ["planner"], "agent_colors": {"planner": "reddish"}}),
            "`agentColors.planner` must be a CSS hex color (#rgb, #rgba, #rrggbb or #rrggbbaa). Received \"reddish\".",
        ),
        (
            json!({"name": "t5a-color", "agents": ["planner"], "agent_colors": {"planner": "   "}}),
            "`agentColors.planner` cannot be empty. Omit the key to leave this agent uncolored.",
        ),
        (
            json!({"name": "t5a-color", "agents": ["planner"], "agent_colors": {"planner": "#ab"}}),
            "`agentColors.planner` must be a CSS hex color (#rgb, #rgba, #rrggbb or #rrggbbaa). Received \"#ab\".",
        ),
        (
            json!({"name": "t5a-color", "agents": ["planner"], "agent_colors": {"planner": "0xff0000"}}),
            "`agentColors.planner` must be a CSS hex color (#rgb, #rgba, #rrggbb or #rrggbbaa). Received \"0xff0000\".",
        ),
        (json!([]), "The request body must be a JSON object."),
    ] {
        let reply = Reply::send(
            client()
                .post(server.url("/v1/harness/harnesses"))
                .json(&body),
        )
        .await;

        assert_eq!(reply.status, StatusCode::BAD_REQUEST, "`{body}` is refused");
        assert_eq!(reply.message(), message);
    }

    // PATCH moves the card and the counters; the row is durable.
    let patched = Reply::send(
        client()
            .patch(server.url("/v1/harness/harnesses/t5a-suite"))
            .json(&json!({ "title": "Renamed Suite" })),
    )
    .await;

    assert_eq!(patched.status, StatusCode::OK);
    assert_contract_headers(&patched, Some(2));
    assert_eq!(patched.body["harness"]["title"], "Renamed Suite");
    assert_eq!(patched.body["harness"]["definition_revision"], 2);

    // T7b: `agent_colors` REPLACES the map it names (`harness-api.ts:491`, `registry.ts:1386-1389`)
    // - an omitted key of the old map is dropped, not merged - and a colors-only patch IS a change
    // (`registry.ts:1406-1416`), so it moves the same two counters as a team edit.
    let recolored = Reply::send(
        client()
            .patch(server.url("/v1/harness/harnesses/t5a-suite"))
            .json(&json!({ "agent_colors": { "planner": "#000000" } })),
    )
    .await;

    assert_eq!(
        recolored.status,
        StatusCode::OK,
        "a colors-only patch is a change: {}",
        recolored.body
    );
    assert_contract_headers(&recolored, Some(3));
    assert_eq!(
        recolored.body["harness"]["agent_colors"],
        json!({ "planner": "#000000" }),
        "the stated map replaces the stored one"
    );
    assert_eq!(
        recolored.body["harness"]["agent_models"],
        json!({ "research": "provider/model-y" }),
        "replacing the colors leaves the other two maps alone"
    );

    // `{}` is the explicit clear, and an empty map is emitted as NO key at all
    // (`api-reads.ts:1104-1106`), so the definition read keeps its pre-R2 shape.
    let cleared = Reply::send(
        client()
            .patch(server.url("/v1/harness/harnesses/t5a-suite"))
            .json(&json!({ "agent_colors": {} })),
    )
    .await;

    assert_eq!(cleared.status, StatusCode::OK);
    assert_contract_headers(&cleared, Some(4));
    assert!(
        cleared.body["harness"].get("agent_colors").is_none(),
        "a cleared map is absent, not an empty object: {}",
        cleared.body["harness"]
    );

    // The durable row states the map under its camelCase document key (`persistence.ts:131`), and
    // a membership change drops a removed member's swatch - the drop rule itself is pinned in
    // `tests/data_plane.rs`, where it cannot disturb this row's other assertions.
    let repainted = Reply::send(
        client()
            .patch(server.url("/v1/harness/harnesses/t5a-suite"))
            .json(&json!({ "agent_colors": { "planner": "#ff0000" } })),
    )
    .await;

    assert_eq!(repainted.status, StatusCode::OK);

    let empty_patch = Reply::send(
        client()
            .patch(server.url("/v1/harness/harnesses/t5a-suite"))
            .json(&json!({})),
    )
    .await;

    assert_eq!(empty_patch.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        empty_patch.message(),
        "A patch must change at least one field."
    );

    let unknown_patch = Reply::send(
        client()
            .patch(server.url("/v1/harness/harnesses/ghost"))
            .json(&json!({ "title": "x" })),
    )
    .await;

    assert_eq!(unknown_patch.status, StatusCode::NOT_FOUND);
    assert_eq!(unknown_patch.message(), "Unknown harness \"ghost\".");

    let state = root.state();

    assert_eq!(
        root.saved_registry_names(),
        [
            "general".to_string(),
            "instruct".to_string(),
            "research".to_string(),
            "workspace".to_string(),
            "reviewer".to_string(),
            "planner".to_string(),
            "debugger".to_string(),
            "chat".to_string(),
            "t5a-suite".to_string(),
        ],
        "a created entry joins the durable list in creation order"
    );
    let saved = state["registry"]
        .as_array()
        .expect("registry rows")
        .iter()
        .find(|row| row["name"] == "t5a-suite")
        .expect("the created row is durable");

    assert_eq!(saved["title"], "Renamed Suite");
    // T7b: the color map is durable metadata, written under the document's camelCase key
    // (`persistence.ts:131`, `registry.ts:616-639`).
    assert_eq!(saved["agentColors"], json!({ "planner": "#ff0000" }));
    assert_eq!(saved["builtin"], false);
    assert_eq!(saved["editable"], true);
    assert_eq!(saved["entry"], "planner");
    assert_eq!(saved["agents"], json!(["planner", "research"]));
    assert!(
        state.get("deleted").is_none(),
        "no built-in has been removed yet"
    );

    // DELETE: a user row leaves nothing behind, so `tombstoned` is false.
    let deleted = Reply::send(client().delete(server.url("/v1/harness/harnesses/t5a-suite"))).await;

    assert_eq!(deleted.status, StatusCode::OK);
    assert_eq!(
        deleted.body,
        json!({
            "deleted": true,
            "harness_name": "t5a-suite",
            "tombstoned": false,
            "restored_by_restart": false,
        })
    );
    assert_eq!(
        deleted.header(&REVISION_HEADER),
        None,
        "a delete receipt carries no revision member, so the header is absent (`api.ts:1640-1643`)"
    );

    let gone = Reply::send(client().get(server.url("/v1/harness/harnesses/t5a-suite"))).await;

    assert_eq!(gone.status, StatusCode::NOT_FOUND);
    assert_eq!(gone.message(), "Unknown harness \"t5a-suite\".");

    // A built-in delete DOES tombstone, so this restart does not re-ship the card.
    let shipped = Reply::send(client().delete(server.url("/v1/harness/harnesses/planner"))).await;

    assert_eq!(shipped.status, StatusCode::OK);
    assert_eq!(
        shipped.body,
        json!({
            "deleted": true,
            "harness_name": "planner",
            "tombstoned": true,
            "restored_by_restart": false,
        })
    );
    assert_eq!(root.state()["deleted"], json!(["planner"]));

    let removed = Reply::send(client().get(server.url("/v1/harness/harnesses/planner"))).await;

    assert_eq!(removed.status, StatusCode::NOT_FOUND);

    let already = Reply::send(client().delete(server.url("/v1/harness/harnesses/planner"))).await;

    assert_eq!(already.status, StatusCode::NOT_FOUND);
    assert_eq!(
        already.message(),
        "Harness \"planner\" has already been deleted."
    );

    // An alias is a READ redirect, never an editable identity (`knowledge.md` T2: "`get` is direct,
    // `find`/`resolve` follow an alias", because "PATCH/DELETE /harnesses/writer must never rewrite
    // instruct").
    let alias_get = Reply::send(client().get(server.url("/v1/harness/harnesses/writer"))).await;

    assert_eq!(alias_get.status, StatusCode::OK);
    assert_eq!(alias_get.body["harness"]["name"], "instruct");

    let alias_delete =
        Reply::send(client().delete(server.url("/v1/harness/harnesses/writer"))).await;

    assert_eq!(alias_delete.status, StatusCode::NOT_FOUND);
    assert_eq!(
        alias_delete.message(),
        "Unknown harness \"writer\".",
        "`remove` is direct-name only, so an alias cannot be deleted"
    );

    // Required metadata no longer protects chat: it receives the same durable built-in tombstone
    // receipt as any other re-seedable definition.
    let required = Reply::send(client().delete(server.url("/v1/harness/harnesses/chat"))).await;

    assert_eq!(required.status, StatusCode::OK);
    assert_eq!(
        required.body,
        json!({
            "deleted": true,
            "harness_name": "chat",
            "tombstoned": true,
            "restored_by_restart": false,
        })
    );
    assert_eq!(root.state()["deleted"], json!(["planner", "chat"]));
    let chat_gone = Reply::send(client().get(server.url("/v1/harness/harnesses/chat"))).await;

    assert_eq!(chat_gone.status, StatusCode::NOT_FOUND);
    assert_eq!(chat_gone.message(), "Unknown harness \"chat\".");

    server.stop().await;

    runtime::evict_runtime(&root.path);
    let restarted = TestServer::start(&root).await;

    let still_gone = Reply::send(client().get(restarted.url("/v1/harness/harnesses"))).await;

    assert_eq!(
        Root::page_names(&still_gone.body),
        [
            "general",
            "instruct",
            "research",
            "workspace",
            "reviewer",
            "debugger",
        ],
        "both the ordinary built-in and required chat tombstones survive restart"
    );

    restarted.stop().await;
}

#[tokio::test]
async fn generic_restart_honors_a_stale_row_for_a_deleted_harness_until_explicit_recreate() {
    let root = Root::new("generic-restore-durable-tombstone");
    let server = TestServer::start(&root).await;

    // Materialize the v2 index before reading the shipped row from disk. A create/delete pair leaves
    // the catalogue unchanged while giving this fixture a durable registry to extend with a stale row.
    let seed = Reply::send(
        client()
            .post(server.url("/v1/harness/harnesses"))
            .json(&json!({ "name": "r3-seed", "agents": ["instruct"] })),
    )
    .await;
    assert_eq!(seed.status, StatusCode::CREATED, "{}", seed.body);
    let seed_deleted =
        Reply::send(client().delete(server.url("/v1/harness/harnesses/r3-seed"))).await;
    assert_eq!(seed_deleted.status, StatusCode::OK, "{}", seed_deleted.body);

    // Capture the shipped row, then delete its identity. The stale row is reinserted as a USER row
    // below, matching a document left by an explicit recreate followed by another delete.
    let stale_chat = root.state()["registry"]
        .as_array()
        .expect("registry rows")
        .iter()
        .find(|row| row["name"] == "chat")
        .cloned()
        .expect("the shipped chat row");
    let deleted = Reply::send(client().delete(server.url("/v1/harness/harnesses/chat"))).await;
    assert_eq!(deleted.status, StatusCode::OK, "{}", deleted.body);
    assert_eq!(deleted.body["tombstoned"], json!(true));
    server.stop().await;

    let mut index: Value = serde_json::from_str(
        &fs::read_to_string(root.state_file()).expect("the durable index exists"),
    )
    .expect("the durable index is JSON");
    let mut stale_chat = stale_chat;
    stale_chat["builtin"] = json!(false);
    index["registry"]
        .as_array_mut()
        .expect("registry rows")
        .push(stale_chat);
    fs::write(
        root.state_file(),
        serde_json::to_vec_pretty(&index).expect("the stale index serializes"),
    )
    .expect("the stale index is written");

    runtime::evict_runtime(&root.path);
    let restarted = TestServer::start(&root).await;
    let page = Reply::send(client().get(restarted.url("/v1/harness/harnesses"))).await;
    assert!(
        !Root::page_names(&page.body).contains(&"chat".to_string()),
        "the stale user-shaped row must not clear its tombstone: {}",
        page.body
    );
    assert_eq!(root.state()["deleted"], json!(["chat"]));

    // Explicit creation is the only operation allowed to clear the durable deletion.
    let recreated = Reply::send(client().post(restarted.url("/v1/harness/harnesses")).json(
        &json!({
            "name": "chat",
            "title": "Recreated chat",
            "agents": ["instruct"],
            "entry": "instruct"
        }),
    ))
    .await;
    assert_eq!(recreated.status, StatusCode::CREATED, "{}", recreated.body);
    assert!(root.state().get("deleted").is_none());
    restarted.stop().await;

    runtime::evict_runtime(&root.path);
    let recreated_restart = TestServer::start(&root).await;
    let restored =
        Reply::send(client().get(recreated_restart.url("/v1/harness/harnesses/chat"))).await;
    assert_eq!(restored.status, StatusCode::OK, "{}", restored.body);
    assert_eq!(restored.body["harness"]["title"], "Recreated chat");
    recreated_restart.stop().await;
}

#[tokio::test]
async fn harness_delete_waits_for_live_and_restored_session_ownership() {
    let root = Root::new("harness-delete-ownership");
    let server = TestServer::start(&root).await;
    let created = Reply::send(
        client()
            .post(server.url("/v1/harness/sessions"))
            .json(&json!({
                "harness": "general",
                "settings": {
                    "base_url": "http://127.0.0.1:1",
                    "api_key": "isolated-test-key",
                    "model": "mock/one"
                }
            })),
    )
    .await;
    assert_eq!(created.status, StatusCode::CREATED, "{}", created.body);
    let session_id = created.body["session"]["id"]
        .as_str()
        .expect("the created session id")
        .to_owned();

    let blocked = Reply::send(client().delete(server.url("/v1/harness/harnesses/general"))).await;
    assert_eq!(blocked.status, StatusCode::CONFLICT);
    assert_eq!(
        blocked.message(),
        "Harness \"general\" still owns 1 session. Delete it first; a harness can only be deleted after all of its sessions are deleted."
    );

    // A session owned by another harness does not participate in this ownership count.
    let other = Reply::send(client().delete(server.url("/v1/harness/harnesses/instruct"))).await;
    assert_eq!(other.status, StatusCode::OK, "{}", other.body);

    server.stop().await;
    runtime::evict_runtime(&root.path);
    let server = TestServer::start(&root).await;

    let restored = Reply::send(client().delete(server.url("/v1/harness/harnesses/general"))).await;
    assert_eq!(restored.status, StatusCode::CONFLICT);
    assert_eq!(restored.message(), blocked.message());

    // Simulate the row-removed/disposal-in-flight window deterministically. The marker alone must
    // still block, and the id set must not count the row and marker as two owners.
    let runtime = runtime::cached_runtime(&root.path).expect("the isolated runtime is cached");
    let state = {
        let mut inner = runtime.store.lock();
        let state = inner.remove(&session_id).expect("the restored row exists");
        inner
            .session_removals
            .insert(session_id.clone(), "general".to_owned());
        assert_eq!(inner.session_ownership_count("general"), 1);
        state
    };
    let in_flight = Reply::send(client().delete(server.url("/v1/harness/harnesses/general"))).await;
    assert_eq!(in_flight.status, StatusCode::CONFLICT);
    assert_eq!(in_flight.message(), blocked.message());
    {
        let mut inner = runtime.store.lock();
        inner.insert(state);
        inner.session_removals.remove(&session_id);
    }

    let removed =
        Reply::send(client().delete(server.url(&format!("/v1/harness/sessions/{session_id}"))))
            .await;
    assert_eq!(removed.status, StatusCode::OK, "{}", removed.body);
    let deleted = Reply::send(client().delete(server.url("/v1/harness/harnesses/general"))).await;
    assert_eq!(deleted.status, StatusCode::OK, "{}", deleted.body);

    server.stop().await;
}

#[tokio::test]
async fn failed_harness_delete_restores_the_previous_registry_view() {
    let root = Root::new("harness-delete-write-rollback");
    let rt = runtime::runtime_for_with(&root.path, ServerConfig::default())
        .expect("the isolated runtime boots");
    rt.save().expect("the initial document is committed");

    // A directory at the index path makes the atomic rename fail without depending on permissions.
    fs::remove_file(root.state_file()).expect("the initial index is removed");
    fs::create_dir(root.state_file()).expect("the index path becomes a directory");

    let error = rt.delete_harness("general").expect_err("the save refuses");
    assert_eq!(error.status, 500);
    assert!(
        rt.registry
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get("general")
            .is_some(),
        "the runtime catalogue was not changed"
    );
    assert!(
        rt.store.lock().registry().get("general").is_some(),
        "the store host view was rolled back with the failed write"
    );

    runtime::evict_runtime(&root.path);
}

#[tokio::test]
async fn session_create_and_harness_delete_share_one_store_transaction() {
    for iteration in 0..4 {
        let root = Root::new(&format!("harness-delete-create-race-{iteration}"));
        let server = TestServer::start(&root).await;
        let client = client();
        let create = Reply::send(
            client
                .post(server.url("/v1/harness/sessions"))
                .json(&json!({
                    "harness": "general",
                    "settings": {
                        "base_url": "http://127.0.0.1:1",
                        "api_key": "isolated-test-key",
                        "model": "mock/one"
                    }
                })),
        );
        let delete = Reply::send(client.delete(server.url("/v1/harness/harnesses/general")));
        let (created, deleted) = tokio::join!(create, delete);

        match (created.status, deleted.status) {
            (StatusCode::CREATED, StatusCode::CONFLICT) => {
                assert_eq!(
                    deleted.message(),
                    "Harness \"general\" still owns 1 session. Delete it first; a harness can only be deleted after all of its sessions are deleted."
                );
                let session_id = created.body["session"]["id"].as_str().expect("session id");
                let still_live = Reply::send(
                    client.get(server.url(&format!("/v1/harness/sessions/{session_id}"))),
                )
                .await;
                assert_eq!(still_live.status, StatusCode::OK);
            }
            (StatusCode::NOT_FOUND, StatusCode::OK) => {
                assert_eq!(created.message(), "Unknown harness \"general\".");
            }
            (created_status, deleted_status) => {
                panic!(
                    "the store transaction produced an impossible pair: create={created_status}, delete={deleted_status}; create={}, delete={}",
                    created.body, deleted.body
                );
            }
        }

        server.stop().await;
        runtime::evict_runtime(&root.path);
    }
}

// ---------------------------------------------------------------------------
// 7 - global agents
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_agent_surface_lists_reads_persists_and_retires() {
    let root = Root::new("agents");
    let server = TestServer::start(&root).await;
    let catalogue = AgentCatalogue::builtin();

    let page = Reply::send(client().get(server.url("/v1/harness/agents"))).await;

    assert_eq!(page.status, StatusCode::OK);
    assert_contract_headers(&page, Some(0));
    assert_eq!(
        Root::page_names(&page.body),
        SHIPPED_AGENTS,
        "the SELECTABLE profiles, in catalogue order (`api-reads.ts` `registry.agents()`)"
    );
    assert_eq!(page.body["limit"], 8);
    assert_eq!(page.body["next_cursor"], Value::Null);

    for row in page.body["items"].as_array().expect("items") {
        let name = row["name"].as_str().expect("a name");
        let profile = catalogue.effective(name).expect("a shipped profile");

        assert_eq!(row["title"], profile.title);
        assert_eq!(row["description"], profile.description);
        assert_eq!(row["has_instruction_override"], false);
        assert_eq!(row["has_global_override"], false);
        assert_eq!(
            row.as_object().expect("a closed row").len(),
            5,
            "`harness-api.ts:557` is the whole row"
        );
    }

    let one = Reply::send(client().get(server.url("/v1/harness/agents/instruct"))).await;

    assert_eq!(one.status, StatusCode::OK);
    assert_contract_headers(&one, Some(0));

    let profile = &one.body["agent"];
    let shipped = catalogue.effective("instruct").expect("a shipped profile");

    assert_eq!(profile["name"], "instruct");
    assert_eq!(profile["title"], shipped.title);
    assert_eq!(profile["instruction"], shipped.instruction);
    assert_eq!(profile["guidelines"], json!(shipped.guidelines));
    assert_eq!(profile["instruction_source"], "catalogue");
    assert!(
        profile.get("overridden_fields").is_none(),
        "the list appears only when the global layer replaces something"
    );
    assert_eq!(profile["revision"], 0);
    assert_eq!(
        profile["referenced_by"],
        json!([
            "instruct",
            "research",
            "workspace",
            "reviewer",
            "planner",
            "debugger",
            "chat"
        ]),
        "only the harness registry knows which definitions select this profile"
    );

    // PATCH moves the profile, the ladder, and the disk.
    let patched = Reply::send(
        client()
            .patch(server.url("/v1/harness/agents/instruct"))
            .json(&json!({ "instruction": "Overridden by the T5a test." })),
    )
    .await;

    assert_eq!(patched.status, StatusCode::OK);
    // `agents` is a HOST kind (`api-events.ts:99-105`), so `bumpRevision('agents')` and
    // `bumpRevision('agents', name)` (`api.ts:1763-1764`) land on the SAME counter: one write moves
    // it by two, and the header quotes the second value. This is why the first edit reports 2, not 1.
    assert_contract_headers(&patched, Some(2));
    assert_eq!(
        patched.body["agent"],
        json!({
            "name": "instruct",
            "title": shipped.title,
            "description": shipped.description,
            "instruction": "Overridden by the T5a test.",
            "guidelines": json!(shipped.guidelines),
            "instruction_source": "global",
            "overridden_fields": ["instruction"],
            // Every delegating card selects the `instruct` profile; `general` runs its own sole
            // member, and the required `chat` card also runs `instruct` as its sole member.
            "referenced_by": [
                "instruct",
                "research",
                "workspace",
                "reviewer",
                "planner",
                "debugger",
                "chat"
            ],
            "revision": 2,
        })
    );

    let index =
        Reply::send(client().get(server.url("/v1/harness/harnesses/instruct/instructions"))).await;

    assert_eq!(
        index.body["items"][0],
        json!({
            "agent": "instruct",
            "source": "global",
            // `overridden` is the HARNESS layer only; the global override shows up in `source`.
            "overridden": false,
            // `chars` is the text's UTF-16 length (`instructionSummaryOf`, `api-reads.ts`): the
            // override "Overridden by the T5a test." is 27 units, and an index row taken from a
            // construction-time snapshot would still report the shipped profile's text.
            "chars": 27,
        }),
        "the definition read resolves a member's text through the global layer, live \
         (`api.ts:901-909`: a snapshot would report the pre-edit text for the life of the process)"
    );

    let records = root.agent_records();

    // The overlay on disk is a BARE ARRAY (`persistence.ts:1679`), so the rows are the document.
    assert_eq!(
        records
            .as_array()
            .expect("records")
            .iter()
            .map(|row| (
                row["name"].as_str().unwrap_or_default().to_owned(),
                row["instruction"].as_str().unwrap_or_default().to_owned(),
            ))
            .collect::<Vec<_>>(),
        vec![(
            "instruct".to_string(),
            "Overridden by the T5a test.".to_string()
        )],
        "`agents.json` stores ONLY what the operator changed (`persistence.rs:233-239`)"
    );

    // A `null` restores the shipped value, which also removes the decision from the record list.
    let restored = Reply::send(
        client()
            .patch(server.url("/v1/harness/agents/instruct"))
            .json(&json!({ "instruction": null })),
    )
    .await;

    assert_eq!(restored.status, StatusCode::OK);
    assert_eq!(restored.body["agent"]["instruction"], shipped.instruction);
    assert_eq!(restored.body["agent"]["instruction_source"], "catalogue");
    // The second write on the same collapsed host counter (`api.ts:1763-1764`).
    assert_eq!(restored.body["agent"]["revision"], 4);
    assert_eq!(
        root.agent_records().as_array().expect("records").len(),
        0,
        "an override equal to the shipped value is DROPPED from the decision list \
         (`agent-state.ts:274-290`)"
    );

    // The body policy: an empty patch, an unknown field, and an unknown id.
    let empty = Reply::send(
        client()
            .patch(server.url("/v1/harness/agents/instruct"))
            .json(&json!({})),
    )
    .await;

    assert_eq!(empty.status, StatusCode::BAD_REQUEST);
    assert_eq!(empty.message(), "A patch must change at least one field.");

    let unknown_field = Reply::send(
        client()
            .patch(server.url("/v1/harness/agents/instruct"))
            .json(&json!({ "color": "red" })),
    )
    .await;

    assert_eq!(unknown_field.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        unknown_field.message(),
        "Unknown field \"color\". Allowed fields: title, description, instruction, guidelines."
    );

    let unknown_agent = Reply::send(
        client()
            .patch(server.url("/v1/harness/agents/ghost"))
            .json(&json!({ "title": "x" })),
    )
    .await;

    assert_eq!(unknown_agent.status, StatusCode::NOT_FOUND);
    assert_eq!(unknown_agent.message(), "Unknown agent \"ghost\".");

    // Retirement. TypeScript does NOT refuse a profile a harness still selects: `api.ts:1799-1810`
    // states what retirement means (no NEW selection), and `referenced_by` is the REPORT field that
    // tells a client what is stranded. See `knowledge.md` "T5a" for the brief's 409 question.
    let retired = Reply::send(client().delete(server.url("/v1/harness/agents/summarizer"))).await;

    assert_eq!(retired.status, StatusCode::OK);
    // The third write on this host counter: 5 for the collection bump, 6 for the row bump.
    assert_contract_headers(&retired, Some(6));
    assert_eq!(
        retired.body,
        json!({
            "deleted": true,
            "agent_id": "summarizer",
            "tombstoned": true,
            "restored_by_restart": false,
        })
    );

    let listed = Reply::send(client().get(server.url("/v1/harness/agents"))).await;

    assert_eq!(
        Root::page_names(&listed.body),
        [
            "general",
            "instruct",
            "research",
            "workspace",
            "reviewer",
            "planner",
            "debugger"
        ],
        "a retired profile leaves the selectable page while the harness that selects it survives \
         (the eight shipped profiles minus `summarizer`, in `shipped_profiles()` order)"
    );

    let repeat = Reply::send(client().delete(server.url("/v1/harness/agents/summarizer"))).await;

    assert_eq!(repeat.status, StatusCode::NOT_FOUND);
    assert_eq!(repeat.message(), "Unknown agent \"summarizer\".");

    let harness_still =
        Reply::send(client().get(server.url("/v1/harness/harnesses/instruct"))).await;

    assert_eq!(harness_still.status, StatusCode::OK);
    assert_eq!(
        harness_still.body["harness"]["agents"]
            .as_array()
            .expect("agents")
            .last(),
        Some(&json!("summarizer")),
        "an existing definition keeps a member whose profile was retired"
    );

    assert_eq!(
        root.agent_records()
            .as_array()
            .expect("records")
            .iter()
            .map(|row| (
                row["name"].as_str().unwrap_or_default().to_owned(),
                row["retired"].as_bool().unwrap_or(false),
            ))
            .collect::<Vec<_>>(),
        vec![("summarizer".to_string(), true)],
        "the retirement is the durable decision, which is what `restored_by_restart: false` promises"
    );

    server.stop().await;

    runtime::evict_runtime(&root.path);
    let restarted = TestServer::start(&root).await;

    let still_retired =
        Reply::send(client().get(restarted.url("/v1/harness/agents/summarizer"))).await;

    assert_eq!(still_retired.status, StatusCode::NOT_FOUND);
    assert_eq!(still_retired.message(), "Unknown agent \"summarizer\".");

    restarted.stop().await;
}

// ---------------------------------------------------------------------------
// 8 - the tool catalogue
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_tool_read_carries_the_catalogue_the_filters_and_the_gate() {
    let root = Root::new("tools");
    let server = TestServer::start(&root).await;

    let catalogue = ToolRegistry::new();
    let summaries = catalogue.summaries();

    assert_eq!(
        summaries.len(),
        43,
        "the LISTED catalogue: 48 generated rows minus the five `listed: false` rows this table \
         carries - TS withholds FIVE runtime names with that flag, and W8b/T18 ported \
         `threadDelete`, so the table now mirrors all five"
    );

    // T7b: the five unlisted ROWS are absent from the page and from the identified read, exactly
    // as `tools/descriptors.ts:290-328` withholds them from `RUNTIME_DESCRIPTORS`. `threadDelete`
    // joined the set in W8b/T18 (the row was ported; the listing withholds it like the four).
    for withheld in [
        "toolCancel",
        "threadDelete",
        "threadSend",
        "threadRead",
        "threadList",
    ] {
        assert!(
            !summaries.iter().any(|row| row.name == withheld),
            "{withheld} is `listed: false`"
        );

        let missing =
            Reply::send(client().get(server.url(&format!("/v1/harness/tools/{withheld}")))).await;

        assert_eq!(
            missing.status,
            StatusCode::NOT_FOUND,
            "`GET /tools/{withheld}` is unknown, as `api.ts:1847` resolves it"
        );
    }

    let page = Reply::send(client().get(server.url("/v1/harness/tools?limit=100"))).await;

    assert_eq!(page.status, StatusCode::OK);
    assert_contract_headers(&page, Some(0));
    // Wave 1: every row of the page also states its switch, and a server that has never answered a
    // `PATCH /tools/{id}` has nothing disabled - so the page is the library rows plus
    // `"enabled": true` on each (`api.ts`'s `getTools` reads the same `toolSettings.disabled` set).
    let expected_rows: Vec<Value> = summaries
        .iter()
        .map(|row| {
            let mut value = serde_json::to_value(row).expect("a row serializes");

            value
                .as_object_mut()
                .expect("an object row")
                .insert("enabled".to_owned(), json!(true));

            value
        })
        .collect();

    assert_eq!(
        page.body["items"],
        json!(expected_rows),
        "`GET /tools` is the deployment catalogue, in catalogue order and unsorted, and every row \
         carries its switch"
    );
    assert_eq!(page.body["limit"], 43);
    assert_eq!(page.body["next_cursor"], Value::Null);

    // The default page is 25 of 43 rows, so it must advertise the next one.
    let first = Reply::send(client().get(server.url("/v1/harness/tools"))).await;

    assert_eq!(first.body["limit"], 25);
    assert_eq!(
        Root::page_names(&first.body),
        summaries[..25]
            .iter()
            .map(|row| row.name.clone())
            .collect::<Vec<_>>()
    );

    let cursor = first.body["next_cursor"].as_str().expect("a next page");
    let second =
        Reply::send(client().get(server.url(&format!("/v1/harness/tools?cursor={cursor}")))).await;

    assert_eq!(
        Root::page_names(&second.body),
        summaries[25..]
            .iter()
            .map(|row| row.name.clone())
            .collect::<Vec<_>>()
    );
    assert_eq!(second.body["limit"], 18);
    assert_eq!(
        second.body["next_cursor"],
        Value::Null,
        "the last page ends"
    );

    // The filters: `group` is the catalogue's own label, and `availability` is the two-state enum
    // with an entry that carries no block counted as `available` (`api.ts:1823-1827`).
    let group = summaries[0].group.clone();
    let grouped = summaries
        .iter()
        .filter(|row| row.group == group)
        .map(|row| row.name.clone())
        .collect::<Vec<_>>();

    let filtered = Reply::send(client().get(server.url(&format!(
        "/v1/harness/tools?limit=100&group={}",
        urlencoded(&group)
    ))))
    .await;

    assert_eq!(filtered.status, StatusCode::OK);
    assert_eq!(
        Root::page_names(&filtered.body),
        grouped,
        "the group filter narrows the page and changes nothing else"
    );

    let unconfigured = Reply::send(
        client().get(server.url("/v1/harness/tools?limit=100&availability=unconfigured")),
    )
    .await;

    assert_eq!(unconfigured.status, StatusCode::OK);

    // The filter compares `entry?.availability?.state ?? 'available'` (`api.ts:1826`), so a row with
    // NO availability block counts as `available` and never lands on this page. The default server
    // posture enables browser, canvas, and search, so this page is deliberately empty; synthetic
    // no-posture rows are pinned through controlled `Options` in the unit and tool tests.
    let unconfigured_rows = unconfigured.body["items"].as_array().expect("items");

    assert_eq!(unconfigured_rows, &Vec::<Value>::new());

    for row in unconfigured_rows {
        assert_eq!(row["availability"]["state"], "unconfigured");
        assert!(
            !row["availability"]["environment"]
                .as_array()
                .expect("names")
                .is_empty(),
            "an unconfigured row names the variables that would configure it"
        );

        for name in row["availability"]["environment"]
            .as_array()
            .expect("names")
        {
            assert!(
                name.as_str()
                    .is_some_and(|value| value == value.to_ascii_uppercase()),
                "`{name}` is a variable name, not a value"
            );
        }
    }

    let bad_filter =
        Reply::send(client().get(server.url("/v1/harness/tools?availability=nope"))).await;

    assert_eq!(bad_filter.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        bad_filter.message(),
        "Query parameter \"availability\" must be one of: available, unconfigured."
    );

    // The identified read adds the schema and the closed `{scope, manual}` gate.
    let detail = Reply::send(client().get(server.url("/v1/harness/tools/read"))).await;

    assert_eq!(detail.status, StatusCode::OK);
    assert_contract_headers(&detail, None);

    let tool = &detail.body["tool"];

    assert_eq!(tool["name"], "read");
    // `read` is a file tool with a real standalone implementation, so it is NOT session-bound:
    // `harnesses/core.ts:16-24` states the rule in words - "core" means always declared, and only the
    // harness-owned runtime set is `sessionBound: true` (`:87`). The scope half of the gate is derived
    // from that same flag (`api-reads.ts:1211`), so a file tool reads `global`.
    assert_eq!(tool["session_bound"], false);
    assert_eq!(
        tool["execution"],
        json!({ "scope": "global", "manual": true }),
        "`harness-api.ts:660-664`: BOTH halves are stated, never a bare scope string"
    );
    assert_eq!(tool["parameters"]["type"], "object");
    assert!(tool["parameters"].get("properties").is_some());
    assert_eq!(
        tool.as_object()
            .expect("a flat row")
            .keys()
            .cloned()
            .collect::<Vec<_>>()
            .len(),
        9,
        "the six summary members a listed-and-always-available tool has, plus `parameters`, \
         `execution` and the Wave 1 `enabled` switch (`api.ts:2203` `toolDetailOf(entry, name, \
         toolEnablementOf(name))`); `availability` is emitted only for an entry that needs a \
         credential"
    );
    assert_eq!(
        tool["enabled"],
        json!(true),
        "a server that has never answered `PATCH /tools/{{id}}` reports every tool as enabled \
         (`toolEnablementOf` reads the empty `toolSettings.disabled` set)"
    );

    // The global execution route is a policy refusal for a session-bound tool, and it is a 403
    // because a session-bound tool has no standalone implementation at all (`api.ts:1871-1876`).
    // `toolList` is one of the 18 harness-owned rows the catalogue marks `session_bound` - the group
    // `harnesses/core.ts:77-88` builds - while `read`, above, is not.
    let session_tool = Reply::send(
        client()
            .post(server.url("/v1/harness/tools/toolList/executions"))
            .json(&json!({ "parameters": {} })),
    )
    .await;

    assert_eq!(session_tool.status, StatusCode::FORBIDDEN);
    assert_eq!(
        session_tool.message(),
        "Tool \"toolList\" runs inside a session; call it through /v1/harness/sessions/{session_id}/tools/toolList/executions."
    );

    // A tool that is NOT session-bound runs on this route, and the answer is the contract's
    // discriminated `ToolCallResult`: `ok` is a boolean and BOTH outcomes are 200, because "the
    // invocation succeeded and the tool answered" is what the route reports (`harness-api.ts:730-743`,
    // `api.ts:1884-1904`). An empty `paths` box is a readable tool error, not an HTTP failure.
    let runnable = Reply::send(
        client()
            .post(server.url("/v1/harness/tools/read/executions"))
            .json(&json!({ "parameters": { "paths": [] } })),
    )
    .await;

    assert_eq!(runnable.status, StatusCode::OK);
    assert!(
        matches!(runnable.body["ok"], json!(true) | json!(false)),
        "`ok` is a real boolean on the wire, not a tag: {}",
        runnable.body
    );

    let outcome = if runnable.body["ok"] == json!(true) {
        "result"
    } else {
        "error"
    };

    assert!(
        runnable.body.get(outcome).is_some(),
        "a 200 carries the half the discrimnant promises: {}",
        runnable.body
    );
    assert!(
        runnable
            .body
            .get("duration_ms")
            .is_some_and(|value| { value.as_u64().is_some_and(|duration| duration < 60_000) }),
        "`duration_ms` is the server's own clock, bounded by the tool it measured: {}",
        runnable.body
    );

    let missing_tool = Reply::send(client().get(server.url("/v1/harness/tools/ghost"))).await;

    assert_eq!(missing_tool.status, StatusCode::NOT_FOUND);
    assert_eq!(missing_tool.message(), "Unknown tool \"ghost\".");

    let missing_execution = Reply::send(
        client()
            .post(server.url("/v1/harness/tools/ghost/executions"))
            .json(&json!({ "parameters": {} })),
    )
    .await;

    assert_eq!(missing_execution.status, StatusCode::NOT_FOUND);
    assert_eq!(missing_execution.message(), "Unknown tool \"ghost\".");

    server.stop().await;
}

// ---------------------------------------------------------------------------
// 9 - model discovery
// ---------------------------------------------------------------------------

/// One canned provider answer, keyed by the path the harness will request.
type ProviderAnswer = (&'static str, (StatusCode, &'static str));

/// A local OpenAI-compatible provider, so discovery is tested against a real socket rather than a
/// mocked transport. `seen` collects the `authorization` headers it received, which is how the
/// credential-scope rule is observed from the provider's side, and `targets` collects the request
/// target (path AND query) so the URL-resolution rule is observable too - `modelsUrl` appends
/// `/models` to the PATHNAME and keeps the query (`transport/models.ts:129-131`).
#[derive(Clone)]
struct MockProvider {
    seen: Arc<Mutex<Vec<Option<String>>>>,
    targets: Arc<Mutex<Vec<String>>>,
    answers: Arc<Vec<ProviderAnswer>>,
}

impl MockProvider {
    /// The provider's own view of what arrived: one entry per request, in order.
    fn seen(&self) -> Vec<Option<String>> {
        self.seen
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// The request targets, `path?query`, one per request, in order.
    fn targets(&self) -> Vec<String> {
        self.targets
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }
}

async fn provider_handler(State(provider): State<MockProvider>, request: Request) -> Response {
    let uri = request.uri().clone();
    let path = uri.path().to_owned();
    let target = match uri.query() {
        Some(query) => format!("{path}?{query}"),
        None => path.clone(),
    };

    let authorization = request
        .headers()
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);

    provider
        .seen
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .push(authorization);

    provider
        .targets
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .push(target);

    let (status, body) = provider
        .answers
        .iter()
        .find(|(route, _)| *route == path)
        .map_or((StatusCode::NOT_FOUND, "{}"), |(_, answer)| *answer);

    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(axum::body::Body::from(body.to_owned()))
        .expect("a canned response builds")
}

/// Serves the mock and reports its base URL plus the handler that records the requests.
async fn start_mock_provider(
    answers: Vec<ProviderAnswer>,
) -> (String, MockProvider, JoinHandle<()>) {
    let provider = MockProvider {
        seen: Arc::new(Mutex::new(Vec::new())),
        targets: Arc::new(Mutex::new(Vec::new())),
        answers: Arc::new(answers),
    };
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("an ephemeral port for the mock provider");
    let local: SocketAddr = listener.local_addr().expect("the port is known");

    let router: Router = Router::new()
        .fallback(get(provider_handler))
        .with_state(provider.clone());

    let task = tokio::spawn(async move {
        axum::serve(listener, router)
            .await
            .expect("the mock provider serves");
    });

    (format!("http://{local}"), provider, task)
}

/// Percent-encodes the handful of characters these tests put in a query value.
fn urlencoded(value: &str) -> String {
    value
        .bytes()
        .map(|byte| match byte {
            b' ' => "%20".to_owned(),
            b'&' | b'=' | b'?' | b'#' | b'!' => format!("%{byte:02X}"),
            other => char::from(other).to_string(),
        })
        .collect()
}

#[tokio::test]
async fn model_discovery_reads_and_filters_the_provider_list() {
    let root = Root::new("models-list");
    let server = TestServer::start(&root).await;

    // An empty process credential first, so the "nothing leaked to a foreign provider" assertion
    // below is about the SCOPE rule rather than about whatever this machine exports.
    let cleared = Reply::send(
        client()
            .patch(server.url("/v1/harness/config"))
            .json(&json!({ "settings": { "api_key": "" } })),
    )
    .await;

    assert_eq!(cleared.status, StatusCode::OK);
    assert_eq!(cleared.body["defaults"]["has_api_key"], false);

    let (provider, mock, provider_task) = start_mock_provider(vec![(
        "/ok/v1/models",
        (
            StatusCode::OK,
            r#"{"object":"list","data":[{"id":"m1"},{"id":" m1 "},{"id":""},{"id":5},{"id":"m2"},{"models":"ignored"}]}"#,
        ),
    )])
    .await;

    let before = events::now_millis();
    let reply = Reply::send(
        client()
            .post(server.url("/v1/harness/models"))
            .json(&json!({ "settings": { "base_url": format!("{provider}/ok/v1") } })),
    )
    .await;
    let after = events::now_millis();

    assert_eq!(reply.status, StatusCode::OK);
    assert_contract_headers(&reply, None);

    // Trim, drop the blanks, ignore a non-string `id`, dedupe, and KEEP the provider's order
    // (`transport/models.ts:138-176`).
    assert_eq!(reply.body["models"], json!(["m1", "m2"]));
    assert_eq!(reply.body.as_object().expect("a closed object").len(), 2);

    let observed_at = reply.body["observed_at"].as_u64().expect("a clock");
    assert!(
        (before..=after).contains(&observed_at),
        "observed_at is the server clock: {observed_at} not in {before}..={after}"
    );

    // The body's base URL is a FOREIGN provider, so this process's credential never travels with
    // the request (`api.ts:1915-1928`, `config.ts:434-446`) - and one success is one request,
    // because only a `request`/`response` failure retries (`api.ts:334`).
    assert_eq!(
        mock.seen(),
        vec![None],
        "no `authorization` header left this process, and the provider was asked exactly once"
    );

    // `/models` is appended to the PATHNAME, not to the raw string, and the base URL's own query is
    // KEPT so it cannot swallow the suffix (`transport/models.ts:129-131`).
    let with_query = Reply::send(
        client()
            .post(server.url("/v1/harness/models"))
            .json(&json!({ "settings": { "base_url": format!("{provider}/ok/v1?tag=live") } })),
    )
    .await;

    assert_eq!(with_query.status, StatusCode::OK);
    assert_eq!(
        mock.targets().last().cloned().expect("a request arrived"),
        "/ok/v1/models?tag=live",
        "the suffix lands on the path and the caller's query survives it"
    );

    // An explicit CLIENT key does travel: it is the caller's own credential for the caller's own
    // endpoint.
    let with_key = Reply::send(
        client()
            .post(server.url("/v1/harness/models"))
            .json(&json!({
                "settings": {
                    "base_url": format!("{provider}/ok/v1"),
                    "api_key": "sk-client-owned",
                }
            })),
    )
    .await;

    assert_eq!(with_key.status, StatusCode::OK);
    assert_eq!(
        mock.seen().last().cloned().expect("a request arrived"),
        Some("Bearer sk-client-owned".to_owned()),
        "the key is placed in the header, never in the URL (`transport/models.ts:18-21`)"
    );

    drop(provider_task);
    server.stop().await;
}

#[tokio::test]
async fn model_discovery_maps_every_failure_kind_onto_the_contract() {
    let root = Root::new("models-errors");
    let server = TestServer::start(&root).await;

    let (provider, mock, provider_task) = start_mock_provider(vec![
        (
            "/boom/v1/models",
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "provider exploded over and over",
            ),
        ),
        (
            "/nolist/v1/models",
            (StatusCode::OK, r#"{"object":"list"}"#),
        ),
        ("/bare/v1/models", (StatusCode::OK, r#"["z","a","z"]"#)),
        ("/none/v1/models", (StatusCode::OK, r#"{"data":[]}"#)),
    ])
    .await;

    // A 500 provider is a 502 that quotes the provider's own status and detail
    // (`transport/models.ts:216-224`), after every attempt of the retry policy.
    let boom = Reply::send(
        client()
            .post(server.url("/v1/harness/models"))
            .json(&json!({ "settings": { "base_url": format!("{provider}/boom/v1") } })),
    )
    .await;

    assert_eq!(boom.status, StatusCode::BAD_GATEWAY);
    assert_eq!(boom.message(), "HTTP 500: provider exploded over and over");
    assert_contract_headers(&boom, None);
    assert_eq!(
        mock.seen().len(),
        MODEL_LIST_MAX_ATTEMPTS,
        "a `response` failure retries, and the budget doubles per attempt (`api.ts:322-341`)"
    );

    // A 200 with no list at all is the malformed answer, also a 502 (`transport/models.ts:154-159`).
    let nolist = Reply::send(
        client()
            .post(server.url("/v1/harness/models"))
            .json(&json!({ "settings": { "base_url": format!("{provider}/nolist/v1") } })),
    )
    .await;

    assert_eq!(nolist.status, StatusCode::BAD_GATEWAY);
    assert_eq!(
        nolist.message(),
        "The provider's /models response did not include a model list."
    );

    // A gateway that answers a bare ARRAY is a supported shape (`transport/models.ts:148-152`).
    let bare = Reply::send(
        client()
            .post(server.url("/v1/harness/models"))
            .json(&json!({ "settings": { "base_url": format!("{provider}/bare/v1") } })),
    )
    .await;

    assert_eq!(bare.status, StatusCode::OK);
    assert_eq!(bare.body["models"], json!(["z", "a"]));

    // An empty catalogue is a STATE, not an error: "the provider answered and served nothing
    // usable", which is different from 502 (`transport/models.ts:184-187`).
    let none = Reply::send(
        client()
            .post(server.url("/v1/harness/models"))
            .json(&json!({ "settings": { "base_url": format!("{provider}/none/v1") } })),
    )
    .await;

    assert_eq!(none.status, StatusCode::OK);
    assert_eq!(none.body["models"], json!([]));

    // No endpoint at all is a 400, decided before any request is attempted (`api.ts:1930-1932`).
    let no_url = Reply::send(
        client()
            .post(server.url("/v1/harness/models"))
            .json(&json!({ "settings": { "base_url": "   " } })),
    )
    .await;

    assert_eq!(no_url.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        no_url.message(),
        "Set a provider base URL before listing models."
    );

    // A relative base URL is a CONFIGURATION refusal (400) - and a configuration refusal never
    // retries, which is why this answers at once instead of after ten attempts (`api.ts:334`).
    let before_relative = events::now_millis();
    let relative = Reply::send(
        client()
            .post(server.url("/v1/harness/models"))
            .json(&json!({ "settings": { "base_url": "providers/private/v1" } })),
    )
    .await;
    let relative_ms = events::now_millis().saturating_sub(before_relative);

    assert_eq!(relative.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        relative.message(),
        "\"providers/private/v1\" is not an absolute URL."
    );
    assert!(
        relative_ms < 5_000,
        "a configuration error is decided synchronously: {relative_ms}ms"
    );

    let wrong_scheme = Reply::send(
        client()
            .post(server.url("/v1/harness/models"))
            .json(&json!({ "settings": { "base_url": "file:///tmp/provider" } })),
    )
    .await;

    assert_eq!(wrong_scheme.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        wrong_scheme.message(),
        // `displayUrl` is `url.origin + url.pathname`, and `URL.origin` is the literal `"null"` for
        // an opaque-origin scheme (`node -e "new URL('file:///tmp/provider').origin"`), which is how
        // a `file:` base URL reaches the client as `"null/tmp/provider"`.
        "\"null/tmp/provider\" must use http or https to list models."
    );

    // A scheme that DOES have an authority keeps its origin and its path, minus the userinfo, the
    // query and the fragment (`transport/models.ts:97`).
    let ftp_scheme = Reply::send(
        client()
            .post(server.url("/v1/harness/models"))
            .json(&json!({ "settings": { "base_url": "ftp://user:pw@provider.test/v1?q=1#f" } })),
    )
    .await;

    assert_eq!(ftp_scheme.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        ftp_scheme.message(),
        "\"ftp://provider.test/v1\" must use http or https to list models."
    );

    // The body policy on this route, with `settingsInputOf`'s path-qualified refusals.
    for (body, message) in [
        (
            json!({ "session": "x" }),
            "Unknown field \"session\". Allowed fields: settings.",
        ),
        (
            json!({ "settings": { "base_url": 5 } }),
            "\"body.settings.base_url\" must be a string.",
        ),
        (
            json!({ "settings": "http://x/v1" }),
            "\"body.settings\" must be an object.",
        ),
        (
            json!({ "settings": { "mode": "fast" } }),
            "Unknown field \"mode\". Allowed fields: base_url, api_key, model.",
        ),
        (
            // An EMPTY string is kept as empty through the merge (`config.ts:406`), and an empty base
            // URL is the route's one configuration refusal. `postModels` resolves the pair key-free
            // from `context.defaults` (`api.ts:1915-1928`), so nothing else on this route can produce
            // this message.
            json!({ "settings": { "base_url": "" } }),
            "Set a provider base URL before listing models.",
        ),
        (
            json!({ "settings": { "api_key": 7 } }),
            "\"body.settings.api_key\" must be a string.",
        ),
        (
            json!({ "settings": { "model": 7 } }),
            "\"body.settings.model\" must be a string.",
        ),
    ] {
        let reply = Reply::send(client().post(server.url("/v1/harness/models")).json(&body)).await;

        assert_eq!(reply.status, StatusCode::BAD_REQUEST, "`{body}` is refused");
        assert_eq!(reply.message(), message);
    }

    // A `null` is "NOT SUPPLIED", never "the empty string" (`settingsInputOf`, `api.ts:548-561`), so the
    // merge falls back to the EFFECTIVE pair (`api.ts:1915-1928`: `context.defaults` plus the live
    // overlay). Pinning that pair with a config patch is what makes the rule checkable: the discovery
    // must dial the patched URL, and a provider nobody is listening on is the contract's 502. Port 9 is
    // `discard`, so the refusal is immediate and the ten attempts cost nothing.
    let pinned = "http://127.0.0.1:9/v1";
    let moved = Reply::send(
        client()
            .patch(server.url("/v1/harness/config"))
            .json(&json!({ "settings": { "base_url": pinned } })),
    )
    .await;

    assert_eq!(moved.status, StatusCode::OK);

    let omitted = Reply::send(
        client()
            .post(server.url("/v1/harness/models"))
            .json(&json!({ "settings": { "base_url": null } })),
    )
    .await;

    assert_eq!(omitted.status, StatusCode::BAD_GATEWAY);

    // The sentence quotes the endpoint the port DIALED, which is `{base}/models` - `displayUrl` runs
    // on the resolved URL (`transport/models.ts:189`, `:211`), not on the caller's base URL.
    assert!(
        omitted
            .message()
            .starts_with(&format!("Request to {pinned}/models failed")),
        "the omitted base URL resolves to the live pair, not to the shipped default: {}",
        omitted.message()
    );

    drop(provider_task);
    server.stop().await;
}

/// The retry budget `api.ts:316` fixes: ten attempts, the first included.
const MODEL_LIST_MAX_ATTEMPTS: usize = 10;

// ---------------------------------------------------------------------------
// 10 - the body policy
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_body_policy_is_route_aware_media_type_checked_and_lazily_read() {
    let root = Root::new("body");
    let server = TestServer::start(&root).await;

    // A declared content type that is not JSON is 415. TS's own adapters inherit an already-parsed
    // body, so they have no gate to copy; the contract documents 415 for a request body, and this
    // port enforces it in the same voice as the two messages below.
    let text = Reply::read(
        client()
            .patch(server.url("/v1/harness/config"))
            .header("content-type", "text/plain")
            .body("hello")
            .send()
            .await
            .expect("the refusal arrives"),
    )
    .await;

    assert_eq!(text.status, StatusCode::UNSUPPORTED_MEDIA_TYPE);
    assert_eq!(
        text.message(),
        "A request body must be application/json (content-type \"text/plain\" is not supported)."
    );

    // The right content type with malformed JSON is the 400 `handler.ts:128` prints.
    let malformed = Reply::read(
        client()
            .patch(server.url("/v1/harness/config"))
            .header("content-type", "application/json")
            .body("{oops")
            .send()
            .await
            .expect("the refusal arrives"),
    )
    .await;

    assert_eq!(malformed.status, StatusCode::BAD_REQUEST);
    assert_eq!(malformed.message(), "The request body must be valid JSON.");

    // No body at all on a JSON route is `{}`, which is the value TS resolves and what keeps the
    // "object body" rules unchanged (`handler.ts:120-123`).
    let empty = Reply::read(
        client()
            .patch(server.url("/v1/harness/config"))
            .send()
            .await
            .expect("the refusal arrives"),
    )
    .await;

    assert_eq!(empty.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        empty.message(),
        "A config patch requires a \"settings\" object."
    );

    // THE BYTE CAPS ARE GONE. A body over the retired 1,000,000-byte cap used to be a 413; now the
    // body is read, parsed and answered by the domain. A 2 MB `model` is a valid patch.
    let oversized = format!(
        "{{\"settings\":{{\"model\":\"{}\"}}}}",
        "m".repeat(2_000_000)
    );

    assert!(oversized.len() > 1_000_000);

    let large_patch = Reply::read(
        client()
            .patch(server.url("/v1/harness/config"))
            .header("content-type", "application/json")
            .body(oversized)
            .send()
            .await
            .expect("the large patch answers"),
    )
    .await;

    assert_eq!(large_patch.status, StatusCode::OK);
    assert_eq!(
        large_patch.body["defaults"]["model"].as_str().map(str::len),
        Some(2_000_000),
        "the whole 2 MB value reached the settings document"
    );

    // The retired 16 MiB submit cap was removed with the small one: a >16 MiB submit reaches the
    // session lookup, so the answer is the domain's 404 rather than a 413. (`session-1` was never
    // created in this test; the point is that the handler RAN.)
    let accepted = Reply::read(
        client()
            .post(server.url("/v1/harness/sessions/session-1/tasks"))
            .header("content-type", "application/json")
            .body(format!(
                "{{\"prompt\":\"{}\"}}",
                "x".repeat(16 * 1024 * 1024 + 200)
            ))
            .send()
            .await
            .expect("the large submit answers"),
    )
    .await;

    assert_eq!(
        accepted.status,
        StatusCode::NOT_FOUND,
        "a >16 MiB submit is admitted, so the session lookup decides"
    );
    assert_eq!(accepted.message(), "Unknown session \"session-1\".");

    // Size alone is never a refusal: a 2 MB document that is not JSON is the contract's 400, with
    // the media type accepted and the JSON decode the only failing step.
    let large_malformed = Reply::read(
        client()
            .patch(server.url("/v1/harness/config"))
            .header("content-type", "application/json")
            .body("x".repeat(2_000_000))
            .send()
            .await
            .expect("the refusal arrives"),
    )
    .await;

    assert_eq!(large_malformed.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        large_malformed.message(),
        "The request body must be valid JSON."
    );

    // Laziness is the contract, twice over: a 405 never consumes the body (`api.ts:4009`), and a
    // route that refuses on an unknown id never reads one either (`api.ts:4022-4024`).
    let wrong_verb = Reply::read(
        client()
            .delete(server.url("/v1/harness/health"))
            .header("content-type", "application/json")
            .body(format!("{{\"prompt\":\"{}\"}}", "x".repeat(2_000_000)))
            .send()
            .await
            .expect("the 405 arrives"),
    )
    .await;

    assert_eq!(wrong_verb.status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(wrong_verb.message(), "Use GET for /v1/harness/health.");

    let unknown_with_bad_body = Reply::read(
        client()
            .get(server.url("/v1/harness/tools/ghost"))
            .header("content-type", "text/plain")
            .body("not json at all")
            .send()
            .await
            .expect("the 404 arrives"),
    )
    .await;

    assert_eq!(unknown_with_bad_body.status, StatusCode::NOT_FOUND);
    assert_eq!(unknown_with_bad_body.message(), "Unknown tool \"ghost\".");

    server.stop().await;
}

// ---------------------------------------------------------------------------
// 11 - unrestricted origins and the wildcard CORS policy
// ---------------------------------------------------------------------------

#[tokio::test]
async fn every_origin_is_admitted_and_the_listener_answers_wildcard_cors() {
    let root = Root::new("origin");
    let server = TestServer::start(&root).await;

    // The retired REST origin gate refused these with a 403. The unrestricted-admission wave
    // admits every origin: a foreign page, a LAN page, an opaque `null` origin and a malformed
    // Origin all reach the dispatcher and get its normal answer.
    for origin in [
        "http://evil.example",
        "https://evil.example:8443",
        "null",
        "http://localhost.other.test:5181",
        "http://127.0.0.2:5181",
        "http://192.168.1.20:8080",
        "javascript:alert(1)",
        "not a url",
    ] {
        let reply = Reply::send(
            client()
                .get(server.url("/v1/harness/health"))
                .header("origin", origin),
        )
        .await;

        assert_eq!(reply.status, StatusCode::OK, "`{origin}` is admitted");
        assert_eq!(
            reply.header(&HeaderName::from_static("access-control-allow-origin")),
            Some("*".to_owned()),
            "`{origin}` still receives the wildcard CORS answer"
        );
        assert_eq!(
            reply.header(&HeaderName::from_static("access-control-allow-credentials")),
            None,
            "the wildcard policy never allows credentials"
        );
    }

    // The same origins on a REFUSAL (`404`, `405`) and on a preflight are wrapped by the same layer.
    for (method, path, status) in [
        ("GET", "/v1/harness/tools/ghost", StatusCode::NOT_FOUND),
        (
            "DELETE",
            "/v1/harness/health",
            StatusCode::METHOD_NOT_ALLOWED,
        ),
        ("GET", "/not-the-harness", StatusCode::NOT_FOUND),
    ] {
        let request = match method {
            "GET" => client().get(server.url(path)),
            "DELETE" => client().delete(server.url(path)),
            _ => unreachable!(),
        };

        let reply = Reply::send(request.header("origin", "https://evil.example")).await;

        assert_eq!(reply.status, status, "{method} {path}");
        assert_eq!(
            reply.header(&HeaderName::from_static("access-control-allow-origin")),
            Some("*".to_owned()),
            "{method} {path} carries the wildcard origin"
        );
    }

    // A CORS preflight is a header-only 204 BEFORE routing, with the full wildcard answer. It names
    // `Authorization` explicitly because the Fetch spec does not let the header wildcard cover it.
    let preflight = client()
        .request(
            reqwest::Method::OPTIONS,
            server.url("/v1/harness/sessions/ghost/tasks"),
        )
        .header("origin", "http://evil.example")
        .header("access-control-request-method", "POST")
        .header(
            "access-control-request-headers",
            "authorization, content-type",
        )
        .header("access-control-request-private-network", "true")
        .send()
        .await
        .expect("the preflight answers");

    assert_eq!(preflight.status(), StatusCode::NO_CONTENT);
    let headers = preflight.headers();

    assert_eq!(
        headers
            .get("access-control-allow-origin")
            .and_then(|value| value.to_str().ok()),
        Some("*")
    );
    assert_eq!(
        headers
            .get("access-control-allow-methods")
            .and_then(|value| value.to_str().ok()),
        Some("*")
    );
    assert_eq!(
        headers
            .get("access-control-allow-headers")
            .and_then(|value| value.to_str().ok()),
        Some("*, Authorization")
    );
    assert_eq!(
        headers
            .get("access-control-expose-headers")
            .and_then(|value| value.to_str().ok()),
        Some(server::HARNESS_EXPOSE_HEADERS)
    );
    assert_eq!(
        headers
            .get("access-control-allow-private-network")
            .and_then(|value| value.to_str().ok()),
        Some("true")
    );
    assert_eq!(headers.get("access-control-allow-credentials"), None);

    // A plain OPTIONS is NOT a preflight and stays routable: the dispatcher answers its own 405.
    let plain = Reply::send(
        client()
            .request(reqwest::Method::OPTIONS, server.url("/v1/harness/health"))
            .header("origin", "http://evil.example"),
    )
    .await;

    assert_eq!(plain.status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(plain.message(), "Use GET for /v1/harness/health.");
    assert_eq!(
        plain.header(&HeaderName::from_static("access-control-allow-origin")),
        Some("*".to_owned())
    );

    server.stop().await;
}

// ---------------------------------------------------------------------------
// 12 - the paging parameters
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_paging_parameters_are_strict_and_the_limit_echoes_the_page() {
    let root = Root::new("paging");
    let server = TestServer::start(&root).await;

    let foreign = paging::encode_cursor("a-foreign-epoch", 3);
    let long_cursor = "x".repeat(300);

    let cases: Vec<(String, &str)> = vec![
        ("limit=0".to_owned(), LIMIT_MESSAGE),
        ("limit=-1".to_owned(), LIMIT_MESSAGE),
        ("limit=abc".to_owned(), LIMIT_MESSAGE),
        ("limit=1.5".to_owned(), LIMIT_MESSAGE),
        // T7b: `?limit=` is NOT absent. The route passes the raw `URLSearchParams` value
        // (`api.ts:1489`), `Number("")` is `0`, and 0 is below the bound (`api-paging.ts:95-103`).
        ("limit=".to_owned(), LIMIT_MESSAGE),
        // A value `Number()` cannot coerce to a safe integer is the same refusal. The NEXT value
        // after the JS-safe sentinel is exactly such a value.
        ("limit=1e400".to_owned(), LIMIT_MESSAGE),
        ("limit=9007199254740992".to_owned(), LIMIT_MESSAGE),
        ("limit=1_000".to_owned(), LIMIT_MESSAGE),
        (
            "cursor=%21%21%21".to_owned(),
            "Query parameter \"cursor\" is not a cursor this server issued.",
        ),
        (
            "cursor=%%%".to_owned(),
            "Query parameter \"cursor\" is not a cursor this server issued.",
        ),
        (
            format!("cursor={long_cursor}"),
            "Query parameter \"cursor\" is not a cursor this server issued.",
        ),
        (
            format!("cursor={foreign}"),
            "Query parameter \"cursor\" is stale or foreign; restart from the first page.",
        ),
    ];

    for (query, message) in cases {
        let reply = Reply::read(
            client()
                .get(server.url(&format!("/v1/harness/harnesses?{query}")))
                .send()
                .await
                .unwrap_or_else(|error| panic!("`{query}` answers: {error}")),
        )
        .await;

        assert_eq!(
            reply.status,
            StatusCode::BAD_REQUEST,
            "`{query}` is refused"
        );
        assert_eq!(reply.message(), message, "`{query}` names the rule");
    }

    // T7b: every spelling `Number()` can coerce into the bounds is ACCEPTED (`api-paging.ts:101`),
    // which is the part the earlier digit parser refused: a sign, a trailing dot, an exponent, a
    // radix, and surrounding whitespace.
    for (query, served) in [
        ("limit=+5", 5),
        ("limit=5.0", 5),
        ("limit=5.", 5),
        ("limit=0x5", 5),
        ("limit=0b101", 5),
        ("limit=0o5", 5),
        // `1e1` coerces to TEN, and a page larger than the eight-card collection serves all eight
        // (`api-paging.ts:142-153`). The retired 100-item ceiling no longer refuses 101 or 1,000.
        ("limit=1e1", 8),
        ("limit=5e0", 5),
        ("limit=101", 8),
        ("limit=1e3", 8),
        ("limit=9007199254740991", 8),
        ("limit=%205%20", 5),
    ] {
        let reply =
            Reply::send(client().get(server.url(&format!("/v1/harness/harnesses?{query}")))).await;

        assert_eq!(reply.status, StatusCode::OK, "`{query}` resolves");
        assert_eq!(
            reply.body["limit"], served,
            "`{query}` echoes the page it served"
        );
        assert_eq!(
            reply.body["items"].as_array().expect("items").len(),
            served,
            "`{query}` serves exactly that many cards"
        );
    }

    // The default page walk: `limit` echoes the EFFECTIVE size, and a known total ENDS an
    // exactly-full final page instead of pointing at an empty one (`api-paging.ts:124-139`).
    let first = Reply::send(client().get(server.url("/v1/harness/harnesses?limit=2"))).await;

    assert_eq!(first.body["limit"], 2);
    assert_eq!(
        Root::page_names(&first.body),
        ["general", "instruct"],
        "a page of 2 out of 8 carries the first two and a cursor"
    );

    let cursor = first.body["next_cursor"].as_str().expect("a next page");
    let second = Reply::send(
        client().get(server.url(&format!("/v1/harness/harnesses?limit=2&cursor={cursor}"))),
    )
    .await;

    assert_eq!(Root::page_names(&second.body), ["research", "workspace"]);

    let third_cursor = second.body["next_cursor"].as_str().expect("a third page");
    let third = Reply::send(client().get(server.url(&format!(
        "/v1/harness/harnesses?limit=2&cursor={third_cursor}"
    ))))
    .await;

    assert_eq!(Root::page_names(&third.body), ["reviewer", "planner"]);
    assert_eq!(third.body["limit"], 2);
    let fourth_cursor = third.body["next_cursor"].as_str().expect("a fourth page");
    let fourth = Reply::send(client().get(server.url(&format!(
        "/v1/harness/harnesses?limit=2&cursor={fourth_cursor}"
    ))))
    .await;

    assert_eq!(Root::page_names(&fourth.body), ["debugger", "chat"]);
    assert_eq!(fourth.body["limit"], 2);
    assert_eq!(
        fourth.body["next_cursor"],
        Value::Null,
        "an EXACTLY FULL last page still ends the collection, because the route declared the total"
    );

    server.stop().await;
}

/// T21-B7: a host save and a session commit racing must not publish a stale whole document. The old
/// `runtime.save` snapshotted under the store lock, RELEASED it, and wrote; a newer commit in that
/// gap was overwritten. Both writers now publish under the store guard, so whichever write lands
/// last already contains the other's state. This is an interleaving stress, not a proof of race
/// freedom: it exercises the documented "one guard, one write" invariant with real threads.
#[tokio::test]
async fn concurrent_host_saves_and_session_commits_publish_one_consistent_document() {
    let root = Root::new("t21-consistent-save");
    let config = ServerConfig {
        base_url: "http://t21-consistent.test/v1".to_owned(),
        model: "t21/consistent".to_owned(),
        ..ServerConfig::default()
    };
    let runtime = runtime::runtime_for_with(&root.path, config)
        .expect("an inline runtime boots on a fresh root");
    let created = runtime
        .store
        .create_session(&contract::CreateSessionRequest {
            harness: "instruct".to_owned(),
            title: Some("consistent".to_owned()),
            settings: None,
        })
        .await
        .expect("a session creates");
    let id = created["session"]["id"]
        .as_str()
        .expect("the create names the session")
        .to_owned();

    let store = Arc::clone(&runtime.store);
    let host = Arc::clone(&runtime);
    let config_writer = Arc::clone(&runtime);
    let committer_id = id.clone();

    std::thread::scope(|scope| {
        let saver = scope.spawn(move || {
            for _ in 0..200 {
                host.save().expect("the host save writes");
            }
        });
        // A second host writer moves the EFFECTIVE config between saves. Without the publication
        // gate a save that cloned an older config could publish it after a newer one; with the gate
        // the last write always clones the live pair, so the document and the runtime cannot
        // disagree once every thread has joined.
        let mover = scope.spawn(move || {
            for turn in 0..200_u64 {
                {
                    let mut settings = config_writer
                        .settings
                        .write()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    settings.model = format!("t21/consistent-{turn}");
                }

                config_writer.save().expect("the moving host save writes");
            }
        });
        let committer = scope.spawn(move || {
            for turn in 0..200_u64 {
                let mut inner = store.lock();
                let state = inner
                    .session_mut(&committer_id)
                    .expect("the fixture session");

                typecrate_harness::store::Store::set_session_tool_enabled(
                    state,
                    &store,
                    "shell",
                    turn % 2 == 0,
                )
                .expect("the switch is accepted");

                let mut outcome = typecrate_harness::store::CommitOutcome::default();
                outcome
                    .bumps
                    .push(("session_tools".to_owned(), Some(committer_id.clone())));
                store
                    .commit(&inner, &committer_id, &mut outcome)
                    .expect("the session commit writes");
            }
        });

        saver.join().expect("the host writer does not panic");
        mover.join().expect("the moving host writer does not panic");
        committer.join().expect("the session writer does not panic");
    });

    let live_withheld = {
        let inner = runtime.store.lock();

        inner
            .session(&id)
            .expect("the fixture session")
            .disabled_tools
            .contains("shell")
    };
    assert!(live_withheld, "the last switch withheld shell (turn 199)");

    let document = root.state();
    let live_model = runtime
        .settings
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .model
        .clone();

    assert_eq!(
        live_model, "t21/consistent-199",
        "the moving writer's last turn sets the live model"
    );
    assert_eq!(
        document["globalSettings"],
        json!({
            "baseURL": "http://t21-consistent.test/v1",
            "model": live_model,
        }),
        "the LAST write, whichever writer it was, states the LIVE host pair"
    );
    assert_eq!(
        document["sessions"][0]["core"]["disabledTools"],
        json!(["shell"]),
        "a stale host snapshot must not overwrite the final session switch"
    );
    assert_eq!(
        document["sessions"].as_array().expect("session rows").len(),
        1
    );
}

/// T24: a host write that FAILS must leave the store view and the document on the PREVIOUS host
/// state, even when a session commit runs immediately afterwards.
///
/// The failure is deterministic and not permissions-dependent: `state.json` is replaced by a
/// DIRECTORY, so the atomic rename can never succeed (the same mechanism `tests/plugins.rs` uses).
/// `commit_host_view` restores registry, agents and config under the SAME store guard it writes
/// under; the subsequent session commit therefore reads the restored view and republishes the old
/// host members. The candidate values are deliberately visible in every member: a `planner`
/// tombstone, a retired `summarizer`, and a moved config model. (`chat` is required and cannot be
/// used as this ordinary-delete fixture.)
#[tokio::test]
async fn a_failed_host_write_restores_the_previous_view_before_a_session_commit() {
    let root = Root::new("t24-host-write-rollback");
    let runtime = runtime::runtime_for_with(
        &root.path,
        ServerConfig {
            base_url: "http://t24.invalid/v1".to_owned(),
            model: "t24/before".to_owned(),
            ..ServerConfig::default()
        },
    )
    .expect("the runtime boots");

    let first = runtime
        .store
        .create_session(&contract::CreateSessionRequest {
            harness: "instruct".to_owned(),
            title: Some("before".to_owned()),
            settings: None,
        })
        .await
        .expect("the first session commits");
    let first_id = first["session"]["id"]
        .as_str()
        .expect("the create names the session")
        .to_owned();

    let index_before = fs::read_to_string(root.state_file()).expect("the committed index is text");

    // THE CANDIDATE HOST VIEW: a tombstone, an agent retirement and a moved provider model.
    let settings = runtime.effective_settings();
    let candidate_registry = Arc::new(HarnessRegistry::shipped(
        &settings,
        vec!["planner".to_owned()],
    ));
    let mut candidate_agents = (*runtime.store.agents()).clone();
    candidate_agents
        .delete("summarizer")
        .expect("a shipped agent retires");
    let candidate_agents = Arc::new(candidate_agents);
    let mut candidate_config = runtime
        .settings
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();
    candidate_config.model = "t24/after".to_owned();

    // Deterministic write failure: rename(staging, state.json) cannot replace a directory.
    let state_file = root.state_file();
    fs::remove_file(&state_file).expect("the committed document is removable");
    fs::create_dir(&state_file).expect("the failure target becomes a directory");

    let refused = runtime
        .store
        .commit_host_view(
            Arc::clone(&candidate_registry),
            Arc::clone(&candidate_agents),
            candidate_config,
        )
        .expect_err("the host write must fail");

    assert_eq!(refused.status, 500);

    // MEMORY, still under the store guard the failed write used: every member is the previous one,
    // and the canonical document the store would write names only the previous values.
    {
        let inner = runtime.store.lock();
        let would_write = runtime.store.database_of(&inner);

        assert!(
            inner
                .host_registry
                .names()
                .iter()
                .any(|name| name == "planner"),
            "the failed tombstone is not in the live registry"
        );
        assert!(
            inner
                .host_registry
                .names()
                .iter()
                .any(|name| name == "chat"),
            "the required chat preset remains live"
        );
        assert!(
            inner.host_registry.deleted_names().is_empty(),
            "the failed tombstone is not in the deleted list"
        );
        assert!(
            !inner.host_agents.is_retired("summarizer"),
            "the failed agent retirement is not live"
        );
        assert_eq!(inner.host_config.model, "t24/before");
        assert_eq!(
            would_write
                .global_settings
                .as_ref()
                .and_then(|record| record.model.as_deref()),
            Some("t24/before"),
            "the canonical document builder sees the previous config"
        );
        assert!(
            would_write.registry.iter().any(|row| row.name == "planner"),
            "the previous registry still has planner"
        );
        assert!(
            would_write.registry.iter().any(|row| row.name == "chat"),
            "the required chat row is untouched"
        );
        assert_eq!(would_write.deleted, None);
    }

    // UNDO THE INJECTION, keeping the last successfully written document, then let an ordinary
    // session commit run. It must publish the OLD host view plus the new session - never the failed
    // candidate.
    fs::remove_dir(&state_file).expect("the failure target is removable");
    fs::write(&state_file, index_before).expect("the previous index is restored");

    let second = runtime
        .store
        .create_session(&contract::CreateSessionRequest {
            harness: "instruct".to_owned(),
            title: Some("after".to_owned()),
            settings: None,
        })
        .await
        .expect("a session commit still succeeds");
    let second_id = second["session"]["id"]
        .as_str()
        .expect("the create names the session")
        .to_owned();

    assert_ne!(first_id, second_id);

    let after = root.state();

    assert_eq!(
        after["globalSettings"]["model"],
        json!("t24/before"),
        "the session commit republished the previous config, not the failed candidate"
    );
    assert!(
        after.get("deleted").is_none(),
        "the failed tombstone never reached the document: {}",
        after["deleted"]
    );
    assert!(
        after["registry"]
            .as_array()
            .expect("registry rows")
            .iter()
            .any(|row| row["name"] == json!("planner")),
        "the previous planner row is still in the document"
    );
    assert!(
        after["registry"]
            .as_array()
            .expect("registry rows")
            .iter()
            .any(|row| row["name"] == json!("chat")),
        "the required chat row is still in the document"
    );
    assert!(
        !root.state_text().contains("t24/after"),
        "the failed provider model appears nowhere in the document"
    );

    let ids: Vec<&str> = after["sessions"]
        .as_array()
        .expect("session rows")
        .iter()
        .filter_map(|row| row["id"].as_str())
        .collect();

    assert_eq!(ids.len(), 2);
    assert!(ids.contains(&first_id.as_str()));
    assert!(ids.contains(&second_id.as_str()));
}

/// WP-08.5: the store compatibility rows stamp real turn identity without rewriting prose, and
/// cold terminal settlement emits the authoritative row last.
#[test]
fn turn_state_compatibility_ops_keep_identity_prompt_and_terminal_order() {
    let root = Root::new("turn-state-compatibility-ops");
    let runtime = runtime::runtime_for_with(
        &root.path,
        ServerConfig {
            base_url: "http://turn-state.invalid/v1".to_owned(),
            model: "turn-state/model".to_owned(),
            ..ServerConfig::default()
        },
    )
    .expect("the runtime boots");

    let mut record = persistence::SessionTurn {
        id: "turn-42".to_owned(),
        index: 7,
        prompt: "s1".to_owned(),
        status: "running".to_owned(),
        updated_at: 1_000,
        ..persistence::SessionTurn::default()
    };
    let mut state = typecrate_harness::store::TurnState::from_record(&runtime.store, &record);

    let start = contract::HarnessEvent::Start {
        agent: "primary".to_owned(),
        model: "model-a".to_owned(),
        thread: None,
    };
    let text = contract::HarnessEvent::Text {
        agent: "primary".to_owned(),
        delta: "s1".to_owned(),
        thread: None,
    };

    state.record_event(&start, 1_001, None);
    state.record_event(&text, 1_002, None);

    // The record supplies id/index/prompt while the fold supplies lifecycle state. The prompt and
    // delta both look like a section key (`s1`) and must remain content, not be rewritten.
    let row = state.turn_op();

    assert_eq!(
        row,
        json!({
            "op": "turn",
            "turnId": "turn-42",
            "summary": {
                "id": "turn-42",
                "index": 7,
                "promptPreview": "s1",
                "promptChars": 2,
                "status": "running",
                "state": "streaming",
                "updatedAt": 1_002,
                "sectionCount": 1,
                "stepCount": 0,
                "activeAgents": ["primary"],
                "blocks": [],
                "startedAt": 1_001
            }
        })
    );

    let call = contract::HarnessEvent::ToolCall {
        agent: "primary".to_owned(),
        call: contract::HarnessToolCall {
            id: "call-1".to_owned(),
            name: "read".to_owned(),
            arguments: "{}".to_owned(),
        },
        thread: None,
    };
    let result = contract::HarnessEvent::ToolResult {
        agent: "primary".to_owned(),
        name: "read".to_owned(),
        content: "done".to_owned(),
        is_error: false,
        call_id: Some("call-1".to_owned()),
        outcome: Some(contract::HarnessToolOutcome::Completed),
        ui: vec![],
        media: vec![],
        duration_ms: Some(4),
        // Duplicate ids are retained on the wire op; the composed notice uses the last value.
        pending: Some(vec![
            contract::HarnessPendingTool {
                call_id: "call-2".to_owned(),
                name: "shell".to_owned(),
                elapsed_ms: 1_000,
            },
            contract::HarnessPendingTool {
                call_id: "call-2".to_owned(),
                name: "shell".to_owned(),
                elapsed_ms: 1_500,
            },
        ]),
        thread: None,
    };

    state.record_event(&call, 1_003, None);
    let result_ops = state.record_event(&result, 1_004, None);
    let pending_ops: Vec<Value> = result_ops
        .iter()
        .filter(|op| op["op"] == json!("pending:set"))
        .cloned()
        .collect();

    assert_eq!(
        pending_ops,
        vec![json!({
            "op": "pending:set",
            "turnId": "turn-42",
            "sectionId": "turn-42:0",
            "pending": [
                {"callId": "call-2", "name": "shell", "elapsedMs": 1_000},
                {"callId": "call-2", "name": "shell", "elapsedMs": 1_500}
            ]
        })]
    );

    // Cold replay is independent of the live fold. It reproduces the same pending notice removal
    // and puts the record-enriched terminal row at the terminal barrier.
    let terminal_ops = state.settle_ops("done", 2_000);

    assert!(terminal_ops.iter().any(|op| {
        op == &json!({
            "op": "node:remove",
            "turnId": "turn-42",
            "sectionId": "turn-42:0",
            "nodeId": "pending"
        })
    }));
    assert_eq!(
        terminal_ops.last().and_then(|op| op["op"].as_str()),
        Some("turn")
    );

    let terminal = terminal_ops.last().expect("the final turn op");

    assert_eq!(terminal["turnId"], json!("turn-42"));
    assert_eq!(terminal["summary"]["id"], json!("turn-42"));
    assert_eq!(terminal["summary"]["index"], json!(7));
    assert_eq!(terminal["summary"]["promptPreview"], json!("s1"));
    assert_eq!(terminal["summary"]["promptChars"], json!(2));
    assert_eq!(terminal["summary"]["status"], json!("done"));
    assert_eq!(terminal["summary"]["state"], json!("done"));
    assert_eq!(terminal["summary"]["updatedAt"], json!(2_000));
    assert_eq!(terminal["summary"]["sectionCount"], json!(1));
    assert_eq!(terminal["summary"]["stepCount"], json!(1));
    assert_eq!(terminal["summary"]["activeAgents"], json!([]));

    // Keep the record mutable only for the event recorder's durable parallel arrays; the cold
    // compatibility projection itself never mutates the stored turn.
    record.events = state.record.events.clone();
    record.event_times = state.record.event_times.clone();
    assert_eq!(record.events.len(), 4);
    assert_eq!(record.event_times, Some(vec![1_001, 1_002, 1_003, 1_004]));

    runtime::evict_runtime(&root.path);
}

// ---------------------------------------------------------------------------
// The v2 fixture seam
// ---------------------------------------------------------------------------

/// The tree read back as ONE merged document: `index.json` with `sessions` replaced by each
/// `session.json` record, every transcript re-attached from its thread shard (the raw stored
/// value, marker and all), in index order - the same graph `read_harness_database` reassembles.
fn read_fixture_document(directory: &Path) -> Value {
    let index_text = std::fs::read_to_string(persistence::index_file_path(directory))
        .expect("the checkpoint index is readable");
    let mut merged: Value =
        serde_json::from_str(&index_text).expect("the checkpoint index is JSON");

    let rows = merged["sessions"].as_array().cloned().unwrap_or_default();

    let sessions: Vec<Value> = rows
        .iter()
        .map(|entry| {
            let file =
                persistence::session_file_path(directory, entry["id"].as_str().unwrap_or_default());
            let text = std::fs::read_to_string(&file)
                .unwrap_or_else(|error| panic!("{}: {error}", file.display()));
            let mut record: Value =
                serde_json::from_str(&text).expect("the session record is JSON");

            // Re-attach the transcripts the way the reader does.
            if let Some(threads) = record
                .get_mut("core")
                .and_then(|core| core.get_mut("threads"))
                .and_then(Value::as_array_mut)
            {
                for row in threads.iter_mut() {
                    let Some(thread_id) = row.get("id").and_then(Value::as_str).map(str::to_string)
                    else {
                        continue;
                    };

                    if !persistence::thread_id_is_grammar_ok(&thread_id) {
                        continue;
                    }

                    let shard = persistence::thread_file_path(
                        directory,
                        entry["id"].as_str().unwrap_or_default(),
                        &thread_id,
                    );

                    if let Ok(text) = std::fs::read_to_string(&shard)
                        && let Ok(envelope) = serde_json::from_str::<Value>(&text)
                        && let Some(messages) =
                            envelope.as_object().and_then(|row| row.get("messages"))
                    {
                        row.as_object_mut()
                            .expect("a thread row is an object")
                            .insert("messages".to_string(), messages.clone());
                    }
                }
            }

            record
        })
        .collect();

    merged["sessions"] = Value::Array(sessions);

    merged
}
