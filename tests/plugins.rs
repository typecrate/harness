//! The built-in PLUGIN surface over real HTTP: the two process-scope routes
//! (`GET /v1/harness/plugins`, `PATCH /v1/harness/plugins/{plugin_id}`) and the three session-scope
//! routes C3 added (`GET /v1/harness/sessions/{session_id}/plugins`,
//! `GET`/`PATCH /v1/harness/sessions/{session_id}/plugins/{plugin_id}`) - the Rust port of
//! `packages/underload/harness/src/server/plugins-api.test.ts`.
//!
//! WHAT THIS FILE PINS, IN THE REFERENCE SUITE'S ORDER (one item per line, the shape
//! `tests/http_host.rs` uses, because a doc list with a deeper-indented continuation is a clippy
//! error in this workspace)
//! --------------------------------------------------
//!
//! 1. LIST - both built-ins, in manifest (scan) order, with their declared settings, defaults, hooks, tags, versions and the values in force; paging and `q` behave like every other collection in this contract; the collection revision rides the page BODY only, because the list route hands `json()` two arguments (`api.ts:1988-1991`).
//! 2. WRITE - a patch validates against the plugin's own descriptor, answers the WHOLE row, bumps the counter on the header AND on the next page, and is durable BEFORE the answer; a failed write answers 500 and KEEPS the applied value, which is `sessions.ts:1848-1851`'s documented choice.
//! 3. REFUSALS - unknown plugin => 404 naming what this build ships; unknown key, wrong type, out-of-range value, empty patch and an unknown body field => 400 with the exact sentence; a verb the path does not declare => 405 naming the one it does. A refusal mutates nothing, bumps nothing and writes no document.
//! 4. NORMALIZATION - a numeric STRING lands as a NUMBER, an integral value keeps its INTEGER spelling, `step` is NOT enforced, and an explicit `null` restores the declared default and drops the plugin's now-empty override map.
//! 5. DURABLE - `state.json` carries the override and nothing else, a fresh runtime on the same root boots with it, the counter restarts at 0 while the value does not, and a deployment that never edited anything writes no `pluginSettings` field at all.
//! 6. RESTORE - an override naming a retired plugin, a retired key, or another plugin's key is dropped silently; a stored value outside the declared bounds is dropped rather than fatal; a document whose `pluginSettings` SHAPE is wrong names the slot.
//! 7. SESSION SCOPE - one conversation's own copy of the store (`sessions.ts:864-876`): it answers the template's rows byte for byte, it is SEEDED from the process store at creation and not retro-moved afterwards, its counter moves only for itself, its delta lands in its own record, and an unknown session or plugin is refused with the session-flavoured sentence.
//! 8. DISPLAY METADATA - each row's `group`/`parentKey` and each plugin's `system_prompt`, in the order the contract emits them, exactly as the details pane reads them.
//!
//! Every test owns its own DATABASE ROOT: the runtime cache is keyed by root, so the revision
//! counters a parallel test asserts are never shared state. Fixtures live under
//! `Temp/typecrate-harness/plugins/<pid>-<test>/`, the repo scratch root.

use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use axum::http::{HeaderMap, HeaderName, StatusCode};
use serde_json::{Map, Value, json};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use typecrate_harness::config::ServerConfig;
use typecrate_harness::persistence;
use typecrate_harness::runtime;
use typecrate_harness::server;

/// The contract headers, lowercased the way `http::HeaderMap` stores them.
const EPOCH_HEADER: HeaderName = HeaderName::from_static("x-harness-epoch");
const REVISION_HEADER: HeaderName = HeaderName::from_static("x-harness-revision");

/// The canonical mount.
const MOUNT: &str = "/v1/harness";

/// The refusal `api-paging.ts:99` prints for every unusable `?limit=`.
const LIMIT_MESSAGE: &str =
    "Query parameter \"limit\" must be an integer between 1 and 9007199254740991.";

/// The two built-ins this build ships, in scan order: the list the 404 sentence prints, and the order
/// `GET /plugins` answers in.
/// The shipped catalogue, in the TypeScript manifest's scan order (path ascending from
/// `src/plugins`): `async-ping.plugin.ts`, `context-compaction.plugin.ts`, then
/// `context-trimmer.plugin.ts`. The order is contract-visible - `GET /plugins` answers in
/// it, the pane renders it as-is, and the 404 sentence joins these names with `", "`.
const CATALOGUE: [&str; 4] = [
    "async-ping",
    "context-compaction",
    "context-trimmer",
    "chat-preload",
];

/// The EFFECTIVE values of a compaction plugin nobody has touched, except the limit: the
/// row projects every DECLARED key (`plugins.ts valuesOf`), and the compactor declares seven.
/// The six that no test patches stay at their declared defaults, so writing them once here
/// keeps each assertion about `contextLimit` honest about the whole map.
fn compaction_values(limit: Value) -> Value {
    json!({
        "contextLimit": limit,
        "modelLimits": "{}",
        "headroomRatio": 0.15,
        "enabled": true,
        "minTokens": 200,
        "safetyTurns": 6,
        "mode": "summarize",
    })
}

/// The read-only system prompt the compaction row carries (`PluginSummary.system_prompt`,
/// `context-compaction.plugin.ts:414-441`), pinned HERE rather than read back from
/// `plugins::system_prompt_of`: the whole point of this file's pins is that the router cannot agree
/// with itself. Text is verbatim, including the `\"` escapes and the closing sentence - the pane
/// prints it as-is, so a reword is a contract change and has to break a test.
///
/// It is ABSENT on the other two rows (neither plugin declares a `systemPrompt`), which is why it
/// appears in exactly one row literal below rather than in the row-key set.
const COMPACTION_SYSTEM_PROMPT: &str = "[context compaction] Automated system prompt (not from the user): your context window has reached its limit. Compact your knowledge now. Reply with one structured summary and nothing else, using these headings (omit any that does not apply):
## Objective
- [one or two sentences on what you are trying to accomplish]
## Requirements
- [constraints, preferences and scope the user stated, or \"(none)\"]
## Decisions
- [decisions made and why, or \"(none)\"]
## Work State
### Completed
- [goals completed that still matter to the current or pending work; otherwise \"(none)\"]
### Active
- [what you are working on right now and exactly where you left off, with the details needed to resume; otherwise \"(none)\"]
### Blocked
- [what is blocking progress, and why; otherwise \"(none)\"]
## Next Move
1. [ordered next actions, or \"(none)\"]
## Relevant Files
- [at most 15 paths, most important first, each with a brief reason; or \"(none)\"]
## Important Context
- [facts you cannot recover from the code or the files listed; or \"(none)\"]
Keep each section terse: single-line bullets, not prose. Preserve exact file paths, symbols, commands, error strings, URLs and identifiers. Carry forward only unanswered questions or work still requiring action, in the user's own words. Preserve consequential workflow state: uncommitted, committed, pushed, under review, merged. Summarize only what the user and you said and did — leave out instruction files such as AGENTS.md, repository conventions and environment details: the next turn gets current versions of those. This summary will be your only retained memory of the earlier conversation: be specific but compact. Do not call tools and do not start any other work in this reply.";

// ---------------------------------------------------------------------------
// Fixtures and the test listener
// ---------------------------------------------------------------------------

/// A database root that starts empty and is removed on `Drop`.
struct Root {
    path: PathBuf,
}

impl Root {
    fn new(test: &str) -> Self {
        let path = typecrate_harness::package_root::normalize_lexically(
            &Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
                "../../../Temp/typecrate-harness/plugins/{}-{test}",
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

    /// The durable tree read from DISK as ONE merged document (index header fields + every
    /// `session.json` record with its transcripts re-attached): what a durability assertion is
    /// about is that the BYTES landed, not that a second round trip agrees.
    fn state(&self) -> Value {
        read_fixture_document(&self.path)
    }

    /// The tree's raw text - the index first, then every session shard - which is what "no secret
    /// anywhere in the tree" and the key-order pins are asserted against.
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

    /// Replaces the durable tree with a hand-edited document - the way an operator or a future
    /// migration would - written as the v2 shard set.
    fn write_state(&self, document: &Value) {
        write_fixture_document(&self.path, document);
    }
}

impl Drop for Root {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

/// One harness listener on an ephemeral loopback port, serving the LIBRARY router - the same function
/// the standalone executable binds, so a passing test is evidence about the real surface.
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
            server::serve_on(listener, path, async move {
                let _ = receiver.await;
            })
            .await
            .expect("the harness listener serves until it is told to stop");
        });

        let base = format!("http://{local}");
        let probe = client();

        // One health probe proves the socket is accepting before any assertion runs.
        for _ in 0..200 {
            if probe
                .get(format!("{base}{MOUNT}/health"))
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

    async fn stop(mut self) {
        if let Some(sender) = self.shutdown.take() {
            let _ = sender.send(());
        }

        if let Some(task) = self.task.take() {
            tokio::time::timeout(Duration::from_secs(5), task)
                .await
                .expect("the listener stops on the shutdown signal")
                .expect("the serve task does not panic");
        }
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        // A test that asserted and never reached `stop()` still releases the socket here.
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
    async fn send(request: reqwest::RequestBuilder) -> Self {
        let response = request
            .send()
            .await
            .unwrap_or_else(|error| panic!("the request completes: {error}"));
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
}

// ---------------------------------------------------------------------------
// The two routes, as one-line calls
// ---------------------------------------------------------------------------

/// `GET {MOUNT}/plugins`, with an optional query string.
async fn list(server: &TestServer, query: &str) -> Reply {
    let suffix = if query.is_empty() {
        String::new()
    } else {
        format!("?{query}")
    };

    Reply::send(client().get(format!("{}{MOUNT}/plugins{suffix}", server.base))).await
}

/// `PATCH {MOUNT}/plugins/{plugin}` with a WHOLE body document, so a missing or extra top-level
/// field is reachable.
async fn patch_body(server: &TestServer, plugin: &str, body: Value) -> Reply {
    Reply::send(
        client()
            .patch(format!("{}{MOUNT}/plugins/{plugin}", server.base))
            .json(&body),
    )
    .await
}

/// `PATCH {MOUNT}/plugins/{plugin}` with the `{ settings }` envelope.
async fn patch_settings(server: &TestServer, plugin: &str, settings: Value) -> Reply {
    patch_body(server, plugin, json!({ "settings": settings })).await
}

/// The names one page carries, in page order.
fn page_names(body: &Value) -> Vec<String> {
    body["items"]
        .as_array()
        .expect("an items array")
        .iter()
        .map(|row| row["name"].as_str().unwrap_or_default().to_owned())
        .collect()
}

/// The plugin overrides one durable document carries, with the "nothing was written" case spelled
/// out (`{}` never appears: the writer omits the member).
fn saved_overrides(root: &Root) -> Value {
    root.state()
        .get("pluginSettings")
        .cloned()
        .unwrap_or(Value::Null)
}

/// A `Value` object as the map the store's own accessors return, so a wire document can be compared
/// against a store projection without a second literal.
fn object(value: Value) -> Map<String, Value> {
    value.as_object().expect("the fixture is an object").clone()
}

// ---------------------------------------------------------------------------
// 1 - the catalogue read
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_catalogue_answers_both_builtins_with_their_declared_metadata_and_values() {
    let root = Root::new("list");
    let server = TestServer::start(&root).await;

    let page = list(&server, "").await;

    assert_eq!(page.status, StatusCode::OK);

    // A list read is not one resource instance, so `json()` gets no revision argument
    // (`api.ts:1988-1991`, exactly like `GET /harnesses` at `:1503-1509`): the figure rides the page
    // BODY, and the header carries only the epoch.
    assert!(
        page.header(&REVISION_HEADER).is_none(),
        "the plugin list stamps no `X-Harness-Revision`"
    );
    assert!(
        page.header(&EPOCH_HEADER).is_some(),
        "every JSON response stamps the epoch"
    );
    assert_eq!(
        page.headers["content-type"].to_str().unwrap(),
        "application/json; charset=utf-8"
    );
    assert_eq!(page.headers["cache-control"].to_str().unwrap(), "no-store");

    // The five page members and nothing else (`PluginSummaryPage` is a closed object).
    let mut keys: Vec<&String> = page
        .body
        .as_object()
        .expect("a page object")
        .keys()
        .collect();
    keys.sort();
    assert_eq!(
        keys,
        vec!["items", "limit", "next_cursor", "observed_at", "revision"]
    );

    // A two-entry catalogue fits one default page, so `limit` echoes the EFFECTIVE size and the
    // cursor ends the collection.
    assert_eq!(page.body["limit"], 4);
    assert_eq!(page.body["next_cursor"], Value::Null);
    assert!(page.body["observed_at"].is_u64());

    // An untouched runtime has a collection revision of 0 - "never changed" - and it is the plugin
    // SETTINGS store's own counter, not a hub counter.
    assert_eq!(page.body["revision"], 0);

    // Manifest order (path ascending from the TypeScript scan), pinned because the pane renders it
    // as-is.
    assert_eq!(page_names(&page.body), CATALOGUE);

    // The full row key set (the closed `PluginSummary` object). Both shipped plugins declare a
    // description, a version, tags and hooks, so all nine keys are present; one that declared none
    // would OMIT those keys rather than send `null`.
    let mut row_keys: Vec<&String> = page.body["items"][0]
        .as_object()
        .expect("a row object")
        .keys()
        .collect();
    row_keys.sort();
    assert_eq!(
        row_keys,
        vec![
            "builtin",
            "description",
            "enabled",
            "hooks",
            "name",
            "settings",
            "tags",
            "title",
            "values",
            "version"
        ]
    );

    // `async-ping`, byte for byte: identity, the declared descriptor (label, type, default, min,
    // step, description - and NO `max`, because the plugin declares none), and the effective value.
    assert_eq!(
        page.body["items"][0],
        json!({
            "name": "async-ping",
            "title": "Background Ping",
            "description": "Keeps a conversation waiting on background tool work moving by \
                            emitting a periodic ping only while at least one pending call \
                            resolves to mode 'async', replacing the fixed scheduler heartbeat.",
            "version": "1.0.0",
            "tags": ["background", "async", "lifecycle"],
            "hooks": [
                "async.pending",
                "async.drained",
                "run.failed",
                "thread.stopped",
                "thread.deleted",
                "harness.dispose"
            ],
            "builtin": true,
            // R2's reserved switch key: `PluginSummary.enabled` is a non-optional `bool` in
            // `contract.rs:1923` and `api.ts:2373 pluginRowOf` emits it on EVERY row, so the row
            // literal must carry it - the key-set assertion above already demanded it.
            "enabled": true,
            "settings": [
                {
                    "key": "intervalMs",
                    "label": "Ping interval (ms)",
                    "type": "number",
                    "default": 600000,
                    "min": 1000,
                    "step": 1000,
                    "description": "How often a conversation is pinged while at least one \
                                    pending call resolves to mode 'async'. Defaults to the \
                                    historical 10-minute wake."
                }
            ],
            "values": { "intervalMs": 600000 }
        }),
        "the row IS the plugin's own metadata beside the values in force"
    );

    // `context-compaction`, byte for byte against the TS AUTHORITY -
    // `packages/underload/harness/src/engine/plugins/context-compaction.plugin.ts`'s `metadata`
    // export (W14c/T30 re-sync: the prose was previously pinned against the shipped catalogue in
    // `src/plugins.rs`, a self-referential check that had drifted with it). The description is the
    // descriptor's pinned ONE-LINER (the same string `session-plugins-api.test.ts:477` pins on the
    // TS wire), and the six setting descriptions (`contextLimit`, `modelLimits`, `enabled`,
    // `minTokens`, `safetyTurns`, `mode`) are ABSENT here exactly as the descriptor declares them
    // - the 2026-11-12 settings-pane ruling, the same rule the `headroomRatio` row below already
    // followed. Structural fields (name, title, version, tags, hooks, each setting's
    // key/label/type/default/min/step) were already at parity and did not move.
    assert_eq!(
        page.body["items"][1],
        json!({
            "name": "context-compaction",
            "title": "Context Compaction",
            "description": "Compacts the thread context when the conversation reaches a configured token threshold.",
            // C1/R2: the display-only prompt this plugin sends to the model. It sits right after
            // `description` because that is the contract's member order
            // (`harness-api.ts:1128-1141`, YAML `PluginSummary.system_prompt` after `description`),
            // and the pane opens its details with it. `the_display_metadata_is_what_the_pane_reads`
            // pins the key ORDER of the row; this literal pins the text.
            "system_prompt": COMPACTION_SYSTEM_PROMPT,
            "version": "1.0.0",
            "tags": [
                "context",
                "compaction",
                "lifecycle"
            ],
            "hooks": [
                "turn.before",
                "turn.after",
                "thread.idle",
                "run.finished",
                "run.failed"
            ],
            "builtin": true,
            "enabled": true,
            "settings": [
                {
                    "key": "contextLimit",
                    "label": "Context limit (tokens)",
                    "type": "number",
                    "default": 200000,
                    "min": 1000,
                    "step": 1000
                },
                {
                    "key": "modelLimits",
                    "label": "Per-model limits (JSON)",
                    "type": "string",
                    "default": "{}"
                },
                // THE HEADROOM ROW (2026-11-17, declared by T4): byte-faithful to the current TS
                // descriptor - which declares NO help paragraph, so the wire row OMITS the
                // `description` key entirely (the contract's absent-not-null rule).
                {
                    "key": "headroomRatio",
                    "label": "Headroom before a declared window (ratio)",
                    "type": "number",
                    "default": 0.15,
                    "min": 0,
                    "max": 0.5,
                    "step": 0.01
                },
                {
                    "key": "enabled",
                    "label": "Compact conversations",
                    "type": "boolean",
                    "default": true
                },
                {
                    "key": "minTokens",
                    "label": "Minimum saving per pass (tokens)",
                    "type": "number",
                    "default": 200,
                    "min": 0,
                    "step": 50
                },
                {
                    "key": "safetyTurns",
                    "label": "Recent units to protect",
                    "type": "number",
                    "default": 6,
                    "min": 0,
                    "step": 1
                },
                {
                    "key": "mode",
                    "label": "Compaction mode",
                    "type": "string",
                    "default": "summarize"
                }
            ],
            "values": {
                "contextLimit": 200000,
                "modelLimits": "{}",
                "headroomRatio": 0.15,
                "enabled": true,
                "minTokens": 200,
                "safetyTurns": 6,
                "mode": "summarize"
            }
        }),
        "the row IS the plugin's own metadata beside the values in force"
    );

    server.stop().await;
}

/// The TRIMMER row, byte-for-byte against the current TS descriptor
/// (`packages/underload/harness/src/engine/plugins/context-trimmer.plugin.ts:446-761`, re-synced
/// 2026-12-21 by W12c/T25). This is the mirror discipline the tools rows use: the literal below was
/// transcribed from the reference source, and a drift in ONE label, default, bound or hint fails
/// this test - and the stale pre-2026-11-13 spellings are pinned ABSENT by name.
#[tokio::test]
async fn the_trimmer_row_is_byte_faithful_to_the_current_descriptor() {
    let root = Root::new("trimmer-row");
    let server = TestServer::start(&root).await;

    let page = list(&server, "").await;
    let row = &page.body["items"][2];

    assert_eq!(row["name"], "context-trimmer");
    assert_eq!(row["title"], "Context Trimmer");
    assert_eq!(
        row["description"],
        "Withholds superseded tool units, stale tool requests and thinking; deletes nothing."
    );
    assert_eq!(row["version"], "1.0.0");
    assert_eq!(row["tags"], json!(["context", "trimming", "lifecycle"]));
    assert_eq!(row["hooks"], json!(["turn.before"]));
    assert_eq!(row["builtin"], json!(true));
    assert_eq!(row["enabled"], json!(true));

    // THE 17-KEY SURFACE, in declaration order (the descriptor list IS the render order).
    assert_eq!(
        row["settings"],
        json!([
            {
                "key": "enabled",
                "label": "Context trimming",
                "type": "boolean",
                "default": true,
                "description": "Turns each policy off from the next turn; entries already withheld stay out."
            },
            {
                "key": "trimInvalidTools",
                "label": "Automatic Trim Invalid Tools",
                "type": "boolean",
                "default": true,
                "description": "Trims nothing until a later included completed call answers every tool name it called.",
                "group": { "id": "invalid-tools", "title": "Invalid Tools" }
            },
            {
                "key": "invalidToolTurns",
                "label": "Invalid tools · trim after (tool turns)",
                "type": "number",
                "default": 2,
                "min": 0,
                "max": 4096,
                "step": 1,
                "description": "Protects the newest N tool turns; 0 protects none.",
                "group": { "id": "invalid-tools", "title": "Invalid Tools" },
                "parentKey": "trimInvalidTools"
            },
            {
                "key": "invalidOutcomes",
                "label": "Outcomes that count as invalid",
                "type": "string",
                "default": "failed,rejected",
                "description": "Comma-separated subset of failed, rejected, cancelled, empty; empty means a blank result.",
                "group": { "id": "invalid-tools", "title": "Invalid Tools" },
                "parentKey": "trimInvalidTools"
            },
            {
                "key": "trimThoughts",
                "label": "Automatic Trim Thoughts",
                "type": "boolean",
                "default": true,
                "group": { "id": "chain-of-thoughts", "title": "Chain of Thoughts" }
            },
            {
                "key": "thoughtTurns",
                "label": "Thoughts · trim after (model steps)",
                "type": "number",
                "default": 2,
                "min": 0,
                "max": 4096,
                "step": 1,
                "description": "Protects the newest N model steps; the newest step always travels.",
                "group": { "id": "chain-of-thoughts", "title": "Chain of Thoughts" },
                "parentKey": "trimThoughts"
            },
            {
                "key": "minThoughtChars",
                "label": "Minimum thinking saved per pass (characters)",
                "type": "number",
                "default": 0,
                "min": 0,
                "max": 1000000,
                "step": 50,
                "group": { "id": "chain-of-thoughts", "title": "Chain of Thoughts" },
                "parentKey": "trimThoughts"
            },
            {
                "key": "dropSupersededToolCalls",
                "label": "Automatic Trim Superseded Tools",
                "type": "boolean",
                "default": true,
                "group": { "id": "superseded-tools", "title": "Superseded Tools" }
            },
            {
                "key": "supersededTurns",
                "label": "Superseded tools · trim after (tool turns)",
                "type": "number",
                "default": 2,
                "min": 0,
                "max": 4096,
                "step": 1,
                "group": { "id": "superseded-tools", "title": "Superseded Tools" },
                "parentKey": "dropSupersededToolCalls"
            },
            {
                "key": "supersedeMatch",
                "label": "Supersession match",
                "type": "string",
                "default": "name",
                "description": "'name' matches any later call of the tool; 'fingerprint' needs identical arguments.",
                "group": { "id": "superseded-tools", "title": "Superseded Tools" },
                "parentKey": "dropSupersededToolCalls"
            },
            {
                "key": "dropDuplicateCalls",
                "label": "Automatic Trim Duplicate Tools",
                "type": "boolean",
                "default": false,
                "description": "Needs an exact re-run with identical arguments; supersedeMatch does not widen it.",
                "group": { "id": "duplicate-tools", "title": "Duplicate Tools" }
            },
            {
                "key": "duplicateTurns",
                "label": "Duplicate tools · trim after (tool turns)",
                "type": "number",
                "default": 2,
                "min": 0,
                "max": 4096,
                "step": 1,
                "group": { "id": "duplicate-tools", "title": "Duplicate Tools" },
                "parentKey": "dropDuplicateCalls"
            },
            {
                "key": "truncateToolRequests",
                "label": "Automatic Truncate Tool Requests",
                "type": "boolean",
                "default": false,
                "description": "Drops the request entry only; its tool results stay in the request.",
                "group": { "id": "tool-requests", "title": "Tool Requests" }
            },
            {
                "key": "truncateTurns",
                "label": "Truncate tool requests after (tool turns)",
                "type": "number",
                "default": 2,
                "min": 0,
                "max": 4096,
                "step": 1,
                "group": { "id": "tool-requests", "title": "Tool Requests" },
                "parentKey": "truncateToolRequests"
            },
            {
                "key": "minTokens",
                "label": "Minimum saving per pass (tokens)",
                "type": "number",
                "default": 0,
                "min": 0,
                "max": 1000000,
                "step": 50,
                "description": "Each tool axis must save this many tokens, or it writes nothing; thinking is never gated.",
                "group": { "id": "global-limits", "title": "Global Limits" }
            },
            {
                "key": "safetyUnits",
                "label": "Recent units to protect",
                "type": "number",
                "default": 0,
                "min": 0,
                "max": 4096,
                "step": 1,
                "group": { "id": "global-limits", "title": "Global Limits" }
            },
            {
                "key": "maxUnits",
                "label": "Maximum units per pass",
                "type": "number",
                "default": 0,
                "min": 0,
                "max": 4096,
                "step": 1,
                "description": "Tool units one axis may withhold per pass; 0 is unbounded, not disabled.",
                "group": { "id": "global-limits", "title": "Global Limits" }
            }
        ]),
        "the row IS the plugin's own metadata beside the values in force - every label, bound and \
         hint transcribed from `context-trimmer.plugin.ts`"
    );

    // THE STALE SPELLINGS ARE GONE: the three pre-2026-11-13 keys this row carried before the
    // re-sync appear nowhere - not in `settings[]`, not in `values`.
    let settings: Vec<&str> = row["settings"]
        .as_array()
        .expect("a settings array")
        .iter()
        .map(|setting| setting["key"].as_str().expect("a key"))
        .collect();

    for stale in [
        "dropInvalidToolCallsOnceAnswered",
        "dropOldThoughts",
        "thoughtKeepUnits",
    ] {
        assert!(
            !settings.contains(&stale),
            "the pre-2026-11-13 spelling `{stale}` survives the re-sync"
        );
        assert!(
            row["values"].get(stale).is_none(),
            "the stale key `{stale}` still resolves a value"
        );
    }

    // The values map is the declared defaults, 17 keys, in declaration order.
    assert_eq!(
        row["values"],
        json!({
            "enabled": true,
            "trimInvalidTools": true,
            "invalidToolTurns": 2,
            "invalidOutcomes": "failed,rejected",
            "trimThoughts": true,
            "thoughtTurns": 2,
            "minThoughtChars": 0,
            "dropSupersededToolCalls": true,
            "supersededTurns": 2,
            "supersedeMatch": "name",
            "dropDuplicateCalls": false,
            "duplicateTurns": 2,
            "truncateToolRequests": false,
            "truncateTurns": 2,
            "minTokens": 0,
            "safetyUnits": 0,
            "maxUnits": 0
        })
    );

    server.stop().await;
}

#[tokio::test]
async fn q_filters_the_catalogue_and_limit_pages_it_like_every_other_collection() {
    let root = Root::new("list-query");
    let server = TestServer::start(&root).await;

    // The haystack is `"{name} {title} {description} {tags}"`, case-insensitively.
    assert_eq!(
        page_names(&list(&server, "q=compact").await.body),
        vec!["context-compaction"]
    );

    // A capitalised query still hits a lower-cased tag: the case-insensitivity proof.
    assert_eq!(
        page_names(&list(&server, "q=BACKGROUND").await.body),
        vec!["async-ping"]
    );

    // A description substring selects exactly one row, and `%20` reaches the space it encodes.
    assert_eq!(
        page_names(&list(&server, "q=scheduler%20heartbeat").await.body),
        vec!["async-ping"]
    );

    // Hooks are NOT part of the haystack: `turn.before` is declared by the compaction plugin, and a
    // filter that matched it would answer a row the TypeScript server withholds.
    let hooks = list(&server, "q=turn.before").await;

    assert_eq!(hooks.status, StatusCode::OK);
    assert_eq!(hooks.body["items"], json!([]));

    let none = list(&server, "q=nonexistent").await;

    assert_eq!(none.body["items"], json!([]));
    assert_eq!(none.body["limit"], 0, "`limit` is the EFFECTIVE page size");
    assert_eq!(none.body["next_cursor"], Value::Null);

    // `?q=` is absent, not an empty substring (`paramOf`).
    assert_eq!(
        page_names(&list(&server, "q=").await.body),
        CATALOGUE,
        "a blank filter never filters on the empty substring"
    );

    // A full page always advertises a next page, and the cursor addresses the rest. The catalogue
    // ships THREE built-ins (`CATALOGUE`), so `limit=1` walks three pages; only the page that
    // REACHES the total ends the collection, because this route hands `slice_page` a known total
    // (`api/plugins.rs:69-70`) exactly like `api.ts:2386`'s
    // `slicePage(filtered, cursor, limit, filtered.length)`.
    let first = list(&server, "limit=1").await;

    assert_eq!(first.body["items"].as_array().expect("items").len(), 1);
    assert_eq!(first.body["limit"], 1);

    let cursor = first.body["next_cursor"]
        .as_str()
        .expect("a full page carries a cursor")
        .to_owned();

    let second = list(&server, &format!("limit=1&cursor={cursor}")).await;

    assert_eq!(
        page_names(&second.body),
        vec!["context-compaction"],
        "the second page holds the middle row of the three-row catalogue"
    );

    let cursor = second.body["next_cursor"]
        .as_str()
        .expect("an exactly-full page that has NOT reached the known total still carries a cursor")
        .to_owned();

    // The token is OPAQUE, so the fixture states what it must be through the crate's OWN encoder:
    // two of three rows served, so the cursor addresses ordinal 2 of THIS epoch.
    let epoch = second
        .header(&EPOCH_HEADER)
        .expect("the page stamps the epoch its cursor was issued for");

    assert_eq!(
        cursor,
        typecrate_harness::paging::encode_cursor(&epoch, 2),
        "page two of a three-row catalogue advertises ordinal 2, not the end"
    );

    let third = list(&server, &format!("limit=1&cursor={cursor}")).await;

    assert_eq!(
        page_names(&third.body),
        vec!["context-trimmer"],
        "the cursor of page two addresses the third row of the catalogue"
    );
    assert!(third.body["next_cursor"].is_string());

    let cursor = third.body["next_cursor"]
        .as_str()
        .expect("the third full page carries the fourth-row cursor")
        .to_owned();
    let fourth = list(&server, &format!("limit=1&cursor={cursor}")).await;

    assert_eq!(
        page_names(&fourth.body),
        vec!["chat-preload"],
        "the fourth row is the deployment-host preload descriptor"
    );
    assert_eq!(fourth.body["next_cursor"], Value::Null);

    // A cursor PAST the end answers an empty page rather than an error, like every other route. The
    // token is OPAQUE, so the fixture issues it through the crate's own encoder rather than spelling
    // a base64url string by hand (`epoch` is the one already read above - the same page family).
    let beyond = typecrate_harness::paging::encode_cursor(&epoch, 9);
    let past = list(&server, &format!("limit=1&cursor={beyond}")).await;

    assert_eq!(past.status, StatusCode::OK);
    assert_eq!(past.body["items"], json!([]));
    assert_eq!(past.body["next_cursor"], Value::Null);

    // A limit outside 1..=Number.MAX_SAFE_INTEGER is a 400 naming the parameter. The retired
    // 100-item ceiling no longer refuses 101; the value just past the safe-integer sentinel does.
    for query in ["limit=0", "limit=9007199254740992", "limit=abc"] {
        let refused = list(&server, query).await;

        assert_eq!(
            refused.status,
            StatusCode::BAD_REQUEST,
            "`{query}` is refused"
        );
        assert_eq!(refused.message(), LIMIT_MESSAGE);
    }

    // A foreign cursor is the 400 the paging helper states, never a silent restart on page one.
    let foreign = list(&server, "cursor=bm90LW91cnM").await;

    assert_eq!(foreign.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        foreign.message(),
        "Query parameter \"cursor\" is stale or foreign; restart from the first page."
    );

    server.stop().await;
}

// ---------------------------------------------------------------------------
// 2 - the verbs each path declares
// ---------------------------------------------------------------------------

#[tokio::test]
async fn each_plugin_path_answers_the_contract_405_naming_the_verb_it_takes() {
    let root = Root::new("verbs");
    let server = TestServer::start(&root).await;

    // The collection is GET-only.
    let deleted = Reply::send(client().delete(server.url(&format!("{MOUNT}/plugins")))).await;

    assert_eq!(deleted.status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(deleted.message(), "Use GET for /v1/harness/plugins.");

    // The item path declares PATCH only: enable/disable is not an HTTP affordance (loading is
    // auto-scanned), and a detail GET is not either - the row arrives with the list.
    let read =
        Reply::send(client().get(server.url(&format!("{MOUNT}/plugins/context-compaction")))).await;

    assert_eq!(read.status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(
        read.message(),
        "Use PATCH for /v1/harness/plugins/context-compaction."
    );

    let created =
        Reply::send(client().post(server.url(&format!("{MOUNT}/plugins/async-ping")))).await;

    assert_eq!(created.status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(
        created.message(),
        "Use PATCH for /v1/harness/plugins/async-ping."
    );

    // The sentence quotes the CALLER's path with the path parameter PERCENT-DECODED, because that is
    // what `matchRoute` captured (`api.ts:4012` re-joins the matched segments).
    let encoded = Reply::send(client().put(server.url(&format!("{MOUNT}/plugins/a%20b")))).await;

    assert_eq!(encoded.status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(encoded.message(), "Use PATCH for /v1/harness/plugins/a b.");

    // A 405 never PARSES the body: a present-but-unparsable one still answers the verb sentence
    // rather than a JSON error.
    let with_body = Reply::send(
        client()
            .delete(server.url(&format!("{MOUNT}/plugins")))
            .header("content-type", "application/json")
            .body("[not json"),
    )
    .await;

    assert_eq!(with_body.status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(with_body.message(), "Use GET for /v1/harness/plugins.");

    // A path under the mount that the table does not name at all stays a 404, not a 405.
    let unknown = Reply::send(client().get(server.url(&format!("{MOUNT}/plugins/x/y")))).await;

    assert_eq!(unknown.status, StatusCode::NOT_FOUND);
    assert_eq!(
        unknown.message(),
        "Unknown API route: GET /v1/harness/plugins/x/y"
    );

    server.stop().await;
}

// ---------------------------------------------------------------------------
// 3 - the write
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_patched_context_limit_answers_the_row_bumps_the_counter_and_is_durable() {
    let root = Root::new("write");
    let server = TestServer::start(&root).await;

    let patched = patch_settings(
        &server,
        "context-compaction",
        json!({ "contextLimit": 200000 }),
    )
    .await;

    assert_eq!(patched.status, StatusCode::OK);

    // A patch returns the WHOLE row, not a receipt: the values it reports ARE the result of the
    // write, and an editor needs the reset targets beside them.
    assert_eq!(
        patched
            .body
            .as_object()
            .expect("an envelope object")
            .keys()
            .collect::<Vec<_>>(),
        vec!["plugin"]
    );
    assert_eq!(patched.body["plugin"]["name"], "context-compaction");
    assert_eq!(
        patched.body["plugin"]["values"],
        compaction_values(json!(200000))
    );

    // The DECLARED descriptor is unchanged by a write: the row still carries the reset target.
    assert_eq!(patched.body["plugin"]["settings"][0]["default"], 200000);
    assert_eq!(
        patched.body["plugin"]["settings"][0]["min"], 1000,
        "and the bounds the plugin published"
    );

    // One accepted write, one revision - on the header, and in the next page's body.
    assert_eq!(
        patched.header(&REVISION_HEADER).as_deref(),
        Some("1"),
        "`patchPlugin` passes the revision argument (`api.ts:2020-2022`)"
    );

    let reload = list(&server, "").await;

    assert_eq!(reload.body["revision"], 1);
    assert_eq!(
        reload.body["items"][1]["values"],
        compaction_values(json!(200000))
    );

    // The other plugin is untouched: settings are scoped by plugin id.
    assert_eq!(
        reload.body["items"][0]["values"],
        json!({ "intervalMs": 600000 })
    );

    // DURABLE BEFORE THE ANSWER, and only the override lands: the declared default (100000) is not
    // written, and no other plugin appears.
    assert_eq!(
        saved_overrides(&root),
        json!({ "context-compaction": { "contextLimit": 200000 } })
    );

    // A second accepted patch moves the counter again, and the two overrides coexist in CATALOGUE
    // order, not submission order.
    let second = patch_settings(&server, "async-ping", json!({ "intervalMs": 5000 })).await;

    assert_eq!(second.status, StatusCode::OK);
    assert_eq!(second.header(&REVISION_HEADER).as_deref(), Some("2"));
    assert_eq!(
        second.body["plugin"]["values"],
        json!({ "intervalMs": 5000 })
    );

    assert_eq!(
        saved_overrides(&root),
        json!({
            "async-ping": { "intervalMs": 5000 },
            "context-compaction": { "contextLimit": 200000 }
        })
    );

    let after = list(&server, "").await;

    assert_eq!(after.body["revision"], 2);
    assert_eq!(
        after.body["items"][0]["values"],
        json!({ "intervalMs": 5000 })
    );

    // A read NEVER advances the counter: ten reads after two writes still report 2.
    for _ in 0..10 {
        list(&server, "").await;
    }

    assert_eq!(list(&server, "").await.body["revision"], 2);

    server.stop().await;
}

#[tokio::test]
async fn submitted_values_are_normalized_to_the_declared_type() {
    let root = Root::new("normalize");
    let server = TestServer::start(&root).await;

    // A numeric STRING is what a query parameter or an HTML form legitimately carries; `values`
    // answers a NUMBER, so a client round-trips types.
    let text = patch_settings(
        &server,
        "context-compaction",
        json!({ "contextLimit": "150000" }),
    )
    .await;

    assert_eq!(text.status, StatusCode::OK);
    assert_eq!(
        text.body["plugin"]["values"],
        compaction_values(json!(150000)),
        "the stored value is exactly the declared type"
    );
    assert!(text.body["plugin"]["values"]["contextLimit"].is_i64());
    assert_eq!(
        saved_overrides(&root),
        json!({ "context-compaction": { "contextLimit": 150000 } }),
        "`state.json` holds the NUMBER, not the text"
    );

    // An integral value keeps INTEGER spelling, never `150000.0`.
    assert!(
        !root.state_text().contains("150000.0"),
        "a whole number prints as a whole number"
    );

    // A decimal stays a decimal, and `step` is deliberately NOT enforced: refusing 12345 because
    // `step: 1000` would make the API stricter than the runtime that lives with the value.
    let unstepped = patch_settings(
        &server,
        "context-compaction",
        json!({ "contextLimit": 12345 }),
    )
    .await;

    assert_eq!(
        unstepped.status,
        StatusCode::OK,
        "a value between the steps is accepted"
    );
    assert_eq!(
        unstepped.body["plugin"]["values"],
        compaction_values(json!(12345))
    );

    let decimal = patch_settings(
        &server,
        "context-compaction",
        json!({ "contextLimit": 1500.5 }),
    )
    .await;

    assert_eq!(decimal.status, StatusCode::OK);
    assert_eq!(
        decimal.body["plugin"]["values"],
        compaction_values(json!(1500.5))
    );

    // `min` is INCLUSIVE: the boundary itself is accepted.
    let boundary = patch_settings(
        &server,
        "context-compaction",
        json!({ "contextLimit": 1000 }),
    )
    .await;

    assert_eq!(boundary.status, StatusCode::OK);
    assert_eq!(
        boundary.body["plugin"]["values"],
        compaction_values(json!(1000))
    );

    // A padded numeric string is the same value: the runtime's own `asNumber` accepts it, so the
    // write edge normalizes it rather than refusing it.
    let padded = patch_settings(
        &server,
        "context-compaction",
        json!({ "contextLimit": "  2500  " }),
    )
    .await;

    assert_eq!(padded.status, StatusCode::OK);
    assert_eq!(
        padded.body["plugin"]["values"],
        compaction_values(json!(2500))
    );

    server.stop().await;
}

#[tokio::test]
async fn an_explicit_null_restores_the_declared_default_and_drops_the_override() {
    let root = Root::new("reset");
    let server = TestServer::start(&root).await;

    patch_settings(
        &server,
        "context-compaction",
        json!({ "contextLimit": 200000 }),
    )
    .await;

    let reset = patch_settings(
        &server,
        "context-compaction",
        json!({ "contextLimit": Value::Null }),
    )
    .await;

    assert_eq!(reset.status, StatusCode::OK);
    assert_eq!(
        reset.body["plugin"]["values"],
        compaction_values(json!(200000)),
        "the declared default applies again"
    );
    assert_eq!(reset.body["plugin"]["settings"][0]["default"], 200000);

    // A reset is a MUTATION, so the counter moved again (1 -> 2).
    assert_eq!(reset.header(&REVISION_HEADER).as_deref(), Some("2"));

    // The override map is GONE, not empty, so the document carries no `pluginSettings` member at all.
    assert_eq!(
        saved_overrides(&root),
        Value::Null,
        "an empty snapshot is omitted, so the document keeps its pre-plugin shape"
    );

    // The list agrees, and reports the reset as a second write.
    let page = list(&server, "").await;

    assert_eq!(page.body["revision"], 2);
    assert_eq!(
        page.body["items"][1]["values"],
        compaction_values(json!(200000))
    );

    // Resetting a key that was never set is still an accepted write - the operator asked for the
    // default and got it - and it stores nothing.
    let again = patch_settings(&server, "async-ping", json!({ "intervalMs": Value::Null })).await;

    assert_eq!(again.status, StatusCode::OK);
    assert_eq!(again.header(&REVISION_HEADER).as_deref(), Some("3"));
    assert_eq!(
        again.body["plugin"]["values"],
        json!({ "intervalMs": 600000 })
    );
    assert_eq!(saved_overrides(&root), Value::Null);

    server.stop().await;
}

// ---------------------------------------------------------------------------
// 4 - every refusal
// ---------------------------------------------------------------------------

#[tokio::test]
async fn an_unknown_plugin_is_a_404_naming_the_catalogue_this_build_ships() {
    let root = Root::new("refuse-unknown-plugin");
    let server = TestServer::start(&root).await;

    let refused = patch_settings(&server, "nope", json!({ "contextLimit": 5000 })).await;

    assert_eq!(refused.status, StatusCode::NOT_FOUND);
    assert_eq!(
        refused.message(),
        "Unknown plugin \"nope\". This build ships: async-ping, context-compaction, context-trimmer, chat-preload."
    );
    assert!(
        refused.header(&REVISION_HEADER).is_none(),
        "a refusal stamps no revision"
    );
    assert_eq!(
        list(&server, "").await.body["revision"],
        0,
        "a refusal moves no counter"
    );
    assert!(
        !root.state_file().exists(),
        "and a refusal writes no document"
    );

    // The id is taken from the path parameter verbatim: names are case-sensitive, so a near miss gets
    // the same sentence with its own spelling.
    let near_miss =
        patch_settings(&server, "Context-Compaction", json!({ "contextLimit": 5 })).await;

    assert_eq!(near_miss.status, StatusCode::NOT_FOUND);
    assert_eq!(
        near_miss.message(),
        "Unknown plugin \"Context-Compaction\". This build ships: async-ping, context-compaction, context-trimmer, chat-preload."
    );

    // A percent-encoded id arrives decoded, which is what the front-end's
    // `encodeURIComponent(pluginId)` depends on.
    let encoded = patch_body(
        &server,
        "a%20b",
        json!({ "settings": { "contextLimit": 5 } }),
    )
    .await;

    assert_eq!(encoded.status, StatusCode::NOT_FOUND);
    assert_eq!(
        encoded.message(),
        "Unknown plugin \"a b\". This build ships: async-ping, context-compaction, context-trimmer, chat-preload."
    );

    server.stop().await;
}

#[tokio::test]
async fn every_malformed_patch_says_exactly_what_was_wrong_and_changes_nothing() {
    let root = Root::new("refuse-patch");
    let server = TestServer::start(&root).await;

    // 1. An unknown KEY, naming the declared set of THAT plugin.
    let unknown_key =
        patch_settings(&server, "context-compaction", json!({ "context_limit": 5 })).await;

    assert_eq!(unknown_key.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        unknown_key.message(),
        "Unknown setting \"context_limit\" for plugin \"context-compaction\". Allowed settings: contextLimit, modelLimits, headroomRatio, enabled, \
         minTokens, safetyTurns, mode."
    );

    // `intervalMs` is real, but not for this plugin: settings are scoped by plugin id.
    let wrong_scope =
        patch_settings(&server, "context-compaction", json!({ "intervalMs": 1000 })).await;

    assert_eq!(wrong_scope.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        wrong_scope.message(),
        "Unknown setting \"intervalMs\" for plugin \"context-compaction\". Allowed settings: contextLimit, modelLimits, headroomRatio, enabled, \
         minTokens, safetyTurns, mode."
    );

    // 2. A value outside the declared bounds, quoting the bound and what arrived.
    let too_small = patch_settings(
        &server,
        "context-compaction",
        json!({ "contextLimit": 999 }),
    )
    .await;

    assert_eq!(too_small.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        too_small.message(),
        "\"contextLimit\" of plugin \"context-compaction\" must be at least 1000; 999 was \
         submitted."
    );

    // A numeric string out of range reports the COERCED number, like TS's template literal.
    let text_too_small = patch_settings(
        &server,
        "context-compaction",
        json!({ "contextLimit": "999" }),
    )
    .await;

    assert_eq!(text_too_small.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        text_too_small.message(),
        "\"contextLimit\" of plugin \"context-compaction\" must be at least 1000; 999 was \
         submitted."
    );

    // 3. A value that is not a number at all: a non-numeric string, a boolean (NO coercion), an
    //    array, an object, and a blank string (refused rather than `Number("") === 0`).
    for submitted in [
        json!("plenty"),
        json!(true),
        json!([]),
        json!({}),
        json!("   "),
    ] {
        let refused = patch_settings(
            &server,
            "context-compaction",
            json!({ "contextLimit": submitted }),
        )
        .await;

        assert_eq!(
            refused.status,
            StatusCode::BAD_REQUEST,
            "`{submitted}` is not a number"
        );
        assert_eq!(
            refused.message(),
            "\"contextLimit\" of plugin \"context-compaction\" must be a finite number (it is \
             declared \"number\")."
        );
    }

    // 4a. SEVERAL bad fields: the refusal names the first one in the CLIENT's key order, because
    // `serde_json`'s `preserve_order` keeps the submitted order and TypeScript reports
    // `Object.keys(patch)`'s first offender (`plugins.ts update`). An alphabetical map would name the
    // BOUNDS error here instead, which is a different sentence.
    let first_offender = patch_settings(
        &server,
        "context-compaction",
        json!({ "zzz": 1, "contextLimit": 999 }),
    )
    .await;

    assert_eq!(first_offender.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        first_offender.message(),
        "Unknown setting \"zzz\" for plugin \"context-compaction\". Allowed settings: contextLimit, modelLimits, headroomRatio, enabled, minTokens, safetyTurns, mode.",
        "the unknown key that arrived FIRST is the one named"
    );

    // 4b. One bad key inside an otherwise valid patch refuses the WHOLE patch. The bad key is an
    // INVENTED one: `enabled` can no longer play that role, because the reserved switch key is part
    // of the EFFECTIVE allowlist for EVERY plugin (`plugins.rs:1135-1138`, TS `plugins.ts:560`
    // `effectiveSettingsOf`) and `context-compaction` additionally DECLARES it
    // (`context-compaction.plugin.ts:419`) - `{settings:{contextLimit:5000, enabled:true}}` is
    // therefore a VALID patch and answers 200, which is the sentence the message below already
    // states by listing `enabled` among the allowed settings.
    let mixed = patch_settings(
        &server,
        "context-compaction",
        json!({ "contextLimit": 5000, "maxTokens": 1 }),
    )
    .await;

    assert_eq!(mixed.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        mixed.message(),
        "Unknown setting \"maxTokens\" for plugin \"context-compaction\". Allowed settings: contextLimit, modelLimits, headroomRatio, enabled, \
         minTokens, safetyTurns, mode."
    );
    assert_eq!(
        list(&server, "").await.body["items"][1]["values"],
        compaction_values(json!(200000)),
        "the VALID half of a rejected patch applied nothing"
    );

    // 5. An empty patch.
    let empty = patch_settings(&server, "context-compaction", json!({})).await;

    assert_eq!(empty.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        empty.message(),
        "A plugin settings patch must change at least one setting."
    );

    // 6. A missing `settings` block, which the ROUTE checks before the store is asked about the id -
    //    so even an unknown plugin gets this 400.
    let missing = patch_body(&server, "context-compaction", json!({})).await;

    assert_eq!(missing.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        missing.message(),
        "A plugin settings patch requires a \"settings\" object."
    );

    let missing_unknown = patch_body(&server, "nope", json!({})).await;

    assert_eq!(missing_unknown.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        missing_unknown.message(),
        "A plugin settings patch requires a \"settings\" object.",
        "the route's body check runs before the store's 404 (`api.ts:2003-2007`)"
    );

    // 7. A body field the contract does not name is refused, never ignored.
    let extra_field = patch_body(
        &server,
        "context-compaction",
        json!({ "settings": { "contextLimit": 5000 }, "enabled": false }),
    )
    .await;

    assert_eq!(extra_field.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        extra_field.message(),
        "Unknown field \"enabled\". Allowed fields: settings."
    );

    // 8. A non-object body is the contract's body refusal.
    let array_body = Reply::send(
        client()
            .patch(server.url(&format!("{MOUNT}/plugins/context-compaction")))
            .json(&json!(["settings"])),
    )
    .await;

    assert_eq!(array_body.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        array_body.message(),
        "The request body must be a JSON object."
    );

    // 9. Every refusal above left the store exactly as it was: no value, no counter, no document.
    let untouched = list(&server, "").await;

    assert_eq!(untouched.body["revision"], 0);
    assert_eq!(
        untouched.body["items"][0]["values"],
        json!({ "intervalMs": 600000 })
    );
    assert_eq!(
        untouched.body["items"][1]["values"],
        compaction_values(json!(200000))
    );
    assert!(
        !root.state_file().exists(),
        "a rejected patch never wrote the document"
    );

    server.stop().await;
}

#[tokio::test]
async fn a_non_object_settings_block_produces_the_sentence_its_spread_produces() {
    let root = Root::new("refuse-settings-shape");
    let server = TestServer::start(&root).await;

    // TypeScript hands the store `{ ...body.settings }`, so each non-object shape produces its OWN
    // refusal instead of one collapsed message: `null`, a number and a boolean all spread to an
    // EMPTY patch, while an array or a string spreads to index-keyed entries.
    for submitted in [Value::Null, json!(5), json!(false)] {
        let refused = patch_body(
            &server,
            "context-compaction",
            json!({ "settings": submitted }),
        )
        .await;

        assert_eq!(
            refused.status,
            StatusCode::BAD_REQUEST,
            "`{submitted}` is not a settings object"
        );
        assert_eq!(
            refused.message(),
            "A plugin settings patch must change at least one setting."
        );
    }

    for submitted in [json!(["contextLimit"]), json!("ab")] {
        let refused = patch_body(
            &server,
            "context-compaction",
            json!({ "settings": submitted }),
        )
        .await;

        assert_eq!(
            refused.status,
            StatusCode::BAD_REQUEST,
            "`{submitted}` is not a settings object"
        );
        assert_eq!(
            refused.message(),
            "Unknown setting \"0\" for plugin \"context-compaction\". Allowed settings: \
             contextLimit, modelLimits, headroomRatio, enabled, minTokens, safetyTurns, mode."
        );
    }

    // And an unknown plugin is still refused BEFORE any of that, because `requirePlugin` runs first.
    let unknown = patch_body(&server, "nope", json!({ "settings": [1] })).await;

    assert_eq!(unknown.status, StatusCode::NOT_FOUND);

    assert_eq!(list(&server, "").await.body["revision"], 0);

    server.stop().await;
}

// ---------------------------------------------------------------------------
// 5 - durability
// ---------------------------------------------------------------------------

#[tokio::test]
async fn plugin_settings_survive_a_restart_without_restarting_the_value() {
    let root = Root::new("restart");

    // BOOT ONE. A deployment that has never opened the Plugins pane keeps its exact previous
    // document: some OTHER durable write exists, and it carries no `pluginSettings` member.
    let first = TestServer::start(&root).await;

    let configured = Reply::send(
        client()
            .patch(first.url(&format!("{MOUNT}/config")))
            .json(&json!({ "settings": { "model": "restart/model" } })),
    )
    .await;

    assert_eq!(configured.status, StatusCode::OK);
    assert_eq!(saved_overrides(&root), Value::Null);
    assert_eq!(root.state()["sessions"], json!([]));

    let patched = patch_settings(
        &first,
        "context-compaction",
        json!({ "contextLimit": 200000 }),
    )
    .await;

    assert_eq!(patched.status, StatusCode::OK);
    assert_eq!(
        root.state()["pluginSettings"],
        json!({ "context-compaction": { "contextLimit": 200000 } }),
        "overrides only: the declared default is not written"
    );

    // The member sits BETWEEN `globalSettings` and `sessions`, which is the order TypeScript's
    // `databaseRecord` writes (`sessions.ts:2757-2767`) and what keeps a load -> save round trip
    // byte-stable for a document that already carries the field.
    let text = root.state_text();
    let global_at = text.find("\"globalSettings\"").expect("the pair is saved");
    let plugins_at = text
        .find("\"pluginSettings\"")
        .expect("the overrides are saved");
    let sessions_at = text
        .find("\"sessions\"")
        .expect("the session list is saved");

    assert!(
        global_at < plugins_at && plugins_at < sessions_at,
        "`pluginSettings` must land between `globalSettings` and `sessions`: {global_at} \
         {plugins_at} {sessions_at}"
    );

    first.stop().await;

    // BOOT TWO: the override is read back BEFORE the first request, and the counter restarts.
    runtime::evict_runtime(&root.path);
    let second = TestServer::start(&root).await;

    let page = list(&second, "").await;

    assert_eq!(
        page.body["revision"], 0,
        "the revision counter is epoch-local, so a restart does not inherit it"
    );
    assert_eq!(
        page.body["items"][1]["values"],
        compaction_values(json!(200000)),
        "while the VALUE does survive it"
    );

    // And the restored store is still the LIVE one: an edit after the restart moves the same map, and
    // the document follows it.
    let edited = patch_settings(
        &second,
        "context-compaction",
        json!({ "contextLimit": 150000 }),
    )
    .await;

    assert_eq!(edited.status, StatusCode::OK);
    assert_eq!(edited.header(&REVISION_HEADER).as_deref(), Some("1"));
    assert_eq!(
        root.state()["pluginSettings"],
        json!({ "context-compaction": { "contextLimit": 150000 } })
    );

    second.stop().await;

    // BOOT THREE: the NEWEST value, not the first one - the round trip is not one-way.
    runtime::evict_runtime(&root.path);
    let third = TestServer::start(&root).await;

    let restored = list(&third, "").await;

    assert_eq!(restored.body["revision"], 0);
    assert_eq!(
        restored.body["items"][1]["values"],
        compaction_values(json!(150000))
    );

    third.stop().await;
}

#[tokio::test]
async fn a_restored_document_drops_what_this_build_no_longer_declares() {
    let root = Root::new("restore-lenient");

    // Seed one REAL override, then hand-edit in a retired plugin, a retired key, and the OTHER
    // plugin's key. None of them may abort the boot; each is simply not restored.
    let first = TestServer::start(&root).await;
    let seeded = patch_settings(&first, "async-ping", json!({ "intervalMs": 9000 })).await;

    assert_eq!(seeded.status, StatusCode::OK);

    let mut document = root.state();

    first.stop().await;

    document["pluginSettings"] = json!({
        "retired-plugin": { "anything": 1 },
        "async-ping": { "intervalMs": 9000, "gone": "x" },
        "context-compaction": { "contextLimit": 4000, "intervalMs": 4000 }
    });
    root.write_state(&document);

    runtime::evict_runtime(&root.path);
    let second = TestServer::start(&root).await;

    let page = list(&second, "").await;

    assert_eq!(
        page.body["items"][0]["values"],
        json!({ "intervalMs": 9000 }),
        "the real override survives"
    );
    assert_eq!(
        page.body["items"][1]["values"],
        compaction_values(json!(4000)),
        "a key that belongs to the OTHER plugin is that plugin's own, when it is in range"
    );

    // The NEXT write holds only what this build declares: the retired plugin and the retired key are
    // gone rather than carried forward forever.
    let edited = patch_settings(&second, "async-ping", json!({ "intervalMs": 9500 })).await;

    assert_eq!(edited.status, StatusCode::OK);
    assert_eq!(
        root.state()["pluginSettings"],
        json!({
            "async-ping": { "intervalMs": 9500 },
            "context-compaction": { "contextLimit": 4000 }
        }),
        "catalogue order, declared keys only, no resurrection of a retired entry"
    );

    second.stop().await;
}

#[tokio::test]
async fn a_stored_value_outside_the_declared_bounds_is_dropped_not_fatal() {
    let root = Root::new("restore-out-of-range");

    // The LOADER validates shape; the STORE decides what is still usable. A document holding a value
    // below the plugin's `min` is therefore not corruption: the override is dropped and the declared
    // default applies.
    root.write_state(&json!({
        "version": 1,
        "savedAt": 1_700_000_000_000_u64,
        "registry": [],
        "pluginSettings": { "context-compaction": { "contextLimit": 1 } },
        "sessions": []
    }));

    runtime::evict_runtime(&root.path);
    let server = TestServer::start(&root).await;

    let page = list(&server, "").await;

    assert_eq!(page.status, StatusCode::OK);
    assert_eq!(
        page.body["items"][1]["values"],
        compaction_values(json!(200000)),
        "the dropped override falls back to the declared default"
    );
    assert_eq!(
        page.body["revision"], 0,
        "restoring is not a write, so the counter is untouched"
    );

    // And the store is still writable over it.
    let patched = patch_settings(
        &server,
        "context-compaction",
        json!({ "contextLimit": 3000 }),
    )
    .await;

    assert_eq!(patched.status, StatusCode::OK);
    assert_eq!(
        root.state()["pluginSettings"],
        json!({ "context-compaction": { "contextLimit": 3000 } })
    );

    server.stop().await;
}

#[tokio::test]
async fn a_document_whose_plugin_settings_shape_is_wrong_names_the_slot() {
    let root = Root::new("restore-corrupt");

    // A hand-edited document whose SHAPE is wrong is corruption, and a boot says so loudly - the
    // persistence rule for every other field of this document.
    root.write_state(&json!({
        "version": 1,
        "savedAt": 1_700_000_000_000_u64,
        "registry": [],
        "pluginSettings": { "async-ping": { "intervalMs": { "nested": 1 } } },
        "sessions": []
    }));

    runtime::evict_runtime(&root.path);

    let error = match runtime::runtime_for_with(&root.path, ServerConfig::default()) {
        Ok(_) => panic!("a malformed pluginSettings value must abort the boot"),
        Err(error) => error,
    };

    assert_eq!(
        error.status, 500,
        "corruption on disk is a loud failure, never a silently empty store"
    );
    assert!(
        error.message.contains(
            "The harness database pluginSettings.async-ping.intervalMs must be a number, a string, \
             or a boolean; plugin settings hold JSON scalars only."
        ),
        "the refusal names the exact slot: {}",
        error.message
    );

    // A plugin entry that is not an object is the same class of failure, one level up.
    root.write_state(&json!({
        "version": 1,
        "savedAt": 1_700_000_000_000_u64,
        "registry": [],
        "pluginSettings": { "async-ping": [1, 2] },
        "sessions": []
    }));
    runtime::evict_runtime(&root.path);

    let error = runtime::runtime_for_with(&root.path, ServerConfig::default())
        .err()
        .expect("a non-object plugin entry is corruption");

    assert!(
        error
            .message
            .contains("The harness database pluginSettings.async-ping must be an object."),
        "{}",
        error.message
    );

    // `pluginSettings` is OPTIONAL in both directions: the same document without the member boots,
    // and an EMPTY map normalizes to absent rather than to an error or a `{}` on disk.
    root.write_state(&json!({
        "version": 1,
        "savedAt": 1_700_000_000_000_u64,
        "registry": [],
        "pluginSettings": { "async-ping": {} },
        "sessions": []
    }));
    runtime::evict_runtime(&root.path);

    let booted = runtime::runtime_for_with(&root.path, ServerConfig::default())
        .expect("an empty pluginSettings entry is a first boot, not corruption");

    assert_eq!(booted.store.plugin_revision(), 0);
    assert_eq!(booted.store.plugin_snapshot(), Map::new());

    // The version is 2 because of the SHARD SPLIT (W13), not because of this member: `pluginSettings`
    // is additive inside the v2 header exactly as it was inside v1's - absent on every document
    // written before the plugin uplift, and a document that never carried it still boots.
    assert_eq!(
        typecrate_harness::persistence::HARNESS_DATABASE_VERSION,
        2,
        "the bump belongs to the v2 shard layout, not to `pluginSettings`"
    );

    runtime::evict_runtime(&root.path);
}

// ---------------------------------------------------------------------------
// 6 - the store surface the routes are built on
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_failed_durable_write_answers_500_and_keeps_the_applied_value() {
    let root = Root::new("write-failure");
    let server = TestServer::start(&root).await;

    // One accepted write, so the canonical file exists and the listener holds no lock on it.
    let accepted = patch_settings(
        &server,
        "context-compaction",
        json!({ "contextLimit": 200000 }),
    )
    .await;

    assert_eq!(accepted.status, StatusCode::OK);
    assert_eq!(accepted.header(&REVISION_HEADER).as_deref(), Some("1"));

    // Make the commit fail by taking the target away from the rename: on POSIX a rename ONTO a
    // directory is `EISDIR`, which is not a transient error, so the writer's retry budget is spent on
    // one attempt and the refusal is the persistence layer's own message.
    fs::remove_file(root.state_file()).expect("the committed document is there");
    fs::create_dir(root.state_file()).expect("the target becomes a directory");

    let refused = patch_settings(
        &server,
        "context-compaction",
        json!({ "contextLimit": 300000 }),
    )
    .await;

    assert_eq!(refused.status, StatusCode::INTERNAL_SERVER_ERROR);
    assert!(
        refused
            .message()
            .contains("Could not write the harness database"),
        "the 500 says which step failed: {}",
        refused.message()
    );

    // The value STAYS APPLIED, which is TypeScript's documented choice (`sessions.ts:1848-1851`):
    // every running session was handed the new number the moment it was applied, so rolling it back
    // would report a failure the process does not actually have.
    let page = list(&server, "").await;

    assert_eq!(
        page.body["items"][1]["values"],
        compaction_values(json!(300000)),
        "a failed write does not undo the live value"
    );
    assert_eq!(
        page.body["revision"], 2,
        "and the counter moved with the accepted patch, not with the commit"
    );

    // The OLD document on disk is untouched (the staging file is discarded), so nothing half-wrote.
    assert!(
        fs::read_dir(root.state_file()).is_ok(),
        "the rename target is still the directory that blocked it"
    );

    let _ = fs::remove_dir(root.state_file());
    server.stop().await;
}

#[tokio::test]
async fn the_store_projects_declared_defaults_until_an_override_lands() {
    let root = Root::new("store-projection");

    runtime::evict_runtime(&root.path);
    let booted = runtime::runtime_for_with(&root.path, ServerConfig::default())
        .expect("an empty root boots");

    // Nothing stored: every key answers its DECLARED default, and the snapshot is EMPTY, so the
    // writer omits the member entirely.
    assert_eq!(
        booted.store.plugin_values("context-compaction"),
        object(compaction_values(json!(200000)))
    );
    assert!(booted.store.plugin_snapshot().is_empty());
    assert_eq!(booted.store.plugin_revision(), 0);

    // An unknown plugin has no declared settings to resolve, so it answers an EMPTY map rather than
    // an error (`plugins.ts values`'s rule), and it has no row.
    assert!(booted.store.plugin_values("retired").is_empty());
    assert!(booted.store.plugin_row("retired").is_none());
    assert_eq!(
        booted
            .store
            .plugin_rows()
            .iter()
            .map(|row| row.name.clone())
            .collect::<Vec<_>>(),
        CATALOGUE
    );

    // A refused update mutates nothing and bumps nothing.
    let refused = booted
        .store
        .update_plugin_settings(
            "context-compaction",
            &object(json!({ "contextLimit": "nope" })),
        )
        .expect_err("a non-numeric value is refused");

    assert_eq!(refused.status, 400);
    assert_eq!(
        refused.message,
        "\"contextLimit\" of plugin \"context-compaction\" must be a finite number (it is declared \
         \"number\")."
    );
    assert_eq!(booted.store.plugin_revision(), 0);
    assert!(booted.store.plugin_snapshot().is_empty());

    // An accepted one moves the value, the counter, and the snapshot.
    booted
        .store
        .update_plugin_settings(
            "context-compaction",
            &object(json!({ "contextLimit": 4000 })),
        )
        .expect("4000 is inside the declared bounds");

    assert_eq!(booted.store.plugin_revision(), 1);
    assert_eq!(
        booted.store.plugin_snapshot(),
        object(json!({ "context-compaction": { "contextLimit": 4000 } }))
    );
    assert_eq!(
        booted.store.plugin_values("context-compaction"),
        object(compaction_values(json!(4000)))
    );

    // The row's own `values` and the store's projection cannot disagree: both are the same read.
    let row = booted
        .store
        .plugin_row("context-compaction")
        .expect("this build ships context-compaction");

    assert_eq!(row.values, object(compaction_values(json!(4000))));
    assert_eq!(
        row.settings[0].default,
        json!(200000),
        "the reset target stays"
    );

    runtime::evict_runtime(&root.path);
}

/// C1/R2: the two DTO members the port was missing, pinned against the contract's own shape.
///
/// `harness-server.swagger.yaml:5341-5408` (`PluginSetting`) declares `group` and `parentKey`
/// AFTER `description`, and `harness-api.ts:1071-1112` mirrors them;
/// `harness-server.swagger.yaml:5410-5445` (`PluginSummary`) declares `system_prompt` AFTER
/// `description`, mirrored at `harness-api.ts:1128-1141`. Both are OPTIONAL and follow the
/// contract's absent-not-null rule, and `parentKey` is one of the very few camelCase keys on this
/// contract — the display subtree keeps camelCase while every other multi-word key is snake_case.
///
/// C3 populated the catalogue, so the routed rows DO carry these members now -
/// `the_display_metadata_files_each_setting_row_under_its_section` pins the projection and
/// `a_session_plugin_read_answers_one_row_with_this_sessions_values` pins the emitted row order.
/// This test stays one level lower, on the DTO itself: the catalogue table and the contract struct
/// are two different things a client depends on, and the camelCase `parentKey` spelling is pinned
/// here whether or not a shipped row happens to use it.
#[test]
fn the_plugin_dto_carries_the_display_members_the_contract_declares() {
    use typecrate_harness::contract::{PluginSetting, PluginSettingGroup, PluginSettingType};

    // A grouped row, serialized: the contract's property ORDER, `parentKey` camelCase, and the
    // `group` sub-object with both required members.
    let grouped = PluginSetting {
        key: "trimInvalidToolsWindow".to_owned(),
        label: "Invalid-tool window".to_owned(),
        kind: PluginSettingType::Number,
        default: serde_json::json!(12),
        min: Some(serde_json::json!(1)),
        max: Some(serde_json::json!(64)),
        step: None,
        description: Some("How many recent calls to re-check.".to_owned()),
        group: Some(PluginSettingGroup {
            id: "invalid-tools".to_owned(),
            title: "Invalid Tools".to_owned(),
        }),
        parent_key: Some("trimInvalidTools".to_owned()),
    };

    let wire = serde_json::to_value(&grouped).expect("a descriptor serializes");

    assert_eq!(
        wire,
        json!({
            "key": "trimInvalidToolsWindow",
            "label": "Invalid-tool window",
            "type": "number",
            "default": 12,
            "min": 1,
            "max": 64,
            "description": "How many recent calls to re-check.",
            "group": { "id": "invalid-tools", "title": "Invalid Tools" },
            "parentKey": "trimInvalidTools",
        })
    );

    // The EMITTED order, not a sorted view: the contract lists the properties in this order and a
    // client that reads positionally (or snapshots the row) is pinned by it.
    let emitted: Vec<String> = wire
        .as_object()
        .expect("an object")
        .keys()
        .cloned()
        .collect();
    assert_eq!(
        emitted,
        vec![
            "key",
            "label",
            "type",
            "default",
            "min",
            "max",
            "description",
            "group",
            "parentKey",
        ]
    );

    // The camelCase spelling is what the wire says, so it is also what a client sends back:
    // `parent_key` in code, `parentKey` on the wire, and the pair round-trips.
    let parsed: PluginSetting =
        serde_json::from_value(wire.clone()).expect("the contract spelling deserializes");

    assert_eq!(parsed, grouped);
    assert_eq!(
        parsed.parent_key.as_deref(),
        Some("trimInvalidTools"),
        "`parentKey` binds to `parent_key`, not to a silently-dropped unknown field"
    );

    // ABSENT, never `null`: an ungrouped row sends neither key.
    let flat = PluginSetting {
        group: None,
        parent_key: None,
        ..grouped
    };
    let flat_wire = serde_json::to_value(&flat).expect("a descriptor serializes");

    assert!(flat_wire.get("group").is_none(), "no group, no key");
    assert!(
        flat_wire.get("parentKey").is_none(),
        "no parent, no key — never `parentKey: null`"
    );
    assert!(
        serde_json::from_value::<PluginSetting>(
            serde_json::json!({ "key": "k", "label": "L", "type": "boolean", "default": true })
        )
        .expect("the four required members are enough")
        .group
        .is_none(),
        "both members deserialize as optional"
    );

    // `system_prompt` sits between `description` and `version` in the row, and is absent when the
    // plugin never prompts.
    use typecrate_harness::contract::PluginSummary;

    let row = PluginSummary {
        name: "context-compaction".to_owned(),
        title: "Context Compaction".to_owned(),
        description: Some("Compacts a full window.".to_owned()),
        system_prompt: Some("[context compaction] Compact your knowledge now.".to_owned()),
        version: Some("1.0.0".to_owned()),
        tags: None,
        hooks: None,
        builtin: true,
        enabled: true,
        settings: vec![flat],
        values: Map::new(),
    };

    let row_wire = serde_json::to_value(&row).expect("a row serializes");
    let row_keys: Vec<String> = row_wire
        .as_object()
        .expect("an object")
        .keys()
        .cloned()
        .collect();

    assert_eq!(
        row_keys,
        vec![
            "name",
            "title",
            "description",
            "system_prompt",
            "version",
            "builtin",
            "enabled",
            "settings",
            "values",
        ]
    );
    assert_eq!(
        row_wire["system_prompt"],
        json!("[context compaction] Compact your knowledge now.")
    );
    assert_eq!(
        serde_json::from_value::<PluginSummary>(row_wire)
            .expect("the row deserializes")
            .system_prompt
            .as_deref(),
        Some("[context compaction] Compact your knowledge now."),
        "`system_prompt` is snake_case on the wire, like every other multi-word key"
    );

    let unprompted = PluginSummary {
        system_prompt: None,
        ..row
    };

    assert!(
        serde_json::to_value(&unprompted)
            .expect("a row serializes")
            .get("system_prompt")
            .is_none(),
        "a plugin that never prompts sends NO key, which keeps every other row's shape \
         byte-identical (`harness-api.ts:1128-1141`)"
    );
}

// ---------------------------------------------------------------------------
// 7 - the session scope: `{root}/sessions/{session_id}/plugins` and
//     `{root}/sessions/{session_id}/plugins/{plugin_id}`
//
// C3's reason for existing. R4 of the TypeScript contract gave each CONVERSATION its own plugin
// settings store (`sessions.ts:864-876` + `:3447`, seeded from the process store at creation and
// restored from the session record), and three routes to read and move it. The catalogue stays
// shared with the two global routes - rows, descriptors, defaults, validation sentences - so what
// these tests can legitimately pin is everything AROUND the shared part: which counter moves, which
// document member lands, which scope does NOT move, and the three session-flavoured refusals.
// ---------------------------------------------------------------------------

/// The smallest session body this build accepts: a card, and an endpoint it will never be asked to
/// reach. No test in this section runs a turn, so the base url is a dead loopback - a plugin settings
/// write has no idle gate (`api.ts:3189-3196`), and pinning that is the session-agent suite's job.
async fn create_session(server: &TestServer, title: &str) -> String {
    let created = Reply::send(
        client()
            .post(server.url(&format!("{MOUNT}/sessions")))
            .json(&json!({
                "title": title,
                "harness": "instruct",
                "settings": {
                    "base_url": "http://127.0.0.1:1/v1",
                    "api_key": "scope-test-key",
                    "model": "mock/one"
                }
            })),
    )
    .await;

    assert_eq!(
        created.status,
        StatusCode::CREATED,
        "`{title}` creates: {}",
        created.body
    );

    created.body["session"]["id"]
        .as_str()
        .expect("a created session reports its id")
        .to_owned()
}

/// `GET {root}/sessions/{id}/plugins`, with an optional query string.
async fn session_list(server: &TestServer, session: &str, query: &str) -> Reply {
    let suffix = if query.is_empty() {
        String::new()
    } else {
        format!("?{query}")
    };

    Reply::send(client().get(server.url(&format!("{MOUNT}/sessions/{session}/plugins{suffix}"))))
        .await
}

/// `GET {root}/sessions/{id}/plugins/{plugin}`.
async fn session_get(server: &TestServer, session: &str, plugin: &str) -> Reply {
    Reply::send(client().get(server.url(&format!("{MOUNT}/sessions/{session}/plugins/{plugin}"))))
        .await
}

/// `PATCH {root}/sessions/{id}/plugins/{plugin}` with the `{ settings }` envelope.
async fn session_patch(server: &TestServer, session: &str, plugin: &str, settings: Value) -> Reply {
    session_patch_body(server, session, plugin, json!({ "settings": settings })).await
}

/// `PATCH {root}/sessions/{id}/plugins/{plugin}` with a WHOLE body document, so a missing or extra
/// top-level field is reachable.
async fn session_patch_body(
    server: &TestServer,
    session: &str,
    plugin: &str,
    body: Value,
) -> Reply {
    Reply::send(
        client()
            .patch(server.url(&format!("{MOUNT}/sessions/{session}/plugins/{plugin}")))
            .json(&body),
    )
    .await
}

/// The EFFECTIVE map one row of this session's page reports. `plugin` is the catalogue index, which
/// is stable because the catalogue is this build's, in scan order.
async fn session_values(server: &TestServer, session: &str, plugin: usize) -> Value {
    session_list(server, session, "").await.body["items"][plugin]["values"].clone()
}

/// The `pluginSettings` slot one session record carries, read from DISK. `Value::Null` spells the
/// ABSENT case, which is the shape of a conversation that never edited anything.
fn session_slot(root: &Root, session: &str) -> Value {
    session_record(root, session)
        .and_then(|record| record.get("pluginSettings").cloned())
        .unwrap_or(Value::Null)
}

/// One session's durable record, out of the whole-document checkpoint (`persistence.rs`
/// `HARNESS_SESSIONS_DIR`/`state.json`: sessions are an ARRAY in `state.json`, not one file each).
fn session_record(root: &Root, session: &str) -> Option<Value> {
    root.state()["sessions"]
        .as_array()
        .unwrap_or(&Vec::new())
        .iter()
        .find(|entry| entry["id"].as_str() == Some(session))
        .cloned()
}

/// The durable record's member ORDER, which is how an ADDITIVE slot is reviewed: a reader must see
/// the new member between the two it landed between, not appended past `core`.
fn session_record_keys(root: &Root, session: &str) -> Vec<String> {
    session_record(root, session)
        .and_then(|record| {
            record
                .as_object()
                .map(|entry| entry.keys().cloned().collect())
        })
        .unwrap_or_default()
}

/// One row's `settings` entries reduced to the display projection: the key, and the two contract
/// members the pane reads. An absent member reads `null` HERE only - the absence itself is pinned by
/// the key-order assertion in the same test - so a 12-row table stays readable.
fn display_projection(row: &Value) -> Vec<Value> {
    row["settings"]
        .as_array()
        .expect("a settings array")
        .iter()
        .map(|entry| {
            json!({
                "key": entry["key"],
                "group": entry.get("group"),
                "parentKey": entry.get("parentKey"),
            })
        })
        .collect()
}

#[tokio::test]
async fn a_fresh_session_answers_the_template_rows_and_starts_its_own_counter_at_zero() {
    let root = Root::new("session-list");
    let server = TestServer::start(&root).await;
    let session = create_session(&server, "fresh").await;

    let page = session_list(&server, &session, "").await;

    assert_eq!(page.status, StatusCode::OK);

    // THE ONE HEADER DIFFERENCE between the two scopes: this page hands `json()` its revision argument
    // (`api.ts:3169`), so the figure rides the header AS WELL AS the body; the global list hands it two
    // arguments (`api.ts:1988-1991`) and stamps nothing. Both rules are pinned here because the
    // difference is the thing a pane uses to decide whether THIS conversation's rows are stale.
    assert_eq!(page.header(&REVISION_HEADER).as_deref(), Some("0"));

    // The same five page members as the global page (`pageMeta`, `api.ts:3157-3160`).
    let mut keys: Vec<&String> = page
        .body
        .as_object()
        .expect("a page object")
        .keys()
        .collect();
    keys.sort();
    assert_eq!(
        keys,
        vec!["items", "limit", "next_cursor", "observed_at", "revision"]
    );

    // Untouched: this session's counter is 0, and it is THIS session's counter - the template's
    // counter is a different number the moment they diverge (`api.ts:3116-3131`).
    assert_eq!(page.body["revision"], 0);
    assert_eq!(page.body["limit"], 4);
    assert_eq!(page.body["next_cursor"], Value::Null);
    assert!(page.body["observed_at"].is_u64());
    assert_eq!(page_names(&page.body), CATALOGUE);

    // THE ANTI-DRIFT PIN: an untouched conversation answers the template's rows byte for byte,
    // including `system_prompt` and the display metadata. The catalogue is not session state
    // (`api.ts:3128-3130`), so a session scope that grew its own second catalogue is a bug, and this
    // is the assertion that says so in one line.
    let template = list(&server, "").await;
    assert_eq!(
        page.body["items"], template.body["items"],
        "the session scope must not reshape a row"
    );
    assert_eq!(
        page.body["items"][1]["system_prompt"],
        COMPACTION_SYSTEM_PROMPT
    );
    assert_eq!(
        page.body["items"][1]["values"],
        compaction_values(json!(200_000)),
        "a fresh conversation is at the declared defaults"
    );

    // Filter and paging are the global route's rules, applied to this session's copy
    // (`api.ts:3141-3156`): the haystack and the effective-`limit` echo are shared helpers.
    let filtered = session_list(&server, &session, "q=trimmer").await;
    assert_eq!(
        page_names(&filtered.body),
        vec!["context-trimmer".to_owned()]
    );
    assert_eq!(filtered.body["limit"], 1);
    assert_eq!(filtered.body["next_cursor"], Value::Null);

    let first_two = session_list(&server, &session, "limit=2").await;
    assert_eq!(
        page_names(&first_two.body),
        vec!["async-ping".to_owned(), "context-compaction".to_owned()]
    );
    let cursor = first_two.body["next_cursor"]
        .as_str()
        .expect("a cursor past a short first page")
        .to_owned();
    let second_page = session_list(&server, &session, &format!("limit=2&cursor={cursor}")).await;
    assert_eq!(
        page_names(&second_page.body),
        vec!["context-trimmer".to_owned(), "chat-preload".to_owned()]
    );
    assert_eq!(second_page.body["next_cursor"], Value::Null);

    // The paging guard is the shared one, but it runs AFTER the session identity check, in both
    // directions (`api.ts:3134`): an unusable `limit` on a conversation that exists is still a 400,
    // and on one that does not it is still a 404.
    let bad_limit = session_list(&server, &session, "limit=o").await;
    assert_eq!(bad_limit.status, StatusCode::BAD_REQUEST);
    assert_eq!(bad_limit.message(), LIMIT_MESSAGE);

    let ghost_limit = session_list(&server, "ghost", "limit=o").await;
    assert_eq!(
        ghost_limit.status,
        StatusCode::NOT_FOUND,
        "identity outranks a malformed query parameter"
    );
    assert_eq!(ghost_limit.message(), "Unknown session \"ghost\".");

    server.stop().await;
}

#[tokio::test]
async fn a_session_patch_moves_that_session_and_no_other_scope() {
    let root = Root::new("session-scope");
    let server = TestServer::start(&root).await;
    let first = create_session(&server, "first").await;
    let second = create_session(&server, "second").await;

    let patched = session_patch(
        &server,
        &first,
        "context-compaction",
        json!({ "enabled": false, "contextLimit": 4000 }),
    )
    .await;

    assert_eq!(patched.status, StatusCode::OK);
    assert_eq!(
        patched.header(&REVISION_HEADER).as_deref(),
        Some("1"),
        "one bump per ACCEPTED patch, on THIS session's counter"
    );
    assert_eq!(patched.body["plugin"]["name"], "context-compaction");
    assert_eq!(
        patched.body["plugin"]["enabled"],
        json!(false),
        "the reserved `enabled` key is a row member, not only a value"
    );
    assert_eq!(
        patched.body["plugin"]["values"],
        json!({
            "contextLimit": 4000,
            "modelLimits": "{}",
            "headroomRatio": 0.15,
            "enabled": false,
            "minTokens": 200,
            "safetyTurns": 6,
            "mode": "summarize",
        }),
        "the answer is the WHOLE row with this session's values, as it is on the global route"
    );

    let mine = session_list(&server, &first, "").await;
    assert_eq!(mine.body["revision"], 1);
    assert_eq!(mine.header(&REVISION_HEADER).as_deref(), Some("1"));

    let sibling = session_list(&server, &second, "").await;
    assert_eq!(
        sibling.body["revision"], 0,
        "another conversation's counter is untouched by this write"
    );
    assert_eq!(sibling.header(&REVISION_HEADER).as_deref(), Some("0"));
    assert_eq!(
        sibling.body["items"][1]["values"],
        compaction_values(json!(200_000)),
        "and another conversation keeps the value it was created with"
    );

    // The template: untouched in value, in counter, and in the header rule that distinguishes it.
    let template = list(&server, "").await;
    assert_eq!(
        template.body["revision"], 0,
        "a session edit never moves the template's counter"
    );
    assert!(
        template.header(&REVISION_HEADER).is_none(),
        "and the global list still stamps no `X-Harness-Revision`"
    );
    assert_eq!(
        template.body["items"][1]["values"],
        compaction_values(json!(200_000))
    );
    assert_eq!(
        saved_overrides(&root),
        Value::Null,
        "the harness document gains no `pluginSettings` member from a session write"
    );

    // The sibling editing a different plugin has its own counter from zero, and moves nothing the
    // first conversation can see.
    let trimmed = session_patch(
        &server,
        &second,
        "context-trimmer",
        json!({ "dropDuplicateCalls": true }),
    )
    .await;
    assert_eq!(trimmed.status, StatusCode::OK);
    assert_eq!(
        trimmed.header(&REVISION_HEADER).as_deref(),
        Some("1"),
        "the sibling's counter starts at 0, so a shared process counter would say otherwise"
    );

    let first_trimmer = session_get(&server, &first, "context-trimmer").await;
    assert_eq!(
        first_trimmer.body["plugin"]["values"]["dropDuplicateCalls"],
        json!(false)
    );
    assert_eq!(
        first_trimmer.header(&REVISION_HEADER).as_deref(),
        Some("1"),
        "reading never moves the counter the route stamps"
    );

    let template_write = patch_body(&server, "context-compaction", json!({})).await;
    assert_eq!(
        template_write.status,
        StatusCode::BAD_REQUEST,
        "the global route is still there, and a session write did not change how it answers"
    );
    assert_eq!(
        template_write.message(),
        "A plugin settings patch requires a \"settings\" object.",
        "the template's own write path answers its own sentence for the same body"
    );

    // A plugin settings write does not touch the SESSION resource: `updateSessionPluginSettings`
    // (`sessions.ts:2702-2712`) updates the store and persists; it neither bumps `record.revision`
    // nor touches the conversation's status, because no structural registration moved.
    let read = Reply::send(client().get(server.url(&format!("{MOUNT}/sessions/{first}")))).await;
    assert_eq!(
        read.body["session"]["revision"], 1,
        "creation is the only write these tests moved the session resource with"
    );

    // Durable: each record carries its OWN delta.
    assert_eq!(
        session_slot(&root, &first),
        json!({ "context-compaction": { "contextLimit": 4000, "enabled": false } }),
        "the session record carries overrides only, exactly like the harness document does"
    );
    assert_eq!(
        session_slot(&root, &second),
        json!({ "context-trimmer": { "dropDuplicateCalls": true } }),
        "and one session's slot never picks up another's"
    );

    server.stop().await;
}

#[tokio::test]
async fn a_session_created_after_a_template_edit_is_born_with_the_edited_values() {
    let root = Root::new("session-seed");
    let server = TestServer::start(&root).await;

    // A conversation that exists BEFORE the template moves.
    let before = create_session(&server, "before-edit").await;

    let edited = patch_settings(
        &server,
        "context-compaction",
        json!({ "contextLimit": 150_000 }),
    )
    .await;
    assert_eq!(edited.status, StatusCode::OK);

    // ... and one created AFTER it.
    let after = create_session(&server, "after-edit").await;

    // R4's whole point, pinned in two lines: a template edit reaches the sessions created after it and
    // NOT the ones that already exist (`sessions.ts:2656-2660`).
    assert_eq!(
        session_values(&server, &before, 1).await,
        compaction_values(json!(200_000)),
        "an existing conversation is not retro-moved by a template edit"
    );

    let seeded = session_list(&server, &after, "").await;
    assert_eq!(
        seeded.body["items"][1]["values"],
        compaction_values(json!(150_000)),
        "a new conversation starts from the template's values at the moment it was created"
    );
    assert_eq!(
        seeded.body["revision"], 0,
        "the copy-down is not a PATCH, so the new counter starts at zero"
    );
    assert_eq!(seeded.header(&REVISION_HEADER).as_deref(), Some("0"));

    // The seeded copy becomes this conversation's OWN durable copy: one more key and the record
    // restates the seed beside it, which is what frees the session from the template from here on.
    let moved = session_patch(
        &server,
        &after,
        "context-compaction",
        json!({ "mode": "exclude" }),
    )
    .await;
    assert_eq!(moved.status, StatusCode::OK);
    assert_eq!(
        session_slot(&root, &after),
        json!({ "context-compaction": { "contextLimit": 150_000, "mode": "exclude" } }),
        "the seeded value is restated in the session's own record"
    );
    assert_eq!(
        session_slot(&root, &before),
        Value::Null,
        "a conversation that edited nothing carries no `pluginSettings` member at all"
    );

    // The template moves AGAIN, then the process restarts. Each conversation restores from its own
    // slot: the seeded one keeps 150000, the untouched one keeps the declared default, and only the
    // template itself reports 100000. This is the drift a shared store would produce, pinned shut.
    let again = patch_settings(
        &server,
        "context-compaction",
        json!({ "contextLimit": 100_000 }),
    )
    .await;
    assert_eq!(again.status, StatusCode::OK);

    server.stop().await;
    runtime::evict_runtime(&root.path);
    let restarted = TestServer::start(&root).await;

    let restored = session_list(&restarted, &after, "").await;
    assert_eq!(
        restored.body["items"][1]["values"],
        json!({
            "contextLimit": 150_000,
            "modelLimits": "{}",
            "headroomRatio": 0.15,
            "enabled": true,
            "minTokens": 200,
            "safetyTurns": 6,
            "mode": "exclude",
        }),
        "a restored conversation reads its own slot, not the template's newer value"
    );
    assert_eq!(
        restored.body["revision"], 0,
        "the per-session counter is epoch-local like the process one"
    );
    assert_eq!(restored.header(&REVISION_HEADER).as_deref(), Some("0"));
    assert_eq!(
        session_values(&restarted, &before, 1).await,
        compaction_values(json!(200_000))
    );

    let template = list(&restarted, "").await;
    assert_eq!(
        template.body["items"][1]["values"],
        compaction_values(json!(100_000))
    );
    assert_eq!(
        saved_overrides(&root),
        json!({ "context-compaction": { "contextLimit": 100_000 } }),
        "the two scopes stay two separate members of the same document"
    );

    restarted.stop().await;
}

#[tokio::test]
async fn a_session_plugin_read_answers_one_row_with_this_sessions_values() {
    let root = Root::new("session-member");
    let server = TestServer::start(&root).await;
    let session = create_session(&server, "member").await;

    let row = session_get(&server, &session, "context-compaction").await;

    assert_eq!(row.status, StatusCode::OK);
    assert_eq!(row.header(&REVISION_HEADER).as_deref(), Some("0"));

    // The envelope is the global route's `PluginDetailResponse` - one `plugin` member - so the pane
    // parses ONE shape for both scopes (`api.ts:3184`).
    assert_eq!(
        row.body
            .as_object()
            .expect("an envelope")
            .keys()
            .collect::<Vec<_>>(),
        vec!["plugin"]
    );
    assert_eq!(row.body["plugin"]["name"], "context-compaction");
    assert_eq!(
        row.body["plugin"]["values"],
        compaction_values(json!(200_000))
    );
    assert_eq!(
        row.body["plugin"]["system_prompt"],
        COMPACTION_SYSTEM_PROMPT
    );

    // The EMITTED row order, not a sorted view: `system_prompt` rides right after `description`
    // (`harness-api.ts:1128-1141`, YAML `PluginSummary`), which is the position the details pane opens
    // with. `serde_json` writes fields in declaration order, so this pins the bytes.
    assert_eq!(
        row.body["plugin"]
            .as_object()
            .expect("a row")
            .keys()
            .collect::<Vec<_>>(),
        vec![
            "name",
            "title",
            "description",
            "system_prompt",
            "version",
            "tags",
            "hooks",
            "builtin",
            "enabled",
            "settings",
            "values"
        ]
    );

    // The two members that only exist on a plugin that prompts: async-ping declares no
    // `systemPrompt`, so the key is ABSENT - never `null` - exactly like a plugin that declares no
    // description on any other row.
    let ping = session_get(&server, &session, "async-ping").await;
    assert!(
        ping.body["plugin"]
            .as_object()
            .unwrap()
            .get("system_prompt")
            .is_none()
    );

    // async-ping also shows the reserved switch's two homes: `enabled` is a REQUIRED row member read
    // from the store, while `values` is the DECLARED projection - so the write lands, the row flips,
    // and `values` still reports only the one key the plugin declares.
    let flipped = session_patch(&server, &session, "async-ping", json!({ "enabled": false })).await;
    assert_eq!(flipped.status, StatusCode::OK);
    assert_eq!(flipped.body["plugin"]["enabled"], json!(false));
    assert_eq!(
        flipped.body["plugin"]["values"],
        json!({ "intervalMs": 600_000 }),
        "`values` is declared-only (`plugins.ts` `valuesOf`), so the framework key is not in it"
    );
    assert_eq!(
        session_slot(&root, &session),
        json!({ "async-ping": { "enabled": false } }),
        "while the RAW override is stored, because the provider must see a switch no row reports"
    );

    let reread = session_get(&server, &session, "async-ping").await;
    assert_eq!(reread.body["plugin"]["enabled"], json!(false));
    assert_eq!(
        reread.body["plugin"]["values"],
        json!({ "intervalMs": 600_000 }),
        "and reading it back does not turn the override into a declared value"
    );

    // The template's own row is the process store's answer, and this write never reached it.
    let template = list(&server, "").await;
    assert_eq!(template.body["items"][0]["enabled"], json!(true));

    server.stop().await;
}

#[tokio::test]
async fn every_session_plugin_refusal_says_what_was_wrong_and_changes_nothing() {
    let root = Root::new("session-refusals");
    let server = TestServer::start(&root).await;
    let session = create_session(&server, "refusals").await;

    // Every sentence below is the one the equivalent GLOBAL route answers, verbatim, because the
    // session write reuses `settings_patch` and the store's own validator (`api.ts:3197-3231`);
    // nothing in the session scope rewords them, and that is what the pane's inline errors depend on.
    for (plugin, label, body, message) in [
        (
            "context-compaction",
            "no settings field",
            json!({}),
            "A plugin settings patch requires a \"settings\" object.",
        ),
        (
            "context-compaction",
            "settings null",
            json!({ "settings": null }),
            "A plugin settings patch must change at least one setting.",
        ),
        (
            "context-compaction",
            "settings empty",
            json!({ "settings": {} }),
            "A plugin settings patch must change at least one setting.",
        ),
        (
            "context-compaction",
            "settings a number",
            json!({ "settings": 5 }),
            "A plugin settings patch must change at least one setting.",
        ),
        (
            // A STRING spreads into its indices, which is what the global route's own spread test
            // pins (`a_non_object_settings_block_produces_the_sentence_its_spread_produces`) - the
            // session scope inherits it rather than inventing a guard.
            "context-compaction",
            "settings a string",
            json!({ "settings": "enabled=true" }),
            "Unknown setting \"0\" for plugin \"context-compaction\". Allowed settings: contextLimit, modelLimits, headroomRatio, enabled, minTokens, safetyTurns, mode.",
        ),
        (
            "context-compaction",
            "an extra body field",
            json!({ "enabled": true }),
            "Unknown field \"enabled\". Allowed fields: settings.",
        ),
        (
            "context-compaction",
            "an unknown key",
            json!({ "settings": { "nope": true } }),
            "Unknown setting \"nope\" for plugin \"context-compaction\". Allowed settings: contextLimit, modelLimits, headroomRatio, enabled, minTokens, safetyTurns, mode.",
        ),
        (
            // The allow-list APPENDS the framework's reserved key for a plugin that never declares it,
            // so `enabled` is nameable in the sentence the operator reads.
            "async-ping",
            "an unknown key on a plugin without an enabled setting",
            json!({ "settings": { "nope": true } }),
            "Unknown setting \"nope\" for plugin \"async-ping\". Allowed settings: intervalMs, enabled.",
        ),
        (
            "context-compaction",
            "a value below the declared floor",
            json!({ "settings": { "contextLimit": 3 } }),
            "\"contextLimit\" of plugin \"context-compaction\" must be at least 1000; 3 was submitted.",
        ),
        (
            "context-compaction",
            "a value of the wrong declared type",
            json!({ "settings": { "modelLimits": 123 } }),
            "\"modelLimits\" of plugin \"context-compaction\" must be a string (it is declared \"string\").",
        ),
        (
            "context-trimmer",
            "a trimmer key of the wrong declared type",
            json!({ "settings": { "invalidOutcomes": 123 } }),
            "\"invalidOutcomes\" of plugin \"context-trimmer\" must be a string (it is declared \"string\").",
        ),
    ] {
        let refused = session_patch_body(&server, &session, plugin, body).await;

        assert_eq!(refused.status, StatusCode::BAD_REQUEST, "{label}");
        assert_eq!(refused.message(), message, "{label}");
        assert!(refused.header(&REVISION_HEADER).is_none(), "{label}");
    }

    // Two 404s with DIFFERENT sentences, and the split is deliberate (`api.ts:3182` vs
    // `plugins.ts`'s store error): a GET for a plugin this build does not ship names the SESSION,
    // because the caller's question was about this conversation.
    let missing = session_get(&server, &session, "nope").await;
    assert_eq!(missing.status, StatusCode::NOT_FOUND);
    assert_eq!(
        missing.message(),
        format!("Unknown plugin \"nope\" in session \"{session}\".")
    );

    // A PATCH for one is answered by the CATALOGUE, because the store - not the conversation - is what
    // refuses, and it lists what it ships. `sessions.ts:2693-2696`: validation before mutation.
    let missing_write = session_patch(&server, &session, "nope", json!({ "enabled": true })).await;
    assert_eq!(missing_write.status, StatusCode::NOT_FOUND);
    assert_eq!(
        missing_write.message(),
        "Unknown plugin \"nope\". This build ships: async-ping, context-compaction, context-trimmer, chat-preload."
    );

    // An unknown SESSION is a 404 on both routes, and on both it is the FIRST thing checked - before
    // the plugin id, before the body, before a query parameter (`api.ts:3134` / `:3173` / `:3197`).
    for (label, reply) in [
        ("list", session_list(&server, "ghost", "").await),
        (
            "member",
            session_get(&server, "ghost", "context-compaction").await,
        ),
        (
            "write",
            session_patch(
                &server,
                "ghost",
                "context-compaction",
                json!({ "enabled": false }),
            )
            .await,
        ),
    ] {
        assert_eq!(reply.status, StatusCode::NOT_FOUND, "{label}");
        assert_eq!(reply.message(), "Unknown session \"ghost\".", "{label}");
    }

    // NOTHING MOVED: the store refuses before it mutates, so the counters, the rows, the session
    // record and the template are all exactly as they were.
    let page = session_list(&server, &session, "").await;
    assert_eq!(
        page.body["revision"], 0,
        "no refusal bumped the session counter"
    );
    assert_eq!(page.header(&REVISION_HEADER).as_deref(), Some("0"));
    assert_eq!(
        page.body["items"][1]["values"],
        compaction_values(json!(200_000))
    );
    assert_eq!(
        session_slot(&root, &session),
        Value::Null,
        "and no refusal wrote a document member"
    );

    let template = list(&server, "").await;
    assert_eq!(template.body["revision"], 0, "nor the template's");
    assert_eq!(saved_overrides(&root), Value::Null);

    server.stop().await;
}

#[tokio::test]
async fn a_session_plugin_write_is_durable_before_the_answer_and_survives_a_restart() {
    let root = Root::new("session-durable");
    let first = TestServer::start(&root).await;
    let session = create_session(&first, "durable").await;
    let untouched = create_session(&first, "untouched").await;

    let patched = session_patch(
        &first,
        &session,
        "context-compaction",
        json!({ "contextLimit": 4000 }),
    )
    .await;

    assert_eq!(patched.status, StatusCode::OK);

    // DURABLE BEFORE THE ANSWER, read from the BYTES rather than from a second request: a 200 here is a
    // receipt that the document carrying the value is already on disk (`sessions.ts:2702-2712`,
    // `persistOrThrow` before the return).
    assert_eq!(
        session_slot(&root, &session),
        json!({ "context-compaction": { "contextLimit": 4000 } })
    );
    assert!(
        root.state().get("pluginSettings").is_none(),
        "the slot is a member of the SESSION record; the harness-level slot stays absent"
    );
    assert_eq!(
        session_slot(&root, &untouched),
        Value::Null,
        "and a conversation that changed nothing keeps the record shape it had"
    );

    // The ADDITIVE slot's position in the record, pinned because a durable shape is reviewed by where
    // a new member lands: `pluginSettings` arrives after `threadSequence` and before `core`, which is
    // `persistence.rs`'s `HarnessSessionRecord` field order.
    assert_eq!(
        session_record_keys(&root, &session),
        vec![
            "id",
            "harness",
            "preset",
            "definition",
            "settings",
            "title",
            "status",
            "createdAt",
            "updatedAt",
            "turns",
            "queue",
            "threadSequence",
            "pluginSettings",
            "core"
        ]
    );

    first.stop().await;

    // BOOT TWO: the value is read back before the first request, and the counter restarts.
    runtime::evict_runtime(&root.path);
    let second = TestServer::start(&root).await;

    let page = session_list(&second, &session, "").await;
    assert_eq!(
        page.status,
        StatusCode::OK,
        "a restored conversation answers its own plugin scope"
    );
    assert_eq!(
        page.body["revision"], 0,
        "the per-session counter is epoch-local, so a restart does not inherit it"
    );
    assert_eq!(page.header(&REVISION_HEADER).as_deref(), Some("0"));
    assert_eq!(
        page.body["items"][1]["values"],
        compaction_values(json!(4000)),
        "while the VALUE does survive it"
    );

    let sibling = session_list(&second, &untouched, "").await;
    assert_eq!(
        sibling.status,
        StatusCode::OK,
        "both conversations come back"
    );
    assert_eq!(
        sibling.body["items"][1]["values"],
        compaction_values(json!(200_000))
    );

    // The restored store IS the live one: an edit after the restart moves the same map, the document
    // follows it, and the slot restates the whole delta - the restored half and the new half together.
    let edited = session_patch(
        &second,
        &session,
        "context-compaction",
        json!({ "mode": "exclude" }),
    )
    .await;
    assert_eq!(edited.status, StatusCode::OK);
    assert_eq!(edited.header(&REVISION_HEADER).as_deref(), Some("1"));
    assert_eq!(
        edited.body["plugin"]["values"],
        json!({
            "contextLimit": 4000,
            "modelLimits": "{}",
            "headroomRatio": 0.15,
            "enabled": true,
            "minTokens": 200,
            "safetyTurns": 6,
            "mode": "exclude",
        })
    );
    assert_eq!(
        session_slot(&root, &session),
        json!({ "context-compaction": { "contextLimit": 4000, "mode": "exclude" } }),
        "the record is rewritten whole, not patched against the template"
    );

    second.stop().await;
}

#[tokio::test]
async fn the_session_plugin_paths_answer_405_naming_the_verbs_they_take() {
    let root = Root::new("session-verbs");
    let server = TestServer::start(&root).await;
    let session = create_session(&server, "verbs").await;

    let list_path = format!("{MOUNT}/sessions/{session}/plugins");
    let member_path = format!("{list_path}/context-compaction");

    // The collection is GET-only, exactly like `{root}/plugins`: there is no POST-create for a plugin
    // (loading is auto-scanned) and no DELETE-reset.
    for (method, reply) in [
        (
            "POST",
            Reply::send(client().post(server.url(&list_path))).await,
        ),
        (
            "DELETE",
            Reply::send(client().delete(server.url(&list_path))).await,
        ),
    ] {
        assert_eq!(reply.status, StatusCode::METHOD_NOT_ALLOWED, "{method}");
        assert_eq!(
            reply.message(),
            format!("Use GET for {list_path}."),
            "{method}"
        );
    }

    // The member path declares GET and PATCH, so the 405 sentence names BOTH - the one shape the
    // router prints for a two-verb path (`tests/http_host.rs`'s verb-list rule).
    for (method, reply) in [
        (
            "POST",
            Reply::send(client().post(server.url(&member_path))).await,
        ),
        (
            "PUT",
            Reply::send(client().put(server.url(&member_path))).await,
        ),
        (
            "DELETE",
            Reply::send(client().delete(server.url(&member_path))).await,
        ),
    ] {
        assert_eq!(reply.status, StatusCode::METHOD_NOT_ALLOWED, "{method}");
        assert_eq!(
            reply.message(),
            format!("Use GET, PATCH for {member_path}."),
            "{method}"
        );
    }

    // A 405 never parses the body, so a verb that does not exist still answers the verb sentence even
    // with an unparsable one attached.
    let with_body = Reply::send(
        client()
            .delete(server.url(&member_path))
            .header("content-type", "application/json")
            .body("[not json"),
    )
    .await;
    assert_eq!(with_body.status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(
        with_body.message(),
        format!("Use GET, PATCH for {member_path}.")
    );

    // A path under the session that the table does not name at all stays a 404, not a 405.
    let unknown = Reply::send(client().get(server.url(&format!("{list_path}/x/y")))).await;
    assert_eq!(unknown.status, StatusCode::NOT_FOUND);
    assert_eq!(
        unknown.message(),
        format!("Unknown API route: GET {list_path}/x/y")
    );

    server.stop().await;
}

// ---------------------------------------------------------------------------
// 8 - the DISPLAY metadata a row projects (C1's DTO members, populated)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_display_metadata_files_each_setting_row_under_its_section() {
    let root = Root::new("display");
    let server = TestServer::start(&root).await;

    let page = list(&server, "").await;
    assert_eq!(page.status, StatusCode::OK);

    // THE TRIMMER: the only plugin in this catalogue that files its rows into sections. The table is
    // upstream's, in DECLARATION order (`context-trimmer.plugin.ts:502-760`), and since the
    // 2026-12-21 ROW RE-SYNC (W12c/T25) every parent key is upstream's VERBATIM - the catalogue now
    // ships the toggles upstream parents its rows under (`trimInvalidTools`, `trimThoughts`, ...), so
    // the remap the pre-resync table carried is retired. `enabled` declares no group on purpose.
    assert_eq!(
        display_projection(&page.body["items"][2]),
        vec![
            json!({ "key": "enabled", "group": null, "parentKey": null }),
            json!({
                "key": "trimInvalidTools",
                "group": { "id": "invalid-tools", "title": "Invalid Tools" },
                "parentKey": null,
            }),
            json!({
                "key": "invalidToolTurns",
                "group": { "id": "invalid-tools", "title": "Invalid Tools" },
                "parentKey": "trimInvalidTools",
            }),
            json!({
                "key": "invalidOutcomes",
                "group": { "id": "invalid-tools", "title": "Invalid Tools" },
                "parentKey": "trimInvalidTools",
            }),
            json!({
                "key": "trimThoughts",
                "group": { "id": "chain-of-thoughts", "title": "Chain of Thoughts" },
                "parentKey": null,
            }),
            json!({
                "key": "thoughtTurns",
                "group": { "id": "chain-of-thoughts", "title": "Chain of Thoughts" },
                "parentKey": "trimThoughts",
            }),
            json!({
                "key": "minThoughtChars",
                "group": { "id": "chain-of-thoughts", "title": "Chain of Thoughts" },
                "parentKey": "trimThoughts",
            }),
            json!({
                "key": "dropSupersededToolCalls",
                "group": { "id": "superseded-tools", "title": "Superseded Tools" },
                "parentKey": null,
            }),
            json!({
                "key": "supersededTurns",
                "group": { "id": "superseded-tools", "title": "Superseded Tools" },
                "parentKey": "dropSupersededToolCalls",
            }),
            json!({
                "key": "supersedeMatch",
                "group": { "id": "superseded-tools", "title": "Superseded Tools" },
                "parentKey": "dropSupersededToolCalls",
            }),
            json!({
                "key": "dropDuplicateCalls",
                "group": { "id": "duplicate-tools", "title": "Duplicate Tools" },
                "parentKey": null,
            }),
            json!({
                "key": "duplicateTurns",
                "group": { "id": "duplicate-tools", "title": "Duplicate Tools" },
                "parentKey": "dropDuplicateCalls",
            }),
            json!({
                "key": "truncateToolRequests",
                "group": { "id": "tool-requests", "title": "Tool Requests" },
                "parentKey": null,
            }),
            json!({
                "key": "truncateTurns",
                "group": { "id": "tool-requests", "title": "Tool Requests" },
                "parentKey": "truncateToolRequests",
            }),
            json!({
                "key": "minTokens",
                "group": { "id": "global-limits", "title": "Global Limits" },
                "parentKey": null,
            }),
            json!({
                "key": "safetyUnits",
                "group": { "id": "global-limits", "title": "Global Limits" },
                "parentKey": null,
            }),
            json!({
                "key": "maxUnits",
                "group": { "id": "global-limits", "title": "Global Limits" },
                "parentKey": null,
            }),
        ],
        "every section id and title is one `PLUGIN_SETTING_GROUPS` can print, and every parent is \
         upstream's own boolean toggle now that the catalogue ships it"
    );

    // The EMITTED key order of a grouped row: the two display members ride at the END, right after
    // `description`, in the contract's property order (`harness-api.ts:1096-1112`, YAML
    // `PluginSetting`). `invalidOutcomes` is the entry that carries BOTH, so it is the one that pins
    // the order; `min`/`max`/`step` presence is a different assertion (the row literals above).
    assert_eq!(
        page.body["items"][2]["settings"][3]
            .as_object()
            .expect("a grouped row")
            .keys()
            .collect::<Vec<_>>(),
        vec![
            "key",
            "label",
            "type",
            "default",
            "description",
            "group",
            "parentKey"
        ]
    );

    // THE COMPACTION rows carry NEITHER member - upstream declares no `group`/`parentKey` on this
    // plugin at all, which the parity source confirms (`context-compaction.plugin.ts` has no
    // `group:`/`parentKey:` anywhere in its settings array). Absent, not `null`: an entry with no
    // display hint sends the same keys it did before C3.
    let compaction_keys: Vec<Vec<&str>> = page.body["items"][1]["settings"]
        .as_array()
        .expect("rows")
        .iter()
        .map(|entry| {
            entry
                .as_object()
                .expect("an entry")
                .keys()
                .map(String::as_str)
                .collect()
        })
        .collect();
    for emitted in &compaction_keys {
        assert!(
            !emitted.contains(&"group") && !emitted.contains(&"parentKey"),
            "a compaction row is ungrouped: {emitted:?}"
        );
    }
    assert_eq!(
        display_projection(&page.body["items"][1]),
        vec![
            json!({ "key": "contextLimit", "group": null, "parentKey": null }),
            json!({ "key": "modelLimits", "group": null, "parentKey": null }),
            json!({ "key": "headroomRatio", "group": null, "parentKey": null }),
            json!({ "key": "enabled", "group": null, "parentKey": null }),
            json!({ "key": "minTokens", "group": null, "parentKey": null }),
            json!({ "key": "safetyTurns", "group": null, "parentKey": null }),
            json!({ "key": "mode", "group": null, "parentKey": null }),
        ],
        "seven declared rows, none filed under a section"
    );
    assert_eq!(
        display_projection(&page.body["items"][0]),
        vec![json!({ "key": "intervalMs", "group": null, "parentKey": null })]
    );

    // The session scope answers the SAME projection, because it is built from the same catalogue
    // (`api.ts:3128-3130`) - a session pane that filed rows into different sections would be a bug.
    let session = create_session(&server, "display").await;
    let scoped = session_list(&server, &session, "").await;
    assert_eq!(
        display_projection(&scoped.body["items"][2]),
        display_projection(&page.body["items"][2])
    );

    server.stop().await;
}

// ---------------------------------------------------------------------------
// The v2 fixture seam
// ---------------------------------------------------------------------------

/// Writes `document` as the v2 shard tree: `harness/index.json` plus one
/// `harness/sessions/<id>/session.json` per session (every `core.threads[]` row stripped of
/// `messages`) plus one `threads/<tid>.json` per transcript - the layout `write_harness_database`
/// commits (`src/persistence.rs`). The document's own `version` member is IGNORED and the shards
/// carry v2, which is what lets a hand-edited v1-era document feed the v2 reader.
fn write_fixture_document(directory: &Path, document: &Value) {
    let state = directory.join("harness");

    std::fs::create_dir_all(&state).expect("a fixture directory is creatable");

    let mut index = serde_json::Map::new();

    index.insert(
        "version".to_string(),
        serde_json::json!(persistence::HARNESS_DATABASE_VERSION),
    );
    index.insert(
        "savedAt".to_string(),
        document
            .get("savedAt")
            .cloned()
            .unwrap_or_else(|| serde_json::json!(0)),
    );

    for key in [
        "registry",
        "deleted",
        "globalSettings",
        "pluginSettings",
        "toolSettings",
    ] {
        if let Some(value) = document.get(key) {
            index.insert(key.to_string(), value.clone());
        }
    }

    let rows = document
        .get("sessions")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();

    index.insert(
        "sessions".to_string(),
        Value::Array(
            rows.iter()
                .enumerate()
                .map(|(position, row)| {
                    serde_json::json!({ "id": row.get("id").cloned().unwrap_or(Value::Null), "ordinal": position + 1 })
                })
                .collect(),
        ),
    );

    std::fs::write(
        state.join(persistence::HARNESS_INDEX_FILE),
        serde_json::to_string(&Value::Object(index)).expect("the index serializes"),
    )
    .expect("the fixture index is writable");

    for row in &rows {
        let id = row
            .get("id")
            .and_then(Value::as_str)
            .expect("the fixture names every session");
        let session_dir = state.join("sessions").join(id);

        std::fs::create_dir_all(&session_dir).expect("a session directory is creatable");

        // Split, exactly as `split_session_record` does on the typed record: the row keeps every
        // key but `messages`, and the transcript rides its own shard.
        let mut record = row.clone();
        let mut transcripts: Vec<(String, Value)> = Vec::new();

        if let Some(threads) = record
            .get_mut("core")
            .and_then(|core| core.get_mut("threads"))
            .and_then(Value::as_array_mut)
        {
            for row in threads.iter_mut() {
                let Some(object) = row.as_object() else {
                    continue;
                };

                let Some(thread_id) = object.get("id").and_then(Value::as_str).map(str::to_string)
                else {
                    continue;
                };

                if !persistence::thread_id_is_grammar_ok(&thread_id)
                    || !object.contains_key("messages")
                {
                    continue;
                }

                transcripts.push((thread_id, row["messages"].clone()));

                if let Some(object) = row.as_object_mut() {
                    object.remove("messages");
                }
            }
        }

        std::fs::write(
            session_dir.join(persistence::HARNESS_SESSION_FILE),
            serde_json::to_string(&record).expect("the session record serializes"),
        )
        .expect("the fixture session record is writable");

        for (thread_id, messages) in transcripts {
            let threads_dir = session_dir.join(persistence::HARNESS_THREAD_DIRECTORY);

            std::fs::create_dir_all(&threads_dir).expect("a threads directory is creatable");

            std::fs::write(
                threads_dir.join(format!("{thread_id}.json")),
                serde_json::to_string(&persistence::thread_shard_payload(
                    id, &thread_id, &messages,
                ))
                .expect("the shard serializes"),
            )
            .expect("the fixture thread shard is writable");
        }
    }
}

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
