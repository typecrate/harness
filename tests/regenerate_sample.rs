//! Real-HTTP tests for T27's three mounted routes and the two closed divergences: regenerate,
//! sample, sample/stream, the `body.messages` seed on session create, and the repeated-query-key
//! rule.
//!
//! TypeScript origin: `src/server/api.ts` `postThreadRegenerate` (`:5671-5976`),
//! `prepareSessionSample`/`postSessionSample`/`postSessionSampleStream` (`:6033-6262`),
//! `postSession`'s seed leg (`:3328-3453`) and `queryOf` (`:455-479`); the pure helpers of
//! `src/server/regenerate.ts` and `src/server/sample.ts`.
//!
//! Every assertion goes over a TCP socket to an `axum::serve` instance built by
//! `typecrate_harness::server::router`, against a REAL store and a REAL `AgentExecutor`, with the
//! provider replaced by a local OpenAI-compatible listener that speaks SSE - the http_sessions.rs
//! pattern. What this file pins:
//!
//! 1. regenerate: the SSE frame conversation (`: connected`, `delta`, `done` with the post-write
//!    revision and the answer), the in-place entry swap (identity preserved), the prefix-only
//!    provider request (system instruction + the literal prefix, no tools), the model override,
//!    and every validation refusal (400/404/422/409) with the reference's sentences;
//! 2. sample: the one-document answer with NO revision header, the no-write invariant (transcript
//!    and turn ledger untouched), the projected-history-plus-appended request, the validation
//!    refusals, and the model override;
//! 3. sample/stream: the same assembly as `SampleStreamFrame` SSE;
//! 4. session create: the seeded transcript (valid, empty, backfilled ids) and the 400 refusals
//!    that create NOTHING;
//! 5. the repeated query key: `URLSearchParams.get` keeps the FIRST (`api.ts:455-479`).
//!
//! Fixtures live in `Temp/typecrate-harness/regenerate-sample/<pid>-<test>/` per the repo scratch
//! rule, and every test owns its own DATABASE ROOT.

use std::collections::VecDeque;
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderName, StatusCode};
use axum::response::Response;
use axum::routing::post;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use typecrate_harness::package_root;
use typecrate_harness::server;

// ---------------------------------------------------------------------------
// Fixtures (the http_sessions.rs pattern)
// ---------------------------------------------------------------------------

/// The gap between two polls of a mutating route's result.
const POLL_INTERVAL: Duration = Duration::from_millis(20);

/// Seconds one test will wait for a spawned turn to reach the status it asked for.
const WAIT_TIMEOUT: Duration = Duration::from_secs(25);

const REVISION_HEADER: HeaderName = HeaderName::from_static("x-harness-revision");

/// The credential the mock provider expects.
const MOCK_KEY: &str = "mock-provider-key";

/// A database root that starts empty and is removed on `Drop`.
struct Root {
    path: PathBuf,
}

impl Root {
    fn new(test: &str) -> Self {
        let path = package_root::normalize_lexically(&Path::new(env!("CARGO_MANIFEST_DIR")).join(
            format!(
                "../../../Temp/typecrate-harness/regenerate-sample/{pid}-{test}",
                pid = std::process::id()
            ),
        ));

        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path)
            .unwrap_or_else(|error| panic!("could not create `{}`: {error}", path.display()));

        Self { path }
    }
}

impl Drop for Root {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

/// One harness listener on an ephemeral loopback port, serving the LIBRARY router.
struct TestServer {
    base: String,
    shutdown: Option<oneshot::Sender<()>>,
    /// The serve task, kept only so the root's document has ONE writer while it lives.
    _task: JoinHandle<()>,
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
            _task: task,
        }
    }

    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.base)
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.shutdown.take();
    }
}

/// A client with pooling disabled, so a keep-alive socket from one test cannot be reused against a
/// port another test has taken over.
fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .pool_idle_timeout(Duration::ZERO)
        .pool_max_idle_per_host(0)
        .timeout(Duration::from_secs(120))
        .build()
        .expect("a plain HTTP client builds")
}

/// A JSON response reduced to the things the contract pins.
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
            .unwrap_or_else(|| panic!("an error envelope, got `{}`", self.body))
    }

    fn header(&self, name: &HeaderName) -> Option<String> {
        self.headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned)
    }

    fn revision(&self) -> u64 {
        self.header(&REVISION_HEADER)
            .unwrap_or_else(|| panic!("X-Harness-Revision on `{}`", self.body))
            .parse()
            .expect("a revision header is a number")
    }

    fn string_at(&self, pointer: &str) -> String {
        self.body
            .pointer(pointer)
            .and_then(Value::as_str)
            .unwrap_or_else(|| panic!("`{pointer}` is a string in `{}`", self.body))
            .to_owned()
    }

    fn json_at(&self, pointer: &str) -> Option<&Value> {
        self.body.pointer(pointer)
    }
}

// ---------------------------------------------------------------------------
// The scripted provider (the http_sessions.rs pattern)
// ---------------------------------------------------------------------------

/// One scripted provider answer: a 200 SSE body, any other status, or a 200 body held back.
enum Answer {
    Stream(String),
    Status(u16, String),
    Delayed(u64, String),
}

/// The provider: a queue of answers, and every request body it saw.
struct Provider {
    answers: Mutex<VecDeque<Answer>>,
    seen: Mutex<Vec<Value>>,
}

impl Provider {
    /// Pops the next answer; the LAST entry repeats.
    fn next(&self) -> (u16, String, u64) {
        let mut queue = self.answers.lock().expect("the answer lock is uncontended");

        match if queue.len() > 1 {
            queue.pop_front().expect("a non-empty queue")
        } else {
            queue
                .front()
                .map(|answer| match answer {
                    Answer::Stream(body) => Answer::Stream(body.clone()),
                    Answer::Status(status, body) => Answer::Status(*status, body.clone()),
                    Answer::Delayed(delay, body) => Answer::Delayed(*delay, body.clone()),
                })
                .unwrap_or_else(|| Answer::Status(500, "the script is empty".to_owned()))
        } {
            Answer::Stream(body) => (200, body, 0),
            Answer::Status(status, body) => (status, body, 0),
            Answer::Delayed(delay, body) => (200, body, delay),
        }
    }

    fn requests(&self) -> Vec<Value> {
        self.seen
            .lock()
            .expect("the request lock is uncontended")
            .clone()
    }
}

/// Records the request and replays the next answer.
async fn handle_provider(State(state): State<Arc<Provider>>, request: Request) -> Response {
    let body = axum::body::to_bytes(request.into_body(), 32 * 1024 * 1024)
        .await
        .unwrap_or_default();
    let parsed: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);

    {
        let mut seen = state.seen.lock().expect("the request lock is uncontended");
        seen.push(parsed);
    }

    let (status, body, delay) = state.next();

    if delay > 0 {
        tokio::time::sleep(Duration::from_millis(delay)).await;
    }

    Response::builder()
        .status(StatusCode::from_u16(status).expect("a scripted status is real"))
        .header(
            "content-type",
            if status == 200 {
                "text/event-stream"
            } else {
                "application/json"
            },
        )
        .body(axum::body::Body::from(body))
        .expect("a response made from a script")
}

/// Starts a provider and returns its `baseURL` plus its state.
async fn provider(answers: Vec<Answer>) -> (String, Arc<Provider>) {
    let state = Arc::new(Provider {
        answers: Mutex::new(VecDeque::from(answers)),
        seen: Mutex::new(Vec::new()),
    });
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("an ephemeral port is available");
    let address = listener.local_addr().expect("a bound address");
    let served = Arc::clone(&state);

    tokio::spawn(async move {
        let app = Router::new()
            .route("/chat/completions", post(handle_provider))
            .with_state(served);

        axum::serve(listener, app)
            .await
            .expect("the scripted listener serves");
    });

    (format!("http://{address}"), state)
}

/// One SSE frame.
fn frame(value: Value) -> String {
    format!(
        "data: {}\n\n",
        serde_json::to_string(&value).expect("a frame serializes")
    )
}

/// A whole stream: the frames, then the `[DONE]` sentinel, as the body text.
fn stream(frames: &[Value]) -> String {
    let mut body = frames
        .iter()
        .map(|frame_value| frame(frame_value.clone()))
        .collect::<String>();

    body.push_str("data: [DONE]\n\n");

    body
}

/// A text answer with its usage block.
fn answered(text: &str, usage: Value) -> Answer {
    Answer::Stream(answered_body(text, usage))
}

/// The same body, as text.
fn answered_body(text: &str, usage: Value) -> String {
    stream(&[
        json!({"choices": [{"delta": {"content": text}}]}),
        json!({"choices": [{"delta": {}, "finish_reason": "stop"}], "usage": usage}),
    ])
}

/// The usage block one scripted request reports.
fn usage(input: u64, output: u64) -> Value {
    json!({"prompt_tokens": input, "completion_tokens": output, "total_tokens": input + output})
}

/// The SAME block as the wire carries it: `HarnessUsage`'s own field spelling
/// (`contract.rs` - `input`/`output`/`total`, the transport's fold of the provider's figures).
fn wire_usage(input: u64, output: u64) -> Value {
    json!({"input": input, "output": output, "total": input + output})
}

// ---------------------------------------------------------------------------
// Route helpers
// ---------------------------------------------------------------------------

async fn get(server: &TestServer, path: &str) -> Reply {
    Reply::send(client().get(server.url(path))).await
}

async fn post_json(server: &TestServer, path: &str, body: Option<Value>) -> Reply {
    let request = client().post(server.url(path));

    Reply::send(match body {
        Some(body) => request.json(&body),
        None => request,
    })
    .await
}

/// A POST whose answer is an SSE conversation: the status, the headers, and the RAW body text (the
/// two streaming routes answer frames, not a JSON document).
async fn post_sse(server: &TestServer, path: &str, body: Value) -> (StatusCode, HeaderMap, String) {
    let response = client()
        .post(server.url(path))
        .json(&body)
        .send()
        .await
        .expect("the request completes");

    let status = response.status();
    let headers = response.headers().clone();
    let text = response.text().await.expect("the stream is readable");

    (status, headers, text)
}

/// Parses an SSE body into its frames: the leading `: connected` comment is dropped, every
/// `data: <json>` line becomes one value, and anything else fails the parse.
fn sse_frames(text: &str) -> Vec<Value> {
    let mut frames = Vec::new();

    for line in text.lines() {
        if line.is_empty() || line.starts_with(':') {
            continue;
        }

        let Some(payload) = line.strip_prefix("data: ") else {
            panic!("an SSE line is a comment or a data frame, got `{line}`");
        };

        frames.push(serde_json::from_str(payload).expect("a frame is JSON"));
    }

    frames
}

/// One session created against the mock provider, optionally SEEDED with a transcript
/// (`api.ts:3328-3453`'s `messages` leg).
async fn create_session_with_harness(
    server: &TestServer,
    base: &str,
    harness: &str,
    messages: Option<Value>,
) -> (String, Reply) {
    let mut body = json!({
        "harness": harness,
        "settings": {"base_url": base, "api_key": MOCK_KEY, "model": "mock/one"}
    });

    if let Some(messages) = messages {
        body["messages"] = messages;
    }

    let reply = post_json(server, "/v1/harness/sessions", Some(body)).await;

    assert_eq!(
        reply.status,
        StatusCode::CREATED,
        "the session is created: {}",
        reply.body
    );

    let id = reply.string_at("/session/id");

    (id, reply)
}

async fn create_session(
    server: &TestServer,
    base: &str,
    messages: Option<Value>,
) -> (String, Reply) {
    create_session_with_harness(server, base, "instruct", messages).await
}

/// Opens one host conversation on the named member and returns its id.
async fn open_thread(server: &TestServer, session: &str, agent: &str) -> String {
    let reply = post_json(
        server,
        &format!("/v1/harness/sessions/{session}/threads"),
        Some(json!({ "agent": agent })),
    )
    .await;

    assert_eq!(
        reply.status,
        StatusCode::CREATED,
        "a thread is created: {}",
        reply.body
    );

    reply.string_at("/thread/id")
}

/// Submits one task on one conversation.
async fn submit(server: &TestServer, session: &str, input: &str, thread: &str) -> Reply {
    post_json(
        server,
        &format!("/v1/harness/sessions/{session}/tasks"),
        Some(json!({ "input": input, "thread_id": thread })),
    )
    .await
}

/// One conversation's committed transcript, as the messages route reports it.
async fn transcript_items(server: &TestServer, session: &str, thread: &str) -> Vec<Value> {
    let reply = get(
        server,
        &format!("/v1/harness/sessions/{session}/threads/{thread}/transcript/messages?limit=100"),
    )
    .await;

    assert_eq!(reply.status, StatusCode::OK, "the transcript reads");

    reply
        .body
        .pointer("/items")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default()
}

/// Waits for one turn to leave `queued`/`running`.
async fn wait_for_turn(server: &TestServer, session: &str, turn_id: &str, status: &str) -> Reply {
    let attempts =
        u32::try_from(WAIT_TIMEOUT.as_millis() / POLL_INTERVAL.as_millis().max(1)).unwrap_or(1000);

    for _ in 0..attempts {
        let reply = get(
            server,
            &format!("/v1/harness/sessions/{session}/turns/{turn_id}"),
        )
        .await;

        if reply.body.pointer("/turn/status").and_then(Value::as_str) == Some(status) {
            return reply;
        }

        tokio::time::sleep(POLL_INTERVAL).await;
    }

    panic!("the turn never reached `{status}`");
}

// ---------------------------------------------------------------------------
// 1 - regenerate
// ---------------------------------------------------------------------------

/// The happy path: the SSE frame conversation, the in-place swap, the prefix-only request, and
/// the post-write revision (`api.ts:5671-5976`).
#[tokio::test]
async fn regenerate_streams_the_answer_and_replaces_the_entry_in_place() {
    let root = Root::new("regenerate-happy");
    let server = TestServer::start(&root).await;
    let (base, script) = provider(vec![answered("first answer", usage(3, 4))]).await;

    let (id, _) = create_session(&server, &base, None).await;
    let thread = open_thread(&server, &id, "instruct").await;

    let receipt = submit(&server, &id, "first", &thread).await;
    let turn = receipt.string_at("/turn_id");
    wait_for_turn(&server, &id, &turn, "done").await;

    let items = transcript_items(&server, &id, &thread).await;

    assert_eq!(items.len(), 2, "the turn committed user + assistant");

    let target_id = items[1]["messageId"].as_str().expect("an assistant id");

    assert_eq!(items[1]["role"], "assistant");
    assert_eq!(items[1]["content"], "first answer");

    // The regenerate: one more scripted answer, streamed as frames.
    let (status, headers, text) = post_sse(
        &server,
        &format!("/v1/harness/sessions/{id}/threads/{thread}/regenerate"),
        json!({ "message_id": target_id }),
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        headers
            .get("content-type")
            .and_then(|value| value.to_str().ok()),
        Some("text/event-stream; charset=utf-8"),
        "the frame contract's headers"
    );
    assert_eq!(
        headers
            .get("cache-control")
            .and_then(|value| value.to_str().ok()),
        Some("no-cache, no-transform")
    );
    assert!(
        text.starts_with(": connected\n\n"),
        "the leading comment frame"
    );

    let frames = sse_frames(&text);

    // The scripted answer is ONE delta, then the done frame.
    assert_eq!(
        frames,
        vec![
            json!({"type": "delta", "delta": "first answer"}),
            json!({
                "type": "done",
                "revision": frames[1]["revision"].as_u64().expect("a revision"),
                "message": {
                    "content": "first answer",
                    "model": "mock/one",
                    "usage": wire_usage(3, 4),
                }
            }),
        ],
        "the frame union: delta, then done with the answer and the post-write revision"
    );

    // The done frame's revision is the transcript counter AFTER the write.
    let metadata = get(
        &server,
        &format!("/v1/harness/sessions/{id}/threads/{thread}/transcript"),
    )
    .await;

    assert_eq!(
        frames[1]["revision"].as_u64(),
        Some(metadata.revision()),
        "done.revision names the counter the write landed at"
    );

    // THE SWAP: same address, same position, new text - an edit, not a delete + insert.
    let items = transcript_items(&server, &id, &thread).await;

    assert_eq!(items.len(), 2, "replace-only: the row count is unchanged");
    assert_eq!(
        items[1]["messageId"], target_id,
        "the identity is preserved"
    );
    assert_eq!(items[1]["content"], "first answer");

    // THE PREFIX-ONLY REQUEST: the system instruction plus the literal transcript prefix before
    // the target (the user entry), and NO tools (`tools: []`).
    let requests = script.requests();

    assert_eq!(requests.len(), 2, "the turn, then the preview");

    let preview = &requests[1];

    assert_eq!(preview["model"], "mock/one");

    let messages = preview["messages"].as_array().expect("messages");

    assert_eq!(messages.len(), 2, "system instruction + the prefix");
    assert_eq!(messages[0]["role"], "system");
    assert_eq!(messages[1]["role"], "user");
    assert_eq!(messages[1]["content"], "first");
    assert!(
        preview.get("tools").is_none(),
        "tools: [] disables the tool loop, so no tools ride the request"
    );
}

/// The model override rides the preview brain only (`api.ts:5840-5842`).
#[tokio::test]
async fn regenerate_model_override_stays_on_the_preview() {
    let root = Root::new("regenerate-model");
    let server = TestServer::start(&root).await;
    let (base, script) = provider(vec![answered("first answer", usage(1, 1))]).await;

    let (id, _) = create_session(&server, &base, None).await;
    let thread = open_thread(&server, &id, "instruct").await;

    let receipt = submit(&server, &id, "first", &thread).await;
    let turn = receipt.string_at("/turn_id");
    wait_for_turn(&server, &id, &turn, "done").await;

    let items = transcript_items(&server, &id, &thread).await;
    let target_id = items[1]["messageId"]
        .as_str()
        .expect("an assistant id")
        .to_owned();

    let (_status, _headers, _text) = post_sse(
        &server,
        &format!("/v1/harness/sessions/{id}/threads/{thread}/regenerate"),
        json!({ "message_id": target_id, "model": "override/model" }),
    )
    .await;

    let requests = script.requests();

    assert_eq!(requests[1]["model"], "override/model");

    // The conversation keeps its own model: a later sample of the SAME thread still runs `mock/one`
    // unless IT names an override.
    let reply = post_json(
        &server,
        &format!("/v1/harness/sessions/{id}/sample"),
        Some(json!({ "thread_id": thread, "messages": [] })),
    )
    .await;

    assert_eq!(reply.status, StatusCode::OK);

    let requests = script.requests();

    assert_eq!(
        requests[2]["model"], "mock/one",
        "the override never moved the conversation's own model"
    );
}

/// The validation leg, sentence for sentence (`api.ts:5674-5754`).
#[tokio::test]
async fn regenerate_refusals_quote_the_reference() {
    let root = Root::new("regenerate-refusals");
    let server = TestServer::start(&root).await;
    let (base, _script) = provider(vec![answered("first answer", usage(1, 1))]).await;

    let (id, _) = create_session(&server, &base, None).await;
    let thread = open_thread(&server, &id, "instruct").await;

    let receipt = submit(&server, &id, "first", &thread).await;
    let turn = receipt.string_at("/turn_id");
    wait_for_turn(&server, &id, &turn, "done").await;

    let items = transcript_items(&server, &id, &thread).await;
    let assistant_id = items[1]["messageId"]
        .as_str()
        .expect("an assistant id")
        .to_owned();
    let user_id = items[0]["messageId"]
        .as_str()
        .expect("a user id")
        .to_owned();

    let path = format!("/v1/harness/sessions/{id}/threads/{thread}/regenerate");

    // 400s: the body's own rules, before anything is addressed.
    for (body, message) in [
        (
            json!({ "message_id": "  " }),
            "A regenerate request requires a non-empty \"message_id\" string.",
        ),
        (
            json!({ "message_id": 7 }),
            "A regenerate request requires a non-empty \"message_id\" string.",
        ),
        (
            json!({ "message_id": assistant_id, "model": " " }),
            "\"model\" must be a non-empty string when present.",
        ),
        (
            json!({ "message_id": assistant_id, "nope": 1 }),
            "Unknown field \"nope\". Allowed fields: message_id, model.",
        ),
        (
            json!({}),
            "A regenerate request requires a non-empty \"message_id\" string.",
        ),
    ] {
        let reply = post_json(&server, &path, Some(body.clone())).await;

        assert_eq!(reply.status, StatusCode::BAD_REQUEST, "`{body}`");
        assert_eq!(reply.message(), message, "`{body}`");
    }

    // 404s: unknown session, unknown thread, unknown message.
    let missing_session = post_json(
        &server,
        "/v1/harness/sessions/nope/threads/x/regenerate",
        Some(json!({ "message_id": assistant_id })),
    )
    .await;

    assert_eq!(missing_session.status, StatusCode::NOT_FOUND);
    assert_eq!(missing_session.message(), "Unknown session \"nope\".");

    let missing_thread = post_json(
        &server,
        &format!("/v1/harness/sessions/{id}/threads/nope/regenerate"),
        Some(json!({ "message_id": assistant_id })),
    )
    .await;

    assert_eq!(missing_thread.status, StatusCode::NOT_FOUND);
    assert_eq!(
        missing_thread.message(),
        format!("Unknown thread \"nope\" in session \"{id}\".")
    );

    let missing_message = post_json(&server, &path, Some(json!({ "message_id": "msg-99" }))).await;

    assert_eq!(missing_message.status, StatusCode::NOT_FOUND);
    assert_eq!(
        missing_message.message(),
        format!("Unknown message \"msg-99\" in session \"{id}\".")
    );

    // 422s: a user entry is not an assistant entry.
    let not_assistant = post_json(&server, &path, Some(json!({ "message_id": user_id }))).await;

    assert_eq!(not_assistant.status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(
        not_assistant.message(),
        format!(
            "Message \"{user_id}\" is not an assistant message; only an assistant entry can be regenerated."
        )
    );

    // 422: a target with tool calls would break pairing. The transcript PUT accepts the document,
    // so the shape is addressable without a live tool run.
    let with_calls = put_transcript(
        &server,
        &id,
        &thread,
        json!([
            {"role": "user", "content": "first"},
            {
                "role": "assistant",
                "content": "",
                "messageId": "msg-2",
                "toolCalls": [{"id": "call-1", "name": "timeNow", "arguments": "{}"}]
            }
        ]),
    )
    .await;

    assert_eq!(with_calls.status, StatusCode::OK);

    let tool_target = post_json(&server, &path, Some(json!({ "message_id": "msg-2" }))).await;

    // The doc addresses its own entry, so the refusal names it.
    assert_eq!(
        tool_target.status,
        StatusCode::UNPROCESSABLE_ENTITY,
        "the tool-calling target is refused: {}",
        tool_target.body
    );
    assert_eq!(
        tool_target.message(),
        "Message \"msg-2\" has tool calls; regenerating it alone would break tool pairing."
    );
}

/// One `PUT` of a transcript document (the fixture the refusal tests need).
async fn put_transcript(
    server: &TestServer,
    session: &str,
    thread: &str,
    messages: Value,
) -> Reply {
    Reply::send(
        client()
            .put(server.url(&format!(
                "/v1/harness/sessions/{session}/threads/{thread}/transcript"
            )))
            .json(&json!({ "messages": messages })),
    )
    .await
}

/// 409: a running thread owns the transcript (`api.ts:5714-5719`).
#[tokio::test]
async fn regenerate_refuses_a_running_thread() {
    let root = Root::new("regenerate-running");
    let server = TestServer::start(&root).await;
    // The first answer is held back, so the turn is observably running while the regenerate lands.
    let (base, _script) = provider(vec![Answer::Delayed(
        1_500,
        answered_body("slow", usage(1, 1)),
    )])
    .await;

    let (id, _) = create_session(&server, &base, None).await;
    let thread = open_thread(&server, &id, "instruct").await;

    let receipt = submit(&server, &id, "first", &thread).await;
    let turn = receipt.string_at("/turn_id");
    wait_for_turn(&server, &id, &turn, "running").await;

    // The transcript's first entry exists as soon as the run claimed (the prompt is in the
    // conversation the moment the run starts), so address it directly.
    let items = transcript_items(&server, &id, &thread).await;
    let user_id = items
        .first()
        .and_then(|item| item["messageId"].as_str())
        .unwrap_or("msg-1")
        .to_owned();

    let reply = post_json(
        &server,
        &format!("/v1/harness/sessions/{id}/threads/{thread}/regenerate"),
        Some(json!({ "message_id": user_id })),
    )
    .await;

    assert_eq!(reply.status, StatusCode::CONFLICT, "the live gate refuses");
    assert_eq!(
        reply.message(),
        format!("Thread \"{thread}\" is running; stop it before regenerating a message.")
    );

    wait_for_turn(&server, &id, &turn, "done").await;
}

/// An empty answer is an ERROR frame, never a delete (`api.ts:5905-5917`).
#[tokio::test]
async fn regenerate_empty_answer_is_an_error_frame() {
    let root = Root::new("regenerate-empty");
    let server = TestServer::start(&root).await;
    // The turn answers; the preview's answer is the SECOND script entry, which is empty.
    let (base, _script) = provider(vec![
        answered("first answer", usage(1, 1)),
        answered("", usage(1, 1)),
    ])
    .await;

    let (id, _) = create_session(&server, &base, None).await;
    let thread = open_thread(&server, &id, "instruct").await;

    let receipt = submit(&server, &id, "first", &thread).await;
    let turn = receipt.string_at("/turn_id");
    wait_for_turn(&server, &id, &turn, "done").await;

    let items = transcript_items(&server, &id, &thread).await;
    let target_id = items[1]["messageId"]
        .as_str()
        .expect("an assistant id")
        .to_owned();

    // The preview now answers with nothing.
    let (status, _headers, text) = post_sse(
        &server,
        &format!("/v1/harness/sessions/{id}/threads/{thread}/regenerate"),
        json!({ "message_id": target_id }),
    )
    .await;

    assert_eq!(status, StatusCode::OK);

    let frames = sse_frames(&text);

    assert_eq!(
        frames,
        vec![json!({
            "type": "error",
            "error": {
                "message": "The model returned an empty answer; the transcript was not changed.",
                "code": "empty-answer",
            }
        })],
        "the empty answer is terminal, and the row stays"
    );

    let items = transcript_items(&server, &id, &thread).await;

    assert_eq!(
        items[1]["content"], "first answer",
        "the transcript was not changed"
    );
}

// ---------------------------------------------------------------------------
// 2 - sample
// ---------------------------------------------------------------------------

/// The JSON arm: one document, no revision, nothing written (`api.ts:6124-6165`).
#[tokio::test]
async fn sample_answers_the_history_plus_the_appended_entries() {
    let root = Root::new("sample-json");
    let server = TestServer::start(&root).await;
    let (base, script) = provider(vec![answered("first answer", usage(2, 3))]).await;

    let (id, _) = create_session(&server, &base, None).await;
    let thread = open_thread(&server, &id, "instruct").await;

    let receipt = submit(&server, &id, "first", &thread).await;
    let turn = receipt.string_at("/turn_id");
    wait_for_turn(&server, &id, &turn, "done").await;

    let before = transcript_items(&server, &id, &thread).await;

    let reply = post_json(
        &server,
        &format!("/v1/harness/sessions/{id}/sample"),
        Some(json!({
            "thread_id": thread,
            "messages": [{ "role": "user", "content": "second" }]
        })),
    )
    .await;

    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);

    assert_eq!(
        reply.header(&REVISION_HEADER),
        None,
        "a sample changes no counter, so no revision rides the answer"
    );

    assert_eq!(reply.string_at("/session_id"), id);
    assert_eq!(reply.string_at("/thread_id"), thread);
    assert_eq!(reply.string_at("/message/content"), "first answer");
    assert_eq!(reply.string_at("/message/model"), "mock/one");
    assert!(
        reply.json_at("/message/usage").is_some(),
        "the usage block rides when the provider reported it"
    );

    // THE REQUEST: the projected history (system instruction, user, assistant) plus the appended
    // entry, verbatim and last.
    let requests = script.requests();

    assert_eq!(requests.len(), 2, "the turn, then the sample");

    let messages = requests[1]["messages"].as_array().expect("messages");

    assert_eq!(messages.len(), 4);
    assert_eq!(messages[0]["role"], "system");
    assert_eq!(messages[1]["content"], "first");
    assert_eq!(messages[2]["role"], "assistant");
    assert_eq!(messages[2]["content"], "first answer");
    assert_eq!(messages[3]["role"], "user");
    assert_eq!(messages[3]["content"], "second");
    assert!(requests[1].get("tools").is_none(), "tools: []");

    // THE NO-WRITE INVARIANT: the transcript and the turn ledger are untouched.
    let after = transcript_items(&server, &id, &thread).await;

    assert_eq!(after, before, "the committed history did not move");

    let turns = get(&server, &format!("/v1/harness/sessions/{id}/turns")).await;

    assert_eq!(
        turns
            .body
            .pointer("/items")
            .and_then(Value::as_array)
            .map(Vec::len),
        Some(1),
        "no turn record was created"
    );
}

/// The sample body's refusals (`sample.ts:49-84`, `api.ts:6033-6074`).
#[tokio::test]
async fn sample_refusals_quote_the_reference() {
    let root = Root::new("sample-refusals");
    let server = TestServer::start(&root).await;
    let (base, _script) = provider(vec![answered("first answer", usage(1, 1))]).await;

    let (id, _) = create_session(&server, &base, None).await;
    let thread = open_thread(&server, &id, "instruct").await;

    let path = format!("/v1/harness/sessions/{id}/sample");

    for (body, message) in [
        (
            json!({ "thread_id": thread }),
            "A sample request requires a \"messages\" array.",
        ),
        (
            json!({ "thread_id": " ", "messages": [] }),
            "A sample request requires a non-empty \"thread_id\" string.",
        ),
        (
            json!({ "thread_id": thread, "messages": [] , "model": 7 }),
            "\"model\" must be a non-empty string when present.",
        ),
        (
            json!({ "thread_id": thread, "messages": [], "nope": 1 }),
            "Unknown field \"nope\". Allowed fields: thread_id, messages, model.",
        ),
        (
            json!({ "thread_id": thread, "messages": {"role": "user"} }),
            "A sample request requires a \"messages\" array.",
        ),
        (
            json!({ "thread_id": thread, "messages": ["user"] }),
            "\"messages[0]\" must be an object with \"role\" and \"content\".",
        ),
        (
            json!({ "thread_id": thread, "messages": [{ "role": "user", "content": "x", "zzz": 1 }] }),
            "Unknown field \"zzz\" in \"messages[0]\". Allowed fields: role, content.",
        ),
        (
            json!({ "thread_id": thread, "messages": [{ "role": "system", "content": "x" }] }),
            "\"messages[0].role\" must be \"user\" or \"assistant\".",
        ),
        (
            json!({ "thread_id": thread, "messages": [{ "role": "user", "content": 7 }] }),
            "\"messages[0].content\" must be a string.",
        ),
    ] {
        let reply = post_json(&server, &path, Some(body.clone())).await;

        assert_eq!(reply.status, StatusCode::BAD_REQUEST, "`{body}`");
        assert_eq!(reply.message(), message, "`{body}`");
    }

    // 404: the session is addressed before the body.
    let missing = post_json(
        &server,
        "/v1/harness/sessions/nope/sample",
        Some(json!({ "thread_id": thread, "messages": [] })),
    )
    .await;

    assert_eq!(missing.status, StatusCode::NOT_FOUND);
    assert_eq!(missing.message(), "Unknown session \"nope\".");

    // 404: an unknown conversation.
    let missing_thread = post_json(
        &server,
        &path,
        Some(json!({ "thread_id": "thread-99", "messages": [] })),
    )
    .await;

    assert_eq!(missing_thread.status, StatusCode::NOT_FOUND);
    assert_eq!(
        missing_thread.message(),
        format!("Unknown thread \"thread-99\" in session \"{id}\".")
    );
}

/// The model override rides the preview brain only (`api.ts:6040-6045`, `:6114`).
#[tokio::test]
async fn sample_model_override_stays_on_the_preview() {
    let root = Root::new("sample-model");
    let server = TestServer::start(&root).await;
    let (base, script) = provider(vec![answered("first answer", usage(1, 1))]).await;

    let (id, _) = create_session(&server, &base, None).await;
    let thread = open_thread(&server, &id, "instruct").await;

    let receipt = submit(&server, &id, "first", &thread).await;
    let turn = receipt.string_at("/turn_id");
    wait_for_turn(&server, &id, &turn, "done").await;

    let reply = post_json(
        &server,
        &format!("/v1/harness/sessions/{id}/sample"),
        Some(json!({ "thread_id": thread, "messages": [], "model": "sample/model" })),
    )
    .await;

    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(reply.string_at("/message/model"), "sample/model");

    let requests = script.requests();

    assert_eq!(requests[1]["model"], "sample/model");
}

/// An empty answer is a REFUSAL on the JSON arm (`api.ts:6149-6154`).
#[tokio::test]
async fn sample_empty_answer_is_a_422() {
    let root = Root::new("sample-empty");
    let server = TestServer::start(&root).await;
    let (base, _script) = provider(vec![answered("first answer", usage(1, 1))]).await;

    let (id, _) = create_session(&server, &base, None).await;
    let thread = open_thread(&server, &id, "instruct").await;

    let receipt = submit(&server, &id, "first", &thread).await;
    let turn = receipt.string_at("/turn_id");
    wait_for_turn(&server, &id, &turn, "done").await;

    // The script's last entry repeats, so push an empty answer to the front of the queue.
    let reply = post_json(
        &server,
        &format!("/v1/harness/sessions/{id}/sample"),
        Some(json!({ "thread_id": thread, "messages": [] })),
    )
    .await;

    assert_eq!(reply.status, StatusCode::OK);

    // The empty-answer shape needs its own provider; assert the SENTENCE against a scripted one.
    let (base2, _script2) = provider(vec![answered("", usage(1, 1))]).await;
    let (id2, _) = create_session(&server, &base2, None).await;
    let thread2 = open_thread(&server, &id2, "instruct").await;

    let receipt = submit(&server, &id2, "first", &thread2).await;
    let turn2 = receipt.string_at("/turn_id");
    wait_for_turn(&server, &id2, &turn2, "done").await;

    let empty = post_json(
        &server,
        &format!("/v1/harness/sessions/{id2}/sample"),
        Some(json!({ "thread_id": thread2, "messages": [] })),
    )
    .await;

    assert_eq!(empty.status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(empty.message(), "The model returned an empty answer.");
}

// ---------------------------------------------------------------------------
// 3 - sample/stream
// ---------------------------------------------------------------------------

/// The SSE arm: the same assembly as `SampleStreamFrame` frames (`api.ts:6173-6262`).
#[tokio::test]
async fn sample_stream_streams_the_same_answer() {
    let root = Root::new("sample-stream");
    let server = TestServer::start(&root).await;
    let (base, _script) = provider(vec![answered("first answer", usage(2, 3))]).await;

    let (id, _) = create_session(&server, &base, None).await;
    let thread = open_thread(&server, &id, "instruct").await;

    let receipt = submit(&server, &id, "first", &thread).await;
    let turn = receipt.string_at("/turn_id");
    wait_for_turn(&server, &id, &turn, "done").await;

    let (status, headers, text) = post_sse(
        &server,
        &format!("/v1/harness/sessions/{id}/sample/stream"),
        json!({ "thread_id": thread, "messages": [{ "role": "user", "content": "second" }] }),
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        headers
            .get("content-type")
            .and_then(|value| value.to_str().ok()),
        Some("text/event-stream; charset=utf-8")
    );
    assert!(text.starts_with(": connected\n\n"));

    let frames = sse_frames(&text);

    assert_eq!(
        frames,
        vec![
            json!({"type": "delta", "delta": "first answer"}),
            json!({
                "type": "done",
                "session_id": id,
                "thread_id": thread,
                "message": {
                    "content": "first answer",
                    "model": "mock/one",
                    "usage": wire_usage(2, 3),
                }
            }),
        ],
        "the frame union: delta, then the addresses and the answer - and NO revision"
    );
}

// ---------------------------------------------------------------------------
// 4 - the seeded transcript on session create (ISSUE 0005 (C))
// ---------------------------------------------------------------------------

/// A valid seed lands in the entry agent's default conversation, ids backfilled
/// (`api.ts:3337-3432`).
#[tokio::test]
async fn session_create_seeds_the_transcript() {
    let root = Root::new("seed-valid");
    let server = TestServer::start(&root).await;
    let (base, _script) = provider(vec![answered("unused", usage(1, 1))]).await;

    let (id, created) = create_session(
        &server,
        &base,
        Some(json!([
            { "role": "user", "content": "hello" },
            { "role": "assistant", "content": "hi" }
        ])),
    )
    .await;

    // The receipt's shape is unchanged by the seed (the session row), and the header quotes the
    // figure the store's own counter split moved - the same number a later read stamps.
    assert_eq!(created.string_at("/session/harness"), "instruct");

    let read_back = get(&server, &format!("/v1/harness/sessions/{id}")).await;

    assert_eq!(
        read_back.revision(),
        created.revision(),
        "the create's header and a later read state one figure"
    );

    // THE TARGET is the entry agent's default conversation (`agent:<entry>`) - internal plumbing
    // the roster does not list, addressed directly (`api.ts:3402-3406`: the row exists on every
    // session this route can create).
    let default = "agent:instruct".to_owned();

    let items = transcript_items(&server, &id, &default).await;

    assert_eq!(
        items,
        vec![
            json!({ "role": "user", "content": "hello", "messageId": "msg-1" }),
            json!({ "role": "assistant", "content": "hi", "messageId": "msg-2" }),
        ],
        "the seed is the transcript, ids backfilled in order"
    );
}

/// An empty seed is legal; a broken seed creates NOTHING (`api.ts:3337-3365`).
#[tokio::test]
async fn session_create_seed_refusals_create_nothing() {
    let root = Root::new("seed-refusals");
    let server = TestServer::start(&root).await;
    let (base, _script) = provider(vec![answered("unused", usage(1, 1))]).await;

    // An EMPTY array is a valid seed: "start this conversation with no transcript at all".
    let (id, _) = create_session(&server, &base, Some(json!([]))).await;

    let items = transcript_items(&server, &id, "agent:instruct").await;

    assert_eq!(items, Vec::<Value>::new(), "the seeded transcript is empty");

    // A broken seed is refused with a 400 and NOTHING is created: the session count is unchanged.
    let before = get(&server, "/v1/harness/sessions")
        .await
        .body
        .pointer("/items")
        .and_then(Value::as_array)
        .map(Vec::len);

    let reply = post_json(
        &server,
        "/v1/harness/sessions",
        Some(json!({
            "harness": "instruct",
            "settings": {"base_url": base, "api_key": MOCK_KEY, "model": "mock/one"},
            // The port's reader (`serde_json::from_value::<Vec<HarnessMessage>>`) refuses an
            // unknown ROLE; an unknown KEY is tolerated here exactly as every other hand-validated
            // route tolerates it (`docs/parity.md` "Body refusals that still quote the serialiser").
            "messages": [{ "role": "bogus", "content": "x" }]
        })),
    )
    .await;

    assert_eq!(reply.status, StatusCode::BAD_REQUEST, "{}", reply.body);

    let after = get(&server, "/v1/harness/sessions")
        .await
        .body
        .pointer("/items")
        .and_then(Value::as_array)
        .map(Vec::len);

    assert_eq!(after, before, "a refused seed creates no session");

    // A non-array seed is the same refusal.
    let reply = post_json(
        &server,
        "/v1/harness/sessions",
        Some(json!({
            "harness": "instruct",
            "settings": {"base_url": base, "api_key": MOCK_KEY, "model": "mock/one"},
            "messages": {"role": "user"}
        })),
    )
    .await;

    assert_eq!(reply.status, StatusCode::BAD_REQUEST);

    let after = get(&server, "/v1/harness/sessions")
        .await
        .body
        .pointer("/items")
        .and_then(Value::as_array)
        .map(Vec::len);

    assert_eq!(after, before, "a refused seed creates no session");
}

// ---------------------------------------------------------------------------
// 5 - the repeated query key keeps the FIRST
// ---------------------------------------------------------------------------

/// `URLSearchParams.get` keeps the FIRST occurrence (`api.ts:455-479`); the port kept the LAST
/// until T27. The status enum makes the rule observable: the FIRST value decides the verdict.
#[tokio::test]
async fn a_repeated_query_key_keeps_the_first_value() {
    let root = Root::new("query-first");
    let server = TestServer::start(&root).await;
    let (_base, _script) = provider(vec![answered("unused", usage(1, 1))]).await;

    // FIRST wins: `idle` is accepted even though the LAST value is not one of the enum.
    let first = get(&server, "/v1/harness/sessions?status=idle&status=bogus").await;

    assert_eq!(
        first.status,
        StatusCode::OK,
        "the FIRST value decides: `{}`",
        first.body
    );

    // The mirror: FIRST invalid means the refusal names the parameter, and the LAST valid value
    // does not rescue it (the old LAST-wins port answered 200 here).
    let second = get(&server, "/v1/harness/sessions?status=bogus&status=idle").await;

    assert_eq!(second.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        second.message(),
        "Query parameter \"status\" must be one of: idle, running, error."
    );
}

// ---------------------------------------------------------------------------
// 6 - chat-preload preview shaping (the same live policy as normal send)
// ---------------------------------------------------------------------------

async fn create_chat_thread(server: &TestServer, base: &str) -> (String, String) {
    let (session, _) = create_session_with_harness(server, base, "chat", None).await;
    let thread = open_thread(server, &session, "instruct").await;

    (session, thread)
}

async fn set_preload(server: &TestServer, session: &str, source: Value, enabled: Option<bool>) {
    let mut settings = json!({ "source_id": source });

    if let Some(enabled) = enabled {
        settings["enabled"] = json!(enabled);
    }

    let reply = Reply::send(
        client()
            .patch(server.url(&format!(
                "/v1/harness/sessions/{session}/plugins/chat-preload"
            )))
            .json(&json!({ "settings": settings })),
    )
    .await;

    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
}

fn source_transcript() -> Value {
    json!([
        {"role": "system", "content": "Source policy."},
        {
            "role": "user",
            "content": "Source question [Image 1]",
            "attachments": [{
                "id": "att-1",
                "kind": "image",
                "marker": "[Image 1]",
                "name": "one.png",
                "mime": "image/png",
                "size": 8,
                "data": "iVBORw0KGgo="
            }]
        },
        {
            "role": "assistant",
            "content": "Source answer",
            "reasoning": "private thinking",
            "toolCalls": [{"id": "call-1", "name": "read", "arguments": "{}"}]
        },
        {"role": "tool", "toolCallId": "call-1", "name": "read", "content": "tool result"},
        {"role": "assistant", "content": "   "},
        {"role": "user", "content": ""},
        {"role": "user", "content": "Source follow-up"}
    ])
}

/// The provider wire form of the visible source block. Tool-only rows, blank rows, assistant
/// tool calls and reasoning are absent; the user attachment remains a multimodal part.
fn visible_source_wire() -> Vec<Value> {
    vec![
        json!({"role": "system", "content": "Source policy."}),
        json!({
            "role": "user",
            "content": [
                {"type": "text", "text": "Source question "},
                {"type": "text", "text": "[Image 1]"},
                {"type": "image_url", "image_url": {"url": "data:image/png;base64,iVBORw0KGgo="}}
            ]
        }),
        json!({"role": "assistant", "content": "Source answer"}),
        json!({"role": "user", "content": "Source follow-up"}),
    ]
}

fn system_prefix(request: &Value) -> Vec<Value> {
    request["messages"]
        .as_array()
        .expect("provider messages")
        .iter()
        .take_while(|message| message["role"] == json!("system"))
        .cloned()
        .collect()
}

fn user_message(content: &str) -> Value {
    json!({"role": "user", "content": content})
}

fn assistant_message(content: &str) -> Value {
    json!({"role": "assistant", "content": content})
}

#[tokio::test]
async fn chat_preload_shapes_all_previews_once_without_committed_writes() {
    let root = Root::new("chat-preload-shaped-routes");
    let server = TestServer::start(&root).await;
    let (base, script) = provider(vec![
        answered("first answer", usage(1, 1)),
        answered("regenerated answer", usage(2, 2)),
        answered("sample answer", usage(2, 3)),
        answered("stream answer", usage(4, 5)),
    ])
    .await;

    let (source, source_thread) = create_chat_thread(&server, &base).await;
    let written = put_transcript(&server, &source, &source_thread, source_transcript()).await;

    assert_eq!(written.status, StatusCode::OK, "{}", written.body);
    let source_before = transcript_items(&server, &source, &source_thread).await;

    let (target, target_thread) = create_chat_thread(&server, &base).await;
    let receipt = submit(&server, &target, "first", &target_thread).await;
    let turn = receipt.string_at("/turn_id");

    wait_for_turn(&server, &target, &turn, "done").await;

    // `wait_for_turn` observes the terminal record before the pump's final frames. Wait for the
    // lane to drain before subscribing, so the next display frame can only belong to a preview.
    let runtime = typecrate_harness::runtime::cached_runtime_root(
        &typecrate_harness::runtime::RuntimeRoot::from_path(&root.path),
    )
    .expect("the live server runtime");
    let store = runtime.store.clone();
    let mut idle = false;

    for _ in 0..250 {
        idle = {
            let inner = store.lock();

            inner
                .session(&target)
                .and_then(|state| state.lanes.get(&target_thread))
                .is_none_or(|lane| !lane.pumping && lane.active_turn.is_none())
        };
        if idle {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(idle, "the normal turn's pump drained");

    let target_items = transcript_items(&server, &target, &target_thread).await;
    let target_id = target_items[1]["messageId"]
        .as_str()
        .expect("the regenerated assistant id")
        .to_owned();

    set_preload(&server, &target, json!(source.clone()), None).await;

    // Previews use the bare executor, not the ordinary recording pump. Subscribe after the normal
    // turn so any display frame from these three previews is unambiguously a regression.
    let display_frames = Arc::new(Mutex::new(Vec::<typecrate_harness::events::HubEvent>::new()));
    let sink = Arc::clone(&display_frames);
    let _subscription = store.hub().subscribe(Arc::new(
        move |event: &typecrate_harness::events::HubEvent| {
            if event.kind == "display.ops" {
                sink.lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .push(event.clone());
            }
        },
    ));

    let (status, _headers, text) = post_sse(
        &server,
        &format!("/v1/harness/sessions/{target}/threads/{target_thread}/regenerate"),
        json!({"message_id": target_id}),
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    let frames = sse_frames(&text);

    assert_eq!(
        frames[0],
        json!({"type": "delta", "delta": "regenerated answer"})
    );
    assert_eq!(frames[1]["type"], json!("done"));
    assert_eq!(frames[1]["message"]["content"], json!("regenerated answer"));

    let after_regenerate = transcript_items(&server, &target, &target_thread).await;
    let transcript_path =
        format!("/v1/harness/sessions/{target}/threads/{target_thread}/transcript");
    let revision_after_regenerate = get(&server, &transcript_path).await.revision();
    let session_revision = store.hub().revision("session", Some(&target));
    let transcript_revision = store.transcript_revision_of(&target, &target_thread);
    let turn_revision = store.hub().revision(
        "turn",
        Some(&typecrate_harness::store::turn_key(&target, &turn)),
    );

    let sample = post_json(
        &server,
        &format!("/v1/harness/sessions/{target}/sample"),
        Some(json!({
            "thread_id": target_thread,
            "messages": [{"role": "user", "content": "second"}]
        })),
    )
    .await;

    assert_eq!(sample.status, StatusCode::OK, "{}", sample.body);
    assert_eq!(
        sample.body,
        json!({
            "session_id": target,
            "thread_id": target_thread,
            "message": {
                "content": "sample answer",
                "model": "mock/one",
                "usage": wire_usage(2, 3)
            }
        })
    );

    let (status, _headers, text) = post_sse(
        &server,
        &format!("/v1/harness/sessions/{target}/sample/stream"),
        json!({
            "thread_id": target_thread,
            "messages": [{"role": "user", "content": "third"}]
        }),
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        sse_frames(&text),
        vec![
            json!({"type": "delta", "delta": "stream answer"}),
            json!({
                "type": "done",
                "session_id": target,
                "thread_id": target_thread,
                "message": {
                    "content": "stream answer",
                    "model": "mock/one",
                    "usage": wire_usage(4, 5)
                }
            })
        ]
    );

    let requests = script.requests();

    assert_eq!(
        requests.len(),
        4,
        "normal + regenerate + sample + sample/stream"
    );
    let system = system_prefix(&requests[0]);
    let source_block = visible_source_wire();
    let expected_regenerate = [
        system.clone(),
        source_block.clone(),
        vec![user_message("first")],
    ]
    .concat();
    let expected_sample = [
        system.clone(),
        source_block.clone(),
        vec![
            user_message("first"),
            assistant_message("regenerated answer"),
            user_message("second"),
        ],
    ]
    .concat();
    let expected_stream = [
        system,
        source_block,
        vec![
            user_message("first"),
            assistant_message("regenerated answer"),
            user_message("third"),
        ],
    ]
    .concat();

    assert_eq!(requests[1]["messages"], json!(expected_regenerate));
    assert_eq!(requests[2]["messages"], json!(expected_sample));
    assert_eq!(requests[3]["messages"], json!(expected_stream));

    for request in &requests[1..] {
        assert_eq!(request.get("tools"), None, "preview tools: []");
    }

    // Regenerate replaces exactly one persisted assistant entry. Both samples leave that document,
    // the source document, the turn ledger, and every watched revision untouched.
    assert_eq!(
        transcript_items(&server, &target, &target_thread).await,
        after_regenerate
    );
    assert_eq!(
        transcript_items(&server, &source, &source_thread).await,
        source_before
    );
    assert_eq!(
        get(&server, &transcript_path).await.revision(),
        revision_after_regenerate
    );
    assert_eq!(
        store.hub().revision("session", Some(&target)),
        session_revision
    );
    assert_eq!(
        store.transcript_revision_of(&target, &target_thread),
        transcript_revision
    );
    assert_eq!(
        store.hub().revision(
            "turn",
            Some(&typecrate_harness::store::turn_key(&target, &turn)),
        ),
        turn_revision
    );

    let turns = get(&server, &format!("/v1/harness/sessions/{target}/turns")).await;

    assert_eq!(turns.body["items"].as_array().expect("turn rows").len(), 1);
    assert!(
        display_frames
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_empty(),
        "previews publish no display.ops"
    );
}

#[tokio::test]
async fn disabled_preload_is_identity_and_missing_source_fails_clear() {
    let root = Root::new("chat-preload-disabled-routes");
    let server = TestServer::start(&root).await;
    let (base, script) = provider(vec![
        answered("first answer", usage(1, 1)),
        answered("regenerated answer", usage(1, 1)),
        answered("sample answer", usage(1, 1)),
        answered("stream answer", usage(1, 1)),
    ])
    .await;
    let (target, target_thread) = create_chat_thread(&server, &base).await;
    let receipt = submit(&server, &target, "first", &target_thread).await;
    let turn = receipt.string_at("/turn_id");

    wait_for_turn(&server, &target, &turn, "done").await;
    let items = transcript_items(&server, &target, &target_thread).await;
    let target_id = items[1]["messageId"]
        .as_str()
        .expect("the assistant id")
        .to_owned();

    // A missing source is deliberately silent while the framework gate is disabled.
    set_preload(&server, &target, json!("missing"), Some(false)).await;

    let (status, _headers, _text) = post_sse(
        &server,
        &format!("/v1/harness/sessions/{target}/threads/{target_thread}/regenerate"),
        json!({"message_id": target_id}),
    )
    .await;

    assert_eq!(status, StatusCode::OK);

    let sample = post_json(
        &server,
        &format!("/v1/harness/sessions/{target}/sample"),
        Some(json!({"thread_id": target_thread, "messages": [{"role": "user", "content": "second"}]})),
    )
    .await;

    assert_eq!(sample.status, StatusCode::OK, "{}", sample.body);

    let (status, _headers, _text) = post_sse(
        &server,
        &format!("/v1/harness/sessions/{target}/sample/stream"),
        json!({"thread_id": target_thread, "messages": [{"role": "user", "content": "third"}]}),
    )
    .await;

    assert_eq!(status, StatusCode::OK);

    let requests = script.requests();

    assert_eq!(requests.len(), 4);
    let system = system_prefix(&requests[0]);
    let expected_regenerate = [system.clone(), vec![user_message("first")]].concat();
    let expected_sample = [
        system.clone(),
        vec![
            user_message("first"),
            assistant_message("regenerated answer"),
            user_message("second"),
        ],
    ]
    .concat();
    let expected_stream = [
        system,
        vec![
            user_message("first"),
            assistant_message("regenerated answer"),
            user_message("third"),
        ],
    ]
    .concat();

    assert_eq!(requests[1]["messages"], json!(expected_regenerate));
    assert_eq!(requests[2]["messages"], json!(expected_sample));
    assert_eq!(requests[3]["messages"], json!(expected_stream));

    // Re-enabling the same missing source makes the supported chat policy fail clear. No preview
    // reaches the provider, and the already-regenerated transcript entry remains addressable.
    set_preload(&server, &target, json!("missing"), Some(true)).await;
    let reason = "[chat-preload] The selected preload source conversation \"missing\" no longer exists. Clear the preload source before sending.";
    let (status, _headers, text) = post_sse(
        &server,
        &format!("/v1/harness/sessions/{target}/threads/{target_thread}/regenerate"),
        json!({"message_id": target_id}),
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        sse_frames(&text),
        vec![json!({
            "type": "error",
            "error": {"message": reason, "code": "preload-unavailable"}
        })]
    );

    for path in [
        format!("/v1/harness/sessions/{target}/sample"),
        format!("/v1/harness/sessions/{target}/sample/stream"),
    ] {
        let reply = post_json(
            &server,
            &path,
            Some(json!({"thread_id": target_thread, "messages": []})),
        )
        .await;

        assert_eq!(
            reply.status,
            StatusCode::UNPROCESSABLE_ENTITY,
            "{}",
            reply.body
        );
        assert_eq!(reply.message(), reason);
    }

    assert_eq!(
        script.requests().len(),
        4,
        "the stopped previews made no provider request"
    );
}

#[tokio::test]
async fn unsupported_preload_stops_before_provider_for_all_preview_routes() {
    let root = Root::new("chat-preload-unsupported-routes");
    let server = TestServer::start(&root).await;
    let (base, script) = provider(vec![answered("first answer", usage(1, 1))]).await;
    let (source, source_thread) = create_chat_thread(&server, &base).await;
    let written = put_transcript(
        &server,
        &source,
        &source_thread,
        json!([{"role": "user", "content": "source"}]),
    )
    .await;

    assert_eq!(written.status, StatusCode::OK);

    let (target, _) = create_session(&server, &base, None).await;
    let target_thread = open_thread(&server, &target, "instruct").await;
    let receipt = submit(&server, &target, "first", &target_thread).await;
    let turn = receipt.string_at("/turn_id");

    wait_for_turn(&server, &target, &turn, "done").await;
    let before = transcript_items(&server, &target, &target_thread).await;
    let target_id = before[1]["messageId"]
        .as_str()
        .expect("the assistant id")
        .to_owned();

    set_preload(&server, &target, json!(source.clone()), None).await;
    let reason = format!(
        "[chat-preload] Preload source \"{source}\" is configured, but this conversation's preset does not support chat-preload: only the chat preset expands the source. Clear the preload source or start the conversation from the chat preset."
    );

    let (status, _headers, text) = post_sse(
        &server,
        &format!("/v1/harness/sessions/{target}/threads/{target_thread}/regenerate"),
        json!({"message_id": target_id}),
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        sse_frames(&text),
        vec![json!({
            "type": "error",
            "error": {"message": reason, "code": "preload-unavailable"}
        })]
    );

    for path in [
        format!("/v1/harness/sessions/{target}/sample"),
        format!("/v1/harness/sessions/{target}/sample/stream"),
    ] {
        let reply = post_json(
            &server,
            &path,
            Some(json!({"thread_id": target_thread, "messages": []})),
        )
        .await;

        assert_eq!(
            reply.status,
            StatusCode::UNPROCESSABLE_ENTITY,
            "{}",
            reply.body
        );
        assert_eq!(reply.message(), reason);
    }

    assert_eq!(
        script.requests().len(),
        1,
        "only the normal turn reached the provider"
    );
    assert_eq!(
        transcript_items(&server, &target, &target_thread).await,
        before
    );
}
