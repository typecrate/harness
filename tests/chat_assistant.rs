//! Regression tests for the standalone `/v1/chat-assistant` facade core (A11/R4/R6).
//!
//! The tests drive the public entry point with real axum requests and delegate to the real chat
//! runtime. A loopback OpenAI-compatible provider supplies deterministic model catalogues and SSE
//! answers; no second generation engine or session store is introduced by the fixture.

use std::collections::VecDeque;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode};
use axum::response::Response;
use axum::routing::{get, post};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

use typecrate_harness::api;
use typecrate_harness::chat_assistant::{
    self, CHAT_ASSISTANT_ROOT, ChatAssistantMount, ChatThreadRow,
};
use typecrate_harness::config::ServerConfig;
use typecrate_harness::events;
use typecrate_harness::package_root;
use typecrate_harness::runtime;
use typecrate_harness::server;

const MOCK_KEY: &str = "chat-facade-key";
const DEFAULT_MODEL: &str = "mock/chat";
const EXPOSE: &str = "X-Harness-Epoch, X-Harness-Revision";

// ---------------------------------------------------------------------------
// Scratch root and deterministic provider fixture
// ---------------------------------------------------------------------------

struct Root {
    path: PathBuf,
}

impl Root {
    fn new(test: &str) -> Self {
        let path = package_root::normalize_lexically(&Path::new(env!("CARGO_MANIFEST_DIR")).join(
            format!(
                "../../../Temp/a11/chat-assistant/{pid}-{test}",
                pid = std::process::id()
            ),
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).expect("the A11 scratch root is creatable");
        Self { path }
    }
}

impl Drop for Root {
    fn drop(&mut self) {
        runtime::evict_runtime(&self.path);
        let _ = fs::remove_dir_all(&self.path);
    }
}

enum Answer {
    Stream(String),
    Delayed(u64, String),
}

struct Provider {
    answers: Mutex<VecDeque<Answer>>,
    seen: Mutex<Vec<Value>>,
    fail_models: AtomicBool,
    cancelled: AtomicBool,
}

/// A delayed provider call is cancelled when its request future is dropped. The guard makes that
/// abort observable without relying on a second generation-engine instrumentation seam.
struct ProviderDelayGuard {
    provider: Arc<Provider>,
    finished: bool,
}

impl Drop for ProviderDelayGuard {
    fn drop(&mut self) {
        if !self.finished {
            self.provider.cancelled.store(true, Ordering::SeqCst);
        }
    }
}

impl Provider {
    fn next(&self) -> (u16, String, u64) {
        let mut queue = self.answers.lock().expect("provider answer lock");
        let answer = if queue.len() > 1 {
            queue.pop_front()
        } else {
            queue.front().map(|answer| match answer {
                Answer::Stream(body) => Answer::Stream(body.clone()),
                Answer::Delayed(delay, body) => Answer::Delayed(*delay, body.clone()),
            })
        };
        match answer {
            Some(Answer::Stream(body)) => (200, body, 0),
            Some(Answer::Delayed(delay, body)) => (200, body, delay),
            None => (500, "the provider script is empty".to_owned(), 0),
        }
    }

    fn requests(&self) -> Vec<Value> {
        self.seen.lock().expect("provider request lock").clone()
    }

    fn was_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }
}

async fn provider_request(State(provider): State<Arc<Provider>>, request: Request) -> Response {
    let path = request.uri().path().to_owned();
    if path == "/v1/models" {
        if provider.fail_models.load(Ordering::SeqCst) {
            return Response::builder()
                .status(StatusCode::INTERNAL_SERVER_ERROR)
                .header("content-type", "text/plain")
                .body(Body::from("provider exploded"))
                .expect("provider failure response");
        }
        return Response::builder()
            .header("content-type", "application/json")
            .body(Body::from(
                json!({"object":"list","data":[{"id":"alpha/one"},{"id":"beta/two"},{"id":"alpha/one"}]})
                    .to_string(),
            ))
            .expect("provider catalogue response");
    }

    let bytes = axum::body::to_bytes(request.into_body(), 32 * 1024 * 1024)
        .await
        .expect("provider request body");
    let parsed = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    provider
        .seen
        .lock()
        .expect("provider request lock")
        .push(parsed);
    let (status, body, delay) = provider.next();
    let mut delay_guard = (delay > 0).then(|| ProviderDelayGuard {
        provider: Arc::clone(&provider),
        finished: false,
    });
    if delay > 0 {
        tokio::time::sleep(Duration::from_millis(delay)).await;
    }
    if let Some(guard) = delay_guard.as_mut() {
        guard.finished = true;
    }
    Response::builder()
        .status(StatusCode::from_u16(status).expect("scripted status"))
        .header(
            "content-type",
            if status == 200 {
                "text/event-stream"
            } else {
                "application/json"
            },
        )
        .body(Body::from(body))
        .expect("provider answer response")
}

async fn start_provider(answers: Vec<Answer>) -> (String, Arc<Provider>, JoinHandle<()>) {
    let provider = Arc::new(Provider {
        answers: Mutex::new(VecDeque::from(answers)),
        seen: Mutex::new(Vec::new()),
        fail_models: AtomicBool::new(false),
        cancelled: AtomicBool::new(false),
    });
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("an ephemeral provider port");
    let address = listener.local_addr().expect("provider address");
    let task_provider = Arc::clone(&provider);
    let task = tokio::spawn(async move {
        let app = Router::new()
            .route("/v1/models", get(provider_request))
            .route("/v1/chat/completions", post(provider_request))
            .with_state(task_provider);
        axum::serve(listener, app)
            .await
            .expect("the provider listener serves");
    });
    (format!("http://{address}/v1"), provider, task)
}

fn frame(value: Value) -> String {
    format!(
        "data: {}\n\n",
        serde_json::to_string(&value).expect("frame JSON")
    )
}

fn stream(frames: &[Value]) -> String {
    let mut body = frames
        .iter()
        .map(|entry| frame(entry.clone()))
        .collect::<String>();
    body.push_str("data: [DONE]\n\n");
    body
}

fn usage(input: u64, output: u64) -> Value {
    json!({"prompt_tokens":input,"completion_tokens":output,"total_tokens":input+output})
}

fn wire_usage(input: u64, output: u64) -> Value {
    json!({"input":input,"output":output,"total":input+output})
}

fn answered(chunks: &[&str], input: u64, output: u64) -> Answer {
    let mut frames = chunks
        .iter()
        .map(|chunk| json!({"choices":[{"delta":{"content":chunk}}]}))
        .collect::<Vec<_>>();
    frames
        .push(json!({"choices":[{"delta":{},"finish_reason":"stop"}],"usage":usage(input,output)}));
    Answer::Stream(stream(&frames))
}

fn empty_answer(input: u64, output: u64) -> Answer {
    Answer::Stream(stream(&[json!({
        "choices":[{"delta":{},"finish_reason":"stop"}],
        "usage":usage(input,output)
    })]))
}

// ---------------------------------------------------------------------------
// Fixture and request helpers
// ---------------------------------------------------------------------------

struct Fixture {
    root: Root,
    mount: ChatAssistantMount,
    provider: Arc<Provider>,
    provider_base: String,
    _provider_task: JoinHandle<()>,
    // Keeping this listener alive makes the mount's port a real bound ephemeral port without
    // mounting A6's listener/route files in this core-only test.
    _mount_listener: TcpListener,
}

impl Fixture {
    async fn new(test: &str, answers: Vec<Answer>, configure: bool) -> Self {
        let root = Root::new(test);
        let (provider_base, provider, provider_task) = start_provider(answers).await;
        if configure {
            runtime::runtime_for_with(
                &root.path,
                ServerConfig {
                    base_url: provider_base.clone(),
                    api_key: MOCK_KEY.to_owned(),
                    model: DEFAULT_MODEL.to_owned(),
                    ..ServerConfig::default()
                },
            )
            .expect("the chat test runtime boots");
        }
        let mount_listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("an ephemeral facade port");
        let port = mount_listener.local_addr().expect("facade address").port();
        let mount = ChatAssistantMount::new(root.path.clone(), port);
        Self {
            root,
            mount,
            provider,
            provider_base,
            _provider_task: provider_task,
            _mount_listener: mount_listener,
        }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self._provider_task.abort();
    }
}

struct Reply {
    status: StatusCode,
    headers: HeaderMap,
    body: Value,
    text: String,
}

impl Reply {
    async fn read(response: Response) -> Self {
        let status = response.status();
        let headers = response.headers().clone();
        let bytes = response
            .into_body()
            .collect()
            .await
            .expect("response body")
            .to_bytes();
        let text = String::from_utf8(bytes.to_vec()).expect("response UTF-8");
        let body = if text.is_empty() {
            Value::Null
        } else {
            serde_json::from_str(&text).unwrap_or(Value::Null)
        };
        Self {
            status,
            headers,
            body,
            text,
        }
    }

    fn header(&self, name: &str) -> Option<String> {
        self.headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned)
    }
}

fn request(method: Method, uri: &str, body: Option<Vec<u8>>) -> Request {
    let mut builder = Request::builder().method(method).uri(uri);
    if body.is_some() {
        builder = builder.header("content-type", "application/json");
    }
    builder
        .body(body.map(Body::from).unwrap_or_else(Body::empty))
        .expect("request builder")
}

async fn facade(fixture: &Fixture, method: Method, uri: &str, body: Option<Value>) -> Reply {
    let body = body.map(|body| serde_json::to_vec(&body).expect("request JSON"));
    Reply::read(chat_assistant::handle_request(&fixture.mount, request(method, uri, body)).await)
        .await
}

async fn facade_raw(
    fixture: &Fixture,
    method: Method,
    uri: &str,
    body: Option<Vec<u8>>,
    headers: HeaderMap,
) -> Reply {
    let mut request = request(method, uri, body);
    *request.headers_mut() = headers;
    Reply::read(chat_assistant::handle_request(&fixture.mount, request).await).await
}

async fn harness(fixture: &Fixture, method: Method, uri: &str, body: Option<Value>) -> Reply {
    let body = body.map(|body| serde_json::to_vec(&body).expect("request JSON"));
    if runtime::cached_runtime(&fixture.root.path).is_none() {
        server::prepare_chat_runtime(&fixture.root.path).expect("chat runtime preparation");
    }
    Reply::read(api::handle_request(fixture.root.path.clone(), request(method, uri, body)).await)
        .await
}

async fn create_session(
    fixture: &Fixture,
    harness_name: &str,
    title: Option<&str>,
    messages: Option<Value>,
) -> (String, Reply) {
    let mut body = json!({
        "harness": harness_name,
        "settings": {"base_url":fixture.provider_base.clone(),"api_key":MOCK_KEY,"model":DEFAULT_MODEL}
    });
    if let Some(title) = title {
        body["title"] = json!(title);
    }
    if let Some(messages) = messages {
        body["messages"] = messages;
    }
    let reply = harness(fixture, Method::POST, "/v1/harness/sessions", Some(body)).await;
    assert_eq!(reply.status, StatusCode::CREATED, "{}", reply.body);
    let id = reply
        .body
        .pointer("/session/id")
        .and_then(Value::as_str)
        .expect("session id")
        .to_owned();
    (id, reply)
}

async fn open_thread(fixture: &Fixture, session: &str) -> String {
    let reply = harness(
        fixture,
        Method::POST,
        &format!("/v1/harness/sessions/{session}/threads"),
        Some(json!({"agent":"instruct"})),
    )
    .await;
    assert_eq!(reply.status, StatusCode::CREATED, "{}", reply.body);
    reply
        .body
        .pointer("/thread/id")
        .and_then(Value::as_str)
        .expect("thread id")
        .to_owned()
}

async fn seed_thread(fixture: &Fixture, session: &str, thread: &str, messages: Value) {
    let reply = harness(
        fixture,
        Method::PUT,
        &format!("/v1/harness/sessions/{session}/threads/{thread}/transcript"),
        Some(json!({"messages":messages})),
    )
    .await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
}

async fn transcript(fixture: &Fixture, session: &str, thread: &str) -> Value {
    let reply = harness(
        fixture,
        Method::GET,
        &format!("/v1/harness/sessions/{session}/threads/{thread}/transcript/messages?limit=100"),
        None,
    )
    .await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    reply.body.get("items").cloned().unwrap_or(Value::Null)
}

async fn turns(fixture: &Fixture, session: &str) -> Value {
    let reply = harness(
        fixture,
        Method::GET,
        &format!("/v1/harness/sessions/{session}/turns?limit=100"),
        None,
    )
    .await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    reply.body.get("items").cloned().unwrap_or(Value::Null)
}

fn expected_conversation(session: &Value) -> Value {
    let mut conversation = json!({
        "id":session["id"],
        "model":session["model"],
        "status":session["status"],
        "created_at":session["created_at"],
        "updated_at":session["updated_at"],
        "turn_count":session["turn_count"],
        "thread_count":session["thread_count"]
    });
    if session["title"]
        .as_str()
        .is_some_and(|title| !title.trim().is_empty())
    {
        conversation["title"] = session["title"].clone();
    }
    conversation
}

// ---------------------------------------------------------------------------
// Pure ranking and early identity
// ---------------------------------------------------------------------------

#[test]
fn thread_ranking_is_the_public_deterministic_order() {
    let rows: Vec<ChatThreadRow> = serde_json::from_value(json!([
        {"id":"stopped-rich","origin":"host","status":"stopped","message_count":9,"chars":900,"sequence":99},
        {"id":"live-empty","origin":"host","status":"idle","has_transcript":false,"message_count":0,"sequence":50},
        {"id":"live-fewer-chars","origin":"host","status":"running","has_transcript":true,"message_count":2,"chars":10,"sequence":60},
        {"id":"live-richest","origin":"host","status":"idle","has_transcript":true,"message_count":3,"chars":1,"sequence":1},
        {"id":"agent:instruct","origin":"agent","status":"idle","has_transcript":true,"message_count":99,"sequence":100}
    ]))
    .expect("thread rows");
    assert_eq!(
        chat_assistant::select_chat_thread(&rows).map(|row| row.id.as_str()),
        Some("live-richest")
    );

    let tied: Vec<ChatThreadRow> = serde_json::from_value(json!([
        {"id":"b","origin":"host","status":"idle","message_count":1,"chars":1,"sequence":1},
        {"id":"a","origin":"host","status":"idle","message_count":1,"chars":1,"sequence":1}
    ]))
    .expect("thread rows");
    assert_eq!(
        chat_assistant::select_chat_thread(&tied).map(|row| row.id.as_str()),
        Some("a")
    );

    let unreadable: Vec<ChatThreadRow> = serde_json::from_value(json!([
        {"id":"agent:instruct","origin":"agent","status":"idle","message_count":5},
        {"id":"broken","origin":"host","status":"idle","transcript_state":"unreadable"}
    ]))
    .expect("thread rows");
    assert!(chat_assistant::select_chat_thread(&unreadable).is_none());
    assert_eq!(
        chat_assistant::unreadable_chat_threads(&unreadable)[0].id,
        "broken"
    );
}

#[tokio::test]
async fn health_is_store_independent_and_namespace_errors_are_exact() {
    let fixture = Fixture::new("early-health", Vec::new(), false).await;
    let index = fixture.root.path.join("harness/index.json");
    fs::create_dir_all(index.parent().expect("index parent")).expect("index directory");
    fs::write(index, "{ not json").expect("corrupt fixture");

    let health = facade(&fixture, Method::GET, "/v1/chat-assistant/health", None).await;
    assert_eq!(health.status, StatusCode::OK);
    assert_eq!(
        health.body,
        json!({
            "ok":true,
            "service":"noobscript-chat-assistant",
            "api_version":"v1",
            "api_root":CHAT_ASSISTANT_ROOT,
            "port":fixture.mount.port,
            "epoch":events::process_epoch()
        })
    );
    assert_eq!(
        health.header("x-harness-epoch").as_deref(),
        Some(events::process_epoch())
    );
    assert_eq!(health.header("x-harness-revision"), None);
    assert_eq!(
        health.header("access-control-allow-origin").as_deref(),
        Some("*")
    );
    assert_eq!(
        health
            .header("access-control-allow-private-network")
            .as_deref(),
        Some("true")
    );
    assert_eq!(
        health.header("access-control-expose-headers").as_deref(),
        Some(EXPOSE)
    );
    assert!(!health.text.contains(MOCK_KEY));
    assert!(
        !health
            .text
            .contains(&fixture.root.path.display().to_string())
    );

    // The same corrupt root still refuses a data route; health never resolved that runtime.
    let data = facade(
        &fixture,
        Method::GET,
        "/v1/chat-assistant/conversations",
        None,
    )
    .await;
    assert_eq!(data.status, StatusCode::INTERNAL_SERVER_ERROR);

    // Only the exact GET /health is early. Other verbs and unknown paths still resolve the
    // corrupt mount before their local refusal, matching the service adapter's ordering.
    let wrong_on_corrupt = facade(
        &fixture,
        Method::POST,
        "/v1/chat-assistant/health",
        Some(json!({})),
    )
    .await;
    assert_eq!(wrong_on_corrupt.status, StatusCode::INTERNAL_SERVER_ERROR);
    let extra_on_corrupt = facade(
        &fixture,
        Method::GET,
        "/v1/chat-assistant/health/extra",
        None,
    )
    .await;
    assert_eq!(extra_on_corrupt.status, StatusCode::INTERNAL_SERVER_ERROR);

    let healthy = Fixture::new("namespace-healthy", Vec::new(), true).await;
    let wrong = facade(
        &healthy,
        Method::POST,
        "/v1/chat-assistant/health",
        Some(json!({})),
    )
    .await;
    assert_eq!(wrong.status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(
        wrong.body,
        json!({"error":{"message":"Use GET for /v1/chat-assistant/health (got POST)."}})
    );
    assert_eq!(
        wrong.header("x-harness-epoch").as_deref(),
        Some(events::process_epoch())
    );

    let unknown = facade(
        &healthy,
        Method::GET,
        "/v1/chat-assistant/sessions?limit=1",
        None,
    )
    .await;
    assert_eq!(unknown.status, StatusCode::NOT_FOUND);
    assert_eq!(
        unknown.body,
        json!({"error":{"message":"Unknown chat-assistant route: GET /v1/chat-assistant/sessions. This server serves the chat-assistant API at /v1/chat-assistant/conversations (the generic harness is /v1/harness)."}})
    );

    let mut preflight_headers = HeaderMap::new();
    preflight_headers.insert(
        "access-control-request-method",
        HeaderValue::from_static("GET"),
    );
    preflight_headers.insert(
        "access-control-request-headers",
        HeaderValue::from_static("content-type"),
    );
    let preflight = facade_raw(
        &fixture,
        Method::OPTIONS,
        "/v1/chat-assistant/conversations?limit=1",
        None,
        preflight_headers,
    )
    .await;
    assert_eq!(preflight.status, StatusCode::NO_CONTENT);
    assert_eq!(
        preflight.header("access-control-allow-methods").as_deref(),
        Some("GET, HEAD, POST, PATCH, PUT, DELETE, OPTIONS")
    );
    assert_eq!(
        preflight.header("access-control-allow-headers").as_deref(),
        Some("content-type")
    );
    assert_eq!(
        preflight
            .header("access-control-allow-private-network")
            .as_deref(),
        Some("true")
    );
    assert_eq!(
        preflight.header("access-control-expose-headers").as_deref(),
        Some(EXPOSE)
    );
    assert_eq!(preflight.header("vary"), None);
}

// ---------------------------------------------------------------------------
// Conversation list/detail/patch and model catalog
// ---------------------------------------------------------------------------

#[tokio::test]
async fn conversations_are_filtered_projected_paged_and_model_patched() {
    let fixture = Fixture::new("conversations", Vec::new(), true).await;
    let (first, _) = create_session(&fixture, "chat", Some("List A"), Some(json!([]))).await;
    let (second, _) = create_session(&fixture, "chat", Some("List B"), Some(json!([]))).await;
    let (foreign, _) = create_session(&fixture, "instruct", Some("Foreign"), None).await;
    let first_current = harness(
        &fixture,
        Method::GET,
        &format!("/v1/harness/sessions/{first}"),
        None,
    )
    .await;
    let second_current = harness(
        &fixture,
        Method::GET,
        &format!("/v1/harness/sessions/{second}"),
        None,
    )
    .await;
    assert_eq!(first_current.status, StatusCode::OK);
    assert_eq!(second_current.status, StatusCode::OK);

    let first_page = facade(
        &fixture,
        Method::GET,
        "/v1/chat-assistant/conversations?limit=1",
        None,
    )
    .await;
    assert_eq!(first_page.status, StatusCode::OK, "{}", first_page.body);
    assert_eq!(first_page.body["limit"], 1);
    assert!(first_page.body["next_cursor"].is_string());
    assert_eq!(first_page.body["items"].as_array().map(Vec::len), Some(1));
    let second_page = facade(
        &fixture,
        Method::GET,
        &format!(
            "/v1/chat-assistant/conversations?limit=1&cursor={}",
            first_page.body["next_cursor"].as_str().expect("cursor")
        ),
        None,
    )
    .await;
    assert_eq!(second_page.status, StatusCode::OK, "{}", second_page.body);
    assert_eq!(second_page.body["next_cursor"], Value::Null);
    let listed = first_page.body["items"]
        .as_array()
        .expect("items")
        .iter()
        .chain(second_page.body["items"].as_array().expect("items").iter())
        .cloned()
        .collect::<Vec<_>>();
    assert_eq!(listed.len(), 2);
    for row in listed {
        let expected = if row["id"] == json!(first) {
            expected_conversation(&first_current.body["session"])
        } else if row["id"] == json!(second) {
            expected_conversation(&second_current.body["session"])
        } else {
            panic!("foreign or unknown row: {row}");
        };
        assert_eq!(row, expected);
        assert_ne!(row["id"], json!(foreign));
        assert!(row.get("harness").is_none());
        assert!(row.get("revision").is_none());
    }

    let detail = facade(
        &fixture,
        Method::GET,
        &format!("/v1/chat-assistant/conversations/{first}"),
        None,
    )
    .await;
    assert_eq!(detail.status, StatusCode::OK);
    assert_eq!(
        detail.body,
        json!({"conversation":expected_conversation(&first_current.body["session"])})
    );

    for id in [foreign.as_str(), "session-does-not-exist"] {
        let denied = facade(
            &fixture,
            Method::GET,
            &format!("/v1/chat-assistant/conversations/{id}"),
            None,
        )
        .await;
        assert_eq!(denied.status, StatusCode::NOT_FOUND);
        assert_eq!(
            denied.body,
            json!({"error":{"message":format!("Unknown chat-assistant conversation \"{id}\".")}})
        );
    }
    let foreign_patch = facade(
        &fixture,
        Method::PATCH,
        &format!("/v1/chat-assistant/conversations/{foreign}"),
        Some(json!({"model":"ok/model"})),
    )
    .await;
    assert_eq!(foreign_patch.status, StatusCode::NOT_FOUND);
    assert_eq!(
        foreign_patch.body,
        json!({"error":{"message":format!("Unknown chat-assistant conversation \"{foreign}\".")}})
    );
    for suffix in ["sample", "sample/stream"] {
        let denied = facade(
            &fixture,
            Method::POST,
            &format!("/v1/chat-assistant/conversations/{foreign}/{suffix}"),
            Some(json!({"messages":[]})),
        )
        .await;
        assert_eq!(denied.status, StatusCode::NOT_FOUND);
        assert_eq!(
            denied.body,
            json!({"error":{"message":format!("Unknown chat-assistant conversation \"{foreign}\".")}})
        );
    }

    let entry = "agent:instruct";
    let before = transcript(&fixture, &first, entry).await;
    let patched = facade(
        &fixture,
        Method::PATCH,
        &format!("/v1/chat-assistant/conversations/{first}"),
        Some(json!({"model":"  mock/patched  "})),
    )
    .await;
    assert_eq!(patched.status, StatusCode::OK, "{}", patched.body);
    assert_eq!(patched.body["conversation"]["id"], json!(first));
    assert_eq!(patched.body["conversation"]["model"], "mock/patched");
    assert_eq!(patched.header("x-harness-revision"), None);
    let reread = facade(
        &fixture,
        Method::GET,
        &format!("/v1/chat-assistant/conversations/{first}"),
        None,
    )
    .await;
    assert_eq!(reread.body["conversation"]["model"], "mock/patched");
    let internal = harness(
        &fixture,
        Method::GET,
        &format!("/v1/harness/sessions/{first}"),
        None,
    )
    .await;
    assert_eq!(
        internal.body["session"]["agent_models"]["instruct"],
        "mock/patched"
    );
    assert_eq!(transcript(&fixture, &first, entry).await, before);
    assert_eq!(turns(&fixture, &first).await, json!([]));

    let blank = facade(
        &fixture,
        Method::PATCH,
        &format!("/v1/chat-assistant/conversations/{first}"),
        Some(json!({"model":"   "})),
    )
    .await;
    assert_eq!(blank.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        blank.body,
        json!({"error":{"message":"\"model\" must be a non-empty string."}})
    );
    let unknown = facade(
        &fixture,
        Method::PATCH,
        &format!("/v1/chat-assistant/conversations/{first}"),
        Some(json!({"model":"ok/model","title":"no"})),
    )
    .await;
    assert_eq!(unknown.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        unknown.body,
        json!({"error":{"message":"Unknown field \"title\". Allowed fields: model."}})
    );
}

#[tokio::test]
async fn models_reuse_discovery_and_preserve_provider_failure() {
    let fixture = Fixture::new("models", Vec::new(), true).await;
    let catalog = facade(&fixture, Method::GET, "/v1/chat-assistant/models", None).await;
    assert_eq!(catalog.status, StatusCode::OK, "{}", catalog.body);
    assert_eq!(catalog.body["models"], json!(["alpha/one", "beta/two"]));
    assert_eq!(catalog.body["default_model"], DEFAULT_MODEL);
    assert!(catalog.body["observed_at"].is_number());
    assert_eq!(catalog.body.as_object().map(|body| body.len()), Some(3));

    fixture.provider.fail_models.store(true, Ordering::SeqCst);
    let failed = facade(&fixture, Method::GET, "/v1/chat-assistant/models", None).await;
    assert_eq!(failed.status, StatusCode::BAD_GATEWAY);
    assert_eq!(
        failed.body,
        json!({"error":{"message":"HTTP 500: provider exploded"}})
    );
    assert_eq!(
        failed.header("x-harness-epoch").as_deref(),
        Some(events::process_epoch())
    );
}

// ---------------------------------------------------------------------------
// Sample JSON/SSE, host resolution, unreadable transcripts, and abort
// ---------------------------------------------------------------------------

#[tokio::test]
async fn samples_delegate_to_preview_and_project_public_answers_and_sse() {
    let fixture = Fixture::new(
        "samples",
        vec![
            answered(&["sampled ", "chat answer"], 2, 3),
            answered(&["streamed ", "answer"], 4, 5),
            empty_answer(1, 1),
        ],
        true,
    )
    .await;
    let (id, _) = create_session(
        &fixture,
        "chat",
        Some("Samples"),
        Some(json!([
            {"role":"system","content":"entry system"},
            {"role":"user","content":"entry history"}
        ])),
    )
    .await;
    let entry = "agent:instruct";
    let before = transcript(&fixture, &id, entry).await;

    let unknown_field = facade(
        &fixture,
        Method::POST,
        &format!("/v1/chat-assistant/conversations/{id}/sample"),
        Some(json!({"messages":[],"thread_id":"internal"})),
    )
    .await;
    assert_eq!(unknown_field.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        unknown_field.body,
        json!({"error":{"message":"Unknown field \"thread_id\". Allowed fields: messages, model."}})
    );
    let bad_role = facade(
        &fixture,
        Method::POST,
        &format!("/v1/chat-assistant/conversations/{id}/sample/stream"),
        Some(json!({"messages":[{"role":"system","content":"trusted?"}]})),
    )
    .await;
    assert_eq!(bad_role.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        bad_role.body,
        json!({"error":{"message":"\"messages[0].role\" must be \"user\" or \"assistant\"."}})
    );
    assert_eq!(
        bad_role.header("content-type").as_deref(),
        Some("application/json; charset=utf-8")
    );

    let sampled = facade(
        &fixture,
        Method::POST,
        &format!("/v1/chat-assistant/conversations/{id}/sample"),
        Some(json!({
            "model":"override/model",
            "messages":[{"role":"user","content":"field draft"},{"role":"assistant","content":"prior proposed answer"}]
        })),
    )
    .await;
    assert_eq!(sampled.status, StatusCode::OK, "{}", sampled.body);
    assert_eq!(
        sampled.body,
        json!({
            "conversation_id":id,
            "message":{
                "content":"sampled chat answer",
                "model":"override/model",
                "usage":wire_usage(2,3)
            }
        })
    );
    assert_eq!(sampled.header("x-harness-revision"), None);
    let requests = fixture.provider.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0]["model"], "override/model");
    assert_eq!(
        requests[0]["messages"],
        json!([
            {"role":"system","content":"entry system"},
            {"role":"user","content":"entry history"},
            {"role":"user","content":"field draft"},
            {"role":"assistant","content":"prior proposed answer"}
        ])
    );

    let streamed = facade(
        &fixture,
        Method::POST,
        &format!("/v1/chat-assistant/conversations/{id}/sample/stream"),
        Some(json!({"messages":[{"role":"user","content":"stream draft"}]})),
    )
    .await;
    assert_eq!(streamed.status, StatusCode::OK, "{}", streamed.text);
    assert_eq!(
        streamed.header("content-type").as_deref(),
        Some("text/event-stream; charset=utf-8")
    );
    assert_eq!(
        streamed.header("access-control-allow-origin").as_deref(),
        Some("*")
    );
    assert_eq!(
        streamed.header("access-control-expose-headers").as_deref(),
        Some(EXPOSE)
    );
    assert_eq!(
        streamed.header("x-harness-epoch").as_deref(),
        Some(events::process_epoch())
    );
    assert_eq!(streamed.header("x-harness-revision"), None);
    let expected_stream = ": connected\n\n".to_owned()
        + &frame(json!({"type":"delta","delta":"streamed "}))
        + &frame(json!({"type":"delta","delta":"answer"}))
        + &frame(json!({
            "type":"done",
            "conversation_id":id,
            "message":{
                "content":"streamed answer",
                "model":"mock/chat",
                "usage":wire_usage(4,5)
            }
        }));
    assert_eq!(streamed.text, expected_stream);
    assert!(!streamed.text.contains("session_id"));
    assert!(!streamed.text.contains("thread_id"));

    let empty = facade(
        &fixture,
        Method::POST,
        &format!("/v1/chat-assistant/conversations/{id}/sample/stream"),
        Some(json!({"messages":[{"role":"user","content":"empty"}]})),
    )
    .await;
    assert_eq!(empty.status, StatusCode::OK);
    assert_eq!(
        empty.text,
        ": connected\n\ndata: {\"type\":\"error\",\"error\":{\"message\":\"The model returned an empty answer.\",\"code\":\"empty-answer\"}}\n\n"
    );
    assert_eq!(transcript(&fixture, &id, entry).await, before);
    assert_eq!(turns(&fixture, &id).await, json!([]));
    let detail = facade(
        &fixture,
        Method::GET,
        &format!("/v1/chat-assistant/conversations/{id}"),
        None,
    )
    .await;
    assert_eq!(detail.body["conversation"]["model"], DEFAULT_MODEL);
}

#[tokio::test]
async fn sample_resolution_prefers_a_rich_host_and_refuses_an_unreadable_host() {
    let fixture = Fixture::new(
        "host-resolution",
        vec![answered(&["host answer"], 1, 1)],
        true,
    )
    .await;
    let (id, _) = create_session(
        &fixture,
        "chat",
        None,
        Some(json!([{"role":"user","content":"entry history"}])),
    )
    .await;
    let _empty = open_thread(&fixture, &id).await;
    let rich = open_thread(&fixture, &id).await;
    seed_thread(
        &fixture,
        &id,
        &rich,
        json!([
            {"role":"system","content":"host system"},
            {"role":"user","content":"host history"}
        ]),
    )
    .await;
    let sampled = facade(
        &fixture,
        Method::POST,
        &format!("/v1/chat-assistant/conversations/{id}/sample"),
        Some(json!({"messages":[{"role":"user","content":"host draft"}]})),
    )
    .await;
    assert_eq!(sampled.status, StatusCode::OK, "{}", sampled.body);
    let requests = fixture.provider.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0]["messages"],
        json!([
            {"role":"system","content":"host system"},
            {"role":"user","content":"host history"},
            {"role":"user","content":"host draft"}
        ])
    );

    let broken_fixture = Fixture::new("unreadable-host", Vec::new(), true).await;
    let (broken_id, _) = create_session(&broken_fixture, "chat", None, None).await;
    let broken = open_thread(&broken_fixture, &broken_id).await;
    let written = harness(
        &broken_fixture,
        Method::PUT,
        &format!("/v1/harness/sessions/{broken_id}/threads/{broken}/transcript"),
        Some(json!({"messages":"broken"})),
    )
    .await;
    assert_eq!(written.status, StatusCode::OK);
    assert_eq!(written.body["accepted_as"], "raw");
    let roster = harness(
        &broken_fixture,
        Method::GET,
        &format!("/v1/harness/sessions/{broken_id}/threads?limit=100"),
        None,
    )
    .await;
    let row = roster.body["items"]
        .as_array()
        .expect("roster")
        .iter()
        .find(|row| row["id"] == json!(broken))
        .expect("broken row")
        .clone();
    let refused = facade(
        &broken_fixture,
        Method::POST,
        &format!("/v1/chat-assistant/conversations/{broken_id}/sample/stream"),
        Some(json!({"messages":[{"role":"user","content":"never sent"}]})),
    )
    .await;
    assert_eq!(refused.status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(
        refused.header("content-type").as_deref(),
        Some("application/json; charset=utf-8")
    );
    assert_eq!(
        refused.body,
        json!({"error":{"message":format!("This conversation has host threads with unreadable transcripts ({}); no readable host conversation is available to sample.", row["transcript_error"].as_str().expect("transcript error"))}})
    );
    assert_eq!(broken_fixture.provider.requests(), Vec::<Value>::new());
}

#[tokio::test]
async fn dropping_the_facade_stream_aborts_preview_without_writing() {
    let fixture = Fixture::new(
        "stream-abort",
        vec![Answer::Delayed(
            1_500,
            stream(&[json!({"choices":[{"delta":{"content":"late"}}]})]),
        )],
        true,
    )
    .await;
    let (id, _) = create_session(&fixture, "chat", None, None).await;
    let before_turns = turns(&fixture, &id).await;
    let response = chat_assistant::handle_request(
        &fixture.mount,
        request(
            Method::POST,
            &format!("/v1/chat-assistant/conversations/{id}/sample/stream"),
            Some(
                serde_json::to_vec(&json!({"messages":[{"role":"user","content":"abort"}]}))
                    .expect("body"),
            ),
        ),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    // Wait until the provider has actually received the preview request; otherwise dropping the
    // body could cancel before the delayed-call guard exists.
    for _ in 0..100 {
        if !fixture.provider.requests().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(!fixture.provider.requests().is_empty());
    // Poll once so the SSE preamble/body exists, then drop the consumer side. The projected body
    // owns the harness SseBody; its Drop must cancel the preview token.
    let mut body = response.into_body();
    let _ = body.frame().await;
    drop(body);
    for _ in 0..100 {
        if fixture.provider.was_cancelled() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        fixture.provider.was_cancelled(),
        "dropping the facade body cancels the in-flight provider request"
    );
    assert_eq!(transcript(&fixture, &id, "agent:instruct").await, json!([]));
    assert_eq!(turns(&fixture, &id).await, before_turns);
}
