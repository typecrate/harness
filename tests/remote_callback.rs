//! Native remote tool and lifecycle callback foundation (T11).
//!
//! These tests use a real loopback axum server. The Rust decorator/plugin is the code under test;
//! the HTTP server only supplies deterministic responses and captures the actual wire requests.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Json, Router};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use typecrate_harness::config::RemoteCallbackConfig;
use typecrate_harness::contract::{
    HarnessMessage, HarnessToolOutcome, RemoteRunContext, RunOptions, SubmitTaskRequest, ToolDecl,
};
use typecrate_harness::plugin::context::{ControlError, PluginRuntime, SendFuture};
use typecrate_harness::plugin::diagnostics::{RecordingDiagnosticSink, SinkReporter};
use typecrate_harness::plugin::event::{
    Contribution, LifecycleEvent, Payload, RunLifecycle, ToolAfterPayload, TurnAfterPayload,
    TurnBeforePayload, TurnDecision,
};
use typecrate_harness::plugin::hooks::HookBus;
use typecrate_harness::plugin::host::PluginHost;
use typecrate_harness::plugin::remote_callback::RemoteCallbackPlugin;
use typecrate_harness::plugins::PluginSettingsStore;
use typecrate_harness::ports::{ToolCallOrigin, ToolExecCtx, ToolPolicy, ToolRuntime};
use typecrate_harness::remote_callback::RemoteToolRuntime;
use typecrate_harness::tools::ToolRegistry;

#[derive(Clone, Debug)]
struct Capture {
    authorization: Option<String>,
    body: Value,
}

#[derive(Default)]
struct CallbackState {
    requests: Mutex<Vec<Capture>>,
    mode: Mutex<String>,
}

struct CallbackServer {
    url: String,
    state: Arc<CallbackState>,
    task: JoinHandle<()>,
}

impl CallbackServer {
    async fn start() -> Self {
        let state = Arc::new(CallbackState::default());
        *state.mode.lock().expect("mode lock") = "continue".to_owned();
        let router = Router::new()
            .route("/callback", post(callback))
            .route("/redirect", post(redirect))
            .with_state(Arc::clone(&state));
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("loopback listener");
        let address = listener.local_addr().expect("listener address");
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        Self {
            url: format!("http://{address}/callback"),
            state,
            task,
        }
    }

    fn config(&self, timeout_ms: u64) -> RemoteCallbackConfig {
        RemoteCallbackConfig {
            url: self.url.clone(),
            token: Some("loopback-secret".to_owned()),
            timeout_ms,
        }
    }

    fn set_mode(&self, mode: &str) {
        *self.state.mode.lock().expect("mode lock") = mode.to_owned();
    }

    fn requests(&self) -> Vec<Capture> {
        self.state.requests.lock().expect("request lock").clone()
    }
}

impl Drop for CallbackServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn redirect() -> Response {
    (
        StatusCode::FOUND,
        [(axum::http::header::LOCATION, "http://example.com/callback")],
    )
        .into_response()
}

async fn callback(
    State(state): State<Arc<CallbackState>>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let authorization = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    state.requests.lock().expect("request lock").push(Capture {
        authorization,
        body: body.clone(),
    });

    let mode = state.mode.lock().expect("mode lock").clone();
    if mode == "timeout" {
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    if mode == "http-error" {
        return (StatusCode::BAD_GATEWAY, Json(json!({"error":"upstream"}))).into_response();
    }
    if mode == "error" {
        return Json(json!({"error":"critic-policy"})).into_response();
    }

    let event = body
        .get("event")
        .and_then(Value::as_str)
        .unwrap_or_default();

    // Reviewer-derived response shapes: after-hooks require a strict acknowledgement, while the
    // oversized body is intentionally not JSON so the transport must reject it by byte count first.
    if mode == "oversize" {
        return Response::builder()
            .status(StatusCode::OK)
            .header(axum::http::header::CONTENT_TYPE, "text/plain")
            .body(axum::body::Body::from("x".repeat(
                typecrate_harness::remote_callback::REMOTE_CALLBACK_MAX_RESPONSE_BYTES + 1,
            )))
            .expect("oversized callback response");
    }
    if mode == "noop-empty" && event == "turn.before" {
        return Response::builder()
            .status(StatusCode::OK)
            .body(axum::body::Body::empty())
            .expect("empty no-op acknowledgement");
    }
    if mode == "noop-ack" && event == "turn.before" {
        return Json(json!({"ok":true})).into_response();
    }
    if mode == "noop-result-null" && event == "turn.before" {
        return Json(json!({"result":null})).into_response();
    }
    if mode == "after-empty" && event != "turn.before" && event != "tool.call" {
        return Response::builder()
            .status(StatusCode::OK)
            .body(axum::body::Body::empty())
            .expect("empty acknowledgement");
    }
    if mode == "after-scalar" && event != "turn.before" && event != "tool.call" {
        return Json(json!("not-an-object")).into_response();
    }
    if mode == "after-false" && event != "turn.before" && event != "tool.call" {
        return Json(json!({"ok":false})).into_response();
    }
    if mode == "after-malformed" && event != "turn.before" && event != "tool.call" {
        return Json(json!({"ok":"true"})).into_response();
    }

    let response = if event == "tool.call" {
        match body.get("name").and_then(Value::as_str).unwrap_or_default() {
            "remote_throw" => json!({"error":"remote refused"}),
            _ if mode == "missing-result-ok" => json!({"value":{"answer":42}}),
            _ if mode == "wrong-result-ok" => json!({"value":{"answer":42},"result_ok":"true"}),
            _ if mode == "null-value" => json!({"value":null,"result_ok":true}),
            _ if mode == "large-value" => {
                json!({"value":{"answer":"x".repeat(40_000)},"result_ok":true})
            }
            _ if mode == "media-over-cap" => {
                let media = (0..5)
                    .map(|index| {
                        json!({
                            "id":format!("dl-{index}"),
                            "kind":"image",
                            "marker":format!("[Image {}]", index + 1),
                            "name":format!("shot-{index}.png"),
                            "mime":"image/png",
                            "size":8,
                            "data":"iVBORw0KGgo="
                        })
                    })
                    .collect::<Vec<_>>();
                json!({"value":{"__toolMedia":media,"content":"body"},"result_ok":true})
            }
            _ if mode.starts_with("media-bad-") => {
                let mut attachment = json!({
                    "id":"dl-1","kind":"image","marker":"[Image 1]","name":"shot.png",
                    "mime":"image/png","size":8,"data":"iVBORw0KGgo="
                });
                match mode.as_str() {
                    "media-bad-marker" => attachment["marker"] = json!("[image 1]"),
                    "media-bad-id" => attachment["id"] = json!("bad id"),
                    "media-bad-base64" => attachment["data"] = json!("iVBORw0KGgp="),
                    "media-bad-mime" => attachment["mime"] = json!("text/plain"),
                    "media-bad-size" => attachment["size"] = json!(7),
                    "media-bad-signature" => {
                        attachment["data"] = json!("aGVsbG8=");
                        attachment["size"] = json!(5);
                    }
                    _ => unreachable!("unknown invalid media fixture"),
                }
                json!({"value":{"__toolMedia":[attachment],"content":"body"},"result_ok":true})
            }
            _ if mode == "media-value" => json!({
                "value": {
                    "__toolUi": [{"id":"p","slot":"right","title":"T","blocks":[{"type":"text","text":"hi"}]}],
                    "content": {
                        "__toolMedia": [{"id":"dl-1","kind":"image","marker":"[Image 1]","name":"shot.png","mime":"image/png","size":8,"data":"iVBORw0KGgo="}],
                        "content": "body"
                    }
                },
                "result_ok": true
            }),
            _ => json!({"value":{"answer":42},"result_ok":false}),
        }
    } else if event == "turn.before" {
        match mode.as_str() {
            "noop" => Value::Null,
            "stop" => json!({"decision":"stop","reason":"critic-stop"}),
            "replace" => json!({
                "decision": {
                    "action":"replace",
                    "transcript":[{"role":"user","content":"replacement"}]
                }
            }),
            "before-ok-false" => json!({"ok":false,"decision":"continue"}),
            "before-ok-false-result-null" => json!({"ok":false,"result":null}),
            "before-noop-ok-result-null" => json!({"ok":true,"result":null}),
            "before-transcript-only" => json!({
                "ok":true,
                "transcript":[{"role":"user","content":"remote-transcript"}]
            }),
            "before-decision-transcript" => json!({
                "ok":true,
                "result":{
                    "decision":"continue",
                    "messages":[{"role":"user","content":"remote-messages"}]
                }
            }),
            "before-malformed" => json!({
                "ok":true,
                "decision":"replace",
                "transcript":[]
            }),
            "invalid" => json!({"decision":"not-a-decision"}),
            "error" => json!({"error":"critic-policy"}),
            _ => json!({"decision":"continue"}),
        }
    } else {
        json!({"ok":true})
    };

    Json(response).into_response()
}

fn declarations(count: usize) -> Vec<ToolDecl> {
    (0..count)
        .map(|index| ToolDecl {
            name: format!("story_{index}"),
            description: format!("Story declaration {index}"),
            parameters: Some(json!({"type":"object","properties":{}})),
        })
        .collect()
}

fn make_options(count: usize) -> RunOptions {
    RunOptions {
        run: Some("run-9".to_owned()),
        lease: Some("lease-9".to_owned()),
        story: Some("story-4".to_owned()),
        phase: Some("critic".to_owned()),
        brief: Some("revise".to_owned()),
        role: Some("editor".to_owned()),
        parent_lease: Some("parent-2".to_owned()),
        remote_tools: declarations(count),
        knowledge_owner: Some("storyline:story-4".to_owned()),
        ..RunOptions::default()
    }
}

fn tool_context(name: &str, options: &RunOptions) -> ToolExecCtx {
    ToolExecCtx {
        name: name.to_owned(),
        arguments: json!({"raw":{"keep":true}}),
        call_id: "call-1".to_owned(),
        agent: Default::default(),
        thread_id: "thread-1".to_owned(),
        run_depth: 0,
        session_id: Some("session-1".to_owned()),
        cwd: PathBuf::from("/tmp"),
        signal: CancellationToken::new(),
        policy: ToolPolicy::default(),
        origin: ToolCallOrigin::Model,
        action_host: None,
        task_host: None,
        browser: None,
        ledger: None,
        discovery: None,
        agent_runs: None,
        delegation: None,
        run_scope: "turn-1".to_owned(),
        run_options: Some(options.clone()),
    }
}

fn native_runtime() -> Arc<dyn ToolRuntime> {
    ToolRegistry::new() as Arc<dyn ToolRuntime>
}

/// A native double makes collision ownership and scoped control execution observable without
/// depending on the catalogue's roster-dependent delegate registration.
struct NativeDouble;

impl ToolRuntime for NativeDouble {
    fn declarations(&self, _policy: &ToolPolicy) -> Vec<ToolDecl> {
        [
            "delegate",
            "toolCancel",
            "threadFork",
            "threadSend",
            "native_only",
        ]
        .into_iter()
        .map(|name| ToolDecl {
            name: name.to_owned(),
            description: format!("native-{name}"),
            parameters: None,
        })
        .collect()
    }

    fn summaries(&self) -> Vec<typecrate_harness::contract::ToolSummary> {
        Vec::new()
    }

    fn catalogue_summaries(&self) -> Vec<typecrate_harness::contract::ToolSummary> {
        Vec::new()
    }

    fn detail(&self, _name: &str) -> Option<typecrate_harness::contract::ToolDetail> {
        None
    }

    fn execute(
        &self,
        ctx: ToolExecCtx,
    ) -> futures_util::future::BoxFuture<'static, typecrate_harness::ports::ToolExecOutcome> {
        Box::pin(async move {
            typecrate_harness::ports::ToolExecOutcome {
                ok: true,
                content: ctx.name,
                duration_ms: 1,
                ..Default::default()
            }
        })
    }
}

#[tokio::test]
async fn submits_accept_legacy_and_full_run_options() {
    let legacy: SubmitTaskRequest = serde_json::from_value(json!({
        "input":"hello",
        "attachments":[],
        "references":[],
        "thread_id":null
    }))
    .expect("legacy submit");
    assert_eq!(legacy.run_options, None);

    let mut full_options = make_options(57);
    full_options.allow_native_controls = false;
    let full = SubmitTaskRequest {
        input: "hello".to_owned(),
        attachments: Vec::new(),
        references: Vec::new(),
        thread_id: None,
        run_options: Some(full_options),
    };
    let encoded = serde_json::to_value(&full).expect("submit JSON");
    assert_eq!(
        encoded["run_options"]["remote_tools"]
            .as_array()
            .map(Vec::len),
        Some(57)
    );
    assert_eq!(encoded["run_options"]["parent_lease"], json!("parent-2"));
    assert_eq!(
        encoded["run_options"]["allow_native_controls"],
        json!(false)
    );
    assert_eq!(
        serde_json::from_value::<SubmitTaskRequest>(encoded).expect("round trip"),
        full
    );
}

#[test]
fn callback_environment_is_explicit_and_retry_defaults_remain_unchanged() {
    let mut env = BTreeMap::new();
    env.insert("HARNESS_MAX_RETRIES".to_owned(), "0".to_owned());
    env.insert("HARNESS_RETRY_DELAY_MS".to_owned(), "25".to_owned());
    env.insert(
        "HARNESS_REMOTE_CALLBACK_URL".to_owned(),
        "http://127.0.0.1:9999/callback".to_owned(),
    );
    env.insert(
        "HARNESS_REMOTE_CALLBACK_TOKEN".to_owned(),
        "secret".to_owned(),
    );
    env.insert(
        "HARNESS_REMOTE_CALLBACK_TIMEOUT_MS".to_owned(),
        "40".to_owned(),
    );
    let config = typecrate_harness::config::load_server_config(&env).expect("valid callback env");
    assert_eq!(config.max_retries, 0);
    assert_eq!(config.retry_delay_ms, 25);
    let callback = config.remote_callback.expect("configured callback");
    assert_eq!(callback.url, "http://127.0.0.1:9999/callback");
    assert_eq!(callback.token.as_deref(), Some("secret"));
    assert_eq!(callback.timeout_ms, 40);

    let defaults =
        typecrate_harness::config::load_server_config(&BTreeMap::new()).expect("defaults");
    assert_eq!(defaults.max_retries, 10);
    assert_eq!(defaults.retry_delay_ms, 1_000);
    assert_eq!(defaults.remote_callback, None);
}

#[tokio::test]
async fn remote_decorator_accepts_57_and_preserves_raw_verdict() {
    let server = CallbackServer::start().await;
    let options = make_options(57);
    let runtime = RemoteToolRuntime::new(
        native_runtime(),
        Some(server.config(1_000)),
        options.clone(),
    );
    let offered = runtime.declarations(&ToolPolicy::default());
    let remote = offered
        .iter()
        .filter(|declaration| declaration.name.starts_with("story_"))
        .cloned()
        .collect::<Vec<_>>();
    assert_eq!(remote, declarations(57));

    let outcome = runtime.execute(tool_context("story_0", &options)).await;
    assert!(outcome.ok);
    assert_eq!(outcome.content, json!({"answer":42}).to_string());
    assert_eq!(outcome.result_ok, Some(false));
    assert_eq!(outcome.error, None);

    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0].authorization.as_deref(),
        Some("Bearer loopback-secret")
    );
    assert_eq!(requests[0].body["call_id"], json!("call-1"));
    assert_eq!(requests[0].body["name"], json!("story_0"));
    assert_eq!(requests[0].body["parameters"], json!({"raw":{"keep":true}}));
    assert_eq!(requests[0].body["correlation"]["run"], json!("run-9"));
    assert_eq!(
        requests[0].body["correlation"]["parent_lease"],
        json!("parent-2")
    );
    assert_eq!(
        requests[0].body["correlation"]["knowledge_owner"],
        json!("storyline:story-4")
    );

    let thrown = runtime
        .execute(tool_context("remote_throw", &options))
        .await;
    // The unknown name is a native registry refusal; the declared thrown case is exercised below.
    assert!(!thrown.ok);

    let mut thrown_options = make_options(1);
    thrown_options.remote_tools = vec![ToolDecl {
        name: "remote_throw".to_owned(),
        description: "throws".to_owned(),
        parameters: None,
    }];
    let thrown_runtime = RemoteToolRuntime::new(
        native_runtime(),
        Some(server.config(1_000)),
        thrown_options.clone(),
    );
    let thrown = thrown_runtime
        .execute(tool_context("remote_throw", &thrown_options))
        .await;
    assert!(!thrown.ok);
    assert_eq!(thrown.error.as_deref(), Some("remote refused"));
    assert_eq!(thrown.result_ok, None);
    assert_eq!(server.requests().len(), 2);
}

#[tokio::test]
async fn scope_suppression_and_native_controls_are_enforced() {
    let server = CallbackServer::start().await;
    let mut scoped = make_options(2);
    scoped.allowed_tools = Some(vec!["story_0".to_owned()]);
    let runtime =
        RemoteToolRuntime::new(native_runtime(), Some(server.config(1_000)), scoped.clone());
    let offered = runtime.declarations(&ToolPolicy::default());
    assert!(
        offered
            .iter()
            .any(|declaration| declaration.name == "story_0")
    );
    assert!(
        !offered
            .iter()
            .any(|declaration| declaration.name == "story_1")
    );

    let refused = runtime.execute(tool_context("story_1", &scoped)).await;
    assert!(!refused.ok);
    assert_eq!(
        refused.error.as_deref(),
        Some("Tool \"story_1\" is outside this run's scope. Allowed: story_0.")
    );
    assert_eq!(server.requests().len(), 0);
    let guessed = runtime
        .execute(tool_context("unguessed_native_name", &scoped))
        .await;
    assert!(!guessed.ok);
    assert_eq!(
        guessed.error.as_deref(),
        Some("Tool \"unguessed_native_name\" is outside this run's scope. Allowed: story_0.")
    );
    assert_eq!(server.requests().len(), 0);

    let mut suppressed = make_options(1);
    suppressed.suppress_tool_request = true;
    let runtime = RemoteToolRuntime::new(
        native_runtime(),
        Some(server.config(1_000)),
        suppressed.clone(),
    );
    let refused = runtime
        .execute(tool_context("toolRequest", &suppressed))
        .await;
    assert!(!refused.ok);
    assert_eq!(
        refused.error.as_deref(),
        Some("Tool \"toolRequest\" is suppressed for this run.")
    );

    // With no scope or suppression, the native registry still executes its own control.
    let native_options = make_options(1);
    let runtime = RemoteToolRuntime::new(
        native_runtime(),
        Some(server.config(1_000)),
        native_options.clone(),
    );
    let mut native_ctx = tool_context("timeNow", &native_options);
    native_ctx.arguments = json!({"timezone":"UTC"});
    let native = runtime.execute(native_ctx).await;
    assert!(native.ok, "native control outcome: {native:?}");
    assert_eq!(server.requests().len(), 0);
}

#[tokio::test]
async fn callback_timeout_and_cancellation_do_not_retry() {
    let server = CallbackServer::start().await;
    server.set_mode("timeout");
    let options = make_options(1);
    let runtime =
        RemoteToolRuntime::new(native_runtime(), Some(server.config(20)), options.clone());
    let outcome = runtime.execute(tool_context("story_0", &options)).await;
    assert!(!outcome.ok);
    assert!(
        outcome
            .error
            .as_deref()
            .unwrap_or_default()
            .contains("Remote callback request failed")
    );
    assert_eq!(server.requests().len(), 1);

    server.set_mode("continue");
    let signal = CancellationToken::new();
    signal.cancel();
    let mut ctx = tool_context("story_0", &options);
    ctx.signal = signal;
    let outcome = runtime.execute(ctx).await;
    assert!(!outcome.ok);
    assert_eq!(
        outcome.error.as_deref(),
        Some("Remote callback was cancelled.")
    );
    assert_eq!(server.requests().len(), 1);
}

struct RemoteRuntime {
    context: RemoteRunContext,
    cancellation: Option<CancellationToken>,
}

impl PluginRuntime for RemoteRuntime {
    fn agent_model(&self, _agent: &str) -> Option<String> {
        None
    }
    fn async_pending(&self) -> Vec<typecrate_harness::plugin::event::PendingTool> {
        Vec::new()
    }
    fn context_lane(&self, _thread_id: &str) -> Option<u64> {
        None
    }
    fn set_context_lane(&self, _thread_id: &str, _lane: u64) {}
    fn thread_exists(&self, _thread_id: &str) -> bool {
        true
    }
    fn thread_send(&self, _thread_id: &str, _input: &str) -> SendFuture {
        Box::pin(async { Err(ControlError::new("not used")) })
    }
    fn current_remote_run(&self, _thread_id: &str) -> Option<RemoteRunContext> {
        Some(self.context.clone())
    }

    fn current_run_cancellation(
        &self,
        _thread_id: &str,
        _turn_id: &str,
    ) -> Option<CancellationToken> {
        self.cancellation.clone()
    }
}

fn turn_before_payload() -> Payload {
    Payload::TurnBefore(TurnBeforePayload {
        turn_id: "turn-1".to_owned(),
        thread_id: "thread-1".to_owned(),
        agent: "primary".to_owned(),
        iteration: 1,
        actor_key: "thread:thread-1".to_owned(),
        branch_id: None,
        thread_status: None,
        estimated_tokens: 10.0,
    })
}

fn run_lifecycle() -> RunLifecycle {
    RunLifecycle {
        turn_id: "turn-1".to_owned(),
        thread_id: Some("thread-1".to_owned()),
        agent: "primary".to_owned(),
        depth: 1,
        input: "brief".to_owned(),
    }
}

fn user(content: &str) -> HarnessMessage {
    HarnessMessage::User {
        content: content.to_owned(),
        attachments: Vec::new(),
        included: None,
        message_id: None,
    }
}

async fn plugin_bus(server: &CallbackServer, options: RunOptions) -> Arc<HookBus> {
    plugin_bus_with_cancellation(server, options, None).await
}

async fn plugin_bus_with_cancellation(
    server: &CallbackServer,
    options: RunOptions,
    cancellation: Option<CancellationToken>,
) -> Arc<HookBus> {
    plugin_bus_with_context(server, options, cancellation, "turn-1").await
}

async fn plugin_bus_with_context(
    server: &CallbackServer,
    options: RunOptions,
    cancellation: Option<CancellationToken>,
    turn_id: &str,
) -> Arc<HookBus> {
    let plugin = RemoteCallbackPlugin::new(server.config(30));
    let bus = Arc::new(HookBus::new());
    let settings = Arc::new(Mutex::new(PluginSettingsStore::default()));
    let reporter = Arc::new(SinkReporter::new(RecordingDiagnosticSink::default()));
    let context = RemoteRunContext {
        session_id: "session-1".to_owned(),
        turn_id: turn_id.to_owned(),
        thread_id: "thread-1".to_owned(),
        run_scope: turn_id.to_owned(),
        options: Some(options),
    };
    let runtime = Arc::new(RemoteRuntime {
        context,
        cancellation,
    });
    PluginHost::run(&[], &[&plugin], &bus, settings, reporter, runtime)
        .expect("remote plugin setup");
    bus
}

#[tokio::test]
async fn plugin_decisions_after_payloads_and_fail_closed_errors_are_real_http() {
    let server = CallbackServer::start().await;
    let options = make_options(1);
    let bus = plugin_bus(&server, options).await;

    let continued = bus
        .emit(LifecycleEvent::TurnBefore, turn_before_payload())
        .await;
    assert_eq!(continued.decision, Some(TurnDecision::Continue));
    assert_eq!(continued.error, None);

    server.set_mode("stop");
    let stopped = bus
        .emit(LifecycleEvent::TurnBefore, turn_before_payload())
        .await;
    assert_eq!(
        stopped.decision,
        Some(TurnDecision::Stop {
            reason: Some("critic-stop".to_owned())
        })
    );

    server.set_mode("replace");
    let replaced = bus
        .emit(LifecycleEvent::TurnBefore, turn_before_payload())
        .await;
    assert_eq!(replaced.transcript, Some(vec![user("replacement")]));

    server.set_mode("continue");
    let after = bus
        .emit(
            LifecycleEvent::TurnAfter,
            Payload::TurnAfter(TurnAfterPayload {
                run: run_lifecycle(),
                message: user("answer"),
            }),
        )
        .await;
    assert_eq!(after.error, None);

    let tool_after = bus
        .emit(
            LifecycleEvent::ToolAfter,
            Payload::ToolAfter(ToolAfterPayload {
                run: run_lifecycle(),
                call: typecrate_harness::contract::HarnessToolCall {
                    id: "call-1".to_owned(),
                    name: "story_0".to_owned(),
                    arguments: "{}".to_owned(),
                },
                call_id: "call-1".to_owned(),
                content: "refusal".to_owned(),
                is_error: false,
                outcome: HarnessToolOutcome::Completed,
                duration_ms: 4,
                result_ok: Some(false),
            }),
        )
        .await;
    assert_eq!(tool_after.error, None);

    let requests = server.requests();
    let before_request = requests
        .iter()
        .find(|capture| capture.body["event"] == "turn.before")
        .expect("turn.before callback");
    assert_eq!(before_request.body["request"]["turnId"], json!("turn-1"));
    let after_request = requests
        .iter()
        .find(|capture| capture.body["event"] == "turn.after")
        .expect("turn.after callback");
    assert_eq!(
        after_request.body["request"]["run"]["agent"],
        json!("primary")
    );
    assert_eq!(
        after_request.body["request"]["run"]["turnId"],
        json!("turn-1")
    );
    assert_eq!(after_request.body["request"]["run"]["depth"], json!(1));
    assert_eq!(
        after_request.body["result"]["message"]["content"],
        json!("answer")
    );
    assert_eq!(after_request.body["correlation"]["story"], json!("story-4"));
    let tool_request = requests
        .iter()
        .find(|capture| capture.body["event"] == "tool.after")
        .expect("tool.after callback");
    assert_eq!(tool_request.body["request"]["call"]["id"], json!("call-1"));
    assert_eq!(
        tool_request.body["request"]["run"]["turnId"],
        json!("turn-1")
    );
    assert_eq!(tool_request.body["result"]["result_ok"], json!(false));
    assert_eq!(tool_request.body["result"]["is_error"], json!(false));

    server.set_mode("error");
    let after_error = bus
        .emit(
            LifecycleEvent::TurnAfter,
            Payload::TurnAfter(TurnAfterPayload {
                run: run_lifecycle(),
                message: user("answer"),
            }),
        )
        .await;
    assert_eq!(after_error.error.as_deref(), Some("critic-policy"));

    server.set_mode("invalid");
    let invalid = bus
        .emit(LifecycleEvent::TurnBefore, turn_before_payload())
        .await;
    assert!(
        invalid
            .error
            .as_deref()
            .unwrap_or_default()
            .contains("cannot parse")
    );

    server.set_mode("error");
    let policy_error = bus
        .emit(LifecycleEvent::TurnBefore, turn_before_payload())
        .await;
    assert_eq!(policy_error.error.as_deref(), Some("critic-policy"));

    server.set_mode("timeout");
    let before = server.requests().len();
    let timeout = bus
        .emit(LifecycleEvent::TurnBefore, turn_before_payload())
        .await;
    assert!(timeout.error.is_some());
    assert_eq!(server.requests().len(), before + 1);
}

#[tokio::test]
async fn plugin_transport_http_error_is_not_a_successful_verdict() {
    let server = CallbackServer::start().await;
    server.set_mode("http-error");
    let bus = plugin_bus(&server, make_options(1)).await;
    let outcome = bus
        .emit(LifecycleEvent::TurnBefore, turn_before_payload())
        .await;
    assert!(
        outcome
            .error
            .as_deref()
            .unwrap_or_default()
            .contains("HTTP 502")
    );
}

#[tokio::test]
async fn lifecycle_callbacks_honor_the_exact_run_cancellation_token() {
    let server = CallbackServer::start().await;
    let signal = CancellationToken::new();
    signal.cancel();
    let bus = plugin_bus_with_cancellation(&server, make_options(1), Some(signal)).await;
    let outcome = bus
        .emit(LifecycleEvent::TurnBefore, turn_before_payload())
        .await;
    assert_eq!(
        outcome.error.as_deref(),
        Some("Remote callback was cancelled.")
    );
    assert_eq!(server.requests().len(), 0);
}

#[tokio::test]
async fn native_result_budget_null_media_and_required_verdict_are_preserved() {
    let server = CallbackServer::start().await;
    let options = make_options(1);

    server.set_mode("null-value");
    let runtime = RemoteToolRuntime::new(
        native_runtime(),
        Some(server.config(1_000)),
        options.clone(),
    );
    let null = runtime.execute(tool_context("story_0", &options)).await;
    assert!(null.ok);
    assert_eq!(
        null.content, "",
        "native null serializes as an empty tool answer"
    );
    assert_eq!(null.result_ok, Some(true));

    server.set_mode("media-value");
    let media = runtime.execute(tool_context("story_0", &options)).await;
    assert!(media.ok);
    assert_eq!(media.content, "body");
    assert_eq!(
        media.panels,
        Some(json!([{
            "id":"p","slot":"right","title":"T",
            "blocks":[{"type":"text","text":"hi"}]
        }]))
    );
    assert_eq!(media.attachments.len(), 1);
    assert_eq!(media.attachments[0].id, "dl-1");
    assert_eq!(media.result_ok, Some(true));

    server.set_mode("media-over-cap");
    let over_cap = runtime.execute(tool_context("story_0", &options)).await;
    assert!(!over_cap.ok);
    assert_eq!(
        over_cap.error.as_deref(),
        Some("Tool \"story_0\" failed: attachments may contain at most 4 entries; received 5.")
    );
    assert_eq!(over_cap.result_ok, Some(true));

    server.set_mode("large-value");
    let large = runtime.execute(tool_context("story_0", &options)).await;
    assert!(!large.ok, "the native 32 KiB refusal must fail the call");
    assert_eq!(
        large.result_ok,
        Some(true),
        "the raw verdict survives native refusal"
    );
    assert!(large.error.as_deref().unwrap_or_default().contains("32768"));

    server.set_mode("missing-result-ok");
    let missing = runtime.execute(tool_context("story_0", &options)).await;
    assert!(!missing.ok);
    assert_eq!(
        missing.error.as_deref(),
        Some("Remote callback result_ok must be a boolean.")
    );

    server.set_mode("wrong-result-ok");
    let wrong = runtime.execute(tool_context("story_0", &options)).await;
    assert!(!wrong.ok);
    assert_eq!(
        wrong.error.as_deref(),
        Some("Remote callback result_ok must be a boolean.")
    );
}

#[tokio::test]
async fn callback_response_bound_redirect_and_bearer_are_enforced() {
    let server = CallbackServer::start().await;
    let options = make_options(1);
    let runtime = RemoteToolRuntime::new(
        native_runtime(),
        Some(server.config(1_000)),
        options.clone(),
    );

    server.set_mode("oversize");
    let oversized = runtime.execute(tool_context("story_0", &options)).await;
    assert!(!oversized.ok);
    assert!(
        oversized
            .error
            .as_deref()
            .unwrap_or_default()
            .contains("exceeds")
    );

    let mut redirect = server.config(1_000);
    redirect.url = redirect.url.replace("/callback", "/redirect");
    let error = typecrate_harness::remote_callback::post_json(&redirect, &json!({}), None)
        .await
        .expect_err("redirect is not followed outside loopback");
    assert!(error.contains("HTTP 302"));

    let mut missing_bearer = server.config(1_000);
    missing_bearer.token = None;
    assert!(missing_bearer.validate().is_err());
    let mut external = server.config(1_000);
    external.url = "http://example.com/callback".to_owned();
    assert!(external.validate().is_err());
}

#[tokio::test]
async fn after_hooks_reject_empty_scalar_false_and_malformed_acknowledgements() {
    for mode in [
        "after-empty",
        "after-scalar",
        "after-false",
        "after-malformed",
    ] {
        let server = CallbackServer::start().await;
        server.set_mode(mode);
        let bus = plugin_bus(&server, make_options(1)).await;
        let after = bus
            .emit(
                LifecycleEvent::TurnAfter,
                Payload::TurnAfter(TurnAfterPayload {
                    run: run_lifecycle(),
                    message: user("answer"),
                }),
            )
            .await;
        assert!(
            after.error.is_some(),
            "{mode} must fail closed instead of acknowledging success"
        );
        let tool_after = bus
            .emit(
                LifecycleEvent::ToolAfter,
                Payload::ToolAfter(ToolAfterPayload {
                    run: run_lifecycle(),
                    call: typecrate_harness::contract::HarnessToolCall {
                        id: "call-1".to_owned(),
                        name: "story_0".to_owned(),
                        arguments: "{}".to_owned(),
                    },
                    call_id: "call-1".to_owned(),
                    content: "refusal".to_owned(),
                    is_error: false,
                    outcome: HarnessToolOutcome::Completed,
                    duration_ms: 4,
                    result_ok: Some(false),
                }),
            )
            .await;
        assert!(
            tool_after.error.is_some(),
            "{mode} must fail closed for tool.after too"
        );
    }
}

#[tokio::test]
async fn noop_is_a_true_noop_and_does_not_clear_an_earlier_stop() {
    for mode in [
        "noop",
        "noop-empty",
        "noop-ack",
        "noop-result-null",
        "before-noop-ok-result-null",
    ] {
        let server = CallbackServer::start().await;
        server.set_mode(mode);
        let bus = plugin_bus(&server, make_options(1)).await;
        let noop = bus
            .emit(LifecycleEvent::TurnBefore, turn_before_payload())
            .await;
        assert_eq!(noop.decision, None, "{mode}");
        assert_eq!(noop.error, None, "{mode}");

        let mut round =
            typecrate_harness::plugin::event::Contribution::with_decision(TurnDecision::Stop {
                reason: Some("native-stop".to_owned()),
            });
        round.merge(&noop);
        assert_eq!(
            round.decision,
            Some(TurnDecision::Stop {
                reason: Some("native-stop".to_owned())
            }),
            "{mode} must not clear the earlier decision"
        );
    }
}

#[tokio::test]
async fn lifecycle_callbacks_refuse_a_different_turn_instead_of_guessing_the_newest() {
    let server = CallbackServer::start().await;
    let bus = plugin_bus(&server, make_options(1)).await;
    let mut payload = turn_before_payload();
    let Payload::TurnBefore(before) = &mut payload else {
        unreachable!("the fixture is a turn.before payload")
    };
    before.turn_id = "turn-2".to_owned();
    let outcome = bus.emit(LifecycleEvent::TurnBefore, payload).await;
    assert!(
        outcome
            .error
            .as_deref()
            .unwrap_or_default()
            .contains("could not resolve exact turn \"turn-2\"")
    );
    assert_eq!(server.requests().len(), 0);
}

#[tokio::test]
async fn native_control_opt_out_filters_declarations_and_guessed_execution() {
    let server = CallbackServer::start().await;
    let mut options = make_options(1);
    options.allowed_tools = Some(vec![
        "story_0".to_owned(),
        "delegate".to_owned(),
        "toolCancel".to_owned(),
        "threadFork".to_owned(),
        "threadSend".to_owned(),
    ]);

    // The default remains the old bridge: every explicitly allowed native control is offered and
    // executes natively even though the remote snapshot is narrow.
    let default_runtime = RemoteToolRuntime::new(
        Arc::new(NativeDouble) as Arc<dyn ToolRuntime>,
        Some(server.config(1_000)),
        options.clone(),
    );
    let default_names = default_runtime
        .declarations(&ToolPolicy::default())
        .into_iter()
        .map(|declaration| declaration.name)
        .collect::<Vec<_>>();
    assert_eq!(
        default_names,
        vec![
            "delegate",
            "toolCancel",
            "threadFork",
            "threadSend",
            "story_0"
        ]
    );
    for name in ["delegate", "toolCancel", "threadFork", "threadSend"] {
        let outcome = default_runtime.execute(tool_context(name, &options)).await;
        assert!(outcome.ok, "{name} keeps its default native ownership");
        assert_eq!(outcome.content, name);
    }
    assert_eq!(server.requests().len(), 0);

    let mut restricted = options.clone();
    restricted.allow_native_controls = false;
    let runtime = RemoteToolRuntime::new(
        Arc::new(NativeDouble) as Arc<dyn ToolRuntime>,
        Some(server.config(1_000)),
        restricted.clone(),
    );
    let restricted_names = runtime
        .declarations(&ToolPolicy::default())
        .into_iter()
        .map(|declaration| declaration.name)
        .collect::<Vec<_>>();
    assert_eq!(restricted_names, vec!["story_0"]);

    for name in ["delegate", "toolCancel", "threadFork", "threadSend"] {
        let outcome = runtime.execute(tool_context(name, &restricted)).await;
        let expected = format!(
            "Tool \"{name}\" is outside this run's scope. Allowed: story_0, delegate, toolCancel, threadFork, threadSend."
        );
        assert!(!outcome.ok, "{name} must not reach the native registry");
        assert_eq!(outcome.error.as_deref(), Some(expected.as_str()));
    }

    // A manual/guessed call uses the same run gate; it cannot bypass the opt-out by reaching the
    // native registry directly.
    let mut guessed = tool_context("threadSend", &restricted);
    guessed.origin = ToolCallOrigin::Manual;
    let outcome = runtime.execute(guessed).await;
    assert!(!outcome.ok);
    assert_eq!(
        outcome.error.as_deref(),
        Some(
            "Tool \"threadSend\" is outside this run's scope. Allowed: story_0, delegate, toolCancel, threadFork, threadSend."
        )
    );
    assert_eq!(server.requests().len(), 0);
}

#[tokio::test]
async fn remote_delegate_stays_host_owned_when_native_controls_are_opted_out() {
    let server = CallbackServer::start().await;
    let mut options = make_options(1);
    options.allow_native_controls = false;
    options.allowed_tools = Some(vec!["story_0".to_owned(), "delegate".to_owned()]);
    options.remote_tools.push(ToolDecl {
        name: "delegate".to_owned(),
        description: "storyline-delegate".to_owned(),
        parameters: None,
    });
    let runtime = RemoteToolRuntime::new(
        Arc::new(NativeDouble) as Arc<dyn ToolRuntime>,
        Some(server.config(1_000)),
        options.clone(),
    );

    let offered = runtime.declarations(&ToolPolicy::default());
    assert_eq!(
        offered
            .iter()
            .map(|declaration| declaration.name.as_str())
            .collect::<Vec<_>>(),
        vec!["delegate", "story_0"]
    );
    assert_eq!(offered[0].description, "storyline-delegate");

    let delegated = runtime.execute(tool_context("delegate", &options)).await;
    assert!(delegated.ok);
    assert_eq!(delegated.result_ok, Some(false));
    assert_eq!(server.requests().len(), 1);
    assert_eq!(server.requests()[0].body["name"], json!("delegate"));
}

#[tokio::test]
async fn declaration_collisions_and_scoped_native_controls_have_explicit_owners() {
    let server = CallbackServer::start().await;
    let mut options = make_options(1);
    options.allowed_tools = Some(vec!["story_0".to_owned(), "delegate".to_owned()]);
    options.remote_tools.push(ToolDecl {
        name: "delegate".to_owned(),
        description: "storyline-delegate".to_owned(),
        parameters: None,
    });
    for name in ["toolCancel", "threadFork", "threadSend"] {
        options.remote_tools.push(ToolDecl {
            name: name.to_owned(),
            description: format!("remote-{name}"),
            parameters: None,
        });
    }

    let runtime = RemoteToolRuntime::new(
        Arc::new(NativeDouble) as Arc<dyn ToolRuntime>,
        Some(server.config(1_000)),
        options.clone(),
    );
    let offered = runtime.declarations(&ToolPolicy::default());
    let names = offered
        .iter()
        .map(|declaration| declaration.name.as_str())
        .collect::<Vec<_>>();
    let mut unique = names.clone();
    unique.sort_unstable();
    unique.dedup();
    assert_eq!(unique.len(), names.len(), "one declaration per name");
    assert!(names.contains(&"delegate"));
    assert!(names.contains(&"toolCancel"));
    assert!(names.contains(&"threadFork"));
    assert!(names.contains(&"threadSend"));
    assert!(!names.contains(&"story_1"));
    assert_eq!(
        offered
            .iter()
            .find(|declaration| declaration.name == "delegate")
            .map(|declaration| declaration.description.as_str()),
        Some("storyline-delegate")
    );
    for name in ["toolCancel", "threadFork", "threadSend"] {
        assert_eq!(
            offered
                .iter()
                .find(|declaration| declaration.name == name)
                .map(|declaration| declaration.description.as_str()),
            Some(match name {
                "toolCancel" => "native-toolCancel",
                "threadFork" => "native-threadFork",
                _ => "native-threadSend",
            })
        );
    }

    for name in ["toolCancel", "threadFork", "threadSend"] {
        let outcome = runtime.execute(tool_context(name, &options)).await;
        assert!(outcome.ok, "{name} must execute natively");
        assert_eq!(outcome.content, name);
    }
    assert_eq!(server.requests().len(), 0, "native controls never use HTTP");

    let delegated = runtime.execute(tool_context("delegate", &options)).await;
    assert!(delegated.ok);
    assert_eq!(delegated.result_ok, Some(false));
    assert_eq!(server.requests().len(), 1);
    assert_eq!(server.requests()[0].body["name"], json!("delegate"));
}

#[test]
fn turn_before_ok_false_and_malformed_successes_are_rejected() {
    for response in [
        json!({"ok":false,"decision":"continue"}),
        json!({"ok":false,"result":null}),
        json!({"ok":true,"result":{"ok":false,"decision":"continue"}}),
        json!({"ok":true,"decision":{"action":"continue","ok":false}}),
        json!({"ok":false,"decision":"stop","transcript":[{"role":"user","content":"discarded"}]}),
        json!("not-an-object"),
        json!({"ok":"true"}),
        json!({"ok":true,"result":42}),
        json!({"ok":true,"decision":"replace","transcript":[]}),
        json!({"ok":true,"transcript":"not-a-list"}),
        json!({"ok":true,"unknown":true}),
    ] {
        assert!(
            typecrate_harness::remote_callback::turn_decision_from_response(&response).is_none(),
            "{response} must fail closed"
        );
    }
}

#[test]
fn turn_before_transcript_and_messages_are_independent_of_decision() {
    let transcript = json!([{"role":"user","content":"remote-transcript"}]);
    for response in [
        json!({"ok":true,"transcript":transcript.clone()}),
        json!({"ok":true,"messages":transcript.clone()}),
        json!({"ok":true,"result":{"transcript":transcript.clone()}}),
        json!({"ok":true,"decision":null,"result":{"transcript":transcript.clone()}}),
    ] {
        let contribution =
            typecrate_harness::remote_callback::turn_decision_from_response(&response)
                .expect("a transcript-only success");
        assert_eq!(contribution.decision, None);
        assert_eq!(
            contribution.transcript,
            Some(vec![user("remote-transcript")])
        );
        assert_eq!(contribution.error, None);
    }

    for (action, expected) in [
        ("continue", TurnDecision::Continue),
        ("stop", TurnDecision::Stop { reason: None }),
        ("pause", TurnDecision::Pause { reason: None }),
    ] {
        let contribution = typecrate_harness::remote_callback::turn_decision_from_response(
            &json!({"ok":true,"result":{"decision":action},"transcript":transcript.clone()}),
        )
        .expect("a decision plus transcript");
        assert_eq!(contribution.decision, Some(expected));
        assert_eq!(
            contribution.transcript,
            Some(vec![user("remote-transcript")])
        );
    }

    let mixed = typecrate_harness::remote_callback::turn_decision_from_response(
        &json!({"ok":true,"decision":"continue","result":{"transcript":transcript.clone()}}),
    )
    .expect("an outer decision with a nested transcript");
    assert_eq!(mixed.decision, Some(TurnDecision::Continue));
    assert_eq!(mixed.transcript, Some(vec![user("remote-transcript")]));

    let replaced = typecrate_harness::remote_callback::turn_decision_from_response(
        &json!({"ok":true,"result":{"decision":{"action":"replace","transcript":transcript}}}),
    )
    .expect("a non-empty canonical replace");
    assert_eq!(
        replaced.decision,
        Some(TurnDecision::Replace {
            transcript: vec![user("remote-transcript")],
        })
    );
    assert_eq!(replaced.transcript, Some(vec![user("remote-transcript")]));
}

#[tokio::test]
async fn turn_before_http_caller_enforces_fail_closed_and_both_transcript_aliases() {
    for mode in [
        "before-ok-false",
        "before-ok-false-result-null",
        "before-malformed",
    ] {
        let server = CallbackServer::start().await;
        server.set_mode(mode);
        let bus = plugin_bus(&server, make_options(1)).await;
        let outcome = bus
            .emit(LifecycleEvent::TurnBefore, turn_before_payload())
            .await;
        assert!(outcome.error.is_some(), "{mode} must fail closed");
        assert_eq!(outcome.decision, None, "{mode}");

        let mut round = Contribution::with_decision(TurnDecision::Stop {
            reason: Some("native-stop".to_owned()),
        });
        round.merge(&outcome);
        assert_eq!(
            round.decision,
            Some(TurnDecision::Stop {
                reason: Some("native-stop".to_owned()),
            }),
            "{mode} must not clear the earlier native Stop"
        );
        assert!(round.error.is_some(), "{mode}");
    }

    let server = CallbackServer::start().await;
    let bus = plugin_bus(&server, make_options(1)).await;
    server.set_mode("before-transcript-only");
    let transcript_only = bus
        .emit(LifecycleEvent::TurnBefore, turn_before_payload())
        .await;
    assert_eq!(transcript_only.decision, None);
    assert_eq!(
        transcript_only.transcript,
        Some(vec![user("remote-transcript")])
    );
    assert_eq!(transcript_only.error, None);

    server.set_mode("before-decision-transcript");
    let decision_and_transcript = bus
        .emit(LifecycleEvent::TurnBefore, turn_before_payload())
        .await;
    assert_eq!(
        decision_and_transcript.decision,
        Some(TurnDecision::Continue)
    );
    assert_eq!(
        decision_and_transcript.transcript,
        Some(vec![user("remote-messages")])
    );
    assert_eq!(decision_and_transcript.error, None);
}

#[tokio::test]
async fn remote_media_is_validated_by_the_native_attachment_grammar() {
    let server = CallbackServer::start().await;
    let options = make_options(1);
    let runtime = RemoteToolRuntime::new(
        native_runtime(),
        Some(server.config(1_000)),
        options.clone(),
    );

    for (mode, expected) in [
        ("media-bad-marker", "marker must match"),
        ("media-bad-id", "id must be"),
        ("media-bad-base64", "canonical base64"),
        ("media-bad-mime", "not valid for kind"),
        ("media-bad-size", "size is 7, but its data decodes to 8"),
        ("media-bad-signature", "magic signature mismatch"),
    ] {
        server.set_mode(mode);
        let outcome = runtime.execute(tool_context("story_0", &options)).await;
        assert!(!outcome.ok, "{mode} must fail the remote call");
        assert_eq!(outcome.result_ok, Some(true), "{mode}");
        assert!(
            outcome
                .error
                .as_deref()
                .unwrap_or_default()
                .contains(expected),
            "{mode}: {:?}",
            outcome.error
        );
    }
}

#[tokio::test]
async fn legacy_empty_turn_id_uses_the_explicit_exact_active_callback_path() {
    let server = CallbackServer::start().await;
    let bus = plugin_bus_with_context(&server, make_options(1), None, "").await;
    let mut payload = turn_before_payload();
    let Payload::TurnBefore(before) = &mut payload else {
        unreachable!("the fixture is a turn.before payload")
    };
    before.turn_id = String::new();

    let outcome = bus.emit(LifecycleEvent::TurnBefore, payload).await;
    assert_eq!(outcome.decision, Some(TurnDecision::Continue));
    assert_eq!(outcome.error, None);
    assert_eq!(server.requests().len(), 1);
}

#[test]
fn default_remote_lookup_does_not_wildcard_an_empty_legacy_turn_id() {
    let mut runtime = RemoteRuntime {
        context: RemoteRunContext {
            session_id: "session-1".to_owned(),
            turn_id: String::new(),
            thread_id: "thread-1".to_owned(),
            run_scope: String::new(),
            options: None,
        },
        cancellation: None,
    };

    assert!(
        runtime
            .current_remote_run_for_turn("thread-1", "turn-1")
            .is_none(),
        "an empty returned id is not a wildcard"
    );
    assert_eq!(
        runtime
            .current_remote_run_for_turn("thread-1", "")
            .map(|context| context.turn_id),
        Some(String::new()),
        "the empty-requested-id form is the explicit legacy exact-active path"
    );
    runtime.context.turn_id = "newest-turn".to_owned();
    assert!(
        runtime
            .current_remote_run_for_turn("thread-1", "")
            .is_none(),
        "an ID-bearing newest row is never guessed for a legacy empty request"
    );
    assert!(
        runtime.continuation_remote_run("thread-1").is_none(),
        "a legacy newest-turn lookup is not an exact continuation"
    );
}
