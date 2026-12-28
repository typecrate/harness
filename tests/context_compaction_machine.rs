//! T24 / W12b — THE COMPACTION MACHINE: the trigger ladder's every leg, the overflow ladder, the
//! exclude writer over the real inclusion writes, the range finalize + the continuation nudge, the
//! anchored estimator, and the settings the machine reads.
//!
//! TypeScript authority (read off `packages/underload/harness`, never observed from this build):
//! `src/engine/plugins/context-compaction.plugin.ts` — the ladder (`:2400-2660`), the overflow arm
//! (`:3085-3175`), `executeCompaction` (`:1044-1160`), `finalizeInRequest` (`:2263`),
//! `finalizeOnIdle` (`:2337`) + the nudge send (`:2963`), and `core/context-estimate.ts`'s
//! anchored leg. The pure halves (trigger math, retention, shrink, overflow detection) are pinned
//! in `src/core_pruning.rs`'s own tests; THIS file pins the machine over the real store.
//!
//! THE PATH UNDER TEST is the production one: `StoreTurnControls` (the store-backed round
//! controls) over a crafted conversation, the session's settings handle, and — for the completion
//! and abandon pins — the real lane pump through `Store::submit_queued`.

use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::Response;
use futures_util::future::BoxFuture;
use serde_json::{Map, Value, json};
use tokio_util::sync::CancellationToken;

use typecrate_harness::agents::AgentCatalogue;
use typecrate_harness::config::HarnessRuntimeSettings;
use typecrate_harness::contract::{
    CreateSessionRequest, HarnessEvent, HarnessMessage, HarnessToolOutcome, ProviderConfig,
    SubmitTaskRequest, ToolDecl, ToolSummary, TurnOutcome,
};
use typecrate_harness::core_pruning::{
    COMPACTION_MARKER, CONTINUATION_NUDGE, estimate_context_tokens, measure_request_floor,
    plan_summarize_request,
};
use typecrate_harness::events::EventHub;
use typecrate_harness::package_root;
use typecrate_harness::plugin::context::{ControlError, PluginRuntime, SendFuture, TurnControls};
use typecrate_harness::plugin::context_compaction::{ContextCompactionPlugin, PLUGIN_NAME};
use typecrate_harness::plugin::diagnostics::{DiagnosticEvent, DiagnosticReporter};
use typecrate_harness::plugin::event::{
    Contribution, LifecycleEvent, Payload, PendingTool, RunLifecycle, TurnAfterPayload,
    TurnBeforePayload,
};
use typecrate_harness::plugin::hooks::{HookBus, ModelRound, ModelRoundHook, ModelRoundOutcome};
use typecrate_harness::plugin::host::{Plugin, PluginHost};
use typecrate_harness::ports::{
    ToolExecCtx, ToolExecOutcome, ToolPolicy, ToolRuntime, TurnExecutor, TurnInput,
};
use typecrate_harness::projector::TurnProjectorFactory;
use typecrate_harness::registry::HarnessRegistry;
use typecrate_harness::store::actions::StoreTaskHost;
use typecrate_harness::store::plugin_runtime::{StorePluginRuntime, StoreTurnControls};
use typecrate_harness::store::{Store, StoreConfig};
use typecrate_harness::turn;

// ---------------------------------------------------------------------------
// The fixture: a crafted conversation on a disposable root
// ---------------------------------------------------------------------------

fn settings() -> HarnessRuntimeSettings {
    HarnessRuntimeSettings {
        base_url: "http://localhost:8800/providers/private/v1".to_owned(),
        api_key: String::new(),
        model: "merge/ds4-flash".to_owned(),
    }
}

static COUNTER: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

struct Fixture {
    directory: PathBuf,
    store: Arc<Store>,
}

impl Fixture {
    fn new(name: &str) -> Self {
        let sequence = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let directory = package_root::repo_root()
            .join("Temp")
            .join("typecrate-harness")
            .join("context-compaction-machine")
            .join(format!("{}-{sequence}-{name}", std::process::id()));

        let _ = std::fs::remove_dir_all(&directory);
        std::fs::create_dir_all(&directory).expect("a fixture directory is creatable");

        let executor = Arc::new(PromptEchoExecutor::new(false));
        let store = Arc::new(Store::open(
            StoreConfig::at(&directory),
            settings(),
            Arc::new(AgentCatalogue::builtin()),
            Arc::new(QuietRuntime),
            Arc::clone(&executor) as Arc<dyn TurnExecutor>,
            TurnProjectorFactory::new(),
            Arc::new(HarnessRegistry::shipped(&settings(), Vec::new())),
            Arc::new(EventHub::new()),
            Some(Arc::new(StoreTaskHost::new())),
        ));

        Self { directory, store }
    }

    async fn session(&self) -> String {
        let response = self
            .store
            .create_session(&CreateSessionRequest {
                harness: "instruct".to_owned(),
                title: None,
                settings: None,
            })
            .await
            .expect("a shipped preset creates a session");

        serde_json::from_value::<typecrate_harness::contract::SessionResponse>(response)
            .expect("a session answer is a session resource")
            .session
            .session
            .id
    }

    async fn thread(&self, id: &str, agent: &str) -> String {
        let (payload, _revision) = self
            .store
            .create_thread(id, &json!({"agent": agent, "origin": "host"}))
            .await
            .expect("a roster member opens a conversation");

        payload["thread"]["id"]
            .as_str()
            .expect("the create answer carries a roster row")
            .to_owned()
    }

    fn put(&self, id: &str, thread: &str, messages: Vec<HarnessMessage>) {
        let document = serde_json::to_value(&messages).expect("a transcript serializes");
        let mut inner = self.store.lock();

        let (_receipt, mut outcome) = self
            .store
            .put_transcript(
                &mut inner,
                id,
                thread,
                &typecrate_harness::contract::UpdateThreadTranscriptRequest {
                    messages: document,
                    if_revision: None,
                },
            )
            .expect("a valid document is installed");

        self.store
            .commit(&inner, id, &mut outcome)
            .expect("the write is durable");
    }

    fn transcript(&self, id: &str, thread: &str) -> Vec<HarnessMessage> {
        self.store
            .thread_messages(id, thread)
            .expect("the conversation exists")
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

/// A tool runtime with an empty catalogue: these tests run no tools.
struct QuietRuntime;

impl ToolRuntime for QuietRuntime {
    fn declarations(&self, _policy: &ToolPolicy) -> Vec<ToolDecl> {
        Vec::new()
    }

    fn summaries(&self) -> Vec<ToolSummary> {
        Vec::new()
    }

    fn catalogue_summaries(&self) -> Vec<ToolSummary> {
        Vec::new()
    }

    fn detail(&self, _name: &str) -> Option<typecrate_harness::contract::ToolDetail> {
        None
    }

    fn execute(&self, _ctx: ToolExecCtx) -> BoxFuture<'static, ToolExecOutcome> {
        Box::pin(async {
            ToolExecOutcome {
                result_ok: None,
                ok: true,
                content: String::new(),
                panels: None,
                media: None,
                attachments: Vec::new(),
                error: None,
                duration_ms: 0,
            }
        })
    }
}

/// The pump executor: the prompt rides the transcript as the executor appends it, then one
/// tool-free assistant answer (the summarize pass's shape) — or the scripted failure.
struct PromptEchoExecutor {
    fail: bool,
}

impl PromptEchoExecutor {
    fn new(fail: bool) -> Self {
        Self { fail }
    }
}

impl TurnExecutor for PromptEchoExecutor {
    fn run(&self, input: TurnInput) -> BoxFuture<'static, TurnOutcome> {
        let fail = self.fail;
        let emit = Arc::clone(&input.emit);
        let mut messages = input.transcript.clone();

        messages.push(HarnessMessage::User {
            content: input.prompt.clone(),
            attachments: input.attachments.clone(),
            included: None,
            message_id: None,
        });

        if !fail {
            messages.push(HarnessMessage::Assistant {
                content: "## Objective\n- the answer".to_owned(),
                tool_calls: Vec::new(),
                reasoning: None,
                included: None,
                reasoning_included: None,
                message_id: None,
            });
        }

        Box::pin(async move {
            if fail {
                return TurnOutcome {
                    usage: None,
                    error: Some("the scripted provider failed".to_owned()),
                    cancelled: false,
                    messages: Vec::new(),
                    stop_reason: None,
                    unused_steering: Vec::new(),
                };
            }

            emit(HarnessEvent::Text {
                agent: "instruct".to_owned(),
                delta: "the answer".to_owned(),
                thread: None,
            });

            TurnOutcome {
                usage: None,
                error: None,
                cancelled: false,
                messages,
                stop_reason: None,
                unused_steering: Vec::new(),
            }
        })
    }
}

// ---------------------------------------------------------------------------
// The transcript crafts
// ---------------------------------------------------------------------------

fn user(content: &str) -> HarnessMessage {
    HarnessMessage::User {
        content: content.to_owned(),
        attachments: Vec::new(),
        included: None,
        message_id: None,
    }
}

fn call(id: &str, name: &str, arguments: &str) -> typecrate_harness::contract::HarnessToolCall {
    typecrate_harness::contract::HarnessToolCall {
        id: id.to_owned(),
        name: name.to_owned(),
        arguments: arguments.to_owned(),
    }
}

fn assistant_calls(
    text: &str,
    calls: Vec<typecrate_harness::contract::HarnessToolCall>,
) -> HarnessMessage {
    HarnessMessage::Assistant {
        content: text.to_owned(),
        tool_calls: calls,
        reasoning: None,
        included: None,
        reasoning_included: None,
        message_id: None,
    }
}

fn tool(call_id: &str, text: &str, outcome: Option<HarnessToolOutcome>) -> HarnessMessage {
    HarnessMessage::Tool {
        content: text.to_owned(),
        tool_call_id: call_id.to_owned(),
        name: "read".to_owned(),
        attachments: Vec::new(),
        outcome,
        included: None,
        message_id: None,
    }
}

/// The superseded-failure transcript: one failed `read` unit a later success answers, far enough
/// from the tail that a zero horizon reaches it. The failed result is 1000 chars (~250 tokens),
/// so the default 200-token floor clears.
fn superseded_transcript() -> Vec<HarnessMessage> {
    vec![
        user("go"),
        assistant_calls("reading", vec![call("call-1", "read", r#"{"path":"a"}"#)]),
        tool(
            "call-1",
            &"x".repeat(1_000),
            Some(HarnessToolOutcome::Failed),
        ),
        assistant_calls("retrying", vec![call("call-2", "read", r#"{"path":"a"}"#)]),
        tool("call-2", "fine", None),
        user("more"),
    ]
}

/// The superseded craft plus a filler entry: over the 1,000 ceiling's effective limit (500) by
/// a honest margin, for the tests whose SUBJECT is the writer rather than the trigger.
fn over_limit_transcript() -> Vec<HarnessMessage> {
    let mut transcript = superseded_transcript();
    transcript.push(user(&"f".repeat(1_100)));
    transcript
}

/// A plain conversation of `entries` user messages of `chars` each (the size knob).
fn sized_transcript(entries: usize, chars: usize) -> Vec<HarnessMessage> {
    (0..entries)
        .map(|index| {
            user(&format!(
                "{} {}",
                "m".repeat(chars.saturating_sub(2)),
                index
            ))
        })
        .collect()
}

// ---------------------------------------------------------------------------
// The probe, the host, and the round driver
// ---------------------------------------------------------------------------

#[derive(Default)]
struct Probe {
    events: Mutex<Vec<DiagnosticEvent>>,
}

impl Probe {
    fn messages(&self) -> Vec<String> {
        self.events
            .lock()
            .expect("the probe is uncontended")
            .iter()
            .map(|event| event.message.clone())
            .collect()
    }

    fn count(&self, needle: &str) -> usize {
        self.messages()
            .iter()
            .filter(|message| message.contains(needle))
            .count()
    }

    /// The `data` block of the LAST report whose message contains `needle`.
    fn data_of(&self, needle: &str) -> Option<Map<String, Value>> {
        self.events
            .lock()
            .expect("the probe is uncontended")
            .iter()
            .rev()
            .find(|event| event.message.contains(needle))
            .and_then(|event| event.data.clone())
    }
}

impl DiagnosticReporter for Probe {
    fn report(&self, event: DiagnosticEvent) {
        self.events
            .lock()
            .expect("the probe is uncontended")
            .push(event);
    }
}

/// The `data` block of the LAST report whose message contains `needle`, as a JSON value - the
/// shape the TS pins read (`expect(fake.diagnostics[0].data).toEqual({...})`).
fn data_value(probe: &Probe, needle: &str) -> Option<Value> {
    probe.data_of(needle).map(Value::Object)
}

/// The runtime with a CHOSEN agent model (the per-model resolution leg) over the store-backed one.
struct ModelRuntime {
    inner: StorePluginRuntime,
    model: Option<String>,
}

impl ModelRuntime {
    fn new(store: Arc<Store>, session: &str, model: Option<&str>) -> Self {
        Self {
            inner: StorePluginRuntime::new(store, session),
            model: model.map(str::to_owned),
        }
    }
}

impl PluginRuntime for ModelRuntime {
    fn agent_model(&self, _agent: &str) -> Option<String> {
        self.model.clone()
    }

    fn async_pending(&self) -> Vec<PendingTool> {
        self.inner.async_pending()
    }

    fn context_lane(&self, thread_id: &str) -> Option<u64> {
        self.inner.context_lane(thread_id)
    }

    fn set_context_lane(&self, thread_id: &str, lane: u64) {
        self.inner.set_context_lane(thread_id, lane);
    }

    fn try_set_context_lane(&self, thread_id: &str, lane: u64) -> Result<(), ControlError> {
        self.inner.try_set_context_lane(thread_id, lane)
    }

    fn thread_exists(&self, thread_id: &str) -> bool {
        self.inner.thread_exists(thread_id)
    }

    fn thread_send(&self, thread_id: &str, input: &str) -> SendFuture {
        self.inner.thread_send(thread_id, input)
    }
}

struct Installed {
    bus: Arc<HookBus>,
    plugin: ContextCompactionPlugin,
}

fn install(store: &Arc<Store>, runtime: Arc<dyn PluginRuntime>, probe: &Arc<Probe>) -> Installed {
    let bus = Arc::new(HookBus::new());
    let plugin = ContextCompactionPlugin::new();
    let builtins: [&dyn Plugin; 1] = [&plugin];
    let none: [&dyn Plugin; 0] = [];

    PluginHost::run(
        &builtins,
        &none,
        &bus,
        store.plugin_settings_handle(),
        Arc::clone(probe) as Arc<dyn DiagnosticReporter>,
        runtime,
    )
    .expect("the shipped compaction policy installs");

    Installed { bus, plugin }
}

fn patch(store: &Arc<Store>, entries: &[(&str, Value)]) {
    let map: Map<String, Value> = entries
        .iter()
        .map(|(key, value)| ((*key).to_owned(), value.clone()))
        .collect();

    store
        .update_plugin_settings(PLUGIN_NAME, &map)
        .expect("the patch is a declared, in-bounds value");
}

/// One production `turn.before` round over a crafted conversation: the store-backed controls, the
/// entry estimate the production round computes, and the payload the pump would have sent.
#[allow(clippy::too_many_arguments)]
async fn round(
    bus: &HookBus,
    store: &Arc<Store>,
    session: &str,
    thread: &str,
    agent: &str,
    iteration: u64,
    branch: Option<&str>,
    transcript: &[HarnessMessage],
) -> Contribution {
    let prompt = HarnessMessage::User {
        content: "continue".to_owned(),
        attachments: Vec::new(),
        included: None,
        message_id: None,
    };

    let mut projected = transcript.to_vec();
    projected.push(prompt.clone());

    let controls = Arc::new(StoreTurnControls::new(
        Arc::clone(store),
        session,
        thread,
        "Answer briefly.".to_owned(),
        prompt,
        transcript.to_vec(),
    )) as Arc<dyn TurnControls>;

    let estimate = estimate_context_tokens(&projected, &["Answer briefly.".to_owned()]);

    let payload = Payload::TurnBefore(TurnBeforePayload {
        turn_id: "turn-1".to_owned(),
        thread_id: thread.to_owned(),
        agent: agent.to_owned(),
        iteration,
        actor_key: format!("thread:{thread}"),
        branch_id: branch.map(str::to_owned),
        thread_status: None,
        estimated_tokens: estimate,
    });

    bus.emit_with(LifecycleEvent::TurnBefore, payload, controls)
        .await
}

// ---------------------------------------------------------------------------
// The scripted provider (the wire-omission pin's transport)
// ---------------------------------------------------------------------------

struct Provider {
    answers: Mutex<VecDeque<String>>,
    seen: Mutex<Vec<Value>>,
}

async fn handle(State(state): State<Arc<Provider>>, request: axum::Json<Value>) -> Response {
    state
        .seen
        .lock()
        .expect("the request lock is uncontended")
        .push(request.0);

    let body = {
        let mut queue = state
            .answers
            .lock()
            .expect("the answer lock is uncontended");

        if queue.len() > 1 {
            queue.pop_front().expect("a non-empty queue")
        } else {
            queue.front().cloned().unwrap_or_default()
        }
    };

    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "text/event-stream")
        .body(axum::body::Body::from(body))
        .expect("a response made from a script")
}

async fn provider(answers: Vec<String>) -> (String, Arc<Provider>) {
    let state = Arc::new(Provider {
        answers: Mutex::new(VecDeque::from(answers)),
        seen: Mutex::new(Vec::new()),
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("an ephemeral port is available");
    let address = listener.local_addr().expect("a bound address");
    let served = Arc::clone(&state);

    tokio::spawn(async move {
        let app = axum::Router::new()
            .route("/chat/completions", axum::routing::post(handle))
            .with_state(served);

        axum::serve(listener, app)
            .await
            .expect("the scripted listener serves");
    });

    (format!("http://{address}"), state)
}

fn answered(text: &str) -> String {
    let mut body = format!(
        "data: {}\n\n",
        serde_json::to_string(&json!({"choices": [{"delta": {"content": text}}]}))
            .expect("a frame serializes")
    );

    body.push_str(&format!(
        "data: {}\n\n",
        serde_json::to_string(&json!({
            "choices": [{"delta": {}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2}
        }))
        .expect("a frame serializes")
    ));
    body.push_str("data: [DONE]\n\n");

    body
}

/// Runs one bare turn against the scripted provider with the given seed transcript.
async fn wire_run(
    transcript: Vec<HarnessMessage>,
    answers: Vec<String>,
) -> (TurnOutcome, Vec<Value>) {
    wire_run_with_bus(transcript, answers, None).await
}

/// The same bare run with an optional production model-round bus.
async fn wire_run_with_bus(
    transcript: Vec<HarnessMessage>,
    answers: Vec<String>,
    bus: Option<Arc<HookBus>>,
) -> (TurnOutcome, Vec<Value>) {
    let (base, state) = provider(answers).await;

    let input = TurnInput {
        run_options: None,
        remote_callback: None,
        session_id: "session-1".to_owned(),
        turn_id: "turn-1".to_owned(),
        index: 0,
        prompt: "go".to_owned(),
        append_prompt: true,
        thread_id: String::new(),
        agent: Default::default(),
        agent_runs: None,
        agent_ledger: None,
        system_instruction: "Answer briefly.".to_owned(),
        transcript,
        tools: vec![],
        provider: ProviderConfig {
            base_url: base,
            api_key: Some("secret-key".to_owned()),
            model: "model-of-the-hour".to_owned(),
            headers: Default::default(),
            sampling: None,
        },
        attachments: vec![],
        signal: CancellationToken::new(),
        steering: None,
        cwd: std::env::current_dir().unwrap_or_default(),
        emit: Arc::new(|_event| {}),
        tool_runtime: Arc::new(QuietRuntime),
        action_host: None,
        task_host: None,
        browser_host: None,
        tool_ledger: None,
        tool_discovery: None,
        max_iterations: 4,
        scheduler: typecrate_harness::scheduler::RunBoard::new(),
        plugin_bus: bus,
        delegation: None,
        run_seed: None,
    };

    let outcome = turn::AgentExecutor::new().run(input).await;
    let seen = state.seen.lock().expect("the lock").clone();

    (outcome, seen)
}

/// A model-round writer used to prove the executor, not the pump, owns every round. It adds one
/// request-only marker and never changes canonical history.
#[derive(Default)]
struct RoundProbe {
    iterations: Mutex<Vec<u64>>,
}

impl ModelRoundHook for RoundProbe {
    fn dispatch(
        &self,
        _bus: Arc<HookBus>,
        round: ModelRound,
    ) -> BoxFuture<'static, ModelRoundOutcome> {
        self.iterations
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(round.iteration);

        Box::pin(async move {
            let marker = HarnessMessage::User {
                content: "__request_only_probe__".to_owned(),
                attachments: Vec::new(),
                included: None,
                message_id: None,
            };
            let index = round
                .projection
                .iter()
                .take_while(|message| matches!(message, HarnessMessage::System { .. }))
                .count();
            let mut request = round.projection.clone();
            request.insert(index, marker);

            ModelRoundOutcome {
                contribution: Contribution::nothing(),
                request_transcript: request,
                canonical_transcript: None,
            }
        })
    }
}

fn tool_answer() -> String {
    let mut body = format!(
        "data: {}\n\n",
        serde_json::to_string(&json!({"choices": [{
            "delta": {"tool_calls": [{
                "index": 0,
                "id": "call-1",
                "type": "function",
                "function": {"name": "probe", "arguments": "{}"}
            }]},
            "finish_reason": "tool_calls"
        }], "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2}}))
        .expect("the tool frame serializes")
    );
    body.push_str("data: [DONE]\n\n");
    body
}

#[tokio::test]
async fn the_executor_dispatches_every_model_round_without_committing_request_shaping() {
    let probe = Arc::new(RoundProbe::default());
    let bus = Arc::new(HookBus::new());
    let after = Arc::new(Mutex::new(Vec::<(String, usize)>::new()));
    let after_probe = Arc::clone(&after);
    bus.on_sync(
        "turn.after",
        move |call| {
            if let Payload::TurnAfter(payload) = &call.payload {
                let entry = match &payload.message {
                    HarnessMessage::Assistant {
                        content,
                        tool_calls,
                        ..
                    } => (content.clone(), tool_calls.len()),
                    _ => ("unexpected role".to_owned(), 0),
                };
                after_probe
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .push(entry);
            }

            Ok(Contribution::nothing())
        },
        Default::default(),
    )
    .expect("the assistant boundary probe registers");
    bus.set_model_round_hook(probe.clone());

    let (outcome, seen) = wire_run_with_bus(
        vec![HarnessMessage::User {
            content: "seed".to_owned(),
            attachments: Vec::new(),
            included: None,
            message_id: None,
        }],
        vec![tool_answer(), answered("done")],
        Some(bus),
    )
    .await;

    assert_eq!(
        probe
            .iterations
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone(),
        vec![1, 2]
    );
    assert_eq!(seen.len(), 2);
    assert_eq!(
        after
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone(),
        vec![(String::new(), 1), ("done".to_owned(), 0)],
        "every committed assistant round emits turn.after before terminal settlement"
    );
    for request in seen {
        assert!(
            request["messages"]
                .as_array()
                .expect("provider messages")
                .iter()
                .any(|message| message["content"] == "__request_only_probe__")
        );
    }
    assert!(
        !outcome.messages.iter().any(|message| match message {
            HarnessMessage::User { content, .. } => content == "__request_only_probe__",
            _ => false,
        }),
        "the request-only marker never enters the committed transcript"
    );
}

// ---------------------------------------------------------------------------
// The ladder's legs
// ---------------------------------------------------------------------------

#[tokio::test]
async fn rule_zero_the_switch_off_stops_everything_and_rule_four_and_five_skip_their_rounds() {
    let fixture = Fixture::new("rules-0-4-5");
    let session = fixture.session().await;
    let thread = fixture.thread(&session, "instruct").await;
    let transcript = over_limit_transcript();

    fixture.put(&session, &thread, transcript.clone());

    let probe = Arc::new(Probe::default());
    let runtime: Arc<dyn PluginRuntime> = Arc::new(StorePluginRuntime::new(
        Arc::clone(&fixture.store),
        &session,
    ));
    let installed = install(&fixture.store, Arc::clone(&runtime), &probe);

    patch(&fixture.store, &[("contextLimit", json!(1_000))]);

    // Rule 4: the compactor's own agent is never compacted, however large the estimate.
    let outcome = round(
        &installed.bus,
        &fixture.store,
        &session,
        &thread,
        "summarizer",
        1,
        None,
        &transcript,
    )
    .await;

    assert_eq!(outcome, Contribution::nothing());
    assert_eq!(fixture.transcript(&session, &thread), transcript);

    // Rule 5: a branch round never triggers - its transcript is ephemeral.
    let outcome = round(
        &installed.bus,
        &fixture.store,
        &session,
        &thread,
        "instruct",
        1,
        Some("branch-1"),
        &transcript,
    )
    .await;

    assert_eq!(outcome, Contribution::nothing());
    assert_eq!(fixture.transcript(&session, &thread), transcript);

    // Rule 0: the stored switch off stops the same round that would otherwise fire.
    patch(&fixture.store, &[("enabled", json!(false))]);

    let outcome = round(
        &installed.bus,
        &fixture.store,
        &session,
        &thread,
        "instruct",
        1,
        None,
        &transcript,
    )
    .await;

    assert_eq!(outcome, Contribution::nothing());
    assert_eq!(fixture.transcript(&session, &thread), transcript);
    assert!(probe.messages().is_empty());
}

#[tokio::test]
async fn the_per_model_limit_replaces_the_global_ceiling_and_the_window_caps_it() {
    let fixture = Fixture::new("per-model");
    let session = fixture.session().await;
    let thread = fixture.thread(&session, "instruct").await;

    // ~1,000 tokens of conversation: over a 1,000 ceiling (effective 500), under a 512,000
    // per-model limit's effective 85,000, under an 8,192 window's effective 4,096, and over a
    // 2,000 window's effective 1,000.
    let transcript = sized_transcript(10, 400);
    fixture.put(&session, &thread, transcript.clone());

    let probe = Arc::new(Probe::default());
    let runtime: Arc<dyn PluginRuntime> = Arc::new(ModelRuntime::new(
        Arc::clone(&fixture.store),
        &session,
        Some("m1"),
    ));
    let installed = install(&fixture.store, runtime, &probe);

    patch(&fixture.store, &[("contextLimit", json!(1_000))]);

    // NO per-model entry: the global ceiling binds and the round FIRES.
    let _outcome = round(
        &installed.bus,
        &fixture.store,
        &session,
        &thread,
        "instruct",
        1,
        None,
        &transcript,
    )
    .await;

    assert_eq!(
        installed.plugin.pended(),
        vec![thread.clone()],
        "the global ceiling fires the pass"
    );

    // The net clears the in-flight pass between rounds (the production pump does this at the run
    // terminal; the bus-level driver does it by hand).
    let clear = |installed: &Installed| {
        let bus = Arc::clone(&installed.bus);
        let thread = thread.clone();
        async move {
            bus.emit(
                LifecycleEvent::RunFailed,
                Payload::RunFailed {
                    run: RunLifecycle {
                        turn_id: "turn-1".to_owned(),
                        thread_id: Some(thread),
                        agent: "instruct".to_owned(),
                        depth: 1,
                        input: "continue".to_owned(),
                    },
                    error: "the run's own rollback removed the instruction".to_owned(),
                },
            )
            .await;
        }
    };

    clear(&installed).await;
    fixture.put(&session, &thread, transcript.clone());

    // THE LIMIT OVERRIDE replaces contextLimit for THIS model: 512,000's effective 85,000 is
    // above the estimate, so the same round is under the limit and fires nothing.
    patch(
        &fixture.store,
        &[("modelLimits", json!(r#"{"m1": {"limit": 512000}}"#))],
    );

    let _outcome = round(
        &installed.bus,
        &fixture.store,
        &session,
        &thread,
        "instruct",
        2,
        None,
        &transcript,
    )
    .await;

    assert!(
        installed.plugin.pended().is_empty(),
        "the override lifted the round"
    );

    // THE WINDOW CAPS: an 8,192 window's effective 4,096 still sits above the estimate.
    clear(&installed).await;
    fixture.put(&session, &thread, transcript.clone());

    patch(
        &fixture.store,
        &[(
            "modelLimits",
            json!(r#"{"m1": {"limit": 512000, "window": 8192}}"#),
        )],
    );

    let _outcome = round(
        &installed.bus,
        &fixture.store,
        &session,
        &thread,
        "instruct",
        3,
        None,
        &transcript,
    )
    .await;

    assert!(
        installed.plugin.pended().is_empty(),
        "the window still caps above"
    );

    // A 2,000 window BINDS below the estimate: its effective 1,000 is crossed, and the round
    // fires - the window caps, never raises, and a small window is the binding fact.
    clear(&installed).await;
    fixture.put(&session, &thread, transcript.clone());

    patch(
        &fixture.store,
        &[(
            "modelLimits",
            json!(r#"{"m1": {"limit": 512000, "window": 2000}}"#),
        )],
    );

    let _outcome = round(
        &installed.bus,
        &fixture.store,
        &session,
        &thread,
        "instruct",
        4,
        None,
        &transcript,
    )
    .await;

    assert_eq!(
        installed.plugin.pended(),
        vec![thread],
        "the window binds below"
    );
}

#[tokio::test]
async fn the_headroom_buffer_moves_the_firing_point_below_the_ceiling() {
    let fixture = Fixture::new("headroom");
    let session = fixture.session().await;
    let thread = fixture.thread(&session, "instruct").await;

    // The DEFAULT ceiling (200,000) with the default ratio (0.15): the buffer is 30,000, so the
    // firing point is 170,000 - not the ceiling.
    let probe = Arc::new(Probe::default());
    let runtime: Arc<dyn PluginRuntime> = Arc::new(StorePluginRuntime::new(
        Arc::clone(&fixture.store),
        &session,
    ));
    let installed = install(&fixture.store, Arc::clone(&runtime), &probe);

    // 169,999 estimated tokens: under the EFFECTIVE limit (170,000), so nothing fires.
    let short = sized_transcript(1, 4 * 169_999 - 23);
    fixture.put(&session, &thread, short.clone());

    let outcome = round(
        &installed.bus,
        &fixture.store,
        &session,
        &thread,
        "instruct",
        1,
        None,
        &short,
    )
    .await;

    assert_eq!(outcome, Contribution::nothing());
    assert!(installed.plugin.pended().is_empty());

    // Growth past the buffer: the pass fires - at 170,000, not at 200,000.
    let long = sized_transcript(1, 4 * 170_002 - 23);
    fixture.put(&session, &thread, long.clone());

    let outcome = round(
        &installed.bus,
        &fixture.store,
        &session,
        &thread,
        "instruct",
        2,
        None,
        &long,
    )
    .await;

    assert_eq!(outcome, Contribution::nothing());
    assert_eq!(installed.plugin.pended(), vec![thread]);
}

#[tokio::test]
async fn the_min_tokens_floor_refuses_a_trivial_pass_and_the_dead_run_guard_blocks_a_hostile_one() {
    let fixture = Fixture::new("floors");
    let session = fixture.session().await;
    let thread = fixture.thread(&session, "instruct").await;
    let transcript = over_limit_transcript();

    fixture.put(&session, &thread, transcript.clone());

    let probe = Arc::new(Probe::default());
    let runtime: Arc<dyn PluginRuntime> = Arc::new(StorePluginRuntime::new(
        Arc::clone(&fixture.store),
        &session,
    ));
    let installed = install(&fixture.store, Arc::clone(&runtime), &probe);

    patch(&fixture.store, &[("contextLimit", json!(1_000))]);

    // THE minTokens FLOOR: a 100,000-token floor refuses the ~545-token round outright.
    patch(&fixture.store, &[("minTokens", json!(100_000))]);

    let outcome = round(
        &installed.bus,
        &fixture.store,
        &session,
        &thread,
        "instruct",
        1,
        None,
        &transcript,
    )
    .await;

    assert_eq!(outcome, Contribution::nothing());
    assert!(installed.plugin.pended().is_empty());

    // THE DEAD-RUN GUARD lives in its own fixture: an instruction block larger than the ceiling
    // makes the request's floor unreachable, so the pass reports once per size instead of buying
    // a guaranteed refusal.
    let hostile = Fixture::new("dead-run");
    let hostile_session = hostile.session().await;
    let hostile_thread = hostile.thread(&hostile_session, "instruct").await;
    let hostile_transcript = over_limit_transcript();

    hostile.put(
        &hostile_session,
        &hostile_thread,
        hostile_transcript.clone(),
    );

    let hostile_probe = Arc::new(Probe::default());
    let hostile_runtime: Arc<dyn PluginRuntime> = Arc::new(StorePluginRuntime::new(
        Arc::clone(&hostile.store),
        &hostile_session,
    ));
    let hostile_installed = install(&hostile.store, hostile_runtime, &hostile_probe);

    patch(&hostile.store, &[("contextLimit", json!(1_000))]);

    // An 8,000-character instruction block is ~2,000 tokens of the request's floor - above the
    // 1,000 ceiling, so the transcript cannot explain the request and the pass refuses.
    let instruction = "x".repeat(8_000);

    let _outcome = round_with_instruction(
        &hostile_installed.bus,
        &hostile.store,
        &hostile_session,
        &hostile_thread,
        &hostile_transcript,
        &instruction,
    )
    .await;

    assert_eq!(
        hostile_probe.count("refusing to compact"),
        1,
        "the dead run reports ONCE: {}",
        hostile_probe.messages().join(" | ")
    );

    // ONE REPORT PER SIZE: the same size again says nothing; growth past the 5% margin says it
    // again (the latch re-arms on exactly Rule 3's margin).
    let _outcome = round_with_instruction(
        &hostile_installed.bus,
        &hostile.store,
        &hostile_session,
        &hostile_thread,
        &hostile_transcript,
        &instruction,
    )
    .await;

    assert_eq!(hostile_probe.count("refusing to compact"), 1);

    let grown = [hostile_transcript.clone(), sized_transcript(1, 400)].concat();

    let _outcome = round_with_instruction(
        &hostile_installed.bus,
        &hostile.store,
        &hostile_session,
        &hostile_thread,
        &grown,
        &instruction,
    )
    .await;

    assert_eq!(hostile_probe.count("refusing to compact"), 2);
}

// ---------------------------------------------------------------------------
// The writers
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_exclude_writer_withholds_each_member_and_the_next_request_omits_them() {
    let fixture = Fixture::new("exclude");
    let session = fixture.session().await;
    let thread = fixture.thread(&session, "instruct").await;
    let transcript = over_limit_transcript();

    fixture.put(&session, &thread, transcript.clone());

    let probe = Arc::new(Probe::default());
    let runtime: Arc<dyn PluginRuntime> = Arc::new(StorePluginRuntime::new(
        Arc::clone(&fixture.store),
        &session,
    ));
    let installed = install(&fixture.store, Arc::clone(&runtime), &probe);

    patch(
        &fixture.store,
        &[
            ("contextLimit", json!(1_000)),
            ("mode", json!("exclude")),
            ("safetyTurns", json!(0)),
        ],
    );

    let outcome = round(
        &installed.bus,
        &fixture.store,
        &session,
        &thread,
        "instruct",
        1,
        None,
        &transcript,
    )
    .await;

    assert_eq!(outcome, Contribution::nothing());

    // THE WRITE SET: the failed unit's leader AND its result, and nothing else. The plan's
    // members are [1, 2]; the resolver unit (3, 4), the standalones (0, 6) and the prompt stay
    // sent.
    let after = fixture.transcript(&session, &thread);
    let flags: Vec<Option<bool>> = after
        .iter()
        .map(|message| match message {
            HarnessMessage::User { included, .. }
            | HarnessMessage::Assistant { included, .. }
            | HarnessMessage::Tool { included, .. }
            | HarnessMessage::System { included, .. } => *included,
        })
        .collect();

    assert_eq!(
        flags,
        vec![None, Some(false), Some(false), None, None, None, None]
    );

    // THE REPORT: one line naming the pruned unit and what answered it.
    assert_eq!(probe.count("withheld 1 superseded tool unit(s)"), 1);

    // THE NEXT REQUEST: the wire omits the withheld result's content - its slot carries the
    // `withheld` placeholder (the W12a projection's own arm), and the failed 1,000-char body is
    // gone from what the provider is asked to send.
    let (_outcome, seen) = wire_run(after.clone(), vec![answered("ok")]).await;
    let messages = seen[0]["messages"]
        .as_array()
        .cloned()
        .expect("a messages array");
    let contents: Vec<String> = messages
        .iter()
        .filter_map(|message| message["content"].as_str().map(str::to_owned))
        .collect();

    assert!(
        !contents.iter().any(|content| content.len() == 1_000),
        "the 1,000-char failed result is withheld: {contents:?}"
    );

    // The writer withheld the WHOLE unit (leader first, then every result), so the request
    // carries neither the failed call's turn nor its result - no half-withheld placeholder slot,
    // just the surviving entries: go, the retry call, its answer, more, the filler, the prompt.
    assert_eq!(
        contents,
        vec![
            "Answer briefly.",
            "go",
            "retrying",
            "fine",
            "more",
            &"f".repeat(1_100),
            "go"
        ],
        "the wire is the transcript minus the pruned unit, plus the prompt: {contents:?}"
    );
}

#[tokio::test]
async fn the_exclude_floor_and_the_safety_horizon_are_read_from_the_settings() {
    let fixture = Fixture::new("exclude-settings");
    let session = fixture.session().await;
    let thread = fixture.thread(&session, "instruct").await;
    let transcript = over_limit_transcript();

    fixture.put(&session, &thread, transcript.clone());

    let probe = Arc::new(Probe::default());
    let runtime: Arc<dyn PluginRuntime> = Arc::new(StorePluginRuntime::new(
        Arc::clone(&fixture.store),
        &session,
    ));
    let installed = install(&fixture.store, Arc::clone(&runtime), &probe);

    patch(
        &fixture.store,
        &[
            ("contextLimit", json!(1_000)),
            ("mode", json!("exclude")),
            ("safetyTurns", json!(0)),
        ],
    );

    // THE FLOOR: the ~275-token saving under a 100,000 floor is withheld whole - the diagnostic
    // says so, and no flag moves.
    patch(&fixture.store, &[("minTokens", json!(100_000))]);

    let outcome = round(
        &installed.bus,
        &fixture.store,
        &session,
        &thread,
        "instruct",
        1,
        None,
        &transcript,
    )
    .await;

    assert_eq!(outcome, Contribution::nothing());
    assert_eq!(probe.count("under the 100000 minTokens floor"), 1);
    assert_eq!(fixture.transcript(&session, &thread), transcript);

    // THE HORIZON: with the floor back, a safety horizon of 5 protects the candidate (the grown
    // transcript holds 6 units and the candidate sits at unit index 1; first_protected 1 puts it
    // behind the line); at 0 it is reachable. Each round grows the transcript past the 25-token
    // re-trigger margin, so the cooldown never masks the horizon leg.
    patch(
        &fixture.store,
        &[("minTokens", json!(200)), ("safetyTurns", json!(5))],
    );

    let grown = [transcript.clone(), sized_transcript(1, 400)].concat();
    fixture.put(&session, &thread, grown.clone());

    let outcome = round(
        &installed.bus,
        &fixture.store,
        &session,
        &thread,
        "instruct",
        2,
        None,
        &grown,
    )
    .await;

    assert_eq!(outcome, Contribution::nothing());
    assert_eq!(probe.count("withheld 1 superseded tool unit(s)"), 0);

    patch(&fixture.store, &[("safetyTurns", json!(0))]);

    let wider = [grown.clone(), sized_transcript(1, 400)].concat();
    fixture.put(&session, &thread, wider.clone());

    let outcome = round(
        &installed.bus,
        &fixture.store,
        &session,
        &thread,
        "instruct",
        3,
        None,
        &wider,
    )
    .await;

    assert_eq!(outcome, Contribution::nothing());
    assert_eq!(probe.count("withheld 1 superseded tool unit(s)"), 1);
}

// ---------------------------------------------------------------------------
// The overflow machine
// ---------------------------------------------------------------------------

/// Eight pairable units (an assistant turn plus a 230-char result each): pass A clips nothing
/// (230 <= 240), and pass B's drops are net-negative (a ~120-token unit against a ~87-token
/// digest step), so every rung's figure is strictly smaller than the rung above - the regime the
/// no-progress gate exists to detect NOT firing.
fn ladder_transcript() -> Vec<HarnessMessage> {
    let mut transcript = Vec::new();

    for index in 0..8 {
        transcript.push(assistant_calls(
            "reading",
            vec![call(&format!("call-{index}"), "read", r#"{"path":"a"}"#)],
        ));
        transcript.push(tool(&format!("call-{index}"), &"t".repeat(230), None));
    }

    transcript
}

#[tokio::test]
async fn an_overflow_refusal_arms_the_rung_the_ladder_walks_and_the_give_up_ends_it() {
    let fixture = Fixture::new("overflow");
    let session = fixture.session().await;
    let thread = fixture.thread(&session, "instruct").await;

    // ~510 tokens under a 100,000 ceiling: the armed rounds fire on the OVERFLOW alone (the
    // estimate is far under the effective limit - armed outranks Rule 2).
    let transcript = ladder_transcript();
    fixture.put(&session, &thread, transcript.clone());

    let probe = Arc::new(Probe::default());
    let runtime: Arc<dyn PluginRuntime> = Arc::new(StorePluginRuntime::new(
        Arc::clone(&fixture.store),
        &session,
    ));
    let installed = install(&fixture.store, Arc::clone(&runtime), &probe);

    patch(&fixture.store, &[("contextLimit", json!(100_000))]);

    let run = RunLifecycle {
        turn_id: "turn-1".to_owned(),
        thread_id: Some(thread.clone()),
        agent: "instruct".to_owned(),
        depth: 1,
        input: "continue".to_owned(),
    };

    // THE ARM: an overflow-coded refusal (this crate's transport reports the bare
    // `HTTP {status}: {detail}` shape) clears the watermark and arms rung 0. The arm report
    // NAMES the rung the next pass will send (TS's `context-compaction.test.ts:1748-1762`).
    installed
        .bus
        .emit(
            LifecycleEvent::RunFailed,
            Payload::RunFailed {
                run: run.clone(),
                error: "HTTP 413: the request is too large".to_owned(),
            },
        )
        .await;

    assert_eq!(probe.count("refused for size"), 1);
    assert_eq!(
        data_value(&probe, "refused for size"),
        Some(json!({
            "mode": "summarize",
            "threadId": thread,
            "hook": "run.failed",
            "stage": "overflow",
            "rung": 1,
            "ladder": 4,
            "ratio": 0.85,
            "exhausted": false,
        })),
        "the first refusal arms rung 1 at 0.85"
    );

    // THE FIGURES, derived from the same planner the machine reads rather than hardcoded: the
    // live estimate, the request floor, the rung budgets and the rung plans all come out of
    // `core_pruning` over the same projection the round measures.
    let mut projected = transcript.clone();
    projected.push(user("continue"));

    let tokens = estimate_context_tokens(&projected, &["Answer briefly.".to_owned()]);
    let floor = measure_request_floor(&projected, tokens);
    let rung_budget = |ratio: f64| (floor + (tokens - floor).max(0.0) * ratio).floor().max(1.0);

    let instruction = typecrate_harness::plugins::system_prompt_of(PLUGIN_NAME)
        .expect("the shipped catalogue carries the instruction");
    let plan_at =
        |target: f64| plan_summarize_request(&projected, tokens, Some(target), instruction);

    // THE FIRST ARMED PASS: over the limit by the arm alone, and the request goes out cut to
    // the first rung - the shrink report's target is the rung budget, exact.
    let _outcome = round(
        &installed.bus,
        &fixture.store,
        &session,
        &thread,
        "instruct",
        1,
        None,
        &transcript,
    )
    .await;

    assert_eq!(installed.plugin.pended(), vec![thread.clone()]);
    assert_eq!(
        probe
            .data_of("could not refuse")
            .and_then(|data| data.get("target").cloned()),
        Some(json!(rung_budget(0.85))),
        "rung 0's target is exact"
    );

    // THE BASELINE the no-progress gate judges the next rung against: the figure rung 0
    // actually SENT (and the provider then refused).
    let refused = plan_at(rung_budget(0.85)).sent_tokens;

    // The phase is `compacting`; the refusal abandons it (the net lifts the park) and arms
    // rung 2 at 0.7.
    installed
        .bus
        .emit(
            LifecycleEvent::RunFailed,
            Payload::RunFailed {
                run: run.clone(),
                error: "HTTP 400: This model's maximum context length is 8192 tokens".to_owned(),
            },
        )
        .await;

    assert_eq!(probe.count("abandoned its summarize pass"), 1);
    assert!(
        installed.plugin.pended().is_empty(),
        "the abandon gave the lane back"
    );
    assert_eq!(
        data_value(&probe, "refused for size"),
        Some(json!({
            "mode": "summarize",
            "threadId": thread,
            "hook": "run.failed",
            "stage": "overflow",
            "rung": 2,
            "ladder": 4,
            "ratio": 0.7,
            "exhausted": false,
        })),
        "the second refusal arms rung 2 at 0.7"
    );

    // THE SECOND ARMED PASS hits the NO-PROGRESS GATE: this transcript's rungs bottom out -
    // rung 1's plan cannot come back smaller than the figure rung 0 sent and was refused at,
    // so the ladder stops HERE, without a park, without a committed instruction and without a
    // provider round trip (TS's `context-compaction.test.ts:2287-2360`).
    let _outcome = round(
        &installed.bus,
        &fixture.store,
        &session,
        &thread,
        "instruct",
        2,
        None,
        &transcript,
    )
    .await;

    let rung_one = plan_at(rung_budget(0.7));
    assert!(
        rung_one.sent_tokens >= refused,
        "the gate's condition holds on this transcript: {} vs {}",
        rung_one.sent_tokens,
        refused
    );

    assert_eq!(
        data_value(&probe, "stopped the shrink ladder"),
        Some(json!({
            "mode": "summarize",
            "threadId": thread,
            "stage": "no-progress",
            "rung": 2,
            "ladder": 4,
            "target": rung_budget(0.7),
            "from": refused,
            "to": rung_one.sent_tokens,
            "floorTokens": rung_one.floor,
            "exhausted": true,
        })),
        "the gate names the rung, the target and both figures"
    );
    assert_eq!(installed.plugin.spent(), vec![thread.clone()]);

    // THE GIVE-UP: the gate's stop cleared the rung, so a FRESH refusal re-arms at rung 0 -
    // five refusals with no dispatch between them walk a fresh ladder and the fifth exhausts
    // it into the give-up set.
    for _ in 0..5 {
        installed
            .bus
            .emit(
                LifecycleEvent::RunFailed,
                Payload::RunFailed {
                    run: run.clone(),
                    error: "HTTP 400: prompt is too long".to_owned(),
                },
            )
            .await;
    }

    assert_eq!(installed.plugin.spent(), vec![thread.clone()]);
    assert_eq!(probe.count("compaction stops reacting"), 1);
    assert_eq!(
        data_value(&probe, "refused for size"),
        Some(json!({
            "mode": "summarize",
            "threadId": thread,
            "hook": "run.failed",
            "stage": "overflow",
            "rung": 4,
            "ladder": 4,
            "ratio": 0.0,
            "exhausted": true,
        })),
        "the fifth refusal exhausts the ladder"
    );

    // A SPENT ladder is not armed: with the rung cleared, the same under-limit round no longer
    // fires (Rule 2 owns it again), and the pass count never moved past the first armed pass.
    installed
        .bus
        .emit(
            LifecycleEvent::RunFailed,
            Payload::RunFailed {
                run: run.clone(),
                error: "the run's own rollback removed the instruction".to_owned(),
            },
        )
        .await;

    let _outcome = round(
        &installed.bus,
        &fixture.store,
        &session,
        &thread,
        "instruct",
        3,
        None,
        &transcript,
    )
    .await;

    assert!(installed.plugin.pended().is_empty());
    assert_eq!(
        probe.count("could not refuse"),
        1,
        "only the first armed pass shrank"
    );
    assert_eq!(probe.count(&format!("parked thread {thread}")), 1);
}

/// T28/W14a — THE DIRECT PIN for `turn.after`'s ladder reset (`turnAfter`,
/// `context-compaction.plugin.ts:2808-2925`): a tool-free assistant answer RESETS the overflow
/// ladder — the provider ANSWERED a request that arrived whole, so the next refusal arms rung 1
/// again instead of advancing. The overflow test above exercises the rung CLEAR only through the
/// no-progress gate; this pins the reset leg itself (`setup_turn_after`, `:2818-2830`).
#[tokio::test]
async fn the_tool_free_answer_resets_the_overflow_ladder() {
    let fixture = Fixture::new("ladder-reset");
    let session = fixture.session().await;
    let thread = fixture.thread(&session, "instruct").await;

    let transcript = ladder_transcript();
    fixture.put(&session, &thread, transcript.clone());

    let probe = Arc::new(Probe::default());
    let runtime: Arc<dyn PluginRuntime> = Arc::new(StorePluginRuntime::new(
        Arc::clone(&fixture.store),
        &session,
    ));
    let installed = install(&fixture.store, Arc::clone(&runtime), &probe);

    patch(&fixture.store, &[("contextLimit", json!(100_000))]);

    let run = RunLifecycle {
        turn_id: "turn-1".to_owned(),
        thread_id: Some(thread.clone()),
        agent: "instruct".to_owned(),
        depth: 1,
        input: "continue".to_owned(),
    };

    // Arm rung 1, then the armed pass (the phase goes `compacting` — the reset leg only acts
    // inside it).
    installed
        .bus
        .emit(
            LifecycleEvent::RunFailed,
            Payload::RunFailed {
                run: run.clone(),
                error: "HTTP 413: the request is too large".to_owned(),
            },
        )
        .await;
    assert_eq!(
        data_value(&probe, "refused for size").and_then(|data| data.get("rung").cloned()),
        Some(json!(1)),
        "the first refusal arms rung 1"
    );

    let _outcome = round(
        &installed.bus,
        &fixture.store,
        &session,
        &thread,
        "instruct",
        1,
        None,
        &transcript,
    )
    .await;

    // THE ANSWER: a tool-free assistant message closes the `compacting` phase AND resets the
    // ladder (`turnAfter`).
    installed
        .bus
        .emit(
            LifecycleEvent::TurnAfter,
            Payload::TurnAfter(TurnAfterPayload {
                run: run.clone(),
                message: HarnessMessage::Assistant {
                    content: "## Objective\n- answered".to_owned(),
                    tool_calls: Vec::new(),
                    reasoning: None,
                    included: None,
                    reasoning_included: None,
                    message_id: None,
                },
            }),
        )
        .await;

    // The next refusal arms rung 1 AGAIN — without the reset leg it would have advanced to 2.
    installed
        .bus
        .emit(
            LifecycleEvent::RunFailed,
            Payload::RunFailed {
                run: run.clone(),
                error: "HTTP 413: the request is too large".to_owned(),
            },
        )
        .await;
    assert_eq!(
        data_value(&probe, "refused for size").and_then(|data| data.get("rung").cloned()),
        Some(json!(1)),
        "the answer reset the ladder: the next refusal starts at rung 1"
    );
}

// ---------------------------------------------------------------------------
// The completions
// ---------------------------------------------------------------------------

/// The session's diagnostic journal, as the session read projects it.
fn journal(store: &Arc<Store>, session: &str) -> Vec<Value> {
    store
        .lock()
        .session(session)
        .and_then(|state| state.record.plugin_diagnostics.clone())
        .unwrap_or_default()
}

fn journal_messages(store: &Arc<Store>, session: &str) -> Vec<String> {
    journal(store, session)
        .iter()
        .filter_map(|entry| entry["message"].as_str().map(str::to_owned))
        .collect()
}

#[tokio::test]
async fn the_finish_summarize_withholds_the_retained_head_and_sends_the_nudge_through_the_pump() {
    let fixture = Fixture::new("completion");
    let session = fixture.session().await;
    let thread = fixture.thread(&session, "instruct").await;

    let transcript = over_limit_transcript();
    fixture.put(&session, &thread, transcript.clone());

    patch(&fixture.store, &[("contextLimit", json!(1_000))]);

    // THE PRODUCTION PUMP: the summarize pass commits, the echo answer closes it, the idle hook
    // keeps the bump and SENDS the nudge, and the nudge's own boundary finalizes the range.
    let receipt = fixture
        .store
        .submit_queued(
            &session,
            SubmitTaskRequest {
                run_options: None,
                input: "continue the port".to_owned(),
                attachments: Vec::new(),
                references: Vec::new(),
                thread_id: Some(thread.clone()),
            },
        )
        .await
        .expect("the conversation accepts a submit");

    let _ = receipt;

    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let messages = fixture.transcript(&session, &thread);

        if messages
            .iter()
            .any(|message| matches!(message, HarnessMessage::User { content, .. } if content == CONTINUATION_NUDGE))
        {
            break;
        }

        assert!(
            tokio::time::Instant::now() < deadline,
            "the continuation nudge never reached the transcript: {:?}",
            fixture.transcript(&session, &thread)
        );

        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    }

    let after = fixture.transcript(&session, &thread);
    let instruction_index = after
        .iter()
        .position(|message| {
            matches!(
                message,
                HarnessMessage::User { content, .. } if content.starts_with(COMPACTION_MARKER)
            )
        })
        .expect("the instruction is committed");

    // THE RANGE: everything before the instruction is withheld; the instruction and the answer
    // are the retained head; the nudge (committed AFTER the answer by the continuation run) rides
    // the next pass's history, not this one's disable range.
    let flags: Vec<Option<bool>> = after
        .iter()
        .take(instruction_index)
        .map(|message| match message {
            HarnessMessage::User { included, .. }
            | HarnessMessage::Assistant { included, .. }
            | HarnessMessage::Tool { included, .. }
            | HarnessMessage::System { included, .. } => *included,
        })
        .collect();

    assert!(
        flags.iter().all(|flag| *flag == Some(false)),
        "the superseded range is withheld: {flags:?}"
    );

    // THE REPORT rides the session's own journal (the pump's bus reports there, not a test
    // probe), and the bump is kept.
    let messages = journal_messages(&fixture.store, &session);

    assert!(
        messages
            .iter()
            .any(|message| message.contains("compacted thread")),
        "the finalize reported: {messages:?}"
    );
    assert_eq!(
        fixture.store.thread_context_lane(&session, &thread),
        Ok(Some(1))
    );

    // ONE instruction: the finalize never re-commits. The nudge SHARES the instruction's marker
    // prefix (core_pruning's own note on the equality), so the count excludes it by equality.
    let instructions = after
        .iter()
        .filter(|message| {
            matches!(
                message,
                HarnessMessage::User { content, .. }
                    if content.starts_with(COMPACTION_MARKER) && content != CONTINUATION_NUDGE
            )
        })
        .count();

    assert_eq!(instructions, 1);
}

#[tokio::test]
async fn an_abandoned_pass_restores_the_lane_and_the_next_round_fires_again() {
    let fixture = Fixture::new("abandon");
    let session = fixture.session().await;
    let thread = fixture.thread(&session, "instruct").await;
    let transcript = over_limit_transcript();

    fixture.put(&session, &thread, transcript.clone());

    let probe = Arc::new(Probe::default());
    let runtime: Arc<dyn PluginRuntime> = Arc::new(StorePluginRuntime::new(
        Arc::clone(&fixture.store),
        &session,
    ));
    let installed = install(&fixture.store, Arc::clone(&runtime), &probe);

    patch(&fixture.store, &[("contextLimit", json!(1_000))]);

    let run = RunLifecycle {
        turn_id: "turn-1".to_owned(),
        thread_id: Some(thread.clone()),
        agent: "instruct".to_owned(),
        depth: 1,
        input: "continue".to_owned(),
    };

    // The pass commits, then the run FAILS without an answer: the net lifts the park, clears the
    // phase and gives the lane back.
    let outcome = round(
        &installed.bus,
        &fixture.store,
        &session,
        &thread,
        "instruct",
        1,
        None,
        &transcript,
    )
    .await;

    assert_eq!(outcome, Contribution::nothing());
    assert_eq!(installed.plugin.pended(), vec![thread.clone()]);

    installed
        .bus
        .emit(
            LifecycleEvent::RunFailed,
            Payload::RunFailed {
                run,
                error: "the run's own rollback removed the instruction".to_owned(),
            },
        )
        .await;

    assert_eq!(
        fixture.store.thread_context_lane(&session, &thread),
        Ok(None),
        "an abandoned pass gives the lane back"
    );
    assert!(installed.plugin.pended().is_empty());
    assert_eq!(probe.count("abandoned its summarize pass"), 1);

    // THE NEXT ROUND fires again: the phase is gone, and the watermark was recorded BEFORE the
    // action, so the regrowth margin is the only gate - the same size re-fires only past it.
    let grown = [transcript.clone(), sized_transcript(1, 400)].concat();

    let outcome = round(
        &installed.bus,
        &fixture.store,
        &session,
        &thread,
        "instruct",
        2,
        None,
        &grown,
    )
    .await;

    assert_eq!(outcome, Contribution::nothing());
    assert_eq!(
        installed.plugin.pended(),
        vec![thread],
        "the second pass fires"
    );
}

// ---------------------------------------------------------------------------
// The anchored estimator
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_provider_anchored_estimate_feeds_the_trigger_where_chars_over_four_would_not() {
    let fixture = Fixture::new("anchored");
    let session = fixture.session().await;
    let thread = fixture.thread(&session, "instruct").await;

    // ~200 tokens of plain transcript under a 4,000 ceiling: effective 2,000 (the buffer is
    // capped at half the ceiling), so the plain figure is far under.
    let transcript = sized_transcript(2, 400);
    fixture.put(&session, &thread, transcript.clone());

    let probe = Arc::new(Probe::default());
    let runtime: Arc<dyn PluginRuntime> = Arc::new(StorePluginRuntime::new(
        Arc::clone(&fixture.store),
        &session,
    ));
    let installed = install(&fixture.store, Arc::clone(&runtime), &probe);

    patch(&fixture.store, &[("contextLimit", json!(4_000))]);

    let mut projected = transcript.clone();
    projected.push(user("continue"));
    let plain = estimate_context_tokens(&projected, &["Answer briefly.".to_owned()]);

    assert!(
        plain < 2_000.0,
        "the craft is under the effective limit plain: {plain}"
    );

    // THE PLAIN ROUND: under the limit, nothing fires.
    let outcome = round(
        &installed.bus,
        &fixture.store,
        &session,
        &thread,
        "instruct",
        1,
        None,
        &transcript,
    )
    .await;

    assert_eq!(outcome, Contribution::nothing());
    assert!(installed.plugin.pended().is_empty());

    // THE ANCHORED ROUND: the same transcript, with the run's reported usage anchored - the
    // provider billed 2,500 for the prefix, so the live figure crosses the limit and fires.
    let anchored = round_with_anchor(
        &installed.bus,
        &fixture.store,
        &session,
        &thread,
        &transcript,
        typecrate_harness::core_pruning::ContextTokenAnchor {
            tokens: 2_500.0,
            chars: 0.0,
        },
    )
    .await;

    assert_eq!(anchored, Contribution::nothing());
    assert_eq!(
        installed.plugin.pended(),
        vec![thread],
        "the anchored estimate crosses where chars/4 would not"
    );
}

// ---------------------------------------------------------------------------
// The round drivers that need a hands-on controls handle
// ---------------------------------------------------------------------------

/// A round whose SYSTEM INSTRUCTION the caller names (the dead-run guard's floor leg): the
/// instruction is part of the live estimate and of the request's floor, so an oversized block is
/// the honest way to make the round dead.
async fn round_with_instruction(
    bus: &HookBus,
    store: &Arc<Store>,
    session: &str,
    thread: &str,
    transcript: &[HarnessMessage],
    instruction: &str,
) -> Contribution {
    let prompt = HarnessMessage::User {
        content: "continue".to_owned(),
        attachments: Vec::new(),
        included: None,
        message_id: None,
    };

    let mut projected = transcript.to_vec();
    projected.push(prompt.clone());

    let controls = Arc::new(StoreTurnControls::new(
        Arc::clone(store),
        session,
        thread,
        instruction.to_owned(),
        prompt,
        transcript.to_vec(),
    )) as Arc<dyn TurnControls>;

    let estimate = estimate_context_tokens(&projected, &[instruction.to_owned()]);

    let payload = Payload::TurnBefore(TurnBeforePayload {
        turn_id: "turn-1".to_owned(),
        thread_id: thread.to_owned(),
        agent: "instruct".to_owned(),
        iteration: 1,
        actor_key: format!("thread:{thread}"),
        branch_id: None,
        thread_status: None,
        estimated_tokens: estimate,
    });

    bus.emit_with(LifecycleEvent::TurnBefore, payload, controls)
        .await
}

/// A round over controls carrying the run's provider anchor (the estimator leg).
async fn round_with_anchor(
    bus: &HookBus,
    store: &Arc<Store>,
    session: &str,
    thread: &str,
    transcript: &[HarnessMessage],
    anchor: typecrate_harness::core_pruning::ContextTokenAnchor,
) -> Contribution {
    let prompt = HarnessMessage::User {
        content: "continue".to_owned(),
        attachments: Vec::new(),
        included: None,
        message_id: None,
    };

    let controls = StoreTurnControls::new(
        Arc::clone(store),
        session,
        thread,
        "Answer briefly.".to_owned(),
        prompt.clone(),
        transcript.to_vec(),
    )
    .with_anchor(anchor);

    let mut projected = transcript.to_vec();
    projected.push(prompt);
    let estimate = estimate_context_tokens(&projected, &["Answer briefly.".to_owned()]);

    let payload = Payload::TurnBefore(TurnBeforePayload {
        turn_id: "turn-1".to_owned(),
        thread_id: thread.to_owned(),
        agent: "instruct".to_owned(),
        iteration: 1,
        actor_key: format!("thread:{thread}"),
        branch_id: None,
        thread_status: None,
        estimated_tokens: estimate,
    });

    bus.emit_with(LifecycleEvent::TurnBefore, payload, Arc::new(controls))
        .await
}
