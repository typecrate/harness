//! Integration tests for the turn engine: the event sequence, the commit boundaries, the
//! retry policy, the rollback rules, and the steering channel.
//!
//! WHAT THIS FILE PINS
//! -------------------
//!   * the exact frame sequence for each shape of turn: a text answer, a tool round, a retry,
//!     an exhausted tool loop, a cancelled run, a steered run, and a refused call;
//!   * the two commit rules (`turn.rs` header): a tool round and a superseded text answer get an
//!     `attempt_commit`, an ordinary answer gets only its `done`;
//!   * that a run which does not succeed hands the store the ORIGINAL transcript, because the
//!     store replaces the conversation with whatever comes back (`turns.rs:1143-1159`);
//!   * the retry arithmetic (`attempt`, `maxAttempts = 11`, `delayMs = 1000 * 2^(attempt-1)`)
//!     and the exhaustion sentence, word for word;
//!   * that the system instruction is projected on every request exactly once and never stored.
//!
//! EVERY ASSERTION IS AGAINST A LOCAL LISTENER plus a scripted tool runtime, so the suite needs
//! no credential and no filesystem. The invocation id a run mints is a uuid, so `masked`
//! replaces it with a constant and every event is then compared WHOLE (`events`), while `raw`
//! keeps the minted identity for the test that pins it.

use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::Response;
use futures_util::future::BoxFuture;
use serde_json::{Value, json};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};
use tokio_util::sync::CancellationToken;

use typecrate_harness::contract::{
    AttachmentKind, HarnessAttachment, HarnessEvent, HarnessMessage, HarnessUsage, ProviderConfig,
    ToolDecl, ToolDetail, ToolSummary, TurnOutcome,
};
use typecrate_harness::ports::{
    ActionHost, LedgerTool, ToolExecCtx, ToolExecOutcome, ToolLedger, ToolPolicy, ToolRuntime,
    ToolSessionSnapshot, TurnExecutor, TurnInput,
};
use typecrate_harness::turn::{self, DEFAULT_MAX_ITERATIONS, MAX_RETRIES, PRIMARY_AGENT};

// ---------------------------------------------------------------------------
// The scripted provider
// ---------------------------------------------------------------------------

/// One scripted provider answer.
enum Answer {
    /// A 200 `text/event-stream` body.
    Stream(String),
    /// Any other status, which the transport turns into `HTTP {status}: {body}`.
    Status(u16, String),
}

/// The provider: a queue of answers, and every request body it saw.
struct Provider {
    answers: Mutex<VecDeque<Answer>>,
    seen: Mutex<Vec<Value>>,
    /// `(request number, guidance)`: pushed onto the run's steering channel when that request is
    /// handled, which is how a test puts guidance on the channel WHILE a request is in flight.
    inject: Mutex<Option<(usize, Vec<String>)>>,
    sender: Mutex<Option<UnboundedSender<String>>>,
}

impl Provider {
    /// Pops the next answer. Once the script is down to its last entry that entry REPEATS, so
    /// a test that expects an unbounded loop (the exhaustion case) scripts one answer and gets
    /// it every time.
    fn next(&self) -> (u16, String) {
        let mut queue = self.answers.lock().expect("the answer lock is uncontended");

        match if queue.len() > 1 {
            queue.pop_front().expect("a non-empty queue")
        } else {
            queue
                .front()
                .map(|answer| match answer {
                    Answer::Stream(body) => Answer::Stream(body.clone()),
                    Answer::Status(status, body) => Answer::Status(*status, body.clone()),
                })
                .unwrap_or_else(|| Answer::Status(500, "the script is empty".to_owned()))
        } {
            Answer::Stream(body) => (200, body),
            Answer::Status(status, body) => (status, body),
        }
    }
}

/// Records the request, injects any steering bound to it, and replays the next answer.
async fn handle(State(state): State<Arc<Provider>>, request: axum::Json<Value>) -> Response {
    let request_number = {
        let mut seen = state.seen.lock().expect("the request lock is uncontended");

        seen.push(request.0);
        seen.len()
    };

    // The steer lands mid-request: the run's post-response drain is what picks it up, which is
    // the sequence `harness.ts:6706-6711` describes.
    let bound = state
        .inject
        .lock()
        .expect("the injection lock is uncontended")
        .clone();

    if let Some((index, guidance)) = bound
        && index == request_number
    {
        if let Some(sender) = state
            .sender
            .lock()
            .expect("the sender lock is uncontended")
            .as_ref()
        {
            for text in guidance {
                sender.send(text).expect("an unbounded channel");
            }
        }

        *state
            .inject
            .lock()
            .expect("the injection lock is uncontended") = None;
    }

    let (status, body) = state.next();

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
        inject: Mutex::new(None),
        sender: Mutex::new(None),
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

/// One SSE frame.
fn frame(value: Value) -> String {
    format!(
        "data: {}\n\n",
        serde_json::to_string(&value).expect("a frame serializes")
    )
}

/// A whole stream: the frames, then the `[DONE]` sentinel.
fn stream(frames: &[Value]) -> Answer {
    let mut body = frames
        .iter()
        .map(|frame_value| frame(frame_value.clone()))
        .collect::<String>();

    body.push_str("data: [DONE]\n\n");
    Answer::Stream(body)
}

/// A text answer with its usage block, as a provider delivers it.
fn answered(text: &str, usage: Value) -> Answer {
    stream(&[
        json!({"choices": [{"delta": {"content": text}}]}),
        json!({"choices": [{"delta": {}, "finish_reason": "stop"}], "usage": usage}),
    ])
}

/// A tool-requesting answer: one call, `finish_reason: tool_calls`, and its usage block.
fn tool_turn(id: &str, name: &str, arguments: &str, usage: Value) -> Answer {
    stream(&[json!({"choices": [{
        "delta": {"tool_calls": [{
            "index": 0,
            "id": id,
            "type": "function",
            "function": {"name": name, "arguments": arguments},
        }]},
        "finish_reason": "tool_calls",
    }], "usage": usage})])
}

/// The usage block one scripted request reports.
fn usage(input: u64, output: u64) -> Value {
    json!({"prompt_tokens": input, "completion_tokens": output, "total_tokens": input + output})
}

// ---------------------------------------------------------------------------
// The scripted tool runtime
// ---------------------------------------------------------------------------

/// A runtime with one scripted answer per tool name, recording every call it received.
struct ScriptedRuntime {
    /// The answer for a tool with no scripted row.
    default: ToolExecOutcome,
    answers: BTreeMap<String, ToolExecOutcome>,
    calls: Mutex<Vec<(String, Value)>>,
    /// Optional run token cancelled immediately before the scripted outcome is returned. This
    /// deterministically places a completed tool error in the run-cancellation race.
    cancel_run: Option<CancellationToken>,
}

impl ScriptedRuntime {
    /// A runtime that answers every call with this successful content.
    fn answering(content: &str) -> Arc<Self> {
        Arc::new(Self {
            default: completed(content, 5),
            answers: BTreeMap::new(),
            calls: Mutex::new(Vec::new()),
            cancel_run: None,
        })
    }

    /// A runtime whose `name` answers with `outcome`.
    fn scripted(name: &str, outcome: ToolExecOutcome) -> Arc<Self> {
        Arc::new(Self {
            default: completed("answered", 5),
            answers: BTreeMap::from([(name.to_owned(), outcome)]),
            calls: Mutex::new(Vec::new()),
            cancel_run: None,
        })
    }

    /// A runtime whose completed outcome is returned at the same instant as run cancellation.
    fn cancelling(name: &str, outcome: ToolExecOutcome, signal: CancellationToken) -> Arc<Self> {
        Arc::new(Self {
            default: completed("answered", 5),
            answers: BTreeMap::from([(name.to_owned(), outcome)]),
            calls: Mutex::new(Vec::new()),
            cancel_run: Some(signal),
        })
    }

    /// The calls this runtime executed, in order, with the arguments it was handed.
    fn calls(&self) -> Vec<(String, Value)> {
        self.calls
            .lock()
            .expect("the call lock is uncontended")
            .clone()
    }
}

impl ToolRuntime for ScriptedRuntime {
    fn declarations(&self, _policy: &ToolPolicy) -> Vec<ToolDecl> {
        vec![]
    }

    fn summaries(&self) -> Vec<ToolSummary> {
        vec![]
    }

    /// The scripted runtime has no catalogue rows at all, listed or otherwise.
    fn catalogue_summaries(&self) -> Vec<ToolSummary> {
        vec![]
    }

    fn detail(&self, _name: &str) -> Option<ToolDetail> {
        None
    }

    fn execute(&self, ctx: ToolExecCtx) -> BoxFuture<'static, ToolExecOutcome> {
        self.calls
            .lock()
            .expect("the call lock is uncontended")
            .push((ctx.name.clone(), ctx.arguments.clone()));

        let outcome = self
            .answers
            .get(&ctx.name)
            .cloned()
            .unwrap_or_else(|| self.default.clone());
        if let Some(signal) = self.cancel_run.clone() {
            signal.cancel();
        }

        Box::pin(async move { outcome })
    }
}

// ---------------------------------------------------------------------------
// The live registry fixture (T16-F2 / T15-F1)
// ---------------------------------------------------------------------------

/// The session state a live `ToolLedger` and the tool runtime share: the declarations a provider
/// request is offered, the created-tool rows a `toolManage` call reads, and the policy a call
/// executes under. `toolRequest` mutates it exactly as the store's discovery port would.
#[derive(Default)]
struct LiveRegistryState {
    declarations: Mutex<Vec<ToolDecl>>,
    created: Mutex<Vec<LedgerTool>>,
    policy: Mutex<ToolPolicy>,
}

/// The live port the run carries: every method reads the CURRENT state, never a turn-start copy.
struct LiveLedger {
    state: Arc<LiveRegistryState>,
}

impl ToolLedger for LiveLedger {
    fn created_tools(&self) -> Vec<LedgerTool> {
        self.state
            .created
            .lock()
            .expect("the created lock is uncontended")
            .clone()
    }

    fn policy(&self) -> ToolPolicy {
        self.state
            .policy
            .lock()
            .expect("the policy lock is uncontended")
            .clone()
    }

    fn snapshot(&self) -> ToolSessionSnapshot {
        ToolSessionSnapshot {
            policy: self.policy(),
            created: self.created_tools(),
        }
    }

    fn declarations(&self) -> Vec<ToolDecl> {
        self.state
            .declarations
            .lock()
            .expect("the declaration lock is uncontended")
            .clone()
    }
}

/// A ledger whose declaration set changes on every read: two retry attempts must therefore see two
/// different sets, which is only possible if the declarations are resolved per attempt.
struct CountingLedger {
    reads: AtomicUsize,
}

impl ToolLedger for CountingLedger {
    fn created_tools(&self) -> Vec<LedgerTool> {
        vec![]
    }

    fn declarations(&self) -> Vec<ToolDecl> {
        let read = self.reads.fetch_add(1, Ordering::SeqCst);

        vec![ToolDecl {
            name: format!("tool{read}"),
            description: format!("Attempt {read}."),
            parameters: Some(json!({"type": "object", "properties": {}})),
        }]
    }
}

/// One call the recording runtime saw, narrowed to the two live-state facts this test asserts.
#[derive(Clone, Debug, PartialEq)]
struct RecordedCall {
    name: String,
    policy: ToolPolicy,
    created: Vec<LedgerTool>,
}

/// A runtime that records each call's POLICY and LEDGER and, on `toolRequest`, enables a
/// schema-bearing searchable tool - the same effect the real discovery port has on the store.
struct RecordingRuntime {
    state: Arc<LiveRegistryState>,
    calls: Mutex<Vec<RecordedCall>>,
}

impl RecordingRuntime {
    fn calls(&self) -> Vec<RecordedCall> {
        self.calls
            .lock()
            .expect("the call lock is uncontended")
            .clone()
    }
}

impl ToolRuntime for RecordingRuntime {
    fn declarations(&self, _policy: &ToolPolicy) -> Vec<ToolDecl> {
        vec![]
    }

    fn summaries(&self) -> Vec<ToolSummary> {
        vec![]
    }

    fn catalogue_summaries(&self) -> Vec<ToolSummary> {
        vec![]
    }

    fn detail(&self, _name: &str) -> Option<ToolDetail> {
        None
    }

    fn execute(&self, ctx: ToolExecCtx) -> BoxFuture<'static, ToolExecOutcome> {
        let created = ctx
            .ledger
            .as_ref()
            .map(|ledger| ledger.created_tools())
            .unwrap_or_default();

        self.calls
            .lock()
            .expect("the call lock is uncontended")
            .push(RecordedCall {
                name: ctx.name.clone(),
                policy: ctx.policy.clone(),
                created,
            });

        if ctx.name == "toolRequest" {
            // The store's discovery port enables the requested name, which is what the NEXT
            // provider request must see (T16-F2).
            self.state
                .declarations
                .lock()
                .expect("the declaration lock is uncontended")
                .push(searchable_decl());

            self.state
                .policy
                .lock()
                .expect("the policy lock is uncontended")
                .enabled
                .push("toolSearch".to_owned());
        }

        Box::pin(async { completed("ok", 3) })
    }
}

/// The core declaration the run starts with.
fn tool_request_decl() -> ToolDecl {
    ToolDecl {
        name: "toolRequest".to_owned(),
        description: "Find tools.".to_owned(),
        parameters: Some(json!({
            "type": "object",
            "properties": {"names": {"type": "array", "items": {"type": "string"}}},
            "required": [],
            "additionalProperties": false,
        })),
    }
}

/// The schema-bearing searchable tool `toolRequest` enables mid-turn. The schema is the point: a
/// stale declaration would omit it, and the assertion below compares the whole wire object.
fn searchable_decl() -> ToolDecl {
    ToolDecl {
        name: "toolSearch".to_owned(),
        description: "Search fixture.".to_owned(),
        parameters: Some(json!({
            "type": "object",
            "properties": {"query": {"type": "string"}},
            "required": ["query"],
            "additionalProperties": false,
        })),
    }
}

/// The created-tool row the live ledger already holds; a `toolManage` call in the same turn must
/// read it from the per-call snapshot.
fn created_row() -> LedgerTool {
    LedgerTool {
        name: "toolCreated".to_owned(),
        description: "Created fixture.".to_owned(),
        tags: vec!["fixture".to_owned()],
        visibility: typecrate_harness::contract::ToolVisibility::Searchable,
        enabled: true,
        source_revision: "rev-1-toolCreated".to_owned(),
        ..LedgerTool::default()
    }
}

/// A successful tool outcome, the shape a real tool commits.
fn completed(content: &str, duration_ms: u64) -> ToolExecOutcome {
    ToolExecOutcome {
        result_ok: None,
        ok: true,
        content: content.to_owned(),
        panels: None,
        media: None,
        attachments: Vec::new(),
        error: None,
        duration_ms,
    }
}

/// A failed tool outcome, in the shape `result::failed_outcome` commits.
fn failed(content: &str) -> ToolExecOutcome {
    ToolExecOutcome {
        result_ok: None,
        ok: false,
        content: content.to_owned(),
        panels: None,
        media: None,
        attachments: Vec::new(),
        error: Some(content.to_owned()),
        duration_ms: 7,
    }
}

// ---------------------------------------------------------------------------
// The turn harness
// ---------------------------------------------------------------------------

/// What a turn test varies; everything else is the store's boilerplate.
struct Case {
    prompt: String,
    system: String,
    transcript: Vec<HarnessMessage>,
    tools: Vec<ToolDecl>,
    /// Guidance already on the channel when the run starts.
    steering: Vec<String>,
    /// Request number (1-based) that injects `steering` while it is being served. `None` keeps
    /// the guidance queued from before the run.
    steer_on_request: Option<usize>,
    max_iterations: u64,
    /// The LIVE session registry a real store supplies (`TurnInput::tool_ledger`). `None` is a
    /// bare executor test whose declarations are the static `tools` list above.
    tool_ledger: Option<Arc<dyn ToolLedger>>,
    /// The run's owner-interaction host (R1 hold tests): `None` keeps every pre-existing
    /// test's await-free head exactly as it was.
    action_host: Option<Arc<dyn ActionHost>>,
    run_options: Option<typecrate_harness::contract::RunOptions>,
    remote_callback: Option<typecrate_harness::config::RemoteCallbackConfig>,
    /// Optional externally owned token for deterministic cancellation-race tests.
    signal: Option<CancellationToken>,
}

impl Default for Case {
    fn default() -> Self {
        Self {
            prompt: "What is 2 + 2?".to_owned(),
            system: "Answer briefly.".to_owned(),
            transcript: vec![],
            tools: vec![],
            steering: vec![],
            steer_on_request: None,
            max_iterations: 4,
            tool_ledger: None,
            action_host: None,
            run_options: None,
            remote_callback: None,
            signal: None,
        }
    }
}

/// Assembles one `TurnInput` from a case, a live provider, and the test's own signal.
fn input(
    case: &Case,
    base: &str,
    runtime: Arc<dyn ToolRuntime>,
    signal: CancellationToken,
    // The sink is taken by VALUE because `TurnInput::emit` must be `'static`: a borrowed
    // `Arc` here would be a closure that outlives the call that made it.
    sink: Arc<Mutex<Vec<HarnessEvent>>>,
    steering: Option<UnboundedReceiver<String>>,
) -> TurnInput {
    TurnInput {
        run_options: case.run_options.clone(),
        remote_callback: case.remote_callback.clone(),
        session_id: "session-1".to_owned(),
        turn_id: "turn-1".to_owned(),
        index: 0,
        prompt: case.prompt.clone(),
        append_prompt: true,
        thread_id: "thread-1".to_owned(),
        agent: Default::default(),
        agent_runs: None,
        agent_ledger: None,
        system_instruction: case.system.clone(),
        transcript: case.transcript.clone(),
        tools: case.tools.clone(),
        provider: ProviderConfig {
            base_url: base.to_owned(),
            api_key: Some("secret-key".to_owned()),
            model: "model-of-the-hour".to_owned(),
            headers: BTreeMap::new(),
            // The scripted provider states no sampling, so the request body is the plain
            // `{model, stream, messages, tools?}` document.
            sampling: None,
        },
        attachments: vec![],
        signal,
        steering,
        cwd: std::env::current_dir().unwrap_or_default(),
        emit: Arc::new(move |event: HarnessEvent| {
            sink.lock()
                .expect("the event lock is uncontended")
                .push(event);
        }),
        tool_runtime: runtime,
        action_host: case.action_host.clone(),
        task_host: None,
        browser_host: None,
        // A bare executor test has no session registry, so `toolList`/`toolManage` answer from the
        // static catalogue alone and the declarations fall back to `case.tools`. The live-registry
        // tests below set this field explicitly.
        tool_ledger: case.tool_ledger.clone(),
        tool_discovery: None,
        max_iterations: case.max_iterations,
        // W5b-i: the bare-executor posture builds its OWN board (a real store shares one
        // per store); no session bus, so every hook site stays silent.
        scheduler: typecrate_harness::scheduler::RunBoard::new(),
        plugin_bus: None,
        delegation: None,
        run_seed: None,
    }
}

/// The recorded events as JSON, with the minted invocation id replaced by a constant so every
/// event can be compared whole.
fn masked(events: &[Value]) -> Vec<Value> {
    events
        .iter()
        .map(|event| {
            let mut value = event.clone();

            if let Some(thread) = value.get_mut("thread").and_then(Value::as_object_mut) {
                thread.insert("id".to_owned(), json!("<invocation>"));
            }

            value
        })
        .collect()
}

/// One finished run: the outcome, the masked event sequence, the raw event JSON (with the
/// minted identity), the request bodies the provider saw, and the calls the runtime executed.
struct Finished {
    outcome: TurnOutcome,
    events: Vec<Value>,
    raw: Vec<Value>,
    requests: Vec<Value>,
    calls: Vec<(String, Value)>,
}

/// Runs one turn end to end against a scripted provider and a scripted runtime.
async fn run(case: Case, answers: Vec<Answer>, runtime: Arc<ScriptedRuntime>) -> Finished {
    let recorded = Arc::clone(&runtime);

    run_with(case, answers, runtime, move || recorded.calls()).await
}

/// The same, for any [`ToolRuntime`] (the live-registry test records its own calls).
async fn run_with(
    case: Case,
    answers: Vec<Answer>,
    runtime: Arc<dyn ToolRuntime>,
    calls: impl FnOnce() -> Vec<(String, Value)>,
) -> Finished {
    run_with_executor(case, answers, runtime, calls, turn::AgentExecutor::new()).await
}

/// Retry-policy-aware variant used to pin the server-configured executor without changing the
/// historical helper's defaults for every existing turn test.
async fn run_with_executor(
    case: Case,
    answers: Vec<Answer>,
    runtime: Arc<dyn ToolRuntime>,
    calls: impl FnOnce() -> Vec<(String, Value)>,
    executor: Arc<turn::AgentExecutor>,
) -> Finished {
    let (base, provider_state) = provider(answers).await;
    let signal = case.signal.clone().unwrap_or_default();
    let (sender, receiver): (_, UnboundedReceiver<String>) = tokio::sync::mpsc::unbounded_channel();

    if let Some(request_number) = case.steer_on_request {
        // The provider owns the sender, so the guidance appears DURING that request.
        *provider_state
            .sender
            .lock()
            .expect("the sender lock is uncontended") = Some(sender);
        *provider_state
            .inject
            .lock()
            .expect("the injection lock is uncontended") =
            Some((request_number, case.steering.clone()));
    } else {
        for guidance in &case.steering {
            sender.send(guidance.clone()).expect("an unbounded channel");
        }

        // The sender goes away, so a drain that finds nothing gets "empty" rather than waiting.
        drop(sender);
    }

    let events: Arc<Mutex<Vec<HarnessEvent>>> = Arc::new(Mutex::new(Vec::new()));
    let outcome = executor
        .run(input(
            &case,
            &base,
            runtime,
            signal,
            Arc::clone(&events),
            Some(receiver),
        ))
        .await;

    let collected: Vec<Value> = events
        .lock()
        .expect("the event lock is uncontended")
        .iter()
        .map(|event| serde_json::to_value(event).expect("an event serializes"))
        .collect();

    Finished {
        raw: collected.clone(),
        events: masked(&collected),
        outcome,
        requests: provider_state
            .seen
            .lock()
            .expect("the request lock is uncontended")
            .clone(),
        calls: calls(),
    }
}

/// The event types of one run, in order.
fn types(events: &[Value]) -> Vec<&str> {
    events
        .iter()
        .filter_map(|event| event["type"].as_str())
        .collect()
}

// ---------------------------------------------------------------------------
// The shapes of turn
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_text_answer_streams_then_done_with_no_commit_boundary() {
    let finished = run(
        Case::default(),
        vec![answered("Four.", usage(10, 2))],
        ScriptedRuntime::answering("unused"),
    )
    .await;

    assert_eq!(
        finished.events,
        vec![
            json!({
                "type": "start",
                "agent": "primary",
                "model": "model-of-the-hour",
                "thread": {"id": "<invocation>", "input": "What is 2 + 2?"},
            }),
            json!({
                "type": "text",
                "agent": "primary",
                "delta": "Four.",
                "thread": {"id": "<invocation>"},
            }),
            json!({
                "type": "usage",
                "agent": "primary",
                "usage": {"input": 10, "output": 2, "total": 12},
                "thread": {"id": "<invocation>"},
            }),
            json!({
                "type": "done",
                "agent": "primary",
                "message": {
                    "role": "assistant",
                    "content": "Four.",
                    "reasoning": "",
                    "toolCalls": [],
                    "model": "model-of-the-hour",
                    "stopReason": "stop",
                    "usage": {"input": 10, "output": 2, "total": 12},
                },
                "thread": {"id": "<invocation>"},
            }),
        ],
        "an ordinary answer needs NO `attempt_commit`: its `done` closes the window"
    );

    assert_eq!(
        finished.outcome,
        TurnOutcome {
            usage: Some(HarnessUsage {
                input: 10,
                output: 2,
                total: 12,
                cached: None,
            }),
            error: None,
            cancelled: false,
            // W12a PIN UPDATE: every canonical creation point mints a `messageId` now
            // (`core/message-id.ts` `assignMessageId`) - the prompt is msg-1, the answer msg-2.
            // The flags stay unflagged: only `false` is stored, and nothing writes one here.
            messages: vec![
                HarnessMessage::User {
                    content: "What is 2 + 2?".to_owned(),
                    attachments: vec![],

                    included: None,
                    message_id: Some("msg-1".to_owned()),
                },
                HarnessMessage::Assistant {
                    content: "Four.".to_owned(),
                    tool_calls: vec![],
                    reasoning: None,

                    included: None,
                    reasoning_included: None,
                    message_id: Some("msg-2".to_owned()),
                },
            ],
            stop_reason: Some("stop".to_owned()),
            unused_steering: Vec::new(),
        },
        "the transcript the store keeps is the conversation, never the instruction"
    );

    // The instruction rides the REQUEST, exactly once.
    assert_eq!(
        finished.requests[0]["messages"],
        json!([
            {"role": "system", "content": "Answer briefly."},
            {"role": "user", "content": "What is 2 + 2?"},
        ])
    );
    assert_eq!(finished.requests.len(), 1, "one request, one answer");
}

#[tokio::test]
async fn a_tool_round_anchors_its_commit_and_the_next_request_carries_the_answer() {
    let finished = run(
        Case {
            tools: vec![ToolDecl {
                name: "timeNow".to_owned(),
                description: "Read the clock.".to_owned(),
                parameters: Some(json!({"type": "object", "properties": {}})),
            }],
            ..Case::default()
        },
        vec![
            tool_turn("call-1", "timeNow", "{\"timezone\":\"UTC\"}", usage(8, 1)),
            answered("One o'clock.", usage(9, 3)),
        ],
        ScriptedRuntime::scripted("timeNow", completed("13:00", 4)),
    )
    .await;

    assert_eq!(
        finished.events,
        vec![
            json!({
                "type": "start",
                "agent": "primary",
                "model": "model-of-the-hour",
                "thread": {"id": "<invocation>", "input": "What is 2 + 2?"},
            }),
            json!({
                "type": "usage",
                "agent": "primary",
                "usage": {"input": 8, "output": 1, "total": 9},
                "thread": {"id": "<invocation>"},
            }),
            json!({
                "type": "tool_call",
                "agent": "primary",
                "call": {"id": "call-1", "name": "timeNow", "arguments": "{\"timezone\":\"UTC\"}"},
                "thread": {"id": "<invocation>"},
            }),
            // W5b-i PIN UPDATE: the boundary now precedes the `tool_result` — the round's
            // `tool_call` frames close it (`harness.ts:18274-18280`) and the result is
            // delivered at the NEXT head drain (`deliverTask` through the mailbox,
            // `harness.ts:18023`), the scheduler's observable order. The old pin encoded
            // the sequential implementation (execute-then-commit), not the contract.
            json!({
                "type": "attempt_commit",
                "agent": "primary",
                "attempt": 1,
                "maxAttempts": MAX_RETRIES + 1,
                "thread": {"id": "<invocation>"},
            }),
            json!({
                "type": "tool_result",
                "agent": "primary",
                "name": "timeNow",
                "content": "13:00",
                "isError": false,
                "callId": "call-1",
                "outcome": "completed",
                "durationMs": 4,
                "thread": {"id": "<invocation>"},
            }),
            json!({
                "type": "text",
                "agent": "primary",
                "delta": "One o'clock.",
                "thread": {"id": "<invocation>"},
            }),
            json!({
                "type": "usage",
                "agent": "primary",
                "usage": {"input": 9, "output": 3, "total": 12},
                "thread": {"id": "<invocation>"},
            }),
            json!({
                "type": "done",
                "agent": "primary",
                "message": {
                    "role": "assistant",
                    "content": "One o'clock.",
                    "reasoning": "",
                    "toolCalls": [],
                    "model": "model-of-the-hour",
                    "stopReason": "stop",
                    "usage": {"input": 9, "output": 3, "total": 12},
                },
                "thread": {"id": "<invocation>"},
            }),
        ],
        "the tool pair streams in request order and ONE boundary closes the whole round"
    );

    // Usage is folded across requests: the outcome reports the RUN's total.
    assert_eq!(
        finished.outcome.usage,
        Some(HarnessUsage {
            input: 17,
            output: 4,
            total: 21,
            cached: None,
        })
    );

    // The second request answers the call: assistant tool_calls, then the tool message.
    assert_eq!(
        finished.requests[1]["messages"],
        json!([
            {"role": "system", "content": "Answer briefly."},
            {"role": "user", "content": "What is 2 + 2?"},
            {"role": "assistant", "content": "", "tool_calls": [{
                "id": "call-1",
                "type": "function",
                "function": {"name": "timeNow", "arguments": "{\"timezone\":\"UTC\"}"},
            }]},
            {"role": "tool", "tool_call_id": "call-1", "content": "13:00", "name": "timeNow"},
        ]),
        "the strict pairing a provider requires"
    );
    assert_eq!(
        finished.requests[1]["tools"]
            .as_array()
            .expect("the tool set rides every request")
            .len(),
        1,
        "the declared set is re-sent, never dropped after a round"
    );
    assert_eq!(
        finished.calls,
        vec![("timeNow".to_owned(), json!({"timezone": "UTC"}))]
    );

    // The committed transcript: prompt, the call, the answer, the reply.
    assert_eq!(
        finished
            .outcome
            .messages
            .iter()
            .map(
                |message| serde_json::to_value(message).expect("a message serializes")["role"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned()
            )
            .collect::<Vec<_>>(),
        vec!["user", "assistant", "tool", "assistant"]
    );
}

/// THE P0 DELIVERY REGRESSION (`docs/tasks/2026-11-28-screenshot-tool.md` §2): a tool outcome that
/// carries attachments commits them on the transcript's tool message, and the NEXT provider request
/// carries the bytes as a labelled `image_url` part. This fails on the pre-fix tree, where `turn.rs`
/// committed `attachments: Vec::new()` and the model saw no media at all.
///
/// The attachment is the `screenshot` tool's exact shape (§4): empty committed content, one PNG-kind
/// attachment whose `data` is canonical base64 of the eight PNG magic bytes (the wire-stage
/// validator checks the magic signature against the MIME, so the fixture is a real PNG header).
#[tokio::test]
async fn an_attachment_bearing_tool_result_reaches_the_transcript_and_the_next_request() {
    let attachment = HarnessAttachment {
        id: "shot-1".to_owned(),
        kind: AttachmentKind::Image,
        marker: "[Image 1]".to_owned(),
        name: "shot.png".to_owned(),
        mime: "image/png".to_owned(),
        size: 8,
        data: "iVBORw0KGgo=".to_owned(),
    };

    let finished = run(
        Case {
            tools: vec![ToolDecl {
                name: "shot".to_owned(),
                description: "Render a page.".to_owned(),
                parameters: Some(json!({"type": "object", "properties": {}})),
            }],
            ..Case::default()
        },
        vec![
            tool_turn("call-1", "shot", "{}", usage(8, 1)),
            answered("done", usage(9, 2)),
        ],
        ScriptedRuntime::scripted(
            "shot",
            ToolExecOutcome {
                result_ok: None,
                ok: true,
                // The image is the entire result: the committed content is EMPTY (§4).
                content: String::new(),
                panels: None,
                media: None,
                attachments: vec![attachment.clone()],
                error: None,
                duration_ms: 4,
            },
        ),
    )
    .await;

    // The transcript carries the BYTES on the tool message - the exact attachment, and the empty
    // content the spec pins.
    let committed = finished
        .outcome
        .messages
        .iter()
        .find_map(|message| match message {
            HarnessMessage::Tool {
                content,
                attachments,
                ..
            } => Some((content, attachments)),
            _ => None,
        })
        .expect("the tool round committed a tool message");

    assert_eq!(committed.0, "");
    assert_eq!(committed.1, &vec![attachment.clone()]);

    // The next provider request flushed the media: a synthetic user message after the tool block
    // whose parts carry the `image_url` with the attachment's data URL.
    let messages = finished.requests[1]["messages"]
        .as_array()
        .expect("the request carries messages");
    let synthetic = messages.last().expect("a synthetic user message");

    assert_eq!(synthetic["role"], json!("user"));

    let parts = synthetic["content"]
        .as_array()
        .expect("the media flush is multimodal parts");
    let image = parts
        .iter()
        .find(|part| part["type"] == json!("image_url"))
        .expect("the image_url part");

    assert_eq!(
        image["image_url"]["url"],
        json!("data:image/png;base64,iVBORw0KGgo=")
    );
}

#[tokio::test]
async fn a_same_turn_tool_request_reaches_the_next_request_and_each_call_reads_live_metadata() {
    let state = Arc::new(LiveRegistryState {
        declarations: Mutex::new(vec![tool_request_decl()]),
        created: Mutex::new(vec![created_row()]),
        policy: Mutex::new(ToolPolicy {
            enabled: vec!["toolRequest".to_owned()],
            declared: vec!["toolRequest".to_owned()],
            created: vec!["toolCreated".to_owned()],
            ..ToolPolicy::default()
        }),
    });
    let ledger: Arc<dyn ToolLedger> = Arc::new(LiveLedger {
        state: Arc::clone(&state),
    });
    let runtime = Arc::new(RecordingRuntime {
        state: Arc::clone(&state),
        calls: Mutex::new(Vec::new()),
    });

    let finished = run_with(
        Case {
            tools: vec![tool_request_decl()],
            tool_ledger: Some(ledger),
            ..Case::default()
        },
        vec![
            tool_turn(
                "call-1",
                "toolRequest",
                "{\"names\":[\"toolSearch\"]}",
                usage(1, 1),
            ),
            tool_turn(
                "call-2",
                "toolManage",
                "{\"operation\":\"details\",\"name\":\"toolCreated\"}",
                usage(1, 1),
            ),
            answered("done", usage(1, 1)),
        ],
        runtime.clone(),
        Vec::new,
    )
    .await;

    assert!(
        finished.outcome.error.is_none(),
        "{:?}",
        finished.outcome.error
    );
    assert_eq!(finished.requests.len(), 3);

    // Request 1: the turn's seeded declaration, verbatim.
    assert_eq!(
        finished.requests[0]["tools"],
        json!([{
            "type": "function",
            "function": {
                "name": "toolRequest",
                "description": "Find tools.",
                "parameters": {
                    "type": "object",
                    "properties": {"names": {"type": "array", "items": {"type": "string"}}},
                    "required": [],
                    "additionalProperties": false,
                },
            },
        }])
    );

    // Request 2 arrives AFTER `toolRequest` executed in the same turn. The newly enabled tool is
    // there, with its schema intact: this is the T16-F2 assertion, and it fails on the old
    // turn-start clone.
    let second_tools = finished.requests[1]["tools"]
        .as_array()
        .expect("the declaration set rides the request");

    assert_eq!(second_tools.len(), 2);
    assert_eq!(
        second_tools[1],
        json!({
            "type": "function",
            "function": {
                "name": "toolSearch",
                "description": "Search fixture.",
                "parameters": {
                    "type": "object",
                    "properties": {"query": {"type": "string"}},
                    "required": ["query"],
                    "additionalProperties": false,
                },
            },
        })
    );

    // Request 3 is the answer after `toolManage`: the set is CURRENT, not a growing accumulation.
    assert_eq!(finished.requests[2]["tools"], finished.requests[1]["tools"]);

    // A's half: the `toolRequest` call executed under the live policy as it was BEFORE its own
    // mutation, and the later `toolManage` call saw the enabled name plus a per-call snapshot of the
    // created ledger. Neither came from the turn-start declaration list.
    let calls = runtime.calls();

    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].name, "toolRequest");
    assert_eq!(calls[0].policy.enabled, vec!["toolRequest".to_owned()]);
    assert!(
        calls[0].created.is_empty(),
        "a non-reading call carries no created-row snapshot"
    );
    assert_eq!(calls[1].name, "toolManage");
    assert_eq!(
        calls[1].policy.enabled,
        vec!["toolRequest".to_owned(), "toolSearch".to_owned()]
    );
    assert_eq!(calls[1].created, vec![created_row()]);
}

#[tokio::test]
async fn a_retry_resolves_the_declarations_for_each_attempt() {
    let ledger = Arc::new(CountingLedger {
        reads: AtomicUsize::new(0),
    });

    let finished = run_with(
        Case {
            tool_ledger: Some(ledger.clone()),
            ..Case::default()
        },
        vec![
            Answer::Status(500, "try again".to_owned()),
            answered("done", usage(1, 1)),
        ],
        ScriptedRuntime::answering("unused"),
        Vec::new,
    )
    .await;

    // Two provider attempts, two live reads: the declarations are rebuilt per attempt, not captured
    // once when the loop opened.
    assert_eq!(ledger.reads.load(Ordering::SeqCst), 2);
    assert_eq!(finished.requests.len(), 2);
    assert_eq!(
        finished.requests[0]["tools"][0]["function"]["name"],
        json!("tool0")
    );
    assert_eq!(
        finished.requests[1]["tools"][0]["function"]["name"],
        json!("tool1")
    );
}

#[tokio::test]
async fn a_failed_attempt_reports_a_retry_with_the_documented_backoff() {
    let finished = run(
        Case::default(),
        vec![
            Answer::Status(500, "upstream exploded".to_owned()),
            answered("Four.", usage(10, 2)),
        ],
        ScriptedRuntime::answering("unused"),
    )
    .await;

    assert_eq!(
        types(&finished.events),
        vec!["start", "retry", "text", "usage", "done"],
        "the discarded attempt streamed NOTHING that survived: no text, no usage before the retry"
    );
    assert_eq!(
        finished.events[1],
        json!({
            "type": "retry",
            "agent": "primary",
            "attempt": 1,
            "maxAttempts": 11,
            "delayMs": 1_000,
            "error": {"message": "HTTP 500: upstream exploded"},
            "thread": {"id": "<invocation>"},
        }),
        "the retry frame carries the provider's own sentence and the first backoff"
    );
    assert_eq!(finished.outcome.error, None);
    assert_eq!(
        finished
            .events
            .last()
            .expect("a finished run ends with a frame")["type"],
        json!("done")
    );
    assert_eq!(
        finished.requests.len(),
        2,
        "one failed attempt, one successful one"
    );

    // The retry re-sends the SAME request bytes, so the discarded attempt left nothing behind.
    assert_eq!(finished.requests[0], finished.requests[1]);
}

#[tokio::test]
async fn remote_snapshot_is_offered_without_displacing_native_declarations() {
    let options = typecrate_harness::contract::RunOptions {
        run: Some("run-1".to_owned()),
        remote_tools: (0..57)
            .map(|index| ToolDecl {
                name: format!("story_{index}"),
                description: format!("story {index}"),
                parameters: Some(json!({"type":"object"})),
            })
            .collect(),
        ..Default::default()
    };
    let finished = run(
        Case {
            tools: vec![ToolDecl {
                name: "native_control".to_owned(),
                description: "native".to_owned(),
                parameters: None,
            }],
            run_options: Some(options),
            ..Case::default()
        },
        vec![answered("done", usage(1, 1))],
        ScriptedRuntime::answering("unused"),
    )
    .await;

    let offered = finished.requests[0]["tools"]
        .as_array()
        .expect("tool declarations");
    let remote = offered
        .iter()
        .filter(|declaration| {
            declaration["function"]["name"]
                .as_str()
                .is_some_and(|name| name.starts_with("story_"))
        })
        .count();
    assert_eq!(remote, 57);
    assert!(
        offered
            .iter()
            .any(|declaration| { declaration["function"]["name"] == json!("native_control") })
    );
}

#[tokio::test]
async fn native_control_opt_out_limits_provider_declarations_and_guessed_calls() {
    let declaration = |name: &str| ToolDecl {
        name: name.to_owned(),
        description: format!("native {name}"),
        parameters: None,
    };
    let native_tools = vec![
        declaration("nativeProbe"),
        declaration("toolCancel"),
        declaration("threadFork"),
        declaration("threadSend"),
        declaration("delegate"),
    ];
    let options = typecrate_harness::contract::RunOptions {
        allowed_tools: Some(vec!["nativeProbe".to_owned()]),
        remote_tools: vec![declaration("nativeProbe")],
        ..Default::default()
    };
    let names = |finished: &Finished| {
        finished.requests[0]["tools"]
            .as_array()
            .expect("provider declarations")
            .iter()
            .map(|declaration| {
                declaration["function"]["name"]
                    .as_str()
                    .expect("declaration name")
                    .to_owned()
            })
            .collect::<Vec<_>>()
    };

    // Omitted/true keeps the historical native-control exemption; false removes every native
    // control even when the model guesses one outside the narrow remote scope.
    let default_finished = run(
        Case {
            tools: native_tools.clone(),
            run_options: Some(options.clone()),
            ..Case::default()
        },
        vec![answered("done", usage(1, 1))],
        ScriptedRuntime::answering("unused"),
    )
    .await;
    assert_eq!(
        names(&default_finished),
        vec!["nativeProbe", "toolCancel", "threadFork", "threadSend"]
    );

    let mut restricted = options;
    restricted.allow_native_controls = false;
    let restricted_finished = run(
        Case {
            tools: native_tools.clone(),
            run_options: Some(restricted.clone()),
            ..Case::default()
        },
        vec![answered("done", usage(1, 1))],
        ScriptedRuntime::answering("unused"),
    )
    .await;
    assert_eq!(names(&restricted_finished), vec!["nativeProbe"]);

    let guessed = run(
        Case {
            tools: native_tools,
            run_options: Some(restricted),
            ..Case::default()
        },
        vec![
            tool_turn("call-send", "threadSend", "{}", usage(2, 1)),
            answered("done", usage(3, 1)),
        ],
        ScriptedRuntime::answering("unused"),
    )
    .await;
    assert!(
        guessed.calls.is_empty(),
        "the guessed control never executes"
    );
    let result = guessed
        .raw
        .iter()
        .find(|event| event["type"] == json!("tool_result"))
        .expect("the guessed call receives an inline refusal");
    assert_eq!(result["name"], json!("threadSend"));
    assert_eq!(result["callId"], json!("call-send"));
    assert_eq!(result["isError"], json!(true));
    assert_eq!(
        result["content"],
        json!("Tool \"threadSend\" is outside this run's scope. Allowed: nativeProbe.")
    );
}

#[tokio::test]
async fn zero_server_retries_means_exactly_one_provider_attempt() {
    let recorded = ScriptedRuntime::answering("unused");
    let finished = run_with_executor(
        Case::default(),
        vec![
            Answer::Status(429, "rate limited".to_owned()),
            Answer::Status(500, "no retry".to_owned()),
        ],
        recorded.clone(),
        {
            let recorded = Arc::clone(&recorded);
            move || recorded.calls()
        },
        turn::AgentExecutor::with_retry_policy(0, 25),
    )
    .await;

    assert_eq!(finished.requests.len(), 1);
    assert_eq!(
        finished.outcome.error.as_deref(),
        Some("HTTP 429: rate limited")
    );
    assert!(!types(&finished.events).contains(&"retry"));
}

#[tokio::test]
async fn configured_retry_delay_and_count_reach_the_executor() {
    let recorded = ScriptedRuntime::answering("unused");
    let finished = run_with_executor(
        Case::default(),
        vec![
            Answer::Status(500, "try once".to_owned()),
            answered("done", usage(1, 1)),
        ],
        recorded.clone(),
        {
            let recorded = Arc::clone(&recorded);
            move || recorded.calls()
        },
        turn::AgentExecutor::with_retry_policy(1, 25),
    )
    .await;

    assert_eq!(finished.requests.len(), 2);
    assert_eq!(finished.events[1]["type"], json!("retry"));
    assert_eq!(finished.events[1]["attempt"], json!(1));
    assert_eq!(finished.events[1]["maxAttempts"], json!(2));
    assert_eq!(finished.events[1]["delayMs"], json!(25));
    assert_eq!(finished.outcome.error, None);
}

#[tokio::test]
async fn an_exhausted_tool_loop_answers_with_the_documented_sentence() {
    let finished = run(
        Case {
            max_iterations: 2,
            ..Case::default()
        },
        vec![tool_turn("call-1", "timeNow", "{}", usage(1, 1))],
        ScriptedRuntime::answering("13:00"),
    )
    .await;

    // W5b-i PIN UPDATE: each round's boundary now precedes its `tool_result` (the
    // scheduler delivers at the next head drain — the same re-order the single-round pin
    // above records), and the LAST round's `tool_result` still precedes the exhaustion
    // error because the head drains deliveries BEFORE the budget check.
    assert_eq!(
        types(&finished.events),
        vec![
            "start",
            "usage",
            "tool_call",
            "attempt_commit",
            "tool_result",
            "usage",
            "tool_call",
            "attempt_commit",
            "tool_result",
            "error",
        ],
        "two rounds, then the loop gives up. `usage` rides the request, so it always precedes the \
         calls that request asked for (`harness.ts:6656` precedes `:6739`)"
    );
    assert_eq!(
        finished.events.last(),
        Some(&json!({
            "type": "error",
            "agent": "primary",
            "error": {
                "message": "Agent \"primary\" requested tools more than 2 times without answering."
            },
            "thread": {"id": "<invocation>"},
        })),
        "the sentence names the bound the run hit"
    );
    assert_eq!(
        finished.outcome.error.as_deref(),
        Some("Agent \"primary\" requested tools more than 2 times without answering.")
    );
    assert!(!finished.outcome.cancelled);
    assert_eq!(finished.outcome.stop_reason, None);

    // ROLLBACK: the run consumed two rounds of transcript and hands back NONE of it, because
    // the store REPLACES the conversation with whatever comes back.
    assert_eq!(finished.outcome.messages, vec![]);
    assert_eq!(
        finished.calls.len(),
        2,
        "both rounds did real work before the loop gave up"
    );
}

#[tokio::test]
async fn a_cancelled_run_reports_no_error_and_keeps_the_original_transcript() {
    let case = Case {
        transcript: vec![HarnessMessage::User {
            content: "an earlier question".to_owned(),
            attachments: vec![],

            included: None,
            message_id: None,
        }],
        ..Case::default()
    };
    let (base, _provider_state) = provider(vec![answered("Four.", usage(10, 2))]).await;
    let runtime = ScriptedRuntime::answering("unused");
    let signal = CancellationToken::new();
    let events: Arc<Mutex<Vec<HarnessEvent>>> = Arc::new(Mutex::new(Vec::new()));

    // Cancelled BEFORE the first boundary: the abort check at the top of the loop stops it.
    signal.cancel();

    let outcome = turn::AgentExecutor::new()
        .run(input(
            &case,
            &base,
            runtime.clone(),
            signal,
            Arc::clone(&events),
            None,
        ))
        .await;

    let collected: Vec<Value> = events
        .lock()
        .expect("the event lock is uncontended")
        .iter()
        .map(|event| serde_json::to_value(event).expect("an event serializes"))
        .collect();

    assert_eq!(
        masked(&collected),
        vec![json!({
            "type": "start",
            "agent": "primary",
            "model": "model-of-the-hour",
            "thread": {"id": "<invocation>", "input": "What is 2 + 2?"},
        })],
        "an aborted run opens, stops at the first boundary, and never raises an error frame"
    );
    assert_eq!(
        outcome,
        TurnOutcome {
            usage: None,
            error: None,
            cancelled: true,
            messages: case.transcript.clone(),
            stop_reason: None,
            // Nothing was drained, so nothing is owed back; a run that DID drain steering before an
            // abort reports it here and the store discards it (a stop drops the guidance).
            unused_steering: Vec::new(),
        },
        "cancellation is a control outcome: the conversation stays exactly as it was"
    );
    assert!(runtime.calls().is_empty(), "no tool ran for an aborted run");
}

#[tokio::test]
async fn completed_tool_errors_take_precedence_over_concurrent_cancellation() {
    for error in [
        "remote refused",
        "Remote callback request failed: connection refused",
        "Remote callback answered HTTP 502: policy unavailable",
    ] {
        let signal = CancellationToken::new();
        let case = Case {
            tools: vec![ToolDecl {
                name: "remote".to_owned(),
                description: "remote failure fixture".to_owned(),
                parameters: Some(json!({"type":"object","properties":{}})),
            }],
            signal: Some(signal.clone()),
            ..Case::default()
        };
        let outcome = if error == "remote refused" {
            // The host's thrown `{error:"remote refused"}` is converted by the real remote result
            // boundary before it enters the cancellation race.
            typecrate_harness::remote_callback::tool_outcome_from_response(
                json!({"error":"remote refused"}),
                7,
            )
        } else {
            failed(error)
        };
        let runtime = ScriptedRuntime::cancelling("remote", outcome, signal);
        let finished = run(
            case,
            vec![tool_turn("call-1", "remote", "{}", usage(1, 1))],
            runtime,
        )
        .await;

        assert_eq!(finished.outcome.error.as_deref(), Some(error));
        assert!(!finished.outcome.cancelled, "{error}");
        assert_eq!(finished.outcome.stop_reason.as_deref(), Some("api-error"));
        assert!(
            finished
                .outcome
                .messages
                .iter()
                .any(|message| { matches!(message, HarnessMessage::Assistant { .. }) }),
            "the committed assistant round survives {error}"
        );
        assert!(
            finished.outcome.messages.iter().any(|message| {
                matches!(message, HarnessMessage::Tool { content, .. } if content == error)
            }),
            "the completed tool error survives {error}"
        );
    }
}

#[tokio::test]
async fn cancellation_without_a_completed_error_remains_cancelled() {
    let signal = CancellationToken::new();
    let case = Case {
        tools: vec![ToolDecl {
            name: "remote".to_owned(),
            description: "errorless cancellation fixture".to_owned(),
            parameters: Some(json!({"type":"object","properties":{}})),
        }],
        signal: Some(signal.clone()),
        ..Case::default()
    };
    let outcome = ToolExecOutcome {
        ok: false,
        content: "errorless failure".to_owned(),
        panels: None,
        media: None,
        attachments: Vec::new(),
        error: None,
        duration_ms: 7,
        result_ok: None,
    };
    let runtime = ScriptedRuntime::cancelling("remote", outcome, signal);
    let finished = run(
        case,
        vec![tool_turn("call-1", "remote", "{}", usage(1, 1))],
        runtime,
    )
    .await;

    assert!(finished.outcome.cancelled);
    assert_eq!(finished.outcome.error, None);
    assert!(
        !finished
            .outcome
            .messages
            .iter()
            .any(|message| matches!(message, HarnessMessage::Tool { .. }))
    );
}

/// The R1 hold double: the loop head's predicate is the only thing under test — no store, no
/// ledger, the flag IS the bookkeeping.
struct HoldHost {
    open: AtomicBool,
}

impl ActionHost for HoldHost {
    fn request(&self, _request: Value) -> BoxFuture<'static, Result<Value, String>> {
        Box::pin(async { Ok(json!({"answeredBy": "owner"})) })
    }

    fn owns_unsettled_question(&self, _turn_id: &str) -> bool {
        self.open.load(Ordering::SeqCst)
    }
}

#[tokio::test]
async fn the_loop_head_holds_a_run_that_owns_an_unsettled_question() {
    // R1 (harness.ts:17389-17424, the head seat at :17939-17965): a run owning an unsettled
    // question asks its model NOTHING until the question settles, and the hold sits at the
    // loop head so a soft wake between the two parks cannot re-prompt with a pending
    // placeholder. The double holds the question open from BEFORE the first request: the run
    // must park without ever reaching the provider, and the cancellation re-check must end
    // the wait without spending one (the R10 boundary inside the guard).
    let host = Arc::new(HoldHost {
        open: AtomicBool::new(true),
    }) as Arc<dyn ActionHost>;
    let case = Case {
        action_host: Some(host),
        ..Case::default()
    };

    let (base, provider_state) = provider(vec![answered("never asked", usage(10, 2))]).await;
    let signal = CancellationToken::new();
    let events: Arc<Mutex<Vec<HarnessEvent>>> = Arc::new(Mutex::new(Vec::new()));

    let run = tokio::spawn(turn::AgentExecutor::new().run(input(
        &case,
        &base,
        ScriptedRuntime::answering("unused"),
        signal.clone(),
        Arc::clone(&events),
        None,
    )));

    // The head parks BEFORE the first request: give it a generous window, then read the
    // provider's own ledger.
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert!(
        provider_state
            .seen
            .lock()
            .expect("the request lock is uncontended")
            .is_empty(),
        "the hold parks the run before its first provider request"
    );

    // The cancellation re-check ends the wait: a cancelled run spends no request (R10).
    signal.cancel();

    let outcome = run.await.expect("the run's task");
    assert!(outcome.cancelled);
    assert!(
        provider_state
            .seen
            .lock()
            .expect("the request lock is uncontended")
            .is_empty()
    );
}

#[tokio::test]
async fn an_await_free_head_stays_await_free_when_no_question_is_open() {
    // The predicate guard's other leg (harness.ts:17948-17954): an UNANSWERED-QUESTION-FREE
    // round must stay await-free — with the host present but the question closed, the run
    // takes its ordinary first turn with no scheduling change.
    let host = Arc::new(HoldHost {
        open: AtomicBool::new(false),
    }) as Arc<dyn ActionHost>;

    let finished = run(
        Case {
            action_host: Some(host),
            ..Case::default()
        },
        vec![answered("Four.", usage(10, 2))],
        ScriptedRuntime::answering("unused"),
    )
    .await;

    assert!(!finished.outcome.cancelled);
    assert_eq!(finished.requests.len(), 1);
}

#[tokio::test]
async fn guidance_queued_during_a_run_buys_exactly_one_more_turn() {
    let finished = run(
        Case {
            // Delivered while request 1 is in flight; the blank steer is dropped by the drain,
            // so only the real one reaches the model.
            steer_on_request: Some(1),
            steering: vec!["Answer in French.".to_owned(), "   ".to_owned()],
            ..Case::default()
        },
        vec![
            answered("Four.", usage(4, 1)),
            answered("Quatre.", usage(5, 2)),
        ],
        ScriptedRuntime::answering("unused"),
    )
    .await;

    assert_eq!(
        finished.events,
        vec![
            json!({
                "type": "start",
                "agent": "primary",
                "model": "model-of-the-hour",
                "thread": {"id": "<invocation>", "input": "What is 2 + 2?"},
            }),
            json!({
                "type": "text",
                "agent": "primary",
                "delta": "Four.",
                "thread": {"id": "<invocation>"},
            }),
            json!({
                "type": "usage",
                "agent": "primary",
                "usage": {"input": 4, "output": 1, "total": 5},
                "thread": {"id": "<invocation>"},
            }),
            json!({
                "type": "attempt_commit",
                "agent": "primary",
                "attempt": 1,
                "maxAttempts": 11,
                "thread": {"id": "<invocation>"},
            }),
            json!({
                "type": "text",
                "agent": "primary",
                "delta": "Quatre.",
                "thread": {"id": "<invocation>"},
            }),
            json!({
                "type": "usage",
                "agent": "primary",
                "usage": {"input": 5, "output": 2, "total": 7},
                "thread": {"id": "<invocation>"},
            }),
            json!({
                "type": "done",
                "agent": "primary",
                "message": {
                    "role": "assistant",
                    "content": "Quatre.",
                    "reasoning": "",
                    "toolCalls": [],
                    "model": "model-of-the-hour",
                    "stopReason": "stop",
                    "usage": {"input": 5, "output": 2, "total": 7},
                },
                "thread": {"id": "<invocation>"},
            }),
        ],
        "the superseded answer is committed, then the guidance is asked about once"
    );

    // The guidance is committed as its own user turn before the next request.
    assert_eq!(
        finished.requests[1]["messages"],
        json!([
            {"role": "system", "content": "Answer briefly."},
            {"role": "user", "content": "What is 2 + 2?"},
            {"role": "assistant", "content": "Four."},
            {"role": "user", "content": "Answer in French."},
        ])
    );
    assert_eq!(
        finished.requests.len(),
        2,
        "one extra turn, not a steering loop"
    );
}

#[tokio::test]
async fn a_steer_already_queued_when_the_run_starts_is_committed_first() {
    let finished = run(
        Case {
            steering: vec!["Answer in French.".to_owned()],
            ..Case::default()
        },
        vec![answered("Quatre.", usage(4, 1))],
        ScriptedRuntime::answering("unused"),
    )
    .await;

    assert_eq!(
        types(&finished.events),
        vec!["start", "attempt_commit", "text", "usage", "done"],
        "guidance that predates the first request is applied BEFORE it, and committed on arrival \
         because it is recorded history rather than the partial output of a retryable attempt"
    );
    assert_eq!(
        finished.requests[0]["messages"],
        json!([
            {"role": "system", "content": "Answer briefly."},
            {"role": "user", "content": "What is 2 + 2?"},
            {"role": "user", "content": "Answer in French."},
        ]),
        "the steer is part of the conversation the model is shown, once"
    );
    assert_eq!(
        finished.requests.len(),
        1,
        "a steer applied before a request costs no extra turn"
    );
}

#[tokio::test]
async fn a_malformed_argument_string_is_answered_without_reaching_the_tool() {
    let runtime = ScriptedRuntime::answering("13:00");
    let finished = run(
        Case::default(),
        vec![
            tool_turn("call-1", "timeNow", "{\"broken", usage(2, 1)),
            answered("Done.", usage(3, 1)),
        ],
        runtime.clone(),
    )
    .await;

    let results: Vec<&Value> = finished
        .events
        .iter()
        .filter(|event| event["type"] == json!("tool_result"))
        .collect();

    assert_eq!(results.len(), 1);
    assert_eq!(results[0]["isError"], json!(true));
    assert_eq!(results[0]["outcome"], json!("failed"));
    assert_eq!(results[0]["callId"], json!("call-1"));
    assert_eq!(
        results[0].get("durationMs"),
        None,
        "a call that never executed reports no span"
    );
    assert!(
        results[0]["content"]
            .as_str()
            .unwrap_or_default()
            .starts_with("Tool \"timeNow\" received malformed JSON arguments: "),
        "the parse error is the answer the model reads: {}",
        results[0]["content"]
    );
    assert_eq!(runtime.calls(), vec![], "the tool body never ran");

    let content = results[0]["content"].clone();

    assert_eq!(
        finished.requests[1]["messages"][3],
        json!({"role": "tool", "tool_call_id": "call-1", "content": content, "name": "timeNow"}),
        "the transcript still answers the call, so the next request is valid"
    );
}

#[tokio::test]
async fn a_failing_tool_is_a_completed_round_not_a_failed_run() {
    let finished = run(
        Case::default(),
        vec![
            tool_turn("call-1", "timeNow", "{}", usage(2, 1)),
            answered("Never mind.", usage(3, 1)),
        ],
        ScriptedRuntime::scripted("timeNow", failed("Tool \"timeNow\" failed: no clock.")),
    )
    .await;

    let result = finished
        .events
        .iter()
        .find(|event| event["type"] == json!("tool_result"))
        .expect("a tool round answers");

    assert_eq!(result["isError"], json!(true));
    assert_eq!(result["outcome"], json!("failed"));
    assert_eq!(
        result["durationMs"],
        json!(7),
        "the call DID execute and reports its span"
    );
    assert_eq!(
        finished.outcome.error, None,
        "a failed tool is not a failed turn"
    );
    assert_eq!(
        finished
            .events
            .last()
            .expect("a finished run ends with a frame")["type"],
        json!("done")
    );
}

#[tokio::test]
async fn an_existing_system_entry_is_never_duplicated() {
    let finished = run(
        Case {
            transcript: vec![HarnessMessage::System {
                content: "The store's own ladder.".to_owned(),

                included: None,
                message_id: None,
            }],
            ..Case::default()
        },
        vec![answered("Four.", usage(1, 1))],
        ScriptedRuntime::answering("unused"),
    )
    .await;

    assert_eq!(
        finished.requests[0]["messages"],
        json!([
            {"role": "system", "content": "The store's own ladder."},
            {"role": "user", "content": "What is 2 + 2?"},
        ]),
        "the store owns the instruction, so a transcript that already leads with one is used as is"
    );
    assert_eq!(finished.outcome.messages.len(), 3);
}

#[tokio::test]
async fn a_recorded_transcript_continues_the_conversation() {
    let history = vec![
        HarnessMessage::User {
            content: "Earlier question".to_owned(),
            attachments: vec![],

            included: None,
            message_id: None,
        },
        HarnessMessage::Assistant {
            content: "Earlier answer".to_owned(),
            tool_calls: vec![],
            reasoning: None,

            included: None,
            reasoning_included: None,
            message_id: None,
        },
    ];
    let case = Case {
        transcript: history.clone(),
        ..Case::default()
    };
    let finished = run(
        case,
        vec![answered("Four.", usage(1, 1))],
        ScriptedRuntime::answering("unused"),
    )
    .await;

    assert_eq!(
        finished.requests[0]["messages"],
        json!([
            {"role": "system", "content": "Answer briefly."},
            {"role": "user", "content": "Earlier question"},
            {"role": "assistant", "content": "Earlier answer"},
            {"role": "user", "content": "What is 2 + 2?"},
        ]),
        "the run continues the conversation the store recorded instead of starting a new one"
    );

    // The returned transcript REPLACES the store's conversation, so it must still carry the
    // history it was handed.
    let returned: Vec<&HarnessMessage> = finished.outcome.messages.iter().collect();

    // Two recorded entries, the new prompt, and the answer.
    assert_eq!(returned.len(), 4);
    assert_eq!(&finished.outcome.messages[..2], &history[..]);
    // W12a PIN UPDATE: the prompt minted against the id-less seed it entered, so it is msg-1
    // (the seed itself is a bare-executor fixture the store's restore backfill would mint).
    assert_eq!(
        finished.outcome.messages[2],
        HarnessMessage::User {
            content: "What is 2 + 2?".to_owned(),
            attachments: vec![],

            included: None,
            message_id: Some("msg-1".to_owned()),
        }
    );
}

#[tokio::test]
async fn a_zero_iteration_budget_falls_back_to_the_library_default() {
    // The library default is NO LIMIT: the optional safeguard is off unless a host names
    // a finite count.
    assert_eq!(DEFAULT_MAX_ITERATIONS, u64::MAX);

    let finished = run(
        Case {
            max_iterations: 0,
            ..Case::default()
        },
        vec![answered("Four.", usage(1, 1))],
        ScriptedRuntime::answering("unused"),
    )
    .await;

    assert_eq!(
        finished
            .events
            .last()
            .expect("a finished run ends with a frame")["type"],
        json!("done")
    );
    assert_eq!(finished.outcome.stop_reason.as_deref(), Some("stop"));
}

#[tokio::test]
async fn every_frame_of_a_run_carries_one_invocation_identity() {
    let finished = run(
        Case::default(),
        vec![answered("Four.", usage(1, 1))],
        ScriptedRuntime::answering("unused"),
    )
    .await;

    // The masked copy replaced the id, so the minted value comes from the raw frames.
    let minted = finished.raw[0]["thread"]["id"]
        .as_str()
        .expect("the raw start frame keeps the minted id")
        .to_owned();

    assert_eq!(finished.events[0]["thread"]["id"], json!("<invocation>"));
    assert_eq!(minted.len(), 36, "a uuid v4 string");

    let parsed = uuid::Uuid::parse_str(&minted).expect("the invocation id is a uuid");

    assert_eq!(parsed.get_version_num(), 4);

    for frame in &finished.raw {
        assert_eq!(
            frame["thread"]["id"],
            json!(minted),
            "one run, one identity, on every frame"
        );
        assert_eq!(frame["agent"], json!(PRIMARY_AGENT));
    }

    assert_eq!(PRIMARY_AGENT, "primary");
}
