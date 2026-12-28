//! W5b-ii: the `toolCancel` control dispatch, the `sleep` timer door, the pending-only
//! declaration window, and the async-ping board reads — pinned end to end.
//!
//! WHAT THIS FILE PINS (the acceptance criteria, one test each):
//!   * toolCancel PENDING → the cancel receipt + the cancelled delivery settling the
//!     placeholder, and the late result ignored exactly once;
//!   * toolCancel SETTLED → `alreadySettled:true` success; FOREIGN id → the exact
//!     rejection sentence; SCOPE LOCALITY — a sibling run's call id is foreign;
//!   * a cancelled `actionRequest` call's minted questions are RELEASED (the store's
//!     question table settles them with the cancellation sentence);
//!   * the DECLARATION WINDOW: `toolCancel` declared iff the board is non-empty and the
//!     name is not withheld, absent from the standing set, with the reserved `async`
//!     switch advertised on its copy;
//!   * `alreadyAvailable` reports it under the window but NEVER for the calling
//!     `toolRequest` itself;
//!   * sleep: the dual-shape read (bare number / wrapper), fraction seconds, the
//!     already-cancelled-signal-no-timer arm, the end-to-end SYNC-GROUP parity (the run
//!     parks, the next request carries the real result, no placeholder round-trip), and
//!     the cancel-doors notice substitution;
//!   * async-ping: the heartbeat arms only for async-resolving pending work (a sync
//!     pending call alone does NOT arm), wake-anyway for an unanswerable name, the
//!     sweep filter, and `async_pending` reading the REAL board.
//!
//! The scaffolding mirrors `tests/scheduler_turn.rs` (scripted provider + scripted
//! runtime); the store-backed tests add a REAL store over the same doubles, and the
//! sleep end-to-end tests run the REAL `ToolRegistry` so the dispatch arms are exercised.

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::Response;
use futures_util::future::BoxFuture;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use typecrate_harness::agents::AgentCatalogue;
use typecrate_harness::config::HarnessRuntimeSettings;
use typecrate_harness::contract::{
    CreateSessionRequest, HarnessEvent, ProviderConfig, SubmitTaskRequest, TaskReceipt, ToolDecl,
    ToolDetail, ToolSummary,
};
use typecrate_harness::events::EventHub;
use typecrate_harness::ports::{
    ToolExecCtx, ToolExecOutcome, ToolPolicy, ToolRuntime, TurnExecutor, TurnInput,
};
use typecrate_harness::projector::TurnProjectorFactory;
use typecrate_harness::registry::HarnessRegistry;
use typecrate_harness::scheduler::RunBoard;
use typecrate_harness::store::actions::StoreTaskHost;
use typecrate_harness::store::{Store, StoreConfig};
use typecrate_harness::tools::ToolRegistry;
use typecrate_harness::turn;

// ---------------------------------------------------------------------------
// The scripted provider (mirrors tests/scheduler_turn.rs)
// ---------------------------------------------------------------------------

/// One scripted provider answer: a 200 `text/event-stream` body.
struct Answer(String);

/// The provider: a queue of answers and every request body it saw. The last entry
/// REPEATS, so a test that expects an unbounded loop scripts one answer and gets it.
struct Provider {
    answers: Mutex<VecDeque<Answer>>,
    seen: Mutex<Vec<Value>>,
}

impl Provider {
    fn next(&self) -> (u16, String) {
        let mut queue = self.answers.lock().expect("the answer lock is uncontended");

        if queue.len() > 1 {
            let Answer(body) = queue.pop_front().expect("a non-empty queue");

            return (200, body);
        }

        queue
            .front()
            .map(|Answer(body)| (200, body.clone()))
            .unwrap_or_else(|| (500, "the script is empty".to_owned()))
    }

    fn request_count(&self) -> usize {
        self.seen
            .lock()
            .expect("the request lock is uncontended")
            .len()
    }
}

async fn handle(State(state): State<Arc<Provider>>, request: axum::Json<Value>) -> Response {
    let mut seen = state.seen.lock().expect("the request lock is uncontended");

    seen.push(request.0);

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

async fn provider(answers: Vec<Answer>) -> (String, Arc<Provider>) {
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

fn frame(value: Value) -> String {
    format!(
        "data: {}\n\n",
        serde_json::to_string(&value).expect("a frame serializes")
    )
}

fn stream(frames: &[Value]) -> Answer {
    let mut body = frames
        .iter()
        .map(|frame_value| frame(frame_value.clone()))
        .collect::<String>();

    body.push_str("data: [DONE]\n\n");
    Answer(body)
}

fn answered(text: &str) -> Answer {
    stream(&[
        json!({"choices": [{"delta": {"content": text}}]}),
        json!({"choices": [{"delta": {}, "finish_reason": "stop"}], "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2}}),
    ])
}

/// ONE tool-requesting answer carrying N calls, in the model's order.
fn tool_turn_multi(calls: &[(&str, &str, &str)]) -> Answer {
    let deltas: Vec<Value> = calls
        .iter()
        .enumerate()
        .map(|(index, (id, name, arguments))| {
            json!({"index": index, "id": id, "type": "function", "function": {"name": name, "arguments": arguments}})
        })
        .collect();

    stream(&[json!({"choices": [{
        "delta": {"tool_calls": deltas},
        "finish_reason": "tool_calls",
    }], "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2}})])
}

// ---------------------------------------------------------------------------
// The scripted tool runtime: per-name answer + settle delay
// ---------------------------------------------------------------------------

/// A runtime whose answer per name carries the delay the body waits before settling, so
/// a test controls WHICH completion lands first.
struct DelayedRuntime {
    answers: std::collections::BTreeMap<String, (ToolExecOutcome, Duration)>,
    default: ToolExecOutcome,
    calls: Mutex<Vec<String>>,
}

impl DelayedRuntime {
    fn new(answers: Vec<(&str, ToolExecOutcome, Duration)>) -> Arc<Self> {
        Arc::new(Self {
            answers: std::collections::BTreeMap::from_iter(
                answers
                    .into_iter()
                    .map(|(name, outcome, delay)| (name.to_owned(), (outcome, delay))),
            ),
            default: completed("answered", 1),
            calls: Mutex::new(Vec::new()),
        })
    }
}

impl ToolRuntime for DelayedRuntime {
    fn declarations(&self, _policy: &ToolPolicy) -> Vec<ToolDecl> {
        Vec::new()
    }

    fn summaries(&self) -> Vec<ToolSummary> {
        Vec::new()
    }

    fn catalogue_summaries(&self) -> Vec<ToolSummary> {
        Vec::new()
    }

    fn detail(&self, _name: &str) -> Option<ToolDetail> {
        None
    }

    fn execute(&self, ctx: ToolExecCtx) -> BoxFuture<'static, ToolExecOutcome> {
        self.calls
            .lock()
            .expect("the call lock is uncontended")
            .push(ctx.name.clone());

        let scripted = self.answers.get(&ctx.name).cloned();
        let default = self.default.clone();

        Box::pin(async move {
            match scripted {
                Some((outcome, delay)) => {
                    tokio::time::sleep(delay).await;
                    outcome
                }
                None => default,
            }
        })
    }
}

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

// ---------------------------------------------------------------------------
// The bare-executor harness (mirrors tests/scheduler_turn.rs, plus a turn id)
// ---------------------------------------------------------------------------

/// One finished bare-executor run: its events and the provider's request bodies.
struct Finished {
    events: Vec<Value>,
    requests: Vec<Value>,
}

/// One bare run on a NAMED turn over a GIVEN board — the sibling-scope test shares one
/// board between two runs, and the scope IS the turn id.
async fn run_on(
    board: Arc<RunBoard>,
    turn_id: &str,
    answers: Vec<Answer>,
    runtime: Arc<dyn ToolRuntime>,
) -> Finished {
    let (base, provider_state) = provider(answers).await;
    let signal = CancellationToken::new();

    let events: Arc<Mutex<Vec<HarnessEvent>>> = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&events);

    let input = TurnInput {
        run_options: None,
        remote_callback: None,
        agent: Default::default(),
        agent_runs: None,
        agent_ledger: None,
        session_id: "session-1".to_owned(),
        turn_id: turn_id.to_owned(),
        index: 0,
        prompt: "go".to_owned(),
        append_prompt: true,
        thread_id: format!("thread-{turn_id}"),
        system_instruction: "Answer briefly.".to_owned(),
        transcript: Vec::new(),
        tools: Vec::new(),
        provider: ProviderConfig {
            base_url: base,
            api_key: Some("secret-key".to_owned()),
            model: "model-of-the-hour".to_owned(),
            headers: BTreeMap::new(),
            sampling: None,
        },
        attachments: Vec::new(),
        signal,
        steering: None,
        cwd: std::env::current_dir().unwrap_or_default(),
        emit: Arc::new(move |event: HarnessEvent| {
            sink.lock()
                .expect("the event lock is uncontended")
                .push(event);
        }),
        tool_runtime: runtime,
        action_host: None,
        task_host: None,
        browser_host: None,
        tool_ledger: None,
        tool_discovery: None,
        max_iterations: 6,
        scheduler: Arc::clone(&board),
        plugin_bus: None,
        delegation: None,
        run_seed: None,
    };

    let _outcome = turn::AgentExecutor::new().run(input).await;

    let collected: Vec<Value> = events
        .lock()
        .expect("the event lock is uncontended")
        .iter()
        .map(|event| serde_json::to_value(event).expect("an event serializes"))
        .collect();

    Finished {
        events: collected,
        requests: provider_state
            .seen
            .lock()
            .expect("the request lock is uncontended")
            .clone(),
    }
}

async fn run(turn_id: &str, answers: Vec<Answer>, runtime: Arc<dyn ToolRuntime>) -> Finished {
    run_on(RunBoard::new(), turn_id, answers, runtime).await
}

/// The tool messages of one request body, in order.
fn tool_messages(request: &Value) -> Vec<&Value> {
    request["messages"]
        .as_array()
        .expect("a messages array")
        .iter()
        .filter(|message| message["role"] == json!("tool"))
        .collect()
}

/// Waits until `condition` holds, yielding between polls; a wall-clock bound keeps a
/// regression a failure rather than a hang.
async fn waits_for(label: &str, condition: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while !condition() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("`{label}` never came to pass within the bound"));
}

// ---------------------------------------------------------------------------
// 1. toolCancel: the pending arm
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_pending_call_is_cancelled_with_its_receipt_and_the_cancelled_delivery_settles_the_placeholder()
 {
    let runtime = DelayedRuntime::new(vec![(
        "shell",
        completed("the late answer", 3),
        Duration::from_millis(60),
    )]);

    let finished = run(
        "turn-1",
        vec![
            tool_turn_multi(&[
                ("call-1", "shell", "{\"async\":true}"),
                ("call-2", "toolCancel", "{\"callId\":\"call-1\"}"),
            ]),
            answered("done"),
        ],
        runtime,
    )
    .await;

    // ONE follow-up request: the receipt (committed inline at the intercept) and the
    // cancelled delivery (the scheduler's `on_settled`) both land before it, and the
    // LATE shell result is data on a dead task — ignored exactly once.
    assert_eq!(
        finished.requests.len(),
        2,
        "the receipt costs no extra request"
    );

    let tools = tool_messages(&finished.requests[1]);

    assert_eq!(tools.len(), 2, "one tool message per call, in call order");
    assert_eq!(
        tools[0]["content"],
        json!(
            "Tool call \"shell\" (call-1) was cancelled before it completed; no result is available."
        ),
        "the cancelled delivery's sentence, and NOT the late result"
    );
    assert_eq!(
        serde_json::from_str::<Value>(tools[1]["content"].as_str().expect("a receipt"))
            .expect("the receipt is JSON"),
        // W7b/T16 (M6, `harness.ts:13573-13582`): the receipt echoes the ids it can PROVE —
        // a fork's call adds `branchId`/`invocationId`; ANY run that owns a conversation adds
        // `threadId` (this fixture's turns run on `thread-<turn id>`).
        json!({
            "cancelled": true,
            "callId": "call-1",
            "name": "shell",
            "threadId": "thread-turn-1",
        }),
        "the cancel receipt: the acknowledged shape + the proven threadId, `pending` read AFTER the removal"
    );

    // The receipt's own frame: completed, zero span, and the board WITHOUT the cancelled
    // call (remove-before-acknowledge).
    let receipt_frame = finished
        .events
        .iter()
        .find(|event| event["type"] == json!("tool_result") && event["callId"] == json!("call-2"))
        .expect("the receipt frame");

    assert_eq!(receipt_frame["outcome"], json!("completed"));
    assert_eq!(receipt_frame["durationMs"], json!(0));
    assert!(
        receipt_frame.get("pending").is_none(),
        "the receipt's pending list is already accurate — and an empty list is omitted, exactly \
         as the TS `pending.length === 0` guard omits it"
    );
}

// ---------------------------------------------------------------------------
// 2. toolCancel: the settled arm (idempotence)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_settled_call_answers_already_settled_as_a_success() {
    let runtime = DelayedRuntime::new(vec![("read", completed("read ok", 1), Duration::ZERO)]);

    let finished = run(
        "turn-1",
        vec![
            tool_turn_multi(&[("call-1", "read", "{}")]),
            tool_turn_multi(&[("call-2", "toolCancel", "{\"callId\":\"call-1\"}")]),
            answered("done"),
        ],
        runtime,
    )
    .await;

    let tools = tool_messages(&finished.requests[2]);

    assert_eq!(tools.len(), 2);
    assert_eq!(
        serde_json::from_str::<Value>(tools[1]["content"].as_str().expect("a receipt"))
            .expect("the receipt is JSON"),
        json!({
            "cancelled": true,
            "callId": "call-1",
            "name": "read",
            "alreadySettled": true,
            // W7b/T16 (M6): the proven-id echo rides the settled arm too.
            "threadId": "thread-turn-1",
        }),
        "the settled arm: SUCCESS with the flag that says it had already reached a terminal state"
    );

    let receipt_frame = finished
        .events
        .iter()
        .find(|event| event["type"] == json!("tool_result") && event["callId"] == json!("call-2"))
        .expect("the receipt frame");

    assert_eq!(
        receipt_frame["outcome"],
        json!("completed"),
        "the control outcome is a success, not an error"
    );
}

// ---------------------------------------------------------------------------
// 3. toolCancel: the foreign/unknown arm
// ---------------------------------------------------------------------------

/// The exact rejection sentence (`harness.ts:13522-13525`), verbatim.
const FOREIGN_REFUSAL: &str = "No tool call \"nope\" was started in this run, so there is nothing to cancel. Pass the callId of a call this run started (see the pending list or the tool_call event), or the branchId a threadFork answer reported.";

#[tokio::test]
async fn a_foreign_call_id_is_refused_with_the_reference_sentence() {
    let finished = run(
        "turn-1",
        vec![
            tool_turn_multi(&[("call-1", "toolCancel", "{\"callId\":\"nope\"}")]),
            answered("done"),
        ],
        DelayedRuntime::new(Vec::new()),
    )
    .await;

    let tools = tool_messages(&finished.requests[1]);

    assert_eq!(tools.len(), 1);
    assert_eq!(tools[0]["content"], json!(FOREIGN_REFUSAL));

    let frame = finished
        .events
        .iter()
        .find(|event| event["type"] == json!("tool_result") && event["callId"] == json!("call-1"))
        .expect("the refusal frame");

    assert_eq!(frame["outcome"], json!("rejected"));
    assert_eq!(frame["isError"], json!(true));
    assert!(
        frame.get("durationMs").is_none(),
        "a call that never executed reports no span"
    );
}

// ---------------------------------------------------------------------------
// 4. toolCancel: scope locality — a sibling run's call id is foreign
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_sibling_runs_call_id_is_foreign_to_this_run() {
    let board = RunBoard::new();
    let runtime = DelayedRuntime::new(vec![(
        "waitTool",
        completed("the late answer", 4),
        Duration::from_millis(150),
    )]);

    // Run A launches an async call and PARKS at its second request (`done{pending}`),
    // leaving `call-a` on the shared board under scope `turn-a`.
    let sibling = tokio::spawn(run_on(
        Arc::clone(&board),
        "turn-a",
        vec![
            tool_turn_multi(&[("call-a", "waitTool", "{\"async\":true}")]),
            answered("a done"),
        ],
        runtime.clone(),
    ));

    waits_for("the sibling's call to be pending", || {
        !board.board.pending(None).is_empty()
    })
    .await;

    // Run B (scope `turn-b`) names the sibling's call id: its own board has no such task
    // and its own history has no record — the refusal, not a cancellation.
    let foreign = run(
        "turn-b",
        vec![
            tool_turn_multi(&[("call-b", "toolCancel", "{\"callId\":\"call-a\"}")]),
            answered("b done"),
        ],
        runtime,
    )
    .await;

    let tools = tool_messages(&foreign.requests[1]);

    assert_eq!(tools.len(), 1);
    assert_eq!(
        tools[0]["content"],
        json!(
            "No tool call \"call-a\" was started in this run, so there is nothing to cancel. Pass the callId of a call this run started (see the pending list or the tool_call event), or the branchId a threadFork answer reported."
        ),
        "the sibling's id is foreign: the scope-local refusal"
    );

    let _ = sibling.await;
}

// ---------------------------------------------------------------------------
// The store-backed fixture (the release + window tests)
// ---------------------------------------------------------------------------

/// A real `Store` over the scripted provider and a runtime, with the REAL turn executor.
struct StoreFixture {
    store: Arc<Store>,
    directory: std::path::PathBuf,
    provider_state: Arc<Provider>,
}

impl StoreFixture {
    async fn new(name: &str, answers: Vec<Answer>, runtime: Arc<dyn ToolRuntime>) -> Self {
        let (base, provider_state) = provider(answers).await;
        let directory = typecrate_harness::package_root::repo_root()
            .join("Temp")
            .join("typecrate-harness")
            .join("tool-cancel-sleep")
            .join(format!("{}-{name}", std::process::id()));

        let _ = std::fs::remove_dir_all(&directory);
        std::fs::create_dir_all(&directory).expect("a fixture directory is creatable");

        let settings = HarnessRuntimeSettings {
            base_url: base,
            api_key: "fixture".to_owned(),
            model: "local/basalt".to_owned(),
        };

        let registry = Arc::new(HarnessRegistry::shipped(&settings, Vec::new()));

        let store = Arc::new(Store::open(
            StoreConfig::at(&directory),
            settings,
            Arc::new(AgentCatalogue::builtin()),
            runtime,
            turn::AgentExecutor::new(),
            TurnProjectorFactory::new(),
            registry,
            Arc::new(EventHub::new()),
            Some(Arc::new(StoreTaskHost::new())),
        ));

        Self {
            store,
            directory,
            provider_state,
        }
    }

    async fn session_and_thread(&self) -> (String, String) {
        let created = self
            .store
            .create_session(&CreateSessionRequest {
                harness: "instruct".to_owned(),
                title: None,
                settings: None,
            })
            .await
            .expect("a shipped preset creates a session");

        let session_id = created["session"]["id"]
            .as_str()
            .expect("the session row carries an id")
            .to_owned();

        let (thread, _) = self
            .store
            .create_thread(&session_id, &json!({}))
            .await
            .expect("the primary agent opens a conversation");

        let thread_id = thread["thread"]["id"]
            .as_str()
            .expect("the thread row carries an id")
            .to_owned();

        (session_id, thread_id)
    }

    async fn submit(&self, session_id: &str, thread_id: &str, input: &str) -> TaskReceipt {
        let receipt = self
            .store
            .submit_task(
                session_id,
                SubmitTaskRequest {
                    run_options: None,
                    input: input.to_owned(),
                    attachments: Vec::new(),
                    references: Vec::new(),
                    thread_id: Some(thread_id.to_owned()),
                },
            )
            .await
            .expect("a text submit on a fresh conversation is accepted");

        serde_json::from_value(receipt).expect("a submit answer is a receipt")
    }

    fn turn_status(&self, session_id: &str, turn_id: &str) -> String {
        self.store
            .lock()
            .session(session_id)
            .and_then(|state| state.turn(turn_id))
            .map(|turn| turn.record.status.clone())
            .unwrap_or_else(|| "gone".to_owned())
    }

    /// The declaration list one session is offered right now (a per-request read).
    fn declarations(&self, session_id: &str) -> Vec<Value> {
        let inner = self.store.lock();
        let state = inner.session(session_id).expect("the session");

        self.store
            .declarations_for(state)
            .into_iter()
            .map(|declaration| {
                json!({
                    "name": declaration.name,
                    "parameters": declaration.parameters,
                })
            })
            .collect()
    }
}

impl Drop for StoreFixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

// ---------------------------------------------------------------------------
// 5. toolCancel releases the cancelled actionRequest's questions
// ---------------------------------------------------------------------------

/// One legal single-form question for the scripted `actionRequest` call.
fn question_arguments() -> Value {
    json!({
        "question": "Which?",
        "recommended": "a",
        "options": [{"id": "a", "label": "A"}, {"id": "b", "label": "B"}],
    })
}

/// The same question with the reserved per-call `async` switch: the call joins NO sync
/// group, so the batch gate can never hold the round — which is what makes the same-round
/// `toolCancel` shape reachable (the hold parks the run at the loop head, so a cancel can
/// only ever arrive inside the launch round itself). The strip keeps the legal spelling
/// from being rejected as an unknown action argument
/// (`tools::validated_action_request`'s reserved-key strip).
fn async_question() -> Value {
    let mut arguments = question_arguments();
    arguments
        .as_object_mut()
        .expect("an object")
        .insert("async".to_owned(), json!(true));
    arguments
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_action_requests_questions_are_released() {
    // THE SAME-ROUND SHAPE — TS's own (`harness.action-request-hold.test.ts:529-592`): the
    // question and its `toolCancel` launch in ONE message. W14a's hold (item 6) parks a run
    // at the loop head while it owns an unsettled question, so a cancel scripted into a
    // LATER round can never arrive — the run parks before its next request fires. Same-round,
    // the intercept releases the question inside the launch round (the straggler window in
    // `answer_tool_cancel` covers the spawn divergence), and the head after the round sees
    // the question already gone.
    let fixture = StoreFixture::new(
        "release",
        vec![
            tool_turn_multi(&[
                ("call-1", "actionRequest", &async_question().to_string()),
                ("call-2", "toolCancel", "{\"callId\":\"call-1\"}"),
            ]),
            answered("done"),
        ],
        ToolRegistry::new() as Arc<dyn ToolRuntime>,
    )
    .await;

    let (session_id, thread_id) = fixture.session_and_thread().await;
    let first = fixture.submit(&session_id, &thread_id, "go").await;

    // The question opens, the cancel releases it inside the launch round, and the turn
    // settles with the release done.
    let settled = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let status = fixture.turn_status(&session_id, &first.turn_id);
            if status == "done" {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;

    if settled.is_err() {
        let status = fixture.turn_status(&session_id, &first.turn_id);
        let inner = fixture.store.lock();
        let state = inner.session(&session_id).expect("the session");
        let requests = fixture
            .provider_state
            .seen
            .lock()
            .expect("the request lock")
            .len();

        panic!(
            "the turn never settled: status={status} requests={requests} pending_actions={:?} active={:?}",
            state.pending_action_rows(),
            state
                .active
                .iter()
                .map(|run| run.turn_id.clone())
                .collect::<Vec<_>>()
        );
    }

    {
        let inner = fixture.store.lock();
        let state = inner.session(&session_id).expect("the session");

        assert!(
            state.pending_action_rows().is_empty(),
            "the cancelled call's question left the live set: {:?}",
            state.pending_action_rows()
        );
        assert_eq!(
            state.completed_actions(64).len(),
            1,
            "the release settled exactly one question"
        );
    }

    // The cancelled delivery wrote the harness's own notice, and the receipt answered.
    let request = fixture
        .provider_state
        .seen
        .lock()
        .expect("the request lock is uncontended")
        .last()
        .cloned()
        .expect("the final request");
    let tools = tool_messages(&request);

    assert!(
        tools.iter().any(|tool| tool["content"]
            == json!("Tool call \"actionRequest\" (call-1) was cancelled before it completed; no result is available.")),
        "the cancelled delivery's sentence: {:?}",
        tools.iter().map(|tool| &tool["content"]).collect::<Vec<_>>()
    );
}

// ---------------------------------------------------------------------------
// 6. The declaration window
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn tool_cancel_is_declared_only_while_the_board_holds_work_and_not_withheld() {
    let fixture = StoreFixture::new(
        "window",
        vec![
            tool_turn_multi(&[("call-a", "waitTool", "{\"async\":true}")]),
            answered("done"),
        ],
        DelayedRuntime::new(vec![(
            "waitTool",
            completed("the late answer", 4),
            Duration::from_millis(120),
        )]),
    )
    .await;

    let (session_id, thread_id) = fixture.session_and_thread().await;

    // The STANDING set never carries it: an empty board declares nothing.
    assert!(
        !fixture
            .declarations(&session_id)
            .iter()
            .any(|decl| decl["name"] == json!("toolCancel")),
        "the standing declarations omit the pending-only control"
    );

    // A run with work in flight declares it — a per-request read, no rebuild.
    let first = fixture.submit(&session_id, &thread_id, "go").await;

    waits_for("the run to park", || {
        fixture.provider_state.request_count() >= 2
    })
    .await;

    let pending_declarations = fixture.declarations(&session_id);
    let declared = pending_declarations
        .iter()
        .find(|decl| decl["name"] == json!("toolCancel"))
        .unwrap_or_else(|| {
            panic!("the board holds work, so toolCancel is declared: {pending_declarations:?}")
        });

    assert_eq!(
        declared["parameters"]["properties"]["async"],
        json!({"type": "boolean"}),
        "the reserved `async` switch rides the window row's advertised copy (inert)"
    );

    // The conversation switch outranks the window: withheld is absent from BOTH views.
    {
        let mut inner = fixture.store.lock();
        let state = inner.session_mut(&session_id).expect("the session");

        Store::set_session_tool_enabled(state, &fixture.store, "toolCancel", false)
            .expect("the switch is accepted");
    }

    assert!(
        !fixture
            .declarations(&session_id)
            .iter()
            .any(|decl| decl["name"] == json!("toolCancel")),
        "a withheld control is not declared even with work in flight"
    );

    waits_for("the turn to settle", || {
        fixture.turn_status(&session_id, &first.turn_id) == "done"
    })
    .await;
}

// ---------------------------------------------------------------------------
// 7. alreadyAvailable: the window, minus the caller's own call
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn already_available_reports_tool_cancel_under_the_window_and_never_for_the_calling_request()
{
    let fixture = StoreFixture::new(
        "discovery-window",
        vec![
            tool_turn_multi(&[("call-a", "waitTool", "{\"async\":true}")]),
            answered("done"),
        ],
        DelayedRuntime::new(vec![(
            "waitTool",
            completed("the late answer", 4),
            Duration::from_millis(120),
        )]),
    )
    .await;

    let (session_id, thread_id) = fixture.session_and_thread().await;

    // NEGATIVE, first: a fresh session's own `toolRequest` call is the only thing on its
    // board, so counting it would make the control look actionable on every discovery
    // query — the false yes T28 exists to prevent.
    let discovery = {
        let inner = fixture.store.lock();
        let state = inner.session(&session_id).expect("the session");

        fixture.store.session_discovery(state)
    };

    let fresh = discovery
        .request(&json!({"names": ["toolCancel"]}))
        .expect("a discovery round");

    assert!(
        fresh.get("alreadyAvailable").is_none(),
        "an empty board (beyond the caller's own call) reports nothing: {fresh}"
    );
    assert_eq!(fresh["unmatchedNames"], json!(["toolCancel"]));

    // POSITIVE: a sibling run's pending work makes the control genuinely actionable, and
    // the same read reports it under `alreadyAvailable`.
    let first = fixture.submit(&session_id, &thread_id, "go").await;

    waits_for("the run to park", || {
        fixture.provider_state.request_count() >= 2
    })
    .await;

    let discovery = {
        let inner = fixture.store.lock();
        let state = inner.session(&session_id).expect("the session");

        fixture.store.session_discovery(state)
    };

    let actionable = discovery
        .request(&json!({"names": ["toolCancel"]}))
        .expect("a discovery round");

    let available = actionable["alreadyAvailable"]
        .as_array()
        .unwrap_or_else(|| panic!("the window reports the control: {actionable}"));

    assert_eq!(available.len(), 1);
    assert_eq!(available[0]["name"], json!("toolCancel"));

    waits_for("the turn to settle", || {
        fixture.turn_status(&session_id, &first.turn_id) == "done"
    })
    .await;
}

// ---------------------------------------------------------------------------
// 8. sleep: the registry-level doors
// ---------------------------------------------------------------------------

/// One registry-level call, with a chosen signal and arguments.
async fn sleep_call(arguments: Value, signal: CancellationToken) -> ToolExecOutcome {
    let runtime = ToolRegistry::new();
    let ctx = ToolExecCtx {
        run_options: None,
        agent: Default::default(),
        thread_id: String::new(),
        run_depth: 0,
        agent_runs: None,
        name: "sleep".to_owned(),
        arguments,
        call_id: "call-1".to_owned(),
        session_id: None,
        cwd: std::env::current_dir().unwrap_or_default(),
        signal,
        policy: ToolPolicy::default(),
        origin: typecrate_harness::ports::ToolCallOrigin::Manual,
        action_host: None,
        task_host: None,
        browser: None,
        ledger: None,
        discovery: None,
        delegation: None,
        run_scope: String::new(),
    };

    runtime.execute(ctx).await
}

#[tokio::test]
async fn sleep_reads_both_shapes_and_honours_fractions() {
    // THE BARE NUMBER: the single-property unwrap hands the model path's resolved
    // arguments over as the bare value, and the dispatch's shape gate lets it through.
    let bare = sleep_call(json!(0.05), CancellationToken::new()).await;

    assert!(bare.ok, "the bare number is a legal call: {}", bare.content);

    let document: Value = serde_json::from_str(&bare.content).expect("the result is JSON");

    assert_eq!(document["cancelled"], json!(false));
    assert_eq!(document["requestedSeconds"], json!(0.05));
    assert!(
        document["sleptMs"].as_u64().expect("an elapsed reading") >= 40,
        "the wait is honest: sleptMs was {}",
        document["sleptMs"]
    );

    // THE WRAPPER is the same call.
    let wrapped = sleep_call(json!({"seconds": 0}), CancellationToken::new()).await;

    assert!(wrapped.ok);

    let document: Value = serde_json::from_str(&wrapped.content).expect("the result is JSON");

    assert_eq!(document["requestedSeconds"], json!(0));
    assert_eq!(document["cancelled"], json!(false));

    // The elapsed figure is an honest wall-clock reading (a `sleep 0` yields a tick or
    // two), so the message is pinned by its contract sentences, not its number.
    let message = document["message"].as_str().expect("a message");

    assert!(message.starts_with("Slept for "), "{message}");
    assert!(
        message.ends_with(". The timer expired and the run is awake again."),
        "{message}"
    );
}

#[tokio::test]
async fn sleep_refuses_what_the_schema_refuses_with_the_entry_s_own_wording() {
    let soon = sleep_call(json!({"seconds": "soon"}), CancellationToken::new()).await;

    assert!(!soon.ok);
    assert_eq!(
        soon.content,
        "Tool \"sleep\" failed: sleep needs \"seconds\" as a number between 0 and 3600. \
         Received \"soon\"."
    );
    // A rejected call has no MEANINGFUL duration: `failed_outcome` stamps the wall-clock span
    // around the call, so the figure is load-dependent (0 on an idle scheduler, 1+ under
    // parallel load — the flake this pin replaced). The pin is the failure's SHAPE — the same
    // sentence in `content` and `error`, no media — not the zero.
    assert_eq!(soon.error.as_deref(), Some(soon.content.as_str()));
    assert!(soon.attachments.is_empty());

    let over = sleep_call(json!(3601), CancellationToken::new()).await;

    assert!(!over.ok);
    assert_eq!(
        over.content,
        "Tool \"sleep\" failed: sleep \"seconds\" must be between 0 and 3600. Received 3601."
    );

    // The row's own required check runs before the body: `{}` never reaches the wait.
    let bare = sleep_call(json!({}), CancellationToken::new()).await;

    assert!(!bare.ok);
    assert_eq!(
        bare.content,
        "Tool \"sleep\" received arguments that do not match its schema: missing required \
         property \"seconds\"."
    );
}

#[tokio::test]
async fn an_already_cancelled_sleep_arms_no_timer_and_answers_cancelled() {
    let signal = CancellationToken::new();
    signal.cancel();

    let settled = sleep_call(json!({"seconds": 0.5}), signal).await;

    assert!(settled.ok, "a cancellation is never a failure");

    let document: Value = serde_json::from_str(&settled.content).expect("the result is JSON");

    assert_eq!(document["cancelled"], json!(true));
    assert_eq!(document["sleptMs"], json!(0), "no timer was armed");
    assert_eq!(document["requestedSeconds"], json!(0.5));
    assert!(document.get("reason").is_none());
}

// ---------------------------------------------------------------------------
// 9. sleep: the end-to-end sync-group parity + the cancel-doors notice
// ---------------------------------------------------------------------------

#[tokio::test]
async fn sleep_rides_the_sync_group_and_the_next_request_carries_the_real_result() {
    let finished = run(
        "turn-1",
        vec![
            tool_turn_multi(&[("call-1", "sleep", "{\"seconds\":0.05}")]),
            answered("done"),
        ],
        ToolRegistry::new() as Arc<dyn ToolRuntime>,
    )
    .await;

    // ONE follow-up request: the sync call joined the batch gate, the timer settled, the
    // delivery drained — and the next request carries the REAL result, never a pending
    // placeholder round-trip.
    assert_eq!(finished.requests.len(), 2);

    let tools = tool_messages(&finished.requests[1]);

    assert_eq!(tools.len(), 1);

    let document: Value = serde_json::from_str(tools[0]["content"].as_str().expect("the result"))
        .expect("the result is the sleep document");

    assert_eq!(document["cancelled"], json!(false));
    assert_eq!(document["requestedSeconds"], json!(0.05));
    assert!(
        !tools[0]["content"]
            .as_str()
            .expect("content")
            .contains("has not produced a result yet"),
        "no placeholder round-trip"
    );

    let result_frame = finished
        .events
        .iter()
        .find(|event| event["type"] == json!("tool_result") && event["callId"] == json!("call-1"))
        .expect("the result frame");

    assert_eq!(result_frame["outcome"], json!("completed"));
}

#[tokio::test]
async fn a_cancelled_sleep_delivers_the_harness_notice_not_its_payload() {
    let finished = run(
        "turn-1",
        vec![
            tool_turn_multi(&[("call-1", "sleep", "{\"seconds\":30,\"async\":true}")]),
            tool_turn_multi(&[("call-2", "toolCancel", "{\"callId\":\"call-1\"}")]),
            answered("done"),
        ],
        ToolRegistry::new() as Arc<dyn ToolRuntime>,
    )
    .await;

    let tools = tool_messages(&finished.requests[2]);

    assert_eq!(tools.len(), 2);
    assert_eq!(
        tools[0]["content"],
        json!(
            "Tool call \"sleep\" (call-1) was cancelled before it completed; no result is available."
        ),
        "the cancelled arm substitutes the harness's own notice; the payload is discarded"
    );
    assert_eq!(
        serde_json::from_str::<Value>(tools[1]["content"].as_str().expect("a receipt"))
            .expect("the receipt is JSON"),
        json!({
            "cancelled": true,
            "callId": "call-1",
            "name": "sleep",
            // W7b/T16 (M6): the proven-id echo.
            "threadId": "thread-turn-1",
        }),
    );
}

// ---------------------------------------------------------------------------
// 10. async-ping: the async-only filter + the real board
// ---------------------------------------------------------------------------

#[test]
fn the_heartbeat_predicate_counts_only_async_resolving_names() {
    use typecrate_harness::plugin::PendingTool;
    use typecrate_harness::plugin::async_ping::{has_async_work, is_async_pending};

    // A KNOWN sync name (the side-table is empty today — every executable tool is sync):
    // no wake. A name the registry cannot answer for: wake ANYWAY.
    assert!(!is_async_pending("shell"));
    assert!(!is_async_pending("sleep"));
    assert!(is_async_pending("mystery-tool"));

    assert!(!has_async_work(&[PendingTool {
        call_id: "c1".to_owned(),
        name: "shell".to_owned(),
        elapsed_ms: 0,
    }]));
    assert!(has_async_work(&[
        PendingTool {
            call_id: "c1".to_owned(),
            name: "shell".to_owned(),
            elapsed_ms: 0,
        },
        PendingTool {
            call_id: "c2".to_owned(),
            name: "mystery-tool".to_owned(),
            elapsed_ms: 0,
        },
    ]));
}

/// The arm and sweep call sites (W5b-ii filter): an unanswerable name arms, a sync-only
/// announcement arms NOTHING, and the sweep releases a timer whose board can no longer
/// justify one (async-ping.plugin.ts:345-350).
#[tokio::test]
async fn the_arm_and_sweep_sites_filter_through_the_async_predicate() {
    use typecrate_harness::contract::SessionPluginDiagnostic;
    use typecrate_harness::plugin::NullRuntime;
    use typecrate_harness::plugin::PendingTool;
    use typecrate_harness::plugin::async_ping::AsyncPingPlugin;
    use typecrate_harness::plugin::context::PluginRuntime;
    use typecrate_harness::plugin::diagnostics::{
        DiagnosticReporter, DiagnosticSink, SinkReporter,
    };
    use typecrate_harness::plugin::event::{AsyncLifecycle, LifecycleEvent, Payload, RunLifecycle};
    use typecrate_harness::plugin::hooks::HookBus;
    use typecrate_harness::plugin::host::PluginHost;
    use typecrate_harness::plugins::PluginSettingsStore;

    struct NoopSink;

    impl DiagnosticSink for NoopSink {
        fn note_plugin_diagnostic(&mut self, _entry: SessionPluginDiagnostic, _at: u64) {}
    }

    let bus = Arc::new(HookBus::new());
    let settings = Arc::new(Mutex::new(PluginSettingsStore::default()));
    let reporter: Arc<dyn DiagnosticReporter> = Arc::new(SinkReporter::new(NoopSink));
    let runtime: Arc<dyn PluginRuntime> = Arc::new(NullRuntime);
    let ping = AsyncPingPlugin::new();

    PluginHost::run(&[&ping], &[], &bus, settings, reporter, runtime)
        .expect("the shipped async-ping");

    bus.fire(
        LifecycleEvent::AsyncPending,
        Payload::AsyncPending(AsyncLifecycle {
            agent: "noob".to_owned(),
            pending: vec![PendingTool {
                call_id: "c1".to_owned(),
                name: "mystery-tool".to_owned(),
                elapsed_ms: 0,
            }],
        }),
    );
    bus.fire(
        LifecycleEvent::AsyncPending,
        Payload::AsyncPending(AsyncLifecycle {
            agent: "other".to_owned(),
            pending: vec![PendingTool {
                call_id: "c2".to_owned(),
                name: "shell".to_owned(),
                elapsed_ms: 0,
            }],
        }),
    );

    assert_eq!(ping.armed(), vec!["noob".to_owned()]);

    bus.fire(
        LifecycleEvent::RunFailed,
        Payload::RunFailed {
            run: RunLifecycle {
                turn_id: "turn-1".to_owned(),
                thread_id: None,
                agent: "primary".to_owned(),
                depth: 0,
                input: String::new(),
            },
            error: "stopped".to_owned(),
        },
    );

    assert!(ping.armed().is_empty(), "the sweep released the heartbeat");
}

#[tokio::test]
async fn async_pending_reads_the_real_board() {
    let fixture = StoreFixture::new(
        "board-read",
        vec![
            tool_turn_multi(&[("call-a", "waitTool", "{\"async\":true}")]),
            answered("done"),
        ],
        DelayedRuntime::new(vec![(
            "waitTool",
            completed("the late answer", 4),
            Duration::from_millis(120),
        )]),
    )
    .await;

    let (session_id, thread_id) = fixture.session_and_thread().await;
    let first = fixture.submit(&session_id, &thread_id, "go").await;

    waits_for("the run to park", || {
        fixture.provider_state.request_count() >= 2
    })
    .await;

    let runtime = typecrate_harness::store::plugin_runtime::StorePluginRuntime::new(
        Arc::clone(&fixture.store),
        session_id.clone(),
    );
    // The trait must be in scope for the three board reads below.
    use typecrate_harness::plugin::context::PluginRuntime;

    let all = runtime.async_pending();

    assert_eq!(all.len(), 1, "the unfiltered read sees the board");
    assert_eq!(all[0].call_id, "call-a");
    assert_eq!(all[0].name, "waitTool");

    let filtered = runtime.async_pending_for(Some(&format!("thread:{thread_id}")));

    assert_eq!(filtered.len(), 1, "the actor filter resolves the key");

    let other = runtime.async_pending_for(Some("thread:elsewhere"));

    assert!(other.is_empty(), "another actor's board is empty");

    waits_for("the turn to settle", || {
        fixture.turn_status(&session_id, &first.turn_id) == "done"
    })
    .await;
}
