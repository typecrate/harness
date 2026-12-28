//! W5b-i: the turn-loop scheduler integration, pinned end to end.
//!
//! WHAT THIS FILE PINS (the acceptance criteria, one test each):
//!   * the SYNC BATCH: N sync calls in one message cost exactly ONE follow-up request
//!     carrying all N real results, in call order (`harness.ts:18284-18307`);
//!   * the ASYNC SWITCH end to end: `{"async":true}` launches in the background, the
//!     round's next request carries the pending placeholder (TS's note sentence, word
//!     for word), `done{pending}` PARKS, the completion buys another turn with the real
//!     result in its call-order slot, `ToolResult.pending` is computed after the board
//!     removal, and the drained board fires `async.drained`;
//!   * OUT-OF-ORDER completions land in call-order slots (`resultInsertIndex`);
//!   * the ID GUARD: a duplicate call id rolls the turn back before anything launches;
//!   * the FAILURE path: a failing run abandons its scope before the rollback, so no
//!     late delivery can mutate the replaced transcript;
//!   * SINGLE FLIGHT: a parked conversation never runs a second concurrent turn — a
//!     submit that arrives while the run is parked STEERS into it (the lane pump is the
//!     single-flight owner, and the board only wakes the parked run).
//!
//! The scaffolding mirrors `tests/turn.rs` (scripted provider + scripted runtime); the
//! single-flight test adds a REAL store over the same doubles, because single flight is
//! a lane property the bare executor cannot show.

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
    CreateSessionRequest, HarnessEvent, HarnessMessage, ProviderConfig, SubmitTaskRequest,
    TaskReceipt, ToolDecl, ToolDetail, ToolSummary, TurnOutcome,
};
use typecrate_harness::events::EventHub;
use typecrate_harness::plugin::event::{Contribution, Payload};
use typecrate_harness::plugin::hooks::{HandlerCall, HandlerResult, HookBus, HookOptions};
use typecrate_harness::ports::{
    ToolExecCtx, ToolExecOutcome, ToolPolicy, ToolRuntime, TurnExecutor, TurnInput,
};
use typecrate_harness::projector::TurnProjectorFactory;
use typecrate_harness::registry::HarnessRegistry;
use typecrate_harness::scheduler::RunBoard;
use typecrate_harness::store::actions::StoreTaskHost;
use typecrate_harness::store::{Store, StoreConfig};
use typecrate_harness::turn;

// ---------------------------------------------------------------------------
// The scripted provider (mirrors tests/turn.rs)
// ---------------------------------------------------------------------------

/// One scripted provider answer.
enum Answer {
    /// A 200 `text/event-stream` body.
    Stream(String),
    /// Any other status, which the transport turns into `HTTP {status}: {body}`.
    Status(u16, String),
}

/// The provider: a queue of answers and every request body it saw. The last entry
/// REPEATS, so a test that expects an unbounded loop scripts one answer and gets it.
struct Provider {
    answers: Mutex<VecDeque<Answer>>,
    seen: Mutex<Vec<Value>>,
}

impl Provider {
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
    Answer::Stream(body)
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
    answers: BTreeMap<String, (ToolExecOutcome, Duration)>,
    default: ToolExecOutcome,
    calls: Mutex<Vec<String>>,
}

impl DelayedRuntime {
    fn new(answers: Vec<(&str, ToolExecOutcome, Duration)>) -> Arc<Self> {
        Arc::new(Self {
            answers: BTreeMap::from_iter(
                answers
                    .into_iter()
                    .map(|(name, outcome, delay)| (name.to_owned(), (outcome, delay))),
            ),
            default: completed("answered", 1),
            calls: Mutex::new(Vec::new()),
        })
    }

    fn calls(&self) -> Vec<String> {
        self.calls
            .lock()
            .expect("the call lock is uncontended")
            .clone()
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
// The bare-executor harness
// ---------------------------------------------------------------------------

/// What a test varies.
struct Case {
    max_iterations: u64,
    /// The plugin bus the run carries (`None` keeps every hook site silent).
    plugin_bus: Option<Arc<HookBus>>,
}

impl Default for Case {
    fn default() -> Self {
        Self {
            max_iterations: 6,
            plugin_bus: None,
        }
    }
}

/// One finished bare-executor run.
struct Finished {
    board: Arc<RunBoard>,
    outcome: TurnOutcome,
    events: Vec<Value>,
    requests: Vec<Value>,
}

async fn run(case: Case, answers: Vec<Answer>, runtime: Arc<DelayedRuntime>) -> Finished {
    let (base, provider_state) = provider(answers).await;
    let board = RunBoard::new();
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
        turn_id: "turn-1".to_owned(),
        index: 0,
        prompt: "go".to_owned(),
        append_prompt: true,
        thread_id: "thread-1".to_owned(),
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
        max_iterations: case.max_iterations,
        scheduler: Arc::clone(&board),
        plugin_bus: case.plugin_bus,
        delegation: None,
        run_seed: None,
    };

    let outcome = turn::AgentExecutor::new().run(input).await;

    let collected: Vec<Value> = events
        .lock()
        .expect("the event lock is uncontended")
        .iter()
        .map(|event| serde_json::to_value(event).expect("an event serializes"))
        .collect();

    Finished {
        board,
        outcome,
        events: collected,
        requests: provider_state
            .seen
            .lock()
            .expect("the request lock is uncontended")
            .clone(),
    }
}

fn types(events: &[Value]) -> Vec<&str> {
    events
        .iter()
        .filter_map(|event| event["type"].as_str())
        .collect()
}

/// The placeholder note, TS's sentence verbatim (`harness.ts:12285`).
const PENDING_NOTE: &str = "This tool call is still running in the background. Its real result arrives in a later turn; use toolCancel with this callId to abandon it.";

/// Strips `elapsedMs` from a pending placeholder document so the REST can be compared
/// WHOLE: the elapsed figure is a wall-clock reading and the only non-exact field.
fn placeholder_without_elapsed(content: &str) -> Value {
    let mut document: Value =
        serde_json::from_str(content).expect("the placeholder content is JSON");

    let object = document.as_object_mut().expect("the document is an object");

    assert!(
        object.contains_key("elapsedMs"),
        "the placeholder carries the board's elapsed reading"
    );
    object.remove("elapsedMs");
    document
}

// ---------------------------------------------------------------------------
// 1. The sync batch
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_sync_batch_costs_exactly_one_follow_up_request_carrying_all_results() {
    let runtime = DelayedRuntime::new(vec![
        ("alpha", completed("first", 2), Duration::ZERO),
        ("beta", completed("second", 3), Duration::ZERO),
    ]);

    let finished = run(
        Case::default(),
        vec![
            tool_turn_multi(&[("call-a", "alpha", "{}"), ("call-b", "beta", "{}")]),
            answered("both answered"),
        ],
        runtime.clone(),
    )
    .await;

    // ONE follow-up request, and it carries BOTH real results in CALL ORDER.
    assert_eq!(
        finished.requests.len(),
        2,
        "N sync calls cost ONE follow-up: the batch gate defers the turn until the \
         whole group delivered (`harness.ts:18284-18307`)"
    );
    assert_eq!(
        finished.requests[1]["messages"],
        json!([
            {"role": "system", "content": "Answer briefly."},
            {"role": "user", "content": "go"},
            {"role": "assistant", "content": "", "tool_calls": [
                {"id": "call-a", "type": "function", "function": {"name": "alpha", "arguments": "{}"}},
                {"id": "call-b", "type": "function", "function": {"name": "beta", "arguments": "{}"}},
            ]},
            {"role": "tool", "tool_call_id": "call-a", "content": "first", "name": "alpha"},
            {"role": "tool", "tool_call_id": "call-b", "content": "second", "name": "beta"},
        ]),
        "the strict pairing, in call order"
    );

    assert_eq!(
        types(&finished.events),
        vec![
            "start",
            "usage",
            "tool_call",
            "tool_call",
            "attempt_commit",
            "tool_result",
            "tool_result",
            "text",
            "usage",
            "done",
        ],
        "both calls launch, ONE boundary closes the round, and the head drain commits \
         both results before the one follow-up request"
    );
    assert_eq!(runtime.calls(), vec!["alpha".to_owned(), "beta".to_owned()]);
    assert_eq!(finished.outcome.error, None);
}

// ---------------------------------------------------------------------------
// 2. The async switch, end to end
// ---------------------------------------------------------------------------

#[tokio::test]
async fn an_async_call_parks_the_turn_and_its_completion_buys_the_next_turn() {
    let drained: Arc<Mutex<Vec<(String, usize)>>> = Arc::new(Mutex::new(Vec::new()));
    let bus = Arc::new(HookBus::new());
    let spy = Arc::clone(&drained);

    bus.on_sync(
        "async.drained",
        move |call: &HandlerCall| -> HandlerResult {
            if let Payload::AsyncDrained(lifecycle) = &call.payload {
                spy.lock()
                    .expect("the spy lock is uncontended")
                    .push((lifecycle.agent.clone(), lifecycle.pending.len()));
            }

            Ok(Contribution::nothing())
        },
        HookOptions {
            owner: "spy".to_owned(),
            ..HookOptions::default()
        },
    )
    .expect("async.drained is a subscribable event");

    let finished = run(
        Case {
            plugin_bus: Some(bus),
            ..Case::default()
        },
        vec![
            tool_turn_multi(&[("call-a", "waitTool", "{\"async\":true}")]),
            answered("waiting"),
        ],
        DelayedRuntime::new(vec![(
            "waitTool",
            completed("the late answer", 4),
            Duration::from_millis(60),
        )]),
    )
    .await;

    // The round's NEXT request carries the pending placeholder: the exact TS document,
    // every key except the wall-clock `elapsedMs` compared whole. The message layout is
    // system[0], user[1], assistant[2], placeholder[3].
    let placeholder = &finished.requests[1]["messages"][3];

    assert_eq!(placeholder["role"], json!("tool"));
    assert_eq!(placeholder["tool_call_id"], json!("call-a"));
    assert_eq!(
        placeholder_without_elapsed(placeholder["content"].as_str().expect("JSON content")),
        json!({
            "status": "pending",
            "callId": "call-a",
            "name": "waitTool",
            "note": PENDING_NOTE,
        }),
        "the pending placeholder, TS's note sentence word for word"
    );

    // `done{pending}` was emitted, and the run PARKED (it did not return there: the
    // completion below bought another turn inside the SAME run — one invocation id,
    // one outcome).
    let done_with_pending = finished
        .events
        .iter()
        .find(|event| {
            event["type"] == json!("done")
                && event["pending"]
                    .as_array()
                    .is_some_and(|pending| !pending.is_empty())
        })
        .expect("the parked turn reported its pending work");

    assert_eq!(done_with_pending["pending"][0]["callId"], json!("call-a"));
    assert_eq!(done_with_pending["pending"][0]["name"], json!("waitTool"));
    assert!(
        done_with_pending["pending"][0]["elapsedMs"].is_number(),
        "the pending view carries the board's elapsed reading"
    );

    // The completion landed in its call-order slot and the board drained.
    let tool_result = finished
        .events
        .iter()
        .find(|event| event["type"] == json!("tool_result"))
        .expect("the completion was delivered");

    assert_eq!(tool_result["content"], json!("the late answer"));
    assert_eq!(tool_result["callId"], json!("call-a"));
    assert_eq!(tool_result["outcome"], json!("completed"));
    assert!(
        tool_result
            .get("pending")
            .is_none_or(|pending| pending.as_array().is_some_and(Vec::is_empty)),
        "`pending` is computed AFTER the board removal: empty, and the key prints no entry"
    );

    assert_eq!(
        *drained.lock().expect("the spy lock is uncontended"),
        vec![("thread:thread-1".to_owned(), 0usize)],
        "`async.drained` fired once, on the drained board, under the scheduler identity"
    );

    // The real result is in the LAST request's call-order slot, and the run answered.
    assert_eq!(
        finished.requests[finished.requests.len() - 1]["messages"][2],
        json!({"role": "assistant", "content": "", "tool_calls": [
            {"id": "call-a", "type": "function", "function": {"name": "waitTool", "arguments": "{\"async\":true}"}},
        ]}),
    );
    assert_eq!(
        finished.requests[finished.requests.len() - 1]["messages"][3],
        json!({"role": "tool", "tool_call_id": "call-a", "content": "the late answer", "name": "waitTool"}),
        "the real result replaced the placeholder in the call-order slot"
    );
    assert_eq!(finished.outcome.error, None);
    assert!(!finished.outcome.cancelled);

    // One invocation identity across the park: the completion never started a second run.
    let identities: Vec<&Value> = finished
        .events
        .iter()
        .filter_map(|event| event.get("thread"))
        .map(|thread| &thread["id"])
        .collect();

    assert!(
        identities.windows(2).all(|pair| pair[0] == pair[1]),
        "one run, one identity, across the park"
    );
}

// ---------------------------------------------------------------------------
// 3. Out-of-order completions
// ---------------------------------------------------------------------------

#[tokio::test]
async fn out_of_order_completions_land_in_call_order_slots() {
    let finished = run(
        Case::default(),
        vec![
            tool_turn_multi(&[
                ("call-a", "slowTool", "{\"async\":true}"),
                ("call-b", "fastTool", "{\"async\":true}"),
            ]),
            answered("waiting"),
        ],
        DelayedRuntime::new(vec![
            (
                "slowTool",
                completed("A late", 9),
                Duration::from_millis(150),
            ),
            (
                "fastTool",
                completed("B first", 8),
                Duration::from_millis(60),
            ),
        ]),
    )
    .await;

    // The first parked `done` owns BOTH calls (both outlive the second request); the
    // ids are compared as a SET because the pending view sorts by a millisecond clock
    // reading both launches share.
    let first_park = finished
        .events
        .iter()
        .find(|event| {
            event["type"] == json!("done")
                && event["pending"]
                    .as_array()
                    .is_some_and(|pending| pending.len() == 2)
        })
        .expect("the turn parked owning both calls");

    let mut ids: Vec<&str> = first_park["pending"]
        .as_array()
        .expect("a pending list")
        .iter()
        .map(|entry| entry["callId"].as_str().expect("a call id"))
        .collect();

    ids.sort_unstable();
    assert_eq!(ids, vec!["call-a", "call-b"]);

    // The LAST request carries both real results in CALL ORDER: B (the second call)
    // settled first, and its late-arriving sibling A was spliced BEFORE it.
    let last = finished.requests.len() - 1;

    let pair = finished.requests[last]["messages"]
        .as_array()
        .expect("the request carries messages");

    assert_eq!(
        &pair[3..5],
        &[
            json!({"role": "tool", "tool_call_id": "call-a", "content": "A late", "name": "slowTool"}),
            json!({"role": "tool", "tool_call_id": "call-b", "content": "B first", "name": "fastTool"}),
        ],
        "results land in CALL order, not arrival order (`resultInsertIndex`)"
    );
    assert_eq!(finished.outcome.error, None);
}

// ---------------------------------------------------------------------------
// 4. The id guard
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_duplicate_call_id_rolls_the_turn_back_before_any_launch() {
    let runtime = DelayedRuntime::new(Vec::new());

    let finished = run(
        Case::default(),
        vec![
            tool_turn_multi(&[("call-a", "alpha", "{}"), ("call-a", "beta", "{}")]),
            answered("never reached"),
        ],
        runtime.clone(),
    )
    .await;

    assert_eq!(
        types(&finished.events),
        vec!["start", "usage", "error"],
        "the guard fires before any `tool_call` frame: nothing launched"
    );
    assert_eq!(
        finished.events[2]["error"]["message"],
        json!(
            "Agent \"primary\" requested tool call id call-a more than once in one turn; refusing to execute an ambiguous call."
        ),
        "the readable sentence, TS's own (`harness.ts:12316-12319`)"
    );
    assert_eq!(runtime.calls(), Vec::<String>::new(), "no tool body ran");
    assert_eq!(
        finished.outcome.messages,
        Vec::<HarnessMessage>::new(),
        "the rollback: the transcript is exactly as the run found it"
    );
    assert!(!finished.outcome.cancelled);
}

// ---------------------------------------------------------------------------
// 5. The failure path abandons the scope
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_failing_run_abandons_its_scope_before_the_rollback() {
    let finished = run(
        Case {
            // One round, then the budget: the run exits as a FAILURE with the async call
            // still in flight.
            max_iterations: 1,
            ..Case::default()
        },
        vec![
            tool_turn_multi(&[("call-a", "waitTool", "{\"async\":true}")]),
            answered("never reached"),
        ],
        DelayedRuntime::new(vec![(
            "waitTool",
            completed("a late answer nobody reads", 5),
            Duration::from_millis(120),
        )]),
    )
    .await;

    assert_eq!(
        finished.outcome.error.as_deref(),
        Some("Agent \"primary\" requested tools more than 1 times without answering."),
        "the exhaustion failure"
    );
    assert_eq!(finished.outcome.messages, Vec::<HarnessMessage>::new());
    assert!(
        finished
            .events
            .iter()
            .all(|event| event["type"] != json!("tool_result")),
        "no late delivery mutated the transcript the store replaced"
    );

    // The abandonment is the observable fact: the scope's tasks are released WITHOUT
    // notifying, and the board is empty the moment the run returned — the late settle
    // (120ms) had no delivery to make.
    assert_eq!(
        finished.board.board.pending(None),
        Vec::new(),
        "`abandon_scope` released the in-flight task before the rollback returned \
         (`harness.ts:18324`)"
    );
}

// ---------------------------------------------------------------------------
// 6. Single flight over a REAL store
// ---------------------------------------------------------------------------

/// The store-level fixture: a real `Store` over the scripted provider and the slow
/// async runtime, with the REAL turn executor.
struct StoreFixture {
    store: Arc<Store>,
    directory: std::path::PathBuf,
    provider_state: Arc<Provider>,
}

impl StoreFixture {
    async fn new(name: &str, answers: Vec<Answer>, runtime: Arc<DelayedRuntime>) -> Self {
        let (base, provider_state) = provider(answers).await;
        let directory = typecrate_harness::package_root::repo_root()
            .join("Temp")
            .join("typecrate-harness")
            .join("scheduler-turn")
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

    fn turn_count(&self, session_id: &str) -> usize {
        self.store
            .lock()
            .session(session_id)
            .map(|state| state.turns.len())
            .expect("the session exists")
    }

    fn turn_status(&self, session_id: &str, turn_id: &str) -> String {
        self.store
            .lock()
            .session(session_id)
            .and_then(|state| state.turn(turn_id))
            .map(|turn| turn.record.status.clone())
            .unwrap_or_else(|| "gone".to_owned())
    }
}

impl Drop for StoreFixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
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

#[tokio::test(flavor = "multi_thread")]
async fn a_parked_conversation_never_runs_a_second_turn() {
    let runtime = DelayedRuntime::new(vec![(
        "waitTool",
        completed("the late answer", 4),
        Duration::from_millis(80),
    )]);

    let fixture = StoreFixture::new(
        "single-flight",
        vec![
            tool_turn_multi(&[("call-a", "waitTool", "{\"async\":true}")]),
            answered("waiting"),
        ],
        runtime,
    )
    .await;

    let (session_id, thread_id) = fixture.session_and_thread().await;

    // The first submit claims the lane; the async call parks the run at its second
    // request (`done{pending}`), which the provider's `seen` count observes.
    let first = fixture.submit(&session_id, &thread_id, "go").await;

    // The receipt's status is the ACCEPT-time fact: the turn is queued, and the lane
    // pump claims it asynchronously.
    assert_eq!(
        first.status,
        typecrate_harness::contract::SessionTurnStatus::Queued
    );

    waits_for("the run to park at its second request", || {
        fixture.provider_state.request_count() >= 2
    })
    .await;

    // A submit into the PARKED conversation does not open a second turn: it steers the
    // parked run (the steer wake releases the park; `steer_into_thread`, W5b-i).
    let second = fixture.submit(&session_id, &thread_id, "help me").await;

    assert_eq!(
        second.steered,
        Some(true),
        "the parked conversation absorbed the submit as a steer"
    );
    assert_eq!(
        second.turn_id, first.turn_id,
        "the steer names the SAME turn: no second run exists"
    );
    assert_eq!(
        fixture.turn_count(&session_id),
        1,
        "one turn record for the whole conversation"
    );

    // The parked run consumed the steer, delivered the completion, and answered.
    waits_for("the steered turn to settle", || {
        fixture.turn_status(&session_id, &first.turn_id) == "done"
    })
    .await;

    let thread = fixture
        .store
        .thread_record(&session_id, &thread_id)
        .expect("the conversation exists");

    let users: Vec<&str> = thread
        .messages
        .iter()
        .filter_map(|message| match message {
            HarnessMessage::User { content, .. } => Some(content.as_str()),
            _ => None,
        })
        .collect();

    assert_eq!(
        users,
        vec!["go", "help me"],
        "the steer was committed into the parked run's transcript, not a second turn's"
    );
}
