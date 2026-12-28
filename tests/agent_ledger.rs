//! The W6/T14 wave: the invocation ledger, the caller-identity seam, and the two doors
//! (`agentManage` / `agentResult`).
//!
//! WHAT THIS FILE PINS (the acceptance criteria, one test each)
//! -------------------------------------------------------------
//!   * ledger: register-at-start / finish-at-terminalization ordering and shapes; retention-64
//!     eviction (terminal rows only — a running row is never the evicted one); the
//!     answerCandidates capture (≤4, substantive TOOL-FREE turns only, oldest first, the cap
//!     keeping the newest); the cancelled marking with the forensic pair; the durable
//!     `core.agentResults` round-trip (restore re-seeds, reset clears);
//!   * identity: the turn path's `ToolExecCtx` carries the resolved agent + thread_id + depth,
//!     the primary default when unbound, and the REST manual door carries the entry identity;
//!   * agentManage: the roster view's exact field shapes, the 200-char preview clip, the
//!     running-only `startedAt`/`ageMs` pair, and the ring-wide counter math;
//!   * agentResult: all four status envelopes, the foreign-id refusal naming the true owners,
//!     the newest-TERMINAL default (completed before failed/cancelled), the three
//!     message-selector refusals, the paging + strict-overshoot clamp note, and the
//!     recorded-answer-only boundary.
//!
//! EVERY EXPECTATION IS TAKEN FROM THE TYPESCRIPT SOURCE OF RECORD - `engine/harness.ts`
//! (`agentManageView` :6084-6140, `agentResultFor` :6254-6600, the preview/page/candidate
//! helpers, `registerInvocation` :5573) and `engine/tools/runtime/agent{Manage,Result}.tool.ts`
//! — never from an observed Rust output. Clock-derived figures (`startedAt`/`ageMs`/
//! `durationMs` against the wall clock) are the one honest exception, and they are stated as
//! such wherever they appear.

use std::collections::{BTreeMap, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::Response;
use futures_util::future::BoxFuture;
use serde_json::{Value, json};
use tokio::sync::mpsc::UnboundedSender;
use tokio_util::sync::CancellationToken;

use typecrate_harness::agents::AgentCatalogue;
use typecrate_harness::config::HarnessRuntimeSettings;
use typecrate_harness::contract::{
    AgentRank, CreateSessionRequest, ProviderConfig, ToolDecl, ToolDetail, ToolSummary, TurnOutcome,
};
use typecrate_harness::events::EventHub;
use typecrate_harness::ports::{
    AgentAnswerCandidate, AgentIdentity, AgentLedger, AgentRunKind, AgentRunOutcome, AgentRunStart,
    AgentRunStatus, ToolExecCtx, ToolExecOutcome, ToolPolicy, ToolRuntime, TurnExecutor, TurnInput,
};
use typecrate_harness::projector::TurnProjectorFactory;
use typecrate_harness::registry::HarnessRegistry;
use typecrate_harness::store::actions::StoreTaskHost;
use typecrate_harness::store::{Store, StoreConfig};
use typecrate_harness::tools::settings::ToolSettings;
use typecrate_harness::tools::{Options, ToolRegistry, web::WebKeys};
use typecrate_harness::turn;

// ---------------------------------------------------------------------------
// The scripted provider (the `tests/turn.rs` scaffold, extended with a per-request steer list and
// a cancel-on-request hook so one test can drive a multi-turn candidate run and a cancelled run)
// ---------------------------------------------------------------------------

enum Answer {
    Stream(String),
    Status(u16, String),
}

struct Provider {
    answers: Mutex<VecDeque<Answer>>,
    seen: Mutex<usize>,
    /// `(request number, guidance)`: pushed onto the run's steering channel when that request is
    /// handled.
    injects: Mutex<Vec<(usize, Vec<String>)>>,
    sender: Mutex<Option<UnboundedSender<String>>>,
    /// `(request number, token)`: cancels the run's token while serving that request.
    cancel: Mutex<Option<(usize, CancellationToken)>>,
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
}

async fn handle(State(state): State<Arc<Provider>>, _: axum::Json<Value>) -> Response {
    let request_number = {
        let mut seen = state.seen.lock().expect("the request lock is uncontended");
        *seen += 1;
        *seen
    };

    let bound = {
        let mut injects = state
            .injects
            .lock()
            .expect("the injection lock is uncontended");

        injects
            .iter()
            .position(|(index, _)| *index == request_number)
            .map(|position| injects.remove(position))
    };

    if let Some((_, guidance)) = bound
        && let Some(sender) = state
            .sender
            .lock()
            .expect("the sender lock is uncontended")
            .as_ref()
    {
        for text in guidance {
            sender.send(text).expect("an unbounded channel");
        }
    }

    if let Some((index, token)) = state
        .cancel
        .lock()
        .expect("the cancel lock is uncontended")
        .as_ref()
        && *index == request_number
    {
        token.cancel();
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

async fn provider(answers: Vec<Answer>) -> (String, Arc<Provider>) {
    let state = Arc::new(Provider {
        answers: Mutex::new(VecDeque::from(answers)),
        seen: Mutex::new(0),
        injects: Mutex::new(Vec::new()),
        sender: Mutex::new(None),
        cancel: Mutex::new(None),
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
        json!({"choices": [{"delta": {}, "finish_reason": "stop"}]}),
    ])
}

fn tool_turn(id: &str, name: &str, arguments: &str) -> Answer {
    stream(&[json!({"choices": [{
        "delta": {"tool_calls": [{
            "index": 0,
            "id": id,
            "type": "function",
            "function": {"name": name, "arguments": arguments},
        }]},
        "finish_reason": "tool_calls",
    }]})])
}

// ---------------------------------------------------------------------------
// The recording doubles: the ledger seam and the tool runtime
// ---------------------------------------------------------------------------

/// The ledger seam as a test double: every register/finish the run raises, in order.
#[derive(Default)]
struct RecordingLedger {
    starts: Mutex<Vec<AgentRunStart>>,
    finishes: Mutex<Vec<(String, AgentRunOutcome)>>,
}

impl AgentLedger for RecordingLedger {
    fn register(&self, start: &AgentRunStart) {
        self.starts
            .lock()
            .expect("the ledger lock is uncontended")
            .push(start.clone());
    }

    fn finish(&self, invocation_id: &str, outcome: AgentRunOutcome) {
        self.finishes
            .lock()
            .expect("the ledger lock is uncontended")
            .push((invocation_id.to_owned(), outcome));
    }
}

/// A runtime that answers every call and records the IDENTITY SEAM each context carried.
struct CtxRuntime {
    calls: Mutex<Vec<(String, AgentIdentity, String, u32)>>,
}

impl CtxRuntime {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            calls: Mutex::new(Vec::new()),
        })
    }

    fn recorded(&self) -> Vec<(String, AgentIdentity, String, u32)> {
        self.calls
            .lock()
            .expect("the call lock is uncontended")
            .clone()
    }
}

impl ToolRuntime for CtxRuntime {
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
            .push((
                ctx.name.clone(),
                ctx.agent.clone(),
                ctx.thread_id.clone(),
                ctx.run_depth,
            ));

        Box::pin(async move {
            ToolExecOutcome {
                result_ok: None,
                ok: true,
                content: "tool-ok".to_owned(),
                panels: None,
                media: None,
                attachments: Vec::new(),
                error: None,
                duration_ms: 5,
            }
        })
    }
}

/// Assembles one `TurnInput` for the bare-executor ledger tests.
fn input(
    base: &str,
    agent: AgentIdentity,
    thread_id: &str,
    ledger: Arc<RecordingLedger>,
    runtime: Arc<dyn ToolRuntime>,
    signal: CancellationToken,
    steering: Option<tokio::sync::mpsc::UnboundedReceiver<String>>,
) -> TurnInput {
    TurnInput {
        run_options: None,
        remote_callback: None,
        session_id: "session-1".to_owned(),
        turn_id: "turn-1".to_owned(),
        index: 0,
        prompt: "go".to_owned(),
        append_prompt: true,
        thread_id: thread_id.to_owned(),
        agent,
        system_instruction: "Answer briefly.".to_owned(),
        transcript: Vec::new(),
        tools: Vec::new(),
        provider: ProviderConfig {
            base_url: base.to_owned(),
            api_key: Some("secret-key".to_owned()),
            model: "model-of-the-hour".to_owned(),
            headers: BTreeMap::new(),
            sampling: None,
        },
        attachments: Vec::new(),
        signal,
        steering,
        cwd: std::env::current_dir().unwrap_or_default(),
        emit: Arc::new(|_| {}),
        tool_runtime: runtime,
        action_host: None,
        task_host: None,
        browser_host: None,
        tool_ledger: None,
        tool_discovery: None,
        agent_runs: None,
        agent_ledger: Some(ledger),
        max_iterations: turn::DEFAULT_MAX_ITERATIONS,
        scheduler: typecrate_harness::scheduler::RunBoard::new(),
        plugin_bus: None,
        delegation: None,
        run_seed: None,
    }
}

// ---------------------------------------------------------------------------
// The turn-loop ledger hooks
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_turn_loop_registers_its_root_invocation_at_start_and_finishes_it_completed() {
    let (base, state) = provider(vec![answered("final")]).await;
    let ledger = Arc::new(RecordingLedger::default());
    let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
    *state.sender.lock().expect("the sender lock") = Some(sender);

    let before = typecrate_harness::events::now_millis();
    let outcome = turn::AgentExecutor::new()
        .run(input(
            &base,
            AgentIdentity {
                name: "reviewer".to_owned(),
                rank: AgentRank::B,
                model: "model-of-the-hour".to_owned(),
                lineage: Vec::new(),
                branch: None,
            },
            "thread-9",
            Arc::clone(&ledger),
            CtxRuntime::new(),
            CancellationToken::new(),
            Some(receiver),
        ))
        .await;
    let after = typecrate_harness::events::now_millis();

    assert!(!outcome.cancelled);
    assert_eq!(outcome.error, None);

    // THE REGISTER: one row, at start, under the resolved identity. `startedAt` is a clock
    // reading — the one honest range assertion in this file — and it predates the terminal
    // `durationMs`, which measures from the SAME instant (TS's DEFECT M1 rule).
    let starts = ledger.starts.lock().expect("the ledger lock").clone();
    assert_eq!(starts.len(), 1);
    assert_eq!(starts[0].agent, "reviewer");
    assert_eq!(starts[0].rank, AgentRank::B);
    assert_eq!(starts[0].kind, AgentRunKind::Root);
    assert_eq!(starts[0].thread_id.as_deref(), Some("thread-9"));
    assert!(
        starts[0].started_at >= before && starts[0].started_at <= after,
        "the start stamp is this run's own clock reading"
    );

    // THE FINISH: one row, terminal, completed — the answer is the run's final message and the
    // address is its 0-based slot in the transcript the run returns.
    let finishes = ledger.finishes.lock().expect("the ledger lock").clone();
    assert_eq!(finishes.len(), 1);
    assert_eq!(finishes[0].0, starts[0].invocation_id);

    let finished = &finishes[0].1;
    assert_eq!(finished.status, AgentRunStatus::Completed);
    assert_eq!(finished.content, "final");
    assert_eq!(finished.error, None);
    assert_eq!(finished.partial_content, None);
    assert_eq!(finished.answer_message_index, Some(1));
    assert_eq!(finished.answer_candidates, Vec::new());
    assert_eq!(finished.tool_calls, 0);
    assert_eq!(finished.tool_settled, 0);
    // A clock-derived span: the only honest assertion is the sanity bound (a scripted turn is
    // never a minute long).
    assert!(finished.duration_ms < 60_000);
}

#[tokio::test]
async fn answer_candidates_capture_the_last_four_substantive_tool_free_turns() {
    // SEVEN requests: three steered mid turns, a tool-bearing turn (NOT a candidate), two more
    // steered mid turns, then the answer. The five mid turns exceed the cap, so the LAST FOUR
    // survive, oldest first — `types/index.ts`'s "keeping the MOST RECENT ones" rule.
    //
    // The transcript this produces (0-based, the run's own committed history):
    //   0 User(prompt), 1 A(mid1), 2 U(g1), 3 A(mid2), 4 U(g2), 5 A(tool_calls), 6 T(result),
    //   7 A(mid3), 8 U(g3), 9 A(mid4), 10 U(g4), 11 A(mid5), 12 U(g5), 13 A(final).
    let (base, state) = provider(vec![
        answered("mid1"),
        answered("mid2"),
        tool_turn("call-1", "shell", "{}"),
        answered("mid3"),
        answered("mid4"),
        answered("mid5"),
        answered("final"),
    ])
    .await;

    *state.injects.lock().expect("the injection lock") = vec![
        (1, vec!["g1".to_owned()]),
        (2, vec!["g2".to_owned()]),
        (4, vec!["g3".to_owned()]),
        (5, vec!["g4".to_owned()]),
        (6, vec!["g5".to_owned()]),
    ];

    let ledger = Arc::new(RecordingLedger::default());
    let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
    *state.sender.lock().expect("the sender lock") = Some(sender);

    turn::AgentExecutor::new()
        .run(input(
            &base,
            AgentIdentity {
                name: "reviewer".to_owned(),
                rank: AgentRank::B,
                model: "model-of-the-hour".to_owned(),
                lineage: Vec::new(),
                branch: None,
            },
            "thread-9",
            Arc::clone(&ledger),
            CtxRuntime::new(),
            CancellationToken::new(),
            Some(receiver),
        ))
        .await;

    let finishes = ledger.finishes.lock().expect("the ledger lock").clone();
    assert_eq!(finishes.len(), 1);

    let finished = &finishes[0].1;
    assert_eq!(finished.status, AgentRunStatus::Completed);
    assert_eq!(finished.content, "final");
    assert_eq!(finished.answer_message_index, Some(13));

    // THE CANDIDATES: mid1 is displaced by the cap (the last four win), and the tool-bearing
    // turn at index 5 never enters the list at all.
    assert_eq!(
        finished.answer_candidates,
        vec![
            AgentAnswerCandidate {
                message_index: 3,
                content: "mid2".to_owned(),
                truncated: false,
            },
            AgentAnswerCandidate {
                message_index: 7,
                content: "mid3".to_owned(),
                truncated: false,
            },
            AgentAnswerCandidate {
                message_index: 9,
                content: "mid4".to_owned(),
                truncated: false,
            },
            AgentAnswerCandidate {
                message_index: 11,
                content: "mid5".to_owned(),
                truncated: false,
            },
        ]
    );

    // THE TALLY: the one scheduled call counts as calls and settled; a completed row projects no
    // `toolActivity` (TS writes it on the UNFINISHED rows only).
    assert_eq!(finished.tool_calls, 1);
    assert_eq!(finished.tool_settled, 1);
    assert_eq!(finished.tool_names, vec![("shell".to_owned(), 1u64)]);
}

#[tokio::test]
async fn a_cancelled_run_marks_its_record_cancelled_with_the_honest_pair() {
    // THE CANCELLED TERMINALIZATION, deterministically: the run's token is cancelled BEFORE the
    // first request, so the head's abort boundary (`harness.ts:12587`) ends the run with the
    // store's own cancelled sentence — no transport race, and the record states exactly what the
    // run committed: nothing. This is this port's analogue of W7's toolCancel-of-a-delegation
    // marking: there is no per-call ledger row here, the run's own cancellation is the
    // transition, and the FORENSIC pair (a committed partial + its turn count) is pinned where
    // it is deterministic — the store-level envelopes below carry both.
    let (base, _state) = provider(vec![answered("never-seen")]).await;

    let token = CancellationToken::new();
    token.cancel();

    let ledger = Arc::new(RecordingLedger::default());
    let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
    *_state.sender.lock().expect("the sender lock") = Some(sender);

    let outcome = turn::AgentExecutor::new()
        .run(input(
            &base,
            AgentIdentity::default(),
            "thread-9",
            Arc::clone(&ledger),
            CtxRuntime::new(),
            token,
            Some(receiver),
        ))
        .await;

    assert!(outcome.cancelled);

    let finishes = ledger.finishes.lock().expect("the ledger lock").clone();
    assert_eq!(finishes.len(), 1);

    let finished = &finishes[0].1;
    assert_eq!(finished.status, AgentRunStatus::Cancelled);
    assert_eq!(finished.content, "");
    assert_eq!(
        finished.error.as_deref(),
        Some(typecrate_harness::store::session::CANCELLED_RUN_MESSAGE)
    );
    // Nothing committed: the forensic pair stays ABSENT (a run that said nothing keeps the
    // minimal shape — TS's absence-conditional rule), and the answer fields never appear.
    assert_eq!(finished.partial_content, None);
    assert_eq!(finished.cancelled_at_message, None);
    assert_eq!(finished.answer_message_index, None);
    assert_eq!(finished.answer_candidates, Vec::new());
}

#[tokio::test]
async fn the_exec_ctx_carries_the_resolved_identity_and_thread_on_the_turn_path() {
    let (base, _state) = provider(vec![tool_turn("call-1", "shell", "{}"), answered("ok")]).await;
    let runtime = CtxRuntime::new();

    turn::AgentExecutor::new()
        .run(input(
            &base,
            AgentIdentity {
                name: "reviewer".to_owned(),
                rank: AgentRank::B,
                model: "model-of-the-hour".to_owned(),
                lineage: Vec::new(),
                branch: None,
            },
            "thread-9",
            Arc::new(RecordingLedger::default()),
            Arc::clone(&runtime) as Arc<dyn ToolRuntime>,
            CancellationToken::new(),
            None,
        ))
        .await;

    let recorded = runtime.recorded();
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].0, "shell");
    assert_eq!(recorded[0].1.name, "reviewer");
    assert_eq!(recorded[0].1.rank, AgentRank::B);
    assert_eq!(recorded[0].1.model, "model-of-the-hour");
    assert_eq!(recorded[0].2, "thread-9");
    assert_eq!(recorded[0].3, 0, "the top level is depth 0");
}

#[tokio::test]
async fn an_unbound_turn_reports_the_primary_default_identity() {
    let (base, _state) = provider(vec![tool_turn("call-1", "shell", "{}"), answered("ok")]).await;
    let runtime = CtxRuntime::new();
    let ledger = Arc::new(RecordingLedger::default());

    turn::AgentExecutor::new()
        .run(input(
            &base,
            AgentIdentity::default(),
            "",
            Arc::clone(&ledger),
            Arc::clone(&runtime) as Arc<dyn ToolRuntime>,
            CancellationToken::new(),
            None,
        ))
        .await;

    // THE DEFAULTS, both doors: the context names the turn loop's `PRIMARY_AGENT`, and the
    // ledger row carries the same name with no thread (the empty spelling of "no conversation").
    let recorded = runtime.recorded();
    assert_eq!(recorded[0].1.name, turn::PRIMARY_AGENT);
    assert_eq!(recorded[0].2, "");

    let starts = ledger.starts.lock().expect("the ledger lock").clone();
    assert_eq!(starts[0].agent, turn::PRIMARY_AGENT);
    assert_eq!(starts[0].thread_id, None);
}

// ---------------------------------------------------------------------------
// The store fixture: the doors, the ring's durability, and the REST identity
// ---------------------------------------------------------------------------

static FIXTURE: AtomicUsize = AtomicUsize::new(0);

/// The executor is never asked to run: these tests drive the ring and the two doors directly.
struct NoTurns;

impl TurnExecutor for NoTurns {
    fn run(&self, _input: TurnInput) -> BoxFuture<'static, TurnOutcome> {
        Box::pin(async {
            TurnOutcome {
                usage: None,
                error: Some("this fixture runs no turns".to_owned()),
                cancelled: false,
                messages: Vec::new(),
                stop_reason: None,
                unused_steering: Vec::new(),
            }
        })
    }
}

struct Fixture {
    directory: PathBuf,
    store: Store,
    tools: Arc<ToolRegistry>,
}

impl Fixture {
    fn new(name: &str) -> Self {
        let sequence = FIXTURE.fetch_add(1, Ordering::Relaxed);
        let directory = typecrate_harness::package_root::repo_root()
            .join("Temp")
            .join("typecrate-agent-ledger")
            .join(format!("{}-{sequence}-{name}", std::process::id()));

        let _ = std::fs::remove_dir_all(&directory);
        std::fs::create_dir_all(&directory).expect("a fixture directory is creatable");

        let settings = HarnessRuntimeSettings {
            base_url: "http://ledger.invalid/v1".to_owned(),
            api_key: String::new(),
            model: "w6/model".to_owned(),
        };
        let tools = ToolRegistry::with_options(Options {
            web_keys: WebKeys::default(),
            fetch_enabled: true,
            downloads_root: None,
            tool_settings: ToolSettings::at(directory.clone()),
            browser: None,
            canvas: None,
        });
        let store = Store::open(
            StoreConfig::at(&directory),
            settings.clone(),
            Arc::new(AgentCatalogue::builtin()),
            Arc::clone(&tools) as Arc<dyn typecrate_harness::ports::ToolRuntime>,
            Arc::new(NoTurns) as Arc<dyn TurnExecutor>,
            TurnProjectorFactory::new(),
            Arc::new(HarnessRegistry::shipped(&settings, Vec::new())),
            Arc::new(EventHub::new()),
            Some(Arc::new(StoreTaskHost::new())),
        );

        Self {
            directory,
            store,
            tools,
        }
    }

    fn reopen(&self) -> Store {
        let settings = HarnessRuntimeSettings {
            base_url: "http://ledger.invalid/v1".to_owned(),
            api_key: String::new(),
            model: "w6/model".to_owned(),
        };
        let tools = ToolRegistry::with_options(Options {
            web_keys: WebKeys::default(),
            fetch_enabled: true,
            downloads_root: None,
            tool_settings: ToolSettings::at(self.directory.clone()),
            browser: None,
            canvas: None,
        });

        Store::open(
            StoreConfig::at(&self.directory),
            settings,
            Arc::new(AgentCatalogue::builtin()),
            Arc::clone(&tools) as Arc<dyn typecrate_harness::ports::ToolRuntime>,
            Arc::new(NoTurns) as Arc<dyn TurnExecutor>,
            TurnProjectorFactory::new(),
            Arc::new(HarnessRegistry::shipped(
                &HarnessRuntimeSettings {
                    base_url: "http://ledger.invalid/v1".to_owned(),
                    api_key: String::new(),
                    model: "w6/model".to_owned(),
                },
                Vec::new(),
            )),
            Arc::new(EventHub::new()),
            Some(Arc::new(StoreTaskHost::new())),
        )
    }

    /// The `instruct` preset's session: entry `instruct` at Rank A, the six other real roles at
    /// Rank B, every model the deployment's (`w6/model` — no definition model overrides it).
    async fn session(&self) -> String {
        let response = self
            .store
            .create_session(&CreateSessionRequest {
                harness: "instruct".to_owned(),
                title: Some("ledger".to_owned()),
                settings: None,
            })
            .await
            .expect("a shipped preset creates a session");

        response["session"]["id"]
            .as_str()
            .expect("the created session names its id")
            .to_owned()
    }

    /// Seeds the ring under the store lock: one row per `(agent, status, content)` triple, in
    /// order, so the sequence and completion-order counters state exactly what the test wrote.
    fn seed(&self, id: &str, rows: Vec<SeedRow>) {
        let mut inner = self.store.lock();
        let state = inner.session_mut(id).expect("the fixture session");

        for (index, row) in rows.into_iter().enumerate() {
            let invocation_id = format!("inv-{}", index + 1);
            let started_at = 1_000 + index as u64;

            state.register_invocation(&AgentRunStart {
                invocation_id: invocation_id.clone(),
                agent: row.agent.to_owned(),
                rank: AgentRank::B,
                kind: AgentRunKind::Root,
                started_at,
                thread_id: Some("thread-1".to_owned()),
                parent_call_id: None,
                parent_scope: None,
            });

            match row.status {
                AgentRunStatus::Running => {}
                AgentRunStatus::Completed => state.finish_invocation(
                    &invocation_id,
                    AgentRunOutcome {
                        status: AgentRunStatus::Completed,
                        content: row.content,
                        error: None,
                        partial_content: None,
                        cancelled_at_message: None,
                        answer_message_index: row.answer_message_index,
                        answer_candidates: row.answer_candidates,
                        tool_calls: 0,
                        tool_settled: 0,
                        tool_names: Vec::new(),
                        duration_ms: 7,
                    },
                ),
                AgentRunStatus::Failed | AgentRunStatus::Cancelled => state.finish_invocation(
                    &invocation_id,
                    AgentRunOutcome {
                        status: row.status,
                        content: String::new(),
                        error: Some(row.error),
                        partial_content: row.partial_content,
                        cancelled_at_message: row.cancelled_at_message,
                        answer_message_index: None,
                        answer_candidates: Vec::new(),
                        tool_calls: row.tool_calls,
                        tool_settled: row.tool_settled,
                        tool_names: row.tool_names,
                        duration_ms: 7,
                    },
                ),
            }
        }
    }

    /// One MANUAL call through the real registry over the session's own ledger handle.
    async fn door(&self, id: &str, name: &str, arguments: Value) -> ToolExecOutcome {
        let ctx = {
            let inner = self.store.lock();
            let state = inner.session(id).expect("the fixture session");

            self.store.tool_ctx(state, name, arguments, "call-manual")
        };

        self.tools.execute(ctx).await
    }

    fn save(&self) {
        let inner = self.store.lock();

        self.store.save(&inner).expect("the document saves");
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

/// One seeded ring row, as the store's own writers would state it.
struct SeedRow {
    agent: &'static str,
    status: AgentRunStatus,
    content: String,
    error: String,
    partial_content: Option<String>,
    cancelled_at_message: Option<u64>,
    answer_message_index: Option<u64>,
    answer_candidates: Vec<AgentAnswerCandidate>,
    tool_calls: u64,
    tool_settled: u64,
    tool_names: Vec<(String, u64)>,
}

impl SeedRow {
    fn completed(agent: &'static str, content: &str) -> Self {
        Self {
            agent,
            status: AgentRunStatus::Completed,
            content: content.to_owned(),
            error: String::new(),
            partial_content: None,
            cancelled_at_message: None,
            answer_message_index: None,
            answer_candidates: Vec::new(),
            tool_calls: 0,
            tool_settled: 0,
            tool_names: Vec::new(),
        }
    }

    fn with_index(mut self, answer_message_index: u64) -> Self {
        self.answer_message_index = Some(answer_message_index);
        self
    }

    fn with_candidates(mut self, candidates: Vec<AgentAnswerCandidate>) -> Self {
        self.answer_candidates = candidates;
        self
    }

    fn running(agent: &'static str) -> Self {
        Self {
            agent,
            status: AgentRunStatus::Running,
            content: String::new(),
            error: String::new(),
            partial_content: None,
            cancelled_at_message: None,
            answer_message_index: None,
            answer_candidates: Vec::new(),
            tool_calls: 0,
            tool_settled: 0,
            tool_names: Vec::new(),
        }
    }

    fn stopped(agent: &'static str, status: AgentRunStatus, error: &str) -> Self {
        Self {
            agent,
            status,
            content: String::new(),
            error: error.to_owned(),
            partial_content: None,
            cancelled_at_message: None,
            answer_message_index: None,
            answer_candidates: Vec::new(),
            tool_calls: 0,
            tool_settled: 0,
            tool_names: Vec::new(),
        }
    }

    fn with_partial(mut self, partial: &str, cancelled_at_message: u64) -> Self {
        self.partial_content = Some(partial.to_owned());
        self.cancelled_at_message = Some(cancelled_at_message);
        self
    }

    fn with_tally(mut self, calls: u64, settled: u64, names: Vec<(&str, u64)>) -> Self {
        self.tool_calls = calls;
        self.tool_settled = settled;
        self.tool_names = names
            .into_iter()
            .map(|(name, calls)| (name.to_owned(), calls))
            .collect();
        self
    }
}

/// The `instruct` roster in declaration order, with the ranks and model the session states.
fn roster_rows() -> Vec<Value> {
    let rank = |agent: &str| {
        if agent == "instruct" { "A" } else { "B" }
    };

    [
        "instruct",
        "general",
        "research",
        "workspace",
        "reviewer",
        "debugger",
        "summarizer",
    ]
    .iter()
    .map(|agent| {
        json!({
            "name": agent,
            "rank": rank(agent),
            "model": "w6/model",
            "invocationCount": 0,
            "results": [],
        })
    })
    .collect()
}

#[tokio::test]
async fn the_rest_manual_door_carries_the_entry_identity_over_the_live_ledger() {
    let fixture = Fixture::new("rest-identity");
    let id = fixture.session().await;

    let ctx = {
        let inner = fixture.store.lock();
        let state = inner.session(&id).expect("the fixture session");

        fixture
            .store
            .tool_ctx(state, "agentManage", json!({}), "call-1")
    };

    // THE MANUAL-DOOR IDENTITY: no conversation addresses a REST call, so the session's entry
    // agent is the caller, the thread is the empty spelling, and the depth is the top level.
    assert_eq!(ctx.agent.name, "instruct");
    assert_eq!(ctx.agent.rank, AgentRank::A);
    assert_eq!(ctx.agent.model, "w6/model");
    assert_eq!(ctx.thread_id, "");
    assert_eq!(ctx.run_depth, 0);
    assert!(ctx.agent_runs.is_some());
}

#[tokio::test]
async fn agent_manage_lists_the_roster_with_exact_shapes_and_ring_math() {
    let fixture = Fixture::new("manage-view");
    let id = fixture.session().await;

    // `general` holds SIX completed rows (one of them a 250-char answer) plus one running row;
    // `instruct` holds one running row; five roster members hold nothing.
    fixture.seed(
        &id,
        vec![
            SeedRow::completed("general", "g1").with_index(0),
            SeedRow::completed("general", "g2").with_index(1),
            SeedRow::completed("general", &"b".repeat(250)),
            SeedRow::completed("general", "g4").with_index(3),
            SeedRow::completed("general", "g5").with_index(4),
            SeedRow::completed("general", "g6").with_index(5),
            SeedRow::running("general"),
            SeedRow::running("instruct"),
        ],
    );

    let outcome = fixture.door(&id, "agentManage", json!({})).await;
    assert!(outcome.ok, "{outcome:?}");

    let document: Value = serde_json::from_str(&outcome.content).expect("JSON");

    // THE ROSTER: every configured agent in declaration order, rank/model from the session's own
    // ladders, and the ring counters exact — `general` overflows its 5-row window, so the
    // top-level `truncated` is true (per-agent overflow) while `hiddenResults` is the ring-wide
    // remainder: 8 retained rows minus the 6 listed (5 for `general` + 1 for `instruct`).
    //
    // The per-agent rows list NEWEST FIRST (sequence descending): the running row leads, then
    // inv-6/5/4, and the 250-char answer (inv-3) closes the window — inv-2/inv-1 are past it.
    let mut expected_agents = roster_rows();
    expected_agents[0]["invocationCount"] = json!(1); // instruct: the running row
    expected_agents[0]["results"] = json!([running_row("inv-8", 1_007)]);
    expected_agents[1]["invocationCount"] = json!(7);
    expected_agents[1]["results"] = json!([
        running_row("inv-7", 1_006),
        completed_row("inv-6", "g6", 5),
        completed_row("inv-5", "g5", 4),
        completed_row("inv-4", "g4", 3),
        // The 250-char answer previews at the 200-unit clip: the ellipsis marks it, the flag
        // states it, and `contentLength` counts the UNTRIMMED stored text. A row this seed gave
        // no answer address OMITS the key (never a null).
        json!({
            "invocationId": "inv-3",
            "kind": "root",
            "status": "completed",
            "contentLength": 250,
            "preview": format!("{}…", "b".repeat(200)),
            "truncated": true,
        }),
    ]);

    // `ageMs` is the door's wall-clock reading minus the seeded stamp — a clock figure, so it is
    // asserted as the honest non-negative integer it is and normalised to the pin's constant.
    let mut agents = document["agents"].as_array().expect("agents").clone();

    for agent in &mut agents {
        let Some(results) = agent["results"].as_array_mut() else {
            continue;
        };

        for row in results {
            if row["status"] == json!("running") {
                assert!(
                    row["ageMs"].as_u64().is_some(),
                    "the running row states its age as a reading"
                );
                row["ageMs"] = json!(0);
            }
        }
    }

    assert_eq!(
        json!(agents),
        json!(expected_agents),
        "the roster rows are exact"
    );
    assert_eq!(
        document["totalResults"],
        json!(8),
        "every retained row counts"
    );
    assert_eq!(
        document["activeResults"],
        json!(2),
        "the running rows count"
    );
    assert_eq!(
        document["hiddenResults"],
        json!(2),
        "the ring-wide remainder: 8 retained minus 6 listed"
    );
    assert_eq!(
        document["truncated"],
        json!(true),
        "`general` overflowed its 5-row window"
    );
}

/// A completed listing row: the preview shape with the answer's address beside it.
fn completed_row(invocation_id: &str, content: &str, answer_message_index: u64) -> Value {
    json!({
        "invocationId": invocation_id,
        "kind": "root",
        "status": "completed",
        "contentLength": content.chars().count(),
        "preview": content,
        "truncated": false,
        "answerMessageIndex": answer_message_index,
    })
}

/// A running listing row: no content, the seeded start stamp, and `ageMs` normalised by the
/// caller (the door's wall-clock reading minus the stamp — a clock figure).
fn running_row(invocation_id: &str, started_at: u64) -> Value {
    json!({
        "invocationId": invocation_id,
        "kind": "root",
        "status": "running",
        "contentLength": 0,
        "preview": "",
        "truncated": false,
        "startedAt": started_at,
        "ageMs": 0,
    })
}

#[tokio::test]
async fn agent_result_answers_every_status_shape_and_the_selector_rules() {
    let fixture = Fixture::new("result-shapes");
    let id = fixture.session().await;

    // `general`: a completed row (5,000 chars, one candidate), then a FAILED row and a
    // CANCELLED row that completed LATER — the default selector must still prefer the completed
    // one (completion order decides WITHIN a status; completed outranks every other status).
    // `instruct`: a running row only. `reviewer`: a completed SINGLE-answer row (the
    // message-selector's "its only substantive turn is the answer" cause). `debugger`: nothing.
    fixture.seed(
        &id,
        vec![
            SeedRow::completed("general", &"a".repeat(5_000))
                .with_index(2)
                .with_candidates(vec![AgentAnswerCandidate {
                    message_index: 5,
                    content: "report".to_owned(),
                    truncated: false,
                }]),
            SeedRow::stopped("general", AgentRunStatus::Failed, "boom")
                .with_partial("tail text", 3)
                .with_tally(2, 1, vec![("shell", 2)]),
            SeedRow::stopped("general", AgentRunStatus::Cancelled, "stopped by caller"),
            SeedRow::running("instruct"),
            SeedRow::completed("reviewer", "solo").with_index(0),
        ],
    );

    // (a) THE DEFAULT SELECTOR: newest TERMINAL — the completed row wins even though the failed
    // and cancelled rows completed after it. The envelope is compared as a STRING so the key
    // order (base, address, candidate list, page, cursor) is pinned too.
    let default = fixture
        .door(&id, "agentResult", json!({ "agent": "general" }))
        .await;
    assert!(default.ok, "{default:?}");

    let expected_default = json!({
        "agent": "general",
        "invocationId": "inv-1",
        "kind": "root",
        "status": "completed",
        "answerMessageIndex": 2,
        "answerCandidates": [
            { "messageIndex": 5, "contentLength": 6, "preview": "report", "truncated": false }
        ],
        "content": "a".repeat(4_000),
        "contentLength": 5_000,
        "offset": 0,
        "limit": 4_000,
        "hasMore": true,
        "nextOffset": 4_000,
    });
    assert_eq!(default.content, expected_default.to_string());

    // (b) THE PAGING CURSOR: passing `nextOffset` back pages the tail; the second page ends the
    // answer with no cursor.
    let tail = fixture
        .door(
            &id,
            "agentResult",
            json!({ "agent": "general", "offset": 4_000 }),
        )
        .await;
    assert!(tail.ok, "{tail:?}");
    assert_eq!(
        serde_json::from_str::<Value>(&tail.content).expect("JSON"),
        json!({
            "agent": "general",
            "invocationId": "inv-1",
            "kind": "root",
            "status": "completed",
            "answerMessageIndex": 2,
            "answerCandidates": [
                { "messageIndex": 5, "contentLength": 6, "preview": "report", "truncated": false }
            ],
            "content": "a".repeat(1_000),
            "contentLength": 5_000,
            "offset": 4_000,
            "limit": 4_000,
            "hasMore": false,
        })
    );

    // (c) THE STRICT-OVERSHOOT CLAMP: an offset past the end reports the flag and the note
    // verbatim; an offset exactly AT the length is the empty tail it looks like, unflagged.
    let overshoot = fixture
        .door(
            &id,
            "agentResult",
            json!({ "agent": "general", "offset": 6_000 }),
        )
        .await;
    assert!(overshoot.ok, "{overshoot:?}");
    let overshoot_document: Value = serde_json::from_str(&overshoot.content).expect("JSON");
    assert_eq!(overshoot_document["offsetClamped"], json!(true));
    assert_eq!(
        overshoot_document["note"],
        json!(
            "Requested offset 6000 is past the end of this 5000-character result; showing what remains from 5000. The result is fully read once \"content\" is empty."
        )
    );

    let at_end = fixture
        .door(
            &id,
            "agentResult",
            json!({ "agent": "general", "offset": 5_000 }),
        )
        .await;
    assert!(at_end.ok, "{at_end:?}");
    let at_end: Value = serde_json::from_str(&at_end.content).expect("JSON");
    assert_eq!(at_end["content"], json!(""));
    assert!(at_end.get("offsetClamped").is_none());

    // (d) THE `message` SELECTOR: the candidate's own text, echoed with its address.
    let candidate = fixture
        .door(
            &id,
            "agentResult",
            json!({ "agent": "general", "invocationId": "inv-1", "message": 0 }),
        )
        .await;
    assert!(candidate.ok, "{candidate:?}");
    let candidate: Value = serde_json::from_str(&candidate.content).expect("JSON");
    assert_eq!(candidate["content"], json!("report"));
    assert_eq!(candidate["message"], json!(0));
    assert_eq!(candidate["messageIndex"], json!(5));
    assert_eq!(candidate["contentLength"], json!(6));

    // (e) THE FAILED ENVELOPE: the error, the paged partial, the whole partial beside it, the
    // position, the tally, and the span — the forensic trio of an unfinished run.
    let failed = fixture
        .door(
            &id,
            "agentResult",
            json!({ "agent": "general", "invocationId": "inv-2" }),
        )
        .await;
    assert!(failed.ok, "{failed:?}");
    assert_eq!(
        serde_json::from_str::<Value>(&failed.content).expect("JSON"),
        json!({
            "agent": "general",
            "invocationId": "inv-2",
            "kind": "root",
            "status": "failed",
            "content": "tail text",
            "contentLength": 9,
            "offset": 0,
            "limit": 4_000,
            "hasMore": false,
            "error": "boom",
            "partialContent": "tail text",
            "cancelledAtMessage": 3,
            "toolActivity": {
                "calls": 2,
                "settled": 1,
                "byName": [ { "name": "shell", "calls": 2 } ],
                "truncated": false,
            },
            "durationMs": 7,
        })
    );

    // (e2) THE CANCELLED ENVELOPE: the same forensic shape with the run's own error, and the
    // absence-conditional keys ABSENT for a run that committed nothing (TS's minimal shape).
    let cancelled = fixture
        .door(
            &id,
            "agentResult",
            json!({ "agent": "general", "invocationId": "inv-3" }),
        )
        .await;
    assert!(cancelled.ok, "{cancelled:?}");
    assert_eq!(
        serde_json::from_str::<Value>(&cancelled.content).expect("JSON"),
        json!({
            "agent": "general",
            "invocationId": "inv-3",
            "kind": "root",
            "status": "cancelled",
            "content": "",
            "contentLength": 0,
            "offset": 0,
            "limit": 4_000,
            "hasMore": false,
            "error": "stopped by caller",
            "durationMs": 7,
        })
    );

    // (f) THE RUNNING ENVELOPE: addressed by id, the in-flight run states its age pair and no
    // partial text ever passes off as an answer.
    let running = fixture
        .door(
            &id,
            "agentResult",
            json!({ "agent": "instruct", "invocationId": "inv-4" }),
        )
        .await;
    assert!(running.ok, "{running:?}");
    let running: Value = serde_json::from_str(&running.content).expect("JSON");
    assert_eq!(running["status"], json!("running"));
    assert_eq!(running["content"], json!(""));
    assert_eq!(running["startedAt"], json!(1_003));
    assert!(running["ageMs"].as_u64().is_some());

    // (g) THE EMPTY STATE: an agent that has never run answers the honest empty envelope.
    let empty = fixture
        .door(&id, "agentResult", json!({ "agent": "debugger" }))
        .await;
    assert!(empty.ok, "{empty:?}");
    assert_eq!(
        serde_json::from_str::<Value>(&empty.content).expect("JSON"),
        json!({
            "agent": "debugger",
            "status": "empty",
            "content": "",
            "contentLength": 0,
            "offset": 0,
            "limit": 4_000,
            "hasMore": false,
        })
    );

    // (h) THE FOREIGN-ID REFUSAL, naming the true owner: the id belongs to `general`, and
    // `instruct` asking for it learns WHOSE it is.
    let foreign = fixture
        .door(
            &id,
            "agentResult",
            json!({ "agent": "instruct", "invocationId": "inv-1" }),
        )
        .await;
    assert!(!foreign.ok);
    assert_eq!(
        foreign.content,
        "Tool \"agentResult\" failed: No result \"inv-1\" is available for agent \"instruct\"; \
         it belongs to agent \"general\"."
    );

    // (i) THE UNKNOWN-ID REFUSAL: no row of that id exists at all.
    let unknown = fixture
        .door(
            &id,
            "agentResult",
            json!({ "agent": "general", "invocationId": "nope" }),
        )
        .await;
    assert!(!unknown.ok);
    assert_eq!(
        unknown.content,
        "Tool \"agentResult\" failed: No result \"nope\" is available for agent \"general\": no \
         such invocation in this harness."
    );

    // (j) THE UNREGISTERED-AGENT REFUSAL, naming the roster.
    let unregistered = fixture
        .door(&id, "agentResult", json!({ "agent": "nope" }))
        .await;
    assert!(!unregistered.ok);
    assert_eq!(
        unregistered.content,
        "Tool \"agentResult\" failed: Agent \"nope\" is not registered. Configured agents: \
         instruct, general, research, workspace, reviewer, debugger, summarizer."
    );

    // (k) THE THREE `message`-SELECTOR REFUSALS: an ordinal outside the list names the legal
    // range; a stopped run's selector reads its status; a completed single-answer run says the
    // answer itself is the only turn; an agent with nothing finished says so.
    let out_of_range = fixture
        .door(
            &id,
            "agentResult",
            json!({ "agent": "general", "invocationId": "inv-1", "message": 1 }),
        )
        .await;
    assert!(!out_of_range.ok);
    assert_eq!(
        out_of_range.content,
        "Tool \"agentResult\" failed: Invocation \"inv-1\" has no answer candidate 1: \"message\" \
         is a 0-based position in the 1 listed under \"answerCandidates\" (0-0)."
    );

    let stopped = fixture
        .door(
            &id,
            "agentResult",
            json!({ "agent": "general", "invocationId": "inv-2", "message": 0 }),
        )
        .await;
    assert!(!stopped.ok);
    assert_eq!(
        stopped.content,
        "Tool \"agentResult\" failed: Invocation \"inv-2\" has no answer candidate 0: a \"failed\" \
         run never recorded one, because it produced no answer. Its partial text is in \
         \"partialContent\"."
    );

    let single_answer = fixture
        .door(
            &id,
            "agentResult",
            json!({ "agent": "reviewer", "invocationId": "inv-5", "message": 0 }),
        )
        .await;
    assert!(!single_answer.ok);
    assert_eq!(
        single_answer.content,
        "Tool \"agentResult\" failed: Invocation \"inv-5\" has no answer candidate 0: its only \
         substantive turn is the answer itself, so omit \"message\" to read that."
    );

    let nothing_finished = fixture
        .door(
            &id,
            "agentResult",
            json!({ "agent": "debugger", "message": 0 }),
        )
        .await;
    assert!(!nothing_finished.ok);
    assert_eq!(
        nothing_finished.content,
        "Tool \"agentResult\" failed: No invocation of this agent has an answer candidate 0: \
         \"message\" selects a turn of a completed result, and this agent has no finished result \
         at all."
    );

    // (l) THE LEAK BOUNDARY, restated as data: the completed envelope above carries the
    // recorded answer and the recorded candidate ONLY — the tool-bearing run's tool results and
    // the transcript stay out of it (no `toolActivity`, no message bodies: the recorded answer
    // is what `content` says, and nothing else).
    let document: Value = serde_json::from_str(&default.content).expect("JSON");
    assert!(document.get("toolActivity").is_none());
    assert!(document.get("note").is_none());
}

#[tokio::test]
async fn the_snapshot_round_trips_the_ring_and_reset_clears_it() {
    let fixture = Fixture::new("durability");
    let id = fixture.session().await;

    fixture.seed(
        &id,
        vec![
            SeedRow::completed("general", "kept").with_index(0),
            SeedRow::stopped("general", AgentRunStatus::Failed, "boom").with_partial("tail", 2),
            // The running row is DELIBERATELY not durable (TS's snapshot excludes running runs):
            // a restart re-seeds the finished ledger only.
            SeedRow::running("instruct"),
        ],
    );
    fixture.save();

    let reopened = fixture.reopen();
    let listed = {
        let inner = reopened.lock();
        let state = inner.session(&id).expect("the restored session");

        reopened.tool_ctx(state, "agentManage", json!({}), "call-1")
    };

    let outcome = fixture.tools.execute(listed).await;
    assert!(outcome.ok, "{outcome:?}");

    let document: Value = serde_json::from_str(&outcome.content).expect("JSON");
    // THE ROUND-TRIP: the two terminal rows survive (the running row ends with the process that
    // wrote it), and the counters restate exactly what the document holds.
    assert_eq!(document["totalResults"], json!(2));
    assert_eq!(document["activeResults"], json!(0));
    assert_eq!(document["hiddenResults"], json!(0));
    assert_eq!(document["truncated"], json!(false));

    let general = document["agents"]
        .as_array()
        .expect("agents")
        .iter()
        .find(|row| row["name"] == "general")
        .expect("the general row");
    assert_eq!(general["invocationCount"], json!(2));
    assert_eq!(
        general["results"][0],
        json!({
            "invocationId": "inv-2",
            "kind": "root",
            "status": "failed",
            "contentLength": 4,
            "preview": "tail",
            "truncated": false,
            "error": "boom",
            "durationMs": 7,
        })
    );

    // THE RESET: a new conversation starts with an empty ring — and the high-waters go with it,
    // so the next register sorts above nothing.
    let reset = reopened
        .reset_session(&id)
        .await
        .expect("an idle session resets");
    assert_eq!(reset["reset"], json!(true));

    let inner = reopened.lock();
    let state = inner.session(&id).expect("the session");
    assert_eq!(state.agent_results.len(), 0);
    assert_eq!(state.agent_sequence, 0);
    assert_eq!(state.agent_completed_order, 0);
}

#[tokio::test]
async fn retention_evicts_the_oldest_terminal_row_and_never_a_running_one() {
    let fixture = Fixture::new("retention");
    let id = fixture.session().await;

    {
        let mut inner = fixture.store.lock();
        let state = inner.session_mut(&id).expect("the fixture session");

        // Sixty-five RUNNING rows: the ring holds ALL of them, because the prune policy evicts
        // TERMINAL rows only — "active runs are retained without bound by this policy, so a
        // long-running invocation is always addressable" (`pruneInvocationRecords`,
        // `harness.ts:5558-5571`).
        for index in 0..65 {
            state.register_invocation(&AgentRunStart {
                invocation_id: format!("run-{index}"),
                agent: "general".to_owned(),
                rank: AgentRank::B,
                kind: AgentRunKind::Root,
                started_at: index,
                thread_id: None,
                parent_call_id: None,
                parent_scope: None,
            });
        }

        assert_eq!(state.agent_results.len(), 65);
        assert!(
            state
                .agent_results
                .iter()
                .all(|record| record.status == AgentRunStatus::Running),
            "every row is running; none may be evicted"
        );

        // Finish the oldest three, then register one more: the overflow (1) evicts the OLDEST
        // TERMINAL row (`run-0`) alone — `run-1`/`run-2` are terminal but inside the cap, and
        // every running row survives.
        for index in 0..3 {
            state.finish_invocation(
                &format!("run-{index}"),
                AgentRunOutcome {
                    status: AgentRunStatus::Completed,
                    content: format!("done-{index}"),
                    error: None,
                    partial_content: None,
                    cancelled_at_message: None,
                    answer_message_index: None,
                    answer_candidates: Vec::new(),
                    tool_calls: 0,
                    tool_settled: 0,
                    tool_names: Vec::new(),
                    duration_ms: 1,
                },
            );
        }

        state.register_invocation(&AgentRunStart {
            invocation_id: "run-65".to_owned(),
            agent: "general".to_owned(),
            rank: AgentRank::B,
            kind: AgentRunKind::Root,
            started_at: 65,
            thread_id: None,
            parent_call_id: None,
            parent_scope: None,
        });

        // The cap is 64 rows WHOLE: 66 held -> overflow 2 -> the two OLDEST terminal rows go
        // (`run-0`, `run-1`), and the ring settles at 64 (63 running + `run-65`).
        assert_eq!(state.agent_results.len(), 64);
        assert!(
            !state
                .agent_results
                .iter()
                .any(|record| record.invocation_id == "run-0"),
            "the oldest terminal row is the evicted one"
        );
        assert!(
            !state
                .agent_results
                .iter()
                .any(|record| record.invocation_id == "run-1"),
            "the second-oldest terminal row is evicted with it"
        );
        assert!(
            state
                .agent_results
                .iter()
                .any(|record| record.invocation_id == "run-2"),
            "the newer terminal rows are inside the cap"
        );
        assert!(
            state
                .agent_results
                .iter()
                .any(|record| record.invocation_id == "run-65"),
            "the newest row is retained"
        );
    }
}
