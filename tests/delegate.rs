//! The W7/T15 wave: the `delegate` door and the nested-run host it rides.
//!
//! WHAT THIS FILE PINS (the acceptance criteria, one test each)
//! -------------------------------------------------------------
//!   * rank rules: strictly-lower only; the refusal names the caller's rank AND the legal
//!     targets; the `delegate: false` opt-out is refused at the site (and the all-opted-out
//!     ladder sentence names the opt-outs); the cycle guard refuses a target in the caller's
//!     ancestry; the depth ceiling is the roster's distinct-rank span;
//!   * gates: non-empty input; `requireClarification` refuses BEFORE any child run (zero child
//!     turns); the timeout arms only when finite; `maxTurns` floors and caps the child's
//!     requests;
//!   * the async flow end-to-end: the parent continues after launching, the interim request
//!     carries the pending placeholder, the completion delivers the paged envelope in the
//!     call-order slot; the lone-delegate refinement flips a lone call to SYNC (one follow-up
//!     request, no placeholder round-trip); two delegates keep the fan-out;
//!   * `toolCancel` of a live delegation: the cancel cascades into the child, the child row
//!     settles cancelled, and the released call's tool message carries the terminal envelope
//!     (partial content + `callCancelled: true` + the tally);
//!   * the envelope: paging/truncation/`nextOffset`, the `maxCharsClamped` note (reachable only
//!     past the schema gate — the door function directly), and the identity keys' presence;
//!   * `scope.tools`: the allowlist gates the child's launches AND its declarations,
//!     `toolRequest` always survives, an empty array means no tools, and unresolvable names
//!     produce the scope note;
//!   * activation: a delegating roster declares `delegate` with the legal-targets enum
//!     (per-request); a flat roster keeps the no-targets posture + the rank refusal;
//!   * the child-thread shapes: a host-origin caller mints a host thread owned by the caller;
//!     a threadless caller re-enters the target's default conversation (`agent:<name>`).
//!
//! EVERY EXPECTATION IS TAKEN FROM THE TYPESCRIPT SOURCE OF RECORD - `engine/harness.ts`
//! (`delegateFor` :7062-7513, `runAgent` :18689+, `releasedDelegateResultOf` :6908-6960, the
//! brief-gate helpers :5955-6022, the scope helpers :7874-7910) and `engine/tools/runtime/
//! delegate.tool.ts` — never from an observed Rust output. Clock-derived figures
//! (`durationMs`) are the one honest exception.

use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::Response;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use typecrate_harness::agents::AgentCatalogue;
use typecrate_harness::config::HarnessRuntimeSettings;
use typecrate_harness::contract::{
    AgentRank, BindingOrigin, CreateSessionRequest, SessionTurnStatus, SubmitTaskRequest,
};
use typecrate_harness::events::EventHub;
use typecrate_harness::ports::{
    AgentIdentity, AgentRuns as _, DelegationHost, DelegationRequest, ToolExecCtx, ToolExecOutcome,
    ToolRuntime, TurnExecutor,
};
use typecrate_harness::projector::TurnProjectorFactory;
use typecrate_harness::registry::HarnessRegistry;
use typecrate_harness::store::actions::StoreTaskHost;
use typecrate_harness::store::{self, Store, StoreConfig};
use typecrate_harness::tools::settings::ToolSettings;
use typecrate_harness::tools::{Options, ToolRegistry, web::WebKeys};
use typecrate_harness::turn;

// ---------------------------------------------------------------------------
// The scripted provider: one answer script per LAST-USER-MESSAGE key, per-key request
// counting, request capture, a serve delay, a hold-until-ready gate and a ready-setter —
// the five knobs the delegation tests need (the `tests/agent_ledger.rs` scaffold extended).
// ---------------------------------------------------------------------------

// Every scripted answer is a 200 SSE stream: no wave in this file scripts an error status.
#[derive(Clone)]
enum Answer {
    Stream(String),
}

struct Provider {
    scripts: Mutex<HashMap<String, VecDeque<Answer>>>,
    seen: Mutex<HashMap<String, usize>>,
    captured: Mutex<Vec<(String, usize, Value)>>,
    /// `(key, request number, delay ms)`: the handler sleeps this long BEFORE serving.
    delays: Mutex<Vec<(String, usize, u64)>>,
    /// `(key, request number)`: the handler holds until `child_ready` is set.
    holds: Mutex<Vec<(String, usize)>>,
    /// `(key, request number, delay ms)`: after the delay, `child_ready` flips true.
    readies: Mutex<Vec<(String, usize, u64)>>,
    child_ready: AtomicBool,
}

impl Provider {
    fn next(&self, key: &str) -> (u16, String) {
        let mut scripts = self.scripts.lock().expect("the script lock is uncontended");
        let queue = scripts.get_mut(key).expect("a scripted key");

        let answer = if queue.len() > 1 {
            queue.pop_front().expect("a non-empty queue")
        } else {
            queue.front().expect("a non-empty queue").clone()
        };

        let Answer::Stream(body) = answer;

        (200, body)
    }
}

async fn handle(State(state): State<Arc<Provider>>, body: axum::Json<Value>) -> Response {
    let key = body
        .0
        .get("messages")
        .and_then(Value::as_array)
        .and_then(|messages| {
            messages.iter().rev().find_map(|message| {
                (message.get("role").and_then(Value::as_str) == Some("user")).then(|| {
                    message
                        .get("content")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_owned()
                })
            })
        })
        .unwrap_or_default();

    let request_number = {
        let mut seen = state.seen.lock().expect("the seen lock is uncontended");
        let entry = seen.entry(key.clone()).or_insert(0);
        *entry += 1;
        *entry
    };

    state
        .captured
        .lock()
        .expect("the capture lock is uncontended")
        .push((key.clone(), request_number, body.0.clone()));

    let delayed = state
        .delays
        .lock()
        .expect("the delay lock is uncontended")
        .iter()
        .any(|(delay_key, number, _)| *delay_key == key && *number == request_number);

    if delayed {
        let delay = state
            .delays
            .lock()
            .expect("the delay lock is uncontended")
            .iter()
            .find(|(delay_key, number, _)| *delay_key == key && *number == request_number)
            .map(|(_, _, ms)| *ms)
            .unwrap_or(0);

        tokio::time::sleep(Duration::from_millis(delay)).await;
    }

    let held = state
        .holds
        .lock()
        .expect("the hold lock is uncontended")
        .iter()
        .any(|(hold_key, number)| *hold_key == key && *number == request_number);

    if held {
        while !state.child_ready.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }

    let ready = state
        .readies
        .lock()
        .expect("the ready lock is uncontended")
        .iter()
        .find(|(ready_key, number, _)| *ready_key == key && *number == request_number)
        .map(|(_, _, ms)| *ms);

    if let Some(delay) = ready {
        tokio::time::sleep(Duration::from_millis(delay)).await;
        state.child_ready.store(true, Ordering::SeqCst);
    }

    let (status, body_text) = state.next(&key);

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
        .body(axum::body::Body::from(body_text))
        .expect("a response made from a script")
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
        .map(|value| frame(value.clone()))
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

async fn provider(scripts: Vec<(&str, Vec<Answer>)>) -> (String, Arc<Provider>) {
    let state = Arc::new(Provider {
        scripts: Mutex::new(
            scripts
                .into_iter()
                .map(|(key, answers)| (key.to_owned(), VecDeque::from(answers)))
                .collect(),
        ),
        seen: Mutex::new(HashMap::new()),
        captured: Mutex::new(Vec::new()),
        delays: Mutex::new(Vec::new()),
        holds: Mutex::new(Vec::new()),
        readies: Mutex::new(Vec::new()),
        child_ready: AtomicBool::new(false),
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

// ---------------------------------------------------------------------------
// The fixture: a REAL store over the REAL turn executor (the delegation flow needs the
// lane pump, the ledger and the delivery channel — `tests/agent_ledger.rs`'s `NoTurns`
// executor cannot run a child).
// ---------------------------------------------------------------------------

static FIXTURE: AtomicUsize = AtomicUsize::new(0);

struct Fixture {
    directory: PathBuf,
    store: Store,
    tools: Arc<ToolRegistry>,
    provider: Arc<Provider>,
}

impl Fixture {
    async fn new(name: &str, base: String, provider: Arc<Provider>) -> Self {
        let sequence = FIXTURE.fetch_add(1, Ordering::Relaxed);
        let directory = typecrate_harness::package_root::repo_root()
            .join("Temp")
            .join("typecrate-delegate")
            .join(format!("{}-{sequence}-{name}", std::process::id()));

        let _ = std::fs::remove_dir_all(&directory);
        std::fs::create_dir_all(&directory).expect("a fixture directory is creatable");

        let settings = HarnessRuntimeSettings {
            base_url: base.clone(),
            api_key: String::new(),
            model: "w7/model".to_owned(),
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
            settings,
            Arc::new(AgentCatalogue::builtin()),
            Arc::clone(&tools) as Arc<dyn ToolRuntime>,
            turn::AgentExecutor::new() as Arc<dyn TurnExecutor>,
            TurnProjectorFactory::new(),
            Arc::new(HarnessRegistry::shipped(
                &HarnessRuntimeSettings {
                    base_url: base,
                    api_key: String::new(),
                    model: "w7/model".to_owned(),
                },
                Vec::new(),
            )),
            Arc::new(EventHub::new()),
            Some(Arc::new(StoreTaskHost::new())),
        );

        Self {
            directory,
            store,
            tools,
            provider,
        }
    }

    /// One session on the named shipped card.
    async fn session(&self, harness: &str) -> String {
        let response = self
            .store
            .create_session(&CreateSessionRequest {
                harness: harness.to_owned(),
                title: Some("delegate".to_owned()),
                settings: None,
            })
            .await
            .expect("a shipped preset creates a session");

        response["session"]["id"]
            .as_str()
            .expect("the created session names its id")
            .to_owned()
    }

    /// One queued submit; the receipt's turn id.
    async fn submit(&self, id: &str, prompt: &str) -> String {
        self.store
            .submit_queued(
                id,
                SubmitTaskRequest {
                    run_options: None,
                    input: prompt.to_owned(),
                    attachments: Vec::new(),
                    references: Vec::new(),
                    thread_id: None,
                },
            )
            .await
            .expect("the submit is accepted")
            .turn_id
    }

    fn turn(&self, id: &str, turn_id: &str) -> typecrate_harness::persistence::SessionTurn {
        let inner = self.store.lock();
        let state = inner.session(id).expect("the fixture session");

        state.turn(turn_id).expect("the turn exists").record.clone()
    }

    async fn wait_until<T>(&self, what: &str, mut probe: impl FnMut() -> Option<T>) -> T {
        let deadline = Instant::now() + Duration::from_secs(10);

        loop {
            if let Some(value) = probe() {
                return value;
            }

            assert!(Instant::now() < deadline, "the store never reached {what}");

            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }

    async fn wait_turn(&self, id: &str, turn_id: &str, want: SessionTurnStatus) {
        let status = store::turn_status_str(want).to_owned();

        self.wait_until(&format!("turn {turn_id} to settle as {status}"), || {
            (self.turn(id, turn_id).status == status).then_some(())
        })
        .await;
    }

    /// The declarations a session is offered, as names.
    fn declarations(&self, id: &str) -> Vec<Value> {
        let inner = self.store.lock();
        let state = inner.session(id).expect("the fixture session");

        self.store
            .declarations_for(state)
            .into_iter()
            .map(|decl| {
                json!({
                    "name": decl.name,
                    "description": decl.description,
                    "parameters": decl.parameters,
                })
            })
            .collect()
    }

    /// One MANUAL call through the real registry over the session's own context.
    async fn door(&self, id: &str, name: &str, arguments: Value) -> ToolExecOutcome {
        let ctx = {
            let inner = self.store.lock();
            let state = inner.session(id).expect("the fixture session");

            self.store.tool_ctx(state, name, arguments, "call-manual")
        };

        self.tools.execute(ctx).await
    }

    /// A manual context with a CRAFTED caller identity (the rank-rule tests need a Rank B
    /// caller over a Rank A target).
    fn ctx_for(&self, id: &str, agent: AgentIdentity, name: &str, arguments: Value) -> ToolExecCtx {
        let inner = self.store.lock();
        let state = inner.session(id).expect("the fixture session");

        ToolExecCtx {
            run_options: None,
            name: name.to_owned(),
            arguments,
            call_id: "call-crafted".to_owned(),
            agent,
            thread_id: String::new(),
            run_depth: 0,
            session_id: Some(state.id().to_owned()),
            cwd: self.directory.clone(),
            signal: CancellationToken::new(),
            policy: self.store.tool_policy(state),
            origin: typecrate_harness::ports::ToolCallOrigin::Manual,
            action_host: None,
            task_host: None,
            browser: None,
            ledger: None,
            discovery: None,
            agent_runs: None,
            delegation: Some(Arc::new(store::turns::SessionDelegationHost::new(
                &self.store,
                state.id(),
            ))),
            run_scope: String::new(),
        }
    }

    /// The captured request bodies for one key, in serve order.
    fn captured(&self, key: &str) -> Vec<Value> {
        self.provider
            .captured
            .lock()
            .expect("the capture lock is uncontended")
            .iter()
            .filter(|(captured_key, _, _)| captured_key == key)
            .map(|(_, _, body)| body.clone())
            .collect()
    }

    fn request_count(&self, key: &str) -> usize {
        self.provider
            .seen
            .lock()
            .expect("the seen lock is uncontended")
            .get(key)
            .copied()
            .unwrap_or(0)
    }

    /// The tool message of one call inside one captured request, parsed.
    fn tool_result_in(&self, key: &str, request_number: usize, call_id: &str) -> Value {
        let body = &self.captured(key)[request_number - 1];

        body.get("messages")
            .and_then(Value::as_array)
            .and_then(|messages| {
                messages.iter().find(|message| {
                    message.get("role").and_then(Value::as_str) == Some("tool")
                        && message.get("tool_call_id").and_then(Value::as_str) == Some(call_id)
                })
            })
            .and_then(|message| {
                serde_json::from_str(message["content"].as_str().unwrap_or_default()).ok()
            })
            .unwrap_or(Value::Null)
    }

    /// The session's ledger rows for one agent, in ring order.
    fn ledger_rows(&self, id: &str, agent: &str) -> Vec<Value> {
        let inner = self.store.lock();
        let state = inner.session(id).expect("the fixture session");

        state
            .agent_results
            .iter()
            .filter(|record| record.agent == agent)
            .map(|record| {
                json!({
                    "invocationId": record.invocation_id,
                    "kind": record.kind,
                    "status": record.status,
                    "parentCallId": record.parent_call_id,
                    "threadId": record.thread_id,
                    "content": record.content,
                    "partialContent": record.partial_content,
                    "cancelledAtMessage": record.cancelled_at_message,
                    "toolActivity": record.tool_activity,
                    "durationMs": record.duration_ms,
                })
            })
            .collect()
    }

    /// The session's thread records: `(id, origin, owner, label)`.
    fn threads(&self, id: &str) -> Vec<(String, String, Option<String>, Option<String>)> {
        let inner = self.store.lock();
        let state = inner.session(id).expect("the fixture session");

        state
            .threads
            .values()
            .map(|thread| {
                (
                    thread.id.clone(),
                    thread.origin.clone(),
                    thread.owner_thread_id.clone(),
                    thread.label.clone(),
                )
            })
            .collect()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

/// The `instruct` card's legal targets for its entry: the definition's roster order, minus the
/// entry, strictly below Rank A (`registry/descriptor.rs::subagents`).
fn instruct_targets() -> Vec<String> {
    vec![
        "general".to_owned(),
        "research".to_owned(),
        "workspace".to_owned(),
        "reviewer".to_owned(),
        "debugger".to_owned(),
        "summarizer".to_owned(),
    ]
}

// ---------------------------------------------------------------------------
// ACTIVATION + THE LIVE DECLARATION
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_delegating_roster_declares_delegate_with_the_legal_targets_enum() {
    let (base, provider) = provider(Vec::new()).await;
    let fixture = Fixture::new("declare", base, provider).await;
    let id = fixture.session("instruct").await;

    let declarations = fixture.declarations(&id);
    let delegate = declarations
        .iter()
        .find(|decl| decl["name"] == "delegate")
        .expect("a delegating roster declares the door");

    // The allowlist description names the targets (`agentDelegateMetadata`'s template).
    let description = delegate["description"].as_str().expect("a description");

    assert!(
        description.starts_with(
            "Delegate a self-contained task to a lower-ranked agent and return its answer. \
             Agents you may delegate to: general, research, workspace, reviewer, debugger, summarizer."
        ),
        "the allowlist sentence names the legal targets: {description}"
    );

    // The `agent` property carries the enum, re-minted per request (`declarations_for`).
    let agent = &delegate["parameters"]["properties"]["agent"];

    assert_eq!(agent["type"], json!("string"));
    assert_eq!(
        agent["enum"],
        Value::Array(instruct_targets().into_iter().map(|t| json!(t)).collect())
    );
    assert_eq!(
        agent["description"],
        json!("Agent name, one of the lower-ranked targets listed above.")
    );

    // The frozen catalogue row itself is never edited: the operator surface still reads the
    // no-targets literal.
    let entry = typecrate_harness::tools::catalogue::find("delegate").expect("the row");

    assert!(
        entry
            .description
            .contains("EACH delegation starts a NEW conversation")
    );
    assert!(
        !entry.parameters_json.contains("\"enum\""),
        "the catalogue row keeps the free-form agent string"
    );
}

#[tokio::test]
async fn a_flat_roster_keeps_the_no_targets_posture_and_refuses() {
    let (base, provider) = provider(Vec::new()).await;
    let fixture = Fixture::new("flat", base, provider).await;
    // The `general` card: a one-member roster and a ONE-rank map — `delegate` never registers.
    let id = fixture.session("general").await;

    let declarations = fixture.declarations(&id);

    assert!(
        !declarations.iter().any(|decl| decl["name"] == "delegate"),
        "a flat roster does not declare the door"
    );

    // The direct call refuses with the rank rule's no-lower sentence, naming the caller's rank.
    let outcome = fixture
        .door(
            &id,
            "delegate",
            json!({ "agent": "general", "input": "go" }),
        )
        .await;

    assert!(!outcome.ok);
    assert!(
        outcome.error.as_deref().is_some_and(
            |error| error.starts_with("Tool \"delegate\" failed: general holds Rank A")
        ),
        "the refusal wraps the rank rule's sentence: {:?}",
        outcome.error
    );

    // The capability count moved twice: `delegate` is executable (W7), and `threadFork` is
    // executable too (W7b — the branch runtime landed).
    assert_eq!(
        typecrate_harness::tools::missing_capability("delegate"),
        None
    );
    assert_eq!(
        typecrate_harness::tools::missing_capability("threadFork"),
        None
    );
}

// ---------------------------------------------------------------------------
// THE RANK RULE
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_rank_rule_refuses_same_rank_and_higher_and_names_the_legal_targets() {
    let (base, provider) = provider(Vec::new()).await;
    let fixture = Fixture::new("rank", base, provider).await;
    let id = fixture.session("instruct").await;

    // SAME RANK (A→A): refused, and the refusal names the caller's rank AND the legal targets.
    let same_rank = fixture
        .door(
            &id,
            "delegate",
            json!({ "agent": "instruct", "input": "go" }),
        )
        .await;

    assert!(!same_rank.ok);
    assert!(
        same_rank.error.as_deref().is_some_and(
            |error| error.starts_with("Tool \"delegate\" failed: instruct holds Rank A")
        ),
        "the refusal wraps the rank rule's sentence: {:?}",
        same_rank.error
    );
    assert!(
        same_rank.error.as_deref().is_some_and(|error| {
            error.ends_with("The legal targets are Rank B and below: general, research, workspace, reviewer, debugger, summarizer.")
        }),
        "the legal targets are named: {:?}",
        same_rank.error
    );

    // HIGHER RANK (B→A): a crafted Rank B caller (the `general` specialist) over the entry.
    let upward = fixture
        .tools
        .execute(fixture.ctx_for(
            &id,
            AgentIdentity {
                name: "general".to_owned(),
                rank: AgentRank::B,
                model: String::new(),
                lineage: Vec::new(),
                branch: None,
            },
            "delegate",
            json!({ "agent": "instruct", "input": "go" }),
        ))
        .await;

    assert!(!upward.ok);
    assert!(
        upward.error.as_deref().is_some_and(
            |error| error.starts_with("Tool \"delegate\" failed: general holds Rank B")
        ),
        "the refusal wraps the rank rule's sentence: {:?}",
        upward.error
    );

    // UNREGISTERED: the sentence names the whole roster.
    let ghost = fixture
        .door(&id, "delegate", json!({ "agent": "ghost", "input": "go" }))
        .await;

    assert!(!ghost.ok);
    assert!(
        ghost.error.as_deref().is_some_and(|error| {
            error.starts_with("Tool \"delegate\" failed: Agent \"ghost\" is not registered")
                && error.ends_with("Registered agents: instruct, general, research, workspace, reviewer, debugger, summarizer.")
        }),
        "the roster is named: {:?}",
        ghost.error
    );
}

#[tokio::test]
async fn the_delegate_false_opt_out_is_refused_at_the_site_and_by_the_ladder() {
    let (base, provider) = provider(Vec::new()).await;
    let fixture = Fixture::new("opt-out", base, provider).await;
    let id = fixture.session("instruct").await;

    // ONE opted-out junior: the rank check passes (B is below A) and the HOST'S opt-out refuses,
    // with its own sentence.
    {
        let mut inner = fixture.store.lock();
        let state = inner.session_mut(&id).expect("the fixture session");

        state.session_agents.insert(
            "general".to_owned(),
            store::SessionAgentEntry {
                agent_id: "general".to_owned(),
                profile: "general".to_owned(),
                origin: BindingOrigin::Session,
                role: typecrate_harness::contract::AgentRole::Subagent,
                model: None,
                instruction: None,
                created_at: 0,
                extra: {
                    let mut extra = serde_json::Map::new();
                    extra.insert(store::EXTRA_DELEGATE.to_owned(), json!(false));
                    extra
                },
            },
        );
    }

    let site = fixture
        .door(
            &id,
            "delegate",
            json!({ "agent": "general", "input": "go" }),
        )
        .await;

    assert!(!site.ok);
    assert!(
        site.error.as_deref().is_some_and(|error| {
            error.starts_with(
                "Tool \"delegate\" failed: Agent \"general\" is not a delegation target",
            ) && error.ends_with("it stays reachable through threads and `ctx.run`.")
        }),
        "the opt-out sentence: {:?}",
        site.error
    );

    // EVERY junior opted out: the ladder sentence names the opt-outs instead of blaming the ranks.
    // The SUBJECT matters (`harness.ts:7157-7176`): the ladder tail lives in the RANK refusal,
    // which fires only when the target itself is not strictly lower — so the probe targets the
    // entry (A→A), and the opted-out juniors surface in the tail. (Targeting an opted-out junior
    // instead keeps the rank check PASSED and lands on the SITE sentence above.)
    {
        let mut inner = fixture.store.lock();
        let state = inner.session_mut(&id).expect("the fixture session");

        for name in [
            "research",
            "workspace",
            "reviewer",
            "debugger",
            "summarizer",
        ] {
            state.session_agents.insert(
                name.to_owned(),
                store::SessionAgentEntry {
                    agent_id: name.to_owned(),
                    profile: "general".to_owned(),
                    origin: BindingOrigin::Session,
                    role: typecrate_harness::contract::AgentRole::Subagent,
                    model: None,
                    instruction: None,
                    created_at: 0,
                    extra: {
                        let mut extra = serde_json::Map::new();
                        extra.insert(store::EXTRA_DELEGATE.to_owned(), json!(false));
                        extra
                    },
                },
            );
        }
    }

    let ladder = fixture
        .door(
            &id,
            "delegate",
            json!({ "agent": "instruct", "input": "go" }),
        )
        .await;

    assert!(!ladder.ok);
    assert!(
        ladder.error.as_deref().is_some_and(|error| {
            error.starts_with("Tool \"delegate\" failed: instruct holds Rank A")
                && error.contains("Every agent ranked below Rank A (general, research, workspace, reviewer, debugger, summarizer) is registered with `addAgent(…, { delegate: false })`, so this call has no legal target.")
        }),
        "the ladder sentence names the opt-outs: {:?}",
        ladder.error
    );
}

#[tokio::test]
async fn the_cycle_guard_and_the_depth_ceiling_refuse_before_any_child_exists() {
    let (base, provider) = provider(Vec::new()).await;
    let fixture = Fixture::new("guards", base, provider).await;
    let id = fixture.session("instruct").await;
    let host = store::turns::SessionDelegationHost::new(&fixture.store, &id);

    let request = |target: &str, lineage: Vec<&str>, depth: u32| {
        let chain: Vec<String> = lineage.iter().map(|name| name.to_string()).collect();
        let caller_agent = lineage.last().copied().unwrap_or_default().to_owned();

        DelegationRequest {
            target: target.to_owned(),
            input: "go".to_owned(),
            limit: 8000,
            timeout_ms: None,
            max_turns: None,
            scope_tools: None,
            caller_thread_id: String::new(),
            parent_call_id: "call-1".to_owned(),
            parent_scope: "turn-1".to_owned(),
            lineage: chain,
            caller_agent,
            depth,
            signal: CancellationToken::new(),
        }
    };

    // THE CYCLE GUARD (`harness.ts:18776-18780`): the target is in the caller's ancestry.
    let cycle = host
        .run_child(request("instruct", vec!["instruct", "general"], 1))
        .await
        .expect_err("the cycle guard refuses");

    assert_eq!(
        cycle,
        "Agent \"instruct\" is already running; it cannot be re-entered (delegation cycle)."
    );

    // THE DEPTH CEILING (`harness.ts:18789-18803`): the `instruct` card configures TWO distinct
    // ranks, so runs nest at most 2 levels; a third-level child refuses. The target is OUTSIDE
    // the ancestry (the cycle guard runs first), so the ceiling is what speaks.
    let ceiling = host
        .run_child(request("research", vec!["instruct"], 2))
        .await
        .expect_err("the ceiling refuses");

    assert_eq!(
        ceiling,
        "Agent \"research\" cannot run: this harness configures 2 distinct ranks, so runs nest at \
         most 2 levels deep, and \"instruct\" is already running at that depth."
    );

    // Nothing ran: the session holds no child turn.
    let turns = {
        let inner = fixture.store.lock();
        let state = inner.session(&id).expect("the fixture session");

        state.turns.len()
    };
    assert_eq!(turns, 0, "a refused delegation starts no turn");
}

// ---------------------------------------------------------------------------
// THE GATES
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_non_empty_input_gate_refuses_before_any_child_exists() {
    let (base, provider) = provider(Vec::new()).await;
    let fixture = Fixture::new("input", base, provider).await;
    let id = fixture.session("instruct").await;

    let outcome = fixture
        .door(
            &id,
            "delegate",
            json!({ "agent": "general", "input": "   " }),
        )
        .await;

    assert!(!outcome.ok);
    assert!(
        outcome
            .error
            .as_deref()
            .is_some_and(|error| error.ends_with("Delegation requires a non-empty input.")),
        "the empty-input sentence: {:?}",
        outcome.error
    );

    let turns = {
        let inner = fixture.store.lock();
        let state = inner.session(&id).expect("the fixture session");

        state.turns.len()
    };
    assert_eq!(turns, 0);
}

#[test]
fn the_brief_gate_counts_targets_and_acceptance_signals_exactly() {
    use typecrate_harness::tools::delegate::missing_brief_parts;

    // "Fix the bug." names NOTHING of either kind.
    assert_eq!(
        missing_brief_parts("Fix the bug."),
        vec![
            "concrete target (file, symbol, URL, or id)",
            "acceptance criterion (what \"done\" means)"
        ]
    );

    // A path target + a condition word.
    assert_eq!(
        missing_brief_parts("Fix the bug in src/main.rs so tests pass."),
        Vec::<&str>::new()
    );

    // The counted shape ("exactly 3 items") is an acceptance signal by SHAPE (0025).
    assert_eq!(
        missing_brief_parts("Write exactly 3 items in src/cats.md."),
        Vec::<&str>::new()
    );

    // The named format ("as a table") is a shape, not a count.
    assert_eq!(
        missing_brief_parts("Summarize src/notes.md as a table."),
        Vec::<&str>::new()
    );

    // The bare bound ("no more than 12") counts.
    assert_eq!(
        missing_brief_parts("List files in src/notes no more than 12."),
        Vec::<&str>::new()
    );

    // D4: an ABBREVIATION ("e.g") is no longer a file target — the stem demands two characters.
    assert_eq!(
        missing_brief_parts("Refactor it, e.g. the parser"),
        vec![
            "concrete target (file, symbol, URL, or id)",
            "acceptance criterion (what \"done\" means)"
        ]
    );

    // The other target forms: camelCase, snake_case, a quoted name, a URL, backticks.
    assert_eq!(
        missing_brief_parts("Fix myClass so it passes."),
        Vec::<&str>::new()
    );
    assert_eq!(
        missing_brief_parts("Fix my_var so it passes."),
        Vec::<&str>::new()
    );
    assert_eq!(
        missing_brief_parts("Fix \"the widget\" so it passes."),
        Vec::<&str>::new()
    );
    assert_eq!(
        missing_brief_parts("Check https://example.com/x so it passes."),
        Vec::<&str>::new()
    );
    assert_eq!(
        missing_brief_parts("Check `thing` so it passes."),
        Vec::<&str>::new()
    );
}

#[tokio::test]
async fn require_clarification_refuses_before_the_child_runs_and_a_good_brief_passes() {
    let (base, provider) = provider(vec![(
        "Fix the bug in src/main.rs so tests pass.",
        vec![answered("done")],
    )])
    .await;
    let fixture = Fixture::new("clarify", base.clone(), Arc::clone(&provider)).await;
    let id = fixture.session("instruct").await;

    // The under-specified brief refuses BEFORE any child run — zero child turns.
    let refusal = fixture
        .door(
            &id,
            "delegate",
            json!({
                "agent": "general",
                "input": "Fix the bug.",
                "requireClarification": true,
            }),
        )
        .await;

    assert!(!refusal.ok);
    assert!(
        refusal.error.as_deref().is_some_and(|error| {
            error.starts_with("Tool \"delegate\" failed: The brief for \"general\" is under-specified")
                && error.contains("it names no concrete target (file, symbol, URL, or id), no acceptance criterion (what \"done\" means). Add those parts to the brief and delegate again.")
        }),
        "the under-specified sentence: {:?}",
        refusal.error
    );

    let turns = {
        let inner = fixture.store.lock();
        let state = inner.session(&id).expect("the fixture session");

        state.turns.len()
    };
    assert_eq!(turns, 0, "the gate spends no run");

    // A brief that names a target and a criterion passes the gate and RUNS the child.
    let passed = fixture
        .door(
            &id,
            "delegate",
            json!({
                "agent": "general",
                "input": "Fix the bug in src/main.rs so tests pass.",
                "requireClarification": true,
            }),
        )
        .await;

    assert!(passed.ok, "{passed:?}");

    let document: Value = serde_json::from_str(&passed.content).expect("the envelope");

    assert_eq!(document["agent"], json!("general"));
    assert_eq!(document["content"], json!("done"));
    assert_eq!(document["status"], json!("completed"));
}

#[tokio::test]
async fn the_timeout_arms_only_when_finite_and_max_turns_caps_the_child() {
    // The child sleeps before answering: a 1ms bound stops it mid-request; no bound lets it finish.
    let (base, scripted) = provider(vec![("child-brief", vec![answered("late-answer")])]).await;
    scripted
        .delays
        .lock()
        .expect("the delay lock")
        .push(("child-brief".to_owned(), 1, 150));

    let fixture = Fixture::new("bounds", base, Arc::clone(&scripted)).await;
    let id = fixture.session("instruct").await;

    // FINITE arms: the envelope is the child's cancelled record with the timeout's sentence.
    let timed = fixture
        .door(
            &id,
            "delegate",
            json!({ "agent": "general", "input": "child-brief", "timeoutMs": 1 }),
        )
        .await;

    assert!(timed.ok, "{timed:?}");

    let document: Value = serde_json::from_str(&timed.content).expect("the envelope");

    assert_eq!(document["agent"], json!("general"));
    assert_eq!(document["status"], json!("cancelled"));
    assert_eq!(
        document["error"],
        json!("Delegation to \"general\" exceeded its 1ms timeout and was stopped.")
    );
    assert!(
        document.get("callCancelled").is_none(),
        "the live door never carries the release marker"
    );

    // ABSENT does not arm: the same slow child answers.
    let unbounded = fixture
        .door(
            &id,
            "delegate",
            json!({ "agent": "general", "input": "child-brief" }),
        )
        .await;

    assert!(unbounded.ok, "{unbounded:?}");

    let document: Value = serde_json::from_str(&unbounded.content).expect("the envelope");

    assert_eq!(document["content"], json!("late-answer"));
    assert_eq!(document["status"], json!("completed"));
    assert!(document.get("error").is_none());

    // `maxTurns` CAPS the child's requests: with one, the child's tool round exhausts it and the
    // result is the unfinished-run envelope, never a truncated answer.
    let (base2, provider2) = provider(vec![(
        "capped-brief",
        vec![
            tool_turn("c-1", "timeNow", "{\"timezone\":\"UTC\"}"),
            answered("final"),
        ],
    )])
    .await;
    let fixture2 = Fixture::new("cap", base2, provider2).await;
    let id2 = fixture2.session("instruct").await;

    let capped = fixture2
        .door(
            &id2,
            "delegate",
            json!({ "agent": "general", "input": "capped-brief", "maxTurns": 1 }),
        )
        .await;

    assert!(capped.ok, "{capped:?}");

    let document: Value = serde_json::from_str(&capped.content).expect("the envelope");

    assert_eq!(document["status"], json!("failed"));
    assert!(
        document["error"]
            .as_str()
            .is_some_and(|error| error.contains("more than 1 times without answering")),
        "the exhaustion sentence names the bound: {}",
        document["error"]
    );

    // The SAME child with the bound lifted answers.
    let uncapped = fixture2
        .door(
            &id2,
            "delegate",
            json!({ "agent": "general", "input": "capped-brief" }),
        )
        .await;

    assert!(uncapped.ok, "{uncapped:?}");

    let document: Value = serde_json::from_str(&uncapped.content).expect("the envelope");

    assert_eq!(document["content"], json!("final"));
    assert_eq!(document["status"], json!("completed"));
}

// ---------------------------------------------------------------------------
// THE ASYNC FLOW, END TO END
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_async_flow_launches_continues_placeholders_and_delivers_the_envelope() {
    let (base, provider) = provider(vec![
        (
            "parent-prompt",
            vec![
                tool_turn(
                    "call-1",
                    "delegate",
                    "{\"agent\":\"general\",\"input\":\"child-brief\",\"async\":true}",
                ),
                answered("waiting"),
                answered("done"),
            ],
        ),
        ("child-brief", vec![answered("child-answer")]),
    ])
    .await;
    // The child is slow, so the parent's SECOND request lands while it is still running.
    provider
        .delays
        .lock()
        .expect("the delay lock")
        .push(("child-brief".to_owned(), 1, 150));

    let fixture = Fixture::new("async", base, Arc::clone(&provider)).await;
    let id = fixture.session("instruct").await;
    let turn_id = fixture.submit(&id, "parent-prompt").await;

    fixture
        .wait_turn(&id, &turn_id, SessionTurnStatus::Done)
        .await;

    // THE INTERIM REQUEST carries the pending placeholder for the delegate call.
    let interim = fixture.captured("parent-prompt")[1].clone();
    let placeholder: Value = interim
        .get("messages")
        .and_then(Value::as_array)
        .and_then(|messages| {
            messages.iter().find(|message| {
                message.get("role").and_then(Value::as_str) == Some("tool")
                    && message.get("tool_call_id").and_then(Value::as_str) == Some("call-1")
            })
        })
        .and_then(|message| {
            serde_json::from_str(message["content"].as_str().unwrap_or_default()).ok()
        })
        .expect("the interim request pairs the call");

    assert_eq!(placeholder["status"], json!("pending"));
    assert_eq!(placeholder["callId"], json!("call-1"));
    assert_eq!(placeholder["name"], json!("delegate"));

    // THE COMPLETION delivers the paged envelope in the call-order slot of the THIRD request.
    let envelope = fixture.tool_result_in("parent-prompt", 3, "call-1");

    assert_eq!(envelope["agent"], json!("general"));
    assert_eq!(envelope["content"], json!("child-answer"));
    assert_eq!(envelope["contentLength"], json!(12));
    assert_eq!(envelope["offset"], json!(0));
    assert_eq!(envelope["limit"], json!(8000));
    assert_eq!(envelope["truncated"], json!(false));
    assert!(envelope.get("nextOffset").is_none());
    assert_eq!(envelope["status"], json!("completed"));
    assert!(
        envelope["invocationId"]
            .as_str()
            .is_some_and(|id| !id.is_empty()),
        "the identity is observed, never invented"
    );

    // THE CHILD THREAD: a host-origin caller mints a NEW host thread owned by the caller's
    // conversation (`harness.ts:18822-18831`).
    let thread_id = envelope["threadId"].as_str().expect("a thread id");

    assert!(
        thread_id.starts_with("thread-"),
        "the minted conversation: {thread_id}"
    );

    let threads = fixture.threads(&id);
    let child = threads
        .iter()
        .find(|(thread, _, _, _)| thread == thread_id)
        .expect("the child conversation exists");

    assert_eq!(child.1, "host");
    assert!(
        child.2.is_some(),
        "the child thread is owned by the caller's conversation"
    );

    // The ledger row: the child registered as a DELEGATION with the parent pair threaded through.
    let rows = fixture.ledger_rows(&id, "general");
    let row = rows
        .iter()
        .find(|row| row["parentCallId"] == json!("call-1"))
        .expect("the delegation's own row");

    assert_eq!(row["kind"], json!("delegation"));
    assert_eq!(row["status"], json!("completed"));
    assert_eq!(row["content"], json!("child-answer"));
}

#[tokio::test]
async fn the_delegated_child_turn_carries_the_parent_run_options() {
    let (base, provider) = provider(vec![
        (
            "parent-prompt",
            vec![
                tool_turn(
                    "call-1",
                    "delegate",
                    "{\"agent\":\"general\",\"input\":\"child-brief\",\"async\":true}",
                ),
                answered("waiting"),
                answered("done"),
            ],
        ),
        ("child-brief", vec![answered("child-answer")]),
    ])
    .await;
    let fixture = Fixture::new("delegate-options", base, provider).await;
    let id = fixture.session("instruct").await;
    let options = typecrate_harness::contract::RunOptions {
        run: Some("run-parent".to_owned()),
        lease: Some("lease-parent".to_owned()),
        remote_tools: vec![typecrate_harness::contract::ToolDecl {
            name: "story_tool".to_owned(),
            description: "remote child tool".to_owned(),
            parameters: Some(json!({"type":"object"})),
        }],
        ..Default::default()
    };
    let receipt = fixture
        .store
        .submit_queued(
            &id,
            SubmitTaskRequest {
                run_options: Some(options.clone()),
                input: "parent-prompt".to_owned(),
                attachments: Vec::new(),
                references: Vec::new(),
                thread_id: None,
            },
        )
        .await
        .expect("the parent submit");
    fixture
        .wait_turn(&id, &receipt.turn_id, SessionTurnStatus::Done)
        .await;

    let child = {
        let inner = fixture.store.lock();
        let state = inner.session(&id).expect("the session");
        state
            .turns
            .values()
            .find(|turn| turn.record.prompt == "child-brief")
            .expect("the delegated child turn")
            .record
            .clone()
    };
    assert_eq!(
        typecrate_harness::run_options::from_turn(&child),
        Some(options)
    );
}

#[tokio::test]
async fn the_lone_delegate_refinement_resolves_a_lone_call_sync() {
    let (base, provider) = provider(vec![
        (
            "parent-prompt",
            vec![
                tool_turn(
                    "call-1",
                    "delegate",
                    "{\"agent\":\"general\",\"input\":\"child-brief\"}",
                ),
                answered("done"),
            ],
        ),
        ("child-brief", vec![answered("child-answer")]),
    ])
    .await;

    let fixture = Fixture::new("lone", base, Arc::clone(&provider)).await;
    let id = fixture.session("instruct").await;
    let turn_id = fixture.submit(&id, "parent-prompt").await;

    fixture
        .wait_turn(&id, &turn_id, SessionTurnStatus::Done)
        .await;

    // The refinement: ONE follow-up request, carrying the REAL result — no placeholder
    // round-trip (`harness.ts:13428-13440`).
    assert_eq!(
        fixture.request_count("parent-prompt"),
        2,
        "the lone delegate costs one follow-up request, not a placeholder turn"
    );

    let envelope = fixture.tool_result_in("parent-prompt", 2, "call-1");

    assert_eq!(envelope["agent"], json!("general"));
    assert_eq!(envelope["content"], json!("child-answer"));
    assert_eq!(envelope["status"], json!("completed"));
}

#[tokio::test]
async fn two_delegates_keep_the_async_fanout() {
    let (base, provider) = provider(vec![
        (
            "parent-prompt",
            vec![
                stream(&[json!({"choices": [{
                    "delta": {"tool_calls": [
                        {"index": 0, "id": "call-1", "type": "function",
                         "function": {"name": "delegate",
                          "arguments": "{\"agent\":\"general\",\"input\":\"brief-a\"}"}},
                        {"index": 1, "id": "call-2", "type": "function",
                         "function": {"name": "delegate",
                          "arguments": "{\"agent\":\"general\",\"input\":\"brief-b\"}"}},
                    ]},
                    "finish_reason": "tool_calls",
                }]})]),
                answered("waiting"),
                answered("done"),
            ],
        ),
        ("brief-a", vec![answered("answer-a")]),
        ("brief-b", vec![answered("answer-b")]),
    ])
    .await;
    // STAGGERED children: both are slower than the interim request (so it lands with BOTH
    // placeholders), and the first settles clearly before the second — the wake ordering the
    // test pins below is a real sequence, not a coin-flip on two equal delays.
    provider
        .delays
        .lock()
        .expect("the delay lock")
        .push(("brief-a".to_owned(), 1, 50));
    provider
        .delays
        .lock()
        .expect("the delay lock")
        .push(("brief-b".to_owned(), 1, 250));

    let fixture = Fixture::new("fanout", base, Arc::clone(&provider)).await;
    let id = fixture.session("instruct").await;
    let turn_id = fixture.submit(&id, "parent-prompt").await;

    fixture
        .wait_turn(&id, &turn_id, SessionTurnStatus::Done)
        .await;

    // THE INTERIM REQUEST: two pending placeholders (the count gated the refinement OFF).
    let interim = fixture.captured("parent-prompt")[1].clone();
    let placeholders: Vec<Value> = interim
        .get("messages")
        .and_then(Value::as_array)
        .and_then(|messages| {
            messages
                .iter()
                .filter(|message| {
                    message.get("role").and_then(Value::as_str) == Some("tool")
                        && serde_json::from_str::<Value>(
                            message["content"].as_str().unwrap_or_default(),
                        )
                        .is_ok_and(|parsed| parsed["status"] == json!("pending"))
                })
                .map(|message| {
                    serde_json::from_str(message["content"].as_str().unwrap_or_default())
                        .expect("a placeholder parses")
                })
                .collect()
        })
        .unwrap_or_default();

    assert_eq!(placeholders.len(), 2);
    assert_eq!(placeholders[0]["callId"], json!("call-1"));
    assert_eq!(placeholders[1]["callId"], json!("call-2"));

    // THE COMPLETIONS: each settle wakes the parked parent ON ITS OWN — request 3 is the first
    // child's wake (the real envelope beside the SECOND call's placeholder), request 4 is the
    // last child's wake, by which point both real envelopes are committed.
    assert_eq!(fixture.request_count("parent-prompt"), 4);

    let third = fixture.tool_result_in("parent-prompt", 3, "call-1");
    let pending = fixture.tool_result_in("parent-prompt", 3, "call-2");

    assert_eq!(third["content"], json!("answer-a"));
    assert_eq!(pending["status"], json!("pending"));

    let first = fixture.tool_result_in("parent-prompt", 4, "call-1");
    let second = fixture.tool_result_in("parent-prompt", 4, "call-2");

    assert_eq!(first["content"], json!("answer-a"));
    assert_eq!(second["content"], json!("answer-b"));
    assert_eq!(first["status"], json!("completed"));
    assert_eq!(second["status"], json!("completed"));
}

// ---------------------------------------------------------------------------
// THE THREAD SHAPES
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_threadless_caller_reenters_the_targets_default_conversation() {
    let (base, provider) = provider(vec![("child-brief", vec![answered("child-answer")])]).await;
    let fixture = Fixture::new("default-thread", base, provider).await;
    let id = fixture.session("instruct").await;

    let outcome = fixture
        .door(
            &id,
            "delegate",
            json!({ "agent": "general", "input": "child-brief" }),
        )
        .await;

    assert!(outcome.ok, "{outcome:?}");

    let document: Value = serde_json::from_str(&outcome.content).expect("the envelope");
    let thread_id = document["threadId"].as_str().expect("a thread id");

    // A threadless caller (the manual door) re-enters the target's DEFAULT conversation
    // (`harness.ts:18833-18840`): the conversation's ID IS `agent:<name>` — the T28/W14a
    // fix made the resolver's creation leg materialize through `ensure_agent_thread` (the
    // `thread-<n>`-with-`agent:<name>`-label shape it pinned before was the latent
    // inconsistency: an ordinal row LABELED with the default's address, not the default
    // itself). The label is the allocator's canonical one for the agent (`GL1`).
    assert_eq!(
        thread_id, "agent:general",
        "the default conversation, by its own address"
    );

    let threads = fixture.threads(&id);
    let child = threads
        .iter()
        .find(|(thread, _, _, _)| thread == thread_id)
        .expect("the child conversation exists");

    assert_eq!(child.1, "agent", "the default conversation's origin");
    assert!(
        child.2.is_none(),
        "the default conversation carries no owner"
    );
    assert_eq!(child.3.as_deref(), Some("GL1"), "its label");
}

// ---------------------------------------------------------------------------
// THE ENVELOPE
// ---------------------------------------------------------------------------

/// Issue 0019's payment seam (`owedAccountOf`, `harness.ts:13009-13060`), read through the
/// store's own `AgentRuns` implementation: `owed_child` finds the child row by the pair the
/// child stamped, and `owed_account` rebuilds the delegate envelope from the SETTLED row at
/// the default page width — the account a dropped delivery would be paid with. The register's
/// mechanics (idempotence, take-once) are pinned in `src/turn.rs`'s own test module.
#[tokio::test]
async fn the_owed_accounts_payment_reads_resolve_the_child_row_by_value_and_pair() {
    let (base, provider) = provider(vec![
        (
            "parent-prompt",
            vec![
                tool_turn(
                    "call-1",
                    "delegate",
                    "{\"agent\":\"general\",\"input\":\"child-brief\"}",
                ),
                answered("done"),
            ],
        ),
        ("child-brief", vec![answered("child-answer")]),
    ])
    .await;
    let fixture = Fixture::new("owed-payment", base, provider).await;
    let id = fixture.session("instruct").await;
    let turn_id = fixture.submit(&id, "parent-prompt").await;
    fixture
        .wait_turn(&id, &turn_id, SessionTurnStatus::Done)
        .await;

    let runs = typecrate_harness::store::session::SessionAgentRuns::new(&fixture.store, &id);

    // The probe: the run's scope + the call find the child's row, with its conversation.
    let child = runs
        .owed_child(&turn_id, "call-1")
        .expect("the pair finds the delegation's row");
    assert!(
        !child.0.is_empty(),
        "the child's invocation id is the row's own"
    );

    // The account: the settled row rebuilt as the envelope the live delivery would have
    // inserted — the same keys the async-flow test pins for the LIVE path, minus the
    // release's `callCancelled` and a completed child's `error`.
    let account = runs
        .owed_account(&child.0, &turn_id, "call-1")
        .expect("the settled child owes an account");
    let envelope: Value = serde_json::from_str(&account).expect("the account is the envelope");

    assert_eq!(envelope["agent"], json!("general"));
    assert_eq!(envelope["content"], json!("child-answer"));
    assert_eq!(envelope["contentLength"], json!(12));
    assert_eq!(envelope["offset"], json!(0));
    assert_eq!(envelope["limit"], json!(8000));
    assert_eq!(envelope["truncated"], json!(false));
    assert!(envelope.get("nextOffset").is_none());
    assert_eq!(envelope["status"], json!("completed"));
    assert_eq!(envelope["invocationId"], json!(child.0));
    assert_eq!(envelope["threadId"], json!(child.1));
    assert!(
        envelope.get("callCancelled").is_none(),
        "the account is not a release"
    );
    assert!(
        envelope.get("error").is_none(),
        "a completed child carries no error"
    );
}

#[tokio::test]
async fn the_envelope_pages_truncates_and_reports_the_clamp_past_the_schema_gate() {
    let (base, provider) =
        provider(vec![("child-brief", vec![answered("0123456789ABCDEF")])]).await;
    let fixture = Fixture::new("paging", base, provider).await;
    let id = fixture.session("instruct").await;

    // PAGING + TRUNCATION: `maxChars: 10` pages the 16-unit answer and points at the rest.
    let paged = fixture
        .door(
            &id,
            "delegate",
            json!({ "agent": "general", "input": "child-brief", "maxChars": 10 }),
        )
        .await;

    assert!(paged.ok, "{paged:?}");

    let document: Value = serde_json::from_str(&paged.content).expect("the envelope");

    assert_eq!(document["content"], json!("0123456789"));
    assert_eq!(document["contentLength"], json!(16));
    assert_eq!(document["offset"], json!(0));
    assert_eq!(document["limit"], json!(10));
    assert_eq!(document["truncated"], json!(true));
    assert_eq!(document["nextOffset"], json!(10));
    // The identity keys ride when the ledger row is observable.
    assert_eq!(document["status"], json!("completed"));
    assert!(document["invocationId"].is_string());
    assert!(document["threadId"].is_string());

    // THE CLAMP: the schema gate refuses an over-ceiling request on the model path (TS's rule —
    // only the host path sees the clamp), and the DOOR function itself raises the flag+note.
    let refused = fixture
        .door(
            &id,
            "delegate",
            json!({ "agent": "general", "input": "child-brief", "maxChars": 9000 }),
        )
        .await;

    assert!(!refused.ok);
    assert!(
        refused.content.contains("must be at most 8000"),
        "the declared schema bounds the page: {}",
        refused.content
    );

    let ctx = fixture.ctx_for(
        &id,
        AgentIdentity {
            name: "instruct".to_owned(),
            rank: AgentRank::A,
            model: String::new(),
            lineage: Vec::new(),
            branch: None,
        },
        "delegate",
        json!({ "agent": "general", "input": "child-brief", "maxChars": 9000 }),
    );
    let clamped = typecrate_harness::tools::delegate::run(&ctx)
        .await
        .expect("the host path clamps, loudly");
    let document: Value = serde_json::from_str(&clamped.to_string()).expect("the envelope");

    assert_eq!(document["limit"], json!(8000));
    assert_eq!(document["maxCharsClamped"], json!(true));
    assert_eq!(
        document["note"],
        json!(
            "Requested maxChars 9000 is above the 8000-character page ceiling; this page uses 8000."
        )
    );
}

// ---------------------------------------------------------------------------
// THE SCOPE ALLOWLIST
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_scope_allowlist_gates_the_children_launches_and_declarations() {
    let (base, provider) = provider(vec![
        (
            "child-brief",
            vec![
                tool_turn("c-1", "glob", "{\"pattern\":\"*\"}"),
                tool_turn("c-2", "toolRequest", "{\"regex\":\"^read$\"}"),
                answered("scoped-done"),
            ],
        ),
        (
            "empty-brief",
            vec![
                tool_turn("e-1", "read", "{\"path\":\"README.md\"}"),
                answered("empty-done"),
            ],
        ),
    ])
    .await;

    let fixture = Fixture::new("scope", base, provider).await;
    let id = fixture.session("instruct").await;

    // THE GATE: `glob` is outside `["read"]` and answers the scope sentence inline; `toolRequest`
    // ALWAYS survives (the escape hatch); the child then answers.
    let scoped = fixture
        .door(
            &id,
            "delegate",
            json!({
                "agent": "general",
                "input": "child-brief",
                "scope": { "tools": ["read"] },
            }),
        )
        .await;

    assert!(scoped.ok, "{scoped:?}");

    let document: Value = serde_json::from_str(&scoped.content).expect("the envelope");

    assert_eq!(document["content"], json!("scoped-done"));

    // The child's OWN requests show the gate and the declaration-side filter.
    let first = fixture.captured("child-brief")[0].clone();
    let tools: Vec<String> = first
        .get("tools")
        .and_then(Value::as_array)
        .map(|tools| {
            tools
                .iter()
                .filter_map(|tool| tool["function"]["name"].as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();

    assert_eq!(
        tools,
        vec![
            "toolRequest".to_owned(),
            "threadFork".to_owned(),
            "threadSend".to_owned(),
            "read".to_owned(),
        ],
        "the scoped child keeps its allowlist, the escape hatch, and reserved native controls"
    );

    let refusal = {
        let second = fixture.captured("child-brief")[1].clone();

        second
            .get("messages")
            .and_then(Value::as_array)
            .and_then(|messages| {
                messages.iter().find(|message| {
                    message.get("role").and_then(Value::as_str) == Some("tool")
                        && message.get("tool_call_id").and_then(Value::as_str) == Some("c-1")
                })
            })
            .and_then(|message| message["content"].as_str().map(str::to_owned))
            .expect("the scope refusal is paired")
    };

    assert_eq!(
        refusal,
        "Tool \"glob\" is outside this run's scope. Allowed: read."
    );

    // The toolRequest call RAN (its result is the discovery document, not a refusal). It is
    // paired in the THIRD request (the one after the toolRequest round).
    let third = fixture.captured("child-brief")[2].clone();
    let discovery = third
        .get("messages")
        .and_then(Value::as_array)
        .and_then(|messages| {
            messages.iter().find(|message| {
                message.get("role").and_then(Value::as_str) == Some("tool")
                    && message.get("tool_call_id").and_then(Value::as_str) == Some("c-2")
            })
        })
        .and_then(|message| message["content"].as_str().map(str::to_owned))
        .expect("the toolRequest result is paired");

    assert!(
        discovery.contains("\"matched\""),
        "the escape hatch ran: {discovery}"
    );

    // THE EMPTY ARRAY: no tools at all — the refusal says `none`.
    let empty = fixture
        .door(
            &id,
            "delegate",
            json!({
                "agent": "general",
                "input": "empty-brief",
                "scope": { "tools": [] },
            }),
        )
        .await;

    assert!(empty.ok, "{empty:?}");

    let document: Value = serde_json::from_str(&empty.content).expect("the envelope");

    assert_eq!(document["content"], json!("empty-done"));

    let second = fixture.captured("empty-brief")[1].clone();
    let refusal = second
        .get("messages")
        .and_then(Value::as_array)
        .and_then(|messages| {
            messages.iter().find(|message| {
                message.get("role").and_then(Value::as_str) == Some("tool")
                    && message.get("tool_call_id").and_then(Value::as_str) == Some("e-1")
            })
        })
        .and_then(|message| message["content"].as_str().map(str::to_owned))
        .expect("the scope refusal is paired");

    assert_eq!(
        refusal,
        "Tool \"read\" is outside this run's scope. Allowed: none."
    );
}

#[tokio::test]
async fn unresolvable_scope_names_raise_the_dispatch_note() {
    let (base, provider) = provider(vec![("child-brief", vec![answered("child-answer")])]).await;
    let fixture = Fixture::new("notes", base, provider).await;
    let id = fixture.session("instruct").await;

    let outcome = fixture
        .door(
            &id,
            "delegate",
            json!({
                "agent": "general",
                "input": "child-brief",
                "scope": { "tools": ["read", "nope"] },
            }),
        )
        .await;

    assert!(outcome.ok, "{outcome:?}");

    let document: Value = serde_json::from_str(&outcome.content).expect("the envelope");
    let notes = document["notes"].as_array().expect("the note");

    assert_eq!(notes.len(), 1);
    assert_eq!(
        notes[0],
        json!(
            "scope.tools named \"nope\": this harness has no tool by that name, so nothing is \
               granted for it. The child's scope is the names that do resolve: read. Check the \
               spelling against the toolRequest catalogue."
        )
    );
}

// ---------------------------------------------------------------------------
// THE toolCancel RELEASE
// ---------------------------------------------------------------------------

#[tokio::test]
async fn tool_cancel_of_a_live_delegate_delivers_the_terminal_envelope() {
    // The chain: the entry delegates to `general`; `general` launches an ASYNC delegate to a
    // session-bound Rank C `junior` (the explicit switch keeps the refinement off), commits
    // "half-done" as a tool-free parked turn, and the entry then cancels the delegation call.
    // The cascade settles `general`'s row CANCELLED with its forensic pair, and the released
    // call's tool message carries the terminal envelope with `callCancelled: true`.
    let (base, provider) = provider(vec![
        (
            "parent-prompt",
            vec![
                tool_turn(
                    "call-1",
                    "delegate",
                    "{\"agent\":\"general\",\"input\":\"child-brief\",\"async\":true}",
                ),
                tool_turn("call-9", "toolCancel", "{\"callId\":\"call-1\"}"),
                answered("done"),
            ],
        ),
        (
            "child-brief",
            vec![
                tool_turn(
                    "c-call-1",
                    "delegate",
                    "{\"agent\":\"junior\",\"input\":\"junior-brief\",\"async\":true}",
                ),
                answered("half-done"),
            ],
        ),
        ("junior-brief", vec![answered("junior-answer")]),
    ])
    .await;
    // The hold makes the ordering deterministic: the entry's toolCancel request is held until
    // `general`'s child has served its parked turn (the ready-setter fires just before the
    // commit boundary).
    provider
        .holds
        .lock()
        .expect("the hold lock")
        .push(("parent-prompt".to_owned(), 2));
    provider
        .readies
        .lock()
        .expect("the ready lock")
        .push(("child-brief".to_owned(), 2, 30));
    // `junior` answers slowly, so `general` is still parked on its async delegate when the
    // cancel lands — the row settles CANCELLED with its forensic pair, never completed.
    provider
        .delays
        .lock()
        .expect("the delay lock")
        .push(("junior-brief".to_owned(), 1, 250));

    let fixture = Fixture::new("release", base, Arc::clone(&provider)).await;
    let id = fixture.session("instruct").await;

    // THE RANK C BINDING: `junior` joins the roster at Rank C so `general` (B) may delegate to it.
    fixture
        .store
        .create_session_agent(
            &id,
            &json!({ "name": "junior", "profile": "general", "rank": "C" }),
        )
        .await
        .expect("the session binding is accepted");

    let turn_id = fixture.submit(&id, "parent-prompt").await;

    fixture
        .wait_turn(&id, &turn_id, SessionTurnStatus::Done)
        .await;

    // THE RELEASED ENVELOPE: the terminal facts of the stopped child, plus the release marker.
    let envelope = fixture.tool_result_in("parent-prompt", 3, "call-1");

    assert_eq!(envelope["callCancelled"], json!(true));
    assert_eq!(envelope["status"], json!("cancelled"));
    assert_eq!(
        envelope["error"],
        json!("Delegation to \"general\" was cancelled by the caller before the call returned.")
    );
    assert_eq!(envelope["content"], json!("half-done"));
    assert_eq!(envelope["contentLength"], json!(9));
    assert_eq!(envelope["partialContent"], json!("half-done"));
    assert_eq!(envelope["cancelledAtMessage"], json!(2));
    assert_eq!(
        envelope["toolActivity"],
        json!({ "calls": 1, "settled": 0, "byName": [{ "name": "delegate", "calls": 1 }], "truncated": false })
    );
    assert_eq!(envelope["agent"], json!("general"));
    assert!(envelope["invocationId"].is_string());
    assert!(envelope["threadId"].is_string());

    // THE LEDGER ROW settled CANCELLED with the parent pair threaded through.
    let rows = fixture.ledger_rows(&id, "general");
    let row = rows
        .iter()
        .find(|row| row["parentCallId"] == json!("call-1"))
        .expect("the delegation's own row");

    assert_eq!(row["kind"], json!("delegation"));
    assert_eq!(row["status"], json!("cancelled"));
    assert_eq!(row["partialContent"], json!("half-done"));
    assert_eq!(row["cancelledAtMessage"], json!(2));
}

#[tokio::test(flavor = "multi_thread")]
async fn delete_releases_a_queued_child_and_the_live_action_request() {
    let question = json!({
        "question": "Delete this session?",
        "recommended": "yes",
        "options": [{"id": "yes", "label": "Yes"}, {"id": "no", "label": "No"}],
        "async": true,
    });
    let question_text = question.to_string();
    let (base, provider) = provider(vec![
        (
            "root-delete",
            vec![tool_turn("ask-delete", "actionRequest", &question_text)],
        ),
        ("child-delete", vec![answered("child answer")]),
    ])
    .await;
    let fixture = Fixture::new("delete-lifecycle", base, provider).await;
    let id = fixture.session("instruct").await;

    // Put the root and the delegated child on the SAME default-agent lane. The root parks on an
    // actionRequest while the child remains queued behind it.
    let thread_id = {
        let mut inner = fixture.store.lock();
        let state = inner.session_mut(&id).expect("the fixture session");
        state
            .resolve_thread(None, "instruct")
            .expect("the default thread")
    };
    let root = fixture
        .store
        .submit_queued(
            &id,
            SubmitTaskRequest {
                run_options: None,
                input: "root-delete".to_owned(),
                attachments: Vec::new(),
                references: Vec::new(),
                thread_id: Some(thread_id.clone()),
            },
        )
        .await
        .expect("the root turn is accepted");

    let request_id = fixture
        .wait_until("the root action request to open", || {
            let inner = fixture.store.lock();
            let state = inner.session(&id)?;
            state
                .pending_actions
                .iter()
                .find(|entry| entry.is_live())
                .map(|entry| entry.request.request_id.clone())
        })
        .await;

    let (closed_tx, mut closed_rx) = tokio::sync::mpsc::unbounded_channel();
    let closed_session = id.clone();
    let _subscription = fixture.store.hub().subscribe(Arc::new(
        move |event: &typecrate_harness::events::HubEvent| {
            if event.kind == "action.closed"
                && event.session_id.as_deref() == Some(closed_session.as_str())
            {
                let _ = closed_tx.send(event.payload.clone());
            }
        },
    ));

    let root_token = {
        let inner = fixture.store.lock();
        let state = inner.session(&id).expect("the root session");
        state
            .active
            .iter()
            .find(|run| run.turn_id == root.turn_id)
            .expect("the root is live")
            .cancel
            .clone()
    };
    let host = Arc::new(store::turns::SessionDelegationHost::new(
        &fixture.store,
        &id,
    ));
    let board = typecrate_harness::scheduler::RunBoard::new();
    let (done_tx, done_rx) = tokio::sync::oneshot::channel();
    let child_host = Arc::clone(&host);
    let child_thread = thread_id.clone();
    let child_scope = root.turn_id.clone();

    board
        .board
        .schedule(
            typecrate_harness::scheduler::ScheduleSpec {
                scope: root.turn_id.clone(),
                agent: "instruct".to_owned(),
                call_id: "delegate-delete".to_owned(),
                name: "delegate".to_owned(),
                parent: Some(root_token),
            },
            move |signal| {
                let host = Arc::clone(&child_host);
                let request = DelegationRequest {
                    target: "instruct".to_owned(),
                    input: "child-delete".to_owned(),
                    limit: 4_096,
                    timeout_ms: None,
                    max_turns: None,
                    scope_tools: None,
                    caller_thread_id: child_thread.clone(),
                    parent_call_id: "call-delete".to_owned(),
                    parent_scope: child_scope.clone(),
                    lineage: Vec::new(),
                    caller_agent: String::new(),
                    depth: 0,
                    signal,
                };

                async move {
                    let result = host.run_child(request).await;
                    let _ = done_tx.send(result);
                    Ok::<(), String>(())
                }
            },
            |_| {},
        )
        .expect("the delegated child is scheduled");

    let child_turn_id = fixture
        .wait_until("the delegated child to queue behind the root", || {
            let inner = fixture.store.lock();
            let state = inner.session(&id)?;
            state
                .turns
                .values()
                .find(|turn| turn.record.prompt == "child-delete")
                .map(|turn| turn.record.id.clone())
        })
        .await;
    assert_eq!(fixture.request_count("child-delete"), 0);

    fixture
        .store
        .delete_session(&id)
        .await
        .expect("the session deletes with live work");

    let closed = tokio::time::timeout(Duration::from_secs(2), closed_rx.recv())
        .await
        .expect("DELETE closes the live action request")
        .expect("the action.closed frame");
    assert_eq!(
        closed,
        json!({"action_closed": {"request_id": request_id, "reason": "expired"}})
    );

    let child = tokio::time::timeout(Duration::from_secs(2), done_rx)
        .await
        .expect("the queued delegated scheduler body finishes after DELETE")
        .expect("the delegated body reports its result");
    match child {
        Err(error) => assert_eq!(
            error,
            "Delegation to \"instruct\" did not start: its turn was released before it ran."
        ),
        Ok(_) => panic!("the deleted child must not produce an outcome"),
    }

    assert!(fixture.store.lock().session(&id).is_none());
    assert!(store::turns::release_action_requests_for_call(&root.turn_id).is_empty());
    assert!(store::turns::release_action_requests_for_call(&child_turn_id).is_empty());

    // The old host cannot write into a missing session or recreate it as a side effect.
    let late = host
        .run_child(DelegationRequest {
            target: "instruct".to_owned(),
            input: "late-delete".to_owned(),
            limit: 4_096,
            timeout_ms: None,
            max_turns: None,
            scope_tools: None,
            caller_thread_id: thread_id,
            parent_call_id: "late-delete".to_owned(),
            parent_scope: root.turn_id,
            lineage: Vec::new(),
            caller_agent: String::new(),
            depth: 0,
            signal: CancellationToken::new(),
        })
        .await;
    assert!(
        matches!(late, Err(error) if error == format!("Session \"{id}\" is no longer available, so the delegation cannot run."))
    );
    assert!(fixture.store.lock().session(&id).is_none());
}
