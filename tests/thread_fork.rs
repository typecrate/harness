//! The W7b/T16 wave: the `threadFork` door, the branch runtime, and the fork map.
//!
//! WHAT THIS FILE PINS (the acceptance criteria, one test each)
//! -------------------------------------------------------------
//!   * THE CLONE: the branch reads the caller's COMMITTED transcript at the request instant —
//!     the pending `threadFork` call becomes the self-call placeholder, the tool ids are
//!     remapped (`call_branch-N_<n>`), the branch mints as a RUNNING `branch-N` thread row
//!     owned by the requester's conversation, and the branch actor carries the SAME rank;
//!   * THE DETACHED LAUNCH: the parent turn completes with the pending placeholder (the
//!     requester is never held), the branch settles later, and the `{branchId, threadId,
//!     content}` envelope delivers in the call-order slot with BOTH ids the same `branch-N`;
//!   * THE TIMEOUT: a finite bound expiry delivers the FAILED result naming the branch + the
//!     ~240-char preview (pair-safe clipped when it runs over); no bound is unbounded;
//!   * THE OVER-CAP ANSWER: past the 32768 delivery cap the envelope is refused WHOLE (the
//!     retained-handle sentence names the branch) while the branch record keeps the full text;
//!   * THE CONCURRENCY GATE + THE LEDGER: past `maxConcurrent` live branches the fork is
//!     refused with the slot sentence; the record ledger prunes oldest-first past its bound;
//!   * THE `toolCancel` BRANCH ARM: a `branch-N` address resolves through the fork map, the
//!     receipt echoes the proven ids, and the cancelled delivery carries the fork sentence;
//!   * THE BATCH POLICY: the default never joins (placeholder round-trip); an explicit
//!     `async: false` joins the batch (one follow-up carrying the envelope);
//!   * THE BRANCH-WRITE REFUSAL: a branch-origin `delegate` with family writes off refuses
//!     BEFORE any child run; `allowFamilyWrites: true` opens the door;
//!   * THE DEPTH GATE: nesting stops at two levels — the third fork is refused;
//!   * THE REGISTRY DOOR: a manual call answers the baseline entry's own throw.
//!
//! EVERY EXPECTATION IS TAKEN FROM THE TYPESCRIPT SOURCE OF RECORD - `engine/harness.ts`
//! (`launchThreadFork` :14552-14890, `armWallClock` :1044-1067, the failed/cancelled delivery
//! sentences :12663-12716, `branchCallIds` :13959-14000, `branchWriteRefusalFor` :9519-9560),
//! `engine/core/branch.ts` (the bounds, the placeholders, the materializer) and
//! `engine/tools/runtime/threadFork.tool.ts` — never from an observed Rust output.
//! Clock-derived figures are the one honest exception.

use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::Response;
use serde_json::{Value, json};

use typecrate_harness::agents::AgentCatalogue;
use typecrate_harness::config::HarnessRuntimeSettings;
use typecrate_harness::contract::{CreateSessionRequest, SessionTurnStatus, SubmitTaskRequest};
use typecrate_harness::events::EventHub;
use typecrate_harness::ports::{ToolExecOutcome, ToolRuntime, TurnExecutor};
use typecrate_harness::projector::TurnProjectorFactory;
use typecrate_harness::registry::HarnessRegistry;
use typecrate_harness::store::actions::StoreTaskHost;
use typecrate_harness::store::session::{BranchRecord, prune_branch_records};
use typecrate_harness::store::{self, Store, StoreConfig};
use typecrate_harness::tools::settings::ToolSettings;
use typecrate_harness::tools::{Options, ToolRegistry, web::WebKeys};
use typecrate_harness::turn;

// ---------------------------------------------------------------------------
// The scripted provider: the `tests/delegate.rs` scaffold (per-key scripts, request counting,
// capture, serve delay, hold-until-ready gate and ready-setter).
// ---------------------------------------------------------------------------

#[derive(Clone)]
enum Answer {
    Stream(String),
}

struct Provider {
    scripts: Mutex<HashMap<String, VecDeque<Answer>>>,
    seen: Mutex<HashMap<String, usize>>,
    captured: Mutex<Vec<(String, usize, Value)>>,
    delays: Mutex<Vec<(String, usize, u64)>>,
    holds: Mutex<Vec<(String, usize)>>,
    readies: Mutex<Vec<(String, usize, u64)>>,
    child_ready: AtomicBool,
    served: AtomicUsize,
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
        .expect("the delay lock")
        .iter()
        .any(|(delay_key, number, _)| *delay_key == key && *number == request_number);

    if delayed {
        let delay = state
            .delays
            .lock()
            .expect("the delay lock")
            .iter()
            .find(|(delay_key, number, _)| *delay_key == key && *number == request_number)
            .map(|(_, _, ms)| *ms)
            .unwrap_or(0);

        tokio::time::sleep(Duration::from_millis(delay)).await;
    }

    let held = state
        .holds
        .lock()
        .expect("the hold lock")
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
        .expect("the ready lock")
        .iter()
        .find(|(ready_key, number, _)| *ready_key == key && *number == request_number)
        .map(|(_, _, ms)| *ms);

    if let Some(delay) = ready {
        tokio::time::sleep(Duration::from_millis(delay)).await;
        state.child_ready.store(true, Ordering::SeqCst);
    }

    let (status, body_text) = state.next(&key);
    state.served.fetch_add(1, Ordering::SeqCst);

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
    tool_turn_multi(&[(id, name, arguments)])
}

/// One assistant turn that commits TEXT alongside a tool call: the text stays committed (the
/// partial a stalled run later reports) and the run keeps going through the tool round.
fn tool_turn_with_text(text: &str, id: &str, name: &str, arguments: &str) -> Answer {
    stream(&[json!({"choices": [{
        "delta": {
            "content": text,
            "tool_calls": [{
                "index": 0,
                "id": id,
                "type": "function",
                "function": {"name": name, "arguments": arguments},
            }],
        },
        "finish_reason": "tool_calls",
    }]})])
}

/// One assistant turn carrying SEVERAL tool calls (the concurrency test's four forks in one
/// message), in call order.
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
        served: AtomicUsize::new(0),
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
// The fixture: the REAL store over the REAL turn executor (the fork flow needs the lane pump,
// the branch ledger and the delivery channel — `tests/delegate.rs`'s scaffold).
// ---------------------------------------------------------------------------

static FIXTURE: AtomicUsize = AtomicUsize::new(0);

/// One session thread row projected for the pins: `(id, origin, owner, label, status)`.
type ThreadRow = (String, String, Option<String>, Option<String>, String);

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
            .join("typecrate-thread-fork")
            .join(format!("{}-{sequence}-{name}", std::process::id()));

        let _ = std::fs::remove_dir_all(&directory);
        std::fs::create_dir_all(&directory).expect("a fixture directory is creatable");

        let settings = HarnessRuntimeSettings {
            base_url: base.clone(),
            api_key: String::new(),
            model: "w7b/model".to_owned(),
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
                    model: "w7b/model".to_owned(),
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
                title: Some("thread-fork".to_owned()),
                settings: None,
            })
            .await
            .expect("a shipped preset creates a session");

        response["session"]["id"]
            .as_str()
            .expect("the created session names its id")
            .to_owned()
    }

    /// One queued threadless submit; the receipt's turn id.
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

    /// One queued submit ON a named conversation (the owner-linkage pins).
    async fn submit_on(&self, id: &str, thread_id: &str, prompt: &str) -> String {
        let receipt = self
            .store
            .submit_task(
                id,
                SubmitTaskRequest {
                    run_options: None,
                    input: prompt.to_owned(),
                    attachments: Vec::new(),
                    references: Vec::new(),
                    thread_id: Some(thread_id.to_owned()),
                },
            )
            .await
            .expect("the submit is accepted");

        serde_json::from_value::<typecrate_harness::contract::TaskReceipt>(receipt)
            .expect("a submit answer is a receipt")
            .turn_id
    }

    /// A fresh conversation of the session; its id.
    async fn thread(&self, id: &str) -> String {
        let (thread, _revision) = self
            .store
            .create_thread(id, &json!({}))
            .await
            .expect("a thread is creatable");

        thread["thread"]["id"]
            .as_str()
            .expect("the thread row carries an id")
            .to_owned()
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
            let inner = self.store.lock();
            let state = inner.session(id).expect("the fixture session");

            (state
                .turn(turn_id)
                .is_some_and(|turn| turn.record.status == status))
            .then_some(())
        })
        .await;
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

    /// The raw tool message TEXT of one call inside one captured request.
    fn tool_text_in(&self, key: &str, request_number: usize, call_id: &str) -> String {
        let body = &self.captured(key)[request_number - 1];

        body.get("messages")
            .and_then(Value::as_array)
            .and_then(|messages| {
                messages.iter().find(|message| {
                    message.get("role").and_then(Value::as_str) == Some("tool")
                        && message.get("tool_call_id").and_then(Value::as_str) == Some(call_id)
                })
            })
            .and_then(|message| message["content"].as_str().map(str::to_owned))
            .unwrap_or_default()
    }

    /// The FIRST tool message text for one call across every captured request, skipping the
    /// request-only pending placeholder (the race-free read for deliveries whose request slot
    /// depends on settle timing).
    fn any_tool_text(&self, key: &str, call_id: &str) -> String {
        for body in self.captured(key) {
            for message in body["messages"].as_array().into_iter().flatten() {
                if message.get("role").and_then(Value::as_str) != Some("tool") {
                    continue;
                }

                if message.get("tool_call_id").and_then(Value::as_str) != Some(call_id) {
                    continue;
                }

                let Some(text) = message["content"].as_str() else {
                    continue;
                };

                let is_placeholder = serde_json::from_str::<Value>(text).is_ok_and(|value| {
                    value.get("status").and_then(Value::as_str) == Some("pending")
                });

                if !is_placeholder {
                    return text.to_owned();
                }
            }
        }

        String::new()
    }

    /// The FIRST non-placeholder tool message for one call across every captured request.
    fn any_tool_json(&self, key: &str, call_id: &str) -> Value {
        for body in self.captured(key) {
            let Some(message) =
                body.get("messages")
                    .and_then(Value::as_array)
                    .and_then(|messages| {
                        messages.iter().find(|message| {
                            message.get("role").and_then(Value::as_str) == Some("tool")
                                && message.get("tool_call_id").and_then(Value::as_str)
                                    == Some(call_id)
                        })
                    })
            else {
                continue;
            };

            let Ok(value) =
                serde_json::from_str::<Value>(message["content"].as_str().unwrap_or_default())
            else {
                continue;
            };

            if value.get("status").and_then(Value::as_str) == Some("pending") {
                continue;
            }

            return value;
        }

        Value::Null
    }

    /// The session's thread records: `(id, origin, owner, label, status)`.
    fn threads(&self, id: &str) -> Vec<ThreadRow> {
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
                    thread.status.clone(),
                )
            })
            .collect()
    }

    /// One branch record of the session's ledger: `(branch_id, status, result, error)`.
    fn branch_record(
        &self,
        id: &str,
        branch_id: &str,
    ) -> (String, String, Option<String>, Option<String>) {
        let inner = self.store.lock();
        let state = inner.session(id).expect("the fixture session");

        state
            .branch_record_of(branch_id)
            .map(|record| {
                (
                    record.branch_id.clone(),
                    record.status.clone(),
                    record.result.clone(),
                    record.error.clone(),
                )
            })
            .unwrap_or_else(|| panic!("the branch record {branch_id} is retained"))
    }

    /// The session's branch ledger size.
    fn branch_record_count(&self, id: &str) -> usize {
        let inner = self.store.lock();
        let state = inner.session(id).expect("the fixture session");

        state.branch_records.len()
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
                })
            })
            .collect()
    }

    /// A MANUAL call through the real registry (the baseline-throw door).
    async fn door(&self, id: &str, name: &str, arguments: Value) -> ToolExecOutcome {
        let ctx = {
            let inner = self.store.lock();
            let state = inner.session(id).expect("the fixture session");

            self.store.tool_ctx(state, name, arguments, "call-manual")
        };

        self.tools.execute(ctx).await
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

/// The fork tests SERIALIZE on this lock: `mint_branch_id` is a PROCESS-wide counter (TS's
/// module-private sequence, `branch.ts:160-161`), so two tests running at once would interleave
/// mints and break each other's predictions. Each test holds it for its whole body and predicts
/// its branch ids from the counter before submitting.
static FORK_SERIAL: std::sync::LazyLock<tokio::sync::Mutex<()>> =
    std::sync::LazyLock::new(|| tokio::sync::Mutex::new(()));

/// The `branch-N` id the NEXT fork in this process will mint (read under the serialization).
fn predicted_branch() -> String {
    format!(
        "branch-{}",
        typecrate_harness::tools::thread_fork::peek_branch_sequence() + 1
    )
}

/// The id one mint AFTER `after` (the depth test's second fork).
fn next_branch_id(after: &str) -> String {
    let n: u64 = after
        .trim_start_matches("branch-")
        .parse()
        .expect("a predicted branch id");

    format!("branch-{}", n + 1)
}

/// The self-call placeholder, verbatim from `core/branch.ts:99-103`.
const SELF_CALL_PLACEHOLDER: &str = "This is the call that started the branch now executing (branch-self-call). No result was committed for it yet because its answer is this branch: the result is delivered to the conversation that started it when this branch settles. Treat this call as satisfied - do not re-issue it, and do not relay this brief to anyone else.";

// ---------------------------------------------------------------------------
// THE CLONE + THE DETACHED LAUNCH + THE ENVELOPE
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_fork_branch_turn_carries_the_parent_run_options() {
    let _serial = FORK_SERIAL.lock().await;
    let (base, provider) = provider(vec![
        (
            "parent-prompt",
            vec![
                tool_turn("call-1", "threadFork", "{\"input\":\"branch task\"}"),
                answered("waiting"),
                answered("done"),
            ],
        ),
        ("branch task", vec![answered("branch-answer")]),
    ])
    .await;
    let fixture = Fixture::new("fork-options", base, provider).await;
    let id = fixture.session("instruct").await;
    let options = typecrate_harness::contract::RunOptions {
        run: Some("run-fork-parent".to_owned()),
        lease: Some("lease-fork-parent".to_owned()),
        remote_tools: vec![typecrate_harness::contract::ToolDecl {
            name: "story_tool".to_owned(),
            description: "remote branch tool".to_owned(),
            parameters: None,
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

    let branch = {
        let inner = fixture.store.lock();
        let state = inner.session(&id).expect("the session");
        state
            .turns
            .values()
            .find(|turn| turn.record.prompt == "branch task")
            .expect("the fork branch turn")
            .record
            .clone()
    };
    assert_eq!(
        typecrate_harness::run_options::from_turn(&branch),
        Some(options)
    );
}

#[tokio::test]
async fn the_fork_clones_the_committed_transcript_and_delivers_the_envelope_detached() {
    let _serial = FORK_SERIAL.lock().await;
    let branch = predicted_branch();

    let (base, provider) = provider(vec![
        (
            "parent-prompt",
            vec![
                tool_turn("call-1", "threadFork", "{\"input\":\"branch task\"}"),
                answered("waiting"),
                answered("done"),
            ],
        ),
        ("branch task", vec![answered("branch-answer")]),
    ])
    .await;
    // The branch is slow, so the parent's SECOND request lands while it is still running.
    provider
        .delays
        .lock()
        .expect("the delay lock")
        .push(("branch task".to_owned(), 1, 150));

    let fixture = Fixture::new("clone", base, Arc::clone(&provider)).await;
    let id = fixture.session("instruct").await;
    let turn_id = fixture.submit(&id, "parent-prompt").await;

    fixture
        .wait_turn(&id, &turn_id, SessionTurnStatus::Done)
        .await;

    // THE INTERIM REQUEST carries the pending placeholder for the fork call: the requester
    // is NEVER held (`threadFork.tool.ts:127-133` — the declaration is the behaviour).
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
    assert_eq!(placeholder["name"], json!("threadFork"));

    // THE CLONE: the branch's first request carries the caller's COMMITTED transcript with
    // the pending fork call paired with the SELF-CALL marker, the tool ids REMAPPED to
    // `call_branch-N_<n>`, and the task appended as the branch's own prompt.
    let branch_request = fixture.captured("branch task")[0].clone();
    let messages = branch_request["messages"].as_array().expect("messages");
    let user_entries: Vec<&str> = messages
        .iter()
        .filter(|message| message.get("role").and_then(Value::as_str) == Some("user"))
        .filter_map(|message| message["content"].as_str())
        .collect();

    assert_eq!(
        user_entries,
        vec!["parent-prompt", "branch task"],
        "the committed transcript plus the task"
    );

    let assistant = messages
        .iter()
        .find(|message| {
            message.get("role").and_then(Value::as_str) == Some("assistant")
                && message
                    .get("tool_calls")
                    .and_then(Value::as_array)
                    .is_some_and(|calls| !calls.is_empty())
        })
        .expect("the cloned assistant block");
    let remapped = assistant["tool_calls"][0]["id"]
        .as_str()
        .expect("the remapped id");

    assert_eq!(remapped, format!("call_{branch}_1"), "the remapped tool id");

    let pair = messages
        .iter()
        .find(|message| {
            message.get("role").and_then(Value::as_str) == Some("tool")
                && message.get("tool_call_id").and_then(Value::as_str) == Some(remapped)
        })
        .expect("the placeholder pairs the remapped id");

    assert_eq!(
        pair["content"].as_str().expect("the marker text"),
        SELF_CALL_PLACEHOLDER,
        "the creating call's honest row (M5)"
    );

    // THE COMPLETION delivers the envelope in the call-order slot of the THIRD request, with
    // BOTH ids the same `branch-N` string (`harness.ts:14846-14851`).
    let envelope = fixture.tool_result_in("parent-prompt", 3, "call-1");

    assert_eq!(envelope["branchId"], json!(branch));
    assert_eq!(envelope["threadId"], json!(branch));
    assert_eq!(envelope["content"], json!("branch-answer"));
    assert_eq!(envelope["branchId"], envelope["threadId"]);

    // THE LEDGER ROW: the branch registered as a FORK under the branch id (which doubles as
    // the invocation id) with the parent pair threaded through, and the SAME agent (rank).
    let rows = fixture.ledger_rows(&id, "instruct");
    let row = rows
        .iter()
        .find(|row| row["parentCallId"] == json!("call-1"))
        .expect("the branch's own row");

    assert_eq!(row["invocationId"], json!(branch));
    assert_eq!(row["kind"], json!("fork"));
    assert_eq!(row["status"], json!("completed"));
    assert_eq!(row["content"], json!("branch-answer"));
}

#[tokio::test]
async fn the_branch_row_is_a_running_agent_conversation_owned_by_the_requester() {
    let _serial = FORK_SERIAL.lock().await;
    let branch = predicted_branch();

    let (base, provider) = provider(vec![
        (
            "parent-prompt",
            vec![
                tool_turn("call-1", "threadFork", "{\"input\":\"branch task\"}"),
                answered("waiting"),
                answered("done"),
            ],
        ),
        ("branch task", vec![answered("branch-answer")]),
    ])
    .await;
    // Hold the branch's first request so the row can be read WHILE it runs.
    provider
        .holds
        .lock()
        .expect("the hold lock")
        .push(("branch task".to_owned(), 1));

    let fixture = Fixture::new("row", base, Arc::clone(&provider)).await;
    let id = fixture.session("instruct").await;
    let thread_id = fixture.thread(&id).await;
    let turn_id = fixture.submit_on(&id, &thread_id, "parent-prompt").await;

    // The branch row exists and reads RUNNING while the branch runs.
    let row = fixture
        .wait_until("the branch row to exist", || {
            fixture
                .threads(&id)
                .into_iter()
                .find(|(thread, _, _, _, _)| thread.starts_with("branch-"))
        })
        .await;

    assert_eq!(row.0, branch);
    assert_eq!(row.1, "agent", "the origin spelling");
    assert_eq!(row.4, "running", "a running branch is a RUNNING row");
    assert_eq!(
        row.2.as_deref(),
        Some(thread_id.as_str()),
        "the owner linkage is the requester's conversation"
    );

    provider.child_ready.store(true, Ordering::SeqCst);

    fixture
        .wait_turn(&id, &turn_id, SessionTurnStatus::Done)
        .await;

    // The branch record froze with the answer; the row settled with the conversation.
    let record = fixture.branch_record(&id, &branch);

    assert_eq!(record.1, "completed");
    assert_eq!(record.2.as_deref(), Some("branch-answer"));
    assert_eq!(fixture.branch_record_count(&id), 1, "one record per fork");
}

// ---------------------------------------------------------------------------
// THE TIMEOUT
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_finite_timeout_delivers_the_failed_result_with_the_preview_and_absent_is_unbounded() {
    let _serial = FORK_SERIAL.lock().await;
    let branch = predicted_branch();

    // THE EXPIRY: the branch commits "half an answer", calls a tool, then stalls on its THIRD
    // request; a 60ms bound stops it mid-stall, so the failed delivery names the branch and
    // quotes the partial (`harness.ts:12697-12716`).
    let (base, script) = provider(vec![
        (
            "parent-prompt",
            vec![
                tool_turn(
                    "call-1",
                    "threadFork",
                    "{\"input\":\"branch task\",\"timeoutMs\":60}",
                ),
                answered("waiting"),
                answered("done"),
            ],
        ),
        (
            "branch task",
            vec![
                tool_turn_with_text("half an answer", "b-1", "timeNow", "{\"timezone\":\"UTC\"}"),
                answered("never"),
            ],
        ),
    ])
    .await;
    script
        .delays
        .lock()
        .expect("the delay lock")
        .push(("branch task".to_owned(), 2, 400));

    let fixture = Fixture::new("timeout", base, Arc::clone(&script)).await;
    let id = fixture.session("instruct").await;
    let turn_id = fixture.submit(&id, "parent-prompt").await;

    fixture
        .wait_turn(&id, &turn_id, SessionTurnStatus::Done)
        .await;

    let expired = fixture.any_tool_text("parent-prompt", "call-1");

    assert_eq!(
        expired,
        format!(
            "Tool \"threadFork\" failed: Thread branch \"{branch}\" exceeded its 60ms timeout and was stopped. — its branch \"{branch}\" still holds what it produced: \"half an answer\" — read it with threadRead \"{branch}\" or agentResult by that id."
        ),
        "the expired branch's failed delivery, verbatim"
    );

    // The record froze `cancelled` with the timeout's error (the clock's verdict is a
    // cancellation, `harness.ts:14857-14866`).
    let record = fixture.branch_record(&id, &branch);

    assert_eq!(record.1, "cancelled");
    assert_eq!(
        record.3.as_deref(),
        Some(
            format!("Thread branch \"{branch}\" exceeded its 60ms timeout and was stopped.")
                .as_str()
        )
    );

    // NO BOUND is unbounded: a slow branch answers when the call names no timeout.
    let branch2 = predicted_branch();
    let (base2, script2) = provider(vec![
        (
            "parent-prompt",
            vec![
                tool_turn("call-1", "threadFork", "{\"input\":\"slow task\"}"),
                answered("waiting"),
                answered("done"),
            ],
        ),
        ("slow task", vec![answered("late-answer")]),
    ])
    .await;
    script2
        .delays
        .lock()
        .expect("the delay lock")
        .push(("slow task".to_owned(), 1, 150));

    let fixture2 = Fixture::new("unbounded", base2, Arc::clone(&script2)).await;
    let id2 = fixture2.session("instruct").await;
    let turn_id2 = fixture2.submit(&id2, "parent-prompt").await;

    fixture2
        .wait_turn(&id2, &turn_id2, SessionTurnStatus::Done)
        .await;

    let unbounded = fixture2.any_tool_json("parent-prompt", "call-1");

    assert_eq!(unbounded["branchId"], json!(branch2));
    assert_eq!(unbounded["content"], json!("late-answer"));
}

#[tokio::test]
async fn the_preview_clips_pair_safely_at_240_units() {
    let _serial = FORK_SERIAL.lock().await;
    let _branch = predicted_branch();

    let long = "x".repeat(300);
    let (base, provider) = provider(vec![
        (
            "parent-prompt",
            vec![
                tool_turn(
                    "call-1",
                    "threadFork",
                    "{\"input\":\"branch task\",\"timeoutMs\":60}",
                ),
                answered("waiting"),
                answered("done"),
            ],
        ),
        (
            "branch task",
            vec![
                tool_turn_with_text(&long, "b-1", "timeNow", "{\"timezone\":\"UTC\"}"),
                answered("never"),
            ],
        ),
    ])
    .await;
    provider
        .delays
        .lock()
        .expect("the delay lock")
        .push(("branch task".to_owned(), 2, 400));

    let fixture = Fixture::new("preview", base, Arc::clone(&provider)).await;
    let id = fixture.session("instruct").await;
    let turn_id = fixture.submit(&id, "parent-prompt").await;

    fixture
        .wait_turn(&id, &turn_id, SessionTurnStatus::Done)
        .await;

    let expired = fixture.any_tool_text("parent-prompt", "call-1");
    let expected_preview = format!("{}…", "x".repeat(240));

    assert!(
        expired.contains(&format!(": \"{expected_preview}\"")),
        "the clipped preview: {expired}"
    );
}

// ---------------------------------------------------------------------------
// THE OVER-CAP ANSWER
// ---------------------------------------------------------------------------

#[tokio::test]
async fn an_over_cap_answer_is_refused_whole_while_the_record_keeps_it() {
    let _serial = FORK_SERIAL.lock().await;
    let branch = predicted_branch();

    let long = "y".repeat(40_000);
    let (base, provider) = provider(vec![
        (
            "parent-prompt",
            vec![
                tool_turn("call-1", "threadFork", "{\"input\":\"branch task\"}"),
                answered("waiting"),
                answered("done"),
            ],
        ),
        ("branch task", vec![answered(&long)]),
    ])
    .await;

    let fixture = Fixture::new("overcap", base, Arc::clone(&provider)).await;
    let id = fixture.session("instruct").await;
    let turn_id = fixture.submit(&id, "parent-prompt").await;

    fixture
        .wait_turn(&id, &turn_id, SessionTurnStatus::Done)
        .await;

    // THE REFUSAL: the envelope tipped over the 32768-byte delivery cap, so the call reaches
    // the model as a FAILED result quoting the size, with the retained-handle clause naming
    // the branch (`result-budget.ts` `retainedHandleOf`, finding C2).
    let refused = fixture.any_tool_text("parent-prompt", "call-1");

    assert!(
        refused.contains(
            format!("What was discarded is retained under branchId \"{branch}\"").as_str()
        ),
        "the refusal names the retained branch: {refused}"
    );
    assert!(
        refused.contains("agentResult pages the full"),
        "the refusal points at the paging door: {refused}"
    );

    // THE RECORD keeps the answer IN FULL (`harness.ts` — the branch record is not bounded by
    // the delivery cap; `agentResult` pages it by the branch id).
    let record = fixture.branch_record(&id, &branch);

    assert_eq!(record.1, "completed");
    assert_eq!(record.2.as_deref(), Some(long.as_str()));

    // The ledger row (addressed by the branch id) keeps the same full text.
    let rows = fixture.ledger_rows(&id, "instruct");
    let row = rows
        .iter()
        .find(|row| row["invocationId"] == json!(branch))
        .expect("the branch's ledger row");

    assert_eq!(row["content"].as_str().expect("the content"), long.as_str());
}

// ---------------------------------------------------------------------------
// THE CONCURRENCY GATE + THE LEDGER BOUND
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_gate_refuses_past_max_concurrent_and_the_ledger_prunes_oldest_first() {
    let _serial = FORK_SERIAL.lock().await;

    // FOUR slow forks in ONE message (all held), then a FIFTH in the same message while the
    // four are still running: the gate refuses it with the slot sentence.
    let (base, script) = provider(vec![
        (
            "parent-prompt",
            vec![
                tool_turn_multi(&[
                    ("call-1", "threadFork", "{\"input\":\"slow task 1\"}"),
                    ("call-2", "threadFork", "{\"input\":\"slow task 2\"}"),
                    ("call-3", "threadFork", "{\"input\":\"slow task 3\"}"),
                    ("call-4", "threadFork", "{\"input\":\"slow task 4\"}"),
                    ("call-5", "threadFork", "{\"input\":\"slow task 5\"}"),
                ]),
                answered("waiting"),
                answered("done"),
            ],
        ),
        ("slow task 1", vec![answered("one")]),
        ("slow task 2", vec![answered("two")]),
        ("slow task 3", vec![answered("three")]),
        ("slow task 4", vec![answered("four")]),
        ("slow task 5", vec![answered("five")]),
    ])
    .await;

    for index in 1..=4 {
        script
            .holds
            .lock()
            .expect("the hold lock")
            .push((format!("slow task {index}"), 1));
    }

    let fixture = Fixture::new("concurrency", base, Arc::clone(&script)).await;
    let id = fixture.session("instruct").await;
    let turn_id = fixture.submit(&id, "parent-prompt").await;

    // Four branch rows are RUNNING while the holds are up.
    fixture
        .wait_until("four branches to be running", || {
            let all = fixture.threads(&id);
            let running = all
                .iter()
                .filter(|(thread, _, _, _, status)| {
                    thread.starts_with("branch-") && status == "running"
                })
                .count();

            (running == 4).then_some(())
        })
        .await;

    // Release the holds, THEN wait for the turn: it parks while the four forks run.
    script.child_ready.store(true, Ordering::SeqCst);

    fixture
        .wait_turn(&id, &turn_id, SessionTurnStatus::Done)
        .await;

    // The fifth fork was refused with the slot sentence, before any branch of its own.
    let refused = fixture.any_tool_text("parent-prompt", "call-5");

    assert_eq!(
        refused, "Cannot start another branch: 4 of 4 concurrent branch slots are in use.",
        "the refusal, verbatim (`branch.ts:396-399`)"
    );
    assert_eq!(
        fixture.request_count("slow task 5"),
        0,
        "the refused fork started no branch"
    );

    // All four settle once released.
    fixture
        .wait_until("the four envelopes to deliver", || {
            (fixture.any_tool_json("parent-prompt", "call-1") != Value::Null).then_some(())
        })
        .await;

    // THE LEDGER BOUND (`pruneBranchRecords`, `branch.ts:1069-1091`): active records are never
    // evicted; the newest terminal records fill the rest, oldest-first pruned.
    let records: Vec<BranchRecord> = (0..66)
        .map(|index| BranchRecord {
            branch_id: format!("branch-{index}"),
            kind: "fork".to_owned(),
            agent: "instruct".to_owned(),
            label: None,
            source_branch_id: None,
            source_thread_id: None,
            thread_id: None,
            call_id: None,
            parent_scope: None,
            fork_depth: 1,
            model: String::new(),
            allow_family_writes: false,
            status: if index < 2 {
                typecrate_harness::tools::thread_fork::BRANCH_STATUS_RUNNING.to_owned()
            } else {
                typecrate_harness::tools::thread_fork::BRANCH_STATUS_COMPLETED.to_owned()
            },
            messages: Vec::new(),
            result: None,
            error: None,
            tool_call_ids: Vec::new(),
        })
        .collect();

    let pruned = prune_branch_records(
        &records,
        typecrate_harness::tools::thread_fork::MAX_BRANCH_RECORDS,
    );

    assert_eq!(pruned.len(), 64, "the bound holds at 64");
    assert!(
        pruned.iter().any(|record| record.branch_id == "branch-0"),
        "an ACTIVE record is never evicted"
    );
    assert!(
        pruned.iter().any(|record| record.branch_id == "branch-1"),
        "the second ACTIVE record survives too"
    );
    assert!(
        !pruned.iter().any(|record| record.branch_id == "branch-2"),
        "the OLDEST terminal records are pruned first"
    );
    assert!(
        pruned.iter().any(|record| record.branch_id == "branch-65"),
        "the newest terminal record fills the capacity"
    );
}

// ---------------------------------------------------------------------------
// THE `toolCancel` BRANCH ARM
// ---------------------------------------------------------------------------

#[tokio::test]
async fn tool_cancel_resolves_a_branch_address_and_echoes_the_proven_ids() {
    let _serial = FORK_SERIAL.lock().await;
    let branch = predicted_branch();

    let (base, provider) = provider(vec![
        (
            "parent-prompt",
            vec![
                tool_turn_multi(&[
                    ("call-1", "threadFork", "{\"input\":\"branch task\"}"),
                    (
                        "call-2",
                        "toolCancel",
                        format!("{{\"callId\":\"{branch}\"}}").as_str(),
                    ),
                ]),
                answered("waiting"),
            ],
        ),
        ("branch task", vec![answered("branch-answer")]),
    ])
    .await;
    provider
        .delays
        .lock()
        .expect("the delay lock")
        .push(("branch task".to_owned(), 1, 150));

    let fixture = Fixture::new("cancel", base, Arc::clone(&provider)).await;
    let id = fixture.session("instruct").await;
    let thread_id = fixture.thread(&id).await;
    let turn_id = fixture.submit_on(&id, &thread_id, "parent-prompt").await;

    fixture
        .wait_turn(&id, &turn_id, SessionTurnStatus::Done)
        .await;

    let receipt = fixture.tool_result_in("parent-prompt", 2, "call-2");

    assert_eq!(receipt["cancelled"], json!(true));
    assert_eq!(receipt["callId"], json!("call-1"));
    assert_eq!(receipt["name"], json!("threadFork"));
    assert_eq!(receipt["branchId"], json!(branch));
    assert_eq!(receipt["invocationId"], json!(branch));
    assert_eq!(
        receipt["threadId"],
        json!(thread_id),
        "the receipt echoes the conversation the release happened in"
    );

    // THE CANCELLED DELIVERY: the fork variant sentence, naming the branch and pointing at
    // the two read doors (`harness.ts:12663-12668`).
    let cancelled = fixture.tool_text_in("parent-prompt", 2, "call-1");

    assert_eq!(
        cancelled,
        format!(
            "Tool call \"threadFork\" (call-1) was cancelled before it completed; its branch \"{branch}\" still holds what it produced — read it with threadRead \"{branch}\" or agentResult by that id."
        ),
        "the cancelled-delivery fork variant, verbatim"
    );

    // THE RECORD FREEZES `cancelled`: the release is a cancellation, not a failure —
    // `branchFailureStatus` reads the LINKED signal, so a `toolCancel` of the fork call
    // records the branch `cancelled` with the abort reason (`harness.ts:14846-14866`). The
    // cancel lands mid-request; the fork task's token cascades into the branch run, whose
    // turn settles after its serve delay, so the terminal status is waited for.
    let record = fixture
        .wait_until("the branch record to terminalise", || {
            let inner = fixture.store.lock();
            let state = inner.session(&id).expect("the fixture session");

            state
                .branch_record_of(&branch)
                .filter(|record| {
                    record.status != typecrate_harness::tools::thread_fork::BRANCH_STATUS_RUNNING
                })
                .map(|record| {
                    (
                        record.status.clone(),
                        record.result.clone(),
                        record.error.clone(),
                    )
                })
        })
        .await;

    assert_eq!(
        record.0,
        typecrate_harness::tools::thread_fork::BRANCH_STATUS_CANCELLED,
        "the release froze the branch as cancelled, not failed"
    );
    assert_eq!(record.1, None, "a cancelled branch keeps no result");
    assert_eq!(
        record.2.as_deref(),
        Some("The run was cancelled."),
        "the abort reason is the cancelled-run sentence"
    );

    // The branch's own conversation came to rest: the abort boundary caught the cascaded
    // token, the turn settled `cancelled`, and the branch thread row left `running`.
    let branch_row = fixture
        .wait_until("the branch thread row to leave running", || {
            let inner = fixture.store.lock();
            let state = inner.session(&id).expect("the fixture session");

            state
                .threads
                .get(&branch)
                .filter(|thread| thread.status != "running")
                .map(|thread| thread.status.clone())
        })
        .await;

    assert_eq!(branch_row, "idle", "the branch conversation came to rest");
}

// ---------------------------------------------------------------------------
// THE BATCH POLICY
// ---------------------------------------------------------------------------

#[tokio::test]
async fn an_explicit_async_false_joins_the_batch_and_the_default_never_does() {
    let _serial = FORK_SERIAL.lock().await;
    let branch = predicted_branch();

    // `async: false` on the fork call: the ONE route into the sync group — ONE follow-up
    // request carries the envelope, no placeholder round-trip (`harness.ts:13595-13627`).
    let (base, provider) = provider(vec![
        (
            "parent-prompt",
            vec![
                tool_turn(
                    "call-1",
                    "threadFork",
                    "{\"input\":\"branch task\",\"async\":false}",
                ),
                answered("done"),
            ],
        ),
        ("branch task", vec![answered("branch-answer")]),
    ])
    .await;

    let fixture = Fixture::new("batch", base, Arc::clone(&provider)).await;
    let id = fixture.session("instruct").await;
    let turn_id = fixture.submit(&id, "parent-prompt").await;

    fixture
        .wait_turn(&id, &turn_id, SessionTurnStatus::Done)
        .await;

    assert_eq!(
        fixture.request_count("parent-prompt"),
        2,
        "the join costs exactly one follow-up request"
    );

    let envelope = fixture.tool_result_in("parent-prompt", 2, "call-1");

    assert_eq!(envelope["branchId"], json!(branch));
    assert_eq!(envelope["threadId"], json!(branch));
    assert_eq!(envelope["content"], json!("branch-answer"));

    // No interim request ever carried a pending placeholder for the call.
    for body in fixture.captured("parent-prompt") {
        let has_placeholder =
            body.get("messages")
                .and_then(Value::as_array)
                .is_some_and(|messages| {
                    messages.iter().any(|message| {
                        message.get("role").and_then(Value::as_str) == Some("tool")
                            && message.get("tool_call_id").and_then(Value::as_str) == Some("call-1")
                            && message["content"]
                                .as_str()
                                .is_some_and(|content| content.contains("\"pending\""))
                    })
                });

        assert!(
            !has_placeholder,
            "the joined call never parks a placeholder"
        );
    }
}

// ---------------------------------------------------------------------------
// THE BRANCH-WRITE REFUSAL (delegate's FIRST gate)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_branch_origin_delegate_refuses_before_any_child_run_unless_the_fork_opted_in() {
    let _serial = FORK_SERIAL.lock().await;
    let branch = predicted_branch();

    // DEFAULT ISOLATION: the branch's `delegate` call refuses with the shared sentence, and
    // NO child run starts (the "child-brief" key is never requested).
    let (base, script) = provider(vec![
        (
            "parent-prompt",
            vec![
                tool_turn("call-1", "threadFork", "{\"input\":\"branch task\"}"),
                answered("waiting"),
                answered("done"),
            ],
        ),
        (
            "branch task",
            vec![
                tool_turn(
                    "b-1",
                    "delegate",
                    "{\"agent\":\"general\",\"input\":\"child-brief\"}",
                ),
                answered("branch-done"),
            ],
        ),
        ("child-brief", vec![answered("child-answer")]),
    ])
    .await;

    let fixture = Fixture::new("isolation", base, Arc::clone(&script)).await;
    let id = fixture.session("instruct").await;
    let thread_id = fixture.thread(&id).await;
    let turn_id = fixture.submit_on(&id, &thread_id, "parent-prompt").await;

    fixture
        .wait_turn(&id, &turn_id, SessionTurnStatus::Done)
        .await;

    let refused = fixture.tool_text_in("branch task", 2, "b-1");

    assert_eq!(
        refused,
        format!(
            "Tool \"delegate\" failed: A threadFork branch cannot use delegate from inside its run: \"{branch}\" is a private branch of conversation \"{thread_id}\", so anything it sends, delegates or releases lands in that conversation — which is the pollution the fork was asked to avoid. Read what you need with threadRead or agentResult by the branch id, and answer in this turn. To let a branch write anyway, the run that FORKS must pass allowFamilyWrites: true on that threadFork call; a branch cannot grant it to itself."
        ),
        "the shared refusal sentence, verbatim (`harness.ts:9527-9538`)"
    );
    assert_eq!(
        fixture.request_count("child-brief"),
        0,
        "the refusal starts no child"
    );

    // THE OPT-IN: `allowFamilyWrites: true` on the fork call opens the door — the child runs.
    let (base2, provider2) = provider(vec![
        (
            "parent-prompt",
            vec![
                tool_turn(
                    "call-1",
                    "threadFork",
                    "{\"input\":\"branch task\",\"allowFamilyWrites\":true}",
                ),
                answered("waiting"),
                answered("done"),
            ],
        ),
        (
            "branch task",
            vec![
                tool_turn(
                    "b-1",
                    "delegate",
                    "{\"agent\":\"general\",\"input\":\"child-brief\"}",
                ),
                answered("branch-done"),
            ],
        ),
        ("child-brief", vec![answered("child-answer")]),
    ])
    .await;

    let fixture2 = Fixture::new("opt-in", base2, Arc::clone(&provider2)).await;
    let id2 = fixture2.session("instruct").await;
    let turn_id2 = fixture2.submit(&id2, "parent-prompt").await;

    fixture2
        .wait_turn(&id2, &turn_id2, SessionTurnStatus::Done)
        .await;

    assert_eq!(
        fixture2.request_count("child-brief"),
        1,
        "the opted-in branch delegates for real"
    );

    let envelope = fixture2.any_tool_json("parent-prompt", "call-1");

    assert_eq!(envelope["content"], json!("branch-done"));
}

// ---------------------------------------------------------------------------
// THE DEPTH GATE
// ---------------------------------------------------------------------------

#[tokio::test]
async fn nesting_stops_at_two_levels_and_the_third_fork_is_refused() {
    let _serial = FORK_SERIAL.lock().await;
    let (branch1, branch2) = {
        let first = predicted_branch();
        let second = next_branch_id(&first);

        (first, second)
    };

    let (base, provider) = provider(vec![
        (
            "parent-prompt",
            vec![
                tool_turn("call-1", "threadFork", "{\"input\":\"level-one\"}"),
                answered("waiting"),
                answered("done"),
            ],
        ),
        (
            "level-one",
            vec![
                tool_turn("b-1", "threadFork", "{\"input\":\"level-two\"}"),
                answered("b1-done"),
            ],
        ),
        (
            "level-two",
            vec![
                tool_turn("b-2", "threadFork", "{\"input\":\"level-three\"}"),
                answered("b2-done"),
            ],
        ),
    ])
    .await;

    let fixture = Fixture::new("depth", base, Arc::clone(&provider)).await;
    let id = fixture.session("instruct").await;
    let turn_id = fixture.submit(&id, "parent-prompt").await;

    fixture
        .wait_turn(&id, &turn_id, SessionTurnStatus::Done)
        .await;

    // Depth 1 (the root's fork) and depth 2 (its fork) are legal; the THIRD is refused with
    // the depth sentence (`branch.ts:373-379`), inline in the second branch's transcript.
    let refused = fixture.tool_text_in("level-two", 2, "b-2");

    assert_eq!(
        refused, "A fork at depth 3 exceeds maxDepth 2; forks may nest at most 2 levels deep.",
        "the depth refusal, verbatim"
    );
    assert_eq!(
        fixture.request_count("level-three"),
        0,
        "the refused fork started no branch"
    );

    // Both legal branches exist as rows and settled.
    let threads = fixture.threads(&id);

    assert!(
        threads.iter().any(|(thread, ..)| thread == &branch1),
        "the depth-1 branch exists"
    );
    assert!(
        threads.iter().any(|(thread, ..)| thread == &branch2),
        "the depth-2 branch exists"
    );
}

// ---------------------------------------------------------------------------
// THE REGISTRY DOOR
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_registry_door_answers_the_baseline_throw_and_the_schema_gate_runs_first() {
    let (base, provider) = provider(Vec::new()).await;
    let fixture = Fixture::new("door", base, provider).await;
    let id = fixture.session("instruct").await;

    // A well-formed MANUAL call has no run whose transcript it could clone: the baseline
    // entry's own throw (`threadFork.tool.ts:141-145`).
    let outcome = fixture
        .door(&id, "threadFork", json!({ "input": "task" }))
        .await;

    assert!(!outcome.ok);
    assert_eq!(
        outcome.error.as_deref(),
        Some(
            "Tool \"threadFork\" failed: threadFork requires the harness run that owns the conversation; call it from a model tool call."
        )
    );

    // The declared schema runs first: a missing `input` is the schema's sentence.
    let missing = fixture.door(&id, "threadFork", json!({})).await;

    assert!(!missing.ok);
    assert_eq!(
        missing.error.as_deref(),
        Some(
            "Tool \"threadFork\" received arguments that do not match its schema: missing required property \"input\"."
        )
    );

    // The capability count moved: `threadFork` is executable (W7b).
    assert_eq!(
        typecrate_harness::tools::missing_capability("threadFork"),
        None
    );
}
