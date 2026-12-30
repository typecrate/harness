//! Integration tests for the session store (T3): the submit surface, the lanes and the pump, the
//! command path, the recorder, transcripts, threads, owner actions, and what a run leaves durable.
//!
//! Every expected value below is taken from the TypeScript source of record - `src/server/sessions.ts`
//! for the submit/queue/steer/cancel/pump discipline, `src/core/command.ts` + `command-builtins.ts` for
//! the command text, `src/server/api.ts` + `api-reads.ts` for the refusals and read shapes, and
//! `src/shared/attachments.ts` for the media bounds - NOT observed from this Rust build. Where the store
//! owns a figure a test cannot recompute (a generated id, an opaque cursor, a wall-clock stamp), the
//! assertion states the RELATIONSHIP the contract pins instead, and says so in place.
//!
//! THE PROJECTOR IS A SCRIPTED STAND-IN ON PURPOSE: `ports.rs:185-200` declares the display fold as
//! stage T4's implementation; the store owns WHEN it folds (exactly once per recorded event) and what
//! the row is renamed to. These tests pin the fold count, the settle step, and the store-owned fields -
//! never the display tree.
//!
//! Every fixture lives under the repo `Temp/typecrate-harness/store/<pid>-<test>/` (repo rule: scratch
//! stays inside the repository) and is removed when the guard drops.

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use base64::Engine as _;
use futures_util::future::BoxFuture;
use serde_json::{Value, json};
use tokio::sync::{Barrier, mpsc};

use typecrate_harness::agents::AgentCatalogue;
use typecrate_harness::config::HarnessRuntimeSettings;
use typecrate_harness::contract::{
    self, ActionChoiceInput, AttachmentKind, CancelSessionResult, CancelThreadResult,
    CreateSessionRequest, CreateSessionToolRequest, DeleteSessionResult, DeleteSessionToolResult,
    HarnessActionAnswer, HarnessAssistantMessage, HarnessAttachment, HarnessErrorInfo,
    HarnessEvent, HarnessMessage, HarnessStopReason, HarnessUsage, MessageRole, ResetSessionResult,
    SessionDefinitionResponse, SessionResponse, SessionStatus, SessionToolOrigin,
    SessionTurnStatus, SessionUsageResponse, TaskReceipt, ThreadLifecycle, ThreadOrigin,
    ThreadResponse, ThreadSummary, TranscriptAcceptedAs, TranscriptState, TranscriptWriteReceipt,
    UpdateSessionToolRequest, UpdateThreadTranscriptRequest,
};
use typecrate_harness::error::ApiError;
use typecrate_harness::events::EventHub;
use typecrate_harness::persistence;
use typecrate_harness::ports::{
    ActionHost, Projector, ProjectorFactory, Query, ToolExecCtx, ToolExecOutcome, ToolPolicy,
    ToolRuntime, TurnExecutor, TurnInput,
};
use typecrate_harness::registry::HarnessRegistry;
use typecrate_harness::store::actions::{StoreActionHost, StoreTaskHost};
use typecrate_harness::store::{self, Store, StoreConfig};
use typecrate_harness::tools::browser::gate::GatePosture;
use typecrate_harness::tools::browser::instances::InstanceRequest;
use typecrate_harness::tools::browser::stub::{StubEngine, StubHandle, StubLauncher};
use typecrate_harness::tools::browser::{BrowserHostMap, HostLauncher};

// ---------------------------------------------------------------------------
// Collaborator doubles
// ---------------------------------------------------------------------------

/// What one scripted run answers with: the assistant text, plus the tally its provider reported in
/// the `usage` EVENT (the durable figure the store folds).
#[derive(Clone, Debug)]
struct Answer {
    text: String,
    billed: HarnessUsage,
}

impl Answer {
    fn new(text: &str, input: u64, output: u64) -> Self {
        Self {
            text: text.to_owned(),
            billed: usage(input, output),
        }
    }
}

/// One turn's scripted behavior, consumed in the order the runs actually start.
enum Script {
    /// Streams the answer and settles `done`.
    Ok(Answer),
    /// Parks until the test releases the sender's pair OR the run's cancellation token fires, then
    /// answers. This is how a test pins a run that is genuinely still `running`, and how a cancel is
    /// observed by the executor the way a real provider client observes it.
    Park {
        release: mpsc::Receiver<()>,
        answer: Answer,
    },
    /// Joins a rendezvous before answering: the proof that two lanes really run at once.
    Rendezvous {
        barrier: Arc<Barrier>,
        answer: Answer,
    },
    /// Settles `error` with the provider's failure text and no transcript change.
    Fail { error: String },
    /// Cancels the shared run token immediately before returning a completed host error and its
    /// committed round. This drives the real store pump through the settlement race.
    FailCancelled { error: String },
    /// Drops the steer receiver while keeping the run active, then parks until released.
    CloseSteer {
        closed: mpsc::Sender<()>,
        release: mpsc::Receiver<()>,
        answer: Answer,
    },
    /// Drains ONE steer out of the conversation's channel, then answers with both texts.
    Steer { answer: Answer },
    /// Drains one steer and captures the exact side-carried options consumed by the run.
    SteerCapture { answer: Answer },
    /// Waits for a steer the way a live run does, drains whatever else is queued, and then FAILS.
    ///
    /// This is `harness.ts:6820-6837`'s catch arm: the guidance was drained into the transcript, the
    /// rollback unwound it, and the run reports it as `unused_steering` so the store can hand it back
    /// to the conversation instead of losing the user's input.
    SteerFail { error: String },
    /// Drains TWO identical texts and reads their independent option markers in arrival order.
    SteerPair,
}

/// Everything one run was handed, kept so a test can assert what the store prepared.
#[derive(Clone, Debug)]
struct Observed {
    turn_id: String,
    index: u64,
    thread_id: String,
    prompt: String,
    system_instruction: String,
    model: String,
    tools: Vec<String>,
    attachments: usize,
    transcript_entries: usize,
    steering_channel: bool,
    action_host: bool,
    task_host: bool,
    run_options: Option<contract::RunOptions>,
}

type SteerOptionPair = (Option<contract::RunOptions>, Option<contract::RunOptions>);
type CapturedSteer = (String, Option<contract::RunOptions>);
type SharedSteerOptionPairs = Arc<Mutex<Vec<SteerOptionPair>>>;
type SharedCapturedSteers = Arc<Mutex<Vec<CapturedSteer>>>;

/// The scripted executor. It emits events THROUGH THE STORE'S SINK (`input.emit`), so the recorder,
/// the projector and the hub are exercised exactly as a production run exercises them.
struct MockExecutor {
    scripts: Mutex<VecDeque<Script>>,
    observed: Mutex<Vec<Observed>>,
    steer_option_pairs: SharedSteerOptionPairs,
    captured_steers: SharedCapturedSteers,
}

impl MockExecutor {
    fn new(scripts: Vec<Script>) -> Self {
        Self {
            scripts: Mutex::new(scripts.into()),
            observed: Mutex::new(Vec::new()),
            steer_option_pairs: Arc::new(Mutex::new(Vec::new())),
            captured_steers: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// The runs this executor started, in start order.
    fn observed(&self) -> Vec<Observed> {
        self.observed
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    fn steer_option_pairs(&self) -> Vec<SteerOptionPair> {
        self.steer_option_pairs
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    fn captured_steers(&self) -> Vec<CapturedSteer> {
        self.captured_steers
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Appends more scripts, for a test that needs a second wave after the first settles.
    fn queue(&self, scripts: Vec<Script>) {
        let mut guard = self.scripts.lock().unwrap_or_else(|p| p.into_inner());
        for script in scripts {
            guard.push_back(script);
        }
    }
}

impl TurnExecutor for MockExecutor {
    fn run(
        &self,
        input: TurnInput,
    ) -> BoxFuture<'static, typecrate_harness::contract::TurnOutcome> {
        let note = Observed {
            turn_id: input.turn_id.clone(),
            index: input.index,
            thread_id: input.thread_id.clone(),
            prompt: input.prompt.clone(),
            system_instruction: input.system_instruction.clone(),
            model: input.provider.model.clone(),
            tools: input.tools.iter().map(|decl| decl.name.clone()).collect(),
            attachments: input.attachments.len(),
            transcript_entries: input.transcript.len(),
            steering_channel: input.steering.is_some(),
            action_host: input.action_host.is_some(),
            task_host: input.task_host.is_some(),
            run_options: input.run_options.clone(),
        };

        let script = self
            .scripts
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .pop_front()
            .unwrap_or_else(|| Script::Ok(Answer::new("unscripted", 1, 1)));

        self.observed
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .push(note.clone());

        let model = input.provider.model.clone();
        let emit = Arc::clone(&input.emit);
        let signal = input.signal.clone();
        let prompt = input.prompt.clone();
        let attachments = input.attachments.clone();
        let session_id = input.session_id.clone();
        let thread_id = input.thread_id.clone();
        let steer_option_pairs = Arc::clone(&self.steer_option_pairs);
        let captured_steers = Arc::clone(&self.captured_steers);
        let mut steering = input.steering;

        Box::pin(async move {
            let answer = match script {
                Script::Ok(answer) => answer,
                Script::Park { release, answer } => {
                    let mut release = release;
                    // A cancel is an OUTCOME the run reports, not an exception: the token wins the race
                    // and the store still settles the turn (`sessions.ts:7341-7348`).
                    tokio::select! {
                        Some(()) = release.recv() => {}
                        () = signal.cancelled() => {}
                    }
                    answer
                }
                Script::Rendezvous { barrier, answer } => {
                    let _ = barrier.wait().await;
                    answer
                }
                Script::Fail { error } => {
                    emit(HarnessEvent::Start {
                        agent: AGENT.to_owned(),
                        model: model.clone(),
                        thread: None,
                    });
                    emit(HarnessEvent::Error {
                        agent: AGENT.to_owned(),
                        error: HarnessErrorInfo {
                            message: error.clone(),
                        },
                        thread: None,
                    });

                    // A failed run hands back NO messages: an empty vector means "the executor changed
                    // nothing", so the conversation keeps the transcript it had (`ports.rs:2891-2892`).
                    return typecrate_harness::contract::TurnOutcome {
                        usage: None,
                        error: Some(error),
                        cancelled: false,
                        messages: Vec::new(),
                        stop_reason: None,
                        unused_steering: Vec::new(),
                    };
                }
                Script::FailCancelled { error } => {
                    // The executor and pump hold clones of this same token. Cancelling it here
                    // deterministically races a completed, non-cancelled host failure against store
                    // settlement instead of merely testing the turn-local classification.
                    signal.cancel();
                    emit(HarnessEvent::Start {
                        agent: AGENT.to_owned(),
                        model: model.clone(),
                        thread: None,
                    });
                    emit(HarnessEvent::ToolResult {
                        agent: AGENT.to_owned(),
                        name: "remote".to_owned(),
                        content: error.clone(),
                        is_error: true,
                        call_id: Some("call-remote".to_owned()),
                        outcome: Some(contract::HarnessToolOutcome::Failed),
                        ui: Vec::new(),
                        media: Vec::new(),
                        duration_ms: Some(7),
                        pending: None,
                        thread: None,
                    });
                    emit(HarnessEvent::Error {
                        agent: AGENT.to_owned(),
                        error: HarnessErrorInfo {
                            message: error.clone(),
                        },
                        thread: None,
                    });

                    return typecrate_harness::contract::TurnOutcome {
                        usage: None,
                        error: Some(error.clone()),
                        cancelled: false,
                        messages: vec![
                            HarnessMessage::User {
                                content: prompt,
                                attachments,
                                included: None,
                                message_id: None,
                            },
                            HarnessMessage::Assistant {
                                content: "committed before the remote failure".to_owned(),
                                tool_calls: Vec::new(),
                                reasoning: None,
                                included: None,
                                reasoning_included: None,
                                message_id: None,
                            },
                            HarnessMessage::Tool {
                                content: error.clone(),
                                tool_call_id: "call-remote".to_owned(),
                                name: "remote".to_owned(),
                                attachments: Vec::new(),
                                outcome: Some(contract::HarnessToolOutcome::Failed),
                                included: None,
                                message_id: None,
                            },
                        ],
                        stop_reason: Some("api-error".to_owned()),
                        unused_steering: Vec::new(),
                    };
                }
                Script::CloseSteer {
                    closed,
                    release,
                    answer,
                } => {
                    // Closing only the receiver leaves the store's sender and active owner in place,
                    // which makes the next production send fail deterministically.
                    drop(steering.take());
                    closed
                        .send(())
                        .await
                        .expect("the test observes the closed channel");
                    let mut release = release;
                    tokio::select! {
                        Some(()) = release.recv() => {}
                        () = signal.cancelled() => {}
                    }
                    answer
                }
                Script::Steer { answer } => {
                    let mut receiver = steering
                        .take()
                        .expect("a live run owns its conversation's steer channel");
                    let steered = receiver
                        .recv()
                        .await
                        .expect("the store delivers a steer to the live run");

                    Answer {
                        text: format!("{}>{steered}", answer.text),
                        ..answer
                    }
                }
                Script::SteerCapture { answer } => {
                    let mut receiver = steering
                        .take()
                        .expect("a live run owns its conversation's steer channel");
                    let steered = receiver
                        .recv()
                        .await
                        .expect("the store delivers the mailbox steer to the next run");
                    let options = typecrate_harness::run_options::take_steer_options(
                        &session_id,
                        &thread_id,
                        &steered,
                    );
                    captured_steers
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .push((steered.clone(), options));

                    Answer {
                        text: format!("{}>{steered}", answer.text),
                        ..answer
                    }
                }
                Script::SteerPair => {
                    let mut receiver = steering
                        .take()
                        .expect("a live run owns its conversation's steer channel");
                    let first = receiver.recv().await.expect("the first identical steer");
                    let first_options = typecrate_harness::run_options::take_steer_options(
                        &session_id,
                        &thread_id,
                        &first,
                    );
                    let second = receiver.recv().await.expect("the second identical steer");
                    let second_options = typecrate_harness::run_options::take_steer_options(
                        &session_id,
                        &thread_id,
                        &second,
                    );
                    steer_option_pairs
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .push((first_options, second_options));

                    return typecrate_harness::contract::TurnOutcome {
                        usage: None,
                        error: None,
                        cancelled: false,
                        messages: Vec::new(),
                        stop_reason: None,
                        unused_steering: Vec::new(),
                    };
                }
                Script::SteerFail { error } => {
                    let mut receiver = steering
                        .take()
                        .expect("a live run owns its conversation's steer channel");
                    let mut drained: Vec<String> = Vec::new();

                    // Wait for the steer (the deterministic half), then take anything that arrived
                    // behind it, in order.
                    drained.push(
                        receiver
                            .recv()
                            .await
                            .expect("the store delivers a steer to the live run"),
                    );

                    while let Ok(text) = receiver.try_recv() {
                        drained.push(text);
                    }

                    emit(HarnessEvent::Start {
                        agent: AGENT.to_owned(),
                        model: model.clone(),
                        thread: None,
                    });
                    emit(HarnessEvent::Error {
                        agent: AGENT.to_owned(),
                        error: HarnessErrorInfo {
                            message: error.clone(),
                        },
                        thread: None,
                    });

                    return typecrate_harness::contract::TurnOutcome {
                        usage: None,
                        error: Some(error),
                        cancelled: false,
                        // A failed run hands back no messages: the conversation keeps what it had.
                        messages: Vec::new(),
                        stop_reason: None,
                        // Everything this run drained is owed back, because the transcript it was
                        // appended into is rolled back (`harness.ts:6826-6837`).
                        unused_steering: drained,
                    };
                }
            };

            stream(&emit, &model, &answer.text, &answer.billed);

            typecrate_harness::contract::TurnOutcome {
                // The OUTCOME tally deliberately disagrees with the EVENT tally: the fold of the
                // recorded events is authoritative, and every run test asserts the event figure.
                usage: Some(usage(900, 900)),
                error: None,
                cancelled: signal.is_cancelled(),
                messages: vec![
                    HarnessMessage::User {
                        content: prompt,
                        attachments,

                        included: None,
                        message_id: None,
                    },
                    HarnessMessage::Assistant {
                        content: answer.text.clone(),
                        tool_calls: Vec::new(),
                        reasoning: None,

                        included: None,
                        reasoning_included: None,
                        message_id: None,
                    },
                ],
                stop_reason: Some("stop".to_owned()),
                unused_steering: Vec::new(),
            }
        })
    }
}

/// Every scripted run executes as the harness's entry agent (`sessions.ts:7046-7060`).
const AGENT: &str = "instruct";

/// Emits the four events one successful provider request produces, in the runtime's order.
fn stream(
    emit: &Arc<dyn Fn(HarnessEvent) + Send + Sync>,
    model: &str,
    text: &str,
    billed: &HarnessUsage,
) {
    emit(HarnessEvent::Start {
        agent: AGENT.to_owned(),
        model: model.to_owned(),
        thread: None,
    });
    emit(HarnessEvent::Text {
        agent: AGENT.to_owned(),
        delta: text.to_owned(),
        thread: None,
    });
    emit(HarnessEvent::Usage {
        agent: AGENT.to_owned(),
        usage: billed.clone(),
        thread: None,
    });
    emit(HarnessEvent::Done {
        agent: AGENT.to_owned(),
        message: HarnessAssistantMessage {
            role: MessageRole::Assistant,
            content: text.to_owned(),
            reasoning: String::new(),
            tool_calls: Vec::new(),
            model: model.to_owned(),
            stop_reason: HarnessStopReason::Stop,
            usage: Some(billed.clone()),
        },
        pending: None,
        thread: None,
    });
}

/// The usage shorthand: `total` is always the sum, exactly as the contract's fold computes it.
fn usage(input: u64, output: u64) -> HarnessUsage {
    HarnessUsage {
        input,
        output,
        total: input + output,
        cached: None,
    }
}

/// The tool catalogue the store projects its toolbox from.
struct MockRuntime {
    entries: Vec<typecrate_harness::contract::ToolSummary>,
}

impl MockRuntime {
    fn new() -> Self {
        Self {
            entries: vec![
                catalog_entry("probe", "Probe the fixture."),
                catalog_entry("gizmo", "Adjust a gizmo."),
            ],
        }
    }
}

fn catalog_entry(name: &str, description: &str) -> typecrate_harness::contract::ToolSummary {
    typecrate_harness::contract::ToolSummary {
        name: name.to_owned(),
        group: "fixture".to_owned(),
        description: description.to_owned(),
        tags: vec!["demo".to_owned()],
        visibility: typecrate_harness::contract::ToolVisibility::Searchable,
        availability: None,
        session_bound: false,
    }
}

impl ToolRuntime for MockRuntime {
    fn declarations(&self, policy: &ToolPolicy) -> Vec<typecrate_harness::contract::ToolDecl> {
        self.entries
            .iter()
            .filter(|entry| policy.enabled.contains(&entry.name))
            .map(|entry| typecrate_harness::contract::ToolDecl {
                name: entry.name.clone(),
                description: entry.description.clone(),
                parameters: Some(json!({"type": "object"})),
            })
            .collect()
    }

    fn summaries(&self) -> Vec<typecrate_harness::contract::ToolSummary> {
        self.entries.clone()
    }

    /// The mock has no listing rule: every row it holds is both listed and part of a session
    /// toolbox (`ports.rs`'s two summaries methods).
    fn catalogue_summaries(&self) -> Vec<typecrate_harness::contract::ToolSummary> {
        self.entries.clone()
    }

    fn detail(&self, name: &str) -> Option<typecrate_harness::contract::ToolDetail> {
        self.entries
            .iter()
            .find(|entry| entry.name == name)
            .cloned()
            .map(|summary| typecrate_harness::contract::ToolDetail {
                parameters: Some(json!({"type": "object"})),
                execution: typecrate_harness::contract::ToolExecutionScope {
                    scope: typecrate_harness::contract::ToolExecutionScopeKind::Global,
                    manual: true,
                },
                summary,
            })
    }

    fn execute(&self, ctx: ToolExecCtx) -> BoxFuture<'static, ToolExecOutcome> {
        Box::pin(async move {
            if ctx.name == "probe" {
                return ToolExecOutcome {
                    result_ok: None,
                    ok: true,
                    content: format!("probed {}", ctx.arguments),
                    panels: None,
                    media: None,
                    attachments: Vec::new(),
                    error: None,
                    duration_ms: 3,
                };
            }

            ToolExecOutcome {
                result_ok: None,
                ok: false,
                content: String::new(),
                panels: None,
                media: None,
                attachments: Vec::new(),
                error: Some(format!("unknown tool \"{}\"", ctx.name)),
                duration_ms: 0,
            }
        })
    }
}

/// The scripted fold: it states only what the events tell it, which is what makes the store's
/// one-apply-per-event discipline and its terminal `settle` observable from outside.
#[derive(Default)]
struct MockProjector {
    status: String,
    events: Vec<String>,
    settled_at: Option<u64>,
}

impl Projector for MockProjector {
    fn apply(
        &mut self,
        event: &HarnessEvent,
        _lane: Option<u64>,
        at: u64,
        index: u64,
    ) -> Vec<Value> {
        let kind = store::read::event_type_name(event).to_owned();
        self.events.push(kind.clone());

        // A display step's id IS the within-turn ordinal as a decimal string (`harness-api.ts:1792`),
        // so the ordinal the store passes has to reach the fold unchanged.
        vec![json!({"index": index, "type": kind, "at": at})]
    }

    fn summary(&self) -> Value {
        json!({
            "status": self.status,
            "eventCount": self.events.len(),
            "settledAt": self.settled_at,
        })
    }

    fn display(&self) -> Value {
        json!({"steps": self.events})
    }

    fn settle(&mut self, status: &str, at: u64) {
        self.status = status.to_owned();
        self.settled_at = Some(at);
    }
}

struct MockProjectorFactory;

impl ProjectorFactory for MockProjectorFactory {
    fn create(&self, _seed: &typecrate_harness::ports::ProjectorSeed) -> Box<dyn Projector> {
        Box::new(MockProjector::default())
    }
}

// ---------------------------------------------------------------------------
// Fixture
// ---------------------------------------------------------------------------

/// Unique per process AND per test, so a parallel `cargo test` never shares a database root.
static FIXTURE_COUNTER: AtomicUsize = AtomicUsize::new(0);

/// One store over one disposable database root, plus the doubles it runs on.
struct Fixture {
    directory: PathBuf,
    store: Store,
    executor: Arc<MockExecutor>,
    runtime: Arc<MockRuntime>,
    task_host: Arc<StoreTaskHost>,
    registry: Arc<HarnessRegistry>,
}

impl Fixture {
    fn with_scripts(name: &str, scripts: Vec<Script>) -> Self {
        Self::with_fold(name, scripts, Arc::new(MockProjectorFactory))
    }

    /// The same fixture over a caller-chosen display fold, so a test can pin what the REAL projector
    /// produces (`projector::TurnProjectorFactory`) while every other double stays scripted.
    fn with_fold(name: &str, scripts: Vec<Script>, projector: Arc<dyn ProjectorFactory>) -> Self {
        let sequence = FIXTURE_COUNTER.fetch_add(1, Ordering::Relaxed);
        let directory = typecrate_harness::package_root::repo_root()
            .join("Temp")
            .join("typecrate-harness")
            .join("store")
            .join(format!("{}-{sequence}-{name}", std::process::id()));

        let _ = std::fs::remove_dir_all(&directory);
        std::fs::create_dir_all(&directory).expect("a fixture directory is creatable");

        let deployment = settings();
        let runtime = Arc::new(MockRuntime::new());
        let executor = Arc::new(MockExecutor::new(scripts));
        let registry = Arc::new(HarnessRegistry::shipped(&deployment, Vec::new()));
        let task_host = Arc::new(StoreTaskHost::new());

        let store = Store::open(
            StoreConfig::at(&directory),
            deployment,
            Arc::new(AgentCatalogue::builtin()),
            runtime.clone(),
            executor.clone(),
            projector,
            registry.clone(),
            Arc::new(EventHub::new()),
            Some(task_host.clone()),
        );

        Self {
            directory,
            store,
            executor,
            runtime,
            task_host,
            registry,
        }
    }

    /// Creates one `instruct` session and returns its id.
    async fn session(&self, title: Option<&str>) -> String {
        let response = self
            .store
            .create_session(&CreateSessionRequest {
                harness: "instruct".to_owned(),
                title: title.map(str::to_owned),
                settings: None,
            })
            .await
            .expect("a shipped preset creates a session");

        resource_of(&response).session.id
    }

    /// `GET /sessions/:id` as the typed resource.
    async fn resource(&self, id: &str) -> typecrate_harness::contract::SessionResource {
        resource_of(
            &self
                .store
                .get_session(id)
                .await
                .expect("the session exists"),
        )
    }

    /// Opens one conversation and returns its id, reading the roster row the create answer carries.
    async fn thread(&self, id: &str, body: &Value) -> String {
        let (payload, _revision) = self
            .store
            .create_thread(id, body)
            .await
            .expect("a roster member opens a conversation");

        serde_json::from_value::<ThreadSummary>(payload["thread"].clone())
            .expect("the create answer carries a roster row")
            .id
    }

    /// Submits plain text, which takes the queue path.
    async fn submit(
        &self,
        id: &str,
        request: typecrate_harness::contract::SubmitTaskRequest,
    ) -> Result<TaskReceipt, ApiError> {
        self.store.submit_task(id, request).await.map(|value| {
            serde_json::from_value::<TaskReceipt>(value).expect("a submit answer is a receipt")
        })
    }

    /// Submits a task with no attachments and no references.
    async fn task(
        &self,
        id: &str,
        input: &str,
        thread: Option<&str>,
    ) -> Result<TaskReceipt, ApiError> {
        self.submit(
            id,
            typecrate_harness::contract::SubmitTaskRequest {
                run_options: None,
                input: input.to_owned(),
                attachments: Vec::new(),
                references: Vec::new(),
                thread_id: thread.map(str::to_owned),
            },
        )
        .await
    }

    /// Submits a task that CARRIES a clip. Attachments are never steered - the runtime's steer API is
    /// text-only - so such a submit joins the lane's backlog even while its conversation is running
    /// (`turns.rs:155-158`). This is how a test builds a real queue behind a live run.
    async fn task_with_clip(
        &self,
        id: &str,
        input: &str,
        thread: &str,
    ) -> Result<TaskReceipt, ApiError> {
        self.submit(
            id,
            contract::SubmitTaskRequest {
                run_options: None,
                input: input.to_owned(),
                attachments: vec![clip(
                    "att-1",
                    "pic.png",
                    "image/png",
                    AttachmentKind::Image,
                    "[Image 1]",
                    3,
                )],
                references: Vec::new(),
                thread_id: Some(thread.to_owned()),
            },
        )
        .await
    }

    /// One turn's durable record, read straight out of the store's own state.
    fn turn(&self, id: &str, turn_id: &str) -> persistence::SessionTurn {
        let inner = self.store.lock();
        inner
            .session(id)
            .expect("the session exists")
            .turn(turn_id)
            .expect("the turn exists")
            .record
            .clone()
    }

    /// The transcript of one conversation, from the live roster.
    fn transcript(&self, id: &str, thread_id: &str) -> Vec<HarnessMessage> {
        let inner = self.store.lock();

        inner
            .session(id)
            .expect("the session exists")
            .transcript_messages(thread_id)
            .expect("the conversation exists")
    }

    fn session_status(&self, id: &str) -> String {
        let inner = self.store.lock();

        inner
            .session(id)
            .expect("the session exists")
            .record
            .status
            .clone()
    }

    fn thread_status(&self, id: &str, thread_id: &str) -> String {
        let inner = self.store.lock();

        inner
            .session(id)
            .expect("the session exists")
            .thread(thread_id)
            .expect("the conversation exists")
            .status
            .clone()
    }

    fn turn_ids(&self, id: &str) -> Vec<String> {
        let inner = self.store.lock();

        inner.session(id).expect("the session exists").turn_ids()
    }

    /// One turn's status as the typed value the contract states.
    fn turn_status(&self, id: &str, turn_id: &str) -> SessionTurnStatus {
        let inner = self.store.lock();

        store::parse_turn_status(
            &inner
                .session(id)
                .expect("the session exists")
                .turn(turn_id)
                .expect("the turn exists")
                .record
                .status,
        )
    }

    /// The questions a run is still waiting on, which is what the contract lists (`live_actions`).
    fn waiting_actions(&self, id: &str) -> Vec<typecrate_harness::contract::PendingAction> {
        let inner = self.store.lock();

        inner
            .session(id)
            .expect("the session exists")
            .pending_action_rows()
    }

    /// Polls until `probe` answers `Some`. The timeout names the state the store never produced, so a
    /// stuck pump reads as a contract failure rather than a hang.
    async fn wait_until<T>(&self, what: &str, mut probe: impl FnMut() -> Option<T>) -> T {
        let deadline = Instant::now() + Duration::from_secs(5);

        loop {
            if let Some(value) = probe() {
                return value;
            }

            assert!(Instant::now() < deadline, "the store never reached {what}");

            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }

    /// Waits for one turn to report `want`, then hands back its record.
    async fn wait_turn(
        &self,
        id: &str,
        turn_id: &str,
        want: SessionTurnStatus,
    ) -> persistence::SessionTurn {
        let status = store::turn_status_str(want).to_owned();

        self.wait_until(&format!("turn {turn_id} to settle as {status}"), || {
            let record = self.turn(id, turn_id);
            (record.status == status).then_some(record)
        })
        .await
    }

    /// Waits for one turn to reach `running`, which is the precondition every steer/cancel test needs.
    async fn wait_running(&self, id: &str, turn_id: &str) {
        self.wait_until(&format!("turn {turn_id} to start"), || {
            (self.turn(id, turn_id).status == "running").then_some(())
        })
        .await;
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

/// The deployment settings a fixture runs with: the configured origin plus no credential, which is
/// the pair the registry tests use.
fn settings() -> HarnessRuntimeSettings {
    HarnessRuntimeSettings {
        base_url: "http://localhost:8800/providers/private/v1".to_owned(),
        api_key: String::new(),
        model: "merge/ds4-flash".to_owned(),
    }
}

/// `{"session": ...}` as the typed envelope.
fn resource_of(response: &Value) -> typecrate_harness::contract::SessionResource {
    serde_json::from_value::<SessionResponse>(response.clone())
        .expect("a session answer is a session resource")
        .session
}

/// A `Query` from name/value pairs, so a route's filter reads like a URL.
fn query(pairs: &[(&str, &str)]) -> Query {
    pairs
        .iter()
        .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
        .collect()
}

/// A valid clip whose payload satisfies BOTH the size rule and the media-signature rule: a PNG clip
/// has to open with the PNG magic bytes or the validator refuses it (`attachments.rs:551-555`), and
/// `size` has to equal the DECODED length. `bytes` is therefore a floor, not the literal length.
fn clip(
    id: &str,
    name: &str,
    mime: &str,
    kind: AttachmentKind,
    marker: &str,
    bytes: usize,
) -> HarnessAttachment {
    let mut raw = vec![0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a];
    raw.resize(bytes.max(raw.len()), b'u');

    HarnessAttachment {
        id: id.to_owned(),
        kind,
        marker: marker.to_owned(),
        name: name.to_owned(),
        mime: mime.to_owned(),
        size: u64::try_from(raw.len()).unwrap_or(u64::MAX),
        data: base64::engine::general_purpose::STANDARD.encode(&raw),
    }
}

/// The two facts every refusal test pins: the status AND the exact sentence.
fn refused(error: ApiError) -> (u16, String) {
    (error.status, error.message)
}

/// The session ids the durable document holds, which is the only honest durability check.
fn persisted_ids(store: &Store) -> Vec<String> {
    persistence::read_harness_database(&store.config().root)
        .expect("the document is readable")
        .expect("the tree exists")
        .sessions
        .iter()
        .map(|record| record.id.clone())
        .collect()
}

/// Commits a sync mutation the way the HTTP stage does: reconcile the snapshot, then write, bump and
/// publish through `Store::commit`.
fn commit_mutation(store: &Store, id: &str, resources: &[&str]) -> u64 {
    {
        let mut inner = store.lock();
        let state = inner.session_mut(id).expect("the session exists");
        state.sync_core();
    }

    let mut outcome = store::CommitOutcome::touch(id);
    for resource in resources {
        outcome
            .bumps
            .push(((*resource).to_owned(), Some(id.to_owned())));
    }

    store
        .commit(&store.lock(), id, &mut outcome)
        .expect("the mutation is durable")
}

// ---------------------------------------------------------------------------
// 1. Create, read, list, refuse
// ---------------------------------------------------------------------------

#[tokio::test]
async fn creating_a_session_reports_the_contract_resource_and_an_exactly_full_page_ends() {
    let fixture = Fixture::with_scripts("create", Vec::new());
    let store = &fixture.store;

    let response = store
        .create_session(&CreateSessionRequest {
            harness: "instruct".to_owned(),
            title: Some("  Named conversation  ".to_owned()),
            settings: None,
        })
        .await
        .expect("a shipped preset creates a session");
    let created = resource_of(&response);

    // A session id is an opaque UUID v4 (`ids::new_session_id`), which is what makes it safe to
    // put in a URL and a cursor.
    uuid::Uuid::parse_str(&created.session.id).expect("a session id is a uuid");
    // `normalize_title` trims and keeps the text (`sessions.ts:1775`); 200 characters is the cap.
    assert_eq!(created.session.title.as_deref(), Some("Named conversation"));
    assert_eq!(created.session.harness, "instruct");
    assert_eq!(created.session.status, SessionStatus::Idle);
    assert_eq!(created.session.model, "merge/ds4-flash");
    // A fresh session has no turns and no conversations, and `queue_depth` is ABSENT rather than 0
    // while nothing is pending (`api-reads.ts:203-205`).
    assert_eq!(created.session.turn_count, 0);
    assert_eq!(created.session.thread_count, 0);
    assert_eq!(created.session.queue_depth, None);
    assert_eq!(created.session.last_error, None);
    // The live model map states the model EVERY member agent runs, not the operator's overrides: the
    // frozen roster's agents all resolve to the deployment model until a PATCH names another one
    // (`read.rs:317 agent_models_of`).
    assert_eq!(
        created.agent_models,
        std::collections::BTreeMap::from([
            ("debugger".to_owned(), "merge/ds4-flash".to_owned()),
            ("general".to_owned(), "merge/ds4-flash".to_owned()),
            ("instruct".to_owned(), "merge/ds4-flash".to_owned()),
            ("research".to_owned(), "merge/ds4-flash".to_owned()),
            ("reviewer".to_owned(), "merge/ds4-flash".to_owned()),
            ("summarizer".to_owned(), "merge/ds4-flash".to_owned()),
            ("workspace".to_owned(), "merge/ds4-flash".to_owned()),
        ]),
        "every member of the frozen definition has a live model entry"
    );
    assert_eq!(created.pending_action_count, 0);
    assert_eq!(created.created_tool_count, 0);
    assert_eq!(created.created_tool_limit, 32);
    // The deployment's own thread-execution knob, stated by the store's runtime snapshot
    // (`session.rs:825 runtime_snapshot`): `inline` is the built-in default (`config.ts`).
    assert_eq!(created.runtime_execution, "inline");
    // The revision a read reports IS the hub's counter for that session: two readers of one figure
    // cannot disagree, which is what makes `X-Harness-Revision` trustworthy.
    assert_eq!(
        created.session.revision,
        store.revision_of(&created.session.id)
    );

    // The frozen definition the session was built with, by identified read.
    let definition = store
        .session_definition(&created.session.id)
        .await
        .expect("the frozen definition is readable");
    let definition = serde_json::from_value::<SessionDefinitionResponse>(definition)
        .expect("a definition answer is a definition resource");
    // `SessionDefinitionResponse` wraps the resource, which flattens the definition card.
    let definition = definition.definition;
    assert_eq!(definition.session_id, created.session.id);
    assert_eq!(definition.definition.card.name, "instruct");
    assert!(
        definition.current,
        "a fresh session is at the current revision"
    );

    // The resource and the create answer agree on every counter, including the definition stamp:
    // a reload of the same figure must not move it.
    let reread = fixture.resource(&created.session.id).await;
    assert_eq!(reread.definition_revision, created.definition_revision);
    assert_eq!(reread, created);

    // The shipped preset the session was built from is in the registry the store holds.
    assert_eq!(
        fixture.registry.find("instruct").expect("shipped").name,
        "instruct"
    );

    // A second session, so a page can be EXACTLY full: an exactly-full page that has reached a known
    // total ends the collection rather than pointing at an empty one (`api-paging.ts:130-136`).
    let second = resource_of(
        &store
            .create_session(&CreateSessionRequest {
                harness: "instruct".to_owned(),
                title: None,
                settings: None,
            })
            .await
            .expect("the second session"),
    );

    let page = store
        .list_sessions(&query(&[("limit", "1")]))
        .await
        .expect("the list is readable");
    let first =
        serde_json::from_value::<typecrate_harness::contract::SessionSummaryPage>(page.clone())
            .expect("a list answer is a session page");
    assert_eq!(first.items.len(), 1);
    assert_eq!(first.items[0].id, created.session.id);
    // `limit` echoes the EFFECTIVE page size, i.e. what this page actually carries.
    assert_eq!(first.meta.limit, 1);
    let cursor = first
        .meta
        .next_cursor
        .expect("a page that has more behind it names the next one");

    let next = serde_json::from_value::<typecrate_harness::contract::SessionSummaryPage>(
        store
            .list_sessions(&query(&[("limit", "1"), ("cursor", &cursor)]))
            .await
            .expect("the second page is readable"),
    )
    .expect("a list answer is a session page");
    assert_eq!(next.items.len(), 1);
    assert_eq!(next.items[0].id, second.session.id);
    assert_eq!(next.meta.next_cursor, None);

    // The collection's own order is insertion order - `store.liveSessions()` is a Map walk and TS
    // never sorts this page (`sessions.ts:1651-1653`).
    let all = serde_json::from_value::<typecrate_harness::contract::SessionSummaryPage>(
        store.list_sessions(&Query::new()).await.expect("the page"),
    )
    .expect("a list answer is a session page");
    assert_eq!(
        all.items
            .iter()
            .map(|row| row.id.clone())
            .collect::<Vec<_>>(),
        vec![created.session.id.clone(), second.session.id.clone()]
    );
    assert_eq!(all.meta.next_cursor, None);

    // Both sessions are durable. The document's array order is NOT asserted: `database_of` walks the
    // session MAP (`mod.rs:1181`), whose order is not the store's insertion order, which is a
    // deviation from TS's `Array.from(liveSessions().values())` worth reporting (see knowledge.md).
    let mut durable = persisted_ids(store);
    durable.sort();
    let mut wanted = vec![created.session.id.clone(), second.session.id.clone()];
    wanted.sort();
    assert_eq!(durable, wanted);

    // A foreign cursor is refused with the sentence that names the parameter, and the two failure
    // kinds are distinct: an undecodable token versus a token this server did not issue in THIS epoch
    // (`api-paging.ts:54-87`).
    assert_eq!(
        refused(
            store
                .list_sessions(&query(&[("cursor", "!!!!")]))
                .await
                .unwrap_err()
        ),
        (
            400,
            "Query parameter \"cursor\" is not a cursor this server issued.".to_owned(),
        )
    );
    // `not-a-cursor` decodes cleanly but carries another epoch half, so it is stale/foreign.
    assert_eq!(
        refused(
            store
                .list_sessions(&query(&[("cursor", "bm90LWEtY3Vyc29y")]))
                .await
                .unwrap_err()
        ),
        (
            400,
            "Query parameter \"cursor\" is stale or foreign; restart from the first page."
                .to_owned(),
        )
    );
}

#[tokio::test]
async fn a_session_refusal_names_the_harness_and_the_session() {
    let fixture = Fixture::with_scripts("refusals", Vec::new());
    let store = &fixture.store;

    // The lookup is alias-aware and the refusal quotes the trimmed name the caller asked for
    // (`sessions.ts:1827-1831`).
    assert_eq!(
        refused(
            store
                .create_session(&CreateSessionRequest {
                    harness: "  nope  ".to_owned(),
                    title: None,
                    settings: None,
                })
                .await
                .unwrap_err()
        ),
        (404, "Unknown harness \"nope\".".to_owned())
    );

    assert_eq!(
        refused(
            store
                .create_session(&CreateSessionRequest {
                    harness: "   ".to_owned(),
                    title: None,
                    settings: None,
                })
                .await
                .unwrap_err()
        ),
        (400, "A session requires a harness name.".to_owned())
    );

    // One sentence for a missing session on every route (`sessions.ts:989`).
    assert_eq!(
        refused(store.get_session("gone").await.unwrap_err()),
        (404, "Unknown session \"gone\".".to_owned())
    );
    assert_eq!(
        refused(store.reset_session("gone").await.unwrap_err()),
        (404, "Unknown session \"gone\".".to_owned())
    );
    assert_eq!(
        refused(
            store
                .update_session("gone", &json!({"title": "x"}))
                .await
                .unwrap_err()
        ),
        (404, "Unknown session \"gone\".".to_owned())
    );
    assert_eq!(
        refused(store.delete_session("gone").await.unwrap_err()),
        (404, "Unknown session \"gone\".".to_owned())
    );
    assert_eq!(
        refused(store.cancel_session("gone", true).await.unwrap_err()),
        (404, "Unknown session \"gone\".".to_owned())
    );
    assert_eq!(
        refused(store.list_threads("gone", &Query::new()).await.unwrap_err()),
        (404, "Unknown session \"gone\".".to_owned())
    );
    assert_eq!(
        refused(store.session_agents("gone").await.unwrap_err()),
        (404, "Unknown session \"gone\".".to_owned())
    );

    // An empty body is a 400 no-op rather than a silent success (`api.ts:2030-2036`).
    let id = fixture.session(None).await;
    assert_eq!(
        refused(store.update_session(&id, &json!({})).await.unwrap_err()).0,
        400
    );
}

#[tokio::test]
async fn run_options_survive_submit_persistence_and_build_input() {
    let fixture = Fixture::with_scripts("run-options", vec![Script::Ok(Answer::new("done", 1, 1))]);
    let id = fixture.session(None).await;
    let options = contract::RunOptions {
        run: Some("run-1".to_owned()),
        lease: Some("lease-1".to_owned()),
        story: Some("story-1".to_owned()),
        phase: Some("critic".to_owned()),
        brief: Some("brief".to_owned()),
        role: Some("editor".to_owned()),
        parent_lease: Some("parent-1".to_owned()),
        remote_tools: (0..57)
            .map(|index| contract::ToolDecl {
                name: format!("remote_{index}"),
                description: "remote".to_owned(),
                parameters: Some(json!({"type":"object"})),
            })
            .collect(),
        allowed_tools: Some(vec!["remote_0".to_owned()]),
        allow_native_controls: false,
        suppress_tool_request: true,
        knowledge_owner: Some("storyline:story-1".to_owned()),
    };
    let receipt = fixture
        .submit(
            &id,
            contract::SubmitTaskRequest {
                input: "run".to_owned(),
                attachments: Vec::new(),
                references: Vec::new(),
                thread_id: None,
                run_options: Some(options.clone()),
            },
        )
        .await
        .expect("submit accepted");
    let record = fixture
        .wait_turn(&id, &receipt.turn_id, SessionTurnStatus::Done)
        .await;
    assert_eq!(
        typecrate_harness::run_options::from_turn(&record),
        Some(options.clone())
    );
    let observed = fixture.executor.observed();
    assert_eq!(observed.len(), 1);
    assert_eq!(observed[0].run_options, Some(options));
    let remote = observed[0]
        .tools
        .iter()
        .filter(|name| name.starts_with("remote_"))
        .cloned()
        .collect::<Vec<_>>();
    assert_eq!(remote, vec!["remote_0".to_owned()]);
}

#[tokio::test]
async fn identical_steers_keep_optionless_then_option_snapshots_in_arrival_order() {
    let fixture = Fixture::with_scripts("steer-options-fifo", vec![Script::SteerPair]);
    let id = fixture.session(None).await;
    let thread = fixture
        .thread(&id, &json!({"agent":"instruct","origin":"host"}))
        .await;
    let seed = fixture
        .submit(
            &id,
            contract::SubmitTaskRequest {
                run_options: None,
                input: "seed".to_owned(),
                attachments: Vec::new(),
                references: Vec::new(),
                thread_id: Some(thread.clone()),
            },
        )
        .await
        .expect("the running seed");
    fixture.wait_running(&id, &seed.turn_id).await;

    let steer = |options| contract::SubmitTaskRequest {
        run_options: options,
        input: "same-text".to_owned(),
        attachments: Vec::new(),
        references: Vec::new(),
        thread_id: Some(thread.clone()),
    };
    fixture
        .submit(&id, steer(None))
        .await
        .expect("the first optionless identical steer");
    let options = contract::RunOptions {
        run: Some("second-steer".to_owned()),
        ..Default::default()
    };
    fixture
        .submit(&id, steer(Some(options.clone())))
        .await
        .expect("the second option-bearing identical steer");

    fixture
        .wait_turn(&id, &seed.turn_id, SessionTurnStatus::Done)
        .await;
    assert_eq!(
        fixture.executor.steer_option_pairs(),
        vec![(None, Some(options))],
        "the first text must consume the optionless marker, not the second text's snapshot"
    );
}

#[tokio::test]
async fn failed_steer_send_restores_owner_options_for_queued_submit() {
    let (closed_tx, mut closed_rx) = mpsc::channel(1);
    let (release_tx, release_rx) = mpsc::channel(1);
    let fixture = Fixture::with_scripts(
        "steer-send-rollback-queued",
        vec![
            Script::CloseSteer {
                closed: closed_tx,
                release: release_rx,
                answer: Answer::new("owner done", 1, 1),
            },
            Script::Ok(Answer::new("queued done", 2, 2)),
        ],
    );
    let id = fixture.session(None).await;
    let thread = fixture
        .thread(&id, &json!({"agent":"instruct","origin":"host"}))
        .await;
    let options_a = contract::RunOptions {
        run: Some("owner-a".to_owned()),
        lease: Some("owner-lease-a".to_owned()),
        ..Default::default()
    };
    let options_b = contract::RunOptions {
        run: Some("queued-b".to_owned()),
        lease: Some("queued-lease-b".to_owned()),
        ..Default::default()
    };
    let request = |input: &str, options: contract::RunOptions| contract::SubmitTaskRequest {
        run_options: Some(options),
        input: input.to_owned(),
        attachments: Vec::new(),
        references: Vec::new(),
        thread_id: Some(thread.clone()),
    };

    let owner = fixture
        .submit(&id, request("seed", options_a.clone()))
        .await
        .expect("the owner run starts with A");
    fixture.wait_running(&id, &owner.turn_id).await;
    closed_rx
        .recv()
        .await
        .expect("the owner closes its steer receiver");

    let queued = fixture
        .submit(&id, request("queued fallback", options_b.clone()))
        .await
        .expect("the failed send falls back to a queued turn");
    assert_eq!(queued.steered, None);
    assert_ne!(queued.turn_id, owner.turn_id);
    assert_eq!(queued.status, SessionTurnStatus::Queued);

    assert_eq!(
        typecrate_harness::run_options::from_turn(&fixture.turn(&id, &owner.turn_id)),
        Some(options_a.clone()),
        "the live owner never loses A to the rejected steer B"
    );
    assert_eq!(
        fixture
            .store
            .current_remote_run(&id, &thread)
            .expect("the owner is still active")
            .options,
        Some(options_a.clone())
    );
    assert_eq!(
        typecrate_harness::run_options::from_turn(&fixture.turn(&id, &queued.turn_id)),
        Some(options_b.clone()),
        "the queued fallback target alone owns B"
    );
    assert_eq!(
        typecrate_harness::run_options::take_steer_options(&id, &thread, "queued fallback"),
        None,
        "the failed live-send marker is removed rather than reused by the queued turn"
    );

    let persisted = persisted_session(&fixture.store, &id);
    let persisted_owner = persisted
        .turns
        .iter()
        .find(|turn| turn.id == owner.turn_id)
        .expect("the owner is durable");
    let persisted_queued = persisted
        .turns
        .iter()
        .find(|turn| turn.id == queued.turn_id)
        .expect("the queued fallback is durable");
    assert_eq!(
        typecrate_harness::run_options::from_turn(persisted_owner),
        Some(options_a.clone())
    );
    assert_eq!(
        typecrate_harness::run_options::from_turn(persisted_queued),
        Some(options_b.clone())
    );

    release_tx.send(()).await.expect("the owner can finish");
    fixture
        .wait_turn(&id, &owner.turn_id, SessionTurnStatus::Done)
        .await;
    fixture
        .wait_turn(&id, &queued.turn_id, SessionTurnStatus::Done)
        .await;
    assert_eq!(
        fixture
            .executor
            .observed()
            .iter()
            .map(|run| run.run_options.clone())
            .collect::<Vec<_>>(),
        vec![Some(options_a.clone()), Some(options_b)],
        "subsequent lifecycle runs receive their own original snapshots"
    );
    assert_eq!(
        typecrate_harness::run_options::from_turn(&fixture.turn(&id, &owner.turn_id)),
        Some(options_a)
    );
}

#[tokio::test]
async fn failed_steer_send_restores_owner_options_for_thread_send_mailbox() {
    let (closed_tx, mut closed_rx) = mpsc::channel(1);
    let (release_tx, release_rx) = mpsc::channel(1);
    let fixture = Fixture::with_scripts(
        "steer-send-rollback-mailbox",
        vec![
            Script::CloseSteer {
                closed: closed_tx,
                release: release_rx,
                answer: Answer::new("owner done", 1, 1),
            },
            Script::SteerCapture {
                answer: Answer::new("mailbox done", 2, 2),
            },
        ],
    );
    let id = fixture.session(None).await;
    let thread = fixture
        .thread(&id, &json!({"agent":"instruct","origin":"host"}))
        .await;
    let options_a = contract::RunOptions {
        run: Some("mailbox-owner-a".to_owned()),
        lease: Some("mailbox-owner-lease-a".to_owned()),
        ..Default::default()
    };
    let options_b = contract::RunOptions {
        run: Some("mailbox-fallback-b".to_owned()),
        lease: Some("mailbox-fallback-lease-b".to_owned()),
        ..Default::default()
    };

    let owner = fixture
        .submit(
            &id,
            contract::SubmitTaskRequest {
                run_options: Some(options_a.clone()),
                input: "seed".to_owned(),
                attachments: Vec::new(),
                references: Vec::new(),
                thread_id: Some(thread.clone()),
            },
        )
        .await
        .expect("the owner run starts with A");
    fixture.wait_running(&id, &owner.turn_id).await;
    closed_rx
        .recv()
        .await
        .expect("the owner closes its steer receiver");

    let receipt = fixture
        .store
        .thread_send_with_options(typecrate_harness::store::threads::ThreadSendRequest {
            session_id: &id,
            caller: "",
            sender_agent: "instruct",
            branch_claim: None,
            target: &thread,
            message: "mailbox fallback",
            run_options: Some(&options_b),
        })
        .expect("the closed live channel degrades to the durable mailbox");
    assert_eq!(receipt["delivered"], json!("queued"));
    let mailbox_text = "from agent \"instruct\":\nmailbox fallback".to_owned();

    assert_eq!(
        typecrate_harness::run_options::from_turn(&fixture.turn(&id, &owner.turn_id)),
        Some(options_a.clone()),
        "threadSend restores A on the old owner before registering mailbox B"
    );
    assert_eq!(
        fixture
            .store
            .current_remote_run(&id, &thread)
            .expect("the owner is still active")
            .options,
        Some(options_a.clone())
    );
    let (mailbox, active) = {
        let inner = fixture.store.lock();
        let state = inner.session(&id).expect("the session");
        (
            state
                .steer_mailbox
                .get(&thread)
                .map(|records| {
                    records
                        .iter()
                        .map(|record| record.prompt.clone())
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default(),
            state.steer_active,
        )
    };
    assert_eq!(mailbox, vec![mailbox_text.clone()]);
    assert_eq!(active, 1);

    let persisted = persisted_session(&fixture.store, &id);
    let persisted_owner = persisted
        .turns
        .iter()
        .find(|turn| turn.id == owner.turn_id)
        .expect("the owner is durable");
    assert_eq!(
        typecrate_harness::run_options::from_turn(persisted_owner),
        Some(options_a.clone()),
        "the mailbox handoff persists the restored owner, not rejected B"
    );
    let durable_mailbox = store::restore_steer_mailbox(&persisted.core);
    assert_eq!(
        durable_mailbox.get(&thread).map(|records| {
            records
                .iter()
                .map(|record| record.prompt.clone())
                .collect::<Vec<_>>()
        }),
        Some(vec![mailbox_text.clone()]),
        "the accepted fallback text is durable"
    );

    release_tx.send(()).await.expect("the owner can finish");
    fixture
        .wait_turn(&id, &owner.turn_id, SessionTurnStatus::Done)
        .await;
    let retry = fixture
        .task(&id, "try again", Some(&thread))
        .await
        .expect("the next run accepts the mailbox handoff");
    fixture
        .wait_turn(&id, &retry.turn_id, SessionTurnStatus::Done)
        .await;

    assert_eq!(
        fixture.executor.captured_steers(),
        vec![(mailbox_text.clone(), Some(options_b.clone()))],
        "the next run consumes exactly the fallback target's B marker"
    );
    assert_eq!(
        typecrate_harness::run_options::take_steer_options(&id, &thread, &mailbox_text),
        None,
        "the single fallback registration is not left for an unrelated identical steer"
    );
    assert_eq!(
        typecrate_harness::run_options::from_turn(&fixture.turn(&id, &owner.turn_id)),
        Some(options_a.clone())
    );

    let persisted = persisted_session(&fixture.store, &id);
    let persisted_owner = persisted
        .turns
        .iter()
        .find(|turn| turn.id == owner.turn_id)
        .expect("the settled owner remains durable");
    assert_eq!(
        typecrate_harness::run_options::from_turn(persisted_owner),
        Some(options_a)
    );
}

#[tokio::test]
async fn remote_run_lookup_uses_the_active_run_and_exact_continuation_turn() {
    let (release, receiver) = mpsc::channel(1);
    let fixture = Fixture::with_scripts(
        "remote-correlation",
        vec![
            Script::Park {
                release: receiver,
                answer: Answer::new("A", 1, 1),
            },
            Script::Ok(Answer::new("B", 1, 1)),
        ],
    );
    let id = fixture.session(None).await;
    let thread = fixture
        .thread(&id, &json!({"agent":"instruct","origin":"host"}))
        .await;
    let options_a = contract::RunOptions {
        run: Some("run-a".to_owned()),
        ..Default::default()
    };
    let options_b = contract::RunOptions {
        run: Some("run-b".to_owned()),
        ..Default::default()
    };
    let submit =
        |input: &str, options: contract::RunOptions, with_clip: bool| contract::SubmitTaskRequest {
            input: input.to_owned(),
            attachments: if with_clip {
                vec![clip(
                    "att-correlation",
                    "pic.png",
                    "image/png",
                    AttachmentKind::Image,
                    "[Image 1]",
                    3,
                )]
            } else {
                Vec::new()
            },
            references: Vec::new(),
            thread_id: Some(thread.clone()),
            run_options: Some(options),
        };
    let first = fixture
        .submit(&id, submit("A", options_a.clone(), false))
        .await
        .expect("the active submit");
    fixture.wait_running(&id, &first.turn_id).await;
    // An attachment deliberately forces B onto the backlog instead of steering A.
    let second = fixture
        .submit(&id, submit("B", options_b.clone(), true))
        .await
        .expect("the queued submit");
    assert_eq!(fixture.turn(&id, &second.turn_id).status, "queued");

    let current = fixture
        .store
        .current_remote_run(&id, &thread)
        .expect("the active run, not the queued sibling");
    assert_eq!(current.turn_id, first.turn_id);
    assert_eq!(current.options, Some(options_a.clone()));
    let exact_queued = fixture
        .store
        .remote_run_for_turn(&id, &thread, &second.turn_id)
        .expect("an explicitly addressed queued turn");
    assert_eq!(exact_queued.turn_id, second.turn_id);
    assert_eq!(exact_queued.options, Some(options_b.clone()));
    assert!(
        fixture
            .store
            .remote_run_for_turn(&id, &thread, "missing-turn")
            .is_none()
    );

    // With no active run, continuation lookup uses only the exact idle carrier. A newer terminal
    // row and a missing carrier must never be guessed from the conversation's newest turn.
    {
        let mut inner = fixture.store.lock();
        inner
            .continuation_turns
            .insert((id.clone(), thread.clone()), first.turn_id.clone());
        let state = inner.session_mut(&id).expect("the session");
        state.active.clear();
        state
            .turns
            .get_mut(&first.turn_id)
            .expect("the first turn")
            .record
            .status = "done".to_owned();
        state
            .turns
            .get_mut(&second.turn_id)
            .expect("the queued turn")
            .record
            .status = "done".to_owned();
    }
    assert!(
        fixture
            .store
            .remote_run_for_turn(&id, &thread, &second.turn_id)
            .is_none(),
        "terminal identities are not active lifecycle callbacks"
    );
    let continuation = fixture
        .store
        .continuation_remote_run(&id, &thread)
        .expect("the exact terminal continuation");
    assert_eq!(continuation.turn_id, first.turn_id);
    assert_eq!(continuation.options, Some(options_a));
    fixture
        .store
        .lock()
        .continuation_turns
        .insert((id.clone(), thread.clone()), "missing-turn".to_owned());
    assert!(
        fixture
            .store
            .continuation_remote_run(&id, &thread)
            .is_none()
    );

    release.send(()).await.expect("release the parked run");
}

// ---------------------------------------------------------------------------
// 2. The queue path, end to end
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_queued_submit_runs_the_turn_and_the_record_keeps_every_event() {
    let answer = Answer::new("the answer", 7, 3);
    let fixture = Fixture::with_scripts("run", vec![Script::Ok(answer.clone())]);
    let store = &fixture.store;
    let id = fixture.session(None).await;
    // A top-level conversation is a HOST conversation: `thread_count` counts host threads only,
    // because an agent's own lane is internal plumbing (`api-reads.ts:175-177 hostThreads`).
    let thread = fixture
        .thread(&id, &json!({"agent": "instruct", "origin": "host"}))
        .await;

    let receipt = fixture
        .task(&id, "  do the thing  ", Some(&thread))
        .await
        .expect("the submit is accepted");

    // The 202 is a QUEUED receipt: the pump has claimed nothing yet, and the position counts this
    // submit as the first waiting task (`api.ts:2195-2244`).
    assert_eq!(receipt.session_id, id);
    assert_eq!(receipt.turn_id, fixture.turn_ids(&id)[0]);
    assert_eq!(receipt.status, SessionTurnStatus::Queued);
    assert_eq!(receipt.thread_id, thread);
    assert_eq!(receipt.steered, None);
    assert_eq!(receipt.steered_thread_id, None);
    assert_eq!(receipt.queue_position, Some(1));
    assert_eq!(
        receipt.links.turn,
        format!(
            "{}/sessions/{id}/turns/{}",
            contract::HARNESS_API_ROOT,
            receipt.turn_id
        )
    );
    assert_eq!(
        receipt.links.turns,
        format!("{}/sessions/{id}/turns", contract::HARNESS_API_ROOT)
    );
    assert_eq!(
        receipt.links.thread,
        format!(
            "{}/sessions/{id}/threads/{thread}",
            contract::HARNESS_API_ROOT
        )
    );
    assert_eq!(
        receipt.links.stream,
        format!("{}/stream", contract::HARNESS_API_ROOT)
    );

    let record = fixture
        .wait_turn(&id, &receipt.turn_id, SessionTurnStatus::Done)
        .await;

    // The index is the monotonic high-water, 0-based (`sessions.ts:5844-5845`), and the recorded
    // prompt is the TRIMMED text: the store bounds and trims before a turn exists.
    assert_eq!(record.index, 0);
    assert_eq!(record.prompt, "do the thing");
    assert_eq!(record.thread_id.as_deref(), Some(thread.as_str()));
    assert!(record.started_at.is_some(), "a run reports when it started");
    assert_eq!(record.id, receipt.turn_id);

    // The event list is EXACTLY what the run emitted, in emission order and once each: the recorder
    // is the only place a fold happens, so a live run cannot double-count (`sessions.ts:6704-6760`).
    assert_eq!(
        record
            .events
            .iter()
            .map(|entry| store::read::event_type_name(&entry.event))
            .collect::<Vec<_>>(),
        vec!["start", "text", "usage", "done"]
    );
    // `eventTimes` stays parallel with `events` (`persistence.ts:162-167`).
    assert_eq!(record.event_times.as_deref().map(<[u64]>::len), Some(4));

    // The turn's tally is the FOLD OF THE EVENTS (7/3/10), not the outcome's 900/900: the events are
    // the durable record, so they win when both exist (`sessions.ts:7139-7144`).
    assert_eq!(record.usage, Some(usage(7, 3)));

    // The projector settled exactly once, at the terminal status. The display projector owns the fold
    // and receives no turn record (stage T4), so the STAGE-T4 row stated an empty prompt pair; T5b
    // merged the record at the read boundary (`store/read.rs::TurnState::row`), so the row now carries
    // the record's own text as the bounded `promptPreview` + exact `promptChars` pair that
    // `api-reads.ts:283-284` prints - which is what the paged conversation surface shows in TypeScript.
    let (row, resource) = {
        let inner = store.lock();
        let state = inner.session(&id).expect("the session");
        let turn = state.turn(&receipt.turn_id).expect("the turn");

        (
            turn.row(),
            store::read::turn_resource_of(state, turn, store.hub()),
        )
    };
    assert_eq!(row["status"], json!("done"));
    assert_eq!(row["eventCount"], json!(4));
    assert!(row["settledAt"].is_number());
    assert!(
        row.get("prompt").is_none(),
        "the row never carries the raw prompt"
    );
    assert_eq!(row["promptPreview"], json!("do the thing"));
    assert_eq!(row["promptChars"], json!(12));
    // The row's identity members come from the record now too (`turnRowOf`'s TypeScript projector).
    assert_eq!(row["id"], json!(receipt.turn_id));
    assert_eq!(row["index"], json!(0));
    assert_eq!(row["threadId"], json!(thread));

    // The identified turn read is the one route that states the prompt verbatim, with counts beside
    // it (`harness-api.ts:1609`).
    assert_eq!(resource.prompt, "do the thing");
    assert_eq!(resource.status, SessionTurnStatus::Done);
    assert_eq!(resource.event_count, 4);
    assert_eq!(resource.event_time_count, Some(4));
    assert_eq!(resource.attachment_count, 0);
    assert_eq!(resource.steer_count, 0);
    assert_eq!(resource.usage, Some(usage(7, 3)));
    assert_eq!(resource.error, None);

    // The transcript is the executor's object, REPLACED rather than appended: `[user, assistant]`,
    // so the prompt cannot appear twice (`ports.rs:2887-2892`).
    assert_eq!(
        fixture.transcript(&id, &thread),
        vec![
            HarnessMessage::User {
                content: "do the thing".to_owned(),
                attachments: Vec::new(),

                included: None,
                message_id: None,
            },
            HarnessMessage::Assistant {
                content: "the answer".to_owned(),
                tool_calls: Vec::new(),
                reasoning: None,

                included: None,
                reasoning_included: None,
                message_id: None,
            },
        ]
    );

    // What the store handed the run: the trimmed prompt, the resolved conversation, the deployment's
    // provider trio, the enabled tools, the instruction ladder, and both hosts.
    let observed = fixture.executor.observed();
    assert_eq!(observed.len(), 1);
    let observed = &observed[0];
    assert_eq!(observed.turn_id, receipt.turn_id);
    assert_eq!(observed.index, 0);
    assert_eq!(observed.thread_id, thread);
    assert_eq!(observed.prompt, "do the thing");
    assert_eq!(observed.model, "merge/ds4-flash");
    assert_eq!(observed.attachments, 0);
    assert_eq!(
        observed.transcript_entries, 0,
        "a first turn has no history"
    );
    assert!(
        observed.steering_channel,
        "a live run owns its conversation's steer channel"
    );
    assert!(observed.action_host, "the owner-question host is wired");
    assert!(observed.task_host, "the task host is wired");
    assert!(
        !observed.system_instruction.is_empty(),
        "the instruction ladder always resolves for a roster member"
    );
    // The run is handed the enabled toolbox: only the two entries this fixture's runtime offers,
    // because a declaration cannot exist without an implementation behind it.
    let mut tools = observed.tools.clone();
    tools.sort();
    assert_eq!(tools, vec!["gizmo".to_owned(), "probe".to_owned()]);

    // The lane is released, the conversation is idle again, and the session reports idle with no
    // banner: a success clears `last_error` (`sessions.ts:7390-7405`).
    assert_eq!(fixture.thread_status(&id, &thread), "idle");
    assert_eq!(fixture.session_status(&id), "idle");
    let after = fixture.resource(&id).await;
    assert_eq!(after.session.turn_count, 1);
    assert_eq!(after.session.thread_count, 1);
    assert_eq!(after.session.queue_depth, None);
    assert_eq!(after.session.last_error, None);

    // The usage read folds the same figure the turn row carries and attributes it to the conversation
    // that produced it (`harness-api.ts:1364`).
    let folded = serde_json::from_value::<SessionUsageResponse>(
        store.session_usage(&id).await.expect("usage is readable"),
    )
    .expect("a usage answer");
    assert_eq!(folded.usage, Some(usage(7, 3)));
    assert_eq!(folded.turn_count, 1);
    assert_eq!(folded.reported_turns, 1);
    assert_eq!(
        folded.by_thread,
        vec![typecrate_harness::contract::UsageByThread {
            thread_id: thread.clone(),
            usage: usage(7, 3),
        }]
    );
    assert!(!folded.truncated);

    // The journal behind the turn is durable: `<root>/harness/sessions/<id>/events.jsonl` is the log a
    // restart replays (`mod.rs:220 sessions_dir`, `journal.rs:89-111`). Its first line is the header,
    // and every event line is the TypeScript envelope `{type,v,turnId,index,at,event}` (`journal.ts:303`)
    // with the TURN's own append position - `index` counts within the turn, not within the file.
    let journal = store.config().sessions_dir().join(&id).join("events.jsonl");
    let text = std::fs::read_to_string(&journal)
        .unwrap_or_else(|error| panic!("{} should exist: {error}", journal.display()));
    let lines: Vec<Value> = text
        .lines()
        .map(|line| serde_json::from_str(line).expect("every journal line is one JSON record"))
        .collect();

    assert_eq!(
        lines.len(),
        5,
        "the header line plus one line per recorded event, and no more"
    );
    assert_eq!(lines[0]["type"], json!("header"));
    assert_eq!(lines[0]["v"], json!(1));
    assert_eq!(lines[0]["sessionId"], json!(id.clone()));
    assert!(lines[0]["createdAt"].is_number());
    assert_eq!(
        lines[1..]
            .iter()
            .map(|line| (
                line["type"].as_str().expect("a record type"),
                line["v"].as_u64().expect("a format version"),
                line["turnId"].as_str().expect("a turnId").to_owned(),
                line["index"].as_u64().expect("an index"),
                line["event"]["type"].as_str().expect("an event type"),
            ))
            .collect::<Vec<_>>(),
        vec![
            ("event", 1, receipt.turn_id.clone(), 0, "start"),
            ("event", 1, receipt.turn_id.clone(), 1, "text"),
            ("event", 1, receipt.turn_id.clone(), 2, "usage"),
            ("event", 1, receipt.turn_id.clone(), 3, "done"),
        ],
        "the journal keeps emission order and the turn's own 0-based index per line"
    );
    assert_eq!(
        lines[1..]
            .iter()
            .map(|line| line["at"].as_u64().expect("a stamp"))
            .collect::<Vec<u64>>(),
        record
            .event_times
            .as_deref()
            .expect("the durable record keeps one stamp per event")
            .to_vec(),
        "the envelope stamp IS the record's own `eventTimes` figure for that event: one clock, three \
         surfaces - the journal line, the durable record, and the published frame \
         (`sessions.ts:7930-7961`)"
    );
    assert!(
        lines[1..]
            .iter()
            .all(|line| line["event"].get("at").is_none()),
        "an event body carries no `at` of its own, so the envelope's stamp is the single figure every \
         surface agrees on rather than one of two that could disagree"
    );
    assert!(
        lines[1..]
            .iter()
            .all(|line| line["at"].as_u64().is_some_and(|at| at > 0)),
        "the envelope stamp is a real clock figure on every line"
    );
    assert_eq!(
        lines[1..]
            .iter()
            .map(|line| {
                line.as_object()
                    .expect("an event line is an object")
                    .keys()
                    .cloned()
                    .collect::<Vec<String>>()
            })
            .collect::<Vec<Vec<String>>>(),
        vec![
            vec![
                "type".to_owned(),
                "v".to_owned(),
                "turnId".to_owned(),
                "index".to_owned(),
                "at".to_owned(),
                "event".to_owned(),
            ];
            4
        ],
        "`append` writes `type`/`v` FIRST (`journal.ts:303`) and the payload LAST, so a TS-written \
         journal and a Rust-written one diff to nothing but the payload bytes"
    );
}

#[tokio::test]
async fn a_failed_run_is_an_error_turn_and_raises_the_session_banner() {
    let fixture = Fixture::with_scripts(
        "fail",
        vec![Script::Fail {
            error: "the provider refused".to_owned(),
        }],
    );
    let id = fixture.session(None).await;
    let thread = fixture.thread(&id, &json!({"agent": "instruct"})).await;

    let receipt = fixture
        .task(&id, "boom", Some(&thread))
        .await
        .expect("submit");
    let record = fixture
        .wait_turn(&id, &receipt.turn_id, SessionTurnStatus::Error)
        .await;

    assert_eq!(record.status, "error");
    // A failed run reports no usage at all: an absent tally is "nothing was billed", not zero
    // (`harness-api.ts:1626`).
    assert_eq!(record.usage, None);
    assert_eq!(
        record
            .events
            .iter()
            .map(|entry| store::read::event_type_name(&entry.event))
            .collect::<Vec<_>>(),
        vec!["start", "error"]
    );
    // An empty `messages` means "the executor changed nothing", so the conversation keeps the
    // transcript it had - which here is none.
    assert!(fixture.transcript(&id, &thread).is_empty());

    // A failure raises the session-wide banner with the provider's text (`sessions.ts:7400-7405`).
    assert_eq!(fixture.session_status(&id), "error");
    let resource = fixture.resource(&id).await;
    assert_eq!(
        resource.session.last_error.as_deref(),
        Some("the provider refused")
    );
    assert_eq!(
        resource.session.status,
        typecrate_harness::contract::SessionStatus::Error
    );

    // The next success clears it.
    fixture
        .executor
        .queue(vec![Script::Ok(Answer::new("ok", 1, 1))]);
    let retry = fixture
        .task(&id, "again", Some(&thread))
        .await
        .expect("retry");
    fixture
        .wait_turn(&id, &retry.turn_id, SessionTurnStatus::Done)
        .await;
    assert_eq!(fixture.resource(&id).await.session.last_error, None);
    assert_eq!(fixture.session_status(&id), "idle");
}

#[tokio::test]
async fn completed_host_error_survives_shared_token_cancellation_in_store_settlement() {
    let error = "Remote callback request failed: connection refused".to_owned();
    let fixture = Fixture::with_scripts(
        "store-completed-error-cancel-race",
        vec![Script::FailCancelled {
            error: error.clone(),
        }],
    );
    let id = fixture.session(None).await;
    let thread = fixture.thread(&id, &json!({"agent":"instruct"})).await;
    let receipt = fixture
        .submit(
            &id,
            contract::SubmitTaskRequest {
                run_options: None,
                input: "run".to_owned(),
                attachments: Vec::new(),
                references: Vec::new(),
                thread_id: Some(thread.clone()),
            },
        )
        .await
        .expect("the host-error run is accepted");

    let record = fixture
        .wait_turn(&id, &receipt.turn_id, SessionTurnStatus::Error)
        .await;
    assert_eq!(record.status, "error");
    assert_eq!(
        record
            .events
            .iter()
            .map(|entry| store::read::event_type_name(&entry.event))
            .collect::<Vec<_>>(),
        vec!["start", "tool_result", "error"]
    );
    assert!(record.events.iter().any(|entry| {
        matches!(
            &entry.event,
            HarnessEvent::ToolResult {
                content,
                is_error: true,
                outcome: Some(contract::HarnessToolOutcome::Failed),
                ..
            } if content == &error
        )
    }));
    assert_eq!(
        record.extra.get("stopReason"),
        Some(&json!("api-error")),
        "the completed callback failure keeps its API classification"
    );

    let expected_history = vec![
        HarnessMessage::User {
            content: "run".to_owned(),
            attachments: Vec::new(),
            included: None,
            message_id: None,
        },
        HarnessMessage::Assistant {
            content: "committed before the remote failure".to_owned(),
            tool_calls: Vec::new(),
            reasoning: None,
            included: None,
            reasoning_included: None,
            message_id: None,
        },
        HarnessMessage::Tool {
            content: error.clone(),
            tool_call_id: "call-remote".to_owned(),
            name: "remote".to_owned(),
            attachments: Vec::new(),
            outcome: Some(contract::HarnessToolOutcome::Failed),
            included: None,
            message_id: None,
        },
    ];
    assert_eq!(
        fixture.transcript(&id, &thread),
        expected_history,
        "settlement preserves the committed host round and its exact error text"
    );
    assert_eq!(fixture.session_status(&id), "error");
    assert_eq!(
        fixture.resource(&id).await.session.last_error.as_deref(),
        Some(error.as_str())
    );

    let persisted = persisted_session(&fixture.store, &id);
    let persisted_turn = persisted
        .turns
        .iter()
        .find(|turn| turn.id == receipt.turn_id)
        .expect("the terminal turn is durable");
    assert_eq!(persisted_turn.status, "error");
    assert_eq!(
        persisted_turn.extra.get("stopReason"),
        Some(&json!("api-error"))
    );
}

// ---------------------------------------------------------------------------
// 3. Lanes: FIFO inside one, concurrency across two
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_second_submit_in_one_lane_waits_and_the_queue_page_states_the_order() {
    let (release_tx, release_rx) = mpsc::channel::<()>(1);

    let fixture = Fixture::with_scripts(
        "fifo",
        vec![
            Script::Park {
                release: release_rx,
                answer: Answer::new("first", 1, 1),
            },
            Script::Ok(Answer::new("second", 2, 2)),
            Script::Ok(Answer::new("third", 3, 3)),
        ],
    );
    let store = &fixture.store;
    let id = fixture.session(None).await;
    let thread = fixture.thread(&id, &json!({"agent": "instruct"})).await;

    let first = fixture
        .task(&id, "one", Some(&thread))
        .await
        .expect("the first submit");
    // The submit started this lane's pump, so the turn is genuinely `running` while the next two wait.
    fixture.wait_running(&id, &first.turn_id).await;

    let second = fixture
        .task_with_clip(&id, "two", &thread)
        .await
        .expect("the second submit");
    let third = fixture
        .task_with_clip(&id, "three", &thread)
        .await
        .expect("the third submit");

    // Neither one steered: a clip cannot ride a steer, so both fall through to a queued continuation
    // that keeps its bytes (`turns.rs:155-158`) - which is what makes a lane backlog observable.
    assert_eq!(second.steered, None);
    assert_eq!(third.steered, None);

    // The receipt ordinal is 1-based (`api.ts:2195-2230`): the pump ordinal plus one.
    assert_eq!(second.queue_position, Some(1));
    assert_eq!(third.queue_position, Some(2));
    assert_eq!(second.status, SessionTurnStatus::Queued);

    // The queue page is PUMP ORDER, and its `position` is the 0-based slot of that ordering - a
    // different figure from the receipt on purpose (`read.rs:1160-1162`).
    let page = serde_json::from_value::<contract::QueuedTaskPage>(
        store
            .session_queue(&id, &Query::new())
            .await
            .expect("the backlog is readable"),
    )
    .expect("a queue answer is a page");
    assert_eq!(page.items.len(), 2);
    assert_eq!(page.items[0].turn_id, second.turn_id);
    assert_eq!(page.items[0].position, 0);
    assert_eq!(
        page.items[0].index, 1,
        "the running turn still consumed index 0"
    );
    assert_eq!(page.items[0].status, SessionTurnStatus::Queued);
    assert_eq!(page.items[0].prompt_preview, "two");
    assert_eq!(page.items[0].prompt_chars, 3);
    assert_eq!(page.items[0].thread_id.as_deref(), Some(thread.as_str()));
    assert_eq!(
        page.items[0].attachment_count,
        Some(1),
        "a queued continuation carries the clip it arrived with"
    );
    assert_eq!(page.items[1].turn_id, third.turn_id);
    assert_eq!(page.items[1].position, 1);
    assert_eq!(page.items[1].index, 2);
    assert_eq!(page.meta.next_cursor, None);

    // The session row counts the backlog, which is how a rail shows a badge without a second read,
    // and reports `running` because one turn is executing (`harness-api.ts:790`).
    let resource = fixture.resource(&id).await;
    assert_eq!(resource.session.queue_depth, Some(2));
    assert_eq!(resource.session.status, SessionStatus::Running);
    assert_eq!(fixture.session_status(&id), "running");

    release_tx
        .send(())
        .await
        .expect("the parked run is released");

    for (receipt, index) in [(second, 1_u64), (third, 2)] {
        let record = fixture
            .wait_turn(&id, &receipt.turn_id, SessionTurnStatus::Done)
            .await;
        assert_eq!(record.index, index);
        assert_eq!(record.usage, Some(usage(index + 1, index + 1)));
    }

    // Strict FIFO, proven by what the executor actually RECEIVED rather than by what the queue
    // claimed (`sessions.ts:6593-6605`: the claim happens when the run starts, never at peek time).
    assert_eq!(
        fixture
            .executor
            .observed()
            .iter()
            .map(|run| run.prompt.as_str())
            .collect::<Vec<_>>(),
        vec!["one", "two", "three"]
    );

    let resource = fixture.resource(&id).await;
    assert_eq!(resource.session.status, SessionStatus::Idle);
    assert_eq!(resource.session.queue_depth, None);
    assert_eq!(resource.session.turn_count, 3);
    assert_eq!(
        fixture.turn_status(&id, &first.turn_id),
        SessionTurnStatus::Done
    );
}

#[tokio::test]
async fn two_lanes_run_at_the_same_time_while_one_lane_stays_single_flight() {
    let barrier = Arc::new(Barrier::new(2));

    let fixture = Fixture::with_scripts(
        "lanes",
        vec![
            Script::Rendezvous {
                barrier: Arc::clone(&barrier),
                answer: Answer::new("left", 1, 1),
            },
            Script::Rendezvous {
                barrier: Arc::clone(&barrier),
                answer: Answer::new("right", 2, 2),
            },
        ],
    );
    let id = fixture.session(None).await;
    let left = fixture.thread(&id, &json!({"agent": "instruct"})).await;
    let right = fixture.thread(&id, &json!({"agent": "instruct"})).await;
    assert_ne!(left, right, "each conversation is its own lane");

    let first = fixture
        .task(&id, "left", Some(&left))
        .await
        .expect("the left submit");
    let second = fixture
        .task(&id, "right", Some(&right))
        .await
        .expect("the right submit");

    // The rendezvous can only complete if BOTH runs are live at once, so reaching it is the proof
    // that the single-flight gate is per-conversation and not per-session (`sessions.ts:6655-6681`).
    for receipt in [&first, &second] {
        fixture
            .wait_turn(&id, &receipt.turn_id, SessionTurnStatus::Done)
            .await;
    }

    let observed = fixture.executor.observed();
    assert_eq!(observed.len(), 2);
    assert_ne!(observed[0].thread_id, observed[1].thread_id);
    assert_eq!(fixture.session_status(&id), "idle");

    // A third submit joins the lane it names, and the two lanes stay independent.
    fixture.executor.queue(vec![
        Script::Ok(Answer::new("left again", 1, 1)),
        Script::Ok(Answer::new("right again", 1, 1)),
    ]);
    let again = fixture
        .task(&id, "left two", Some(&left))
        .await
        .expect("a settled lane accepts work again");
    fixture
        .wait_turn(&id, &again.turn_id, SessionTurnStatus::Done)
        .await;
    assert_eq!(
        fixture
            .executor
            .observed()
            .last()
            .expect("the run happened")
            .thread_id,
        left
    );
}

// ---------------------------------------------------------------------------
// 4. Steering
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_submit_to_a_running_conversation_steers_instead_of_opening_a_turn() {
    let fixture = Fixture::with_scripts(
        "steer",
        vec![Script::Steer {
            answer: Answer::new("base", 1, 1),
        }],
    );
    let store = &fixture.store;
    let id = fixture.session(None).await;
    let thread = fixture.thread(&id, &json!({"agent": "instruct"})).await;

    let running = fixture
        .task(&id, "go", Some(&thread))
        .await
        .expect("the run opens");
    fixture.wait_running(&id, &running.turn_id).await;

    let steered = fixture
        .task(&id, "  and louder  ", Some(&thread))
        .await
        .expect("the steer is accepted");

    // A steer is folded into the LIVE run: the receipt names the turn that accepted it, says so
    // explicitly, and reports no backlog position (`sessions.ts:6440-6504`).
    assert_eq!(steered.steered, Some(true));
    assert_eq!(steered.steered_thread_id.as_deref(), Some(thread.as_str()));
    assert_eq!(steered.turn_id, running.turn_id);
    assert_eq!(steered.status, SessionTurnStatus::Running);
    assert_eq!(steered.queue_position, None);
    assert_eq!(steered.thread_id, thread);

    // No second turn, and nothing waiting: the guidance consumed no queue slot.
    assert_eq!(fixture.turn_ids(&id).len(), 1);
    assert_eq!(fixture.resource(&id).await.session.queue_depth, None);

    // The run consumed the steer off its own channel and answered with both texts.
    let record = fixture
        .wait_turn(&id, &running.turn_id, SessionTurnStatus::Done)
        .await;

    // The bounded audit ring keeps the VERBATIM steer (`persistence::SteerRecord`), and the owner's
    // own conversation omits the attribution field (`sessions.ts:6434-6440`).
    let steers = record.steers.clone().expect("one steer recorded");
    assert_eq!(steers.len(), 1);
    assert_eq!(
        steers[0].prompt, "and louder",
        "the prompt is trimmed on the way in"
    );
    assert_eq!(
        steers[0].thread_id, None,
        "a steer into the owner's own thread is unattributed"
    );
    assert!(!steers[0].id.clone().unwrap_or_default().is_empty());

    // The unbounded text archive is the second copy, and it carries the same figure.
    let archive = record.steer_texts.clone().expect("the archive");
    assert_eq!(archive.len(), 1);
    assert_eq!(archive[0]["prompt"], json!("and louder"));
    // DEVIATION, reported rather than hidden: the store writes the key with a JSON `null` where TS
    // leaves the property undefined (`sessions.ts:6434-6440`). A TS reader reads `undefined` either
    // way, so the difference is in the durable bytes, not in behavior.
    assert_eq!(archive[0]["threadId"], Value::Null);

    // The row a listener sees after a steer states the steer COUNT, and the compact row renames the
    // steered prompt the same way it renames the turn prompt (`api-reads.ts:315-325`).
    let resource = {
        let inner = store.lock();
        let state = inner.session(&id).expect("the session");

        store::read::turn_resource_of(
            state,
            state.turn(&running.turn_id).expect("the turn"),
            store.hub(),
        )
    };
    assert_eq!(resource.steer_count, 1);
    let steers = resource.steers.clone().expect("the wire rows");
    assert_eq!(steers[0].prompt_chars, 10);
    assert_eq!(steers[0].prompt_preview, "and louder");

    // The transcript is the run's object end to end: the steer reached the model and the answer
    // carries both texts.
    assert_eq!(
        fixture
            .transcript(&id, &thread)
            .last()
            .map(|message| match message {
                HarnessMessage::Assistant { content, .. } => content.clone(),
                other => panic!("the last entry is the answer, got {other:?}"),
            })
            .as_deref(),
        Some("base>and louder")
    );
}

#[tokio::test]
async fn a_steer_never_addresses_an_idle_conversation() {
    let fixture =
        Fixture::with_scripts("steer-idle", vec![Script::Ok(Answer::new("queued", 1, 1))]);
    let id = fixture.session(None).await;
    let thread = fixture.thread(&id, &json!({"agent": "instruct"})).await;

    // Nothing is running, so this is an ordinary queued submit: steering is a property of a LIVE run
    // (`sessions.ts:6370-6378`).
    let queued = fixture
        .task(&id, "not a steer", Some(&thread))
        .await
        .expect("the submit is accepted");
    assert_eq!(queued.steered, None);
    assert_eq!(queued.steered_thread_id, None);
    assert_eq!(queued.status, SessionTurnStatus::Queued);
    fixture
        .wait_turn(&id, &queued.turn_id, SessionTurnStatus::Done)
        .await;

    // A conversation the caller invented is refused rather than silently opened.
    assert_eq!(
        refused(
            fixture
                .task(&id, "lost", Some("thread-nope"))
                .await
                .unwrap_err()
        ),
        (404, "Unknown thread \"thread-nope\".".to_owned())
    );

    // And an empty `threadId` is a shape error, not a missing conversation.
    assert_eq!(
        refused(
            fixture
                .submit(
                    &id,
                    contract::SubmitTaskRequest {
                        run_options: None,
                        input: "lost".to_owned(),
                        attachments: Vec::new(),
                        references: Vec::new(),
                        thread_id: Some("   ".to_owned()),
                    },
                )
                .await
                .unwrap_err()
        ),
        (
            400,
            "`threadId` must be a non-empty string when present.".to_owned(),
        )
    );
}

// ---------------------------------------------------------------------------
// 5. Cancel, reset, delete
// ---------------------------------------------------------------------------

#[tokio::test]
async fn cancelling_a_session_aborts_the_run_and_drops_the_backlog() {
    let (_release_tx, release_rx) = mpsc::channel::<()>(1);

    let fixture = Fixture::with_scripts(
        "cancel",
        vec![
            Script::Park {
                release: release_rx,
                answer: Answer::new("never finished", 1, 1),
            },
            Script::Ok(Answer::new("never started", 1, 1)),
        ],
    );
    let store = &fixture.store;
    let id = fixture.session(None).await;
    let thread = fixture.thread(&id, &json!({"agent": "instruct"})).await;

    let running = fixture
        .task(&id, "run me", Some(&thread))
        .await
        .expect("the run opens");
    fixture.wait_running(&id, &running.turn_id).await;
    let queued = fixture
        .task_with_clip(&id, "queue me", &thread)
        .await
        .expect("the backlog entry");

    // `all: true` drops the backlog AND aborts the live run (`sessions.ts:4300-4360`).
    let cancelled = serde_json::from_value::<CancelSessionResult>(
        store
            .cancel_session(&id, true)
            .await
            .expect("a cancel is an answer, not a refusal"),
    )
    .expect("a cancel answer");

    assert!(cancelled.cancelled);
    assert_eq!(cancelled.session_id, id);
    assert_eq!(cancelled.dropped_queued_tasks, 1);
    assert_eq!(
        cancelled.active_turn_id.as_deref(),
        Some(running.turn_id.as_str())
    );

    // The aborted turn is `cancelled`, never `error` (`sessions.ts:7341-7348`). Its tally survives:
    // the usage fold is driven by the RECORDED events, and a cancel does not erase what a provider
    // request actually billed (`sessions.ts:7139-7144`).
    let record = fixture
        .wait_turn(&id, &running.turn_id, SessionTurnStatus::Cancelled)
        .await;
    assert_eq!(record.usage, Some(usage(1, 1)));
    assert_eq!(
        fixture.turn_status(&id, &running.turn_id),
        SessionTurnStatus::Cancelled
    );

    // A dropped backlog KILLS its turns as `cancelled` rows: the record is append-only until a reset,
    // so a reload still shows what was stopped.
    assert_eq!(
        fixture.turn_status(&id, &queued.turn_id),
        SessionTurnStatus::Cancelled
    );
    let page = serde_json::from_value::<contract::QueuedTaskPage>(
        store
            .session_queue(&id, &Query::new())
            .await
            .expect("the backlog is readable"),
    )
    .expect("a queue answer is a page");
    assert!(page.items.is_empty());
    assert_eq!(fixture.resource(&id).await.session.queue_depth, None);

    // The lane released its slot, and the parked run did not resurrect it.
    assert_eq!(fixture.thread_status(&id, &thread), "idle");
    assert_eq!(fixture.executor.observed().len(), 1);

    // A cancel with nothing live answers `false` rather than inventing a turn.
    let again = serde_json::from_value::<CancelSessionResult>(
        store.cancel_session(&id, false).await.expect("idle cancel"),
    )
    .expect("a cancel answer");
    assert!(!again.cancelled);
    assert_eq!(again.active_turn_id, None);
    assert_eq!(again.dropped_queued_tasks, 0);
}

/// The dropped-row contract shared by both cancellation doors: one terminal row, one terminal
/// display fold and one usage patch, all carrying the same terminal timestamp.
fn assert_dropped_turn_frames(
    frames: &[typecrate_harness::events::HubEvent],
    turn_id: &str,
    queued_at: u64,
) {
    let rows: Vec<_> = frames
        .iter()
        .filter(|event| event.kind == "turn.upsert" && event.turn_id.as_deref() == Some(turn_id))
        .collect();
    assert_eq!(rows.len(), 1, "one terminal upsert for the dropped row");
    let row = &rows[0].payload["turn"];
    assert_eq!(row["status"], json!("cancelled"));
    let updated_at = row["updatedAt"].as_u64().expect("the terminal updatedAt");
    assert!(updated_at >= queued_at, "the terminal stamp is monotonic");

    let displays: Vec<_> = frames
        .iter()
        .filter(|event| event.kind == "display.ops" && event.turn_id.as_deref() == Some(turn_id))
        .collect();
    assert_eq!(displays.len(), 1, "one terminal display frame");
    let terminal = displays[0].ops.last().expect("the terminal turn op");
    assert_eq!(terminal["op"], json!("turn"));
    assert_eq!(terminal["summary"]["status"], json!("cancelled"));
    assert_eq!(terminal["summary"]["updatedAt"], json!(updated_at));

    let usage: Vec<_> = frames
        .iter()
        .filter(|event| event.kind == "usage.updated" && event.turn_id.as_deref() == Some(turn_id))
        .collect();
    assert_eq!(usage.len(), 1, "one terminal usage patch");
    assert_eq!(usage[0].payload["usage_patch"]["turn_id"], json!(turn_id));
    assert!(
        usage[0].payload["usage_patch"]["revision"]
            .as_u64()
            .unwrap()
            > 0
    );
}

/// Every session patch must satisfy the browser's revision predicate against the preceding patch;
/// the payload and the frame's own session revision record must name the same counter.
fn assert_session_patch_revisions(
    frames: &[typecrate_harness::events::HubEvent],
    session_id: &str,
) {
    let patches: Vec<_> = frames
        .iter()
        .filter(|event| {
            event.kind == "session.updated" && event.session_id.as_deref() == Some(session_id)
        })
        .collect();
    assert!(!patches.is_empty(), "the cancellation published its header");

    let mut accepted = 0;
    for patch in patches {
        let revision = patch.payload["session"]["revision"]
            .as_u64()
            .expect("the patch revision");
        assert!(
            revision >= accepted,
            "the client accepts a non-decreasing patch"
        );
        accepted = revision;

        let reported = patch
            .revisions
            .iter()
            .find(|record| record.resource == "session" && record.id.as_deref() == Some(session_id))
            .expect("the frame reports the session counter");
        assert_eq!(revision, reported.revision);
    }
}

#[tokio::test]
async fn completion_rows_and_header_patches_stay_monotonic_for_a_subscriber() {
    let factory: Arc<dyn ProjectorFactory> =
        typecrate_harness::projector::TurnProjectorFactory::new();
    let fixture = Fixture::with_fold(
        "completion-monotonic-events",
        vec![Script::Ok(Answer::new("finished", 2, 1))],
        factory,
    );
    let id = fixture.session(None).await;
    let thread = fixture
        .thread(&id, &json!({"agent": "instruct", "origin": "host"}))
        .await;

    let frames: Arc<Mutex<Vec<typecrate_harness::events::HubEvent>>> =
        Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&frames);
    let _subscription = fixture.store.hub().subscribe(Arc::new(
        move |event: &typecrate_harness::events::HubEvent| {
            sink.lock()
                .unwrap_or_else(|error| error.into_inner())
                .push(event.clone());
        },
    ));

    let submitted = fixture
        .task(&id, "finish", Some(&thread))
        .await
        .expect("submit");
    fixture
        .wait_turn(&id, &submitted.turn_id, SessionTurnStatus::Done)
        .await;

    let events = frames
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .clone();
    let rows: Vec<_> = events
        .iter()
        .filter(|event| {
            event.kind == "turn.upsert"
                && event.turn_id.as_deref() == Some(submitted.turn_id.as_str())
        })
        .map(|event| event.payload["turn"].clone())
        .collect();
    assert_eq!(
        rows.iter()
            .map(|row| row["status"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec!["queued", "running", "done"],
        "the subscriber sees queued, running and the terminal row in order"
    );
    let terminal = rows.last().expect("the terminal row");
    let terminal_at = terminal["updatedAt"].as_u64().expect("the terminal stamp");
    let record = fixture.turn(&id, &submitted.turn_id);
    let last_event_at = record
        .event_times
        .unwrap_or_default()
        .into_iter()
        .max()
        .unwrap_or(0);
    assert!(
        terminal_at >= last_event_at,
        "settlement follows every recorded event"
    );
    assert!(terminal_at >= rows[0]["updatedAt"].as_u64().unwrap());
    assert!(terminal_at >= rows[1]["updatedAt"].as_u64().unwrap());

    assert_session_patch_revisions(&events, &id);
    let patches: Vec<_> = events
        .iter()
        .filter(|event| {
            event.kind == "session.updated" && event.session_id.as_deref() == Some(id.as_str())
        })
        .collect();
    let mut accepted_revision = 0;
    let mut saw_running = false;
    let mut accepted_idle = false;
    for patch in patches {
        let revision = patch.payload["session"]["revision"].as_u64().unwrap();
        // This is the frontend's predicate: strictly older patches are rejected, equal/newer ones
        // are applied. The final idle header must survive after the running header.
        assert!(revision >= accepted_revision);
        accepted_revision = revision;
        match patch.payload["session"]["status"].as_str() {
            Some("running") => saw_running = true,
            Some("idle") if saw_running => accepted_idle = true,
            _ => {}
        }
    }
    assert!(
        accepted_idle,
        "the final idle header was not dropped as stale"
    );
}

#[tokio::test]
async fn cancel_thread_publishes_dropped_terminal_rows_and_the_stopped_roster() {
    let (_release_tx, release_rx) = mpsc::channel::<()>(1);
    let factory: Arc<dyn ProjectorFactory> =
        typecrate_harness::projector::TurnProjectorFactory::new();
    let fixture = Fixture::with_fold(
        "cancel-thread-terminal-events",
        vec![
            Script::Park {
                release: release_rx,
                answer: Answer::new("never finished", 1, 1),
            },
            Script::Ok(Answer::new("never started", 1, 1)),
        ],
        factory,
    );
    let id = fixture.session(None).await;
    let thread = fixture
        .thread(&id, &json!({"agent": "instruct", "origin": "host"}))
        .await;
    let running = fixture
        .task(&id, "run me", Some(&thread))
        .await
        .expect("run");
    fixture.wait_running(&id, &running.turn_id).await;
    let queued = fixture
        .task_with_clip(&id, "queue me", &thread)
        .await
        .expect("queued behind the run");
    let queued_at = fixture.turn(&id, &queued.turn_id).updated_at;

    let frames: Arc<Mutex<Vec<typecrate_harness::events::HubEvent>>> =
        Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&frames);
    let _subscription = fixture.store.hub().subscribe(Arc::new(
        move |event: &typecrate_harness::events::HubEvent| {
            sink.lock()
                .unwrap_or_else(|error| error.into_inner())
                .push(event.clone());
        },
    ));

    let cancelled = serde_json::from_value::<CancelThreadResult>(
        fixture
            .store
            .cancel_thread(&id, &thread)
            .await
            .expect("stop the conversation"),
    )
    .expect("the stop receipt");
    assert!(cancelled.cancelled);
    assert_eq!(cancelled.dropped_queued_tasks, 1);
    fixture
        .wait_turn(&id, &running.turn_id, SessionTurnStatus::Cancelled)
        .await;

    let events = frames
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .clone();
    assert_dropped_turn_frames(&events, &queued.turn_id, queued_at);
    assert_session_patch_revisions(&events, &id);
    let stopped: Vec<_> = events
        .iter()
        .filter(|event| {
            event.kind == "thread.upsert"
                && event.thread_id.as_deref() == Some(thread.as_str())
                && event.payload["thread"]["status"] == json!("stopped")
        })
        .collect();
    assert_eq!(
        stopped.len(),
        2,
        "the cancel commit and the active run's settlement both publish the stopped row"
    );
}

#[tokio::test]
async fn cancel_session_publishes_dropped_rows_and_every_stopped_host_roster_row() {
    let (_release_tx, release_rx) = mpsc::channel::<()>(1);
    let factory: Arc<dyn ProjectorFactory> =
        typecrate_harness::projector::TurnProjectorFactory::new();
    let fixture = Fixture::with_fold(
        "cancel-session-terminal-events",
        vec![
            Script::Park {
                release: release_rx,
                answer: Answer::new("never finished", 1, 1),
            },
            Script::Ok(Answer::new("never started", 1, 1)),
        ],
        factory,
    );
    let id = fixture.session(None).await;
    let thread = fixture
        .thread(&id, &json!({"agent": "instruct", "origin": "host"}))
        .await;
    let running = fixture
        .task(&id, "run me", Some(&thread))
        .await
        .expect("run");
    fixture.wait_running(&id, &running.turn_id).await;
    let queued = fixture
        .task_with_clip(&id, "queue me", &thread)
        .await
        .expect("queued behind the run");
    let queued_at = fixture.turn(&id, &queued.turn_id).updated_at;

    let frames: Arc<Mutex<Vec<typecrate_harness::events::HubEvent>>> =
        Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&frames);
    let _subscription = fixture.store.hub().subscribe(Arc::new(
        move |event: &typecrate_harness::events::HubEvent| {
            sink.lock()
                .unwrap_or_else(|error| error.into_inner())
                .push(event.clone());
        },
    ));

    let cancelled = serde_json::from_value::<CancelSessionResult>(
        fixture
            .store
            .cancel_session(&id, true)
            .await
            .expect("cancel all"),
    )
    .expect("the cancel receipt");
    assert!(cancelled.cancelled);
    assert_eq!(cancelled.dropped_queued_tasks, 1);
    fixture
        .wait_turn(&id, &running.turn_id, SessionTurnStatus::Cancelled)
        .await;

    let events = frames
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .clone();
    assert_dropped_turn_frames(&events, &queued.turn_id, queued_at);
    assert_session_patch_revisions(&events, &id);
    let stopped: Vec<_> = events
        .iter()
        .filter(|event| {
            event.kind == "thread.upsert"
                && event.thread_id.as_deref() == Some(thread.as_str())
                && event.payload["thread"]["status"] == json!("stopped")
        })
        .collect();
    assert_eq!(
        stopped.len(),
        2,
        "cancel-all and the active run's settlement publish the stopped host row"
    );
}

#[tokio::test]
async fn reset_and_patch_refuse_a_live_run_and_a_quiet_session_empties() {
    let (release_tx, release_rx) = mpsc::channel::<()>(1);

    let fixture = Fixture::with_scripts(
        "reset",
        vec![Script::Park {
            release: release_rx,
            answer: Answer::new("busy", 1, 1),
        }],
    );
    let store = &fixture.store;
    let id = fixture.session(None).await;
    // A host conversation, because a reset discards the conversations a client can SEE, and
    // `discarded_threads` counts host threads exactly as `thread_count` does (`api-reads.ts:175-177`).
    let thread = fixture
        .thread(&id, &json!({"agent": "instruct", "origin": "host"}))
        .await;

    let busy = fixture
        .task(&id, "busy", Some(&thread))
        .await
        .expect("submit");
    fixture.wait_running(&id, &busy.turn_id).await;

    // A run in flight refuses the reset with TS's one sentence (`sessions.ts:8395-8400`).
    assert_eq!(
        refused(store.reset_session(&id).await.unwrap_err()),
        (
            409,
            "Cancel the running task before resetting the session.".to_owned(),
        )
    );

    // A live run refuses a DELETE of the conversation it runs in. The store states the SPECIFIC
    // reason first - the run is what a client has to wait for - and only falls back to the shared
    // busy sentence for a lane that is pumping without a registered run (`threads.rs:362-377`).
    assert_eq!(
        refused(store.delete_thread(&id, &thread).await.unwrap_err()),
        (
            409,
            format!(
                "Thread \"{thread}\" still has live work; wait for it to stop before deleting it."
            )
        )
    );

    // A PATCH is DECLARATIVE, so it lands while a run is live: TS gates the verbs that would move the
    // aggregate out from under a run (reset, a conversation delete, an agent-binding change), and
    // model/title writes are not among them (`sessions.ts:4253-4262` lists the gated verbs).
    let patched = store
        .update_session(&id, &json!({"title": "renamed mid-run"}))
        .await
        .expect("a declarative patch lands during a run");
    let patched = resource_of(&patched);
    assert_eq!(patched.session.title.as_deref(), Some("renamed mid-run"));
    assert_eq!(
        patched.session.status,
        SessionStatus::Running,
        "the answer restates the live aggregate rather than claiming idle"
    );

    release_tx.send(()).await.expect("the run is released");
    fixture
        .wait_turn(&id, &busy.turn_id, SessionTurnStatus::Done)
        .await;

    let reset = serde_json::from_value::<ResetSessionResult>(
        store
            .reset_session(&id)
            .await
            .expect("a quiet session resets"),
    )
    .expect("a reset answer");

    // The receipt counts everything that went with the old conversation, because the cascade is the
    // part a client has to report (`harness-api.ts:1222`).
    assert!(reset.reset);
    assert_eq!(reset.session_id, id);
    assert_eq!(reset.discarded_turns, 1);
    assert_eq!(reset.discarded_threads, 1);
    assert_eq!(reset.dropped_queued_tasks, 0);

    let after = fixture.resource(&id).await;
    assert_eq!(after.session.turn_count, 0);
    assert_eq!(after.session.thread_count, 0);
    assert_eq!(after.session.status, SessionStatus::Idle);
    assert_eq!(
        after.session.harness, "instruct",
        "a reset keeps the harness"
    );
    assert!(
        store
            .lock()
            .session(&id)
            .expect("the session survives its own reset")
            .thread(&thread)
            .is_none(),
        "a reset drops the roster rows, so their conversations and transcripts are gone entirely"
    );

    // The next submit starts the numbering again, since a reset begins a new conversation.
    fixture
        .executor
        .queue(vec![Script::Ok(Answer::new("fresh", 1, 1))]);
    let next = fixture
        .task(&id, "after reset", None)
        .await
        .expect("a reset session accepts work");
    let record = fixture
        .wait_turn(&id, &next.turn_id, SessionTurnStatus::Done)
        .await;
    assert_eq!(
        record.index, 0,
        "the turn high-water restarts with the conversation"
    );

    // A PATCH merges `agent_models` and replaces `title`; `{}` is a 400.
    let patched = store
        .update_session(&id, &json!({"agent_models": {"instruct": "model-a"}}))
        .await
        .expect("the first patch lands");
    assert_eq!(
        resource_of(&patched).agent_models["instruct"],
        "model-a",
        "the response is the whole resource, not a patch"
    );
    let patched = store
        .update_session(&id, &json!({"agent_models": {"research": "model-b"}}))
        .await
        .expect("the second patch lands");
    // The merge keeps BOTH overrides. The read states the whole live map - every roster member with
    // the model it actually runs - so the untouched members still report the deployment model
    // (`read.rs:317 agent_models_of`, which is why `agent_model()` never has to guess).
    assert_eq!(
        resource_of(&patched).agent_models,
        std::collections::BTreeMap::from([
            ("debugger".to_owned(), "merge/ds4-flash".to_owned()),
            ("general".to_owned(), "merge/ds4-flash".to_owned()),
            ("instruct".to_owned(), "model-a".to_owned()),
            ("research".to_owned(), "model-b".to_owned()),
            ("reviewer".to_owned(), "merge/ds4-flash".to_owned()),
            ("summarizer".to_owned(), "merge/ds4-flash".to_owned()),
            ("workspace".to_owned(), "merge/ds4-flash".to_owned()),
        ]),
        "a merge keeps the entry the body did not name"
    );

    // An explicit null clears the title; a title over the cap is refused (`sessions.ts:1770-1780`).
    let cleared = store
        .update_session(&id, &json!({"title": null}))
        .await
        .expect("the title clears");
    assert_eq!(resource_of(&cleared).session.title, None);
    assert_eq!(
        fixture.resource(&id).await.session.title,
        None,
        "the clear is readable, not just reported"
    );

    // A delete reports what it took with it, and the document a restart reads forgets the session.
    let deleted = serde_json::from_value::<DeleteSessionResult>(
        store.delete_session(&id).await.expect("the delete lands"),
    )
    .expect("a delete answer");
    assert_eq!(
        deleted,
        DeleteSessionResult {
            deleted: true,
            session_id: id.clone(),
            aborted_turns: 0,
            dropped_queued_tasks: 0,
        }
    );
    assert_eq!(persisted_ids(store), Vec::<String>::new());
    assert_eq!(
        refused(store.get_session(&id).await.unwrap_err()),
        (404, format!("Unknown session \"{id}\"."))
    );
}

// ---------------------------------------------------------------------------
// 6. Transcripts
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_transcript_write_pages_the_document_and_refuses_a_stale_edit() {
    let fixture = Fixture::with_scripts("transcript", Vec::new());
    let store = &fixture.store;
    let id = fixture.session(None).await;
    let thread = fixture
        .thread(&id, &json!({"agent": "instruct", "origin": "host"}))
        .await;

    let draft = vec![
        HarnessMessage::User {
            content: "draft one".to_owned(),
            attachments: Vec::new(),

            included: None,
            message_id: None,
        },
        HarnessMessage::Assistant {
            content: "answer one".to_owned(),
            tool_calls: Vec::new(),
            reasoning: None,

            included: None,
            reasoning_included: None,
            message_id: None,
        },
    ];

    let (receipt, mut outcome) = {
        let mut inner = store.lock();
        store
            .put_transcript(
                &mut inner,
                &id,
                &thread,
                &UpdateThreadTranscriptRequest {
                    messages: json!([
                        {"role": "user", "content": "draft one"},
                        {"role": "assistant", "content": "answer one"},
                    ]),
                    if_revision: None,
                },
            )
            .expect("a valid document is installed")
    };

    // A whole-document write is a NEW revision of that conversation, and the receipt states the
    // counts plus where to read it back (`api.ts:1142-1196`).
    assert_eq!(
        receipt,
        TranscriptWriteReceipt {
            session_id: id.clone(),
            thread_id: thread.clone(),
            accepted_as: TranscriptAcceptedAs::Transcript,
            message_count: 2,
            revision: 1,
            invalid: None,
            links: Some(Store::transcript_links(&id, &thread)),
        }
    );

    store
        .commit(&store.lock(), &id, &mut outcome)
        .expect("the write is durable");

    // The three reads of the same document agree.
    let page = {
        let inner = store.lock();
        let state = inner.session(&id).expect("the session");

        store.transcript_page(
            state,
            &thread,
            "instruct",
            &query(&[("role", "assistant")]),
            25,
            0,
        )
    };
    assert_eq!(page.items, vec![draft[1].clone()]);
    // `total` is the entry count of the WHOLE transcript, independent of the role filter
    // (`api.ts:1120-1140`).
    assert_eq!(page.total, 2);
    // TWO hub keys are in play for one conversation's transcript, and the test pins both so the
    // mismatch is visible to whoever unifies them: the WRITE bumps the BARE thread id
    // (`transcript.rs:331-345`), while every transcript READ addresses the composite
    // `session:thread` key (`read.rs:1044`, `read.rs:936`). See knowledge.md "T3" / the report.
    // TWO different "transcript revision" figures exist on purpose, and the test pins each to its
    // source: the thread record's own counter is what the next `if_revision` guard compares against
    // (`transcript.rs:364-376`), while the hub keeps a counter per conversation for the stream - the
    // METADATA read reports `transcript:<session:thread>` and the PAGED read reports
    // `transcript_messages:<session:thread>`, exactly the two kinds TS bumps for one write
    // (`api.ts:1176-1185`).
    assert_eq!(
        store.transcript_revision_of(&id, &thread),
        1,
        "one bump of the conversation's `transcript` counter per write"
    );
    assert_eq!(
        page.meta.revision,
        store.hub().revision(
            "transcript_messages",
            Some(&store::thread_key(&id, &thread))
        ),
        "the page reports the counter a `transcript_messages` subscriber watches"
    );
    assert_eq!(page.thread_id, thread);
    assert_eq!(page.agent, "instruct");
    assert_eq!(page.transcript_state, TranscriptState::Ok);
    // A role filter narrows the ITEMS without narrowing `total`, and a page shorter than the request
    // ENDS the collection: minting a cursor after a short page would make a filtered client loop
    // forever on an empty tail (`api.ts:3605`).
    assert_eq!(
        page.meta.limit, 1,
        "`limit` echoes what the page actually carries"
    );
    assert_eq!(page.meta.next_cursor, None);
    let tail = {
        let inner = store.lock();
        let state = inner.session(&id).expect("the session");

        store.transcript_page(
            state,
            &thread,
            "instruct",
            &query(&[("role", "assistant")]),
            25,
            1,
        )
    };
    assert_eq!(tail.items, Vec::new());
    assert_eq!(
        tail.total, 2,
        "`total` is the whole transcript, filter or not"
    );
    assert_eq!(tail.meta.next_cursor, None);

    // The metadata read states counts and sizes with no content at all (`api-reads.ts:626-658`).
    let metadata = {
        let inner = store.lock();
        let state = inner.session(&id).expect("the session");

        store.transcript_metadata(state, &thread, "instruct")
    };
    assert_eq!(metadata.message_count, 2);
    assert_eq!(
        metadata.chars, 19,
        "the exact character count of both entries"
    );
    assert_eq!(
        metadata.bytes,
        u64::try_from(serde_json::to_string(&draft).expect("the document").len())
            .expect("a byte count"),
        "the stored document's own length, not an estimate"
    );
    assert_eq!(metadata.revision, 1);
    assert_eq!(metadata.transcript_state, TranscriptState::Ok);
    assert_eq!(metadata.unreadable_reason, None);
    assert_eq!(metadata.stored_type, None);
    assert_eq!(metadata.role_counts.system, 0);
    assert_eq!(metadata.role_counts.user, 1);
    assert_eq!(metadata.role_counts.assistant, 1);
    assert_eq!(metadata.role_counts.tool, 0);

    // The document read answers with the same JSON, as text (`harness-api.ts:1526`).
    let document = {
        let inner = store.lock();
        let state = inner.session(&id).expect("the session");

        store.transcript_document(state, &thread, "instruct")
    };
    assert_eq!(
        document.document,
        serde_json::to_string(&draft).expect("the document")
    );
    assert_eq!(document.transcript_state, TranscriptState::Ok);
    assert_eq!(document.revision, 1);
    assert_eq!(document.content_type.as_deref(), Some("application/json"));

    // An optimistic-concurrency guard: a stale `if_revision` is a 409 that names BOTH figures,
    // because a silent last-write-wins would throw away an edit the user can still see
    // (`api.ts:1150-1158`).
    let error = {
        let mut inner = store.lock();
        store
            .put_transcript(
                &mut inner,
                &id,
                &thread,
                &UpdateThreadTranscriptRequest {
                    messages: json!([]),
                    if_revision: Some(0),
                },
            )
            .unwrap_err()
    };
    assert_eq!(
        refused(error),
        (
            409,
            "This transcript is at revision 1; the write expected 0. Re-read before writing."
                .to_owned(),
        )
    );

    // A conversation the caller invented is refused, with the roster's own sentence.
    let error = {
        let mut inner = store.lock();
        store
            .put_transcript(
                &mut inner,
                &id,
                "thread-nope",
                &UpdateThreadTranscriptRequest {
                    messages: json!([]),
                    if_revision: None,
                },
            )
            .unwrap_err()
    };
    assert_eq!(
        refused(error),
        (404, "Unknown thread \"thread-nope\".".to_owned())
    );

    // The roster row reports the write: a revision, a message count, and a bounded preview of the
    // LAST entry (`harness-api.ts:1381`).
    let resource = serde_json::from_value::<ThreadResponse>(
        store
            .get_thread(&id, &thread)
            .await
            .expect("the conversation is readable"),
    )
    .expect("a thread answer is a thread resource")
    .thread;
    // TWO different "transcript revision" figures exist on purpose: the resource reports the hub's
    // per-conversation counter (the same figure the metadata read states), while the thread record's
    // own counter is what an `if_revision` guard compares against, and the PAGED read reports the
    // session counter (`transcript.rs:364-376`, `read.rs:936`, `read.rs:1044`).
    assert_eq!(resource.transcript_revision, 1);
    assert_eq!(resource.thread.message_count, 2);
    assert_eq!(resource.thread.preview.as_deref(), Some("answer one"));
    assert!(resource.thread.has_transcript);
    assert_eq!(resource.session_id, id);
    assert_eq!(
        resource.transcript_bytes,
        Some(
            u64::try_from(serde_json::to_string(&draft).expect("the document").len())
                .expect("a byte count")
        )
    );

    // The thread record's OWN counter is the figure the next `if_revision` guard compares against, and
    // it is deliberately NOT the hub counter a page reports: a failed write that advanced the record
    // would otherwise make every later edit look stale (`transcript.rs:364-376`).
    let document_revision = {
        let inner = store.lock();

        store.stored_transcript_revision_of(inner.session(&id).expect("the session"), &thread)
    };
    assert_eq!(document_revision, 1);
}

#[tokio::test]
async fn a_broken_transcript_is_accepted_as_raw_and_the_live_view_keeps_a_placeholder() {
    let fixture = Fixture::with_scripts("transcript-raw", Vec::new());
    let store = &fixture.store;
    let id = fixture.session(None).await;
    let thread = fixture
        .thread(&id, &json!({"agent": "instruct", "origin": "host"}))
        .await;

    // A structurally broken document is a SUCCESSFUL write: it is stored raw, explained, and the
    // live transcript becomes a readable placeholder (`api.ts:1160`, `sessions.ts:806-817`).
    let (receipt, mut outcome) = {
        let mut inner = store.lock();
        store
            .put_transcript(
                &mut inner,
                &id,
                &thread,
                &UpdateThreadTranscriptRequest {
                    messages: json!({"not": "a list"}),
                    if_revision: None,
                },
            )
            .expect("a broken draft is accepted, not refused")
    };
    assert_eq!(receipt.accepted_as, TranscriptAcceptedAs::Raw);
    assert_eq!(receipt.message_count, 1, "the placeholder is one entry");
    assert_eq!(receipt.revision, 1);
    let invalid = receipt.invalid.expect("the write explains itself");
    assert_eq!(invalid.stored_type, "object");
    assert!(!invalid.error.is_empty());

    store
        .commit(&store.lock(), &id, &mut outcome)
        .expect("the write is durable");

    let placeholder = {
        let inner = store.lock();
        let state = inner.session(&id).expect("the session");

        assert!(state.transcript_is_unreadable(&thread));
        state
            .transcript_messages(&thread)
            .expect("the conversation")
    };
    assert_eq!(placeholder.len(), 1);
    match &placeholder[0] {
        HarnessMessage::System { content, .. } => {
            assert!(
                content.starts_with("[transcript unreadable: "),
                "the placeholder states why ({content})"
            );
            assert!(content.ends_with(']'));
        }
        other => panic!("the placeholder is a system entry, got {other:?}"),
    }

    // The roster row states the breakage rather than hiding it, and an unreadable conversation
    // reports ZERO live entries: its raw value is not a transcript (`api-reads.ts:511`).
    let row = store
        .get_thread(&id, &thread)
        .await
        .expect("the conversation is readable");
    assert_eq!(row["thread"]["transcript_state"], json!("unreadable"));
    assert_eq!(row["thread"]["message_count"], json!(0));
    assert_eq!(row["thread"]["has_transcript"], json!(false));
    assert!(
        row["thread"]["transcript_error"]
            .as_str()
            .is_some_and(|error| !error.is_empty()),
        "the row names why the transcript is unreadable"
    );

    // The document read keeps the RAW value, so an editor can show what the user actually wrote.
    let document = {
        let inner = store.lock();
        let state = inner.session(&id).expect("the session");

        store.transcript_document(state, &thread, "instruct")
    };
    assert_eq!(document.document, r#"{"not":"a list"}"#);
    assert_eq!(document.transcript_state, TranscriptState::Unreadable);
    assert_eq!(document.revision, 1);

    // And the metadata read carries the same diagnosis (`api-reads.ts:626-658`).
    let metadata = {
        let inner = store.lock();
        let state = inner.session(&id).expect("the session");

        store.transcript_metadata(state, &thread, "instruct")
    };
    assert_eq!(metadata.transcript_state, TranscriptState::Unreadable);
    assert_eq!(metadata.stored_type.as_deref(), Some("object"));
    assert_eq!(
        metadata.unreadable_reason.as_deref(),
        Some(invalid.error.as_str())
    );

    // A readable write replaces the broken document, and the invalid record goes with it.
    let (receipt, mut outcome) = {
        let mut inner = store.lock();
        store
            .put_transcript(
                &mut inner,
                &id,
                &thread,
                &UpdateThreadTranscriptRequest {
                    messages: json!([{"role": "user", "content": "repaired"}]),
                    if_revision: Some(1),
                },
            )
            .expect("the repair is installed")
    };
    assert_eq!(receipt.accepted_as, TranscriptAcceptedAs::Transcript);
    assert_eq!(receipt.revision, 2);
    assert!(receipt.invalid.is_none());

    store
        .commit(&store.lock(), &id, &mut outcome)
        .expect("the repair is durable");

    let state = store.lock();
    let state = state.session(&id).expect("the session");
    assert!(!state.transcript_is_unreadable(&thread));
    assert_eq!(
        state
            .transcript_messages(&thread)
            .expect("the conversation"),
        vec![HarnessMessage::User {
            content: "repaired".to_owned(),
            attachments: Vec::new(),

            included: None,
            message_id: None,
        }]
    );
    assert!(state.transcript_invalid(&thread).is_none());
}

/// THE RESTORE-PATH RESIDUAL AT THE WRITE DOOR: the shared reader's attachment leg
/// (`core/snapshot.ts:859-871`) re-validates a persisted tool message's media on the DOWNLOAD
/// profile, and a violation is the SAME data outcome the structural decode produces - stored
/// raw, explained, placeholder live (`sessions.ts:12894-12925`). The five-entry list is past
/// the download profile's count gate, and the refusal sentence is the reader's own:
/// `{label}[{index}].attachments {detail}`.
#[tokio::test]
async fn a_transcript_whose_tool_media_breaks_the_download_profile_is_accepted_as_raw() {
    let fixture = Fixture::with_scripts("transcript-tool-media", Vec::new());
    let store = &fixture.store;
    let id = fixture.session(None).await;
    let thread = fixture
        .thread(&id, &json!({"agent": "instruct", "origin": "host"}))
        .await;

    // Five structurally valid attachments (each passes the grammar leg) - the COUNT gate is
    // what the download profile refuses.
    let attachments: Vec<Value> = (1..=5)
        .map(|index| {
            json!({
                "id": format!("att-{index}"),
                "kind": "image",
                "marker": format!("[Image {index}]"),
                "name": "shot.png",
                "mime": "image/png",
                "size": 8,
                "data": "iVBORw0KGgo=",
            })
        })
        .collect();
    let messages = json!([{
        "role": "tool",
        "content": "saved",
        "toolCallId": "call-1",
        "name": "download",
        "attachments": attachments,
    }]);

    let (receipt, mut outcome) = {
        let mut inner = store.lock();
        store
            .put_transcript(
                &mut inner,
                &id,
                &thread,
                &UpdateThreadTranscriptRequest {
                    messages: messages.clone(),
                    if_revision: None,
                },
            )
            .expect("a profile violation is data here, not a refused write")
    };

    assert_eq!(receipt.accepted_as, TranscriptAcceptedAs::Raw);
    assert_eq!(receipt.message_count, 1, "the placeholder is one entry");
    let invalid = receipt.invalid.expect("the write explains itself");
    assert_eq!(
        invalid.error,
        format!(
            "thread \"{thread}\" messages[0].attachments attachments may contain at most 4 entries; received 5."
        ),
        "the reader's sentence: entry label, the field, then the validator's own detail"
    );

    store
        .commit(&store.lock(), &id, &mut outcome)
        .expect("the write is durable");

    // The live transcript is the placeholder, and the raw document is kept for the editor.
    let (placeholder, document) = {
        let inner = store.lock();
        let state = inner.session(&id).expect("the session");

        assert!(state.transcript_is_unreadable(&thread));

        (
            state
                .transcript_messages(&thread)
                .expect("the conversation"),
            store.transcript_document(state, &thread, "instruct"),
        )
    };

    assert_eq!(placeholder.len(), 1);
    match &placeholder[0] {
        HarnessMessage::System { content, .. } => assert_eq!(
            content.as_str(),
            format!(
                "[transcript unreadable: thread \"{thread}\" messages[0].attachments attachments may contain at most 4 entries; received 5.]"
            )
        ),
        other => panic!("the placeholder is a system entry, got {other:?}"),
    }
    assert_eq!(document.document, messages.to_string());
    assert_eq!(document.transcript_state, TranscriptState::Unreadable);
}

// ---------------------------------------------------------------------------
// 7. Attachments and the pending cap
// ---------------------------------------------------------------------------

#[tokio::test]
async fn attachment_refusals_happen_before_any_turn_exists() {
    let fixture = Fixture::with_scripts(
        "attachments",
        vec![Script::Ok(Answer::new("clipped", 4, 2))],
    );
    let store = &fixture.store;
    let id = fixture.session(None).await;
    let thread = fixture
        .thread(&id, &json!({"agent": "instruct", "origin": "host"}))
        .await;

    let submit = |attachments: Vec<HarnessAttachment>, input: &str| {
        fixture.submit(
            &id,
            contract::SubmitTaskRequest {
                run_options: None,
                input: input.to_owned(),
                attachments,
                references: Vec::new(),
                thread_id: Some(thread.clone()),
            },
        )
    };

    // 415: a MIME the kind table does not claim for that kind (`attachments.ts:465`, and TS's
    // `ATTACHMENT_MEDIA_TYPE` regex decides the status).
    assert_eq!(
        refused(
            submit(
                vec![clip(
                    "a1",
                    "notes.txt",
                    "text/plain",
                    AttachmentKind::Image,
                    "[Image 1]",
                    8
                )],
                "see [Image 1]",
            )
            .await
            .unwrap_err()
        ),
        (
            415,
            "attachments[0].mime \"text/plain\" is not valid for kind \"image\".".to_owned(),
        )
    );

    // 415 again, one step later: the MIME is allowed for the kind, but the bytes are another media's,
    // so the magic-signature table refuses it (`attachments.ts:290-373`).
    assert_eq!(
        refused(
            submit(
                vec![clip("a1", "pic.jpg", "image/jpeg", AttachmentKind::Image, "[Image 1]", 8)],
                "see [Image 1]",
            )
            .await
            .unwrap_err()
        ),
        (
            415,
            "attachments[0].data does not match its declared MIME \"image/jpeg\" (magic signature mismatch)."
                .to_owned(),
        )
    );

    // 400: a marker whose label disagrees with the kind (`attachments.ts:436-443`).
    assert_eq!(
        refused(
            submit(
                vec![clip(
                    "a1",
                    "pic.png",
                    "image/png",
                    AttachmentKind::Image,
                    "[File 1]",
                    8
                )],
                "see [File 1]",
            )
            .await
            .unwrap_err()
        ),
        (
            400,
            "attachments[0].marker \"[File 1]\" does not match kind \"image\".".to_owned(),
        )
    );

    // 400: two clips with the same id, and the refusal names the SECOND occurrence (`:539-551`).
    let dupe = vec![
        clip(
            "a1",
            "one.png",
            "image/png",
            AttachmentKind::Image,
            "[Image 1]",
            8,
        ),
        clip(
            "a1",
            "two.png",
            "image/png",
            AttachmentKind::Image,
            "[Image 2]",
            8,
        ),
    ];
    assert_eq!(
        refused(submit(dupe, "two clips").await.unwrap_err()),
        (
            400,
            "attachments contain the duplicate id \"a1\".".to_owned()
        )
    );

    // Every refusal created nothing at all: no turn, no backlog, no transcript.
    assert_eq!(fixture.resource(&id).await.session.turn_count, 0);
    assert_eq!(fixture.resource(&id).await.session.queue_depth, None);

    // An empty prompt with NO clip is the one thing a submit cannot be (`sessions.ts:1282`).
    assert_eq!(
        refused(submit(Vec::new(), "   ").await.unwrap_err()),
        (400, "A task cannot be empty.".to_owned())
    );
    // An empty prompt WITH a clip is legitimate: the clip is the work.
    let clip_only = submit(
        vec![clip(
            "a1",
            "pic.png",
            "image/png",
            AttachmentKind::Image,
            "[Image 1]",
            8,
        )],
        "   ",
    )
    .await
    .expect("a clip alone is a task");
    assert_eq!(clip_only.status, SessionTurnStatus::Queued);

    // A slash command carries neither clips nor references (`sessions.ts:1305-1306`).
    assert_eq!(
        refused(
            submit(
                vec![clip(
                    "a1",
                    "pic.png",
                    "image/png",
                    AttachmentKind::Image,
                    "[Image 1]",
                    8
                )],
                "/help",
            )
            .await
            .unwrap_err()
        ),
        (400, "A slash command cannot carry attachments.".to_owned())
    );

    let record = fixture
        .wait_turn(&id, &clip_only.turn_id, SessionTurnStatus::Done)
        .await;

    // The clip rides the turn record, and the transcript's user entry keeps it (`types/index.ts:121`).
    assert_eq!(
        record.attachments.as_ref().map(|entries| entries.len()),
        Some(1)
    );
    assert_eq!(record.attachments.as_ref().expect("one")[0].id, "a1");
    assert_eq!(fixture.transcript(&id, &thread)[0], {
        HarnessMessage::User {
            content: String::new(),
            attachments: vec![clip(
                "a1",
                "pic.png",
                "image/png",
                AttachmentKind::Image,
                "[Image 1]",
                8,
            )],

            included: None,
            message_id: None,
        }
    });

    // The run was handed the bytes, and the identified turn read projects the BYTE-FREE descriptor
    // (`api-reads.ts:414-422`).
    assert_eq!(fixture.executor.observed()[0].attachments, 1);
    let resource = {
        let inner = store.lock();
        let state = inner.session(&id).expect("the session");

        store::read::turn_resource_of(
            state,
            state.turn(&clip_only.turn_id).expect("the turn"),
            store.hub(),
        )
    };
    assert_eq!(resource.attachment_count, 1);
    let descriptors = resource.attachments.expect("the descriptor list");
    assert_eq!(descriptors[0].id, "a1");
    assert!(descriptors[0].has_bytes);
    assert_eq!(descriptors[0].size, 8);
    assert_eq!(descriptors[0].name, "pic.png");
}

#[tokio::test]
async fn a_task_past_the_retired_input_cap_is_accepted() {
    let fixture = Fixture::with_scripts(
        "input-unbounded",
        vec![Script::Ok(Answer::new("long", 1, 1))],
    );
    let id = fixture.session(None).await;

    // The retired `input_chars` cap was 200,000 and answered a 413. 250,000 characters is now an
    // ordinary task, and the record keeps the whole trimmed text.
    let input = "x".repeat(250_000);
    let accepted = fixture
        .task(&id, &input, None)
        .await
        .expect("a 250k-character task is admitted");

    assert_eq!(accepted.status, SessionTurnStatus::Queued);

    let record = fixture
        .wait_turn(&id, &accepted.turn_id, SessionTurnStatus::Done)
        .await;

    assert_eq!(record.prompt.len(), 250_000);
    assert_eq!(record.prompt, input);
}

#[tokio::test]
async fn attachments_past_the_retired_count_and_byte_caps_are_accepted() {
    let fixture = Fixture::with_scripts(
        "attachments-unbounded",
        vec![Script::Ok(Answer::new("clipped", 4, 2))],
    );
    let id = fixture.session(None).await;
    let thread = fixture
        .thread(&id, &json!({"agent": "instruct", "origin": "host"}))
        .await;

    // Five entries is PAST the retired `attachments_per_turn` cap (4); two of them are also past the
    // retired `attachment_bytes` cap (4 MiB) and together past the retired `total_attachment_bytes`
    // cap (8 MiB). Every one is still valid media, so the submit is accepted.
    const OVER_CAP: usize = 4 * 1024 * 1024 + 1;

    let attachments = vec![
        clip(
            "a1",
            "one.png",
            "image/png",
            AttachmentKind::Image,
            "[Image 1]",
            OVER_CAP,
        ),
        clip(
            "a2",
            "two.png",
            "image/png",
            AttachmentKind::Image,
            "[Image 2]",
            OVER_CAP,
        ),
        clip(
            "a3",
            "three.png",
            "image/png",
            AttachmentKind::Image,
            "[Image 3]",
            8,
        ),
        clip(
            "a4",
            "four.png",
            "image/png",
            AttachmentKind::Image,
            "[Image 4]",
            8,
        ),
        clip(
            "a5",
            "five.png",
            "image/png",
            AttachmentKind::Image,
            "[Image 5]",
            8,
        ),
    ];

    let accepted = fixture
        .submit(
            &id,
            contract::SubmitTaskRequest {
                run_options: None,
                input: "all five".to_owned(),
                attachments: attachments.clone(),
                references: Vec::new(),
                thread_id: Some(thread.clone()),
            },
        )
        .await
        .expect("five large clips are admitted");

    assert_eq!(accepted.status, SessionTurnStatus::Queued);

    let record = fixture
        .wait_turn(&id, &accepted.turn_id, SessionTurnStatus::Done)
        .await;

    assert_eq!(
        record.attachments.as_ref().map(Vec::len),
        Some(5),
        "every entry reached the turn record"
    );
    let sizes: Vec<u64> = record
        .attachments
        .as_ref()
        .expect("five")
        .iter()
        .map(|entry| entry.size)
        .collect();

    assert_eq!(sizes, vec![OVER_CAP as u64, OVER_CAP as u64, 8, 8, 8]);
}

#[tokio::test]
async fn a_session_accepts_more_than_the_retired_hundred_pending_tasks() {
    let (_release_tx, release_rx) = mpsc::channel::<()>(1);

    // Only ONE script is needed: a parked run holds the lane, and the executor's default answer
    // covers any run the backlog starts after the assertions are done.
    let fixture = Fixture::with_scripts(
        "pending-cap",
        vec![Script::Park {
            release: release_rx,
            answer: Answer::new("busy", 1, 1),
        }],
    );
    let id = fixture.session(None).await;
    let thread = fixture
        .thread(&id, &json!({"agent": "instruct", "origin": "host"}))
        .await;

    let running = fixture
        .task(&id, "the parked run", Some(&thread))
        .await
        .expect("the first submit runs");
    fixture.wait_running(&id, &running.turn_id).await;

    // 120 clips queue behind it. The old pending-task cap refused the 101st with a 429; the
    // unrestricted-admission wave removed both the cap and its sentence, so the whole backlog is
    // accepted and sequenced.
    const QUEUED: usize = 120;

    for ordinal in 0..QUEUED {
        let accepted = fixture
            .task_with_clip(&id, &format!("queued {ordinal}"), &thread)
            .await
            .unwrap_or_else(|error| panic!("submit {ordinal} should be accepted: {error}"));
        assert_eq!(accepted.queue_position, Some(ordinal as u64 + 1));
    }

    let resource = fixture.resource(&id).await;
    assert_eq!(resource.session.queue_depth, Some(QUEUED as u64));

    // A PAST-CAP submit is accepted too, and it gets the next sequence position rather than a 429.
    let over_cap = fixture
        .task_with_clip(&id, "past the old cap", &thread)
        .await
        .expect("a submit past the retired cap is accepted");

    assert_eq!(over_cap.queue_position, Some(QUEUED as u64 + 1));
    assert_eq!(
        fixture.resource(&id).await.session.queue_depth,
        Some(QUEUED as u64 + 1)
    );
    assert_eq!(
        fixture.turn_ids(&id).len(),
        QUEUED + 2,
        "the active run plus every accepted queued turn"
    );
}

// ---------------------------------------------------------------------------
// 8. Commands
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_command_turn_is_terminal_in_its_own_receipt_and_never_reaches_the_model() {
    let fixture = Fixture::with_scripts("commands", Vec::new());
    let _store = &fixture.store;
    let id = fixture.session(Some("commands")).await;

    let added = fixture
        .task(&id, "/task add buy milk", None)
        .await
        .expect("a command is accepted");

    // A command is an OPERATOR action: no queue, no pump, and the receipt is already terminal
    // (`sessions.ts:6111-6337`).
    assert_eq!(added.session_id, id);
    assert_eq!(added.status, SessionTurnStatus::Done);
    assert_eq!(added.queue_position, None);
    assert_eq!(added.steered, None);
    assert_eq!(
        added.thread_id, "",
        "a command acts on the session, so it has no conversation"
    );

    let record = fixture.turn(&id, &added.turn_id);
    assert_eq!(record.status, "done");
    assert_eq!(record.prompt, "/task add buy milk");
    assert!(
        record.started_at.is_some(),
        "the command turn is born running, never queued"
    );
    assert_eq!(
        record.usage, None,
        "no provider request means no tally at all"
    );
    assert_eq!(
        record
            .events
            .iter()
            .map(|entry| store::read::event_type_name(&entry.event))
            .collect::<Vec<_>>(),
        vec!["start", "tool_call", "tool_result"],
        "the command is recorded as one synthesized tool round"
    );

    // `HarnessToolCall.arguments` is a raw JSON STRING, so the command line rides INSIDE it
    // (`sessions.ts:6210-6214`), and the call name is the reserved `command` tool.
    let call = match &record.events[1].event {
        HarnessEvent::ToolCall { call, agent, .. } => {
            assert_eq!(agent, "instruct");
            call
        }
        other => panic!("the second event is a tool call, got {other:?}"),
    };
    assert_eq!(call.name, "command");
    assert_eq!(
        serde_json::from_str::<Value>(&call.arguments).expect("the arguments are JSON"),
        json!({"input": "/task add buy milk"})
    );
    let (content, is_error, outcome) = match &record.events[2].event {
        HarnessEvent::ToolResult {
            content,
            is_error,
            outcome,
            call_id,
            name,
            ..
        } => {
            assert_eq!(name, "command");
            // One synthesized call id pairs the call with its result: callId matching, never
            // positional (`sessions.ts:6156-6158`).
            assert_eq!(call_id.as_deref(), Some(call.id.as_str()));
            (content.clone(), *is_error, *outcome)
        }
        other => panic!("the third event is a tool result, got {other:?}"),
    };
    assert!(!is_error);
    assert_eq!(
        outcome,
        Some(typecrate_harness::contract::HarnessToolOutcome::Completed)
    );
    // A successful command's result text is the board line it produced.
    assert!(content.contains("buy milk"));

    // The board the command wrote is the store's own task host, and `/task list` prints TS's page
    // form: one line per row, then the counts, then the budget.
    let rows = fixture.task_host.rows();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].subject, "buy milk");
    assert_eq!(
        content,
        format!(
            "#{} [ ] buy milk\n1 total, 0 completed, 1 pending\nbudget: used 1, limit 1000",
            rows[0].id
        )
    );

    // A command turn carries NO conversation, creates none, and leaves the session idle with an empty
    // backlog: a command is not a run (`sessions.ts:6267-6271`).
    assert!(record.thread_id.is_none());
    assert_eq!(fixture.resource(&id).await.session.thread_count, 0);
    assert_eq!(fixture.session_status(&id), "idle");
    assert_eq!(fixture.resource(&id).await.session.queue_depth, None);
    // The executor was never consulted.
    assert!(fixture.executor.observed().is_empty());
    // A command still increments the turn counter, because the turn IS the audit record.
    assert_eq!(fixture.resource(&id).await.session.turn_count, 1);

    // An unknown name is a FAILED result, never a 4xx and never a thrown error
    // (`command.ts:122-127`).
    let unknown = fixture
        .task(&id, "/nope", None)
        .await
        .expect("the refusal is an answer, not an error");
    assert_eq!(unknown.status, SessionTurnStatus::Error);
    let unknown = fixture.turn(&id, &unknown.turn_id);
    assert_eq!(unknown.status, "error");
    match &unknown.events[2].event {
        HarnessEvent::ToolResult {
            content,
            is_error,
            outcome,
            ..
        } => {
            assert_eq!(content, "unknown command: /nope");
            assert!(is_error);
            assert_eq!(
                *outcome,
                Some(typecrate_harness::contract::HarnessToolOutcome::Failed),
                "a failed command is `failed`, never `rejected`"
            );
        }
        other => panic!("expected a tool result, got {other:?}"),
    }
    // A failed command does NOT raise the session-wide banner.
    assert_eq!(fixture.resource(&id).await.session.last_error, None);

    // `/help` is the live registry in TS's column form.
    let help = fixture.task(&id, "/help", None).await.expect("help");
    let help = match &fixture.turn(&id, &help.turn_id).events[2].event {
        HarnessEvent::ToolResult { content, .. } => content.clone(),
        other => panic!("expected a tool result, got {other:?}"),
    };
    let expected: Vec<String> = [
        ("help", "/help [command]"),
        ("tools", "/tools [filter]"),
        (
            "task",
            "/task list | /task create <subject> [-d <description>] [-b \"blocked by\"] | /task get <id> | /task update <id> [-s <status>] [-o <owner>] [-m key=value ...] | /task delete <id>",
        ),
        ("websearch", "/websearch <query> [context]"),
        ("webfetch", "/webfetch <url> [instruction]"),
    ]
    .iter()
    .map(|(name, usage)| format!("/{name:<12} - {usage}"))
    .collect();
    assert_eq!(
        help,
        format!("Available commands:\n{}", expected.join("\n"))
    );

    // A bare `/name` is that command's usage card (`command-builtins.ts:26-34`).
    let card = fixture.task(&id, "/tools", None).await.expect("the card");
    let card = match &fixture.turn(&id, &card.turn_id).events[2].event {
        HarnessEvent::ToolResult { content, .. } => content.clone(),
        other => panic!("expected a tool result, got {other:?}"),
    };
    assert_eq!(
        card,
        "/tools - List the tools registered in this harness.\nUsage: /tools [filter]"
    );

    // `/websearch` cannot run a tool body in this build, so it answers with the bridge note - a
    // deliberate simplification, stated rather than hidden (see knowledge.md "T3").
    let web = fixture
        .task(&id, "/websearch rust lifetimes", None)
        .await
        .expect("the note is an answer");
    let web = match &fixture.turn(&id, &web.turn_id).events[2].event {
        HarnessEvent::ToolResult { content, .. } => content.clone(),
        other => panic!("expected a tool result, got {other:?}"),
    };
    assert_eq!(
        web,
        "/websearch rust lifetimes\nThis build routes websearch through the integrated websearch tool; enable it with toolRequest and call it directly."
    );

    // Five command turns, all recorded in order, and the session read agrees.
    assert_eq!(fixture.resource(&id).await.session.turn_count, 5);
    assert_eq!(
        fixture
            .turn_ids(&id)
            .iter()
            .map(|turn_id| fixture.turn(&id, turn_id).prompt.clone())
            .collect::<Vec<_>>(),
        vec![
            "/task add buy milk",
            "/nope",
            "/help",
            "/tools",
            "/websearch rust lifetimes",
        ]
    );
}

#[tokio::test]
async fn the_command_list_a_session_offers_is_its_live_registry() {
    let fixture = Fixture::with_scripts("command-rows", Vec::new());
    let store = &fixture.store;
    let id = fixture.session(None).await;

    let page = serde_json::from_value::<contract::CommandPage>(
        store
            .session_commands(&id, &Query::new())
            .await
            .expect("the registry is readable"),
    )
    .expect("a commands answer is a page");

    // Sorted by name, the way `commandRowsOf` orders the registry (`api-reads.ts:770-781`).
    assert_eq!(
        page.items
            .iter()
            .map(|row| row.name.as_str())
            .collect::<Vec<_>>(),
        vec!["help", "task", "tools", "webfetch", "websearch"]
    );
    assert_eq!(page.items[0].invocation, "/help");
    assert_eq!(page.items[0].usage.as_deref(), Some("/help [command]"));
    assert_eq!(
        page.items[0].description,
        "List available commands. `/help` lists all; `/help <command>` explains one."
    );
    assert_eq!(page.meta.next_cursor, None);
    assert_eq!(page.meta.limit, 5);

    // A slash line is recognized as a command only after trimming, and any registered name counts -
    // including an unknown one, whose refusal IS the answer (`command.ts:130-140`).
    assert!(store::commands::is_command_prompt("  /help me"));
    assert!(store::commands::is_command_prompt("/whatever"));
    assert!(!store::commands::is_command_prompt("help me"));
    assert!(!store::commands::is_command_prompt(""));
    assert!(store::commands::known_command("webfetch"));
    assert!(!store::commands::known_command("nope"));
}

// ---------------------------------------------------------------------------
// 9. Owner actions
// ---------------------------------------------------------------------------

#[tokio::test]
async fn an_action_request_waits_answers_and_expires_with_its_run() {
    let fixture = Fixture::with_scripts("actions", Vec::new());
    let store = &fixture.store;
    let id = fixture.session(None).await;

    // The host the store hands a live run (`turns.rs:build_input`) is reachable the same way outside
    // one: the same inner Arc, the same hub, the same addressing.
    let host = Arc::new(StoreActionHost::new(
        store.inner_arc(),
        store.hub_arc(),
        &id,
        "turn-probe",
        None,
        "instruct",
    ));
    let question = json!({
        "question": "Which build should I ship?",
        "recommended": "debug",
        "options": [
            {"id": "release", "label": "Release"},
            {"id": "debug", "label": "Debug", "description": "slower, with symbols"},
        ],
    });

    let waiting = {
        let host = Arc::clone(&host);
        let question = question.clone();
        tokio::spawn(async move { host.request(question).await })
    };

    fixture
        .wait_until("the question to be parked", || {
            (fixture.waiting_actions(&id).len() == 1).then_some(())
        })
        .await;

    // The listed row carries the VERBATIM recorded request, so the options a client may answer with
    // are the options the model offered (`harness-api.ts:1283`).
    let request_id = {
        let inner = store.lock();
        let state = inner.session(&id).expect("the session");
        let list = store.list_actions(state, &Query::new(), store.revision_of(&id));

        assert_eq!(list.total, 1);
        assert_eq!(list.pending.len(), 1);
        assert!(list.completed.is_empty(), "no `?completed=1`, no history");
        let pending = &list.pending[0];
        assert_eq!(pending.turn_id, "turn-probe");
        assert_eq!(pending.agent, "instruct");
        assert_eq!(pending.thread_id, None);
        assert_eq!(pending.request.question, "Which build should I ship?");
        assert_eq!(pending.request.recommended, "debug");
        assert!(
            pending.request.allow_custom,
            "free text is part of the contract"
        );
        assert_eq!(pending.request.options.len(), 2);
        assert_eq!(
            pending.request.options[1].description.as_deref(),
            Some("slower, with symbols")
        );
        pending.request.request_id.clone()
    };

    // The id is the RUNTIME's, never the caller's (`types/index.ts:865`): a submitted `requestId` is
    // replaced, which is why two questions with the same submitted id are two distinct questions.
    assert_ne!(request_id, "req-dup");
    assert_eq!(fixture.resource(&id).await.pending_action_count, 1);

    // An option the recorded request does not offer is refused, and the refusal lists the valid ones
    // (`api.ts:1295-1305`).
    let error = {
        let mut inner = store.lock();
        store
            .answer_action(
                &mut inner,
                &id,
                &request_id,
                &ActionChoiceInput::Option {
                    option_id: "nope".to_owned(),
                },
            )
            .unwrap_err()
    };
    assert_eq!(
        refused(error),
        (
            400,
            "Unknown option \"nope\". Valid options: release (Release), debug (Debug).".to_owned(),
        )
    );
    // An empty custom answer is refused too, and the question is still waiting.
    let error = {
        let mut inner = store.lock();
        store
            .answer_action(
                &mut inner,
                &id,
                &request_id,
                &ActionChoiceInput::Custom {
                    text: "   ".to_owned(),
                },
            )
            .unwrap_err()
    };
    assert_eq!(
        refused(error),
        (400, "A custom answer cannot be empty.".to_owned())
    );
    assert_eq!(fixture.waiting_actions(&id).len(), 1);

    // The answer resolves the parked promise, and the payload IS the recorded answer.
    let (result, mut outcome) = {
        let mut inner = store.lock();
        store
            .answer_action_option(&mut inner, &id, &request_id, "release")
            .expect("the owner answered")
    };
    assert!(result.ok);
    assert_eq!(result.request_id, request_id);
    assert!(result.resolved_at > 0);
    store
        .commit(&store.lock(), &id, &mut outcome)
        .expect("the answer is durable");

    let answered = waiting
        .await
        .expect("the run's task")
        .expect("the host answered");
    let answer: HarnessActionAnswer =
        serde_json::from_value(answered).expect("the promise payload is the recorded answer");
    assert_eq!(answer.request_id, request_id);
    assert_eq!(
        answer.choice,
        typecrate_harness::contract::HarnessActionChoice::Option {
            option_id: "release".to_owned(),
        }
    );
    assert_eq!(
        answer.source,
        typecrate_harness::contract::ActionAnswerSource::Owner
    );

    // A question cannot be answered twice: the entry survives as history, so the second attempt is
    // the "already answered" conflict (`sessions.ts:2750-2760`).
    let error = {
        let mut inner = store.lock();
        store
            .answer_action_option(&mut inner, &id, &request_id, "debug")
            .unwrap_err()
    };
    assert_eq!(
        refused(error),
        (
            409,
            format!("Action request \"{request_id}\" was already answered or has expired.")
        )
    );

    // The list now has no live question, and `?completed=1` shows the answer history. The guard is
    // scoped to a block so nothing is held across the `resource()` await below (`mod.rs` "THE LOCK").
    {
        let inner = store.lock();
        let state = inner.session(&id).expect("the session");
        let list = store.list_actions(state, &query(&[("completed", "1")]), store.revision_of(&id));

        assert!(list.pending.is_empty());
        assert_eq!(list.completed.len(), 1);
        assert_eq!(list.completed[0].request.request_id, request_id);
        // D14: `total` is the LIVE pending count, not the mixed storage length. The answered
        // question is history now, so it does not raise the live figure.
        assert_eq!(list.total, 0);
        assert!(
            !list.truncated,
            "one settled answer is inside the newest-64 window"
        );
    }

    // `pending_action_count` is the ENTRY count, not the live count: TS reports
    // `record.pendingActions.size` (`api-reads.ts:227`), and an answered question stays in that map
    // until it is pruned. The live list is the one the actions route pages.
    assert_eq!(fixture.resource(&id).await.pending_action_count, 1);
    assert!(fixture.waiting_actions(&id).is_empty());

    // The cap is enforced before anything is recorded, so an over-limit question never appears in the
    // list its owner would read (`core/action.ts:181-186`).
    let mut waiting_tasks = Vec::new();
    for ordinal in 0..10 {
        let host = Arc::clone(&host);
        waiting_tasks.push(tokio::spawn(async move {
            host.request(json!({
                "question": format!("Question {ordinal}?"),
                "recommended": "yes",
                "options": [{"id": "yes", "label": "Yes"}, {"id": "no", "label": "No"}],
            }))
            .await
        }));
    }
    fixture
        .wait_until("ten questions to be parked", || {
            (fixture.waiting_actions(&id).len() == 10).then_some(())
        })
        .await;
    assert_eq!(fixture.waiting_actions(&id).len(), 10);
    let refusal = host
        .request(json!({
            "question": "The eleventh?",
            "recommended": "yes",
            "options": [{"id": "yes", "label": "Yes"}, {"id": "no", "label": "No"}],
        }))
        .await
        .expect_err("an eleventh question is refused");
    // The reference's guard is SESSION-wide (`sessions.ts:3604`), not per run: every live
    // question counts whichever turn/run parked it. D3 wording (`sessions.ts:3621`): the host
    // owner answers, the requester cannot answer its own questions, and it retries after an
    // answer lands.
    assert_eq!(
        refusal,
        "This session already has 10 unanswered action requests. The host owner must answer at least one of them before another request can start; this requester cannot answer its own questions. Wait for an answer to land, then retry (optionally with fewer questions)."
    );
    assert!(!refusal.contains("answer one before asking another"));

    // And a question cannot outlive its run: the expiry rejects the promise with the sentence the
    // model reads back (`sessions.ts:7377-7382`). The settled ids are what the store announces, one
    // `action.closed` per settlement (`sessions.ts:2325-2335`, T16).
    let parked: Vec<String> = fixture
        .waiting_actions(&id)
        .iter()
        .map(|row| row.request.request_id.clone())
        .collect();
    let expired = {
        let mut inner = store.lock();
        let state = inner.session_mut(&id).expect("the session");

        state.expire_actions(store::session::ACTION_RUN_ENDED_MESSAGE, None)
    };
    assert_eq!(expired, parked);
    assert_eq!(expired.len(), 10);
    assert!(fixture.waiting_actions(&id).is_empty());

    for task in waiting_tasks {
        assert_eq!(
            task.await
                .expect("the run's task")
                .expect_err("an expiry is a failure"),
            "The run ended before the action request was answered. Ask again if the question is still required."
        );
    }
}

/// T28/W14a — the R1 hold read (`harness.ts:14126-14134` `ownsUnsettledActionRequest`): the
/// store-side predicate the turn loop's head re-parks on. Live questions count for the turn
/// that parked them and for NO OTHER turn; an answer or an expiry settles the hold.
#[tokio::test]
async fn the_hold_read_names_the_turn_that_owns_an_unsettled_question() {
    let fixture = Fixture::with_scripts("hold-read", Vec::new());
    let store = &fixture.store;
    let id = fixture.session(None).await;

    let host = Arc::new(StoreActionHost::new(
        store.inner_arc(),
        store.hub_arc(),
        &id,
        "turn-hold",
        None,
        "instruct",
    ));
    let other = StoreActionHost::new(
        store.inner_arc(),
        store.hub_arc(),
        &id,
        "turn-other",
        None,
        "instruct",
    );

    // Nothing parked: nobody owns a hold.
    assert!(!host.owns_unsettled_question("turn-hold"));
    assert!(!other.owns_unsettled_question("turn-other"));

    let question = json!({
        "question": "Which build should I ship?",
        "recommended": "debug",
        "options": [
            {"id": "release", "label": "Release"},
            {"id": "debug", "label": "Debug", "description": "slower, with symbols"},
        ],
    });

    let waiting = {
        let host = Arc::clone(&host);
        let question = question.clone();
        tokio::spawn(async move { host.request(question).await })
    };

    fixture
        .wait_until("the question to be parked", || {
            (fixture.waiting_actions(&id).len() == 1).then_some(())
        })
        .await;

    // The question is live under the turn that parked it — and under NO OTHER turn: two runs
    // of one session never hold each other (`harness.ts:14122-14125`).
    assert!(host.owns_unsettled_question("turn-hold"));
    assert!(!other.owns_unsettled_question("turn-other"));
    assert!(!host.owns_unsettled_question("turn-other"));

    // The answer settles it.
    let request_id = fixture.waiting_actions(&id)[0].request.request_id.clone();
    {
        let mut inner = store.lock();
        store
            .answer_action_option(&mut inner, &id, &request_id, "release")
            .expect("the owner answered");
    }
    let _ = waiting.await.expect("the run's task");

    assert!(!host.owns_unsettled_question("turn-hold"));

    // Parked again, then EXPIRED by the run ending: an expired question owns no hold either
    // (the release door's fact — `releaseActionRequestForCall`, `harness.ts:14111-14119`).
    let waiting = {
        let host = Arc::clone(&host);
        let question = question.clone();
        tokio::spawn(async move { host.request(question).await })
    };

    fixture
        .wait_until("the second question to be parked", || {
            (fixture.waiting_actions(&id).len() == 1).then_some(())
        })
        .await;
    assert!(host.owns_unsettled_question("turn-hold"));

    {
        let mut inner = store.lock();
        let state = inner.session_mut(&id).expect("the session");
        state.expire_actions(store::session::ACTION_RUN_ENDED_MESSAGE, None);
    }
    let _ = waiting
        .await
        .expect("the run's task")
        .expect_err("an expiry is a failure");

    assert!(!host.owns_unsettled_question("turn-hold"));
}

#[tokio::test]
async fn a_malformed_action_request_is_a_tool_failure_the_model_can_read() {
    let fixture = Fixture::with_scripts("action-parse", Vec::new());
    let store = &fixture.store;
    let id = fixture.session(None).await;

    let host = StoreActionHost::new(
        store.inner_arc(),
        store.hub_arc(),
        &id,
        "turn-x",
        None,
        "instruct",
    );

    // The runtime's parser is the authority on the SHAPE, and every refusal is a tool error the
    // model reads rather than a 4xx (`core/action.ts:140-176`).
    // D10: the host seam now runs the SAME strict validator as the model tool path. Every case
    // below was accepted (or silently ignored) by the old host-only parser and is now refused with
    // the model path's exact sentence.
    let pair = json!([{"id": "a", "label": "A"}, {"id": "b", "label": "B"}]);
    let cases: Vec<(Value, &str)> = vec![
        (
            json!({"recommended": "a", "options": pair}),
            "actionRequest question must be a non-blank string of at most 4000 characters.",
        ),
        (
            json!({"question": "No array?", "recommended": "a"}),
            "actionRequest options must be an array of 2-8 options.",
        ),
        (
            json!({"question": "One option?", "recommended": "a", "options": [{"id": "a", "label": "A"}]}),
            "actionRequest options must hold between 2 and 8 entries; received 1.",
        ),
        (
            json!({"question": "None?", "recommended": "a", "options": []}),
            "actionRequest options must hold between 2 and 8 entries; received 0.",
        ),
        (
            json!({"question": "Too many?", "recommended": "a", "options": [
                {"id": "a", "label": "A"}, {"id": "b", "label": "B"}, {"id": "c", "label": "C"},
                {"id": "d", "label": "D"}, {"id": "e", "label": "E"}, {"id": "f", "label": "F"},
                {"id": "g", "label": "G"}, {"id": "h", "label": "H"}, {"id": "i", "label": "I"},
            ]}),
            "actionRequest options must hold between 2 and 8 entries; received 9.",
        ),
        (
            json!({"question": "q".repeat(4_001), "recommended": "a", "options": pair}),
            "actionRequest question must be a non-blank string of at most 4000 characters.",
        ),
        (
            json!({"question": "Blank id?", "recommended": "a", "options": [{"id": " ", "label": "A"}, {"id": "b", "label": "B"}]}),
            "actionRequest options[0].id must be a string of letters, digits, \"_\" or \"-\" (1-32 characters).",
        ),
        (
            json!({"question": "Bad recommendation?", "recommended": "missing", "options": pair}),
            "actionRequest recommended \"missing\" is not one of the supplied option ids.",
        ),
        // Unknown keys: top level, and inside an option. `allowCustom` is NOT a model argument and
        // is not in the workspace; it is only accepted by the HOST envelope (checked below), which
        // strips it before this exact-key gate.
        (
            json!({"question": "Extra?", "recommended": "a", "options": pair, "extra": 1}),
            "actionRequest has unknown property \"extra\". Allowed properties: question, recommended, options.",
        ),
        (
            json!({"question": "Extra option key?", "recommended": "a", "options": [
                {"id": "a", "label": "A"},
                {"id": "b", "label": "B", "extra": 1},
            ]}),
            "actionRequest options[1] has unknown property \"extra\". Allowed properties: id, label, description.",
        ),
        (
            json!({"question": "Submitted id?", "recommended": "a", "options": pair, "requestId": "req-mine"}),
            "actionRequest has unknown property \"requestId\". Allowed properties: question, recommended, options.",
        ),
        // The id grammar and length bound the old parser never checked.
        (
            json!({"question": "Bad grammar?", "recommended": "a", "options": [{"id": "bad id", "label": "A"}, {"id": "b", "label": "B"}]}),
            "actionRequest options[0].id must be a string of letters, digits, \"_\" or \"-\" (1-32 characters).",
        ),
        (
            json!({"question": "Long id?", "recommended": "a", "options": [{"id": "a".repeat(33), "label": "A"}, {"id": "b", "label": "B"}]}),
            "actionRequest options[0].id must be a string of letters, digits, \"_\" or \"-\" (1-32 characters).",
        ),
        (
            json!({"question": "Duplicate?", "recommended": "a", "options": [{"id": "a", "label": "A"}, {"id": "a", "label": "Again"}]}),
            "actionRequest options[1].id duplicates option id \"a\".",
        ),
        // Label and description bounds the old parser never checked.
        (
            json!({"question": "Blank label?", "recommended": "a", "options": [{"id": "a", "label": " "}, {"id": "b", "label": "B"}]}),
            "actionRequest options[0].label must be a non-empty string of at most 120 characters for \"a\".",
        ),
        (
            json!({"question": "Long label?", "recommended": "a", "options": [{"id": "a", "label": "L".repeat(121)}, {"id": "b", "label": "B"}]}),
            "actionRequest options[0].label must be a non-empty string of at most 120 characters for \"a\".",
        ),
        (
            json!({"question": "Null description?", "recommended": "a", "options": [{"id": "a", "label": "A", "description": null}, {"id": "b", "label": "B"}]}),
            "actionRequest options[0].description must be a string of at most 500 characters.",
        ),
        (
            json!({"question": "Long description?", "recommended": "a", "options": [{"id": "a", "label": "A", "description": "D".repeat(501)}, {"id": "b", "label": "B"}]}),
            "actionRequest options[0].description must be a string of at most 500 characters.",
        ),
        // C4: `recommended` runs the SAME id gate each option id runs (TS routes both through
        // `optionId`, `action.ts:236`/`:246`), so length and grammar are refused with the id
        // sentence BEFORE the membership test.
        (
            json!({"question": "Long recommendation?", "recommended": "a".repeat(33), "options": [{"id": "a", "label": "A"}, {"id": "b", "label": "B"}]}),
            "actionRequest recommended must be a string of letters, digits, \"_\" or \"-\" (1-32 characters).",
        ),
        (
            json!({"question": "Bad recommendation grammar?", "recommended": "bad id", "options": [{"id": "a", "label": "A"}, {"id": "b", "label": "B"}]}),
            "actionRequest recommended must be a string of letters, digits, \"_\" or \"-\" (1-32 characters).",
        ),
        (
            json!({"question": "Null recommendation?", "recommended": null, "options": [{"id": "a", "label": "A"}, {"id": "b", "label": "B"}]}),
            "actionRequest recommended must be a string of letters, digits, \"_\" or \"-\" (1-32 characters).",
        ),
    ];

    for (request, expected) in cases {
        let refusal = host
            .request(request.clone())
            .await
            .expect_err("a refusal is expected");
        assert_eq!(refusal, expected, "the parser's sentence for {request}");
    }

    // Nothing was recorded by any refusal.
    assert!(fixture.waiting_actions(&id).is_empty());

    // The runtime's own `allowCustom: true` envelope flag is the ONE extra key the host seam
    // accepts (the model path strips/ignores it); it is stripped before the strict body check, and
    // the runtime still mints the id and records `allowCustom: true`.
    let accepted = typecrate_harness::store::actions::parse_action_request(&json!({
        "question": "Ship it?",
        "recommended": "yes",
        "options": [
            {"id": "yes", "label": "Yes"},
            {"id": "no", "label": "No"},
        ],
        "allowCustom": true,
    }))
    .expect("the host envelope is a valid request");
    assert_eq!(accepted.question, "Ship it?");
    assert_eq!(accepted.recommended, "yes");
    assert!(accepted.allow_custom);
    assert!(
        !accepted.request_id.is_empty(),
        "the host still mints the runtime id"
    );

    // Answering a question that was never asked is a 404 naming it.
    let error = {
        let mut inner = store.lock();
        store
            .answer_action_option(&mut inner, &id, "req-gone", "a")
            .unwrap_err()
    };
    assert_eq!(refused(error).0, 404);
}

/// Parks one owner question through the production host and waits until the store lists it.
///
/// Returns the runtime-minted request id and the host task, which stays parked until the test
/// answers or expires the question.
///
/// The id is selected as the one that was NOT already waiting, snapshotted before the spawn.
/// `wait_until` runs its FIRST probe before the spawned task has been polled at all, so on a
/// current-thread runtime `.last()` would hand back a question that was already live — which is
/// exactly what the history test does (it keeps a sentinel parked). Answering that sentinel would
/// settle the wrong task and leave the newly parked question waiting forever.
async fn park_action(
    fixture: &Fixture,
    host: &Arc<StoreActionHost>,
    session_id: &str,
    question: Value,
) -> (String, tokio::task::JoinHandle<Result<Value, String>>) {
    let before: Vec<String> = fixture
        .waiting_actions(session_id)
        .into_iter()
        .map(|row| row.request.request_id)
        .collect();

    let waiting = {
        let host = Arc::clone(host);
        tokio::spawn(async move { host.request(question).await })
    };

    let request_id = fixture
        .wait_until("the new owner question to be listed", || {
            fixture
                .waiting_actions(session_id)
                .into_iter()
                .map(|row| row.request.request_id)
                .find(|request_id| !before.contains(request_id))
        })
        .await;

    (request_id, waiting)
}

/// Answers one parked question with free text through the STORE door (not the HTTP route), which is
/// the in-process path `StoreActionHost` serves.
fn answer_with_custom(
    store: &Store,
    session_id: &str,
    request_id: &str,
    text: &str,
) -> Result<(), ApiError> {
    let mut inner = store.lock();

    store
        .answer_action(
            &mut inner,
            session_id,
            request_id,
            &ActionChoiceInput::Custom {
                text: text.to_owned(),
            },
        )
        .map(|_outcome| ())
}

/// D9: a free-text answer is capped at TS's `ACTION_REQUEST_LIMITS.customTextMax` (4,000) on the
/// STORE door, counted in UTF-16 code units exactly like the question bounds.
///
/// The old store only trimmed and rejected empty text, so a ~1 MB answer (there is no body-byte cap
/// at all now) was accepted and later made the batch `{answers:[...]}` document exceed
/// `ACTION_BATCH_RESULT_BUDGET_BYTES`; `tools/result.rs` refuses a JSON document WHOLE, which would
/// drop every answer in the batch. Rejecting here is what keeps a multi-KB answer out of that
/// document.
#[tokio::test]
async fn a_custom_action_answer_is_capped_at_the_typescript_limit() {
    let fixture = Fixture::with_scripts("action-custom-cap", Vec::new());
    let store = &fixture.store;
    let id = fixture.session(None).await;
    let host = Arc::new(StoreActionHost::new(
        store.inner_arc(),
        store.hub_arc(),
        &id,
        "turn-cap",
        None,
        "instruct",
    ));
    let question = || {
        json!({
            "question": "Anything else?",
            "recommended": "yes",
            "options": [
                {"id": "yes", "label": "Yes"},
                {"id": "no", "label": "No"},
            ],
        })
    };

    // ---- 4,001 characters is the exact boundary+1, with TS's sentence. ----
    let (request_id, waiting) = park_action(&fixture, &host, &id, question()).await;
    let error = answer_with_custom(store, &id, &request_id, &"x".repeat(4_001))
        .expect_err("4,001 characters is over the cap");
    assert_eq!(
        refused(error),
        (
            400,
            "actionRequest.choice.text is 4001 characters; the maximum is 4000.".to_owned()
        )
    );
    assert_eq!(
        fixture.waiting_actions(&id).len(),
        1,
        "a rejected answer leaves the question live"
    );

    // The count is UTF-16 code units: 2,001 astral characters are 4,002 code units and refused,
    // even though Rust sees only 2,001 `char`s.
    let emoji = "😀".repeat(2_001);
    let error = answer_with_custom(store, &id, &request_id, &emoji)
        .expect_err("4,002 UTF-16 code units is over the cap");
    assert_eq!(
        refused(error),
        (
            400,
            "actionRequest.choice.text is 4002 characters; the maximum is 4000.".to_owned()
        )
    );

    // The D9 shape itself: a ~100 KB answer is rejected instead of entering the batch document.
    let huge = "v".repeat(100_000);
    let error = answer_with_custom(store, &id, &request_id, &huge)
        .expect_err("a 100 KB answer is far over the cap");
    assert_eq!(
        refused(error),
        (
            400,
            "actionRequest.choice.text is 100000 characters; the maximum is 4000.".to_owned()
        )
    );

    // ---- exactly 4,000 ASCII characters is ACCEPTED and recorded verbatim. ----
    let exact = "x".repeat(4_000);
    answer_with_custom(store, &id, &request_id, &exact).expect("exactly 4,000 is accepted");
    let answered = waiting
        .await
        .expect("the host task ran")
        .expect("the question is answered");
    let answer: HarnessActionAnswer =
        serde_json::from_value(answered).expect("the promise payload is the recorded answer");
    assert_eq!(
        answer.choice,
        typecrate_harness::contract::HarnessActionChoice::Custom {
            text: exact.clone()
        }
    );
    // ---- exactly 4,000 UTF-16 code units of astral text is also accepted (2,000 emoji). ----
    let (request_id, waiting) = park_action(&fixture, &host, &id, question()).await;
    let astral = "😀".repeat(2_000);
    answer_with_custom(store, &id, &request_id, &astral)
        .expect("4,000 UTF-16 code units is exactly the cap");
    let answered = waiting
        .await
        .expect("the host task ran")
        .expect("the question is answered");
    let answer: HarnessActionAnswer =
        serde_json::from_value(answered).expect("the promise payload is the recorded answer");
    assert_eq!(
        answer.choice,
        typecrate_harness::contract::HarnessActionChoice::Custom { text: astral }
    );
}

/// D11: the bounded completed history keeps the NEWEST 64 settled entries (TS shifts the oldest id
/// out of its FIFO), preserves live questions, and `list_actions` computes `total`/`truncated` from
/// the live/settled split (D14).
#[tokio::test]
async fn the_completed_action_history_keeps_the_newest_sixty_four() {
    let fixture = Fixture::with_scripts("action-history", Vec::new());
    let store = &fixture.store;
    let id = fixture.session(None).await;
    let host = Arc::new(StoreActionHost::new(
        store.inner_arc(),
        store.hub_arc(),
        &id,
        "turn-history",
        None,
        "instruct",
    ));
    let question = |ordinal: usize| {
        json!({
            "question": format!("Question {ordinal}?"),
            "recommended": "yes",
            "options": [
                {"id": "yes", "label": "Yes"},
                {"id": "no", "label": "No"},
            ],
        })
    };

    // A live sentinel stays parked through the whole run: pruning history must never touch it.
    let (sentinel_id, sentinel_task) = park_action(&fixture, &host, &id, question(0)).await;

    let mut answered_ids: Vec<String> = Vec::new();

    for ordinal in 0..65 {
        let (request_id, waiting) = park_action(&fixture, &host, &id, question(ordinal + 1)).await;
        answer_with_custom(store, &id, &request_id, &format!("answer-{ordinal}"))
            .expect("the test answer is inside the cap");
        waiting
            .await
            .expect("the host task ran")
            .expect("the question is answered");
        answered_ids.push(request_id);

        if ordinal == 63 {
            // Exactly 64 settled entries: still the whole window, nothing omitted, and the live
            // sentinel is the ONLY pending row.
            let inner = store.lock();
            let state = inner.session(&id).expect("the session");
            let list =
                store.list_actions(state, &query(&[("completed", "1")]), store.revision_of(&id));

            assert_eq!(list.completed.len(), 64);
            assert_eq!(
                list.completed[0].request.request_id, answered_ids[0],
                "at the boundary the FIRST settled entry is still inside the window"
            );
            assert_eq!(
                list.completed[63].request.request_id, answered_ids[63],
                "and the newest settled entry is the last row"
            );
            assert_eq!(
                list.total, 1,
                "D14: `total` counts the live sentinel, not the 64 settled entries"
            );
            assert!(!list.truncated);
        }
    }

    // The 65th answer drops the OLDEST settled entry (the one answered first), never the newest.
    // The read is scoped in a block: `store.lock()` is a `std::sync::Mutex`, so its guard must be
    // OUT OF SCOPE before the sentinel's `await` below (clippy's `await_holding_lock` is scope-based
    // and a textual `drop` in the same scope does not satisfy it).
    {
        let inner = store.lock();
        let state = inner.session(&id).expect("the session");
        let list = store.list_actions(state, &query(&[("completed", "1")]), store.revision_of(&id));

        assert_eq!(list.completed.len(), 64);
        assert_eq!(
            list.completed[0].request.request_id, answered_ids[1],
            "the oldest settled entry fell out of the newest-64 window"
        );
        assert_eq!(
            list.completed[63].request.request_id, answered_ids[64],
            "the answer that just settled is retained"
        );
        assert_eq!(list.completed.len(), answered_ids.len() - 1);
        assert!(
            !list
                .completed
                .iter()
                .any(|row| row.request.request_id == answered_ids[0]),
            "the first answer is gone"
        );
        assert_eq!(list.total, 1, "the live sentinel is still live");
        assert!(
            list.truncated,
            "one settled entry has fallen out of the newest-64 window, so the history the caller \
             received is incomplete"
        );
        assert_eq!(
            list.pending
                .iter()
                .map(|row| row.request.request_id.as_str())
                .collect::<Vec<_>>(),
            vec![sentinel_id.as_str()],
            "pruning history preserves the live question"
        );

        // Without `?completed=`, the history is empty and `truncated` is FALSE: the flag is meaningful
        // only when the caller asked for the history.
        let bare = store.list_actions(state, &Query::new(), store.revision_of(&id));
        assert!(bare.completed.is_empty());
        assert!(!bare.truncated);
        assert_eq!(bare.total, 1);
        assert_eq!(bare.pending.len(), 1);
    }

    answer_with_custom(store, &id, &sentinel_id, "sentinel done").expect("the sentinel answers");
    sentinel_task
        .await
        .expect("the host task ran")
        .expect("the sentinel is answered");
}

/// C1: the completed history is ordered by SETTLEMENT time, not by opening time. TS pushes an id
/// into `completedActions` when the question settles (`sessions.ts:3741-3745`), so the reference's
/// own second-then-first batch answer must report the FIRST answer as the older entry.
#[tokio::test]
async fn questions_report_the_order_they_settled_not_the_order_they_opened() {
    let fixture = Fixture::with_scripts("action-settlement-basic", Vec::new());
    let store = &fixture.store;
    let id = fixture.session(None).await;
    let host = Arc::new(StoreActionHost::new(
        store.inner_arc(),
        store.hub_arc(),
        &id,
        "turn-settlement",
        None,
        "instruct",
    ));
    let question = |ordinal: usize| {
        json!({
            "question": format!("Question {ordinal}?"),
            "recommended": "yes",
            "options": [
                {"id": "yes", "label": "Yes"},
                {"id": "no", "label": "No"},
            ],
        })
    };

    // Three questions open in order 1,2,3 and settle in order 1,3,2: q2 is the NEWEST settlement
    // even though it is not the newest opening.
    let (q1, task1) = park_action(&fixture, &host, &id, question(1)).await;
    let (q2, task2) = park_action(&fixture, &host, &id, question(2)).await;
    let (q3, task3) = park_action(&fixture, &host, &id, question(3)).await;

    for (request_id, task) in [
        (q1.as_str(), task1),
        (q3.as_str(), task3),
        (q2.as_str(), task2),
    ] {
        answer_with_custom(store, &id, request_id, "settled")
            .expect("the answer is inside the cap");
        task.await
            .expect("the host task ran")
            .expect("the question is answered");
    }

    let (newest_two, whole_window) = {
        let inner = store.lock();
        let state = inner.session(&id).expect("the session");
        (state.completed_actions(2), state.completed_actions(3))
    };
    assert_eq!(
        newest_two
            .iter()
            .map(|row| row.request.request_id.as_str())
            .collect::<Vec<_>>(),
        vec![q3.as_str(), q2.as_str()],
        "completed_actions(2) is the newest two SETTLEMENTS, oldest-first: q3 then q2"
    );
    assert_eq!(
        whole_window
            .iter()
            .map(|row| row.request.request_id.as_str())
            .collect::<Vec<_>>(),
        vec![q1.as_str(), q3.as_str(), q2.as_str()],
        "the whole window is settlement order, not opening order"
    );

    // Live rows are unaffected: answering a MIDDLE question removes it without reordering the
    // survivors (they keep OPENING order, which is what the action list must show).
    let (l1, task_l1) = park_action(&fixture, &host, &id, question(4)).await;
    let (l2, task_l2) = park_action(&fixture, &host, &id, question(5)).await;
    let (l3, task_l3) = park_action(&fixture, &host, &id, question(6)).await;

    answer_with_custom(store, &id, &l2, "middle").expect("the middle question answers");
    task_l2
        .await
        .expect("the host task ran")
        .expect("the middle question settled");

    assert_eq!(
        fixture
            .waiting_actions(&id)
            .iter()
            .map(|row| row.request.request_id.as_str())
            .collect::<Vec<_>>(),
        vec![l1.as_str(), l3.as_str()],
        "removing a settled middle row must not reorder the live questions"
    );

    let after = {
        let inner = store.lock();
        let state = inner.session(&id).expect("the session");
        state.completed_actions(4)
    };
    assert_eq!(
        after
            .iter()
            .map(|row| row.request.request_id.as_str())
            .collect::<Vec<_>>(),
        vec![q1.as_str(), q3.as_str(), q2.as_str(), l2.as_str()],
        "the newest settlement is appended at the end of the history"
    );

    for (request_id, task) in [(l1.as_str(), task_l1), (l3.as_str(), task_l3)] {
        answer_with_custom(store, &id, request_id, "done").expect("the question answers");
        task.await
            .expect("the host task ran")
            .expect("the question is answered");
    }
}

/// C1 at the pruning boundary: a question that OPENED first but SETTLED last must survive, and the
/// question that SETTLED first must be pruned even though it opened second. Opening-order history
/// treated the first-opened row as the oldest and dropped it immediately.
#[tokio::test]
async fn non_monotonic_settlement_keeps_the_newest_settlements() {
    let fixture = Fixture::with_scripts("action-settlement-boundary", Vec::new());
    let store = &fixture.store;
    let id = fixture.session(None).await;
    let host = Arc::new(StoreActionHost::new(
        store.inner_arc(),
        store.hub_arc(),
        &id,
        "turn-boundary",
        None,
        "instruct",
    ));
    let question = |ordinal: usize| {
        json!({
            "question": format!("Question {ordinal}?"),
            "recommended": "yes",
            "options": [
                {"id": "yes", "label": "Yes"},
                {"id": "no", "label": "No"},
            ],
        })
    };

    // Wave 1: six questions open; the FIRST stays parked, the other five settle in opening order.
    // The first-OPENED question therefore becomes the LAST SETTLEMENT of the whole test.
    let mut wave: Vec<(String, tokio::task::JoinHandle<Result<Value, String>>)> = Vec::new();
    for ordinal in 0..6 {
        wave.push(park_action(&fixture, &host, &id, question(ordinal)).await);
    }
    let mut wave = wave.into_iter();
    let (first_opened, first_task) = wave.next().expect("the parked first question");
    let (second_opened, second_task) = wave.next().expect("the parked second question");

    let mut settlement_order: Vec<String> = Vec::new();

    answer_with_custom(store, &id, &second_opened, "settled first")
        .expect("the answer is inside the cap");
    second_task
        .await
        .expect("the host task ran")
        .expect("the question is answered");
    settlement_order.push(second_opened.clone());

    for (request_id, task) in wave {
        answer_with_custom(store, &id, &request_id, "settled").expect("inside the cap");
        task.await
            .expect("the host task ran")
            .expect("the question is answered");
        settlement_order.push(request_id);
    }

    // Twelve waves of five: sixty more settlements, all LATER than the first five.
    for wave_index in 0..12 {
        let mut pool: Vec<(String, tokio::task::JoinHandle<Result<Value, String>>)> = Vec::new();
        for ordinal in 0..5 {
            pool.push(
                park_action(
                    &fixture,
                    &host,
                    &id,
                    question(100 + wave_index * 5 + ordinal),
                )
                .await,
            );
        }
        for (request_id, task) in pool {
            answer_with_custom(store, &id, &request_id, "settled").expect("inside the cap");
            task.await
                .expect("the host task ran")
                .expect("the question is answered");
            settlement_order.push(request_id);
        }
    }

    assert_eq!(settlement_order.len(), 65);
    assert_eq!(
        settlement_order[0], second_opened,
        "the second-opened question settled first, so it is the oldest settlement"
    );

    let (window, pruned) = {
        let inner = store.lock();
        let state = inner.session(&id).expect("the session");
        (state.completed_actions(64), state.pruned_actions)
    };
    assert_eq!(
        pruned, 1,
        "65 settlements exceed the 64-entry window by exactly one"
    );
    assert_eq!(window.len(), 64);
    assert_eq!(
        window[0].request.request_id, settlement_order[1],
        "the earliest settlement was pruned, and the window starts at the second"
    );
    assert_eq!(
        window[63].request.request_id,
        *settlement_order.last().expect("the newest settlement"),
        "the newest settlement is the last row"
    );
    assert!(
        !window
            .iter()
            .any(|row| row.request.request_id == second_opened),
        "the earliest settlement is gone"
    );

    // The first-OPENED question settles LAST: it must be the NEWEST row, not the oldest.
    answer_with_custom(store, &id, &first_opened, "settled last")
        .expect("the deferred answer is inside the cap");
    first_task
        .await
        .expect("the host task ran")
        .expect("the question is answered");

    let (window, pruned) = {
        let inner = store.lock();
        let state = inner.session(&id).expect("the session");
        (state.completed_actions(64), state.pruned_actions)
    };
    assert_eq!(
        window[63].request.request_id, first_opened,
        "the question that opened first but settled last is the newest entry"
    );
    assert_eq!(pruned, 2, "the next-earliest settlement was pruned");
    assert_eq!(window.len(), 64);
}

/// C2: an expiry is a SETTLEMENT, so it must be bounded and counted exactly like an answer. Without
/// the prune, a session whose questions only ever EXPIRE could exceed the 64-entry window while
/// `ActionList::truncated` stayed false and `completed_actions(64)` silently omitted rows.
#[tokio::test]
async fn expiring_sixty_five_questions_prunes_and_reports_truncated() {
    let fixture = Fixture::with_scripts("action-expiry-history", Vec::new());
    let store = &fixture.store;
    let id = fixture.session(None).await;
    let host = Arc::new(StoreActionHost::new(
        store.inner_arc(),
        store.hub_arc(),
        &id,
        "turn-expiry",
        None,
        "instruct",
    ));
    let question = |ordinal: usize| {
        json!({
            "question": format!("Question {ordinal}?"),
            "recommended": "yes",
            "options": [
                {"id": "yes", "label": "Yes"},
                {"id": "no", "label": "No"},
            ],
        })
    };

    // The live cap is ten, so the history is filled in waves: 6 x 10 + 5 = 65 expiries.
    let mut expired_ids: Vec<String> = Vec::new();
    for wave in 0..7 {
        let count = if wave == 6 { 5 } else { 10 };
        let mut tasks: Vec<(String, tokio::task::JoinHandle<Result<Value, String>>)> = Vec::new();
        for ordinal in 0..count {
            tasks.push(park_action(&fixture, &host, &id, question(wave * 10 + ordinal)).await);
        }

        let expired = {
            let mut inner = store.lock();
            let state = inner.session_mut(&id).expect("the session");
            state.expire_actions(
                typecrate_harness::store::session::ACTION_RUN_ENDED_MESSAGE,
                None,
            )
        };
        assert_eq!(expired.len(), count);
        for (_, task) in tasks {
            assert!(
                task.await.expect("the host task ran").is_err(),
                "an expired question rejects the parked promise"
            );
        }
        expired_ids.extend(expired);
    }

    assert_eq!(expired_ids.len(), 65);

    let (list, pruned) = {
        let inner = store.lock();
        let state = inner.session(&id).expect("the session");
        (
            store.list_actions(state, &query(&[("completed", "1")]), store.revision_of(&id)),
            state.pruned_actions,
        )
    };

    assert_eq!(list.total, 0, "no question is live");
    assert!(list.pending.is_empty());
    assert_eq!(
        pruned, 1,
        "the expiry path dropped one row and counted it, with no answer involved"
    );
    assert!(list.truncated, "the oldest expiry fell out of the window");
    assert_eq!(list.completed.len(), 64);
    assert_eq!(
        list.completed[0].request.request_id, expired_ids[1],
        "the window starts at the second-oldest EXPIRY"
    );
    assert_eq!(
        list.completed[63].request.request_id, expired_ids[64],
        "the newest expiry is retained"
    );

    // The counter describes the history, so a RESET clears it with the history it describes.
    store
        .reset_session(&id)
        .await
        .expect("the idle session resets");
    let (pruned, truncated) = {
        let inner = store.lock();
        let state = inner.session(&id).expect("the session");
        (
            state.pruned_actions,
            store
                .list_actions(state, &query(&[("completed", "1")]), store.revision_of(&id))
                .truncated,
        )
    };
    assert_eq!(pruned, 0, "a reset zeroes the dropped-history counter");
    assert!(!truncated);
}

/// D12: the live-question cap is SESSION-wide (`sessions.ts:3604`), so two turns/runs in one
/// session share one budget instead of getting ten slots each.
#[tokio::test]
async fn the_live_action_cap_is_session_wide_across_runs() {
    let fixture = Fixture::with_scripts("action-cap-session", Vec::new());
    let store = &fixture.store;
    let id = fixture.session(None).await;
    let first = Arc::new(StoreActionHost::new(
        store.inner_arc(),
        store.hub_arc(),
        &id,
        "turn-one",
        None,
        "instruct",
    ));
    let second = Arc::new(StoreActionHost::new(
        store.inner_arc(),
        store.hub_arc(),
        &id,
        "turn-two",
        None,
        "instruct",
    ));
    let question = |ordinal: usize| {
        json!({
            "question": format!("Question {ordinal}?"),
            "recommended": "yes",
            "options": [
                {"id": "yes", "label": "Yes"},
                {"id": "no", "label": "No"},
            ],
        })
    };

    let mut tasks = Vec::new();
    for ordinal in 0..5 {
        let host = Arc::clone(&first);
        let question = question(ordinal);
        tasks.push(tokio::spawn(async move { host.request(question).await }));
    }
    for ordinal in 5..10 {
        let host = Arc::clone(&second);
        let question = question(ordinal);
        tasks.push(tokio::spawn(async move { host.request(question).await }));
    }

    fixture
        .wait_until("ten session-wide questions to be parked", || {
            (fixture.waiting_actions(&id).len() == 10).then_some(())
        })
        .await;

    let rows = fixture.waiting_actions(&id);
    assert_eq!(
        rows.iter().filter(|row| row.turn_id == "turn-one").count(),
        5
    );
    assert_eq!(
        rows.iter().filter(|row| row.turn_id == "turn-two").count(),
        5
    );

    // The eleventh live question is refused whichever run asks it: the cap is the session's.
    // D3 wording (`sessions.ts:3621`): the host owner answers, the requester cannot answer its own
    // questions, and it retries after an answer lands.
    let refusal = second
        .request(question(10))
        .await
        .expect_err("the session has no free slot");
    assert_eq!(
        refusal,
        "This session already has 10 unanswered action requests. The host owner must answer at least one of them before another request can start; this requester cannot answer its own questions. Wait for an answer to land, then retry (optionally with fewer questions)."
    );
    assert!(!refusal.contains("answer one before asking another"));

    let expired = {
        let mut inner = store.lock();
        let state = inner.session_mut(&id).expect("the session");

        state.expire_actions(store::session::ACTION_RUN_ENDED_MESSAGE, None)
    };
    assert_eq!(expired.len(), 10);

    for task in tasks {
        assert!(
            task.await
                .expect("the run's task")
                .expect_err("an expiry is a failure")
                .contains("The run ended"),
            "each parked question expired with the run-ended sentence"
        );
    }
}

/// D15: the closed-reason classifier matches the stable message constants EXACTLY. The old
/// substring test misread "The wait extended past the deadline." as `ended` because
/// "extended" contains "ended".
#[test]
fn the_action_closed_reason_matches_the_stable_messages_exactly() {
    use typecrate_harness::store::actions::action_closed_reason;
    use typecrate_harness::store::session::{
        ACTION_CANCELLED_MESSAGE, ACTION_RUN_ENDED_MESSAGE, ACTION_SESSION_GONE_MESSAGE,
    };

    assert_eq!(action_closed_reason(ACTION_CANCELLED_MESSAGE), "cancelled");
    assert_eq!(action_closed_reason(ACTION_RUN_ENDED_MESSAGE), "ended");
    assert_eq!(
        action_closed_reason(ACTION_SESSION_GONE_MESSAGE),
        "expired",
        "a removed session is the contract's expired case, not `cancelled`/`ended`"
    );

    assert_eq!(
        action_closed_reason("The wait extended past the deadline."),
        "expired",
        "`extended` must not classify as `ended`"
    );
    assert_eq!(
        action_closed_reason("cancel"),
        "expired",
        "a loose phrase is not the cancellation constant"
    );
    assert_eq!(
        action_closed_reason("The run ended."),
        "expired",
        "only the exact stable constant maps to `ended`"
    );
}

/// D16: publishing `action.opened` OUTSIDE the store guard lets a listener re-enter the store.
///
/// Before the move, the publisher held `StoreInner`'s non-reentrant `std::sync::Mutex` while
/// `EventHub::fan_out` called the listener synchronously, so any listener that read the store
/// deadlocked the host request (and every other store caller) forever.
#[tokio::test]
async fn an_action_opened_listener_may_reenter_the_store() {
    let fixture = Fixture::with_scripts("action-listener-lock", Vec::new());
    let store = &fixture.store;
    let id = fixture.session(None).await;

    let entered = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&entered);
    let inner = store.inner_arc();
    let _subscription = store.hub().subscribe(Arc::new(
        move |event: &typecrate_harness::events::HubEvent| {
            if event.kind != "action.opened" {
                return;
            }

            // The regression: this lock is the listener's re-entry into the store. Holding the
            // publisher's guard here would deadlock this thread, so the frame would never finish
            // and the parked question would never be listed.
            let guard = inner
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            drop(guard);
            seen.fetch_add(1, Ordering::SeqCst);
        },
    ));

    let host = Arc::new(StoreActionHost::new(
        store.inner_arc(),
        store.hub_arc(),
        &id,
        "turn-listener",
        None,
        "instruct",
    ));
    let waiting = tokio::spawn(host.request(json!({
        "question": "Ship it?",
        "recommended": "yes",
        "options": [
            {"id": "yes", "label": "Yes"},
            {"id": "no", "label": "No"},
        ],
    })));

    let observed = tokio::time::timeout(Duration::from_secs(2), async {
        fixture
            .wait_until("the listener to re-enter the store", || {
                (entered.load(Ordering::SeqCst) == 1).then_some(())
            })
            .await;
    })
    .await;

    assert!(
        observed.is_ok(),
        "the action.opened listener deadlocked against the store guard"
    );

    let request_id = fixture
        .waiting_actions(&id)
        .first()
        .map(|row| row.request.request_id.clone())
        .expect("the question is listed after the frame");
    answer_with_custom(store, &id, &request_id, "ship it").expect("the question answers");
    waiting
        .await
        .expect("the host task ran")
        .expect("the question is answered");
}

/// C7: the `action.opened` revision is CAPTURED at bump time, so a frame whose publish is deferred
/// (D16 moved it outside the store guard) reports the number ITS mutation produced rather than a
/// later writer's. The frame ORDER is deliberately not asserted: the second publisher legitimately
/// fans out while the first is suspended inside the listener, which is the documented residual.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_action_opened_frame_reports_the_revision_its_own_bump_produced() {
    use std::sync::mpsc;

    let fixture = Fixture::with_scripts("action-revision-capture", Vec::new());
    let store = &fixture.store;
    let id = fixture.session(None).await;

    let frames: Arc<Mutex<Vec<(String, u64)>>> = Arc::new(Mutex::new(Vec::new()));
    let frames_cb = Arc::clone(&frames);

    // The FIRST `action.opened` frame parks inside the listener until the test releases it; the
    // second frames pass through. `entered` tells the test that the first publish is in flight.
    let (entered_tx, mut entered_rx) = tokio::sync::mpsc::unbounded_channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let release_slot: Arc<Mutex<Option<mpsc::Receiver<()>>>> =
        Arc::new(Mutex::new(Some(release_rx)));
    let first = Arc::new(AtomicBool::new(true));

    let _subscription = store.hub().subscribe(Arc::new(
        move |event: &typecrate_harness::events::HubEvent| {
            if event.kind != "action.opened" {
                return;
            }

            let request_id = event.payload["action"]["request"]["requestId"]
                .as_str()
                .unwrap_or_default()
                .to_owned();
            let revision = event.revisions.first().map_or(0, |record| record.revision);
            frames_cb
                .lock()
                .expect("the frame log")
                .push((request_id, revision));

            if first.swap(false, Ordering::SeqCst) {
                let _ = entered_tx.send(());
                let receiver = release_slot.lock().expect("the release slot").take();
                if let Some(receiver) = receiver {
                    // Bounded so a broken test cannot wedge the worker thread forever.
                    let _ = receiver.recv_timeout(Duration::from_secs(5));
                }
            }
        },
    ));

    let host = Arc::new(StoreActionHost::new(
        store.inner_arc(),
        store.hub_arc(),
        &id,
        "turn-revision",
        None,
        "instruct",
    ));
    let question = |ordinal: usize| {
        json!({
            "question": format!("Question {ordinal}?"),
            "recommended": "yes",
            "options": [
                {"id": "yes", "label": "Yes"},
                {"id": "no", "label": "No"},
            ],
        })
    };

    let first_task = {
        let host = Arc::clone(&host);
        let question = question(0);
        tokio::spawn(async move { host.request(question).await })
    };

    tokio::time::timeout(Duration::from_secs(5), entered_rx.recv())
        .await
        .expect("the first action.opened frame enters the listener")
        .expect("the listener channel stays open");

    // The second question parks and advances the session's `actions` counter to 2 while the first
    // frame is still suspended inside the listener. A publish that RE-READ the counter here would
    // report 2 on the first frame.
    let second_task = {
        let host = Arc::clone(&host);
        let question = question(1);
        tokio::spawn(async move { host.request(question).await })
    };
    fixture
        .wait_until("both questions to be listed", || {
            (fixture.waiting_actions(&id).len() == 2).then_some(())
        })
        .await;
    assert_eq!(
        store.hub().revision("actions", Some(&id)),
        2,
        "the second question bumped the counter while the first publish was suspended"
    );

    release_tx.send(()).expect("the first publish is released");

    let waiting: Vec<String> = fixture
        .waiting_actions(&id)
        .into_iter()
        .map(|row| row.request.request_id)
        .collect();
    for request_id in &waiting {
        answer_with_custom(store, &id, request_id, "ok").expect("the question answers");
    }
    first_task
        .await
        .expect("the host task ran")
        .expect("the first question is answered");
    second_task
        .await
        .expect("the host task ran")
        .expect("the second question is answered");

    let recorded = frames.lock().expect("the frame log").clone();
    assert_eq!(recorded.len(), 2, "one action.opened frame per question");
    assert_eq!(
        recorded[0].1, 1,
        "the deferred first frame reports the revision ITS bump produced, not the later 2"
    );
    assert_eq!(recorded[1].1, 2);
    assert_ne!(recorded[0].0, recorded[1].0);
}

// ---------------------------------------------------------------------------
// 10. The session toolbox
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_created_tool_is_listed_reported_and_removed_with_the_budget() {
    let fixture = Fixture::with_scripts("tools", Vec::new());
    let store = &fixture.store;
    let id = fixture.session(None).await;

    // The fixture's catalogue, which is the only tool surface this session can project.
    assert_eq!(
        fixture
            .runtime
            .entries
            .iter()
            .map(|entry| entry.name.as_str())
            .collect::<Vec<_>>(),
        vec!["probe", "gizmo"]
    );

    // The catalogue rows are the runtime's, projected with this session's facts. `declared` is the
    // CORE view; `enabled` is the call axis, and both of these searchable fixture rows are ENABLED
    // by the server's full-toolbox seed (`seed_discovered_tools`), which is why `origin` is
    // `discovered` rather than `catalogue`.
    let (rows, total) = {
        let inner = store.lock();
        let state = inner.session(&id).expect("the session");

        store.session_tool_rows(state, &Query::new(), 25, 0)
    };
    assert_eq!(total, 2);
    assert_eq!(
        rows.iter()
            .map(|row| (row.tool.name.clone(), row.origin, row.declared, row.enabled))
            .collect::<Vec<_>>(),
        vec![
            (
                "probe".to_owned(),
                SessionToolOrigin::Discovered,
                false,
                true
            ),
            (
                "gizmo".to_owned(),
                SessionToolOrigin::Discovered,
                false,
                true
            ),
        ]
    );
    assert_eq!(rows[0].session_id, id);
    assert!(
        !rows[0].source_available,
        "a catalogue entry has no installed source"
    );
    assert_eq!(rows[0].source_revision, None);
    assert_eq!(
        Store::tool_budget(store.lock().session(&id).expect("the session")),
        contract::ResourceBudget { used: 0, limit: 32 },
    );

    // Creation is a DECLARATION: this build registers the tool and cannot compile a body, so the
    // receipt is metadata only (`harness-api.ts:1128`).
    // A created tool's name has to carry the session-tool prefix, and the refusal names the grammar
    // it failed (`tools.rs validate_tool_name`).
    let rejected = {
        let mut inner = store.lock();
        let state = inner.session_mut(&id).expect("the session");

        Store::create_session_tool(
            state,
            store,
            &CreateSessionToolRequest {
                name: "counter".to_owned(),
                description: "Counts things.".to_owned(),
                tags: vec!["fixture".to_owned()],
                parameters: None,
                source: None,
                module_text: None,
                source_path: None,
                dependencies: None,
                visibility: None,
                replace: None,
            },
            None,
        )
        .unwrap_err()
    };
    assert_eq!(
        refused(rejected),
        (
            400,
            "A created tool name must start with \"tool\" and use letters and digits only, e.g. \"toolWordCount\". Got \"counter\".".to_owned(),
        )
    );

    let input = CreateSessionToolRequest {
        name: "toolCounter".to_owned(),
        description: "Counts things.".to_owned(),
        tags: vec!["fixture".to_owned()],
        parameters: Some(json!({"type": "object"})),
        source: Some("export const tool = 1;".to_owned()),
        module_text: Some("export const tool = 1;".to_owned()),
        source_path: None,
        dependencies: None,
        visibility: Some(typecrate_harness::contract::ToolVisibility::Searchable),
        replace: None,
    };

    let registration = {
        let mut inner = store.lock();
        let state = inner.session_mut(&id).expect("the session");

        Store::create_session_tool(state, store, &input, None).expect("the tool registers")
    };
    assert!(registration.created);
    assert!(!registration.replaced);
    assert_eq!(registration.name, "toolCounter");
    assert!(!registration.source_revision.is_empty());
    assert_eq!(registration.previous_revision, None);
    assert_eq!(
        registration.budget,
        contract::ResourceBudget { used: 1, limit: 32 }
    );
    commit_mutation(store, &id, &["tools"]);

    // The created tool joins the ledger, enabled and declared by this session alone.
    let (rows, total) = {
        let inner = store.lock();
        let state = inner.session(&id).expect("the session");

        store.session_tool_rows(state, &Query::new(), 25, 0)
    };
    assert_eq!(total, 3, "a created tool is appended to the catalogue rows");
    let created = rows.last().expect("the created row");
    assert_eq!(created.tool.name, "toolCounter");
    assert_eq!(created.origin, SessionToolOrigin::Created);
    // `declared` is the FROZEN definition's membership, so a tool this session created is enabled and
    // source-available but still NOT declared - the ledger row is the only place it appears
    // (`api-reads.ts:830-860`). Worth a look in T4: a UI that gates an affordance on `declared` would
    // hide a session's own tools.
    assert!(!created.declared);
    assert!(created.enabled, "a created tool is enabled immediately");
    assert!(created.source_available);
    assert_eq!(
        created.source_revision.as_deref(),
        Some(registration.source_revision.as_str())
    );
    assert!(
        store
            .tools_for(store.lock().session(&id).expect("the session"))
            .contains(&"toolCounter".to_owned())
    );

    // T13: the ledger seam `toolList`/`toolManage` read is populated by `tool_ctx`, with the same
    // revision the toolbox reports. A GLOBAL manual call (`api::tools`) carries `None` instead,
    // because it has no session registry to reach.
    let ledger = {
        let inner = store.lock();
        let state = inner.session(&id).expect("the session");

        store
            .tool_ctx(
                state,
                "toolManage",
                json!({ "operation": "source", "name": "toolCounter" }),
                "call-ledger",
            )
            .ledger
            .expect("a session call carries the created-tool ledger")
    };
    let ledger_rows = ledger.created_tools();

    assert_eq!(ledger_rows.len(), 1);
    assert_eq!(ledger_rows[0].name, "toolCounter");
    assert_eq!(ledger_rows[0].description, "Counts things.");
    assert_eq!(ledger_rows[0].tags, vec!["fixture".to_owned()]);
    assert_eq!(ledger_rows[0].source_revision, registration.source_revision);
    assert_eq!(
        ledger_rows[0].module_text.as_deref(),
        Some("export const tool = 1;")
    );
    assert!(ledger_rows[0].enabled);

    // The source route answers with the installed revision and the text, and nothing else.
    let source = {
        let inner = store.lock();
        let state = inner.session(&id).expect("the session");

        store
            .session_tool_source(state, "toolCounter")
            .expect("the source is installed")
    };
    assert_eq!(source.session_id, id);
    assert_eq!(source.name, "toolCounter");
    assert_eq!(source.revision, registration.source_revision);
    assert_eq!(
        source.module_text.as_deref(),
        Some("export const tool = 1;")
    );
    assert_eq!(source.source.as_deref(), Some("export const tool = 1;"));

    // An update REPLACES the fields it names and stamps a new revision, keeping the previous one.
    let updated = {
        let mut inner = store.lock();
        let state = inner.session_mut(&id).expect("the session");

        Store::update_session_tool(
            state,
            store,
            "toolCounter",
            &UpdateSessionToolRequest {
                description: Some("Counts things, loudly.".to_owned()),
                // A SOURCE change is what mints a new revision: a metadata-only edit keeps the
                // installed stamp, because the revision identifies the source (`tools.rs:518-533`).
                module_text: Some("export const tool = 2;".to_owned()),
                enabled: Some(false),
                ..Default::default()
            },
        )
        .expect("the tool updates")
    };
    assert!(!updated.created);
    // A update that supplies new source installs a NEW revision, and the receipt says so
    // (`harness-api.ts:1128`: `replaced` is "a new source revision went in", not "the name is new").
    assert!(updated.replaced);
    assert_eq!(
        updated.previous_revision.as_deref(),
        Some(registration.source_revision.as_str())
    );
    assert_ne!(updated.source_revision, registration.source_revision);
    commit_mutation(store, &id, &["tools"]);

    let (in_tools, row_enabled, description) = {
        let inner = store.lock();
        let state = inner.session(&id).expect("the session");
        let detail = store
            .session_tool_detail(state, "toolCounter")
            .expect("the tool is still listed");

        (
            store.tools_for(state).contains(&"toolCounter".to_owned()),
            detail.summary.enabled,
            detail.summary.tool.description.clone(),
        )
    };
    assert!(!in_tools, "a disabled tool is off the model's list");
    assert!(!row_enabled);
    assert_eq!(description, "Counts things, loudly.");

    // Removing a created tool ends it: nothing is restored, because it was never inherited.
    let deleted = {
        let mut inner = store.lock();
        let state = inner.session_mut(&id).expect("the session");

        Store::delete_session_tool(state, store, "toolCounter").expect("the tool is removed")
    };
    assert_eq!(
        deleted,
        DeleteSessionToolResult {
            deleted: true,
            tool_id: "toolCounter".to_owned(),
            session_id: id.clone(),
            removed_created: true,
            restored_inherited: false,
        }
    );
    commit_mutation(store, &id, &["tools"]);

    let (rows, total) = {
        let inner = store.lock();
        let state = inner.session(&id).expect("the session");

        store.session_tool_rows(state, &Query::new(), 25, 0)
    };
    assert_eq!(total, 2);
    assert!(!rows.iter().any(|row| row.tool.name == "toolCounter"));
    assert_eq!(
        Store::tool_budget(store.lock().session(&id).expect("the session")),
        contract::ResourceBudget { used: 0, limit: 32 },
        "the budget is a live count, not a high-water"
    );

    // A tool the session does not have is a 404 that names it, on both reads.
    let (detail_status, source_status) = {
        let inner = store.lock();
        let state = inner.session(&id).expect("the session");

        (
            store
                .session_tool_detail(state, "missing")
                .unwrap_err()
                .status,
            store
                .session_tool_source(state, "missing")
                .unwrap_err()
                .status,
        )
    };
    assert_eq!(detail_status, 404);
    assert_eq!(source_status, 404);

    // `protected` is the LIVE registration's `visibility: "core"` (`api-reads.ts:1347`), never the
    // frozen definition's membership: these two fixture rows are searchable, so neither is
    // protected, and the execution-scope list is a DIFFERENT predicate (`CORE_TOOL_NAMES`) that the
    // scheduler pair alone answers.
    assert!(store::read::is_protected_tool_name("toolRequest"));
    assert!(store::read::is_protected_tool_name("tasks"));
    assert!(!store::read::is_protected_tool_name("probe"));
    let (protected, protected_names) = {
        let inner = store.lock();
        let state = inner.session(&id).expect("the session");

        (
            is_protected_row(store, state, "probe"),
            store::tools::protected_names(store, state),
        )
    };
    assert!(!protected, "a searchable fixture row is switchable");
    assert_eq!(protected_names, Vec::<String>::new());
    // Removing a name no registry holds is the store's unknown-name 404, not a protected 409: this
    // mock catalogue has no core rows at all.
    let error = {
        let mut inner = store.lock();
        let state = inner.session_mut(&id).expect("the session");

        Store::delete_session_tool(state, store, "toolRequest").unwrap_err()
    };
    assert_eq!(refused(error).0, 404);
}

/// A row's `protected` figure, read from the same toolbox projection a client sees.
fn is_protected_row(store: &Store, state: &store::SessionState, name: &str) -> bool {
    let (rows, _) = store.session_tool_rows(state, &Query::new(), u64::MAX, 0);

    rows.into_iter()
        .find(|row| row.tool.name == name)
        .map(|row| row.r#protected)
        .unwrap_or(false)
}

// ---------------------------------------------------------------------------
// 11. Conversations and the stream identity checks
// ---------------------------------------------------------------------------

#[tokio::test]
async fn conversations_open_read_page_stop_and_cascade_their_descendants() {
    let fixture = Fixture::with_scripts("threads", Vec::new());
    let store = &fixture.store;
    let id = fixture.session(None).await;

    // An agent outside the frozen roster cannot own a conversation (`sessions.ts:2255-2262`).
    assert_eq!(
        refused(
            store
                .create_thread(&id, &json!({"agent": "nobody"}))
                .await
                .unwrap_err()
        ),
        (
            404,
            format!("Agent \"nobody\" is not a member of session \"{id}\"."),
        )
    );

    // A caller-supplied label is honored, and it RESERVES its ordinal so a later mint cannot collide
    // with it (`labels.rs:177-186`).
    let (payload, _revision) = store
        .create_thread(&id, &json!({"agent": "research", "label": "RH9"}))
        .await
        .expect("a roster member opens a conversation");
    let parent = serde_json::from_value::<ThreadSummary>(payload["thread"].clone())
        .expect("the create answer carries a roster row");
    assert_eq!(parent.agent, "research");
    assert_eq!(parent.origin, ThreadOrigin::Agent);
    assert_eq!(parent.status, ThreadLifecycle::Idle);
    assert_eq!(parent.sequence, 1);
    assert_eq!(parent.label.as_deref(), Some("RH9"));
    assert_eq!(parent.owner_thread_id, None);
    assert_eq!(parent.transcript_state, TranscriptState::Ok);
    assert_eq!(parent.message_count, 0);
    assert!(!parent.has_transcript);
    assert_eq!(parent.chars, None, "an empty transcript states no size");
    assert_eq!(parent.preview, None);
    assert_eq!(parent.transcript_error, None);

    // A child conversation names its owner, which is what the reference graph and the stop cascade
    // join on. Its minted label continues the RESERVED sequence.
    let (payload, _) = store
        .create_thread(
            &id,
            &json!({"agent": "research", "owner_thread_id": parent.id}),
        )
        .await
        .expect("a child opens");
    let child = serde_json::from_value::<ThreadSummary>(payload["thread"].clone())
        .expect("a thread answer carries a roster row");
    assert_eq!(child.sequence, 2);
    assert_eq!(child.owner_thread_id.as_deref(), Some(parent.id.as_str()));
    assert_eq!(child.label.as_deref(), Some("RH10"));

    // The full resource adds the invocation roster and the reference graph - still no messages.
    let resource = serde_json::from_value::<ThreadResponse>(
        store
            .get_thread(&id, &parent.id)
            .await
            .expect("the conversation is readable"),
    )
    .expect("a thread answer is a thread resource")
    .thread;
    assert_eq!(resource.session_id, id);
    assert_eq!(resource.thread.id, parent.id);
    assert_eq!(resource.invocation_ids, Vec::<String>::new());
    assert!(!resource.invocation_ids_truncated);
    assert_eq!(resource.invocation_id, None);
    assert_eq!(resource.origin_turn_id, None);
    assert_eq!(resource.references, None);
    assert_eq!(resource.connected_thread_ids, None);
    assert_eq!(
        resource.transcript_revision, 0,
        "never written is revision 0"
    );

    // The roster is in creation order (`api.ts:2440-2462`).
    let roster = serde_json::from_value::<contract::ThreadSummaryPage>(
        store
            .list_threads(&id, &Query::new())
            .await
            .expect("the roster is readable"),
    )
    .expect("a threads answer is a page");
    assert_eq!(roster.items.len(), 2);
    assert_eq!(roster.items[0].id, parent.id);
    assert_eq!(roster.items[1].id, child.id);
    assert_eq!(roster.meta.next_cursor, None);

    // A stop is a STATE, not a deletion: an idle conversation answers `cancelled: false` and is still
    // marked stopped (`sessions.ts:7612-7613`).
    let stopped = serde_json::from_value::<CancelThreadResult>(
        store
            .cancel_thread(&id, &child.id)
            .await
            .expect("a stop is an answer"),
    )
    .expect("a stop answer");
    assert!(!stopped.cancelled);
    assert_eq!(stopped.thread_id, child.id);
    assert_eq!(stopped.session_id, id);
    assert_eq!(stopped.status, ThreadLifecycle::Stopped);
    assert_eq!(stopped.dropped_queued_tasks, 0);
    assert_eq!(fixture.thread_status(&id, &child.id), "stopped");

    // Deleting the parent takes its descendants with it, and says what went with the conversation
    // (`harness-api.ts:1447`).
    let deleted = store
        .delete_thread(&id, &parent.id)
        .await
        .expect("the parent is removed");
    assert_eq!(deleted["deleted"], json!(true));
    assert_eq!(deleted["threadId"], json!(parent.id));
    assert_eq!(deleted["sessionId"], json!(id));
    assert_eq!(deleted["droppedQueued"], json!(0));

    for retired in [&parent.id, &child.id] {
        // Soft delete retains the identified row and transcript; only the canonical roster hides it.
        let retained = store
            .get_thread(&id, retired)
            .await
            .expect("the retired row remains readable by id");
        assert_eq!(retained["thread"]["inactive"], json!(true));
        assert!(retained["thread"]["inactive_at"].is_u64());
    }
    {
        let inner = store.lock();
        let state = inner.session(&id).expect("the session survives");
        for retired in [&parent.id, &child.id] {
            assert!(state.threads.contains_key(retired));
            assert!(!state.thread_order.contains(retired));
            assert!(!state.thread_labels.contains_key(retired));
        }
    }
    assert_eq!(
        refused(store.delete_thread(&id, &parent.id).await.unwrap_err()),
        (404, format!("Unknown thread \"{}\".", parent.id))
    );
    let roster = serde_json::from_value::<contract::ThreadSummaryPage>(
        store
            .list_threads(&id, &Query::new())
            .await
            .expect("the roster is readable"),
    )
    .expect("a threads answer is a page");
    assert!(roster.items.is_empty());
}

#[tokio::test]
async fn rest_delete_retires_an_orphan_when_only_its_descendant_has_turns() {
    let fixture = Fixture::with_scripts(
        "orphan-descendant-turn",
        vec![Script::Ok(Answer::new("child answer", 1, 1))],
    );
    let id = fixture.session(None).await;
    let parent = fixture
        .thread(&id, &json!({"agent": "instruct", "origin": "host"}))
        .await;
    let child = fixture
        .thread(
            &id,
            &json!({
                "agent": "instruct",
                "origin": "host",
                "owner_thread_id": parent
            }),
        )
        .await;
    let submitted = fixture
        .task(&id, "child work", Some(&child))
        .await
        .expect("the child turn is accepted");
    fixture
        .wait_turn(&id, &submitted.turn_id, SessionTurnStatus::Done)
        .await;

    // Simulate the old hard detach: the parent row is gone, but its child and the child's turn
    // remain. The parent itself has no turn, so a row-only orphan guard would miss this family.
    {
        let mut inner = fixture.store.lock();
        let state = inner.session_mut(&id).expect("the session exists");
        assert!(state.detach_thread(&parent).is_empty());
        assert!(state.threads.contains_key(&child));
    }

    let deleted = fixture
        .store
        .delete_thread(&id, &parent)
        .await
        .expect("the row-less parent retires its descendant family");
    assert_eq!(deleted["removedDescendants"], json!(1));
    assert_eq!(deleted["removedTurns"], json!(1));
    assert_eq!(deleted["droppedQueued"], json!(0));

    let inner = fixture.store.lock();
    let state = inner.session(&id).expect("the session exists");
    assert!(!state.threads.contains_key(&parent));
    assert_eq!(
        state.threads.get(&child).expect("the child row").inactive,
        Some(true)
    );
    assert!(!state.thread_order.contains(&child));
    assert_eq!(
        state.record.extra.get("inactiveThreads"),
        Some(&json!([parent.clone(), child.clone()])),
        "the row-less parent and its retained child are both durable tombstones"
    );
    assert_eq!(
        state
            .turn(&submitted.turn_id)
            .expect("the turn survives")
            .record
            .status,
        "done"
    );
}

#[tokio::test]
async fn reset_clears_the_retired_thread_ledger_before_ids_are_reused() {
    let fixture = Fixture::with_scripts("reset-retired-ledger", Vec::new());
    let id = fixture.session(None).await;
    let retired = fixture
        .thread(&id, &json!({"agent": "instruct", "origin": "host"}))
        .await;
    fixture
        .store
        .delete_thread(&id, &retired)
        .await
        .expect("the old conversation is retired");
    fixture
        .store
        .reset_session(&id)
        .await
        .expect("the idle session resets");

    let after_reset = fixture.resource(&id).await;
    assert_eq!(after_reset.inactive_thread_ids, None);
    let fresh = fixture
        .thread(&id, &json!({"agent": "instruct", "origin": "host"}))
        .await;
    assert_eq!(fresh, "thread-1");
    let after_fresh = fixture.resource(&id).await;
    assert_eq!(after_fresh.inactive_thread_ids, None);
}

#[tokio::test]
async fn the_stream_identity_check_answers_for_sessions_threads_and_turns() {
    let fixture = Fixture::with_scripts("stream-exists", vec![Script::Ok(Answer::new("a", 1, 1))]);
    let store = &fixture.store;
    let id = fixture.session(None).await;
    let thread = fixture
        .thread(&id, &json!({"agent": "instruct", "origin": "host"}))
        .await;
    let receipt = fixture
        .task(&id, "work", Some(&thread))
        .await
        .expect("submit");
    fixture
        .wait_turn(&id, &receipt.turn_id, SessionTurnStatus::Done)
        .await;

    // A subscription is validated against the live maps, never by materializing a session
    // (`ports.rs:174-177`, `stream/mount.ts:410-430`).
    let exists: &dyn typecrate_harness::ports::StreamExists = store;

    assert!(exists.has_session(&id));
    assert!(!exists.has_session("nope"));
    assert!(exists.has_thread(&id, &thread));
    assert!(!exists.has_thread(&id, "thread-nope"));
    assert!(!exists.has_thread("nope", &thread));
    assert!(exists.has_turn(&id, &receipt.turn_id));
    assert!(!exists.has_turn(&id, "turn-nope"));
    assert!(!exists.has_turn("nope", &receipt.turn_id));

    // A disposed session answers `false`, which is what makes the stream drop the subscription
    // instead of spinning on it.
    store
        .delete_session(&id)
        .await
        .expect("the session is disposed");
    assert!(!exists.has_session(&id));
    assert!(!exists.has_thread(&id, &thread));
    assert!(!exists.has_turn(&id, &receipt.turn_id));
}

#[tokio::test]
async fn thread_roster_frames_follow_create_claim_pause_settlement_resume_and_stop() {
    let (release_tx, release_rx) = mpsc::channel(1);
    let fixture = Fixture::with_scripts(
        "thread-status-frames",
        vec![Script::Park {
            release: release_rx,
            answer: Answer::new("finished", 1, 1),
        }],
    );
    let id = fixture.session(None).await;
    let frames: Arc<Mutex<Vec<typecrate_harness::events::HubEvent>>> =
        Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&frames);
    let _subscription = fixture.store.hub().subscribe(Arc::new(
        move |event: &typecrate_harness::events::HubEvent| {
            if event.kind == "thread.upsert" {
                sink.lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .push(event.clone());
            }
        },
    ));

    let submitted = fixture
        .task(&id, "open a conversation", None)
        .await
        .expect("the unfocused submit opens a host thread");
    let thread = submitted.thread_id.clone();
    fixture.wait_running(&id, &submitted.turn_id).await;

    fixture
        .store
        .pause_thread(&id, &thread, "")
        .expect("the active run can be parked");
    let steered = fixture
        .task(&id, "steer while parked", Some(&thread))
        .await
        .expect("a paused lane still has a live steering boundary");
    assert_eq!(steered.steered, Some(true));

    release_tx.send(()).await.expect("release the parked run");
    fixture
        .wait_turn(&id, &submitted.turn_id, SessionTurnStatus::Done)
        .await;
    fixture
        .wait_until("the paused settlement roster frame", || {
            let frames = frames.lock().unwrap_or_else(|error| error.into_inner());
            let statuses = frames
                .iter()
                .filter(|event| event.thread_id.as_deref() == Some(thread.as_str()))
                .map(|event| {
                    event.payload["thread"]["status"]
                        .as_str()
                        .expect("a full roster row status")
                })
                .collect::<Vec<_>>();
            (statuses == vec!["idle", "running", "paused", "paused"]).then_some(())
        })
        .await;

    assert!(
        fixture
            .store
            .resume_thread(&id, &thread, None)
            .expect("the ownerless park can be lifted"),
        "the park existed"
    );
    fixture
        .store
        .cancel_thread(&id, &thread)
        .await
        .expect("an idle conversation can be stopped");

    let events = frames.lock().unwrap_or_else(|error| error.into_inner());
    let statuses = events
        .iter()
        .filter(|event| event.thread_id.as_deref() == Some(thread.as_str()))
        .map(|event| {
            event.payload["thread"]["status"]
                .as_str()
                .expect("a full roster row status")
                .to_owned()
        })
        .collect::<Vec<_>>();
    assert_eq!(
        statuses,
        vec!["idle", "running", "paused", "paused", "idle", "stopped"],
        "creation, claim, park, settlement, resume and stop each publish the accurate row"
    );

    let thread_key = typecrate_harness::store::thread_key(&id, &thread);
    for event in events
        .iter()
        .filter(|event| event.thread_id.as_deref() == Some(thread.as_str()))
    {
        let payload = event.payload.as_object().expect("a thread payload object");
        assert_eq!(payload.len(), 1, "the stream payload has no extra members");
        assert!(
            payload.contains_key("thread"),
            "the payload carries the full row"
        );
        assert!(
            event.revisions.iter().any(|revision| {
                revision.resource == "thread"
                    && revision.id.as_deref() == Some(thread_key.as_str())
                    && revision.revision > 0
            }),
            "the conversation counter is bumped before the roster frame"
        );
    }
}

#[tokio::test]
async fn an_unfocused_submit_opens_its_own_host_conversation() {
    let fixture = Fixture::with_scripts(
        "host",
        vec![
            Script::Ok(Answer::new("a", 1, 1)),
            Script::Ok(Answer::new("b", 1, 1)),
        ],
    );
    let store = &fixture.store;
    let id = fixture.session(None).await;

    let first = fixture.task(&id, "one", None).await.expect("first");
    fixture
        .wait_turn(&id, &first.turn_id, SessionTurnStatus::Done)
        .await;
    let second = fixture.task(&id, "two", None).await.expect("second");
    fixture
        .wait_turn(&id, &second.turn_id, SessionTurnStatus::Done)
        .await;

    // Two unfocused submits are two conversations, each with its own ordinal and its own lane, so
    // neither submit can see the other's history (`sessions.ts:5905-5915`).
    assert_ne!(first.thread_id, second.thread_id);
    assert!(first.thread_id.starts_with("thread-"));
    assert!(second.thread_id.starts_with("thread-"));

    let roster = serde_json::from_value::<contract::ThreadSummaryPage>(
        store
            .list_threads(&id, &Query::new())
            .await
            .expect("the roster is readable"),
    )
    .expect("a threads answer is a page");
    assert_eq!(roster.items.len(), 2);
    assert_eq!(roster.items[0].id, first.thread_id);
    assert_eq!(roster.items[0].agent, "instruct");
    assert_eq!(roster.items[0].origin, ThreadOrigin::Host);
    assert_eq!(roster.items[0].owner_thread_id, None);
    assert_eq!(roster.items[0].sequence, 1);
    // The display label is bound at CREATION and minted per AGENT CODE: two conversations of one
    // agent get consecutive ordinals (`sessions.ts:5917-5921`, `labels.rs:165-171`).
    assert_eq!(roster.items[0].label.as_deref(), Some("IT1"));
    assert_eq!(roster.items[1].label.as_deref(), Some("IT2"));

    // Each conversation holds only its own transcript, which is the point of the lane.
    let content_of = |thread_id: &str| {
        fixture
            .transcript(&id, thread_id)
            .iter()
            .map(|entry| match entry {
                HarnessMessage::User { content, .. }
                | HarnessMessage::Assistant { content, .. } => content.clone(),
                other => panic!("unexpected entry {other:?}"),
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(content_of(&first.thread_id), vec!["one", "a"]);
    assert_eq!(content_of(&second.thread_id), vec!["two", "b"]);
    assert_eq!(fixture.resource(&id).await.session.thread_count, 2);
}

// ---------------------------------------------------------------------------
// T7a - the live host view, the session's own endpoint, stop-all, and steering
// that outlives a failed run
// ---------------------------------------------------------------------------

/// The LIVE `display.ops` channel and the display snapshot carry the SAME section ids.
///
/// The fold has no turn record (`ProjectorFactory::create()` takes none), so it mints `s{ordinal}` and
/// stamps `turnId: ""` on every op (`projector.rs:418-434`), while the wire identity is
/// `${turnId}:${ordinal}` (`turn-projector.ts:698`). Before T7a only the REST read re-stamped
/// (`store/read.rs`'s display merge), so a listener that applied the ops it streamed and then read the
/// snapshot had two different id spaces for one turn. Both readers now run through
/// `projector::stamp_display_ops` / `projector::section_wire_id`, which this test pins against the REAL
/// projector with a scripted run.
#[tokio::test]
async fn the_live_display_ops_carry_the_snapshot_section_ids() {
    let factory: Arc<dyn ProjectorFactory> =
        typecrate_harness::projector::TurnProjectorFactory::new();
    let fixture = Fixture::with_fold(
        "display-identity",
        vec![Script::Ok(Answer::new("the answer", 3, 2))],
        factory,
    );
    let id = fixture.session(None).await;

    // Every `display.ops` frame the recorder publishes, exactly as a stream listener sees them.
    let frames: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&frames);
    let _subscription = fixture.store.hub().subscribe(Arc::new(
        move |event: &typecrate_harness::events::HubEvent| {
            if event.kind == "display.ops" {
                sink.lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .push(json!({
                        "turn_id": event.turn_id,
                        "session_id": event.session_id,
                        "ops": event.ops,
                    }));
            }
        },
    ));

    let receipt = fixture
        .task(&id, "say something", None)
        .await
        .expect("the submit is accepted");

    fixture
        .wait_until("the turn to answer", || {
            (fixture.turn_status(&id, &receipt.turn_id) == SessionTurnStatus::Done).then_some(())
        })
        .await;

    // The snapshot the display read builds (`GET /turns/:id/display` reads exactly this fold).
    let display = {
        let inner = fixture.store.lock();

        inner
            .session(&id)
            .expect("the session")
            .turn(&receipt.turn_id)
            .expect("the turn")
            .display()
    };
    let snapshot_ids: Vec<String> = display["sections"]
        .as_array()
        .expect("a display document carries sections")
        .iter()
        .map(|section| section["id"].as_str().expect("a section id").to_owned())
        .collect();

    assert!(
        !snapshot_ids.is_empty(),
        "a streamed answer mints at least the root flow: {display}"
    );
    assert!(
        snapshot_ids
            .iter()
            .all(|section| section.starts_with(&format!("{}:", receipt.turn_id))),
        "every snapshot id is `{}`-prefixed, got {snapshot_ids:?}",
        receipt.turn_id
    );

    let seen = frames
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();

    assert!(!seen.is_empty(), "a running turn publishes `display.ops`");

    let mut live_ids: Vec<String> = Vec::new();

    for frame in &seen {
        assert_eq!(frame["session_id"], json!(id));
        assert_eq!(frame["turn_id"], json!(receipt.turn_id));

        for op in frame["ops"].as_array().expect("ops are an array") {
            // No live op still carries the seam's empty turn id, at the top level or inside an
            // embedded section / step payload.
            assert!(
                !op.to_string().contains("\"turnId\":\"\""),
                "a live op must state the turn it belongs to, got {op}"
            );

            for key in ["sectionId", "parentSectionId"] {
                if let Some(section) = op.get(key).and_then(Value::as_str) {
                    // The turn-level `usage` frame addresses the whole turn, not a section
                    // (`projector.rs:1152`, `sectionId: "turn"`), and that sentinel is not an id the
                    // snapshot mints - it must survive the stamp unchanged.
                    if section == "turn" {
                        continue;
                    }

                    assert!(
                        section.starts_with(&format!("{}:", receipt.turn_id)),
                        "the live `{key}` `{section}` is stamped with the turn id, got {op}"
                    );

                    if !live_ids.contains(&section.to_owned()) {
                        live_ids.push(section.to_owned());
                    }
                }
            }

            // A `section:open` carries the whole section payload, whose `id` is the same identity.
            if let Some(section) = op.pointer("/section/id").and_then(Value::as_str) {
                assert!(
                    section.starts_with(&format!("{}:", receipt.turn_id)),
                    "an opened section announces its wire id, got {op}"
                );

                if !live_ids.contains(&section.to_owned()) {
                    live_ids.push(section.to_owned());
                }
            }
        }
    }

    live_ids.sort();
    let mut expected = snapshot_ids.clone();

    expected.sort();

    assert_eq!(
        live_ids, expected,
        "the ids a listener applied from the stream are the ids the snapshot prints"
    );
}

/// `SessionResource.endpoint` is `providerDefaultsOf(record.settings)` (`api-reads.ts:225`): the
/// SESSION's merged pair plus the presence of the credential THAT session holds. The deployment's own
/// defaults are `/config`'s document. The three cases below are the whole credential rule as it reads
/// on this member: same origin inherits the deployment key, a foreign origin never does, and a key the
/// client supplied is the session's own (and never reaches the document).
#[tokio::test]
async fn the_session_endpoint_is_the_sessions_own_provider_view() {
    let fixture = Fixture::with_scripts("endpoint-view", vec![Script::Ok(Answer::new("x", 1, 1))]);
    let store = fixture.store.clone();

    // A keyed deployment, pushed the way `PATCH /config` pushes it.
    store.set_host_view(
        store.registry(),
        store.agents(),
        typecrate_harness::config::ServerConfig {
            api_key: "deployment-key".to_owned(),
            ..typecrate_harness::config::ServerConfig::default()
        },
    );

    let deployment = typecrate_harness::config::ServerConfig::default();

    // (a) No session settings at all: the merged pair IS the deployment's, and so is its key.
    let inherited = resource_of(
        &store
            .create_session(&CreateSessionRequest {
                harness: "instruct".to_owned(),
                title: None,
                settings: None,
            })
            .await
            .expect("a session on the deployment endpoint"),
    );

    assert_eq!(
        inherited.endpoint,
        contract::ProviderDefaults {
            base_url: deployment.base_url.clone(),
            model: deployment.model.clone(),
            has_api_key: true,
        },
        "a session on the configured origin runs with the deployment credential"
    );

    // (b) The regression: a session pointed at a FOREIGN origin, given no key. The scoped-credential
    // rule refuses to move the operator's secret, so `has_api_key` is false - and the block states the
    // session's own base URL and model, not the deployment's.
    let foreign = resource_of(
        &store
            .create_session(&CreateSessionRequest {
                harness: "instruct".to_owned(),
                title: None,
                settings: Some(contract::RunnerSettingsInput {
                    base_url: Some("http://elsewhere.example/v1".to_owned()),
                    api_key: None,
                    model: Some("other/model".to_owned()),
                }),
            })
            .await
            .expect("a session on its own endpoint"),
    );

    assert_eq!(
        foreign.endpoint,
        contract::ProviderDefaults {
            base_url: "http://elsewhere.example/v1".to_owned(),
            model: "other/model".to_owned(),
            has_api_key: false,
        },
        "a keyed deployment never makes a foreign session look authenticated"
    );
    assert_eq!(
        foreign.session.model, "other/model",
        "and the session reports the model it actually runs"
    );

    // (c) A key the client supplied for its own origin: present on the resource, absent from the disk.
    let keyed = resource_of(
        &store
            .create_session(&CreateSessionRequest {
                harness: "instruct".to_owned(),
                title: None,
                settings: Some(contract::RunnerSettingsInput {
                    base_url: Some("http://elsewhere.example/v1".to_owned()),
                    api_key: Some("session-key".to_owned()),
                    model: None,
                }),
            })
            .await
            .expect("a session with its own credential"),
    );

    assert_eq!(
        keyed.endpoint,
        contract::ProviderDefaults {
            base_url: "http://elsewhere.example/v1".to_owned(),
            model: deployment.model.clone(),
            has_api_key: true,
        },
        "the session's own key is what the presence flag states"
    );

    let document = durable_text(&fixture.directory);

    assert!(
        !document.contains("session-key") && !document.contains("deployment-key"),
        "neither credential ever enters the durable document"
    );
}

/// A cancel-all on a session with no live run and no backlog still reports `cancelled: true` when it
/// stopped a host conversation: `sessions.ts:7765-7788` counts the threads `stopThread` actually
/// transitioned (`if (stopped > 0) cancelled = true`), and a second stop of the same conversation is
/// the no-op TS answers `false` for.
#[tokio::test]
async fn cancel_all_reports_a_stop_of_host_threads_on_an_idle_session() {
    let fixture = Fixture::with_scripts("cancel-all-idle", Vec::new());
    let id = fixture.session(None).await;
    let thread = fixture
        .thread(&id, &json!({"agent": "instruct", "origin": "host"}))
        .await;

    assert_eq!(fixture.session_status(&id), "idle");

    let stopped = serde_json::from_value::<CancelSessionResult>(
        fixture
            .store
            .cancel_session(&id, true)
            .await
            .expect("a cancel-all on an idle session succeeds"),
    )
    .expect("a cancel answer is the contract's result");

    assert!(
        stopped.cancelled,
        "stopping a live host conversation IS a cancellation"
    );
    assert_eq!(stopped.dropped_queued_tasks, 0);
    assert_eq!(
        stopped.active_turn_id, None,
        "no turn was running or recorded"
    );
    assert_eq!(
        fixture.thread_status(&id, &thread),
        "stopped",
        "and the conversation is marked stopped, exactly as `stopThread` leaves it"
    );

    // Every host thread is stopped, so the next stop-all has nothing left to do.
    let again = serde_json::from_value::<CancelSessionResult>(
        fixture
            .store
            .cancel_session(&id, true)
            .await
            .expect("the second cancel-all succeeds"),
    )
    .expect("a cancel answer is the contract's result");

    assert!(
        !again.cancelled,
        "an already-stopped conversation is the no-op `cancelled: false` (`api.ts:2341`)"
    );
}

/// `api-reads.ts:226` states `runtime_execution` as `context.runtime.threadExecution`, i.e. the
/// DEPLOYMENT's live configuration - not a constant. The store's host view is what carries it, so a
/// `HARNESS_THREAD_EXECUTION=worker` deployment (or a host that changes its mind) is visible on the
/// next session read.
#[tokio::test]
async fn the_session_resource_reports_the_live_thread_execution() {
    let fixture = Fixture::with_scripts("thread-execution", Vec::new());
    let store = fixture.store.clone();
    let id = fixture.session(None).await;

    assert_eq!(
        fixture.resource(&id).await.runtime_execution,
        "inline",
        "a store built from the trio alone states the built-in default"
    );

    store.set_host_view(
        store.registry(),
        store.agents(),
        typecrate_harness::config::ServerConfig {
            thread_execution: "worker".to_owned(),
            io_execution: "worker".to_owned(),
            ..typecrate_harness::config::ServerConfig::default()
        },
    );

    let resource = fixture.resource(&id).await;

    assert_eq!(
        resource.runtime_execution, "worker",
        "the session resource follows the LIVE runtime configuration"
    );

    // A session created AFTER the change resolves the same way.
    let created = resource_of(
        &store
            .create_session(&CreateSessionRequest {
                harness: "instruct".to_owned(),
                title: None,
                settings: None,
            })
            .await
            .expect("a session after the runtime view moved"),
    );

    assert_eq!(created.runtime_execution, "worker");
}

/// R5 preservation (`harness.ts:6826-6837`): steering a run drained and then FAILED is rolled back
/// with the transcript, so the store hands it back to the conversation instead of losing the user's
/// guidance. The hand-back is skipped for a stop - the conversation was stopped on purpose.
#[tokio::test]
async fn a_failed_run_hands_its_drained_steering_back_to_the_conversation() {
    let fixture = Fixture::with_scripts(
        "steer-requeue",
        vec![
            Script::SteerFail {
                error: "the provider refused".to_owned(),
            },
            Script::Steer {
                answer: Answer::new("second", 1, 1),
            },
        ],
    );
    let id = fixture.session(None).await;

    let first = fixture.task(&id, "start", None).await.expect("accepted");
    let thread = first.thread_id.clone();

    // The run owns its steer channel once the turn is `running` (`turns.rs:834-846`), which is the
    // gate `submit_queued` uses to decide steer-or-queue (`sessions.ts:6359-6504`).
    fixture
        .wait_until("the first turn to be running", || {
            (fixture.turn_status(&id, &first.turn_id) == SessionTurnStatus::Running).then_some(())
        })
        .await;

    let steered = fixture
        .task(&id, "guide me", Some(&thread))
        .await
        .expect("a text submit on a live conversation steers");

    assert_eq!(
        steered.steered,
        Some(true),
        "the guidance joined the live run, it did not open a turn"
    );

    fixture
        .wait_until("the drained run to fail", || {
            (fixture.turn_status(&id, &first.turn_id) == SessionTurnStatus::Error).then_some(())
        })
        .await;

    // The guidance is back where the next run of THIS conversation will find it.
    let mailbox = {
        let inner = fixture.store.lock();
        let state = inner.session(&id).expect("the session");

        (
            state
                .steer_mailbox
                .get(&thread)
                .cloned()
                .unwrap_or_default()
                .iter()
                .map(|record| record.prompt.clone())
                .collect::<Vec<_>>(),
            state.steer_active,
        )
    };

    assert_eq!(
        mailbox.0,
        vec!["guide me".to_owned()],
        "the drained guidance is re-queued on the conversation, in order"
    );
    assert_eq!(
        mailbox.1, 1,
        "and it counts as accepted-but-undelivered again"
    );

    // The NEXT run on that conversation receives it before its first model boundary, so nothing the
    // user paid for is lost, and the mailbox is drained as it is delivered.
    let second = fixture
        .task(&id, "try again", Some(&thread))
        .await
        .expect("the retry is accepted");

    fixture
        .wait_until("the retry to answer", || {
            (fixture.turn_status(&id, &second.turn_id) == SessionTurnStatus::Done).then_some(())
        })
        .await;

    let transcript = fixture.transcript(&id, &thread);
    let last = transcript.last().expect("the retry wrote a transcript");

    assert_eq!(
        match last {
            HarnessMessage::Assistant { content, .. } => content.clone(),
            other => panic!("the last entry is the answer, got {other:?}"),
        },
        "second>guide me",
        "the answer carries the steer the failed run had drained"
    );

    let cleared = {
        let inner = fixture.store.lock();
        let state = inner.session(&id).expect("the session");

        (
            state.steer_mailbox.contains_key(&thread),
            state.steer_active,
        )
    };

    assert_eq!(
        cleared,
        (false, 0),
        "delivery consumes the mailbox and the accepted counter"
    );
}

// ---------------------------------------------------------------------------
// 12. The per-session plugin settings store (C3 / R4)
// ---------------------------------------------------------------------------
//
// `sessions.ts:864-876` gives every conversation its OWN plugin settings store: seeded from the
// process store at creation (`:3447` copies the map down), restored from the session record, and
// moved only by that conversation's own `PATCH {root}/sessions/{id}/plugins/{plugin_id}`. The three
// routes that read and move it are pinned over HTTP in `tests/plugins.rs`; THIS section owns what
// those routes depend on and cannot show: which copy of the store a write moves, what the durable
// record re-derives, and which half of a refusal is the STORE's sentence.

/// A settings patch map, spelled as JSON so a call site reads like the request body it mirrors.
fn patch_map(entries: Value) -> serde_json::Map<String, Value> {
    entries
        .as_object()
        .expect("a settings patch is an object")
        .clone()
}

/// One session's durable record, read off the document. The only honest durability check: what
/// matters is the bytes the next boot reads, not what a second round trip reports.
fn persisted_session(store: &Store, id: &str) -> persistence::HarnessSessionRecord {
    persistence::read_harness_database(&store.config().root)
        .expect("the document is readable")
        .expect("the tree exists")
        .sessions
        .into_iter()
        .find(|record| record.id == id)
        .expect("the session is in the document")
}

/// The durable tree as TEXT - `index.json` plus every `session.json` shard - which is what a
/// "no secret anywhere in the bytes" check reads, rather than a second round trip.
fn durable_text(directory: &Path) -> String {
    let mut text = std::fs::read_to_string(persistence::index_file_path(directory))
        .expect("the index is written");

    let sessions = persistence::sessions_dir(directory);

    if let Ok(entries) = std::fs::read_dir(&sessions) {
        for entry in entries.flatten() {
            let file = entry.path().join(persistence::HARNESS_SESSION_FILE);

            if let Ok(shard) = std::fs::read_to_string(&file) {
                text.push('\n');
                text.push_str(&shard);
            }
        }
    }

    text
}

/// This conversation's EFFECTIVE value for one declared key, off its own row.
fn session_plugin_value(store: &Store, id: &str, plugin: &str, key: &str) -> Value {
    store
        .session_plugin_row(id, plugin)
        .expect("the session exists")
        .expect("the plugin ships")
        .values
        .get(key)
        .cloned()
        .unwrap_or(Value::Null)
}

#[tokio::test]
async fn a_session_starts_from_the_process_store_and_moves_only_itself() {
    let fixture = Fixture::with_scripts("plugin-store", Vec::new());
    let store = &fixture.store;

    // A conversation created while the process store is untouched: its copy is the declared defaults,
    // and it stores nothing of its own.
    let before = fixture.session(Some("before")).await;

    assert_eq!(
        store
            .session_plugin_revision(&before)
            .expect("the session exists"),
        0,
        "a conversation that never edited a plugin is at 0"
    );
    assert_eq!(
        store
            .session_plugin_rows(&before)
            .expect("the session exists"),
        store.plugin_rows(),
        "the rows are the CATALOGUE's, so a conversation has no catalogue of its own (`api.ts:3128-3130`)"
    );
    assert_eq!(
        session_plugin_value(store, &before, "context-compaction", "contextLimit"),
        json!(200_000)
    );

    // The process store moves through its OWN write path. R4's scope rule, verbatim
    // (`sessions.ts:2656-2660`): the value lands in the map every session created AFTER this copies
    // down at creation, "and in nothing that already exists".
    store
        .update_plugin_settings(
            "context-compaction",
            &patch_map(json!({ "contextLimit": 150_000 })),
        )
        .expect("a declared key accepts an in-bounds value");
    assert_eq!(store.plugin_revision(), 1);
    assert_eq!(
        session_plugin_value(store, &before, "context-compaction", "contextLimit"),
        json!(200_000),
        "an existing conversation is not retro-moved by a template edit"
    );
    assert_eq!(
        store
            .session_plugin_revision(&before)
            .expect("the session exists"),
        0,
        "and a template edit is not a write to this conversation's counter"
    );

    // A conversation created AFTER the template moved is born with the edited value, and with a
    // counter of its own at zero - the copy-down is not a PATCH.
    let after = fixture.session(Some("after")).await;
    assert_eq!(
        session_plugin_value(store, &after, "context-compaction", "contextLimit"),
        json!(150_000),
        "the seed is the process store's live snapshot at creation"
    );
    assert_eq!(
        store.session_plugin_revision(&after).expect("exists"),
        0,
        "a seeded conversation starts at 0"
    );

    // The new conversation edits a DIFFERENT key of the same plugin: its counter moves, the untouched
    // conversation's and the template's do not (`api.ts:3116-3131` - three figures, not one).
    store
        .update_session_plugin_settings(
            &after,
            "context-compaction",
            &patch_map(json!({ "mode": "exclude" })),
        )
        .expect("a conversation may set its own value");
    assert_eq!(store.session_plugin_revision(&after).expect("exists"), 1);
    assert_eq!(store.session_plugin_revision(&before).expect("exists"), 0);
    assert_eq!(
        store.plugin_revision(),
        1,
        "the template's figure is a separate number"
    );
    assert_eq!(
        session_plugin_value(store, &after, "context-compaction", "mode"),
        json!("exclude")
    );
    assert_eq!(
        session_plugin_value(store, &after, "context-compaction", "contextLimit"),
        json!(150_000),
        "writing one key leaves the seeded key alone"
    );
    assert_eq!(
        session_plugin_value(store, &before, "context-compaction", "mode"),
        json!("summarize"),
        "the untouched conversation is still at the declared default"
    );
    assert_eq!(
        store.plugin_values("context-compaction")["mode"],
        json!("summarize"),
        "and so is the template"
    );

    // Durable, per conversation: the seeded value is RESTATED beside the change, which is what frees
    // this conversation from the template from here on, while a conversation that changed nothing
    // writes no member at all (`HarnessSessionRecord::plugin_settings` is `skip_serializing_if`).
    store.save(&store.lock()).expect("the document is writable");
    assert_eq!(
        persisted_session(store, &after).plugin_settings,
        Some(json!({ "context-compaction": { "contextLimit": 150_000, "mode": "exclude" } })),
        "the record carries this conversation's whole delta, seeded half included"
    );
    assert_eq!(
        persisted_session(store, &before).plugin_settings,
        None,
        "nothing changed, so nothing is written"
    );

    // The durable copy is RE-DERIVED from the live store, never frozen at the create-time seed: a
    // second edit lands beside the first rather than replacing the document's copy.
    store
        .update_session_plugin_settings(
            &after,
            "context-trimmer",
            &patch_map(json!({ "dropDuplicateCalls": true })),
        )
        .expect("a second plugin is writable");
    store.save(&store.lock()).expect("the document is writable");
    assert_eq!(
        persisted_session(store, &after).plugin_settings,
        Some(json!({
            "context-compaction": { "contextLimit": 150_000, "mode": "exclude" },
            "context-trimmer": { "dropDuplicateCalls": true },
        })),
        "the writer re-reads the store instead of patching the previous bytes"
    );

    // An explicit `null` is the undo, and the undo restores the DECLARED default rather than the
    // template's value at creation: the seed lives in the same overrides map an operator edit does, so
    // clearing it clears the seeded half too. That is the honest consequence of "this conversation owns
    // its copy", and clearing every key drops the member entirely.
    store
        .update_session_plugin_settings(
            &after,
            "context-compaction",
            &patch_map(json!({ "contextLimit": null, "mode": null })),
        )
        .expect("an explicit null is accepted for a declared key");
    assert_eq!(
        session_plugin_value(store, &after, "context-compaction", "contextLimit"),
        json!(200_000),
        "undoing a seeded override returns to the declared default, not to the template's figure"
    );
    assert_eq!(store.session_plugin_revision(&after).expect("exists"), 3);

    store.save(&store.lock()).expect("the document is writable");
    assert_eq!(
        persisted_session(store, &after).plugin_settings,
        Some(json!({ "context-trimmer": { "dropDuplicateCalls": true } })),
        "the two cleared keys vanish from the record while the trimmer half stays"
    );
    assert_eq!(
        store.plugin_values("context-compaction")["contextLimit"],
        json!(150_000),
        "and the template never lost its own override"
    );

    // The undo of the LAST remaining key is what empties the slot, and an empty slot writes no member.
    store
        .update_session_plugin_settings(
            &after,
            "context-trimmer",
            &patch_map(json!({ "dropDuplicateCalls": null })),
        )
        .expect("the framework's reserved key is undoable too");
    store.save(&store.lock()).expect("the document is writable");
    assert_eq!(
        persisted_session(store, &after).plugin_settings,
        None,
        "a conversation back at the declared defaults carries no `pluginSettings` member at all"
    );
}

#[tokio::test]
async fn the_session_plugin_store_refuses_an_unknown_session_or_plugin_before_anything_else() {
    let fixture = Fixture::with_scripts("plugin-refusals", Vec::new());
    let store = &fixture.store;
    let id = fixture.session(Some("refusals")).await;

    // All four reads carry the store's OWN unknown-session sentence, and they carry it before a plugin
    // id or a patch is looked at (`api.ts:3134` / `:3173` / `:3197`, all three call `requireSession`
    // first). The routes inherit that order, which is why `?limit=o` on a ghost is still a 404.
    let unknown_session = "Unknown session \"ghost\".".to_owned();
    assert_eq!(
        refused(store.session_plugin_revision("ghost").unwrap_err()),
        (404, unknown_session.clone())
    );
    assert_eq!(
        refused(store.session_plugin_rows("ghost").unwrap_err()),
        (404, unknown_session.clone())
    );
    assert_eq!(
        refused(
            store
                .session_plugin_row("ghost", "context-compaction")
                .unwrap_err()
        ),
        (404, unknown_session.clone())
    );
    assert_eq!(
        refused(
            store
                .update_session_plugin_settings(
                    "ghost",
                    "context-compaction",
                    &patch_map(json!({ "mode": "exclude" })),
                )
                .unwrap_err(),
        ),
        (404, unknown_session)
    );

    // An unknown PLUGIN on a write is the STORE's 404, naming the catalogue - the store is the thing
    // that knows it (`plugins.ts requirePlugin`). A PATCH that arrives with a bad plugin id and a good
    // body still answers this, which is why the route checks identity, then hands the rest over.
    assert_eq!(
        refused(
            store
                .update_session_plugin_settings(
                    &id,
                    "nope",
                    &patch_map(json!({ "enabled": true })),
                )
                .unwrap_err(),
        ),
        (
            404,
            "Unknown plugin \"nope\". This build ships: async-ping, context-compaction, context-trimmer, chat-preload."
                .to_owned(),
        )
    );

    // A READ of an unknown plugin is `Ok(NONE)`, not an error: only the route can see the session id
    // the contract asks for in that sentence (`api.ts:3182` `missing('plugin', name, record.id)`), so
    // the store declines to invent one. `tests/plugins.rs` pins the sentence the route builds.
    assert!(
        store
            .session_plugin_row(&id, "nope")
            .expect("the session exists")
            .is_none()
    );

    // The three refusals above mutated nothing, and a refused write moves no counter
    // (`PluginSettingsStore::update` validates before it writes).
    assert_eq!(store.session_plugin_revision(&id).expect("exists"), 0);
    assert_eq!(
        refused(
            store
                .update_session_plugin_settings(
                    &id,
                    "context-compaction",
                    &patch_map(json!({ "nope": 1 })),
                )
                .unwrap_err(),
        ),
        (
            400,
            "Unknown setting \"nope\" for plugin \"context-compaction\". Allowed settings: contextLimit, modelLimits, headroomRatio, enabled, minTokens, safetyTurns, mode."
                .to_owned(),
        )
    );
    assert_eq!(store.session_plugin_revision(&id).expect("exists"), 0);
    assert_eq!(
        session_plugin_value(store, &id, "context-compaction", "contextLimit"),
        json!(200_000)
    );

    // And nothing of this reaches the document: a session whose every plugin write was refused has no
    // durable `pluginSettings` member, exactly like a session that was never touched.
    store.save(&store.lock()).expect("the document is writable");
    assert_eq!(persisted_session(store, &id).plugin_settings, None);
}

// ---------------------------------------------------------------------------
// The session-agent RANK, on the wire and in the document (review findings R1, R2)
// ---------------------------------------------------------------------------

/// A RESTART, which in this crate is a second `Store::open` over the same root (`sessions.ts:1196
/// `initialize`; the same shape `tests/store_restore.rs:301-304` uses). Every double is the one the fixture
/// already runs on, so the only variable left is that the state arrives off the DISK rather than from the
/// write that produced it.
fn restart(fixture: &Fixture) -> Store {
    Store::open(
        StoreConfig::at(&fixture.directory),
        settings(),
        Arc::new(AgentCatalogue::builtin()),
        fixture.runtime.clone(),
        fixture.executor.clone(),
        Arc::new(MockProjectorFactory),
        fixture.registry.clone(),
        Arc::new(EventHub::new()),
        Some(fixture.task_host.clone()),
    )
}

/// The current map and the legacy Vec carry the SAME complete binding entry. The name-list fallback
/// is exercised only when the core has no override shape at all.
#[test]
fn session_agent_restore_accepts_both_durable_shapes_without_losing_entry_data() {
    let entry = store::SessionAgentEntry {
        agent_id: "summarizer".to_owned(),
        profile: "summarizer-profile".to_owned(),
        origin: contract::BindingOrigin::Session,
        role: contract::AgentRole::Subagent,
        model: Some("model/raw".to_owned()),
        instruction: Some(" \nSession prompt\nsecond line \t".to_owned()),
        created_at: 99,
        extra: serde_json::Map::from_iter([
            ("rank".to_owned(), json!("C")),
            ("guidelines".to_owned(), json!(["one", "two"])),
        ]),
    };
    let map = std::collections::BTreeMap::from([("summarizer".to_owned(), entry.clone())]);
    let expected = serde_json::to_value(&map).expect("the map fixture serializes");

    let map_record = persistence::HarnessSessionRecord {
        core: Value::Object(serde_json::Map::from_iter([(
            store::CORE_SESSION_AGENTS.to_owned(),
            expected.clone(),
        )])),
        session_agents: Some(vec!["fallback".to_owned()]),
        ..Default::default()
    };
    let restored_map = store::restore_session_agents(&map_record);
    assert_eq!(
        serde_json::to_value(restored_map).expect("the restored map serializes"),
        expected,
        "the map restores complete entries and the raw instruction override"
    );

    let mut mixed = expected.clone();
    mixed
        .as_object_mut()
        .expect("the map fixture is an object")
        .insert("broken".to_owned(), json!({ "agentId": 7 }));
    let mixed_record = persistence::HarnessSessionRecord {
        core: Value::Object(serde_json::Map::from_iter([(
            store::CORE_SESSION_AGENTS.to_owned(),
            mixed,
        )])),
        session_agents: Some(vec!["fallback".to_owned()]),
        ..Default::default()
    };
    let recovered = store::restore_session_agents(&mixed_record);
    assert_eq!(recovered.len(), 1);
    assert_eq!(
        recovered["summarizer"].instruction.as_deref(),
        entry.instruction.as_deref(),
        "one malformed map member never discards the valid entry beside it"
    );

    let vector_record = persistence::HarnessSessionRecord {
        core: Value::Object(serde_json::Map::from_iter([(
            store::CORE_SESSION_AGENTS.to_owned(),
            Value::Array(vec![
                serde_json::to_value(entry).expect("the entry serializes"),
            ]),
        )])),
        session_agents: Some(vec!["fallback".to_owned()]),
        ..Default::default()
    };
    let restored_vector = store::restore_session_agents(&vector_record);
    assert_eq!(
        serde_json::to_value(restored_vector).expect("the restored vector map serializes"),
        expected,
        "the legacy Vec path restores the same complete entry"
    );

    let fallback_record = persistence::HarnessSessionRecord {
        core: json!({}),
        session_agents: Some(vec!["fallback".to_owned()]),
        agent_models: Some(std::collections::BTreeMap::from([(
            "fallback".to_owned(),
            "model/fallback".to_owned(),
        )])),
        created_at: 7,
        ..Default::default()
    };
    let fallback = store::restore_session_agents(&fallback_record);
    let fallback_entry = fallback.get("fallback").expect("the name-list fallback");
    assert_eq!(fallback_entry.profile.as_str(), "fallback");
    assert_eq!(fallback_entry.model.as_deref(), Some("model/fallback"));
    assert!(fallback_entry.instruction.is_none());
    assert_eq!(fallback_entry.created_at, 7);

    // Present empty shapes are still shapes: they must not resurrect the name-list fallback.
    for empty_shape in [json!({}), json!([])] {
        let record = persistence::HarnessSessionRecord {
            core: Value::Object(serde_json::Map::from_iter([(
                store::CORE_SESSION_AGENTS.to_owned(),
                empty_shape,
            )])),
            session_agents: Some(vec!["fallback".to_owned()]),
            ..Default::default()
        };
        assert!(store::restore_session_agents(&record).is_empty());
    }
}

/// THE RANK MEMBER IS ADDITIVE, BOTH WAYS (R1/R2, against the tolerant-durable rule at
/// `knowledge.md:303-310`).
///
/// Three things, in the order that makes the middle one legible:
///
/// 1. A session-scoped rank written by a bind rides the binding entry's flattened `extra` map inside
///    `core.sessionAgentOverrides`, ONE KEY in a document this build already wrote. That is why no
///    `HARNESS_DATABASE_VERSION` moved and why no durable type gained `deny_unknown_fields`.
/// 2. A restart still boots the session and its roster. The map decoder restores the complete binding,
///    so the restored row resolves the member through the same ladder the live roster uses: rank C and
///    the session instruction override survive alongside the definition's origin.
/// 3. The SAME document with the `rank` key removed - exactly what a build from before this change wrote -
///    still restores the session and its binding, and the row falls through to the harness descriptor's
///    letter. A missing additive member is a defaulted read, never a failed boot: a store that refused an
///    older file would strand every session written before this change.
#[tokio::test]
async fn a_session_agent_rank_is_durable_and_a_legacy_document_still_restores() {
    let fixture = Fixture::with_scripts("agent-rank-durable", Vec::new());
    let store = &fixture.store;
    let id = fixture.session(Some("agent-rank-durable")).await;

    // The member is a shipped delegate of the `instruct` card, so the bind path is reached the way the
    // route reaches it: detach, then bind with the contract's `rank` member. The instruction is along for
    // the ride as the entry's other non-column state, which the restart assertions read back verbatim.
    store
        .delete_session_agent(&id, "summarizer")
        .await
        .expect("a delegate detaches");

    let bound = store
        .create_session_agent(
            &id,
            &json!({"name": "summarizer", "profile": "summarizer", "rank": "C", "instruction": "carry on"}),
        )
        .await
        .expect("a bind that asks for a rank is accepted");

    assert_eq!(
        bound["agent"]["rank"],
        json!("C"),
        "the receipt states the letter the body asked for"
    );

    store.save(&store.lock()).expect("the document is writable");

    // HALF 1 - THE KEY ON DISK, in the place the store keeps a binding's non-column state. The durable
    // shape is a MAP keyed by agent id (`store/mod.rs:2035`), not an array, which is why the entry is read
    // by member name rather than searched for.
    let record = persisted_session(store, &id);
    let summarizer = record.core[store::CORE_SESSION_AGENTS]
        .get("summarizer")
        .expect("the binding is durable");

    assert_eq!(
        summarizer["rank"],
        json!("C"),
        "the rank is written as one additive member of the binding entry, next to the `guidelines` key \
         that has ridden the same map since T1"
    );

    let restarted = restart(&fixture);
    let roster = restarted
        .session_agents(&id)
        .await
        .expect("the roster reads after a restart");
    let restored_roster = roster["agents"].as_array().expect("a roster").clone();
    let row = restored_roster
        .iter()
        .find(|row| row["agent_id"].as_str() == Some("summarizer"))
        .expect("the bound member comes back");

    // THE MAP ROUND TRIP: `save` writes `core.sessionAgentOverrides` as a map keyed by agent id, and
    // `restore_session_agents` decodes that map before trying the legacy Vec shape. The flattened rank
    // and the raw instruction override therefore survive the restart; the member remains a definition
    // member of the instruct roster, so its origin stays `definition`.
    assert_eq!(
        row["rank"],
        json!("C"),
        "the restored binding keeps the rank written in its flattened extra map"
    );
    assert_eq!(
        row["origin"],
        json!("definition"),
        "and nothing about the binding's provenance changed on the way"
    );
    assert_eq!(
        row["instruction_source"],
        json!("session"),
        "the complete map entry also restores the session instruction override"
    );

    // HALF 2 - THE OLDER DOCUMENT. Every `rank` member is stripped from the bindings, which is the exact
    // shape a pre-migration build wrote, and the file is handed back to the loader untouched otherwise.
    let mut database = persistence::read_harness_database(&fixture.directory)
        .expect("the document is readable")
        .expect("the tree exists");

    for record in &mut database.sessions {
        let Some(entries) = record
            .core
            .get_mut(store::CORE_SESSION_AGENTS)
            .and_then(Value::as_object_mut)
        else {
            continue;
        };
        for entry in entries.values_mut() {
            if let Some(object) = entry.as_object_mut() {
                object.remove("rank");
            }
        }
    }

    persistence::write_harness_database(&fixture.directory, &database, "store-test")
        .expect("the pre-migration document is writable");

    let legacy = restart(&fixture);
    let roster = legacy
        .session_agents(&id)
        .await
        .expect("a document with no `rank` member still boots");
    let legacy_roster = roster["agents"].as_array().expect("a roster").clone();
    let row = legacy_roster
        .iter()
        .find(|row| row["agent_id"].as_str() == Some("summarizer"))
        .expect("the binding restored");

    assert_eq!(
        row["rank"],
        json!("B"),
        "an absent rank is a DEFAULTED read, not a failed one: the row resolves to the harness \
         descriptor's own letter for that member (`rankOfMember`, `api-reads.ts:1487-1489`)"
    );
    // THE REST OF THE ROSTER IS UNAFFECTED. The one row that DOES change is the rank itself, which is the
    // point, so the comparison takes the members' identity, provenance and revision rather than the whole
    // row - the members the missing key could have cost are exactly those three.
    let members = |rows: &[Value]| -> Vec<(String, String, u64)> {
        rows.iter()
            .map(|row| {
                (
                    row["agent_id"].as_str().unwrap_or_default().to_owned(),
                    row["origin"].as_str().unwrap_or_default().to_owned(),
                    row["revision"].as_u64().unwrap_or_default(),
                )
            })
            .collect()
    };

    assert_eq!(
        members(&legacy_roster),
        members(&restored_roster),
        "every member restored IDENTICALLY apart from the rank, so a missing additive key cost this \
         session nothing else"
    );
}

// ---------------------------------------------------------------------------
// W4b: the per-session browser registries die with the session
// ---------------------------------------------------------------------------

/// The W4b map over stub seams — the shape the runtime build hands `set_browser_hosts`
/// (the production map is Chromium-seamed; the semantics are identical), plus the launcher
/// the test observes through.
fn browser_stub_map() -> (Arc<StubLauncher>, Arc<BrowserHostMap>) {
    let launcher = Arc::new(StubLauncher::default());
    let map = Arc::new(BrowserHostMap::with_seams(
        Arc::new(StubEngine::new(None, None, true)),
        HostLauncher::stub(Arc::clone(&launcher)),
        GatePosture {
            allow_private_hosts: false,
            allowed_hosts: vec!["example.com".to_owned()],
            resolver: typecrate_harness::tools::ssrf::Resolver::unavailable(),
        },
        4,
    ));

    (launcher, map)
}

/// The launcher's most recent stub handle (the test's window into the scripted instance).
fn last_stub_handle(launcher: &StubLauncher) -> Arc<StubHandle> {
    Arc::clone(
        &launcher
            .last_handle
            .lock()
            .expect("handle")
            .clone()
            .expect("a handle"),
    )
}

#[tokio::test]
async fn deleting_a_session_disposes_its_browser_instances() {
    let fixture = Fixture::with_scripts("browser-dispose", Vec::new());
    let (launcher, map) = browser_stub_map();
    fixture.store.set_browser_hosts(Arc::clone(&map));

    let id = fixture.session(None).await;

    // The session's first browser-family use mints its registry and starts a UUID instance.
    let first = map
        .for_session(&id)
        .registry()
        .start(InstanceRequest::default())
        .await
        .expect("must start");
    let handle = last_stub_handle(&launcher);
    assert_eq!(handle.closes.load(Ordering::SeqCst), 0);

    // THE DISPOSAL HOOK (TS harness `dispose()` on teardown): deleting the session kills
    // exactly its instances — stub-observable.
    fixture
        .store
        .delete_session(&id)
        .await
        .expect("the session deletes");
    assert_eq!(handle.closes.load(Ordering::SeqCst), 1);

    // A NEW session starts EMPTY and mints a fresh UUID (isolation at the store level: the
    // disposed id's registry is gone, and UUID minting never reuses the old id).
    let other = fixture.session(None).await;
    let summary = map
        .for_session(&other)
        .registry()
        .start(InstanceRequest::default())
        .await
        .expect("must start");
    let suffix = summary
        .id
        .strip_prefix("browser-")
        .expect("the browser id prefix");
    assert!(typecrate_harness::ids::is_uuid_v4(suffix));
    assert_ne!(summary.id, first.id);
}

#[tokio::test]
async fn resetting_a_session_disposes_its_browser_instances() {
    let fixture = Fixture::with_scripts("browser-reset", Vec::new());
    let (launcher, map) = browser_stub_map();
    fixture.store.set_browser_hosts(Arc::clone(&map));

    let id = fixture.session(None).await;

    let first = map
        .for_session(&id)
        .registry()
        .start(InstanceRequest::default())
        .await
        .expect("must start");
    let handle = last_stub_handle(&launcher);

    // A reset starts a NEW conversation, so the old one's instances die with it.
    fixture
        .store
        .reset_session(&id)
        .await
        .expect("the session resets");
    assert_eq!(handle.closes.load(Ordering::SeqCst), 1);

    // The session's next browser-family use mints a fresh UUID in the fresh registry.
    let summary = map
        .for_session(&id)
        .registry()
        .start(InstanceRequest::default())
        .await
        .expect("must re-start");
    let suffix = summary
        .id
        .strip_prefix("browser-")
        .expect("the browser id prefix");
    assert!(typecrate_harness::ids::is_uuid_v4(suffix));
    assert_ne!(summary.id, first.id);
}
