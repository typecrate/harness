//! Normal recorded turns publish their terminal display ops, with live/cold-replay equality and
//! revision ordering. Preview routes deliberately do not use this recording pump.

use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::future::BoxFuture;
use serde_json::{Value, json};
use typecrate_harness::agents::AgentCatalogue;
use typecrate_harness::config::HarnessRuntimeSettings;
use typecrate_harness::contract::{
    CreateSessionRequest, HarnessAssistantMessage, HarnessErrorInfo, HarnessEvent, HarnessMessage,
    HarnessPendingTool, HarnessStopReason, HarnessThread, HarnessToolCall, HarnessToolOutcome,
    MessageRole, SubmitTaskRequest, TaskReceipt, ToolDecl, ToolSummary, TurnOutcome,
};
use typecrate_harness::events::{EventHub, HubEvent};
use typecrate_harness::package_root;
use typecrate_harness::ports::{
    ToolExecCtx, ToolExecOutcome, ToolPolicy, ToolRuntime, TurnExecutor, TurnInput,
};
use typecrate_harness::projector::TurnProjectorFactory;
use typecrate_harness::registry::HarnessRegistry;
use typecrate_harness::store::actions::StoreTaskHost;
use typecrate_harness::store::{Store, StoreConfig};

#[derive(Clone, Copy, PartialEq, Eq)]
enum TerminalMode {
    Done,
    Error,
    Cancelled,
}

impl TerminalMode {
    fn status(self) -> &'static str {
        match self {
            Self::Done => "done",
            Self::Error => "error",
            Self::Cancelled => "cancelled",
        }
    }
}

struct ScriptExecutor {
    mode: TerminalMode,
}

fn root_thread() -> Option<HarnessThread> {
    Some(HarnessThread {
        id: "inv-root".to_owned(),
        parent_id: None,
        call_id: None,
        input: None,
        kind: None,
        branch_id: None,
    })
}

fn answer() -> HarnessAssistantMessage {
    HarnessAssistantMessage {
        role: MessageRole::Assistant,
        content: "answer".to_owned(),
        reasoning: String::new(),
        tool_calls: Vec::new(),
        model: "mock/one".to_owned(),
        stop_reason: HarnessStopReason::Stop,
        usage: None,
    }
}

fn pending() -> Vec<HarnessPendingTool> {
    vec![HarnessPendingTool {
        call_id: "call-shell".to_owned(),
        name: "shell".to_owned(),
        elapsed_ms: 1_000,
    }]
}

impl TurnExecutor for ScriptExecutor {
    fn run(&self, input: TurnInput) -> BoxFuture<'static, TurnOutcome> {
        let emit = input.emit.clone();
        let signal = input.signal.clone();
        let mode = self.mode;
        let prompt = input.prompt.clone();
        let attachments = input.attachments.clone();
        let mut messages = input.transcript.clone();

        Box::pin(async move {
            let thread = root_thread();

            emit(HarnessEvent::Start {
                agent: "instruct".to_owned(),
                model: "mock/one".to_owned(),
                thread: thread.clone(),
            });
            emit(HarnessEvent::ToolCall {
                agent: "instruct".to_owned(),
                call: HarnessToolCall {
                    id: "call-delegate".to_owned(),
                    name: "delegate".to_owned(),
                    arguments: "{\"agent\":\"research\"}".to_owned(),
                },
                thread: thread.clone(),
            });
            emit(HarnessEvent::ToolCall {
                agent: "instruct".to_owned(),
                call: HarnessToolCall {
                    id: "call-shell".to_owned(),
                    name: "shell".to_owned(),
                    arguments: "{}".to_owned(),
                },
                thread: thread.clone(),
            });
            emit(HarnessEvent::ToolResult {
                agent: "instruct".to_owned(),
                name: "shell".to_owned(),
                content: "shell result".to_owned(),
                is_error: false,
                call_id: Some("call-shell".to_owned()),
                outcome: Some(HarnessToolOutcome::Completed),
                ui: Vec::new(),
                media: Vec::new(),
                duration_ms: Some(1),
                // A present snapshot paints the pending line; terminal settlement must remove it.
                pending: Some(pending()),
                thread: thread.clone(),
            });

            match mode {
                TerminalMode::Done => {
                    messages.push(HarnessMessage::User {
                        content: prompt,
                        attachments,
                        included: None,
                        message_id: None,
                    });
                    messages.push(HarnessMessage::Assistant {
                        content: "answer".to_owned(),
                        tool_calls: Vec::new(),
                        reasoning: None,
                        included: None,
                        reasoning_included: None,
                        message_id: None,
                    });
                    emit(HarnessEvent::Done {
                        agent: "instruct".to_owned(),
                        message: answer(),
                        pending: Some(pending()),
                        thread,
                    });
                }
                TerminalMode::Error => {
                    emit(HarnessEvent::Error {
                        agent: "instruct".to_owned(),
                        error: HarnessErrorInfo {
                            message: "provider failed".to_owned(),
                        },
                        thread,
                    });
                    messages.clear();
                }
                TerminalMode::Cancelled => {
                    signal.cancel();
                    messages.clear();
                }
            }

            TurnOutcome {
                usage: None,
                error: (mode == TerminalMode::Error).then(|| "provider failed".to_owned()),
                cancelled: mode == TerminalMode::Cancelled,
                messages,
                stop_reason: None,
                unused_steering: Vec::new(),
            }
        })
    }
}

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

struct Fixture {
    root: PathBuf,
    store: Arc<Store>,
}

impl Fixture {
    fn new(mode: TerminalMode) -> Self {
        static COUNTER: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let sequence = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let root = package_root::repo_root()
            .join("Temp")
            .join("typecrate-harness")
            .join("terminal-display")
            .join(format!("{}-{sequence}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).expect("the terminal fixture root");

        let settings = HarnessRuntimeSettings {
            base_url: "http://localhost:8800/providers/private/v1".to_owned(),
            api_key: String::new(),
            model: "mock/one".to_owned(),
        };
        let store = Arc::new(Store::open(
            StoreConfig::at(root.as_path()),
            settings.clone(),
            Arc::new(AgentCatalogue::builtin()),
            Arc::new(QuietRuntime),
            Arc::new(ScriptExecutor { mode }),
            TurnProjectorFactory::new(),
            Arc::new(HarnessRegistry::shipped(&settings, Vec::new())),
            Arc::new(EventHub::new()),
            Some(Arc::new(StoreTaskHost::new())),
        ));

        Self { root, store }
    }

    async fn session_thread(&self) -> (String, String) {
        let response = self
            .store
            .create_session(&CreateSessionRequest {
                harness: "instruct".to_owned(),
                title: None,
                settings: None,
            })
            .await
            .expect("the session is created");
        let session = response["session"]["id"]
            .as_str()
            .expect("the session id")
            .to_owned();
        let (payload, _revision) = self
            .store
            .create_thread(&session, &json!({"agent": "instruct", "origin": "host"}))
            .await
            .expect("the host thread is created");
        let thread = payload["thread"]["id"]
            .as_str()
            .expect("the thread id")
            .to_owned();

        (session, thread)
    }

    async fn submit(&self, session: &str, thread: &str) -> String {
        let receipt: TaskReceipt = serde_json::from_value(
            self.store
                .submit_task(
                    session,
                    SubmitTaskRequest {
                        run_options: None,
                        input: "hello".to_owned(),
                        attachments: Vec::new(),
                        references: Vec::new(),
                        thread_id: Some(thread.to_owned()),
                    },
                )
                .await
                .expect("the turn is accepted"),
        )
        .expect("the receipt is valid");

        receipt.turn_id
    }

    async fn wait_terminal(&self, session: &str, turn: &str, mode: TerminalMode) {
        for _ in 0..250 {
            let status = {
                let inner = self.store.lock();

                inner
                    .session(session)
                    .and_then(|state| state.turn(turn))
                    .map(|turn| turn.record.status.clone())
            };
            if status.as_deref() == Some(mode.status()) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        panic!("the turn never reached {}", mode.status());
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn terminal_frame(events: &[HubEvent], status: &str) -> HubEvent {
    events
        .iter()
        .rev()
        .find(|event| {
            event.kind == "display.ops"
                && event
                    .ops
                    .iter()
                    .any(|op| op["op"] == json!("turn") && op["summary"]["status"] == json!(status))
        })
        .unwrap_or_else(|| panic!("missing terminal display frame for {status}"))
        .clone()
}

async fn check_terminal(mode: TerminalMode) {
    let fixture = Fixture::new(mode);
    let (session, thread) = fixture.session_thread().await;
    let events = Arc::new(Mutex::new(Vec::<HubEvent>::new()));
    let sink = Arc::clone(&events);
    let _subscription = fixture
        .store
        .hub()
        .subscribe(Arc::new(move |event: &HubEvent| {
            sink.lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(event.clone());
        }));
    let turn = fixture.submit(&session, &thread).await;

    fixture.wait_terminal(&session, &turn, mode).await;

    // The status is written before publication; yield until the terminal frame is observable too.
    for _ in 0..250 {
        let found = events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .any(|event| {
                event.kind == "display.ops" && terminal_frame_is_for(event, &turn, mode.status())
            });
        if found {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // Let `end_pump` finish its session drain frames before taking the frame snapshot.
    let mut idle = false;

    for _ in 0..250 {
        idle = {
            let inner = fixture.store.lock();

            inner
                .session(&session)
                .and_then(|state| state.lanes.get(&thread))
                .is_none_or(|lane| !lane.pumping && lane.active_turn.is_none())
        };
        if idle {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(idle, "the terminal pump drained");

    let captured = events
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    let frame = terminal_frame(&captured, mode.status());
    let key = typecrate_harness::store::turn_key(&session, &turn);
    let (expected_ops, expected_display, updated_at) = {
        let inner = fixture.store.lock();
        let turn_state = inner
            .session(&session)
            .and_then(|state| state.turn(&turn))
            .expect("the settled turn");

        (
            turn_state.settle_ops(mode.status(), turn_state.record.updated_at),
            turn_state.display(),
            turn_state.record.updated_at,
        )
    };

    assert_eq!(
        frame.ops, expected_ops,
        "live terminal ops equal a cold fold"
    );
    assert_eq!(
        frame.ops.last().and_then(|op| op["op"].as_str()),
        Some("turn")
    );
    assert_eq!(
        frame.ops.last().expect("final turn op")["turnId"],
        json!(turn)
    );
    assert_eq!(
        frame.ops.last().expect("final turn op")["summary"]["status"],
        json!(mode.status())
    );
    assert_eq!(
        frame.ops.last().expect("final turn op")["summary"]["id"],
        json!(turn)
    );

    // The delegate placeholder and the pending notice are both removed by the terminal sweep.
    assert!(frame.ops.contains(&json!({
        "op": "section:remove",
        "turnId": turn,
        "sectionId": format!("{turn}:1")
    })));
    assert!(frame.ops.contains(&json!({
        "op": "node:remove",
        "turnId": turn,
        "sectionId": format!("{turn}:0"),
        "nodeId": "pending"
    })));

    let all_ops: Vec<Value> = captured
        .iter()
        .filter(|event| event.kind == "display.ops")
        .flat_map(|event| event.ops.iter().cloned())
        .collect();

    assert!(all_ops.contains(&json!({
        "op": "pending:set",
        "turnId": turn,
        "sectionId": format!("{turn}:0"),
        "pending": [{"callId": "call-shell", "name": "shell", "elapsedMs": 1_000}]
    })));

    let upsert_position = captured
        .iter()
        .position(|event| {
            event.kind == "turn.upsert"
                && event.turn_id.as_deref() == Some(turn.as_str())
                && event.payload["turn"]["status"] == json!(mode.status())
        })
        .expect("the terminal turn.upsert");
    let display_position = captured
        .iter()
        .position(|event| event.kind == "display.ops" && event.ops == frame.ops)
        .expect("the terminal display.ops");

    assert!(
        upsert_position < display_position,
        "row precedes its terminal ops"
    );

    let display_revision = fixture.store.hub().revision("turn_display", Some(&key));

    assert_eq!(
        serde_json::to_value(&frame.revisions).expect("revision records serialize"),
        json!([{
            "resource": "turn_display",
            "id": key,
            "revision": display_revision,
            "epoch": fixture.store.epoch()
        }])
    );
    assert_eq!(
        fixture.store.hub().revision("turn", Some(&key)),
        display_revision
    );
    assert_eq!(
        fixture.store.hub().revision("turn_events", Some(&key)),
        display_revision
    );

    // Cold replay rebuilds the same document and emits no additional hub frame.
    let frame_count = captured.len();
    let factory = Arc::clone(fixture.store.projector_factory());

    {
        let mut inner = fixture.store.lock();
        let state = inner.session_mut(&session).expect("the session");
        let turn_state = state.turn_mut(&turn).expect("the turn");

        turn_state.replay(factory.as_ref());
    }

    let replayed = {
        let inner = fixture.store.lock();
        let turn_state = inner
            .session(&session)
            .and_then(|state| state.turn(&turn))
            .expect("the replayed turn");

        (
            turn_state.display(),
            turn_state.settle_ops(mode.status(), updated_at),
        )
    };

    assert_eq!(replayed.0, expected_display);
    assert_eq!(replayed.1, expected_ops);
    assert_eq!(
        events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len(),
        frame_count,
        "cold replay does not republish display ops"
    );
}

fn terminal_frame_is_for(event: &HubEvent, turn: &str, status: &str) -> bool {
    event.turn_id.as_deref() == Some(turn)
        && event
            .ops
            .iter()
            .any(|op| op["op"] == json!("turn") && op["summary"]["status"] == json!(status))
}

#[tokio::test]
async fn done_turn_publishes_terminal_display_ops() {
    check_terminal(TerminalMode::Done).await;
}

#[tokio::test]
async fn error_turn_publishes_terminal_display_ops() {
    check_terminal(TerminalMode::Error).await;
}

#[tokio::test]
async fn cancelled_turn_publishes_terminal_display_ops() {
    check_terminal(TerminalMode::Cancelled).await;
}

#[tokio::test]
async fn command_turn_publishes_terminal_display_ops() {
    let fixture = Fixture::new(TerminalMode::Done);
    let (session, _thread) = fixture.session_thread().await;
    let events = Arc::new(Mutex::new(Vec::<HubEvent>::new()));
    let sink = Arc::clone(&events);
    let _subscription = fixture
        .store
        .hub()
        .subscribe(Arc::new(move |event: &HubEvent| {
            sink.lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(event.clone());
        }));

    let receipt = fixture
        .store
        .submit_command(
            &session,
            &SubmitTaskRequest {
                run_options: None,
                input: "/help".to_owned(),
                attachments: Vec::new(),
                references: Vec::new(),
                thread_id: None,
            },
        )
        .await
        .expect("the command is accepted");

    fixture
        .wait_terminal(&session, &receipt.turn_id, TerminalMode::Done)
        .await;

    let captured = events
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    let frame = terminal_frame(&captured, "done");

    assert_eq!(
        frame.ops.last().and_then(|op| op["op"].as_str()),
        Some("turn")
    );
    assert_eq!(
        frame.ops.last().expect("final turn op")["summary"]["status"],
        json!("done")
    );
    assert!(frame.ops.iter().any(|op| op["op"] == json!("section:set")));
}
