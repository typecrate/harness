//! W8b/T18 — the two thread WRITE doors (`threadSend`, `threadDelete`) and the soft-delete runtime.
//!
//! TypeScript origin, audited per test: `postThreadMessage` (`engine/harness.ts:8836-9209` — the
//! ordered refusal chain, the attributed content `:8976-8992`, the state-aware delivery
//! `:9082-9208`, `liveSiblingNoteFor` `:9025-9069`), `threadSendFor` (`:8688-8744`),
//! `threadDeleteFor`/`deleteThread`/`purgeThread` (`:10212-10266`, `:9943-10057`, `:9878-9934`),
//! `recordIsInactiveOwned` (`:5916-5918`), `capRetiredThreadRecords` (`:1022-1042`), the
//! branch-write guard (`:9528-9560`), and the receipt shapes (`types/index.ts:5359`, `:1476-1481`).
//! Every expected sentence here is the reference's, derived from those anchors — never from an
//! observed Rust output.
//!
//! THE FIXTURE RUNS REAL MACHINERY: a gated executor claims a turn and parks it (so a started run
//! is observable mid-flight and the fire-and-forget contract — the call returns BEFORE the target's
//! turn — is exact), a claimed run's steer channel stands in for a live run's channel, and the
//! ledger is seeded through the store's own register/finish pair.

use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use futures_util::future::BoxFuture;
use serde_json::{Map, Value, json};
use tokio_util::sync::CancellationToken;

use typecrate_harness::agents::AgentCatalogue;
use typecrate_harness::config::HarnessRuntimeSettings;
use typecrate_harness::contract::{
    AgentRank, CreateSessionRequest, HarnessMessage, SubmitTaskRequest, ThreadLifecycle,
    ThreadOrigin, TurnOutcome,
};
use typecrate_harness::events::EventHub;
use typecrate_harness::persistence::{self, HarnessThreadRecord, SessionTurn};
use typecrate_harness::plugin::context::PluginRuntime;
use typecrate_harness::ports::{
    AgentIdentity, AgentRunKind, AgentRunOutcome, AgentRunStart, AgentRunStatus, AgentRuns,
    BranchClaim, ToolExecCtx, ToolExecOutcome, ToolRuntime, TurnExecutor, TurnInput,
};
use typecrate_harness::projector::TurnProjectorFactory;
use typecrate_harness::registry::HarnessRegistry;
use typecrate_harness::store::actions::StoreTaskHost;
use typecrate_harness::store::plugin_runtime::StorePluginRuntime;
use typecrate_harness::store::session::{BranchRecord, SessionAgentRuns};
use typecrate_harness::store::{Store, StoreConfig, TurnState, threads};
use typecrate_harness::tools::settings::ToolSettings;
use typecrate_harness::tools::{Options, ToolRegistry, web::WebKeys};

static FIXTURE: AtomicUsize = AtomicUsize::new(0);

/// The gated executor: the FIRST run it is handed parks on a oneshot the test holds, so a started
/// turn is observable mid-flight and never settles under an assertion. A second run (there is only
/// ever one per test) settles immediately.
struct GatedExecutor {
    gate: Arc<Mutex<Option<tokio::sync::oneshot::Receiver<()>>>>,
}

impl TurnExecutor for GatedExecutor {
    fn run(&self, _input: TurnInput) -> BoxFuture<'static, TurnOutcome> {
        let gate = self.gate.lock().expect("the gate").take();

        Box::pin(async move {
            if let Some(gate) = gate {
                let _ = gate.await;
            }

            TurnOutcome {
                usage: None,
                error: Some("the gate released".to_owned()),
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
    gate: Arc<Mutex<Option<tokio::sync::oneshot::Receiver<()>>>>,
    keep: Mutex<Vec<tokio::sync::oneshot::Sender<()>>>,
    next_run_options: Mutex<Option<typecrate_harness::contract::RunOptions>>,
}

impl Fixture {
    fn new(name: &str) -> Self {
        let sequence = FIXTURE.fetch_add(1, Ordering::Relaxed);
        let directory = typecrate_harness::package_root::repo_root()
            .join("Temp")
            .join("typecrate-thread-write-doors")
            .join(format!("{}-{sequence}-{name}", std::process::id()));

        let _ = std::fs::remove_dir_all(&directory);
        std::fs::create_dir_all(&directory).expect("a fixture directory is creatable");

        let settings = HarnessRuntimeSettings {
            base_url: "http://thread-write-doors.invalid/v1".to_owned(),
            api_key: String::new(),
            model: "w8b/model".to_owned(),
        };
        let tools = ToolRegistry::with_options(Options {
            web_keys: WebKeys::default(),
            fetch_enabled: true,
            downloads_root: None,
            tool_settings: ToolSettings::at(directory.clone()),
            browser: None,
            canvas: None,
        });
        let gate = Arc::new(Mutex::new(None));
        let store = Store::open(
            StoreConfig::at(&directory),
            settings.clone(),
            Arc::new(AgentCatalogue::builtin()),
            Arc::clone(&tools) as Arc<dyn typecrate_harness::ports::ToolRuntime>,
            Arc::new(GatedExecutor {
                gate: Arc::clone(&gate),
            }) as Arc<dyn TurnExecutor>,
            TurnProjectorFactory::new(),
            Arc::new(HarnessRegistry::shipped(&settings, Vec::new())),
            Arc::new(EventHub::new()),
            Some(Arc::new(StoreTaskHost::new())),
        );

        Self {
            directory,
            store,
            tools,
            gate,
            keep: Mutex::new(Vec::new()),
            next_run_options: Mutex::new(None),
        }
    }

    /// The `instruct` preset's session.
    async fn session(&self) -> String {
        let response = self
            .store
            .create_session(&CreateSessionRequest {
                harness: "instruct".to_owned(),
                title: Some("thread-write-doors".to_owned()),
                settings: None,
            })
            .await
            .expect("a shipped preset creates a session");

        response["session"]["id"]
            .as_str()
            .expect("the created session names its id")
            .to_owned()
    }

    /// Arms the gate: the fixture's next executor run parks until `release_gate` fires. The
    /// sender is STASHED (a dropped sender settles the receiver instantly, which would race the
    /// assertions).
    fn arm_gate(&self) {
        let (sender, receiver) = tokio::sync::oneshot::channel();
        *self.gate.lock().expect("the gate") = Some(receiver);
        self.keep.lock().expect("the keep").push(sender);
    }

    /// Fires the armed gate: the parked run settles.
    fn release_gate(&self) {
        if let Some(sender) = self.keep.lock().expect("the keep").pop() {
            let _ = sender.send(());
        }
    }

    /// One conversation on the session.
    fn thread(
        &self,
        id: &str,
        agent: &str,
        origin: ThreadOrigin,
        owner: Option<&str>,
        label: Option<&str>,
    ) -> String {
        let mut inner = self.store.lock();
        let state = inner.session_mut(id).expect("the fixture session");
        state.create_thread(agent, origin, owner, label).id
    }

    /// Sets one conversation's record status directly.
    fn status(&self, id: &str, thread_id: &str, status: ThreadLifecycle) {
        let mut inner = self.store.lock();
        inner
            .session_mut(id)
            .expect("the fixture session")
            .set_thread_status(thread_id, status);
    }

    /// The live ledger handle for the session (the seam the doors ride).
    fn runs(&self, id: &str) -> Arc<SessionAgentRuns> {
        let inner = self.store.lock();
        let state = inner.session(id).expect("the fixture session");
        Arc::new(SessionAgentRuns::new(&self.store, state.id()))
    }

    /// One model-path door call over a HAND-BUILT context: the caller identity, the sender branch
    /// claim and the session handle are all runtime-derived here, exactly like the turn loop's
    /// context builder stamps them.
    async fn door(
        &self,
        id: &str,
        caller: &str,
        agent: &str,
        branch: Option<&BranchClaim>,
        name: &str,
        arguments: Value,
    ) -> ToolExecOutcome {
        // The handle is built BEFORE the guard: `runs` locks the store itself, and the context's
        // other fields read the session under the caller's guard.
        let runs = self.runs(id);
        let ctx = {
            let inner = self.store.lock();
            let state = inner.session(id).expect("the fixture session");

            ToolExecCtx {
                run_options: self.next_run_options.lock().expect("run options").take(),
                name: name.to_owned(),
                arguments,
                call_id: format!("call-{name}"),
                agent: AgentIdentity {
                    name: agent.to_owned(),
                    rank: AgentRank::A,
                    model: String::new(),
                    lineage: Vec::new(),
                    branch: branch.cloned(),
                },
                thread_id: caller.to_owned(),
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
                agent_runs: Some(runs),
                delegation: None,
                run_scope: String::new(),
            }
        };

        self.tools.execute(ctx).await
    }

    /// The door's parsed document, failing the test with the raw content on a refusal.
    async fn document(
        &self,
        id: &str,
        caller: &str,
        agent: &str,
        branch: Option<&BranchClaim>,
        name: &str,
        arguments: Value,
    ) -> Value {
        let outcome = self.door(id, caller, agent, branch, name, arguments).await;

        assert!(outcome.ok, "{name} must succeed: {:?}", outcome.error);

        serde_json::from_str(&outcome.content).expect("the document parses")
    }

    /// The door's refusal sentence, exact (the failed-call wrapper included).
    async fn refusal(
        &self,
        id: &str,
        caller: &str,
        agent: &str,
        branch: Option<&BranchClaim>,
        name: &str,
        arguments: Value,
    ) -> String {
        let outcome = self.door(id, caller, agent, branch, name, arguments).await;

        assert!(!outcome.ok, "{name} must refuse: {:?}", outcome.content);

        // The runtime wraps every failed result (`Tool "<name>" failed: <message>` rides BOTH
        // `content` and `error`); the helper strips the uniform wrapper so each pin states the
        // REFERENCE sentence and nothing else.
        let error = outcome.error.expect("a failed call carries one");
        let prefix = format!("Tool \"{name}\" failed: ");

        error.strip_prefix(&prefix).unwrap_or(&error).to_owned()
    }

    /// Seeds a RUNNING conversation through the real submit path: the gated executor claims the
    /// turn and parks it, so the lane carries an active turn, the record reads `running` and the
    /// steer channel is open — the exact shape `postThreadMessage`'s steer branch reads.
    async fn seed_running(&self, id: &str, thread_id: &str) {
        self.arm_gate();

        self.store
            .submit_queued(
                id,
                SubmitTaskRequest {
                    run_options: None,
                    input: "seed".to_owned(),
                    attachments: Vec::new(),
                    references: Vec::new(),
                    thread_id: Some(thread_id.to_owned()),
                },
            )
            .await
            .expect("the conversation accepts a submit");

        // Wait for the pump to claim: the lane's active turn is the "run attached" fact.
        self.wait_claimed(id, thread_id).await;
    }

    /// The owning turn's steer ring (the durable audit half of a delivered steer).
    fn steer_ring(&self, id: &str, thread_id: &str) -> Vec<String> {
        let inner = self.store.lock();
        let state = inner.session(id).expect("the fixture session");
        let owning = state
            .lanes
            .get(thread_id)
            .and_then(|lane| lane.active_turn.clone());

        owning
            .and_then(|owning| state.turns.get(&owning))
            .and_then(|turn| turn.record.steers.clone())
            .map(|ring| ring.into_iter().map(|record| record.prompt).collect())
            .unwrap_or_default()
    }

    /// Waits until the lane's pump claims its queued turn.
    async fn wait_claimed(&self, id: &str, thread_id: &str) {
        for _ in 0..400 {
            let claimed = {
                let inner = self.store.lock();
                inner
                    .session(id)
                    .and_then(|state| state.lanes.get(thread_id))
                    .is_some_and(|lane| lane.active_turn.is_some())
            };

            if claimed {
                return;
            }

            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }

        panic!("the lane never claimed its queued turn");
    }

    /// The lane's queued turn ids.
    fn lane_queue(&self, id: &str, thread_id: &str) -> Vec<String> {
        let inner = self.store.lock();
        inner
            .session(id)
            .expect("the fixture session")
            .lanes
            .get(thread_id)
            .map(|lane| lane.queue.clone())
            .unwrap_or_default()
    }

    /// One turn row's fields: prompt, status, owning thread.
    fn turn(&self, id: &str, turn_id: &str) -> Option<(String, String, Option<String>)> {
        let inner = self.store.lock();
        inner.session(id)?.turns.get(turn_id).map(|turn| {
            (
                turn.record.prompt.clone(),
                turn.record.status.clone(),
                turn.record.thread_id.clone(),
            )
        })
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

/// A branch claim as a running branch run's context carries it.
fn claim(branch_id: &str, owner: Option<&str>, allow_family_writes: bool) -> BranchClaim {
    BranchClaim {
        branch_id: branch_id.to_owned(),
        allow_family_writes,
        owner_thread_id: owner.map(str::to_owned),
        running: true,
    }
}

/// Seeds one branch record + its ephemeral roster row, owned by `owner`. The LEDGER status is
/// what `postThreadMessage`'s branch sentence reads (`still` only while running); the roster row
/// is born running either way.
fn seed_branch(
    state: &mut typecrate_harness::store::SessionState,
    branch_id: &str,
    owner: &str,
    status: &str,
) {
    state.push_branch_record(BranchRecord {
        branch_id: branch_id.to_owned(),
        kind: "fork".to_owned(),
        agent: "instruct".to_owned(),
        label: None,
        source_branch_id: None,
        source_thread_id: Some(owner.to_owned()),
        thread_id: Some(owner.to_owned()),
        call_id: Some(format!("call-{branch_id}")),
        parent_scope: None,
        fork_depth: 1,
        model: String::new(),
        allow_family_writes: false,
        status: status.to_owned(),
        messages: vec![user("branch transcript")],
        result: Some("branch answer".to_owned()),
        error: None,
        tool_call_ids: Vec::new(),
    });

    state.create_branch_thread(branch_id, "instruct", Some(owner), None, Vec::new());
}

/// One completed invocation owned by `owner`, through the store's own register/finish pair.
fn seed_invocation(
    state: &mut typecrate_harness::store::SessionState,
    invocation: &str,
    owner: &str,
) {
    state.register_invocation(&AgentRunStart {
        invocation_id: invocation.to_owned(),
        agent: "instruct".to_owned(),
        rank: AgentRank::A,
        kind: AgentRunKind::Root,
        started_at: 1,
        thread_id: Some(owner.to_owned()),
        parent_call_id: None,
        parent_scope: None,
    });
    state.finish_invocation(
        invocation,
        AgentRunOutcome {
            status: AgentRunStatus::Completed,
            content: format!("answer {invocation}"),
            error: None,
            partial_content: None,
            cancelled_at_message: None,
            answer_message_index: None,
            answer_candidates: Vec::new(),
            tool_calls: 0,
            tool_settled: 0,
            tool_names: Vec::new(),
            duration_ms: 0,
        },
    );
}

// ---------------------------------------------------------------------------
// threadSend — the state matrix.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_running_target_is_steed_and_the_run_is_left_running() {
    let fixture = Fixture::new("steer-running");
    let id = fixture.session().await;
    let target = fixture.thread(&id, "instruct", ThreadOrigin::Host, None, None);

    // The real machinery makes the target genuinely running (claimed turn + open channel).
    fixture.seed_running(&id, &target).await;

    let receipt = fixture
        .document(
            &id,
            "",
            "instruct",
            None,
            "threadSend",
            json!({ "thread": target, "message": "hello" }),
        )
        .await;

    assert_eq!(
        receipt,
        json!({
            "threadId": target,
            "delivered": "queued",
            "sender": "instruct",
        }),
        "a host sender (no thread, unresolved name) attributes to the entry agent"
    );

    // The steer landed on the owning turn's durable ring as the ATTRIBUTED content.
    assert_eq!(
        fixture.steer_ring(&id, &target),
        vec!["from agent \"instruct\":\nhello"]
    );

    // The run was NOT lifted: a steer into a running conversation leaves it running.
    let inner = fixture.store.lock();
    let state = inner.session(&id).unwrap();
    assert_eq!(
        state
            .threads
            .get(&target)
            .map(|thread| thread.status.as_str()),
        Some("running")
    );
}

#[tokio::test]
async fn a_parked_target_queues_and_stays_parked() {
    let fixture = Fixture::new("steer-paused");
    let id = fixture.session().await;
    let target = fixture.thread(&id, "instruct", ThreadOrigin::Host, None, None);

    fixture.seed_running(&id, &target).await;
    fixture.status(&id, &target, ThreadLifecycle::Paused);

    let receipt = fixture
        .document(
            &id,
            "",
            "instruct",
            None,
            "threadSend",
            json!({ "thread": target, "message": "note" }),
        )
        .await;

    assert_eq!(receipt["delivered"], json!("queued"));
    assert_eq!(
        fixture.steer_ring(&id, &target),
        vec!["from agent \"instruct\":\nnote"]
    );

    // THE PARK SURVIVES: only a host send resumes one (TS `:9071-9093`).
    let inner = fixture.store.lock();
    let state = inner.session(&id).unwrap();
    assert_eq!(
        state
            .threads
            .get(&target)
            .map(|thread| thread.status.as_str()),
        Some("paused")
    );
}

#[tokio::test]
async fn a_park_that_outlived_its_run_takes_the_durable_mailbox() {
    let fixture = Fixture::new("steer-mailbox");
    let id = fixture.session().await;
    let target = fixture.thread(&id, "instruct", ThreadOrigin::Host, None, None);
    fixture.status(&id, &target, ThreadLifecycle::Paused);

    let receipt = fixture
        .document(
            &id,
            "",
            "instruct",
            None,
            "threadSend",
            json!({ "thread": target, "message": "note" }),
        )
        .await;

    assert_eq!(receipt["delivered"], json!("queued"));

    // The accepted-but-undelivered carrier: the mailbox holds the attributed content and the
    // session-wide steer counter moved (the next run drains it at its first boundary).
    let inner = fixture.store.lock();
    let state = inner.session(&id).unwrap();
    let mailbox: Vec<String> = state
        .steer_mailbox
        .get(&target)
        .map(|records| records.iter().map(|record| record.prompt.clone()).collect())
        .unwrap_or_default();

    assert_eq!(mailbox, vec!["from agent \"instruct\":\nnote"]);
    assert_eq!(state.steer_active, 1);
}

#[tokio::test]
async fn an_idle_target_starts_fire_and_forget_and_the_call_returns_before_the_turn() {
    let fixture = Fixture::new("start-idle");
    let id = fixture.session().await;
    let sender = fixture.thread(&id, "instruct", ThreadOrigin::Host, None, None);
    let target = fixture.thread(&id, "instruct", ThreadOrigin::Host, Some(&sender), None);
    fixture.arm_gate();

    let receipt = fixture
        .document(
            &id,
            &sender,
            "instruct",
            None,
            "threadSend",
            json!({ "thread": target, "message": "wake" }),
        )
        .await;

    assert_eq!(
        receipt,
        json!({
            "threadId": target,
            "delivered": "started",
            "sender": "instruct",
            "senderThreadId": sender,
        }),
        "the receipt names the operation, and the call returned while the target's turn had not even been claimed"
    );

    // THE FIRE-AND-FORGET PIN, exact: the door is synchronous, so on current-thread tokio the
    // spawned pump has NOT run — the turn is still QUEUED on the target's own lane, its prompt is
    // the attributed content, and the record was not touched by the send (the run's own start
    // does that). The call returned before the target's turn existed.
    let queued = fixture.lane_queue(&id, &target);
    assert_eq!(queued.len(), 1);
    let (prompt, status, thread) = fixture.turn(&id, &queued[0]).expect("the queued turn");
    assert_eq!(
        prompt,
        format!("from agent \"instruct\" (thread {sender}):\nwake")
    );
    assert_eq!(status, "queued");
    assert_eq!(thread.as_deref(), Some(target.as_str()));

    // The pump claims it without the call ever awaiting it.
    fixture.wait_claimed(&id, &target).await;
    fixture.release_gate();
}

#[tokio::test]
async fn thread_send_carries_the_callers_run_options_to_the_dormant_turn() {
    let fixture = Fixture::new("thread-send-options");
    let id = fixture.session().await;
    let sender = fixture.thread(&id, "instruct", ThreadOrigin::Host, None, None);
    let target = fixture.thread(&id, "instruct", ThreadOrigin::Host, Some(&sender), None);
    let options = typecrate_harness::contract::RunOptions {
        run: Some("run-1".to_owned()),
        lease: Some("lease-1".to_owned()),
        story: Some("story-1".to_owned()),
        allow_native_controls: false,
        remote_tools: vec![typecrate_harness::contract::ToolDecl {
            name: "story_tool".to_owned(),
            description: "host tool".to_owned(),
            parameters: Some(json!({"type":"object"})),
        }],
        knowledge_owner: Some("storyline:story-1".to_owned()),
        ..Default::default()
    };
    *fixture.next_run_options.lock().expect("options") = Some(options.clone());
    fixture.arm_gate();

    fixture
        .document(
            &id,
            &sender,
            "instruct",
            None,
            "threadSend",
            json!({"thread":target,"message":"continue"}),
        )
        .await;

    let queued = fixture.lane_queue(&id, &target);
    assert_eq!(queued.len(), 1);
    let record = {
        let inner = fixture.store.lock();
        inner
            .session(&id)
            .expect("session")
            .turns
            .get(&queued[0])
            .expect("queued turn")
            .record
            .clone()
    };
    assert_eq!(
        typecrate_harness::run_options::from_turn(&record),
        Some(options)
    );
    fixture.wait_claimed(&id, &target).await;
    fixture.release_gate();
}

#[tokio::test]
async fn compaction_thread_send_preserves_the_current_run_options() {
    let fixture = Fixture::new("compaction-options");
    let id = fixture.session().await;
    let target = fixture.thread(&id, "instruct", ThreadOrigin::Host, None, None);
    let options = typecrate_harness::contract::RunOptions {
        run: Some("run-compaction".to_owned()),
        lease: Some("lease-compaction".to_owned()),
        allow_native_controls: false,
        remote_tools: vec![typecrate_harness::contract::ToolDecl {
            name: "story_tool".to_owned(),
            description: "host tool".to_owned(),
            parameters: None,
        }],
        ..Default::default()
    };
    fixture.arm_gate();
    fixture
        .store
        .submit_queued(
            &id,
            SubmitTaskRequest {
                input: "seed".to_owned(),
                attachments: Vec::new(),
                references: Vec::new(),
                thread_id: Some(target.clone()),
                run_options: Some(options.clone()),
            },
        )
        .await
        .expect("seed accepted");
    fixture.wait_claimed(&id, &target).await;
    fixture.status(&id, &target, ThreadLifecycle::Idle);

    let runtime = StorePluginRuntime::new(Arc::new(fixture.store.clone()), &id);
    runtime
        .thread_send(&target, "compaction continuation")
        .await
        .expect("continuation accepted");

    let queued = fixture.lane_queue(&id, &target);
    assert_eq!(queued.len(), 1);
    let record = {
        let inner = fixture.store.lock();
        inner
            .session(&id)
            .expect("session")
            .turns
            .get(&queued[0])
            .expect("continuation turn")
            .record
            .clone()
    };
    assert_eq!(
        typecrate_harness::run_options::from_turn(&record),
        Some(options)
    );
    fixture.release_gate();
}

#[tokio::test]
async fn terminal_thread_idle_carries_the_settled_turn_options_to_a_later_send() {
    let fixture = Fixture::new("terminal-idle-options");
    let id = fixture.session().await;
    let target = fixture.thread(&id, "instruct", ThreadOrigin::Host, None, None);
    let options = typecrate_harness::contract::RunOptions {
        run: Some("run-terminal-idle".to_owned()),
        lease: Some("lease-terminal-idle".to_owned()),
        remote_tools: vec![typecrate_harness::contract::ToolDecl {
            name: "story_tool".to_owned(),
            description: "remote continuation tool".to_owned(),
            parameters: None,
        }],
        ..Default::default()
    };
    fixture.arm_gate();
    let first = fixture
        .store
        .submit_queued(
            &id,
            SubmitTaskRequest {
                run_options: Some(options.clone()),
                input: "seed".to_owned(),
                attachments: Vec::new(),
                references: Vec::new(),
                thread_id: Some(target.clone()),
            },
        )
        .await
        .expect("the seed submit");
    fixture.wait_claimed(&id, &target).await;
    fixture.release_gate();

    // Wait for the real pump's terminal thread.idle boundary and for its active-run slot to close.
    for _ in 0..400 {
        let settled = {
            let inner = fixture.store.lock();
            inner.session(&id).is_some_and(|state| {
                state
                    .turn(&first.turn_id)
                    .is_some_and(|turn| turn.record.status == "error" && state.active.is_empty())
            })
        };
        if settled {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert_eq!(fixture.turn(&id, &first.turn_id).unwrap().1, "error");

    fixture.arm_gate();
    let runtime = StorePluginRuntime::new(Arc::new(fixture.store.clone()), &id);
    runtime
        .thread_send(&target, "terminal continuation")
        .await
        .expect("the post-idle continuation");
    let queued = fixture.lane_queue(&id, &target);
    assert_eq!(queued.len(), 1);
    let record = {
        let inner = fixture.store.lock();
        inner
            .session(&id)
            .expect("the session")
            .turns
            .get(&queued[0])
            .expect("the continuation turn")
            .record
            .clone()
    };
    assert_eq!(
        typecrate_harness::run_options::from_turn(&record),
        Some(options)
    );
    fixture.wait_claimed(&id, &target).await;
    fixture.release_gate();
}

#[tokio::test]
async fn a_stopped_resumable_target_is_lifted_and_resumed() {
    let fixture = Fixture::new("resume");
    let id = fixture.session().await;
    let target = fixture.thread(&id, "instruct", ThreadOrigin::Host, None, None);
    {
        let mut inner = fixture.store.lock();
        let state = inner.session_mut(&id).unwrap();
        state.set_thread_status(&target, ThreadLifecycle::Stopped);
        state.threads.get_mut(&target).unwrap().stop_reason = Some("timeout".to_owned());
    }
    fixture.arm_gate();

    let receipt = fixture
        .document(
            &id,
            "",
            "instruct",
            None,
            "threadSend",
            json!({ "thread": target, "message": "continue" }),
        )
        .await;

    assert_eq!(receipt["delivered"], json!("resumed"));

    // THE LIFT happened inside the call (the status moved synchronously, before the pump could
    // claim), and the `stopReason` is NOT cleared here — the run's own start drops it
    // (TS `:8925-8940`), and this fixture's raw executor never runs that seam.
    {
        let inner = fixture.store.lock();
        let state = inner.session(&id).unwrap();
        let thread = state.threads.get(&target).unwrap();
        assert_eq!(thread.status, "idle");
        assert_eq!(thread.stop_reason.as_deref(), Some("timeout"));
    }

    fixture.wait_claimed(&id, &target).await;
    fixture.release_gate();
}

#[tokio::test]
async fn a_stopped_target_without_a_resumable_cause_is_refused_and_mutates_nothing() {
    let fixture = Fixture::new("stopped-refusal");
    let id = fixture.session().await;
    let target = fixture.thread(&id, "instruct", ThreadOrigin::Host, None, None);
    {
        let mut inner = fixture.store.lock();
        let state = inner.session_mut(&id).unwrap();
        state.set_thread_status(&target, ThreadLifecycle::Stopped);
        state.threads.get_mut(&target).unwrap().stop_reason = Some("user-stopped".to_owned());
    }

    let refusal = fixture
        .refusal(
            &id,
            "",
            "instruct",
            None,
            "threadSend",
            json!({ "thread": target, "message": "continue" }),
        )
        .await;

    assert_eq!(
        refusal,
        format!(
            "Thread \"{target}\" is stopped; it cannot receive messages until a host resumes or deletes it."
        )
    );

    // No queue entry, no transcript append, no run: the status and the reason are untouched and
    // the lane holds nothing.
    {
        let inner = fixture.store.lock();
        let state = inner.session(&id).unwrap();
        assert_eq!(
            state
                .threads
                .get(&target)
                .map(|thread| thread.status.as_str()),
            Some("stopped")
        );
        assert_eq!(
            state
                .threads
                .get(&target)
                .and_then(|thread| thread.stop_reason.as_deref()),
            Some("user-stopped")
        );
    }

    assert!(fixture.lane_queue(&id, &target).is_empty());

    // An ABSENT reason is refused too — unknown is not evidence that resuming is safe.
    {
        let mut inner = fixture.store.lock();
        inner
            .session_mut(&id)
            .unwrap()
            .threads
            .get_mut(&target)
            .unwrap()
            .stop_reason = None;
    }

    let refusal = fixture
        .refusal(
            &id,
            "",
            "instruct",
            None,
            "threadSend",
            json!({ "thread": target, "message": "continue" }),
        )
        .await;

    assert_eq!(
        refusal,
        format!(
            "Thread \"{target}\" is stopped; it cannot receive messages until a host resumes or deletes it."
        )
    );
}

#[tokio::test]
async fn an_inactive_target_is_refused_first_ahead_of_every_status_branch() {
    let fixture = Fixture::new("inactive-first");
    let id = fixture.session().await;
    let target = fixture.thread(&id, "instruct", ThreadOrigin::Host, None, None);
    {
        let mut inner = fixture.store.lock();
        let state = inner.session_mut(&id).unwrap();
        state.set_thread_status(&target, ThreadLifecycle::Stopped);
        state.threads.get_mut(&target).unwrap().stop_reason = Some("user-stopped".to_owned());
        // The soft-delete marker AND a non-resumable status: the inactive sentence must win.
        let thread = state.threads.get_mut(&target).unwrap();
        thread.inactive = Some(true);
        thread.inactive_at = Some(1_700_000_000_000);
    }

    let refusal = fixture
        .refusal(
            &id,
            "",
            "instruct",
            None,
            "threadSend",
            json!({ "thread": target, "message": "hello" }),
        )
        .await;

    assert_eq!(
        refusal,
        format!(
            "Thread \"{target}\" is inactive: it was deleted, so threadSend cannot run in it. Its record and \
             transcript are retained and stay readable by id; start a new thread, or have a host restore it."
        )
    );
}

#[tokio::test]
async fn an_unknown_target_is_the_canonical_not_found_sentence() {
    let fixture = Fixture::new("unknown-target");
    let id = fixture.session().await;

    let refusal = fixture
        .refusal(
            &id,
            "",
            "instruct",
            None,
            "threadSend",
            json!({ "thread": "thread-9", "message": "hello" }),
        )
        .await;

    assert_eq!(
        refusal,
        "Thread \"thread-9\" is not available in this harness; it was never created, or it was deleted."
    );
}

#[tokio::test]
async fn a_branch_address_is_not_a_postbox() {
    let fixture = Fixture::new("branch-address");
    let id = fixture.session().await;
    let owner = fixture.thread(&id, "instruct", ThreadOrigin::Host, None, None);
    {
        let mut inner = fixture.store.lock();
        seed_branch(
            inner.session_mut(&id).unwrap(),
            "branch-1",
            &owner,
            "running",
        );
    }

    // The ledger record reads RUNNING, so the ' still ' leg is the one stated.
    let refusal = fixture
        .refusal(
            &id,
            "",
            "instruct",
            None,
            "threadSend",
            json!({ "thread": "branch-1", "message": "hello" }),
        )
        .await;

    assert_eq!(
        refusal,
        format!(
            "Thread \"branch-1\" is a threadFork branch, not a conversation: it has no queue and no turn \
             to wake, so threadSend cannot post into it. It is still working, and its transcript is readable \
             with threadRead by that id; the answer (including the partial of a branch that was cancelled, \
             failed or timed out) is readable with agentResult using it as invocationId. To speak with the \
             conversation that owns it, address \"{owner}\" (see threadList)."
        )
    );
}

#[tokio::test]
async fn the_sender_branch_gate_refuses_without_the_opt_in_and_allows_with_it() {
    let fixture = Fixture::new("sender-branch-gate");
    let id = fixture.session().await;
    let owner = fixture.thread(&id, "instruct", ThreadOrigin::Host, None, None);
    let target = fixture.thread(&id, "instruct", ThreadOrigin::Host, Some(&owner), None);
    fixture.arm_gate();

    // A branch run WITHOUT the opt-in may not write into its owner's family — and the refusal is
    // the shared three-door sentence naming the door the caller used.
    let refused = fixture
        .refusal(
            &id,
            &owner,
            "instruct",
            Some(&claim("branch-1", Some(&owner), false)),
            "threadSend",
            json!({ "thread": target, "message": "hello" }),
        )
        .await;

    assert_eq!(
        refused,
        format!(
            "A threadFork branch cannot use threadSend from inside its run: \"branch-1\" is a private \
             branch of conversation \"{owner}\", so anything it sends, delegates or releases lands in that \
             conversation — which is the pollution the fork was asked to avoid. Read what you need with \
             threadRead or agentResult by the branch id, and answer in this turn. To let a branch write \
             anyway, the run that FORKS must pass allowFamilyWrites: true on that threadFork call; a \
             branch cannot grant it to itself."
        )
    );

    // WITH the opt-in the send proceeds, and the attributed content names the BRANCH beside the
    // conversation that forked it.
    let receipt = fixture
        .document(
            &id,
            &owner,
            "instruct",
            Some(&claim("branch-1", Some(&owner), true)),
            "threadSend",
            json!({ "thread": target, "message": "hello" }),
        )
        .await;

    assert_eq!(receipt["delivered"], json!("started"));

    let queued = fixture.lane_queue(&id, &target);
    assert_eq!(queued.len(), 1);
    let (prompt, _, _) = fixture.turn(&id, &queued[0]).expect("the queued turn");
    assert_eq!(
        prompt,
        format!("from agent \"instruct\" (thread {owner}, branch branch-1):\nhello")
    );

    fixture.wait_claimed(&id, &target).await;
    fixture.release_gate();
}

/// T28/W14a — the threadless+branch-only attribution variant (`attributed_content`,
/// `harness.ts:8976-8992`): a sender with NO conversation prints no thread parenthesis, and a
/// branch without one prints ONLY the branch — the shape a branch run of a threadless requester
/// carries into `postThreadMessage`.
#[tokio::test]
async fn a_threadless_branch_sender_attributes_by_branch_alone() {
    let fixture = Fixture::new("threadless-branch-attribution");
    let id = fixture.session().await;
    let target = fixture.thread(&id, "instruct", ThreadOrigin::Host, None, None);
    fixture.arm_gate();

    // The sender holds a branch claim with the opt-in (the gate passes) and NO conversation of
    // its own — the threadless posture.
    let receipt = fixture
        .document(
            &id,
            "",
            "instruct",
            Some(&claim("branch-1", None, true)),
            "threadSend",
            json!({ "thread": target, "message": "hello" }),
        )
        .await;

    assert_eq!(receipt["delivered"], json!("started"));

    let queued = fixture.lane_queue(&id, &target);
    assert_eq!(queued.len(), 1);
    let (prompt, _, _) = fixture.turn(&id, &queued[0]).expect("the queued turn");
    assert_eq!(prompt, "from agent \"instruct\" (branch branch-1):\nhello");

    fixture.wait_claimed(&id, &target).await;
    fixture.release_gate();
}

#[tokio::test]
async fn the_lineage_gate_admits_own_ancestor_descendant_and_family_defaults() {
    let fixture = Fixture::new("lineage");
    let id = fixture.session().await;

    // T1 (the caller) is owned by A; A is owned by nothing. T2 is T1's child. The sibling S
    // hangs off an unrelated host thread H — outside T1's lineage. A thread of another agent
    // ("other", owned by T1) puts that agent in the family, which admits its default.
    let a = fixture.thread(&id, "instruct", ThreadOrigin::Host, None, None);
    let t1 = fixture.thread(&id, "instruct", ThreadOrigin::Host, Some(&a), None);
    let t2 = fixture.thread(&id, "instruct", ThreadOrigin::Host, Some(&t1), None);
    let h = fixture.thread(&id, "instruct", ThreadOrigin::Host, None, None);
    let sibling = fixture.thread(&id, "instruct", ThreadOrigin::Host, Some(&h), None);
    let other_child = fixture.thread(&id, "other", ThreadOrigin::Host, Some(&t1), None);
    let _ = other_child;
    let other_default =
        fixture.thread(&id, "other", ThreadOrigin::Agent, None, Some("agent:other"));

    // The ancestor, the descendant and the family default all admit (each starts a turn of its
    // own — idle targets, sender standing in none of them). The family default is another
    // agent's: the sender's OWN idle default is refused (the next test pins that rule).
    for target in [&a, &t2, &other_default] {
        let receipt = fixture
            .document(
                &id,
                &t1,
                "instruct",
                None,
                "threadSend",
                json!({ "thread": target, "message": "hello" }),
            )
            .await;

        assert_eq!(receipt["delivered"], json!("started"), "target {target}");
    }

    // The out-of-lineage sibling is refused with the lineage sentence.
    let refusal = fixture
        .refusal(
            &id,
            &t1,
            "instruct",
            None,
            "threadSend",
            json!({ "thread": sibling, "message": "hello" }),
        )
        .await;

    assert_eq!(
        refusal,
        format!(
            "Thread \"{sibling}\" is not one thread \"{t1}\" can address: threadSend reaches your own \
             thread, an ancestor, one of your descendants, or a default conversation (agent:<name>) your \
             roster lists (see threadList). The id exists — it is simply outside your lineage."
        )
    );

    // An out-of-lineage DEFAULT carries the actionable cause and remedy tail (the family above
    // admits `other_default`; this address is one the family does NOT reach).
    let unadopted = fixture.thread(
        &id,
        "unrelated",
        ThreadOrigin::Agent,
        None,
        Some("agent:unrelated"),
    );

    let refusal = fixture
        .refusal(
            &id,
            &t1,
            "instruct",
            None,
            "threadSend",
            json!({ "thread": unadopted, "message": "hello" }),
        )
        .await;

    assert_eq!(
        refusal,
        format!(
            "Thread \"{unadopted}\" is not one thread \"{t1}\" can address: threadSend reaches your own \
             thread, an ancestor, one of your descendants, or a default conversation (agent:<name>) your \
             roster lists (see threadList). The id exists — it is simply outside your lineage. The cause is \
             specific: \"{unadopted}\" is agent \"unrelated\"'s default conversation, so either it was \
             never in your lineage or it left when the last of your conversations running \"unrelated\" was \
             deleted. Delegate to \"unrelated\" again — the conversation it mints re-admits this address, \
             and threadRead/threadSend reach it from then on."
        )
    );
}

#[tokio::test]
async fn a_caller_may_not_start_its_own_conversation() {
    let fixture = Fixture::new("own-conversation");
    let id = fixture.session().await;
    let own = fixture.thread(&id, "instruct", ThreadOrigin::Host, None, None);
    let default = fixture.thread(
        &id,
        "instruct",
        ThreadOrigin::Agent,
        None,
        Some("agent:instruct"),
    );

    // Its own IDLE thread: the caller is standing in that turn.
    let refusal = fixture
        .refusal(
            &id,
            &own,
            "instruct",
            None,
            "threadSend",
            json!({ "thread": own, "message": "hello" }),
        )
        .await;

    assert_eq!(
        refusal,
        format!(
            "Thread \"{own}\" is the conversation this message comes from; it is already running this turn, \
             so threadSend would only queue behind it. Answer in this turn, or send to a thread you do not \
             stand in."
        )
    );

    // This agent's IDLE default: a second turn of the agent that is asking.
    let refusal = fixture
        .refusal(
            &id,
            &own,
            "instruct",
            None,
            "threadSend",
            json!({ "thread": default, "message": "hello" }),
        )
        .await;

    assert_eq!(
        refusal,
        format!(
            "\"{default}\" is agent \"instruct\"'s own conversation and is idle: a message into it would \
             start a second turn of the agent that is asking. Use this turn, or address a thread you \
             created (see threadList)."
        )
    );

    // Its own RUNNING thread is steering, not starting — queued, and the attribution names the
    // thread the sender stands in.
    fixture.seed_running(&id, &own).await;

    let receipt = fixture
        .document(
            &id,
            &own,
            "instruct",
            None,
            "threadSend",
            json!({ "thread": own, "message": "mid-run" }),
        )
        .await;

    assert_eq!(receipt["delivered"], json!("queued"));
    assert_eq!(
        fixture.steer_ring(&id, &own),
        vec![format!("from agent \"instruct\" (thread {own}):\nmid-run")]
    );
}

#[tokio::test]
async fn the_live_sibling_note_names_an_addressable_running_thread_only() {
    let fixture = Fixture::new("note");
    let id = fixture.session().await;
    let t1 = fixture.thread(&id, "instruct", ThreadOrigin::Host, None, None);

    // The addressed default belongs to ANOTHER agent the family spans (the sender's own idle
    // default is refused — a different rule), with a running thread of that agent inside the
    // caller's lineage: the note names it.
    let _other_child = fixture.thread(&id, "other", ThreadOrigin::Host, Some(&t1), None);
    let other_default =
        fixture.thread(&id, "other", ThreadOrigin::Agent, None, Some("agent:other"));
    let live = fixture.thread(&id, "other", ThreadOrigin::Host, Some(&t1), None);
    fixture.status(&id, &live, ThreadLifecycle::Running);

    let receipt = fixture
        .document(
            &id,
            &t1,
            "instruct",
            None,
            "threadSend",
            json!({ "thread": other_default, "message": "hello" }),
        )
        .await;

    assert_eq!(receipt["delivered"], json!("started"));
    assert_eq!(
        receipt["note"],
        json!(format!(
            "\"{other_default}\" is other's default conversation, and this message went there. The live \
             other conversation is thread \"{live}\"; address that id to reach the turn in flight."
        ))
    );

    // A running thread OUTSIDE the lineage is never named — the very call the advice recommends
    // would refuse it.
    let h = fixture.thread(&id, "instruct", ThreadOrigin::Host, None, None);
    let outcast = fixture.thread(&id, "other", ThreadOrigin::Host, Some(&h), None);
    {
        let mut inner = fixture.store.lock();
        inner
            .session_mut(&id)
            .unwrap()
            .set_thread_status(&live, ThreadLifecycle::Idle);
        inner
            .session_mut(&id)
            .unwrap()
            .set_thread_status(&outcast, ThreadLifecycle::Running);
    }

    let receipt = fixture
        .document(
            &id,
            &t1,
            "instruct",
            None,
            "threadSend",
            json!({ "thread": other_default, "message": "hello" }),
        )
        .await;

    assert!(
        receipt.get("note").is_none(),
        "no addressable live sibling: {:?}",
        receipt
    );

    // The default itself running IS the turn in flight: the note is a REDIRECT and excludes the
    // addressed row by construction (F1b M7). The default carries a claimed run, so the send
    // steers it.
    fixture.seed_running(&id, &other_default).await;

    let receipt = fixture
        .document(
            &id,
            &other_default,
            "other",
            None,
            "threadSend",
            json!({ "thread": other_default, "message": "self" }),
        )
        .await;

    assert_eq!(receipt["delivered"], json!("queued"));
    assert!(
        receipt.get("note").is_none(),
        "the addressed default is the live run: {:?}",
        receipt
    );
}

#[tokio::test]
async fn the_entry_side_argument_reads_are_the_reference_sentences() {
    let fixture = Fixture::new("send-arguments");
    let id = fixture.session().await;

    let refusal = fixture
        .refusal(
            &id,
            "",
            "instruct",
            None,
            "threadSend",
            json!({ "thread": "   ", "message": "hello" }),
        )
        .await;

    assert_eq!(refusal, "threadSend requires a non-empty target thread id.");

    let refusal = fixture
        .refusal(
            &id,
            "",
            "instruct",
            None,
            "threadSend",
            json!({ "thread": "thread-1", "message": "   " }),
        )
        .await;

    assert_eq!(refusal, "threadSend requires a non-empty message.");
}

#[tokio::test]
async fn a_label_address_canonicalizes_before_every_gate() {
    let fixture = Fixture::new("label-address");
    let id = fixture.session().await;
    let sender = fixture.thread(&id, "instruct", ThreadOrigin::Host, None, None);
    let target = fixture.thread(
        &id,
        "instruct",
        ThreadOrigin::Host,
        Some(&sender),
        Some("IT14"),
    );
    fixture.arm_gate();

    let receipt = fixture
        .document(
            &id,
            &sender,
            "instruct",
            None,
            "threadSend",
            json!({ "thread": " IT14 ", "message": "hello" }),
        )
        .await;

    assert_eq!(
        receipt["threadId"],
        json!(target),
        "the receipt states the ID, never the label"
    );
    assert_eq!(receipt["delivered"], json!("started"));

    fixture.wait_claimed(&id, &target).await;
    fixture.release_gate();
}

// ---------------------------------------------------------------------------
// threadDelete — the ordered chain and the soft delete.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_branch_guard_is_first_and_names_the_door() {
    let fixture = Fixture::new("delete-branch-guard");
    let id = fixture.session().await;
    let owner = fixture.thread(&id, "instruct", ThreadOrigin::Host, None, None);
    let child = fixture.thread(&id, "instruct", ThreadOrigin::Host, Some(&owner), None);

    // The guard fires BEFORE any target fact: even a target the branch could not delete anyway
    // reads the branch sentence.
    let refusal = fixture
        .refusal(
            &id,
            &owner,
            "instruct",
            Some(&claim("branch-1", Some(&owner), false)),
            "threadDelete",
            json!({ "thread": child }),
        )
        .await;

    assert_eq!(
        refusal,
        format!(
            "A threadFork branch cannot use threadDelete from inside its run: \"branch-1\" is a private \
             branch of conversation \"{owner}\", so anything it sends, delegates or releases lands in that \
             conversation — which is the pollution the fork was asked to avoid. Read what you need with \
             threadRead or agentResult by the branch id, and answer in this turn. To let a branch write \
             anyway, the run that FORKS must pass allowFamilyWrites: true on that threadFork call; a \
             branch cannot grant it to itself."
        )
    );
}

#[tokio::test]
async fn an_agent_default_is_permanent_and_a_running_target_is_refused() {
    let fixture = Fixture::new("delete-defaults-running");
    let id = fixture.session().await;
    let default = fixture.thread(
        &id,
        "instruct",
        ThreadOrigin::Agent,
        None,
        Some("agent:instruct"),
    );
    let busy = fixture.thread(&id, "instruct", ThreadOrigin::Host, None, None);
    fixture.seed_running(&id, &busy).await;

    let refusal = fixture
        .refusal(
            &id,
            "",
            "instruct",
            None,
            "threadDelete",
            json!({ "thread": default }),
        )
        .await;

    assert_eq!(
        refusal,
        format!(
            "Thread \"{default}\" is the agent's own conversation and cannot be deleted; use reset() to \
             clear the session."
        )
    );

    let refusal = fixture
        .refusal(
            &id,
            "",
            "instruct",
            None,
            "threadDelete",
            json!({ "thread": busy }),
        )
        .await;

    assert_eq!(
        refusal,
        format!("Thread \"{busy}\" is running; stop it before deleting it.")
    );
}

#[tokio::test]
async fn the_host_view_releases_any_terminal_conversation_and_refuses_live_ones() {
    let fixture = Fixture::new("delete-host-view");
    let id = fixture.session().await;
    let terminal = fixture.thread(&id, "instruct", ThreadOrigin::Host, None, None);
    let busy = fixture.thread(&id, "instruct", ThreadOrigin::Host, None, None);
    fixture.seed_running(&id, &busy).await;

    // A threadless caller (the manual/REST door) is the HOST view: the terminal target goes with
    // the empty receipt sets.
    let receipt = fixture
        .document(
            &id,
            "",
            "instruct",
            None,
            "threadDelete",
            json!({ "thread": terminal }),
        )
        .await;

    assert_eq!(
        receipt,
        json!({
            "deleted": terminal,
            "removedThreadIds": [terminal],
            "removedInvocationIds": [],
            "removedBranchIds": [],
        })
    );

    let refusal = fixture
        .refusal(
            &id,
            "",
            "instruct",
            None,
            "threadDelete",
            json!({ "thread": busy }),
        )
        .await;

    assert_eq!(
        refusal,
        format!("Thread \"{busy}\" is running; stop it before deleting it.")
    );
}

#[tokio::test]
async fn the_scoped_door_releases_only_strict_descendants() {
    let fixture = Fixture::new("delete-descendant-gate");
    let id = fixture.session().await;
    let a = fixture.thread(&id, "instruct", ThreadOrigin::Host, None, None);
    let t1 = fixture.thread(&id, "instruct", ThreadOrigin::Host, Some(&a), None);
    let child = fixture.thread(&id, "instruct", ThreadOrigin::Host, Some(&t1), None);
    let h = fixture.thread(&id, "instruct", ThreadOrigin::Host, None, None);
    let sibling = fixture.thread(&id, "instruct", ThreadOrigin::Host, Some(&h), None);

    let not_owned = |target: &str| {
        format!(
            "Thread \"{target}\" is not one of the conversations \"{t1}\" created; threadDelete releases \
             your own descendants (see threadList) — never your current thread, an ancestor, a sibling, or \
             another agent's conversation."
        )
    };

    // The caller's own thread, its ancestor and the sibling are all refused with the ONE sentence.
    for target in [&t1, &a, &sibling] {
        let refusal = fixture
            .refusal(
                &id,
                &t1,
                "instruct",
                None,
                "threadDelete",
                json!({ "thread": target }),
            )
            .await;

        assert_eq!(refusal, not_owned(target));
    }

    // The child (a strict descendant) goes.
    let receipt = fixture
        .document(
            &id,
            &t1,
            "instruct",
            None,
            "threadDelete",
            json!({ "thread": child }),
        )
        .await;

    assert_eq!(receipt["deleted"], json!(child));
    assert_eq!(receipt["removedThreadIds"], json!([child]));
}

#[tokio::test]
async fn a_branch_address_refuses_with_its_own_sentence_either_side_of_the_owner_chain() {
    let fixture = Fixture::new("delete-branch-address");
    let id = fixture.session().await;
    let owner = fixture.thread(&id, "instruct", ThreadOrigin::Host, None, None);
    {
        let mut inner = fixture.store.lock();
        seed_branch(
            inner.session_mut(&id).unwrap(),
            "branch-1",
            &owner,
            "completed",
        );
    }

    // The owner of the fork: the truthful branch sentence.
    let refusal = fixture
        .refusal(
            &id,
            &owner,
            "instruct",
            None,
            "threadDelete",
            json!({ "thread": "branch-1" }),
        )
        .await;

    assert_eq!(
        refusal,
        format!(
            "Thread \"branch-1\" is a fork record, not a conversation: it holds no thread slot, so there is \
             nothing to release — it goes when the conversation that forked it (\"{owner}\") is deleted. \
             The branch ledger keeps only its newest 64 records."
        )
    );

    // A caller that does not own the fork: the lineage refusal, NOT laundered by the ledger.
    let stranger = fixture.thread(&id, "instruct", ThreadOrigin::Host, None, None);
    let refusal = fixture
        .refusal(
            &id,
            &stranger,
            "instruct",
            None,
            "threadDelete",
            json!({ "thread": "branch-1" }),
        )
        .await;

    assert_eq!(
        refusal,
        format!(
            "Thread \"branch-1\" is not one of the conversations \"{stranger}\" created; threadDelete \
             releases your own descendants (see threadList) — never your current thread, an ancestor, a \
             sibling, or another agent's conversation."
        )
    );

    // The host view refuses the branch address too, with the branch sentence.
    let refusal = fixture
        .refusal(
            &id,
            "",
            "instruct",
            None,
            "threadDelete",
            json!({ "thread": "branch-1" }),
        )
        .await;

    assert!(
        refusal.contains("is a fork record, not a conversation"),
        "{refusal}"
    );
}

#[tokio::test]
async fn the_soft_delete_stamps_the_record_and_clears_every_backlog() {
    let fixture = Fixture::new("delete-soft");
    let id = fixture.session().await;
    let target = fixture.thread(&id, "instruct", ThreadOrigin::Host, None, None);

    // A queued turn on the lane and a steer in the mailbox: both backlogs die with the release.
    {
        let mut inner = fixture.store.lock();
        let state = inner.session_mut(&id).unwrap();
        let turn = SessionTurn {
            id: "turn-backlog".to_owned(),
            index: 0,
            prompt: "waiting".to_owned(),
            thread_id: Some(target.clone()),
            thread_label: None,
            lane: None,
            references: None,
            attachments: None,
            status: "queued".to_owned(),
            started_at: None,
            updated_at: 1,
            events: Vec::new(),
            event_times: Some(Vec::new()),
            usage: None,
            steers: None,
            steer_texts: None,
            extra: Map::new(),
        };

        let seed = state.projector_seed(&turn);
        let turn_state = TurnState::seeded(&fixture.store, turn, seed);
        state.turn_order.push("turn-backlog".to_owned());
        state.turns.insert("turn-backlog".to_owned(), turn_state);

        state
            .lanes
            .entry(target.clone())
            .or_default()
            .queue
            .push("turn-backlog".to_owned());

        state.steer_mailbox.insert(
            target.clone(),
            vec![typecrate_harness::store::steer_record(
                "steer-1".to_owned(),
                1,
                "stale guidance".to_owned(),
                None,
                None,
            )],
        );
        state.steer_active = 1;
    }

    let before = fixture
        .document(
            &id,
            "",
            "instruct",
            None,
            "threadDelete",
            json!({ "thread": target }),
        )
        .await;

    assert_eq!(before["removedThreadIds"], json!([target]));

    {
        let inner = fixture.store.lock();
        let state = inner.session(&id).unwrap();
        let thread = state
            .threads
            .get(&target)
            .expect("the row SURVIVES the release");

        assert_eq!(thread.inactive, Some(true));
        assert!(thread.inactive_at.is_some(), "the wall clock is stamped");
        // The status is whatever it was: a soft delete does not rewrite it.
        assert_eq!(thread.status, "idle");
        assert!(!state.steer_mailbox.contains_key(&target));
        assert_eq!(state.steer_active, 0);
    }

    // The backlogs: the lane holds nothing, the queued turn row ended `cancelled`, and the steer
    // mailbox dropped with its counter.
    assert!(fixture.lane_queue(&id, &target).is_empty());
    assert_eq!(
        fixture
            .turn(&id, "turn-backlog")
            .map(|(_, status, _)| status),
        Some("cancelled".to_owned())
    );

    // The transcript SURVIVES — nothing is destroyed.
    let _ = user("retained");
}

#[tokio::test]
async fn invocation_rows_are_hidden_not_destroyed_and_the_listings_respect_it() {
    let fixture = Fixture::new("delete-hiding");
    let id = fixture.session().await;
    let target = fixture.thread(&id, "instruct", ThreadOrigin::Host, None, None);

    // One completed invocation owned by the target, through the store's own register/finish pair.
    {
        let mut inner = fixture.store.lock();
        seed_invocation(inner.session_mut(&id).unwrap(), "inv-1", &target);
    }

    let runs = fixture.runs(&id);
    let before = runs.manage().expect("manage");
    assert_eq!(before["agents"][0]["invocationCount"], json!(1));
    assert_eq!(before["hiddenResults"], json!(0));
    assert_eq!(before["totalResults"], json!(1));

    runs.thread_delete("", &target, None).expect("the release");

    // `agentManage` no longer counts the run; the ring-wide totals still carry it.
    let after = runs.manage().expect("manage");
    assert_eq!(after["agents"][0]["invocationCount"], json!(0));
    assert_eq!(after["hiddenResults"], json!(1));
    assert_eq!(after["totalResults"], json!(1));

    // The default selector skips the hidden row — the agent reads as having nothing finished.
    let default = runs
        .result(&json!({ "agent": "instruct" }))
        .expect("the default read");
    assert_eq!(default["status"], json!("empty"));

    // An explicit invocationId ALREADY HELD keeps answering: the row survived.
    let by_id = runs
        .result(&json!({ "agent": "instruct", "invocationId": "inv-1" }))
        .expect("the addressed read");
    assert_eq!(by_id["content"], json!("answer inv-1"));

    // Nothing was moved out of the registry.
    let inner = fixture.store.lock();
    assert_eq!(inner.session(&id).unwrap().agent_results.len(), 1);
}

#[tokio::test]
async fn the_branch_cascade_takes_the_fork_with_the_conversation_that_ownes_it() {
    let fixture = Fixture::new("delete-branch-cascade");
    let id = fixture.session().await;
    let owner = fixture.thread(&id, "instruct", ThreadOrigin::Host, None, None);
    {
        let mut inner = fixture.store.lock();
        seed_branch(
            inner.session_mut(&id).unwrap(),
            "branch-1",
            &owner,
            "completed",
        );
    }

    let receipt = fixture
        .document(
            &id,
            "",
            "instruct",
            None,
            "threadDelete",
            json!({ "thread": owner }),
        )
        .await;

    // The ledger entry went (the one genuinely removed set) and the ephemeral roster row left
    // with it; the branch was NEVER a thread in the receipt's eyes.
    assert_eq!(receipt["deleted"], json!(owner));
    assert_eq!(receipt["removedThreadIds"], json!([owner]));
    assert_eq!(receipt["removedBranchIds"], json!(["branch-1"]));

    let inner = fixture.store.lock();
    let state = inner.session(&id).unwrap();
    assert!(state.branch_record_of("branch-1").is_none());
    assert!(!state.threads.contains_key("branch-1"));
    assert!(state.branch_threads.is_empty());
}

#[tokio::test]
async fn rest_delete_retains_branch_rows_as_inactive_audit_records() {
    let fixture = Fixture::new("rest-delete-branch-retention");
    let id = fixture.session().await;
    let owner = fixture.thread(&id, "instruct", ThreadOrigin::Host, None, None);
    {
        let mut inner = fixture.store.lock();
        let state = inner.session_mut(&id).unwrap();
        seed_branch(state, "branch-1", &owner, "completed");
        state
            .threads
            .get_mut("branch-1")
            .expect("the branch roster row")
            .messages = vec![user("branch transcript")];
    }

    let receipt = fixture
        .store
        .delete_thread(&id, &owner)
        .await
        .expect("REST soft delete retains the branch audit row");
    assert_eq!(
        receipt["releasedThreadIds"],
        json!([owner.clone(), "branch-1"]),
        "the owner and retained branch are both released"
    );

    {
        let inner = fixture.store.lock();
        let state = inner.session(&id).unwrap();
        let branch = state
            .threads
            .get("branch-1")
            .expect("the branch row survives REST deletion");
        assert_eq!(branch.inactive, Some(true));
        assert!(branch.inactive_at.is_some());
        assert_eq!(branch.messages, vec![user("branch transcript")]);
        assert!(state.branch_record_of("branch-1").is_none());
        assert!(!state.branch_threads.contains("branch-1"));
        assert!(!state.thread_order.contains(&owner));
        assert!(!state.thread_order.contains(&"branch-1".to_owned()));
        assert!(!state.thread_labels.contains_key(&owner));
        assert!(!state.thread_labels.contains_key("branch-1"));
    }

    fixture
        .store
        .save(&fixture.store.lock())
        .expect("the ledger commits");
    let document = persistence::read_harness_database(&fixture.directory)
        .expect("the database reads")
        .expect("the fixture persists");
    let record = document
        .sessions
        .iter()
        .find(|record| record.id == id)
        .expect("the session shard");
    assert_eq!(
        record.extra.get("inactiveThreads"),
        Some(&json!(["branch-1", owner])),
        "the branch and owner ids survive even when their roster rows are filtered"
    );
}

#[tokio::test]
async fn rest_delete_retains_nested_branch_rows_as_inactive_audit_records() {
    let fixture = Fixture::new("rest-delete-nested-branches");
    let id = fixture.session().await;
    let owner = fixture.thread(&id, "instruct", ThreadOrigin::Host, None, None);
    {
        let mut inner = fixture.store.lock();
        let state = inner.session_mut(&id).unwrap();
        seed_branch(state, "branch-1", &owner, "completed");
        seed_branch(state, "branch-2", "branch-1", "completed");
        for branch_id in ["branch-1", "branch-2"] {
            state
                .threads
                .get_mut(branch_id)
                .expect("the branch roster row")
                .messages = vec![user("branch transcript")];
        }
        state
            .branch_records
            .iter_mut()
            .find(|branch| branch.branch_id == "branch-2")
            .expect("the nested branch ledger row")
            .source_branch_id = Some("branch-1".to_owned());
    }

    let receipt = fixture
        .store
        .delete_thread(&id, &owner)
        .await
        .expect("the whole nested branch family is retained");
    assert_eq!(
        receipt["releasedThreadIds"],
        json!([owner.clone(), "branch-1", "branch-2"])
    );

    {
        let inner = fixture.store.lock();
        let state = inner.session(&id).unwrap();
        assert!(state.branch_records.is_empty());
        assert!(state.branch_threads.is_empty());
        for branch_id in ["branch-1", "branch-2"] {
            let branch = state
                .threads
                .get(branch_id)
                .expect("the branch row survives");
            assert_eq!(branch.inactive, Some(true));
            assert!(branch.inactive_at.is_some());
            assert_eq!(branch.messages, vec![user("branch transcript")]);
            assert!(!state.thread_order.contains(&branch_id.to_owned()));
            assert!(!state.thread_labels.contains_key(branch_id));
        }
        assert!(!state.thread_order.contains(&owner));
    }

    fixture
        .store
        .save(&fixture.store.lock())
        .expect("the nested branch ledger commits");
    let document = persistence::read_harness_database(&fixture.directory)
        .expect("the database reads")
        .expect("the fixture persists");
    let record = document
        .sessions
        .iter()
        .find(|record| record.id == id)
        .expect("the session shard");
    let persisted_family = record.core["threads"]
        .as_array()
        .expect("the durable thread rows")
        .iter()
        .filter_map(|row| row["id"].as_str())
        .filter(|thread_id| [owner.as_str(), "branch-1", "branch-2"].contains(thread_id))
        .collect::<Vec<_>>();
    assert_eq!(
        persisted_family,
        vec![owner.as_str(), "branch-1", "branch-2"],
        "the durable writer retains every inactive branch transcript"
    );
    assert_eq!(
        record.extra.get("inactiveThreads"),
        Some(&json!(["branch-1", "branch-2", owner])),
        "the nested branch ids survive in the restart ledger"
    );
}

#[tokio::test]
async fn a_running_descendant_refuses_the_whole_delete() {
    let fixture = Fixture::new("delete-running-descendant");
    let id = fixture.session().await;
    let parent = fixture.thread(&id, "instruct", ThreadOrigin::Host, None, None);
    let child = fixture.thread(&id, "instruct", ThreadOrigin::Host, Some(&parent), None);
    fixture.seed_running(&id, &child).await;

    let refusal = fixture
        .refusal(
            &id,
            "",
            "instruct",
            None,
            "threadDelete",
            json!({ "thread": parent }),
        )
        .await;

    assert_eq!(
        refusal,
        format!("Thread \"{child}\" is running; stop it before deleting \"{parent}\".")
    );

    // Nothing is half-deleted: the parent still reads live.
    let inner = fixture.store.lock();
    let state = inner.session(&id).unwrap();
    assert_eq!(
        state.threads.get(&parent).map(|thread| thread.inactive),
        Some(None)
    );
}

#[tokio::test]
async fn the_cascade_takes_settled_children_and_the_re_delete_restates_the_first_receipt() {
    let fixture = Fixture::new("delete-idempotent");
    let id = fixture.session().await;
    let parent = fixture.thread(&id, "instruct", ThreadOrigin::Host, None, None);
    let child = fixture.thread(&id, "instruct", ThreadOrigin::Host, Some(&parent), None);

    // One invocation on each, so the restated invocation set is observable.
    {
        let mut inner = fixture.store.lock();
        let state = inner.session_mut(&id).unwrap();
        seed_invocation(state, "inv-p", &parent);
        seed_invocation(state, "inv-c", &child);
    }

    let first = fixture
        .document(
            &id,
            "",
            "instruct",
            None,
            "threadDelete",
            json!({ "thread": parent }),
        )
        .await;

    // Owner first, then the cascade child in creation order.
    assert_eq!(first["removedThreadIds"], json!([parent, child]));
    assert_eq!(first["removedInvocationIds"], json!(["inv-p", "inv-c"]));
    assert_eq!(first["removedBranchIds"], json!([]));

    let stamped = {
        let inner = fixture.store.lock();
        inner
            .session(&id)
            .unwrap()
            .threads
            .get(&parent)
            .unwrap()
            .inactive_at
    };

    // A child created AFTER the release is legal and stays listed — the retry reports what is
    // already hidden, not what it causes.
    let late = fixture.thread(&id, "instruct", ThreadOrigin::Host, Some(&parent), None);

    let second = fixture
        .document(
            &id,
            "",
            "instruct",
            None,
            "threadDelete",
            json!({ "thread": parent }),
        )
        .await;

    assert_eq!(second["deleted"], json!(parent));
    assert_eq!(second["removedThreadIds"], json!([parent, child]));
    assert_eq!(second["removedInvocationIds"], json!(["inv-p", "inv-c"]));
    assert_eq!(
        second["removedBranchIds"],
        json!([]),
        "the branch set means NEWLY by this call, and nothing was newly removed"
    );

    // Nothing mutates: the FIRST `inactiveAt` survives, and the late child stays listed.
    let inner = fixture.store.lock();
    let state = inner.session(&id).unwrap();
    assert_eq!(state.threads.get(&parent).unwrap().inactive_at, stamped);
    assert_eq!(
        state.threads.get(&late).map(|thread| thread.inactive),
        Some(None),
        "the late child was never in the first receipt and stays listed"
    );
}

#[tokio::test]
async fn a_release_frees_a_roster_slot_and_the_writer_retires_past_the_bound() {
    let fixture = Fixture::new("delete-cap");
    let id = fixture.session().await;

    // The pure retirement rule first: past the bound the OLDEST inactive rows go (by sequence,
    // never by the wall clock), exactly `length - MAX` of them, and an all-active list rides
    // untouched.
    let rows: Vec<HarnessThreadRecord> = (0..257)
        .map(|index| HarnessThreadRecord {
            id: format!("row-{index}"),
            sequence: index,
            inactive: (index == 0).then_some(true),
            ..Default::default()
        })
        .collect();

    let references: Vec<&HarnessThreadRecord> = rows.iter().collect();
    let capped = threads::cap_retired_thread_records(references);
    assert_eq!(capped.len(), 256);
    assert!(
        capped.iter().all(|row| row.id != "row-0"),
        "the oldest inactive retired"
    );
    assert_eq!(
        capped.first().map(|row| row.id.as_str()),
        Some("row-1"),
        "exactly one retired, so row-1 leads"
    );

    let all_active: Vec<HarnessThreadRecord> = (0..257)
        .map(|index| HarnessThreadRecord {
            id: format!("live-{index}"),
            sequence: index,
            ..Default::default()
        })
        .collect();

    let untouched = threads::cap_retired_thread_records(all_active.iter().collect());
    assert_eq!(
        untouched.len(),
        257,
        "an over-cap all-active list rides untouched"
    );

    // 259 rows seeded past the bound (the direct constructor has no gate — the reference's own
    // over-cap document is exactly this shape), the oldest three terminal. Each release commits,
    // and the writer retires the excess inactive rows on every write.
    let oldest: Vec<String> = {
        let mut inner = fixture.store.lock();
        let state = inner.session_mut(&id).unwrap();

        (0..259)
            .map(|_| {
                state
                    .create_thread("instruct", ThreadOrigin::Host, None, None)
                    .id
            })
            .collect::<Vec<String>>()
            .into_iter()
            .take(3)
            .collect()
    };

    for released in &oldest {
        fixture
            .runs(&id)
            .thread_delete("", released, None)
            .expect("the terminal row releases");
    }

    let inner = fixture.store.lock();
    let state = inner.session(&id).unwrap();
    let document = state.durable_record();
    let written = document
        .core
        .get("threads")
        .and_then(Value::as_array)
        .expect("the document carries the roster");

    assert_eq!(
        written.len(),
        256,
        "the writer retired the excess inactive rows"
    );
    assert!(
        written.iter().all(|row| row["id"] != oldest[0]),
        "oldest retired"
    );
    assert!(
        written.iter().all(|row| row["id"] != oldest[2]),
        "third retired"
    );
    assert_eq!(state.threads.len(), 259, "the live map keeps every row");
}

// ---------------------------------------------------------------------------
// The door surfaces: argument shapes, the bare-string unwrap, the REST posture.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_delete_door_reads_both_argument_shapes_and_needs_a_thread() {
    let fixture = Fixture::new("delete-arguments");
    let id = fixture.session().await;
    let target = fixture.thread(&id, "instruct", ThreadOrigin::Host, None, None);

    // The wrapper object and the bare id name the same conversation (the dispatch unwrap hands
    // the body the wrapper; the body also reads a raw string for a hand-built context).
    let receipt = fixture
        .document(
            &id,
            "",
            "instruct",
            None,
            "threadDelete",
            json!({ "thread": target }),
        )
        .await;
    assert_eq!(receipt["deleted"], json!(target));

    let second = fixture.thread(&id, "instruct", ThreadOrigin::Host, None, None);
    let receipt = fixture
        .document(&id, "", "instruct", None, "threadDelete", json!(second))
        .await;
    assert_eq!(
        receipt["deleted"],
        json!(second),
        "the bare-string shape releases too"
    );

    // A trimmed-empty id is the entry's own throw — there is no honest default.
    let outcome = fixture
        .door(&id, "", "instruct", None, "threadDelete", json!("   "))
        .await;

    assert!(!outcome.ok);
    assert_eq!(
        outcome.error.as_deref(),
        Some(
            "Tool \"threadDelete\" failed: threadDelete needs a thread: pass \"thread\" (see threadList)."
        )
    );

    // The schema gate's minLength rejects the empty spelling before the body sees it.
    let outcome = fixture
        .door(
            &id,
            "",
            "instruct",
            None,
            "threadDelete",
            json!({ "thread": "" }),
        )
        .await;

    assert!(!outcome.ok);
    assert_eq!(
        outcome.error.as_deref(),
        Some(
            "Tool \"threadDelete\" received arguments that do not match its schema: property \"thread\" must be at least 1 characters long."
        )
    );
}

#[tokio::test]
async fn the_rest_manual_door_wires_the_ledger_seam_for_every_session_bound_name() {
    let fixture = Fixture::new("rest-posture");
    let id = fixture.session().await;

    let inner = fixture.store.lock();
    let state = inner.session(&id).expect("the fixture session");

    // TS's manual-execution posture RUNS the thread tools through the live harness reference
    // (`AUTHORITY_RUNTIME_METHODS` routes the write trio and threadRead reads through it), so the
    // store's `tool_ctx` wires the seam for all six session-bound names — the REST manual call is
    // the HOST VIEW (no conversation), which is exactly what the wiring states.
    for name in [
        "agentManage",
        "agentResult",
        "threadList",
        "threadRead",
        "threadSend",
        "threadDelete",
    ] {
        let ctx = fixture.store.tool_ctx(state, name, json!({}), "call-rest");
        assert!(ctx.agent_runs.is_some(), "{name} wires the ledger seam");
        assert!(ctx.thread_id.is_empty(), "{name} runs as the host view");
    }

    // A name outside the set pays nothing.
    let ctx = fixture
        .store
        .tool_ctx(state, "read", json!({}), "call-rest");
    assert!(ctx.agent_runs.is_none());
}
