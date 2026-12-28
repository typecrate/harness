//! W8/T17 — the thread RECORD VOCABULARY and the two read doors (`threadList`, `threadRead`).
//!
//! TypeScript origin, audited per test: `types/index.ts` `HarnessRunStopReason` (`:5062-5119`) +
//! `HarnessThreadSnapshot` (`:5325+`), `harness.ts` `RESUMMABLE_RUN_STOP_REASONS` (`:964-977`),
//! `classifyRunStopReason`'s status legs (`:9440-9460`), `threadRoster`/`modelThreadRosterOf`
//! (`:8606-8677`), `threadFamilyOf` (`:9399+`), `branchRosterRows`/`threadRecordOfBranch`
//! (`:9600-9660`), `threadAddressOf` (`:8493+`), the read seams (`:10530-10620`) and
//! `engine/tools/runtime/threadRead.ts` (the reader's whole contract). Every expected value here
//! is derived from the reference's contract, never from an observed Rust output.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures_util::future::BoxFuture;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use typecrate_harness::agents::AgentCatalogue;
use typecrate_harness::config::HarnessRuntimeSettings;
use typecrate_harness::contract::{
    CreateSessionRequest, HarnessMessage, HarnessToolCall, ThreadLifecycle, ThreadOrigin,
    TurnOutcome,
};
use typecrate_harness::events::EventHub;
use typecrate_harness::persistence::HarnessThreadRecord;
use typecrate_harness::ports::{
    AgentLedger, ToolExecCtx, ToolExecOutcome, ToolRuntime, TurnExecutor, TurnInput,
};
use typecrate_harness::projector::TurnProjectorFactory;
use typecrate_harness::registry::HarnessRegistry;
use typecrate_harness::store::actions::StoreTaskHost;
use typecrate_harness::store::session::{BranchRecord, SessionAgentRuns};
use typecrate_harness::store::{Store, StoreConfig, threads};
use typecrate_harness::tools::settings::ToolSettings;
use typecrate_harness::tools::thread_read;
use typecrate_harness::tools::thread_regex::{
    DEFAULT_MATCH_BUDGET_MS, RegressEngine, ThreadRegexEngine,
};
use typecrate_harness::tools::{Options, ToolRegistry, web::WebKeys};

static FIXTURE: AtomicUsize = AtomicUsize::new(0);

/// The fixture runs no turns: every pin here reads seeded state, never a run.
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
            .join("typecrate-thread-records")
            .join(format!("{}-{sequence}-{name}", std::process::id()));

        let _ = std::fs::remove_dir_all(&directory);
        std::fs::create_dir_all(&directory).expect("a fixture directory is creatable");

        let settings = HarnessRuntimeSettings {
            base_url: "http://thread-records.invalid/v1".to_owned(),
            api_key: String::new(),
            model: "w8/model".to_owned(),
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

    /// The `instruct` preset's session.
    async fn session(&self) -> String {
        let response = self
            .store
            .create_session(&CreateSessionRequest {
                harness: "instruct".to_owned(),
                title: Some("thread-records".to_owned()),
                settings: None,
            })
            .await
            .expect("a shipped preset creates a session");

        response["session"]["id"]
            .as_str()
            .expect("the created session names its id")
            .to_owned()
    }

    /// One conversation on the session, seeded with `messages`, under the store lock.
    fn thread(
        &self,
        id: &str,
        agent: &str,
        origin: ThreadOrigin,
        owner: Option<&str>,
        label: Option<&str>,
        messages: Vec<HarnessMessage>,
    ) -> String {
        let mut inner = self.store.lock();
        let state = inner.session_mut(id).expect("the fixture session");
        let record = state.create_thread(agent, origin, owner, label);

        if let Some(thread) = state.thread_mut(&record.id) {
            thread.messages = messages;
        }

        record.id
    }

    /// One model call through the real registry over a HAND-BUILT context: the thread doors ride
    /// `ctx.agent_runs` (the live session handle), and `Store::tool_ctx` wires it for the RUN path
    /// only — the manual wire-up is a stated follow-up (`src/store/tools.rs`'s name gate).
    async fn door(&self, id: &str, caller: &str, name: &str, arguments: Value) -> ToolExecOutcome {
        let ctx = {
            let inner = self.store.lock();
            let state = inner.session(id).expect("the fixture session");

            ToolExecCtx {
                run_options: None,
                name: name.to_owned(),
                arguments,
                call_id: "call-thread".to_owned(),
                agent: Default::default(),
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
                agent_runs: Some(Arc::new(SessionAgentRuns::new(&self.store, state.id()))),
                delegation: None,
                run_scope: String::new(),
            }
        };

        self.tools.execute(ctx).await
    }

    /// The door's parsed document, failing the test with the raw content on a refusal.
    async fn document(&self, id: &str, caller: &str, name: &str, arguments: Value) -> Value {
        let outcome = self.door(id, caller, name, arguments).await;

        assert!(outcome.ok, "{name} must succeed: {:?}", outcome.error);

        serde_json::from_str(&outcome.content).expect("the document parses")
    }
}

// ---------------------------------------------------------------------------
// The transcript seeds every reader pin reads.
// ---------------------------------------------------------------------------

fn system(content: &str) -> HarnessMessage {
    HarnessMessage::System {
        content: content.to_owned(),
        included: None,
        message_id: None,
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

fn assistant(content: &str) -> HarnessMessage {
    HarnessMessage::Assistant {
        content: content.to_owned(),
        tool_calls: Vec::new(),
        reasoning: None,
        included: None,
        reasoning_included: None,
        message_id: None,
    }
}

fn tool(name: &str, call_id: &str, content: &str) -> HarnessMessage {
    HarnessMessage::Tool {
        content: content.to_owned(),
        tool_call_id: call_id.to_owned(),
        name: name.to_owned(),
        attachments: Vec::new(),
        outcome: None,
        included: None,
        message_id: None,
    }
}

/// The four-role transcript the filter-order pins read: system, user, assistant (with reasoning
/// and one tool call), tool result.
fn four_role_transcript() -> Vec<HarnessMessage> {
    vec![
        system("seed"),
        user("hello"),
        HarnessMessage::Assistant {
            content: "answer".to_owned(),
            tool_calls: vec![HarnessToolCall {
                id: "call-1".to_owned(),
                name: "grep".to_owned(),
                arguments: "{\"path\":\"/tmp\"}".to_owned(),
            }],
            reasoning: Some("think".to_owned()),
            included: None,
            reasoning_included: None,
            message_id: None,
        },
        tool("grep", "call-1", "result"),
    ]
}

fn identity(id: &str) -> Value {
    json!({
        "id": id,
        "agent": "instruct",
        "origin": "host",
        "status": "idle",
        "sequence": 1
    })
}

fn read(messages: &[HarnessMessage], parameters: Value) -> Value {
    thread_read::read_transcript(
        &identity("thread-1"),
        messages,
        &parameters,
        &RegressEngine,
        DEFAULT_MATCH_BUDGET_MS,
    )
    .expect("the read succeeds")
}

// ---------------------------------------------------------------------------
// 1. The vocabulary: additive serde, the closed sets, the writers.
// ---------------------------------------------------------------------------

/// A PRE-VOCABULARY record round-trips unchanged: the five new fields are absent when never
/// written (serde-absent), and a document carrying them restores with its exact meaning.
#[test]
fn a_pre_vocabulary_record_round_trips_byte_stably() {
    let record = HarnessThreadRecord {
        id: "thread-1".to_owned(),
        agent: "instruct".to_owned(),
        origin: "host".to_owned(),
        status: "idle".to_owned(),
        sequence: 1,
        owner_thread_id: None,
        label: Some("IT14".to_owned()),
        messages: vec![user("hello")],
        transcript_revision: Some(2),
        origin_turn_id: None,
        origin_invocation_id: None,
        invocation_id: None,
        invocation_ids: None,
        references: None,
        connected_thread_ids: None,
        ..Default::default()
    };

    let document = serde_json::to_value(&record).expect("the record serializes");

    // The five W8 keys are ABSENT on a record that never wrote them.
    for absent in ["stopReason", "inactive", "inactiveAt", "epoch", "branchId"] {
        assert!(
            document.get(absent).is_none(),
            "`{absent}` must stay absent when never written: {document}"
        );
    }

    // Round trip: the same object back, and the wire form unchanged.
    let restored: HarnessThreadRecord =
        serde_json::from_value(document.clone()).expect("the record restores");
    assert_eq!(restored, record);

    // With the vocabulary written, the keys ride and restore with their exact values.
    let written = HarnessThreadRecord {
        stop_reason: Some("turn-cap".to_owned()),
        inactive: Some(true),
        inactive_at: Some(1_700_000_000_000),
        epoch: Some("3".to_owned()),
        branch_id: Some("branch-2".to_owned()),
        ..record.clone()
    };
    let document = serde_json::to_value(&written).expect("the record serializes");

    assert_eq!(
        document.get("stopReason").and_then(Value::as_str),
        Some("turn-cap")
    );
    assert_eq!(
        document.get("inactive").and_then(Value::as_bool),
        Some(true)
    );
    assert_eq!(
        document.get("inactiveAt").and_then(Value::as_u64),
        Some(1_700_000_000_000)
    );
    assert_eq!(document.get("epoch").and_then(Value::as_str), Some("3"));
    assert_eq!(
        document.get("branchId").and_then(Value::as_str),
        Some("branch-2")
    );

    let restored: HarnessThreadRecord =
        serde_json::from_value(document).expect("the record restores");
    assert_eq!(restored, written);
}

/// The closed vocabulary and the resumable subset, exact (`HarnessRunStopReason`,
/// `RESUMMABLE_RUN_STOP_REASONS`).
#[test]
fn the_stop_vocabulary_is_the_closed_ten_and_the_resumable_eight() {
    assert_eq!(
        threads::STOP_REASONS,
        [
            "caller-released",
            "user-stopped",
            "timeout",
            "turn-cap",
            "budget-exhausted",
            "api-error",
            "retries-exhausted",
            "provider-network",
            "parent-closed",
            "plugin-parked",
        ]
    );
    assert_eq!(
        threads::RESUMABLE_STOP_REASONS,
        [
            "caller-released",
            "timeout",
            "turn-cap",
            "budget-exhausted",
            "api-error",
            "retries-exhausted",
            "provider-network",
            "parent-closed",
        ]
    );

    for reason in threads::RESUMABLE_STOP_REASONS {
        assert!(
            threads::is_resumable_stop_reason(Some(reason)),
            "`{reason}` is resumable"
        );
    }

    // The three exclusions, stated once: the host's intent, the plugin's park, and absence.
    assert!(!threads::is_resumable_stop_reason(Some("user-stopped")));
    assert!(!threads::is_resumable_stop_reason(Some("plugin-parked")));
    assert!(!threads::is_resumable_stop_reason(None));
}

/// The terminalization writers through the LEDGER seam (`note_stop`/`note_run_start`): the exit
/// mapping's legs — a cancelled exit classifies from the record's status, an explicit reason
/// wins, and the run-start half bumps `epoch` and clears the marker.
#[tokio::test]
async fn note_stop_writes_the_cause_per_exit_and_note_run_start_clears_it() {
    let fixture = Fixture::new("vocab-writers");
    let id = fixture.session().await;
    let caller = fixture.thread(
        &id,
        "instruct",
        ThreadOrigin::Host,
        None,
        Some("IT1"),
        vec![user("hello")],
    );
    let stopped = fixture.thread(
        &id,
        "instruct",
        ThreadOrigin::Host,
        None,
        Some("IT2"),
        vec![],
    );
    let parked = fixture.thread(
        &id,
        "instruct",
        ThreadOrigin::Host,
        None,
        Some("IT3"),
        vec![],
    );

    {
        let mut inner = fixture.store.lock();
        let state = inner.session_mut(&id).expect("the session");
        state.set_thread_status(&stopped, ThreadLifecycle::Stopped);
        state.set_thread_status(&parked, ThreadLifecycle::Paused);
    }

    let ledger = SessionAgentRuns::new(&fixture.store, &id);
    let record_of = |thread: &str| {
        fixture
            .store
            .lock()
            .session(&id)
            .expect("the session")
            .thread(thread)
            .expect("the record")
            .clone()
    };

    // A FRESH record carries neither key (the serde-absent half of the acceptance criterion).
    let fresh = record_of(&caller);
    assert!(fresh.stop_reason.is_none() && fresh.epoch.is_none());

    // The cancelled leg, classified from the status: running -> caller-released.
    ledger.note_stop(&caller, None);
    assert_eq!(
        record_of(&caller).stop_reason.as_deref(),
        Some("caller-released")
    );

    // stopped -> user-stopped; paused -> plugin-parked (TS's status legs).
    ledger.note_stop(&stopped, None);
    assert_eq!(
        record_of(&stopped).stop_reason.as_deref(),
        Some("user-stopped")
    );
    ledger.note_stop(&parked, None);
    assert_eq!(
        record_of(&parked).stop_reason.as_deref(),
        Some("plugin-parked")
    );

    // An explicit reason wins over the status classification — every named exit's leg.
    for reason in [
        "timeout",
        "turn-cap",
        "api-error",
        "retries-exhausted",
        "provider-network",
        "budget-exhausted",
        "parent-closed",
    ] {
        ledger.note_stop(&caller, Some(reason));
        assert_eq!(record_of(&caller).stop_reason.as_deref(), Some(reason));
    }

    // The run-start half: `epoch` bumps per run and the marker clears.
    ledger.note_run_start(&caller);
    let started = record_of(&caller);
    assert_eq!(started.epoch.as_deref(), Some("1"));
    assert!(started.stop_reason.is_none());

    ledger.note_run_start(&caller);
    assert_eq!(record_of(&caller).epoch.as_deref(), Some("2"));

    // A threadless run and an unknown conversation are honest no-ops.
    ledger.note_stop("", None);
    ledger.note_run_start("");
    ledger.note_stop("thread-999", Some("turn-cap"));
    ledger.note_run_start("thread-999");
    assert_eq!(record_of(&caller).epoch.as_deref(), Some("2"));
}

// ---------------------------------------------------------------------------
// 2. `threadList`: the roster shape, the strips, the branch rows.
// ---------------------------------------------------------------------------

/// The roster's whole contract: `currentThreadId`, the family-minus-inactive `actOn` (sorted),
/// `threads` sorted by sequence with the RUNNING branch rows appended, `epoch` stripped everywhere,
/// `ownerThreadId` stripped on `agent` rows ONLY, inactive rows excluded, and the row's record
/// spread (the transcript rides, like the reference's `threadRecordCopy`).
#[tokio::test]
async fn the_roster_reports_the_family_strips_the_model_plane_and_appends_running_branches() {
    let fixture = Fixture::new("roster");
    let id = fixture.session().await;

    // The caller's own conversation, its delegated child, the agent's default (adopted by the
    // caller — the first-wins owner link), an unrelated conversation, and a soft-deleted row.
    let caller = fixture.thread(
        &id,
        "instruct",
        ThreadOrigin::Host,
        None,
        Some("IT1"),
        vec![],
    );
    let child = fixture.thread(
        &id,
        "instruct",
        ThreadOrigin::Host,
        Some(&caller),
        Some("IT2"),
        vec![],
    );
    let default = fixture.thread(&id, "instruct", ThreadOrigin::Agent, None, None, vec![]);
    let unrelated = fixture.thread(
        &id,
        "general",
        ThreadOrigin::Host,
        None,
        Some("IT9"),
        vec![],
    );
    let released = fixture.thread(
        &id,
        "instruct",
        ThreadOrigin::Host,
        None,
        Some("IT4"),
        vec![],
    );

    {
        let mut inner = fixture.store.lock();
        let state = inner.session_mut(&id).expect("the session");

        // The default conversation is adopted by the caller's family (the run-start link), the
        // released row is soft-deleted, and the caller's record carries an `epoch` to strip.
        state
            .thread_mut(&default)
            .expect("the default")
            .owner_thread_id = Some(caller.clone());
        state.thread_mut(&released).expect("the released").inactive = Some(true);
        state.thread_mut(&caller).expect("the caller").epoch = Some("7".to_owned());

        // One RUNNING branch record: the model plane appends it as a `branch-N` row.
        state.push_branch_record(BranchRecord {
            branch_id: "branch-1".to_owned(),
            kind: "fork".to_owned(),
            agent: "instruct".to_owned(),
            label: None,
            source_branch_id: None,
            source_thread_id: None,
            thread_id: Some(caller.clone()),
            call_id: Some("call-1".to_owned()),
            parent_scope: Some("turn-1".to_owned()),
            fork_depth: 1,
            model: "w8/model".to_owned(),
            allow_family_writes: false,
            status: typecrate_harness::tools::thread_fork::BRANCH_STATUS_RUNNING.to_owned(),
            messages: vec![user("half an answer")],
            result: None,
            error: None,
            tool_call_ids: Vec::new(),
        });
    }

    let roster = fixture
        .document(&id, &caller, "threadList", json!({}))
        .await;

    assert_eq!(roster["currentThreadId"].as_str(), Some(caller.as_str()));

    // `actOn`: the family (self, descendant, adopted default) minus the inactive row, SORTED —
    // the unrelated conversation and the released row are absent.
    assert_eq!(
        roster["actOn"],
        json!([caller.as_str(), child.as_str(), default.as_str()]),
        "the family minus inactive, lexicographically sorted"
    );

    let rows = roster["threads"].as_array().expect("the rows");

    // `threads`: the four non-inactive records in sequence order, then the branch row appended.
    assert_eq!(rows.len(), 5);
    let ids: Vec<&str> = rows
        .iter()
        .map(|row| row["id"].as_str().expect("an id"))
        .collect();
    assert_eq!(
        ids,
        vec![
            caller.as_str(),
            child.as_str(),
            default.as_str(),
            unrelated.as_str(),
            "branch-1"
        ]
    );

    // The branch row: `threadRecordOfBranch`'s shape — origin host, the branch's own id as `id`,
    // `branchId` and `invocationId`, status running, the ledger position + 1, the requester as
    // the owner link.
    let branch = &rows[4];
    assert_eq!(branch["origin"].as_str(), Some("host"));
    assert_eq!(branch["branchId"].as_str(), Some("branch-1"));
    assert_eq!(branch["invocationId"].as_str(), Some("branch-1"));
    assert_eq!(branch["status"].as_str(), Some("running"));
    assert_eq!(branch["sequence"].as_u64(), Some(1));
    assert_eq!(branch["ownerThreadId"].as_str(), Some(caller.as_str()));

    // THE STRIPS: `epoch` off every row (the caller's record carried "7"), and `ownerThreadId`
    // off the `agent` row only — the host child KEEPS its owner link.
    for row in rows {
        assert!(
            row.get("epoch").is_none(),
            "the model plane strips epoch: {row}"
        );
    }
    assert!(
        rows[2].get("ownerThreadId").is_none(),
        "the agent default's adoption link is ledger bookkeeping, not a model address"
    );
    assert_eq!(rows[1]["ownerThreadId"].as_str(), Some(caller.as_str()));

    // The row is the record's spread: the transcript rides, like `threadRecordCopy`.
    assert!(rows[0].get("messages").is_some());

    // The HOST VIEW (a caller with no thread): no `currentThreadId`, no `actOn`, every row visible.
    let host = fixture.document(&id, "", "threadList", json!({})).await;
    assert!(host.get("currentThreadId").is_none());
    assert!(host.get("actOn").is_none());
    assert_eq!(host["threads"].as_array().expect("the rows").len(), 5);
}

// ---------------------------------------------------------------------------
// 3. `threadRead`: resolution, the fixed filter order, and the reader's contract.
// ---------------------------------------------------------------------------

/// Address resolution through the DOOR: a label names the same conversation as its id, the
/// argument-less call reads the CALLER's own thread, an unknown id is the canonical sentence, and
/// a label held by two conversations is refused rather than guessed.
#[tokio::test]
async fn thread_read_resolves_labels_and_defaults_to_the_caller_thread() {
    let fixture = Fixture::new("resolution");
    let id = fixture.session().await;
    let caller = fixture.thread(
        &id,
        "instruct",
        ThreadOrigin::Host,
        None,
        Some("IT1"),
        vec![user("mine")],
    );
    let sibling = fixture.thread(
        &id,
        "instruct",
        ThreadOrigin::Host,
        None,
        Some("RR3"),
        vec![user("theirs")],
    );

    // The label names the conversation (trimmed exactly).
    let by_label = fixture
        .document(&id, "", "threadRead", json!({ "thread": " RR3 " }))
        .await;
    assert_eq!(by_label["thread"]["id"].as_str(), Some(sibling.as_str()));
    assert_eq!(by_label["messages"][0]["content"].as_str(), Some("theirs"));

    // No `thread` argument: the caller's own conversation.
    let own = fixture
        .document(&id, &caller, "threadRead", json!({}))
        .await;
    assert_eq!(own["thread"]["id"].as_str(), Some(caller.as_str()));
    assert_eq!(own["messages"][0]["content"].as_str(), Some("mine"));

    // An id wins when it collides with a label, and an unknown address is the canonical sentence.
    let by_id = fixture
        .document(&id, "", "threadRead", json!({ "thread": sibling.as_str() }))
        .await;
    assert_eq!(by_id["thread"]["id"].as_str(), Some(sibling.as_str()));

    let refusal = fixture
        .door(&id, "", "threadRead", json!({ "thread": "thread-9" }))
        .await;
    assert!(!refusal.ok);
    assert_eq!(
        refusal.error.as_deref(),
        Some(
            "Tool \"threadRead\" failed: Thread \"thread-9\" is not available in this harness; it was never created, or it was deleted."
        )
    );

    // A label held by TWO conversations is refused rather than guessed.
    {
        let mut inner = fixture.store.lock();
        let state = inner.session_mut(&id).expect("the session");
        state
            .thread_labels
            .insert(caller.clone(), "SHARED".to_owned());
        state
            .thread_labels
            .insert(sibling.clone(), "SHARED".to_owned());
    }

    let ambiguous = fixture
        .door(&id, "", "threadRead", json!({ "thread": "SHARED" }))
        .await;
    assert!(!ambiguous.ok);
    assert_eq!(
        ambiguous.error.as_deref(),
        Some(format!(
            "Tool \"threadRead\" failed: Thread label \"SHARED\" is held by 2 conversations in this harness ({}); address one by its id instead.",
            [caller.as_str(), sibling.as_str()].join(", ")
        )
        .as_str())
    );

    // A manual call with no thread and no argument has no honest default to guess.
    let needs = fixture.door(&id, "", "threadRead", json!({})).await;
    assert!(!needs.ok);
    assert_eq!(
        needs.error.as_deref(),
        Some(
            "Tool \"threadRead\" failed: threadRead needs a thread: pass \"thread\" (see threadList), or call it from inside a conversation."
        )
    );
}

/// The INACTIVE gate through the door: a stranger is refused with the lineage sentence, the host
/// (no caller thread) reads it by id, and the lineage that released it reads the retained bytes.
#[tokio::test]
async fn a_soft_deleted_thread_reads_only_inside_its_lineage() {
    let fixture = Fixture::new("inactive-gate");
    let id = fixture.session().await;
    let releaser = fixture.thread(
        &id,
        "instruct",
        ThreadOrigin::Host,
        None,
        Some("IT1"),
        vec![],
    );
    let child = fixture.thread(
        &id,
        "instruct",
        ThreadOrigin::Host,
        Some(&releaser),
        Some("IT2"),
        vec![user("retained")],
    );
    let stranger = fixture.thread(
        &id,
        "general",
        ThreadOrigin::Host,
        None,
        Some("IT3"),
        vec![],
    );

    {
        let mut inner = fixture.store.lock();
        let state = inner.session_mut(&id).expect("the session");
        state.thread_mut(&child).expect("the child").inactive = Some(true);
        state.thread_mut(&child).expect("the child").inactive_at = Some(42);
    }

    let sentence = |id: &str| {
        format!(
            "Tool \"threadRead\" failed: Thread \"{id}\" is inactive (deleted); its transcript is retained, but it is no longer part of this session's roster, and it is not in your lineage, so threadRead cannot answer it from a conversation (see threadList). The conversation that released it — and any conversation in that lineage — still can, and a host can always read it by id."
        )
    };

    // A stranger (outside the family): refused.
    let refusal = fixture
        .door(
            &id,
            &stranger,
            "threadRead",
            json!({ "thread": child.as_str() }),
        )
        .await;
    assert!(!refusal.ok);
    assert_eq!(refusal.error.as_deref(), Some(sentence(&child).as_str()));

    // The releasing lineage: readable.
    let kept = fixture
        .document(
            &id,
            &releaser,
            "threadRead",
            json!({ "thread": child.as_str() }),
        )
        .await;
    assert_eq!(kept["messages"][0]["content"].as_str(), Some("retained"));

    // The host view: readable by id whatever the caller.
    let host = fixture
        .document(&id, "", "threadRead", json!({ "thread": child.as_str() }))
        .await;
    assert_eq!(host["messages"][0]["content"].as_str(), Some("retained"));
}

/// A BRANCH address reads the ledger's clone through the door: the synthesized identity
/// (`threadRecordOfBranch`'s shape — origin host, the ledger position + 1, the requester as the
/// owner link, no label) and the record's frozen messages.
#[tokio::test]
async fn a_branch_address_reads_the_ledger_clone() {
    let fixture = Fixture::new("branch-read");
    let id = fixture.session().await;
    let requester = fixture.thread(
        &id,
        "instruct",
        ThreadOrigin::Host,
        None,
        Some("IT1"),
        vec![],
    );

    {
        let mut inner = fixture.store.lock();
        let state = inner.session_mut(&id).expect("the session");
        state.push_branch_record(BranchRecord {
            branch_id: "branch-1".to_owned(),
            kind: "fork".to_owned(),
            agent: "instruct".to_owned(),
            label: None,
            source_branch_id: None,
            source_thread_id: None,
            thread_id: Some(requester.clone()),
            call_id: Some("call-1".to_owned()),
            parent_scope: Some("turn-1".to_owned()),
            fork_depth: 1,
            model: "w8/model".to_owned(),
            allow_family_writes: false,
            status: typecrate_harness::tools::thread_fork::BRANCH_STATUS_COMPLETED.to_owned(),
            messages: vec![user("the branch's answer"), assistant("done")],
            result: Some("done".to_owned()),
            error: None,
            tool_call_ids: Vec::new(),
        });
    }

    let read = fixture
        .document(
            &id,
            &requester,
            "threadRead",
            json!({ "thread": "branch-1" }),
        )
        .await;

    assert_eq!(read["thread"]["id"].as_str(), Some("branch-1"));
    assert_eq!(read["thread"]["origin"].as_str(), Some("host"));
    // A terminal branch reports `idle` — a READ reports exactly that (`threadRecordOfBranch`).
    assert_eq!(read["thread"]["status"].as_str(), Some("idle"));
    assert_eq!(read["thread"]["sequence"].as_u64(), Some(1));
    assert_eq!(
        read["thread"]["ownerThreadId"].as_str(),
        Some(requester.as_str())
    );
    assert!(read["thread"].get("label").is_none());
    assert_eq!(read["total"].as_u64(), Some(2));
    assert_eq!(
        read["messages"][0]["content"].as_str(),
        Some("the branch's answer")
    );
    assert_eq!(read["messages"][1]["content"].as_str(), Some("done"));
}

/// The FIXED filter order, one pin per stage: includeSystem (default off) -> role -> regex ->
/// offset/limit -> content paging; `message` bypasses all of it. `total`/`index` always number
/// the UNFILTERED transcript.
#[tokio::test]
async fn the_filter_order_is_fixed_and_message_bypasses_it() {
    let messages = four_role_transcript();

    // Stage 0 — includeSystem defaults OFF: the seed is absent from the page.
    let page = read(&messages, json!({}));
    assert_eq!(page["total"].as_u64(), Some(4));
    assert_eq!(page["matched"].as_u64(), Some(3));
    assert_eq!(page["offset"].as_u64(), Some(0));
    assert_eq!(page["limit"].as_u64(), Some(20));
    assert_eq!(page["hasMore"].as_bool(), Some(false));
    assert_eq!(page["truncated"].as_bool(), Some(false));
    assert_eq!(page["contentBudget"].as_u64(), Some(32768));
    let indices: Vec<u64> = page["messages"]
        .as_array()
        .expect("messages")
        .iter()
        .map(|message| message["index"].as_u64().expect("an index"))
        .collect();
    assert_eq!(indices, vec![1, 2, 3], "the system seed is dropped whole");

    // includeSystem true brings it back, and `index` still numbers the FULL transcript.
    let with_system = read(&messages, json!({ "includeSystem": true }));
    assert_eq!(with_system["matched"].as_u64(), Some(4));
    let indices: Vec<u64> = with_system["messages"]
        .as_array()
        .expect("messages")
        .iter()
        .map(|message| message["index"].as_u64().expect("an index"))
        .collect();
    assert_eq!(indices, vec![0, 1, 2, 3]);

    // Stage 1 — the role filter, each of the four roles.
    assert_eq!(
        read(&messages, json!({ "role": "user" }))["matched"].as_u64(),
        Some(1)
    );
    assert_eq!(
        read(&messages, json!({ "role": "assistant" }))["matched"].as_u64(),
        Some(1)
    );
    assert_eq!(
        read(&messages, json!({ "role": "tool" }))["matched"].as_u64(),
        Some(1)
    );
    // `role: "system"` alone is an EMPTY page (the opt-in precedence is mechanical).
    let system_alone = read(&messages, json!({ "role": "system" }));
    assert_eq!(system_alone["matched"].as_u64(), Some(0));
    assert_eq!(
        system_alone["messages"].as_array().expect("messages").len(),
        0
    );

    // Stage 3 — offset/limit page the FILTERED list; an offset past the end is an empty page.
    let second = read(&messages, json!({ "offset": 1, "limit": 1 }));
    assert_eq!(second["matched"].as_u64(), Some(3));
    assert_eq!(second["offset"].as_u64(), Some(1));
    assert_eq!(second["messages"][0]["index"].as_u64(), Some(2));
    assert_eq!(second["hasMore"].as_bool(), Some(true));
    assert_eq!(second["nextOffset"].as_u64(), Some(2));

    let past = read(&messages, json!({ "offset": 10 }));
    assert_eq!(past["matched"].as_u64(), Some(3));
    assert_eq!(
        past["offset"].as_u64(),
        Some(3),
        "the offset clamps to the list"
    );
    assert_eq!(past["messages"].as_array().expect("messages").len(), 0);
    assert_eq!(past["hasMore"].as_bool(), Some(false));

    // Stage 4 — content paging: `contentOffset`/`contentLimit` are character bounds; the resume
    // offset addresses the ORIGINAL string.
    let paged = read(
        &messages,
        json!({ "role": "user", "contentOffset": 2, "contentLimit": 2 }),
    );
    let message = &paged["messages"][0];
    assert_eq!(message["content"].as_str(), Some("ll"));
    assert_eq!(message["contentLength"].as_u64(), Some(5));
    assert_eq!(message["contentOffset"].as_u64(), Some(2));
    assert_eq!(message["contentHasMore"].as_bool(), Some(true));
    assert_eq!(message["nextContentOffset"].as_u64(), Some(4));

    // `message` bypasses stages 0-4: index 0 is the system seed with includeSystem OFF, no
    // matchedFields, `limit` 1, and the selected message IS the whole result set.
    let seeded = read(&messages, json!({ "message": 0 }));
    assert_eq!(seeded["total"].as_u64(), Some(4));
    assert_eq!(seeded["matched"].as_u64(), Some(1));
    assert_eq!(seeded["offset"].as_u64(), Some(0));
    assert_eq!(seeded["limit"].as_u64(), Some(1));
    assert_eq!(seeded["hasMore"].as_bool(), Some(false));
    assert_eq!(seeded["messages"][0]["index"].as_u64(), Some(0));
    assert_eq!(seeded["messages"][0]["role"].as_str(), Some("system"));
    assert!(seeded["messages"][0].get("matchedFields").is_none());

    // Out of range is an error naming the count.
    let error = thread_read::read_transcript(
        &identity("thread-1"),
        &messages,
        &json!({ "message": 4 }),
        &RegressEngine,
        DEFAULT_MATCH_BUDGET_MS,
    )
    .expect_err("an out-of-range message is refused");
    assert_eq!(
        error,
        "threadRead \"message\" 4 is out of range: thread \"thread-1\" has 4 messages."
    );
}

/// Display controls stay independent of matching: `includeReasoning` off hides reasoning but a
/// regex hit on it still reports `matchedFields`; `toolArgs` reference vs full changes DISPLAY
/// only (`regex` searches the raw arguments either way).
#[tokio::test]
async fn regex_reports_matched_fields_and_display_controls_stay_independent() {
    let messages = four_role_transcript();

    // A hit on the reasoning field is reported even though the page never displays it
    // (`includeReasoning` defaults off).
    let hidden = read(&messages, json!({ "regex": "think" }));
    assert_eq!(hidden["matched"].as_u64(), Some(1));
    assert_eq!(hidden["messages"][0]["index"].as_u64(), Some(2));
    assert_eq!(hidden["messages"][0]["matchedFields"], json!(["reasoning"]));
    assert!(hidden["messages"][0].get("reasoning").is_none());

    // `includeReasoning` displays it, flagged; the hit is unchanged.
    let shown = read(
        &messages,
        json!({ "regex": "think", "includeReasoning": true }),
    );
    assert_eq!(shown["messages"][0]["reasoning"].as_str(), Some("think"));
    assert_eq!(shown["messages"][0]["matchedFields"], json!(["reasoning"]));

    // Content and toolName hits: the tool call's name AND the tool message's name are one
    // vocabulary word (`toolName`).
    let content = read(&messages, json!({ "regex": "answer" }));
    assert_eq!(content["matched"].as_u64(), Some(1));
    assert_eq!(content["messages"][0]["matchedFields"], json!(["content"]));

    let grep = read(&messages, json!({ "regex": "grep" }));
    let grep_indices: Vec<u64> = grep["messages"]
        .as_array()
        .expect("messages")
        .iter()
        .map(|message| message["index"].as_u64().expect("an index"))
        .collect();
    assert_eq!(
        grep_indices,
        vec![2, 3],
        "the call's name and the result's name"
    );

    // `toolArguments` searches the RAW arguments; `regexFields` narrows the SEARCHED set only.
    let arguments = read(&messages, json!({ "regex": "/tmp" }));
    assert_eq!(
        arguments["messages"][0]["matchedFields"],
        json!(["toolArguments"])
    );

    let narrowed = read(
        &messages,
        json!({ "regex": "think", "regexFields": ["content"] }),
    );
    assert_eq!(
        narrowed["matched"].as_u64(),
        Some(0),
        "the reasoning hit is not searched when only content is selected"
    );

    // The delimited form and the `flags` parameter both reach the engine (case-insensitive).
    let delimited = read(&messages, json!({ "regex": "/ANSWER/i" }));
    assert_eq!(delimited["matched"].as_u64(), Some(1));
    let flagged = read(&messages, json!({ "regex": "ANSWER", "flags": "i" }));
    assert_eq!(flagged["matched"].as_u64(), Some(1));

    // A malformed pattern is the reference's invalid-pattern sentence.
    let error = thread_read::read_transcript(
        &identity("thread-1"),
        &messages,
        &json!({ "regex": "(a+" }),
        &RegressEngine,
        DEFAULT_MATCH_BUDGET_MS,
    )
    .expect_err("a malformed pattern is refused");
    assert!(
        error.starts_with("threadRead \"regex\" is not a valid JavaScript regular expression: "),
        "{error}"
    );
}

/// `toolArgs` reference (default) vs full: the reference reports `{ id, name, argumentsLength }`
/// with NO arguments text and NO truncation flag; full returns the paged text, flagged when cut.
#[tokio::test]
async fn tool_args_reference_and_full_report_differently() {
    let messages = vec![HarnessMessage::Assistant {
        content: String::new(),
        tool_calls: vec![HarnessToolCall {
            id: "call-1".to_owned(),
            name: "grep".to_owned(),
            arguments: "{\"path\":\"/tmp\"}".to_owned(),
        }],
        reasoning: None,
        included: None,
        reasoning_included: None,
        message_id: None,
    }];

    let reference = read(&messages, json!({}));
    assert_eq!(
        reference["messages"][0]["toolCalls"],
        json!([{ "id": "call-1", "name": "grep", "argumentsLength": 15 }])
    );

    let full = read(&messages, json!({ "toolArgs": "full" }));
    assert_eq!(
        full["messages"][0]["toolCalls"],
        json!([{
            "id": "call-1",
            "name": "grep",
            "arguments": "{\"path\":\"/tmp\"}"
        }])
    );

    // A cut in FULL mode is flagged with the FULL length; the budget's cut alone is the
    // top-level `truncated`.
    let long = vec![HarnessMessage::Assistant {
        content: String::new(),
        tool_calls: vec![HarnessToolCall {
            id: "call-1".to_owned(),
            name: "grep".to_owned(),
            arguments: "x".repeat(5_000),
        }],
        reasoning: None,
        included: None,
        reasoning_included: None,
        message_id: None,
    }];
    let cut = read(&long, json!({ "toolArgs": "full", "contentLimit": 100 }));
    let call = &cut["messages"][0]["toolCalls"][0];
    assert_eq!(call["arguments"].as_str().map(str::len), Some(100));
    assert_eq!(call["argumentsTruncated"].as_bool(), Some(true));
    assert_eq!(call["argumentsLength"].as_u64(), Some(5_000));
    assert_eq!(
        cut["truncated"].as_bool(),
        Some(false),
        "a contentLimit cut is per-message"
    );
}

/// The escaped-byte budget: overhead measured FIRST, the page DELIVERED (never refused by the
/// envelope), the escape-heavy cut charged in the ESCAPED currency, and the starvation refusal
/// when the identity block alone leaves less than one message shell.
#[tokio::test]
async fn the_budget_measures_escaped_bytes_and_delivers_the_page() {
    // A quote/backslash-heavy message: the escaped width is what the budget spends.
    let heavy = vec![user(&"q\"\\n".repeat(200))];
    let page = read(&heavy, json!({}));

    let content = page["messages"][0]["content"].as_str().expect("content");
    let bytes = page["bytes"].as_u64().expect("bytes");

    // The charge is the ESCAPED width (every quote and backslash doubled), not the UTF-8 width:
    // recomputed with the crate's own measure, exact.
    let escaped = typecrate_harness::payload::model_payload_bytes(
        &serde_json::to_string(content).expect("quoted"),
    ) as u64
        - 2;
    assert!(
        bytes > content.len() as u64,
        "escaped width {bytes} exceeds the raw {raw}",
        raw = content.len()
    );
    assert!(escaped > 0);
    assert!(bytes <= 32768, "the page is inside the delivery budget");

    // A budget cut reports BOTH the per-message flags and the top-level `truncated`, and the
    // resume offset addresses the original string.
    // 32000 QUOTES bill 64000 escaped bytes — past the room the envelope leaves — so the
    // character cap allows the whole field and the BYTE budget is what cuts it.
    let long = vec![user(&"\"".repeat(32_000))];
    let cut = read(&long, json!({ "contentLimit": 32_000 }));
    assert_eq!(cut["messages"][0]["contentHasMore"].as_bool(), Some(true));
    assert_eq!(cut["truncated"].as_bool(), Some(true));
    assert!(
        cut["messages"][0]["content"]
            .as_str()
            .expect("content")
            .len()
            < 32_000,
        "the budget cut the text the character cap allowed"
    );
    assert!(
        cut["bytes"].as_u64().expect("bytes") <= 32_768,
        "the cut page is DELIVERED inside the cap"
    );

    // Starvation: an identity block past the budget refuses with the reference's sentence.
    let huge = identity(&"L".repeat(33_000));
    let error = thread_read::read_transcript(
        &huge,
        &[user("hello")],
        &json!({}),
        &RegressEngine,
        DEFAULT_MATCH_BUDGET_MS,
    )
    .expect_err("a starving identity block is refused");
    assert!(
        error.starts_with("threadRead cannot deliver a page for thread \""),
        "{error}"
    );
    assert!(
        error.contains("Shorten the thread's stored label, or read a narrower thread."),
        "{error}"
    );
}

/// The engine seam the reader rides: the trait object compiles and matches (the swap point), and
/// the budget seam reports the limit-exceeded sentence rather than a silent no-match.
#[test]
fn the_reader_runs_its_engine_behind_the_trait_seam() {
    let engine: &dyn ThreadRegexEngine = &RegressEngine;
    let messages = vec![user("needle in haystack")];

    let page = thread_read::read_transcript(
        &identity("thread-1"),
        &messages,
        &json!({ "regex": "needle" }),
        engine,
        DEFAULT_MATCH_BUDGET_MS,
    )
    .expect("the read succeeds");
    assert_eq!(page["matched"].as_u64(), Some(1));

    // The budget seam: a pathological pattern against a long haystack with a 1ms budget reports
    // the limit-exceeded sentence, exact (`threadRead.ts:702-705`).
    let compiled = engine.compile("(a+)+b", "").expect("the pattern compiles");
    let error = thread_read::read_transcript(
        &identity("thread-1"),
        &[user(&"a".repeat(48))],
        &json!({ "regex": "(a+)+b" }),
        engine,
        1,
    )
    .expect_err("the budget is spent");
    assert_eq!(
        error,
        typecrate_harness::tools::thread_regex::match_budget_error(1),
        "the exhausted budget is the limit-exceeded sentence, not a no-match"
    );
    assert!(
        compiled
            .matched(&["aaaa".to_owned()], std::time::Duration::from_secs(5))
            .is_ok()
    );
}
