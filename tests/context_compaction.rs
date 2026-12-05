//! The DISPLAY-LANE RAISE (issue 0017) — a summarize compaction actually moves the lane.
//!
//! WHAT THIS FILE PINS
//! -------------------
//!   1. a `summarize` pass raises its conversation's lane EXACTLY ONCE, at the instruction commit,
//!      before the pass report: the transcript ends with the catalogue instruction, the store's
//!      lane is 1, and a second `turn.before` while the pass is in flight commits nothing;
//!   2. every abandon path in the ported lane slice gives the raise back: `run.failed`, a
//!      `thread.idle` that never saw an answer, and a purged conversation (which drops its undo
//!      marker instead of writing a lane onto a conversation that no longer exists);
//!   3. a finished pass keeps the raise: `turn.after` sees the tool-free answer, `thread.idle`
//!      forgets the undo, and a later terminal run event does NOT revert it;
//!   4. `exclude` mode never touches the lane, and a live `PATCH /plugins/{id}` (`mode`) reaches
//!      the already-installed policy through the store's shared settings handle;
//!   5. a refused lane write takes only a diagnostic: the compaction still commits its instruction
//!      and starts its pass;
//!   6. the raised lane is what the RECORDER stamps on the next event and what the fold paints on a
//!      turn's non-event segments (`laneOfTurn`), and the published `ContextBlock.lane` carries it.
//!
//! THE PATH UNDER TEST is the real one. The round-level cases install `ContextCompactionPlugin` on
//! a `HookBus` and dispatch `turn.before` with a `TurnControls` round over the real store; the
//! handler calls `PluginApi::runtime().try_set_context_lane`, which is `StorePluginRuntime` ->
//! `Store::set_thread_context_lane` -> the durable `contextLane`. Section 10 adds the PRODUCTION
//! path on top: a real `Store::submit_queued` drives the lane pump, which lazily installs the same
//! policies (`Store::session_plugin_bus`) and emits `turn.before` / `turn.after` / `run.*` /
//! `thread.idle` itself, so no test calls the bus by hand to reach the raise or its undo.
//!
//! The fixture is the same recorded TypeScript compaction session `tests/context_lane.rs` uses. The
//! tests strip its `contextLane` so the conversation starts on lane 0, which is the state the issue
//! says a Rust session can never leave.

use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::future::BoxFuture;
use serde_json::{Map, Value, json};

use typecrate_harness::agents::AgentCatalogue;
use typecrate_harness::config::HarnessRuntimeSettings;
use typecrate_harness::contract::{
    ContextBlock, HarnessEvent, HarnessMessage, HarnessThread, SubmitTaskRequest, TurnOutcome,
};
use typecrate_harness::events::EventHub;
use typecrate_harness::persistence::HarnessThreadRecord;
use typecrate_harness::plugin::context::{
    ContextEntry, ControlError, PluginRuntime, SendFuture, TurnControls,
};
use typecrate_harness::plugin::context_compaction::{
    CONTEXT_LIMIT_DEFAULT, ContextCompactionPlugin, PLUGIN_NAME,
};
use typecrate_harness::plugin::diagnostics::{DiagnosticEvent, DiagnosticReporter};
use typecrate_harness::plugin::event::{
    Contribution, LifecycleEvent, Payload, PendingTool, RunLifecycle, TurnAfterPayload,
    TurnBeforePayload,
};
use typecrate_harness::plugin::hooks::HookBus;
use typecrate_harness::plugin::host::{Plugin, PluginHost, PluginHostReport};
use typecrate_harness::ports::{
    ToolExecCtx, ToolExecOutcome, ToolPolicy, ToolRuntime, TurnExecutor, TurnInput,
};
use typecrate_harness::projector::TurnProjectorFactory;
use typecrate_harness::registry::HarnessRegistry;
use typecrate_harness::store::actions::StoreTaskHost;
use typecrate_harness::store::plugin_runtime::StorePluginRuntime;
use typecrate_harness::store::{self, Store, StoreConfig, TurnState};

/// The one session the recorded fixture captured, and the conversation the pass raises.
const SESSION_ID: &str = "d8aa98d7-1886-4d3f-a6db-f4869a6623d4";
const THREAD_ID: &str = "thread-1";

// ---------------------------------------------------------------------------
// Fixture access
// ---------------------------------------------------------------------------

fn fixture(name: &str) -> Value {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/lane-compaction")
        .join(name);

    let text = std::fs::read_to_string(&path)
        .unwrap_or_else(|error| panic!("{} is readable: {error}", path.display()));

    serde_json::from_str(&text)
        .unwrap_or_else(|error| panic!("{} is JSON: {error}", path.display()))
}

/// The recorded checkpoint with every conversation lane REMOVED.
///
/// The fixture was written AFTER a TypeScript compaction, so its `thread-1` already sits on lane 1.
/// The issue's criterion is that a Rust session STARTING on lane 0 reaches lane 1 by itself, so the
/// test starts from exactly that pre-compaction state (the same shaping `tests/context_lane.rs`
/// applies for its lane-free byte comparison).
fn lane_free_document() -> Value {
    let mut document = fixture("durable/state.json");

    if let Some(sessions) = document.get_mut("sessions").and_then(Value::as_array_mut) {
        for session in sessions {
            if let Some(threads) = session
                .get_mut("core")
                .and_then(|core| core.get_mut("threads"))
                .and_then(Value::as_array_mut)
            {
                for thread in threads {
                    if let Some(entries) = thread.as_object_mut() {
                        entries.remove("contextLane");
                    }
                }
            }

            // The turn/event stamps belong to the TypeScript compaction that produced the
            // fixture. Removing them leaves a genuinely pre-lane session: nothing below asserts
            // against a lane it did not raise itself.
            if let Some(turns) = session.get_mut("turns").and_then(Value::as_array_mut) {
                for turn in turns {
                    if let Some(entries) = turn.as_object_mut() {
                        entries.remove("lane");

                        if let Some(events) =
                            entries.get_mut("events").and_then(Value::as_array_mut)
                        {
                            for event in events {
                                if let Some(entries) = event.as_object_mut() {
                                    entries.remove("lane");
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    document
}

// ---------------------------------------------------------------------------
// Store doubles (the restore never runs a turn)
// ---------------------------------------------------------------------------

struct NoToolsRuntime;

impl ToolRuntime for NoToolsRuntime {
    fn declarations(&self, _policy: &ToolPolicy) -> Vec<typecrate_harness::contract::ToolDecl> {
        Vec::new()
    }

    fn summaries(&self) -> Vec<typecrate_harness::contract::ToolSummary> {
        Vec::new()
    }

    fn catalogue_summaries(&self) -> Vec<typecrate_harness::contract::ToolSummary> {
        Vec::new()
    }

    fn detail(&self, _name: &str) -> Option<typecrate_harness::contract::ToolDetail> {
        None
    }

    fn execute(&self, ctx: ToolExecCtx) -> BoxFuture<'static, ToolExecOutcome> {
        Box::pin(async move {
            ToolExecOutcome {
                ok: false,
                content: ctx.name,
                panels: None,
                media: None,
                error: Some("this store never executes a tool".to_owned()),
                duration_ms: 0,
            }
        })
    }
}

struct NeverRunsExecutor;

impl TurnExecutor for NeverRunsExecutor {
    fn run(&self, _input: TurnInput) -> BoxFuture<'static, TurnOutcome> {
        Box::pin(async move { panic!("a restore must not run a turn") })
    }
}

fn settings() -> HarnessRuntimeSettings {
    HarnessRuntimeSettings {
        base_url: "http://localhost:8800/providers/private/v1".to_owned(),
        api_key: "fixture".to_owned(),
        model: "local/basalt".to_owned(),
    }
}

static COUNTER: AtomicUsize = AtomicUsize::new(0);

/// A database root holding the lane-free fixture checkpoint under `<root>/harness/state.json`.
struct FixtureRoot {
    directory: PathBuf,
}

impl FixtureRoot {
    fn new(name: &str) -> Self {
        let sequence = COUNTER.fetch_add(1, Ordering::Relaxed);
        let directory = typecrate_harness::package_root::repo_root()
            .join("Temp")
            .join("typecrate-harness")
            .join("context-compaction")
            .join(format!("{}-{sequence}-{name}", std::process::id()));

        let _ = std::fs::remove_dir_all(&directory);
        std::fs::create_dir_all(directory.join("harness"))
            .expect("a fixture directory is creatable");

        Self { directory }
    }

    fn with_document(self, document: &Value) -> Self {
        std::fs::write(
            self.state_file(),
            serde_json::to_string(document).expect("the document serializes"),
        )
        .expect("the fixture checkpoint is writable");

        self
    }

    fn state_file(&self) -> PathBuf {
        self.directory
            .join("harness")
            .join(typecrate_harness::persistence::HARNESS_DATABASE_FILE)
    }

    fn open(&self) -> Store {
        self.open_with(Arc::new(NeverRunsExecutor))
    }

    /// The same checkpoint over a caller-chosen executor, which is how the production-pump tests
    /// give the run loop a real answer to settle.
    fn open_with(&self, executor: Arc<dyn TurnExecutor>) -> Store {
        Store::open(
            StoreConfig::at(&self.directory),
            settings(),
            Arc::new(AgentCatalogue::builtin()),
            Arc::new(NoToolsRuntime),
            executor,
            TurnProjectorFactory::new(),
            Arc::new(HarnessRegistry::shipped(&settings(), Vec::new())),
            Arc::new(EventHub::new()),
            Some(Arc::new(StoreTaskHost::new())),
        )
    }

    fn checkpoint(&self) -> Value {
        serde_json::from_str(
            &std::fs::read_to_string(self.state_file()).expect("the checkpoint is readable"),
        )
        .expect("the checkpoint is JSON")
    }
}

impl Drop for FixtureRoot {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

/// The recorded conversation's row, as `thread.idle` delivers it.
fn idle_thread() -> HarnessThreadRecord {
    HarnessThreadRecord {
        id: THREAD_ID.to_owned(),
        agent: "general".to_owned(),
        status: "idle".to_owned(),
        ..Default::default()
    }
}

/// The run identity `turn.after` / `run.*` carry.
fn run(thread_id: &str) -> RunLifecycle {
    RunLifecycle {
        thread_id: Some(thread_id.to_owned()),
        agent: "general".to_owned(),
        depth: 1,
        input: "continue".to_owned(),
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

// ---------------------------------------------------------------------------
// The round's control surface, backed by the real store
// ---------------------------------------------------------------------------

/// The run-loop seam `context-compaction` acts through. `replace_history` is a REAL durable write:
/// it sets the conversation's canonical transcript and commits the document, which is what makes
/// the instruction commit under test a commit rather than a recorded intent.
struct StoreTurnControls {
    store: Arc<Store>,
    estimate: f64,
    commits: Arc<Mutex<Vec<Vec<HarnessMessage>>>>,
    pauses: Arc<AtomicUsize>,
    resumes: Arc<AtomicUsize>,
    fail_commit: bool,
}

impl StoreTurnControls {
    fn new(
        store: Arc<Store>,
        estimate: f64,
        commits: Arc<Mutex<Vec<Vec<HarnessMessage>>>>,
    ) -> Self {
        Self {
            store,
            estimate,
            commits,
            pauses: Arc::new(AtomicUsize::new(0)),
            resumes: Arc::new(AtomicUsize::new(0)),
            fail_commit: false,
        }
    }
}

impl TurnControls for StoreTurnControls {
    fn thread_id(&self) -> &str {
        THREAD_ID
    }

    fn entries(&self) -> Vec<ContextEntry> {
        self.store
            .lock()
            .session(SESSION_ID)
            .and_then(|state| state.thread(THREAD_ID))
            .map(|thread| {
                thread
                    .messages
                    .iter()
                    .enumerate()
                    .map(|(index, message)| ContextEntry {
                        index,
                        message: message.clone(),
                        included: true,
                        reasoning_included: true,
                        estimated_tokens: 0.0,
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    fn current_messages(&self) -> Vec<HarnessMessage> {
        self.store
            .lock()
            .session(SESSION_ID)
            .and_then(|state| state.thread(THREAD_ID))
            .map(|thread| thread.messages.clone())
            .unwrap_or_default()
    }

    fn current_estimated_tokens(&self) -> f64 {
        self.estimate
    }

    fn set_included(
        &self,
        _target: &typecrate_harness::plugin::context::EntryTarget,
        _included: bool,
    ) -> Result<(), ControlError> {
        Err(ControlError::new(
            "inclusion writes are outside the lane slice",
        ))
    }

    fn set_reasoning_included(
        &self,
        _target: &typecrate_harness::plugin::context::EntryTarget,
        _included: bool,
    ) -> Result<(), ControlError> {
        Err(ControlError::new(
            "reasoning writes are outside the lane slice",
        ))
    }

    fn edit(
        &self,
        _target: &typecrate_harness::plugin::context::EntryTarget,
        _patch: &typecrate_harness::plugin::context::EditPatch,
    ) -> Result<(), ControlError> {
        Err(ControlError::new("entry edits are outside the lane slice"))
    }

    fn set_transcript(&self, _messages: &[HarnessMessage]) -> Result<(), ControlError> {
        Err(ControlError::new(
            "request-only rewrites are outside the lane slice",
        ))
    }

    fn replace_history(&self, messages: &[HarnessMessage]) -> Result<(), ControlError> {
        if self.fail_commit {
            return Err(ControlError::new(
                "the transcript writer refused the commit",
            ));
        }

        let mut inner = self.store.lock();

        {
            let state = inner
                .session_mut(SESSION_ID)
                .ok_or_else(|| ControlError::new("the session disappeared"))?;

            state.set_transcript(THREAD_ID, messages.to_vec());
        }

        let mut outcome = store::CommitOutcome::touch(SESSION_ID);

        self.store
            .commit(&inner, SESSION_ID, &mut outcome)
            .map_err(|error| ControlError::new(error.message))?;

        drop(inner);

        if let Ok(mut commits) = self.commits.lock() {
            commits.push(messages.to_vec());
        }

        Ok(())
    }

    fn pause(&self, _owner: &str) -> Result<(), ControlError> {
        self.pauses.fetch_add(1, Ordering::SeqCst);

        Ok(())
    }

    fn resume(&self, _owner: &str) -> Result<(), ControlError> {
        self.resumes.fetch_add(1, Ordering::SeqCst);

        Ok(())
    }

    fn has_persistent_thread(&self) -> bool {
        true
    }
}

// ---------------------------------------------------------------------------
// The diagnostic probe and the plugin host
// ---------------------------------------------------------------------------

/// Records each report TOGETHER with the lane the store has at report time, which is how the test
/// proves the bump preceded the pass report.
struct LaneProbeReporter {
    store: Arc<Store>,
    records: Mutex<Vec<(String, Option<u64>)>>,
}

impl LaneProbeReporter {
    fn new(store: Arc<Store>) -> Self {
        Self {
            store,
            records: Mutex::new(Vec::new()),
        }
    }

    fn messages(&self) -> Vec<String> {
        self.records
            .lock()
            .map(|records| records.iter().map(|(message, _)| message.clone()).collect())
            .unwrap_or_default()
    }

    /// The lane at the moment the LAST report whose text contains `needle` fired.
    fn lane_at(&self, needle: &str) -> Option<Option<u64>> {
        self.records.lock().ok().and_then(|records| {
            records
                .iter()
                .rfind(|(message, _)| message.contains(needle))
                .map(|(_, lane)| *lane)
        })
    }
}

impl DiagnosticReporter for LaneProbeReporter {
    fn report(&self, event: DiagnosticEvent) {
        let lane = self
            .store
            .thread_context_lane(SESSION_ID, THREAD_ID)
            .ok()
            .flatten();

        if let Ok(mut records) = self.records.lock() {
            records.push((event.message, lane));
        }
    }
}

/// Installs ONLY the compaction policy on a fresh bus, over the caller's runtime and reporter.
fn compaction_host(
    store: &Arc<Store>,
    runtime: Arc<dyn PluginRuntime>,
    reporter: Arc<dyn DiagnosticReporter>,
    plugin: &ContextCompactionPlugin,
) -> (Arc<HookBus>, PluginHostReport) {
    let bus = Arc::new(HookBus::new());
    let settings = store.plugin_settings_handle();
    let builtins: [&dyn Plugin; 1] = [plugin];

    let no_plugins: [&dyn Plugin; 0] = [];

    let report = PluginHost::run(&builtins, &no_plugins, &bus, settings, reporter, runtime)
        .expect("the shipped compaction policy installs");

    (bus, report)
}

fn turn_before_payload(estimate: f64) -> Payload {
    Payload::TurnBefore(TurnBeforePayload {
        thread_id: THREAD_ID.to_owned(),
        agent: "general".to_owned(),
        iteration: 1,
        actor_key: format!("thread:{THREAD_ID}"),
        branch_id: None,
        estimated_tokens: estimate,
    })
}

/// One `turn.before` round over the real store, with the estimate the trigger compares.
async fn dispatch_turn_before(
    bus: &HookBus,
    store: &Arc<Store>,
    estimate: f64,
    commits: &Arc<Mutex<Vec<Vec<HarnessMessage>>>>,
) -> Contribution {
    let turn = Arc::new(StoreTurnControls::new(
        Arc::clone(store),
        estimate,
        Arc::clone(commits),
    ));

    bus.emit_with(
        LifecycleEvent::TurnBefore,
        turn_before_payload(estimate),
        turn,
    )
    .await
}

fn mode_patch(mode: &str) -> Map<String, Value> {
    serde_json::from_value(json!({ "mode": mode })).expect("the patch is an object")
}

// ---------------------------------------------------------------------------
// 1. The raise (issue criterion 1)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_summarize_compaction_raises_the_lane_at_the_instruction_commit() {
    let root = FixtureRoot::new("raise").with_document(&lane_free_document());
    let store = Arc::new(root.open());

    // The pre-compaction state the issue names: the conversation has never moved a lane.
    assert_eq!(
        store.thread_context_lane(SESSION_ID, THREAD_ID),
        Ok(None),
        "the fixture shaping starts the conversation on lane 0"
    );

    let plugin = ContextCompactionPlugin::new();
    let probe = Arc::new(LaneProbeReporter::new(Arc::clone(&store)));
    let runtime: Arc<dyn PluginRuntime> =
        Arc::new(StorePluginRuntime::new(Arc::clone(&store), SESSION_ID));
    let (bus, report) = compaction_host(&store, runtime, probe.clone(), &plugin);

    assert_eq!(report.names(), ["context-compaction"]);
    assert!(report.is_builtin(PLUGIN_NAME));

    let commits = Arc::new(Mutex::new(Vec::new()));
    let contribution =
        dispatch_turn_before(&bus, &store, CONTEXT_LIMIT_DEFAULT + 50_000.0, &commits).await;

    assert_eq!(contribution, Contribution::nothing());

    // THE INSTRUCTION COMMIT: one rewrite, whose last entry is the catalogue instruction.
    let committed = commits.lock().map(|list| list.clone()).unwrap_or_default();

    assert_eq!(committed.len(), 1);

    let instruction = typecrate_harness::plugins::system_prompt_of(PLUGIN_NAME)
        .expect("the catalogue carries compaction's prompt");

    assert_eq!(
        committed[0].last(),
        Some(&HarnessMessage::User {
            content: instruction.to_owned(),
            attachments: Vec::new(),
            included: None,
            message_id: None,
        })
    );

    // THE RAISE: exactly one lane, already durable.
    assert_eq!(
        store.thread_context_lane(SESSION_ID, THREAD_ID),
        Ok(Some(1))
    );
    assert_eq!(plugin.pended(), vec![THREAD_ID.to_owned()]);

    // BEFORE THE PASS REPORT: the probe read the store when the report fired.
    assert_eq!(
        probe.lane_at("parked thread"),
        Some(Some(1)),
        "the bump must land before the pass report, or the report describes a bar that did not move"
    );

    // PERSISTED: the document's `core.threads[].contextLane` is the one the recorder will read on
    // the next event after a restart.
    let checkpoint = root.checkpoint();

    assert_eq!(
        checkpoint["sessions"][0]["core"]["threads"][0]["contextLane"],
        json!(1)
    );

    // EXACTLY ONCE: a second boundary while the pass is in flight commits nothing and does not
    // bump again.
    let second =
        dispatch_turn_before(&bus, &store, CONTEXT_LIMIT_DEFAULT + 50_000.0, &commits).await;

    assert_eq!(second, Contribution::nothing());
    assert_eq!(
        commits.lock().map(|list| list.len()).unwrap_or_default(),
        1,
        "a compacting pass must not start a second one"
    );
    assert_eq!(
        store.thread_context_lane(SESSION_ID, THREAD_ID),
        Ok(Some(1))
    );
}

// ---------------------------------------------------------------------------
// 2. Keep on a finished pass
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_finished_summarize_keeps_the_raise_and_a_terminal_run_does_not_revert_it() {
    let root = FixtureRoot::new("keep").with_document(&lane_free_document());
    let store = Arc::new(root.open());
    let plugin = ContextCompactionPlugin::new();
    let probe = Arc::new(LaneProbeReporter::new(Arc::clone(&store)));
    let runtime: Arc<dyn PluginRuntime> =
        Arc::new(StorePluginRuntime::new(Arc::clone(&store), SESSION_ID));
    let (bus, _report) = compaction_host(&store, runtime, probe.clone(), &plugin);

    let commits = Arc::new(Mutex::new(Vec::new()));

    dispatch_turn_before(&bus, &store, CONTEXT_LIMIT_DEFAULT + 1.0, &commits).await;

    assert_eq!(plugin.pended(), vec![THREAD_ID.to_owned()]);

    // The model answered with a tool-free assistant message: the pass is `finishing`, and the
    // bump is real. `thread.idle` is the keep point.
    bus.emit(
        LifecycleEvent::TurnAfter,
        Payload::TurnAfter(TurnAfterPayload {
            run: run(THREAD_ID),
            message: assistant("## Objective\n- port the lane"),
        }),
    )
    .await;

    bus.emit(
        LifecycleEvent::ThreadIdle,
        Payload::Thread(Box::new(idle_thread())),
    )
    .await;

    assert!(
        plugin.pended().is_empty(),
        "the idle finalize forgets the undo marker"
    );
    assert_eq!(
        store.thread_context_lane(SESSION_ID, THREAD_ID),
        Ok(Some(1))
    );

    // A terminal run event afterwards must not undo a bump that was kept: the phase is gone.
    bus.emit(
        LifecycleEvent::RunFailed,
        Payload::RunFailed {
            run: run(THREAD_ID),
            error: "a later, unrelated failure".to_owned(),
        },
    )
    .await;

    assert_eq!(
        store.thread_context_lane(SESSION_ID, THREAD_ID),
        Ok(Some(1))
    );
    assert_eq!(
        root.checkpoint()["sessions"][0]["core"]["threads"][0]["contextLane"],
        json!(1)
    );
}

// ---------------------------------------------------------------------------
// 3. Abandon paths (issue criterion 1, "every abandon path reverts it")
// ---------------------------------------------------------------------------

#[tokio::test]
async fn an_abandoned_summarize_reverts_the_raise_on_run_failure() {
    let root = FixtureRoot::new("abandon-failed").with_document(&lane_free_document());
    let store = Arc::new(root.open());
    let plugin = ContextCompactionPlugin::new();
    let probe = Arc::new(LaneProbeReporter::new(Arc::clone(&store)));
    let runtime: Arc<dyn PluginRuntime> =
        Arc::new(StorePluginRuntime::new(Arc::clone(&store), SESSION_ID));
    let (bus, _report) = compaction_host(&store, runtime, probe.clone(), &plugin);

    let commits = Arc::new(Mutex::new(Vec::new()));

    dispatch_turn_before(&bus, &store, CONTEXT_LIMIT_DEFAULT + 1.0, &commits).await;

    assert_eq!(
        store.thread_context_lane(SESSION_ID, THREAD_ID),
        Ok(Some(1))
    );

    bus.emit(
        LifecycleEvent::RunFailed,
        Payload::RunFailed {
            run: run(THREAD_ID),
            error: "the run's own rollback removed the instruction".to_owned(),
        },
    )
    .await;

    assert_eq!(
        store.thread_context_lane(SESSION_ID, THREAD_ID),
        Ok(None),
        "an abandoned pass gives the lane back"
    );
    assert!(plugin.pended().is_empty());
    assert!(
        probe
            .messages()
            .iter()
            .any(|message| message.contains("abandoned its summarize pass")),
        "the abandon is reported"
    );

    // The durable document no longer writes the key at all (`LaneStamp`: 0 is absence).
    assert_eq!(
        root.checkpoint()["sessions"][0]["core"]["threads"][0].get("contextLane"),
        None
    );
}

#[tokio::test]
async fn an_idle_compacting_pass_without_an_answer_reverts_the_raise() {
    let root = FixtureRoot::new("abandon-idle").with_document(&lane_free_document());
    let store = Arc::new(root.open());
    let plugin = ContextCompactionPlugin::new();
    let probe = Arc::new(LaneProbeReporter::new(Arc::clone(&store)));
    let runtime: Arc<dyn PluginRuntime> =
        Arc::new(StorePluginRuntime::new(Arc::clone(&store), SESSION_ID));
    let (bus, _report) = compaction_host(&store, runtime, probe.clone(), &plugin);

    let commits = Arc::new(Mutex::new(Vec::new()));

    dispatch_turn_before(&bus, &store, CONTEXT_LIMIT_DEFAULT + 1.0, &commits).await;

    assert_eq!(
        store.thread_context_lane(SESSION_ID, THREAD_ID),
        Ok(Some(1))
    );

    // `thread.idle` with the phase still `compacting`: the instruction never got an answer.
    bus.emit(
        LifecycleEvent::ThreadIdle,
        Payload::Thread(Box::new(idle_thread())),
    )
    .await;

    assert_eq!(store.thread_context_lane(SESSION_ID, THREAD_ID), Ok(None));
    assert!(plugin.pended().is_empty());
}

// ---------------------------------------------------------------------------
// 4. Exclude never bumps, and a live settings patch reaches the plugin
// ---------------------------------------------------------------------------

#[tokio::test]
async fn an_exclude_pass_never_touches_the_lane_and_a_live_patch_reaches_the_policy() {
    let root = FixtureRoot::new("exclude").with_document(&lane_free_document());
    let store = Arc::new(root.open());
    let plugin = ContextCompactionPlugin::new();
    let probe = Arc::new(LaneProbeReporter::new(Arc::clone(&store)));
    let runtime: Arc<dyn PluginRuntime> =
        Arc::new(StorePluginRuntime::new(Arc::clone(&store), SESSION_ID));
    let (bus, _report) = compaction_host(&store, runtime, probe.clone(), &plugin);

    // A real store patch through the shared handle, AFTER the host installed the policy.
    store
        .update_plugin_settings(PLUGIN_NAME, &mode_patch("exclude"))
        .expect("executor mode is a declared value");

    let commits = Arc::new(Mutex::new(Vec::new()));

    dispatch_turn_before(&bus, &store, CONTEXT_LIMIT_DEFAULT + 50_000.0, &commits).await;

    assert!(
        commits.lock().map(|list| list.is_empty()).unwrap_or(true),
        "exclude mode does not commit a summary instruction"
    );
    assert_eq!(
        store.thread_context_lane(SESSION_ID, THREAD_ID),
        Ok(None),
        "exclude mode never bumps: a prune is not a remembered boundary"
    );
    assert!(plugin.pended().is_empty());
    assert!(
        probe.messages().is_empty(),
        "an exclude pass makes no summarize report"
    );

    // Flip the live setting back: the SAME installed policy sees the new value on the next turn.
    store
        .update_plugin_settings(PLUGIN_NAME, &mode_patch("summarize"))
        .expect("summarize is a declared value");

    dispatch_turn_before(&bus, &store, CONTEXT_LIMIT_DEFAULT + 50_000.0, &commits).await;

    assert_eq!(commits.lock().map(|list| list.len()).unwrap_or_default(), 1);
    assert_eq!(
        store.thread_context_lane(SESSION_ID, THREAD_ID),
        Ok(Some(1)),
        "the settings provider is the store's own handle, not a stale copy"
    );
}

// ---------------------------------------------------------------------------
// 5. A refused lane write is only a diagnostic
// ---------------------------------------------------------------------------

/// A runtime that answers the reads but refuses every lane write, which is TS's "setContextLane
/// threw" case. The compaction must still run.
struct RefusingLaneRuntime {
    store: Arc<Store>,
    attempts: Mutex<Vec<(String, u64)>>,
}

impl RefusingLaneRuntime {
    fn new(store: Arc<Store>) -> Self {
        Self {
            store,
            attempts: Mutex::new(Vec::new()),
        }
    }
}

impl PluginRuntime for RefusingLaneRuntime {
    fn agent_model(&self, _agent: &str) -> Option<String> {
        None
    }

    fn async_pending(&self) -> Vec<PendingTool> {
        Vec::new()
    }

    fn context_lane(&self, thread_id: &str) -> Option<u64> {
        self.store
            .thread_context_lane(SESSION_ID, thread_id)
            .ok()
            .flatten()
    }

    fn set_context_lane(&self, _thread_id: &str, _lane: u64) {}

    fn try_set_context_lane(&self, thread_id: &str, lane: u64) -> Result<(), ControlError> {
        if let Ok(mut attempts) = self.attempts.lock() {
            attempts.push((thread_id.to_owned(), lane));
        }

        Err(ControlError::new("the lane store refused the write"))
    }

    fn thread_exists(&self, thread_id: &str) -> bool {
        self.store.has_thread(SESSION_ID, thread_id)
    }

    fn thread_send(&self, _thread_id: &str, _input: &str) -> SendFuture {
        Box::pin(async { Err(ControlError::new("not integrated")) })
    }
}

#[tokio::test]
async fn a_refused_lane_write_reports_and_the_compaction_still_starts() {
    let root = FixtureRoot::new("refused-lane").with_document(&lane_free_document());
    let store = Arc::new(root.open());
    let plugin = ContextCompactionPlugin::new();
    let probe = Arc::new(LaneProbeReporter::new(Arc::clone(&store)));
    let runtime = Arc::new(RefusingLaneRuntime::new(Arc::clone(&store)));
    let (bus, _report) = compaction_host(&store, runtime.clone(), probe.clone(), &plugin);

    let commits = Arc::new(Mutex::new(Vec::new()));

    dispatch_turn_before(&bus, &store, CONTEXT_LIMIT_DEFAULT + 1.0, &commits).await;

    // The compaction STARTED: the instruction is committed.
    assert_eq!(commits.lock().map(|list| list.len()).unwrap_or_default(), 1);

    // The raise was refused: no lane, no undo marker, and ONE diagnostic saying so.
    assert_eq!(store.thread_context_lane(SESSION_ID, THREAD_ID), Ok(None));
    assert!(plugin.pended().is_empty());
    assert_eq!(
        runtime
            .attempts
            .lock()
            .map(|list| list.clone())
            .unwrap_or_default(),
        vec![(THREAD_ID.to_owned(), 1)]
    );

    let messages = probe.messages();

    assert!(
        messages
            .iter()
            .any(|message| message.contains("could not raise the display lane")),
        "a refused write takes a diagnostic and nothing else: {messages:?}"
    );
    assert!(
        messages
            .iter()
            .any(|message| message.contains("parked thread")),
        "the compaction still reports its pass: {messages:?}"
    );

    // The pass is in flight, so a second boundary does not start another one even though the
    // lane never moved.
    dispatch_turn_before(&bus, &store, CONTEXT_LIMIT_DEFAULT + 1.0, &commits).await;

    assert_eq!(commits.lock().map(|list| list.len()).unwrap_or_default(), 1);
}

// ---------------------------------------------------------------------------
// 6. A purged conversation drops the undo instead of writing a lane onto it
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_purged_conversation_drops_the_undo_instead_of_writing_a_lane_onto_it() {
    let root = FixtureRoot::new("purged").with_document(&lane_free_document());
    let store = Arc::new(root.open());
    let plugin = ContextCompactionPlugin::new();
    let probe = Arc::new(LaneProbeReporter::new(Arc::clone(&store)));
    let runtime: Arc<dyn PluginRuntime> =
        Arc::new(StorePluginRuntime::new(Arc::clone(&store), SESSION_ID));
    let (bus, _report) = compaction_host(&store, runtime, probe.clone(), &plugin);

    let commits = Arc::new(Mutex::new(Vec::new()));

    dispatch_turn_before(&bus, &store, CONTEXT_LIMIT_DEFAULT + 1.0, &commits).await;

    assert_eq!(plugin.pended(), vec![THREAD_ID.to_owned()]);

    // Purge the conversation while the pass is in flight.
    store
        .delete_thread(SESSION_ID, THREAD_ID)
        .await
        .expect("an idle conversation is deletable");

    assert!(!store.has_thread(SESSION_ID, THREAD_ID));

    // The idle hook still fires for the pass; its finalize must DROP the undo marker rather than
    // attempt a write a deleted conversation would refuse.
    bus.emit(
        LifecycleEvent::ThreadIdle,
        Payload::Thread(Box::new(idle_thread())),
    )
    .await;

    assert!(
        plugin.pended().is_empty(),
        "the marker dies with the conversation"
    );

    let messages = probe.messages();

    assert!(
        !messages
            .iter()
            .any(|message| message.contains("could not restore the display lane")),
        "no write was attempted against the purged conversation: {messages:?}"
    );
}

// ---------------------------------------------------------------------------
// 7. The recorder and the fold consume the raised lane (issue criterion 2)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_raised_lane_is_stamped_on_the_next_event_and_painted_on_the_turn() {
    let root = FixtureRoot::new("fold").with_document(&lane_free_document());
    let store = Arc::new(root.open());
    let plugin = ContextCompactionPlugin::new();
    let probe = Arc::new(LaneProbeReporter::new(Arc::clone(&store)));
    let runtime: Arc<dyn PluginRuntime> =
        Arc::new(StorePluginRuntime::new(Arc::clone(&store), SESSION_ID));
    let (bus, _report) = compaction_host(&store, runtime, probe.clone(), &plugin);

    let commits = Arc::new(Mutex::new(Vec::new()));

    dispatch_turn_before(&bus, &store, CONTEXT_LIMIT_DEFAULT + 1.0, &commits).await;
    bus.emit(
        LifecycleEvent::TurnAfter,
        Payload::TurnAfter(TurnAfterPayload {
            run: run(THREAD_ID),
            message: assistant("summary"),
        }),
    )
    .await;
    bus.emit(
        LifecycleEvent::ThreadIdle,
        Payload::Thread(Box::new(idle_thread())),
    )
    .await;

    let raised = store
        .thread_context_lane(SESSION_ID, THREAD_ID)
        .expect("the conversation still exists")
        .expect("the pass raised the lane");

    assert_eq!(raised, 1);

    // THE RECORDER: the next event is stamped with the conversation's live lane. The caller reads
    // that figure the way `store/actions.rs` does - through `context_lane_of` - then hands it to
    // `TurnState::record_event`.
    let record = typecrate_harness::persistence::SessionTurn {
        id: "turn-after-compaction".to_owned(),
        index: 0,
        prompt: "continue".to_owned(),
        thread_id: Some(THREAD_ID.to_owned()),
        thread_label: Some("GL1".to_owned()),
        lane: Some(raised),
        status: "running".to_owned(),
        started_at: Some(10),
        updated_at: 10,
        ..Default::default()
    };

    let mut turn = TurnState::new(store.as_ref(), record);

    turn.record_event(
        &HarnessEvent::Text {
            agent: "general".to_owned(),
            delta: "the summary answer".to_owned(),
            // The conversation's own invocation frame: this is what opens the ROOT section and
            // seeds its non-event segments. A threadless frame mints an inline section instead,
            // which would not exercise `laneOfTurn`.
            thread: Some(HarnessThread {
                id: "invocation-after-compaction".to_owned(),
                parent_id: None,
                call_id: None,
                input: None,
                kind: None,
                branch_id: None,
            }),
        },
        11,
        Some(raised),
    );

    assert_eq!(turn.record.events.len(), 1);
    assert_eq!(
        turn.record.events[0].lane,
        Some(1),
        "the recorder stamps the raised lane on the next event"
    );

    // THE FOLD (`laneOfTurn`): the turn STARTED on lane 1, so its non-event prompt segment is lane
    // 1 as well; the event-driven segment takes its own stamp.
    let display = turn.display();
    let blocks = display["sections"][0]["context"]
        .as_array()
        .cloned()
        .unwrap_or_default();

    let block = |id: &str| -> Value {
        blocks
            .iter()
            .find(|block| block["id"] == json!(id))
            .cloned()
            .unwrap_or_else(|| panic!("the fold mints {id}: {display}"))
    };

    assert_eq!(block("0-user-prompt")["lane"], json!(1));
    assert_eq!(block("0-assistant-0")["lane"], json!(1));

    // THE PUBLISHED SHAPE: the same folded block decodes into `ContextBlock` with its lane.
    let published: ContextBlock = serde_json::from_value(block("0-user-prompt"))
        .expect("a folded block is a valid contract block");

    assert_eq!(published.lane, Some(1));
}

// ---------------------------------------------------------------------------
// 8. A raise INSIDE a running turn splits that turn's bar into two rows
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_raise_inside_a_running_turn_splits_its_bar_into_two_rows() {
    let root = FixtureRoot::new("two-rows").with_document(&lane_free_document());
    let store = Arc::new(root.open());
    let plugin = ContextCompactionPlugin::new();
    let probe = Arc::new(LaneProbeReporter::new(Arc::clone(&store)));
    let runtime: Arc<dyn PluginRuntime> =
        Arc::new(StorePluginRuntime::new(Arc::clone(&store), SESSION_ID));
    let (bus, _report) = compaction_host(&store, runtime, probe.clone(), &plugin);

    // The turn STARTS on lane 0 (the recorded fixture's seed-turn state).
    let record = typecrate_harness::persistence::SessionTurn {
        id: "turn-with-a-mid-run-boundary".to_owned(),
        index: 0,
        prompt: "do the work".to_owned(),
        thread_id: Some(THREAD_ID.to_owned()),
        thread_label: Some("GL1".to_owned()),
        lane: None,
        status: "running".to_owned(),
        started_at: Some(10),
        updated_at: 10,
        ..Default::default()
    };

    let mut turn = TurnState::new(store.as_ref(), record);
    let frame = |delta: &str| HarnessEvent::Text {
        agent: "general".to_owned(),
        delta: delta.to_owned(),
        thread: Some(HarnessThread {
            id: "invocation-mid-run".to_owned(),
            parent_id: None,
            call_id: None,
            input: None,
            kind: None,
            branch_id: None,
        }),
    };

    // The pre-compaction event: the conversation's lane is still 0, so no stamp is written.
    turn.record_event(&frame("before the boundary"), 11, None);

    assert_eq!(turn.record.events[0].lane, None);

    // The summarize pass raises the lane mid-run; the recorder reads the conversation live.
    let commits = Arc::new(Mutex::new(Vec::new()));

    dispatch_turn_before(&bus, &store, CONTEXT_LIMIT_DEFAULT + 1.0, &commits).await;

    let raised = store
        .thread_context_lane(SESSION_ID, THREAD_ID)
        .expect("the conversation still exists")
        .expect("the pass raised the lane");

    // The NEXT event of the SAME turn carries the raised lane. A REASONING delta opens its own
    // bar window, so this is a segment minted after the bump rather than a patch of the row that
    // already exists (two consecutive text deltas would merge into one segment).
    turn.record_event(
        &HarnessEvent::Reasoning {
            agent: "general".to_owned(),
            delta: "after the boundary".to_owned(),
            thread: Some(HarnessThread {
                id: "invocation-mid-run".to_owned(),
                parent_id: None,
                call_id: None,
                input: None,
                kind: None,
                branch_id: None,
            }),
        },
        12,
        Some(raised),
    );

    assert_eq!(turn.record.events[1].lane, Some(1));

    let display = turn.display();
    let blocks = display["sections"][0]["context"]
        .as_array()
        .cloned()
        .unwrap_or_default();

    let block = |id: &str| -> Value {
        blocks
            .iter()
            .find(|block| block["id"] == json!(id))
            .cloned()
            .unwrap_or_else(|| panic!("the fold mints {id}: {display}"))
    };

    // THE TWO-ROW CASE: the non-event prompt took the turn's starting lane (0, so no key), the
    // pre-boundary answer is row 0, and the post-boundary reasoning row is lane 1 - in ONE turn's
    // bar.
    assert_eq!(block("0-user-prompt").get("lane"), None);
    assert_eq!(block("0-assistant-0").get("lane"), None);
    assert_eq!(block("0-reasoning-1")["lane"], json!(1));
}

// ---------------------------------------------------------------------------
// 9. The production installer is the same path
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// 10. The production run loop: a real submit dispatches `turn.before`
// ---------------------------------------------------------------------------

/// The executor the production-pump tests hand the real store: it records the transcript the pump
/// committed, answers with a tool-free assistant message (the summarize pass's answer), and can be
/// told to fail. It emits one `Text` frame so the recorder stamps a real event in the run.
struct PumpExecutor {
    transcripts: Mutex<Vec<Vec<HarnessMessage>>>,
    fail: bool,
}

impl PumpExecutor {
    fn new(fail: bool) -> Self {
        Self {
            transcripts: Mutex::new(Vec::new()),
            fail,
        }
    }
}

impl TurnExecutor for PumpExecutor {
    fn run(&self, input: TurnInput) -> BoxFuture<'static, TurnOutcome> {
        self.transcripts
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(input.transcript.clone());

        // The run's own transcript starts from what the store/pump handed in: a summarize pass's
        // committed instruction must already be there, or the production hook never fired.
        let mut messages = input.transcript.clone();

        messages.push(HarnessMessage::User {
            content: input.prompt.clone(),
            attachments: input.attachments.clone(),
            included: None,
            message_id: None,
        });

        if !self.fail {
            messages.push(assistant("## Objective\n- production summarize answer"));
        }

        let fail = self.fail;
        let emit = Arc::clone(&input.emit);

        Box::pin(async move {
            emit(HarnessEvent::Text {
                agent: "general".to_owned(),
                delta: "the run's answer".to_owned(),
                thread: None,
            });

            TurnOutcome {
                usage: None,
                error: fail.then(|| "the scripted provider failed".to_owned()),
                cancelled: false,
                // A failed run hands back NO messages: the store's contract reads that as "the
                // executor changed nothing", so the committed instruction stays while the lane
                // revert is the thing under test.
                messages: if fail { Vec::new() } else { messages },
                stop_reason: None,
                unused_steering: Vec::new(),
            }
        })
    }
}

fn context_limit_patch(limit: u64) -> Map<String, Value> {
    serde_json::from_value(json!({ "contextLimit": limit })).expect("the patch is an object")
}

fn instruction_count(messages: &[HarnessMessage]) -> usize {
    let instruction = typecrate_harness::plugins::system_prompt_of(PLUGIN_NAME)
        .expect("the catalogue carries compaction's prompt");

    messages
        .iter()
        .filter(|message| {
            matches!(message, HarnessMessage::User { content, .. } if content == instruction)
        })
        .count()
}

/// Polls the STORE's own turn record until settlement, like the real HTTP surface's 202 +
/// `turn.upsert` sequence; no test-only signal shortcuts the pump.
async fn wait_turn_settled(store: &Store, turn_id: &str) -> String {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);

    loop {
        let status = {
            let inner = store.lock();

            inner
                .session(SESSION_ID)
                .and_then(|state| state.turn(turn_id))
                .map(|turn| turn.record.status.clone())
                .expect("the submitted turn exists")
        };

        if matches!(status.as_str(), "done" | "error" | "cancelled") {
            return status;
        }

        assert!(
            tokio::time::Instant::now() < deadline,
            "the production pump never settled turn {turn_id}"
        );

        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

/// A real summarize pass goes through `Store::submit_queued` -> the lane pump -> the session's
/// installed `ContextCompactionPlugin` -> `turn.before`. Nothing here calls the bus by hand.
#[tokio::test]
async fn a_real_submit_through_the_run_loop_raises_the_lane_once_and_keeps_it() {
    let root = FixtureRoot::new("pump-raise").with_document(&lane_free_document());
    let executor = Arc::new(PumpExecutor::new(false));
    let store = Arc::new(root.open_with(executor.clone()));

    // The descriptor's minimum is the threshold: the recorded conversation is far above it, so the
    // production trigger fires without any test-only estimate injection.
    store
        .update_plugin_settings(PLUGIN_NAME, &context_limit_patch(1000))
        .expect("contextLimit 1000 is a declared, in-bounds value");

    let before = store
        .thread_messages(SESSION_ID, THREAD_ID)
        .expect("the recorded conversation exists");
    let before_instructions = instruction_count(&before);

    assert_eq!(
        store.thread_context_lane(SESSION_ID, THREAD_ID),
        Ok(None),
        "the fixture shaping starts the conversation on lane 0"
    );

    let receipt = store
        .submit_queued(
            SESSION_ID,
            SubmitTaskRequest {
                input: "continue the port".to_owned(),
                attachments: Vec::new(),
                references: Vec::new(),
                thread_id: Some(THREAD_ID.to_owned()),
            },
        )
        .await
        .expect("the recorded conversation accepts a submit");

    assert_eq!(wait_turn_settled(&store, &receipt.turn_id).await, "done");

    // THE RAISE: exactly one lane (a second bump would read 2), already durable.
    assert_eq!(
        store.thread_context_lane(SESSION_ID, THREAD_ID),
        Ok(Some(1)),
        "the production turn.before round raised the lane"
    );

    // AT THE INSTRUCTION COMMIT: exactly one instruction was appended to the canonical transcript,
    // and the executor was handed that same committed transcript.
    let after = store
        .thread_messages(SESSION_ID, THREAD_ID)
        .expect("the conversation still exists");

    assert_eq!(instruction_count(&after), before_instructions + 1);

    let seen = executor
        .transcripts
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();

    assert_eq!(seen.len(), 1, "one real run executed the submitted turn");
    assert_eq!(
        instruction_count(&seen[0]),
        before_instructions + 1,
        "the executor ran on the transcript the round committed"
    );

    // PERSISTED: the document carries the lane a restart/replay will read, and the pass report the
    // handler emitted AFTER the bump landed in the session's own diagnostic journal.
    let checkpoint = root.checkpoint();

    assert_eq!(
        checkpoint["sessions"][0]["core"]["threads"][0]["contextLane"],
        json!(1)
    );
    assert!(
        checkpoint["sessions"][0]["pluginDiagnostics"]
            .as_array()
            .is_some_and(|entries| entries.iter().any(|entry| {
                entry["message"]
                    .as_str()
                    .is_some_and(|message| message.contains("parked thread"))
            })),
        "the production round reported its summarize pass: {}",
        checkpoint["sessions"][0]["pluginDiagnostics"]
    );

    // THE RECORDER saw the raised lane on the run's own event: the bump fired BEFORE the executor
    // was handed the run, not at settlement.
    let lanes = {
        let inner = store.lock();
        inner
            .session(SESSION_ID)
            .and_then(|state| state.turn(&receipt.turn_id))
            .map(|turn| {
                turn.record
                    .events
                    .iter()
                    .map(|event| event.lane)
                    .collect::<Vec<_>>()
            })
            .expect("the settled turn exists")
    };

    assert_eq!(lanes, vec![Some(1)]);

    // KEEP: the tool-free answer reached `turn.after` (phase `finishing`) before the pump's
    // `thread.idle`. Had the phase still been `compacting`, that idle would have reverted the bump to
    // lane 0; lane 1 here is the production keep path.
    assert_eq!(
        store.thread_context_lane(SESSION_ID, THREAD_ID),
        Ok(Some(1))
    );
}

/// The abandon half of the same production path: a run that fails after the instruction commit
/// emits `run.failed`, and the plugin's revert runs without any test-driven bus dispatch.
#[tokio::test]
async fn a_real_submit_whose_run_fails_reverts_the_raise() {
    let root = FixtureRoot::new("pump-revert").with_document(&lane_free_document());
    let executor = Arc::new(PumpExecutor::new(true));
    let store = Arc::new(root.open_with(executor));

    store
        .update_plugin_settings(PLUGIN_NAME, &context_limit_patch(1000))
        .expect("contextLimit 1000 is a declared, in-bounds value");

    let before = store
        .thread_messages(SESSION_ID, THREAD_ID)
        .expect("the recorded conversation exists");
    let before_instructions = instruction_count(&before);

    let receipt = store
        .submit_queued(
            SESSION_ID,
            SubmitTaskRequest {
                input: "continue the port".to_owned(),
                attachments: Vec::new(),
                references: Vec::new(),
                thread_id: Some(THREAD_ID.to_owned()),
            },
        )
        .await
        .expect("the recorded conversation accepts a submit");

    assert_eq!(wait_turn_settled(&store, &receipt.turn_id).await, "error");

    // The commit happened (the instruction is in the canonical transcript)...
    let after = store
        .thread_messages(SESSION_ID, THREAD_ID)
        .expect("the conversation still exists");

    assert_eq!(instruction_count(&after), before_instructions + 1);

    // ...and the abandoned pass gave the lane back through the production `run.failed` hook.
    assert_eq!(
        store.thread_context_lane(SESSION_ID, THREAD_ID),
        Ok(None),
        "an abandoned summarize pass reverts the raise"
    );

    // A lane of 0 is ABSENCE: the durable document writes no key at all.
    assert_eq!(
        root.checkpoint()["sessions"][0]["core"]["threads"][0].get("contextLane"),
        None
    );
}

#[tokio::test]
async fn the_session_installer_registers_the_compaction_policy_and_shares_the_settings() {
    let root = FixtureRoot::new("installer").with_document(&lane_free_document());
    let store = Arc::new(root.open());

    let installed = typecrate_harness::store::plugin_runtime::install_session_plugins(
        Arc::clone(&store),
        SESSION_ID,
    )
    .expect("the shipped policies install");

    assert_eq!(
        installed.report.names(),
        ["async-ping", "context-compaction"]
    );
    assert!(installed.report.is_builtin("context-compaction"));
    assert_eq!(
        installed.report.subscribed("context-compaction"),
        vec![
            "turn.before",
            "turn.after",
            "thread.idle",
            "run.finished",
            "run.failed"
        ]
    );

    // The installed runtime is the store's own: a lane write through it is durable.
    installed
        .runtime
        .try_set_context_lane(THREAD_ID, 3)
        .expect("the conversation exists");

    assert_eq!(
        store.thread_context_lane(SESSION_ID, THREAD_ID),
        Ok(Some(3))
    );
    assert_eq!(
        root.checkpoint()["sessions"][0]["core"]["threads"][0]["contextLane"],
        json!(3)
    );
}
