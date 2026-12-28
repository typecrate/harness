//! Deterministic pins for the Rust `chat-preload` catalogue, resolver, hook priorities and
//! request-only accounting. Expected messages are complete values, never range checks.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use futures_util::future::BoxFuture;
use serde_json::{Map, Value, json};
use typecrate_harness::agents::AgentCatalogue;
use typecrate_harness::config::HarnessRuntimeSettings;
use typecrate_harness::contract::{
    AttachmentKind, CreateSessionRequest, HarnessAttachment, HarnessMessage, HarnessToolCall,
    SubmitTaskRequest, ToolDecl, ToolSummary, TurnOutcome, UpdateThreadTranscriptRequest,
};
use typecrate_harness::core_pruning::estimate_context_tokens;
use typecrate_harness::events::EventHub;
use typecrate_harness::package_root;
use typecrate_harness::plugin::context::{
    ContextEntry, ControlError, EditPatch, EntryTarget, NullRuntime, PluginRuntime, TurnControls,
};
use typecrate_harness::plugin::diagnostics::{
    DiagnosticReporter, RecordingDiagnosticSink, SinkReporter,
};
use typecrate_harness::plugin::event::{
    Contribution, LifecycleEvent, Payload, TurnBeforePayload, TurnDecision,
};
use typecrate_harness::plugin::hooks::{HookBus, HookOptions, ModelRound};
use typecrate_harness::plugin::host::{PluginHost, SettingsProviderFactory};
use typecrate_harness::plugin::settings::SettingsProvider;
use typecrate_harness::plugin::{
    CHAT_PRELOAD_PLUGIN_NAME, CHAT_PRELOAD_SOURCE_KEY, ChatPreloadFailureCode, ChatPreloadPlugin,
    ChatPreloadPreviewResult, ChatPreloadResolution, ChatPreloadRuntime, ChatPreloadThread,
    inject_chat_preload, resolve_chat_preload, shape_chat_preload_preview,
    shape_unsupported_chat_preload_preview, visible_chat_history_of,
};
use typecrate_harness::plugins::{PluginSettingsStore, settings_of};
use typecrate_harness::ports::{
    ToolExecCtx, ToolExecOutcome, ToolPolicy, ToolRuntime, TurnExecutor, TurnInput,
};
use typecrate_harness::projector::TurnProjectorFactory;
use typecrate_harness::registry::HarnessRegistry;
use typecrate_harness::store::actions::StoreTaskHost;
use typecrate_harness::store::agents::AgentPatchRoute;
use typecrate_harness::store::plugin_runtime::{
    StoreChatPreloadRuntime, StoreSessionSettingsProvider,
};
use typecrate_harness::store::{Store, StoreConfig};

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

fn attachment() -> HarnessAttachment {
    HarnessAttachment {
        id: "att-1".to_owned(),
        kind: AttachmentKind::Image,
        marker: "[Image 1]".to_owned(),
        name: "one.png".to_owned(),
        mime: "image/png".to_owned(),
        size: 8,
        data: "iVBORw0KGgo=".to_owned(),
    }
}

#[derive(Clone)]
struct RawProvider {
    values: Map<String, Value>,
}

impl RawProvider {
    fn new(source: Value, enabled: Option<Value>) -> Self {
        let mut values = Map::new();
        values.insert(CHAT_PRELOAD_SOURCE_KEY.to_owned(), source);
        if let Some(enabled) = enabled {
            values.insert("enabled".to_owned(), enabled);
        }
        Self { values }
    }
}

impl SettingsProvider for RawProvider {
    fn owner(&self) -> &str {
        CHAT_PRELOAD_PLUGIN_NAME
    }

    fn declared(&self) -> &'static [typecrate_harness::plugins::PluginSettingDescriptor] {
        settings_of(CHAT_PRELOAD_PLUGIN_NAME)
    }

    fn stored(&self) -> Map<String, Value> {
        self.values.clone()
    }

    fn write(&self, key: &str, value: Option<&Value>) -> Result<Option<Value>, String> {
        let _ = key;
        Ok(value.cloned())
    }
}

struct FakeSession {
    threads: Vec<ChatPreloadThread>,
    messages: HashMap<String, Vec<HarnessMessage>>,
    instructions: Vec<String>,
}

struct FakeRuntime {
    target: String,
    supported: bool,
    sessions: Mutex<HashMap<String, FakeSession>>,
    reads: Mutex<Vec<String>>,
}

impl FakeRuntime {
    fn new(target: &str) -> Self {
        Self {
            target: target.to_owned(),
            supported: true,
            sessions: Mutex::new(HashMap::new()),
            reads: Mutex::new(Vec::new()),
        }
    }

    fn add_source(&self, id: &str, session: FakeSession) {
        self.sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(id.to_owned(), session);
    }

    fn reads(&self) -> Vec<String> {
        self.reads
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

impl ChatPreloadRuntime for FakeRuntime {
    fn target_id(&self, _provider: &dyn SettingsProvider) -> Option<String> {
        (!self.target.is_empty()).then(|| self.target.clone())
    }

    fn supports_chat_preload(&self, _target_id: &str) -> bool {
        self.supported
    }

    fn source_exists(&self, source_id: &str) -> bool {
        self.sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains_key(source_id)
    }

    fn host_threads(&self, source_id: &str) -> Result<Vec<ChatPreloadThread>, String> {
        self.sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(source_id)
            .map(|session| session.threads.clone())
            .ok_or_else(|| format!("missing {source_id}"))
    }

    fn thread_messages(
        &self,
        source_id: &str,
        thread_id: &str,
    ) -> Result<Vec<HarnessMessage>, String> {
        self.reads
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(thread_id.to_owned());
        self.sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(source_id)
            .and_then(|session| session.messages.get(thread_id).cloned())
            .ok_or_else(|| format!("unreadable {thread_id}"))
    }

    fn entry_instructions(&self, source_id: &str) -> Result<Vec<String>, String> {
        self.sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(source_id)
            .map(|session| session.instructions.clone())
            .ok_or_else(|| format!("missing {source_id}"))
    }
}

fn thread(id: &str, sequence: u64, count: usize) -> ChatPreloadThread {
    ChatPreloadThread {
        id: id.to_owned(),
        sequence,
        host: true,
        active: true,
        message_count: Some(count),
        unreadable: false,
    }
}

fn source_session(
    threads: Vec<ChatPreloadThread>,
    messages: &[(&str, Vec<HarnessMessage>)],
) -> FakeSession {
    FakeSession {
        threads,
        messages: messages
            .iter()
            .map(|(id, messages)| ((*id).to_owned(), messages.clone()))
            .collect(),
        instructions: Vec::new(),
    }
}

// ---------------------------------------------------------------------------
// Real store fixtures for the production resolver and model-round bridge
// ---------------------------------------------------------------------------

struct NeverExecutor;

impl TurnExecutor for NeverExecutor {
    fn run(&self, _input: TurnInput) -> BoxFuture<'static, TurnOutcome> {
        Box::pin(async move { panic!("a preload resolution must not execute a turn") })
    }
}

#[derive(Default)]
struct PumpExecutor {
    inputs: Mutex<Vec<Vec<HarnessMessage>>>,
}

impl PumpExecutor {
    fn inputs(&self) -> Vec<Vec<HarnessMessage>> {
        self.inputs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

impl TurnExecutor for PumpExecutor {
    fn run(&self, input: TurnInput) -> BoxFuture<'static, TurnOutcome> {
        let mut messages = input.transcript.clone();
        self.inputs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(messages.clone());
        messages.push(HarnessMessage::User {
            content: input.prompt.clone(),
            attachments: input.attachments.clone(),
            included: None,
            message_id: None,
        });
        messages.push(assistant("pump answer"));

        Box::pin(async move {
            TurnOutcome {
                usage: None,
                error: None,
                cancelled: false,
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

fn runtime_settings() -> HarnessRuntimeSettings {
    HarnessRuntimeSettings {
        base_url: "http://localhost:8800/providers/private/v1".to_owned(),
        api_key: String::new(),
        model: "merge/ds4-flash".to_owned(),
    }
}

fn open_store(root: &Path) -> Arc<Store> {
    open_store_with_executor(root, Arc::new(NeverExecutor))
}

fn open_store_with_executor(root: &Path, executor: Arc<dyn TurnExecutor>) -> Arc<Store> {
    let settings = runtime_settings();

    Arc::new(Store::open(
        StoreConfig::at(root),
        settings.clone(),
        Arc::new(AgentCatalogue::builtin()),
        Arc::new(QuietRuntime),
        executor,
        TurnProjectorFactory::new(),
        Arc::new(HarnessRegistry::shipped(&settings, Vec::new())),
        Arc::new(EventHub::new()),
        Some(Arc::new(StoreTaskHost::new())),
    ))
}

struct StoreFixture {
    root: PathBuf,
    store: Arc<Store>,
}

impl StoreFixture {
    fn new(name: &str) -> Self {
        Self::new_with_executor(name, Arc::new(NeverExecutor))
    }

    fn new_with_executor(name: &str, executor: Arc<dyn TurnExecutor>) -> Self {
        static COUNTER: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let sequence = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let root = package_root::repo_root()
            .join("Temp")
            .join("typecrate-harness")
            .join("chat-preload")
            .join(format!("{}-{sequence}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).expect("the preload fixture root");
        let store = open_store_with_executor(&root, executor);

        Self { root, store }
    }

    fn reopen(&self) -> Arc<Store> {
        open_store(&self.root)
    }

    async fn session(&self, harness: &str) -> String {
        let response = self
            .store
            .create_session(&CreateSessionRequest {
                harness: harness.to_owned(),
                title: None,
                settings: None,
            })
            .await
            .expect("a shipped chat session is created");

        response["session"]["id"]
            .as_str()
            .expect("the session response names its id")
            .to_owned()
    }

    async fn thread(&self, session: &str) -> String {
        let (payload, _revision) = self
            .store
            .create_thread(session, &json!({"agent": "instruct", "origin": "host"}))
            .await
            .expect("a host conversation is created");

        payload["thread"]["id"]
            .as_str()
            .expect("the thread response names its id")
            .to_owned()
    }

    fn put(&self, session: &str, thread: &str, messages: Vec<HarnessMessage>) {
        let document = serde_json::to_value(&messages).expect("the transcript serializes");
        let mut inner = self.store.lock();
        let (_receipt, mut outcome) = self
            .store
            .put_transcript(
                &mut inner,
                session,
                thread,
                &UpdateThreadTranscriptRequest {
                    messages: document,
                    if_revision: None,
                },
            )
            .expect("the transcript is accepted");
        self.store
            .commit(&inner, session, &mut outcome)
            .expect("the transcript is committed");
    }

    fn save(&self) {
        self.store
            .save(&self.store.lock())
            .expect("the preload settings are durable");
    }

    fn set_source(&self, session: &str, source: Value) {
        self.store
            .update_session_plugin_settings(
                session,
                CHAT_PRELOAD_PLUGIN_NAME,
                &Map::from_iter([(CHAT_PRELOAD_SOURCE_KEY.to_owned(), source)]),
            )
            .expect("source_id is a declared session setting");
    }

    fn set_global_source(&self, source: Value) {
        self.store
            .update_plugin_settings(
                CHAT_PRELOAD_PLUGIN_NAME,
                &Map::from_iter([(CHAT_PRELOAD_SOURCE_KEY.to_owned(), source)]),
            )
            .expect("source_id is a declared global setting");
    }

    fn mark_unreadable(&self, session: &str, thread: &str) {
        self.store
            .lock()
            .session_mut(session)
            .expect("the source session")
            .invalid_threads
            .insert(
                thread.to_owned(),
                typecrate_harness::persistence::HarnessInvalidThreadRecord {
                    error: "broken transcript".to_owned(),
                    messages: json!([{"role": "user", "content": "broken"}]),
                    ..Default::default()
                },
            );
    }

    fn set_sequence(&self, session: &str, thread: &str, sequence: u64) {
        self.store
            .lock()
            .session_mut(session)
            .expect("the source session")
            .threads
            .get_mut(thread)
            .expect("the source thread")
            .sequence = sequence;
    }
}

impl Drop for StoreFixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn session_provider(store: &Arc<Store>, session: &str) -> StoreSessionSettingsProvider {
    StoreSessionSettingsProvider::new(
        Arc::clone(store),
        session,
        CHAT_PRELOAD_PLUGIN_NAME,
        settings_of(CHAT_PRELOAD_PLUGIN_NAME),
    )
}

fn model_round(store: &Store, session: &str, thread: &str, iteration: u64) -> ModelRound {
    let canonical = store
        .thread_messages(session, thread)
        .expect("the target transcript exists");
    let mut projection = canonical.clone();
    projection.push(user("target question"));

    ModelRound {
        turn_id: "turn-1".to_owned(),
        thread_id: thread.to_owned(),
        agent: "instruct".to_owned(),
        actor_key: format!("thread:{thread}"),
        branch_id: None,
        iteration,
        canonical,
        projection,
        projector: Arc::new(|messages| messages.to_vec()),
        anchor: None,
    }
}

#[test]
fn visible_history_and_injection_are_exact() {
    let clip = attachment();
    let messages = vec![
        system("Source instructions."),
        system("   "),
        HarnessMessage::User {
            content: "hello".to_owned(),
            attachments: vec![clip.clone()],
            included: None,
            message_id: None,
        },
        HarnessMessage::Assistant {
            content: "hi there".to_owned(),
            tool_calls: vec![HarnessToolCall {
                id: "call-1".to_owned(),
                name: "read".to_owned(),
                arguments: "{}".to_owned(),
            }],
            reasoning: Some("private".to_owned()),
            included: None,
            reasoning_included: None,
            message_id: None,
        },
        HarnessMessage::Tool {
            content: "tool result".to_owned(),
            tool_call_id: "call-1".to_owned(),
            name: "read".to_owned(),
            attachments: Vec::new(),
            outcome: None,
            included: None,
            message_id: None,
        },
        assistant("   "),
        user(""),
        user("second question"),
    ];

    assert_eq!(
        visible_chat_history_of(&messages),
        vec![
            system("Source instructions."),
            HarnessMessage::User {
                content: "hello".to_owned(),
                attachments: vec![clip],
                included: None,
                message_id: None,
            },
            assistant("hi there"),
            user("second question"),
        ]
    );

    let target = vec![
        system("policy one"),
        system("policy two"),
        user("target question"),
    ];
    let block = vec![system("source policy"), user("source question")];
    assert_eq!(
        inject_chat_preload(&target, &block),
        vec![
            system("policy one"),
            system("policy two"),
            system("source policy"),
            user("source question"),
            user("target question"),
        ]
    );
    assert_eq!(target.len(), 3, "injection never mutates its input");
}

#[test]
fn resolution_ranks_host_threads_and_reads_only_the_chosen_transcript() {
    let runtime = Arc::new(FakeRuntime::new("target"));
    runtime.add_source(
        "source",
        source_session(
            vec![
                thread("empty-high", 50, 0),
                thread("one", 9, 1),
                thread("three-low", 1, 3),
                thread("three-b", 2, 3),
                thread("three-a", 2, 3),
            ],
            &[
                ("one", vec![user("one")]),
                ("three-low", vec![user("a"), assistant("b"), user("c")]),
                ("three-b", vec![user("a"), assistant("b"), user("c")]),
                ("three-a", vec![user("x"), assistant("y"), user("z")]),
            ],
        ),
    );
    let provider = RawProvider::new(json!("source"), None);

    assert_eq!(
        resolve_chat_preload(Some(runtime.as_ref()), &provider),
        ChatPreloadResolution::Ready {
            source_session_id: "source".to_owned(),
            source_thread_id: Some("three-a".to_owned()),
            block: vec![user("x"), assistant("y"), user("z")],
        }
    );
    assert_eq!(runtime.reads(), vec!["three-a"]);
}

#[test]
fn resolution_fails_clear_and_never_expands_the_source_setting() {
    let runtime = Arc::new(FakeRuntime::new("target"));
    runtime.add_source(
        "source",
        source_session(
            vec![thread("thread-1", 1, 1)],
            &[("thread-1", vec![user("source")])],
        ),
    );
    let provider = RawProvider::new(json!("source"), None);

    assert!(matches!(
        resolve_chat_preload(None, &provider),
        ChatPreloadResolution::Failed {
            code: ChatPreloadFailureCode::Unattached,
            ..
        }
    ));
    assert!(matches!(
        resolve_chat_preload(
            Some(runtime.as_ref()),
            &RawProvider::new(json!("target"), None)
        ),
        ChatPreloadResolution::Failed {
            code: ChatPreloadFailureCode::SelfReference,
            ..
        }
    ));
    assert!(matches!(
        resolve_chat_preload(
            Some(runtime.as_ref()),
            &RawProvider::new(json!("missing"), None)
        ),
        ChatPreloadResolution::Failed {
            code: ChatPreloadFailureCode::Missing,
            ..
        }
    ));
    assert!(matches!(
        resolve_chat_preload(Some(runtime.as_ref()), &RawProvider::new(json!(42), None)),
        ChatPreloadResolution::Failed {
            code: ChatPreloadFailureCode::Invalid,
            ..
        }
    ));

    // The source's own source_id is deliberately not read: this is a one-level expansion even
    // when the source names the target in its own settings document.
    assert!(matches!(
        resolve_chat_preload(Some(runtime.as_ref()), &provider),
        ChatPreloadResolution::Ready { .. }
    ));
}

#[test]
fn preview_shares_the_enabled_gate_and_injection_policy() {
    let runtime = Arc::new(FakeRuntime::new("target"));
    runtime.add_source(
        "source",
        source_session(
            vec![thread("thread-1", 1, 1)],
            &[("thread-1", vec![user("source")])],
        ),
    );
    let target = vec![system("target"), user("question")];

    assert_eq!(
        shape_chat_preload_preview(
            Some(runtime.as_ref()),
            &RawProvider::new(json!("missing"), Some(json!(false))),
            &target,
        ),
        ChatPreloadPreviewResult::Transcript(target.clone())
    );
    assert_eq!(
        shape_chat_preload_preview(
            Some(runtime.as_ref()),
            &RawProvider::new(json!("source"), None),
            &target
        ),
        ChatPreloadPreviewResult::Transcript(vec![
            system("target"),
            user("source"),
            user("question"),
        ])
    );

    let unsupported = RawProvider::new(json!("source"), None);
    assert!(matches!(
        shape_unsupported_chat_preload_preview(Some(&unsupported), &target),
        ChatPreloadPreviewResult::Stop(_)
    ));
    assert_eq!(
        shape_unsupported_chat_preload_preview(
            Some(&RawProvider::new(json!("source"), Some(json!(false)))),
            &target,
        ),
        ChatPreloadPreviewResult::Transcript(target)
    );
}

struct FakeTurn {
    current: Mutex<Vec<HarnessMessage>>,
    reserved: Mutex<f64>,
    writes: Mutex<Vec<Vec<HarnessMessage>>>,
    status: Mutex<Option<String>>,
}

impl FakeTurn {
    fn new(messages: Vec<HarnessMessage>) -> Self {
        Self {
            current: Mutex::new(messages),
            reserved: Mutex::new(0.0),
            writes: Mutex::new(Vec::new()),
            status: Mutex::new(Some("running".to_owned())),
        }
    }

    fn reserved(&self) -> f64 {
        *self
            .reserved
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn writes(&self) -> Vec<Vec<HarnessMessage>> {
        self.writes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

impl TurnControls for FakeTurn {
    fn thread_id(&self) -> &str {
        "thread-target"
    }

    fn entries(&self) -> Vec<ContextEntry> {
        Vec::new()
    }

    fn current_messages(&self) -> Vec<HarnessMessage> {
        self.current
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn current_estimated_tokens(&self) -> f64 {
        self.reserved()
    }

    fn thread_status(&self) -> Option<String> {
        self.status
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn reserve_request_tokens(&self, tokens: f64) -> Result<(), ControlError> {
        if !tokens.is_finite() || tokens < 0.0 {
            return Err(ControlError::new("invalid reservation"));
        }
        *self
            .reserved
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) += tokens.ceil();
        Ok(())
    }

    fn set_included(&self, _target: &EntryTarget, _included: bool) -> Result<(), ControlError> {
        Ok(())
    }

    fn set_reasoning_included(
        &self,
        _target: &EntryTarget,
        _included: bool,
    ) -> Result<(), ControlError> {
        Ok(())
    }

    fn edit(&self, _target: &EntryTarget, _patch: &EditPatch) -> Result<(), ControlError> {
        Ok(())
    }

    fn set_transcript(&self, messages: &[HarnessMessage]) -> Result<(), ControlError> {
        self.writes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(messages.to_vec());
        // Request-only writes do not become the next round's canonical projection.
        Ok(())
    }

    fn replace_history(&self, messages: &[HarnessMessage]) -> Result<(), ControlError> {
        *self
            .current
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = messages.to_vec();
        Ok(())
    }

    fn pause(&self, _owner: &str) -> Result<(), ControlError> {
        *self
            .status
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some("paused".to_owned());
        Ok(())
    }

    fn resume(&self, _owner: &str) -> Result<(), ControlError> {
        *self
            .status
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some("running".to_owned());
        Ok(())
    }

    fn has_persistent_thread(&self) -> bool {
        true
    }
}

fn hook_bus(
    runtime: Arc<FakeRuntime>,
    provider: Arc<RawProvider>,
) -> (Arc<HookBus>, Arc<Mutex<RecordingDiagnosticSink>>) {
    let bus = Arc::new(HookBus::new());
    let reporter = SinkReporter::new(RecordingDiagnosticSink::default());
    let diagnostics = reporter.handle();
    let reporter: Arc<dyn DiagnosticReporter> = Arc::new(reporter);
    let plugin = ChatPreloadPlugin::bound(runtime);
    let factory: SettingsProviderFactory =
        Arc::new(move |_owner, _declared| -> Arc<dyn SettingsProvider> { provider.clone() });
    let runtime_handle: Arc<dyn PluginRuntime> = Arc::new(NullRuntime);

    PluginHost::run_with_provider_factory(&[], &[&plugin], &bus, factory, reporter, runtime_handle)
        .expect("the preload host installs");

    (bus, diagnostics)
}

async fn emit_round(bus: &Arc<HookBus>, turn: &Arc<FakeTurn>, iteration: u64) -> Contribution {
    let payload = Payload::TurnBefore(TurnBeforePayload {
        turn_id: "turn-1".to_owned(),
        thread_id: "thread-target".to_owned(),
        agent: "instruct".to_owned(),
        iteration,
        actor_key: "thread:thread-target".to_owned(),
        branch_id: None,
        thread_status: turn.thread_status(),
        estimated_tokens: 0.0,
    });

    bus.emit_with(
        LifecycleEvent::TurnBefore,
        payload,
        turn.clone() as Arc<dyn TurnControls>,
    )
    .await
}

#[tokio::test]
async fn hook_reserves_only_growth_and_injects_after_budget_writers() {
    let runtime = Arc::new(FakeRuntime::new("target"));
    let source_messages = vec![system("source"), user("question"), assistant("answer")];
    runtime.add_source(
        "source",
        source_session(
            vec![thread("thread-1", 1, source_messages.len())],
            &[("thread-1", source_messages.clone())],
        ),
    );
    let provider = Arc::new(RawProvider::new(json!("source"), None));
    let (bus, diagnostics) = hook_bus(Arc::clone(&runtime), Arc::clone(&provider));
    let turn = Arc::new(FakeTurn::new(vec![
        system("target"),
        user("target question"),
    ]));
    let block_tokens = estimate_context_tokens(&source_messages, &[]);

    let first = emit_round(&bus, &turn, 1).await;
    assert_eq!(first.decision, None);
    assert_eq!(turn.reserved(), block_tokens.ceil());

    let second = emit_round(&bus, &turn, 2).await;
    assert_eq!(second.decision, None);
    assert_eq!(
        turn.reserved(),
        block_tokens.ceil(),
        "an unchanged block is not counted twice"
    );

    runtime
        .sessions
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get_mut("source")
        .expect("source exists")
        .messages
        .get_mut("thread-1")
        .expect("source thread exists")
        .push(user("grown"));
    let grown_tokens = estimate_context_tokens(
        &[source_messages.clone(), vec![user("grown")]].concat(),
        &[],
    );
    emit_round(&bus, &turn, 3).await;
    assert_eq!(turn.reserved(), grown_tokens.ceil());
    assert_eq!(turn.writes().len(), 3);
    assert!(diagnostics.lock().unwrap().records().is_empty());
}

#[tokio::test]
async fn paused_and_disabled_rounds_skip_missing_sources_without_writes() {
    let runtime = Arc::new(FakeRuntime::new("target"));
    let provider = Arc::new(RawProvider::new(json!("missing"), None));
    let (bus, diagnostics) = hook_bus(Arc::clone(&runtime), Arc::clone(&provider));
    let turn = Arc::new(FakeTurn::new(vec![user("target")]));
    *turn
        .status
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = Some("paused".to_owned());

    let contribution = emit_round(&bus, &turn, 1).await;
    assert_eq!(contribution, Contribution::nothing());
    assert_eq!(turn.reserved(), 0.0);
    assert!(turn.writes().is_empty());
    assert!(diagnostics.lock().unwrap().records().is_empty());

    let disabled_provider = Arc::new(RawProvider::new(json!("missing"), Some(json!(false))));
    let (disabled_bus, disabled_diagnostics) = hook_bus(runtime, disabled_provider);
    *turn
        .status
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = Some("running".to_owned());
    let contribution = emit_round(&disabled_bus, &turn, 1).await;
    assert_eq!(contribution, Contribution::nothing());
    assert!(turn.writes().is_empty());
    assert!(disabled_diagnostics.lock().unwrap().records().is_empty());
}

#[test]
fn descriptor_persists_and_clears_independently_in_global_and_session_stores() {
    let mut global = PluginSettingsStore::new();
    global
        .update(
            CHAT_PRELOAD_PLUGIN_NAME,
            &Map::from_iter([(CHAT_PRELOAD_SOURCE_KEY.to_owned(), json!("source"))]),
        )
        .expect("source_id is declared");
    let snapshot = global.snapshot();
    assert_eq!(
        snapshot[CHAT_PRELOAD_PLUGIN_NAME][CHAT_PRELOAD_SOURCE_KEY],
        json!("source")
    );

    let mut session = PluginSettingsStore::seeded(Some(&snapshot));
    assert_eq!(
        session.get(CHAT_PRELOAD_PLUGIN_NAME, CHAT_PRELOAD_SOURCE_KEY),
        Some(typecrate_harness::plugins::SettingValue::Text(
            "source".to_owned()
        ))
    );
    session
        .update(
            CHAT_PRELOAD_PLUGIN_NAME,
            &Map::from_iter([(CHAT_PRELOAD_SOURCE_KEY.to_owned(), Value::Null)]),
        )
        .expect("null clears the override");
    assert!(session.snapshot().is_empty());
    assert!(global.snapshot().contains_key(CHAT_PRELOAD_PLUGIN_NAME));
    assert!(
        !global
            .row_of(CHAT_PRELOAD_PLUGIN_NAME)
            .expect("the host descriptor is catalogued")
            .builtin,
        "chat-preload is a host entry, not a discovered built-in"
    );

    let restored = PluginSettingsStore::seeded(Some(&snapshot));
    assert_eq!(
        restored.get(CHAT_PRELOAD_PLUGIN_NAME, CHAT_PRELOAD_SOURCE_KEY),
        Some(typecrate_harness::plugins::SettingValue::Text(
            "source".to_owned()
        ))
    );
}

#[tokio::test]
async fn store_model_round_injects_live_history_without_committing_it() {
    let fixture = StoreFixture::new("model-round");
    let source = fixture.session("chat").await;
    let target = fixture.session("chat").await;
    let source_thread = fixture.thread(&source).await;
    let target_thread = fixture.thread(&target).await;
    let clip = attachment();
    let source_messages = vec![
        system("Source policy."),
        HarnessMessage::User {
            content: "Source question".to_owned(),
            attachments: vec![clip.clone()],
            included: None,
            message_id: None,
        },
        assistant("Source answer"),
    ];
    let target_messages = vec![system("Target policy.")];
    fixture.put(&source, &source_thread, source_messages.clone());
    fixture.put(&target, &target_thread, target_messages.clone());

    // The target was created before the global write, so its own provider must not inherit that
    // later global value. A session created afterwards does inherit it as its creation-time seed.
    fixture.set_global_source(json!("global-missing"));
    fixture.set_source(&target, json!(source.clone()));
    let inherited = fixture.session("chat").await;
    assert_eq!(
        fixture
            .store
            .session_plugin_row(&inherited, CHAT_PRELOAD_PLUGIN_NAME)
            .expect("the new session row")
            .expect("chat-preload ships")
            .values[CHAT_PRELOAD_SOURCE_KEY],
        json!("global-missing")
    );
    fixture.save();

    let bus = fixture
        .store
        .session_plugin_bus(&target)
        .expect("the production session host installs");
    let outcome = bus
        .dispatch_model_round(model_round(&fixture.store, &target, &target_thread, 1))
        .await;

    assert_eq!(
        outcome.contribution.decision, None,
        "a resolvable source must not stop the model round"
    );
    assert_eq!(
        outcome.request_transcript,
        vec![
            system("Target policy."),
            system("Source policy."),
            HarnessMessage::User {
                content: "Source question".to_owned(),
                attachments: vec![clip],
                included: None,
                message_id: None,
            },
            assistant("Source answer"),
            user("target question"),
        ]
    );
    assert_eq!(outcome.canonical_transcript, None);
    assert_eq!(
        fixture.store.thread_messages(&target, &target_thread),
        Some(target_messages.clone()),
        "the request-only block never enters the committed target transcript"
    );
    assert_eq!(
        fixture.store.thread_messages(&source, &source_thread),
        Some(source_messages),
        "the source transcript is read, never rewritten"
    );

    fixture.set_source(&target, Value::Null);
    fixture.save();
    let cleared = bus
        .dispatch_model_round(model_round(&fixture.store, &target, &target_thread, 2))
        .await;
    assert_eq!(
        cleared.request_transcript,
        vec![system("Target policy."), user("target question")],
        "null clears this session's source and restores the ordinary request"
    );
    assert_eq!(
        fixture
            .store
            .session_plugin_row(&target, CHAT_PRELOAD_PLUGIN_NAME)
            .expect("the cleared session row")
            .expect("chat-preload ships")
            .values[CHAT_PRELOAD_SOURCE_KEY],
        json!("")
    );
    assert_eq!(
        fixture.store.plugin_values(CHAT_PRELOAD_PLUGIN_NAME)[CHAT_PRELOAD_SOURCE_KEY],
        json!("global-missing"),
        "clearing the session does not clear the global scope"
    );
}

#[tokio::test]
async fn store_resolution_covers_instruction_fallback_unreadable_and_ranking() {
    let fixture = StoreFixture::new("resolution");
    let source = fixture.session("chat").await;
    let target = fixture.session("chat").await;
    fixture
        .store
        .update_session_agent(
            &source,
            "instruct",
            &json!({"instruction": "Source live instruction."}),
            AgentPatchRoute::Instruction,
        )
        .await
        .expect("the source entry instruction is live");

    let runtime = StoreChatPreloadRuntime::new(Arc::clone(&fixture.store), &target);
    let provider = session_provider(&fixture.store, &target);
    fixture.set_source(&target, json!(source.clone()));
    let unscoped = RawProvider::new(json!(source.clone()), None);
    assert!(matches!(
        resolve_chat_preload(Some(&runtime), &unscoped),
        ChatPreloadResolution::Failed {
            code: ChatPreloadFailureCode::Unattached,
            ..
        }
    ));

    assert_eq!(
        resolve_chat_preload(Some(&runtime), &provider),
        ChatPreloadResolution::Ready {
            source_session_id: source.clone(),
            source_thread_id: None,
            block: vec![system("Source live instruction.")],
        },
        "with no host conversation the source's live entry instruction is the fallback"
    );

    let unreadable = fixture.thread(&source).await;
    fixture.put(&source, &unreadable, vec![user("broken")]);
    fixture.mark_unreadable(&source, &unreadable);
    assert!(matches!(
        resolve_chat_preload(Some(&runtime), &provider),
        ChatPreloadResolution::Failed {
            code: ChatPreloadFailureCode::Unreadable,
            ..
        }
    ));

    let populated = fixture.thread(&source).await;
    fixture.put(
        &source,
        &populated,
        vec![user("visible"), assistant("answer")],
    );
    assert_eq!(
        resolve_chat_preload(Some(&runtime), &provider),
        ChatPreloadResolution::Ready {
            source_session_id: source.clone(),
            source_thread_id: Some(populated.clone()),
            block: vec![user("visible"), assistant("answer")],
        },
        "a populated thread outranks an unreadable empty candidate"
    );

    let tied = fixture.thread(&source).await;
    fixture.put(
        &source,
        &tied,
        vec![user("other"), assistant("other answer")],
    );
    fixture.set_sequence(&source, &populated, 7);
    fixture.set_sequence(&source, &tied, 7);
    assert_eq!(
        resolve_chat_preload(Some(&runtime), &provider),
        ChatPreloadResolution::Ready {
            source_session_id: source.clone(),
            source_thread_id: Some(populated.clone()),
            block: vec![user("visible"), assistant("answer")],
        },
        "equal counts and sequences use the ascending thread id"
    );

    let unsupported = fixture.session("instruct").await;
    let unsupported_provider = session_provider(&fixture.store, &unsupported);
    fixture.set_source(&unsupported, json!(source.clone()));
    assert!(matches!(
        resolve_chat_preload(
            Some(&StoreChatPreloadRuntime::new(
                Arc::clone(&fixture.store),
                &unsupported
            )),
            &unsupported_provider,
        ),
        ChatPreloadResolution::Failed {
            code: ChatPreloadFailureCode::Unsupported,
            ..
        }
    ));
}

#[tokio::test]
async fn restart_restores_live_source_resolution_and_scope_values() {
    let fixture = StoreFixture::new("restart");
    let source = fixture.session("chat").await;
    let target = fixture.session("chat").await;
    let source_thread = fixture.thread(&source).await;
    let target_thread = fixture.thread(&target).await;
    let source_messages = vec![system("Restored source."), user("Restored question")];
    fixture.put(&source, &source_thread, source_messages.clone());
    fixture.put(&target, &target_thread, vec![system("Restored target.")]);
    fixture.set_global_source(json!("global-source"));
    fixture.set_source(&target, json!(source.clone()));
    fixture.save();

    let reopened = fixture.reopen();
    assert_eq!(
        reopened.plugin_values(CHAT_PRELOAD_PLUGIN_NAME)[CHAT_PRELOAD_SOURCE_KEY],
        json!("global-source")
    );
    assert_eq!(
        reopened
            .session_plugin_row(&target, CHAT_PRELOAD_PLUGIN_NAME)
            .expect("the restored target row")
            .expect("chat-preload ships")
            .values[CHAT_PRELOAD_SOURCE_KEY],
        json!(source.clone())
    );

    let response = reopened
        .create_session(&CreateSessionRequest {
            harness: "chat".to_owned(),
            title: None,
            settings: None,
        })
        .await
        .expect("a post-restart session is created");
    let inherited = response["session"]["id"]
        .as_str()
        .expect("the new session id");
    assert_eq!(
        reopened
            .session_plugin_row(inherited, CHAT_PRELOAD_PLUGIN_NAME)
            .expect("the inherited row")
            .expect("chat-preload ships")
            .values[CHAT_PRELOAD_SOURCE_KEY],
        json!("global-source"),
        "global persistence seeds only sessions created after the write"
    );

    let runtime = StoreChatPreloadRuntime::new(Arc::clone(&reopened), &target);
    let provider = session_provider(&reopened, &target);
    assert_eq!(
        resolve_chat_preload(Some(&runtime), &provider),
        ChatPreloadResolution::Ready {
            source_session_id: source,
            source_thread_id: Some(source_thread),
            block: vec![system("Restored source."), user("Restored question")],
        },
        "restart restores the source transcript and the target's own provider selection"
    );
    assert_eq!(
        reopened.thread_messages(&target, &target_thread),
        Some(vec![system("Restored target.")]),
        "resolution after restart remains request-only"
    );
}

#[tokio::test]
async fn pump_fallback_removes_the_request_only_overlay_before_settlement() {
    let executor = Arc::new(PumpExecutor::default());
    let fixture = StoreFixture::new_with_executor("pump-fallback", executor.clone());
    let source = fixture.session("chat").await;
    let target = fixture.session("chat").await;
    let source_thread = fixture.thread(&source).await;
    let target_thread = fixture.thread(&target).await;
    fixture.put(
        &source,
        &source_thread,
        vec![
            system("Source policy."),
            user("target question"),
            assistant("source after duplicate"),
        ],
    );
    fixture.put(&target, &target_thread, vec![system("Target policy.")]);
    fixture.set_source(&target, json!(source.clone()));
    fixture.save();
    fixture
        .store
        .session_plugin_bus(&target)
        .expect("the fallback host installs");

    let receipt: typecrate_harness::contract::TaskReceipt = serde_json::from_value(
        fixture
            .store
            .submit_task(
                &target,
                SubmitTaskRequest {
                    run_options: None,
                    input: "target question".to_owned(),
                    attachments: Vec::new(),
                    references: Vec::new(),
                    thread_id: Some(target_thread.clone()),
                },
            )
            .await
            .expect("the submit is accepted"),
    )
    .expect("the receipt is valid");

    for _ in 0..250 {
        let status = {
            let inner = fixture.store.lock();
            inner
                .session(&target)
                .and_then(|state| state.turn(&receipt.turn_id))
                .map(|turn| turn.record.status.clone())
        };
        if status.as_deref() == Some("done") {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }

    let final_status = {
        let inner = fixture.store.lock();
        inner
            .session(&target)
            .and_then(|state| state.turn(&receipt.turn_id))
            .map(|turn| turn.record.status.clone())
    };
    assert_eq!(final_status.as_deref(), Some("done"));
    assert_eq!(
        executor.inputs(),
        vec![vec![
            typecrate_harness::turn::assign_message_id(system("Target policy."), &[]),
            system("Source policy."),
            user("target question"),
            assistant("source after duplicate"),
        ]],
        "the fallback executor receives the shaped request, with only its appended prompt removed"
    );
    assert_eq!(
        fixture.store.thread_messages(&target, &target_thread),
        Some(vec![
            typecrate_harness::turn::assign_message_id(system("Target policy."), &[]),
            user("target question"),
            assistant("pump answer"),
        ]),
        "settlement commits canonical history and the answer, never the preload block"
    );
}

#[tokio::test]
async fn fallback_stop_preserves_the_prompt_without_the_preload_overlay() {
    let executor = Arc::new(PumpExecutor::default());
    let fixture = StoreFixture::new_with_executor("fallback-stop", executor.clone());
    let source = fixture.session("chat").await;
    let target = fixture.session("chat").await;
    let source_thread = fixture.thread(&source).await;
    let target_thread = fixture.thread(&target).await;
    fixture.put(
        &source,
        &source_thread,
        vec![system("Source policy."), user("source question")],
    );
    fixture.put(&target, &target_thread, vec![system("Target policy.")]);
    fixture.set_source(&target, json!(source.clone()));
    fixture.save();
    let bus = fixture
        .store
        .session_plugin_bus(&target)
        .expect("the fallback host installs");
    bus.on_sync(
        "turn.before",
        |_call| {
            Ok(Contribution::with_decision(TurnDecision::Stop {
                reason: Some("probe stop".to_owned()),
            }))
        },
        HookOptions {
            owner: "stop-probe".to_owned(),
            priority: -2_000,
            ..HookOptions::default()
        },
    )
    .expect("the later stop writer registers");

    let receipt: typecrate_harness::contract::TaskReceipt = serde_json::from_value(
        fixture
            .store
            .submit_task(
                &target,
                SubmitTaskRequest {
                    run_options: None,
                    input: "target question".to_owned(),
                    attachments: Vec::new(),
                    references: Vec::new(),
                    thread_id: Some(target_thread.clone()),
                },
            )
            .await
            .expect("the submit is accepted"),
    )
    .expect("the receipt is valid");

    let mut status = None;
    for _ in 0..250 {
        status = {
            let inner = fixture.store.lock();
            inner
                .session(&target)
                .and_then(|state| state.turn(&receipt.turn_id))
                .map(|turn| turn.record.status.clone())
        };
        if status.as_deref() == Some("cancelled") {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }

    assert_eq!(status.as_deref(), Some("cancelled"));
    assert!(
        executor.inputs().is_empty(),
        "the stop precedes the executor"
    );
    assert_eq!(
        fixture.store.thread_messages(&target, &target_thread),
        Some(vec![
            typecrate_harness::turn::assign_message_id(system("Target policy."), &[]),
            typecrate_harness::turn::assign_message_id(
                user("target question"),
                &[typecrate_harness::turn::assign_message_id(
                    system("Target policy."),
                    &[],
                )],
            ),
        ]),
        "the accepted prompt survives once and the request-only source block does not"
    );
}

#[tokio::test]
async fn model_round_reprojects_a_canonical_write_for_the_next_handler() {
    let fixture = StoreFixture::new("canonical-model-round");
    let target = fixture.session("chat").await;
    let target_thread = fixture.thread(&target).await;
    fixture.put(
        &target,
        &target_thread,
        vec![system("Target policy."), user("old question")],
    );
    let bus = fixture
        .store
        .session_plugin_bus(&target)
        .expect("the production session host installs");

    bus.on_sync(
        "turn.before",
        |call| {
            let turn = call.turn().expect("the model round has controls");
            let mut rewritten = turn.current_messages();
            rewritten.push(assistant("canonical answer"));
            turn.replace_history(&rewritten).map_err(|error| {
                typecrate_harness::plugin::hooks::HandlerFailure::new(error.to_string())
            })?;

            Ok(Contribution::nothing())
        },
        HookOptions {
            owner: "canonical-probe".to_owned(),
            priority: 0,
            ..HookOptions::default()
        },
    )
    .expect("the canonical writer registers");

    let mut round = model_round(&fixture.store, &target, &target_thread, 1);
    round.canonical = round.projection.clone();
    round.projector = Arc::new(|messages| messages.to_vec());
    let outcome = bus.dispatch_model_round(round).await;

    let expected = vec![
        system("Target policy."),
        user("old question"),
        user("target question"),
        assistant("canonical answer"),
    ];
    assert_eq!(outcome.canonical_transcript, Some(expected.clone()));
    assert_eq!(outcome.request_transcript, expected);
    assert_eq!(
        fixture.store.thread_messages(&target, &target_thread),
        Some(expected),
        "the durable write and the executor's next projection share one canonical history"
    );
}

#[tokio::test]
async fn store_preview_propagates_every_resolution_diagnostic_verbatim() {
    let fixture = StoreFixture::new("preview-diagnostics");
    let source = fixture.session("chat").await;
    let target = fixture.session("chat").await;
    let unsupported = fixture.session("instruct").await;
    let runtime = StoreChatPreloadRuntime::new(Arc::clone(&fixture.store), &target);
    let provider = session_provider(&fixture.store, &target);
    let target_transcript = vec![system("target"), user("question")];

    fixture.set_source(&target, json!("missing"));
    assert_eq!(
        shape_chat_preload_preview(Some(&runtime), &provider, &target_transcript),
        ChatPreloadPreviewResult::Stop(
            "[chat-preload] The selected preload source conversation \"missing\" no longer exists. Clear the preload source before sending.".to_owned()
        )
    );

    assert_eq!(
        shape_chat_preload_preview(
            Some(&runtime),
            &RawProvider::new(json!(42), None),
            &target_transcript,
        ),
        ChatPreloadPreviewResult::Stop(
            "[chat-preload] The stored preload source reference is not a conversation id (42). Clear the preload source before sending.".to_owned()
        )
    );

    fixture.set_source(&target, json!(target.clone()));
    assert_eq!(
        shape_chat_preload_preview(Some(&runtime), &provider, &target_transcript),
        ChatPreloadPreviewResult::Stop(format!(
            "[chat-preload] The selected preload source is this same conversation (\"{target}\"). Choose a different conversation before sending."
        ))
    );

    // A provider without the runtime's exact session scope is detached even when its raw source is
    // valid; the diagnostic is the resolver's live-session refusal, not a silent identity.
    assert_eq!(
        shape_chat_preload_preview(
            Some(&runtime),
            &RawProvider::new(json!(source.clone()), None),
            &target_transcript,
        ),
        ChatPreloadPreviewResult::Stop(format!(
            "[chat-preload] The preload source \"{source}\" is stored, but this conversation is not a live session of the attached runtime. Reload the conversation before sending."
        ))
    );
    assert_eq!(
        shape_chat_preload_preview(
            None,
            &RawProvider::new(json!(source.clone()), None),
            &target_transcript,
        ),
        ChatPreloadPreviewResult::Stop(format!(
            "[chat-preload] The preload source \"{source}\" is stored, but this conversation's runtime is not attached for live resolution. Restart the chat server before sending."
        ))
    );

    let unsupported_runtime =
        StoreChatPreloadRuntime::new(Arc::clone(&fixture.store), &unsupported);
    let unsupported_provider = session_provider(&fixture.store, &unsupported);

    fixture.set_source(&unsupported, json!(source.clone()));
    let reason = format!(
        "[chat-preload] Preload source \"{source}\" is configured, but this conversation's preset does not support chat-preload: only the chat preset expands the source. Clear the preload source or start the conversation from the chat preset."
    );

    assert_eq!(
        shape_chat_preload_preview(
            Some(&unsupported_runtime),
            &unsupported_provider,
            &target_transcript,
        ),
        ChatPreloadPreviewResult::Stop(reason.clone())
    );
    assert_eq!(
        shape_unsupported_chat_preload_preview(Some(&unsupported_provider), &target_transcript,),
        ChatPreloadPreviewResult::Stop(reason)
    );
}
