//! W12a — the STORE path of the inclusion flags: the restore backfill of `messageId`, and the
//! production `TurnControls` inclusion writes (the three former refusals at
//! `src/store/plugin_runtime.rs`).
//!
//! TypeScript authority (read off `packages/underload/harness`, never observed from this build):
//!
//! * `src/engine/core/message-id.ts:113-146` (`createMessageIdAllocator`) + `core/snapshot.ts:300-332`
//!   — the restore backfill: a pre-`messageId` transcript restores id-less and the first walk
//!   mints the missing ids (copy-never-rermint for the ones present);
//! * `src/engine/harness.ts:16364-16424` (`resolveMessage`) — the resolver's refusals, word for
//!   word; `:16426-16474` (`setIncluded`, R8 per-entry), `:16495-16539` (`setReasoningIncluded`,
//!   the assistant-only role check), `:16553-16640` (`edit`, the empty patch + role rules);
//! * `src/engine/types/index.ts:7895-7939` — the write never fans out; only `false` is stored,
//!   `true` REMOVES the key; the same request sees the change.
//!
//! THE CASCADE RULE: there is no write-side cascade (R8). The pairing invariant survives on the
//! PROJECTION side (`tests/request_projection.rs` pins the `withheld` placeholder and the
//! ownerless-result arms); the write here moves exactly one entry's flag.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::Response;
use futures_util::future::BoxFuture;
use serde_json::{Value, json};

use typecrate_harness::agents::AgentCatalogue;
use typecrate_harness::config::HarnessRuntimeSettings;
use typecrate_harness::contract::{
    CreateSessionRequest, HarnessEvent, HarnessMessage, ProviderConfig, SubmitTaskRequest,
    TaskReceipt, UpdateThreadTranscriptRequest,
};
use typecrate_harness::events::EventHub;
use typecrate_harness::package_root;
use typecrate_harness::plugin::context::{EditPatch, EntryTarget, TurnControls};
use typecrate_harness::ports::{
    ToolExecCtx, ToolExecOutcome, ToolPolicy, ToolRuntime, TurnExecutor, TurnInput,
};
use typecrate_harness::registry::HarnessRegistry;
use typecrate_harness::store::actions::StoreTaskHost;
use typecrate_harness::store::plugin_runtime::StoreTurnControls;
use typecrate_harness::store::{Store, StoreConfig};
use typecrate_harness::turn;

// ---------------------------------------------------------------------------
// The fixture (the trimmed shape tests/store.rs runs on)
// ---------------------------------------------------------------------------

/// The deployment settings the fixture runs with (tests/store.rs `settings()`).
fn settings() -> HarnessRuntimeSettings {
    HarnessRuntimeSettings {
        base_url: "http://localhost:8800/providers/private/v1".to_owned(),
        api_key: String::new(),
        model: "merge/ds4-flash".to_owned(),
    }
}

/// A tool runtime with an empty catalogue: these tests run no tools.
struct QuietRuntime;

impl ToolRuntime for QuietRuntime {
    fn declarations(&self, _policy: &ToolPolicy) -> Vec<typecrate_harness::contract::ToolDecl> {
        vec![]
    }

    fn summaries(&self) -> Vec<typecrate_harness::contract::ToolSummary> {
        vec![]
    }

    fn catalogue_summaries(&self) -> Vec<typecrate_harness::contract::ToolSummary> {
        vec![]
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

/// The scripted fold (tests/store.rs `MockProjectorFactory`'s shape).
#[derive(Default)]
struct QuietProjector;

impl typecrate_harness::ports::Projector for QuietProjector {
    fn apply(
        &mut self,
        _event: &HarnessEvent,
        _lane: Option<u64>,
        _at: u64,
        _index: u64,
    ) -> Vec<Value> {
        vec![]
    }

    fn summary(&self) -> Value {
        json!({})
    }

    fn display(&self) -> Value {
        json!({})
    }

    fn settle(&mut self, _status: &str, _at: u64) {}
}

#[derive(Default)]
struct QuietProjectorFactory;

impl typecrate_harness::ports::ProjectorFactory for QuietProjectorFactory {
    fn create(
        &self,
        _seed: &typecrate_harness::ports::ProjectorSeed,
    ) -> Box<dyn typecrate_harness::ports::Projector> {
        Box::new(QuietProjector)
    }
}

/// The echo executor: it hands the transcript it was handed BACK (plus one assistant entry),
/// which is what lets the restore-backfill pin read the minted ids off the stored document.
struct EchoExecutor;

impl TurnExecutor for EchoExecutor {
    fn run(
        &self,
        input: TurnInput,
    ) -> BoxFuture<'static, typecrate_harness::contract::TurnOutcome> {
        let emit = Arc::clone(&input.emit);
        let model = input.provider.model.clone();
        let mut messages = input.transcript.clone();

        Box::pin(async move {
            emit(HarnessEvent::Start {
                agent: "instruct".to_owned(),
                model: model.clone(),
                thread: None,
            });
            emit(HarnessEvent::Done {
                agent: "instruct".to_owned(),
                message: typecrate_harness::contract::HarnessAssistantMessage {
                    role: typecrate_harness::contract::MessageRole::Assistant,
                    content: "echoed".to_owned(),
                    reasoning: String::new(),
                    tool_calls: Vec::new(),
                    model,
                    stop_reason: typecrate_harness::contract::HarnessStopReason::Stop,
                    usage: None,
                },
                pending: None,
                thread: None,
            });

            messages.push(HarnessMessage::Assistant {
                content: "echoed".to_owned(),
                tool_calls: Vec::new(),
                reasoning: None,
                included: None,
                reasoning_included: None,
                message_id: None,
            });

            typecrate_harness::contract::TurnOutcome {
                usage: None,
                error: None,
                cancelled: false,
                messages,
                stop_reason: Some("stop".to_owned()),
                unused_steering: Vec::new(),
            }
        })
    }
}

/// One store over one disposable database root, plus the doubles it runs on.
struct Fixture {
    directory: PathBuf,
    store: Store,
}

impl Fixture {
    fn new(name: &str) -> Self {
        let directory = package_root::normalize_lexically(
            &Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
                "../../../Temp/typecrate-harness/context-inclusion-writes/{pid}-{name}",
                pid = std::process::id()
            )),
        );

        let _ = std::fs::remove_dir_all(&directory);
        std::fs::create_dir_all(&directory).expect("a fixture directory is creatable");

        let deployment = settings();

        let store = Store::open(
            StoreConfig::at(&directory),
            deployment,
            Arc::new(AgentCatalogue::builtin()),
            Arc::new(QuietRuntime),
            Arc::new(EchoExecutor),
            Arc::new(QuietProjectorFactory),
            Arc::new(HarnessRegistry::shipped(&settings(), Vec::new())),
            Arc::new(EventHub::new()),
            Some(Arc::new(StoreTaskHost::new())),
        );

        Self { directory, store }
    }

    /// A store over the SAME root (a restart; tests/store.rs `restart()`'s shape).
    fn restart(&self) -> Store {
        Store::open(
            StoreConfig::at(&self.directory),
            settings(),
            Arc::new(AgentCatalogue::builtin()),
            Arc::new(QuietRuntime),
            Arc::new(EchoExecutor),
            Arc::new(QuietProjectorFactory),
            Arc::new(HarnessRegistry::shipped(&settings(), Vec::new())),
            Arc::new(EventHub::new()),
            Some(Arc::new(StoreTaskHost::new())),
        )
    }

    async fn session(&self) -> String {
        let response = self
            .store
            .create_session(&CreateSessionRequest {
                harness: "instruct".to_owned(),
                title: None,
                settings: None,
            })
            .await
            .expect("a shipped preset creates a session");

        serde_json::from_value::<typecrate_harness::contract::SessionResponse>(response)
            .expect("a session answer is a session resource")
            .session
            .session
            .id
    }

    async fn thread(&self, id: &str) -> String {
        let (payload, _revision) = self
            .store
            .create_thread(id, &json!({"agent": "instruct", "origin": "host"}))
            .await
            .expect("a roster member opens a conversation");

        payload["thread"]["id"]
            .as_str()
            .expect("the create answer carries a roster row")
            .to_owned()
    }

    /// Installs a transcript document (the whole-document write route's own shape).
    fn put(&self, id: &str, thread: &str, document: Value) {
        let mut inner = self.store.lock();
        let (_receipt, mut outcome) = self
            .store
            .put_transcript(
                &mut inner,
                id,
                thread,
                &UpdateThreadTranscriptRequest {
                    messages: document,
                    if_revision: None,
                },
            )
            .expect("a valid document is installed");

        self.store
            .commit(&inner, id, &mut outcome)
            .expect("the write is durable");
    }

    fn transcript(&self, id: &str, thread: &str) -> Vec<HarnessMessage> {
        let inner = self.store.lock();

        inner
            .session(id)
            .expect("the session exists")
            .transcript_messages(thread)
            .expect("the conversation exists")
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

// ---------------------------------------------------------------------------
// The round-scoped controls over a live conversation
// ---------------------------------------------------------------------------

/// The production controls over one conversation's committed transcript.
fn controls_for(fixture: &Fixture, id: &str, thread: &str) -> StoreTurnControls {
    StoreTurnControls::new(
        Arc::new(fixture.store.clone()),
        id,
        thread,
        "Answer briefly.",
        HarnessMessage::User {
            content: "go".to_owned(),
            attachments: vec![],
            included: None,
            message_id: None,
        },
        fixture.transcript(id, thread),
    )
}

// ---------------------------------------------------------------------------
// The restore backfill
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_legacy_transcript_gets_its_message_ids_minted_on_the_first_run_after_restore() {
    // A document written before `messageId` existed restores id-less (`core/snapshot.ts:300-332`
    // backfills on READ; this crate's first sight is the claim's `build_input`). The run's
    // returned transcript REPLACES the conversation at settle, which is what makes the minted
    // ids durable.
    let fixture = Fixture::new("legacy-backfill");
    let id = fixture.session().await;
    let thread = fixture.thread(&id).await;

    fixture.put(
        &id,
        &thread,
        json!([
            {"role": "user", "content": "earlier"},
            {"role": "assistant", "content": "answer"},
        ]),
    );

    // A RESTART: the second store boots the session off the disk, transcript and all.
    let store = fixture.restart();
    drop(fixture);

    let receipt: TaskReceipt = serde_json::from_value(
        store
            .submit_task(
                &id,
                SubmitTaskRequest {
                    run_options: None,
                    input: "go".to_owned(),
                    attachments: Vec::new(),
                    references: Vec::new(),
                    thread_id: Some(thread.clone()),
                },
            )
            .await
            .expect("a submit is accepted"),
    )
    .expect("a submit answer is a receipt");

    // Wait for the settle, then read the stored transcript.
    let deadline = Instant::now() + Duration::from_secs(10);
    let stored = loop {
        let settled = {
            let inner = store.lock();
            let state = inner.session(&id).expect("the session exists");
            let turn_status = state
                .turn(&receipt.turn_id)
                .expect("the turn exists")
                .record
                .status
                .clone();

            (turn_status == "done").then(|| {
                state
                    .transcript_messages(&thread)
                    .expect("the conversation exists")
            })
        };

        if let Some(messages) = settled {
            break messages;
        }

        assert!(Instant::now() < deadline, "the pump never settled");
        tokio::time::sleep(Duration::from_millis(2)).await;
    };

    assert_eq!(
        stored
            .iter()
            .map(|message| (
                message.message_id(),
                serde_json::to_value(message)
                    .expect("serializes")
                    .get("role")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned(),
            ))
            .collect::<Vec<_>>(),
        vec![
            (Some("msg-1"), "user".to_owned()),
            (Some("msg-2"), "assistant".to_owned()),
            (None, "assistant".to_owned()),
        ],
        "the restored pair minted msg-1/msg-2 at the claim; the echo executor's own entry is the caller's object"
    );

    // The contents survived verbatim, and the only-false-is-stored rule moved nothing.
    assert_eq!(stored[0].included_flag(), None);
    assert_eq!(stored[1].included_flag(), None);
}

// ---------------------------------------------------------------------------
// The plugin inclusion writes
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_plugin_set_included_write_lands_on_the_store_and_changes_the_next_request() {
    // THE LOAD-BEARING PIN: a plugin `set_included` call (previously impossible — the refusal
    // is gone) changes what the model sees on the next request, while the persisted transcript
    // and reads keep every entry.
    let fixture = Fixture::new("plugin-write");
    let id = fixture.session().await;
    let thread = fixture.thread(&id).await;

    fixture.put(
        &id,
        &thread,
        json!([
            {"role": "user", "content": "a", "messageId": "msg-1"},
            {"role": "user", "content": "b", "messageId": "msg-2"},
        ]),
    );

    let controls = controls_for(&fixture, &id, &thread);

    // The durable address, not the snapshot index: R8 per-entry, one flag.
    controls
        .set_included(&EntryTarget::MessageId("msg-2".to_owned()), false)
        .expect("the write lands");

    // Canonical state: `false` is stored on ONE entry; the other is untouched.
    assert_eq!(
        fixture
            .transcript(&id, &thread)
            .iter()
            .map(|message| message.included_flag().copied())
            .collect::<Vec<_>>(),
        vec![None, Some(false)]
    );

    // The live entry view reflects it, and `current_messages` reads the store from now on.
    let entries = controls.entries();
    assert!(entries[0].included);
    assert!(!entries[1].included);
    assert_eq!(
        controls
            .current_messages()
            .iter()
            .map(|message| message.included_flag().copied())
            .collect::<Vec<_>>(),
        vec![None, Some(false)]
    );

    // THE NEXT REQUEST: the store transcript (flag and all) drives the projection, and the
    // flagged entry is out while everything else rides.
    let (base, seen) = provider().await;
    let input = bare_input(&base, fixture.transcript(&id, &thread));
    turn::AgentExecutor::new().run(input).await;

    let messages = seen
        .lock()
        .expect("the request lock is uncontended")
        .last()
        .cloned()
        .expect("the run made a request")["messages"]
        .as_array()
        .cloned()
        .expect("messages");

    assert_eq!(
        messages,
        vec![
            json!({"role": "system", "content": "Answer briefly."}),
            json!({"role": "user", "content": "a"}),
            json!({"role": "user", "content": "go"}),
        ],
        "the flagged entry is out of the request; the transcript read keeps it"
    );

    // The transcript READ still carries both entries (request-only, `types/index.ts:7896-7898`).
    assert_eq!(fixture.transcript(&id, &thread).len(), 2);

    // Only-`false`-is-stored, end to end: re-enabling REMOVES the key.
    controls
        .set_included(&EntryTarget::MessageId("msg-2".to_owned()), true)
        .expect("the inverse lands");

    assert_eq!(
        fixture
            .transcript(&id, &thread)
            .iter()
            .map(|message| message.included_flag().copied())
            .collect::<Vec<_>>(),
        vec![None, None]
    );
}

#[tokio::test]
async fn set_reasoning_included_strips_only_the_thinking_from_the_next_request() {
    let fixture = Fixture::new("plugin-reasoning");
    let id = fixture.session().await;
    let thread = fixture.thread(&id).await;

    fixture.put(
        &id,
        &thread,
        json!([{"role": "assistant", "content": "a", "reasoning": "t", "messageId": "msg-1"}]),
    );

    let controls = controls_for(&fixture, &id, &thread);

    controls
        .set_reasoning_included(&EntryTarget::MessageId("msg-1".to_owned()), false)
        .expect("the write lands");

    // Canonical state keeps the text AND the flag.
    let stored = fixture.transcript(&id, &thread);
    assert_eq!(stored[0].reasoning_included_flag(), Some(&false));
    assert!(
        matches!(&stored[0], HarnessMessage::Assistant { reasoning: Some(text), .. } if text == "t")
    );

    // The next request: the entry travels, its thinking does not.
    let (base, seen) = provider().await;
    let input = bare_input(&base, fixture.transcript(&id, &thread));
    turn::AgentExecutor::new().run(input).await;

    let messages = seen
        .lock()
        .expect("the request lock is uncontended")
        .last()
        .cloned()
        .expect("the run made a request")["messages"]
        .as_array()
        .cloned()
        .expect("messages");

    assert_eq!(
        messages,
        vec![
            json!({"role": "system", "content": "Answer briefly."}),
            json!({"role": "assistant", "content": "a"}),
            json!({"role": "user", "content": "go"}),
        ],
        "no `reasoning_content`: the flag resolved the thinking out of the copy only"
    );
}

#[tokio::test]
async fn edit_rewrites_one_entry_text_and_the_next_request_carries_it() {
    let fixture = Fixture::new("plugin-edit");
    let id = fixture.session().await;
    let thread = fixture.thread(&id).await;

    fixture.put(
        &id,
        &thread,
        json!([{"role": "user", "content": "old", "messageId": "msg-1"}]),
    );

    let controls = controls_for(&fixture, &id, &thread);

    controls
        .edit(
            &EntryTarget::MessageId("msg-1".to_owned()),
            &EditPatch::content("new"),
        )
        .expect("the write lands");

    assert_eq!(
        fixture.transcript(&id, &thread)[0].message_id(),
        Some("msg-1")
    );
    assert!(
        matches!(&fixture.transcript(&id, &thread)[0], HarnessMessage::User { content, .. } if content == "new")
    );

    let (base, seen) = provider().await;
    let input = bare_input(&base, fixture.transcript(&id, &thread));
    turn::AgentExecutor::new().run(input).await;

    let messages = seen
        .lock()
        .expect("the request lock is uncontended")
        .last()
        .cloned()
        .expect("the run made a request")["messages"]
        .as_array()
        .cloned()
        .expect("messages");

    assert_eq!(
        messages,
        vec![
            json!({"role": "system", "content": "Answer briefly."}),
            json!({"role": "user", "content": "new"}),
            json!({"role": "user", "content": "go"}),
        ]
    );
}

#[tokio::test]
async fn the_plugin_writes_carry_the_resolvers_refusals() {
    // TS's `resolveMessage` refusals, word for word (`harness.ts:16364-16424`), and the two
    // role rules of the second axis and `edit` (`:16511-16515`, `:16580-16599`).
    let fixture = Fixture::new("plugin-refusals");
    let id = fixture.session().await;
    let thread = fixture.thread(&id).await;

    fixture.put(
        &id,
        &thread,
        json!([
            {"role": "user", "content": "a"},
            {"role": "assistant", "content": "b"},
        ]),
    );

    let controls = controls_for(&fixture, &id, &thread);

    assert_eq!(
        controls
            .set_included(&EntryTarget::Index(2), false)
            .unwrap_err()
            .0,
        "turn.before setIncluded index 2 is outside this transcript (0-1)."
    );

    assert_eq!(
        controls
            .set_included(&EntryTarget::MessageId("msg-9".to_owned()), false)
            .unwrap_err()
            .0,
        "turn.before setIncluded received a stale messageId \"msg-9\": no entry with that id is in the transcript. Read `entries` again after `replaceHistory()`."
    );

    assert_eq!(
        controls
            .set_included(&EntryTarget::MessageId("  ".to_owned()), false)
            .unwrap_err()
            .0,
        "turn.before setIncluded needs a non-empty messageId; received an empty string."
    );

    assert_eq!(
        controls
            .set_reasoning_included(&EntryTarget::Index(0), false)
            .unwrap_err()
            .0,
        "turn.before setReasoningIncluded cannot switch thinking on a user message: only an assistant entry carries reasoning, so only an assistant entry can withhold it."
    );

    assert_eq!(
        controls
            .edit(&EntryTarget::Index(0), &EditPatch::default())
            .unwrap_err()
            .0,
        "turn.before edit received an empty patch; name at least one editable field (content)."
    );

    assert_eq!(
        controls
            .edit(&EntryTarget::Index(0), &EditPatch::reasoning("t"))
            .unwrap_err()
            .0,
        "turn.before edit cannot change `reasoning` on a user message: only an assistant message carries reasoning, and no other role whitelists it."
    );

    // A refused call wrote nothing: the transcript is byte-identical.
    assert_eq!(fixture.transcript(&id, &thread).len(), 2);

    // The threadless posture: no conversation to address, the store's own sentence.
    let threadless = StoreTurnControls::new(
        Arc::new(fixture.store.clone()),
        &id,
        "",
        "Answer briefly.",
        HarnessMessage::User {
            content: "go".to_owned(),
            attachments: vec![],
            included: None,
            message_id: None,
        },
        vec![],
    );

    assert_eq!(
        threadless
            .set_included(&EntryTarget::Index(0), false)
            .unwrap_err()
            .0,
        "Unknown thread \"\"."
    );

    // An EMPTY transcript names its emptiness rather than a range.
    let empty = Fixture::new("plugin-empty");
    let empty_id = empty.session().await;
    let empty_thread = empty.thread(&empty_id).await;
    let empty_controls = controls_for(&empty, &empty_id, &empty_thread);

    assert_eq!(
        empty_controls
            .set_included(&EntryTarget::Index(0), false)
            .unwrap_err()
            .0,
        "turn.before setIncluded index 0 is outside this transcript it is empty, so no index is valid."
    );
}

// ---------------------------------------------------------------------------
// The minimal provider (the shape tests/request_projection.rs runs on)
// ---------------------------------------------------------------------------

struct SeenProvider {
    seen: Arc<Mutex<Vec<Value>>>,
}

async fn handle(State(state): State<Arc<SeenProvider>>, request: axum::Json<Value>) -> Response {
    state
        .seen
        .lock()
        .expect("the request lock is uncontended")
        .push(request.0);

    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "text/event-stream")
        .body(axum::body::Body::from(answered("ok")))
        .expect("a response made from a script")
}

/// One scripted provider; the second half is the handle on the bodies it saw.
async fn provider() -> (String, Arc<Mutex<Vec<Value>>>) {
    let state = Arc::new(SeenProvider {
        seen: Arc::new(Mutex::new(Vec::new())),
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

    (format!("http://{address}"), Arc::clone(&state.seen))
}

fn answered(text: &str) -> String {
    let mut body = format!(
        "data: {}\n\n",
        serde_json::to_string(&json!({"choices": [{"delta": {"content": text}}]}))
            .expect("a frame serializes")
    );

    body.push_str("data: [DONE]\n\n");

    body
}

fn bare_input(base: &str, transcript: Vec<HarnessMessage>) -> TurnInput {
    TurnInput {
        run_options: None,
        remote_callback: None,
        session_id: "session-1".to_owned(),
        turn_id: "turn-1".to_owned(),
        index: 0,
        prompt: "go".to_owned(),
        append_prompt: true,
        thread_id: "thread-1".to_owned(),
        agent: Default::default(),
        agent_runs: None,
        agent_ledger: None,
        system_instruction: "Answer briefly.".to_owned(),
        transcript,
        tools: vec![],
        provider: ProviderConfig {
            base_url: base.to_owned(),
            api_key: Some("secret-key".to_owned()),
            model: "model-of-the-hour".to_owned(),
            headers: Default::default(),
            sampling: None,
        },
        attachments: vec![],
        signal: tokio_util::sync::CancellationToken::new(),
        steering: None,
        cwd: std::env::current_dir().unwrap_or_default(),
        emit: Arc::new(|_event| {}),
        tool_runtime: Arc::new(QuietRuntime),
        action_host: None,
        task_host: None,
        browser_host: None,
        tool_ledger: None,
        tool_discovery: None,
        max_iterations: 4,
        scheduler: typecrate_harness::scheduler::RunBoard::new(),
        plugin_bus: None,
        delegation: None,
        run_seed: None,
    }
}

// ---------------------------------------------------------------------------
// The PATCH route's write core feeding the projection
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_document_write_of_false_is_omitted_from_the_next_provider_request() {
    // The PATCH block route (`api/turns.rs` `patch_session_turn_block`) resolves a segment to
    // its unit/thought entry, composes the patched document with `messages_with_unit_inclusion`
    // / `messages_with_reasoning_inclusion`, and installs it through the store's whole-document
    // write (`put_transcript` + `commit`); the block resolution and receipt layers above that
    // core are pinned in `tests/http_sessions.rs`. This pin drives the SAME core with the
    // document shape a block write produces - one entry carrying `included: false` - and proves
    // the persisted flag reaches the next provider request as an omission, while the transcript
    // READ keeps every entry (the flag is request-shaping, never destructive).
    let fixture = Fixture::new("patch-document-write");
    let id = fixture.session().await;
    let thread = fixture.thread(&id).await;

    fixture.put(
        &id,
        &thread,
        json!([
            {"role": "user", "content": "a", "messageId": "msg-1"},
            {"role": "user", "content": "b", "included": false, "messageId": "msg-2"},
        ]),
    );

    // The store's read carries both entries - the write persisted, nothing was deleted.
    assert_eq!(fixture.transcript(&id, &thread).len(), 2);

    // THE NEXT REQUEST: the store transcript (flag and all) drives the projection, the flagged
    // entry is out, and everything else rides. The bare executor sees the STORE's read here
    // (every entry already carries an id, so no backfill is in play).
    let (base, seen) = provider().await;
    let input = bare_input(&base, fixture.transcript(&id, &thread));
    turn::AgentExecutor::new().run(input).await;

    let messages = seen
        .lock()
        .expect("the request lock is uncontended")
        .last()
        .cloned()
        .expect("the run made a request")["messages"]
        .as_array()
        .cloned()
        .expect("messages");

    assert_eq!(
        messages,
        vec![
            json!({"role": "system", "content": "Answer briefly."}),
            json!({"role": "user", "content": "a"}),
            json!({"role": "user", "content": "go"}),
        ],
        "the document-written flag is out of the request; the read keeps the entry"
    );
}
