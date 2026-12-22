// =============================================================================
// store/plugin_runtime.rs - the STORE-BACKED `PluginRuntime`, plus the one place a
// session's shipped policies are installed on a `PluginHost`.
//
// TypeScript origin: the per-session `HarnessPluginApi` a run loop hands to
// `runPlugins` (`engine/harness.ts:2700-2722` - `threads.setContextLane` /
// `threads.getContextLane` reach the session's own harness instance, not a
// process-global one). One runtime is therefore PER SESSION: a `thread-<n>` id is
// minted per session (`ids::host_thread_id`), so a global thread-id lookup would
// be ambiguous between two sessions.
//
// WHY THIS FILE LIVES UNDER `store/` AND NOT UNDER `plugin/`
// ---------------------------------------------------------
// The plugin layer must not name `SessionStore` (see `plugin/diagnostics.rs` and
// `plugin/context.rs` headers): the dependency direction is store -> plugin, and
// this file is the adapter on the store side of that seam. `PluginRuntime` owns
// the METHOD WORDS; this file supplies the store's answers.
//
// WHY THE HOST IS INSTALLED HERE (issue 0017)
// ------------------------------------------
// `PluginHost::run` had no production caller under `src/`. This helper is that
// caller: it builds one bus per session, resolves the three policies this build has
// ported (`async-ping`, `context-compaction` and `context-trimmer`), and hands them the SAME
// plugin-settings handle the `/plugins` routes write through, so an operator's
// flip reaches the next dispatch. `Store::session_plugin_bus` caches the result
// per session, and the lane pump (`store/turns.rs` `pump_loop`) dispatches
// `turn.before` / `turn.after` / `run.*` / `thread.idle` through it, so a real
// submitted turn reaches `context-compaction` without a test driving the bus.
// `tests/context_compaction.rs` pins both the round-level cases and the
// submit-through-the-pump path.
// =============================================================================

use std::sync::{Arc, Mutex};

use crate::contract::{HarnessMessage, SubmitTaskRequest};
use crate::core_pruning::{
    ContextTokenAnchor, estimate_context_tokens, estimate_context_tokens_anchored,
};
use crate::error::ApiError;
use crate::plugin::async_ping::AsyncPingPlugin;
use crate::plugin::context::{
    ContextEntry, ControlError, EditPatch, EntryTarget, PluginRuntime, SendFuture, TurnControls,
};
use crate::plugin::context_compaction::ContextCompactionPlugin;
use crate::plugin::context_trimmer::ContextTrimmerPlugin;
use crate::plugin::diagnostics::{DiagnosticReporter, DiagnosticSink, SinkReporter};
use crate::plugin::event::PendingTool;
use crate::plugin::hooks::HookBus;
use crate::plugin::host::{HostError, PluginHost, PluginHostReport};
use crate::store::Store;

// ---------------------------------------------------------------------------
// The store-backed runtime
// ---------------------------------------------------------------------------

/// One session's `api.threads` / `api.agents` / `api.async` handle, backed by the store.
///
/// `store` is the same `Arc` the routes use; `session_id` scopes every lookup, so a
/// conversation id that exists in two sessions can never be answered by the wrong one.
#[derive(Clone)]
pub struct StorePluginRuntime {
    store: Arc<Store>,
    session_id: String,
}

impl std::fmt::Debug for StorePluginRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StorePluginRuntime")
            .field("session_id", &self.session_id)
            .finish_non_exhaustive()
    }
}

impl StorePluginRuntime {
    #[must_use]
    pub fn new(store: Arc<Store>, session_id: impl Into<String>) -> Self {
        Self {
            store,
            session_id: session_id.into(),
        }
    }

    #[must_use]
    pub fn session_id(&self) -> &str {
        &self.session_id
    }
}

impl PluginRuntime for StorePluginRuntime {
    fn agent_model(&self, agent: &str) -> Option<String> {
        // The live per-agent model ladder (`read::agent_model`), which is what compaction's
        // `modelLimits` resolution would consult once that half is ported. `None` for a
        // session that no longer exists, the same "no such agent" answer.
        self.store
            .lock()
            .session(&self.session_id)
            .map(|state| state.agent_model(agent))
    }

    fn async_pending(&self) -> Vec<PendingTool> {
        // THE REAL BOARD (W5b-ii): the store's one `TaskScheduler` (`Store::open` builds
        // it, `turn.rs` scopes it per run), read UNFILTERED — every pending call of every
        // run this store owns. The W5b-i honest-empty stood because the board did not
        // exist yet; it does, and `async-ping`'s sweep/tick read through here.
        self.store
            .scheduler
            .board
            .pending(None)
            .into_iter()
            .map(|entry| PendingTool {
                call_id: entry.call_id,
                name: entry.name,
                elapsed_ms: entry.elapsed_ms,
            })
            .collect()
    }

    fn async_pending_for(&self, agent: Option<&str>) -> Vec<PendingTool> {
        // The identity filter the board answers natively (`scheduler.pending(agent)`);
        // the trait default ("ignore the filter") would be a SUPERSET here, and the
        // heartbeat sweeps by scheduler key, so the filtered read is the honest one.
        self.store
            .scheduler
            .board
            .pending(agent)
            .into_iter()
            .map(|entry| PendingTool {
                call_id: entry.call_id,
                name: entry.name,
                elapsed_ms: entry.elapsed_ms,
            })
            .collect()
    }

    fn async_wake(&self, agent: Option<&str>) {
        // THE PARKED-RUN WAKE (W5b-ii): the board's `on_wake` routes through its registry
        // into the parked run's notify (`scheduler.rs` `WakeRegistry`); this is the same
        // door the plugin's tick drives. `None` wakes every agent WITH pending work (the
        // board's own `wake(None)` skips a drained agent — a false claim costs a turn).
        match agent {
            Some(agent) => self.store.scheduler.wake().wake(agent),
            None => self.store.scheduler.board.wake(None),
        }
    }

    fn context_lane(&self, thread_id: &str) -> Option<u64> {
        // A refused read (unknown conversation) answers `None`, which the plugin treats as
        // lane 0 only AFTER its `thread_exists` guard: see `ContextCompactionPlugin::bump_lane`.
        self.store
            .thread_context_lane(&self.session_id, thread_id)
            .ok()
            .flatten()
    }

    fn set_context_lane(&self, thread_id: &str, lane: u64) {
        // The infallible half of the seam: a caller with no failure channel discards the
        // refusal. The compaction plugin uses `try_set_context_lane`, which reports it.
        let _ = self
            .store
            .set_thread_context_lane(&self.session_id, thread_id, lane);
    }

    fn try_set_context_lane(&self, thread_id: &str, lane: u64) -> Result<(), ControlError> {
        self.store
            .set_thread_context_lane(&self.session_id, thread_id, lane)
            .map_err(|error| ControlError::new(error.message))
    }

    fn thread_exists(&self, thread_id: &str) -> bool {
        self.store.has_thread(&self.session_id, thread_id)
    }

    fn thread_send(&self, thread_id: &str, input: &str) -> SendFuture {
        // THE CONTINUATION-NUDGE SEND (compaction's `api.threads.send`, `harness.ts`'s queued
        // host-shaped turn): the store's submit path is the machinery - a submit addressed to a
        // durable conversation queues a turn whose pump dispatches `turn.before` (the lazy range
        // finalize consumes the `finishing` phase there) and then runs the conversation back to
        // life. The nudge's run queues behind the dying run's actor lock exactly like the TS one.
        let store = Arc::clone(&self.store);
        let session_id = self.session_id.clone();
        let thread_id = thread_id.to_owned();
        let input = input.to_owned();

        Box::pin(async move {
            store
                .submit_queued(
                    &session_id,
                    SubmitTaskRequest {
                        input: input.clone(),
                        attachments: Vec::new(),
                        references: Vec::new(),
                        thread_id: Some(thread_id.clone()),
                    },
                )
                .await
                .map_err(|error| ControlError::new(error.message))?;

            // The queued text travels back as the message the send committed (the shape TS's
            // `sendThreadMessage` resolves on: the appended user turn, not the receipt).
            Ok(HarnessMessage::User {
                content: input,
                attachments: Vec::new(),
                included: None,
                message_id: None,
            })
        })
    }
}

// ---------------------------------------------------------------------------
// The production `TurnControls` (the run loop's round-scoped surface)
// ---------------------------------------------------------------------------

/// The `turn.before` control surface a production run hands the bus.
///
/// This is the adapter that makes issue 0017's summarize pass reachable: `ContextCompactionPlugin`
/// reads `entries` / `current_estimated_tokens`, parks through `pause`, commits its instruction
/// through `replace_history`, and raises the lane through the store-backed `PluginRuntime`. Every
/// write below is the real store write (`store/threads.rs`), not a test double.
///
/// WHAT IS DELIBERATELY PARTIAL. `thread_send` remains the run-loop wave's honest refusal (the
/// adapter has no send seam). The inclusion/reasoning/edit writes LANDED in W12a: they resolve
/// the target against the live transcript (TS's `resolveMessage`, `harness.ts:16364-16424`),
/// write ONE entry through the PATCH route's own copy core, and commit through the run-side
/// door - see the section below. `set_transcript` stays the pure request-only override
/// (`HarnessTurnBeforeContext.setTranscript`).
pub struct StoreTurnControls {
    store: Arc<Store>,
    session_id: String,
    thread_id: String,
    /// The leading instruction blocks the request projection carries, counted by the same estimator
    /// the UI context bar uses (`core_pruning::estimate_context_tokens`).
    instructions: Vec<String>,
    /// The entry-time request projection: committed transcript plus the prompt. The store's
    /// committed transcript does not contain the in-flight prompt (the executor appends it), so this
    /// is what `requestTurn` measures in TS - the committed history plus the prompt plus the
    /// instruction blocks.
    projected: Vec<HarnessMessage>,
    /// A request-only rewrite (`setTranscript`); never durable.
    request_override: Mutex<Option<Vec<HarnessMessage>>>,
    /// True once `replace_history` committed: from that moment `current_messages` must read the
    /// store, because the canonical transcript the run should send changed under the round.
    canonical_written: Mutex<bool>,
    /// THE PROVIDER ANCHOR of this run (`run.tokenAnchor`, T5.4): the last reported `usage.input`
    /// paired with the `transcript_chars` of the request that produced it. `None` is a run whose
    /// first boundary this is - TypeScript resets the anchor per run too, so a pump-built
    /// round starts unanchored and the plain heuristic answers until a request reports usage.
    anchor: Option<ContextTokenAnchor>,
}

impl StoreTurnControls {
    #[must_use]
    pub fn new(
        store: Arc<Store>,
        session_id: impl Into<String>,
        thread_id: impl Into<String>,
        system_instruction: impl Into<String>,
        prompt: HarnessMessage,
        transcript: Vec<HarnessMessage>,
    ) -> Self {
        let mut projected = transcript;

        projected.push(prompt.clone());

        Self {
            store,
            session_id: session_id.into(),
            thread_id: thread_id.into(),
            instructions: vec![system_instruction.into()],
            projected,
            request_override: Mutex::new(None),
            canonical_written: Mutex::new(false),
            anchor: None,
        }
    }

    /// THE ANCHOR SETTER (T5.4): a run whose earlier request reported `usage.input` pairs it with
    /// the weight of exactly that request's transcript and hands the pair here; every later
    /// `current_estimated_tokens` then extrapolates only the DELTA (`estimateContextTokensHybrid`)
    /// instead of re-guessing the whole prefix at chars/4.
    #[must_use]
    pub fn with_anchor(mut self, anchor: ContextTokenAnchor) -> Self {
        self.anchor = Some(anchor);

        self
    }

    /// The request-only transcript a handler asked the provider to send (`setTranscript`).
    #[must_use]
    pub fn request_override(&self) -> Option<Vec<HarnessMessage>> {
        self.request_override
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Whether a handler committed a new canonical transcript during the round.
    #[must_use]
    pub fn canonical_written(&self) -> bool {
        *self
            .canonical_written
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The conversation's committed transcript right now, if it still exists.
    fn live_transcript(&self) -> Option<Vec<HarnessMessage>> {
        self.store
            .thread_messages(&self.session_id, &self.thread_id)
    }

    // -----------------------------------------------------------------------
    // The inclusion writes (W12a): the three former refusals become real
    // -----------------------------------------------------------------------

    /// The transcript a write resolves against, with the store's OWN named refusal when the
    /// conversation is not addressable. TS applies a branch run's flag to its ephemeral copy
    /// and persists nothing (`harness.ts:16466-16472`); this crate's controls carry no
    /// ephemeral copy, so the write door's `Unknown thread` sentence IS the honest answer.
    fn require_transcript(&self) -> Result<Vec<HarnessMessage>, ControlError> {
        self.live_transcript().ok_or_else(|| {
            ControlError::new(crate::store::threads::unknown_thread(&self.thread_id).message)
        })
    }

    /// THE COMMIT every inclusion write ends in: the run-side door
    /// ([`crate::store::threads::Store::replace_thread_transcript`]), which carries NO
    /// live-work guard - the caller IS the run at its own boundary (`threads.rs:487-492`),
    /// and the PATCH route's `put_transcript` would 409 a running conversation by design.
    /// The canonical-write flag moves with it, exactly like `replace_history`:
    /// `current_messages` and the pump's post-round precedence
    /// (`store/turns.rs` `dispatch_turn_before`) both read the store from then on, so the
    /// flag lands on THIS request - the same-request-seeps rule
    /// (`types/index.ts:7907-7911`).
    fn commit_canonical_write(&self, patched: Vec<HarnessMessage>) -> Result<(), ControlError> {
        self.store
            .replace_thread_transcript(&self.session_id, &self.thread_id, &patched)
            .map_err(|error| ControlError::new(error.message))?;

        *self
            .canonical_written
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = true;

        Ok(())
    }
}

/// ONE entry-target resolution, TS's `resolveMessage` (`harness.ts:16364-16424`) minus the
/// entry-object form (a Rust entry is a value; the durable address is [`EntryTarget::MessageId`]
/// and the snapshot index [`EntryTarget::Index`]). READ-ONLY by contract: a control resolves
/// first and writes only after every argument has been accepted, so a rejected call can never
/// leave a half-applied write.
fn resolve_entry_index(
    messages: &[HarnessMessage],
    target: &EntryTarget,
    label: &str,
) -> Result<usize, ControlError> {
    match target {
        EntryTarget::Index(index) => {
            if *index < messages.len() {
                return Ok(*index);
            }

            // An EMPTY transcript has no range to name: "0--1" claimed index 0 was valid
            // (`harness.ts:16382-16387`).
            let bounds = if messages.is_empty() {
                "it is empty, so no index is valid".to_owned()
            } else {
                format!("(0-{})", messages.len() - 1)
            };

            Err(ControlError::new(format!(
                "turn.before {label} index {index} is outside this transcript {bounds}."
            )))
        }
        EntryTarget::MessageId(id) => {
            // Empty and whitespace-only ids are refused as a MISTAKE, not treated as "not
            // found": a silent stale refusal would send the caller looking for a lost turn
            // instead of a mistyped argument (`harness.ts:16400-16406`).
            if id.trim().is_empty() {
                return Err(ControlError::new(format!(
                    "turn.before {label} needs a non-empty messageId; received an empty string."
                )));
            }

            // A scan, no index: an id is a durable address, not a lookup table, and a scan can
            // never be stale. Duplicate ids inside ONE transcript resolve to the FIRST entry
            // (`harness.ts:16335-16342`).
            messages
                .iter()
                .position(|message| message.message_id() == Some(id.as_str()))
                .ok_or_else(|| {
                    ControlError::new(format!(
                        "turn.before {label} received a stale messageId {id:?}: no entry with that id is in the transcript. Read `entries` again after `replaceHistory()`."
                    ))
                })
        }
    }
}

/// The article in front of a role name in a refusal ("a user message", "an assistant message")
/// (`roleArticle`, `harness.ts:1183-1184`).
fn role_article(message: &HarnessMessage) -> &'static str {
    if matches!(message, HarnessMessage::Assistant { .. }) {
        "an"
    } else {
        "a"
    }
}

/// The role word a refusal names (`message.role`).
fn role_name(message: &HarnessMessage) -> &'static str {
    match message {
        HarnessMessage::System { .. } => "system",
        HarnessMessage::User { .. } => "user",
        HarnessMessage::Assistant { .. } => "assistant",
        HarnessMessage::Tool { .. } => "tool",
    }
}

/// The editable-field list for one role, as the empty-patch refusal states it
/// (`editableFieldsOf`, `harness.ts:1178-1179`).
fn editable_fields_of(message: &HarnessMessage) -> &'static str {
    if matches!(message, HarnessMessage::Assistant { .. }) {
        "content, reasoning"
    } else {
        "content"
    }
}

impl TurnControls for StoreTurnControls {
    fn thread_id(&self) -> &str {
        &self.thread_id
    }

    fn entries(&self) -> Vec<ContextEntry> {
        self.live_transcript()
            .unwrap_or_default()
            .into_iter()
            .enumerate()
            .map(|(index, message)| ContextEntry {
                index,
                included: !message.is_withheld(),
                reasoning_included: !message.is_reasoning_withheld(),
                estimated_tokens: estimate_context_tokens(std::slice::from_ref(&message), &[]),
                message,
            })
            .collect()
    }

    fn current_messages(&self) -> Vec<HarnessMessage> {
        if let Some(override_messages) = self.request_override() {
            return override_messages;
        }

        if self.canonical_written() {
            return self.live_transcript().unwrap_or_default();
        }

        // Nothing has written yet: the projection is the committed transcript plus the prompt,
        // which is the array TS's `requestTurn` hands the round.
        self.projected.clone()
    }

    fn current_estimated_tokens(&self) -> f64 {
        // THE ANCHORED READING (T5.4): with a run anchor this is the hybrid figure - the anchor's
        // real count plus the margined growth since it - and byte-for-byte the plain chars/4
        // heuristic without one (`estimate_context_tokens_anchored`'s no-anchor leg).
        estimate_context_tokens_anchored(
            &self.current_messages(),
            &self.instructions,
            self.anchor.as_ref(),
        )
    }

    fn set_included(&self, target: &EntryTarget, included: bool) -> Result<(), ControlError> {
        // ONE ENTRY, NOT A UNIT (R8, `harness.ts:16433-16438`, `types/index.ts:7899-7905`): the
        // write never fans out - targeting the assistant entry of a tool-call block withholds
        // that REQUEST while its results keep riding as ownerless entries, and targeting one
        // result leaves its call's slot to the projection's `withheld` placeholder. The flag
        // write is the PATCH route's own copy core (`api/turns.rs
        // messages_with_unit_inclusion`) with a unit list of ONE index, and the only-`false`-is-
        // stored rule is that core's: `false` writes the key, `true` REMOVES it.
        let messages = self.require_transcript()?;
        let index = resolve_entry_index(&messages, target, "setIncluded")?;

        let patched =
            crate::api::turns::messages_with_unit_inclusion(&messages, &[index], included);

        self.commit_canonical_write(patched)
    }

    fn set_reasoning_included(
        &self,
        target: &EntryTarget,
        included: bool,
    ) -> Result<(), ControlError> {
        // THE SECOND AXIS, sharing `setIncluded`'s primitive shape point for point
        // (`harness.ts:16476-16539`): the same resolver, the same resolve-first order, then one
        // per-entry flag write. The entry KEEPS travelling with its content and tool calls
        // intact; only its request copy drops `reasoning` (the projection's
        // `withoutWithheldReasoning` arm), so provider pairing is untouched.
        let messages = self.require_transcript()?;
        let index = resolve_entry_index(&messages, target, "setReasoningIncluded")?;

        // The role check (`harness.ts:16511-16515`): only an assistant entry carries reasoning.
        let message = &messages[index];

        if !matches!(message, HarnessMessage::Assistant { .. }) {
            return Err(ControlError::new(format!(
                "turn.before setReasoningIncluded cannot switch thinking on {} {} message: only an assistant entry carries reasoning, so only an assistant entry can withhold it.",
                role_article(message),
                role_name(message)
            )));
        }

        let patched =
            crate::api::turns::messages_with_reasoning_inclusion(&messages, index, included);

        self.commit_canonical_write(patched)
    }

    fn edit(&self, target: &EntryTarget, patch: &EditPatch) -> Result<(), ControlError> {
        // Context editing (pipeline T3.1/T3.2, `harness.ts:16541-16640`): the same resolver,
        // validation BEFORE any write, and one canonical write. The typed patch makes TS's
        // per-field string checks type-level, so the runtime rules left are the empty patch and
        // the assistant-only `reasoning`.
        let messages = self.require_transcript()?;
        let index = resolve_entry_index(&messages, target, "edit")?;
        let message = &messages[index];

        if patch.content.is_none() && patch.reasoning.is_none() {
            return Err(ControlError::new(format!(
                "turn.before edit received an empty patch; name at least one editable field ({}).",
                editable_fields_of(message)
            )));
        }

        if patch.reasoning.is_some() && !matches!(message, HarnessMessage::Assistant { .. }) {
            return Err(ControlError::new(format!(
                "turn.before edit cannot change `reasoning` on {} {} message: only an assistant message carries reasoning, and no other role whitelists it.",
                role_article(message),
                role_name(message)
            )));
        }

        // THE WRITE, in place on the copy (`harness.ts:16616-16628`): `content` exists on every
        // role and assigns an EXISTING key; `reasoning` is assistant-only and the check above
        // proved it. A field the patch does not name is left exactly as it was.
        let mut patched = messages.clone();

        if let Some(text) = &patch.content {
            match &mut patched[index] {
                HarnessMessage::System { content, .. }
                | HarnessMessage::User { content, .. }
                | HarnessMessage::Assistant { content, .. }
                | HarnessMessage::Tool { content, .. } => *content = text.clone(),
            }
        }

        if let (Some(text), HarnessMessage::Assistant { reasoning, .. }) =
            (&patch.reasoning, &mut patched[index])
        {
            *reasoning = Some(text.clone());
        }

        self.commit_canonical_write(patched)
    }

    fn set_transcript(&self, messages: &[HarnessMessage]) -> Result<(), ControlError> {
        *self
            .request_override
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(messages.to_vec());

        Ok(())
    }

    fn replace_history(&self, messages: &[HarnessMessage]) -> Result<(), ControlError> {
        self.store
            .replace_thread_transcript(&self.session_id, &self.thread_id, messages)
            .map_err(|error| ControlError::new(error.message))?;

        *self
            .canonical_written
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = true;

        Ok(())
    }

    fn pause(&self, owner: &str) -> Result<(), ControlError> {
        self.store
            .pause_thread(&self.session_id, &self.thread_id, owner)
            .map_err(|error| ControlError::new(error.message))
    }

    fn resume(&self, owner: &str) -> Result<(), ControlError> {
        self.store
            .resume_thread(&self.session_id, &self.thread_id, Some(owner))
            .map(|_resumed| ())
            .map_err(|error| ControlError::new(error.message))
    }

    fn has_persistent_thread(&self) -> bool {
        // A branch run or a threadless `writer('go')` turn has `thread_id == ""` (the store's
        // spelling); a restored/deleted conversation is not addressable either.
        !self.thread_id.is_empty() && self.store.has_thread(&self.session_id, &self.thread_id)
    }
}

impl std::fmt::Debug for StoreTurnControls {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StoreTurnControls")
            .field("session_id", &self.session_id)
            .field("thread_id", &self.thread_id)
            .finish_non_exhaustive()
    }
}

// ---------------------------------------------------------------------------
// The session diagnostic sink
// ---------------------------------------------------------------------------

/// Routes a policy report into the SESSION's durable diagnostic journal.
///
/// `SinkReporter` stamps `at`; this sink only lands the record, exactly the five-line adapter
/// `plugin/diagnostics.rs`'s header describes. The report rides the next state-change save
/// (`SessionState::note_plugin_diagnostic`'s documented rule), so a chatty plugin cannot drive
/// the whole-document save rate.
pub struct SessionDiagnosticSink {
    store: Arc<Store>,
    session_id: String,
}

impl SessionDiagnosticSink {
    #[must_use]
    pub fn new(store: Arc<Store>, session_id: impl Into<String>) -> Self {
        Self {
            store,
            session_id: session_id.into(),
        }
    }
}

impl DiagnosticSink for SessionDiagnosticSink {
    fn note_plugin_diagnostic(&mut self, entry: crate::contract::SessionPluginDiagnostic, at: u64) {
        let mut inner = self.store.lock();

        if let Some(state) = inner.session_mut(&self.session_id) {
            state.note_plugin_diagnostic(entry, at);
        }
    }
}

// ---------------------------------------------------------------------------
// Installing the policies
// ---------------------------------------------------------------------------

/// One session's installed policy surface: the bus later dispatches run through, the report the
/// Plugins pane reads, and the store-backed runtime the handlers act through.
pub struct SessionPluginHost {
    pub bus: Arc<HookBus>,
    pub report: PluginHostReport,
    pub runtime: Arc<dyn PluginRuntime>,
}

/// Installs the shipped policies for ONE session (`runPlugins` at session construction).
///
/// The runtime is per session because the TS api is (`engine/harness.ts:2700-2722`): every
/// `thread_id` answer is scoped to this session, so two sessions holding `thread-1` cannot shadow
/// each other. The plugin-settings handle is the store's own, so `PATCH /plugins/{id}` reaches the
/// next dispatch without a rebuild. Diagnostics land in this session's journal.
///
/// The policies are the three this build has ported: `async-ping`, `context-compaction` and
/// `context-trimmer` (W12c closed the last context item - the catalogue's scan order puts the
/// trimmer third, and the resolved list applies them in that order).
///
/// # Errors
///
/// The first resolution/setup failure from [`PluginHost::run`], mapped to the store's 500 shape.
pub fn install_session_plugins(
    store: Arc<Store>,
    session_id: &str,
) -> Result<SessionPluginHost, ApiError> {
    let settings = store.plugin_settings_handle();
    let runtime: Arc<dyn PluginRuntime> =
        Arc::new(StorePluginRuntime::new(Arc::clone(&store), session_id));
    let reporter: Arc<dyn DiagnosticReporter> = Arc::new(SinkReporter::new(
        SessionDiagnosticSink::new(Arc::clone(&store), session_id),
    ));

    // A fresh bus per session: subscriptions die with the session, so a test harness and a live
    // session never inherit each other's hooks.
    let bus = Arc::new(HookBus::new());

    let ping = AsyncPingPlugin::new();
    let compaction = ContextCompactionPlugin::new();
    let trimmer = ContextTrimmerPlugin::new();

    let report = PluginHost::run(
        &[&ping, &compaction, &trimmer],
        &[],
        &bus,
        settings,
        reporter,
        Arc::clone(&runtime),
    )
    .map_err(|error: HostError| {
        ApiError::internal(format!(
            "The shipped plugin policies could not be installed: {error}"
        ))
    })?;

    Ok(SessionPluginHost {
        bus,
        report,
        runtime,
    })
}
