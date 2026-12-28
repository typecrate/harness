// =============================================================================
// store/plugin_runtime.rs - the STORE-BACKED `PluginRuntime`, plus the one place a
// session's shipped policies are installed on a `PluginHost`.
//
// TypeScript origin: the per-session `HarnessPluginApi` a run loop hands to
// `runPlugins` (`engine/harness.ts:2700-2722` - `threads.setContextLane` /
// `threads.getContextLane` reach the session's own harness instance, not a
// process-global one). One runtime is therefore PER SESSION: a `thread-<n>` id is
// minted per session (`ids::host_thread_id`), so a global thread-id lookup would
// be ambiguous between two sessions. The host also installs `chat-preload` with
// this same per-session settings provider and live store binding.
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
// caller: it builds one bus per session, resolves the three discovered policies this build has
// ported (`async-ping`, `context-compaction` and `context-trimmer`) plus the host `chat-preload`
// policy, and hands them the SAME session-scoped settings provider the session routes write
// through, so an operator's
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
    ContextTokenAnchor, estimate_context_tokens, estimate_context_tokens_anchored, transcript_chars,
};
use crate::error::ApiError;
use crate::plugin::async_ping::AsyncPingPlugin;
use crate::plugin::chat_preload::{
    CHAT_PRELOAD_PLUGIN_NAME, ChatPreloadPlugin, ChatPreloadRuntime, ChatPreloadThread,
};
use crate::plugin::context::{
    ContextEntry, ControlError, EditPatch, EntryTarget, PluginRuntime, SendFuture, TurnControls,
};
use crate::plugin::context_compaction::ContextCompactionPlugin;
use crate::plugin::context_trimmer::ContextTrimmerPlugin;
use crate::plugin::diagnostics::{DiagnosticReporter, DiagnosticSink, SinkReporter};
use crate::plugin::event::{Contribution, Payload, PendingTool, TurnBeforePayload, TurnDecision};
use crate::plugin::hooks::{
    HookBus, ModelRound, ModelRoundHook, ModelRoundOutcome, ModelRoundProjector,
};
use crate::plugin::host::{
    HostError, Plugin, PluginHost, PluginHostReport, ResolvedPlugin, SettingsProviderFactory,
};
use crate::plugin::remote_callback::RemoteCallbackPlugin;
use crate::plugin::settings::{MapSettingsProvider, SettingsProvider};
use crate::plugins::{PluginSettingDescriptor, SettingValue};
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
        // Compaction's continuation is another native turn of the same host run. Carry its immutable
        // snapshot and correlation rather than dropping the remote bridge at this boundary.
        let run_options = store
            .continuation_remote_run(&session_id, &thread_id)
            .and_then(|context| context.options);

        Box::pin(async move {
            store
                .submit_queued(
                    &session_id,
                    SubmitTaskRequest {
                        run_options,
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

    fn current_remote_run(&self, thread_id: &str) -> Option<crate::contract::RemoteRunContext> {
        self.store.current_remote_run(&self.session_id, thread_id)
    }

    fn current_remote_run_for_turn(
        &self,
        thread_id: &str,
        turn_id: &str,
    ) -> Option<crate::contract::RemoteRunContext> {
        self.store
            .remote_run_for_turn(&self.session_id, thread_id, turn_id)
    }

    fn continuation_remote_run(
        &self,
        thread_id: &str,
    ) -> Option<crate::contract::RemoteRunContext> {
        self.store
            .continuation_remote_run(&self.session_id, thread_id)
    }

    fn current_run_cancellation(
        &self,
        thread_id: &str,
        turn_id: &str,
    ) -> Option<tokio_util::sync::CancellationToken> {
        self.store
            .current_run_cancellation(&self.session_id, thread_id, turn_id)
    }
}

// ---------------------------------------------------------------------------
// Session-scoped settings and live preload source resolution
// ---------------------------------------------------------------------------

/// The exact provider the session plugin routes write through. It reads `SessionState::plugins`
/// under the store lock on every call, so an already-installed host sees the next PATCH without a
/// rebuild and without capturing the process-global settings handle.
#[derive(Clone)]
pub struct StoreSessionSettingsProvider {
    store: Arc<Store>,
    session_id: String,
    owner: Arc<str>,
    declared: &'static [PluginSettingDescriptor],
}

impl StoreSessionSettingsProvider {
    #[must_use]
    pub fn new(
        store: Arc<Store>,
        session_id: impl Into<String>,
        owner: &str,
        declared: &'static [PluginSettingDescriptor],
    ) -> Self {
        Self {
            store,
            session_id: session_id.into(),
            owner: Arc::from(owner),
            declared,
        }
    }
}

impl SettingsProvider for StoreSessionSettingsProvider {
    fn owner(&self) -> &str {
        &self.owner
    }

    fn scope_id(&self) -> Option<&str> {
        Some(self.session_id.as_str())
    }

    fn declared(&self) -> &'static [PluginSettingDescriptor] {
        self.declared
    }

    fn stored(&self) -> serde_json::Map<String, serde_json::Value> {
        let mut stored = self
            .store
            .lock()
            .session(&self.session_id)
            .map(|state| state.plugins.stored_overrides(self.owner.as_ref()))
            .unwrap_or_default();

        // Preview shaping lives in store/turns.rs and intentionally remains outside the A49 host
        // adapter. When a manifest omits chat-preload, this provider's synthetic disabled override
        // makes its existing `chat_preload_enabled` gate honest without editing that module. The
        // synthetic value is scoped to the session and never becomes a durable operator override.
        let selected = self
            .store
            .config()
            .plugin_catalogue
            .as_ref()
            .is_none_or(|catalogue| {
                catalogue
                    .iter()
                    .any(|metadata| metadata.name == self.owner.as_ref())
            });
        if !selected {
            stored.insert(
                crate::plugins::PLUGIN_ENABLED_KEY.to_owned(),
                serde_json::Value::Bool(false),
            );
        }

        stored
    }

    fn revision(&self) -> u64 {
        self.store
            .lock()
            .session(&self.session_id)
            .map(|state| state.plugins.revision())
            .unwrap_or(0)
    }

    fn write(
        &self,
        key: &str,
        value: Option<&serde_json::Value>,
    ) -> Result<Option<serde_json::Value>, String> {
        let reset = value.is_none_or(serde_json::Value::is_null);
        let patch = serde_json::Map::from_iter([(
            key.to_owned(),
            value.cloned().unwrap_or(serde_json::Value::Null),
        )]);

        self.store
            .update_session_plugin_settings(&self.session_id, self.owner.as_ref(), &patch)
            .map_err(|error| error.message)?;

        let applied = if reset {
            None
        } else {
            self.store
                .lock()
                .session(&self.session_id)
                .and_then(|state| state.plugins.get(self.owner.as_ref(), key))
                .map(|value: SettingValue| value.to_json())
        };

        Ok(applied)
    }
}

/// Builds one provider per resolved plugin, all backed by the SAME session-scoped store.
#[must_use]
pub fn session_settings_factory(
    store: Arc<Store>,
    session_id: impl Into<String>,
) -> SettingsProviderFactory {
    let session_id = session_id.into();

    Arc::new(move |owner, declared| -> Arc<dyn SettingsProvider> {
        Arc::new(StoreSessionSettingsProvider::new(
            Arc::clone(&store),
            session_id.clone(),
            owner,
            declared,
        ))
    })
}

/// The store-backed live source binding for one session's preload plugin.
#[derive(Clone)]
pub struct StoreChatPreloadRuntime {
    store: Arc<Store>,
    session_id: String,
}

impl StoreChatPreloadRuntime {
    #[must_use]
    pub fn new(store: Arc<Store>, session_id: impl Into<String>) -> Self {
        Self {
            store,
            session_id: session_id.into(),
        }
    }
}

impl ChatPreloadRuntime for StoreChatPreloadRuntime {
    fn target_id(&self, provider: &dyn SettingsProvider) -> Option<String> {
        if provider.owner() != CHAT_PRELOAD_PLUGIN_NAME {
            return None;
        }

        if provider.scope_id() != Some(self.session_id.as_str()) {
            // A process-global or unscoped provider is not the exact per-session provider the
            // binding owns; accepting it would make one runtime answer for every session.
            return None;
        }

        self.store
            .lock()
            .session(&self.session_id)
            .map(|_| self.session_id.clone())
    }

    fn supports_chat_preload(&self, target_id: &str) -> bool {
        if target_id != self.session_id {
            return false;
        }

        self.store
            .lock()
            .session(&self.session_id)
            .is_some_and(|state| state.record.preset.name == "chat")
    }

    fn source_exists(&self, source_id: &str) -> bool {
        self.store.lock().session(source_id).is_some()
    }

    fn host_threads(&self, source_id: &str) -> Result<Vec<ChatPreloadThread>, String> {
        let inner = self.store.lock();
        let state = inner
            .session(source_id)
            .ok_or_else(|| format!("Unknown session \"{source_id}\"."))?;

        Ok(state
            .threads
            .values()
            .map(|thread| ChatPreloadThread {
                id: thread.id.clone(),
                sequence: thread.sequence,
                host: thread.origin == "host",
                active: thread.inactive != Some(true),
                message_count: Some(if state.invalid_threads.contains_key(&thread.id) {
                    0
                } else {
                    thread.messages.len()
                }),
                unreadable: state.invalid_threads.contains_key(&thread.id),
            })
            .collect())
    }

    fn thread_messages(
        &self,
        source_id: &str,
        thread_id: &str,
    ) -> Result<Vec<HarnessMessage>, String> {
        let inner = self.store.lock();
        let state = inner
            .session(source_id)
            .ok_or_else(|| format!("Unknown session \"{source_id}\"."))?;

        if state.invalid_threads.contains_key(thread_id) {
            return Err(format!(
                "Thread \"{thread_id}\" has an unreadable transcript."
            ));
        }

        state
            .thread(thread_id)
            .map(|thread| thread.messages.clone())
            .ok_or_else(|| format!("Unknown thread \"{thread_id}\"."))
    }

    fn entry_instructions(&self, source_id: &str) -> Result<Vec<String>, String> {
        let inner = self.store.lock();
        let state = inner
            .session(source_id)
            .ok_or_else(|| format!("Unknown session \"{source_id}\"."))?;
        let catalogue = Arc::clone(&inner.host_agents);
        let agent = state.primary_agent();
        let (instruction, _source, _guidelines) = state.instruction_for(&agent, &catalogue);

        Ok(vec![instruction])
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
    /// Actual executor rounds carry their run history separately from the durable store. The
    /// history includes the in-flight prompt and prior tool rounds; request-only preload never
    /// enters this vector.
    model_history: Option<Arc<Mutex<Vec<HarnessMessage>>>>,
    /// Re-projects canonical history after inclusion/reasoning/edit/replace writes. The executor
    /// supplies the same pairing/pending-call projection used for the provider request.
    model_projector: Option<ModelRoundProjector>,
    /// Request-only overlay weight declared by earlier-priority handlers. It is added to both the
    /// entry and live estimates and is discarded with this round's controls.
    reserved_tokens: Mutex<f64>,
    /// Character weight of the preload overlay actually written to this request. It is subtracted
    /// only when the executor pairs provider usage with the next request base.
    request_overlay_chars: Mutex<f64>,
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
            model_history: None,
            model_projector: None,
            reserved_tokens: Mutex::new(0.0),
            request_overlay_chars: Mutex::new(0.0),
        }
    }

    /// Builds controls over an actual executor round. `projection` is the exact provider request;
    /// `canonical` is the run history used by entries and subsequent re-projection.
    #[must_use]
    pub fn for_model_round(
        store: Arc<Store>,
        session_id: impl Into<String>,
        thread_id: impl Into<String>,
        canonical: Vec<HarnessMessage>,
        projection: Vec<HarnessMessage>,
        projector: ModelRoundProjector,
        anchor: Option<ContextTokenAnchor>,
    ) -> Self {
        Self {
            store,
            session_id: session_id.into(),
            thread_id: thread_id.into(),
            // The projection already contains the instruction message, so adding instructions
            // here would count them twice.
            instructions: Vec::new(),
            projected: projection,
            request_override: Mutex::new(None),
            canonical_written: Mutex::new(false),
            anchor,
            model_history: Some(Arc::new(Mutex::new(canonical))),
            model_projector: Some(projector),
            reserved_tokens: Mutex::new(0.0),
            request_overlay_chars: Mutex::new(0.0),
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

    /// The current canonical run history, or the durable transcript for the legacy pump adapter.
    #[must_use]
    pub fn canonical_messages(&self) -> Vec<HarnessMessage> {
        if let Some(history) = &self.model_history {
            return history
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone();
        }

        self.live_transcript().unwrap_or_default()
    }

    /// Re-projects canonical history after a writer changed it, using the executor's projection.
    #[must_use]
    pub fn projected_canonical_messages(&self) -> Vec<HarnessMessage> {
        let canonical = self.canonical_messages();

        if let Some(projector) = &self.model_projector {
            return projector(&canonical);
        }

        canonical
    }

    fn reserved_tokens(&self) -> f64 {
        *self
            .reserved_tokens
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The exact request-base weight for the next provider anchor. The overlay was already part
    /// of the sent request, so subtracting it here prevents the next anchored estimate from
    /// treating the same hidden block as new growth.
    fn request_anchor_chars(&self, request: &[HarnessMessage]) -> f64 {
        let overlay = *self
            .request_overlay_chars
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);

        (transcript_chars(request, &[]) as f64 - overlay).max(0.0)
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
        if self.model_history.is_some() {
            return Ok(self.canonical_messages());
        }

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
        // A model round's canonical vector is the run's live history, including its prompt. Keep
        // that vector current as well as writing the durable store; otherwise the next model round
        // would re-project the pre-compaction history and lose the writer's decision.
        if let Some(history) = &self.model_history {
            // Commit the durable write first. If it refuses, the run's canonical vector stays
            // untouched and a later handler cannot observe a write that was rolled back.
            if self.has_persistent_thread() {
                self.store
                    .replace_thread_transcript(&self.session_id, &self.thread_id, &patched)
                    .map_err(|error| ControlError::new(error.message))?;
            }

            *history
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = patched.clone();
        } else {
            self.store
                .replace_thread_transcript(&self.session_id, &self.thread_id, &patched)
                .map_err(|error| ControlError::new(error.message))?;
        }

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
        self.canonical_messages()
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
            return self.projected_canonical_messages();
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
        ) + self.reserved_tokens()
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

    fn thread_status(&self) -> Option<String> {
        self.store
            .lock()
            .session(&self.session_id)
            .and_then(|state| state.thread(&self.thread_id))
            .map(|thread| thread.status.clone())
    }

    fn reserve_request_tokens(&self, tokens: f64) -> Result<(), ControlError> {
        if !tokens.is_finite() || tokens < 0.0 {
            return Err(ControlError::new(format!(
                "turn.before reserveRequestTokens needs a finite, non-negative token count; received {tokens}."
            )));
        }

        *self
            .reserved_tokens
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) += tokens.ceil();

        Ok(())
    }

    fn mark_request_overlay_chars(&self, chars: f64) {
        if chars.is_finite() && chars >= 0.0 {
            *self
                .request_overlay_chars
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = chars;
        }
    }

    fn set_transcript(&self, messages: &[HarnessMessage]) -> Result<(), ControlError> {
        *self
            .request_override
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(messages.to_vec());
        // A later explicit transcript replaces the old overlay. The preload marks its own weight
        // immediately after this call; any later writer therefore starts with a clean base.
        *self
            .request_overlay_chars
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = 0.0;

        Ok(())
    }

    fn replace_history(&self, messages: &[HarnessMessage]) -> Result<(), ControlError> {
        if self.model_history.is_some() && !self.has_persistent_thread() {
            return Err(ControlError::new(
                "turn.before replaceHistory needs a persistent conversation; this run has none.",
            ));
        }

        self.commit_canonical_write(messages.to_vec())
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
// Actual executor model rounds
// ---------------------------------------------------------------------------

/// Adapts an executor [`ModelRound`] to the session bus and its store-backed controls. The returned
/// request is always a detached request value; only explicit canonical writers produce the optional
/// canonical history the executor carries into its next iteration.
struct StoreModelRoundHook {
    store: Arc<Store>,
    session_id: String,
}

impl StoreModelRoundHook {
    fn new(store: Arc<Store>, session_id: impl Into<String>) -> Self {
        Self {
            store,
            session_id: session_id.into(),
        }
    }
}

impl ModelRoundHook for StoreModelRoundHook {
    fn dispatch(
        &self,
        bus: Arc<HookBus>,
        round: ModelRound,
    ) -> futures_util::future::BoxFuture<'static, ModelRoundOutcome> {
        let store = Arc::clone(&self.store);
        let session_id = self.session_id.clone();

        Box::pin(async move {
            // A store bridge with no deliverable listeners is the same free path as an absent
            // bridge. Custom executors can still install their own bridge without registering a
            // listener and receive every actual model round.
            if !bus.has(crate::plugin::event::LifecycleEvent::TurnBefore) {
                return ModelRoundOutcome {
                    contribution: Contribution::nothing(),
                    request_transcript: round.projection,
                    canonical_transcript: None,
                };
            }

            // Read the roster at the actual model boundary; the payload and every later handler
            // observe the same live park state.
            let thread_status = if round.thread_id.is_empty() {
                None
            } else {
                store
                    .lock()
                    .session(&session_id)
                    .and_then(|state| state.thread(&round.thread_id))
                    .map(|thread| thread.status.clone())
            };

            let controls = Arc::new(StoreTurnControls::for_model_round(
                Arc::clone(&store),
                session_id.clone(),
                round.thread_id.clone(),
                round.canonical.clone(),
                round.projection.clone(),
                Arc::clone(&round.projector),
                round.anchor,
            ));
            let turn_controls: Arc<dyn TurnControls> = controls.clone();
            let payload = Payload::TurnBefore(TurnBeforePayload {
                turn_id: round.turn_id.clone(),
                thread_id: round.thread_id.clone(),
                agent: round.agent.clone(),
                iteration: round.iteration,
                actor_key: round.actor_key.clone(),
                branch_id: round.branch_id.clone(),
                thread_status,
                estimated_tokens: controls.current_estimated_tokens(),
            });

            let contribution = bus
                .emit_with(
                    crate::plugin::event::LifecycleEvent::TurnBefore,
                    payload,
                    turn_controls,
                )
                .await;

            // A decision-channel pause uses the same durable park door as an explicit control
            // write. The executor still sends the request after a pause, exactly as the old pump
            // boundary did; a stop is consumed by the executor before the provider call.
            if matches!(contribution.decision, Some(TurnDecision::Pause { .. }))
                && !round.thread_id.is_empty()
            {
                let _ = store.pause_thread(&session_id, &round.thread_id, "");
            }

            let request_transcript = contribution
                .transcript
                .clone()
                .or_else(|| controls.request_override())
                .unwrap_or_else(|| {
                    if controls.canonical_written() {
                        controls.projected_canonical_messages()
                    } else {
                        round.projection.clone()
                    }
                });
            // Pair the next provider anchor with the request base. A returned transcript wins over
            // the controls' overlay, so it cannot carry the preload marker; otherwise subtract only
            // the overlay this round actually wrote.
            let request_anchor_chars = if contribution.transcript.is_none() {
                controls.request_anchor_chars(&request_transcript)
            } else {
                transcript_chars(&request_transcript, &[]) as f64
            };
            bus.set_model_round_anchor_chars(
                &round.thread_id,
                &round.actor_key,
                round.iteration,
                request_anchor_chars,
            );

            let canonical_transcript = controls
                .canonical_written()
                .then(|| controls.canonical_messages());

            ModelRoundOutcome {
                contribution,
                request_transcript,
                canonical_transcript,
            }
        })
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
/// The policies are the three discovered context/lifecycle policies this build has ported:
/// `async-ping`, `context-compaction` and `context-trimmer`, followed by the deployment-host
/// `chat-preload` entry (the catalogue's scan order puts the trimmer third).
///
/// # Errors
///
/// The first resolution/setup failure from [`PluginHost::run`], mapped to the store's 500 shape.
pub fn install_session_plugins(
    store: Arc<Store>,
    session_id: &str,
) -> Result<SessionPluginHost, ApiError> {
    // `chat-preload` is session-scoped: its source id comes from this session's own settings
    // store, which is the exact store the session routes patch. The three pre-existing built-ins
    // keep their established process-global provider; changing that unrelated contract would
    // silently disable their existing global-patch behavior.
    let session_settings = session_settings_factory(Arc::clone(&store), session_id);
    let global_settings = store.plugin_settings_handle();
    let settings: SettingsProviderFactory = Arc::new(move |owner, declared| {
        if owner == CHAT_PRELOAD_PLUGIN_NAME {
            session_settings(owner, declared)
        } else {
            Arc::new(MapSettingsProvider::with_declared(
                Arc::clone(&global_settings),
                owner,
                declared,
            ))
        }
    });
    let runtime: Arc<dyn PluginRuntime> =
        Arc::new(StorePluginRuntime::new(Arc::clone(&store), session_id));
    let reporter: Arc<dyn DiagnosticReporter> = Arc::new(SinkReporter::new(
        SessionDiagnosticSink::new(Arc::clone(&store), session_id),
    ));

    // A fresh bus per session: subscriptions die with the session, so a test harness and a live
    // session never inherit each other's hooks.
    let bus = Arc::new(HookBus::new());
    let remote_callback = store.lock().host_config.remote_callback.clone();

    // A native manifest is an explicit plugin axis: its list is the whole set, in sender order,
    // and no discovered built-in is implicitly added. Without a manifest, retain the historical
    // installer and its discovered-built-in/default behavior exactly.
    let report = if let Some(catalogue) = store.config().plugin_catalogue.clone() {
        let mut plugins: Vec<Box<dyn Plugin>> =
            Vec::with_capacity(catalogue.len() + usize::from(remote_callback.is_some()));
        for metadata in catalogue.iter() {
            let plugin: Box<dyn Plugin> = match metadata.name {
                "async-ping" => Box::new(AsyncPingPlugin::new()),
                "context-compaction" => Box::new(ContextCompactionPlugin::new()),
                "context-trimmer" => Box::new(ContextTrimmerPlugin::new()),
                CHAT_PRELOAD_PLUGIN_NAME => Box::new(ChatPreloadPlugin::bound(Arc::new(
                    StoreChatPreloadRuntime::new(Arc::clone(&store), session_id),
                ))) as Box<dyn Plugin>,
                name => {
                    return Err(ApiError::internal(format!(
                        "Unknown native plugin \"{name}\" in the deployment catalogue."
                    )));
                }
            };
            plugins.push(plugin);
        }
        // The remote bridge is appended after every manifest policy, hence after compaction and
        // trimming whenever those policies are selected. It does not alter the manifest itself.
        if let Some(config) = remote_callback.clone() {
            plugins.push(Box::new(RemoteCallbackPlugin::new(config)));
        }

        // `ResolvedPlugin` carries the catalogue provenance alongside the sender's exact order.
        // The remote plugin is a host extension, never a chat-preload replacement.
        let resolved: Vec<ResolvedPlugin<'_>> = plugins
            .iter()
            .enumerate()
            .map(|(index, plugin)| ResolvedPlugin {
                plugin: plugin.as_ref() as &dyn Plugin,
                builtin: index < catalogue.len()
                    && catalogue[index].name != CHAT_PRELOAD_PLUGIN_NAME,
            })
            .collect();

        PluginHost::run_ordered_with_provider_factory(
            resolved,
            &bus,
            settings,
            reporter,
            Arc::clone(&runtime),
        )
    } else {
        let ping = AsyncPingPlugin::new();
        let compaction = ContextCompactionPlugin::new();
        let trimmer = ContextTrimmerPlugin::new();
        let preload = ChatPreloadPlugin::bound(Arc::new(StoreChatPreloadRuntime::new(
            Arc::clone(&store),
            session_id,
        )));
        let remote = remote_callback.map(RemoteCallbackPlugin::new);
        let mut host_plugins: Vec<&dyn Plugin> = Vec::new();
        // The remote Storyline bridge is deliberately not a chat deployment: do not install the
        // chat-preload host policy on this path. The no-remote default retains it unchanged.
        if remote.is_none() {
            host_plugins.push(&preload);
        }
        if let Some(remote) = remote.as_ref() {
            host_plugins.push(remote);
        }

        PluginHost::run_with_provider_factory(
            &[&ping, &compaction, &trimmer],
            // chat-preload keeps its historical host position; the remote Critic bridge follows
            // compaction and trimming without installing or modifying chat-preload itself.
            &host_plugins,
            &bus,
            settings,
            reporter,
            Arc::clone(&runtime),
        )
    }
    .map_err(|error: HostError| {
        ApiError::internal(format!(
            "The shipped plugin policies could not be installed: {error}"
        ))
    })?;

    // AgentExecutor opts into actual model-round dispatch; custom executors keep the pump's
    // first-request fallback. Installing the bridge here makes every later tool-loop iteration
    // use the same priorities, settings provider and diagnostic attribution.
    bus.set_model_round_hook(Arc::new(StoreModelRoundHook::new(
        Arc::clone(&store),
        session_id,
    )));

    Ok(SessionPluginHost {
        bus,
        report,
        runtime,
    })
}
