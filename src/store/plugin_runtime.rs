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
// caller: it builds one bus per session, resolves the two policies this build has
// ported (`async-ping` and `context-compaction`), and hands them the SAME
// plugin-settings handle the `/plugins` routes write through, so an operator's
// flip reaches the next dispatch. `Store::session_plugin_bus` caches the result
// per session, and the lane pump (`store/turns.rs` `pump_loop`) dispatches
// `turn.before` / `turn.after` / `run.*` / `thread.idle` through it, so a real
// submitted turn reaches `context-compaction` without a test driving the bus.
// `tests/context_compaction.rs` pins both the round-level cases and the
// submit-through-the-pump path.
// =============================================================================

use std::sync::{Arc, Mutex};

use crate::contract::HarnessMessage;
use crate::core_pruning::estimate_context_tokens;
use crate::error::ApiError;
use crate::plugin::async_ping::AsyncPingPlugin;
use crate::plugin::context::{
    ContextEntry, ControlError, EditPatch, EntryTarget, PluginRuntime, SendFuture, TurnControls,
};
use crate::plugin::context_compaction::ContextCompactionPlugin;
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
        // The background-tool board is owned by the run loop's scheduler, which this build has
        // not ported; an empty board is the honest answer and makes async-ping stop.
        Vec::new()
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

    fn thread_send(&self, thread_id: &str, _input: &str) -> SendFuture {
        // `api.threads.send` is the ASYNC send seam (async-ping's wake, compaction's continuation
        // nudge). The store's turn pump exists, but this adapter does not route a plugin send into
        // it yet; the refusal names the conversation rather than silently resolving. The lane slice
        // does not need this call (its nudge is part of the unported range finalize).
        let thread_id = thread_id.to_owned();
        let session_id = self.session_id.clone();

        Box::pin(async move {
            Err(ControlError::new(format!(
                "Session \"{session_id}\" has no plugin send adapter, so conversation \
                 \"{thread_id}\" cannot be sent to."
            )))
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
/// WHAT IS DELIBERATELY PARTIAL. The trait's inclusion/reasoning/edit/transcript methods belong to
/// the context-trimmer/editor flows, not to the lane slice this build ports; they answer a named
/// refusal instead of pretending to work. `set_transcript` IS implemented because it is a pure
/// request-only override (`HarnessTurnBeforeContext.setTranscript`), and it is the one request write
/// a future compaction pass needs.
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
        }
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
        estimate_context_tokens(&self.current_messages(), &self.instructions)
    }

    fn set_included(&self, _target: &EntryTarget, _included: bool) -> Result<(), ControlError> {
        Err(ControlError::new(
            "context inclusion writes are not ported into this build's production TurnControls \
             (issue 0017 ports only the display-lane summarize slice).",
        ))
    }

    fn set_reasoning_included(
        &self,
        _target: &EntryTarget,
        _included: bool,
    ) -> Result<(), ControlError> {
        Err(ControlError::new(
            "reasoning-inclusion writes are not ported into this build's production TurnControls \
             (issue 0017 ports only the display-lane summarize slice).",
        ))
    }

    fn edit(&self, _target: &EntryTarget, _patch: &EditPatch) -> Result<(), ControlError> {
        Err(ControlError::new(
            "transcript edits are not ported into this build's production TurnControls (issue \
             0017 ports only the display-lane summarize slice).",
        ))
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
/// The two policies are the two this build has ported: `async-ping` and `context-compaction`.
/// `context-trimmer` remains unported and is deliberately absent; installing an inert stub would
/// overstate the build (the same rule `plugin/mod.rs`'s header follows).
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

    let report = PluginHost::run(
        &[&ping, &compaction],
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
