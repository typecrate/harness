//! The turn pump: queue draining, run execution, the event recorder, and terminal settlement.
//!
//! TypeScript origin: `sessions.ts` - `pumpLane` (`:6655-6699`), `executeTurn`
//! (`:6961-7465`), the recorder `record` (`:7092-7201`), `isIdle`/`settle` (`:6702-6780`), the
//! submit path `enqueue` (`:5828-6017`), and `dispatch`/`executeCommandTurn` (`:6047-6337`).
//!
//! HOW THE TS PUMP MAPS ONTO TOKIO
//! -------------------------------
//! TS runs one async pump per lane on a single thread, so `lane.pumping` is a synchronous flag and
//! the "peek, never shift" rule (`:6593-6605`) keeps FIFO intact across a wait. The Rust port keeps
//! both properties literally: `pumping` is set INSIDE the store guard before `tokio::spawn`, so a
//! concurrent submit never starts a second worker for the same lane, and a turn leaves the queue
//! only when the pump actually starts it (or a cancel-all drops it).
//!
//! The guard discipline is the part a reader must not get wrong. The pump
//!   1. locks, claims the head, stamps `running`, persists the transition, builds the `TurnInput`,
//!      and releases;
//!   2. awaits `TurnExecutor::run` with NO guard held, so a provider that takes 60 seconds blocks
//!      nobody;
//!   3. locks again to settle, persist, publish, and release the slot.
//!
//! Every progress event re-enters the guard for one short recording step. Two conversations
//! therefore run concurrently, and a session-level operation (a read, a cancel, a tool call) never
//! waits on a provider.
//!
//! WHY THE STORE GUARD IS NEVER TAKEN AROUND A SEAM CALL
//! ----------------------------------------------------
//! The collaborators a turn needs (the agent catalogue, the deployment settings, the tool runtime, the
//! task host) are shared `Arc` members of the `Store`, not entries behind the mutex, so reading them
//! takes no lock at all and the lock order can only ever be store -> {registry, persistence}. The tool
//! runtime and the executor are called with the guard RELEASED (the executor) or from a caller that
//! never re-enters the store (declarations).
//!
//! CANCELLATION IS THE STORE'S WORD (`sessions.ts:7303-7308`)
//! ----------------------------------------------------------
//! `ActiveRun::cancel_requested` is set by `cancel_session`/`cancel_thread` BEFORE the token is
//! cancelled, and the terminal status is decided from THAT flag plus the token - never from the
//! executor's return value - because the provider rejects an abort with its own error, and a
//! sibling lane's cancel must never classify this turn.

use std::sync::Arc;

use futures_util::FutureExt;
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::contract::{
    self, HarnessEvent, HarnessMessage, HarnessToolCall, HarnessToolOutcome, SubmitTaskRequest,
    TaskReceipt,
};
use crate::core_pruning::estimate_context_tokens;
use crate::error::ApiError;
use crate::events::now_millis;
use crate::ids;
use crate::journal::HarnessJournal;
use crate::plugin::event::{
    LifecycleEvent, Payload, RunLifecycle, TurnAfterPayload, TurnBeforePayload, TurnDecision,
};
use crate::store::plugin_runtime::StoreTurnControls;
use std::panic::AssertUnwindSafe;

use crate::persistence::SessionTurn;
use crate::ports::TurnInput;
use crate::store::{
    self, ActiveRun, SessionState, SessionStore, StoreInner, TurnState, read,
    session::ACTION_RUN_ENDED_MESSAGE, session::CANCELLED_RUN_MESSAGE, session::receipt,
    session::require_session, session::require_session_mut, session::validate_input, turn_key,
};

// A session id can be reused after DELETE. The epoch is runtime-only: a pump, host, or release
// door captures it at admission and every later cleanup checks it before touching the static
// tables. Retiring the id on DELETE makes the next same-id session receive a fresh epoch, so a
// late pump from the old conversation cannot clear the new conversation's lanes or releases.
static SESSION_EPOCHS: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<String, u64>>,
> = std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::HashMap::new()));
static NEXT_SESSION_EPOCH: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

fn session_epoch(session_id: &str) -> u64 {
    let mut epochs = SESSION_EPOCHS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);

    if let Some(epoch) = epochs.get(session_id) {
        return *epoch;
    }

    let epoch = NEXT_SESSION_EPOCH.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    epochs.insert(session_id.to_owned(), epoch);
    epoch
}

pub(crate) fn current_session_epoch(session_id: &str) -> Option<u64> {
    SESSION_EPOCHS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(session_id)
        .copied()
}

pub(crate) fn retire_session_epoch(session_id: &str) -> Option<u64> {
    SESSION_EPOCHS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .remove(session_id)
}

/// `PRESET_MAX_ITERATIONS` (`harnesses/toolbox.ts`): the tool-loop budget every profiled harness
/// runs with — uncapped, because the count guard is an optional safeguard rather than policy.
pub const PRESET_MAX_ITERATIONS: u64 = u64::MAX;

/// `` `threadId` must be a non-empty string when present. `` (`sessions.ts:6345-6347`).
pub const THREAD_ID_SHAPE_MESSAGE: &str = "`threadId` must be a non-empty string when present.";

/// The message a Rust panic inside the executor becomes. `sessions.ts:6620-6632` is the same
/// last-resort guard: an unexpected internal throw must never park a queue with a stuck flag, and
/// the turn still goes terminal so the next queued task runs.
pub const EXECUTOR_PANIC_MESSAGE: &str =
    "The run failed inside the executor; its recorded events are intact.";

/// The `SessionTurn.extra` key a settled turn stores the provider's stop reason under, when the
/// executor reported one: the durable schema has no such field and the contract reads none, so the
/// value rides the record's flattened `extra` map rather than being dropped.
pub const STOP_REASON_KEY: &str = "stopReason";

/// What settlement needs about one claimed run — everything except the [`TurnInput`], which moves into
/// the executor and is gone for the rest of the loop.
pub(crate) struct RunKey {
    pub session_id: String,
    pub turn_id: String,
    pub lane_key: String,
    pub thread_id: Option<String>,
    /// The agent this run executes as. Read at claim time and carried beside the identity fields so
    /// the `turn.*` / `run.*` hook payloads name the same agent the instructions and events do.
    pub agent: String,
    pub token: CancellationToken,
    /// The session admission epoch and the two table registrations owned by this claim. They let a
    /// late settle remove only its own door/waiter, never a retry installed under the same turn id.
    pub epoch: u64,
    pub action_release: u64,
    pub delegation_waiter: Option<u64>,
    pub invocation_id: String,
}

/// Everything one claimed run needs to execute OUTSIDE the store guard.
pub(crate) struct RunPlan {
    pub key: RunKey,
    pub input: TurnInput,
}

/// Borrowed identity and prompt for the post-run lifecycle dispatchers. Keeping this context in one
/// value avoids threading the same run metadata through both event boundaries independently.
struct RunDispatch<'a> {
    session_id: &'a str,
    turn_id: &'a str,
    thread_id: Option<&'a str>,
    agent: &'a str,
    depth: u64,
    prompt: &'a str,
}

impl SessionStore {
    // -----------------------------------------------------------------------
    // The submit surface
    // -----------------------------------------------------------------------

    /// The queued submit path (`sessions.ts:5828-6017` `enqueue`).
    ///
    /// ORDER, and why it is load-bearing: attachments, then the empty bound, then references, then
    /// steering, then the turn itself. A malformed clip plus an empty prompt must answer the
    /// ATTACHMENT error. (The pending-task cap that used to sit between references and steering was
    /// removed by the unrestricted-admission wave: a session may queue any number of tasks, and
    /// sequencing plus the lane pump decide when each runs.)
    pub async fn submit_queued(
        &self,
        id: &str,
        request: SubmitTaskRequest,
    ) -> Result<TaskReceipt, ApiError> {
        let attachments = crate::attachments::validate_attachments(&request.attachments)?;
        let input = validate_input(&request.input, attachments.len())?;
        let wanted_thread = normalize_thread_id(request.thread_id.as_deref())?;

        let references = if request.references.is_empty() {
            None
        } else {
            Some(request.references.clone())
        };

        let mut inner = self.lock();
        let state = require_session_mut(&mut inner, id)?;
        // Admission and every later lifecycle write use one post-lock clock reading. A recorder that
        // acquired the guard first cannot leave this queued row or session header behind it.
        let now = now_millis();

        // The prospective index is the monotonic high-water, not the array length, so a deletion
        // never lets a new turn sort before a survivor (`sessions.ts:5844-5845`).
        let prospective_index = state.turn_seq;
        let bound = bind_references(state, prospective_index, references.as_deref())?;

        // A conversation the caller named must exist (`sessions.ts:6370-6374`): an honest "no such
        // conversation" beats silently opening a new one.
        if let Some(thread_id) = wanted_thread.as_deref() {
            // A soft-deleted row is retained for audit reads, not a new execution target. Refuse it
            // instead of silently recreating its lane and running a turn behind the deletion ledger.
            if state
                .threads
                .get(thread_id)
                .is_some_and(|thread| thread.inactive == Some(true))
            {
                return Err(store::threads::unknown_thread(thread_id));
            }

            if !state.threads.contains_key(thread_id)
                && !state.invalid_threads.contains_key(thread_id)
            {
                return Err(ApiError::not_found(format!(
                    "Unknown thread \"{thread_id}\"."
                )));
            }
        }

        // STEERING (`sessions.ts:6359-6504`): a submit addressed to a RUNNING conversation lands at
        // its next safe model boundary with no new turn recorded. Attachments are never steered (the
        // runtime's steer API is text-only), so such a submit falls through to a queued continuation
        // that keeps its bytes.
        if let Some(thread_id) = wanted_thread.as_deref()
            && attachments.is_empty()
            && self.thread_is_running(state, thread_id)
        {
            let steered = self.steer_into_thread(
                state,
                thread_id,
                &input,
                (!bound.is_empty()).then_some(bound.as_slice()),
                now,
                request.run_options.as_ref(),
            )?;

            if let Some(steered) = steered {
                // Steering is delivered to a LIVE run and is lost on restart by definition, so
                // the audit record is a BEST-EFFORT write: a failure must not claim the guidance
                // was rejected (`sessions.ts:6490-6494`).
                let _ = self.save(&inner);

                return Ok(steered);
            }
        }

        // Resolve the execution conversation: an explicit id is used as-is (a STOPPED thread is
        // revived by the explicit host action); an unfocused submit opens a NEW standalone host
        // thread (`sessions.ts:5905-5915`).
        let created_thread = if wanted_thread.is_some() {
            None
        } else {
            Some(self.open_host_thread(state)?)
        };

        let target_thread = wanted_thread.clone().or_else(|| created_thread.clone());

        // The conversation's display label, bound at CREATION (`sessions.ts:5917-5921`).
        let target_label = target_thread
            .as_deref()
            .map(|thread_id| self.ensure_thread_label(state, thread_id));

        let index = state.turn_seq;
        state.turn_seq += 1;

        let turn_id = ids::new_turn_id();
        let mut turn = build_queued_turn(
            &turn_id,
            index,
            &input,
            target_thread.as_deref(),
            target_label.as_deref(),
            &bound,
            &attachments,
            now,
        );
        crate::run_options::attach(&mut turn, request.run_options.as_ref());

        // A fresh turn starts an empty fold and is settled at `queued`, so the row a listener receives
        // before the run starts is the same row a reload rebuilds (`turn-projector.ts`'s settle step).
        // The seed is assembled HERE because the fold's non-event segments — the system block, the
        // prompt block, the steer blocks — and every block id's section prefix come from the
        // CONVERSATION, not from the event stream (`sessions.ts:4160-4240`).
        let seed = state.projector_seed(&turn);
        let mut turn_state = TurnState::seeded(self, turn, seed);
        turn_state.projector.settle("queued", now);

        state.turn_order.push(turn_id.clone());
        state.turns.insert(turn_id.clone(), turn_state);

        // EVERY thread-capable submit runs in its thread's own lane, so two plain submits are
        // concurrent instead of serialized through the legacy queue (`sessions.ts:5947-5953`).
        match target_thread.as_deref() {
            Some(thread_id) => Self::lane_of(state, thread_id).queue.push(turn_id.clone()),
            None => state.queue.push(turn_id.clone()),
        }

        state.record.updated_at = now;

        // Persist the accepted backlog BEFORE the 202 (`sessions.ts:5965-6000`): a queued prompt is
        // user work a restart must preserve, and a failed write rolls back the turn AND the
        // conversation this submit minted, so a retry cannot duplicate either and a label ordinal
        // the user never saw is never retired.
        let before = state.projected_record(self);

        if let Err(error) = self.save(&inner) {
            self.rollback_state(&mut inner, id, &before);

            return Err(error);
        }

        // The queue ordinal and the payloads are read BEFORE the pump can start the turn: the 202
        // must report `status: queued` and the position that includes this submit
        // (`sessions.ts:6002-6014`).
        let state = require_session_mut(&mut inner, id)?;
        let position = store::session::queue_position(state, &turn_id);

        let turn_row = state
            .turns
            .get(&turn_id)
            .map(TurnState::row)
            .unwrap_or(Value::Null);
        let session_patch =
            json!({ "session": store::read::session_state_patch_of(state, &self.hub) });

        // An unfocused submit mints a host conversation as part of this accepted write. Publish its
        // idle row BEFORE the queued turn, so the input can name a real roster entry as soon as the
        // turn frame arrives. Existing-thread submits do not emit a creation event.
        if created_thread.is_some()
            && let Some(thread_id) = target_thread.as_deref()
        {
            self.publish_thread_status(state, id, thread_id);
        }

        // Upsert first, so a listener that receives it can already count this turn as queued, then
        // start (or join) the pump.
        store::publish(
            &self.hub,
            "turn.upsert",
            &turn_resources(id, &turn_id),
            Some(id),
            target_thread.as_deref(),
            Some(&turn_id),
            json!({ "turn": turn_row }),
            Vec::new(),
        );

        store::publish(
            &self.hub,
            "session.updated",
            &[
                ("session".to_string(), Some(id.to_string())),
                ("queue".to_string(), Some(id.to_string())),
            ],
            Some(id),
            target_thread.as_deref(),
            Some(&turn_id),
            session_patch,
            Vec::new(),
        );

        let lane_key = target_thread.clone().unwrap_or_default();

        self.spawn_pump(&mut inner, id, &lane_key);

        let session_revision = self.hub.revision("session", Some(id));

        Ok(receipt(
            id,
            &turn_id,
            contract::SessionTurnStatus::Queued,
            target_thread.as_deref(),
            None,
            position,
            session_revision,
            now,
        ))
    }

    /// The FIRE-AND-FORGET start of W8b's `threadSend` dormant branch (`harness.ts:9187-9197`:
    /// `void runAgent(target.agent, content, ...).catch(() => undefined)`).
    ///
    /// This IS the submit path's machinery at its construction level: a queued turn whose prompt is
    /// the attributed content, addressed at the TARGET's own lane (single-flight holds — the lane's
    /// `pumping` flag is the one the pump takes, so a start never overlaps the target's own run),
    /// persisted before the frames publish, and the pump is started (or joined) under the SAME
    /// guard. The CALLER never awaits the turn: the receipt answers before the target's first
    /// model request exists, exactly like TS's `runAgent` fired-and-forgotten.
    ///
    /// Unlike [`Self::submit_queued`] there are no references, no attachments and no thread
    /// resolution to run (the target was resolved and gated by the caller), and a save refusal
    /// UNWINDS the turn instead of rolling a projected snapshot back — the three additions below
    /// (turn row, order entry, lane-queue entry) are this call's whole footprint.
    pub(crate) fn enqueue_thread_message_turn(
        &self,
        inner: &mut StoreInner,
        session_id: &str,
        thread_id: &str,
        prompt: &str,
        run_options: Option<contract::RunOptions>,
    ) -> Result<String, String> {
        let now = now_millis();

        // The turn construction + the durable write. The state borrow ends before `save` (the
        // submit path's own order, `sessions.ts:5965-6000`), and a refusal RE-BORROWS to unwind
        // the three additions and report — `save` reads the guard while no session borrow lives.
        let turn_id = {
            let state =
                require_session_mut(inner, session_id).map_err(|error| error.to_string())?;
            let label = self.ensure_thread_label(state, thread_id);

            let index = state.turn_seq;
            state.turn_seq += 1;

            let turn_id = ids::new_turn_id();
            let mut turn = build_queued_turn(
                &turn_id,
                index,
                prompt,
                Some(thread_id),
                Some(&label),
                &[],
                &[],
                now,
            );
            crate::run_options::attach(&mut turn, run_options.as_ref());

            // A fresh turn starts an empty fold and is settled at `queued` — the same pair the
            // submit path settles it with, so a listener that receives the frame reads one row.
            let seed = state.projector_seed(&turn);
            let mut turn_state = TurnState::seeded(self, turn, seed);
            turn_state.projector.settle("queued", now);

            state.turn_order.push(turn_id.clone());
            state.turns.insert(turn_id.clone(), turn_state);

            // EVERY thread-capable submit runs in its thread's own lane (`sessions.ts:5947-5953`),
            // so the started run claims through the target's OWN pump — the single-flight
            // invariant: the lane's `pumping` flag is the one the pump takes.
            Self::lane_of(state, thread_id).queue.push(turn_id.clone());

            state.record.updated_at = now;

            turn_id
        };

        // Persist the accepted backlog BEFORE the frames publish (`sessions.ts:5965-6000`): a
        // queued prompt is user work a restart must preserve. A refusal unwinds this call's whole
        // footprint — the turn row, the order entry and the lane-queue entry — so a retry cannot
        // duplicate any of them.
        if let Err(error) = self.save(inner) {
            if let Ok(state) = require_session_mut(inner, session_id) {
                state.turns.remove(&turn_id);
                state.turn_order.retain(|existing| existing != &turn_id);

                if let Some(lane) = state.lanes.get_mut(thread_id) {
                    lane.queue.retain(|existing| existing != &turn_id);
                }
            }

            return Err(error.to_string());
        }

        // The queued turn's row, read under the same guard the frames publish from (the receipt
        // carries no queue position — `threadSend`'s receipt is the delivery triple, not a
        // submission receipt).
        let state = require_session_mut(inner, session_id).map_err(|error| error.to_string())?;
        let turn_row = state
            .turns
            .get(&turn_id)
            .map(TurnState::row)
            .unwrap_or(Value::Null);
        let session_patch = json!({ "session": read::session_state_patch_of(state, &self.hub) });

        store::publish(
            &self.hub,
            "turn.upsert",
            &turn_resources(session_id, &turn_id),
            Some(session_id),
            Some(thread_id),
            Some(&turn_id),
            json!({ "turn": turn_row }),
            Vec::new(),
        );

        store::publish(
            &self.hub,
            "session.updated",
            &[
                ("session".to_string(), Some(session_id.to_string())),
                ("queue".to_string(), Some(session_id.to_string())),
            ],
            Some(session_id),
            Some(thread_id),
            Some(&turn_id),
            session_patch,
            Vec::new(),
        );

        self.spawn_pump(inner, session_id, thread_id);

        Ok(turn_id)
    }

    /// The command submit path (`sessions.ts:6047-6101` `dispatch` + `:6111-6337`
    /// `executeCommandTurn`).
    ///
    /// A command is an OPERATOR action, not a model turn: it bypasses the single-flight gate and the
    /// pending cap, it never enters a queue, and it is TERMINAL before the receipt is produced.
    pub async fn submit_command(
        &self,
        id: &str,
        request: &SubmitTaskRequest,
    ) -> Result<TaskReceipt, ApiError> {
        // Refuse what a command line cannot express, BEFORE any turn exists and before the input is
        // bounded (`sessions.ts:6073-6093`).
        if !request.attachments.is_empty() {
            return Err(ApiError::bad_request(
                store::session::COMMAND_ATTACHMENT_MESSAGE,
            ));
        }

        if !request.references.is_empty() {
            return Err(ApiError::bad_request(
                store::session::COMMAND_REFERENCE_MESSAGE,
            ));
        }

        let input = validate_input(&request.input, 0)?;

        // `threadId` is ACCEPTED and ignored on purpose: the command acts on the SESSION (its task
        // list, its tool registry), never on a conversation (`sessions.ts:6095-6099`).
        let turn_id = ids::new_turn_id();

        let (agent, model) = {
            let mut inner = self.lock();
            let state = require_session_mut(&mut inner, id)?;
            // The command's opening row and session header share the post-lock admission stamp.
            let now = now_millis();

            let index = state.turn_seq;
            state.turn_seq += 1;

            let agent = state.primary_agent();
            let model = state.model();

            // Born `running` (never queued - there is no pump in its life) and with NO thread, the
            // record shape the UI already renders for a thread-less turn (`:6119-6132`).
            let mut turn = SessionTurn {
                id: turn_id.clone(),
                index,
                prompt: input.clone(),
                thread_id: None,
                thread_label: None,
                // A thread-less turn has no conversation whose lane counter could be non-zero, so it
                // starts on lane 0 and the key is never written (`sessions.ts:8953`).
                lane: None,
                references: None,
                attachments: None,
                status: "running".to_string(),
                started_at: Some(now),
                updated_at: now,
                events: Vec::new(),
                event_times: Some(Vec::new()),
                usage: None,
                steers: None,
                steer_texts: None,
                extra: serde_json::Map::new(),
            };
            crate::run_options::attach(&mut turn, request.run_options.as_ref());

            let seed = state.projector_seed(&turn);
            let mut turn_state = TurnState::seeded(self, turn, seed);
            // The command turn is born `running` but its fold opens at `queued`, exactly as a queued
            // turn's does: the projector's settle step is what makes the row terminal, and only the
            // terminal write does that (`sessions.ts:6119-6132`).
            turn_state.projector.settle("queued", now);

            state.turn_order.push(turn_id.clone());
            state.turns.insert(turn_id.clone(), turn_state);

            state.record.updated_at = now;

            // DURABILITY BEFORE WORK (`sessions.ts:6137-6147`): nothing has executed yet, so a
            // failed write means the command simply did not happen.
            let before = state.projected_record(self);

            // The session borrow ENDS here: `save` serializes the whole store through the same guard, so
            // no session reference may be alive while it runs.

            if let Err(error) = self.save(&inner) {
                self.rollback_state(&mut inner, id, &before);

                return Err(error);
            }

            // Open the turn frame before ANY event, so a listener can always attribute what it
            // receives (`sessions.ts:6149-6151`).
            let opening = require_session(&inner, id)?
                .turns
                .get(&turn_id)
                .map(TurnState::row)
                .unwrap_or(Value::Null);

            store::publish(
                &self.hub,
                "turn.upsert",
                &turn_resources(id, &turn_id),
                Some(id),
                None,
                Some(&turn_id),
                json!({ "turn": opening }),
                Vec::new(),
            );

            (agent, model)
        };

        // THE command: no model request, no lane, no steering, no gate. An unknown name and a
        // built-in's refusal both become an error-SHAPED RESULT, never a 500 (`:6237-6243`).
        let (content, is_error) = {
            let mut inner = self.lock();
            let state = require_session_mut(&mut inner, id)?;

            let outcome = store::commands::dispatch(state, self, &input);

            (outcome.content, outcome.is_error)
        };

        // One synthesized call id pairs the tool_call with its result, which is how a renderer
        // resolves a call row: callId matching, never positional (`:6156-6158`).
        let call_id = ids::new_id();

        self.record_event(
            id,
            &turn_id,
            HarnessEvent::Start {
                agent: agent.clone(),
                model,
                thread: None,
            },
        );

        self.record_event(
            id,
            &turn_id,
            HarnessEvent::ToolCall {
                agent: agent.clone(),
                call: HarnessToolCall {
                    id: call_id.clone(),
                    name: store::commands::COMMAND_TOOL_NAME.to_string(),
                    // `HarnessToolCall.arguments` is a raw JSON STRING, so the command line rides
                    // INSIDE that JSON (`sessions.ts:6210-6214`).
                    arguments: json!({ "input": input }).to_string(),
                },
                thread: None,
            },
        );

        self.record_event(
            id,
            &turn_id,
            HarnessEvent::ToolResult {
                agent,
                name: store::commands::COMMAND_TOOL_NAME.to_string(),
                content,
                is_error,
                call_id: Some(call_id),
                // `outcome` is stated explicitly: a renderer would read an unnamed error call as
                // `failed` anyway, and naming it keeps the record self-describing (`:6256-6259`).
                outcome: Some(if is_error {
                    HarnessToolOutcome::Failed
                } else {
                    HarnessToolOutcome::Completed
                }),
                ui: Vec::new(),
                media: Vec::new(),
                duration_ms: None,
                // The command produced no pending snapshot: absence is not an explicit empty list.
                pending: None,
                thread: None,
            },
        );

        // Terminal status, with NO `usage`: no provider request happened, and an absent tally is the
        // honest "nothing was billed" (`:6262-6264`). Take the stamp after the guard so a recorder
        // that acquired the lock first cannot leave this terminal row with an older timestamp.
        let mut inner = self.lock();
        let at = now_millis();
        let state = require_session_mut(&mut inner, id)?;

        if let Some(turn) = state.turns.get_mut(&turn_id) {
            let status = if is_error { "error" } else { "done" };

            turn.record.status = status.to_string();
            turn.record.updated_at = at;
        }

        // `session.status` is NOT touched and neither is `last_error`: a command is not a run, so an
        // idle session stays idle while it executes and a failed `/task bogus` must not raise the
        // session-wide banner (`:6267-6271`).
        state.record.updated_at = at;

        // The TURN record must be durable before the answer (`:6283-6320`). A failed write still
        // publishes the terminal row - a listener's only view is the frames - and the status is
        // downgraded to `error`, because "done" would claim a transcript the disk refused.
        let write = self.save(&inner);
        let write_error = write.err();

        if write_error.is_some() {
            let state = require_session_mut(&mut inner, id)?;

            if let Some(turn) = state.turns.get_mut(&turn_id) {
                turn.record.status = "error".to_string();
                turn.record.updated_at = now_millis();
            }
        }

        // Settle ONCE at the final status (including the save-failure downgrade), then publish the
        // row and its terminal display ops in the same order as an ordinary recorded turn.
        let (status, row, terminal_ops) = {
            let state = require_session_mut(&mut inner, id)?;
            let status = match state
                .turns
                .get(&turn_id)
                .map(|turn| turn.record.status.clone())
                .as_deref()
            {
                Some("error") => contract::SessionTurnStatus::Error,
                _ => contract::SessionTurnStatus::Done,
            };
            let mut terminal_ops = Vec::new();

            if let Some(turn) = state.turns.get_mut(&turn_id) {
                let status = turn.record.status.clone();
                let at = turn.record.updated_at;

                terminal_ops = settle_recorded_turn(turn, &status, at);
            }

            let row = state
                .turns
                .get(&turn_id)
                .map(TurnState::row)
                .unwrap_or(Value::Null);

            (status, row, terminal_ops)
        };

        store::publish(
            &self.hub,
            "turn.upsert",
            &turn_resources(id, &turn_id),
            Some(id),
            None,
            Some(&turn_id),
            json!({ "turn": row }),
            Vec::new(),
        );

        if !terminal_ops.is_empty() {
            publish_display_ops(self, id, &turn_id, None, terminal_ops);
        }

        if let Some(error) = write_error {
            return Err(error);
        }

        let session_revision = self.hub.revision("session", Some(id));

        Ok(receipt(
            id,
            &turn_id,
            status,
            None,
            None,
            None,
            session_revision,
            at,
        ))
    }

    // -----------------------------------------------------------------------
    // Lanes and the pump
    // -----------------------------------------------------------------------

    /// The lane of one conversation, created on demand (`sessions.ts:2427-2440` `laneOf`).
    #[must_use]
    pub(crate) fn lane_of<'a>(state: &'a mut SessionState, thread_id: &str) -> &'a mut store::Lane {
        state
            .lanes
            .entry(thread_id.to_string())
            .or_insert_with(|| store::Lane {
                thread_id: thread_id.to_string(),
                active_turn: None,
                queue: Vec::new(),
                // A lane starts idle: the flag is taken by `spawn_pump` in the SAME guard region that
                // queues the work, so an inserted lane is never mid-pump.
                pumping: false,
                stop_requested: false,
                pump_generation: 0,
            })
    }

    /// Opens the standalone HOST conversation an unfocused submit runs in (`sessions.ts:5905-5915`).
    ///
    /// TS names it `thread-<n>` with the session's next ordinal, marks it `host`, and gives it no owner:
    /// an unfocused submit is a top-level request, so nothing is a parent of it. It runs AS the harness's
    /// entry agent, which is the only agent a host conversation may impersonate without a delegation.
    ///
    /// A session whose roster is full answers **429** with the runtime's remedy sentence, not a 409: this
    /// is the door the reference's `createSubmitThread` wraps in `threadError`, whose capacity arm is a
    /// `SessionError(429, ...)` (`sessions.ts:10318-10338`), and it is the one thread refusal the tasks
    /// route's declared 429 covers. See [`crate::store::threads::thread_cap_submit_error`].
    pub(crate) fn open_host_thread(&self, state: &mut SessionState) -> Result<String, ApiError> {
        // The bound counts LIVE rows only (`engine/harness.ts:8047-8050` filters `inactive !==
        // true`): a soft-deleted row holds no slot, which is exactly what `threadDelete` frees.
        let live = state
            .threads
            .values()
            .filter(|thread| thread.inactive != Some(true))
            .count();

        if live >= crate::store::threads::MAX_THREADS {
            return Err(crate::store::threads::thread_cap_submit_error(live));
        }

        let agent = state.primary_agent();

        Ok(state
            .create_thread(&agent, crate::contract::ThreadOrigin::Host, None, None)
            .id)
    }

    /// The display label of one conversation, minted on first use (`sessions.ts:5917-5921`).
    ///
    /// The label is bound at CREATION and never re-derived, because the ordinal is per-agent-code and a
    /// re-derivation would let two conversations print the same name after one is deleted. A conversation
    /// created by `create_thread` already carries one, so this is the fallback for a restored roster whose
    /// label map was written by an older build.
    pub(crate) fn ensure_thread_label(&self, state: &mut SessionState, thread_id: &str) -> String {
        if let Some(label) = state.thread_label_of(thread_id) {
            return label.to_owned();
        }

        let agent = state
            .thread(thread_id)
            .map(|thread| thread.agent.clone())
            .unwrap_or_else(|| state.primary_agent());
        let label = state.labels.next(&agent);

        state
            .thread_labels
            .insert(thread_id.to_owned(), label.clone());
        if let Some(thread) = state.thread_mut(thread_id) {
            thread.label = Some(label.clone());
        }

        label
    }

    /// Whether one conversation currently owns a live run (`sessions.ts:6376-6378`: the thread
    /// record's status OR the lane's active turn).
    #[must_use]
    pub(crate) fn thread_is_running(&self, state: &SessionState, thread_id: &str) -> bool {
        // The lane is the authority while a turn is claimed, including a PAUSED or STOPPED record:
        // the run still owns a live steering boundary until settlement clears it. The record's
        // `running` spelling covers the small claim window before the lane is installed. A paused
        // thread with no active lane is NOT running for host submit; its model-door mailbox behavior
        // is intentionally separate and unchanged.
        state
            .lanes
            .get(thread_id)
            .is_some_and(|lane| lane.active_turn.is_some())
            || state
                .threads
                .get(thread_id)
                .is_some_and(|thread| thread.status == "running")
    }

    /// Publishes the complete roster row after a thread creation or an effective running transition.
    /// The free `store::publish` owner bumps `threads` and this conversation's `thread` counter
    /// before fanning out, so a subscriber re-reading either resource sees the new revision.
    fn publish_thread_status(&self, state: &SessionState, session_id: &str, thread_id: &str) {
        let Some(row) = read::thread_row_of(state, thread_id) else {
            return;
        };
        let key = store::thread_key(session_id, thread_id);
        let resources = vec![
            ("threads".to_owned(), Some(session_id.to_owned())),
            ("thread".to_owned(), Some(key)),
        ];

        store::publish(
            &self.hub,
            "thread.upsert",
            &resources,
            Some(session_id),
            Some(thread_id),
            None,
            json!({ "thread": row }),
            Vec::new(),
        );
    }

    /// Starts (or joins) one lane's pump (`sessions.ts:6655-6657`). `lane_key` is the conversation
    /// id, or `""` for the legacy serialized backlog.
    pub(crate) fn spawn_pump(&self, inner: &mut StoreInner, session_id: &str, lane_key: &str) {
        let Some(state) = inner.sessions.get_mut(session_id) else {
            return;
        };

        // A closing store never starts new work (`sessions.ts:8638 shuttingDown`); the flag a running
        // pump is holding is cleared by `end_pump`, so a graceful stop drains and exits.
        if inner.shutting_down {
            return;
        }

        // Admit this pump to the session's current epoch before spawning. A same-id session created
        // after DELETE gets a new epoch, which keeps this old pump from clearing the new lane.
        let epoch = session_epoch(session_id);

        // The flag is set SYNCHRONOUSLY before the spawn, so a concurrent submit never starts a
        // second worker for this lane (`sessions.ts:6656-6657`).
        let (pumping, pump_generation) = if lane_key.is_empty() {
            (&mut state.legacy_pumping, 0)
        } else {
            let lane = Self::lane_of(state, lane_key);
            let generation = lane.pump_generation;
            (&mut lane.pumping, generation)
        };

        if *pumping {
            return;
        }

        // Capture the generation with the flag: a revival can replace a stale lane while this pump
        // is being spawned, and the old pump must not clear the new lane's flag on exit.
        *pumping = true;

        // `Store` is `Clone` through `Arc` members, which is the cheap "strong handle" a detached task
        // needs: the pump outlives the request that spawned it, and a dropped `Store` clone keeps the
        // shared state alive exactly like the original.
        let store = self.clone();
        let session_id = session_id.to_string();
        let lane_key = lane_key.to_string();

        // The handle is deliberately NOT retained: `shutting_down` plus each run's cancellation token are
        // the cooperative stop, and a pump always exits by itself once its lane is empty. Keeping the
        // `JoinHandle` would make the store own a task that owns the store.
        tokio::spawn(async move {
            Self::pump_loop(store, session_id, lane_key, epoch, pump_generation).await
        });
    }

    /// Compares message content and flags while ignoring the durable message id. A request-only
    /// projection may carry freshly minted ids while the store copy still has the old ones; the id
    /// is an address, not preload content, and must not decide whether an insertion was found.
    fn messages_equal(left: &[HarnessMessage], right: &[HarnessMessage]) -> bool {
        fn without_id(message: &HarnessMessage) -> HarnessMessage {
            let mut copy = message.clone();
            match &mut copy {
                HarnessMessage::System { message_id, .. }
                | HarnessMessage::User { message_id, .. }
                | HarnessMessage::Assistant { message_id, .. }
                | HarnessMessage::Tool { message_id, .. } => *message_id = None,
            }
            copy
        }

        left.len() == right.len()
            && left
                .iter()
                .zip(right)
                .all(|(left, right)| without_id(left) == without_id(right))
    }

    /// Finds a contiguous request-only insertion between the canonical prefix and suffix.
    /// `chat-preload` inserts after the leading system rows, so the canonical suffix is an exact
    /// anchor; no message text or attachment is guessed from the provider projection.
    fn request_only_insertion(
        canonical: &[HarnessMessage],
        request: &[HarnessMessage],
    ) -> Option<(usize, Vec<HarnessMessage>)> {
        let index = canonical
            .iter()
            .take_while(|message| matches!(message, HarnessMessage::System { .. }))
            .count();
        let suffix_len = canonical.len().checked_sub(index)?;

        if request.len() < canonical.len()
            || !Self::messages_equal(request.get(..index)?, canonical.get(..index)?)
        {
            return None;
        }

        let split = request.len().checked_sub(suffix_len)?;
        if split < index || !Self::messages_equal(request.get(split..)?, canonical.get(index..)?) {
            return None;
        }

        let block = request.get(index..split)?.to_vec();
        (!block.is_empty()).then_some((index, block))
    }

    /// Removes only the request-only insertion from an executor's returned transcript. The
    /// canonical prefix and suffix must still be present, so an executor that replaced the whole
    /// request is never mistaken for a preload-shaped result.
    fn strip_request_only_insertion(
        messages: &mut Vec<HarnessMessage>,
        canonical: &[HarnessMessage],
        index: usize,
        block: &[HarnessMessage],
    ) -> bool {
        if index > canonical.len() {
            return false;
        }
        let suffix_len = canonical.len() - index;
        let Some(suffix_start) = index.checked_add(block.len()) else {
            return false;
        };
        let Some(suffix_end) = suffix_start.checked_add(suffix_len) else {
            return false;
        };

        if messages.len() < suffix_end
            || !Self::messages_equal(&messages[..index], &canonical[..index])
            || !Self::messages_equal(&messages[index..suffix_start], block)
            || !Self::messages_equal(&messages[suffix_start..suffix_end], &canonical[index..])
        {
            return false;
        }

        messages.drain(index..suffix_start);
        true
    }

    /// Drains ONE lane, strictly FIFO, while sibling lanes keep running (`sessions.ts:6648-6699`
    /// `pumpLane`).
    ///
    /// THE PLUGIN BOUNDARIES ARE HERE, and this is issue 0017's production reachability. A claimed
    /// run dispatches `turn.before` BEFORE the executor is handed its input (the TS placement,
    /// `requestTurn` -> `emitTurnBefore`), so a summarize compaction can park, commit its
    /// instruction, and raise the display lane without any test driving the bus by hand. After the
    /// executor returns, the same pump emits `turn.after` for each new assistant message, the
    /// terminal `run.finished` / `run.failed`, lifts any plugin park, settles the turn, and finally
    /// emits `thread.idle` when the conversation really came to rest. Those four events are exactly
    /// the hooks `ContextCompactionPlugin` registers, which is what makes the keep/revert half of
    /// its lane machine reachable in production too.
    async fn pump_loop(
        store: SessionStore,
        session_id: String,
        lane_key: String,
        epoch: u64,
        pump_generation: u64,
    ) {
        loop {
            let Some(mut plan) =
                store.claim_next_turn(&session_id, &lane_key, epoch, pump_generation)
            else {
                break;
            };

            // `key` is what settlement needs; `input` moves into the executor and is gone after this
            // point, which is why the two are destructured apart BEFORE the await.
            let RunKey {
                session_id: run_session,
                turn_id: run_turn,
                lane_key: run_lane,
                thread_id: run_thread,
                agent: run_agent,
                token,
                epoch: run_epoch,
                action_release: run_action_release,
                delegation_waiter: run_delegation_waiter,
                invocation_id: run_invocation_id,
            } = plan.key;
            let executor = Arc::clone(&store.executor);

            // The session's plugin bus (W5b-i): the run loop's per-call `tool.before`/
            // `tool.after` and `async.pending`/`async.drained` sites read it. Set HERE, not
            // in `build_input`, because the bus installer takes the store lock and the
            // claim above held it. Every emit site is `has`-guarded, so `None` is silent.
            plan.input.plugin_bus = store.session_plugin_bus(&run_session);
            // Custom executors retain pump-level hooks and therefore do not enter AgentExecutor's
            // decorator. Wrap them here so remote declarations and HTTP execution are not bypassed.
            if !store.executor.supports_model_round_hooks() {
                plan.input.tool_runtime = crate::remote_callback::decorate_runtime(
                    plan.input.tool_runtime.clone(),
                    plan.input.remote_callback.clone(),
                    plan.input.run_options.clone(),
                );
            }
            // Lifecycle depth is one-based even for a root run; delegated/fork seeds carry the
            // actual nesting depth from their parent.
            let run_depth = plan
                .input
                .run_seed
                .as_ref()
                .map_or(1, |seed| u64::from(seed.depth) + 1);
            // Keep the admitted canonical history separate from the request projection. The
            // pump-level fallback can rewrite `input.transcript` with a request-only overlay;
            // a boundary stop must still preserve the canonical history and accepted prompt.
            let admitted_transcript = plan.input.transcript.clone();

            // THE PRODUCTION `turn.before` ROUND. It may rewrite `plan.input.transcript` (a
            // `replaceHistory` commit, a returned transcript, or `setTranscript`), and it may
            // return a run-level decision. The store lock is not held here: every control write
            // takes it for one short commit.
            // AgentExecutor owns the actual model loop and dispatches here once per iteration.
            // Custom executors retain the historical pump-level first-request boundary.
            let decision = if store.executor.supports_model_round_hooks() {
                Ok(None)
            } else {
                store
                    .dispatch_turn_before(
                        &run_session,
                        &run_turn,
                        run_thread.as_deref(),
                        &run_agent,
                        &mut plan.input,
                    )
                    .await
            };

            let prompt = plan.input.prompt.clone();
            // Canonical writes made by the fallback round are already durable. Keep the whole
            // canonical vector, not just its length: the custom-executor fallback returns a full
            // transcript and must have any request-only insertion removed before settlement.
            let canonical_transcript = run_thread
                .as_deref()
                .and_then(|thread_id| store.thread_messages(&run_session, thread_id))
                .map(crate::turn::backfill_message_ids)
                .unwrap_or_else(|| admitted_transcript.clone());
            let admitted_len = admitted_transcript.len();
            let request_only_insertion =
                Self::request_only_insertion(&canonical_transcript, &plan.input.transcript);
            // The length the executor's returned transcript starts from: everything after this
            // prefix was produced by THIS run, which is what `turn.after` must report.
            let mut request_len = plan.input.transcript.len();

            // A plugin `stop` decision ends the run before a provider byte is sent (`applyTurnDecision`
            // in `requestTurn`). Every other decision leaves the request path unchanged: `pause` was
            // applied to the thread inside the round, `replace` already rides the transcript channel.
            let mut outcome = match decision {
                Err(message) => {
                    // A fail-closed callback error is a non-cancelled API failure. Keep the accepted
                    // prompt and canonical writes without pretending the Critic intentionally stopped.
                    let mut failed_messages =
                        crate::turn::backfill_message_ids(canonical_transcript.clone());
                    let has_prompt = failed_messages.iter().skip(admitted_len).any(|message| {
                        matches!(message, HarnessMessage::User { content, attachments, .. }
                            if content == &plan.input.prompt
                                && attachments == &plan.input.attachments)
                    });
                    if plan.input.append_prompt && !has_prompt {
                        let prompt = crate::turn::assign_message_id(
                            HarnessMessage::User {
                                content: plan.input.prompt.clone(),
                                attachments: plan.input.attachments.clone(),
                                included: None,
                                message_id: None,
                            },
                            &failed_messages,
                        );
                        failed_messages.push(prompt);
                    }
                    request_len = failed_messages.len();
                    contract::TurnOutcome {
                        usage: None,
                        error: Some(message),
                        cancelled: false,
                        messages: failed_messages,
                        stop_reason: Some("api-error".to_owned()),
                        unused_steering: Vec::new(),
                    }
                }
                Ok(Some(TurnDecision::Stop { reason })) => {
                    // A boundary stop happens after admission but before the executor appends its
                    // prompt. Commit the canonical store history plus that accepted prompt, never
                    // the request-only projection (which may carry a preload or another writer).
                    let mut stopped_messages =
                        crate::turn::backfill_message_ids(canonical_transcript.clone());
                    // Only inspect the post-admission tail: an earlier turn may have the same text,
                    // and a canonical compaction instruction may follow the current prompt.
                    let has_prompt = stopped_messages.iter().skip(admitted_len).any(|message| {
                        matches!(message, HarnessMessage::User { content, attachments, .. }
                            if content == &plan.input.prompt
                                && attachments == &plan.input.attachments)
                    });

                    if plan.input.append_prompt && !has_prompt {
                        let prompt = crate::turn::assign_message_id(
                            HarnessMessage::User {
                                content: plan.input.prompt.clone(),
                                attachments: plan.input.attachments.clone(),
                                included: None,
                                message_id: None,
                            },
                            &stopped_messages,
                        );
                        stopped_messages.push(prompt);
                    }

                    // No assistant was produced by this boundary, so turn.after has an empty new
                    // range even when a canonical writer changed the history length.
                    request_len = stopped_messages.len();

                    contract::TurnOutcome {
                        usage: None,
                        error: Some(reason.unwrap_or_else(|| {
                            "A plugin stopped the run at the turn boundary.".to_owned()
                        })),
                        cancelled: true,
                        messages: stopped_messages,
                        stop_reason: None,
                        unused_steering: Vec::new(),
                    }
                }
                _ => {
                    // The run executes with NO guard held, and a panic becomes a failed turn rather
                    // than a wedged lane (`sessions.ts:6620-6632`, same last-resort guard).
                    let input = plan.input;

                    AssertUnwindSafe(async move { executor.run(input).await })
                        .catch_unwind()
                        .await
                        .unwrap_or_else(|_| contract::TurnOutcome {
                            usage: None,
                            error: Some(EXECUTOR_PANIC_MESSAGE.to_string()),
                            cancelled: token.is_cancelled(),
                            messages: Vec::new(),
                            stop_reason: None,
                            // A panic unwinds the executor with it, so nothing can be recovered: the
                            // drained guidance of a run that died inside the executor is reported as
                            // none rather than guessed at.
                            unused_steering: Vec::new(),
                        })
                }
            };

            // A custom executor returns the REQUEST transcript it was handed. Remove only the
            // contiguous request-only insertion, leaving the canonical history and the accepted
            // prompt untouched; AgentExecutor already returns canonical history and needs no strip.
            if let Some((index, block)) = request_only_insertion
                && Self::strip_request_only_insertion(
                    &mut outcome.messages,
                    &canonical_transcript,
                    index,
                    &block,
                )
            {
                request_len = request_len.saturating_sub(block.len());
            }

            // Share one borrowed run context across the post-run event boundaries so their payload
            // identity cannot drift while the argument list stays small.
            let dispatch = RunDispatch {
                session_id: &run_session,
                turn_id: &run_turn,
                thread_id: run_thread.as_deref(),
                agent: &run_agent,
                depth: run_depth,
                prompt: &prompt,
            };

            // `turn.after` BEFORE the terminal events: `ContextCompactionPlugin` flips its
            // `compacting` phase to `finishing` on the tool-free answer here, which is what makes
            // the terminal nets leave the lane raised.
            // AgentExecutor emits `turn.after` at each actual assistant commit. Custom executors
            // retain the pump-level post-return boundary; emitting both would duplicate the event.
            if !store.executor.supports_model_round_hooks() {
                store
                    .dispatch_turn_after(&dispatch, request_len, &mut outcome)
                    .await;
            }

            // Only one of the pair is emitted (`run.finished` for a run that answered,
            // `run.failed` for every other exit), so a handler never sees both.
            store.dispatch_run_terminal(&dispatch, &outcome).await;

            // The run loop owns the unpark of a plugin park (`context-compaction`'s `turn.after`
            // does this in TS, but the run-scoped surface is not on that payload here). Lifting it
            // BEFORE settlement is what lets the thread transition running -> idle, which is the
            // only transition `thread.idle` reports.
            if let Some(thread_id) = run_thread.as_deref() {
                store.resume_plugin_park(&run_session, thread_id);
            }

            let keep_draining = store.settle_turn(
                &run_session,
                &run_turn,
                &run_lane,
                run_thread.as_deref(),
                &token,
                outcome,
                run_epoch,
                run_action_release,
                run_delegation_waiter,
                &run_invocation_id,
            );

            // The conversation really came to rest: `thread.idle` is the compaction plugin's keep
            // point for a `finishing` pass (`keepLaneBump`, `thread.idle` at
            // `context-compaction.plugin.ts:2928`). A paused or stopped record refuses it, exactly as
            // the TS emit does.
            store
                .dispatch_thread_idle(&run_session, &run_turn, run_thread.as_deref())
                .await;

            if !keep_draining {
                break;
            }
        }

        store.end_pump(&session_id, &lane_key, epoch, pump_generation);
    }

    /// Emits one production `turn.before` round for a claimed run and applies what it decided.
    ///
    /// The round uses the session's cached [`crate::plugin::hooks::HookBus`] and a
    /// [`StoreTurnControls`] over the real store, so the handlers act exactly as they do in TS:
    /// `entries` reads the committed transcript, `pause` parks the roster, `replace_history`
    /// commits the instruction, and the runtime write moves the display lane. The caller's
    /// `input.transcript` is replaced with the request transcript the round settled on, which is
    /// what makes a committed compaction instruction reach the executor.
    ///
    /// A `Pause` decision parks the conversation (ownerless, the decision channel's park) but the
    /// turn still goes out, matching `applyTurnDecision`.
    async fn dispatch_turn_before(
        &self,
        session_id: &str,
        turn_id: &str,
        thread_id: Option<&str>,
        agent: &str,
        input: &mut TurnInput,
    ) -> Result<Option<TurnDecision>, String> {
        let Some(bus) = self.session_plugin_bus(session_id) else {
            return Ok(None);
        };

        if !bus.has(LifecycleEvent::TurnBefore) {
            return Ok(None);
        }

        // The prompt is not in the committed transcript yet (the executor appends it), so the
        // entry-time projection and estimate are built from transcript + prompt, exactly what TS's
        // `requestTurn` measures.
        let prompt = HarnessMessage::User {
            content: input.prompt.clone(),
            attachments: input.attachments.clone(),
            included: None,
            message_id: None,
        };
        let entry_estimate = {
            let mut messages = input.transcript.clone();

            messages.push(prompt.clone());

            estimate_context_tokens(&messages, std::slice::from_ref(&input.system_instruction))
        };

        let controls = Arc::new(StoreTurnControls::new(
            Arc::new(self.clone()),
            session_id,
            thread_id.unwrap_or_default(),
            input.system_instruction.clone(),
            prompt.clone(),
            input.transcript.clone(),
        ));
        let turn_controls: Arc<dyn crate::plugin::context::TurnControls> = controls.clone();
        let payload = Payload::TurnBefore(TurnBeforePayload {
            turn_id: turn_id.to_owned(),
            thread_id: thread_id.unwrap_or_default().to_owned(),
            agent: agent.to_owned(),
            // One boundary per claimed run: this build's executor owns its own model loop, so the
            // first request is the boundary a compaction pass can act on.
            iteration: 1,
            // TS spells a durable conversation's scheduler key `thread:<id>` and a threadless run's
            // as the agent name (`types:4339-4346`).
            actor_key: thread_id
                .map(|id| format!("thread:{id}"))
                .unwrap_or_else(|| agent.to_owned()),
            branch_id: input
                .agent
                .branch
                .as_ref()
                .map(|branch| branch.branch_id.clone()),
            thread_status: thread_id
                .and_then(|thread_id| self.thread_record(session_id, thread_id))
                .map(|record| record.status),
            estimated_tokens: entry_estimate,
        });

        let contribution = bus
            .emit_with(LifecycleEvent::TurnBefore, payload, turn_controls)
            .await;

        // PRECEDENCE (`requestOf`): a returned transcript wins over `setTranscript`, and a
        // `replaceHistory` commit is the canonical projection when neither named a request.
        let request = contribution
            .transcript
            .clone()
            .or_else(|| controls.request_override())
            .or_else(|| {
                controls.canonical_written().then(|| {
                    thread_id
                        .and_then(|thread_id| self.thread_messages(session_id, thread_id))
                        .unwrap_or_default()
                })
            });

        if let Some(request) = request {
            // THE PROMPT CONTRACT: `input.transcript` is the committed history and the executor
            // appends the prompt itself (`turn.rs`'s `run_turn` pushes it onto the history it was
            // handed). An override built from the round's PROJECTION - compaction's `setTranscript`
            // is exactly that (`currentMessages()` is transcript + prompt) - already carries the
            // prompt entry, so handing the override over whole would make the run append a SECOND
            // copy of the user's words. Drop the projection's own entry and let the executor place
            // it. The appended prompt is the LAST equal entry: a preload may legitimately contain
            // the same user text in its source history, and a first-match search would remove that
            // source row instead of the target prompt. An override with no prompt entry passes
            // through untouched.
            match request.iter().rposition(|message| message == &prompt) {
                Some(position) => {
                    let mut stripped = request;
                    stripped.remove(position);
                    input.transcript = stripped;
                }

                None => input.transcript = request,
            }
        }

        // The decision channel's `pause` parks the conversation through the same store status the
        // explicit payload control writes; the turn itself still goes out.
        if let Some(TurnDecision::Pause { .. }) = contribution.decision
            && let Some(thread_id) = thread_id
        {
            let _ = self.pause_thread(session_id, thread_id, "");
        }

        if let Some(message) = contribution.error {
            // Transport, timeout and invalid-response failures stay non-cancelled run errors. Only
            // an explicit Critic decision may take the native Stop path below.
            return Err(message);
        }

        Ok(contribution.decision)
    }

    /// Emits `turn.after` once per assistant message THIS run produced, in transcript order.
    ///
    /// TS emits it for every committed assistant message, including one that ends in tool calls;
    /// the compaction plugin itself filters on `isAnswerMessage`, so the pump stays policy-free.
    async fn dispatch_turn_after(
        &self,
        dispatch: &RunDispatch<'_>,
        request_len: usize,
        outcome: &mut contract::TurnOutcome,
    ) {
        let Some(bus) = self.session_plugin_bus(dispatch.session_id) else {
            return;
        };

        if !bus.has(LifecycleEvent::TurnAfter) {
            return;
        }

        let start = request_len.min(outcome.messages.len());
        let run = RunLifecycle {
            turn_id: dispatch.turn_id.to_owned(),
            thread_id: dispatch.thread_id.map(str::to_owned),
            agent: dispatch.agent.to_owned(),
            depth: dispatch.depth,
            input: dispatch.prompt.to_owned(),
        };

        for message in outcome.messages[start..].iter() {
            if !matches!(message, HarnessMessage::Assistant { .. }) {
                continue;
            }

            let contribution = bus
                .emit(
                    LifecycleEvent::TurnAfter,
                    Payload::TurnAfter(TurnAfterPayload {
                        run: run.clone(),
                        message: message.clone(),
                    }),
                )
                .await;
            if let Some(error) = contribution.error {
                // Keep the native stopped history/error outcome; never report a callback failure as
                // a successful verdict or silently drop the Critic's after-hook.
                outcome.error = Some(error);
                // A callback transport/policy failure is a run error, not an intentional Critic stop.
                outcome.cancelled = false;
                outcome.stop_reason = Some("api-error".to_owned());
                return;
            }
        }
    }

    /// Emits exactly one terminal run event: `run.finished` for a run that answered, otherwise
    /// `run.failed` (including a cancellation).
    async fn dispatch_run_terminal(
        &self,
        dispatch: &RunDispatch<'_>,
        outcome: &contract::TurnOutcome,
    ) {
        let Some(bus) = self.session_plugin_bus(dispatch.session_id) else {
            return;
        };

        let run = RunLifecycle {
            turn_id: dispatch.turn_id.to_owned(),
            thread_id: dispatch.thread_id.map(str::to_owned),
            agent: dispatch.agent.to_owned(),
            depth: dispatch.depth,
            input: dispatch.prompt.to_owned(),
        };

        if outcome.error.is_none() && !outcome.cancelled {
            let answer = outcome
                .messages
                .iter()
                .rev()
                .find_map(|message| match message {
                    HarnessMessage::Assistant { tool_calls, .. } if tool_calls.is_empty() => {
                        Some(message.clone())
                    }
                    _ => None,
                });

            if let Some(message) = answer
                && bus.has(LifecycleEvent::RunFinished)
            {
                bus.emit(
                    LifecycleEvent::RunFinished,
                    Payload::RunFinished { run, message },
                )
                .await;
            }

            return;
        }

        if bus.has(LifecycleEvent::RunFailed) {
            let error = outcome.error.clone().unwrap_or_else(|| {
                "The run was cancelled before it produced an answer.".to_owned()
            });

            bus.emit(LifecycleEvent::RunFailed, Payload::RunFailed { run, error })
                .await;
        }
    }

    /// Emits `thread.idle` only for a REAL transition to idle (`sessions.ts`'s finally arm): a
    /// paused or stopped row already reported its own transition and must not report idle too.
    async fn dispatch_thread_idle(&self, session_id: &str, turn_id: &str, thread_id: Option<&str>) {
        let Some(thread_id) = thread_id else {
            return;
        };
        let Some(record) = self.thread_record(session_id, thread_id) else {
            return;
        };

        if record.status != "idle" {
            return;
        }

        // Install the exact terminal carrier on the REAL idle transition, independently of whether
        // a policy subscribed to this event. Compaction's fire-and-forget send can therefore resolve
        // the settled turn that emitted idle instead of inferring a newer terminal row. A running or
        // queued row never installs a continuation carrier.
        let terminal = {
            let mut inner = self.lock();
            let terminal = inner
                .session(session_id)
                .and_then(|state| state.turn(turn_id))
                .is_some_and(|turn| {
                    matches!(turn.record.status.as_str(), "done" | "error" | "cancelled")
                });
            if terminal {
                inner.continuation_turns.insert(
                    (session_id.to_owned(), thread_id.to_owned()),
                    turn_id.to_owned(),
                );
            }
            terminal
        };
        if !terminal {
            return;
        }

        let Some(bus) = self.session_plugin_bus(session_id) else {
            return;
        };
        if bus.has(LifecycleEvent::ThreadIdle) {
            bus.emit(
                LifecycleEvent::ThreadIdle,
                Payload::Thread(Box::new(record)),
            )
            .await;
        }
    }

    /// Claims the next queued turn of one lane and prepares its run
    /// (`sessions.ts:6660-6681` + the setup half of `executeTurn`, `:7046-7078`).
    ///
    /// Returns `None` when the lane is empty, the session is gone, the session was disposed, or the
    /// store is closing - in every one of those cases the pump exits and the lane flag is cleared by
    /// [`SessionStore::end_pump`].
    fn claim_next_turn(
        &self,
        session_id: &str,
        lane_key: &str,
        epoch: u64,
        pump_generation: u64,
    ) -> Option<RunPlan> {
        let mut inner = self.lock();

        if inner.shutting_down || current_session_epoch(session_id) != Some(epoch) {
            return None;
        }

        // The CURRENT catalogue, cloned out of the guard BEFORE the session is borrowed mutably: the
        // instruction ladder reads the live global overlay, and `inner` cannot be borrowed twice.
        let catalogue = Arc::clone(&inner.host_agents);

        // Peek under an immutable guard first. The continuation carrier is a different StoreInner
        // field, so it can be invalidated only after a real queued turn has been found.
        let turn_id = {
            let state = inner.sessions.get(session_id)?;

            if state.disposed {
                return None;
            }

            // A revival replaces a stale between-turn lane with a new generation. The old pump
            // must not claim the replacement lane's requeued work or clear its single-flight flag.
            if !lane_key.is_empty()
                && state
                    .lanes
                    .get(lane_key)
                    .is_some_and(|lane| lane.pump_generation != pump_generation)
            {
                return None;
            }

            // A lane under a STOP request finishes its current turn and claims nothing else
            // (`sessions.ts:7530 stopRequested`): the backlog survives for the next explicit submit.
            if !lane_key.is_empty()
                && state
                    .lanes
                    .get(lane_key)
                    .is_some_and(|lane| lane.stop_requested)
            {
                return None;
            }

            // Peek, never shift, until the turn is actually started (`sessions.ts:6593-6605`): FIFO
            // survives a cancel, a steer, and a concurrent submit.
            if lane_key.is_empty() {
                state.queue.first().cloned()
            } else {
                state
                    .lanes
                    .get(lane_key)
                    .and_then(|lane| lane.queue.first().cloned())
            }?
        };

        // Only a REAL claim invalidates the previous idle continuation. An empty pump wake must
        // not erase the exact terminal carrier before a compaction continuation is submitted.
        if !lane_key.is_empty() {
            inner
                .continuation_turns
                .remove(&(session_id.to_owned(), lane_key.to_owned()));
        }

        let state = inner.sessions.get_mut(session_id)?;
        let thread_id = if lane_key.is_empty() {
            None
        } else {
            Some(lane_key.to_string())
        };
        let running_before = thread_id
            .as_deref()
            .is_some_and(|id| self.thread_is_running(state, id));
        let status_before = thread_id
            .as_deref()
            .and_then(|id| state.thread(id))
            .map(|thread| thread.status.clone());

        let started_at = now_millis();

        // The agent this turn runs as, decided BEFORE the turn is mutated: the conversation's own agent
        // when the submit named a conversation, else the harness's entry agent (`sessions.ts:7046-7060`).
        // It lands on the record's `extra`, because `SessionTurn` mirrors `protocol.ts` and has no column
        // for it, and every later reader (the recorder, the action host, the display row) resolves it the
        // same way through `TurnState::agent`.
        let agent = thread_id
            .as_deref()
            .and_then(|id| state.thread(id))
            .map(|thread| thread.agent.clone())
            .unwrap_or_else(|| state.primary_agent());
        let index = state.turns.get(&turn_id).map(|turn| turn.record.index)?;

        // DISPLAY LANE, read at the moment the turn is CLAIMED (`sessions.ts:8871-8874` reads
        // `contextLaneOf` HERE and `:8953` writes the field, only when it is non-zero). This is the
        // `startingLane` the projector pairs with every event stamp: a turn that starts on lane 1 — the
        // continuation after a compaction — paints its prompt and its answer on the SAME row
        // (`turn-projector.ts:1441 laneOfTurn`), and a turn that starts on lane 0 writes no key at all.
        let starting_lane =
            crate::persistence::LaneStamp::of(state.context_lane_of(thread_id.as_deref()));

        // THE RUN SEED (W7): taken OFF the turn state at the claim — the seed lives on the
        // runtime, never the durable record, and the run that claims it OWNS it from here.
        let run_seed;

        {
            let turn = state.turns.get_mut(&turn_id)?;

            // `status: running` + `startedAt` (`sessions.ts:7049-7053`): a queued turn has no startedAt,
            // and a crash after this write leaves an explicit interrupted turn rather than a prompt that
            // vanished.
            turn.record.status = "running".to_string();
            turn.record.lane = starting_lane;
            turn.record.started_at = Some(started_at);
            turn.record.updated_at = started_at;
            // The queued fold was settled at admission. Move that same fold to `running` before the
            // claim frame is read, otherwise the row remains `queued` until the first provider event.
            turn.projector.settle("running", started_at);
            turn.record
                .extra
                .insert(store::EXTRA_AGENT.to_owned(), Value::String(agent.clone()));

            run_seed = turn.run_seed.take();
        }

        // The claim happens HERE, not at peek time: the turn leaves the backlog only once it is actually
        // running, so a cancel or a crash never loses a queued task (`sessions.ts:6593-6605`).
        if let Some(lane) = state.lanes.get_mut(lane_key) {
            lane.queue.remove(0);
            lane.active_turn = Some(turn_id.clone());
            lane.stop_requested = false;
        } else {
            state.queue.remove(0);
        }

        // The conversation is running for as long as its lane owns a turn (`sessions.ts:6004`).
        if let Some(thread_id) = thread_id.as_deref() {
            state.set_thread_status(thread_id, contract::ThreadLifecycle::Running);
        }

        // THE LINKED SIGNAL (W7): a delegated child's run token is a CHILD of the host's child
        // token, so the `toolCancel` cascade and the timeout watcher reach the run through one
        // link (`harness.ts:7388`); a root run mints a fresh token, exactly as before W7.
        let token = run_seed
            .as_ref()
            .and_then(|seed| seed.link.clone())
            .map(|link| link.child_token())
            .unwrap_or_default();

        // Capture this claim's waiter registration before the input is built. The waiter belongs to
        // the delegated child, while the action door belongs to the claim itself; both identities
        // must travel with RunKey so a late cleanup cannot remove a replacement registration.
        let delegation_waiter = delegation_waiter_registration(session_id, epoch, &turn_id);
        let invocation_id = run_seed
            .as_ref()
            .map(|seed| seed.invocation_id.clone())
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());

        // The steering channel: one per conversation, owned by the run (`sessions.ts:6461-6495`). A
        // conversation that already has a channel (a run that was never settled) keeps the old one.
        let receiver = thread_id.as_deref().map(|thread_id| {
            let (sender, receiver) = mpsc::unbounded_channel();

            state.steer_tx.insert(thread_id.to_owned(), sender);

            receiver
        });

        // The run's own copy of the sender: `steer_into_thread` writes through `state.steer_tx`, and
        // dropping THIS end at settle is what makes a send into a finished run fail loudly.
        let steer_sender = thread_id
            .as_deref()
            .and_then(|id| state.steer_tx.get(id).cloned());

        // The conversation's accepted-but-undelivered guidance goes to the run that can use it
        // (`sessions.ts:6461-6495`, and `harness.ts:6831-6836`'s hand-back for a run that drained
        // steering and then failed). The mailbox is the durable half of that promise: a steer accepted
        // with no live channel, and the guidance a failed run restored, both wait here and must reach
        // the NEXT run in the order they were accepted - never overtaken by a fresh submit.
        if let Some(conversation) = thread_id.as_deref() {
            let pending = state.steer_mailbox.remove(conversation);

            if let Some(records) = pending {
                let count = u64::try_from(records.len()).unwrap_or(u64::MAX);

                if let Some(sender) = state.steer_tx.get(conversation).cloned() {
                    for record in records {
                        if sender.send(record.prompt.clone()).is_err() {
                            // The mailbox item was not released to the new run. Do not leave its
                            // option marker to be consumed by a later, unrelated identical steer.
                            crate::run_options::remove_steer_options(
                                session_id,
                                conversation,
                                &record.prompt,
                            );
                        }
                    }
                }

                state.steer_active = state.steer_active.saturating_sub(count);
            }
        }

        state.active.push(ActiveRun {
            turn_id: turn_id.clone(),
            index,
            thread_id: thread_id.clone().unwrap_or_default(),
            invocation_id: None,
            started_at,
            cancel: token.clone(),
            cancel_requested: false,
            steer_sender,
            // Filled in below, once the host exists: a tool call made OUTSIDE this run (the manual
            // session-tool route) reaches the same parked questions through it.
            action_sink: None,
            joiner: None,
        });

        // Aggregate status: any live run reports `running`, and a fresh run clears the error banner
        // only when nothing else is executing (`sessions.ts:7055-7066`).
        let others_active = state.active.len() > 1;

        state.record.status = "running".to_string();

        if !others_active {
            state.record.last_error = None;
        }

        state.record.updated_at = started_at;
        state.touch_idle(started_at, self.config.idle_ms);

        // The owner-question host of THIS run (`core/action.ts createSessionActionHost`). It holds the
        // store's lock handle rather than the `Store`, so registering a question cannot form an
        // ownership cycle.
        //
        // W5b-i — THE QUESTION-HOLD CHECK (actionRequest parity item; CLOSED by T28/W14a).
        // TS re-parks a run owning an UNSETTLED actionRequest at the loop head
        // (`waitForActionRequests`, `harness.ts:17389-17424`) so a soft wake (an async
        // sibling's completion, the heartbeat, a steer) cannot re-project its own open question
        // as a `{"status":"pending"}` placeholder. The store-side read the note asked for now
        // exists — `ActionHost::owns_unsettled_question` (this host implements it over the
        // ledger below: live questions whose recorded turn is the run's) — and `src/turn.rs`'s
        // loop head re-parks on it. The `actionRequest` call itself still declares sync, so the
        // batch gate keeps holding the common shape; the head hold is what closes the soft-wake
        // gap between the gate's release and the next request.
        let action_host = Arc::new(crate::store::actions::StoreActionHost::new_for_epoch(
            self.inner_arc(),
            self.hub_arc(),
            session_id,
            &turn_id,
            thread_id.as_deref(),
            &agent,
            epoch,
        ));

        if let Some(run) = state.active.iter_mut().find(|run| run.turn_id == turn_id) {
            run.action_sink = Some(Arc::clone(&action_host));
        }

        // The instruction ladder is resolved HERE, before the run starts, and its provenance is recorded
        // on the turn: a reload must show exactly what the model was told (`record.turnInstructionSources`,
        // `persistence.ts:778`). The layer order is `session > harness > global > catalogue`
        // (`read::instruction_for`).
        let (system_instruction, _instruction_source, _guidelines) =
            state.instruction_for(&agent, &catalogue);

        if let Some(turn) = state.turns.get_mut(&turn_id) {
            turn.instruction_sources = vec![json!({
                "agent": agent,
                "instructions": [system_instruction.clone()],
                "at": started_at,
            })];
        }

        // The event sink closes over a `Store` CLONE (not a reference): the executor calls it from the
        // spawned task, long after this call has returned, and each call takes the guard for one short
        // recording step (`record_event`).
        let emit = {
            let store = self.clone();
            let session_id = session_id.to_string();
            let turn_id = turn_id.clone();

            Arc::new(move |event: HarnessEvent| {
                store.record_event_for_epoch(&session_id, epoch, &turn_id, event);
            }) as Arc<dyn Fn(HarnessEvent) + Send + Sync>
        };

        let (input, action_release) = self.build_input(
            &inner,
            session_id,
            epoch,
            &turn_id,
            thread_id.as_deref(),
            index,
            &agent,
            &system_instruction,
            &token,
            receiver,
            emit,
            Some(Arc::clone(&action_host)),
            run_seed,
        )?;

        // Durability at the turn-start transition (`sessions.ts:7068-7078`): the running row exists
        // before any provider work, and a write failure fails the turn BEFORE it spends provider
        // time. The failure is surfaced as a terminal error through the same release path, so the
        // lane flag cannot get stuck.
        if let Err(error) = self.save(&inner) {
            let state = inner.sessions.get_mut(session_id)?;
            let mut terminal_ops = Vec::new();

            if let Some(turn) = state.turns.get_mut(&turn_id) {
                turn.record.status = "error".to_string();
                turn.record.updated_at = now_millis();
                terminal_ops = settle_recorded_turn(turn, "error", turn.record.updated_at);
            }

            state.record.last_error = Some(error.message.clone());
            state.active.retain(|run| run.turn_id != turn_id);
            state.record.status = "error".to_string();

            // The run never started, so its release door and delegated waiter are spent before it
            // existed. Both removals are fenced to THIS claim, not to a retry of the same turn id.
            remove_action_release_generation(session_id, epoch, &turn_id, action_release);
            notify_delegation_settled_generation(
                session_id,
                epoch,
                &turn_id,
                delegation_waiter,
                &invocation_id,
                None,
            );

            if let Some(lane) = state.lanes.get_mut(lane_key) {
                lane.active_turn = None;
            }

            // The claim never reached the executor. Do not leave a stale `running` roster status
            // behind after the lane slot has been released; a plugin park remains paused.
            if let Some(thread_id) = thread_id.as_deref()
                && state
                    .thread(thread_id)
                    .is_some_and(|thread| thread.status == "running")
            {
                state.set_thread_status(thread_id, contract::ThreadLifecycle::Idle);
            }

            // The row is read BEFORE the second write, because the write needs the guard on its own:
            // `save` serializes every session, and no session reference may be alive under it.
            let row = state
                .turns
                .get(&turn_id)
                .map(TurnState::row)
                .unwrap_or(Value::Null);

            let _ = self.save(&inner);
            let state = inner.sessions.get(session_id)?;

            if let Some(thread_id) = thread_id.as_deref() {
                let effective_changed = self.thread_is_running(state, thread_id) != running_before
                    || state.thread(thread_id).map(|thread| thread.status.clone()) != status_before;
                if effective_changed {
                    self.publish_thread_status(state, session_id, thread_id);
                }
            }

            store::publish(
                &self.hub,
                "turn.upsert",
                &turn_resources(session_id, &turn_id),
                Some(session_id),
                thread_id.as_deref(),
                Some(&turn_id),
                json!({ "turn": row }),
                Vec::new(),
            );

            if !terminal_ops.is_empty() {
                publish_display_ops(
                    self,
                    session_id,
                    &turn_id,
                    thread_id.as_deref(),
                    terminal_ops,
                );
            }

            return None;
        }

        // Open the turn frame before the run emits anything, so a listener never sees an event it
        // cannot attribute (`sessions.ts:7206-7221`).
        let state = inner.sessions.get(session_id)?;
        let row = state
            .turns
            .get(&turn_id)
            .map(TurnState::row)
            .unwrap_or(Value::Null);
        let patch = json!({ "session": store::read::session_state_patch_of(state, &self.hub) });

        // The claim is durable before this frame. Publish the running roster row before the turn
        // row so a UI never observes a running turn attached to an idle/missing conversation.
        if let Some(thread_id) = thread_id.as_deref() {
            let effective_changed = self.thread_is_running(state, thread_id) != running_before
                || state.thread(thread_id).map(|thread| thread.status.clone()) != status_before;
            if effective_changed {
                self.publish_thread_status(state, session_id, thread_id);
            }
        }

        store::publish(
            &self.hub,
            "turn.upsert",
            &turn_resources(session_id, &turn_id),
            Some(session_id),
            thread_id.as_deref(),
            Some(&turn_id),
            json!({ "turn": row }),
            Vec::new(),
        );

        store::publish(
            &self.hub,
            "session.updated",
            &[("session".to_string(), Some(session_id.to_string()))],
            Some(session_id),
            thread_id.as_deref(),
            Some(&turn_id),
            patch,
            Vec::new(),
        );

        Some(RunPlan {
            key: RunKey {
                session_id: session_id.to_string(),
                turn_id,
                lane_key: lane_key.to_string(),
                thread_id,
                agent,
                token,
                epoch,
                action_release,
                delegation_waiter,
                invocation_id,
            },
            input,
        })
    }

    /// Releases one lane's pump flag and announces the drain when the whole session settled
    /// (`sessions.ts:6688-6698` `pumpLane`'s `finally`).
    fn end_pump(&self, session_id: &str, lane_key: &str, epoch: u64, pump_generation: u64) {
        let mut inner = self.lock();

        // DELETE retires the epoch before the old pump's final cleanup. If a same-id session has
        // already been recreated, its epoch differs and this pump must not clear its lane or tables.
        if current_session_epoch(session_id) != Some(epoch) {
            cleanup_session_releases(session_id, Some(epoch));
            return;
        }

        let Some(state) = inner.sessions.get_mut(session_id) else {
            // Defense for a removal that did not go through the normal DELETE retire path: the
            // missing session still owes every waiter/door from this epoch a terminal release.
            cleanup_session_releases(session_id, Some(epoch));
            return;
        };

        // A replacement generation owns the lane now. The stale pump has no active turn (revival
        // only replaces a between-turn lane), so it must not clear the replacement's flag or drain
        // the replacement's waiters.
        if !lane_key.is_empty()
            && state
                .lanes
                .get(lane_key)
                .is_some_and(|lane| lane.pump_generation != pump_generation)
        {
            return;
        }

        if lane_key.is_empty() {
            state.legacy_pumping = false;
        } else if let Some(lane) = state.lanes.get_mut(lane_key) {
            lane.pumping = false;
        }

        // THE WAITER DRAIN (W7): the pump finished this lane WITHOUT settling every delegated
        // child's turn — a stop request, a dispose, a claim-time save failure — so the host reads
        // `None` ("the child never started") instead of hanging on a sender nobody owns.
        drain_turn_releases_for_lane(state, session_id, epoch, lane_key);

        if state.disposed {
            cleanup_session_releases(session_id, Some(epoch));
            return;
        }

        // The drain frame rides the SAME rule as TS's lane pump: publish only when NOTHING else is
        // live, so a sibling conversation that is still executing never receives a premature
        // "everything settled" (`sessions.ts:6691-6695`).
        if state.pending_count() > 0 || state.lane_active() || state.active_run_count() > 0 {
            return;
        }

        let patch = json!({ "session": store::read::session_state_patch_of(state, &self.hub) });

        store::publish(
            &self.hub,
            "session.updated",
            &[("session".to_string(), Some(session_id.to_string()))],
            Some(session_id),
            None,
            None,
            patch,
            Vec::new(),
        );
    }

    // -----------------------------------------------------------------------
    // Settlement
    // -----------------------------------------------------------------------

    /// Settles one finished run (`sessions.ts:7341-7465`: the status decision, the `finally` block,
    /// and the terminal publish/save).
    ///
    /// Takes the run's identity as plain parts rather than a `&RunPlan`, because the plan's `TurnInput`
    /// has already been consumed by the executor and the settlement still has to name the run.
    ///
    /// Returns whether the pump should keep draining this lane.
    #[allow(clippy::too_many_arguments)]
    fn settle_turn(
        &self,
        session_id: &str,
        turn_id: &str,
        lane_key: &str,
        thread_id: Option<&str>,
        token: &CancellationToken,
        outcome: contract::TurnOutcome,
        epoch: u64,
        action_release: u64,
        delegation_waiter: Option<u64>,
        invocation_id: &str,
    ) -> bool {
        let mut inner = self.lock();
        // Stamp only after the store guard is owned. A recorder that wins the lock in the old
        // pre-lock window has already stamped its event; the terminal row can therefore never be
        // older than the event it follows.
        let at = now_millis();

        // A same-id recreate has a different epoch. Settle only the old claim's registrations and
        // never write the old outcome into the fresh session, even if it reused this turn id.
        if current_session_epoch(session_id) != Some(epoch) {
            // The whole old admission is gone (or a same-id recreate owns the id now). Drain every
            // old waiter/door, not only this settling turn; the epoch fence protects the new one.
            cleanup_session_releases(session_id, Some(epoch));
            return false;
        }

        let Some(state) = inner.sessions.get_mut(session_id) else {
            // THE WAITER RELEASE (W7): the session is gone mid-run, so no removed turn can settle.
            // Drain the whole old epoch; end_pump may run later and finds an idempotent empty set.
            cleanup_session_releases(session_id, Some(epoch));
            return false;
        };

        if state.disposed {
            cleanup_session_releases(session_id, Some(epoch));
            return false;
        }

        let running_before = thread_id.is_some_and(|id| self.thread_is_running(state, id));
        let status_before = thread_id
            .and_then(|id| state.thread(id))
            .map(|thread| thread.status.clone());

        // A completed, non-empty error is authoritative even when the shared run token becomes
        // cancelled before this settlement. `TurnOutcome::cancelled == true` remains the deliberate
        // stop/TaskAborted channel (including stops that carry a reason), so only a non-cancelled
        // outcome with error text takes the completed-error precedence.
        let completed_error = !outcome.cancelled
            && outcome
                .error
                .as_ref()
                .is_some_and(|error| !error.is_empty());
        let cancelled = !completed_error
            && (outcome.cancelled
                || token.is_cancelled()
                || state
                    .active_run_of(turn_id)
                    .is_some_and(|run| run.cancel_requested));

        // A run that settled as an abort is terminal as `cancelled` even if the transport returned
        // instead of throwing (`sessions.ts:7341-7348`).
        let status = if cancelled {
            "cancelled"
        } else if outcome.error.is_some() {
            "error"
        } else {
            "done"
        };

        let failure = if cancelled {
            CANCELLED_RUN_MESSAGE.to_string()
        } else {
            outcome.error.clone().unwrap_or_default()
        };

        let Some(turn) = state.turns.get_mut(turn_id) else {
            cleanup_run_releases(
                session_id,
                epoch,
                turn_id,
                action_release,
                delegation_waiter,
                invocation_id,
                None,
            );

            return false;
        };

        turn.record.status = status.to_string();
        turn.record.updated_at = at;

        if let Some(usage) = outcome.usage.clone() {
            // The executor's tally is authoritative when the run reported one without `usage` events
            // (a provider that answers once); the event-folded tally wins when BOTH exist, because
            // the events are the durable record (`sessions.ts:7139-7144`).
            turn.record.usage = match turn.record.usage.take() {
                Some(folded) => Some(folded),
                None => Some(usage),
            };
        }

        if let Some(reason) = outcome.stop_reason.clone() {
            turn.record
                .extra
                .insert(store::EXTRA_STOP_REASON.to_owned(), Value::String(reason));
        }

        // The invocation identity is NOT part of `TurnOutcome`: the run reports it in its `start` event,
        // which the recorder stamps onto the turn record (`record_event`) and into
        // `record.invocationThreads`. Nothing to fold here.

        // The transcript is the RUNTIME's object in TS (`harness.sendThreadInput` appends into the
        // agent history the snapshot commits). The Rust executor returns the full updated
        // transcript, so the store REPLACES the conversation's messages - appending would double the
        // prompt. An empty vector means "the executor changed nothing", which is how a failed or
        // cancelled run keeps the transcript it had.
        let transcript_changed = !outcome.messages.is_empty();

        // The fold closes HERE, at the terminal status, before the session is touched again: `turn` is a
        // mutable borrow of `state.turns`, and the transcript write below needs `state.threads`.
        // The op-returning concrete fold is retained for the dedicated terminal publication below;
        // scripted projectors fall back to their legacy unit-returning settlement seam.
        let terminal_ops = settle_recorded_turn(turn, status, at);

        if transcript_changed
            && let Some(conversation) = thread_id
            && let Some(thread) = state.thread_mut(conversation)
        {
            thread.messages = outcome.messages.clone();

            // The transcript counter moves with EVERY replacement, a run's own included. The thread row
            // carries the durable mirror (`set_transcript` bumps it for a route write, and the checkpoint
            // persists it), while the hub counter is what every read quotes; TypeScript has one figure for
            // the document read, the `if_revision` guard and the receipt (`api.ts:4361`, `:4390`, `:4765`),
            // so a run that left the mirror behind would make the next block write guard against a revision
            // nobody ever read.
            thread.transcript_revision = Some(thread.transcript_revision.unwrap_or(0) + 1);
        }

        // Release the slot exactly once, in this run's settle (`sessions.ts:7357-7375`).
        state.active.retain(|run| run.turn_id != turn_id);

        // The run's release door goes with it: a settled run has just expired its own
        // questions (N4 below), so the door is spent. The registration fence protects a retry.
        remove_action_release_generation(session_id, epoch, turn_id, action_release);

        if let Some(lane) = state.lanes.get_mut(lane_key)
            && lane.active_turn.as_deref() == Some(turn_id)
        {
            lane.active_turn = None;
            lane.stop_requested = false;
        }

        if let Some(conversation) = thread_id {
            // The channel dies with the run: a steer accepted after this point waits in the mailbox
            // for the NEXT turn (`sessions.ts:6461-6495`).
            state.steer_tx.remove(conversation);

            // The invocation id is read OUT of the mutable borrow and applied after it, because the
            // record map below is a second borrow of the same session.
            let mut invocation_id = None;

            if let Some(thread) = state.thread_mut(conversation) {
                if thread.status == "running" {
                    thread.status =
                        store::lifecycle_str(contract::ThreadLifecycle::Idle).to_owned();
                }

                invocation_id = thread.invocation_id.clone();
            }

            // The invocation identity the roster joins on (`sessions.ts:7333-7339`): the thread keeps the
            // id its root run reported, and the record maps it back to THIS turn.
            if let Some(invocation_id) = invocation_id {
                let mut map = state.record.invocation_threads.clone().unwrap_or_default();
                map.insert(invocation_id, turn_id.to_owned());
                state.record.invocation_threads = Some(map);
            }
        }

        // N4: an unanswered question cannot outlive its run (`sessions.ts:7377-7382`), scoped to THIS
        // conversation so a sibling lane's question stays answerable.
        let closed_actions = state.expire_actions(ACTION_RUN_ENDED_MESSAGE, thread_id);

        // R5 preservation (`harness.ts:6826-6837`): steering this run drained but never showed the
        // model is rolled back WITH the transcript, so it goes back to the conversation instead of
        // vanishing. Two arms of that rule are load-bearing:
        //   * a STOP discards it - `cancelled` here is the same fact as `run.aborted`, and a cancel-all
        //     or a thread stop has already said this conversation should not continue;
        //   * a thread whose record is `stopped` discards it, because `stopThread` cleared its queue.
        // Ordering note: this runs AFTER `expire_actions`, which subtracts the conversation's mailbox
        // from `steer_active` - re-queueing first would have the expiry eat the guidance just restored.
        if !outcome.unused_steering.is_empty()
            && !cancelled
            && let Some(conversation) = thread_id
        {
            let stopped = state.thread(conversation).is_some_and(|thread| {
                thread.status == store::lifecycle_str(contract::ThreadLifecycle::Stopped)
            });

            if !stopped {
                let requeued = u64::try_from(outcome.unused_steering.len()).unwrap_or(u64::MAX);

                for text in &outcome.unused_steering {
                    state
                        .steer_mailbox
                        .entry(conversation.to_owned())
                        .or_default()
                        .push(store::steer_record(
                            ids::new_id(),
                            at,
                            text.clone(),
                            None,
                            None,
                        ));
                }

                state.steer_active = state.steer_active.saturating_add(requeued);
            }
        }

        state.record.updated_at = at;
        state.touch_idle(at, self.config.idle_ms);

        // Aggregate session status: only the LAST live run decides idle/error, and a success clears a
        // sibling's banner (`sessions.ts:7390-7405`). Failure AND cancellation report an error with
        // `last_error`, while the turn itself still records `cancelled`.
        let others = state.lane_active() || state.active_run_count() > 0;

        if others {
            state.record.status = "running".to_string();
        } else if status == "done" {
            state.record.status = "idle".to_string();
            state.record.last_error = None;
        } else {
            state.record.status = "error".to_string();
            state.record.last_error = Some(failure.clone());
        }

        // A transcript the run replaced is a new DOCUMENT for that conversation: the hub counter a
        // transcript page reports has to move with it, or a client watching `transcript` never learns to
        // re-read (`api-events.ts:302-306` — the writer owns the bump).
        if transcript_changed && let Some(conversation) = thread_id {
            let _ = self.hub.bump(
                "transcript",
                Some(&store::thread_key(session_id, conversation)),
            );
        }

        // The terminal save is a CHECKPOINT, not a gate (`sessions.ts:7428-7440`
        // `persistBestEffort`): the run has already settled, and a disk failure must not rewrite the
        // outcome the provider produced. The failure is recorded and the frames still go out.
        if let Err(error) = self.save(&inner) {
            inner.journal_problems.push(format!(
                "session \"{session_id}\" could not be persisted: {}",
                error.message
            ));
        }

        let Some(state) = inner.sessions.get(session_id) else {
            // The session was removed while this run was in flight: release every old-epoch table
            // entry before returning, without announcing a row that no longer exists.
            cleanup_session_releases(session_id, Some(epoch));
            return false;
        };

        let row = state
            .turns
            .get(turn_id)
            .map(TurnState::row)
            .unwrap_or(Value::Null);

        // Settlement releases the lane before this frame. Publish the resulting idle/paused/stopped
        // row whenever the effective running state or the durable status changed, so paused lanes
        // and stop/cancel transitions cannot leave the UI stuck on the previous steering verdict.
        if let Some(thread_id) = thread_id {
            let effective_changed = self.thread_is_running(state, thread_id) != running_before
                || state.thread(thread_id).map(|thread| thread.status.clone()) != status_before;
            if effective_changed {
                self.publish_thread_status(state, session_id, thread_id);
            }
        }

        store::publish(
            &self.hub,
            "turn.upsert",
            &turn_resources(session_id, turn_id),
            Some(session_id),
            thread_id,
            Some(turn_id),
            json!({ "turn": row }),
            Vec::new(),
        );

        // The terminal row is published first; the display publication then moves the three fold
        // counters once and reports their new display revision. No cold replay is needed, and
        // previews never enter this ordinary recording path.
        publish_display_ops(self, session_id, turn_id, thread_id, terminal_ops);

        // `usage.updated` is announced once per DISTINCT figure set (`api.ts:1082-1092`): the store
        // may reach the terminal tally on more than one frame of one transition.
        let usage_patch = store::read::usage_patch_of(state, turn_id, &self.hub);

        if let Some(patch) = usage_patch {
            store::publish(
                &self.hub,
                "usage.updated",
                &[("usage".to_string(), Some(session_id.to_string()))],
                Some(session_id),
                thread_id,
                Some(turn_id),
                json!({ "usage_patch": patch, "turn_id": turn_id }),
                Vec::new(),
            );
        }

        let patch = json!({ "session": store::read::session_state_patch_of(state, &self.hub) });

        store::publish(
            &self.hub,
            "session.updated",
            &[("session".to_string(), Some(session_id.to_string()))],
            Some(session_id),
            thread_id,
            Some(turn_id),
            patch,
            Vec::new(),
        );

        // T16: the run ending settled every unanswered question of this conversation, so each one
        // announces `action.closed` with reason `ended` (`sessions.ts:2325-2335` publishes from the ONE
        // settlement point, and `api.ts:1126-1138` moves `actions` once per settlement).
        self.publish_actions_closed(
            session_id,
            &closed_actions,
            store::actions::action_closed_reason(ACTION_RUN_ENDED_MESSAGE),
        );

        // THE WAITER NOTIFY (W7): a delegated child's settlement reaches the delegating tool's
        // task through the turn-keyed waiter. Taken under this guard, sent after the table lock
        // releases — the send is unbounded and the receiver only reads facts already committed.
        notify_delegation_settled_generation(
            session_id,
            epoch,
            turn_id,
            delegation_waiter,
            invocation_id,
            Some(outcome),
        );

        // THE FORK BACKSTOP (W7b): a branch conversation settled while its branch record is
        // STILL `running` means `await_branch` never terminalised it — the fork task died
        // before its body's first poll (a `toolCancel` or an abandon landed between
        // `schedule` and the spawn, and the board's aborted-launch guard never invokes the
        // closure, `scheduler.rs:411-424`). TS cannot hit this shape — its body starts
        // EAGERLY inside `schedule` — and its abort cascade records the release as a
        // cancellation (`branchFailureStatus` on the LINKED signal, `harness.ts:14846-14866`),
        // so the backstop freezes the same shape: `cancelled`, the abort reason, the branch's
        // committed transcript kept. The fork call's RELEASE is the control fact: the branch's
        // own settlement (done or failed) never reaches a delivery, because the fork task is
        // dead. A fork task that is STILL PENDING owns the terminalisation — the timeout
        // verdict is the watcher's alone — so `board.find` answering pending is a skip.
        let fork_orphan = thread_id.is_some_and(|conversation| {
            state.branch_threads.contains(conversation)
                && state.branch_record_of(conversation).is_some_and(|record| {
                    record.status == crate::tools::thread_fork::BRANCH_STATUS_RUNNING
                        && record
                            .parent_scope
                            .as_deref()
                            .zip(record.call_id.as_deref())
                            .is_none_or(|(scope, call_id)| {
                                self.scheduler.board.find(scope, call_id).is_none()
                            })
                })
        });
        let disposed = state.disposed;

        if fork_orphan
            && let Some(conversation) = thread_id
            && let Some(fresh) = inner.sessions.get_mut(session_id)
        {
            let messages = fresh
                .thread(conversation)
                .map(|thread| thread.messages.clone());

            fresh.finish_branch_record(
                conversation,
                crate::tools::thread_fork::BRANCH_STATUS_CANCELLED,
                messages,
                None,
                Some(CANCELLED_RUN_MESSAGE.to_owned()),
            );
        }

        // A cancelled session (removed or disposed mid-run) stops the pump entirely; a cancelled TURN
        // keeps the lane draining, because the backlog was not dropped (`sessions.ts:7398-7411`).
        !disposed
    }

    // -----------------------------------------------------------------------
    // The recorder
    // -----------------------------------------------------------------------

    /// Records one event on one turn and fans it out (`sessions.ts:7092-7201` `record`).
    ///
    /// The order inside is TS's order, and every step of it is load-bearing:
    ///   1. capture the event's POSITION before the push - it is the address a display step carries;
    ///   2. append the event and its parallel timestamp: ONE `at` for the record, the journal line,
    ///      and the published frame, so a live view and a reload agree exactly;
    ///   3. journal it - best-effort by POLICY, since a full disk must not change a run's outcome,
    ///      and never silent, since the failure is retained and reported;
    ///   4. fold the usage tally HERE, so every client reads the SERVER's figure and the `done`
    ///      event's repeated usage cannot double the last step;
    ///   5. fold the display projector, the cache every compact read serves;
    ///   6. checkpoint the whole document on a bounded interval, never once per step;
    ///   7. publish.
    pub(crate) fn record_event(&self, session_id: &str, turn_id: &str, event: HarnessEvent) {
        self.record_event_inner(session_id, None, turn_id, event);
    }

    /// Records an event only while the emitting run still belongs to this session admission. The
    /// epoch check is INSIDE the store guard, so DELETE cannot slip between the check and the write
    /// and let an old run publish into a freshly recreated same-id session.
    fn record_event_for_epoch(
        &self,
        session_id: &str,
        epoch: u64,
        turn_id: &str,
        event: HarnessEvent,
    ) {
        self.record_event_inner(session_id, Some(epoch), turn_id, event);
    }

    fn record_event_inner(
        &self,
        session_id: &str,
        expected_epoch: Option<u64>,
        turn_id: &str,
        event: HarnessEvent,
    ) {
        let mut inner = self.lock();

        if expected_epoch.is_some_and(|epoch| current_session_epoch(session_id) != Some(epoch)) {
            return;
        }

        // The recorder writes to TWO halves of the store in one guard region — the turn row (in `sessions`)
        // and the replay log (in `journals`) — so the guard is destructured into its fields, which is the
        // only way Rust lets both be reached without aliasing the guard itself.
        let store::StoreInner {
            sessions,
            journals,
            journal_problems,
            ..
        } = &mut *inner;

        let Some(state) = sessions.get_mut(session_id) else {
            return;
        };

        if state.disposed {
            return;
        }

        let at = now_millis();

        // R4: the journal carries every step, so the whole document is rewritten on a BOUNDED interval
        // rather than once per step (`sessions.ts:7152-7156`).
        let checkpoint_due =
            at.saturating_sub(state.checkpoint_at) >= store::CHECKPOINT_INTERVAL_MS;

        // DISPLAY LANE, read LIVE per event (`sessions.ts:7925-7936`): the counter is read from the
        // CONVERSATION before every event rather than cached at turn start, so a mid-run compaction
        // takes effect on the very next event and one turn's bar can show both rows. Read here, outside
        // the `turns` borrow below, because the counter lives in the conversation roster.
        let lane = state
            .turns
            .get(turn_id)
            .and_then(|turn| turn.record.thread_id.as_deref())
            .and_then(|thread_id| state.context_lane_of(Some(thread_id)));

        let (index, ops, thread_id, usage) = {
            let Some(turn) = state.turns.get_mut(turn_id) else {
                return;
            };

            // 1. the event's POSITION before the push is the address a display step carries;
            // 2. ONE `at` for the record, the journal line and the published frame, so a live view and a
            //    reload agree exactly;
            // 5. the display fold, the cache every compact read serves.
            // All three happen inside `TurnState::record_event`, which is the ONLY place display ops are
            // minted — that is what makes "live == replay" true by construction.
            let index = u64::try_from(turn.record.events.len()).unwrap_or(u64::MAX);
            let ops = turn.record_event(&event, at, lane);

            // 4. the token tally, folded from the per-request `usage` event only (`:7139-7144`), so a
            //    client never recomputes it and a `done` event cannot double the last step.
            if let HarnessEvent::Usage { usage, .. } = &event {
                turn.record.usage = Some(add_usage(turn.record.usage.as_ref(), usage));
            }

            // F6: the invocation a `start` frame names rides the turn record, which is where
            // `SessionState::turn_invocations` reads it (`sessions.ts:7120-7131`).
            if let HarnessEvent::Start {
                thread: Some(invocation),
                ..
            } = &event
                && invocation.kind.is_none()
                && invocation.branch_id.is_none()
            {
                turn.record.extra.insert(
                    store::EXTRA_INVOCATION.to_owned(),
                    Value::String(invocation.id.clone()),
                );
            }

            (
                index,
                ops,
                turn.record.thread_id.clone(),
                turn.record.usage.clone(),
            )
        };

        // F6: remember which conversation each invocation ran in (`sessions.ts:7120-7131`) — the
        // session-level map the roster joins on. Only a root host run or a delegated child's `start`
        // names one; branch frames are transcript-ephemeral and deliberately skipped.
        if let HarnessEvent::Start {
            thread: Some(invocation),
            ..
        } = &event
            && invocation.kind.is_none()
            && invocation.branch_id.is_none()
        {
            note_invocation_thread(state, &invocation.id);
        }

        state.record.updated_at = at;

        if checkpoint_due {
            state.checkpoint_at = at;
        }

        // 3. journal append, best-effort BY POLICY (`sessions.ts:1121-1131`): a full disk must not change
        //    a run's outcome, and the refusal is retained and reported rather than swallowed.
        // The position the journal line carries is the TURN's, not the file's: `turn_id` + `index`
        // are the same address a display step id carries, and `at` is the timestamp step 2 already
        // stamped the record with (`sessions.ts:7930-7961`, `journal.ts:292-300`).
        if let Some(journal) = journal_of(
            journals,
            journal_problems,
            &self.config.sessions_dir(),
            session_id,
            self.is_memory(),
        ) && let Err(error) = journal.append(turn_id, index, at, &event, false)
        {
            journal_problems.push(error.message);
        }

        // 6. the bounded checkpoint. The guard is RE-READ afterwards (not reused) because `save` serializes
        //    the whole store, which needs the guard immutably.
        if checkpoint_due {
            let _ = self.save(&inner);
        }

        // 7. publish: `run.event` for the raw stream, `display.ops` for the compact board, with the three
        //    turn counters moved exactly once (`api.ts:1011-1067`).
        let row = json!({
            "index": index,
            "at": at,
            "event": event,
            "usage": usage,
        });

        publish_event_frames(
            self,
            session_id,
            turn_id,
            thread_id.as_deref(),
            row,
            ops,
            &mut inner,
        );
    }

    // -----------------------------------------------------------------------
    // Input construction
    // -----------------------------------------------------------------------

    /// Assembles the [`TurnInput`] one claimed run executes with (`ports::TurnInput`).
    ///
    /// Every field is read from the session UNDER the guard, because the store owns the instruction ladder,
    /// the transcript, the tool policy and the provider trio: an executor must never be able to run with a
    /// different prompt than the one this stage recorded on the turn (`knowledge.md`, "the record IS the
    /// session as the document sees it").
    #[allow(clippy::too_many_arguments)]
    fn build_input(
        &self,
        inner: &StoreInner,
        session_id: &str,
        epoch: u64,
        turn_id: &str,
        thread_id: Option<&str>,
        index: u64,
        agent: &str,
        system_instruction: &str,
        token: &CancellationToken,
        steering: Option<mpsc::UnboundedReceiver<String>>,
        emit: Arc<dyn Fn(HarnessEvent) + Send + Sync>,
        action_host: Option<Arc<crate::store::actions::StoreActionHost>>,
        run_seed: Option<crate::ports::RunSeed>,
    ) -> Option<(TurnInput, u64)> {
        let state = inner.find(session_id)?;
        let turn = state.turn(turn_id)?;

        // THE QUESTION-RELEASE DOOR (W5b-ii): the run's `toolCancel` intercept reaches
        // the store's question table through this door (the `TurnInput` seam carries no
        // store handle). See the section header for why the door is turn-scoped.
        let action_release = install_action_release(
            session_id,
            epoch,
            turn_id,
            Arc::new({
                let store = self.clone();
                let session_id = session_id.to_owned();
                let turn_id = turn_id.to_owned();
                move || {
                    if current_session_epoch(&session_id) != Some(epoch) {
                        return Vec::new();
                    }
                    store.release_turn_action_requests(&turn_id)
                }
            }),
        );

        let run_options = crate::run_options::from_turn(&turn.record);
        let remote_callback = inner.host_config.remote_callback.clone();
        // Project the immutable remote snapshot into the seeded declarations as well as the
        // runtime decorator. Custom executors that read `TurnInput::tools` directly therefore see
        // the same remote tools as AgentExecutor, without mutating the native CreatedTool registry.
        let tools = match run_options.as_ref() {
            Some(options) => {
                crate::remote_callback::project_declarations(self.declarations_for(state), options)
            }
            None => self.declarations_for(state),
        };
        Some((
            TurnInput {
                run_options,
                remote_callback,
                session_id: session_id.to_owned(),
                turn_id: turn_id.to_owned(),
                index,
                prompt: turn.record.prompt.clone(),
                // A submitted turn is `stream()`-shaped: the prompt IS the new user entry
                // (`TurnInput::append_prompt`'s doc names the TS rule).
                append_prompt: true,
                // `TurnInput::thread_id` is a plain String: a thread-less turn (a slash command) has no
                // conversation to address, and the empty string is the store's spelling of that.
                thread_id: thread_id.unwrap_or_default().to_owned(),
                // THE RESOLVED CALLER IDENTITY (W6): the turn's own agent (the thread's binding when
                // the submit named a conversation, else the entry agent — resolved by the caller
                // above) with the rank and model ladders `read` states, so the run and every tool
                // call it launches carry the identity the session actually runs it under.
                agent: crate::ports::AgentIdentity {
                    name: agent.to_owned(),
                    rank: read::session_agent_rank(
                        agent,
                        state.session_agents.get(agent),
                        &state.definition(),
                    ),
                    model: state.agent_model(agent),
                    // THE ANCESTRY (W7): a delegated child's chain comes from its seed; a root
                    // run carries none. The turn loop flows it onto every tool context, which is
                    // what the child's own `delegate` door reads for its cycle guard.
                    lineage: run_seed
                        .as_ref()
                        .map(|seed| seed.lineage.clone())
                        .unwrap_or_default(),
                    // THE BRANCH CLAIM (W7b): a `threadFork` branch's seed stamps the claim onto
                    // its identity, which is what the branch's own write doors read for the
                    // branch-write refusal (`harness.ts:7103-7110`). A root/delegated run: none.
                    branch: run_seed.as_ref().and_then(|seed| seed.branch.clone()),
                },
                system_instruction: system_instruction.to_owned(),
                // The conversation's committed transcript, verbatim — the projector owns the DISPLAY history;
                // the transcript is the model's input (`sessions.ts:7071-7076`).
                //
                // THE RESTORE BACKFILL (`core/snapshot.ts:300-332`, `core/message-id.ts:113-146`): a
                // document written before `messageId` existed restores with id-less entries, and this
                // claim is the first sight of it - the missing ids are minted against the transcript as
                // it stands, entries that carry one are copied verbatim, and the run's returned
                // transcript (which REPLACES the conversation at settle, `turns.rs:1699-1712`) makes
                // them durable. The only-false-is-stored rule is untouched: a backfilled entry gains
                // its id and nothing else.
                transcript: thread_id
                    .and_then(|thread_id| state.thread_messages(thread_id))
                    .map(crate::turn::backfill_message_ids)
                    .unwrap_or_default(),
                tools,
                // The trio is the session override merged over the deployment, and the MODEL is the agent's
                // own: `agentModels[agent]` wins over the frozen harness default, which wins over the session
                // model (`read::agent_model`, `api-reads.ts:740-752`), which is the figure the roster row
                // advertises, so a run never uses a model its own row denies.
                provider: {
                    let mut provider = self.provider_of(inner, state);
                    provider.model = state.agent_model(agent);

                    provider
                },
                attachments: turn.record.attachments.clone().unwrap_or_default(),
                signal: token.clone(),
                steering,
                cwd: self.cwd(),
                emit,
                tool_runtime: Arc::clone(&self.runtime),
                // `None` removes `actionRequest` from the run's tool set, which is exactly TS's condition
                // (`src/harness.ts`: presence registers the tool).
                action_host: action_host.map(|host| host as Arc<dyn crate::ports::ActionHost>),
                task_host: self
                    .task_host
                    .as_ref()
                    .map(|host| Arc::clone(host) as Arc<dyn crate::ports::TaskHost>),
                // The session's browser host (W4b), read lock-free: this run's tool calls reach
                // THIS session's registry-bound seam (the `screenshot` `browserId` arm and the
                // interaction rows answer from the calling session's registry), over the same
                // deployment-global capture pool the REST manual door uses.
                browser_host: self.browser_host_for(session_id),
                // The run's LIVE registry handle (`Store::tool_ledger`), not a snapshot taken here: it
                // re-reads THIS session under the store lock on every tool call and every provider
                // attempt, so a same-turn `toolRequest` or an operator create/switch reaches the next
                // call. A single call still reads one `snapshot()`/`policy()`, so a create landing
                // mid-call cannot rewrite the answer that call already gave.
                tool_ledger: Some(self.tool_ledger(state)),
                // The SESSION discovery port: `toolRequest` mutates the capped set through it, and the
                // launch gate reads the same conversation switch. A clone of the store is cheap and gives
                // the port its ordinary commit boundary; the port names this one session.
                tool_discovery: Some(self.session_discovery(state)),
                // THE LEDGER HANDLES (W6), wired exactly like the discovery port: the run registers
                // its root invocation at start and commits its terminal row at terminalization
                // through the write half, and its `agentManage`/`agentResult` calls answer through
                // the read half. One handle, both traits (`SessionAgentRuns`).
                agent_runs: Some(Arc::new(crate::store::session::SessionAgentRuns::new(
                    self, session_id,
                ))),
                agent_ledger: Some(Arc::new(crate::store::session::SessionAgentRuns::new(
                    self, session_id,
                ))),
                // I5/W7: the per-child turn bound LOWERS the harness-wide budget and never raises
                // it (`harness.ts:7383-7386`: `maxTurns` can only lower `maxIterations`); a root
                // run keeps the preset.
                max_iterations: run_seed
                    .as_ref()
                    .and_then(|seed| seed.max_turns)
                    .unwrap_or(PRESET_MAX_ITERATIONS),
                // The store's ONE background board (W5b-i), handed to the run like every other
                // collaborator. The run scopes it by its own turn id and delivers settlements
                // through its private channel; the board never touches the store.
                scheduler: Arc::clone(&self.scheduler),
                // Filled in by `pump_loop` AFTER the claim (the bus installer takes the store
                // lock, and `build_input` runs under the guard). A threadless run without a bus
                // is a bare-executor posture: every hook site is `has`-guarded and stays silent.
                plugin_bus: None,
                // THE NESTED-RUN HOST (W7): wired per run exactly like the ledger handles. The
                // run's `delegate` calls reach the child-run machinery through it.
                delegation: Some(Arc::new(SessionDelegationHost::new(self, session_id))),
                // THE RUN SEED (W7): moved off the turn state at claim; `None` for a root run.
                run_seed,
            },
            action_release,
        ))
    }

    // -----------------------------------------------------------------------
    // THE PREVIEW RUN (T27): the regenerate and sample routes run the engine
    // programmatically - a HISTORY-FREE sibling brain, `tools: []`, no turn
    // record - over the same executor the pump uses.
    // -----------------------------------------------------------------------

    /// Shapes one regenerate/sample request transcript through the session's LIVE preload policy.
    ///
    /// The supported `chat` preset uses the executable chat-preload shaper; every other preset uses
    /// the deployment's fail-clear shaper. Exactly one policy runs, after the preset read has
    /// released the store guard, so the provider and source resolver can re-enter the store without
    /// deadlocking. The returned transcript is request-only and is passed straight to
    /// [`Self::preview_turn_input`]; `plugin_bus: None` therefore cannot shape it a second time.
    #[must_use]
    pub fn shape_preview_transcript(
        store: &Arc<Self>,
        session_id: &str,
        transcript: &[HarnessMessage],
    ) -> crate::plugin::ChatPreloadPreviewResult {
        // Preserve the original entry-point signature for host callers. The route-specific helper
        // below takes the actual thread agent, which can differ from the session's entry agent.
        let agent = {
            let inner = store.lock();
            inner
                .session(session_id)
                .map(|state| state.primary_agent())
                .unwrap_or_default()
        };
        Self::shape_preview_transcript_for_agent(store, session_id, &agent, transcript)
    }

    /// Agent-aware preview shaping used by regenerate/sample routes. The explicit agent is needed
    /// because a thread can run a non-entry roster member; the compatibility wrapper above retains
    /// the original entry-agent signature for other hosts.
    #[must_use]
    pub(crate) fn shape_preview_transcript_for_agent(
        store: &Arc<Self>,
        session_id: &str,
        agent: &str,
        transcript: &[HarnessMessage],
    ) -> crate::plugin::ChatPreloadPreviewResult {
        use crate::plugin::{
            CHAT_PRELOAD_PLUGIN_NAME, shape_chat_preload_preview,
            shape_unsupported_chat_preload_preview,
        };
        use crate::store::plugin_runtime::{StoreChatPreloadRuntime, StoreSessionSettingsProvider};

        // Preset identity and the instruction ladder are snapshots only for choosing/shaping the
        // policy. The provider itself is live: every settings/source read below re-enters the store
        // after this guard has been dropped.
        let (chat, system_instruction, had_leading_system) = {
            let inner = store.lock();
            let state = inner.session(session_id);
            let chat = state.is_some_and(|state| state.record.preset.name == "chat");
            let system_instruction = state
                .map(|state| state.instruction_for(agent, &inner.host_agents).0)
                .unwrap_or_default();
            let had_leading_system = transcript
                .first()
                .is_some_and(|message| matches!(message, HarnessMessage::System { .. }));
            (chat, system_instruction, had_leading_system)
        };
        let provider = StoreSessionSettingsProvider::new(
            Arc::clone(store),
            session_id,
            CHAT_PRELOAD_PLUGIN_NAME,
            crate::plugins::settings_of(CHAT_PRELOAD_PLUGIN_NAME),
        );

        let mut result = if chat {
            let preload = StoreChatPreloadRuntime::new(Arc::clone(store), session_id);

            shape_chat_preload_preview(Some(&preload), &provider, transcript)
        } else {
            // Unsupported presets still fail clear when a source is configured; disabled or unset
            // settings return the original transcript unchanged.
            shape_unsupported_chat_preload_preview(Some(&provider), transcript)
        };

        // A preview starts without the ordinary turn's request-only system projection. If preload
        // inserted its source system message at byte zero, the executor would otherwise mistake
        // that source message for the already-present target instruction and omit the target one.
        // Restore the target instruction only in that injection case; disabled/unset previews keep
        // their identity transcript and the executor retains its normal system projection rule.
        if !had_leading_system
            && let crate::plugin::ChatPreloadPreviewResult::Transcript(messages) = &mut result
            && messages
                .first()
                .is_some_and(|message| matches!(message, HarnessMessage::System { .. }))
        {
            messages.insert(
                0,
                HarnessMessage::System {
                    content: system_instruction,
                    included: None,
                    message_id: None,
                },
            );
        }

        result
    }

    /// The [`TurnInput`] of one PREVIEW run: TS's `createThreadAgent(brain)` +
    /// `preview.turn({ transcript, tools: [], signal })` (`api.ts` `postThreadRegenerate` /
    /// `prepareSessionSample`) rendered as this crate's bare-executor posture.
    ///
    /// WHAT MAKES IT A PREVIEW RATHER THAN A TURN:
    ///   * `append_prompt: false` - the transcript IS the request context (`core/agent.ts:67-70`);
    ///   * `tools: Vec::new()` with no ledger handle - the declarations fall back to the empty list,
    ///     so no tool is offered and the loop never launches one (TS's `tools: []`);
    ///   * no ledger / discovery / delegation / action / task / browser handles - the bare-executor
    ///     posture, so every hook site stays silent and nothing registers on the session;
    ///   * a threadless identity (`thread_id: ""`) - TS's sibling commits its answer to its own
    ///     DETACHED history and creates no harness branch record, so the scheduler key is this
    ///     run's uuid, never the conversation's `thread:<id>`;
    ///   * the model is the agent's own ladder answer, overridden by the route's one-shot `model`
    ///     (`api.ts` "the override lives on the preview brain only").
    ///
    /// The instruction ladder is resolved HERE from the SAME read the claim uses
    /// (`state.instruction_for(&agent, &catalogue)`), because TS's sibling is born from the owner's
    /// configuration INCLUDING its instructions.
    #[must_use]
    #[allow(clippy::too_many_arguments)]
    pub fn preview_turn_input(
        &self,
        inner: &StoreInner,
        session_id: &str,
        agent: &str,
        transcript: Vec<HarnessMessage>,
        model_override: Option<&str>,
        emit: Arc<dyn Fn(HarnessEvent) + Send + Sync>,
        signal: CancellationToken,
    ) -> TurnInput {
        let state = inner
            .find(session_id)
            .expect("the preview builder runs under the caller's guard, which holds the session");

        // The identity the claim would resolve (W6's read), for the ledger-free run's own records.
        let identity = crate::ports::AgentIdentity {
            name: agent.to_owned(),
            rank: read::session_agent_rank(
                agent,
                state.session_agents.get(agent),
                &state.definition(),
            ),
            model: state.agent_model(agent),
            lineage: Vec::new(),
            branch: None,
        };

        let (system_instruction, _source, _guidelines) =
            state.instruction_for(agent, &inner.host_agents);

        let mut provider = self.provider_of(inner, state);

        if let Some(model) = model_override {
            provider.model = model.to_owned();
        }

        TurnInput {
            run_options: None,
            remote_callback: None,
            session_id: session_id.to_owned(),
            // The scope is ALWAYS the turn id (`turn.rs`'s scheduler identity); a uuid keeps two
            // concurrent previews on one conversation from sharing a scope.
            turn_id: ids::new_turn_id(),
            index: 0,
            prompt: String::new(),
            append_prompt: false,
            thread_id: String::new(),
            agent: identity,
            system_instruction,
            transcript,
            tools: Vec::new(),
            provider,
            attachments: Vec::new(),
            signal,
            steering: None,
            cwd: self.cwd(),
            emit,
            tool_runtime: Arc::clone(&self.runtime),
            action_host: None,
            task_host: None,
            browser_host: None,
            tool_ledger: None,
            tool_discovery: None,
            agent_runs: None,
            agent_ledger: None,
            max_iterations: PRESET_MAX_ITERATIONS,
            scheduler: Arc::clone(&self.scheduler),
            plugin_bus: None,
            delegation: None,
            run_seed: None,
        }
    }

    /// The regenerate route's ONE durable write (`sessions.ts` `replaceThreadTranscriptEntry`,
    /// `:13055-13180`): a single transcript entry replaced in place, behind the guards TS states,
    /// committed through the SAME whole-document machinery the PUT uses.
    ///
    /// THE GUARDS, in TS's order - all synchronous under the caller's guard, none of them awaits, so
    /// the window between "approved" and "installed" is empty:
    ///   1. the capability question (`transcriptSupported`), code `transcript-unsupported`;
    ///   2. the thread exists, `unknown-thread`;
    ///   3. the live-work gate (row `running` or a lane holding an active run), `thread-running`;
    ///   4. THE CAS against the figures captured BEFORE the generation: the HUB transcript counter
    ///      (TS's `expectedRevision`) and the RECORD's `transcriptRevision` - this port's carrier of
    ///      TS's in-memory GENERATION, which moves in the same synchronous block as the array
    ///      install exactly like the hub counter does (`store/transcript.rs`'s commit bumps),
    ///      `transcript-conflict`. TS's THIRD guard (the canonical digest) catches writes that
    ///      bypass the store; every writer here rides the store seam, so the two counters are the
    ///      whole channel - a stated divergence, not a hole;
    ///   5. the target's identity and shape re-checked on the LIVE array (an edit that moved no
    ///      counter this store owns cannot slip a non-assistant or tool-calling entry through),
    ///      `transcript-unsupported`.
    ///
    /// The install itself delegates to [`SessionStore::put_transcript`] with the replacement spliced
    /// in, which is TS's "reuses `updateThreadTranscript`": the second, idempotent validation pass,
    /// the record revision bump, the `transcript.updated` signal and its counter bumps. A FAILED
    /// durable commit rolls the array and the record revision back (the PUT route keeps its
    /// historical applied-despite-500 behaviour; the regenerate write does NOT - the route's error
    /// frame says nothing was written).
    ///
    /// Returns the new HUB transcript revision on success (the `done` frame's `revision`).
    #[allow(clippy::too_many_arguments)]
    pub fn replace_thread_transcript_entry(
        &self,
        inner: &mut StoreInner,
        session_id: &str,
        thread_id: &str,
        message_id: &str,
        replacement: &HarnessMessage,
        expected_hub_revision: u64,
        expected_record_revision: u64,
    ) -> Result<(u64, crate::store::CommitOutcome), EntryWriteRefusal> {
        let key = crate::store::thread_key(session_id, thread_id);

        // THE ROLLBACK PAIR, installed by the guard region: what a failed durable commit restores
        // (TS's `rollbackOnPersistFailure`). Every path through the guard region either refuses or
        // installs it exactly once, so the binding is never read unassigned.
        let rollback: (Vec<HarnessMessage>, Option<u64>);

        // THE GUARD REGION: one synchronous block under the caller's guard, borrowing `inner` only
        // here, so the shared write below can take `inner` again with no borrow left alive. It
        // answers the splice target (the live array's index) once every guard has passed.
        let index = {
            let state = inner.sessions.get_mut(session_id).ok_or_else(|| {
                EntryWriteRefusal::new(404, format!("Unknown session \"{session_id}\"."), None)
            })?;

            // GUARD 1 - the capability question, word for word the shared write's.
            let capabilities = crate::contract::service_capabilities();

            if !(capabilities.transcript_editing && capabilities.persistent_threads) {
                return Err(EntryWriteRefusal::new(
                    409,
                    "This session's harness does not support replacing a thread transcript."
                        .to_owned(),
                    Some("transcript-unsupported".to_owned()),
                ));
            }

            // GUARD 2 - the thread exists (an unreadable-only row was refused before the stream
            // opened).
            let Some(thread) = state.threads.get(thread_id).cloned() else {
                return Err(EntryWriteRefusal::new(
                    404,
                    format!("Unknown thread \"{thread_id}\"."),
                    Some("unknown-thread".to_owned()),
                ));
            };

            // GUARD 3 - the live-work gate, with the regenerate sentence (not the PUT's).
            if thread.status == "running"
                || state
                    .lanes
                    .get(thread_id)
                    .and_then(|lane| lane.active_turn.as_ref())
                    .is_some()
            {
                return Err(EntryWriteRefusal::new(
                    409,
                    format!(
                        "Thread \"{thread_id}\" is running; stop it before regenerating a message."
                    ),
                    Some("thread-running".to_owned()),
                ));
            }

            // GUARD 4 - the CAS, against ONE synchronous read of the live transcript (never the
            // snapshot the generation started from), exactly as TS re-reads before comparing.
            let current_hub = self.hub.revision("transcript", Some(&key));

            if current_hub != expected_hub_revision {
                return Err(EntryWriteRefusal::new(
                    409,
                    format!(
                        "This transcript is at revision {current_hub}; the regeneration expected \
                         {expected_hub_revision}. Re-read before regenerating."
                    ),
                    Some("transcript-conflict".to_owned()),
                ));
            }

            let current_record = thread.transcript_revision.unwrap_or(0);

            if current_record != expected_record_revision {
                return Err(EntryWriteRefusal::new(
                    409,
                    format!(
                        "This transcript changed during the regeneration (generation {current_record}, \
                         expected {expected_record_revision}). Re-read before regenerating."
                    ),
                    Some("transcript-conflict".to_owned()),
                ));
            }

            // GUARD 5 - the target's address and shape on the live array.
            let messages = thread.messages.clone();

            let index = messages
                .iter()
                .position(|entry| entry.message_id().is_some_and(|id| id == message_id))
                .ok_or_else(|| {
                    EntryWriteRefusal::new(
                        404,
                        format!("Unknown message \"{message_id}\" in session \"{session_id}\"."),
                        None,
                    )
                })?;

            match &messages[index] {
                HarnessMessage::Assistant { tool_calls, .. } if tool_calls.is_empty() => {}
                HarnessMessage::Assistant { .. } => {
                    return Err(EntryWriteRefusal::new(
                        422,
                        format!(
                            "Message \"{message_id}\" has tool calls; regenerating it alone would \
                             break tool pairing."
                        ),
                        Some("transcript-unsupported".to_owned()),
                    ));
                }
                _ => {
                    return Err(EntryWriteRefusal::new(
                        422,
                        format!(
                            "Message \"{message_id}\" is not an assistant message; only an \
                             assistant entry can be regenerated."
                        ),
                        Some("transcript-unsupported".to_owned()),
                    ));
                }
            }

            // THE ROLLBACK PAIR: what a failed durable commit restores.
            rollback = (messages, thread.transcript_revision);

            index
        };

        // The splice, then the shared whole-document write. No `await` sits between the guards above
        // and the install - the guard region is one synchronous block, like TS's.
        let mut next = rollback.0.clone();
        next[index] = replacement.clone();

        let request = crate::contract::UpdateThreadTranscriptRequest {
            messages: serde_json::to_value(&next).unwrap_or(Value::Null),
            if_revision: None,
        };

        let (receipt, mut outcome) =
            match self.put_transcript(inner, session_id, thread_id, &request) {
                Ok(pair) => pair,
                Err(error) => {
                    // The shared write refused AFTER our guards (it cannot today - the same gates
                    // passed - but the rollback is cheap and the rule is the rule).
                    self.restore_transcript(inner, session_id, thread_id, rollback);

                    return Err(EntryWriteRefusal::from_error(&error));
                }
            };

        // The durable boundary. A failed save rolls the array and the record revision back, so the
        // route's `error` frame ("nothing was written") stays true for THIS operation.
        if let Err(error) = self.commit(inner, session_id, &mut outcome) {
            self.restore_transcript(inner, session_id, thread_id, rollback);

            return Err(EntryWriteRefusal::from_error(&error));
        }

        // `done.revision` names the revision this write landed at (TS: `committed.revision ??
        // events.getRevision(...)`); the receipt's own `revision` is the record's figure and the
        // hub moved with it in the same commit, so the hub counter is the honest answer here.
        let _installed = receipt.revision;
        let revision = self.hub.revision("transcript", Some(&key));

        Ok((revision, outcome))
    }

    /// Puts one rolled-back write's transcript and record revision back exactly as they were.
    fn restore_transcript(
        &self,
        inner: &mut StoreInner,
        session_id: &str,
        thread_id: &str,
        rollback: (Vec<HarnessMessage>, Option<u64>),
    ) {
        let Some(state) = inner.sessions.get_mut(session_id) else {
            return;
        };

        state.set_transcript(thread_id, rollback.0);

        if let Some(thread) = state.threads.get_mut(thread_id) {
            thread.transcript_revision = rollback.1;
        }
    }
}

/// One refused [`SessionStore::replace_thread_transcript_entry`]: the status, the sentence, and the
/// machine class the regenerate route's `error` frame carries (TS's `SessionError` code channel -
/// `ApiError` has none, which is why this refusal is its own value on this seam).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EntryWriteRefusal {
    /// The HTTP status the refusal states (404/409/422).
    pub status: u16,
    /// The sentence the frame's `error.message` carries.
    pub message: String,
    /// The machine class (`transcript-conflict` / `thread-running` / `transcript-unsupported` /
    /// `unknown-thread`), `None` for the classes TS reports without one.
    pub code: Option<String>,
}

impl EntryWriteRefusal {
    fn new(status: u16, message: String, code: Option<String>) -> Self {
        Self {
            status,
            message,
            code,
        }
    }

    /// A plain [`ApiError`] refusal (the shared write's own sentence / the durable save's), carried
    /// with no machine class - the route's fallback rule (`error.code ?? (409 -> transcript-conflict)`)
    /// is the route's, not the store's.
    fn from_error(error: &ApiError) -> Self {
        let code = (error.status == 409).then(|| "transcript-conflict".to_owned());

        Self {
            status: error.status,
            message: error.message.clone(),
            code,
        }
    }
}

/// The session's replay log, opened on first use (`sessions.ts:4133-4165` `attachJournal`).
///
/// It lives in [`StoreInner::journals`] rather than on [`SessionState`] because a [`HarnessJournal`] owns
/// an open file handle and is not `Clone`, while a session state must stay restorable. A log that cannot be
/// opened is a REPORTED degradation, never a failed run (`sessions.ts:1121-1131`), which is why the
/// problems list is passed in next to the map.
fn journal_of<'a>(
    journals: &'a mut std::collections::BTreeMap<String, HarnessJournal>,
    problems: &mut Vec<String>,
    sessions_dir: &std::path::Path,
    session_id: &str,
    memory: bool,
) -> Option<&'a mut HarnessJournal> {
    if memory {
        return None;
    }

    if !journals.contains_key(session_id) {
        match HarnessJournal::open(sessions_dir, session_id, None) {
            Ok(journal) => {
                journals.insert(session_id.to_owned(), journal);
            }
            Err(error) => {
                problems.push(format!(
                    "journal for session \"{session_id}\" is unavailable: {}",
                    error.message
                ));

                return None;
            }
        }
    }

    journals.get_mut(session_id)
}

// ---------------------------------------------------------------------------
// The toolCancel question-side release door (W5b-ii)
// ---------------------------------------------------------------------------
//
// TS addresses the release PER CALL: `actionRequestCalls` maps
// `callTraceKey(scope, callId)` to EVERY requestId the call minted
// (`harness.ts:14044-14054`), recorded where the questions are RESERVED (the harness
// mints the ids itself, `:15405-15412`), and `releaseActionRequestForCall` forgets
// exactly those (`:14111-14119`). THIS PORT'S SEAM DROPS THE CALL IDENTITY: the
// `ActionHost` trait carries only the request body (`ports.rs`), `StoreActionHost`
// mints the ids inside its own future, and the store's pending entries carry TURN
// identity only — so a per-call table has no writer inside this crate's file set.
//
// The door is therefore TURN-scoped: cancelling an `actionRequest` call releases every
// LIVE question the run owns (the launch-round intercept guards on the cancelled call's
// name, which preserves TS's lookup-miss semantics for every other call). The observable
// difference is confined to one turn owning questions from TWO concurrent actionRequest
// calls and cancelling one: TS releases that call's own questions, this port releases
// the turn's. The batch fan-out shape (one call owning N questions) releases all N, as
// TS does.
//
// The registry is keyed by TURN id — globally unique, which is the whole identity the
// run has — and the run's own store installs its door when the input is built and
// removes it when the run settles. A door outlives nothing it can act on: a settled run
// has already expired its questions (`settle_turn`'s `expire_actions`), so a stale door
// is a no-op, and the removals keep the table bounded.

/// One run's release door: release every live question the run owns.
type TurnActionDoor = Arc<dyn Fn() -> Vec<String> + Send + Sync>;

/// A door plus the admission/registration identities that fence late cleanup. The turn id remains
/// the lookup key, while the epoch and registration prevent an old run from evicting a retry.
struct ActionReleaseEntry {
    session_id: String,
    epoch: u64,
    registration: u64,
    door: TurnActionDoor,
}

static TURN_ACTION_DOORS: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<String, ActionReleaseEntry>>,
> = std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::HashMap::new()));
static NEXT_ACTION_RELEASE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

fn door_lock()
-> std::sync::MutexGuard<'static, std::collections::HashMap<String, ActionReleaseEntry>> {
    TURN_ACTION_DOORS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Installs the run's release door and returns the registration carried by `RunKey`.
fn install_action_release(
    session_id: &str,
    epoch: u64,
    turn_id: &str,
    door: TurnActionDoor,
) -> u64 {
    let registration = NEXT_ACTION_RELEASE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    door_lock().insert(
        turn_id.to_owned(),
        ActionReleaseEntry {
            session_id: session_id.to_owned(),
            epoch,
            registration,
            door,
        },
    );
    registration
}

/// Removes the current door for DELETE's removed-turn enumeration. The store guard is still held,
/// so no same-id recreate can install a replacement between removal and this cleanup.
fn remove_action_release(turn_id: &str) {
    door_lock().remove(turn_id);
}

/// Removes only the door installed by this claim. A replacement under the same turn id survives.
fn remove_action_release_generation(
    session_id: &str,
    epoch: u64,
    turn_id: &str,
    registration: u64,
) {
    let mut doors = door_lock();
    if doors.get(turn_id).is_some_and(|entry| {
        entry.session_id.as_str() == session_id
            && entry.epoch == epoch
            && entry.registration == registration
    }) {
        doors.remove(turn_id);
    }
}

fn remove_action_releases_for_turn(session_id: &str, epoch: u64, turn_id: &str) {
    door_lock().retain(|id, entry| {
        id.as_str() != turn_id || entry.session_id.as_str() != session_id || entry.epoch != epoch
    });
}

fn remove_action_releases_for_session(session_id: &str, epoch: Option<u64>) {
    door_lock().retain(|_, entry| {
        entry.session_id.as_str() != session_id || epoch.is_some_and(|wanted| entry.epoch != wanted)
    });
}

/// THE DOOR THE LAUNCH ROUND CALLS (`turn.rs::answer_tool_cancel`): release every live
/// question the named run owns, rejecting each parked promise with the store's
/// cancellation sentence, settling them in settlement order, and publishing one
/// `action.closed` frame per release with the contract's `cancelled` reason. An unknown
/// or settled turn answers an empty list (the run already expired its questions).
pub fn release_action_requests_for_call(turn_id: &str) -> Vec<String> {
    let door = door_lock()
        .get(turn_id)
        .map(|entry| Arc::clone(&entry.door));

    match door {
        Some(door) => door(),
        None => Vec::new(),
    }
}

// ---------------------------------------------------------------------------
// THE NESTED-RUN HOST (W7): `delegateFor`'s run leg over the lane machinery
// ---------------------------------------------------------------------------
//
// TS's `delegateFor` awaits `run(target, input, …)` — a FULL `runAgent` child run — inside the
// delegating tool's own promise, and the child binds its own conversation (a minted host thread
// for a host-origin caller, the target's default conversation otherwise), so the child's run
// queues behind THAT conversation's actor, never behind the caller's (`harness.ts:7391-7406`,
// `:18810-18841`). This port keeps the same shape over the store's lane pump: the host builds a
// queued child turn on the child's lane, `spawn_pump`s the lane (the single-flight invariant is
// per conversation and the child IS its own conversation), and the delegating tool's task awaits
// the child's settlement through a per-turn waiter — no lock is held across the await, exactly
// like the pump's own executor call.
//
// THE WAITER carries `Option<TurnOutcome>`: `Some` is the settled outcome (`settle_turn` sends
// it), `None` is "the turn never ran" (the lane's pump drained without claiming it — a stop
// request, a dispose, a claim-time save failure — so `end_pump` drops the entry). The host reads
// `None` as the ledger's honest answer: a child that never STARTED registered no invocation, and
// TS rethrows in that shape (`harness.ts:7443-7450`) rather than inventing an envelope.
//
// W7b (`threadFork`) REUSES THIS HOST DETACHED: a branch run binds no thread (TS's `branchInternals`),
// so the fork's seed carries the branch internals and the host's thread-resolution leg is the one
// part a branch skips — the seed, the ledger kind and the await are shared as-is.

/// The settlement waiter plus the identities needed to fence a late notification. The sender is
/// kept outside `SessionState`, so it outlives the store guard and the receiver can await without a
/// lock held across the await.
struct DelegationWaiterEntry {
    session_id: String,
    epoch: u64,
    registration: u64,
    invocation_id: String,
    sender: mpsc::UnboundedSender<Option<contract::TurnOutcome>>,
}

static DELEGATION_WAITERS: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<String, DelegationWaiterEntry>>,
> = std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::HashMap::new()));
static NEXT_DELEGATION_WAITER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

fn waiter_lock()
-> std::sync::MutexGuard<'static, std::collections::HashMap<String, DelegationWaiterEntry>> {
    DELEGATION_WAITERS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Installs one delegated child's settlement waiter BEFORE `spawn_pump`, so an immediately
/// claimed child can never settle into a closed channel.
fn install_delegation_waiter(
    session_id: &str,
    epoch: u64,
    turn_id: &str,
    invocation_id: &str,
    sender: mpsc::UnboundedSender<Option<contract::TurnOutcome>>,
) -> u64 {
    let registration = NEXT_DELEGATION_WAITER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    waiter_lock().insert(
        turn_id.to_owned(),
        DelegationWaiterEntry {
            session_id: session_id.to_owned(),
            epoch,
            registration,
            invocation_id: invocation_id.to_owned(),
            sender,
        },
    );
    registration
}

fn delegation_waiter_registration(session_id: &str, epoch: u64, turn_id: &str) -> Option<u64> {
    waiter_lock().get(turn_id).and_then(|entry| {
        (entry.session_id.as_str() == session_id && entry.epoch == epoch)
            .then_some(entry.registration)
    })
}

fn take_delegation_waiter_generation(
    session_id: &str,
    epoch: u64,
    turn_id: &str,
    registration: Option<u64>,
    invocation_id: &str,
) -> Option<DelegationWaiterEntry> {
    let mut waiters = waiter_lock();
    let matches = waiters.get(turn_id).is_some_and(|entry| {
        entry.session_id.as_str() == session_id
            && entry.epoch == epoch
            && (registration.is_some_and(|wanted| entry.registration == wanted)
                || entry.invocation_id.as_str() == invocation_id)
    });

    if matches {
        waiters.remove(turn_id)
    } else {
        None
    }
}

/// Takes and reports one settled child's outcome. An unknown or already-taken turn is a no-op.
fn notify_delegation_settled(turn_id: &str, outcome: Option<contract::TurnOutcome>) {
    if let Some(entry) = waiter_lock().remove(turn_id) {
        let _ = entry.sender.send(outcome);
    }
}

fn notify_delegation_settled_generation(
    session_id: &str,
    epoch: u64,
    turn_id: &str,
    registration: Option<u64>,
    invocation_id: &str,
    outcome: Option<contract::TurnOutcome>,
) {
    if let Some(entry) =
        take_delegation_waiter_generation(session_id, epoch, turn_id, registration, invocation_id)
    {
        let _ = entry.sender.send(outcome);
    }
}

fn cleanup_run_releases(
    session_id: &str,
    epoch: u64,
    turn_id: &str,
    action_release: u64,
    delegation_waiter: Option<u64>,
    invocation_id: &str,
    outcome: Option<contract::TurnOutcome>,
) {
    notify_delegation_settled_generation(
        session_id,
        epoch,
        turn_id,
        delegation_waiter,
        invocation_id,
        outcome,
    );
    remove_action_release_generation(session_id, epoch, turn_id, action_release);
}

/// Drops every waiter/door from one session epoch. `None` means DELETE removed the session before
/// an epoch was registered; the store guard still excludes a same-id replacement at this point.
fn cleanup_session_releases(session_id: &str, epoch: Option<u64>) {
    let senders = {
        let mut waiters = waiter_lock();
        let keys: Vec<String> = waiters
            .iter()
            .filter(|(_, entry)| {
                entry.session_id.as_str() == session_id
                    && epoch.is_none_or(|wanted| entry.epoch == wanted)
            })
            .map(|(turn_id, _)| turn_id.clone())
            .collect();

        keys.into_iter()
            .filter_map(|turn_id| waiters.remove(&turn_id))
            .map(|entry| entry.sender)
            .collect::<Vec<_>>()
    };

    // The table lock is released before notification; no receiver task await runs under either
    // static lock. The store guard may still be held, matching settle_turn's existing pattern.
    for sender in senders {
        let _ = sender.send(None);
    }
    remove_action_releases_for_session(session_id, epoch);
}

/// DELETE's successful-removal cleanup: enumerate every removed turn, then sweep any registration
/// that raced the enumeration. All operations are idempotent and fenced to the removed epoch.
pub(crate) fn cleanup_removed_session(session_id: &str, epoch: Option<u64>, turn_ids: &[String]) {
    for turn_id in turn_ids {
        notify_delegation_settled(turn_id, None);
        remove_action_release(turn_id);
    }
    cleanup_session_releases(session_id, epoch);
}

fn cleanup_turn_epoch(session_id: &str, epoch: u64, turn_id: &str) {
    let entry = {
        let mut waiters = waiter_lock();
        let matches = waiters
            .get(turn_id)
            .is_some_and(|entry| entry.session_id.as_str() == session_id && entry.epoch == epoch);
        if matches {
            waiters.remove(turn_id)
        } else {
            None
        }
    };

    if let Some(entry) = entry {
        let _ = entry.sender.send(None);
    }
    remove_action_releases_for_turn(session_id, epoch, turn_id);
}

/// Drops every waiter and action door whose turn belongs to one lane (`end_pump`, under the store
/// lock). The epoch predicate keeps a stale pump away from a recreated same-id session.
fn drain_turn_releases_for_lane(
    state: &SessionState,
    session_id: &str,
    epoch: u64,
    lane_key: &str,
) {
    if lane_key.is_empty() {
        return;
    }

    let queued: Vec<String> = state
        .turns
        .iter()
        .filter(|(_, turn)| turn.record.thread_id.as_deref() == Some(lane_key))
        .map(|(turn_id, _)| turn_id.clone())
        .collect();

    for turn_id in queued {
        cleanup_turn_epoch(session_id, epoch, &turn_id);
    }
}

/// The store's [`DelegationHost`](crate::ports::DelegationHost) implementation: one handle per
/// session, built like [`crate::store::session::SessionAgentRuns`] (a `Store` clone + the session
/// id; every method takes the lock for one short step and releases it).
pub struct SessionDelegationHost {
    store: SessionStore,
    session_id: String,
    epoch: u64,
}

impl SessionDelegationHost {
    /// The handle for one session (built under the caller's guard, so no lock is taken here).
    #[must_use]
    pub fn new(store: &SessionStore, session_id: &str) -> Self {
        Self {
            store: store.clone(),
            session_id: session_id.to_owned(),
            epoch: session_epoch(session_id),
        }
    }

    fn is_current(&self, inner: &StoreInner) -> bool {
        inner.sessions.contains_key(&self.session_id)
            && current_session_epoch(&self.session_id) == Some(self.epoch)
    }

    /// The child's terminal facts, addressed by the SEEDED invocation id (TS's D1 rule: the
    /// record is ADDRESSED by the id the child wrote, never matched by "newest" or by pair).
    /// A row that is still `Running` — the pump died mid-run — reads as absent, and the host's
    /// caller then answers the never-started refusal.
    fn terminal_record(
        &self,
        invocation_id: &str,
    ) -> Option<crate::store::session::AgentInvocationRecord> {
        let inner = self.store.lock();
        if !self.is_current(&inner) {
            return None;
        }
        let state = inner.session(&self.session_id)?;

        state
            .agent_results
            .iter()
            .find(|record| record.invocation_id == invocation_id)
            .filter(|record| record.status != crate::ports::AgentRunStatus::Running)
            .cloned()
    }
}

impl crate::ports::DelegationHost for SessionDelegationHost {
    fn roster(&self) -> Vec<crate::ports::DelegationRosterEntry> {
        let inner = self.store.lock();
        if !self.is_current(&inner) {
            return Vec::new();
        }
        let Some(state) = inner.session(&self.session_id) else {
            return Vec::new();
        };

        let definition = state.definition();

        // The rank ladder is the SAME read every other roster surface uses (`read::session_agent_rank`:
        // the binding's stated rank, else the definition's map, else `Z`). The opt-out is a
        // session-BINDING fact (`EXTRA_DELEGATE`) — the frozen definition's rank map carries no
        // per-member `delegate: false`, which is the porting drift recorded in `knowledge.md`.
        state
            .roster()
            .into_iter()
            .map(|name| crate::ports::DelegationRosterEntry {
                rank: read::session_agent_rank(&name, state.session_agents.get(&name), &definition),
                delegatable: state
                    .session_agents
                    .get(&name)
                    .is_none_or(crate::store::entry_delegatable),
                name,
            })
            .collect()
    }

    fn run_child(
        &self,
        request: crate::ports::DelegationRequest,
    ) -> futures_util::future::BoxFuture<'_, Result<crate::ports::DelegationOutcome, String>> {
        self.run_child_with_options(request, None)
    }

    fn run_child_with_options(
        &self,
        request: crate::ports::DelegationRequest,
        run_options: Option<crate::contract::RunOptions>,
    ) -> futures_util::future::BoxFuture<'_, Result<crate::ports::DelegationOutcome, String>> {
        Box::pin(async move {
            let target = request.target.clone();
            let started_at = now_millis();

            // THE CHILD TOKEN + the timeout flag, built BEFORE the resolution leg so the seed can
            // link the child's run token to it (the claim path mints a CHILD of `child_token`).
            let child_token = CancellationToken::new();
            let timed_out = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
            // The waiter is installed in the resolution guard, BEFORE another lane pump can claim
            // the queued child. The receiver stays outside the guard and is awaited lock-free.
            let (wait_tx, mut wait_rx) = mpsc::unbounded_channel();

            // ---------------------------------------------------------------
            // THE RESOLUTION LEG — one guard region: the guards TS's `runAgent`
            // runs before its first side effect (cycle, ceiling, stopped thread),
            // then the child thread, the queued turn and the seed.
            // ---------------------------------------------------------------
            let resolution = {
                let mut inner = self.store.lock();
                if !self.is_current(&inner) {
                    return Err(format!(
                        "Session \"{}\" is no longer available, so the delegation cannot run.",
                        self.session_id
                    ));
                }
                let Some(state) = inner.session_mut(&self.session_id) else {
                    return Err(format!(
                        "Session \"{}\" is no longer available, so the delegation cannot run.",
                        self.session_id
                    ));
                };

                // THE CYCLE GUARD (`harness.ts:18776-18780`): the target must not already be
                // running in the caller's ancestry. Rank arithmetic usually refuses the shape
                // first (A→B→A is refused by the strictly-downward rule), so this is the guard
                // for the shapes rank cannot see.
                if request.lineage.contains(&target) {
                    return Err(format!(
                        "Agent \"{target}\" is already running; it cannot be re-entered (delegation cycle)."
                    ));
                }

                // THE DEPTH CEILING (`harness.ts:18789-18803`): the number of DISTINCT ranks the
                // roster configures caps how deep runs nest. Under strictly-downward delegation
                // the chain's ranks are strictly decreasing, so this is the same bound as "a rank
                // already present in the chain refuses" — stated here the way TS states it.
                let ceiling = {
                    let mut letters: Vec<crate::contract::AgentRank> =
                        state.definition().ranks.values().copied().collect();
                    letters.sort_unstable();
                    letters.dedup();
                    u32::try_from(letters.len()).unwrap_or(1).max(1)
                };
                let depth = request.depth.saturating_add(1);

                if depth > ceiling {
                    let ancestor = request.lineage.last().cloned().unwrap_or_default();

                    return Err(format!(
                        "Agent \"{target}\" cannot run: this harness configures {ceiling} distinct rank{}{}, \
                         so runs nest at most {ceiling} level{} deep, and \"{ancestor}\" is already running \
                         at that depth.",
                        if ceiling == 1 { "" } else { "s" },
                        "",
                        if ceiling == 1 { "" } else { "s" },
                    ));
                }

                // THE CHILD THREAD (`harness.ts:18822-18841`): a HOST-origin caller mints a NEW
                // host thread owned by the caller's conversation (siblings never share a
                // transcript); anything else — an agent-default caller or a threadless run —
                // re-enters the target's DEFAULT conversation (`agent:<name>`).
                let caller_is_host = !request.caller_thread_id.is_empty()
                    && state
                        .thread(&request.caller_thread_id)
                        .is_some_and(|thread| {
                            thread.origin == store::origin_str(contract::ThreadOrigin::Host)
                        });

                let child_thread = if caller_is_host {
                    state
                        .create_thread(
                            &target,
                            contract::ThreadOrigin::Host,
                            Some(&request.caller_thread_id),
                            None,
                        )
                        .id
                } else {
                    state
                        .resolve_thread(None, &target)
                        .map_err(|error| error.message)?
                };

                // A STOPPED conversation refuses model-driven work (`harness.ts:18869-18880`):
                // the host owns the stop, and this is not the explicit host revival.
                if state.thread(&child_thread).is_some_and(|thread| {
                    thread.status == store::lifecycle_str(contract::ThreadLifecycle::Stopped)
                }) {
                    return Err(format!(
                        "Thread \"{child_thread}\" is stopped; a host must resume it before it can run."
                    ));
                }

                let label = self.store.ensure_thread_label(state, &child_thread);

                // THE QUEUED TURN: the brief IS the prompt, on the child's own lane.
                let index = state.turn_seq;
                state.turn_seq += 1;

                let turn_id = ids::new_turn_id();
                let now = now_millis();
                let mut turn = build_queued_turn(
                    &turn_id,
                    index,
                    &request.input,
                    Some(&child_thread),
                    Some(label.as_str()),
                    &[],
                    &[],
                    now,
                );
                crate::run_options::attach(&mut turn, run_options.as_ref());

                let seed = state.projector_seed(&turn);
                let mut turn_state = TurnState::seeded(&self.store, turn, seed);
                turn_state.projector.settle("queued", now);

                // THE RUN SEED: the child's ledger row registers under THIS (kind Delegation,
                // the parent pair, the ancestry, the depth), its declarations are scope-filtered,
                // and its iteration budget is floored with `max_turns`.
                let run_seed = crate::ports::RunSeed {
                    invocation_id: uuid::Uuid::new_v4().to_string(),
                    kind: crate::ports::AgentRunKind::Delegation,
                    parent_call_id: Some(request.parent_call_id.clone()),
                    parent_scope: Some(request.parent_scope.clone()),
                    link: Some(child_token.clone()),
                    lineage: {
                        let mut chain = request.lineage.clone();

                        if !request.caller_agent.is_empty() {
                            chain.push(request.caller_agent.clone());
                        }

                        chain
                    },
                    depth,
                    tool_scope: request.scope_tools.clone(),
                    max_turns: request.max_turns,
                    // A delegated child is not a branch run (W7b): no branch claim.
                    branch: None,
                };

                turn_state.run_seed = Some(run_seed.clone());
                state.turn_order.push(turn_id.clone());
                state.turns.insert(turn_id.clone(), turn_state);

                SessionStore::lane_of(state, &child_thread)
                    .queue
                    .push(turn_id.clone());
                state.record.updated_at = now;

                // Durability at the enqueue (the submit path's rule, `sessions.ts:5965-6000`):
                // a failed write rolls the turn and the lane entry back, and the refusal is the
                // write's own sentence.
                if let Err(error) = self.store.save(&inner) {
                    if let Some(state) = inner.sessions.get_mut(&self.session_id) {
                        state.turns.remove(&turn_id);
                        state.turn_order.retain(|id| id != &turn_id);

                        if let Some(lane) = state.lanes.get_mut(&child_thread) {
                            lane.queue.retain(|id| id != &turn_id);
                        }
                    }

                    return Err(error.message);
                }

                // Install while the resolution guard is still held. A sibling pump cannot claim
                // this turn until the guard drops, so its RunKey captures this exact waiter.
                install_delegation_waiter(
                    &self.session_id,
                    self.epoch,
                    &turn_id,
                    &run_seed.invocation_id,
                    wait_tx,
                );

                (turn_id, child_thread, run_seed)
            };

            let (turn_id, child_thread, run_seed) = resolution;

            // The frames a queued turn publishes (the submit path's pair, `sessions.ts:5989-6000`),
            // read under one short guard so the row and the patch agree. A same-id recreate has a
            // new epoch, so the old host publishes nothing into it.
            {
                let inner = self.store.lock();

                let current = self.is_current(&inner);
                if current && let Some(state) = inner.session(&self.session_id) {
                    let row = state
                        .turns
                        .get(&turn_id)
                        .map(TurnState::row)
                        .unwrap_or(Value::Null);
                    let patch = json!({ "session": store::read::session_state_patch_of(state, &self.store.hub) });

                    store::publish(
                        &self.store.hub,
                        "turn.upsert",
                        &turn_resources(&self.session_id, &turn_id),
                        Some(&self.session_id),
                        Some(&child_thread),
                        Some(&turn_id),
                        json!({ "turn": row }),
                        Vec::new(),
                    );

                    store::publish(
                        &self.store.hub,
                        "session.updated",
                        &[
                            ("session".to_string(), Some(self.session_id.clone())),
                            ("queue".to_string(), Some(self.session_id.clone())),
                        ],
                        Some(&self.session_id),
                        Some(&child_thread),
                        Some(&turn_id),
                        patch,
                        Vec::new(),
                    );
                }
            }

            // ---------------------------------------------------------------
            // THE WAIT: the waiter first, then the token cascade. The child's
            // token links to the CALLING tool's task token (`harness.ts:7388`:
            // child signal = link(caller, timeout)), so a `toolCancel` of this
            // call cascades into the child run, and the timeout — when armed —
            // cancels it on its own clock.
            // ---------------------------------------------------------------
            {
                let mut inner = self.store.lock();

                // The waiter was installed atomically with the queued turn. DELETE may have landed
                // after resolution; in that case its epoch sweep already released the waiter. Do
                // not spawn into a missing/fresh session, but keep the wait path so the child gets
                // the same deterministic never-started refusal rather than racing two errors.
                if self.is_current(&inner) {
                    // START (OR JOIN) THE CHILD'S LANE PUMP: the single-flight invariant is per
                    // conversation and the child IS its own conversation, so the pump runs the child
                    // turn exactly like a submitted task — and the waiter above is installed FIRST,
                    // so a pump that claims immediately can never settle into a closed channel.
                    self.store
                        .spawn_pump(&mut inner, &self.session_id, &child_thread);
                } else {
                    cleanup_turn_epoch(&self.session_id, self.epoch, &turn_id);
                }
            }

            let watcher_token = CancellationToken::new();

            {
                let parent = request.signal.clone();
                let watcher = watcher_token.clone();
                let child = child_token.clone();
                let timed_out = std::sync::Arc::clone(&timed_out);

                tokio::spawn(async move {
                    let sleeper = async {
                        match request.timeout_ms {
                            Some(timeout_ms) => {
                                tokio::time::sleep(std::time::Duration::from_millis(timeout_ms))
                                    .await;
                            }
                            None => std::future::pending::<()>().await,
                        }
                    };

                    tokio::pin!(sleeper);

                    tokio::select! {
                        biased;
                        () = watcher.cancelled() => {}
                        () = child.cancelled() => {}
                        () = &mut sleeper => {
                            timed_out.store(true, std::sync::atomic::Ordering::Relaxed);
                            child.cancel();
                        }
                        () = parent.cancelled() => {
                            child.cancel();
                        }
                    }
                });
            }

            // The child run itself: the lane pump claims it, the turn loop registers the seeded
            // ledger row and settles; the pump's `settle_turn` sends the outcome (or `end_pump`
            // drops `None` when the turn never ran). DELETE's removed-turn drain releases this
            // wait without holding the store guard across the await.
            let settled = wait_rx.recv().await;

            watcher_token.cancel();
            child_token.cancel();

            // ---------------------------------------------------------------
            // THE FACTS: the terminal record, addressed by the seeded id. `None`
            // (the turn never ran, or the session vanished) is the child that
            // NEVER STARTED — TS rethrows in that shape, so the door reports the
            // refusal rather than a fabricated envelope.
            // ---------------------------------------------------------------
            let outcome = self.read_outcome(
                &run_seed.invocation_id,
                &child_thread,
                started_at,
                settled.flatten(),
                timed_out.load(std::sync::atomic::Ordering::Relaxed),
            );

            outcome.ok_or_else(|| {
                format!(
                    "Delegation to \"{target}\" did not start: its turn was released before it ran."
                )
            })
        })
    }

    // -----------------------------------------------------------------------
    // THE FORK LEG (W7b): `launchThreadFork`'s creation half and detached await
    // -----------------------------------------------------------------------
    //
    // `begin_branch` runs the gates and the creation SYNCHRONOUSLY — the concurrency gate
    // (`forks.maxConcurrent` live branches, scope PER SESSION like TS's per-harness
    // `activeBranches`), the depth gate (`MAX_FORK_DEPTH`), the branch-id mint, the transcript
    // materialization, the branch thread row, the queued turn + run seed (kind `Fork`, the
    // branch claim, the branch id AS the invocation id), the branch record and the lane
    // enqueue. `await_branch` is the scheduled task's whole body: the timeout watcher, the
    // task-token cascade, the idempotent terminal transition and the terminal facts. The
    // requester is never held — the fork call went pending on its board at launch.

    fn begin_branch(
        &self,
        request: crate::ports::ForkRequest,
    ) -> futures_util::future::BoxFuture<'_, Result<crate::ports::BranchHandle, String>> {
        self.begin_branch_with_options(request, None)
    }

    fn begin_branch_with_options(
        &self,
        request: crate::ports::ForkRequest,
        run_options: Option<crate::contract::RunOptions>,
    ) -> futures_util::future::BoxFuture<'_, Result<crate::ports::BranchHandle, String>> {
        Box::pin(async move {
            use crate::tools::thread_fork as fork;

            let mut inner = self.store.lock();
            if !self.is_current(&inner) {
                return Err(format!(
                    "Session \"{}\" is no longer available, so the fork cannot run.",
                    self.session_id
                ));
            }
            let Some(state) = inner.session_mut(&self.session_id) else {
                return Err(format!(
                    "Session \"{}\" is no longer available, so the fork cannot run.",
                    self.session_id
                ));
            };

            // THE CONCURRENCY GATE (`branch.ts:384-403`, checked BEFORE any branch is created —
            // a refused fork leaves no record and no materialization work).
            let active = state
                .branch_records
                .iter()
                .filter(|record| record.status == fork::BRANCH_STATUS_RUNNING)
                .count();

            if active >= fork::MAX_FORK_CONCURRENT {
                return Err(format!(
                    "Cannot start another branch: {active} of {} concurrent branch slots are in use.",
                    fork::MAX_FORK_CONCURRENT
                ));
            }

            // THE DEPTH GATE (`branch.ts:369-380`): a root's fork is depth 1, its fork is
            // depth 2; a deeper fork is refused before anything exists.
            let source_depth = request
                .source_branch_id
                .as_deref()
                .and_then(|id| state.branch_record_of(id))
                .map(|record| record.fork_depth)
                .unwrap_or(0);
            let depth = source_depth.saturating_add(1);

            if depth > fork::MAX_FORK_DEPTH {
                return Err(format!(
                    "A fork at depth {depth} exceeds maxDepth {}; forks may nest at most {} levels deep.",
                    fork::MAX_FORK_DEPTH,
                    fork::MAX_FORK_DEPTH
                ));
            }

            // THE MINT + THE MATERIALIZATION (`harness.ts:14624-14633`: `forkAgent` snapshots
            // the FULL committed transcript at the request instant — remapped ids, the pending
            // placeholder pairing, the history cap).
            let branch_id = fork::mint_branch_id();
            let materialized = fork::materialize_branch_history(
                &request.transcript,
                &branch_id,
                &request.call_id,
                fork::MAX_FORK_HISTORY_BYTES,
            )
            .map_err(|error| format!("threadFork could not create a branch: {error}"))?;

            // THE BRANCH THREAD ROW + THE QUEUED TURN (the branch's own lane: the single-flight
            // invariant is per conversation and the branch IS its own conversation).
            let owner = (!request.thread_id.is_empty()).then_some(request.thread_id.as_str());
            let label = request.label.clone();
            state.create_branch_thread(
                &branch_id,
                &request.agent,
                owner,
                label.as_deref(),
                materialized.messages.clone(),
            );

            let index = state.turn_seq;
            state.turn_seq += 1;

            let turn_id = ids::new_turn_id();
            let now = now_millis();
            let mut turn = build_queued_turn(
                &turn_id,
                index,
                &request.input,
                Some(&branch_id),
                label.as_deref(),
                &[],
                &[],
                now,
            );
            crate::run_options::attach(&mut turn, run_options.as_ref());

            let seed = state.projector_seed(&turn);
            let mut turn_state = TurnState::seeded(&self.store, turn, seed);
            turn_state.projector.settle("queued", now);

            // THE CHILD TOKEN: the claim path mints the branch run's token as its child, so
            // the `toolCancel` cascade (the fork task's token) and the timeout watcher both
            // reach the branch run through one link (`run_child`'s rule).
            let child_token = CancellationToken::new();

            let run_seed = crate::ports::RunSeed {
                // THE BRANCH ID DOUBLES AS THE INVOCATION ID (`harness.ts:14846-14851`): the
                // ledger row `agentResult` pages by is addressed by exactly this value.
                invocation_id: branch_id.clone(),
                kind: crate::ports::AgentRunKind::Fork,
                parent_call_id: Some(request.call_id.clone()),
                parent_scope: Some(request.scope.clone()),
                lineage: {
                    let mut chain = request.lineage.clone();

                    if !request.agent.is_empty() {
                        chain.push(request.agent.clone());
                    }

                    chain
                },
                depth: request.depth.saturating_add(1),
                tool_scope: None,
                max_turns: None,
                link: Some(child_token.clone()),
                branch: Some(crate::ports::BranchClaim {
                    branch_id: branch_id.clone(),
                    allow_family_writes: request.allow_family_writes,
                    owner_thread_id: owner.map(str::to_owned),
                    running: true,
                }),
            };

            turn_state.run_seed = Some(run_seed);
            state.turn_order.push(turn_id.clone());
            state.turns.insert(turn_id.clone(), turn_state);

            SessionStore::lane_of(state, &branch_id)
                .queue
                .push(turn_id.clone());
            state.record.updated_at = now;

            // THE BRANCH RECORD (`createBranchRecord`'s push half: born running, bounded).
            state.push_branch_record(crate::store::session::BranchRecord {
                branch_id: branch_id.clone(),
                kind: "fork".to_owned(),
                agent: request.agent.clone(),
                label: label.clone(),
                source_branch_id: request.source_branch_id.clone(),
                source_thread_id: owner.map(str::to_owned),
                thread_id: owner.map(str::to_owned),
                call_id: Some(request.call_id.clone()),
                parent_scope: Some(request.scope.clone()),
                fork_depth: depth,
                model: request.model.clone(),
                allow_family_writes: request.allow_family_writes,
                status: fork::BRANCH_STATUS_RUNNING.to_owned(),
                messages: materialized.messages,
                result: None,
                error: None,
                tool_call_ids: materialized.tool_call_ids,
            });

            // Durability at the enqueue (`run_child`'s rule): a failed write rolls the turn,
            // the lane entry, the branch row and the record back, and the refusal is the
            // write's own sentence.
            if let Err(error) = self.store.save(&inner) {
                if let Some(state) = inner.sessions.get_mut(&self.session_id) {
                    state.turns.remove(&turn_id);
                    state.turn_order.retain(|id| id != &turn_id);

                    if let Some(lane) = state.lanes.get_mut(&branch_id) {
                        lane.queue.retain(|id| id != &turn_id);
                    }

                    state.detach_thread(&branch_id);
                }

                return Err(error.message);
            }

            // THE WAITER FIRST (so a pump that claims immediately can never settle into a
            // closed channel), THEN the pump.
            let (wait_tx, wait_rx) = mpsc::unbounded_channel();
            install_delegation_waiter(&self.session_id, self.epoch, &turn_id, &branch_id, wait_tx);

            self.store
                .spawn_pump(&mut inner, &self.session_id, &branch_id);

            Ok(crate::ports::BranchHandle {
                branch_id,
                turn_id,
                child_token,
                timed_out: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                settled: wait_rx,
            })
        })
    }

    fn await_branch(
        &self,
        mut handle: crate::ports::BranchHandle,
        task_signal: CancellationToken,
        timeout_ms: Option<u64>,
    ) -> futures_util::future::BoxFuture<'_, crate::ports::BranchOutcome> {
        Box::pin(async move {
            use crate::tools::thread_fork as fork;

            // THE WATCHER (`run_child`'s shape): the branch's OWN clock fires the timeout
            // verdict (the flag + the child token's cancel); the task token's cascade
            // (`toolCancel` of the fork call) and the child token's own cancel are NOT
            // timeouts — the record keeps their separate reasons (`branchFailureStatus`).
            let timed_out = Arc::clone(&handle.timed_out);
            let child = handle.child_token.clone();
            let watcher_token = CancellationToken::new();

            {
                let watcher = watcher_token.clone();
                let child = child.clone();
                let timed_out = Arc::clone(&timed_out);

                tokio::spawn(async move {
                    let sleeper = async {
                        match timeout_ms {
                            Some(timeout_ms) => {
                                tokio::time::sleep(std::time::Duration::from_millis(timeout_ms))
                                    .await;
                            }
                            None => std::future::pending::<()>().await,
                        }
                    };

                    tokio::pin!(sleeper);

                    tokio::select! {
                        biased;
                        () = watcher.cancelled() => {}
                        () = child.cancelled() => {}
                        () = &mut sleeper => {
                            timed_out.store(true, std::sync::atomic::Ordering::Relaxed);
                            child.cancel();
                        }
                        () = task_signal.cancelled() => {
                            child.cancel();
                        }
                    }
                });
            }

            // The branch's own lane settles it; the waiter carries `Some(outcome)` when the
            // turn settled and `None` when the lane drained without settling it. DELETE's
            // session-epoch drain releases this wait as well.
            let settled = handle.settled.recv().await.flatten();

            watcher_token.cancel();
            handle.child_token.cancel();

            let timed_out = timed_out.load(std::sync::atomic::Ordering::Relaxed);

            // THE CLASSIFICATION (`branchFailureStatus` + the run leg's empty-answer throw):
            // a timeout is a CANCELLATION (the honest control outcome), the abort reason is
            // the wall clock's own sentence naming the branch and the bound.
            let (status, error, content) = if timed_out {
                (
                    crate::ports::AgentRunStatus::Cancelled,
                    Some(format!(
                        "Thread branch \"{}\" exceeded its {}ms timeout and was stopped.",
                        handle.branch_id,
                        timeout_ms.unwrap_or_default()
                    )),
                    String::new(),
                )
            } else {
                match settled {
                    None => (
                        crate::ports::AgentRunStatus::Cancelled,
                        Some(
                            "The requesting run ended before this branch could start; the branch was cancelled."
                                .to_owned(),
                        ),
                        String::new(),
                    ),
                    Some(outcome) if outcome.cancelled => (
                        crate::ports::AgentRunStatus::Cancelled,
                        Some(
                            outcome
                                .error
                                .unwrap_or_else(|| CANCELLED_RUN_MESSAGE.to_owned()),
                        ),
                        String::new(),
                    ),
                    Some(outcome) if outcome.error.is_some() => (
                        crate::ports::AgentRunStatus::Failed,
                        outcome.error,
                        String::new(),
                    ),
                    Some(outcome) => {
                        // The branch's final answer: the LAST tool-free assistant text it
                        // committed, trimmed (`harness.ts:14840-14845`).
                        let content = outcome
                            .messages
                            .iter()
                            .rev()
                            .find_map(|message| match message {
                                HarnessMessage::Assistant {
                                    content,
                                    tool_calls,
                                    ..
                                } if tool_calls.is_empty() => Some(content.trim().to_owned()),
                                _ => None,
                            })
                            .unwrap_or_default();

                        if content.is_empty() {
                            (
                                crate::ports::AgentRunStatus::Failed,
                                Some(format!(
                                    "threadFork branch \"{}\" produced no substantive answer.",
                                    handle.branch_id
                                )),
                                String::new(),
                            )
                        } else {
                            (crate::ports::AgentRunStatus::Completed, None, content)
                        }
                    }
                }
            };

            // THE TERMINAL TRANSITION (`finishBranch`, idempotent): the record freezes with
            // the branch's committed transcript, the answer and the error.
            let messages = {
                let inner = self.store.lock();
                if self.is_current(&inner) {
                    drop(inner);
                    self.store
                        .thread_messages(&self.session_id, &handle.branch_id)
                } else {
                    None
                }
            };

            {
                let mut inner = self.store.lock();

                let current = self.is_current(&inner);
                if current && let Some(state) = inner.sessions.get_mut(&self.session_id) {
                    state.finish_branch_record(
                        &handle.branch_id,
                        match status {
                            crate::ports::AgentRunStatus::Completed => {
                                fork::BRANCH_STATUS_COMPLETED
                            }
                            crate::ports::AgentRunStatus::Cancelled => {
                                fork::BRANCH_STATUS_CANCELLED
                            }
                            _ => fork::BRANCH_STATUS_FAILED,
                        },
                        messages,
                        (!content.is_empty()).then(|| content.clone()),
                        error.clone(),
                    );
                }
            }

            // THE PARTIAL for the failed delivery's preview: the ledger row's forensic text,
            // addressed by the SEEDED invocation id (the branch id — the D1 rule).
            let partial_content = self
                .terminal_record(&handle.branch_id)
                .and_then(|record| record.partial_content);

            crate::ports::BranchOutcome {
                branch_id: handle.branch_id.clone(),
                status,
                content,
                error,
                partial_content,
                timed_out,
            }
        })
    }
}

impl SessionDelegationHost {
    /// Reads the child's terminal facts into the door's outcome (see [`Self::terminal_record`]).
    fn read_outcome(
        &self,
        invocation_id: &str,
        thread_id: &str,
        started_at: u64,
        settled: Option<contract::TurnOutcome>,
        timed_out: bool,
    ) -> Option<crate::ports::DelegationOutcome> {
        if let Some(record) = self.terminal_record(invocation_id) {
            return Some(crate::ports::DelegationOutcome {
                record_found: true,
                invocation_id: record.invocation_id.clone(),
                thread_id: thread_id.to_owned(),
                status: record.status,
                content: record.content.clone(),
                error: record.error.clone(),
                partial_content: record.partial_content.clone(),
                cancelled_at_message: record.cancelled_at_message,
                tool_activity: record.tool_activity.clone(),
                duration_ms: record
                    .duration_ms
                    .unwrap_or_else(|| now_millis().saturating_sub(started_at)),
                timed_out,
            });
        }

        // NO terminal row: the turn settled without one (a refusal before `registerInvocation`
        // — the claim-time save failure — or a drain that dropped the waiter). Derive the shape
        // from the outcome when there is one; otherwise the child never started.
        let outcome = settled?;
        let status = if outcome.cancelled {
            crate::ports::AgentRunStatus::Cancelled
        } else if outcome.error.is_some() {
            crate::ports::AgentRunStatus::Failed
        } else {
            crate::ports::AgentRunStatus::Completed
        };

        let content = outcome
            .messages
            .iter()
            .rev()
            .find_map(|message| match message {
                HarnessMessage::Assistant {
                    content,
                    tool_calls,
                    ..
                } if tool_calls.is_empty() => Some(content.clone()),
                _ => None,
            });

        Some(crate::ports::DelegationOutcome {
            record_found: false,
            invocation_id: invocation_id.to_owned(),
            thread_id: thread_id.to_owned(),
            status,
            content: content.clone().unwrap_or_default(),
            error: outcome.error.clone(),
            partial_content: content,
            cancelled_at_message: None,
            tool_activity: None,
            duration_ms: now_millis().saturating_sub(started_at),
            timed_out,
        })
    }
}

impl SessionStore {
    /// The turn-scoped release (`releaseActionRequestForCall`'s observable contract at
    /// this port's granularity — see the section header): every live question whose
    /// recorded turn is this one.
    fn release_turn_action_requests(&self, turn_id: &str) -> Vec<String> {
        let mut inner = self.lock();

        // The session is found by its turn RECORD (the active-run list has already lost
        // the run on a late release; the record map lives as long as the session).
        let Some(session_id) = inner
            .sessions
            .keys()
            .find(|id| inner.sessions[*id].turns.contains_key(turn_id))
            .cloned()
        else {
            return Vec::new();
        };

        let Some(state) = inner.sessions.get_mut(&session_id) else {
            return Vec::new();
        };

        let live: Vec<String> = state
            .pending_actions
            .iter()
            .filter(|entry| entry.is_live() && entry.turn_id.as_deref() == Some(turn_id))
            .map(|entry| entry.request.request_id.clone())
            .collect();

        if live.is_empty() {
            return Vec::new();
        }

        // The rejection is the store's cancellation sentence — the text the cancelled
        // call's body reads back — and the entry leaves its live prefix behind.
        for entry in &mut state.pending_actions {
            if !live.contains(&entry.request.request_id) {
                continue;
            }

            if let Some(sender) = entry.responder.take() {
                let _ = sender.send(Err(
                    crate::store::session::ACTION_CANCELLED_MESSAGE.to_owned()
                ));
            }

            entry.resolved_at = Some(now_millis());
        }

        // Settlement order (the D11/C1 invariant `store::actions`' private
        // `reorder_settled` states): the released questions move behind every untouched
        // row, in release order, so `completed_actions` reports them newest.
        let mut settled = Vec::new();
        let mut rest = Vec::new();

        for entry in std::mem::take(&mut state.pending_actions) {
            if live.contains(&entry.request.request_id) {
                settled.push(entry);
            } else {
                rest.push(entry);
            }
        }

        rest.extend(settled);
        state.pending_actions = rest;
        state.prune_actions();

        drop(inner);

        // One `action.closed` per release, the contract reason from the SAME sentence
        // the runtime saw (`action_closed_reason`, T16's single-settlement rule).
        self.publish_actions_closed(
            &session_id,
            &live,
            crate::store::actions::action_closed_reason(
                crate::store::session::ACTION_CANCELLED_MESSAGE,
            ),
        );

        live
    }
}

// ---------------------------------------------------------------------------
// Free helpers
// ---------------------------------------------------------------------------

/// Settles the LIVE recorded fold and returns its terminal ops with wire identity and the final
/// record-enriched row. The concrete projector's inherent `settle_with_ops` is reached through the
/// `Any` supertrait; custom projectors retain their legacy `settle()` behavior and still publish the
/// authoritative `turn` row. No event is replayed here, so a terminal frame cannot duplicate the
/// ops the recorder already published for those events.
pub(crate) fn settle_recorded_turn(turn: &mut TurnState, status: &str, at: u64) -> Vec<Value> {
    let concrete = {
        let projector: &mut dyn std::any::Any = &mut *turn.projector;

        projector
            .downcast_mut::<crate::projector::TurnProjector>()
            .map(|projector| projector.settle_with_ops(status, at))
    };

    let mut ops = match concrete {
        Some(ops) => ops,
        None => {
            turn.projector.settle(status, at);

            vec![crate::projector::turn_summary_op(turn.row())]
        }
    };

    // `ProjectorFactory::create()` sees no turn record. Replace the fold's placeholder `turn` row
    // with the store's enriched row, then stamp every section/node reference with the wire turn id.
    let row = turn.row();

    for op in &mut ops {
        if op.get("op").and_then(Value::as_str) == Some("turn") {
            op["summary"] = row.clone();
        }
    }

    crate::projector::stamp_display_ops(&turn.record.id, ops)
}

/// Marks a queued turn cancelled and returns the same terminal fold ops ordinary settlement emits.
/// The record remains retained for identified reads; only its live status and projection change.
pub(crate) fn settle_dropped_turn(
    state: &mut SessionState,
    turn_id: &str,
    at: u64,
) -> Option<Vec<Value>> {
    let turn = state.turns.get_mut(turn_id)?;
    turn.record.status = store::turn_status_str(contract::SessionTurnStatus::Cancelled).to_owned();
    turn.record.updated_at = at;

    Some(settle_recorded_turn(turn, "cancelled", at))
}

/// Appends the terminal publication recipe for one dropped queued turn to a transaction outcome.
///
/// The ordinary settlement path publishes `turn.upsert`, then `display.ops`, then `usage.updated`.
/// This transaction form uses the same order and counter moves, while the collection `turns` bump is
/// shared by the whole cancel commit instead of being advanced once per dropped row.
pub(crate) fn append_terminal_turn_outcome(
    outcome: &mut store::CommitOutcome,
    store: &SessionStore,
    state: &SessionState,
    session_id: &str,
    turn_id: &str,
    ops: Vec<Value>,
) {
    let Some(turn) = state.turn(turn_id) else {
        return;
    };

    let key = turn_key(session_id, turn_id);
    let thread_id = turn.record.thread_id.clone();
    let row = turn.row();
    let usage_patch = read::usage_patch_of(state, turn_id, &store.hub);
    let turns_resource = ("turns".to_owned(), Some(session_id.to_owned()));

    if !outcome.bumps.contains(&turns_resource) {
        outcome.bumps.push(turns_resource);
    }

    outcome.events.push(store::HubEmit {
        kind: "turn.upsert".to_owned(),
        targets: turn_resources(session_id, turn_id),
        thread_id: thread_id.clone(),
        turn_id: Some(turn_id.to_owned()),
        payload: json!({ "turn": row }),
        ops: Vec::new(),
    });

    // `turn.upsert` addresses all three fold counters as well as the collection.
    for resource in ["turn", "turn_display", "turn_events"] {
        outcome.bumps.push((resource.to_owned(), Some(key.clone())));
    }

    if !ops.is_empty() {
        // The display frame follows the row and moves the three fold counters a second time, just
        // like `publish_display_ops` in the ordinary settlement path.
        for resource in ["turn", "turn_display", "turn_events"] {
            outcome.bumps.push((resource.to_owned(), Some(key.clone())));
        }

        outcome.events.push(store::HubEmit {
            kind: "display.ops".to_owned(),
            targets: vec![("turn_display".to_owned(), Some(key.clone()))],
            thread_id: thread_id.clone(),
            turn_id: Some(turn_id.to_owned()),
            payload: json!({ "turn_id": turn_id }),
            ops,
        });
    }

    if let Some(patch) = usage_patch {
        outcome
            .bumps
            .push(("usage".to_owned(), Some(session_id.to_owned())));
        outcome.events.push(store::HubEmit {
            kind: "usage.updated".to_owned(),
            targets: vec![("usage".to_owned(), Some(session_id.to_owned()))],
            thread_id,
            turn_id: Some(turn_id.to_owned()),
            payload: json!({ "usage_patch": patch, "turn_id": turn_id }),
            ops: Vec::new(),
        });
    }
}

/// Publishes one display frame after moving the three turn-fold counters exactly once. The
/// terminal publisher calls this immediately after `turn.upsert`; the event recorder calls it after
/// `run.event`. As in `api-events.ts`, the frame reports the display counter while the owning turn
/// and event counters move beside it.
fn publish_display_ops(
    store: &SessionStore,
    session_id: &str,
    turn_id: &str,
    thread_id: Option<&str>,
    ops: Vec<Value>,
) {
    // `publishViewOps` is silent for an empty op list; an empty frame would otherwise bump all
    // three fold counters without carrying any display mutation.
    if ops.is_empty() {
        return;
    }

    let key = turn_key(session_id, turn_id);

    let _ = store.hub.bump("turn", Some(&key));
    let _ = store.hub.bump("turn_display", Some(&key));
    let _ = store.hub.bump("turn_events", Some(&key));

    let _ = store.hub.publish_with_ops(
        "display.ops",
        &[crate::events::ResourceRef::new("turn_display", Some(key))],
        Some(session_id),
        thread_id,
        Some(turn_id),
        json!({ "turn_id": turn_id }),
        ops,
    );
}

/// Publishes the two frames one recorded event produces (`run.event` for the raw stream,
/// `display.ops` for the compact board). Raw traffic is revision-neutral; `display.ops` moves the
/// three turn-fold counters exactly once.
#[allow(clippy::too_many_arguments)]
fn publish_event_frames(
    store: &SessionStore,
    session_id: &str,
    turn_id: &str,
    thread_id: Option<&str>,
    row: Value,
    ops: Vec<Value>,
    inner: &mut StoreInner,
) {
    let _ = inner;

    // `run.event` is opt-in raw traffic and moves NO counter (`stream/protocol.ts`
    // `HARNESS_WS_KIND_RESOURCES`). The following display publication owns the fold revision.
    let _ = store.hub.publish(
        "run.event",
        &[],
        Some(session_id),
        thread_id,
        Some(turn_id),
        row,
    );

    // `display.ops` moves the turn/display/event fold counters once after the raw event frame and
    // reports the resulting display revision (`api.ts:1445-1464`).
    publish_display_ops(store, session_id, turn_id, thread_id, ops);
}

/// `sessions.ts:7104-7144` `addUsage`: the running tally of two provider reports. `cached` stays
/// absent unless BOTH sides reported one, because "not reported" and "reported zero" are different
/// facts (`types/index.ts:227-230`).
#[must_use]
pub fn add_usage(
    prior: Option<&contract::HarnessUsage>,
    next: &contract::HarnessUsage,
) -> contract::HarnessUsage {
    let prior = prior.cloned().unwrap_or(contract::HarnessUsage {
        input: 0,
        output: 0,
        total: 0,
        cached: None,
    });

    contract::HarnessUsage {
        input: prior.input + next.input,
        output: prior.output + next.output,
        total: prior.total + next.total,
        cached: match (prior.cached, next.cached) {
            (Some(prior), Some(next)) => Some(prior + next),
            (prior, None) => prior,
            (None, next) => next,
        },
    }
}

/// `noteInvocationThread` (`sessions.ts:7738-7747`): an invocation already mapped is left alone,
/// because ids are unique and never reused.
fn note_invocation_thread(state: &mut SessionState, invocation_id: &str) {
    let mut map = state.record.invocation_threads.clone().unwrap_or_default();

    if map.contains_key(invocation_id) {
        return;
    }

    for thread in state.threads.values() {
        if thread.invocation_id.as_deref() == Some(invocation_id) {
            map.insert(invocation_id.to_string(), thread.id.clone());

            break;
        }
    }

    state.record.invocation_threads = Some(map);
}

/// `turnKey`-scoped resources of one turn (`api.ts:1011-1019`): the three turn kinds are folds of
/// one record, and the collection counter moves with them.
#[must_use]
pub(crate) fn turn_resources(session_id: &str, turn_id: &str) -> Vec<(String, Option<String>)> {
    let key = turn_key(session_id, turn_id);

    vec![
        ("turn".to_string(), Some(key.clone())),
        ("turn_display".to_string(), Some(key.clone())),
        ("turn_events".to_string(), Some(key)),
        ("turns".to_string(), Some(session_id.to_string())),
    ]
}

/// `normalizeThreadId` (`sessions.ts:6342-6350`): a non-string or blank value is a 400 BEFORE any
/// mutation; an unknown id is a 404, which the caller answers.
pub(crate) fn normalize_thread_id(value: Option<&str>) -> Result<Option<String>, ApiError> {
    let Some(raw) = value else {
        return Ok(None);
    };

    let trimmed = raw.trim();

    if trimmed.is_empty() {
        return Err(ApiError::bad_request(THREAD_ID_SHAPE_MESSAGE));
    }

    Ok(Some(trimmed.to_string()))
}

/// The queued turn record (`sessions.ts:5926-5942`): `queued`, no `startedAt`, empty event arrays,
/// and BOTH optional lists omitted when empty so a plain task keeps the historical shape.
#[must_use]
#[allow(clippy::too_many_arguments)]
fn build_queued_turn(
    id: &str,
    index: u64,
    prompt: &str,
    thread_id: Option<&str>,
    thread_label: Option<&str>,
    references: &[contract::AgentResultReference],
    attachments: &[contract::HarnessAttachment],
    now: u64,
) -> SessionTurn {
    SessionTurn {
        id: id.to_string(),
        index,
        prompt: prompt.to_string(),
        thread_id: thread_id.map(str::to_string),
        thread_label: thread_label.map(str::to_string),
        // A QUEUED turn carries no lane: the lane is read when the turn STARTS
        // (`sessions.ts:8871-8874`), so a task that sat in the backlog across a compaction starts on
        // the lane that is current when it is claimed, not on the one that was current when it was
        // submitted. A turn refused before it started is the exception and copies the lane it was
        // handed (`:6727-6774`).
        lane: None,
        references: (!references.is_empty()).then(|| references.to_vec()),
        attachments: (!attachments.is_empty()).then(|| attachments.to_vec()),
        status: "queued".to_string(),
        started_at: None,
        updated_at: now,
        events: Vec::new(),
        event_times: Some(Vec::new()),
        usage: None,
        steers: None,
        steer_texts: None,
        extra: serde_json::Map::new(),
    }
}

/// `normalizeReferences` + `bindReference` (`sessions.ts:5155-5220`, `:5601-5673`), ported to the
/// turn-level binding this stage can honour: a reference names a PRIOR turn, and the result-block
/// label resolution belongs to the projector (T4), which is why a label that names no block is not
/// refused here.
///
/// Refusals, verbatim: an unknown turn, a forward reference, and the 16-reference cap.
pub(crate) fn bind_references(
    state: &SessionState,
    turn_index: u64,
    references: Option<&[contract::AgentResultReference]>,
) -> Result<Vec<contract::AgentResultReference>, ApiError> {
    let Some(references) = references else {
        return Ok(Vec::new());
    };

    let mut bound: Vec<contract::AgentResultReference> = Vec::with_capacity(references.len());

    for reference in references {
        let target = state
            .turns
            .get(&reference.turn_id)
            .map(|turn| turn.record.clone())
            .ok_or_else(|| {
                ApiError::bad_request(format!(
                    "Referenced turn \"{}\" does not exist in this session.",
                    reference.turn_id
                ))
            })?;

        // A reference is always BACKWARD (`sessions.ts:5616-5621`); this also makes a queued target
        // safe, because the target precedes the pump head that will expand it.
        if target.index >= turn_index {
            return Err(ApiError::bad_request(format!(
                "A reference must target an earlier block; turn \"{}\" is not earlier than this task.",
                target.id
            )));
        }

        // A terminal target resolves at EXECUTION in TS; a running/queued one keeps the caller's
        // binding (`:5625-5631`), and the same rule holds here.
        bound.push(reference.clone());
    }

    // The retired 16-reference admission cap (`result_references`) was removed by the
    // unrestricted-admission wave: every reference the caller names is bound (each still has to
    // pass the label grammar and target lookup above), and the published `result_references`
    // limit is the JS-safe sentinel.

    Ok(bound)
}

/// `steerIntoThread`'s audit half (`sessions.ts:6420-6503`).
///
/// The steer lands on the turn that OWNS the running conversation: a focused submit adds no turn
/// record, so the response names the owning one and its event log is where the steered text appears.
/// The ring is bounded at 64 entries; the TEXT archive is unbounded, because an accepted submit is
/// the user's own data (`:6448-6472`).
impl SessionStore {
    pub(crate) fn steer_into_thread(
        &self,
        state: &mut SessionState,
        thread_id: &str,
        input: &str,
        references: Option<&[contract::AgentResultReference]>,
        at: u64,
        run_options: Option<&contract::RunOptions>,
    ) -> Result<Option<TaskReceipt>, ApiError> {
        let Some(sender) = state.steer_tx.get(thread_id).cloned() else {
            return Ok(None);
        };

        let owning = Self::owning_turn_of(state, thread_id);

        let Some(owning_turn_id) = owning else {
            // A run with no recorded owning turn cannot report what accepted the guidance.
            return Err(ApiError::conflict(format!(
                "Thread \"{thread_id}\" is running but no recorded turn owns it; stop it before submitting."
            )));
        };

        let submit_id = ids::new_id();
        let references = references.map(|references| references.to_vec());
        // The session id is taken FIRST: `turn` is a mutable borrow of `state.turns`, and the announce
        // step below needs `state.record` — the borrow checker cannot see that the two are disjoint.
        let session_id = state.record.id.clone();

        // Attribute the steer to the conversation it actually reached; a steer into the owner's own
        // thread omits the field, keeping the pre-T12b wire shape (`:6434-6440`).
        let attributed = state
            .turns
            .get(&owning_turn_id)
            .and_then(|owner| owner.record.thread_id.clone())
            .filter(|owner_thread| owner_thread != thread_id);

        // The live run reads its carrier from the owning turn for subsequent lifecycle callbacks.
        // Preserve the exact prior extension value (including absence) so a closed send can roll the
        // optimistic snapshot back without disturbing the legacy snake_case alias.
        let previous_run_options = state.turns.get(&owning_turn_id).and_then(|owner| {
            owner
                .record
                .extra
                .get(crate::run_options::EXTRA_RUN_OPTIONS)
                .cloned()
        });

        // Attach B before registration/send so a fast receiver that drains immediately still sees
        // the accepted steer's snapshot. The send-failure arm below restores A transactionally.
        if let Some(options) = run_options
            && let Some(turn) = state.turns.get_mut(&owning_turn_id)
        {
            crate::run_options::attach(&mut turn.record, Some(options));
        }

        // Assigned inside the borrow block below: the row a steer announces IS the owning turn's row
        // after the steer landed, and `turn.row()` needs the mutable turn borrow.
        let row: Value;

        {
            let Some(turn) = state.turns.get_mut(&owning_turn_id) else {
                return Ok(None);
            };

            let record = store::steer_record(
                submit_id.clone(),
                at,
                input.to_owned(),
                attributed.clone(),
                references.clone(),
            );

            let mut ring = turn.record.steers.clone().unwrap_or_default();
            ring.push(record);

            while ring.len() > crate::contract::MAX_STEER_RECORDS {
                ring.remove(0);
            }

            turn.record.steers = Some(ring);

            let mut archive = turn.record.steer_texts.clone().unwrap_or_default();
            archive.push(json!({
                "id": submit_id,
                "at": at,
                "prompt": input,
                "threadId": attributed,
            }));
            turn.record.steer_texts = Some(archive);

            turn.record.updated_at = at;

            // The row is read under the same borrow, before the session's own `updatedAt` moves.
            row = turn.row();
        }

        state.record.updated_at = at;

        // Register the complete per-submission marker BEFORE releasing the text. The receiver may
        // drain immediately after `send`, so registering afterwards loses the fast-drain race. The
        // marker is present for optionless steers as well; this is what keeps identical texts in
        // arrival order instead of letting a later snapshot cover both of them.
        crate::run_options::register_steer(&session_id, thread_id, input, run_options);

        // Deliver the text. A closed channel means the run settled between the check and the send,
        // and the submit then becomes a queued continuation like any other (`:6377-6378`). The send
        // did not release this text, so remove exactly the marker just appended.
        if sender.send(input.to_owned()).is_err() {
            // Ownership never moved to B: restore the old owner's exact carrier before either
            // caller applies B to its queued turn or durable mailbox fallback.
            if let Some(turn) = state.turns.get_mut(&owning_turn_id) {
                if let Some(previous) = previous_run_options {
                    turn.record
                        .extra
                        .insert(crate::run_options::EXTRA_RUN_OPTIONS.to_owned(), previous);
                } else {
                    turn.record
                        .extra
                        .remove(crate::run_options::EXTRA_RUN_OPTIONS);
                }
            }

            // The failed send did not release this text, so discard exactly its FIFO marker.
            crate::run_options::remove_steer_options(&session_id, thread_id, input);
            return Ok(None);
        }

        // W5b-i — the steer wakes the parked run: TS's `markRunDirty` releases EVERY parked
        // gate on a steer (`harness.ts:11568-11574`), and this crate's steer rides a plain
        // channel with no waiter of its own. The wake key is the conversation's scheduler
        // identity (`thread:<id>`, the spelling the run registers under — `turn.rs`
        // `agent_key`); an unknown key is a no-op, so a steer into a run that already
        // settled changes nothing. The channel still carries the text: this is a
        // notification, and the run re-reads it at its next head drain.
        self.scheduler.wake().wake(&format!("thread:{thread_id}"));

        // The session counter moves BEFORE the frame that reports it (`api-events.ts:302-306`), and the
        // receipt carries the same figure the frame printed.
        let session_revision = self.hub.bump("session", Some(&session_id));

        store::publish(
            &self.hub,
            "turn.upsert",
            &[(
                "turn".to_string(),
                Some(turn_key(&session_id, &owning_turn_id)),
            )],
            Some(&session_id),
            Some(thread_id),
            Some(&owning_turn_id),
            json!({ "turn": row }),
            Vec::new(),
        );

        Ok(Some(receipt(
            &session_id,
            &owning_turn_id,
            contract::SessionTurnStatus::Running,
            Some(thread_id),
            Some(thread_id),
            None,
            session_revision,
            at,
        )))
    }

    /// `owningTurnOf` (`sessions.ts:6510-6539`): the recorded turn that owns a running
    /// conversation - its own lane, an ancestor lane's turn, else the newest running turn.
    #[must_use]
    pub(crate) fn owning_turn_of(state: &SessionState, thread_id: &str) -> Option<String> {
        if let Some(turn_id) = state
            .lanes
            .get(thread_id)
            .and_then(|lane| lane.active_turn.clone())
        {
            return Some(turn_id);
        }

        // The owner chain: a delegated child runs inside its parent's turn.
        let mut seen = vec![thread_id.to_string()];
        let mut current = state
            .threads
            .get(thread_id)
            .and_then(|thread| thread.owner_thread_id.clone());

        while let Some(owner) = current {
            if seen.contains(&owner) {
                break;
            }

            seen.push(owner.clone());

            if let Some(turn_id) = state
                .lanes
                .get(&owner)
                .and_then(|lane| lane.active_turn.clone())
            {
                return Some(turn_id);
            }

            current = state
                .threads
                .get(&owner)
                .and_then(|thread| thread.owner_thread_id.clone());
        }

        state
            .turns_in_index_order(false)
            .into_iter()
            .filter(|turn| turn.record.status == "running")
            .rfind(|turn| turn.record.thread_id.as_deref() == Some(thread_id))
            .or_else(|| {
                state
                    .turns_in_index_order(false)
                    .into_iter()
                    .rfind(|turn| turn.record.status == "running")
            })
            .map(|turn| turn.record.id.clone())
    }
}

// The `start` frame's invocation identity is `contract::HarnessThread`; the recorder destructures it
// directly (`record_event`), and the session-level join lives in `note_invocation_thread`.

#[cfg(test)]
mod lifecycle_tests {
    use super::*;

    #[tokio::test]
    async fn removed_session_cleanup_is_idempotent_and_empties_both_tables() {
        let session_id = "lifecycle-delete-cleanup-session";
        let turn_id = "lifecycle-delete-cleanup-turn";
        let epoch = session_epoch(session_id);
        let (sender, mut receiver) = mpsc::unbounded_channel();

        install_delegation_waiter(
            session_id,
            epoch,
            turn_id,
            "lifecycle-delete-invocation",
            sender,
        );
        install_action_release(
            session_id,
            epoch,
            turn_id,
            Arc::new(|| vec!["request-id".to_owned()]),
        );

        cleanup_removed_session(session_id, Some(epoch), &[turn_id.to_owned()]);

        assert_eq!(receiver.recv().await, Some(None));
        assert!(!waiter_lock().contains_key(turn_id));
        assert!(!door_lock().contains_key(turn_id));

        // A second delete/settle cleanup has nothing left to notify or remove.
        cleanup_removed_session(session_id, Some(epoch), &[turn_id.to_owned()]);
        assert!(!waiter_lock().contains_key(turn_id));
        assert!(!door_lock().contains_key(turn_id));
        retire_session_epoch(session_id);
    }

    #[tokio::test]
    async fn stale_cleanup_cannot_evict_a_recreated_turn_registration() {
        let session_id = "lifecycle-stale-cleanup-session";
        let turn_id = "lifecycle-stale-cleanup-turn";
        let old_epoch = session_epoch(session_id);
        let (old_sender, _old_receiver) = mpsc::unbounded_channel();
        let old_waiter = install_delegation_waiter(
            session_id,
            old_epoch,
            turn_id,
            "lifecycle-old-invocation",
            old_sender,
        );
        let old_door =
            install_action_release(session_id, old_epoch, turn_id, Arc::new(Vec::<String>::new));

        // Recreate the same session id: the next admission receives a different epoch even though
        // the string key and turn id are identical.
        retire_session_epoch(session_id);
        let new_epoch = session_epoch(session_id);
        assert_ne!(old_epoch, new_epoch);

        let (new_sender, mut new_receiver) = mpsc::unbounded_channel();
        install_delegation_waiter(
            session_id,
            new_epoch,
            turn_id,
            "lifecycle-new-invocation",
            new_sender,
        );
        install_action_release(session_id, new_epoch, turn_id, Arc::new(Vec::<String>::new));

        cleanup_run_releases(
            session_id,
            old_epoch,
            turn_id,
            old_door,
            Some(old_waiter),
            "lifecycle-old-invocation",
            None,
        );

        assert!(waiter_lock().get(turn_id).is_some_and(|entry| {
            entry.epoch == new_epoch && entry.invocation_id.as_str() == "lifecycle-new-invocation"
        }));
        assert!(
            door_lock()
                .get(turn_id)
                .is_some_and(|entry| entry.epoch == new_epoch)
        );
        assert!(new_receiver.try_recv().is_err());

        cleanup_session_releases(session_id, Some(new_epoch));
        assert_eq!(new_receiver.recv().await, Some(None));
        assert!(!waiter_lock().contains_key(turn_id));
        assert!(!door_lock().contains_key(turn_id));
        retire_session_epoch(session_id);
    }
}
