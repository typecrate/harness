//! The turn engine: one submitted prompt driven to a terminal outcome.
//!
//! TypeScript origins
//! ------------------
//!   * `core/agent.ts` - the retry policy (one initial attempt plus `DEFAULT_MAX_RETRIES`
//!     = 10, a doubling wait of `DEFAULT_RETRY_BASE_DELAY_MS * 2^(attempt-1)`, the abort
//!     boundaries, and the rule that the LAST attempt's own error is the answer
//!     (`agent.ts:626-669`));
//!   * `runAgentCore`, `harness.ts:12565-12987` - the model-request loop, the
//!     `attempt_commit` boundaries, the exhaustion sentence, and the transcript rollback on
//!     every failure (`brain.messages.splice(commitIndex)`);
//!     DATED 2026-11-15: that rollback is the rule the TypeScript source of truth USED to
//!     follow, and it is the one fact in this header that no longer matches it. The upstream
//!     package changed it the same day (see rule 2 below, and
//!     upstream issue 0036, now closed).
//!   * `launchToolCall`, `harness.ts:13258-13850` - the launch round: the `tool.before`
//!     hook, the `tool_call` frame, the gate order, the mode precedence, the sync-group
//!     join, and the scheduler hand-off;
//!   * `deliverTask`, `harness.ts:12517-12872` - the tool-result projection this module
//!     mirrors (`outcome` decides `isError`, the span is reported only for a call that
//!     EXECUTED);
//!   * `projectTranscript`, `harness.ts:12150-12292` - the request pairing: one tool
//!     message per call, real result, pending placeholder, or `withheld` placeholder;
//!   * `core/message-id.ts` - the stable `messageId` minted at every canonical creation
//!     point (`assignMessageId`) and backfilled on read (`createMessageIdAllocator`);
//!   * `core/agent.ts:476-526` - the request copy (`withIncluded` + `withoutWithheldReasoning`)
//!     the projection runs on every emitted entry.
//!
//! THE TWO COMMIT RULES THAT MATTER MOST
//! -------------------------------------
//!   1. **A failed attempt is discarded, a successful request is committed.** Every delta
//!      streamed since the previous boundary belongs to the attempt that produced it, so a
//!      `retry` means "delete what you showed me", and `attempt_commit` means "keep it".
//!      This engine emits `attempt_commit` at exactly the places TS does: after a tool round
//!      (because no `done` follows it), and after a text response that is superseded by
//!      steering instead of being reported as `done`. An ordinary answer needs NO boundary:
//!      its `done` closes the window.
//!   2. **A run that does not succeed leaves the transcript exactly as it found it.** The
//!      returned [`TurnOutcome::messages`] on a failure or a cancellation is the ORIGINAL
//!      transcript, because the store REPLACES the conversation's messages with whatever
//!      comes back (`turns.rs:1510-1534`) - a half-committed failed turn would otherwise
//!      replay a tool call the provider never completed.
//!
//!      DATED 2026-11-15 - TRUE OF THIS CRATE, NO LONGER TRUE OF THE TYPESCRIPT SOURCE.
//!      `packages/underload/harness` changed this rule on 2026-11-15 (issue 0036, now closed):
//!      a run that does not conclude AND owns a conversation now RETAINS its committed turns, and
//!      a tool call left without an answer is closed with one synthesized interrupted tool result
//!      instead of being spliced away with the rest of the tail. Only a branch / ephemeral run -
//!      one that owns no conversation - still rolls back there.
//!
//!      THIS CRATE STILL IMPLEMENTS THE ROLLBACK ABOVE AND HAS NO `inactive` MODEL: both terminal
//!      arms of `AgentExecutor::run` hand back the untouched transcript, the store treats an empty
//!      `messages` vector as "the executor changed nothing", and a thread record carries no
//!      soft-delete flag and no thread-level stop cause. So a reader who takes these two rules as
//!      the current TypeScript contract is wrong; the divergence, and exactly what remains
//!      unported, is recorded in the dated section of this crate's `knowledge.md`.
//!
//! TOOL EXECUTION IS CONCURRENT THROUGH THE SCHEDULER (W5b-i)
//! ----------------------------------------------------------
//! Every launched call — sync and async alike — is scheduled on the store's
//! [`crate::scheduler::TaskScheduler`] (scope = this run's turn id) and settles through
//! this run's private delivery channel; the round's `tool_call` frames are emitted at
//! launch and the `tool_result` frames when the head drain commits them. The sync group
//! (`harness.ts:8187-8198`) batches one message's sync calls into ONE follow-up request
//! (`settleWindow` `:17433-17438` + the batch gate `:18284-18307`); an async call joins no
//! group, and a tool-free turn with pending work emits `done{pending}` and PARKS
//! (`waitForWork` `:17375-17387`, `:18179-18202`) instead of returning. The parked run is
//! woken by its notify (a completion, a steer, the board's `on_wake`), never by a second
//! turn: the lane single-flight in `store/turns.rs` is untouched, and background tasks
//! communicate only through the delivery channel.
//!
//! DELIVERED DIVERGENCES (each documented where it lives):
//!   * the launch gates (unknown tool, capability, deployment switch, session switch +
//!     capped set) run inside `tools::mod`'s dispatch — the same order TS states, reached
//!     through the scheduled body — and the argument parse stays BEFORE them (TS parses
//!     after its gates; this order is the pre-existing one and its pins are pinned);
//!   * no run tool-scope exists in this crate (delegation is W7), so TS's scope gate has
//!     no row here;
//!   * the lone-`delegate` sync refinement (step 3 of the mode precedence,
//!     `harness.ts:13436-13440`) is a documented stub — `delegate` is not registered yet;
//!   * the inclusion skip-filter IS wired (W12a): `request_messages` skips `included: false`
//!     entries, strips reasoning on `reasoningIncluded: false`, and routes a switched-off
//!     result to the `withheld` placeholder (`harness.ts:12235-12247`);
//!   * the actionRequest question hold (`harness.ts:17389-17424`) IS wired (T28/W14a): the
//!     loop head re-parks while the run's `ActionHost` reports an unsettled question
//!     (`owns_unsettled_question`, the store-side read the W5b-i note asked for).

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use futures_util::future::BoxFuture;
use serde_json::{Value, json};
use tokio::sync::{Notify, mpsc};
use tokio_util::sync::CancellationToken;

use crate::contract::{
    HarnessAssistantMessage, HarnessErrorInfo, HarnessEvent, HarnessMessage, HarnessStopReason,
    HarnessThread, HarnessToolCall, HarnessToolOutcome, HarnessUsage, MessageRole, ToolCall,
    ToolDecl, TurnOutcome,
};
use crate::core_pruning::{ContextTokenAnchor, anchor_from_usage, transcript_chars};
use crate::plugin::event::{
    AsyncLifecycle, LifecycleEvent, Payload, PendingTool, RunLifecycle, ToolAfterPayload,
    ToolBeforePayload, TurnAfterPayload, TurnDecision,
};
use crate::plugin::hooks::ModelRound;
use crate::ports::{ToolExecCtx, TurnExecutor, TurnInput};
use crate::scheduler::{ScheduledTask, ScheduledTaskStatus, TaskAborted};
use crate::transport::{OpenAiClient, StreamEvent, TransportError};

/// `agent.ts:211` `DEFAULT_MAX_RETRIES` - retries AFTER the initial attempt.
pub const MAX_RETRIES: u64 = 10;
/// `agent.ts:212` `DEFAULT_RETRY_BASE_DELAY_MS`.
pub const RETRY_BASE_DELAY_MS: u64 = 1_000;
/// `harness.ts` `DEFAULT_MAX_ITERATIONS`, the OPTIONAL runaway guard: `u64::MAX` means
/// NO LIMIT, which is the library default and what the store hands in
/// (`PRESET_MAX_ITERATIONS`, also uncapped). A host that names a finite count opts back in.
pub const DEFAULT_MAX_ITERATIONS: u64 = u64::MAX;
/// The agent name a Rust turn reports. TypeScript names the ENTRY agent; the
/// [`TurnInput`] seam carries no agent name, so the turn's own root flow answers for the
/// primary agent (`knowledge.md`, "the agent-name seam").
pub const PRIMARY_AGENT: &str = "primary";

/// The bounded yield-drain after a launch round (`settleWindow`, `harness.ts:17433-17438`):
/// 256 passes, no timer. A body that settles without real I/O finishes in the same round;
/// a genuinely waiting one stays pending and the run continues with placeholders.
const SETTLE_WINDOW_PASSES: u32 = 256;

/// The turn executor the store holds behind `Arc<dyn TurnExecutor>`.
#[derive(Clone, Copy, Debug)]
pub struct AgentExecutor {
    max_retries: u32,
    retry_delay_ms: u64,
}

impl Default for AgentExecutor {
    fn default() -> Self {
        Self {
            max_retries: MAX_RETRIES as u32,
            retry_delay_ms: RETRY_BASE_DELAY_MS,
        }
    }
}

impl AgentExecutor {
    /// A shared executor with the historical 10 retries / 1000 ms defaults.
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Builds the production executor from the already-parsed server retry settings.
    #[must_use]
    pub fn with_retry_policy(max_retries: u32, retry_delay_ms: u64) -> Arc<Self> {
        Arc::new(Self {
            max_retries,
            retry_delay_ms,
        })
    }
}

impl TurnExecutor for AgentExecutor {
    /// Runs one turn to its terminal outcome, emitting every progress event through
    /// [`TurnInput::emit`] as it happens.
    fn run(&self, input: TurnInput) -> BoxFuture<'static, TurnOutcome> {
        Box::pin(run_turn(
            input,
            u64::from(self.max_retries),
            self.retry_delay_ms,
        ))
    }

    fn supports_model_round_hooks(&self) -> bool {
        true
    }
}

/// One SETTLED task's delivery into the run: the classification `deliverTask` computes at
/// settle time, so the head drain only projects it. `duration_ms` is the elapsed reading
/// for the shapes that have no outcome of their own (`harness.ts:12570`).
struct Delivery {
    call: HarnessToolCall,
    kind: DeliveryKind,
    duration_ms: u64,
}

/// The three honest shapes of a settled call (`deliverTask`'s classification,
/// `harness.ts:12572-12668`). Boxed because the outcome variant dwarfs the others
/// (232 bytes vs 24), and every delivery sits in an unbounded channel queue.
enum DeliveryKind {
    /// The body returned; the outcome carries the content, media and span the sequential
    /// path committed.
    Result(Box<crate::ports::ToolExecOutcome>),
    /// The body failed (a payload-less failure stays a failure — `failed` is independent
    /// of the payload, `scheduler.ts:58-62`).
    Failed(String),
    /// `toolCancel` released it: an expected control outcome, error-SHAPED but
    /// `cancelled` (`harness.ts:12587-12591`).
    Cancelled,
    /// NEVER EXECUTED (`immediateResult` with `outcome: 'rejected'`, `harness.ts:13176`):
    /// the explanation is the content, the outcome records `rejected`, and no span is
    /// reported. The W5b-ii control intercept answers with this shape (an unknown or
    /// foreign `toolCancel` address); the pre-existing inline parse-error path keeps the
    /// `Result(ok: false)` shape its pins were written against.
    Rejected(String),
}

/// The completed error payload of a delivery, if it has one. A cancellation-only delivery has no
/// such payload and therefore remains a genuine cancellation. Empty error strings do not count as
/// completed failures; every other error text—including host and transport/policy wording—does.
fn completed_error_message(kind: &DeliveryKind) -> Option<String> {
    match kind {
        DeliveryKind::Result(outcome) => {
            outcome.error.clone().filter(|message| !message.is_empty())
        }
        // A launch aborted before its body started is the scheduler's genuine cancellation marker,
        // not a completed tool error. Do not let its stand-in sentence become a run failure.
        DeliveryKind::Failed(message) if message == &crate::scheduler::TaskAborted.to_string() => {
            None
        }
        DeliveryKind::Failed(message) | DeliveryKind::Rejected(message) => {
            (!message.is_empty()).then(|| message.clone())
        }
        DeliveryKind::Cancelled => None,
    }
}

/// The failure text of a failed delivery: the stored payload when it is a `String`, the
/// abort stand-in's own sentence when it is a [`TaskAborted`], and an honest "no payload"
/// sentence otherwise (`toErrorInfo`'s totality, without the reflection TS gets free).
fn failure_text(task: &ScheduledTask) -> String {
    let stored = task.stored_error();

    if let Some(text) = stored
        .as_ref()
        .and_then(|error| error.downcast_ref::<String>().cloned())
    {
        return text;
    }

    if stored.is_some_and(|error| error.is::<TaskAborted>()) {
        return TaskAborted.to_string();
    }

    "The tool call failed without a reported error.".to_owned()
}

// ---------------------------------------------------------------------------
// THE OWED-DELIVERIES REGISTER (issue 0019, `harness.ts:12874-13168`)
// ---------------------------------------------------------------------------
//
// A `delegate` call promises its caller an ACCOUNT of the child. Four doors drop that
// fulfilment while the ledger keeps the answer, and each of them used to end the story:
//   1. the run is CANCELLED and its head drain discards the late result
//      (`settle_delivery`'s abort guard — TS's `deliverTask` `run.aborted` guard);
//   2. the run is GONE by settle time — the delivery channel's receiver died with it
//      (the send in `on_settled` fails — TS's `!run.active` sibling);
//   3. the transcript insert itself DECLINES (the call is answered or its block is gone);
//   4. the run is ABANDONED (turn exhaustion, a throw, the cancellation exit): the scope is
//      released WITHOUT notifying, so a pending delegated result used to die on the board.
//
// A door closing does NOT mean "no further turn will happen": a background child posts the
// mailbox and wakes this conversation, the user sends the next message, or a sibling
// completion drains the queue. So the debt is recorded HERE and PAID AT THE TOP OF THE
// CONVERSATION'S NEXT TURN (after the turn-bound check, before the request — the oldest
// fact in the register is the first one this turn sees), where the result re-enters through
// the run's own history: exactly one reprinted account, and the "already answered" guard is
// what keeps a live delivery that DID land from becoming a second one.
//
// RUNTIME-ONLY, like TS's mailbox FIFOs: the process dies with an unpaid debt — the same
// AC5 window TS carries — and the durable ledger still resolves the id through `agentResult`.
//
// STATED LIMITATION (this crate's spelling of `actorKey`): TS keys the register by the
// conversation (`thread:<id>`); a THREADLESS run here keys by its turn id, which a later
// threadless turn does not share — a threadless run's debts are recorded and never paid by
// another run (the store's rollback model leaves them nothing to pay INTO either). Bound
// conversation runs are the live path.

/// One dropped account: the door facts plus the child's identity AS RECORDED AT THE DOOR.
struct OwedDebt {
    /// The scope of the run that owned the call — the child's `parentScope`.
    scope: String,
    /// The call the account belongs to: the transcript slot the tool result is owed at.
    call_id: String,
    /// The tool name, kept so the account can be re-inserted as the result of the SAME call.
    name: String,
    /// The child's invocation id (what payment addresses) and its conversation (AC1's label).
    invocation_id: String,
    thread_id: Option<String>,
}

/// Owed accounts, grouped by the owed conversation's agent key, in the order the doors
/// closed. The key is [`Run::agent_key`] (`thread:<id>`, or the turn id for a threadless
/// run — the limitation above).
static OWED_DELIVERIES: LazyLock<Mutex<HashMap<String, Vec<OwedDebt>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn owed_lock() -> std::sync::MutexGuard<'static, HashMap<String, Vec<OwedDebt>>> {
    OWED_DELIVERIES
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Records one dropped account, at the door where it dropped. Idempotent by
/// `(agent_key, call_id)`: one call can reach two doors, and one unpaid debt stays ONE
/// account (`harness.ts:12958-12962`).
fn record_owed_debt(agent_key: &str, debt: OwedDebt) {
    let mut register = owed_lock();
    let queue = register.entry(agent_key.to_owned()).or_default();

    if queue.iter().any(|entry| entry.call_id == debt.call_id) {
        return;
    }

    queue.push(debt);
}

/// Takes every debt this conversation owes, at the top of its next turn — the queue is
/// TAKEN before anything is inserted (AC2), so one debt can never be reported twice and an
/// unpayable debt is CONSUMED rather than retried forever (`agentResult` still resolves the
/// id, which is the durable half).
fn take_owed_deliveries(agent_key: &str) -> Vec<OwedDebt> {
    let mut register = owed_lock();

    register.remove(agent_key).unwrap_or_default()
}

/// Everything one live run owns, kept in one place so the abort and commit paths cannot
/// disagree about it.
struct Run<'a> {
    /// The run owns its input mutably: the steering receiver it drains lives inside it.
    input: &'a mut TurnInput,
    client: OpenAiClient,
    /// The invocation identity of this run's root flow (`types/index.ts:1733`).
    invocation: Arc<HarnessThread>,
    /// The conversation as the model has been shown it, WITHOUT the system instruction.
    history: Vec<HarnessMessage>,
    /// The transcript the store handed in: what a failed or cancelled run hands back.
    original: Vec<HarnessMessage>,
    /// A plugin stop occurs before the provider call, after the submitted prompt has entered the
    /// run history. Preserve that accepted prompt (and any canonical writer's commit) instead of
    /// rolling the run back to the pre-submit transcript.
    preserve_history_on_stop: bool,
    /// The running token tally (`TurnOutcome::usage`).
    usage: Option<HarnessUsage>,
    /// Provider-anchored estimate of the exact request sent by the previous model round.
    token_anchor: Option<ContextTokenAnchor>,
    /// Character weight of the non-overlay request base used to anchor the next model round.
    /// The exact sent request (including any overlay) is still used for anchor validation.
    pending_request_chars: f64,
    /// The attempt index and bound of the LAST successful request, which the boundary
    /// frames report.
    last_attempt: u64,
    max_attempts: u64,
    /// Configured base delay for the doubling provider retry sequence.
    retry_delay_ms: u64,
    /// Text streamed in a later turn is appended after the prompt, never merged with it.
    iteration: u64,
    /// EVERY steer text this run drained from its channel, in arrival order, whether or not the
    /// model has seen it yet.
    ///
    /// TS keeps the same list as `run.steering` - it is built by `drainThreadQueue`, appending at
    /// `harness.ts:12452`. WHY this crate hands the list back is CRATE-ONLY: a failure here rolls the
    /// transcript back to `commitIndex`, so guidance appended into it is unwound WITH it and must go
    /// to the next run rather than be silently consumed. TypeScript dropped that reason on 2026-11-15
    /// (issue 0036) - it retains the tail, the drained text survives inside it, and the queue is
    /// simply cleared (`run.steering = []`, `harness.ts:12953-12961`). A successful run's list is
    /// dropped with the run.
    delivered: Vec<String>,
    /// Parallel immutable snapshots for steering side-carrier entries. They are restored only when
    /// a failed run hands the same guidance back to the next turn.
    delivered_options: Vec<Option<crate::contract::RunOptions>>,
    /// The scheduler SCOPE of this run: the turn id, rendered. Turn ids are unique, which
    /// is the whole job TS's monotonic `runSequence` counter did (`scheduler.ts:42-44`
    /// leaves the naming to the integrator; this is this wave's answer).
    scope: String,
    /// The scheduler identity the board groups pending/wakes by: `thread:<id>` for a
    /// conversation (the store's spelling, `turns.rs:902-906`), the turn id for a
    /// threadless run. The parked-run notify registers under it.
    agent_key: String,
    /// This run's park handle: the batch gate and `waitForWork` select on it, and the
    /// store's steer path plus the board's `on_wake` release it.
    notify: Arc<Notify>,
    /// The delivery channel: every scheduled task's `on_settled` sends its classified
    /// settlement here; the loop head drains it. Unbounded, and the run keeps a sender
    /// alive so a settle can never find the channel closed mid-run.
    deliveries: mpsc::UnboundedReceiver<Delivery>,
    delivery_tx: mpsc::UnboundedSender<Delivery>,
    /// THE SYNC GROUP (`harness.ts:8187-8198`): the call ids of this run's SYNC calls that
    /// have not been delivered yet, shared with the `on_settled` closures so a settlement
    /// removes its member (`settleCompletion`). The batch gate parks while it is
    /// non-empty; an async call never joins.
    sync_group: Arc<std::sync::Mutex<Vec<String>>>,
    /// True when a delivery was committed since the last reset (`markRunDirty`'s flag):
    /// the `changedDuringRequest` fact that suppresses `done` and buys another turn
    /// (`harness.ts:18048`, `:18204-18211`).
    dirty: bool,
    /// The run's DEPTH (W7): 0 for a root run, the seed's depth for a delegated child. Flows
    /// onto every tool context (`ToolExecCtx::run_depth`), which is the figure the child's own
    /// `delegate` door reads for its depth ceiling.
    depth: u32,
    /// The agent name this run reports on its ledger row (W6): the resolved identity's name,
    /// with [`PRIMARY_AGENT`] as the unresolved fallback. Events keep reporting `PRIMARY_AGENT`
    /// (the pre-W6 spelling its pins were written against); the LEDGER carries the resolved
    /// name, because `agentManage`'s roster is keyed by it.
    agent_name: String,
    /// issue 0032's tally inputs (W6): calls that became scheduled work, calls whose outcome
    /// was processed, and the per-name counts. Projected onto the ledger row's
    /// `toolActivity` at terminalization (unfinished rows only).
    tool_calls: u64,
    tool_settled: u64,
    tool_names: std::collections::BTreeMap<String, u64>,
    /// W8 vocabulary: whether this run emitted ONE `retry` frame (`RunState.sawRetryFrame`,
    /// `harness.ts:9470`'s leg of `classifyRunStopReason`). A death AFTER a retry was offered
    /// is `retries-exhausted`; a first-attempt refusal is `api-error`.
    saw_retry: bool,
}

/// Projects one canonical run history with the executor's pairing and pending-call rules. The
/// same function backs ordinary requests and the model-round re-projection callback.
fn project_request_messages(
    history: &[HarnessMessage],
    system_instruction: &str,
    pending: &HashMap<String, u64>,
) -> Vec<HarnessMessage> {
    let mut messages: Vec<HarnessMessage> = Vec::with_capacity(history.len() + 1);

    if !history
        .first()
        .is_some_and(|message| matches!(message, HarnessMessage::System { .. }))
    {
        messages.push(HarnessMessage::System {
            content: system_instruction.to_owned(),
            // A REQUEST projection copy, and TS's `withIncluded` (`core/agent.ts:476-503`)
            // strips the id and any non-`false` flag from every one of these - which is
            // exactly the shape an unflagged entry projects to.
            included: None,
            message_id: None,
        });
    }

    // WHICH COMMITTED RESULTS ARE SWITCHED OFF, by call id (`harness.ts:12172-12184`),
    // read in ONE pass: a result is not guaranteed to sit next to the block it answers
    // (a late background answer splices back at its original position, and a host edit can
    // park one anywhere). This set is what tells the loop below two different silences
    // apart: "this call never produced a result" (pending placeholder) and "its result
    // exists and the reader switched it off" (withheld placeholder).
    let withheld_result_call_ids: HashSet<String> = history
        .iter()
        .filter_map(|message| match message {
            HarnessMessage::Tool {
                tool_call_id,
                included,
                ..
            } if *included == Some(false) => Some(tool_call_id.clone()),
            _ => None,
        })
        .collect();

    // The pending board is supplied by the caller as the same call-id/elapsed map used by
    // the ordinary request projection.
    let mut index = 0;

    while index < history.len() {
        let message = history[index].clone();

        index += 1;

        // A withheld entry skips ONLY itself (`harness.ts:12191-12194`): its neighbours
        // (including the results of a withheld tool block) are re-read by the next loop
        // iteration and answer for themselves - that is how a truncated request keeps its
        // response.
        if message.is_withheld() {
            continue;
        }

        messages.push(request_copy_of(&message));

        let tool_calls: Vec<HarnessToolCall> = match &message {
            HarnessMessage::Assistant { tool_calls, .. } if !tool_calls.is_empty() => {
                tool_calls.clone()
            }
            _ => continue,
        };

        // Consume the contiguous tool block that belongs to this assistant message,
        // keyed by call id (`harness.ts:12200-12218`). A flagged (`included: false`)
        // result is deliberately NOT collected: it must not be emitted under its own
        // content, and dropping it from this map is what routes the call to the withheld
        // placeholder below.
        let mut real_by_id: HashMap<String, HarnessMessage> = HashMap::new();

        while index < history.len() {
            let HarnessMessage::Tool {
                tool_call_id,
                included,
                ..
            } = &history[index]
            else {
                break;
            };

            if *included != Some(false) && tool_calls.iter().any(|call| &call.id == tool_call_id) {
                real_by_id.insert(tool_call_id.clone(), history[index].clone());
            }

            index += 1;
        }

        for call in &tool_calls {
            match real_by_id.get(&call.id) {
                Some(real) => messages.push(request_copy_of(real)),
                // THE RESULT WAS SWITCHED OFF (`harness.ts:12231-12248`): the slot stays -
                // an emitted `tool_calls[]` entry without a following tool message is what
                // a strict provider rejects - and the content says what actually happened,
                // so the model is never told a finished call "has not produced a result
                // yet" and re-runs it for nothing.
                None if withheld_result_call_ids.contains(&call.id) => {
                    messages.push(withheld_placeholder(&call.id, &call.name));
                }
                None => messages.push(pending_placeholder(
                    &call.id,
                    &call.name,
                    pending.get(&call.id),
                )),
            }
        }
    }

    messages
}

impl Run<'_> {
    /// The `thread` frame member: present on every event of a non-root run, and on a root
    /// run it is what lets the store stamp the invocation identity (`turns.rs:1362-1396`).
    fn thread(&self) -> HarnessThread {
        HarnessThread {
            id: self.invocation.id.clone(),
            parent_id: None,
            call_id: None,
            input: None,
            kind: None,
            branch_id: None,
        }
    }

    fn emit(&self, event: HarnessEvent) {
        (self.input.emit)(event);
    }

    /// Emits the committed assistant boundary at the executor's own model round. The pump still
    /// owns this event for custom executors, but AgentExecutor must emit it here so every tool
    /// round is reported before the next request and before terminal settlement.
    async fn emit_turn_after(&mut self, message: &HarnessMessage) -> Result<(), Failure> {
        let Some(bus) = self.input.plugin_bus.clone() else {
            return Ok(());
        };

        if !bus.has(LifecycleEvent::TurnAfter) {
            return Ok(());
        }

        let run = RunLifecycle {
            turn_id: self.input.turn_id.clone(),
            thread_id: (!self.input.thread_id.is_empty()).then(|| self.input.thread_id.clone()),
            agent: self.agent_name.clone(),
            // The store's lifecycle payload is one-based even though the executor's internal
            // `Run::depth` is zero-based; this matches the pump's existing root/child reporting.
            depth: u64::from(self.depth) + 1,
            input: self.input.prompt.clone(),
        };

        let contribution = bus
            .emit(
                LifecycleEvent::TurnAfter,
                Payload::TurnAfter(TurnAfterPayload {
                    run,
                    message: message.clone(),
                }),
            )
            .await;

        if let Some(message) = contribution.error {
            // The assistant message has already committed; a Critic transport/policy failure is
            // an API error, not a reason to roll that committed answer back.
            self.preserve_history_on_stop = true;
            return Err(Failure {
                message,
                cancelled: false,
                stop_reason: Some("remote-callback"),
            });
        }
        Ok(())
    }

    /// Folds one provider report into the running tally.
    ///
    /// The store's canonical fold is reused rather than re-derived, so the projector, the turn
    /// engine and the store's own tally can never disagree: `cached` stays absent unless BOTH
    /// sides reported one ("not reported" and "reported zero" are different facts), and a first
    /// frame that DOES report one is kept (`turns.rs:1589-1614` `addUsage`).
    fn add_usage(&mut self, usage: &HarnessUsage) {
        self.usage = Some(crate::store::turns::add_usage(self.usage.as_ref(), usage));
    }

    /// The plugin identity block every tool/async hook payload carries
    /// (`HarnessRunLifecycleContext`, `types:4339-4346`).
    fn lifecycle(&self) -> RunLifecycle {
        RunLifecycle {
            turn_id: self.input.turn_id.clone(),
            thread_id: (!self.input.thread_id.is_empty()).then(|| self.input.thread_id.clone()),
            agent: self.agent_name.clone(),
            // Lifecycle depth is one-based for Critic and other host policies; Run::depth is the
            // zero-based nesting counter used by delegation guards.
            depth: u64::from(self.depth) + 1,
            input: self.input.prompt.clone(),
        }
    }

    /// The wire pending view of THIS run's scope, in launch order
    /// (`scheduler.pendingOfScope`).
    fn pending_wire(&self) -> Vec<crate::contract::HarnessPendingTool> {
        self.input.scheduler.board.pending_of_scope(&self.scope)
    }

    /// The park (`waitForSyncBatch`/`waitForWork`, `harness.ts:11623-11649`): register the
    /// waiter FIRST, check the abort AFTER registering (the TS order that keeps an abort
    /// landing between the check and the registration from being missed), then select on
    /// the notify against the run token. A release is a NOTIFICATION: every caller
    /// re-reads the real state after this returns.
    async fn park(&self) {
        let notified = self.notify.notified();

        tokio::pin!(notified);
        notified.as_mut().enable();

        if self.input.signal.is_cancelled() {
            return;
        }

        tokio::select! {
            biased;
            () = self.input.signal.cancelled() => {}
            () = &mut notified => {}
        }
    }
}

/// One turn, start to finish.
async fn run_turn(mut input: TurnInput, max_retries: u64, retry_delay_ms: u64) -> TurnOutcome {
    // The decorator is per run: its declaration snapshot and correlation cannot leak into another
    // session or be changed by the session's live CreatedTool registry. Store-created custom
    // executors are decorated by the pump before this boundary; bare executor tests use this path too.
    input.tool_runtime = crate::remote_callback::decorate_runtime(
        input.tool_runtime.clone(),
        input.remote_callback.clone(),
        input.run_options.clone(),
    );

    // Everything the run reads after it takes the mutable borrow of its input is taken OUT
    // first: the steering receiver inside `TurnInput` has to be drained, and a `&mut` field
    // cannot coexist with the shared reads below.
    let original = input.transcript.clone();
    let model = input.provider.model.clone();
    let client = OpenAiClient::new(input.provider.clone());
    let prompt = input.prompt.clone();
    let attachments = input.attachments.clone();
    let limit = input.max_iterations;

    // The scheduler identity and scope (W5b-i): the conversation's `thread:<id>` spelling
    // when there is one, else the turn id; the scope is ALWAYS the turn id.
    let agent_key = if input.thread_id.is_empty() {
        input.turn_id.clone()
    } else {
        format!("thread:{}", input.thread_id)
    };
    let scope = input.turn_id.clone();

    // THE RESOLVED IDENTITY (W6): the store's turn claim resolves the calling thread's agent
    // (its binding, else the entry agent); an empty name is the bare-executor posture and
    // [`PRIMARY_AGENT`] stands in. Read OUT of the input before the `&mut` borrow below, and
    // the start stamp is read ONCE here so the ledger's `startedAt` and its terminal
    // `durationMs` share one instant (TS's DEFECT M1 rule).
    let agent_name = if input.agent.name.trim().is_empty() {
        PRIMARY_AGENT.to_owned()
    } else {
        input.agent.name.clone()
    };
    let agent_rank = input.agent.rank;
    // THE RUN SEED (W7): a delegated child carries its host-minted invocation id, ledger kind
    // and parent pair; a root run mints a uuid and registers `Root`, exactly as before W7. The
    // seed's depth is this run's `ToolExecCtx::run_depth`; the ancestry rides `input.agent`.
    // CLONED, not taken: the child's scope gate and its declarations filter read the seed back
    // out of the input at every request, so the run keeps its copy for the whole life of the run.
    let run_seed = input.run_seed.clone();
    let run_depth = run_seed.as_ref().map_or(0, |seed| seed.depth);
    // THE LEDGER'S CLOCK, and it is the STORE's epoch clock, not the board's monotonic
    // delivery clock: the two doors read age against `store::now_ms()`, and TS's ring is
    // `Date.now()`-based end to end (`run.startedAt` -> `ageMs`/`durationMs`).
    let started_at = crate::events::now_millis();

    // The delivery channel and the park handle: built here so `Run` owns both, and the
    // wake registry knows this run before its first event.
    let (delivery_tx, deliveries) = mpsc::unbounded_channel();
    let notify = Arc::new(Notify::new());

    input.scheduler.wake().attach(&agent_key, &notify);

    // The invocation identity this run reports on every frame. Minted once per run: the
    // store maps it to this turn and to its conversation (`turns.rs:1362-1396`). A DELEGATED
    // child's id is the one its HOST minted (the W7 identity carrier — the delegating door
    // addresses its ledger row by exactly this value).
    let invocation = Arc::new(HarnessThread {
        id: run_seed
            .as_ref()
            .map(|seed| seed.invocation_id.clone())
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string()),
        parent_id: None,
        call_id: None,
        input: Some(prompt.clone()),
        kind: None,
        branch_id: None,
    });

    let mut run = Run {
        input: &mut input,
        client,
        invocation,
        // THE CONVERSATION STARTS AS THE STORE RECORDED IT. `TurnInput::transcript` is the
        // thread's history; the prompt is appended below. A run that ignored it would answer
        // every turn as if it were the first, and the returned `messages` REPLACE the
        // conversation in the store (`turns.rs:1510-1534`), so the prior entries would simply
        // vanish.
        history: original.clone(),
        original,
        preserve_history_on_stop: false,
        usage: None,
        token_anchor: None,
        pending_request_chars: 0.0,
        last_attempt: 1,
        max_attempts: max_retries.saturating_add(1),
        retry_delay_ms,
        iteration: 0,
        delivered: Vec::new(),
        delivered_options: Vec::new(),
        scope,
        agent_key,
        notify,
        deliveries,
        delivery_tx,
        sync_group: Arc::new(std::sync::Mutex::new(Vec::new())),
        dirty: false,
        depth: run_depth,
        agent_name: agent_name.clone(),
        tool_calls: 0,
        tool_settled: 0,
        tool_names: std::collections::BTreeMap::new(),
        saw_retry: false,
    };

    // THE LEDGER REGISTRATION (W6, `registerInvocation`): the run's invocation enters the
    // session's ring at start, under the identity minted above, BEFORE anything else can read
    // the ledger (`agentManage` must be able to report this run as `running`). A DELEGATED child
    // (W7) registers under its seed's kind (`Delegation`) with the PARENT CALL's pair stamped
    // onto the row (`parentCallId`/`parentScope`) — the pair the delegation addresses its record
    // by. The bare-executor posture carries no handle, and the hook stays silent exactly like the
    // plugin-bus hooks.
    if let Some(ledger) = run.input.agent_ledger.as_ref() {
        ledger.register(&crate::ports::AgentRunStart {
            invocation_id: run.invocation.id.clone(),
            agent: agent_name.clone(),
            rank: agent_rank,
            kind: run_seed
                .as_ref()
                .map_or(crate::ports::AgentRunKind::Root, |seed| seed.kind),
            started_at,
            thread_id: (!run.input.thread_id.is_empty()).then(|| run.input.thread_id.clone()),
            parent_call_id: run_seed
                .as_ref()
                .and_then(|seed| seed.parent_call_id.clone()),
            parent_scope: run_seed.as_ref().and_then(|seed| seed.parent_scope.clone()),
        });
    }

    // W8 VOCABULARY, RUN-START HALF (`note_run_start`): the conversation's record `epoch`
    // discriminator bumps for this run and its `stopReason` CLEARS - the reason belongs to the
    // run that ended, so a stale one must not tell later readers the current work is doomed
    // (`HarnessThreadRecord.stopReason`, `types/index.ts:5160-5172`). A threadless run and a
    // bare-executor posture (no ledger handle) are no-ops.
    if let Some(ledger) = run.input.agent_ledger.as_ref() {
        ledger.note_run_start(&run.input.thread_id);
    }

    // `start` FIRST: the store's contract is that the first turn's start predates a watcher
    // attached just after submission. This is the CRATE's own ordering contract; no TypeScript line
    // anchor is restated, because the TypeScript side binds its run to the conversation elsewhere
    // (`runThreadId`, `harness.ts:13409`) rather than through this call shape.
    run.emit(HarnessEvent::Start {
        agent: PRIMARY_AGENT.to_owned(),
        model: model.clone(),
        thread: Some(HarnessThread {
            input: Some(prompt.clone()),
            ..run.thread()
        }),
    });

    // THE PROMPT. Instructions are NOT part of the conversation the store keeps; they are
    // projected onto every request (see `request_messages`). The entry enters CANONICAL state
    // here, so its `messageId` is minted against the transcript as it is BEFORE the append
    // (`assignMessageId`, `core/message-id.ts:161-171`); both flags start unflagged - only
    // `false` is stored, and nothing writes a flag on a fresh entry.
    //
    // THE APPEND GATE (`TurnInput::append_prompt`): a SUBMITTED turn is `stream()`-shaped and the
    // prompt IS the new user entry; a PREVIEW run (`core/agent.ts:67-70` - "turn() does NOT append
    // a user message") carries its whole context in `transcript` and appends nothing, so an empty
    // prompt would otherwise add a blank user entry the reference never sends.
    if run.input.append_prompt {
        let prompt_message = assign_message_id(
            HarnessMessage::User {
                content: prompt,
                attachments,
                included: None,
                message_id: None,
            },
            &run.history,
        );

        run.history.push(prompt_message);
    }

    // The tool-loop budget: TS validates `maxIterations` at construction and never clamps;
    // a Rust host that hands in 0 gets the documented library default rather than a
    // zero-iteration run that could never answer.
    let limit = if limit == 0 {
        DEFAULT_MAX_ITERATIONS
    } else {
        limit
    };

    let outcome = run.loop_body(limit, &model).await;

    // THE LEDGER TERMINALIZATION (W6, `finishInvocation`): every path out of `loop_body` is a
    // terminal transition, so the row is committed HERE — before the wake detach and before the
    // store's settle replaces the transcript. The status split is the TS one: a success records
    // the resolved answer (which may be empty) plus the answer's address and the candidate list;
    // a failure or a cancellation keeps the forensic pair (error + the last committed assistant
    // text + the committed-turn count) BEFORE the rollback erases it from the transcript the
    // store keeps.
    {
        let now = crate::events::now_millis();
        let duration_ms = now.saturating_sub(started_at);
        let tally = (
            run.tool_calls,
            run.tool_settled,
            run.tool_names
                .iter()
                .map(|(name, calls)| (name.clone(), *calls))
                .collect(),
        );

        let finished = match &outcome {
            Ok(settled) => {
                // The answer is the run's FINAL assistant message; its address is that
                // message's 0-based index within the transcript this run returns (this port's
                // spelling of "the conversation that ran it" — the committed history, system
                // instruction excluded; the documented divergence from TS's system-seed origin).
                let answer_index = settled
                    .messages
                    .iter()
                    .rposition(|message| matches!(message, HarnessMessage::Assistant { .. }));
                let answer_content = answer_index
                    .and_then(|index| match &settled.messages[index] {
                        HarnessMessage::Assistant { content, .. } => Some(content.clone()),
                        _ => None,
                    })
                    .unwrap_or_default();

                crate::ports::AgentRunOutcome {
                    status: crate::ports::AgentRunStatus::Completed,
                    content: answer_content,
                    error: None,
                    partial_content: None,
                    cancelled_at_message: None,
                    answer_message_index: answer_index.map(|index| index as u64),
                    answer_candidates: capture_answer_candidates(&settled.messages, answer_index),
                    tool_calls: tally.0,
                    tool_settled: tally.1,
                    tool_names: tally.2,
                    duration_ms,
                }
            }
            Err(failure) => {
                // The forensic read is of THIS run's committed history: the last substantive
                // assistant text it had committed, and how many assistant turns it committed at
                // all. TS's `lastSubstantiveText` (`harness.ts:17446-17467`) takes the LAST
                // assistant message with non-blank content REGARDLESS of its tool calls — a
                // message that called a tool still SAID its text, and the W7b timeout preview
                // quotes exactly that ("half an answer" beside a tool call is the preview).
                // The rollback the store performs replaces the transcript; the ledger row
                // outlives it (TS's issue-0033 rule).
                let partial = run.history.iter().rev().find_map(|message| match message {
                    HarnessMessage::Assistant { content, .. } if !content.trim().is_empty() => {
                        Some(content.clone())
                    }
                    _ => None,
                });
                let committed = run
                    .history
                    .iter()
                    .filter(|message| matches!(message, HarnessMessage::Assistant { .. }))
                    .count();

                crate::ports::AgentRunOutcome {
                    status: if failure.cancelled {
                        crate::ports::AgentRunStatus::Cancelled
                    } else {
                        crate::ports::AgentRunStatus::Failed
                    },
                    content: String::new(),
                    error: Some(failure.message.clone()),
                    partial_content: partial,
                    cancelled_at_message: (committed > 0).then_some(committed as u64),
                    answer_message_index: None,
                    answer_candidates: Vec::new(),
                    tool_calls: tally.0,
                    tool_settled: tally.1,
                    tool_names: tally.2,
                    duration_ms,
                }
            }
        };

        if let Some(ledger) = run.input.agent_ledger.as_ref() {
            ledger.finish(&run.invocation.id, finished);
        }
    }

    // W8 VOCABULARY, TERMINALIZATION HALF (`note_stop`): every non-concluded exit writes its
    // cause onto the conversation's record - the exit's own classification when it names one
    // (`turn-cap`, the provider legs), and `None` for a CANCELLED exit, which the record's status
    // classifies (`stopped` -> `user-stopped`, `paused` -> `plugin-parked`, otherwise
    // `caller-released` — `classifyRunStopReason`'s status legs). A COMPLETED run writes nothing:
    // `note_run_start` already cleared the marker, and TS's `commitRunTerminal` keeps a completed
    // conversation marker-free the same way (`applyNonConcludedTerminal`, `harness.ts:18640+`).
    if let Err(failure) = &outcome
        && let Some(ledger) = run.input.agent_ledger.as_ref()
    {
        ledger.note_stop(
            &run.input.thread_id,
            failure_stop_reason_for_ledger(failure.stop_reason),
        );
    }

    // The run is settled: it no longer parks, so the wake registry stops naming it. A
    // late `on_wake` finds no entry — the board's own wake already skips a drained agent.
    run.input
        .scheduler
        .wake()
        .detach(&run.agent_key, &run.notify);

    // THE TRACE PURGE (W7): any delegation trace this run still owns is spent — a settled run
    // has already delivered (or abandoned) every call it launched, and a late delivery is data
    // on a dead scope. The table entry dies with the run either way. The fork map (W7b) is
    // keyed by the SAME pair and dies with it the same way: a settled fork keeps its pair
    // until the run ends, and the end is this line.
    crate::tools::delegate::purge_scope(&run.scope);
    crate::tools::thread_fork::purge_fork_scope(&run.scope);

    match outcome {
        Ok(outcome) => outcome,
        Err(failure) => {
            // ABANDON BEFORE THE ROLLBACK RETURN (`harness.ts:18324`): a failed or
            // cancelled run releases its whole scope WITHOUT notifying, so a late
            // settlement can never insert into the transcript the store is about to
            // replace, and the dropped notify callbacks die with the run. Issue 0019's
            // door 4 records the debts the release drops FIRST (`harness.ts:17982`).
            run.record_owed_abandonments();
            run.input.scheduler.board.abandon_scope(&run.scope);

            // Rollback path: ordinary provider failures return the transcript this run STARTED
            // with; a plugin boundary stop instead preserves its accepted prompt and canonical
            // writes. The run reports the failure once (`runAgentCore`'s catch).
            if failure.cancelled {
                TurnOutcome {
                    usage: run.usage,
                    // A plugin stop is a cancellation with its policy reason still visible to the
                    // caller. Ordinary aborts retain the historical empty error field.
                    error: run
                        .preserve_history_on_stop
                        .then(|| failure.message.clone()),
                    cancelled: true,
                    messages: if run.preserve_history_on_stop {
                        run.history.clone()
                    } else {
                        run.original.clone()
                    },
                    stop_reason: None,
                    // A STOP discards the guidance by contract (`stopThreadState`, `harness.ts:6775-6786`:
                    // the record is marked stopped, its epoch is bumped and `state.queue.length = 0`
                    // drops the queue at :6786), but it is still REPORTED here so the store can
                    // decide — it decides not to re-queue. TypeScript keeps the same discard on a
                    // stop; what it no longer does is re-queue the drained list on a failure.
                    unused_steering: std::mem::take(&mut run.delivered),
                }
            } else {
                // The store will requeue `unused_steering`; put each option-bearing text back on
                // the same FIFO side carrier so the next run cannot lose its remote snapshot.
                run.restore_steering_options();
                run.emit(HarnessEvent::Error {
                    agent: PRIMARY_AGENT.to_owned(),
                    error: HarnessErrorInfo {
                        message: failure.message.clone(),
                    },
                    thread: Some(run.thread()),
                });

                TurnOutcome {
                    usage: run.usage,
                    error: Some(failure.message),
                    cancelled: false,
                    stop_reason: failure_stop_reason_for_outcome(failure.stop_reason),
                    messages: if run.preserve_history_on_stop {
                        // A stop decision is not a provider rollback: the accepted user prompt and
                        // explicit canonical writes have already landed in this run history.
                        run.history.clone()
                    } else {
                        run.original.clone()
                    },
                    // R5 preservation, HERE ONLY: every steer this run drained is rolled back with the
                    // transcript, so it goes back to the store in arrival order. TypeScript inverted
                    // this on 2026-11-15 (issue 0036): the tail is retained, the drained text
                    // survives inside it, and the queue is cleared instead of re-queued
                    // (`run.steering = []`, `harness.ts:12953-12961`).
                    unused_steering: std::mem::take(&mut run.delivered),
                }
            }
        }
    }
}

/// Why a run stopped without answering.
struct Failure {
    message: String,
    /// An abort is an EXPECTED control outcome, never an error row (`types/index.ts:198-215`:
    /// the classification is data, not a string match).
    cancelled: bool,
    /// W8 vocabulary: the run-stop cause this exit names (`HarnessThreadRecord.stopReason`'s
    /// member), when the exit itself knows it. `None` is a CANCELLED exit — the record's status
    /// classifies it at the write (`store/session.rs`'s `note_stop`: stopped -> `user-stopped`,
    /// paused -> `plugin-parked`, otherwise `caller-released`, mirroring
    /// `classifyRunStopReason`'s status legs, `harness.ts:9440-9460`).
    stop_reason: Option<&'static str>,
}

/// Callback failures use an internal sentinel so the legacy `TurnOutcome.stop_reason: None`
/// behavior for provider/tool-cap failures remains unchanged while callback errors still expose
/// the native `api-error` cause to the store.
fn failure_stop_reason_for_ledger(reason: Option<&'static str>) -> Option<&'static str> {
    if reason == Some("remote-callback") {
        Some("api-error")
    } else {
        reason
    }
}

fn failure_stop_reason_for_outcome(reason: Option<&'static str>) -> Option<String> {
    (reason == Some("remote-callback")).then(|| "api-error".to_owned())
}

/// W8 vocabulary: the provider-leg classification of a terminal provider death, the three legs
/// `classifyRunStopReason` reaches from its machine codes (`harness.ts:9460-9490`). A
/// fetch-level death (`TransportError::Request` — DNS, connection, an aborted socket) is the
/// NETWORK class; a death AFTER a `retry` frame was emitted is `retries-exhausted`; a
/// first-attempt refusal is `api-error`. Extracted so the pins live beside the rule.
fn provider_exit_stop_reason(network: bool, saw_retry: bool) -> &'static str {
    if network {
        "provider-network"
    } else if saw_retry {
        "retries-exhausted"
    } else {
        "api-error"
    }
}

impl Run<'_> {
    /// The model-request loop.
    ///
    /// THE DECLARATIONS ARE NOT CAPTURED HERE. [`Run::request_with_retries`] resolves them from the
    /// live ledger immediately before EVERY attempt, which is what lets a `toolRequest` executed in
    /// this same turn reach the very next provider request (and a retry of the current one) with no
    /// stale schema and no growth beyond the live set.
    ///
    /// THE HEAD (W5b-i) mirrors `runAgentCore`'s top (`harness.ts:18012-18029`): drain the
    /// mailbox (deliveries), reset dirty, then steer, then request. The post-request drain
    /// (`:18040`) is what makes `changedDuringRequest` reliable.
    async fn loop_body(&mut self, limit: u64, model: &str) -> Result<TurnOutcome, Failure> {
        loop {
            // Deliveries that landed before this turn are committed here; the reset AFTER
            // the drain keeps a real outcome visible to `changedDuringRequest`
            // (`harness.ts:18020-18024`).
            self.drain_deliveries().await?;
            self.dirty = false;

            // ABORT BOUNDARY (`harness.ts:12587`): no new model request and no tool
            // launch once the run is cancelled.
            if self.input.signal.is_cancelled() {
                return Err(Failure {
                    message: crate::store::session::CANCELLED_RUN_MESSAGE.to_owned(),
                    cancelled: true,
                    stop_reason: None,
                });
            }

            // R1 — THE QUESTION HOLD (`harness.ts:17389-17424`, the loop-head seat at
            // `:17939-17965`): a run that owns an UNSETTLED actionRequest asks its model
            // nothing until that request settles. Every wake here is a soft notification, so
            // guarding the two parks alone would let a wake that arrives between them re-project
            // the run's own open question as a `{"status":"pending"}` placeholder; parking at
            // the head makes the rule structural. The predicate guard is load-bearing: an
            // await-free round (the common shape — no host, or no open question) stays await-free
            // exactly as TS's guard keeps it, and the wait ends only on a real settlement (the
            // answer resolves the promise, the task settles, the board wakes this run) or the
            // cancellation re-check below.
            if let Some(host) = self.input.action_host.as_ref()
                && host.owns_unsettled_question(&self.input.turn_id)
            {
                while host.owns_unsettled_question(&self.input.turn_id)
                    && !self.input.signal.is_cancelled()
                {
                    self.park().await;
                }

                // The wait can end because the run was CANCELLED rather than answered, and
                // this is the abort boundary again (`harness.ts:17959-17965`): no request is
                // spent on a cancelled run.
                if self.input.signal.is_cancelled() {
                    return Err(Failure {
                        message: crate::store::session::CANCELLED_RUN_MESSAGE.to_owned(),
                        cancelled: true,
                        stop_reason: None,
                    });
                }
            }

            self.iteration += 1;

            if self.iteration > limit {
                // Exhaustion: every iteration asked for tools and never answered
                // (`harness.ts:6567-6577`). The cap stamps its cause AT THE SITE
                // (`harness.ts:17995`): exhaustion throws a plain error and never touches a
                // signal, so nothing downstream could tell `turn-cap` apart from a provider
                // failure except the site that raised it.
                return Err(Failure {
                    message: format!(
                        "Agent \"{PRIMARY_AGENT}\" requested tools more than {limit} times without answering."
                    ),
                    cancelled: false,
                    stop_reason: Some("turn-cap"),
                });
            }

            // Issue 0019: an account the caller was owed and a door dropped is paid HERE —
            // after the turn-bound check (an exhausted run throws WITHOUT paying; the debts
            // stay in the register for the conversation's next turn) and before the request,
            // so the oldest fact in the register is the first one this turn sees and the
            // model can answer the child it never heard from (`harness.ts:18014-18018`'s
            // seat). A debt whose call is still in the transcript lands as that call's tool
            // result; one whose slot was rolled away lands as a labelled entry.
            self.pay_owed_deliveries();

            // R5: guidance that arrived while the previous request was in flight is applied
            // BEFORE this request, so the model sees it on the very next turn
            // (`harness.ts:6587-6590`). Each steer is committed on arrival: it is recorded
            // history, not the partial output of an attempt that may still be retried.
            for guidance in self.drain_steering() {
                // A steer enters canonical state on arrival, so it mints like every other
                // append (`assignMessageId` against the pre-append transcript).
                let message = assign_message_id(
                    HarnessMessage::User {
                        content: guidance,
                        attachments: Vec::new(),
                        included: None,
                        message_id: None,
                    },
                    &self.history,
                );

                self.history.push(message);
                self.emit_commit();
            }

            // THE ACTUAL MODEL ROUND. Budget writers see the reservation from the high-priority
            // preload handler, and the low-priority preload injector sees their final projection.
            // The shaped array is used for every retry of THIS iteration only; canonical history
            // is changed only by explicit canonical writers.
            let mut round_messages = self.request_messages();
            let model_round_bus = self.input.plugin_bus.clone();
            // The store bridge records the exact non-overlay request weight on the bus. Custom
            // bridges leave it absent and the executor uses the shaped request weight directly.
            let mut request_anchor_chars = None;

            if let Some(bus) = model_round_bus.clone() {
                let pending: HashMap<String, u64> = self
                    .pending_wire()
                    .into_iter()
                    .map(|entry| (entry.call_id, entry.elapsed_ms))
                    .collect();
                let system_instruction = self.input.system_instruction.clone();
                let projector: crate::plugin::hooks::ModelRoundProjector =
                    Arc::new(move |history| {
                        project_request_messages(history, &system_instruction, &pending)
                    });
                let round = ModelRound {
                    turn_id: self.input.turn_id.clone(),
                    thread_id: self.input.thread_id.clone(),
                    agent: self.agent_name.clone(),
                    actor_key: self.agent_key.clone(),
                    branch_id: self
                        .input
                        .agent
                        .branch
                        .as_ref()
                        .map(|branch| branch.branch_id.clone()),
                    iteration: self.iteration,
                    canonical: self.history.clone(),
                    projection: round_messages.clone(),
                    projector,
                    anchor: self.token_anchor,
                };
                let outcome = bus.dispatch_model_round(round).await;
                request_anchor_chars = bus.take_model_round_anchor_chars(
                    &self.input.thread_id,
                    &self.agent_key,
                    self.iteration,
                );

                if let Some(canonical) = outcome.canonical_transcript {
                    self.history = canonical.clone();
                    // A persistent canonical writer (notably compaction's instruction) must
                    // survive a later provider failure, just as it did when the old pump rewrote
                    // TurnInput before handing it to the executor.
                    if !self.input.thread_id.is_empty() {
                        self.original = canonical;
                    }
                }

                round_messages = outcome.request_transcript;

                if let Some(message) = outcome.contribution.error {
                    self.preserve_history_on_stop = true;
                    return Err(Failure {
                        message,
                        cancelled: false,
                        stop_reason: Some("remote-callback"),
                    });
                }

                if let Some(TurnDecision::Stop { reason }) = outcome.contribution.decision {
                    self.preserve_history_on_stop = true;

                    return Err(Failure {
                        message: reason.unwrap_or_else(|| {
                            "A plugin stopped the run at the turn boundary.".to_owned()
                        }),
                        cancelled: true,
                        stop_reason: None,
                    });
                }
            }

            // Pair usage with the request base, excluding a preload overlay already present in the
            // shaped request. The anchor API uses f64 while the canonical counter is a usize count.
            self.pending_request_chars = request_anchor_chars
                .unwrap_or_else(|| transcript_chars(&round_messages, &[]) as f64);

            let streamed = self
                .request_with_retries(model_round_bus.map(|_| round_messages))
                .await
                .map_err(|(message, stop_reason)| Failure {
                    message,
                    cancelled: self.input.signal.is_cancelled(),
                    stop_reason,
                })?;

            // The success boundary is now known: everything that streamed belongs to a
            // committed request.
            self.last_attempt = streamed.attempt;

            let response = streamed.response;

            // The assistant message commits at request success, BEFORE any tool work
            // (`agent.ts:696-701`), which is what makes a later failure of THIS run roll back
            // rather than a later request lose it. The commit is a canonical creation point, so
            // the entry mints its `messageId` against the pre-append transcript
            // (`assignMessageId`, `core/message-id.ts:161-171`).
            let assistant = assign_message_id(
                HarnessMessage::Assistant {
                    content: response.text.clone(),
                    tool_calls: to_harness_calls(&response.tool_calls),
                    reasoning: (!response.reasoning.is_empty()).then(|| response.reasoning.clone()),
                    // Neither context axis is written at creation: `false` is the ONLY stored
                    // value (`api.ts:919-920`, `:944-945`), so an unflagged turn prints no key.
                    included: None,
                    reasoning_included: None,
                    message_id: None,
                },
                &self.history,
            );

            self.history.push(assistant.clone());

            // P1-A (`harness.ts:18033-18040`): a completion may have landed WHILE this
            // request was in flight; drain before deciding anything is final.
            self.drain_deliveries().await?;

            let changed_during_request = self.dirty;

            self.dirty = false;

            // The assistant is canonical now. Report `turn.after` at this exact commit, before a
            // tool-free answer is parked/continued or a tool round launches the next request.
            self.emit_turn_after(&assistant).await?;

            if response.tool_calls.is_empty() {
                // A tool-free turn that OWNS pending work is paused, not finished
                // (`harness.ts:18179-18202`): report the response with the work it is
                // waiting on, then park. A completion arriving here buys the next turn
                // (the head drain committed it; `changed_during_request` suppressed the
                // park). The contract already says a non-empty `pending` is NOT terminal
                // (`contract.rs` `Done`), and the lane single-flight is preserved because
                // the run never returns: `settle_turn` still replaces messages once, at
                // the true end.
                let pending = self.pending_wire();

                if !pending.is_empty() {
                    self.emit(HarnessEvent::Done {
                        agent: PRIMARY_AGENT.to_owned(),
                        message: HarnessAssistantMessage {
                            role: MessageRole::Assistant,
                            content: response.text.clone(),
                            reasoning: response.reasoning.clone(),
                            tool_calls: Vec::new(),
                            model: model.to_owned(),
                            stop_reason: stop_reason_enum(response.stop_reason.as_deref()),
                            usage: response.usage.clone(),
                        },
                        // The paused response owns work, so the array is present and non-empty.
                        pending: Some(pending),
                        thread: Some(self.thread()),
                    });

                    if !changed_during_request {
                        self.park().await;
                    }

                    continue;
                }

                // Work arrived while the request was in flight: take another turn so
                // the model sees the new results (`harness.ts:18204-18211`). No `done`
                // follows this response, so its committed prose needs its boundary.
                if changed_during_request {
                    self.emit_commit();
                    continue;
                }

                // Final guard (`harness.ts:18213-18221`): a delivery that raced this
                // check re-dirties the run and gets its own turn.
                self.drain_deliveries().await?;

                if self.dirty {
                    self.emit_commit();
                    continue;
                }

                // R5: guidance that arrived WHILE this final turn was in flight must
                // not be swallowed by the return — it buys one more turn
                // (`harness.ts:18223-18228`).
                let guidance = self.drain_steering();

                if !guidance.is_empty() {
                    for text in guidance {
                        let message = assign_message_id(
                            HarnessMessage::User {
                                content: text,
                                attachments: Vec::new(),
                                included: None,
                                message_id: None,
                            },
                            &self.history,
                        );

                        self.history.push(message);
                    }

                    self.emit_commit();
                    continue;
                }

                if self.input.signal.is_cancelled() {
                    return Err(Failure {
                        message: crate::store::session::CANCELLED_RUN_MESSAGE.to_owned(),
                        cancelled: true,
                        stop_reason: None,
                    });
                }

                self.emit(HarnessEvent::Done {
                    agent: PRIMARY_AGENT.to_owned(),
                    message: HarnessAssistantMessage {
                        role: MessageRole::Assistant,
                        content: response.text.clone(),
                        reasoning: response.reasoning.clone(),
                        tool_calls: Vec::new(),
                        model: model.to_owned(),
                        stop_reason: stop_reason_enum(response.stop_reason.as_deref()),
                        usage: response.usage.clone(),
                    },
                    // A terminal answer omits `pending`; it does not invent an explicit drain.
                    pending: None,
                    thread: Some(self.thread()),
                });

                return Ok(TurnOutcome {
                    usage: self.usage.clone(),
                    error: None,
                    cancelled: false,
                    messages: std::mem::take(&mut self.history),
                    stop_reason: response.stop_reason.clone(),
                    // The run answered: every steer it drained reached the model, so nothing is owed.
                    unused_steering: Vec::new(),
                });
            }

            // THE TOOL ROUND (W5b-i): the id guard, then every call launched through the
            // scheduler; `tool_call` frames at launch, `tool_result` frames at the head
            // drain, then ONE boundary for the whole request (`harness.ts:18247-18280`).
            self.launch_round(&response.tool_calls).await?;

            // R3/F1: close this request's output AFTER its tool_call frames (a launch
            // failure is a `tool_result`, so the round always completes).
            self.emit_commit();

            // The bounded settle window, then the batch gate (`harness.ts:18282-18307`).
            // The gate is SOFT for every wake: an async completion, a steer or an abort
            // releases it and the loop re-reads the real state — and a run that owns an open
            // question is held at the LOOP HEAD (R1, above), which is where the soft-wake gap
            // closes.
            self.settle_window().await;

            while !self.sync_group_empty() && !self.input.signal.is_cancelled() {
                self.park().await;
            }
        }
    }

    /// The last `finish_reason` this run saw, kept so the terminal outcome can state it.
    fn emit_commit(&mut self) {
        self.emit(HarnessEvent::AttemptCommit {
            agent: PRIMARY_AGENT.to_owned(),
            attempt: self.last_attempt,
            max_attempts: self.max_attempts,
            thread: Some(self.thread()),
        });
    }

    /// Whether every sync member of the group has been delivered (`settleCompletion`'s
    /// empty-group fact).
    fn sync_group_empty(&self) -> bool {
        self.sync_group
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_empty()
    }

    /// Takes every queued steer, without waiting (`ports.rs:88-96`: an unbounded channel the
    /// executor must drain to empty when it settles).
    ///
    /// Whatever is taken is also remembered in [`Run::delivered`], because a later failure rolls the
    /// transcript back past it and the store has to be able to hand the same text to the next run. The
    /// TypeScript mirror appends the same texts at `harness.ts:12452` and, since 2026-11-15
    /// (issue 0036), clears the queue rather than re-queueing them (`harness.ts:12953-12961`).
    fn drain_steering(&mut self) -> Vec<String> {
        let Some(receiver) = self.input.steering.as_mut() else {
            return Vec::new();
        };

        let mut guidance: Vec<String> = Vec::new();

        while let Ok(text) = receiver.try_recv() {
            if !text.trim().is_empty() {
                let options = crate::run_options::take_steer_options(
                    &self.input.session_id,
                    &self.input.thread_id,
                    &text,
                );
                if let Some(options) = options.as_ref() {
                    // The latest option-bearing steer governs the next model/tool projection; an
                    // ordinary steer leaves the prior carrier intact.
                    self.input.run_options = Some(options.clone());
                }
                self.delivered_options.push(options);
                self.delivered.push(text.clone());
                guidance.push(text);
            }
        }

        guidance
    }

    /// Restores side-carried snapshots when a failed run returns its drained guidance to the store.
    /// Optionless entries are restored too: they are part of the same FIFO and must not let a later
    /// identical option-bearing steer become the snapshot for both texts.
    fn restore_steering_options(&self) {
        for (text, options) in self.delivered.iter().zip(&self.delivered_options) {
            crate::run_options::register_steer(
                &self.input.session_id,
                &self.input.thread_id,
                text,
                options.as_ref(),
            );
        }
    }

    /// The bounded yield-drain after a round (`settleWindow`, `harness.ts:17433-17438`):
    /// passes the runtime until THIS run's board is empty or the bound is spent. No
    /// timer is created (R4), so a parked run costs nothing while it waits.
    async fn settle_window(&self) {
        for _ in 0..SETTLE_WINDOW_PASSES {
            if self.pending_wire().is_empty() {
                return;
            }

            tokio::task::yield_now().await;
        }
    }

    /// One model request, retried per `agent.ts`'s policy.
    ///
    /// A failed attempt discards its own partial text: the deltas that already went out are
    /// labelled by the `retry` frame, which is what tells the projector to remove them
    /// (`turn-projector.ts`'s `attempt:discard`).
    ///
    /// T16-F2: the declarations are rebuilt from the live ledger ONCE PER ATTEMPT, not captured
    /// when the loop opened. Underload intentionally offers a tool `toolRequest` just enabled on the
    /// very NEXT model request of the same turn; a turn-start `Vec<ToolDecl>` could only ever send
    /// the stale set. Rebuilding is also what makes a retry current rather than a replay of the
    /// attempt that failed.
    async fn request_with_retries(
        &mut self,
        round_messages: Option<Vec<HarnessMessage>>,
    ) -> Result<StreamedResponse, (String, Option<&'static str>)> {
        let max_attempts = self.max_attempts;
        let mut attempt = 0u64;

        loop {
            // ABORT BOUNDARY (`agent.ts:636-638`): never start another attempt for a
            // cancelled request, and never wait out a backoff for one.
            if self.input.signal.is_cancelled() {
                return Err(("operation was aborted".to_owned(), None));
            }

            attempt += 1;
            // THE LIVE SET, resolved immediately before this attempt. `current_declarations` is one
            // store read (through the live ledger) and returns an owned vector, so the transport
            // call below borrows a stable slice for this attempt only.
            let tools = self.current_declarations();
            // A model round computes its shaped transcript once, before the retry loop; retries
            // replay that same request while declarations remain live per attempt.
            let messages = round_messages
                .clone()
                .unwrap_or_else(|| self.request_messages());

            // The sink is cloned OUT of the run so the streaming closure never borrows
            // `self`, which the transport call also borrows.
            let sink = self.input.emit.clone();
            let agent = PRIMARY_AGENT.to_owned();
            let thread = self.thread();

            let outcome = self
                .client
                .stream_chat(&messages, &tools, &self.input.signal, &mut |event| {
                    match event {
                        StreamEvent::Text(delta) => sink(HarnessEvent::Text {
                            agent: agent.clone(),
                            delta,
                            thread: Some(thread.clone()),
                        }),
                        StreamEvent::Reasoning(delta) => sink(HarnessEvent::Reasoning {
                            agent: agent.clone(),
                            delta,
                            thread: Some(thread.clone()),
                        }),
                        // A `usage` chunk is NOT an event on its own. TypeScript reports one
                        // `usage` frame per REQUEST, from the response the request settled with
                        // (`harness.ts:6656-6658`), and the store folds every event it sees
                        // (`turns.rs:1358`), so a per-chunk event would multiply the tally.
                        StreamEvent::Usage(_) => {}
                    }
                })
                .await;

            match outcome {
                Ok(response) => {
                    if let Some(usage) = response.usage.as_ref() {
                        // Pair the provider's count with the exact post-override request just
                        // sent. The next model round can then extrapolate growth without billing
                        // the preload block twice.
                        if let Some(mut anchor) = anchor_from_usage(
                            usage.input as f64,
                            transcript_chars(&messages, &[]) as f64,
                        ) {
                            // Validate against the exact sent request, then retain the non-overlay
                            // base so the next round does not count an unchanged preload twice.
                            anchor.chars = self.pending_request_chars;
                            self.token_anchor = Some(anchor);
                        }

                        self.add_usage(usage);
                        self.emit(HarnessEvent::Usage {
                            agent: PRIMARY_AGENT.to_owned(),
                            usage: usage.clone(),
                            thread: Some(self.thread()),
                        });
                    }

                    return Ok(StreamedResponse { response, attempt });
                }
                Err(error) => {
                    let message = error.message();

                    // Cancellation is not an error to retry: the run stopped
                    // (`agent.ts:643-644`).
                    if matches!(error, TransportError::Request(_))
                        && self.input.signal.is_cancelled()
                    {
                        return Err((message, None));
                    }

                    if attempt >= max_attempts {
                        // Out of retries: the LAST attempt's own error is the answer, never a
                        // wrapper (`agent.ts:646-647`). The stop cause is classified HERE, at
                        // the one exit a provider death converges through, mirroring
                        // `classifyRunStopReason`'s machine-code legs. (`provider-network`'s
                        // codeless transit half - TS's `PROVIDER_TRANSIT_CLASS` diagnosis - has
                        // no structured carrier in this crate's transport, so it folds into the
                        // same legs.)
                        let stop_reason = Some(provider_exit_stop_reason(
                            matches!(error, TransportError::Request(_)),
                            self.saw_retry,
                        ));

                        return Err((message, stop_reason));
                    }

                    // `baseDelayMs * 2^(attempt-1)`: 1s, 2s, 4s ... 512s.
                    let delay_ms = self
                        .retry_delay_ms
                        .saturating_mul(1_u64 << (attempt - 1).min(20));

                    // The event precedes the wait, so a UI can show the backoff while it
                    // happens (`agent.ts:651-662`). The frame is also the run's
                    // `sawRetryFrame` evidence (`classifyRunStopReason`'s leg): once ONE retry
                    // was offered, a later death is `retries-exhausted`, not `api-error`.
                    self.saw_retry = true;
                    self.emit(HarnessEvent::Retry {
                        agent: PRIMARY_AGENT.to_owned(),
                        attempt,
                        max_attempts,
                        delay_ms,
                        error: HarnessErrorInfo {
                            message: message.clone(),
                        },
                        thread: Some(self.thread()),
                    });

                    if abort_aware_sleep(&self.input.signal, Duration::from_millis(delay_ms)).await
                    {
                        return Err(("operation was aborted".to_owned(), None));
                    }
                }
            }
        }
    }

    /// The provider transcript for one request: the system instruction, then the
    /// conversation PROJECTED (`projectTranscript`, `harness.ts:12150-12292`).
    ///
    /// Two rules keep the strict pairing contract of transport/openai.ts intact for the
    /// entries that DO travel (`harness.ts:12099-12113`):
    ///   - every emitted assistant `toolCalls` block is followed by exactly one tool message
    ///     per call - the real result when it travels, a request-only placeholder when the
    ///     call has no committed result, and a `withheld` placeholder when its result exists
    ///     but is switched off;
    ///   - filtering is a pure skip: nothing is rewritten, reordered or merged, which makes
    ///     the projection idempotent and keeps the default case (no flag anywhere)
    ///     byte-identical to the pre-flag behaviour.
    ///
    /// THE PER-ENTRY VERDICT (R8, `harness.ts:12164-12169`): the flag on ONE entry decides
    /// whether THAT entry travels. There is no promotion step - a `false` is not widened to a
    /// call id, not copied to the sibling results of a block, and a withheld entry no longer
    /// swallows the contiguous tool run that follows it. Withholding an assistant `toolCalls`
    /// entry leaves its results riding as ownerless entries (what a hand-edited transcript
    /// already produced, and what the transport accepts); withholding one result leaves its
    /// call's slot to the `withheld` placeholder. A policy that wants the pair gone writes
    /// BOTH entries.
    fn request_messages(&self) -> Vec<HarnessMessage> {
        // The projector consumes call-id/elapsed pairs, not the wire pending rows. Build the same
        // map used by the model-round closure so both request paths pair pending calls identically.
        let pending: HashMap<String, u64> = self
            .pending_wire()
            .into_iter()
            .map(|entry| (entry.call_id, entry.elapsed_ms))
            .collect();

        project_request_messages(&self.history, &self.input.system_instruction, &pending)
    }

    /// The declarations the NEXT provider attempt is offered, read from the live ledger at the
    /// moment of the attempt (T16-F2).
    ///
    /// The fallback is the turn's seeded list, and it exists for the bare executor tests that have no
    /// session port at all: a real store always supplies [`TurnInput::tool_ledger`].
    fn current_declarations(&self) -> Vec<ToolDecl> {
        let native = self
            .input
            .tool_ledger
            .as_ref()
            .map_or_else(|| self.input.tools.clone(), |ledger| ledger.declarations());

        // Use the same collision projection as RemoteToolRuntime. The live ledger remains the
        // native source; the immutable remote snapshot replaces ordinary collisions by name.
        let declarations = match self.input.run_options.as_ref() {
            Some(options) => crate::remote_callback::project_declarations(native, options),
            None => native,
        };

        // THE CHILD SCOPE FILTER (W7): native control-plane doors survive a delegated child's
        // remote allowlist just as they do in the host snapshot. `toolRequest` remains the escape
        // hatch, while every other out-of-scope name is withheld before the provider request.
        let child_scope = self
            .input
            .run_seed
            .as_ref()
            .and_then(|seed| seed.tool_scope.as_ref());
        declarations
            .into_iter()
            .filter(|declaration| {
                child_scope.is_none_or(|scope| {
                    declaration.name == "toolRequest"
                        || crate::contract::RunOptions::is_native_control(&declaration.name)
                        || scope.iter().any(|name| name == &declaration.name)
                })
            })
            .collect()
    }

    /// THE LAUNCH ROUND (W5b-i): the id guard, then one launch per call in the model's
    /// order (`harness.ts:18247-18272`).
    ///
    /// Per call: the `tool.before` hook, the `tool_call` frame (EVERY call, whatever its
    /// mode), the mode precedence, the parse (a malformed payload answers inline and
    /// never schedules), the sync-group join, the `async.pending` announcement, and the
    /// `scheduler.schedule` hand-off whose body builds the [`ToolExecCtx`] around the
    /// TASK'S OWN child token (`harness.ts:13669-13849`).
    async fn launch_round(&mut self, calls: &[ToolCall]) -> Result<(), Failure> {
        // THE ID GUARD FIRST (`assertToolCallIds`, `harness.ts:12306-12319`): a duplicate
        // or empty id rolls the turn back BEFORE anything launches — a readable failure,
        // not a launched mess. The transport's `harness-call-N` minting guarantees
        // non-empty ids for anonymous calls; a provider can still duplicate one.
        assert_tool_call_ids(calls)?;

        // THE MODE PRECEDENCE'S COUNT (W7, `harness.ts:13428-13440`): the message's number of
        // ASYNC-RESOLVING calls under steps 1-2 (the explicit switch, else the declared mode).
        // The lone-`delegate` refinement is computed HERE, once per message: a `delegate` call
        // that step 2 resolved to async, with NO switch on it, in a message holding EXACTLY ONE
        // async-resolving call, resolves to SYNC — the spawner is waiting on that one child's
        // answer, so the placeholder turn the async policy exists for is pure cost. Two
        // delegates (or a delegate plus another long-running call) keep the fan-out freedom,
        // which is why the COUNT — not a delegate tally — gates this step.
        let async_resolved = calls
            .iter()
            .filter(|call| {
                let owns_async = crate::tools::tool_declares_async_parameter(&call.name);
                let switch = read_raw_async_switch(&call.arguments, owns_async);

                switch.unwrap_or_else(|| crate::tools::declared_tool_mode(&call.name))
            })
            .count();

        let lone_delegate = if async_resolved == 1 {
            calls.iter().position(|call| {
                call.name == crate::tools::delegate::DELEGATE_TOOL_NAME
                    && read_raw_async_switch(
                        &call.arguments,
                        crate::tools::tool_declares_async_parameter(&call.name),
                    )
                    .is_none()
            })
        } else {
            None
        };

        for (index, call) in calls.iter().enumerate() {
            // ABORT BOUNDARY (R10, `harness.ts:13278-13279`): no call starts into a
            // cancelled run.
            if self.input.signal.is_cancelled() {
                return Err(Failure {
                    message: crate::store::session::CANCELLED_RUN_MESSAGE.to_owned(),
                    cancelled: true,
                    stop_reason: None,
                });
            }

            let harness_call = HarnessToolCall {
                id: call.id.clone(),
                name: call.name.clone(),
                arguments: call.arguments.clone(),
            };

            // R2 hook (`harness.ts:13281-13292`): `tool.before` fires BEFORE the
            // `tool_call` frame, and a hook cannot VETO a call.
            self.emit_tool_before(&harness_call).await;

            // The `tool_call` frame, for EVERY call regardless of mode.
            self.emit(HarnessEvent::ToolCall {
                agent: PRIMARY_AGENT.to_owned(),
                call: harness_call.clone(),
                thread: Some(self.thread()),
            });

            // MODE PRECEDENCE (steps 1-3, `harness.ts:13387-13442`): the explicit per-call
            // `async` switch read TOLERANTLY from the raw arguments (true = async, false =
            // sync, beats everything; malformed payloads and a tool that owns the key answer
            // "no switch"), else the side-table's declared mode — WHICH THE LONE-DELEGATE
            // REFINEMENT MAY FLIP TO SYNC for this message's single async-resolving `delegate`
            // call (the pre-pass above counts the message) — else sync.
            let owns_async = crate::tools::tool_declares_async_parameter(&call.name);
            let switch = read_raw_async_switch(&call.arguments, owns_async);
            let declared = crate::tools::declared_tool_mode(&call.name);
            let call_async = switch.unwrap_or_else(|| {
                if lone_delegate == Some(index) {
                    false
                } else {
                    declared
                }
            });

            // The call-time state is resolved HERE, NOT AT TURN START (T15-F1/F2,
            // T16-F8) — the same live-ledger reads the sequential path made.
            let arguments = parse_arguments(&call.name, &call.arguments);

            let parsed = match arguments {
                Ok(arguments) => arguments,
                Err(message) => {
                    // A malformed JSON object never reaches a tool body: the call
                    // answers with the parse error inline (`immediateResult`'s shape),
                    // joins no group and never schedules (`harness.ts:13253-13257`:
                    // a call that never schedules can never hold the batch gate).
                    let delivery = Delivery {
                        call: harness_call.clone(),
                        kind: DeliveryKind::Result(Box::new(crate::ports::ToolExecOutcome {
                            result_ok: None,
                            ok: false,
                            content: message.clone(),
                            panels: None,
                            media: None,
                            attachments: Vec::new(),
                            error: Some(message),
                            duration_ms: 0,
                        })),
                        duration_ms: 0,
                    };

                    self.settle_delivery(delivery).await?;
                    continue;
                }
            };

            // THE CHILD SCOPE GATE (W7, `harness.ts:13338-13341`): a delegated child's run
            // carries its `scope.tools` allowlist on its seed; a call outside it is answered
            // INLINE here — the grant is name-equality, and `toolRequest` ALWAYS survives (the
            // escape hatch, `isScopeEscapeHatch`), so a scoped child can report what it is
            // missing instead of looping. The refusal is this port's inline-answer shape (the
            // parse-error door above): a result, no span, no schedule.
            if let Some(scope) = self
                .input
                .run_seed
                .as_ref()
                .and_then(|seed| seed.tool_scope.as_ref())
                && call.name != "toolRequest"
                && !crate::contract::RunOptions::is_native_control(&call.name)
                && !scope.iter().any(|name| name == &call.name)
            {
                let allowed = if scope.is_empty() {
                    "none".to_owned()
                } else {
                    scope.join(", ")
                };

                let message = format!(
                    "Tool \"{}\" is outside this run's scope. Allowed: {}.",
                    call.name, allowed
                );

                let delivery = Delivery {
                    call: harness_call.clone(),
                    kind: DeliveryKind::Result(Box::new(crate::ports::ToolExecOutcome {
                        result_ok: None,
                        ok: false,
                        content: message.clone(),
                        panels: None,
                        media: None,
                        attachments: Vec::new(),
                        error: Some(message),
                        duration_ms: 0,
                    })),
                    duration_ms: 0,
                };

                self.settle_delivery(delivery).await?;
                continue;
            }

            // THE HOST RUN-SCOPE GATE: applies to declared and guessed calls alike. The remote
            // decorator repeats this check for direct/manual execution, so a guessed name cannot
            // bypass scope or toolRequest suppression by falling through to the native registry.
            if let Some(options) = self.input.run_options.as_ref()
                && !options.allows(&call.name)
            {
                let message = options.scope_refusal(&call.name);
                let delivery = Delivery {
                    call: harness_call.clone(),
                    kind: DeliveryKind::Result(Box::new(crate::ports::ToolExecOutcome {
                        ok: false,
                        content: message.clone(),
                        panels: None,
                        media: None,
                        attachments: Vec::new(),
                        error: Some(message),
                        duration_ms: 0,
                        result_ok: None,
                    })),
                    duration_ms: 0,
                };

                self.settle_delivery(delivery).await?;
                continue;
            }

            // THE CONTROL INTERCEPT (W5b-ii, `harness.ts:13455-13588`): `toolCancel` is
            // a HARNESS control, answered INLINE by the OWNING RUN — it never schedules,
            // joins no sync group and announces nothing (`harness.ts:13410-13414`: a call
            // that never schedules can never hold the batch gate). The intercept sits
            // HERE: after the `tool.before` hook and the `tool_call` frame (TS fires both
            // before its control branch), after the session-switch gates the dispatch
            // would run (a disabled control REFUSES, it does not silently no-op —
            // `harness.ts:13364-13385`), and after the parse (TS parses inside the branch,
            // and a malformed payload answers with the parse error inline exactly as the
            // pre-existing path above does).
            if call.name == crate::tools::TOOL_CANCEL_NAME {
                self.answer_tool_cancel(&harness_call, &parsed).await?;
                continue;
            }

            // THE FORK CONTROL ARM (W7b, `harness.ts:13616-13627` + `launchThreadFork`
            // `:14552-14890`): `threadFork` is control-marked (`registration.control:
            // 'fork'`), so the OWNING RUN's launch round owns the branch — the same
            // intercept site `toolCancel` answers from, after the same gates. THE BATCH
            // POLICY is the declaration's own: `threadFork` is declared ASYNC
            // (`DECLARED_ASYNC_TOOLS`), so it NEVER joins the message's sync group by
            // default — an explicit `async: false` is the one route in (`switchValue ===
            // false ? batch : undefined`), and for this name `call_async == false` IS that
            // switch (the lone-delegate refinement never reaches a fork; the declared mode
            // is async).
            if call.name == crate::tools::thread_fork::THREAD_FORK_NAME {
                self.answer_thread_fork(&harness_call, &parsed, call_async)
                    .await?;

                continue;
            }

            // THE CALL-TIME SNAPSHOT (T15-F1): the policy and the created rows this
            // call executes under, resolved at launch exactly as the sequential path did.
            let needs_created = crate::tools::manage::reads_ledger(&call.name)
                || crate::tools::catalogue::find(&call.name).is_none();
            let live = self.input.tool_ledger.as_ref().map(|ledger| {
                if needs_created {
                    ledger.snapshot()
                } else {
                    crate::ports::ToolSessionSnapshot {
                        policy: ledger.policy(),
                        created: Vec::new(),
                    }
                }
            });

            let policy = live.as_ref().map_or_else(
                || declarations_policy(&self.input.tools),
                |snapshot| snapshot.policy.clone(),
            );

            let ledger: Option<Arc<dyn crate::ports::ToolLedger>> =
                live.filter(|_| needs_created).map(|snapshot| {
                    let ledger: Arc<dyn crate::ports::ToolLedger> =
                        Arc::new(crate::ports::SnapshotToolLedger {
                            tools: snapshot.created,
                        });

                    ledger
                });

            // Everything the body needs crosses the spawn: clones only, no borrow of
            // the run and no borrow of the round's slice (a closure `schedule` takes
            // must be `'static`).
            let runtime = Arc::clone(&self.input.tool_runtime);
            let session_id = self.input.session_id.clone();
            let cwd = self.input.cwd.clone();
            let action_host = self.input.action_host.clone();
            let task_host = self.input.task_host.clone();
            let browser = self.input.browser_host.clone();
            let discovery = self.input.tool_discovery.clone();
            // THE CALLER IDENTITY SEAM (W6): the resolved agent (the run's own name, with the
            // store's rank/model), the thread this run owns, the top-level run depth, and the
            // session's ledger read handle. W7's `delegate`/`threadSend` read exactly these.
            let agent_identity = crate::ports::AgentIdentity {
                name: self.agent_name.clone(),
                rank: self.input.agent.rank,
                model: self.input.agent.model.clone(),
                // THE ANCESTRY (W7): the run's own chain, so a nested `delegate` reads the
                // caller's ancestry for its cycle guard. A root run carries none.
                lineage: self.input.agent.lineage.clone(),
                // THE BRANCH CLAIM (W7b): a branch run's contexts carry it, which is what the
                // branch's own `delegate` door reads for the branch-write refusal.
                branch: self.input.agent.branch.clone(),
            };
            let thread_id = self.input.thread_id.clone();
            let agent_runs = self.input.agent_runs.clone();
            // THE NESTED-RUN HOST (W7): the run's `delegate` calls reach the store's child-run
            // machinery through it; `None` is the bare-executor posture.
            let delegation = self.input.delegation.clone();
            // The run's scheduler scope: the `delegate` door keys its call trace by
            // `(run_scope, call_id)` — the pair the child's ledger row stamps as.
            let run_scope = self.scope.clone();
            let run_options = self.input.run_options.clone();
            // The run's depth, read OUT so the `'static` schedule closure captures a u32 and
            // not a borrow of the run.
            let depth = self.depth;
            let call_name = call.name.clone();
            let call_id_owned = call.id.clone();
            let raw_arguments = call.arguments.clone();

            // THE SYNC-GROUP JOIN at launch (`joinSyncBatch`, `harness.ts:13672-13674`):
            // a sync call joins the message's group here — not at dispatch — so only a
            // call that really became background work can hold the batch gate.
            let group = if call_async {
                None
            } else {
                self.sync_group
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .push(call.id.clone());

                Some(Arc::clone(&self.sync_group))
            };

            // THE ANNOUNCEMENT before `schedule` (`announcePending`,
            // `harness.ts:13676-13679` + `:13232-13244`): the live board PLUS this call
            // (`elapsedMs: 0` is honest — the call starts now), so the ping plugin arms
            // on the first call of a turn. No listener means no emit.
            self.emit_async_pending_call(&call.id, &call.name).await;

            let board = Arc::clone(&self.input.scheduler.board);
            let delivery_tx = self.delivery_tx.clone();
            let wake = self.input.scheduler.wake().clone();
            let agent_key = self.agent_key.clone();
            // Issue 0019 door 2's register handles: the SETTLE closure's own clones (the
            // body closure above moved its own copies of the same handles).
            let agent_runs_register = self.input.agent_runs.clone();
            let run_scope_register = self.scope.clone();

            // issue 0032's tally hook (`recordToolDispatch`) has no counter in this crate;
            // the gate answers inline and this is the moment the call became an
            // invocation. Nothing to raise.

            // The receiver is a CLONE: `schedule` takes `&Arc<Self>` while the settled
            // closure below MOVES `board` (for its `now_ms` reading), and one expression
            // cannot borrow and move the same binding.
            let scheduled = Arc::clone(&board).schedule(
                crate::scheduler::ScheduleSpec {
                    scope: self.scope.clone(),
                    agent: agent_key.clone(),
                    call_id: call_id_owned.clone(),
                    name: call_name.clone(),
                    parent: Some(self.input.signal.clone()),
                },
                move |token: CancellationToken| {
                    let runtime = Arc::clone(&runtime);
                    let session_id = session_id.clone();
                    let cwd = cwd.clone();
                    let action_host = action_host.clone();
                    let task_host = task_host.clone();
                    let browser = browser.clone();
                    let discovery = discovery.clone();
                    let agent_identity = agent_identity.clone();
                    let thread_id = thread_id.clone();
                    let agent_runs = agent_runs.clone();
                    let delegation = delegation.clone();
                    let run_scope = run_scope.clone();
                    let run_options = run_options.clone();
                    let arguments = parsed.clone();
                    let name = call_name.clone();
                    let call_id = call_id_owned.clone();

                    async move {
                        let outcome = runtime
                            .execute(ToolExecCtx {
                                name,
                                arguments,
                                call_id,
                                agent: agent_identity,
                                thread_id,
                                // THE RUN DEPTH (W7): a root run is at the top level (depth 0);
                                // a delegated child's contexts carry its seed's depth.
                                run_depth: depth,
                                session_id: Some(session_id),
                                cwd,
                                // THE TASK'S OWN CHILD TOKEN: a targeted cancel aborts
                                // THIS call and only this (`harness.ts:13669-13671`,
                                // `:13717-13718`).
                                signal: token,
                                policy,
                                origin: crate::ports::ToolCallOrigin::Model,
                                action_host,
                                task_host,
                                browser,
                                ledger,
                                discovery,
                                agent_runs,
                                delegation,
                                run_scope,
                                run_options,
                            })
                            .await;

                        Ok::<_, String>(outcome)
                    }
                },
                move |task| {
                    // `settleCompletion` + the delivery enqueue, in the scheduler's own
                    // stack (`harness.ts:13824-13848`): classify, remove the group member,
                    // send, and release the park when the group drained (or immediately
                    // for an async call — `markRunDirty`).
                    let kind = match task.status() {
                        ScheduledTaskStatus::Cancelled => DeliveryKind::Cancelled,
                        _ if task.failed() => DeliveryKind::Failed(failure_text(task)),
                        _ => match task.stored_result().and_then(|stored| {
                            stored
                                .downcast_ref::<crate::ports::ToolExecOutcome>()
                                .cloned()
                        }) {
                            Some(outcome) => DeliveryKind::Result(Box::new(outcome)),
                            None => DeliveryKind::Failed(
                                "The tool call settled without a result payload.".to_owned(),
                            ),
                        },
                    };

                    let drained = match &group {
                        Some(group) => {
                            let mut members = group
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner);

                            members.retain(|id| id != task.call_id());
                            members.is_empty()
                        }
                        // An async call (or one that never joined) triggers its own turn
                        // immediately (`harness.ts:11590-11594`).
                        None => true,
                    };

                    // The elapsed reading for the shapes with no outcome of their own
                    // (`deliverTask`'s `Date.now() - task.startedAt`).
                    let duration_ms = match &kind {
                        DeliveryKind::Result(_) => 0,
                        _ => board.now_ms().saturating_sub(task.started_at_ms()),
                    };

                    let sent = delivery_tx.send(Delivery {
                        call: HarnessToolCall {
                            id: task.call_id().to_owned(),
                            name: task.name().to_owned(),
                            // The RAW arguments, echoed for the `tool.after` payload's
                            // call shape (display data; the body already got the parsed
                            // form).
                            arguments: raw_arguments.clone(),
                        },
                        kind,
                        duration_ms,
                    });

                    // Issue 0019 door 2': the send FAILED — the run is gone (its receiver
                    // died with it), so this settled result would die on the channel. The
                    // child probe judges it: a call that started a child owes an account,
                    // paid at the conversation's next turn head (`harness.ts:12893-12899`).
                    if sent.is_err()
                        && let Some(runs) = agent_runs_register.as_ref()
                        && let Some((invocation_id, thread_id)) =
                            runs.owed_child(&run_scope_register, task.call_id())
                    {
                        record_owed_debt(
                            &agent_key,
                            OwedDebt {
                                scope: run_scope_register.clone(),
                                call_id: task.call_id().to_owned(),
                                name: task.name().to_owned(),
                                invocation_id,
                                thread_id,
                            },
                        );
                    }

                    if drained {
                        wake.wake(&agent_key);
                    }
                },
            );

            if let Err(error) = scheduled {
                // The id guard ran first, so this is unreachable without a host-side
                // misuse — reported readably rather than panicking. `api-error` is the
                // classifier's fallback for a non-abort death without a retry frame
                // (`classifyRunStopReason`, the same answer TS's catch gives this throw).
                return Err(Failure {
                    message: error.to_string(),
                    cancelled: false,
                    stop_reason: Some("api-error"),
                });
            }

            // THE PER-CALL YIELD — TS's launch loop awaits `launchToolCall` per call
            // (`harness.ts:18262-18272`), and the board's eager start (`scheduler.ts:238-269`)
            // has ALREADY run the body's synchronous prefix by the time that await returns:
            // a same-round `toolCancel` behind this call always finds the state the call
            // registered. This port's body is `tokio::spawn`ed (the scheduler header's first
            // divergence), and the loop's own ready futures are no yield points — the next
            // call's intercept could cancel a body that has never been polled, and the
            // scheduler's aborted-launch path (`scheduler.rs:411-424`) would then swallow
            // the call before it ever starts. One yield per scheduled call restores the
            // boundary: the spawn lands in this worker's local queue AHEAD of the re-queued
            // launch task, so the body's first poll — and any state it registers — happens
            // before the launch round moves on.
            tokio::task::yield_now().await;

            // THE TALLY (W6, issue 0032's `calls` half): the call became SCHEDULED WORK here,
            // so it counts — a call refused before scheduling (parse error, control intercept,
            // launch gate) never does. The `settled` half is counted at the single delivery
            // commit (`settle_delivery`), so a call still in flight at the run's end is
            // exactly the `calls - settled` gap the row reports.
            self.tool_calls = self.tool_calls.saturating_add(1);
            *self.tool_names.entry(call.name.clone()).or_insert(0) += 1;
        }

        Ok(())
    }

    /// THE `toolCancel` CONTROL DISPATCH (W5b-ii, `harness.ts:13460-13588`): parse,
    /// resolve the address, then answer inline through [`Run::settle_inline`] — the
    /// readable result, the per-arm outcome, the zero span, and `pending` read AFTER the
    /// board answer (`immediateResult`, `harness.ts:13176-13208`).
    ///
    /// THE GATES run first, in the reference's order (deployment switch, then the
    /// conversation switch): disabling the control must REFUSE with the gate's sentence,
    /// never silently no-op — a withheld pending-only name is never a member of the
    /// capped set, so a gate placed only in the discovery set would wave it through
    /// (`harness.ts:13364-13385`). The launch round is the model door, so both gates are
    /// the model gates.
    ///
    /// THE ADDRESS is the single-property unwrap: a bare string IS the call id (the
    /// schema declares exactly one property), and the wrapper object's `callId` is the
    /// same value. A `branch-N` address resolves through the run's fork map
    /// (`callIdOfBranchAddress`, `harness.ts:13990-14000` — W7b's `threadFork` installs the
    /// pairs); an unknown address stands as given and the unknown/foreign refusal is the
    /// honest answer for it. The receipt echoes the ids it can PROVE for the call it
    /// released (`branchId`/`invocationId` for a fork's call, `threadId` for any run that
    /// owns a conversation — M6, `harness.ts:13500-13506`).
    ///
    /// THE ARMS (R2 idempotence, `harness.ts:13462-13470`):
    ///   * PENDING under this run's scope → `scheduler.cancel` (remove-before-
    ///     acknowledge, so the receipt's `pending` list is already accurate), then the
    ///     question-side release for an `actionRequest` call, then the receipt
    ///     `{cancelled, callId, name}`. The cancelled delivery then flows the W5b-i path
    ///     (the cancelled arm writes the cancelled sentence; the sync group still drains).
    ///   * SETTLED (a Tool message with that call id exists in the run's history — the
    ///     canonical record, `toolResultOf` `harness.ts:11995-12007`) → SUCCESS
    ///     `{cancelled, callId, name, alreadySettled: true}`.
    ///   * UNKNOWN/FOREIGN (no task under this scope AND no history record — a run can
    ///     never cancel a sibling's work) → the reference's exact refusal sentence.
    async fn answer_tool_cancel(
        &mut self,
        call: &HarnessToolCall,
        arguments: &Value,
    ) -> Result<(), Failure> {
        if !self
            .input
            .tool_runtime
            .globally_enabled(crate::tools::TOOL_CANCEL_NAME)
        {
            self.settle_inline(
                call,
                DeliveryKind::Rejected(crate::tools::discovery::global_disable_reason(
                    crate::tools::TOOL_CANCEL_NAME,
                )),
            )
            .await?;

            return Ok(());
        }

        if let Some(reason) = self
            .input
            .tool_discovery
            .as_ref()
            .and_then(|discovery| discovery.call_refusal(crate::tools::TOOL_CANCEL_NAME))
        {
            self.settle_inline(call, DeliveryKind::Rejected(reason))
                .await?;

            return Ok(());
        }

        // The single-property unwrap (`toolParameterKey`'s rule): the bare string IS the
        // address; the wrapper's `callId` is the same value trimmed. Anything else is
        // the empty address the reference's `typeof parameters === 'string'` guard
        // produces, which the unknown-id refusal then names.
        let address = match arguments {
            Value::String(text) => text.trim().to_owned(),
            Value::Object(map) => map
                .get("callId")
                .and_then(Value::as_str)
                .map(str::trim)
                .unwrap_or_default()
                .to_owned(),
            _ => String::new(),
        };

        // THE BRANCH ADDRESS (W7b, F1-C3 `harness.ts:13488-13494`): the address is read as
        // EITHER the call id from the pending placeholder OR the `branch-N` id a `threadFork`
        // answer handed back. The fork map resolves a branch address to its call within this
        // run's scope; an unknown address stands as given, and the unknown/foreign refusal is
        // the honest answer for it.
        let address =
            crate::tools::thread_fork::call_of_branch(&self.scope, &address).unwrap_or(address);

        // The board is cloned OUT so the receipt's own settle (which takes `&mut self`)
        // cannot fight the borrow; `find`/`cancel` answer off the clone.
        let board = Arc::clone(&self.input.scheduler.board);

        // THE RECEIPT'S PROVEN IDS (M6, `harness.ts:13500-13506` + `:13573-13582`): the
        // branch id the resolved call owns (a settled fork keeps its pair until the run
        // ends, so this resolves for a completed branch too), and the conversation the
        // cancelled work belongs to. Appended AFTER the historical keys, and only when the
        // engine can PROVE them — a non-fork call adds nothing but the threadId.
        let receipt_ids = |scope: &str, call_id: &str, thread_id: &str| {
            let mut ids = serde_json::Map::new();

            if let Some(branch_id) = crate::tools::thread_fork::branch_of_call(scope, call_id) {
                ids.insert("branchId".to_owned(), json!(branch_id));
                ids.insert("invocationId".to_owned(), json!(branch_id));
            }

            if !thread_id.is_empty() {
                ids.insert("threadId".to_owned(), json!(thread_id));
            }

            ids
        };

        if let Some(task) = board.find(&self.scope, &address) {
            let name = task.name().to_owned();

            // Remove it BEFORE acknowledging, so the acknowledgement's own `pending`
            // list is already accurate (`harness.ts:13530-13536`). The cancelled
            // delivery is queued by the scheduler's `on_settled` (the W5b-i path), and
            // a late implementation result is data on a dead task. The `Some` task is
            // the receipt's own subject — `find` above already read its name.
            let _ = board.cancel(&self.scope, &address);

            // R1/AC4 — the question-side release (`releaseActionRequestForCall`,
            // `harness.ts:14111-14119`): a cancelled `actionRequest` can no longer be
            // answered, and its task body may never return. THIS PORT'S SHAPE: the
            // `ActionHost` seam carries no call identity, so the release door is
            // TURN-scoped (every live question the run owns), guarded by the cancelled
            // call's name — the same lookup-miss semantics TS's per-call map gives a
            // non-actionRequest cancel. `store/turns.rs` documents the divergence.
            //
            // STRAGGLER WINDOW — the spawn divergence (the scheduler header's first
            // bullet): TS's `schedule` starts the body eagerly, so the question's
            // registration happens-before this leg and ONE release is exact there
            // (`scheduler.ts:238-269`). `tokio::spawn` has no synchronous prefix: the
            // cancelled call's body may not have registered yet, and a question that
            // lands AFTER the door would park the run at the loop head forever — the
            // hold's predicate stays true while the call is dead and its delivery is
            // already queued. Release again across the codebase's bounded yield window
            // (`SETTLE_WINDOW_PASSES` — the same no-timer idiom as `settle_window`):
            // the first release stays exact (a question already live answers it with
            // zero yields spent), and the window catches the straggler the moment its
            // body registers. A cancel with no question ever coming spends the bound
            // and moves on — bounded, timer-free, and rare (the name guard above).
            if name == "actionRequest" {
                let mut released =
                    crate::store::turns::release_action_requests_for_call(&self.scope);

                for _ in 0..SETTLE_WINDOW_PASSES {
                    if !released.is_empty() {
                        break;
                    }

                    tokio::task::yield_now().await;
                    released = crate::store::turns::release_action_requests_for_call(&self.scope);
                }
            }

            let mut receipt = json!({ "cancelled": true, "callId": address, "name": name });

            if let Some(map) = receipt.as_object_mut() {
                for (key, value) in receipt_ids(&self.scope, &address, &self.input.thread_id) {
                    map.insert(key, value);
                }
            }

            self.settle_inline(
                call,
                DeliveryKind::Result(Box::new(completed_control_outcome(receipt))),
            )
            .await?;

            return Ok(());
        }

        // No pending task under this run's scope: the canonical record of a SETTLED call
        // is its Tool message in this run's history (`toolResultOf`'s scan — a placeholder
        // is never committed, and a foreign run's id never appears here).
        let settled_name = self.history.iter().find_map(|message| match message {
            HarnessMessage::Tool {
                tool_call_id, name, ..
            } if tool_call_id == &address => Some(name.clone()),
            _ => None,
        });

        match settled_name {
            Some(name) => {
                // The control outcome is a SUCCESS, not an error: nothing is left running
                // and nothing needs to be reported as "already cancelled/completed"
                // (`harness.ts:13505-13508`).
                let mut receipt = json!({
                    "cancelled": true,
                    "callId": address,
                    "name": name,
                    "alreadySettled": true,
                });

                if let Some(map) = receipt.as_object_mut() {
                    for (key, value) in receipt_ids(&self.scope, &address, &self.input.thread_id) {
                        map.insert(key, value);
                    }
                }

                self.settle_inline(
                    call,
                    DeliveryKind::Result(Box::new(completed_control_outcome(receipt))),
                )
                .await?;
            }
            None => {
                // The foreign/unknown refusal, the reference's sentence verbatim
                // (`harness.ts:13522-13525`).
                self.settle_inline(
                    call,
                    DeliveryKind::Rejected(format!(
                        "No tool call \"{address}\" was started in this run, so there is nothing \
                         to cancel. Pass the callId of a call this run started (see the pending \
                         list or the tool_call event), or the branchId a threadFork answer \
                         reported."
                    )),
                )
                .await?;
            }
        }
        Ok(())
    }

    /// THE `threadFork` CONTROL DISPATCH (W7b, `launchThreadFork`'s port — `harness.ts:14552`
    /// onward): the gates in the reference's order, the creation through the host's
    /// `begin_branch`, and the DETACHED launch on this run's board.
    ///
    /// THE GATES: the deployment switch and the conversation switch first (a disabled control
    /// REFUSES, exactly as `toolCancel`'s), then the declared schema (`failBranchTool`'s
    /// rejected shape), then the argument extraction (input trim — empty refuses; label
    /// normalize; timeout resolve; the STRICTLY-`true` isolation check).
    ///
    /// THE CREATION refusals (concurrency, depth, materialization, the branch record) answer
    /// through `failBranchTool`'s shape — `immediateResult` with `'rejected'`
    /// (`harness.ts:14134-14140`): never-executed, the sentence is the content, no span.
    ///
    /// THE LAUNCH: the fork map records `(scope, callId) -> branchId` BEFORE the schedule
    /// (`harness.ts:14735-14736` — a `toolCancel` of a live fork resolves through it), the
    /// announcement arms the board, and the scheduled body is ONE await: the host's
    /// `await_branch`, which rides the branch's own lane to its settlement. The requester is
    /// NEVER held — the call is declared async, so the round's next request carries the
    /// pending placeholder and the run parks until the settlement buys the next turn.
    async fn answer_thread_fork(
        &mut self,
        call: &HarnessToolCall,
        arguments: &Value,
        call_async: bool,
    ) -> Result<(), Failure> {
        if !self
            .input
            .tool_runtime
            .globally_enabled(crate::tools::thread_fork::THREAD_FORK_NAME)
        {
            self.settle_inline(
                call,
                DeliveryKind::Rejected(crate::tools::discovery::global_disable_reason(
                    crate::tools::thread_fork::THREAD_FORK_NAME,
                )),
            )
            .await?;

            return Ok(());
        }

        if let Some(reason) = self.input.tool_discovery.as_ref().and_then(|discovery| {
            discovery.call_refusal(crate::tools::thread_fork::THREAD_FORK_NAME)
        }) {
            self.settle_inline(call, DeliveryKind::Rejected(reason))
                .await?;

            return Ok(());
        }

        // THE DECLARED SCHEMA (`launchThreadFork`'s `parseArguments` on the advertised
        // definition — the catalogue row's literal; a replacement inherits nothing).
        let Some(entry) =
            crate::tools::catalogue::find(crate::tools::thread_fork::THREAD_FORK_NAME)
        else {
            self.settle_inline(
                call,
                DeliveryKind::Rejected(format!(
                    "Tool \"{}\" is not registered in this harness.",
                    call.name
                )),
            )
            .await?;

            return Ok(());
        };

        if let Err(message) = crate::tools::validate::against_entry(entry, arguments) {
            self.settle_inline(call, DeliveryKind::Rejected(message))
                .await?;

            return Ok(());
        }

        // THE ARGUMENT EXTRACTION (`harness.ts:14578-14603`).
        let (input, label, allow_family_writes) =
            crate::tools::thread_fork::parse_fork_arguments(arguments);

        if input.is_empty() {
            self.settle_inline(
                call,
                DeliveryKind::Rejected("threadFork requires a non-empty input task.".to_owned()),
            )
            .await?;

            return Ok(());
        }

        let timeout_ms = crate::tools::thread_fork::resolve_fork_timeout_ms(
            arguments.get("timeoutMs").and_then(Value::as_u64),
            None,
        );

        // THE HOST SEAM: a session-less call answers the session-required door the `delegate`
        // door keeps (the creation leg needs the session's ledger and lane machinery).
        let Some(host) = self.input.delegation.clone() else {
            let message = "threadFork needs a session harness, and this call has none. Send the \
                 call through a session's tool route."
                .to_owned();

            self.settle_inline(
                call,
                DeliveryKind::Result(Box::new(crate::tools::result::failed_outcome(
                    crate::tools::thread_fork::THREAD_FORK_NAME,
                    &message,
                    std::time::Instant::now(),
                ))),
            )
            .await?;

            return Ok(());
        };

        // THE COMMITTED TRANSCRIPT AT THE REQUEST INSTANT (`Run::history` — the model-facing
        // committed view, never the live queue; the materializer clones it).
        let transcript = self.history.clone();

        let request = crate::ports::ForkRequest {
            transcript,
            call_id: call.id.clone(),
            scope: self.scope.clone(),
            input,
            label,
            allow_family_writes,
            timeout_ms,
            thread_id: self.input.thread_id.clone(),
            agent: self.agent_name.clone(),
            model: self.input.agent.model.clone(),
            source_branch_id: self
                .input
                .agent
                .branch
                .as_ref()
                .map(|claim| claim.branch_id.clone()),
            depth: self.depth,
            lineage: self.input.agent.lineage.clone(),
        };

        // THE CREATION LEG: every refusal here is `failBranchTool`'s rejected shape.
        let handle = match host
            .begin_branch_with_options(request, self.input.run_options.clone())
            .await
        {
            Ok(handle) => handle,
            Err(message) => {
                self.settle_inline(call, DeliveryKind::Rejected(message))
                    .await?;

                return Ok(());
            }
        };

        // THE FORK MAP (`harness.ts:14735-14736`): the pair a `toolCancel` of this live call
        // and the cancelled/failed delivery sentences resolve through. It outlives the branch
        // until this run's terminalization purge.
        crate::tools::thread_fork::install_fork_call(&self.scope, &call.id, &handle.branch_id);

        // THE ANNOUNCEMENT (`announcePending` — a branch run IS background work on the
        // requester's board), then the sync-group join: the group ONLY for an explicit
        // `async: false` (`call_async == false` for this declared-async name).
        self.emit_async_pending_call(&call.id, &call.name).await;

        let group = if call_async {
            None
        } else {
            self.sync_group
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(call.id.clone());

            Some(Arc::clone(&self.sync_group))
        };

        let board = Arc::clone(&self.input.scheduler.board);
        let delivery_tx = self.delivery_tx.clone();
        let wake = self.input.scheduler.wake().clone();
        let agent_key = self.agent_key.clone();
        let raw_arguments = call.arguments.clone();
        let timeout = timeout_ms;

        let scheduled = Arc::clone(&board).schedule(
            crate::scheduler::ScheduleSpec {
                scope: self.scope.clone(),
                agent: agent_key.clone(),
                call_id: call.id.clone(),
                name: call.name.clone(),
                parent: Some(self.input.signal.clone()),
            },
            move |token: CancellationToken| {
                let host = host.clone();

                async move {
                    // THE DETACHED LEG: one await on the branch's own lane. The task token
                    // cascades into the branch (a `toolCancel` of the fork call aborts it),
                    // the timeout arms the branch's OWN clock, and the settlement delivers
                    // through the ordinary W5b-i machinery below.
                    let started = std::time::Instant::now();
                    let outcome = host.await_branch(handle, token, timeout).await;

                    Ok::<_, String>(crate::tools::thread_fork::settlement_outcome(
                        &outcome, started,
                    ))
                }
            },
            move |task| {
                // The ordinary settlement classifier (`deliverTask`'s classification lives in
                // `settle_delivery`; this closure only routes and releases the gate).
                let kind = match task.status() {
                    ScheduledTaskStatus::Cancelled => DeliveryKind::Cancelled,
                    _ if task.failed() => DeliveryKind::Failed(failure_text(task)),
                    _ => match task.stored_result().and_then(|stored| {
                        stored
                            .downcast_ref::<crate::ports::ToolExecOutcome>()
                            .cloned()
                    }) {
                        Some(outcome) => DeliveryKind::Result(Box::new(outcome)),
                        None => DeliveryKind::Failed(
                            "The tool call settled without a result payload.".to_owned(),
                        ),
                    },
                };

                let drained = match &group {
                    Some(group) => {
                        let mut members = group
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);

                        members.retain(|id| id != task.call_id());
                        members.is_empty()
                    }
                    None => true,
                };

                let duration_ms = match &kind {
                    DeliveryKind::Result(_) => 0,
                    _ => board.now_ms().saturating_sub(task.started_at_ms()),
                };

                let _ = delivery_tx.send(Delivery {
                    call: HarnessToolCall {
                        id: task.call_id().to_owned(),
                        name: task.name().to_owned(),
                        arguments: raw_arguments.clone(),
                    },
                    kind,
                    duration_ms,
                });

                if drained {
                    wake.wake(&agent_key);
                }
            },
        );

        if let Err(error) = scheduled {
            // The fork arm's schedule failure carries the same fallback as the launch round's
            // (`api-error` — the classifier's answer for a non-abort death without a retry
            // frame).
            return Err(Failure {
                message: error.to_string(),
                cancelled: false,
                stop_reason: Some("api-error"),
            });
        }

        // THE TALLY: the fork call became scheduled work here, exactly like every other call.
        self.tool_calls = self.tool_calls.saturating_add(1);
        *self.tool_names.entry(call.name.clone()).or_insert(0) += 1;

        Ok(())
    }

    /// The inline-answer door (`immediateResult`): one delivery, settled NOW through the
    /// ordinary commit path — the transcript insert at the call-order slot, the
    /// `tool_result` frame with the board AFTER the answer, the `tool.after` hook, the
    /// drained check and the dirty flag.
    async fn settle_inline(
        &mut self,
        call: &HarnessToolCall,
        kind: DeliveryKind,
    ) -> Result<(), Failure> {
        self.settle_delivery(Delivery {
            call: call.clone(),
            kind,
            duration_ms: 0,
        })
        .await
    }

    /// Issue 0019's RECORD DOOR: probe the child record — ONLY a call that started a child
    /// owes an account (`harness.ts:12943-12950`: an ordinary tool dropped by a cancellation
    /// or a dead run was never promised one, and reprinting those would change the
    /// transcript of every aborted run for no benefit). The debt is stored, not the text:
    /// at doors 1, 2 and 4 the child may still be running, and AC1 puts the source of truth
    /// for the content in the LEDGER.
    fn record_owed_delivery(&self, call: &HarnessToolCall) {
        let Some(runs) = self.input.agent_runs.as_ref() else {
            return;
        };

        let Some((invocation_id, thread_id)) = runs.owed_child(&self.scope, &call.id) else {
            return;
        };

        record_owed_debt(
            &self.agent_key,
            OwedDebt {
                scope: self.scope.clone(),
                call_id: call.id.clone(),
                name: call.name.clone(),
                invocation_id,
                thread_id,
            },
        );
    }

    /// Issue 0019 door 4, the loud one: a run that exhausts its turn budget, throws, or
    /// reaches its cancellation exit releases its whole scope WITHOUT notifying, so a
    /// delegated result that had not landed yet used to die on the board. Reading the board's
    /// own pending view is what makes this honest: every task the release drops is judged by
    /// the child probe, so an ordinary in-flight tool contributes nothing
    /// (`harness.ts:12983-12991`).
    fn record_owed_abandonments(&self) {
        let Some(runs) = self.input.agent_runs.as_ref() else {
            return;
        };

        for task in self.input.scheduler.board.pending_of_scope(&self.scope) {
            let Some((invocation_id, thread_id)) = runs.owed_child(&self.scope, &task.call_id)
            else {
                continue;
            };

            record_owed_debt(
                &self.agent_key,
                OwedDebt {
                    scope: self.scope.clone(),
                    call_id: task.call_id.clone(),
                    name: task.name.clone(),
                    invocation_id,
                    thread_id,
                },
            );
        }
    }

    /// Pays every debt this conversation owes, at the top of its next turn — the account
    /// re-enters through this run's own history: at the CALL's slot whenever the transcript
    /// still carries it (the ordinary late arrival), and as a labelled system entry when the
    /// slot was rolled away (this crate's rollback model: a failed run hands the store the
    /// ORIGINAL transcript, so an exhausted/cancelled run's slots are gone with it). TS's
    /// placeholder-upgrade branch (IT19 RB) has no live counterpart here — the crate has no
    /// interrupted-result synthesis to upgrade — so an existing result simply stands (AC3).
    fn pay_owed_deliveries(&mut self) {
        // The handle is CLONED out first: `owed_account` runs under the store's own lock, and
        // the borrow must not span the `&mut self` insert below.
        let Some(runs) = self.input.agent_runs.clone() else {
            return;
        };

        for debt in take_owed_deliveries(&self.agent_key) {
            let answered = self.history.iter().any(|message| {
                matches!(
                    message,
                    HarnessMessage::Tool { tool_call_id, .. } if tool_call_id == &debt.call_id
                )
            });

            if answered {
                continue;
            }

            let Some(account) = runs.owed_account(&debt.invocation_id, &debt.scope, &debt.call_id)
            else {
                continue;
            };

            if self.insert_tool_result(
                &debt.call_id,
                &debt.name,
                account.clone(),
                Vec::new(),
                HarnessToolOutcome::Completed,
            ) {
                continue;
            }

            // The slot is gone. Append the account on the channel a mailbox message uses,
            // labelled so neither the model nor a reader can mistake it for the caller's own
            // words, and naming the child it describes (AC1 — TS `harness.ts:13150-13166`).
            let content = format!(
                "A delegated run (invocation \"{}\"{}) finished after its parent turn ended, so \
                 its result could not be attached to the original call. This is the account that \
                 run produced, reported once here: {}",
                debt.invocation_id,
                debt.thread_id
                    .as_ref()
                    .map(|thread| format!(" in conversation \"{thread}\""))
                    .unwrap_or_default(),
                account
            );

            self.history.push(assign_message_id(
                HarnessMessage::System {
                    content,
                    included: None,
                    message_id: None,
                },
                &self.history,
            ));
        }
    }

    /// The `async.pending` announcement (`announcePending`, `harness.ts:13232-13244`): the
    /// live board PLUS one call (`elapsedMs: 0` — it starts now), `has`-guarded. The ordinary
    /// launch path and the W7b fork arm announce through this one door.
    async fn emit_async_pending_call(&mut self, call_id: &str, name: &str) {
        let Some(bus) = self.input.plugin_bus.as_ref() else {
            return;
        };

        if !bus.has(LifecycleEvent::AsyncPending) {
            return;
        }

        let mut pending: Vec<PendingTool> = self
            .pending_wire()
            .into_iter()
            .map(|entry| PendingTool {
                call_id: entry.call_id,
                name: entry.name,
                elapsed_ms: entry.elapsed_ms,
            })
            .collect();

        pending.push(PendingTool {
            call_id: call_id.to_owned(),
            name: name.to_owned(),
            elapsed_ms: 0,
        });

        let _ = bus
            .emit(
                LifecycleEvent::AsyncPending,
                Payload::AsyncPending(AsyncLifecycle {
                    agent: self.agent_key.clone(),
                    pending,
                }),
            )
            .await;
    }

    /// Commits one delivery into the transcript and the event stream (`deliverTask`'s
    /// body, `harness.ts:12517-12872` projected onto this crate's shapes).
    async fn settle_delivery(&mut self, delivery: Delivery) -> Result<(), Failure> {
        // A completed non-empty error is data that must survive a concurrent abort. Inspect it
        // BEFORE the aborted/inactive door: otherwise a late host `{error:"remote refused"}`, a
        // transport failure, or a policy failure disappears into the expected cancellation. Only
        // deliveries with no completed error take the historical discard/debt path.
        let completed_error = completed_error_message(&delivery.kind);
        if self.input.signal.is_cancelled() && completed_error.is_none() {
            // The aborted/inactive door (`harness.ts:12537-12567`): a cancelled run discards late
            // results — and issue 0019's door 1 records the DEBT where the result used to die.
            self.record_owed_delivery(&delivery.call);
            return Ok(());
        }

        // The `settled` half of the tally (W6): this delivery's outcome is being PROCESSED
        // here, which is issue 0032's definition — a call the stop caught mid-flight (the
        // guard above returned) never counts.
        self.tool_settled = self.tool_settled.saturating_add(1);

        let mut result_ok = None;
        let (content, outcome_kind, duration_ms, attachments, panels, media) = match delivery.kind {
            DeliveryKind::Result(outcome) => {
                result_ok = outcome.result_ok;
                let cancelled = self.input.signal.is_cancelled();
                // Failure precedence is structural, not a string-prefix special case. Any completed
                // non-empty error stays FAILED when the run token is cancelled at the same instant;
                // only a genuinely cancelled delivery (or an errorless failed result) becomes
                // HarnessToolOutcome::Cancelled.
                let kind = if outcome.ok && completed_error.is_none() {
                    HarnessToolOutcome::Completed
                } else if cancelled && completed_error.is_none() {
                    HarnessToolOutcome::Cancelled
                } else {
                    HarnessToolOutcome::Failed
                };

                // `durationMs` rides only a call that EXECUTED: an immediate validation
                // failure executed and reports nothing (`types/index.ts:1903-1909`).
                let duration = if outcome.duration_ms == 0 && !outcome.ok {
                    None
                } else {
                    Some(outcome.duration_ms)
                };

                (
                    outcome.content,
                    kind,
                    duration,
                    outcome.attachments,
                    outcome.panels,
                    outcome.media,
                )
            }
            DeliveryKind::Failed(text) => (
                text,
                HarnessToolOutcome::Failed,
                Some(delivery.duration_ms),
                Vec::new(),
                None,
                None,
            ),
            // The cancelled sentence, TS's own (`harness.ts:12663`) — UNLESS the released call
            // was a `delegate` (W7): the door traces every live delegation by
            // `(run_scope, call_id)`, and the release's envelope is rebuilt from the child's
            // terminal facts through that trace (`releasedDelegateResultOf`,
            // `harness.ts:6908-6960`). The trace carries the envelope the door computed when
            // the child settled — a release races the child, and the child may have answered
            // anyway — so the arm AWAITs it (the door fills the trace just before its body
            // ends; the child always settles once its linked token fires). A trace that is
            // gone (the door never ran it, or the run purged it) keeps the generic sentence.
            DeliveryKind::Cancelled => {
                let trace = crate::tools::delegate::take_trace(&self.scope, &delivery.call.id);

                match trace {
                    Some(trace) => {
                        let envelope = trace.envelope.await.unwrap_or_else(|_| {
                            format!(
                                "Tool call \"{}\" ({}) was cancelled before it completed; no result is available.",
                                delivery.call.name, delivery.call.id
                            )
                        });

                        (
                            envelope,
                            HarnessToolOutcome::Cancelled,
                            Some(delivery.duration_ms),
                            Vec::new(),
                            None,
                            None,
                        )
                    }
                    // THE FORK VARIANT (W7b, `harness.ts:12663-12668`): a fork is the one
                    // background call whose work survives its own cancellation — the branch
                    // committed a transcript and the two read doors answer by `branch-N` — so
                    // the sentence names the branch instead of reporting "no result". Every
                    // other cancelled call (and a fork whose map entry is gone) keeps the
                    // historical sentence byte for byte.
                    None => {
                        match crate::tools::thread_fork::branch_of_call(
                            &self.scope,
                            &delivery.call.id,
                        ) {
                            Some(branch_id) => (
                                crate::tools::thread_fork::cancelled_fork_sentence(
                                    &delivery.call,
                                    &branch_id,
                                ),
                                HarnessToolOutcome::Cancelled,
                                Some(delivery.duration_ms),
                                Vec::new(),
                                None,
                                None,
                            ),
                            None => (
                                format!(
                                    "Tool call \"{}\" ({}) was cancelled before it completed; no result is available.",
                                    delivery.call.name, delivery.call.id
                                ),
                                HarnessToolOutcome::Cancelled,
                                Some(delivery.duration_ms),
                                Vec::new(),
                                None,
                                None,
                            ),
                        }
                    }
                }
            }
            // NEVER EXECUTED: the explanation is the content and no span is reported
            // (`immediateResult`'s `rejected` arm, `harness.ts:13176-13208` +
            // `types/index.ts:1903-1909`).
            DeliveryKind::Rejected(message) => (
                message,
                HarnessToolOutcome::Rejected,
                None,
                Vec::new(),
                None,
                None,
            ),
        };

        let is_error = outcome_kind != HarnessToolOutcome::Completed;

        // The insert at the CALL-ORDER slot (`resultInsertIndex`, `harness.ts:11862-11894`).
        // A DECLINED insert (already answered, or the originating block is gone) does NOT
        // stop the delivery: TS still emits the `tool_result` event and raises its debt
        // (`harness.ts:12786-12788`) — the answer exists and nobody has it. Issue 0019's
        // door 3 IS that debt now: the decline records the owed account (the child probe
        // judges it), and the event below stays unconditional, exactly as TS's is.
        let inserted = self.insert_tool_result(
            &delivery.call.id,
            &delivery.call.name,
            content.clone(),
            attachments,
            outcome_kind,
        );

        if !inserted {
            self.record_owed_delivery(&delivery.call);
        }

        // `pending` is the board AFTER the removal (the settle tail releases before it
        // notifies, `scheduler.ts:230-232`). The drained fact is read BEFORE the event
        // moves the list into it.
        let pending = self.pending_wire();
        let board_drained = pending.is_empty();

        self.emit(HarnessEvent::ToolResult {
            agent: PRIMARY_AGENT.to_owned(),
            name: delivery.call.name.clone(),
            content: content.clone(),
            is_error,
            call_id: Some(delivery.call.id.clone()),
            outcome: Some(outcome_kind),
            ui: panels.and_then(value_to_panels).unwrap_or_default(),
            media: media.and_then(value_to_media).unwrap_or_default(),
            duration_ms,
            // The reference omits an empty list: absence tells the projector to prune only the
            // settled call, while `Some([])` remains available for an authoritative drain.
            pending: (!pending.is_empty()).then_some(pending),
            thread: Some(self.thread()),
        });

        // The `tool.after` hook (R2): the call, its result and why it ended.
        if let Some(bus) = self.input.plugin_bus.as_ref()
            && bus.has(LifecycleEvent::ToolAfter)
        {
            let contribution = bus
                .emit(
                    LifecycleEvent::ToolAfter,
                    Payload::ToolAfter(ToolAfterPayload {
                        run: self.lifecycle(),
                        call: delivery.call.clone(),
                        call_id: delivery.call.id.clone(),
                        content,
                        is_error,
                        outcome: outcome_kind,
                        duration_ms: duration_ms.unwrap_or(0),
                        result_ok,
                    }),
                )
                .await;

            if let Some(message) = contribution.error {
                // The tool result is already in the transcript; preserve that committed round
                // while reporting the remote acknowledgement as a non-cancelled API failure.
                self.preserve_history_on_stop = true;
                return Err(Failure {
                    message,
                    cancelled: false,
                    stop_reason: Some("remote-callback"),
                });
            }
        }

        // `async.drained` fires on the transition where THIS agent's board became empty,
        // per delivery (`harness.ts:12866-12871`) — the drained list is what is STILL
        // running, never the call just delivered.
        if board_drained {
            self.emit_async_drained().await;
        }

        self.dirty = true;

        // The tool result and any already committed assistant history are now in `self.history`.
        // Preserve that round and return a NON-CANCELLED failure when cancellation raced a completed
        // error. Without this exit the next loop-head abort check would erase the error and roll the
        // history back as an ordinary cancellation.
        if self.input.signal.is_cancelled()
            && let Some(message) = completed_error
        {
            self.preserve_history_on_stop = true;
            return Err(Failure {
                message,
                cancelled: false,
                stop_reason: Some("remote-callback"),
            });
        }
        Ok(())
    }

    /// Drains the delivery channel and commits every settlement (`drainMailbox`'s
    /// coalescing rule: what landed before this turn is ALL of it, so simultaneous
    /// completions cost one turn).
    async fn drain_deliveries(&mut self) -> Result<(), Failure> {
        while let Ok(delivery) = self.deliveries.try_recv() {
            self.settle_delivery(delivery).await?;
        }
        Ok(())
    }

    /// The `async.drained` announcement, `has`-guarded.
    async fn emit_async_drained(&mut self) {
        let Some(bus) = self.input.plugin_bus.as_ref() else {
            return;
        };

        if !bus.has(LifecycleEvent::AsyncDrained) {
            return;
        }

        let _ = bus
            .emit(
                LifecycleEvent::AsyncDrained,
                Payload::AsyncDrained(AsyncLifecycle {
                    agent: self.agent_key.clone(),
                    pending: Vec::new(),
                }),
            )
            .await;
    }

    /// The `tool.before` hook, `has`-guarded (`harness.ts:13281-13292`).
    async fn emit_tool_before(&self, call: &HarnessToolCall) {
        let Some(bus) = self.input.plugin_bus.as_ref() else {
            return;
        };

        if !bus.has(LifecycleEvent::ToolBefore) {
            return;
        }

        let _ = bus
            .emit(
                LifecycleEvent::ToolBefore,
                Payload::ToolBefore(ToolBeforePayload {
                    run: self.lifecycle(),
                    call: call.clone(),
                }),
            )
            .await;
    }

    /// The canonical writer of one tool result (`insertToolMessage`,
    /// `harness.ts:12031-12086` + `resultInsertIndex`). Returns false when there is
    /// nothing to insert: already answered, or the originating block is gone.
    fn insert_tool_result(
        &mut self,
        call_id: &str,
        name: &str,
        content: String,
        attachments: Vec<crate::contract::HarnessAttachment>,
        outcome_kind: HarnessToolOutcome,
    ) -> bool {
        let answered = self.history.iter().any(|message| {
            matches!(
                message,
                HarnessMessage::Tool {
                    tool_call_id, ..
                } if tool_call_id == call_id
            )
        });

        if answered {
            return false;
        }

        // The requesting assistant block, scanned back (`resultInsertIndex`).
        let Some(assistant_index) = self.history.iter().rposition(|message| {
            matches!(
                message,
                HarnessMessage::Assistant { tool_calls, .. }
                if tool_calls.iter().any(|call| call.id == call_id)
            )
        }) else {
            return false;
        };

        let HarnessMessage::Assistant { tool_calls, .. } = &self.history[assistant_index] else {
            return false;
        };

        let order: Vec<String> = tool_calls.iter().map(|call| call.id.clone()).collect();
        let Some(target) = order.iter().position(|id| id == call_id) else {
            return false;
        };

        // Walk the contiguous tool run: a recorded result for a LATER call stays after
        // this one, which is what makes an out-of-order completion land in its own slot.
        let mut insert_at = assistant_index + 1;

        while insert_at < self.history.len() {
            let HarnessMessage::Tool { tool_call_id, .. } = &self.history[insert_at] else {
                break;
            };

            let existing = order.iter().position(|id| id == tool_call_id);

            if existing.is_some_and(|position| position > target) {
                break;
            }

            insert_at += 1;
        }

        // The `outcome` key follows `core/tool-outcome.ts` `storedOutcomeEntry`: only a
        // NON-`completed` classification is stored. The insert is a canonical creation point
        // (TS's `insertToolMessage`, `harness.ts:12050-12074`), so the result mints its
        // `messageId` against the transcript as it is BEFORE the splice.
        let result = assign_message_id(
            HarnessMessage::Tool {
                content,
                tool_call_id: call_id.to_owned(),
                name: name.to_owned(),
                attachments,
                outcome: crate::contract::stored_outcome_entry(outcome_kind),
                included: None,
                message_id: None,
            },
            &self.history,
        );

        self.history.insert(insert_at, result);

        true
    }
}

/// The reserved per-call `async` switch, read TOLERANTLY from the RAW arguments
/// (`readCallAsyncSwitch`, `harness.ts:1289-1310`): malformed JSON, a non-object
/// payload, an absent key and a non-boolean value all answer `None` ("no switch"), so
/// counting and mode resolution never throw and the authoritative parse still reports
/// what it reports. A tool that OWNS an `async` parameter answers `None` too — the
/// property is the tool's argument then.
fn read_raw_async_switch(raw: &str, owns_async_parameter: bool) -> Option<bool> {
    if owns_async_parameter {
        return None;
    }

    let trimmed = raw.trim();

    if trimmed.is_empty() {
        return None;
    }

    serde_json::from_str::<Value>(trimmed)
        .ok()?
        .get("async")
        .and_then(Value::as_bool)
}

/// THE REQUEST COPY (`requestCopyOf`, `harness.ts:12147-12148`):
/// `withoutWithheldReasoning(withIncluded(message))`.
///
/// `withIncluded` (`core/agent.ts:476-503`) strips `messageId` from every copy - the id is an
/// address in CANONICAL state, never a model-facing field - and keeps a flag key only when it
/// is exactly `false`; `withoutWithheldReasoning` (`core/agent.ts:518-526`) then resolves a
/// reasoning-withheld assistant's thinking text OUT of the copy and drops the flag key, so
/// the ABSENCE of `reasoning` is the wire signal the transport's echo decision reads. An
/// emitted entry never carries `included: false` (the skip filter in `request_messages`
/// already removed it), so the copy carries NO flag key at all: a request object is
/// flag-free on both axes, exactly what it was before the flags existed. `outcome`
/// deliberately RIDES (`core/agent.ts:456-460`): the transport field-selects the tool wire
/// shape, so a provider payload is byte-identical with or without the key.
pub(crate) fn request_copy_of(message: &HarnessMessage) -> HarnessMessage {
    match message {
        HarnessMessage::System { content, .. } => HarnessMessage::System {
            content: content.clone(),
            included: None,
            message_id: None,
        },
        HarnessMessage::User {
            content,
            attachments,
            ..
        } => HarnessMessage::User {
            content: content.clone(),
            attachments: attachments.clone(),
            included: None,
            message_id: None,
        },
        HarnessMessage::Assistant {
            content,
            tool_calls,
            reasoning,
            reasoning_included,
            ..
        } => HarnessMessage::Assistant {
            content: content.clone(),
            tool_calls: tool_calls.clone(),
            // The thinking text rides UNLESS the flag withholds it; the flag itself never
            // rides (absence is the signal).
            reasoning: match reasoning_included {
                Some(false) => None,
                _ => reasoning.clone(),
            },
            included: None,
            reasoning_included: None,
            message_id: None,
        },
        HarnessMessage::Tool {
            content,
            tool_call_id,
            name,
            attachments,
            outcome,
            ..
        } => HarnessMessage::Tool {
            content: content.clone(),
            tool_call_id: tool_call_id.clone(),
            name: name.clone(),
            attachments: attachments.clone(),
            outcome: *outcome,
            included: None,
            message_id: None,
        },
    }
}

/// The request-only `withheld` placeholder for one switched-off result
/// (`projectTranscript`, `harness.ts:12236-12246`). The note is TS's sentence, word for
/// word: the slot stays so an emitted `tool_calls[]` is never half-answered, and the content
/// says the call FINISHED, so the model never re-runs it for a missing answer. NEVER committed.
fn withheld_placeholder(call_id: &str, name: &str) -> HarnessMessage {
    let mut entry = serde_json::Map::new();

    entry.insert("status".to_owned(), json!("withheld"));
    entry.insert("callId".to_owned(), json!(call_id));
    entry.insert("name".to_owned(), json!(name));
    entry.insert(
        "note".to_owned(),
        json!("The result of this tool call is withheld from your context, so its content is not available to you. The call already finished; do not re-run it just because the answer is missing."),
    );

    HarnessMessage::Tool {
        content: Value::Object(entry).to_string(),
        tool_call_id: call_id.to_owned(),
        name: name.to_owned(),
        attachments: Vec::new(),
        outcome: None,
        included: None,
        message_id: None,
    }
}

// ---------------------------------------------------------------------------
// Stable message ids (`core/message-id.ts`, context T1)
// ---------------------------------------------------------------------------

/// The runtime's own id spelling (`MESSAGE_ID_PREFIX`, `core/message-id.ts:57`). A host may
/// put any non-empty string in the key; this prefix is what the minting sequence understands.
pub const MESSAGE_ID_PREFIX: &str = "msg-";

/// The numeric part of a `msg-<n>` id, or 0 when the value is absent, not in that spelling,
/// or not a positive integer (an opaque host id). 0 means "contributes nothing to the max",
/// which is why the runtime's ids start at 1 (`messageIdSequenceOf`, `core/message-id.ts:65-73`;
/// TS's `Number.isSafeInteger` guard maps to the `u64` parse here).
fn message_id_sequence_of(id: &str) -> u64 {
    let Some(body) = id.strip_prefix(MESSAGE_ID_PREFIX) else {
        return 0;
    };

    if body.is_empty() || body.starts_with('0') || !body.bytes().all(|byte| byte.is_ascii_digit()) {
        return 0;
    }

    body.parse().unwrap_or(0)
}

/// The id for ONE message about to enter `transcript`: one above the highest numeric id it
/// already carries, skipping anything present verbatim (`nextMessageIdOf`,
/// `core/message-id.ts:88-105`). There is deliberately NO process-wide counter - the id is
/// derived from the transcript it lives in, which is what makes ids reproducible while
/// staying collision-free without shared state.
pub fn next_message_id(transcript: &[HarnessMessage]) -> String {
    let mut taken: HashSet<String> = HashSet::new();
    let mut sequence = 0u64;

    for message in transcript {
        let Some(id) = message.message_id() else {
            continue;
        };

        taken.insert(id.to_owned());
        sequence = sequence.max(message_id_sequence_of(id));
    }

    let mut next = sequence + 1;

    while taken.contains(&format!("{MESSAGE_ID_PREFIX}{next}")) {
        next += 1;
    }

    format!("{MESSAGE_ID_PREFIX}{next}")
}

/// Attach the id to a canonical message as it is CREATED (`assignMessageId`,
/// `core/message-id.ts:161-171`). Every turn-path creation point mints against the transcript
/// as it is BEFORE the append; a COPY (the projection, a restore, a fork) carries the source's
/// id and never re-mints - re-minting on a copy is what would stop the id being an identity.
/// The enum's declaration order puts `messageId` last, so the key order matches TS's
/// "written LAST" rule (`core/message-id.ts:156-160`).
pub fn assign_message_id(message: HarnessMessage, transcript: &[HarnessMessage]) -> HarnessMessage {
    set_message_id(message, next_message_id(transcript))
}

/// Backfill a transcript that lacks ids (`createMessageIdAllocator`'s read rule, the snapshot
/// reader's walk at `core/snapshot.ts:300-332`): an entry that already carries one keeps it
/// VERBATIM (a copy never re-mints, and a well-formed copied id still moves the ceiling), an
/// entry without one gets the next free id. `restore -> snapshot` hands the same document back
/// unchanged, which is the idempotence property the rule exists for. An empty or non-`msg-<n>`
/// id is carried verbatim and never counted (`messageIdOf`, `core/message-id.ts:79-84`).
pub fn backfill_message_ids(messages: Vec<HarnessMessage>) -> Vec<HarnessMessage> {
    let mut taken: HashSet<String> = HashSet::new();
    let mut sequence = 0u64;

    for message in &messages {
        if let Some(id) = message.message_id() {
            taken.insert(id.to_owned());
            sequence = sequence.max(message_id_sequence_of(id));
        }
    }

    messages
        .into_iter()
        .map(|message| {
            match message.message_id() {
                // Copy, never re-mint.
                Some(id) => {
                    sequence = sequence.max(message_id_sequence_of(id));
                    message
                }
                None => {
                    let mut next = sequence + 1;

                    while taken.contains(&format!("{MESSAGE_ID_PREFIX}{next}")) {
                        next += 1;
                    }

                    sequence = next;
                    taken.insert(format!("{MESSAGE_ID_PREFIX}{next}"));

                    set_message_id(message, format!("{MESSAGE_ID_PREFIX}{next}"))
                }
            }
        })
        .collect()
}

/// The shared setter both mint paths end in: the id is WRITTEN (never read back), and the
/// enum's declaration order keeps it in the last key slot (`core/message-id.ts:156-160`).
fn set_message_id(message: HarnessMessage, id: String) -> HarnessMessage {
    let id = Some(id);

    match message {
        HarnessMessage::System {
            content, included, ..
        } => HarnessMessage::System {
            content,
            included,
            message_id: id,
        },
        HarnessMessage::User {
            content,
            attachments,
            included,
            ..
        } => HarnessMessage::User {
            content,
            attachments,
            included,
            message_id: id,
        },
        HarnessMessage::Assistant {
            content,
            tool_calls,
            reasoning,
            included,
            reasoning_included,
            ..
        } => HarnessMessage::Assistant {
            content,
            tool_calls,
            reasoning,
            included,
            reasoning_included,
            message_id: id,
        },
        HarnessMessage::Tool {
            content,
            tool_call_id,
            name,
            attachments,
            outcome,
            included,
            ..
        } => HarnessMessage::Tool {
            content,
            tool_call_id,
            name,
            attachments,
            outcome,
            included,
            message_id: id,
        },
    }
}

/// The request-only pending placeholder for one unanswered call
/// (`projectTranscript`, `harness.ts:12271-12287`). The note is TS's sentence, word for
/// word; a call the board does not know (refused before scheduling, or abandoned) gets
/// the "has not produced a result yet" spelling. NEVER committed.
fn pending_placeholder(call_id: &str, name: &str, elapsed: Option<&u64>) -> HarnessMessage {
    let mut entry = serde_json::Map::new();

    entry.insert("status".to_owned(), json!("pending"));
    entry.insert("callId".to_owned(), json!(call_id));
    entry.insert("name".to_owned(), json!(name));

    if let Some(elapsed) = elapsed {
        entry.insert("elapsedMs".to_owned(), json!(elapsed));
    }

    entry.insert(
        "note".to_owned(),
        json!(if elapsed.is_some() {
            "This tool call is still running in the background. Its real result arrives in a later turn; use toolCancel with this callId to abandon it."
        } else {
            "This tool call has not produced a result yet."
        }),
    );

    HarnessMessage::Tool {
        content: Value::Object(entry).to_string(),
        tool_call_id: call_id.to_owned(),
        name: name.to_owned(),
        attachments: Vec::new(),
        outcome: None,
        included: None,
        message_id: None,
    }
}

/// The id guard (`assertToolCallIds`, `harness.ts:12306-12319`): an empty id or a
/// duplicate within one message rolls the turn back before anything launches. The
/// duplicate's id is echoed through a 200-character clip (`toolCallIdEcho`'s preview
/// bound; this port clips the string itself, the "count" half of TS's preview belongs to
/// serialized objects and never reaches a plain id).
fn assert_tool_call_ids(calls: &[ToolCall]) -> Result<(), Failure> {
    let mut seen: Vec<&str> = Vec::new();

    for call in calls {
        if call.id.trim().is_empty() {
            return Err(Failure {
                message: format!(
                    "Agent \"{PRIMARY_AGENT}\" requested a tool call with an empty id; the turn is malformed."
                ),
                cancelled: false,
                // The id guard's throw lands in the run's catch exactly like any other
                // non-provider failure: `api-error` is the classifier's fallback answer.
                stop_reason: Some("api-error"),
            });
        }

        if seen.contains(&call.id.as_str()) {
            let echo: String = call.id.chars().take(200).collect();

            return Err(Failure {
                message: format!(
                    "Agent \"{PRIMARY_AGENT}\" requested tool call id {echo} more than once in one turn; refusing to execute an ambiguous call."
                ),
                cancelled: false,
                stop_reason: Some("api-error"),
            });
        }

        seen.push(&call.id);
    }

    Ok(())
}

/// The response of one successful request, tagged with the attempt that produced it.
struct StreamedResponse {
    response: crate::transport::StreamResult,
    /// The 1-based attempt index that succeeded, which the commit boundary reports.
    attempt: u64,
}

/// The policy a bare executor test executes with: every seeded declaration is both `declared` and
/// `enabled`, there are no created names, subagents or session switches.
///
/// This is the FALLBACK only. A real store supplies [`TurnInput::tool_ledger`] and the call uses
/// that live snapshot instead, which is what keeps `withheld` and the enabled/created sets current
/// (T15-F1). Keeping the fallback here rather than at the call site states the posture once.
fn declarations_policy(declarations: &[ToolDecl]) -> crate::ports::ToolPolicy {
    let names: Vec<String> = declarations.iter().map(|decl| decl.name.clone()).collect();

    crate::ports::ToolPolicy {
        enabled: names.clone(),
        declared: names,
        created: Vec::new(),
        subagents: Vec::new(),
        withheld: Vec::new(),
    }
}

/// Parses a call's raw JSON argument string.
///
/// # Errors
///
/// TS's malformed-JSON sentence, naming the tool and the parse failure.
fn parse_arguments(name: &str, raw: &str) -> Result<Value, String> {
    if raw.trim().is_empty() {
        return Ok(Value::Object(serde_json::Map::new()));
    }

    serde_json::from_str(raw)
        .map_err(|error| format!("Tool \"{name}\" received malformed JSON arguments: {error}"))
}

/// Maps a provider stop reason onto the contract enum (`contract::HarnessStopReason`).
#[must_use]
fn stop_reason_enum(reason: Option<&str>) -> HarnessStopReason {
    match reason {
        Some("length") => HarnessStopReason::Length,
        Some("tool_calls") => HarnessStopReason::ToolCalls,
        _ => HarnessStopReason::Stop,
    }
}

/// The runtime's tool calls are the recorded ones; only the field names differ
/// (`contract::ToolCall` vs `HarnessToolCall`).
fn to_harness_calls(calls: &[ToolCall]) -> Vec<HarnessToolCall> {
    calls
        .iter()
        .map(|call| HarnessToolCall {
            id: call.id.clone(),
            name: call.name.clone(),
            arguments: call.arguments.clone(),
        })
        .collect()
}

/// Decodes the panels a tool attached, which the ports seam carries as untyped JSON.
fn value_to_panels(value: Value) -> Option<Vec<crate::contract::ToolUiPanel>> {
    serde_json::from_value(value).ok()
}

/// Decodes the media descriptors a tool attached.
fn value_to_media(value: Value) -> Option<Vec<crate::contract::ToolMediaDescriptor>> {
    serde_json::from_value(value).ok()
}

/// Sleeps between retries, waking immediately on an abort (`agent.ts:664-666`
/// `waitForRetry`). Returns true when the abort is what ended the wait.
async fn abort_aware_sleep(signal: &CancellationToken, delay: Duration) -> bool {
    tokio::select! {
        biased;
        () = signal.cancelled() => true,
        () = tokio::time::sleep(delay) => false,
    }
}

/// The JSON a caller can print for one outcome, kept for diagnostics and tests.
#[must_use]
pub fn outcome_document(outcome: &TurnOutcome) -> Value {
    json!({
        "error": outcome.error,
        "cancelled": outcome.cancelled,
        "stopReason": outcome.stop_reason,
        "usage": outcome.usage,
        "messages": outcome.messages.len(),
    })
}

/// The control acknowledgement's result shape (`immediateResult` with `'completed'` and
/// the zero span, `harness.ts:13505-13519` + `:13199-13207`): the receipt JSON is the
/// content, the call EXECUTED (so the span reports as 0, never absent), and no media
/// rides a control.
fn completed_control_outcome(receipt: Value) -> crate::ports::ToolExecOutcome {
    crate::ports::ToolExecOutcome {
        result_ok: None,
        ok: true,
        content: receipt.to_string(),
        panels: None,
        media: None,
        attachments: Vec::new(),
        error: None,
        duration_ms: 0,
    }
}

/// THE ANSWER-CANDIDATE CAPTURE (W6, `HarnessAnswerCandidate`'s rule — `types/index.ts:5940-5979`):
/// the run's substantive TOOL-FREE turns BESIDES its answer, oldest first, the LAST
/// [`AGENT_ANSWER_CANDIDATE_CAP`](crate::store::session::AGENT_ANSWER_CANDIDATE_CAP) (4) of
/// them, each cut at `AGENT_ANSWER_CANDIDATE_CHARS` (32,000 UTF-16 units) with `truncated`
/// saying the cap spoke. "Substantive" is a non-blank assistant text with no tool calls — a
/// turn the model actually SAID and that carried no work, which is exactly what TS's
/// terminalization collects; an empty or tool-bearing assistant message is not a candidate.
/// `answer_index` names the answer's own slot (its text is excluded — the answer is the
/// ledger row's `content`, never a duplicate candidate).
#[must_use]
fn capture_answer_candidates(
    messages: &[HarnessMessage],
    answer_index: Option<usize>,
) -> Vec<crate::ports::AgentAnswerCandidate> {
    let bound = answer_index.unwrap_or(messages.len());
    let mut candidates: Vec<crate::ports::AgentAnswerCandidate> = Vec::new();

    for (index, message) in messages.iter().enumerate() {
        if index >= bound {
            break;
        }

        let HarnessMessage::Assistant {
            content,
            tool_calls,
            ..
        } = message
        else {
            continue;
        };

        if !tool_calls.is_empty() || content.trim().is_empty() {
            continue;
        }

        let truncated = crate::store::session::utf16_len(content)
            > crate::store::session::AGENT_ANSWER_CANDIDATE_CHARS;

        candidates.push(crate::ports::AgentAnswerCandidate {
            message_index: index as u64,
            content: if truncated {
                crate::store::session::clip_units(
                    content,
                    crate::store::session::AGENT_ANSWER_CANDIDATE_CHARS,
                )
            } else {
                content.clone()
            },
            truncated,
        });
    }

    // The LAST four, oldest first: a run with more than the cap keeps its newest turns, which
    // is TS's "keeping the MOST RECENT ones" rule.
    let start = candidates
        .len()
        .saturating_sub(crate::store::session::AGENT_ANSWER_CANDIDATE_CAP);
    candidates.drain(..start);
    candidates
}

#[cfg(test)]
mod tests {
    use super::{
        OwedDebt, provider_exit_stop_reason, record_owed_debt, request_copy_of,
        take_owed_deliveries, value_to_media,
    };
    use crate::contract::{
        AttachmentKind, HarnessAttachment, HarnessMessage, HarnessToolOutcome, ToolMediaDescriptor,
    };
    use crate::tools::result::media_value_with_quality;

    /// The three provider legs, exact (`HarnessRunStopReason`'s members).
    #[test]
    fn the_provider_exit_maps_to_its_stop_reason_leg() {
        assert_eq!(provider_exit_stop_reason(true, false), "provider-network");
        assert_eq!(provider_exit_stop_reason(true, true), "provider-network");
        assert_eq!(provider_exit_stop_reason(false, true), "retries-exhausted");
        assert_eq!(provider_exit_stop_reason(false, false), "api-error");
    }

    /// `core/agent.ts:456-460`: `outcome` deliberately RIDES the request copy (a plugin can
    /// see WHY a call ended without parsing prose), while `messageId` and the flags do not.
    #[test]
    fn the_request_copy_keeps_the_outcome_and_drops_the_id_and_flags() {
        let message = HarnessMessage::Tool {
            content: "out".to_owned(),
            tool_call_id: "call-1".to_owned(),
            name: "read".to_owned(),
            attachments: vec![],
            outcome: Some(HarnessToolOutcome::Failed),
            included: Some(false),
            message_id: Some("msg-4".to_owned()),
        };

        let copy = request_copy_of(&message);

        assert_eq!(copy.outcome_flag(), Some(&HarnessToolOutcome::Failed));
        assert_eq!(copy.message_id(), None);
        assert_eq!(copy.included_flag(), None);
    }

    /// `core/agent.ts:518-526`: the reasoning strip resolves the TEXT out and drops the flag
    /// key; every other role is returned untouched (same reference, per TS's early return).
    #[test]
    fn the_request_copy_strips_withheld_reasoning_and_only_it() {
        let assistant = HarnessMessage::Assistant {
            content: "answer".to_owned(),
            tool_calls: vec![],
            reasoning: Some("because".to_owned()),
            included: None,
            reasoning_included: Some(false),
            message_id: Some("msg-1".to_owned()),
        };

        let copy = request_copy_of(&assistant);

        assert_eq!(
            copy,
            HarnessMessage::Assistant {
                content: "answer".to_owned(),
                tool_calls: vec![],
                reasoning: None,
                included: None,
                reasoning_included: None,
                message_id: None,
            }
        );

        // An unflagged assistant keeps its thinking; a non-assistant has nothing to strip.
        let unflagged = HarnessMessage::Assistant {
            content: "answer".to_owned(),
            tool_calls: vec![],
            reasoning: Some("because".to_owned()),
            included: None,
            reasoning_included: None,
            message_id: Some("msg-1".to_owned()),
        };
        let copy = request_copy_of(&unflagged);

        assert!(
            matches!(copy, HarnessMessage::Assistant { reasoning: Some(text), .. } if text == "because")
        );
    }

    #[test]
    fn media_quality_survives_the_untyped_ports_decode() {
        let attachment = HarnessAttachment {
            id: "shot-1".to_owned(),
            kind: AttachmentKind::Image,
            marker: "[Image 1]".to_owned(),
            name: "screenshot.png".to_owned(),
            mime: "image/png".to_owned(),
            size: 5,
            data: "aGVsbG8=".to_owned(),
        };
        let ordinary = value_to_media(media_value_with_quality(
            std::slice::from_ref(&attachment),
            false,
        ))
        .expect("ordinary media decodes");
        let reduced = value_to_media(media_value_with_quality(
            std::slice::from_ref(&attachment),
            true,
        ))
        .expect("reduced media decodes");

        assert_eq!(
            ordinary,
            vec![ToolMediaDescriptor {
                id: "shot-1".to_owned(),
                kind: AttachmentKind::Image,
                name: "screenshot.png".to_owned(),
                mime: "image/png".to_owned(),
                size: 5,
                quality_reduced: false,
            }]
        );
        assert_eq!(
            reduced,
            vec![ToolMediaDescriptor {
                id: "shot-1".to_owned(),
                kind: AttachmentKind::Image,
                name: "screenshot.png".to_owned(),
                mime: "image/png".to_owned(),
                size: 5,
                quality_reduced: true,
            }]
        );
    }

    /// Issue 0019's register mechanics: ONE debt per `(conversation, call)` — a call that
    /// reaches two doors stays ONE account (`harness.ts:12958-12962`) — and the payment TAKES
    /// the queue (AC2: an unpayable debt is consumed, never retried forever).
    #[test]
    fn the_owed_register_is_idempotent_and_the_payment_takes_the_queue() {
        let key = "thread:owed-register-pin";

        let debt = |call_id: &str, invocation_id: &str| OwedDebt {
            scope: "turn-1".to_owned(),
            call_id: call_id.to_owned(),
            name: "delegate".to_owned(),
            invocation_id: invocation_id.to_owned(),
            thread_id: Some("thread-2".to_owned()),
        };

        record_owed_debt(key, debt("call-1", "inv-1"));
        // The same call through a SECOND door: still one account.
        record_owed_debt(key, debt("call-1", "inv-1"));
        record_owed_debt(key, debt("call-2", "inv-2"));

        let taken = take_owed_deliveries(key);
        assert_eq!(taken.len(), 2);
        assert_eq!(taken[0].call_id, "call-1");
        assert_eq!(taken[0].invocation_id, "inv-1");
        assert_eq!(taken[1].call_id, "call-2");
        assert!(take_owed_deliveries(key).is_empty());
    }
}
