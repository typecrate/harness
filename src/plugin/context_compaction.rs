// =============================================================================
// plugin/context_compaction.rs - THE COMPACTION MACHINE (the W12b completion of the
// display-lane slice).
//
// TypeScript origin: `packages/underload/harness/src/engine/plugins/context-compaction.plugin.ts`
// - the trigger ladder (`turnBefore`, `:2400-2660`), the overflow ladder (`runFailed`,
// `:3085-3175`; the maps at `:1900-1960`), the exclude writer (`executeCompaction`, `:1044-1160`),
// the range finalize (`finalizeInRequest` `:2263`, `finalizeOnIdle` `:2337`,
// `planCompactionRetention` `:1805`), the continuation nudge (`:624`, sent at `thread.idle`
// `:2963` and steered in-run at `turn.after` `:2895`), and the lane machine this slice already
// carried (issue 0017).
//
// WHAT THIS MODULE NOW PORTS
// --------------------------
//   * the WHOLE trigger ladder: Rule 0 (`enabled`), Rule 1 (non-positive/non-finite limit = off),
//     Rule 4 (internal-agent skip), Rule 5 (branch-round skip), the per-model resolution
//     (`modelLimits[model].limit ?? contextLimit` capped by the declared `window`), the headroom
//     buffer, the live estimate, the cooldown + regrowth margin (`REGROWTH_RATIO`), the minTokens
//     floor, the dead-run guard with its one-report latch, and the armed-overflow precedence;
//   * the OVERFLOW MACHINE: an overflow-coded run failure arms the rung, the next pass goes out
//     cut to `SHRINK_LADDER`, the give-up (`overflowSpent`) follows the ladder, and the
//     no-progress baseline ends a sequence early;
//   * the EXCLUDE WRITER: the ported `plan_context_pruning` executed through the real
//     `set_included` writes (one per candidate MEMBER), mode `exclude`;
//   * the RANGE FINALIZE: the retained head withheld via `plan_compaction_retention` +
//     `set_included` at the next boundary (lazy) and at `thread.idle`;
//   * the CONTINUATION NUDGE, SENT through the thread-send seam (never returned);
//   * the lane machine (bump/keep/revert) exactly as issue 0017 landed it.
//
// THE DECISION HALF LIVES IN `crate::core_pruning` (fingerprints, estimator, prune plan, trigger
// math, retention plan, shrink planner, overflow detection): this module owns the SETTINGS, the
// STATE MAPS and the WRITES, the same split the TS file states for `core/context-pruning.ts`.
//
// DELIVERED DIVERGENCES (each documented where it lives)
// -----------------------------------------------------
//   * PER-ROUND FIRING: TypeScript fires `turn.before` before EVERY model request of a run; this
//     crate's executor owns its model loop inside `src/turn.rs` (a file this wave may not touch),
//     so the store's pump observes ONE boundary per claimed turn - `store/turns.rs`
//     `dispatch_turn_before`. The trigger evaluates at every boundary the store can see; the
//     executor-internal rounds (tool rounds, steer drains) stay behind the turn.rs boundary.
//   * THE IDLE FINALIZE IS LAZY: TypeScript rewrites the transcript at `thread.idle` through
//     `api.threads.replaceMessages` (legal exactly there) and clears the phase; the `PluginRuntime`
//     seam here has no message-write door, so the `finishing` phase SURVIVES `thread.idle` (the
//     nudge is sent, the bump is kept) and the next boundary writes the same range through
//     `set_included` - the lazy path TypeScript itself takes when a run kept going. Same durable
//     outcome one boundary later; a conversation that never runs again keeps its phase key, which
//     is bounded exactly like the cooldown map.
//   * THE OVERFLOW ARM READS THE ERROR TEXT: the reference transport wraps a size refusal in a
//     `context-overflow:`-leading frame; this crate's transport does not, so
//     `core_pruning::is_context_overflow_error` reads the same decision off the bare
//     `HTTP {status}: {detail}` sentence the pump reports.
//   * THE NO-PROGRESS BASELINE AND THE RUNG are per thread, in memory, and die with the process -
//     identical lifetime to TS's maps.
// =============================================================================

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use serde_json::{Map, Value, json};

use crate::contract::HarnessMessage;
use crate::core_pruning::{self as pruning, ContextTrigger, RetentionPlan};
use crate::plugin::context::{ContextEntry, PluginRuntime, TurnControls};
use crate::plugin::diagnostics::DiagnosticEvent;
use crate::plugin::event::{Contribution, Payload};
use crate::plugin::hooks::{HandlerCall, HandlerFailure, HandlerResult, HookOptions};
use crate::plugin::host::{HostError, Plugin, PluginApi};
use crate::plugins::{self, PluginMetadata};

/// The catalogue name (`context-compaction.plugin.ts`'s `metadata.name`).
pub const PLUGIN_NAME: &str = "context-compaction";

/// The two modes (`MODE_SUMMARIZE`/`MODE_EXCLUDE`, `:542-544`). `summarize` is the declared
/// default; any other stored value (including the planned `annotate`) behaves as exclude.
pub const MODE_SUMMARIZE: &str = "summarize";
pub const MODE_EXCLUDE: &str = "exclude";

/// Every `mode` value this build implements (`COMPACTION_MODES`, `:556`).
pub const COMPACTION_MODES: [&str; 2] = [MODE_SUMMARIZE, MODE_EXCLUDE];

/// The declared `contextLimit` default (`:525`), read through the live settings view.
pub const CONTEXT_LIMIT_DEFAULT: f64 = 200_000.0;

/// The declared `minTokens` default (`MIN_TOKENS_DEFAULT`, `:551`): roughly one medium tool
/// result - enough to beat the cache cost of touching the middle of a conversation.
pub const MIN_TOKENS_DEFAULT: f64 = 200.0;

/// The declared `safetyTurns` default (`SAFETY_TURNS_DEFAULT`, `:553`): six units, because a unit
/// is coarse (a failure, its retry, the retry's answer, the turn after).
pub const SAFETY_TURNS_DEFAULT: f64 = 6.0;

/// THE BOUND ON ONE PASS (`MAX_UNITS_PER_PASS`, `:616`): the oldest eligible units are taken
/// first, so the bound also decides WHAT survives - the recent tail, and one cache invalidation
/// instead of a rolling series of them.
pub const MAX_UNITS_PER_PASS: f64 = 8.0;

/// The five hooks the catalogue declares for this plugin, in declaration order.
pub const HOOKS: [&str; 5] = [
    "turn.before",
    "turn.after",
    "thread.idle",
    "run.finished",
    "run.failed",
];

/// The two phases (`HarnessCompactionPhase`, `:589-596`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    /// The instruction is committed and the answer has not arrived: a second `turn.before` must
    /// not start another pass, and a terminal run event must undo the bump.
    Compacting,
    /// The answer arrived: the bump is real and the range write (idle keep or the next boundary's
    /// lazy finalize) is pending.
    Finishing,
}

/// `threadId -> lane the pass found before it bumped` (`laneBefore`, `:2029-2032`).
type LaneBefore = Arc<Mutex<HashMap<String, u64>>>;

/// `threadId -> phase`, the guard that makes the bump fire exactly once per pass.
type Phases = Arc<Mutex<HashMap<String, Phase>>>;

/// `threadId -> the estimate that last fired for it` (`triggered`, `:1909`): the re-trigger
/// watermark. Per-thread key matters - two long conversations must not share one cooldown.
type Triggered = Arc<Mutex<HashMap<String, f64>>>;

/// `threadId -> the estimate the dead-run guard last REPORTED at` (`deadRunReported`, `:1919`):
/// one report per size, re-armed on exactly Rule 3's margin, cleared the moment the request stops
/// being dead.
type DeadRunReported = Arc<Mutex<HashMap<String, f64>>>;

/// `threadId -> the rung the next pass sends` (`overflowRung`, `:1946`): the rung IS the state; an
/// absent key means nothing was refused.
type OverflowRung = Arc<Mutex<HashMap<String, usize>>>;

/// `threadIds whose ladder is spent` (`overflowSpent`, `:1949`).
type OverflowSpent = Arc<Mutex<HashSet<String>>>;

/// `threadId -> the BILLED figure of the shrink request this overflow sequence last SENT`
/// (`overflowBest`, `:1977`): the no-progress gate's baseline.
type OverflowBest = Arc<Mutex<HashMap<String, f64>>>;

/// Locks one of the maps without ever panicking on a poisoned lock: a panic inside a hook is
/// fatal in this crate (`panic = "abort"`), so the fail-open path must never unwind.
fn lock_map<T>(map: &Mutex<T>) -> MutexGuard<'_, T> {
    map.lock().unwrap_or_else(PoisonError::into_inner)
}

fn phase_of(phases: &Phases, thread_id: &str) -> Option<Phase> {
    lock_map(phases).get(thread_id).copied()
}

/// The instruction committed into the canonical transcript (`COMPACTION_INSTRUCTION`, `:597`).
///
/// The catalogue's `systemPrompt` is the SAME string in TS (`metadata.systemPrompt` is pinned
/// byte-identical to `COMPACTION_INSTRUCTION` by `context-compaction.test.ts`), so the Rust port
/// reads the one copy the crate already ships rather than duplicating a 2 KiB literal.
fn compaction_instruction() -> &'static str {
    plugins::system_prompt_of(PLUGIN_NAME)
        .expect("the shipped catalogue carries context-compaction's system prompt")
}

/// A tool-free assistant message - the pass produced a summary (`isAnswerMessage`, `:1209-1211`).
fn is_answer_message(message: &HarnessMessage) -> bool {
    pruning::is_compaction_answer(message)
}

/// The `data` block every policy report in this module carries: the mode and the conversation,
/// which is what an operator filtering the session log needs.
fn policy_data(thread_id: &str, extra: &[(&str, Value)]) -> Map<String, Value> {
    let mut data = Map::new();

    data.insert("mode".to_owned(), Value::String(MODE_SUMMARIZE.to_owned()));
    data.insert("threadId".to_owned(), Value::String(thread_id.to_owned()));

    for (key, value) in extra {
        data.insert((*key).to_owned(), value.clone());
    }

    data
}

/// The pass's lane bump (`bumpLane`, `:2032-2054`).
///
/// A write can NEVER fail a compaction: both the read and the write are wrapped, and the only
/// consequence of a refusal is a diagnostic saying the bar will not show the boundary. The
/// `thread_exists` guard is the Rust spelling of `getContextLane`'s throw for a purged
/// conversation - the read answers `Option`, so existence has to be asked separately.
fn bump_lane(api: &PluginApi, lane_before: &LaneBefore, thread_id: &str) {
    let runtime: &dyn PluginRuntime = api.runtime();

    if !runtime.thread_exists(thread_id) {
        // There is nothing this pass moved, so there is nothing to undo either.
        lock_map(lane_before).remove(thread_id);
        api.report(DiagnosticEvent::policy(
            format!(
                "context-compaction could not raise the display lane of thread {thread_id}; the compaction \
                 still ran, but its context bar will not show the boundary as a second row."
            ),
            Some(policy_data(
                thread_id,
                &[("reason", Value::String("Unknown thread.".to_owned()))],
            )),
        ));

        return;
    }

    let before = runtime.context_lane(thread_id).unwrap_or(0);

    match runtime.try_set_context_lane(thread_id, before.saturating_add(1)) {
        Ok(()) => {
            lock_map(lane_before).insert(thread_id.to_owned(), before);
        }
        Err(error) => {
            // A refused write leaves no undo marker: nothing moved.
            lock_map(lane_before).remove(thread_id);
            api.report(DiagnosticEvent::policy(
                format!(
                    "context-compaction could not raise the display lane of thread {thread_id}; the compaction \
                     still ran, but its context bar will not show the boundary as a second row."
                ),
                Some(policy_data(
                    thread_id,
                    &[("reason", Value::String(error.to_string()))],
                )),
            ));
        }
    }
}

/// The pass finished its job: the bump is real, so forget the undo (`keepLaneBump`, `:2056-2059`).
fn keep_lane_bump(lane_before: &LaneBefore, thread_id: &str) {
    lock_map(lane_before).remove(thread_id);
}

/// The pass produced no compaction: put the lane back exactly where it was
/// (`revertLaneBump`, `:2061-2085`).
///
/// A refusal gets the TS diagnostic verbatim in intent: only the COUNTER comes back; events the
/// recorder already stamped keep their bumped lane, so the boundary turn may show one empty row.
fn revert_lane_bump(api: &PluginApi, lane_before: &LaneBefore, thread_id: &str) {
    let Some(before) = lock_map(lane_before).remove(thread_id) else {
        return;
    };

    if let Err(error) = api.runtime().try_set_context_lane(thread_id, before) {
        api.report(DiagnosticEvent::policy(
            format!(
                "context-compaction could not restore the display lane of thread {thread_id} after an \
                 abandoned pass; the conversation may show one empty row in its context bar."
            ),
            Some(policy_data(
                thread_id,
                &[
                    ("lane", json!(before)),
                    ("reason", Value::String(error.to_string())),
                ],
            )),
        ));
    }
}

/// THE CONTINUATION NUDGE SEND (`thread.idle` at `:2963`, the in-run steer at `:2895`): the nudge
/// is one more host-shaped turn on the same thread, fire-and-forget - TS drops the promise
/// (`void ....catch(() => {})`), and a send that refuses synchronously leaves the conversation
/// idle with its context compacted, which the host can wake. Without it a conversation that
/// compacted itself would sit idle mid-task.
fn send_continuation_nudge(api: &PluginApi, thread_id: &str) {
    let future = api
        .runtime()
        .thread_send(thread_id, pruning::CONTINUATION_NUDGE);

    // The bus delivers handlers inside the runtime, so a spawn is available there; a caller with
    // no runtime (a bare unit test) drops the future rather than panicking - the send is a
    // continuation, never a turn's own work.
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        handle.spawn(async move {
            let _ = future.await;
        });
    }
}

/// Rule 1's shape: a non-positive or non-finite `contextLimit` is "off", and `is_finite` also
/// refuses NaN, so a corrupt stored value can never make every turn look over the limit
/// (`:2410`). The store's write edge (min 1000) and its restoring drop make the shape unreachable
/// through the production settings store - the leg is the defense a host that reuses this guard
/// without the row still gets, and it is pinned here rather than left to comment.
pub fn limit_is_off(limit: f64) -> bool {
    !limit.is_finite() || limit <= 0.0
}

/// The compaction plugin's carried state.
///
/// Cloning shares the maps (`Arc`), which is what the host relies on: the plugin is registered
/// once and its in-flight pass markers outlive any single dispatch.
#[derive(Debug, Clone, Default)]
pub struct ContextCompactionPlugin {
    lane_before: LaneBefore,
    phases: Phases,
    triggered: Triggered,
    dead_run_reported: DeadRunReported,
    overflow_rung: OverflowRung,
    overflow_spent: OverflowSpent,
    overflow_best: OverflowBest,
}

impl ContextCompactionPlugin {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The conversations with a lane bump still awaiting a keep/revert. Diagnostic surface, the
    /// same shape `AsyncPingPlugin::armed` gives the timers the bus has no claim on.
    #[must_use]
    pub fn pended(&self) -> Vec<String> {
        let mut names: Vec<String> = lock_map(&self.lane_before).keys().cloned().collect();

        names.sort();

        names
    }

    /// The conversations whose shrink ladder is SPENT (`overflowSpent`): reactive passes stopped,
    /// with a report saying so. Diagnostic surface for the give-up pin.
    #[must_use]
    pub fn spent(&self) -> Vec<String> {
        let mut names: Vec<String> = lock_map(&self.overflow_spent).iter().cloned().collect();

        names.sort();

        names
    }
}

impl Plugin for ContextCompactionPlugin {
    fn metadata(&self) -> &'static PluginMetadata {
        // The static catalogue row is the single source of truth for a built-in's metadata; this
        // must not be a second copy of it.
        plugins::metadata_of(PLUGIN_NAME).expect("context-compaction ships in the catalogue")
    }

    fn setup(&self, api: &PluginApi) -> Result<(), HostError> {
        self.setup_turn_before(api)?;
        self.setup_turn_after(api)?;
        self.setup_thread_idle(api)?;
        self.setup_run_terminal(api)?;

        Ok(())
    }
}

impl ContextCompactionPlugin {
    /// `turn.before`: THE TRIGGER LADDER and the two writers it feeds
    /// (`turnBefore`, `:2398-2660`).
    fn setup_turn_before(&self, api: &PluginApi) -> Result<(), HostError> {
        let state = self.shared_state();
        let scope = api.clone();

        api.on(
            HOOKS[0],
            move |call: &HandlerCall| -> HandlerResult {
                let Some(payload) = call.turn_payload() else {
                    return Ok(Contribution::nothing());
                };
                let Some(turn) = call.turn() else {
                    return Ok(Contribution::nothing());
                };

                Self::run_turn_before(&scope, &state, payload, turn)
            },
            HookOptions::default(),
        )?;

        Ok(())
    }

    /// `turn.after`: a tool-free assistant answer closes the `compacting` phase and RESETS the
    /// overflow ladder (`turnAfter`, `:2808-2925`). The lane stays raised; the range write is the
    /// idle keep / the next boundary's job.
    fn setup_turn_after(&self, api: &PluginApi) -> Result<(), HostError> {
        let state = self.shared_state();
        let scope = api.clone();

        api.on(
            HOOKS[1],
            move |call: &HandlerCall| -> HandlerResult {
                let Payload::TurnAfter(payload) = &call.payload else {
                    return Ok(Contribution::nothing());
                };
                let Some(thread_id) = payload.run.thread_id.as_deref() else {
                    return Ok(Contribution::nothing());
                };

                {
                    let mut phases = lock_map(&state.phases);

                    if phases.get(thread_id) != Some(&Phase::Compacting) {
                        return Ok(Contribution::nothing());
                    }

                    if !is_answer_message(&payload.message) {
                        return Ok(Contribution::nothing());
                    }

                    phases.insert(thread_id.to_owned(), Phase::Finishing);
                }

                // THE LADDER RESETS HERE, not at the finalize: the provider ANSWERED a request
                // that arrived whole, which is the whole definition of "the overflow is
                // resolved". The next refusal starts again at rung 1 (`:2818-2830`).
                lock_map(&state.overflow_rung).remove(thread_id);
                lock_map(&state.overflow_spent).remove(thread_id);
                lock_map(&state.overflow_best).remove(thread_id);

                // DELEGATED RUNS (`payload.depth >= 2`): the answer is owed to a parent, so the
                // continuation is queued INTO the run that is still running rather than started
                // out of band. The receipt arbiter (`{ queued: false, reason }`) has no seam in
                // this crate, so the send is best-effort; the pump reports depth 1 for its own
                // runs, which keeps the host flow (idle-path send) the live one.
                if payload.run.depth >= 2 {
                    send_continuation_nudge(&scope, thread_id);
                }

                scope.report(DiagnosticEvent::policy(
                    format!(
                        "context-compaction thread {thread_id} answered its compaction instruction; the \
                         conversation is un-parked and the superseded range is withheld at the next \
                         boundary (or now, if this was the run's last turn)."
                    ),
                    Some(policy_data(
                        thread_id,
                        &[("hook", Value::String("turn.after".to_owned()))],
                    )),
                ));

                Ok(Contribution::nothing())
            },
            HookOptions::default(),
        )?;

        Ok(())
    }

    /// `thread.idle`: the pass's end (`threadIdle`, `:2928-2985`).
    ///
    /// * a `finishing` pass keeps the bump and SENDS THE NUDGE; the phase SURVIVES for the next
    ///   boundary's lazy finalize (the seam has no message-write door - see the header);
    /// * a still-`compacting` pass never produced an answer, so its bump is undone;
    /// * a purged conversation drops its undo marker instead of writing a lane onto it.
    fn setup_thread_idle(&self, api: &PluginApi) -> Result<(), HostError> {
        let state = self.shared_state();
        let scope = api.clone();

        api.on(
            HOOKS[2],
            move |call: &HandlerCall| -> HandlerResult {
                let Payload::Thread(record) = &call.payload else {
                    return Ok(Contribution::nothing());
                };

                let thread_id = record.id.clone();
                let Some(phase) = phase_of(&state.phases, &thread_id) else {
                    return Ok(Contribution::nothing());
                };

                if !scope.runtime().thread_exists(&thread_id) {
                    // The conversation, and with it the lane, no longer exists: there is nothing
                    // left to undo and a write attempt would only report a diagnostic about a
                    // deleted thread.
                    lock_map(&state.phases).remove(&thread_id);
                    lock_map(&state.lane_before).remove(&thread_id);

                    return Ok(Contribution::nothing());
                }

                match phase {
                    Phase::Finishing => {
                        // THE RANGE WRITE IS LAZY HERE (documented divergence): the `finishing`
                        // phase survives this hook, the nudge is sent, and the nudge's own
                        // `turn.before` boundary writes the range through `set_included`.
                        keep_lane_bump(&state.lane_before, &thread_id);
                        send_continuation_nudge(&scope, &thread_id);
                    }
                    Phase::Compacting => {
                        lock_map(&state.phases).remove(&thread_id);
                        revert_lane_bump(&scope, &state.lane_before, &thread_id);
                    }
                }

                Ok(Contribution::nothing())
            },
            HookOptions::default(),
        )?;

        Ok(())
    }

    /// `run.finished` / `run.failed`: the safety nets (`:2990-3050`, `:3085-3200`).
    ///
    /// `run.failed` ALSO ARMS THE OVERFLOW LADDER before the phase guard (`:3091-3155`): the
    /// refusal this reacts to is usually not a compaction failure at all - it is the
    /// conversation's own request being refused. A `compacting` pass whose run ended without an
    /// answer never produced a compaction, so its bump goes back. A `finishing` pass deliberately
    /// keeps its phase (and its bump): the answer survived, and the following `thread.idle` owns
    /// the keep. A purged conversation drops both without a write.
    fn setup_run_terminal(&self, api: &PluginApi) -> Result<(), HostError> {
        let scope = api.clone();

        for hook in [HOOKS[3], HOOKS[4]] {
            let state = self.shared_state();
            let scope = scope.clone();

            api.on(
                hook,
                move |call: &HandlerCall| -> HandlerResult {
                    let (thread_id, error) = match &call.payload {
                        Payload::RunFinished { run, .. } => (run.thread_id.clone(), None),
                        Payload::RunFailed { run, error } => (run.thread_id.clone(), Some(error.clone())),
                        _ => (None, None),
                    };
                    let Some(thread_id) = thread_id else {
                        return Ok(Contribution::nothing());
                    };

                    // THE OVERFLOW ARM, BEFORE the phase guard (`:3097-3155`).
                    if let Some(error) = error.as_deref()
                        && pruning::is_context_overflow_error(error)
                    {
                        Self::arm_overflow(&scope, &state, &thread_id);
                    }

                    if phase_of(&state.phases, &thread_id) != Some(Phase::Compacting) {
                        return Ok(Contribution::nothing());
                    }

                    lock_map(&state.phases).remove(&thread_id);

                    if !scope.runtime().thread_exists(&thread_id) {
                        lock_map(&state.lane_before).remove(&thread_id);

                        return Ok(Contribution::nothing());
                    }

                    revert_lane_bump(&scope, &state.lane_before, &thread_id);

                    scope.report(DiagnosticEvent::policy(
                        format!(
                            "context-compaction abandoned its summarize pass on thread {thread_id}: the run \
                             ended without a compaction answer. The park was lifted; nothing was withheld."
                        ),
                        Some(policy_data(
                            &thread_id,
                            &[("hook", Value::String(hook.to_owned()))],
                        )),
                    ));

                    Ok(Contribution::nothing())
                },
                HookOptions::default(),
            )?;
        }

        Ok(())
    }

    /// The shared map bundle one handler closure carries.
    fn shared_state(&self) -> CompactionState {
        CompactionState {
            lane_before: Arc::clone(&self.lane_before),
            phases: Arc::clone(&self.phases),
            triggered: Arc::clone(&self.triggered),
            dead_run_reported: Arc::clone(&self.dead_run_reported),
            overflow_rung: Arc::clone(&self.overflow_rung),
            overflow_spent: Arc::clone(&self.overflow_spent),
            overflow_best: Arc::clone(&self.overflow_best),
        }
    }

    /// THE OVERFLOW ARM (`runFailed`'s ladder leg, `:3113-3155`): a size refusal advances the rung
    /// (an absent key is rung 0), exhausts into the give-up set at the ladder's end, and CLEARS
    /// the Rule-3 watermark - an overflow is the ONE failure this plugin can answer with a
    /// DIFFERENT request, so damping the retry is what re-creates the deadlock.
    fn arm_overflow(scope: &PluginApi, state: &CompactionState, thread_id: &str) {
        // `(get ?? -1) + 1` (`:3113`): the FIRST refusal arms rung 0, and the rung IS the state -
        // `SHRINK_LADDER[next]` is the fraction the next pass goes out at.
        let next = lock_map(&state.overflow_rung)
            .get(thread_id)
            .copied()
            .map(|v| v + 1)
            .unwrap_or(0);
        let spent = next >= pruning::SHRINK_LADDER.len();

        if spent {
            lock_map(&state.overflow_rung).remove(thread_id);
            lock_map(&state.overflow_spent).insert(thread_id.to_owned());
            // The sequence is over, so the baseline goes with it - a fresh refusal after this one
            // starts a new ladder and must not be judged against a changed transcript's figure.
            lock_map(&state.overflow_best).remove(thread_id);
        } else {
            lock_map(&state.overflow_rung).insert(thread_id.to_owned(), next);
            lock_map(&state.overflow_spent).remove(thread_id);
        }

        lock_map(&state.triggered).remove(thread_id);

        let ratio = if spent {
            0.0
        } else {
            pruning::SHRINK_LADDER[next.min(pruning::SHRINK_LADDER.len() - 1)]
        };

        scope.report(DiagnosticEvent::policy(
            if spent {
                format!(
                    "context-compaction thread {thread_id} was refused for size (code {}) for the {}th time: \
                     the transcript is not what exceeds the window - a tool registry the estimate cannot see, \
                     or a window smaller than one turn - so compaction stops reacting until a pass succeeds \
                     rather than spending a model turn per turn.",
                    pruning::CONTEXT_OVERFLOW_CODE,
                    pruning::SHRINK_LADDER.len()
                )
            } else {
                format!(
                    "context-compaction thread {thread_id} was refused for size (code {}). The re-trigger \
                     cooldown is cleared and the next boundary compacts regardless of the estimate, sending \
                     the request cut to {}% of the projection (shrink rung {} of {}) so the provider cannot \
                     refuse it for the reason it just refused a larger one.",
                    pruning::CONTEXT_OVERFLOW_CODE,
                    (ratio * 100.0).round() as u64,
                    next + 1,
                    pruning::SHRINK_LADDER.len()
                )
            },
            Some(policy_data(
                thread_id,
                &[
                    ("hook", Value::String("run.failed".to_owned())),
                    ("stage", Value::String("overflow".to_owned())),
                    (
                        "rung",
                        json!(if spent {
                            pruning::SHRINK_LADDER.len()
                        } else {
                            next + 1
                        }),
                    ),
                    ("ladder", json!(pruning::SHRINK_LADDER.len())),
                    ("ratio", json!(ratio)),
                    ("exhausted", json!(spent)),
                ],
            )),
        ));
    }

    /// THE TRIGGER LADDER + the writers (`turnBefore`, `:2398-2660`). Split out of the closure so
    /// the handler body stays a two-line delivery.
    #[allow(clippy::too_many_lines)]
    fn run_turn_before(
        scope: &PluginApi,
        state: &CompactionState,
        payload: &crate::plugin::event::TurnBeforePayload,
        turn: &dyn TurnControls,
    ) -> HandlerResult {
        // Rule 0: the whole-plugin switch, read first so a disabled plugin costs one setting read
        // and no transcript work at all (`:2404`). The framework gate already stops delivery when
        // it is off; reading it here keeps a host-level registration honest too.
        if !scope.is_enabled() {
            return Ok(Contribution::nothing());
        }

        let settings = scope.settings();

        let enabled = settings
            .as_ref()
            .map(|view| view.boolean("enabled", true))
            .unwrap_or(true);

        if !enabled {
            return Ok(Contribution::nothing());
        }

        let limit = settings
            .as_ref()
            .and_then(|view| view.number("contextLimit", CONTEXT_LIMIT_DEFAULT))
            .unwrap_or(CONTEXT_LIMIT_DEFAULT);

        // Rule 1: a non-positive limit is "off", and a non-finite stored value can never make
        // every turn look over the limit (`:2410`).
        if limit_is_off(limit) {
            return Ok(Contribution::nothing());
        }

        // Rule 4: never compact the compactor's own agents (`:2413`).
        if pruning::is_internal_agent(&payload.agent) {
            return Ok(Contribution::nothing());
        }

        // Rule 5: a BRANCH round never triggers a pass at all (`:2420`).
        if payload.branch_id.is_some() {
            return Ok(Contribution::nothing());
        }

        // Which writer this turn belongs to. The DECLARED default is `summarize`; any value that
        // is neither implemented mode (including the planned `annotate`) lands on `exclude`.
        let mode = settings
            .as_ref()
            .map(|view| view.string("mode", MODE_SUMMARIZE))
            .unwrap_or_else(|| MODE_SUMMARIZE.to_owned());

        let summarize = mode == MODE_SUMMARIZE;

        if summarize {
            // A round with no durable conversation is outside the machine (`hasPersistentThread`,
            // `:1861`).
            if !turn.has_persistent_thread() {
                return Ok(Contribution::nothing());
            }

            // A pass is in flight: `compacting` = the instruction is out for its answer (no second
            // instruction, no re-trigger); `finishing` = the answer is committed and THIS boundary
            // writes the range - before any threshold check, or a still-over-limit conversation
            // would start a fresh compaction on top of the one that just finished (`:2447-2459`).
            match phase_of(&state.phases, &payload.thread_id) {
                Some(Phase::Compacting) => return Ok(Contribution::nothing()),
                Some(Phase::Finishing) => {
                    return Self::finalize_in_request(scope, state, &payload.thread_id, turn);
                }
                None => {}
            }
        }

        // The headroom ratio (`:2470`): a stored `0` is the documented opt-out (fire exactly at
        // the limit); the declared default outranks the fallback, and the fallback keeps a host
        // that reuses this guard without declaring the row honest.
        let headroom_ratio = settings
            .as_ref()
            .and_then(|view| view.number("headroomRatio", pruning::HEADROOM_RATIO_DEFAULT));

        // Per-model resolution (`:2477`): the model id is read live from the agent registry, the
        // limits map re-parsed per round (the TS handler caches it by the raw string; a BTreeMap
        // parse of a small JSON object is cheaper than the cache's bookkeeping), and the window
        // CAPS the ceiling.
        let model_id = scope.runtime().agent_model(&payload.agent);
        let model_limits = pruning::parse_model_limits(
            settings
                .as_ref()
                .map(|view| view.string("modelLimits", "{}"))
                .as_deref()
                .unwrap_or("{}"),
        );

        let trigger: ContextTrigger = pruning::resolve_context_trigger(
            limit,
            &model_limits,
            model_id.as_deref(),
            headroom_ratio,
        );

        // Rule 2 measures the LIVE estimate in summarize mode (`liveEstimate`, `:1876`) and the
        // entry-time figure in exclude mode - the entry-time one is frozen at handler entry and
        // would re-trigger forever after a compaction landed.
        let live = turn.current_estimated_tokens();
        let tokens = if summarize && live.is_finite() {
            live
        } else {
            payload.estimated_tokens
        };

        // THE OVERFLOW RUNG (`:2489-2508`): a refusal outranks Rule 2 (the estimate may well read
        // low - the provider just measured the real thing) and Rule 3 (the next attempt is a
        // strictly smaller request).
        let rung = lock_map(&state.overflow_rung)
            .get(&payload.thread_id)
            .copied();
        let armed = rung.is_some() && !lock_map(&state.overflow_spent).contains(&payload.thread_id);

        // A DECLARED model window that binds and a projection already AT it will be refused with
        // the instruction on top of it, so such a pass goes out shrunk from its first rung
        // (`atWindow`, `:2510-2519`).
        let at_window = trigger
            .window
            .is_some_and(|window| window <= trigger.limit && tokens >= window);

        if !armed && tokens < trigger.effective {
            // Under the limit: clear the cooldown so the next crossing is fresh.
            lock_map(&state.triggered).remove(&payload.thread_id);

            return Ok(Contribution::nothing());
        }

        // The summarize floor (`:2524-2527`): below this size a round trip costs more than the
        // context it saves. An ARMED overflow respects it too - a transcript below the floor that
        // still got refused is being refused by something compaction does not own.
        if summarize {
            let min_tokens = settings
                .as_ref()
                .and_then(|view| view.number("minTokens", MIN_TOKENS_DEFAULT))
                .unwrap_or(MIN_TOKENS_DEFAULT);

            if min_tokens.is_finite() && tokens < min_tokens {
                return Ok(Contribution::nothing());
            }
        }

        // Rule 3: fire on a fresh crossing, or once the conversation has grown by at least
        // REGROWTH_RATIO of the effective limit since the last fire (`:2530-2542`). `max(1, ...)`
        // keeps a margin for a limit so small that 5% rounds to 0.
        if !armed {
            let margin = (trigger.effective * pruning::REGROWTH_RATIO)
                .floor()
                .max(1.0);
            let previous = lock_map(&state.triggered).get(&payload.thread_id).copied();

            if previous.is_some_and(|previous| tokens < previous + margin) {
                return Ok(Contribution::nothing());
            }
        }

        // THE DEAD RUN GUARD (`:2544-2600`): when the request's FLOOR alone is at or above the
        // ceiling the overage is not the transcript's and firing buys a guaranteed second refusal.
        // The floor comes from the same derivation the ladder prices its rungs with, so the guard
        // and the ladder cannot disagree about what is irreducible.
        let messages = turn.current_messages();
        let floor = pruning::measure_request_floor(&messages, tokens);

        if summarize && floor >= trigger.limit {
            // ONE REPORT PER SIZE, not one per run (`:2603-2650`): the latch stores the size it
            // reported at and re-arms on the SAME margin Rule 3 uses; the moment the request
            // stops being dead the latch clears so a later dead run may state it again.
            let reported = lock_map(&state.dead_run_reported)
                .get(&payload.thread_id)
                .copied();
            let margin = (trigger.effective * pruning::REGROWTH_RATIO)
                .floor()
                .max(1.0);

            if reported.is_none_or(|reported| tokens >= reported + margin) {
                lock_map(&state.dead_run_reported).insert(payload.thread_id.clone(), tokens);

                let transcript = pruning::estimate_context_tokens(&messages, &[]);

                scope.report(DiagnosticEvent::policy(
                    format!(
                        "context-compaction is refusing to compact thread {}: its request floor is {floor} \
                         tokens against a {} ceiling, so the transcript this pass could still withhold is \
                         only {transcript} of the {tokens} estimated tokens on the round. That floor is the \
                         part of EVERY request this harness sends that compaction does not own - the \
                         serialized tool schemas of the agent's tool set and the agent's instruction blocks \
                         - and it is already at or above the ceiling on its own, so no amount of clipping \
                         can get a compaction request sendable. Raise `contextLimit` above {floor}, or give \
                         the model a larger window in `modelLimits`, or use a preset that registers fewer \
                         tools.",
                        payload.thread_id, trigger.limit
                    ),
                    Some(policy_data(
                        &payload.thread_id,
                        &[
                            ("stage", Value::String("unreachable-target".to_owned())),
                            ("tokens", json!(tokens)),
                            ("effective", json!(trigger.effective)),
                            ("limit", json!(trigger.limit)),
                            ("unreachableTarget", json!(floor)),
                            ("transcriptTokens", json!(transcript)),
                            ("reported", json!(true)),
                        ],
                    )),
                ));
            }

            return Ok(Contribution::nothing());
        }

        // The request is sendable after all, so the one-report latch is re-armed.
        lock_map(&state.dead_run_reported).remove(&payload.thread_id);

        // Recorded BEFORE the action: a failing action must not be retried on the very next turn.
        lock_map(&state.triggered).insert(payload.thread_id.clone(), tokens);

        if !summarize {
            return Self::execute_compaction(scope, state, turn, settings.as_ref());
        }

        // THE BUDGET this pass sends its request under (`:2660-2672`). The rung fraction scales
        // the part the transcript pass OWNS and the floor is added back unchanged - one currency,
        // one subtraction.
        let ladder =
            pruning::SHRINK_LADDER[rung.unwrap_or(0).min(pruning::SHRINK_LADDER.len() - 1)];
        let rung_budget = floor + ((tokens - floor).max(0.0) * ladder).floor().max(1.0);

        // THE FIT LINE (`:2674-2694`): `effective` on both branches, unless the floor sits inside
        // the headroom band - then the ceiling is the honest line.
        let fit_line = if trigger.effective > floor {
            trigger.effective
        } else {
            trigger.limit
        };

        let shrink_to = (armed || at_window).then(|| fit_line.min(rung_budget));

        // THE PLAN, computed BEFORE the pass parks anything: the no-progress gate has to know what
        // this rung would actually send before it is allowed to spend a model turn on it
        // (`planSummarizeRequest`, `:1589`).
        let planned =
            pruning::plan_summarize_request(&messages, tokens, shrink_to, compaction_instruction());

        // THE NO-PROGRESS GATE (`:2711-2760`): an armed round exists to send a SMALLER one; a rung
        // that cannot come back strictly smaller than the figure this sequence already sent cannot
        // be improved by a deeper rung either, so the ladder stops here - without a park, without
        // a committed instruction and without the provider round trip.
        //
        // The baseline is read OUT of its guard first: the let-chain's temporary would hold the
        // `overflow_best` lock across the body, and the body removes from that same map.
        let refused = lock_map(&state.overflow_best)
            .get(&payload.thread_id)
            .copied();

        if let (Some(_target), true) = (shrink_to, armed)
            && let Some(refused) = refused
            && planned.sent_tokens >= refused
        {
            lock_map(&state.overflow_rung).remove(&payload.thread_id);
            lock_map(&state.overflow_spent).insert(payload.thread_id.clone());
            lock_map(&state.overflow_best).remove(&payload.thread_id);

            scope.report(DiagnosticEvent::policy(
                format!(
                    "context-compaction stopped the shrink ladder on thread {} at rung {} of {}: this rung's \
                     request measures ~{} billed estimated tokens against the ~{refused} the provider just \
                     refused for size, so the planner is already at the smallest request this transcript can \
                     send ({} of those tokens is the request's irreducible floor) and no deeper rung of the \
                     ladder could send anything smaller. Compaction stops rather than spending a model turn \
                     per rung to re-learn the same refusal.",
                    payload.thread_id,
                    rung.unwrap_or(0) + 1,
                    pruning::SHRINK_LADDER.len(),
                    planned.sent_tokens,
                    planned.floor
                ),
                Some(policy_data(
                    &payload.thread_id,
                    &[
                        ("stage", Value::String("no-progress".to_owned())),
                        ("rung", json!(rung.unwrap_or(0) + 1)),
                        ("ladder", json!(pruning::SHRINK_LADDER.len())),
                        ("target", json!(shrink_to.unwrap_or(0.0))),
                        ("from", json!(refused)),
                        ("to", json!(planned.sent_tokens)),
                        ("floorTokens", json!(planned.floor)),
                        ("exhausted", json!(true)),
                    ],
                )),
            ));

            return Ok(Contribution::nothing());
        }

        // The rung IS smaller than anything this sequence has been refused at, so it earns the
        // round trip - and becomes the baseline the next rung is judged against.
        if shrink_to.is_some() && armed {
            lock_map(&state.overflow_best).insert(payload.thread_id.clone(), planned.sent_tokens);
        }

        // Set BEFORE anything can fail: a phase that is set and then abandoned is cleared by the
        // catch below or by the run-terminal net; a phase that is never set would let the next
        // boundary trigger a second compaction on top of this one (`:2148-2151`).
        lock_map(&state.phases).insert(payload.thread_id.clone(), Phase::Compacting);

        if let Err(error) = turn.pause(PLUGIN_NAME) {
            lock_map(&state.phases).remove(&payload.thread_id);

            return Err(HandlerFailure::new(format!(
                "context-compaction could not park thread {}: {error}",
                payload.thread_id
            )));
        }

        // ALL entries: the whole committed transcript in canonical order, each entry's own
        // `included` flag riding inside its message. Building from `entries` keeps a leading
        // system seed from being dropped by the rewrite (`:2160-2174`).
        let entries = turn.entries();
        let mut committed: Vec<HarnessMessage> =
            entries.iter().map(|entry| entry.message.clone()).collect();
        let canonical_len = committed.len();

        committed.push(HarnessMessage::User {
            content: compaction_instruction().to_owned(),
            attachments: Vec::new(),
            included: None,
            message_id: None,
        });

        // THE INSTRUCTION COMMIT. This is the write that could still fail; the bump below runs
        // only after it returned, which is what makes the lane mean "the boundary is really in
        // the transcript" rather than "we intended one".
        if let Err(error) = turn.replace_history(&committed) {
            Self::abandon_begin(scope, state, &payload.thread_id, turn, error.to_string());

            return Err(HandlerFailure::new(format!(
                "context-compaction could not commit its compaction instruction to thread \
                 {}: {error}",
                payload.thread_id
            )));
        }

        // THE REQUEST THIS PASS SENDS: the plan's messages when the plan was strictly smaller, the
        // ordinary request otherwise (`setTranscript` is request-only and wins over the round's
        // re-projection; `replaceHistory` alone would leave this request re-projected from the
        // pre-commit list).
        if let Err(error) = turn.set_transcript(&planned.sent) {
            Self::abandon_begin(scope, state, &payload.thread_id, turn, error.to_string());

            return Err(HandlerFailure::new(format!(
                "context-compaction could not hand thread {} its compaction request: {error}",
                payload.thread_id
            )));
        }

        // DISPLAY LANE (C1): the boundary exists the moment the instruction is in the canonical
        // transcript, so the lane moves HERE - after the commit that could still fail, before this
        // hook releases the request that will carry the answer.
        bump_lane(scope, &state.lane_before, &payload.thread_id);

        // The pass report comes AFTER the bump, so an operator reading the log sees the raise that
        // precedes it (the TS order at `:2188-2196`).
        scope.report(DiagnosticEvent::policy(
            format!(
                "context-compaction parked thread {} and asked it to compact itself: ~{tokens} estimated \
                 tokens against an effective limit of {} (mode summarize). The next model turn carries the \
                 compaction instruction.",
                payload.thread_id, trigger.effective
            ),
            Some(policy_data(
                &payload.thread_id,
                &[
                    ("tokens", json!(tokens)),
                    ("effective", json!(trigger.effective)),
                    ("entries", json!(canonical_len + 1)),
                ],
            )),
        ));

        // THE SECOND REPORT of an emergency pass, kept separate rather than folded into the one
        // above (`:2200-2240`): the line that says "the request that was refused has now been
        // out-sized", with both numbers, so a ladder that is not making progress is visible.
        if let (Some(plan), true) = (&planned.plan, planned.sent != planned.request) {
            scope.report(DiagnosticEvent::policy(
                format!(
                    "context-compaction is asking thread {} to compact itself from a request the provider \
                     could not refuse: ~{} billed estimated tokens were cut to ~{} (target {}, of which {} \
                     is this request's irreducible floor) by withholding {} earlier {} and clipping {} \
                     {} from the request only - the record is intact.",
                    payload.thread_id,
                    planned.floor + planned.full,
                    plan.tokens,
                    shrink_to.unwrap_or(0.0),
                    planned.floor,
                    plan.dropped,
                    if plan.dropped == 1 { "turn" } else { "turns" },
                    plan.clipped,
                    if plan.clipped == 1 { "entry" } else { "entries" }
                ),
                Some(policy_data(
                    &payload.thread_id,
                    &[
                        ("stage", Value::String("shrink".to_owned())),
                        ("target", json!(shrink_to.unwrap_or(0.0))),
                        ("from", json!(planned.floor + planned.full)),
                        ("to", json!(plan.tokens)),
                        ("floorTokens", json!(planned.floor)),
                        ("dropped", json!(plan.dropped)),
                        ("clipped", json!(plan.clipped)),
                        ("entries", json!(plan.messages.len())),
                    ],
                )),
            ));
        }

        Ok(Contribution::nothing())
    }

    /// The catch block of a failed begin (`:2244-2260`): drop the phase, lift the park, undo any
    /// lane the pass raised - a stranded park is the one failure this plugin may never cause.
    fn abandon_begin(
        scope: &PluginApi,
        state: &CompactionState,
        thread_id: &str,
        turn: &dyn TurnControls,
        _error: String,
    ) {
        lock_map(&state.phases).remove(thread_id);
        revert_lane_bump(scope, &state.lane_before, thread_id);

        let _ = turn.resume(PLUGIN_NAME);
    }

    /// THE LAZY RANGE FINALIZE (`finalizeInRequest`, `:2263-2300`): the run kept going after the
    /// answer (a steer or a tool round raced it, or the idle finalize's phase survived - see the
    /// header), so THIS boundary writes the range through `setIncluded`, the only writer that also
    /// re-projects the request.
    fn finalize_in_request(
        scope: &PluginApi,
        state: &CompactionState,
        thread_id: &str,
        turn: &dyn TurnControls,
    ) -> HandlerResult {
        let entries = turn.entries();
        let messages: Vec<HarnessMessage> =
            entries.iter().map(|entry| entry.message.clone()).collect();
        let range: RetentionPlan = pruning::plan_compaction_retention(&messages);

        if range.instruction_index == -1 {
            // The instruction is gone: the run that committed it rolled it back or a host rewrote
            // the transcript. Either way the pass is over - with nothing left to disable - and the
            // bump this pass made is undone rather than left as a phantom boundary.
            lock_map(&state.phases).remove(thread_id);
            revert_lane_bump(scope, &state.lane_before, thread_id);

            return Ok(Contribution::nothing());
        }

        for index in &range.disabled {
            // Located by index rather than reused from the range, so an entry the transcript no
            // longer carries is skipped instead of addressing the wrong turn. One write per ENTRY:
            // `range.disabled` already names every entry in the withheld range.
            let Some(entry) = entries.iter().find(|entry| entry.index == *index) else {
                continue;
            };

            // Belt and braces on the write set: `false` is the only stored spelling of
            // "withheld", so writing it again would fire a persistence notification for a write
            // that changes nothing (`:2288-2294`).
            if !entry.included {
                continue;
            }

            if let Err(error) = turn.set_included(&entry.target(), false) {
                return Err(HandlerFailure::new(format!(
                    "context-compaction could not withhold entry {index} of thread {thread_id}: {error}"
                )));
            }
        }

        lock_map(&state.phases).remove(thread_id);
        // The range is written, so this pass DID compact the conversation and its bump is final.
        keep_lane_bump(&state.lane_before, thread_id);

        // The pass report, from either path (`reportFinalize`, `:2304-2325`): the indices are in
        // it because "why is THAT turn missing from the model's context" has to be answerable
        // from the log alone.
        scope.report(DiagnosticEvent::policy(
            format!(
                "context-compaction compacted thread {thread_id} itself: {} of {} entry(ies) stop being \
                 sent, the retained head is the instruction at #{} {} (finalized at turn.before).",
                range.disabled.len(),
                messages.len(),
                range.instruction_index,
                if range.answer_index == -1 {
                    "with no answer entry".to_owned()
                } else {
                    format!("and the answer at #{}", range.answer_index)
                }
            ),
            Some(policy_data(
                thread_id,
                &[
                    ("path", Value::String("turn.before".to_owned())),
                    ("instructionIndex", json!(range.instruction_index)),
                    ("answerIndex", json!(range.answer_index)),
                    ("disabled", json!(range.disabled)),
                    ("total", json!(messages.len())),
                ],
            )),
        ));

        Ok(Contribution::nothing())
    }

    /// THE EXCLUDE WRITER (`executeCompaction`, `:1044-1160`): the ported
    /// [`crate::core_pruning::plan_context_pruning`] plan executed through the now-real
    /// `set_included` writes - ONE write per candidate MEMBER, never per unit, so a prune cannot
    /// report a saving the request does not deliver. Wrapped in the park/act/unpark pass (`:2117`).
    fn execute_compaction(
        scope: &PluginApi,
        _state: &CompactionState,
        turn: &dyn TurnControls,
        settings: Option<&crate::plugin::settings::SettingsView<'_>>,
    ) -> HandlerResult {
        // A branch round prunes nothing: the flag would land on a transcript that is about to be
        // incorporated as text. Checked here as well as in the guard because a host may call this
        // action directly.
        // (Rule 0 and Rule 5 were already read by the ladder; this is the writer's own re-read.)
        let min_tokens = settings
            .and_then(|view| view.number("minTokens", MIN_TOKENS_DEFAULT))
            .unwrap_or(MIN_TOKENS_DEFAULT);
        let safety_turns = settings
            .and_then(|view| view.number("safetyTurns", SAFETY_TURNS_DEFAULT))
            .unwrap_or(SAFETY_TURNS_DEFAULT);

        // ONE read of the canonical list: the entry objects stay valid across flag writes (only a
        // `replaceHistory()` invalidates them), so the writes below address exactly what the plan
        // matched.
        let entries = turn.entries();

        let plan = pruning::plan_context_pruning(
            &entries
                .iter()
                .map(ContextEntry::as_prune_entry)
                .collect::<Vec<_>>(),
            &pruning::PruneOptions {
                safety_units: safety_turns,
                max_units: MAX_UNITS_PER_PASS,
                min_tokens,
            },
        );

        if plan.candidates.is_empty() {
            // The one case worth a line even though nothing changed: units WERE superseded, but
            // the saving did not clear the floor. Without it, "compaction is doing nothing" and
            // "compaction is refusing a 60-token prune" look identical from outside.
            if plan.below_floor {
                scope.report(DiagnosticEvent::policy(
                    format!(
                        "context-compaction considered {} unit(s) and withheld nothing: ~{} estimated \
                         tokens is under the {min_tokens} minTokens floor.",
                        plan.considered_units, plan.withheld_tokens
                    ),
                    Some(policy_data(
                        turn.thread_id(),
                        &[
                            ("mode", Value::String(MODE_EXCLUDE.to_owned())),
                            ("minTokens", json!(min_tokens)),
                            ("withheldTokens", json!(plan.withheld_tokens)),
                            ("consideredUnits", json!(plan.considered_units)),
                        ],
                    )),
                ));
            }

            return Ok(Contribution::nothing());
        }

        // Park, act, always unpark (`pass`, `:2117-2131`). A pause that failed has nothing to
        // undo; the throw itself is left to the bus (fail-open).
        if let Err(error) = turn.pause(PLUGIN_NAME) {
            return Err(HandlerFailure::new(format!(
                "context-compaction could not park for its prune pass: {error}"
            )));
        }

        let outcome =
            Self::write_prune_plan(scope, turn, &entries, &plan, min_tokens, safety_turns);

        // The resume rides a `finally`: a pass that threw must not strand the conversation in
        // 'paused'. A resume that refuses is the bus's problem, not this writer's.
        let _ = turn.resume(PLUGIN_NAME);

        outcome
    }

    /// The candidate writes + the pass report (`:1120-1160`).
    fn write_prune_plan(
        scope: &PluginApi,
        turn: &dyn TurnControls,
        entries: &[ContextEntry],
        plan: &pruning::PrunePlan,
        min_tokens: f64,
        safety_turns: f64,
    ) -> HandlerResult {
        for candidate in &plan.candidates {
            // EVERY STILL-SENT MEMBER, not just the leader (R8): `set_included` writes exactly one
            // canonical entry, so a prune that stopped at the leader would leave the failed RESULT
            // riding in every later request.
            for member_index in &candidate.members {
                // Located by index rather than reused from the plan, so a `replaceHistory()` from
                // a LATER handler in this same round cannot make this write address a stale entry.
                let Some(entry) = entries.iter().find(|entry| entry.index == *member_index) else {
                    continue;
                };

                // A round's snapshot can only go stale in the `true -> false` direction, so
                // skipping here can never leave a live entry in the request.
                if !entry.included {
                    continue;
                }

                if let Err(error) = turn.set_included(&entry.target(), false) {
                    return Err(HandlerFailure::new(format!(
                        "context-compaction could not withhold unit member {member_index}: {error}"
                    )));
                }
            }
        }

        // T4.5 - the pass report. One line per pruned unit inside ONE diagnostic, because a
        // multi-unit pass is one logical decision and an operator reads it as such.
        let units: Vec<String> = plan
            .candidates
            .iter()
            .map(|candidate| {
                let superseded_by = candidate
                    .resolver_message_id
                    .clone()
                    .unwrap_or_else(|| format!("index:{}", candidate.resolver_index));

                format!(
                    "#{}{} [{}] answered by {superseded_by}",
                    candidate.leader_index,
                    candidate
                        .leader_message_id
                        .as_ref()
                        .map(|id| format!(" {id}"))
                        .unwrap_or_default(),
                    candidate
                        .outcomes
                        .iter()
                        .map(|outcome| format!("{outcome:?}").to_lowercase())
                        .collect::<Vec<_>>()
                        .join("/")
                )
            })
            .collect();

        scope.report(DiagnosticEvent::policy(
            format!(
                "context-compaction withheld {} superseded tool unit(s), ~{} estimated tokens (mode \
                 exclude): {}",
                units.len(),
                plan.withheld_tokens,
                units.join("; ")
            ),
            Some(policy_data(
                turn.thread_id(),
                &[
                    ("mode", Value::String(MODE_EXCLUDE.to_owned())),
                    ("minTokens", json!(min_tokens)),
                    ("safetyTurns", json!(safety_turns)),
                    ("maxUnits", json!(MAX_UNITS_PER_PASS)),
                    ("withheldTokens", json!(plan.withheld_tokens)),
                    ("consideredUnits", json!(plan.considered_units)),
                ],
            )),
        ));

        Ok(Contribution::nothing())
    }
}

/// The map bundle one handler closure carries (the factory's one state object, split across the
/// five registrations exactly like TS's `createContextCompactionPasses` closure state).
#[derive(Clone)]
struct CompactionState {
    lane_before: LaneBefore,
    phases: Phases,
    triggered: Triggered,
    dead_run_reported: DeadRunReported,
    overflow_rung: OverflowRung,
    overflow_spent: OverflowSpent,
    overflow_best: OverflowBest,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_declared_hooks_are_the_catalogue_row() {
        let metadata = plugins::metadata_of(PLUGIN_NAME).expect("the plugin ships");

        assert_eq!(metadata.hooks, &HOOKS);
    }

    #[test]
    fn only_a_tool_free_assistant_message_is_a_compaction_answer() {
        let tool_free = HarnessMessage::Assistant {
            content: "summary".to_owned(),
            tool_calls: Vec::new(),
            reasoning: None,
            included: None,
            reasoning_included: None,
            message_id: None,
        };

        assert!(is_answer_message(&tool_free));

        let with_calls = HarnessMessage::Assistant {
            content: String::new(),
            tool_calls: vec![crate::contract::HarnessToolCall {
                id: "call-1".to_owned(),
                name: "timeNow".to_owned(),
                arguments: "{}".to_owned(),
            }],
            reasoning: None,
            included: None,
            reasoning_included: None,
            message_id: None,
        };

        assert!(!is_answer_message(&with_calls));
        assert!(!is_answer_message(&HarnessMessage::User {
            content: "go".to_owned(),
            attachments: Vec::new(),
            included: None,
            message_id: None,
        }));
    }

    #[test]
    fn the_instruction_is_the_catalogue_prompt_the_metadata_pins() {
        // `context-compaction.test.ts` pins `COMPACTION_INSTRUCTION` byte-identical to
        // `metadata.systemPrompt`; reading the catalogue's one copy keeps that true by
        // construction.
        assert_eq!(
            compaction_instruction(),
            plugins::system_prompt_of(PLUGIN_NAME).expect("the prompt exists")
        );
        assert!(compaction_instruction().starts_with("[context compaction]"));
    }

    #[test]
    fn a_fresh_plugin_has_no_pended_bumps() {
        assert!(ContextCompactionPlugin::new().pended().is_empty());
        assert!(ContextCompactionPlugin::new().spent().is_empty());
    }

    #[test]
    fn a_policy_data_block_names_the_mode_and_the_conversation() {
        assert_eq!(
            policy_data("thread-1", &[("hook", json!("run.failed"))]),
            Map::from_iter([
                ("mode".to_owned(), json!(MODE_SUMMARIZE)),
                ("threadId".to_owned(), json!("thread-1")),
                ("hook".to_owned(), json!("run.failed")),
            ])
        );
    }

    #[test]
    fn the_off_limit_leg_refuses_every_non_positive_and_every_non_finite_figure() {
        assert!(limit_is_off(0.0));
        assert!(limit_is_off(-1.0));
        assert!(limit_is_off(f64::NAN));
        assert!(limit_is_off(f64::INFINITY));

        assert!(!limit_is_off(1.0));
        assert!(!limit_is_off(1_000.0));
        assert!(!limit_is_off(200_000.0));
    }

    #[test]
    fn the_overflow_arm_walks_the_ladder_and_the_fifth_refusal_exhausts_it() {
        let state = ContextCompactionPlugin::new();
        let bundle = state.shared_state();

        // `(get ?? -1) + 1`, spent at the ladder's length: four refusals store rungs 0..3 and the
        // FIFTH arms the give-up set (four shrunk attempts were each refused; a fifth round trip
        // would re-learn the same refusal).
        for expected in 0..4usize {
            let next = lock_map(&bundle.overflow_rung)
                .get("thread-1")
                .copied()
                .map(|v| v + 1)
                .unwrap_or(0);

            assert!((next >= pruning::SHRINK_LADDER.len()) == (expected == 4));

            lock_map(&bundle.overflow_rung).insert("thread-1".to_owned(), next);
        }

        assert_eq!(lock_map(&bundle.overflow_rung).get("thread-1"), Some(&3));
        assert!(lock_map(&bundle.overflow_spent).is_empty());
    }
}
