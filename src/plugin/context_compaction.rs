// =============================================================================
// plugin/context_compaction.rs - the DISPLAY-LANE slice of the context-compaction policy.
//
// TypeScript origin: `packages/underload/harness/src/engine/plugins/context-compaction.plugin.ts`
// (the `beginSummarize` lane block at `:2032-2095`, the bump call at `:2188`, and the abandon
// calls at `:2254`, `:2277`, `:2360`, `:3038-3043`, `:3180-3188`). Issue 0017 reduces to the one
// capability the Rust port lacked: a summarize pass must be able to RAISE the conversation's
// display lane, and give the raise back on every path that produced no compaction.
//
// WHAT THIS MODULE PORTS, AND WHAT IT DELIBERATELY DOES NOT
// --------------------------------------------------------
// PORTED (the lane machine, end to end):
//   * `bump_lane` / `keep_lane_bump` / `revert_lane_bump`, with the SAME bounded marker map
//     (`laneBefore`) and the SAME "a refused lane write is only a diagnostic" rule;
//   * the bump fires at the INSTRUCTION COMMIT - after `replaceHistory` returned, before the pass
//     report - because that is the only moment "the boundary is inside this turn" is still true
//     (the long comment above `bumpLane`, `:1990-2030`);
//   * `exclude` mode never bumps: only a summarize rewrite of what the conversation REMEMBERS
//     deserves a row (`:2014-2026`);
//   * the abandon paths that exist in this slice: a run that ends (`run.finished`), a run that
//     fails (`run.failed`), and an idle pass with no answer. A purged conversation drops its undo
//     marker instead of writing a lane onto a conversation that no longer exists.
//
// NOT PORTED (unrelated pieces of the TS machine, out of issue-0017 scope):
//   * the trigger's per-model `modelLimits`, the re-trigger watermark, the overflow ladder, and
//     the exclude-mode prune. The trigger here is the coarse one the AC needs: summarize mode,
//     a durable conversation, no pass already in flight, and the live estimate at/over
//     `contextLimit`;
//   * the range finalize (`planCompactionRetention` / withheld entries) and the continuation
//     nudge. `thread.idle` keeps the lane bump when the pass produced an answer, which is the lane
//     half of `keepLaneBump`; the range write is a different feature;
//   * parking beyond the begin attempt. `TurnControls::pause`/`resume` are the seam's; the
//     `turn.after` hook has no `TurnControls` in Rust, so the run loop owns the unpark there. A
//     failed begin still resumes on the way out, which is the TS catch block's rule.
//
// WHY REGISTERING THIS MODULE CLOSES THE ISSUE
// --------------------------------------------
// Before it, `set_context_lane` had zero callers and `PluginHost::run` had no policy that would
// raise a lane. Now `setup` registers the five declared hooks, `turn.before` commits the
// instruction through the run-loop seam, and the raise goes through
// `PluginApi::runtime().try_set_context_lane` -> `StorePluginRuntime` -> the store's durable
// `contextLane` - the very accessor the recorder's `context_lane_of` reads live
// (`store/mod.rs:1963`), so live and replay keep one source.
// =============================================================================

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use serde_json::{Map, Value, json};

use crate::contract::HarnessMessage;
use crate::plugin::context::PluginRuntime;
use crate::plugin::diagnostics::DiagnosticEvent;
use crate::plugin::event::{Contribution, Payload};
use crate::plugin::hooks::{HandlerCall, HandlerFailure, HandlerResult, HookOptions};
use crate::plugin::host::{HostError, Plugin, PluginApi};
use crate::plugins::{self, PluginMetadata};

/// The catalogue name (`context-compaction.plugin.ts`'s `metadata.name`).
pub const PLUGIN_NAME: &str = "context-compaction";

/// The one mode whose compaction rewrites what the conversation remembers and therefore raises a
/// display lane (`MODE_SUMMARIZE`, `:542`). Any other stored value (including the planned
/// `annotate`) behaves as exclude, the flow that can never spend a model turn by accident.
pub const MODE_SUMMARIZE: &str = "summarize";
pub const MODE_EXCLUDE: &str = "exclude";

/// The declared `contextLimit` default (`:525`), read through the live settings view.
pub const CONTEXT_LIMIT_DEFAULT: f64 = 200_000.0;

/// The five hooks the catalogue declares for this plugin, in declaration order. `setup` registers
/// exactly one handler per entry, so `HookBus::live_for(PLUGIN_NAME)` equals this list.
pub const HOOKS: [&str; 5] = [
    "turn.before",
    "turn.after",
    "thread.idle",
    "run.finished",
    "run.failed",
];

/// The two phases the lane slice needs (`HarnessCompactionPhase`, `:589-596`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    /// The instruction is committed and the answer has not arrived: a second `turn.before` must
    /// not start another pass, and a terminal run event must undo the bump.
    Compacting,
    /// The answer arrived (`turn.after` saw a tool-free assistant message): the bump is real and
    /// `thread.idle` is the point that forgets the undo.
    Finishing,
}

/// `threadId -> lane the pass found before it bumped` (`laneBefore`, `:2029-2032`).
///
/// Bounded by the number of in-flight passes, exactly like TS's map. A marker is removed on
/// `keep` (the pass produced a compaction), on `revert` (it did not), and when a purged
/// conversation makes a write pointless.
type LaneBefore = Arc<Mutex<HashMap<String, u64>>>;

/// `threadId -> phase`, the guard that makes the bump fire exactly once per pass.
type Phases = Arc<Mutex<HashMap<String, Phase>>>;

/// Locks one of the two maps without ever panicking on a poisoned lock: a panic inside a hook is
/// fatal in this crate (`panic = "abort"`), so the fail-open path must never unwind.
fn lock_map<T>(map: &Mutex<HashMap<String, T>>) -> MutexGuard<'_, HashMap<String, T>> {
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
    matches!(
        message,
        HarnessMessage::Assistant { tool_calls, .. } if tool_calls.is_empty()
    )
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

/// The compaction plugin's carried state.
///
/// Cloning shares the two maps (`Arc`), which is what the host relies on: the plugin is registered
/// once and its in-flight pass markers outlive any single dispatch.
#[derive(Debug, Clone, Default)]
pub struct ContextCompactionPlugin {
    lane_before: LaneBefore,
    phases: Phases,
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
    /// `turn.before`: the summarize trigger, the instruction commit, and the lane bump
    /// (`turnBefore`'s summarize branch + `beginSummarize`, `:2138-2300`).
    fn setup_turn_before(&self, api: &PluginApi) -> Result<(), HostError> {
        let lanes = Arc::clone(&self.lane_before);
        let phases = Arc::clone(&self.phases);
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

                // Rule 0: the whole-plugin switch. The framework gate already stops delivery when
                // it is off, but reading it here is the TS hot path's first rule and keeps a
                // host-level registration with no gate honest too.
                if !scope.is_enabled() {
                    return Ok(Contribution::nothing());
                }

                let settings = scope.settings();
                let limit = settings
                    .as_ref()
                    .and_then(|view| view.number("contextLimit", CONTEXT_LIMIT_DEFAULT))
                    .unwrap_or(CONTEXT_LIMIT_DEFAULT);

                // Rule 1: a non-positive limit is "off", and a non-finite stored value can never
                // make every turn look over the limit.
                if !limit.is_finite() || limit <= 0.0 {
                    return Ok(Contribution::nothing());
                }

                // ONLY summarize raises a lane. Exclude withholds tool units; a bump per prune
                // would fragment the bar into rows keyed to no meaningful boundary.
                let mode = settings
                    .as_ref()
                    .map(|view| view.string("mode", MODE_SUMMARIZE))
                    .unwrap_or_else(|| MODE_SUMMARIZE.to_owned());

                if mode != MODE_SUMMARIZE {
                    return Ok(Contribution::nothing());
                }

                // A branch run or a threadless `writer('go')` turn has an ephemeral transcript:
                // it cannot be parked, and `replace_history` refuses it.
                if !turn.has_persistent_thread() {
                    return Ok(Contribution::nothing());
                }

                let thread_id = payload.thread_id.clone();

                // A pass already in flight: `compacting` = the instruction is out for its answer,
                // `finishing` = the answer is committed and the range finalize is pending. Neither
                // starts a second pass on the same conversation.
                if phase_of(&phases, &thread_id).is_some() {
                    return Ok(Contribution::nothing());
                }

                // The live estimate is the number that must be compared against the ceiling;
                // the payload's value is frozen at handler entry and would re-trigger forever
                // after a compaction landed (`liveEstimate`, `:1876-1884`).
                let live = turn.current_estimated_tokens();
                let tokens = if live.is_finite() {
                    live
                } else {
                    payload.estimated_tokens
                };

                if tokens < limit {
                    return Ok(Contribution::nothing());
                }

                // Set BEFORE anything can fail: a phase that is never set would let the next
                // boundary start a second compaction on top of this one (`:2148-2151`).
                lock_map(&phases).insert(thread_id.clone(), Phase::Compacting);

                if let Err(error) = turn.pause(PLUGIN_NAME) {
                    lock_map(&phases).remove(&thread_id);

                    return Err(HandlerFailure::new(format!(
                        "context-compaction could not park thread {thread_id}: {error}"
                    )));
                }

                // ALL entries: the whole committed transcript in canonical order, each entry's own
                // `included` flag riding inside its message. Building from `entries` keeps a
                // leading system seed from being dropped by the rewrite (`:2160-2174`).
                let mut committed: Vec<HarnessMessage> = turn
                    .entries()
                    .into_iter()
                    .map(|entry| entry.message)
                    .collect();
                let canonical_len = committed.len();

                committed.push(HarnessMessage::User {
                    content: compaction_instruction().to_owned(),
                    attachments: Vec::new(),
                    included: None,
                    message_id: None,
                });

                // THE INSTRUCTION COMMIT. This is the write that could still fail; the bump below
                // runs only after it returned, which is what makes the lane mean "the boundary is
                // really in the transcript" rather than "we intended one".
                if let Err(error) = turn.replace_history(&committed) {
                    lock_map(&phases).remove(&thread_id);
                    lock_map(&lanes).remove(&thread_id);
                    let _ = turn.resume(PLUGIN_NAME);

                    return Err(HandlerFailure::new(format!(
                        "context-compaction could not commit its compaction instruction to thread \
                         {thread_id}: {error}"
                    )));
                }

                // DISPLAY LANE (C1): the boundary exists the moment the instruction is in the
                // canonical transcript, so the lane moves HERE - after the commit that could still
                // fail, before this hook releases the request that will carry the answer. Every
                // event recorded from here on is stamped with lane N+1 by the store's recorder,
                // which re-reads the thread live per event (`sessions.ts:7925-7936`).
                bump_lane(&scope, &lanes, &thread_id);

                // The pass report comes AFTER the bump, so an operator reading the log sees the
                // raise that precedes it (the TS order at `:2188-2196`).
                scope.report(DiagnosticEvent::policy(
                    format!(
                        "context-compaction parked thread {thread_id} and asked it to compact itself: \
                         ~{tokens} estimated tokens against an effective limit of {limit} (mode summarize). \
                         The next model turn carries the compaction instruction."
                    ),
                    Some(policy_data(
                        &thread_id,
                        &[
                            ("tokens", json!(tokens)),
                            ("effective", json!(limit)),
                            ("entries", json!(canonical_len + 1)),
                        ],
                    )),
                ));

                Ok(Contribution::nothing())
            },
            HookOptions::default(),
        )?;

        Ok(())
    }

    /// `turn.after`: a tool-free assistant answer closes the `compacting` phase
    /// (`turnAfter`, `:2808-2816`). The lane stays raised; `thread.idle` is the keep point.
    fn setup_turn_after(&self, api: &PluginApi) -> Result<(), HostError> {
        let phases = Arc::clone(&self.phases);

        api.on(
            HOOKS[1],
            move |call: &HandlerCall| -> HandlerResult {
                let Payload::TurnAfter(payload) = &call.payload else {
                    return Ok(Contribution::nothing());
                };
                let Some(thread_id) = payload.run.thread_id.as_deref() else {
                    return Ok(Contribution::nothing());
                };

                if !is_answer_message(&payload.message) {
                    return Ok(Contribution::nothing());
                }

                let mut phases = lock_map(&phases);

                if phases.get(thread_id) == Some(&Phase::Compacting) {
                    phases.insert(thread_id.to_owned(), Phase::Finishing);
                }

                Ok(Contribution::nothing())
            },
            HookOptions::default(),
        )?;

        Ok(())
    }

    /// `thread.idle`: the pass's end.
    ///
    /// * a purged conversation drops its undo marker instead of writing a lane onto it (the TS
    ///   `finalizeOnIdle` refusal, `:3898`'s case);
    /// * a `finishing` pass keeps the bump (`keepLaneBump`) and forgets the undo;
    /// * a still-`compacting` pass never produced an answer, so its bump is undone.
    fn setup_thread_idle(&self, api: &PluginApi) -> Result<(), HostError> {
        let lanes = Arc::clone(&self.lane_before);
        let phases = Arc::clone(&self.phases);
        let scope = api.clone();

        api.on(
            HOOKS[2],
            move |call: &HandlerCall| -> HandlerResult {
                let Payload::Thread(record) = &call.payload else {
                    return Ok(Contribution::nothing());
                };

                let thread_id = record.id.clone();
                let Some(phase) = phase_of(&phases, &thread_id) else {
                    return Ok(Contribution::nothing());
                };

                lock_map(&phases).remove(&thread_id);

                if !scope.runtime().thread_exists(&thread_id) {
                    // The conversation, and with it the lane, no longer exists: there is nothing
                    // left to undo and a write attempt would only report a diagnostic about a
                    // deleted thread.
                    lock_map(&lanes).remove(&thread_id);

                    return Ok(Contribution::nothing());
                }

                match phase {
                    Phase::Finishing => keep_lane_bump(&lanes, &thread_id),
                    Phase::Compacting => revert_lane_bump(&scope, &lanes, &thread_id),
                }

                Ok(Contribution::nothing())
            },
            HookOptions::default(),
        )?;

        Ok(())
    }

    /// `run.finished` / `run.failed`: a `compacting` pass whose run ended without an answer never
    /// produced a compaction, so its bump goes back (`:2990-3050`, `:3150-3200`).
    ///
    /// A `finishing` pass deliberately keeps its phase (and its bump): the answer survived, and the
    /// following `thread.idle` owns the keep. A purged conversation drops both without a write.
    fn setup_run_terminal(&self, api: &PluginApi) -> Result<(), HostError> {
        let lanes = Arc::clone(&self.lane_before);
        let phases = Arc::clone(&self.phases);
        let scope = api.clone();

        for hook in [HOOKS[3], HOOKS[4]] {
            let lanes = Arc::clone(&lanes);
            let phases = Arc::clone(&phases);
            let scope = scope.clone();

            api.on(
                hook,
                move |call: &HandlerCall| -> HandlerResult {
                    let thread_id = match &call.payload {
                        Payload::RunFinished { run, .. } | Payload::RunFailed { run, .. } => {
                            run.thread_id.clone()
                        }
                        _ => None,
                    };
                    let Some(thread_id) = thread_id else {
                        return Ok(Contribution::nothing());
                    };

                    if phase_of(&phases, &thread_id) != Some(Phase::Compacting) {
                        return Ok(Contribution::nothing());
                    }

                    lock_map(&phases).remove(&thread_id);

                    if !scope.runtime().thread_exists(&thread_id) {
                        lock_map(&lanes).remove(&thread_id);

                        return Ok(Contribution::nothing());
                    }

                    revert_lane_bump(&scope, &lanes, &thread_id);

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
}
