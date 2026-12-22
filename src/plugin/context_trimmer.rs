// =============================================================================
// plugin/context_trimmer.rs - THE CONTEXT TRIMMER (W12c: the last context item).
//
// TypeScript origin: `packages/underload/harness/src/engine/plugins/context-trimmer.plugin.ts`
// - the guards (`guardPasses` `:1933-1938`), the one settings read of a turn
// (`readTrimmerSettings` `:1001-1047`, the pinned read order `TURN_READS`), the pass precedence
// (`planOf` `:1974-2022`), the writer (`applyTrimPlan` `:2246-2533`), the action
// (`executeTrimming` `:2537-2544`) and the handler wiring (`createContextTrimmerHandler`
// `:2564-2608`). The PURE plan half lives in `crate::core_trimming` (settings values, the five
// axes, the economy gates); this module owns the settings READ, the guards, the PAUSE / WRITE /
// RESUME sequencing over the real `TurnControls`, and the per-pass diagnostics - the same split
// `plugin/context_compaction.rs` states for the compaction machine.
//
// THE PREMISE (the audit's anchor): the engine core trims NOTHING - the projection is a pure
// skip filter (W12a) - and this plugin is the ONLY trimmer. Withhold-only throughout: `false` is
// the only value any axis stores, so every decision stays reversible and a switch flipped off
// stops NEW writes and restores nothing an earlier turn already withheld.
//
// THE GUARDS, verbatim order: a BRANCH round is refused FIRST (an ephemeral copy is never
// trimmed, whatever the knobs say - the flag would be thrown away at incorporation), then the
// reserved `enabled` key (read per turn, `api.settings` is live by contract), then the recursion
// guard (`is_internalAgent` - a summarizer thread must never be trimmed, or the compactor's own
// helper loses the failures it was handed to explain). Nothing else is read before those three:
// a disabled plugin, a branch round and an internal agent cost one `enabled` read (or none) and
// no transcript walk.
//
// THE FAST PATH IS SYNCHRONOUS: the plan is a pure read, so the handler computes it and returns
// `Contribution::nothing()` whenever the pass is empty - nearly every turn. Only a pass that will
// actually write takes the park/write/unpark trip, and the resume rides the same `finally` shape
// compaction's writer uses: a trim that threw must not strand the conversation in 'paused'.
//
// STATE: NONE. No cooldown map, no counters, nothing persisted: the trimmed state IS the
// inclusion flag on the transcript, which is canonical, durable and operator-visible. A restarted
// process re-runs the same pure plan over the same transcript and changes nothing, because the
// units it already trimmed are still flagged.
// =============================================================================

use serde_json::{Map, Value, json};

use crate::core_pruning::is_internal_agent;
use crate::core_trimming::{
    TrimmerPass, TrimmerSettings, TrimmerToolRule, outcome_set_of, plan_trimmer_pass, tier_of,
    tool_rule_enabled, trimmer_default_settings,
};
use crate::plugin::context::{ContextEntry, TurnControls};
use crate::plugin::diagnostics::DiagnosticEvent;
use crate::plugin::event::{Contribution, TurnBeforePayload};
use crate::plugin::hooks::{HandlerCall, HandlerFailure, HandlerResult, HookOptions};
use crate::plugin::host::{HostError, Plugin, PluginApi};
use crate::plugins::{self, PluginMetadata};

/// The catalogue name (`context-trimmer.plugin.ts`'s `metadata.name`).
pub const PLUGIN_NAME: &str = "context-trimmer";

/// The one hook the catalogue declares for this plugin (`metadata.hooks`).
pub const HOOKS: [&str; 1] = ["turn.before"];

// The fallback constants, one per descriptor default - they equal the catalogue's declared
// defaults (the TS file states the duplication rule: the manifest scanner cannot read a computed
// literal, so both places move together).
const ENABLED_DEFAULT: bool = true;

/// The plugin: stateless, because the trimmed state IS the transcript's inclusion flags.
#[derive(Debug, Clone, Default)]
pub struct ContextTrimmerPlugin;

impl ContextTrimmerPlugin {
    #[must_use]
    pub fn new() -> Self {
        Self
    }
}

impl Plugin for ContextTrimmerPlugin {
    fn metadata(&self) -> &'static PluginMetadata {
        // The static catalogue row is the single source of truth for a built-in's metadata; this
        // must not be a second copy of it.
        plugins::metadata_of(PLUGIN_NAME).expect("context-trimmer ships in the catalogue")
    }

    fn setup(&self, api: &PluginApi) -> Result<(), HostError> {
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

                Self::run_turn_before(&scope, payload, turn)
            },
            HookOptions::default(),
        )?;

        Ok(())
    }
}

impl ContextTrimmerPlugin {
    /// Guards + settings read + plan + the park/write/unpark trip. The handler body stays a
    /// two-line delivery.
    fn run_turn_before(
        scope: &PluginApi,
        payload: &TurnBeforePayload,
        turn: &dyn TurnControls,
    ) -> HandlerResult {
        // GUARD 1: a branch round owns an ephemeral transcript - a flag written there is thrown
        // away at incorporation, and the owner re-derives the same decision on its own next
        // round. Refused FIRST, so a branch turn reads NO setting at all.
        if payload.branch_id.is_some() {
            return Ok(Contribution::nothing());
        }

        // GUARD 2: the reserved `enabled` key, read per turn (`api.settings` is live by
        // contract). The framework gate already stops delivery when it is off; reading it here
        // keeps a host-level registration honest too - the same reading compaction takes.
        let enabled = scope
            .settings()
            .map(|view| view.boolean("enabled", ENABLED_DEFAULT))
            .unwrap_or(ENABLED_DEFAULT);

        if !enabled {
            return Ok(Contribution::nothing());
        }

        // GUARD 3: the recursion guard - a summarizer (or any internal agent) is never trimmed,
        // or the compactor's own helper loses the failures it was handed to explain.
        if is_internal_agent(&payload.agent) {
            return Ok(Contribution::nothing());
        }

        let settings = read_trimmer_settings(scope);

        // THE FAST PATH: with no tool axis and no thinking axis on, no write of any kind is
        // possible, so the pass costs no transcript walk and no candidate object.
        if !tool_rule_enabled(&settings) && !settings.trim_thoughts {
            return Ok(Contribution::nothing());
        }

        // ONE read of the canonical list: the pure plan is a function of (entries, settings), and
        // the writer re-reads below so an entry a later handler moved is skipped, not addressed.
        let entries: Vec<crate::core_pruning::ContextEntry> = turn
            .entries()
            .iter()
            .map(ContextEntry::as_prune_entry)
            .collect();
        let pass = plan_trimmer_pass(&entries, &settings);

        if pass.candidates.is_empty() && pass.truncated.is_empty() && pass.thoughts.is_empty() {
            return Ok(Contribution::nothing());
        }

        // The park/trim/unpark triple. A pause that failed has nothing to undo; the throw is
        // left to the bus (fail-open), so the plugin decides only about the thread's state.
        if let Err(error) = turn.pause(PLUGIN_NAME) {
            return Err(HandlerFailure::new(format!(
                "context-trimmer could not park thread {}: {error}",
                turn.thread_id()
            )));
        }

        let result = apply_trim_plan(scope, turn, &pass);

        // The resume rides the `finally`: a pass that threw must not strand the conversation in
        // 'paused'. A resume that refuses is the bus's problem, not this writer's.
        let _ = turn.resume(PLUGIN_NAME);

        result
    }
}

/// The three typed reads of one settings view, each falling back to the declared default when
/// the host carries no view at all (a bare unit test's registration reads defaults everywhere).
fn flag_of(
    view: Option<&crate::plugin::settings::SettingsView<'_>>,
    key: &str,
    fallback: bool,
) -> bool {
    view.map(|view| view.boolean(key, fallback))
        .unwrap_or(fallback)
}

fn number_of(
    view: Option<&crate::plugin::settings::SettingsView<'_>>,
    key: &str,
    fallback: f64,
) -> f64 {
    view.and_then(|view| view.number(key, fallback))
        .unwrap_or(fallback)
}

fn text_of(
    view: Option<&crate::plugin::settings::SettingsView<'_>>,
    key: &str,
    fallback: &str,
) -> String {
    view.map(|view| view.string(key, fallback))
        .unwrap_or_else(|| fallback.to_owned())
}

/// THE ONE SETTINGS READ of a turn, in the PINNED READ ORDER (`readTrimmerSettings`,
/// `:1001-1047`: each toggle read next to its own horizon, the two string tiers after them, the
/// economy knobs last). Numbers are NOT clamped here - the write edge owns `min`/`max`, and every
/// gate normalises through `core_trimming::horizon_of`. A host with no settings view reads the
/// declared defaults everywhere, which is the shipped behaviour.
fn read_trimmer_settings(api: &PluginApi) -> TrimmerSettings {
    let view = api.settings();

    let trim_invalid_tools = flag_of(
        view.as_ref(),
        "trimInvalidTools",
        crate::core_trimming::TRIM_INVALID_TOOLS_DEFAULT,
    );
    let invalid_tool_turns = number_of(
        view.as_ref(),
        "invalidToolTurns",
        crate::core_trimming::INVALID_TOOL_TURNS_DEFAULT,
    );
    let trim_thoughts = flag_of(
        view.as_ref(),
        "trimThoughts",
        crate::core_trimming::TRIM_THOUGHTS_DEFAULT,
    );
    let thought_turns = number_of(
        view.as_ref(),
        "thoughtTurns",
        crate::core_trimming::THOUGHT_TURNS_DEFAULT,
    );
    let truncate_tool_requests = flag_of(
        view.as_ref(),
        "truncateToolRequests",
        crate::core_trimming::TRUNCATE_TOOL_REQUESTS_DEFAULT,
    );
    let truncate_turns = number_of(
        view.as_ref(),
        "truncateTurns",
        crate::core_trimming::TRUNCATE_TURNS_DEFAULT,
    );
    let drop_superseded_tool_calls = flag_of(
        view.as_ref(),
        "dropSupersededToolCalls",
        crate::core_trimming::DROP_SUPERSEDED_DEFAULT,
    );
    let superseded_turns = number_of(
        view.as_ref(),
        "supersededTurns",
        crate::core_trimming::SUPERSEDED_TURNS_DEFAULT,
    );
    let drop_duplicate_calls = flag_of(
        view.as_ref(),
        "dropDuplicateCalls",
        crate::core_trimming::DROP_DUPLICATE_CALLS_DEFAULT,
    );
    let duplicate_turns = number_of(
        view.as_ref(),
        "duplicateTurns",
        crate::core_trimming::DUPLICATE_TURNS_DEFAULT,
    );
    let invalid_outcomes_submitted = text_of(
        view.as_ref(),
        "invalidOutcomes",
        crate::core_trimming::INVALID_OUTCOMES_DEFAULT,
    );
    let supersede_match_submitted = text_of(
        view.as_ref(),
        "supersedeMatch",
        crate::core_trimming::SUPERSEDE_MATCH_DEFAULT,
    );
    let min_tokens = number_of(
        view.as_ref(),
        "minTokens",
        crate::core_trimming::MIN_TOKENS_DEFAULT,
    );
    let min_thought_chars = number_of(
        view.as_ref(),
        "minThoughtChars",
        crate::core_trimming::MIN_THOUGHT_CHARS_DEFAULT,
    );
    let safety_units = number_of(
        view.as_ref(),
        "safetyUnits",
        crate::core_trimming::SAFETY_UNITS_DEFAULT,
    );
    let max_units = number_of(
        view.as_ref(),
        "maxUnits",
        crate::core_trimming::MAX_UNITS_DEFAULT,
    );

    let (invalid_outcomes, invalid_outcomes_fallback) = outcome_set_of(&invalid_outcomes_submitted);
    let (supersede_match, _, supersede_match_fallback) = tier_of(&supersede_match_submitted);

    TrimmerSettings {
        drop_superseded_tool_calls,
        superseded_turns,
        trim_invalid_tools,
        invalid_tool_turns,
        invalid_outcomes,
        invalid_outcomes_submitted,
        invalid_outcomes_fallback,
        trim_thoughts,
        thought_turns,
        truncate_tool_requests,
        truncate_turns,
        supersede_match,
        supersede_match_submitted,
        supersede_match_fallback,
        drop_duplicate_calls,
        duplicate_turns,
        min_tokens,
        min_thought_chars,
        safety_units,
        max_units,
    }
}

// ---------------------------------------------------------------------------
// THE WRITER (`applyTrimPlan`, `:2246-2533`)
// ---------------------------------------------------------------------------

/// The roles one axis's candidate can legitimately name (`writableEntryOf`'s closed set,
/// `:2188-2204`): only an assistant entry owns `reasoning` or a request, and a whole-unit member
/// is its request plus the tool results answering it. A shifted index that lands on something
/// else is treated exactly like a missing entry - skipped, not written, and not thrown.
fn role_ok(entry: &ContextEntry, roles: &[&str]) -> bool {
    let role = match &entry.message {
        crate::contract::HarnessMessage::System { .. } => "system",
        crate::contract::HarnessMessage::User { .. } => "user",
        crate::contract::HarnessMessage::Assistant { .. } => "assistant",
        crate::contract::HarnessMessage::Tool { .. } => "tool",
    };

    roles.contains(&role)
}

/// THE WRITE-TIME VALIDITY CHECK, shared by all three write loops: the index must still resolve,
/// to a role this axis can name, and to an entry that is STILL being sent (writing `false` again
/// notifies and saves without changing anything). Nothing here re-enables: `false` stays the only
/// value this plugin stores.
fn writable_entry_of<'a>(
    entries: &'a [ContextEntry],
    index: usize,
    roles: &[&str],
) -> Option<&'a ContextEntry> {
    let entry = entries.iter().find(|looked_up| looked_up.index == index)?;

    if !role_ok(entry, roles) {
        return None;
    }

    if !entry.included {
        return None;
    }

    Some(entry)
}

/// The tier clauses a pass adds when a submitted `string` value was NOT honoured
/// (`fallbackClausesOf`, `:2111-2129`): emitted in a FIXED order, and only for the tiers that
/// actually fell back - at the declared defaults the message is byte-identical to the one this
/// plugin has always written.
fn fallback_clauses_of(settings: &TrimmerSettings) -> Vec<String> {
    let mut clauses: Vec<String> = Vec::new();

    if settings.invalid_outcomes_fallback {
        let used = if settings.invalid_outcomes.is_empty() {
            "none (the generalisation is off)".to_owned()
        } else {
            settings
                .invalid_outcomes
                .iter()
                .map(|outcome| outcome.as_str().to_owned())
                .collect::<Vec<_>>()
                .join("/")
        };

        clauses.push(format!(
            "invalidOutcomes \"{}\" has unknown names; used {used}",
            settings.invalid_outcomes_submitted
        ));
    }

    if settings.supersede_match_fallback {
        clauses.push(format!(
            "supersedeMatch \"{}\" is not a matcher; used \"{}\"",
            settings.supersede_match_submitted,
            settings.supersede_match.as_str()
        ));
    }

    clauses
}

/// Does this unit's line have to NAME its switch (`namesSwitchOnLine`, `:2139-2143`)? A unit
/// whose every committed result is `failed`/`rejected` is exactly the shape this message has
/// always described, so its line stays byte-identical; anything else is a shape the shipped rule
/// could never have produced.
fn names_switch_on_line(candidate: &crate::core_trimming::TrimCandidate) -> bool {
    candidate.fired_by == TrimmerToolRule::DropDuplicateCalls
        || candidate.invalid_outcomes.iter().any(|outcome| {
            !matches!(
                outcome,
                crate::core_trimming::TrimmerEffectiveOutcome::Failed
                    | crate::core_trimming::TrimmerEffectiveOutcome::Rejected
            )
        })
}

/// Does this candidate's line have to say the REQUEST entry was already gone before this pass
/// (`requestAlreadyWithheldOnLine`, `:2153-2154`): true when the write set does not contain the
/// unit's own leader - a truncation took the request on an EARLIER turn.
fn request_already_withheld_on_line(candidate: &crate::core_trimming::TrimCandidate) -> bool {
    !candidate.members.contains(&candidate.leader_index)
}

/// The truncate line's `results kept ...` tail (`resultsKeptOnLine`, `:2162-2163`).
fn results_kept_on_line(candidate: &crate::core_trimming::TruncateCandidate) -> String {
    if candidate.results.is_empty() {
        "none".to_owned()
    } else {
        candidate
            .results
            .iter()
            .map(|index| format!("#{index}"))
            .collect::<Vec<_>>()
            .join(",")
    }
}

/// The pass report's structured view of the POLICY (`policyReportOf`, `:2032-2104`). A switch
/// "fired" when it is on AND every withheld unit is one it is admitted to withhold; the two
/// non-unit axes are named after the unit rules only when THIS pass wrote on their axis.
fn policy_report_of(
    settings: &TrimmerSettings,
    candidates: &[&crate::core_trimming::TrimCandidate],
    thoughts: &[&crate::core_trimming::ThoughtCandidate],
    truncated: &[&crate::core_trimming::TruncateCandidate],
) -> Map<String, Value> {
    let accounts_for = |rule: TrimmerToolRule, switch_on: bool| {
        !candidates.is_empty()
            && switch_on
            && candidates
                .iter()
                .all(|candidate| candidate.admitted_by.contains(&rule))
    };

    let mut fired: Vec<String> = Vec::new();

    if accounts_for(
        TrimmerToolRule::DropSupersededToolCalls,
        settings.drop_superseded_tool_calls,
    ) {
        fired.push(TrimmerToolRule::DropSupersededToolCalls.as_str().to_owned());
    }

    if accounts_for(
        TrimmerToolRule::TrimInvalidTools,
        settings.trim_invalid_tools,
    ) {
        fired.push(TrimmerToolRule::TrimInvalidTools.as_str().to_owned());
    }

    if accounts_for(
        TrimmerToolRule::DropDuplicateCalls,
        settings.drop_duplicate_calls,
    ) {
        fired.push(TrimmerToolRule::DropDuplicateCalls.as_str().to_owned());
    }

    if !truncated.is_empty() {
        fired.push("truncateToolRequests".to_owned());
    }

    if !thoughts.is_empty() {
        fired.push("trimThoughts".to_owned());
    }

    let mut data = Map::new();

    data.insert(
        "dropSupersededToolCalls".to_owned(),
        json!(settings.drop_superseded_tool_calls),
    );
    data.insert(
        "supersededTurns".to_owned(),
        plugins::number_to_json(settings.superseded_turns),
    );
    data.insert(
        "trimInvalidTools".to_owned(),
        json!(settings.trim_invalid_tools),
    );
    data.insert(
        "invalidToolTurns".to_owned(),
        plugins::number_to_json(settings.invalid_tool_turns),
    );
    // '/'-joined so the field is one comparable string; '' means "the invalid-tools rule is off".
    data.insert(
        "invalidOutcomes".to_owned(),
        json!(
            settings
                .invalid_outcomes
                .iter()
                .map(|outcome| outcome.as_str().to_owned())
                .collect::<Vec<_>>()
                .join("/")
        ),
    );
    data.insert(
        "invalidOutcomesSubmitted".to_owned(),
        json!(settings.invalid_outcomes_submitted),
    );
    data.insert(
        "invalidOutcomesFallback".to_owned(),
        json!(settings.invalid_outcomes_fallback),
    );
    data.insert("trimThoughts".to_owned(), json!(settings.trim_thoughts));
    data.insert(
        "thoughtTurns".to_owned(),
        plugins::number_to_json(settings.thought_turns),
    );
    data.insert(
        "truncateToolRequests".to_owned(),
        json!(settings.truncate_tool_requests),
    );
    data.insert(
        "truncateTurns".to_owned(),
        plugins::number_to_json(settings.truncate_turns),
    );
    data.insert(
        "supersedeMatch".to_owned(),
        json!(settings.supersede_match.as_str()),
    );
    data.insert(
        "supersedeMatchSubmitted".to_owned(),
        json!(settings.supersede_match_submitted),
    );
    data.insert(
        "supersedeMatchFallback".to_owned(),
        json!(settings.supersede_match_fallback),
    );
    data.insert(
        "dropDuplicateCalls".to_owned(),
        json!(settings.drop_duplicate_calls),
    );
    data.insert(
        "duplicateTurns".to_owned(),
        plugins::number_to_json(settings.duplicate_turns),
    );
    data.insert(
        "minTokens".to_owned(),
        plugins::number_to_json(settings.min_tokens),
    );
    data.insert(
        "minThoughtChars".to_owned(),
        plugins::number_to_json(settings.min_thought_chars),
    );
    data.insert(
        "safetyUnits".to_owned(),
        plugins::number_to_json(settings.safety_units),
    );
    data.insert(
        "maxUnits".to_owned(),
        plugins::number_to_json(settings.max_units),
    );
    data.insert(
        "precedence".to_owned(),
        json!(crate::core_trimming::PASS_PRECEDENCE),
    );
    data.insert("fired".to_owned(), json!(fired));

    data
}

/// THE WRITER. Three axes, one pass, one pause window, ONE diagnostic. Withhold-only throughout:
/// `false` is the only value any of these axes stores, and a second pass over the same transcript
/// writes nothing - no flag write means no persistence notification, which means no save.
///
/// Each candidate's entry is RE-LOCATED BY INDEX (`turn.entries()` re-read after the pause), so a
/// transcript that moved inside the pause window produces a skip - counted per axis and named in
/// the report only when non-zero - rather than a write against the wrong turn, a `false` ->
/// `false` notification, or a `setReasoningIncluded` throw on a shifted non-assistant entry.
fn apply_trim_plan(
    scope: &PluginApi,
    turn: &dyn TurnControls,
    pass: &TrimmerPass,
) -> HandlerResult {
    let candidates = &pass.candidates;
    let thoughts = &pass.thoughts;
    let truncated = &pass.truncated;

    // Nothing on any axis: no write, no notification, no save, no report.
    if candidates.is_empty() && thoughts.is_empty() && truncated.is_empty() {
        return Ok(Contribution::nothing());
    }

    let settings = &pass.settings;
    let entries = turn.entries();
    let mut trimmed: Vec<&crate::core_trimming::TrimCandidate> = Vec::new();
    // Planned-but-not-written, per axis: counted, never listed, reported only when non-zero.
    let mut skipped_units = 0usize;
    let mut skipped_truncated = 0usize;
    let mut skipped_thoughts = 0usize;

    for candidate in candidates {
        // (a) THE WHOLE UNIT - `members` is this candidate's WRITE SET (its STILL-SENT members,
        //     leader first on a fresh unit), not a description of a cascade.
        let mut written = false;

        for member_index in &candidate.members {
            let Some(entry) = writable_entry_of(&entries, *member_index, &["assistant", "tool"])
            else {
                continue;
            };

            // `false` is the only stored spelling of "withheld", so re-enabling is exact and a
            // second pass changes nothing at all.
            if let Err(error) = turn.set_included(&entry.target(), false) {
                return Err(HandlerFailure::new(format!(
                    "context-trimmer could not withhold unit member {member_index}: {error}"
                )));
            }

            written = true;
        }

        if written {
            trimmed.push(candidate);
        } else {
            skipped_units += 1;
        }
    }

    let mut truncated_writes: Vec<&crate::core_trimming::TruncateCandidate> = Vec::new();

    for candidate in truncated {
        // ONE entry: the request. Deliberately NOT `candidate.results` - those are exactly the
        // entries this switch keeps sending.
        let Some(entry) = writable_entry_of(&entries, candidate.leader_index, &["assistant"])
        else {
            skipped_truncated += 1;
            continue;
        };

        if let Err(error) = turn.set_included(&entry.target(), false) {
            return Err(HandlerFailure::new(format!(
                "context-trimmer could not truncate request {}: {error}",
                candidate.leader_index
            )));
        }

        truncated_writes.push(candidate);
    }

    let mut withheld: Vec<&crate::core_trimming::ThoughtCandidate> = Vec::new();

    for candidate in thoughts {
        // THE ROLE CHECK IS LOAD-BEARING HERE: `set_reasoning_included` refuses a non-assistant
        // entry with a throw, and a throw inside this loop loses the whole pass report.
        let Some(entry) = writable_entry_of(&entries, candidate.entry_index, &["assistant"]) else {
            skipped_thoughts += 1;
            continue;
        };

        // THE SECOND LIVE FLAG on the same entry: somebody else flagging this entry inside the
        // pause window would otherwise get a `false` -> `false` write.
        if !entry.reasoning_included {
            skipped_thoughts += 1;
            continue;
        }

        // The flag — not the text — is what changes, so `reasoning` survives in canonical state.
        if let Err(error) = turn.set_reasoning_included(&entry.target(), false) {
            return Err(HandlerFailure::new(format!(
                "context-trimmer could not withhold thinking at {}: {error}",
                candidate.entry_index
            )));
        }

        withheld.push(candidate);
    }

    let skipped_total = skipped_units + skipped_truncated + skipped_thoughts;

    // A pass that wrote nothing AND skipped nothing is the ordinary no-op turn. A pass that wrote
    // nothing but SKIPPED something decided to trim and the transcript moved under it - and it
    // says so.
    if trimmed.is_empty()
        && truncated_writes.is_empty()
        && withheld.is_empty()
        && skipped_total == 0
    {
        return Ok(Contribution::nothing());
    }

    // THE PASS REPORT — ONE diagnostic for the whole round. Sections in the order the axes RAN,
    // joined by ' | '; each section present only when THAT axis wrote.
    let clauses = fallback_clauses_of(settings);
    let mut sections: Vec<String> = Vec::new();

    if !trimmed.is_empty() {
        let rows: Vec<String> = trimmed
            .iter()
            .map(|candidate| {
                let superseded_by = candidate
                    .resolver_message_id
                    .clone()
                    .unwrap_or_else(|| format!("index:{}", candidate.resolver_index));

                format!(
                    "#{}{} [{}] {} answered by {}{}{}",
                    candidate.leader_index,
                    candidate
                        .leader_message_id
                        .as_ref()
                        .map(|id| format!(" {id}"))
                        .unwrap_or_default(),
                    candidate
                        .invalid_outcomes
                        .iter()
                        .map(|outcome| outcome.as_str().to_owned())
                        .collect::<Vec<_>>()
                        .join("/"),
                    candidate.names.join("+"),
                    superseded_by,
                    if request_already_withheld_on_line(candidate) {
                        " (request already withheld)"
                    } else {
                        ""
                    },
                    if names_switch_on_line(candidate) {
                        format!(" via {}", candidate.fired_by.as_str())
                    } else {
                        String::new()
                    },
                )
            })
            .collect();

        sections.push(format!(
            "context-trimmer withheld {} superseded tool unit(s): {}",
            trimmed.len(),
            rows.join("; ")
        ));
    }

    if !truncated_writes.is_empty() {
        let rows: Vec<String> = truncated_writes
            .iter()
            .map(|candidate| {
                format!(
                    "#{}{} {} results kept {}",
                    candidate.leader_index,
                    candidate
                        .leader_message_id
                        .as_ref()
                        .map(|id| format!(" {id}"))
                        .unwrap_or_default(),
                    candidate.names.join("+"),
                    results_kept_on_line(candidate),
                )
            })
            .collect();

        sections.push(format!(
            "context-trimmer truncated {} tool request(s): {}",
            truncated_writes.len(),
            rows.join("; ")
        ));
    }

    if !withheld.is_empty() {
        let rows: Vec<String> = withheld
            .iter()
            .map(|candidate| {
                format!(
                    "#{}{} {} {} steps old {} chars ~{} tokens via trimThoughts={}",
                    candidate.entry_index,
                    candidate
                        .entry_message_id
                        .as_ref()
                        .map(|id| format!(" {id}"))
                        .unwrap_or_default(),
                    candidate.turn.as_str(),
                    candidate.steps_ago,
                    candidate.chars,
                    candidate.tokens,
                    horizon_spelling(candidate.horizon),
                )
            })
            .collect();

        sections.push(format!(
            "context-trimmer withheld {} thinking entry(s): {}",
            withheld.len(),
            rows.join("; ")
        ));
    }

    // THE SKIP CLAUSE, last of the axis sections and BEFORE the fallback clauses, and only when
    // something was actually skipped: at zero the whole message is byte-identical to what this
    // plugin has always written.
    if skipped_total > 0 {
        sections.push(format!(
            "context-trimmer skipped {skipped_total} planned write(s) whose entry had moved or \
             was already off (units {skipped_units}, requests {skipped_truncated}, thinking \
             {skipped_thoughts})"
        ));
    }

    sections.extend(clauses);

    // THE STRUCTURED RECORD. `units` rows name the write-set flag, the stored outcomes beside the
    // effective ones, and the attribution pair; `truncated` rows name the results that KEEP
    // riding; `thoughts` rows are always present (empty when this pass touched no thinking) so
    // the record's SHAPE does not depend on which switches fired; `skipped` is present ONLY when
    // non-zero.
    let units: Vec<Value> = trimmed
        .iter()
        .map(|candidate| {
            let mut row = Map::new();

            row.insert("index".to_owned(), json!(candidate.leader_index));

            if let Some(id) = &candidate.leader_message_id {
                row.insert("messageId".to_owned(), json!(id));
            }

            row.insert("members".to_owned(), json!(candidate.members));
            row.insert(
                "requestAlreadyWithheld".to_owned(),
                json!(request_already_withheld_on_line(candidate)),
            );
            row.insert(
                "outcomes".to_owned(),
                json!(
                    candidate
                        .outcomes
                        .iter()
                        .map(|outcome| serde_json::to_value(outcome).unwrap_or(Value::Null))
                        .collect::<Vec<_>>()
                ),
            );
            row.insert(
                "invalidOutcomes".to_owned(),
                json!(
                    candidate
                        .invalid_outcomes
                        .iter()
                        .map(|outcome| outcome.as_str().to_owned())
                        .collect::<Vec<_>>()
                ),
            );
            row.insert("names".to_owned(), json!(candidate.names));
            row.insert(
                "supersededBy".to_owned(),
                json!(
                    candidate
                        .resolver_message_id
                        .clone()
                        .unwrap_or_else(|| format!("index:{}", candidate.resolver_index))
                ),
            );
            row.insert("firedBy".to_owned(), json!(candidate.fired_by.as_str()));
            row.insert(
                "admittedBy".to_owned(),
                json!(
                    candidate
                        .admitted_by
                        .iter()
                        .map(|rule| rule.as_str().to_owned())
                        .collect::<Vec<_>>()
                ),
            );

            Value::Object(row)
        })
        .collect();

    let truncated_rows: Vec<Value> = truncated_writes
        .iter()
        .map(|candidate| {
            let mut row = Map::new();

            row.insert("index".to_owned(), json!(candidate.leader_index));

            if let Some(id) = &candidate.leader_message_id {
                row.insert("messageId".to_owned(), json!(id));
            }

            row.insert("names".to_owned(), json!(candidate.names));
            row.insert("results".to_owned(), json!(candidate.results));
            row.insert("firedBy".to_owned(), json!("truncateToolRequests"));

            Value::Object(row)
        })
        .collect();

    let thought_rows: Vec<Value> = withheld
        .iter()
        .map(|candidate| {
            let mut row = Map::new();

            row.insert("index".to_owned(), json!(candidate.entry_index));

            if let Some(id) = &candidate.entry_message_id {
                row.insert("messageId".to_owned(), json!(id));
            }

            row.insert("turn".to_owned(), json!(candidate.turn.as_str()));
            row.insert("stepsAgo".to_owned(), json!(candidate.steps_ago));
            row.insert("chars".to_owned(), json!(candidate.chars));
            row.insert("tokens".to_owned(), json!(candidate.tokens));
            row.insert("firedBy".to_owned(), json!("trimThoughts"));
            // The catalogue's integer spelling rule, so an integral horizon pins as `2`, not `2.0`.
            row.insert(
                "horizon".to_owned(),
                plugins::number_to_json(candidate.horizon),
            );

            Value::Object(row)
        })
        .collect();

    let mut data = Map::new();

    data.insert("units".to_owned(), Value::Array(units));
    data.insert("truncated".to_owned(), Value::Array(truncated_rows));
    data.insert("thoughts".to_owned(), Value::Array(thought_rows));

    if skipped_total > 0 {
        let mut skipped = Map::new();

        skipped.insert("units".to_owned(), json!(skipped_units));
        skipped.insert("requests".to_owned(), json!(skipped_truncated));
        skipped.insert("thinking".to_owned(), json!(skipped_thoughts));
        skipped.insert("total".to_owned(), json!(skipped_total));

        data.insert("skipped".to_owned(), Value::Object(skipped));
    }

    data.insert(
        "policy".to_owned(),
        Value::Object(policy_report_of(
            settings,
            &trimmed,
            &withheld,
            &truncated_writes,
        )),
    );

    scope.report(DiagnosticEvent::policy(sections.join(" | "), Some(data)));

    Ok(Contribution::nothing())
}

/// A horizon figure's report spelling: integral values print without a fraction (the TS report
/// prints the number JS holds, and `2` is what `2.0` prints as).
fn horizon_spelling(horizon: f64) -> String {
    if horizon.fract() == 0.0 && horizon.is_finite() {
        format!("{}", horizon as i64)
    } else {
        format!("{horizon}")
    }
}

/// THE ACTION (`executeTrimming`, `:2537-2544`): guards, plan, write - the same trim a host wants
/// on a trigger of its own, MINUS the park/unpark trip (the handler owns that window; a direct
/// caller is already inside its own). Exported for the host-reuse seam the TS action documents.
pub fn execute_trimming(api: &PluginApi, turn: &dyn TurnControls) -> HandlerResult {
    // A refused turn reads no policy switch at all, so it plans the empty pass over the shipped
    // defaults and writes nothing.
    let entries: Vec<crate::core_pruning::ContextEntry> = turn
        .entries()
        .iter()
        .map(ContextEntry::as_prune_entry)
        .collect();
    let settings = trimmer_default_settings();
    let pass = plan_trimmer_pass(&entries, &settings);

    apply_trim_plan(api, turn, &pass)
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
    fn the_role_check_refuses_a_shifted_index_that_lands_on_the_wrong_role() {
        // THE WRITER'S SHARED RE-CHECK (`writableEntryOf`): a thought index that landed on a tool
        // or user message is a SKIP, not a write and not a throw - `set_reasoning_included` refuses
        // a non-assistant entry with a throw, and a throw inside the loop loses the whole pass
        // report. The unit axis may name assistant AND tool; the other two name assistant only.
        let entries = vec![
            crate::plugin::context::ContextEntry {
                index: 0,
                message: crate::contract::HarnessMessage::Tool {
                    content: "fine".to_owned(),
                    tool_call_id: "c1".to_owned(),
                    name: "read".to_owned(),
                    attachments: Vec::new(),
                    outcome: None,
                    included: None,
                    message_id: None,
                },
                included: true,
                reasoning_included: true,
                estimated_tokens: 0.0,
            },
            crate::plugin::context::ContextEntry {
                index: 1,
                message: crate::contract::HarnessMessage::User {
                    content: "go".to_owned(),
                    attachments: Vec::new(),
                    included: Some(false),
                    message_id: None,
                },
                included: false,
                reasoning_included: true,
                estimated_tokens: 0.0,
            },
        ];

        assert!(writable_entry_of(&entries, 0, &["assistant"]).is_none());
        assert!(writable_entry_of(&entries, 0, &["assistant", "tool"]).is_some());
        // An already-withheld entry is skipped on every axis: writing `false` again notifies and
        // saves without changing anything.
        assert!(writable_entry_of(&entries, 1, &["assistant", "tool"]).is_none());
        assert!(writable_entry_of(&entries, 99, &["assistant"]).is_none());
    }

    #[test]
    fn the_read_fallbacks_are_the_declared_defaults() {
        // Every fallback constant in the reader equals the catalogue descriptor's default - the TS
        // file states the duplication rule (the manifest scanner cannot read a computed literal, so
        // both places move together), and this pin compares them THROUGH the projection, which is
        // what "they move together" means at the boundary.
        let declared = |key: &str| {
            plugins::descriptor_of(PLUGIN_NAME, key)
                .expect("every key the reader falls back to is declared")
                .default
                .to_json()
        };

        assert_eq!(
            declared("trimInvalidTools"),
            json!(crate::core_trimming::TRIM_INVALID_TOOLS_DEFAULT)
        );
        assert_eq!(
            declared("invalidToolTurns"),
            plugins::number_to_json(crate::core_trimming::INVALID_TOOL_TURNS_DEFAULT)
        );
        assert_eq!(
            declared("trimThoughts"),
            json!(crate::core_trimming::TRIM_THOUGHTS_DEFAULT)
        );
        assert_eq!(
            declared("thoughtTurns"),
            plugins::number_to_json(crate::core_trimming::THOUGHT_TURNS_DEFAULT)
        );
        assert_eq!(
            declared("truncateToolRequests"),
            json!(crate::core_trimming::TRUNCATE_TOOL_REQUESTS_DEFAULT)
        );
        assert_eq!(
            declared("truncateTurns"),
            plugins::number_to_json(crate::core_trimming::TRUNCATE_TURNS_DEFAULT)
        );
        assert_eq!(
            declared("dropSupersededToolCalls"),
            json!(crate::core_trimming::DROP_SUPERSEDED_DEFAULT)
        );
        assert_eq!(
            declared("supersededTurns"),
            plugins::number_to_json(crate::core_trimming::SUPERSEDED_TURNS_DEFAULT)
        );
        assert_eq!(
            declared("dropDuplicateCalls"),
            json!(crate::core_trimming::DROP_DUPLICATE_CALLS_DEFAULT)
        );
        assert_eq!(
            declared("duplicateTurns"),
            plugins::number_to_json(crate::core_trimming::DUPLICATE_TURNS_DEFAULT)
        );
        assert_eq!(
            declared("invalidOutcomes"),
            json!(crate::core_trimming::INVALID_OUTCOMES_DEFAULT)
        );
        assert_eq!(
            declared("supersedeMatch"),
            json!(crate::core_trimming::SUPERSEDE_MATCH_DEFAULT)
        );
        assert_eq!(
            declared("minTokens"),
            plugins::number_to_json(crate::core_trimming::MIN_TOKENS_DEFAULT)
        );
        assert_eq!(
            declared("minThoughtChars"),
            plugins::number_to_json(crate::core_trimming::MIN_THOUGHT_CHARS_DEFAULT)
        );
        assert_eq!(
            declared("safetyUnits"),
            plugins::number_to_json(crate::core_trimming::SAFETY_UNITS_DEFAULT)
        );
        assert_eq!(
            declared("maxUnits"),
            plugins::number_to_json(crate::core_trimming::MAX_UNITS_DEFAULT)
        );
    }
}
