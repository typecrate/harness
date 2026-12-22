//! The context-trimmer's PURE plan half: the 17-key settings surface as values, the five axes'
//! eligibility rules, the economy gates, and the pass precedence - everything `planTrimmedUnits`
//! / `planTruncatedRequests` / `planWithheldThoughts` decide, as pure functions of
//! (entries, settings).
//!
//! TypeScript origin: `packages/underload/harness/src/engine/plugins/context-trimmer.plugin.ts`:
//!
//! * the settings surface and its closed sets (`:815-1047`), the unit facts (`:1072-1197`);
//! * the whole-unit plan (`planTrimmedUnits` `:1494-1603`);
//! * the truncate plan (`planTruncatedRequests` `:1649-1711`);
//! * the thinking plan (`planWithheldThoughts` `:1840-1922`);
//! * the economy gates (`applyEconomyGates` `:1351-1395`).
//!
//! The WRITER, the guards and the diagnostics live in [`crate::plugin::context_trimmer`]; the split
//! is the same one `core_pruning.rs` states for compaction ("this module owns the DECISION").
//!
//! REUSE, NOT RESTATEMENT: the unit mirror is [`crate::core_pruning::group_units`], the work
//! identity is [`crate::core_pruning::tool_call_fingerprint`] (the SAME helper compaction's
//! `resolves_pruned_failure` uses, so the two passes agree by construction), the token figure is
//! [`crate::core_pruning::withheld_tokens_of`], and the outcome read is
//! `HarnessMessage::stored_outcome` ("absent means completed"). The trimmer's plans are kept
//! SEPARATE from the compaction prune plan on purpose: the compaction plan keys units by work
//! fingerprint and files a `cancelled` or blank-`completed` result as a keep, while the trimmer
//! judges tool NAMES (the shipped loosening), fingerprints (when `supersedeMatch` says so, and
//! always for `dropDuplicateCalls`), and the EFFECTIVE outcome of each committed result.
//!
//! THE THREE ARITHMETICS THE PORT HAS TO KEEP EXACT
//! ------------------------------------------------
//! 1. **`maxUnits` 0 is UNBOUNDED here** - the OPPOSITE reading to compaction's
//!    `matches.slice(0, maxUnits)` (`core_pruning.rs`'s NOTE states the split); the plugin's own
//!    cap lives in THIS module so the difference never reaches the compaction planner.
//! 2. **The thinking horizon counts MODEL STEPS** (assistant entries, newest = 0) and rank 0 is
//!    exempt at EVERY value - the continuity floor. `0` and `1` are the same window.
//! 3. **The write set is PER MEMBER**: `includedMembersOf` is the unit's members MINUS the ones
//!    already withheld (never the `unit.included` conjunction), so a unit this plugin's OWN
//!    truncate axis halved stays trimmable, and a second pass over an unchanged transcript plans
//!    NOTHING (the idempotence skip is measured per member).

use std::collections::{HashMap, HashSet};

use crate::contract::{HarnessMessage, HarnessToolOutcome};
use crate::core_pruning::{
    ContextEntry, ContextUnit, RESOLVING_OUTCOME, UnitClass, group_units, tool_call_fingerprint,
    trim_js, utf16_len, withheld_tokens_of,
};

// ---------------------------------------------------------------------------
// The closed sets and their parse rules
// ---------------------------------------------------------------------------

/// One outcome the invalid-tools rule may act on (`TrimmerInvalidOutcome`, `:821`). All four are
/// ACTED ON: `failed`/`rejected` are the shipped rule's own class, while `cancelled`/`empty`
/// reach units the core classifier files as `mixed`/`answered`, so the generalisation judges them
/// through the effective outcome (below). `completed` is deliberately absent: a healthy answer is
/// only ever reachable through `dropDuplicateCalls`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrimmerInvalidOutcome {
    Failed,
    Rejected,
    Cancelled,
    Empty,
}

/// The closed set in the order each name is DOCUMENTED in - a normalised set is always emitted in
/// this order, so a report is stable whatever the operator typed (`INVALID_OUTCOME_NAMES`, `:825`).
pub const INVALID_OUTCOME_NAMES: [&str; 4] = ["failed", "rejected", "cancelled", "empty"];

impl TrimmerInvalidOutcome {
    /// The wire spelling of one name (the lowercase member of `INVALID_OUTCOME_NAMES`).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Failed => "failed",
            Self::Rejected => "rejected",
            Self::Cancelled => "cancelled",
            Self::Empty => "empty",
        }
    }

    /// The member one documented name spells, `None` for anything outside the closed set.
    #[must_use]
    pub fn of_name(name: &str) -> Option<Self> {
        match name {
            "failed" => Some(Self::Failed),
            "rejected" => Some(Self::Rejected),
            "cancelled" => Some(Self::Cancelled),
            "empty" => Some(Self::Empty),
            _ => None,
        }
    }
}

/// The documented default outcome set string (`INVALID_OUTCOMES_DEFAULT`, `:795`).
pub const INVALID_OUTCOMES_DEFAULT: &str = "failed,rejected";

/// `"failed, REJECTED , failed"` -> (`['failed','rejected']` in CANONICAL order, `unknown`).
///
/// Split on `,` ONLY (a `;`-separated input resolves to an empty set, which is documented
/// "the rule is off", not a fallback), every name trimmed and lower-cased, blanks dropped.
/// `unknown` is true when at least one TYPED name sits outside the closed set (an empty
/// submission is NOT a fallback - "an empty set disables the rule" is documented behaviour, not
/// a substitution); the result set filters the CANONICAL list, which both de-duplicates and
/// restores the documented order (`outcomeSetOf`, `:910-922`).
#[must_use]
pub fn outcome_set_of(submitted: &str) -> (Vec<TrimmerInvalidOutcome>, bool) {
    let typed: Vec<String> = submitted
        .split(',')
        .map(|name| trim_js(name).to_lowercase())
        .filter(|name| !name.is_empty())
        .collect();

    let unknown = typed
        .iter()
        .any(|name| TrimmerInvalidOutcome::of_name(name).is_none());
    let names = INVALID_OUTCOME_NAMES
        .iter()
        .filter(|name| typed.iter().any(|typed_name| typed_name == *name))
        .filter_map(|name| TrimmerInvalidOutcome::of_name(name))
        .collect();

    (names, unknown)
}

/// The supersession matcher (`TrimmerSupersedeMatch`, `:843-844`): `'name'` is the shipped
/// loosening (the tool NAME alone), `'fingerprint'` is compaction's exact rule (name AND
/// canonical arguments).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrimmerSupersedeMatch {
    Name,
    Fingerprint,
}

/// The closed set in documented order (`SUPERSEDE_MATCHES`, `:844`).
pub const SUPERSEDE_MATCHES: [&str; 2] = ["name", "fingerprint"];

impl TrimmerSupersedeMatch {
    /// The wire spelling.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Name => "name",
            Self::Fingerprint => "fingerprint",
        }
    }

    /// The documented fallback for a submitted value that is not a matcher (`tierOf`, `:959-964`).
    #[must_use]
    pub const fn fallback() -> Self {
        Self::Name
    }
}

/// The documented default matcher string (`SUPERSEDE_MATCH_DEFAULT`, `:797`).
pub const SUPERSEDE_MATCH_DEFAULT: &str = "name";

/// Trim + lowercase, then accept ONLY a documented member; anything else is the documented
/// fallback, and the flag records that a substitution happened so the diagnostic can name the
/// value submitted and the value used (`tierOf`, `:959-964`).
#[must_use]
pub fn tier_of(submitted: &str) -> (TrimmerSupersedeMatch, String, bool) {
    let typed = trim_js(submitted).to_lowercase();
    let match_found = SUPERSEDE_MATCHES.iter().any(|tier| *tier == typed);
    let tier = match typed.as_str() {
        "name" => TrimmerSupersedeMatch::Name,
        "fingerprint" => TrimmerSupersedeMatch::Fingerprint,
        _ => TrimmerSupersedeMatch::fallback(),
    };

    (tier, typed, !match_found)
}

/// A horizon, normalised for the gate: not finite or negative behaves as 0 ("protect nothing"),
/// the same reading `safetyUnits`/`maxUnits` already give a -1 or a NaN (`horizonOf`, `:970`).
/// The READ edge is coercion-only, so a hand-edited document keeps its value until this gate.
#[must_use]
pub const fn horizon_of(horizon: f64) -> f64 {
    if horizon.is_finite() {
        horizon.max(0.0)
    } else {
        0.0
    }
}

/// Is an item that sits `ago` positions behind the newest one old enough to act on? `ago` is 0
/// for the newest tool turn / model step, so `horizon: 2` protects `ago` 0 and 1 and admits
/// `ago` 2 and above - the exact N / N+1 boundary the operator reads (`olderThanHorizon`,
/// `:975`).
#[must_use]
pub fn older_than_horizon(ago: f64, horizon: f64) -> bool {
    ago >= horizon_of(horizon)
}

// ---------------------------------------------------------------------------
// The settings surface, as VALUES
// ---------------------------------------------------------------------------

/// The three WHOLE-UNIT tool rules, in ATTRIBUTION order (`TrimmerToolRule`, `:856`):
/// `admitted_by` is built in this order and `fired_by` is its first entry. Deliberately NOT the
/// settings declaration order - declaration order is what the pane renders, this is what a pass
/// report names, because a pass at the declared defaults IS the shipped rule. `truncateToolRequests`
/// is NOT in this union: it never withholds a unit, and it reports on its own axis.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrimmerToolRule {
    DropSupersededToolCalls,
    TrimInvalidTools,
    DropDuplicateCalls,
}

impl TrimmerToolRule {
    /// The switch key the report names.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::DropSupersededToolCalls => "dropSupersededToolCalls",
            Self::TrimInvalidTools => "trimInvalidTools",
            Self::DropDuplicateCalls => "dropDuplicateCalls",
        }
    }
}

/// Every policy value one turn runs with (`TrimmerSettings`, `:869-900`). Plain data on purpose:
/// the plan stays a pure function of (entries, settings), which is what keeps it re-runnable,
/// restart-stable and testable. The horizons are stored RAW (the read edge is coercion-only);
/// every gate normalises through [`horizon_of`].
#[derive(Debug, Clone, PartialEq)]
pub struct TrimmerSettings {
    pub drop_superseded_tool_calls: bool,
    pub superseded_turns: f64,
    pub trim_invalid_tools: bool,
    pub invalid_tool_turns: f64,
    /// The outcome set the invalid-tools rule acts on this turn: the documented closed set as
    /// submitted, filtered through `INVALID_OUTCOME_NAMES`. Empty == the rule is off.
    pub invalid_outcomes: Vec<TrimmerInvalidOutcome>,
    pub invalid_outcomes_submitted: String,
    /// True when the submitted string named at least one name outside the closed set (an empty
    /// submission is NOT a fallback).
    pub invalid_outcomes_fallback: bool,
    pub trim_thoughts: bool,
    pub thought_turns: f64,
    pub truncate_tool_requests: bool,
    pub truncate_turns: f64,
    pub supersede_match: TrimmerSupersedeMatch,
    pub supersede_match_submitted: String,
    pub supersede_match_fallback: bool,
    /// `DROP_DUPLICATE_CALLS_DEFAULT = false` (`:792`): the canvas `userView` stable-argument
    /// contract ships WITHOUT assuming the row is on.
    pub drop_duplicate_calls: bool,
    pub duplicate_turns: f64,
    pub min_tokens: f64,
    pub min_thought_chars: f64,
    pub safety_units: f64,
    /// 0 is UNBOUNDED here - the opposite reading to compaction's `maxUnits` (`:756-758`).
    pub max_units: f64,
}

/// The declared defaults, one constant each - every `_DEFAULT` below is the `default:` of the
/// catalogue descriptor, written out because the two halves must move together (the TS file's
/// `:776-802` block; its test pins the descriptor list key-by-key).
pub const TRIM_INVALID_TOOLS_DEFAULT: bool = true;
pub const INVALID_TOOL_TURNS_DEFAULT: f64 = 2.0;
pub const TRIM_THOUGHTS_DEFAULT: bool = true;
pub const THOUGHT_TURNS_DEFAULT: f64 = 2.0;
pub const TRUNCATE_TOOL_REQUESTS_DEFAULT: bool = false;
pub const TRUNCATE_TURNS_DEFAULT: f64 = 2.0;
pub const DROP_SUPERSEDED_DEFAULT: bool = true;
pub const SUPERSEDED_TURNS_DEFAULT: f64 = 2.0;
pub const DROP_DUPLICATE_CALLS_DEFAULT: bool = false;
pub const DUPLICATE_TURNS_DEFAULT: f64 = 2.0;
pub const MIN_TOKENS_DEFAULT: f64 = 0.0;
pub const MIN_THOUGHT_CHARS_DEFAULT: f64 = 0.0;
pub const SAFETY_UNITS_DEFAULT: f64 = 0.0;
pub const MAX_UNITS_DEFAULT: f64 = 0.0;

/// The configuration a pass runs with when nothing is read at all: the declared defaults, i.e.
/// exactly the shipped behaviour (`TRIMMER_DEFAULT_SETTINGS`, `:931-954`). It is the baseline a
/// settings table is written against - a caller spreads it and overrides one switch per case.
/// The default outcome set is built from the DOCUMENTED default string through the one parser, so
/// the default set and the descriptor's `default:` cannot drift apart by hand.
#[must_use]
pub fn trimmer_default_settings() -> TrimmerSettings {
    let (invalid_outcomes, _) = outcome_set_of(INVALID_OUTCOMES_DEFAULT);

    TrimmerSettings {
        drop_superseded_tool_calls: DROP_SUPERSEDED_DEFAULT,
        superseded_turns: SUPERSEDED_TURNS_DEFAULT,
        trim_invalid_tools: TRIM_INVALID_TOOLS_DEFAULT,
        invalid_tool_turns: INVALID_TOOL_TURNS_DEFAULT,
        invalid_outcomes,
        invalid_outcomes_submitted: INVALID_OUTCOMES_DEFAULT.to_owned(),
        invalid_outcomes_fallback: false,
        trim_thoughts: TRIM_THOUGHTS_DEFAULT,
        thought_turns: THOUGHT_TURNS_DEFAULT,
        truncate_tool_requests: TRUNCATE_TOOL_REQUESTS_DEFAULT,
        truncate_turns: TRUNCATE_TURNS_DEFAULT,
        supersede_match: TrimmerSupersedeMatch::Name,
        supersede_match_submitted: SUPERSEDE_MATCH_DEFAULT.to_owned(),
        supersede_match_fallback: false,
        drop_duplicate_calls: DROP_DUPLICATE_CALLS_DEFAULT,
        duplicate_turns: DUPLICATE_TURNS_DEFAULT,
        min_tokens: MIN_TOKENS_DEFAULT,
        min_thought_chars: MIN_THOUGHT_CHARS_DEFAULT,
        safety_units: SAFETY_UNITS_DEFAULT,
        max_units: MAX_UNITS_DEFAULT,
    }
}

// ---------------------------------------------------------------------------
// The effective outcome mapping (`:1066-1152`)
// ---------------------------------------------------------------------------

/// The effective outcome of one committed result: the four stored outcomes plus the DERIVED
/// `empty` (a `completed` result with no non-whitespace text AND no attachments). `completed`
/// (non-blank) is a member of this union and is in NO set the operator can name, which is exactly
/// what keeps a healthy answer's unit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrimmerEffectiveOutcome {
    Completed,
    Failed,
    Rejected,
    Cancelled,
    Empty,
}

impl TrimmerEffectiveOutcome {
    /// The wire spelling (lowercase, as the report joins them with `/`).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Rejected => "rejected",
            Self::Cancelled => "cancelled",
            Self::Empty => "empty",
        }
    }
}

/// The one decision `invalidOutcomes` is read against (`effectiveOutcomeOf`, `:1136-1152`):
/// * `failed`/`rejected`/`cancelled` come from the outcome key alone - a `cancelled` result is
///   NEVER re-read off its text (an abandoned call has no content worth judging);
/// * `completed` becomes `empty` when its text is blank AND it carries no attachments - a
///   `screenshot` result's image IS the entire result, so blank text alone must not read `empty`;
/// * a non-string-blank content stays `completed` (the conservative direction for a risky knob).
#[must_use]
pub fn effective_outcome_of(message: &HarnessMessage) -> TrimmerEffectiveOutcome {
    match message {
        HarnessMessage::Tool {
            content,
            attachments,
            ..
        } => {
            let outcome = message.stored_outcome();

            if outcome != RESOLVING_OUTCOME {
                return match outcome {
                    HarnessToolOutcome::Failed => TrimmerEffectiveOutcome::Failed,
                    HarnessToolOutcome::Rejected => TrimmerEffectiveOutcome::Rejected,
                    HarnessToolOutcome::Cancelled => TrimmerEffectiveOutcome::Cancelled,
                    HarnessToolOutcome::Completed => TrimmerEffectiveOutcome::Completed,
                };
            }

            if !attachments.is_empty() {
                return TrimmerEffectiveOutcome::Completed;
            }

            if trim_js(content).is_empty() {
                TrimmerEffectiveOutcome::Empty
            } else {
                TrimmerEffectiveOutcome::Completed
            }
        }
        // The facts pipeline only ever maps committed RESULTS; a non-tool message has no outcome
        // to judge, and reading one `completed` is the harmless total answer.
        _ => TrimmerEffectiveOutcome::Completed,
    }
}

// ---------------------------------------------------------------------------
// The per-unit facts (`TrimmingUnitFacts` / `factsOf`, `:1072-1197`)
// ---------------------------------------------------------------------------

/// The per-call facts the predicates need about one unit. Derived here rather than taken from
/// core, because core's classifier answers a DIFFERENT question (fingerprint-keyed, `mixed` is a
/// keep) while the trimmer asks about tool NAMES, about fingerprints, and about the EFFECTIVE
/// outcome of each committed result.
#[derive(Debug, Clone, PartialEq)]
pub struct TrimmingUnitFacts {
    /// Every tool the unit's block asked for, in call order (a repeated name appears twice).
    pub names: Vec<String>,
    /// One `toolCallFingerprint(name, arguments)` per call, in the SAME order as `names` - the
    /// two lists are read together, so they are built from one pass over the calls.
    pub keys: Vec<String>,
    /// The names that have at least one `completed` answer committed in THIS unit. A call with
    /// no committed result is absent, so an in-flight call can never be an answer.
    pub resolved_names: HashSet<String>,
    /// The fingerprint twin of `resolved_names` - the only thing a duplicate re-run may match
    /// against.
    pub resolved_keys: HashSet<String>,
    /// True when every call of the block has a committed result (core's own "not unanswered"
    /// test: `calls.length > 0 && results.length >= calls.length`).
    pub fully_answered: bool,
    /// The EFFECTIVE outcome of every committed result, in result order.
    pub effective_outcomes: Vec<TrimmerEffectiveOutcome>,
}

type EntryLookup<'a> = HashMap<usize, &'a ContextEntry>;

fn lookup_of<'a>(entries: &'a [ContextEntry]) -> EntryLookup<'a> {
    entries.iter().map(|entry| (entry.index, entry)).collect()
}

/// One assistant tool-call block's calls (id, name, WORK fingerprint) - the same `callsOf` `:1106`,
/// computed from ONE pass so names and keys can never shift out of alignment. A standalone message
/// has none.
fn calls_of(lookup: &EntryLookup<'_>, unit: &ContextUnit) -> Vec<(String, String, String)> {
    let Some(leader) = lookup.get(&unit.leader_index) else {
        return Vec::new();
    };

    match &leader.message {
        HarnessMessage::Assistant { tool_calls, .. } => tool_calls
            .iter()
            .map(|call| {
                (
                    call.id.clone(),
                    call.name.clone(),
                    tool_call_fingerprint(&call.name, &call.arguments),
                )
            })
            .collect(),
        _ => Vec::new(),
    }
}

/// The committed results of a unit, in member order (the same list and order core derives its
/// `outcomes` from, so `effective_outcomes` is index-for-index comparable with `unit.outcomes`).
fn results_of<'a>(lookup: &EntryLookup<'a>, unit: &ContextUnit) -> Vec<&'a HarnessMessage> {
    unit.members
        .iter()
        .filter_map(|index| lookup.get(index))
        .map(|member| &member.message)
        .filter(|message| matches!(message, HarnessMessage::Tool { .. }))
        .collect()
}

/// The committed results as `toolCallId -> outcome` (last-wins is the honest reading of a
/// hand-written transcript; a duplicate answer for one call id is not producible by the runtime).
fn outcomes_by_call_of<'a>(
    lookup: &EntryLookup<'a>,
    unit: &ContextUnit,
) -> HashMap<&'a str, HarnessToolOutcome> {
    let mut outcomes: HashMap<&str, HarnessToolOutcome> = HashMap::new();

    for result in results_of(lookup, unit) {
        if let HarnessMessage::Tool { tool_call_id, .. } = result {
            outcomes.insert(tool_call_id.as_str(), result.stored_outcome());
        }
    }

    outcomes
}

/// Everything the rules need to know about one unit, in one pass over its calls and results.
#[must_use]
pub fn facts_of(lookup: &EntryLookup<'_>, unit: &ContextUnit) -> TrimmingUnitFacts {
    let calls = calls_of(lookup, unit);
    let results = results_of(lookup, unit);
    let outcomes = outcomes_by_call_of(lookup, unit);
    let mut resolved_names: HashSet<String> = HashSet::new();
    let mut resolved_keys: HashSet<String> = HashSet::new();

    for (call_id, name, key) in &calls {
        // Only a COMMITTED `completed` answer resolves anything: a missing result means the call
        // is unanswered, and a failed/rejected/cancelled answer is not evidence of success.
        if outcomes.get(call_id.as_str()).copied() == Some(RESOLVING_OUTCOME) {
            resolved_names.insert(name.clone());
            resolved_keys.insert(key.clone());
        }
    }

    TrimmingUnitFacts {
        names: calls.iter().map(|(_, name, _)| name.clone()).collect(),
        keys: calls.iter().map(|(_, _, key)| key.clone()).collect(),
        resolved_names,
        resolved_keys,
        fully_answered: !calls.is_empty() && results.len() >= calls.len(),
        effective_outcomes: results
            .iter()
            .map(|result| effective_outcome_of(result))
            .collect(),
    }
}

/// Is this unit's result set entirely invalid under the operator's set? Every committed result
/// must be answered AND its effective outcome in the set. A unit mixing a healthy answer with an
/// invalid one is a keep (`completed` is in no set), and an all-`failed`/`rejected` unit under
/// the DEFAULT set is admitted exactly when core files it as `candidate` (`isInvalidUnder`,
/// `:1225-1233`).
#[must_use]
pub fn is_invalid_under(
    facts: &TrimmingUnitFacts,
    invalid_outcomes: &[TrimmerInvalidOutcome],
) -> bool {
    facts.fully_answered
        && !facts.effective_outcomes.is_empty()
        && facts.effective_outcomes.iter().all(|outcome| {
            invalid_outcomes
                .iter()
                .any(|named| named.as_str() == outcome.as_str())
        })
}

// ---------------------------------------------------------------------------
// The rank maps
// ---------------------------------------------------------------------------

/// THE TOOL-TURN HORIZONS (`toolTurnAgoOf`, `:1201-1218`): one entry per unit - how many NEWER
/// tool turns sit above it (newest tool turn = 0), and `f64::INFINITY` for a unit that is not a
/// tool turn (a leader whose block carries calls), so a horizon test on a non-tool unit can never
/// accidentally admit it.
#[must_use]
pub fn tool_turn_ago_of(units: &[ContextUnit]) -> Vec<f64> {
    // A unit is a tool turn exactly when its leader carries calls - which is exactly when the
    // core mirror recorded fingerprints for its calls.
    let tool_turns: Vec<usize> = units
        .iter()
        .enumerate()
        .filter(|(_, unit)| !unit.keys.is_empty())
        .map(|(index, _)| index)
        .collect();

    let mut ago = vec![f64::INFINITY; units.len()];

    for (position, index) in tool_turns.iter().enumerate() {
        ago[*index] = (tool_turns.len() - 1 - position) as f64;
    }

    ago
}

/// THE THOUGHT RANK MAP (`thoughtAgoOf`, `:1780-1797`): one entry per canonical entry - how many
/// MODEL STEPS (assistant entries) sit NEWER than it, the newest assistant entry = 0 - and
/// `f64::INFINITY` for anything that is not an assistant entry. Every assistant entry counts as a
/// step, thinking or not, over the CANONICAL list including already-flagged entries.
#[must_use]
pub fn thought_ago_of(entries: &[ContextEntry]) -> Vec<f64> {
    let mut ago = vec![f64::INFINITY; entries.len()];
    let mut steps = 0usize;

    for index in (0..entries.len()).rev() {
        if !matches!(entries[index].message, HarnessMessage::Assistant { .. }) {
            continue;
        }

        ago[index] = steps as f64;
        steps += 1;
    }

    ago
}

// ---------------------------------------------------------------------------
// The evidence search (`firstAnswerOf` / `answersWorkOf`, `:1241-1297`)
// ---------------------------------------------------------------------------

/// A resolver unit's inclusion is the UNIT-level reading: true only when EVERY member is sent -
/// deliberately stricter than the candidate side's per-member test, so a resolver whose REQUEST
/// a trimmer truncated (leader off, results still sent) is NOT believed (the TS `groupUnits`
/// `members.every(...)` rule; `core_pruning::ContextUnit.included` is the LEADER's flag and does
/// not answer this question).
fn unit_all_included(lookup: &EntryLookup<'_>, unit: &ContextUnit) -> bool {
    unit.members
        .iter()
        .all(|index| lookup.get(index).is_some_and(|member| member.included))
}

/// THE WRITE SET of one unit: its members that are STILL being sent, in canonical order
/// (`includedMembersOf`, `:1457-1458`). Empty means the unit is FULLY withheld - the idempotence
/// guarantee - and it is the ONLY skip (never `unit.included`).
fn included_members_of(lookup: &EntryLookup<'_>, unit: &ContextUnit) -> Vec<usize> {
    unit.members
        .iter()
        .copied()
        .filter(|index| lookup.get(index).is_some_and(|member| member.included))
        .collect()
}

/// The FIRST later, still-included unit that answered one piece of work with a `completed` result,
/// or `None`. `match` is the ONLY difference between the two evidence rules; a withheld resolver
/// is not evidence (the model would see neither the failure nor the answer).
fn first_answer_of<'a>(
    units: &'a [ContextUnit],
    facts: &'a [TrimmingUnitFacts],
    lookup: &EntryLookup<'_>,
    from: usize,
    matcher: TrimmerSupersedeMatch,
    work: &str,
) -> Option<&'a ContextUnit> {
    for later in from..units.len() {
        if !unit_all_included(lookup, &units[later]) {
            continue;
        }

        let answered = match matcher {
            TrimmerSupersedeMatch::Fingerprint => &facts[later].resolved_keys,
            TrimmerSupersedeMatch::Name => &facts[later].resolved_names,
        };

        if !answered.contains(work) {
            continue;
        }

        return Some(&units[later]);
    }

    None
}

/// The unit that answered EVERY call this unit made under `match`, or `None` when any call is
/// still unanswered (all-or-nothing on purpose; the answers may sit in different later units).
/// The reported resolver is the EARLIEST answering unit across all calls. A block with no calls
/// has no work to be answered - `every` would be vacuously true.
fn answers_work_of<'a>(
    units: &'a [ContextUnit],
    facts: &'a [TrimmingUnitFacts],
    lookup: &EntryLookup<'_>,
    index: usize,
    matcher: TrimmerSupersedeMatch,
    work: &[(String, String)],
) -> Option<&'a ContextUnit> {
    if work.is_empty() {
        return None;
    }

    let mut resolver: Option<&ContextUnit> = None;

    for (name, key) in work {
        let answer = first_answer_of(
            units,
            facts,
            lookup,
            index + 1,
            matcher,
            if matcher == TrimmerSupersedeMatch::Fingerprint {
                key
            } else {
                name
            },
        )?;

        if resolver.is_none_or(|resolver| answer.leader_index < resolver.leader_index) {
            resolver = Some(answer);
        }
    }

    resolver
}

// ---------------------------------------------------------------------------
// The candidates
// ---------------------------------------------------------------------------

/// One unit the trimmer wants withheld, with everything an operator needs to audit it
/// (`TrimCandidate`, `:1398-1443`).
#[derive(Debug, Clone, PartialEq)]
pub struct TrimCandidate {
    /// The unit's identity for the report - the leader's canonical index. Since the write set is
    /// per member it is no longer guaranteed to be one of the entries THIS pass writes.
    pub leader_index: usize,
    pub leader_message_id: Option<String>,
    /// THE WRITE SET: every canonical index THIS pass stops sending, in canonical order (the
    /// unit's members MINUS the ones already withheld). Never empty.
    pub members: Vec<usize>,
    /// The outcomes the TRANSCRIPT records for this unit's committed results - stored, never
    /// re-decided.
    pub outcomes: Vec<HarnessToolOutcome>,
    /// The EFFECTIVE outcome of each committed result - the values `invalidOutcomes` was matched
    /// against.
    pub invalid_outcomes: Vec<TrimmerEffectiveOutcome>,
    /// The tool names withheld.
    pub names: Vec<String>,
    /// EVERY switch that is allowed to withhold this unit, in attribution order.
    pub admitted_by: Vec<TrimmerToolRule>,
    /// The switch the REPORT attributes the withholding to: the first entry of `admitted_by`.
    pub fired_by: TrimmerToolRule,
    /// The SUPERSEDING UNIT - the EARLIEST unit that answered any one of the withheld calls.
    pub resolver_index: usize,
    pub resolver_message_id: Option<String>,
}

/// One assistant REQUEST entry whose tool results stay in the context
/// (`TruncateCandidate`, `:1610-1627`).
#[derive(Debug, Clone, PartialEq)]
pub struct TruncateCandidate {
    pub leader_index: usize,
    pub leader_message_id: Option<String>,
    /// THE ONLY canonical index this write stops sending - one entry deep on purpose, so the
    /// economy gates measure the request text that leaves.
    pub members: Vec<usize>,
    /// The results this write KEEPS sending, narrowed to the ones still being sent.
    pub results: Vec<usize>,
    /// The tool names whose request left.
    pub names: Vec<String>,
}

/// Which side of the last user entry one thought sits on (`ThoughtCandidate.turn`, `:1723-1728`).
/// Not a rule any more - the report line names it because "why did MY current reasoning
/// disappear" is the first question an operator asks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TurnPhase {
    Open,
    Closed,
}

impl TurnPhase {
    /// The report spelling.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Closed => "closed",
        }
    }
}

/// One assistant entry whose recorded thinking this pass wants withheld (`ThoughtCandidate`,
/// `:1719-1753`).
#[derive(Debug, Clone, PartialEq)]
pub struct ThoughtCandidate {
    pub entry_index: usize,
    pub entry_message_id: Option<String>,
    pub turn: TurnPhase,
    /// How many MODEL STEPS older this entry is than the newest one (0 exempt at every horizon).
    pub steps_ago: usize,
    /// Characters of thinking the flag removes - UTF-16 code units, the estimator's `.length`.
    pub chars: usize,
    /// The SAME saving in the product's token convention (`ceil(chars / 4)`), derived from
    /// `chars`, never measured independently.
    pub tokens: usize,
    /// The horizon in force when this entry was admitted, next to the number actually compared.
    pub horizon: f64,
}

/// One turn's decision (`TrimmerPass`, `:1951-1956`): the policy it ran with and the three lists.
/// Three lists rather than one because the three axes write different things.
#[derive(Debug, Clone, PartialEq)]
pub struct TrimmerPass {
    pub settings: TrimmerSettings,
    pub candidates: Vec<TrimCandidate>,
    pub truncated: Vec<TruncateCandidate>,
    pub thoughts: Vec<ThoughtCandidate>,
}

/// The precedence the pass report carries (`PASS_PRECEDENCE`, `:1969`): the three axes are
/// planned in exactly this order and each later axis is told what the earlier one took.
pub const PASS_PRECEDENCE: &str = "whole-unit trim > truncate request > withhold thinking";

/// Estimated tokens the shared convention converts a character count into
/// (`estimateTokensFromChars`, `core/context-estimate.ts`).
#[must_use]
pub const fn tokens_from_chars(chars: usize) -> usize {
    chars.div_ceil(crate::core_pruning::CHARS_PER_TOKEN)
}

/// Can any WHOLE-UNIT tool rule withhold anything this turn? (`unitRuleEnabled`, `:1054-1057`).
/// The duplicate rule counts on its own: with both supersession booleans off it is still a tool
/// policy.
#[must_use]
pub fn unit_rule_enabled(settings: &TrimmerSettings) -> bool {
    settings.drop_superseded_tool_calls
        || (settings.trim_invalid_tools && !settings.invalid_outcomes.is_empty())
        || settings.drop_duplicate_calls
}

/// Can the TOOL side write anything this turn - a whole-unit trim or a truncation?
/// (`toolRuleEnabled`, `:1063-1064`). Truncate counts on its own, or a truncate-only turn would
/// take the synchronous "nothing to do" return and never write.
#[must_use]
pub fn tool_rule_enabled(settings: &TrimmerSettings) -> bool {
    unit_rule_enabled(settings) || settings.truncate_tool_requests
}

// ---------------------------------------------------------------------------
// The economy gates (`applyEconomyGates`, `:1351-1395`)
// ---------------------------------------------------------------------------

/// The bounded number a gate knob means: non-finite or negative behaves as 0 (the same rule
/// `core_pruning::bounded` states for the compaction knobs).
fn bounded(value: f64) -> f64 {
    if value.is_finite() {
        value.max(0.0)
    } else {
        0.0
    }
}

/// THE ECONOMY GATES, applied to the tool candidate set in one fixed order - tail horizon, cap,
/// floor - and never to a thinking write. They run PER AXIS (whole-unit trim, then truncate), not
/// over one merged set: a pass has to earn its own keep.
///
/// THE FIGURE IS THE WRITE SET'S, NOT THE UNIT'S: the floor reads each candidate's `members`, and
/// for the whole-unit axis that list is the unit's STILL-SENT members, so a unit whose request an
/// earlier truncation already withheld is judged on its surviving results.
///
/// Generic over the candidate shape: both tool axes read nothing off a candidate except the
/// canonical indices in its write set (`members_of`).
fn economy_select<T: Clone>(
    matched: &[(usize, T)],
    members_of: &dyn Fn(&T) -> &[usize],
    unit_count: usize,
    entries: &[ContextEntry],
    settings: &TrimmerSettings,
) -> Vec<T> {
    if matched.is_empty() {
        return Vec::new();
    }

    // 1. THE TAIL HORIZON, in UNITS, counted FROM THE END of the transcript - never the per-run
    //    iteration. `>=` against `units.length - safety`, so 0 protects NOTHING and a horizon
    //    larger than the transcript protects all of it.
    let safety = bounded(settings.safety_units);
    let first_protected = unit_count.saturating_sub(safety as usize);
    let outside: Vec<&(usize, T)> = matched
        .iter()
        .filter(|(unit_index, _)| *unit_index < first_protected)
        .collect();

    // 2. THE PER-PASS CAP, oldest-first (the walk that built `matched` is already in ascending
    //    position order). Deliberately NOT compaction's `slice(0, maxUnits)`: there 0 means
    //    "nothing", here 0 is the DOCUMENTED unbounded default.
    let max_units = bounded(settings.max_units);
    let selected: Vec<&(usize, T)> = if max_units == 0.0 {
        outside
    } else {
        outside.into_iter().take(max_units as usize).collect()
    };

    if selected.is_empty() {
        return Vec::new();
    }

    // 3. THE SAVINGS FLOOR, measured on what the cap left - cap first, then floor. `minTokens: 0`
    //    short-circuits the estimator entirely.
    let min_tokens = bounded(settings.min_tokens);

    if min_tokens == 0.0 {
        return selected
            .into_iter()
            .map(|(_, candidate)| (*candidate).clone())
            .collect();
    }

    let mut withheld: HashSet<usize> = HashSet::new();

    for (_, candidate) in &selected {
        for index in members_of(candidate) {
            withheld.insert(*index);
        }
    }

    let messages: Vec<HarnessMessage> = entries.iter().map(|entry| entry.message.clone()).collect();

    // Below the floor the WHOLE pass is rejected, not part of it: half a batch is exactly the
    // cache churn the floor exists to avoid.
    if withheld_tokens_of(&messages, &withheld) < min_tokens {
        return Vec::new();
    }

    selected
        .into_iter()
        .map(|(_, candidate)| (*candidate).clone())
        .collect()
}

// ---------------------------------------------------------------------------
// The three plans
// ---------------------------------------------------------------------------

/// THE POLICY, whole-unit side (`planTrimmedUnits`, `:1494-1603`). Pure: same entries plus same
/// settings, same plan. Oldest-first - the walk order and the cache-friendly one. A unit is
/// visited ONCE, so it can appear at most once however many switches admit it (the rules are
/// OR-therefore-unioned, never stacked).
///
/// Per unit, in order: (1) its write set must not be empty (idempotence, MEASURED PER MEMBER);
/// (2) it must have work of its own and not be `standalone`/`unanswered`; (3) its horizon and a
/// switch must both allow it, BEFORE any later-unit search; (4) the work must be ANSWERED (one
/// search per MATCHER - the duplicate rule always re-runs on the FINGERPRINT, whatever
/// `supersedeMatch` says); (5) the survivors run the economy gates.
#[must_use]
pub fn plan_trimmed_units(
    entries: &[ContextEntry],
    settings: &TrimmerSettings,
) -> Vec<TrimCandidate> {
    // No whole-unit rule is on, so nothing can be withheld: skip the unit mirror entirely.
    if !unit_rule_enabled(settings) {
        return Vec::new();
    }

    let lookup = lookup_of(entries);
    let units = group_units(entries);
    let facts: Vec<TrimmingUnitFacts> = units.iter().map(|unit| facts_of(&lookup, unit)).collect();
    // THE HORIZON MAP, once per pass: the three rules count the SAME tool turns and can never
    // disagree about what "2 tool turns ago" means for one another.
    let ago = tool_turn_ago_of(&units);

    let mut matched: Vec<(usize, TrimCandidate)> = Vec::new();

    for (index, unit) in units.iter().enumerate() {
        let own = &facts[index];

        // (1) Idempotence, MEASURED PER MEMBER: the skip fires only when NOTHING of the unit is
        //     left to write; `unit.included` (the conjunction) would also skip the half state
        //     THIS plugin's own truncate axis creates.
        let write_set = included_members_of(&lookup, unit);

        if write_set.is_empty() {
            continue;
        }

        // (2) No work of its own, or an in-flight call: nothing here is superseded.
        if matches!(unit.kind, UnitClass::Standalone | UnitClass::Unanswered) {
            continue;
        }

        if own.names.is_empty() {
            continue;
        }

        // (3) Which switches may look at this unit at all - horizon first, because it is one
        //     integer comparison against a map already built.
        let shipped_applies = settings.drop_superseded_tool_calls
            && unit.kind == UnitClass::Candidate
            && older_than_horizon(ago[index], settings.superseded_turns);
        let invalid_applies = settings.trim_invalid_tools
            && older_than_horizon(ago[index], settings.invalid_tool_turns)
            && !settings.invalid_outcomes.is_empty()
            && is_invalid_under(own, &settings.invalid_outcomes);
        let duplicate_applies = settings.drop_duplicate_calls
            && older_than_horizon(ago[index], settings.duplicate_turns)
            && matches!(unit.kind, UnitClass::Candidate | UnitClass::Answered);

        if !(shipped_applies || invalid_applies || duplicate_applies) {
            continue;
        }

        // The unit's work, one entry per CALL: the shipped matcher needs the name, the exact one
        // the fingerprint, and both come from the same call list.
        let calls = calls_of(&lookup, unit);
        let work: Vec<(String, String)> = calls
            .iter()
            .map(|(_, name, key)| (name.clone(), key.clone()))
            .collect();

        // (4) Evidence. One search per MATCHER, and only for the rules that asked for it. The
        //     duplicate rule never reads `supersedeMatch`: withholding work the model used on a
        //     name-only match is the failure mode the switch text rules out.
        let superseder = if shipped_applies || invalid_applies {
            answers_work_of(
                &units,
                &facts,
                &lookup,
                index,
                settings.supersede_match,
                &work,
            )
        } else {
            None
        };
        let rerun = if duplicate_applies {
            answers_work_of(
                &units,
                &facts,
                &lookup,
                index,
                TrimmerSupersedeMatch::Fingerprint,
                &work,
            )
        } else {
            None
        };

        let mut admitted_by: Vec<TrimmerToolRule> = Vec::new();
        let mut resolver: Option<&ContextUnit> = None;

        if let Some(superseder) = superseder {
            if shipped_applies {
                admitted_by.push(TrimmerToolRule::DropSupersededToolCalls);
            }
            if invalid_applies {
                admitted_by.push(TrimmerToolRule::TrimInvalidTools);
            }
            resolver = Some(superseder);
        }

        if let Some(rerun) = rerun {
            admitted_by.push(TrimmerToolRule::DropDuplicateCalls);
            // The supersession evidence names the line when both fired; the re-run is the same
            // later success seen through the stricter matcher, so it never adds a second answer.
            resolver = resolver.or(Some(rerun));
        }

        let Some(resolver) = resolver else {
            continue;
        };

        let fired_by = *admitted_by
            .first()
            .expect("a resolver exists, so at least one rule admitted this unit");

        matched.push((
            index,
            TrimCandidate {
                leader_index: unit.leader_index,
                leader_message_id: unit.leader_message_id.clone(),
                members: write_set,
                outcomes: unit.outcomes.clone(),
                invalid_outcomes: own.effective_outcomes.clone(),
                names: own.names.clone(),
                admitted_by,
                fired_by,
                resolver_index: resolver.leader_index,
                resolver_message_id: resolver.leader_message_id.clone(),
            },
        ));
    }

    economy_select(
        &matched,
        &|candidate: &TrimCandidate| &candidate.members,
        units.len(),
        entries,
        settings,
    )
}

/// THE TRUNCATE POLICY (`planTruncatedRequests`, `:1649-1711`). Pure, like every other plan here.
/// Per tool unit, oldest first: the toggle; the LEADER still included (read off the leader, not
/// the unit conjunction); a real tool unit WITH at least one committed result (the pairing guard
/// counts every COMMITTED result - role only, never the flag); its horizon; and precedence - a
/// unit this SAME pass is already withholding whole leaves entirely.
#[must_use]
pub fn plan_truncated_requests(
    entries: &[ContextEntry],
    settings: &TrimmerSettings,
    trimmed_entries: Option<&HashSet<usize>>,
) -> Vec<TruncateCandidate> {
    if !settings.truncate_tool_requests {
        return Vec::new();
    }

    let lookup = lookup_of(entries);
    let units = group_units(entries);
    let ago = tool_turn_ago_of(&units);

    let mut matched: Vec<(usize, TruncateCandidate)> = Vec::new();

    for (index, unit) in units.iter().enumerate() {
        // (2) The request itself is already not being sent. `ContextUnit.included` IS the
        //     leader's flag (core's mirror), which is exactly what this rule reads.
        if !unit.included {
            continue;
        }

        // (3) Not a tool unit, or a tool unit with no committed answer to keep.
        if matches!(unit.kind, UnitClass::Standalone | UnitClass::Unanswered) {
            continue;
        }

        // THE PAIRING GUARD counts every COMMITTED result - role only, never the flag.
        let results: Vec<usize> = unit
            .members
            .iter()
            .copied()
            .filter(|index| {
                lookup
                    .get(index)
                    .is_some_and(|member| matches!(member.message, HarnessMessage::Tool { .. }))
            })
            .collect();

        if results.is_empty() {
            continue;
        }

        // THE REPORT LIST is the NARROWER set: `results kept #...` claims "these entries are
        // STILL being sent", so a result already switched off must not be named as one of them.
        let kept: Vec<usize> = results
            .iter()
            .copied()
            .filter(|index| lookup.get(index).is_some_and(|member| member.included))
            .collect();

        // (4) Inside its horizon: the request stays.
        if !older_than_horizon(ago[index], settings.truncate_turns) {
            continue;
        }

        // (5) The whole-unit rules already took it.
        if trimmed_entries.is_some_and(|taken| taken.contains(&unit.leader_index)) {
            continue;
        }

        let own = facts_of(&lookup, unit);

        matched.push((
            index,
            TruncateCandidate {
                leader_index: unit.leader_index,
                leader_message_id: unit.leader_message_id.clone(),
                members: vec![unit.leader_index],
                results: kept,
                names: own.names,
            },
        ));
    }

    economy_select(
        &matched,
        &|candidate: &TruncateCandidate| &candidate.members,
        units.len(),
        entries,
        settings,
    )
}

/// THE THINKING POLICY (`planWithheldThoughts`, `:1840-1922`). Pure, and no in-process state - a
/// restarted process re-derives the same list, and the entries already flagged simply drop out
/// of it, which is what makes a second pass write NOTHING.
///
/// Per canonical entry: (1) the toggle; (2) the entry must CARRY thinking (a non-empty string);
/// (3) not ALREADY flagged, not an entry the model never sees, not an entry this SAME pass is
/// about to withhold entirely (passed IN, so the axes stay provably independent); (4) THE
/// CONTINUITY FLOOR - rank 0 exempt at every horizon; (5) the horizon (`ago >= N`); (6) the
/// character floor over what would actually be written.
#[must_use]
pub fn plan_withheld_thoughts(
    entries: &[ContextEntry],
    settings: &TrimmerSettings,
    withheld_entries: Option<&HashSet<usize>>,
) -> Vec<ThoughtCandidate> {
    // (1) The toggle, before anything is read off the transcript.
    if !settings.trim_thoughts {
        return Vec::new();
    }

    let ago = thought_ago_of(entries);

    // THE BOUNDARY: the last user entry in canonical order; everything after it is the open turn.
    // `None` (no user entry at all) makes every assistant entry part of the open turn.
    let last_user_index = entries
        .iter()
        .rposition(|entry| matches!(entry.message, HarnessMessage::User { .. }));

    let mut selected: Vec<ThoughtCandidate> = Vec::new();

    for entry in entries {
        let HarnessMessage::Assistant {
            reasoning,
            reasoning_included,
            ..
        } = &entry.message
        else {
            continue;
        };

        // (2) Thinking has to exist to be withheld.
        let Some(reasoning) = reasoning.as_deref() else {
            continue;
        };

        if reasoning.is_empty() {
            continue;
        }

        // (3) Idempotence, the "entry the model never sees" case, and the same-pass case.
        if reasoning_included.as_ref() == Some(&false) {
            continue;
        }

        if !entry.included {
            continue;
        }

        if withheld_entries.is_some_and(|taken| taken.contains(&entry.index)) {
            continue;
        }

        let turn = match last_user_index {
            Some(last_user_index) if entry.index > last_user_index => TurnPhase::Open,
            _ => TurnPhase::Closed,
        };

        let steps_ago = ago[entry.index];

        // (4) THE CONTINUITY FLOOR, ahead of the horizon so no horizon value can reach it.
        if steps_ago == 0.0 {
            continue;
        }

        // (5) The horizon, same gate as every other horizon here (`ago >= N`).
        if !older_than_horizon(steps_ago, settings.thought_turns) {
            continue;
        }

        let chars = utf16_len(reasoning);

        selected.push(ThoughtCandidate {
            entry_index: entry.index,
            entry_message_id: entry.message_id().map(str::to_owned),
            turn,
            steps_ago: steps_ago as usize,
            chars,
            tokens: tokens_from_chars(chars),
            horizon: horizon_of(settings.thought_turns),
        });
    }

    // (6) THE FLOOR, in characters, over what would actually be written. `0` short-circuits it.
    //     Below the floor the thinking side writes NOTHING - not a partial set.
    let floor = bounded(settings.min_thought_chars);

    if floor == 0.0 || selected.is_empty() {
        return selected;
    }

    let chars: usize = selected.iter().map(|candidate| candidate.chars).sum();

    if chars < floor as usize {
        return Vec::new();
    }

    selected
}

/// THE PRECEDENCE, stated once and reported: the three axes are planned in exactly this order
/// (`planOf`, `:1974-2022`) and each later axis is told what the earlier one took, so a
/// transcript position gets at most one decision per pass. `settings` travels WITH the plan
/// because the report has to name the configuration that actually produced these withholdings.
#[must_use]
pub fn plan_trimmer_pass(entries: &[ContextEntry], settings: &TrimmerSettings) -> TrimmerPass {
    // Step 1, the whole-unit tool side. `plan_trimmed_units` gates itself on its own three
    // switches, so a turn with none of them on pays no mirror walk; the truncate axis has its
    // own gate and its own walk for the same reason.
    let candidates = plan_trimmed_units(entries, settings);

    // The entries the TOOL side is about to remove: every member of a withheld unit, plus the
    // single request entry each truncation takes. Computed from the plan, never from a second
    // settings read - that is what keeps `trim_thoughts` provably independent of the tool
    // switches.
    let mut removed_entries: HashSet<usize> = HashSet::new();

    for candidate in &candidates {
        for member in &candidate.members {
            removed_entries.insert(*member);
        }
    }

    // Step 2, planned against the SAME entries snapshot and told what step 1 took.
    let truncated = plan_truncated_requests(entries, settings, Some(&removed_entries));

    for candidate in &truncated {
        for member in &candidate.members {
            removed_entries.insert(*member);
        }
    }

    // Step 3, planned from the SAME entries snapshot - so the axes of one pass cannot describe
    // two different transcripts.
    let thoughts = plan_withheld_thoughts(entries, settings, Some(&removed_entries));

    TrimmerPass {
        settings: settings.clone(),
        candidates,
        truncated,
        thoughts,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contract::HarnessToolCall;

    fn entry(index: usize, message: HarnessMessage) -> ContextEntry {
        let included = !message.is_withheld();

        ContextEntry {
            index,
            message,
            included,
        }
    }

    fn assistant(
        text: &str,
        calls: Vec<HarnessToolCall>,
        reasoning: Option<&str>,
    ) -> HarnessMessage {
        HarnessMessage::Assistant {
            content: text.to_owned(),
            tool_calls: calls,
            reasoning: reasoning.map(str::to_owned),
            included: None,
            reasoning_included: None,
            message_id: None,
        }
    }

    #[test]
    fn the_default_settings_are_the_declared_defaults() {
        let settings = trimmer_default_settings();

        assert_eq!(
            settings,
            TrimmerSettings {
                drop_superseded_tool_calls: true,
                superseded_turns: 2.0,
                trim_invalid_tools: true,
                invalid_tool_turns: 2.0,
                invalid_outcomes: vec![
                    TrimmerInvalidOutcome::Failed,
                    TrimmerInvalidOutcome::Rejected
                ],
                invalid_outcomes_submitted: "failed,rejected".to_owned(),
                invalid_outcomes_fallback: false,
                trim_thoughts: true,
                thought_turns: 2.0,
                truncate_tool_requests: false,
                truncate_turns: 2.0,
                supersede_match: TrimmerSupersedeMatch::Name,
                supersede_match_submitted: "name".to_owned(),
                supersede_match_fallback: false,
                // The canvas `userView` contract ships WITHOUT assuming this row is on.
                drop_duplicate_calls: false,
                duplicate_turns: 2.0,
                min_tokens: 0.0,
                min_thought_chars: 0.0,
                safety_units: 0.0,
                max_units: 0.0,
            }
        );
    }

    #[test]
    fn the_outcome_set_parses_canonically_and_flags_unknown_names() {
        // Canonical order + de-dup + case folding, with the unknown flag.
        let (names, unknown) = outcome_set_of("failed, REJECTED , failed");
        assert_eq!(
            names,
            vec![
                TrimmerInvalidOutcome::Failed,
                TrimmerInvalidOutcome::Rejected
            ]
        );
        assert!(!unknown);

        // `;` is NOT a separator: the whole text is one unknown name, so the set is EMPTY and the
        // rule is off - documented behaviour, flagged.
        let (names, unknown) = outcome_set_of("failed; rejected");
        assert!(names.is_empty());
        assert!(unknown);

        // An empty submission is NOT a fallback.
        let (names, unknown) = outcome_set_of("");
        assert!(names.is_empty());
        assert!(!unknown);

        // `completed` is not in the closed set: dropped as an unknown name.
        let (names, unknown) = outcome_set_of("completed");
        assert!(names.is_empty());
        assert!(unknown);
    }

    #[test]
    fn the_matcher_tier_accepts_only_the_two_documented_spellings() {
        assert_eq!(
            tier_of("Fingerprint"),
            (
                TrimmerSupersedeMatch::Fingerprint,
                "fingerprint".to_owned(),
                false
            )
        );
        assert_eq!(
            tier_of("sometimes"),
            (TrimmerSupersedeMatch::Name, "sometimes".to_owned(), true)
        );
    }

    #[test]
    fn the_horizon_gate_reads_a_nonsense_number_as_zero() {
        assert_eq!(horizon_of(-1.0), 0.0);
        assert_eq!(horizon_of(f64::NAN), 0.0);
        assert_eq!(horizon_of(2.0), 2.0);
        assert!(older_than_horizon(2.0, 2.0));
        assert!(!older_than_horizon(1.0, 2.0));
    }

    #[test]
    fn the_effective_mapping_judges_one_result_at_a_time() {
        let failed = HarnessMessage::Tool {
            content: "boom".to_owned(),
            tool_call_id: "c1".to_owned(),
            name: "read".to_owned(),
            attachments: Vec::new(),
            outcome: Some(HarnessToolOutcome::Failed),
            included: None,
            message_id: None,
        };
        let blank = HarnessMessage::Tool {
            content: "   ".to_owned(),
            tool_call_id: "c2".to_owned(),
            name: "grep".to_owned(),
            attachments: Vec::new(),
            outcome: None,
            included: None,
            message_id: None,
        };
        let blank_with_pixels = HarnessMessage::Tool {
            content: String::new(),
            tool_call_id: "c3".to_owned(),
            name: "screenshot".to_owned(),
            attachments: vec![crate::contract::HarnessAttachment {
                id: "att-1".to_owned(),
                kind: crate::contract::AttachmentKind::Image,
                marker: "[Image 1]".to_owned(),
                name: "shot.png".to_owned(),
                mime: "image/png".to_owned(),
                size: 0,
                data: String::new(),
            }],
            outcome: None,
            included: None,
            message_id: None,
        };

        assert_eq!(
            effective_outcome_of(&failed),
            TrimmerEffectiveOutcome::Failed
        );
        assert_eq!(effective_outcome_of(&blank), TrimmerEffectiveOutcome::Empty);
        // A screenshot's image IS the result, so blank text must not read `empty`.
        assert_eq!(
            effective_outcome_of(&blank_with_pixels),
            TrimmerEffectiveOutcome::Completed
        );
    }

    #[test]
    fn the_rank_maps_count_the_domain_newest_first() {
        let entries = vec![
            entry(0, assistant("a", vec![], None)),
            entry(1, assistant("b", vec![], None)),
            entry(
                2,
                HarnessMessage::User {
                    content: "go".to_owned(),
                    attachments: Vec::new(),
                    included: None,
                    message_id: None,
                },
            ),
        ];

        // Assistant entries are the steps: the newest is 0, and a user entry is +Infinity.
        assert_eq!(thought_ago_of(&entries), vec![1.0, 0.0, f64::INFINITY]);
    }

    #[test]
    fn the_tokens_convention_is_ceil_chars_over_four() {
        assert_eq!(tokens_from_chars(0), 0);
        assert_eq!(tokens_from_chars(4), 1);
        assert_eq!(tokens_from_chars(5), 2);
    }
}
