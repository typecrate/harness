//! W12c / T25 — THE CONTEXT TRIMMER: the five axes' pure plans, the guards, the writer over the
//! real inclusion writes, the diagnostics, and the catalogue row's re-sync (pinned in
//! `tests/plugins.rs::the_trimmer_row_is_byte_faithful_to_the_current_descriptor`).
//!
//! TypeScript authority (read off `packages/underload/harness`, never observed from this build):
//! `src/engine/plugins/context-trimmer.plugin.ts` — the settings surface and closed sets
//! (`:815-1047`), the facts and evidence search (`:1072-1297`), `planTrimmedUnits` (`:1494-1603`),
//! `planTruncatedRequests` (`:1649-1711`), `planWithheldThoughts` (`:1840-1922`), the economy
//! gates (`:1351-1395`), the guards (`:1933-1938`), `applyTrimPlan` (`:2246-2533`) and the
//! handler (`:2564-2608`); `docs/plugins.md:480-517` for the operator-facing table.
//!
//! THE PATH UNDER TEST is the production one: `StoreTurnControls` (the store-backed round
//! controls) over a crafted conversation, the session's settings handle, and — for the
//! next-request pins — the bare `AgentExecutor` against a scripted provider (the W12a pattern).

use std::collections::{HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::Response;
use futures_util::future::BoxFuture;
use serde_json::{Map, Value, json};
use tokio_util::sync::CancellationToken;

use typecrate_harness::agents::AgentCatalogue;
use typecrate_harness::config::HarnessRuntimeSettings;
use typecrate_harness::contract::{
    CreateSessionRequest, HarnessEvent, HarnessMessage, HarnessToolCall, HarnessToolOutcome,
    ProviderConfig, ToolDecl, ToolSummary, TurnOutcome,
};
use typecrate_harness::core_pruning::ContextEntry as PruneEntry;
use typecrate_harness::core_trimming::{
    TrimmerInvalidOutcome, TrimmerSettings, TrimmerSupersedeMatch, TrimmerToolRule, TurnPhase,
    plan_trimmed_units, plan_trimmer_pass, plan_truncated_requests, plan_withheld_thoughts,
    trimmer_default_settings,
};
use typecrate_harness::events::EventHub;
use typecrate_harness::package_root;
use typecrate_harness::plugin::context::{
    ContextEntry, ControlError, EditPatch, EntryTarget, PluginRuntime, TurnControls,
};
use typecrate_harness::plugin::context_trimmer::{ContextTrimmerPlugin, PLUGIN_NAME};
use typecrate_harness::plugin::diagnostics::{DiagnosticEvent, DiagnosticReporter};
use typecrate_harness::plugin::event::{Contribution, LifecycleEvent, Payload, TurnBeforePayload};
use typecrate_harness::plugin::hooks::HookBus;
use typecrate_harness::plugin::host::{Plugin, PluginHost};
use typecrate_harness::ports::{
    ToolExecCtx, ToolExecOutcome, ToolPolicy, ToolRuntime, TurnExecutor, TurnInput,
};
use typecrate_harness::projector::TurnProjectorFactory;
use typecrate_harness::registry::HarnessRegistry;
use typecrate_harness::store::actions::StoreTaskHost;
use typecrate_harness::store::plugin_runtime::{StorePluginRuntime, StoreTurnControls};
use typecrate_harness::store::{Store, StoreConfig};
use typecrate_harness::turn;

// ---------------------------------------------------------------------------
// The transcript crafts (pure-plan side: `core_pruning::ContextEntry` values)
// ---------------------------------------------------------------------------

fn entry(index: usize, message: HarnessMessage) -> PruneEntry {
    let included = !message.is_withheld();

    PruneEntry {
        index,
        message,
        included,
    }
}

fn user(content: &str) -> HarnessMessage {
    HarnessMessage::User {
        content: content.to_owned(),
        attachments: Vec::new(),
        included: None,
        message_id: None,
    }
}

fn call(id: &str, name: &str, arguments: &str) -> HarnessToolCall {
    HarnessToolCall {
        id: id.to_owned(),
        name: name.to_owned(),
        arguments: arguments.to_owned(),
    }
}

fn assistant(
    content: &str,
    calls: Vec<HarnessToolCall>,
    reasoning: Option<&str>,
) -> HarnessMessage {
    HarnessMessage::Assistant {
        content: content.to_owned(),
        tool_calls: calls,
        reasoning: reasoning.map(str::to_owned),
        included: None,
        reasoning_included: None,
        message_id: None,
    }
}

fn tool(
    call_id: &str,
    name: &str,
    text: &str,
    outcome: Option<HarnessToolOutcome>,
) -> HarnessMessage {
    HarnessMessage::Tool {
        content: text.to_owned(),
        tool_call_id: call_id.to_owned(),
        name: name.to_owned(),
        attachments: Vec::new(),
        outcome,
        included: None,
        message_id: None,
    }
}

/// The superseded craft at the DEFAULT horizons: three tool turns, the failed one is the oldest
/// (`ago = 2`), so `supersededTurns: 2` / `invalidToolTurns: 2` admit exactly it.
fn superseded_entries() -> Vec<PruneEntry> {
    vec![
        entry(0, user("go")),
        entry(
            1,
            assistant("reading", vec![call("c1", "read", r#"{"path":"a"}"#)], None),
        ),
        entry(
            2,
            tool("c1", "read", "boom", Some(HarnessToolOutcome::Failed)),
        ),
        entry(
            3,
            assistant(
                "retrying",
                vec![call("c2", "read", r#"{"path":"a"}"#)],
                None,
            ),
        ),
        entry(4, tool("c2", "read", "fine", None)),
        entry(
            5,
            assistant("again", vec![call("c3", "read", r#"{"path":"a"}"#)], None),
        ),
        entry(6, tool("c3", "read", "ok", None)),
        entry(7, user("more")),
    ]
}

/// The settings a case overrides ONE key of: the shipped default table is the baseline every pin
/// spreads from (the TS test file's own discipline).
fn settings_with(override_settings: impl FnOnce(&mut TrimmerSettings)) -> TrimmerSettings {
    let mut settings = trimmer_default_settings();

    override_settings(&mut settings);

    settings
}

fn names_of(candidates: &[typecrate_harness::core_trimming::TrimCandidate]) -> Vec<String> {
    candidates
        .iter()
        .flat_map(|candidate| candidate.names.clone())
        .collect()
}

// ---------------------------------------------------------------------------
// THE SETTINGS SURFACE (the 17-key contract, pinned at the value level)
// ---------------------------------------------------------------------------

#[test]
fn the_default_surface_is_the_shipped_posture_and_the_duplicate_row_is_off() {
    let settings = trimmer_default_settings();

    // The canvas `userView` stable-argument contract ships WITHOUT assuming the row is on: older
    // duplicate views survive by default.
    assert!(!settings.drop_duplicate_calls);
    assert!(!settings.truncate_tool_requests);

    // Every horizon ships 2; every economy knob ships 0.
    assert_eq!(settings.superseded_turns, 2.0);
    assert_eq!(settings.invalid_tool_turns, 2.0);
    assert_eq!(settings.thought_turns, 2.0);
    assert_eq!(settings.truncate_turns, 2.0);
    assert_eq!(settings.duplicate_turns, 2.0);
    assert_eq!(settings.min_tokens, 0.0);
    assert_eq!(settings.min_thought_chars, 0.0);
    assert_eq!(settings.safety_units, 0.0);
    assert_eq!(settings.max_units, 0.0);

    assert_eq!(settings.invalid_outcomes_submitted, "failed,rejected");
    assert_eq!(settings.supersede_match_submitted, "name");
    assert_eq!(settings.supersede_match, TrimmerSupersedeMatch::Name);
}

// ---------------------------------------------------------------------------
// AXIS 1+2: the whole-unit rules (superseded, invalid-tools) and their gates
// ---------------------------------------------------------------------------

#[test]
fn the_superseded_rule_admits_the_oldest_tool_turn_past_its_horizon_with_both_switches() {
    let settings = trimmer_default_settings();
    let candidates = plan_trimmed_units(&superseded_entries(), &settings);

    assert_eq!(candidates.len(), 1);

    let candidate = &candidates[0];

    // Leader-first write set, the stored outcome beside the effective one, and the attribution
    // pair: at the declared defaults BOTH supersession switches admit an all-failed unit, and
    // `firedBy` is the first in attribution order (the shipped rule).
    assert_eq!(candidate.leader_index, 1);
    assert_eq!(candidate.members, vec![1, 2]);
    assert_eq!(candidate.outcomes, vec![HarnessToolOutcome::Failed]);
    assert_eq!(
        candidate.invalid_outcomes,
        vec![typecrate_harness::core_trimming::TrimmerEffectiveOutcome::Failed]
    );
    assert_eq!(names_of(&candidates), vec!["read"]);
    assert_eq!(
        candidate.admitted_by,
        vec![
            TrimmerToolRule::DropSupersededToolCalls,
            TrimmerToolRule::TrimInvalidTools
        ]
    );
    assert_eq!(candidate.fired_by, TrimmerToolRule::DropSupersededToolCalls);
    assert_eq!(candidate.resolver_index, 3);
}

#[test]
fn the_horizon_is_the_exact_n_n_plus_one_boundary_on_tool_turns() {
    let entries = superseded_entries();

    // The failed unit sits at ago 2 (three tool turns above it are the two newest). `2` protects
    // the two newest tool turns and admits it; `3` protects it too; `0` exempts nothing.
    let two = trimmer_default_settings();
    assert_eq!(plan_trimmed_units(&entries, &two).len(), 1);

    // The invalid-tools rule defaults on with the same horizon, so the SUPERSEDED boundary is
    // pinned with it off: `3` protects the failed unit (ago 2), `0` exempts nothing.
    let three = settings_with(|settings| {
        settings.trim_invalid_tools = false;
        settings.superseded_turns = 3.0;
    });
    assert!(plan_trimmed_units(&entries, &three).is_empty());

    let zero = settings_with(|settings| {
        settings.trim_invalid_tools = false;
        settings.superseded_turns = 0.0;
    });
    assert_eq!(plan_trimmed_units(&entries, &zero).len(), 1);
}

#[test]
fn a_second_pass_over_a_trimmmed_transcript_plans_nothing_new_per_member() {
    let entries = superseded_entries();
    let settings = trimmer_default_settings();
    let first = plan_trimmed_units(&entries, &settings);

    assert_eq!(first.len(), 1);

    // The first pass's write set applied: entries 1 and 2 withheld.
    let mut second = entries.clone();
    second[1].included = false;
    second[2].included = false;

    assert!(plan_trimmed_units(&second, &settings).is_empty());

    // THE HALF STATE: a unit whose REQUEST an earlier truncation already withheld is still
    // trimmable — its surviving result is the write set, leader-first order broken by the
    // member that is actually left.
    let mut half = entries.clone();
    half[1].included = false;

    let candidates = plan_trimmed_units(&half, &settings);

    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].members, vec![2]);
}

#[test]
fn kind_gates_hold_standalone_and_unanswered_units_out_of_every_unit_rule() {
    // An unanswered block (a call with no committed result) is never touched, whatever the
    // horizons say.
    let unanswered = vec![
        entry(0, user("go")),
        entry(
            1,
            assistant("reading", vec![call("c1", "read", "{}")], None),
        ),
        entry(
            2,
            assistant("retrying", vec![call("c2", "read", "{}")], None),
        ),
        entry(3, tool("c2", "read", "fine", None)),
        entry(4, user("more")),
    ];
    let zero = settings_with(|settings| settings.superseded_turns = 0.0);

    assert!(plan_trimmed_units(&unanswered, &zero).is_empty());
}

#[test]
fn a_withheld_resolver_is_not_evidence() {
    // ONE failed unit and ONE resolver, at zero horizons (the craft has a single tool turn on
    // each side, so a horizon of 2 would protect everything).
    let craft = |withhold_resolver: bool| {
        let mut entries = vec![
            entry(0, user("go")),
            entry(
                1,
                assistant("reading", vec![call("c1", "read", "{}")], None),
            ),
            entry(
                2,
                tool("c1", "read", "boom", Some(HarnessToolOutcome::Failed)),
            ),
            entry(
                3,
                assistant("retrying", vec![call("c2", "read", "{}")], None),
            ),
            entry(4, tool("c2", "read", "fine", None)),
            entry(5, user("more")),
        ];

        if withhold_resolver {
            entries[3].included = false;
        }

        entries
    };
    let zero = settings_with(|settings| {
        settings.superseded_turns = 0.0;
        settings.invalid_tool_turns = 0.0;
    });

    // The resolver answers: the failure leaves.
    assert_eq!(plan_trimmed_units(&craft(false), &zero).len(), 1);

    // The resolver's leader withheld: the model would see NEITHER the failure nor the answer,
    // so the failure stays and NOTHING is said about it (the rule's silent no-op).
    assert!(plan_trimmed_units(&craft(true), &zero).is_empty());
}

#[test]
fn the_invalid_rule_widens_over_the_outcome_set_and_only_over_it() {
    // An all-`cancelled` block: core files it `Mixed`, so the shipped classifier never proposes
    // it — the generalisation does, when the operator names `cancelled`.
    let cancelled = vec![
        entry(0, user("go")),
        entry(
            1,
            assistant("listing", vec![call("c1", "read", "{}")], None),
        ),
        entry(
            2,
            tool("c1", "read", "", Some(HarnessToolOutcome::Cancelled)),
        ),
        entry(
            3,
            assistant("retrying", vec![call("c2", "read", "{}")], None),
        ),
        entry(4, tool("c2", "read", "fine", None)),
    ];

    // Default set {failed, rejected}: a keep.
    assert!(plan_trimmed_units(&cancelled, &trimmer_default_settings()).is_empty());

    // `cancelled` named: admitted (fully answered, every effective outcome in the set, and a
    // later still-included completed answer for the name).
    let with_cancelled = settings_with(|settings| {
        settings.invalid_outcomes = vec![
            TrimmerInvalidOutcome::Failed,
            TrimmerInvalidOutcome::Rejected,
            TrimmerInvalidOutcome::Cancelled,
        ];
        settings.invalid_tool_turns = 0.0;
    });
    let candidates = plan_trimmed_units(&cancelled, &with_cancelled);

    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].invalid_outcomes[0].as_str(), "cancelled");
    // Attribution: the superseded switch does NOT admit a Mixed unit, so only the generalisation
    // names the line.
    assert_eq!(
        candidates[0].admitted_by,
        vec![TrimmerToolRule::TrimInvalidTools]
    );

    // A MIXED block (cancelled + healthy) is a keep under EVERY combination: the healthy answer's
    // effective outcome is `completed`, which no set admits.
    let mixed = vec![
        entry(0, user("go")),
        entry(
            1,
            assistant(
                "two",
                vec![call("c1", "read", "{}"), call("c2", "read", "{}")],
                None,
            ),
        ),
        entry(
            2,
            tool("c1", "read", "", Some(HarnessToolOutcome::Cancelled)),
        ),
        entry(3, tool("c2", "read", "fine", None)),
        entry(4, assistant("later", vec![call("c3", "read", "{}")], None)),
        entry(5, tool("c3", "read", "fine", None)),
    ];

    assert!(plan_trimmed_units(&mixed, &with_cancelled).is_empty());
}

#[test]
fn the_empty_outcome_reads_the_text_and_never_a_screenshots_pixels() {
    // A blank-text completed result is `empty` ONLY when it carries no attachments: the
    // `screenshot` contract is `toolMedia('', images)` — the image IS the entire result.
    let blank = vec![
        entry(0, user("go")),
        entry(
            1,
            assistant("grepping", vec![call("c1", "grep", "{}")], None),
        ),
        entry(2, tool("c1", "grep", "   ", None)),
        entry(
            3,
            assistant("retrying", vec![call("c2", "grep", "{}")], None),
        ),
        entry(4, tool("c2", "grep", "hits", None)),
    ];

    // Default set: the blank result is `completed` (stored) and `empty` (effective), and `empty`
    // is in NO shipped set — a keep.
    assert!(plan_trimmed_units(&blank, &trimmer_default_settings()).is_empty());

    // `empty` named: admitted, and the report line must NAME its switch (a shape the shipped
    // rule could never have produced).
    let with_empty = settings_with(|settings| {
        settings.invalid_outcomes = vec![TrimmerInvalidOutcome::Empty];
        settings.drop_superseded_tool_calls = false;
        settings.invalid_tool_turns = 0.0;
    });
    let candidates = plan_trimmed_units(&blank, &with_empty);

    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].outcomes, vec![HarnessToolOutcome::Completed]);
    assert_eq!(
        candidates[0].invalid_outcomes[0].as_str(),
        "empty",
        "the stored outcome says completed; the pass judged empty"
    );
    assert_eq!(candidates[0].fired_by, TrimmerToolRule::TrimInvalidTools);
}

#[test]
fn supersede_match_name_is_loose_and_fingerprint_is_compactions_exact_rule() {
    // A failed `read("a")` answered later by a completed `read("b")`: NAME admits it (the
    // shipped loosening), FINGERPRINT does not (different arguments are different work).
    let entries = vec![
        entry(0, user("go")),
        entry(
            1,
            assistant("a", vec![call("c1", "read", r#"{"path":"a"}"#)], None),
        ),
        entry(
            2,
            tool("c1", "read", "boom", Some(HarnessToolOutcome::Failed)),
        ),
        entry(
            3,
            assistant("b", vec![call("c2", "read", r#"{"path":"b"}"#)], None),
        ),
        entry(4, tool("c2", "read", "fine", None)),
        entry(
            5,
            assistant("c", vec![call("c3", "read", r#"{"path":"c"}"#)], None),
        ),
        entry(6, tool("c3", "read", "ok", None)),
    ];

    let by_name = plan_trimmed_units(&entries, &trimmer_default_settings());
    assert_eq!(by_name.len(), 1);
    assert_eq!(by_name[0].resolver_index, 3);

    let by_fingerprint = settings_with(|settings| {
        settings.supersede_match = TrimmerSupersedeMatch::Fingerprint;
    });
    assert!(plan_trimmed_units(&entries, &by_fingerprint).is_empty());
}

#[test]
fn every_name_must_be_answered_all_or_nothing_at_unit_granularity() {
    // A block that called A and B where only A was retried successfully stays whole.
    let entries = vec![
        entry(0, user("go")),
        entry(
            1,
            assistant(
                "both",
                vec![call("c1", "read", "{}"), call("c2", "write", "{}")],
                None,
            ),
        ),
        entry(
            2,
            tool("c1", "read", "boom", Some(HarnessToolOutcome::Failed)),
        ),
        entry(
            3,
            tool("c2", "write", "boom", Some(HarnessToolOutcome::Failed)),
        ),
        entry(4, assistant("retry", vec![call("c3", "read", "{}")], None)),
        entry(5, tool("c3", "read", "fine", None)),
        entry(6, assistant("again", vec![call("c4", "read", "{}")], None)),
        entry(7, tool("c4", "read", "ok", None)),
    ];

    assert!(plan_trimmed_units(&entries, &trimmer_default_settings()).is_empty());
}

// ---------------------------------------------------------------------------
// AXIS 3: truncate
// ---------------------------------------------------------------------------

#[test]
fn the_truncate_axis_drops_only_old_requests_and_narrows_the_kept_list() {
    let mut entries = superseded_entries();
    // The tool axes OFF, the truncate axis ON with no horizon: every tool unit's request is
    // old enough, oldest first.
    let settings = settings_with(|settings| {
        settings.drop_superseded_tool_calls = false;
        settings.trim_invalid_tools = false;
        settings.truncate_tool_requests = true;
        settings.truncate_turns = 0.0;
    });

    let candidates = plan_truncated_requests(&entries, &settings, None);

    assert_eq!(candidates.len(), 3);
    assert_eq!(
        candidates
            .iter()
            .map(|candidate| candidate.leader_index)
            .collect::<Vec<_>>(),
        vec![1, 3, 5],
        "oldest first"
    );
    assert_eq!(candidates[0].members, vec![1], "the request entry only");
    assert_eq!(candidates[0].results, vec![2]);
    assert_eq!(
        candidates
            .iter()
            .flat_map(|c| c.names.clone())
            .collect::<Vec<_>>(),
        vec!["read"; 3]
    );
    // The report list is the NARROWER set: a result already switched off is not named as kept.
    entries[2].included = false;
    let narrowed = plan_truncated_requests(&entries, &settings, None);

    assert_eq!(narrowed[0].results, Vec::<usize>::new());

    // PRECEDENCE: a unit this SAME pass is already withholding whole leaves entirely.
    let taken: HashSet<usize> = [1].into_iter().collect();
    let deferred = plan_truncated_requests(&entries, &settings, Some(&taken));

    assert_eq!(
        deferred
            .iter()
            .map(|candidate| candidate.leader_index)
            .collect::<Vec<_>>(),
        vec![3, 5]
    );
}

#[test]
fn the_truncate_toggle_is_off_and_a_truncated_request_stays_untruncated() {
    let entries = superseded_entries();

    // Off by default: no truncate write exists at all.
    assert!(plan_truncated_requests(&entries, &trimmer_default_settings(), None).is_empty());

    // A request the operator already switched off is not written twice.
    let mut off = entries.clone();
    off[1].included = false;
    let settings = settings_with(|settings| {
        settings.truncate_tool_requests = true;
        settings.truncate_turns = 0.0;
        settings.drop_superseded_tool_calls = false;
        settings.trim_invalid_tools = false;
    });

    assert_eq!(
        plan_truncated_requests(&off, &settings, None)
            .iter()
            .map(|candidate| candidate.leader_index)
            .collect::<Vec<_>>(),
        vec![3, 5]
    );
}

// ---------------------------------------------------------------------------
// AXIS 4: withhold thinking
// ---------------------------------------------------------------------------

fn thinking_entries() -> Vec<PruneEntry> {
    vec![
        entry(0, user("go")),
        entry(1, assistant("one", Vec::new(), Some("one"))),
        entry(2, user("mid")),
        entry(3, assistant("two", Vec::new(), Some("two"))),
        entry(4, assistant("three", Vec::new(), Some("three"))),
        entry(5, user("more")),
    ]
}

#[test]
fn the_thought_horizon_counts_model_steps_and_the_newest_step_is_exempt_at_every_value() {
    // Steps: entry 4 is the newest (ago 0), 3 is one older (ago 1), 1 is two older (ago 2).
    for horizon in [0.0, 1.0] {
        let settings = settings_with(|settings| settings.thought_turns = horizon);
        let candidates = plan_withheld_thoughts(&thinking_entries(), &settings, None);

        assert_eq!(
            candidates
                .iter()
                .map(|candidate| candidate.entry_index)
                .collect::<Vec<_>>(),
            vec![1, 3],
            "`{horizon}` and 1 are the same window: the rank-0 floor exempts the newest step"
        );
    }

    // The shipped 2 keeps the two newest steps: only entry 1 leaves.
    let candidates = plan_withheld_thoughts(&thinking_entries(), &trimmer_default_settings(), None);

    assert_eq!(
        candidates
            .iter()
            .map(|candidate| candidate.entry_index)
            .collect::<Vec<_>>(),
        vec![1]
    );
    assert_eq!(candidates[0].turn, TurnPhase::Closed);
    assert_eq!(candidates[0].steps_ago, 2);
    assert_eq!(candidates[0].chars, 3);
    assert_eq!(candidates[0].tokens, 1);
    assert_eq!(candidates[0].horizon, 2.0);
}

#[test]
fn the_withheld_set_is_a_transcript_order_prefix_and_idempotent() {
    let entries = thinking_entries();
    let candidates = plan_withheld_thoughts(&entries, &trimmer_default_settings(), None);

    // The prefix property: entry 1 leaves and BOTH thinking entries after it are kept — an
    // interior hole is impossible at this horizon (rank falls strictly toward the end).
    assert_eq!(candidates.len(), 1);

    // Idempotence: the entry the first pass flagged drops out of the second pass's list.
    let mut second = entries.clone();
    second[1].message = HarnessMessage::Assistant {
        content: "one".to_owned(),
        tool_calls: Vec::new(),
        reasoning: Some("one".to_owned()),
        included: None,
        reasoning_included: Some(false),
        message_id: None,
    };

    assert!(plan_withheld_thoughts(&second, &trimmer_default_settings(), None).is_empty());

    // An entry the model never sees needs no flag, and an entry this SAME pass is withholding
    // whole leaves with its thinking (the honesty rule, checked before the horizon).
    let mut withheld_entry = entries.clone();
    withheld_entry[1].included = false;
    assert!(plan_withheld_thoughts(&withheld_entry, &trimmer_default_settings(), None).is_empty());

    // At `thoughtTurns: 0` both older steps are eligible; a taken set removes entry 1 and the
    // rest of the window still runs.
    let zero = settings_with(|settings| settings.thought_turns = 0.0);
    let taken: HashSet<usize> = [1].into_iter().collect();
    let deferred = plan_withheld_thoughts(&entries, &zero, Some(&taken));

    assert_eq!(
        deferred
            .iter()
            .map(|candidate| candidate.entry_index)
            .collect::<Vec<_>>(),
        vec![3]
    );
}

#[test]
fn the_character_floor_gates_thinking_only_and_the_token_floor_never_does() {
    let entries = thinking_entries();

    // `minThoughtChars` above the total: the thinking side writes NOTHING (not a partial set).
    let floored = settings_with(|settings| settings.min_thought_chars = 100.0);
    assert!(plan_withheld_thoughts(&entries, &floored, None).is_empty());

    // At or below the total: the same selection.
    let at_floor = settings_with(|settings| settings.min_thought_chars = 3.0);
    assert_eq!(plan_withheld_thoughts(&entries, &at_floor, None).len(), 1);

    // `minTokens` is scoped to TOOL writes: an unreachable token floor cannot suppress a
    // thinking pass at any value.
    let token_floored = settings_with(|settings| settings.min_tokens = 1_000_000.0);
    assert_eq!(
        plan_withheld_thoughts(&entries, &token_floored, None).len(),
        1
    );
}

// ---------------------------------------------------------------------------
// AXIS 5: duplicates — the userView contract
// ---------------------------------------------------------------------------

/// The canvas craft: a `userDraw` whose stable-argument twin `userView` re-runs the SAME work
/// later and answers it healthily, plus one more tool turn so the horizon has a domain.
fn canvas_entries() -> Vec<PruneEntry> {
    vec![
        entry(0, user("go")),
        entry(
            1,
            assistant(
                "draw",
                vec![call("c1", "userDraw", r#"{"points":[1,2]}"#)],
                None,
            ),
        ),
        entry(2, tool("c1", "userDraw", "drawn", None)),
        entry(
            3,
            assistant(
                "view",
                vec![call("c2", "userDraw", r#"{"points":[1,2]}"#)],
                None,
            ),
        ),
        entry(4, tool("c2", "userDraw", "viewed", None)),
        entry(
            5,
            assistant("again", vec![call("c3", "userDraw", "{}")], None),
        ),
        entry(6, tool("c3", "userDraw", "again", None)),
        entry(7, user("more")),
    ]
}

#[test]
fn duplicate_stable_argument_views_survive_at_the_defaults() {
    // THE USERVIEW CONTRACT: `dropDuplicateCalls` ships OFF, so a repeatable stable-argument
    // surface keeps its older duplicate views by default.
    assert!(plan_trimmed_units(&canvas_entries(), &trimmer_default_settings()).is_empty());
}

#[test]
fn the_duplicate_rule_is_fingerprint_only_whatever_supersede_match_says() {
    // ON, with the default `name` matcher: the exact re-run is still fingerprint-matched, and
    // the EARLIEST unit that re-ran the work is the resolver.
    let on = settings_with(|settings| {
        settings.drop_duplicate_calls = true;
        settings.superseded_turns = 0.0;
        settings.invalid_tool_turns = 0.0;
        settings.duplicate_turns = 0.0;
    });
    let candidates = plan_trimmed_units(&canvas_entries(), &on);

    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].leader_index, 1);
    assert_eq!(candidates[0].members, vec![1, 2]);
    // `answered` is the class F2's duplicate-successful-call lives in; the superseded switches
    // never admit it (their rule is `candidate`-only), so the duplicate rule names the line.
    assert_eq!(
        candidates[0].admitted_by,
        vec![TrimmerToolRule::DropDuplicateCalls]
    );
    assert_eq!(candidates[0].fired_by, TrimmerToolRule::DropDuplicateCalls);
    assert_eq!(candidates[0].resolver_index, 3);
    assert_eq!(
        candidates[0].invalid_outcomes[0].as_str(),
        "completed",
        "a healthy unit's stored outcome says so, and the line must NAME its switch"
    );

    // A name-only match does NOT widen it: a different-arguments re-run is different work.
    let mut different = canvas_entries();
    different[3].message = assistant(
        "view",
        vec![call("c2", "userDraw", r#"{"points":[9,9]}"#)],
        None,
    );
    assert!(plan_trimmed_units(&different, &on).is_empty());
}

#[test]
fn the_duplicate_horizon_and_the_eligible_classes_hold() {
    let on = |duplicate_turns: f64| {
        settings_with(|settings| {
            settings.drop_duplicate_calls = true;
            settings.superseded_turns = 0.0;
            settings.invalid_tool_turns = 0.0;
            settings.duplicate_turns = duplicate_turns;
        })
    };

    // The craft has three tool turns; the duplicate is at ago 2, so horizon 2 admits it and
    // horizon 3 protects it (N protects the N newest tool turns).
    assert_eq!(plan_trimmed_units(&canvas_entries(), &on(2.0)).len(), 1);
    assert!(plan_trimmed_units(&canvas_entries(), &on(3.0)).is_empty());
}

// ---------------------------------------------------------------------------
// The economy gates (tail horizon, cap, floor) — PER AXIS
// ---------------------------------------------------------------------------

#[test]
fn max_units_zero_is_unbounded_and_a_cap_takes_the_oldest_first() {
    // TWO superseded units: the failed one at index 1 and a second failed-and-answered pair.
    let entries = vec![
        entry(0, user("go")),
        entry(1, assistant("a", vec![call("c1", "read", "{}")], None)),
        entry(
            2,
            tool("c1", "read", "boom", Some(HarnessToolOutcome::Failed)),
        ),
        entry(3, assistant("b", vec![call("c2", "read", "{}")], None)),
        entry(4, tool("c2", "read", "fine", None)),
        entry(5, assistant("c", vec![call("c3", "read", "{}")], None)),
        entry(
            6,
            tool("c3", "read", "boom", Some(HarnessToolOutcome::Failed)),
        ),
        entry(7, assistant("d", vec![call("c4", "read", "{}")], None)),
        entry(8, tool("c4", "read", "fine", None)),
        entry(9, assistant("e", vec![call("c5", "read", "{}")], None)),
        entry(10, tool("c5", "read", "ok", None)),
        entry(11, user("more")),
    ];

    // 0 is the DOCUMENTED unbounded default — the OPPOSITE reading to compaction's.
    let unbounded = plan_trimmed_units(&entries, &trimmer_default_settings());
    assert_eq!(unbounded.len(), 2);

    // A cap of 1 takes the OLDEST eligible unit and leaves the newest for a later turn.
    let capped = settings_with(|settings| settings.max_units = 1.0);
    let selected = plan_trimmed_units(&entries, &capped);

    assert_eq!(selected.len(), 1);
    assert_eq!(selected[0].leader_index, 1);
}

#[test]
fn safety_units_protects_the_tail_and_counts_whole_units() {
    let entries = superseded_entries();

    // Four units (0..3); `safetyUnits: 3` protects the last three, and the failed unit sits in
    // unit 0 — the one position outside the horizon.
    let protected = settings_with(|settings| settings.safety_units = 1.0);
    assert_eq!(plan_trimmed_units(&entries, &protected).len(), 1);

    // `safetyUnits` equal to the whole unit count protects everything.
    let all = settings_with(|settings| settings.safety_units = 4.0);
    assert!(plan_trimmed_units(&entries, &all).is_empty());
}

#[test]
fn the_token_floor_rejects_a_whole_pass_per_axis_and_touches_nothing_else() {
    // One big superseded unit (the floor's measurement) and one old small request (the truncate
    // axis's own measurement): the floor runs PER AXIS, so each has to earn its own keep.
    let entries = vec![
        entry(0, user("go")),
        entry(1, assistant("a", vec![call("c1", "read", "{}")], None)),
        entry(
            2,
            tool(
                "c1",
                "read",
                &"x".repeat(2_000),
                Some(HarnessToolOutcome::Failed),
            ),
        ),
        entry(3, assistant("b", vec![call("c2", "read", "{}")], None)),
        entry(4, tool("c2", "read", "fine", None)),
        entry(5, assistant("c", vec![call("c3", "read", "{}")], None)),
        entry(6, tool("c3", "read", "ok", None)),
        entry(7, user("more")),
    ];

    // A floor the big unit clears: the whole-unit axis writes, and the truncate axis runs its OWN
    // floor over its own selection - units 3 and 5 are truncate candidates on their own merits
    // (the trim took unit 1, not them), and their request texts are a few characters each, so the
    // 100-token floor rejects them PER AXIS while the unit axis proceeds.
    let modest = settings_with(|settings| {
        settings.min_tokens = 100.0;
        settings.truncate_tool_requests = true;
        settings.truncate_turns = 0.0;
    });
    let pass = plan_trimmer_pass(&entries, &modest);

    assert_eq!(pass.candidates.len(), 1);
    assert_eq!(pass.truncated.len(), 0);

    // An unreachable floor rejects the WHOLE tool pass — no partial batch.
    let unreachable = settings_with(|settings| settings.min_tokens = 1_000_000.0);
    assert!(plan_trimmed_units(&entries, &unreachable).is_empty());
}

// ---------------------------------------------------------------------------
// The pass precedence
// ---------------------------------------------------------------------------

#[test]
fn the_pass_runs_trim_then_truncate_then_thinking_and_reports_the_order() {
    // Four tool turns and thinking on three of them: unit 1 (ago 3) is the only trim candidate
    // (the only failed one), and the thinking axis must skip entry 1 because the trim takes it.
    let entries = vec![
        entry(0, user("go")),
        entry(
            1,
            assistant("a", vec![call("c1", "read", "{}")], Some("one")),
        ),
        entry(
            2,
            tool("c1", "read", "boom", Some(HarnessToolOutcome::Failed)),
        ),
        entry(
            3,
            assistant("b", vec![call("c2", "read", "{}")], Some("two")),
        ),
        entry(4, tool("c2", "read", "fine", None)),
        entry(
            5,
            assistant("c", vec![call("c3", "read", "{}")], Some("three")),
        ),
        entry(6, tool("c3", "read", "ok", None)),
        entry(
            7,
            assistant("d", vec![call("c4", "read", "{}")], Some("four")),
        ),
        entry(8, tool("c4", "read", "ok", None)),
        entry(9, user("more")),
    ];

    let pass = plan_trimmer_pass(&entries, &trimmer_default_settings());

    // Step 1 took unit 1 (members [1,2]); step 3's thinking skips entry 1 and selects entry 3
    // (ago 2, the horizon's boundary); entries 5 (ago 1) and 7 (ago 0, the floor) stay.
    assert_eq!(pass.candidates.len(), 1);
    assert_eq!(pass.candidates[0].members, vec![1, 2]);
    assert!(pass.truncated.is_empty());
    assert_eq!(
        pass.thoughts
            .iter()
            .map(|candidate| (candidate.entry_index, candidate.steps_ago))
            .collect::<Vec<_>>(),
        vec![(3, 2)]
    );

    // The precedence string is the one the report carries.
    assert_eq!(
        typecrate_harness::core_trimming::PASS_PRECEDENCE,
        "whole-unit trim > truncate request > withhold thinking"
    );
}

#[test]
fn the_thinking_axis_skips_entries_the_truncate_axis_took() {
    // The tool axes off, truncate on with no horizon: both tool units' requests leave, and the
    // thinking on their leaders is NOT flagged (an entry that leaves the request leaves with
    // its thinking). Entry 1 is a PLAIN assistant step - never truncated - and is the one that
    // survives; at `thoughtTurns: 0` the only other eligible step is entry 3, whose leader the
    // truncate axis took.
    let entries = vec![
        entry(0, user("go")),
        entry(1, assistant("plain", Vec::new(), Some("one"))),
        entry(2, user("mid")),
        entry(
            3,
            assistant("a", vec![call("c1", "read", "{}")], Some("two")),
        ),
        entry(4, tool("c1", "read", "fine", None)),
        entry(
            5,
            assistant("b", vec![call("c2", "read", "{}")], Some("three")),
        ),
        entry(6, tool("c2", "read", "ok", None)),
        entry(7, user("more")),
    ];
    let settings = settings_with(|settings| {
        settings.drop_superseded_tool_calls = false;
        settings.trim_invalid_tools = false;
        settings.drop_duplicate_calls = false;
        settings.truncate_tool_requests = true;
        settings.truncate_turns = 0.0;
        settings.thought_turns = 0.0;
    });

    let pass = plan_trimmer_pass(&entries, &settings);

    assert_eq!(
        pass.truncated
            .iter()
            .map(|candidate| candidate.leader_index)
            .collect::<Vec<_>>(),
        vec![3, 5]
    );
    assert_eq!(
        pass.thoughts
            .iter()
            .map(|candidate| candidate.entry_index)
            .collect::<Vec<_>>(),
        vec![1],
        "entry 3's leader left with its request, so its thinking was never flagged"
    );
}

// ---------------------------------------------------------------------------
// The machine side: the store-backed round over a real conversation
// ---------------------------------------------------------------------------

fn settings() -> HarnessRuntimeSettings {
    HarnessRuntimeSettings {
        base_url: "http://localhost:8800/providers/private/v1".to_owned(),
        api_key: String::new(),
        model: "merge/ds4-flash".to_owned(),
    }
}

static COUNTER: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

struct Fixture {
    directory: PathBuf,
    store: Arc<Store>,
}

impl Fixture {
    fn new(name: &str) -> Self {
        let sequence = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let directory = package_root::repo_root()
            .join("Temp")
            .join("typecrate-harness")
            .join("context-trimmer")
            .join(format!("{}-{sequence}-{name}", std::process::id()));

        let _ = std::fs::remove_dir_all(&directory);
        std::fs::create_dir_all(&directory).expect("a fixture directory is creatable");

        let executor = Arc::new(PromptEchoExecutor);
        let store = Arc::new(Store::open(
            StoreConfig::at(&directory),
            settings(),
            Arc::new(AgentCatalogue::builtin()),
            Arc::new(QuietRuntime),
            Arc::clone(&executor) as Arc<dyn TurnExecutor>,
            TurnProjectorFactory::new(),
            Arc::new(HarnessRegistry::shipped(&settings(), Vec::new())),
            Arc::new(EventHub::new()),
            Some(Arc::new(StoreTaskHost::new())),
        ));

        Self { directory, store }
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

    fn put(&self, id: &str, thread: &str, messages: Vec<HarnessMessage>) {
        let document = serde_json::to_value(&messages).expect("a transcript serializes");
        let mut inner = self.store.lock();

        let (_receipt, mut outcome) = self
            .store
            .put_transcript(
                &mut inner,
                id,
                thread,
                &typecrate_harness::contract::UpdateThreadTranscriptRequest {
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
        self.store
            .thread_messages(id, thread)
            .expect("the conversation exists")
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

struct QuietRuntime;

impl ToolRuntime for QuietRuntime {
    fn declarations(&self, _policy: &ToolPolicy) -> Vec<ToolDecl> {
        vec![]
    }

    fn summaries(&self) -> Vec<ToolSummary> {
        vec![]
    }

    fn catalogue_summaries(&self) -> Vec<ToolSummary> {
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

struct PromptEchoExecutor;

impl TurnExecutor for PromptEchoExecutor {
    fn run(&self, input: TurnInput) -> BoxFuture<'static, TurnOutcome> {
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

            TurnOutcome {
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

#[derive(Default)]
struct Probe {
    events: Mutex<Vec<DiagnosticEvent>>,
}

impl Probe {
    fn messages(&self) -> Vec<String> {
        self.events
            .lock()
            .expect("the probe is uncontended")
            .iter()
            .map(|event| event.message.clone())
            .collect()
    }

    fn count(&self, needle: &str) -> usize {
        self.messages()
            .iter()
            .filter(|message| message.contains(needle))
            .count()
    }

    fn data_of(&self, needle: &str) -> Option<Map<String, Value>> {
        self.events
            .lock()
            .expect("the probe is uncontended")
            .iter()
            .rev()
            .find(|event| event.message.contains(needle))
            .and_then(|event| event.data.clone())
    }
}

impl DiagnosticReporter for Probe {
    fn report(&self, event: DiagnosticEvent) {
        self.events
            .lock()
            .expect("the probe is uncontended")
            .push(event);
    }
}

struct Installed {
    bus: Arc<HookBus>,
}

fn install(store: &Arc<Store>, runtime: Arc<dyn PluginRuntime>, probe: &Arc<Probe>) -> Installed {
    let bus = Arc::new(HookBus::new());
    let plugin = ContextTrimmerPlugin::new();
    let builtins: [&dyn Plugin; 1] = [&plugin];
    let none: [&dyn Plugin; 0] = [];

    PluginHost::run(
        &builtins,
        &none,
        &bus,
        store.plugin_settings_handle(),
        Arc::clone(probe) as Arc<dyn DiagnosticReporter>,
        runtime,
    )
    .expect("the shipped trimmer policy installs");

    Installed { bus }
}

fn patch(store: &Arc<Store>, entries: &[(&str, Value)]) {
    let map: Map<String, Value> = entries
        .iter()
        .map(|(key, value)| ((*key).to_owned(), value.clone()))
        .collect();

    store
        .update_plugin_settings(PLUGIN_NAME, &map)
        .expect("the patch is a declared, in-bounds value");
}

/// One production `turn.before` round over a crafted conversation: the store-backed controls and
/// the payload the pump would have sent.
#[allow(clippy::too_many_arguments)]
async fn round(
    bus: &HookBus,
    store: &Arc<Store>,
    session: &str,
    thread: &str,
    agent: &str,
    iteration: u64,
    branch: Option<&str>,
    transcript: &[HarnessMessage],
) -> Contribution {
    let prompt = HarnessMessage::User {
        content: "continue".to_owned(),
        attachments: Vec::new(),
        included: None,
        message_id: None,
    };

    let mut projected = transcript.to_vec();
    projected.push(prompt.clone());

    let controls = Arc::new(StoreTurnControls::new(
        Arc::clone(store),
        session,
        thread,
        "Answer briefly.".to_owned(),
        prompt,
        transcript.to_vec(),
    )) as Arc<dyn TurnControls>;

    let payload = Payload::TurnBefore(TurnBeforePayload {
        turn_id: "turn-1".to_owned(),
        thread_id: thread.to_owned(),
        agent: agent.to_owned(),
        iteration,
        actor_key: format!("thread:{thread}"),
        branch_id: branch.map(str::to_owned),
        thread_status: None,
        estimated_tokens: 0.0,
    });

    bus.emit_with(LifecycleEvent::TurnBefore, payload, controls)
        .await
}

/// The flags of one stored transcript, in order.
fn flags_of(messages: &[HarnessMessage]) -> Vec<Option<bool>> {
    messages
        .iter()
        .map(|message| match message {
            HarnessMessage::User { included, .. }
            | HarnessMessage::Assistant { included, .. }
            | HarnessMessage::Tool { included, .. }
            | HarnessMessage::System { included, .. } => *included,
        })
        .collect()
}

/// The `reasoningIncluded` flags of one stored transcript, in order.
fn reasoning_flags_of(messages: &[HarnessMessage]) -> Vec<Option<bool>> {
    messages
        .iter()
        .map(|message| match message {
            HarnessMessage::Assistant {
                reasoning_included, ..
            } => *reasoning_included,
            _ => None,
        })
        .collect()
}

// ---------------------------------------------------------------------------
// The scripted provider (the wire-omission pin's transport)
// ---------------------------------------------------------------------------

struct Provider {
    answers: Mutex<VecDeque<String>>,
    seen: Mutex<Vec<Value>>,
}

async fn handle(State(state): State<Arc<Provider>>, request: axum::Json<Value>) -> Response {
    state
        .seen
        .lock()
        .expect("the request lock is uncontended")
        .push(request.0);

    let body = {
        let mut queue = state
            .answers
            .lock()
            .expect("the answer lock is uncontended");

        if queue.len() > 1 {
            queue.pop_front().expect("a non-empty queue")
        } else {
            queue.front().cloned().unwrap_or_default()
        }
    };

    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "text/event-stream")
        .body(axum::body::Body::from(body))
        .expect("a response made from a script")
}

async fn provider(answers: Vec<String>) -> (String, Arc<Provider>) {
    let state = Arc::new(Provider {
        answers: Mutex::new(VecDeque::from(answers)),
        seen: Mutex::new(Vec::new()),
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

    (format!("http://{address}"), state)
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

/// Runs one bare turn against the scripted provider with the given seed transcript.
async fn wire_run(
    transcript: Vec<HarnessMessage>,
    answers: Vec<String>,
) -> (TurnOutcome, Vec<Value>) {
    let (base, state) = provider(answers).await;

    let input = TurnInput {
        run_options: None,
        remote_callback: None,
        session_id: "session-1".to_owned(),
        turn_id: "turn-1".to_owned(),
        index: 0,
        prompt: "go".to_owned(),
        append_prompt: true,
        thread_id: String::new(),
        agent: Default::default(),
        agent_runs: None,
        agent_ledger: None,
        system_instruction: "Answer briefly.".to_owned(),
        transcript,
        tools: vec![],
        provider: ProviderConfig {
            base_url: base,
            api_key: Some("secret-key".to_owned()),
            model: "model-of-the-hour".to_owned(),
            headers: Default::default(),
            sampling: None,
        },
        attachments: vec![],
        signal: CancellationToken::new(),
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
    };

    let outcome = turn::AgentExecutor::new().run(input).await;
    let seen = state.seen.lock().expect("the lock").clone();

    (outcome, seen)
}

// ---------------------------------------------------------------------------
// The machine pins
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_superseded_unit_is_withheld_whole_the_next_request_omits_it_and_a_second_pass_says_nothing()
 {
    let fixture = Fixture::new("superseded");
    let session = fixture.session().await;
    let thread = fixture.thread(&session).await;
    let transcript: Vec<HarnessMessage> = superseded_entries()
        .iter()
        .map(|entry| entry.message.clone())
        .collect();

    fixture.put(&session, &thread, transcript.clone());

    let probe = Arc::new(Probe::default());
    let runtime: Arc<dyn PluginRuntime> = Arc::new(StorePluginRuntime::new(
        Arc::clone(&fixture.store),
        &session,
    ));
    let installed = install(&fixture.store, Arc::clone(&runtime), &probe);

    let outcome = round(
        &installed.bus,
        &fixture.store,
        &session,
        &thread,
        "instruct",
        1,
        None,
        &transcript,
    )
    .await;

    assert_eq!(outcome, Contribution::nothing());

    // THE WRITE SET: leader AND result of the failed unit, nothing else.
    let after = fixture.transcript(&session, &thread);
    assert_eq!(
        flags_of(&after),
        vec![None, Some(false), Some(false), None, None, None, None, None]
    );

    // THE REPORT: one line, byte-exact at the defaults (the shipped shape - no switch named).
    assert_eq!(
        probe.messages(),
        vec![
            "context-trimmer withheld 1 superseded tool unit(s): #1 [failed] read answered by index:3"
                .to_owned()
        ]
    );

    let data = probe
        .data_of("withheld 1 superseded tool unit(s)")
        .expect("the report");
    assert_eq!(
        data["units"],
        json!([
            {
                "index": 1,
                "members": [1, 2],
                "requestAlreadyWithheld": false,
                "outcomes": ["failed"],
                "invalidOutcomes": ["failed"],
                "names": ["read"],
                "supersededBy": "index:3",
                "firedBy": "dropSupersededToolCalls",
                "admittedBy": ["dropSupersededToolCalls", "trimInvalidTools"]
            }
        ])
    );
    assert_eq!(
        data["policy"]["fired"],
        json!(["dropSupersededToolCalls", "trimInvalidTools"])
    );
    assert_eq!(
        data["policy"]["precedence"],
        json!("whole-unit trim > truncate request > withhold thinking")
    );

    // THE NEXT REQUEST: the wire is the transcript minus the pruned unit, plus the prompt (the
    // W12a projection proves the flag reaches the request end to end).
    let (_outcome, seen) = wire_run(after.clone(), vec![answered("ok")]).await;
    let messages = seen[0]["messages"]
        .as_array()
        .cloned()
        .expect("a messages array");
    let contents: Vec<String> = messages
        .iter()
        .filter_map(|message| message["content"].as_str().map(str::to_owned))
        .collect();

    assert_eq!(
        contents,
        vec![
            "Answer briefly.",
            "go",
            "retrying",
            "fine",
            "again",
            "ok",
            "more",
            "go"
        ],
        "the failed request and its result left; the transcript read keeps them"
    );

    // A SECOND PASS over the unchanged transcript writes NOTHING: no flag moves, no new report.
    let second = round(
        &installed.bus,
        &fixture.store,
        &session,
        &thread,
        "instruct",
        2,
        None,
        &after,
    )
    .await;

    assert_eq!(second, Contribution::nothing());
    assert_eq!(probe.count("withheld 1 superseded tool unit(s)"), 1);
    assert_eq!(
        flags_of(&fixture.transcript(&session, &thread)),
        flags_of(&after)
    );
}

#[tokio::test]
async fn the_thought_axis_flags_older_steps_only_and_the_newest_step_never() {
    let fixture = Fixture::new("thoughts");
    let session = fixture.session().await;
    let thread = fixture.thread(&session).await;
    let transcript: Vec<HarnessMessage> = thinking_entries()
        .iter()
        .map(|entry| entry.message.clone())
        .collect();

    fixture.put(&session, &thread, transcript.clone());

    // `thoughtTurns: 0` and `1` are the SAME window: the rank-0 floor exempts the newest step.
    patch(&fixture.store, &[("thoughtTurns", json!(0))]);

    let probe = Arc::new(Probe::default());
    let runtime: Arc<dyn PluginRuntime> = Arc::new(StorePluginRuntime::new(
        Arc::clone(&fixture.store),
        &session,
    ));
    let installed = install(&fixture.store, Arc::clone(&runtime), &probe);

    round(
        &installed.bus,
        &fixture.store,
        &session,
        &thread,
        "instruct",
        1,
        None,
        &transcript,
    )
    .await;

    let after = fixture.transcript(&session, &thread);

    assert_eq!(
        reasoning_flags_of(&after),
        vec![None, Some(false), None, Some(false), None, None],
        "entries 1 and 3 are flagged; the newest step (4) always travels"
    );
    // The entry keeps travelling: content and tool calls intact, only the flag moved.
    assert_eq!(flags_of(&after), vec![None; 6]);

    assert_eq!(
        probe.messages(),
        vec![
            "context-trimmer withheld 2 thinking entry(s): #1 closed 2 steps old 3 chars ~1 tokens via trimThoughts=0; #3 closed 1 steps old 3 chars ~1 tokens via trimThoughts=0"
                .to_owned()
        ]
    );
}

#[tokio::test]
async fn a_branch_round_an_internal_agent_and_a_disabled_plugin_are_all_refused() {
    let fixture = Fixture::new("guards");
    let session = fixture.session().await;
    let thread = fixture.thread(&session).await;
    let transcript: Vec<HarnessMessage> = superseded_entries()
        .iter()
        .map(|entry| entry.message.clone())
        .collect();

    fixture.put(&session, &thread, transcript.clone());

    let probe = Arc::new(Probe::default());
    let runtime: Arc<dyn PluginRuntime> = Arc::new(StorePluginRuntime::new(
        Arc::clone(&fixture.store),
        &session,
    ));
    let installed = install(&fixture.store, Arc::clone(&runtime), &probe);

    // A branch round reads NO setting at all: refused before the `enabled` read.
    round(
        &installed.bus,
        &fixture.store,
        &session,
        &thread,
        "instruct",
        1,
        Some("branch-1"),
        &transcript,
    )
    .await;

    // An internal agent's transcript is never trimmed.
    round(
        &installed.bus,
        &fixture.store,
        &session,
        &thread,
        "summarizer",
        1,
        None,
        &transcript,
    )
    .await;

    assert!(probe.messages().is_empty());
    assert_eq!(
        flags_of(&fixture.transcript(&session, &thread)),
        vec![None; 8]
    );

    // The reserved switch stops the pass from the next turn on.
    patch(&fixture.store, &[("enabled", json!(false))]);

    round(
        &installed.bus,
        &fixture.store,
        &session,
        &thread,
        "instruct",
        1,
        None,
        &transcript,
    )
    .await;

    assert!(probe.messages().is_empty());
    assert_eq!(
        flags_of(&fixture.transcript(&session, &thread)),
        vec![None; 8]
    );
}

#[tokio::test]
async fn the_duplicate_rule_is_off_by_default_so_a_stable_user_view_survives() {
    let fixture = Fixture::new("user-view");
    let session = fixture.session().await;
    let thread = fixture.thread(&session).await;
    let transcript: Vec<HarnessMessage> = canvas_entries()
        .iter()
        .map(|entry| entry.message.clone())
        .collect();

    fixture.put(&session, &thread, transcript.clone());

    let probe = Arc::new(Probe::default());
    let runtime: Arc<dyn PluginRuntime> = Arc::new(StorePluginRuntime::new(
        Arc::clone(&fixture.store),
        &session,
    ));
    let installed = install(&fixture.store, Arc::clone(&runtime), &probe);

    // DEFAULTS: the stable-argument duplicate views SURVIVE (the row ships off).
    round(
        &installed.bus,
        &fixture.store,
        &session,
        &thread,
        "instruct",
        1,
        None,
        &transcript,
    )
    .await;

    assert!(probe.messages().is_empty());
    assert_eq!(
        flags_of(&fixture.transcript(&session, &thread)),
        vec![None; 8]
    );

    // Turned ON with no horizon: the earlier unit leaves, fingerprint-matched, and the line
    // names its switch (a completed answer the model read is a shape the shipped rule never
    // produced).
    patch(
        &fixture.store,
        &[
            ("dropDuplicateCalls", json!(true)),
            ("duplicateTurns", json!(0)),
            ("supersededTurns", json!(0)),
            ("invalidToolTurns", json!(0)),
        ],
    );

    round(
        &installed.bus,
        &fixture.store,
        &session,
        &thread,
        "instruct",
        1,
        None,
        &transcript,
    )
    .await;

    let after = fixture.transcript(&session, &thread);

    assert_eq!(
        flags_of(&after),
        vec![None, Some(false), Some(false), None, None, None, None, None]
    );
    assert_eq!(
        probe.messages(),
        vec![
            "context-trimmer withheld 1 superseded tool unit(s): #1 [completed] userDraw answered by index:3 via dropDuplicateCalls"
                .to_owned()
        ]
    );
}

#[tokio::test]
async fn the_closed_sets_report_the_values_they_fell_back_to() {
    let fixture = Fixture::new("fallbacks");
    let session = fixture.session().await;
    let thread = fixture.thread(&session).await;
    let transcript: Vec<HarnessMessage> = superseded_entries()
        .iter()
        .map(|entry| entry.message.clone())
        .collect();

    fixture.put(&session, &thread, transcript.clone());

    patch(
        &fixture.store,
        &[
            ("invalidOutcomes", json!("failed, bogus")),
            ("supersedeMatch", json!("sometimes")),
        ],
    );

    let probe = Arc::new(Probe::default());
    let runtime: Arc<dyn PluginRuntime> = Arc::new(StorePluginRuntime::new(
        Arc::clone(&fixture.store),
        &session,
    ));
    let installed = install(&fixture.store, Arc::clone(&runtime), &probe);

    round(
        &installed.bus,
        &fixture.store,
        &session,
        &thread,
        "instruct",
        1,
        None,
        &transcript,
    )
    .await;

    // The axis section is byte-identical to the default pass; the FALLBACK clauses ride after it.
    assert_eq!(
        probe.messages(),
        vec![
            "context-trimmer withheld 1 superseded tool unit(s): #1 [failed] read answered by index:3 | invalidOutcomes \"failed, bogus\" has unknown names; used failed | supersedeMatch \"sometimes\" is not a matcher; used \"name\""
                .to_owned()
        ]
    );

    let data = probe
        .data_of("withheld 1 superseded tool unit(s)")
        .expect("the report");

    assert_eq!(data["policy"]["invalidOutcomes"], json!("failed"));
    assert_eq!(data["policy"]["invalidOutcomesFallback"], json!(true));
    assert_eq!(data["policy"]["supersedeMatch"], json!("name"));
    assert_eq!(data["policy"]["supersedeMatchFallback"], json!(true));
}

#[tokio::test]
async fn the_economy_knobs_are_read_from_the_settings_and_the_cap_takes_the_oldest_first() {
    let fixture = Fixture::new("economy");
    let session = fixture.session().await;
    let thread = fixture.thread(&session).await;
    // Two superseded units: failed reads answered by later successes.
    let transcript = vec![
        user("go"),
        assistant("a", vec![call("c1", "read", "{}")], None),
        tool("c1", "read", "boom", Some(HarnessToolOutcome::Failed)),
        assistant("b", vec![call("c2", "read", "{}")], None),
        tool("c2", "read", "fine", None),
        assistant("c", vec![call("c3", "read", "{}")], None),
        tool("c3", "read", "boom", Some(HarnessToolOutcome::Failed)),
        assistant("d", vec![call("c4", "read", "{}")], None),
        tool("c4", "read", "fine", None),
        assistant("e", vec![call("c5", "read", "{}")], None),
        tool("c5", "read", "ok", None),
        user("more"),
    ];

    fixture.put(&session, &thread, transcript.clone());

    patch(&fixture.store, &[("maxUnits", json!(1))]);

    let probe = Arc::new(Probe::default());
    let runtime: Arc<dyn PluginRuntime> = Arc::new(StorePluginRuntime::new(
        Arc::clone(&fixture.store),
        &session,
    ));
    let installed = install(&fixture.store, Arc::clone(&runtime), &probe);

    round(
        &installed.bus,
        &fixture.store,
        &session,
        &thread,
        "instruct",
        1,
        None,
        &transcript,
    )
    .await;

    // The cap took the OLDEST eligible unit (leader 1) and left the newest (leader 5) for a
    // later turn - `0` would have been unbounded (the pure pins prove that half).
    let after = fixture.transcript(&session, &thread);

    assert_eq!(
        flags_of(&after),
        vec![
            None,
            Some(false),
            Some(false),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None
        ]
    );
    assert_eq!(probe.count("withheld 1 superseded tool unit(s)"), 1);
}

#[tokio::test]
async fn the_truncate_axis_drops_the_request_and_keeps_the_results_through_the_writer() {
    let fixture = Fixture::new("truncate");
    let session = fixture.session().await;
    let thread = fixture.thread(&session).await;
    let transcript = vec![
        user("go"),
        assistant("a", vec![call("c1", "read", "{}")], None),
        tool("c1", "read", "fine", None),
        assistant("b", vec![call("c2", "read", "{}")], None),
        tool("c2", "read", "ok", None),
        user("more"),
    ];

    fixture.put(&session, &thread, transcript.clone());

    // The tool axes OFF so the truncate axis is the only writer; no horizon so both requests
    // are old enough.
    patch(
        &fixture.store,
        &[
            ("dropSupersededToolCalls", json!(false)),
            ("trimInvalidTools", json!(false)),
            ("truncateToolRequests", json!(true)),
            ("truncateTurns", json!(0)),
        ],
    );

    let probe = Arc::new(Probe::default());
    let runtime: Arc<dyn PluginRuntime> = Arc::new(StorePluginRuntime::new(
        Arc::clone(&fixture.store),
        &session,
    ));
    let installed = install(&fixture.store, Arc::clone(&runtime), &probe);

    round(
        &installed.bus,
        &fixture.store,
        &session,
        &thread,
        "instruct",
        1,
        None,
        &transcript,
    )
    .await;

    let after = fixture.transcript(&session, &thread);

    // ONE entry each: the requests. The results keep riding (the writer never touches them).
    assert_eq!(
        flags_of(&after),
        vec![None, Some(false), None, Some(false), None, None]
    );
    assert_eq!(
        probe.messages(),
        vec![
            "context-trimmer truncated 2 tool request(s): #1 read results kept #2; #3 read results kept #4"
                .to_owned()
        ]
    );

    let data = probe
        .data_of("truncated 2 tool request(s)")
        .expect("the report");

    assert_eq!(
        data["truncated"],
        json!([
            { "index": 1, "names": ["read"], "results": [2], "firedBy": "truncateToolRequests" },
            { "index": 3, "names": ["read"], "results": [4], "firedBy": "truncateToolRequests" }
        ])
    );
    assert_eq!(data["policy"]["fired"], json!(["truncateToolRequests"]));
}

// ---------------------------------------------------------------------------
// The park / write / resume window, observed on a recording controls
// ---------------------------------------------------------------------------

/// A round-scoped controls over a fixed transcript that RECORDS every call, so the sequencing
/// pin can assert the exact order the writer ran in.
#[derive(Default)]
struct RecordingControls {
    entries: Mutex<Vec<ContextEntry>>,
    calls: Mutex<Vec<String>>,
}

impl RecordingControls {
    fn new(entries: Vec<ContextEntry>) -> Self {
        Self {
            entries: Mutex::new(entries),
            calls: Mutex::new(Vec::new()),
        }
    }

    fn calls(&self) -> Vec<String> {
        self.calls.lock().expect("the lock is uncontended").clone()
    }
}

fn seam_entry(index: usize, message: HarnessMessage) -> ContextEntry {
    ContextEntry {
        index,
        included: !message.is_withheld(),
        reasoning_included: !message.is_reasoning_withheld(),
        estimated_tokens: 0.0,
        message,
    }
}

impl TurnControls for RecordingControls {
    fn thread_id(&self) -> &str {
        "thread-rec"
    }

    fn entries(&self) -> Vec<ContextEntry> {
        self.calls
            .lock()
            .expect("the lock is uncontended")
            .push("entries".to_owned());

        self.entries
            .lock()
            .expect("the lock is uncontended")
            .clone()
    }

    fn current_messages(&self) -> Vec<HarnessMessage> {
        self.entries()
            .into_iter()
            .map(|entry| entry.message)
            .collect()
    }

    fn current_estimated_tokens(&self) -> f64 {
        0.0
    }

    fn set_included(&self, target: &EntryTarget, included: bool) -> Result<(), ControlError> {
        self.calls
            .lock()
            .expect("the lock is uncontended")
            .push(format!("set_included({}:{included})", target.label()));

        let index = match target {
            EntryTarget::Index(index) => *index,
            EntryTarget::MessageId(id) => self
                .entries()
                .iter()
                .position(|entry| entry.message_id() == Some(id.as_str()))
                .expect("the id is in the transcript"),
        };

        let mut entries = self.entries.lock().expect("the lock is uncontended");

        if let Some(entry) = entries.iter_mut().find(|entry| entry.index == index) {
            entry.included = included;
        }

        Ok(())
    }

    fn set_reasoning_included(
        &self,
        _target: &EntryTarget,
        _included: bool,
    ) -> Result<(), ControlError> {
        self.calls
            .lock()
            .expect("the lock is uncontended")
            .push("set_reasoning_included".to_owned());

        Ok(())
    }

    fn edit(&self, _target: &EntryTarget, _patch: &EditPatch) -> Result<(), ControlError> {
        Ok(())
    }

    fn set_transcript(&self, _messages: &[HarnessMessage]) -> Result<(), ControlError> {
        Ok(())
    }

    fn replace_history(&self, _messages: &[HarnessMessage]) -> Result<(), ControlError> {
        Ok(())
    }

    fn pause(&self, owner: &str) -> Result<(), ControlError> {
        self.calls
            .lock()
            .expect("the lock is uncontended")
            .push(format!("pause({owner})"));

        Ok(())
    }

    fn resume(&self, owner: &str) -> Result<(), ControlError> {
        self.calls
            .lock()
            .expect("the lock is uncontended")
            .push(format!("resume({owner})"));

        Ok(())
    }

    fn has_persistent_thread(&self) -> bool {
        true
    }
}

#[tokio::test]
async fn the_pass_parks_writes_every_member_and_resumes_in_one_window() {
    // The recording controls over the superseded craft: the park precedes the FIRST write, both
    // members are written inside the window, and the resume is the LAST call.
    let controls = Arc::new(RecordingControls::new(
        superseded_entries()
            .iter()
            .map(|entry| seam_entry(entry.index, entry.message.clone()))
            .collect(),
    ));

    let bus = Arc::new(HookBus::new());
    let plugin = ContextTrimmerPlugin::new();
    let builtins: [&dyn Plugin; 1] = [&plugin];
    let none: [&dyn Plugin; 0] = [];
    let probe: Arc<dyn DiagnosticReporter> = Arc::new(Probe::default());
    let runtime: Arc<dyn PluginRuntime> = Arc::new(typecrate_harness::plugin::context::NullRuntime);
    let store = Arc::new(Mutex::new(
        typecrate_harness::plugins::PluginSettingsStore::default(),
    ));

    PluginHost::run(&builtins, &none, &bus, store, probe, runtime)
        .expect("the trimmer installs over a bare host");

    let controls_for_round: Arc<dyn TurnControls> = Arc::clone(&controls) as Arc<dyn TurnControls>;
    let payload = Payload::TurnBefore(TurnBeforePayload {
        turn_id: "turn-1".to_owned(),
        thread_id: "thread-rec".to_owned(),
        agent: "instruct".to_owned(),
        iteration: 1,
        actor_key: "thread:thread-rec".to_owned(),
        branch_id: None,
        thread_status: None,
        estimated_tokens: 0.0,
    });

    bus.emit_with(LifecycleEvent::TurnBefore, payload, controls_for_round)
        .await;

    let calls = controls.calls();

    assert_eq!(
        calls,
        vec![
            "entries".to_owned(),
            "pause(context-trimmer)".to_owned(),
            "entries".to_owned(),
            "set_included(1:false)".to_owned(),
            "set_included(2:false)".to_owned(),
            "resume(context-trimmer)".to_owned(),
        ],
        "pause -> every member -> resume, in one window; the write set is per member"
    );
}
