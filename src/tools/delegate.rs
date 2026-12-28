//! The `delegate` door (W7/T15): one-level bounded delegation over the nested-run host.
//!
//! TypeScript origin: `engine/tools/runtime/delegate.tool.ts` (the entry — schema, the
//! no-targets literal, the allowlist projection) and `engine/harness.ts` `delegateFor`
//! (`:7062-7513`, the ordered semantics this module ports), `runAgent` (`:18689+`, the guards
//! the HOST owns), `agentDelegateMetadata` (`delegate.tool.ts:287-343`, the per-caller
//! declaration) and `releasedDelegateResultOf` (`harness.ts:6908-6960`, the release door).
//!
//! THE ORDER IS THE CONTRACT. `delegateFor` runs its gates in a fixed order and every refusal
//! sentence is part of the port: the branch-write refusal (W7b — a branch-origin call refuses
//! when family writes are off; `thread_fork::branch_write_refusal` reads the `BranchClaim`),
//! the RANK
//! rule (strictly-lower target only, refusals naming the caller's rank AND the legal targets,
//! the `delegate: false` opt-out refused at the site), the non-empty input, the
//! `requireClarification` gate (`missingBriefParts`, the counted-shape acceptance signal), the
//! page clamp, the scope notes, the call trace for the cancel door, the timeout armed ONLY when
//! finite, and the child run. A refusal BEFORE the child runs starts nothing.
//!
//! THE ENVELOPES. The completed envelope pages the answer per `maxChars` and carries the
//! identity keys (`invocationId`/`threadId`/`status`) ONLY when the ledger row is observable —
//! an identity the runtime did not observe is never invented (`types/index.ts:1876-1890`). The
//! unfinished envelope comes from the child's terminal record (error + `partialContent` +
//! `cancelledAtMessage` + `toolActivity`). The RELEASED envelope (`toolCancel` of a live
//! delegation) is built from the same facts plus `callCancelled: true`, and the delivery's
//! cancelled arm commits it through the trace this module installs.
//!
//! THE TRACE. `delegateCallTraces` (`harness.ts:6860-6887`) keyed `${scope}\u0000${callId}` —
//! the pair the child's ledger row stamps as. This port's table is keyed `(run_scope, call_id)`
//! in a process-wide map: the door installs it before the child runs, fills it when the child
//! settles, and the run purges its scope at terminalization. A trace whose sender drops
//! (the door answered an error) reads as "nothing honest to say" — the cancelled arm's generic
//! sentence.

use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};

use serde_json::{Value, json};
use tokio::sync::oneshot;

use crate::contract::{AgentRank, is_lower_rank};
use crate::ports::{DelegationOutcome, DelegationRequest, ToolExecCtx};
use crate::tools::catalogue;
use crate::tools::result::ToolFailure;

/// `delegate.tool.ts:44` `AGENT_DELEGATE_NAME` — the one spelling of the name, shared by the
/// side table, the launch round's refinement and the declaration projection.
pub const DELEGATE_TOOL_NAME: &str = "delegate";

/// The page ceiling (`AGENT_RESULT_PAGE_MAX_CHARS`, `core/agent-limits.ts`): the schema's
/// `maximum` and the clamp note's figure are the same constant.
const PAGE_CEILING: u64 = crate::store::session::AGENT_RESULT_PAGE_MAX_CHARS;

/// The default page (`maxChars` omitted): one whole ceiling-wide page.
const PAGE_DEFAULT: u64 = PAGE_CEILING;

// ---------------------------------------------------------------------------
// THE CALL TRACE (`DelegateCallTrace`, `harness.ts:6860-6887`)
// ---------------------------------------------------------------------------

/// One live `delegate` call's trace: the envelope the door computed when the child settled,
/// delivered to the cancelled arm through a oneshot. The trace lives exactly as long as the
/// call — the delivery takes it (removing it) and the run purges its scope at terminalization.
pub(crate) struct DelegateTrace {
    /// The envelope the door computed when the child settled (the cancelled arm awaits it).
    pub(crate) envelope: oneshot::Receiver<String>,
}

static DELEGATE_TRACES: LazyLock<Mutex<HashMap<(String, String), DelegateTrace>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn trace_lock() -> std::sync::MutexGuard<'static, HashMap<(String, String), DelegateTrace>> {
    DELEGATE_TRACES
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Installs one call's trace (`harness.ts:7279`). An empty scope or call id installs NOTHING —
/// only a call that HAS both can be addressed later (a manual call keeps the generic sentence).
fn install_trace(scope: &str, call_id: &str, envelope: oneshot::Receiver<String>) {
    if scope.is_empty() || call_id.is_empty() {
        return;
    }

    trace_lock().insert(
        (scope.to_owned(), call_id.to_owned()),
        DelegateTrace { envelope },
    );
}

/// Takes one call's trace, REMOVING it (the delivery's cancelled arm is the one reader).
#[must_use]
pub(crate) fn take_trace(scope: &str, call_id: &str) -> Option<DelegateTrace> {
    trace_lock().remove(&(scope.to_owned(), call_id.to_owned()))
}

/// Drops every trace of one finished run (the turn loop's terminalization).
pub fn purge_scope(scope: &str) {
    let mut traces = trace_lock();
    traces.retain(|(entry_scope, _), _| entry_scope != scope);
}

/// Drops ONE call's trace (the door's error path: this call never ran its child).
fn purge_call(scope: &str, call_id: &str) {
    trace_lock().remove(&(scope.to_owned(), call_id.to_owned()));
}

// ---------------------------------------------------------------------------
// THE BRIEF GATE (`missingBriefParts`, `harness.ts:5955-6022`)
// ---------------------------------------------------------------------------

/// The counted artifact nouns (`BRIEF_ARTIFACTS`) and the counted quantities (`BRIEF_COUNT`).
const BRIEF_ARTIFACTS: &str = "bullets?|points?|lines?|words?|characters?|chars?|paragraphs?|sentences?|items?|entries?|columns?|rows?|sections?|fields?|steps?|tables?|lists?|arrays?|objects?|examples?|files?|pages?|turns?";
const BRIEF_COUNT: &str =
    "one|two|three|four|five|six|seven|eight|nine|ten|eleven|twelve|twenty|hundred|thousand|\\d+";

/// A quantity the result has to hit, attached to the artifact it counts.
static BRIEF_COUNTED_SHAPE: LazyLock<regex::Regex> = LazyLock::new(|| {
    regex::RegexBuilder::new(&format!(
        r"\b(?:in|as|of|using|with|within|under|over|at\s+most|at\s+least|no\s+more\s+than|no\s+fewer\s+than|fewer\s+than|more\s+than|exactly|about|roughly|max(?:imum)?|min(?:imum)?)\s+(?:exactly\s+)?(?:{BRIEF_COUNT})\s+(?:{BRIEF_ARTIFACTS})\b"
    ))
    .case_insensitive(true)
    .build()
    .expect("the counted-shape regex compiles")
});

/// A named output format ("as a table", "as JSON"): done is a shape, not a count.
static BRIEF_NAMED_FORMAT: LazyLock<regex::Regex> = LazyLock::new(|| {
    regex::RegexBuilder::new(
        r"\b(?:as|in|into|using)\s+(?:a|an|the)?\s*(?:table|json|csv|yaml|xml|markdown|checklist|bulleted|numbered|plain[- ]?text|list|array|object|schema)\b",
    )
    .case_insensitive(true)
    .build()
    .expect("the named-format regex compiles")
});

/// A bare numeric bound with the noun implied ("no more than 12", "exactly 3").
static BRIEF_BOUND: LazyLock<regex::Regex> = LazyLock::new(|| {
    regex::RegexBuilder::new(
        r"\b(?:exactly|no more than|at most|at least|fewer than|more than|under|over|within|up to)\s+\d+\b",
    )
    .case_insensitive(true)
    .build()
    .expect("the bound regex compiles")
});

/// THE TARGET TEST (`hasTarget`, `harness.ts:5990-5997`): a path-like token, a dotted/
/// underscored identifier (STEM of at least two characters — the D4 abbreviation fix), a URL,
/// a quoted name, a camelCase identifier or a snake_case identifier. Case-sensitive, as TS's.
static BRIEF_TARGET: LazyLock<regex::Regex> = LazyLock::new(|| {
    regex::Regex::new(
        r#"(?:[\w.-]+/[\w./-]+)|(?:\b[\w-]{2,}\.[A-Za-z]{1,5}\b)|(?:https?://)|(?:`[^`]+`)|(?:"[^"]+")|(?:\b[a-z]+[A-Z]\w*\b)|(?:\b\w+_\w+\b)"#,
    )
    .expect("the target regex compiles")
});

/// The acceptance word list (`statesCondition`, `harness.ts:6003-6006`): the original list
/// minus 0025's incidental words, plus the singular `criterion`.
static BRIEF_CONDITION: LazyLock<regex::Regex> = LazyLock::new(|| {
    regex::RegexBuilder::new(
        r"\b(acceptance|criteria|criterion|expect|expects|expected|should|must|verify|verified|pass|passes|passed|repro|reproduce|done when|so that|instead of)\b",
    )
    .case_insensitive(true)
    .build()
    .expect("the condition regex compiles")
});

/// `missingBriefParts` (`harness.ts:5973-6022`): the parts a brief names NOTHING of. Both
/// present is the empty list; the gate refuses only when this is non-empty.
#[must_use]
pub fn missing_brief_parts(brief: &str) -> Vec<&'static str> {
    let mut missing: Vec<&'static str> = Vec::new();

    if !BRIEF_TARGET.is_match(brief) {
        missing.push("concrete target (file, symbol, URL, or id)");
    }

    let has_acceptance = BRIEF_CONDITION.is_match(brief)
        || BRIEF_COUNTED_SHAPE.is_match(brief)
        || BRIEF_NAMED_FORMAT.is_match(brief)
        || BRIEF_BOUND.is_match(brief);

    if !has_acceptance {
        missing.push("acceptance criterion (what \"done\" means)");
    }

    missing
}

// ---------------------------------------------------------------------------
// THE RANK RULE (`delegateFor` :7120-7188)
// ---------------------------------------------------------------------------

/// The refusal sentences of the rank rule, verbatim from `delegateFor`. The subject is the
/// CALLER'S OWN name (an unresolved caller states its empty name — the manual door carries the
/// entry agent, the turn door its resolved identity).
fn rank_refusal(
    caller_name: &str,
    caller_rank: AgentRank,
    target: &str,
    target_rank: AgentRank,
    legal_targets: &[String],
    lower_ranked: &[String],
) -> String {
    let tail = if legal_targets.is_empty() {
        if lower_ranked.is_empty() {
            format!(
                "No agent in this harness is ranked below Rank {}, so a Rank {} agent cannot delegate at all.",
                caller_rank.as_str(),
                caller_rank.as_str()
            )
        } else {
            // The opt-out, not the ladder, is why this call has no target.
            format!(
                "Every agent ranked below Rank {} ({}) is registered with `addAgent(…, {{ delegate: false }})`, so this call has no legal target.",
                caller_rank.as_str(),
                lower_ranked.join(", ")
            )
        }
    } else {
        format!(
            "The legal targets are Rank {} and below: {}.",
            crate::contract::rank_below(caller_rank).as_str(),
            legal_targets.join(", ")
        )
    };

    format!(
        "{caller_name} holds Rank {} and cannot delegate to \"{target}\" (Rank {}): delegation is strictly downward. {tail}",
        caller_rank.as_str(),
        target_rank.as_str()
    )
}

/// The opt-out refusal (`harness.ts:7167-7176`): a `delegate: false` member is lower-ranked,
/// so the rank check passed and the HOST'S opt-out is what refuses it.
fn opt_out_refusal(target: &str, target_rank: AgentRank, caller_rank: AgentRank) -> String {
    format!(
        "Agent \"{target}\" is not a delegation target: it was registered with `addAgent(…, {{ delegate: false }})`. Rank {} is below Rank {}, so the target is legal on rank alone and the host's opt-out is what refuses it; it stays reachable through threads and `ctx.run`.",
        target_rank.as_str(),
        caller_rank.as_str()
    )
}

// ---------------------------------------------------------------------------
// THE SCOPE NOTES (`delegateScopeNotesOf`, `harness.ts:7021-7040` + `:7874-7910`)
// ---------------------------------------------------------------------------

/// Whether one allowlist name RESOLVES to a tool: the escape hatch (`toolRequest`) or a name
/// the live registry answers to — a catalogue row here, plus the session's created ledger.
fn scope_name_resolves(name: &str, ctx: &ToolExecCtx) -> bool {
    name == "toolRequest"
        || catalogue::find(name).is_some()
        || ctx
            .ledger
            .as_ref()
            .is_some_and(|ledger| ledger.created_tools().iter().any(|tool| tool.name == name))
}

/// `delegateScopeNotesOf`: the dispatch fact an unresolvable `scope.tools` name raises — the
/// typo is named, the grant is unchanged (it was never granted), and the remedy points at the
/// `toolRequest` catalogue unless the conversation switched it off.
fn scope_notes(tools: Option<&Vec<String>>, ctx: &ToolExecCtx) -> Vec<String> {
    let Some(tools) = tools else {
        return Vec::new();
    };

    let mut unknown: Vec<String> = Vec::new();
    let mut granted: Vec<String> = Vec::new();

    for entry in tools {
        if scope_name_resolves(entry, ctx) {
            if !granted.iter().any(|name| name == entry) {
                granted.push(entry.clone());
            }

            continue;
        }

        let label = format!("\"{entry}\"");

        if !unknown.contains(&label) {
            unknown.push(label);
        }
    }

    if unknown.is_empty() {
        return Vec::new();
    }

    let single = unknown.len() == 1;
    let tool_request_withheld = ctx
        .discovery
        .as_ref()
        .is_some_and(|discovery| discovery.is_withheld("toolRequest"));

    vec![format!(
        "scope.tools named {}: this harness has no tool by {}, so nothing is granted for {}. {}{}",
        unknown.join(", "),
        if single { "that name" } else { "those names" },
        if single { "it" } else { "them" },
        if granted.is_empty() {
            "This child was scoped to no tool that resolves.".to_owned()
        } else {
            format!(
                "The child's scope is the names that do resolve: {}.",
                granted.join(", ")
            )
        },
        if tool_request_withheld {
            String::new()
        } else {
            " Check the spelling against the toolRequest catalogue.".to_owned()
        }
    )]
}

// ---------------------------------------------------------------------------
// THE DOOR
// ---------------------------------------------------------------------------

/// The argument parse (`delegateFor`'s `parameters`): every field tolerant — the declared-schema
/// gate (`validate::against_entry`, run by the dispatch arm) already refused the shapes the
/// schema bounds, and the host path normalizes the numbers the way `delegateFor` does.
struct DoorArguments {
    target: String,
    input: String,
    limit: u64,
    clamp: Option<(u64, String)>,
    require_clarification: bool,
    timeout_ms: Option<u64>,
    max_turns: Option<u64>,
    scope_tools: Option<Vec<String>>,
}

fn parse_arguments(arguments: &Value) -> DoorArguments {
    let max_chars = arguments.get("maxChars").and_then(Value::as_u64);

    // `delegatePageLimitOf` (`harness.ts:6663-6669`): floor into the page range, cap at the
    // ceiling; omitted means one whole ceiling-wide page.
    let limit = max_chars
        .map(|max_chars| max_chars.clamp(1, PAGE_CEILING))
        .unwrap_or(PAGE_DEFAULT);

    // `delegatePageClampOf` (`harness.ts:6708-6723`): the flag-plus-note pair, present ONLY
    // for an over-ceiling request. `NaN` never fires (the comparison is false); a below-floor
    // request is normalisation, not a clamp.
    let clamp = max_chars.filter(|max_chars| *max_chars > PAGE_CEILING).map(|max_chars| {
        (
            max_chars,
            format!(
                "Requested maxChars {max_chars} is above the {PAGE_CEILING}-character page ceiling; this page uses {limit}."
            ),
        )
    });

    // I5 (`harness.ts:7383-7386`): a finite count floors to at least 1; absent means inherit.
    let max_turns = arguments
        .get("maxTurns")
        .and_then(Value::as_u64)
        .map(|max_turns| max_turns.max(1));

    // T28 (`harness.ts:7359-7362`): a finite bound floors to at least 1; omitted is UNBOUNDED.
    let timeout_ms = arguments
        .get("timeoutMs")
        .and_then(Value::as_u64)
        .map(|timeout_ms| timeout_ms.max(1));

    let scope_tools = arguments
        .get("scope")
        .and_then(|scope| scope.get("tools"))
        .and_then(Value::as_array)
        .map(|tools| {
            tools
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        });

    DoorArguments {
        target: arguments
            .get("agent")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned(),
        input: arguments
            .get("input")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned(),
        limit,
        clamp,
        require_clarification: arguments
            .get("requireClarification")
            .and_then(Value::as_bool)
            .is_some_and(|flag| flag),
        timeout_ms,
        max_turns,
        scope_tools,
    }
}

/// Runs one `delegate` call: the ordered gates, the child run through the nested-run host, and
/// the envelope. Every `Err` is the FAILED class (TS's `HarnessError` throw).
///
/// # Errors
///
/// The refusal sentence: the rank rule, the input gates, the scope's unresolvable-name fact is
/// NOT an error (it is a note), and the host's guards (cycle, ceiling, stopped thread).
pub async fn run(ctx: &ToolExecCtx) -> Result<Value, ToolFailure> {
    let arguments = parse_arguments(&ctx.arguments);

    // THE BRANCH-WRITE REFUSAL (F1, `harness.ts:7103-7110`): FIRST, ahead of the rank rule —
    // a branch that may not delegate at all should not be sent to the roster by a rank
    // complaint about a target it could not have used. A `delegate` from inside a branch run
    // mints a NEW host conversation owned by the branch's requester thread, so a branch that
    // delegates leaves work in the owner's roster; the door refuses unless the fork passed
    // `allowFamilyWrites: true` (W7b's `BranchClaim` on the calling identity carries the
    // record's flag; `threadSend`/`threadDelete` join this gate in W8).
    if let Some(refusal) = crate::tools::thread_fork::branch_write_refusal(
        ctx.agent.branch.as_ref(),
        DELEGATE_TOOL_NAME,
    ) {
        return Err(ToolFailure::Failed(refusal));
    }

    // THE HOST SEAM: a session-less call answers the same session-required door `toolRequest`
    // keeps (`toolRequest.tool.ts` needs `context.harness`; this door needs the roster).
    let Some(host) = ctx.delegation.as_ref() else {
        return Err(ToolFailure::Failed(
            "delegate needs a session harness, and this call has none. Send the call through \
             a session's tool route."
                .to_owned(),
        ));
    };

    // THE RANK RULE (R2, `harness.ts:7120-7176`). The roster is read per call (a binding made
    // between two calls is the second call's truth); the caller's rank is the resolved identity
    // the store flowed onto the context.
    let roster = host.roster();
    let caller_rank = ctx.agent.rank;
    let caller_name = ctx.agent.name.clone();
    let target = arguments.target.clone();

    let registered = roster.iter().any(|entry| entry.name == target);

    if !registered {
        let names: Vec<&str> = roster.iter().map(|entry| entry.name.as_str()).collect();

        return Err(ToolFailure::Failed(format!(
            "Agent \"{target}\" is not registered in this harness. Registered agents: {}.",
            names.join(", ")
        )));
    }

    let target_entry = roster
        .iter()
        .find(|entry| entry.name == target)
        .expect("the target was just resolved as registered");
    let target_rank = target_entry.rank;

    // `legalTargets` excludes the opt-outs; `lowerRankedNames` includes them (the two sets tell
    // "nobody is junior" apart from "every junior opted out" — `harness.ts:7137-7145`).
    let legal_targets: Vec<String> = roster
        .iter()
        .filter(|entry| {
            entry.name != target && entry.delegatable && is_lower_rank(entry.rank, caller_rank)
        })
        .map(|entry| entry.name.clone())
        .collect();
    let lower_ranked: Vec<String> = roster
        .iter()
        .filter(|entry| is_lower_rank(entry.rank, caller_rank))
        .map(|entry| entry.name.clone())
        .collect();

    if !is_lower_rank(target_rank, caller_rank) {
        return Err(ToolFailure::Failed(rank_refusal(
            &caller_name,
            caller_rank,
            &target,
            target_rank,
            &legal_targets,
            &lower_ranked,
        )));
    }

    // THE OPT-OUT AT THE REFUSAL SITE (R53, `harness.ts:7167-7176`): rank-legal but opted out.
    if !target_entry.delegatable {
        return Err(ToolFailure::Failed(opt_out_refusal(
            &target,
            target_rank,
            caller_rank,
        )));
    }

    // THE NON-EMPTY INPUT (`harness.ts:7190-7192`).
    if arguments.input.trim().is_empty() {
        return Err(ToolFailure::Failed(
            "Delegation requires a non-empty input.".to_owned(),
        ));
    }

    // THE CLARIFICATION GATE (T28, `harness.ts:7194-7226`): BEFORE the child runs, so nothing
    // is mutated and no recon is spent.
    if arguments.require_clarification {
        let brief = arguments.input.trim();
        let missing = missing_brief_parts(brief);

        if !missing.is_empty() {
            return Err(ToolFailure::Failed(format!(
                "The brief for \"{target}\" is under-specified: it names no {}. \
                 Add those parts to the brief and delegate again.",
                missing.join(", no ")
            )));
        }
    }

    // THE DISPATCH FACTS: scope notes (F8) and the page clamp (issue 0026) are computed BEFORE
    // the child runs so BOTH doors this function owns carry them.
    let notes = scope_notes(arguments.scope_tools.as_ref(), ctx);
    let clamp = arguments.clamp;

    // THE CHILD RUN through the host (the nested-run machinery: thread resolution, the guards
    // `runAgent` owns, the seeded turn, the awaited settlement).
    let (tx, rx) = oneshot::channel();
    install_trace(&ctx.run_scope, &ctx.call_id, rx);

    let outcome = host
        .run_child_with_options(
            DelegationRequest {
                target: target.clone(),
                input: arguments.input.clone(),
                limit: arguments.limit,
                timeout_ms: arguments.timeout_ms,
                max_turns: arguments.max_turns,
                scope_tools: arguments.scope_tools.clone(),
                caller_thread_id: ctx.thread_id.clone(),
                parent_call_id: ctx.call_id.clone(),
                parent_scope: ctx.run_scope.clone(),
                lineage: ctx.agent.lineage.clone(),
                caller_agent: caller_name.clone(),
                depth: ctx.run_depth,
                signal: ctx.signal.clone(),
            },
            ctx.run_options.clone(),
        )
        .await;

    let outcome = match outcome {
        Ok(outcome) => outcome,
        Err(text) => {
            // The child NEVER STARTED (a host-guard refusal): TS rethrows — no envelope is
            // fabricated for work that never ran. This call's trace goes with it (its sender
            // drops, so a late cancel of a SIBLING call keeps its own trace).
            purge_call(&ctx.run_scope, &ctx.call_id);

            return Err(ToolFailure::Failed(text));
        }
    };

    // THE RELEASED ENVELOPE (the trace's payload): what the delivery's cancelled arm commits
    // if `toolCancel` releases this call while (or after) the child settles.
    let released = released_envelope(&outcome, &target, arguments.limit, clamp.as_ref(), &notes);
    let _ = tx.send(released);

    // A child that ended WITHOUT an observable ledger row is a dispatch failure, not a run
    // outcome (`harness.ts:7443-7450`): reporting a fabricated envelope would invent an
    // identity and a status for work that never registered.
    if !outcome.record_found && outcome.status != crate::ports::AgentRunStatus::Completed {
        let detail = outcome.error.unwrap_or_else(|| {
            format!("Delegation to \"{target}\" ended without an observable ledger record.")
        });

        return Err(ToolFailure::Failed(detail));
    }

    // THE LIVE ENVELOPE: the completed answer paged, or the child's unfinished facts with the
    // caller's chosen error sentence.
    if outcome.status == crate::ports::AgentRunStatus::Completed {
        Ok(completed_envelope(
            &outcome,
            &target,
            arguments.limit,
            clamp.as_ref(),
            &notes,
        ))
    } else {
        Ok(live_envelope(
            &outcome,
            &target,
            arguments.limit,
            arguments.timeout_ms,
            clamp.as_ref(),
            &notes,
        ))
    }
}

// ---------------------------------------------------------------------------
// THE ENVELOPES (`HarnessDelegationResult`, `types/index.ts:1840-1954`)
// ---------------------------------------------------------------------------

/// The identity keys' gate: present iff the ledger row is observable. `durationMs` ALWAYS
/// rides (this delegation's own measurement), and the content/paging fields stay exact either
/// way (B2, `harness.ts:7487-7499`).
fn identity_keys(outcome: &DelegationOutcome) -> Vec<(&'static str, Value)> {
    if !outcome.record_found {
        return Vec::new();
    }

    vec![
        ("invocationId", json!(outcome.invocation_id)),
        ("threadId", json!(outcome.thread_id)),
        ("status", json!(outcome.status)),
    ]
}

/// The clamp pair (`maxCharsClamped` + `note`), present together or not at all.
fn clamp_keys(clamp: Option<&(u64, String)>) -> Vec<(&'static str, Value)> {
    match clamp {
        Some((_, note)) => vec![
            ("maxCharsClamped", json!(true)),
            ("note", json!(note.clone())),
        ],
        None => Vec::new(),
    }
}

fn notes_keys(notes: &[String]) -> Vec<(&'static str, Value)> {
    if notes.is_empty() {
        Vec::new()
    } else {
        vec![(
            "notes",
            Value::Array(notes.iter().map(|note| json!(note)).collect()),
        )]
    }
}

/// The COMPLETED envelope: the answer paged at offset 0 per `limit`
/// (`resultPageOf`, `harness.ts:6030-6060` — the shared page arithmetic the store states).
fn completed_envelope(
    outcome: &DelegationOutcome,
    target: &str,
    limit: u64,
    clamp: Option<&(u64, String)>,
    notes: &[String],
) -> Value {
    let total = crate::store::session::utf16_len(&outcome.content) as u64;
    let (content, offset, has_more, next_offset) =
        crate::store::session::result_page_of(&outcome.content, 0, limit);

    let mut envelope = serde_json::Map::new();
    envelope.insert("agent".to_owned(), json!(target));
    envelope.insert("content".to_owned(), json!(content));
    envelope.insert("contentLength".to_owned(), json!(total));
    envelope.insert("offset".to_owned(), json!(offset));
    envelope.insert("limit".to_owned(), json!(limit));
    envelope.insert("truncated".to_owned(), json!(has_more));

    if let Some(next_offset) = next_offset {
        envelope.insert("nextOffset".to_owned(), json!(next_offset));
    }

    for (key, value) in clamp_keys(clamp).into_iter().chain(identity_keys(outcome)) {
        envelope.insert(key.to_owned(), value);
    }

    envelope.insert("durationMs".to_owned(), json!(outcome.duration_ms));

    for (key, value) in notes_keys(notes) {
        envelope.insert(key.to_owned(), value);
    }

    Value::Object(envelope)
}

/// The UNFINISHED envelope: the record's PARTIAL paged at offset 0 (`unfinishedDelegateEnvelopeOf`,
/// `harness.ts:6733-6790`). `error` is the caller's choice of sentence — the timeout's, the
/// record's own, or the release door's — and this port's rows never carry a `stopReason`, so
/// `unfinishedDelegateErrorOf`'s abort-classification branch has nothing to classify (the
/// divergence is recorded in `knowledge.md`).
fn unfinished_envelope(
    outcome: &DelegationOutcome,
    target: &str,
    limit: u64,
    error: Option<String>,
    clamp: Option<&(u64, String)>,
    notes: &[String],
    call_cancelled: bool,
) -> Value {
    let partial = outcome.partial_content.clone().unwrap_or_default();
    let total = crate::store::session::utf16_len(&partial) as u64;
    let (content, offset, has_more, next_offset) =
        crate::store::session::result_page_of(&partial, 0, limit);

    let mut envelope = serde_json::Map::new();
    envelope.insert("agent".to_owned(), json!(target));
    envelope.insert("content".to_owned(), json!(content));
    envelope.insert("contentLength".to_owned(), json!(total));
    envelope.insert("offset".to_owned(), json!(offset));
    envelope.insert("limit".to_owned(), json!(limit));
    envelope.insert("truncated".to_owned(), json!(has_more));

    if let Some(next_offset) = next_offset {
        envelope.insert("nextOffset".to_owned(), json!(next_offset));
    }

    for (key, value) in clamp_keys(clamp).into_iter().chain(identity_keys(outcome)) {
        envelope.insert(key.to_owned(), value);
    }

    envelope.insert("durationMs".to_owned(), json!(outcome.duration_ms));

    if let Some(error) = error {
        envelope.insert("error".to_owned(), json!(error));
    }

    if let Some(partial_content) = &outcome.partial_content {
        envelope.insert("partialContent".to_owned(), json!(partial_content));
    }

    if let Some(cancelled_at_message) = outcome.cancelled_at_message {
        envelope.insert("cancelledAtMessage".to_owned(), json!(cancelled_at_message));
    }

    if let Some(tool_activity) = &outcome.tool_activity {
        envelope.insert("toolActivity".to_owned(), json!(tool_activity));
    }

    if call_cancelled {
        envelope.insert("callCancelled".to_owned(), json!(true));
    }

    for (key, value) in notes_keys(notes) {
        envelope.insert(key.to_owned(), value);
    }

    Value::Object(envelope)
}

/// Issue 0019's ACCOUNT rebuild (`owedAccountOf`'s envelope, `harness.ts:13035-13060`): the
/// unfinished-shaped envelope over the SETTLED row's answer at the default page width —
/// `content` prefers the child's FINAL text (a child that answered anyway is reported by its
/// final text), the error is the row's own (absent for a completed child), and NO
/// `callCancelled` (the call was not released; the account simply arrived late). The one
/// deliberate difference from the live doors is the page size: a debt records the door, not
/// the call's `maxChars`, so the reprint pages at the default width (issue 0026: no clamp —
/// a supplied `maxChars` can only ever have been smaller). `pub(crate)` for the store's
/// owed-account payment seam (`SessionAgentRuns::owed_account`).
#[must_use]
pub(crate) fn owed_account_envelope(
    outcome: &DelegationOutcome,
    target: &str,
    answer: &str,
) -> String {
    let total = crate::store::session::utf16_len(answer) as u64;
    let (content, offset, has_more, next_offset) =
        crate::store::session::result_page_of(answer, 0, PAGE_DEFAULT);

    let mut envelope = serde_json::Map::new();
    envelope.insert("agent".to_owned(), json!(target));
    envelope.insert("content".to_owned(), json!(content));
    envelope.insert("contentLength".to_owned(), json!(total));
    envelope.insert("offset".to_owned(), json!(offset));
    envelope.insert("limit".to_owned(), json!(PAGE_DEFAULT));
    envelope.insert("truncated".to_owned(), json!(has_more));

    if let Some(next_offset) = next_offset {
        envelope.insert("nextOffset".to_owned(), json!(next_offset));
    }

    for (key, value) in identity_keys(outcome) {
        envelope.insert(key.to_owned(), value);
    }

    envelope.insert("durationMs".to_owned(), json!(outcome.duration_ms));

    if let Some(error) = &outcome.error {
        envelope.insert("error".to_owned(), json!(error));
    }

    if let Some(partial_content) = &outcome.partial_content {
        envelope.insert("partialContent".to_owned(), json!(partial_content));
    }

    if let Some(cancelled_at_message) = outcome.cancelled_at_message {
        envelope.insert("cancelledAtMessage".to_owned(), json!(cancelled_at_message));
    }

    if let Some(tool_activity) = &outcome.tool_activity {
        envelope.insert("toolActivity".to_owned(), json!(tool_activity));
    }

    Value::Object(envelope).to_string()
}

/// The LIVE unfinished door (`delegateFor`'s catch, `harness.ts:7419-7454`): the timeout's
/// sentence when the child's timer stopped it, the record's own error otherwise.
fn live_envelope(
    outcome: &DelegationOutcome,
    target: &str,
    limit: u64,
    timeout_ms: Option<u64>,
    clamp: Option<&(u64, String)>,
    notes: &[String],
) -> Value {
    let error = if outcome.timed_out {
        Some(format!(
            "Delegation to \"{target}\" exceeded its {}ms timeout and was stopped.",
            timeout_ms.unwrap_or_default()
        ))
    } else {
        Some(
            outcome
                .error
                .clone()
                .unwrap_or_else(|| format!("Delegation to \"{target}\" ended without an answer.")),
        )
    };

    unfinished_envelope(outcome, target, limit, error, clamp, notes, false)
}

/// The RELEASED envelope (`releasedDelegateResultOf`, `harness.ts:6908-6960`): the trace's
/// payload — `answer` prefers the child's FINAL content (a release races the child, and a
/// child that answered anyway is "the result was still useful"), the error is the harness's
/// own cancel sentence (the record's raw abort string cannot be classified), and a completed
/// child carries NO error — `callCancelled: true` is the field that records the release.
fn released_envelope(
    outcome: &DelegationOutcome,
    target: &str,
    limit: u64,
    clamp: Option<&(u64, String)>,
    notes: &[String],
) -> String {
    let answer = if !outcome.content.is_empty() {
        outcome.content.clone()
    } else {
        outcome.partial_content.clone().unwrap_or_default()
    };

    let error = if outcome.status == crate::ports::AgentRunStatus::Completed {
        None
    } else {
        Some(format!(
            "Delegation to \"{target}\" was cancelled by the caller before the call returned."
        ))
    };

    // The released envelope's paging reads the ANSWER (final when present), not the record's
    // partial field — so it is built as an unfinished-shaped envelope over `answer` with the
    // partial facts carried beside it.
    let total = crate::store::session::utf16_len(&answer) as u64;
    let (content, offset, has_more, next_offset) =
        crate::store::session::result_page_of(&answer, 0, limit);

    let mut envelope = serde_json::Map::new();
    envelope.insert("agent".to_owned(), json!(target));
    envelope.insert("content".to_owned(), json!(content));
    envelope.insert("contentLength".to_owned(), json!(total));
    envelope.insert("offset".to_owned(), json!(offset));
    envelope.insert("limit".to_owned(), json!(limit));
    envelope.insert("truncated".to_owned(), json!(has_more));

    if let Some(next_offset) = next_offset {
        envelope.insert("nextOffset".to_owned(), json!(next_offset));
    }

    for (key, value) in clamp_keys(clamp).into_iter().chain(identity_keys(outcome)) {
        envelope.insert(key.to_owned(), value);
    }

    envelope.insert("durationMs".to_owned(), json!(outcome.duration_ms));

    if let Some(error) = error {
        envelope.insert("error".to_owned(), json!(error));
    }

    if outcome
        .partial_content
        .as_ref()
        .is_some_and(|partial| !partial.is_empty())
    {
        envelope.insert(
            "partialContent".to_owned(),
            json!(outcome.partial_content.clone().unwrap_or_default()),
        );
    }

    if let Some(cancelled_at_message) = outcome.cancelled_at_message {
        envelope.insert("cancelledAtMessage".to_owned(), json!(cancelled_at_message));
    }

    if let Some(tool_activity) = &outcome.tool_activity {
        envelope.insert("toolActivity".to_owned(), json!(tool_activity));
    }

    envelope.insert("callCancelled".to_owned(), json!(true));

    for (key, value) in notes_keys(notes) {
        envelope.insert(key.to_owned(), value);
    }

    Value::Object(envelope).to_string()
}

// ---------------------------------------------------------------------------
// THE LIVE DECLARATION PROJECTION (`agentDelegateMetadata`, `delegate.tool.ts:287-343`)
// ---------------------------------------------------------------------------

/// The allowlist description template, verbatim from `agentDelegateMetadata`'s body (the
/// `${listed.join(', ')}` hole is this file's `{targets}`; the two copies change together, as
/// `core/metadata.ownership.test.ts` pins on the TypeScript side).
const ALLOWLIST_DESCRIPTION: &str = "Delegate a self-contained task to a lower-ranked agent and return its answer. Agents you may delegate to: {targets}. You may delegate only to a strictly lower-ranked agent (a Rank A agent reaches Rank B and below); your own rank and every rank above it are refused, by an error that names your rank and the legal targets. That child does not see this conversation, and each delegation starts a NEW conversation with it, so it remembers no earlier one either - unless the call comes from the host rather than one of your conversations, and then the child re-enters that agent's default conversation (agent:<name>), where it may remember what it answered for you before: the brief must carry everything it needs. Delegation never widens upward: the targets above are the whole set for your rank, and a rank change is a harness reconfiguration, not a call. The result carries agent, content, contentLength, offset, limit, truncated, nextOffset and durationMs, and - when the run is identifiable - invocationId, threadId and status; a child whose ledger entry cannot be resolved (released with its thread, or aged out of the bounded result ledger) reports its answer with those three keys ABSENT rather than inventing an identity, and a run that did not complete adds error, plus the forensic fields it has: partialContent - only the LAST assistant TEXT that run committed; the run keeps every turn it committed and its transcript stays readable with threadRead, where only a tool call left without an answer is recorded as interrupted - and cancelledAtMessage, which counts the messages that run had committed and is not a measure of progress. threadId and invocationId are HANDLES, not bookkeeping: threadId is the conversation the child ran in, so post a follow-up message into it with threadSend and read its transcript with threadRead, while agentResult pages that answer by invocationId; a finished child thread stays addressable until it is released with threadDelete, which is also how a session frees a thread slot. content is ONE page of at most maxChars characters (default 8000): when truncated is true, read the rest with agentResult using invocationId and nextOffset as offset - and pass limit, because agentResult's own page is at most 8000 and DEFAULTS TO 4000, so following the cursor without it silently halves your page - or delegate again with a larger maxChars. A cancelled or failed child is reported as a structured result rather than an empty record: its error, plus partialContent whenever it had committed assistant text. That partial is one assistant message, so work the child did through tools is not recoverable from it, and cancelledAtMessage counts committed messages - durationMs is the field that scales with the work. A stopped child also reports toolActivity whenever it registered any tool call: how many calls it made, how many reached an outcome, and the up-to-8 most-called names with their counts ordered by count (the name breaking ties), where \"truncated\": true says that cap closed the name list rather than the run ending there; counts and names only, no call arguments and no result bodies, and the key is ABSENT for a child that never registered a call, so \"did nothing\" and \"reported nothing\" stay different. maxTurns caps how many model REQUESTS the child may make (1-64) when you want a deliberately short run; its answer must land inside the cap, so N leaves room for at most N-1 tool rounds and 1 only suits a child that answers with no tool call. Omit it and the harness-wide limit applies. DELIVERY: a delegation is background work, so the RESULT SHAPE is always the envelope above, but WHEN it arrives depends on the child. A child that finishes without real I/O has its result in the tool message of your next turn; a child that is still running leaves a { status: \"pending\", callId, name, invocationId, threadId, elapsedMs, note } placeholder there instead, and the real envelope arrives in a later turn (use toolCancel with that callId to abandon it). The two ids appear once the child has started: while it runs, agentResult pages it by invocationId and threadRead / threadSend address it by threadId. They are ABSENT while the call is still queued behind sibling delegations, which is not the same as never starting, so wait for the real envelope or abandon it with toolCancel on this callId. Never treat the placeholder as an answer, and never assume the envelope is missing just because the first turn showed a placeholder. Abandoning a live child with toolCancel does not discard its outcome: the tool message of that call carries the same envelope, built from the child's terminal record - status, any partialContent/cancelledAtMessage/toolActivity - plus callCancelled: true, which marks that you released the call while the child's result stayed readable. The toolCancel result itself is an acknowledgement, not the delegation's answer.";

/// The per-request projection of the `delegate` declaration: the allowlist description and the
/// `agent` property carrying the caller's legal-targets enum. The store's `declarations_for`
/// calls this at every declaration site (the pendingOnly-window precedent: per-request reads,
/// no rebuild); the catalogue row itself is NEVER edited.
#[must_use]
pub fn projected_declaration(
    decl: &crate::contract::ToolDecl,
    targets: &[String],
) -> crate::contract::ToolDecl {
    let mut parameters = decl.parameters.clone().unwrap_or_default();

    if let Some(agent) = parameters
        .get_mut("properties")
        .and_then(|properties| properties.get_mut("agent"))
        .and_then(Value::as_object_mut)
    {
        agent.insert(
            "enum".to_owned(),
            Value::Array(targets.iter().map(|t| json!(t)).collect()),
        );
        agent.insert(
            "description".to_owned(),
            json!("Agent name, one of the lower-ranked targets listed above."),
        );
    }

    crate::contract::ToolDecl {
        name: decl.name.clone(),
        description: ALLOWLIST_DESCRIPTION.replace("{targets}", &targets.join(", ")),
        parameters: Some(parameters),
    }
}
