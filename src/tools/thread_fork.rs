//! The `threadFork` door's runtime half (W7b): the fork map, the branch bounds, the transcript
//! materializer, and the delivery sentences.
//!
//! TypeScript origins: `engine/tools/runtime/threadFork.tool.ts` (the entry — the baseline
//! throw this crate's registry door carries verbatim, `:141-145`), `engine/core/branch.ts`
//! (the frozen bounds `:60-70`, the pending placeholders `:77-103`, the materializer
//! `materializeMessages` `:738-894`, the record pruning `pruneBranchRecords` `:1069-1091`),
//! `engine/harness.ts` `launchThreadFork` (`:14552-14890` — the ordered semantics the turn
//! loop's control arm ports), the failed/cancelled delivery sentences (`:12663-12668`,
//! `:12697-12716`), `armWallClock` (`:1044-1067`), and the branch-write refusal
//! (`:9519-9560`).
//!
//! WHAT LIVES WHERE: the GATES and the LAUNCH are `src/turn.rs`'s fork control arm (the
//! W5b-ii control-intercept pattern — `threadFork` is control-marked, `registration.control:
//! 'fork'`); the CREATION leg and the detached await are the host's (`store/turns.rs`,
//! `DelegationHost::begin_branch` / `await_branch`). This module is the pure half: the
//! process-wide branch-id mint, the `(scope, callId) ⇄ branchId` fork map (`branchCallIds`,
//! `harness.ts:13959-14000`), the label/timeout normalization, the transcript materializer,
//! and every sentence the door owns.

use std::collections::{HashMap, HashSet};
use std::sync::{LazyLock, Mutex};
use std::time::Instant;

use serde_json::{Value, json};

use crate::contract::{HarnessMessage, HarnessToolCall};
use crate::ports::{BranchClaim, BranchOutcome, ToolExecOutcome};
use crate::tools::result::{completed_outcome, failed_outcome};

/// `threadFork.tool.ts:4` `THREAD_FORK_NAME` — the one spelling of the name, shared by the
/// launch round's control arm, the registry door and the declaration window.
pub const THREAD_FORK_NAME: &str = "threadFork";

/// The baseline entry's own throw (`threadFork.tool.ts:141-145`): the registry-level door
/// carries it verbatim, because the control belongs to the OWNING RUN's launch round
/// (`src/turn.rs`'s fork arm) and a manual/registry call has no run whose transcript it
/// could clone. A replacement inherits nothing.
pub const THREAD_FORK_BASELINE_THROW: &str = "threadFork requires the harness run that owns the conversation; call it from a model tool call.";

// ---------------------------------------------------------------------------
// THE FROZEN BOUNDS (`core/branch.ts:60-70` + `harness.ts` `resolveForks` `:1077-1105`)
// ---------------------------------------------------------------------------

/// `MAX_FORK_CONCURRENT` (`branch.ts:63`): live branches ONE harness may run at once. The
/// TS scope is per-harness (`activeBranches`, `harness.ts:11472`), which for this port is
/// per-SESSION — the count reads the session's branch ledger.
pub const MAX_FORK_CONCURRENT: usize = 4;

/// `MAX_FORK_DEPTH` (`branch.ts:60`): ordinary forks nest at most two levels (a root's fork
/// is depth 1, its fork is depth 2).
pub const MAX_FORK_DEPTH: u32 = 2;

/// `MAX_FORK_HISTORY_BYTES` (`branch.ts:67`): `Number.MAX_SAFE_INTEGER` in TS — there is NO
/// byte cap, the constant stays for callers that read it, and a fork never refuses its
/// source transcript for size. `u64::MAX` is this port's spelling of the same fact.
pub const MAX_FORK_HISTORY_BYTES: u64 = u64::MAX;

/// `MAX_BRANCH_RECORDS` (`branch.ts:70`): branch records retained PER HARNESS. Active
/// (running) records are never evicted; the newest terminal records fill the remaining
/// capacity (`pruneBranchRecords`, `branch.ts:1069-1091`).
pub const MAX_BRANCH_RECORDS: usize = 64;

/// `FORK_PARTIAL_PREVIEW_CHARS` (`harness.ts:818`): how many characters of a dead branch's
/// partial answer ride INSIDE the failure delivery. A courtesy preview, not the payload.
pub const FORK_PARTIAL_PREVIEW_CHARS: usize = 240;

/// `BRANCH_PENDING_PLACEHOLDER.threadFork` (`branch.ts:78-79`) — the wording is part of the
/// contract: a provider/model must be able to tell a placeholder from a real success.
pub const BRANCH_PENDING_PLACEHOLDER: &str = "No tool result was committed before this branch was created (created-branch). This placeholder is NOT a successful result.";

/// `BRANCH_SELF_CALL_PLACEHOLDER` (`branch.ts:99-103`) — the ONE seed row that is not a
/// non-success placeholder: the call that CREATED this branch (its answer is the branch
/// itself). Tool-agnostic; the tag `(branch-self-call)` is deliberately not `created-branch`.
pub const BRANCH_SELF_CALL_PLACEHOLDER: &str = "This is the call that started the branch now executing (branch-self-call). No result was \
    committed for it yet because its answer is this branch: the result is delivered to the \
    conversation that started it when this branch settles. Treat this call as satisfied - do not \
    re-issue it, and do not relay this brief to anyone else.";

// ---------------------------------------------------------------------------
// THE BRANCH-ID MINT (`branch.ts:160-161` `createBranchId`)
// ---------------------------------------------------------------------------

/// Monotonic, process-local branch ids, shared across sessions so two sessions cannot mint
/// the same id (TS's module-private counter). A branch id is runtime identity, never a
/// model-supplied value.
static BRANCH_SEQUENCE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// The next `branch-N` id.
#[must_use]
pub fn mint_branch_id() -> String {
    let next = BRANCH_SEQUENCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
    format!("branch-{next}")
}

/// The process's current branch-sequence high-water — the NEXT mint is `peek + 1`. Readable so
/// a test can PREDICT the id its next fork will mint: the counter is process-wide (TS's
/// module-private sequence, `branch.ts:160-161`), which is why the fork tests serialize and
/// predict instead of assuming `branch-1`.
#[must_use]
pub fn peek_branch_sequence() -> u64 {
    BRANCH_SEQUENCE.load(std::sync::atomic::Ordering::Relaxed)
}

// ---------------------------------------------------------------------------
// THE FORK MAP (`branchCallIds`, `harness.ts:13959-14000`)
// ---------------------------------------------------------------------------
//
// WHICH BRANCH BELONGS TO WHICH REQUESTING TOOL CALL. Keyed `scope \u0000 callId` because a
// call id is unique only within one run. THREE readers: the cancel arm's `branch-N` address
// resolution (`callIdOfBranchAddress` — a bounded scan of ONE run's entries), the cancel
// receipt's proven-id echo (`branchAddressOfCall`), and the cancelled delivery's fork
// sentence. A settled fork keeps its pair until the run ends; the run purges its scope at
// terminalization (`src/turn.rs`), so the table is bounded by the live runs.

/// `(run scope, call id) -> branch id`.
static FORK_CALL_MAP: LazyLock<Mutex<HashMap<(String, String), String>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn fork_map_lock() -> std::sync::MutexGuard<'static, HashMap<(String, String), String>> {
    FORK_CALL_MAP
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Records one launch's pair (`harness.ts:14735-14736`). An empty scope or call id records
/// NOTHING — only a call that HAS both can be addressed later (the manual door keeps the
/// generic sentences).
pub fn install_fork_call(scope: &str, call_id: &str, branch_id: &str) {
    if scope.is_empty() || call_id.is_empty() {
        return;
    }

    fork_map_lock().insert((scope.to_owned(), call_id.to_owned()), branch_id.to_owned());
}

/// The branch one call owns, if any (`branchAddressOfCall`, `harness.ts:13986-13987`) —
/// `Some` for a completed fork's call too (the pair outlives the branch until the run ends).
#[must_use]
pub fn branch_of_call(scope: &str, call_id: &str) -> Option<String> {
    fork_map_lock()
        .get(&(scope.to_owned(), call_id.to_owned()))
        .cloned()
}

/// The call one `branch-N` address names, within ONE scope (`callIdOfBranchAddress`,
/// `harness.ts:13990-14000`): a bounded scan of this scope's entries, the same scope rule
/// the callId form has always enforced. An empty address is `None`.
#[must_use]
pub fn call_of_branch(scope: &str, address: &str) -> Option<String> {
    if address.is_empty() {
        return None;
    }

    fork_map_lock()
        .iter()
        .find_map(|((entry_scope, call_id), branch_id)| {
            (entry_scope == scope && branch_id == address).then(|| call_id.clone())
        })
}

/// Drops every pair of one finished run (the turn loop's terminalization, beside the
/// delegate trace purge).
pub fn purge_fork_scope(scope: &str) {
    fork_map_lock().retain(|(entry_scope, _), _| entry_scope != scope);
}

// ---------------------------------------------------------------------------
// THE ARGUMENT NORMALIZATION (`launchThreadFork` `:14578-14603` + `resolveForkTimeoutMs`
// `:823-824` + `normalizeBranchLabel` `branch.ts:331-342`)
// ---------------------------------------------------------------------------

/// The display label: trimmed, whitespace-only is ABSENT, and the label grants no authority.
/// (`normalizeBranchLabel` — the schema gate already refused a non-string and >120 chars.)
#[must_use]
pub fn normalize_branch_label(value: Option<&str>) -> Option<String> {
    let trimmed = value?.trim();

    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_owned())
    }
}

/// `resolveForkTimeoutMs` (`harness.ts:823-824`): the model-named bound floors to at least
/// 1; an absent value falls through to the harness configuration, and an unconfigured
/// harness resolves to NO LIMIT (`FORK_TIMEOUT_DEFAULT_MS` = Infinity, `harness.ts:811`).
/// This port's harness configures no bound, so the fallback is `None`.
#[must_use]
pub fn resolve_fork_timeout_ms(value: Option<u64>, fallback: Option<u64>) -> Option<u64> {
    value.map(|timeout_ms| timeout_ms.max(1)).or(fallback)
}

// ---------------------------------------------------------------------------
// THE MATERIALIZER (`core/branch.ts` `materializeMessages` `:738-894`)
// ---------------------------------------------------------------------------

/// One materialized branch history: the cloned transcript, the deterministic origin ->
/// branch tool-id mapping (ordered by encounter — two identical sources always produce the
/// same mapping for the same branch id), and the serialized byte size the cap measured.
#[derive(Clone, Debug)]
pub struct MaterializedBranch {
    pub messages: Vec<HarnessMessage>,
    /// `{origin, branch}` pairs for every remapped tool call, in encounter order.
    pub tool_call_ids: Vec<(String, String)>,
    pub bytes: usize,
}

/// `branchToken` (`branch.ts:423-426`): sanitize and truncate the branch id before building
/// the id namespace.
fn branch_token(branch_id: &str) -> String {
    let token: String = branch_id
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '_' || ch == '-' {
                ch
            } else {
                '_'
            }
        })
        .take(32)
        .collect();

    if token.is_empty() {
        "branch".to_owned()
    } else {
        token
    }
}

/// One still-unsettled call of the pending block: the origin id a later tool message names,
/// the remapped provider-safe id this branch writes, the call's name, and whether the block
/// was withheld (`included: false` carries onto the placeholder).
struct PendingCall {
    origin: String,
    id: String,
    name: String,
    included: bool,
}

/// The core materializer, strict in and deterministic out: every message is deep-copied
/// (`included: false`, `reasoningIncluded: false`, `messageId` and the stored tool outcome
/// ride along; anything else keeps the historical shape), every assistant tool call gets a
/// fresh provider-safe id (`call_<token>_<n>`), every tool result is rewritten to that id,
/// duplicate call ids / unknown-or-duplicate answers / name mismatches are REJECTED (the
/// origin is not a valid provider transcript), and calls still awaiting a result are paired
/// with the explicit non-success placeholder — the CREATING call's pair being the
/// self-describing marker (`flushPending`, `branch.ts:790-804`). The byte cap refuses
/// WHOLE: forking never truncates history.
///
/// # Errors
///
/// The TS refusal sentences verbatim (`branch.ts:820-891`).
pub fn materialize_branch_history(
    source: &[HarnessMessage],
    branch_id: &str,
    self_call_id: &str,
    max_bytes: u64,
) -> Result<MaterializedBranch, String> {
    let mut messages: Vec<HarnessMessage> = Vec::with_capacity(source.len());
    let mut tool_call_ids: Vec<(String, String)> = Vec::new();
    let mut origin_ids: HashSet<String> = HashSet::new();
    let mut used_ids: HashSet<String> = HashSet::new();
    let token = branch_token(branch_id);
    let mut call_number: u64 = 0;
    let mut pending: Vec<PendingCall> = Vec::new();

    // The next provider-safe call id (`call_<token>_<n>`), skipping any candidate already
    // used in THIS branch or present in the origin transcript. The id sets are passed as
    // parameters (not captured): a capturing closure would hold `origin_ids` borrowed for
    // its whole life and refuse the `insert` below.
    let next_id = |call_number: &mut u64,
                   used_ids: &mut HashSet<String>,
                   origin_ids: &HashSet<String>|
     -> String {
        loop {
            *call_number += 1;
            let candidate = format!("call_{token}_{call_number}");

            if !used_ids.contains(&candidate) && !origin_ids.contains(&candidate) {
                used_ids.insert(candidate.clone());
                return candidate;
            }
        }
    };

    // `flushPending` (`branch.ts:790-804`): pair every outstanding call with the explicit
    // placeholder — the self-call marker for the CREATING call, the threadFork placeholder
    // for every other.
    let flush_pending = |pending: &mut Vec<PendingCall>, messages: &mut Vec<HarnessMessage>| {
        for call in pending.drain(..) {
            let content = if !self_call_id.is_empty() && call.origin == self_call_id {
                BRANCH_SELF_CALL_PLACEHOLDER.to_owned()
            } else {
                BRANCH_PENDING_PLACEHOLDER.to_owned()
            };

            messages.push(HarnessMessage::Tool {
                content,
                tool_call_id: call.id,
                name: call.name,
                attachments: Vec::new(),
                outcome: None,
                included: call.included.then_some(false),
                message_id: None,
            });
        }
    };

    for (index, raw) in source.iter().enumerate() {
        // A tool result answers a call of the CURRENT pending block (results may arrive in
        // any order); an id that is not pending is unknown or a duplicate/out-of-order
        // answer, and is rejected. The id is still the ORIGIN id here: it is looked up by
        // origin and written remapped.
        if let HarnessMessage::Tool {
            content,
            tool_call_id,
            name,
            attachments,
            outcome,
            included,
            message_id,
        } = raw
        {
            let Some(position) = pending
                .iter()
                .position(|call| call.origin == tool_call_id.as_str())
            else {
                return Err(if origin_ids.contains(tool_call_id) {
                    format!(
                        "Branch history message [{index}] answers tool call \"{tool_call_id}\" more than once or out of order."
                    )
                } else {
                    format!(
                        "Branch history message [{index}] answers unknown tool call \"{tool_call_id}\"."
                    )
                });
            };

            let call = &pending[position];

            if call.name != name.as_str() {
                return Err(format!(
                    "Branch history message [{index}] names tool \"{name}\" but call \"{}\" requested \"{}\".",
                    call.origin, call.name
                ));
            }

            let remapped = call.id.clone();
            pending.remove(position);

            messages.push(HarnessMessage::Tool {
                content: content.clone(),
                tool_call_id: remapped,
                name: name.clone(),
                attachments: attachments.clone(),
                outcome: *outcome,
                included: *included,
                message_id: message_id.clone(),
            });

            continue;
        }

        // An unpaired assistant tool-call block in the MIDDLE is legal (background calls stay
        // pending while a later turn commits), so each outstanding call is paired HERE,
        // before the next message, exactly where the eventual result would have landed.
        if !pending.is_empty() {
            flush_pending(&mut pending, &mut messages);
        }

        match raw {
            HarnessMessage::System {
                content,
                included,
                message_id,
            } => messages.push(HarnessMessage::System {
                content: content.clone(),
                included: *included,
                message_id: message_id.clone(),
            }),
            HarnessMessage::User {
                content,
                attachments,
                included,
                message_id,
            } => messages.push(HarnessMessage::User {
                content: content.clone(),
                attachments: attachments.clone(),
                included: *included,
                message_id: message_id.clone(),
            }),
            HarnessMessage::Assistant {
                content,
                tool_calls,
                reasoning,
                included,
                reasoning_included,
                message_id,
            } => {
                let mut mapped = Vec::with_capacity(tool_calls.len());
                let mut next_pending = Vec::with_capacity(tool_calls.len());
                let withheld = included.as_ref() == Some(&false);

                for call in tool_calls {
                    if origin_ids.contains(&call.id) {
                        return Err(format!(
                            "Branch history message [{index}] repeats tool call id \"{}\".",
                            call.id
                        ));
                    }

                    origin_ids.insert(call.id.clone());

                    let id = next_id(&mut call_number, &mut used_ids, &origin_ids);
                    tool_call_ids.push((call.id.clone(), id.clone()));
                    mapped.push(crate::contract::HarnessToolCall {
                        id,
                        name: call.name.clone(),
                        arguments: call.arguments.clone(),
                    });
                    // The pending block pairs the ORIGIN id (what a later tool message
                    // names) with the REMAPPED id (what this branch writes).
                    next_pending.push(PendingCall {
                        origin: call.id.clone(),
                        id: mapped.last().expect("just pushed").id.clone(),
                        name: call.name.clone(),
                        included: withheld,
                    });
                }

                messages.push(HarnessMessage::Assistant {
                    content: content.clone(),
                    tool_calls: mapped,
                    reasoning: reasoning.clone(),
                    included: *included,
                    reasoning_included: *reasoning_included,
                    message_id: message_id.clone(),
                });

                pending = next_pending;
            }
            // The tool arm above `continue`d; this pattern is unreachable by construction.
            HarnessMessage::Tool { .. } => unreachable!("tool messages are paired above"),
        }
    }

    // The normal fork case: the source stopped with work in flight, so the last assistant
    // block still has outstanding calls.
    flush_pending(&mut pending, &mut messages);

    let bytes = serde_json::to_string(&messages)
        .map(|text| text.len())
        .unwrap_or_default();

    if u64::try_from(bytes).unwrap_or(u64::MAX) > max_bytes {
        return Err(format!(
            "Branch history is {bytes} UTF-8 bytes, which exceeds maxHistoryBytes ({max_bytes}). Forking does not truncate history."
        ));
    }

    Ok(MaterializedBranch {
        messages,
        tool_call_ids,
        bytes,
    })
}

// ---------------------------------------------------------------------------
// THE DELIVERY SENTENCES (`harness.ts` `:12663-12668` + `:12697-12716` + `:7511-7548`)
// ---------------------------------------------------------------------------

/// The pair-safe prefix clip (`util/unicode.ts:179-180` `clipPrefix`): the first `budget`
/// UTF-16 code units, never cutting a surrogate pair (char-boundary accumulation is
/// pair-safe by construction).
fn clip_prefix(text: &str, budget: usize) -> String {
    let mut units = 0usize;
    let mut end = text.len();

    for (index, ch) in text.char_indices() {
        let width = ch.len_utf16();

        if units + width > budget {
            end = index;
            break;
        }

        units += width;
        end = text.len();
    }

    text[..end].to_owned()
}

/// The inline preview of a dead branch's partial (`harness.ts:12692-12701`): absent when the
/// branch produced no substantive text, the whole text when it fits, and the 240-unit
/// pair-safe prefix plus `…` when it runs over.
#[must_use]
pub fn fork_preview(partial: &str) -> Option<String> {
    if partial.trim().is_empty() {
        return None;
    }

    if crate::store::session::utf16_len(partial) > FORK_PARTIAL_PREVIEW_CHARS {
        Some(format!(
            "{}…",
            clip_prefix(partial, FORK_PARTIAL_PREVIEW_CHARS)
        ))
    } else {
        Some(partial.to_owned())
    }
}

/// The FAILED delivery for a branch that did not answer (`deliverTask`'s failed arm,
/// `harness.ts:12697-12716`): the abort reason (the timeout's sentence, the run's own error,
/// or "produced no substantive answer"), plus the surviving-address clause with the preview
/// when the branch had committed anything. `failed_outcome` wraps the whole sentence in
/// `Tool "threadFork" failed: …` exactly as the TS delivery does.
#[must_use]
pub fn failed_fork_outcome(outcome: &BranchOutcome, started: Instant) -> ToolExecOutcome {
    let message = outcome
        .error
        .clone()
        .unwrap_or_else(|| "The branch ended without an answer.".to_owned());

    let sentence = match fork_preview(outcome.partial_content.as_deref().unwrap_or_default()) {
        Some(preview) => format!(
            "{message} — its branch \"{}\" still holds what it produced: \"{preview}\" — read it with threadRead \"{}\" or agentResult by that id.",
            outcome.branch_id, outcome.branch_id
        ),
        None => message,
    };

    failed_outcome(THREAD_FORK_NAME, &sentence, started)
}

/// The COMPLETED delivery (`harness.ts:14846-14851`): `{branchId, threadId, content}` with
/// BOTH ids the same `branch-N` string, which doubles as the invocationId. The delivery cap
/// is the shared one: an over-cap answer is REFUSED WHOLE by [`completed_outcome`]'s budget
/// (the retained-handle sentence names the branch id — `result-budget.ts` `retainedHandleOf`),
/// while the branch record keeps the answer in full.
#[must_use]
pub fn completed_fork_outcome(outcome: &BranchOutcome, started: Instant) -> ToolExecOutcome {
    completed_outcome(
        json!({
            "branchId": outcome.branch_id,
            "threadId": outcome.branch_id,
            "content": outcome.content,
        }),
        started,
    )
}

/// The settled fork call's delivery: the envelope when the branch answered substantively,
/// the failed sentence otherwise (the host's classification already folded "produced no
/// substantive answer" into the failure arms).
#[must_use]
pub fn settlement_outcome(outcome: &BranchOutcome, started: Instant) -> ToolExecOutcome {
    if outcome.status == crate::ports::AgentRunStatus::Completed {
        completed_fork_outcome(outcome, started)
    } else {
        failed_fork_outcome(outcome, started)
    }
}

/// The cancelled-delivery FORK variant (`harness.ts:12663-12668`): a fork is the one
/// background call whose work survives its own cancellation, so the sentence names the
/// branch and points at the two doors that read it. Every other cancelled call keeps the
/// historical sentence byte for byte.
#[must_use]
pub fn cancelled_fork_sentence(call: &HarnessToolCall, branch_id: &str) -> String {
    format!(
        "Tool call \"{}\" ({}) was cancelled before it completed; its branch \"{branch_id}\" still holds what it produced — read it with threadRead \"{branch_id}\" or agentResult by that id.",
        call.name, call.id
    )
}

// ---------------------------------------------------------------------------
// THE BRANCH-WRITE REFUSAL (`harness.ts:9519-9560`)
// ---------------------------------------------------------------------------

/// The one sentence the three write doors share (`branchFamilyWriteRefusal`): `door` is the
/// wire name the caller used, and the remedy names the call that CREATES the branch — not
/// this call, which cannot change a branch that already exists.
#[must_use]
pub fn branch_family_write_refusal(claim: &BranchClaim, door: &str) -> String {
    format!(
        "A threadFork branch cannot use {door} from inside its run: \"{}\" is a private branch of \
         conversation \"{}\", so anything it sends, delegates or releases lands in that \
         conversation — which is the pollution the fork was asked to avoid. Read what you need \
         with threadRead or agentResult by the branch id, and answer in this turn. To let a \
         branch write anyway, the run that FORKS must pass allowFamilyWrites: true on that \
         threadFork call; a branch cannot grant it to itself.",
        claim.branch_id,
        claim
            .owner_thread_id
            .as_deref()
            .unwrap_or("the run that forked it")
    )
}

/// The three-condition WRITE guard (`branchWriteRefusalOf`, `harness.ts:9542-9560`): the
/// refusal when the caller IS a branch run, the fork did not opt in (`allowFamilyWrites`
/// absent is `false`), and the branch is still RUNNING. `None` is "the caller may write".
#[must_use]
pub fn branch_write_refusal(claim: Option<&BranchClaim>, door: &str) -> Option<String> {
    let claim = claim?;

    if claim.allow_family_writes || !claim.running {
        return None;
    }

    Some(branch_family_write_refusal(claim, door))
}

/// The argument parse the control arm's body reads after the schema gate (the shapes the
/// bounds refused are the gate's; this is the tolerant extraction TS's `launchThreadFork`
/// does after its own parse). Kept here so the arm and any future host door parse alike.
#[must_use]
pub fn parse_fork_arguments(arguments: &Value) -> (String, Option<String>, bool) {
    let input = arguments
        .get("input")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or_default()
        .to_owned();
    let label = normalize_branch_label(arguments.get("label").and_then(Value::as_str));
    // Strictly `=== true` (`harness.ts:14601-14603`): a string, a number or a missing key
    // gets the DEFAULT, which is the guarded behaviour.
    let allow_family_writes =
        arguments.get("allowFamilyWrites").and_then(Value::as_bool) == Some(true);

    (input, label, allow_family_writes)
}

/// The outcome vocabulary the branch record's status column speaks (`HarnessBranchStatus`,
/// `types/index.ts`): `running` plus the three terminals.
pub const BRANCH_STATUS_RUNNING: &str = "running";
pub const BRANCH_STATUS_COMPLETED: &str = "completed";
pub const BRANCH_STATUS_FAILED: &str = "failed";
pub const BRANCH_STATUS_CANCELLED: &str = "cancelled";
