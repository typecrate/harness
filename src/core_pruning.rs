//! The PURE context rules: the tool-call fingerprint, the token estimate, canonical unit
//! grouping, and the progressive-compaction prune plan.
//!
//! TypeScript origin, one section per ported helper:
//!   * `packages/underload/harness/src/core/argument-fingerprint.ts` - `argumentFingerprint`
//!     and `toolCallFingerprint`;
//!   * `src/core/context-estimate.ts` - `transcriptChars` and `estimateContextTokens` (the
//!     plain `~4 chars/token` half; the provider-anchored half lives on the host side of the
//!     seam, see [`crate::plugin`] and the note on [`estimate_context_tokens`]);
//!   * `src/core/tool-outcome.ts` - the read rule, already owned by
//!     [`contract::HarnessMessage::stored_outcome`], restated here as [`is_error_outcome`];
//!   * `src/core/context-pruning.ts` - `groupUnits`, `resolvesPrunedFailure`,
//!     `isCandidateFacts` and the policy `planContextPruning`;
//!   * `src/types/index.ts:4037` - `HarnessContextEntry`, the entry shape the policy reads,
//!     ported as [`ContextEntry`] because this crate has no `types` module.
//!
//! WHY ONE SMALL PURE MODULE, AND WHY IT IS NOT IN `src/plugins.rs`
//! ----------------------------------------------------------------
//! Every helper here is a total function of its input: no I/O, no clock, no store, no hook
//! bus. That is what lets the whole policy be pinned by a table of literal expected values
//! (see the tests at the bottom, each one captured from the TypeScript original - see
//! `Temp/w2b/pure-probe.json` in the authoring notes). The shipped compaction plugin owns the
//! TRIGGER, the SETTINGS and the WRITES; this module owns the DECISION, exactly like the
//! split in `core/context-pruning.ts`'s header ("an `annotate` mode later becomes a second
//! WRITER over the same plan rather than a second policy").
//!
//! THE THREE THINGS THAT CANNOT BE PORTED NAIVELY
//! ----------------------------------------------
//! 1. **Character weight is UTF-16 code units, not bytes and not code points.** Every TS
//!    `.length` in the estimator is a UTF-16 count, so an emoji costs 2 here too
//!    ([`utf16_len`]). Counting `chars()` would under-estimate the whole emoji-heavy class of
//!    tool output by 2x on exactly the field the token floor reads.
//! 2. **Key order is sorted UTF-16 code units.** `Object.keys(value).sort()` is UTF-16
//!    ascending, which differs from Rust's byte-wise `str` ordering ONLY for characters above
//!    the BMP ordering against U+E000..U+FFFF. [`sort_values_utf16`] compares on
//!    `encode_utf16()` so the fingerprint of one transcript cannot depend on the port.
//! 3. **The fallback preserves the raw text.** A non-object JSON value (`[1, 2]`, `null`, `3`)
//!    and anything unparseable return the TRIMMED RAW text, never a re-serialization:
//!    `[1, 2]` keeps its inner space, because rewriting it would invent a call the model never
//!    sent (`argument-fingerprint.ts`, last lines).
//!
//! TOTALITY: nothing in this module panics. `serde_json`'s parse failure is the `catch` branch
//! of the TS `try`, and the JS `trim` surface is matched deliberately (see [`trim_js`]).
//!
//! KNOWN, BOUNDED DEVIATIONS (recorded here rather than silently)
//! ---------------------------------------------------------------
//!   * A number magnitude where JS switches to exponential spelling (`>= 1e21`, `< 1e-7`)
//!     prints in full via [`crate::plugins::format_number`]. A tool argument of that size is
//!     not a fingerprint the model can produce, and the deviation only renames a key - it can
//!     never make two different calls collide.
//!   * A lone UTF-16 surrogate cannot exist in a Rust `String`, and `serde_json` rejects an
//!     unpaired surrogate in a JSON document at parse time, so the `JSON.stringify` surrogate
//!     escape has no input here.
//!

use serde_json::{Map, Value};

use crate::contract::{HarnessMessage, HarnessToolOutcome};
use crate::plugins::format_number;

// ---------------------------------------------------------------------------
// The work identity (`core/argument-fingerprint.ts`)
// ---------------------------------------------------------------------------

/// The boundary between the name and the argument text inside a call fingerprint. NUL cannot
/// appear in a registry tool name, so the split point can never be forged by argument content:
/// `('a', 'b')` and `('a\0b', '')` cannot collide the way they would with a printable separator.
const FINGERPRINT_SEPARATOR: char = '\0';

/// The canonical identity of one tool call's `arguments` text.
///
/// Sorted-key compact JSON for a JSON OBJECT; the trimmed raw text for everything else,
/// including a well-formed array (`[1, 2]` is never rewritten to `[1,2]`). Never panics: an
/// unparseable text is a fact to preserve, not an error.
#[must_use]
pub fn argument_fingerprint(raw: &str) -> String {
    // Only an object has a key order to canonicalize; `null` and arrays are `object` to
    // `typeof` but have no order, and the TS wire guard excludes them the same way
    // (`transport/openai.ts:275-279`). A parse failure is the `catch` branch of the TS `try`,
    // so both fall through to the raw-text answer below.
    if let Ok(Value::Object(fields)) = serde_json::from_str::<Value>(raw) {
        return canonical_object(&fields);
    }

    // Whitespace is the only thing the fallback normalizes - trimming cannot change meaning,
    // while re-serializing a non-object would invent a call the model never sent.
    trim_js(raw)
}

/// The match key for "the same work": tool name, NUL, argument fingerprint.
///
/// Group transcript tool calls by this value, NEVER by their ids - id reuse is refused before
/// anything executes, so a retry always arrives with a new id.
#[must_use]
pub fn tool_call_fingerprint(name: &str, args: &str) -> String {
    let mut key = String::with_capacity(name.len() + args.len() + 8);

    key.push_str(name);
    key.push(FINGERPRINT_SEPARATOR);
    key.push_str(&argument_fingerprint(args));

    key
}

/// Rebuild a parsed JSON object so every nested object serializes with sorted keys, then
/// serialize it compactly the way `JSON.stringify` does.
///
/// Arrays keep their element order (order IS data: `[{"b":1,"a":2}]` and `[{"a":2,"b":1}]` are
/// different lists), while every object inside them is canonicalized.
fn canonical_object(fields: &Map<String, Value>) -> String {
    let mut out = String::new();

    write_canonical_map(fields, &mut out);

    out
}

/// `{ "k":v, ... }` with the keys in sorted UTF-16 order, compact, no spaces.
fn write_canonical_map(fields: &Map<String, Value>, out: &mut String) {
    let mut sorted: Vec<(&String, &Value)> = fields.iter().collect();

    sort_values_utf16(&mut sorted);

    out.push('{');

    for (position, (key, value)) in sorted.iter().enumerate() {
        if position > 0 {
            out.push(',');
        }

        write_json_string(key, out);
        out.push(':');
        write_canonical_value(value, out);
    }

    out.push('}');
}

/// One value in canonical form. Numbers print with ECMAScript's `String(number)` spelling
/// (so `1e3` becomes `1000`, matching `JSON.stringify(JSON.parse('{"a":1e3}'))`).
fn write_canonical_value(value: &Value, out: &mut String) {
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(flag) => out.push_str(if *flag { "true" } else { "false" }),
        Value::String(text) => write_json_string(text, out),
        Value::Number(number) => match number.as_f64() {
            // `format_number` is this crate's ECMAScript `String(number)` (integer spelling for
            // an integral value), which is also what `JSON.stringify` prints.
            Some(float) => out.push_str(&format_number(float)),
            // A `Number` that is not an `f64` cannot exist (serde's `as_f64` covers every
            // variant), so this arm is unreachable - stated rather than panicked on.
            None => out.push_str(&number.to_string()),
        },
        Value::Array(items) => {
            out.push('[');

            for (position, item) in items.iter().enumerate() {
                if position > 0 {
                    out.push(',');
                }

                write_canonical_value(item, out);
            }

            out.push(']');
        }
        Value::Object(fields) => write_canonical_map(fields, out),
    }
}

/// `Array.prototype.sort()`'s default order: ascending UTF-16 code units, so `'A'` precedes
/// `'_'` precedes `'b'`. Total, locale-free, and identical on every host - which is the whole
/// point of a fingerprint. Rust's own `str` ordering is UTF-8 bytes, and the two differ for
/// astral characters ordered against U+E000..U+FFFF, so the comparison is stated explicitly.
fn sort_values_utf16(entries: &mut Vec<(&String, &Value)>) {
    entries.sort_by(|(left, _), (right, _)| left.encode_utf16().cmp(right.encode_utf16()));
}

/// `JSON.stringify`'s escaping of one string: the quote, the backslash, the five shortcut
/// escapes, and `\u00xx` (lower-case hex) for every other control character. Everything else -
/// including non-ASCII text and `U+2028`/`U+2029` - is emitted RAW, exactly like ECMAScript.
fn write_json_string(text: &str, out: &mut String) {
    out.push('"');

    for ch in text.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{8}' => out.push_str("\\b"),
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\u{c}' => out.push_str("\\f"),
            '\r' => out.push_str("\\r"),
            other if (other as u32) < 0x20 => {
                out.push_str(&format!("\\u{:04x}", other as u32));
            }
            other => out.push(other),
        }
    }

    out.push('"');
}

/// ECMAScript's `String.prototype.trim()`, which removes every `White_Space` code point AND
/// `U+FEFF` (the BOM), while Rust's `str::trim` does not consider `U+FEFF` whitespace. A stored
/// argument text that begins with a BOM therefore trims to the same key on both ports.
#[must_use]
pub fn trim_js(text: &str) -> String {
    text.trim_end_matches(is_js_whitespace)
        .trim_start_matches(is_js_whitespace)
        .to_owned()
}

/// The character class JS's `trim` removes: `White_Space` plus the BOM.
fn is_js_whitespace(ch: char) -> bool {
    ch == '\u{feff}' || ch.is_whitespace()
}

// ---------------------------------------------------------------------------
// The character weight (`core/context-estimate.ts`)
// ---------------------------------------------------------------------------

/// The estimator's divisor: the same `~4 characters/token` rule of thumb the UI context bar
/// uses, so a limit configured against the bar and the plugin's check agree with each other.
pub const CHARS_PER_TOKEN: usize = 4;

/// ECMAScript's `.length`: UTF-16 CODE UNITS. An emoji costs 2 here, exactly as it does in the
/// estimator this feeds, and a code-point count would under-weigh every emoji-heavy tool result.
#[must_use]
pub fn utf16_len(text: &str) -> usize {
    text.chars().map(char::len_utf16).sum()
}

/// The character weight of a whole request - every message plus the leading instruction blocks.
///
/// This is the SAME pass [`estimate_context_tokens`] divides by 4, exposed because the
/// provider-anchored estimate has to be recorded in the same unit or the delta term would
/// compare bytes with inches.
///
/// WHAT IS COUNTED: every message's `content` text; an assistant turn's tool-call NAMES and raw
/// `arguments` text; a tool result's own `name` (it rides the wire for pairing); an
/// attachment's NAME and MIME type as text only - never its bytes, because providers charge
/// media per image/page and counting the base64 would overstate the transcript by orders of
/// magnitude.
///
/// WHAT IS NEVER COUNTED: `reasoning`. It is retained for replay and is not resent.
///
/// `instructions` is a slice because an agent's instructions are an array while a caller may
/// hold one joined string; ECMAScript accepts either and sums the same characters either way.
#[must_use]
pub fn transcript_chars(messages: &[HarnessMessage], instructions: &[String]) -> usize {
    let mut chars = 0;

    for instruction in instructions {
        chars += utf16_len(instruction);
    }

    for message in messages {
        chars += message_chars(message);
    }

    chars
}

/// The character weight of ONE transcript entry.
fn message_chars(message: &HarnessMessage) -> usize {
    match message {
        HarnessMessage::System { content, .. } => utf16_len(content),
        HarnessMessage::User {
            content,
            attachments,
            ..
        } => {
            let mut total = utf16_len(content);

            for attachment in attachments {
                total += utf16_len(&attachment.name) + utf16_len(&attachment.mime);
            }

            total
        }
        HarnessMessage::Assistant {
            content,
            tool_calls,
            ..
        } => {
            let mut total = utf16_len(content);

            // Tool-call arguments are provider-visible text and the single largest payload a
            // turn can carry (a big file written through a tool call).
            for call in tool_calls {
                total += utf16_len(&call.name) + utf16_len(&call.arguments);
            }

            total
        }
        HarnessMessage::Tool {
            content,
            name,
            attachments,
            ..
        } => {
            // A tool result carries its own name on the wire (pairing), and that name costs a
            // handful of characters per call - measured, not guessed.
            let mut total = utf16_len(content) + utf16_len(name);

            for attachment in attachments {
                total += utf16_len(&attachment.name) + utf16_len(&attachment.mime);
            }

            total
        }
    }
}

/// Estimated token count of a transcript, optionally plus leading instruction text: the plain
/// `ceil(chars / 4)` heuristic on its own, which is the number the UI context bar matches.
///
/// Empty input is exactly 0, so a caller can tell "nothing to send" from a rounding artifact.
///
/// The PROVIDER-ANCHORED variant (`estimateContextTokensHybrid`) is NOT here on purpose: it
/// needs the last reported `usage.input` of the run, which is host state. The seam hands the
/// plugin that number already resolved
/// (`crate::plugin::TurnControls::estimated_tokens`), and every measurement this module makes is
/// a DIFFERENCE of the same estimator over the same instructions, so the anchor cancels out of
/// it either way.
#[must_use]
pub fn estimate_context_tokens(messages: &[HarnessMessage], instructions: &[String]) -> f64 {
    // `div_ceil` on integers is `Math.ceil(chars / 4)` exactly: no float division, so a huge
    // transcript cannot land on a value the integer path would round differently. The `u64`
    // hop is only the saturating cast (`as f64` rounds a value above `u64::MAX`, and the
    // estimator's own ceiling is `u64::MAX` tokens), and the result is the float the TS
    // `Math.ceil` division returns.
    u64::try_from(transcript_chars(messages, instructions).div_ceil(CHARS_PER_TOKEN))
        .unwrap_or(u64::MAX) as f64
}

// ---------------------------------------------------------------------------
// The outcome read (`core/tool-outcome.ts`)
// ---------------------------------------------------------------------------

/// Rule 3 of `tool-outcome.ts`: every outcome except `completed` is an error. The boolean is
/// derived, never stored - `isError` is not a persisted field, so this is the only projection
/// from one to the other.
#[must_use]
pub fn is_error_outcome(outcome: HarnessToolOutcome) -> bool {
    outcome != HarnessToolOutcome::Completed
}

/// The outcome set the contract fixes as the ONLY one that resolves anything
/// (`types/index.ts:234-251`): a `completed` answer answers the work; a `cancelled` one is
/// evidence the agent CHOSE to stop and resolves nothing.
pub const RESOLVING_OUTCOME: HarnessToolOutcome = HarnessToolOutcome::Completed;

/// The outcomes that make a unit a prune candidate: a real failure or a refusal. `completed` is
/// delivering something the model asked for, and `cancelled` is a healthy control outcome.
pub const PRUNE_CANDIDATE_OUTCOMES: [HarnessToolOutcome; 2] =
    [HarnessToolOutcome::Failed, HarnessToolOutcome::Rejected];

// ---------------------------------------------------------------------------
// Units and the prune plan (`core/context-pruning.ts`)
// ---------------------------------------------------------------------------

/// One entry of the CANONICAL transcript, as the `turn.before` context exposes it for
/// context-inclusion control (`HarnessContextEntry`, `types/index.ts:4037`).
///
/// Unlike the projected message list, this is the committed history ITSELF: an entry that is
/// disabled is still listed, because context control never DELETES a turn - it hides it from the
/// model, reversibly. A plugin that only saw the projection could not re-enable anything, since
/// the entries it would need are exactly the ones the projection left out.
#[derive(Debug, Clone, PartialEq)]
pub struct ContextEntry {
    /// Index in the agent's canonical transcript at the moment this entry list was built.
    pub index: usize,
    /// The canonical message itself - read-only by contract: an inclusion change goes through
    /// the host's `set_included`, which cascades the unit and notifies persistence.
    pub message: HarnessMessage,
    /// EFFECTIVE unit inclusion: `false` when this entry, OR ANY OTHER MEMBER of its unit, is
    /// disabled. A live view of canonical state, not a snapshot - the host answers what the
    /// transcript says NOW, so a later handler sees what an earlier hook already switched.
    pub included: bool,
}

impl ContextEntry {
    /// THE DURABLE ADDRESS (`message.messageId`, hoisted in TS): unlike the index it survives a
    /// history rewrite, a snapshot/restore, and a whole run, so a candidate named in one round
    /// can be re-resolved in a later one.
    #[must_use]
    pub fn message_id(&self) -> Option<&str> {
        self.message.message_id()
    }
}

/// Every shape a unit can have, from the point of view of the rule - an OPEN set of classes
/// rather than a boolean, because the diagnostic has to say WHY a unit was kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnitClass {
    /// Every committed result failed or was refused, and every call has an answer committed.
    Candidate,
    /// Every committed result `completed` - a live answer. Never a candidate; the class a
    /// resolver must be in.
    Answered,
    /// A call of the block has no committed result yet: in flight, or never answered.
    Unanswered,
    /// A `cancelled` result, or a block mixing healthy and failed answers: conservative keep.
    Mixed,
    /// A message that is not a tool-call block, or a tool result whose block is gone (an orphan,
    /// which has a `name` but whose `arguments` lived on the missing call). It carries no
    /// recorded work, so it is neither a candidate nor a resolver.
    Standalone,
}

/// One unit: the messages that move together, with the identity the rule needs.
#[derive(Debug, Clone, PartialEq)]
pub struct ContextUnit {
    /// The unit's LEADER: the assistant message that asked for the calls, or the standalone
    /// message itself. Its canonical index - the runtime may be given ANY member (it cascades
    /// the unit), and the leader is the readable, stable one to name.
    pub leader_index: usize,
    /// Every member's canonical index, in canonical order.
    pub members: Vec<usize>,
    pub kind: UnitClass,
    /// One fingerprint per CALL the unit made. A call with no committed result still counts here
    /// - it is what makes a unit `Unanswered` while keeping the keys a resolver must match.
    pub keys: Vec<String>,
    /// One outcome per committed RESULT, in result order.
    pub outcomes: Vec<HarnessToolOutcome>,
    /// The unit's effective inclusion, read from the leader.
    pub included: bool,
    /// The leader's durable address, when the entry carries one.
    pub leader_message_id: Option<String>,
}

/// The shape [`resolves_pruned_failure`] needs about one unit: enough to classify it and to
/// compare work, nothing else. A STRUCT rather than a `ContextUnit` so the predicate is testable
/// straight from the resolution matrix rows.
#[derive(Debug, Clone, PartialEq)]
pub struct UnitFacts {
    pub outcomes: Vec<HarnessToolOutcome>,
    pub keys: Vec<String>,
    /// Whether the unit is currently sent to the model. A resolver that is itself withheld must
    /// not be the evidence for pruning anything else: the model would then see NEITHER the
    /// failure nor the answer.
    pub included: bool,
}

impl From<&ContextUnit> for UnitFacts {
    fn from(unit: &ContextUnit) -> Self {
        Self {
            outcomes: unit.outcomes.clone(),
            keys: unit.keys.clone(),
            included: unit.included,
        }
    }
}

/// The candidate half of the predicate: every committed result is a real failure or refusal, and
/// there IS at least one committed result.
#[must_use]
pub fn is_candidate_facts(facts: &UnitFacts) -> bool {
    !facts.outcomes.is_empty()
        && facts
            .outcomes
            .iter()
            .all(|outcome| PRUNE_CANDIDATE_OUTCOMES.contains(outcome))
}

/// True when `later` answers the failed work `earlier` attempted.
///
/// Every clause is a decision, not an implementation detail: `earlier` must be an
/// all-failed/refused unit; `later` must be an all-`completed`, still-included unit with at least
/// one result; and EVERY key of `earlier` must appear in `later`, so a block that asked for two
/// things is only resolved when the retry did both. Keys compare by [`tool_call_fingerprint`], so
/// a reordered-JSON retry matches and a different `offset` does not.
#[must_use]
pub fn resolves_pruned_failure(earlier: &UnitFacts, later: &UnitFacts) -> bool {
    if !is_candidate_facts(earlier) {
        return false;
    }

    if !later.included {
        return false;
    }

    if later.outcomes.is_empty() {
        return false;
    }

    if !later
        .outcomes
        .iter()
        .all(|outcome| *outcome == RESOLVING_OUTCOME)
    {
        return false;
    }

    let answered: std::collections::HashSet<&str> = later.keys.iter().map(String::as_str).collect();

    !earlier.keys.is_empty()
        && earlier
            .keys
            .iter()
            .all(|key| answered.contains(key.as_str()))
}

/// Group the canonical transcript into units.
///
/// Two passes, because a late background result is spliced back at its ORIGINAL position while
/// the block it answers may sit far above it: collect the answer ids per assistant block first,
/// then walk the transcript once more to attach each result to the block that asked for it.
///
/// This MIRRORS the runtime's own grouping (`harness.ts transcriptUnits`) rather than importing
/// it, exactly as TS does, and for the same reason: a divergence can only change WHICH entry is
/// named and how many tokens are accounted - the write still cascades the runtime's own unit, and
/// estimating a subset of members UNDER-counts the saving, which is the conservative direction
/// for the token floor.
#[must_use]
pub fn group_units(entries: &[ContextEntry]) -> Vec<ContextUnit> {
    // toolCallId -> the index of the leader entry that asked for it. First owner wins: a duplicate
    // id is refused before anything executes, so a second claim can only be a hand-written
    // transcript, and the earliest block is the honest owner.
    let mut owners: std::collections::HashMap<&str, usize> = std::collections::HashMap::new();

    for entry in entries {
        for call_id in call_ids_of(&entry.message) {
            owners.entry(call_id).or_insert(entry.index);
        }
    }

    // Leader order is the entries' own order (a HashMap cannot reproduce it), so the leaders and
    // the standalone messages are collected as ordered lists instead.
    let mut leaders: Vec<usize> = Vec::new();
    let mut members: std::collections::HashMap<usize, Vec<usize>> =
        std::collections::HashMap::new();
    let mut standalone: Vec<usize> = Vec::new();

    for entry in entries {
        let call_ids = call_ids_of(&entry.message);

        if !call_ids.is_empty() {
            // An assistant block is its own leader, even when nothing answers it yet. The
            // VACANT test is the "first time we see this index" test, so the leader list stays
            // in the entries' own order.
            if let std::collections::hash_map::Entry::Vacant(slot) = members.entry(entry.index) {
                slot.insert(Vec::new());
                leaders.push(entry.index);
            }

            continue;
        }

        if is_tool_entry(&entry.message) {
            let owner = tool_call_id_of(&entry.message).and_then(|call_id| owners.get(call_id));

            if let Some(leader_index) = owner {
                // Every leader is registered above, so the entry exists.
                if let Some(list) = members.get_mut(leader_index) {
                    list.push(entry.index);
                }

                continue;
            }

            // An ORPHAN result (its block is gone, e.g. after a host `replaceHistory`) is a
            // standalone unit: the runtime's own grouping treats it the same way, and the
            // projection is what decides whether the provider sees it.
        }

        standalone.push(entry.index);
    }

    let lookup: std::collections::HashMap<usize, &ContextEntry> =
        entries.iter().map(|entry| (entry.index, entry)).collect();

    let mut units: Vec<ContextUnit> = Vec::new();

    // Canonical order, so a caller may reason about "later" by position. The LEADER IS A MEMBER
    // of its own unit (`context-pruning.ts:311` `classifyUnit(leader, [leader, ...members])`):
    // the write set is "the unit's members MINUS the ones already withheld", leader FIRST, so a
    // writer that means the whole unit addresses every one of them - the leader alone withholds
    // only the request, and the failed RESULT keeps riding.
    for leader_index in leaders {
        let mut member_list = members.get(&leader_index).cloned().unwrap_or_default();
        member_list.insert(0, leader_index);

        if let Some(unit) = classify_unit(leader_index, &member_list, &lookup) {
            units.push(unit);
        }
    }

    for entry_index in standalone {
        if let Some(unit) = classify_unit(entry_index, &[entry_index], &lookup) {
            units.push(unit);
        }
    }

    // A STABLE sort by leader index: `Array.prototype.sort` is stable in the original, and two
    // units can never share a leader index, so the outcome is order-deterministic either way.
    units.sort_by_key(|unit| unit.leader_index);

    units
}

/// Whether an entry is a committed tool RESULT (`message.role === 'tool'`). The contract models
/// the transcript as an enum, so the role test is a shape test.
fn is_tool_entry(message: &HarnessMessage) -> bool {
    matches!(message, HarnessMessage::Tool { .. })
}

/// The tool-call ids an assistant block asked for (every other role has none).
fn call_ids_of(message: &HarnessMessage) -> Vec<&str> {
    match message {
        HarnessMessage::Assistant { tool_calls, .. } => {
            tool_calls.iter().map(|call| call.id.as_str()).collect()
        }
        _ => Vec::new(),
    }
}

/// The `toolCallId` of a tool result.
fn tool_call_id_of(message: &HarnessMessage) -> Option<&str> {
    match message {
        HarnessMessage::Tool { tool_call_id, .. } => Some(tool_call_id.as_str()),
        _ => None,
    }
}

/// The calls a leader made, each with its fingerprint.
fn calls_of(leader: &HarnessMessage) -> Vec<(String, String)> {
    match leader {
        HarnessMessage::Assistant { tool_calls, .. } => tool_calls
            .iter()
            .map(|call| {
                (
                    call.id.clone(),
                    tool_call_fingerprint(&call.name, &call.arguments),
                )
            })
            .collect(),
        _ => Vec::new(),
    }
}

/// Classify one unit from its leader and members. THE ORDER OF THESE CHECKS IS THE RULE.
fn classify_unit(
    leader_index: usize,
    member_indices: &[usize],
    lookup: &std::collections::HashMap<usize, &ContextEntry>,
) -> Option<ContextUnit> {
    let leader = *lookup.get(&leader_index)?;

    let members: Vec<&ContextEntry> = member_indices
        .iter()
        .filter_map(|index| lookup.get(index).copied())
        .collect();

    let calls = calls_of(&leader.message);

    // Outcomes come from the committed RESULTS only, in result order, read through the contract's
    // "absent means completed" rule (`core/tool-outcome.ts` rule 2).
    let outcomes: Vec<HarnessToolOutcome> = members
        .iter()
        .filter(|member| is_tool_entry(&member.message))
        .map(|member| member.message.stored_outcome())
        .collect();

    let kind = if calls.is_empty() {
        // A standalone message (or an orphan result whose block is gone): no work of its own to
        // be superseded, so neither a candidate nor a resolver.
        UnitClass::Standalone
    } else if outcomes.len() < calls.len() {
        // At least one call of the block has no committed result yet: in flight, or never
        // answered. The rule: never touch it.
        UnitClass::Unanswered
    } else if is_candidate_facts(&UnitFacts {
        outcomes: outcomes.clone(),
        keys: calls.iter().map(|(_, key)| key.clone()).collect(),
        included: true,
    }) {
        UnitClass::Candidate
    } else if outcomes.iter().all(|outcome| *outcome == RESOLVING_OUTCOME) {
        UnitClass::Answered
    } else {
        // Anything else: a `cancelled` result, or a mix of healthy and failed answers.
        UnitClass::Mixed
    };

    Some(ContextUnit {
        leader_index,
        members: members.iter().map(|member| member.index).collect(),
        kind,
        keys: calls.iter().map(|(_, key)| key.clone()).collect(),
        outcomes,
        included: leader.included,
        leader_message_id: leader.message_id().map(str::to_owned),
    })
}

/// Units, counted from the END of the transcript, that no pass may touch; how many units ONE pass
/// may disable; and the minimum estimated tokens a pass must withhold to be worth doing.
///
/// All three arrive as plugin settings, i.e. JS numbers, so they are `f64` here and are coerced
/// the same way the original coerces them: a non-finite or negative value behaves as 0.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PruneOptions {
    pub safety_units: f64,
    pub max_units: f64,
    pub min_tokens: f64,
}

/// A unit the policy wants withheld, with everything an operator needs to audit it.
#[derive(Debug, Clone, PartialEq)]
pub struct PruneCandidate {
    /// The entry to disable, and its durable address when it has one.
    pub leader_index: usize,
    pub leader_message_id: Option<String>,
    /// Every canonical index that will stop being sent.
    pub members: Vec<usize>,
    /// The outcomes that made this unit a candidate.
    pub outcomes: Vec<HarnessToolOutcome>,
    /// The fingerprints withheld, so a reviewer can see what work left the context.
    pub keys: Vec<String>,
    /// THE SUPERSEDING UNIT: a diagnostic must name what answered.
    pub resolver_index: usize,
    pub resolver_message_id: Option<String>,
    /// Estimated tokens this unit withholds, measured with this module's estimator.
    pub tokens: f64,
}

/// The plan. An empty `candidates` means "write nothing this turn".
#[derive(Debug, Clone, PartialEq)]
pub struct PrunePlan {
    pub candidates: Vec<PruneCandidate>,
    /// Estimated tokens the whole plan withholds (0 for an empty plan).
    pub withheld_tokens: f64,
    /// Every unit the scan considered - for the diagnostic and for tests that assert what was
    /// DELIBERATELY KEPT (an unanswered failure, a cancelled block, the tail horizon).
    pub considered_units: usize,
    /// Set when candidates existed but the whole set fell under `min_tokens`. The floor rejects
    /// the WHOLE pass rather than part of it: half a batch is the cache churn the floor exists to
    /// avoid, and a partial prune of an old conversation is harder to reason about than "nothing
    /// happened this turn".
    pub below_floor: bool,
}

/// The bounded number a pass option means: non-finite or negative behaves as 0.
fn bounded(value: f64) -> f64 {
    if value.is_finite() {
        value.max(0.0)
    } else {
        0.0
    }
}

/// Estimated tokens the given canonical indices withhold, measured by REMOVING them from the
/// transcript and re-running the SAME estimator. The delta is the number the floor needs, and
/// the instructions are constant on both sides, so they cancel out of it.
#[must_use]
pub fn withheld_tokens_of(
    messages: &[HarnessMessage],
    indices: &std::collections::HashSet<usize>,
) -> f64 {
    let total = estimate_context_tokens(messages, &[]);

    let kept: Vec<HarnessMessage> = messages
        .iter()
        .enumerate()
        .filter(|(position, _)| !indices.contains(position))
        .map(|(_, message)| message.clone())
        .collect();

    (total - estimate_context_tokens(&kept, &[])).max(0.0)
}

/// THE POLICY. Pure: same entries, same options, same plan.
#[must_use]
pub fn plan_context_pruning(entries: &[ContextEntry], options: &PruneOptions) -> PrunePlan {
    let units = group_units(entries);

    // The tail horizon, in UNITS, counted from the END. `first_protected` is the index of the
    // first unit no pass may touch: 6 units with a horizon of 2 protects units 4 and 5, and a
    // horizon of 0 protects NOTHING (the comparison is `>=`, so 0 puts the boundary past the
    // last unit rather than in front of all of them).
    let safety = bounded(options.safety_units);
    let considered_units = units.len();
    // A `usize` `saturating_sub` IS the TS `Math.max(0, units.length - safety)`: the difference
    // can never go below zero here, and a `safety` larger than the unit count saturates to 0
    // ("protect everything"), exactly like the clamp.
    let first_protected = considered_units.saturating_sub(safety as usize);

    let messages: Vec<HarnessMessage> = entries.iter().map(|entry| entry.message.clone()).collect();

    // (candidate, resolver) pairs, in ascending position order.
    let mut matches: Vec<(usize, usize)> = Vec::new();

    for (index, unit) in units.iter().enumerate() {
        // Inside the tail horizon: untouchable, but still eligible to ANSWER an older failure
        // (the most recent success is the best evidence an old failure is stale), which is why
        // the horizon only filters the CANDIDATE side of the scan.
        if index >= first_protected {
            continue;
        }

        // Idempotence: an already-disabled unit is invisible to a second pass, so a repeat scan
        // produces no writes, no persistence notification and no save.
        if !unit.included {
            continue;
        }

        if unit.kind != UnitClass::Candidate {
            continue;
        }

        for later in index + 1..units.len() {
            if resolves_pruned_failure(&(&units[index]).into(), &(&units[later]).into()) {
                matches.push((index, later));
                break;
            }
        }
    }

    // The bound, applied to the OLDEST eligible matches first - the loop above is already in
    // ascending position order, and oldest-first is also the cache-friendly order: the prefix
    // that stays is the prefix the provider has already cached.
    //
    // NOTE `0` means NOTHING here (a JS `slice(0, 0)`), which is compaction's semantics. The
    // trimmer gives its own cap the opposite reading (`0` = unbounded) and applies it inside its
    // own planner, so the difference never reaches this function.
    let max_units = bounded(options.max_units);
    let selected: Vec<(usize, usize)> = matches.into_iter().take(max_units as usize).collect();

    let member_indices: std::collections::HashSet<usize> = selected
        .iter()
        .flat_map(|(unit_index, _)| units[*unit_index].members.iter().copied())
        .collect();

    let withheld_tokens = if selected.is_empty() {
        0.0
    } else {
        withheld_tokens_of(&messages, &member_indices)
    };

    let min_tokens = bounded(options.min_tokens);

    let candidates: Vec<PruneCandidate> = selected
        .iter()
        .map(|(unit_index, resolver_index)| {
            let unit = &units[*unit_index];
            let resolver = &units[*resolver_index];

            let unit_indices: std::collections::HashSet<usize> =
                unit.members.iter().copied().collect();

            PruneCandidate {
                leader_index: unit.leader_index,
                leader_message_id: unit.leader_message_id.clone(),
                members: unit.members.clone(),
                outcomes: unit.outcomes.clone(),
                keys: unit.keys.clone(),
                resolver_index: resolver.leader_index,
                resolver_message_id: resolver.leader_message_id.clone(),
                // The per-unit number for the diagnostic: the same estimator, this unit's members
                // only. It is the sum of a subset, so the plan's total (which removes the whole
                // set at once) is the authoritative saving.
                tokens: withheld_tokens_of(&messages, &unit_indices),
            }
        })
        .collect();

    if !candidates.is_empty() && withheld_tokens < min_tokens {
        return PrunePlan {
            candidates: Vec::new(),
            withheld_tokens,
            considered_units,
            below_floor: true,
        };
    }

    PrunePlan {
        candidates,
        withheld_tokens,
        considered_units,
        below_floor: false,
    }
}

// ---------------------------------------------------------------------------
// THE COMPACTION PROTOCOL STRINGS (`context-compaction.plugin.ts:597-624`)
// ---------------------------------------------------------------------------

/// The marker every compaction-written entry leads with. The FIRST LINE is the protocol: the
/// retention scan finds its own instruction by this prefix, so rewording a body is safe and
/// changing the marker is not (`:597-612`). The catalogue's `systemPrompt` starts with the same
/// string, which is why `plan_summarize_request` takes the instruction as a parameter instead of
/// importing the catalogue here.
pub const COMPACTION_MARKER: &str = "[context compaction]";

/// The turn that restarts the conversation once the range is disabled (`CONTINUATION_NUDGE`,
/// `:624`). It is SENT through the thread-send path, never returned from a hook; the text names
/// the summary as the source of the next step. It shares the marker prefix with the instruction,
/// so the retention anchor scan must tell the two apart by EXACT equality (see
/// [`plan_compaction_retention`]).
pub const CONTINUATION_NUDGE: &str = "[context compaction] Your context was just compacted; your \
 summary above states the objective, the active work and where you left off, and the next move. \
 Continue your current task now.";

/// True when the entry IS the committed compaction instruction (`isInstructionMessage`, `:1198`):
/// a `user` entry whose content starts with the marker.
fn is_instruction_message(message: &HarnessMessage) -> bool {
    match message {
        HarnessMessage::User { content, .. } => content.starts_with(COMPACTION_MARKER),
        _ => false,
    }
}

/// True when the entry IS the continuation nudge (`isContinuationNudge`, `:1240-1242`): EXACT
/// equality with [`CONTINUATION_NUDGE`], because the nudge shares the instruction's marker prefix
/// and anchoring on it would withhold the very instruction and summary this pass produced.
fn is_continuation_nudge(message: &HarnessMessage) -> bool {
    match message {
        HarnessMessage::User { content, .. } => content == CONTINUATION_NUDGE,
        _ => false,
    }
}

/// True for the compaction ANSWER (`isAnswerMessage`, `:1209-1211`): a tool-free assistant turn.
/// The same test the plugin's `turn.after` uses, so the two cannot disagree about which turn ended
/// a compaction.
#[must_use]
pub fn is_compaction_answer(message: &HarnessMessage) -> bool {
    matches!(message, HarnessMessage::Assistant { tool_calls, .. } if tool_calls.is_empty())
}

/// The disable rule BOTH finalize paths share (`planCompactionRetention`, `:1805-1856`):
/// everything before the instruction goes (the summary replaced it), everything strictly between
/// the instruction and the final answer goes too (the turns a disobedient model spent after the
/// instruction), and the instruction plus the answer plus anything after is the retained head.
/// A `system` entry is never disabled - a host that seeded one stated a standing instruction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetentionPlan {
    /// The committed instruction entry, or -1 when the list carries none (a rolled-back or
    /// host-edited transcript - there is nothing to disable then).
    pub instruction_index: i64,
    /// The compaction ANSWER - the last tool-free assistant entry after the instruction - or -1
    /// when the list stops before one.
    pub answer_index: i64,
    /// Every entry to withhold: the history the summary replaced, and the intermediate turns
    /// between the instruction and the answer. System entries and the instruction itself are
    /// never in here.
    pub disabled: Vec<usize>,
}

/// The retention range of one transcript. LAST marker match wins (a transcript that still carries
/// an older, already-compacted instruction resolves against the one THIS pass committed), and the
/// anchor scan skips a continuation nudge (it shares the marker; anchoring on it would disable the
/// pass's own instruction and answer - defect F1, `:1224-1238`).
#[must_use]
pub fn plan_compaction_retention(messages: &[HarnessMessage]) -> RetentionPlan {
    let mut instruction_index: i64 = -1;

    for index in (0..messages.len()).rev() {
        let message = &messages[index];

        if is_instruction_message(message) && !is_continuation_nudge(message) {
            instruction_index = index as i64;
            break;
        }
    }

    if instruction_index == -1 {
        return RetentionPlan {
            instruction_index: -1,
            answer_index: -1,
            disabled: Vec::new(),
        };
    }

    let instruction = instruction_index as usize;
    let mut answer_index: i64 = -1;

    for index in ((instruction + 1)..messages.len()).rev() {
        if is_compaction_answer(&messages[index]) {
            answer_index = index as i64;
            break;
        }
    }

    let disabled: Vec<usize> = (0..messages.len())
        .filter(|index| {
            if matches!(messages[*index], HarnessMessage::System { .. }) || *index == instruction {
                return false;
            }

            if *index < instruction {
                return true;
            }

            answer_index != -1 && (*index as i64) < answer_index
        })
        .collect();

    RetentionPlan {
        instruction_index,
        answer_index,
        disabled,
    }
}

// ---------------------------------------------------------------------------
// THE INTERNAL-AGENT SKIP (`isInternalAgent`, `:752-768`)
// ---------------------------------------------------------------------------

/// Agents this plugin never compacts: the delegated condenser itself (`summarizer`), the reserved
/// namespaces for plugin-created internal agents, and any name fragment that reads as compaction
/// plumbing. Case-insensitive, because agent names come from user configuration.
const INTERNAL_AGENT_NAMES: [&str; 1] = ["summarizer"];
const INTERNAL_AGENT_MARKERS: [&str; 2] = ["summariz", "compact"];
const INTERNAL_AGENT_PREFIXES: [&str; 2] = ["underload:", "plugin:"];

#[must_use]
pub fn is_internal_agent(agent: &str) -> bool {
    let name = agent.trim().to_lowercase();

    if name.is_empty() {
        return false;
    }

    if INTERNAL_AGENT_NAMES.contains(&name.as_str()) {
        return true;
    }

    if INTERNAL_AGENT_PREFIXES
        .iter()
        .any(|prefix| name.starts_with(prefix))
    {
        return true;
    }

    INTERNAL_AGENT_MARKERS
        .iter()
        .any(|marker| name.contains(marker))
}

// ---------------------------------------------------------------------------
// THE TRIGGER MATH (`resolveContextTrigger` + `resolveContextHeadroom`, R4/X2)
// ---------------------------------------------------------------------------

/// The re-trigger margin, as a fraction of the EFFECTIVE limit (`REGROWTH_RATIO`, `:640`): 5% is
/// deliberately coarse - the estimate is a ~4 chars/token rule of thumb, so a margin measured in
/// single tokens would be estimator noise rather than real growth.
pub const REGROWTH_RATIO: f64 = 0.05;

/// The headroom buffer's floor (`HEADROOM_MIN_TOKENS`, `:690`): a summary, the continuation nudge,
/// one fresh turn and the estimate's own error. Below this, "headroom" is a rounding artifact.
pub const HEADROOM_MIN_TOKENS: f64 = 16_000.0;

/// The headroom buffer's ceiling, as a fraction of the binding ceiling (`HEADROOM_MAX_RATIO`,
/// `:698`): a buffer may never eat more than half of the window it guards, which is what keeps a
/// small declared window from collapsing to compact-on-every-turn.
pub const HEADROOM_MAX_RATIO: f64 = 0.5;

/// The declared headroom default (`HEADROOM_RATIO_DEFAULT`, `:687`), written beside the catalogue
/// row's `default` exactly like every other duplicated descriptor number.
pub const HEADROOM_RATIO_DEFAULT: f64 = 0.15;

/// One model's declared facts (`HarnessContextModelLimits`, `:781-786`). `limit` is an OPERATOR
/// choice that replaces `contextLimit` for this model; `window` is a FACT about the model that caps
/// whatever limit is in force.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ModelLimits {
    pub limit: Option<f64>,
    pub window: Option<f64>,
}

/// A positive, finite, whole token count - the only shape worth keeping from a hand-typed
/// settings field (`positiveTokens`, `:806-814`).
fn positive_tokens(value: &serde_json::Value) -> Option<f64> {
    let number = value.as_f64()?;

    if !number.is_finite() || number <= 0.0 {
        return None;
    }

    Some(number.floor())
}

/// Parses the `modelLimits` setting into a validated map (`parseModelLimits`, `:817-861`). NEVER
/// fails: broken JSON, a non-object value, a non-positive entry - all degrade to "this entry says
/// nothing", never "compaction is broken". Keys are TRIMMED (provider ids are exact lookups); an
/// entry that states neither fact is dropped rather than stored empty.
#[must_use]
pub fn parse_model_limits(raw: &str) -> std::collections::BTreeMap<String, ModelLimits> {
    let mut result = std::collections::BTreeMap::new();

    let Ok(parsed) = serde_json::from_str::<serde_json::Value>(raw) else {
        return result;
    };

    let Some(fields) = parsed.as_object() else {
        return result;
    };

    for (key, value) in fields {
        let id = trim_js(key);

        if id.is_empty() {
            continue;
        }

        let Some(entry) = value.as_object() else {
            continue;
        };

        let limit = entry.get("limit").and_then(positive_tokens);
        let window = entry.get("window").and_then(positive_tokens);

        if limit.is_none() && window.is_none() {
            continue;
        }

        result.insert(id, ModelLimits { limit, window });
    }

    result
}

/// The headroom buffer (`resolveContextHeadroom`, `:868-901`). EVERY unusable input answers `0` -
/// "fire at the ceiling" - which is what `headroomRatio: 0` restores on purpose. The buffer guards
/// EVERY binding ceiling since X2 (F3), declared window or operator budget alike.
#[must_use]
pub fn resolve_context_headroom(ceiling: f64, ratio: Option<f64>, min_tokens: Option<f64>) -> f64 {
    let ratio = ratio.unwrap_or(HEADROOM_RATIO_DEFAULT);

    if !ratio.is_finite() || ratio <= 0.0 {
        return 0.0;
    }

    let ceiling = if ceiling.is_finite() && ceiling > 1.0 {
        ceiling.floor()
    } else {
        0.0
    };

    if ceiling <= 1.0 {
        return 0.0;
    }

    let buffer_floor = match min_tokens {
        Some(value) if value.is_finite() && value >= 0.0 => value.floor(),
        _ => HEADROOM_MIN_TOKENS,
    };

    // The ratio wants at least `buffer_floor`; the cap keeps a small window's buffer from becoming
    // the new bug (never more than half of itself, never the whole of it).
    let wanted = buffer_floor.max((ceiling * ratio).floor());
    let cap = (ceiling * HEADROOM_MAX_RATIO).floor().min(ceiling - 1.0);

    wanted.max(0.0).min(cap).max(0.0)
}

/// The full answer for one turn (`HarnessContextTrigger`, `:792-801`): the resolved ceiling, the
/// window that capped it when one was declared, and the EFFECTIVE limit - the one number the
/// estimate is compared against.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ContextTrigger {
    /// `modelLimits[model].limit ?? contextLimit`.
    pub limit: f64,
    /// Present only when a usable window was declared for this model.
    pub window: Option<f64>,
    /// `max(1, floor(min(limit, window)) - headroom)` - the number the estimate is compared to.
    pub effective: f64,
}

/// Resolves the number this turn's estimate is compared against (`resolveContextTrigger`,
/// `:904-962`). An unknown model degrades to the global limit instead of guessing; the window CAPS
/// the ceiling and never raises it; the headroom buffer sits below EVERY binding ceiling.
#[must_use]
pub fn resolve_context_trigger(
    context_limit: f64,
    model_limits: &std::collections::BTreeMap<String, ModelLimits>,
    model_id: Option<&str>,
    headroom_ratio: Option<f64>,
) -> ContextTrigger {
    // An OWN-key lookup, not a bare index: a model id like `constructor` would otherwise hit the
    // prototype chain in TS; a BTreeMap lookup is exact by construction.
    let entry = model_id.and_then(|id| model_limits.get(id));

    let limit = entry
        .and_then(|limits| limits.limit)
        .unwrap_or(context_limit);
    let window = entry.and_then(|limits| limits.window);

    let resolved = match window {
        Some(window) => limit.min(window),
        None => limit,
    };

    let headroom = resolve_context_headroom(resolved.floor(), headroom_ratio, None);
    let effective = (resolved.floor() - headroom).max(1.0);

    ContextTrigger {
        limit,
        window,
        effective,
    }
}

// ---------------------------------------------------------------------------
// THE PROVIDER-ANCHORED ESTIMATE (`context-estimate.ts`, T5.4)
// ---------------------------------------------------------------------------

/// The low-side sanity floor, as a multiple of the bytes/4 guess (`ANCHOR_MINIMUM_RATIO`, `:673`):
/// a reported count far BELOW the guess is not this text's prompt size at all, and anchoring on it
/// would under-state the context.
pub const ANCHOR_MINIMUM_RATIO: f64 = 4.0;

/// The safety margin on the anchored GROWTH term (`ANCHOR_GROWTH_MARGIN`, `:700`): the measured
/// 1.166x residual between what the estimator priced and what the provider billed, applied ONLY
/// to text that arrived after the anchored request.
pub const ANCHOR_GROWTH_MARGIN: f64 = 0.166;

/// A provider-reported token count for a KNOWN prefix of this conversation
/// (`ContextTokenAnchor`, `:645-648`). `chars` is [`transcript_chars`] of exactly the transcript
/// that was sent with the request `tokens` reports.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ContextTokenAnchor {
    /// `HarnessUsage.input`: prompt tokens for the request, INCLUDING a replayed cache prefix.
    pub tokens: f64,
    /// The `transcript_chars()` weight of that request's transcript.
    pub chars: f64,
}

/// Turns one reported `usage.input` into an anchor (`anchorFromUsage`, `:712-728`). `None` (keep
/// the heuristic) for a non-finite or non-positive count, or one implausibly BELOW the bytes/4
/// guess for the text. A zero-char prefix has no heuristic to be sane against and is kept.
#[must_use]
pub fn anchor_from_usage(input_tokens: f64, request_chars: f64) -> Option<ContextTokenAnchor> {
    if !input_tokens.is_finite() || input_tokens <= 0.0 {
        return None;
    }

    let chars = if request_chars.is_finite() && request_chars > 0.0 {
        request_chars.floor()
    } else {
        0.0
    };

    let heuristic = (chars / CHARS_PER_TOKEN as f64).ceil();

    if heuristic > 0.0 && input_tokens * ANCHOR_MINIMUM_RATIO < heuristic {
        return None;
    }

    Some(ContextTokenAnchor {
        tokens: input_tokens,
        chars,
    })
}

/// The hybrid estimate (`estimateContextTokensHybrid`, `:741-841`): the anchor's real count plus
/// the text that arrived since, priced at bytes/4 and multiplied by the measured safety margin.
/// With no anchor it is byte-for-byte [`estimate_context_tokens`], so a first turn, a usage-blind
/// provider and a host that never wires the anchor all keep the published number.
///
/// DEVIATION, stated: the TS options bag's `toolSchemaChars` / `requestOverheadChars` allowances
/// and the `includeAttachmentBytes` media term have no input here - this crate's
/// [`transcript_chars`] never counts attachment bytes (see its header), so `media` is 0 and the
/// constant allowances ride no call site. The anchored leg's currency is therefore the crate's own
/// plain weight on both sides of the delta, which is the alignment the TS comment demands.
#[must_use]
pub fn estimate_context_tokens_anchored(
    messages: &[HarnessMessage],
    instructions: &[String],
    anchor: Option<&ContextTokenAnchor>,
) -> f64 {
    let weight = transcript_chars(messages, instructions) as f64;

    let Some(anchor) = anchor.filter(|anchor| anchor.tokens.is_finite() && anchor.tokens > 0.0)
    else {
        return (weight / CHARS_PER_TOKEN as f64).ceil();
    };

    let base = if anchor.chars.is_finite() && anchor.chars > 0.0 {
        anchor.chars.floor()
    } else {
        0.0
    };

    // A NEGATIVE delta (a withheld unit, an edited message) is NOT growth: the margin is not
    // applied to it, and `ceil` rounds a negative toward zero - the shrink is discounted rather
    // than exaggerated, the conservative direction for a figure a pruning policy measures with.
    let delta = weight - base;
    let growth = if delta >= 0.0 {
        (delta * (1.0 + ANCHOR_GROWTH_MARGIN) / CHARS_PER_TOKEN as f64).ceil()
    } else {
        (delta / CHARS_PER_TOKEN as f64).ceil()
    };

    let anchored = (anchor.tokens.trunc() + growth).max(0.0);

    // THE SANITY CLAMP: never below `plain / ANCHOR_MINIMUM_RATIO`, the same 16-bytes-per-token
    // boundary the anchor was admitted at.
    let plain = (weight / CHARS_PER_TOKEN as f64).ceil();

    (plain / ANCHOR_MINIMUM_RATIO).ceil().max(anchored)
}

// ---------------------------------------------------------------------------
// THE OVERFLOW DETECTION (`provider-timeouts.ts` + the plugin's run.failed rule)
// ---------------------------------------------------------------------------

/// The machine code the transport puts on a size refusal (`CONTEXT_OVERFLOW_CODE`,
/// `provider-timeouts.ts:434`), spelled here as a literal on purpose: the plugin is a leaf and the
/// code has been stable since issue 0004.
pub const CONTEXT_OVERFLOW_CODE: &str = "context-overflow";

/// The phrase list `isContextOverflowWording` matches (`provider-timeouts.ts:453-462`), reduced to
/// its collapsed-space lower-case forms: the original regexes allow optional `[_ -]` separators,
/// so normalizing runs of separators to ONE space and substring-testing is the same decision on
/// every phrasing a real endpoint emits. DEVIATION, bounded: a separator-free spelling
/// ("inputtoolong") matches the TS regex and misses this one; no real provider writes it.
const OVERFLOW_PHRASES: [&str; 12] = [
    "maximum context length",
    "context length exceeded",
    "context window",
    "prompt is too long",
    "input is too long",
    "input too long",
    "input was too long",
    "too many tokens",
    "token limit exceeded",
    "request too large",
    "payload too large",
    "body too large",
];

/// Does this text say "too long"? (`isContextOverflowWording`, `:470-471`.)
fn overflow_wording(detail: &str) -> bool {
    let lowered = detail.to_lowercase();
    let mut collapsed = String::with_capacity(lowered.len());
    let mut in_separator = false;

    for ch in lowered.chars() {
        if matches!(ch, '_' | '-' | ' ') {
            in_separator = true;
            continue;
        }

        if in_separator && !collapsed.is_empty() {
            collapsed.push(' ');
        }

        in_separator = false;
        collapsed.push(ch);
    }

    OVERFLOW_PHRASES
        .iter()
        .any(|phrase| collapsed.contains(phrase))
}

/// Is this run-failure text a context-length refusal? The plugin's own two-source rule
/// (`:3091-3099`) plus THIS CRATE's transport shape: the reference transport wraps a 400/413 size
/// refusal in a `context-overflow:`-leading message, and this crate's [`crate::transport`] does
/// not, so a refusal arrives as the bare `HTTP {status}: {detail}` sentence - the same
/// `isContextOverflowSignal` decision (`provider-timeouts.ts:496-502`) read off that shape: 413
/// always, 400 on the wording, nothing else whatever it quotes.
#[must_use]
pub fn is_context_overflow_error(text: &str) -> bool {
    if text.starts_with(&format!("{CONTEXT_OVERFLOW_CODE}:")) {
        return true;
    }

    let Some(rest) = text.strip_prefix("HTTP ") else {
        return false;
    };

    let Some((status, detail)) = rest.split_once(": ") else {
        return false;
    };

    let Ok(status) = status.parse::<u16>() else {
        return false;
    };

    status == 413 || (status == 400 && overflow_wording(detail))
}

// ---------------------------------------------------------------------------
// THE SHRINK LADDER (`planCompactionRequest`, `:1637-1780`) and the request floor
// ---------------------------------------------------------------------------

/// The shrink ladder (`SHRINK_LADDER`, `:717`): each rung is the fraction of the REMOVABLE
/// transcript a summarize request is cut to, in the order the rungs are tried. Strictly
/// decreasing, every value < 1, so a rung request is always smaller than the request that was
/// refused; after four refusals the problem is not the transcript and the pass stops.
pub const SHRINK_LADDER: [f64; 4] = [0.85, 0.7, 0.5, 0.35];

/// How many entries at the END of the request the shrink never touches (`SHRINK_KEEP_TAIL`,
/// `:729`): on the shipped path "the turn the model is answering" and "the compaction instruction"
/// - the pair that makes the request the request.
pub const SHRINK_KEEP_TAIL: usize = 2;

/// The per-entry text budget once the shrink reaches pass A (`SHRINK_CLIP_CHARS`, `:740`): 240
/// characters is a deliberate blunt instrument - "what this turn was about" legible, payload gone.
pub const SHRINK_CLIP_CHARS: usize = 240;

/// The digest entry the shrink prepends when it drops whole units (`SHRINK_DIGEST_MARKER`,
/// `:738`): its marker deliberately does NOT start with [`COMPACTION_MARKER`], because the
/// retention scan looks for exactly one anchor and this entry is REQUEST-ONLY.
pub const SHRINK_DIGEST_MARKER: &str = "[context compaction digest]";

/// The shrunk request (`HarnessCompactionShrink`, `:1456-1476`).
#[derive(Debug, Clone, PartialEq)]
pub struct ShrinkPlan {
    /// THE REQUEST to send: never larger than what came in.
    pub messages: Vec<HarnessMessage>,
    /// Pairable units step B removed (0 when clipping alone was enough).
    pub dropped: usize,
    /// Head entries step A rewrote.
    pub clipped: usize,
    /// THE BILLED SIZE of the request being sent: the caller's floor plus the estimate of
    /// `messages` - the figure `target_tokens` is compared against, one currency on both sides.
    pub tokens: f64,
}

/// The first `budget` UTF-16 code units of `text`, cut at a char boundary (`clipPrefix` +
/// `pairSafeCut`, `util/unicode.ts:179-180`). A Rust `String` cannot hold a lone surrogate, so the
/// pair-safety back-off the TS original needs is the char boundary itself.
fn clip_js_units(text: &str, budget: usize) -> &str {
    let mut units = 0usize;

    for (index, ch) in text.char_indices() {
        let len = ch.len_utf16();

        if units + len > budget {
            return &text[..index];
        }

        units += len;
    }

    text
}

/// One entry's text, cut to the budget with a marker the model can read (`clipShrinkText`,
/// `:1409-1424`). Rust `content` is always a string, so the odd-restored-shape passthrough has no
/// input here.
fn clip_shrink_text(text: &str, budget: usize) -> String {
    let cut = clip_js_units(text, budget);

    if cut.len() == text.len() {
        return text.to_owned();
    }

    format!("{cut}\u{2026} [truncated by compaction]")
}

/// The exclusive end of the PAIRABLE block starting at `index` (`shrinkUnitEnd`, `:1443-1465`):
/// an assistant turn that asked for tool calls plus every `tool` entry that answers one of them,
/// strictly contiguous.
fn shrink_unit_end(messages: &[HarnessMessage], index: usize) -> usize {
    let HarnessMessage::Assistant { tool_calls, .. } = &messages[index] else {
        return index + 1;
    };

    if tool_calls.is_empty() {
        return index + 1;
    }

    let ids: std::collections::HashSet<&str> =
        tool_calls.iter().map(|call| call.id.as_str()).collect();

    let mut end = index + 1;

    while end < messages.len() {
        match &messages[end] {
            HarnessMessage::Tool { tool_call_id, .. } if ids.contains(tool_call_id.as_str()) => {
                end += 1;
            }
            _ => break,
        }
    }

    end
}

/// One clipped head entry (`clipShrinkEntry`, `:1478-1500`): text cut, replayed thinking dropped,
/// tool-call `arguments` cut. `name` and the call ids stay: pairing is the one thing a
/// request-only rewrite may never break.
fn clip_shrink_entry(entry: &HarnessMessage, budget: usize) -> HarnessMessage {
    match entry {
        HarnessMessage::System {
            content,
            included,
            message_id,
        } => HarnessMessage::System {
            content: clip_shrink_text(content, budget),
            included: *included,
            message_id: message_id.clone(),
        },
        HarnessMessage::User {
            content,
            attachments,
            included,
            message_id,
        } => HarnessMessage::User {
            content: clip_shrink_text(content, budget),
            attachments: attachments.clone(),
            included: *included,
            message_id: message_id.clone(),
        },
        HarnessMessage::Assistant {
            content,
            tool_calls,
            reasoning: _,
            included,
            reasoning_included,
            message_id,
        } => HarnessMessage::Assistant {
            content: clip_shrink_text(content, budget),
            tool_calls: tool_calls
                .iter()
                .map(|call| crate::contract::HarnessToolCall {
                    id: call.id.clone(),
                    name: call.name.clone(),
                    arguments: clip_shrink_text(&call.arguments, budget),
                })
                .collect(),
            // THE REPLAYED THINKING IS THE SINGLE LARGEST REPLAYED PAYLOAD and the model cannot
            // use it under a size refusal, so it goes.
            reasoning: None,
            included: *included,
            reasoning_included: *reasoning_included,
            message_id: message_id.clone(),
        },
        HarnessMessage::Tool {
            content,
            tool_call_id,
            name,
            attachments,
            outcome,
            included,
            message_id,
        } => HarnessMessage::Tool {
            content: clip_shrink_text(content, budget),
            tool_call_id: tool_call_id.clone(),
            name: name.clone(),
            attachments: attachments.clone(),
            outcome: *outcome,
            included: *included,
            message_id: message_id.clone(),
        },
    }
}

/// THE FLOOR of the request the summarize pass is about to send (`measureRequestFloor`, `:1550`):
/// the part of its billed size the transcript pass cannot remove, in one currency. THIS CRATE's
/// estimator never counts attachment bytes, so the media correction X2 (F1) needed collapses to
/// `max(0, tokens - estimate(messages))` - stated here rather than silently.
#[must_use]
pub fn measure_request_floor(messages: &[HarnessMessage], tokens: f64) -> f64 {
    let tokens = if tokens.is_finite() && tokens != 0.0 {
        tokens
    } else {
        0.0
    };

    (tokens - estimate_context_tokens(messages, &[])).max(0.0)
}

/// THE WHOLE SHRINK DECISION OF ONE SUMMARIZE PASS (`planSummarizeRequest`, `:1589-1620`): the
/// projection plus the instruction, the floor, the shrink plan when a target was named, and the
/// ADOPTED request - the plan's messages only when strictly smaller than the ordinary request,
/// measured with the same measurer on both sides.
#[derive(Debug, Clone, PartialEq)]
pub struct SummarizePlan {
    /// The projection plus the compaction instruction - the request an UNSHRUNK pass sends.
    pub request: Vec<HarnessMessage>,
    /// The irreducible part of this request's billed figure.
    pub floor: f64,
    /// The whole unshrunk request's transcript weight.
    pub full: f64,
    /// The shrink, or `None` for an ordinary (non-emergency) pass.
    pub plan: Option<ShrinkPlan>,
    /// THE REQUEST THIS PASS SENDS.
    pub sent: Vec<HarnessMessage>,
    /// THE BILLED FIGURE of `sent`, in the same currency as `tokens` and the rung target.
    pub sent_tokens: f64,
}

/// Builds the summarize decision. `instruction` is the catalogue's committed prompt (the caller
/// owns the catalogue read, so this module stays free of it); `shrink_to` is the rung budget or
/// `None` for the ordinary pass.
#[must_use]
pub fn plan_summarize_request(
    messages: &[HarnessMessage],
    tokens: f64,
    shrink_to: Option<f64>,
    instruction: &str,
) -> SummarizePlan {
    let floor = measure_request_floor(messages, tokens);

    let mut request = messages.to_vec();
    request.push(HarnessMessage::User {
        content: instruction.to_owned(),
        attachments: Vec::new(),
        included: None,
        message_id: None,
    });

    let plan =
        shrink_to.map(|target| plan_compaction_request(&request, target, SHRINK_KEEP_TAIL, floor));

    let full = estimate_context_tokens(&request, &[]);
    let shrunk = plan.as_ref().is_some_and(|plan| plan.tokens < floor + full);

    // THE ACCEPTANCE rule, made explicit: the plan is adopted only when it is strictly smaller
    // than the request that would otherwise go out, measured with the same measurer on both
    // sides (`floor + body`, one currency). Computed BEFORE the struct literal moves the fields.
    let sent = match (&plan, shrunk) {
        (Some(plan), true) => plan.messages.clone(),
        _ => request.clone(),
    };

    let sent_tokens = match (&plan, shrunk) {
        (Some(plan), true) => plan.tokens,
        _ => floor + full,
    };

    SummarizePlan {
        request,
        floor,
        full,
        plan,
        sent,
        sent_tokens,
    }
}

/// THE SHRINK PLANNER (`planCompactionRequest`, `:1637-1780`), request-only and total.
///
/// THE LADDER, in order, each step measured before the next: A. CLIP every head entry to
/// [`SHRINK_CLIP_CHARS`], drop its replayed reasoning, clip each tool call's arguments; B. DROP
/// whole pairable units from the oldest end of the head, replaced by ONE user digest entry. The
/// last `keep_tail` entries are never touched by either step; a leading run of `system` entries is
/// never clipped or dropped. Every compared figure is `floor + body` - the size the provider
/// bills - so a target is one currency with the rung budget.
#[must_use]
pub fn plan_compaction_request(
    messages: &[HarnessMessage],
    target_tokens: f64,
    keep_tail: usize,
    floor_tokens: f64,
) -> ShrinkPlan {
    // Normalised ONCE: a non-finite or negative floor is "no floor".
    let floor = if floor_tokens.is_finite() && floor_tokens > 0.0 {
        floor_tokens.floor()
    } else {
        0.0
    };

    // THE one measurer: `floor + body`, the size the provider bills.
    let billed = |list: &[HarnessMessage]| floor + estimate_context_tokens(list, &[]);

    let full = messages.to_vec();
    let start = billed(&full);

    // Nothing to do - the ladder's first rung is already roomy enough.
    let target = if target_tokens.is_finite() && target_tokens > 0.0 {
        target_tokens.floor()
    } else {
        1.0
    };

    if start <= target {
        return ShrinkPlan {
            messages: full,
            dropped: 0,
            clipped: 0,
            tokens: start,
        };
    }

    let tail_size = keep_tail.min(full.len());
    let split = full.len() - tail_size;

    // ── Pass A: clip the head's payload, keep every entry ───────────────────────────────
    //
    // A LEADING `system` ENTRY IS NEVER CLIPPED (`:1683-1694`): clipping is strictly worse than
    // dropping - the entry survives with the marker plus a cut, silently REPLACING a standing
    // instruction the host stated.
    let mut keep_leading = 0usize;

    while keep_leading < split && matches!(full[keep_leading], HarnessMessage::System { .. }) {
        keep_leading += 1;
    }

    let mut clipped = 0usize;
    let head: Vec<HarnessMessage> = full[..split]
        .iter()
        .enumerate()
        .map(|(index, entry)| {
            if index < keep_leading {
                return entry.clone();
            }

            let next = clip_shrink_entry(entry, SHRINK_CLIP_CHARS);

            // Counted only when the rewrite actually removed characters. Body-only on purpose:
            // the floor is the same on both sides of this comparison.
            if estimate_context_tokens(std::slice::from_ref(&next), &[])
                < estimate_context_tokens(std::slice::from_ref(entry), &[])
            {
                clipped += 1;
            }

            next
        })
        .collect();

    let tail = &full[split..];
    let joined = [head.clone(), tail.to_vec()].concat();
    let mut tokens = billed(&joined);

    if tokens <= target {
        return ShrinkPlan {
            messages: joined,
            dropped: 0,
            clipped,
            tokens,
        };
    }

    // ── Pass B: drop the oldest pairable units, oldest first ────────────────────────────
    let mut leading: Vec<HarnessMessage> = Vec::new();
    let mut cursor = 0usize;

    while cursor < head.len() && matches!(head[cursor], HarnessMessage::System { .. }) {
        leading.push(head[cursor].clone());
        cursor += 1;
    }

    let mut excerpts: Vec<String> = Vec::new();
    let mut dropped = 0usize;

    // The digest costs characters too, so it is measured INSIDE the loop. A plain function (not a
    // closure) because the loop mutates `dropped` and `excerpts` between builds.
    fn build(
        head: &[HarnessMessage],
        leading: &[HarnessMessage],
        tail: &[HarnessMessage],
        excerpts: &[String],
        dropped: usize,
        from: usize,
    ) -> Vec<HarnessMessage> {
        let kept = &head[from..];

        if dropped == 0 || from == 0 {
            let mut list = leading.to_vec();
            list.extend_from_slice(kept);
            list.extend_from_slice(tail);

            return list;
        }

        let excerpts_of = match excerpts.len() {
            0 => String::new(),
            1 => format!(" Oldest removed: {}", excerpts[0]),
            _ => format!(
                " Oldest removed: {} | Most recent removed: {}",
                excerpts[0],
                excerpts[excerpts.len() - 1]
            ),
        };

        let mut list = leading.to_vec();
        list.push(HarnessMessage::User {
            content: format!(
                "{SHRINK_DIGEST_MARKER} The harness removed {dropped} earlier {} from this request \
                 without a model to summarize them, because the request itself did not fit the \
                 context window. The removed turns are still on the record; they are simply not \
                 being sent.{excerpts_of}",
                if dropped == 1 { "turn" } else { "turns" }
            ),
            attachments: Vec::new(),
            included: None,
            message_id: None,
        });
        list.extend_from_slice(kept);
        list.extend_from_slice(tail);

        list
    }

    let mut queue = build(&head, &leading, tail, &excerpts, dropped, cursor);
    tokens = billed(&queue);

    while tokens > target && cursor < head.len() {
        let unit_end = shrink_unit_end(&head, cursor);

        // Excerpts for the digest: the entry's own text, cut to the same budget the clip used.
        for entry in &head[cursor..unit_end] {
            let text = match entry {
                HarnessMessage::System { content, .. }
                | HarnessMessage::User { content, .. }
                | HarnessMessage::Assistant { content, .. }
                | HarnessMessage::Tool { content, .. } => content.trim(),
            };

            if text.is_empty() {
                continue;
            }

            excerpts.push(clip_js_units(text, SHRINK_CLIP_CHARS).to_owned());
        }

        dropped += 1;
        cursor = unit_end;
        queue = build(&head, &leading, tail, &excerpts, dropped, cursor);
        tokens = billed(&queue);
    }

    ShrinkPlan {
        messages: queue,
        dropped,
        clipped,
        tokens,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn user(text: &str) -> HarnessMessage {
        HarnessMessage::User {
            content: text.to_owned(),
            attachments: Vec::new(),
            included: None,
            message_id: None,
        }
    }

    fn system(text: &str) -> HarnessMessage {
        HarnessMessage::System {
            content: text.to_owned(),
            included: None,
            message_id: None,
        }
    }

    fn assistant(text: &str, calls: Vec<crate::contract::HarnessToolCall>) -> HarnessMessage {
        HarnessMessage::Assistant {
            content: text.to_owned(),
            tool_calls: calls,
            reasoning: None,
            included: None,
            reasoning_included: None,
            message_id: None,
        }
    }

    fn tool(call_id: &str, text: &str) -> HarnessMessage {
        HarnessMessage::Tool {
            content: text.to_owned(),
            tool_call_id: call_id.to_owned(),
            name: "read".to_owned(),
            attachments: Vec::new(),
            outcome: None,
            included: None,
            message_id: None,
        }
    }

    // -- the retention range ----------------------------------------------------------

    #[test]
    fn the_retention_range_withholds_everything_before_the_instruction_and_between_it_and_the_answer()
     {
        let transcript = vec![
            user("old history"),
            assistant("asked", vec![]),
            user(&format!("{COMPACTION_MARKER} compact now")),
            assistant(
                "a tool round",
                vec![crate::contract::HarnessToolCall {
                    id: "call-1".to_owned(),
                    name: "read".to_owned(),
                    arguments: "{}".to_owned(),
                }],
            ),
            tool("call-1", "the answer"),
            assistant("## Objective\n- the summary", Vec::new()),
            user("after"),
        ];

        assert_eq!(
            plan_compaction_retention(&transcript),
            RetentionPlan {
                instruction_index: 2,
                answer_index: 5,
                disabled: vec![0, 1, 3, 4],
            }
        );
    }

    #[test]
    fn a_nudge_shares_the_marker_but_is_never_the_anchor() {
        // F1: the nudge is committed BEFORE the boundary that writes the range, so the LAST
        // marker-prefixed user entry is the nudge - anchoring on it would disable the pass's own
        // instruction and summary.
        let transcript = vec![
            user("old"),
            user(&format!("{COMPACTION_MARKER} compact now")),
            assistant("## the summary", Vec::new()),
            user(CONTINUATION_NUDGE),
        ];

        let range = plan_compaction_retention(&transcript);

        assert_eq!(range.instruction_index, 1);
        assert_eq!(range.answer_index, 2);
        assert_eq!(range.disabled, vec![0]);
    }

    #[test]
    fn a_system_entry_is_never_disabled_by_the_range() {
        // A host that seeded a system entry stated a standing instruction no compaction may
        // silence (`:1798-1804`).
        let transcript = vec![
            system("be brief"),
            user("old history"),
            user(&format!("{COMPACTION_MARKER} compact now")),
            assistant("## the summary", Vec::new()),
        ];

        assert_eq!(
            plan_compaction_retention(&transcript),
            RetentionPlan {
                instruction_index: 2,
                answer_index: 3,
                disabled: vec![1],
            }
        );
    }

    #[test]
    fn a_transcript_without_an_instruction_has_nothing_to_disable() {
        let range = plan_compaction_retention(&[user("go"), assistant("hi", vec![])]);

        assert_eq!(
            range,
            RetentionPlan {
                instruction_index: -1,
                answer_index: -1,
                disabled: Vec::new(),
            }
        );
    }

    // -- the internal-agent skip ------------------------------------------------------

    #[test]
    fn the_internal_agent_rule_names_markers_prefixes_and_exact_names_case_insensitively() {
        assert!(is_internal_agent("summarizer"));
        assert!(is_internal_agent(" Summarizer "));
        assert!(is_internal_agent("underload:compaction"));
        assert!(is_internal_agent("plugin:worker"));
        assert!(is_internal_agent("summarize-notes"));
        assert!(is_internal_agent("compact-worker"));

        assert!(!is_internal_agent("general"));
        assert!(!is_internal_agent(""));
        assert!(!is_internal_agent("   "));
    }

    // -- the trigger math -------------------------------------------------------------

    #[test]
    fn the_headroom_buffer_is_the_floor_capped_at_half_the_ceiling() {
        // min(max(16000, floor(ceiling*ratio)), min(floor(ceiling/2), ceiling-1)).
        assert_eq!(
            resolve_context_headroom(200_000.0, Some(0.15), None),
            30_000.0
        );
        // A small ceiling takes the half-ceiling cap, not the 16000 floor.
        assert_eq!(resolve_context_headroom(1_000.0, Some(0.15), None), 500.0);
        // A corrupt or zero ratio opts out: fire exactly at the limit.
        assert_eq!(resolve_context_headroom(200_000.0, Some(0.0), None), 0.0);
        assert_eq!(
            resolve_context_headroom(200_000.0, Some(f64::NAN), None),
            0.0
        );
        // The default ratio answers when the caller names none.
        assert_eq!(
            resolve_context_headroom(200_000.0, None, None),
            resolve_context_headroom(200_000.0, Some(HEADROOM_RATIO_DEFAULT), None)
        );
    }

    #[test]
    fn the_trigger_resolves_per_model_limits_and_caps_by_the_declared_window() {
        let limits = parse_model_limits(
            r#"{"gpt-4o": {"limit": 512000, "window": 262144}, "llama-8b": {"window": 8192}, "x": {}, "bad": 3}"#,
        );

        assert_eq!(limits.len(), 2, "an empty or malformed entry says nothing");

        // Per-model limit wins; the window caps it; the headroom comes off the BINDING ceiling.
        let trigger = resolve_context_trigger(200_000.0, &limits, Some("gpt-4o"), Some(0.15));

        assert_eq!(trigger.limit, 512_000.0);
        assert_eq!(trigger.window, Some(262_144.0));
        assert_eq!(trigger.effective, 262_144.0 - 39_321.0);

        // A window-only entry keeps the global ceiling and is capped by it.
        let trigger = resolve_context_trigger(200_000.0, &limits, Some("llama-8b"), Some(0.15));

        assert_eq!(trigger.limit, 200_000.0);
        assert_eq!(trigger.window, Some(8_192.0));
        assert_eq!(trigger.effective, 8_192.0 - 4_096.0);

        // An unknown model degrades to the global limit.
        let trigger = resolve_context_trigger(200_000.0, &limits, Some("other"), Some(0.15));

        assert_eq!(trigger.limit, 200_000.0);
        assert_eq!(trigger.window, None);
        assert_eq!(trigger.effective, 170_000.0);

        // `headroomRatio: 0` fires exactly at the limit.
        let trigger = resolve_context_trigger(200_000.0, &limits, None, Some(0.0));

        assert_eq!(trigger.effective, 200_000.0);
    }

    // -- the anchored estimate --------------------------------------------------------

    #[test]
    fn the_anchor_is_refused_when_the_reported_count_is_implausibly_below_the_guess() {
        assert_eq!(
            anchor_from_usage(1_000.0, 4_000.0),
            Some(ContextTokenAnchor {
                tokens: 1_000.0,
                chars: 4_000.0,
            })
        );
        // 100 tokens for 4000 chars is 16 bytes/token - below the 1/4-of-the-guess boundary.
        assert_eq!(anchor_from_usage(100.0, 4_000.0), None);
        assert_eq!(anchor_from_usage(0.0, 4_000.0), None);
        assert_eq!(anchor_from_usage(f64::NAN, 4_000.0), None);
        // A zero-char prefix has no heuristic to be sane against: kept.
        assert_eq!(
            anchor_from_usage(1_000.0, 0.0),
            Some(ContextTokenAnchor {
                tokens: 1_000.0,
                chars: 0.0,
            })
        );
    }

    #[test]
    fn the_anchored_estimate_prices_growth_with_the_margin_and_the_plain_one_does_not() {
        let messages = vec![user(&"a".repeat(400))];

        // No anchor: byte-for-byte the plain heuristic (400 chars / 4).
        assert_eq!(
            estimate_context_tokens_anchored(&messages, &[], None),
            100.0
        );

        // An anchor already covering the whole text: the answer is the anchor.
        let anchored = estimate_context_tokens_anchored(
            &messages,
            &[],
            Some(&ContextTokenAnchor {
                tokens: 1_000.0,
                chars: 400.0,
            }),
        );

        assert_eq!(anchored, 1_000.0);

        // Growth since the anchor carries the measured 1.166 margin: 400 chars past a zero-char
        // prefix is ceil(400 * 1.166 / 4) = 117, so 1000 + 117 - not the plain 100.
        let grown = estimate_context_tokens_anchored(
            &messages,
            &[],
            Some(&ContextTokenAnchor {
                tokens: 1_000.0,
                chars: 0.0,
            }),
        );

        assert_eq!(grown, 1_117.0);
        assert_ne!(grown, estimate_context_tokens(&messages, &[]));
    }

    // -- the overflow detection -------------------------------------------------------

    #[test]
    fn the_overflow_detection_reads_the_machine_prefix_then_the_status_and_the_wording() {
        assert!(is_context_overflow_error(
            "context-overflow: HTTP 400 - the provider says this request is too large"
        ));
        assert!(is_context_overflow_error(
            "HTTP 413: whatever the body says"
        ));
        assert!(is_context_overflow_error(
            "HTTP 400: This model's maximum context length is 8192 tokens"
        ));
        assert!(is_context_overflow_error(
            "HTTP 400: context_length_exceeded"
        ));
        assert!(is_context_overflow_error("HTTP 400: prompt is too long"));
        assert!(is_context_overflow_error("HTTP 400: request too large"));

        // The status gate: a dead 502 whose error page quotes the docs is not a size refusal.
        assert!(!is_context_overflow_error(
            "HTTP 500: maximum context length"
        ));
        assert!(!is_context_overflow_error(
            "HTTP 400: invalid value for max_tokens"
        ));
        assert!(!is_context_overflow_error("operation was aborted"));
    }

    // -- the shrink planner -----------------------------------------------------------

    #[test]
    fn the_shrink_is_a_no_op_when_the_first_rung_is_already_roomy() {
        let messages = vec![user(&"a".repeat(40))];
        let plan = plan_compaction_request(&messages, 100.0, SHRINK_KEEP_TAIL, 0.0);

        assert_eq!(plan.dropped, 0);
        assert_eq!(plan.clipped, 0);
        assert_eq!(plan.tokens, 10.0);
        assert_eq!(plan.messages, messages);
    }

    #[test]
    fn the_shrink_clips_the_head_and_drops_pairable_units_with_a_digest() {
        // Three entries, keep-tail 2: the head is ONE standalone user entry (no pairable unit),
        // so pass B drops it and prepends the digest.
        let messages = vec![
            user(&"a".repeat(4_000)),
            assistant("keeping", vec![]),
            user("the tail"),
        ];

        let plan = plan_compaction_request(&messages, 40.0, SHRINK_KEEP_TAIL, 0.0);

        // Pass A clipped the 4000-char head to 240 units + the marker.
        assert_eq!(plan.clipped, 1);
        // Pass B dropped the standalone head entry (one "turn") and wrote the digest.
        assert_eq!(plan.dropped, 1);
        assert_eq!(plan.messages.len(), 3);

        assert_eq!(
            plan.messages[0],
            user(&format!(
                "[context compaction digest] The harness removed 1 earlier turn from this request \
                 without a model to summarize them, because the request itself did not fit the \
                 context window. The removed turns are still on the record; they are simply not \
                 being sent. Oldest removed: {}",
                "a".repeat(240)
            ))
        );

        // The head is EXHAUSTED, not the target reached: one standalone entry was all there was
        // to drop, so the pass returns the figure it stopped on (digest 506 chars -> 127 tokens,
        // "keeping" 2, "the tail" 2) rather than an unreachable promise.
        assert_eq!(plan.tokens, 131.0);
    }

    #[test]
    fn the_request_floor_is_the_tokens_the_transcript_cannot_explain() {
        let messages = vec![user(&"a".repeat(400))];

        // 250 billed against a 100-token transcript: 150 of it is the catalogue and framing.
        assert_eq!(measure_request_floor(&messages, 250.0), 150.0);
        // A transcript bigger than the figure clamps at zero, never negative.
        assert_eq!(measure_request_floor(&messages, 50.0), 0.0);
    }
}
