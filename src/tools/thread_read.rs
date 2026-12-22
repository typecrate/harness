//! `threadRead` — the transcript door (W8/T17): the entry shell plus the pure reader behind it.
//!
//! TypeScript origin: `engine/tools/runtime/threadRead.tool.ts` (the entry: schema `:104-186`,
//! the address resolution `:224-231`, the record door `:263-274`) and `engine/tools/runtime/
//! threadRead.ts` (the WHOLE reader — filter order `:24-33`, shells `:358-441`, slice/fit `:450-
//! 523`, normalizers `:534-662`, pattern handling `:679-778`, fields `:792-824`, the reader
//! itself `:846-1272`). The two halves live in ONE Rust module because the reference's split
//! (entry vs captured helper) exists for its AST scanner, which this crate has no analogue of.
//!
//! THE DOOR: `ctx.agent_runs` (the same live session handle `agentManage`/`agentResult` ride) —
//! the address (id or label, defaulting to the caller's own thread), the identity resolution, the
//! inactive-lineage gate and the branch-ledger fallback all live in `store::threads`
//! (`resolve_read_target`); this module is the reader. A session-less call answers the entry's own
//! throw verbatim (`threadRead.tool.ts:215-217`).
//!
//! THE READER'S CONTRACT, stated once (the reference's header, `threadRead.ts:15-123`):
//!   * FILTER ORDER IS FIXED — includeSystem -> role -> regex (per-field, `matchedFields`
//!     reported) -> offset/limit -> contentOffset/contentLimit. `message` bypasses ALL of it and
//!     addresses one RAW transcript index;
//!   * `total`/`index` always describe the UNFILTERED transcript; only `matched` describes the
//!     filtered candidate list;
//!   * the byte budget is spent in ESCAPED payload bytes (`crate::payload`), overhead measured
//!     first, and a page the reader returns is DELIVERED — never refused by the envelope;
//!   * `toolArgs` reference (default) vs full; attachments are descriptors only; reasoning is
//!     searchable whether or not it is displayed.
//!
//! THE BUDGET'S CURRENCY: `crate::payload::model_payload_bytes` / `document_wire_bytes` — the
//! measure `boundToolResult`-equivalent delivery enforces (payload.rs's header). The shell
//! figures are the reference's `THREAD_READ_WIRE_SHELLS` measured the same way, counters priced
//! at `Number.MAX_SAFE_INTEGER` like the reference's `MAX_FIELD_VALUE`.

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};

use crate::contract::HarnessMessage;
use crate::payload::{document_wire_bytes, model_payload_bytes};
use crate::ports::ToolExecCtx;
use crate::tools::result::ToolFailure;
use crate::tools::thread_regex::{
    ThreadRegexEngine, ThreadRegexTimeout, match_budget_error, parse_pattern,
};

/// `threadRead.tool.ts:6` `THREAD_READ_NAME` — the one spelling, shared by the dispatch arm.
pub const NAME: &str = "threadRead";

/// The baseline entry's own throw (`threadRead.tool.ts:215-217`): the roster is harness-owned
/// state, so a call with no live harness reference is refused with this sentence.
pub const NO_HARNESS_THROW: &str = "threadRead requires the live harness reference.";

/// The no-address refusal (`threadRead.tool.ts:227-231`): a manual call with no thread and no
/// `thread` argument has no honest default to guess.
pub const NEEDS_THREAD: &str = "threadRead needs a thread: pass \"thread\" (see threadList), or call it from inside a conversation.";

// ---------------------------------------------------------------------------
// Bounds (`threadRead.ts:163-197`).
// ---------------------------------------------------------------------------

/// Messages per page (default and hard maximum).
pub const DEFAULT_LIMIT: u64 = 20;
pub const MAX_LIMIT: u64 = 100;

/// Characters (UTF-16 units, the reference's currency) of one field per page.
pub const DEFAULT_CONTENT_LIMIT: u64 = 4_000;
pub const MAX_CONTENT_LIMIT: u64 = 32_000;

/// The delivery budget one page may consume — the harness's own cap
/// (`crate::contract::MODEL_TOOL_RESULT_BUDGET_BYTES`), the same number in the same currency
/// (`threadRead.ts:144-163`).
pub const CONTENT_BUDGET_BYTES: usize = crate::contract::MODEL_TOOL_RESULT_BUDGET_BYTES;

/// `threadRead.ts:350` `MAX_FIELD_VALUE`: every numeric field of a receipt is priced at the
/// widest value it can print, so the measured shells are UPPER bounds. JS's
/// `Number.MAX_SAFE_INTEGER` is 16 digits; the figure is identical here.
const MAX_FIELD_VALUE: i64 = 9_007_199_254_740_991;

/// THE SEARCHABLE-FIELD VOCABULARY (`threadRead.ts:196`), in the order `matchedFields` reports it.
pub const MATCH_FIELDS: [&str; 4] = ["content", "reasoning", "toolArguments", "toolName"];

/// The roles `role` may filter to (`threadRead.ts:181`).
pub const ROLES: [&str; 4] = ["system", "user", "assistant", "tool"];

// ---------------------------------------------------------------------------
// The text helpers (`threadRead.ts:339-523`).
// ---------------------------------------------------------------------------

/// `contentWireBytes` (`threadRead.ts:339`): the escaped width a string occupies inside the
/// serialized result. The `- 2` removes the value's two framing quotes, which the shells already
/// price — the same arithmetic `crate::payload`'s header states for `contentWireBytes`.
fn content_wire_bytes(value: &str) -> usize {
    let quoted = serde_json::to_string(value).unwrap_or_else(|_| format!("\"{value}\""));

    model_payload_bytes(&quoted).saturating_sub(2)
}

/// UTF-16 code-unit length — the reference's `.length` currency for every character bound
/// (`contentLimit`, `contentOffset`, `contentLength`, `argumentsLength`).
fn utf16_len(text: &str) -> usize {
    text.encode_utf16().count()
}

/// One pair-safe slice of `text` in UTF-16 units (`sliceSafe`, `threadRead.ts:457-486`), with the
/// reference's offsets/flags: `offset` is the START ACTUALLY APPLIED (a requested offset landing
/// inside a surrogate pair moves back one unit — unreachable in a Rust `String`, whose chars are
/// never surrogate halves; the clamp is what remains), and `has_more` says the text continues.
struct UnitSlice {
    text: String,
    offset: usize,
    has_more: bool,
}

fn slice_units(text: &str, start: usize, end: usize) -> &str {
    let byte_at = |units: usize| -> usize {
        let mut taken = 0usize;

        for (offset, character) in text.char_indices() {
            if taken + character.len_utf16() > units {
                return offset;
            }

            taken += character.len_utf16();
        }

        text.len()
    };

    let start_byte = byte_at(start.min(utf16_len(text)));
    let end_byte = byte_at(end.min(utf16_len(text)));

    &text[start_byte..end_byte.max(start_byte)]
}

fn slice_safe(text: &str, requested_offset: usize, requested_limit: usize) -> UnitSlice {
    let total = utf16_len(text);
    let start = requested_offset.min(total);
    let end = start.saturating_add(requested_limit).min(total);

    UnitSlice {
        text: slice_units(text, start, end).to_owned(),
        offset: start,
        has_more: end < total,
    }
}

/// `fitWithinPayload` (`threadRead.ts:499-523`): cut `text` to at most `limit_bytes` ESCAPED
/// bytes. The estimate scales the length by the escaped/raw ratio and the loop trims from there —
/// a handful of units for ordinary text, never a pass over the whole field. The orphan-high-
/// surrogate guard is unreachable in a Rust `String` (payload.rs's stated divergence) and is not
/// carried.
fn fit_within_payload(text: &str, limit_bytes: usize) -> String {
    if limit_bytes == 0 {
        return String::new();
    }

    let total = content_wire_bytes(text);

    if total <= limit_bytes {
        return text.to_owned();
    }

    let mut end = (text.chars().count() * limit_bytes / total).min(text.chars().count());

    while end > 0 && content_wire_bytes(&text[..text_char_boundary(text, end)]) > limit_bytes {
        end -= 1;
    }

    text[..text_char_boundary(text, end)].to_owned()
}

/// The byte index of the `units`-th CHAR boundary (the estimate's unit is chars here — the
/// reference's is UTF-16 units, and for a Rust string the char walk is the honest equivalent of
/// its unit walk minus the unreachable surrogate arms).
fn text_char_boundary(text: &str, units: usize) -> usize {
    text.char_indices()
        .nth(units)
        .map_or(text.len(), |(offset, _)| offset)
}

// ---------------------------------------------------------------------------
// The measured scaffolding (`THREAD_READ_WIRE_SHELLS`, `threadRead.ts:358-441`).
// ---------------------------------------------------------------------------

/// Every constant is the serialized cost of one receipt shape with its text fields EMPTY — the
/// part that exists whatever the text turns out to be. Text is charged separately
/// (`content_wire_bytes`), so nothing is counted twice.
struct Shells {
    message: usize,
    match_fields: usize,
    attachments: usize,
    attachment_item: usize,
    tool_calls: usize,
    tool_call_full: usize,
    tool_call_reference: usize,
    reasoning: usize,
    tool_identity: usize,
}

fn shells() -> Shells {
    Shells {
        // One message receipt: the always-present keys, the counters at their ceiling,
        // `contentHasMore` true, and `nextContentOffset` present (the widest case).
        message: document_wire_bytes(&json!({
            "index": MAX_FIELD_VALUE,
            "role": "assistant",
            "content": "",
            "contentLength": MAX_FIELD_VALUE,
            "contentOffset": MAX_FIELD_VALUE,
            "contentHasMore": true,
            "nextContentOffset": MAX_FIELD_VALUE
        })),
        // `matchedFields` worst case: every name in the vocabulary, charged only when a `regex`
        // was given (the key is absent otherwise, and in `message` mode).
        match_fields: document_wire_bytes(&json!({ "matchedFields": MATCH_FIELDS })),
        attachments: document_wire_bytes(&json!({ "attachments": [] })),
        // One attachment descriptor. `kind` is charged per item from the closed union, so the
        // shell does not assume the widest one (the reference's `+ 1` is the array comma).
        attachment_item: document_wire_bytes(&json!({
            "id": "", "kind": "", "name": "", "mime": "", "size": MAX_FIELD_VALUE
        })) + 1,
        tool_calls: document_wire_bytes(&json!({ "toolCalls": [] })),
        // `toolArgs: "full"` — the widest call receipt (arguments present and flagged).
        tool_call_full: document_wire_bytes(&json!({
            "id": "", "name": "", "arguments": "", "argumentsTruncated": true,
            "argumentsLength": MAX_FIELD_VALUE
        })) + 1,
        // `toolArgs: "reference"` (the default) — the smaller receipt, priced separately because
        // reference mode is what most pages carry.
        tool_call_reference: document_wire_bytes(&json!({
            "id": "", "name": "", "argumentsLength": MAX_FIELD_VALUE
        })) + 1,
        reasoning: document_wire_bytes(&json!({
            "reasoning": "", "reasoningTruncated": true, "reasoningLength": MAX_FIELD_VALUE
        })),
        // `tool`-role identity: the two small strings a tool result message always names.
        tool_identity: document_wire_bytes(&json!({ "name": "", "toolCallId": "" })),
    }
}

/// `threadReadResultOverhead` (`threadRead.ts:420-441`): the measured cost of the result ENVELOPE
/// carrying no messages — the thread identity block priced from the ACTUAL identity (its
/// id/agent/origin/status and the optional owner/label are real bytes of this call), every counter
/// at its ceiling, `hasMore`/`truncated` true, and an empty `messages` array.
fn result_overhead(identity: &Value) -> usize {
    let mut thread = identity.as_object().cloned().unwrap_or_default();
    // The counter is priced at the widest value it can print (the reference's rule), whatever the
    // actual sequence is.
    thread.insert("sequence".into(), json!(MAX_FIELD_VALUE));

    document_wire_bytes(&json!({
        "thread": Value::Object(thread),
        "total": MAX_FIELD_VALUE,
        "matched": MAX_FIELD_VALUE,
        "offset": MAX_FIELD_VALUE,
        "limit": MAX_FIELD_VALUE,
        "hasMore": true,
        "nextOffset": MAX_FIELD_VALUE,
        "contentBudget": MAX_FIELD_VALUE,
        "bytes": MAX_FIELD_VALUE,
        "truncated": true,
        "messages": []
    }))
}

// ---------------------------------------------------------------------------
// Parameter normalization (`threadRead.ts:534-662`) — the direct path's guards.
// ---------------------------------------------------------------------------

fn string_param(
    parameters: &Value,
    key: &str,
    allow_empty: bool,
) -> Result<Option<String>, String> {
    let Some(value) = parameters.get(key) else {
        return Ok(None);
    };

    if value.is_null() {
        return Ok(None);
    }

    let Some(text) = value.as_str() else {
        return Err(format!("threadRead \"{key}\" must be a string."));
    };

    if !allow_empty && text.is_empty() {
        return Err(format!("threadRead \"{key}\" must not be empty."));
    }

    Ok(Some(text.to_owned()))
}

fn integer_param(
    parameters: &Value,
    key: &str,
    minimum: i64,
    maximum: i64,
    fallback: i64,
) -> Result<i64, String> {
    let Some(value) = parameters.get(key) else {
        return Ok(fallback);
    };

    if value.is_null() {
        return Ok(fallback);
    }

    // The reference's `Number.isInteger` gate: a fractional or non-number value is a refusal with
    // the received figure quoted. `as_f64` with an integral check accepts every JSON spelling of
    // an integer (including `3.0`, which JS reads as an integer), like the reference does.
    let received = value.as_f64().and_then(|figure| {
        if figure.fract() != 0.0 || figure < minimum as f64 || figure > maximum as f64 {
            return None;
        }

        Some(figure as i64)
    });
    let Some(received) = received else {
        let quoted = serde_json::to_string(value).unwrap_or_else(|_| value.to_string());
        return Err(format!(
            "threadRead \"{key}\" must be an integer between {minimum} and {maximum}; received {quoted}."
        ));
    };

    Ok(received)
}

fn bool_param(parameters: &Value, key: &str, fallback: bool) -> Result<bool, String> {
    let Some(value) = parameters.get(key) else {
        return Ok(fallback);
    };

    if value.is_null() {
        return Ok(fallback);
    }

    value
        .as_bool()
        .ok_or_else(|| format!("threadRead \"{key}\" must be a boolean."))
}

fn role_param(parameters: &Value) -> Result<Option<&'static str>, String> {
    let Some(value) = parameters.get("role") else {
        return Ok(None);
    };

    if value.is_null() {
        return Ok(None);
    }

    let text = value.as_str();

    // The vocabulary membership reads the &'static table, so the answer outlives `parameters`.
    let Some(role) = text.and_then(|text| ROLES.iter().copied().find(|known| *known == text))
    else {
        return Err(role_refusal(value));
    };

    Ok(Some(role))
}

fn role_refusal(value: &Value) -> String {
    let quoted = serde_json::to_string(value).unwrap_or_else(|_| value.to_string());
    let names = ROLES
        .iter()
        .map(|role| format!("\"{role}\""))
        .collect::<Vec<_>>()
        .join(", ");

    format!("threadRead \"role\" must be one of {names}; received {quoted}.")
}

fn tool_args_param(parameters: &Value) -> Result<&'static str, String> {
    let Some(value) = parameters.get("toolArgs") else {
        return Ok("reference");
    };

    if value.is_null() {
        return Ok("reference");
    }

    let text = value.as_str().unwrap_or_default();

    match text {
        "full" => Ok("full"),
        "reference" => Ok("reference"),
        _ => {
            let quoted = serde_json::to_string(value).unwrap_or_else(|_| value.to_string());

            Err(format!(
                "threadRead \"toolArgs\" must be one of \"full\", \"reference\"; received {quoted}."
            ))
        }
    }
}

/// `regexFieldsOf` (`threadRead.ts:634-662`): which of the four searchable field kinds `regex`
/// tests — an omitted parameter means ALL FOUR, duplicates are ignored, and the result is emitted
/// in the canonical vocabulary order. An EMPTY selection is refused rather than treated as
/// "search nothing" (a silently empty match would also skip pattern validation).
fn regex_fields_param(parameters: &Value) -> Result<Vec<&'static str>, String> {
    let Some(value) = parameters.get("regexFields") else {
        return Ok(MATCH_FIELDS.to_vec());
    };

    if value.is_null() {
        return Ok(MATCH_FIELDS.to_vec());
    }

    let Some(entries) = value.as_array() else {
        let quoted = serde_json::to_string(value).unwrap_or_else(|_| value.to_string());
        let names = MATCH_FIELDS
            .iter()
            .map(|field| format!("\"{field}\""))
            .collect::<Vec<_>>()
            .join(", ");

        return Err(format!(
            "threadRead \"regexFields\" must be an array of {names}; received {quoted}."
        ));
    };

    let mut picked: Vec<&'static str> = Vec::new();

    for entry in entries {
        let text = entry.as_str().ok_or_else(|| {
            let quoted = serde_json::to_string(entry).unwrap_or_else(|_| entry.to_string());
            let names = MATCH_FIELDS
                .iter()
                .map(|field| format!("\"{field}\""))
                .collect::<Vec<_>>()
                .join(", ");

            format!("threadRead \"regexFields\" must name one of {names}; received {quoted}.")
        })?;

        // The membership reads the &'static vocabulary, so the answer outlives `parameters`.
        let Some(known) = MATCH_FIELDS.iter().copied().find(|field| *field == text) else {
            let quoted = serde_json::to_string(entry).unwrap_or_else(|_| entry.to_string());
            let names = MATCH_FIELDS
                .iter()
                .map(|field| format!("\"{field}\""))
                .collect::<Vec<_>>()
                .join(", ");

            return Err(format!(
                "threadRead \"regexFields\" must name one of {names}; received {quoted}."
            ));
        };

        if !picked.contains(&known) {
            picked.push(known);
        }
    }

    if picked.is_empty() {
        return Err("threadRead \"regexFields\" must name at least one field.".to_owned());
    }

    // The canonical order, so neither the matcher's field layout nor the reported `matchedFields`
    // order depends on how the caller spelled the list.
    Ok(MATCH_FIELDS
        .iter()
        .copied()
        .filter(|field| picked.contains(field))
        .collect())
}

// ---------------------------------------------------------------------------
// The message accessors (the reference's union narrowing, `threadRead.ts:792-824`).
// ---------------------------------------------------------------------------

fn message_role(message: &HarnessMessage) -> &'static str {
    match message {
        HarnessMessage::System { .. } => "system",
        HarnessMessage::User { .. } => "user",
        HarnessMessage::Assistant { .. } => "assistant",
        HarnessMessage::Tool { .. } => "tool",
    }
}

fn message_content(message: &HarnessMessage) -> &str {
    match message {
        HarnessMessage::System { content, .. }
        | HarnessMessage::User { content, .. }
        | HarnessMessage::Assistant { content, .. }
        | HarnessMessage::Tool { content, .. } => content,
    }
}

/// `fieldsOf` (`threadRead.ts:792-824`): the searchable fields of one message, in the fixed
/// order, RESTRICTED to the selected kinds. Fields stay SEPARATE per field (a pattern cannot match
/// across two fields), and `toolName` covers BOTH sides of a call.
fn fields_of(message: &HarnessMessage, selected: &[&'static str]) -> Vec<(&'static str, String)> {
    let mut fields: Vec<(&'static str, String)> = Vec::new();

    if selected.contains(&"content") {
        fields.push(("content", message_content(message).to_owned()));
    }

    if let HarnessMessage::Assistant {
        tool_calls,
        reasoning,
        ..
    } = message
    {
        if selected.contains(&"reasoning")
            && let Some(reasoning) = reasoning
                .as_deref()
                .filter(|reasoning| !reasoning.is_empty())
        {
            fields.push(("reasoning", reasoning.to_owned()));
        }

        for call in tool_calls {
            if selected.contains(&"toolName") {
                fields.push(("toolName", call.name.clone()));
            }

            if selected.contains(&"toolArguments") {
                fields.push(("toolArguments", call.arguments.clone()));
            }
        }
    }

    if let HarnessMessage::Tool { name, .. } = message
        && selected.contains(&"toolName")
    {
        fields.push(("toolName", name.clone()));
    }

    fields
}

// ---------------------------------------------------------------------------
// The reader (`readThreadTranscript`, `threadRead.ts:846-1272`).
// ---------------------------------------------------------------------------

/// Read one thread transcript: `identity` supplies the identity block, `messages` is the detached
/// transcript the door resolved, `parameters` are the raw tool arguments (everything optional,
/// defaults applied here), `engine` is the regex engine seam and `budget_ms` the matching deadline
/// (the test seam the reference keeps at `ThreadReadOptions.matchBudgetMs`).
///
/// # Errors
///
/// A normalization refusal, the invalid-pattern sentence, the match-budget sentence, the
/// out-of-range `message` sentence, or the starvation refusal — each the reference's own wording.
#[allow(clippy::too_many_lines)]
pub fn read_transcript(
    identity: &Value,
    messages: &[HarnessMessage],
    parameters: &Value,
    engine: &dyn ThreadRegexEngine,
    budget_ms: u64,
) -> Result<Value, String> {
    let role = role_param(parameters)?;
    let content_offset = integer_param(parameters, "contentOffset", 0, MAX_FIELD_VALUE, 0)?;
    let content_limit = integer_param(
        parameters,
        "contentLimit",
        1,
        MAX_CONTENT_LIMIT as i64,
        DEFAULT_CONTENT_LIMIT as i64,
    )?;
    let limit = integer_param(
        parameters,
        "limit",
        1,
        MAX_LIMIT as i64,
        DEFAULT_LIMIT as i64,
    )?;
    let include_reasoning = bool_param(parameters, "includeReasoning", false)?;
    // I1/I2 — the system seed is opt-in; `message` mode still reads index 0 regardless, because
    // that mode addresses a raw transcript position.
    let include_system = bool_param(parameters, "includeSystem", false)?;
    let tool_args = tool_args_param(parameters)?;
    let regex_fields = regex_fields_param(parameters)?;
    let regex = string_param(parameters, "regex", false)?;
    let flags = string_param(parameters, "flags", true)?;

    let shells = shells();
    let overhead = result_overhead(identity);
    let budget = CONTENT_BUDGET_BYTES.saturating_sub(overhead);

    // A thread whose identity block alone leaves less than one message shell cannot be delivered
    // at all — the result would be refused whatever the reader put in it — so it is REFUSED here,
    // naming the three numbers (`threadRead.ts:897-901`).
    if budget < shells.message {
        let id = identity
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or_default();

        return Err(format!(
            "threadRead cannot deliver a page for thread \"{id}\": the thread's identity block and this result's counters cost {overhead} payload bytes, leaving {budget} of the {CONTENT_BUDGET_BYTES}-byte delivery budget — less than the {}-byte shell one message receipt costs, so no message could be returned. Shorten the thread's stored label, or read a narrower thread.",
            shells.message
        ));
    }

    let total = messages.len();

    // --- selection ---------------------------------------------------------
    let selected_message = parameters.get("message").filter(|value| !value.is_null());
    let page: Vec<usize>;
    let matched: usize;
    let offset: usize;
    let remaining_list: usize;

    // I4 — which SEARCHABLE field kinds each returned message hit, keyed by raw transcript index.
    let mut field_hits: std::collections::HashMap<usize, Vec<&'static str>> =
        std::collections::HashMap::new();

    if selected_message.is_some() {
        let index = integer_param(parameters, "message", 0, MAX_FIELD_VALUE, 0)? as usize;

        if index >= total {
            return Err(format!(
                "threadRead \"message\" {index} is out of range: thread \"{}\" has {total} message{}.",
                identity
                    .get("id")
                    .and_then(Value::as_str)
                    .unwrap_or_default(),
                if total == 1 { "" } else { "s" }
            ));
        }

        page = vec![index];
        matched = 1;
        offset = index;
        remaining_list = 0;
    } else {
        let listed = integer_param(parameters, "offset", 0, MAX_FIELD_VALUE, 0)? as usize;

        // Candidates that survive the role filter, in transcript order; an excluded system
        // message never enters this list, so it is absent from the page AND from the regex
        // haystack — one decision, not two.
        let candidates: Vec<usize> = messages
            .iter()
            .enumerate()
            .filter(|(_, message)| include_system || message_role(message) != "system")
            .filter(|(_, message)| role.is_none_or(|role| message_role(message) == role))
            .map(|(index, _)| index)
            .collect();

        // The clone is the haystack the regex branch walks; `kept` becomes its survivor list.
        let mut kept = candidates.clone();

        if let Some(pattern) = &regex {
            // Flatten the searchable fields, remembering which message owns each and which FIELD
            // KIND each one is, so ONE crossing decides the filter AND the `matchedFields` report.
            let mut fields: Vec<String> = Vec::new();
            let mut owners: Vec<usize> = Vec::new();
            let mut kinds: Vec<&'static str> = Vec::new();

            for index in &candidates {
                for (kind, text) in fields_of(&messages[*index], &regex_fields) {
                    fields.push(text);
                    owners.push(*index);
                    kinds.push(kind);
                }
            }

            let compiled = parse_pattern(pattern, flags.as_deref());
            let matcher = engine
                .compile(&compiled.0, &compiled.1)
                .map_err(|message| {
                    format!(
                        "threadRead \"regex\" is not a valid JavaScript regular expression: {message}"
                    )
                })?;
            let hits = matcher
                .matched(&fields, Duration::from_millis(budget_ms))
                .map_err(|_: ThreadRegexTimeout| match_budget_error(budget_ms))?;

            kept = Vec::new();
            // One set per kept message, parallel to `kept`: a message can carry several tool
            // calls, so the same kind can hit more than once.
            let mut hits_of_message: Vec<Vec<&'static str>> = Vec::new();
            let mut previous = usize::MAX;

            for hit in hits {
                let owner = owners[hit];

                if owner != previous {
                    kept.push(owner);
                    hits_of_message.push(vec![kinds[hit]]);
                    previous = owner;
                } else if let Some(last) = hits_of_message.last_mut()
                    && !last.contains(&kinds[hit])
                {
                    last.push(kinds[hit]);
                }
            }

            // Canonical order (the vocabulary order) rather than hit order.
            for (position, owner) in kept.iter().enumerate() {
                let hits = &hits_of_message[position];

                field_hits.insert(
                    *owner,
                    MATCH_FIELDS
                        .iter()
                        .copied()
                        .filter(|field| hits.contains(field))
                        .collect(),
                );
            }
        }

        matched = kept.len();
        // An offset past the end of the list is an empty page, not an error.
        offset = listed.min(kept.len());
        page = kept[offset..(offset + limit as usize).min(kept.len())].to_vec();
        remaining_list = kept.len();
    }

    // --- paging + budgeting ------------------------------------------------
    let mut used = 0usize;
    let mut truncated = false;
    let mut views: Vec<Value> = Vec::new();

    for index in page {
        let message = &messages[index];
        let content = message_content(message);
        let role_name = message_role(message);

        // F8 — a message costs its RECEIPT SHELL before any text is cut.
        let attachments = match message {
            HarnessMessage::User { attachments, .. } | HarnessMessage::Tool { attachments, .. } => {
                Some(attachments)
            }
            _ => None,
        };
        let tool_calls = match message {
            HarnessMessage::Assistant { tool_calls, .. } => Some(tool_calls),
            _ => None,
        };
        let reason_text = match message {
            HarnessMessage::Assistant { reasoning, .. } if include_reasoning => {
                reasoning.as_deref()
            }
            _ => None,
        };

        let mut shell = shells.message;

        if regex.is_some() {
            shell += shells.match_fields;
        }

        if reason_text.is_some() {
            shell += shells.reasoning;
        }

        if attachments.is_some_and(|attachments| !attachments.is_empty()) {
            let attachments = attachments.expect("checked above");

            shell += shells.attachments;

            for attachment in attachments {
                shell += shells.attachment_item;

                let kind = serde_json::to_value(attachment.kind)
                    .ok()
                    .and_then(|value| value.as_str().map(str::to_owned))
                    .unwrap_or_default();

                shell += content_wire_bytes(&attachment.id)
                    + content_wire_bytes(&kind)
                    + content_wire_bytes(&attachment.name)
                    + content_wire_bytes(&attachment.mime);
            }
        }

        if tool_calls.is_some_and(|tool_calls| !tool_calls.is_empty()) {
            let tool_calls = tool_calls.expect("checked above");
            let call_shell = if tool_args == "full" {
                shells.tool_call_full
            } else {
                shells.tool_call_reference
            };

            shell += shells.tool_calls;

            for call in tool_calls {
                shell += call_shell + content_wire_bytes(&call.id) + content_wire_bytes(&call.name);
            }
        }

        if role_name == "tool"
            && let HarnessMessage::Tool {
                name, tool_call_id, ..
            } = message
        {
            shell +=
                shells.tool_identity + content_wire_bytes(name) + content_wire_bytes(tool_call_id);
        }

        // Nothing left for this message's own scaffolding, so nothing is left for any later
        // message either: the budget drops them whole and `hasMore`/`nextOffset` say where to
        // continue.
        if used.saturating_add(shell) > budget {
            truncated = true;
            break;
        }

        used += shell;

        let mut view = serde_json::Map::new();
        view.insert("index".into(), json!(index));
        view.insert("role".into(), json!(role_name));
        view.insert("content".into(), json!(""));
        view.insert("contentLength".into(), json!(utf16_len(content)));
        view.insert("contentOffset".into(), json!(0));
        view.insert("contentHasMore".into(), json!(false));

        // 1. content — characters first (`sliceSafe`), then the byte budget (F8's order).
        let room = budget.saturating_sub(used);
        let by_chars = slice_safe(content, content_offset as usize, content_limit as usize);
        let budget_cut = content_wire_bytes(&by_chars.text) > room;
        let text = if budget_cut {
            fit_within_payload(&by_chars.text, room)
        } else {
            by_chars.text.clone()
        };

        view.insert("content".into(), json!(text));
        view.insert("contentLength".into(), json!(utf16_len(content)));
        view.insert("contentOffset".into(), json!(by_chars.offset));

        let content_has_more = by_chars.has_more || budget_cut;
        view.insert("contentHasMore".into(), json!(content_has_more));

        if content_has_more {
            // The resume offset addresses the ORIGINAL string; the byte cap can only have removed
            // a SUFFIX of the char slice.
            view.insert(
                "nextContentOffset".into(),
                json!(by_chars.offset + utf16_len(&text)),
            );

            // Only the BUDGET's cut belongs to the top-level `truncated`.
            if budget_cut {
                truncated = true;
            }
        }

        used += content_wire_bytes(&text);

        // 2. attachments — descriptors only (the base64 never travels), charged in the shell pass.
        if let Some(attachments) = attachments.filter(|attachments| !attachments.is_empty()) {
            let descriptors: Vec<Value> = attachments
                .iter()
                .map(|attachment| {
                    json!({
                        "id": attachment.id,
                        "kind": attachment.kind,
                        "name": attachment.name,
                        "mime": attachment.mime,
                        "size": attachment.size,
                    })
                })
                .collect();

            view.insert("attachments".into(), Value::Array(descriptors));
        }

        // 3. tool calls — reference (default) or full, per I3. `regex` SEARCHES the raw arguments
        // regardless of either mode.
        if let Some(tool_calls) = tool_calls.filter(|tool_calls| !tool_calls.is_empty()) {
            let mut entries: Vec<Value> = Vec::new();

            for call in tool_calls {
                let raw = &call.arguments;

                if tool_args == "reference" {
                    entries.push(json!({
                        "id": call.id,
                        "name": call.name,
                        "argumentsLength": utf16_len(raw),
                    }));

                    continue;
                }

                let call_room = budget.saturating_sub(used);
                let by_call_chars = slice_safe(raw, 0, content_limit as usize);
                let call_cut = content_wire_bytes(&by_call_chars.text) > call_room;
                let call_text = if call_cut {
                    fit_within_payload(&by_call_chars.text, call_room)
                } else {
                    by_call_chars.text.clone()
                };

                let mut entry = serde_json::Map::new();
                entry.insert("id".into(), json!(call.id));
                entry.insert("name".into(), json!(call.name));
                entry.insert("arguments".into(), json!(call_text));

                used += content_wire_bytes(&call_text);

                if by_call_chars.has_more || call_cut {
                    entry.insert("argumentsTruncated".into(), json!(true));
                    entry.insert("argumentsLength".into(), json!(utf16_len(raw)));

                    // Only the budget's cut belongs to the top-level `truncated`.
                    if call_cut {
                        truncated = true;
                    }
                }

                entries.push(Value::Object(entry));
            }

            view.insert("toolCalls".into(), Value::Array(entries));
        }

        // 4. reasoning — opt-in, capped by `contentLimit` like the rest, flagged rather than
        // offset-paged.
        if let Some(reason_text) = reason_text {
            let reasoning_room = budget.saturating_sub(used);
            let by_reason_chars = slice_safe(reason_text, 0, content_limit as usize);
            let reasoning_cut = content_wire_bytes(&by_reason_chars.text) > reasoning_room;
            let reasoning_text = if reasoning_cut {
                fit_within_payload(&by_reason_chars.text, reasoning_room)
            } else {
                by_reason_chars.text.clone()
            };

            view.insert("reasoning".into(), json!(reasoning_text));
            used += content_wire_bytes(&reasoning_text);

            if by_reason_chars.has_more || reasoning_cut {
                view.insert("reasoningTruncated".into(), json!(true));
                view.insert("reasoningLength".into(), json!(utf16_len(reason_text)));

                if reasoning_cut {
                    truncated = true;
                }
            }
        }

        // 5. tool identity — small, never paged, charged in the shell pass above.
        if let HarnessMessage::Tool {
            name, tool_call_id, ..
        } = message
        {
            view.insert("name".into(), json!(name));
            view.insert("toolCallId".into(), json!(tool_call_id));
        }

        // 6. matchedFields — WHICH searchable fields the `regex` hit, reported even when the hit
        // lives in a field this page never displays.
        if let Some(hits) = field_hits.get(&index) {
            view.insert("matchedFields".into(), json!(hits));
        }

        views.push(Value::Object(view));
    }

    // A `message` read is exactly one message, so it never has a next list page; otherwise more
    // matched messages exist whenever the budget or the limit cut the page short.
    let has_more = if selected_message.is_some() {
        false
    } else {
        offset + views.len() < remaining_list
    };

    let mut document = serde_json::Map::new();
    document.insert("thread".into(), identity.clone());
    document.insert("total".into(), json!(total));
    document.insert("matched".into(), json!(matched));
    document.insert("offset".into(), json!(offset));
    document.insert(
        "limit".into(),
        json!(if selected_message.is_some() { 1 } else { limit }),
    );
    document.insert("hasMore".into(), json!(has_more));

    if has_more {
        document.insert("nextOffset".into(), json!(offset + views.len()));
    }

    document.insert("contentBudget".into(), json!(CONTENT_BUDGET_BYTES));
    document.insert("bytes".into(), json!(used));
    document.insert("truncated".into(), json!(truncated));
    document.insert("messages".into(), Value::Array(views));

    Ok(Value::Object(document))
}

// ---------------------------------------------------------------------------
// The door.
// ---------------------------------------------------------------------------

/// One `threadRead` call: resolve the address, then the reader through the live session handle.
///
/// # Errors
///
/// [`ToolFailure::Failed`] with [`NO_HARNESS_THROW`] when the call carries no session,
/// [`NEEDS_THREAD`] when neither the argument nor the calling run names a thread, and the seam's
/// refusal text (the resolver's and the reader's own sentences) otherwise.
pub fn run(ctx: &ToolExecCtx, arguments: &Value) -> Result<Value, ToolFailure> {
    let Some(runs) = ctx.agent_runs.as_ref() else {
        return Err(ToolFailure::Failed(NO_HARNESS_THROW.to_owned()));
    };

    // The id is the model's ONLY choice here: an explicit `thread` from threadList, otherwise the
    // conversation this run belongs to (`threadRead.tool.ts:224-231`).
    let requested = arguments
        .get("thread")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or_default();
    let address = if requested.is_empty() {
        ctx.thread_id.clone()
    } else {
        requested.to_owned()
    };

    if address.is_empty() {
        return Err(ToolFailure::Failed(NEEDS_THREAD.to_owned()));
    }

    runs.thread_read(&address, &ctx.thread_id, arguments)
        .map_err(ToolFailure::Failed)
}

/// The engine the DOOR compiles with — the seam's one implementation today, re-exported so a
/// caller (a test, a future embedder) can build the same pairing the door does.
#[must_use]
pub fn door_engine() -> Arc<dyn ThreadRegexEngine> {
    Arc::new(crate::tools::thread_regex::RegressEngine)
}
