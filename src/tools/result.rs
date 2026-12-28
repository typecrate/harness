//! The result boundary every tool body passes through.
//!
//! TypeScript origins
//! ------------------
//!   * `core/result-budget.ts` - `MODEL_TOOL_RESULT_BUDGET_BYTES`,
//!     `MODEL_TOOL_RESULTS_PER_TURN_BUDGET_BYTES`, `boundToolResult` and
//!     `createToolResultTurnBudget` (the shrink loops and the envelope text are ported line
//!     for line, because the head/tail envelope a model may parse is asserted byte-for-byte
//!     by `result-budget.test.ts`, including the `note` sentence and the code-unit walk);
//!   * `core/tool-media.ts` - `unwrapToolResult`, `toolMediaOf`, `toolMediaDescriptors`
//!     (the `__toolMedia` brand, and the "peel both brands in any nesting order" rule);
//!   * `core/tool-ui.ts` - `toolUiOf`, `normalizeToolUiPanels` (the `__toolUi` brand);
//!   * `harness.ts:4988-5097` `deliverTask` - the ORDER those pieces run in at the one
//!     place a result is committed: unwrap, serialize, bound, then project panels/media
//!     onto the event;
//!   * `harness.ts` `serialize` - `undefined` is the empty string, a string result is
//!     the text itself, anything else is `JSON.stringify`.
//!
//! WHY THIS IS A SEPARATE MODULE
//! -----------------------------
//! Every tool would otherwise re-implement the same four steps, and the two places the
//! contract is easiest to get wrong (the budget envelope's key order, and a branded
//! envelope leaking `__toolUi` into the text the model reads) are exactly the ones a
//! shared helper keeps identical for all thirty-five tools.
//!
//! THE JSON REFUSAL (F-CUTTER, 2026-11-25)
//! ---------------------------------------
//! A stress run proved the head/tail envelope's founding claim wrong for one input class:
//! a cut JSON DOCUMENT is not that document. Both previews fail to parse (the head ends
//! inside a string value, the tail starts inside one) and every key that fell into the hole
//! is simply absent from a message that still reads like an answer - with no cursor to say
//! anything was omitted. So an over-budget result now splits into TWO outcomes, decided once
//! in [`bound_with_reason`] (the same single decision point the TS twin uses, which is why
//! both the per-result cap and the per-turn spill are covered):
//!   * it PARSES as a JSON document -> REFUSED: the document is discarded, [`BoundedResult`]
//!     carries `rejected`, `truncated` stays false (nothing was shortened), and the consumer
//!     ([`completed_outcome`]) reports a FAILED tool result, never `ok: true`;
//!   * it does not parse (a log, a build output, a truncated write) -> the head/tail envelope
//!     exactly as before, because for prose both previews are real content.
//!
//! THE CURRENCY (CLOSED 2026-11-28): every size GATE in this module is measured in
//! JSON-ESCAPED payload bytes - [`crate::payload::model_payload_bytes`], the bytes the text
//! occupies once it is serialized into the model request, which is the number the provider
//! bills (`core/payload-bytes.ts` `modelPayloadBytes`, `core/result-budget.ts` `boundWithReason`'s
//! "THE CURRENCY (T3)" note). The numbers an envelope QUOTES stay raw UTF-8 bytes
//! ([`utf8_byte_length`]), exactly as they do in TS: a reader asking "cut 64071 of 300000
//! bytes" is asking about the tool's text, not about a JSON encoding it never sees. Both
//! measures therefore appear here on purpose and only one of them gates anything.
//!
//! What changed on 2026-11-27 was the MAGNITUDE (256 KiB -> 32 KiB, contract-parity C1/R4, see
//! the parity note on [`crate::contract::MODEL_TOOL_RESULT_BUDGET_BYTES`]); what changed on
//! 2026-11-28 is the CURRENCY that magnitude is counted in, so the two halves of the reference
//! rule are now the same rule here. Two residuals are stated rather than papered over, and both
//! live in `crate::payload`'s header:
//!   * a lone surrogate prices 6 bytes in TS and cannot exist in a Rust `String` at all;
//!     `serde_json` rejects an unpaired surrogate in a JSON document at parse time (it does not
//!     turn it into U+FFFD), so a TS-written document carrying one is refused before pricing
//!     rather than measured LOW here;
//!   * the crate measures its OWN serializer's escaping (`serde_json`), which agrees with
//!     `JSON.stringify` on every class the oracle test covers.

use std::time::Instant;

use serde::Serialize;
use serde_json::{Map, Value, json};

use crate::contract::{
    HarnessAttachment, MODEL_TOOL_RESULT_BUDGET_BYTES, MODEL_TOOL_RESULTS_PER_TURN_BUDGET_BYTES,
    ToolMediaDescriptor, ToolUiBlock, ToolUiPanel,
};
/// The gate's unit: the width a JSON serializer writes this text at
/// ([`crate::payload::model_payload_bytes`], the port of the reference's `modelPayloadBytes`).
/// Re-exported from here, next to [`utf8_byte_length`] below, so a module that sizes its own
/// pages cannot read one unit without seeing the other: the reported number is UTF-8 bytes, the
/// spent number is payload bytes, and swapping them is what used to make a capped page refuse.
pub use crate::payload::model_payload_bytes;
use crate::ports::ToolExecOutcome;

/// The brand key of a `toolUi(content, panels)` result (`core/tool-ui.ts:78`).
pub const TOOL_UI_BRAND: &str = "__toolUi";

/// The brand key of a `toolMedia(content, attachments)` result (`core/tool-media.ts:88`).
pub const TOOL_MEDIA_BRAND: &str = "__toolMedia";

// ---------------------------------------------------------------------------
// The download attachment profile (P0 delivery fix, `docs/tasks/2026-11-28-screenshot-tool.md` §2)
// ---------------------------------------------------------------------------
//
// The trusted DOWNLOAD profile the reference enforces on tool-fetched media
// (`packages/underload/harness/src/engine/shared/attachments.ts` `DOWNLOAD_ATTACHMENT_LIMITS`:
// 20 MiB per attachment, 4 attachments, 80 MiB total). The spec's home for these constants is
// `contract.rs`; they live HERE because this module is the gate that spends them (`tools::mod`'s
// dispatch consults [`tool_media_cap_refusal`] before a completed outcome may carry media), and
// `web.rs`'s transfer cap (`MAX_DOWNLOAD_BYTES`) restates the same per-attachment figure.
// `tools::web::MAX_DOWNLOAD_BYTES` and these two byte figures must stay equal.

/// `MAX_DOWNLOAD_ATTACHMENT_BYTES` (`attachments.ts:79`): 20 MiB DECODED bytes per attachment.
pub const MAX_DOWNLOAD_ATTACHMENT_BYTES: u64 = 20 * 1024 * 1024;

/// `DOWNLOAD_ATTACHMENT_LIMITS.count` (`attachments.ts:92`): one validated tool-media list carries
/// at most four attachments per call.
pub const MAX_DOWNLOAD_ATTACHMENTS: usize = 4;

/// `MAX_DOWNLOAD_TOTAL_ATTACHMENT_BYTES` (the spec §2's figure): 4 x 20 MiB, the per-call total.
pub const MAX_DOWNLOAD_TOTAL_ATTACHMENT_BYTES: u64 = 80 * 1024 * 1024;

/// The base64-text ceiling the reference's cheap pre-check derives from the per-attachment cap
/// (`attachments.ts:479`: `Math.ceil(perAttachmentBytes / 3) * 4 + 4`). Text longer than this
/// cannot decode to at or below the cap, so it is refused without a scan - the same guard that
/// keeps a hostile multi-megabyte string from being walked character by character.
const DOWNLOAD_BASE64_CEILING: usize = (MAX_DOWNLOAD_ATTACHMENT_BYTES as usize).div_ceil(3) * 4 + 4;

/// A tool body's answer: the value the model reads, or the failure message TS's
/// `HarnessError` would carry (`harness.ts:5021` wraps the latter into
/// `Tool "<name>" failed: <message>`).
pub type ToolBody = Result<Value, String>;

/// One tool failure, as the runtime reports it: NOT executed (a validation refusal, no
/// duration reported, `harness.ts:5107` `immediateResult`) or executed (a body that
/// failed, with its measured span).
#[derive(Debug)]
pub enum ToolFailure {
    /// Arguments were malformed / the tool was unknown / the call was refused before
    /// any work: the result text is the explanation and no duration is reported.
    Rejected(String),
    /// The body ran and failed: `deliverTask`'s `failed` branch.
    Failed(String),
}

impl ToolFailure {
    /// The refusal text either branch carries.
    #[must_use]
    pub fn message(&self) -> &str {
        match self {
            Self::Rejected(message) | Self::Failed(message) => message,
        }
    }
}

/// UTF-8 byte length, the unit the numbers an envelope QUOTES are written in
/// (`result-budget.ts` `utf8ByteLength`). Canonical home is [`crate::payload`]; it is
/// re-exported here because every consumer of the result boundary reads both measures from
/// one place, and the pairing is the point: `utf8_byte_length` reports,
/// [`model_payload_bytes`] gates.
pub use crate::payload::utf8_byte_length;

/// The outcome of applying the budget (`result-budget.ts:126` `BoundedToolResult`).
///
/// Over budget there are TWO outcomes, and `rejected` is the discriminator
/// (`result-budget.ts:306`, F-CUTTER): a JSON document that does not fit is REFUSED
/// (`truncated: false`, `rejected` set, `content` the refusal sentence) and anything else is
/// CUT into the head/tail envelope (`truncated: true`, `rejected` absent). A caller that only
/// ever reads `content` still delivers the honest sentence; a caller that can classify an
/// outcome ([`completed_outcome`]) branches on this field.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct BoundedResult {
    /// What goes on the wire: the exact input when it fits, the envelope when it is cut, or
    /// the refusal sentence when a document was discarded.
    pub content: String,
    /// Whether the cap was APPLIED (a cut), so a caller (the server, a test) can report it
    /// without re-measuring the string. A refusal is not a cut: the document went whole into
    /// the hole, so this stays `false` there.
    pub truncated: bool,
    /// The UTF-8 byte length of the input the cap was applied to.
    #[serde(rename = "originalBytes")]
    pub original_bytes: usize,
    /// Present ONLY when the result was refused rather than cut
    /// (`result-budget.ts:316` `rejected`). Skipped by serde when `None` so the wire shape of
    /// every fitting and every cut result is unchanged.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rejected: Option<ToolResultRejection>,
}

/// Why a result was refused rather than bounded
/// (`result-budget.ts:322` `ToolResultRejection.reason`, a single-member union today).
/// `kebab-case` on the wire, so the value is TS's `'oversized-json'`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum ToolResultRejectionReason {
    /// The content parsed as a JSON document and exceeded the budget that was applied.
    OversizedJson,
}

/// Everything a caller needs to report a refusal without re-deriving it and drifting
/// (`result-budget.ts:322` `ToolResultRejection`): the two sizes, and the exact sentence that
/// is being delivered in place of the document.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ToolResultRejection {
    /// Which rule refused it; `oversized-json` is the only rule today.
    pub reason: ToolResultRejectionReason,
    /// UTF-8 bytes of the document that was discarded.
    #[serde(rename = "originalBytes")]
    pub original_bytes: usize,
    /// The budget that was applied to it - the per-result cap, or this turn's remaining
    /// headroom when the aggregate is what the document failed.
    #[serde(rename = "budgetBytes")]
    pub budget_bytes: usize,
    /// The sentence the model reads instead of the document; identical to
    /// [`BoundedResult::content`], carried here so a host quotes the budget's own wording.
    pub message: String,
}

/// The floor for an aggregate spill (`result-budget.ts:96` `SPILL_MIN_BUDGET_BYTES`).
/// Once a turn's headroom is down to a handful of bytes, spilling to exactly that many
/// produces an envelope whose OWN overhead no longer fits, i.e. a cut that saves nothing,
/// so a spilled result never gets a budget below this (it clears the ~250-byte overhead
/// and leaves room for a head preview plus the note).
const SPILL_MIN_BUDGET_BYTES: usize = 512;

/// Head/tail split of the preview allowance (`result-budget.ts:103-104`): three quarters
/// of the surviving budget goes to the beginning, where a structured result keeps its keys
/// and a log keeps its identification; the rest goes to the end, where the error, the
/// summary or the closing brace lives.
const HEAD_PREVIEW_RATIO: usize = 3;
const TAIL_PREVIEW_RATIO: usize = 1;

/// Why a result was cut (`result-budget.ts:148` `SpillReason`). Internal: it only selects
/// the wording of the note, so the two different caps that can bound one result are never
/// confused by the model reading the envelope.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SpillReason {
    /// The per-result cap (`MODEL_TOOL_RESULT_BUDGET_BYTES`).
    Cap,
    /// This turn's aggregate headroom (`MODEL_TOOL_RESULTS_PER_TURN_BUDGET_BYTES`).
    Aggregate,
}

/// Which call produced a result, so the envelope's `note` can name what to re-run
/// (`result-budget.ts:133` `ToolResultSource`). BOTH halves are optional on purpose: a
/// caller holding only an id or only a name still gets a useful address, and
/// [`source_phrase`] renders whichever half exists.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ToolResultSource {
    /// The tool name, e.g. `read`.
    pub name: Option<String>,
    /// The provider call id, e.g. `call-9`.
    pub call_id: Option<String>,
}

impl ToolResultSource {
    /// The fully named source the harness holds at every delivery site.
    #[must_use]
    pub fn named(name: &str, call_id: &str) -> Self {
        Self {
            name: Some(name.to_owned()),
            call_id: Some(call_id.to_owned()),
        }
    }
}

/// The address the model can act on (`result-budget.ts:186` `sourcePhrase`): naming the
/// tool and the call id is the whole point, because an envelope that says "600 KB were
/// omitted" without saying how to get them back is a worse version of the cut it replaces.
fn source_phrase(source: Option<&ToolResultSource>) -> String {
    let name = source
        .and_then(|value| value.name.as_deref())
        .filter(|value| !value.is_empty());
    let call_id = source
        .and_then(|value| value.call_id.as_deref())
        .filter(|value| !value.is_empty());

    match (name, call_id) {
        (None, None) => "the tool call".to_owned(),
        (None, Some(call_id)) => format!("the call {call_id}"),
        (Some(name), None) => format!("tool '{name}'"),
        (Some(name), Some(call_id)) => format!("tool '{name}' (call {call_id})"),
    }
}

/// JSON's own whitespace set - space, tab, CR, LF (`result-budget.ts:392`
/// `isJsonWhitespace`). Scanned BYTE-wise and without allocating a trimmed copy: every
/// UTF-8 continuation byte is `>= 0x80`, so none of them can collide with these four.
const fn is_json_whitespace(byte: u8) -> bool {
    matches!(byte, 0x20 | 0x09 | 0x0a | 0x0d)
}

/// The characters that can BEGIN a JSON value (`result-budget.ts:396` `startsJsonValue`):
/// `{`/`[` for containers, `"` for a string, `-` or a digit for a number, and the first
/// letter of the three literals. Mirrored from the reference rather than narrowed to
/// `{`/`[`: it is only a PRE-filter, and the parse below is the decision either way.
const fn starts_json_value(byte: u8) -> bool {
    matches!(
        byte,
        b'{' | b'[' | b'"' | b'-' | b't' | b'f' | b'n' | b'0'..=b'9'
    )
}

/// The JSON question, answered once per over-budget result (`result-budget.ts:404`
/// `isJsonDocument`).
///
/// WHY THE CHEAP PRE-FILTER. Parsing is the only reliable test - `serde_json::from_str` is
/// this port's definition of "is a JSON document", exactly as `JSON.parse` is TS's - but an
/// over-budget result is often megabytes of build log, and a prose log never parses: its
/// first non-whitespace byte cannot begin a JSON value. Testing that byte first keeps the
/// parse off every prose and log delivery, and it is ONLY a filter: whatever survives it
/// still has to parse, so a brace inside a prose sentence cannot buy a false refusal.
///
/// A pathologically nested document (a megabyte of `[`) fails the parse too - here on
/// serde_json's own 128-level recursion guard, which returns an `Err` instead of overflowing
/// the stack, the same verdict the reference's `catch` produces - so it keeps the head/tail
/// envelope rather than crashing or being refused.
fn is_json_document(content: &str) -> bool {
    let bytes = content.as_bytes();
    let mut start = 0;

    while start < bytes.len() && is_json_whitespace(bytes[start]) {
        start += 1;
    }

    if start >= bytes.len() || !starts_json_value(bytes[start]) {
        return false;
    }

    serde_json::from_str::<Value>(content).is_ok()
}

/// The longest handle a refusal will QUOTE (`result-budget.ts` `REFUSAL_HANDLE_MAX_CHARS`). The
/// refusal is itself a delivery, and the turn ledger books ITS bytes, so an unbounded quote would
/// let a tool that puts a megabyte in `invocationId` make the honest error larger than the
/// document it refused. A real id is a `branch-N` / `invocation-N` string, far under this; a
/// longer value is read as "no handle", the conservative direction, because the sentence then
/// names nothing rather than half a name.
const REFUSAL_HANDLE_MAX_CHARS: usize = 120;

/// The handle a refused document carries with it (`result-budget.ts` `retainedHandleOf`,
/// finding C2, 2026-11-26). "Re-run the call" is only the truth for a result whose delivery WAS
/// its only copy. A `threadFork` answer (`branchId`) and a `delegate` envelope or an
/// `agentResult` page (`invocationId`) each name a record this harness keeps, pageable by that
/// id, so the model that follows a re-run advice pays a second run for text it could have read.
/// The rule keys on the HANDLES rather than on a tool name, so a record page, a grep body or a
/// tool list - an array, or an object with neither key - keeps the historical sentence.
///
/// WHY THIS PARSES A SECOND TIME. [`is_json_document`] answers the boolean question and throws
/// the value away; the TS reference keeps its parsed value because it asks both questions from
/// one parse. Re-parsing here is the cheaper port: the only caller is the refusal path, which
/// has already decided to discard a document larger than the budget, and the cost is one extra
/// parse of a value the caller no longer holds.
fn retained_handle(content: &str) -> Option<(&'static str, String)> {
    let parsed: Value = serde_json::from_str(content).ok()?;
    let map = parsed.as_object()?;

    for key in ["branchId", "invocationId"] {
        // Edition-2024 let-chain: the binding guard and the value guard collapse into one
        // condition (clippy::collapsible_if). Behavior is identical - a missing key, a
        // whitespace-only id, or an id longer than REFUSAL_HANDLE_MAX_CHARS all fall through
        // to the next key, and the loop ends in `None` (the conservative "no handle" arm).
        if let Some(id) = map.get(key).and_then(Value::as_str)
            && !id.trim().is_empty()
            && id.chars().count() <= REFUSAL_HANDLE_MAX_CHARS
        {
            return Some((key, id.to_owned()));
        }
    }

    None
}

/// The parenthetical one refusal recommends: the producing tool's OWN levers
/// (`result-budget.ts:547` `NARROWING_ADVICE`, F14 2026-11-28), or the historical phrase for a
/// source the map does not list.
///
/// WHY A MAP AT ALL. The generic clause names `limit`, `ids` and `fields` - three arguments
/// that exist in some tools and in NONE of the five that hit this cap in practice. A model
/// reading "smaller limit" from a refused `grep` sends `limit`, gets `files grep does not
/// accept "limit"`, and has spent a turn recovering a refusal. Each entry therefore states the
/// arguments THIS build's tool actually declares, in the form that shrinks its payload most.
///
/// WHY THE FALLBACK STAYS. An unlisted name, and a refusal with no source at all, keep the
/// sentence this function has always produced BYTE FOR BYTE: `read`, a record page, `knowledge`
/// and every pinned refusal in this module and in `tests/tools.rs` assert that string. The rule
/// is conservative on purpose - a wrong argument name here would be a new defect of exactly the
/// kind F14 closed.
///
/// ONE honest deviation: TS's `files` row is the batch operations tool, so it advises "fewer
/// operations in one call". THIS crate's `files` row is the paged directory listing
/// (`crate::tools::files::file_list`, declared arguments `paths`/`offset`/`limit`), so the
/// advice names what that tool really accepts. `fetch`, `search`, `grep` and `glob` are kept
/// byte-identical to TS, because every argument those four strings name IS declared by this
/// build's version of that tool.
fn narrowing_phrase(source: Option<&ToolResultSource>) -> &'static str {
    let name = source
        .and_then(|value| value.name.as_deref())
        .unwrap_or_default();

    match name {
        // fetch: `query` is the only filter, `format: "text"` drops the markdown scaffolding,
        // and `offset` pages the SAME document instead of re-fetching it.
        "fetch" => {
            "(a narrower `query`, `format: \"text\"`, or an `offset` into the part you have not read)"
        }
        // search: fewer rows, or a tighter question; `includeDomains` narrows the row set
        // without changing what is asked.
        "search" => "(a smaller `maxResults`, a narrower `query`, or `includeDomains`)",
        // grep: `output: "count"` answers most survey questions in a few hundred bytes,
        // `context: 0` removes the neighbour lines, and narrowing `paths` cuts both the
        // matches and the walk.
        "grep" => {
            "(a smaller `maxResults`, `context: 0`, `output: \"count\"`, or narrower `paths`)"
        }
        // glob: the page is names only, so fewer names or shorter paths are the whole remedy.
        "glob" => "(a smaller `maxResults`, narrower `paths`, or fewer `patterns`)",
        // files: this build's listing shares one budget across the whole call, so a smaller
        // page or a narrower directory is the remedy (see the deviation note above).
        "files" => "(a smaller `limit`, or a narrower `paths` entry)",
        // Every other source, and a refusal that cannot name one: the historical text.
        _ => "(smaller limit, fewer ids, narrower fields)",
    }
}

/// The refusal sentence (`result-budget.ts:436` `refusalMessage`), worded byte for byte as
/// the TS twin words it and sharing `spill_note`'s discipline: exact numbers, no
/// locale-dependent prose, and the address the model can act on. It has to carry four things,
/// because it is the only thing the model will ever learn about this call:
///   * that the result is GONE rather than shortened, so a missing field is not read as an
///     empty one;
///   * both sizes, so the model can pick an argument set that fits;
///   * the way back - either "re-run with narrower arguments", for a result whose delivery WAS
///     its only copy, or the retained id plus the door that pages it, for a document that
///     carries one (see [`retained_handle`], finding C2);
///   * the write-safety warning, because a discarded RESULT does not undo a completed WRITE:
///     the tool may have committed the change and only its receipt is missing.
///
/// THE TWO RECOVERY CLAUSES (finding C2, 2026-11-26), the same rule the TS twin ships: a refused
/// document that carries `branchId`/`invocationId` names a record the harness KEPT, so it is told
/// where the text still lives instead of being sent through a second fork or child run. Every
/// other document keeps the sentence this function has always produced, byte for byte - the
/// `None` arm below concatenates the same three pieces in the same order, which is what the
/// pinned Rust refusals in this module's tests assert. F14 (2026-11-28) varied ONLY the
/// parenthetical in that arm, via [`narrowing_phrase`], and its default IS the historical text,
/// so an unlisted source still emits the exact byte stream its pins assert.
///
/// Units follow [`spill_note`]: `original_bytes` is UTF-8 bytes of the tool's text, and
/// `budget_bytes` is the budget that was applied - the aggregate case says out loud that it
/// was this turn's headroom, so a turn-level squeeze is not read as a second per-result cap
/// the operator never set.
fn refusal_message(
    original_bytes: usize,
    budget_bytes: usize,
    reason: SpillReason,
    aggregate_bytes: Option<usize>,
    source: Option<&ToolResultSource>,
    handle: Option<(&str, &str)>,
) -> String {
    let cap = match (reason, aggregate_bytes) {
        (SpillReason::Aggregate, Some(aggregate)) => format!(
            "against the {budget_bytes} bytes this turn had left of its {aggregate}-byte per-turn cap"
        ),
        _ => format!("against a {budget_bytes}-byte budget"),
    };

    // Both arms end with a trailing space so the write-safety sentence below joins with no
    // separator, exactly as the single-clause version of this function did.
    let recovery = match handle {
        Some((key, value)) => format!(
            "What was discarded is retained under {key} \"{value}\": agentResult pages the full \
             text by that id, so read it there instead of re-running {}. ",
            source_phrase(source)
        ),
        None => format!(
            "Re-run {} with narrower arguments {} to fetch it. ",
            source_phrase(source),
            narrowing_phrase(source)
        ),
    };

    format!(
        "Tool result too large to deliver: {original_bytes} bytes {cap}. The result was \
         discarded, not truncated: no part of it reached this transcript. {recovery}If this \
         call could have written anything, that write may already be applied \u{2014} re-read \
         before retrying."
    )
}

/// The honest line: what was dropped, which cap did it, and where the rest is
/// (`result-budget.ts:204` `spillNote`). Numbers only - no prose that could drift with a
/// locale - because a model parses this and a test asserts it byte for byte.
#[allow(
    clippy::too_many_arguments,
    reason = "the note quotes every count it names"
)]
fn spill_note(
    original_bytes: usize,
    budget_bytes: usize,
    head_bytes: usize,
    tail_bytes: usize,
    omitted_bytes: usize,
    reason: SpillReason,
    aggregate_bytes: Option<usize>,
    source: Option<&ToolResultSource>,
) -> String {
    // For an aggregate spill `budgetBytes` is the HEADROOM the ledger handed out, so the
    // note attributes it to the per-turn cap rather than to a second per-result limit an
    // operator never configured.
    let cap = match reason {
        SpillReason::Aggregate => Some(aggregate_bytes).flatten().map_or_else(
            || format!("by a {budget_bytes}-byte cap"),
            |aggregate| {
                format!(
                    "by a {budget_bytes}-byte budget set by this turn's {aggregate}-byte per-turn cap"
                )
            },
        ),
        SpillReason::Cap => format!("by a {budget_bytes}-byte cap"),
    };

    format!(
        "Cut {omitted_bytes} of {original_bytes} bytes from the middle {cap}; kept a \
         {head_bytes}-byte head and a {tail_bytes}-byte tail. The full text is not in this \
         transcript: re-run {} with narrower arguments to fetch it.",
        source_phrase(source)
    )
}

/// A UTF-16 ruler over one string. TypeScript's `keep` counts `content.length`, i.e. UTF-16
/// code units, and slices by code unit; a byte-based port would stop at a different window
/// on multi-byte content (`result-budget.test.ts:184` pins `'é'.repeat(200)` at a 300-byte
/// budget to a 12-byte head / 6-byte tail, which only the code-unit walk produces).
///
/// A unit boundary may fall between the two units of an astral character. The reference
/// slices there and then drops the lone surrogate half (`trimBrokenSurrogate` /
/// `trimBrokenLeadSurrogate`, `result-budget.ts:175-185`); Rust strings cannot hold half a
/// code point, so the same rule is folded into the two lookups below: the head ends before
/// a split character (its lone high half would be trimmed) and the tail starts after one
/// (its lone low half would be trimmed).
struct UnitMap<'a> {
    content: &'a str,
    /// Byte offset of every character, plus the string length as a sentinel.
    char_starts: Vec<usize>,
    /// Code units before every character, plus the total as a sentinel.
    unit_starts: Vec<usize>,
}

impl<'a> UnitMap<'a> {
    fn new(content: &'a str) -> Self {
        let mut char_starts = Vec::with_capacity(content.len() + 1);
        let mut unit_starts = Vec::with_capacity(content.len() + 1);
        let mut units = 0_usize;

        for (byte, character) in content.char_indices() {
            char_starts.push(byte);
            unit_starts.push(units);
            units += character.len_utf16();
        }

        char_starts.push(content.len());
        unit_starts.push(units);

        Self {
            content,
            char_starts,
            unit_starts,
        }
    }

    /// Total UTF-16 code units, the ruler `keep` is measured on.
    fn total_units(&self) -> usize {
        self.unit_starts[self.unit_starts.len() - 1]
    }

    /// Byte index that ends the HEAD at or before `units` code units: every character whose
    /// units are fully below the cut is kept, a character the cut splits is dropped.
    fn head_end(&self, units: usize) -> usize {
        let kept = self.unit_starts[1..].partition_point(|&end| end <= units);

        self.char_starts[kept]
    }

    /// Byte index that starts the TAIL at or after `units` code units: a character the cut
    /// splits is skipped, so the tail never opens with a lone low surrogate.
    fn tail_start(&self, units: usize) -> usize {
        let skipped =
            self.unit_starts[..self.unit_starts.len() - 1].partition_point(|&start| start < units);

        self.char_starts[skipped]
    }
}

/// Builds the envelope for one candidate preview length `keep` (code units, split head/tail)
/// (`result-budget.ts:231` `envelope`). Recomputing the note each time is what keeps the
/// byte loop honest: the note quotes the byte counts of the previews, so it changes with
/// `keep` and can never claim a cut that did not happen. `preserve_order` keeps this the TS
/// key order (`truncated`, `originalBytes`, `budgetBytes`, `note`, `content`, `tail`).
#[allow(
    clippy::too_many_arguments,
    reason = "one candidate of the reference envelope"
)]
fn envelope(
    units: &UnitMap<'_>,
    keep: usize,
    original_bytes: usize,
    budget_bytes: usize,
    reason: SpillReason,
    aggregate_bytes: Option<usize>,
    source: Option<&ToolResultSource>,
) -> String {
    let total = keep.min(units.total_units());
    let head_units = total * HEAD_PREVIEW_RATIO / (HEAD_PREVIEW_RATIO + TAIL_PREVIEW_RATIO);
    let tail_units = total - head_units;

    let head = &units.content[..units.head_end(head_units)];
    // `tailKeep > 0` matters: a zero window must stay the empty string, not the whole text.
    let tail = if tail_units > 0 {
        &units.content[units.tail_start(units.total_units() - tail_units)..]
    } else {
        ""
    };

    let head_bytes = utf8_byte_length(head);
    let tail_bytes = utf8_byte_length(tail);
    // A multi-byte character trimmed at a boundary, or an extreme budget, can make this
    // momentarily negative; the reference floors it at zero (`result-budget.ts:253`).
    let omitted_bytes = original_bytes.saturating_sub(head_bytes + tail_bytes);

    json!({
        "truncated": true,
        "originalBytes": original_bytes,
        "budgetBytes": budget_bytes,
        "note": spill_note(
            original_bytes,
            budget_bytes,
            head_bytes,
            tail_bytes,
            omitted_bytes,
            reason,
            aggregate_bytes,
            source,
        ),
        "content": head,
        "tail": tail,
    })
    .to_string()
}

/// Shared implementation behind [`bound_tool_result`] and the per-turn ledger
/// (`result-budget.ts:265` `boundWithReason`).
///
/// THIS IS THE SINGLE DECISION POINT for the JSON refusal (F-CUTTER): the per-result cap and
/// the aggregate spill both come through here, so there is no path in this crate that can
/// hand a middle-cut JSON document to the model.
///
/// THE CURRENCY (`result-budget.ts`'s "THE CURRENCY (T3)" note, ported 2026-11-28):
/// `budget_bytes` is a PAYLOAD budget, so every comparison below - the early return, both
/// shrink loops, and the ledger's tally - is against [`model_payload_bytes`], the number this
/// text occupies once it is serialized into the model request. `utf8_byte_length` stays what
/// the note QUOTES, which is why both measures appear here and only one of them gates.
fn bound_with_reason(
    content: &str,
    budget_bytes: usize,
    reason: SpillReason,
    aggregate_bytes: Option<usize>,
    source: Option<&ToolResultSource>,
) -> BoundedResult {
    let original_bytes = utf8_byte_length(content);

    // Small outputs are EXACT: no re-encoding, no normalization, no marker. The test is the
    // PAYLOAD measure (`result-budget.ts:678`), so a 640-byte quote-heavy window that escapes
    // to 962 bytes is compared as 962 - the direction that used to be unbudgeted drift. The
    // boundary stays INCLUSIVE for a document: JSON at exactly the budget is a result, not a
    // refusal.
    if model_payload_bytes(content) <= budget_bytes {
        return BoundedResult {
            content: content.to_owned(),
            truncated: false,
            original_bytes,
            rejected: None,
        };
    }

    // THE JSON RULE (F-CUTTER). A document that parses is a STRUCTURE, and a structure cut in
    // the middle is not that structure: the head ends inside a value, the tail starts inside
    // one, and whichever keys fell into the hole are simply absent from a message that still
    // reads like an answer (the stress probe recorded BOTH previews failing to parse). So the
    // document is refused rather than sliced, and the caller reports it: `completed_outcome`
    // turns it into a FAILED tool result, and the manual route answers the same failure shape
    // it answers every other tool failure with. Everything that does NOT parse keeps the
    // head/tail envelope exactly as before, because for prose both previews are real content.
    if is_json_document(content) {
        // C2: the recovery clause is chosen from the document itself. A handle-free document
        // produces `None` and the sentence below is the one every pinned Rust test asserts.
        let handle = retained_handle(content);
        let message = refusal_message(
            original_bytes,
            budget_bytes,
            reason,
            aggregate_bytes,
            source,
            handle.as_ref().map(|(key, id)| (*key, id.as_str())),
        );

        return BoundedResult {
            content: message.clone(),
            truncated: false,
            original_bytes,
            rejected: Some(ToolResultRejection {
                reason: ToolResultRejectionReason::OversizedJson,
                original_bytes,
                budget_bytes,
                message,
            }),
        };
    }

    let units = UnitMap::new(content);

    // One code unit can never encode to less than one byte - AFTER escaping either: the
    // widest escape JSON produces (`\u00XX`, `\udXXX`) is 6 bytes and the narrowest real
    // character is 1 - so a code-unit slice of `budget_bytes` is still an upper bound on a
    // preview pair that fits. Escaping of the previews only makes the envelope longer, hence
    // the shrink loops below.
    let mut keep = units.total_units().min(budget_bytes);
    let mut bounded = envelope(
        &units,
        keep,
        original_bytes,
        budget_bytes,
        reason,
        aggregate_bytes,
        source,
    );

    // Geometric shrink, then exact shrink: at most O(log n) + a few iterations, and it
    // terminates because every step strictly reduces `keep`. `Math.floor(keep * 0.9)` is
    // done with integers so a 300 KB result cannot drift on float rounding. Both loops measure
    // the ENVELOPE as it will be serialized (the TS rule this mirrors): the envelope is itself
    // JSON text, so its own quotes are escaped AGAIN on the wire, and a quote inside a PREVIEW
    // has already been escaped once by the envelope builder - `"x"` becomes `\"x\"` here and
    // `\\\"x\\\"` in the request body, four bytes for one byte of the tool's text. Measuring
    // the final string is the only way to know which of the two the caller is paying, and it is
    // never an under-count.
    while model_payload_bytes(&bounded) > budget_bytes && keep > 0 {
        keep = keep * 9 / 10;

        bounded = envelope(
            &units,
            keep,
            original_bytes,
            budget_bytes,
            reason,
            aggregate_bytes,
            source,
        );
    }

    while model_payload_bytes(&bounded) > budget_bytes && keep > 0 {
        keep -= 1;

        bounded = envelope(
            &units,
            keep,
            original_bytes,
            budget_bytes,
            reason,
            aggregate_bytes,
            source,
        );
    }

    // Extreme edge: the budget is smaller than the envelope's fixed overhead (~250 bytes,
    // most of it the note). Return the marker anyway - a truncated marker is more useful to
    // the model than silence, and the documented budgets are kilobytes.
    BoundedResult {
        content: bounded,
        truncated: true,
        original_bytes,
        rejected: None,
    }
}

/// Caps one model-facing result or result text to `budget_bytes` UTF-8 bytes
/// (`result-budget.ts:308` `boundToolResult`, without the `source` option).
#[must_use]
pub fn bound_tool_result(content: &str, budget_bytes: usize) -> BoundedResult {
    bound_tool_result_with_source(content, budget_bytes, None)
}

/// The same cap, naming the producing call in the envelope's `note`
/// (`result-budget.ts:308` `options.source`). The source only changes the wording of the
/// note, never the size rule, so a caller that cannot name the call gets the same cut with
/// a less specific line.
#[must_use]
pub fn bound_tool_result_with_source(
    content: &str,
    budget_bytes: usize,
    source: Option<&ToolResultSource>,
) -> BoundedResult {
    bound_with_reason(content, budget_bytes, SpillReason::Cap, None, source)
}

/// One turn's running tally of committed tool-result bytes
/// (`result-budget.ts:339` `ToolResultTurnBudget`).
///
/// WHY A LEDGER RATHER THAN A BATCH SCAN: results are committed one at a time as their
/// calls settle, and a provider request must contain an answer for EVERY call of the block,
/// so a result is never DROPPED and an already-committed message is never rewritten behind an
/// event that was already reported. The first results of a turn keep their per-result size;
/// once the turn's aggregate is spent each later result is spilled through the SAME envelope
/// at a budget equal to what is left.
///
/// "Never dropped" is NOT "never refused" (F-CUTTER): an oversized JSON document that reaches
/// [`ToolResultTurnBudget::commit`] is refused by the rule inside `bound_with_reason` - one of
/// the two caps it could not fit - and the refusal sentence is what the ledger books and the
/// turn delivers. Pairing still holds: the call gets exactly one answer, it is just an honest
/// one instead of two halves of a broken document.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToolResultTurnBudget {
    /// Bytes committed into this turn so far (envelope included), counted in PAYLOAD bytes -
    /// the same currency `aggregate` is declared in, which is the whole point of counting them
    /// that way.
    committed: usize,
    /// The aggregate this ledger enforces (`0` = no aggregate guard).
    aggregate: usize,
    /// The per-result cap the ledger applies before the aggregate headroom.
    per_result: usize,
}

/// Builds a turn ledger on the published budgets
/// (`result-budget.ts:361` `createToolResultTurnBudget`).
#[must_use]
pub fn create_tool_result_turn_budget() -> ToolResultTurnBudget {
    ToolResultTurnBudget::new(
        MODEL_TOOL_RESULTS_PER_TURN_BUDGET_BYTES,
        MODEL_TOOL_RESULT_BUDGET_BYTES,
    )
}

// ---------------------------------------------------------------------------
// THE CONTEXT-SCALED SIZING (`result-budget.ts:207-306`, compaction T5.2's sibling)
// ---------------------------------------------------------------------------

/// The shipped window the shares are ratios OF (`DEFAULT_MODEL_CONTEXT_TOKENS`, `:184`): the same
/// 200000 the compaction plugin's `contextLimit` default is, written as a literal on purpose -
/// core may not depend on the plugin tree, and a plugin default is an operator setting, not a
/// kernel fact. If that default moves, the two numbers have to move together.
pub const DEFAULT_MODEL_CONTEXT_TOKENS: f64 = 200_000.0;

/// `MODEL_TOKEN_BYTES` (`:171`): the estimate's 4 bytes-per-token rule the budgets derive from.
const MODEL_TOKEN_BYTES: f64 = 4.0;

/// The token decisions the byte constants are consequences of (`:207-208`).
const MODEL_TOOL_RESULT_BUDGET_TOKENS: f64 = 8_192.0;
const MODEL_TOOL_RESULTS_PER_TURN_BUDGET_TOKENS: f64 = 24_576.0;

/// The smallest budgets the sizing hands out whatever the window (`:225-226`): a caller sizing
/// against a 2,000-token window would otherwise get a per-result budget below the spill envelope's
/// own overhead, which means an envelope that cannot contain its own note.
const RESULT_BUDGET_MIN_BYTES: f64 = 4.0 * 1024.0;
const TURN_BUDGET_MIN_BYTES: f64 = 8.0 * 1024.0;

/// The two budgets for a window the operator configured differently, sized from the SAME shares
/// the shipped defaults use (`toolResultBudgetsForContextTokens`, `:306-318`): a host whose model
/// has a 32k window gets ~5.2k/~15.7k-token budgets instead of inheriting a number sized for
/// 200k, and a host with a 1M window is not punished for it. `context_tokens` is the window in
/// TOKENS; a non-finite or non-positive value falls back to the shipped default - an operator who
/// typed `0` means "use the default".
///
/// APPLIED TO `DEFAULT_MODEL_CONTEXT_TOKENS` THIS RETURNS THE PUBLISHED BYTE CONSTANTS EXACTLY
/// (32768 / 98304): the shares are the token figures over the default window, so the derivation
/// cannot drift from [`MODEL_TOOL_RESULT_BUDGET_BYTES`]. The per-turn aggregate is raised to hold
/// at least one full result, or the ledger would spill a result that fits on its own.
///
/// ADDITIVE, and deliberately NOT wired into a live request path: the reference harness applies
/// the FLAT constants internally and exports this helper for a host configuring its OWN caps
/// (`harness.ts:21689-21702`); this crate's flat budget owners (`completed_outcome`, the file
/// tools' page budgets) keep the flat figures, and the scaled sizing is the ported rule a future
/// window-aware call site reads instead of hand-scaling.
#[must_use]
pub fn tool_result_budgets_for_context_tokens(context_tokens: f64) -> (usize, usize) {
    let tokens = if context_tokens.is_finite() && context_tokens > 0.0 {
        context_tokens
    } else {
        DEFAULT_MODEL_CONTEXT_TOKENS
    };

    // The shares, computed the same way the reference computes them (token figure over the
    // default window), so the f64 arithmetic lands on the same values.
    let result_share = MODEL_TOOL_RESULT_BUDGET_TOKENS / DEFAULT_MODEL_CONTEXT_TOKENS;
    let turn_share = MODEL_TOOL_RESULTS_PER_TURN_BUDGET_TOKENS / DEFAULT_MODEL_CONTEXT_TOKENS;

    let per_result = (tokens * MODEL_TOKEN_BYTES * result_share)
        .floor()
        .max(RESULT_BUDGET_MIN_BYTES);
    let per_turn = (tokens * MODEL_TOKEN_BYTES * turn_share)
        .floor()
        .max(TURN_BUDGET_MIN_BYTES);

    (per_result as usize, per_turn.max(per_result) as usize)
}

/// [`create_tool_result_turn_budget`] sized for a model's declared context window
/// (`toolResultBudgetsForContextTokens` fed through [`ToolResultTurnBudget::new`]).
#[must_use]
pub fn create_tool_result_turn_budget_for_context(context_tokens: f64) -> ToolResultTurnBudget {
    let (per_result, per_turn) = tool_result_budgets_for_context_tokens(context_tokens);

    ToolResultTurnBudget::new(per_turn, per_result)
}

impl ToolResultTurnBudget {
    /// A ledger with explicit budgets. A non-positive `aggregate_bytes` disables the
    /// aggregate guard entirely (the per-result cap still applies), which is the honest
    /// reading of a corrupt or deliberately disabled setting; a non-positive
    /// `per_result_bytes` falls back to the published per-result cap.
    #[must_use]
    pub fn new(aggregate_bytes: usize, per_result_bytes: usize) -> Self {
        Self {
            committed: 0,
            aggregate: aggregate_bytes,
            per_result: if per_result_bytes == 0 {
                MODEL_TOOL_RESULT_BUDGET_BYTES
            } else {
                per_result_bytes
            },
        }
    }

    /// Payload bytes committed into this turn so far (the currency the aggregate is declared
    /// in, so a caller can compare this against `aggregate_bytes` without re-measuring).
    #[must_use]
    pub fn committed_bytes(&self) -> usize {
        self.committed
    }

    /// The aggregate this ledger enforces (`0` = no aggregate guard).
    #[must_use]
    pub fn aggregate_bytes(&self) -> usize {
        self.aggregate
    }

    /// Start the next turn's tally. A model request is the boundary.
    pub fn reset(&mut self) {
        self.committed = 0;
    }

    /// Bound ONE result for this turn and record what it cost
    /// (`result-budget.ts:378` `commit`). The per-result cap is applied FIRST and only then
    /// the aggregate headroom, so a result that fits both is byte-identical to
    /// [`bound_tool_result`]'s output.
    pub fn commit(
        &mut self,
        content: &str,
        budget_bytes: Option<usize>,
        source: Option<&ToolResultSource>,
    ) -> BoundedResult {
        // A caller may ask for a SMALLER per-result cap than the global one (a tool that
        // budgets its own output); the aggregate always applies.
        let requested = budget_bytes
            .filter(|budget| *budget > 0)
            .unwrap_or(self.per_result);
        let capped = bound_with_reason(content, requested, SpillReason::Cap, None, source);
        // The tally is kept in the SAME currency the cap is declared in (T3): counting the turn
        // in text bytes while capping each result in payload bytes would let the ledger
        // under-report what the request actually carries by the escape factor of every result
        // in it.
        let size = model_payload_bytes(&capped.content);

        // A REFUSAL is never spilled (F-CUTTER). The document is already gone and the sentence
        // that replaced it IS the delivery; re-cutting that sentence to whatever headroom the
        // turn had left would trade an actionable error for an envelope about an envelope. It
        // is booked at its own size, so an oversized JSON result costs the turn a few hundred
        // bytes instead of its whole (discarded) body - soft-bound past the line like every
        // other delivery, and the results behind it still fit.
        if capped.rejected.is_some() {
            self.committed += size;

            return capped;
        }

        if self.aggregate == 0 || self.committed + size <= self.aggregate {
            self.committed += size;

            return capped;
        }

        // The turn's remaining headroom, floored so the envelope still fits inside it: this
        // is a soft bound, and the only alternative to overshooting is dropping a result,
        // which provider pairing forbids.
        let remaining = self.aggregate.saturating_sub(self.committed);
        let spill_budget = requested.min(SPILL_MIN_BUDGET_BYTES.max(remaining));

        // Nothing left to gain: the per-result cap is already the tighter bound, so keep the
        // capped form rather than a pointless re-cut.
        if spill_budget >= requested {
            self.committed += size;

            return capped;
        }

        let spilled = bound_with_reason(
            content,
            spill_budget,
            SpillReason::Aggregate,
            Some(self.aggregate),
            source,
        );
        // A JSON document that fits the PER-RESULT cap but not this turn's headroom is refused
        // here rather than spilled (the rule lives in `bound_with_reason`, which is why one
        // decision covers both caps), and what gets booked is the short refusal sentence -
        // never the bytes of the document that did not fit.
        self.committed += model_payload_bytes(&spilled.content);

        spilled
    }
}

/// `serialize` (`harness.ts`): the string form of a tool value.
///
/// A JSON `null` stands in for the TypeScript `undefined` a tool may return, and both
/// produce the empty string - a tool that "returns nothing" must not put the text
/// `null` in front of the model.
#[must_use]
pub fn serialize_value(value: &Value) -> String {
    match value {
        Value::Null => String::new(),
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

/// A tool result with its envelopes peeled off (`tool-media.ts:151` `unwrapToolResult`).
///
/// Both brands peel in either nesting order, and each peels at most once (matching TS:
/// `media` is only extracted while absent, `panels` only while absent).
#[derive(Clone, Debug, Default)]
pub struct Extracted {
    /// The plain value the model reads.
    pub content: Value,
    /// Present (possibly empty) only when a `__toolUi` envelope was peeled.
    pub panels: Option<Vec<ToolUiPanel>>,
    /// Present (possibly empty) only when a `__toolMedia` envelope was peeled.
    pub media: Option<Vec<HarnessAttachment>>,
    /// The media envelope's `qualityReduced` sibling. It is metadata about the encoding, not an
    /// attachment field, so it is captured before the envelope is discarded.
    pub quality_reduced: bool,
}

/// True when `value` is an object carrying `brand` AND `content` - the two own-property
/// checks `toolUiOf`/`toolMediaOf` both require before treating a value as an envelope
/// (a forged brand with no `content` must travel untouched).
fn branded<'a>(value: &'a Value, brand: &str) -> Option<&'a Map<String, Value>> {
    let map = value.as_object()?;

    if map.contains_key(brand) && map.contains_key("content") {
        Some(map)
    } else {
        None
    }
}

/// Normalizes a `__toolUi` payload into panels, dropping what is not a panel
/// (`tool-ui.ts:192` `normalizeToolUiPanels`: unknown block types and malformed panels
/// are dropped rather than stringified).
fn normalize_panels(value: &Value) -> Vec<ToolUiPanel> {
    let Some(entries) = value.as_array() else {
        return Vec::new();
    };

    let mut panels: Vec<ToolUiPanel> = Vec::with_capacity(entries.len());

    for entry in entries {
        let Some(map) = entry.as_object() else {
            continue;
        };

        // A panel is id + slot + title + blocks; anything else is dropped whole, which
        // is exactly the fail-safe `normalizePanel` performs.
        let blocks_value = match map.get("blocks") {
            Some(Value::Array(blocks)) => blocks.clone(),
            _ => Vec::new(),
        };

        let blocks: Vec<ToolUiBlock> = blocks_value
            .iter()
            .filter_map(|block| serde_json::from_value::<ToolUiBlock>(block.clone()).ok())
            .collect();

        let id = match map.get("id") {
            Some(Value::String(text)) => text.clone(),
            _ => continue,
        };
        let title = match map.get("title") {
            Some(Value::String(text)) => text.clone(),
            _ => continue,
        };
        let slot = match map.get("slot") {
            Some(Value::String(text)) => text.clone(),
            _ => "right".to_owned(),
        };

        panels.push(ToolUiPanel {
            id,
            slot,
            title,
            blocks,
        });
    }

    panels
}

/// Decodes one media list, FAILING on the first entry that is not a complete attachment -
/// the reference's "never silently dropped" rule (`tool-media.ts:26-31`: a forged or
/// hand-built envelope is REJECTED, because "your 500 MB file was downloaded but the model
/// never saw it" is a silent omission). The thrown sentence is the reference's own
/// (`tool-media.ts:77`, `validateMedia`): `Cannot attach tool media: {detail}`, where the
/// detail is this crate's validator wording - serde's decode failure for an entry, and the
/// shared `attachments must be an array.` (`attachments.ts:516`) for a list that is not
/// one. The download-profile byte bounds stay the dispatch gate's job
/// ([`tool_media_cap_refusal`]), which runs this peel too.
fn normalize_media(value: &Value) -> Result<Vec<HarnessAttachment>, String> {
    let Some(entries) = value.as_array() else {
        return Err("attachments must be an array.".to_owned());
    };

    let mut media: Vec<HarnessAttachment> = Vec::with_capacity(entries.len());

    for entry in entries {
        match serde_json::from_value::<HarnessAttachment>(entry.clone()) {
            Ok(attachment) => media.push(attachment),
            Err(error) => return Err(error.to_string()),
        }
    }

    Ok(media)
}

/// Peels `__toolMedia` and `__toolUi` until the plain value remains
/// (`unwrapToolResult`).
///
/// # Errors
///
/// The `Cannot attach tool media: {detail}` sentence when a `__toolMedia` list is not an
/// array or one of its entries is not a complete attachment (`tool-media.ts:118-120`:
/// REJECTED, never silently dropped).
pub fn unwrap_tool_result(value: Value) -> Result<Extracted, String> {
    let mut content = value;
    let mut panels: Option<Vec<ToolUiPanel>> = None;
    let mut media: Option<Vec<HarnessAttachment>> = None;
    let mut quality_reduced = false;

    loop {
        if media.is_none()
            && let Some(envelope) = branded(&content, TOOL_MEDIA_BRAND)
        {
            // Sibling envelope fields are not attachments. Preserve the reduction bit before
            // replacing `content` with the envelope's ordinary payload.
            quality_reduced |= envelope
                .get("qualityReduced")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            media = Some(
                normalize_media(envelope.get(TOOL_MEDIA_BRAND).unwrap_or(&Value::Null))
                    .map_err(|detail| format!("Cannot attach tool media: {detail}"))?,
            );
            content = envelope.get("content").cloned().unwrap_or(Value::Null);
            continue;
        }

        if panels.is_none()
            && let Some(envelope) = branded(&content, TOOL_UI_BRAND)
        {
            panels = Some(normalize_panels(
                envelope.get(TOOL_UI_BRAND).unwrap_or(&Value::Null),
            ));
            content = envelope.get("content").cloned().unwrap_or(Value::Null);
            continue;
        }

        break;
    }

    Ok(Extracted {
        content,
        panels,
        media,
        quality_reduced,
    })
}

/// The event/catalogue projection of media: identity and size, never the bytes
/// (`tool-media.ts:125` `toolMediaDescriptors`).
#[must_use]
pub fn tool_media_descriptors(media: &[HarnessAttachment]) -> Vec<ToolMediaDescriptor> {
    media
        .iter()
        .map(|attachment| ToolMediaDescriptor {
            id: attachment.id.clone(),
            kind: attachment.kind,
            name: attachment.name.clone(),
            mime: attachment.mime.clone(),
            size: attachment.size,
            // Ordinary attachments are not reduced; the envelope marker is applied only by
            // `media_value_with_quality` when the screenshot ladder actually degraded them.
            quality_reduced: false,
        })
        .collect()
}

/// Media the wire may carry as an untyped value (the ports seam keeps `Option<Value>`
/// so a tool can attach descriptors without a transcript owning the bytes).
#[must_use]
pub fn media_value(media: &[HarnessAttachment]) -> Value {
    Value::Array(
        tool_media_descriptors(media)
            .into_iter()
            .filter_map(|descriptor| serde_json::to_value(descriptor).ok())
            .collect(),
    )
}

/// Project media without losing the envelope's reduction marker. The ports seam is untyped, so
/// each descriptor carries the sibling bit when it is present; ordinary media projection stays
/// byte-for-byte unchanged when `qualityReduced` is absent or false. The typed field is the
/// handoff consumed by `turn.rs::value_to_media`, so the JSON→turn→projector path cannot drop it.
#[must_use]
pub fn media_value_with_quality(media: &[HarnessAttachment], quality_reduced: bool) -> Value {
    // Stamp the typed descriptor before serializing it. Serde omits `false` and emits the
    // camelCase `qualityReduced: true` marker only for a degraded capture.
    Value::Array(
        tool_media_descriptors(media)
            .into_iter()
            .map(|mut descriptor| {
                descriptor.quality_reduced = quality_reduced;
                descriptor
            })
            .filter_map(|descriptor| serde_json::to_value(descriptor).ok())
            .collect(),
    )
}

// ---------------------------------------------------------------------------
// The download-profile cap gate (P0 delivery fix, spec §2)
// ---------------------------------------------------------------------------

/// The decoded byte length of a base64 text WITHOUT decoding it - the same arithmetic as
/// `crate::attachments`' private `decoded_bytes`: whole 4-character groups of 3 bytes, less the
/// trailing padding run. Saturating, so a hostile length cannot overflow the sizing.
fn download_decoded_bytes(data: &str) -> usize {
    let padding = usize::from(data.ends_with("==")) * 2
        + usize::from(!data.ends_with("==") && data.ends_with('='));

    (data.len() / 4).saturating_mul(3).saturating_sub(padding)
}

/// The download-profile refusal for one media list, in the reference's gate ORDER
/// (`validateAttachments`, `attachments.ts:511-557`): the count gate first, then each entry's
/// byte gates (`readAttachment`'s cheap ceiling and decoded-byte ceiling, `:479-494`), then the
/// per-list total. The MESSAGES are the reference's verbatim, because the dispatch turns one into
/// the same `Tool "<name>" failed: <message>` sentence the TS `toolMedia` throw produces.
///
/// WHAT THIS GATE IS NOT: it is not the grammar validator. Id/marker/name/MIME grammars, the
/// canonical-base64 rule, the declared-size equality and the magic signatures stay where they
/// live (`crate::attachments`, re-run at the wire boundary). A NON-canonical `data` is measured
/// by this arithmetic anyway - an approximation the grammar stage corrects - so only the cap
/// verdicts are ported here.
#[must_use]
pub fn download_media_refusal(media: &[HarnessAttachment]) -> Option<String> {
    // `attachments.ts:519-521`: the count gate runs before any entry is read.
    if media.len() > MAX_DOWNLOAD_ATTACHMENTS {
        return Some(format!(
            "attachments may contain at most {MAX_DOWNLOAD_ATTACHMENTS} entries; received {}.",
            media.len()
        ));
    }

    let mut total: u64 = 0;

    for (index, attachment) in media.iter().enumerate() {
        let label = format!("attachments[{index}]");

        // `attachments.ts:479-481`: the cheap ceiling BEFORE any scan.
        if attachment.data.len() > DOWNLOAD_BASE64_CEILING {
            return Some(format!(
                "{label}.data exceeds the {MAX_DOWNLOAD_ATTACHMENT_BYTES}-byte attachment limit."
            ));
        }

        // `attachments.ts:492-494`: the DECODED length is what the cap measures, never the
        // base64 text (the ~4/3 expansion must not collide with the ceiling).
        let decoded = u64::try_from(download_decoded_bytes(&attachment.data)).unwrap_or(u64::MAX);

        if decoded > MAX_DOWNLOAD_ATTACHMENT_BYTES {
            return Some(format!(
                "{label}.data is {decoded} bytes, above the {MAX_DOWNLOAD_ATTACHMENT_BYTES}-byte attachment limit."
            ));
        }

        total = total.saturating_add(decoded);
    }

    // `attachments.ts:546-551`: the per-list total. With the per-attachment and count caps above
    // it this fires only AT the boundary (4 x 20 MiB = 80 MiB is admitted; one byte more of any
    // entry would already have been refused per-entry), so it is ported for parity, not reach.
    if total > MAX_DOWNLOAD_TOTAL_ATTACHMENT_BYTES {
        return Some(format!(
            "attachments total {total} bytes, above the {MAX_DOWNLOAD_TOTAL_ATTACHMENT_BYTES}-byte per-turn limit."
        ));
    }

    None
}

/// The refusal for one tool RESULT's `__toolMedia`, if it cannot commit: a cap breach OR a
/// malformed envelope.
///
/// This is the dispatch gate (`tools::mod`): it peels the envelope exactly as
/// [`unwrap_tool_result`] does - the value is cloned because the peel walks it by reference and
/// the cap check needs the parsed attachments - and refuses when the media list breaks the
/// download profile. A MALFORMED list (not an array, or an entry that is not a complete
/// attachment) fails with the reference's `Cannot attach tool media: {detail}` sentence
/// (`tool-media.ts:77`), which the gate turns into the same `Tool "<name>" failed: ...`
/// delivery the TS `toolMediaOf` throw lands in - the residual "never silently dropped" fix.
/// `None` means the result may commit.
#[must_use]
pub fn tool_media_cap_refusal(value: &Value) -> Option<String> {
    match unwrap_tool_result(value.clone()) {
        Err(detail) => Some(detail),
        Ok(extracted) => download_media_refusal(&extracted.media.unwrap_or_default()),
    }
}

/// Validates the decoded `__toolMedia` attachments with the same native grammar used at the
/// transcript/upload boundary. The download cap gate above measures sizes but deliberately does not
/// prove marker/id/name/MIME/base64/signature validity; remote callback results use this second gate
/// before committing the native outcome. Malformed envelopes are left to `tool_media_cap_refusal` so
/// their established error sentence and precedence remain unchanged.
#[must_use]
pub fn tool_media_grammar_refusal(value: &Value) -> Option<String> {
    let extracted = unwrap_tool_result(value.clone()).ok()?;
    let media = extracted.media?;
    if let Err(error) = crate::attachments::validate_attachments(&media) {
        return Some(format!("Cannot attach tool media: {}", error.message));
    }
    None
}

/// The committed form of a SUCCESSFUL tool body: unwrap the envelopes, serialize, bound
/// to the model budget, and stamp the measured span (`deliverTask`'s `completed`
/// branch, `harness.ts:5031-5092`).
///
/// F-CUTTER - THE DOOR the finding is about: when the budget REFUSED the value (an oversized
/// JSON document, `rejected` set) the call is a FAILED one, not a completed one. A value that
/// never reached the model must not be reported as an answer, because `ok` is what every
/// consumer here derives the outcome from - `turn.rs:673` turns it into
/// `HarnessToolOutcome::{Completed, Failed}` and the `isError` flag the provider reads, and
/// `api/session_tools.rs:432` turns it into the route's `ok: false` failure body. Both doors
/// are automatic once `ok` is honest, so no routing site needs its own JSON check.
///
/// The human half survives: `panels` and `media` travel on their own bounded channels, never
/// as capped text, so a refusal costs the model a document and costs the UI nothing
/// (`harness.ts:10462-10478`). The measured span is kept too - the call DID run.
#[must_use]
pub fn completed_outcome(value: Value, started: Instant) -> ToolExecOutcome {
    completed_outcome_with_budget(value, started, MODEL_TOOL_RESULT_BUDGET_BYTES)
}

/// [`completed_outcome`] with an explicit per-result budget.
///
/// The ONE caller that asks for a different budget is the `actionRequest` BATCH form
/// (`crate::tools::mod`'s dispatch): its compact `{answers:[...]}` document can carry ten
/// free-text answers of up to 4,000 characters each, so it is delivered against
/// [`crate::contract::ACTION_BATCH_RESULT_BUDGET_BYTES`] (320 KiB) while the legacy
/// single-question form and every other tool keep [`MODEL_TOOL_RESULT_BUDGET_BYTES`] (32 KiB).
/// The cap is still spent through the same [`bound_tool_result`] decision point, so an
/// oversized batch document is REFUSED whole (never sliced) exactly like any other JSON
/// result; the larger number only moves the ceiling.
#[must_use]
pub fn completed_outcome_with_budget(
    value: Value,
    started: Instant,
    budget_bytes: usize,
) -> ToolExecOutcome {
    let extracted = match unwrap_tool_result(value) {
        Ok(extracted) => extracted,
        // A MALFORMED `__toolMedia` fails the call with the reference's sentence
        // (`tool-media.ts:77`), the shape the reference's throw takes at the delivery
        // boundary. The dispatch gate (`tools::mod`) normally refuses the value before it
        // reaches here and names the tool; this arm is the direct-caller shape: the sentence
        // itself, no media, `ok: false`.
        Err(detail) => {
            return ToolExecOutcome {
                ok: false,
                content: detail.clone(),
                panels: None,
                media: None,
                attachments: Vec::new(),
                error: Some(detail),
                duration_ms: elapsed_millis(started),
                result_ok: None,
            };
        }
    };
    let bounded = bound_tool_result(&serialize_value(&extracted.content), budget_bytes);
    let quality_reduced = extracted.quality_reduced;
    let media = extracted.media.unwrap_or_default();
    let panels = extracted.panels;

    // The refusal sentence is `bounded.content`; the descriptor is the same sentence plus the
    // two sizes, and `error` quotes the descriptor so the wire's error text is the budget's
    // own wording rather than a re-derivation of it.
    let refused = bounded.rejected.is_some();
    let error = bounded.rejected.map(|rejection| rejection.message);

    ToolExecOutcome {
        result_ok: None,
        ok: !refused,
        content: bounded.content,
        panels: panels.map(|entries| {
            Value::Array(
                entries
                    .into_iter()
                    .filter_map(|panel| serde_json::to_value(panel).ok())
                    .collect(),
            )
        }),
        media: if media.is_empty() {
            None
        } else {
            Some(media_value_with_quality(&media, quality_reduced))
        },
        // P0 delivery fix (spec §2): the BYTES ride the outcome, not only the descriptor
        // projection above. `turn.rs` commits these on `HarnessMessage::Tool`; the event and the
        // HTTP routes keep reading `media`, so an attachment-less tool's outcome is unchanged.
        attachments: media,
        error,
        duration_ms: elapsed_millis(started),
    }
}

/// The committed form of a FAILED tool body (`deliverTask`'s `failed` branch): the text
/// the model reads is the wrapped failure, still budgeted, and the measured span is the
/// run's.
///
/// A failure message that is itself an oversized JSON document gets REFUSED by the same rule
/// (`result-budget.ts:649` `boundErrorMessage`), which only swaps the delivered text for the
/// refusal sentence; the outcome is already failed, so nothing here has to branch.
#[must_use]
pub fn failed_outcome(name: &str, message: &str, started: Instant) -> ToolExecOutcome {
    let bounded = bound_tool_result(
        &format!("Tool \"{name}\" failed: {message}"),
        MODEL_TOOL_RESULT_BUDGET_BYTES,
    );

    ToolExecOutcome {
        result_ok: None,
        ok: false,
        content: bounded.content.clone(),
        panels: None,
        media: None,
        // A failed call carries no media: the failure sentence replaced the whole envelope
        // (spec §2: `failed_outcome`/`rejected_outcome` set an empty list).
        attachments: Vec::new(),
        error: Some(bounded.content),
        duration_ms: elapsed_millis(started),
    }
}

/// The committed form of a call that NEVER EXECUTED (`harness.ts:5107`
/// `immediateResult` with `outcome: 'rejected'`): the explanation is the content, and
/// `duration_ms` stays 0 to state "this call did not run", which is what the turn
/// engine turns into an absent `durationMs` on the event.
#[must_use]
pub fn rejected_outcome(message: &str) -> ToolExecOutcome {
    let bounded = bound_tool_result(message, MODEL_TOOL_RESULT_BUDGET_BYTES);

    ToolExecOutcome {
        result_ok: None,
        ok: false,
        content: bounded.content.clone(),
        panels: None,
        media: None,
        // A call that never executed carries no media (spec §2).
        attachments: Vec::new(),
        error: Some(bounded.content),
        duration_ms: 0,
    }
}

/// Wall clock from a tool's entry point, clamped at zero (`deliverTask`'s
/// `Math.max(0, Date.now() - task.startedAt)`).
#[must_use]
pub fn elapsed_millis(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)
}

// ---------------------------------------------------------------------------
// Argument helpers shared by every body
//
// TS reads `context.parameters`, which the runtime has already unwrapped from the
// schema's single property (`tools/README`'s "single-property rule"). The Rust seam
// hands the parsed JSON through unchanged, so each body uses these helpers to read the
// shape it documents. A missing/mis-typed value is a REFUSAL with TS's own wording
// where TS states one.
// ---------------------------------------------------------------------------

/// The `parameters` value an argument object carries, applying the single-property rule
/// in reverse: a body that documents one property accepts either the wrapper object or
/// the bare value (TS's direct-call path passes the bare value).
#[must_use]
pub fn argument_value<'a>(arguments: &'a Value, property: &str) -> Option<&'a Value> {
    match arguments {
        Value::Object(map) => map.get(property),
        Value::Null => None,
        other => Some(other),
    }
}

/// Reads a required string argument.
///
/// # Errors
///
/// The refusal text naming the tool and the argument.
pub fn required_text(arguments: &Value, property: &str, tool_name: &str) -> Result<String, String> {
    match argument_value(arguments, property) {
        Some(Value::String(text)) => Ok(text.clone()),
        _ => Err(format!(
            "{tool_name} {property} must be a string; received {}.",
            type_of(arguments)
        )),
    }
}

/// Reads an optional string argument.
#[must_use]
pub fn optional_text(arguments: &Value, property: &str) -> Option<String> {
    match argument_value(arguments, property) {
        Some(Value::String(text)) => Some(text.clone()),
        _ => None,
    }
}

/// Reads an integer argument with TS's bounded-refusal wording
/// (`read.tool.ts:267` `readInteger`).
///
/// # Errors
///
/// Names the field and the received value.
pub fn bounded_integer(
    arguments: &Value,
    property: &str,
    default: i64,
    minimum: i64,
    maximum: i64,
) -> Result<i64, String> {
    let Some(value) = argument_value(arguments, property) else {
        return Ok(default);
    };

    match value {
        Value::Number(number) => {
            let Some(parsed) = number.as_i64() else {
                return Err(format!(
                    "{property} must be an integer between {minimum} and {maximum}; received {number}."
                ));
            };

            if parsed < minimum || parsed > maximum {
                return Err(format!(
                    "{property} must be an integer between {minimum} and {maximum}; received {parsed}."
                ));
            }

            Ok(parsed)
        }
        Value::Null => Ok(default),
        other => Err(format!(
            "{property} must be an integer between {minimum} and {maximum}; received {}.",
            type_of(other)
        )),
    }
}

/// Reads an optional string list argument (a bare string is accepted as one entry,
/// which is what `gitDiff`'s `oneOf` contract states).
#[must_use]
pub fn string_list(arguments: &Value, property: &str) -> Option<Vec<String>> {
    match argument_value(arguments, property) {
        Some(Value::Array(entries)) => Some(
            entries
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect(),
        ),
        Some(Value::String(text)) => Some(vec![text.clone()]),
        _ => None,
    }
}

/// Reads a boolean flag (absent is false).
#[must_use]
pub fn flag(arguments: &Value, property: &str) -> bool {
    matches!(argument_value(arguments, property), Some(Value::Bool(true)))
}

/// The JavaScript-ish type name TS interpolates into its refusals.
#[must_use]
pub fn type_of(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contract::ToolUiKeyValueItem;

    /// One envelope, parsed. The shape is a contract: a model may read it and a host may
    /// render it, so the key set is asserted, not assumed (`result-budget.test.ts:38`).
    fn envelope_of(content: &str) -> Value {
        serde_json::from_str(content).expect("a truncated result stays valid JSON")
    }

    /// The named source the harness holds at a delivery site (`ToolResultSource`).
    fn source(name: &str, call_id: &str) -> ToolResultSource {
        ToolResultSource::named(name, call_id)
    }

    // ── `describe('boundToolResult')` ────────────────────────────────────────────────────

    /// C1/R4: the boot document's `tool_result_bytes` and the number the cutter actually applies
    /// are ONE constant, and that constant is the TypeScript contract's 32,768
    /// (`harness-api.ts:231` `HARNESS_SERVICE_LIMITS`, `harness-server.swagger.yaml:296`).
    /// The two arms below are the contract's behaviour at that line: the byte OVER it is
    /// bounded, and the kind of bound depends on whether the text parses as JSON
    /// (`result-budget.ts` F-CUTTER) - a document is refused, prose is cut head/tail.
    #[test]
    fn the_published_budget_is_the_enforced_one_and_one_byte_over_is_bounded() {
        // Published == enforced: `contract::service_limits()` publishes
        // `PUBLISHED_TOOL_RESULT_BYTES`, and every delivery site calls the cutter with
        // `MODEL_TOOL_RESULT_BUDGET_BYTES`.
        assert_eq!(
            usize::try_from(crate::contract::PUBLISHED_TOOL_RESULT_BYTES).ok(),
            Some(MODEL_TOOL_RESULT_BUDGET_BYTES)
        );
        assert_eq!(crate::contract::service_limits().tool_result_bytes, 32_768);

        // Prose, 1 byte over: an exact head/tail envelope, and the envelope itself respects
        // the cap rather than merely claiming to.
        let prose = "z".repeat(32_769);
        let cut = bound_tool_result_with_source(
            &prose,
            usize::try_from(crate::contract::PUBLISHED_TOOL_RESULT_BYTES).expect("fits usize"),
            Some(&source("dump", "c1")),
        );

        assert_eq!(cut.original_bytes, 32_769);
        assert!(cut.truncated);
        assert!(cut.rejected.is_none(), "prose is cut, never refused");
        assert_eq!(
            envelope_of(&cut.content),
            json!({
                "truncated": true,
                "originalBytes": 32_769,
                "budgetBytes": 32_768,
                "note": "Cut 3278 of 32769 bytes from the middle by a 32768-byte cap; kept a 22118-byte head and a 7373-byte tail. The full text is not in this transcript: re-run tool 'dump' (call c1) with narrower arguments to fetch it.",
                "content": "z".repeat(22_118),
                "tail": "z".repeat(7_373),
            })
        );
        assert!(utf8_byte_length(&cut.content) <= 32_768);

        // A JSON document, 1 byte over: REFUSED, not cut, and the refusal is the whole delivery.
        let doc = format!("{{\"data\":\"{}\"}}", "q".repeat(32_769 - 11));

        assert_eq!(utf8_byte_length(&doc), 32_769);
        assert_eq!(
            bound_tool_result(&doc, MODEL_TOOL_RESULT_BUDGET_BYTES),
            BoundedResult {
                content: "Tool result too large to deliver: 32769 bytes against a 32768-byte \
                          budget. The result was discarded, not truncated: no part of it reached \
                          this transcript. Re-run the tool call with narrower arguments (smaller \
                          limit, fewer ids, narrower fields) to fetch it. If this call could have \
                          written anything, that write may already be applied \u{2014} re-read \
                          before retrying."
                    .to_owned(),
                truncated: false,
                original_bytes: 32_769,
                rejected: Some(ToolResultRejection {
                    reason: ToolResultRejectionReason::OversizedJson,
                    original_bytes: 32_769,
                    budget_bytes: 32_768,
                    message: "Tool result too large to deliver: 32769 bytes against a 32768-byte \
                              budget. The result was discarded, not truncated: no part of it \
                              reached this transcript. Re-run the tool call with narrower \
                              arguments (smaller limit, fewer ids, narrower fields) to fetch it. \
                              If this call could have written anything, that write may already be \
                              applied \u{2014} re-read before retrying."
                        .to_owned(),
                }),
            }
        );
    }

    /// `result-budget.test.ts:44-56`: the default is 32 KiB of UTF-8 — TS's
    /// `MODEL_TOOL_RESULT_BUDGET_TOKENS` (8,192) × `MODEL_TOKEN_BYTES` (4) — and a small
    /// result comes back with no marker and no re-encoding.
    #[test]
    fn the_budget_is_32_kib_and_a_small_result_is_byte_exact() {
        assert_eq!(MODEL_TOOL_RESULT_BUDGET_BYTES, 32_768);
        assert_eq!(
            bound_tool_result("hello", MODEL_TOOL_RESULT_BUDGET_BYTES),
            BoundedResult {
                content: "hello".to_owned(),
                truncated: false,
                original_bytes: 5,
                rejected: None
            }
        );
        assert_eq!(
            bound_tool_result("", MODEL_TOOL_RESULT_BUDGET_BYTES),
            BoundedResult {
                content: String::new(),
                truncated: false,
                original_bytes: 0,
                rejected: None
            }
        );

        // A JSON result is not re-encoded: the exact same string comes back.
        assert_eq!(
            bound_tool_result("{\"a\":1}", MODEL_TOOL_RESULT_BUDGET_BYTES),
            BoundedResult {
                content: "{\"a\":1}".to_owned(),
                truncated: false,
                original_bytes: 7,
                rejected: None
            }
        );
    }

    /// `result-budget.test.ts:58-64`: the aggregate is 3x the per-result cap — TS's
    /// "three full results per turn" (`MODEL_TOOL_RESULTS_PER_TURN_BUDGET_TOKENS` 24,576 over
    /// `MODEL_TOOL_RESULT_BUDGET_TOKENS` 8,192) — and that relationship IS the design, so it is
    /// pinned as arithmetic.
    #[test]
    fn the_per_turn_aggregate_is_published_next_to_the_per_result_cap() {
        assert_eq!(MODEL_TOOL_RESULTS_PER_TURN_BUDGET_BYTES, 98_304);
        assert_eq!(
            MODEL_TOOL_RESULTS_PER_TURN_BUDGET_BYTES,
            MODEL_TOOL_RESULT_BUDGET_BYTES * 3
        );
    }

    /// `result-budget.test.ts:66-73`: the boundary is INCLUSIVE - exactly at the budget is
    /// untouched, one byte over is truncated.
    #[test]
    fn a_result_exactly_at_the_budget_is_left_untouched() {
        let exact = "x".repeat(100);

        assert_eq!(
            bound_tool_result(&exact, 100),
            BoundedResult {
                content: exact.clone(),
                truncated: false,
                original_bytes: 100,
                rejected: None
            }
        );
        assert!(bound_tool_result(&"x".repeat(101), 100).truncated);
    }

    /// `result-budget.test.ts:121-152`: the whole envelope, byte for byte, naming the call.
    /// The shrink loop settles on a 66-byte head and a 23-byte tail out of a 400-byte PAYLOAD
    /// budget: the envelope's own 18 quotes are billed too, so the pair the raw-byte measure
    /// produced (74 + 25) no longer fits. The numbers are the rule's output, not a range, and
    /// they are the TS pin exactly.
    #[test]
    fn an_over_budget_result_becomes_an_exact_envelope_naming_the_call() {
        let bounded =
            bound_tool_result_with_source(&"y".repeat(1_000), 400, Some(&source("read", "c1")));

        assert_eq!(
            bounded,
            BoundedResult {
                content: format!(
                    "{{\"truncated\":true,\"originalBytes\":1000,\"budgetBytes\":400,\"note\":\
                     \"Cut 911 of 1000 bytes from the middle by a 400-byte cap; kept a 66-byte head \
                     and a 23-byte tail. The full text is not in this transcript: re-run tool \
                     'read' (call c1) with narrower arguments to fetch it.\",\"content\":\"{}\",\"tail\":\"{}\"}}",
                    "y".repeat(66),
                    "y".repeat(23)
                ),
                truncated: true,
                original_bytes: 1_000,
                rejected: None,
            }
        );

        // Key set AND order, because a model may parse the envelope.
        let parsed = envelope_of(&bounded.content);

        assert_eq!(
            parsed
                .as_object()
                .expect("an object")
                .keys()
                .collect::<Vec<_>>(),
            vec![
                "truncated",
                "originalBytes",
                "budgetBytes",
                "note",
                "content",
                "tail"
            ]
        );
        assert_eq!(
            parsed["note"],
            "Cut 911 of 1000 bytes from the middle by a 400-byte cap; kept a 66-byte head and a 23-byte tail. The full text is not in this transcript: re-run tool 'read' (call c1) with narrower arguments to fetch it."
        );
        assert_eq!(parsed["content"], "y".repeat(66));
        assert_eq!(parsed["tail"], "y".repeat(23));
        // THE POINT OF THE CURRENCY: the budget bounds the DELIVERED bytes (400), not the
        // text's own bytes (382). The 18-byte difference is the envelope's own quotes, which
        // the provider bills and the raw measure never charged to anything.
        assert_eq!(model_payload_bytes(&bounded.content), 400);
        assert_eq!(utf8_byte_length(&bounded.content), 382);
    }

    /// `result-budget.test.ts:154-176`: the manual tool route has no transcript and no call
    /// id, so the note says only "the tool call" - and a LONGER identity string buys a BIGGER
    /// preview, which is the ordering this pin exists for. Both halves are exact.
    #[test]
    fn the_refetch_line_degrades_when_the_call_cannot_be_named() {
        let unnamed = envelope_of(&bound_tool_result(&"y".repeat(1_000), 400).content);

        assert_eq!(
            unnamed["note"],
            "Cut 911 of 1000 bytes from the middle by a 400-byte cap; kept a 66-byte head and a 23-byte tail. The full text is not in this transcript: re-run the tool call with narrower arguments to fetch it."
        );
        assert_eq!(unnamed["content"], "y".repeat(66));
        assert_eq!(unnamed["tail"], "y".repeat(23));

        // A partial identity is still an identity: each form names what it knows, and the
        // shorter identity string buys 8 more head bytes and 2 more tail bytes.
        let only_id = ToolResultSource {
            name: None,
            call_id: Some("c9".to_owned()),
        };

        assert_eq!(
            envelope_of(
                &bound_tool_result_with_source(&"y".repeat(1_000), 400, Some(&only_id)).content
            )["note"],
            "Cut 901 of 1000 bytes from the middle by a 400-byte cap; kept a 74-byte head and a 25-byte tail. The full text is not in this transcript: re-run the call c9 with narrower arguments to fetch it."
        );

        let only_name = ToolResultSource {
            name: Some("grep".to_owned()),
            call_id: None,
        };

        assert_eq!(
            envelope_of(
                &bound_tool_result_with_source(&"y".repeat(1_000), 400, Some(&only_name)).content
            )["note"],
            "Cut 901 of 1000 bytes from the middle by a 400-byte cap; kept a 74-byte head and a 25-byte tail. The full text is not in this transcript: re-run tool 'grep' with narrower arguments to fetch it."
        );
    }

    /// `result-budget.test.ts:177-211` (F-CUTTER). This REPLACES the old
    /// `both_ends_of_a_json_document_survive_the_cut` pin, which asserted the behavior this
    /// rule removed: this very fixture was the one the head/tail split was praised for - a
    /// `read` page whose opening structure AND trailing `nextLine` were said to survive the
    /// cut. They did survive, as TEXT, but neither half parses (the head ends inside the
    /// `content` string, the tail starts inside it) and the 1,398 bytes in the hole were gone
    /// with no cursor, so the "still valid JSON" claim was about the ENVELOPE and never about
    /// the document inside it. A structure that does not fit is now REFUSED.
    /// C2 (2026-11-26) — the OTHER recovery clause, mirrored from the TS twin. A refused document
    /// that carries its own retained address (`branchId`, or `invocationId`) is pointed AT that
    /// address instead of at a re-run: the branch/ledger record still holds the answer and pages
    /// it, so the old advice cost the model a second fork or child run. The second half of this
    /// test is the half every pre-C2 test above depends on: an object with NEITHER key keeps the
    /// historical sentence byte for byte.
    #[test]
    fn a_refused_document_that_names_a_retained_branch_is_pointed_at_that_branch() {
        let doc =
            json!({ "branchId": "branch-1", "threadId": "branch-1", "content": "x".repeat(80) })
                .to_string();

        assert_eq!(utf8_byte_length(&doc), 138);

        let refusal = "Tool result too large to deliver: 138 bytes against a 40-byte budget. \
                       The result was discarded, not truncated: no part of it reached this \
                       transcript. What was discarded is retained under branchId \"branch-1\": \
                       agentResult pages the full text by that id, so read it there instead of \
                       re-running tool 'threadFork' (call f1). If this call could have written \
                       anything, that write may already be applied \u{2014} re-read before retrying.";

        let bounded = bound_tool_result_with_source(&doc, 40, Some(&source("threadFork", "f1")));

        assert_eq!(bounded.content, refusal);
        assert!(bounded.rejected.is_some());
        // The re-run advice is GONE from this arm — it is the sentence that was wrong here.
        assert!(!bounded.content.contains("narrower arguments"));

        // THE ARM THAT DID NOT FIRE. Same shape (a JSON object over budget), no handle keys, and
        // therefore the byte-identical sentence every test above pins.
        let plain = json!({ "id": "thing-1", "body": "z".repeat(80) }).to_string();

        assert_eq!(utf8_byte_length(&plain), 106);

        let bounded = bound_tool_result_with_source(&plain, 40, Some(&source("read", "r1")));

        assert_eq!(
            bounded.content,
            "Tool result too large to deliver: 106 bytes against a 40-byte budget. The result was \
             discarded, not truncated: no part of it reached this transcript. Re-run tool 'read' \
             (call r1) with narrower arguments (smaller limit, fewer ids, narrower fields) to fetch \
             it. If this call could have written anything, that write may already be applied \u{2014} re-read \
             before retrying."
        );
        assert!(!bounded.content.contains("agentResult"));

        // THE SIZE GUARD. The refusal is itself a delivery, so a handle longer than
        // `REFUSAL_HANDLE_MAX_CHARS` is read as "no handle" rather than quoted whole.
        let long = json!({ "branchId": "b".repeat(121), "content": "q".repeat(80) }).to_string();
        let bounded = bound_tool_result_with_source(&long, 40, Some(&source("threadFork", "f2")));

        assert!(
            bounded
                .content
                .contains("Re-run tool 'threadFork' (call f2)")
        );
        assert!(!bounded.content.contains(&"b".repeat(121)));
    }

    /// `result-budget.test.ts:260-305` (F14, 2026-11-28): the refusal names the arguments the
    /// refused tool ACTUALLY declares. The generic clause offers `limit`, `ids` and `fields` —
    /// three arguments NONE of the tools that reach this cap in practice declares, so a model
    /// that sends `limit` to `grep` gets `does not accept "limit"` and has burned a turn
    /// recovering a refusal. Everything OUTSIDE the map keeps the historical bytes exactly,
    /// which is what keeps this from being a breaking change to `read`, `knowledge`, a record
    /// page or a custom host tool.
    #[test]
    fn the_refusal_names_the_arguments_the_refused_tool_actually_declares() {
        // 106 text bytes, 114 payload bytes (four framing quotes plus the eight inside), over a
        // 40-byte budget, with no `branchId`/`invocationId` to change the recovery clause.
        let doc = json!({ "id": "thing-1", "body": "z".repeat(80) }).to_string();

        assert_eq!(utf8_byte_length(&doc), 106);
        assert_eq!(model_payload_bytes(&doc), 114);

        let advised = [
            (
                "fetch",
                "(a narrower `query`, `format: \"text\"`, or an `offset` into the part you have not read)",
            ),
            (
                "search",
                "(a smaller `maxResults`, a narrower `query`, or `includeDomains`)",
            ),
            (
                "grep",
                "(a smaller `maxResults`, `context: 0`, `output: \"count\"`, or narrower `paths`)",
            ),
            (
                "glob",
                "(a smaller `maxResults`, narrower `paths`, or fewer `patterns`)",
            ),
            (
                // This crate's `files` row is the paged listing (TS's is the batch tool), so the
                // levers named are the listing's own. See [`narrowing_phrase`].
                "files",
                "(a smaller `limit`, or a narrower `paths` entry)",
            ),
        ];

        for (name, advice) in advised {
            let bounded = bound_tool_result_with_source(&doc, 40, Some(&source(name, "c1")));

            assert_eq!(
                bounded.content,
                format!(
                    "Tool result too large to deliver: 106 bytes against a 40-byte budget. The \
                     result was discarded, not truncated: no part of it reached this transcript. \
                     Re-run tool '{name}' (call c1) with narrower arguments {advice} to fetch it. \
                     If this call could have written anything, that write may already be applied \
                     \u{2014} re-read before retrying."
                ),
                "the refusal for {name} must name that tool's own levers"
            );
            // The generic phrase is GONE for these tools - keeping both sentences would make the
            // refusal longer without making it truer.
            assert!(
                !bounded
                    .content
                    .contains("(smaller limit, fewer ids, narrower fields)")
            );
        }

        // A tool OUTSIDE the map keeps the historical bytes, exactly. This is the assertion that
        // keeps F14 from being a breaking change to `read`, `knowledge`, `agent`, a custom host
        // tool, or anything else that has never been measured against this cap.
        for name in [
            "read",
            "write",
            "edit",
            "shell",
            "agent",
            "knowledge",
            "store",
            "threadFork",
            "custom",
        ] {
            let bounded = bound_tool_result_with_source(&doc, 40, Some(&source(name, "c1")));

            assert_eq!(
                bounded.content,
                format!(
                    "Tool result too large to deliver: 106 bytes against a 40-byte budget. The \
                     result was discarded, not truncated: no part of it reached this transcript. \
                     Re-run tool '{name}' (call c1) with narrower arguments (smaller limit, fewer \
                     ids, narrower fields) to fetch it. If this call could have written anything, \
                     that write may already be applied \u{2014} re-read before retrying."
                ),
                "an unlisted tool must get the byte stream its pins assert"
            );
        }

        // And a refusal with NO source at all - the manual tool route's shape - gets the same
        // generic sentence, addressed to "the tool call".
        assert!(
            bound_tool_result(&doc, 40).content.contains(
                "Re-run the tool call with narrower arguments (smaller limit, fewer ids, narrower fields) to fetch it."
            )
        );
    }

    #[test]
    fn an_oversized_json_document_is_refused_instead_of_two_broken_halves() {
        let doc =
            json!({ "files": [{ "path": "a.ts", "content": "q".repeat(2_000) }], "nextLine": 42 })
                .to_string();

        assert_eq!(utf8_byte_length(&doc), 2_054);

        // The sentence is TS's `refusalMessage` word for word, at this crate's own numbers:
        // discarded (not shortened), both sizes, the narrowing that fits, the write-safety
        // warning, and the address of the call that produced it.
        let refusal = "Tool result too large to deliver: 2054 bytes against a 1000-byte budget. \
                       The result was discarded, not truncated: no part of it reached this \
                       transcript. Re-run tool 'read' (call r1) with narrower arguments (smaller \
                       limit, fewer ids, narrower fields) to fetch it. If this call could have \
                       written anything, that write may already be applied \u{2014} re-read before retrying.";

        let bounded = bound_tool_result_with_source(&doc, 1_000, Some(&source("read", "r1")));

        assert_eq!(
            bounded,
            BoundedResult {
                content: refusal.to_owned(),
                // Nothing was CUT - the document was dropped whole - so the cut marker stays
                // false and `rejected` is what says what happened.
                truncated: false,
                original_bytes: 2_054,
                rejected: Some(ToolResultRejection {
                    reason: ToolResultRejectionReason::OversizedJson,
                    original_bytes: 2_054,
                    budget_bytes: 1_000,
                    message: refusal.to_owned(),
                }),
            }
        );
        // The refusal IS the delivered text, byte for byte, and it is small: 367 bytes for a
        // page that would have cost the model 2,054.
        assert_eq!(utf8_byte_length(&bounded.content), 367);
        assert_eq!(bounded.content, refusal);
        // NOTHING of the document is delivered: no head, no tail, no half a key.
        assert!(!bounded.content.contains("nextLine"));
        assert!(!bounded.content.contains("a.ts"));
        // Every fact a model needs in order to act, stated in the one string it gets.
        assert!(bounded.content.contains("discarded, not truncated"));
        assert!(bounded.content.contains("2054 bytes"));
        assert!(bounded.content.contains("1000-byte budget"));
        assert!(bounded.content.contains("Re-run tool 'read' (call r1)"));
        assert!(
            bounded
                .content
                .contains("smaller limit, fewer ids, narrower fields")
        );
        assert!(
            bounded
                .content
                .contains("that write may already be applied \u{2014} re-read before retrying")
        );

        // The descriptor is the published shape: camelCase sizes, the `oversized-json` reason,
        // and `rejected` absent entirely (not `null`) on the two paths that did not refuse.
        assert_eq!(
            serde_json::to_value(bounded.rejected.expect("a descriptor")).expect("serializable"),
            json!({
                "reason": "oversized-json",
                "originalBytes": 2_054,
                "budgetBytes": 1_000,
                "message": refusal,
            })
        );
        assert_eq!(
            serde_json::to_value(&BoundedResult {
                content: "{\"a\":1}".to_owned(),
                truncated: false,
                original_bytes: 7,
                rejected: None,
            })
            .expect("serializable"),
            json!({ "content": "{\"a\":1}", "truncated": false, "originalBytes": 7 })
        );
    }

    /// The boundary stays INCLUSIVE for a document - JSON at exactly the budget is a result,
    /// not a refusal - and one byte under, the same document is refused, so there is no gap
    /// between fitting and refusing. What "exactly the budget" means moved on 2026-11-28: it is
    /// the PAYLOAD width, the currency `bound_with_reason` gates in, not the text's own byte
    /// count. Pinned at a trivial size AND at this crate's published 32 KiB cap, and the gap
    /// between the two measures is pinned as its own fact at the end, because that gap is
    /// exactly why the file tools budget their own output in the same currency
    /// ([`crate::tools::files`]).
    #[test]
    fn a_json_document_at_exactly_the_payload_budget_is_delivered_whole() {
        let small = "{\"ok\":true,\"items\":[1,2,3]}";

        assert_eq!(utf8_byte_length(small), 27);
        assert_eq!(model_payload_bytes(small), 31); // four `"` -> `\"`

        // Payload exactly at the budget: delivered, byte for byte.
        assert_eq!(
            bound_tool_result(small, 31),
            BoundedResult {
                content: small.to_owned(),
                truncated: false,
                original_bytes: 27,
                rejected: None,
            }
        );
        // One payload byte over: refused - and the sentence still quotes the TEXT bytes (27),
        // which is the unit the reader is asking about.
        assert_eq!(
            bound_tool_result_with_source(small, 30, Some(&source("store", "s1"))).rejected,
            Some(ToolResultRejection {
                reason: ToolResultRejectionReason::OversizedJson,
                original_bytes: 27,
                budget_bytes: 30,
                message: "Tool result too large to deliver: 27 bytes against a 30-byte budget. \
                          The result was discarded, not truncated: no part of it reached this \
                          transcript. Re-run tool 'store' (call s1) with narrower arguments \
                          (smaller limit, fewer ids, narrower fields) to fetch it. If this call \
                          could have written anything, that write may already be applied \
                          \u{2014} re-read before retrying."
                    .to_owned(),
            })
        );

        // The production cap, sized in the currency the cap is enforced in: four framing quotes
        // make a 32 764-byte document occupy exactly 32 768 payload bytes, and that one is
        // delivered whole; one byte less refuses it.
        let exact = format!("{{\"data\":\"{}\"}}", "q".repeat(32_753));

        assert_eq!(utf8_byte_length(&exact), MODEL_TOOL_RESULT_BUDGET_BYTES - 4);
        assert_eq!(model_payload_bytes(&exact), MODEL_TOOL_RESULT_BUDGET_BYTES);
        assert_eq!(
            bound_tool_result(&exact, MODEL_TOOL_RESULT_BUDGET_BYTES),
            BoundedResult {
                content: exact.clone(),
                truncated: false,
                original_bytes: MODEL_TOOL_RESULT_BUDGET_BYTES - 4,
                rejected: None,
            }
        );
        assert_eq!(
            bound_tool_result(&exact, MODEL_TOOL_RESULT_BUDGET_BYTES - 1).rejected,
            Some(ToolResultRejection {
                reason: ToolResultRejectionReason::OversizedJson,
                original_bytes: MODEL_TOOL_RESULT_BUDGET_BYTES - 4,
                budget_bytes: MODEL_TOOL_RESULT_BUDGET_BYTES - 1,
                message: format!(
                    "Tool result too large to deliver: {} bytes against a {}-byte budget. The \
                     result was discarded, not truncated: no part of it reached this transcript. \
                     Re-run the tool call with narrower arguments (smaller limit, fewer ids, \
                     narrower fields) to fetch it. If this call could have written anything, that \
                     write may already be applied \u{2014} re-read before retrying.",
                    MODEL_TOOL_RESULT_BUDGET_BYTES - 4,
                    MODEL_TOOL_RESULT_BUDGET_BYTES - 1,
                )
                .to_owned(),
            })
        );

        // THE INTERACTION the file tools are sized against. A tool that fills 32 768 RAW bytes
        // of a JSON document is REFUSED, because the same text arrives at 32 772 payload bytes -
        // which is the whole reason `READ_CONTENT_BUDGET` and friends are declared equal to this
        // cap and charged in this currency rather than in raw bytes.
        let raw_exact = format!("{{\"data\":\"{}\"}}", "q".repeat(32_768 - 11));

        assert_eq!(utf8_byte_length(&raw_exact), MODEL_TOOL_RESULT_BUDGET_BYTES);
        assert_eq!(
            model_payload_bytes(&raw_exact),
            MODEL_TOOL_RESULT_BUDGET_BYTES + 4
        );
        assert!(
            bound_tool_result(&raw_exact, MODEL_TOOL_RESULT_BUDGET_BYTES)
                .rejected
                .is_some(),
            "32 768 RAW bytes of JSON escape past the cap and are refused, not delivered"
        );
    }

    /// `result-budget.test.ts:272-310`: the rule does NOT apply to a document. A truncated
    /// write, a stack trace from a JSON service, or a log line that starts with a brace all
    /// LEAD like JSON and parse as nothing, and for them both previews are real content - which
    /// is why the byte pre-filter is only a filter and the parse is the decision.
    #[test]
    fn text_that_only_looks_like_json_keeps_the_head_tail_envelope() {
        // A document with its closing brace missing: brace-led, 2,053 bytes, parses as nothing.
        let doc =
            json!({ "files": [{ "path": "a.ts", "content": "q".repeat(2_000) }], "nextLine": 42 })
                .to_string();
        let broken = doc[..doc.len() - 1].to_owned();

        assert_eq!(utf8_byte_length(&broken), 2_053);

        let cut = bound_tool_result_with_source(&broken, 1_000, Some(&source("read", "r1")));

        assert!(cut.truncated);
        assert_eq!(cut.rejected, None);
        assert_eq!(cut.original_bytes, 2_053);
        assert_eq!(
            envelope_of(&cut.content),
            json!({
                "truncated": true,
                "originalBytes": 2_053,
                "budgetBytes": 1_000,
                "note": "Cut 1463 of 2053 bytes from the middle by a 1000-byte cap; kept a 442-byte head and a 148-byte tail. The full text is not in this transcript: re-run tool 'read' (call r1) with narrower arguments to fetch it.",
                "content": &broken[..442],
                "tail": broken[broken.len() - 148..],
            })
        );
        // The delivered envelope is inside the cap it was cut to, in the currency the cap is
        // declared in - which is the property the preview sizes are derived from.
        assert!(model_payload_bytes(&cut.content) <= 1_000);

        // A brace-led log page: the pre-filter cannot answer it, the parser can.
        let log = format!("{{lead}}\n{}\n{{tail}}", "l".repeat(1_000));

        assert_eq!(utf8_byte_length(&log), 1_014);

        let log_cut = bound_tool_result_with_source(&log, 400, Some(&source("tail", "t1")));

        assert!(log_cut.truncated);
        assert_eq!(log_cut.rejected, None);
        assert_eq!(
            envelope_of(&log_cut.content),
            json!({
                "truncated": true,
                "originalBytes": 1_014,
                "budgetBytes": 400,
                "note": "Cut 934 of 1014 bytes from the middle by a 400-byte cap; kept a 60-byte head and a 20-byte tail. The full text is not in this transcript: re-run tool 'tail' (call t1) with narrower arguments to fetch it.",
                "content": &log[..60],
                "tail": log[log.len() - 20..],
            })
        );
        // This fixture pays for its own two `\\n` escapes as well: 1,014 text bytes are 1,016
        // payload bytes, and the two newlines inside the previews are billed on the way out.
        assert_eq!(model_payload_bytes(&log), 1_016);
        assert!(model_payload_bytes(&log_cut.content) <= 400);
    }

    /// `result-budget.test.ts:145-163`: the shrink loop's first candidate is
    /// `floor(32768 * 0.9)` = 29 491 code units, split 22 118 head / 7 373 tail, and the
    /// envelope lands at 29 800 bytes — inside the 32 KiB cap.
    #[test]
    fn a_huge_result_is_capped_with_an_exact_preview_pair() {
        let bounded = bound_tool_result_with_source(
            &"z".repeat(300_000),
            MODEL_TOOL_RESULT_BUDGET_BYTES,
            Some(&source("dump", "c1")),
        );

        assert!(bounded.truncated);
        assert_eq!(bounded.original_bytes, 300_000);
        assert_eq!(
            envelope_of(&bounded.content),
            json!({
                "truncated": true,
                "originalBytes": 300_000,
                "budgetBytes": 32_768,
                "note": "Cut 270509 of 300000 bytes from the middle by a 32768-byte cap; kept a 22118-byte head and a 7373-byte tail. The full text is not in this transcript: re-run tool 'dump' (call c1) with narrower arguments to fetch it.",
                "content": "z".repeat(22_118),
                "tail": "z".repeat(7_373),
            })
        );
        assert_eq!(utf8_byte_length(&bounded.content), 29_800);
    }

    /// `result-budget.test.ts:165-182`: the regression the cap exists for. A tool that budgets
    /// its own output AT the cap on the serialized form must arrive here byte-exact instead of
    /// losing its continuation fields.
    #[test]
    fn a_full_budget_read_result_arrives_untruncated() {
        let content = json!({
            "files": [{ "content": "x".repeat(MODEL_TOOL_RESULT_BUDGET_BYTES - 200) }],
            "truncated": true,
        })
        .to_string();

        assert!(utf8_byte_length(&content) <= MODEL_TOOL_RESULT_BUDGET_BYTES);
        assert_eq!(
            bound_tool_result(&content, MODEL_TOOL_RESULT_BUDGET_BYTES),
            BoundedResult {
                content: content.clone(),
                truncated: false,
                original_bytes: utf8_byte_length(&content),
                rejected: None,
            }
        );
    }

    /// `result-budget.test.ts:184-199`: 200 `é` is 400 bytes over a 300-byte budget. The
    /// code-unit walk, not a byte walk, is what lands on the 6-character head and the
    /// 3-character tail, and the envelope fills the budget exactly.
    #[test]
    fn a_multibyte_budget_is_spent_on_the_note_before_any_preview() {
        // The TS pin this replaced (`result-budget.test.ts` "spends a multibyte budget on the
        // note before any preview"). 200 é is 400 bytes of PAYLOAD - JSON leaves non-ASCII as
        // it is, so `é` costs its 2 UTF-8 bytes and nothing more - and over a 300-byte payload
        // budget the envelope's own 299 serialized bytes (18 escaped quotes plus the note) leave
        // room for ZERO preview. Under the raw-byte measure this same budget bought a
        // 6-character head; the 18 bytes that measure ignored are exactly the difference. The
        // multi-byte CUT property is pinned by the surrogate-pair test below.
        let bounded = bound_tool_result(&"é".repeat(200), 300);

        assert_eq!(
            envelope_of(&bounded.content),
            json!({
                "truncated": true,
                "originalBytes": 400,
                "budgetBytes": 300,
                "note": "Cut 400 of 400 bytes from the middle by a 300-byte cap; kept a 0-byte head and a 0-byte tail. The full text is not in this transcript: re-run the tool call with narrower arguments to fetch it.",
                "content": "",
                "tail": "",
            })
        );
        assert_eq!(model_payload_bytes(&bounded.content), 299);
        assert_eq!(utf8_byte_length(&bounded.content), 281);
    }

    /// `result-budget.test.ts:536-556`: a cut between the two UTF-16 units of U+1F600 would
    /// leave a lone surrogate on either side; both halves are dropped, so the previews stay
    /// exact substrings of the source. A surrogate PAIR costs 4 payload bytes here, not 12:
    /// `JSON.stringify` only escapes a LONE surrogate, and a preview that keeps pairs intact (as
    /// the trim guarantees) pays nothing extra for them.
    #[test]
    fn a_split_surrogate_pair_is_dropped_from_the_head_and_the_tail() {
        let content = format!("{}{}{}", "😀".repeat(50), "x".repeat(400), "😀".repeat(50));
        let bounded = bound_tool_result(&content, 400);
        let envelope = envelope_of(&bounded.content);

        assert_eq!(envelope["content"], "😀".repeat(16));
        assert_eq!(envelope["tail"], "😀".repeat(6));
        assert!(content.starts_with(envelope["content"].as_str().unwrap()));
        assert!(content.ends_with(envelope["tail"].as_str().unwrap()));
        assert_eq!(
            envelope["note"],
            "Cut 712 of 800 bytes from the middle by a 400-byte cap; kept a 64-byte head and a 24-byte tail. The full text is not in this transcript: re-run the tool call with narrower arguments to fetch it."
        );
        assert_eq!(model_payload_bytes(&bounded.content), 389);
        assert_eq!(utf8_byte_length(&bounded.content), 371);
    }

    /// `result-budget.test.ts:216-227`: the documented extreme edge - a budget below the
    /// envelope's fixed overhead still returns the marker, because a truncation notice beats
    /// silence.
    #[test]
    fn a_budget_below_the_envelope_overhead_still_returns_the_marker() {
        assert_eq!(
            bound_tool_result("abc", 0),
            BoundedResult {
                content: "{\"truncated\":true,\"originalBytes\":3,\"budgetBytes\":0,\
                          \"note\":\"Cut 3 of 3 bytes from the middle by a 0-byte cap; kept a 0-byte head \
                          and a 0-byte tail. The full text is not in this transcript: re-run the tool call \
                          with narrower arguments to fetch it.\",\"content\":\"\",\"tail\":\"\"}"
                    .to_owned(),
                truncated: true,
                original_bytes: 3,
                rejected: None,
            }
        );
    }

    /// `result-budget.test.ts:229-234`: the budget is bytes, because the wire cost of a
    /// transcript is bytes - one emoji is four of them.
    #[test]
    fn the_budget_is_measured_in_bytes_not_code_units() {
        assert_eq!(utf8_byte_length("abc"), 3);
        assert_eq!(utf8_byte_length("é"), 2);
        assert_eq!(utf8_byte_length("😀"), 4);
    }

    // ── `describe('createToolResultTurnBudget')` ─────────────────────────────────────────

    /// `result-budget.test.ts:237-242`: the published window is the 96 KiB aggregate.
    #[test]
    fn a_turn_window_starts_empty_on_the_published_aggregate() {
        let turn = create_tool_result_turn_budget();

        assert_eq!(
            turn.aggregate_bytes(),
            MODEL_TOOL_RESULTS_PER_TURN_BUDGET_BYTES
        );
        assert_eq!(turn.committed_bytes(), 0);
    }

    /// `result-budget.test.ts:244-254`: the no-cost property - a turn under the aggregate
    /// must be byte-identical to the per-result behaviour, notes included.
    #[test]
    fn a_result_inside_the_aggregate_is_exactly_the_per_result_result() {
        let content = "q".repeat(5_000);
        let named = source("echo", "e1");
        let mut turn = ToolResultTurnBudget::new(2_048, 1_024);

        assert_eq!(
            turn.commit(&content, Some(1_024), Some(&named)),
            bound_tool_result_with_source(&content, 1_024, Some(&named))
        );
        // 968 raw / 986 delivered: the ledger books the SECOND number, because that is the
        // number the next request carries.
        assert_eq!(turn.committed_bytes(), 986);
    }

    /// `result-budget.test.ts:256-288`: a 2048-byte window with a 1024-byte per-result cap,
    /// four deliveries. a/b are capped per result and still inside the window, c goes in
    /// whole, d has 13 bytes of headroom left and therefore spills to the 512-byte floor.
    #[test]
    fn the_window_bounds_the_sum_and_spills_only_what_no_longer_fits() {
        let mut turn = ToolResultTurnBudget::new(2_048, 1_024);

        let a = turn.commit(
            &"a".repeat(1_500),
            Some(1_024),
            Some(&source("alpha", "a1")),
        );

        assert_eq!(
            envelope_of(&a.content)["note"],
            "Cut 830 of 1500 bytes from the middle by a 1024-byte cap; kept a 502-byte head and a 168-byte tail. The full text is not in this transcript: re-run tool 'alpha' (call a1) with narrower arguments to fetch it."
        );
        assert_eq!(turn.committed_bytes(), 986);

        let b = turn.commit(&"b".repeat(1_500), Some(1_024), Some(&source("beta", "b2")));

        assert_eq!(envelope_of(&b.content)["budgetBytes"], json!(1_024));
        assert_eq!(turn.committed_bytes(), 1_971);

        let c = turn.commit(&"c".repeat(100), Some(1_024), Some(&source("gamma", "c3")));

        assert_eq!(
            c,
            BoundedResult {
                content: "c".repeat(100),
                truncated: false,
                original_bytes: 100,
                rejected: None
            }
        );
        assert_eq!(turn.committed_bytes(), 2_071);

        let d = turn.commit(
            &"d".repeat(1_500),
            Some(1_024),
            Some(&source("delta", "d4")),
        );
        let spilled = envelope_of(&d.content);

        assert_eq!(spilled["budgetBytes"], json!(512));
        assert_eq!(
            spilled["note"],
            "Cut 1358 of 1500 bytes from the middle by a 512-byte budget set by this turn's 2048-byte per-turn cap; kept a 106-byte head and a 36-byte tail. The full text is not in this transcript: re-run tool 'delta' (call d4) with narrower arguments to fetch it."
        );
        // The spill is what fits; the window overshoots by less than one envelope, which is
        // the soft-bound rule stated in the module header.
        assert_eq!(model_payload_bytes(&d.content), 501);
        assert_eq!(utf8_byte_length(&d.content), 483);
        assert_eq!(turn.committed_bytes(), 2_572);
        assert_eq!(turn.committed_bytes() - 2_048, 524);
    }

    /// `result-budget.test.ts:290-308`: a provider request must answer every `tool_calls[]`
    /// entry, so the last delivery of an over-budget turn is spilled, never dropped. At the
    /// parity budgets a full turn is THREE full results (`MODEL_TOOL_RESULTS_PER_TURN_BUDGET_BYTES`
    /// = 3 x `MODEL_TOOL_RESULT_BUDGET_BYTES`), which is exactly the shape this test needs: fill
    /// the window, then deliver one more call that no longer fits.
    #[test]
    fn a_result_is_never_refused_because_pairing_needs_an_answer() {
        let mut turn = create_tool_result_turn_budget();
        let full = "r".repeat(MODEL_TOOL_RESULT_BUDGET_BYTES);

        assert!(!turn.commit(&full, None, None).truncated);
        assert!(!turn.commit(&full, None, None).truncated);
        assert!(!turn.commit(&full, None, None).truncated);
        assert_eq!(
            turn.committed_bytes(),
            MODEL_TOOL_RESULTS_PER_TURN_BUDGET_BYTES
        );

        let fourth = turn.commit(&"t".repeat(3_000), None, Some(&source("tail", "t3")));

        assert!(fourth.truncated);
        assert_eq!(fourth.original_bytes, 3_000);
        assert_eq!(envelope_of(&fourth.content)["budgetBytes"], json!(512));
        // The note quotes this turn's aggregate, so the envelope is 483 text bytes now that the
        // published cap is 98304 (five digits) rather than 524288 (six) - and 501 bytes of it is
        // what the next request actually carries.
        assert_eq!(model_payload_bytes(&fourth.content), 501);
        assert_eq!(utf8_byte_length(&fourth.content), 483);
        assert_eq!(
            envelope_of(&fourth.content)["note"],
            "Cut 2858 of 3000 bytes from the middle by a 512-byte budget set by this turn's 98304-byte per-turn cap; kept a 106-byte head and a 36-byte tail. The full text is not in this transcript: re-run tool 'tail' (call t3) with narrower arguments to fetch it."
        );
        // The window is over by one envelope and nothing more.
        assert_eq!(turn.committed_bytes(), 98_805);
    }

    /// `result-budget.test.ts:310-320`: the ledger is a pure function of the committed total
    /// and the arrival order - no clock, no heuristics.
    #[test]
    fn the_same_deliveries_in_the_same_order_produce_the_same_bytes() {
        let script = |mut turn: ToolResultTurnBudget| -> Vec<String> {
            ["a", "b", "c", "d"]
                .iter()
                .map(|letter| {
                    turn.commit(
                        &(*letter).repeat(1_500),
                        Some(1_024),
                        Some(&source(letter, letter)),
                    )
                    .content
                })
                .collect()
        };

        assert_eq!(
            script(ToolResultTurnBudget::new(2_048, 1_024)),
            script(ToolResultTurnBudget::new(2_048, 1_024))
        );
    }

    /// `result-budget.test.ts:322-333`: a model request is the boundary, and a fresh window
    /// takes the full per-result cap again.
    #[test]
    fn a_reset_reopens_the_window() {
        let mut turn = ToolResultTurnBudget::new(2_048, 1_024);

        turn.commit(&"a".repeat(1_500), None, None);
        assert!(turn.committed_bytes() > 0);

        turn.reset();
        assert_eq!(turn.committed_bytes(), 0);
        assert_eq!(
            envelope_of(&turn.commit(&"a".repeat(1_500), None, None).content)["budgetBytes"],
            json!(1_024)
        );
    }

    /// `result-budget.test.ts:335-348`: a host that configures no aggregate wants "no
    /// aggregate cap", not "no tool results". `usize` cannot spell NaN or a negative, so the
    /// single corrupt sentinel reachable here is `0`, which is exactly what the ledger reads
    /// as "guard disabled".
    #[test]
    fn a_non_positive_aggregate_disables_only_the_aggregate_guard() {
        let mut turn = ToolResultTurnBudget::new(0, 1_024);

        assert_eq!(turn.aggregate_bytes(), 0);

        let bounded = turn.commit(&"e".repeat(1_500), None, None);

        assert_eq!(envelope_of(&bounded.content)["budgetBytes"], json!(1_024));
        assert_eq!(turn.committed_bytes(), 977);
    }

    /// `result-budget.test.ts:350-358`: a tool that budgets its own output (`read`, `grep`)
    /// passes its own cap, and the aggregate still applies on top of it.
    #[test]
    fn a_caller_supplied_cap_below_the_aggregate_is_honoured() {
        let mut turn = ToolResultTurnBudget::new(4_000, 10_000);
        let capped = turn.commit(&"k".repeat(1_500), Some(700), None);

        assert_eq!(envelope_of(&capped.content)["budgetBytes"], json!(700));
        // 658 raw, 676 delivered. The caller asked for 700 PAYLOAD bytes and got 676; under the
        // old measure it would have asked for 700 raw and received a result that arrived at up to
        // ~742 - quote-heavy content is where the gap lived.
        assert_eq!(utf8_byte_length(&capped.content), 658);
        assert_eq!(model_payload_bytes(&capped.content), 676);
        assert_eq!(turn.committed_bytes(), 676);
    }

    /// `result-budget.test.ts:597-627` (F-CUTTER, contract 3): a 1,433-byte JSON page over a
    /// 1,024-byte per-result cap is REFUSED, and the turn pays the 368 bytes of the sentence -
    /// not the 1,433 bytes of the body the model never received. One oversized result can no
    /// longer spend a turn's window, and the results behind it still fit.
    #[test]
    fn a_refusal_is_booked_for_the_refusal_never_for_the_discarded_document() {
        let mut turn = ToolResultTurnBudget::new(2_048, 1_024);
        let doc = json!({ "ok": true, "records": [{ "id": "x".repeat(1_400) }] }).to_string();

        assert_eq!(utf8_byte_length(&doc), 1_433);
        assert_eq!(model_payload_bytes(&doc), 1_441);

        let refusal = "Tool result too large to deliver: 1433 bytes against a 1024-byte budget. \
                       The result was discarded, not truncated: no part of it reached this \
                       transcript. Re-run tool 'store' (call s1) with narrower arguments (smaller \
                       limit, fewer ids, narrower fields) to fetch it. If this call could have \
                       written anything, that write may already be applied \u{2014} re-read before retrying.";

        assert_eq!(
            turn.commit(&doc, Some(1_024), Some(&source("store", "s1"))),
            BoundedResult {
                content: refusal.to_owned(),
                truncated: false,
                original_bytes: 1_433,
                rejected: Some(ToolResultRejection {
                    reason: ToolResultRejectionReason::OversizedJson,
                    original_bytes: 1_433,
                    budget_bytes: 1_024,
                    message: refusal.to_owned(),
                }),
            }
        );
        // The window was charged the SENTENCE (368), not the document (1,433) and not an
        // envelope either: a refusal is booked for the refusal.
        assert_eq!(turn.committed_bytes(), 368);

        // 1,680 of the 2,048-byte window are still there, so the next result arrives whole.
        assert_eq!(
            turn.commit(&"c".repeat(100), Some(1_024), Some(&source("gamma", "c3"))),
            BoundedResult {
                content: "c".repeat(100),
                truncated: false,
                original_bytes: 100,
                rejected: None,
            }
        );
        assert_eq!(turn.committed_bytes(), 468);
    }

    /// `result-budget.test.ts:629-660`: the spill case, and the reason the JSON rule sits in
    /// `bound_with_reason` rather than in `bound_tool_result` - this document FITS its
    /// 1,024-byte per-result cap (593 bytes), so it reaches the aggregate, where the 512-byte
    /// spill floor used to hand the model a slice of a JSON value. It is refused instead, and
    /// the sentence names the TURN's cap rather than inventing a second per-result limit.
    #[test]
    fn the_per_turn_spill_refuses_a_json_document_it_used_to_cut() {
        let mut turn = ToolResultTurnBudget::new(1_400, 1_024);

        // The prose sibling first: it takes the ordinary per-result cut, leaving 432 bytes of
        // headroom under this test's 1,400-byte aggregate.
        assert_eq!(
            utf8_byte_length(
                &turn
                    .commit(
                        &"a".repeat(1_500),
                        Some(1_024),
                        Some(&source("alpha", "a1"))
                    )
                    .content
            ),
            968
        );

        let doc = json!({ "ok": true, "records": [{ "id": "x".repeat(560) }] }).to_string();

        assert_eq!(utf8_byte_length(&doc), 593);
        assert_eq!(model_payload_bytes(&doc), 601);
        // It fits the PER-RESULT cap on its own - the aggregate is the only thing wrong.
        // (In the payload currency: 601 of the 1,024 the cap allows.)
        assert_eq!(
            bound_tool_result(&doc, 1_024),
            BoundedResult {
                content: doc.clone(),
                truncated: false,
                original_bytes: 593,
                rejected: None,
            }
        );

        let refusal = "Tool result too large to deliver: 593 bytes against the 512 bytes this \
                       turn had left of its 1400-byte per-turn cap. The result was discarded, not \
                       truncated: no part of it reached this transcript. Re-run tool 'store' (call \
                       s2) with narrower arguments (smaller limit, fewer ids, narrower fields) to \
                       fetch it. If this call could have written anything, that write may already \
                       be applied \u{2014} re-read before retrying.";

        assert_eq!(
            turn.commit(&doc, Some(1_024), Some(&source("store", "s2"))),
            BoundedResult {
                content: refusal.to_owned(),
                truncated: false,
                original_bytes: 593,
                rejected: Some(ToolResultRejection {
                    reason: ToolResultRejectionReason::OversizedJson,
                    original_bytes: 593,
                    // The spill budget (512), attributed to the turn's cap in the sentence -
                    // never a slice of the document, and never the document's bytes.
                    budget_bytes: 512,
                    message: refusal.to_owned(),
                }),
            }
        );
        // 986 + 411: still INSIDE the 1,400-byte window, and every call still has exactly one
        // answer, so the pairing rule holds with nothing dropped.
        assert_eq!(turn.committed_bytes(), 1_397);
    }

    #[test]
    fn both_envelope_orders_unwrap_to_the_same_triple() {
        let attachment = json!({
            "id": "dl-1",
            "kind": "image",
            "marker": "[Image 1]",
            "name": "shot.png",
            "mime": "image/png",
            "size": 4,
            "data": "aGVsbG8=",
        });

        let ui_then_media = json!({
            TOOL_UI_BRAND: [{ "id": "p", "slot": "right", "title": "T", "blocks": [{ "type": "text", "text": "hi" }] }],
            "content": { TOOL_MEDIA_BRAND: [attachment.clone()], "content": "body" },
        });
        let media_then_ui = json!({
            TOOL_MEDIA_BRAND: [attachment],
            "content": { TOOL_UI_BRAND: [{ "id": "p", "slot": "right", "title": "T", "blocks": [{ "type": "text", "text": "hi" }] }], "content": "body" },
        });

        let left = unwrap_tool_result(ui_then_media).expect("both envelopes are well-formed");
        let right = unwrap_tool_result(media_then_ui).expect("both envelopes are well-formed");

        assert_eq!(left.content, json!("body"));
        assert_eq!(right.content, json!("body"));
        assert_eq!(left.panels, right.panels);
        assert_eq!(left.media, right.media);
        let left_panels = left.panels.clone().expect("one panel");
        let left_media = left.media.clone().expect("one attachment");

        assert_eq!(
            left_panels[0].blocks,
            vec![ToolUiBlock::Text {
                text: "hi".to_owned()
            }]
        );
        assert_eq!(left_media[0].marker, "[Image 1]".to_owned());
        assert_eq!(
            tool_media_descriptors(&left_media)[0],
            ToolMediaDescriptor {
                id: "dl-1".to_owned(),
                kind: crate::contract::AttachmentKind::Image,
                name: "shot.png".to_owned(),
                mime: "image/png".to_owned(),
                size: 4,
                quality_reduced: false,
            }
        );
    }

    #[test]
    fn a_forged_brand_without_content_travels_untouched() {
        let forged = json!({ TOOL_UI_BRAND: [], "other": 1 });
        let extracted =
            unwrap_tool_result(forged.clone()).expect("a forged brand is not an envelope");

        assert_eq!(extracted.content, forged);
        assert!(extracted.panels.is_none());
    }

    // ── the download attachment profile (P0 delivery fix, spec 2026-11-28 §2) ──────────────

    /// One parsed attachment of the shape `download` stamps (`dl-1`, `[Image 1]`), for the cap
    /// gate's inputs. `data`/`size` are the test's own figures.
    fn cap_attachment(id: &str, data: &str, size: u64) -> HarnessAttachment {
        HarnessAttachment {
            id: id.to_owned(),
            kind: crate::contract::AttachmentKind::Image,
            marker: "[Image 1]".to_owned(),
            name: "shot.png".to_owned(),
            mime: "image/png".to_owned(),
            size,
            data: data.to_owned(),
        }
    }

    /// A media list of `count` copies of one entry, ids numbered so the count gate is the only
    /// rule a long list can trip.
    fn cap_attachments(count: usize, data: &str, size: u64) -> Vec<HarnessAttachment> {
        (0..count)
            .map(|index| cap_attachment(&format!("dl-{}", index + 1), data, size))
            .collect()
    }

    #[test]
    fn a_completed_outcome_carries_the_attachment_bytes_beside_the_descriptor() {
        // "aGVsbG8=" is canonical base64 for the five bytes "hello".
        let value = json!({
            TOOL_MEDIA_BRAND: [{
                "id": "shot-1",
                "kind": "image",
                "marker": "[Image 1]",
                "name": "shot.png",
                "mime": "image/png",
                "size": 5,
                "data": "aGVsbG8=",
            }],
            "content": "body",
        });

        let outcome = completed_outcome(value, Instant::now());

        assert!(outcome.ok);
        assert_eq!(outcome.content, "body");
        // THE P0 FIX: the bytes ride the outcome, not only the descriptor projection.
        assert_eq!(
            outcome.attachments,
            vec![HarnessAttachment {
                id: "shot-1".to_owned(),
                kind: crate::contract::AttachmentKind::Image,
                marker: "[Image 1]".to_owned(),
                name: "shot.png".to_owned(),
                mime: "image/png".to_owned(),
                size: 5,
                data: "aGVsbG8=".to_owned(),
            }]
        );
        // The event/HTTP channel is unchanged: `tool_media_descriptors`' projection - identity,
        // kind, name, MIME and size, never base64 and never the marker.
        assert_eq!(
            outcome.media,
            Some(json!([{
                "id": "shot-1",
                "kind": "image",
                "name": "shot.png",
                "mime": "image/png",
                "size": 5,
            }]))
        );
    }

    #[test]
    fn an_attachment_less_outcome_is_unchanged_and_the_failure_classes_carry_no_media() {
        let plain = completed_outcome(json!("body"), Instant::now());

        assert!(plain.attachments.is_empty());
        assert!(plain.media.is_none());

        assert!(
            failed_outcome("shot", "boom", Instant::now())
                .attachments
                .is_empty()
        );
        assert!(rejected_outcome("nope").attachments.is_empty());
    }

    #[test]
    fn the_count_gate_refuses_a_fifth_attachment_with_the_reference_sentence() {
        let four = cap_attachments(4, "aGVsbG8=", 5);

        assert_eq!(download_media_refusal(&four), None);

        let five = cap_attachments(5, "aGVsbG8=", 5);

        assert_eq!(
            download_media_refusal(&five).as_deref(),
            Some("attachments may contain at most 4 entries; received 5.")
        );
    }

    #[test]
    fn the_per_attachment_cap_measures_decoded_bytes_and_the_cheap_ceiling_first() {
        // AT the cap (27 962 027 `A` + `=` decodes to exactly 20 971 520 bytes): admitted.
        let at_cap = format!("{}=", "A".repeat(27_962_027));

        assert_eq!(
            download_media_refusal(&[cap_attachment("dl-1", &at_cap, 20 * 1024 * 1024)]),
            None
        );

        // ONE group past it: the decoded ceiling refuses with the reference's decoded sentence
        // (`attachments.ts:492-494`), measured in bytes, never in base64 text.
        let one_group_over = "A".repeat(27_962_032);

        assert_eq!(
            download_media_refusal(&[cap_attachment("dl-1", &one_group_over, 0)]).as_deref(),
            Some(
                "attachments[0].data is 20971524 bytes, above the 20971520-byte attachment limit."
            )
        );

        // Past the CHEAP ceiling (4 more characters): the pre-scan refusal fires first
        // (`attachments.ts:479-481`), before any decode is measured.
        let over_ceiling = "A".repeat(27_962_033);

        assert_eq!(
            download_media_refusal(&[cap_attachment("dl-1", &over_ceiling, 0)]).as_deref(),
            Some("attachments[0].data exceeds the 20971520-byte attachment limit.")
        );
    }

    #[test]
    fn the_total_gate_admits_the_boundary_and_the_shape_a_download_stamps_passes() {
        // Four attachments at exactly the per-attachment cap: the total is exactly 80 MiB, and
        // "above" is strict, so the boundary is admitted (the total gate is parity, not reach:
        // 4 x 20 MiB is the widest list the count cap allows).
        let boundary =
            cap_attachments(4, &format!("{}=", "A".repeat(27_962_027)), 20 * 1024 * 1024);

        assert_eq!(download_media_refusal(&boundary), None);

        // The exact shape `download` stamps for a small file: one `dl-1`, `[Image 1]`, canonical
        // base64, declared size equal to the decoded length.
        let download_shape = cap_attachment("dl-1", "aGVsbG8=", 5);

        assert_eq!(download_media_refusal(&[download_shape]), None);
    }

    #[test]
    fn the_cap_gate_peels_the_envelope_exactly_as_the_commit_does() {
        // No brand at all: nothing to refuse.
        assert_eq!(tool_media_cap_refusal(&json!({ "content": "body" })), None);

        // A five-entry list nested under a `__toolUi` brand is refused through the SAME peel
        // `unwrap_tool_result` runs - the gate cannot be routed around by nesting.
        let nested = json!({
            TOOL_UI_BRAND: [{ "id": "p", "slot": "right", "title": "T", "blocks": [{ "type": "text", "text": "hi" }] }],
            "content": {
                TOOL_MEDIA_BRAND: cap_attachments(5, "aGVsbG8=", 5).iter().map(|entry| {
                    serde_json::to_value(entry).expect("an attachment serializes")
                }).collect::<Vec<_>>(),
                "content": "body",
            },
        });

        assert_eq!(
            tool_media_cap_refusal(&nested).as_deref(),
            Some("attachments may contain at most 4 entries; received 5.")
        );
    }

    /// THE "never silently dropped" fix (`tool-media.ts:26-31`, `:69-79`, `:118-120`): a
    /// malformed `__toolMedia` list FAILS the call with the reference's own sentence instead
    /// of committing the entries that happened to decode. The detail is this crate's validator
    /// wording (serde's decode failure; the shared list sentence for a non-array), which is
    /// the same division of labour TS has - the prefix is verbatim, the detail is local.
    #[test]
    fn a_malformed_media_list_fails_the_call_instead_of_being_dropped() {
        // An entry missing fields: serde's decode failure names the first one.
        let broken_entry = json!({
            TOOL_MEDIA_BRAND: [{ "id": "dl-1" }],
            "content": "body",
        });
        let malformed_entry = "Cannot attach tool media: missing field `kind`";

        // A list that is not an array: the shared validator's own sentence.
        let broken_list = json!({
            TOOL_MEDIA_BRAND: "nope",
            "content": "body",
        });
        let malformed_list = "Cannot attach tool media: attachments must be an array.";

        // THE PEEL fails with the verbatim sentence.
        assert_eq!(
            unwrap_tool_result(broken_entry.clone()).err(),
            Some(malformed_entry.to_owned())
        );
        assert_eq!(
            unwrap_tool_result(broken_list.clone()).err(),
            Some(malformed_list.to_owned())
        );

        // THE DISPATCH GATE reports it, so `tools::mod` fails the call through the same
        // `Tool "<name>" failed: ...` delivery the reference's throw lands in.
        assert_eq!(
            tool_media_cap_refusal(&broken_entry).as_deref(),
            Some(malformed_entry)
        );
        assert_eq!(
            tool_media_cap_refusal(&broken_list).as_deref(),
            Some(malformed_list)
        );

        // THE DIRECT-CALLER shape of the commit: a failed outcome carrying the sentence,
        // no media, and the honest `ok: false`.
        let outcome = completed_outcome(broken_entry, Instant::now());

        assert!(!outcome.ok);
        assert_eq!(outcome.content, malformed_entry);
        assert_eq!(outcome.error.as_deref(), Some(malformed_entry));
        assert!(outcome.attachments.is_empty());
        assert!(outcome.media.is_none());
    }

    #[test]
    fn serialize_matches_the_script_value_rule() {
        assert_eq!(serialize_value(&Value::Null), "");
        assert_eq!(serialize_value(&json!("plain")), "plain");
        assert_eq!(serialize_value(&json!({ "a": 1 })), "{\"a\":1}");
        assert_eq!(serialize_value(&json!([1, 2])), "[1,2]");
    }

    #[test]
    fn a_rejected_call_reports_no_duration() {
        let outcome = rejected_outcome("no");

        assert!(!outcome.ok);
        assert_eq!(outcome.duration_ms, 0);
        assert_eq!(outcome.error.as_deref(), Some("no"));
    }

    /// F-CUTTER's consumer leg: `harness.ts:10462-10478` (`deliverTask`'s completed branch,
    /// `outcome = delivered.rejected ? 'failed' : 'completed'`) and `api.ts:684` (the manual
    /// route answers its ordinary failure shape). This crate stamps that decision in ONE place,
    /// [`completed_outcome`], and both doors derive from it - `turn.rs:673` turns `ok` into
    /// `HarnessToolOutcome::Failed` plus the provider's `isError`, and
    /// `api/session_tools.rs:432` turns it into the route's `ok: false` body - so a refusal can
    /// no longer reach a provider as `ok: true` with two broken halves.
    #[test]
    fn a_refusal_reaches_the_model_as_a_failed_outcome() {
        // A `read` page 54 bytes over this crate's published 32 768-byte cap.
        let doc = json!({
            "files": [{ "path": "a.ts", "content": "q".repeat(MODEL_TOOL_RESULT_BUDGET_BYTES) }],
            "nextLine": 42,
        });
        let outcome = completed_outcome(doc.clone(), Instant::now());

        assert!(!outcome.ok);
        assert_eq!(
            outcome.content,
            "Tool result too large to deliver: 32822 bytes against a 32768-byte budget. \
             The result was discarded, not truncated: no part of it reached this transcript. \
             Re-run the tool call with narrower arguments (smaller limit, fewer ids, narrower \
             fields) to fetch it. If this call could have written anything, that write may \
             already be applied \u{2014} re-read before retrying."
        );
        // The wire's error text IS the refusal sentence (`error` is what rides with `isError`).
        assert_eq!(outcome.error.as_deref(), Some(outcome.content.as_str()));
        assert_eq!(outcome.media, None);
        // Nothing of the document is delivered: no head, no tail, no half a key.
        assert!(!outcome.content.contains("nextLine"));
        assert!(!outcome.content.contains("a.ts"));

        // The human half survives: `toolUi` panels ride their own bounded channel, so a refusal
        // costs the model a document and costs the UI nothing.
        let panel = json!({
            "id": "p",
            "slot": "right",
            "title": "T",
            "blocks": [{ "type": "text", "text": "still rendered" }],
        });
        let with_panels = completed_outcome(
            json!({ TOOL_UI_BRAND: [panel.clone()], "content": doc }),
            Instant::now(),
        );

        assert!(!with_panels.ok);
        assert_eq!(with_panels.content, outcome.content);
        assert_eq!(with_panels.panels, Some(json!([panel])));

        // And a document INSIDE the cap is still an ordinary COMPLETED outcome: the rule changed
        // nothing about the paths that fit.
        let small = completed_outcome(json!({ "a": 1 }), Instant::now());

        assert!(small.ok);
        assert_eq!(small.error, None);
        assert_eq!(small.content, "{\"a\":1}");
    }

    #[test]
    fn a_key_value_panel_round_trips_through_the_contract_type() {
        let panels = normalize_panels(&json!([
            {
                "id": "timeNow",
                "slot": "right",
                "title": "Current time",
                "blocks": [
                    { "type": "keyValue", "items": [{ "label": "Unix", "value": "1" }] },
                    { "type": "unknown", "text": "dropped" }
                ]
            },
            { "id": "broken" }
        ]));

        assert_eq!(panels.len(), 1);
        assert_eq!(
            panels[0].blocks,
            vec![ToolUiBlock::KeyValue {
                items: vec![ToolUiKeyValueItem {
                    label: "Unix".to_owned(),
                    value: "1".to_owned()
                }]
            }]
        );
    }
}

#[cfg(test)]
mod context_scaled_budget_tests {
    use super::*;

    #[test]
    fn the_default_window_sizes_to_the_published_byte_constants_exactly() {
        // 200000 * 4 * (8192/200000) = 32768 and 200000 * 4 * (24576/200000) = 98304 - the
        // derivation cannot drift from the flat constants it restates.
        assert_eq!(
            tool_result_budgets_for_context_tokens(DEFAULT_MODEL_CONTEXT_TOKENS),
            (32_768, 98_304)
        );
        assert_eq!(
            tool_result_budgets_for_context_tokens(DEFAULT_MODEL_CONTEXT_TOKENS),
            (
                MODEL_TOOL_RESULT_BUDGET_BYTES,
                MODEL_TOOL_RESULTS_PER_TURN_BUDGET_BYTES
            )
        );
    }

    #[test]
    fn a_tight_window_gets_the_scaled_down_budgets_and_a_loose_one_is_not_punished() {
        // 32000 * 4 * 0.04096 = 5242.88 -> 5242; 32000 * 4 * 0.12288 = 15728.64 -> 15728.
        assert_eq!(
            tool_result_budgets_for_context_tokens(32_000.0),
            (5_242, 15_728)
        );

        // 1_000_000 * 4 * 0.04096 = 163840; 1_000_000 * 4 * 0.12288 = 491520.
        assert_eq!(
            tool_result_budgets_for_context_tokens(1_000_000.0),
            (163_840, 491_520)
        );
    }

    #[test]
    fn a_corrupt_window_falls_back_to_the_default_and_the_floors_hold_a_tiny_one_up() {
        // An operator who typed 0 means "use the default"; NaN is the same answer.
        assert_eq!(
            tool_result_budgets_for_context_tokens(0.0),
            tool_result_budgets_for_context_tokens(DEFAULT_MODEL_CONTEXT_TOKENS)
        );
        assert_eq!(
            tool_result_budgets_for_context_tokens(f64::NAN),
            tool_result_budgets_for_context_tokens(DEFAULT_MODEL_CONTEXT_TOKENS)
        );

        // A 2000-token window would size to 327/983 bytes; the floors keep an envelope that can
        // contain its own note (4 KiB / 8 KiB).
        assert_eq!(
            tool_result_budgets_for_context_tokens(2_000.0),
            (4_096, 8_192)
        );
    }

    #[test]
    fn the_scaled_ledger_carries_the_sized_pair() {
        let mut turn = create_tool_result_turn_budget_for_context(32_000.0);

        assert_eq!(turn.aggregate_bytes(), 15_728);
        // The per-result figure is what `commit` charges by default; the ledger's own accessor is
        // the aggregate, so the pair is proven through one commit below the aggregate.
        let bounded = turn.commit(&"a".repeat(4_000), None, None);

        assert!(!bounded.truncated, "a result inside both budgets is intact");
        assert_eq!(bounded.original_bytes, 4_000);
        assert_eq!(turn.committed_bytes(), 4_000);
    }
}
