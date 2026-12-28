//! `knowledge` — the ONE cross-session article engine + its durable half (W10/T21).
//!
//! PORTED FROM
//! -----------
//! * `underload/harness/src/engine/core/knowledge.ts` (2,607 lines) — the PURELY IN-MEMORY,
//!   synchronous engine: uuid v4 ids, the two-revision discipline, article-grain CAS with the
//!   8 KiB-budgeted stale payload, the fixed modify apply order, no-op-commits-nothing, refs
//!   validated on write and never cascaded, the title-then-text search ranking with the rank-50
//!   ceiling, the six machine error codes and every engine bound.
//! * `underload/harness/src/server/knowledge-file-store.ts` — the DURABLE half, ported at the
//!   size this crate needs: `<databaseRoot>/harness/knowledge/index.json` (read accelerator) +
//!   ONE `<id>.json` per article, atomic staging+fsync+rename commits (the `persistence.rs`
//!   house pattern), load at boot, write on change. The TS repair pass, the digest+witness
//!   incremental gate and the report/diagnostics event plane are NOT ported (stated below).
//! * `underload/harness/src/engine/core/snapshot-validation.ts` — the strict reader verbs the
//!   engine's restore path and the file layer share.
//!
//! THE LIFETIME IS THE POINT
//! -------------------------
//! The base is DEPLOYMENT state, never session state (`knowledge.ts:549-555`;
//! `harness.ts:5054-5063` keeps it out of snapshot/reset — a session's deletion must not take
//! articles). It therefore mounts beside the OTHER deployment collaborators on [`Store`] (the
//! `scheduler`/`browser_hosts` precedent), OUTSIDE `StoreInner`: `StoreInner::remove` (a session
//! delete) and a session reset structurally cannot reach it, and a store restart rehydrates it
//! from `<root>/harness/knowledge/`. ONE instance serves every session of the deployment.
//!
//! THE ENGINE'S OWN SEAMS
//! ---------------------
//! The TS engine injects its clock and id source for tests (`KnowledgeEngineOptions`). The Rust
//! port injects the CLOCK ([`KnowledgeEngine::with_clock`]); omitted ids are minted as uuid v4, while
//! direct callers may pin stable article/paragraph uuids. `ToolExecCtx.run_options.knowledge_owner`
//! stamps `KnowledgeArticle.harness` on native tool creates; direct REST calls use the same trusted
//! owner through `context.owner`. Modification clones the article, so id + original owner survive
//! every edit and the strict reader accepts the optional `harness` key.
//!
//! STATED DEVIATIONS (all recorded in `knowledge.md`'s W10 section)
//! ----------------------------------------------------------------
//! * The TS file layer's INTERVAL GATE, trailing timer, digest+witness incremental skip, repair
//!   pass (`due`/adoption/diagnostics events) has no interval timer: the default window is ZERO
//!   (`HARNESS_KNOWLEDGE_INTERVAL_MS = 0`), so the Rust base commits every mutation SYNCHRONOUSLY
//!   inside the call that made it. A failed commit is REPORTED (diagnostics) and the pending set is
//!   carried to the next call or explicit `flush`/`dispose` barrier; the engine state is never lost.
//!   Dispose is client-scoped and never disables this shared base or kills its native child.
//! * `readStoredDate`'s `Date.parse` finiteness is re-derived arithmetically (the crate has no
//!   date dependency); the ISO-8601 grammar is the TS pattern verbatim.
//! * Character counts are UTF-16 code units, as TS's `String.length` is (`records.rs`'s rule).

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use serde_json::{Map, Value, json};

// ---------------------------------------------------------------------------
// Engine bounds (knowledge.ts:148-219 — every figure, verbatim)
// ---------------------------------------------------------------------------

/// `KNOWLEDGE_MAX_ARTICLES` (knowledge.ts:148): 100 articles, not records' 200 — one article
/// carries up to 64 × 4000-character paragraphs.
pub const MAX_ARTICLES: usize = 100;
/// `KNOWLEDGE_MAX_PARAGRAPHS` (knowledge.ts:154): also `MAX_ITEMS`, so a whole article is
/// restatable in one `modify`.
pub const MAX_PARAGRAPHS: usize = 64;
/// `KNOWLEDGE_MAX_TEXT` (knowledge.ts:160): one paragraph's text, in UTF-16 code units.
pub const MAX_TEXT: usize = 4_000;
/// `KNOWLEDGE_MAX_NOTE` (knowledge.ts:164): a reference reason is a sentence.
pub const MAX_NOTE: usize = 500;
/// `KNOWLEDGE_MAX_TITLE` (knowledge.ts:169): a title must be readable in a page row.
pub const MAX_TITLE: usize = 200;
/// `KNOWLEDGE_MAX_TAGS` / `KNOWLEDGE_MAX_TAG` (knowledge.ts:174-175).
pub const MAX_TAGS: usize = 16;
pub const MAX_TAG: usize = 64;
/// `KNOWLEDGE_MAX_REFS` (knowledge.ts:179): outgoing links per paragraph.
pub const MAX_REFS: usize = 16;
/// `KNOWLEDGE_MAX_ITEMS` (knowledge.ts:186): items per call (`content`, `setParagraphs`,
/// `moveParagraphs`, `removeParagraphs`, a `paragraphs` selection, `expects`).
pub const MAX_ITEMS: usize = 64;
/// `KNOWLEDGE_MAX_SEARCH` (knowledge.ts:192): the rank window `offset + limit <= 50` for `search`.
pub const MAX_SEARCH: usize = 50;
/// `KNOWLEDGE_LIST_DEFAULT_LIMIT` / `KNOWLEDGE_LIST_MAX_LIMIT` (knowledge.ts:196-197).
pub const LIST_DEFAULT_LIMIT: usize = 20;
pub const LIST_MAX_LIMIT: usize = 100;
/// `KNOWLEDGE_RESPONSE_BUDGET_BYTES` (knowledge.ts:211): 24 KiB, the engine's own response cap,
/// measured in escaped payload bytes and kept under `MODEL_TOOL_RESULT_BUDGET_BYTES` (32 KiB).
pub const RESPONSE_BUDGET_BYTES: usize = 24 * 1024;
/// `KNOWLEDGE_STALE_PAYLOAD_BUDGET_BYTES` (knowledge.ts:219): a stale refusal's carried article
/// degrades to metadata + outline past 8 KiB.
pub const STALE_PAYLOAD_BUDGET_BYTES: usize = 8 * 1024;

/// `KNOWLEDGE_OPERATION_VERBS` (types/index.ts:2494-2501) — the closed verb set, in the enum's
/// order. The door's default and the engine's router read this one table.
pub const VERBS: [&str; 6] = ["list", "search", "read", "create", "modify", "remove"];

/// `KNOWLEDGE_ERROR_CODES` (knowledge.ts:247-266) — the published closed set, so a test and the
/// door enumerate the SAME list the code space carries.
pub const ERROR_CODES: [&str; 6] = [
    "EKNOWLEDGE_INPUT",
    "EKNOWLEDGE_ID",
    "EKNOWLEDGE_REV",
    "EKNOWLEDGE_LIMIT",
    "EKNOWLEDGE_REF",
    "EKNOWLEDGE_NOT_FOUND",
];

// ---------------------------------------------------------------------------
// The rejection (knowledge.ts:268-288 — records' Decision O shape)
// ---------------------------------------------------------------------------

/// One rejection, coded. `code` is the machine name; `message` carries the code spliced in as
/// its FIRST token (`${code}: ${message}`, knowledge.ts:270-274) exactly like `RecordRejection`
/// (store/records.rs:100-118), so every renderer between here and the model keeps the name.
#[derive(Clone, Debug, PartialEq)]
pub struct KnowledgeRejection {
    pub code: &'static str,
    pub message: String,
    /// The structured twin a caller switches on — the stale refusal's current-article payload
    /// (`details.article`), the id collisions' `{id, index}`, the ref refusals' target pair.
    pub details: Option<Value>,
}

impl KnowledgeRejection {
    fn new(code: &'static str, message: impl Into<String>, details: Option<Value>) -> Self {
        Self {
            code,
            // The code IS the first token of the message (knowledge.ts:270): one splice.
            message: format!("{code}: {}", message.into()),
            details,
        }
    }
}

/// `knowledgeError` (knowledge.ts:270-274): one coded rejection.
fn rejection(code: &'static str, message: impl Into<String>) -> KnowledgeRejection {
    KnowledgeRejection::new(code, message, None)
}

/// `inputError` (knowledge.ts:276): the CALL is malformed — nothing in the store has to be true
/// for this to be knowable.
fn input_rejection(message: impl Into<String>) -> KnowledgeRejection {
    rejection("EKNOWLEDGE_INPUT", message)
}

// ---------------------------------------------------------------------------
// The wire types (types/index.ts:2400-2660 — key order is the TS insertion order)
// ---------------------------------------------------------------------------

/// One outgoing link (types/index.ts:2418-2424). `paragraph_id` absent links the whole article;
/// `note` absent (or all-space) carries no reason.
#[derive(Clone, Debug, PartialEq)]
pub struct KnowledgeReference {
    pub article_id: String,
    pub paragraph_id: Option<String>,
    pub note: Option<String>,
}

/// One paragraph (types/index.ts). `tags`/`refs` are OPTIONALS: absent is the stored spelling of
/// "none" (knowledge.ts:55-57), never an empty list.
#[derive(Clone, Debug, PartialEq)]
pub struct KnowledgeParagraph {
    pub id: String,
    pub text: String,
    /// Bumps ONLY when this paragraph's text/tags/refs really changed (knowledge.ts:27-32).
    pub rev: u64,
    pub created_at: String,
    pub updated_at: String,
    pub tags: Option<Vec<String>>,
    pub refs: Option<Vec<KnowledgeReference>>,
}

/// One article. `harness` is the optional owner token (TS T6): absent is the unowned spelling.
#[derive(Clone, Debug, PartialEq)]
pub struct KnowledgeArticle {
    pub id: String,
    pub title: String,
    pub created_at: String,
    pub updated_at: String,
    pub tags: Vec<String>,
    pub content: Vec<KnowledgeParagraph>,
    /// Bumps when ANYTHING in the article moves, including order (knowledge.ts:27-29).
    pub rev: u64,
    pub harness: Option<String>,
}

// ---------------------------------------------------------------------------
// Character counting and id grammar
// ---------------------------------------------------------------------------

/// The count TS's `String.length` gives: UTF-16 code units. Every bound below counts with it,
/// so one astral emoji is 2 — the same posture `store/records.rs` states.
fn char_len(value: &str) -> usize {
    value.encode_utf16().count()
}

/// The first `count` UTF-16 units of `value` (the `tag.slice(0, 24)` arm of the over-long-tag
/// message, knowledge.ts:584).
fn utf16_prefix(value: &str, count: usize) -> String {
    value
        .encode_utf16()
        .take(count)
        .map(|unit| char::from_u32(u32::from(unit)).unwrap_or('\u{FFFD}'))
        .collect()
}

/// `KNOWLEDGE_UUID_PATTERN` (knowledge.ts:297): the ONE id shape the engine mints and accepts —
/// 8-4-4-4-12 hex, case-insensitive. The file layer validates file names with this same rule.
fn is_uuid(value: &str) -> bool {
    let bytes = value.as_bytes();

    bytes.len() == 36
        && [8, 13, 18, 23]
            .iter()
            .all(|position| bytes[*position] == b'-')
        && bytes.iter().enumerate().all(|(index, byte)| {
            index == 8 || index == 13 || index == 18 || index == 23 || byte.is_ascii_hexdigit()
        })
}

/// `canonicalId` (knowledge.ts:301): trimmed, lowercased — a caller that upper-cased a uuid still
/// matches the stored row.
fn canonical_id(value: &str) -> String {
    value.trim().to_lowercase()
}

/// `isRecord` + `readOperationRecord` (knowledge.ts:361-374): a JSON object that is not an
/// array. The refusal names what was received.
fn read_record<'a>(
    value: &'a Value,
    label: &str,
) -> Result<&'a Map<String, Value>, KnowledgeRejection> {
    match value {
        Value::Object(record) => Ok(record),
        Value::Array(_) => Err(input_rejection(format!(
            "{label} takes a JSON object; received an array."
        ))),
        Value::Null => Err(input_rejection(format!(
            "{label} takes a JSON object; received null."
        ))),
        other => Err(input_rejection(format!(
            "{label} takes a JSON object; received {}.",
            value_kind(other)
        ))),
    }
}

/// The `typeof` spelling `readOperationRecord` quotes (knowledge.ts:364-373).
fn value_kind(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

/// `readItemKeys` (knowledge.ts:378-386): the exact-key check for a nested item, sharing records'
/// wording so a caller learns one rule rather than two.
fn read_item_keys(
    record: &Map<String, Value>,
    allowed: &[&str],
    label: &str,
) -> Result<(), KnowledgeRejection> {
    for key in record.keys() {
        if !allowed.contains(&key.as_str()) {
            let list = allowed
                .iter()
                .map(|key| format!("\"{key}\""))
                .collect::<Vec<_>>()
                .join(", ");

            return Err(input_rejection(format!(
                "{label} has no field \"{key}\"; it takes {list} — fix the name or drop it."
            )));
        }
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// The accepted key sets (knowledge.ts:316-343)
// ---------------------------------------------------------------------------

const OPERATION_KEYS_LIST: [&str; 5] = ["verb", "search", "tag", "limit", "offset"];
const OPERATION_KEYS_SEARCH: [&str; 5] = ["verb", "query", "tag", "limit", "offset"];
const OPERATION_KEYS_READ: [&str; 6] = ["verb", "id", "paragraphs", "from", "limit", "outline"];
const OPERATION_KEYS_CREATE: [&str; 5] = ["verb", "id", "title", "tags", "content"];
const OPERATION_KEYS_MODIFY: [&str; 10] = [
    "verb",
    "id",
    "title",
    "addTags",
    "removeTags",
    "addContent",
    "setParagraphs",
    "moveParagraphs",
    "removeParagraphs",
    "expects",
];
const OPERATION_KEYS_REMOVE: [&str; 3] = ["verb", "id", "expects"];
const CONTENT_ITEM_KEYS: [&str; 4] = ["text", "tags", "refs", "id"];
const SET_ITEM_KEYS: [&str; 4] = ["id", "text", "tags", "refs"];
const MOVE_ITEM_KEYS: [&str; 2] = ["id", "before"];
const REF_ITEM_KEYS: [&str; 3] = ["articleId", "paragraphId", "note"];
const EXPECT_ITEM_KEYS: [&str; 2] = ["id", "rev"];

// ---------------------------------------------------------------------------
// Argument readers (knowledge.ts:388-948 — label-first, the records readers' shape)
// ---------------------------------------------------------------------------

/// `readIdArgument` (knowledge.ts:392-404): a uuid argument. `field` is the field path the
/// message quotes, spelled by the CALLER, because the same reader serves a top-level `id`, an
/// element of an id array and a nested reference.
fn read_id_argument(
    label: &str,
    field: &str,
    value: Option<&Value>,
    advice: &str,
) -> Result<String, KnowledgeRejection> {
    let Some(value) = value else {
        return Err(input_rejection(format!(
            "{label} requires {field} to be a uuid string; {advice}"
        )));
    };

    let Some(text) = value.as_str() else {
        return Err(input_rejection(format!(
            "{label} requires {field} to be a uuid string; {advice}"
        )));
    };

    if text.trim().is_empty() {
        return Err(input_rejection(format!(
            "{label} requires {field} to be a uuid string; {advice}"
        )));
    }

    let id = canonical_id(text);

    if !is_uuid(&id) {
        return Err(rejection(
            "EKNOWLEDGE_ID",
            format!("{label} {field} is \"{text}\", which is not a uuid; {advice}"),
        ));
    }

    Ok(id)
}

/// `readIdArray` (knowledge.ts:409-442): a paragraph selection or removal list. Empty is legal;
/// duplicates are refused because one of the two answers would be a lie.
fn read_id_array(
    label: &str,
    field: &str,
    value: Option<&Value>,
) -> Result<Option<Vec<String>>, KnowledgeRejection> {
    let Some(value) = value else {
        return Ok(None);
    };

    let Some(entries) = value.as_array() else {
        return Err(input_rejection(format!(
            "{label} \"{field}\" must be an array of uuid strings."
        )));
    };

    if entries.len() > MAX_ITEMS {
        return Err(rejection(
            "EKNOWLEDGE_LIMIT",
            format!(
                "{label} \"{field}\" carries {} ids, over the KNOWLEDGE_MAX_ITEMS limit of {MAX_ITEMS}; send at most {MAX_ITEMS} ids per call.",
                entries.len()
            ),
        ));
    }

    let mut ids: Vec<String> = Vec::with_capacity(entries.len());
    let mut seen: HashSet<String> = HashSet::new();

    for (index, entry) in entries.iter().enumerate() {
        // The element is named, not just the array (knowledge.ts:427-429).
        let id = read_id_argument(
            label,
            &format!("\"{field}\" item {index}"),
            Some(entry),
            "ids are uuids the engine assigned.",
        )?;

        if !seen.insert(id.clone()) {
            return Err(rejection(
                "EKNOWLEDGE_ID",
                format!("{label} \"{field}\" names \"{id}\" twice; name each id once per call."),
            ));
        }

        ids.push(id);
    }

    Ok(Some(ids))
}

/// `readBooleanArgument` (knowledge.ts:444-452): absent is false; a non-boolean is a refusal.
fn read_boolean_argument(
    label: &str,
    field: &str,
    value: Option<&Value>,
) -> Result<bool, KnowledgeRejection> {
    let Some(value) = value else {
        return Ok(false);
    };

    let Some(flag) = value.as_bool() else {
        return Err(input_rejection(format!(
            "{label} \"{field}\" must be a boolean when provided."
        )));
    };

    Ok(flag)
}

/// `readOffsetArgument` (knowledge.ts:454-465).
fn read_offset_argument(label: &str, value: Option<&Value>) -> Result<u64, KnowledgeRejection> {
    let Some(value) = value else {
        return Ok(0);
    };

    let Some(number) = value.as_i64() else {
        return Err(offset_rejection(label, value));
    };

    if number < 0 {
        return Err(offset_rejection(label, value));
    }

    Ok(number as u64)
}

fn offset_rejection(label: &str, value: &Value) -> KnowledgeRejection {
    rejection(
        "EKNOWLEDGE_LIMIT",
        format!(
            "{label} \"offset\" is {}, which is not a non-negative integer; pass an offset the previous page's \"nextOffset\" gave you.",
            render_number(value)
        ),
    )
}

/// `readLimitArgument` (knowledge.ts:467-478): the PAGE bound, 1-100, default 20.
fn read_limit_argument(label: &str, value: Option<&Value>) -> Result<u64, KnowledgeRejection> {
    let Some(value) = value else {
        return Ok(LIST_DEFAULT_LIMIT as u64);
    };

    let Some(number) = value.as_i64() else {
        return Err(limit_rejection(label, value, LIST_MAX_LIMIT));
    };

    if !(1..=LIST_MAX_LIMIT as i64).contains(&number) {
        return Err(limit_rejection(label, value, LIST_MAX_LIMIT));
    }

    Ok(number as u64)
}

fn limit_rejection(label: &str, value: &Value, ceiling: usize) -> KnowledgeRejection {
    rejection(
        "EKNOWLEDGE_LIMIT",
        format!(
            "{label} \"limit\" is {}, outside the 1-{ceiling} range the KNOWLEDGE_LIST_MAX_LIMIT bound allows; pass a limit between 1 and {ceiling}.",
            render_number(value)
        ),
    )
}

/// `readFromArgument` (knowledge.ts:483-494): the read window's paragraph index.
fn read_from_argument(label: &str, value: Option<&Value>) -> Result<u64, KnowledgeRejection> {
    let Some(value) = value else {
        return Ok(0);
    };

    let Some(number) = value.as_i64() else {
        return Err(rejection(
            "EKNOWLEDGE_LIMIT",
            format!(
                "{label} \"from\" is {}, which is not a non-negative paragraph index; the outline says how many paragraphs the article holds.",
                render_number(value)
            ),
        ));
    };

    if number < 0 {
        return Err(rejection(
            "EKNOWLEDGE_LIMIT",
            format!(
                "{label} \"from\" is {}, which is not a non-negative paragraph index; the outline says how many paragraphs the article holds.",
                render_number(value)
            ),
        ));
    }

    Ok(number as u64)
}

/// `readWindowLimitArgument` (knowledge.ts:496-507): the READ window bound, 1-64 — a read window
/// is a slice of ONE article. Absent stays ABSENT (the projection's `limit` key depends on it).
fn read_window_limit_argument(
    label: &str,
    value: Option<&Value>,
) -> Result<Option<u64>, KnowledgeRejection> {
    let Some(value) = value else {
        return Ok(None);
    };

    let Some(number) = value.as_i64() else {
        return Err(window_limit_rejection(label, value));
    };

    if !(1..=MAX_PARAGRAPHS as i64).contains(&number) {
        return Err(window_limit_rejection(label, value));
    }

    Ok(Some(number as u64))
}

fn window_limit_rejection(label: &str, value: &Value) -> KnowledgeRejection {
    rejection(
        "EKNOWLEDGE_LIMIT",
        format!(
            "{label} \"limit\" is {}, outside the 1-{MAX_PARAGRAPHS} range one article's paragraphs allow (KNOWLEDGE_MAX_PARAGRAPHS); pass a limit between 1 and {MAX_PARAGRAPHS}.",
            render_number(value)
        ),
    )
}

/// The `String(value)` spelling for a limit/offset/from refusal: the number as JSON renders it.
fn render_number(value: &Value) -> String {
    match value {
        Value::Number(number) => number.to_string(),
        other => other.to_string(),
    }
}

/// `readTitle` (knowledge.ts:511-528): trimmed, never empty, capped at 200.
fn read_title(label: &str, value: Option<&Value>) -> Result<String, KnowledgeRejection> {
    let Some(text) = value.and_then(Value::as_str) else {
        return Err(input_rejection(format!(
            "{label} requires a non-empty \"title\" string; the title is how a later session finds this article again."
        )));
    };

    let title = text.trim();

    if title.is_empty() {
        return Err(input_rejection(format!(
            "{label} requires a non-empty \"title\" string; the title is how a later session finds this article again."
        )));
    }

    if char_len(title) > MAX_TITLE {
        return Err(rejection(
            "EKNOWLEDGE_LIMIT",
            format!(
                "{label} \"title\" is {} characters, over the KNOWLEDGE_MAX_TITLE limit of {MAX_TITLE}; shorten it and put the detail in a paragraph.",
                char_len(title)
            ),
        ));
    }

    Ok(title.to_owned())
}

/// `readParagraphText` (knowledge.ts:532-553): trimmed at the edges (the stored form) and capped.
fn read_paragraph_text(
    label: &str,
    value: Option<&Value>,
    where_: &str,
) -> Result<String, KnowledgeRejection> {
    let Some(text) = value.and_then(Value::as_str) else {
        return Err(input_rejection(format!(
            "{label} {where_} \"text\" must be a string."
        )));
    };

    let text = text.trim();

    if text.is_empty() {
        return Err(input_rejection(format!(
            "{label} {where_} \"text\" holds no non-space character; remove the paragraph instead of emptying it."
        )));
    }

    if char_len(text) > MAX_TEXT {
        return Err(rejection(
            "EKNOWLEDGE_LIMIT",
            format!(
                "{label} {where_} \"text\" is {} characters, over the KNOWLEDGE_MAX_TEXT limit of {MAX_TEXT}; split it into two paragraphs.",
                char_len(text)
            ),
        ));
    }

    Ok(text.to_owned())
}

/// `readTags` (knowledge.ts:557-596): trimmed, non-empty, deduped case-insensitively keeping the
/// FIRST spelling, capped twice over. Absent is an empty list.
fn read_tags(
    label: &str,
    field: &str,
    value: Option<&Value>,
) -> Result<Vec<String>, KnowledgeRejection> {
    let Some(value) = value else {
        return Ok(Vec::new());
    };

    let Some(entries) = value.as_array() else {
        return Err(input_rejection(format!(
            "{label} \"{field}\" must be an array of tag strings."
        )));
    };

    if entries.len() > MAX_TAGS {
        return Err(rejection(
            "EKNOWLEDGE_LIMIT",
            format!(
                "{label} \"{field}\" carries {} tags, over the KNOWLEDGE_MAX_TAGS limit of {MAX_TAGS}; keep the tags a search would actually filter on.",
                entries.len()
            ),
        ));
    }

    let mut tags: Vec<String> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();

    for entry in entries {
        let Some(text) = entry.as_str() else {
            return Err(input_rejection(format!(
                "{label} \"{field}\" holds \"{entry}\", which is not a non-empty tag string."
            )));
        };

        let tag = text.trim();

        if tag.is_empty() {
            return Err(input_rejection(format!(
                "{label} \"{field}\" holds \"{entry}\", which is not a non-empty tag string."
            )));
        }

        if char_len(tag) > MAX_TAG {
            return Err(rejection(
                "EKNOWLEDGE_LIMIT",
                format!(
                    "{label} \"{field}\" holds a tag of {} characters (\"{}…\"), over the KNOWLEDGE_MAX_TAG limit of {MAX_TAG}; shorten it.",
                    char_len(tag),
                    utf16_prefix(tag, 24)
                ),
            ));
        }

        // Case-insensitive dedupe keeping the first spelling (knowledge.ts:588-592).
        if seen.insert(tag.to_lowercase()) {
            tags.push(tag.to_owned());
        }
    }

    Ok(tags)
}

/// `mergeTags` (knowledge.ts:602-615): additions merged into the stored list (case-insensitive
/// dedupe, stored order first, additions appended), then removals subtracted. A tag named by BOTH
/// nets out REMOVED.
fn merge_tags(stored: &[String], added: &[String], removed: &[String]) -> Vec<String> {
    let dropped: HashSet<String> = removed.iter().map(|tag| tag.to_lowercase()).collect();
    let mut seen: HashSet<String> = HashSet::new();
    let mut merged: Vec<String> = Vec::new();

    for tag in stored.iter().chain(added.iter()) {
        if seen.insert(tag.to_lowercase()) {
            merged.push(tag.clone());
        }
    }

    merged
        .into_iter()
        .filter(|tag| !dropped.contains(&tag.to_lowercase()))
        .collect()
}

/// `sameTags` (knowledge.ts:617-625): case-INSENSITIVE equality — two spellings of one tag are
/// one tag, and a case change must not churn a paragraph `rev`.
fn same_tags(left: Option<&Vec<String>>, right: Option<&Vec<String>>) -> bool {
    let left = left.cloned().unwrap_or_default();
    let right = right.cloned().unwrap_or_default();

    left.len() == right.len()
        && left
            .iter()
            .zip(right.iter())
            .all(|(a, b)| a.to_lowercase() == b.to_lowercase())
}

/// `sameTagList` (knowledge.ts:632-633): ordered equality of ALREADY-normalized lists.
fn same_tag_list(left: &[String], right: &[String]) -> bool {
    left.len() == right.len() && left.iter().zip(right.iter()).all(|(a, b)| a == b)
}

/// One parsed reference entry (knowledge.ts:638-714): capped, canonicalized (an empty optional
/// key is ABSENT), exact duplicates collapsed; two links to one target with different notes are
/// two statements and both survive.
fn read_refs(
    label: &str,
    field: &str,
    value: Option<&Value>,
) -> Result<Vec<KnowledgeReference>, KnowledgeRejection> {
    let Some(value) = value else {
        return Ok(Vec::new());
    };

    let Some(entries) = value.as_array() else {
        return Err(input_rejection(format!(
            "{label} \"{field}\" must be an array of reference objects."
        )));
    };

    if entries.len() > MAX_REFS {
        return Err(rejection(
            "EKNOWLEDGE_LIMIT",
            format!(
                "{label} \"{field}\" carries {} references, over the KNOWLEDGE_MAX_REFS limit of {MAX_REFS} per paragraph; keep the links a reader would follow.",
                entries.len()
            ),
        ));
    }

    let mut refs: Vec<KnowledgeReference> = Vec::new();
    let mut seen: HashSet<(String, String, String)> = HashSet::new();

    for (index, entry) in entries.iter().enumerate() {
        let where_ = format!("\"{field}\" item {index}");
        let record = read_record(entry, &format!("{label} {where_}"))?;

        read_item_keys(record, &REF_ITEM_KEYS, &format!("{label} {where_}"))?;

        let article_id = read_id_argument(
            &format!("{label} {where_}"),
            "\"articleId\"",
            record.get("articleId"),
            "a reference names an article by its uuid.",
        )?;

        let paragraph_id = match record.get("paragraphId") {
            Some(_) => Some(read_id_argument(
                &format!("{label} {where_}"),
                "\"paragraphId\"",
                record.get("paragraphId"),
                "omit \"paragraphId\" to link the whole article.",
            )?),
            None => None,
        };

        let mut note: Option<String> = None;

        if let Some(note_value) = record.get("note") {
            let Some(text) = note_value.as_str() else {
                return Err(input_rejection(format!(
                    "{label} {where_} \"note\" must be a string."
                )));
            };

            let trimmed = text.trim();

            if char_len(trimmed) > MAX_NOTE {
                return Err(rejection(
                    "EKNOWLEDGE_LIMIT",
                    format!(
                        "{label} {where_} \"note\" is {} characters, over the KNOWLEDGE_MAX_NOTE limit of {MAX_NOTE}; say why in one line.",
                        char_len(trimmed)
                    ),
                ));
            }

            // An all-space note is an ABSENT note (knowledge.ts:695-697).
            if !trimmed.is_empty() {
                note = Some(trimmed.to_owned());
            }
        }

        let key = (
            article_id.clone(),
            paragraph_id.clone().unwrap_or_default(),
            note.clone().unwrap_or_default(),
        );

        if seen.insert(key) {
            refs.push(KnowledgeReference {
                article_id,
                paragraph_id,
                note,
            });
        }
    }

    Ok(refs)
}

/// `sameRefs` (knowledge.ts:718-737): two refs lists compared as VALUES — order matters, a
/// reordering is an edit.
fn same_refs(
    left: Option<&Vec<KnowledgeReference>>,
    right: Option<&Vec<KnowledgeReference>>,
) -> bool {
    let left = left.cloned().unwrap_or_default();
    let right = right.cloned().unwrap_or_default();

    if left.len() != right.len() {
        return false;
    }

    left.iter().zip(right.iter()).all(|(a, b)| {
        a.article_id == b.article_id
            && a.paragraph_id.as_deref().unwrap_or_default()
                == b.paragraph_id.as_deref().unwrap_or_default()
            && a.note.as_deref().unwrap_or_default() == b.note.as_deref().unwrap_or_default()
    })
}

/// One paragraph as the CALLER described it (knowledge.ts:740-797).
struct ParsedContent {
    id: Option<String>,
    text: String,
    tags: Vec<String>,
    refs: Vec<KnowledgeReference>,
}

fn read_content_items(
    label: &str,
    field: &str,
    value: Option<&Value>,
) -> Result<Vec<ParsedContent>, KnowledgeRejection> {
    let Some(value) = value else {
        return Ok(Vec::new());
    };

    let Some(entries) = value.as_array() else {
        return Err(input_rejection(format!(
            "{label} \"{field}\" must be an array of paragraph strings or objects."
        )));
    };

    if entries.len() > MAX_ITEMS {
        return Err(rejection(
            "EKNOWLEDGE_LIMIT",
            format!(
                "{label} \"{field}\" carries {} paragraphs, over the KNOWLEDGE_MAX_ITEMS limit of {MAX_ITEMS} per call; send the rest in a second call.",
                entries.len()
            ),
        ));
    }

    let mut parsed: Vec<ParsedContent> = Vec::with_capacity(entries.len());

    for (index, entry) in entries.iter().enumerate() {
        let where_ = format!("\"{field}\" item {index}");

        // A bare string is the common shape (knowledge.ts:767-770).
        if let Some(text) = entry.as_str() {
            parsed.push(ParsedContent {
                id: None,
                text: read_paragraph_text(label, Some(&Value::String(text.to_owned())), &where_)?,
                tags: Vec::new(),
                refs: Vec::new(),
            });

            continue;
        }

        let record = read_record(entry, &format!("{label} {where_}"))?;

        read_item_keys(record, &CONTENT_ITEM_KEYS, &format!("{label} {where_}"))?;

        if record.get("text").is_none() {
            return Err(input_rejection(format!(
                "{label} {where_} requires \"text\" (or pass the paragraph as a plain string)."
            )));
        }

        parsed.push(ParsedContent {
            id: match record.get("id") {
                Some(_) => Some(read_id_argument(
                    &format!("{label} {where_}"),
                    "\"id\"",
                    record.get("id"),
                    "pin a uuid of your own, or omit \"id\" and let the engine assign one.",
                )?),
                None => None,
            },
            text: read_paragraph_text(label, record.get("text"), &where_)?,
            tags: read_tags(&format!("{label} {where_}"), "tags", record.get("tags"))?,
            refs: read_refs(&format!("{label} {where_}"), "refs", record.get("refs"))?,
        });
    }

    Ok(parsed)
}

/// One `setParagraphs` entry (knowledge.ts:801-848): `has_*` carries ABSENT-vs-PRESENT through
/// the normalization, because "leave the tags alone" and "clear the tags" are different asks.
struct ParsedSet {
    id: String,
    has_text: bool,
    text: Option<String>,
    has_tags: bool,
    tags: Option<Vec<String>>,
    has_refs: bool,
    refs: Option<Vec<KnowledgeReference>>,
}

fn read_set_items(
    label: &str,
    value: Option<&Value>,
) -> Result<Vec<ParsedSet>, KnowledgeRejection> {
    let Some(value) = value else {
        return Ok(Vec::new());
    };

    let Some(entries) = value.as_array() else {
        return Err(input_rejection(format!(
            "{label} \"setParagraphs\" must be an array of {{ id, text?, tags?, refs? }} objects."
        )));
    };

    if entries.len() > MAX_ITEMS {
        return Err(rejection(
            "EKNOWLEDGE_LIMIT",
            format!(
                "{label} \"setParagraphs\" carries {} entries, over the KNOWLEDGE_MAX_ITEMS limit of {MAX_ITEMS} per call; send the rest in a second call.",
                entries.len()
            ),
        ));
    }

    let mut parsed: Vec<ParsedSet> = Vec::with_capacity(entries.len());

    for (index, entry) in entries.iter().enumerate() {
        let where_ = "\"setParagraphs\" item {index}";
        let where_ = where_.replace("{index}", &index.to_string());
        let record = read_record(entry, &format!("{label} {where_}"))?;

        read_item_keys(record, &SET_ITEM_KEYS, &format!("{label} {where_}"))?;

        let id = read_id_argument(
            &format!("{label} {where_}"),
            "\"id\"",
            record.get("id"),
            "read the article for its paragraph ids, or use \"addContent\" to append a new one.",
        )?;

        let has_text = record.contains_key("text");
        let text = if has_text {
            Some(read_paragraph_text(label, record.get("text"), &where_)?)
        } else {
            None
        };

        let has_tags = record.contains_key("tags");
        let tags = if has_tags {
            Some(read_tags(
                &format!("{label} {where_}"),
                "tags",
                record.get("tags"),
            )?)
        } else {
            None
        };

        let has_refs = record.contains_key("refs");
        let refs = if has_refs {
            Some(read_refs(
                &format!("{label} {where_}"),
                "refs",
                record.get("refs"),
            )?)
        } else {
            None
        };

        parsed.push(ParsedSet {
            id,
            has_text,
            text,
            has_tags,
            tags,
            has_refs,
            refs,
        });
    }

    Ok(parsed)
}

/// One `moveParagraphs` entry (knowledge.ts:850-888).
struct ParsedMove {
    id: String,
    before: Option<String>,
}

fn read_move_items(
    label: &str,
    value: Option<&Value>,
) -> Result<Vec<ParsedMove>, KnowledgeRejection> {
    let Some(value) = value else {
        return Ok(Vec::new());
    };

    let Some(entries) = value.as_array() else {
        return Err(input_rejection(format!(
            "{label} \"moveParagraphs\" must be an array of {{ id, before? }} objects."
        )));
    };

    if entries.len() > MAX_ITEMS {
        return Err(rejection(
            "EKNOWLEDGE_LIMIT",
            format!(
                "{label} \"moveParagraphs\" carries {} entries, over the KNOWLEDGE_MAX_ITEMS limit of {MAX_ITEMS} per call.",
                entries.len()
            ),
        ));
    }

    let mut parsed: Vec<ParsedMove> = Vec::with_capacity(entries.len());

    for (index, entry) in entries.iter().enumerate() {
        let where_ = format!("\"moveParagraphs\" item {index}");
        let record = read_record(entry, &format!("{label} {where_}"))?;

        read_item_keys(record, &MOVE_ITEM_KEYS, &format!("{label} {where_}"))?;

        let id = read_id_argument(
            &format!("{label} {where_}"),
            "\"id\"",
            record.get("id"),
            "the outline lists the paragraph ids.",
        )?;

        let before = match record.get("before") {
            Some(_) => Some(read_id_argument(
                &format!("{label} {where_}"),
                "\"before\"",
                record.get("before"),
                "omit \"before\" to move the paragraph to the end.",
            )?),
            None => None,
        };

        parsed.push(ParsedMove { id, before });
    }

    Ok(parsed)
}

/// One CAS token (knowledge.ts:893-948): the tokens, deduped on identical id+rev pairs. One
/// article per call is the SCHEMA's rule (`maxItems: 1`, the door's); the engine folds a
/// repeated identical token and refuses two different tokens for one article.
fn read_expects(
    label: &str,
    value: Option<&Value>,
) -> Result<Vec<(String, u64)>, KnowledgeRejection> {
    let Some(value) = value else {
        return Ok(Vec::new());
    };

    let Some(entries) = value.as_array() else {
        return Err(input_rejection(format!(
            "{label} \"expects\" must be an array of {{ id, rev }} objects."
        )));
    };

    if entries.len() > MAX_ITEMS {
        return Err(rejection(
            "EKNOWLEDGE_LIMIT",
            format!(
                "{label} \"expects\" carries {} tokens, over the KNOWLEDGE_MAX_ITEMS limit of {MAX_ITEMS} per call.",
                entries.len()
            ),
        ));
    }

    let mut expects: Vec<(String, u64)> = Vec::new();
    let mut by_id: Vec<(String, u64)> = Vec::new();

    for (index, entry) in entries.iter().enumerate() {
        let where_ = format!("\"expects\" item {index}");
        let record = read_record(entry, &format!("{label} {where_}"))?;

        read_item_keys(record, &EXPECT_ITEM_KEYS, &format!("{label} {where_}"))?;

        let id = read_id_argument(
            &format!("{label} {where_}"),
            "\"id\"",
            record.get("id"),
            "the token names the article this call writes.",
        )?;

        let rev = match record.get("rev").and_then(Value::as_i64) {
            Some(rev) if rev >= 1 => rev as u64,
            _ => {
                return Err(input_rejection(format!(
                    "{label} {where_} \"rev\" is {}, which is not a revision the engine ever mints; pass the \"rev\" the last read reported.",
                    record
                        .get("rev")
                        .map(render_number)
                        .unwrap_or_else(|| "undefined".to_owned())
                )));
            }
        };

        if let Some((_, prior)) = by_id.iter().find(|(existing, _)| *existing == id) {
            if *prior != rev {
                return Err(rejection(
                    "EKNOWLEDGE_ID",
                    format!(
                        "{label} \"expects\" gives article \"{id}\" two different tokens ({prior} and {rev}); pass one token per article."
                    ),
                ));
            }

            // An identical repeat is collapsed (knowledge.ts:940).
            continue;
        }

        by_id.push((id.clone(), rev));
        expects.push((id, rev));
    }

    Ok(expects)
}

// ---------------------------------------------------------------------------
// Detached copies and projections (knowledge.ts:950-1025 — copy on the way out, ALWAYS)
// ---------------------------------------------------------------------------

/// One reference's wire form: `articleId`, then the conditionals (knowledge.ts:960-964).
fn ref_json(reference: &KnowledgeReference) -> Value {
    let mut map = Map::new();

    map.insert("articleId".into(), json!(reference.article_id));

    if let Some(paragraph_id) = &reference.paragraph_id {
        map.insert("paragraphId".into(), json!(paragraph_id));
    }

    if let Some(note) = &reference.note {
        map.insert("note".into(), json!(note));
    }

    Value::Object(map)
}

/// One paragraph's wire form (knowledge.ts:966-974): `tags`/`refs` stay ABSENT when empty.
fn paragraph_json(paragraph: &KnowledgeParagraph) -> Value {
    let mut map = Map::new();

    map.insert("id".into(), json!(paragraph.id));
    map.insert("text".into(), json!(paragraph.text));
    map.insert("rev".into(), json!(paragraph.rev));
    map.insert("createdAt".into(), json!(paragraph.created_at));
    map.insert("updatedAt".into(), json!(paragraph.updated_at));

    if let Some(tags) = &paragraph.tags {
        map.insert("tags".into(), json!(tags));
    }

    if let Some(refs) = &paragraph.refs {
        map.insert(
            "refs".into(),
            json!(refs.iter().map(ref_json).collect::<Vec<_>>()),
        );
    }

    Value::Object(map)
}

/// One article's wire form (knowledge.ts:980-989): key order fixed, `harness` conditional.
fn article_json(article: &KnowledgeArticle) -> Value {
    let mut map = Map::new();

    map.insert("id".into(), json!(article.id));
    map.insert("title".into(), json!(article.title));
    map.insert("createdAt".into(), json!(article.created_at));
    map.insert("updatedAt".into(), json!(article.updated_at));
    map.insert("tags".into(), json!(article.tags));
    map.insert(
        "content".into(),
        json!(
            article
                .content
                .iter()
                .map(paragraph_json)
                .collect::<Vec<_>>()
        ),
    );
    map.insert("rev".into(), json!(article.rev));

    if let Some(harness) = &article.harness {
        map.insert("harness".into(), json!(harness));
    }

    Value::Object(map)
}

/// `metaOf` (knowledge.ts:993-1001): the read projections expose ownership only when present.
fn meta_json(article: &KnowledgeArticle) -> Value {
    let mut map = Map::new();

    map.insert("id".into(), json!(article.id));
    map.insert("title".into(), json!(article.title));
    map.insert("tags".into(), json!(article.tags));
    map.insert("createdAt".into(), json!(article.created_at));
    map.insert("updatedAt".into(), json!(article.updated_at));
    map.insert("rev".into(), json!(article.rev));

    if let Some(harness) = &article.harness {
        map.insert("harness".into(), json!(harness));
    }

    Value::Object(map)
}

/// `summaryOf` (knowledge.ts:1006-1009): metadata + paragraph count and NOTHING else — the
/// drill-in step, so bodies are ABSENT rather than emptied.
fn summary_json(article: &KnowledgeArticle) -> Value {
    let mut map = match meta_json(article) {
        Value::Object(map) => map,
        other => other.as_object().expect("an object").clone(),
    };

    map.insert("paragraphCount".into(), json!(article.content.len()));

    Value::Object(map)
}

/// `outlineOf` (knowledge.ts:1013-1020): everything about a paragraph except its text.
fn outline_json(paragraph: &KnowledgeParagraph) -> Value {
    let mut map = Map::new();

    map.insert("id".into(), json!(paragraph.id));
    map.insert("rev".into(), json!(paragraph.rev));
    map.insert("updatedAt".into(), json!(paragraph.updated_at));
    map.insert("chars".into(), json!(char_len(&paragraph.text)));

    if let Some(tags) = &paragraph.tags {
        map.insert("tags".into(), json!(tags));
    }

    if let Some(refs) = &paragraph.refs {
        map.insert(
            "refs".into(),
            json!(refs.iter().map(ref_json).collect::<Vec<_>>()),
        );
    }

    Value::Object(map)
}

/// `missingIdOf` (knowledge.ts:1025): the paragraph id when the paragraph is what is missing,
/// otherwise the article id. One rule everywhere `danglingRefs` is emitted.
fn missing_id_of(reference: &KnowledgeReference) -> &str {
    reference
        .paragraph_id
        .as_deref()
        .unwrap_or(&reference.article_id)
}

// ---------------------------------------------------------------------------
// Snapshot validation (knowledge.ts:1049-1301 — the strict reader, shared with the file layer)
// ---------------------------------------------------------------------------

/// `readSnapshotRecord` (snapshot-validation.ts:45-51).
fn snap_record<'a>(
    value: &'a Value,
    label: &str,
) -> Result<&'a Map<String, Value>, KnowledgeRejection> {
    match value {
        Value::Object(record) => Ok(record),
        other => Err(rejection(
            "EKNOWLEDGE_INPUT",
            format!(
                "{label} must be a JSON object; received {}.",
                value_kind(other)
            ),
        )),
    }
}

/// `readSnapshotArray` (snapshot-validation.ts:53-59).
fn snap_array<'a>(value: &'a Value, label: &str) -> Result<&'a [Value], KnowledgeRejection> {
    match value {
        Value::Array(entries) => Ok(entries),
        other => Err(rejection(
            "EKNOWLEDGE_INPUT",
            format!("{label} must be an array; received {}.", value_kind(other)),
        )),
    }
}

/// `countNoun` (snapshot-validation.ts:69-70).
fn count_noun(count: usize, noun: &str) -> String {
    format!("{count} {noun}{}", if count == 1 { "" } else { "s" })
}

/// `readSnapshotString` (snapshot-validation.ts:72-93): a string within [min, max] UTF-16 units.
fn snap_string(
    value: &Value,
    label: &str,
    min: Option<usize>,
    max: Option<usize>,
) -> Result<String, KnowledgeRejection> {
    let Some(text) = value.as_str() else {
        return Err(rejection(
            "EKNOWLEDGE_INPUT",
            format!("{label} must be a string; received {}.", value_kind(value)),
        ));
    };

    let length = char_len(text);

    if let Some(min) = min.filter(|min| length < *min) {
        return Err(rejection(
            "EKNOWLEDGE_INPUT",
            format!("{label} must be at least {}.", count_noun(min, "character")),
        ));
    }

    if let Some(max) = max.filter(|max| length > *max) {
        return Err(rejection(
            "EKNOWLEDGE_INPUT",
            format!("{label} must be at most {}.", count_noun(max, "character")),
        ));
    }

    Ok(text.to_owned())
}

/// `readSnapshotInteger` (snapshot-validation.ts:103-121): a safe integer within [min, max].
fn snap_integer(value: &Value, label: &str, min: i64, max: i64) -> Result<u64, KnowledgeRejection> {
    let Some(number) = value.as_i64() else {
        return Err(rejection(
            "EKNOWLEDGE_INPUT",
            format!(
                "{label} must be a safe integer; received {}.",
                value_kind(value)
            ),
        ));
    };

    if number < min || number > max {
        return Err(rejection(
            "EKNOWLEDGE_INPUT",
            format!("{label} must be between {min} and {max}."),
        ));
    }

    Ok(number as u64)
}

/// `readSnapshotKeys` (snapshot-validation.ts:128-150): exact key sets — an unknown key and a
/// missing required key are both data loss, so both refuse.
fn snap_keys(
    record: &Map<String, Value>,
    allowed: &[&str],
    optional: &[&str],
    label: &str,
) -> Result<(), KnowledgeRejection> {
    for key in record.keys() {
        if !allowed.contains(&key.as_str()) {
            return Err(rejection(
                "EKNOWLEDGE_INPUT",
                format!("{label} has an unknown field \"{key}\"."),
            ));
        }
    }

    for key in allowed {
        if optional.contains(key) {
            continue;
        }

        if !record.contains_key(*key) {
            return Err(rejection(
                "EKNOWLEDGE_INPUT",
                format!("{label} is missing the field \"{key}\"."),
            ));
        }
    }

    Ok(())
}

/// `ISO_DATE_PATTERN` + `readStoredDate` (knowledge.ts:1049-1062): the ISO-8601 grammar, verbatim,
/// with `Date.parse`'s finiteness re-derived arithmetically (no date dependency in this crate).
fn read_stored_date(value: &Value, label: &str) -> Result<String, KnowledgeRejection> {
    let text = snap_string(value, label, Some(1), None)?;
    let bytes = text.as_bytes();

    // ^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,9})?(Z|[+-]\d{2}:\d{2})$ — the base shape
    // first, then the tail: a bare `Z`, or a 1-9-digit fraction before `Z` or a ±HH:MM offset.
    let base_ok = bytes.len() >= 19
        && bytes[4] == b'-'
        && bytes[7] == b'-'
        && bytes[10] == b'T'
        && bytes[13] == b':'
        && bytes[16] == b':'
        && bytes[..4].iter().all(|b| b.is_ascii_digit())
        && bytes[5..7].iter().all(|b| b.is_ascii_digit())
        && bytes[8..10].iter().all(|b| b.is_ascii_digit())
        && bytes[11..13].iter().all(|b| b.is_ascii_digit())
        && bytes[14..16].iter().all(|b| b.is_ascii_digit())
        && bytes[17..19].iter().all(|b| b.is_ascii_digit());

    let tail = &text[19.min(text.len())..];
    let tail_ok = tail == "Z"
        || (tail.starts_with('.') && {
            let rest = &tail[1..];
            let (digits, offset) = match rest.find(['Z', '+', '-']) {
                Some(index) => (&rest[..index], &rest[index..]),
                None => (rest, ""),
            };

            !digits.is_empty()
                && digits.len() <= 9
                && digits.bytes().all(|b| b.is_ascii_digit())
                && (offset == "Z"
                    || (offset.len() == 6
                        && (offset.as_bytes()[0] == b'+' || offset.as_bytes()[0] == b'-')
                        && offset.as_bytes()[1..3].iter().all(|b| b.is_ascii_digit())
                        && offset.as_bytes()[3] == b':'
                        && offset.as_bytes()[4..6].iter().all(|b| b.is_ascii_digit())))
        });

    // The calendar sanity `Date.parse` gives for free: month 01-12, day 01-31 (a short month rolls
    // over in JS, which is finite), hour <= 23, minute/second <= 59.
    let month: u32 = text[5..7].parse().unwrap_or(0);
    let day: u32 = text[8..10].parse().unwrap_or(0);
    let hour: u32 = text[11..13].parse().unwrap_or(24);
    let minute: u32 = text[14..16].parse().unwrap_or(60);
    let second: u32 = text[17..19].parse().unwrap_or(60);

    let calendar_ok = (1..=12).contains(&month)
        && (1..=31).contains(&day)
        && hour <= 23
        && minute <= 59
        && second <= 59;

    if !(base_ok && tail_ok && calendar_ok) {
        return Err(rejection(
            "EKNOWLEDGE_INPUT",
            format!(
                "{label} is \"{text}\", which is not an ISO-8601 timestamp; the engine writes dates as Date#toISOString() renders them."
            ),
        ));
    }

    Ok(text)
}

/// `readStoredId` (knowledge.ts:1064-1086): a uuid, unique across the whole store — ids are
/// unique across ARTICLES AND PARAGRAPHS, which is what makes every `refs` target absolute.
fn read_stored_id(
    value: &Value,
    label: &str,
    taken: &mut HashSet<String>,
) -> Result<String, KnowledgeRejection> {
    let text = snap_string(value, label, Some(1), None)?;

    if !is_uuid(&text) {
        return Err(rejection(
            "EKNOWLEDGE_ID",
            format!(
                "{label} is \"{text}\", which is not a uuid; every knowledge id is uuid v4 text the engine minted."
            ),
        ));
    }

    let id = canonical_id(&text);

    if taken.contains(&id) {
        return Err(rejection(
            "EKNOWLEDGE_ID",
            format!(
                "{label} repeats the id \"{id}\", which this state already uses; ids are unique across the whole store, so one paragraph may not share an id with another."
            ),
        ));
    }

    taken.insert(id.clone());

    Ok(id)
}

/// `readStoredTags` (knowledge.ts:1088-1117).
fn read_stored_tags(value: &Value, label: &str) -> Result<Vec<String>, KnowledgeRejection> {
    let list = snap_array(value, label)?;

    if list.len() > MAX_TAGS {
        return Err(rejection(
            "EKNOWLEDGE_LIMIT",
            format!(
                "{label} holds {} tags, over the KNOWLEDGE_MAX_TAGS limit of {MAX_TAGS}.",
                list.len()
            ),
        ));
    }

    let mut tags: Vec<String> = Vec::with_capacity(list.len());

    for (index, entry) in list.iter().enumerate() {
        let tag = snap_string(entry, &format!("{label}[{index}]"), Some(1), None)?
            .trim()
            .to_owned();

        if tag.is_empty() {
            return Err(rejection(
                "EKNOWLEDGE_INPUT",
                format!("{label}[{index}] is blank; a tag holds at least one character."),
            ));
        }

        if char_len(&tag) > MAX_TAG {
            return Err(rejection(
                "EKNOWLEDGE_LIMIT",
                format!(
                    "{label}[{index}] is {} characters, over the KNOWLEDGE_MAX_TAG limit of {MAX_TAG}.",
                    char_len(&tag)
                ),
            ));
        }

        tags.push(tag);
    }

    Ok(tags)
}

/// `readStoredHarness` (knowledge.ts:1125-1136): the owner token, size-bounded, never blank.
fn read_stored_harness(value: &Value, label: &str) -> Result<String, KnowledgeRejection> {
    let owner = snap_string(value, label, Some(1), Some(MAX_TAG))?
        .trim()
        .to_owned();

    if owner.is_empty() {
        return Err(rejection(
            "EKNOWLEDGE_INPUT",
            format!(
                "{label} is blank; an article either names the harness that created it or omits the field (unowned)."
            ),
        ));
    }

    Ok(owner)
}

/// `readStoredRefs` (knowledge.ts:1138-1169).
fn read_stored_refs(
    value: &Value,
    label: &str,
) -> Result<Vec<KnowledgeReference>, KnowledgeRejection> {
    let list = snap_array(value, label)?;

    if list.len() > MAX_REFS {
        return Err(rejection(
            "EKNOWLEDGE_LIMIT",
            format!(
                "{label} holds {} references, over the KNOWLEDGE_MAX_REFS limit of {MAX_REFS}.",
                list.len()
            ),
        ));
    }

    let mut refs: Vec<KnowledgeReference> = Vec::with_capacity(list.len());

    for (index, entry) in list.iter().enumerate() {
        let where_ = format!("{label}[{index}]");
        let record = snap_record(entry, &where_)?;

        snap_keys(
            record,
            &["articleId", "paragraphId", "note"],
            &["paragraphId", "note"],
            &where_,
        )?;

        let mut fresh: HashSet<String> = HashSet::new();
        let article_id = read_stored_id(
            record.get("articleId").expect("a required key"),
            &format!("{where_}.articleId"),
            &mut fresh,
        )?;

        let paragraph_id = match record.get("paragraphId") {
            Some(value) => Some(read_stored_id(
                value,
                &format!("{where_}.paragraphId"),
                &mut HashSet::new(),
            )?),
            None => None,
        };

        let note = match record.get("note") {
            Some(value) => Some(snap_string(
                value,
                &format!("{where_}.note"),
                Some(1),
                Some(MAX_NOTE),
            )?),
            None => None,
        };

        refs.push(KnowledgeReference {
            article_id,
            paragraph_id,
            note,
        });
    }

    Ok(refs)
}

/// `readStoredParagraph` (knowledge.ts:1171-1211).
fn read_stored_paragraph(
    value: &Value,
    label: &str,
    article_id: &str,
    paragraph_ids: &mut HashSet<String>,
) -> Result<KnowledgeParagraph, KnowledgeRejection> {
    let record = snap_record(value, label)?;

    snap_keys(
        record,
        &[
            "id",
            "text",
            "rev",
            "createdAt",
            "updatedAt",
            "tags",
            "refs",
        ],
        &["tags", "refs"],
        label,
    )?;

    let id = read_stored_id(
        record.get("id").expect("a required key"),
        &format!("{label}.id"),
        paragraph_ids,
    )?;
    let text = snap_string(
        record.get("text").expect("a required key"),
        &format!("{label}.text"),
        Some(1),
        None,
    )?
    .trim()
    .to_owned();

    if text.is_empty() {
        return Err(rejection(
            "EKNOWLEDGE_INPUT",
            format!(
                "{label}.text is blank; article \"{article_id}\" should not carry an empty paragraph, so drop it."
            ),
        ));
    }

    if char_len(&text) > MAX_TEXT {
        return Err(rejection(
            "EKNOWLEDGE_LIMIT",
            format!(
                "{label}.text is {} characters, over the KNOWLEDGE_MAX_TEXT limit of {MAX_TEXT}.",
                char_len(&text)
            ),
        ));
    }

    let mut paragraph = KnowledgeParagraph {
        id,
        text,
        rev: snap_integer(
            record.get("rev").expect("a required key"),
            &format!("{label}.rev"),
            1,
            i64::MAX,
        )?,
        created_at: read_stored_date(
            record.get("createdAt").expect("a required key"),
            &format!("{label}.createdAt"),
        )?,
        updated_at: read_stored_date(
            record.get("updatedAt").expect("a required key"),
            &format!("{label}.updatedAt"),
        )?,
        tags: None,
        refs: None,
    };

    if let Some(tags) = record.get("tags") {
        paragraph.tags = Some(read_stored_tags(tags, &format!("{label}.tags"))?);
    }

    if let Some(refs) = record.get("refs") {
        paragraph.refs = Some(read_stored_refs(refs, &format!("{label}.refs"))?);
    }

    Ok(paragraph)
}

/// `readStoredArticle` (knowledge.ts:1213-1268).
fn read_stored_article(
    value: &Value,
    label: &str,
    article_ids: &mut HashSet<String>,
    paragraph_ids: &mut HashSet<String>,
) -> Result<KnowledgeArticle, KnowledgeRejection> {
    let record = snap_record(value, label)?;

    // `harness` is the one MAY-BE-ABSENT article field (knowledge.ts:1221-1231).
    snap_keys(
        record,
        &[
            "id",
            "title",
            "createdAt",
            "updatedAt",
            "tags",
            "content",
            "rev",
            "harness",
        ],
        &["harness"],
        label,
    )?;

    let id = read_stored_id(
        record.get("id").expect("a required key"),
        &format!("{label}.id"),
        article_ids,
    )?;
    let title = snap_string(
        record.get("title").expect("a required key"),
        &format!("{label}.title"),
        Some(1),
        None,
    )?
    .trim()
    .to_owned();

    if title.is_empty() {
        return Err(rejection(
            "EKNOWLEDGE_INPUT",
            format!("{label}.title is blank; a knowledge article is found by its title."),
        ));
    }

    if char_len(&title) > MAX_TITLE {
        return Err(rejection(
            "EKNOWLEDGE_LIMIT",
            format!(
                "{label}.title is {} characters, over the KNOWLEDGE_MAX_TITLE limit of {MAX_TITLE}.",
                char_len(&title)
            ),
        ));
    }

    let content_entries = snap_array(
        record.get("content").expect("a required key"),
        &format!("{label}.content"),
    )?;

    if content_entries.len() > MAX_PARAGRAPHS {
        return Err(rejection(
            "EKNOWLEDGE_LIMIT",
            format!(
                "{label}.content holds {} paragraphs, over the KNOWLEDGE_MAX_PARAGRAPHS limit of {MAX_PARAGRAPHS}.",
                content_entries.len()
            ),
        ));
    }

    let mut content: Vec<KnowledgeParagraph> = Vec::with_capacity(content_entries.len());

    for (index, entry) in content_entries.iter().enumerate() {
        content.push(read_stored_paragraph(
            entry,
            &format!("{label}.content[{index}]"),
            &id,
            paragraph_ids,
        )?);
    }

    let mut article = KnowledgeArticle {
        id,
        title,
        created_at: read_stored_date(
            record.get("createdAt").expect("a required key"),
            &format!("{label}.createdAt"),
        )?,
        updated_at: read_stored_date(
            record.get("updatedAt").expect("a required key"),
            &format!("{label}.updatedAt"),
        )?,
        tags: read_stored_tags(
            record.get("tags").expect("a required key"),
            &format!("{label}.tags"),
        )?,
        content,
        rev: snap_integer(
            record.get("rev").expect("a required key"),
            &format!("{label}.rev"),
            1,
            i64::MAX,
        )?,
        harness: None,
    };

    if let Some(harness) = record.get("harness") {
        article.harness = Some(read_stored_harness(harness, &format!("{label}.harness"))?);
    }

    Ok(article)
}

/// `readKnowledgeStoreState` (knowledge.ts:1273-1301): the strict reader for a whole store — the
/// exact input `restore` takes and the file layer reuses per article. Returns DETACHED copies.
fn read_store_state(value: &Value) -> Result<(u64, Vec<KnowledgeArticle>), KnowledgeRejection> {
    let root = snap_record(value, "knowledge state")?;

    snap_keys(root, &["storeRev", "articles"], &[], "knowledge state")?;

    let store_rev = snap_integer(
        root.get("storeRev").expect("a required key"),
        "knowledge state.storeRev",
        0,
        i64::MAX,
    )?;
    let raw = snap_array(
        root.get("articles").expect("a required key"),
        "knowledge state.articles",
    )?;

    if raw.len() > MAX_ARTICLES {
        return Err(rejection(
            "EKNOWLEDGE_LIMIT",
            format!(
                "knowledge state.articles holds {} articles, over the KNOWLEDGE_MAX_ARTICLES limit of {MAX_ARTICLES}; remove an article before restoring.",
                raw.len()
            ),
        ));
    }

    let mut article_ids: HashSet<String> = HashSet::new();
    let mut paragraph_ids: HashSet<String> = HashSet::new();
    let mut articles: Vec<KnowledgeArticle> = Vec::with_capacity(raw.len());

    for (index, entry) in raw.iter().enumerate() {
        articles.push(read_stored_article(
            entry,
            &format!("knowledge state.articles[{index}]"),
            &mut article_ids,
            &mut paragraph_ids,
        )?);
    }

    Ok((store_rev, articles))
}

// ---------------------------------------------------------------------------
// The stale-refusal payload (knowledge.ts:1316-1360 — records' R9 at article grain)
// ---------------------------------------------------------------------------

/// The structured twin `details.article` carries and the message's `current:` tail serializes —
/// ONE projection, so the caller reading `details` and the model reading the message are never
/// shown two payloads. Degrades to metadata + OUTLINE past the 8 KiB budget.
struct StalePayload {
    value: Value,
    text: String,
    projected: bool,
    note: Option<String>,
}

fn stale_payload_of(article: &KnowledgeArticle) -> StalePayload {
    let full = article_json(article);
    let full_text = serde_json::to_string(&full).expect("an article serializes");

    if crate::payload::model_payload_bytes(&full_text) <= STALE_PAYLOAD_BUDGET_BYTES {
        return StalePayload {
            value: full,
            text: full_text,
            projected: false,
            note: None,
        };
    }

    // The degradation is a STATED fact: metadata + outline (ids, revs, sizes, no text).
    let mut map = match meta_json(article) {
        Value::Object(map) => map,
        other => other.as_object().expect("an object").clone(),
    };

    map.insert("paragraphCount".into(), json!(article.content.len()));
    map.insert(
        "outline".into(),
        json!(article.content.iter().map(outline_json).collect::<Vec<_>>()),
    );

    let projected = Value::Object(map);
    let text = serde_json::to_string(&projected).expect("a projection serializes");

    StalePayload {
        value: projected,
        text,
        projected: true,
        note: Some("paragraph text omitted".to_owned()),
    }
}

/// `staleArticleError` (knowledge.ts:1342-1360): the one message every rejected CAS write shows.
fn stale_article_error(
    label: &str,
    article: &KnowledgeArticle,
    expected: u64,
) -> KnowledgeRejection {
    let payload = stale_payload_of(article);

    let mut details = Map::new();

    details.insert("id".into(), json!(article.id));
    details.insert("expectedRev".into(), json!(expected));
    details.insert("currentRev".into(), json!(article.rev));
    details.insert("updatedAt".into(), json!(article.updated_at));
    details.insert("projected".into(), json!(payload.projected));

    if let Some(note) = &payload.note {
        details.insert("note".into(), json!(note));
    }

    details.insert("article".into(), payload.value.clone());

    let note_tail = payload
        .note
        .as_ref()
        .map(|note| format!(" ({note})"))
        .unwrap_or_default();

    KnowledgeRejection::new(
        "EKNOWLEDGE_REV",
        format!(
            "{label} refused article \"{}\" at revision {expected}: the store holds revision {}, last modified at {}. Retry with \"expects\" [{{ id: \"{}\", rev: {} }}] after re-reading the paragraphs you want to change. current: {}{note_tail}",
            article.id, article.rev, article.updated_at, article.id, article.rev, payload.text,
        ),
        Some(Value::Object(details)),
    )
}

// ---------------------------------------------------------------------------
// The engine (knowledge.ts:1410-2607 — the factory and its verb handlers)
// ---------------------------------------------------------------------------

/// One committed change the durable half owes (knowledge.ts:1508-1530's notification, reduced to
/// what the file layer needs: the watermark and the affected/removed article ids).
#[derive(Clone, Debug, PartialEq)]
pub struct KnowledgePending {
    pub store_rev: u64,
    pub changed: Vec<String>,
    pub removed: Vec<String>,
}

/// One atomic view of the deployment base after a call, snapshot, flush or dispose barrier. The
/// mutex makes this status describe the SAME state as the accompanying result, even when other
/// clients are active in the process.
#[derive(Clone, Debug, PartialEq)]
pub struct KnowledgeStatus {
    pub store_rev: u64,
    pub persistent: bool,
    pub pending: bool,
    pub diagnostics: Vec<String>,
}

impl KnowledgeStatus {
    fn from_state(state: &BaseState) -> Self {
        Self {
            store_rev: state.engine.store_rev(),
            persistent: state.persistent,
            pending: state.pending_failure.is_some(),
            diagnostics: state.diagnostics.clone(),
        }
    }
}

/// A six-verb result plus its atomically captured durability status.
#[derive(Clone, Debug, PartialEq)]
pub struct KnowledgeCallOutcome {
    pub result: Value,
    pub status: KnowledgeStatus,
}

/// A complete native snapshot plus its atomically captured durability status. The snapshot keeps
/// the engine's domain DTO (`storeRev`, `createdAt`, `articleId`) verbatim for mirror/reopen use.
#[derive(Clone, Debug, PartialEq)]
pub struct KnowledgeSnapshotOutcome {
    pub snapshot: Value,
    pub status: KnowledgeStatus,
}

/// The engine: PURELY IN-MEMORY and synchronous, exactly like TS — it never touches the
/// filesystem and never learns where its bytes are kept. Persistence is the SUBSCRIBER
/// ([`KnowledgeBase`] below), for the reason `records` gives: the engine stays the single source
/// of truth, and a dead transport fails an observer, never a write.
pub struct KnowledgeEngine {
    /// Insertion order IS creation order (knowledge.ts:1411-1414) — a Vec, not a Map: the store
    /// is bounded at 100 articles, and a linear scan beats a second index that can drift.
    articles: Vec<KnowledgeArticle>,
    /// The store watermark: +1 per COMMITTED operation (knowledge.ts:1422-1433).
    store_rev: u64,
    /// The injected clock (the TS `options.now` seam). System milliseconds by default.
    clock: Arc<dyn Fn() -> i64 + Send + Sync>,
    /// The pending commit the last committed mutation left for the file layer.
    pending: Option<KnowledgePending>,
}

impl Default for KnowledgeEngine {
    fn default() -> Self {
        Self::new()
    }
}

impl KnowledgeEngine {
    /// A fresh engine: uuid v4 ids, the system clock, watermark 0 (the TS defaults).
    #[must_use]
    pub fn new() -> Self {
        Self {
            articles: Vec::new(),
            store_rev: 0,
            clock: Arc::new(|| crate::store::now_ms() as i64),
            pending: None,
        }
    }

    /// The TS `options.now` seam: a caller-pinned clock (every stamp a call reads comes from it),
    /// which is what makes ranking and `updatedAt` pins deterministic in a test.
    pub fn with_clock(&mut self, clock: impl Fn() -> i64 + Send + Sync + 'static) {
        self.clock = Arc::new(clock);
    }

    /// The watermark (knowledge.ts:1422-1433): the store-level counter `index.json` carries.
    #[must_use]
    pub fn store_rev(&self) -> u64 {
        self.store_rev
    }

    /// One article by id (the file layer's write leg reads it).
    #[must_use]
    pub fn article(&self, id: &str) -> Option<&KnowledgeArticle> {
        self.articles.iter().find(|article| article.id == id)
    }

    /// Every article, in creation order.
    #[must_use]
    pub fn articles(&self) -> &[KnowledgeArticle] {
        &self.articles
    }

    /// The pending commit the last committed mutation left, taken (the file layer's feed).
    pub fn take_pending(&mut self) -> Option<KnowledgePending> {
        self.pending.take()
    }

    /// The whole store as rows, in the order `list` answers with (newest change first) —
    /// knowledge.ts:2546-2550: the host's "what is in here" call, a projection, never the bodies.
    #[must_use]
    pub fn summaries(&self) -> Vec<Value> {
        let mut ranked: Vec<(u64, &KnowledgeArticle)> = Vec::new();

        for article in &self.articles {
            ranked.push((0, article));
        }

        // score desc -> updatedAt desc -> id asc (the ONE comparator, knowledge.ts:1686-1693).
        ranked.sort_by(|left, right| {
            right
                .0
                .cmp(&left.0)
                .then_with(|| right.1.updated_at.cmp(&left.1.updated_at))
                .then_with(|| left.1.id.cmp(&right.1.id))
        });

        ranked
            .into_iter()
            .map(|(_, article)| summary_json(article))
            .collect()
    }

    /// The snapshot (knowledge.ts:2569-2572): EVERY paragraph body, detached, insertion order.
    #[must_use]
    pub fn snapshot(&self) -> Value {
        json!({
            "storeRev": self.store_rev,
            "articles": self.articles.iter().map(article_json).collect::<Vec<_>>(),
        })
    }

    /// `restore` (knowledge.ts:2576-2593): validate into copies FIRST, then swap — a rejected
    /// restore leaves the live store exactly as it was. The watermark comes from the restored
    /// state (files were written under it), so a restarted engine never reads "behind".
    pub fn restore(&mut self, state: &Value) -> Result<(), KnowledgeRejection> {
        let (store_rev, articles) = read_store_state(state)?;

        self.articles = articles;
        self.store_rev = store_rev;
        self.pending = None;

        Ok(())
    }

    /// `reset` (knowledge.ts:2598-2605): a clean start, watermark 0.
    pub fn reset(&mut self) {
        self.articles.clear();
        self.store_rev = 0;
        self.pending = None;
    }

    /// `stamp` (knowledge.ts:1437-1447): the call's ISO-8601 timestamp off the injected clock.
    fn stamp(&self) -> String {
        crate::tools::text::iso_from_millis((self.clock)())
    }

    /// `mintId` (knowledge.ts:1449-1460): uuid v4, canonicalized. The TS seam validates an
    /// injected source's shape; this port's source IS `uuid` v4, so the check is structural.
    fn mint_id(&self, label: &str) -> Result<String, KnowledgeRejection> {
        let id = uuid::Uuid::new_v4().to_string();

        if !is_uuid(&id) {
            return Err(rejection(
                "EKNOWLEDGE_ID",
                format!(
                    "{label} the knowledge id source returned \"{id}\", which is not a uuid; pass an \"ids\" that returns uuid strings, or omit it and use crypto.randomUUID()."
                ),
            ));
        }

        Ok(id)
    }

    /// `takeParagraphId` (knowledge.ts:1472-1500): the claim on one paragraph id, shared by
    /// `create` and `modify ... addContent`. A PINNED id and a MINTED id that collide get
    /// different sentences on purpose — the first is the caller's typo, the second a broken seam.
    fn take_paragraph_id(
        &self,
        label: &str,
        field: &str,
        index: usize,
        pinned: Option<&str>,
        taken: &HashSet<String>,
        fresh: &mut HashSet<String>,
    ) -> Result<String, KnowledgeRejection> {
        let id = match pinned {
            Some(pinned) => pinned.to_owned(),
            None => self.mint_id(label)?,
        };

        let owner = if pinned.is_some() {
            "pinned"
        } else {
            "assigned"
        };
        let article_taken = self.article(&id).is_some();
        // Both sentences name the ITEM (knowledge.ts:1482-1487). Article ids participate in the
        // same absolute namespace, so a paragraph may not reuse one either.
        let holder = if taken.contains(&id) || article_taken {
            format!(
                "{label} {field} item {index} {owner} paragraph id \"{id}\", which the store already uses."
            )
        } else {
            format!(
                "{label} {field} item {index} {owner} paragraph id \"{id}\" more than once in this call; one id per paragraph."
            )
        };

        let fix = if pinned.is_some() {
            "Drop \"id\" and let the engine assign one, or choose a uuid of your own that nothing uses."
        } else {
            "Pass an \"ids\" that returns fresh uuids, or omit it and use crypto.randomUUID()."
        };

        if taken.contains(&id) || fresh.contains(&id) || article_taken {
            return Err(KnowledgeRejection::new(
                "EKNOWLEDGE_ID",
                format!("{holder} {fix}"),
                Some(json!({ "id": id, "index": index })),
            ));
        }

        fresh.insert(id.clone());

        Ok(id)
    }

    /// `usedParagraphIds` (knowledge.ts:1552-1560): every paragraph id currently in the store.
    /// Linear on purpose — the whole store is bounded at 100 × 64 rows.
    fn used_paragraph_ids(&self) -> HashSet<String> {
        let mut taken = HashSet::new();

        for article in &self.articles {
            for paragraph in &article.content {
                taken.insert(paragraph.id.clone());
            }
        }

        taken
    }

    /// `refResolves` (knowledge.ts:1539-1546): a reference as the STORE sees it.
    fn ref_resolves(&self, reference: &KnowledgeReference) -> bool {
        let Some(target) = self.article(&reference.article_id) else {
            return false;
        };

        match &reference.paragraph_id {
            None => true,
            Some(paragraph_id) => target
                .content
                .iter()
                .any(|paragraph| &paragraph.id == paragraph_id),
        }
    }

    /// `validateRefs` (knowledge.ts:1574-1605): validate the references THIS call wrote, against
    /// the store as the call will leave it. `draft` is NOT yet in the store, so a reference to
    /// the draft's own id resolves against `draft.content` — the recipe shape. Stored refs are
    /// NOT in `by_paragraph` and are not checked.
    fn validate_refs(
        &self,
        label: &str,
        draft: &KnowledgeArticle,
        by_paragraph: &[(String, Vec<KnowledgeReference>)],
    ) -> Result<(), KnowledgeRejection> {
        for (paragraph_id, refs) in by_paragraph {
            for reference in refs {
                let in_draft = reference.article_id == draft.id;
                let target = if in_draft {
                    Some(draft)
                } else {
                    self.article(&reference.article_id)
                };

                let Some(target) = target else {
                    return Err(KnowledgeRejection::new(
                        "EKNOWLEDGE_REF",
                        format!(
                            "{label} set a reference on paragraph \"{paragraph_id}\" to article \"{}\", which this store does not hold. Reference an article that exists — \"search\" for it first — or remove the reference.",
                            reference.article_id
                        ),
                        Some(
                            json!({ "paragraphId": paragraph_id, "articleId": reference.article_id }),
                        ),
                    ));
                };

                let Some(paragraph_id_target) = &reference.paragraph_id else {
                    continue;
                };

                if !target
                    .content
                    .iter()
                    .any(|paragraph| &paragraph.id == paragraph_id_target)
                {
                    return Err(KnowledgeRejection::new(
                        "EKNOWLEDGE_REF",
                        format!(
                            "{label} set a reference on paragraph \"{paragraph_id}\" to paragraph \"{paragraph_id_target}\" of article \"{}\", which that article does not hold. Reference a paragraph that exists (read the article for its ids), or drop \"paragraphId\" to link the whole article.",
                            reference.article_id
                        ),
                        Some(json!({
                            "paragraphId": paragraph_id,
                            "articleId": reference.article_id,
                            "paragraphTarget": paragraph_id_target,
                        })),
                    ));
                }
            }
        }

        Ok(())
    }

    /// `danglingOf` (knowledge.ts:1609-1619): the ids named by the refs of `rows` that no longer
    /// resolve — deduped and sorted so the list is stable across calls.
    fn dangling_of(&self, rows: &[KnowledgeParagraph]) -> Vec<String> {
        let mut missing: HashSet<String> = HashSet::new();

        for paragraph in rows {
            for reference in paragraph.refs.iter().flatten() {
                if !self.ref_resolves(reference) {
                    missing.insert(missing_id_of(reference).to_owned());
                }
            }
        }

        let mut ids: Vec<String> = missing.into_iter().collect();
        ids.sort();
        ids
    }

    /// `danglingAcrossStore` (knowledge.ts:1623-1629): every dangling target in the WHOLE store —
    /// what `remove` reports, because removing one article can dangle references elsewhere.
    fn dangling_across_store(&self) -> Vec<String> {
        let rows: Vec<KnowledgeParagraph> = self
            .articles
            .iter()
            .flat_map(|article| article.content.iter().cloned())
            .collect();

        self.dangling_of(&rows)
    }
}

// ---------------------------------------------------------------------------
// Ranking (knowledge.ts:1631-1746 — the matching rule stated once)
// ---------------------------------------------------------------------------

/// `titleScore` (knowledge.ts:1651-1658): exact 3, prefix 2, substring 1, miss 0.
fn title_score(title: &str, needle: &str) -> u64 {
    let text = title.to_lowercase();

    if text == needle {
        return 3;
    }

    if text.starts_with(needle) {
        return 2;
    }

    u64::from(text.contains(needle))
}

/// `countOccurrences` (knowledge.ts:1660-1672): non-overlapping substring count.
fn count_occurrences(haystack: &str, needle: &str) -> usize {
    if needle.is_empty() {
        return 0;
    }

    haystack.match_indices(needle).count()
}

/// `textScore` (knowledge.ts:1674-1680): the total hit count over the article's paragraph texts.
fn text_score(article: &KnowledgeArticle, needle: &str) -> usize {
    article
        .content
        .iter()
        .map(|paragraph| count_occurrences(&paragraph.text.to_lowercase(), needle))
        .sum()
}

/// `compareRanked` (knowledge.ts:1686-1693): score desc -> updatedAt desc -> id asc. ONE
/// comparator for both lanes, so a title page and a text page cannot rank a pair two ways.
fn compare_ranked(
    left: &(u64, &KnowledgeArticle),
    right: &(u64, &KnowledgeArticle),
) -> std::cmp::Ordering {
    right
        .0
        .cmp(&left.0)
        .then_with(|| right.1.updated_at.cmp(&left.1.updated_at))
        .then_with(|| left.1.id.cmp(&right.1.id))
}

/// `matchArticles` (knowledge.ts:1697-1733): the tag filter FIRST, then the title lane (any title
/// hit short-circuits the text scan), then the text lane. `matchedIn` says which lane answered.
fn match_articles(
    articles: &[KnowledgeArticle],
    term: Option<&str>,
    tags: &[String],
) -> (Vec<KnowledgeArticle>, &'static str) {
    let wanted: HashSet<String> = tags.iter().map(|tag| tag.to_lowercase()).collect();

    let candidates: Vec<&KnowledgeArticle> = articles
        .iter()
        .filter(|article| {
            wanted.is_empty()
                || article
                    .tags
                    .iter()
                    .any(|tag| wanted.contains(&tag.to_lowercase()))
        })
        .collect();

    // A term-less `list` answers everything, ranked newest-first (knowledge.ts:1705-1715).
    let Some(term) = term else {
        let mut ranked: Vec<(u64, &KnowledgeArticle)> =
            candidates.iter().map(|article| (0, *article)).collect();
        ranked.sort_by(compare_ranked);

        return (
            ranked
                .into_iter()
                .map(|(_, article)| article.clone())
                .collect(),
            "title",
        );
    };

    let mut by_title: Vec<(u64, &KnowledgeArticle)> = candidates
        .iter()
        .map(|article| (title_score(&article.title, term), *article))
        .filter(|(score, _)| *score > 0)
        .collect();

    by_title.sort_by(compare_ranked);

    if !by_title.is_empty() {
        return (
            by_title
                .into_iter()
                .map(|(_, article)| article.clone())
                .collect(),
            "title",
        );
    }

    let mut by_text: Vec<(u64, &KnowledgeArticle)> = candidates
        .iter()
        .map(|article| (text_score(article, term) as u64, *article))
        .filter(|(score, _)| *score > 0)
        .collect();

    by_text.sort_by(compare_ranked);

    (
        by_text
            .into_iter()
            .map(|(_, article)| article.clone())
            .collect(),
        "text",
    )
}

// ---------------------------------------------------------------------------
// Paging + the response budget (knowledge.ts:1748-1876)
// ---------------------------------------------------------------------------

/// `buildPage` (knowledge.ts:1757-1792): the budget drops trailing ROWS, never a JSON string
/// mid-document; the FIRST row of a non-empty page always survives.
fn build_page(
    matched: &(Vec<KnowledgeArticle>, &'static str),
    offset: u64,
    limit: u64,
    search: bool,
) -> Value {
    let (list, matched_in) = matched;
    let total = list.len();
    let start = (offset as usize).min(total);
    let end = (offset + limit).min(total as u64) as usize;
    let mut rows: Vec<Value> = list[start..end].iter().map(summary_json).collect();
    let mut budget_truncated = false;

    let assemble = |rows: &[Value], budget_truncated: bool| {
        let page_end = offset + rows.len() as u64;
        let has_more = page_end < total as u64;

        let mut page = Map::new();

        page.insert("offset".into(), json!(offset));
        page.insert("limit".into(), json!(limit));
        page.insert("hasMore".into(), json!(has_more));

        if has_more {
            page.insert("nextOffset".into(), json!(page_end));
        }

        if budget_truncated {
            page.insert("budgetTruncated".into(), json!(true));
        }

        let mut result = Map::new();

        result.insert("articles".into(), json!(rows));
        result.insert("counts".into(), json!({ "total": total }));
        result.insert("page".into(), Value::Object(page));

        if search {
            result.insert("matchedIn".into(), json!(matched_in));
        }

        Value::Object(result)
    };

    let mut page = assemble(&rows, budget_truncated);

    while rows.len() > 1
        && crate::payload::model_payload_bytes(&page.to_string()) > RESPONSE_BUDGET_BYTES
    {
        rows.pop();
        budget_truncated = true;
        page = assemble(&rows, budget_truncated);
    }

    page
}

/// `buildRead` (knowledge.ts:1820-1876): the read projections, whose window keys appear exactly
/// when the response is an ordered SUBSET of the article.
fn build_read(
    engine: &KnowledgeEngine,
    article: &KnowledgeArticle,
    rows: &[KnowledgeParagraph],
    windowed_from: Option<u64>,
    outline_only: bool,
) -> Value {
    let total = article.content.len();
    let subset = windowed_from.is_some() || rows.len() != total;
    let first = windowed_from.unwrap_or_else(|| {
        if rows.is_empty() {
            0
        } else {
            article
                .content
                .iter()
                .position(|paragraph| paragraph.id == rows[0].id)
                .unwrap_or(0) as u64
        }
    });

    let mut kept: Vec<KnowledgeParagraph> = rows.to_vec();
    let mut budget_truncated = false;

    let assemble = |kept: &[KnowledgeParagraph], budget_truncated: bool| {
        let mut result = match meta_json(article) {
            Value::Object(map) => map,
            other => other.as_object().expect("an object").clone(),
        };

        result.insert("paragraphCount".into(), json!(total));

        // `outline` and `paragraphs` are ALTERNATIVE keys, never both (knowledge.ts:1842-1846).
        if outline_only {
            result.insert(
                "outline".into(),
                json!(kept.iter().map(outline_json).collect::<Vec<_>>()),
            );
        } else {
            result.insert(
                "paragraphs".into(),
                json!(kept.iter().map(paragraph_json).collect::<Vec<_>>()),
            );
        }

        if subset || budget_truncated {
            result.insert("from".into(), json!(first));
            result.insert("limit".into(), json!(kept.len()));
            result.insert("totalParagraphs".into(), json!(total));
            result.insert("truncated".into(), json!(kept.len() < total));
        }

        if budget_truncated {
            result.insert("budgetTruncated".into(), json!(true));
        }

        Value::Object(result)
    };

    let mut read = assemble(&kept, budget_truncated);

    // A single-row response can in the extreme still exceed the budget; it is returned anyway
    // (knowledge.ts:1865-1868).
    while kept.len() > 1
        && crate::payload::model_payload_bytes(&read.to_string()) > RESPONSE_BUDGET_BYTES
    {
        kept.pop();
        budget_truncated = true;
        read = assemble(&kept, budget_truncated);
    }

    // The dangling survey rides the RESPONSE's rows (knowledge.ts:1857-1858) — computed off the
    // kept paragraphs themselves, so a cut never hides a dangling target.
    let dangling = engine.dangling_of(&kept);

    if !dangling.is_empty()
        && let Some(map) = read.as_object_mut()
    {
        map.insert("danglingRefs".into(), json!(dangling));
    }

    read
}

// ---------------------------------------------------------------------------
// The verb handlers (knowledge.ts:1878-2469)
// ---------------------------------------------------------------------------

impl KnowledgeEngine {
    /// `execute` (knowledge.ts:2477-2516): the operation is validated at the door — an unknown
    /// `verb` and an unknown field refuse with the accepted list quoted.
    pub fn execute(&mut self, operation: &Value) -> Result<Value, KnowledgeRejection> {
        self.execute_inner(operation, None, None)
    }

    /// Executes with trusted host attribution. Only `create` consumes the owner; `modify` clones the
    /// stored article and therefore preserves its creation-time owner even when another story writes it.
    /// This legacy run-options path deliberately retains its cross-owner modification behaviour.
    pub fn execute_with_owner(
        &mut self,
        operation: &Value,
        knowledge_owner: Option<&str>,
    ) -> Result<Value, KnowledgeRejection> {
        self.execute_inner(operation, knowledge_owner, None)
    }

    /// Executes one direct-control call inside the caller's ownership scope. Owned rows from another
    /// owner are invisible to list/search and refuse read/modify/remove; unowned deployment rows stay
    /// readable and removable without being reassigned to this caller.
    pub fn execute_scoped(
        &mut self,
        operation: &Value,
        knowledge_owner: Option<&str>,
    ) -> Result<Value, KnowledgeRejection> {
        let owner = knowledge_owner
            .map(str::trim)
            .filter(|owner| !owner.is_empty());

        self.execute_inner(operation, owner, owner)
    }

    /// The shared verb dispatcher. `scope` is present ONLY for the direct REST control API; the
    /// existing native tool/run-options path passes `None` and keeps its deployment-wide semantics.
    fn execute_inner(
        &mut self,
        operation: &Value,
        knowledge_owner: Option<&str>,
        scope: Option<&str>,
    ) -> Result<Value, KnowledgeRejection> {
        let record = read_record(operation, "knowledge")?;
        // Blank host tokens mean unowned; valid tokens are normalized once before any create write.
        let owner = knowledge_owner
            .map(str::trim)
            .filter(|owner| !owner.is_empty());

        let verb = match record.get("verb").and_then(Value::as_str) {
            Some(verb) if VERBS.contains(&verb) => verb,
            other => {
                let list = VERBS
                    .iter()
                    .map(|verb| format!("\"{verb}\""))
                    .collect::<Vec<_>>()
                    .join(", ");

                return Err(input_rejection(format!(
                    "knowledge operations have a \"verb\" of {list}; received {}.",
                    other.map_or_else(|| "undefined".to_owned(), |verb: &str| verb.to_owned())
                )));
            }
        };

        match verb {
            "list" => self.list_articles(record, false, scope),
            "search" => self.list_articles(record, true, scope),
            "read" => self.read_article(record, scope),
            "create" => self.create_article(record, owner),
            "modify" => self.modify_article(record, scope),
            // The dispatch default (knowledge.ts:2532-2536) is unreachable: `execute` matched
            // `verb` against VERBS first.
            _ => self.remove_article(record, scope),
        }
    }

    /// `listArticles` (knowledge.ts:1964-2010): the page verbs, `search` being the ranked one.
    fn list_articles(
        &self,
        record: &Map<String, Value>,
        search: bool,
        scope: Option<&str>,
    ) -> Result<Value, KnowledgeRejection> {
        let label = if search {
            "knowledge \"search\""
        } else {
            "knowledge \"list\""
        };

        read_item_keys(
            record,
            if search {
                &OPERATION_KEYS_SEARCH
            } else {
                &OPERATION_KEYS_LIST
            },
            label,
        )?;

        let raw_term = record.get(if search { "query" } else { "search" });

        if search && raw_term.is_none() {
            return Err(input_rejection(format!(
                "{label} requires a non-empty \"query\" string; use \"list\" to page the whole store."
            )));
        }

        // The term is a case-insensitive SUBSTRING capped at one paragraph's length.
        let mut term: Option<String> = None;

        if let Some(raw_term) = raw_term {
            let Some(text) = raw_term.as_str() else {
                let field = if search { "\"query\"" } else { "\"search\"" };

                return Err(input_rejection(format!(
                    "{label} {field} must be a string."
                )));
            };

            let trimmed = text.trim();

            if trimmed.is_empty() {
                let field = if search { "\"query\"" } else { "\"search\"" };

                return Err(input_rejection(format!(
                    "{label} {field} is blank; drop it to page the whole store."
                )));
            }

            if char_len(trimmed) > MAX_TEXT {
                let field = if search { "\"query\"" } else { "\"search\"" };

                return Err(rejection(
                    "EKNOWLEDGE_LIMIT",
                    format!(
                        "{label} {field} is {} characters, over the {MAX_TEXT}-character KNOWLEDGE_MAX_TEXT bound; search for a phrase, not for a document.",
                        char_len(trimmed)
                    ),
                ));
            }

            term = Some(trimmed.to_lowercase());
        }

        let tags = read_tags(label, "tag", record.get("tag"))?;
        let offset = read_offset_argument(label, record.get("offset"))?;
        let limit = read_limit_argument(label, record.get("limit"))?;

        // `checkSearchDepth` (knowledge.ts:1739-1746): rank 1..50 is reachable; deeper is a query
        // that has not been narrowed.
        if search && offset + limit > MAX_SEARCH as u64 {
            return Err(rejection(
                "EKNOWLEDGE_LIMIT",
                format!(
                    "{label} asks for rank {}-{}, past the KNOWLEDGE_MAX_SEARCH ceiling of {MAX_SEARCH} results. Narrow the query or add a \"tag\" filter instead of paging to the end of a loose match.",
                    offset + 1,
                    offset + limit
                ),
            ));
        }

        let (mut matched, matched_in) = match_articles(&self.articles, term.as_deref(), &tags);

        // Direct-control ownership is a read filter as well as a write guard. Unowned deployment
        // articles remain visible; another owner's articles never leak into this caller's page.
        if let Some(scope) = scope {
            matched.retain(|article| {
                article
                    .harness
                    .as_deref()
                    .is_none_or(|owner| owner == scope)
            });
        }

        Ok(build_page(&(matched, matched_in), offset, limit, search))
    }

    /// Refuses a direct-control write/read aimed at another owner's article. The original owner is
    /// correlation metadata, never a field the operation may silently overwrite.
    fn check_owner_scope(
        &self,
        label: &str,
        article: &KnowledgeArticle,
        scope: Option<&str>,
    ) -> Result<(), KnowledgeRejection> {
        if let Some(scope) = scope
            && let Some(owner) = article.harness.as_deref()
            && owner != scope
        {
            return Err(KnowledgeRejection::new(
                "EKNOWLEDGE_INPUT",
                format!(
                    "{label} refused article \"{}\" owned by \"{owner}\"; the trusted caller owner is \"{scope}\". Use the article's owner or a separate story root; ownership is never reassigned.",
                    article.id
                ),
                Some(json!({
                    "id": article.id,
                    "articleOwner": owner,
                    "callerOwner": scope,
                })),
            ));
        }

        Ok(())
    }

    /// `readArticle` (knowledge.ts:1878-1958): the selection-or-window decision is made here,
    /// once, and the projection layer reads it.
    fn read_article(
        &self,
        record: &Map<String, Value>,
        scope: Option<&str>,
    ) -> Result<Value, KnowledgeRejection> {
        let label = "knowledge \"read\"";

        read_item_keys(record, &OPERATION_KEYS_READ, label)?;

        let id = read_id_argument(
            label,
            "\"id\"",
            record.get("id"),
            "run a \"search\" or \"list\" — ids are uuids the engine assigned.",
        )?;

        let Some(article) = self.article(&id) else {
            return Err(KnowledgeRejection::new(
                "EKNOWLEDGE_NOT_FOUND",
                format!(
                    "{label} found no article \"{id}\". Run a \"search\" or \"list\" to find the article you mean; ids are uuids the engine assigned and cannot be guessed."
                ),
                Some(json!({ "id": id })),
            ));
        };
        self.check_owner_scope(label, article, scope)?;

        let selected = read_id_array(label, "paragraphs", record.get("paragraphs"))?;
        let outline = read_boolean_argument(label, "outline", record.get("outline"))?;
        let has_from = record.contains_key("from");
        let has_limit = record.contains_key("limit");
        let from = read_from_argument(label, record.get("from"))?;
        let limit = read_window_limit_argument(label, record.get("limit"))?;

        // A selection is already a window (knowledge.ts:1907-1914).
        if selected.is_some() && (has_from || has_limit) {
            return Err(input_rejection(format!(
                "{label} takes \"paragraphs\" or \"from\"/\"limit\", not both: a paragraph selection is already a window. Drop one of them."
            )));
        }

        let rows: Vec<KnowledgeParagraph>;
        let windowed_from: Option<u64>;

        if let Some(selected) = &selected {
            // Returned in the ARTICLE's order, not the request's (knowledge.ts:1923-1925).
            let mut positions: Vec<usize> = Vec::with_capacity(selected.len());

            for paragraph_id in selected {
                match article.content.iter().position(|p| &p.id == paragraph_id) {
                    Some(at) => positions.push(at),
                    None => {
                        return Err(KnowledgeRejection::new(
                            "EKNOWLEDGE_NOT_FOUND",
                            format!(
                                "{label} asked for paragraph \"{paragraph_id}\", which article \"{}\" (\"{}\") does not hold. Read the article with \"outline\": true for its paragraph ids.",
                                article.id, article.title
                            ),
                            Some(json!({ "id": article.id, "paragraphId": paragraph_id })),
                        ));
                    }
                }
            }

            positions.sort_unstable();
            rows = positions
                .iter()
                .map(|at| article.content[*at].clone())
                .collect();
            windowed_from = Some(positions.first().copied().unwrap_or(0) as u64);
        } else if has_from || has_limit {
            let start = from as usize;
            let end = limit
                .map(|limit| (from + limit).min(article.content.len() as u64) as usize)
                .unwrap_or(article.content.len());

            rows = article
                .content
                .iter()
                .skip(start.min(article.content.len()))
                .take(end.saturating_sub(start.min(end)))
                .cloned()
                .collect();
            windowed_from = Some(from);
        } else {
            rows = article.content.clone();
            windowed_from = None;
        }

        Ok(build_read(self, article, &rows, windowed_from, outline))
    }

    /// `createArticle` (knowledge.ts:2017-2109). The trusted owner is validated before the clock
    /// or an id is minted, then stamped only on the article created by this call.
    fn create_article(
        &mut self,
        record: &Map<String, Value>,
        owner: Option<&str>,
    ) -> Result<Value, KnowledgeRejection> {
        let label = "knowledge \"create\"";

        read_item_keys(record, &OPERATION_KEYS_CREATE, label)?;

        if let Some(owner) = owner
            && char_len(owner) > MAX_TAG
        {
            return Err(input_rejection(format!(
                "{label} refused: the trusted harness owner is {} characters, over the {MAX_TAG}-character harness name limit. An article owner is written by the host (HarnessConfiguration.knowledgeOwner), never by an operation; shorten the name or leave it unset.",
                char_len(owner)
            )));
        }

        let title = read_title(label, record.get("title"))?;
        let tags = read_tags(label, "tags", record.get("tags"))?;
        let items = read_content_items(label, "content", record.get("content"))?;

        // Checked BEFORE the clock is read or an id is minted (knowledge.ts:2031-2039).
        if self.articles.len() >= MAX_ARTICLES {
            return Err(KnowledgeRejection::new(
                "EKNOWLEDGE_LIMIT",
                format!(
                    "{label} refused: the store holds {} articles, the KNOWLEDGE_MAX_ARTICLES limit of {MAX_ARTICLES}. Remove an article (\"verb\": \"remove\") or add these paragraphs to an existing one (\"verb\": \"modify\").",
                    self.articles.len()
                ),
                Some(json!({ "articles": self.articles.len(), "max": MAX_ARTICLES })),
            ));
        }

        let taken = self.used_paragraph_ids();
        // Storyline supplies stable projection ids. Validate the article id with the same UUID
        // grammar as every other id, and claim it before any paragraph is allocated.
        let article_id = match record.get("id") {
            Some(_) => read_id_argument(
                label,
                "\"id\"",
                record.get("id"),
                "pin a fresh uuid, or omit \"id\" and let the engine assign one.",
            )?,
            None => self.mint_id(label)?,
        };

        if self.article(&article_id).is_some() || taken.contains(&article_id) {
            return Err(KnowledgeRejection::new(
                "EKNOWLEDGE_ID",
                format!(
                    "{label} refused article id \"{article_id}\", which the store already uses as an article or paragraph id; choose a fresh uuid."
                ),
                Some(json!({ "id": article_id })),
            ));
        }

        let mut fresh: HashSet<String> = HashSet::new();
        let at = self.stamp();
        let mut content: Vec<KnowledgeParagraph> = Vec::with_capacity(items.len());
        let mut by_paragraph: Vec<(String, Vec<KnowledgeReference>)> = Vec::new();

        for (index, item) in items.iter().enumerate() {
            if content.len() >= MAX_PARAGRAPHS {
                return Err(KnowledgeRejection::new(
                    "EKNOWLEDGE_LIMIT",
                    format!(
                        "{label} \"content\" would put {} paragraphs in one article, over the KNOWLEDGE_MAX_PARAGRAPHS limit of {MAX_PARAGRAPHS}; continue in a second article.",
                        content.len() + 1
                    ),
                    Some(json!({ "max": MAX_PARAGRAPHS })),
                ));
            }

            let id = self.take_paragraph_id(
                label,
                "\"content\"",
                index,
                item.id.as_deref(),
                &taken,
                &mut fresh,
            )?;

            content.push(KnowledgeParagraph {
                id,
                text: item.text.clone(),
                rev: 1,
                created_at: at.clone(),
                updated_at: at.clone(),
                tags: (!item.tags.is_empty()).then(|| item.tags.clone()),
                refs: (!item.refs.is_empty()).then(|| item.refs.clone()),
            });

            if !item.refs.is_empty() {
                by_paragraph.push((
                    content.last().expect("just pushed").id.clone(),
                    item.refs.clone(),
                ));
            }
        }

        // Article and paragraph ids share one absolute namespace (the strict snapshot reader's
        // rule), so a stable article id may not collide with a paragraph pinned in this call.
        if fresh.contains(&article_id) {
            return Err(KnowledgeRejection::new(
                "EKNOWLEDGE_ID",
                format!(
                    "{label} refused article id \"{article_id}\", which this call also uses as a paragraph id; article and paragraph ids must be unique across the whole store."
                ),
                Some(json!({ "id": article_id })),
            ));
        }

        let article = KnowledgeArticle {
            id: article_id,
            title,
            created_at: at.clone(),
            updated_at: at,
            tags,
            content,
            rev: 1,
            harness: owner.map(str::to_owned),
        };

        // Validate before the store changes; refs may point inside this very article.
        self.validate_refs(label, &article, &by_paragraph)?;

        let created_ids: Vec<String> = article.content.iter().map(|p| p.id.clone()).collect();
        let result_article = article_json(&article);

        self.articles.push(article);
        self.store_rev += 1;
        self.pending = Some(KnowledgePending {
            store_rev: self.store_rev,
            changed: vec![result_article["id"].as_str().expect("an id").to_owned()],
            removed: Vec::new(),
        });

        Ok(json!({
            "article": result_article,
            "createdIds": created_ids,
        }))
    }

    /// `checkExpects` (knowledge.ts:2113-2129): tokens must name THIS article; any mismatch
    /// refuses the whole call with the current article attached.
    fn check_expects(
        &self,
        label: &str,
        article: &KnowledgeArticle,
        expects: &[(String, u64)],
    ) -> Result<(), KnowledgeRejection> {
        for (expect_id, expect_rev) in expects {
            if expect_id != &article.id {
                return Err(input_rejection(format!(
                    "{label} writes article \"{}\", so \"expects\" may only name that id; it named \"{expect_id}\". One article per call — send a second call for the other.",
                    article.id
                )));
            }

            if *expect_rev != article.rev {
                return Err(stale_article_error(label, article, *expect_rev));
            }
        }

        Ok(())
    }

    /// `modifyArticle` (knowledge.ts:2131-2433): the fixed apply order —
    /// title -> addTags/removeTags -> setParagraphs -> addContent -> moveParagraphs ->
    /// removeParagraphs -> ref revalidation — on a CLONE, swapped in only after every step.
    fn modify_article(
        &mut self,
        record: &Map<String, Value>,
        scope: Option<&str>,
    ) -> Result<Value, KnowledgeRejection> {
        let label = "knowledge \"modify\"";

        read_item_keys(record, &OPERATION_KEYS_MODIFY, label)?;

        let id = read_id_argument(
            label,
            "\"id\"",
            record.get("id"),
            "run a \"search\" or \"list\" — ids are uuids the engine assigned.",
        )?;

        let Some(live) = self.article(&id) else {
            return Err(KnowledgeRejection::new(
                "EKNOWLEDGE_NOT_FOUND",
                format!(
                    "{label} found no article \"{id}\". Run a \"search\" or \"list\" to find the article you mean; ids are uuids the engine assigned and cannot be guessed."
                ),
                Some(json!({ "id": id })),
            ));
        };

        self.check_owner_scope(label, live, scope)?;

        // The CAS guard runs BEFORE any parsing of the edit itself (knowledge.ts:2152-2155).
        let expects = read_expects(label, record.get("expects"))?;
        self.check_expects(label, live, &expects)?;

        let title = record
            .get("title")
            .map(|value| read_title(label, Some(value)))
            .transpose()?;
        let add_tags = read_tags(label, "addTags", record.get("addTags"))?;
        let remove_tags = read_tags(label, "removeTags", record.get("removeTags"))?;
        let sets = read_set_items(label, record.get("setParagraphs"))?;
        let adds = read_content_items(label, "addContent", record.get("addContent"))?;
        let moves = read_move_items(label, record.get("moveParagraphs"))?;
        let removals = read_id_array(label, "removeParagraphs", record.get("removeParagraphs"))?
            .unwrap_or_default();

        let mut draft = live.clone();
        let at = self.stamp();

        let mut fields: Vec<String> = Vec::new();
        let mut created: Vec<String> = Vec::new();
        let mut changed: Vec<String> = Vec::new();
        let mut noop: Vec<String> = Vec::new();
        let mut moved: Vec<String> = Vec::new();
        let mut removed: Vec<String> = Vec::new();

        // One paragraph, one kind of change per call (knowledge.ts:2178-2203).
        let mut claims: Vec<(String, &'static str)> = Vec::new();

        let mut claim = |paragraph_id: &str, step: &'static str, inherits: &[&str]| {
            if let Some((_, prior)) = claims.iter().find(|(existing, _)| existing == paragraph_id)
                && !inherits.contains(prior)
            {
                return Err(rejection(
                    "EKNOWLEDGE_ID",
                    format!(
                        "{label} changes paragraph \"{paragraph_id}\" in both \"{prior}\" and \"{step}\"; one paragraph takes one kind of change per call. Split the call or drop one of them."
                    ),
                ));
            }

            claims.retain(|(existing, _)| existing != paragraph_id);
            claims.push((paragraph_id.to_owned(), step));

            Ok(())
        };

        // 1. title — a change only when the trimmed text differs.
        if let Some(title) = &title
            && title != &draft.title
        {
            draft.title = title.clone();
            fields.push("title".to_owned());
        }

        // 2. tags — add, then remove (a tag named by both nets out removed).
        if !add_tags.is_empty() || !remove_tags.is_empty() {
            let merged = merge_tags(&draft.tags, &add_tags, &remove_tags);

            if !same_tag_list(&merged, &draft.tags) {
                draft.tags = merged;
                fields.push("tags".to_owned());
            }
        }

        // 3. setParagraphs — rewrite an EXISTING paragraph's content, never its order.
        let mut touched: Vec<(String, Vec<KnowledgeReference>)> = Vec::new();

        for item in &sets {
            claim(&item.id, "setParagraphs", &[])?;

            let Some(paragraph) = draft.content.iter_mut().find(|p| p.id == item.id) else {
                return Err(KnowledgeRejection::new(
                    "EKNOWLEDGE_NOT_FOUND",
                    format!(
                        "{label} \"setParagraphs\" named paragraph \"{}\", which article \"{}\" (\"{}\") does not hold. Use \"addContent\" to append a paragraph, or read the article with \"outline\": true for its ids.",
                        item.id, draft.id, draft.title
                    ),
                    Some(json!({ "id": draft.id, "paragraphId": item.id })),
                ));
            };

            let mut dirty = false;

            if item.has_text && item.text.as_deref() != Some(paragraph.text.as_str()) {
                if let Some(text) = &item.text {
                    paragraph.text = text.clone();
                }

                dirty = true;
            }

            if item.has_tags {
                let tags = item.tags.clone().unwrap_or_default();

                if !same_tags(paragraph.tags.as_ref(), Some(&tags)) {
                    // An empty tag list CLEARS the key rather than storing `[]`.
                    paragraph.tags = (!tags.is_empty()).then(|| tags.clone());
                    dirty = true;
                }
            }

            if item.has_refs {
                let refs = item.refs.clone().unwrap_or_default();

                if !same_refs(paragraph.refs.as_ref(), Some(&refs)) {
                    paragraph.refs = (!refs.is_empty()).then(|| refs.clone());
                    dirty = true;
                }

                // Whatever the call set is validated, even when it matched what was stored.
                touched.retain(|(existing, _)| existing != &item.id);
                touched.push((item.id.clone(), refs));
            }

            if dirty {
                paragraph.rev += 1;
                paragraph.updated_at = at.clone();
                changed.push(paragraph.id.clone());
            } else {
                noop.push(paragraph.id.clone());
            }
        }

        // 4. addContent — append after what exists (a move in step 5 can reposition it).
        let taken = self.used_paragraph_ids();
        let mut fresh: HashSet<String> = HashSet::new();

        // The bound is the article's size AFTER the call, counted up front (knowledge.ts:2284-2289).
        let projected = draft.content.len() + adds.len().saturating_sub(removals.len());

        if projected > MAX_PARAGRAPHS {
            return Err(KnowledgeRejection::new(
                "EKNOWLEDGE_LIMIT",
                format!(
                    "{label} \"addContent\" would leave {projected} paragraphs in article \"{}\", over the KNOWLEDGE_MAX_PARAGRAPHS limit of {MAX_PARAGRAPHS}. Remove paragraphs in the same call or start another article.",
                    draft.id
                ),
                Some(json!({ "id": draft.id, "max": MAX_PARAGRAPHS, "projected": projected })),
            ));
        }

        for (index, item) in adds.iter().enumerate() {
            let paragraph_id = self.take_paragraph_id(
                label,
                "\"addContent\"",
                index,
                item.id.as_deref(),
                &taken,
                &mut fresh,
            )?;

            // APPEND-then-POSITION is one intent (knowledge.ts:2305-2307).
            claim(&paragraph_id, "addContent", &[])?;

            draft.content.push(KnowledgeParagraph {
                id: paragraph_id.clone(),
                text: item.text.clone(),
                rev: 1,
                created_at: at.clone(),
                updated_at: at.clone(),
                tags: (!item.tags.is_empty()).then(|| item.tags.clone()),
                refs: (!item.refs.is_empty()).then(|| item.refs.clone()),
            });

            created.push(paragraph_id.clone());

            if !item.refs.is_empty() {
                touched.push((paragraph_id, item.refs.clone()));
            }
        }

        // 5. moveParagraphs — reorder, entry by entry. No paragraph `rev` moves.
        for move_item in &moves {
            claim(&move_item.id, "moveParagraphs", &["addContent"])?;

            let Some(from) = draft.content.iter().position(|p| p.id == move_item.id) else {
                return Err(KnowledgeRejection::new(
                    "EKNOWLEDGE_NOT_FOUND",
                    format!(
                        "{label} \"moveParagraphs\" named paragraph \"{}\", which article \"{}\" (\"{}\") does not hold. Read the article with \"outline\": true for its paragraph ids.",
                        move_item.id, draft.id, draft.title
                    ),
                    Some(json!({ "id": draft.id, "paragraphId": move_item.id })),
                ));
            };

            let mut to;

            if let Some(before) = &move_item.before {
                match draft.content.iter().position(|p| p.id == *before) {
                    Some(anchor) => to = anchor,
                    None => {
                        return Err(KnowledgeRejection::new(
                            "EKNOWLEDGE_NOT_FOUND",
                            format!(
                                "{label} \"moveParagraphs\" named \"before\" paragraph \"{before}\", which article \"{}\" (\"{}\") does not hold. Read the article with \"outline\": true for its paragraph ids.",
                                draft.id, draft.title
                            ),
                            Some(json!({ "id": draft.id, "paragraphId": before })),
                        ));
                    }
                }
            } else {
                to = draft.content.len();
            }

            let row = draft.content.remove(from);

            // Taking the row out shifted every index after it left by one (knowledge.ts:2362-2364).
            if from < to {
                to -= 1;
            }

            draft.content.insert(to.min(draft.content.len()), row);

            if from != to {
                moved.push(move_item.id.clone());
            }
        }

        // 6. removeParagraphs — an unknown id is a refusal, not a silent skip.
        for paragraph_id in &removals {
            claim(paragraph_id, "removeParagraphs", &[])?;

            match draft.content.iter().position(|p| p.id == *paragraph_id) {
                Some(index) => {
                    draft.content.remove(index);
                    touched.retain(|(existing, _)| existing != paragraph_id);
                    removed.push(paragraph_id.clone());
                }
                None => {
                    return Err(KnowledgeRejection::new(
                        "EKNOWLEDGE_NOT_FOUND",
                        format!(
                            "{label} \"removeParagraphs\" named paragraph \"{paragraph_id}\", which article \"{}\" (\"{}\") does not hold. Read the article with \"outline\": true for its paragraph ids.",
                            draft.id, draft.title
                        ),
                        Some(json!({ "id": draft.id, "paragraphId": paragraph_id })),
                    ));
                }
            }
        }

        // 7. ref revalidation — last, so a link may target a paragraph this call appended and a
        //    link to a paragraph this call removed is refused.
        self.validate_refs(label, &draft, &touched)?;

        let dirty = !fields.is_empty()
            || !changed.is_empty()
            || !created.is_empty()
            || !moved.is_empty()
            || !removed.is_empty();

        // A call that wrote nothing commits nothing (knowledge.ts:2400-2412).
        if !dirty {
            let dangling = self.dangling_of(&draft.content);

            let mut result = Map::new();

            result.insert("article".into(), article_json(live));
            result.insert("noop".into(), json!(true));

            if !noop.is_empty() {
                result.insert("noopIds".into(), json!(noop));
            }

            if !dangling.is_empty() {
                result.insert("danglingRefs".into(), json!(dangling));
            }

            return Ok(Value::Object(result));
        }

        draft.rev += 1;
        draft.updated_at = at;

        let result_article = article_json(&draft);
        let result_id = result_article["id"].as_str().expect("an id").to_owned();

        // Swap the clone in.
        match self
            .articles
            .iter_mut()
            .position(|article| article.id == draft.id)
        {
            Some(at) => self.articles[at] = draft.clone(),
            None => self.articles.push(draft.clone()),
        }

        self.store_rev += 1;
        self.pending = Some(KnowledgePending {
            store_rev: self.store_rev,
            changed: vec![result_id],
            removed: Vec::new(),
        });

        let dangling = self.dangling_of(&draft.content);

        let mut result = Map::new();

        result.insert("article".into(), result_article);
        result.insert("noop".into(), json!(false));

        if !created.is_empty() {
            result.insert("createdIds".into(), json!(created));
        }

        if !changed.is_empty() {
            result.insert("changedIds".into(), json!(changed));
        }

        if !noop.is_empty() {
            result.insert("noopIds".into(), json!(noop));
        }

        if !moved.is_empty() {
            result.insert("movedIds".into(), json!(moved));
        }

        if !removed.is_empty() {
            result.insert("removedIds".into(), json!(removed));
        }

        if !fields.is_empty() {
            result.insert("articleFields".into(), json!(fields));
        }

        if !dangling.is_empty() {
            result.insert("danglingRefs".into(), json!(dangling));
        }

        Ok(Value::Object(result))
    }

    /// `removeArticle` (knowledge.ts:2435-2469): the article's OWN outgoing refs disappear with
    /// it; what OTHER articles wrote into it are reported and never rewritten.
    fn remove_article(
        &mut self,
        record: &Map<String, Value>,
        scope: Option<&str>,
    ) -> Result<Value, KnowledgeRejection> {
        let label = "knowledge \"remove\"";

        read_item_keys(record, &OPERATION_KEYS_REMOVE, label)?;

        let id = read_id_argument(
            label,
            "\"id\"",
            record.get("id"),
            "run a \"search\" or \"list\" — ids are uuids the engine assigned.",
        )?;

        let Some(article) = self.article(&id) else {
            return Err(KnowledgeRejection::new(
                "EKNOWLEDGE_NOT_FOUND",
                format!(
                    "{label} found no article \"{id}\". Run a \"search\" or \"list\" to find the article you mean; ids are uuids the engine assigned and cannot be guessed."
                ),
                Some(json!({ "id": id })),
            ));
        };

        self.check_owner_scope(label, article, scope)?;

        let expects = read_expects(label, record.get("expects"))?;
        self.check_expects(label, article, &expects)?;

        let removed = summary_json(article);

        self.articles.retain(|article| article.id != id);
        self.store_rev += 1;
        self.pending = Some(KnowledgePending {
            store_rev: self.store_rev,
            changed: Vec::new(),
            removed: vec![id],
        });

        let dangling = self.dangling_across_store();

        Ok(json!({
            "removed": removed,
            "danglingRefs": dangling,
        }))
    }
}

// ---------------------------------------------------------------------------
// The durable half (knowledge-file-store.ts, ported at the size this crate needs)
// ---------------------------------------------------------------------------

/// The envelope version, written by this file and gated on read (the `HARNESS_DATABASE_VERSION`
/// idiom, knowledge-file-store.ts:290-295): a mismatch is loud, never a migration guess.
pub const FILE_VERSION: u32 = 1;

/// The staging owner token (knowledge-file-store.ts:80-94): the `knowledge` prefix keeps this
/// writer's staging names disjoint from every other subsystem's, and the pid disjoint from
/// ANOTHER PROCESS writing the same directory.
fn staging_owner() -> String {
    format!("knowledge.{}", std::process::id())
}

/// The staging sequence (a PER-STORE counter, knowledge-file-store.ts:91-93): monotonic within a
/// process, which one `KnowledgeBase` per root makes sufficient.
static STAGING_SEQUENCE: AtomicU64 = AtomicU64::new(0);

/// The retry backoff — the `persistence.rs:120` table restated: a rename onto a file a scanner
/// still holds fails with a sharing violation on Windows, and POSIX renames never see it.
const WRITE_BACKOFF_MS: [u64; 4] = [0, 2, 10, 40];

/// The house atomic commit, local to this module: staging `<file>.<owner>.<seq>.tmp` in the SAME
/// directory, `create_new`, write, flush, fsync, rename over the canonical path, directory fence.
/// The canonical file is NEVER unlinked first, and a failed attempt removes its staging file
/// (`persistence.rs:2193-2284`'s pattern; that helper is private to its module).
fn write_atomic(directory: &Path, file: &Path, payload: &str) -> std::io::Result<()> {
    use std::io::Write;

    std::fs::create_dir_all(directory)?;

    let owner = staging_owner();
    let stem = file
        .file_name()
        .map(|name| name.to_string_lossy().to_string())
        .unwrap_or_else(|| file.display().to_string());

    let mut last_error = None;

    for (attempt, backoff) in WRITE_BACKOFF_MS.iter().enumerate() {
        if attempt > 0 {
            std::thread::sleep(std::time::Duration::from_millis(*backoff));
        }

        let sequence = STAGING_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let staging = directory.join(format!("{stem}.{owner}.{sequence}.tmp"));

        let attempt_result = (|| -> std::io::Result<()> {
            let mut handle = std::fs::OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&staging)?;

            let written = (|| -> std::io::Result<()> {
                handle.write_all(payload.as_bytes())?;
                // The OS buffer must be flushed into the file before fsync can make it durable.
                handle.flush()?;
                // fsync BEFORE the rename: the rename may be durable while the bytes are not
                // (`persistence.rs:2266-2268`).
                handle.sync_all()
            })();

            drop(handle);
            written?;

            std::fs::rename(&staging, file)?;

            if let Some(parent) = file.parent() {
                let _ = std::fs::File::open(parent).map(|dir| dir.sync_all());
            }

            Ok(())
        })();

        match attempt_result {
            Ok(()) => return Ok(()),
            Err(error) => {
                let _ = std::fs::remove_file(&staging);
                last_error = Some(error);
            }
        }
    }

    Err(last_error.unwrap_or_else(|| std::io::Error::other("the commit did not run")))
}

/// One article file's payload: `{ version, article }` — the ENVELOPE carries the version because
/// the article file is the record (knowledge-file-store.ts:334-340). Pretty-printed
/// (`to_string_pretty`): a bounded base optimises for a human grepping an article.
fn article_file_payload(article: &KnowledgeArticle) -> String {
    let payload = json!({ "version": FILE_VERSION, "article": article_json(article) });

    serde_json::to_string_pretty(&payload).expect("an article file serializes")
}

/// The file layer's whole state: the engine plus the directory and the carried commit.
struct BaseState {
    engine: KnowledgeEngine,
    directory: PathBuf,
    /// Durable file commits are enabled only by `KnowledgeBase::open`; memory stores keep the
    /// same in-memory engine without touching the filesystem.
    persistent: bool,
    /// Diagnostics the store emits since boot (the TS report plane, reduced to one list).
    diagnostics: Vec<String>,
    /// The commit the last FAILED pass owes (write-is-reported policy: the failing set stays
    /// dirty so the next pass retries it — knowledge-file-store.ts:126-132).
    pending_failure: Option<KnowledgePending>,
}

impl BaseState {
    /// One commit pass: article files (new and changed) FIRST, erasures SECOND, `index.json`
    /// LAST (knowledge-file-store.ts:96-104 — the torn-set order). A failure is REPORTED and the
    /// pending set carried; the engine state is never lost.
    fn commit(&mut self, pending: KnowledgePending) -> Option<String> {
        if !self.persistent {
            // The engine has already accepted the mutation. Memory mode simply drops the file
            // commit; no directory, index, article, or staging file is created.
            self.pending_failure = None;
            return None;
        }

        let directory = self.directory.clone();
        let engine = &self.engine;

        // 1. Article files (new and changed).
        for id in &pending.changed {
            let Some(article) = engine.article(id) else {
                continue;
            };

            let file = directory.join(format!("{id}.json"));

            if let Err(error) = write_atomic(&directory, &file, &article_file_payload(article)) {
                self.pending_failure = Some(pending);

                return Some(format!(
                    "{}: Could not write the knowledge article: {error}",
                    file.display()
                ));
            }
        }

        // 2. Erasures of files the store no longer holds (a missing file is quiet).
        for id in &pending.removed {
            let file = directory.join(format!("{id}.json"));

            match std::fs::remove_file(&file) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => {
                    self.pending_failure = Some(pending);

                    return Some(format!(
                        "{}: Could not erase the knowledge article: {error}",
                        file.display()
                    ));
                }
            }
        }

        // 3. `index.json` LAST — the read accelerator (knowledge-file-store.ts:342-368): one row
        //    per article { id, title, updatedAt, file }, plus the ONE non-derivable field, the
        //    store watermark.
        let rows: Vec<Value> = engine
            .articles()
            .iter()
            .map(|article| {
                json!({
                    "id": article.id,
                    "title": article.title,
                    "updatedAt": article.updated_at,
                    "file": format!("{}.json", article.id),
                })
            })
            .collect();

        let index = json!({
            "version": FILE_VERSION,
            "savedAt": engine.stamp(),
            "articles": rows,
            "storeRev": engine.store_rev(),
        });

        let index_file = directory.join("index.json");

        if let Err(error) = write_atomic(
            &directory,
            &index_file,
            &serde_json::to_string_pretty(&index).expect("an index serializes"),
        ) {
            self.pending_failure = Some(pending);

            return Some(format!(
                "{}: Could not write the knowledge index: {error}",
                index_file.display()
            ));
        }

        None
    }

    /// Commits and maintains the CURRENT diagnostic set. Repeated failed barriers deduplicate the
    /// same native error; a later successful retry removes only commit failures, never boot/load
    /// diagnostics. This is what makes flush/dispose idempotent without hiding an unresolved write.
    fn commit_with_diagnostics(&mut self, pending: KnowledgePending, retry: bool) {
        match self.commit(pending) {
            Some(failure) => {
                if !self.diagnostics.contains(&failure) {
                    self.diagnostics.push(failure);
                }
            }
            None => {
                self.pending_failure = None;
                if retry {
                    self.diagnostics.retain(|diagnostic| {
                        ![
                            "Could not write the knowledge article",
                            "Could not erase the knowledge article",
                            "Could not write the knowledge index",
                        ]
                        .iter()
                        .any(|kind| diagnostic.contains(kind))
                    });
                }
            }
        }
    }

    /// THE LOAD: article files are the record; `index.json` is the accelerator, verified against
    /// them and never trusted (knowledge-file-store.ts:52-67). A non-uuid file name is skipped and
    /// reported (a stranger's `notes.json` must not take the whole base down).
    fn load(&mut self) {
        let directory = self.directory.clone();
        let entries = match std::fs::read_dir(&directory) {
            Ok(entries) => entries,
            // A missing directory is an EMPTY store, not a failure (the load stays side-effect
            // free — knowledge-file-store.ts:28-32).
            Err(_) => return,
        };

        let mut article_files: Vec<(String, PathBuf)> = Vec::new();
        let mut index_path: Option<PathBuf> = None;

        for entry in entries.flatten() {
            let path = entry.path();

            if !path.is_file() {
                continue;
            }

            let Some(stem) = path
                .file_stem()
                .map(|stem| stem.to_string_lossy().to_string())
            else {
                continue;
            };

            let Some(extension) = path
                .extension()
                .map(|extension| extension.to_string_lossy().to_string())
            else {
                continue;
            };

            if extension != "json" {
                continue;
            }

            if stem == "index" {
                index_path = Some(path);
                continue;
            }

            if is_uuid(&stem) {
                article_files.push((stem, path));
            } else {
                // Skipped and reported (knowledge-file-store.ts:122-125).
                self.diagnostics.push(format!(
                    "{}: skipped — not a knowledge article id; the engine could never address it.",
                    path.display()
                ));
            }
        }

        article_files.sort_by(|left, right| left.0.cmp(&right.0));

        // The index's watermark (OPTIONAL: an index written without it loads, and the fallback is
        // the highest article rev — knowledge-file-store.ts:353-367).
        let mut index_store_rev: Option<u64> = None;

        if let Some(index_path) = &index_path {
            match std::fs::read_to_string(index_path) {
                Ok(text) => match serde_json::from_str::<Value>(&text) {
                    Ok(parsed) => {
                        if parsed.get("version").and_then(Value::as_u64)
                            != Some(u64::from(FILE_VERSION))
                        {
                            self.diagnostics.push(format!(
                                "{}: knowledge index version {:?} is unsupported (this build reads {}); the base stayed empty.",
                                index_path.display(),
                                parsed.get("version"),
                                FILE_VERSION
                            ));

                            return;
                        }

                        index_store_rev = parsed.get("storeRev").and_then(Value::as_u64);
                    }
                    Err(error) => {
                        self.diagnostics.push(format!(
                            "{}: knowledge index could not be parsed: {error}; the base stayed empty.",
                            index_path.display()
                        ));

                        return;
                    }
                },
                Err(error) => {
                    self.diagnostics.push(format!(
                        "{}: knowledge index could not be read: {error}; the base stayed empty.",
                        index_path.display()
                    ));

                    return;
                }
            }
        }

        // Every article file through the strict reader — UNTRUSTED input even when this process
        // wrote it (knowledge.ts:1027-1047). Refs are NOT resolved here: a dangling reference is a
        // LEGAL stored state.
        let mut articles: Vec<Value> = Vec::with_capacity(article_files.len());
        let mut highest_rev: u64 = 0;

        for (id, path) in &article_files {
            let text = match std::fs::read_to_string(path) {
                Ok(text) => text,
                Err(error) => {
                    self.diagnostics.push(format!(
                        "{}: knowledge article could not be read: {error}; the base stayed empty.",
                        path.display()
                    ));

                    return;
                }
            };

            let parsed: Value = match serde_json::from_str(&text) {
                Ok(parsed) => parsed,
                Err(error) => {
                    self.diagnostics.push(format!(
                        "{}: knowledge article could not be parsed: {error}; the base stayed empty.",
                        path.display()
                    ));

                    return;
                }
            };

            let record = match snap_record(&parsed, &path.display().to_string()) {
                Ok(record) => record,
                Err(error) => {
                    self.diagnostics.push(format!(
                        "{}: {}; the base stayed empty.",
                        path.display(),
                        error.message
                    ));

                    return;
                }
            };

            if record.get("version").and_then(Value::as_u64) != Some(u64::from(FILE_VERSION)) {
                self.diagnostics.push(format!(
                    "{}: knowledge article version {:?} is unsupported (this build reads {}); the base stayed empty.",
                    path.display(),
                    record.get("version"),
                    FILE_VERSION
                ));

                return;
            }

            let Some(article) = record.get("article") else {
                self.diagnostics.push(format!(
                    "{}: knowledge article is missing its \"article\" field; the base stayed empty.",
                    path.display()
                ));

                return;
            };

            // The file's name and content must agree on the id (knowledge-file-store.ts:118-121).
            if article.get("id").and_then(Value::as_str) != Some(id.as_str()) {
                self.diagnostics.push(format!(
                    "{}: the file names article \"{:?}\" but its content names \"{:?}\"; the base stayed empty.",
                    path.display(),
                    id,
                    article.get("id").and_then(Value::as_str)
                ));

                return;
            }

            if let Some(rev) = article.get("rev").and_then(Value::as_u64) {
                highest_rev = highest_rev.max(rev);
            }

            articles.push(article.clone());
        }

        let store_rev = index_store_rev.unwrap_or(highest_rev);
        let state = json!({ "storeRev": store_rev, "articles": articles });

        if let Err(error) = self.engine.restore(&state) {
            self.diagnostics.push(format!(
                "{}: {}; the base stayed empty.",
                directory.display(),
                error.message
            ));
        }
    }
}

/// THE DEPLOYMENT-SCOPED KNOWLEDGE BASE: the engine plus its durable half, ONE instance per
/// `Store` (mounted beside `scheduler`/`browser_hosts`, outside `StoreInner` — a session's delete
/// or reset structurally cannot reach it). Its own `Mutex`: the store lock is never taken here,
/// because a knowledge call is deployment state and must not serialize against a session pump.
pub struct KnowledgeBase {
    state: Mutex<BaseState>,
}

impl KnowledgeBase {
    /// Builds an empty engine with no durable directory or file commits. This is the memory-store
    /// counterpart to [`Self::open`]: reads and writes never touch disk.
    #[must_use]
    pub fn memory() -> Self {
        Self {
            state: Mutex::new(BaseState {
                engine: KnowledgeEngine::new(),
                directory: PathBuf::new(),
                persistent: false,
                diagnostics: Vec::new(),
                pending_failure: None,
            }),
        }
    }

    /// Loads the base under `directory` (`<databaseRoot>/harness/knowledge/`) and returns it with
    /// the boot diagnostics. A missing directory is an EMPTY store, not a failure; a load that
    /// fails (a wrong-version index, an article file the strict reader refuses, two files claiming
    /// one id) is REPORTED and leaves the base empty — `Store::open` cannot fail, so the
    /// diagnostic rides `StoreInner::diagnostics` like every other degraded load.
    #[must_use]
    pub fn open(directory: PathBuf) -> (Self, Vec<String>) {
        let mut state = BaseState {
            engine: KnowledgeEngine::new(),
            directory: directory.clone(),
            persistent: true,
            diagnostics: Vec::new(),
            pending_failure: None,
        };

        state.load();

        // Keep the boot diagnostics on the base as well as returning them to `StoreInner`: HTTP
        // flush/snapshot barriers must be able to report native load diagnostics honestly.
        let diagnostics = state.diagnostics.clone();

        (
            Self {
                state: Mutex::new(state),
            },
            diagnostics,
        )
    }

    /// One legacy call against the engine: execute, then commit what it committed (the synchronous
    /// subscriber at the zero window — the TS `HARNESS_KNOWLEDGE_INTERVAL_MS = 0` posture). A
    /// failed commit is a DIAGNOSTIC, never a caller-visible failure; the carried set retries on
    /// the next call or explicit flush barrier.
    pub fn call(&self, parameters: &Value) -> Result<Value, String> {
        self.call_with_owner(parameters, None)
    }

    /// One call with the trusted owner carrier from the calling run. Its deployment-wide read and
    /// cross-owner modification behaviour is unchanged for T11/T15 compatibility.
    pub fn call_with_owner(
        &self,
        parameters: &Value,
        knowledge_owner: Option<&str>,
    ) -> Result<Value, String> {
        self.call_inner(parameters, knowledge_owner, false)
            .map(|outcome| outcome.result)
            .map_err(|error| error.message)
    }

    /// One direct REST call with owner-scoped reads/writes and a typed rejection for HTTP mapping.
    pub fn call_scoped(
        &self,
        parameters: &Value,
        knowledge_owner: Option<&str>,
    ) -> Result<KnowledgeCallOutcome, KnowledgeRejection> {
        self.call_inner(parameters, knowledge_owner, true)
    }

    /// The shared mutex-protected call/commit pass. `scoped` selects the direct REST ownership
    /// guard; the legacy native tool path always passes `false`.
    fn call_inner(
        &self,
        parameters: &Value,
        knowledge_owner: Option<&str>,
        scoped: bool,
    ) -> Result<KnowledgeCallOutcome, KnowledgeRejection> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);

        // The carried failure merges with the new pending set before the retry (the failing
        // articles stay dirty — knowledge-file-store.ts:128-131). A FAILED commit is a
        // diagnostic, never a caller-visible failure; the engine state is never lost.
        if let Some(carried) = state.pending_failure.take() {
            let result = if scoped {
                state.engine.execute_scoped(parameters, knowledge_owner)
            } else {
                state.engine.execute_with_owner(parameters, knowledge_owner)
            }
            .inspect_err(|_| {
                state.pending_failure = Some(carried.clone());
            })?;

            let mut merged = carried;

            if let Some(pending) = state.engine.take_pending() {
                merged.store_rev = merged.store_rev.max(pending.store_rev);
                merged.changed.extend(pending.changed);
                merged.changed.sort();
                merged.changed.dedup();
                merged.removed.extend(pending.removed);
                merged.removed.sort();
                merged.removed.dedup();
            }

            state.commit_with_diagnostics(merged, true);

            return Ok(KnowledgeCallOutcome {
                result,
                status: KnowledgeStatus::from_state(&state),
            });
        }

        let result = if scoped {
            state.engine.execute_scoped(parameters, knowledge_owner)
        } else {
            state.engine.execute_with_owner(parameters, knowledge_owner)
        }?;

        if let Some(pending) = state.engine.take_pending() {
            state.commit_with_diagnostics(pending, false);
        }

        Ok(KnowledgeCallOutcome {
            result,
            status: KnowledgeStatus::from_state(&state),
        })
    }

    /// Retries the one carried failed commit under the same mutex as every writer. With no pending
    /// failure this is a no-op: commits are already synchronous, so flush never simulates async IO.
    pub fn flush(&self) -> KnowledgeStatus {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);

        if let Some(pending) = state.pending_failure.take() {
            state.commit_with_diagnostics(pending, true);
        }

        KnowledgeStatus::from_state(&state)
    }

    /// The engine's whole state, detached (the test/API read of "what is in the base").
    #[must_use]
    pub fn snapshot(&self) -> Value {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .engine
            .snapshot()
    }

    /// A complete native snapshot with optional exact-owner and case-insensitive-tag filters.
    /// Filtering changes only the article array; `storeRev` remains the deployment watermark.
    #[must_use]
    pub fn snapshot_scoped(
        &self,
        owner: Option<&str>,
        tag: Option<&str>,
    ) -> KnowledgeSnapshotOutcome {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut snapshot = state.engine.snapshot();

        if owner.is_some() || tag.is_some() {
            let wanted_tag = tag.map(str::to_lowercase);
            let articles = snapshot["articles"]
                .as_array_mut()
                .expect("a native snapshot always carries an article array");

            articles.retain(|article| {
                let owner_matches = owner.is_none_or(|wanted| {
                    article.get("harness").and_then(Value::as_str) == Some(wanted)
                });
                let tag_matches = wanted_tag.as_deref().is_none_or(|wanted| {
                    article
                        .get("tags")
                        .and_then(Value::as_array)
                        .is_some_and(|tags| {
                            tags.iter()
                                .filter_map(Value::as_str)
                                .any(|candidate| candidate.to_lowercase() == wanted)
                        })
                });

                owner_matches && tag_matches
            });
        }

        KnowledgeSnapshotOutcome {
            snapshot,
            status: KnowledgeStatus::from_state(&state),
        }
    }

    /// The boot diagnostics the last pass produced (empty when nothing was owed).
    #[must_use]
    pub fn diagnostics(&self) -> Vec<String> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .diagnostics
            .clone()
    }

    /// The directory this store owns.
    #[must_use]
    pub fn directory(&self) -> PathBuf {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .directory
            .clone()
    }
}

// ---------------------------------------------------------------------------
// The store mount (store/mod.rs's `Store` — the deployment collaborator slot)
// ---------------------------------------------------------------------------

impl crate::store::Store {
    /// One knowledge call (W10): the deployment-scoped base's whole route. Unlike `records_call`
    /// there is NO session, no undo point and no store lock — the base is deployment state with
    /// its own mutex, so a knowledge call never serializes against a session pump and a session's
    /// delete/reset cannot reach it (the mount's whole point).
    pub fn knowledge_call(&self, parameters: &Value) -> Result<Value, String> {
        self.knowledge.call(parameters)
    }

    /// Option-aware knowledge entry point used by `SessionAgentRuns` and the tool door.
    pub fn knowledge_call_with_owner(
        &self,
        parameters: &Value,
        knowledge_owner: Option<&str>,
    ) -> Result<Value, String> {
        self.knowledge.call_with_owner(parameters, knowledge_owner)
    }
}
