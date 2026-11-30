//! The SHARED bounded-inspection contract behind `toolList` and `toolManage`
//! (`underload/harness/src/engine/core/tool-inspect.ts`, 383 lines, mirrored here).
//!
//! WHY THIS MODULE EXISTS (the D1/D2 pair the reference fixed on 2026-12-01)
//! ------------------------------------------------------------------------
//! A model-facing answer that cannot fit the 32,768-payload-byte delivery budget is refused
//! WHOLE by `tools::result::bound_tool_result`'s JSON rule (`result-budget.ts:557-578`, ported at
//! `result.rs` `bound_with_reason`), not truncated. One oversized row or field therefore made the
//! entire answer undeliverable, cursor included:
//!
//!   * D2 - a `toolManage list` page (or `toolList`'s default `name+description` page) whose ONE
//!     remaining row exceeded the producer budget. The page loops could only drop rows while
//!     `len > 1`, so a lone oversized row reached delivery as-is and the whole page vanished;
//!   * D1 - `toolManage details`/`source` cloned the whole schema / module text / dependency text
//!     into one document, and any of those can exceed the cap by itself.
//!
//! Both entries need the same two primitives, so they live here and the wire contract cannot
//! drift between them:
//!
//!   1. [`withhold_fields`] - an explicit, bounded PROJECTION. A field is ABSENT from the row
//!      (never clipped, so a caller cannot mistake a preview for the value) and NAMED in
//!      `fieldsWithheld` with its byte size and the EXECUTABLE call that fetches it
//!      (`fetch: {tool, arguments}`; `executeTool(fetch.tool, fetch.arguments)` is window 0
//!      verbatim). This is the record store's `fieldsWithheld` doctrine (`core/records.ts:794-807`)
//!      applied to a tool row;
//!   2. [`window`] - a bounded, resumable UTF-8 BYTE window over one field's canonical text form,
//!      so the omitted content stays recoverable at full fidelity.
//!
//! UNITS AND FORMS (part of the wire contract)
//! -------------------------------------------
//!   * `offset`/`nextOffset`/`bytes`/`totalBytes` are UTF-8 BYTES of the field's TEXT FORM: a
//!     string is its own text, any other value is its compact JSON text (`tool-inspect.ts:183-199`
//!     `inspectionFieldText`).
//!   * An offset inside a multi-byte character advances FORWARD to the next character boundary and
//!     the answer reports the byte actually used plus `offsetAligned: true` (the same rule the
//!     `read` tool publishes for `startByte`, `tools/files/read.tool.ts:890-916`).
//!   * A budget-shrunk window never collapses to zero bytes while `hasMore` is true: it always
//!     carries at least ONE code point, so `nextOffset > offset` and a paging loop cannot stall.
//!   * An off-by-end `startByte` is an ERROR quoting `totalBytes`, never an empty window that
//!     would read as "the field is empty"; an offset EXACTLY at `totalBytes` is the legal terminal
//!     empty window (`bytes: 0`, `hasMore: false`) that confirms the field was fully consumed.
//!   * A window and a withheld details/source row are measured in `modelPayloadBytes(JSON
//!     stringify(...))`, the ESCAPED payload currency every delivery budget in this crate uses
//!     (`crate::payload::document_wire_bytes`). Raw text bytes under-count it: every `"` escapes
//!     twice on the way to the provider (once into the JSON document, once into the message
//!     string that carries that document), which is why 16 KiB of `"` is 64 KiB of payload.
//!   * A direct-caller width of `usize::MAX` means "the whole field": the end is computed with a
//!     SATURATING add before it is clamped to the text, so the request cannot overflow-panic, and
//!     the delivery budget still shrinks the answer under the cap.
//!   * `withhold_fields` only spares `name` and its own marker keys. A `null` value is a four-byte
//!     `null` literal and therefore a (last-resort) candidate: the reference filters only
//!     `undefined`, and JSON has no `undefined` (T17-F).
//!
//! THE ONE DELIBERATE DIVERGENCE: LONE SURROGATES NEVER REACH A BODY
//! -----------------------------------------------------------------
//! The reference serves an ill-formed UTF-16 string as `form: "json"` because `JSON.stringify`'s
//! ES2019 escaping writes a lone surrogate as `\udXXX`, which is the only lossless encoding UTF-8
//! cannot carry. A Rust `String` is valid UTF-8 BY CONSTRUCTION, so no value this crate can hold is
//! ill-formed; and `serde_json` REJECTS an unpaired surrogate in a JSON document at parse time (a
//! `"\ud800"` is a parse error, not U+FFFD), so such a value never reaches a tool body at all.
//! The JSON-form arm is therefore not simulated: [`field_text`] returns `text` for every string and
//! `json` for every non-string, and `docs/parity.md` records the limitation rather than pretending a
//! code path exists.
//!
//! TypeScript origin line references are to the 2026-12-01 tree
//! (`packages/underload/harness/src/engine/core/tool-inspect.ts`).

use serde_json::{Map, Value, json};

/// The bound for a SINGLE inspection answer: the delivery cap itself
/// (`tool-inspect.ts:78`, `INSPECTION_DELIVERY_BUDGET_BYTES`). `details`/`source` rows and field
/// windows are single answers with no page wrapper around them, so the honest bound is the number
/// the harness enforces on the exact serialized text. It MUST equal
/// [`crate::contract::MODEL_TOOL_RESULT_BUDGET_BYTES`]; `src/tools/manage.rs`'s tests pin the
/// equality so the two figures cannot drift.
pub const INSPECTION_DELIVERY_BUDGET_BYTES: usize = 32 * 1024;

/// Default window size (`tool-inspect.ts:85`): 16 KiB keeps one window readable on its own and
/// reassembles a 40 KiB body in three calls.
pub const INSPECTION_WINDOW_DEFAULT_BYTES: usize = 16 * 1024;

/// The request ceiling for `maxBytes` (`tool-inspect.ts:86`). The delivery budget still caps the
/// ANSWER - a 64 KiB window of ASCII text is over 32 KiB of payload - so a larger request only asks
/// for "the biggest window that fits" and never defeats the cap.
pub const INSPECTION_WINDOW_MAX_BYTES: usize = 64 * 1024;

/// The two canonical text forms (`InspectionFieldForm`, `tool-inspect.ts:93`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Form {
    /// A string, served as itself.
    Text,
    /// Compact JSON text: an object/array/number/bool/null field. Reassemble by concatenating
    /// every window, then parsing.
    Json,
}

impl Form {
    /// The wire string (`'text'` / `'json'`).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Text => "text",
            Self::Json => "json",
        }
    }
}

/// The canonical text form of one field value (`tool-inspect.ts:183-199` `inspectionFieldText`).
///
/// A string is its own text (`Form::Text`); every other value is its compact JSON text
/// (`Form::Json`), the same serialization the harness applies to a non-string tool result. Rust
/// strings are always well-formed, so the reference's ill-formed-string arm has no analogue here -
/// see the module header.
#[must_use]
pub fn field_text(value: &Value) -> (String, Form) {
    match value {
        Value::String(text) => (text.clone(), Form::Text),
        other => (other.to_string(), Form::Json),
    }
}

/// The payload currency both entries measure with (`inspectionPayloadBytes`,
/// `tool-inspect.ts:138`): the bytes the serialized document occupies once it is a string inside
/// the model request.
#[must_use]
pub fn payload_bytes(value: &Value) -> usize {
    crate::payload::document_wire_bytes(value)
}

/// `pageCursorOf` (`toolList.tool.ts:179-188`, `toolManage.tool.ts:263-272`): the DIRECT-CALLER
/// clamp. The model-facing path for the management entries is now gated STRICTLY by the declared
/// schema (`tools/validate.rs`, T15-F4), so a supplied `-1`, `2.5` or string is rejected before this
/// helper is reached; this clamp remains for a hand-built internal payload, where the nearest legal
/// cursor is better than a negative slice or a `NaN` cursor that would poison `nextOffset`.
///
/// A non-number falls back to `fallback`; a finite number is floored and clamped to
/// `[minimum, maximum]`.
#[must_use]
pub fn page_cursor(
    value: Option<&Value>,
    fallback: usize,
    minimum: usize,
    maximum: usize,
) -> usize {
    let Some(Value::Number(number)) = value else {
        return fallback;
    };

    let Some(parsed) = number.as_f64() else {
        return fallback;
    };

    if !parsed.is_finite() {
        return fallback;
    }

    let integer = parsed.floor();

    if integer < minimum as f64 {
        return minimum;
    }

    if integer > maximum as f64 {
        return maximum;
    }

    // `integer` is finite, non-negative and within `usize` range because it is between `minimum`
    // and `maximum` (both `usize`), so the cast cannot truncate a fractional value here.
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    let cursor = integer as usize;

    cursor
}

/// Aligns a window START forward to a character boundary (`tool-inspect.ts:207-213` `alignStart`).
/// A continuation byte is `10xxxxxx`; beginning a window inside one would silently replace the
/// character with U+FFFD, which is exactly what reassembly cannot tolerate.
fn align_start(text: &str, offset: usize) -> usize {
    let mut index = offset.min(text.len());

    while index < text.len() && !text.is_char_boundary(index) {
        index += 1;
    }

    index
}

/// Aligns a window END backward to a character boundary (`tool-inspect.ts:217-223` `alignEnd`).
/// `index == len` is already a boundary, which is why the loop stops there rather than reading past
/// it.
fn align_end(text: &str, end: usize) -> usize {
    let mut index = end.min(text.len());

    while index > 0 && index < text.len() && !text.is_char_boundary(index) {
        index -= 1;
    }

    index
}

/// The byte just past the FIRST code point at/after `offset` (`tool-inspect.ts:229-235`
/// `nextBoundary`). At EOF there is no code point, and the caller clamps this to `len` so an offset
/// exactly at the end stays a terminal empty window.
fn next_boundary(text: &str, offset: usize) -> usize {
    match text.get(offset..).and_then(|rest| rest.chars().next()) {
        Some(character) => offset + character.len_utf8(),
        None => offset,
    }
}

/// Builds one window envelope (`InspectionWindow`, `tool-inspect.ts:121-134`).
///
/// Key ORDER is the reference's (`name`, `field`, `form`, `offset`, `offsetAligned`, `bytes`,
/// `totalBytes`, `hasMore`, `nextOffset`, `text`). `serde_json` runs with `preserve_order`, so the
/// map serializes in this insertion order, which is also `JSON.stringify`'s order for the same
/// object literal - worth keeping, even though both sides only ever PARSE the document.
fn window_envelope(
    name: &str,
    field: &str,
    form: Form,
    text: &str,
    offset: usize,
    end: usize,
    requested_start: usize,
) -> Value {
    let window_text = text.get(offset..end).unwrap_or("");
    let bytes = end - offset;
    let has_more = end < text.len();

    let mut window = Map::new();
    window.insert("name".to_owned(), json!(name));
    window.insert("field".to_owned(), json!(field));
    window.insert("form".to_owned(), json!(form.as_str()));
    window.insert("offset".to_owned(), json!(offset));

    if offset != requested_start {
        window.insert("offsetAligned".to_owned(), json!(true));
    }

    window.insert("bytes".to_owned(), json!(bytes));
    window.insert("totalBytes".to_owned(), json!(text.len()));
    window.insert("hasMore".to_owned(), json!(has_more));

    if has_more {
        window.insert("nextOffset".to_owned(), json!(end));
    }

    window.insert("text".to_owned(), json!(window_text));

    Value::Object(window)
}

/// One resumable window over `value`'s text form, capped by BOTH the caller's `max_bytes` and the
/// delivery budget (`tool-inspect.ts:257-320` `inspectionWindow`).
///
/// INVALID INPUT, deliberately loud rather than clamped:
///   * a `start` past the end is an error quoting `totalBytes`, because a silent empty window would
///     read as "the field is empty" - a fact about the field that is not true;
///   * `max_bytes` below 1 clamps UP to 1 instead of returning a zero-byte window (the schema's
///     `minimum: 1` gates the model path; this is the direct-caller path).
///
/// A legal offset inside a character is NOT an error: it advances and reports `offsetAligned`.
///
/// # Errors
///
/// The off-by-end sentence naming the field and its byte length.
pub fn window(
    name: &str,
    field: &str,
    value: &Value,
    requested_start: usize,
    requested_max_bytes: usize,
) -> Result<Value, String> {
    let (text, form) = field_text(value);

    if requested_start > text.len() {
        return Err(format!(
            "Window offset {requested_start} is past the end of \"{field}\" ({} bytes). Use an offset from 0 to {}.",
            text.len(),
            text.len()
        ));
    }

    let offset = align_start(&text, requested_start);
    let max_bytes = requested_max_bytes.max(1);

    // The first legal END: one code point past `offset`, or `offset` itself at EOF. Clamping to
    // `len` is what keeps an offset EXACTLY at the end a terminal empty window (`bytes: 0`,
    // `hasMore: false`) rather than a one-byte lie; an offset PAST the end was rejected above.
    let first_end = next_boundary(&text, offset).min(text.len());
    // `usize::MAX` is a legal direct-caller width ("the whole field"): `offset + max_bytes` would
    // panic in debug and wrap in release, so the sum is saturated before it is clamped to the
    // field. The delivery budget below still owns the final say, so a huge request never defeats
    // the answer cap (T17-F).
    let mut end = align_end(&text, offset.saturating_add(max_bytes).min(text.len()));

    if end < first_end {
        end = first_end;
    }

    let mut answer = window_envelope(name, field, form, &text, offset, end, requested_start);

    // The delivery budget owns the final say. Shrink geometrically toward the requested start (the
    // exact loop shape the two page producers use), then keep at least one code point so the cursor
    // can always advance. The envelope is re-decoded per pass because the budget is measured on the
    // ASSEMBLED document: its own JSON syntax and the escaping of `text` are part of the payload.
    while payload_bytes(&answer) > INSPECTION_DELIVERY_BUDGET_BYTES && end > first_end {
        // `0.9` in f64, truncated - the reference's `Math.floor((end - offset) * 0.9)`, mirrored
        // rather than re-derived as `*9/10`, so the two implementations shrink by the same byte
        // count on every input.
        #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
        let shrink = (((end - offset) as f64) * 0.9).floor() as usize;

        end = align_end(&text, offset + shrink);

        if end < first_end {
            end = first_end;
        }

        answer = window_envelope(name, field, form, &text, offset, end, requested_start);
    }

    Ok(answer)
}

/// Withholds the LARGEST remaining field until `fits` reports the surrounding answer is
/// deliverable (`tool-inspect.ts:331-383` `withholdFields`).
///
/// What is never withheld: `name` (how the caller addresses the tool again) and the marker keys
/// themselves (`fieldsWithheld`, `budgetTruncated`). A `null` field IS a candidate - the reference
/// filters only `undefined`, and JSON has no `undefined` - so its four-byte `null` text form is a
/// (usually last) row in the largest-first order. The field order is deterministic - largest UTF-8
/// text form first, ties broken by the row's own key order - so the same row always degrades the
/// same way. A withheld field is ABSENT and NAMED; it is never clipped to a preview, because a
/// clipped `description` is the one thing a caller must not mistake for the full description.
///
/// `operation` is the `fetch.arguments.operation` ("details" or "source"), so the marker's envelope
/// is directly dispatchable.
pub fn withhold_fields(
    row: &mut Map<String, Value>,
    operation: &str,
    name: &str,
    fits: impl Fn(&Map<String, Value>) -> bool,
) {
    while !fits(row) {
        let mut largest: Option<String> = None;
        let mut largest_bytes = 0_usize;

        for (key, value) in row.iter() {
            if key == "name" || key == "fieldsWithheld" || key == "budgetTruncated" {
                continue;
            }

            // `null` is a CANDIDATE, not a skip: the reference filters only `undefined`, and JSON
            // has no `undefined`. A null field's text form is the four-byte literal `null`, so it
            // is a tiny last-resort field rather than something that can never be withheld.

            let (text, _) = field_text(value);
            let bytes = crate::payload::utf8_byte_length(&text);

            // STRICTLY greater, so the FIRST key wins a tie: `serde_json`'s `preserve_order` map
            // iterates in insertion order, which is the row's own field order.
            if largest.is_none() || bytes > largest_bytes {
                largest = Some(key.clone());
                largest_bytes = bytes;
            }
        }

        // Every recoverable field is already gone: the remaining envelope is the name plus the
        // markers, far under any answer budget. This is a mathematical guard, not a path a real row
        // reaches (the reference's `if (candidates.length === 0) return`).
        let Some(largest) = largest else {
            return;
        };

        let (text, form) = row
            .get(&largest)
            .map_or((String::new(), Form::Json), field_text);
        let bytes = crate::payload::utf8_byte_length(&text);

        row.remove(&largest);

        let marker = json!({
            "bytes": bytes,
            "form": form.as_str(),
            "fetch": {
                "tool": "toolManage",
                "arguments": { "operation": operation, "name": name, "field": largest }
            }
        });

        // The marker map keeps each field's own key order; inserting a new key appends it, and
        // re-inserting an existing one keeps its position (`preserve_order`).
        match row.get_mut("fieldsWithheld").and_then(Value::as_object_mut) {
            Some(withheld) => {
                withheld.insert(largest, marker);
            }
            None => {
                let mut withheld = Map::new();
                withheld.insert(largest, marker);
                row.insert("fieldsWithheld".to_owned(), Value::Object(withheld));
            }
        }

        // The envelope-level "this answer withheld something it owes you" flag.
        row.insert("budgetTruncated".to_owned(), json!(true));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Independent byte count: `str::len` is UTF-8 length, so this is the fixture's own arithmetic
    /// rather than the helper measuring itself.
    fn utf8(value: &str) -> usize {
        // `str::len` is the UTF-8 byte length, which is the unit the window contract publishes.
        value.len()
    }

    /// The first `count` CHARACTERS, which is what a byte budget of `2 * count` bytes covers for a
    /// two-byte fixture. Written this way because `str::get(0..count)` is a BYTE range and would
    /// silently take half as many characters - the very confusion these tests exist to rule out.
    fn chars(text: &str, count: usize) -> String {
        text.chars().take(count).collect()
    }

    #[test]
    fn a_string_is_its_own_text_and_everything_else_is_compact_json() {
        assert_eq!(
            field_text(&json!("plain text")),
            ("plain text".to_owned(), Form::Text)
        );
        assert_eq!(field_text(&json!(42)), ("42".to_owned(), Form::Json));
        assert_eq!(field_text(&json!(true)), ("true".to_owned(), Form::Json));
        assert_eq!(field_text(&json!(null)), ("null".to_owned(), Form::Json));
        assert_eq!(
            field_text(&json!({"a": 1})),
            (r#"{"a":1}"#.to_owned(), Form::Json)
        );
        assert_eq!(
            field_text(&json!(["x", 2])),
            (r#"["x",2]"#.to_owned(), Form::Json)
        );
        assert_eq!(Form::Text.as_str(), "text");
        assert_eq!(Form::Json.as_str(), "json");
    }

    #[test]
    fn a_window_walks_a_four_byte_code_point_without_splitting_it() {
        // 'a😀b': a = byte 0, the emoji occupies bytes 1-4 (4 bytes), b = byte 5. Total 6.
        let value = json!("a😀b");

        // An offset INSIDE the emoji advances to the next boundary and reports it.
        assert_eq!(
            window("t", "description", &value, 2, 16).expect("a legal offset"),
            json!({
                "name": "t",
                "field": "description",
                "form": "text",
                "offset": 5,
                "offsetAligned": true,
                "bytes": 1,
                "totalBytes": 6,
                "hasMore": false,
                "text": "b"
            })
        );

        // A 3-byte request cannot hold the emoji, so the whole code point is returned instead of a
        // replacement character: the one-codepoint progress floor.
        assert_eq!(
            window("t", "description", &value, 1, 3).expect("a legal offset"),
            json!({
                "name": "t",
                "field": "description",
                "form": "text",
                "offset": 1,
                "bytes": 4,
                "totalBytes": 6,
                "hasMore": true,
                "nextOffset": 5,
                "text": "😀"
            })
        );
    }

    #[test]
    fn eof_is_a_terminal_empty_window_and_past_eof_is_refused() {
        let value = json!("a😀b");

        assert_eq!(
            window("t", "description", &value, 6, 16).expect("exactly at the end"),
            json!({
                "name": "t",
                "field": "description",
                "form": "text",
                "offset": 6,
                "bytes": 0,
                "totalBytes": 6,
                "hasMore": false,
                "text": ""
            })
        );

        assert_eq!(
            window("t", "description", &value, 7, 16).unwrap_err(),
            "Window offset 7 is past the end of \"description\" (6 bytes). Use an offset from 0 to 6."
        );
    }

    #[test]
    fn a_window_splits_a_two_byte_description_exactly_into_three_pages() {
        // 20,000 x U+03A9 = 40,000 UTF-8 bytes but 20,000 characters: a byte cursor and a character
        // cursor disagree by construction. Every expectation is derived from THIS literal.
        let description = "Ω".repeat(20_000);
        assert_eq!(utf8(&description), 40_000);

        let value = json!(description);
        let first = window("t", "description", &value, 0, 16_384).expect("a legal window");

        assert_eq!(
            first,
            json!({
                "name": "t",
                "field": "description",
                "form": "text",
                "offset": 0,
                "bytes": 16_384,
                "totalBytes": 40_000,
                "hasMore": true,
                "nextOffset": 16_384,
                "text": chars(&description, 8_192)
            })
        );

        let second = window("t", "description", &value, 16_384, 16_384).expect("a legal window");
        assert_eq!(
            second,
            json!({
                "name": "t",
                "field": "description",
                "form": "text",
                "offset": 16_384,
                "bytes": 16_384,
                "totalBytes": 40_000,
                "hasMore": true,
                "nextOffset": 32_768,
                "text": chars(&description, 16_384)
                    .chars()
                    .skip(8_192)
                    .collect::<String>()
            })
        );

        let third = window("t", "description", &value, 32_768, 16_384).expect("a legal window");
        assert_eq!(
            third,
            json!({
                "name": "t",
                "field": "description",
                "form": "text",
                "offset": 32_768,
                "bytes": 7_232,
                "totalBytes": 40_000,
                "hasMore": false,
                "text": description.chars().skip(16_384).collect::<String>()
            })
        );

        let reassembled: String = [&first, &second, &third]
            .iter()
            .filter_map(|page| page.get("text").and_then(Value::as_str))
            .collect();

        assert_eq!(reassembled, description);
    }

    #[test]
    fn the_delivery_budget_shrinks_a_wide_request_to_the_biggest_window_that_fits() {
        // The reference's measured case (`harness.tool-inspect.test.ts:537-560`): a 40,000-byte
        // escape-free field asked for "the whole field" comes back as 32,400 bytes, the result of
        // 65,536 -> 40,000 (the field) -> 36,000 -> 32,400 under the 0.9 shrink loop.
        let description = "Ω".repeat(20_000);
        let wide = window(
            "t",
            "description",
            &json!(description),
            0,
            INSPECTION_WINDOW_MAX_BYTES,
        )
        .expect("a legal window");

        assert_eq!(wide["offset"], json!(0));
        assert_eq!(wide["bytes"], json!(32_400));
        assert_eq!(wide["totalBytes"], json!(40_000));
        assert_eq!(wide["hasMore"], json!(true));
        assert_eq!(wide["nextOffset"], json!(32_400));
        assert_eq!(wide["text"], json!(chars(&description, 16_200)));
        assert!(payload_bytes(&wide) <= INSPECTION_DELIVERY_BUDGET_BYTES);
    }

    #[test]
    fn an_escape_heavy_window_is_capped_by_payload_bytes_not_text_bytes() {
        // Every character is a `"`, which costs FOUR payload bytes (two for the document's `\"`,
        // two more for the message string that carries the document). The reference measures this
        // exact fixture at 7,834 bytes / 31,495 payload bytes
        // (`harness.tool-inspect.test.ts:1102-1121`), which is the shrink loop running
        // 16,384 -> 14,745 -> 13,270 -> 11,943 -> 10,748 -> 9,673 -> 8,705 -> 7,834.
        let text = format!("// {}", "\"".repeat(40_000));
        let window = window(
            "hugeSource",
            "moduleText",
            &json!(text),
            0,
            INSPECTION_WINDOW_DEFAULT_BYTES,
        )
        .expect("a legal window");

        assert_eq!(window["form"], json!("text"));
        assert_eq!(window["bytes"], json!(7_834));
        assert_eq!(window["nextOffset"], json!(7_834));
        assert_eq!(
            window["text"],
            json!(text.get(0..7_834).expect("a character boundary"))
        );
        assert_eq!(payload_bytes(&window), 31_495);
        assert!(payload_bytes(&window) <= INSPECTION_DELIVERY_BUDGET_BYTES);
    }

    #[test]
    fn a_window_over_a_json_field_reassembles_to_the_exact_json_text() {
        let schema = json!({
            "type": "object",
            "properties": {
                "a": { "type": "string", "description": "s".repeat(9_000) },
                "b": { "type": "number" }
            }
        });
        let (whole, form) = field_text(&schema);
        assert_eq!(form, Form::Json);

        let mut cursor = 0;
        let mut reassembled = String::new();

        while cursor < whole.len() {
            let page = window("t", "parameters", &schema, cursor, 4_096).expect("a legal window");
            let text = page["text"].as_str().expect("window text");

            assert_eq!(page["offset"], json!(cursor));
            assert_eq!(page["bytes"], json!(utf8(text)));
            assert!(utf8(text) > 0, "a window must progress");

            reassembled.push_str(text);
            cursor = match page.get("nextOffset").and_then(Value::as_u64) {
                Some(next) => usize::try_from(next).expect("a byte offset"),
                None => whole.len(),
            };
        }

        assert_eq!(reassembled, whole);
        assert_eq!(
            serde_json::from_str::<Value>(&reassembled).expect("the reassembled text parses"),
            schema
        );
    }

    #[test]
    fn withholding_takes_the_largest_field_first_and_names_it_executably() {
        let big = "q".repeat(40_000);
        let mut row = Map::new();
        row.insert("name".to_owned(), json!("huge"));
        row.insert("description".to_owned(), json!(big.clone()));
        row.insert("tags".to_owned(), json!(["fixture"]));
        row.insert("parameters".to_owned(), json!({"type": "object"}));

        withhold_fields(&mut row, "details", "huge", |row| {
            payload_bytes(&Value::Object(row.clone())) <= INSPECTION_DELIVERY_BUDGET_BYTES
        });

        // The 40,000-byte description is absent (never clipped), and the marker names its size, its
        // text form and the exact call that fetches window 0.
        assert!(!row.contains_key("description"));
        assert_eq!(row.get("budgetTruncated"), Some(&json!(true)));
        assert_eq!(
            row.get("fieldsWithheld"),
            Some(&json!({
                "description": {
                    "bytes": 40_000,
                    "form": "text",
                    "fetch": {
                        "tool": "toolManage",
                        "arguments": { "operation": "details", "name": "huge", "field": "description" }
                    }
                }
            }))
        );
        // Every small field survives whole.
        assert_eq!(row.get("name"), Some(&json!("huge")));
        assert_eq!(row.get("tags"), Some(&json!(["fixture"])));
        assert_eq!(row.get("parameters"), Some(&json!({"type": "object"})));
    }

    #[test]
    fn withholding_withholds_several_fields_largest_first_when_one_is_not_enough() {
        let module_text = "m".repeat(36_000);
        let dependency_text = "d".repeat(35_000);
        let dependencies_json =
            serde_json::json!([{"path": "helper.ts", "text": dependency_text}]).to_string();
        let mut row = Map::new();
        row.insert("name".to_owned(), json!("hugeSource"));
        row.insert("moduleText".to_owned(), json!(module_text));
        row.insert(
            "dependencies".to_owned(),
            json!([{"path": "helper.ts", "text": dependency_text}]),
        );
        row.insert("revision".to_owned(), json!("rev-1"));

        withhold_fields(&mut row, "source", "hugeSource", |row| {
            payload_bytes(&Value::Object(row.clone())) <= INSPECTION_DELIVERY_BUDGET_BYTES
        });

        let withheld = row
            .get("fieldsWithheld")
            .and_then(Value::as_object)
            .expect("markers");

        // Largest text form first: 36,000 bytes of module text, then the dependency JSON text
        // (35,000 bytes of helper body plus its keys), which is still over the cap on its own.
        let keys: Vec<&str> = withheld.keys().map(String::as_str).collect();
        assert_eq!(keys, vec!["moduleText", "dependencies"]);
        assert_eq!(
            withheld["moduleText"]["bytes"],
            json!(crate::payload::utf8_byte_length(&module_text))
        );
        assert_eq!(withheld["moduleText"]["form"], json!("text"));
        assert_eq!(withheld["dependencies"]["form"], json!("json"));
        assert_eq!(
            withheld["dependencies"]["bytes"],
            json!(dependencies_json.len())
        );
        assert!(!row.contains_key("moduleText"));
        assert!(!row.contains_key("dependencies"));
        assert_eq!(row.get("revision"), Some(&json!("rev-1")));
        assert!(payload_bytes(&Value::Object(row)) <= INSPECTION_DELIVERY_BUDGET_BYTES);
    }

    #[test]
    fn a_cursor_is_floored_and_clamped_never_negated_or_nan() {
        assert_eq!(page_cursor(None, 10, 1, 100), 10);
        assert_eq!(page_cursor(Some(&json!(null)), 10, 1, 100), 10);
        assert_eq!(page_cursor(Some(&json!("3")), 10, 1, 100), 10);
        assert_eq!(page_cursor(Some(&json!(-5)), 10, 0, 100), 0);
        assert_eq!(page_cursor(Some(&json!(0)), 10, 1, 100), 1);
        assert_eq!(page_cursor(Some(&json!(4_000)), 10, 1, 100), 100);
        assert_eq!(page_cursor(Some(&json!(2.5)), 10, 1, 100), 2);
        assert_eq!(page_cursor(Some(&json!(7)), 10, 1, 100), 7);
    }

    #[test]
    fn the_inspection_budget_is_exactly_the_delivery_cap() {
        // The load-bearing equality: a details/source answer measured at 32,768 payload bytes is
        // delivered, not refused, because the delivery rule is inclusive at the boundary.
        assert_eq!(
            INSPECTION_DELIVERY_BUDGET_BYTES,
            crate::contract::MODEL_TOOL_RESULT_BUDGET_BYTES
        );
        assert_eq!(INSPECTION_WINDOW_DEFAULT_BYTES, 16_384);
        assert_eq!(INSPECTION_WINDOW_MAX_BYTES, 65_536);
    }

    #[test]
    fn a_usize_max_window_width_neither_panics_nor_defeats_the_budget() {
        // T17-F: `offset + max_bytes` used to overflow-panic in debug for `usize::MAX`. Saturation
        // clamps the end to the field, and the delivery loop still shrinks the ANSWER under the cap.
        let text = "a".repeat(200_000);
        let answer = window("toolHuge", "description", &json!(text), 0, usize::MAX)
            .expect("a saturated width is a legal request");

        assert_eq!(answer["offset"], json!(0));
        assert_eq!(answer["totalBytes"], json!(200_000));
        assert_eq!(answer["hasMore"], json!(true));
        assert!(
            payload_bytes(&answer) <= INSPECTION_DELIVERY_BUDGET_BYTES,
            "the caller's width cannot defeat the answer budget"
        );

        let carried = answer["text"].as_str().expect("window text");
        assert_eq!(answer["bytes"], json!(carried.len()));
        assert_eq!(answer["nextOffset"], json!(carried.len()));
        assert!(!carried.is_empty());
    }

    #[test]
    fn a_null_field_is_eligible_for_withholding_rather_than_skipped() {
        // The reference filters only `undefined`, and JSON has no `undefined`; a null field is a
        // four-byte `null` literal and the LAST candidate, not an immortal key (T17-F).
        let mut row = Map::new();
        row.insert("name".to_owned(), json!("toolNull"));
        row.insert("nil".to_owned(), Value::Null);
        row.insert("description".to_owned(), json!("tiny"));

        withhold_fields(&mut row, "details", "toolNull", |_| false);

        assert_eq!(
            Value::Object(row),
            json!({
                "name": "toolNull",
                "fieldsWithheld": {
                    "nil": {
                        "bytes": 4,
                        "form": "json",
                        "fetch": {
                            "tool": "toolManage",
                            "arguments": {
                                "operation": "details",
                                "name": "toolNull",
                                "field": "nil"
                            }
                        }
                    },
                    "description": {
                        "bytes": 4,
                        "form": "text",
                        "fetch": {
                            "tool": "toolManage",
                            "arguments": {
                                "operation": "details",
                                "name": "toolNull",
                                "field": "description"
                            }
                        }
                    }
                },
                "budgetTruncated": true
            })
        );
    }

    #[test]
    fn serde_json_rejects_an_unpaired_surrogate_instead_of_substituting() {
        // The corrected fact behind the module header and `docs/parity.md`: an unpaired surrogate
        // is a PARSE ERROR, never a U+FFFD value. A well-formed pair still parses to its scalar.
        assert!(serde_json::from_str::<Value>(r#""\ud800""#).is_err());
        assert!(serde_json::from_str::<Value>(r#""\udc00""#).is_err());
        assert_eq!(
            serde_json::from_str::<Value>(r#""\ud800\udc00""#).expect("a pair is well-formed"),
            json!("\u{10000}")
        );
    }
}
