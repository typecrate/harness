//! `core/action.ts`'s wire parser and bounds: the ONE semantic gate for `actionRequest`
//! questions and answers.
//!
//! TypeScript origin: `packages/underload/harness/src/engine/core/action.ts`
//! (`ACTION_REQUEST_LIMITS`, `validateActionRequestParameters`, `validateActionChoice`).
//!
//! WHY ONE MODULE
//! --------------
//! Three layers re-validate the same `actionRequest` body:
//!
//!   * the model's tool call (`tools::validated_action_request`),
//!   * the host seam (`store::actions::parse_action_request`, called by `StoreActionHost::request`),
//!   * the answer route (`api::actions::normalize_choice`).
//!
//! TS has ONE parser. Keeping the strict rules here (instead of a private copy per layer) is what
//! stops the three from drifting into three different validators - the D9/D10 defect was exactly
//! that drift: the host seam accepted documents the model path rejected, and the answer path had
//! no custom-text bound at all. `store::actions` and `tools` re-export/import these items so the
//! historical public paths (`store::actions::ACTION_QUESTION_MAX_CHARS`, ...) keep working.
//!
//! All lengths are **UTF-16 code units**, i.e. JavaScript's `String.length` (TS measures `.length`
//! on the trimmed value). That is deliberately NOT Rust's `.chars().count()`: an astral character
//! is one scalar but two code units, and the reference gate is the stricter one for such inputs.

use serde_json::{Map, Value, json};

use crate::contract::{HarnessActionOption, HarnessActionRequest};

/// An option list must have at least this many entries (`ACTION_REQUEST_LIMITS.optionsMin`), and
/// at most [`ACTION_OPTIONS_MAX`]. The minimum is what makes "Recommended" mean something; the
/// maximum is the same `2-8` the advertised `actionRequest` schema declares.
pub const ACTION_OPTIONS_MIN: usize = 2;
pub const ACTION_OPTIONS_MAX: usize = 8;

/// The longest question the host accepts (`ACTION_REQUEST_LIMITS.question` / `questionMax`).
/// This matches the tool schema's `maxLength: 4000`.
pub const ACTION_QUESTION_MAX_CHARS: usize = 4_000;

/// The longest free-text answer an owner may submit (`ACTION_REQUEST_LIMITS.customTextMax`, 4000).
///
/// This is the cap D9 was missing: before it, a ~1 MB custom answer passed the answer route (there
/// is no body-byte cap at all now) and then the batch `{answers:[...]}` document exceeded
/// [`crate::contract::ACTION_BATCH_RESULT_BUDGET_BYTES`], which refuses a JSON document WHOLE
/// (`tools::result::bound_with_reason`) and therefore dropped every answer in the batch. Enforced
/// at both answer doors - the HTTP route (`api::actions::normalize_choice`) and the store
/// (`store::actions::Store::answer_action`) - through [`validate_custom_action_text`].
pub const ACTION_CUSTOM_TEXT_MAX: usize = 4_000;

/// One option id's length bound (`ACTION_REQUEST_LIMITS.optionIdMax`) and grammar
/// (`/^[A-Za-z0-9_-]+$/`, enforced in [`validate_action_question`] without a regex engine).
pub const ACTION_OPTION_ID_MAX_CHARS: usize = 32;

/// One option label's bound (`ACTION_REQUEST_LIMITS.optionLabelMax`).
pub const ACTION_OPTION_LABEL_MAX_CHARS: usize = 120;

/// One option description's optional bound (`ACTION_REQUEST_LIMITS.optionDescriptionMax`).
pub const ACTION_OPTION_DESCRIPTION_MAX_CHARS: usize = 500;

/// The top-level keys of the model's SINGLE form (`SINGLE_FORM_KEYS`, `core/action.ts:78`).
/// `allowCustom` is deliberately absent: TS has no such model argument.
pub const ACTION_QUESTION_KEYS: [&str; 3] = ["question", "recommended", "options"];

/// The host-envelope key the runtime itself adds to a single-question body
/// (`ActionQuestion::to_request`). It is not a model argument; [`parse_action_request`] strips it
/// (free text is always allowed, so its value carries no information) and every OTHER undeclared
/// key stays a rejection, exactly like the model path.
pub const ACTION_HOST_ENVELOPE_KEY: &str = "allowCustom";

/// One validated `{question, recommended, options}` body, in canonical form.
///
/// Shared by the legacy single form and each batch entry, so one boundary cannot drift from the
/// other. The runtime mints the `requestId`; it is deliberately absent here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActionQuestion {
    pub question: String,
    pub recommended: String,
    pub options: Vec<HarnessActionOption>,
}

impl ActionQuestion {
    /// The single-question body handed to [`crate::ports::ActionHost::request`].
    ///
    /// It is exactly the legacy model form plus the runtime's `allowCustom: true` envelope flag,
    /// which is what makes the batch a fan-out of N NORMAL requests: one pending entry and one
    /// `/actions/{request_id}/answer` per question, with no wire change
    /// (`HarnessActionRequest` always records `allowCustom: true`, `types/index.ts:872`).
    #[must_use]
    pub fn to_request(&self) -> Value {
        json!({
            "question": self.question,
            "recommended": self.recommended,
            "options": self.options,
            ACTION_HOST_ENVELOPE_KEY: true,
        })
    }

    /// Mint the recorded request from this validated body. `requestId` is the RUNTIME's, never the
    /// model's (`types/index.ts:865`), and `allowCustom` is a type-level `true` (never a switch).
    #[must_use]
    pub fn to_harness_request(&self) -> HarnessActionRequest {
        HarnessActionRequest {
            request_id: crate::ids::new_request_id(),
            question: self.question.clone(),
            recommended: self.recommended.clone(),
            options: self.options.clone(),
            allow_custom: true,
        }
    }
}

/// Rejects every property a shape does not declare, with the TS parser's sentence
/// (`core/action.ts assertExactKeys`). This is the runtime half of `additionalProperties:false`,
/// which the generic tool `required` gate cannot enforce.
///
/// Returns the sentence as data (not a layer-specific error type) because the caller may be the
/// tool runtime (`ToolFailure::Rejected`) or the store host (`String`).
///
/// # Errors
///
/// The first undeclared key, named with the full allowed list.
pub fn assert_exact_keys(
    object: &Map<String, Value>,
    allowed: &[&str],
    context: &str,
) -> Result<(), String> {
    for key in object.keys() {
        if !allowed.contains(&key.as_str()) {
            return Err(format!(
                "{context} has unknown property \"{key}\". Allowed properties: {}.",
                allowed.join(", ")
            ));
        }
    }

    Ok(())
}

/// One option id (`core/action.ts` `optionId`, `:146-160`): trimmed, 1-32 UTF-16 code units
/// (`ACTION_OPTION_ID_MAX_CHARS`), grammar `/^[A-Za-z0-9_-]+$/`.
///
/// Shared by each option's `id` AND the top-level `recommended` reference, so the two cannot
/// diverge: TS routes both through `optionId(...)` (`action.ts:236`, `:246`), which is why a
/// 33-character `recommended` must be refused by the id-length rule before the membership test
/// (C4 - the reference test is `actionRequest.recommended is 33 characters; the maximum is 32.`).
///
/// # Errors
///
/// The id sentence, naming `field` (e.g. `actionRequest options[0].id`).
fn action_id(raw: Option<&Value>, field: &str) -> Result<String, String> {
    raw.and_then(Value::as_str)
        .map(str::trim)
        .filter(|id| {
            (1..=ACTION_OPTION_ID_MAX_CHARS).contains(&id.encode_utf16().count())
                && id.chars().all(|character| {
                    character.is_ascii_alphanumeric() || character == '_' || character == '-'
                })
        })
        .map(str::to_owned)
        .ok_or_else(|| {
            format!(
                "{field} must be a string of letters, digits, \"_\" or \"-\" (1-{ACTION_OPTION_ID_MAX_CHARS} characters)."
            )
        })
}

/// Validates ONE `{question, recommended, options}` object, shared by the legacy form
/// (`index: None`) and each batch entry (`index: Some(i)`, used only to name the offending
/// question in the error).
///
/// Mirrors every TS bound (`core/action.ts`, `ACTION_REQUEST_LIMITS`): question trimmed 1-4,000
/// UTF-16 code units, options 2-8, option id trimmed 1-32 matching `/^[A-Za-z0-9_-]+$/` and unique
/// within the question, label trimmed 1-120, description optional/trimmed/at most 500, and
/// `recommended` an offered id. Unknown keys are rejected at every level.
///
/// # Errors
///
/// The first violated rule, as the exact sentence the tool layer reports to the model.
pub fn validate_action_question(
    value: &Value,
    index: Option<usize>,
) -> Result<ActionQuestion, String> {
    let (context, question_field, recommended_field, options_field) = match index {
        None => (
            "actionRequest".to_owned(),
            "actionRequest question".to_owned(),
            "actionRequest recommended".to_owned(),
            "actionRequest options".to_owned(),
        ),
        Some(index) => (
            format!("actionRequest questions[{index}]"),
            format!("actionRequest questions[{index}].question"),
            format!("actionRequest questions[{index}].recommended"),
            format!("actionRequest questions[{index}].options"),
        ),
    };

    let Some(object) = value.as_object() else {
        return Err(format!("{context} must be an object."));
    };

    assert_exact_keys(object, &ACTION_QUESTION_KEYS, &context)?;

    // `trim()` first, then the UTF-16 length test: the TS parser measures `.length` on the
    // trimmed value, so the two gates agree on astral characters too.
    let question = object
        .get("question")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|question| {
            !question.is_empty()
                && question.encode_utf16().count() <= ACTION_QUESTION_MAX_CHARS
        })
        .ok_or_else(|| {
            format!(
                "{question_field} must be a non-blank string of at most {ACTION_QUESTION_MAX_CHARS} characters."
            )
        })?
        .to_owned();

    let recommended = action_id(object.get("recommended"), &recommended_field)?;

    let Some(entries) = object.get("options").and_then(Value::as_array) else {
        return Err(format!(
            "{options_field} must be an array of {ACTION_OPTIONS_MIN}-{ACTION_OPTIONS_MAX} options."
        ));
    };

    if entries.len() < ACTION_OPTIONS_MIN || entries.len() > ACTION_OPTIONS_MAX {
        return Err(format!(
            "{options_field} must hold between {ACTION_OPTIONS_MIN} and {ACTION_OPTIONS_MAX} entries; received {}.",
            entries.len()
        ));
    }

    let mut options: Vec<HarnessActionOption> = Vec::with_capacity(entries.len());
    let mut ids: Vec<String> = Vec::with_capacity(entries.len());

    for (position, entry) in entries.iter().enumerate() {
        let option_field = format!("{options_field}[{position}]");

        let Some(option) = entry.as_object() else {
            return Err(format!("{option_field} must be an object."));
        };

        assert_exact_keys(option, &["id", "label", "description"], &option_field)?;

        // The id grammar is the TS `/^[A-Za-z0-9_-]+$/` checked without a regex engine, plus the
        // 1-32 bound. Trimming happens before the grammar and uniqueness tests.
        let id = action_id(option.get("id"), &format!("{option_field}.id"))?;

        if ids.iter().any(|existing| existing == &id) {
            return Err(format!("{option_field}.id duplicates option id \"{id}\"."));
        }

        let label = option
            .get("label")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|label| {
                !label.is_empty()
                    && label.encode_utf16().count() <= ACTION_OPTION_LABEL_MAX_CHARS
            })
            .ok_or_else(|| {
                format!(
                    "{option_field}.label must be a non-empty string of at most {ACTION_OPTION_LABEL_MAX_CHARS} characters for \"{id}\"."
                )
            })?
            .to_owned();

        // Description is optional, but when present it must be a string (null is refused like the
        // TS parser refuses it), trimmed, and at most 500 characters. An all-whitespace description
        // is omitted rather than stored empty.
        let description = match option.get("description") {
            None => None,
            Some(raw) => {
                let Some(raw) = raw.as_str() else {
                    return Err(format!(
                        "{option_field}.description must be a string of at most {ACTION_OPTION_DESCRIPTION_MAX_CHARS} characters."
                    ));
                };
                let trimmed = raw.trim();
                if trimmed.encode_utf16().count() > ACTION_OPTION_DESCRIPTION_MAX_CHARS {
                    return Err(format!(
                        "{option_field}.description must be a string of at most {ACTION_OPTION_DESCRIPTION_MAX_CHARS} characters."
                    ));
                }
                if trimmed.is_empty() {
                    None
                } else {
                    Some(trimmed.to_owned())
                }
            }
        };

        ids.push(id.clone());
        options.push(HarnessActionOption {
            id,
            label,
            description,
        });
    }

    if !ids.iter().any(|id| id == &recommended) {
        return Err(format!(
            "{recommended_field} \"{recommended}\" is not one of the supplied option ids."
        ));
    }

    Ok(ActionQuestion {
        question,
        recommended,
        options,
    })
}

/// Validates one free-text answer (`core/action.ts validateActionChoice`'s custom arm) and returns
/// it trimmed.
///
/// This is the SHARED custom-answer gate: `api::actions::normalize_choice` (the HTTP door) and
/// `store::actions::Store::answer_action` (the in-process door) both call it, so the bound cannot
/// be skipped by entering through either one.
///
/// # Errors
///
/// The TS sentence for an over-long answer, or the store's existing empty-answer sentence.
pub fn validate_custom_action_text(text: &str) -> Result<String, String> {
    let trimmed = text.trim();

    if trimmed.is_empty() {
        return Err("A custom answer cannot be empty.".to_owned());
    }

    // `.length` in TS is UTF-16 code units; count those, not Rust chars.
    let length = trimmed.encode_utf16().count();
    if length > ACTION_CUSTOM_TEXT_MAX {
        return Err(format!(
            "actionRequest.choice.text is {length} characters; the maximum is {ACTION_CUSTOM_TEXT_MAX}."
        ));
    }

    Ok(trimmed.to_owned())
}

/// `core/action.ts parseActionRequest`: the host seam's parser for the legacy single form.
///
/// This used to be a THIRD, weaker validator (it checked only the question, the option count and
/// `recommended`). It now runs the SAME strict [`validate_action_question`] the model path runs:
/// unknown keys, id grammar/length, duplicate ids, label and description bounds are all enforced
/// here too.
///
/// The host envelope carries the runtime's own `allowCustom: true` flag
/// ([`ACTION_HOST_ENVELOPE_KEY`]); it is stripped before the exact-key check because free text is
/// always allowed and the value carries no information. Every other undeclared key - including a
/// submitted `requestId` - is rejected exactly as the model path rejects it.
///
/// # Errors
///
/// The shared validator's first violation, as a readable tool/host refusal.
pub fn parse_action_request(request: &Value) -> Result<HarnessActionRequest, String> {
    let Some(object) = request.as_object() else {
        return Err("actionRequest must be an object.".to_owned());
    };

    let mut body = object.clone();
    body.remove(ACTION_HOST_ENVELOPE_KEY);

    Ok(validate_action_question(&Value::Object(body), None)?.to_harness_request())
}
