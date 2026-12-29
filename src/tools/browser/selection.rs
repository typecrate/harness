//! Native `<select>` selection (gap #2): bounded values-only requests and the strict,
//! frame-aware script used by the Chromium interaction handle. The script resolves every
//! requested option before changing any option, then emits exactly one bubbling `input` and
//! one bubbling `change` event after the synchronous mutation.

use std::collections::HashSet;

use serde_json::{Value, json};

use super::EngineError;
use super::actionability::selector_resolver_prefix;

/// Maximum requested option values in one selectOption call.
pub const SELECT_OPTION_VALUES_MAX: usize = 16;
/// Maximum characters in one requested option value, matching the bounded text input doors.
pub const SELECT_OPTION_VALUE_CHARS_MAX: usize = 4_096;

/// Public-ready native-select arguments. Selection is by OPTION VALUE only; labels are
/// deliberately not part of this first API.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SelectOptionSpec {
    /// Strict CSS selector, including optional same-origin `>>` frame segments.
    pub selector: String,
    /// Requested option values, in request order.
    pub values: Vec<String>,
}

impl SelectOptionSpec {
    /// Validate the complete request before Chromium evaluates the mutation script.
    pub fn validate(&self) -> Result<(), EngineError> {
        if !(1..=SELECT_OPTION_VALUES_MAX).contains(&self.values.len()) {
            return Err(EngineError::new(format!(
                "browser selectOption \"values\" must contain between 1 and {SELECT_OPTION_VALUES_MAX} option values; received {}.",
                self.values.len()
            )));
        }

        let mut seen = HashSet::with_capacity(self.values.len());
        for (index, value) in self.values.iter().enumerate() {
            let chars = value.chars().count();
            if chars > SELECT_OPTION_VALUE_CHARS_MAX {
                return Err(EngineError::new(format!(
                    "browser selectOption option value at index {index} must be at most {SELECT_OPTION_VALUE_CHARS_MAX} characters; received {chars}."
                )));
            }
            if !seen.insert(value.as_str()) {
                return Err(EngineError::new(format!(
                    "browser selectOption contains duplicate requested value {value:?}; each value may appear once."
                )));
            }
        }
        Ok(())
    }
}

/// Build the strict selector-resolution and atomic native-select mutation script.
///
/// `selector_resolver_prefix` supplies the same absent/multiple/cross-origin-frame behavior as
/// click, hover, drag, and focus. All requested values are matched and checked for duplicates,
/// ambiguity, and disabled state before the first `selected` assignment. Single-select cardinality
/// is checked before mutation as well. The two events are dispatched only after every option's
/// selected state has been updated.
#[must_use]
pub fn select_option_script(spec: &SelectOptionSpec) -> String {
    let mut script = selector_resolver_prefix(&spec.selector);
    script.push_str("    const requestedValues = ");
    script.push_str(&json!(spec.values).to_string());
    script.push_str(";\n");
    script.push_str(
        r#"    const resolved = resolve();
    if (resolved.status !== 'ready') return resolved;

    const select = resolved.el;
    if (!(select instanceof resolved.win.HTMLSelectElement)) {
        return { status: 'error', reason: 'not-select' };
    }
    if (select.disabled) return { status: 'error', reason: 'select-disabled' };

    const requested = new Set();
    for (const value of requestedValues) {
        if (requested.has(value)) {
            return { status: 'error', reason: 'duplicate-value', value };
        }
        requested.add(value);
    }
    if (!select.multiple && requestedValues.length !== 1) {
        return {
            status: 'error',
            reason: 'single-value-count',
            count: requestedValues.length
        };
    }

    // Resolve and validate the complete request before the first selected-state mutation.
    const matches = [];
    for (const value of requestedValues) {
        const options = Array.from(select.options).filter(option => option.value === value);
        if (options.length === 0) return { status: 'error', reason: 'missing-value', value };
        if (options.length !== 1) {
            return { status: 'error', reason: 'ambiguous-value', value, count: options.length };
        }
        const option = options[0];
        const groupDisabled = option.parentElement && option.parentElement.tagName === 'OPTGROUP'
            ? option.parentElement.disabled
            : false;
        if (option.disabled || groupDisabled) {
            return { status: 'error', reason: 'disabled-option', value };
        }
        matches.push(option);
    }

    const chosen = new Set(matches);
    for (const option of select.options) option.selected = chosen.has(option);
    select.dispatchEvent(new resolved.win.Event('input', { bubbles: true }));
    select.dispatchEvent(new resolved.win.Event('change', { bubbles: true }));
    return { status: 'ready', selected: requestedValues, inputEvents: 1, changeEvents: 1 };
})()"#,
    );
    script
}

/// Convert a selection-script refusal into a clear model-facing engine error.
pub(crate) fn selection_error(selector: &str, value: &Value) -> EngineError {
    let reason = value
        .get("reason")
        .and_then(Value::as_str)
        .unwrap_or("invalid-response");
    let requested = value.get("value").and_then(Value::as_str).unwrap_or("");
    let message = match reason {
        "not-select" => format!(
            "browser selectOption selector {selector:?} must match an HTMLSelectElement; a different element was resolved."
        ),
        "select-disabled" => format!(
            "browser selectOption selector {selector:?} must match an enabled HTMLSelectElement; the select is disabled."
        ),
        "duplicate-value" => format!(
            "browser selectOption contains duplicate requested value {requested:?}; each value may appear once."
        ),
        "single-value-count" => {
            let count = value.get("count").and_then(Value::as_u64).unwrap_or(0);
            format!(
                "browser selectOption requires exactly one value for a single-select; received {count}."
            )
        }
        "missing-value" => format!(
            "browser selectOption could not find option value {requested:?}; no selection was changed."
        ),
        "ambiguous-value" => format!(
            "browser selectOption option value {requested:?} is ambiguous; no selection was changed."
        ),
        "disabled-option" => format!(
            "browser selectOption option value {requested:?} is disabled; no selection was changed."
        ),
        _ => format!(
            "browser selectOption selector {selector:?} returned an invalid selection response."
        ),
    };
    EngineError::new(message)
}
