//! Shared argument readers for the validated browser gap fixes (#2/#3/#4/#11).
//! The public modifier vocabulary is identical to userPress; this module prevents clickAt and
//! userClick from drifting to a second spelling or accidentally reusing the mouse `buttons` mask.

use serde_json::Value;

use crate::tools::browser::KeyModifiers;

/// Exact public modifier vocabulary, in stable catalogue order.
pub const MODIFIERS: [&str; 4] = ["ctrl", "shift", "alt", "meta"];

/// Read repetition-idempotent ctrl/shift/alt/meta bits. Omission is the all-false default;
/// unknown and non-string entries are refused rather than silently discarded.
pub(crate) fn read_modifiers(label: &str, value: Option<&Value>) -> Result<KeyModifiers, String> {
    let Some(value) = value else {
        return Ok(KeyModifiers::default());
    };
    let array_error = || {
        format!("{label} \"modifiers\" must be an array containing only ctrl, shift, alt, or meta.")
    };
    let entries = value.as_array().ok_or_else(array_error)?;
    let mut modifiers = KeyModifiers::default();
    for entry in entries {
        let modifier = entry.as_str().ok_or_else(array_error)?;
        match modifier {
            "ctrl" => modifiers.ctrl = true,
            "shift" => modifiers.shift = true,
            "alt" => modifiers.alt = true,
            "meta" => modifiers.meta = true,
            _ => {
                return Err(format!(
                    "{label} \"modifiers\" must contain only: {}.",
                    MODIFIERS.join(", ")
                ));
            }
        }
    }
    Ok(modifiers)
}
