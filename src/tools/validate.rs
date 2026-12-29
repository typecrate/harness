//! The narrow, DECLARED-schema gate for the two management entries (`toolList`/`toolManage`).
//!
//! WHY THIS EXISTS (T15-F4)
//! ------------------------
//! Dispatch has always clamped a directly supplied cursor (`inspect::page_cursor` floors a float
//! and clamps a negative offset) because that is the reference's DIRECT-CALLER rule. The model path
//! is different: underload validates the advertised JSON Schema first, so `{offset: -1, limit: 2.5,
//! fields: "names"}` is a rejection, not "the nearest legal page". This module is that gate for the
//! two entries whose schemas this crate advertises and whose bodies actually run.
//!
//! SCOPE, STATED DELIBERATELY
//! --------------------------
//! This is NOT a crate-wide JSON-Schema implementation and must not become one. It enforces the
//! keywords the management schemas actually declare:
//!
//!   * top-level `type: "object"`, `required`, `properties`, `additionalProperties: false`;
//!   * each property's `type` (`integer` follows `Number.isInteger`: a finite JSON number with a
//!     zero fraction, so `2.0` and `1e2` qualify while `2.5` does not; never a string or bool),
//!     `enum`, `minimum`, `maximum`, `minLength`/`maxLength`, `minItems`/`maxItems`;
//!   * nested `items` object schemas with their own `required`/`properties`/
//!     `additionalProperties` (the `dependencies: [{path, text}]` member).
//!
//! Every other entry keeps the dispatch rule it already had (`missing_required` only): widening this
//! gate would turn a small correction into a schema engine.
//!
//! DEFAULTS ARE FOR OMITTED FIELDS ONLY
//! ------------------------------------
//! A refusal returns `ToolFailure::Rejected`, so the call reports no duration - the same
//! "never executed" class underload gives an AJV rejection. A body's own fallback (the page's
//! default limit, the window's default size) is reached only when the property is ABSENT; a supplied
//! value that fails a declared bound never becomes a clamped approximation.

use serde_json::{Map, Value};

use crate::tools::catalogue::Entry;
use crate::tools::result;

/// Validate one call against its catalogue entry's declared schema.
///
/// # Errors
///
/// The model-facing schema sentence naming the first offending property. The caller maps it to
/// [`crate::tools::result::ToolFailure::Rejected`] so no duration is reported.
pub fn against_entry(entry: &Entry, arguments: &Value) -> Result<(), String> {
    let schema: Value = serde_json::from_str(entry.parameters_json).map_err(|error| {
        // A generated row that failed to parse is a build bug, and `parse_schema` in
        // `tools/mod.rs` already panics on it. Returning a refusal here keeps this helper total
        // without hiding the bug behind a silent pass.
        format!(
            "Tool \"{}\" has no readable schema in this build: {error}",
            entry.name
        )
    })?;

    let empty = Map::new();
    let object = match arguments {
        Value::Null => &empty,
        Value::Object(object) => object,
        other => {
            return Err(schema_error(
                entry.name,
                format!(
                    "arguments must be a JSON object (got {})",
                    result::type_of(other)
                ),
            ));
        }
    };

    // THE RESERVED PER-CALL `async` SWITCH (T21-A1). The reference strips this top-level key
    // before schema validation so `additionalProperties: false` cannot reject a legal call;
    // `toolOwnsAsyncParameter` is the carve-out for a tool whose own schema declares it. A
    // non-boolean value is the reference's readable type refusal, not an "unknown property".
    let stripped;
    let object = if tool_owns_async(&schema) || !object.contains_key(ASYNC_PARAMETER_KEY) {
        object
    } else {
        stripped = strip_reserved_async(entry.name, object)?;
        &stripped
    };

    check_object(entry.name, "", &schema, object)
}

/// The reserved switch's one spelling (`core/tool.ts` `TOOL_ASYNC_PARAMETER_KEY`).
const ASYNC_PARAMETER_KEY: &str = "async";

/// Whether the tool's OWN schema declares `async`, in which case the key is the tool's argument and
/// is never stripped (`core/tool.ts` `toolOwnsAsyncParameter`).
fn tool_owns_async(schema: &Value) -> bool {
    schema
        .get("properties")
        .and_then(Value::as_object)
        .is_some_and(|properties| properties.contains_key(ASYNC_PARAMETER_KEY))
}

/// Removes the reserved switch from a shallow copy, applying the reference's one type gate: a
/// supplied `async` MUST be a boolean; `null`, a number and a string are readable refusals.
///
/// `pub(super)` because `tools/mod.rs`'s two-form `actionRequest` validator calls it too: `async`
/// is a CALL-LEVEL switch (`core/tool.ts`), not an action argument, so it must be stripped before
/// that validator's exact-key check. The Rust runtime has no background tool-call mode, so the
/// value is accepted and ignored there - the point is only that a TS-legal call is not rejected as
/// an unknown argument.
pub(super) fn strip_reserved_async(
    tool: &str,
    object: &Map<String, Value>,
) -> Result<Map<String, Value>, String> {
    if let Some(value) = object.get(ASYNC_PARAMETER_KEY)
        && !value.is_boolean()
    {
        return Err(schema_error(
            tool,
            format!(
                "property \"{ASYNC_PARAMETER_KEY}\" must be a boolean (true for async, false for sync); received {}",
                preview(value)
            ),
        ));
    }

    let mut stripped = object.clone();
    stripped.remove(ASYNC_PARAMETER_KEY);

    Ok(stripped)
}

/// Evaluate the small required-key/property subset used by catalogue `if`/`then` guards.
/// This is deliberately not a general JSON-Schema evaluator; unsupported keywords are ignored
/// just as they were before the browser action guards were added.
fn matches_guard(schema: &Value, object: &Map<String, Value>) -> bool {
    if let Some(required) = schema.get("required").and_then(Value::as_array)
        && required
            .iter()
            .filter_map(Value::as_str)
            .any(|key| object.get(key).is_none_or(Value::is_null))
    {
        return false;
    }
    if let Some(properties) = schema.get("properties").and_then(Value::as_object) {
        for (key, guard) in properties {
            let Some(value) = object.get(key) else {
                continue;
            };
            if let Some(cases) = guard.get("enum").and_then(Value::as_array)
                && !cases.contains(value)
            {
                return false;
            }
        }
    }
    true
}

/// One object node: required members, declared properties, then the closed-object rule.
fn check_object(
    tool: &str,
    prefix: &str,
    schema: &Value,
    object: &Map<String, Value>,
) -> Result<(), String> {
    let properties = schema.get("properties").and_then(Value::as_object);

    if let Some(required) = schema.get("required").and_then(Value::as_array) {
        for key in required.iter().filter_map(Value::as_str) {
            // `null` is treated as absent, matching dispatch's `missing_required` rule and the
            // reference's one-property schema projection (a null carries no value).
            if object.get(key).is_none_or(Value::is_null) {
                return Err(schema_error(
                    tool,
                    format!("missing required property \"{}\"", join(prefix, key)),
                ));
            }
        }
    }

    if let Some(properties) = properties {
        for (key, property_schema) in properties {
            if let Some(value) = object.get(key) {
                check_value(tool, &join(prefix, key), property_schema, value)?;
            }
        }
    }

    // `additionalProperties` absent means the JSON-Schema default (allowed). Only an explicit
    // `false` closes the object, which is what both management schemas declare.
    if schema.get("additionalProperties") == Some(&Value::Bool(false)) {
        for key in object.keys() {
            if properties.is_none_or(|declared| !declared.contains_key(key)) {
                return Err(schema_error(
                    tool,
                    format!("unknown property \"{}\"", join(prefix, key)),
                ));
            }
        }
    }

    // Catalogue guards are intentionally limited to required-key alternatives and action-based
    // if/then blocks. The body still owns the full per-action argument policy; this adds the
    // schema-level refusal needed by direct callers without turning validate.rs into a full AJV.
    if let Some(guards) = schema.get("allOf").and_then(Value::as_array) {
        for guard in guards {
            if let Some(alternatives) = guard.get("oneOf").and_then(Value::as_array) {
                let matches = alternatives
                    .iter()
                    .filter(|alternative| matches_guard(alternative, object))
                    .count();
                if matches != 1 {
                    return Err(schema_error(
                        tool,
                        "arguments must match exactly one required alternative".to_string(),
                    ));
                }
            }
            if let Some(condition) = guard.get("if")
                && matches_guard(condition, object)
                && let Some(then) = guard.get("then")
            {
                check_object(tool, prefix, then, object)?;
            }
        }
    }

    Ok(())
}

/// One value against its declared property schema.
fn check_value(tool: &str, path: &str, schema: &Value, value: &Value) -> Result<(), String> {
    if let Some(kind) = schema.get("type").and_then(Value::as_str)
        && !matches_type(kind, value)
    {
        return Err(schema_error(
            tool,
            format!(
                "property \"{path}\" must be {} {kind} (got {})",
                article(kind),
                preview(value)
            ),
        ));
    }

    if let Some(options) = schema.get("enum").and_then(Value::as_array)
        && !options.iter().any(|option| option == value)
    {
        let allowed = options
            .iter()
            .map(Value::to_string)
            .collect::<Vec<_>>()
            .join(", ");

        return Err(schema_error(
            tool,
            format!(
                "property \"{path}\" must be one of {allowed} (got {})",
                preview(value)
            ),
        ));
    }

    if let Some(number) = value.as_f64() {
        // Range checks are EXACT for an integer property (T21-A2): the value is held as an i128
        // when serde parsed an integer, so a `u64::MAX`/`i64::MIN` cannot be rounded through an
        // f64 before it is compared with the schema's bound. Floats stay f64 (the only type their
        // JSON number carries), and a non-integer property keeps the ordinary numeric comparison.
        let integral = (schema.get("type").and_then(Value::as_str) == Some("integer"))
            .then(|| as_integral(value))
            .flatten();

        if let Some(minimum) = schema.get("minimum").and_then(Value::as_f64)
            && integral.map_or(number < minimum, |held| integral_below(held, minimum))
        {
            return Err(schema_error(
                tool,
                format!(
                    "property \"{path}\" must be at least {} (got {})",
                    number_text(minimum),
                    preview(value)
                ),
            ));
        }

        if let Some(maximum) = schema.get("maximum").and_then(Value::as_f64)
            && integral.map_or(number > maximum, |held| integral_above(held, maximum))
        {
            return Err(schema_error(
                tool,
                format!(
                    "property \"{path}\" must be at most {} (got {})",
                    number_text(maximum),
                    preview(value)
                ),
            ));
        }
    }

    if let Some(text) = value.as_str() {
        let length = text.chars().count();

        if let Some(minimum) = schema.get("minLength").and_then(Value::as_u64)
            && (length as u64) < minimum
        {
            return Err(schema_error(
                tool,
                format!("property \"{path}\" must be at least {minimum} characters long"),
            ));
        }

        if let Some(maximum) = schema.get("maxLength").and_then(Value::as_u64)
            && (length as u64) > maximum
        {
            return Err(schema_error(
                tool,
                format!("property \"{path}\" must be at most {maximum} characters long"),
            ));
        }
    }

    if let Value::Object(object) = value {
        return check_object(tool, path, schema, object);
    }

    if let Value::Array(items) = value {
        if let Some(minimum) = schema.get("minItems").and_then(Value::as_u64)
            && (items.len() as u64) < minimum
        {
            return Err(schema_error(
                tool,
                format!("property \"{path}\" must carry at least {minimum} items"),
            ));
        }

        if let Some(maximum) = schema.get("maxItems").and_then(Value::as_u64)
            && (items.len() as u64) > maximum
        {
            return Err(schema_error(
                tool,
                format!("property \"{path}\" must carry at most {maximum} items"),
            ));
        }

        if let Some(item_schema) = schema.get("items") {
            for (index, item) in items.iter().enumerate() {
                check_value(tool, &format!("{path}[{index}]"), item_schema, item)?;
            }
        }
    }

    Ok(())
}

/// Whether a JSON value has the schema's declared type.
fn matches_type(kind: &str, value: &Value) -> bool {
    match kind {
        "object" => value.is_object(),
        "array" => value.is_array(),
        "string" => value.is_string(),
        "boolean" => value.is_boolean(),
        // Number.isInteger semantics (T21-A2), not serde's representation: `2.0`, `0.0`, `1e2`
        // and `-0.0` are integers exactly as they are in JavaScript; `2.5` is not. A non-finite
        // f64 (serde can only produce one from an out-of-range exponent on a tolerant parse) is
        // not an integer either - `Number.isInteger(Infinity)` is false.
        "integer" => as_integral(value).is_some(),
        "number" => value.is_number(),
        "null" => value.is_null(),
        // An unknown type keyword is not something this gate can honestly enforce; the generated
        // schemas only use the seven JSON types above.
        _ => true,
    }
}

/// An integer-valued JSON number, held without a lossy cast.
#[derive(Clone, Copy, Debug)]
enum Integral {
    /// serde parsed the literal as i64/u64; i128 holds either exactly.
    Int(i128),
    /// An integral FLOAT (`2.0`, `1e2`, `-0.0`); f64 is the precision its JSON literal carried.
    Float(f64),
}

/// `Number.isInteger`: finite and zero-fractional.
fn as_integral(value: &Value) -> Option<Integral> {
    let number = value.as_f64()?;

    if !number.is_finite() || number.fract() != 0.0 {
        return None;
    }

    if let Some(integer) = value.as_i64() {
        return Some(Integral::Int(i128::from(integer)));
    }

    if let Some(integer) = value.as_u64() {
        return Some(Integral::Int(i128::from(integer)));
    }

    Some(Integral::Float(number))
}

/// `held < bound`, exactly for an i128-backed integer against an integer bound.
fn integral_below(held: Integral, bound: f64) -> bool {
    match held {
        Integral::Float(number) => number < bound,
        Integral::Int(integer) => compare_to_bound(integer, bound).is_lt(),
    }
}

/// `held > bound`, exactly for an i128-backed integer against an integer bound.
fn integral_above(held: Integral, bound: f64) -> bool {
    match held {
        Integral::Float(number) => number > bound,
        Integral::Int(integer) => compare_to_bound(integer, bound).is_gt(),
    }
}

/// Compare an exact i128 with a schema bound. Schemas in this crate state small integers, but the
/// comparison stays correct for a hand-written bound: an integral bound is converted to i128 only
/// after a range check (a float-to-int cast saturates instead of overflowing), and a fractional
/// bound is compared through its floor/ceiling so no value is rounded into (or out of) range.
fn compare_to_bound(integer: i128, bound: f64) -> std::cmp::Ordering {
    use std::cmp::Ordering;

    if bound.is_nan() {
        return Ordering::Greater;
    }

    if bound.fract() == 0.0 {
        // `i128::MAX as f64` rounds UP to 2^127, which no i128 reaches, so every integer is below a
        // bound at or past it. (An equality carve-out would wrongly claim `i128::MAX == 2^127`.)
        if bound >= i128::MAX as f64 {
            return Ordering::Less;
        }

        // `i128::MIN as f64` is exactly -2^127, so a bound at it casts back to `i128::MIN` with no
        // rounding in either direction.
        if bound < i128::MIN as f64 {
            return Ordering::Greater;
        }

        return integer.cmp(&(bound as i128));
    }

    // bound is fractional: integer < bound iff integer <= floor(bound); integer > bound iff
    // integer > floor(bound). Both floors are range-checked before the cast.
    let floor = bound.floor();

    if floor >= i128::MAX as f64 {
        return Ordering::Less;
    }

    if floor < i128::MIN as f64 {
        return Ordering::Greater;
    }

    let floor = floor as i128;

    // A fractional bound: equality with the floor is still BELOW the bound (`1 < 1.5`), so an
    // Equal comparison is reported as Less for the two predicates above.
    match integer.cmp(&floor) {
        Ordering::Equal => Ordering::Less,
        other => other,
    }
}

/// The article a type name takes in the refusal sentence.
fn article(kind: &str) -> &'static str {
    match kind {
        "object" | "array" | "integer" => "an",
        _ => "a",
    }
}

/// The model-facing sentence every refusal shares.
fn schema_error(tool: &str, detail: String) -> String {
    format!("Tool \"{tool}\" received arguments that do not match its schema: {detail}.")
}

/// `prefix.key`, or `key` at the top level.
fn join(prefix: &str, key: &str) -> String {
    if prefix.is_empty() {
        key.to_owned()
    } else {
        format!("{prefix}.{key}")
    }
}

/// A bounded rendering of the offending value, so a huge string cannot bloat the refusal.
fn preview(value: &Value) -> String {
    let text = value.to_string();

    if text.chars().count() <= 60 {
        return text;
    }

    let mut shortened: String = text.chars().take(60).collect();
    shortened.push('…');
    shortened
}

/// A schema bound rendered without a trailing `.0`.
fn number_text(number: f64) -> String {
    if number.fract() == 0.0 {
        format!("{}", number as i64)
    } else {
        format!("{number}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contract::ToolVisibility;
    use crate::tools::catalogue::Group;

    /// One fabricated entry: the gate reads only `parameters_json` and the name.
    fn entry(name: &'static str, parameters_json: &'static str) -> Entry {
        Entry {
            name,
            group: Group::Core,
            description: "test row",
            tags: &[],
            visibility: ToolVisibility::Core,
            session_bound: false,
            parameters_json,
            source: "test",
        }
    }

    /// A tool whose OWN schema declares async keeps it; the reserved switch only applies where the
    /// tool does not own the key (T21-A1).
    #[test]
    fn a_declared_async_property_is_the_tools_argument_not_the_reserved_switch() {
        let owned = entry(
            "toolAsyncOwned",
            r#"{"type":"object","properties":{"async":{"type":"boolean"}},"required":["async"],"additionalProperties":false}"#,
        );

        assert_eq!(
            against_entry(&owned, &serde_json::json!({ "async": true })),
            Ok(())
        );
        assert_eq!(
            against_entry(&owned, &serde_json::json!({ "async": "true" })).unwrap_err(),
            "Tool \"toolAsyncOwned\" received arguments that do not match its schema: property \"async\" must be a boolean (got \"true\")."
        );

        let reserved = entry(
            "toolReservedAsync",
            r#"{"type":"object","properties":{},"additionalProperties":false}"#,
        );

        assert_eq!(
            against_entry(&reserved, &serde_json::json!({ "async": false })),
            Ok(())
        );
        assert_eq!(
            against_entry(&reserved, &serde_json::json!({ "async": null })).unwrap_err(),
            "Tool \"toolReservedAsync\" received arguments that do not match its schema: property \
             \"async\" must be a boolean (true for async, false for sync); received null."
        );
    }

    /// `Number.isInteger` semantics, including the values serde stores as floats.
    #[test]
    fn integer_type_accepts_zero_fraction_numbers_and_rejects_fractional_ones() {
        for integral in [
            serde_json::json!(0),
            serde_json::json!(0.0),
            serde_json::json!(-0.0),
            serde_json::json!(2.0),
            serde_json::json!(1e2),
            serde_json::json!(u64::MAX),
            serde_json::json!(i64::MIN),
        ] {
            assert!(
                matches_type("integer", &integral),
                "{integral} is an integer"
            );
        }

        for fractional in [serde_json::json!(2.5), serde_json::json!("2")] {
            assert!(
                !matches_type("integer", &fractional),
                "{fractional} is not an integer"
            );
        }
    }

    /// The range comparison holds an integral value as i128, so neither u64::MAX nor i64::MIN is
    /// rounded through an f64 before it meets a small schema bound.
    #[test]
    fn integer_ranges_compare_without_a_lossy_cast() {
        assert!(integral_above(
            Integral::Int(i128::from(u64::MAX)),
            65_536.0
        ));
        assert!(!integral_below(
            Integral::Int(i128::from(u64::MAX)),
            65_536.0
        ));
        assert!(integral_below(Integral::Int(i128::from(i64::MIN)), 0.0));
        assert!(!integral_above(Integral::Int(i128::from(i64::MIN)), 0.0));
        assert!(integral_below(Integral::Int(1), 1.5));
        assert!(integral_above(Integral::Int(2), 1.5));
        assert!(!integral_above(Integral::Int(1), 1.5));

        // The i128 edges compare exactly: `i128::MAX as f64` is 2^127 (one past every i128), and
        // `i128::MIN as f64` is exactly -2^127.
        assert!(integral_below(Integral::Int(i128::MAX), i128::MAX as f64));
        assert!(!integral_above(Integral::Int(i128::MAX), i128::MAX as f64));
        assert!(!integral_above(Integral::Int(i128::MIN), i128::MIN as f64));
        assert!(!integral_below(Integral::Int(i128::MIN), i128::MIN as f64));
    }
}
