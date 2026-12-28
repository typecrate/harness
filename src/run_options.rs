//! Persistence and propagation helpers for the optional per-task host carrier.
//!
//! The REST submit field is snake_case (`run_options`). `SessionTurn.extra` is the existing
//! camelCase extension bag, so its canonical key is `runOptions`; the snake_case reader alias keeps
//! hand-written/native documents interoperable without changing old records.

use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};

use serde_json::Value;

use crate::contract::RunOptions;
use crate::persistence::SessionTurn;

pub const EXTRA_RUN_OPTIONS: &str = "runOptions";
const EXTRA_RUN_OPTIONS_SNAKE: &str = "run_options";

/// Attaches an owned snapshot to a turn. Serialization is infallible for this DTO; a serialization
/// refusal is ignored rather than losing the accepted task after its durable write has begun.
pub fn attach(turn: &mut SessionTurn, options: Option<&RunOptions>) {
    let Some(options) = options else {
        return;
    };

    if let Ok(value) = serde_json::to_value(options) {
        turn.extra.insert(EXTRA_RUN_OPTIONS.to_owned(), value);
    }
}

/// Restores a run carrier from either extension spelling. Unknown/malformed extension data is
/// ignored so an older or hand-edited document still restores with default native behavior.
#[must_use]
pub fn from_turn(turn: &SessionTurn) -> Option<RunOptions> {
    turn.extra
        .get(EXTRA_RUN_OPTIONS)
        .or_else(|| turn.extra.get(EXTRA_RUN_OPTIONS_SNAKE))
        .and_then(|value| serde_json::from_value::<RunOptions>(value.clone()).ok())
}

/// Serializes a correlation object for callback envelopes while retaining the native run identity.
#[must_use]
pub fn correlation_value(
    options: Option<&RunOptions>,
    context: &crate::contract::RemoteRunContext,
) -> Value {
    let mut correlation = options
        .map(|options| serde_json::to_value(options.correlation()).unwrap_or(Value::Null))
        .and_then(|value| value.as_object().cloned())
        .unwrap_or_default();

    if let Some(owner) = options.and_then(|options| options.knowledge_owner.as_ref()) {
        correlation.insert("knowledge_owner".to_owned(), Value::String(owner.clone()));
    }
    if !context.session_id.is_empty() {
        correlation.insert(
            "session_id".to_owned(),
            Value::String(context.session_id.clone()),
        );
    }
    if !context.turn_id.is_empty() {
        correlation.insert("turn_id".to_owned(), Value::String(context.turn_id.clone()));
    }
    if !context.thread_id.is_empty() {
        correlation.insert(
            "thread_id".to_owned(),
            Value::String(context.thread_id.clone()),
        );
    }
    if !context.run_scope.is_empty() {
        correlation.insert(
            "run_scope".to_owned(),
            Value::String(context.run_scope.clone()),
        );
    }

    Value::Object(correlation)
}

// Steering channels predate run options and intentionally remain `UnboundedReceiver<String>` for
// source compatibility. This side carrier associates EVERY accepted steer with its exact text and
// position, including an explicit no-option entry. Duplicate prompts are queued in arrival order;
// each `None` vector element is an explicit optionless marker, while an absent vector element is a
// legacy channel item with no marker at all.
// The key is the session, thread, and exact prompt; each queue entry is one accepted steer's
// optional immutable run snapshot, including an explicit optionless marker.
type SteerOptionsKey = (String, String, String);
type SteerOptionsQueue = Vec<Option<RunOptions>>;
type SteerOptionsRegistry = HashMap<SteerOptionsKey, SteerOptionsQueue>;

static STEER_OPTIONS: LazyLock<Mutex<SteerOptionsRegistry>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// Registers one accepted steer, including the optionless case. Registration happens BEFORE the
/// channel send so a fast receiver can never drain the text before its snapshot marker exists.
pub fn register_steer(
    session_id: &str,
    thread_id: &str,
    prompt: &str,
    options: Option<&RunOptions>,
) {
    let key = (
        session_id.to_owned(),
        thread_id.to_owned(),
        prompt.to_owned(),
    );
    STEER_OPTIONS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .entry(key)
        .or_default()
        .push(options.cloned());
}

/// Compatibility wrapper for option-bearing callers. New steer paths use [`register_steer`] so an
/// optionless submission also gets a FIFO marker and cannot inherit a later identical text's snapshot.
pub fn register_steer_options(
    session_id: &str,
    thread_id: &str,
    prompt: &str,
    options: &RunOptions,
) {
    register_steer(session_id, thread_id, prompt, Some(options));
}

/// Removes the most recently registered marker for one text. A failed channel send has not released
/// that text to a receiver, so rolling back the tail entry is exact even when earlier identical
/// prompts are still queued.
pub fn remove_steer_options(session_id: &str, thread_id: &str, prompt: &str) {
    let key = (
        session_id.to_owned(),
        thread_id.to_owned(),
        prompt.to_owned(),
    );
    let mut registry = STEER_OPTIONS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(values) = registry.get_mut(&key) {
        // The failed send did not release a marker, so discard the tail registration (including an
        // explicit `None` marker) and remove the empty key.
        values.pop();
        if values.is_empty() {
            registry.remove(&key);
        }
    }
}

/// Takes one marker in FIFO order. `Some(snapshot)` is an option-bearing steer (including
/// `RunOptions::default()`); `None` is either a registered optionless steer or a legacy item with no
/// marker. In both cases the marker is consumed, which is what prevents a later identical text's
/// snapshot from leaking onto an earlier submission.
#[must_use]
pub fn take_steer_options(session_id: &str, thread_id: &str, prompt: &str) -> Option<RunOptions> {
    let key = (
        session_id.to_owned(),
        thread_id.to_owned(),
        prompt.to_owned(),
    );
    let mut registry = STEER_OPTIONS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let options = registry.get_mut(&key).and_then(|values| {
        if values.is_empty() {
            None
        } else {
            Some(values.remove(0))
        }
    });
    if registry.get(&key).is_some_and(Vec::is_empty) {
        registry.remove(&key);
    }
    options.flatten()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contract::ToolDecl;
    use serde_json::json;

    #[test]
    fn optional_dto_and_full_snapshot_round_trip() {
        let legacy: RunOptions = serde_json::from_value(json!({})).expect("empty options default");
        assert_eq!(legacy, RunOptions::default());
        assert!(legacy.allow_native_controls);
        assert!(
            serde_json::to_value(RunOptions::default())
                .expect("default options serialize")
                .get("allow_native_controls")
                .is_none(),
            "the true default keeps the legacy wire shape"
        );

        let options = RunOptions {
            run: Some("run-7".to_owned()),
            lease: Some("lease-7".to_owned()),
            story: Some("story-3".to_owned()),
            phase: Some("critic".to_owned()),
            brief: Some("revise the outline".to_owned()),
            role: Some("editor".to_owned()),
            parent_lease: Some("parent-2".to_owned()),
            remote_tools: (0..57)
                .map(|index| ToolDecl {
                    name: format!("story_tool_{index}"),
                    description: format!("declaration {index}"),
                    parameters: Some(json!({"type":"object"})),
                })
                .collect(),
            allowed_tools: Some(vec!["story_tool_0".to_owned()]),
            allow_native_controls: false,
            suppress_tool_request: true,
            knowledge_owner: Some("storyline:story-3".to_owned()),
        };

        let encoded = serde_json::to_value(&options).expect("run options serialize");
        assert_eq!(encoded["remote_tools"].as_array().map(Vec::len), Some(57));
        assert_eq!(encoded["parent_lease"], json!("parent-2"));
        assert_eq!(encoded["allow_native_controls"], json!(false));
        assert_eq!(encoded["suppress_tool_request"], json!(true));
        assert_eq!(
            serde_json::from_value::<RunOptions>(encoded).expect("round trip"),
            options
        );
    }

    #[test]
    fn optionless_steers_consume_their_own_fifo_marker() {
        let session = format!("steer-fifo-{}", std::process::id());
        let thread = "thread-1";
        let prompt = "same-text";
        let options = RunOptions {
            run: Some("second".to_owned()),
            ..RunOptions::default()
        };

        register_steer(&session, thread, prompt, None);
        register_steer(&session, thread, prompt, Some(&options));
        assert_eq!(take_steer_options(&session, thread, prompt), None);
        assert_eq!(take_steer_options(&session, thread, prompt), Some(options));
        assert_eq!(take_steer_options(&session, thread, prompt), None);
    }

    #[test]
    fn a_failed_send_rolls_back_only_its_own_marker() {
        let session = format!("steer-rollback-{}", std::process::id());
        let thread = "thread-1";
        let prompt = "same-text";
        let options = RunOptions {
            run: Some("accepted".to_owned()),
            ..RunOptions::default()
        };

        register_steer(&session, thread, prompt, None);
        remove_steer_options(&session, thread, prompt);
        register_steer(&session, thread, prompt, Some(&options));
        assert_eq!(take_steer_options(&session, thread, prompt), Some(options));
        assert_eq!(take_steer_options(&session, thread, prompt), None);
    }

    #[test]
    fn turn_extra_round_trip_accepts_both_spellings() {
        let options = RunOptions {
            run: Some("run-1".to_owned()),
            ..RunOptions::default()
        };
        let mut turn = SessionTurn::default();
        attach(&mut turn, Some(&options));
        assert!(turn.extra.contains_key(EXTRA_RUN_OPTIONS));
        assert_eq!(from_turn(&turn), Some(options.clone()));

        let value = turn
            .extra
            .remove(EXTRA_RUN_OPTIONS)
            .expect("attached value");
        turn.extra.insert(EXTRA_RUN_OPTIONS_SNAKE.to_owned(), value);
        assert_eq!(from_turn(&turn), Some(options));
    }
}
