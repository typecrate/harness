//! The actionability helper (E): wait-then-act for `userClick`/`userType`, hand-built
//! because chromiumoxide has no built-in element wait. It mirrors Playwright's locator
//! actionability "enough" — visible (non-empty bounding box, not `visibility:hidden`),
//! enabled, hit-target via `document.elementFromPoint` — with a timeout and bounded
//! retries, and it reshapes the two failures TS reshapes (`instances.ts:143-195`) into
//! the SAME sentences: strict-mode "matched N elements" and the timeout naming the
//! EFFECTIVE deadline.
//!
//! The pieces are separated so W4 can compose the sentences with its own tool label and
//! browser id: [`poll_actionability`] answers a status, and [`strict_mode_sentence`] /
//! [`actionability_timeout_sentence`] are pure string builders pinned by tests.

use std::time::{Duration, Instant};

use futures_util::future::BoxFuture;
use serde_json::{Value, json};

/// What the poll concluded about the selector's first match.
#[derive(Debug, Clone, PartialEq)]
pub enum ActionabilityStatus {
    /// Nothing matched yet (keep polling).
    Absent,
    /// The selector matched several elements — Playwright's strict-mode violation.
    Multiple {
        /// The match count when the page reported one.
        count: Option<usize>,
    },
    /// The first match is actionable; the point is its hit-target centre.
    Ready { x: f64, y: f64 },
    /// The first match exists but is not actionable YET (keep polling); the reason is
    /// diagnostic only.
    Waiting { reason: String },
}

/// Classify one evaluation answer (pure; the JS side answers the same shape).
#[must_use]
pub fn classify_actionability(value: &Value) -> ActionabilityStatus {
    let status = value.get("status").and_then(Value::as_str).unwrap_or("");

    match status {
        "absent" => ActionabilityStatus::Absent,
        "multiple" => ActionabilityStatus::Multiple {
            count: value
                .get("count")
                .and_then(Value::as_u64)
                .map(|count| count as usize),
        },
        "ready" => ActionabilityStatus::Ready {
            x: value.get("x").and_then(Value::as_f64).unwrap_or(0.0),
            y: value.get("y").and_then(Value::as_f64).unwrap_or(0.0),
        },
        reason => ActionabilityStatus::Waiting {
            reason: value
                .get("reason")
                .and_then(Value::as_str)
                .unwrap_or(reason)
                .to_string(),
        },
    }
}

/// The predicate script for one selector: an IIFE answering the `classify_actionability`
/// shape. `visible` = non-empty bounding box and not `visibility:hidden`/`display:none`;
/// `enabled` = not `disabled`; `hit-target` = `elementFromPoint` at the centre resolves
/// to the element or a descendant of it.
#[must_use]
pub fn actionability_script(selector: &str) -> String {
    // `json!` quotes and escapes the selector, so a selector containing quotes cannot make
    // the script lie about where the string ends (the TS `JSON.stringify` role).
    format!(
        r#"(() => {{
    const els = document.querySelectorAll({selector});
    if (els.length === 0) return {{ status: 'absent' }};
    if (els.length > 1) return {{ status: 'multiple', count: els.length }};
    const el = els[0];
    const style = window.getComputedStyle(el);
    if (style.visibility === 'hidden' || style.display === 'none') return {{ status: 'waiting', reason: 'not-visible' }};
    if (el.disabled) return {{ status: 'waiting', reason: 'disabled' }};
    const rect = el.getBoundingClientRect();
    if (rect.width <= 0 || rect.height <= 0) return {{ status: 'waiting', reason: 'empty-box' }};
    const x = rect.left + rect.width / 2;
    const y = rect.top + rect.height / 2;
    const hit = document.elementFromPoint(x, y);
    if (!hit || !(hit === el || el.contains(hit))) return {{ status: 'waiting', reason: 'not-hit-target' }};
    return {{ status: 'ready', x: x, y: y }};
}})()"#,
        selector = json!(selector)
    )
}

/// Poll until the selector's first match is actionable (or the deadline passes).
///
/// `evaluate` is the page's expression evaluator seam (chromiumoxide `Page::evaluate` in
/// production; a canned closure in tests). The poll interval is 100 ms — enough for a
/// rendering pass, small enough that the deadline dominates.
///
/// # Errors
///
/// [`ActionabilityFailure::Multiple`] when the selector matches several elements (the
/// strict-mode verdict, immediate — polling cannot fix it), or
/// [`ActionabilityFailure::TimedOut`] when the deadline passed first.
pub async fn poll_actionability(
    evaluate: impl Fn(String) -> BoxFuture<'static, Result<Value, String>>,
    selector: &str,
    timeout_ms: u64,
) -> Result<(f64, f64), ActionabilityFailure> {
    let script = actionability_script(selector);
    let deadline = Instant::now() + Duration::from_millis(timeout_ms);

    loop {
        if let Ok(value) = evaluate(script.clone()).await {
            // An evaluator failure is "not ready yet": a navigation between polls makes
            // the execution context briefly unreachable, and the deadline is the verdict.
            match classify_actionability(&value) {
                ActionabilityStatus::Ready { x, y } => return Ok((x, y)),
                ActionabilityStatus::Multiple { count } => {
                    return Err(ActionabilityFailure::Multiple { count });
                }
                ActionabilityStatus::Absent | ActionabilityStatus::Waiting { .. } => {}
            }
        }

        let now = Instant::now();

        if now >= deadline {
            return Err(ActionabilityFailure::TimedOut { timeout_ms });
        }

        // The poll interval, bounded by the remaining deadline.
        tokio::time::sleep((deadline - now).min(Duration::from_millis(100))).await;
    }
}

/// The two failure shapes W4 shapes sentences from.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ActionabilityFailure {
    /// The selector matched several elements (strict mode).
    #[error("matched multiple elements")]
    Multiple {
        /// The match count when the page reported one.
        count: Option<usize>,
    },
    /// The effective deadline passed.
    #[error("timed out after {timeout_ms} ms")]
    TimedOut {
        /// The timeout the poll really ran with.
        timeout_ms: u64,
    },
}

/// The failure an interaction verb (`click`/`type_into`/`press_enter`) answers with (W4):
/// the two diagnosable actionability shapes PLUS any other page failure, so the handle's
/// implementation never has to wrap a CDP sentence into a string the registry would have
/// to re-parse. The registry ([`crate::tools::browser::instances`]) reshapes each variant
/// into its TS `interactionFailure` sentence (`instances.ts:143-195`): `Multiple` →
/// `strict_mode_sentence`, `TimedOut` → `actionability_timeout_sentence`, `Other` → the
/// generic `opFailure` sentence carrying the collapsed detail.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum InteractionFailure {
    /// The selector matched several elements (strict mode); the count when the page
    /// reported one.
    #[error("matched multiple elements")]
    Multiple {
        /// The match count when the page reported one.
        count: Option<usize>,
    },
    /// The effective deadline passed.
    #[error("timed out after {timeout_ms} ms")]
    TimedOut {
        /// The timeout the verb really ran with.
        timeout_ms: u64,
    },
    /// Any other page failure, as its engine sentence.
    #[error("{0}")]
    Other(super::EngineError),
}

impl From<ActionabilityFailure> for InteractionFailure {
    /// The poll's verdicts lift into the verb's failure shape untouched.
    fn from(failure: ActionabilityFailure) -> Self {
        match failure {
            ActionabilityFailure::Multiple { count } => Self::Multiple { count },
            ActionabilityFailure::TimedOut { timeout_ms } => Self::TimedOut { timeout_ms },
        }
    }
}

/// The strict-mode sentence (TS `instances.ts:171-175`): names the tool, the quoted
/// selector, the count (when known) and the instance, and recommends the fix.
#[must_use]
pub fn strict_mode_sentence(
    tool: &str,
    selector: &str,
    browser_id: &str,
    count: Option<usize>,
) -> String {
    let quoted = json!(selector).to_string();

    match count {
        Some(count) if count > 1 => format!(
            "{tool} {quoted} matched {count} elements in {browser_id}; use a more specific selector."
        ),
        _ => format!(
            "{tool} {quoted} matched more than one element in {browser_id}; use a more specific selector."
        ),
    }
}

/// The timeout sentence (TS `instances.ts:186-188`): names the tool, the EFFECTIVE
/// timeout, the quoted selector and the instance, and the two levers the caller owns.
#[must_use]
pub fn actionability_timeout_sentence(
    tool: &str,
    selector: &str,
    browser_id: &str,
    timeout_ms: u64,
) -> String {
    let quoted = json!(selector).to_string();

    format!(
        "{tool} timed out after {timeout_ms} ms waiting for {quoted} in {browser_id}; raise \"timeoutMs\" or check the selector and the element's state."
    )
}
