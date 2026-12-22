//! `sleep` — the wall-clock pause that WAKES the run when its timer expires (W5b-ii).
//!
//! TypeScript origin: `src/engine/tools/runtime/sleep.tool.ts` (the whole entry: schema
//! `:164-180`, dual-shape read `:237-278`, validation `:339-342`, the abort-aware wait
//! `:343-400`, the result `:123-130` + `:311-334`). Registration: `mode: 'sync'`,
//! `order: 145`, `sessionBound` OMITTED — the catalogue row mirrors that (`session_bound:
//! false`), and this door follows the row as-is.
//!
//! WHY 'sync' AND NOT 'async' (the reference's ruling, `sleep.tool.ts:26-33`): the caller
//! asks for a pause in ITS OWN turn, and the answer belongs in the tool message of that
//! same turn. A sync call joins its message's sync group, so the RUN PARKS and the timer
//! expiring IS the wake — the settled delivery is what re-enters the parked run. No core
//! change, no new event, and no reliance on the liveness heartbeat (which deliberately
//! does not ping a sync-parked run).
//!
//! THE WAIT IS ABORT-AWARE AND COPIES `waitForRetry`'s one-shot structure
//! (`sleep.tool.ts:343-400`): an already-cancelled signal arms NO timer and answers
//! cancelled immediately; the cancel path and the expiry path each remove the other's
//! resource (here: `tokio::select!` — whichever arm wins ends the wait, and the loser's
//! future is dropped). The float guard is `Math.round`'s equivalent: `0.1 * 1000` is
//! 100.00000000000001 in IEEE-754, so the delay is rounded to whole milliseconds and a
//! sub-millisecond request collapses to 0.
//!
//! CANCELLATION RETURNS — AND ITS PAYLOAD IS NOT A PROMISE TO THE MODEL (M2,
//! `sleep.tool.ts:59-79`): the task's child token carries both a `toolCancel` of this
//! call and a run-level abort. A throw would report the pause as a FAILURE, so this door
//! RETURNS data: how long it really slept and that the timer was cleared. What the model
//! of a parked run actually reads on those doors is narrower: the harness substitutes its
//! own cancellation notice and DISCARDS this payload (`harness.ts:10305`; the cancelled
//! delivery arm in `crate::turn` writes the cancelled sentence). The payload does reach
//! the model on the NORMAL door (timer expiry) and a direct caller.
//!
//! DELIBERATE DIVERGENCES (documented for the next agent):
//!   * `signal.reason` has no Rust stand-in — [`CancellationToken`] carries no payload —
//!     so `cancelReasonOf` (`sleep.tool.ts:281-290`) always answers `None` and the
//!     cancelled result never carries `reason`. The `cancelled: true` fact and the
//!     message are unaffected.
//!   * The reference's "unref house rule" exception (`sleep.tool.ts:44-58`) is a Node
//!     process-lifetime concern; a `tokio::spawn`ed task never holds the runtime open,
//!     so there is nothing to mirror here.
//!   * `sleptMs` is measured with `Instant` (monotonic), not `Date.now()`: the same
//!     honest-elapsed fact on a clock that cannot jump backwards.

use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use super::result;

/// `SLEEP_MIN_SECONDS` / `SLEEP_MAX_SECONDS` (`sleep.tool.ts:104-105`): the bounds the
/// implementation enforces, equal to the published schema's `minimum`/`maximum`. The
/// ceiling is one hour — the wall-clock ceiling every other model-settable bound shares
/// (`MODEL_TIMEOUT_MAX_MS`, `core/agent-limits.ts:81`). The floor is 0, not 1: `sleep 0`
/// is a legitimate request to yield the rest of the turn's batch.
pub const SLEEP_MIN_SECONDS: f64 = 0.0;
pub const SLEEP_MAX_SECONDS: f64 = 3600.0;

/// One second, in the unit the delay is armed in (`sleep.tool.ts:108-109`).
const MILLISECONDS_PER_SECOND: f64 = 1000.0;

/// Runs one sleep: validate, then wait for the timer or the call's cancellation.
///
/// Validation is the SYNCHRONOUS half (TS throws from `execute` before the promise is
/// created, `sleep.tool.ts:339-342`): a bad argument refuses with the entry's own
/// wording and nothing is waited. The wait is the async half.
///
/// # Errors
///
/// The refusal text either validation arm states (the dispatch wraps it as
/// `Tool "sleep" failed: <message>`, the reference's failed-branch shape).
pub async fn run(arguments: &Value, signal: &CancellationToken) -> Result<Value, String> {
    // The dual-shape read (`sleep.tool.ts:237-278`): a tool that declares EXACTLY ONE
    // property has its arguments unwrapped to that property's value on the model path,
    // so the live call hands over a bare NUMBER; the wrapper object is still read for a
    // hand-built context. `argument_value` applies the single-property rule in reverse
    // (bare value → itself, object → the named property). Nothing is coerced: a string,
    // a boolean, NaN, ±Infinity and an out-of-range number are refused with a readable
    // message that names what arrived.
    let seconds = resolve_seconds(arguments)?;

    // `round` is the float guard, not a rounding policy (`sleep.tool.ts:346-350`): a
    // sub-millisecond request collapses to 0 and resumes on the next tick.
    let delay = Duration::from_millis((seconds * MILLISECONDS_PER_SECOND).round() as u64);

    // Already cancelled (the model cancelled the call before the runtime got here, or
    // the run stopped while this call was queued): NO timer is armed at all, and the
    // result says so with a real elapsed time of 0 (`sleep.tool.ts:354-360`).
    if signal.is_cancelled() {
        return Ok(settle(Instant::now(), seconds, true));
    }

    // Captured at arm time, so `sleptMs` measures the wait itself rather than the
    // microseconds spent building the future (`sleep.tool.ts:362-365`).
    let started = Instant::now();

    // THE ONE-SHOT: whichever arm wins ends the wait; the select drops the loser, which
    // is this port's "the abort listener clears the timer / the fire removes the
    // listener" (`sleep.tool.ts:366-386`) — neither path can fire twice and neither
    // leaks. `biased` puts the cancel check first, so a cancel landing in the same tick
    // as expiry is reported as the cancel.
    tokio::select! {
        biased;
        () = signal.cancelled() => Ok(settle(started, seconds, true)),
        () = tokio::time::sleep(delay) => Ok(settle(started, seconds, false)),
    }
}

/// The `seconds` value out of the two shapes both of which are correct, or the refusal
/// (`sleep.tool.ts:255-277`). A bare number first, then the wrapper's value; everything
/// else is the "needs a number" refusal that names what arrived.
fn resolve_seconds(arguments: &Value) -> Result<f64, String> {
    let value = match result::argument_value(arguments, "seconds") {
        Some(Value::Number(number)) => number.as_f64().unwrap_or(f64::NAN),
        // A number JSON cannot carry (NaN/±Infinity from a hand-built context) and every
        // other shape become NaN, which the `is_finite` gate below rejects.
        _ => f64::NAN,
    };

    if !value.is_finite() {
        return Err(format!(
            "sleep needs \"seconds\" as a number between {SLEEP_MIN_SECONDS_TRIMMED} and \
             {SLEEP_MAX_SECONDS_TRIMMED}. Received {}.",
            received_label(arguments)
        ));
    }

    if value < SLEEP_MIN_SECONDS || value > SLEEP_MAX_SECONDS {
        return Err(format!(
            "sleep \"seconds\" must be between {SLEEP_MIN_SECONDS_TRIMMED} and \
             {SLEEP_MAX_SECONDS_TRIMMED}. Received {value}."
        ));
    }

    Ok(value)
}

/// The bounds as the refusal sentences print them: JS renders `0` and `3600`, not
/// `0.0`/`3600.0` (`sleep.tool.ts:266-268` interpolates the constants, which are
/// integer-valued numbers).
const SLEEP_MIN_SECONDS_TRIMMED: &str = "0";
const SLEEP_MAX_SECONDS_TRIMMED: &str = "3600";

/// Renders the offending value in a refusal so a direct caller sees what it actually
/// sent (`sleep.tool.ts:225-235`): a hand-built `{ seconds: 'soon' }` must name `'soon'`
/// (JSON-quoted), not `[object Object]`.
fn received_label(arguments: &Value) -> String {
    match arguments {
        // A bare string argument: `JSON.stringify(parameters)`.
        Value::String(text) => serde_json::to_string(text).unwrap_or_else(|_| text.clone()),
        Value::Null => "null".to_owned(),
        Value::Object(map) => match map.get("seconds") {
            // The wrapper's own value: a string is JSON-quoted, an absent one says so
            // with the whole document, anything else prints as itself.
            Some(Value::String(text)) => {
                serde_json::to_string(text).unwrap_or_else(|_| text.clone())
            }
            None => format!("an object with no \"seconds\" ({arguments})"),
            Some(other) => other.to_string(),
        },
        // Numbers, booleans: JS `String(parameters)`.
        other => other.to_string(),
    }
}

/// Formats a duration for the message in the unit the tool speaks: SECONDS, with at
/// most millisecond precision (`sleep.tool.ts:292-298`). `Number((ms / 1000).toFixed(3))`
/// drops trailing zeros, so 2000 ms reads as "2 seconds", not "2.000 seconds".
fn duration_label(ms: u64) -> String {
    let seconds = (ms as f64 / MILLISECONDS_PER_SECOND * 1000.0).round() / 1000.0;
    let mut text = format!("{seconds:.3}");

    while text.ends_with('0') {
        text.pop();
    }

    if text.ends_with('.') {
        text.pop();
    }

    format!("{text} second{}", if seconds == 1.0 { "" } else { "s" })
}

/// One settled sleep, on both paths (`sleep.tool.ts:311-334`): honest elapsed (equal to
/// the request when the timer fires, shorter when something cancelled), the cancelled
/// sentence scoped to what THIS entry knows, and never a failure on cancellation.
fn settle(started: Instant, requested_seconds: f64, cancelled: bool) -> Value {
    let slept_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    let waited = duration_label(slept_ms);
    let asked = duration_label((requested_seconds * MILLISECONDS_PER_SECOND).round() as u64);

    let message = if cancelled {
        format!(
            "Sleep cancelled after {waited} of the {asked} requested; the timer was cleared \
             and nothing waits out the rest of the delay."
        )
    } else {
        format!("Slept for {waited}. The timer expired and the run is awake again.")
    };

    // `reason` is TS's `cancelReasonOf(signal)` — the signal carries no payload here
    // (the module header's documented divergence), so the key is always absent.
    json!({
        "sleptMs": slept_ms,
        "sleptSeconds": number_of(slept_ms as f64 / MILLISECONDS_PER_SECOND),
        "requestedSeconds": number_of(requested_seconds),
        "cancelled": cancelled,
        "message": message,
    })
}

/// A JSON number that prints like JavaScript's: whole values as integers (`2`, never
/// `2.0`), fractions with their shortest exact-ish spelling. `serde_json` renders a
/// whole `f64` as `2.0`, and the reference's `JSON.stringify` renders `2` — the wire
/// fact a pin compares.
fn number_of(value: f64) -> Value {
    if value.fract() == 0.0 && value.abs() < 9_007_199_254_740_992.0 {
        json!(value as i64)
    } else {
        json!(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_labels_and_numbers_print_like_the_reference() {
        assert_eq!(duration_label(2_000), "2 seconds");
        assert_eq!(duration_label(2_500), "2.5 seconds");
        assert_eq!(duration_label(1_000), "1 second");
        assert_eq!(duration_label(0), "0 seconds");
        assert_eq!(duration_label(250), "0.25 seconds");
        assert_eq!(number_of(2.0), json!(2));
        assert_eq!(number_of(0.05), json!(0.05));
        assert_eq!(received_label(&json!({ "seconds": "soon" })), "\"soon\"");
        assert_eq!(
            received_label(&json!({})),
            "an object with no \"seconds\" ({})"
        );
        assert_eq!(received_label(&json!("x")), "\"x\"");
        assert_eq!(received_label(&Value::Null), "null");
    }

    #[test]
    fn the_validation_refusals_carry_the_entry_s_own_wording() {
        assert_eq!(
            resolve_seconds(&json!({ "seconds": "soon" })).unwrap_err(),
            "sleep needs \"seconds\" as a number between 0 and 3600. Received \"soon\"."
        );
        assert_eq!(
            resolve_seconds(&json!(3601)).unwrap_err(),
            "sleep \"seconds\" must be between 0 and 3600. Received 3601."
        );
        // The dual-shape read: the bare number and the wrapper are the same call.
        assert_eq!(resolve_seconds(&json!(0.5)).unwrap(), 0.5);
        assert_eq!(resolve_seconds(&json!({ "seconds": 0.5 })).unwrap(), 0.5);
        assert_eq!(resolve_seconds(&json!(0)).unwrap(), 0.0);
        assert_eq!(
            resolve_seconds(&json!({ "seconds": 3600 })).unwrap(),
            3600.0
        );
    }

    #[tokio::test]
    async fn an_already_cancelled_signal_arms_no_timer() {
        let signal = CancellationToken::new();
        signal.cancel();

        let settled = run(&json!({ "seconds": 0.5 }), &signal)
            .await
            .expect("a settle");

        assert_eq!(settled["cancelled"], json!(true));
        assert_eq!(settled["sleptMs"], json!(0));
        assert_eq!(settled["requestedSeconds"], json!(0.5));
        assert_eq!(
            settled["message"],
            json!(
                "Sleep cancelled after 0 seconds of the 0.5 seconds requested; the timer was \
                    cleared and nothing waits out the rest of the delay."
            )
        );
        assert!(settled.get("reason").is_none());
    }

    #[tokio::test]
    async fn the_timer_fires_and_reports_honest_elapsed() {
        let started = Instant::now();
        let settled = run(&json!(0.05), &CancellationToken::new())
            .await
            .expect("a settle");

        assert_eq!(settled["cancelled"], json!(false));
        assert_eq!(settled["requestedSeconds"], json!(0.05));
        // The elapsed figure is a wall-clock reading: honest, and inside the wait it
        // was asked for (the reference's own probe measures the same fact).
        let slept = settled["sleptMs"].as_u64().expect("a slept reading");
        assert!((45..5_000).contains(&slept), "sleptMs was {slept}");
        assert!((Duration::from_millis(45)..).contains(&started.elapsed()));
        assert!(
            settled["message"]
                .as_str()
                .expect("a message")
                .ends_with(". The timer expired and the run is awake again.")
        );
    }
}
