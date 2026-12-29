//! The actionability helper (E): wait-then-act for `userClick`/`userType`, hand-built
//! because chromiumoxide has no built-in element wait. It mirrors Playwright's locator
//! actionability "enough" — visible (non-empty bounding box, not `visibility:hidden`),
//! enabled, hit-target via `document.elementFromPoint` — with a timeout and bounded
//! retries, and it reshapes the two failures TS reshapes (`instances.ts:143-195`) into
//! the SAME sentences: strict-mode "matched N elements" and the timeout naming the
//! EFFECTIVE deadline.
//!
//! Below-fold elements are scrolled into view one poll at a time. Selectors may address
//! same-origin frames with `>>`; every returned point is translated into the MAIN-frame
//! viewport coordinate space expected by CDP mouse dispatch.
//!
//! The pieces are separated so W4 can compose the sentences with its own tool label and
//! browser id: [`poll_actionability`] answers a status, and [`strict_mode_sentence`] /
//! [`actionability_timeout_sentence`] are pure string builders pinned by tests.

use std::future::Future;
use std::time::Duration;

use futures_util::future::BoxFuture;
use serde_json::{Value, json};
use tokio::time::Instant;

use super::logs::{redact_request_url, truncate_utf8};

/// The JavaScript reason returned when a `>>` segment crosses an origin boundary.
pub const CROSS_ORIGIN_FRAME_REASON: &str = "cross-origin-frame-not-supported";
/// Bound untrusted frame diagnostics before they become model-facing error text.
pub const CROSS_ORIGIN_FRAME_URL_MAX_BYTES: usize = 2_048;

/// One monotonic budget shared by every stage of an interaction. Tokio's clock is used deliberately:
/// paused-clock stub tests can advance it deterministically without changing production timeout APIs.
#[derive(Debug, Clone, Copy)]
pub(crate) struct OperationDeadline {
    expires: Instant,
    timeout_ms: u64,
}

impl OperationDeadline {
    pub(crate) fn new(timeout_ms: u64) -> Self {
        Self {
            expires: Instant::now() + Duration::from_millis(timeout_ms),
            timeout_ms,
        }
    }

    pub(crate) fn remaining(&self) -> Duration {
        self.expires.saturating_duration_since(Instant::now())
    }

    /// Whole milliseconds are handed to legacy handle APIs. A sub-millisecond remainder is treated
    /// as exhausted rather than rounded up and accidentally granting another full budget.
    pub(crate) fn remaining_ms(&self) -> u64 {
        u64::try_from(self.remaining().as_millis()).unwrap_or(u64::MAX)
    }

    pub(crate) fn is_expired(&self) -> bool {
        self.remaining().is_zero()
    }

    pub(crate) fn timeout_ms(&self) -> u64 {
        self.timeout_ms
    }

    pub(crate) fn actionability_timeout(
        &self,
        last: Option<Box<str>>,
        absent: bool,
    ) -> ActionabilityFailure {
        ActionabilityFailure::TimedOut {
            timeout_ms: self.timeout_ms,
            last,
            absent,
        }
    }

    pub(crate) fn interaction_timeout(&self) -> InteractionFailure {
        InteractionFailure::TimedOut {
            timeout_ms: self.timeout_ms,
            last: None,
            absent: false,
        }
    }
}

/// Await one CDP/evaluator operation without exceeding the shared monotonic deadline. The future is
/// not polled at all when no time remains, which is what makes zero-budget calls side-effect free.
pub(crate) async fn within_deadline<F: Future>(
    deadline: &OperationDeadline,
    future: F,
) -> Result<F::Output, InteractionFailure> {
    let remaining = deadline.remaining();
    if remaining.is_zero() {
        return Err(deadline.interaction_timeout());
    }
    let output = tokio::time::timeout(remaining, future).await;
    if deadline.is_expired() {
        return Err(deadline.interaction_timeout());
    }
    output.map_err(|_| deadline.interaction_timeout())
}

/// Lazy counterpart of [`within_deadline`]. The handle method is invoked inside the timeout's
/// async block, so an already-expired deadline does not even construct the handle future. This
/// matters for third-party handles that perform work eagerly before returning their `BoxFuture`.
pub(crate) async fn within_deadline_lazy<F: Future>(
    deadline: &OperationDeadline,
    future: impl FnOnce() -> F,
) -> Result<F::Output, InteractionFailure> {
    let remaining = deadline.remaining();
    if remaining.is_zero() {
        return Err(deadline.interaction_timeout());
    }
    let output = tokio::time::timeout(remaining, async {
        // Tokio may poll the inner future once before observing the deadline. Check again
        // inside that poll so an eager third-party handle is not invoked at zero remaining.
        if deadline.is_expired() {
            return Err(deadline.interaction_timeout());
        }
        Ok(future().await)
    })
    .await;
    match output {
        Ok(Ok(output)) => {
            if deadline.is_expired() {
                Err(deadline.interaction_timeout())
            } else {
                Ok(output)
            }
        }
        Ok(Err(failure)) => Err(failure),
        Err(_) => Err(deadline.interaction_timeout()),
    }
}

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

/// Redact and bound one untrusted frame URL at the model-facing receipt boundary.
pub(crate) fn redact_frame_url(raw: &str) -> String {
    truncate_utf8(&redact_request_url(raw), CROSS_ORIGIN_FRAME_URL_MAX_BYTES)
}

/// Redact and bound the optional frame URL carried beside the stable reason marker. Missing or
/// malformed diagnostics retain the original unit `CrossOriginFrame` failure for compatibility.
fn cross_origin_frame_url(value: &Value) -> Option<String> {
    Some(redact_frame_url(value.get("frameUrl")?.as_str()?))
}

fn cross_origin_actionability_failure(value: &Value) -> ActionabilityFailure {
    match cross_origin_frame_url(value) {
        Some(frame_url) => ActionabilityFailure::CrossOriginFrameWithUrl { frame_url },
        None => ActionabilityFailure::CrossOriginFrame,
    }
}

pub(crate) fn cross_origin_interaction_failure(value: &Value) -> InteractionFailure {
    match cross_origin_frame_url(value) {
        Some(frame_url) => InteractionFailure::CrossOriginFrameWithUrl { frame_url },
        None => InteractionFailure::CrossOriginFrame,
    }
}

/// Convert a non-actionability selector evaluator answer into the shared strict-mode grammar.
/// `ready` (including a ready answer without coordinates) and malformed success payloads are left
/// to the caller, which owns the operation-specific success field.
pub(crate) fn selector_status_failure(
    value: &Value,
    selector: Option<&str>,
    operation: &str,
) -> Option<InteractionFailure> {
    let quoted = json!(selector.unwrap_or(""));
    match value.get("status").and_then(Value::as_str) {
        Some("ready") => None,
        Some("multiple") => Some(InteractionFailure::Multiple {
            count: value
                .get("count")
                .and_then(Value::as_u64)
                .map(|count| count as usize),
        }),
        Some("waiting") => {
            let reason = value
                .get("reason")
                .and_then(Value::as_str)
                .unwrap_or("unknown");
            if reason == CROSS_ORIGIN_FRAME_REASON {
                Some(cross_origin_interaction_failure(value))
            } else {
                Some(InteractionFailure::Other(super::EngineError::new(format!(
                    "{operation} {quoted} could not resolve its selector: {reason}."
                ))))
            }
        }
        Some("absent") => Some(InteractionFailure::Other(super::EngineError::new(format!(
            "{operation} {quoted} did not match an element."
        )))),
        _ => Some(InteractionFailure::Other(super::EngineError::new(format!(
            "{operation} {quoted} returned an invalid selector response."
        )))),
    }
}

/// Split a Playwright-style frame selector on `>>` combinators outside CSS strings and
/// attribute brackets. Each segment is queried in the document selected by the preceding
/// iframe, so `#outer >> #inner >> #button` walks two same-origin frame boundaries.
#[must_use]
pub fn frame_selector_segments(selector: &str) -> Vec<String> {
    let mut segments = Vec::new();
    let mut start = 0;
    let mut quote = None;
    let mut bracket_depth = 0_usize;
    let mut chars = selector.char_indices().peekable();

    while let Some((index, character)) = chars.next() {
        // A backslash escapes the following CSS character, including a quote or `>`.
        if character == '\\' {
            let _ = chars.next();
            continue;
        }

        if let Some(active_quote) = quote {
            if character == active_quote {
                quote = None;
            }
            continue;
        }

        match character {
            '\'' | '"' => quote = Some(character),
            '[' => bracket_depth += 1,
            ']' => bracket_depth = bracket_depth.saturating_sub(1),
            '>' if bracket_depth == 0 && chars.peek().is_some_and(|(_, next)| *next == '>') => {
                let _ = chars.next();
                segments.push(selector[start..index].trim().to_string());
                start = index + 2;
            }
            _ => {}
        }
    }

    segments.push(selector[start..].trim().to_string());
    segments
}

/// The shared selector resolver prefix for the actionability and focus scripts.
///
/// The first segment is always queried in the TOP-level document. Later segments run in
/// the preceding iframe's `contentDocument`; nested frames therefore accumulate both
/// their border-box offsets and their border widths. Reading `contentWindow.location`
/// distinguishes a genuinely cross-origin frame from one that has not loaded yet.
pub(crate) fn selector_resolver_prefix(selector: &str) -> String {
    let segments = frame_selector_segments(selector);
    let first = segments
        .first()
        .cloned()
        .unwrap_or_else(|| selector.to_string());

    // Build around JSON literals rather than formatting the whole JavaScript body: raw
    // JavaScript braces then need no Rust escaping, and selector quotes remain JSON-safe.
    let mut script = String::from("(() => {\n    const segments = ");
    script.push_str(&json!(segments).to_string());
    script.push_str(";\n    const resolve = () => {\n");
    script.push_str(
        r#"        let doc = document;
        let win = window;
        let offsetX = 0;
        let offsetY = 0;
        // Document-relative origins are kept separately from the viewport offsets used by
        // actionability. Each iframe contributes its parent viewport rect plus the parent
        // window's scroll, so nested same-origin frames accumulate in main-document space.
        let documentOffsetX = 0;
        let documentOffsetY = 0;
        const ancestors = [];
        // Cap the untrusted CDP payload here. The Rust receipt boundary then strips credentials,
        // query, and fragment before any model-facing sentence is built.
        const crossOriginFrame = (frameUrl) => ({
            status: 'waiting',
            reason: 'cross-origin-frame-not-supported',
            frameUrl: frameUrl ? frameUrl.slice(0, 4096) : '<redacted>'
        });
        let frameDiagnosticUrl = null;
        for (let index = 0; index < segments.length; index += 1) {
            const els = index === 0
                ? document.querySelectorAll("#,
    );
    script.push_str(&json!(first).to_string());
    script.push_str(
        r#")
                : doc.querySelectorAll(segments[index]);
            if (els.length === 0) return { status: 'absent' };
            if (els.length > 1) return { status: 'multiple', count: els.length };
            const el = els[0];
            if (index === segments.length - 1) {
                return { status: 'ready', el, doc, win, ancestors, offsetX, offsetY, documentOffsetX, documentOffsetY };
            }
            if (el.tagName !== 'IFRAME') return { status: 'absent' };

            const frameRect = el.getBoundingClientRect();
            ancestors.push({ doc, win, frame: el, offsetX, offsetY });

            // Refuse an HTTP(S) origin boundary before waiting for a frame that may never
            // finish loading. File/about/data URLs stay on the contentDocument path below.
            if (!el.hasAttribute('srcdoc') && el.getAttribute('src')) {
                try {
                    const frameUrl = new URL(el.src, doc.baseURI);
                    frameDiagnosticUrl = frameUrl.href;
                    if ((frameUrl.protocol === 'http:' || frameUrl.protocol === 'https:') && frameUrl.origin !== win.location.origin) {
                        return crossOriginFrame(frameDiagnosticUrl);
                    }
                } catch (_originError) {
                    // A malformed or relative URL is left to querySelector/contentDocument;
                    // the browser's own origin check remains the final authority.
                }
            }

            let child = null;
            let childWindow = null;
            try {
                child = el.contentDocument;
                childWindow = el.contentWindow;
                // A null contentDocument plus an inaccessible location is a cross-origin
                // frame. A null document with an accessible location is still loading.
                if (!child && childWindow) void childWindow.location.href;
            } catch (_error) {
                return crossOriginFrame(frameDiagnosticUrl);
            }
            if (!child || !childWindow) return { status: 'absent' };

            // clientLeft/clientTop skip the iframe border; the child viewport starts at
            // the padding box, while getBoundingClientRect describes the border box.
            offsetX += frameRect.left + el.clientLeft;
            offsetY += frameRect.top + el.clientTop;
            // A frame rect is viewport-relative. Add the CURRENT document's scroll to obtain
            // the child document's origin in the main document; the final target measurement
            // adds its own window scroll in the same way.
            documentOffsetX += frameRect.left + win.scrollX + el.clientLeft;
            documentOffsetY += frameRect.top + win.scrollY + el.clientTop;
            doc = child;
            win = childWindow;
        }
        return { status: 'absent' };
    };
"#,
    );

    script
}

/// The predicate script for one selector: an IIFE answering the `classify_actionability`
/// shape. Every frame is scrolled only when its centre is outside its parent viewport;
/// the target is handled identically. Each scroll returns `waiting / scrolled`, deliberately
/// leaving the next hit-test to a fresh poll after layout settles.
#[must_use]
pub fn actionability_script(selector: &str) -> String {
    actionability_script_with_scroll(selector, true)
}

/// Actionability with an explicit scroll policy. The Enter leg disables scrolling so focusing a
/// selector after focus moved cannot introduce a second viewport jump.
#[must_use]
pub fn actionability_script_with_scroll(selector: &str, allow_scroll: bool) -> String {
    let mut script = selector_resolver_prefix(selector);

    script.push_str("    const allowScroll = ");
    script.push_str(if allow_scroll { "true" } else { "false" });
    script.push_str(";\n");
    script.push_str(
        r#"    const resolved = resolve();
    if (resolved.status !== 'ready') return resolved;

    // An iframe is part of the hit path too: hidden frames and frames below the fold must
    // be handled before their content can receive a main-frame mouse event.
    for (const ancestor of resolved.ancestors) {
        const frameStyle = ancestor.win.getComputedStyle(ancestor.frame);
        if (frameStyle.visibility === 'hidden' || frameStyle.display === 'none') {
            return { status: 'waiting', reason: 'not-visible' };
        }
        const frameRect = ancestor.frame.getBoundingClientRect();
        if (frameRect.width <= 0 || frameRect.height <= 0) {
            return { status: 'waiting', reason: 'empty-box' };
        }
        const frameX = frameRect.left + frameRect.width / 2;
        const frameY = frameRect.top + frameRect.height / 2;
        if (frameX < 0 || frameY < 0 || frameX >= ancestor.win.innerWidth || frameY >= ancestor.win.innerHeight) {
            if (allowScroll) {
                ancestor.frame.scrollIntoView({ block: 'center', inline: 'nearest' });
                return { status: 'waiting', reason: 'scrolled' };
            }
            // Offscreen frames are focusable with preventScroll; skip their hit test below.
            continue;
        }
    }

    const el = resolved.el;
    const style = resolved.win.getComputedStyle(el);
    if (style.visibility === 'hidden' || style.display === 'none') {
        return { status: 'waiting', reason: 'not-visible' };
    }
    if (el.disabled) return { status: 'waiting', reason: 'disabled' };

    const rect = el.getBoundingClientRect();
    if (rect.width <= 0 || rect.height <= 0) {
        return { status: 'waiting', reason: 'empty-box' };
    }
    const localX = rect.left + rect.width / 2;
    const localY = rect.top + rect.height / 2;

    // Centre-based scrolling avoids repeatedly scrolling an element taller than its
    // viewport. A covered centre is NOT a scroll signal: it stays `not-hit-target`.
    const targetOutside = localX < 0 || localY < 0 || localX >= resolved.win.innerWidth || localY >= resolved.win.innerHeight;
    if (targetOutside && allowScroll) {
        el.scrollIntoView({ block: 'center', inline: 'nearest' });
        return { status: 'waiting', reason: 'scrolled' };
    }

    // Without scrolling, an offscreen centre is still focusable; there is no viewport hit to test.
    const hit = targetOutside ? el : resolved.doc.elementFromPoint(localX, localY);
    if (!hit || !(hit === el || el.contains(hit))) {
        return { status: 'waiting', reason: 'not-hit-target' };
    }

    // CDP expects MAIN-frame VIEWPORT coordinates, not document coordinates and not
    // frame-local coordinates. Translate through every same-origin iframe offset.
    const x = resolved.offsetX + localX;
    const y = resolved.offsetY + localY;

    // elementFromPoint in an ancestor document can still see an overlay above the iframe.
    // Check the target point at every level so a same-origin frame cannot hide a cover.
    // A tall iframe can also put the target outside an ancestor viewport even when both
    // centres are visible; scroll the target through every ancestor in that case.
    for (const ancestor of resolved.ancestors) {
        const ancestorX = x - ancestor.offsetX;
        const ancestorY = y - ancestor.offsetY;
        if (ancestorX < 0 || ancestorY < 0 || ancestorX >= ancestor.win.innerWidth || ancestorY >= ancestor.win.innerHeight) {
            if (allowScroll) {
                el.scrollIntoView({ block: 'center', inline: 'nearest' });
                return { status: 'waiting', reason: 'scrolled' };
            }
            continue;
        }
        const ancestorHit = ancestor.doc.elementFromPoint(ancestorX, ancestorY);
        if (!ancestorHit || !(ancestorHit === ancestor.frame || ancestor.frame.contains(ancestorHit))) {
            return { status: 'waiting', reason: 'not-hit-target' };
        }
    }

    return { status: 'ready', x: x, y: y };
})()"#,
    );

    script
}

/// Focus the resolved field without allowing the focus operation itself to scroll. The
/// actionability poll owns all scrolling; `preventScroll` keeps the Enter leg from moving
/// the viewport again after typing has landed.
#[must_use]
pub fn actionability_focus_script(selector: &str) -> String {
    let mut script = selector_resolver_prefix(selector);

    script.push_str(
        r#"    const resolved = resolve();
    if (resolved.status !== 'ready') return false;
    resolved.el.focus({ preventScroll: true });
    return true;
})()"#,
    );

    script
}

/// Poll until the selector's first match is actionable (or the deadline passes).
///
/// `evaluate` is the page's expression evaluator seam (chromiumoxide `Page::evaluate` in
/// production; a canned closure in tests). The poll interval is 100 ms — enough for a
/// rendering pass, small enough that the deadline dominates. Every evaluation is bounded
/// by the remaining deadline so a stalled CDP evaluate cannot overrun that deadline.
///
/// # Errors
///
/// [`ActionabilityFailure::Multiple`] when the selector matches several elements (the
/// strict-mode verdict, immediate — polling cannot fix it),
/// [`ActionabilityFailure::CrossOriginFrame`] for an unsupported frame boundary, or
/// [`ActionabilityFailure::TimedOut`] when the deadline passed first.
pub async fn poll_actionability(
    evaluate: impl Fn(String) -> BoxFuture<'static, Result<Value, String>>,
    selector: &str,
    timeout_ms: u64,
) -> Result<(f64, f64), ActionabilityFailure> {
    poll_actionability_with_scroll(evaluate, selector, timeout_ms, true).await
}

/// Poll with an explicit scroll policy; the default wrapper above preserves click/type behavior.
pub async fn poll_actionability_with_scroll(
    evaluate: impl Fn(String) -> BoxFuture<'static, Result<Value, String>>,
    selector: &str,
    timeout_ms: u64,
    allow_scroll: bool,
) -> Result<(f64, f64), ActionabilityFailure> {
    poll_actionability_with_deadline(
        evaluate,
        selector,
        OperationDeadline::new(timeout_ms),
        allow_scroll,
    )
    .await
}

/// Deadline-aware poll used by the registry and Chromium handle so focus and dispatch share the
/// caller's original operation budget rather than starting a second full timeout.
pub(crate) async fn poll_actionability_with_deadline(
    evaluate: impl Fn(String) -> BoxFuture<'static, Result<Value, String>>,
    selector: &str,
    deadline: OperationDeadline,
    allow_scroll: bool,
) -> Result<(f64, f64), ActionabilityFailure> {
    let script = actionability_script_with_scroll(selector, allow_scroll);

    // `absent` is true only after a completed Absent poll with no match seen so far. Its
    // initial false value is load-bearing: evaluator failures with ZERO completed polls
    // must retain the old generic timeout instead of claiming "did not match".
    let mut absent = false;
    let mut ever_matched = false;
    let mut last: Option<Box<str>> = None;

    loop {
        // Zero remaining is terminal before the first evaluator call as well as between polls.
        if deadline.is_expired() {
            break;
        }
        let remaining = deadline.remaining();
        let evaluated = tokio::time::timeout(remaining, evaluate(script.clone())).await;
        if deadline.is_expired() {
            break;
        }

        if let Ok(Ok(value)) = evaluated {
            match classify_actionability(&value) {
                ActionabilityStatus::Ready { x, y } => return Ok((x, y)),
                ActionabilityStatus::Multiple { count } => {
                    return Err(ActionabilityFailure::Multiple { count });
                }
                ActionabilityStatus::Absent => {
                    // Once any poll matched, a later transient Absent (navigation/frame
                    // swap) must not erase the fact that the selector DID match.
                    absent = !ever_matched;
                }
                ActionabilityStatus::Waiting { reason } => {
                    ever_matched = true;
                    absent = false;

                    if reason == CROSS_ORIGIN_FRAME_REASON {
                        return Err(cross_origin_actionability_failure(&value));
                    }

                    last = Some(reason.into_boxed_str());
                }
            }
        }
        // An evaluator failure is "not ready yet": a navigation between polls makes the
        // execution context briefly unreachable. It does not count as a completed poll.

        if deadline.is_expired() {
            break;
        }

        // The poll interval, bounded by the remaining deadline.
        tokio::time::sleep(deadline.remaining().min(Duration::from_millis(100))).await;
    }

    Err(deadline.actionability_timeout(last, absent))
}

/// The diagnosable actionability failures surfaced to interaction verbs.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ActionabilityFailure {
    /// The selector matched several elements (strict mode).
    #[error("matched multiple elements")]
    Multiple {
        /// The match count when the page reported one.
        count: Option<usize>,
    },
    /// A `>>` boundary crossed origins; same-origin contentDocument access cannot help.
    #[error("cross-origin frame not supported")]
    CrossOriginFrame,
    /// The same stable failure kind with a redacted, bounded frame diagnostic.
    #[error("cross-origin frame not supported at {frame_url}")]
    CrossOriginFrameWithUrl {
        /// Origin + pathname; credentials, query, and fragment are removed.
        frame_url: String,
    },
    /// The effective deadline passed.
    #[error("timed out after {timeout_ms} ms")]
    TimedOut {
        /// The timeout the poll really ran with.
        timeout_ms: u64,
        /// The last non-Ready Waiting reason observed, if any.
        last: Option<Box<str>>,
        /// True when completed polls never matched; false when no poll completed.
        absent: bool,
    },
}

/// The failure an interaction verb (`click`/`type_into`/`press_enter`) answers with (W4):
/// the diagnosable actionability shapes PLUS any other page failure, so the handle's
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
    /// A `>>` boundary crossed origins; no isolated CDP world is created in this wave.
    #[error("cross-origin frame not supported")]
    CrossOriginFrame,
    /// The same stable failure kind with a redacted, bounded frame diagnostic.
    #[error("cross-origin frame not supported at {frame_url}")]
    CrossOriginFrameWithUrl {
        /// Origin + pathname; credentials, query, and fragment are removed.
        frame_url: String,
    },
    /// The effective deadline passed.
    #[error("timed out after {timeout_ms} ms")]
    TimedOut {
        /// The timeout the verb really ran with.
        timeout_ms: u64,
        /// The last non-Ready Waiting reason observed, if any.
        last: Option<Box<str>>,
        /// True when completed polls never matched; false when no poll completed.
        absent: bool,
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
            ActionabilityFailure::CrossOriginFrame => Self::CrossOriginFrame,
            ActionabilityFailure::CrossOriginFrameWithUrl { frame_url } => {
                Self::CrossOriginFrameWithUrl { frame_url }
            }
            ActionabilityFailure::TimedOut {
                timeout_ms,
                last,
                absent,
            } => Self::TimedOut {
                timeout_ms,
                last,
                absent,
            },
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

/// The unsupported-frame sentence: an immediate capability verdict, never a misleading
/// generic timeout after every poll has failed to enter the frame.
#[must_use]
pub fn cross_origin_frame_sentence(tool: &str, selector: &str, browser_id: &str) -> String {
    let quoted = json!(selector).to_string();

    format!(
        "{tool} {quoted} in {browser_id}: cross-origin frame not supported; use a same-origin iframe."
    )
}

/// Include a safe frame destination when Chromium supplied one. The URL is redacted again at this
/// final boundary so direct callers cannot accidentally reintroduce userinfo, query, or fragment.
#[must_use]
pub fn cross_origin_frame_diagnostic_sentence(
    tool: &str,
    selector: &str,
    browser_id: &str,
    frame_url: &str,
) -> String {
    let quoted = json!(selector).to_string();
    let frame_url = json!(redact_frame_url(frame_url)).to_string();

    format!(
        "{tool} {quoted} in {browser_id}: cross-origin frame not supported at {frame_url}; navigate directly to the frame when appropriate, or use a same-origin iframe."
    )
}

/// The original generic timeout, retained when every evaluator call failed and no poll
/// completed. Unknown diagnostic reasons get their own bounded fallback below.
fn generic_actionability_timeout(
    tool: &str,
    quoted: &str,
    browser_id: &str,
    timeout_ms: u64,
) -> String {
    format!(
        "{tool} timed out after {timeout_ms} ms waiting for {quoted} in {browser_id}; raise \"timeoutMs\" or check the selector and the element's state."
    )
}

/// The timeout sentence branches on the diagnostic retained by [`poll_actionability`].
/// `last` is the final Waiting reason and `absent` says whether completed polls never
/// matched. `None + false` means no poll completed and keeps the original wording.
#[must_use]
pub fn actionability_timeout_sentence(
    tool: &str,
    selector: &str,
    browser_id: &str,
    timeout_ms: u64,
    last: Option<&str>,
    absent: bool,
) -> String {
    let quoted = json!(selector).to_string();

    if last.is_none() && !absent {
        return generic_actionability_timeout(tool, &quoted, browser_id, timeout_ms);
    }

    if absent {
        return format!(
            "{tool} {quoted} did not match any element in {browser_id} within {timeout_ms} ms; check the selector, or the element may live in an iframe."
        );
    }

    match last {
        Some(reason) if reason == CROSS_ORIGIN_FRAME_REASON => {
            cross_origin_frame_sentence(tool, selector, browser_id)
        }
        Some("not-visible" | "empty-box") => format!(
            "{tool} {quoted} is not visible in {browser_id}; it may be hidden behind a tab, a menu, or display:none."
        ),
        Some("not-hit-target") => format!(
            "{tool} {quoted} is covered by another element or outside the viewport in {browser_id}."
        ),
        Some("disabled") => format!("{tool} {quoted} is disabled in {browser_id}."),
        Some("scrolled") => format!(
            "{tool} {quoted} could not be scrolled into view in {browser_id} within {timeout_ms} ms."
        ),
        Some(reason) => {
            let reason = json!(reason).to_string();

            format!(
                "{tool} timed out after {timeout_ms} ms waiting for {quoted} in {browser_id}; last actionability reason was {reason}."
            )
        }
        None => generic_actionability_timeout(tool, &quoted, browser_id, timeout_ms),
    }
}
