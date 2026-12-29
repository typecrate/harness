//! Explicit document and inner-container scrolling (S2): absolute top/bottom, relative `by`,
//! absolute `to`, optional strict-selector centring, and an optional scrollable `container`.
//! All coordinates are finite CSS pixels. The pure destination calculator, clamping, and response
//! parsers are browser-free so document and element geometry share exactly the same arithmetic.

use serde_json::Value;

use super::{EngineError, scroll_offset_result};

/// The four public scroll modes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ScrollTarget {
    /// Absolute target origin `(0, 0)` for the document or selected container.
    #[default]
    Top,
    /// Absolute target bottom; Chromium clamps to the maximum legal offset.
    Bottom,
    /// Add finite `x`/`y` deltas to the current offset (missing axes default to zero).
    By,
    /// Move to finite absolute `x`/`y` (a missing axis preserves the current axis).
    To,
}

impl ScrollTarget {
    /// Parse the public-door spelling.
    pub fn parse(value: &str) -> Result<Self, EngineError> {
        match value {
            "top" => Ok(Self::Top),
            "bottom" => Ok(Self::Bottom),
            "by" => Ok(Self::By),
            "to" => Ok(Self::To),
            _ => Err(EngineError::new(format!(
                "browser scroll to must be \"top\", \"bottom\", \"by\", or \"to\"; received {value:?}."
            ))),
        }
    }

    /// Stable wire spelling for later public integration.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Top => "top",
            Self::Bottom => "bottom",
            Self::By => "by",
            Self::To => "to",
        }
    }
}

/// Public-ready S2 arguments. Coordinates are optional so one axis can move independently.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ScrollSpec {
    pub to: ScrollTarget,
    pub x: Option<f64>,
    pub y: Option<f64>,
    /// Optional strict selector to centre before applying the requested document destination.
    pub selector: Option<String>,
    /// Optional strict selector of the element whose own scroll offsets move. Mutually exclusive
    /// with `selector`; when present, `x`/`y` address `scrollLeft`/`scrollTop`, not the window.
    pub container: Option<String>,
}

impl ScrollSpec {
    /// Reject NaN/infinite direct-call coordinates and empty relative/absolute requests.
    pub fn validate(&self) -> Result<(), EngineError> {
        if self.selector.is_some() && self.container.is_some() {
            return Err(EngineError::new(
                "browser scroll selector and container are mutually exclusive; centre selector or scroll container, not both.",
            ));
        }
        if self
            .container
            .as_deref()
            .is_some_and(|selector| selector.trim().is_empty())
        {
            return Err(EngineError::new(
                "browser scroll container must be a non-empty CSS selector.",
            ));
        }
        if self.x.is_some_and(|x| !x.is_finite()) || self.y.is_some_and(|y| !y.is_finite()) {
            return Err(EngineError::new(
                "browser scroll x and y must be finite CSS-pixel numbers.",
            ));
        }
        if matches!(self.to, ScrollTarget::By | ScrollTarget::To)
            && self.x.is_none()
            && self.y.is_none()
        {
            return Err(EngineError::new(format!(
                "browser scroll to \"{}\" needs a finite x or y coordinate.",
                self.to.as_str()
            )));
        }
        Ok(())
    }
}

/// Complete document OR element geometry used to calculate and verify a scroll. For elements,
/// `viewportWidth/Height` are the clientWidth/clientHeight supplied by the container parser.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct ScrollState {
    pub x: f64,
    pub y: f64,
    pub scroll_width: f64,
    pub scroll_height: f64,
    pub viewport_width: f64,
    pub viewport_height: f64,
}

/// Actual post-scroll geometry of one inner container. The door nests this under the additive
/// `containerScroll` receipt key so the legacy document `scrollY` fields keep their meaning.
#[derive(Debug, Clone, PartialEq)]
pub struct ScrollContainerReport {
    /// Selector identity, capped at the public 512-character selector ceiling.
    pub selector: String,
    pub scroll_left: f64,
    pub scroll_top: f64,
    pub scroll_width: f64,
    pub scroll_height: f64,
    pub client_width: f64,
    pub client_height: f64,
    /// True within one CSS pixel of the element's maximum vertical offset.
    pub at_bottom: bool,
    /// True within one CSS pixel of the element's maximum horizontal offset.
    pub at_right: bool,
}

/// Public-ready post-action scroll receipt. Legacy fields always describe the DOCUMENT, even
/// when an additive container receipt is present.
#[derive(Debug, Clone, PartialEq)]
pub struct ScrollReport {
    pub scroll_y: f64,
    pub scroll_height: f64,
    pub viewport_height: f64,
    /// True within one CSS pixel of the document's maximum vertical offset.
    pub at_bottom: bool,
    pub container: Option<ScrollContainerReport>,
}

impl ScrollState {
    /// Validate every geometry component before it can poison a destination or receipt.
    pub fn validate(self) -> Result<Self, EngineError> {
        let values = [
            self.x,
            self.y,
            self.scroll_width,
            self.scroll_height,
            self.viewport_width,
            self.viewport_height,
        ];
        if values.into_iter().any(|value| !value.is_finite()) {
            return Err(EngineError::new(
                "browser scroll geometry must contain only finite CSS-pixel numbers.",
            ));
        }
        Ok(self)
    }

    /// Validate element geometry as well as finite numbers. Negative scroll extent/client sizes
    /// are impossible for a real element and would otherwise produce a misleading clamp.
    pub fn validate_container(self) -> Result<Self, EngineError> {
        let state = self.validate()?;
        if [
            state.scroll_width,
            state.scroll_height,
            state.viewport_width,
            state.viewport_height,
        ]
        .into_iter()
        .any(|value| value < 0.0)
        {
            return Err(EngineError::new(
                "browser scroll container geometry has a negative scroll extent or client size.",
            ));
        }
        Ok(state)
    }

    /// Clamp a requested destination to document OR element bounds. The same pure arithmetic is
    /// used for both because `viewportWidth/Height` are the document viewport or element client
    /// size respectively; Chromium performs the native clamp for live calls.
    #[must_use]
    pub fn clamped(mut self) -> Self {
        let max_x = (self.scroll_width - self.viewport_width).max(0.0);
        let max_y = (self.scroll_height - self.viewport_height).max(0.0);
        self.x = self.x.clamp(0.0, max_x);
        self.y = self.y.clamp(0.0, max_y);
        self
    }

    /// Build the truthful DOCUMENT post-action receipt from actual post-scroll geometry.
    #[must_use]
    pub fn report(self) -> ScrollReport {
        ScrollReport {
            scroll_y: self.y,
            scroll_height: self.scroll_height,
            viewport_height: self.viewport_height,
            at_bottom: self.y + self.viewport_height >= self.scroll_height - 1.0,
            container: None,
        }
    }

    /// Build an additive ELEMENT receipt without redefining the legacy document fields above.
    #[must_use]
    pub fn container_report(self, selector: &str) -> ScrollContainerReport {
        ScrollContainerReport {
            // Direct engine callers can exceed the door's selector ceiling; never leak an
            // unbounded identity string into an otherwise small interaction receipt.
            selector: selector.chars().take(512).collect(),
            scroll_left: self.x,
            scroll_top: self.y,
            scroll_width: self.scroll_width,
            scroll_height: self.scroll_height,
            client_width: self.viewport_width,
            client_height: self.viewport_height,
            at_bottom: self.y + self.viewport_height >= self.scroll_height - 1.0,
            at_right: self.x + self.viewport_width >= self.scroll_width - 1.0,
        }
    }
}

/// Calculate a destination from actual pre-scroll geometry. `Bottom` deliberately requests the
/// scroll height and lets the browser clamp; this also handles documents shorter than the viewport.
///
/// # Errors
///
/// Invalid spec coordinates, non-finite geometry, or a non-finite computed destination.
pub fn scroll_destination(
    spec: &ScrollSpec,
    state: ScrollState,
) -> Result<(f64, f64), EngineError> {
    spec.validate()?;
    // Container calls feed element scroll offsets/client sizes through this SAME calculator;
    // document calls retain their original finite-only validation and receipt behavior.
    let state = if spec.container.is_some() {
        state.validate_container()?
    } else {
        state.validate()?
    };
    let (x, y) = match spec.to {
        ScrollTarget::Top => (0.0, 0.0),
        ScrollTarget::Bottom => (state.x, state.scroll_height),
        ScrollTarget::By => (
            state.x + spec.x.unwrap_or(0.0),
            state.y + spec.y.unwrap_or(0.0),
        ),
        ScrollTarget::To => (spec.x.unwrap_or(state.x), spec.y.unwrap_or(state.y)),
    };
    scroll_offset_result(x, y, "browser scroll computed a non-finite destination")
}

/// Read all geometry in one evaluation so x/y and document dimensions cannot come from different
/// renderer states.
#[must_use]
pub const fn scroll_metrics_script() -> &'static str {
    r#"(() => {
        const root = document.documentElement;
        const body = document.body;
        return {
            x: window.scrollX,
            y: window.scrollY,
            scrollWidth: Math.max(root ? root.scrollWidth : 0, body ? body.scrollWidth : 0),
            scrollHeight: Math.max(root ? root.scrollHeight : 0, body ? body.scrollHeight : 0),
            viewportWidth: window.innerWidth,
            viewportHeight: window.innerHeight
        };
    })()"#
}

/// Decode and validate the metrics evaluator response.
pub fn parse_scroll_state(value: &Value) -> Result<ScrollState, EngineError> {
    let number = |key: &str| {
        value
            .get(key)
            .and_then(Value::as_f64)
            .ok_or_else(|| EngineError::new(format!("browser scroll geometry is missing {key}.")))
    };

    ScrollState {
        x: number("x")?,
        y: number("y")?,
        scroll_width: number("scrollWidth")?,
        scroll_height: number("scrollHeight")?,
        viewport_width: number("viewportWidth")?,
        viewport_height: number("viewportHeight")?,
    }
    .validate()
}

/// Resolve a container through the existing strict same-origin-frame-aware grammar WITHOUT
/// actionability hit-testing or `scrollIntoView`. Client sizes occupy the pure calculator's
/// viewport fields only after parsing; the wire names remain explicit element geometry.
#[must_use]
pub fn container_metrics_script(selector: &str) -> String {
    let mut script = super::actionability::selector_resolver_prefix(selector);
    script.push_str(
        r#"    const resolved = resolve();
    if (resolved.status !== 'ready') return resolved;
    const el = resolved.el;
    return {
        status: 'ready',
        x: el.scrollLeft,
        y: el.scrollTop,
        scrollWidth: el.scrollWidth,
        scrollHeight: el.scrollHeight,
        clientWidth: el.clientWidth,
        clientHeight: el.clientHeight,
        scrollable: el.scrollWidth > el.clientWidth || el.scrollHeight > el.clientHeight,
        canScroll: typeof el.scrollTo === 'function'
    };
})()"#,
    );
    script
}

/// Decode one element's actual geometry. Missing/non-numeric values and negative extents are
/// refused instead of being coerced into a plausible but false destination or receipt.
pub fn parse_container_scroll_state(
    value: &Value,
    selector: &str,
) -> Result<ScrollState, EngineError> {
    let can_scroll = value
        .get("canScroll")
        .and_then(Value::as_bool)
        .ok_or_else(|| {
            EngineError::new("browser scroll container returned an invalid scrollTo capability.")
        })?;
    if !can_scroll {
        return Err(EngineError::new(format!(
            "browser scroll container {selector:?} does not support element.scrollTo."
        )));
    }
    let scrollable = value
        .get("scrollable")
        .and_then(Value::as_bool)
        .ok_or_else(|| {
            EngineError::new("browser scroll container returned invalid scrollability geometry.")
        })?;
    if !scrollable {
        return Err(EngineError::new(format!(
            "browser scroll container {selector:?} is not scrollable; scrollWidth/scrollHeight must exceed clientWidth/clientHeight on at least one axis."
        )));
    }

    let number = |key: &str| {
        value.get(key).and_then(Value::as_f64).ok_or_else(|| {
            EngineError::new(format!(
                "browser scroll container geometry is missing {key}."
            ))
        })
    };

    ScrollState {
        x: number("x")?,
        y: number("y")?,
        scroll_width: number("scrollWidth")?,
        scroll_height: number("scrollHeight")?,
        viewport_width: number("clientWidth")?,
        viewport_height: number("clientHeight")?,
    }
    .validate_container()
}

/// Apply an instant destination to the resolved element itself. No window or descendant
/// `scrollIntoView` call participates, so resolving an offscreen container cannot move the page.
#[must_use]
pub fn perform_container_scroll_script(selector: &str, x: f64, y: f64) -> String {
    let mut script = super::actionability::selector_resolver_prefix(selector);
    script.push_str(&format!(
        r#"    const resolved = resolve();
    if (resolved.status !== 'ready') return resolved;
    const el = resolved.el;
    if (typeof el.scrollTo !== 'function') return {{ status: 'waiting', reason: 'unsupported-scroll-target' }};
    el.scrollTo({{ left: {x}, top: {y}, behavior: 'instant' }});
    return {{ status: 'ready' }};
}})()"#
    ));
    script
}

/// Centre a strict frame-aware selector after D1 actionability has positioned it. `instant`
/// prevents a page's CSS `scroll-behavior: smooth` from making the subsequent receipt early.
#[must_use]
pub fn center_scroll_script(selector: &str) -> String {
    let mut script = super::actionability::selector_resolver_prefix(selector);
    script.push_str(
        r#"    const resolved = resolve();
    if (resolved.status !== 'ready') return resolved;
    resolved.el.scrollIntoView({ block: 'center', inline: 'nearest', behavior: 'instant' });
    return { status: 'ready', x: 0, y: 0 };
})()"#,
    );
    script
}

/// Perform an absolute scroll and leave receipt measurement to a separate read.
#[must_use]
pub fn perform_scroll_script(x: f64, y: f64) -> String {
    format!("window.scrollTo({{ left: {x}, top: {y}, behavior: 'instant' }}); true")
}
