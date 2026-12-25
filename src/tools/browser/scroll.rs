//! Explicit document scrolling (S2): absolute top/bottom, relative `by`, absolute `to`, and an
//! optional strict selector centred through the existing D1 actionability path. All coordinates
//! are finite CSS pixels. The pure destination calculator and response parser are browser-free.

use serde_json::Value;

use super::{EngineError, scroll_offset_result};

/// The four public scroll modes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ScrollTarget {
    /// Absolute document origin `(0, 0)`.
    #[default]
    Top,
    /// Absolute document bottom; Chromium clamps to the maximum legal offset.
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
    /// Optional strict selector to centre before applying the requested destination.
    pub selector: Option<String>,
}

impl ScrollSpec {
    /// Reject NaN/infinite direct-call coordinates and empty relative/absolute requests.
    pub fn validate(&self) -> Result<(), EngineError> {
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

/// Complete main-frame geometry used to calculate and verify a scroll.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct ScrollState {
    pub x: f64,
    pub y: f64,
    pub scroll_width: f64,
    pub scroll_height: f64,
    pub viewport_width: f64,
    pub viewport_height: f64,
}

/// Public-ready post-action scroll receipt.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ScrollReport {
    pub scroll_y: f64,
    pub scroll_height: f64,
    pub viewport_height: f64,
    /// True within one CSS pixel of the document's maximum vertical offset.
    pub at_bottom: bool,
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

    /// Clamp a requested destination to Chromium's document bounds (used by the deterministic
    /// stub; the real browser performs the same clamp natively).
    #[must_use]
    pub fn clamped(mut self) -> Self {
        let max_x = (self.scroll_width - self.viewport_width).max(0.0);
        let max_y = (self.scroll_height - self.viewport_height).max(0.0);
        self.x = self.x.clamp(0.0, max_x);
        self.y = self.y.clamp(0.0, max_y);
        self
    }

    /// Build the truthful post-action receipt from actual post-scroll geometry.
    #[must_use]
    pub fn report(self) -> ScrollReport {
        ScrollReport {
            scroll_y: self.y,
            scroll_height: self.scroll_height,
            viewport_height: self.viewport_height,
            at_bottom: self.y + self.viewport_height >= self.scroll_height - 1.0,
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
    let state = state.validate()?;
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
