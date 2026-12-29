//! Mouse observation and manipulation (S9): centre hover, bounded source→target drag plans, and
//! direct viewport-coordinate clicks. The plans carry explicit CDP button/buttons masks so a drag
//! cannot leak a pressed button into
//! hover, and the final release always clears the left-button mask.

use super::{EngineError, KeyModifiers, MouseButton};

/// Default number of mouseMoved steps from source centre to target centre (including the target).
pub const DEFAULT_DRAG_STEPS: usize = 16;
/// Hard ceiling for direct callers; prevents a slow renderer from producing an unbounded event flood.
pub const MAX_DRAG_STEPS: usize = 64;
/// Inclusive viewport-coordinate ceiling, matching the harness viewport dimension bound.
pub const CLICK_COORDINATE_MAX: f64 = 4_096.0;

/// One viewport-coordinate click. Unlike selector clicks, no actionability centre is resolved;
/// the supplied CSS-pixel point is dispatched directly through the existing mouse plan.
#[derive(Debug, Clone, PartialEq)]
pub struct ClickAtSpec {
    pub x: f64,
    pub y: f64,
    pub button: MouseButton,
    pub double_click: bool,
    /// Keyboard modifiers are CDP modifier bits, never the pressed `buttons` mask.
    pub modifiers: KeyModifiers,
}

impl ClickAtSpec {
    /// Reject non-finite and out-of-viewport coordinates before any mouse command is dispatched.
    pub fn validate(&self) -> Result<(), EngineError> {
        for (name, coordinate) in [("x", self.x), ("y", self.y)] {
            if !coordinate.is_finite() || !(0.0..=CLICK_COORDINATE_MAX).contains(&coordinate) {
                return Err(EngineError::new(format!(
                    "browser clickAt \"{name}\" must be a finite CSS-pixel coordinate between 0 and {CLICK_COORDINATE_MAX}; received {coordinate}."
                )));
            }
        }
        Ok(())
    }
}

/// Strict selector whose centre receives one hover move.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HoverSpec {
    pub selector: String,
}

/// Strict source/target selectors and the bounded drag resolution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DragSpec {
    pub source: String,
    pub target: String,
    pub steps: usize,
}

impl Default for DragSpec {
    fn default() -> Self {
        Self {
            source: String::new(),
            target: String::new(),
            steps: DEFAULT_DRAG_STEPS,
        }
    }
}

impl DragSpec {
    /// Validate the event-count bound before any mouse command is dispatched.
    pub fn validate(&self) -> Result<(), EngineError> {
        validate_drag_steps(self.steps)
    }
}

/// Validate the bounded drag step count.
pub fn validate_drag_steps(steps: usize) -> Result<(), EngineError> {
    if !(1..=MAX_DRAG_STEPS).contains(&steps) {
        return Err(EngineError::new(format!(
            "browser drag steps must be between 1 and {MAX_DRAG_STEPS}; received {steps}."
        )));
    }
    Ok(())
}

/// CDP-independent mouse event kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DragEventKind {
    MouseMoved,
    MousePressed,
    MouseReleased,
}

/// One mouse event with its complete button state.
#[derive(Debug, Clone, PartialEq)]
pub struct DragEvent {
    pub kind: DragEventKind,
    pub x: f64,
    pub y: f64,
    /// `None` for an unpressed hover; drag moves retain left, and pressed/released identify the
    /// button being changed. Chromium requires the pressed button on native HTML5 drag moves.
    pub button: Option<MouseButton>,
    /// CDP pressed-button mask: left=1, right=2, middle=4, none=0.
    pub buttons: i64,
    pub click_count: i64,
}

fn finite_point(x: f64, y: f64) -> Result<(), EngineError> {
    if !x.is_finite() || !y.is_finite() {
        return Err(EngineError::new(
            "browser pointer coordinates must be finite CSS pixels.",
        ));
    }
    Ok(())
}

/// One hover move at an actionability centre: no button is pressed.
pub fn hover_event(x: f64, y: f64) -> Result<DragEvent, EngineError> {
    finite_point(x, y)?;
    Ok(DragEvent {
        kind: DragEventKind::MouseMoved,
        x,
        y,
        button: None,
        buttons: 0,
        click_count: 0,
    })
}

/// Build a complete left-button drag. The first move hovers the source, the press sets left=1,
/// every intermediate move retains `button: left` with buttons=1 so Chromium emits native
/// dragstart/dragover/drop, and release clears the mask. `steps` includes the final target move
/// and is bounded by [`MAX_DRAG_STEPS`].
pub fn drag_event_plan(
    source: (f64, f64),
    target: (f64, f64),
    steps: usize,
) -> Result<Vec<DragEvent>, EngineError> {
    validate_drag_steps(steps)?;
    finite_point(source.0, source.1)?;
    finite_point(target.0, target.1)?;

    let mut events = vec![
        hover_event(source.0, source.1)?,
        DragEvent {
            kind: DragEventKind::MousePressed,
            x: source.0,
            y: source.1,
            button: Some(MouseButton::Left),
            buttons: 1,
            click_count: 1,
        },
    ];

    for step in 1..=steps {
        // Integer step arithmetic avoids accumulating floating-point error across bounded moves.
        let fraction = step as f64 / steps as f64;
        events.push(DragEvent {
            kind: DragEventKind::MouseMoved,
            x: source.0 + (target.0 - source.0) * fraction,
            y: source.1 + (target.1 - source.1) * fraction,
            // CDP's mouseMoved button is the currently pressed button, not a newly changed one.
            // Leaving it None makes Chromium discard the native HTML5 drag sequence despite buttons=1.
            button: Some(MouseButton::Left),
            buttons: 1,
            click_count: 0,
        });
    }

    events.push(DragEvent {
        kind: DragEventKind::MouseReleased,
        x: target.0,
        y: target.1,
        button: Some(MouseButton::Left),
        buttons: 0,
        click_count: 1,
    });
    Ok(events)
}
