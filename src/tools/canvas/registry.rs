//! The canvas instance registry (TS `canvas/instances.ts`, the whole file): UUID v4 ids,
//! the cap, the retained scenes, the per-entry queue, the batch validation,
//! and the render path `userView` runs through the renderer seam.
//!
//! WHY PER-HARNESS (PER SESSION HERE)
//! ----------------------------------
//! The browser family's doctrine, copied on purpose: an instance belongs to the harness
//! that minted it. Two harnesses in one process mint independent UUIDs, and one
//! harness's `dispose()` drops exactly ITS scenes. A canvas is data, so there is no
//! external resource to close and no process-wide door — dropping the scenes IS the
//! teardown. This crate serves every conversation through one store, so the per-harness
//! map is per-session ([`super::hosts::CanvasHostMap`], the W4b precedent).
//!
//! WHY A PER-ENTRY QUEUE
//! ---------------------
//! Two threads share one harness, and a drawing is a DOCUMENT mutation. Without a queue
//! a `userView` could rasterize a scene in the middle of a batch, and a draw after a
//! clear could land before it. So every mutation and every render of ONE canvas runs on
//! that canvas's own queue, in order:
//!   - the queue is a `tokio::sync::Mutex` per entry: a task's rejection cannot poison
//!     the tasks behind it (the TS stored-chain's swallow, structurally), and the caller
//!     keeps its own error;
//!   - `render` is ON the queue, so a slow look serializes against the writes behind it;
//!   - `kill` drains the entry's queue, marks the entry dead, and removes it, so a render
//!     in flight finishes before the id goes away;
//!   - `killAll` kills in parallel, because one wedged render must not hold the other
//!     canvases' kills behind it;
//!   - queued tasks re-check liveness when their turn comes.
//!
//! WHY VALIDATION LIVES HERE AND NOT ONLY IN THE SCHEMA
//! ---------------------------------------------------
//! The runtime's schema validation is structural, and §5.2's per-op rules (which fields a
//! `text` op may carry, which colors are legal, the path charset, the coordinate bounds)
//! are body rules so each refusal can name `ops[i].<field>`, the op type and the fix. The
//! schema's `pattern` on an id is not enforced at all by the runtime door, so the shape of
//! the `canvas-<uuid>`/legacy `canvas-N` grammar is re-checked here too.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use futures_util::future::{BoxFuture, join_all};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use crate::config::BrowserOptions;
use crate::tools::InstanceOwner;
use crate::tools::browser::{CaptureSpec, CapturedImage, EngineError};
use crate::tools::canvas::render::{
    CanvasRenderError, CanvasRenderRequest, CanvasRenderSession, CanvasRenderer,
    DEFAULT_CANVAS_RENDER_TIMEOUT_MS, EngineCanvasRenderer, canvas_fit_labels,
};
use crate::tools::canvas::scene::{
    CANVAS_DEFAULT_BACKGROUND, CANVAS_DEFAULT_HEIGHT, CANVAS_DEFAULT_WIDTH, CANVAS_MIN_DIMENSION,
    CANVAS_OP_TYPES, COORDINATE_BOUND, CanvasOp, CanvasPoint, CanvasRect, CanvasRegion,
    CanvasScene, FONT_FAMILIES, FONT_SIZE_MAX, FONT_SIZE_MIN, FONT_WEIGHTS, MAX_POLYGON_POINTS,
    MAX_TEXT_CHARS, MIN_POLYGON_POINTS, OPACITY_MAX, SIZE_BOUND, STROKE_WIDTH_MAX, TEXT_ANCHORS,
    default_stroke, format_number, scene_bytes,
};
use crate::tools::canvas::svg::{
    PATH_DATA_RULE, canvas_color_rule, is_valid_path_data, normalize_background,
    normalize_canvas_color, op_geometry,
};
use crate::tools::fit::{CaptureSink, fit_screenshot};

// ---------------------------------------------------------------------------
// The sentences (§5.1, §8.7) — one constant each, so a test can pin the exact text
// ---------------------------------------------------------------------------

/// A disposed harness does not re-spawn canvases (TS `CANVAS_DISPOSED_MESSAGE`).
pub const CANVAS_DISPOSED_MESSAGE: &str = "canvas cannot start an instance: this harness is disposed, and a disposed harness does not re-spawn canvases.";

/// The configured bounds the registry enforces, with every floor the TS factory applies
/// (a `maxInstances: 0` reads as "one at a time", never "unbounded"; a ceiling below the
/// 64 floor would make every legal dimension illegal, so the floor wins).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CanvasBounds {
    /// Live canvases one registry may hold.
    pub max_instances: usize,
    /// The `start` width ceiling.
    pub max_width: u64,
    /// The `start` height ceiling.
    pub max_height: u64,
    /// The batch ceiling.
    pub max_ops_per_call: usize,
    /// The scene op ceiling.
    pub max_scene_ops: usize,
    /// The serialized scene byte ceiling.
    pub max_scene_bytes: usize,
}

impl CanvasBounds {
    /// The bounds a deployment's canvas options resolve to. The env loader already
    /// defaults and range-checks every knob; this is the registry's own floor belt (TS's
    /// `boundedInteger` + the `CANVAS_MIN_DIMENSION` max on the ceilings).
    #[must_use]
    pub fn from_options(options: &crate::config::CanvasOptions) -> Self {
        Self {
            max_instances: usize::try_from(options.max_instances.max(1)).unwrap_or(usize::MAX),
            max_width: options.max_width.max(CANVAS_MIN_DIMENSION),
            max_height: options.max_height.max(CANVAS_MIN_DIMENSION),
            max_ops_per_call: usize::try_from(options.max_ops_per_call.max(1))
                .unwrap_or(usize::MAX),
            max_scene_ops: usize::try_from(options.max_scene_ops.max(1)).unwrap_or(usize::MAX),
            max_scene_bytes: usize::try_from(options.max_scene_bytes.max(1)).unwrap_or(usize::MAX),
        }
    }
}

// The two cancellation sentences. A cancelled call is not a failed one, and a reader who
// sees "could not render" will reach for `timeoutMs` when the truth is that they stopped
// the run. `pub(crate)` because the `userView` door's cancellation race answers the same
// sentence.
pub(crate) fn draw_cancelled_message(id: &str) -> String {
    format!("userDraw in {id} was cancelled.")
}

pub(crate) fn view_cancelled_message(id: &str) -> String {
    format!("userView of {id} was cancelled.")
}

// ---------------------------------------------------------------------------
// Small total helpers
// ---------------------------------------------------------------------------

/// A value quoted back in a refusal, never a stack: the JSON spelling.
fn quoted(value: &Value) -> String {
    value.to_string()
}

/// The detail of a raw renderer failure, bounded the way the browser registry bounds one:
/// one readable clause, and the actionable word survives the slice.
fn detail_of(detail: &str) -> String {
    detail
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .chars()
        .take(200)
        .collect()
}

/// The one place an id is checked, so every op reports the same two shapes of mistake:
/// a value that is not a `canvas-<uuid>` (or legacy `canvas-N`) at all, and one this harness
/// never issued. Prefix-aware parsing is required because the UUID suffix has hyphens.
fn is_canvas_id(id: &str) -> bool {
    crate::ids::is_instance_id(id, "canvas-")
}

/// `capitalize` for the dimension lever sentence (`maxWidth`/`maxHeight`).
fn capitalize(name: &str) -> String {
    let mut characters = name.chars();

    match characters.next() {
        Some(first) => first.to_uppercase().collect::<String>() + characters.as_str(),
        None => String::new(),
    }
}

fn background_sentence(value: &Value) -> String {
    format!(
        "canvas \"background\" must be \"#rgb\", \"#rrggbb\" or \"transparent\"; got {}.",
        quoted(value)
    )
}

// ---------------------------------------------------------------------------
// The op vocabulary table (§5.2's per-type rules, as DATA)
// ---------------------------------------------------------------------------

/// One field's rule. The kind IS the rule, so the sentence and the check cannot drift.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FieldKind {
    /// Finite, [-1e6, 1e6].
    Coordinate,
    /// Finite, [0, 1e6].
    Size,
    /// Finite, [0, 256].
    StrokeWidth,
    /// Finite, [0, 1].
    Opacity,
    /// Finite, [1, 512].
    FontSize,
    /// A canvas color.
    Color,
    /// A charset-gated path.
    Path,
    /// A non-empty string ≤ 4096.
    Text,
    /// A list of points.
    Points,
    /// One of the three families.
    FontFamily,
    /// One of the three anchors.
    Anchor,
    /// One of the two weights.
    Weight,
}

/// The per-type rules: the fields the op cannot omit, and every field the op MAY carry
/// (required or optional — a key outside the map is a refusal, never a silent ignore).
/// The field ORDER is the table order the serializer and the refusal sentences quote.
fn op_rules(
    op_type: &str,
) -> (
    &'static [&'static str],
    &'static [(&'static str, FieldKind)],
) {
    match op_type {
        "line" => (
            &["x1", "y1", "x2", "y2"],
            &[
                ("x1", FieldKind::Coordinate),
                ("y1", FieldKind::Coordinate),
                ("x2", FieldKind::Coordinate),
                ("y2", FieldKind::Coordinate),
                ("stroke", FieldKind::Color),
                ("strokeWidth", FieldKind::StrokeWidth),
                ("opacity", FieldKind::Opacity),
            ],
        ),
        "rect" => (
            &["x", "y", "width", "height"],
            &[
                ("x", FieldKind::Coordinate),
                ("y", FieldKind::Coordinate),
                ("width", FieldKind::Size),
                ("height", FieldKind::Size),
                ("rx", FieldKind::Size),
                ("ry", FieldKind::Size),
                ("fill", FieldKind::Color),
                ("stroke", FieldKind::Color),
                ("strokeWidth", FieldKind::StrokeWidth),
                ("opacity", FieldKind::Opacity),
            ],
        ),
        "ellipse" => (
            &["cx", "cy", "rx", "ry"],
            &[
                ("cx", FieldKind::Coordinate),
                ("cy", FieldKind::Coordinate),
                ("rx", FieldKind::Size),
                ("ry", FieldKind::Size),
                ("fill", FieldKind::Color),
                ("stroke", FieldKind::Color),
                ("strokeWidth", FieldKind::StrokeWidth),
                ("opacity", FieldKind::Opacity),
            ],
        ),
        "polygon" => (
            &["points"],
            &[
                ("points", FieldKind::Points),
                ("fill", FieldKind::Color),
                ("stroke", FieldKind::Color),
                ("strokeWidth", FieldKind::StrokeWidth),
                ("opacity", FieldKind::Opacity),
            ],
        ),
        "path" => (
            &["d"],
            &[
                ("d", FieldKind::Path),
                ("fill", FieldKind::Color),
                ("stroke", FieldKind::Color),
                ("strokeWidth", FieldKind::StrokeWidth),
                ("opacity", FieldKind::Opacity),
            ],
        ),
        _ => (
            &["x", "y", "text"],
            &[
                ("x", FieldKind::Coordinate),
                ("y", FieldKind::Coordinate),
                ("text", FieldKind::Text),
                ("fontSize", FieldKind::FontSize),
                ("fontFamily", FieldKind::FontFamily),
                ("anchor", FieldKind::Anchor),
                ("weight", FieldKind::Weight),
                ("fill", FieldKind::Color),
                ("opacity", FieldKind::Opacity),
            ],
        ),
    }
}

/// The field list a refusal quotes, in table order (never sorted).
fn field_list(op_type: &str) -> String {
    op_rules(op_type)
        .1
        .iter()
        .map(|(field, _)| *field)
        .collect::<Vec<_>>()
        .join(", ")
}

// ---------------------------------------------------------------------------
// The entry and the state
// ---------------------------------------------------------------------------

/// One canvas, and the queue that serializes its work. `dead` is set by `kill`/`dispose`
/// BEFORE the entry leaves the map, so a task that was already queued refuses when its
/// turn comes instead of painting on a scene nobody can look at.
struct Entry {
    id: String,
    scene: Mutex<CanvasScene>,
    started_at: u64,
    /// Original creator metadata; later draw/clear/render calls never replace it.
    owner: InstanceOwner,
    queue: tokio::sync::Mutex<()>,
    dead: AtomicBool,
}

struct State {
    /// Insertion order — the order the agent started them in.
    entries: Vec<Arc<Entry>>,
    issued: u64,
    disposed: bool,
}

impl std::fmt::Debug for CanvasRegistry {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CanvasRegistry")
            .field("bounds", &self.bounds)
            .field("live", &self.size())
            .finish_non_exhaustive()
    }
}

// ---------------------------------------------------------------------------
// The factory (§8.1)
// ---------------------------------------------------------------------------

/// `start` input: the model's raw arguments (the registry owns the validation and the
/// normalization — one place, so the schema bounds and the refusal sentences cannot
/// disagree).
#[derive(Debug, Clone, Default)]
pub struct CanvasStartInput {
    /// The raw `width`.
    pub width: Option<Value>,
    /// The raw `height`.
    pub height: Option<Value>,
    /// The raw `background`.
    pub background: Option<Value>,
}

/// What `start` answers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CanvasStartResult {
    /// The minted id.
    pub id: String,
    /// The width.
    pub width: u64,
    /// The height.
    pub height: u64,
    /// The normalized background.
    pub background: String,
    /// Always 0.
    pub revision: u64,
    /// Always 0.
    pub ops: usize,
}

/// One live canvas as `list` reports it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CanvasSummary {
    /// The id.
    pub id: String,
    /// The width.
    pub width: u64,
    /// The height.
    pub height: u64,
    /// The background.
    pub background: String,
    /// The revision.
    pub revision: u64,
    /// The op count.
    pub ops: usize,
    /// Millis since the Unix epoch when the canvas started.
    pub started_at: u64,
    /// Original creator metadata for the host inventory API; omitted from model receipts.
    pub owner: InstanceOwner,
}

/// What `clear` answers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CanvasClearResult {
    /// The id.
    pub id: String,
    /// The new revision.
    pub revision: u64,
}

/// `draw` input: the raw batch (validation happens INSIDE the entry's queue, so the
/// revision the `expects` check compares against is the one the batch applies to).
#[derive(Clone)]
pub struct CanvasDrawInput {
    /// The canvas id.
    pub id: String,
    /// The raw batch.
    pub ops: Value,
    /// The raw stale-write guard.
    pub expects: Option<Value>,
    /// The call's cancellation token.
    pub signal: Option<CancellationToken>,
}

/// What `draw` answers (TS `UserDrawResult`).
#[derive(Debug, Clone, PartialEq)]
pub struct CanvasDrawResult {
    /// The surface id.
    pub surface_id: String,
    /// The applied count.
    pub applied: usize,
    /// The new revision.
    pub revision: u64,
    /// Ops on the canvas after this batch — the cap counter the model needs before it
    /// plans its next batch.
    pub scene_ops: usize,
    /// The batch's boxes unioned and clipped; `null` only when every op is degenerate.
    pub bounds: Option<CanvasRect>,
    /// True when any op's geometry reached beyond the canvas (PRE-clip overhang).
    pub clipped: bool,
}

/// `render` input: the target bytes already clamped by the caller (the media profile
/// belongs to the attachment pipeline), the region and the timeout raw (the registry
/// validates the region against the live scene).
#[derive(Clone)]
pub struct CanvasRenderInput {
    /// The canvas id.
    pub id: String,
    /// The raw region.
    pub region: Option<Value>,
    /// The encoding target (the §7 formula, clamped by the door).
    pub target_bytes: u64,
    /// The session bound (the door validates the window; 0 falls back to the default).
    pub timeout_ms: u64,
    /// The call's cancellation token.
    pub signal: Option<CancellationToken>,
}

/// What `render` answers: the fitted image ladder PLUS the identity of the scene snapshot
/// it depicts (TS `CanvasRenderedImage`, review finding F1 — the summary cannot disagree
/// with its own image).
#[derive(Debug, Clone, PartialEq)]
pub struct CanvasRenderedImage {
    /// The images that fit, in reading order.
    pub images: Vec<CapturedImage>,
    /// The band count used (1 — a canvas never tiles).
    pub tiles: usize,
    /// The revision of the scene that was projected.
    pub revision: u64,
    /// The width the image covers (the region's when cropped).
    pub width: u64,
    /// The height the image covers.
    pub height: u64,
}

/// The registry. One per session (TS one per harness), owned by
/// [`super::hosts::CanvasHostMap`].
pub struct CanvasRegistry {
    bounds: CanvasBounds,
    /// The renderer seam: `Some` when the caller injected one (the test door), `None`
    /// until the FIRST render builds the default engine renderer (TS §7.5 — `canvas` and
    /// `userDraw` must never load the engine).
    renderer: Mutex<Option<Arc<dyn CanvasRenderer>>>,
    /// The launch posture the default renderer builds its engine from.
    posture: BrowserOptions,
    /// Hidden deterministic fixture mode; production registries always mint UUID ids.
    legacy_ids: bool,
    state: Mutex<State>,
}

impl CanvasRegistry {
    /// A registry over the given bounds, an optional injected renderer, and the posture
    /// the default renderer rides.
    #[must_use]
    pub fn new(
        bounds: CanvasBounds,
        renderer: Option<Arc<dyn CanvasRenderer>>,
        posture: BrowserOptions,
    ) -> Self {
        Self::new_mode(bounds, renderer, posture, false)
    }

    /// Deterministic numeric-id fixture for legacy transcript tests. Production host maps use
    /// [`new`](Self::new), which emits only UUID v4 ids.
    #[doc(hidden)]
    #[must_use]
    pub fn new_legacy(
        bounds: CanvasBounds,
        renderer: Option<Arc<dyn CanvasRenderer>>,
        posture: BrowserOptions,
    ) -> Self {
        Self::new_mode(bounds, renderer, posture, true)
    }

    fn new_mode(
        bounds: CanvasBounds,
        renderer: Option<Arc<dyn CanvasRenderer>>,
        posture: BrowserOptions,
        legacy_ids: bool,
    ) -> Self {
        Self {
            bounds,
            renderer: Mutex::new(renderer),
            posture,
            legacy_ids,
            state: Mutex::new(State {
                entries: Vec::new(),
                issued: 0,
                disposed: false,
            }),
        }
    }

    /// The door every id-taking op goes through: the disposed verdict FIRST (an id that
    /// existed before `dispose` is gone, and saying so beats promising a `start` that
    /// would also refuse), then the shape, then the live lookup. The id arrives RAW (the
    /// door passes the model's value untouched), exactly where TS's `requireEntry(id)`
    /// does — a non-string id gets the shape sentence quoting itself.
    fn require_entry(&self, id: &Value) -> Result<Arc<Entry>, String> {
        let state = self.state.lock().expect("canvas registry state");

        if state.disposed {
            return Err(format!(
                "canvas has no live instance \"{}\": this harness is disposed, and a disposed harness does not re-spawn canvases.",
                match id.as_str() {
                    Some(text) => text.to_string(),
                    None => quoted(id),
                }
            ));
        }

        let Some(text) = id.as_str().filter(|text| is_canvas_id(text)) else {
            return Err(format!(
                "canvas \"id\" must look like \"canvas-<uuid>\"; got {}; action \"start\" opens one, action \"list\" reports the live ids.",
                quoted(id)
            ));
        };

        state
            .entries
            .iter()
            .find(|entry| entry.id == text)
            .cloned()
            .ok_or_else(|| {
                format!(
                    "canvas has no live instance \"{text}\"; action \"start\" opens one, action \"list\" reports the live ids."
                )
            })
    }

    /// A task's first statement on the queue: an entry killed or disposed after the task
    /// was queued has nothing left to do, and applying the batch anyway would move a
    /// scene nobody can see.
    fn require_live(entry: &Entry) -> Result<(), String> {
        if entry.dead.load(Ordering::Acquire) {
            return Err(format!(
                "canvas has no live instance \"{}\"; action \"start\" opens one, action \"list\" reports the live ids.",
                entry.id
            ));
        }

        Ok(())
    }

    /// The renderer, built on FIRST render only.
    fn renderer_for(&self) -> Arc<dyn CanvasRenderer> {
        let mut renderer = self.renderer.lock().expect("canvas renderer slot");

        if renderer.is_none() {
            *renderer = Some(Arc::new(EngineCanvasRenderer::from_browser_options(
                &self.posture,
            )));
        }

        Arc::clone(
            renderer
                .as_ref()
                .expect("the renderer slot was just filled"),
        )
    }

    /// One entry's kill body: drain the queue, mark dead, remove from the map.
    async fn kill_entry(&self, entry: &Arc<Entry>) -> String {
        drop(entry.queue.lock().await);

        entry.dead.store(true, Ordering::Release);

        if let Ok(mut state) = self.state.lock()
            && state.entries.iter().any(|owned| Arc::ptr_eq(owned, entry))
        {
            state.entries.retain(|owned| !Arc::ptr_eq(owned, entry));
        }

        entry.id.clone()
    }

    // -----------------------------------------------------------------------
    // `start` arguments: dimensions and background
    // -----------------------------------------------------------------------

    /// A dimension, resolved against the configuration ceiling: an omitted value takes
    /// the default; a present one must be an INTEGER in [64, ceiling] — integers because
    /// the tool schema says integer and a fractional canvas would report dimensions the
    /// renderer cannot hit.
    fn resolve_dimension(
        value: Option<&Value>,
        fallback: u64,
        ceiling: u64,
        name: &str,
    ) -> Result<u64, String> {
        let Some(value) = value else {
            return Ok(fallback);
        };

        // `Number.isInteger`: a JSON number that answers as i64/u64 is whole. A string,
        // a bool or a null is not a number at all.
        let Some(parsed) = value.as_i64() else {
            return Err(format!(
                "canvas \"{name}\" must be an integer between {CANVAS_MIN_DIMENSION} and {ceiling}; got {}.",
                quoted(value)
            ));
        };

        if parsed < CANVAS_MIN_DIMENSION as i64 || parsed > ceiling as i64 {
            // The remedy names the DIRECTION. Above the ceiling the model can shrink its
            // own request OR tell its operator the deployment limit is elsewhere, so both
            // levers are quoted; below the floor "make it smaller" would be advice it
            // cannot follow, and there is no configured floor to raise.
            let lever = format!("max{}", capitalize(name));

            return Err(if parsed > ceiling as i64 {
                format!(
                    "canvas \"{name}\" is {}, outside the range {CANVAS_MIN_DIMENSION}-{ceiling}; make it smaller, or ask the host to raise \"{lever}\".",
                    quoted(value)
                )
            } else {
                format!(
                    "canvas \"{name}\" is {}, below the {CANVAS_MIN_DIMENSION} floor; make it bigger.",
                    quoted(value)
                )
            });
        }

        Ok(parsed as u64)
    }

    // -----------------------------------------------------------------------
    // The lifecycle
    // -----------------------------------------------------------------------

    /// `start`: the cap check is SYNCHRONOUS up to the insert (two starts in one tick
    /// cannot both pass the cap), then the dimensions and background resolve, then the id
    /// is minted and the scene inserted.
    ///
    /// # Errors
    ///
    /// The disposed sentence, the cap sentence, or a dimension/background refusal.
    pub fn start(&self, input: CanvasStartInput) -> Result<CanvasStartResult, String> {
        self.start_owned(input, InstanceOwner::default())
    }

    /// Start with the creating tool call's ownership. The original `start` form remains the
    /// unowned library/manual posture and is used by existing direct registry tests.
    pub fn start_owned(
        &self,
        input: CanvasStartInput,
        owner: InstanceOwner,
    ) -> Result<CanvasStartResult, String> {
        let mut state = self.state.lock().expect("canvas registry state");

        if state.disposed {
            return Err(CANVAS_DISPOSED_MESSAGE.to_string());
        }

        if state.entries.len() >= self.bounds.max_instances {
            return Err(format!(
                "canvas keeps at most {} live instances; kill one with action \"kill\" or action \"killAll\" before starting another.",
                self.bounds.max_instances
            ));
        }

        let width = Self::resolve_dimension(
            input.width.as_ref(),
            CANVAS_DEFAULT_WIDTH,
            self.bounds.max_width,
            "width",
        )?;
        let height = Self::resolve_dimension(
            input.height.as_ref(),
            CANVAS_DEFAULT_HEIGHT,
            self.bounds.max_height,
            "height",
        )?;

        let background = match input.background.as_ref() {
            None => CANVAS_DEFAULT_BACKGROUND.to_string(),
            Some(value) => normalize_background(value).ok_or_else(|| background_sentence(value))?,
        };

        // UUID v4 prevents collisions across sessions and after registry restoration. The numeric
        // counter is used only by the hidden legacy fixture constructor.
        let id = if self.legacy_ids {
            state.issued += 1;
            format!("canvas-{}", state.issued)
        } else {
            format!("canvas-{}", crate::ids::new_id())
        };
        let scene = CanvasScene::new(width, height, background.clone());

        state.entries.push(Arc::new(Entry {
            id: id.clone(),
            scene: Mutex::new(scene),
            started_at: now_ms(),
            owner,
            queue: tokio::sync::Mutex::new(()),
            dead: AtomicBool::new(false),
        }));

        Ok(CanvasStartResult {
            id,
            width,
            height,
            background,
            revision: 0,
            ops: 0,
        })
    }

    /// `list`: insertion order, bounded by the cap. Never media — this answers "which ids
    /// do I have", not "what does the drawing look like".
    #[must_use]
    pub fn list(&self) -> Vec<CanvasSummary> {
        let entries: Vec<Arc<Entry>> = self
            .state
            .lock()
            .expect("canvas registry state")
            .entries
            .to_vec();

        entries
            .iter()
            .map(|entry| {
                let scene = entry.scene.lock().expect("canvas scene");

                CanvasSummary {
                    id: entry.id.clone(),
                    width: scene.width,
                    height: scene.height,
                    background: scene.background.clone(),
                    revision: scene.revision,
                    ops: scene.ops.len(),
                    started_at: entry.started_at,
                    owner: entry.owner.clone(),
                }
            })
            .collect()
    }

    /// `clear`: on the queue, SAME geometry, `revision + 1`, ops emptied — the id
    /// survives (the escape hatch for a canvas that has run past `maxSceneOps`), and the
    /// revision moves so an `expects` guard written against the old scene refuses
    /// afterwards rather than silently applying to a canvas that has been emptied
    /// underneath it.
    ///
    /// # Errors
    ///
    /// The disposed / shape / unknown-id sentence.
    pub fn clear(&self, id: &Value) -> BoxFuture<'_, Result<CanvasClearResult, String>> {
        let entry = match self.require_entry(id) {
            Ok(entry) => entry,
            Err(message) => return Box::pin(async { Err(message) }),
        };

        Box::pin(async move {
            let _queue = entry.queue.lock().await;

            Self::require_live(&entry)?;

            let revision = {
                let mut scene = entry.scene.lock().expect("canvas scene");

                scene.revision += 1;
                scene.ops.clear();
                scene.revision
            };

            Ok(CanvasClearResult {
                id: entry.id.clone(),
                revision,
            })
        })
    }

    /// `kill`: NOT enqueued itself — it drains the entry's chain, marks the entry dead,
    /// and removes it, so a render in flight finishes first and the next call gets the
    /// unknown-id sentence.
    ///
    /// # Errors
    ///
    /// The disposed / shape / unknown-id sentence.
    pub fn kill(&self, id: &Value) -> BoxFuture<'_, Result<String, String>> {
        let entry = match self.require_entry(id) {
            Ok(entry) => entry,
            Err(message) => return Box::pin(async { Err(message) }),
        };

        Box::pin(async move { Ok(self.kill_entry(&entry).await) })
    }

    /// `killAll`: in parallel — each kill waits on its OWN queue, and one wedged render
    /// must not hold the other canvases' kills behind it.
    pub fn kill_all(&self) -> BoxFuture<'_, Vec<String>> {
        let snapshot: Vec<Arc<Entry>> = self
            .state
            .lock()
            .expect("canvas registry state")
            .entries
            .to_vec();

        Box::pin(async move {
            let ids = snapshot
                .iter()
                .map(|entry| entry.id.clone())
                .collect::<Vec<_>>();

            join_all(snapshot.iter().map(|entry| self.kill_entry(entry))).await;

            ids
        })
    }

    /// Dispose only scenes created by the supplied thread ids. Each selected entry drains its
    /// own queue through [`kill_entry`], preserving render/kill ordering; unowned and other
    /// threads' scenes remain live.
    pub async fn dispose_thread_ids(
        &self,
        thread_ids: &std::collections::HashSet<String>,
    ) -> Vec<String> {
        let snapshot: Vec<Arc<Entry>> = self
            .state
            .lock()
            .expect("canvas registry state")
            .entries
            .iter()
            .filter(|entry| entry.owner.belongs_to(thread_ids))
            .cloned()
            .collect();

        let ids: Vec<String> = snapshot.iter().map(|entry| entry.id.clone()).collect();

        join_all(snapshot.iter().map(|entry| self.kill_entry(entry))).await;

        ids
    }

    /// `dispose`: idempotent and total, NEVER throws. A canvas is data, so there is
    /// nothing to close and no process-wide door to call: dropping the scenes IS the
    /// teardown. A render already in flight closes its own session in its own `finally`,
    /// and a task that had not started yet finds `dead` and refuses.
    pub fn dispose(&self) {
        if let Ok(mut state) = self.state.lock() {
            state.disposed = true;

            for entry in &state.entries {
                entry.dead.store(true, Ordering::Release);
            }

            state.entries.clear();
        }
    }

    /// Live canvases — the test and host door for "am I leaking a scene".
    #[must_use]
    pub fn size(&self) -> usize {
        self.state
            .lock()
            .expect("canvas registry state")
            .entries
            .len()
    }

    // -----------------------------------------------------------------------
    // `draw`: the batch rules of §5.2, in the order §8.4 fixes them
    // -----------------------------------------------------------------------

    /// One number field, checked against the range its KIND owns. The bounds print the
    /// way JS prints them (`256` not `256.0`), through [`format_number`].
    fn number_field(value: &Value, where_: &str, kind: FieldKind) -> Result<f64, String> {
        let Some(parsed) = value.as_f64().filter(|parsed| parsed.is_finite()) else {
            return Err(format!(
                "{where_} is {}, which is not a finite number.",
                quoted(value)
            ));
        };

        let (min, max, unit) = match kind {
            FieldKind::Coordinate => (-COORDINATE_BOUND, COORDINATE_BOUND, "a coordinate"),
            FieldKind::Size => (0.0, SIZE_BOUND, "a length or radius"),
            FieldKind::StrokeWidth => (0.0, STROKE_WIDTH_MAX, "a stroke width"),
            FieldKind::Opacity => (0.0, OPACITY_MAX, "an opacity"),
            FieldKind::FontSize => (FONT_SIZE_MIN, FONT_SIZE_MAX, "a font size"),
            // The non-number kinds never reach this matcher (the typed construction
            // routes them through their own readers); the arm keeps the match total.
            FieldKind::Color
            | FieldKind::Path
            | FieldKind::Text
            | FieldKind::Points
            | FieldKind::FontFamily
            | FieldKind::Anchor
            | FieldKind::Weight => unreachable!("the non-number kinds never reach number_field"),
        };

        if parsed < min || parsed > max {
            return Err(format!(
                "{where_} is {}; {unit} must be a finite number between {} and {}.",
                quoted(value),
                format_number(min),
                format_number(max)
            ));
        }

        Ok(parsed)
    }

    /// A color field. `none` is legal for every paint field, and the grammar lives in
    /// ./svg.rs so the projection and this door cannot disagree.
    fn color_field(value: &Value, where_: &str) -> Result<String, String> {
        normalize_canvas_color(value).ok_or_else(|| {
            format!(
                "{where_} is {}, which is not a canvas color; {}.",
                quoted(value),
                canvas_color_rule()
            )
        })
    }

    fn enum_field(value: &Value, where_: &str, allowed: &[&str]) -> Result<String, String> {
        match value.as_str() {
            Some(text) if allowed.contains(&text) => Ok(text.to_string()),
            _ => Err(format!(
                "{where_} is {}; use one of {}.",
                quoted(value),
                allowed.join(", ")
            )),
        }
    }

    /// One `polygon` point: an object with finite coordinates, nothing else.
    fn point_field(value: &Value, where_: &str) -> Result<CanvasPoint, String> {
        if !value.is_object() {
            return Err(format!(
                "{where_} is {}, which is not a point with \"x\" and \"y\".",
                quoted(value)
            ));
        }

        Ok(CanvasPoint {
            x: Self::number_field(
                value.get("x").unwrap_or(&Value::Null),
                &format!("{where_}.x"),
                FieldKind::Coordinate,
            )?,
            y: Self::number_field(
                value.get("y").unwrap_or(&Value::Null),
                &format!("{where_}.y"),
                FieldKind::Coordinate,
            )?,
        })
    }

    fn points_field(value: &Value, where_: &str) -> Result<Vec<CanvasPoint>, String> {
        let Some(points) = value.as_array() else {
            return Err(format!(
                "{where_} is {}, which is not an array of points.",
                quoted(value)
            ));
        };

        if points.len() < MIN_POLYGON_POINTS {
            return Err(format!(
                "{where_} has {} points; a polygon needs at least {MIN_POLYGON_POINTS}.",
                points.len()
            ));
        }

        if points.len() > MAX_POLYGON_POINTS {
            return Err(format!(
                "{where_} has {} points, over the {MAX_POLYGON_POINTS} cap.",
                points.len()
            ));
        }

        points
            .iter()
            .enumerate()
            .map(|(index, point)| Self::point_field(point, &format!("{where_}[{index}]")))
            .collect()
    }

    /// ONE op, fully validated, returned as the shape the scene stores. The sentences
    /// name `ops[i].<field>` because a batch of 40 ops is unreadable to a model that is
    /// only told "one op was wrong".
    ///
    /// The read discipline mirrors TS exactly: a REQUIRED field checks `undefined`
    /// (a JSON `null` is PRESENT and passes the required check, then fails the field's
    /// own sentence); an OPTIONAL field checks `raw === undefined` (an absent key is
    /// skipped; a `null` goes through the field's own sentence).
    fn validate_op(value: &Value, index: usize) -> Result<CanvasOp, String> {
        let where_ = format!("userDraw refuses ops[{index}]");

        if !value.is_object() {
            return Err(format!(
                "{where_} is {}, which is not an op object; every op is an object with a \"type\" of {}.",
                quoted(value),
                CANVAS_OP_TYPES.join(", ")
            ));
        }

        let type_value = value.get("type").cloned().unwrap_or(Value::Null);
        let Some(op_type) = type_value.as_str() else {
            return Err(format!(
                "{where_}.type is {}, which is not a canvas op; use {}.",
                quoted(&type_value),
                CANVAS_OP_TYPES.join(", ")
            ));
        };

        let (required, fields) = op_rules(op_type);

        // An unknown `type` names the vocabulary; `op_rules`' fallback arm is the text
        // rules, so the vocabulary check must come first.
        if !CANVAS_OP_TYPES.contains(&op_type) {
            return Err(format!(
                "{where_}.type is {}, which is not a canvas op; use {}.",
                quoted(&type_value),
                CANVAS_OP_TYPES.join(", ")
            ));
        }

        // Unknown fields, in a stable (sorted) order so the sentence does not change when
        // the model reorders its own keys.
        let mut keys: Vec<&str> = value
            .as_object()
            .map(|object| object.keys().map(String::as_str).collect())
            .unwrap_or_default();

        keys.sort_unstable();

        for key in keys {
            if key == "type" {
                continue;
            }

            if !fields.iter().any(|(field, _)| *field == key) {
                return Err(format!(
                    "{where_}.{key}: a \"{op_type}\" op has no \"{key}\" field; a \"{op_type}\" op takes type, {}.",
                    field_list(op_type)
                ));
            }
        }

        for field in required {
            if value.get(*field).is_none() {
                return Err(format!(
                    "{where_}.{field}: a \"{op_type}\" op requires {}.",
                    required.join(", ")
                ));
            }
        }

        // The stroke-width rule (§5.2), checked BEFORE the typed construction exactly
        // where TS checks it: an op whose stroke resolves to `none` has no stroke to
        // widen, and silently ignoring the field would tell the model its line was thick.
        // A `text` op carries no strokeWidth field at all (the unknown-field rule above
        // already refused one), so it never reaches here.
        let stroke_width_given = value
            .get("strokeWidth")
            .is_some_and(|value| !value.is_null());

        if stroke_width_given && op_type != "text" {
            let stroke_given = value.get("stroke").is_some_and(|value| !value.is_null());
            let stroke = if stroke_given {
                value
                    .get("stroke")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string()
            } else {
                default_stroke(op_type).to_string()
            };

            if stroke == "none" {
                let parenthetical = if stroke_given {
                    String::new()
                } else {
                    format!(" (the default for a \"{op_type}\" op)")
                };

                return Err(format!(
                    "{where_}.strokeWidth on a \"{op_type}\": its stroke resolves to \"none\"{parenthetical}, so there is no stroke to widen; give \"stroke\" a color or drop \"strokeWidth\"."
                ));
            }
        }

        // The typed construction. `read` yields the field's raw value or `None` when the
        // key is absent; `field` routes an absent key to `None` and a present one
        // (including `null`) through the field's own sentence.
        let read = |field: &str| value.get(field).cloned();
        let at = |field: &str| format!("{where_}.{field}");

        let number = |field: &str, kind: FieldKind| -> Result<f64, String> {
            Self::number_field(&read(field).unwrap_or(Value::Null), &at(field), kind)
        };

        let optional = |field: &str,
                        check: fn(&Value, &str) -> Result<String, String>|
         -> Result<Option<String>, String> {
            match read(field) {
                None => Ok(None),
                Some(value) => check(&value, &at(field)).map(Some),
            }
        };

        let optional_number = |field: &str, kind: FieldKind| -> Result<Option<f64>, String> {
            match read(field) {
                None => Ok(None),
                Some(value) => Self::number_field(&value, &at(field), kind).map(Some),
            }
        };

        match op_type {
            "line" => Ok(CanvasOp::Line {
                x1: number("x1", FieldKind::Coordinate)?,
                y1: number("y1", FieldKind::Coordinate)?,
                x2: number("x2", FieldKind::Coordinate)?,
                y2: number("y2", FieldKind::Coordinate)?,
                stroke: optional("stroke", Self::color_field)?,
                stroke_width: optional_number("strokeWidth", FieldKind::StrokeWidth)?,
                opacity: optional_number("opacity", FieldKind::Opacity)?,
            }),
            "rect" => Ok(CanvasOp::Rect {
                x: number("x", FieldKind::Coordinate)?,
                y: number("y", FieldKind::Coordinate)?,
                width: number("width", FieldKind::Size)?,
                height: number("height", FieldKind::Size)?,
                rx: optional_number("rx", FieldKind::Size)?,
                ry: optional_number("ry", FieldKind::Size)?,
                fill: optional("fill", Self::color_field)?,
                stroke: optional("stroke", Self::color_field)?,
                stroke_width: optional_number("strokeWidth", FieldKind::StrokeWidth)?,
                opacity: optional_number("opacity", FieldKind::Opacity)?,
            }),
            "ellipse" => Ok(CanvasOp::Ellipse {
                cx: number("cx", FieldKind::Coordinate)?,
                cy: number("cy", FieldKind::Coordinate)?,
                rx: number("rx", FieldKind::Size)?,
                ry: number("ry", FieldKind::Size)?,
                fill: optional("fill", Self::color_field)?,
                stroke: optional("stroke", Self::color_field)?,
                stroke_width: optional_number("strokeWidth", FieldKind::StrokeWidth)?,
                opacity: optional_number("opacity", FieldKind::Opacity)?,
            }),
            "polygon" => Ok(CanvasOp::Polygon {
                points: match read("points") {
                    None => Vec::new(),
                    Some(value) => Self::points_field(&value, &at("points"))?,
                },
                fill: optional("fill", Self::color_field)?,
                stroke: optional("stroke", Self::color_field)?,
                stroke_width: optional_number("strokeWidth", FieldKind::StrokeWidth)?,
                opacity: optional_number("opacity", FieldKind::Opacity)?,
            }),
            "path" => {
                let d = read("d").unwrap_or(Value::Null);

                if !is_valid_path_data(&d) {
                    return Err(format!(
                        "{} is {}, which is outside the SVG path grammar; {}.",
                        at("d"),
                        quoted(&d),
                        PATH_DATA_RULE
                    ));
                }

                Ok(CanvasOp::Path {
                    d: d.as_str().unwrap_or_default().to_string(),
                    fill: optional("fill", Self::color_field)?,
                    stroke: optional("stroke", Self::color_field)?,
                    stroke_width: optional_number("strokeWidth", FieldKind::StrokeWidth)?,
                    opacity: optional_number("opacity", FieldKind::Opacity)?,
                })
            }
            _ => {
                let text = read("text").unwrap_or(Value::Null);

                if !text.is_string() || text.as_str().unwrap_or_default().is_empty() {
                    return Err(format!(
                        "{} is {}; a \"text\" op needs at least one character.",
                        at("text"),
                        quoted(&text)
                    ));
                }

                if text.as_str().unwrap_or_default().chars().count() > MAX_TEXT_CHARS {
                    return Err(format!(
                        "{} is {} characters, over the {MAX_TEXT_CHARS} cap.",
                        at("text"),
                        text.as_str().unwrap_or_default().chars().count()
                    ));
                }

                Ok(CanvasOp::Text {
                    x: number("x", FieldKind::Coordinate)?,
                    y: number("y", FieldKind::Coordinate)?,
                    text: text.as_str().unwrap_or_default().to_string(),
                    font_size: optional_number("fontSize", FieldKind::FontSize)?,
                    font_family: optional("fontFamily", enum_field_family)?,
                    anchor: optional("anchor", enum_field_anchor)?,
                    weight: optional("weight", enum_field_weight)?,
                    fill: optional("fill", Self::color_field)?,
                    opacity: optional_number("opacity", FieldKind::Opacity)?,
                })
            }
        }
    }

    /// The whole batch, atomically: one bad op refuses everything and applies nothing,
    /// which is why the caller validates BEFORE touching `entry.scene` (§8.4 step 3).
    fn validate_ops(
        value: &Value,
        id: &str,
        max_ops_per_call: usize,
    ) -> Result<Vec<CanvasOp>, String> {
        let Some(ops) = value.as_array() else {
            return Err(format!(
                "userDraw \"ops\" is {}, which is not an array of ops.",
                quoted(value)
            ));
        };

        if ops.is_empty() {
            return Err(format!(
                "userDraw needs at least one op; \"ops\" is empty on {id}."
            ));
        }

        if ops.len() > max_ops_per_call {
            return Err(format!(
                "userDraw takes at most {max_ops_per_call} ops per call; this batch has {} for {id}. Split it into {} calls, or ask the host to raise \"maxOpsPerCall\".",
                ops.len(),
                ops.len().div_ceil(max_ops_per_call)
            ));
        }

        ops.iter()
            .enumerate()
            .map(|(index, op)| Self::validate_op(op, index))
            .collect()
    }

    /// The `expects` guard: a malformed figure is a refusal in its own right (an
    /// `expects: "3"` must not quietly behave like "no guard" and then overwrite a batch
    /// the caller meant to serialize).
    fn validate_expects(value: Option<&Value>, id: &str, revision: u64) -> Result<(), String> {
        let Some(value) = value else {
            return Ok(());
        };

        let Some(parsed) = value.as_i64() else {
            return Err(format!(
                "userDraw \"expects\" must be an integer at or above 0; got {} for {id}.",
                quoted(value)
            ));
        };

        if parsed < 0 {
            return Err(format!(
                "userDraw \"expects\" must be an integer at or above 0; got {} for {id}.",
                quoted(value)
            ));
        }

        let parsed = parsed as u64;

        if parsed != revision {
            return Err(format!(
                "userDraw refuses {id}: it is at revision {revision}, not the {parsed} \"expects\" named; retry without \"expects\", or with \"expects\": {revision}."
            ));
        }

        Ok(())
    }

    /// The union of a BATCH's boxes, clipped to the canvas, plus the `clipped` verdict.
    /// Note it is the batch, not the scene: the model is asking where THIS drawing
    /// landed. `bounds` is null in exactly two cases — an empty batch (refused by
    /// `validate_ops` first) and a batch whose ops are ALL degenerate points.
    fn batch_bounds(ops: &[CanvasOp], scene: &CanvasScene) -> (Option<CanvasRect>, bool) {
        let mut x_min = f64::INFINITY;
        let mut y_min = f64::INFINITY;
        let mut x_max = f64::NEG_INFINITY;
        let mut y_max = f64::NEG_INFINITY;
        let mut clipped = false;

        // True while every op seen so far is a point (zero width AND zero height). One op
        // with real extent makes the batch a BOX, and a box is always reported.
        let mut all_degenerate = true;

        for op in ops {
            // The geometry is total for a validated op; an error here would be a bug the
            // validator already refused, so it degrades to the degenerate box.
            let geometry = op_geometry(op).unwrap_or(CanvasRect {
                x: 0.0,
                y: 0.0,
                width: 0.0,
                height: 0.0,
            });

            if geometry.width != 0.0 || geometry.height != 0.0 {
                all_degenerate = false;
            }

            x_min = x_min.min(geometry.x);
            y_min = y_min.min(geometry.y);
            x_max = x_max.max(geometry.x + geometry.width);
            y_max = y_max.max(geometry.y + geometry.height);

            // The overhang is read BEFORE clipping, because that is the whole question
            // the flag asks: did any of this drawing leave the canvas?
            if geometry.x < 0.0
                || geometry.y < 0.0
                || geometry.x + geometry.width > scene.width as f64
                || geometry.y + geometry.height > scene.height as f64
            {
                clipped = true;
            }
        }

        if ops.is_empty() || all_degenerate {
            return (None, clipped);
        }

        // The clamped corners — BOTH pairs, so a wholly-outside intersection stays ON
        // the surface (a rect at x 5000..5010 on a 1024-wide canvas reports the right
        // edge, not a zero-area box floating at x 5000 in a margin no `region` could
        // address).
        let left = x_min.clamp(0.0, scene.width as f64);
        let top = y_min.clamp(0.0, scene.height as f64);
        let right = x_max.clamp(0.0, scene.width as f64);
        let bottom = y_max.clamp(0.0, scene.height as f64);

        (
            Some(CanvasRect {
                x: left,
                y: top,
                width: (right - left).max(0.0),
                height: (bottom - top).max(0.0),
            }),
            clipped,
        )
    }

    /// `draw`: the batch, atomically, on the canvas' own queue.
    ///
    /// # Errors
    ///
    /// The liveness sentences, the cancellation sentence, a batch/cap refusal, or the
    /// geometry sentence an op would not project.
    pub fn draw(&self, input: CanvasDrawInput) -> BoxFuture<'_, Result<CanvasDrawResult, String>> {
        let entry = match self.require_entry(&json!(input.id)) {
            Ok(entry) => entry,
            Err(message) => return Box::pin(async { Err(message) }),
        };

        let bounds = self.bounds;

        Box::pin(async move {
            let _queue = entry.queue.lock().await;

            Self::require_live(&entry)?;

            // §8.4 step 2, before any validation work: a cancelled call applies nothing.
            if input
                .signal
                .as_ref()
                .is_some_and(CancellationToken::is_cancelled)
            {
                return Err(draw_cancelled_message(&entry.id));
            }

            // 3: the whole batch, or nothing.
            let ops = Self::validate_ops(&input.ops, &entry.id, bounds.max_ops_per_call)?;

            // 4: the stale-write guard, read against the COMMITTED revision.
            {
                let scene = entry.scene.lock().expect("canvas scene");

                Self::validate_expects(input.expects.as_ref(), &entry.id, scene.revision)?;
            }

            // 5: the scene caps. The op cap is checked before the byte cap on purpose:
            // it is the cheaper measurement, and it is the one a model can act on by
            // splitting its next batch.
            let next = {
                let scene = entry.scene.lock().expect("canvas scene");

                scene.ops.len() + ops.len()
            };

            if next > bounds.max_scene_ops {
                let held = {
                    let scene = entry.scene.lock().expect("canvas scene");

                    scene.ops.len()
                };

                return Err(format!(
                    "userDraw would put {next} ops on {}, over the {} cap (it holds {held} and this batch adds {}); use canvas action \"clear\" on the id, or action \"start\" for a new canvas.",
                    entry.id,
                    bounds.max_scene_ops,
                    ops.len()
                ));
            }

            // The candidate scene: revision + 1, ops APPENDED (array order is z-order,
            // so the append order is the paint order). Nothing above this line has
            // touched the scene, which is what makes the batch atomic.
            let candidate = {
                let scene = entry.scene.lock().expect("canvas scene");

                let mut combined = scene.ops.clone();

                combined.extend(ops.iter().cloned());

                CanvasScene {
                    version: scene.version,
                    width: scene.width,
                    height: scene.height,
                    background: scene.background.clone(),
                    revision: scene.revision + 1,
                    ops: combined,
                }
            };

            // 5b: the byte cap, in UTF-8 serialized bytes — a scene of non-ASCII text is
            // longer in UTF-8 than in characters, so counting characters would let a
            // scene of emoji project a document twice the size the cap promised.
            let bytes = scene_bytes(&candidate);

            if bytes > bounds.max_scene_bytes {
                return Err(format!(
                    "userDraw would make {}'s scene {bytes} bytes, over the {} cap; use canvas action \"clear\" on the id, or action \"start\" for a new canvas.",
                    entry.id, bounds.max_scene_bytes
                ));
            }

            // 6: commit.
            let (revision, scene_ops) = {
                let mut scene = entry.scene.lock().expect("canvas scene");

                *scene = candidate;

                (scene.revision, scene.ops.len())
            };

            let (bounds_rect, clipped) = {
                let scene = entry.scene.lock().expect("canvas scene");

                Self::batch_bounds(&ops, &scene)
            };

            // NO media (§2/D3): this result is the receipt of a document mutation. The
            // image is `userView`'s answer, and an attachment here would defeat the
            // duplicate-rule economy the whole design rests on.
            Ok(CanvasDrawResult {
                surface_id: entry.id.clone(),
                applied: ops.len(),
                revision,
                scene_ops,
                bounds: bounds_rect,
                clipped,
            })
        })
    }

    // -----------------------------------------------------------------------
    // `render`: the region rules and the one image ladder (§5.3, §7.4)
    // -----------------------------------------------------------------------

    /// A region, validated against the canvas it crops. §5.3's rule is arithmetic, so
    /// the refusal quotes the canvas dimensions — the only numbers that make the fix
    /// obvious.
    fn validate_region(
        value: &Value,
        id: &str,
        scene: &CanvasScene,
    ) -> Result<CanvasRegion, String> {
        if !value.is_object() {
            return Err(format!(
                "userView refuses \"region\": {} is not an object with \"x\", \"y\", \"width\" and \"height\".",
                quoted(value)
            ));
        }

        let read_figure = |field: &str, min: u64| -> Result<u64, String> {
            let raw = value.get(field).cloned().unwrap_or(Value::Null);

            match raw.as_i64() {
                Some(whole) if whole >= min as i64 => Ok(whole as u64),
                _ => Err(format!(
                    "userView refuses \"region.{field}\": {} is not an integer at or above {min}.",
                    quoted(&raw)
                )),
            }
        };

        let x = read_figure("x", 0)?;
        let y = read_figure("y", 0)?;
        let width = read_figure("width", 1)?;
        let height = read_figure("height", 1)?;

        if x + width > scene.width || y + height > scene.height {
            return Err(format!(
                "userView refuses \"region\" on {id}: x + width ({x} + {width}) and y + height ({y} + {height}) must fit the canvas, which is {} x {}; move the region in, or make it smaller.",
                scene.width, scene.height
            ));
        }

        Ok(CanvasRegion {
            x,
            y,
            width,
            height,
        })
    }

    /// `render`: the committed scene, the ladder, and the identity of the snapshot.
    ///
    /// # Errors
    ///
    /// The liveness sentences, the cancellation sentence, a region refusal, the
    /// renderer's sentence (passthrough), the canvas fit labels' sentence (passthrough),
    /// or the wrapped `userView could not render …` sentence for a seam failure that is
    /// not one.
    pub fn render(
        &self,
        input: CanvasRenderInput,
    ) -> BoxFuture<'_, Result<CanvasRenderedImage, String>> {
        let entry = match self.require_entry(&json!(input.id)) {
            Ok(entry) => entry,
            Err(message) => return Box::pin(async { Err(message) }),
        };

        Box::pin(async move {
            let _queue = entry.queue.lock().await;

            Self::require_live(&entry)?;

            if input
                .signal
                .as_ref()
                .is_some_and(CancellationToken::is_cancelled)
            {
                return Err(view_cancelled_message(&entry.id));
            }

            // The target: the door clamps it; 0 (and any non-positive figure) takes the
            // documented default, the way the browser registry's timeout read does.
            let timeout_ms = if input.timeout_ms > 0 {
                input.timeout_ms
            } else {
                DEFAULT_CANVAS_RENDER_TIMEOUT_MS
            };

            // The COMMITTED scene, read here, on the queue: a render can never see a
            // half-applied batch, because every writer is on this same chain (D7).
            let (scene, region) = {
                let scene = entry.scene.lock().expect("canvas scene");

                let region = match input.region.as_ref() {
                    None => None,
                    Some(value) => Some(Self::validate_region(value, &entry.id, &scene)?),
                };

                (scene.clone(), region)
            };

            let width = region.map_or(scene.width, |region| region.width);
            let height = region.map_or(scene.height, |region| region.height);

            // THE SESSION, THE LADDER, AND THE CLOSE IN A `FINALLY`. The failure mapping
            // is the browser registry's verdict order: THE CALLER first (a call the host
            // cancelled must not read as a render failure with a `timeoutMs` remedy),
            // then the passthrough sentences (an engine sentence, a fit label, the
            // projection's own — each already carries its remedy), then the wrap for a
            // seam failure that is not one.
            let outcome: Result<CanvasRenderedImage, RenderOutcome> = async {
                let renderer = self.renderer_for();

                let request = CanvasRenderRequest {
                    scene: scene.clone(),
                    region,
                    timeout_ms,
                };

                let session = renderer
                    .open(&request)
                    .await
                    .map_err(RenderOutcome::from_render_error)?;

                let sink = SessionSink {
                    session: session.as_ref(),
                };

                let fitted = fit_screenshot(
                    &sink,
                    input.target_bytes,
                    width,
                    height,
                    false,
                    &canvas_fit_labels(),
                )
                .await
                .map_err(RenderOutcome::Passthrough)?;

                // F1: the identity of the snapshot travels with the pixels. `scene`,
                // `width` and `height` were read on this queue task, from the same
                // committed state the renderer was handed, so the `revision` a caller
                // reports is the revision the image depicts.
                let image = CanvasRenderedImage {
                    images: fitted.images,
                    tiles: fitted.tiles,
                    revision: scene.revision,
                    width,
                    height,
                };

                // The close, ALWAYS swallowed: the image is already in hand (or the
                // failure is already decided), and a page that refuses to close cannot
                // change either.
                let _ = session.close().await;

                Ok(image)
            }
            .await;

            match outcome {
                Ok(image) => Ok(image),
                Err(RenderOutcome::Passthrough(sentence)) => Err(sentence),
                Err(RenderOutcome::Wrap(detail)) => {
                    let detail = detail_of(&detail);

                    if detail.is_empty() {
                        Err(format!("userView could not render {}.", entry.id))
                    } else {
                        Err(format!(
                            "userView could not render {} ({detail}).",
                            entry.id
                        ))
                    }
                }
            }
        })
    }
}

/// The render outcome's failure shapes: a sentence that passes through untouched, or a
/// detail that gets wrapped.
enum RenderOutcome {
    /// The engine's own sentence, a fit label, or the projection's — passthrough.
    Passthrough(String),
    /// A seam failure that is not a sentence — wrapped with the collapsed detail.
    Wrap(String),
}

impl RenderOutcome {
    fn from_render_error(error: CanvasRenderError) -> Self {
        match error {
            CanvasRenderError::Sentence(sentence) => Self::Passthrough(sentence),
            CanvasRenderError::Detail(detail) => Self::Wrap(detail),
        }
    }
}

/// The engine session behind the ladder's [`CaptureSink`]: the rung specs carry
/// `full_page: false` already, and a canvas render is never tiled, so the sink adds
/// nothing (TS's canvas session `capture` maps nothing either).
struct SessionSink<'a> {
    session: &'a dyn CanvasRenderSession,
}

impl CaptureSink for SessionSink<'_> {
    fn capture(&self, spec: &CaptureSpec) -> BoxFuture<'_, Result<CapturedImage, EngineError>> {
        self.session.capture(spec)
    }
}

/// The three enum-field readers, spelled as free functions so the `optional` closure
/// above can take them as `fn` pointers (the method form borrows `Self`).
fn enum_field_family(value: &Value, where_: &str) -> Result<String, String> {
    CanvasRegistry::enum_field(value, where_, &FONT_FAMILIES)
}

fn enum_field_anchor(value: &Value, where_: &str) -> Result<String, String> {
    CanvasRegistry::enum_field(value, where_, &TEXT_ANCHORS)
}

fn enum_field_weight(value: &Value, where_: &str) -> Result<String, String> {
    CanvasRegistry::enum_field(value, where_, &FONT_WEIGHTS)
}

/// Millis since the Unix epoch (TS `Date.now()`).
fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}
