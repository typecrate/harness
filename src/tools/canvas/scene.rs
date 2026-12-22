//! The canvas scene model — the pure document state (TS `types/index.ts:4570-4762`,
//! `canvas/instances.ts:84-143`'s defaults).
//!
//! WHAT THIS FILE OWNS
//! -------------------
//! The six op shapes as a typed enum, the scene record, the region/bounds rectangles,
//! every numeric and enum bound the family fixes, and the JS-spelled scene serializer the
//! `maxSceneBytes` cap measures. Everything here is PURE data: the grammars and the
//! projection live in ./svg.rs, the registry in ./registry.rs.
//!
//! WHY A TYPED ENUM RATHER THAN A VALIDATED `Value`
//! ------------------------------------------------
//! TS carries ops as `Record<string, unknown>` and re-checks every field at every read
//! (the projection AND the geometry AND the cap each touch the same bag). Rust makes the
//! validated shape the TYPE: ./registry.rs's `validate_op` is the only place a raw `Value`
//! becomes a `CanvasOp`, and every consumer below it is total. The per-op field sets are
//! the TS tables verbatim (no `fill` on a line, no `stroke` on a text, no `rx`/`ry`
//! outside a rect), so the enum's variants ARE `OP_RULES`.
//!
//! The `version` field is carried (and checked by the projection) because it is part of
//! the SERIALIZED scene the byte cap measures — `{"version":1,...}` — not because a
//! Rust caller can build a wrong one.

// ---------------------------------------------------------------------------
// The bounds (§5.1, §5.2, D6) — one constant each, so a sentence and a check agree
// ---------------------------------------------------------------------------

/// The geometry floor (TS `CANVAS_MIN_DIMENSION`): a 1 px canvas renders an image no
/// model can read.
pub const CANVAS_MIN_DIMENSION: u64 = 64;
/// The default width (TS `CANVAS_DEFAULT_WIDTH`).
pub const CANVAS_DEFAULT_WIDTH: u64 = 1024;
/// The default height (TS `CANVAS_DEFAULT_HEIGHT`).
pub const CANVAS_DEFAULT_HEIGHT: u64 = 768;
/// The default geometry ceiling (TS `DEFAULT_CANVAS_MAX_WIDTH`/`HEIGHT`).
pub const DEFAULT_CANVAS_MAX_WIDTH: u64 = 4_096;
/// The default height ceiling.
pub const DEFAULT_CANVAS_MAX_HEIGHT: u64 = 4_096;
/// The default background (TS `CANVAS_DEFAULT_BACKGROUND`).
pub const CANVAS_DEFAULT_BACKGROUND: &str = "#ffffff";
/// Live canvases one harness may hold (TS `DEFAULT_CANVAS_MAX_INSTANCES`).
pub const DEFAULT_CANVAS_MAX_INSTANCES: u64 = 8;
/// Ops per call (TS `DEFAULT_CANVAS_MAX_OPS_PER_CALL`).
pub const DEFAULT_CANVAS_MAX_OPS_PER_CALL: u64 = 256;
/// Ops on one canvas (TS `DEFAULT_CANVAS_MAX_SCENE_OPS`).
pub const DEFAULT_CANVAS_MAX_SCENE_OPS: u64 = 4_096;
/// The serialized scene ceiling in bytes (TS `DEFAULT_CANVAS_MAX_SCENE_BYTES`).
pub const DEFAULT_CANVAS_MAX_SCENE_BYTES: u64 = 1024 * 1024;

/// The coordinate bound: ±1e6, NEGATIVE allowed (the canvas clips, it does not refuse;
/// the bound stops an absurd figure like 1e300).
pub const COORDINATE_BOUND: f64 = 1_000_000.0;
/// The size bound: [0, 1e6].
pub const SIZE_BOUND: f64 = 1_000_000.0;
/// The stroke-width ceiling (TS schema `strokeWidth` maximum).
pub const STROKE_WIDTH_MAX: f64 = 256.0;
/// The font-size floor (TS schema `fontSize` minimum).
pub const FONT_SIZE_MIN: f64 = 1.0;
/// The font-size ceiling.
pub const FONT_SIZE_MAX: f64 = 512.0;
/// The opacity range: [0, 1].
pub const OPACITY_MAX: f64 = 1.0;
/// The text cap (TS `MAX_TEXT_CHARS` — the registry counts code points, the honest
/// mirror of TS's UTF-16 `.length` for the values a drawing carries).
pub const MAX_TEXT_CHARS: usize = 4_096;
/// The path `d` cap (TS `MAX_PATH_DATA_CHARS`).
pub const MAX_PATH_DATA_CHARS: usize = 8_192;
/// A polygon's point floor/ceiling.
pub const MIN_POLYGON_POINTS: usize = 3;
pub const MAX_POLYGON_POINTS: usize = 4_096;

/// The op vocabulary, in the order both refusal sentences quote it (TS `CANVAS_OP_TYPES`).
pub const CANVAS_OP_TYPES: [&str; 6] = ["line", "rect", "ellipse", "polygon", "path", "text"];
/// The three generic font families (never a URL-loaded font).
pub const FONT_FAMILIES: [&str; 3] = ["sans-serif", "serif", "monospace"];
/// The three text anchors (SVG `text-anchor` spellings).
pub const TEXT_ANCHORS: [&str; 3] = ["start", "middle", "end"];
/// The two font weights.
pub const FONT_WEIGHTS: [&str; 2] = ["normal", "bold"];

/// The default stroke of each op type (TS `DEFAULT_STROKE`) — what decides whether a
/// `strokeWidth` is legal: an op whose stroke resolves to `none` has no stroke to widen.
#[must_use]
pub fn default_stroke(op_type: &str) -> &'static str {
    match op_type {
        "line" => "#000000",
        "rect" => "none",
        "ellipse" => "none",
        "polygon" => "none",
        "path" => "#000000",
        _ => "none",
    }
}

// ---------------------------------------------------------------------------
// The shapes
// ---------------------------------------------------------------------------

/// One point of a polygon, in the canvas' own coordinate space.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CanvasPoint {
    /// X.
    pub x: f64,
    /// Y.
    pub y: f64,
}

/// A rectangle in canvas pixels (the region, and the clipped `bounds` report).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CanvasRect {
    /// X.
    pub x: f64,
    /// Y.
    pub y: f64,
    /// Width.
    pub width: f64,
    /// Height.
    pub height: f64,
}

/// A crop of a canvas (TS `CanvasRegion`). The registry validates it against the scene
/// it crops before the projection sees it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CanvasRegion {
    /// X offset (integer, ≥ 0).
    pub x: u64,
    /// Y offset (integer, ≥ 0).
    pub y: u64,
    /// Width (integer, ≥ 1).
    pub width: u64,
    /// Height (integer, ≥ 1).
    pub height: u64,
}

/// One drawing primitive. The variant fields ARE the TS op shape: required fields are
/// plain, optional ones `Option`, and the stored op carries ONLY the fields the caller
/// gave (defaults are applied by the projection and the geometry, never stored — the TS
/// rule, so a scene round-trips through `scene_json` unchanged).
#[derive(Debug, Clone, PartialEq)]
pub enum CanvasOp {
    /// `line` — x1,y1,x2,y2, optional stroke (#000000 default), strokeWidth (1), opacity (1).
    Line {
        /// X1.
        x1: f64,
        /// Y1.
        y1: f64,
        /// X2.
        x2: f64,
        /// Y2.
        y2: f64,
        /// The stroke colour.
        stroke: Option<String>,
        /// The stroke width.
        stroke_width: Option<f64>,
        /// The opacity.
        opacity: Option<f64>,
    },
    /// `rect` — x,y,width,height, optional rx/ry, fill (#000000), stroke (none), strokeWidth (1), opacity (1).
    Rect {
        /// Top-left X.
        x: f64,
        /// Top-left Y.
        y: f64,
        /// Width.
        width: f64,
        /// Height.
        height: f64,
        /// The corner radius X.
        rx: Option<f64>,
        /// The corner radius Y.
        ry: Option<f64>,
        /// The fill colour.
        fill: Option<String>,
        /// The stroke colour.
        stroke: Option<String>,
        /// The stroke width.
        stroke_width: Option<f64>,
        /// The opacity.
        opacity: Option<f64>,
    },
    /// `ellipse` — cx,cy,rx,ry, fill (#000000), stroke (none), strokeWidth (1), opacity (1).
    Ellipse {
        /// Centre X.
        cx: f64,
        /// Centre Y.
        cy: f64,
        /// Radius X.
        rx: f64,
        /// Radius Y.
        ry: f64,
        /// The fill colour.
        fill: Option<String>,
        /// The stroke colour.
        stroke: Option<String>,
        /// The stroke width.
        stroke_width: Option<f64>,
        /// The opacity.
        opacity: Option<f64>,
    },
    /// `polygon` — points (3..4096), fill (#000000), stroke (none), strokeWidth (1), opacity (1).
    Polygon {
        /// The points, in paint order (the renderer closes the polygon).
        points: Vec<CanvasPoint>,
        /// The fill colour.
        fill: Option<String>,
        /// The stroke colour.
        stroke: Option<String>,
        /// The stroke width.
        stroke_width: Option<f64>,
        /// The opacity.
        opacity: Option<f64>,
    },
    /// `path` — d (the charset-gated SVG path), fill (none), stroke (#000000), strokeWidth (1), opacity (1).
    Path {
        /// The path data.
        d: String,
        /// The fill colour.
        fill: Option<String>,
        /// The stroke colour.
        stroke: Option<String>,
        /// The stroke width.
        stroke_width: Option<f64>,
        /// The opacity.
        opacity: Option<f64>,
    },
    /// `text` — x,y,text, optional fontSize (16), fontFamily, anchor, weight, fill (#000000), opacity (1).
    Text {
        /// X (the anchor decides where the estimated box sits).
        x: f64,
        /// Y — the TOP of the glyph box, not the baseline (the projection moves it down one em).
        y: f64,
        /// The text, XML-escaped by the projection.
        text: String,
        /// The font size.
        font_size: Option<f64>,
        /// The generic font family.
        font_family: Option<String>,
        /// The anchor.
        anchor: Option<String>,
        /// The weight.
        weight: Option<String>,
        /// The fill colour.
        fill: Option<String>,
        /// The opacity.
        opacity: Option<f64>,
    },
}

impl CanvasOp {
    /// The op's type name (the enum's discriminator, as DATA).
    #[must_use]
    pub fn op_type(&self) -> &'static str {
        match self {
            Self::Line { .. } => "line",
            Self::Rect { .. } => "rect",
            Self::Ellipse { .. } => "ellipse",
            Self::Polygon { .. } => "polygon",
            Self::Path { .. } => "path",
            Self::Text { .. } => "text",
        }
    }
}

/// The document state (TS `CanvasScene`). ARRAY ORDER IS Z-ORDER: a later op paints over
/// an earlier one, and nothing sorts them. `revision` is 0 on `start` and increments by
/// exactly 1 per successful `userDraw`/`canvas clear`.
#[derive(Debug, Clone, PartialEq)]
pub struct CanvasScene {
    /// Always 1 — the projection refuses any other value.
    pub version: u8,
    /// Width in pixels (integer, 64..ceiling).
    pub width: u64,
    /// Height in pixels.
    pub height: u64,
    /// Lowercase `#rrggbb` or the literal `transparent`.
    pub background: String,
    /// The mutation counter.
    pub revision: u64,
    /// The ops, in paint order.
    pub ops: Vec<CanvasOp>,
}

impl CanvasScene {
    /// A fresh scene at revision 0 with no ops (the `start` shape).
    #[must_use]
    pub fn new(width: u64, height: u64, background: String) -> Self {
        Self {
            version: 1,
            width,
            height,
            background,
            revision: 0,
            ops: Vec::new(),
        }
    }
}

// ---------------------------------------------------------------------------
// The JS-spelled serializer (the byte cap's measure)
// ---------------------------------------------------------------------------

/// One f64 the way `String(number)` / `JSON.stringify` prints it: an integer prints
/// without a fraction, `-0` folds to `0`, and everything else uses Rust's shortest
/// round-trip form (which agrees with JS for the values this family's bounds admit —
/// the ONE divergence is a sub-1e-6 figure, which JS would spell exponentially and this
/// prints positionally; coordinates are bounded ±1e6 and sizes [0, 1e6], so it is exotic).
#[must_use]
pub fn format_number(value: f64) -> String {
    // `value == 0.0` covers -0.0 (IEEE equality), which is the `-0` fold TS applies.
    if value == 0.0 {
        return "0".to_string();
    }

    format!("{value}")
}

/// The op's fields in the serializer's order: `type` first, then the fields the caller
/// gave in TABLE order (TS `validateOp` assigns `Object.entries(rules.fields)` order onto
/// a fresh `{ type }`, so the stored key order is table order, never the caller's).
fn op_json(op: &CanvasOp) -> String {
    let mut parts: Vec<String> = vec![format!("\"type\":\"{}\"", op.op_type())];

    // Each arm pushes its fields in table order; `Some` fields print their JS spelling
    // (numbers through `format_number`, strings JSON-escaped).
    match op {
        CanvasOp::Line {
            x1,
            y1,
            x2,
            y2,
            stroke,
            stroke_width,
            opacity,
        } => {
            parts.push(format!("\"x1\":{}", format_number(*x1)));
            parts.push(format!("\"y1\":{}", format_number(*y1)));
            parts.push(format!("\"x2\":{}", format_number(*x2)));
            parts.push(format!("\"y2\":{}", format_number(*y2)));
            push_optional_string(&mut parts, "stroke", stroke.as_deref());
            push_optional_number(&mut parts, "strokeWidth", stroke_width.as_ref());
            push_optional_number(&mut parts, "opacity", opacity.as_ref());
        }
        CanvasOp::Rect {
            x,
            y,
            width,
            height,
            rx,
            ry,
            fill,
            stroke,
            stroke_width,
            opacity,
        } => {
            parts.push(format!("\"x\":{}", format_number(*x)));
            parts.push(format!("\"y\":{}", format_number(*y)));
            parts.push(format!("\"width\":{}", format_number(*width)));
            parts.push(format!("\"height\":{}", format_number(*height)));
            push_optional_number(&mut parts, "rx", rx.as_ref());
            push_optional_number(&mut parts, "ry", ry.as_ref());
            push_optional_string(&mut parts, "fill", fill.as_deref());
            push_optional_string(&mut parts, "stroke", stroke.as_deref());
            push_optional_number(&mut parts, "strokeWidth", stroke_width.as_ref());
            push_optional_number(&mut parts, "opacity", opacity.as_ref());
        }
        CanvasOp::Ellipse {
            cx,
            cy,
            rx,
            ry,
            fill,
            stroke,
            stroke_width,
            opacity,
        } => {
            parts.push(format!("\"cx\":{}", format_number(*cx)));
            parts.push(format!("\"cy\":{}", format_number(*cy)));
            parts.push(format!("\"rx\":{}", format_number(*rx)));
            parts.push(format!("\"ry\":{}", format_number(*ry)));
            push_optional_string(&mut parts, "fill", fill.as_deref());
            push_optional_string(&mut parts, "stroke", stroke.as_deref());
            push_optional_number(&mut parts, "strokeWidth", stroke_width.as_ref());
            push_optional_number(&mut parts, "opacity", opacity.as_ref());
        }
        CanvasOp::Polygon {
            points,
            fill,
            stroke,
            stroke_width,
            opacity,
        } => {
            let points = points
                .iter()
                .map(|point| {
                    format!(
                        "{{\"x\":{},\"y\":{}}}",
                        format_number(point.x),
                        format_number(point.y)
                    )
                })
                .collect::<Vec<_>>()
                .join(",");

            parts.push(format!("\"points\":[{points}]"));
            push_optional_string(&mut parts, "fill", fill.as_deref());
            push_optional_string(&mut parts, "stroke", stroke.as_deref());
            push_optional_number(&mut parts, "strokeWidth", stroke_width.as_ref());
            push_optional_number(&mut parts, "opacity", opacity.as_ref());
        }
        CanvasOp::Path {
            d,
            fill,
            stroke,
            stroke_width,
            opacity,
        } => {
            parts.push(format!("\"d\":{}", json_string(d)));
            push_optional_string(&mut parts, "fill", fill.as_deref());
            push_optional_string(&mut parts, "stroke", stroke.as_deref());
            push_optional_number(&mut parts, "strokeWidth", stroke_width.as_ref());
            push_optional_number(&mut parts, "opacity", opacity.as_ref());
        }
        CanvasOp::Text {
            x,
            y,
            text,
            font_size,
            font_family,
            anchor,
            weight,
            fill,
            opacity,
        } => {
            parts.push(format!("\"x\":{}", format_number(*x)));
            parts.push(format!("\"y\":{}", format_number(*y)));
            parts.push(format!("\"text\":{}", json_string(text)));
            push_optional_number(&mut parts, "fontSize", font_size.as_ref());
            push_optional_string(&mut parts, "fontFamily", font_family.as_deref());
            push_optional_string(&mut parts, "anchor", anchor.as_deref());
            push_optional_string(&mut parts, "weight", weight.as_deref());
            push_optional_string(&mut parts, "fill", fill.as_deref());
            push_optional_number(&mut parts, "opacity", opacity.as_ref());
        }
    }

    format!("{{{}}}", parts.join(","))
}

/// A JSON string value with the escape set `JSON.stringify` and serde_json share for the
/// characters this family admits (quotes, backslash, and the control chars below 0x20).
fn json_string(text: &str) -> String {
    let mut out = String::with_capacity(text.len() + 2);

    out.push('"');

    for character in text.chars() {
        match character {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            other if (other as u32) < 0x20 => {
                out.push_str(&format!("\\u{:04x}", other as u32));
            }
            other => out.push(other),
        }
    }

    out.push('"');

    out
}

fn push_optional_string(parts: &mut Vec<String>, name: &str, value: Option<&str>) {
    if let Some(value) = value {
        parts.push(format!("\"{name}\":{}", json_string(value)));
    }
}

fn push_optional_number(parts: &mut Vec<String>, name: &str, value: Option<&f64>) {
    if let Some(value) = value {
        parts.push(format!("\"{name}\":{}", format_number(*value)));
    }
}

/// THE SERIALIZED SCENE, in `JSON.stringify(scene)`'s key order (the spread preserves
/// insertion order: version, width, height, background, revision, ops). This is the
/// string `maxSceneBytes` measures in UTF-8 bytes — the cap's sentence quotes its length.
#[must_use]
pub fn scene_json(scene: &CanvasScene) -> String {
    let ops = scene.ops.iter().map(op_json).collect::<Vec<_>>().join(",");

    format!(
        "{{\"version\":{},\"width\":{},\"height\":{},\"background\":{},\"revision\":{},\"ops\":[{ops}]}}",
        scene.version,
        scene.width,
        scene.height,
        json_string(&scene.background),
        scene.revision,
    )
}

/// The serialized scene's BYTE length (UTF-8) — the `maxSceneBytes` measure. TS counts
/// `TextEncoder().encode(json).length`; a scene of non-ASCII text is longer in UTF-8 than
/// in characters, which is exactly why the cap measures bytes.
#[must_use]
pub fn scene_bytes(scene: &CanvasScene) -> usize {
    scene_json(scene).len()
}
