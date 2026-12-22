//! The canvas projection — the pure SVG half of the canvas family (TS
//! `canvas/svg.ts`, the whole file).
//!
//! WHAT "PURE" MEANS HERE
//! ----------------------
//! `scene_to_svg` is a total function from a `CanvasScene` to ONE self-contained SVG
//! document string: no browser, no clock, no randomness, no mutation of the input. That
//! is what makes the whole projection pinnable offline, and it is why this module imports
//! nothing but the scene model — the same rule ../browser/fit.ts follows.
//!
//! WHY SVG AND NOT A DRAW-SCRIPT
//! -----------------------------
//! The model supplies STRUCTURED PRIMITIVES and the projection generates every tag and
//! every attribute, so there is no `<script>`, `<foreignObject>`, `<use>`, `<image>`,
//! `style` attribute, external `href`, CSS `url()` or `@import` anywhere in the output.
//! Only three values reach this module from the model at all — a color, a path `d`, and
//! text content — and each is gated HERE as well as in the registry: the registry
//! validates a batch before it is applied (so a refusal can name `ops[i].<field>`), and
//! the projection re-checks the two grammars and escapes the text, because it is the
//! LAST thing the scene passes before it becomes markup.
//!
//! GEOMETRY LIVES HERE TOO (`op_geometry`)
//! ---------------------------------------
//! The projection needs each shape's box to draw it, and the registry needs the SAME box
//! to compute `userDraw`'s `bounds` and `clipped`. One source keeps the two from drifting
//! apart: a `clipped: false` that disagrees with the picture the renderer painted is
//! worse than no flag at all.

use serde_json::Value;

use crate::tools::canvas::scene::{
    MAX_PATH_DATA_CHARS, MAX_POLYGON_POINTS, MAX_TEXT_CHARS, MIN_POLYGON_POINTS, format_number,
};

// ---------------------------------------------------------------------------
// The projection's own grammar bounds
// ---------------------------------------------------------------------------

/// The SVG namespace, emitted on every document (TS `SVG_NAMESPACE`).
pub const SVG_NAMESPACE: &str = "http://www.w3.org/2000/svg";

/// The ten named colors (TS `CANVAS_NAMED_COLORS`) — deliberately small: a color field
/// that accepted an arbitrary CSS keyword would also accept `url(...)` and `var(...)`
/// with one more character of laxity, and those are the two that reach into a document.
pub const CANVAS_NAMED_COLORS: [&str; 10] = [
    "black", "white", "red", "green", "blue", "yellow", "orange", "purple", "gray", "grey",
];

/// The sentence that names the color grammar (TS `CANVAS_COLOR_RULE`).
#[must_use]
pub fn canvas_color_rule() -> String {
    format!(
        "use \"#rgb\", \"#rrggbb\", \"#rrggbbaa\", \"none\", \"transparent\", or one of {}",
        CANVAS_NAMED_COLORS.join(", ")
    )
}

/// The sentence that names the path charset (TS `PATH_DATA_RULE`).
pub const PATH_DATA_RULE: &str = "only M m L l H h V v C c S s Q q T t A a Z z, digits, \".\", \"-\", \"+\", \"e\", \"E\", commas and spaces are allowed";

// The path grammar, as SETS of allowed single characters (TS's three consts).
const PATH_COMMANDS: &str = "MmLlHhVvCcSsQqTtAaZz";
const PATH_SEPARATORS: &str = ", \t\r\n";
const PATH_NUMBER_CHARS: &str = "0123456789.-+eE";

// ---------------------------------------------------------------------------
// The shared vocabulary checks (the registry imports these, so ONE rule governs
// both doors)
// ---------------------------------------------------------------------------

/// XML text/attribute escaping. `&` FIRST: escaping it last would re-escape the `&lt;`
/// the previous passes produced and turn `<` into `&amp;lt;`. All five characters go,
/// including inside an element's TEXT.
#[must_use]
pub fn escape_xml(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

/// One color, canonicalized: trimmed and lowercased, exactly as the projection emits it.
/// `None` when the value is NOT a canvas color — the caller owns the sentence, because
/// the registry's refusal must name `ops[i].stroke` while the projection's must name the
/// scene index.
///
/// What is accepted: `none`, `transparent`, `#rgb`, `#rrggbb`, `#rrggbbaa`, and the ten
/// named colors. The SHORT hex is kept short (`#abc` projects as `#abc`): §5.1 expands
/// `#rgb` only for the background. The length bound counts characters (TS's `.length` is
/// UTF-16 units; a color carrying non-ASCII is refused by every check below anyway).
#[must_use]
pub fn normalize_canvas_color(value: &Value) -> Option<String> {
    let text = value.as_str()?.trim().to_lowercase();

    if text.is_empty() || text.chars().count() > 64 {
        return None;
    }

    if text == "none" || text == "transparent" {
        return Some(text);
    }

    if is_hex(&text, 3) || is_hex(&text, 6) || is_hex(&text, 8) {
        return Some(text);
    }

    CANVAS_NAMED_COLORS.contains(&text.as_str()).then_some(text)
}

/// `#` plus exactly `digits` hex glyphs (the three spellings, matched AFTER
/// normalization, so `#ABC` and `#abc` are the same color and one pin covers both).
fn is_hex(text: &str, digits: usize) -> bool {
    let Some(rest) = text.strip_prefix('#') else {
        return false;
    };

    rest.chars().count() == digits
        && rest
            .chars()
            .all(|character| matches!(character, '0'..='9' | 'a'..='f'))
}

/// The path `d` charset: commands, digits, the number characters, commas and whitespace.
/// A CHARSET check, not a path parser — the injection answer is ours: `url(#g)`,
/// `javascript:`, `"` `<` `>` all fail because no character they need is in the charset.
#[must_use]
pub fn is_valid_path_data(value: &Value) -> bool {
    let Some(text) = value.as_str() else {
        return false;
    };

    let count = text.chars().count();

    if count == 0 || count > MAX_PATH_DATA_CHARS {
        return false;
    }

    text.chars().all(|glyph| {
        PATH_COMMANDS.contains(glyph)
            || PATH_NUMBER_CHARS.contains(glyph)
            || PATH_SEPARATORS.contains(glyph)
    })
}

/// The background normalization `canvas start` performs (TS `resolveBackground`):
/// trim + lowercase; `transparent` verbatim; `#rrggbb` verbatim; `#rgb` EXPANDS
/// (`#abc` → `#aabbcc` — the one field whose canonical spelling the tool contract
/// fixes). `None` when the value is none of those.
#[must_use]
pub fn normalize_background(value: &Value) -> Option<String> {
    let text = value.as_str()?.trim().to_lowercase();

    if text == "transparent" {
        return Some(text);
    }

    if is_hex(&text, 6) {
        return Some(text);
    }

    if is_hex(&text, 3) {
        let digits: Vec<char> = text.chars().skip(1).collect();

        return Some(format!(
            "#{}{}{}{}{}{}",
            digits[0], digits[0], digits[1], digits[1], digits[2], digits[2]
        ));
    }

    None
}

// ---------------------------------------------------------------------------
// Numbers and paint resolution
// ---------------------------------------------------------------------------

/// A number the projection may emit: the registry bounds every coordinate and size
/// before a batch is applied, so the finite check here is the SECOND door — it turns a
/// hand-written scene carrying `NaN` into one readable sentence instead of an SVG
/// document full of `NaN`.
fn number(value: f64, label: &str) -> Result<f64, String> {
    if !value.is_finite() {
        return Err(format!(
            "canvas scene {label} is {}, which is not a finite number; the scene must be validated before it is projected.",
            format_number(value)
        ));
    }

    Ok(value)
}

/// The SVG spelling of a number: `format_number` (the JS spelling, `-0` folded to `0`).
fn format(value: f64) -> String {
    format_number(value)
}

/// Rounding for the MODEL-FACING geometry (never for the projected attributes): the
/// estimates are float arithmetic, and a tool result reading `width: 19.200000000000003`
/// is the same number the model cannot use, wearing a costume. JS `Math.round` is
/// floor(x + 0.5) — mirrored exactly (a Rust `.round()` differs on negative halves).
fn round3(value: f64) -> f64 {
    (value * 1000.0 + 0.5).floor() / 1000.0
}

/// One attribute, with its value escaped on the way out (the escape is the belt behind
/// the grammars: a validated color or path cannot contain `"` in the first place).
fn attribute(name: &str, value: &str) -> String {
    format!("{name}=\"{}\"", escape_xml(value))
}

fn attributes(pairs: &[(String, String)]) -> String {
    pairs
        .iter()
        .map(|(name, value)| attribute(name, value))
        .collect::<Vec<_>>()
        .join(" ")
}

/// Resolved paint for one op: `fill`/`stroke` are `None` when the resolved value is
/// `none` (the projection OMITS the attribute rather than emitting `fill="none"`), and
/// `strokeWidth` is only ever present with a stroke.
struct Paint {
    fill: Option<String>,
    stroke: Option<String>,
    stroke_width: Option<f64>,
    opacity: f64,
}

/// A paint field: the color, or the default, or `none`. `none` becomes `None`.
fn paint_value(value: Option<&str>, label: &str, fallback: &str) -> Result<Option<String>, String> {
    let resolved = match value {
        None => fallback.to_string(),
        Some(value) => value.to_string(),
    };

    if resolved == "none" {
        return Ok(None);
    }

    if normalize_canvas_color(&Value::String(resolved.clone())).is_none() {
        return Err(format!(
            "{label} is {}, which is not a canvas color; {}.",
            quote_value(&Value::String(resolved)),
            canvas_color_rule()
        ));
    }

    Ok(Some(resolved))
}

/// How a value is quoted back in a refusal: the JSON spelling (serde_json's `to_string`
/// is `JSON.stringify` for the values that reach here).
fn quote_value(value: &Value) -> String {
    value.to_string()
}

/// A stroke width, legal only when a stroke exists.
fn paint_width(value: Option<f64>, stroke: Option<&str>) -> Option<f64> {
    stroke?;

    Some(value.unwrap_or(1.0))
}

/// Resolve one op's paint against its type's defaults (TS `resolvePaint`).
fn resolve_paint(
    op: &crate::tools::canvas::scene::CanvasOp,
    index: usize,
) -> Result<Paint, String> {
    let label = |field: &str| format!("ops[{index}].{field}");

    match op {
        // A line has no fill: it IS a stroke, and its default color is black so a model
        // that only gives coordinates still gets a visible line.
        crate::tools::canvas::scene::CanvasOp::Line {
            stroke,
            stroke_width,
            opacity,
            ..
        } => {
            let stroke = paint_value(
                stroke.as_deref(),
                &label("stroke"),
                crate::tools::canvas::scene::default_stroke("line"),
            )?;

            Ok(Paint {
                fill: None,
                stroke_width: paint_width(*stroke_width, stroke.as_deref()),
                stroke,
                opacity: opacity.unwrap_or(1.0),
            })
        }

        // A filled shape, no outline until the model asks for one (§5.2).
        crate::tools::canvas::scene::CanvasOp::Rect {
            fill,
            stroke,
            stroke_width,
            opacity,
            ..
        }
        | crate::tools::canvas::scene::CanvasOp::Ellipse {
            fill,
            stroke,
            stroke_width,
            opacity,
            ..
        }
        | crate::tools::canvas::scene::CanvasOp::Polygon {
            fill,
            stroke,
            stroke_width,
            opacity,
            ..
        } => {
            let stroke = paint_value(
                stroke.as_deref(),
                &label("stroke"),
                crate::tools::canvas::scene::default_stroke(op.op_type()),
            )?;

            Ok(Paint {
                fill: paint_value(fill.as_deref(), &label("fill"), "#000000")?,
                stroke_width: paint_width(*stroke_width, stroke.as_deref()),
                stroke,
                opacity: opacity.unwrap_or(1.0),
            })
        }

        // The mirror image: a path is the outline tool, so it fills nothing and strokes
        // black by default.
        crate::tools::canvas::scene::CanvasOp::Path {
            fill,
            stroke,
            stroke_width,
            opacity,
            ..
        } => {
            let stroke = paint_value(
                stroke.as_deref(),
                &label("stroke"),
                crate::tools::canvas::scene::default_stroke("path"),
            )?;

            Ok(Paint {
                fill: paint_value(fill.as_deref(), &label("fill"), "none")?,
                stroke_width: paint_width(*stroke_width, stroke.as_deref()),
                stroke,
                opacity: opacity.unwrap_or(1.0),
            })
        }

        // Text paints a fill only: there is no stroke field on a `text` op.
        crate::tools::canvas::scene::CanvasOp::Text { fill, opacity, .. } => Ok(Paint {
            fill: paint_value(fill.as_deref(), &label("fill"), "#000000")?,
            stroke: None,
            stroke_width: None,
            opacity: opacity.unwrap_or(1.0),
        }),
    }
}

/// The paint attributes, in the fixed order §7.2's element list uses: fill, stroke,
/// stroke-width, opacity. A stroke width of 1 is EMITTED (the model asked for a stroke,
/// and an explicit width is the difference between "the renderer chose 1" and "this
/// document says 1").
fn paint_attributes(paint: &Paint) -> Vec<(String, String)> {
    let mut pairs: Vec<(String, String)> = Vec::new();

    if let Some(fill) = &paint.fill {
        pairs.push(("fill".to_string(), fill.clone()));
    }

    if let Some(stroke) = &paint.stroke {
        pairs.push(("stroke".to_string(), stroke.clone()));
        pairs.push((
            "stroke-width".to_string(),
            format(paint.stroke_width.unwrap_or(1.0)),
        ));
    }

    pairs.push(("opacity".to_string(), format(paint.opacity)));

    pairs
}

// ---------------------------------------------------------------------------
// One element per op
// ---------------------------------------------------------------------------

/// A required coordinate of one op, with the finite check.
fn coord(value: f64, label: &str) -> Result<f64, String> {
    number(value, label)
}

/// A polygon's `points` attribute: `x,y x,y ...`, the compact SVG spelling.
fn points_attribute(
    points: &[crate::tools::canvas::scene::CanvasPoint],
    label: &str,
) -> Result<String, String> {
    if points.len() < MIN_POLYGON_POINTS {
        return Err(format!(
            "{label} has {} points; a polygon needs at least {MIN_POLYGON_POINTS}.",
            points.len()
        ));
    }

    if points.len() > MAX_POLYGON_POINTS {
        return Err(format!(
            "{label} has {} points, over the {MAX_POLYGON_POINTS} cap.",
            points.len()
        ));
    }

    let mut parts = Vec::with_capacity(points.len());

    for (index, point) in points.iter().enumerate() {
        parts.push(format!(
            "{},{}",
            format(coord(point.x, &format!("{label}[{index}].x"))?),
            format(coord(point.y, &format!("{label}[{index}].y"))?)
        ));
    }

    Ok(parts.join(" "))
}

/// A `text` op's font field, each validated against the enum it belongs to.
fn text_field(
    value: Option<&str>,
    label: &str,
    allowed: &[&str],
    fallback: &str,
) -> Result<String, String> {
    let Some(value) = value else {
        return Ok(fallback.to_string());
    };

    if !allowed.contains(&value) {
        return Err(format!(
            "{label} is {}; use one of {}.",
            quote_value(&Value::String(value.to_string())),
            allowed.join(", ")
        ));
    }

    Ok(value.to_string())
}

/// ONE op, one element. Self-closing for the five shapes that have no content, and a
/// text element whose ONLY content is the escaped string — never markup, never a second
/// element, whatever the model sent.
fn element_for(op: &crate::tools::canvas::scene::CanvasOp, index: usize) -> Result<String, String> {
    let label = |field: &str| format!("ops[{index}].{field}");
    let paint = resolve_paint(op, index)?;
    let style = paint_attributes(&paint);

    match op {
        crate::tools::canvas::scene::CanvasOp::Line { x1, y1, x2, y2, .. } => {
            let mut pairs = vec![
                ("x1".to_string(), format(coord(*x1, &label("x1"))?)),
                ("y1".to_string(), format(coord(*y1, &label("y1"))?)),
                ("x2".to_string(), format(coord(*x2, &label("x2"))?)),
                ("y2".to_string(), format(coord(*y2, &label("y2"))?)),
            ];

            pairs.extend(style);

            Ok(format!("<line {}/>", attributes(&pairs)))
        }

        crate::tools::canvas::scene::CanvasOp::Rect {
            x,
            y,
            width,
            height,
            rx,
            ry,
            ..
        } => {
            // `rx`/`ry` are optional GEOMETRY (unlike the paint fields), so they are
            // emitted only when the op carries them; SVG's own rounded-rect default is
            // a square corner, which is what omitting them means.
            let mut pairs = vec![
                ("x".to_string(), format(coord(*x, &label("x"))?)),
                ("y".to_string(), format(coord(*y, &label("y"))?)),
                ("width".to_string(), format(coord(*width, &label("width"))?)),
                (
                    "height".to_string(),
                    format(coord(*height, &label("height"))?),
                ),
            ];

            if let Some(rx) = rx {
                pairs.push(("rx".to_string(), format(coord(*rx, &label("rx"))?)));
            }

            if let Some(ry) = ry {
                pairs.push(("ry".to_string(), format(coord(*ry, &label("ry"))?)));
            }

            pairs.extend(style);

            Ok(format!("<rect {}/>", attributes(&pairs)))
        }

        crate::tools::canvas::scene::CanvasOp::Ellipse { cx, cy, rx, ry, .. } => {
            let mut pairs = vec![
                ("cx".to_string(), format(coord(*cx, &label("cx"))?)),
                ("cy".to_string(), format(coord(*cy, &label("cy"))?)),
                ("rx".to_string(), format(coord(*rx, &label("rx"))?)),
                ("ry".to_string(), format(coord(*ry, &label("ry"))?)),
            ];

            pairs.extend(style);

            Ok(format!("<ellipse {}/>", attributes(&pairs)))
        }

        crate::tools::canvas::scene::CanvasOp::Polygon { points, .. } => {
            let mut pairs = vec![(
                "points".to_string(),
                points_attribute(points, &label("points"))?,
            )];

            pairs.extend(style);

            Ok(format!("<polygon {}/>", attributes(&pairs)))
        }

        crate::tools::canvas::scene::CanvasOp::Path { d, .. } => {
            // The grammar check is re-run here (the registry already refused the batch if
            // it failed): the path is the one field whose value becomes an attribute
            // VERBATIM, so this is the last place it can be stopped.
            if !is_valid_path_data(&Value::String(d.clone())) {
                return Err(format!(
                    "ops[{index}].d is {}, which is outside the SVG path grammar; {}.",
                    quote_value(&Value::String(d.clone())),
                    PATH_DATA_RULE
                ));
            }

            let mut pairs = vec![("d".to_string(), d.clone())];

            pairs.extend(style);

            Ok(format!("<path {}/>", attributes(&pairs)))
        }

        crate::tools::canvas::scene::CanvasOp::Text {
            x,
            y,
            text,
            font_size,
            font_family,
            anchor,
            weight,
            ..
        } => {
            let size = font_size
                .map(|size| coord(size, &label("fontSize")))
                .transpose()?
                .unwrap_or(16.0);

            if text.is_empty() {
                return Err(format!(
                    "{} is {}; a text op needs at least one character.",
                    label("text"),
                    quote_value(&Value::String(text.clone()))
                ));
            }

            if text.chars().count() > MAX_TEXT_CHARS {
                return Err(format!(
                    "{} is {} characters, over the {MAX_TEXT_CHARS} cap.",
                    label("text"),
                    text.chars().count()
                ));
            }

            // `y` is the TOP of the glyph box in the tool contract, and SVG's `y` is the
            // BASELINE, so the projection moves it down by one em (§5.2).
            let baseline = coord(*y, &label("y"))? + size;

            let mut pairs = vec![
                ("x".to_string(), format(coord(*x, &label("x"))?)),
                ("y".to_string(), format(baseline)),
                ("font-size".to_string(), format(size)),
                (
                    "font-family".to_string(),
                    text_field(
                        font_family.as_deref(),
                        &label("fontFamily"),
                        &crate::tools::canvas::scene::FONT_FAMILIES,
                        "sans-serif",
                    )?,
                ),
                (
                    "text-anchor".to_string(),
                    text_field(
                        anchor.as_deref(),
                        &label("anchor"),
                        &crate::tools::canvas::scene::TEXT_ANCHORS,
                        "start",
                    )?,
                ),
                (
                    "font-weight".to_string(),
                    text_field(
                        weight.as_deref(),
                        &label("weight"),
                        &crate::tools::canvas::scene::FONT_WEIGHTS,
                        "normal",
                    )?,
                ),
            ];

            pairs.extend(style);

            Ok(format!(
                "<text {}>{}</text>",
                attributes(&pairs),
                escape_xml(text)
            ))
        }
    }
}

// ---------------------------------------------------------------------------
// Geometry (the same boxes, for `bounds` and `clipped`)
// ---------------------------------------------------------------------------

/// An axis-aligned box in the canvas' own coordinate space (TS `CanvasGeometry`).
pub type CanvasGeometry = crate::tools::canvas::scene::CanvasRect;

/// Corners to a rounded box. Every model-facing geometry figure goes through `round3`
/// here, so no caller has to remember to round and no projection pin can show float noise.
fn box_of(x_min: f64, y_min: f64, x_max: f64, y_max: f64) -> CanvasGeometry {
    CanvasGeometry {
        x: round3(x_min),
        y: round3(y_min),
        width: round3(x_max - x_min),
        height: round3(y_max - y_min),
    }
}

/// The conventional average advance width of a generic family, in em (TS
/// `TEXT_AVG_CHAR_EM`): the geometry the model is told about is an ESTIMATE —
/// 0.6em per character is the usual figure for a sans-serif, and the alternative would
/// make `clipped: false` a lie about text near the right edge.
const TEXT_AVG_CHAR_EM: f64 = 0.6;

/// One op's painted box, UCLIPPED: the registry clips it for `bounds` and reads the
/// overhang for `clipped` (§5.2). Two honest approximations, both stated rather than
/// hidden: `text` uses the advance estimate above with the anchor deciding placement,
/// and `path` reads the NUMBERS in `d` as x/y pairs (exact for paired commands, may
/// shift for `H`/`V` and arc radii). Stroke width is deliberately NOT folded in.
pub fn op_geometry(op: &crate::tools::canvas::scene::CanvasOp) -> Result<CanvasGeometry, String> {
    use crate::tools::canvas::scene::CanvasOp as Op;

    match op {
        Op::Line { x1, y1, x2, y2, .. } => {
            Ok(box_of(x1.min(*x2), y1.min(*y2), x1.max(*x2), y1.max(*y2)))
        }

        Op::Rect {
            x,
            y,
            width,
            height,
            ..
        } => {
            // A negative width/height still has a box: SVG would clamp it, and the
            // registry reports the same rectangle the projection would show.
            Ok(box_of(
                (*x).min(x + width),
                (*y).min(y + height),
                (*x).max(x + width),
                (*y).max(y + height),
            ))
        }

        Op::Ellipse { cx, cy, rx, ry, .. } => Ok(box_of(
            cx - rx.abs(),
            cy - ry.abs(),
            cx + rx.abs(),
            cy + ry.abs(),
        )),

        Op::Polygon { points, .. } => {
            if points.is_empty() {
                return Err(format!(
                    "polygon.points is []; a polygon needs at least {MIN_POLYGON_POINTS} points."
                ));
            }

            let mut x_min = f64::INFINITY;
            let mut y_min = f64::INFINITY;
            let mut x_max = f64::NEG_INFINITY;
            let mut y_max = f64::NEG_INFINITY;

            for point in points {
                x_min = x_min.min(point.x);
                y_min = y_min.min(point.y);
                x_max = x_max.max(point.x);
                y_max = y_max.max(point.y);
            }

            Ok(box_of(x_min, y_min, x_max, y_max))
        }

        Op::Path { d, .. } => {
            if !is_valid_path_data(&Value::String(d.clone())) {
                return Err(format!(
                    "path.d is {}, which is outside the SVG path grammar.",
                    quote_value(&Value::String(d.clone()))
                ));
            }

            // The numeric tokens only; the commands are skipped. An ODD count means the
            // last token belongs to an `H`/`V`/arc parameter, and it is read as an x
            // (the reading that costs nothing when the path is all paired commands).
            let mut x_min = f64::INFINITY;
            let mut y_min = f64::INFINITY;
            let mut x_max = f64::NEG_INFINITY;
            let mut y_max = f64::NEG_INFINITY;
            let mut at = 0usize;
            let mut token = String::new();

            let push = |token: &str,
                        x_min: &mut f64,
                        y_min: &mut f64,
                        x_max: &mut f64,
                        y_max: &mut f64,
                        at: &mut usize| {
                let Ok(parsed) = token.parse::<f64>() else {
                    return;
                };

                if !parsed.is_finite() {
                    return;
                }

                if (*at).is_multiple_of(2) {
                    *x_min = x_min.min(parsed);
                    *x_max = x_max.max(parsed);
                } else {
                    *y_min = y_min.min(parsed);
                    *y_max = y_max.max(parsed);
                }

                *at += 1;
            };

            for glyph in d.chars() {
                if !PATH_NUMBER_CHARS.contains(glyph) {
                    if !token.is_empty() {
                        push(
                            &token, &mut x_min, &mut y_min, &mut x_max, &mut y_max, &mut at,
                        );
                        token.clear();
                    }

                    continue;
                }

                // A number may start with `-`/`+` right after a digit (`M10-5` is a legal
                // path), so a sign that follows a completed number starts a new token.
                // A sign AFTER `e`/`E` does not: `1e-5` is one number, and splitting it
                // would throw the mantissa away as an unparseable token.
                if (glyph == '-' || glyph == '+')
                    && !token.is_empty()
                    && !token.ends_with(['e', 'E'])
                {
                    push(
                        &token, &mut x_min, &mut y_min, &mut x_max, &mut y_max, &mut at,
                    );
                    token.clear();
                    token.push(glyph);

                    continue;
                }

                token.push(glyph);
            }

            if !token.is_empty() {
                push(
                    &token, &mut x_min, &mut y_min, &mut x_max, &mut y_max, &mut at,
                );
            }

            // `Z` alone, or a path of only commands, has no numbers at all: the box is
            // the degenerate one at the origin, which the registry reports as `null`.
            if at == 0 {
                return Ok(CanvasGeometry {
                    x: 0.0,
                    y: 0.0,
                    width: 0.0,
                    height: 0.0,
                });
            }

            // A path with ONE number (`M5`) has a y range of nothing: fall back to the x
            // figure for both so the box stays a point rather than an infinite range.
            if y_min > y_max {
                y_min = x_min;
                y_max = x_max;
            }

            if x_min > x_max {
                x_min = y_min;
                x_max = y_max;
            }

            Ok(box_of(x_min, y_min, x_max, y_max))
        }

        Op::Text {
            x,
            y,
            text,
            font_size,
            anchor,
            ..
        } => {
            let size = font_size.unwrap_or(16.0);

            // Code points, not UTF-16 units: an emoji is one character to the model and
            // should cost one character's width.
            let characters = text.chars().count() as f64;
            let width = size * TEXT_AVG_CHAR_EM * characters;

            // The anchor decides where the estimated box sits around `x`: `start` is the
            // left edge, `middle` centres on x, `end` puts the right edge on x.
            let left = match anchor.as_deref() {
                Some("middle") => x - width / 2.0,
                Some("end") => x - width,
                _ => *x,
            };

            Ok(CanvasGeometry {
                x: round3(left),
                y: round3(*y),
                width: round3(width),
                height: round3(size),
            })
        }
    }
}

// ---------------------------------------------------------------------------
// The projection
// ---------------------------------------------------------------------------

/// The projection's options (TS `SceneToSvgOptions`).
#[derive(Debug, Clone, Default)]
pub struct SceneToSvgOptions {
    /// The crop: `viewBox` becomes the region and the emitted `width`/`height` are the
    /// region's, which is what makes a `userView` region a render at its own size.
    pub region: Option<crate::tools::canvas::scene::CanvasRegion>,
    /// Default true. False drops the background rect entirely.
    pub background: bool,
}

impl SceneToSvgOptions {
    /// The whole-canvas projection with the background drawn.
    #[must_use]
    pub fn whole() -> Self {
        Self {
            region: None,
            background: true,
        }
    }
}

/// THE SCENE, as one self-contained SVG document (§7.2). One line per element with two
/// spaces of indent; the attribute ORDER is fixed per element type (never insertion
/// order), so a projection pin stays green when an unrelated field is added. Nothing
/// here clips: the emitted `width`/`height` ARE the crop.
///
/// # Errors
///
/// The refusal sentence when the scene is malformed (a wrong version, a non-positive
/// dimension, a non-canonical background, a non-finite figure, an op that will not
/// project) — every message the TS `fail` sites produce, verbatim.
pub fn scene_to_svg(
    scene: &crate::tools::canvas::scene::CanvasScene,
    options: &SceneToSvgOptions,
) -> Result<String, String> {
    if scene.version != 1 {
        return Err(format!(
            "canvas scene version {} is not supported; this projection emits version 1.",
            scene.version
        ));
    }

    let width = scene.width as f64;
    let height = scene.height as f64;

    if width <= 0.0 || height <= 0.0 {
        return Err(format!(
            "canvas scene is {} x {}; a canvas has positive dimensions.",
            format(width),
            format(height)
        ));
    }

    if scene.background != "transparent" && !is_hex(&scene.background, 6) {
        return Err(format!(
            "canvas scene background is {}; store \"#rrggbb\" (lowercase) or \"transparent\".",
            quote_value(&Value::String(scene.background.clone()))
        ));
    }

    let box_x = options.region.map_or(0.0, |region| region.x as f64);
    let box_y = options.region.map_or(0.0, |region| region.y as f64);
    let box_width = options.region.map_or(width, |region| region.width as f64);
    let box_height = options.region.map_or(height, |region| region.height as f64);

    if box_width <= 0.0 || box_height <= 0.0 {
        return Err(format!(
            "canvas region is {} x {}; a region has positive dimensions.",
            format(box_width),
            format(box_height)
        ));
    }

    let mut lines: Vec<String> = vec![format!(
        "<svg xmlns=\"{}\" width=\"{}\" height=\"{}\" viewBox=\"{} {} {} {}\">",
        SVG_NAMESPACE,
        format(box_width),
        format(box_height),
        format(box_x),
        format(box_y),
        format(box_width),
        format(box_height)
    )];

    // The background rect covers the VIEWBOX, not the whole canvas: a region capture of
    // a canvas with a background must show that background, and a capture of a
    // transparent canvas must show nothing.
    if options.background && scene.background != "transparent" {
        let pairs = vec![
            ("x".to_string(), format(box_x)),
            ("y".to_string(), format(box_y)),
            ("width".to_string(), format(box_width)),
            ("height".to_string(), format(box_height)),
            ("fill".to_string(), scene.background.clone()),
        ];

        lines.push(format!("  <rect {}/>", attributes(&pairs)));
    }

    // ARRAY ORDER IS Z-ORDER (§7.1): the ops are emitted in scene order and nothing
    // sorts them.
    for (index, op) in scene.ops.iter().enumerate() {
        lines.push(format!("  {}", element_for(op, index)?));
    }

    lines.push("</svg>".to_string());

    Ok(lines.join("\n"))
}
