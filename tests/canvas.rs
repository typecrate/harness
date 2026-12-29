//! Integration tests for the canvas family (W11/T22): the scene model and its JS-spelled
//! serializer, the SVG projection and its geometry, the per-session registry (minting, cap,
//! queue, kill/dispose, the scene caps), the renderer seam, the three doors, the surface
//! router's canvas registration, the config loader, and the availability/registration
//! posture.
//!
//! WHAT THIS FILE PINS
//! -------------------
//! Every expected value below is taken from the TypeScript source of record
//! (`packages/underload/harness/src/engine/tools/canvas/**`, `surface/router.ts`, the three
//! `runtime/*.tool.ts` rows) and from the Rust port's stated sentences — NOT observed from
//! this build. The refusal sentences are verbatim pins; a drifted sentence fails a literal.
//!
//! Network-free and browser-free: the renderer tests drive the seam (`CanvasRenderer`) with
//! a scripted stub, and the one engine-level pin (`EngineCanvasRenderer::with_engine`) reads
//! the resolved `OpenRequest` off a `StubEngine` — no Chromium, no network.
//!
//! FIXTURES live under the repo-root `Temp/typecrate-harness/canvas/<pid>-<n>-<test>/` and
//! are removed on `Drop`, per the repo scratch-space rule (`AGENTS.md`).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;

use futures_util::future::BoxFuture;
use serde_json::{Value, json};
use tokio::sync::{Mutex as TokioMutex, Semaphore};
use tokio_util::sync::CancellationToken;

use typecrate_harness::agents::AgentCatalogue;
use typecrate_harness::config::{CanvasOptions, HarnessRuntimeSettings, load_canvas_config};
use typecrate_harness::contract::{
    CreateSessionRequest, HarnessEvent, SessionResponse, ToolAvailabilityState, TurnOutcome,
};
use typecrate_harness::events::EventHub;
use typecrate_harness::ports::{
    Projector, ProjectorFactory, ProjectorSeed, ToolCallOrigin, ToolExecCtx, ToolExecOutcome,
    ToolPolicy, ToolRuntime, TurnExecutor, TurnInput,
};
use typecrate_harness::registry::HarnessRegistry;
use typecrate_harness::store::{Store, StoreConfig};
use typecrate_harness::tools::browser::stub::StubEngine;
use typecrate_harness::tools::browser::{
    BrowserEngine, CaptureSpec, CaptureSpecKind, CapturedImage, ColorScheme, EngineError,
    PageSource, ViewportSpec, WaitUntil,
};
use typecrate_harness::tools::canvas::doors::{canvas as canvas_door, user_draw, user_view};
use typecrate_harness::tools::canvas::registry::{
    CANVAS_DISPOSED_MESSAGE, CanvasBounds, CanvasDrawInput, CanvasRegistry, CanvasRenderInput,
    CanvasStartInput,
};
use typecrate_harness::tools::canvas::render::{
    CanvasRenderError, CanvasRenderRequest, CanvasRenderSession, CanvasRenderer,
    DEFAULT_CANVAS_RENDER_TIMEOUT_MS, EngineCanvasRenderer,
};
use typecrate_harness::tools::canvas::scene::{
    CanvasOp, CanvasPoint, CanvasRect, CanvasRegion, CanvasScene, scene_bytes, scene_json,
};
use typecrate_harness::tools::canvas::svg::{
    PATH_DATA_RULE, SceneToSvgOptions, escape_xml, is_valid_path_data, normalize_background,
    normalize_canvas_color, op_geometry, scene_to_svg,
};
use typecrate_harness::tools::canvas::{CanvasHostMap, CanvasStartResult, format_number};
use typecrate_harness::tools::surface::{
    InteractionVerb, PointerMode, SurfaceKind, SurfaceRouter, resolve_surface_target,
    surface_capabilities, surface_kind_name,
};
use typecrate_harness::tools::{
    CANVAS_ENABLED_HINT, CANVAS_UNCONFIGURED_HINT, CANVAS_VIEW_UNCONFIGURED_HINT, InstanceOwner,
    Options, Registration, ToolRegistry, availability_of, catalogue, missing_capability_hint,
    registration_of,
};

// ---------------------------------------------------------------------------
// Shared helpers
// ---------------------------------------------------------------------------

/// The canvas family's deployment posture at its documented defaults (the env loader's own
/// values, spelled directly so no test reads the process environment).
fn canvas_options() -> CanvasOptions {
    CanvasOptions {
        max_instances: 8,
        max_width: 4096,
        max_height: 4096,
        max_ops_per_call: 256,
        max_scene_ops: 4096,
        max_scene_bytes: 1024 * 1024,
        max_bytes: 0,
        executable: None,
        endpoint: None,
        headless: true,
        max_concurrency: 2,
        allow_private_hosts: false,
        allowed_hosts: Vec::new(),
    }
}

/// The registry's bounds at the default configuration's ceilings.
fn bounds() -> CanvasBounds {
    CanvasBounds {
        max_instances: 8,
        max_width: 4096,
        max_height: 4096,
        max_ops_per_call: 256,
        max_scene_ops: 4096,
        max_scene_bytes: 1024 * 1024,
    }
}

/// One registry over the default bounds with the given renderer seam.
fn registry_with(renderer: Option<Arc<dyn CanvasRenderer>>) -> Arc<CanvasRegistry> {
    registry_with_seams(renderer, bounds())
}

/// One registry with hand-set bounds (the cap and scene-ceiling pins).
fn registry_with_seams(
    renderer: Option<Arc<dyn CanvasRenderer>>,
    bounds: CanvasBounds,
) -> Arc<CanvasRegistry> {
    Arc::new(CanvasRegistry::new_legacy(
        bounds,
        renderer,
        canvas_options().browser_options(),
    ))
}

/// A fresh, uncancelled token.
fn token() -> CancellationToken {
    CancellationToken::new()
}

/// The documented default start (`canvas`'s `start` with no arguments).
fn default_start(registry: &CanvasRegistry) -> CanvasStartResult {
    registry
        .start(CanvasStartInput::default())
        .expect("a default start must succeed")
}

/// One op batch as the door's `ops` argument.
fn batch(op: Value) -> Value {
    json!([op])
}

/// The line op every cap/geometry test uses (the cheapest non-degenerate op).
fn line_op() -> Value {
    json!({"type": "line", "x1": 0, "y1": 0, "x2": 1, "y2": 1})
}

/// A router over the registry, the way the dispatch builds it.
fn router(registry: &Arc<CanvasRegistry>) -> SurfaceRouter {
    SurfaceRouter::with_canvas(Arc::clone(registry))
}

/// `userDraw` over `canvas-1` with one batch, the fixed session token.
async fn draw(router: &SurfaceRouter, ops: Value) -> Result<Value, String> {
    user_draw(
        router,
        &json!({"surfaceId": "canvas-1", "ops": ops}),
        &token(),
    )
    .await
}

/// `userView` over `canvas-1` with the given arguments, the fixed session token. The
/// surface id is injected when absent so an argument-shape pin does not accidentally pin
/// the router's shape verdict.
async fn view(router: &SurfaceRouter, mut arguments: Value) -> Result<Value, String> {
    if arguments.get("surfaceId").is_none() {
        arguments
            .as_object_mut()
            .expect("a view argument object")
            .insert("surfaceId".to_owned(), json!("canvas-1"));
    }

    user_view(router, &arguments, &canvas_options(), &token()).await
}

// ---------------------------------------------------------------------------
// The scripted renderer seam (the test door the registry and the doors ride)
// ---------------------------------------------------------------------------

/// What the scripted renderer answers `open` with.
enum Script {
    /// A working session over the 9-byte canned PNG.
    Image,
    /// A seam failure that is not a sentence: wrapped with the collapsed detail.
    Detail(String),
    /// The engine's sentence: passthrough.
    Sentence(String),
}

/// The shared session state (the specs the ladder asked for, the park gate, the close
/// tally, and the flag that says a capture has parked).
struct Shared {
    specs: TokioMutex<Vec<CaptureSpec>>,
    started: AtomicBool,
    gate: Option<Arc<Semaphore>>,
    closes: AtomicUsize,
}

/// The 9-byte canned PNG (signature + tag 0): the exact bytes every attachment pin encodes.
const CANNED: [u8; 9] = [0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A, 0];

/// One open scripted session: logs every rung spec, optionally parks on the gate, and
/// answers the canned PNG.
struct ScriptedSession {
    shared: Arc<Shared>,
}

impl CanvasRenderSession for ScriptedSession {
    fn capture(&self, spec: &CaptureSpec) -> BoxFuture<'_, Result<CapturedImage, EngineError>> {
        let shared = Arc::clone(&self.shared);
        let spec = spec.clone();

        Box::pin(async move {
            let kind = spec.kind;

            shared.specs.lock().await.push(spec);
            shared.started.store(true, Ordering::SeqCst);

            // THE PARK: a permit the test releases. A semaphore never misses (unlike a
            // notify that could fire before the wait registers), so the queued-write pins
            // cannot flake.
            if let Some(gate) = &shared.gate {
                let _ = gate.acquire().await.map(|permit| permit.forget());
            }

            Ok(CapturedImage {
                data: CANNED.to_vec(),
                mime: match kind {
                    CaptureSpecKind::Png => "image/png",
                    CaptureSpecKind::Jpeg => "image/jpeg",
                },
            })
        })
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        let shared = Arc::clone(&self.shared);

        Box::pin(async move {
            shared.closes.fetch_add(1, Ordering::SeqCst);
        })
    }
}

/// One recorded `open` request: the scene revision, the crop and the timeout the registry
/// handed the seam (the F1 identity fields).
#[derive(Debug, Clone, PartialEq)]
struct RecordedRequest {
    revision: u64,
    region: Option<CanvasRegion>,
    timeout_ms: u64,
}

/// THE SCRIPTED SEAM: records every request, answers per [`Script`], and (with a gate)
/// parks each capture until the test releases it.
struct ScriptedRenderer {
    script: Script,
    opens: AtomicUsize,
    requests: TokioMutex<Vec<RecordedRequest>>,
    shared: Arc<Shared>,
}

impl ScriptedRenderer {
    fn new(script: Script) -> Arc<Self> {
        Self::with_gate(script, None)
    }

    /// A renderer whose captures park on a zero-permit gate (the queued-write pins).
    fn parking() -> (Arc<Self>, Arc<Semaphore>) {
        let gate = Arc::new(Semaphore::new(0));
        let renderer = Self::with_gate(Script::Image, Some(Arc::clone(&gate)));

        (renderer, gate)
    }

    fn with_gate(script: Script, gate: Option<Arc<Semaphore>>) -> Arc<Self> {
        Arc::new(Self {
            script,
            opens: AtomicUsize::new(0),
            requests: TokioMutex::new(Vec::new()),
            shared: Arc::new(Shared {
                specs: TokioMutex::new(Vec::new()),
                started: AtomicBool::new(false),
                gate,
                closes: AtomicUsize::new(0),
            }),
        })
    }

    /// The opens recorded so far.
    fn opens(&self) -> usize {
        self.opens.load(Ordering::SeqCst)
    }

    /// The requests recorded so far.
    async fn requests(&self) -> Vec<RecordedRequest> {
        self.requests.lock().await.clone()
    }

    /// The rung specs the sessions asked for.
    async fn specs(&self) -> Vec<CaptureSpec> {
        self.shared.specs.lock().await.clone()
    }

    /// The session closes recorded.
    fn closes(&self) -> usize {
        self.shared.closes.load(Ordering::SeqCst)
    }

    /// Waits (bounded by the caller) until a capture has parked on the gate.
    async fn wait_started(&self) {
        while !self.shared.started.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
    }
}

impl CanvasRenderer for ScriptedRenderer {
    fn open(
        &self,
        request: &CanvasRenderRequest,
    ) -> BoxFuture<'_, Result<Box<dyn CanvasRenderSession>, CanvasRenderError>> {
        let shared = Arc::clone(&self.shared);
        let recorded = RecordedRequest {
            revision: request.scene.revision,
            region: request.region,
            timeout_ms: request.timeout_ms,
        };

        Box::pin(async move {
            self.opens.fetch_add(1, Ordering::SeqCst);
            self.requests.lock().await.push(recorded);

            match &self.script {
                Script::Image => {
                    Ok(Box::new(ScriptedSession { shared }) as Box<dyn CanvasRenderSession>)
                }
                Script::Detail(detail) => Err(CanvasRenderError::Detail(detail.clone())),
                Script::Sentence(sentence) => Err(CanvasRenderError::Sentence(sentence.clone())),
            }
        })
    }
}

// ---------------------------------------------------------------------------
// The scene model: number spelling and the JS serializer
// ---------------------------------------------------------------------------

#[test]
fn the_number_spelling_folds_negative_zero_and_prints_whole_values_as_integers() {
    // TS `String(number)` discipline: `-0` folds, a whole f64 prints without a fraction,
    // and the rest is the shortest round-trip form (the sub-1e-6 exponent divergence is
    // stated in scene.rs and is exotic for the bounds this family admits).
    assert_eq!(format_number(-0.0), "0");
    assert_eq!(format_number(0.0), "0");
    assert_eq!(format_number(1024.0), "1024");
    assert_eq!(format_number(-1_000_000.0), "-1000000");
    assert_eq!(format_number(0.5), "0.5");
    assert_eq!(format_number(28.8), "28.8");
    assert_eq!(format_number(-2.25), "-2.25");
}

#[test]
fn the_scene_serializer_prints_the_js_key_order_and_the_byte_cap_measures_it() {
    // `JSON.stringify(scene)`'s key order: version, width, height, background, revision,
    // ops; each op's fields in TABLE order (type first, then the fields the caller gave —
    // the stored op carries only what the caller gave, never the defaults).
    let scene = CanvasScene {
        version: 1,
        width: 256,
        height: 64,
        background: "#ffffff".to_owned(),
        revision: 3,
        ops: vec![
            CanvasOp::Line {
                x1: 0.0,
                y1: 0.0,
                x2: 10.0,
                y2: -2.5,
                stroke: Some("red".to_owned()),
                stroke_width: None,
                opacity: Some(0.5),
            },
            CanvasOp::Text {
                x: 1.0,
                y: 2.0,
                text: "a\"b".to_owned(),
                font_size: None,
                font_family: Some("serif".to_owned()),
                anchor: None,
                weight: None,
                fill: None,
                opacity: None,
            },
        ],
    };

    // Hand-computed: the line's stored fields are the REQUIRED four (always present) plus
    // the two the caller gave, in table order; the text carries only x, y, text, fontFamily.
    let expected = r##"{"version":1,"width":256,"height":64,"background":"#ffffff","revision":3,"ops":[{"type":"line","x1":0,"y1":0,"x2":10,"y2":-2.5,"stroke":"red","opacity":0.5},{"type":"text","x":1,"y":2,"text":"a\"b","fontFamily":"serif"}]}"##;

    assert_eq!(scene_json(&scene), expected);
    // The byte cap measures the serialized scene in UTF-8 bytes.
    assert_eq!(scene_bytes(&scene), expected.len());

    // An empty scene serializes with an empty ops array.
    let empty = CanvasScene::new(64, 64, "transparent".to_owned());

    assert_eq!(
        scene_json(&empty),
        r##"{"version":1,"width":64,"height":64,"background":"transparent","revision":0,"ops":[]}"##
    );
}

// ---------------------------------------------------------------------------
// The grammars: color, background, path charset, XML escape
// ---------------------------------------------------------------------------

#[test]
fn the_color_grammar_accepts_the_documented_forms_and_only_those() {
    // Accepted, canonicalized (trimmed + lowercased): the three hex spellings, `none`,
    // `transparent`, and the ten named colors. The SHORT hex is kept short HERE (§5.1
    // expands `#rgb` only for the background).
    assert_eq!(
        normalize_canvas_color(&json!("#abc")),
        Some("#abc".to_owned())
    );
    assert_eq!(
        normalize_canvas_color(&json!(" #F80 ")),
        Some("#f80".to_owned())
    );
    assert_eq!(
        normalize_canvas_color(&json!("#aabbcc")),
        Some("#aabbcc".to_owned())
    );
    assert_eq!(
        normalize_canvas_color(&json!("#aabbccdd")),
        Some("#aabbccdd".to_owned())
    );
    assert_eq!(
        normalize_canvas_color(&json!("none")),
        Some("none".to_owned())
    );
    assert_eq!(
        normalize_canvas_color(&json!("transparent")),
        Some("transparent".to_owned())
    );
    assert_eq!(
        normalize_canvas_color(&json!("RED")),
        Some("red".to_owned())
    );
    assert_eq!(
        normalize_canvas_color(&json!(" grey ")),
        Some("grey".to_owned())
    );

    // Refused: a wrong-length hex, the injection strings, an over-long value, an empty
    // string, and a non-string.
    assert_eq!(normalize_canvas_color(&json!("#abcd")), None);
    assert_eq!(normalize_canvas_color(&json!("url(#g)")), None);
    assert_eq!(normalize_canvas_color(&json!("javascript:alert(1)")), None);
    assert_eq!(normalize_canvas_color(&json!("var(--x)")), None);
    assert_eq!(normalize_canvas_color(&json!("")), None);
    assert_eq!(normalize_canvas_color(&json!("a".repeat(65))), None);
    assert_eq!(normalize_canvas_color(&json!(7)), None);
}

#[test]
fn the_background_normalizer_expands_only_the_short_hex_and_nothing_else() {
    // THE ASYMMETRY (§5.1): `#rgb` EXPANDS for the background (`#abc` → `#aabbcc` — the
    // one field whose canonical spelling the tool contract fixes), while the color field
    // keeps it short (the pin above). `transparent` and `#rrggbb` pass; named colors and
    // wrong-length hexes do NOT pass here.
    assert_eq!(
        normalize_background(&json!("#abc")),
        Some("#aabbcc".to_owned())
    );
    assert_eq!(
        normalize_background(&json!("#ABC")),
        Some("#aabbcc".to_owned())
    );
    assert_eq!(
        normalize_background(&json!("#aabbcc")),
        Some("#aabbcc".to_owned())
    );
    assert_eq!(
        normalize_background(&json!("transparent")),
        Some("transparent".to_owned())
    );
    assert_eq!(normalize_background(&json!("red")), None);
    assert_eq!(normalize_background(&json!("#ab")), None);
    assert_eq!(normalize_background(&json!("#abcde")), None);
    assert_eq!(normalize_background(&json!("")), None);
}

#[test]
fn the_path_charset_gates_the_injection_strings() {
    // The legal alphabet: commands, digits, number characters, commas and whitespace.
    assert!(is_valid_path_data(&json!("M10 20 L30 40")));
    assert!(is_valid_path_data(&json!("M1e-5,5H2V3")));
    assert!(is_valid_path_data(&json!("M0 0 Z")));

    // The injections fail — no character they need is in the charset.
    assert!(!is_valid_path_data(&json!("url(#g)")));
    assert!(!is_valid_path_data(&json!("javascript:alert(1)")));
    assert!(!is_valid_path_data(&json!("M0 0 \"x\"")));
    assert!(!is_valid_path_data(&json!("<")));
    assert!(!is_valid_path_data(&json!(">")));

    // The length bounds: empty is refused, 8192 characters is the cap.
    assert!(!is_valid_path_data(&json!("")));
    assert!(is_valid_path_data(&json!("M".repeat(8192))));
    assert!(!is_valid_path_data(&json!("M".repeat(8193))));

    // The rule sentence the refusals quote (verbatim).
    assert_eq!(
        PATH_DATA_RULE,
        "only M m L l H h V v C c S s Q q T t A a Z z, digits, \".\", \"-\", \"+\", \"e\", \"E\", commas and spaces are allowed"
    );
}

#[test]
fn the_escape_runs_amp_first_and_covers_five_characters() {
    // `&` FIRST: escaping it last would re-escape the `&lt;` the previous passes produced.
    assert_eq!(escape_xml("&"), "&amp;");
    assert_eq!(escape_xml("a < b & c"), "a &lt; b &amp; c");
    assert_eq!(escape_xml("&lt;"), "&amp;lt;");
    assert_eq!(escape_xml("&<>'\""), "&amp;&lt;&gt;&apos;&quot;");
}

// ---------------------------------------------------------------------------
// The projection: one self-contained document per scene
// ---------------------------------------------------------------------------

/// A scene over the documented defaults with one op appended.
fn one_op_scene(op: CanvasOp) -> CanvasScene {
    let mut scene = CanvasScene::new(256, 64, "#ffffff".to_owned());

    scene.ops.push(op);

    scene
}

#[test]
fn the_projection_emits_the_document_with_the_fixed_attribute_order() {
    // The header + background rect + one op + close, one line per element, two-space
    // indent. The six pins are the six op shapes with their DEFAULTS only: a line strokes
    // black, a rect fills black (no stroke), an ellipse fills black, a polygon fills
    // black, a path strokes black (no fill), and text rides the baseline at y + fontSize
    // (the tool contract's y is the TOP of the glyph box).
    let line = scene_to_svg(
        &one_op_scene(CanvasOp::Line {
            x1: 0.0,
            y1: 0.0,
            x2: 10.0,
            y2: 20.0,
            stroke: None,
            stroke_width: None,
            opacity: None,
        }),
        &SceneToSvgOptions::whole(),
    )
    .expect("a defaults line projects");

    assert_eq!(
        line,
        concat!(
            "<svg xmlns=\"http://www.w3.org/2000/svg\" width=\"256\" height=\"64\" viewBox=\"0 0 256 64\">\n",
            "  <rect x=\"0\" y=\"0\" width=\"256\" height=\"64\" fill=\"#ffffff\"/>\n",
            "  <line x1=\"0\" y1=\"0\" x2=\"10\" y2=\"20\" stroke=\"#000000\" stroke-width=\"1\" opacity=\"1\"/>\n",
            "</svg>"
        )
    );

    let rect = scene_to_svg(
        &one_op_scene(CanvasOp::Rect {
            x: 0.0,
            y: 0.0,
            width: 10.0,
            height: 10.0,
            rx: None,
            ry: None,
            fill: None,
            stroke: None,
            stroke_width: None,
            opacity: None,
        }),
        &SceneToSvgOptions::whole(),
    )
    .expect("a defaults rect projects");

    assert!(
        rect.contains(
            "  <rect x=\"0\" y=\"0\" width=\"10\" height=\"10\" fill=\"#000000\" opacity=\"1\"/>"
        ),
        "{rect}"
    );

    let ellipse = scene_to_svg(
        &one_op_scene(CanvasOp::Ellipse {
            cx: 10.0,
            cy: 20.0,
            rx: 5.0,
            ry: 6.0,
            fill: None,
            stroke: None,
            stroke_width: None,
            opacity: None,
        }),
        &SceneToSvgOptions::whole(),
    )
    .expect("a defaults ellipse projects");

    assert!(
        ellipse.contains(
            "  <ellipse cx=\"10\" cy=\"20\" rx=\"5\" ry=\"6\" fill=\"#000000\" opacity=\"1\"/>"
        ),
        "{ellipse}"
    );

    let polygon = scene_to_svg(
        &one_op_scene(CanvasOp::Polygon {
            points: vec![
                CanvasPoint { x: 0.0, y: 0.0 },
                CanvasPoint { x: 10.0, y: 0.0 },
                CanvasPoint { x: 10.0, y: 10.0 },
            ],
            fill: None,
            stroke: None,
            stroke_width: None,
            opacity: None,
        }),
        &SceneToSvgOptions::whole(),
    )
    .expect("a defaults polygon projects");

    assert!(
        polygon.contains("  <polygon points=\"0,0 10,0 10,10\" fill=\"#000000\" opacity=\"1\"/>"),
        "{polygon}"
    );

    let path = scene_to_svg(
        &one_op_scene(CanvasOp::Path {
            d: "M0 0 L10 10".to_owned(),
            fill: None,
            stroke: None,
            stroke_width: None,
            opacity: None,
        }),
        &SceneToSvgOptions::whole(),
    )
    .expect("a defaults path projects");

    assert!(
        path.contains(
            "  <path d=\"M0 0 L10 10\" stroke=\"#000000\" stroke-width=\"1\" opacity=\"1\"/>"
        ),
        "{path}"
    );

    let text = scene_to_svg(
        &one_op_scene(CanvasOp::Text {
            x: 10.0,
            y: 10.0,
            text: "Hi".to_owned(),
            font_size: None,
            font_family: None,
            anchor: None,
            weight: None,
            fill: None,
            opacity: None,
        }),
        &SceneToSvgOptions::whole(),
    )
    .expect("a defaults text projects");

    assert!(
        text.contains("  <text x=\"10\" y=\"26\" font-size=\"16\" font-family=\"sans-serif\" text-anchor=\"start\" font-weight=\"normal\" fill=\"#000000\" opacity=\"1\">Hi</text>"),
        "{text}"
    );
}

#[test]
fn the_projection_keeps_the_given_fields_in_the_table_order() {
    // rx/ry ride BETWEEN the geometry and the paint; the paint order is
    // fill → stroke → stroke-width → opacity; a `none` paint field OMITS the attribute.
    let rect = scene_to_svg(
        &one_op_scene(CanvasOp::Rect {
            x: 1.0,
            y: 2.0,
            width: 3.0,
            height: 4.0,
            rx: Some(5.0),
            ry: Some(6.0),
            fill: Some("red".to_owned()),
            stroke: Some("blue".to_owned()),
            stroke_width: Some(2.5),
            opacity: Some(0.5),
        }),
        &SceneToSvgOptions::whole(),
    )
    .expect("a fully-spelled rect projects");

    assert!(
        rect.contains("  <rect x=\"1\" y=\"2\" width=\"3\" height=\"4\" rx=\"5\" ry=\"6\" fill=\"red\" stroke=\"blue\" stroke-width=\"2.5\" opacity=\"0.5\"/>"),
        "{rect}"
    );

    // A path that fills nothing (the default) and strokes red omits `fill`.
    let path = scene_to_svg(
        &one_op_scene(CanvasOp::Path {
            d: "M0 0".to_owned(),
            fill: Some("none".to_owned()),
            stroke: Some("red".to_owned()),
            stroke_width: Some(3.0),
            opacity: None,
        }),
        &SceneToSvgOptions::whole(),
    )
    .expect("a stroked path projects");

    assert!(
        path.contains("  <path d=\"M0 0\" stroke=\"red\" stroke-width=\"3\" opacity=\"1\"/>"),
        "{path}"
    );

    // A rect filled `none` omits `fill` entirely.
    let rect = scene_to_svg(
        &one_op_scene(CanvasOp::Rect {
            x: 0.0,
            y: 0.0,
            width: 1.0,
            height: 1.0,
            rx: None,
            ry: None,
            fill: Some("none".to_owned()),
            stroke: None,
            stroke_width: None,
            opacity: None,
        }),
        &SceneToSvgOptions::whole(),
    )
    .expect("a fill-none rect projects");

    assert!(
        rect.contains("  <rect x=\"0\" y=\"0\" width=\"1\" height=\"1\" opacity=\"1\"/>"),
        "{rect}"
    );
}

#[test]
fn the_crop_moves_the_viewbox_and_the_background_rect() {
    // THE CROP (§7.2): the region becomes the viewBox AND the emitted width/height, and
    // the background rect covers the VIEWBOX, not the whole canvas.
    let mut scene = CanvasScene::new(256, 64, "#ffffff".to_owned());

    scene.ops.push(CanvasOp::Line {
        x1: 12.0,
        y1: 22.0,
        x2: 14.0,
        y2: 24.0,
        stroke: None,
        stroke_width: None,
        opacity: None,
    });

    let svg = scene_to_svg(
        &scene,
        &SceneToSvgOptions {
            region: Some(CanvasRegion {
                x: 10,
                y: 20,
                width: 50,
                height: 30,
            }),
            background: true,
        },
    )
    .expect("the region projects");

    assert_eq!(
        svg,
        concat!(
            "<svg xmlns=\"http://www.w3.org/2000/svg\" width=\"50\" height=\"30\" viewBox=\"10 20 50 30\">\n",
            "  <rect x=\"10\" y=\"20\" width=\"50\" height=\"30\" fill=\"#ffffff\"/>\n",
            "  <line x1=\"12\" y1=\"22\" x2=\"14\" y2=\"24\" stroke=\"#000000\" stroke-width=\"1\" opacity=\"1\"/>\n",
            "</svg>"
        )
    );
}

#[test]
fn a_transparent_background_emits_no_rect_and_negative_zero_prints_as_zero() {
    // `transparent` drops the background rect entirely (§7.2).
    let scene = CanvasScene::new(64, 64, "transparent".to_owned());
    let svg = scene_to_svg(&scene, &SceneToSvgOptions::whole()).expect("transparent projects");

    assert_eq!(
        svg,
        concat!(
            "<svg xmlns=\"http://www.w3.org/2000/svg\" width=\"64\" height=\"64\" viewBox=\"0 0 64 64\">\n",
            "</svg>"
        )
    );

    // `-0` folds to `0` in every emitted attribute (the JS spelling).
    let scene = one_op_scene(CanvasOp::Line {
        x1: -0.0,
        y1: -0.0,
        x2: -0.0,
        y2: -0.0,
        stroke: None,
        stroke_width: None,
        opacity: None,
    });
    let svg = scene_to_svg(&scene, &SceneToSvgOptions::whole()).expect("-0 projects");

    assert!(
        svg.contains("<line x1=\"0\" y1=\"0\" x2=\"0\" y2=\"0\""),
        "{svg}"
    );
}

#[test]
fn the_projection_refuses_a_wrong_version_bad_dimension_or_background() {
    // THE THREE DOCUMENT REFUSALS, verbatim (the TS `fail` sites).
    let mut scene = CanvasScene::new(256, 64, "#ffffff".to_owned());

    scene.version = 2;

    assert_eq!(
        scene_to_svg(&scene, &SceneToSvgOptions::whole()).expect_err("version 2 refuses"),
        "canvas scene version 2 is not supported; this projection emits version 1."
    );

    scene.version = 1;
    scene.width = 0;

    assert_eq!(
        scene_to_svg(&scene, &SceneToSvgOptions::whole()).expect_err("width 0 refuses"),
        "canvas scene is 0 x 64; a canvas has positive dimensions."
    );

    scene.width = 256;
    scene.background = "#FFF".to_owned();

    assert_eq!(
        scene_to_svg(&scene, &SceneToSvgOptions::whole())
            .expect_err("uppercase background refuses"),
        "canvas scene background is \"#FFF\"; store \"#rrggbb\" (lowercase) or \"transparent\"."
    );

    scene.background = "red".to_owned();

    assert_eq!(
        scene_to_svg(&scene, &SceneToSvgOptions::whole()).expect_err("named background refuses"),
        "canvas scene background is \"red\"; store \"#rrggbb\" (lowercase) or \"transparent\"."
    );
}

#[test]
fn the_projection_escapes_the_text_and_refuses_a_bad_path_verbatim() {
    // The text content is ESCAPED (the five characters, `&` first) — it is the only op
    // whose value becomes element CONTENT.
    let scene = one_op_scene(CanvasOp::Text {
        x: 0.0,
        y: 0.0,
        text: "<a & \"b\">".to_owned(),
        font_size: None,
        font_family: None,
        anchor: None,
        weight: None,
        fill: None,
        opacity: None,
    });
    let svg = scene_to_svg(&scene, &SceneToSvgOptions::whole()).expect("escaped text projects");

    assert!(
        svg.contains("&lt;a &amp; &quot;b&quot;&gt;</text>"),
        "{svg}"
    );

    // The path grammar is RE-RUN at the projection (the registry already refused the
    // batch): the sentence names the op index.
    let scene = one_op_scene(CanvasOp::Path {
        d: "M0 0 url(#x)".to_owned(),
        fill: None,
        stroke: None,
        stroke_width: None,
        opacity: None,
    });

    assert_eq!(
        scene_to_svg(&scene, &SceneToSvgOptions::whole()).expect_err("the bad path refuses"),
        format!(
            "ops[0].d is \"M0 0 url(#x)\", which is outside the SVG path grammar; {PATH_DATA_RULE}."
        )
    );
}

// ---------------------------------------------------------------------------
// The geometry: the same box the projection and `bounds`/`clipped` report
// ---------------------------------------------------------------------------

#[test]
fn the_geometry_normalizes_rects_ellipses_and_stroke_never_folds_in() {
    // A negative width/height still has a box (SVG clamps; the registry reports the same
    // rectangle the projection would show).
    let rect = op_geometry(&CanvasOp::Rect {
        x: 10.0,
        y: 10.0,
        width: -20.0,
        height: -30.0,
        rx: None,
        ry: None,
        fill: None,
        stroke: None,
        stroke_width: None,
        opacity: None,
    })
    .expect("a negative rect has a box");

    assert_eq!(
        rect,
        CanvasRect {
            x: -10.0,
            y: -20.0,
            width: 20.0,
            height: 30.0,
        }
    );

    // An ellipse's box uses the ABSOLUTE radii.
    let ellipse = op_geometry(&CanvasOp::Ellipse {
        cx: 10.0,
        cy: 10.0,
        rx: -5.0,
        ry: 6.0,
        fill: None,
        stroke: None,
        stroke_width: None,
        opacity: None,
    })
    .expect("an ellipse has a box");

    assert_eq!(
        ellipse,
        CanvasRect {
            x: 5.0,
            y: 4.0,
            width: 10.0,
            height: 12.0,
        }
    );

    // The STROKE WIDTH is deliberately not folded into any box (§5.2's stated
    // approximation): a 10-wide stroke and a 1-wide stroke share the box.
    let thin = op_geometry(&CanvasOp::Line {
        x1: 0.0,
        y1: 0.0,
        x2: 10.0,
        y2: 20.0,
        stroke: None,
        stroke_width: None,
        opacity: None,
    })
    .expect("a line has a box");
    let thick = op_geometry(&CanvasOp::Line {
        x1: 0.0,
        y1: 0.0,
        x2: 10.0,
        y2: 20.0,
        stroke: Some("red".to_owned()),
        stroke_width: Some(10.0),
        opacity: None,
    })
    .expect("a thick line has the same box");

    assert_eq!(thin, thick);
    assert_eq!(
        thin,
        CanvasRect {
            x: 0.0,
            y: 0.0,
            width: 10.0,
            height: 20.0,
        }
    );
}

#[test]
fn the_path_geometry_pairs_tokens_and_falls_back_on_odd_counts() {
    // Paired commands: "M10 20 H30 V40" reads as the two points (10,20) and (30,40).
    let paired = op_geometry(&CanvasOp::Path {
        d: "M10 20 H30 V40".to_owned(),
        fill: None,
        stroke: None,
        stroke_width: None,
        opacity: None,
    })
    .expect("a paired path has a box");

    assert_eq!(
        paired,
        CanvasRect {
            x: 10.0,
            y: 20.0,
            width: 20.0,
            height: 20.0,
        }
    );

    // An ODD count (the last token belongs to H/V): the single figure falls back to a
    // point at (5,5) rather than an infinite range.
    let single = op_geometry(&CanvasOp::Path {
        d: "M5".to_owned(),
        fill: None,
        stroke: None,
        stroke_width: None,
        opacity: None,
    })
    .expect("a single-figure path has a point");

    assert_eq!(
        single,
        CanvasRect {
            x: 5.0,
            y: 5.0,
            width: 0.0,
            height: 0.0,
        }
    );

    // `Z` alone has no numbers at all: the degenerate box at the origin.
    let closed = op_geometry(&CanvasOp::Path {
        d: "Z".to_owned(),
        fill: None,
        stroke: None,
        stroke_width: None,
        opacity: None,
    })
    .expect("a closed path has the origin box");

    assert_eq!(
        closed,
        CanvasRect {
            x: 0.0,
            y: 0.0,
            width: 0.0,
            height: 0.0,
        }
    );

    // A sign after a digit starts a new token ("M10-5" is two figures, paired here into
    // (10,-5)), and a sign after `e` does NOT ("1e-5" is ONE figure).
    let signed = op_geometry(&CanvasOp::Path {
        d: "M10-5".to_owned(),
        fill: None,
        stroke: None,
        stroke_width: None,
        opacity: None,
    })
    .expect("a signed path has a box");

    assert_eq!(
        signed,
        CanvasRect {
            x: 10.0,
            y: -5.0,
            width: 0.0,
            height: 0.0,
        }
    );

    let exponent = op_geometry(&CanvasOp::Path {
        d: "M1e-5 2".to_owned(),
        fill: None,
        stroke: None,
        stroke_width: None,
        opacity: None,
    })
    .expect("an exponent path has a box");

    // round3 collapses 0.00001 to 0 (the model-facing rounding the box carries).
    assert_eq!(
        exponent,
        CanvasRect {
            x: 0.0,
            y: 2.0,
            width: 0.0,
            height: 0.0,
        }
    );

    // A path over the charset refuses here too (the geometry's own door).
    assert_eq!(
        op_geometry(&CanvasOp::Path {
            d: "M0 0 url(#x)".to_owned(),
            fill: None,
            stroke: None,
            stroke_width: None,
            opacity: None,
        })
        .expect_err("the bad path refuses"),
        "path.d is \"M0 0 url(#x)\", which is outside the SVG path grammar."
    );
}

#[test]
fn the_text_geometry_estimates_the_advance_and_the_anchor_places_it() {
    // 0.6em per character (code points), height = the font size, `y` the TOP of the box.
    // The default 16pt over "abc" is 16 * 0.6 * 3 = 28.8 EXACTLY through round3 (the
    // float-noise figure the model would otherwise read as 28.800000000000001).
    let start = op_geometry(&CanvasOp::Text {
        x: 10.0,
        y: 20.0,
        text: "abc".to_owned(),
        font_size: None,
        font_family: None,
        anchor: None,
        weight: None,
        fill: None,
        opacity: None,
    })
    .expect("start-anchored text has a box");

    assert_eq!(
        start,
        CanvasRect {
            x: 10.0,
            y: 20.0,
            width: 28.8,
            height: 16.0,
        }
    );

    // `middle` centres on x, `end` puts the right edge on x.
    let middle = op_geometry(&CanvasOp::Text {
        x: 10.0,
        y: 20.0,
        text: "abc".to_owned(),
        font_size: None,
        font_family: None,
        anchor: Some("middle".to_owned()),
        weight: None,
        fill: None,
        opacity: None,
    })
    .expect("middle-anchored text has a box");

    assert_eq!(middle.x, -4.4);

    let end = op_geometry(&CanvasOp::Text {
        x: 10.0,
        y: 20.0,
        text: "abc".to_owned(),
        font_size: None,
        font_family: None,
        anchor: Some("end".to_owned()),
        weight: None,
        fill: None,
        opacity: None,
    })
    .expect("end-anchored text has a box");

    assert_eq!(end.x, -18.8);

    // An explicit font size changes both width and height.
    let large = op_geometry(&CanvasOp::Text {
        x: 0.0,
        y: 0.0,
        text: "ab".to_owned(),
        font_size: Some(24.0),
        font_family: None,
        anchor: None,
        weight: None,
        fill: None,
        opacity: None,
    })
    .expect("a 24pt text has a box");

    assert_eq!(
        large,
        CanvasRect {
            x: 0.0,
            y: 0.0,
            width: 28.8,
            height: 24.0,
        }
    );
}

// ---------------------------------------------------------------------------
// The registry: minting, cap, dimensions, background
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_ids_are_uuid_v4_and_are_never_reused() {
    let options = canvas_options();
    let registry = Arc::new(CanvasRegistry::new(
        bounds(),
        None,
        options.browser_options(),
    ));

    let first = default_start(&registry);
    let second = default_start(&registry);
    for id in [&first.id, &second.id] {
        let suffix = id.strip_prefix("canvas-").expect("the canvas prefix");
        let parsed = uuid::Uuid::parse_str(suffix).expect("the id suffix is a UUID");
        assert_eq!(parsed.get_version_num(), 4);
        assert_eq!(parsed.to_string(), suffix);
    }
    assert_ne!(first.id, second.id);

    // A killed id stays gone: the next start is a NEW UUID, so a stale id in the
    // agent's transcript can never point at a different scene.
    assert_eq!(
        registry
            .kill(&json!(first.id.clone()))
            .await
            .expect("kill the first canvas"),
        first.id
    );

    let third = default_start(&registry);
    assert_ne!(third.id, first.id);
    assert_ne!(third.id, second.id);

    let listed: Vec<String> = registry
        .list()
        .into_iter()
        .map(|summary| summary.id)
        .collect();

    assert_eq!(listed, vec![second.id, third.id]);
}

#[test]
fn the_cap_is_synchronous_and_the_floor_is_one() {
    // THE SYNCHRONOUS CAP (§8.1): two starts in one tick cannot both pass it — no queue
    // stands between the check and the insert.
    let registry = registry_with_seams(
        None,
        CanvasBounds {
            max_instances: 2,
            ..bounds()
        },
    );

    default_start(&registry);
    default_start(&registry);

    assert_eq!(
        registry
            .start(CanvasStartInput::default())
            .expect_err("the third start refuses"),
        "canvas keeps at most 2 live instances; kill one with action \"kill\" or action \"killAll\" before starting another."
    );

    // The TS factory's floor: `maxInstances: 0` reads as "one at a time", never
    // "unbounded", and a ceiling below the 64 floor would make every legal dimension
    // illegal, so the floor wins.
    let floored = CanvasBounds::from_options(&CanvasOptions {
        max_instances: 0,
        max_width: 32,
        max_height: 8,
        ..canvas_options()
    });

    assert_eq!(floored.max_instances, 1);
    assert_eq!(floored.max_width, 64);
    assert_eq!(floored.max_height, 64);
}

#[test]
fn the_start_arguments_resolve_to_the_documented_defaults_and_levers() {
    let registry = registry_with(None);

    // The defaults: 1024 x 768 white, revision 0, no ops.
    assert_eq!(
        default_start(&registry),
        CanvasStartResult {
            id: "canvas-1".to_owned(),
            width: 1024,
            height: 768,
            background: "#ffffff".to_owned(),
            revision: 0,
            ops: 0,
        }
    );

    // Above the ceiling: BOTH levers are quoted (shrink, or ask the host to raise the
    // deployment limit).
    assert_eq!(
        registry
            .start(CanvasStartInput {
                width: Some(json!(5000)),
                ..CanvasStartInput::default()
            })
            .expect_err("5000 refuses"),
        "canvas \"width\" is 5000, outside the range 64-4096; make it smaller, or ask the host to raise \"maxWidth\"."
    );

    // Below the floor: "make it smaller" would be advice it cannot follow, and there is
    // no configured floor to raise.
    assert_eq!(
        registry
            .start(CanvasStartInput {
                height: Some(json!(32)),
                ..CanvasStartInput::default()
            })
            .expect_err("32 refuses"),
        "canvas \"height\" is 32, below the 64 floor; make it bigger."
    );

    // Not an integer: the shape sentence (a string, a bool, a null, or a fraction).
    assert_eq!(
        registry
            .start(CanvasStartInput {
                width: Some(json!("big")),
                ..CanvasStartInput::default()
            })
            .expect_err("a string width refuses"),
        "canvas \"width\" must be an integer between 64 and 4096; got \"big\"."
    );

    assert_eq!(
        registry
            .start(CanvasStartInput {
                width: Some(json!(600.5)),
                ..CanvasStartInput::default()
            })
            .expect_err("a fractional width refuses"),
        "canvas \"width\" must be an integer between 64 and 4096; got 600.5."
    );

    // The background legs: `transparent` verbatim, `#rgb` EXPANDS (the one field whose
    // canonical spelling the contract fixes), anything else is the sentence.
    let transparent = registry
        .start(CanvasStartInput {
            background: Some(json!("transparent")),
            ..CanvasStartInput::default()
        })
        .expect("transparent starts");

    assert_eq!(transparent.background, "transparent");

    let short = registry
        .start(CanvasStartInput {
            background: Some(json!("#abc")),
            ..CanvasStartInput::default()
        })
        .expect("#abc starts");

    assert_eq!(short.background, "#aabbcc");

    assert_eq!(
        registry
            .start(CanvasStartInput {
                background: Some(json!("url(#g)")),
                ..CanvasStartInput::default()
            })
            .expect_err("the injection refuses"),
        "canvas \"background\" must be \"#rgb\", \"#rrggbb\" or \"transparent\"; got \"url(#g)\"."
    );
}

// ---------------------------------------------------------------------------
// The registry: the batch rules (verbatim sentences)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_op_rules_refuse_by_field() {
    let registry = registry_with(None);
    default_start(&registry);
    let router = router(&registry);

    // A batch whose first op is not an op object.
    assert_eq!(
        draw(&router, json!([7]))
            .await
            .expect_err("a non-object refuses"),
        "userDraw refuses ops[0] is 7, which is not an op object; every op is an object with a \"type\" of line, rect, ellipse, polygon, path, text."
    );

    // A missing `type`.
    assert_eq!(
        draw(&router, batch(json!({"x": 0})))
            .await
            .expect_err("a missing type refuses"),
        "userDraw refuses ops[0].type is null, which is not a canvas op; use line, rect, ellipse, polygon, path, text."
    );

    // An unknown type names the vocabulary.
    assert_eq!(
        draw(&router, batch(json!({"type": "tri"})))
            .await
            .expect_err("an unknown type refuses"),
        "userDraw refuses ops[0].type is \"tri\", which is not a canvas op; use line, rect, ellipse, polygon, path, text."
    );

    // A missing required field: it names itself, and quotes the whole required list.
    assert_eq!(
        draw(&router, batch(json!({"type": "rect", "x": 0, "y": 0})))
            .await
            .expect_err("a missing width refuses"),
        "userDraw refuses ops[0].width: a \"rect\" op requires x, y, width, height."
    );

    // A `null` REQUIRED field passes the required check and fails the field's own
    // sentence (the TS read discipline: `undefined` is the only absent shape).
    assert_eq!(
        draw(
            &router,
            batch(json!({"type": "rect", "x": null, "y": 0, "width": 1, "height": 1}))
        )
        .await
        .expect_err("a null x refuses"),
        "userDraw refuses ops[0].x is null, which is not a finite number."
    );

    // An unknown field: the sentence quotes it in a STABLE (sorted) order — "apple"
    // before "zebra" however the model ordered its own keys.
    assert_eq!(
        draw(
            &router,
            batch(json!({
                "type": "rect", "x": 0, "y": 0, "width": 1, "height": 1, "zebra": 1, "apple": 2
            }))
        )
        .await
        .expect_err("the unknown field refuses"),
        "userDraw refuses ops[0].apple: a \"rect\" op has no \"apple\" field; a \"rect\" op takes type, x, y, width, height, rx, ry, fill, stroke, strokeWidth, opacity."
    );

    // The strokeWidth-on-none rule, the DEFAULT-stroke variant (the parenthetical).
    assert_eq!(
        draw(
            &router,
            batch(
                json!({"type": "rect", "x": 0, "y": 0, "width": 1, "height": 1, "strokeWidth": 2})
            )
        )
        .await
        .expect_err("the default-none strokeWidth refuses"),
        "userDraw refuses ops[0].strokeWidth on a \"rect\": its stroke resolves to \"none\" (the default for a \"rect\" op), so there is no stroke to widen; give \"stroke\" a color or drop \"strokeWidth\"."
    );

    // The EXPLICIT-none variant (no parenthetical).
    assert_eq!(
        draw(&router, batch(json!({"type": "rect", "x": 0, "y": 0, "width": 1, "height": 1, "stroke": "none", "strokeWidth": 2})))
            .await
            .expect_err("the explicit-none strokeWidth refuses"),
        "userDraw refuses ops[0].strokeWidth on a \"rect\": its stroke resolves to \"none\", so there is no stroke to widen; give \"stroke\" a color or drop \"strokeWidth\"."
    );

    // The coordinate bound, printed the way JS prints it.
    assert_eq!(
        draw(
            &router,
            batch(json!({"type": "line", "x1": 1000001, "y1": 0, "x2": 0, "y2": 0}))
        )
        .await
        .expect_err("the over-bound coordinate refuses"),
        "userDraw refuses ops[0].x1 is 1000001; a coordinate must be a finite number between -1000000 and 1000000."
    );

    // The stroke-width, opacity and font-size bounds.
    assert_eq!(
        draw(
            &router,
            batch(json!({"type": "line", "x1": 0, "y1": 0, "x2": 1, "y2": 1, "strokeWidth": 257}))
        )
        .await
        .expect_err("the over-bound stroke width refuses"),
        "userDraw refuses ops[0].strokeWidth is 257; a stroke width must be a finite number between 0 and 256."
    );

    assert_eq!(
        draw(
            &router,
            batch(json!({"type": "line", "x1": 0, "y1": 0, "x2": 1, "y2": 1, "opacity": 1.5}))
        )
        .await
        .expect_err("the over-bound opacity refuses"),
        "userDraw refuses ops[0].opacity is 1.5; an opacity must be a finite number between 0 and 1."
    );

    assert_eq!(
        draw(
            &router,
            batch(json!({"type": "text", "x": 0, "y": 0, "text": "a", "fontSize": 0.5}))
        )
        .await
        .expect_err("the under-bound font size refuses"),
        "userDraw refuses ops[0].fontSize is 0.5; a font size must be a finite number between 1 and 512."
    );

    // The color grammar (the same sentence the projection's paint refusals carry).
    assert_eq!(
        draw(
            &router,
            batch(json!({"type": "line", "x1": 0, "y1": 0, "x2": 1, "y2": 1, "stroke": "url(#g)"}))
        )
        .await
        .expect_err("the injection color refuses"),
        "userDraw refuses ops[0].stroke is \"url(#g)\", which is not a canvas color; use \"#rgb\", \"#rrggbb\", \"#rrggbbaa\", \"none\", \"transparent\", or one of black, white, red, green, blue, yellow, orange, purple, gray, grey."
    );

    // The path charset.
    assert_eq!(
        draw(&router, batch(json!({"type": "path", "d": "M0 0 url(#x)"})))
            .await
            .expect_err("the injection path refuses"),
        format!(
            "userDraw refuses ops[0].d is \"M0 0 url(#x)\", which is outside the SVG path grammar; {PATH_DATA_RULE}."
        )
    );

    // The three enums.
    assert_eq!(
        draw(
            &router,
            batch(json!({"type": "text", "x": 0, "y": 0, "text": "a", "fontFamily": "Comic Sans"}))
        )
        .await
        .expect_err("the unknown family refuses"),
        "userDraw refuses ops[0].fontFamily is \"Comic Sans\"; use one of sans-serif, serif, monospace."
    );

    assert_eq!(
        draw(
            &router,
            batch(json!({"type": "text", "x": 0, "y": 0, "text": "a", "anchor": "left"}))
        )
        .await
        .expect_err("the unknown anchor refuses"),
        "userDraw refuses ops[0].anchor is \"left\"; use one of start, middle, end."
    );

    assert_eq!(
        draw(
            &router,
            batch(json!({"type": "text", "x": 0, "y": 0, "text": "a", "weight": "light"}))
        )
        .await
        .expect_err("the unknown weight refuses"),
        "userDraw refuses ops[0].weight is \"light\"; use one of normal, bold."
    );

    // The text bounds.
    assert_eq!(
        draw(
            &router,
            batch(json!({"type": "text", "x": 0, "y": 0, "text": ""}))
        )
        .await
        .expect_err("the empty text refuses"),
        "userDraw refuses ops[0].text is \"\"; a \"text\" op needs at least one character."
    );

    assert_eq!(
        draw(
            &router,
            batch(json!({"type": "text", "x": 0, "y": 0, "text": "a".repeat(4097)}))
        )
        .await
        .expect_err("the over-cap text refuses"),
        "userDraw refuses ops[0].text is 4097 characters, over the 4096 cap."
    );

    // The polygon point rules.
    assert_eq!(
        draw(
            &router,
            batch(json!({"type": "polygon", "points": [{"x": 0, "y": 0}, {"x": 1, "y": 1}]}))
        )
        .await
        .expect_err("a two-point polygon refuses"),
        "userDraw refuses ops[0].points has 2 points; a polygon needs at least 3."
    );

    assert_eq!(
        draw(&router, batch(json!({"type": "polygon", "points": 7})))
            .await
            .expect_err("a non-array points refuses"),
        "userDraw refuses ops[0].points is 7, which is not an array of points."
    );

    assert_eq!(
        draw(
            &router,
            batch(json!({"type": "polygon", "points": [7, {"x": 0, "y": 0}, {"x": 1, "y": 1}]}))
        )
        .await
        .expect_err("a non-point refuses"),
        "userDraw refuses ops[0].points[0] is 7, which is not a point with \"x\" and \"y\"."
    );
}

#[tokio::test]
async fn the_batch_rules_quote_the_call_and_the_scene() {
    // `ops` not an array, then the empty batch.
    {
        let registry = registry_with(None);
        default_start(&registry);
        let router = router(&registry);

        assert_eq!(
            draw(&router, json!(7))
                .await
                .expect_err("a non-array refuses"),
            "userDraw \"ops\" is 7, which is not an array of ops."
        );

        assert_eq!(
            draw(&router, json!([]))
                .await
                .expect_err("the empty batch refuses"),
            "userDraw needs at least one op; \"ops\" is empty on canvas-1."
        );
    }

    // THE PER-CALL CAP: the remedy quotes the split count (div_ceil) and the knob.
    {
        let registry = registry_with_seams(
            None,
            CanvasBounds {
                max_ops_per_call: 2,
                ..bounds()
            },
        );
        default_start(&registry);
        let router = router(&registry);

        assert_eq!(
            draw(&router, json!([line_op(), line_op(), line_op()]))
                .await
                .expect_err("the third op of the call refuses"),
            "userDraw takes at most 2 ops per call; this batch has 3 for canvas-1. Split it into 2 calls, or ask the host to raise \"maxOpsPerCall\"."
        );
    }

    // THE SCENE-OPS CAP (the cheap measurement first): one op held, one more refused.
    {
        let registry = registry_with_seams(
            None,
            CanvasBounds {
                max_scene_ops: 1,
                ..bounds()
            },
        );
        default_start(&registry);
        let route = router(&registry);

        let first = draw(&route, batch(line_op()))
            .await
            .expect("the first op applies");

        assert_eq!(first["revision"], json!(1));

        assert_eq!(
            draw(&route, batch(line_op()))
                .await
                .expect_err("the second op refuses"),
            "userDraw would put 2 ops on canvas-1, over the 1 cap (it holds 1 and this batch adds 1); use canvas action \"clear\" on the id, or action \"start\" for a new canvas."
        );
    }

    // THE BYTE CAP, hand-computed: the default scene (1024 x 768, "#ffffff", revision 1)
    // plus the line op {"type":"line","x1":0,"y1":0,"x2":1,"y2":1} serializes to
    // 82 (prefix through "ops":[) + 43 (the op) + 2 ("]}") = 127 bytes.
    {
        let registry = registry_with_seams(
            None,
            CanvasBounds {
                max_scene_bytes: 126,
                ..bounds()
            },
        );
        default_start(&registry);
        let route = router(&registry);

        assert_eq!(
            draw(&route, batch(line_op()))
                .await
                .expect_err("the 127-byte scene refuses"),
            "userDraw would make canvas-1's scene 127 bytes, over the 126 cap; use canvas action \"clear\" on the id, or action \"start\" for a new canvas."
        );
    }

    // A non-op object inside an otherwise legal batch refuses the WHOLE batch.
    {
        let registry = registry_with(None);
        default_start(&registry);
        let route = router(&registry);

        assert_eq!(
            draw(&route, json!([line_op(), 7]))
                .await
                .expect_err("the bad op refuses the batch"),
            "userDraw refuses ops[1] is 7, which is not an op object; every op is an object with a \"type\" of line, rect, ellipse, polygon, path, text."
        );
    }
}

#[tokio::test]
async fn the_expects_guard_reads_the_committed_revision() {
    let registry = registry_with(None);
    default_start(&registry);
    let router = router(&registry);

    draw(&router, batch(line_op()))
        .await
        .expect("the first batch applies");

    // The mismatch quotes BOTH revisions and the fix.
    assert_eq!(
        user_draw(
            &router,
            &json!({"surfaceId": "canvas-1", "ops": [line_op()], "expects": 0}),
            &token(),
        )
        .await
        .expect_err("the stale guard refuses"),
        "userDraw refuses canvas-1: it is at revision 1, not the 0 \"expects\" named; retry without \"expects\", or with \"expects\": 1."
    );

    // A malformed guard is its own refusal (it must not quietly behave like "no guard").
    assert_eq!(
        user_draw(
            &router,
            &json!({"surfaceId": "canvas-1", "ops": [line_op()], "expects": "3"}),
            &token(),
        )
        .await
        .expect_err("the string guard refuses"),
        "userDraw \"expects\" must be an integer at or above 0; got \"3\" for canvas-1."
    );

    assert_eq!(
        user_draw(
            &router,
            &json!({"surfaceId": "canvas-1", "ops": [line_op()], "expects": -1}),
            &token(),
        )
        .await
        .expect_err("the negative guard refuses"),
        "userDraw \"expects\" must be an integer at or above 0; got -1 for canvas-1."
    );

    // The matching guard applies.
    let applied = user_draw(
        &router,
        &json!({"surfaceId": "canvas-1", "ops": [line_op()], "expects": 1}),
        &token(),
    )
    .await
    .expect("the matching guard applies");

    assert_eq!(applied["revision"], json!(2));
}

#[tokio::test]
async fn the_receipt_is_the_batch_union_clipped_and_text_only() {
    let registry = registry_with(None);
    default_start(&registry);
    let router = router(&registry);

    // A rect hanging off the left edge: the overhang is read BEFORE clipping (the flag
    // asks whether ANY of this drawing left the canvas), and the reported bounds clamp
    // BOTH corners.
    let left = draw(
        &router,
        batch(json!({"type": "rect", "x": -10, "y": 10, "width": 20, "height": 20})),
    )
    .await
    .expect("the rect applies");

    // THE FULL RECEIPT SHAPE: integers for the whole figures, and NO media brand
    // (§2/D3 — userDraw is text only).
    assert_eq!(
        left,
        json!({
            "surfaceId": "canvas-1",
            "applied": 1,
            "revision": 1,
            "sceneOps": 1,
            "bounds": {"x": 0, "y": 10, "width": 10, "height": 20},
            "clipped": true,
        })
    );

    // The right/bottom overhang clamps to the canvas edges (a second batch first, so the
    // per-batch bounds are this rect's alone).
    draw(&router, batch(line_op()))
        .await
        .expect("the second batch applies");

    let over = draw(
        &router,
        batch(json!({"type": "rect", "x": 1000, "y": 700, "width": 100, "height": 100})),
    )
    .await
    .expect("the overhanging rect applies");

    assert_eq!(
        over["bounds"],
        json!({"x": 1000, "y": 700, "width": 24, "height": 68})
    );
    assert_eq!(over["clipped"], json!(true));

    // The float-noise figure rounds the way JS `Math.round` would: 16 * 0.6 * 3 is
    // 28.8, never 28.800000000000001.
    let text = draw(
        &router,
        batch(json!({"type": "text", "x": 0, "y": 0, "text": "abc"})),
    )
    .await
    .expect("the text applies");

    assert_eq!(
        text["bounds"],
        json!({"x": 0, "y": 0, "width": 28.8, "height": 16})
    );

    // An ALL-DEGENERATE batch reports `null` bounds (a point has no box to union): the
    // zero-extent line is the degenerate op (the `line_op` helper carries extent 1).
    let degenerate = draw(
        &router,
        batch(json!({"type": "line", "x1": 0, "y1": 0, "x2": 0, "y2": 0})),
    )
    .await
    .expect("the degenerate line applies");

    assert_eq!(degenerate["bounds"], json!(null));
    assert_eq!(degenerate["clipped"], json!(false));
}

#[tokio::test]
async fn a_rejected_batch_does_not_poison_the_queue() {
    let registry = registry_with(None);
    default_start(&registry);
    let router = router(&registry);

    // The bad batch refuses and applies nothing.
    assert!(draw(&router, batch(json!({"type": "tri"}))).await.is_err());

    // The next batch lands at revision 1 — the rejection moved nothing.
    let first = draw(&router, batch(line_op()))
        .await
        .expect("the good batch after the refusal");

    assert_eq!(first["revision"], json!(1));

    // And again: bad, good, good — revision 2 with two ops.
    assert!(draw(&router, batch(json!({"type": "tri"}))).await.is_err());

    let second = draw(&router, batch(line_op()))
        .await
        .expect("the second good batch");

    assert_eq!(second["revision"], json!(2));
    assert_eq!(second["sceneOps"], json!(2));
}

// ---------------------------------------------------------------------------
// The registry: the queue, kill, killAll, dispose
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_render_serializes_against_a_queued_draw() {
    let (renderer, gate) = ScriptedRenderer::parking();
    let registry = registry_with(Some(renderer.clone()));
    let start = default_start(&registry);

    assert_eq!(start.id, "canvas-1");

    let first = registry
        .draw(CanvasDrawInput {
            id: start.id.clone(),
            ops: batch(line_op()),
            expects: None,
            signal: None,
        })
        .await
        .expect("the first batch applies");

    assert_eq!(first.revision, 1);

    // The render parks on the gate; the second draw is queued BEHIND it and cannot run
    // until the render settles (D7: a render can never see a half-applied batch, and a
    // draw after a render lands after it).
    let render = registry.render(CanvasRenderInput {
        id: start.id.clone(),
        region: None,
        target_bytes: 1_000_000,
        timeout_ms: DEFAULT_CANVAS_RENDER_TIMEOUT_MS,
        signal: None,
    });
    let second = registry.draw(CanvasDrawInput {
        id: start.id.clone(),
        ops: batch(line_op()),
        expects: None,
        signal: None,
    });

    tokio::pin!(render);
    tokio::pin!(second);

    let (rendered, drawn) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::select! {
            settled = &mut render => unreachable!("the parked capture must not settle before the gate opens: {settled:?}"),
            _ = renderer.wait_started() => {}
        }

        gate.add_permits(1);

        tokio::join!(&mut render, &mut second)
    })
    .await
    .expect("the render and the queued draw both settle after the release");

    assert_eq!(
        rendered.expect("the render answers").revision,
        1,
        "the image depicts the committed revision"
    );
    assert_eq!(
        drawn.expect("the queued draw answers").revision,
        2,
        "the queued draw landed AFTER the render"
    );
    assert_eq!(renderer.closes(), 1);
}

#[tokio::test]
async fn kill_drains_the_queue_and_one_canvas_does_not_hold_another() {
    let (renderer, gate) = ScriptedRenderer::parking();
    let registry = registry_with(Some(renderer.clone()));
    default_start(&registry);
    default_start(&registry);

    // canvas-1's render parks; canvas-2's kill must NOT wait behind it, and canvas-1's
    // kill DRAINS its queue (it settles only after the render does).
    let render = registry.render(CanvasRenderInput {
        id: "canvas-1".to_owned(),
        region: None,
        target_bytes: 1_000_000,
        timeout_ms: DEFAULT_CANVAS_RENDER_TIMEOUT_MS,
        signal: None,
    });
    let kill_second = registry.kill(&json!("canvas-2"));
    let kill_first = registry.kill(&json!("canvas-1"));

    tokio::pin!(render);
    tokio::pin!(kill_second);
    tokio::pin!(kill_first);

    let settled = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::select! {
            settled = &mut render => unreachable!("the parked capture must not settle before the gate opens: {settled:?}"),
            _ = renderer.wait_started() => {}
        }

        // canvas-2's kill is independent of canvas-1's parked render.
        kill_second.await
    })
    .await
    .expect("canvas-2's kill settles while canvas-1's render is parked");

    assert_eq!(settled.expect("kill canvas-2"), "canvas-2");

    // canvas-1's kill cannot settle until the render releases.
    let both = tokio::time::timeout(Duration::from_secs(5), async {
        gate.add_permits(1);

        tokio::join!(render, kill_first)
    })
    .await
    .expect("the render and canvas-1's kill both settle");

    assert_eq!(both.1.expect("kill canvas-1"), "canvas-1");

    // The killed id is gone: the next call gets the unknown-id sentence.
    assert_eq!(
        registry
            .draw(CanvasDrawInput {
                id: "canvas-1".to_owned(),
                ops: batch(line_op()),
                expects: None,
                signal: None,
            })
            .await
            .expect_err("the killed canvas refuses"),
        "canvas has no live instance \"canvas-1\"; action \"start\" opens one, action \"list\" reports the live ids."
    );
}

#[tokio::test]
async fn kill_all_answers_every_id_in_map_order_and_clears_the_map() {
    let registry = registry_with(None);
    default_start(&registry);
    default_start(&registry);
    default_start(&registry);

    assert_eq!(
        registry.kill_all().await,
        vec!["canvas-1", "canvas-2", "canvas-3"]
    );
    assert_eq!(registry.size(), 0);
    assert!(registry.list().is_empty());
}

#[tokio::test]
async fn dispose_is_idempotent_and_the_disposed_harness_does_not_respawn() {
    let registry = registry_with(None);
    default_start(&registry);

    registry.dispose();
    registry.dispose();

    assert_eq!(registry.size(), 0);
    assert_eq!(
        registry
            .start(CanvasStartInput::default())
            .expect_err("a disposed harness does not start"),
        CANVAS_DISPOSED_MESSAGE
    );

    // The id-taking ops answer the DISPOSED verdict FIRST — before the shape verdict —
    // (an id that existed before `dispose` is gone, and saying so beats promising a
    // `start` that would also refuse), quoting a non-string id's JSON spelling.
    assert_eq!(
        registry
            .kill(&json!("canvas-1"))
            .await
            .expect_err("the disposed kill refuses"),
        "canvas has no live instance \"canvas-1\": this harness is disposed, and a disposed harness does not re-spawn canvases."
    );

    assert_eq!(
        registry
            .kill(&json!(7))
            .await
            .expect_err("the numeric id on a disposed registry refuses"),
        "canvas has no live instance \"7\": this harness is disposed, and a disposed harness does not re-spawn canvases."
    );
}

#[test]
fn the_host_map_mints_per_session_and_disposes_on_delete_only() {
    let options = canvas_options();
    let hosts = CanvasHostMap::with_seams_legacy(
        None,
        CanvasBounds::from_options(&options),
        options.browser_options(),
    );

    // THE SAME session gets the SAME registry, lazily minted.
    let first = hosts.for_session("session-1");
    let again = hosts.for_session("session-1");

    assert!(Arc::ptr_eq(&first, &again));

    // Two sessions count from `canvas-1` INDEPENDENTLY (the per-harness rule).
    first.start(CanvasStartInput::default()).expect("starts");
    hosts
        .for_session("session-2")
        .start(CanvasStartInput::default())
        .expect("starts");

    assert_eq!(first.size(), 1);
    assert_eq!(hosts.for_session("session-2").size(), 1);

    // THE DELETE HOOK: the entry leaves the map and its scenes drop; the session's NEXT
    // use mints a fresh EMPTY registry (a restored session re-mints `canvas-1`).
    hosts.dispose_session("session-1");

    assert_eq!(first.size(), 0);

    let fresh = hosts.for_session("session-1");

    assert!(!Arc::ptr_eq(&first, &fresh));
    assert_eq!(fresh.size(), 0);
    assert_eq!(
        fresh
            .start(CanvasStartInput::default())
            .expect("re-mints")
            .id,
        "canvas-1"
    );

    // The no-session bucket: the deployment-global posture a session-less call reaches.
    assert_eq!(hosts.registry_for(None).size(), 0);
}

#[tokio::test]
async fn the_renderer_is_reached_only_by_render() {
    // TS §7.5: `canvas` and `userDraw` move a vector scene and never construct an engine
    // posture. The observable form: the seam's open count stays 0 across start/list/draw
    // and becomes 1 exactly at the first render.
    let renderer = ScriptedRenderer::new(Script::Image);
    let registry = registry_with(Some(renderer.clone()));

    default_start(&registry);

    registry
        .draw(CanvasDrawInput {
            id: "canvas-1".to_owned(),
            ops: batch(line_op()),
            expects: None,
            signal: None,
        })
        .await
        .expect("the batch applies");

    assert_eq!(registry.list().len(), 1);
    assert_eq!(renderer.opens(), 0, "start/list/draw never reach the seam");

    registry
        .render(CanvasRenderInput {
            id: "canvas-1".to_owned(),
            region: None,
            target_bytes: 1_000_000,
            timeout_ms: DEFAULT_CANVAS_RENDER_TIMEOUT_MS,
            signal: None,
        })
        .await
        .expect("the render answers");

    assert_eq!(
        renderer.opens(),
        1,
        "the FIRST render is where the seam is reached"
    );
}

// ---------------------------------------------------------------------------
// The doors: `canvas`
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_canvas_door_defaults_to_start_and_refuses_the_wrong_arguments() {
    let registry = registry_with(None);

    // A missing `action` is "start" (the schema requires it, the runtime door does not).
    assert_eq!(
        canvas_door(&registry, &json!({}))
            .await
            .expect("the default action starts"),
        json!({"id": "canvas-1", "width": 1024, "height": 768, "background": "#ffffff", "revision": 0, "ops": 0})
    );

    // `start` ISSUES its id, so it refuses one.
    assert_eq!(
        canvas_door(&registry, &json!({"action": "start", "id": "canvas-1"}))
            .await
            .expect_err("start with an id refuses"),
        "canvas action \"start\" issues its own id; \"id\" names an existing canvas to \"kill\" or \"clear\"."
    );

    // `list`/`killAll` refuse EVERY extra argument, in the argument table's order.
    assert_eq!(
        canvas_door(
            &registry,
            &json!({"action": "list", "id": "canvas-1", "width": 10})
        )
        .await
        .expect_err("list with extras refuses"),
        "canvas action \"list\" reports every live canvas and takes no other argument; drop \"id\", \"width\"."
    );

    assert_eq!(
        canvas_door(&registry, &json!({"action": "killAll", "id": "canvas-1"}))
            .await
            .expect_err("killAll with an id refuses"),
        "canvas action \"killAll\" closes every live canvas and takes no other argument; drop \"id\"."
    );

    assert_eq!(
        canvas_door(&registry, &json!({"action": "clear", "width": 10}))
            .await
            .expect_err("clear with a width refuses"),
        "canvas action \"clear\" empties one canvas by \"id\" and takes no other argument; drop \"width\"."
    );

    // An unknown action names the vocabulary.
    assert_eq!(
        canvas_door(&registry, &json!({"action": "zoom"}))
            .await
            .expect_err("the unknown action refuses"),
        "canvas \"action\" must be one of start, list, kill, killAll, clear; got \"zoom\"; action \"start\" opens one, action \"list\" reports the live ids."
    );
}

#[tokio::test]
async fn the_canvas_door_reports_list_kill_and_clear() {
    let registry = registry_with(None);
    default_start(&registry);
    default_start(&registry);

    // One op on canvas-1: list reports the state each field carries.
    registry
        .draw(CanvasDrawInput {
            id: "canvas-1".to_owned(),
            ops: batch(line_op()),
            expects: None,
            signal: None,
        })
        .await
        .expect("the op applies");

    let listed = canvas_door(&registry, &json!({"action": "list"}))
        .await
        .expect("list answers");

    let canvases = listed["canvases"].as_array().expect("an array");

    assert_eq!(canvases.len(), 2);

    // The six stable fields are exact per row; `startedAt` is the epoch-millis wall-clock
    // stamp the registry owns (the test states the RELATIONSHIP, per the store tests' own
    // rule for figures a test cannot recompute).
    for (index, (id, revision, ops)) in [("canvas-1", 1u64, 1usize), ("canvas-2", 0u64, 0usize)]
        .iter()
        .enumerate()
    {
        let row = &canvases[index];

        assert_eq!(row["id"], json!(id));
        assert_eq!(row["width"], json!(1024));
        assert_eq!(row["height"], json!(768));
        assert_eq!(row["background"], json!("#ffffff"));
        assert_eq!(row["revision"], json!(revision));
        assert_eq!(row["ops"], json!(ops));
        assert!(
            row["startedAt"].is_number(),
            "startedAt is the epoch-millis stamp"
        );
    }

    // `clear` empties and bumps the revision; `kill` answers the id.
    assert_eq!(
        canvas_door(&registry, &json!({"action": "clear", "id": "canvas-1"}))
            .await
            .expect("clear answers"),
        json!({"id": "canvas-1", "cleared": true, "revision": 2})
    );

    assert_eq!(
        canvas_door(&registry, &json!({"action": "kill", "id": "canvas-2"}))
            .await
            .expect("kill answers"),
        json!({"id": "canvas-2", "killed": true})
    );

    // An unknown id is a FAILURE, not a no-op; `killAll` answers the killed ids.
    assert_eq!(
        canvas_door(&registry, &json!({"action": "kill", "id": "canvas-9"}))
            .await
            .expect_err("the unknown id refuses"),
        "canvas has no live instance \"canvas-9\"; action \"start\" opens one, action \"list\" reports the live ids."
    );

    // A non-string id on a LIVE registry: the shape verdict (the disposed verdict is
    // pinned in the dispose test — disposed comes FIRST there).
    assert_eq!(
        canvas_door(&registry, &json!({"action": "kill", "id": 7}))
            .await
            .expect_err("the numeric id refuses"),
        "canvas \"id\" must look like \"canvas-<uuid>\"; got 7; action \"start\" opens one, action \"list\" reports the live ids."
    );

    assert_eq!(
        canvas_door(&registry, &json!({"action": "killAll"}))
            .await
            .expect("killAll answers"),
        json!({"killed": ["canvas-1"]})
    );
}

// ---------------------------------------------------------------------------
// The doors: `userDraw`
// ---------------------------------------------------------------------------

#[tokio::test]
async fn user_draw_checks_the_kind_first_and_answers_the_registry_sentences() {
    let registry = registry_with(None);
    default_start(&registry);
    let router = router(&registry);

    // THE KIND-FIRST ORDER (§5.2): a browser entry has `draw: false`, so the kind check
    // runs first — every browser id earns the friendly sentence, and the generic
    // capability line is the guard for a future kind.
    assert_eq!(
        user_draw(
            &router,
            &json!({"surfaceId": "browser-1", "ops": [line_op()]}),
            &token(),
        )
        .await
        .expect_err("the browser id refuses"),
        "userDraw draws on canvas surfaces; \"browser-1\" is a browser surface — drive it with userClick/userType, or capture it with screenshot."
    );

    // The reserved kind: the router's sentence, before any registry is consulted.
    assert_eq!(
        user_draw(
            &router,
            &json!({"surfaceId": "game-1", "ops": [line_op()]}),
            &token(),
        )
        .await
        .expect_err("the game id refuses"),
        "game-1 is a game surface; game surfaces are reserved and not implemented, so no tool on this harness can act on them."
    );

    // The unconfigured canvas: the router's own sentence.
    let bare = SurfaceRouter::new();

    assert_eq!(
        user_draw(
            &bare,
            &json!({"surfaceId": "canvas-1", "ops": [line_op()]}),
            &token(),
        )
        .await
        .expect_err("the unconfigured canvas refuses"),
        "canvas surfaces are not configured on this harness; configure \"canvas\" to use canvas-1."
    );

    // The shape verdict, quoting the JSON spelling.
    assert_eq!(
        user_draw(
            &router,
            &json!({"surfaceId": 42, "ops": [line_op()]}),
            &token()
        )
        .await
        .expect_err("the numeric id refuses"),
        "a surface id must look like \"browser-<uuid>\", \"canvas-<uuid>\" or \"game-1\"; got 42."
    );

    // The canvas leg: the receipt (text only — the full shape is pinned in the receipt
    // test above).
    let applied = draw(&router, batch(line_op()))
        .await
        .expect("the canvas leg applies");

    assert_eq!(applied["surfaceId"], json!("canvas-1"));
    assert_eq!(applied["applied"], json!(1));
    assert_eq!(applied["revision"], json!(1));
    assert_eq!(applied["sceneOps"], json!(1));
    assert_eq!(applied["clipped"], json!(false));
    assert!(
        applied.get("__toolMedia").is_none(),
        "userDraw carries NO media brand (§2/D3)"
    );
}

#[tokio::test]
async fn the_cancelled_calls_answer_the_cancelled_sentences() {
    let registry = registry_with(None);
    default_start(&registry);
    let router = router(&registry);

    // The registry checks the token at task start: a cancelled call applies nothing.
    let cancelled = CancellationToken::new();

    cancelled.cancel();

    assert_eq!(
        user_draw(
            &router,
            &json!({"surfaceId": "canvas-1", "ops": [line_op()]}),
            &cancelled,
        )
        .await
        .expect_err("the cancelled draw refuses"),
        "userDraw in canvas-1 was cancelled."
    );

    // The look door races the whole render against the token (biased: the token first).
    assert_eq!(
        user_view(
            &router,
            &json!({"surfaceId": "canvas-1"}),
            &canvas_options(),
            &cancelled,
        )
        .await
        .expect_err("the cancelled view refuses"),
        "userView of canvas-1 was cancelled."
    );
}

// ---------------------------------------------------------------------------
// The doors: `userView`
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_region_rules_quote_the_canvas_dimensions() {
    let registry = registry_with(Some(ScriptedRenderer::new(Script::Image)));
    default_start(&registry);
    let router = router(&registry);

    // The arithmetic refusal quotes BOTH sums and the canvas size.
    assert_eq!(
        view(
            &router,
            json!({"region": {"x": 1000, "y": 0, "width": 100, "height": 10}})
        )
        .await
        .expect_err("the overhanging region refuses"),
        "userView refuses \"region\" on canvas-1: x + width (1000 + 100) and y + height (0 + 10) must fit the canvas, which is 1024 x 768; move the region in, or make it smaller."
    );

    // The shape refusal.
    assert_eq!(
        view(&router, json!({"region": "7"}))
            .await
            .expect_err("the non-object region refuses"),
        "userView refuses \"region\": \"7\" is not an object with \"x\", \"y\", \"width\" and \"height\"."
    );

    // The field floors (x/y at 0, width/height at 1).
    assert_eq!(
        view(
            &router,
            json!({"region": {"x": 0, "y": 0, "width": 0, "height": 10}})
        )
        .await
        .expect_err("the zero-width region refuses"),
        "userView refuses \"region.width\": 0 is not an integer at or above 1."
    );

    assert_eq!(
        view(
            &router,
            json!({"region": {"x": -1, "y": 0, "width": 10, "height": 10}})
        )
        .await
        .expect_err("the negative x refuses"),
        "userView refuses \"region.x\": -1 is not an integer at or above 0."
    );
}

#[tokio::test]
async fn the_argument_readers_quote_the_bound() {
    let registry = registry_with(Some(ScriptedRenderer::new(Script::Image)));
    default_start(&registry);
    let router = router(&registry);

    // `timeoutMs`: absent is the documented default; a present figure must be an integer
    // in the bound, and the refusal names the argument and the range.
    assert_eq!(
        view(&router, json!({"timeoutMs": "fast"}))
            .await
            .expect_err("the string timeout refuses"),
        "userView \"timeoutMs\" must be an integer between 1000 and 120000; got \"fast\"."
    );

    assert_eq!(
        view(&router, json!({"timeoutMs": 500}))
            .await
            .expect_err("the short timeout refuses"),
        "userView \"timeoutMs\" is 500, outside the range 1000-120000; make it smaller to bound the render, or larger to allow a slow host."
    );

    // `maxBytes`: 0 is meaningful ("the profile"); a negative is the sentence.
    assert_eq!(
        view(&router, json!({"maxBytes": -1}))
            .await
            .expect_err("the negative target refuses"),
        "userView \"maxBytes\" must be an integer at or above 0; got -1."
    );
}

#[tokio::test]
async fn the_look_door_refuses_a_browser_id_by_name() {
    let registry = registry_with(None);
    let router = router(&registry);

    // v1 renders canvas and nothing else (D5): a browser DOES have a `view` capability
    // (through `screenshot`), which is exactly why the sentence names that tool.
    assert_eq!(
        user_view(
            &router,
            &json!({"surfaceId": "browser-1"}),
            &canvas_options(),
            &token(),
        )
        .await
        .expect_err("the browser id refuses"),
        "userView renders canvas surfaces; \"browser-1\" is a browser surface — capture it with screenshot and \"browserId\"."
    );

    // The reserved kind, before any canvas is consulted.
    assert_eq!(
        user_view(
            &router,
            &json!({"surfaceId": "game-1"}),
            &canvas_options(),
            &token(),
        )
        .await
        .expect_err("the game id refuses"),
        "game-1 is a game surface; game surfaces are reserved and not implemented, so no tool on this harness can act on them."
    );
}

#[tokio::test]
async fn the_render_answers_one_attachment_named_for_the_canvas() {
    let renderer = ScriptedRenderer::new(Script::Image);
    let registry = registry_with(Some(renderer.clone()));
    default_start(&registry);
    let router = router(&registry);

    draw(&router, batch(line_op()))
        .await
        .expect("the batch applies");

    let result = view(&router, json!({"maxBytes": 1000}))
        .await
        .expect("the render answers");

    // THE SUMMARY (four fields, no prose): the identity of the snapshot it depicts.
    assert_eq!(
        result["content"],
        json!({"surfaceId": "canvas-1", "revision": 1, "width": 1024, "height": 768})
    );

    // THE MEDIA TAIL: exactly one attachment (§7.4 — a canvas never tiles in v1), the
    // `shot-N` id prefix stays, the CANVAS id is the file stem, and the byte figures are
    // the 9-byte canned PNG.
    let media = result["__toolMedia"].as_array().expect("the media array");

    assert_eq!(media.len(), 1);
    assert_eq!(
        media[0],
        json!({
            "id": "shot-1",
            "kind": "image",
            "marker": "[Image 1]",
            "name": "canvas-1.png",
            "mime": "image/png",
            "size": 9,
            "data": BASE64.encode(CANNED),
        })
    );

    // The seam saw ONE open at the committed revision with the default timeout, and the
    // ladder asked the first rung only (PNG at device scale — 9 bytes fit 1000).
    assert_eq!(
        renderer.requests().await,
        vec![RecordedRequest {
            revision: 1,
            region: None,
            timeout_ms: DEFAULT_CANVAS_RENDER_TIMEOUT_MS,
        }]
    );

    let specs = renderer.specs().await;

    assert_eq!(specs.len(), 1);
    assert_eq!(specs[0].kind, CaptureSpecKind::Png);
    assert_eq!(renderer.closes(), 1, "the session closed in its finally");
}

#[tokio::test]
async fn a_region_render_reports_the_region_geometry_and_the_crop() {
    let renderer = ScriptedRenderer::new(Script::Image);
    let registry = registry_with(Some(renderer.clone()));
    default_start(&registry);
    let router = router(&registry);

    let result = view(
        &router,
        json!({"region": {"x": 10, "y": 20, "width": 50, "height": 30}}),
    )
    .await
    .expect("the region render answers");

    // The geometry the summary reports IS the region's own (the registry computed it).
    assert_eq!(
        result["content"],
        json!({"surfaceId": "canvas-1", "revision": 0, "width": 50, "height": 30})
    );

    assert_eq!(
        renderer.requests().await,
        vec![RecordedRequest {
            revision: 0,
            region: Some(CanvasRegion {
                x: 10,
                y: 20,
                width: 50,
                height: 30,
            }),
            timeout_ms: DEFAULT_CANVAS_RENDER_TIMEOUT_MS,
        }]
    );
}

#[tokio::test]
async fn the_fit_failure_carries_the_canvas_labels() {
    // A 1-byte target: the 9-byte canned PNG fits NO rung, and the canvas has no
    // "viewport" to negotiate — the canvas labels answer, not the screenshot defaults.
    let registry = registry_with(Some(ScriptedRenderer::new(Script::Image)));
    default_start(&registry);
    let router = router(&registry);

    assert_eq!(
        view(&router, json!({"maxBytes": 1}))
            .await
            .expect_err("the unfittable canvas refuses"),
        "userView could not fit the canvas into one image under the attachment limit; draw a smaller \"region\" or lower \"maxBytes\"."
    );
}

#[tokio::test]
async fn a_seam_failure_passthroughs_or_wraps_with_the_collapsed_bounded_detail() {
    // THE PASSTHROUGH (the TS HarnessError role): the engine's sentence already carries
    // its remedy and is quoted verbatim.
    {
        let registry = registry_with(Some(ScriptedRenderer::new(Script::Sentence(
            "could not launch Chromium".to_owned(),
        ))));
        default_start(&registry);
        let route = router(&registry);

        assert_eq!(
            view(&route, json!({}))
                .await
                .expect_err("the engine sentence passes through"),
            "could not launch Chromium"
        );
    }

    // THE WRAP: a seam failure that is not a sentence is bounded at 200 characters (the
    // detail below is 250 digits with no whitespace at all, so the collapsed slice is the
    // first 200 of them exactly).
    {
        let registry = registry_with(Some(ScriptedRenderer::new(Script::Detail(
            "0123456789".repeat(25),
        ))));
        default_start(&registry);
        let route = router(&registry);

        assert_eq!(
            view(&route, json!({})).await.expect_err("the detail wraps"),
            format!(
                "userView could not render canvas-1 ({}).",
                "0123456789".repeat(20)
            )
        );
    }

    // A detail that collapses to NOTHING answers the bare sentence.
    {
        let registry = registry_with(Some(ScriptedRenderer::new(Script::Detail(
            "   ".to_owned(),
        ))));
        default_start(&registry);
        let route = router(&registry);

        assert_eq!(
            view(&route, json!({}))
                .await
                .expect_err("the empty detail answers the bare sentence"),
            "userView could not render canvas-1."
        );
    }
}

#[tokio::test]
async fn the_view_has_no_volatile_field() {
    // §2's load-bearing rule: every argument is stable, so two calls with the SAME
    // arguments ARE the same view (that is the only reason the context trimmer's
    // duplicate rule can withhold the older images).
    let registry = registry_with(Some(ScriptedRenderer::new(Script::Image)));
    default_start(&registry);
    let router = router(&registry);

    draw(&router, batch(line_op()))
        .await
        .expect("the batch applies");

    let first = view(&router, json!({"maxBytes": 1000}))
        .await
        .expect("the first view");
    let second = view(&router, json!({"maxBytes": 1000}))
        .await
        .expect("the second view");

    assert_eq!(first, second);
}

// ---------------------------------------------------------------------------
// The renderer seam: the default renderer over a stub engine
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_default_renderer_projects_before_it_opens_and_resolves_the_request() {
    // THE CANVAS-ONLY STUB PROOF: `EngineCanvasRenderer::with_engine(StubEngine)` — the
    // projection happens BEFORE the engine is opened, and the resolved OpenRequest is the
    // documented posture (html source, the scene's own viewport, Load, delay 0, Light,
    // the request's timeout).
    // THE CONCRETE stub (the pin reads `last_request` off it) and its trait-object view
    // (what the seam takes).
    let engine = Arc::new(StubEngine::new(None, None, true));
    let renderer = EngineCanvasRenderer::with_engine(Arc::clone(&engine) as Arc<dyn BrowserEngine>);

    let mut scene = CanvasScene::new(256, 64, "#ffffff".to_owned());

    scene.ops.push(CanvasOp::Line {
        x1: 0.0,
        y1: 0.0,
        x2: 10.0,
        y2: 20.0,
        stroke: None,
        stroke_width: None,
        opacity: None,
    });

    let opened = renderer
        .open(&CanvasRenderRequest {
            scene,
            region: None,
            timeout_ms: 5000,
        })
        .await;

    assert!(opened.is_ok(), "the stub engine opens");

    let recorded = engine
        .last_request
        .lock()
        .expect("last request")
        .clone()
        .expect("the engine recorded its open");

    // THE DOCUMENT: the projection's exact output, as the html source, with no base URL.
    let expected_svg = concat!(
        "<svg xmlns=\"http://www.w3.org/2000/svg\" width=\"256\" height=\"64\" viewBox=\"0 0 256 64\">\n",
        "  <rect x=\"0\" y=\"0\" width=\"256\" height=\"64\" fill=\"#ffffff\"/>\n",
        "  <line x1=\"0\" y1=\"0\" x2=\"10\" y2=\"20\" stroke=\"#000000\" stroke-width=\"1\" opacity=\"1\"/>\n",
        "</svg>"
    );

    assert_eq!(
        recorded.source,
        PageSource::Html {
            html: expected_svg.to_owned(),
            base_url: None,
        }
    );

    // THE POSTURE: the scene's own viewport at DPR 1, Load, no settle delay, Light.
    assert_eq!(
        recorded.viewport,
        ViewportSpec {
            width: 256,
            height: 64,
            device_scale_factor: 1.0,
        }
    );
    assert_eq!(recorded.wait_until, WaitUntil::Load);
    assert_eq!(recorded.delay_ms, 0);
    assert_eq!(recorded.color_scheme, ColorScheme::Light);
    assert_eq!(recorded.timeout_ms, 5000);
}

// ---------------------------------------------------------------------------
// The router
// ---------------------------------------------------------------------------

#[test]
fn the_router_resolves_the_three_kinds_and_its_own_sentences() {
    let registry = registry_with(None);
    let router = SurfaceRouter::with_canvas(Arc::clone(&registry));

    // THE CANVAS REGISTRATION (W11): a canvas id resolves to the calling session's
    // registry with the capability row the table states.
    let entry = router
        .resolve(&json!("canvas-1"))
        .expect("canvas-1 resolves");

    assert_eq!(entry.id, "canvas-1");
    assert_eq!(entry.kind, SurfaceKind::Canvas);
    assert_eq!(
        entry.capabilities,
        surface_capabilities(&SurfaceKind::Canvas)
    );
    assert_eq!(entry.capabilities.pointer, PointerMode::Coordinates);
    assert!(!entry.capabilities.keyboard);
    assert!(entry.capabilities.draw);
    assert!(entry.capabilities.view);
    assert!(entry.canvas.is_some());

    // The browser kind resolves WITHOUT a registry check (its registry lives in the
    // per-session host map), with its own row.
    let browser = router
        .resolve(&json!("browser-1"))
        .expect("browser-1 resolves");

    assert_eq!(browser.kind, SurfaceKind::Browser);
    assert_eq!(browser.capabilities.pointer, PointerMode::Selector);
    assert!(browser.capabilities.keyboard);
    assert!(!browser.capabilities.draw);
    assert!(browser.capabilities.view);

    // The reserved kind answers the router's sentence.
    assert_eq!(
        router
            .resolve(&json!("game-1"))
            .expect_err("game-1 refuses"),
        "game-1 is a game surface; game surfaces are reserved and not implemented, so no tool on this harness can act on them."
    );

    // THE SHAPE VERDICT quotes the JSON spelling (a near-miss id is a different mistake
    // from a dead one).
    assert_eq!(
        router
            .resolve(&json!("canvas_x"))
            .expect_err("canvas_x refuses"),
        "a surface id must look like \"browser-<uuid>\", \"canvas-<uuid>\" or \"game-1\"; got \"canvas_x\"."
    );
    assert_eq!(
        router.resolve(&json!(null)).expect_err("null refuses"),
        "a surface id must look like \"browser-<uuid>\", \"canvas-<uuid>\" or \"game-1\"; got null."
    );

    // The UNCONFIGURED verdict: no canvas registered.
    let bare = SurfaceRouter::new();

    assert_eq!(
        bare.resolve(&json!("canvas-1"))
            .expect_err("canvas refuses"),
        "canvas surfaces are not configured on this harness; configure \"canvas\" to use canvas-1."
    );

    // `configured` reads the table: canvas only when registered, browser always, game
    // never.
    assert!(router.configured(&SurfaceKind::Canvas));
    assert!(!bare.configured(&SurfaceKind::Canvas));
    assert!(router.configured(&SurfaceKind::Browser));
    assert!(!router.configured(&SurfaceKind::Game));

    // The kind names the sentences quote.
    assert_eq!(surface_kind_name(&SurfaceKind::Canvas), "canvas");
    assert_eq!(surface_kind_name(&SurfaceKind::Browser), "browser");
    assert_eq!(surface_kind_name(&SurfaceKind::Game), "game");
}

#[test]
fn the_interaction_verbs_answer_their_own_canvas_sentences() {
    // THE PER-VERB CANVAS REFUSALS (unchanged by the wave: they name the VERB's need,
    // not the registry).
    let router = SurfaceRouter::new();

    let click = resolve_surface_target(
        "userClick",
        &json!({"surfaceId": "canvas-1"})
            .as_object()
            .expect("an object")
            .clone(),
        Some(&router),
        InteractionVerb::Click,
    );

    assert_eq!(
        click.expect_err("the click leg refuses"),
        "userClick needs a browser surface with a CSS selector; \"canvas-1\" is a canvas surface — use userDraw to place a point or a path."
    );

    let type_into = resolve_surface_target(
        "userType",
        &json!({"surfaceId": "canvas-1"})
            .as_object()
            .expect("an object")
            .clone(),
        Some(&router),
        InteractionVerb::Type,
    );

    assert_eq!(
        type_into.expect_err("the type leg refuses"),
        "userType needs a browser surface with a CSS selector; \"canvas-1\" is a canvas surface — use userDraw's \"text\" op to draw text on a canvas."
    );

    // The game id: the router's reserved sentence, whichever verb asks.
    let game = resolve_surface_target(
        "userClick",
        &json!({"surfaceId": "game-1"})
            .as_object()
            .expect("an object")
            .clone(),
        Some(&router),
        InteractionVerb::Click,
    );

    assert_eq!(
        game.expect_err("the game leg refuses"),
        "game-1 is a game surface; game surfaces are reserved and not implemented, so no tool on this harness can act on them."
    );

    // A browser id: the browser leg answers the id.
    let browser = resolve_surface_target(
        "userClick",
        &json!({"surfaceId": "browser-1"})
            .as_object()
            .expect("an object")
            .clone(),
        Some(&router),
        InteractionVerb::Click,
    );

    assert_eq!(browser.expect("browser-1 resolves"), "browser-1");
}

// ---------------------------------------------------------------------------
// The config loader
// ---------------------------------------------------------------------------

/// One env map from pairs.
fn env(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
        .collect()
}

#[test]
fn the_canvas_loader_is_strict_and_collects_every_issue() {
    let defaults = CanvasOptions {
        max_instances: 8,
        max_width: 4096,
        max_height: 4096,
        max_ops_per_call: 256,
        max_scene_ops: 4096,
        max_scene_bytes: 1024 * 1024,
        max_bytes: 0,
        executable: None,
        endpoint: None,
        headless: true,
        max_concurrency: 2,
        allow_private_hosts: false,
        allowed_hosts: Vec::new(),
    };

    // The removed switch is neither read nor validated; malformed values do not affect the
    // remaining dependency settings.
    assert_eq!(
        load_canvas_config(&env(&[])).expect("empty environment parses"),
        Some(defaults.clone())
    );
    assert_eq!(
        load_canvas_config(&env(&[("HARNESS_CANVAS", "0")])).expect("0 parses"),
        Some(defaults.clone())
    );
    assert_eq!(
        load_canvas_config(&env(&[("HARNESS_CANVAS", "not-a-boolean")])).expect("malformed parses"),
        Some(defaults.clone())
    );

    // The full nested posture: trimmed strings, split hosts, the integer overrides.
    let full = load_canvas_config(&env(&[
        ("HARNESS_CANVAS_MAX_INSTANCES", "3"),
        ("HARNESS_CANVAS_MAX_WIDTH", "800"),
        ("HARNESS_CANVAS_BROWSER_EXECUTABLE", " /usr/bin/chromium "),
        ("HARNESS_CANVAS_BROWSER_ENDPOINT", "http://localhost:9222"),
        (
            "HARNESS_CANVAS_BROWSER_ALLOWED_HOSTS",
            "a.example, *.b.example",
        ),
        ("HARNESS_CANVAS_BROWSER_MAX_CONCURRENCY", "5"),
        ("HARNESS_CANVAS_MAX_BYTES", "1024"),
    ]))
    .expect("the loader answers")
    .expect("the posture resolves");

    assert_eq!(full.max_instances, 3);
    assert_eq!(full.max_width, 800);
    assert_eq!(full.executable.as_deref(), Some("/usr/bin/chromium"));
    assert_eq!(full.endpoint.as_deref(), Some("http://localhost:9222"));
    assert_eq!(full.allowed_hosts, vec!["a.example", "*.b.example"]);
    assert_eq!(full.max_concurrency, 5);
    assert_eq!(full.max_bytes, 1024);

    // THE STRICT READER: every issue is collected, each naming its variable and range.
    let error = load_canvas_config(&env(&[
        ("HARNESS_CANVAS_MAX_WIDTH", "32"),
        ("HARNESS_CANVAS_BROWSER_HEADLESS", "maybe"),
    ]))
    .expect_err("the unusable values refuse");

    assert_eq!(error.status, 400);
    assert_eq!(
        error.message,
        "Invalid runtime settings: HARNESS_CANVAS_BROWSER_HEADLESS must be \"1\" or \"0\"; received \"maybe\".; HARNESS_CANVAS_MAX_WIDTH must be an integer between 64 and 4096."
    );

    // A blank override is "not supplied" (the default stands).
    let blank = load_canvas_config(&env(&[("HARNESS_CANVAS_MAX_INSTANCES", "  ")]))
        .expect("the loader answers")
        .expect("the posture resolves");

    assert_eq!(blank.max_instances, 8);
}

// ---------------------------------------------------------------------------
// Availability, registration, and the dispatch posture
// ---------------------------------------------------------------------------

/// One catalogue entry by name.
fn entry(name: &str) -> &'static catalogue::Entry {
    catalogue::ENTRIES
        .iter()
        .find(|entry| entry.name == name)
        .expect("a catalogue row")
}

/// The dependency variables the canvas rows name after their enable switch was removed.
fn canvas_environment() -> Option<Vec<String>> {
    Some(
        [
            "HARNESS_CANVAS_BROWSER_EXECUTABLE",
            "HARNESS_CANVAS_BROWSER_ENDPOINT",
        ]
        .iter()
        .map(|name| (*name).to_owned())
        .collect(),
    )
}

#[test]
fn availability_composes_the_supplied_posture_with_the_engine_target() {
    let absent = Options {
        web_keys: Default::default(),
        fetch_enabled: true,
        browser: None,
        canvas: None,
        ..Options::default()
    };

    // A SYNTHETIC no-options caller (not an environment switch) leaves the two drawing rows
    // Unconfigured with the dependency hint. `userView` checks the engine-target composition
    // first, so it states the engine hint even without either supplied posture.
    for name in ["canvas", "userDraw"] {
        let availability =
            availability_of(&absent, entry(name)).expect("a canvas row states availability");

        assert_eq!(availability.state, ToolAvailabilityState::Unconfigured);
        assert_eq!(availability.environment, canvas_environment());
        assert_eq!(availability.hint.as_deref(), Some(CANVAS_UNCONFIGURED_HINT));
        assert_eq!(
            registration_of(&absent, entry(name)),
            Registration::Unconfigured
        );
        assert_eq!(
            missing_capability_hint(name),
            None,
            "{name} left the missing-capability list"
        );
    }

    let absent_view = availability_of(&absent, entry("userView")).expect("availability");

    assert_eq!(absent_view.state, ToolAvailabilityState::Unconfigured);
    assert_eq!(absent_view.environment, canvas_environment());
    assert_eq!(
        absent_view.hint.as_deref(),
        Some(CANVAS_VIEW_UNCONFIGURED_HINT)
    );
    assert_eq!(
        registration_of(&absent, entry("userView")),
        Registration::Unconfigured
    );
    assert_eq!(missing_capability_hint("userView"), None);

    // A CANVAS-ONLY posture leaves the two drawing rows Available; `userView` ADDITIONALLY needs
    // a launch target, so without one it stays Unconfigured with the engine hint.
    let canvas_only = Options {
        web_keys: Default::default(),
        fetch_enabled: true,
        browser: None,
        canvas: Some(canvas_options()),
        ..Options::default()
    };

    for name in ["canvas", "userDraw"] {
        let availability = availability_of(&canvas_only, entry(name)).expect("availability");

        assert_eq!(
            availability.state,
            ToolAvailabilityState::Available,
            "{name}"
        );
        assert_eq!(
            availability.hint.as_deref(),
            Some(CANVAS_ENABLED_HINT),
            "{name}"
        );
    }

    let look = availability_of(&canvas_only, entry("userView")).expect("availability");

    assert_eq!(look.state, ToolAvailabilityState::Unconfigured);
    assert_eq!(look.hint.as_deref(), Some(CANVAS_VIEW_UNCONFIGURED_HINT));

    // All three register from the supplied family posture; registration does not read the target.
    for name in ["canvas", "userDraw", "userView"] {
        assert_ne!(
            registration_of(&canvas_only, entry(name)),
            Registration::Absent
        );
    }

    // WITH A LAUNCH TARGET: all three Available with the enabled hint.
    let with_engine = Options {
        web_keys: Default::default(),
        fetch_enabled: true,
        browser: None,
        canvas: Some(CanvasOptions {
            endpoint: Some("http://localhost:9222".to_owned()),
            ..canvas_options()
        }),
        ..Options::default()
    };

    for name in ["canvas", "userDraw", "userView"] {
        let availability = availability_of(&with_engine, entry(name)).expect("availability");

        assert_eq!(
            availability.state,
            ToolAvailabilityState::Available,
            "{name}"
        );
        assert_eq!(
            availability.hint.as_deref(),
            Some(CANVAS_ENABLED_HINT),
            "{name}"
        );
    }

    // THE DEPLOYMENT'S BROWSER POSTURE counts as launchable too.
    let browser_posture = Options {
        web_keys: Default::default(),
        fetch_enabled: true,
        browser: Some(canvas_options().browser_options()),
        canvas: Some(canvas_options()),
        ..Options::default()
    };

    let look = availability_of(&browser_posture, entry("userView")).expect("availability");

    assert_eq!(look.state, ToolAvailabilityState::Available);
}

/// One call through the REAL dispatch with the fixed `session-1` identity.
async fn dispatch_call(runtime: &ToolRegistry, name: &str, arguments: Value) -> ToolExecOutcome {
    runtime
        .execute(ToolExecCtx {
            run_options: None,
            agent: Default::default(),
            thread_id: String::new(),
            run_depth: 0,
            agent_runs: None,
            name: name.to_owned(),
            arguments,
            call_id: format!("call-{name}"),
            session_id: Some("session-1".to_owned()),
            cwd: typecrate_harness::package_root::repo_root(),
            signal: CancellationToken::new(),
            policy: ToolPolicy::default(),
            origin: ToolCallOrigin::Manual,
            action_host: None,
            task_host: None,
            browser: None,
            ledger: None,
            discovery: None,
            delegation: None,
            run_scope: String::new(),
        })
        .await
}

#[tokio::test]
async fn the_dispatch_refuses_with_the_one_string_when_absent() {
    // A manual call on a synthetic host without canvas options reads the one string the Tools
    // pane advertises — the same string the row's hint carries.
    let runtime = ToolRegistry::with_options(Options {
        web_keys: Default::default(),
        fetch_enabled: true,
        browser: None,
        canvas: None,
        ..Options::default()
    });

    for (name, arguments) in [
        ("canvas", json!({"action": "start"})),
        (
            "userDraw",
            json!({"surfaceId": "canvas-1", "ops": [line_op()]}),
        ),
        ("userView", json!({"surfaceId": "canvas-1"})),
    ] {
        // Each row's arguments are its own SCHEMA-legal shape (the arms check the supplied
        // posture BEFORE validating, so the hint answers regardless).
        let outcome = dispatch_call(&runtime, name, arguments).await;

        assert!(!outcome.ok, "{name} fails");
        // The dispatch's failed-call wrapper prefixes the row's hint sentence.
        assert_eq!(
            outcome.error.as_deref(),
            Some(format!("Tool \"{name}\" failed: {CANVAS_UNCONFIGURED_HINT}").as_str()),
            "{name}"
        );
    }
}

#[tokio::test]
async fn the_dispatch_runs_the_family_over_the_stub_seam() {
    let renderer = ScriptedRenderer::new(Script::Image);
    let options = canvas_options();
    let hosts = Arc::new(CanvasHostMap::with_seams_legacy(
        Some(renderer.clone()),
        CanvasBounds::from_options(&options),
        options.browser_options(),
    ));

    let runtime = ToolRegistry::with_canvas_hosts(
        Options {
            web_keys: Default::default(),
            fetch_enabled: true,
            browser: None,
            canvas: Some(options),
            ..Options::default()
        },
        Some(hosts),
    );

    // `canvas start`.
    let started = dispatch_call(&runtime, "canvas", json!({"action": "start"})).await;

    assert!(started.ok, "{:?}", started.error);

    let started: Value = serde_json::from_str(&started.content).expect("a JSON receipt");

    assert_eq!(started["id"], json!("canvas-1"));

    // `userDraw`.
    let drawn = dispatch_call(
        &runtime,
        "userDraw",
        json!({"surfaceId": "canvas-1", "ops": [line_op()]}),
    )
    .await;

    assert!(drawn.ok, "{:?}", drawn.error);

    let drawn: Value = serde_json::from_str(&drawn.content).expect("a JSON receipt");

    assert_eq!(drawn["revision"], json!(1));

    // `userView`: the media tail peels off the `__toolMedia` envelope into the
    // transcript half, and the content carries the summary.
    let viewed = dispatch_call(
        &runtime,
        "userView",
        json!({"surfaceId": "canvas-1", "maxBytes": 1000}),
    )
    .await;

    assert!(viewed.ok, "{:?}", viewed.error);

    let viewed_content: Value = serde_json::from_str(&viewed.content).expect("a JSON summary");

    assert_eq!(
        viewed_content,
        json!({"surfaceId": "canvas-1", "revision": 1, "width": 1024, "height": 768})
    );
    assert_eq!(viewed.attachments.len(), 1);
    assert_eq!(viewed.attachments[0].name, "canvas-1.png");
    assert_eq!(viewed.attachments[0].data, BASE64.encode(CANNED));
    assert!(renderer.opens() >= 1);
}

// ---------------------------------------------------------------------------
// The store: the TS reset/delete asymmetry
// ---------------------------------------------------------------------------

/// The executor double for the store pin: this fixture never runs a turn.
struct NoRuns;

impl TurnExecutor for NoRuns {
    fn run(&self, _input: TurnInput) -> BoxFuture<'static, TurnOutcome> {
        Box::pin(async move {
            TurnOutcome {
                usage: None,
                error: Some("the canvas fixture never runs a turn".to_owned()),
                cancelled: false,
                messages: Vec::new(),
                stop_reason: None,
                unused_steering: Vec::new(),
            }
        })
    }
}

/// The tool-catalogue double: no entries (the pin drives the map directly).
struct NoCatalogue;

impl ToolRuntime for NoCatalogue {
    fn declarations(&self, _policy: &ToolPolicy) -> Vec<typecrate_harness::contract::ToolDecl> {
        Vec::new()
    }

    fn summaries(&self) -> Vec<typecrate_harness::contract::ToolSummary> {
        Vec::new()
    }

    fn catalogue_summaries(&self) -> Vec<typecrate_harness::contract::ToolSummary> {
        Vec::new()
    }

    fn detail(&self, _name: &str) -> Option<typecrate_harness::contract::ToolDetail> {
        None
    }

    fn execute(&self, _ctx: ToolExecCtx) -> BoxFuture<'static, ToolExecOutcome> {
        Box::pin(async move { ToolExecOutcome::default() })
    }
}

/// The display-fold double: the pin never opens a turn, so nothing folds.
#[derive(Default)]
struct NoFolds;

impl Projector for NoFolds {
    fn apply(
        &mut self,
        _event: &HarnessEvent,
        _lane: Option<u64>,
        _at: u64,
        _index: u64,
    ) -> Vec<Value> {
        Vec::new()
    }

    fn summary(&self) -> Value {
        json!({})
    }

    fn display(&self) -> Value {
        json!({})
    }

    fn settle(&mut self, _status: &str, _at: u64) {}
}

struct NoFoldsFactory;

impl ProjectorFactory for NoFoldsFactory {
    fn create(&self, _seed: &ProjectorSeed) -> Box<dyn Projector> {
        Box::new(NoFolds)
    }
}

/// Unique per process AND per test, so a parallel `cargo test` never shares a database
/// root (the store fixture's own rule).
static COUNTER: AtomicUsize = AtomicUsize::new(0);

#[tokio::test]
async fn the_store_reset_keeps_scenes_and_the_delete_disposes_them() {
    // THE TS ASYMMETRY (`harness.ts:7771`): "`harness.dispose()` clears the scenes, and
    // `reset()` does not" — a canvas is data, so a session reset KEEPS its canvases and
    // they die with the session's DELETE (and with the store's shutdown). The browser
    // family in THIS build disposes on both; the canvas family follows TS.
    let sequence = COUNTER.fetch_add(1, Ordering::Relaxed);
    let directory = typecrate_harness::package_root::repo_root()
        .join("Temp")
        .join("typecrate-harness")
        .join("canvas")
        .join(format!("{:0>9}-{sequence}-reset", std::process::id()));

    let _ = std::fs::remove_dir_all(&directory);
    std::fs::create_dir_all(&directory).expect("a fixture directory is creatable");

    let settings = HarnessRuntimeSettings {
        base_url: "http://localhost:8800/providers/private/v1".to_owned(),
        api_key: String::new(),
        model: "merge/ds4-flash".to_owned(),
    };

    let store = Store::open(
        StoreConfig::at(&directory),
        settings.clone(),
        Arc::new(AgentCatalogue::builtin()),
        Arc::new(NoCatalogue),
        Arc::new(NoRuns),
        Arc::new(NoFoldsFactory),
        Arc::new(HarnessRegistry::shipped(&settings, Vec::new())),
        Arc::new(EventHub::new()),
        None,
    );

    let options = canvas_options();
    let hosts = Arc::new(CanvasHostMap::with_seams_legacy(
        None,
        CanvasBounds::from_options(&options),
        options.browser_options(),
    ));

    store.set_canvas_hosts(Arc::clone(&hosts));

    let response = store
        .create_session(&CreateSessionRequest {
            harness: "instruct".to_owned(),
            title: None,
            settings: None,
        })
        .await
        .expect("a shipped preset creates a session");

    let session = serde_json::from_value::<SessionResponse>(response)
        .expect("a session answer is a session resource")
        .session
        .session
        .id;

    let registry = hosts.registry_for(Some(&session));

    default_start(&registry);

    registry
        .draw(CanvasDrawInput {
            id: "canvas-1".to_owned(),
            ops: batch(line_op()),
            expects: None,
            signal: None,
        })
        .await
        .expect("the batch applies");

    // THE RESET: the conversation is discarded, the canvases are NOT.
    store
        .reset_session(&session)
        .await
        .expect("the reset succeeds");

    let after_reset = hosts.registry_for(Some(&session));

    assert_eq!(after_reset.list().len(), 1, "the reset keeps the scene");
    assert_eq!(after_reset.list()[0].revision, 1);

    // THE DELETE: the session's registry leaves the map and its scenes drop; the next
    // use mints a fresh EMPTY one (a restored session re-mints `canvas-1`).
    store
        .delete_session(&session)
        .await
        .expect("the delete succeeds");

    let after_delete = hosts.registry_for(Some(&session));

    assert_eq!(after_delete.size(), 0, "the delete disposes the scenes");

    let _ = std::fs::remove_dir_all(&directory);
}

#[tokio::test]
async fn uuid_canvas_ids_and_original_owner_survive_later_use() {
    let options = canvas_options();
    let registry = Arc::new(CanvasRegistry::new(
        bounds(),
        None,
        options.browser_options(),
    ));
    let owner = InstanceOwner {
        thread_id: "thread-a".to_owned(),
        call_id: "call-a".to_owned(),
        run_scope: "run-a".to_owned(),
    };

    let started = typecrate_harness::tools::canvas::doors::canvas_owned(
        &registry,
        &json!({ "action": "start" }),
        owner.clone(),
    )
    .await
    .expect("the UUID canvas start succeeds");
    let id = started["id"].as_str().expect("the emitted id").to_owned();
    let suffix = id.strip_prefix("canvas-").expect("the canvas prefix");
    let parsed = uuid::Uuid::parse_str(suffix).expect("the id suffix is a UUID");
    assert_eq!(parsed.get_version_num(), 4);
    assert_eq!(parsed.to_string(), suffix);
    assert!(typecrate_harness::tools::surface::is_surface_id(&id));
    assert!(typecrate_harness::tools::surface::is_surface_id("canvas-1"));
    assert!(typecrate_harness::tools::surface::is_surface_id("game-1"));
    assert!(!typecrate_harness::tools::surface::is_surface_id(
        "game-123e4567-e89b-42d3-a456-426614174000"
    ));

    typecrate_harness::tools::canvas::doors::canvas_owned(
        &registry,
        &json!({ "action": "clear", "id": id }),
        InstanceOwner {
            thread_id: "thread-b".to_owned(),
            call_id: "call-b".to_owned(),
            run_scope: "run-b".to_owned(),
        },
    )
    .await
    .expect("a later clear keeps the original entry");

    let summaries = registry.list();
    assert_eq!(summaries.len(), 1);
    assert_eq!(summaries[0].owner.clone(), owner);

    let manual = Arc::new(CanvasRegistry::new(
        bounds(),
        None,
        options.browser_options(),
    ));
    canvas_door(&manual, &json!({ "action": "start" }))
        .await
        .expect("the manual canvas start succeeds");
    assert_eq!(manual.list()[0].owner.clone(), InstanceOwner::default());
}
