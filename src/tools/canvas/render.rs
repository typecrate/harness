//! The canvas renderer seam — the default SVG rasterizer and the fit labels (TS
//! `canvas/render.ts`, the whole file).
//!
//! WHAT THIS FILE OWNS
//! -------------------
//! Two things, and deliberately nothing else:
//!
//!   1. [`EngineCanvasRenderer`] — the DEFAULT `CanvasRenderer`. It projects the scene to
//!      SVG (./svg.rs) and hands that string to the EXISTING browser engine as an `html`
//!      capture source, so the canvas is "just another capture source that produces
//!      `CapturedImage` rungs" and the package keeps ONE image pipeline (§7.4's point).
//!   2. [`canvas_fit_labels`] — the two sentences `fit_screenshot` throws when a CANVAS
//!      cannot be fitted. The fitter's defaults say "screenshot"; a canvas reader told to
//!      try a narrower `"viewport"` is being sent to a lever the canvas does not have.
//!
//! WHY THE ENGINE IMPORT IS STRUCTURAL HERE
//! ----------------------------------------
//! TS holds the engine module in a VARIABLE and loads it with `await import()` inside the
//! returned renderer, so `canvas start` and `userDraw` never load Chromium. This crate is
//! one binary: the engine is a static dependency, and the laziness that matters is the
//! REGISTRY's (the renderer is built on the FIRST render only — ./registry.rs), which keeps
//! a canvas-only harness from ever constructing an engine posture before `userView` asks.
//! The install-sentence posture is preserved by the engine's own errors passing through
//! untouched (§7.3 says to PRESERVE that text, not to re-word it).
//!
//! WHY NO SIGNAL ON THE REQUEST
//! ----------------------------
//! TS passes the caller's `AbortSignal` through to the engine. This crate's engine seam
//! (`BrowserEngine::open`) carries NO cancellation token — the call's `timeout_ms` is the
//! watchdog — so the registry checks the token at task start and the door races the whole
//! render against it; a mid-render cancellation settles at the timeout bound, exactly as
//! the browser family's watchdog does for a session-less call. STATED.

use std::sync::Arc;

use futures_util::future::BoxFuture;

use crate::config::{BrowserOptions, CanvasOptions};
use crate::tools::browser::chromium::ChromiumEngine;
use crate::tools::browser::{
    BrowserEngine, BrowserSession, CaptureSpec, CapturedImage, ColorScheme, EngineError,
    OpenRequest, PageSource, ViewportSpec, WaitUntil,
};
use crate::tools::canvas::scene::{CanvasRegion, CanvasScene};
use crate::tools::canvas::svg::{SceneToSvgOptions, scene_to_svg};
use crate::tools::fit::FitLabels;

/// The render-session default (§5.3): the same figure the browser family uses for an
/// instance op (`DEFAULT_INSTANCE_TIMEOUT_MS`), because the work is the same shape — open
/// a page, settle it, encode it.
pub const DEFAULT_CANVAS_RENDER_TIMEOUT_MS: u64 = 30_000;

// ---------------------------------------------------------------------------
// The two sentences a canvas fit failure carries (§7.4)
// ---------------------------------------------------------------------------

/// `fit_screenshot`'s defaults are the screenshot family's. A canvas that cannot be
/// fitted has DIFFERENT levers: the caller owns the region it asked for and the encoding
/// target, and there is no `"viewport"` or scrolling to negotiate. The shape is
/// [`FitLabels`], so the ladder and its tests stay the fitter's and the wording stays
/// ours.
#[must_use]
pub fn canvas_fit_labels() -> FitLabels {
    FitLabels {
        fit_failure: "userView could not fit the canvas into one image under the attachment limit; draw a smaller \"region\" or lower \"maxBytes\"."
            .to_owned(),
        // A canvas is capped at 4096 px, far under the 16,384 px capture ceiling, and
        // `render` always runs with `fullPage: false`, so the ladder NEVER tiles — this
        // sentence is the honest answer if that ever stops being true, not a live path.
        tile_cap: "userView attaches at most 4 images, and this canvas needs more; draw a smaller \"region\" or lower \"maxBytes\"."
            .to_owned(),
    }
}

// ---------------------------------------------------------------------------
// The seam (§7.3)
// ---------------------------------------------------------------------------

/// One render request: the COMMITTED scene (snapshotted inside the canvas' own queue, so
/// a render can never see a half-applied batch), the optional crop, and the session
/// bound.
#[derive(Clone)]
pub struct CanvasRenderRequest {
    /// The scene to project.
    pub scene: CanvasScene,
    /// The crop, when the caller asked for one.
    pub region: Option<CanvasRegion>,
    /// The session's timeout ceiling.
    pub timeout_ms: u64,
}

/// What the renderer seam answers a failed open with. TWO shapes, because the registry's
/// failure mapping distinguishes them (TS `renderFailure`): the engine's own sentence
/// passes through untouched (the TS `HarnessError` role — it already carries its remedy,
/// the install sentence included), and anything else is wrapped with the collapsed
/// detail. The production renderer only ever answers [`CanvasRenderError::Sentence`];
/// `Detail` exists so a seam written by someone else can say "this is not a sentence".
pub enum CanvasRenderError {
    /// The engine's sentence: passthrough.
    Sentence(String),
    /// A seam failure that is not a sentence: wrapped.
    Detail(String),
}

impl From<EngineError> for CanvasRenderError {
    fn from(error: EngineError) -> Self {
        Self::Sentence(error.0)
    }
}

/// One open render target. `capture` answers ONE rung of the §7 size ladder — the same
/// callback shape `fit_screenshot` drives for a browser capture — and `close` is
/// idempotent, best-effort, and must not fail: the registry calls it in a `finally`.
pub trait CanvasRenderSession: Send + Sync {
    /// Re-encode the SAME open page at the given spec (the rung model; no navigation).
    fn capture(&self, spec: &CaptureSpec) -> BoxFuture<'_, Result<CapturedImage, EngineError>>;

    /// Idempotent, best-effort teardown. Never fails.
    fn close(&self) -> BoxFuture<'_, ()>;
}

/// THE RENDER SEAM, the mirror of the engine's `open`: supply it and the Chromium spine
/// is never constructed, which is how the offline suite pins `userView` behaviour without
/// a browser (TS `CanvasRenderer`).
pub trait CanvasRenderer: Send + Sync {
    /// Open one render target for one request.
    fn open(
        &self,
        request: &CanvasRenderRequest,
    ) -> BoxFuture<'_, Result<Box<dyn CanvasRenderSession>, CanvasRenderError>>;
}

// ---------------------------------------------------------------------------
// The default renderer
// ---------------------------------------------------------------------------

/// One open engine session behind the [`CanvasRenderSession`] seam: `capture` and `close`
/// delegate (the other session verbs are the instance family's, not the render's).
struct EngineSessionAdapter {
    session: Box<dyn BrowserSession>,
}

impl CanvasRenderSession for EngineSessionAdapter {
    fn capture(&self, spec: &CaptureSpec) -> BoxFuture<'_, Result<CapturedImage, EngineError>> {
        self.session.capture(spec)
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        self.session.close()
    }
}

/// `CanvasToolConfiguration`'s default renderer: the engine built ONCE per renderer (it
/// owns the pooled-browser question and the launch posture), projecting the scene BEFORE
/// the engine is opened (building the document cannot fail a browser, and a scene that
/// cannot be projected must fail without leaving a page open behind it).
pub struct EngineCanvasRenderer {
    engine: Arc<dyn BrowserEngine>,
}

impl EngineCanvasRenderer {
    /// The production renderer over one canvas posture: the engine is built from the
    /// posture's browser fields (endpoint wins over executable, exactly as the capture
    /// spine does), and `open` launches nothing — the pool decides that on the first
    /// capture.
    #[must_use]
    pub fn new(options: &CanvasOptions) -> Self {
        Self::with_engine(Arc::new(ChromiumEngine::new(options.browser_options())))
    }

    /// The renderer over an already-built engine posture (the registry's lazy default:
    /// the posture arrives as [`BrowserOptions`] because the canvas options were mapped
    /// at construction).
    #[must_use]
    pub fn from_browser_options(posture: &BrowserOptions) -> Self {
        Self::with_engine(Arc::new(ChromiumEngine::new(posture.clone())))
    }

    /// The seam constructor (tests and any host that brings its own engine): the SAME
    /// renderer semantics over a scripted engine.
    #[must_use]
    pub fn with_engine(engine: Arc<dyn BrowserEngine>) -> Self {
        Self { engine }
    }
}

impl CanvasRenderer for EngineCanvasRenderer {
    fn open(
        &self,
        request: &CanvasRenderRequest,
    ) -> BoxFuture<'_, Result<Box<dyn CanvasRenderSession>, CanvasRenderError>> {
        // The values the async block needs, copied out of the borrow first (the boxed
        // future may only capture `self` and owned data).
        let scene = request.scene.clone();
        let region = request.region;
        let timeout_ms = request.timeout_ms;

        Box::pin(async move {
            // The projection happens BEFORE the engine is opened: building the document
            // cannot fail a browser, and a scene that cannot be projected must fail
            // without leaving a page open behind it.
            let svg = scene_to_svg(
                &scene,
                &SceneToSvgOptions {
                    region,
                    background: true,
                },
            )
            .map_err(CanvasRenderError::Sentence)?;

            let resolved = OpenRequest {
                source: PageSource::Html {
                    html: svg,
                    base_url: None,
                },
                viewport: ViewportSpec {
                    width: region.map_or(scene.width, |region| region.width) as u32,
                    height: region.map_or(scene.height, |region| region.height) as u32,
                    device_scale_factor: 1.0,
                },
                // `fullPage: false`: the SVG document IS the picture, there is no
                // scrolling page, and under the 16,384 px ceiling this also means the
                // fitter never tiles. `waitUntil: 'load'` with `delayMs: 0`: an inline
                // SVG has no subresources to wait for. `colorScheme: 'light'`: the
                // scene's own background is the paint. No base URL: the document is
                // self-contained, so there is nothing for a base to resolve.
                wait_until: WaitUntil::Load,
                delay_ms: 0,
                color_scheme: ColorScheme::Light,
                timeout_ms,
            };

            let session = self.engine.open(&resolved).await?;

            Ok(Box::new(EngineSessionAdapter { session }) as Box<dyn CanvasRenderSession>)
        })
    }
}

/// The browser posture the canvas renderer rides: the canvas options' launch fields, with
/// the engine's own defaults for the knobs the canvas posture does not carry (no
/// sandbox opt-in, no encoding ceiling of its own — the ladder owns the target, the tile
/// cap is the engine's default, and the op timeout is the render's).
impl CanvasOptions {
    /// The [`BrowserOptions`] this posture resolves to for the renderer's engine.
    #[must_use]
    pub fn browser_options(&self) -> BrowserOptions {
        BrowserOptions {
            executable: self.executable.clone(),
            endpoint: self.endpoint.clone(),
            headless: self.headless,
            no_sandbox: false,
            allow_private_hosts: self.allow_private_hosts,
            allowed_hosts: self.allowed_hosts.clone(),
            max_bytes: 0,
            max_tiles: crate::config::DEFAULT_BROWSER_MAX_TILES,
            timeout_ms: crate::config::DEFAULT_BROWSER_TIMEOUT_MS,
            max_concurrency: self.max_concurrency,
            // The canvas posture carries no browser-instance cap of its own (the canvas
            // registry has its own `maxInstances`); the engine default stands.
            max_instances: crate::config::DEFAULT_BROWSER_MAX_INSTANCES,
        }
    }
}
