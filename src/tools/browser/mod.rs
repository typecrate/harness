//! The browser ENGINE layer: launch/connect, the one-shot capture pool, the per-harness
//! instance registry, the SSRF request gate, the actionability helper, and the capture
//! primitives — all behind trait seams so the tool waves (W3 screenshot/browser doors, W4
//! userClick/userType, canvas) can be built and tested WITHOUT a Chromium.
//!
//! TypeScript origin: `packages/underload/harness/src/engine/tools/browser/playwright.ts`
//! (the pool, the route gate, the instance launcher) and `.../instances.ts` (the registry).
//! The Rust port is NATIVE (no Node sidecar): `chromiumoxide` speaks CDP to an EXTERNAL
//! Chromium/Chrome binary (spec `docs/tasks/2026-11-28-screenshot-tool.md` §5, §12).
//!
//! WHAT THIS MODULE IS NOT: it owns NO tool row, NO dispatch arm and NO catalogue change —
//! those are later waves. It is infrastructure + config + tests. [`crate::config`] always builds
//! the dependency posture when its remaining settings parse; there is no family enable switch.
//!
//! ---------------------------------------------------------------------------
//! THE THREE STABLE INTERFACES (W3/W4 build against these without re-reading TS)
//! ---------------------------------------------------------------------------
//!
//! **1. The session** — [`BrowserEngine::open`] returns one open page as a
//! [`BrowserSession`]:
//!
//! ```text
//! open(OpenRequest) -> Box<dyn BrowserSession>
//!   OpenRequest { source: PageSource, viewport: ViewportSpec, wait_until: WaitUntil,
//!                delay_ms, color_scheme: ColorScheme, timeout_ms }
//!   PageSource::Url(String) | PageSource::Html { html, base_url } | PageSource::File(PathBuf)
//!
//!   session.capture(&CaptureSpec { kind: Png|Jpeg, scale: Device|Css, quality?, clip?, full_page })
//!       -> CapturedImage { data: Vec<u8>, mime }        // RE-ENCODES THE SAME OPEN PAGE
//!   session.settle(...) / measure() / set_viewport(...) / scroll_to(x, y) / url() / title()
//!   session.close()                                      // idempotent, best-effort, never panics
//! ```
//!
//! The rung model is load-bearing: the fit ladder (W3, TS `fit.ts`) calls `capture`
//! repeatedly WITHOUT re-navigation, so a session never navigates after `open` except when
//! W3's band fallback explicitly moves the viewport. The primitives W3 needs for that
//! fallback — viewport set/restore and scroll — are on the trait, not hidden inside.
//!
//! **2. The registry** — [`BrowserRegistry`] is per-harness (one per harness instance,
//! in-memory only, never restored: a restored harness re-mints `browser-1`). W4b: this
//! crate serves every conversation through one store, so the store owns one registry per
//! SESSION through [`hosts::BrowserHostMap`], and the harness's `dispose()` maps to the
//! session-end disposal hook:
//!
//! ```text
//! registry.start(StartInput { url | html | file, viewport, timeout_ms })
//!     -> InstanceSummary { id: "browser-N", url, title (<=200 chars), started_at, blocked_navigation? }
//! registry.navigate(id, NavigateInput { url | html | file, timeout_ms }) -> InstanceSummary
//! registry.list()  -> Vec<InstanceSummary>       // insertion order
//! registry.kill(id) / registry.kill_all() / registry.dispose()
//! ```
//!
//! ids are monotonic per harness and NEVER reused (a killed `browser-2` means the next
//! start is `browser-3`); the cap (`max_instances`, default 4) counts in-flight launches;
//! one Chromium per instance, never shared, outside the pool; a disconnect evicts the
//! entry; kill of an unknown id is a FAILURE, not a no-op; `kill_all` closes in parallel.
//!
//! **3. The trait seams** — [`BrowserEngine`] (capture pool, one impl per deployment:
//! [`chromium::ChromiumEngine`], plus [`stub::StubEngine`] for tests) and
//! [`InstanceLauncher`] (per-instance browsers, [`chromium::ChromiumInstanceLauncher`],
//! [`stub::StubLauncher`]). The tool-facing ctx wiring (`ToolExecCtx` host field,
//! `ports.rs`, builders) is W3's ownership; this module only DEFINES the seams.
//!
//! THE W4 EXTENSION (the engine gap W3 reported, closed here): the registry grew the
//! per-id [`BrowserRegistry::session`] accessor — the live instance page AS a
//! [`BrowserSession`], which is what [`crate::ports::BrowserHost::instance`] consumes —
//! and [`InstanceHandle`] grew the capture/settle/measure/viewport/scroll verbs the
//! session adapter delegates to, plus the three interaction verbs (`click`,
//! [`InstanceHandle::type_into`], `press_enter`) that [`BrowserRegistry::click`] and
//! [`BrowserRegistry::type_into`] drive on the actionability helper. The verbs answer
//! [`InteractionFailure`], the two diagnosable shapes plus any other page failure; the
//! registry reshapes them into the TS `interactionFailure` sentences
//! (`instances.ts:143-195`).
//!
//! The request gate ([`gate::RequestGate`]) is UNCONDITIONAL — pool sessions, instance
//! pages and canvas renders (html-only) all run through it — and its per-op refusals are
//! reported back as `blocked_navigation` naming the rule (TS `beginOp`/`blockedNavigation`).

pub mod actionability;
pub mod capture;
pub mod chromium;
pub mod gate;
pub mod hosts;
pub mod instances;
pub mod pool;
pub mod stub;

use std::time::Duration;

use futures_util::future::BoxFuture;

pub use actionability::{ActionabilityFailure, InteractionFailure};
pub use capture::{
    CaptureScale, CaptureSpec, CaptureSpecKind, Clip, ColorScheme, PageSource, ViewportSpec,
    WaitUntil,
};
pub use gate::{GateDecision, GatePosture, RequestGate};
pub use hosts::{BrowserHostMap, HostLauncher, SessionBrowserHost};
pub use instances::{BrowserRegistry, InstanceSummary};
pub use pool::{CapturePool, PoolConfig};

/// The engine's one error type: a model-facing sentence (the TS `HarnessError` role). The
/// tool doors turn it into their `ToolFailure::Failed` text verbatim; the engine itself
/// never panics and never leaks a Chromium on a failed open.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct EngineError(pub String);

impl EngineError {
    /// Wrap any displayable failure into the engine sentence type.
    pub fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

/// One open page: the unit the fit ladder re-captures and the instance verbs drive.
///
/// CONTRACT (TS `render.ts:176-177`, `instances.ts:924-933`): `close` is idempotent and
/// best-effort — it never panics and never fails a caller. Every other method returns
/// [`EngineError`] with the sentence the tool layer will print.
pub trait BrowserSession: Send + Sync {
    /// Re-encode the SAME open page (no navigation) at the given spec. The `scale` rung
    /// picks the device pixel ratio (Device = the context's, Css = 1); `quality` applies
    /// to Jpeg only. `clip`/`full_page` are W3's ladder vocabulary (TS `fit.ts` rungs).
    fn capture(&self, spec: &CaptureSpec) -> BoxFuture<'_, Result<CapturedImage, EngineError>>;

    /// The §5 step-6 waits on this page: optional selector (state attached), the
    /// settlement script (fonts.ready <= 2 s; image decodes <= 1 s each / <= 3 s total —
    /// TS `playwright.ts:1401-1415`), then the abortable settle delay.
    fn settle(&self, wait: &SettleRequest) -> BoxFuture<'_, Result<(), EngineError>>;

    /// The document geometry in CSS pixels (TS `GEOMETRY_SCRIPT`, `playwright.ts:1421`),
    /// for fullPage measurement.
    fn measure(&self) -> BoxFuture<'_, Result<DocumentSize, EngineError>>;

    /// Move the viewport (the band fallback's `setViewportSize` rung) — W3 owns the ladder;
    /// the engine only exposes the primitive.
    fn set_viewport(&self, width: u32, height: u32) -> BoxFuture<'_, Result<(), EngineError>>;

    /// Scroll the document (the band fallback's `scrollTo` rung).
    fn scroll_to(&self, x: f64, y: f64) -> BoxFuture<'_, Result<(), EngineError>>;

    /// The page's current URL (`about:blank` for an injected HTML document — the honest
    /// answer for a document parsed from memory).
    fn url(&self) -> BoxFuture<'_, Result<String, EngineError>>;

    /// The page's `<title>`, best-effort (`''` when unreadable).
    fn title(&self) -> BoxFuture<'_, Result<String, EngineError>>;

    /// Idempotent, best-effort teardown: page → context → pool release, each swallowing
    /// its own failure. Never panics.
    fn close(&self) -> BoxFuture<'_, ()>;
}

/// What one capture returned: the encoded bytes and their MIME (`image/png` /
/// `image/jpeg`). W3 feeds these into `HarnessAttachment` (`crate::contract`); the engine
/// never builds tool results itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapturedImage {
    /// The encoded image bytes (raw; W3 base64s them for the attachment).
    pub data: Vec<u8>,
    /// `image/png` or `image/jpeg`.
    pub mime: &'static str,
}

/// The §5 step-6 wait request for [`BrowserSession::settle`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SettleRequest {
    /// Wait until this CSS selector is ATTACHED (not visible — TS
    /// `playwright.ts:1497-1508` waits `state: 'attached'`).
    pub wait_for_selector: Option<String>,
    /// The abortable settle delay; 0 (the default) skips the timer entirely.
    pub delay_ms: u64,
}

/// The document size in CSS pixels (`{width, height}`), the geometry measurement's answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DocumentSize {
    /// Width in CSS pixels.
    pub width: u64,
    /// Height in CSS pixels.
    pub height: u64,
}

/// The capture-pool entry point: one engine per deployment posture, built from
/// [`crate::config::BrowserOptions`]. W3 wires an `Arc<dyn BrowserEngine>` into its tool
/// context; the stub impl keeps the tool tests network-free and browser-free.
pub trait BrowserEngine: Send + Sync {
    /// Open ONE capture session: validate-free (the tool body owns argument bounds), fresh
    /// anonymous context, gate installed, source loaded, waits run. The watchdog is the
    /// call's timeout merged with the caller's cancellation (TS `playwright.ts` pool path).
    fn open(
        &self,
        request: &OpenRequest,
    ) -> BoxFuture<'_, Result<Box<dyn BrowserSession>, EngineError>>;

    /// Close every pooled browser (the shutdown door; TS `closeScreenshotBrowsers`).
    fn shutdown(&self) -> BoxFuture<'_, ()>;
}

/// Everything [`BrowserEngine::open`] needs, as one value.
#[derive(Debug, Clone, PartialEq)]
pub struct OpenRequest {
    /// What to render: a URL, raw HTML (+ optional base URL), or a local file.
    pub source: PageSource,
    /// The context geometry (defaults 1280x720 DPR 1 — TS `playwright.ts:2145-2147`).
    pub viewport: ViewportSpec,
    /// Which lifecycle event ends the load wait.
    pub wait_until: WaitUntil,
    /// The settle delay after settlement; default 300 for a one-shot render.
    pub delay_ms: u64,
    /// `prefers-color-scheme` emulation (TS default `light`).
    pub color_scheme: ColorScheme,
    /// The per-call watchdog ceiling, in milliseconds (1000..=120000; default 30000).
    pub timeout_ms: u64,
}

/// The per-instance browser seam (TS `createPlaywrightInstanceLauncher`): one Chromium
/// per instance, NEVER shared and NEVER from the pool. W4's registry verbs and the
/// screenshot `browserId` capture consume handles through [`BrowserRegistry`].
pub trait InstanceLauncher: Send + Sync {
    /// Launch (or connect) a dedicated browser and open its first context+page.
    fn launch(
        &self,
        spec: &LaunchSpec,
    ) -> BoxFuture<'_, Result<Box<dyn InstanceHandle>, EngineError>>;
}

/// What [`InstanceLauncher::launch`] is asked for.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct LaunchSpec {
    /// The first navigation target; `None` keeps the page at `about:blank`.
    pub url: Option<String>,
    /// The context geometry (viewport is START-ONLY: a later `navigate` never moves it).
    pub viewport: ViewportSpec,
    /// The launch/navigate ceiling (default 30000 ms — TS `DEFAULT_INSTANCE_TIMEOUT_MS`).
    pub timeout_ms: u64,
}

/// The mouse button one [`InstanceHandle::click`] dispatches (TS `CLICK_BUTTONS`,
/// `index.ts:1021`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum MouseButton {
    /// The default button (TS `button ?? 'left'`).
    #[default]
    Left,
    /// The secondary button.
    Right,
    /// The middle button (open-in-new-tab handlers).
    Middle,
}

/// The live handle over one instance's page. The registry drives these verbs; the
/// actionability helper (E) and W3's instance capture build on the same page.
///
/// THE W4 EXTENSION: the capture/geometry verbs ([`InstanceHandle::capture`],
/// [`InstanceHandle::settle`], [`InstanceHandle::measure`], `set_viewport`,
/// `scroll_to`) mirror [`BrowserSession`] on the instance page so
/// [`BrowserRegistry::session`] can hand the page over as a session (the
/// `browserId` capture arm), and the interaction verbs (`click`, `type_into`,
/// `press_enter`) are the wait-then-act legs `userClick`/`userType` drive through
/// [`BrowserRegistry::click`] / [`BrowserRegistry::type_into`].
pub trait InstanceHandle: Send + Sync {
    /// Navigate to a URL (the gate's safe scope; any prior file grant is REPLACED).
    fn navigate_url(&self, url: &str, timeout_ms: u64) -> BoxFuture<'_, Result<(), EngineError>>;

    /// Render a local source: `Html` swaps to a FRESH page in the same context (the PNA
    /// workaround, TS `playwright.ts:2649-2737`), `File` navigates with a per-source
    /// directory grant that every source change replaces (TS `:2328-2340`).
    fn navigate_source(
        &self,
        source: &PageSource,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), EngineError>>;

    /// The page's current URL.
    fn url(&self) -> BoxFuture<'_, Result<String, EngineError>>;

    /// The page's `<title>`.
    fn title(&self) -> BoxFuture<'_, Result<String, EngineError>>;

    /// The first request-gate refusal recorded during the operation in flight, naming the
    /// RULE (TS `blockedNavigation()`, `playwright.ts:2964`). `None` when nothing was
    /// refused. Every verb clears the window when it starts (TS `beginOp`).
    fn blocked_navigation(&self) -> Option<String>;

    /// Register the Chromium-disconnect listener (the registry evicts on it, TS
    /// `instances.ts:551-554`).
    fn on_disconnect(&self, listener: DisconnectListener);

    /// page → context → browser, each best-effort. Idempotent; never throws.
    fn close(&self) -> BoxFuture<'_, ()>;

    // -----------------------------------------------------------------------
    // THE W4 EXTENSION — the instance page BEHIND the session seam and the
    // interaction verbs. The capture/geometry half mirrors [`BrowserSession`]
    // (same rung model, same settle steps) on the instance's own page; the
    // interaction half is the auto-waiting click/type/Enter legs, each opening
    // the per-op refusal window EXCEPT `press_enter` (the Enter leg shares
    // `type_into`'s window — TS runs both in ONE `handle.type` call).
    // -----------------------------------------------------------------------

    /// Re-encode the SAME open page at the given spec (the [`BrowserSession::capture`]
    /// contract, on the instance page).
    fn capture(&self, spec: &CaptureSpec) -> BoxFuture<'_, Result<CapturedImage, EngineError>>;

    /// The §5 step-6 waits on the instance page (the [`BrowserSession::settle`] contract).
    fn settle(&self, wait: &SettleRequest) -> BoxFuture<'_, Result<(), EngineError>>;

    /// The document geometry in CSS pixels (the [`BrowserSession::measure`] contract).
    fn measure(&self) -> BoxFuture<'_, Result<DocumentSize, EngineError>>;

    /// Move the instance viewport (the band fallback's `setViewportSize` rung).
    fn set_viewport(&self, width: u32, height: u32) -> BoxFuture<'_, Result<(), EngineError>>;

    /// Scroll the document (the band fallback's `scrollTo` rung).
    fn scroll_to(&self, x: f64, y: f64) -> BoxFuture<'_, Result<(), EngineError>>;

    /// THE CLICK (TS `handle.click`, `playwright.ts:2885-2904`): wait the selector to an
    /// actionable state, then dispatch the mouse event at its centre. `click_count` is 2
    /// for a double click — ONE call, which is what makes it a `dblclick` pair. Opens the
    /// refusal window when it starts.
    fn click(
        &self,
        selector: &str,
        button: MouseButton,
        click_count: u32,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>>;

    /// THE KEYSTROKES (TS `handle.type`'s first leg, `playwright.ts:2906-2920`): wait the
    /// selector, focus it, then type `text` as real keystrokes (`pressSequentially`
    /// semantics — never a fill). An EMPTY text is the documented focus-only call. Opens
    /// the refusal window when it starts.
    fn type_into(
        &self,
        selector: &str,
        text: &str,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>>;

    /// THE ENTER LEG (TS `handle.type`'s second leg): Enter on the SAME selector. It does
    /// NOT open a fresh window — the keystrokes and the Enter share one refusal window
    /// because the model sees one call.
    fn press_enter(
        &self,
        selector: &str,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>>;
}

/// The disconnect callback the registry installs on a handle.
pub type DisconnectListener = std::sync::Arc<dyn Fn() + Send + Sync>;

/// The pool's idle-close granularity, spelled once (TS `playwright.ts:120-121`).
pub const DEFAULT_IDLE_TIMEOUT: Duration = Duration::from_secs(60);
