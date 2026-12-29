//! The `screenshot` tool door: argument validation, both capture arms (one-shot render and
//! the live `browserId` capture), the band-capture wrapper over the engine session, and the
//! media tail. The production [`BrowserHost`] is NOT here: W4b wired
//! [`crate::tools::browser::hosts`] (`SessionBrowserHost` per session + the
//! `BrowserHostMap` no-session bucket), and the pool-only `ChromiumHost` this file used to
//! carry was removed with them (T28/W14a).
//!
//! TypeScript origins
//! ------------------
//!   * `src/engine/tools/browser/index.ts` `createScreenshotTool` (`:561-945`) — the body:
//!     exclusivity, the bounded reads, the `browserId` refusals, the source resolution, the
//!     target clamp and the `toolMedia('', attachments)` tail;
//!   * `src/engine/tools/browser/fit.ts` — the ladder, ported in [`crate::tools::fit`];
//!   * `src/engine/tools/browser/media.ts` `attachmentFor` (`:91-108`) — the attachment tail;
//!   * `src/engine/tools/browser/playwright.ts` — the band capture + fallback (`:1643-1778`),
//!     the settlement waits (`:1484-1592`, engine-side in this port), and the header readers
//!     (`:295-343`, ported in [`crate::tools::fit`]);
//!   * `src/engine/tools/browser/instances.ts:773-815` — the live `browserId` capture arm;
//!   * `src/server/harnesses/browser.ts:111-115` — the unconfigured hint (adapted to the Rust
//!     env surface below).
//!
//! THE TOOL IS A SENSOR: the image IS the result — empty content, attachments only. The
//! envelope is the `__toolMedia` brand the dispatch gate (`result::tool_media_cap_refusal`)
//! validates against the download profile before the outcome may commit; the ladder's target
//! is clamped at the same profile, so a fit that meets the target cannot then be refused.
//!
//! THE LIVE ARM'S SEAM (W4b, closed): [`crate::tools::browser::hosts::SessionBrowserHost`]
//! implements [`BrowserHost::instance`] as the CALLING session's primary
//! `BrowserRegistry::session`. Dispatch also supplies that registry so an explicit stable `page`
//! is resolved through `session_for_page`; the no-session bucket answers unknown-id sentences.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use futures_util::FutureExt as _;
use futures_util::future::BoxFuture;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use crate::config::BrowserOptions;
use crate::contract::{AttachmentKind, HarnessAttachment};
use crate::ports::BrowserHost;
use crate::tools::browser::capture::{
    CAPTURE_REGION_MAX_CSS_PIXELS, DEFAULT_VIEWPORT_HEIGHT, DEFAULT_VIEWPORT_WIDTH,
    FILE_EXTENSIONS, frame_selector_is_well_formed,
};
use crate::tools::browser::gate::{GatePosture, gate_page_url, normalize_page_url};
use crate::tools::browser::instances::BrowserRegistry;
use crate::tools::browser::{
    BrowserCaptureOperation, BrowserSession, CaptureSpec, CapturedImage, Clip, ColorScheme,
    DocumentSize, ElementCaptureSpec, EngineError, HostLauncher, InstanceLauncher, OpenRequest,
    PageSource, SettleRequest, ViewportSpec, WaitUntil,
};
use crate::tools::fit::{
    CaptureSink, band_geometry_matches, band_pixel_size, clamp_target, default_fit_labels,
    fit_labels_for_live, fit_labels_for_live_region_target, fit_labels_for_region_target,
    fit_labels_for_target, fit_screenshot_best_effort, read_image_dimensions,
};
use crate::tools::result::{MAX_DOWNLOAD_ATTACHMENT_BYTES, TOOL_MEDIA_BRAND};

// ---------------------------------------------------------------------------
// The bounds and defaults (§3), stated once — the schema repeats them, the body enforces them
// ---------------------------------------------------------------------------

// TS `MAX_SELECTOR_CHARS` (`index.ts:164`). The TS bound measures UTF-16 code units
// (`String.length`); a Rust `char` count is the honest mirror for the values a CSS selector
// actually carries.
pub const MAX_SELECTOR_CHARS: usize = 512;
/// TS `readBoundedNumber`'s ceiling for `maxBytes` (`Number.MAX_SAFE_INTEGER`).
pub const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;
/// The settle-delay default (TS `DEFAULT_DELAY_MS`).
pub const DEFAULT_DELAY_MS: u64 = 300;
/// The largest region component accepted by the public schema. This is the browser family's
/// viewport ceiling; a region is a crop of that current viewport, not a second document camera.
pub const REGION_MAX_CSS_PIXELS: f64 = CAPTURE_REGION_MAX_CSS_PIXELS;

// ---------------------------------------------------------------------------
// The refusal sentences — TS-verbatim (`index.ts:225-323`, `:717-891`)
// ---------------------------------------------------------------------------

const SOURCES_NONE: &str =
    "screenshot needs exactly one of \"url\", \"html\", \"file\", or \"browserId\".";
const SOURCES_MANY: &str = "screenshot accepts only one source: pass one of \"url\", \"html\", \"file\", or \"browserId\".";
const URL_INVALID: &str = "screenshot \"url\" must be an absolute http(s) URL without credentials.";
const BASEURL_WITH_URL: &str =
    "screenshot \"baseUrl\" is only accepted with \"html\"; a url is already its own base.";
const BASEURL_WITH_FILE: &str = "screenshot \"baseUrl\" is only accepted with \"html\"; a file derives its base from its own URL.";
const BASEURL_WITH_INSTANCE: &str = "screenshot \"baseUrl\" is only accepted with \"html\"; a live instance is already on its page.";
const BASEURL_INVALID: &str = "screenshot \"baseUrl\" must be an absolute http(s) URL.";
const HTML_EMPTY: &str = "screenshot \"html\" must be a non-empty HTML string.";
const FILE_EMPTY: &str =
    "screenshot \"file\" must be a path to a local .html, .htm, .xhtml, or .svg file.";
const FILE_NUL: &str = "screenshot \"file\" must not contain a NUL character.";
const VIEWPORT_SHAPE: &str = "screenshot \"viewport\" must be an object with \"width\", \"height\", and optional \"deviceScaleFactor\".";
const REGION_SHAPE: &str = "screenshot \"region\" must be an object with finite \"x\", \"y\", \"width\", and \"height\" numbers.";
const REGION_FULL_PAGE_CONFLICT: &str = "screenshot \"region\" and \"fullPage\": true are mutually exclusive; capture either the current viewport region or the full document.";
const SELECTOR_REGION_CONFLICT: &str = "screenshot \"selector\" and \"region\" are mutually exclusive; capture either an element or the current viewport region.";
const SELECTOR_FULL_PAGE_CONFLICT: &str = "screenshot \"selector\" and \"fullPage\": true are mutually exclusive; capture either an element or the full document.";
const SELECTOR_GRAMMAR: &str =
    "screenshot \"selector\" must contain non-empty, balanced CSS segments separated by \">>\".";
const SELECTOR_EMPTY: &str = "screenshot \"waitForSelector\" must be a non-empty CSS selector.";
const BROWSER_ID_SHAPE: &str = "screenshot \"browserId\" must be an instance id the browser tool reported, like \"browser-1\".";
const VIEWPORT_WITH_INSTANCE: &str = "screenshot \"viewport\" is not accepted with \"browserId\"; the instance keeps the viewport `browser` action \"start\" opened it with.";
const LOAD_ARGS_WITH_INSTANCE: &str = "screenshot \"waitUntil\" and \"colorScheme\" describe a page being loaded and are not accepted with \"browserId\"; the instance is already on its page.";
const PAGE_WITH_ONE_SHOT: &str = "screenshot \"page\" is only accepted with \"browserId\"; a one-shot render has no live page id.";
// The host seam the builders wire (the `task_host` pattern's sentence shape): a deployment
// that configured the browser MUST reach one engine per run.
const HOST_NONE: &str = "screenshot needs this deployment's browser host, and this run has none.";
const CANCELLED: &str = "screenshot was cancelled.";

/// The extension list the refusal sentences quote, built from the engine's own list so a new
/// extension cannot be accepted by the check but omitted from the sentence that teaches it
/// (TS `LOCAL_DOCUMENT_EXTENSION_TEXT`, `index.ts:186`).
fn local_document_extension_text() -> String {
    let mut parts = FILE_EXTENSIONS.iter();
    let last = FILE_EXTENSIONS.len() - 1;
    let joined: Vec<String> = parts
        .by_ref()
        .take(last)
        .map(|extension| format!(".{extension}"))
        .collect();

    format!("{}, or .{}", joined.join(", "), FILE_EXTENSIONS[last])
}

fn file_extension_sentence() -> String {
    format!(
        "screenshot \"file\" must end in {}.",
        local_document_extension_text()
    )
}

// One sentence per refusal class, each naming the argument and the bound (TS
// `readBoundedNumber`/`readEnum`/`readBoolean`, `index.ts:229-277`).
fn number_sentence(name: &str, minimum: u64, maximum: u64) -> String {
    format!("screenshot \"{name}\" must be a number between {minimum} and {maximum}.")
}

fn whole_number_sentence(name: &str) -> String {
    format!("screenshot \"{name}\" must be a whole number.")
}

fn range_sentence(name: &str, minimum: u64, maximum: u64, received: &str) -> String {
    format!("screenshot \"{name}\" must be between {minimum} and {maximum}; received {received}.")
}

fn enum_sentence(name: &str, cases: &[&str]) -> String {
    format!(
        "screenshot \"{name}\" must be one of: {}.",
        cases.join(", ")
    )
}

fn boolean_sentence(name: &str) -> String {
    format!("screenshot \"{name}\" must be true or false.")
}

fn selector_long_sentence() -> String {
    format!("screenshot \"waitForSelector\" must be at most {MAX_SELECTOR_CHARS} characters.")
}

// ---------------------------------------------------------------------------
// The availability hints (TS `harnesses/browser.ts:111-115`, `:226-227`, adapted to the Rust
// env surface: no `playwright` package, no `yarn playwright install` — an external
// Chromium/Chrome binary)
// ---------------------------------------------------------------------------

/// The row's hint AND dispatch refusal for a synthetic no-browser-posture caller — the same
/// A4 discipline the web pair keeps: the listed row and the call answer one story.
pub const BROWSER_UNCONFIGURED_HINT: &str = "Browser tools have no browser posture on this server. Set HARNESS_BROWSER_EXECUTABLE or HARNESS_BROWSER_ENDPOINT (or provide chromium/google-chrome on PATH) and restart the harness server.";

/// The enabled row's hint (the TS `BROWSER_LOCAL_UNVERIFIED_HINT` shape, adapted): startup
/// launches no browser to confirm one can start, so the first call is where a missing binary
/// reports itself.
pub const BROWSER_ENABLED_HINT: &str = "Browser tools are enabled here, but startup does not launch a browser to confirm one can start; the first screenshot call is where a missing Chromium/Chrome binary reports itself.";

// ---------------------------------------------------------------------------
// The band capturer — the engine session behind the ladder's [`CaptureSink`]
// ---------------------------------------------------------------------------

/// A band capturer can borrow a test session or own the production session. Only the owned form can
/// schedule asynchronous restoration after its caller drops the fit future. Borrowed `new` sessions
/// are normal-completion-only: callers must drive the capture future to completion; dropping it does
/// not claim asynchronous cleanup for a borrowed session.
#[derive(Clone)]
enum BandSession<'a> {
    Borrowed(&'a dyn BrowserSession),
    Owned(Arc<dyn BrowserSession>),
}

impl<'a> BandSession<'a> {
    fn get(&self) -> &dyn BrowserSession {
        match self {
            Self::Borrowed(session) => *session,
            Self::Owned(session) => session.as_ref(),
        }
    }
}

/// Owns the original complete viewport across a band fallback. Normal errors await restoration;
/// caller drop spawns a bounded owned retry and reacquires the entry operation before resizing.
/// The generation token makes an older capture yield to a newer user resize even when the resize
/// wins the operation-lock race before this cleanup starts.
struct BandViewportRestore<'a> {
    session: BandSession<'a>,
    viewport: ViewportSpec,
    operation: Option<BrowserCaptureOperation>,
    generation: Option<u64>,
    armed: bool,
}

impl<'a> BandViewportRestore<'a> {
    fn new(session: BandSession<'a>, viewport: ViewportSpec) -> Self {
        let operation = session.get().live_capture_operation();
        let generation = operation
            .as_ref()
            .and_then(BrowserCaptureOperation::generation);
        Self {
            session,
            viewport,
            operation,
            generation,
            armed: true,
        }
    }

    async fn restore(&mut self) -> Result<(), EngineError> {
        let restore = self
            .session
            .get()
            .set_viewport(self.viewport.width, self.viewport.height);
        let result = if let Some(operation) = self.operation.clone() {
            if operation.is_current_operation() {
                if !operation.generation_is_current(self.generation) {
                    self.armed = false;
                    return Ok(());
                }
                operation.scope(restore).await
            } else {
                let _operation_guard = operation.lock_owned().await;
                if !operation.generation_is_current(self.generation) {
                    self.armed = false;
                    return Ok(());
                }
                operation.scope(restore).await
            }
        } else {
            restore.await
        };
        if result.is_ok() {
            self.armed = false;
        }
        result
    }
}

impl Drop for BandViewportRestore<'_> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let BandSession::Owned(session) = self.session.clone() else {
            // Borrowed test/custom sessions retain the explicit normal-path restore above and cannot
            // outlive their borrow for asynchronous cleanup. Production constructors own an Arc.
            return;
        };
        let operation = self.operation.clone();
        let generation = self.generation;
        let viewport = self.viewport;
        tokio::spawn(async move {
            // The bound covers lock acquisition and CDP resize. The generation check happens only
            // after the entry guard is acquired, so a newer resize cannot be overwritten by this
            // older capture's delayed restoration.
            let _ = tokio::time::timeout(Duration::from_secs(5), async move {
                if let Some(operation) = operation {
                    let _operation_guard = operation.lock_owned().await;
                    if !operation.generation_is_current(generation) {
                        return Ok(());
                    }
                    let restore = session.set_viewport(viewport.width, viewport.height);
                    operation.scope(restore).await
                } else {
                    session.set_viewport(viewport.width, viewport.height).await
                }
            })
            .await;
        });
    }
}

/// One open session + the request's geometry, bound to the fitter's rung callback (TS
/// `createPageCapturer`, playwright.ts:1598-1782): the band PRIMARY is the document-relative
/// clip with `fullPage` (verified against the image's own header, ±1 px), the FALLBACK
/// resizes the viewport to the band, scrolls to its y, and captures the plain viewport.
pub struct BandCapturer<'a> {
    session: BandSession<'a>,
    /// The CONTEXT geometry: the DPR the `device` rung renders at, and the viewport PUT BACK
    /// after the fallback resizes it.
    viewport: ViewportSpec,
    /// The request's `fullPage`: untiled rungs capture the whole document when true.
    full_page: bool,
    /// The ladder's fit-failure sentence — the fallback's geometry verdict throws it, and a
    /// pass-through of it must not be re-wrapped.
    fit_failure: String,
}

impl<'a> BandCapturer<'a> {
    /// Bind one borrowed session for NORMAL-COMPLETION-ONLY use. The capture future must be
    /// awaited to completion so `restore` can run; dropping it does not schedule async cleanup for
    /// a borrowed session. Production cancellation-safe callers use [`BandCapturer::new_owned`].
    /// `fit_failure` is [`FitLabels::fit_failure`] of the labels the caller drives the ladder with.
    #[must_use]
    pub fn new(
        session: &'a dyn BrowserSession,
        viewport: ViewportSpec,
        full_page: bool,
        fit_failure: String,
    ) -> Self {
        Self {
            session: BandSession::Borrowed(session),
            viewport,
            full_page,
            fit_failure,
        }
    }

    /// Bind an owned production session so caller-drop cleanup can outlive the fit future.
    #[must_use]
    pub fn new_owned(
        session: Arc<dyn BrowserSession>,
        viewport: ViewportSpec,
        full_page: bool,
        fit_failure: String,
    ) -> Self {
        Self {
            session: BandSession::Owned(session),
            viewport,
            full_page,
            fit_failure,
        }
    }
}

impl CaptureSink for BandCapturer<'_> {
    fn capture(&self, spec: &CaptureSpec) -> BoxFuture<'_, Result<CapturedImage, EngineError>> {
        // The spec fields are COPIED OUT of the borrow: the boxed future may only capture
        // `self` and owned data (the engine's own `capture` documents the same rule).
        let kind = spec.kind;
        let scale = spec.scale;
        let quality = spec.quality;
        let clip = spec.clip;

        async move {
            // AN UNTILED RUNG has no band to verify: the request decides between the viewport
            // and the whole document, and the byte ladder is the promise (playwright.ts:1695).
            let Some(clip) = clip else {
                let spec = CaptureSpec {
                    kind,
                    scale,
                    quality,
                    clip: None,
                    full_page: self.full_page,
                };

                return self.session.get().capture(&spec).await;
            };

            // The pixels THIS rung promised (band size × the rung's effective scale).
            let expected = band_pixel_size(&clip, scale, self.viewport.device_scale_factor);

            // Why the primary's outcome is MEASURED rather than trusted: an accepted `clip`
            // can come back with another image's geometry, and the header readers catch a
            // viewport-clamped scrap or a whole-document duplicate (playwright.ts:1710-1736).
            let band = CaptureSpec {
                kind,
                scale,
                quality,
                clip: Some(clip),
                full_page: true,
            };

            // THE DETAIL the fallback reports when the primary did not produce the band: the
            // match answers it (or returns early on a match), so every path that reaches the
            // fallback has one.
            let primary_detail: Option<String> = match self.session.get().capture(&band).await {
                Ok(image) => {
                    if band_geometry_matches(&image, expected) {
                        return Ok(image);
                    }

                    let actual = read_image_dimensions(&image.data);

                    Some(format!(
                        "the clipped capture answered {} for a {}x{} band",
                        actual.map_or_else(
                            || "unreadable geometry".to_owned(),
                            |dimensions| format!("{}x{}", dimensions.width, dimensions.height)
                        ),
                        expected.width,
                        expected.height
                    ))
                }
                Err(error) => Some(error.0),
            };

            // THE FALLBACK BAND METHOD (playwright.ts:1738-1763): resize the viewport to the
            // band, scroll to its `y`, capture the viewport with NEITHER clip NOR fullPage.
            // The guard owns the COMPLETE original geometry, including width/height as well as DPR.
            let mut restore = BandViewportRestore::new(self.session.clone(), self.viewport);
            let result: Result<CapturedImage, EngineError> = async {
                self.session
                    .get()
                    .set_viewport(clip.width as u32, clip.height as u32)
                    .await?;
                self.session.get().scroll_to(0.0, clip.y).await?;

                let view = CaptureSpec {
                    kind,
                    scale,
                    quality,
                    clip: None,
                    full_page: false,
                };
                let image = self.session.get().capture(&view).await?;

                // THE BAND OR NOTHING: a fallback that cannot produce the promised geometry
                // is a fit failure, reported with the fitter's own remedy sentence.
                if !band_geometry_matches(&image, expected) {
                    return Err(EngineError::new(self.fit_failure.clone()));
                }

                Ok(image)
            }
            .await;

            // THE RESTORE (playwright.ts:1776-1778): the viewport goes back because the same
            // page stays open for every later rung. THE SCROLL POSITION IS NOT RESTORED — TS
            // never restores it either (`setViewportSize` is the only call in the `finally`);
            // that is known TS behavior, mirrored deliberately, not an oversight here.
            let restore_result = restore.restore().await;

            match (result, restore_result) {
                (Ok(image), Ok(())) => Ok(image),
                (Ok(_), Err(error)) => Err(error),
                (Err(error), _) => {
                    // The fit failure above is already the right sentence; pass it through
                    // rather than re-wrapping it (playwright.ts:1764-1775). A failed restoration
                    // remains armed and schedules its bounded retry from Drop.
                    if error.0 == self.fit_failure {
                        Err(error)
                    } else {
                        // The FIRST method's failure is the informative one.
                        Err(EngineError::new(primary_detail.unwrap_or(error.0)))
                    }
                }
            }
        }
        .boxed()
    }
}

// ---------------------------------------------------------------------------
// The viewport-region capturer
// ---------------------------------------------------------------------------

/// One open session bound to a CURRENT-VIEWPORT-relative crop. Unlike [`BandCapturer`], this
/// sink never turns a rung into a document-relative band: every encoding rung keeps the caller's
/// rectangle and asks Chromium for a non-full-page clipped capture. In particular it never calls
/// `set_viewport` or `scroll_to`, so a region observation does not move the live page's camera.
pub struct RegionCapturer<'a> {
    session: &'a dyn BrowserSession,
    /// CSS-pixel clip rectangle; `with_scroll_offset` has translated its origin to the document.
    region: Clip,
}

impl<'a> RegionCapturer<'a> {
    /// Bind one session and its viewport-relative region at the document origin. A fresh one-shot
    /// page starts here; the live-arm integration supplies the current scroll offset explicitly.
    #[must_use]
    pub fn new(session: &'a dyn BrowserSession, region: Clip) -> Self {
        Self::with_scroll_offset(session, region, 0.0, 0.0)
    }

    /// Bind a region after translating its viewport-relative origin into CDP's page-relative
    /// clip coordinates. This is the browser-core seam: pass `window.scrollX/scrollY` here without
    /// moving the page. The default [`RegionCapturer::new`] keeps the fresh-page case at zero.
    #[must_use]
    pub fn with_scroll_offset(
        session: &'a dyn BrowserSession,
        region: Clip,
        scroll_x: f64,
        scroll_y: f64,
    ) -> Self {
        Self {
            session,
            region: Clip {
                x: region.x + scroll_x,
                y: region.y + scroll_y,
                width: region.width,
                height: region.height,
            },
        }
    }
}

impl CaptureSink for RegionCapturer<'_> {
    fn capture(&self, spec: &CaptureSpec) -> BoxFuture<'_, Result<CapturedImage, EngineError>> {
        // Copy the rung out of the borrow; only the owned rectangle and the session survive in
        // the boxed future. The fitter supplies no band clip for a non-full-page request, and the
        // region is authoritative even if a custom caller supplies one.
        let kind = spec.kind;
        let scale = spec.scale;
        let quality = spec.quality;
        let region = self.region;

        async move {
            // [`RegionCapturer::with_scroll_offset`] has already translated the viewport-relative
            // rectangle into CDP's page-relative clip coordinates. `run_one_shot` and `run_live`
            // supply the selected page's current origin once before the ladder. No fallback
            // resize/scroll is allowed here: doing either would change the meaning of a
            // current-viewport region.
            self.session
                .capture(&CaptureSpec {
                    kind,
                    scale,
                    quality,
                    clip: Some(region),
                    full_page: false,
                })
                .await
        }
        .boxed()
    }
}

/// One open session bound to a strict element selector. Every encoding rung constructs a fresh
/// [`ElementCaptureSpec`]; no rung can accidentally degrade to the viewport `capture` method.
pub struct ElementCapturer<'a> {
    session: &'a dyn BrowserSession,
    selector: String,
    /// One deadline shared by every encoding rung of a one-shot element request.
    deadline: Option<tokio::time::Instant>,
    timeout_ms: u64,
}

impl<'a> ElementCapturer<'a> {
    #[must_use]
    pub fn new(session: &'a dyn BrowserSession, selector: String) -> Self {
        Self {
            session,
            selector,
            deadline: None,
            timeout_ms: 0,
        }
    }

    /// Bind the caller's capture budget across the complete single-image rung ladder.
    #[must_use]
    pub fn with_timeout(
        session: &'a dyn BrowserSession,
        selector: String,
        timeout_ms: u64,
    ) -> Self {
        Self {
            session,
            selector,
            deadline: Some(tokio::time::Instant::now() + Duration::from_millis(timeout_ms)),
            timeout_ms,
        }
    }
}

impl CaptureSink for ElementCapturer<'_> {
    fn capture(&self, spec: &CaptureSpec) -> BoxFuture<'_, Result<CapturedImage, EngineError>> {
        let kind = spec.kind;
        let scale = spec.scale;
        let quality = spec.quality;
        let selector = self.selector.clone();
        let error_selector = selector.clone();
        let deadline = self.deadline;
        let timeout_ms = self.timeout_ms;

        async move {
            let capture = self.session.capture_element(&ElementCaptureSpec {
                selector,
                kind,
                scale,
                quality,
            });
            if let Some(deadline) = deadline {
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() {
                    return Err(EngineError::new(format!(
                        "screenshot element capture for {error_selector:?} timed out after {timeout_ms} ms."
                    )));
                }
                tokio::time::timeout(remaining, capture)
                    .await
                    .map_err(|_| {
                        EngineError::new(format!(
                            "screenshot element capture for {error_selector:?} timed out after {timeout_ms} ms."
                        ))
                    })?
            } else {
                capture.await
            }
        }
        .boxed()
    }
}

/// Select the capture mechanics for one validated request without changing the fit ladder's
/// public contract. Region and element requests stay in the single-image, non-full-page ladder
/// branch; only ordinary full-page requests use band tiling.
enum ScreenshotCapturer<'a> {
    Band(BandCapturer<'a>),
    Region(RegionCapturer<'a>),
    Element(ElementCapturer<'a>),
}

impl CaptureSink for ScreenshotCapturer<'_> {
    fn capture(&self, spec: &CaptureSpec) -> BoxFuture<'_, Result<CapturedImage, EngineError>> {
        match self {
            Self::Band(capturer) => capturer.capture(spec),
            Self::Region(capturer) => capturer.capture(spec),
            Self::Element(capturer) => capturer.capture(spec),
        }
    }
}

// ---------------------------------------------------------------------------
// The media tail (media.ts:91-108)
// ---------------------------------------------------------------------------

// The attachment file extension. `image/jpeg` keeps the `jpeg` spelling rather than `jpg` so
// the name and the MIME the model reads agree character for character.
fn extension_for(mime: &str) -> &'static str {
    if mime == "image/png" { "png" } else { "jpeg" }
}

// One fitted image -> one validated attachment: `shot-N` ids, `[Image N]` markers,
// `screenshot.png` first then `screenshot-2.png`…, the DECODED byte length as `size`, and the
// canonical base64 of the same bytes as `data`.
fn attachment_for(image: &CapturedImage, index: usize) -> HarnessAttachment {
    let at = index + 1;
    let extension = extension_for(image.mime);

    HarnessAttachment {
        id: format!("shot-{at}"),
        kind: AttachmentKind::Image,
        marker: format!("[Image {at}]"),
        name: if index == 0 {
            format!("screenshot.{extension}")
        } else {
            format!("screenshot-{at}.{extension}")
        },
        mime: image.mime.to_owned(),
        size: image.data.len() as u64,
        data: BASE64.encode(&image.data),
    }
}

// `toolMedia('', attachments)` (index.ts:942): the image IS the result — empty content, one
// attachment per fitted image, and nothing else. A target miss adds the sibling qualityReduced
// marker; the dispatch gate still validates every attachment against the download profile.
fn media_envelope(images: &[CapturedImage], quality_reduced: bool) -> Value {
    let mut envelope = json!({
        TOOL_MEDIA_BRAND: images
            .iter()
            .enumerate()
            .map(|(index, image)| attachment_for(image, index))
            .collect::<Vec<HarnessAttachment>>(),
        "content": "",
    });

    if quality_reduced {
        envelope["qualityReduced"] = json!(true);
    }

    envelope
}

// ---------------------------------------------------------------------------
// The argument reads
// ---------------------------------------------------------------------------

// TS `readBoundedNumber` (`index.ts:229-254`), INTEGER half: absent is the fallback; a
// non-number (or a JS `NaN`/`Infinity`, which serde_json never produces) is the number
// sentence; a JSON number that answers as neither i64 nor u64 is not whole; out of range
// names both bounds AND the received figure, printed the way JS prints an integer.
fn read_bounded_integer(
    value: Option<&Value>,
    name: &str,
    minimum: u64,
    maximum: u64,
    fallback: u64,
) -> Result<u64, String> {
    let Some(value) = value else {
        return Ok(fallback);
    };

    let Some(parsed) = value.as_f64() else {
        return Err(number_sentence(name, minimum, maximum));
    };

    if !parsed.is_finite() {
        return Err(number_sentence(name, minimum, maximum));
    }

    // `Number.isInteger`: a JSON number that answers as i64/u64 is whole.
    if let Some(whole) = value.as_i64() {
        return bounded_whole(name, minimum, maximum, whole as i128);
    }

    if let Some(whole) = value.as_u64() {
        return bounded_whole(name, minimum, maximum, whole as i128);
    }

    Err(whole_number_sentence(name))
}

// The range verdict of the integer read, in i128 so a value past u64::MAX still quotes
// itself instead of wrapping.
fn bounded_whole(name: &str, minimum: u64, maximum: u64, whole: i128) -> Result<u64, String> {
    if whole < 0 {
        return Err(range_sentence(name, minimum, maximum, &whole.to_string()));
    }

    let parsed = whole as u64;

    if parsed < minimum || parsed > maximum {
        return Err(range_sentence(name, minimum, maximum, &whole.to_string()));
    }

    Ok(parsed)
}

// The FLOAT half of `readBoundedNumber` (`deviceScaleFactor` is `integer: false`): the same
// sentences, the range verdict on the f64, and the received figure printed the way JS prints
// a number (`2.5` stays `2.5`, `3.0` prints `3`).
fn read_bounded_factor(
    value: Option<&Value>,
    name: &str,
    minimum: f64,
    maximum: f64,
    fallback: f64,
) -> Result<f64, String> {
    let Some(value) = value else {
        return Ok(fallback);
    };

    let Some(parsed) = value.as_f64() else {
        return Err(number_sentence(name, minimum as u64, maximum as u64));
    };

    if !parsed.is_finite() {
        return Err(number_sentence(name, minimum as u64, maximum as u64));
    }

    if parsed < minimum || parsed > maximum {
        return Err(range_sentence(
            name,
            minimum as u64,
            maximum as u64,
            &format!("{parsed}"),
        ));
    }

    Ok(parsed)
}

// TS `readEnum` (`index.ts:256-269`): absent is the CALLER's fallback (the `?`-unwrapped
// default at each call site); a present value must be one of the cases.
fn read_enum(value: Option<&Value>, name: &str, cases: &[&str]) -> Result<Option<String>, String> {
    match value {
        None => Ok(None),
        Some(Value::String(text)) if cases.contains(&text.as_str()) => Ok(Some(text.clone())),
        _ => Err(enum_sentence(name, cases)),
    }
}

// TS `readBoolean` (`index.ts:271-277`).
fn read_boolean(value: Option<&Value>, name: &str, fallback: bool) -> Result<bool, String> {
    match value {
        None => Ok(fallback),
        Some(Value::Bool(flag)) => Ok(*flag),
        _ => Err(boolean_sentence(name)),
    }
}

// TS `readViewport` (`index.ts:282-323`): absent is the default; anything that is not an
// object is the shape sentence; each field goes through the bounded read with its own name.
fn read_viewport(value: Option<&Value>) -> Result<ViewportSpec, String> {
    let Some(value) = value else {
        return Ok(ViewportSpec::default());
    };

    let Some(object) = value.as_object() else {
        return Err(VIEWPORT_SHAPE.to_owned());
    };

    Ok(ViewportSpec {
        width: read_bounded_integer(
            object.get("width"),
            "viewport.width",
            crate::tools::browser::capture::VIEWPORT_WIDTH_MIN as u64,
            crate::tools::browser::capture::VIEWPORT_WIDTH_MAX as u64,
            DEFAULT_VIEWPORT_WIDTH as u64,
        )? as u32,
        height: read_bounded_integer(
            object.get("height"),
            "viewport.height",
            crate::tools::browser::capture::VIEWPORT_HEIGHT_MIN as u64,
            crate::tools::browser::capture::VIEWPORT_HEIGHT_MAX as u64,
            DEFAULT_VIEWPORT_HEIGHT as u64,
        )? as u32,
        device_scale_factor: read_bounded_factor(
            object.get("deviceScaleFactor"),
            "viewport.deviceScaleFactor",
            crate::tools::browser::capture::DEVICE_SCALE_FACTOR_MIN,
            crate::tools::browser::capture::DEVICE_SCALE_FACTOR_MAX,
            crate::tools::browser::capture::DEFAULT_DEVICE_SCALE_FACTOR,
        )?,
    })
}

// `screenshot.region` is the browser-side counterpart of `userView.region`: four finite CSS-pixel
// numbers, with non-negative origins and strictly positive extents. The schema repeats the same
// bounds; this body read also covers direct callers that bypass catalogue validation.
fn read_region(value: Option<&Value>) -> Result<Option<Clip>, String> {
    let Some(value) = value else {
        return Ok(None);
    };

    let Some(object) = value.as_object() else {
        return Err(REGION_SHAPE.to_owned());
    };

    for field in ["x", "y", "width", "height"] {
        if !object.contains_key(field) {
            return Err(REGION_SHAPE.to_owned());
        }
    }

    let component = |field: &str, positive: bool| -> Result<f64, String> {
        let sentence = || {
            if positive {
                format!(
                    "screenshot \"region.{field}\" must be a finite number greater than 0 and at most {REGION_MAX_CSS_PIXELS}."
                )
            } else {
                format!(
                    "screenshot \"region.{field}\" must be a finite number between 0 and {REGION_MAX_CSS_PIXELS}."
                )
            }
        };
        let Some(parsed) = object.get(field).and_then(Value::as_f64) else {
            return Err(sentence());
        };

        if !parsed.is_finite()
            || parsed < 0.0
            || parsed > REGION_MAX_CSS_PIXELS
            || (positive && parsed <= 0.0)
        {
            return Err(sentence());
        }

        Ok(parsed)
    };

    Ok(Some(Clip {
        x: component("x", false)?,
        y: component("y", false)?,
        width: component("width", true)?,
        height: component("height", true)?,
    }))
}

// The top-level element selector shares the family's trimmed 512-character CSS reader. The
// lexical frame check rejects empty `>>` segments and unterminated strings/brackets before the
// engine; Chromium remains the CSS syntax authority during strict resolution.
fn read_element_selector(value: Option<&Value>) -> Result<Option<String>, String> {
    let Some(value) = value else {
        return Ok(None);
    };
    let selector = crate::tools::surface::read_selector("screenshot", Some(value), "selector")?;
    if !frame_selector_is_well_formed(&selector) {
        return Err(SELECTOR_GRAMMAR.to_owned());
    }
    Ok(Some(selector))
}

// The `browser-N` id grammar (TS `BROWSER_ID_EXPRESSION`): the prefix plus at least one
// digit, nothing else.
fn is_browser_id(value: &str) -> bool {
    let Some(rest) = value.strip_prefix("browser-") else {
        return false;
    };

    !rest.is_empty() && rest.bytes().all(|byte| byte.is_ascii_digit())
}

// ---------------------------------------------------------------------------
// The body
// ---------------------------------------------------------------------------

/// One validated call, resolved into the arm it runs.
enum Parsed {
    /// The one-shot render: a fresh session over the source.
    OneShot {
        source: PageSource,
        viewport: ViewportSpec,
        wait_until: WaitUntil,
        color_scheme: ColorScheme,
        timeout_ms: u64,
        wait_for_selector: Option<String>,
        delay_ms: u64,
        full_page: bool,
        region: Option<Clip>,
        selector: Option<String>,
        max_bytes: u64,
    },
    /// The live `browserId` capture: the instance's own page, no navigation. `timeout_ms` is the
    /// single public deadline for this arm; it is not the instance's launch timeout.
    Live {
        id: String,
        page: Option<String>,
        timeout_ms: u64,
        wait_for_selector: Option<String>,
        delay_ms: u64,
        full_page: bool,
        region: Option<Clip>,
        selector: Option<String>,
        max_bytes: u64,
    },
}

// TS `readLocalFileSource` (`index.ts:1294-1318`) with the `screenshot` label: empty, NUL and
// extension checks BEFORE anything touches the filesystem, then the cwd-relative resolution
// (`resolveFileSource`, playwright.ts:444-465). The engine owns the readability preflight and
// the `file://` spelling; the door owns the argument policy.
fn read_local_file_source(value: &str, cwd: &Path) -> Result<PathBuf, String> {
    if value.is_empty() {
        return Err(FILE_EMPTY.to_owned());
    }

    if value.contains('\0') {
        return Err(FILE_NUL.to_owned());
    }

    let lower = value.to_lowercase();

    if !FILE_EXTENSIONS
        .iter()
        .any(|extension| lower.ends_with(&format!(".{extension}")))
    {
        return Err(file_extension_sentence());
    }

    // cwd-relative or absolute (TS `path.resolve(cwd, value)`); `..` segments survive as the
    // engine's `file_url_of` encodes them, matching the TS `pathToFileURL` behavior.
    let path = PathBuf::from(value);

    Ok(if path.is_absolute() {
        path
    } else {
        cwd.join(path)
    })
}

// The exclusivity count (TS `index.ts:710-725`): `browserId` IS a source. A JSON `null`
// counts as PRESENT exactly as TS's `!== undefined` counts it — the body's own reads then
// refuse the shape with their own sentences.
fn source_count(object: &serde_json::Map<String, Value>) -> usize {
    ["url", "html", "file", "browserId"]
        .iter()
        .filter(|key| object.contains_key(**key))
        .count()
}

// Parse and resolve EVERYTHING about one call: the argument policy, the source resolution
// (including the top-level URL gate, which may resolve a name), and the arm selection. The
// arm-specific engine work runs after, inside the caller's cancellation select.
async fn parse(browser: &BrowserOptions, arguments: &Value, cwd: &Path) -> Result<Parsed, String> {
    // A non-object argument reaches the body only as the empty object (the dispatch gate
    // refuses other shapes first); TS's `execute` maps the same input to `{}`.
    let empty = serde_json::Map::new();
    let object = match arguments {
        Value::Object(object) => object,
        _ => &empty,
    };

    let url = object.get("url");
    let html = object.get("html");
    let file = object.get("file");
    let browser_id = object.get("browserId");
    let page = crate::tools::surface::read_page_id("screenshot", object.get("page"))?;
    if browser_id.is_none() && page.is_some() {
        return Err(PAGE_WITH_ONE_SHOT.to_owned());
    }

    let sources = source_count(object);

    if sources == 0 {
        return Err(SOURCES_NONE.to_owned());
    }

    if sources > 1 {
        return Err(SOURCES_MANY.to_owned());
    }

    // The shared reads run BEFORE the arm split, exactly as TS orders them: a bad `delayMs`
    // is refused even on the `browserId` arm (the argument is still read there).
    let viewport = read_viewport(object.get("viewport"))?;
    let full_page = read_boolean(object.get("fullPage"), "fullPage", false)?;
    let region = read_region(object.get("region"))?;
    let selector = read_element_selector(object.get("selector"))?;

    // Element, viewport-region, and full-document captures have distinct coordinate systems.
    // `fullPage:false` is harmless with selector and deliberately follows the element path.
    if selector.is_some() && region.is_some() {
        return Err(SELECTOR_REGION_CONFLICT.to_owned());
    }
    if selector.is_some() && full_page {
        return Err(SELECTOR_FULL_PAGE_CONFLICT.to_owned());
    }

    // A region is always a crop of the CURRENT viewport. It must never silently become a
    // full-document request when the caller also asks for `fullPage`.
    if region.is_some() && full_page {
        return Err(REGION_FULL_PAGE_CONFLICT.to_owned());
    }

    let wait_until = read_enum(
        object.get("waitUntil"),
        "waitUntil",
        &["load", "domcontentloaded", "networkidle"],
    )?
    .unwrap_or_else(|| "load".to_owned());
    let color_scheme = read_enum(object.get("colorScheme"), "colorScheme", &["light", "dark"])?
        .unwrap_or_else(|| "light".to_owned());
    let delay_ms = read_bounded_integer(
        object.get("delayMs"),
        "delayMs",
        0,
        10_000,
        DEFAULT_DELAY_MS,
    )?;
    let timeout_ms = read_bounded_integer(
        object.get("timeoutMs"),
        "timeoutMs",
        crate::tools::browser::capture::TIMEOUT_MS_MIN,
        crate::tools::browser::capture::TIMEOUT_MS_MAX,
        crate::tools::browser::capture::DEFAULT_TIMEOUT_MS,
    )?;
    // A target of 0 means "no tool target": the profile ceiling still applies (`clampTarget`),
    // so 0 is a request for the harness default, not for a zero-byte image.
    let max_bytes =
        read_bounded_integer(object.get("maxBytes"), "maxBytes", 0, MAX_SAFE_INTEGER, 0)?;

    let mut wait_for_selector: Option<String> = None;

    if let Some(value) = object.get("waitForSelector") {
        let Some(text) = value.as_str() else {
            return Err(SELECTOR_EMPTY.to_owned());
        };

        let trimmed = text.trim();

        if trimmed.is_empty() {
            return Err(SELECTOR_EMPTY.to_owned());
        }

        if trimmed.chars().count() > MAX_SELECTOR_CHARS {
            return Err(selector_long_sentence());
        }

        wait_for_selector = Some(trimmed.to_owned());
    }

    // A live instance IS a source: the id replaces the render source, and the arguments that
    // describe HOW a page should be rendered have nothing to describe (TS `:759-796`).
    if let Some(browser_id) = browser_id {
        let Some(id) = browser_id.as_str().filter(|id| is_browser_id(id)) else {
            return Err(BROWSER_ID_SHAPE.to_owned());
        };

        if object.contains_key("baseUrl") {
            return Err(BASEURL_WITH_INSTANCE.to_owned());
        }

        if object.contains_key("viewport") {
            return Err(VIEWPORT_WITH_INSTANCE.to_owned());
        }

        if object.contains_key("waitUntil") || object.contains_key("colorScheme") {
            return Err(LOAD_ARGS_WITH_INSTANCE.to_owned());
        }

        return Ok(Parsed::Live {
            id: id.to_owned(),
            page,
            timeout_ms,
            wait_for_selector,
            delay_ms,
            full_page,
            region,
            selector,
            max_bytes,
        });
    }

    let wait_until = WaitUntil::parse(&wait_until)
        .ok_or_else(|| enum_sentence("waitUntil", &["load", "domcontentloaded", "networkidle"]))?;
    let color_scheme = match color_scheme.as_str() {
        "light" => ColorScheme::Light,
        _ => ColorScheme::Dark,
    };

    // The posture the TOP-LEVEL url gate runs under — the same one the engine's own pages
    // get (TS `createAddressResolver(configuration)` + `configuration.allowPrivateHosts`).
    let posture = GatePosture {
        allow_private_hosts: browser.allow_private_hosts,
        allowed_hosts: browser.allowed_hosts.clone(),
        resolver: crate::tools::ssrf::Resolver::default(),
    };

    let source = if let Some(url) = url {
        let raw = url.as_str().ok_or(URL_INVALID)?;
        // A file URL is a local source, not an HTTP URL to be weakened through the generic
        // gate. Normalize it first so `PageSource::File` carries the directory grant.
        let file_path = crate::tools::browser_tool::file_url_path(raw);
        let normalized = if file_path.is_some() {
            None
        } else {
            // `fetchableUrl` owns the HTTP(S) SHAPE (absolute, no userinfo, at most 2,048
            // characters). Invalid file URLs and HTTP credentials take this same refusal.
            Some(normalize_page_url(raw).ok_or(URL_INVALID)?)
        };

        if object.contains_key("baseUrl") {
            return Err(BASEURL_WITH_URL.to_owned());
        }

        match (file_path, normalized) {
            (Some(path), _) => PageSource::File(read_local_file_source(&path, cwd)?),
            (None, Some(normalized)) => {
                // §6 still applies to every HTTP(S) top-level URL before a browser is paid for.
                PageSource::Url(
                    gate_page_url(&normalized, "screenshot", &posture)
                        .await
                        .map_err(|error| error.0)?,
                )
            }
            (None, None) => return Err(URL_INVALID.to_owned()),
        }
    } else if let Some(html) = html {
        // No size cap on raw HTML (§6): it is trusted host input at the same level as `read`,
        // and a document the host already holds in memory is not an amplification.
        let markup = html
            .as_str()
            .filter(|text| !text.is_empty())
            .ok_or(HTML_EMPTY)?;
        let base_url = match object.get("baseUrl") {
            None => None,
            Some(value) => {
                let raw = value.as_str().ok_or(BASEURL_INVALID)?;

                Some(normalize_page_url(raw).ok_or(BASEURL_INVALID)?.to_owned())
            }
        };

        // The `<base href>` injection is ENGINE-side (`PageSource::Html.base_url`); the door
        // only validates the shape (TS `:858-882`).
        PageSource::Html {
            html: markup.to_owned(),
            base_url,
        }
    } else {
        // The ONE local-file policy (extension, NUL, one resolution); the engine owns the
        // readability preflight and the `file://` spelling (TS `:883-891`).
        let raw = file.ok_or(FILE_EMPTY)?.as_str().ok_or(FILE_EMPTY)?;

        if object.contains_key("baseUrl") {
            return Err(BASEURL_WITH_FILE.to_owned());
        }

        PageSource::File(read_local_file_source(raw, cwd)?)
    };

    Ok(Parsed::OneShot {
        source,
        viewport,
        wait_until,
        color_scheme,
        timeout_ms,
        wait_for_selector,
        delay_ms,
        full_page,
        region,
        selector,
        max_bytes,
    })
}

/// The whole call, inside the caller's cancellation bound.
#[allow(clippy::too_many_arguments)]
async fn run_one_shot(
    host: Option<&Arc<dyn BrowserHost>>,
    browser: &BrowserOptions,
    source: PageSource,
    viewport: ViewportSpec,
    wait_until: WaitUntil,
    color_scheme: ColorScheme,
    timeout_ms: u64,
    wait_for_selector: Option<String>,
    delay_ms: u64,
    full_page: bool,
    region: Option<Clip>,
    selector: Option<String>,
    max_bytes: u64,
) -> Result<Value, String> {
    let Some(host) = host else {
        return Err(HOST_NONE.to_owned());
    };

    let request = OpenRequest {
        source,
        viewport,
        wait_until,
        // THE DELAY LIVES IN `settle`, NOT HERE: the engine consumes `delay_ms` only on the
        // session's `settle` (chromium.rs's `SettleRequest` branch); `open` never reads this
        // field, and setting it here too would double the wait the moment the engine starts
        // honouring it.
        delay_ms: 0,
        color_scheme,
        timeout_ms,
    };

    // Own the one-shot session as an Arc as well: a dropped fit future can then schedule the same
    // bounded band-viewport restoration used by live captures.
    let session: Arc<dyn BrowserSession> =
        Arc::from(host.open(&request).await.map_err(|error| error.0)?);

    // THE FINALLY (TS `:620-626`): the page, the context and the concurrency slot. The fitter
    // can throw mid-ladder, which is why the close is reached on every path; `close` is
    // best-effort (it never fails) because a capture that already failed must not be replaced
    // by a teardown error in the model's sentence.
    let outcome = async {
        session
            .settle(&SettleRequest {
                wait_for_selector,
                delay_ms,
            })
            .await
            .map_err(|error| error.0)?;

        // §5: measure the document only for a `fullPage` request. A viewport capture IS the
        // viewport by definition, and skipping the evaluation also skips a round-trip into a
        // page that could stall it.
        let element_requested = selector.is_some();
        let measured = if full_page && !element_requested {
            session.measure().await.map_err(|error| error.0)?
        } else {
            DocumentSize {
                width: u64::from(viewport.width),
                height: u64::from(viewport.height),
            }
        };

        // §7's target formula is clamped against the hard media profile. A lower target is a
        // preference, not a reason to discard every valid encoding; the profile labels remain
        // separate for the case where no attachment can be emitted at all.
        let target = clamp_target(max_bytes, browser.max_bytes, MAX_DOWNLOAD_ATTACHMENT_BYTES);
        let region_requested = region.is_some() || element_requested;
        let labels = if region_requested {
            fit_labels_for_region_target(target, MAX_DOWNLOAD_ATTACHMENT_BYTES)
        } else {
            fit_labels_for_target(target, MAX_DOWNLOAD_ATTACHMENT_BYTES)
        };
        let profile_labels = if region_requested {
            // A zero target selects the hard-profile sentence, not the per-call target remedy.
            fit_labels_for_region_target(0, MAX_DOWNLOAD_ATTACHMENT_BYTES)
        } else {
            default_fit_labels()
        };
        // Region and element requests use the single-image clipped path. Element measurement
        // owns its instant scrolling inside `capture_element`; ordinary captures retain the
        // document band/fallback mechanics. Both sinks speak the same `CaptureSink` contract.
        let sink = match region {
            Some(region) => {
                // Read the selected page's origin once, after settlement and immediately before
                // the first clipped rung. The default trait implementation keeps legacy sessions
                // at zero; Chromium reads the actual main-frame offset without moving the page.
                let (scroll_x, scroll_y) =
                    session.scroll_offset().await.map_err(|error| error.0)?;
                ScreenshotCapturer::Region(RegionCapturer::with_scroll_offset(
                    session.as_ref(),
                    region,
                    scroll_x,
                    scroll_y,
                ))
            }
            None => match selector {
                Some(selector) => ScreenshotCapturer::Element(ElementCapturer::with_timeout(
                    session.as_ref(),
                    selector,
                    timeout_ms,
                )),
                None => ScreenshotCapturer::Band(BandCapturer::new_owned(
                    Arc::clone(&session),
                    viewport,
                    full_page,
                    profile_labels.fit_failure.clone(),
                )),
            },
        };
        let fitted = fit_screenshot_best_effort(
            &sink,
            target,
            MAX_DOWNLOAD_ATTACHMENT_BYTES,
            measured.width,
            measured.height,
            full_page && !element_requested,
            &labels,
            &profile_labels,
        )
        .await?;

        Ok(media_envelope(&fitted.images, fitted.quality_reduced))
    }
    .await;

    session.close().await;

    outcome
}

/// Resolve the selected live page without changing the primary. The caller repeats this lookup
/// after acquiring the entry operation so `selectPage` cannot change the page under that lookup.
async fn resolve_live_session<L: InstanceLauncher>(
    host: Option<&Arc<dyn BrowserHost>>,
    registry: Option<&BrowserRegistry<L>>,
    id: &str,
    page: Option<&str>,
) -> Result<Arc<dyn BrowserSession>, String> {
    // The registry's own unknown-id sentence (TS `requireEntry(input.id, 'screenshot')`):
    // an id this harness never issued is a FAILURE, never a fall-through to the one-shot
    // path, which would render a different page and report it as if it were the instance.
    // An explicit page is resolved ONLY through the core `session_for_page` adapter in this
    // live-capture path; one-shot captures never consult it.
    if let Some(page_id) = page {
        let registry = registry.ok_or_else(|| {
            "screenshot page selection requires the calling session's browser registry.".to_string()
        })?;
        if registry.session(id).is_none() {
            return Err(format!(
                "screenshot has no live instance \"{id}\"; action \"start\" opens one, action \"list\" reports the live ids."
            ));
        }
        registry
            .session_for_page(id, page_id)
            .await
            .map_err(|error| error.0)
    } else {
        host.and_then(|host| host.instance(id))
            .or_else(|| registry.and_then(|registry| registry.session(id)))
            .ok_or_else(|| {
                if host.is_none() && registry.is_none() {
                    HOST_NONE.to_owned()
                } else {
                    format!(
                        "screenshot has no live instance \"{id}\"; action \"start\" opens one, action \"list\" reports the live ids."
                    )
                }
            })
    }
}

/// The live `browserId` capture (TS `instances.ts:773-815` + `index.ts:637-682`): the SAME
/// settle/ladder/media code on the instance's own page. The page is the one the instance is
/// already showing — that is the entire point of the argument — so nothing navigates and
/// nothing closes. The outer [`run_live`] deadline supplies the public per-call `timeoutMs`;
/// the instance handle's launch timeout remains a separate launch concern.
#[allow(clippy::too_many_arguments)]
async fn run_live_inner<L: InstanceLauncher>(
    host: Option<&Arc<dyn BrowserHost>>,
    registry: Option<&BrowserRegistry<L>>,
    browser: &BrowserOptions,
    id: &str,
    page: Option<&str>,
    wait_for_selector: Option<String>,
    delay_ms: u64,
    full_page: bool,
    region: Option<Clip>,
    selector: Option<String>,
    max_bytes: u64,
) -> Result<Value, String> {
    let initial = resolve_live_session(host, registry, id, page).await?;
    let operation = initial
        .live_capture_operation()
        .or_else(|| registry.and_then(|registry| registry.live_capture_operation(id).ok()));

    // THE COMPLETE OPERATION GUARD: settlement, geometry reads, every fit rung, band fallback
    // resize/scroll/restore, and the final image choice all share this one entry/page window.
    // The guard is owned by this future and releases on success, error, timeout, or caller drop.
    let _operation_guard = match &operation {
        Some(operation) => Some(operation.lock_owned().await),
        None => None,
    };

    // Re-resolve under the guard when a registry-backed operation is available. This closes the
    // selection race while preserving host-first behavior for legacy third-party sessions.
    let session = if operation.is_some() {
        resolve_live_session(host, registry, id, page).await?
    } else {
        initial
    };

    let work = async {
        session
            .settle(&SettleRequest {
                wait_for_selector,
                delay_ms,
            })
            .await
            .map_err(|error| error.0)?;

        // Read the selected page's actual emulated geometry. This keeps band fallback restoration
        // truthful after `browser action \"resize\"`; region and fit ladder mechanics are unchanged.
        let viewport = session.current_viewport().await.map_err(|error| error.0)?;
        let element_requested = selector.is_some();
        let measured = if full_page && !element_requested {
            session.measure().await.map_err(|error| error.0)?
        } else {
            DocumentSize {
                width: u64::from(viewport.width),
                height: u64::from(viewport.height),
            }
        };

        let target = clamp_target(max_bytes, browser.max_bytes, MAX_DOWNLOAD_ATTACHMENT_BYTES);
        // `browserId` forbids `viewport` in this call. The live labels name fullPage, maxBytes,
        // and the kill/restart lifecycle instead of recommending an argument this call rejects.
        let labels = if region.is_some() || element_requested {
            fit_labels_for_live_region_target(target, MAX_DOWNLOAD_ATTACHMENT_BYTES)
        } else {
            fit_labels_for_live(target, MAX_DOWNLOAD_ATTACHMENT_BYTES)
        };
        let sink = match region {
            Some(region) => {
                // The live session is the selected page: read its main-frame origin once, after
                // settlement and immediately before the first clipped rung. No scroll mutation or
                // fallback resize is permitted; the trait's zero default serves legacy handles.
                let (scroll_x, scroll_y) =
                    session.scroll_offset().await.map_err(|error| error.0)?;
                ScreenshotCapturer::Region(RegionCapturer::with_scroll_offset(
                    session.as_ref(),
                    region,
                    scroll_x,
                    scroll_y,
                ))
            }
            None => match selector {
                Some(selector) => {
                    ScreenshotCapturer::Element(ElementCapturer::new(session.as_ref(), selector))
                }
                None => ScreenshotCapturer::Band(BandCapturer::new_owned(
                    Arc::clone(&session),
                    viewport,
                    full_page,
                    labels.fit_failure.clone(),
                )),
            },
        };
        let fitted = fit_screenshot_best_effort(
            &sink,
            target,
            MAX_DOWNLOAD_ATTACHMENT_BYTES,
            measured.width,
            measured.height,
            full_page && !element_requested,
            &labels,
            &labels,
        )
        .await?;

        // The image IS the result — no summary, no url, no title (the live page's url and title
        // are the `browser` tool's to report, through action "list").
        Ok(media_envelope(&fitted.images, fitted.quality_reduced))
    };

    // Task-local scope lets each nested HandleSession rung borrow the guard above rather than
    // attempting a second acquisition of Tokio's non-reentrant operation mutex.
    if let Some(operation) = operation {
        operation.scope(work).await
    } else {
        work.await
    }
}

/// Run the complete live settle/measure/fit/capture/report path under ONE public per-call
/// deadline. The instance handle's launch timeout remains separate; no second default 30 s stage
/// is introduced, and dropping the inner future on expiry bounds the underlying capture directly.
#[allow(clippy::too_many_arguments)]
async fn run_live<L: InstanceLauncher>(
    host: Option<&Arc<dyn BrowserHost>>,
    registry: Option<&BrowserRegistry<L>>,
    browser: &BrowserOptions,
    id: &str,
    page: Option<&str>,
    timeout_ms: u64,
    wait_for_selector: Option<String>,
    delay_ms: u64,
    full_page: bool,
    region: Option<Clip>,
    selector: Option<String>,
    max_bytes: u64,
) -> Result<Value, String> {
    tokio::time::timeout(
        Duration::from_millis(timeout_ms),
        run_live_inner(
            host,
            registry,
            browser,
            id,
            page,
            wait_for_selector,
            delay_ms,
            full_page,
            region,
            selector,
            max_bytes,
        ),
    )
    .await
    .map_err(|_| format!("screenshot of {id} timed out after {timeout_ms} ms."))?
}

/// The tool body: parse, then run the resolved arm inside the call's cancellation bound (the
/// engine owns the per-call watchdog; this is the CALLER's verdict, TS `fail()`'s first arm).
///
/// # Errors
///
/// The refusal or engine sentence the model reads (TS `HarnessError`'s role); the dispatch
/// turns it into `Tool "screenshot" failed: <message>`.
async fn capture_inner<L: InstanceLauncher>(
    host: Option<&Arc<dyn BrowserHost>>,
    registry: Option<&BrowserRegistry<L>>,
    browser: &BrowserOptions,
    arguments: &Value,
    cwd: &Path,
    signal: &CancellationToken,
) -> Result<Value, String> {
    let parsed = parse(browser, arguments, cwd).await?;

    match parsed {
        Parsed::Live {
            id,
            page,
            timeout_ms,
            wait_for_selector,
            delay_ms,
            full_page,
            region,
            selector,
            max_bytes,
        } => tokio::select! {
            biased;
            () = signal.cancelled() => Err(format!("screenshot of {id} was cancelled.")),
            outcome = run_live(host, registry, browser, &id, page.as_deref(), timeout_ms, wait_for_selector, delay_ms, full_page, region, selector, max_bytes) => outcome,
        },
        Parsed::OneShot {
            source,
            viewport,
            wait_until,
            color_scheme,
            timeout_ms,
            wait_for_selector,
            delay_ms,
            full_page,
            region,
            selector,
            max_bytes,
        } => tokio::select! {
            biased;
            () = signal.cancelled() => Err(CANCELLED.to_owned()),
            outcome = run_one_shot(host, browser, source, viewport, wait_until, color_scheme, timeout_ms, wait_for_selector, delay_ms, full_page, region, selector, max_bytes) => outcome,
        },
    }
}

/// The original screenshot door. It retains the host-only live path for callers that do not have
/// a session registry; dispatch uses [`capture_with_registry`] when it can select a stable page.
pub async fn capture(
    host: Option<&Arc<dyn BrowserHost>>,
    browser: &BrowserOptions,
    arguments: &Value,
    cwd: &Path,
    signal: &CancellationToken,
) -> Result<Value, String> {
    capture_inner::<HostLauncher>(host, None, browser, arguments, cwd, signal).await
}

/// The dispatch-shaped screenshot door. The registry is used only by the live `browserId` arm;
/// one-shot rendering continues through [`BrowserHost::open`] exactly as before.
pub async fn capture_with_registry<L: InstanceLauncher>(
    host: Option<&Arc<dyn BrowserHost>>,
    registry: Option<&BrowserRegistry<L>>,
    browser: &BrowserOptions,
    arguments: &Value,
    cwd: &Path,
    signal: &CancellationToken,
) -> Result<Value, String> {
    capture_inner(host, registry, browser, arguments, cwd, signal).await
}
