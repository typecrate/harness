//! The chromiumoxide implementation of the seams: the launch/connect spine (A), the
//! pooled one-shot sessions (B), the instance handles (C), the CDP `Fetch` gate wiring
//! (D), the actionability wiring (E) and the capture mechanics (F).
//!
//! SPINE RULES, from the TS reference and chromiumoxide's own shape:
//!   * `endpoint` WINS over `executablePath` (TS `playwright.ts:2255-2278`) — "join the
//!     browser this host already owns" is the deliberate posture; `Browser::connect`
//!     auto-resolves an http endpoint to its ws URL (chromiumoxide's own contract).
//!   * the `Handler` MUST be polled continuously or every operation hangs — it runs as a
//!     dedicated tokio task for the browser's whole life; when its stream ends the browser
//!     is gone, and that is the instance's disconnect signal.
//!   * an instance NEVER shares a browser with the pool or another instance (TS
//!     `:2255-2259`): the launcher opens one per instance and the handle closes it.
//!
//! DEVIATIONS FROM THE TS REFERENCE (deliberate, recorded for the parity doc):
//!   * `networkidle` is a best-effort heuristic — the `load` wait plus a Network-domain
//!     quiet window (no in-flight request for 500 ms) — because chromiumoxide has no
//!     Playwright `networkidle` equivalent. `load`/`domcontentloaded` are faithful
//!     (`Page.lifecycleEvent` matched by the navigation's loader id).
//!   * the instance gate attributes requests by URL only: CDP `Fetch.requestPaused`
//!     carries a frameId, but attributing every paused request to a frame costs a CDP
//!     round trip per request; the lexical + realpath grant containment still closes the
//!     disk surface. The frame-attribution refinement (TS `:2496-2549`) is left to a
//!     later wave if a userClick-driven navigation needs it.
//!   * `html` sources wait via chromiumoxide's `Page::set_content` internal navigation
//!     wait rather than an explicit `waitUntil` argument; the observable difference is
//!     settle timing, not the document.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{StreamExt, future::BoxFuture, future::FutureExt};
use serde_json::Value;
use tokio_util::sync::CancellationToken;

use chromiumoxide::browser::{Browser, BrowserConfig};
use chromiumoxide::cdp::browser_protocol::{
    browser::{BrowserContextId, SetDownloadBehaviorBehavior, SetDownloadBehaviorParams},
    emulation::{MediaFeature, SetDeviceMetricsOverrideParams, SetEmulatedMediaParams},
    fetch::{
        ContinueRequestParams, EnableParams as FetchEnableParams, EventRequestPaused,
        FailRequestParams, RequestPattern, RequestStage,
    },
    input::{
        DispatchKeyEventParams, DispatchKeyEventType, DispatchMouseEventParams,
        DispatchMouseEventType, MouseButton as CdpMouseButton,
    },
    network::{
        EnableParams as NetworkEnableParams, ErrorReason, EventLoadingFailed, EventLoadingFinished,
        EventRequestWillBeSent,
    },
    page::{
        CaptureScreenshotFormat, EnableParams as PageEnableParams, EventJavascriptDialogOpening,
        EventLifecycleEvent, HandleJavaScriptDialogParams, NavigateParams,
        Viewport as ClipViewport,
    },
    target::{CloseTargetParams, CreateTargetParams, EventTargetCreated},
};
use chromiumoxide::layout::Point;
use chromiumoxide::page::ScreenshotParams;
use chromiumoxide::{Handler, Page};

use super::actionability::{ActionabilityFailure, InteractionFailure, poll_actionability};
use super::capture::{
    CaptureScale, CaptureSpec, CaptureSpecKind, ColorScheme, DISABLE_ANIMATION_CSS,
    GEOMETRY_SCRIPT, PageSource, SETTLEMENT_SCRIPT, ViewportSpec, WaitUntil,
    assert_file_source_readable, file_source_within, file_url_of, inject_base_href,
};
use super::gate::{GateDecision, GateMode, GatePosture, RequestGate};
use super::pool::{CapturePool, Lease, PoolConfig, PooledBrowser, launch_key};
use super::{
    BrowserEngine, BrowserSession, CapturedImage, DisconnectListener, DocumentSize, EngineError,
    InstanceHandle, InstanceLauncher, LaunchSpec, MouseButton, OpenRequest, SettleRequest,
};
use crate::config::BrowserOptions;

/// The detail bound every raw browser failure gets (TS `errorDetail`, `playwright.ts:103-104`):
/// collapsed whitespace, 200 characters — the actionable word survives the slice.
fn collapse_detail(detail: &str) -> String {
    detail
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .chars()
        .take(200)
        .collect()
}

/// Map a chromiumoxide failure into the engine sentence, keeping the collapsed detail.
fn cdp_error(context: &str, error: impl std::fmt::Display) -> EngineError {
    EngineError::new(format!(
        "{context} ({})",
        collapse_detail(&error.to_string())
    ))
}

// ---------------------------------------------------------------------------
// The spine: one Chromium, launched or connected, with its Handler polled
// ---------------------------------------------------------------------------

/// One Chromium: the `Browser` handle plus its Handler task. Pooled browsers and instance
/// browsers are the same type; only the OWNER differs (pool lease vs instance handle).
pub struct ChromiumBrowser {
    inner: tokio::sync::Mutex<Browser>,
    handler: Mutex<Option<tokio::task::JoinHandle<()>>>,
    /// The disconnect signal: the registry's listener slot, fired when the Handler stream
    /// ends (the browser died by itself — TS `on('disconnected')`).
    disconnect: Arc<Mutex<Option<DisconnectListener>>>,
}

impl ChromiumBrowser {
    fn new(
        browser: Browser,
        handler: Handler,
        disconnect: Arc<Mutex<Option<DisconnectListener>>>,
    ) -> Self {
        // THE HANDLER MUST BE POLLED CONTINUOUSLY: every CDP response and event flows
        // through it, and an unpolled Handler hangs every operation. When its stream ends
        // the browser is gone — fire the disconnect listener, if one is installed.
        let disconnect_for_task = Arc::clone(&disconnect);

        let handle = tokio::spawn(async move {
            let mut handler = handler;

            while handler.next().await.is_some() {}

            if let Ok(listener) = disconnect_for_task.lock()
                && let Some(listener) = listener.clone()
            {
                listener();
            }
        });

        Self {
            inner: tokio::sync::Mutex::new(browser),
            handler: Mutex::new(Some(handle)),
            disconnect,
        }
    }

    /// Run one operation against the locked `Browser`.
    pub async fn with_browser<R>(
        &self,
        operation: impl FnOnce(&mut Browser) -> BoxFuture<'_, R>,
    ) -> R {
        let mut guard = self.inner.lock().await;

        operation(&mut guard).await
    }
}

impl PooledBrowser for ChromiumBrowser {
    fn close_quiet(self: Arc<Self>) -> BoxFuture<'static, ()> {
        async move {
            // Page/context teardown is the SESSION's job (context disposal); here the
            // browser itself closes and its Handler task is aborted with it.
            let mut browser = self.inner.lock().await;
            let _ = browser.close().await;

            if let Ok(mut handler) = self.handler.lock()
                && let Some(handle) = handler.take()
            {
                handle.abort();
            }
        }
        .boxed()
    }
}

/// Launch-or-connect per the deployment posture (endpoint wins), with the Handler task
/// spawned and downloads denied (spec §5 step 9).
async fn launch_chromium(options: &BrowserOptions) -> Result<Arc<ChromiumBrowser>, EngineError> {
    let disconnect = Arc::new(Mutex::new(None));

    let (browser, handler) = if let Some(endpoint) = options.endpoint.as_deref() {
        // `Browser::connect` auto-resolves an http endpoint through `/json/version`.
        Browser::connect(endpoint).await.map_err(|error| {
            cdp_error(
                &format!("screenshot could not connect to the Chromium at \"{endpoint}\""),
                error,
            )
        })?
    } else {
        let mut builder = BrowserConfig::builder();

        if let Some(executable) = options.executable.as_deref() {
            builder = builder.chrome_executable(executable);
        }

        if !options.headless {
            builder = builder.with_head();
        }

        if options.no_sandbox {
            // Containers may opt in (spec §5); the shared-memory flag comes with it.
            builder = builder.no_sandbox().arg("--disable-dev-shm-usage");
        }

        let config = builder
            .arg("--hide-scrollbars")
            .arg("--mute-audio")
            .arg("--disable-background-networking")
            .build()
            .map_err(|error| {
                cdp_error(
                    "screenshot could not build the browser configuration",
                    error,
                )
            })?;

        Browser::launch(config)
            .await
            .map_err(|error| {
                cdp_error(
                    "screenshot needs a Chromium build: install one or set HARNESS_BROWSER_EXECUTABLE / HARNESS_BROWSER_ENDPOINT",
                    error,
                )
            })?
    };

    let chromium = Arc::new(ChromiumBrowser::new(
        browser,
        handler,
        Arc::clone(&disconnect),
    ));

    // Downloads are denied everywhere: a one-shot render and an instance both have no
    // model in the loop to answer a download (TS `acceptDownloads: false`).
    if let Ok(params) = SetDownloadBehaviorParams::builder()
        .behavior(SetDownloadBehaviorBehavior::Deny)
        .build()
    {
        let _ = chromium
            .with_browser(|browser| (browser.execute(params)).boxed())
            .await;
    }

    Ok(chromium)
}

/// Bound the complete launch/connect operation. `Browser::connect` does not apply the
/// launch timeout used by `Browser::launch`: an HTTP endpoint can accept a connection and
/// then never answer `/json/version`, and a WebSocket endpoint can stall during the
/// handshake. The launch timeout must therefore wrap this future, not only the later page
/// opening work.
async fn launch_chromium_with_timeout(
    options: &BrowserOptions,
    timeout_ms: u64,
) -> Result<Arc<ChromiumBrowser>, EngineError> {
    tokio::time::timeout(Duration::from_millis(timeout_ms), launch_chromium(options))
        .await
        .map_err(|_| {
            EngineError::new(format!(
                "screenshot could not render the page within {timeout_ms} ms."
            ))
        })?
}

/// Adopt the pre-existing targets of a CONNECTED browser (chromiumoxide tracks only
/// post-connect targets otherwise).
pub async fn adopt_existing_targets(browser: &Arc<ChromiumBrowser>) -> Result<(), EngineError> {
    browser
        .with_browser(|browser| {
            async move {
                browser
                    .fetch_targets()
                    .await
                    .map(|_| ())
                    .map_err(|error| cdp_error("browser could not adopt existing targets", error))
            }
            .boxed()
        })
        .await
}

// ---------------------------------------------------------------------------
// The gate wiring: CDP Fetch interception over the ported predicate gate
// ---------------------------------------------------------------------------

/// The first refusal a gate recorded during one operation (TS `blockedReason`).
type BlockedSlot = Arc<Mutex<Option<String>>>;

/// The gate slot: swappable per source scope on an instance, constant on a pool session.
type GateSlot = Arc<Mutex<Arc<RequestGate>>>;

fn record_blocked(slot: &BlockedSlot, reason: &str) {
    if let Ok(mut current) = slot.lock()
        && current.is_none()
    {
        *current = Some(reason.to_string());
    }
}

/// Enable `Fetch` on one page and pump `requestPaused` through the gate slot until the
/// cancel token fires. Returns the pump task handle (the caller aborts it on close).
async fn install_gate(
    page: &Page,
    gate: GateSlot,
    blocked: BlockedSlot,
    cancel: CancellationToken,
) -> Result<tokio::task::JoinHandle<()>, EngineError> {
    let pattern = RequestPattern::builder()
        .url_pattern("*")
        .request_stage(RequestStage::Request)
        .build();

    page.execute(FetchEnableParams::builder().patterns(vec![pattern]).build())
        .await
        .map_err(|error| cdp_error("browser could not enable request interception", error))?;

    let mut events = page
        .event_listener::<EventRequestPaused>()
        .await
        .map_err(|error| cdp_error("browser could not listen for paused requests", error))?;

    let page = page.clone();

    Ok(tokio::spawn(async move {
        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => break,
                event = events.next() => {
                    let Some(event) = event else { break };

                    let gate = gate.lock().map(|gate| Arc::clone(&gate)).ok();
                    let Some(gate) = gate else { break };

                    match gate.decide(&event.request.url).await {
                        GateDecision::Continue => {
                            let _ = page.execute(ContinueRequestParams::new(event.request_id.clone())).await;
                        }
                        GateDecision::Abort(reason) => {
                            record_blocked(&blocked, &reason);

                            let _ = page
                                .execute(FailRequestParams::new(event.request_id.clone(), ErrorReason::Aborted))
                                .await;
                        }
                    }
                }
            }
        }
    }))
}

/// Auto-dismiss every modal the page raises (TS `dismissDialog`: dismiss, never accept —
/// the safe answer to a `confirm` an agent did not intend to trigger).
async fn install_dialog_dismissal(
    page: &Page,
    cancel: CancellationToken,
) -> Result<tokio::task::JoinHandle<()>, EngineError> {
    page.execute(PageEnableParams::default())
        .await
        .map_err(|error| cdp_error("browser could not enable the page domain", error))?;

    let mut events = page
        .event_listener::<EventJavascriptDialogOpening>()
        .await
        .map_err(|error| cdp_error("browser could not listen for dialogs", error))?;

    let page = page.clone();

    Ok(tokio::spawn(async move {
        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => break,
                event = events.next() => {
                    let Some(_event) = event else { break };

                    let _ = page.execute(HandleJavaScriptDialogParams::new(false)).await;
                }
            }
        }
    }))
}

/// Close every page-type target EXCEPT the one in `keep` (popups: an unhandled
/// `window.open` is a page nobody closes and a dialog nobody answers — TS
/// `context.on('page')`). `keep` is a slot because an instance's current page MOVES
/// (the html swap replaces it).
async fn install_popup_closer(
    browser: Arc<ChromiumBrowser>,
    keep: Arc<Mutex<String>>,
    cancel: CancellationToken,
) -> Result<tokio::task::JoinHandle<()>, EngineError> {
    let mut events = browser
        .with_browser(|browser| {
            async move {
                browser
                    .event_listener::<EventTargetCreated>()
                    .await
                    .map_err(|error| cdp_error("browser could not listen for popups", error))
            }
            .boxed()
        })
        .await?;

    Ok(tokio::spawn(async move {
        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => break,
                event = events.next() => {
                    let Some(event) = event else { break };

                    let info = event.target_info.clone();
                    let keep = keep.lock().map(|keep| keep.clone()).unwrap_or_default();

                    if info.r#type == "page" && info.target_id.inner().as_str() != keep {
                        let target_id = info.target_id.clone();

                        let _ = browser
                            .with_browser(|browser| {
                                (browser.execute(CloseTargetParams::new(target_id))).boxed()
                            })
                            .await;
                    }
                }
            }
        }
    }))
}

// ---------------------------------------------------------------------------
// Viewport / colour-scheme / animation primitives (F)
// ---------------------------------------------------------------------------

fn device_metrics(
    width: u32,
    height: u32,
    device_scale_factor: f64,
) -> SetDeviceMetricsOverrideParams {
    SetDeviceMetricsOverrideParams::builder()
        .width(i64::from(width))
        .height(i64::from(height))
        .device_scale_factor(device_scale_factor)
        .mobile(false)
        .build()
        .unwrap_or_else(|error| {
            // A static pattern with every required field set; a build failure here is a
            // bug in THIS file, not a runtime condition.
            panic!("the device metrics pattern must build: {error}")
        })
}

async fn apply_viewport(page: &Page, viewport: &ViewportSpec) -> Result<(), EngineError> {
    page.execute(device_metrics(
        viewport.width,
        viewport.height,
        viewport.device_scale_factor,
    ))
    .await
    .map_err(|error| cdp_error("browser could not set the viewport", error))?;

    Ok(())
}

async fn apply_color_scheme(page: &Page, scheme: ColorScheme) -> Result<(), EngineError> {
    page.execute(
        SetEmulatedMediaParams::builder()
            .features(vec![MediaFeature {
                name: "prefers-color-scheme".to_string(),
                value: scheme.as_str().to_string(),
            }])
            .build(),
    )
    .await
    .map_err(|error| cdp_error("browser could not emulate the colour scheme", error))?;

    Ok(())
}

async fn disable_animations(page: &Page) -> Result<(), EngineError> {
    let script = format!(
        "(() => {{ const style = document.createElement('style'); style.textContent = {css}; document.head.appendChild(style); }})()",
        css = serde_json::json!(DISABLE_ANIMATION_CSS)
    );

    page.evaluate(script)
        .await
        .map_err(|error| cdp_error("browser could not disable animations", error))?;

    Ok(())
}

// ---------------------------------------------------------------------------
// The waitUntil machinery (F): lifecycle by loader id, networkidle heuristic
// ---------------------------------------------------------------------------

/// Which lifecycle names satisfy the request. `networkidle` rides the `load` event and
/// then runs the quiet heuristic, so it wants `load` here.
fn wait_until_wants(wait_until: WaitUntil, name: &str) -> bool {
    match wait_until {
        WaitUntil::Load => name == "load",
        WaitUntil::DomContentLoaded => name == "DOMContentLoaded",
        WaitUntil::NetworkIdle => name == "load",
    }
}

/// Navigate and wait for the requested lifecycle state. `load` and `domcontentloaded`
/// are faithful (`Page.lifecycleEvent` matched by the navigation's loader id, so a stale
/// about:blank event cannot satisfy the wait); `networkidle` is the documented heuristic
/// (load, then a Network-domain quiet window). The pumps it spawns end on `cancel`.
async fn navigate_and_wait(
    page: &Page,
    url: &str,
    wait_until: WaitUntil,
    timeout: Duration,
    cancel: &CancellationToken,
) -> Result<(), EngineError> {
    let mut lifecycle = page
        .event_listener::<EventLifecycleEvent>()
        .await
        .map_err(|error| cdp_error("browser could not listen for lifecycle events", error))?;

    // THE HEURISTIC'S COUNTER (networkidle only): requests in flight, fed by three
    // Network-domain pumps that end on `cancel`.
    let in_flight = Arc::new(AtomicUsize::new(0));

    if wait_until == WaitUntil::NetworkIdle {
        let _ = page.execute(NetworkEnableParams::default()).await;

        let mut requests = page
            .event_listener::<EventRequestWillBeSent>()
            .await
            .map_err(|error| cdp_error("browser could not listen for network events", error))?;

        let counter = Arc::clone(&in_flight);
        let pump_cancel = cancel.clone();

        tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = pump_cancel.cancelled() => break,
                    event = requests.next() => {
                        if event.is_none() { break }
                        counter.fetch_add(1, Ordering::SeqCst);
                    }
                }
            }
        });

        {
            let mut finished = page
                .event_listener::<EventLoadingFinished>()
                .await
                .map_err(|error| cdp_error("browser could not listen for network events", error))?;

            let counter = Arc::clone(&in_flight);
            let pump_cancel = cancel.clone();

            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        biased;
                        _ = pump_cancel.cancelled() => break,
                        event = finished.next() => {
                            if event.is_none() { break }

                            let _ = counter.try_update(Ordering::SeqCst, Ordering::SeqCst, |value| {
                                Some(value.saturating_sub(1))
                            });
                        }
                    }
                }
            });
        }

        {
            let mut finished = page
                .event_listener::<EventLoadingFailed>()
                .await
                .map_err(|error| cdp_error("browser could not listen for network events", error))?;

            let counter = Arc::clone(&in_flight);
            let pump_cancel = cancel.clone();

            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        biased;
                        _ = pump_cancel.cancelled() => break,
                        event = finished.next() => {
                            if event.is_none() { break }

                            let _ = counter.try_update(Ordering::SeqCst, Ordering::SeqCst, |value| {
                                Some(value.saturating_sub(1))
                            });
                        }
                    }
                }
            });
        }
    }

    let navigate = page.execute(NavigateParams::new(url));

    let returns = tokio::select! {
        biased;
        _ = cancel.cancelled() => return Err(EngineError::new("the browser call was cancelled.")),
        result = tokio::time::timeout(timeout, navigate) => match result {
            Ok(result) => result.map_err(|error| cdp_error("browser could not navigate", error))?,
            Err(_) => return Err(EngineError::new(format!(
                "browser navigation timed out after {} ms.",
                timeout.as_millis()
            ))),
        },
    };

    let loader_id = returns.loader_id.clone();

    // THE FAITHFUL PART: the lifecycle event of THIS navigation (matched by loader id).
    let outcome = loop {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => break Err(EngineError::new("the browser call was cancelled.")),
            event = tokio::time::timeout(timeout, lifecycle.next()) => {
                match event {
                    Ok(Some(event)) if loader_id.as_ref() == Some(&event.loader_id) && wait_until_wants(wait_until, &event.name) => break Ok(()),
                    Ok(Some(_)) => continue,
                    Ok(None) => break Err(EngineError::new("the page closed before it loaded.")),
                    Err(_) => break Err(EngineError::new(format!(
                        "browser navigation timed out after {} ms.",
                        timeout.as_millis()
                    ))),
                }
            }
        }
    };

    outcome?;

    // THE HEURISTIC PART (networkidle only): wait until no request is in flight for
    // 500 ms — Playwright's quiet window, best-effort over Network events.
    if wait_until == WaitUntil::NetworkIdle {
        let started = std::time::Instant::now();

        while in_flight.load(Ordering::SeqCst) > 0 && started.elapsed() < timeout {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// The pooled one-shot session (B)
// ---------------------------------------------------------------------------

/// A chromiumoxide capture session: one page in one fresh anonymous context, re-captured
/// without re-navigation, closed idempotently.
pub struct ChromiumSession {
    page: Page,
    lease: Mutex<Option<Lease<ChromiumBrowser>>>,
    context_id: Option<BrowserContextId>,
    tasks: Mutex<Vec<tokio::task::JoinHandle<()>>>,
    cancel: CancellationToken,
    closed: AtomicBool,
    viewport: ViewportSpec,
    timeout_ms: u64,
    blocked: BlockedSlot,
}

impl ChromiumSession {
    /// THE CLOSE (TS `render.ts:176-177`): idempotent, best-effort, never panics — cancel
    /// the pumps, dispose the context (which reaps the page), release the pool slot.
    async fn close_inner(&self) {
        if self.closed.swap(true, Ordering::AcqRel) {
            return;
        }

        self.cancel.cancel();

        if let Ok(mut tasks) = self.tasks.lock() {
            for task in tasks.drain(..) {
                task.abort();
            }
        }

        let context_id = self.context_id.clone();
        let lease = self
            .lease
            .lock()
            .map(|mut lease| lease.take())
            .ok()
            .flatten();

        if let (Some(context_id), Some(lease)) = (context_id, lease) {
            let browser = lease.browser.clone();

            let _ = browser
                .with_browser(|browser| {
                    async move { browser.dispose_browser_context(context_id).await }.boxed()
                })
                .await;
        }
    }

    /// The first request-gate refusal this session recorded, naming the rule (the pool
    /// path's `blockedNavigation()` equivalent — W3's canvas reads it).
    #[must_use]
    pub fn blocked_navigation(&self) -> Option<String> {
        self.blocked.lock().ok().and_then(|blocked| blocked.clone())
    }
}

impl BrowserSession for ChromiumSession {
    fn capture(
        &self,
        spec: &CaptureSpec,
    ) -> futures_util::future::BoxFuture<'_, Result<CapturedImage, EngineError>> {
        // The spec fields are COPIED OUT of the borrow: the boxed future may only capture
        // `self` (the trait's elided output lifetime is the receiver's).
        let kind = spec.kind;
        let scale = spec.scale;
        let quality = spec.quality;
        let clip = spec.clip;
        let full_page = spec.full_page;

        async move {
            // THE RUNG MODEL (load-bearing): the same open page, re-encoded. The scale
            // rung picks the device pixel ratio; the metrics are re-applied per capture so
            // consecutive rungs cannot leak one another's DPR.
            let dpr = match scale {
                CaptureScale::Device => self.viewport.device_scale_factor,
                CaptureScale::Css => 1.0,
            };

            self.page
                .execute(device_metrics(
                    self.viewport.width,
                    self.viewport.height,
                    dpr,
                ))
                .await
                .map_err(|error| {
                    cdp_error("screenshot could not set the capture viewport", error)
                })?;

            let mut builder = ScreenshotParams::builder()
                .format(match kind {
                    CaptureSpecKind::Png => CaptureScreenshotFormat::Png,
                    CaptureSpecKind::Jpeg => CaptureScreenshotFormat::Jpeg,
                })
                .from_surface(true)
                .full_page(full_page)
                .capture_beyond_viewport(full_page);

            if let Some(quality) = quality.filter(|_| kind == CaptureSpecKind::Jpeg) {
                builder = builder.quality(i64::from(quality));
            }

            if let Some(clip) = clip {
                builder = builder.clip(
                    ClipViewport::builder()
                        .x(clip.x)
                        .y(clip.y)
                        .width(clip.width)
                        .height(clip.height)
                        .scale(dpr)
                        .build()
                        .map_err(|error| cdp_error("screenshot could not build the clip", error))?,
                );
            }

            let data = self
                .page
                .screenshot(builder.build())
                .await
                .map_err(|error| cdp_error("screenshot could not capture the page", error))?;

            Ok(CapturedImage {
                data,
                mime: match kind {
                    CaptureSpecKind::Png => "image/png",
                    CaptureSpecKind::Jpeg => "image/jpeg",
                },
            })
        }
        .boxed()
    }

    fn settle(
        &self,
        wait: &SettleRequest,
    ) -> futures_util::future::BoxFuture<'_, Result<(), EngineError>> {
        // Copied out of the borrow, as `capture` documents.
        let selector = wait.wait_for_selector.clone();
        let delay_ms = wait.delay_ms;

        async move {
            let timeout = Duration::from_millis(self.timeout_ms);

            // 1. THE SELECTOR WAIT (state attached — `playwright.ts:1497-1508`).
            if let Some(selector) = &selector {
                let script = format!(
                    "document.querySelector({selector}) !== null",
                    selector = serde_json::json!(selector)
                );

                let deadline = std::time::Instant::now() + timeout;

                loop {
                    let remaining = deadline.saturating_duration_since(std::time::Instant::now());

                    let matched = tokio::select! {
                        biased;
                        _ = self.cancel.cancelled() => {
                            return Err(EngineError::new("screenshot was cancelled."));
                        }
                        outcome = tokio::time::timeout(remaining, self.page.evaluate(script.clone())) => {
                            match outcome {
                                Ok(Ok(result)) => result.value().and_then(Value::as_bool).unwrap_or(false),
                                _ => false,
                            }
                        }
                    };

                    if matched {
                        break;
                    }

                    if std::time::Instant::now() >= deadline {
                        return Err(EngineError::new(format!(
                            "screenshot \"waitForSelector\" never matched {} within {} ms.",
                            serde_json::json!(selector),
                            timeout.as_millis()
                        )));
                    }

                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }

            // 2. THE SETTLEMENT SCRIPT (fonts + image decodes; TS `:1401-1415`).
            disable_animations(&self.page).await?;

            let _ = self.page.evaluate(SETTLEMENT_SCRIPT).await;

            // 3. THE ABORTABLE DELAY (0 skips the timer entirely — TS `:1483`).
            if delay_ms > 0 {
                tokio::select! {
                    biased;
                    _ = self.cancel.cancelled() => return Err(EngineError::new("screenshot was cancelled.")),
                    _ = tokio::time::sleep(Duration::from_millis(delay_ms)) => {}
                }
            }

            Ok(())
        }
        .boxed()
    }

    fn measure(&self) -> futures_util::future::BoxFuture<'_, Result<DocumentSize, EngineError>> {
        async move {
            let result = self
                .page
                .evaluate(GEOMETRY_SCRIPT)
                .await
                .map_err(|error| cdp_error("screenshot could not measure the page", error))?;

            let value = result.value();

            Ok(DocumentSize {
                width: value
                    .and_then(|value| value.get("width"))
                    .and_then(Value::as_u64)
                    .unwrap_or(0),
                height: value
                    .and_then(|value| value.get("height"))
                    .and_then(Value::as_u64)
                    .unwrap_or(0),
            })
        }
        .boxed()
    }

    fn set_viewport(
        &self,
        width: u32,
        height: u32,
    ) -> futures_util::future::BoxFuture<'_, Result<(), EngineError>> {
        async move {
            self.page
                .execute(device_metrics(
                    width,
                    height,
                    self.viewport.device_scale_factor,
                ))
                .await
                .map_err(|error| cdp_error("screenshot could not resize the viewport", error))?;

            Ok(())
        }
        .boxed()
    }

    fn scroll_to(
        &self,
        x: f64,
        y: f64,
    ) -> futures_util::future::BoxFuture<'_, Result<(), EngineError>> {
        async move {
            let script = format!("window.scrollTo({x}, {y})");

            self.page
                .evaluate(script)
                .await
                .map_err(|error| cdp_error("screenshot could not scroll the page", error))?;

            Ok(())
        }
        .boxed()
    }

    fn url(&self) -> futures_util::future::BoxFuture<'_, Result<String, EngineError>> {
        async move {
            Ok(self
                .page
                .url()
                .await
                .map_err(|error| cdp_error("screenshot could not read the page url", error))?
                .unwrap_or_else(|| "about:blank".to_string()))
        }
        .boxed()
    }

    fn title(&self) -> futures_util::future::BoxFuture<'_, Result<String, EngineError>> {
        async move {
            Ok(self
                .page
                .get_title()
                .await
                .ok()
                .flatten()
                .unwrap_or_default())
        }
        .boxed()
    }

    fn close(&self) -> futures_util::future::BoxFuture<'_, ()> {
        async move {
            self.close_inner().await;
        }
        .boxed()
    }
}

// ---------------------------------------------------------------------------
// The engine (A + B)
// ---------------------------------------------------------------------------

/// The chromiumoxide capture engine: one process-level pool behind the [`BrowserEngine`]
/// seam. Build one per deployment posture from [`BrowserOptions`]; W3 wires the `Arc`.
pub struct ChromiumEngine {
    options: BrowserOptions,
    pool: CapturePool<ChromiumBrowser>,
    posture: GatePosture,
}

impl ChromiumEngine {
    /// An engine over one posture (the pool defaults: concurrency 2, idle 60 s).
    #[must_use]
    pub fn new(options: BrowserOptions) -> Self {
        Self::with_pool_config(options, PoolConfig::default())
    }

    /// An engine over one posture and pool config (the test seam).
    #[must_use]
    pub fn with_pool_config(options: BrowserOptions, pool: PoolConfig) -> Self {
        let posture = GatePosture {
            allow_private_hosts: options.allow_private_hosts,
            allowed_hosts: options.allowed_hosts.clone(),
            resolver: crate::tools::ssrf::Resolver::default(),
        };

        Self {
            options,
            pool: CapturePool::new(pool),
            posture,
        }
    }

    /// The launch identity this engine pools under (TS `launchKeyFor`).
    #[must_use]
    pub fn launch_key(&self) -> String {
        launch_key(
            self.options.endpoint.as_deref(),
            self.options.executable.as_deref(),
            self.options.headless,
        )
    }

    /// The gate posture (the instance launcher shares it).
    #[must_use]
    pub fn posture(&self) -> &GatePosture {
        &self.posture
    }
}

impl BrowserEngine for ChromiumEngine {
    fn open(
        &self,
        request: &OpenRequest,
    ) -> futures_util::future::BoxFuture<'_, Result<Box<dyn BrowserSession>, EngineError>> {
        // Owned before the block: the boxed future may only capture `self` (the trait's
        // elided output lifetime is the receiver's).
        let request = request.clone();

        async move {
            let key = self.launch_key();
            let options = self.options.clone();
            let launch_timeout_ms = request.timeout_ms;

            let lease = self
                .pool
                .acquire(&key, move || {
                    let options = options.clone();

                    async move { launch_chromium_with_timeout(&options, launch_timeout_ms).await }
                        .boxed()
                })
                .await?;

            let browser = Arc::clone(&lease.browser);

            // THE WATCHDOG: the call's timeout is the ceiling; a stalled open is bounded
            // here and its context disposed (the lease drops with the error path).
            match tokio::time::timeout(
                Duration::from_millis(request.timeout_ms),
                open_session(&browser, lease, &request, &self.posture),
            )
            .await
            {
                Ok(Ok(session)) => Ok(Box::new(session) as Box<dyn BrowserSession>),
                Ok(Err(error)) => Err(error),
                Err(_) => Err(EngineError::new(format!(
                    "screenshot could not render the page within {} ms.",
                    request.timeout_ms
                ))),
            }
        }
        .boxed()
    }

    fn shutdown(&self) -> futures_util::future::BoxFuture<'_, ()> {
        async move {
            self.pool.close_all().await;
        }
        .boxed()
    }
}

/// One session's open body: the timeout wrapper plus the failure teardown (cancel the
/// pumps, dispose whatever context exists). The lease is dropped by the caller on error.
async fn open_session(
    browser: &Arc<ChromiumBrowser>,
    lease: Lease<ChromiumBrowser>,
    request: &OpenRequest,
    posture: &GatePosture,
) -> Result<ChromiumSession, EngineError> {
    let cancel = CancellationToken::new();
    let context_slot: Arc<Mutex<Option<BrowserContextId>>> = Arc::new(Mutex::new(None));

    let outcome = tokio::time::timeout(
        Duration::from_millis(request.timeout_ms),
        build_session(browser, request, posture, lease, &cancel, &context_slot),
    )
    .await
    .unwrap_or_else(|_| {
        Err(EngineError::new(format!(
            "screenshot could not render the page within {} ms.",
            request.timeout_ms
        )))
    });

    match outcome {
        Ok(session) => Ok(session),
        Err(error) => {
            cancel.cancel();

            let taken = context_slot
                .lock()
                .map(|mut slot| slot.take())
                .ok()
                .flatten();

            if let Some(context_id) = taken {
                let _ = browser
                    .with_browser(|browser| {
                        async move { browser.dispose_browser_context(context_id).await }.boxed()
                    })
                    .await;
            }

            Err(error)
        }
    }
}

/// The build itself: context → page → gate/dialog/popup wiring → viewport → source →
/// settle. Returns the finished session; the caller owns teardown.
#[allow(clippy::too_many_arguments)]
async fn build_session(
    browser: &Arc<ChromiumBrowser>,
    request: &OpenRequest,
    posture: &GatePosture,
    lease: Lease<ChromiumBrowser>,
    cancel: &CancellationToken,
    context_slot: &Arc<Mutex<Option<BrowserContextId>>>,
) -> Result<ChromiumSession, EngineError> {
    let context_id = browser
        .with_browser(|browser| {
            async move {
                browser
                    .create_browser_context(Default::default())
                    .await
                    .map_err(|error| cdp_error("browser could not open a capture context", error))
            }
            .boxed()
        })
        .await?;

    *context_slot.lock().expect("context slot") = Some(context_id.clone());

    let page = browser
        .with_browser(|browser| {
            let context_id = context_id.clone();

            async move {
                browser
                    .new_page(
                        CreateTargetParams::builder()
                            .url("about:blank")
                            .browser_context_id(context_id)
                            .build()
                            .map_err(|error| {
                                cdp_error("browser could not build the target params", error)
                            })?,
                    )
                    .await
                    .map_err(|error| cdp_error("browser could not open a capture page", error))
            }
            .boxed()
        })
        .await?;

    // THE GATE (unconditional — spec §6): file mode only for a file source, inside its
    // directory; every other mode refuses every `file:` request.
    let mode = match &request.source {
        PageSource::File(path) => GateMode::File {
            directory: path
                .parent()
                .map(std::path::Path::to_path_buf)
                .unwrap_or_default(),
        },
        _ => GateMode::Url,
    };

    let gate: GateSlot = Arc::new(Mutex::new(Arc::new(RequestGate::new(
        mode,
        "screenshot",
        posture.clone(),
    ))));

    let blocked: BlockedSlot = Arc::new(Mutex::new(None));
    let keep = Arc::new(Mutex::new(page.target_id().inner().as_str().to_string()));

    let gate_task = install_gate(&page, gate, Arc::clone(&blocked), cancel.clone()).await?;
    let dialog_task = install_dialog_dismissal(&page, cancel.clone()).await?;
    let popup_task = install_popup_closer(Arc::clone(browser), keep, cancel.clone()).await?;

    apply_viewport(&page, &request.viewport).await?;
    apply_color_scheme(&page, request.color_scheme).await?;

    let timeout = Duration::from_millis(request.timeout_ms);

    // THE SOURCE (spec §5 steps 5-7).
    match &request.source {
        PageSource::Url(url) => {
            navigate_and_wait(&page, url, request.wait_until, timeout, cancel).await?;
        }
        PageSource::Html { html, base_url } => {
            let document = match base_url {
                Some(base_url) => inject_base_href(html, base_url),
                None => html.clone(),
            };

            // A FRESH page has never navigated (TS `:2649-2737`): `set_content` runs
            // document.write on it and waits for the resulting navigation itself.
            page.set_content(document)
                .await
                .map_err(|error| cdp_error("screenshot could not render the html source", error))?;
        }
        PageSource::File(path) => {
            file_source_within(&path.to_string_lossy()).map_err(EngineError::new)?;
            assert_file_source_readable("screenshot", path)?;

            navigate_and_wait(
                &page,
                &file_url_of(path),
                request.wait_until,
                timeout,
                cancel,
            )
            .await?;
        }
    }

    let tasks = vec![gate_task, dialog_task, popup_task];

    Ok(ChromiumSession {
        page,
        lease: Mutex::new(Some(lease)),
        context_id: Some(context_id),
        tasks: Mutex::new(tasks),
        cancel: cancel.clone(),
        closed: AtomicBool::new(false),
        viewport: request.viewport,
        timeout_ms: request.timeout_ms,
        blocked,
    })
}

// ---------------------------------------------------------------------------
// The instance handles (C): one dedicated browser per instance, never shared
// ---------------------------------------------------------------------------

/// The live scope of one instance: the safe (url) scope, or a file grant (TS
/// `LiveSourceScope`, `playwright.ts:2333`). Every source change REPLACES it.
#[derive(Debug, Clone, PartialEq, Eq)]
enum GateScope {
    /// No file reach.
    Url,
    /// The granted directory.
    File(std::path::PathBuf),
}

/// The owned shape of a [`PageSource`] for the handle's async blocks (a borrow of the
/// caller's source cannot live inside a `BoxFuture<'_>` tied to the receiver).
enum OwnedSource {
    /// Raw HTML + optional base URL.
    Html(String, Option<String>),
    /// A local file.
    File(std::path::PathBuf),
    /// A url (refused by `navigate_source`).
    Url,
}

/// One instance's handle: context + the CURRENT page (a moving target — the html swap
/// replaces it) + the scope state + the per-op refusal window.
pub struct ChromiumInstanceHandle {
    browser: Arc<ChromiumBrowser>,
    context_id: BrowserContextId,
    page: Mutex<Page>,
    scope: Mutex<GateScope>,
    gate: GateSlot,
    safe_gate: Arc<RequestGate>,
    posture: GatePosture,
    file_gates: Mutex<HashMap<String, Arc<RequestGate>>>,
    blocked: BlockedSlot,
    tasks: Mutex<Vec<tokio::task::JoinHandle<()>>>,
    cancel: CancellationToken,
    closed: AtomicBool,
    keep: Arc<Mutex<String>>,
    /// The launch geometry (W4): the capture rungs re-apply the device metrics against
    /// it, because the instance page never re-reads a viewport from a request.
    viewport: ViewportSpec,
    /// The launch op timeout (W4): the ceiling the instance page's `settle` bounds its
    /// waits with (the interaction verbs take their own per-call ceiling).
    timeout_ms: u64,
}

impl ChromiumInstanceHandle {
    /// THE PER-OP WINDOW (TS `beginOp`): every verb clears the refusal window when it
    /// starts, so a subresource refused during an earlier call is never blamed on a later
    /// one; `blocked_navigation()` is what the registry reads AFTER the verb resolves.
    fn begin_op(&self) {
        if let Ok(mut blocked) = self.blocked.lock() {
            *blocked = None;
        }
    }

    /// The recorded refusal, if the current operation has one.
    fn blocked_now(&self) -> Option<String> {
        self.blocked.lock().ok().and_then(|blocked| blocked.clone())
    }

    /// The gate for the CURRENT scope: the safe gate for non-file schemes and for the
    /// url scope, the per-directory file gate inside a file grant (TS `decide` +
    /// `fileGateFor`, `:2496-2549`, minus the frame attribution the divergence records).
    fn gate_for(&self, scope: &GateScope) -> Arc<RequestGate> {
        match scope {
            GateScope::Url => Arc::clone(&self.safe_gate),
            GateScope::File(directory) => {
                let key = directory.to_string_lossy().into_owned();

                if let Ok(mut gates) = self.file_gates.lock() {
                    if let Some(gate) = gates.get(&key) {
                        return Arc::clone(gate);
                    }

                    let gate = Arc::new(RequestGate::new(
                        GateMode::File {
                            directory: directory.clone(),
                        },
                        "browser",
                        self.posture.clone(),
                    ));

                    gates.insert(key, Arc::clone(&gate));

                    gate
                } else {
                    Arc::clone(&self.safe_gate)
                }
            }
        }
    }

    /// Swap the gate slot to the current scope (called after every scope change).
    fn sync_gate(&self) {
        let scope = self
            .scope
            .lock()
            .map(|scope| scope.clone())
            .unwrap_or(GateScope::Url);

        let gate = self.gate_for(&scope);

        if let Ok(mut slot) = self.gate.lock() {
            *slot = gate;
        }
    }

    /// The current page, or the "no live page" sentence (TS `livePage`).
    fn live_page(&self) -> Result<Page, EngineError> {
        self.page.lock().map(|page| page.clone()).map_err(|_| {
            EngineError::new("browser has no live page: this instance is no longer open.")
        })
    }

    /// page → context → browser, each best-effort (TS `closeQuietly`).
    async fn close_inner(&self) {
        if self.closed.swap(true, Ordering::AcqRel) {
            return;
        }

        self.cancel.cancel();

        if let Ok(mut tasks) = self.tasks.lock() {
            for task in tasks.drain(..) {
                task.abort();
            }
        }

        let page = self.page.lock().map(|page| page.clone()).ok();

        if let Some(page) = page {
            let _ = tokio::time::timeout(Duration::from_secs(5), page.close()).await;
        }

        let context_id = self.context_id.clone();

        let _ = self
            .browser
            .with_browser(|browser| {
                async move { browser.dispose_browser_context(context_id).await }.boxed()
            })
            .await;

        // The instance owns its browser: close it (the Handler task ends with it).
        let browser = Arc::clone(&self.browser);
        browser.close_quiet().await;
    }
}

impl InstanceHandle for ChromiumInstanceHandle {
    fn navigate_url(
        &self,
        url: &str,
        timeout_ms: u64,
    ) -> futures_util::future::BoxFuture<'_, Result<(), EngineError>> {
        // Owned before the block: the boxed future may only capture `self` and owned data.
        let url = url.to_string();

        async move {
            self.begin_op();

            // ONE URL navigation: clears any previous file grant BEFORE the request (TS
            // `navigateTo`).
            *self.scope.lock().expect("scope") = GateScope::Url;
            self.sync_gate();

            let page = self.live_page()?;

            navigate_and_wait(
                &page,
                &url,
                WaitUntil::Load,
                Duration::from_millis(timeout_ms),
                &self.cancel,
            )
            .await
            .map_err(|error| {
                // A failed navigation is not the granted document; the scope is already
                // reset, and the refusal window (if the gate aborted) is the caller's news.
                match self.blocked_now() {
                    Some(reason) => {
                        EngineError::new(format!("browser refused the page: {reason}."))
                    }
                    None => error,
                }
            })
        }
        .boxed()
    }

    fn navigate_source(
        &self,
        source: &PageSource,
        timeout_ms: u64,
    ) -> futures_util::future::BoxFuture<'_, Result<(), EngineError>> {
        // Owned before the block, as `navigate_url` documents.
        let owned = match source {
            PageSource::Html { html, base_url } => {
                OwnedSource::Html(html.clone(), base_url.clone())
            }
            PageSource::File(path) => OwnedSource::File(path.clone()),
            PageSource::Url(_) => OwnedSource::Url,
        };

        async move {
            self.begin_op();

            match owned {
                OwnedSource::Html(html, base_url) => {
                    *self.scope.lock().expect("scope") = GateScope::Url;
                    self.sync_gate();

                    // THE INJECTED DOCUMENT (TS `:2649-2737`): a FRESH page in the SAME
                    // context (the PNA workaround), adopted after `set_content`; on failure
                    // the instance stays on its previous document.
                    let previous = self.live_page()?;

                    let fresh = self
                        .browser
                        .with_browser(|browser| {
                            let context_id = self.context_id.clone();

                            async move {
                                browser
                                    .new_page(
                                        CreateTargetParams::builder()
                                            .url("about:blank")
                                            .browser_context_id(context_id)
                                            .build()
                                            .map_err(|error| {
                                                cdp_error(
                                                    "browser could not build the target params",
                                                    error,
                                                )
                                            })?,
                                    )
                                    .await
                                    .map_err(|error| {
                                        cdp_error(
                                            "browser could not open a page for the injected html source",
                                            error,
                                        )
                                    })
                            }
                            .boxed()
                        })
                        .await?;

                    let document = match base_url {
                        Some(base_url) => inject_base_href(&html, &base_url),
                        None => html.clone(),
                    };

                    if let Err(error) = fresh.set_content(document).await {
                        let _ = tokio::time::timeout(Duration::from_secs(5), fresh.close()).await;

                        return Err(cdp_error(
                            "browser could not render the injected html source",
                            error,
                        ));
                    }

                    let dialog_task =
                        install_dialog_dismissal(&fresh, self.cancel.clone()).await?;

                    if let Ok(mut tasks) = self.tasks.lock() {
                        tasks.push(dialog_task);
                    }

                    let target = fresh.target_id().inner().as_str().to_string();

                    *self.page.lock().expect("page") = fresh;
                    *self.keep.lock().expect("keep") = target;

                    let _ = tokio::time::timeout(Duration::from_secs(5), previous.close()).await;
                }
                OwnedSource::File(path) => {
                    file_source_within(&path.to_string_lossy()).map_err(EngineError::new)?;
                    assert_file_source_readable("browser", &path)?;

                    // THE LOCAL DOCUMENT (TS `:2739-2774`): the grant is per explicit file
                    // source and REPLACES any previous one.
                    let directory = path
                        .parent()
                        .map(std::path::Path::to_path_buf)
                        .unwrap_or_default();

                    *self.scope.lock().expect("scope") = GateScope::File(directory);
                    self.sync_gate();

                    let page = self.live_page()?;

                    navigate_and_wait(
                        &page,
                        &file_url_of(&path),
                        WaitUntil::Load,
                        Duration::from_millis(timeout_ms),
                        &self.cancel,
                    )
                    .await
                    .map_err(|error| {
                        match self.blocked_now() {
                            Some(reason) => {
                                EngineError::new(format!("browser refused the page: {reason}."))
                            }
                            None => error,
                        }
                    })?;
                }
                OwnedSource::Url => {
                    // The URL door stays `navigate` (TS `:2861-2870`); a source call with a
                    // url is refused here rather than silently navigated.
                    return Err(EngineError::new(
                        "browser \"navigateSource\" accepts an \"html\" or \"file\" source; use `navigate` for a url.",
                    ));
                }
            }

            Ok(())
        }
        .boxed()
    }

    fn url(&self) -> futures_util::future::BoxFuture<'_, Result<String, EngineError>> {
        async move {
            let page = self.live_page()?;

            Ok(page
                .url()
                .await
                .map_err(|error| cdp_error("browser could not read the page url", error))?
                .unwrap_or_else(|| "about:blank".to_string()))
        }
        .boxed()
    }

    fn title(&self) -> futures_util::future::BoxFuture<'_, Result<String, EngineError>> {
        async move {
            let page = self.live_page()?;

            Ok(page.get_title().await.ok().flatten().unwrap_or_default())
        }
        .boxed()
    }

    fn blocked_navigation(&self) -> Option<String> {
        self.blocked_now()
    }

    fn on_disconnect(&self, listener: DisconnectListener) {
        if let Ok(mut slot) = self.browser.disconnect.lock() {
            *slot = Some(listener);
        }
    }

    fn close(&self) -> futures_util::future::BoxFuture<'_, ()> {
        async move {
            self.close_inner().await;
        }
        .boxed()
    }

    // -----------------------------------------------------------------------
    // THE W4 EXTENSION — the capture/geometry verbs (mirroring ChromiumSession's
    // rung model on the instance page) and the interaction verbs (the
    // actionability helper behind a CDP input event).
    // -----------------------------------------------------------------------

    fn capture(
        &self,
        spec: &CaptureSpec,
    ) -> futures_util::future::BoxFuture<'_, Result<CapturedImage, EngineError>> {
        // The spec fields are COPIED OUT of the borrow, as ChromiumSession::capture
        // documents.
        let kind = spec.kind;
        let scale = spec.scale;
        let quality = spec.quality;
        let clip = spec.clip;
        let full_page = spec.full_page;

        async move {
            // THE RUNG MODEL, on the instance page: the same open page re-encoded, the
            // metrics re-applied per capture so consecutive rungs cannot leak one
            // another's DPR (the launch geometry is the instance's context geometry).
            let dpr = match scale {
                CaptureScale::Device => self.viewport.device_scale_factor,
                CaptureScale::Css => 1.0,
            };

            let page = self.live_page()?;

            page.execute(device_metrics(
                self.viewport.width,
                self.viewport.height,
                dpr,
            ))
            .await
            .map_err(|error| cdp_error("browser could not set the capture viewport", error))?;

            let mut builder = ScreenshotParams::builder()
                .format(match kind {
                    CaptureSpecKind::Png => CaptureScreenshotFormat::Png,
                    CaptureSpecKind::Jpeg => CaptureScreenshotFormat::Jpeg,
                })
                .from_surface(true)
                .full_page(full_page)
                .capture_beyond_viewport(full_page);

            if let Some(quality) = quality.filter(|_| kind == CaptureSpecKind::Jpeg) {
                builder = builder.quality(i64::from(quality));
            }

            if let Some(clip) = clip {
                builder = builder.clip(
                    ClipViewport::builder()
                        .x(clip.x)
                        .y(clip.y)
                        .width(clip.width)
                        .height(clip.height)
                        .scale(dpr)
                        .build()
                        .map_err(|error| cdp_error("browser could not build the clip", error))?,
                );
            }

            let data = page
                .screenshot(builder.build())
                .await
                .map_err(|error| cdp_error("browser could not capture the instance page", error))?;

            Ok(CapturedImage {
                data,
                mime: match kind {
                    CaptureSpecKind::Png => "image/png",
                    CaptureSpecKind::Jpeg => "image/jpeg",
                },
            })
        }
        .boxed()
    }

    fn settle(
        &self,
        wait: &SettleRequest,
    ) -> futures_util::future::BoxFuture<'_, Result<(), EngineError>> {
        // Copied out of the borrow, as `capture` documents.
        let selector = wait.wait_for_selector.clone();
        let delay_ms = wait.delay_ms;

        async move {
            let page = self.live_page()?;
            let timeout = Duration::from_millis(self.timeout_ms);

            // 1. THE SELECTOR WAIT (state attached), mirroring ChromiumSession::settle.
            if let Some(selector) = &selector {
                let script = format!(
                    "document.querySelector({selector}) !== null",
                    selector = serde_json::json!(selector)
                );

                let deadline = std::time::Instant::now() + timeout;

                loop {
                    let remaining = deadline.saturating_duration_since(std::time::Instant::now());

                    let matched = tokio::select! {
                        biased;
                        _ = self.cancel.cancelled() => {
                            return Err(EngineError::new("browser instance settle was cancelled."));
                        }
                        outcome = tokio::time::timeout(remaining, page.evaluate(script.clone())) => {
                            match outcome {
                                Ok(Ok(result)) => result.value().and_then(Value::as_bool).unwrap_or(false),
                                _ => false,
                            }
                        }
                    };

                    if matched {
                        break;
                    }

                    if std::time::Instant::now() >= deadline {
                        return Err(EngineError::new(format!(
                            "screenshot \"waitForSelector\" never matched {} within {} ms.",
                            serde_json::json!(selector),
                            timeout.as_millis()
                        )));
                    }

                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }

            // 2. THE SETTLEMENT SCRIPT (fonts + image decodes).
            disable_animations(&page).await?;

            let _ = page.evaluate(SETTLEMENT_SCRIPT).await;

            // 3. THE ABORTABLE DELAY (0 skips the timer entirely).
            if delay_ms > 0 {
                tokio::select! {
                    biased;
                    _ = self.cancel.cancelled() => {
                        return Err(EngineError::new("browser instance settle was cancelled."));
                    }
                    _ = tokio::time::sleep(Duration::from_millis(delay_ms)) => {}
                }
            }

            Ok(())
        }
        .boxed()
    }

    fn measure(&self) -> futures_util::future::BoxFuture<'_, Result<DocumentSize, EngineError>> {
        async move {
            let page = self.live_page()?;

            let result = page
                .evaluate(GEOMETRY_SCRIPT)
                .await
                .map_err(|error| cdp_error("browser could not measure the instance page", error))?;

            let value = result.value();

            Ok(DocumentSize {
                width: value
                    .and_then(|value| value.get("width"))
                    .and_then(Value::as_u64)
                    .unwrap_or(0),
                height: value
                    .and_then(|value| value.get("height"))
                    .and_then(Value::as_u64)
                    .unwrap_or(0),
            })
        }
        .boxed()
    }

    fn set_viewport(
        &self,
        width: u32,
        height: u32,
    ) -> futures_util::future::BoxFuture<'_, Result<(), EngineError>> {
        async move {
            let page = self.live_page()?;

            page.execute(device_metrics(
                width,
                height,
                self.viewport.device_scale_factor,
            ))
            .await
            .map_err(|error| cdp_error("browser could not resize the viewport", error))?;

            Ok(())
        }
        .boxed()
    }

    fn scroll_to(
        &self,
        x: f64,
        y: f64,
    ) -> futures_util::future::BoxFuture<'_, Result<(), EngineError>> {
        async move {
            let page = self.live_page()?;
            let script = format!("window.scrollTo({x}, {y})");

            page.evaluate(script)
                .await
                .map_err(|error| cdp_error("browser could not scroll the page", error))?;

            Ok(())
        }
        .boxed()
    }

    fn click(
        &self,
        selector: &str,
        button: MouseButton,
        click_count: u32,
        timeout_ms: u64,
    ) -> futures_util::future::BoxFuture<'_, Result<(), InteractionFailure>> {
        // Owned before the block, as `navigate_url` documents.
        let selector = selector.to_string();

        async move {
            // THE PER-OP WINDOW (TS `handle.click` opens it): a click that triggers a
            // navigation runs the gate, and a gate abort on THAT navigation is this
            // call's news even though the click itself succeeded.
            self.begin_op();

            let page = self.live_page().map_err(InteractionFailure::Other)?;

            // THE ACTIONABILITY WAIT: the hit-target centre the mouse event lands on.
            let (x, y) = wait_actionable(&page, &selector, timeout_ms)
                .await
                .map_err(InteractionFailure::from)?;

            let (cdp_button, buttons) = match button {
                MouseButton::Left => (CdpMouseButton::Left, 1),
                MouseButton::Right => (CdpMouseButton::Right, 2),
                MouseButton::Middle => (CdpMouseButton::Middle, 4),
            };

            let cmd = DispatchMouseEventParams::builder()
                .x(x)
                .y(y)
                .button(cdp_button)
                .buttons(buttons)
                .click_count(i64::from(click_count));

            page.move_mouse(Point { x, y }).await.map_err(|error| {
                InteractionFailure::Other(cdp_error("browser could not move the mouse", error))
            })?;

            page.execute(
                cmd.clone()
                    .r#type(DispatchMouseEventType::MousePressed)
                    .build()
                    .map_err(|error| {
                        InteractionFailure::Other(cdp_error(
                            "browser could not build the click",
                            error,
                        ))
                    })?,
            )
            .await
            .map_err(|error| {
                InteractionFailure::Other(cdp_error("browser could not dispatch the click", error))
            })?;

            page.execute(
                cmd.r#type(DispatchMouseEventType::MouseReleased)
                    .build()
                    .map_err(|error| {
                        InteractionFailure::Other(cdp_error(
                            "browser could not build the click",
                            error,
                        ))
                    })?,
            )
            .await
            .map_err(|error| {
                InteractionFailure::Other(cdp_error("browser could not dispatch the click", error))
            })?;

            Ok(())
        }
        .boxed()
    }

    fn type_into(
        &self,
        selector: &str,
        text: &str,
        timeout_ms: u64,
    ) -> futures_util::future::BoxFuture<'_, Result<(), InteractionFailure>> {
        // Owned before the block, as `navigate_url` documents.
        let selector = selector.to_string();
        let text = text.to_string();

        async move {
            // THE PER-OP WINDOW opens here and the Enter leg shares it (TS runs both in
            // ONE `handle.type` call).
            self.begin_op();

            let page = self.live_page().map_err(InteractionFailure::Other)?;

            focus_and_wait(&page, &selector, timeout_ms).await?;

            // THE KEYSTROKES: raw CDP per character (keyDown carrying `text` + keyUp),
            // which is `pressSequentially` semantics — a real keydown/input/keyup pair
            // per character — for EVERY Unicode scalar, not only the keys chromiumoxide's
            // layout table knows.
            for character in text.chars() {
                let key = character.to_string();

                page.execute(
                    DispatchKeyEventParams::builder()
                        .r#type(DispatchKeyEventType::KeyDown)
                        .key(key.clone())
                        .text(key.clone())
                        .build()
                        .map_err(|error| {
                            InteractionFailure::Other(cdp_error(
                                "browser could not build the keystroke",
                                error,
                            ))
                        })?,
                )
                .await
                .map_err(|error| {
                    InteractionFailure::Other(cdp_error(
                        "browser could not dispatch the keystroke",
                        error,
                    ))
                })?;

                page.execute(
                    DispatchKeyEventParams::builder()
                        .r#type(DispatchKeyEventType::KeyUp)
                        .key(key)
                        .build()
                        .map_err(|error| {
                            InteractionFailure::Other(cdp_error(
                                "browser could not build the keystroke",
                                error,
                            ))
                        })?,
                )
                .await
                .map_err(|error| {
                    InteractionFailure::Other(cdp_error(
                        "browser could not dispatch the keystroke",
                        error,
                    ))
                })?;
            }

            Ok(())
        }
        .boxed()
    }

    fn press_enter(
        &self,
        selector: &str,
        timeout_ms: u64,
    ) -> futures_util::future::BoxFuture<'_, Result<(), InteractionFailure>> {
        // Owned before the block, as `navigate_url` documents.
        let selector = selector.to_string();

        async move {
            // NO begin_op: the Enter leg shares the keystrokes' window (the model sees
            // one call), so a refusal the typing recorded must survive the Enter.
            let page = self.live_page().map_err(InteractionFailure::Other)?;

            // Enter goes to the SAME selector (TS `handle.type`: a form the agent typed
            // into is the one that submits). chromiumoxide 0.9's `Page` carries no key
            // helper (`press_key` lives on the legacy `PageHandle`), so the Enter is a
            // raw CDP keyDown/keyUp pair with the protocol's own Enter fields.
            focus_and_wait(&page, &selector, timeout_ms).await?;

            page.execute(
                DispatchKeyEventParams::builder()
                    .r#type(DispatchKeyEventType::KeyDown)
                    .key("Enter")
                    .code("Enter")
                    .text("\r")
                    .windows_virtual_key_code(13)
                    .native_virtual_key_code(13)
                    .build()
                    .map_err(|error| {
                        InteractionFailure::Other(cdp_error("browser could not build Enter", error))
                    })?,
            )
            .await
            .map_err(|error| {
                InteractionFailure::Other(cdp_error("browser could not press Enter", error))
            })?;

            page.execute(
                DispatchKeyEventParams::builder()
                    .r#type(DispatchKeyEventType::KeyUp)
                    .key("Enter")
                    .code("Enter")
                    .windows_virtual_key_code(13)
                    .native_virtual_key_code(13)
                    .build()
                    .map_err(|error| {
                        InteractionFailure::Other(cdp_error("browser could not build Enter", error))
                    })?,
            )
            .await
            .map_err(|error| {
                InteractionFailure::Other(cdp_error("browser could not press Enter", error))
            })?;

            Ok(())
        }
        .boxed()
    }
}

/// THE FOCUS LEG shared by the typing verbs: wait the selector to an actionable state
/// (the engine's actionability helper — the strict-mode/timeout verdicts ride with it),
/// then focus the field so the keystrokes land in it (TS `pressSequentially` focuses the
/// locator first).
async fn focus_and_wait(
    page: &Page,
    selector: &str,
    timeout_ms: u64,
) -> Result<(), InteractionFailure> {
    wait_actionable(page, selector, timeout_ms)
        .await
        .map_err(InteractionFailure::from)?;

    page.find_element(selector)
        .await
        .map_err(|error| {
            InteractionFailure::Other(cdp_error("browser could not resolve the field", error))
        })?
        .focus()
        .await
        .map_err(|error| {
            InteractionFailure::Other(cdp_error("browser could not focus the field", error))
        })?;

    Ok(())
}

/// The instance launcher: one dedicated Chromium per `launch`, endpoint winning over
/// executable exactly as the capture spine does (TS `createPlaywrightInstanceLauncher`).
pub struct ChromiumInstanceLauncher {
    options: BrowserOptions,
    posture: GatePosture,
}

impl ChromiumInstanceLauncher {
    /// A launcher over one posture.
    #[must_use]
    pub fn new(options: BrowserOptions) -> Self {
        Self {
            posture: GatePosture {
                allow_private_hosts: options.allow_private_hosts,
                allowed_hosts: options.allowed_hosts.clone(),
                resolver: crate::tools::ssrf::Resolver::default(),
            },
            options,
        }
    }

    async fn launch_inner(
        &self,
        browser: &Arc<ChromiumBrowser>,
        spec: &LaunchSpec,
    ) -> Result<ChromiumInstanceHandle, EngineError> {
        let context_id = browser
            .with_browser(|browser| {
                async move {
                    browser
                        .create_browser_context(Default::default())
                        .await
                        .map_err(|error| {
                            cdp_error("browser could not open an instance context", error)
                        })
                }
                .boxed()
            })
            .await?;

        let page = browser
            .with_browser(|browser| {
                let context_id = context_id.clone();

                async move {
                    browser
                        .new_page(
                            CreateTargetParams::builder()
                                .url("about:blank")
                                .browser_context_id(context_id)
                                .build()
                                .map_err(|error| {
                                    cdp_error("browser could not build the target params", error)
                                })?,
                        )
                        .await
                        .map_err(|error| {
                            cdp_error("browser could not open an instance page", error)
                        })
                }
                .boxed()
            })
            .await?;

        let cancel = CancellationToken::new();
        let keep = Arc::new(Mutex::new(page.target_id().inner().as_str().to_string()));

        let safe_gate = Arc::new(RequestGate::new(
            GateMode::Url,
            "browser",
            self.posture.clone(),
        ));
        let gate: GateSlot = Arc::new(Mutex::new(Arc::clone(&safe_gate)));

        // The pump writes the slot the handle reads: one `BlockedSlot` serves both.
        let blocked: BlockedSlot = Arc::new(Mutex::new(None));

        let gate_task = install_gate(
            &page,
            Arc::clone(&gate),
            Arc::clone(&blocked),
            cancel.clone(),
        )
        .await?;
        let dialog_task = install_dialog_dismissal(&page, cancel.clone()).await?;
        let popup_task =
            install_popup_closer(Arc::clone(browser), Arc::clone(&keep), cancel.clone()).await?;

        apply_viewport(&page, &spec.viewport).await?;
        apply_color_scheme(&page, ColorScheme::Light).await?;

        // THE FIRST NAVIGATION happens with the gate already installed (TS `:2784-2795`).
        if let Some(url) = &spec.url {
            navigate_and_wait(
                &page,
                url,
                WaitUntil::Load,
                Duration::from_millis(spec.timeout_ms),
                &cancel,
            )
            .await?;
        }

        let tasks = vec![gate_task, dialog_task, popup_task];

        Ok(ChromiumInstanceHandle {
            browser: Arc::clone(browser),
            context_id,
            page: Mutex::new(page),
            scope: Mutex::new(GateScope::Url),
            gate,
            safe_gate,
            posture: self.posture.clone(),
            file_gates: Mutex::new(HashMap::new()),
            blocked,
            tasks: Mutex::new(tasks),
            cancel,
            closed: AtomicBool::new(false),
            keep,
            viewport: spec.viewport,
            timeout_ms: spec.timeout_ms,
        })
    }
}

impl InstanceLauncher for ChromiumInstanceLauncher {
    fn launch(
        &self,
        spec: &LaunchSpec,
    ) -> futures_util::future::BoxFuture<'_, Result<Box<dyn InstanceHandle>, EngineError>> {
        // Owned before the block, as `BrowserEngine::open` documents.
        let spec = spec.clone();

        async move {
            let options = self.options.clone();

            let browser = launch_chromium_with_timeout(&options, spec.timeout_ms).await?;

            // R1's no-leak rule: a start that failed AFTER the browser was open closes it.
            // The launch timeout covers context/page creation and listener setup as well as
            // the initial navigation; a stalled CDP command must not leave the call pending.
            match tokio::time::timeout(
                Duration::from_millis(spec.timeout_ms),
                self.launch_inner(&browser, &spec),
            )
            .await
            {
                Ok(Ok(handle)) => Ok(Box::new(handle) as Box<dyn InstanceHandle>),
                Ok(Err(error)) => {
                    browser.close_quiet().await;

                    Err(error)
                }
                Err(_) => {
                    browser.close_quiet().await;

                    Err(EngineError::new(format!(
                        "browser could not start an instance within {} ms.",
                        spec.timeout_ms
                    )))
                }
            }
        }
        .boxed()
    }
}

/// The actionability wiring (E): the page's evaluator behind the poll driver.
pub async fn wait_actionable(
    page: &Page,
    selector: &str,
    timeout_ms: u64,
) -> Result<(f64, f64), ActionabilityFailure> {
    poll_actionability(
        |script| {
            let page = page.clone();

            async move {
                page.evaluate(script)
                    .await
                    .map(|result| result.value().cloned().unwrap_or(Value::Null))
                    .map_err(|error| error.to_string())
            }
            .boxed()
        },
        selector,
        timeout_ms,
    )
    .await
}
