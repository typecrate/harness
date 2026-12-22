//! The stub implementations of the trait seams: [`StubEngine`] (a capture engine that
//! records what was opened and answers canned captures) and [`StubLauncher`] (an instance
//! launcher over [`StubHandle`]s). They exist so the tool waves and this crate's own tests
//! can drive the WHOLE lifecycle — open/capture/close, start/navigate/kill — without
//! Chromium and without the network (the crate's test rule).
//!
//! The stubs are deterministic: every recorded call is observable through the counters
//! and the canned answers, so a test asserts exact values.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures_util::future::{BoxFuture, FutureExt, ready};

use super::capture::{CaptureSpecKind, PageSource, ViewportSpec};
use super::pool::{PooledBrowser, launch_key};
use super::{
    BrowserEngine, BrowserSession, BrowserSession as _Session, CaptureSpec, CapturedImage,
    DisconnectListener, DocumentSize, EngineError, InstanceHandle, InstanceLauncher,
    InteractionFailure, LaunchSpec, MouseButton, OpenRequest, SettleRequest,
};

/// An immediately-ready future, boxed once so every stub method reads as a value.
fn done<T: Send + 'static>(value: T) -> BoxFuture<'static, T> {
    ready(value).boxed()
}

/// One canned capture answer: the PNG signature plus one payload byte, so a test can pin
/// the exact bytes without a browser (the fitter, W3, never runs on stubs).
fn canned_png(tag: u8) -> Vec<u8> {
    vec![0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A, tag]
}

/// A stub pooled browser: counts closes.
#[derive(Debug, Default)]
pub struct StubBrowser {
    /// How many times this browser was closed.
    pub closes: AtomicUsize,
}

impl PooledBrowser for StubBrowser {
    fn close_quiet(self: Arc<Self>) -> BoxFuture<'static, ()> {
        self.closes.fetch_add(1, Ordering::SeqCst);

        done(())
    }
}

/// A stub session over one open request.
pub struct StubSession {
    /// The request the session was opened with.
    pub request: OpenRequest,
    /// How many captures ran (also the next capture's byte tag).
    pub captures: AtomicUsize,
    /// How many closes ran (idempotence is observable: every call counts).
    pub closes: AtomicUsize,
}

impl StubSession {
    /// A session over one request.
    #[must_use]
    pub fn new(request: OpenRequest) -> Self {
        Self {
            request,
            captures: AtomicUsize::new(0),
            closes: AtomicUsize::new(0),
        }
    }
}

impl std::fmt::Debug for StubSession {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("StubSession")
            .field("captures", &self.captures)
            .field("closes", &self.closes)
            .finish_non_exhaustive()
    }
}

impl BrowserSession for StubSession {
    fn capture(&self, spec: &CaptureSpec) -> BoxFuture<'_, Result<CapturedImage, EngineError>> {
        let tag = self.captures.fetch_add(1, Ordering::SeqCst) as u8;

        done(Ok(CapturedImage {
            data: canned_png(tag),
            mime: match spec.kind {
                CaptureSpecKind::Png => "image/png",
                CaptureSpecKind::Jpeg => "image/jpeg",
            },
        }))
    }

    fn settle(&self, _wait: &SettleRequest) -> BoxFuture<'_, Result<(), EngineError>> {
        done(Ok(()))
    }

    fn measure(&self) -> BoxFuture<'_, Result<DocumentSize, EngineError>> {
        done(Ok(DocumentSize {
            width: 1280,
            height: 720,
        }))
    }

    fn set_viewport(&self, _width: u32, _height: u32) -> BoxFuture<'_, Result<(), EngineError>> {
        done(Ok(()))
    }

    fn scroll_to(&self, _x: f64, _y: f64) -> BoxFuture<'_, Result<(), EngineError>> {
        done(Ok(()))
    }

    fn url(&self) -> BoxFuture<'_, Result<String, EngineError>> {
        done(Ok(match &self.request.source {
            PageSource::Url(url) => url.clone(),
            PageSource::Html { .. } => "about:blank".to_string(),
            PageSource::File(path) => format!("file://{}", path.display()),
        }))
    }

    fn title(&self) -> BoxFuture<'_, Result<String, EngineError>> {
        done(Ok(String::new()))
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        self.closes.fetch_add(1, Ordering::SeqCst);

        done(())
    }
}

/// A stub capture engine: records every open and answers from [`StubSession`].
pub struct StubEngine {
    /// How many sessions were opened.
    pub opens: AtomicUsize,
    /// The last open request.
    pub last_request: std::sync::Mutex<Option<OpenRequest>>,
    /// The launch key posture this engine would pool under.
    pub key: String,
}

impl StubEngine {
    /// A stub engine over one posture (the key mirrors [`launch_key`]).
    #[must_use]
    pub fn new(endpoint: Option<&str>, executable: Option<&str>, headless: bool) -> Self {
        Self {
            opens: AtomicUsize::new(0),
            last_request: std::sync::Mutex::new(None),
            key: launch_key(endpoint, executable, headless),
        }
    }
}

impl std::fmt::Debug for StubEngine {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("StubEngine")
            .field("opens", &self.opens)
            .field("key", &self.key)
            .finish_non_exhaustive()
    }
}

impl BrowserEngine for StubEngine {
    fn open(
        &self,
        request: &OpenRequest,
    ) -> BoxFuture<'_, Result<Box<dyn BrowserSession>, EngineError>> {
        self.opens.fetch_add(1, Ordering::SeqCst);

        if let Ok(mut last) = self.last_request.lock() {
            *last = Some(request.clone());
        }

        done(Ok(
            Box::new(StubSession::new(request.clone())) as Box<dyn _Session>
        ))
    }

    fn shutdown(&self) -> BoxFuture<'_, ()> {
        done(())
    }
}

/// A stub instance handle: records verbs, answers canned facts, and (W4) SCRIPTS the
/// interaction legs — a test pins the whole `userClick`/`userType` failure surface by
/// setting [`StubHandle::script_interaction_error`] and reads back what the verbs did
/// from the logs.
pub struct StubHandle {
    /// The id the launcher minted (internal; the registry mints `browser-N` itself).
    pub id: String,
    /// The URL the handle currently shows.
    pub url: std::sync::Mutex<String>,
    /// The title the handle reports (tests set it to pin the 200-character cap).
    pub title: std::sync::Mutex<String>,
    /// Navigations recorded.
    pub navigations: AtomicUsize,
    /// Closes recorded.
    pub closes: AtomicUsize,
    /// The disconnect listener, if the registry installed one.
    pub listener: std::sync::Mutex<Option<DisconnectListener>>,
    /// The scripted per-op refusal window (W4): [`StubHandle::script_blocked`] sets it;
    /// every window-opening verb (navigate, click, type) CLEARS it, exactly like the
    /// Chromium handle's `begin_op` (TS `playwright.ts:1249-1256`), and `press_enter`
    /// does NOT (the Enter leg shares the keystrokes' window).
    pub blocked: std::sync::Mutex<Option<String>>,
    /// THE MID-OP SCRIPT (W4): the rule the NEXT window-opening verb RECORDS when it
    /// finishes — the stub's model of the gate's pump refusing a request the op
    /// triggered (TS `beginOp` clears, the pump writes DURING the op, and the result
    /// reads it back). [`StubHandle::script_blocked_during`] sets it.
    pub blocked_during: std::sync::Mutex<Option<String>>,
    /// The scripted interaction failure (W4): every click/type/Enter answers it while set.
    pub interaction_error: std::sync::Mutex<Option<InteractionFailure>>,
    /// One recorded click per call: (selector, button, click_count).
    pub clicks: std::sync::Mutex<Vec<(String, MouseButton, u32)>>,
    /// One recorded keystroke call per call: (selector, text).
    pub typed: std::sync::Mutex<Vec<(String, String)>>,
    /// One recorded selector per Enter leg.
    pub entered: std::sync::Mutex<Vec<String>>,
    /// Captures recorded (also the next capture's byte tag, as [`StubSession`]).
    pub captures: AtomicUsize,
}

impl StubHandle {
    /// A handle over one id.
    #[must_use]
    pub fn new(id: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            url: std::sync::Mutex::new("about:blank".to_string()),
            title: std::sync::Mutex::new(String::new()),
            navigations: AtomicUsize::new(0),
            closes: AtomicUsize::new(0),
            listener: std::sync::Mutex::new(None),
            blocked: std::sync::Mutex::new(None),
            blocked_during: std::sync::Mutex::new(None),
            interaction_error: std::sync::Mutex::new(None),
            clicks: std::sync::Mutex::new(Vec::new()),
            typed: std::sync::Mutex::new(Vec::new()),
            entered: std::sync::Mutex::new(Vec::new()),
            captures: AtomicUsize::new(0),
        }
    }

    /// Fire the disconnect listener (the test's "Chromium died").
    pub fn disconnect(&self) {
        if let Ok(listener) = self.listener.lock()
            && let Some(listener) = listener.clone()
        {
            listener();
        }
    }

    /// Script the per-op refusal window (the test's "the gate refused one request this
    /// op triggered"). The next window-opening verb clears it.
    pub fn script_blocked(&self, reason: &str) {
        if let Ok(mut blocked) = self.blocked.lock() {
            *blocked = Some(reason.to_string());
        }
    }

    /// Script the interaction failure every click/type/Enter answers while set.
    pub fn script_interaction_error(&self, failure: InteractionFailure) {
        if let Ok(mut scripted) = self.interaction_error.lock() {
            *scripted = Some(failure);
        }
    }

    /// Script the mid-op gate refusal: the next window-opening verb RECORDS this rule
    /// when it finishes (the pump's news for an op that triggered a refused request).
    pub fn script_blocked_during(&self, reason: &str) {
        if let Ok(mut scripted) = self.blocked_during.lock() {
            *scripted = Some(reason.to_string());
        }
    }

    /// The scripted interaction failure, if one is set.
    #[must_use]
    pub fn interaction_error_answer(&self) -> Option<InteractionFailure> {
        self.interaction_error
            .lock()
            .ok()
            .and_then(|scripted| scripted.clone())
    }

    /// THE BEGIN-OP DISCIPLINE (TS `beginOp`): window-opening verbs clear the slot; the
    /// Enter leg deliberately does not (one window for the whole typing verb).
    fn begin_op(&self) {
        if let Ok(mut blocked) = self.blocked.lock() {
            *blocked = None;
        }
    }

    /// THE PUMP'S NEWS (TS `blockedNavigation()`'s write side): a window-opening verb
    /// records the scripted mid-op rule when it finishes, so the registry's post-verb
    /// read reports it exactly like the Chromium gate's pump would.
    fn record_window(&self) {
        if let Ok(rule) = self.blocked_during.lock()
            && let Some(rule) = rule.clone()
            && let Ok(mut blocked) = self.blocked.lock()
        {
            *blocked = Some(rule);
        }
    }
}

impl std::fmt::Debug for StubHandle {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("StubHandle")
            .field("id", &self.id)
            .field("navigations", &self.navigations)
            .field("closes", &self.closes)
            .finish_non_exhaustive()
    }
}

impl InstanceHandle for StubHandle {
    fn navigate_url(&self, url: &str, _timeout_ms: u64) -> BoxFuture<'_, Result<(), EngineError>> {
        self.navigations.fetch_add(1, Ordering::SeqCst);
        self.begin_op();

        if let Ok(mut current) = self.url.lock() {
            *current = url.to_string();
        }

        self.record_window();

        done(Ok(()))
    }

    fn navigate_source(
        &self,
        source: &PageSource,
        _timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), EngineError>> {
        self.navigations.fetch_add(1, Ordering::SeqCst);
        self.begin_op();

        if let Ok(mut current) = self.url.lock() {
            *current = match source {
                PageSource::Url(url) => url.clone(),
                PageSource::Html { .. } => "about:blank".to_string(),
                PageSource::File(path) => format!("file://{}", path.display()),
            };
        }

        self.record_window();

        done(Ok(()))
    }

    fn url(&self) -> BoxFuture<'_, Result<String, EngineError>> {
        done(Ok(self
            .url
            .lock()
            .map(|url| url.clone())
            .unwrap_or_default()))
    }

    fn title(&self) -> BoxFuture<'_, Result<String, EngineError>> {
        done(Ok(self
            .title
            .lock()
            .map(|title| title.clone())
            .unwrap_or_default()))
    }

    fn blocked_navigation(&self) -> Option<String> {
        self.blocked.lock().ok().and_then(|blocked| blocked.clone())
    }

    fn on_disconnect(&self, listener: DisconnectListener) {
        if let Ok(mut slot) = self.listener.lock() {
            *slot = Some(listener);
        }
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        self.closes.fetch_add(1, Ordering::SeqCst);

        done(())
    }

    // THE W4 EXTENSION — canned capture/geometry answers and scripted interaction legs.

    fn capture(&self, spec: &CaptureSpec) -> BoxFuture<'_, Result<CapturedImage, EngineError>> {
        let tag = self.captures.fetch_add(1, Ordering::SeqCst) as u8;

        done(Ok(CapturedImage {
            data: canned_png(tag),
            mime: match spec.kind {
                CaptureSpecKind::Png => "image/png",
                CaptureSpecKind::Jpeg => "image/jpeg",
            },
        }))
    }

    fn settle(&self, _wait: &SettleRequest) -> BoxFuture<'_, Result<(), EngineError>> {
        done(Ok(()))
    }

    fn measure(&self) -> BoxFuture<'_, Result<DocumentSize, EngineError>> {
        done(Ok(DocumentSize {
            width: 1280,
            height: 720,
        }))
    }

    fn set_viewport(&self, _width: u32, _height: u32) -> BoxFuture<'_, Result<(), EngineError>> {
        done(Ok(()))
    }

    fn scroll_to(&self, _x: f64, _y: f64) -> BoxFuture<'_, Result<(), EngineError>> {
        done(Ok(()))
    }

    fn click(
        &self,
        selector: &str,
        button: MouseButton,
        click_count: u32,
        _timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.begin_op();

        if let Ok(mut clicks) = self.clicks.lock() {
            clicks.push((selector.to_string(), button, click_count));
        }

        // The pump's news lands BEFORE the scripted failure is answered: a click whose
        // navigation was refused still carries the rule (TS `:707-717`), and the failure
        // verdict only replaces the RESULT, not the window.
        self.record_window();

        done(match self.interaction_error_answer() {
            Some(failure) => Err(failure),
            None => Ok(()),
        })
    }

    fn type_into(
        &self,
        selector: &str,
        text: &str,
        _timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.begin_op();

        if let Ok(mut typed) = self.typed.lock() {
            typed.push((selector.to_string(), text.to_string()));
        }

        // As `click`: the window's news lands before the scripted failure verdict.
        self.record_window();

        done(match self.interaction_error_answer() {
            Some(failure) => Err(failure),
            None => Ok(()),
        })
    }

    fn press_enter(
        &self,
        selector: &str,
        _timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        // NO begin_op: the Enter leg shares the keystrokes' window (TS runs both in one
        // `handle.type` call), so a refusal the typing recorded must survive the Enter.
        if let Ok(mut entered) = self.entered.lock() {
            entered.push(selector.to_string());
        }

        done(match self.interaction_error_answer() {
            Some(failure) => Err(failure),
            None => Ok(()),
        })
    }
}

/// The registry-side box around a [`StubHandle`]: the launcher keeps the `Arc`, so the
/// test's `last_handle` and the registry's handle share one state.
struct SharedStubHandle(Arc<StubHandle>);

impl InstanceHandle for SharedStubHandle {
    fn navigate_url(&self, url: &str, timeout_ms: u64) -> BoxFuture<'_, Result<(), EngineError>> {
        self.0.navigate_url(url, timeout_ms)
    }

    fn navigate_source(
        &self,
        source: &PageSource,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), EngineError>> {
        self.0.navigate_source(source, timeout_ms)
    }

    fn url(&self) -> BoxFuture<'_, Result<String, EngineError>> {
        self.0.url()
    }

    fn title(&self) -> BoxFuture<'_, Result<String, EngineError>> {
        self.0.title()
    }

    fn blocked_navigation(&self) -> Option<String> {
        self.0.blocked_navigation()
    }

    fn on_disconnect(&self, listener: DisconnectListener) {
        self.0.on_disconnect(listener);
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        self.0.close()
    }

    fn capture(&self, spec: &CaptureSpec) -> BoxFuture<'_, Result<CapturedImage, EngineError>> {
        self.0.capture(spec)
    }

    fn settle(&self, wait: &SettleRequest) -> BoxFuture<'_, Result<(), EngineError>> {
        self.0.settle(wait)
    }

    fn measure(&self) -> BoxFuture<'_, Result<DocumentSize, EngineError>> {
        self.0.measure()
    }

    fn set_viewport(&self, width: u32, height: u32) -> BoxFuture<'_, Result<(), EngineError>> {
        self.0.set_viewport(width, height)
    }

    fn scroll_to(&self, x: f64, y: f64) -> BoxFuture<'_, Result<(), EngineError>> {
        self.0.scroll_to(x, y)
    }

    fn click(
        &self,
        selector: &str,
        button: MouseButton,
        click_count: u32,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.0.click(selector, button, click_count, timeout_ms)
    }

    fn type_into(
        &self,
        selector: &str,
        text: &str,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.0.type_into(selector, text, timeout_ms)
    }

    fn press_enter(
        &self,
        selector: &str,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.0.press_enter(selector, timeout_ms)
    }
}

/// A stub launcher: hands out [`StubHandle`]s in order and records launches.
#[derive(Debug, Default)]
pub struct StubLauncher {
    /// How many launches ran.
    pub launches: AtomicUsize,
    /// The last launch spec.
    pub last_spec: std::sync::Mutex<Option<LaunchSpec>>,
    /// The most recent handle (tests reach it to fire a disconnect or set a title).
    pub last_handle: std::sync::Mutex<Option<Arc<StubHandle>>>,
}

impl InstanceLauncher for StubLauncher {
    fn launch(
        &self,
        spec: &LaunchSpec,
    ) -> BoxFuture<'_, Result<Box<dyn InstanceHandle>, EngineError>> {
        self.launches.fetch_add(1, Ordering::SeqCst);

        if let Ok(mut last) = self.last_spec.lock() {
            *last = Some(spec.clone());
        }

        let id = format!("stub-{}", self.launches.load(Ordering::SeqCst));
        let handle = Arc::new(StubHandle::new(id));

        if let Ok(mut last) = self.last_handle.lock() {
            *last = Some(Arc::clone(&handle));
        }

        done(Ok(
            Box::new(SharedStubHandle(Arc::clone(&handle))) as Box<dyn InstanceHandle>
        ))
    }
}

/// The viewport type re-exported for stub consumers that build specs.
pub type StubViewport = ViewportSpec;
