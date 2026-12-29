//! The stub implementations of the trait seams: [`StubEngine`] (a capture engine that
//! records what was opened and answers canned captures) and [`StubLauncher`] (an instance
//! launcher over [`StubHandle`]s). They exist so the tool waves and this crate's own tests
//! can drive the WHOLE lifecycle — open/capture/close, start/navigate/kill — without
//! Chromium and without the network (the crate's test rule).
//!
//! The stubs are deterministic: every recorded call is observable through the counters
//! and the canned answers, so a test asserts exact values.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

use super::actionability::OperationDeadline;

use futures_util::future::{BoxFuture, FutureExt, ready};

use chromiumoxide::cdp::browser_protocol::input::DispatchMouseEventParams;

use super::capture::{
    CaptureSpecKind, Clip, ElementCaptureSpec, PageSource, ViewportSpec, WaitUntil,
    element_clip_result, viewport_within,
};
use super::chromium::{click_command_plan_with_modifiers, mouse_move_command};
use super::keyboard::{KeyEventPlan, KeyModifiers, KeySpec, TypeTextSpec, text_event_plan};
use super::logs::{BrowserLogReceipt, BrowserObservability, LogKind};
use super::pages::{
    PageCloseOutcome, PageInfo, PageLookupError, PageRegistry, PopupOpened, PopupPosture,
};
use super::pointer::{ClickAtSpec, DragEvent, DragSpec, HoverSpec, drag_event_plan};
use super::pool::{PooledBrowser, launch_key};
use super::scroll::{ScrollReport, ScrollSpec, ScrollState, scroll_destination};
use super::selection::SelectOptionSpec;
use super::snapshot::{SnapshotPage, SnapshotSpec, page_utf8};
use super::state::{
    BrowserStateLoadReceipt, BrowserStateSaveReceipt, BrowserStorageState, read_storage_state,
    storage_origin_for_url, write_storage_state,
};
use super::upload::{FileInputBatchSpec, FileInputSpec};
use super::{
    BrowserEngine, BrowserSession, BrowserSession as _Session, CaptureSpec, CapturedImage,
    DialogPolicy, DisconnectListener, DocumentSize, EngineError, InstanceHandle, InstanceLauncher,
    InteractionFailure, LaunchSpec, MouseButton, NavigationOptions, NavigationState, OpenRequest,
    OperationEvents, SettleRequest, scroll_offset_result,
};

/// An immediately-ready future, boxed once so every stub method reads as a value.
fn done<T: Send + 'static>(value: T) -> BoxFuture<'static, T> {
    ready(value).boxed()
}

// A canned document offset is not an honest model of an arbitrary selected element. Refuse the
// container form instead of pretending that a window scroll succeeded; live Chromium implements it.
fn stub_container_scroll_error() -> EngineError {
    EngineError::new(
        "browser stub does not support container scrolling; no element scroll offset was changed.",
    )
}

fn viewport_within_for_stub(spec: &ViewportSpec) -> Result<(), EngineError> {
    viewport_within(spec).map_err(EngineError::new)
}

/// One canned capture answer: the PNG signature plus one payload byte, so a test can pin
/// the exact bytes without a browser (the fitter, W3, never runs on stubs).
fn canned_png(tag: u8) -> Vec<u8> {
    vec![0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A, tag]
}

/// A readable PNG header padded to an exact byte length. Fit-ladder tests use 100-byte untiled
/// images to miss a 24-byte target and 24-byte fallback bands to succeed on that target.
fn canned_png_sized(width: u32, height: u32, length: usize) -> Vec<u8> {
    let mut data = vec![0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A];
    data.extend_from_slice(&[0x00, 0x00, 0x00, 0x0D, 0x49, 0x48, 0x44, 0x52]);
    data.extend_from_slice(&width.to_be_bytes());
    data.extend_from_slice(&height.to_be_bytes());
    data.extend_from_slice(&[0x08, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00]);
    data.resize(length.max(24), 0);
    data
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
    /// Scripted main-frame document origin `(scrollX, scrollY)` in CSS pixels.
    pub scroll_offset: std::sync::Mutex<(f64, f64)>,
    /// Element requests and their deterministic clip/error answers.
    pub element_captures: std::sync::Mutex<Vec<ElementCaptureSpec>>,
    pub element_clip: std::sync::Mutex<Option<Clip>>,
    pub element_error: std::sync::Mutex<Option<EngineError>>,
    /// Canned full observation text returned for either snapshot mode/selector.
    pub snapshot_content: std::sync::Mutex<String>,
    pub snapshot_error: std::sync::Mutex<Option<EngineError>>,
    /// Complete scripted geometry for explicit S2 scrolling.
    pub scroll_state: std::sync::Mutex<ScrollState>,
    /// Actual emulated geometry, updated by band fallback resizes.
    viewport: std::sync::Mutex<ViewportSpec>,
}

impl StubSession {
    /// A session over one request.
    #[must_use]
    pub fn new(request: OpenRequest) -> Self {
        Self {
            request: request.clone(),
            captures: AtomicUsize::new(0),
            closes: AtomicUsize::new(0),
            scroll_offset: std::sync::Mutex::new((0.0, 0.0)),
            element_captures: std::sync::Mutex::new(Vec::new()),
            element_clip: std::sync::Mutex::new(None),
            element_error: std::sync::Mutex::new(None),
            snapshot_content: std::sync::Mutex::new(String::new()),
            snapshot_error: std::sync::Mutex::new(None),
            scroll_state: std::sync::Mutex::new(ScrollState {
                viewport_width: f64::from(request.viewport.width),
                viewport_height: f64::from(request.viewport.height),
                scroll_width: f64::from(request.viewport.width),
                scroll_height: f64::from(request.viewport.height),
                ..ScrollState::default()
            }),
            viewport: std::sync::Mutex::new(request.viewport),
        }
    }

    fn stored_viewport(&self) -> ViewportSpec {
        self.viewport
            .lock()
            .map(|viewport| *viewport)
            .unwrap_or_default()
    }

    /// Script the full text used by subsequent text and ARIA snapshot calls.
    pub fn script_snapshot(&self, content: &str) {
        if let Ok(mut current) = self.snapshot_content.lock() {
            *current = content.to_string();
        }
    }

    pub fn script_snapshot_error(&self, error: EngineError) {
        if let Ok(mut scripted) = self.snapshot_error.lock() {
            *scripted = Some(error);
        }
    }

    pub fn script_scroll_state(&self, state: ScrollState) {
        if let Ok(mut current) = self.scroll_state.lock() {
            *current = state;
        }
        if let Ok(mut offset) = self.scroll_offset.lock() {
            *offset = (state.x, state.y);
        }
    }

    /// Script the main-frame origin returned by the next read-only offset call.
    pub fn script_scroll_offset(&self, x: f64, y: f64) {
        if let Ok(mut offset) = self.scroll_offset.lock() {
            *offset = (x, y);
        }
    }

    /// Script the document-relative clip returned by the next element measurement.
    pub fn script_element_clip(&self, clip: Clip) {
        if let Ok(mut current) = self.element_clip.lock() {
            *current = Some(clip);
        }
        if let Ok(mut error) = self.element_error.lock() {
            *error = None;
        }
    }

    /// Script an honest missing/ambiguous/hidden/oversized element refusal.
    pub fn script_element_error(&self, error: EngineError) {
        if let Ok(mut current) = self.element_error.lock() {
            *current = Some(error);
        }
    }

    /// Return every element request in rung order for exact selector/encoding assertions.
    pub fn element_capture_specs(&self) -> Vec<ElementCaptureSpec> {
        self.element_captures
            .lock()
            .map(|specs| specs.clone())
            .unwrap_or_default()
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

    fn capture_element(
        &self,
        spec: &ElementCaptureSpec,
    ) -> BoxFuture<'_, Result<CapturedImage, EngineError>> {
        if let Err(error) = spec.validate() {
            return done(Err(error));
        }
        if let Ok(mut captures) = self.element_captures.lock() {
            captures.push(spec.clone());
        }
        if let Some(error) = self
            .element_error
            .lock()
            .ok()
            .and_then(|error| error.clone())
        {
            return done(Err(error));
        }

        let selector = spec.selector.trim().to_owned();
        let clip = self
            .element_clip
            .lock()
            .ok()
            .and_then(|clip| *clip)
            .unwrap_or(Clip {
                x: 0.0,
                y: 0.0,
                width: 100.0,
                height: 100.0,
            });
        let measured = serde_json::json!({
            "status": "ready",
            "x": clip.x,
            "y": clip.y,
            "width": clip.width,
            "height": clip.height,
        });
        let clip = match element_clip_result(&measured, &selector) {
            Ok(clip) => clip,
            Err(error) => return done(Err(error)),
        };
        if let Ok(mut offset) = self.scroll_offset.lock() {
            *offset = (clip.x, clip.y);
        }

        // Reuse the ordinary stub rung only after the element intent and exact clip have been
        // recorded; the selector request itself is never replaced by a viewport capture.
        self.capture(&CaptureSpec {
            kind: spec.kind,
            scale: spec.scale,
            quality: spec.quality,
            clip: Some(clip),
            full_page: false,
        })
    }

    fn settle(&self, _wait: &SettleRequest) -> BoxFuture<'_, Result<(), EngineError>> {
        done(Ok(()))
    }

    fn measure(&self) -> BoxFuture<'_, Result<DocumentSize, EngineError>> {
        let viewport = self.stored_viewport();
        done(Ok(DocumentSize {
            width: u64::from(viewport.width),
            height: u64::from(viewport.height),
        }))
    }

    fn set_viewport(&self, width: u32, height: u32) -> BoxFuture<'_, Result<(), EngineError>> {
        let mut viewport = self.stored_viewport();
        viewport.width = width;
        viewport.height = height;
        if let Ok(mut current) = self.viewport.lock() {
            *current = viewport;
        }
        if let Ok(mut state) = self.scroll_state.lock() {
            state.viewport_width = f64::from(width);
            state.viewport_height = f64::from(height);
        }
        done(Ok(()))
    }

    fn current_viewport(&self) -> BoxFuture<'_, Result<ViewportSpec, EngineError>> {
        done(Ok(self.stored_viewport()))
    }

    fn scroll_to(&self, x: f64, y: f64) -> BoxFuture<'_, Result<(), EngineError>> {
        if let Ok(mut offset) = self.scroll_offset.lock() {
            *offset = (x, y);
        }
        if let Ok(mut state) = self.scroll_state.lock() {
            state.x = x;
            state.y = y;
        }
        done(Ok(()))
    }

    fn scroll_offset(&self) -> BoxFuture<'_, Result<(f64, f64), EngineError>> {
        let (x, y) = self
            .scroll_offset
            .lock()
            .map(|offset| *offset)
            .unwrap_or((0.0, 0.0));
        done(scroll_offset_result(
            x,
            y,
            "browser could not read the stub session scroll offset",
        ))
    }

    fn snapshot(&self, spec: &SnapshotSpec) -> BoxFuture<'_, Result<SnapshotPage, EngineError>> {
        if let Err(error) = spec.validate() {
            return done(Err(error));
        }
        if let Ok(error) = self.snapshot_error.lock()
            && let Some(error) = error.clone()
        {
            return done(Err(error));
        }
        let content = self
            .snapshot_content
            .lock()
            .map(|content| content.clone())
            .unwrap_or_default();
        done(page_utf8(&content, spec.max_bytes, spec.offset))
    }

    fn scroll(&self, spec: &ScrollSpec) -> BoxFuture<'_, Result<ScrollReport, EngineError>> {
        let result = (|| {
            if spec.container.is_some() {
                return Err(stub_container_scroll_error());
            }
            let state = self
                .scroll_state
                .lock()
                .map(|state| *state)
                .map_err(|_| EngineError::new("browser stub scroll state is poisoned"))?;
            let (x, y) = scroll_destination(spec, state)?;
            let next = ScrollState { x, y, ..state }.clamped().validate()?;
            if let Ok(mut current) = self.scroll_state.lock() {
                *current = next;
            }
            if let Ok(mut offset) = self.scroll_offset.lock() {
                *offset = (next.x, next.y);
            }
            Ok(next.report())
        })();
        done(result)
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
    /// The id the launcher minted (internal; the registry mints `browser-<uuid>` itself).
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
    /// Current per-operation dialog/popup news and the scripted news applied by `record_window`.
    pub events: std::sync::Mutex<OperationEvents>,
    pub events_during: std::sync::Mutex<Option<OperationEvents>>,
    /// Current/scripted navigation state used to pin post-interaction report ordering.
    pub navigation: std::sync::Mutex<NavigationState>,
    pub navigation_during: std::sync::Mutex<Option<NavigationState>>,
    /// The policy selected by the latest click/type call; the next operation resets it.
    pub dialog_policy: std::sync::Mutex<DialogPolicy>,
    /// Optional document changes applied during an operation, after the pre-op URL read.
    pub url_during: std::sync::Mutex<Option<String>>,
    pub title_during: std::sync::Mutex<Option<String>>,
    /// Read/wait counters used by deterministic registry ordering tests.
    pub url_reads: AtomicUsize,
    pub title_reads: AtomicUsize,
    pub navigation_waits: AtomicUsize,
    pub reads_while_pending: AtomicUsize,
    /// Deterministic paused-clock advances and timeout arguments for whole-operation budget tests.
    pub type_advance_ms: AtomicU64,
    pub enter_advance_ms: AtomicU64,
    /// Deterministic stage delays for openPage cancellation, primary selection, viewport merge and
    /// resize atomicity tests. They use Tokio's paused clock and never affect production Chromium.
    pub open_page_advance_ms: AtomicU64,
    pub select_primary_advance_ms: AtomicU64,
    pub viewport_read_advance_ms: AtomicU64,
    pub resize_advance_ms: AtomicU64,
    /// Optional deterministic resize failure, used to prove precommit generation preservation.
    resize_error: std::sync::Mutex<Option<EngineError>>,
    /// Receipt-stage delays are armed explicitly for whole-operation deadline tests. They apply
    /// before the registry's synchronous primary/viewport commit.
    receipt_url_read_advance_ms: AtomicU64,
    receipt_title_read_advance_ms: AtomicU64,
    receipt_viewport_read_advance_ms: AtomicU64,
    receipt_stage_pending: AtomicBool,
    receipt_stage: AtomicBool,
    pub type_timeouts: std::sync::Mutex<Vec<u64>>,
    pub enter_timeouts: std::sync::Mutex<Vec<u64>>,
    /// Scripted main-frame document origin `(scrollX, scrollY)` in CSS pixels.
    pub scroll_offset: std::sync::Mutex<(f64, f64)>,
    /// Element requests and deterministic clip/error answers for live registry captures.
    pub element_captures: std::sync::Mutex<Vec<ElementCaptureSpec>>,
    pub element_clip: std::sync::Mutex<Option<Clip>>,
    pub element_error: std::sync::Mutex<Option<EngineError>>,
    /// Canned full observation and complete explicit-scroll geometry.
    pub snapshot_content: std::sync::Mutex<String>,
    pub scroll_state: std::sync::Mutex<ScrollState>,
    /// Independent element geometry keyed by the strict container selector. Document scroll state
    /// and window offsets are deliberately separate so container calls cannot move the window.
    container_scroll_states: std::sync::Mutex<std::collections::HashMap<String, ScrollState>>,
    /// The scripted interaction failure (W4): every click/type/Enter answers it while set.
    pub interaction_error: std::sync::Mutex<Option<InteractionFailure>>,
    /// One recorded click per call: (selector, button, click_count).
    pub clicks: std::sync::Mutex<Vec<(String, MouseButton, u32)>>,
    /// Modifier bits from each selector click, including the all-false compatibility default.
    pub click_modifiers: std::sync::Mutex<Vec<(String, KeyModifiers)>>,
    /// Viewport-coordinate requests and their exact CDP press/release plans.
    pub click_at_specs: std::sync::Mutex<Vec<ClickAtSpec>>,
    pub click_at_plans: std::sync::Mutex<Vec<Vec<DispatchMouseEventParams>>>,
    pub click_at_moves: std::sync::Mutex<Vec<DispatchMouseEventParams>>,
    /// One recorded keystroke call per call: (selector, text).
    pub typed: std::sync::Mutex<Vec<(String, String)>>,
    /// One recorded selector per Enter leg.
    pub entered: std::sync::Mutex<Vec<String>>,
    /// Pure command plans and optional-selector typing for S3 command-path assertions.
    pub key_plans: std::sync::Mutex<Vec<KeyEventPlan>>,
    pub typed_plans: std::sync::Mutex<Vec<KeyEventPlan>>,
    pub focused_typed: std::sync::Mutex<Vec<(Option<String>, String)>>,
    /// Recorded S9 requests and pure pointer plans.
    pub hovers: std::sync::Mutex<Vec<String>>,
    pub drags: std::sync::Mutex<Vec<DragSpec>>,
    pub drag_plans: std::sync::Mutex<Vec<Vec<DragEvent>>>,
    pub attachments: std::sync::Mutex<Vec<(String, std::path::PathBuf)>>,
    /// Complete canonical path vector for each attachment batch, including multi-file calls.
    pub attachment_batches: std::sync::Mutex<Vec<(String, Vec<std::path::PathBuf>)>>,
    /// Selectors scripted as input[type=file][multiple] for deterministic multi-file refusal tests.
    pub multiple_file_inputs: std::sync::Mutex<std::collections::HashSet<String>>,
    /// Successful native-select requests and their exact one-input/one-change event counts.
    pub selections: std::sync::Mutex<Vec<SelectOptionSpec>>,
    pub selection_event_counts: std::sync::Mutex<Vec<(usize, usize)>>,
    /// Captures recorded (also the next capture's byte tag, as [`StubSession`]).
    pub captures: AtomicUsize,
    /// Exact rung order and deterministic whole-capture stage events for C2 isolation tests.
    pub capture_specs: std::sync::Mutex<Vec<CaptureSpec>>,
    pub operation_log: std::sync::Mutex<Vec<String>>,
    pub capture_advance_ms: AtomicU64,
    /// Script band-primary failures and readable fallback images without a custom handle wrapper.
    pub fit_ladder_captures: AtomicBool,
    /// Every settle request forwarded by the instance-handle path, in call order.
    pub settles: std::sync::Mutex<Vec<SettleRequest>>,
    /// Lifecycle/delay/dialog options forwarded by each URL or local-source navigation.
    pub navigation_options: std::sync::Mutex<Vec<NavigationOptions>>,
    /// Selectors the deterministic document currently has attached. An absent selector keeps
    /// `settle` pending instead of pretending that an unsupported wait succeeded.
    pub attached_selectors: std::sync::Mutex<Vec<String>>,
    /// Successful explicit openPage sources, keyed by their stable page id.
    pub page_sources: std::sync::Mutex<Vec<(String, PageSource)>>,
    /// Shared instance ledger/context. `None` only for a standalone `StubHandle::new` value;
    /// launcher-created handles always have a core and stable page id.
    core: Option<Arc<StubCore>>,
    /// Per-instance rings shared with every page through `core`; standalone handles own one ring.
    observability: Arc<BrowserObservability>,
    /// Standalone stub storage fallback; launcher-created handles use `StubCore::storage` instead.
    standalone_storage: std::sync::Mutex<BrowserStorageState>,
    page_id: String,
    root: bool,
    /// Cached actual emulated geometry, including DPR changes from live resize.
    viewport: std::sync::Mutex<ViewportSpec>,
    /// Independent joint-session history for this page. The index points at the current URL.
    history: std::sync::Mutex<Vec<String>>,
    history_index: std::sync::Mutex<usize>,
    pub reloads: AtomicUsize,
    closed: AtomicBool,
}

/// Stub browser context shared by every page. Cookies/auth live here, while URL/title/history
/// and viewport live on each `StubHandle`, giving deterministic cross-page isolation tests.
struct StubCore {
    pages: PageRegistry<StubHandle>,
    popup_posture: std::sync::Mutex<PopupPosture>,
    popup_opened: std::sync::Mutex<Vec<PopupOpened>>,
    closed: AtomicBool,
    auth: std::sync::Mutex<String>,
    observability: Arc<BrowserObservability>,
    storage: std::sync::Mutex<BrowserStorageState>,
}

/// Remove a partially opened stub page if its future is dropped after ledger insertion. Stub pages
/// own no CDP target, so synchronous ledger removal is the complete cancellation cleanup.
struct StubOpenPageGuard {
    core: Arc<StubCore>,
    page_id: String,
    armed: bool,
}

impl StubOpenPageGuard {
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for StubOpenPageGuard {
    fn drop(&mut self) {
        if self.armed {
            let _ = self.core.pages.remove(&self.page_id);
        }
    }
}

impl StubCore {
    fn new() -> Self {
        Self {
            pages: PageRegistry::new(),
            popup_posture: std::sync::Mutex::new(PopupPosture::Close),
            popup_opened: std::sync::Mutex::new(Vec::new()),
            closed: AtomicBool::new(false),
            auth: std::sync::Mutex::new(String::new()),
            observability: Arc::new(BrowserObservability::default()),
            storage: std::sync::Mutex::new(BrowserStorageState::default()),
        }
    }
}

impl StubHandle {
    /// A standalone handle over one id. Use `StubLauncher` for the shared multi-page ledger.
    #[must_use]
    pub fn new(id: impl Into<String>) -> Self {
        Self::build(id.into(), "page-1".to_string(), None, true)
    }

    fn with_core(id: String, page_id: String, core: Arc<StubCore>, root: bool) -> Self {
        Self::build(id, page_id, Some(core), root)
    }

    fn build(id: String, page_id: String, core: Option<Arc<StubCore>>, root: bool) -> Self {
        let observability = core
            .as_ref()
            .map(|core| Arc::clone(&core.observability))
            .unwrap_or_default();
        Self {
            id,
            url: std::sync::Mutex::new("about:blank".to_string()),
            title: std::sync::Mutex::new(String::new()),
            navigations: AtomicUsize::new(0),
            closes: AtomicUsize::new(0),
            listener: std::sync::Mutex::new(None),
            blocked: std::sync::Mutex::new(None),
            blocked_during: std::sync::Mutex::new(None),
            events: std::sync::Mutex::new(OperationEvents::default()),
            events_during: std::sync::Mutex::new(None),
            navigation: std::sync::Mutex::new(NavigationState::default()),
            navigation_during: std::sync::Mutex::new(None),
            dialog_policy: std::sync::Mutex::new(DialogPolicy::Dismiss),
            url_during: std::sync::Mutex::new(None),
            title_during: std::sync::Mutex::new(None),
            url_reads: AtomicUsize::new(0),
            title_reads: AtomicUsize::new(0),
            navigation_waits: AtomicUsize::new(0),
            reads_while_pending: AtomicUsize::new(0),
            type_advance_ms: AtomicU64::new(0),
            enter_advance_ms: AtomicU64::new(0),
            open_page_advance_ms: AtomicU64::new(0),
            select_primary_advance_ms: AtomicU64::new(0),
            viewport_read_advance_ms: AtomicU64::new(0),
            resize_advance_ms: AtomicU64::new(0),
            resize_error: std::sync::Mutex::new(None),
            receipt_url_read_advance_ms: AtomicU64::new(0),
            receipt_title_read_advance_ms: AtomicU64::new(0),
            receipt_viewport_read_advance_ms: AtomicU64::new(0),
            receipt_stage_pending: AtomicBool::new(false),
            receipt_stage: AtomicBool::new(false),
            type_timeouts: std::sync::Mutex::new(Vec::new()),
            enter_timeouts: std::sync::Mutex::new(Vec::new()),
            scroll_offset: std::sync::Mutex::new((0.0, 0.0)),
            element_captures: std::sync::Mutex::new(Vec::new()),
            element_clip: std::sync::Mutex::new(None),
            element_error: std::sync::Mutex::new(None),
            snapshot_content: std::sync::Mutex::new(String::new()),
            scroll_state: std::sync::Mutex::new(ScrollState {
                viewport_width: 1280.0,
                viewport_height: 720.0,
                scroll_width: 1280.0,
                scroll_height: 720.0,
                ..ScrollState::default()
            }),
            container_scroll_states: std::sync::Mutex::new(std::collections::HashMap::new()),
            interaction_error: std::sync::Mutex::new(None),
            clicks: std::sync::Mutex::new(Vec::new()),
            click_modifiers: std::sync::Mutex::new(Vec::new()),
            click_at_specs: std::sync::Mutex::new(Vec::new()),
            click_at_plans: std::sync::Mutex::new(Vec::new()),
            click_at_moves: std::sync::Mutex::new(Vec::new()),
            typed: std::sync::Mutex::new(Vec::new()),
            entered: std::sync::Mutex::new(Vec::new()),
            key_plans: std::sync::Mutex::new(Vec::new()),
            typed_plans: std::sync::Mutex::new(Vec::new()),
            focused_typed: std::sync::Mutex::new(Vec::new()),
            hovers: std::sync::Mutex::new(Vec::new()),
            drags: std::sync::Mutex::new(Vec::new()),
            drag_plans: std::sync::Mutex::new(Vec::new()),
            attachments: std::sync::Mutex::new(Vec::new()),
            attachment_batches: std::sync::Mutex::new(Vec::new()),
            multiple_file_inputs: std::sync::Mutex::new(std::collections::HashSet::new()),
            selections: std::sync::Mutex::new(Vec::new()),
            selection_event_counts: std::sync::Mutex::new(Vec::new()),
            captures: AtomicUsize::new(0),
            capture_specs: std::sync::Mutex::new(Vec::new()),
            operation_log: std::sync::Mutex::new(Vec::new()),
            capture_advance_ms: AtomicU64::new(0),
            fit_ladder_captures: AtomicBool::new(false),
            settles: std::sync::Mutex::new(Vec::new()),
            navigation_options: std::sync::Mutex::new(Vec::new()),
            attached_selectors: std::sync::Mutex::new(Vec::new()),
            page_sources: std::sync::Mutex::new(Vec::new()),
            core,
            observability,
            standalone_storage: std::sync::Mutex::new(BrowserStorageState::default()),
            page_id,
            root,
            viewport: std::sync::Mutex::new(ViewportSpec::default()),
            history: std::sync::Mutex::new(vec!["about:blank".to_string()]),
            history_index: std::sync::Mutex::new(0),
            reloads: AtomicUsize::new(0),
            closed: AtomicBool::new(false),
        }
    }

    fn page_identifier(&self) -> &str {
        &self.page_id
    }

    /// Return the raw stub page for deterministic test inspection (the production trait remains
    /// the object-safe selection adapter).
    #[must_use]
    pub fn page_handle(&self, page_id: &str) -> Option<Arc<StubHandle>> {
        self.core.as_ref()?.pages.get(page_id).ok()
    }

    fn stored_viewport(&self) -> ViewportSpec {
        self.viewport
            .lock()
            .map(|viewport| *viewport)
            .unwrap_or_default()
    }

    fn record_operation(&self, event: impl Into<String>) {
        if let Ok(mut log) = self.operation_log.lock() {
            log.push(event.into());
        }
    }

    /// Script a paused-clock delay inside every capture rung.
    pub fn script_capture_advance(&self, delay_ms: u64) {
        self.capture_advance_ms.store(delay_ms, Ordering::SeqCst);
    }

    /// Fail the next/scripted resize without changing its cached geometry.
    pub fn script_resize_error(&self, error: EngineError) {
        if let Ok(mut slot) = self.resize_error.lock() {
            *slot = Some(error);
        }
    }

    /// Arm URL/title/viewport delays for the next receipt-preparation stage. The delays begin
    /// immediately, before select/resize can publish its synchronous registry commit.
    pub fn script_receipt_stage(&self, url_ms: u64, title_ms: u64, viewport_ms: u64) {
        self.receipt_url_read_advance_ms
            .store(url_ms, Ordering::SeqCst);
        self.receipt_title_read_advance_ms
            .store(title_ms, Ordering::SeqCst);
        self.receipt_viewport_read_advance_ms
            .store(viewport_ms, Ordering::SeqCst);
        self.receipt_stage_pending.store(false, Ordering::SeqCst);
        self.receipt_stage.store(true, Ordering::Release);
    }

    fn activate_receipt_stage(&self) {
        if self.receipt_stage_pending.swap(false, Ordering::AcqRel) {
            self.receipt_stage.store(true, Ordering::Release);
        }
    }

    /// Reset the deterministic receipt-stage fixture between independent operations.
    pub fn clear_receipt_stage(&self) {
        self.receipt_stage.store(false, Ordering::SeqCst);
        self.receipt_stage_pending.store(false, Ordering::SeqCst);
    }

    /// Enable readable multi-rung answers: every band primary fails, and every viewport fallback
    /// returns an exact 24-byte image while untiled single captures remain 100 bytes.
    pub fn script_fit_ladder_captures(&self) {
        self.fit_ladder_captures.store(true, Ordering::SeqCst);
    }

    pub fn captured_specs(&self) -> Vec<CaptureSpec> {
        self.capture_specs
            .lock()
            .map(|specs| specs.clone())
            .unwrap_or_default()
    }

    pub fn operation_events_log(&self) -> Vec<String> {
        self.operation_log
            .lock()
            .map(|log| log.clone())
            .unwrap_or_default()
    }

    pub fn clear_operation_log(&self) {
        if let Ok(mut log) = self.operation_log.lock() {
            log.clear();
        }
    }

    fn push_history(&self, url: String) {
        if let Ok(mut history) = self.history.lock()
            && let Ok(mut index) = self.history_index.lock()
        {
            let next = *index + 1;
            history.truncate(next);
            history.push(url);
            *index = history.len() - 1;
        }
    }

    fn set_current_url(&self, url: String) {
        if let Ok(mut current) = self.url.lock() {
            *current = url.clone();
        }
        self.push_history(url);
    }

    /// Shared stub authentication/cookie state. Every page sees the same value while their
    /// document state remains independent.
    pub fn set_auth(&self, value: &str) {
        if let Some(core) = &self.core
            && let Ok(mut auth) = core.auth.lock()
        {
            *auth = value.to_string();
        }
    }

    #[must_use]
    pub fn auth(&self) -> String {
        self.core
            .as_ref()
            .and_then(|core| core.auth.lock().ok().map(|auth| auth.clone()))
            .unwrap_or_default()
    }

    fn current_storage(&self) -> BrowserStorageState {
        if let Some(core) = &self.core {
            return core
                .storage
                .lock()
                .map(|storage| storage.clone())
                .unwrap_or_default();
        }
        self.standalone_storage
            .lock()
            .map(|storage| storage.clone())
            .unwrap_or_default()
    }

    fn replace_storage(&self, state: BrowserStorageState) {
        if let Some(core) = &self.core {
            if let Ok(mut storage) = core.storage.lock() {
                *storage = state;
            }
        } else if let Ok(mut storage) = self.standalone_storage.lock() {
            *storage = state;
        }
    }

    /// Script a complete context snapshot for deterministic S10 save/load tests.
    pub fn script_storage_state(&self, state: BrowserStorageState) {
        self.replace_storage(state);
    }

    #[must_use]
    pub fn storage_state(&self) -> BrowserStorageState {
        self.current_storage()
    }

    /// Append one deterministic entry to this instance's shared S8 ring.
    pub fn record_log(&self, kind: LogKind, message: &str, url: Option<String>) {
        self.observability
            .record(kind, self.page_identifier(), message, url);
    }

    /// Deterministic popup simulation for unit/live-contract tests. Keep mode returns the new
    /// page; Close mode records D5's popupClosed receipt and returns `None`.
    pub async fn open_popup(
        &self,
        url: &str,
        title: &str,
    ) -> Result<Option<PageInfo>, EngineError> {
        let Some(core) = self.core.as_ref() else {
            return Err(EngineError::new(
                "standalone stub has no shared page context.",
            ));
        };
        if core.closed.load(Ordering::Acquire) {
            return Err(EngineError::new("browser instance is closed."));
        }
        let posture = core
            .popup_posture
            .lock()
            .map(|posture| *posture)
            .unwrap_or_default();
        if posture == PopupPosture::Close {
            if let Ok(mut events) = self.events.lock() {
                if events.popup_closed.len() < super::MAX_POPUP_REPORTS {
                    events.popup_closed.push(url.to_string());
                }
            }
            return Ok(None);
        }

        let viewport = self.stored_viewport();
        let (_, page) = core.pages.insert_with(|page_id| {
            StubHandle::with_core(
                format!("stub-popup-{page_id}"),
                page_id,
                Arc::clone(core),
                false,
            )
        })?;
        page.set_current_url(url.to_string());
        if let Ok(mut current) = page.title.lock() {
            *current = title.to_string();
        }
        if let Ok(mut current) = page.viewport.lock() {
            *current = viewport;
        }
        if let Ok(mut opened) = core.popup_opened.lock() {
            if opened.len() < super::MAX_POPUP_REPORTS {
                opened.push(PopupOpened::new(page.page_identifier(), url));
            }
        }
        Ok(Some(PageInfo {
            id: page.page_identifier().to_string(),
            url: url.to_string(),
            title: title.to_string(),
            primary: core.pages.primary_id().as_deref() == Some(page.page_identifier()),
        }))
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

    /// Script dialog/popup news for the next window-opening operation.
    pub fn script_operation_events(&self, events: OperationEvents) {
        if let Ok(mut scripted) = self.events_during.lock() {
            *scripted = Some(events);
        }
    }

    /// Script navigation state for the next window-opening operation.
    pub fn script_navigation(&self, state: NavigationState) {
        if let Ok(mut scripted) = self.navigation_during.lock() {
            *scripted = Some(state);
        }
    }

    /// Script a document change that becomes visible during the next operation.
    pub fn script_document(&self, url: &str, title: &str) {
        if let Ok(mut current) = self.url_during.lock() {
            *current = Some(url.to_string());
        }
        if let Ok(mut current) = self.title_during.lock() {
            *current = Some(title.to_string());
        }
    }

    /// Script the main-frame origin returned by the next read-only offset call.
    pub fn script_scroll_offset(&self, x: f64, y: f64) {
        if let Ok(mut offset) = self.scroll_offset.lock() {
            *offset = (x, y);
        }
    }

    /// Script the document-relative clip returned by the next element measurement.
    pub fn script_element_clip(&self, clip: Clip) {
        if let Ok(mut current) = self.element_clip.lock() {
            *current = Some(clip);
        }
        if let Ok(mut error) = self.element_error.lock() {
            *error = None;
        }
    }

    /// Script an honest missing/ambiguous/hidden/oversized element refusal.
    pub fn script_element_error(&self, error: EngineError) {
        if let Ok(mut current) = self.element_error.lock() {
            *current = Some(error);
        }
    }

    /// Return every element request in rung order for exact selector/encoding assertions.
    pub fn element_capture_specs(&self) -> Vec<ElementCaptureSpec> {
        self.element_captures
            .lock()
            .map(|specs| specs.clone())
            .unwrap_or_default()
    }

    /// Mark one CSS selector attached in this stub page. Wait tests can then assert the exact
    /// attached-state request without adding a browser or a wall-clock-dependent DOM.
    pub fn attach_selector(&self, selector: &str) {
        if let Ok(mut attached) = self.attached_selectors.lock()
            && !attached.iter().any(|current| current == selector)
        {
            attached.push(selector.to_string());
        }
    }

    /// Script whether one file-input selector has the HTML multiple attribute.
    pub fn script_multiple_file_input(&self, selector: &str, multiple: bool) {
        if let Ok(mut inputs) = self.multiple_file_inputs.lock() {
            if multiple {
                inputs.insert(selector.to_string());
            } else {
                inputs.remove(selector);
            }
        }
    }

    /// Advance the stub's Tokio clock by deterministic stage durations. Tests use a paused Tokio
    /// clock, so the registry sees the exact remaining budget at the optional Enter leg.
    pub fn script_operation_advance(&self, type_ms: u64, enter_ms: u64) {
        self.type_advance_ms.store(type_ms, Ordering::SeqCst);
        self.enter_advance_ms.store(enter_ms, Ordering::SeqCst);
    }

    /// Script the full observation returned by subsequent snapshot calls.
    pub fn script_snapshot(&self, content: &str) {
        if let Ok(mut current) = self.snapshot_content.lock() {
            *current = content.to_string();
        }
    }

    /// Script complete geometry for deterministic S2 destination/report assertions.
    pub fn script_scroll_state(&self, state: ScrollState) {
        if let Ok(mut current) = self.scroll_state.lock() {
            *current = state;
        }
        if let Ok(mut offset) = self.scroll_offset.lock() {
            *offset = (state.x, state.y);
        }
    }

    /// Script one selector's actual element geometry. Each selector has independent offsets, so
    /// repeated stub calls exercise destination/clamping without mutating document scroll state.
    pub fn script_container_scroll_state(&self, selector: &str, state: ScrollState) {
        if let Ok(mut states) = self.container_scroll_states.lock() {
            states.insert(selector.to_string(), state);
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

    fn history_step(&self, forward: bool) -> BoxFuture<'_, Result<(), EngineError>> {
        self.begin_op();
        let result = (|| {
            let history = self
                .history
                .lock()
                .map(|history| history.clone())
                .map_err(|_| EngineError::new("browser stub history is poisoned"))?;
            let mut index = self
                .history_index
                .lock()
                .map_err(|_| EngineError::new("browser stub history index is poisoned"))?;
            let next = if forward {
                index.saturating_add(1)
            } else {
                index.checked_sub(1).ok_or_else(|| {
                    EngineError::new(format!(
                        "browser page \"{}\" has no back history.",
                        self.page_identifier()
                    ))
                })?
            };
            if next >= history.len() {
                return Err(EngineError::new(if forward {
                    format!(
                        "browser page \"{}\" has no forward history.",
                        self.page_identifier()
                    )
                } else {
                    format!(
                        "browser page \"{}\" has no back history.",
                        self.page_identifier()
                    )
                }));
            }
            *index = next;
            let url = history[next].clone();
            if let Ok(mut current) = self.url.lock() {
                *current = url.clone();
            }
            self.navigations.fetch_add(1, Ordering::SeqCst);
            if let Ok(mut navigation) = self.navigation.lock() {
                *navigation = NavigationState {
                    pending: false,
                    committed: true,
                    url: Some(url),
                };
            }
            Ok(())
        })();
        done(result)
    }

    fn type_text_impl(
        &self,
        selector: Option<String>,
        text: String,
        dialog: DialogPolicy,
        record_focused: bool,
    ) -> Result<(), InteractionFailure> {
        self.begin_op();
        if let Ok(mut policy) = self.dialog_policy.lock() {
            *policy = dialog;
        }
        let plan = text_event_plan(&text).map_err(InteractionFailure::Other)?;
        if let Ok(mut plans) = self.typed_plans.lock() {
            plans.push(plan);
        }
        // The optional-selector API records its selector (including `None` for focus). The legacy
        // `type_into` API opted out of this log and retains only its separate explicit `typed` log.
        if record_focused && let Ok(mut typed) = self.focused_typed.lock() {
            typed.push((selector.clone(), text.clone()));
        }
        // Preserve the legacy explicitly-selected log consumed by A4/A10 registry tests.
        if let Some(selector) = selector
            && let Ok(mut typed) = self.typed.lock()
        {
            typed.push((selector, text));
        }
        self.record_window();
        match self.interaction_error_answer() {
            Some(failure) => Err(failure),
            None => Ok(()),
        }
    }

    /// Async stub typing stage with a deterministic paused-clock advance. The advance models time
    /// spent in actionability/focus/dispatch; no log or action is written after budget exhaustion.
    async fn type_text_with_deadline(
        &self,
        selector: Option<String>,
        text: String,
        dialog: DialogPolicy,
        timeout_ms: u64,
        record_focused: bool,
    ) -> Result<(), InteractionFailure> {
        let deadline = OperationDeadline::new(timeout_ms);
        if let Ok(mut timeouts) = self.type_timeouts.lock() {
            timeouts.push(timeout_ms);
        }
        if deadline.is_expired() {
            return Err(deadline.interaction_timeout());
        }
        let advance = self.type_advance_ms.load(Ordering::SeqCst);
        if advance > 0 {
            // Tokio's paused clock advances one extra millisecond when a sleep timer wakes.
            // Subtract that wake-up tick so the scripted stage models exactly `advance` milliseconds.
            tokio::time::sleep(std::time::Duration::from_millis(advance.saturating_sub(1))).await;
        }
        if deadline.is_expired() {
            return Err(deadline.interaction_timeout());
        }
        self.type_text_impl(selector, text, dialog, record_focused)
    }

    /// Async Enter stage. It deliberately does not call `begin_op`, preserving the shared typing
    /// refusal/event window while honoring the remaining operation budget.
    async fn press_enter_with_deadline(
        &self,
        selector: &str,
        timeout_ms: u64,
    ) -> Result<(), InteractionFailure> {
        let deadline = OperationDeadline::new(timeout_ms);
        if let Ok(mut timeouts) = self.enter_timeouts.lock() {
            timeouts.push(timeout_ms);
        }
        if deadline.is_expired() {
            return Err(deadline.interaction_timeout());
        }
        let advance = self.enter_advance_ms.load(Ordering::SeqCst);
        if advance > 0 {
            // Keep the Enter stage on the same exact paused-clock budget as the typing stage.
            tokio::time::sleep(std::time::Duration::from_millis(advance.saturating_sub(1))).await;
        }
        if deadline.is_expired() {
            return Err(deadline.interaction_timeout());
        }

        // The empty selector is the focused-Enter sentinel; the stub records it without
        // introducing a selector focus or a second operation window.
        if let Ok(mut entered) = self.entered.lock() {
            entered.push(selector.to_string());
        }
        if let Ok(plan) = (KeySpec {
            key: "Enter".to_string(),
            modifiers: Default::default(),
        })
        .event_plan()
            && let Ok(mut plans) = self.key_plans.lock()
        {
            plans.push(plan);
        }
        match self.interaction_error_answer() {
            Some(failure) => Err(failure),
            None => Ok(()),
        }
    }

    /// THE BEGIN-OP DISCIPLINE (TS `beginOp`): window-opening verbs clear the slot; the
    /// Enter leg deliberately does not (one window for the whole typing verb).
    fn begin_op(&self) {
        if let Some(core) = &self.core
            && let Ok(mut opened) = core.popup_opened.lock()
        {
            opened.clear();
        }
        if let Ok(mut blocked) = self.blocked.lock() {
            *blocked = None;
        }
        if let Ok(mut events) = self.events.lock() {
            *events = OperationEvents::default();
        }
        if let Ok(mut navigation) = self.navigation.lock() {
            *navigation = NavigationState::default();
        }
        if let Ok(mut policy) = self.dialog_policy.lock() {
            *policy = DialogPolicy::Dismiss;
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
        if let Ok(mut scripted) = self.events_during.lock()
            && let Some(events) = scripted.take()
            && let Ok(mut current) = self.events.lock()
        {
            *current = events;
        }
        if let Ok(mut scripted) = self.navigation_during.lock()
            && let Some(state) = scripted.take()
            && let Ok(mut current) = self.navigation.lock()
        {
            *current = state;
        }
        if let Ok(mut scripted) = self.url_during.lock()
            && let Some(url) = scripted.take()
            && let Ok(mut current) = self.url.lock()
        {
            *current = url;
        }
        if let Ok(mut scripted) = self.title_during.lock()
            && let Some(title) = scripted.take()
            && let Ok(mut current) = self.title.lock()
        {
            *current = title;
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
    fn stable_page_id(&self) -> Option<String> {
        Some(self.page_id.clone())
    }

    fn navigate_url(&self, url: &str, timeout_ms: u64) -> BoxFuture<'_, Result<(), EngineError>> {
        self.navigate_url_with_options(url, timeout_ms, &NavigationOptions::default())
    }

    fn navigate_url_with_options(
        &self,
        url: &str,
        _timeout_ms: u64,
        options: &NavigationOptions,
    ) -> BoxFuture<'_, Result<(), EngineError>> {
        let url = url.to_string();
        let options = options.clone();
        async move {
            self.navigations.fetch_add(1, Ordering::SeqCst);
            self.begin_op();
            if let Ok(mut policy) = self.dialog_policy.lock() {
                *policy = options.dialog.clone();
            }
            if let Ok(mut recorded) = self.navigation_options.lock() {
                recorded.push(options.clone());
            }

            self.set_current_url(url.clone());
            if let Ok(mut navigation) = self.navigation.lock() {
                navigation.pending = false;
                navigation.committed = true;
                navigation.url = Some(url);
            }

            self.record_window();
            if options.delay_ms > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(options.delay_ms)).await;
            }
            Ok(())
        }
        .boxed()
    }

    fn navigate_source(
        &self,
        source: &PageSource,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), EngineError>> {
        self.navigate_source_with_options(source, timeout_ms, &NavigationOptions::default())
    }

    fn navigate_source_with_options(
        &self,
        source: &PageSource,
        _timeout_ms: u64,
        options: &NavigationOptions,
    ) -> BoxFuture<'_, Result<(), EngineError>> {
        let source = source.clone();
        let options = options.clone();
        async move {
            self.begin_op();
            if let Ok(mut policy) = self.dialog_policy.lock() {
                *policy = options.dialog.clone();
            }
            if matches!(&source, PageSource::Html { .. }) && options.wait_until != WaitUntil::Load {
                return Err(EngineError::new(
                    "browser html navigation supports only waitUntil \"load\"; set_content has no separate domcontentloaded/networkidle lifecycle wait.",
                ));
            }
            self.navigations.fetch_add(1, Ordering::SeqCst);
            if let Ok(mut recorded) = self.navigation_options.lock() {
                recorded.push(options.clone());
            }

            let navigated_url = match &source {
                PageSource::Url(url) => url.clone(),
                PageSource::Html { .. } => "about:blank".to_string(),
                PageSource::File(path) => format!("file://{}", path.display()),
            };
            self.set_current_url(navigated_url.clone());
            if let Ok(mut navigation) = self.navigation.lock() {
                navigation.pending = false;
                navigation.committed = true;
                navigation.url = Some(navigated_url);
            }

            self.record_window();
            if matches!(source, PageSource::Html { .. }) {
                // HTML uses the same settlement primitive as Chromium; URL/file only delay once.
                self.settle(&SettleRequest {
                    wait_for_selector: None,
                    delay_ms: options.delay_ms,
                })
                .await?;
            } else if options.delay_ms > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(options.delay_ms)).await;
            }
            Ok(())
        }
        .boxed()
    }

    fn url(&self) -> BoxFuture<'_, Result<String, EngineError>> {
        let receipt_advance = if self.receipt_stage.load(Ordering::Acquire) {
            self.receipt_url_read_advance_ms.load(Ordering::SeqCst)
        } else {
            0
        };
        async move {
            if receipt_advance > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(receipt_advance)).await;
            }
            self.url_reads.fetch_add(1, Ordering::SeqCst);
            if self.navigation_state().pending {
                self.reads_while_pending.fetch_add(1, Ordering::SeqCst);
            }
            Ok(self.url.lock().map(|url| url.clone()).unwrap_or_default())
        }
        .boxed()
    }

    fn title(&self) -> BoxFuture<'_, Result<String, EngineError>> {
        let receipt_advance = if self.receipt_stage.load(Ordering::Acquire) {
            self.receipt_title_read_advance_ms.load(Ordering::SeqCst)
        } else {
            0
        };
        async move {
            if receipt_advance > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(receipt_advance)).await;
            }
            self.title_reads.fetch_add(1, Ordering::SeqCst);
            if self.navigation_state().pending {
                self.reads_while_pending.fetch_add(1, Ordering::SeqCst);
            }
            Ok(self
                .title
                .lock()
                .map(|title| title.clone())
                .unwrap_or_default())
        }
        .boxed()
    }

    fn blocked_navigation(&self) -> Option<String> {
        self.blocked.lock().ok().and_then(|blocked| blocked.clone())
    }

    fn operation_events(&self) -> OperationEvents {
        self.events
            .lock()
            .map(|events| events.clone())
            .unwrap_or_default()
    }

    fn navigation_state(&self) -> NavigationState {
        self.navigation
            .lock()
            .map(|state| state.clone())
            .unwrap_or_default()
    }

    fn drain_logs(
        &self,
        kind: LogKind,
        max_bytes: Option<usize>,
    ) -> BoxFuture<'_, Result<BrowserLogReceipt, EngineError>> {
        done(self.observability.drain(kind, max_bytes))
    }

    fn save_state(
        &self,
        path: &std::path::Path,
    ) -> BoxFuture<'_, Result<BrowserStateSaveReceipt, EngineError>> {
        let result = (|| {
            let state = self.current_storage();
            write_storage_state(path, &state)?;
            Ok(BrowserStateSaveReceipt {
                path: path.to_path_buf(),
                cookie_count: state.cookies.len(),
                origin_count: state.origins.len(),
                local_storage_count: state.local_storage_count(),
                pages_read: self.core.as_ref().map(|core| core.pages.len()).unwrap_or(1),
                pages_skipped: 0,
                file_pages_skipped: 0,
            })
        })();
        done(result)
    }

    fn load_state(
        &self,
        path: &std::path::Path,
    ) -> BoxFuture<'_, Result<BrowserStateLoadReceipt, EngineError>> {
        let result = (|| {
            let state = read_storage_state(path)?;
            let matches = |url: &str| {
                storage_origin_for_url(url)
                    .is_some_and(|origin| state.origins.iter().any(|owned| owned.origin == origin))
            };
            let mut pages_applied = 0;
            if let Some(core) = &self.core {
                for (_, page) in core.pages.entries() {
                    let url = page.url.lock().map(|url| url.clone()).unwrap_or_default();
                    if matches(&url) {
                        pages_applied += 1;
                    }
                }
            } else {
                let url = self.url.lock().map(|url| url.clone()).unwrap_or_default();
                if matches(&url) {
                    pages_applied = 1;
                }
            }
            self.replace_storage(state.clone());
            Ok(BrowserStateLoadReceipt {
                path: path.to_path_buf(),
                cookie_count: state.cookies.len(),
                origin_count: state.origins.len(),
                local_storage_count: state.local_storage_count(),
                pages_applied,
            })
        })();
        done(result)
    }

    fn wait_for_navigation(&self, _timeout: std::time::Duration) -> BoxFuture<'_, ()> {
        async move {
            self.navigation_waits.fetch_add(1, Ordering::SeqCst);
        }
        .boxed()
    }

    fn on_disconnect(&self, listener: DisconnectListener) {
        if let Ok(mut slot) = self.listener.lock() {
            *slot = Some(listener);
        }
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        if self.root {
            self.close_instance()
        } else {
            let page_id = self.page_identifier().to_string();
            async move {
                let _ = self.close_page(&page_id).await;
            }
            .boxed()
        }
    }

    fn close_instance(&self) -> BoxFuture<'_, ()> {
        async move {
            let Some(core) = self.core.as_ref() else {
                self.closes.fetch_add(1, Ordering::SeqCst);
                self.closed.store(true, Ordering::Release);
                return;
            };
            if core.closed.swap(true, Ordering::AcqRel) {
                return;
            }
            for page in core.pages.clear() {
                page.closed.store(true, Ordering::Release);
                page.closes.fetch_add(1, Ordering::SeqCst);
            }
        }
        .boxed()
    }

    fn close_page(&self, page_id: &str) -> BoxFuture<'_, Result<PageCloseOutcome, EngineError>> {
        let page_id = page_id.to_string();
        async move {
            let core = self
                .core
                .as_ref()
                .ok_or_else(|| EngineError::new("standalone stub has no shared page context."))?;
            let removal = core
                .pages
                .remove(&page_id)
                .map_err(PageLookupError::into_engine_error)?;
            removal.removed.closed.store(true, Ordering::Release);
            removal.removed.closes.fetch_add(1, Ordering::SeqCst);
            if removal.instance_closed {
                self.close_instance().await;
            }
            Ok(PageCloseOutcome {
                page_id: removal.page_id,
                primary_page_id: removal.primary_page_id,
                instance_closed: removal.instance_closed,
            })
        }
        .boxed()
    }

    fn set_popup_posture(&self, posture: PopupPosture) -> BoxFuture<'_, Result<(), EngineError>> {
        let result = self
            .core
            .as_ref()
            .ok_or_else(|| EngineError::new("standalone stub has no shared page context."))
            .map(|core| {
                if let Ok(mut current) = core.popup_posture.lock() {
                    *current = posture;
                }
            });
        done(result)
    }

    fn popup_posture(&self) -> PopupPosture {
        self.core
            .as_ref()
            .and_then(|core| core.popup_posture.lock().ok().map(|posture| *posture))
            .unwrap_or_default()
    }

    fn popup_opened(&self) -> Vec<PopupOpened> {
        self.core
            .as_ref()
            .and_then(|core| core.popup_opened.lock().ok().map(|opened| opened.clone()))
            .unwrap_or_default()
    }

    fn pages(&self) -> BoxFuture<'_, Result<Vec<PageInfo>, EngineError>> {
        let Some(core) = self.core.as_ref().map(Arc::clone) else {
            let info = PageInfo {
                id: self.page_identifier().to_string(),
                url: self.url.lock().map(|url| url.clone()).unwrap_or_default(),
                title: self
                    .title
                    .lock()
                    .map(|title| title.clone())
                    .unwrap_or_default(),
                primary: true,
            };
            return done(Ok(vec![info]));
        };
        async move {
            let primary = core.pages.primary_id();
            let mut pages = Vec::with_capacity(core.pages.len());
            for (id, page) in core.pages.entries() {
                let url = page.url().await.unwrap_or_default();
                let title = page.title().await.unwrap_or_default();
                pages.push(PageInfo {
                    id: id.clone(),
                    url,
                    title,
                    primary: primary.as_deref() == Some(id.as_str()),
                });
            }
            Ok(pages)
        }
        .boxed()
    }

    fn page(&self, page_id: &str) -> BoxFuture<'_, Result<Box<dyn InstanceHandle>, EngineError>> {
        let result = self
            .core
            .as_ref()
            .ok_or_else(|| EngineError::new("standalone stub has no shared page context."))
            .and_then(|core| {
                core.pages
                    .get(page_id)
                    .map(|page| Box::new(SharedStubHandle(page)) as Box<dyn InstanceHandle>)
                    .map_err(PageLookupError::into_engine_error)
            });
        done(result)
    }

    fn select_primary_page(
        &self,
        page_id: &str,
    ) -> BoxFuture<'_, Result<Box<dyn InstanceHandle>, EngineError>> {
        let page_id = page_id.to_string();
        let advance = self.select_primary_advance_ms.load(Ordering::SeqCst);
        async move {
            if advance > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(advance)).await;
            }
            let page = self
                .core
                .as_ref()
                .ok_or_else(|| EngineError::new("standalone stub has no shared page context."))
                .and_then(|core| {
                    core.pages
                        .select(&page_id)
                        .map_err(PageLookupError::into_engine_error)
                })?;
            page.activate_receipt_stage();
            Ok(Box::new(SharedStubHandle(page)) as Box<dyn InstanceHandle>)
        }
        .boxed()
    }

    fn open_page(
        &self,
        source: &PageSource,
        _timeout_ms: u64,
    ) -> BoxFuture<'_, Result<PageInfo, EngineError>> {
        let source = source.clone();
        let viewport = self.stored_viewport();
        async move {
            let core = self
                .core
                .as_ref()
                .ok_or_else(|| EngineError::new("standalone stub has no shared page context."))?
                .clone();
            if core.closed.load(Ordering::Acquire) {
                return Err(EngineError::new("browser instance is closed."));
            }
            let (page_id, page) = core.pages.insert_with(|page_id| {
                StubHandle::with_core(
                    format!("stub-page-{page_id}"),
                    page_id,
                    Arc::clone(&core),
                    false,
                )
            })?;
            let mut cleanup = StubOpenPageGuard {
                core: Arc::clone(&core),
                page_id: page_id.clone(),
                armed: true,
            };
            if let Ok(mut current) = page.viewport.lock() {
                *current = viewport;
            }
            let navigation = match &source {
                // Empty HTML is the no-source blank sentinel; the new stub page already starts
                // at about:blank, so no navigation is necessary.
                PageSource::Html { html, .. } if html.is_empty() => Ok(()),
                PageSource::Url(url) => page.navigate_url(url, _timeout_ms).await,
                _ => page.navigate_source(&source, _timeout_ms).await,
            };
            if let Err(error) = navigation {
                let _ = core.pages.remove(&page_id);
                return Err(error);
            }
            // Keep the cleanup guard armed across a deterministic post-insert stage so cancellation
            // tests can prove the cap slot is removed when the surrounding operation is dropped.
            let advance = self.open_page_advance_ms.load(Ordering::SeqCst);
            if advance > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(advance)).await;
            }
            if let Ok(mut sources) = self.page_sources.lock() {
                sources.push((page_id.clone(), source));
            }
            cleanup.disarm();
            Ok(PageInfo {
                id: page_id.clone(),
                url: page.url.lock().map(|url| url.clone()).unwrap_or_default(),
                title: page
                    .title
                    .lock()
                    .map(|title| title.clone())
                    .unwrap_or_default(),
                primary: false,
            })
        }
        .boxed()
    }

    fn back(&self, _timeout_ms: u64) -> BoxFuture<'_, Result<(), EngineError>> {
        self.history_step(false)
    }

    fn forward(&self, _timeout_ms: u64) -> BoxFuture<'_, Result<(), EngineError>> {
        self.history_step(true)
    }

    fn reload(&self, _timeout_ms: u64) -> BoxFuture<'_, Result<(), EngineError>> {
        self.begin_op();
        let url = self.url.lock().map(|url| url.clone()).unwrap_or_default();
        self.navigations.fetch_add(1, Ordering::SeqCst);
        self.reloads.fetch_add(1, Ordering::SeqCst);
        if let Ok(mut navigation) = self.navigation.lock() {
            *navigation = NavigationState {
                pending: false,
                committed: true,
                url: Some(url),
            };
        }
        done(Ok(()))
    }

    // THE W4 EXTENSION — canned capture/geometry answers and scripted interaction legs.

    fn capture(&self, spec: &CaptureSpec) -> BoxFuture<'_, Result<CapturedImage, EngineError>> {
        let tag = self.captures.fetch_add(1, Ordering::SeqCst) as u8;
        let advance = self.capture_advance_ms.load(Ordering::SeqCst);
        let fit_ladder = self.fit_ladder_captures.load(Ordering::SeqCst);
        let spec = spec.clone();
        if let Ok(mut specs) = self.capture_specs.lock() {
            specs.push(spec.clone());
        }
        self.record_operation("capture");

        async move {
            if advance > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(advance)).await;
            }
            if fit_ladder {
                if spec.clip.is_some() {
                    // BandCapturer turns this primary error into its resize/scroll/viewport fallback.
                    return Err(EngineError::new("scripted band primary capture failure"));
                }
                let viewport = self.stored_viewport();
                let length = if spec.full_page { 100 } else { 24 };
                return Ok(CapturedImage {
                    data: canned_png_sized(viewport.width, viewport.height, length),
                    mime: match spec.kind {
                        CaptureSpecKind::Png => "image/png",
                        CaptureSpecKind::Jpeg => "image/jpeg",
                    },
                });
            }

            Ok(CapturedImage {
                data: canned_png(tag),
                mime: match spec.kind {
                    CaptureSpecKind::Png => "image/png",
                    CaptureSpecKind::Jpeg => "image/jpeg",
                },
            })
        }
        .boxed()
    }

    fn capture_element(
        &self,
        spec: &ElementCaptureSpec,
    ) -> BoxFuture<'_, Result<CapturedImage, EngineError>> {
        if let Err(error) = spec.validate() {
            return done(Err(error));
        }
        if let Ok(mut captures) = self.element_captures.lock() {
            captures.push(spec.clone());
        }
        if let Some(error) = self
            .element_error
            .lock()
            .ok()
            .and_then(|error| error.clone())
        {
            return done(Err(error));
        }

        let selector = spec.selector.trim().to_owned();
        let clip = self
            .element_clip
            .lock()
            .ok()
            .and_then(|clip| *clip)
            .unwrap_or(Clip {
                x: 0.0,
                y: 0.0,
                width: 100.0,
                height: 100.0,
            });
        let measured = serde_json::json!({
            "status": "ready",
            "x": clip.x,
            "y": clip.y,
            "width": clip.width,
            "height": clip.height,
        });
        let clip = match element_clip_result(&measured, &selector) {
            Ok(clip) => clip,
            Err(error) => return done(Err(error)),
        };
        if let Ok(mut offset) = self.scroll_offset.lock() {
            *offset = (clip.x, clip.y);
        }

        // Reuse the ordinary stub rung only after the element intent and exact clip have been
        // recorded; the selector request itself is never replaced by a viewport capture.
        self.capture(&CaptureSpec {
            kind: spec.kind,
            scale: spec.scale,
            quality: spec.quality,
            clip: Some(clip),
            full_page: false,
        })
    }

    fn settle(&self, wait: &SettleRequest) -> BoxFuture<'_, Result<(), EngineError>> {
        let wait = wait.clone();
        self.record_operation("settle");
        async move {
            if let Ok(mut settles) = self.settles.lock() {
                settles.push(wait.clone());
            }
            if let Some(selector) = wait.wait_for_selector.as_deref() {
                // Attached-state semantics: an absent element remains pending and is bounded by
                // the registry's caller deadline; it is never reported as a false success.
                loop {
                    let attached = self
                        .attached_selectors
                        .lock()
                        .map(|attached| attached.iter().any(|current| current == selector))
                        .unwrap_or(false);
                    if attached {
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                }
            }
            if wait.delay_ms > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(wait.delay_ms)).await;
            }
            Ok(())
        }
        .boxed()
    }

    fn measure(&self) -> BoxFuture<'_, Result<DocumentSize, EngineError>> {
        let viewport = self.stored_viewport();
        done(Ok(DocumentSize {
            width: u64::from(viewport.width),
            height: u64::from(viewport.height),
        }))
    }

    fn set_viewport(&self, width: u32, height: u32) -> BoxFuture<'_, Result<(), EngineError>> {
        self.record_operation(format!("set_viewport:{width}x{height}"));
        let mut viewport = self.stored_viewport();
        viewport.width = width;
        viewport.height = height;
        if let Ok(mut current) = self.viewport.lock() {
            *current = viewport;
        }
        if let Ok(mut state) = self.scroll_state.lock() {
            state.viewport_width = f64::from(width);
            state.viewport_height = f64::from(height);
        }
        done(Ok(()))
    }

    fn current_viewport(&self) -> BoxFuture<'_, Result<ViewportSpec, EngineError>> {
        let advance = self.viewport_read_advance_ms.load(Ordering::SeqCst);
        let receipt_advance = if self.receipt_stage.load(Ordering::Acquire) {
            self.receipt_viewport_read_advance_ms.load(Ordering::SeqCst)
        } else {
            0
        };
        async move {
            if advance > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(advance)).await;
            }
            if receipt_advance > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(receipt_advance)).await;
            }
            Ok(self.stored_viewport())
        }
        .boxed()
    }

    fn resize(&self, viewport: ViewportSpec) -> BoxFuture<'_, Result<(), EngineError>> {
        let advance = self.resize_advance_ms.load(Ordering::SeqCst);
        self.record_operation(format!(
            "resize:{}x{}x{}",
            viewport.width, viewport.height, viewport.device_scale_factor
        ));
        async move {
            if advance > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(advance)).await;
            }
            if let Some(error) = self
                .resize_error
                .lock()
                .ok()
                .and_then(|error| error.clone())
            {
                return Err(error);
            }
            viewport_within_for_stub(&viewport).map(|()| {
                if let Ok(mut current) = self.viewport.lock() {
                    *current = viewport;
                }
                if let Ok(mut state) = self.scroll_state.lock() {
                    state.viewport_width = f64::from(viewport.width);
                    state.viewport_height = f64::from(viewport.height);
                }
                self.activate_receipt_stage();
            })
        }
        .boxed()
    }

    fn resize_with_timeout(
        &self,
        viewport: ViewportSpec,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), EngineError>> {
        if timeout_ms == 0 {
            return done(Err(EngineError::new(format!(
                "browser resize timed out after {timeout_ms} ms."
            ))));
        }
        self.resize(viewport)
    }

    fn scroll_to(&self, x: f64, y: f64) -> BoxFuture<'_, Result<(), EngineError>> {
        if let Ok(mut offset) = self.scroll_offset.lock() {
            *offset = (x, y);
        }
        if let Ok(mut state) = self.scroll_state.lock() {
            state.x = x;
            state.y = y;
        }
        done(Ok(()))
    }

    fn scroll_offset(&self) -> BoxFuture<'_, Result<(f64, f64), EngineError>> {
        let (x, y) = self
            .scroll_offset
            .lock()
            .map(|offset| *offset)
            .unwrap_or((0.0, 0.0));
        done(scroll_offset_result(
            x,
            y,
            "browser could not read the stub instance scroll offset",
        ))
    }

    fn snapshot(
        &self,
        spec: &SnapshotSpec,
    ) -> BoxFuture<'_, Result<SnapshotPage, InteractionFailure>> {
        if let Err(error) = spec.validate() {
            return done(Err(InteractionFailure::Other(error)));
        }
        if let Some(failure) = self.interaction_error_answer() {
            return done(Err(failure));
        }
        let content = self
            .snapshot_content
            .lock()
            .map(|content| content.clone())
            .unwrap_or_default();
        done(page_utf8(&content, spec.max_bytes, spec.offset).map_err(InteractionFailure::Other))
    }

    fn scroll(&self, spec: &ScrollSpec) -> BoxFuture<'_, Result<ScrollReport, InteractionFailure>> {
        self.begin_op();
        let result = (|| {
            if let Some(selector) = spec.container.as_deref() {
                let state = self
                    .container_scroll_states
                    .lock()
                    .map_err(|_| EngineError::new("browser stub container state is poisoned"))?
                    .get(selector)
                    .copied()
                    .ok_or_else(|| {
                        EngineError::new(format!(
                            "browser stub has no container state for selector {selector:?}; script the element or use Chromium."
                        ))
                    })?;
                let state = state.validate_container()?;
                if state.scroll_width <= state.viewport_width
                    && state.scroll_height <= state.viewport_height
                {
                    return Err(EngineError::new(format!(
                        "browser scroll container {selector:?} is not scrollable; scrollWidth/scrollHeight must exceed clientWidth/clientHeight on at least one axis."
                    )));
                }
                let (x, y) = scroll_destination(spec, state)?;
                let next = ScrollState { x, y, ..state }
                    .clamped()
                    .validate_container()?;
                if let Ok(mut states) = self.container_scroll_states.lock() {
                    states.insert(selector.to_string(), next);
                }
                // DOCUMENT STATE AND WINDOW OFFSETS ARE INTENTIONALLY UNTOUCHED. The legacy
                // receipt still reports the document while the additive receipt reports `next`.
                let document = self
                    .scroll_state
                    .lock()
                    .map(|state| *state)
                    .map_err(|_| EngineError::new("browser stub scroll state is poisoned"))?;
                let mut report = document.report();
                report.container = Some(next.container_report(selector));
                self.record_window();
                return Ok(report);
            }
            let state = self
                .scroll_state
                .lock()
                .map(|state| *state)
                .map_err(|_| EngineError::new("browser stub scroll state is poisoned"))?;
            let (x, y) = scroll_destination(spec, state)?;
            let next = ScrollState { x, y, ..state }.clamped().validate()?;
            if let Ok(mut current) = self.scroll_state.lock() {
                *current = next;
            }
            if let Ok(mut offset) = self.scroll_offset.lock() {
                *offset = (next.x, next.y);
            }
            self.record_window();
            Ok(next.report())
        })();
        done(match self.interaction_error_answer() {
            Some(failure) => Err(failure),
            None => result.map_err(InteractionFailure::Other),
        })
    }

    fn scroll_with_timeout(
        &self,
        spec: &ScrollSpec,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<ScrollReport, InteractionFailure>> {
        // The deterministic stub completes synchronously, so a positive budget preserves the full
        // document/container spec while zero is side-effect free.
        if timeout_ms == 0 {
            return done(Err(InteractionFailure::TimedOut {
                timeout_ms,
                last: None,
                absent: false,
            }));
        }
        self.scroll(spec)
    }

    fn click(
        &self,
        selector: &str,
        button: MouseButton,
        click_count: u32,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.click_modified_with_dialog(
            selector,
            button,
            click_count,
            timeout_ms,
            KeyModifiers::default(),
            DialogPolicy::Dismiss,
        )
    }

    fn click_with_dialog(
        &self,
        selector: &str,
        button: MouseButton,
        click_count: u32,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.click_modified_with_dialog(
            selector,
            button,
            click_count,
            timeout_ms,
            KeyModifiers::default(),
            dialog,
        )
    }

    fn click_modified_with_dialog(
        &self,
        selector: &str,
        button: MouseButton,
        click_count: u32,
        timeout_ms: u64,
        modifiers: KeyModifiers,
        dialog: DialogPolicy,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        let deadline = OperationDeadline::new(timeout_ms);
        if deadline.is_expired() {
            return done(Err(deadline.interaction_timeout()));
        }
        self.begin_op();
        if let Ok(mut policy) = self.dialog_policy.lock() {
            *policy = dialog;
        }
        if let Ok(mut clicks) = self.clicks.lock() {
            clicks.push((selector.to_string(), button, click_count));
        }
        if let Ok(mut recorded) = self.click_modifiers.lock() {
            recorded.push((selector.to_string(), modifiers));
        }
        self.record_window();
        done(match self.interaction_error_answer() {
            Some(failure) => Err(failure),
            None => Ok(()),
        })
    }

    fn select_option(
        &self,
        spec: &SelectOptionSpec,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        let deadline = OperationDeadline::new(timeout_ms);
        if deadline.is_expired() {
            return done(Err(deadline.interaction_timeout()));
        }
        self.begin_op();
        if let Ok(mut policy) = self.dialog_policy.lock() {
            *policy = dialog;
        }
        let result = spec
            .validate()
            .map_err(InteractionFailure::Other)
            .and_then(|()| {
                if let Some(failure) = self.interaction_error_answer() {
                    return Err(failure);
                }
                if let Ok(mut selections) = self.selections.lock() {
                    selections.push(spec.clone());
                }
                if let Ok(mut counts) = self.selection_event_counts.lock() {
                    // The deterministic receipt models the script's one input and one change dispatch.
                    counts.push((1, 1));
                }
                Ok(())
            });
        self.record_window();
        done(result)
    }

    fn click_at(
        &self,
        spec: &ClickAtSpec,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        let deadline = OperationDeadline::new(timeout_ms);
        if deadline.is_expired() {
            return done(Err(deadline.interaction_timeout()));
        }
        self.begin_op();
        if let Ok(mut policy) = self.dialog_policy.lock() {
            *policy = dialog;
        }
        let result = spec
            .validate()
            .map_err(InteractionFailure::Other)
            .and_then(|()| {
                let count = if spec.double_click { 2 } else { 1 };
                let plan = click_command_plan_with_modifiers(
                    spec.x,
                    spec.y,
                    spec.button,
                    count,
                    spec.modifiers,
                )
                .map_err(EngineError::new)
                .map_err(InteractionFailure::Other)?;
                let movement = mouse_move_command(spec.x, spec.y, spec.modifiers)
                    .map_err(EngineError::new)
                    .map_err(InteractionFailure::Other)?;
                if let Some(failure) = self.interaction_error_answer() {
                    return Err(failure);
                }
                if let Ok(mut specs) = self.click_at_specs.lock() {
                    specs.push(spec.clone());
                }
                if let Ok(mut plans) = self.click_at_plans.lock() {
                    plans.push(plan);
                }
                if let Ok(mut moves) = self.click_at_moves.lock() {
                    moves.push(movement);
                }
                Ok(())
            });
        self.record_window();
        done(result)
    }

    fn type_into(
        &self,
        selector: &str,
        text: &str,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.type_into_with_dialog(selector, text, timeout_ms, DialogPolicy::Dismiss)
    }

    fn type_into_with_dialog(
        &self,
        selector: &str,
        text: &str,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        let selector = selector.to_string();
        let text = text.to_string();

        async move {
            self.type_text_with_deadline(Some(selector), text, dialog, timeout_ms, false)
                .await
        }
        .boxed()
    }

    fn press_enter(
        &self,
        selector: &str,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        let selector = selector.to_string();

        async move { self.press_enter_with_deadline(&selector, timeout_ms).await }.boxed()
    }

    fn press_key(
        &self,
        spec: &KeySpec,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.press_key_with_dialog(spec, timeout_ms, DialogPolicy::Dismiss)
    }

    fn press_key_with_dialog(
        &self,
        spec: &KeySpec,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        let deadline = OperationDeadline::new(timeout_ms);
        if deadline.is_expired() {
            return done(Err(deadline.interaction_timeout()));
        }
        self.begin_op();
        if let Ok(mut policy) = self.dialog_policy.lock() {
            *policy = dialog;
        }
        let result = spec
            .event_plan()
            .map_err(InteractionFailure::Other)
            .map(|plan| {
                if let Ok(mut plans) = self.key_plans.lock() {
                    plans.push(plan);
                }
            });
        self.record_window();
        done(result.and_then(|()| match self.interaction_error_answer() {
            Some(failure) => Err(failure),
            None => Ok(()),
        }))
    }

    fn type_text(
        &self,
        spec: &TypeTextSpec,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.type_text_with_dialog(spec, timeout_ms, DialogPolicy::Dismiss)
    }

    fn type_text_with_dialog(
        &self,
        spec: &TypeTextSpec,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        let spec = spec.clone();

        async move {
            self.type_text_with_deadline(spec.selector, spec.text, dialog, timeout_ms, true)
                .await
        }
        .boxed()
    }

    fn hover(
        &self,
        spec: &HoverSpec,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        let deadline = OperationDeadline::new(timeout_ms);
        if deadline.is_expired() {
            return done(Err(deadline.interaction_timeout()));
        }
        self.begin_op();
        if let Ok(mut hovers) = self.hovers.lock() {
            hovers.push(spec.selector.clone());
        }
        self.record_window();
        done(match self.interaction_error_answer() {
            Some(failure) => Err(failure),
            None => Ok(()),
        })
    }

    fn drag(
        &self,
        spec: &DragSpec,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        let deadline = OperationDeadline::new(timeout_ms);
        if deadline.is_expired() {
            return done(Err(deadline.interaction_timeout()));
        }
        self.begin_op();
        let result = spec
            .validate()
            .and_then(|()| drag_event_plan((10.0, 20.0), (110.0, 220.0), spec.steps))
            .map_err(InteractionFailure::Other)
            .map(|plan| {
                if let Ok(mut drags) = self.drags.lock() {
                    drags.push(spec.clone());
                }
                if let Ok(mut plans) = self.drag_plans.lock() {
                    plans.push(plan);
                }
            });
        self.record_window();
        done(result.and_then(|()| match self.interaction_error_answer() {
            Some(failure) => Err(failure),
            None => Ok(()),
        }))
    }

    fn attach_file(
        &self,
        spec: &FileInputSpec,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.attach_file_with_dialog(spec, timeout_ms, DialogPolicy::Dismiss)
    }

    fn attach_file_with_dialog(
        &self,
        spec: &FileInputSpec,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        let batch = FileInputBatchSpec {
            selector: spec.selector.clone(),
            paths: vec![spec.path.clone()],
        };
        self.attach_files_with_dialog(&batch, timeout_ms, dialog)
    }

    fn attach_files(
        &self,
        spec: &FileInputBatchSpec,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.attach_files_with_dialog(spec, timeout_ms, DialogPolicy::Dismiss)
    }

    fn attach_files_with_dialog(
        &self,
        spec: &FileInputBatchSpec,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        let deadline = OperationDeadline::new(timeout_ms);
        if deadline.is_expired() {
            return done(Err(deadline.interaction_timeout()));
        }
        self.begin_op();
        if let Ok(mut policy) = self.dialog_policy.lock() {
            *policy = dialog;
        }
        let result = spec
            .validate()
            .map_err(InteractionFailure::Other)
            .and_then(|paths| {
                let multiple = self
                    .multiple_file_inputs
                    .lock()
                    .map(|inputs| inputs.contains(&spec.selector))
                    .unwrap_or(false);
                if paths.len() > 1 && !multiple {
                    return Err(InteractionFailure::Other(EngineError::new(
                        "browser file attachment cannot attach multiple files to an input without the multiple attribute.",
                    )));
                }
                if let Ok(mut attachments) = self.attachments.lock() {
                    attachments.extend(
                        paths
                            .iter()
                            .cloned()
                            .map(|path| (spec.selector.clone(), path)),
                    );
                }
                if let Ok(mut batches) = self.attachment_batches.lock() {
                    batches.push((spec.selector.clone(), paths));
                }
                Ok(())
            });
        self.record_window();
        done(result.and_then(|()| match self.interaction_error_answer() {
            Some(failure) => Err(failure),
            None => Ok(()),
        }))
    }
}

/// The registry-side box around a [`StubHandle`]: the launcher keeps the `Arc`, so the
/// test's `last_handle` and the registry's handle share one state.
struct SharedStubHandle(Arc<StubHandle>);

impl InstanceHandle for SharedStubHandle {
    fn stable_page_id(&self) -> Option<String> {
        self.0.stable_page_id()
    }

    fn navigate_url(&self, url: &str, timeout_ms: u64) -> BoxFuture<'_, Result<(), EngineError>> {
        self.0.navigate_url(url, timeout_ms)
    }

    fn navigate_url_with_options(
        &self,
        url: &str,
        timeout_ms: u64,
        options: &NavigationOptions,
    ) -> BoxFuture<'_, Result<(), EngineError>> {
        self.0.navigate_url_with_options(url, timeout_ms, options)
    }

    fn navigate_source(
        &self,
        source: &PageSource,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), EngineError>> {
        self.0.navigate_source(source, timeout_ms)
    }

    fn navigate_source_with_options(
        &self,
        source: &PageSource,
        timeout_ms: u64,
        options: &NavigationOptions,
    ) -> BoxFuture<'_, Result<(), EngineError>> {
        self.0
            .navigate_source_with_options(source, timeout_ms, options)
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

    fn operation_events(&self) -> OperationEvents {
        self.0.operation_events()
    }

    fn navigation_state(&self) -> NavigationState {
        self.0.navigation_state()
    }

    fn drain_logs(
        &self,
        kind: LogKind,
        max_bytes: Option<usize>,
    ) -> BoxFuture<'_, Result<BrowserLogReceipt, EngineError>> {
        self.0.drain_logs(kind, max_bytes)
    }

    fn save_state(
        &self,
        path: &std::path::Path,
    ) -> BoxFuture<'_, Result<BrowserStateSaveReceipt, EngineError>> {
        self.0.save_state(path)
    }

    fn load_state(
        &self,
        path: &std::path::Path,
    ) -> BoxFuture<'_, Result<BrowserStateLoadReceipt, EngineError>> {
        self.0.load_state(path)
    }

    fn wait_for_navigation(&self, timeout: std::time::Duration) -> BoxFuture<'_, ()> {
        self.0.wait_for_navigation(timeout)
    }

    fn on_disconnect(&self, listener: DisconnectListener) {
        self.0.on_disconnect(listener);
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        self.0.close()
    }

    fn close_instance(&self) -> BoxFuture<'_, ()> {
        self.0.close_instance()
    }

    fn capture(&self, spec: &CaptureSpec) -> BoxFuture<'_, Result<CapturedImage, EngineError>> {
        self.0.capture(spec)
    }

    fn capture_element(
        &self,
        spec: &ElementCaptureSpec,
    ) -> BoxFuture<'_, Result<CapturedImage, EngineError>> {
        self.0.capture_element(spec)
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

    fn current_viewport(&self) -> BoxFuture<'_, Result<ViewportSpec, EngineError>> {
        self.0.current_viewport()
    }

    fn scroll_to(&self, x: f64, y: f64) -> BoxFuture<'_, Result<(), EngineError>> {
        self.0.record_operation(format!("scroll_to:{x},{y}"));
        self.0.scroll_to(x, y)
    }

    fn scroll_offset(&self) -> BoxFuture<'_, Result<(f64, f64), EngineError>> {
        self.0.scroll_offset()
    }

    fn snapshot(
        &self,
        spec: &SnapshotSpec,
    ) -> BoxFuture<'_, Result<SnapshotPage, InteractionFailure>> {
        self.0.snapshot(spec)
    }

    fn scroll(&self, spec: &ScrollSpec) -> BoxFuture<'_, Result<ScrollReport, InteractionFailure>> {
        self.0.scroll(spec)
    }

    fn scroll_with_timeout(
        &self,
        spec: &ScrollSpec,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<ScrollReport, InteractionFailure>> {
        self.0.scroll_with_timeout(spec, timeout_ms)
    }

    fn press_key(
        &self,
        spec: &KeySpec,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.0.press_key(spec, timeout_ms)
    }

    fn press_key_with_dialog(
        &self,
        spec: &KeySpec,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.0.press_key_with_dialog(spec, timeout_ms, dialog)
    }

    fn type_text(
        &self,
        spec: &TypeTextSpec,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.0.type_text(spec, timeout_ms)
    }

    fn type_text_with_dialog(
        &self,
        spec: &TypeTextSpec,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.0.type_text_with_dialog(spec, timeout_ms, dialog)
    }

    fn hover(
        &self,
        spec: &HoverSpec,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.0.hover(spec, timeout_ms)
    }

    fn drag(
        &self,
        spec: &DragSpec,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.0.drag(spec, timeout_ms)
    }

    fn attach_file(
        &self,
        spec: &FileInputSpec,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.0.attach_file(spec, timeout_ms)
    }

    fn attach_file_with_dialog(
        &self,
        spec: &FileInputSpec,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.0.attach_file_with_dialog(spec, timeout_ms, dialog)
    }

    fn attach_files(
        &self,
        spec: &FileInputBatchSpec,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.0.attach_files(spec, timeout_ms)
    }

    fn attach_files_with_dialog(
        &self,
        spec: &FileInputBatchSpec,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.0.attach_files_with_dialog(spec, timeout_ms, dialog)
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

    fn click_with_dialog(
        &self,
        selector: &str,
        button: MouseButton,
        click_count: u32,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.0
            .click_with_dialog(selector, button, click_count, timeout_ms, dialog)
    }

    fn click_modified_with_dialog(
        &self,
        selector: &str,
        button: MouseButton,
        click_count: u32,
        timeout_ms: u64,
        modifiers: KeyModifiers,
        dialog: DialogPolicy,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.0.click_modified_with_dialog(
            selector,
            button,
            click_count,
            timeout_ms,
            modifiers,
            dialog,
        )
    }

    fn select_option(
        &self,
        spec: &SelectOptionSpec,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.0.select_option(spec, timeout_ms, dialog)
    }

    fn click_at(
        &self,
        spec: &ClickAtSpec,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.0.click_at(spec, timeout_ms, dialog)
    }

    fn type_into(
        &self,
        selector: &str,
        text: &str,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.0.type_into(selector, text, timeout_ms)
    }

    fn type_into_with_dialog(
        &self,
        selector: &str,
        text: &str,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.0
            .type_into_with_dialog(selector, text, timeout_ms, dialog)
    }

    fn press_enter(
        &self,
        selector: &str,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.0.press_enter(selector, timeout_ms)
    }

    fn set_popup_posture(&self, posture: PopupPosture) -> BoxFuture<'_, Result<(), EngineError>> {
        self.0.set_popup_posture(posture)
    }

    fn popup_posture(&self) -> PopupPosture {
        self.0.popup_posture()
    }

    fn popup_opened(&self) -> Vec<PopupOpened> {
        self.0.popup_opened()
    }

    fn pages(&self) -> BoxFuture<'_, Result<Vec<PageInfo>, EngineError>> {
        self.0.pages()
    }

    fn page(&self, page_id: &str) -> BoxFuture<'_, Result<Box<dyn InstanceHandle>, EngineError>> {
        self.0.page(page_id)
    }

    fn select_primary_page(
        &self,
        page_id: &str,
    ) -> BoxFuture<'_, Result<Box<dyn InstanceHandle>, EngineError>> {
        self.0.select_primary_page(page_id)
    }

    fn open_page(
        &self,
        source: &PageSource,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<PageInfo, EngineError>> {
        self.0.open_page(source, timeout_ms)
    }

    fn close_page(&self, page_id: &str) -> BoxFuture<'_, Result<PageCloseOutcome, EngineError>> {
        self.0.close_page(page_id)
    }

    fn back(&self, timeout_ms: u64) -> BoxFuture<'_, Result<(), EngineError>> {
        self.0.back(timeout_ms)
    }

    fn forward(&self, timeout_ms: u64) -> BoxFuture<'_, Result<(), EngineError>> {
        self.0.forward(timeout_ms)
    }

    fn reload(&self, timeout_ms: u64) -> BoxFuture<'_, Result<(), EngineError>> {
        self.0.reload(timeout_ms)
    }

    fn resize(&self, viewport: ViewportSpec) -> BoxFuture<'_, Result<(), EngineError>> {
        self.0.resize(viewport)
    }

    fn resize_with_timeout(
        &self,
        viewport: ViewportSpec,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), EngineError>> {
        self.0.resize_with_timeout(viewport, timeout_ms)
    }
}

/// A stub launcher: hands out [`StubHandle`]s in order and records launches.
#[derive(Debug, Default)]
pub struct StubLauncher {
    /// How many launches ran.
    pub launches: AtomicUsize,
    /// The last launch spec.
    pub last_spec: std::sync::Mutex<Option<LaunchSpec>>,
    /// Lifecycle/delay/dialog options forwarded with the last launch.
    pub last_options: std::sync::Mutex<Option<NavigationOptions>>,
    /// The most recent handle (tests reach it to fire a disconnect or set a title).
    pub last_handle: std::sync::Mutex<Option<Arc<StubHandle>>>,
}

impl StubLauncher {
    /// Build the shared stub page without recording launch options; each launcher seam records
    /// its own exact spec before delegating here.
    fn build_handle(&self, spec: &LaunchSpec) -> Result<Arc<StubHandle>, EngineError> {
        let id = format!("stub-{}", self.launches.load(Ordering::SeqCst));
        let core = Arc::new(StubCore::new());
        let (_, handle) = core
            .pages
            .insert_with(|page_id| StubHandle::with_core(id, page_id, Arc::clone(&core), true))?;
        let initial_url = spec
            .url
            .clone()
            .unwrap_or_else(|| "about:blank".to_string());
        if let Ok(mut current) = handle.url.lock() {
            *current = initial_url.clone();
        }
        if let Ok(mut history) = handle.history.lock() {
            *history = vec![initial_url];
        }
        if let Ok(mut viewport) = handle.viewport.lock() {
            *viewport = spec.viewport;
        }
        if let Ok(mut last) = self.last_handle.lock() {
            *last = Some(Arc::clone(&handle));
        }
        Ok(handle)
    }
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
        if let Ok(mut last) = self.last_options.lock() {
            *last = Some(NavigationOptions::default());
        }

        let result = self
            .build_handle(spec)
            .map(|handle| Box::new(SharedStubHandle(handle)) as Box<dyn InstanceHandle>);
        done(result)
    }

    fn launch_with_options(
        &self,
        spec: &LaunchSpec,
        options: &NavigationOptions,
    ) -> BoxFuture<'_, Result<Box<dyn InstanceHandle>, EngineError>> {
        if options == &NavigationOptions::default() {
            return self.launch(spec);
        }
        let spec = spec.clone();
        let options = options.clone();
        async move {
            self.launches.fetch_add(1, Ordering::SeqCst);
            if let Ok(mut last) = self.last_spec.lock() {
                *last = Some(spec.clone());
            }
            if let Ok(mut last) = self.last_options.lock() {
                *last = Some(options.clone());
            }
            let handle = self.build_handle(&spec)?;
            let shared = SharedStubHandle(Arc::clone(&handle));
            if let Some(url) = spec.url.as_deref() {
                // The initial URL navigation belongs to launch and receives the options once.
                shared
                    .navigate_url_with_options(url, spec.timeout_ms, &options)
                    .await?;
            } else {
                // HTML/file and blank starts navigate/settle in the registry after launch. Install
                // the policy now without adding a navigation or delay to the blank launcher.
                handle.begin_op();
                if let Ok(mut policy) = handle.dialog_policy.lock() {
                    *policy = options.dialog.clone();
                }
            }
            Ok(Box::new(shared) as Box<dyn InstanceHandle>)
        }
        .boxed()
    }
}

/// The viewport type re-exported for stub consumers that build specs.
pub type StubViewport = ViewportSpec;
