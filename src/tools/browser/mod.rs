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
pub mod history;
pub mod hosts;
pub mod instances;
pub mod keyboard;
pub mod logs;
pub mod pages;
pub mod pointer;
pub mod pool;
pub mod scroll;
pub mod selection;
pub mod snapshot;
pub mod state;
pub mod stub;
pub mod upload;

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use futures_util::future::{BoxFuture, FutureExt};

pub use actionability::{ActionabilityFailure, InteractionFailure};
pub use capture::{
    CaptureScale, CaptureSpec, CaptureSpecKind, Clip, ColorScheme, ElementCaptureSpec, PageSource,
    ViewportPatch, ViewportSpec, WaitUntil,
};
pub use gate::{GateDecision, GatePosture, RequestGate};
pub use history::{HistoryAction, HistoryReceipt, HistoryReport};
pub use hosts::{BrowserHostMap, HostLauncher, SessionBrowserHost};
pub use instances::{BrowserRegistry, InstanceSummary, InteractionReport, ScrollInteractionReport};
pub use keyboard::{
    KeyEvent, KeyEventKind, KeyEventPlan, KeyModifiers, KeySpec, TypeTextSpec, text_event_plan,
};
pub use logs::{
    BrowserLogEntry, BrowserLogReceipt, BrowserObservability, DEFAULT_LOG_MAX_BYTES,
    LOG_ENTRY_MAX_BYTES, LOG_KIND_MAX_BYTES, LOG_KIND_MAX_ENTRIES, LogKind, LogLimits,
    MAX_LOG_MAX_BYTES, REQUEST_LOG_INDEX_CAPACITY, redact_request_url, truncate_utf8,
};
pub use pages::{
    MAX_PAGES_PER_INSTANCE, PageCloseOutcome, PageInfo, PageKillReport, PageLookupError,
    PageOperationReceipt, PageReceipt, PageSummary, PopupMode, PopupOpened, PopupPosture,
    ResizeReceipt, ResizeReport,
};
pub use pointer::{
    CLICK_COORDINATE_MAX, ClickAtSpec, DEFAULT_DRAG_STEPS, DragEvent, DragEventKind, DragSpec,
    HoverSpec, MAX_DRAG_STEPS, drag_event_plan, hover_event,
};
pub use pool::{CapturePool, PoolConfig};
pub use scroll::{ScrollContainerReport, ScrollReport, ScrollSpec, ScrollState, ScrollTarget};
pub use selection::{
    SELECT_OPTION_VALUE_CHARS_MAX, SELECT_OPTION_VALUES_MAX, SelectOptionSpec, select_option_script,
};
pub use snapshot::{
    DEFAULT_SNAPSHOT_MAX_BYTES, SnapshotMode, SnapshotPage, SnapshotSpec, page_utf8,
};
pub use state::{
    BrowserStateLoadReceipt, BrowserStateSaveReceipt, BrowserStorageState, STATE_FIELD_MAX_BYTES,
    STATE_JSON_MAX_BYTES, STATE_MAX_COOKIES, STATE_MAX_ENTRIES_PER_ORIGIN, STATE_MAX_ORIGINS,
    STATE_PATH_MAX_BYTES, StateCookie, StateEntry, StateOrigin, StateSameSite, read_storage_state,
    storage_initialization_script, storage_origin_for_url, write_storage_state,
};
pub use upload::{
    FILE_INPUT_MAX_BYTES, FILE_INPUT_MAX_FILES, FILE_INPUT_MAX_PATH_BYTES, FileInputBatchSpec,
    FileInputSpec,
};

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

/// Validate the pair returned by the main-frame scroll-origin read. The tuple order is
/// `(window.scrollX, window.scrollY)`; both components are CSS-pixel document offsets.
pub(crate) fn scroll_offset_result(
    x: f64,
    y: f64,
    context: &str,
) -> Result<(f64, f64), EngineError> {
    if x.is_finite() && y.is_finite() {
        Ok((x, y))
    } else {
        Err(EngineError::new(format!(
            "{context} (expected finite numeric scrollX/scrollY in CSS pixels)."
        )))
    }
}

/// Maximum characters retained from one JavaScript dialog message.
pub const DIALOG_MESSAGE_CHARS: usize = 200;
/// Bound the per-operation dialog receipt so a noisy page cannot grow it without limit.
pub const MAX_DIALOG_REPORTS: usize = 16;
/// Bound the per-operation popup receipt independently of the dialog bound.
pub const MAX_POPUP_REPORTS: usize = 16;
/// Bound the additive per-operation download-attempt receipt using the existing event limit.
pub const MAX_DOWNLOAD_REPORTS: usize = 16;
/// Maximum UTF-8 bytes retained for a redacted download URL in a receipt.
pub const DOWNLOAD_URL_MAX_BYTES: usize = 2_048;
/// Maximum UTF-8 bytes retained for a suggested filename in a receipt.
pub const DOWNLOAD_FILENAME_MAX_BYTES: usize = 255;
/// Bounded post-interaction wait for a real navigation to finish loading.
pub const NAVIGATION_SETTLE_TIMEOUT: Duration = Duration::from_millis(250);

/// One JavaScript dialog and the policy used to answer it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DialogRecord {
    /// CDP dialog type: `alert`, `confirm`, `prompt`, or `beforeunload`.
    pub r#type: String,
    /// Dialog message, capped at [`DIALOG_MESSAGE_CHARS`] characters.
    pub message: String,
    /// The one-call policy used for the answer (`dismiss`, `accept`, or `prompt:text`).
    pub responded_with: Option<String>,
}

impl DialogRecord {
    /// Build a bounded dialog receipt without retaining an unbounded page message.
    #[must_use]
    pub fn new(
        dialog_type: impl Into<String>,
        message: impl Into<String>,
        responded_with: Option<String>,
    ) -> Self {
        let message = message.into();
        Self {
            r#type: dialog_type.into(),
            message: message.chars().take(DIALOG_MESSAGE_CHARS).collect(),
            responded_with,
        }
    }
}

/// The per-operation dialog answer policy. `Dismiss` is the safe default; `Prompt` accepts
/// the dialog and supplies its text to CDP before the JavaScript handler resumes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DialogPolicy {
    /// Dismiss the dialog (the default no-hang posture).
    Dismiss,
    /// Accept the dialog without prompt text.
    Accept,
    /// Accept the dialog and supply this prompt response.
    Prompt(String),
}

impl Default for DialogPolicy {
    fn default() -> Self {
        Self::Dismiss
    }
}

impl DialogPolicy {
    /// Parse the public-door spelling `dismiss|accept|prompt:text`.
    ///
    /// # Errors
    ///
    /// Returns a model-facing sentence for any other spelling. An empty prompt after
    /// `prompt:` is valid and means an explicitly empty response.
    pub fn parse(value: &str) -> Result<Self, EngineError> {
        match value {
            "dismiss" => Ok(Self::Dismiss),
            "accept" => Ok(Self::Accept),
            _ => value
                .strip_prefix("prompt:")
                .map(|text| Self::Prompt(text.to_string()))
                .ok_or_else(|| {
                    EngineError::new(format!(
                        "browser dialog policy must be \"dismiss\", \"accept\", or \"prompt:text\"; received {value:?}."
                    ))
                }),
        }
    }

    /// Whether CDP should accept rather than dismiss the dialog.
    #[must_use]
    pub fn accepts(&self) -> bool {
        !matches!(self, Self::Dismiss)
    }

    /// Prompt text when this is a `prompt:` policy.
    #[must_use]
    pub fn prompt_text(&self) -> Option<&str> {
        match self {
            Self::Prompt(text) => Some(text),
            _ => None,
        }
    }

    /// The stable policy spelling used in `DialogRecord.responded_with`.
    #[must_use]
    pub fn as_spec_str(&self) -> String {
        match self {
            Self::Dismiss => "dismiss".to_string(),
            Self::Accept => "accept".to_string(),
            Self::Prompt(text) => format!("prompt:{text}"),
        }
    }
}

impl std::str::FromStr for DialogPolicy {
    type Err = EngineError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::parse(value)
    }
}

/// Lifecycle, settle-delay, and dialog choices shared by launcher and navigation seams.
/// Defaults preserve the original load-only navigation with no extra delay and safe dismissal.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NavigationOptions {
    /// Lifecycle event that ends a URL/file navigation wait.
    pub wait_until: WaitUntil,
    /// One fixed delay after the navigation/settlement work, in milliseconds.
    pub delay_ms: u64,
    /// One-operation answer policy for navigation-triggered JavaScript dialogs.
    pub dialog: DialogPolicy,
}

/// Terminal and in-flight states reported for a browser download attempt. `Denied` records the
/// context policy rather than claiming that Chromium saved a file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DownloadAttemptState {
    Denied,
    InProgress,
    Cancelled,
    Completed,
}

impl DownloadAttemptState {
    /// Stable public-door spelling for one attempt state.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Denied => "denied",
            Self::InProgress => "inProgress",
            Self::Cancelled => "cancelled",
            Self::Completed => "completed",
        }
    }
}

/// One bounded, deduplicated download attempt. The GUID is retained only for CDP begin/progress
/// correlation and is never projected into the public receipt. In particular, CDP's `filePath` is
/// deliberately not represented: this engine always configures `Deny` and saves no bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DownloadAttempt {
    pub state: DownloadAttemptState,
    /// Origin + pathname only; credentials, query, fragment, and opaque payloads are redacted.
    pub url: String,
    /// Basename-only, control-safe, at most 255 UTF-8 bytes.
    pub suggested_filename: Option<String>,
    pub received_bytes: Option<u64>,
    pub total_bytes: Option<u64>,
    /// True because every production context is configured with `Browser.setDownloadBehavior(Deny)`.
    pub denied: bool,
    guid: String,
}

impl OperationEvents {
    /// Append one deduplicated attempt under the same per-operation bound used by dialogs/popups.
    pub fn record_download_attempt(&mut self, attempt: DownloadAttempt) {
        if self.download_attempts.len() >= MAX_DOWNLOAD_REPORTS
            || self
                .download_attempts
                .iter()
                .any(|existing| existing.guid == attempt.guid)
        {
            return;
        }
        self.download_attempts.push(attempt);
    }
}

impl DownloadAttempt {
    /// Sanitize untrusted CDP metadata before it enters an operation receipt.
    #[must_use]
    pub fn new(guid: impl Into<String>, url: impl AsRef<str>, suggested_filename: &str) -> Self {
        let redacted = logs::redact_request_url(url.as_ref());
        let url = logs::truncate_utf8(&redacted, DOWNLOAD_URL_MAX_BYTES);
        let basename = suggested_filename
            .rsplit(['/', '\\'])
            .next()
            .unwrap_or_default()
            .split(['?', '#'])
            .next()
            .unwrap_or_default();
        let sanitized: String = basename
            .chars()
            .map(|character| {
                if character.is_alphanumeric() || matches!(character, '.' | '-' | '_' | ' ') {
                    character
                } else {
                    '_'
                }
            })
            .collect();
        let sanitized = logs::truncate_utf8(&sanitized, DOWNLOAD_FILENAME_MAX_BYTES);
        let suggested_filename =
            (!sanitized.is_empty() && sanitized != "." && sanitized != "..").then_some(sanitized);

        Self {
            state: DownloadAttemptState::Denied,
            url,
            suggested_filename,
            received_bytes: None,
            total_bytes: None,
            denied: true,
            guid: guid.into(),
        }
    }

    /// Reapply the receipt boundary even for stubbed or externally mutated attempt fields.
    #[must_use]
    pub fn sanitized_for_receipt(&self) -> Self {
        let clean = Self::new(
            self.guid.clone(),
            &self.url,
            self.suggested_filename.as_deref().unwrap_or_default(),
        );
        let mut receipt = self.clone();
        receipt.url = clean.url;
        receipt.suggested_filename = clean.suggested_filename;
        receipt
    }

    /// Apply one CDP progress event without ever introducing a saved path.
    pub(crate) fn apply_progress(
        &mut self,
        state: DownloadAttemptState,
        received_bytes: Option<u64>,
        total_bytes: Option<u64>,
    ) {
        // Denial remains visible while bytes trickle in; only a terminal CDP state replaces it.
        self.state = match (self.state, state) {
            (
                DownloadAttemptState::Cancelled | DownloadAttemptState::Completed,
                DownloadAttemptState::InProgress,
            ) => self.state,
            (_, DownloadAttemptState::InProgress) if self.state == DownloadAttemptState::Denied => {
                DownloadAttemptState::Denied
            }
            (_, DownloadAttemptState::InProgress) => DownloadAttemptState::InProgress,
            (_, terminal) => terminal,
        };
        self.received_bytes = received_bytes.or(self.received_bytes);
        self.total_bytes = total_bytes.or(self.total_bytes);
    }
}

/// Dialog, popup, and download news collected during one operation window.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OperationEvents {
    /// Dialogs answered with dismissal, in observation order.
    pub dialog_dismissed: Vec<DialogRecord>,
    /// Dialogs accepted (including prompt answers), in observation order.
    pub dialog_accepted: Vec<DialogRecord>,
    /// URLs of popup targets closed by the default close posture.
    pub popup_closed: Vec<String>,
    /// Bounded download attempts actually observed through CDP in this operation window.
    pub download_attempts: Vec<DownloadAttempt>,
}

/// A snapshot of actual main-frame navigation progress.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NavigationState {
    /// True while the main document is still loading or mid-unload.
    pub pending: bool,
    /// True once the new document has committed (or loading has stopped).
    pub committed: bool,
    /// Last URL supplied by a navigation event, when one is available.
    pub url: Option<String>,
}

tokio::task_local! {
    /// The entry operation already owned by the live screenshot door. Nested session rungs use
    /// this scope to borrow the guard instead of trying to acquire Tokio's non-reentrant mutex.
    static LIVE_CAPTURE_OPERATION: BrowserCaptureOperation;
}

/// A cloneable handle to one registry entry's operation mutex. The identity is the entry's stable
/// `Arc` address; the mutex is shared so the door and every nested session rung name the same lock.
#[doc(hidden)]
#[derive(Clone)]
pub struct BrowserCaptureOperation {
    identity: usize,
    lock: Arc<tokio::sync::Mutex<()>>,
    /// Viewport generations are keyed by stable page id. A page B resize therefore cannot
    /// suppress restoration owned by page A.
    generation: Option<Arc<AtomicU64>>,
}

impl BrowserCaptureOperation {
    pub(crate) fn new(
        identity: usize,
        lock: Arc<tokio::sync::Mutex<()>>,
        generations: Arc<Mutex<HashMap<String, Arc<AtomicU64>>>>,
        page_id: Option<String>,
    ) -> Self {
        // Resolve the token when the session is bound to a stable page. Handles without an
        // additive page identity retain lock-only cleanup and never claim a cross-page token.
        let generation = page_id.and_then(|page_id| {
            let mut generations = generations.lock().ok()?;
            Some(
                generations
                    .entry(page_id)
                    .or_insert_with(|| Arc::new(AtomicU64::new(0)))
                    .clone(),
            )
        });
        Self {
            identity,
            lock,
            generation,
        }
    }

    /// Acquire an owned guard that can remain in the screenshot future across every fit rung.
    pub(crate) async fn lock_owned(&self) -> tokio::sync::OwnedMutexGuard<()> {
        Arc::clone(&self.lock).lock_owned().await
    }

    /// Read this page's ordering token captured when a band fallback starts.
    pub(crate) fn generation(&self) -> Option<u64> {
        self.generation
            .as_ref()
            .map(|generation| generation.load(Ordering::Acquire))
    }

    /// Advance only the resized page's token after its resize has committed.
    pub(crate) fn advance_generation(&self) {
        if let Some(generation) = &self.generation {
            generation.fetch_add(1, Ordering::AcqRel);
        }
    }

    /// Whether no newer resize of this same page has superseded the capture's restoration.
    pub(crate) fn generation_is_current(&self, generation: Option<u64>) -> bool {
        match (&self.generation, generation) {
            (Some(current), Some(expected)) => current.load(Ordering::Acquire) == expected,
            // A legacy handle has no stable page key; it must not suppress another page's restore.
            _ => true,
        }
    }

    /// Whether this operation is already scoped to the current capture task.
    pub(crate) fn is_current_operation(&self) -> bool {
        Self::is_current(self.identity)
    }

    /// Mark the complete live capture as holding this operation. Nested `HandleSession` methods
    /// check the task-local scope and skip only their redundant per-rung acquisition.
    pub(crate) fn scope<'a, F>(&'a self, future: F) -> impl Future<Output = F::Output> + Send + 'a
    where
        F: Future + Send + 'a,
        F::Output: Send + 'a,
    {
        LIVE_CAPTURE_OPERATION.scope(self.clone(), future)
    }

    /// Whether this entry's operation is already held by the current live screenshot task.
    pub(crate) fn is_current(identity: usize) -> bool {
        LIVE_CAPTURE_OPERATION
            .try_with(|current| current.identity == identity)
            .unwrap_or(false)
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

    /// Capture exactly one strictly resolved element. The default keeps legacy third-party
    /// sessions source-compatible and, importantly, refuses the request instead of silently
    /// returning a viewport image when the caller asked for an element.
    fn capture_element(
        &self,
        _spec: &ElementCaptureSpec,
    ) -> BoxFuture<'_, Result<CapturedImage, EngineError>> {
        futures_util::future::ready(Err(EngineError::new(
            "browser element screenshot is not supported by this session.",
        )))
        .boxed()
    }

    /// Registry-backed sessions expose their entry lock to the live screenshot door. Legacy and
    /// third-party sessions retain the default: no additional operation lock is imposed on them.
    #[doc(hidden)]
    fn live_capture_operation(&self) -> Option<BrowserCaptureOperation> {
        None
    }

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

    /// Actual current emulated geometry for screenshot planning. Legacy third-party sessions
    /// retain the deployment default; Chromium and the stub override it with live state.
    fn current_viewport(&self) -> BoxFuture<'_, Result<ViewportSpec, EngineError>> {
        futures_util::future::ready(Ok(ViewportSpec::default())).boxed()
    }

    /// Scroll the document (the band fallback's `scrollTo` rung).
    fn scroll_to(&self, x: f64, y: f64) -> BoxFuture<'_, Result<(), EngineError>>;

    /// Read the main frame's document-origin offset as `(scrollX, scrollY)` in CSS pixels.
    /// The read never scrolls or mutates the page. Legacy third-party sessions retain the
    /// fresh-page zero origin; Chromium and the stub override it with the actual read.
    fn scroll_offset(&self) -> BoxFuture<'_, Result<(f64, f64), EngineError>> {
        futures_util::future::ready(Ok((0.0, 0.0))).boxed()
    }

    /// S1 text/ARIA/raw-HTML observation with UTF-8 byte paging. Third-party sessions retain an
    /// explicit unsupported-operation error until they opt in; Chromium and the stub implement it.
    fn snapshot(&self, _spec: &SnapshotSpec) -> BoxFuture<'_, Result<SnapshotPage, EngineError>> {
        futures_util::future::ready(Err(EngineError::new(
            "browser snapshot is not supported by this session.",
        )))
        .boxed()
    }

    /// S2 explicit document/container scroll with truthful post-action geometry receipts.
    fn scroll(&self, _spec: &ScrollSpec) -> BoxFuture<'_, Result<ScrollReport, EngineError>> {
        futures_util::future::ready(Err(EngineError::new(
            "browser scroll is not supported by this session.",
        )))
        .boxed()
    }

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

    /// Additive launch seam for lifecycle, delay, and first-navigation dialog options.
    /// Legacy launchers retain their old behavior for the default options and explicitly refuse
    /// non-default choices instead of silently ignoring them.
    fn launch_with_options(
        &self,
        spec: &LaunchSpec,
        options: &NavigationOptions,
    ) -> BoxFuture<'_, Result<Box<dyn InstanceHandle>, EngineError>> {
        if options == &NavigationOptions::default() {
            return self.launch(spec);
        }
        futures_util::future::ready(Err(EngineError::new(
            "browser launcher does not support navigation lifecycle, delay, or dialog options.",
        )))
        .boxed()
    }

    /// Launch with an explicit popup posture. Keep mode deliberately launches about:blank,
    /// installs the posture, and only then performs the requested first navigation. This gives
    /// direct launcher users the same load-time popup behavior as registry start.
    fn launch_with_popup_posture(
        &self,
        spec: &LaunchSpec,
        posture: PopupPosture,
    ) -> BoxFuture<'_, Result<Box<dyn InstanceHandle>, EngineError>> {
        let spec = spec.clone();
        async move {
            if posture == PopupPosture::Close {
                return self.launch(&spec).await;
            }
            let mut blank = spec.clone();
            blank.url = None;
            let handle = self.launch(&blank).await?;
            if let Err(error) = handle.set_popup_posture(PopupPosture::Keep).await {
                handle.close_instance().await;
                return Err(error);
            }
            if let Some(url) = spec.url.as_deref()
                && let Err(error) = handle.navigate_url(url, spec.timeout_ms).await
            {
                handle.close_instance().await;
                return Err(error);
            }
            Ok(handle)
        }
        .boxed()
    }

    /// Additive popup/start seam. The default options delegate to the legacy popup method so
    /// existing launcher wrappers keep their behavior; non-default options are carried through
    /// blank launch and the single initial navigation without a second navigation or delay.
    fn launch_with_popup_options(
        &self,
        spec: &LaunchSpec,
        posture: PopupPosture,
        options: &NavigationOptions,
    ) -> BoxFuture<'_, Result<Box<dyn InstanceHandle>, EngineError>> {
        if options == &NavigationOptions::default() {
            return self.launch_with_popup_posture(spec, posture);
        }
        let spec = spec.clone();
        let options = options.clone();
        async move {
            if posture == PopupPosture::Close {
                return self.launch_with_options(&spec, &options).await;
            }
            let mut blank = spec.clone();
            blank.url = None;
            // A blank launch installs the policy without navigating or sleeping. The one actual
            // source navigation below owns lifecycle wait and delay.
            let handle = self.launch_with_options(&blank, &options).await?;
            if let Err(error) = handle.set_popup_posture(PopupPosture::Keep).await {
                handle.close_instance().await;
                return Err(error);
            }
            if let Some(url) = spec.url.as_deref()
                && let Err(error) = handle
                    .navigate_url_with_options(url, spec.timeout_ms, &options)
                    .await
            {
                handle.close_instance().await;
                return Err(error);
            }
            Ok(handle)
        }
        .boxed()
    }

    /// Alias for [`InstanceLauncher::launch_with_popup_posture`].
    fn launch_with_popup_mode(
        &self,
        spec: &LaunchSpec,
        posture: PopupPosture,
    ) -> BoxFuture<'_, Result<Box<dyn InstanceHandle>, EngineError>> {
        self.launch_with_popup_posture(spec, posture)
    }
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

    /// Additive URL navigation seam carrying lifecycle, one delay, and dialog policy.
    fn navigate_url_with_options(
        &self,
        url: &str,
        timeout_ms: u64,
        options: &NavigationOptions,
    ) -> BoxFuture<'_, Result<(), EngineError>> {
        if options == &NavigationOptions::default() {
            return self.navigate_url(url, timeout_ms);
        }
        futures_util::future::ready(Err(EngineError::new(
            "browser instance handle does not support navigation lifecycle, delay, or dialog options.",
        )))
        .boxed()
    }

    /// Additive HTML/file navigation seam with the same option contract as `navigate_url`.
    fn navigate_source_with_options(
        &self,
        source: &PageSource,
        timeout_ms: u64,
        options: &NavigationOptions,
    ) -> BoxFuture<'_, Result<(), EngineError>> {
        if options == &NavigationOptions::default() {
            return self.navigate_source(source, timeout_ms);
        }
        futures_util::future::ready(Err(EngineError::new(
            "browser instance handle does not support navigation lifecycle, delay, or dialog options.",
        )))
        .boxed()
    }

    /// The page's current URL.
    fn url(&self) -> BoxFuture<'_, Result<String, EngineError>>;

    /// The page's `<title>`.
    fn title(&self) -> BoxFuture<'_, Result<String, EngineError>>;

    /// The first request-gate refusal recorded during the operation in flight, naming the
    /// RULE (TS `blockedNavigation()`, `playwright.ts:2964`). `None` when nothing was
    /// refused. Every verb clears the window when it starts (TS `beginOp`).
    fn blocked_navigation(&self) -> Option<String>;

    /// Dialog, popup, and download-attempt news from the current operation window. Third-party
    /// handles keep the previous empty-receipt behavior unless they override this accessor.
    fn operation_events(&self) -> OperationEvents {
        OperationEvents::default()
    }

    /// Actual navigation progress, when the handle can observe CDP lifecycle events.
    fn navigation_state(&self) -> NavigationState {
        NavigationState::default()
    }

    /// Drain one per-instance S8 ring. Selection adapters share the instance ring and never change
    /// the registry's primary page. Third-party handles retain an explicit unsupported result.
    fn drain_logs(
        &self,
        _kind: logs::LogKind,
        _max_bytes: Option<usize>,
    ) -> BoxFuture<'_, Result<logs::BrowserLogReceipt, EngineError>> {
        futures_util::future::ready(Err(EngineError::new(
            "browser instance logs are not supported by this handle.",
        )))
        .boxed()
    }

    /// Save this instance's context cookies and legally readable live-origin localStorage to an
    /// explicit user path. The receipt contains path/counts only.
    fn save_state(
        &self,
        _path: &std::path::Path,
    ) -> BoxFuture<'_, Result<state::BrowserStateSaveReceipt, EngineError>> {
        futures_util::future::ready(Err(EngineError::new(
            "browser state save is not supported by this handle.",
        )))
        .boxed()
    }

    /// Import a Playwright storageState document into the existing context without a restart.
    fn load_state(
        &self,
        _path: &std::path::Path,
    ) -> BoxFuture<'_, Result<state::BrowserStateLoadReceipt, EngineError>> {
        futures_util::future::ready(Err(EngineError::new(
            "browser state load is not supported by this handle.",
        )))
        .boxed()
    }

    /// Give event pumps a chance to catch up and wait for the current navigation to finish.
    /// The default is immediately ready for handles without lifecycle tracking.
    fn wait_for_navigation(&self, _timeout: Duration) -> BoxFuture<'_, ()> {
        futures_util::future::ready(()).boxed()
    }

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

    /// Additive element capture for one instance page. Legacy handles retain an explicit
    /// unsupported response; Chromium resolves, scrolls, measures, and captures beyond the
    /// viewport without changing the public `CaptureSpec` literal shape.
    fn capture_element(
        &self,
        _spec: &ElementCaptureSpec,
    ) -> BoxFuture<'_, Result<CapturedImage, EngineError>> {
        futures_util::future::ready(Err(EngineError::new(
            "browser element screenshot is not supported by this instance handle.",
        )))
        .boxed()
    }

    /// The §5 step-6 waits on the instance page (the [`BrowserSession::settle`] contract).
    fn settle(&self, wait: &SettleRequest) -> BoxFuture<'_, Result<(), EngineError>>;

    /// The document geometry in CSS pixels (the [`BrowserSession::measure`] contract).
    fn measure(&self) -> BoxFuture<'_, Result<DocumentSize, EngineError>>;

    /// Move the instance viewport (the band fallback's `setViewportSize` rung).
    fn set_viewport(&self, width: u32, height: u32) -> BoxFuture<'_, Result<(), EngineError>>;

    /// Actual current emulated geometry for screenshot planning. The default keeps legacy
    /// third-party handles source-compatible; production handles override the stored value.
    fn current_viewport(&self) -> BoxFuture<'_, Result<ViewportSpec, EngineError>> {
        futures_util::future::ready(Ok(ViewportSpec::default())).boxed()
    }

    /// Scroll the document (the band fallback's `scrollTo` rung).
    fn scroll_to(&self, x: f64, y: f64) -> BoxFuture<'_, Result<(), EngineError>>;

    /// Read the live main frame's document-origin offset as `(scrollX, scrollY)` in CSS
    /// pixels without moving the page. The default preserves the legacy zero-origin seam.
    fn scroll_offset(&self) -> BoxFuture<'_, Result<(f64, f64), EngineError>> {
        futures_util::future::ready(Ok((0.0, 0.0))).boxed()
    }

    // -----------------------------------------------------------------------
    // S1/S2/S3/S9 CORE — public-ready specs and results, with no door/schema changes.
    // Default failures keep legacy third-party InstanceHandle implementations source-compatible.
    // -----------------------------------------------------------------------

    /// Observe text, a compact ARIA tree, or raw HTML and page it by UTF-8 bytes.
    fn snapshot(
        &self,
        _spec: &SnapshotSpec,
    ) -> BoxFuture<'_, Result<SnapshotPage, InteractionFailure>> {
        futures_util::future::ready(Err(InteractionFailure::Other(EngineError::new(
            "browser snapshot is not supported by this instance handle.",
        ))))
        .boxed()
    }

    /// Scroll the document or an explicit container and return actual post-action geometry.
    fn scroll(
        &self,
        _spec: &ScrollSpec,
    ) -> BoxFuture<'_, Result<ScrollReport, InteractionFailure>> {
        futures_util::future::ready(Err(InteractionFailure::Other(EngineError::new(
            "browser scroll is not supported by this instance handle.",
        ))))
        .boxed()
    }

    /// Caller-bounded scroll variant. A legacy handle may perform a genuinely document-only scroll
    /// inside a real wrapper deadline; an inner-container request is explicitly unsupported unless
    /// the handle overrides this seam and implements the container itself.
    fn scroll_with_timeout(
        &self,
        spec: &ScrollSpec,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<ScrollReport, InteractionFailure>> {
        if spec.container.is_some() {
            return futures_util::future::ready(Err(InteractionFailure::Other(EngineError::new(
                "browser inner-container scrolling is not supported by this legacy instance handle.",
            ))))
            .boxed();
        }
        let spec = spec.clone();
        async move {
            if timeout_ms == 0 {
                return Err(InteractionFailure::TimedOut {
                    timeout_ms,
                    last: None,
                    absent: false,
                });
            }
            tokio::time::timeout(Duration::from_millis(timeout_ms), self.scroll(&spec))
                .await
                .map_err(|_| InteractionFailure::TimedOut {
                    timeout_ms,
                    last: None,
                    absent: false,
                })?
        }
        .boxed()
    }

    /// Press one Playwright key with per-event modifiers; no modifier state outlives the call.
    fn press_key(
        &self,
        _spec: &KeySpec,
        _timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        futures_util::future::ready(Err(InteractionFailure::Other(EngineError::new(
            "browser keyboard input is not supported by this instance handle.",
        ))))
        .boxed()
    }

    /// Press with one operation's dialog policy. Legacy handles retain dismiss-by-default and
    /// refuse an explicit non-default policy rather than dropping it.
    fn press_key_with_dialog(
        &self,
        spec: &KeySpec,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        if dialog == DialogPolicy::Dismiss {
            return self.press_key(spec, timeout_ms);
        }
        futures_util::future::ready(Err(InteractionFailure::Other(EngineError::new(
            "browser keyboard input does not support a non-default dialog policy on this handle.",
        ))))
        .boxed()
    }

    /// Type sequentially into an optional selector, or into the current focus when `None`.
    fn type_text(
        &self,
        _spec: &TypeTextSpec,
        _timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        futures_util::future::ready(Err(InteractionFailure::Other(EngineError::new(
            "browser focused typing is not supported by this instance handle.",
        ))))
        .boxed()
    }

    /// Optional-selector typing with a shared one-operation dialog policy. The optional Enter
    /// leg remains outside this method so it can reuse the same policy slot and deadline.
    fn type_text_with_dialog(
        &self,
        spec: &TypeTextSpec,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        if dialog == DialogPolicy::Dismiss {
            return self.type_text(spec, timeout_ms);
        }
        futures_util::future::ready(Err(InteractionFailure::Other(EngineError::new(
            "browser focused typing does not support a non-default dialog policy on this handle.",
        ))))
        .boxed()
    }

    /// Move the mouse to one actionable element centre without pressing a button.
    fn hover(
        &self,
        _spec: &HoverSpec,
        _timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        futures_util::future::ready(Err(InteractionFailure::Other(EngineError::new(
            "browser hover is not supported by this instance handle.",
        ))))
        .boxed()
    }

    /// Drag source centre to target centre with bounded steps and balanced button masks.
    fn drag(
        &self,
        _spec: &DragSpec,
        _timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        futures_util::future::ready(Err(InteractionFailure::Other(EngineError::new(
            "browser drag is not supported by this instance handle.",
        ))))
        .boxed()
    }

    /// Attach one validated local regular file through `DOM.setFileInputFiles`. This singular
    /// signature is the legacy Rust API and remains source-compatible for third-party handles.
    fn attach_file(
        &self,
        _spec: &FileInputSpec,
        _timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        futures_util::future::ready(Err(InteractionFailure::Other(EngineError::new(
            "browser file input attachment is not supported by this instance handle.",
        ))))
        .boxed()
    }

    /// Attach one file with one operation's dialog policy. Non-default policies are refused rather
    /// than silently dismissed by a legacy handle.
    fn attach_file_with_dialog(
        &self,
        spec: &FileInputSpec,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        if dialog == DialogPolicy::Dismiss {
            return self.attach_file(spec, timeout_ms);
        }
        futures_util::future::ready(Err(InteractionFailure::Other(EngineError::new(
            "browser file attachment does not support a non-default dialog policy on this handle.",
        ))))
        .boxed()
    }

    /// Attach a validated local file vector through `DOM.setFileInputFiles`.
    fn attach_files(
        &self,
        _spec: &FileInputBatchSpec,
        _timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.attach_files_with_dialog(_spec, _timeout_ms, DialogPolicy::Dismiss)
    }

    /// Additive vector attachment with one operation's dialog policy. A one-file vector can safely
    /// delegate to the legacy singular seam for every policy; that seam itself refuses non-default
    /// dialogs unless the handle really implements them. Multiple files always require a vector override.
    fn attach_files_with_dialog(
        &self,
        spec: &FileInputBatchSpec,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        if spec.paths.len() == 1 {
            let legacy = FileInputSpec {
                selector: spec.selector.clone(),
                path: spec.paths[0].clone(),
            };
            return async move {
                self.attach_file_with_dialog(&legacy, timeout_ms, dialog)
                    .await
            }
            .boxed();
        }
        futures_util::future::ready(Err(InteractionFailure::Other(EngineError::new(
            "browser file attachment does not support this file count or dialog policy on this handle.",
        ))))
        .boxed()
    }

    /// Select requested option values in one enabled native select. The default keeps legacy
    /// third-party handles source-compatible; Chromium and the deterministic stub override it.
    fn select_option(
        &self,
        _spec: &SelectOptionSpec,
        _timeout_ms: u64,
        _dialog: DialogPolicy,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        futures_util::future::ready(Err(InteractionFailure::Other(EngineError::new(
            "browser native select input is not supported by this instance handle.",
        ))))
        .boxed()
    }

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

    /// Click with a one-operation dialog policy. Only the genuine dismiss default may delegate to
    /// the legacy unmodified click; accept/prompt requests are explicit unsupported errors.
    fn click_with_dialog(
        &self,
        selector: &str,
        button: MouseButton,
        click_count: u32,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        if dialog == DialogPolicy::Dismiss {
            return self.click(selector, button, click_count, timeout_ms);
        }
        futures_util::future::ready(Err(InteractionFailure::Other(EngineError::new(
            "browser click does not support a non-default dialog policy on this legacy handle.",
        ))))
        .boxed()
    }

    /// Modifier-aware selector click. Legacy handles retain only the fully default click; any
    /// requested modifier or non-default dialog policy is refused instead of being discarded.
    fn click_modified_with_dialog(
        &self,
        selector: &str,
        button: MouseButton,
        click_count: u32,
        timeout_ms: u64,
        modifiers: KeyModifiers,
        dialog: DialogPolicy,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        if modifiers.mask() != 0 {
            return futures_util::future::ready(Err(InteractionFailure::Other(EngineError::new(
                "browser modified click does not support these options on this legacy handle.",
            ))))
            .boxed();
        }
        // Dialog policy is delegated to the overridable legacy dialog seam. A handle that truly
        // predates dialogs gets the explicit refusal in `click_with_dialog`; a wrapper that already
        // implements accept/prompt continues to work without an unmodified-click fallback.
        self.click_with_dialog(selector, button, click_count, timeout_ms, dialog)
    }

    /// Click one finite viewport coordinate without requiring a CSS selector.
    fn click_at(
        &self,
        _spec: &ClickAtSpec,
        _timeout_ms: u64,
        _dialog: DialogPolicy,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        futures_util::future::ready(Err(InteractionFailure::Other(EngineError::new(
            "browser coordinate clicking is not supported by this instance handle.",
        ))))
        .boxed()
    }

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

    /// Type with a one-operation dialog policy. The optional Enter leg shares this policy
    /// because it does not open a new operation window.
    fn type_into_with_dialog(
        &self,
        selector: &str,
        text: &str,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        if dialog == DialogPolicy::Dismiss {
            return self.type_into(selector, text, timeout_ms);
        }
        futures_util::future::ready(Err(InteractionFailure::Other(EngineError::new(
            "browser selector typing does not support a non-default dialog policy on this legacy handle.",
        ))))
        .boxed()
    }

    /// THE ENTER LEG (TS `handle.type`'s second leg): Enter on the SAME selector. It does
    /// NOT open a fresh window — the keystrokes and the Enter share one refusal window
    /// because the model sees one call. An empty selector is the focused-Enter sentinel used
    /// by `BrowserRegistry::type_text_with_enter`: it dispatches at the current focus without
    /// resolving or changing a selector, and therefore performs no focus scroll either.
    fn press_enter(
        &self,
        selector: &str,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>>;

    // -----------------------------------------------------------------------
    // S5/S6 ADDITIVE PAGE, POPUP, HISTORY AND RESIZE SEAMS
    //
    // Every method has a default so existing third-party InstanceHandle implementations remain
    // source-compatible. The registry's old verbs continue to use its primary handle; page
    // callers use `page`/`select_page` to obtain an additive selection adapter.
    // -----------------------------------------------------------------------

    /// Close the whole browser instance, not merely this handle's page. Legacy handles inherit
    /// their old `close` behavior; multi-page engines override it with context-wide teardown.
    fn close_instance(&self) -> BoxFuture<'_, ()> {
        self.close()
    }

    /// Select the popup posture for subsequently observed targets. `Close` preserves D5.
    fn set_popup_posture(&self, _posture: PopupPosture) -> BoxFuture<'_, Result<(), EngineError>> {
        futures_util::future::ready(Err(EngineError::new(
            "browser instance does not support kept popups.",
        )))
        .boxed()
    }

    /// Current popup posture; legacy handles retain the close-and-report default.
    #[must_use]
    fn popup_posture(&self) -> PopupPosture {
        PopupPosture::Close
    }

    /// Bounded popup-opened page/url receipts for the current operation window.
    #[must_use]
    fn popup_opened(&self) -> Vec<PopupOpened> {
        Vec::new()
    }

    /// List stable page ids and current document metadata in creation order.
    fn pages(&self) -> BoxFuture<'_, Result<Vec<PageInfo>, EngineError>> {
        futures_util::future::ready(Err(EngineError::new(
            "browser page listing is not supported by this instance handle.",
        )))
        .boxed()
    }

    /// Alias for [`InstanceHandle::pages`] used by selection-oriented callers.
    fn list_pages(&self) -> BoxFuture<'_, Result<Vec<PageInfo>, EngineError>> {
        self.pages()
    }

    /// Stable identity used to key page-local viewport generations. Legacy handles retain `None`;
    /// built-in multi-page handles override it with their ledger id.
    fn stable_page_id(&self) -> Option<String> {
        None
    }

    /// Return an additive handle bound to one stable page id. Unknown and closed ids retain
    /// distinct [`PageLookupError`] sentences through the engine error.
    fn page(&self, _page_id: &str) -> BoxFuture<'_, Result<Box<dyn InstanceHandle>, EngineError>> {
        futures_util::future::ready(Err(EngineError::new(
            "browser page selection is not supported by this instance handle.",
        )))
        .boxed()
    }

    /// Selection-adapter alias; it does not change the registry's primary handle.
    fn select_page(
        &self,
        page_id: &str,
    ) -> BoxFuture<'_, Result<Box<dyn InstanceHandle>, EngineError>> {
        self.page(page_id)
    }

    /// Atomically mark one live page primary in the instance ledger and return its selection
    /// adapter. The registry updates `Entry.handle` under the same entry operation lock, so
    /// omitted-page routing and `pages` cannot observe only half of the selection change.
    fn select_primary_page(
        &self,
        _page_id: &str,
    ) -> BoxFuture<'_, Result<Box<dyn InstanceHandle>, EngineError>> {
        futures_util::future::ready(Err(EngineError::new(
            "browser primary-page selection is not supported by this instance handle.",
        )))
        .boxed()
    }

    /// Open a page in the SAME browser context, inheriting the request gate and the opener's current
    /// width, height and DPR. There is no per-call viewport override; start/resize own geometry.
    fn open_page(
        &self,
        _source: &PageSource,
        _timeout_ms: u64,
    ) -> BoxFuture<'_, Result<PageInfo, EngineError>> {
        futures_util::future::ready(Err(EngineError::new(
            "browser page creation is not supported by this instance handle.",
        )))
        .boxed()
    }

    /// Alias for [`InstanceHandle::open_page`].
    fn new_page(
        &self,
        source: &PageSource,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<PageInfo, EngineError>> {
        self.open_page(source, timeout_ms)
    }

    /// Close one page, promoting the oldest remaining page when the primary is removed.
    fn close_page(&self, _page_id: &str) -> BoxFuture<'_, Result<PageCloseOutcome, EngineError>> {
        futures_util::future::ready(Err(EngineError::new(
            "browser page kill is not supported by this instance handle.",
        )))
        .boxed()
    }

    /// Dispatch a history action through the additive seam. Implementors only need to override
    /// the three concrete verbs; this default preserves their behavior.
    fn history(
        &self,
        action: HistoryAction,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), EngineError>> {
        match action {
            HistoryAction::Back => self.back(timeout_ms),
            HistoryAction::Forward => self.forward(timeout_ms),
            HistoryAction::Reload => self.reload(timeout_ms),
        }
    }

    /// Navigate one entry backward in this page's own joint session history.
    fn back(&self, _timeout_ms: u64) -> BoxFuture<'_, Result<(), EngineError>> {
        futures_util::future::ready(Err(EngineError::new(
            "browser back history is not supported by this instance handle.",
        )))
        .boxed()
    }

    /// Navigate one entry forward in this page's own joint session history.
    fn forward(&self, _timeout_ms: u64) -> BoxFuture<'_, Result<(), EngineError>> {
        futures_util::future::ready(Err(EngineError::new(
            "browser forward history is not supported by this instance handle.",
        )))
        .boxed()
    }

    /// Reload this page without recreating its context or losing its other pages.
    fn reload(&self, _timeout_ms: u64) -> BoxFuture<'_, Result<(), EngineError>> {
        futures_util::future::ready(Err(EngineError::new(
            "browser reload is not supported by this instance handle.",
        )))
        .boxed()
    }

    /// Resize this page through CDP emulation and update its cached capture geometry.
    fn resize(&self, _viewport: ViewportSpec) -> BoxFuture<'_, Result<(), EngineError>> {
        futures_util::future::ready(Err(EngineError::new(
            "browser live resize is not supported by this instance handle.",
        )))
        .boxed()
    }

    /// Caller-bounded live resize. Legacy handles get a real wrapper deadline rather than silently
    /// ignoring the request; Chromium and the stub override the CDP/stub operation itself.
    fn resize_with_timeout(
        &self,
        viewport: ViewportSpec,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), EngineError>> {
        async move {
            if timeout_ms == 0 {
                return Err(EngineError::new(format!(
                    "browser resize timed out after {timeout_ms} ms."
                )));
            }
            tokio::time::timeout(Duration::from_millis(timeout_ms), self.resize(viewport))
                .await
                .map_err(|_| {
                    EngineError::new(format!("browser resize timed out after {timeout_ms} ms."))
                })?
        }
        .boxed()
    }

    /// Borrowed-spec alias for public-door adapters.
    fn resize_viewport(&self, viewport: &ViewportSpec) -> BoxFuture<'_, Result<(), EngineError>> {
        self.resize(*viewport)
    }
}

/// The disconnect callback the registry installs on a handle.
pub type DisconnectListener = std::sync::Arc<dyn Fn() + Send + Sync>;

/// The pool's idle-close granularity, spelled once (TS `playwright.ts:120-121`).
pub const DEFAULT_IDLE_TIMEOUT: Duration = Duration::from_secs(60);
