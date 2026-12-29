//! The per-harness live-instance registry (TS `createBrowserInstanceRegistry`,
//! `instances.ts:344-689`): UUID v4 ids, the cap, the kill switches, the disconnect eviction,
//! and the start/navigate/list verbs.
//!
//! WHY PER-HARNESS: an instance is a per-harness resource, so one harness's `dispose()` kills
//! exactly ITS instances. The registry is IN-MEMORY ONLY and never resurrects: a restored
//! harness mints fresh UUIDs rather than reusing `browser-N` (the legacy numeric grammar is
//! accepted only for stored transcripts/live surfaces), and a disposed registry refuses to launch.
//!
//! NO IDLE CLOSE, on purpose (TS `:22-29`): the agent named the instance and expects the
//! page to be there. The three ways an instance dies are `kill`/`killAll`, `dispose()`,
//! and Chromium dying; `max_instances` (default 4, counts in-flight launches) bounds the
//! machine while none of those has happened.

use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use futures_util::FutureExt;
use futures_util::future::{BoxFuture, join_all};

use super::actionability::{
    InteractionFailure, OperationDeadline, actionability_timeout_sentence,
    cross_origin_frame_diagnostic_sentence, cross_origin_frame_sentence, strict_mode_sentence,
    within_deadline_lazy,
};
use super::capture::{
    CaptureSpec, ElementCaptureSpec, PageSource, ViewportPatch, ViewportSpec,
    assert_file_source_readable, file_source_within, timeout_within, viewport_within,
};
use super::gate::{GatePosture, gate_page_url};
use super::history::{HistoryAction, HistoryReport};
use super::logs::{BrowserLogReceipt, LogKind};
use super::pages::{
    PageCloseOutcome, PageInfo, PageKillReport, PageReceipt, PopupOpened, PopupPosture,
    ResizeReport,
};
use super::state::{BrowserStateLoadReceipt, BrowserStateSaveReceipt};
use super::{
    BrowserCaptureOperation, BrowserSession, CapturedImage, ClickAtSpec, DialogPolicy,
    DialogRecord, DocumentSize, DownloadAttempt, DragSpec, EngineError, FileInputBatchSpec,
    FileInputSpec, HoverSpec, InstanceHandle, InstanceLauncher, KeyModifiers, KeySpec, LaunchSpec,
    MouseButton, NAVIGATION_SETTLE_TIMEOUT, NavigationOptions, NavigationState, ScrollReport,
    ScrollSpec, SelectOptionSpec, SettleRequest, SnapshotPage, SnapshotSpec, TypeTextSpec,
    WaitUntil,
};
use crate::tools::InstanceOwner;

/// The cap default (TS `DEFAULT_BROWSER_MAX_INSTANCES`, `instances.ts:78`).
pub const DEFAULT_MAX_INSTANCES: usize = 4;
/// A title is REPORTED, never stored; 200 characters (TS `TITLE_REPORT_CHARS`).
pub const TITLE_REPORT_CHARS: usize = 200;

/// One start/navigate request: EXACTLY one source (start allows none — the page stays at
/// `about:blank`), plus the start-only viewport and the op timeout.
#[derive(Debug, Clone)]
pub struct InstanceRequest {
    /// The URL door.
    pub url: Option<String>,
    /// The HTML door (raw document + optional base URL).
    pub html: Option<(String, Option<String>)>,
    /// The file door.
    pub file: Option<std::path::PathBuf>,
    /// The context geometry (START-ONLY: a later navigate never moves it).
    pub viewport: ViewportSpec,
    /// The op timeout ceiling (default 30000 ms).
    pub timeout_ms: u64,
}

impl Default for InstanceRequest {
    /// The deployment defaults: no source, the default viewport, the 30 s op timeout.
    fn default() -> Self {
        Self {
            url: None,
            html: None,
            file: None,
            viewport: ViewportSpec::default(),
            timeout_ms: super::capture::DEFAULT_TIMEOUT_MS,
        }
    }
}

/// Additive start options. `InstanceRequest` intentionally keeps its original fields so the
/// existing public start/navigate doors and their exhaustive literals remain unchanged.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct InstanceStartOptions {
    pub popup_posture: PopupPosture,
}

impl InstanceStartOptions {
    #[must_use]
    pub fn with_popup_posture(popup_posture: PopupPosture) -> Self {
        Self { popup_posture }
    }
}

/// One `click` request (W4; TS `BrowserInstanceClickInput`, `instances.ts:280-287`): the
/// selector, the mouse button, double-click flag, keyboard modifier bits, and op timeout. The
/// registry maps `double_click` to the engine's `click_count` (2 = ONE double-click call,
/// TS `playwright.ts:2891-2898`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClickSpec {
    /// The CSS selector, resolved within the page.
    pub selector: String,
    /// The mouse button.
    pub button: MouseButton,
    /// One call with click count 2 when true.
    pub double_click: bool,
    /// Ctrl/shift/alt/meta bits carried by CDP mouse events; separate from `buttons`.
    pub modifiers: KeyModifiers,
    /// The effective timeout the sentence names (the door resolves the default).
    pub timeout_ms: u64,
}

/// One `type` request (W4; TS `BrowserInstanceTypeInput`, `instances.ts:289-296`): the
/// selector, the keystroke text (an EMPTY string is the documented focus-only call), the
/// optional Enter leg, and the shared timeout ceiling — typing and Enter are ONE window.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypeSpec {
    /// The CSS selector of the field.
    pub selector: String,
    /// The text, as keystrokes.
    pub text: String,
    /// Press Enter on the SAME selector afterwards.
    pub press_enter: bool,
    /// The effective timeout both legs share.
    pub timeout_ms: u64,
}

/// What an interaction verb reports (W4; TS `UserClickResult`/`UserTypeResult` minus the
/// `clicked`/`typed` flag the doors stamp): the instance id, the page's url and title
/// AFTER the interaction (an interaction can navigate), and the per-op refusal window.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InteractionReport {
    /// The instance id.
    pub id: String,
    /// The page's current URL (`''` when unreadable).
    pub url: String,
    /// The page's title, capped at 200 characters (`''` when unreadable).
    pub title: String,
    /// The refusal the interaction's window recorded, naming the rule.
    pub blocked_navigation: Option<String>,
    /// Dialogs dismissed during this operation, with bounded messages.
    pub dialog_dismissed: Vec<DialogRecord>,
    /// Dialogs accepted during this operation, including prompt responses.
    pub dialog_accepted: Vec<DialogRecord>,
    /// Popup URLs closed by the default close posture during this operation.
    pub popup_closed: Vec<String>,
    /// Download attempts observed during this operation; no saved path is claimed.
    pub download_attempts: Vec<DownloadAttempt>,
    /// True when the main document was still navigating when the bounded wait expired.
    pub navigating: bool,
    /// URL captured before the operation began.
    pub previous_url: String,
    /// `Some(bool)` when both document URLs are known; `None` while a post-op URL is pending.
    pub url_changed: Option<bool>,
}

/// Scroll action receipt plus the ordinary truthful post-action document/event report.
#[derive(Debug, Clone, PartialEq)]
pub struct ScrollInteractionReport {
    pub interaction: InteractionReport,
    pub scroll: ScrollReport,
}

/// What start/navigate/list report (TS `BrowserInstanceSummary` + the per-op extras).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstanceSummary {
    /// The instance id, `browser-<uuid>` (legacy fixtures may use `browser-N`).
    pub id: String,
    /// The page's current URL (`''` when unreadable).
    pub url: String,
    /// The page's title, capped at 200 characters (`''` when unreadable).
    pub title: String,
    /// Millis since the Unix epoch when the instance started.
    pub started_at: u64,
    /// The creator captured at start. This is host inventory metadata, not a model receipt field.
    pub owner: InstanceOwner,
    /// The first request-gate refusal the op recorded, naming the rule.
    pub blocked_navigation: Option<String>,
    /// Dialogs dismissed during the start/navigate operation.
    pub dialog_dismissed: Vec<DialogRecord>,
    /// Dialogs accepted during the start/navigate operation.
    pub dialog_accepted: Vec<DialogRecord>,
    /// Popup URLs closed during the start/navigate operation.
    pub popup_closed: Vec<String>,
    /// Download attempts observed during the start/navigate operation.
    pub download_attempts: Vec<DownloadAttempt>,
    /// Whether the main document was still navigating at receipt time.
    pub navigating: bool,
    /// URL captured before the operation began (`about:blank` for a fresh start).
    pub previous_url: String,
    /// Whether the document URL changed, or `None` when the post-op URL is pending.
    pub url_changed: Option<bool>,
}

/// Internal document metadata shared by interaction and summary receipts.
struct DocumentReport {
    url: String,
    title: String,
    navigating: bool,
    previous_url: String,
    url_changed: Option<bool>,
}

/// Bound one engine stage by the registry operation's monotonic deadline. The lazy closure keeps
/// third-party handles from being invoked eagerly after earlier stages consume the whole budget.
async fn within_engine_deadline<F, T>(
    deadline: &OperationDeadline,
    future: impl FnOnce() -> F,
) -> Result<T, EngineError>
where
    F: Future<Output = Result<T, EngineError>>,
{
    if deadline.is_expired() {
        return Err(EngineError::new(format!(
            "browser operation timed out after {} ms.",
            deadline.timeout_ms()
        )));
    }
    let output = tokio::time::timeout(deadline.remaining(), async {
        if deadline.is_expired() {
            return Err(EngineError::new(format!(
                "browser operation timed out after {} ms.",
                deadline.timeout_ms()
            )));
        }
        future().await
    })
    .await;
    match output {
        Ok(result) if !deadline.is_expired() => result,
        Ok(_) | Err(_) => Err(EngineError::new(format!(
            "browser operation timed out after {} ms.",
            deadline.timeout_ms()
        ))),
    }
}

/// Await a mutation/receipt operation without extending the caller's deadline.
/// The operation sets `committed` only after its synchronous state/cache/primary commit and has no
/// further await. A biased select preserves simultaneous-ready success; if the deadline wins after
/// that commit, the already-complete operation is polled once more without adding a grace period.
async fn await_committed<F, T>(
    deadline: &OperationDeadline,
    committed: &AtomicBool,
    operation: F,
    timeout_error: impl Fn() -> EngineError,
) -> Result<T, EngineError>
where
    F: Future<Output = Result<T, EngineError>>,
{
    tokio::pin!(operation);
    let output = tokio::select! {
        biased;
        output = &mut operation => output,
        _ = tokio::time::sleep(deadline.remaining()) => {
            if committed.load(Ordering::Acquire) {
                operation.await
            } else {
                return Err(timeout_error());
            }
        }
    };
    match output {
        Ok(value) => Ok(value),
        Err(_error) if deadline.is_expired() && !committed.load(Ordering::Acquire) => {
            Err(timeout_error())
        }
        Err(error) => Err(error),
    }
}

/// Run one locked registry interaction with a deadline that starts before lock acquisition.
/// The lazy operation is not invoked when the budget is already exhausted or the lock outlives it.
async fn run_locked_with_deadline<F, T>(
    entry: &Arc<Entry>,
    deadline: &OperationDeadline,
    operation: impl FnOnce() -> F,
    timeout_error: impl Fn() -> EngineError,
) -> Result<T, EngineError>
where
    F: Future<Output = Result<T, EngineError>>,
{
    let run = async {
        let _operation_guard = entry.lock_operation().await;
        if deadline.is_expired() {
            return Err(timeout_error());
        }
        operation().await
    };
    match tokio::time::timeout(deadline.remaining(), run).await {
        Ok(Ok(value)) if !deadline.is_expired() => Ok(value),
        Ok(Ok(_)) => Err(timeout_error()),
        Ok(Err(_error)) if deadline.is_expired() => Err(timeout_error()),
        Ok(Err(error)) => Err(error),
        Err(_) => Err(timeout_error()),
    }
}

/// Build a non-authoritative mid-unload receipt without reading the page again.
fn pending_document_report(
    previous_url: String,
    navigation: NavigationState,
    fallback_url: String,
) -> DocumentReport {
    let url = navigation.url.clone().unwrap_or(fallback_url);
    let url_changed = if previous_url.is_empty() {
        None
    } else {
        navigation
            .url
            .as_ref()
            .map(|target| target.as_str() != previous_url.as_str())
    };

    DocumentReport {
        url,
        title: String::new(),
        navigating: true,
        previous_url,
        url_changed,
    }
}

struct Entry {
    id: String,
    /// The current PRIMARY page handle. Page-kill promotion and explicit `selectPage` replace
    /// this cell under the operation lock; explicit page adapters never mutate it themselves.
    handle: Mutex<Arc<dyn InstanceHandle>>,
    /// One async operation window per browser entry. The guard covers begin_op through the final
    /// dialog/popup/navigation/blocked read; waiting callers never share that mutable window.
    operation: Arc<tokio::sync::Mutex<()>>,
    /// Page-keyed viewport-write generations shared with delayed screenshot restoration.
    generations: Arc<Mutex<HashMap<String, Arc<AtomicU64>>>>,
    started_at: u64,
    /// Creator metadata is assigned once, at registration, and never reassigned by later use.
    owner: InstanceOwner,
    /// Launch ceiling retained for handle operations that have no per-call timeout parameter.
    /// Chromium stores the same launch timeout on its instance handle.
    timeout_ms: u64,
    evicted: AtomicBool,
}

impl Entry {
    fn handle(&self) -> Arc<dyn InstanceHandle> {
        self.handle.lock().expect("entry handle").clone()
    }

    fn set_handle(&self, handle: Arc<dyn InstanceHandle>) {
        *self.handle.lock().expect("entry handle") = handle;
    }

    /// Serialize one entry's complete operation, including its final report. Tokio's guard is
    /// released on success, error, timeout, and caller cancellation; separate entries have
    /// separate guards and therefore retain concurrent operation.
    async fn lock_operation(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.operation.lock().await
    }

    /// Share this entry's operation and one stable page's generation with the screenshot door.
    fn capture_operation(self: &Arc<Self>, page_id: Option<String>) -> BrowserCaptureOperation {
        BrowserCaptureOperation::new(
            Arc::as_ptr(self) as usize,
            Arc::clone(&self.operation),
            Arc::clone(&self.generations),
            page_id,
        )
    }
}

/// Nested live-capture rungs borrow the door's guard instead of deadlocking on the same mutex.
fn capture_operation_is_current(entry: &Arc<Entry>) -> bool {
    BrowserCaptureOperation::is_current(Arc::as_ptr(entry) as usize)
}

struct State {
    /// Insertion order — the order the agent started them in (TS `:657-659`).
    entries: Vec<Arc<Entry>>,
    issued: u64,
    launching: usize,
    disposed: bool,
}

/// The registry. One per harness instance (W4b: one per SESSION, owned by
/// [`super::hosts::BrowserHostMap`]). `state` is behind an `Arc` so the
/// disconnect listeners (which must be `'static`) can reach it.
pub struct BrowserRegistry<L: InstanceLauncher> {
    launcher: Arc<L>,
    posture: GatePosture,
    label: String,
    max_instances: usize,
    /// Hidden deterministic fixture mode; production constructors always use UUID ids.
    legacy_ids: bool,
    state: Arc<Mutex<State>>,
}

impl<L: InstanceLauncher> BrowserRegistry<L> {
    /// A registry over one launcher, the given posture and cap.
    #[must_use]
    pub fn new(launcher: Arc<L>, posture: GatePosture, max_instances: usize) -> Self {
        Self::new_mode(launcher, posture, max_instances, false)
    }

    /// Deterministic numeric-id fixture for legacy transcript tests. Host maps and all production
    /// callers use [`new`](Self::new), which emits only UUID v4 ids.
    #[doc(hidden)]
    #[must_use]
    pub fn new_legacy(launcher: Arc<L>, posture: GatePosture, max_instances: usize) -> Self {
        Self::new_mode(launcher, posture, max_instances, true)
    }

    fn new_mode(
        launcher: Arc<L>,
        posture: GatePosture,
        max_instances: usize,
        legacy_ids: bool,
    ) -> Self {
        Self {
            launcher,
            posture,
            label: "browser".to_string(),
            // A non-positive cap is a mistake, and the honest reading is "one at a time"
            // (TS `:351-358`).
            max_instances: max_instances.max(1),
            legacy_ids,
            state: Arc::new(Mutex::new(State {
                entries: Vec::new(),
                issued: 0,
                launching: 0,
                disposed: false,
            })),
        }
    }

    /// The per-session cap the registry enforces (the deployment's `maxInstances` — T28/W14a
    /// wired `BrowserOptions` through `BrowserHostMap::new`, and this is the pin's read).
    #[must_use]
    pub fn max_instances(&self) -> usize {
        self.max_instances
    }

    fn require_entry(&self, id: &str) -> Result<Arc<Entry>, EngineError> {
        let state = self.state.lock().expect("registry state");

        state
            .entries
            .iter()
            .find(|entry| entry.id == id)
            .cloned()
            .ok_or_else(|| EngineError::new(unknown_id_failure(&self.label, id)))
    }

    /// The labelled require (TS `requireEntry(id, label)`, `instances.ts:410-419`): the
    /// `browser` label words the unknown-id sentence the registry's own verbs use; the
    /// `userClick`/`userType` labels word it as "needs a live browser instance" (the
    /// other two sentences of `unknownIdFailure`).
    fn require_labeled(&self, id: &str, label: &str) -> Result<Arc<Entry>, EngineError> {
        self.require_entry(id).map_err(|error| {
            if label == self.label {
                error
            } else {
                EngineError::new(format!(
                    "{label} needs a live browser instance: \"{id}\" is not one, and the browser tool's action \"list\" reports the live ids."
                ))
            }
        })
    }

    /// THE PER-ID ACCESSOR (W4, the engine gap W3 reported): the live instance's page AS
    /// a [`BrowserSession`] — capture/settle/measure/url/title/close all delegate to the
    /// handle (the capture/geometry verbs W4 added to it), which is exactly the seam
    /// [`crate::ports::BrowserHost::instance`] hands the screenshot door's `browserId`
    /// arm. `None` for an id this registry never issued or that died; the door then
    /// refuses with its own sentence (the same wording as [`unknown_id_failure`]).
    ///
    /// THE CLOSE SEMANTICS: the adapter's `close` tears the INSTANCE down (page →
    /// context → browser), because there is no pool slot behind an instance — a session
    /// caller that closes what it opened is closing the instance. The screenshot live
    /// arm never closes (TS `instances.ts:773-815` navigates and closes nothing).
    #[must_use]
    pub fn session(&self, id: &str) -> Option<Arc<dyn BrowserSession>> {
        let entry = {
            let state = self.state.lock().expect("registry state");

            state.entries.iter().find(|entry| entry.id == id)?.clone()
        };

        Some(Arc::new(HandleSession {
            entry: Arc::clone(&entry),
            handle: entry.handle(),
            close_instance: true,
        }))
    }

    /// The operation handle used by the live screenshot door before it resolves a stable page.
    /// Acquisition and re-resolution therefore cannot race a primary-page selection.
    pub(crate) fn live_capture_operation(
        &self,
        id: &str,
    ) -> Result<BrowserCaptureOperation, EngineError> {
        self.require_entry(id)
            .map(|entry| entry.capture_operation(None))
    }

    /// List the stable pages of one instance. Titles use the same 200-character report cap as
    /// instance summaries; the primary flag describes the current explicit/promotion state.
    pub async fn pages(&self, id: &str) -> Result<Vec<PageInfo>, EngineError> {
        let entry = self.require_entry(id)?;
        // Primary selection updates the engine ledger and Entry.handle under this same guard.
        // Taking it here prevents a concurrent `pages` read from observing only one half.
        let _operation_guard = entry.lock_operation().await;
        let mut pages = entry.handle().pages().await?;
        for page in &mut pages {
            page.title = truncate_title(&page.title);
        }
        Ok(pages)
    }

    /// Alias for [`BrowserRegistry::pages`].
    pub async fn list_pages(&self, id: &str) -> Result<Vec<PageInfo>, EngineError> {
        self.pages(id).await
    }

    /// Select a raw low-level page adapter without changing the primary used by legacy registry
    /// verbs. This escape hatch is not operation-window locked; public tool doors use the locked
    /// `*_page` registry methods below instead of calling mutation verbs on this raw handle.
    pub async fn page(
        &self,
        id: &str,
        page_id: &str,
    ) -> Result<Arc<dyn InstanceHandle>, EngineError> {
        let entry = self.require_entry(id)?;
        Ok(Arc::from(entry.handle().page(page_id).await?))
    }

    /// Selection-adapter alias for capture/interaction callers integrating later `page` args.
    pub async fn select_page(
        &self,
        id: &str,
        page_id: &str,
    ) -> Result<Arc<dyn InstanceHandle>, EngineError> {
        self.page(id, page_id).await
    }

    /// Capture/settle/measure session bound to a selected page. Closing this adapter closes that
    /// page; the legacy [`BrowserRegistry::session`] close behavior is unchanged.
    pub async fn session_for_page(
        &self,
        id: &str,
        page_id: &str,
    ) -> Result<Arc<dyn BrowserSession>, EngineError> {
        let entry = self.require_entry(id)?;
        let handle: Arc<dyn InstanceHandle> = Arc::from(entry.handle().page(page_id).await?);
        Ok(Arc::new(HandleSession {
            entry: Arc::clone(&entry),
            handle,
            close_instance: false,
        }))
    }

    /// Alias for [`BrowserRegistry::session_for_page`].
    pub async fn session_on_page(
        &self,
        id: &str,
        page_id: &str,
    ) -> Result<Arc<dyn BrowserSession>, EngineError> {
        self.session_for_page(id, page_id).await
    }

    /// Read the bounded popup-opened receipts from the current operation window.
    pub async fn popup_opened(&self, id: &str) -> Result<Vec<PopupOpened>, EngineError> {
        let entry = self.require_entry(id)?;
        let _operation_guard = entry.lock_operation().await;
        Ok(entry.handle().popup_opened())
    }

    /// Read popup-opened receipts from an explicitly selected page under the entry guard.
    pub async fn popup_opened_page(
        &self,
        id: &str,
        page_id: &str,
    ) -> Result<Vec<PopupOpened>, EngineError> {
        let entry = self.require_entry(id)?;
        let _operation_guard = entry.lock_operation().await;
        let handle: Arc<dyn InstanceHandle> = Arc::from(entry.handle().page(page_id).await?);
        Ok(handle.popup_opened())
    }

    /// Drain one S8 ring from the instance, independently of its primary-page selection.
    pub async fn logs(
        &self,
        id: &str,
        kind: LogKind,
        max_bytes: Option<usize>,
    ) -> Result<BrowserLogReceipt, EngineError> {
        let entry = self.require_entry(id)?;
        let _operation_guard = entry.lock_operation().await;
        entry.handle().drain_logs(kind, max_bytes).await
    }

    /// Selection-adapter form for public callers that already carry `pageId`. The drain remains
    /// instance-wide and does not alter the primary handle.
    pub async fn logs_page(
        &self,
        id: &str,
        page_id: &str,
        kind: LogKind,
        max_bytes: Option<usize>,
    ) -> Result<BrowserLogReceipt, EngineError> {
        let entry = self.require_entry(id)?;
        let _operation_guard = entry.lock_operation().await;
        let handle: Arc<dyn InstanceHandle> = Arc::from(entry.handle().page(page_id).await?);
        handle.drain_logs(kind, max_bytes).await
    }

    /// Save context credentials to an explicit path without returning the JSON document.
    pub async fn state_save(
        &self,
        id: &str,
        path: &std::path::Path,
    ) -> Result<BrowserStateSaveReceipt, EngineError> {
        let entry = self.require_entry(id)?;
        let _operation_guard = entry.lock_operation().await;
        entry.handle().save_state(path).await
    }

    /// Load context credentials into the existing browser/context and preserve all live pages.
    pub async fn state_load(
        &self,
        id: &str,
        path: &std::path::Path,
    ) -> Result<BrowserStateLoadReceipt, EngineError> {
        let entry = self.require_entry(id)?;
        let _operation_guard = entry.lock_operation().await;
        entry.handle().load_state(path).await
    }

    /// Selected-page aliases share the same context-wide state operation and primary selection.
    pub async fn state_save_page(
        &self,
        id: &str,
        page_id: &str,
        path: &std::path::Path,
    ) -> Result<BrowserStateSaveReceipt, EngineError> {
        let entry = self.require_entry(id)?;
        let _operation_guard = entry.lock_operation().await;
        let handle: Arc<dyn InstanceHandle> = Arc::from(entry.handle().page(page_id).await?);
        handle.save_state(path).await
    }

    pub async fn state_load_page(
        &self,
        id: &str,
        page_id: &str,
        path: &std::path::Path,
    ) -> Result<BrowserStateLoadReceipt, EngineError> {
        let entry = self.require_entry(id)?;
        let _operation_guard = entry.lock_operation().await;
        let handle: Arc<dyn InstanceHandle> = Arc::from(entry.handle().page(page_id).await?);
        handle.load_state(path).await
    }

    /// Evict an entry (TS `evict`, `:386-388`): remove it when still owned.
    fn evict(&self, entry: &Arc<Entry>) {
        entry.evicted.store(true, Ordering::Release);

        if let Ok(mut state) = self.state.lock()
            && state.entries.iter().any(|owned| Arc::ptr_eq(owned, entry))
        {
            state.entries.retain(|owned| !Arc::ptr_eq(owned, entry));
        }
    }

    /// Close one entry: evict FIRST, then close best-effort (TS `closeEntry`, `:424-435`).
    /// An already-evicted entry is not closed twice. Closing waits for any in-flight operation
    /// window so teardown cannot race that operation's final report.
    async fn close_entry(&self, entry: &Arc<Entry>) {
        let _operation_guard = entry.lock_operation().await;
        if entry.evicted.load(Ordering::Acquire) {
            return;
        }

        entry.evicted.store(true, Ordering::Release);
        self.evict(entry);

        let _ = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            entry.handle().close_instance(),
        )
        .await;
    }

    /// Close a launch that failed before it could be registered in the live-entry list.
    async fn close_unregistered(
        &self,
        id: &str,
        handle: Arc<dyn InstanceHandle>,
        timeout_ms: u64,
        owner: InstanceOwner,
    ) {
        let entry = Arc::new(Entry {
            id: id.to_string(),
            handle: Mutex::new(handle),
            operation: Arc::new(tokio::sync::Mutex::new(())),
            generations: Arc::new(Mutex::new(HashMap::new())),
            started_at: now_ms(),
            owner,
            timeout_ms,
            evicted: AtomicBool::new(false),
        });
        self.close_entry(&entry).await;
    }

    /// Read URL/title best-effort, preserving the existing empty-on-wedged-page behavior.
    async fn report_url_title(entry: &Arc<Entry>) -> (String, String) {
        Self::report_url_title_on(&entry.handle()).await
    }

    async fn report_url_title_on(handle: &Arc<dyn InstanceHandle>) -> (String, String) {
        let url = handle.url().await.unwrap_or_default();
        let title = handle.title().await.unwrap_or_default();

        (url, truncate_title(&title))
    }

    /// Immediate report for `list`, where no post-interaction navigation wait is appropriate.
    async fn report_immediate(entry: &Arc<Entry>) -> DocumentReport {
        let (url, title) = Self::report_url_title(entry).await;
        let navigating = entry.handle().navigation_state().pending;

        DocumentReport {
            previous_url: url.clone(),
            url,
            title,
            navigating,
            url_changed: None,
        }
    }

    /// Wait for actual navigation lifecycle, then read a committed document. If the bounded
    /// wait expires mid-unload, return `navigating` without reading URL/title again: an old or
    /// empty title from that document is not authoritative.
    async fn report_after_interaction_on(
        handle: &Arc<dyn InstanceHandle>,
        previous_url: String,
    ) -> DocumentReport {
        handle.wait_for_navigation(NAVIGATION_SETTLE_TIMEOUT).await;
        let navigation = handle.navigation_state();

        if navigation.pending {
            let fallback_url = previous_url.clone();
            return pending_document_report(previous_url.clone(), navigation.clone(), fallback_url);
        }

        let (url, title) = Self::report_url_title_on(handle).await;
        // A navigation can start between the wait and the reads. Re-check before treating
        // those reads as authoritative; never return their title as a settled document.
        let after_navigation = handle.navigation_state();
        if after_navigation.pending {
            return pending_document_report(
                previous_url.clone(),
                after_navigation.clone(),
                url.clone(),
            );
        }
        let url_changed = if url.is_empty() || previous_url.is_empty() {
            None
        } else {
            Some(url.as_str() != previous_url.as_str())
        };
        // If lifecycle delivery was missed entirely, a changed URL with an empty title is
        // still an unsafe mid-unload receipt. A non-empty title is evidence that the new
        // document is readable; a pending tracker state above remains authoritative.
        let navigating = url.as_str() != previous_url.as_str()
            && title.is_empty()
            && !after_navigation.committed;
        let title = if navigating { String::new() } else { title };

        DocumentReport {
            url,
            title,
            navigating,
            previous_url,
            url_changed,
        }
    }

    async fn report_after_interaction_deadline_on(
        handle: &Arc<dyn InstanceHandle>,
        previous_url: String,
        deadline: &OperationDeadline,
    ) -> Result<DocumentReport, InteractionFailure> {
        if deadline.is_expired() {
            return Err(deadline.interaction_timeout());
        }

        let wait_budget = NAVIGATION_SETTLE_TIMEOUT.min(deadline.remaining());
        within_deadline_lazy(deadline, || handle.wait_for_navigation(wait_budget)).await?;
        let navigation = handle.navigation_state();
        if navigation.pending {
            return Ok(pending_document_report(
                previous_url.clone(),
                navigation,
                previous_url.clone(),
            ));
        }

        if deadline.is_expired() {
            return Err(deadline.interaction_timeout());
        }
        let url = within_deadline_lazy(deadline, || handle.url())
            .await?
            .unwrap_or_default();
        if deadline.is_expired() {
            return Err(deadline.interaction_timeout());
        }
        let title = within_deadline_lazy(deadline, || handle.title())
            .await?
            .unwrap_or_default();
        let title = truncate_title(&title);

        // A navigation can start between the wait and the reads. Re-check before treating those
        // reads as authoritative; never return their title as a settled document.
        let after_navigation = handle.navigation_state();
        if after_navigation.pending {
            return Ok(pending_document_report(
                previous_url.clone(),
                after_navigation,
                url,
            ));
        }
        let url_changed = if url.is_empty() || previous_url.is_empty() {
            None
        } else {
            Some(url.as_str() != previous_url.as_str())
        };
        let navigating = url.as_str() != previous_url.as_str()
            && title.is_empty()
            && !after_navigation.committed;
        let title = if navigating { String::new() } else { title };

        Ok(DocumentReport {
            url,
            title,
            navigating,
            previous_url,
            url_changed,
        })
    }

    fn summary(entry: &Arc<Entry>, document: DocumentReport) -> InstanceSummary {
        Self::summary_on(entry, &entry.handle(), document)
    }

    fn summary_on(
        entry: &Arc<Entry>,
        handle: &Arc<dyn InstanceHandle>,
        document: DocumentReport,
    ) -> InstanceSummary {
        let events = handle.operation_events();

        InstanceSummary {
            id: entry.id.clone(),
            url: document.url,
            title: document.title,
            started_at: entry.started_at,
            owner: entry.owner.clone(),
            blocked_navigation: handle.blocked_navigation(),
            dialog_dismissed: events.dialog_dismissed,
            dialog_accepted: events.dialog_accepted,
            popup_closed: events.popup_closed,
            download_attempts: events.download_attempts,
            navigating: document.navigating,
            previous_url: document.previous_url,
            url_changed: document.url_changed,
        }
    }

    fn interaction_on(
        entry: &Arc<Entry>,
        handle: &Arc<dyn InstanceHandle>,
        document: DocumentReport,
    ) -> InteractionReport {
        let events = handle.operation_events();

        InteractionReport {
            id: entry.id.clone(),
            url: document.url,
            title: document.title,
            blocked_navigation: handle.blocked_navigation(),
            dialog_dismissed: events.dialog_dismissed,
            dialog_accepted: events.dialog_accepted,
            popup_closed: events.popup_closed,
            download_attempts: events.download_attempts,
            navigating: document.navigating,
            previous_url: document.previous_url,
            url_changed: document.url_changed,
        }
    }

    /// Read the pre-operation URL on the caller's handle without consuming a second full budget.
    /// The entry operation guard is held by the public primary/selected-page door.
    async fn core_previous_url_on(
        &self,
        entry: &Arc<Entry>,
        handle: &Arc<dyn InstanceHandle>,
        deadline: &OperationDeadline,
        tool: &str,
        selector: &str,
    ) -> Result<String, EngineError> {
        if deadline.is_expired() {
            return Err(reshape_interaction(
                tool,
                selector,
                &entry.id,
                deadline.interaction_timeout(),
                format!("{tool} failed"),
            ));
        }
        within_deadline_lazy(deadline, || handle.url())
            .await
            .map(|url| url.unwrap_or_default())
            .map_err(|failure| {
                reshape_interaction(tool, selector, &entry.id, failure, format!("{tool} failed"))
            })
    }

    /// Handle-explicit form shared by primary and selected-page operations. The caller holds the
    /// entry operation guard, so the selected handle and its final event window stay together.
    async fn complete_core_interaction_on(
        &self,
        entry: &Arc<Entry>,
        handle: &Arc<dyn InstanceHandle>,
        previous_url: String,
        result: Result<(), InteractionFailure>,
        tool: &str,
        selector: &str,
        deadline: &OperationDeadline,
    ) -> Result<InteractionReport, EngineError> {
        if let Err(failure) = result {
            return Err(reshape_interaction(
                tool,
                selector,
                &entry.id,
                normalize_operation_timeout(failure, deadline.timeout_ms()),
                format!("{tool} failed"),
            ));
        }
        let document = Self::report_after_interaction_deadline_on(handle, previous_url, deadline)
            .await
            .map_err(|failure| {
                reshape_interaction(tool, selector, &entry.id, failure, format!("{tool} failed"))
            })?;
        Ok(Self::interaction_on(entry, handle, document))
    }

    /// Run optional-selector typing and its optional Enter leg as one registry operation. The
    /// handle's `type_text` opens the sole per-op window; `press_enter` deliberately does not open
    /// another one. An empty selector is the focused-Enter sentinel, so focused typing never
    /// resolves or changes the selector between the two stages.
    async fn type_text_operation(
        &self,
        id: &str,
        label: &str,
        spec: &TypeTextSpec,
        press_enter: bool,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> Result<InteractionReport, EngineError> {
        let entry = self.require_labeled(id, label)?;
        // Both primary public typing doors converge here; locking once avoids a nested
        // non-reentrant lock while typing and optional Enter share one operation window.
        let _operation_guard = entry.lock_operation().await;
        let handle = entry.handle();
        self.type_text_operation_on(&entry, &handle, spec, press_enter, timeout_ms, dialog)
            .await
    }

    /// Handle-explicit typing operation shared by primary and selected-page doors. The caller
    /// holds the entry guard before this deadline is created.
    async fn type_text_operation_on(
        &self,
        entry: &Arc<Entry>,
        handle: &Arc<dyn InstanceHandle>,
        spec: &TypeTextSpec,
        press_enter: bool,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> Result<InteractionReport, EngineError> {
        let deadline = OperationDeadline::new(timeout_ms);
        let selector = spec.selector.as_deref().unwrap_or("");
        let previous_url = self
            .core_previous_url_on(entry, handle, &deadline, "userType", selector)
            .await?;

        // Capture the remaining budget once: a third-party handle must never be called with a
        // zero budget after the pre-operation URL read has consumed the operation.
        let remaining = deadline.remaining_ms();
        let result = if remaining == 0 {
            Err(deadline.interaction_timeout())
        } else {
            let typing = within_deadline_lazy(&deadline, || {
                handle.type_text_with_dialog(spec, remaining, dialog.clone())
            })
            .await
            .and_then(|result| result);
            if let Err(failure) = typing {
                Err(failure)
            } else if !press_enter {
                Ok(())
            } else {
                // Enter is a later stage of the SAME operation, not a fresh timeout or window.
                let remaining = deadline.remaining_ms();
                if remaining == 0 {
                    Err(deadline.interaction_timeout())
                } else {
                    within_deadline_lazy(&deadline, || handle.press_enter(selector, remaining))
                        .await
                        .and_then(|result| result)
                }
            }
        };

        self.complete_core_interaction_on(
            entry,
            handle,
            previous_url,
            result,
            "userType",
            selector,
            &deadline,
        )
        .await
    }

    /// `start`: validate, gate the URL, mint the id, launch, wire the disconnect listener.
    ///
    /// # Errors
    ///
    /// The refusal sentences of TS `start` (`instances.ts:437-573`), each naming the rule.
    pub async fn start(&self, input: InstanceRequest) -> Result<InstanceSummary, EngineError> {
        self.start_mode(input, PopupPosture::Close, NavigationOptions::default())
            .await
    }

    /// Start with explicit creator metadata. Direct library callers use [`start`](Self::start),
    /// which leaves the owner empty; the tool dispatch uses this form for segment ownership.
    pub async fn start_owned(
        &self,
        input: InstanceRequest,
        owner: InstanceOwner,
    ) -> Result<InstanceSummary, EngineError> {
        self.start_mode_owned(
            input,
            PopupPosture::Close,
            NavigationOptions::default(),
            owner,
        )
        .await
    }

    /// Start with an explicit popup posture. `Close` takes the original launch path; `Keep`
    /// launches at about:blank, installs the posture, and only then performs the first source
    /// navigation so load-time `target=_blank` popups are observable.
    pub async fn start_with_popup_posture(
        &self,
        input: InstanceRequest,
        popup_posture: PopupPosture,
    ) -> Result<InstanceSummary, EngineError> {
        self.start_mode(input, popup_posture, NavigationOptions::default())
            .await
    }

    /// Short alias for callers that spell the option as a popup mode.
    pub async fn start_with_popup(
        &self,
        input: InstanceRequest,
        popup_posture: PopupPosture,
    ) -> Result<InstanceSummary, EngineError> {
        self.start_mode(input, popup_posture, NavigationOptions::default())
            .await
    }

    /// Explicit kept-popup start convenience; the default [`BrowserRegistry::start`] remains D5.
    pub async fn start_keep(&self, input: InstanceRequest) -> Result<InstanceSummary, EngineError> {
        self.start_mode(input, PopupPosture::Keep, NavigationOptions::default())
            .await
    }

    /// Additive options form for the later public door; the original `InstanceRequest` shape is
    /// deliberately unchanged.
    pub async fn start_with_options(
        &self,
        input: InstanceRequest,
        options: InstanceStartOptions,
    ) -> Result<InstanceSummary, EngineError> {
        self.start_mode(input, options.popup_posture, NavigationOptions::default())
            .await
    }

    /// Start with lifecycle, delay, and first-navigation dialog options in addition to popup
    /// posture. The original start methods above always supply the safe defaults.
    pub async fn start_with_navigation_options(
        &self,
        input: InstanceRequest,
        popup_posture: PopupPosture,
        navigation: NavigationOptions,
    ) -> Result<InstanceSummary, EngineError> {
        self.start_mode(input, popup_posture, navigation).await
    }

    /// The owned form used by the browser tool when the model creates a new instance.
    pub async fn start_with_navigation_options_owned(
        &self,
        input: InstanceRequest,
        popup_posture: PopupPosture,
        navigation: NavigationOptions,
        owner: InstanceOwner,
    ) -> Result<InstanceSummary, EngineError> {
        self.start_mode_owned(input, popup_posture, navigation, owner)
            .await
    }

    async fn start_mode(
        &self,
        input: InstanceRequest,
        popup_posture: PopupPosture,
        navigation: NavigationOptions,
    ) -> Result<InstanceSummary, EngineError> {
        self.start_mode_owned(input, popup_posture, navigation, InstanceOwner::default())
            .await
    }

    async fn start_mode_owned(
        &self,
        input: InstanceRequest,
        popup_posture: PopupPosture,
        navigation: NavigationOptions,
        owner: InstanceOwner,
    ) -> Result<InstanceSummary, EngineError> {
        {
            let mut state = self.state.lock().expect("registry state");

            if state.disposed {
                return Err(EngineError::new(DISPOSED_SENTENCE));
            }

            // In-flight launches count toward the cap (TS `:444-448`).
            if state.entries.len() + state.launching >= self.max_instances {
                return Err(EngineError::new(format!(
                    "browser keeps at most {} live instances; kill one with action \"kill\" or action \"killAll\" before starting another.",
                    self.max_instances
                )));
            }

            if input.url.is_some() && (input.html.is_some() || input.file.is_some()) {
                return Err(EngineError::new(
                    "browser action \"start\" accepts either a \"url\" or a local page source, not both.",
                ));
            }

            state.launching += 1;
        }

        let result = self
            .run_start(input, popup_posture, navigation, owner)
            .await;

        if let Ok(mut state) = self.state.lock() {
            state.launching = state.launching.saturating_sub(1);
        }

        result
    }

    async fn run_start(
        &self,
        input: InstanceRequest,
        popup_posture: PopupPosture,
        navigation: NavigationOptions,
        owner: InstanceOwner,
    ) -> Result<InstanceSummary, EngineError> {
        // The target: `about:blank` when no source (no posture needed), the gated URL
        // otherwise; a LOCAL source takes no URL gate — its disk reach is the launcher's
        // per-source route grant (TS `:462-477`).
        let target = match (&input.url, &input.file) {
            (Some(url), _) => Some(gate_page_url(url, &self.label, &self.posture).await?),
            (None, Some(file)) => {
                file_source_within(&file.to_string_lossy()).map_err(EngineError::new)?;
                assert_file_source_readable(&self.label, file)?;

                None
            }
            _ => None,
        };

        timeout_within(input.timeout_ms).map_err(EngineError::new)?;
        viewport_within(&input.viewport).map_err(EngineError::new)?;
        if navigation.wait_until != WaitUntil::Load
            && (input.html.is_some() || (input.url.is_none() && input.file.is_none()))
        {
            return Err(EngineError::new(
                "browser start supports only waitUntil \"load\" with an \"html\" or blank source; use \"load\" or omit it.",
            ));
        }

        // UUID v4 makes ids unique across sessions as well as within one registry. The numeric
        // counter exists only in the hidden legacy fixture constructor.
        let id = if self.legacy_ids {
            let mut state = self.state.lock().expect("registry state");
            state.issued += 1;
            format!("browser-{}", state.issued)
        } else {
            format!("browser-{}", crate::ids::new_id())
        };

        // Launch, the optional local navigation/blank settle, and the final receipt all share one
        // caller deadline. URL launch performs its own initial navigation inside the launcher.
        let deadline = OperationDeadline::new(input.timeout_ms);
        let launch_spec = LaunchSpec {
            url: target.clone(),
            viewport: input.viewport,
            timeout_ms: input.timeout_ms,
        };
        let launch = async {
            if popup_posture == PopupPosture::Keep {
                self.launcher
                    .launch_with_popup_options(&launch_spec, PopupPosture::Keep, &navigation)
                    .await
            } else {
                self.launcher
                    .launch_with_options(&launch_spec, &navigation)
                    .await
            }
        };
        let handle = within_engine_deadline(&deadline, || launch)
            .await
            .map_err(|error| EngineError::new(format!(
                "browser could not start an instance — action \"start\" launches a dedicated Chromium, so check that the browser is installed and the url is reachable ({error})."
            )))?;

        let handle: Arc<dyn InstanceHandle> = Arc::from(handle);

        // A launch that resolved AFTER dispose is closed, not parked (TS `:507-514`).
        if self.state.lock().expect("registry state").disposed {
            self.close_unregistered(&id, Arc::clone(&handle), input.timeout_ms, owner.clone())
                .await;

            return Err(EngineError::new(DISPOSED_SENTENCE));
        }

        // HTML/file sources navigate after launch; a blank start only needs its requested delay.
        // URL starts already received lifecycle wait and delay inside the launcher, so no second
        // navigation or delay is performed here.
        let local = local_source(&input);
        let blank_delay = target.is_none() && local.is_none() && navigation.delay_ms > 0;
        if local.is_some() || blank_delay {
            let source = local.clone();
            let options = navigation.clone();
            let operation_handle = Arc::clone(&handle);
            let remaining = deadline.remaining_ms();
            let work = async move {
                if let Some(source) = source {
                    operation_handle
                        .navigate_source_with_options(&source, remaining, &options)
                        .await
                } else {
                    operation_handle
                        .settle(&SettleRequest {
                            wait_for_selector: None,
                            delay_ms: options.delay_ms,
                        })
                        .await
                }
            };
            if let Err(error) = within_engine_deadline(&deadline, || work).await {
                self.close_unregistered(&id, Arc::clone(&handle), input.timeout_ms, owner.clone())
                    .await;

                return Err(error);
            }
        }

        let entry = Arc::new(Entry {
            id: id.clone(),
            handle: Mutex::new(Arc::clone(&handle)),
            operation: Arc::new(tokio::sync::Mutex::new(())),
            generations: Arc::new(Mutex::new(HashMap::new())),
            started_at: now_ms(),
            owner,
            timeout_ms: input.timeout_ms,
            evicted: AtomicBool::new(false),
        });
        // Publish the entry only with its initial operation window locked, so a caller that sees
        // it through list cannot begin a click before start's summary has read that window.
        let operation_guard = entry.lock_operation().await;

        // Registered BEFORE the disconnect listener: a browser that dies in the same tick
        // as its own launch must still find the entry to evict (TS `:547-554`).
        self.state
            .lock()
            .expect("registry state")
            .entries
            .push(Arc::clone(&entry));

        // The listener is `'static`: it holds the Arc'd state and the entry, and evicts by
        // pointer identity (TS `evict`).
        let registry_state = Arc::clone(&self.state);
        let entry_for_listener = Arc::clone(&entry);

        handle.on_disconnect(Arc::new(move || {
            entry_for_listener.evicted.store(true, Ordering::Release);

            if let Ok(mut state) = registry_state.lock() {
                state
                    .entries
                    .retain(|owned| !Arc::ptr_eq(owned, &entry_for_listener));
            }
        }));

        let document = match Self::report_after_interaction_deadline_on(
            &handle,
            "about:blank".to_string(),
            &deadline,
        )
        .await
        {
            Ok(document) => document,
            Err(failure) => {
                drop(operation_guard);
                self.close_entry(&entry).await;
                return Err(reshape_interaction(
                    "browser start",
                    "",
                    &id,
                    failure,
                    "browser start failed".to_string(),
                ));
            }
        };

        Ok(Self::summary(&entry, document))
    }

    /// `navigate`: exactly one source, gated like start; a refused EXISTING instance is
    /// not killed (TS `:575-652`).
    ///
    /// # Errors
    ///
    /// The refusal sentences of TS `navigate`, each naming the id and the rule.
    pub async fn navigate(
        &self,
        id: &str,
        input: InstanceRequest,
    ) -> Result<InstanceSummary, EngineError> {
        self.navigate_with_options(id, input, NavigationOptions::default())
            .await
    }

    /// Navigate with lifecycle, delay, and dialog options under the entry's operation lock.
    pub async fn navigate_with_options(
        &self,
        id: &str,
        input: InstanceRequest,
        navigation: NavigationOptions,
    ) -> Result<InstanceSummary, EngineError> {
        let entry = self.require_entry(id)?;
        let _operation_guard = entry.lock_operation().await;
        let handle = entry.handle();
        self.navigate_on(&entry, handle, input, navigation).await
    }

    /// Navigate an explicitly selected page without changing the entry's primary handle.
    async fn navigate_on(
        &self,
        entry: &Arc<Entry>,
        handle: Arc<dyn InstanceHandle>,
        input: InstanceRequest,
        navigation: NavigationOptions,
    ) -> Result<InstanceSummary, EngineError> {
        // The public doors hold the entry guard through summary_on so their begin_op/navigation/
        // event windows cannot overlap.
        if (input.url.is_none()) == (input.html.is_none() && input.file.is_none()) {
            return Err(EngineError::new(if input.url.is_none() {
                "browser action \"navigate\" needs exactly one page source: \"url\", \"html\", or \"file\".".to_string()
            } else {
                "browser action \"navigate\" accepts only one page source: pass one of \"url\", \"html\", or \"file\"."
                    .to_string()
            }));
        }

        if input.file.is_some() && input.html.is_some() {
            return Err(EngineError::new(
                "browser action \"navigate\" accepts only one page source: pass one of \"url\", \"html\", or \"file\".",
            ));
        }

        timeout_within(input.timeout_ms).map_err(EngineError::new)?;
        if navigation.wait_until != WaitUntil::Load && input.html.is_some() {
            return Err(EngineError::new(
                "browser navigate supports only waitUntil \"load\" with an \"html\" source; use \"load\" or omit it.",
            ));
        }

        // Navigation command, lifecycle wait, requested delay, and final-page receipt share this
        // single monotonic caller budget rather than receiving independent full timeouts.
        let deadline = OperationDeadline::new(input.timeout_ms);
        let target = match (&input.url, &input.file) {
            (Some(url), _) => Some(gate_page_url(url, &self.label, &self.posture).await?),
            (None, Some(file)) => {
                file_source_within(&file.to_string_lossy()).map_err(EngineError::new)?;
                assert_file_source_readable(&self.label, file)?;

                None
            }
            _ => None,
        };

        // Capture the document identity before `navigate_*` clears the per-op windows.
        let previous_url = within_engine_deadline(&deadline, || handle.url())
            .await
            .unwrap_or_default();

        let operation_handle = Arc::clone(&handle);
        let operation_target = target.clone();
        let options = navigation.clone();
        let local = local_source(&input);
        let remaining = deadline.remaining_ms();
        let work = async move {
            if let Some(source) = local {
                operation_handle
                    .navigate_source_with_options(&source, remaining, &options)
                    .await
            } else {
                operation_handle
                    .navigate_url_with_options(
                        operation_target.as_deref().unwrap_or("about:blank"),
                        remaining,
                        &options,
                    )
                    .await
            }
        };
        within_engine_deadline(&deadline, || work)
            .await
            .map_err(|error| {
                EngineError::new(match &target {
                    Some(url) => format!(
                        "browser could not open \"{url}\" in {} ({error}).",
                        entry.id
                    ),
                    None => format!(
                        "browser could not render the local page in {} ({error}).",
                        entry.id
                    ),
                })
            })?;

        let document = Self::report_after_interaction_deadline_on(&handle, previous_url, &deadline)
            .await
            .map_err(|failure| {
                reshape_interaction(
                    "browser navigate",
                    "",
                    &entry.id,
                    failure,
                    "browser navigate failed".to_string(),
                )
            })?;

        Ok(Self::summary_on(entry, &handle, document))
    }

    /// Navigate a selected page while leaving the primary page untouched.
    pub async fn navigate_page(
        &self,
        id: &str,
        page_id: &str,
        input: InstanceRequest,
    ) -> Result<InstanceSummary, EngineError> {
        self.navigate_page_with_options(id, page_id, input, NavigationOptions::default())
            .await
    }

    /// Navigate an explicitly selected page with additive lifecycle/delay/dialog options.
    pub async fn navigate_page_with_options(
        &self,
        id: &str,
        page_id: &str,
        input: InstanceRequest,
        navigation: NavigationOptions,
    ) -> Result<InstanceSummary, EngineError> {
        let entry = self.require_entry(id)?;
        let _operation_guard = entry.lock_operation().await;
        let handle: Arc<dyn InstanceHandle> = Arc::from(entry.handle().page(page_id).await?);
        self.navigate_on(&entry, handle, input, navigation).await
    }

    /// Open a new tab in the same context, applying the same URL/file gates as start/navigate.
    pub async fn open_page(
        &self,
        id: &str,
        source: PageSource,
        timeout_ms: u64,
    ) -> Result<PageInfo, EngineError> {
        if timeout_ms == 0 {
            return Err(EngineError::new(format!(
                "browser openPage in {id} timed out after 0 ms."
            )));
        }
        // The public door enforces the 1000 ms schema minimum. Direct engine callers may deliberately
        // supply a shorter budget for deterministic cancellation; the upper schema ceiling remains.
        if timeout_ms >= super::capture::TIMEOUT_MS_MIN {
            timeout_within(timeout_ms).map_err(EngineError::new)?;
        }
        let deadline = OperationDeadline::new(timeout_ms);
        let entry = self.require_entry(id)?;
        // One monotonic budget covers lock acquisition, source gates, target creation, setup,
        // navigation and receipt work. Built-in handles own RAII cleanup for a dropped future.
        let operation = async {
            let _operation_guard = entry.lock_operation().await;
            if deadline.is_expired() {
                return Err(EngineError::new(format!(
                    "browser openPage in {id} timed out after {timeout_ms} ms."
                )));
            }
            let source = match source {
                PageSource::Url(url) => {
                    PageSource::Url(gate_page_url(&url, &self.label, &self.posture).await?)
                }
                PageSource::File(path) => {
                    file_source_within(&path.to_string_lossy()).map_err(EngineError::new)?;
                    assert_file_source_readable(&self.label, &path)?;
                    PageSource::File(path)
                }
                html @ PageSource::Html { .. } => html,
            };
            let remaining = deadline.remaining_ms();
            let mut page = entry.handle().open_page(&source, remaining).await?;
            page.title = truncate_title(&page.title);
            Ok(page)
        };
        let timeout_error = || {
            EngineError::new(format!(
                "browser openPage in {id} timed out after {timeout_ms} ms."
            ))
        };
        match tokio::time::timeout(deadline.remaining(), operation).await {
            Ok(Ok(page)) => {
                if deadline.remaining_ms() == 0 {
                    // A handle may finish just as the registry deadline expires. Do not leak that
                    // successful-but-too-late page behind a timeout receipt.
                    let _ = tokio::time::timeout(
                        std::time::Duration::from_secs(5),
                        entry.handle().close_page(&page.id),
                    )
                    .await;
                    Err(timeout_error())
                } else {
                    Ok(page)
                }
            }
            Ok(Err(error)) if deadline.remaining_ms() > 0 => Err(error),
            Ok(Err(_)) | Err(_) => Err(timeout_error()),
        }
    }

    /// Alias for [`BrowserRegistry::open_page`].
    pub async fn new_page(
        &self,
        id: &str,
        source: PageSource,
        timeout_ms: u64,
    ) -> Result<PageInfo, EngineError> {
        self.open_page(id, source, timeout_ms).await
    }

    /// Select the default page for every omitted-page operation. The engine ledger changes first,
    /// then Entry.handle changes before this method returns; the entry operation guard makes the
    /// pair atomic with respect to `pages` and all primary/selected-page operations.
    pub async fn select_primary_page(
        &self,
        id: &str,
        page_id: &str,
    ) -> Result<PageInfo, EngineError> {
        let entry = self.require_entry(id)?;
        let _operation_guard = entry.lock_operation().await;
        let selected: Arc<dyn InstanceHandle> =
            Arc::from(entry.handle().select_primary_page(page_id).await?);
        entry.set_handle(Arc::clone(&selected));
        // Both sides of the selection are already updated. Read only this page for the receipt;
        // a wedged sibling must not turn a successful primary switch into a partial failure.
        let url = selected.url().await.unwrap_or_default();
        let title = truncate_title(&selected.title().await.unwrap_or_default());
        Ok(PageInfo {
            id: page_id.to_string(),
            url,
            title,
            primary: true,
        })
    }

    /// Caller-bounded primary selection. The same deadline covers the operation lock, engine
    /// primary update, selection adapter and both receipt reads. The legacy unbounded method above
    /// remains available to existing Rust callers.
    pub async fn select_primary_page_with_timeout(
        &self,
        id: &str,
        page_id: &str,
        timeout_ms: u64,
    ) -> Result<PageInfo, EngineError> {
        let deadline = OperationDeadline::new(timeout_ms);
        let timeout_error = || {
            EngineError::new(format!(
                "browser selectPage in {id} timed out after {timeout_ms} ms."
            ))
        };
        if deadline.is_expired() {
            return Err(timeout_error());
        }
        let entry = self.require_entry(id)?;
        let committed = AtomicBool::new(false);
        let operation = async {
            let _operation_guard = entry.lock_operation().await;
            if deadline.is_expired() {
                return Err(timeout_error());
            }
            let root = entry.handle();
            // Prepare the receipt through a non-mutating page adapter. The final selection is the
            // only operation that changes primary state, and it has no receipt await after it.
            let selected: Arc<dyn InstanceHandle> = match root.page(page_id).await {
                Ok(selected) => Arc::from(selected),
                Err(_) => {
                    // Legacy handles may implement selection and page listing without the additive
                    // page adapter. Prepare the receipt from that listing BEFORE selection; if the
                    // handle supports neither seam, refuse before changing primary state rather than
                    // leaving a partial commit.
                    let pages = root.pages().await?;
                    let info = pages
                        .into_iter()
                        .find(|page| page.id == page_id)
                        .ok_or_else(|| {
                            EngineError::new(format!(
                                "browser has no page \"{page_id}\"; action \"pages\" reports the live page ids."
                            ))
                        })?;
                    let selected: Arc<dyn InstanceHandle> =
                        Arc::from(root.select_primary_page(page_id).await?);
                    entry.set_handle(selected);
                    committed.store(true, Ordering::Release);
                    return Ok(PageInfo {
                        id: page_id.to_string(),
                        url: info.url,
                        title: truncate_title(&info.title),
                        primary: true,
                    });
                }
            };
            let url = selected.url().await.unwrap_or_default();
            let title = truncate_title(&selected.title().await.unwrap_or_default());
            let selected = Arc::from(root.select_primary_page(page_id).await?);
            // No await follows the primary/cache commit. A deadline can therefore only win before
            // this point, never extend the operation after the receipt was prepared.
            entry.set_handle(selected);
            committed.store(true, Ordering::Release);
            Ok(PageInfo {
                id: page_id.to_string(),
                url,
                title,
                primary: true,
            })
        };
        await_committed(&deadline, &committed, operation, timeout_error).await
    }

    /// Wait for an attached selector (and the requested settle delay) on the primary or an
    /// explicitly selected page. The caller's timeout wraps the entire handle settle and receipt
    /// read, rather than relying on the instance's separate launch timeout.
    pub async fn wait_action(
        &self,
        id: &str,
        page_id: Option<&str>,
        request: SettleRequest,
        timeout_ms: u64,
    ) -> Result<PageInfo, EngineError> {
        timeout_within(timeout_ms).map_err(EngineError::new)?;
        let selector = request
            .wait_for_selector
            .clone()
            .ok_or_else(|| EngineError::new("browser action \"wait\" needs a CSS selector."))?;
        let entry = self.require_entry(id)?;
        let location = page_id
            .map(|page_id| format!(" / {page_id}"))
            .unwrap_or_default();
        let timeout_error = || {
            EngineError::new(format!(
                "browser wait in {id}{location} timed out after {timeout_ms} ms waiting for {}.",
                serde_json::json!(selector)
            ))
        };
        // Start the monotonic budget before lock acquisition. The browser door has only a
        // cancellation select, so this registry wrapper is what bounds a contended direct call.
        let deadline = OperationDeadline::new(timeout_ms);
        if deadline.is_expired() {
            return Err(timeout_error());
        }
        let operation = async {
            let _operation_guard = entry.lock_operation().await;
            if deadline.is_expired() {
                return Err(timeout_error());
            }
            let root = entry.handle();
            let handle: Arc<dyn InstanceHandle> = match page_id {
                Some(page_id) => Arc::from(root.page(page_id).await?),
                None => Arc::clone(&root),
            };
            handle.settle(&request).await?;
            Self::page_info_on(&handle, page_id).await
        };
        let outcome = tokio::time::timeout(deadline.remaining(), operation).await;
        // A completion polled at the exact deadline is still an expiry, never a late success.
        if deadline.is_expired() {
            return Err(timeout_error());
        }
        match outcome {
            Ok(Ok(page)) => Ok(page),
            Ok(Err(error)) => Err(EngineError::new(format!(
                "browser wait failed in {id}{location}: {error}"
            ))),
            Err(_) => Err(timeout_error()),
        }
    }

    /// `click` (W4; TS `registry.click`, `instances.ts:691-730`): the entry's own
    /// unknown-id sentence under the `userClick` label, the handle's click leg, the
    /// `interactionFailure` reshape, and the post-click report (a click can navigate).
    ///
    /// # Errors
    ///
    /// The unknown-id sentence, or the reshaped strict-mode / timeout / generic
    /// interaction sentence.
    pub async fn click(
        &self,
        id: &str,
        spec: &ClickSpec,
    ) -> Result<InteractionReport, EngineError> {
        self.click_with_dialog(id, spec, DialogPolicy::Dismiss)
            .await
    }

    /// Click with an explicit one-operation dialog policy; `click` remains dismiss-by-default.
    pub async fn click_with_dialog(
        &self,
        id: &str,
        spec: &ClickSpec,
        dialog: DialogPolicy,
    ) -> Result<InteractionReport, EngineError> {
        let entry = self.require_labeled(id, "userClick")?;
        let _operation_guard = entry.lock_operation().await;
        let handle = entry.handle();
        self.click_on(&entry, handle, spec, dialog).await
    }

    async fn click_on(
        &self,
        entry: &Arc<Entry>,
        handle: Arc<dyn InstanceHandle>,
        spec: &ClickSpec,
        dialog: DialogPolicy,
    ) -> Result<InteractionReport, EngineError> {
        // The public door acquired the guard before creating this single time+report deadline;
        // lock waiting therefore cannot consume or duplicate that budget.
        let deadline = OperationDeadline::new(spec.timeout_ms);
        let previous_url = self
            .core_previous_url_on(entry, &handle, &deadline, "userClick", &spec.selector)
            .await?;

        // A double click is ONE call with click count 2 (TS `playwright.ts:2891-2898`).
        let click_count = if spec.double_click { 2 } else { 1 };

        let remaining = deadline.remaining_ms();
        let failure = if remaining == 0 {
            Some(deadline.interaction_timeout())
        } else {
            handle
                .click_modified_with_dialog(
                    &spec.selector,
                    spec.button,
                    click_count,
                    remaining,
                    spec.modifiers,
                    dialog,
                )
                .await
                .err()
        };

        if let Some(failure) = failure {
            return Err(reshape_interaction(
                "userClick",
                &spec.selector,
                &entry.id,
                normalize_operation_timeout(failure, deadline.timeout_ms()),
                format!(
                    "userClick could not click \"{}\" in {}",
                    spec.selector, entry.id
                ),
            ));
        }

        let document = Self::report_after_interaction_deadline_on(&handle, previous_url, &deadline)
            .await
            .map_err(|failure| {
                reshape_interaction(
                    "userClick",
                    &spec.selector,
                    &entry.id,
                    failure,
                    format!(
                        "userClick could not click \"{}\" in {}",
                        spec.selector, entry.id
                    ),
                )
            })?;

        Ok(Self::interaction_on(entry, &handle, document))
    }

    /// Click a selected page without changing the primary page used by legacy calls.
    pub async fn click_page(
        &self,
        id: &str,
        page_id: &str,
        spec: &ClickSpec,
    ) -> Result<InteractionReport, EngineError> {
        let entry = self.require_labeled(id, "userClick")?;
        let _operation_guard = entry.lock_operation().await;
        let handle: Arc<dyn InstanceHandle> = Arc::from(entry.handle().page(page_id).await?);
        self.click_on(&entry, handle, spec, DialogPolicy::Dismiss)
            .await
    }

    /// Click a selected page with an explicit one-operation dialog policy.
    pub async fn click_page_with_dialog(
        &self,
        id: &str,
        page_id: &str,
        spec: &ClickSpec,
        dialog: DialogPolicy,
    ) -> Result<InteractionReport, EngineError> {
        let entry = self.require_labeled(id, "userClick")?;
        let _operation_guard = entry.lock_operation().await;
        let handle: Arc<dyn InstanceHandle> = Arc::from(entry.handle().page(page_id).await?);
        self.click_on(&entry, handle, spec, dialog).await
    }

    /// `type` (W4; TS `registry.type`, `instances.ts:732-767`): both legs share ONE
    /// refusal window and ONE catch — a strict-mode or timeout failure on the Enter leg
    /// is shaped with the same `userType` context as the keystrokes leg.
    ///
    /// # Errors
    ///
    /// The unknown-id sentence, or the reshaped interaction sentence.
    pub async fn type_into(
        &self,
        id: &str,
        spec: &TypeSpec,
    ) -> Result<InteractionReport, EngineError> {
        self.type_into_with_dialog(id, spec, DialogPolicy::Dismiss)
            .await
    }

    /// Type and optionally press Enter with one shared dialog policy for the whole call.
    pub async fn type_into_with_dialog(
        &self,
        id: &str,
        spec: &TypeSpec,
        dialog: DialogPolicy,
    ) -> Result<InteractionReport, EngineError> {
        let entry = self.require_labeled(id, "userType")?;
        let _operation_guard = entry.lock_operation().await;
        let handle = entry.handle();
        self.type_on(&entry, handle, spec, dialog).await
    }

    async fn type_on(
        &self,
        entry: &Arc<Entry>,
        handle: Arc<dyn InstanceHandle>,
        spec: &TypeSpec,
        dialog: DialogPolicy,
    ) -> Result<InteractionReport, EngineError> {
        // The public door holds one guard for typing and optional Enter; press_enter is a stage of
        // this operation, not a nested non-reentrant acquisition.
        let deadline = OperationDeadline::new(spec.timeout_ms);
        let previous_url = self
            .core_previous_url_on(entry, &handle, &deadline, "userType", &spec.selector)
            .await?;

        // Type and optional Enter are stages of ONE monotonic operation. A zero remaining budget
        // skips Enter entirely; a later stage never receives a fresh full timeout.
        let remaining = deadline.remaining_ms();
        let failure = if remaining == 0 {
            Some(deadline.interaction_timeout())
        } else {
            match handle
                .type_into_with_dialog(&spec.selector, &spec.text, remaining, dialog)
                .await
                .err()
            {
                Some(failure) => Some(failure),
                None if spec.press_enter => {
                    let remaining = deadline.remaining_ms();
                    if remaining == 0 {
                        Some(deadline.interaction_timeout())
                    } else {
                        handle.press_enter(&spec.selector, remaining).await.err()
                    }
                }
                None => None,
            }
        };

        if let Some(failure) = failure {
            return Err(reshape_interaction(
                "userType",
                &spec.selector,
                &entry.id,
                normalize_operation_timeout(failure, deadline.timeout_ms()),
                format!(
                    "userType could not type into \"{}\" in {}",
                    spec.selector, entry.id
                ),
            ));
        }

        let document = Self::report_after_interaction_deadline_on(&handle, previous_url, &deadline)
            .await
            .map_err(|failure| {
                reshape_interaction(
                    "userType",
                    &spec.selector,
                    &entry.id,
                    failure,
                    format!(
                        "userType could not type into \"{}\" in {}",
                        spec.selector, entry.id
                    ),
                )
            })?;

        Ok(Self::interaction_on(entry, &handle, document))
    }

    /// Type into a selected page while preserving the primary page for legacy calls.
    pub async fn type_into_page(
        &self,
        id: &str,
        page_id: &str,
        spec: &TypeSpec,
    ) -> Result<InteractionReport, EngineError> {
        let entry = self.require_labeled(id, "userType")?;
        let _operation_guard = entry.lock_operation().await;
        let handle: Arc<dyn InstanceHandle> = Arc::from(entry.handle().page(page_id).await?);
        self.type_on(&entry, handle, spec, DialogPolicy::Dismiss)
            .await
    }

    /// Type into a selected page with an explicit shared dialog policy.
    pub async fn type_into_page_with_dialog(
        &self,
        id: &str,
        page_id: &str,
        spec: &TypeSpec,
        dialog: DialogPolicy,
    ) -> Result<InteractionReport, EngineError> {
        let entry = self.require_labeled(id, "userType")?;
        let _operation_guard = entry.lock_operation().await;
        let handle: Arc<dyn InstanceHandle> = Arc::from(entry.handle().page(page_id).await?);
        self.type_on(&entry, handle, spec, dialog).await
    }

    /// S1 observation through a live handle. This is read-only and deliberately does not open a
    /// new navigation/event window or synthesize a document transition.
    pub async fn snapshot(
        &self,
        id: &str,
        spec: &SnapshotSpec,
    ) -> Result<SnapshotPage, EngineError> {
        let entry = self.require_labeled(id, "browser")?;
        entry.handle().snapshot(spec).await.map_err(|failure| {
            reshape_interaction(
                "browser snapshot",
                spec.selector.as_deref().unwrap_or(""),
                &entry.id,
                failure,
                "browser snapshot failed".to_string(),
            )
        })
    }

    /// Observe a selected page without changing the primary page.
    pub async fn snapshot_page(
        &self,
        id: &str,
        page_id: &str,
        spec: &SnapshotSpec,
    ) -> Result<SnapshotPage, EngineError> {
        let entry = self.require_labeled(id, "browser")?;
        let handle: Arc<dyn InstanceHandle> = Arc::from(entry.handle().page(page_id).await?);
        handle.snapshot(spec).await.map_err(|failure| {
            reshape_interaction(
                "browser snapshot",
                spec.selector.as_deref().unwrap_or(""),
                &entry.id,
                failure,
                "browser snapshot failed".to_string(),
            )
        })
    }

    /// S2 scroll plus the truthful, deadline-aware post-action URL/title/navigation receipt.
    /// Legacy callers retain the entry's launch timeout; the door uses `scroll_with_timeout` so
    /// its explicit timeoutMs remains the effective operation ceiling.
    pub async fn scroll(
        &self,
        id: &str,
        spec: &ScrollSpec,
    ) -> Result<ScrollInteractionReport, EngineError> {
        let entry = self.require_labeled(id, "browser")?;
        let timeout_ms = entry.timeout_ms;
        let _operation_guard = entry.lock_operation().await;
        let handle = entry.handle();
        self.scroll_on(&entry, handle, spec, timeout_ms).await
    }

    /// Scroll with the caller's explicit operation ceiling while retaining the same entry lock,
    /// page routing, post-action receipt, and cancellation behavior as the legacy method.
    pub async fn scroll_with_timeout(
        &self,
        id: &str,
        spec: &ScrollSpec,
        timeout_ms: u64,
    ) -> Result<ScrollInteractionReport, EngineError> {
        let entry = self.require_labeled(id, "browser")?;
        let _operation_guard = entry.lock_operation().await;
        let handle = entry.handle();
        self.scroll_on(&entry, handle, spec, timeout_ms).await
    }

    async fn scroll_on(
        &self,
        entry: &Arc<Entry>,
        handle: Arc<dyn InstanceHandle>,
        spec: &ScrollSpec,
        timeout_ms: u64,
    ) -> Result<ScrollInteractionReport, EngineError> {
        // The public door holds the entry window through interaction_on's final report.
        let deadline = OperationDeadline::new(timeout_ms);
        let selector = spec
            .selector
            .as_deref()
            .or(spec.container.as_deref())
            .unwrap_or("");
        let previous_url = self
            .core_previous_url_on(entry, &handle, &deadline, "browser scroll", selector)
            .await?;

        // Bound the handle future as well as the report: the handle receives only the remaining
        // budget, and zero remaining must not invoke a third-party scroll handle.
        let remaining = deadline.remaining_ms();
        let scroll = if remaining == 0 {
            Err(deadline.interaction_timeout())
        } else {
            within_deadline_lazy(&deadline, || handle.scroll_with_timeout(spec, remaining))
                .await
                .and_then(|result| result)
        }
        .map_err(|failure| {
            reshape_interaction(
                "browser scroll",
                selector,
                &entry.id,
                normalize_operation_timeout(failure, deadline.timeout_ms()),
                "browser scroll failed".to_string(),
            )
        })?;

        let document = Self::report_after_interaction_deadline_on(&handle, previous_url, &deadline)
            .await
            .map_err(|failure| {
                reshape_interaction(
                    "browser scroll",
                    selector,
                    &entry.id,
                    normalize_operation_timeout(failure, deadline.timeout_ms()),
                    "browser scroll failed".to_string(),
                )
            })?;
        Ok(ScrollInteractionReport {
            interaction: Self::interaction_on(entry, &handle, document),
            scroll,
        })
    }

    /// Scroll a selected page with the same truthful post-action receipt as the primary path.
    pub async fn scroll_page(
        &self,
        id: &str,
        page_id: &str,
        spec: &ScrollSpec,
    ) -> Result<ScrollInteractionReport, EngineError> {
        let entry = self.require_labeled(id, "browser")?;
        let timeout_ms = entry.timeout_ms;
        let _operation_guard = entry.lock_operation().await;
        let handle: Arc<dyn InstanceHandle> = Arc::from(entry.handle().page(page_id).await?);
        self.scroll_on(&entry, handle, spec, timeout_ms).await
    }

    /// Explicit-page variant of `scroll_with_timeout`; selecting a page never changes primary.
    pub async fn scroll_page_with_timeout(
        &self,
        id: &str,
        page_id: &str,
        spec: &ScrollSpec,
        timeout_ms: u64,
    ) -> Result<ScrollInteractionReport, EngineError> {
        let entry = self.require_labeled(id, "browser")?;
        let _operation_guard = entry.lock_operation().await;
        let handle: Arc<dyn InstanceHandle> = Arc::from(entry.handle().page(page_id).await?);
        self.scroll_on(&entry, handle, spec, timeout_ms).await
    }

    /// S3 general key press with the standard post-action receipt.
    pub async fn press_key(
        &self,
        id: &str,
        spec: &KeySpec,
        timeout_ms: u64,
    ) -> Result<InteractionReport, EngineError> {
        self.press_key_with_dialog(id, spec, timeout_ms, DialogPolicy::Dismiss)
            .await
    }

    /// Press one key with an explicit one-operation dialog policy.
    pub async fn press_key_with_dialog(
        &self,
        id: &str,
        spec: &KeySpec,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> Result<InteractionReport, EngineError> {
        let entry = self.require_labeled(id, "browser")?;
        let _operation_guard = entry.lock_operation().await;
        let handle = entry.handle();
        self.press_key_on(&entry, &handle, spec, timeout_ms, dialog)
            .await
    }

    async fn press_key_on(
        &self,
        entry: &Arc<Entry>,
        handle: &Arc<dyn InstanceHandle>,
        spec: &KeySpec,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> Result<InteractionReport, EngineError> {
        let deadline = OperationDeadline::new(timeout_ms);
        let previous_url = self
            .core_previous_url_on(entry, handle, &deadline, "browser key", "")
            .await?;
        let remaining = deadline.remaining_ms();
        let result = if remaining == 0 {
            Err(deadline.interaction_timeout())
        } else {
            within_deadline_lazy(&deadline, || {
                handle.press_key_with_dialog(spec, remaining, dialog)
            })
            .await
            .and_then(|result| result)
        };
        self.complete_core_interaction_on(
            entry,
            handle,
            previous_url,
            result,
            "browser key",
            "",
            &deadline,
        )
        .await
    }

    /// Press a key on an explicitly selected page under the same entry operation guard.
    pub async fn press_key_page(
        &self,
        id: &str,
        page_id: &str,
        spec: &KeySpec,
        timeout_ms: u64,
    ) -> Result<InteractionReport, EngineError> {
        self.press_key_page_with_dialog(id, page_id, spec, timeout_ms, DialogPolicy::Dismiss)
            .await
    }

    /// Press on an explicitly selected page with an explicit dialog policy.
    pub async fn press_key_page_with_dialog(
        &self,
        id: &str,
        page_id: &str,
        spec: &KeySpec,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> Result<InteractionReport, EngineError> {
        let entry = self.require_labeled(id, "browser")?;
        let _operation_guard = entry.lock_operation().await;
        let handle: Arc<dyn InstanceHandle> = Arc::from(entry.handle().page(page_id).await?);
        self.press_key_on(&entry, &handle, spec, timeout_ms, dialog)
            .await
    }

    /// S3 explicit or currently focused sequential typing.
    pub async fn type_text(
        &self,
        id: &str,
        spec: &TypeTextSpec,
        timeout_ms: u64,
    ) -> Result<InteractionReport, EngineError> {
        self.type_text_operation(
            id,
            "browser",
            spec,
            false,
            timeout_ms,
            DialogPolicy::Dismiss,
        )
        .await
    }

    /// S3 focused/selected typing followed by optional Enter in ONE per-op window and ONE
    /// monotonic deadline. The optional Enter leg reuses the same dialog policy slot.
    pub async fn type_text_with_enter(
        &self,
        id: &str,
        spec: &TypeTextSpec,
        press_enter: bool,
        timeout_ms: u64,
    ) -> Result<InteractionReport, EngineError> {
        self.type_text_with_enter_dialog(id, spec, press_enter, timeout_ms, DialogPolicy::Dismiss)
            .await
    }

    /// Focused/optional-selector typing with an explicit one-operation dialog policy.
    pub async fn type_text_with_enter_dialog(
        &self,
        id: &str,
        spec: &TypeTextSpec,
        press_enter: bool,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> Result<InteractionReport, EngineError> {
        self.type_text_operation(id, "userType", spec, press_enter, timeout_ms, dialog)
            .await
    }

    /// Type into an explicitly selected page without changing the entry's primary handle.
    pub async fn type_text_page(
        &self,
        id: &str,
        page_id: &str,
        spec: &TypeTextSpec,
        timeout_ms: u64,
    ) -> Result<InteractionReport, EngineError> {
        let entry = self.require_labeled(id, "browser")?;
        let _operation_guard = entry.lock_operation().await;
        let handle: Arc<dyn InstanceHandle> = Arc::from(entry.handle().page(page_id).await?);
        self.type_text_operation_on(
            &entry,
            &handle,
            spec,
            false,
            timeout_ms,
            DialogPolicy::Dismiss,
        )
        .await
    }

    /// Selected-page focused/selected typing and optional Enter in one locked operation window.
    pub async fn type_text_with_enter_page(
        &self,
        id: &str,
        page_id: &str,
        spec: &TypeTextSpec,
        press_enter: bool,
        timeout_ms: u64,
    ) -> Result<InteractionReport, EngineError> {
        self.type_text_with_enter_dialog_page(
            id,
            page_id,
            spec,
            press_enter,
            timeout_ms,
            DialogPolicy::Dismiss,
        )
        .await
    }

    /// Selected-page typing with an explicit shared dialog policy and one monotonic deadline.
    pub async fn type_text_with_enter_dialog_page(
        &self,
        id: &str,
        page_id: &str,
        spec: &TypeTextSpec,
        press_enter: bool,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> Result<InteractionReport, EngineError> {
        let entry = self.require_labeled(id, "userType")?;
        let _operation_guard = entry.lock_operation().await;
        let handle: Arc<dyn InstanceHandle> = Arc::from(entry.handle().page(page_id).await?);
        self.type_text_operation_on(&entry, &handle, spec, press_enter, timeout_ms, dialog)
            .await
    }

    /// S9 centre hover with the standard post-action receipt.
    pub async fn hover(
        &self,
        id: &str,
        spec: &HoverSpec,
        timeout_ms: u64,
    ) -> Result<InteractionReport, EngineError> {
        let entry = self.require_labeled(id, "browser")?;
        let _operation_guard = entry.lock_operation().await;
        let handle = entry.handle();
        self.hover_on(&entry, &handle, spec, timeout_ms).await
    }

    async fn hover_on(
        &self,
        entry: &Arc<Entry>,
        handle: &Arc<dyn InstanceHandle>,
        spec: &HoverSpec,
        timeout_ms: u64,
    ) -> Result<InteractionReport, EngineError> {
        let deadline = OperationDeadline::new(timeout_ms);
        let previous_url = self
            .core_previous_url_on(entry, handle, &deadline, "browser hover", &spec.selector)
            .await?;
        let remaining = deadline.remaining_ms();
        let result = if remaining == 0 {
            Err(deadline.interaction_timeout())
        } else {
            within_deadline_lazy(&deadline, || handle.hover(spec, remaining))
                .await
                .and_then(|result| result)
        };
        self.complete_core_interaction_on(
            entry,
            handle,
            previous_url,
            result,
            "browser hover",
            &spec.selector,
            &deadline,
        )
        .await
    }

    /// Hover on an explicitly selected page under the entry operation guard.
    pub async fn hover_page(
        &self,
        id: &str,
        page_id: &str,
        spec: &HoverSpec,
        timeout_ms: u64,
    ) -> Result<InteractionReport, EngineError> {
        let entry = self.require_labeled(id, "browser")?;
        let _operation_guard = entry.lock_operation().await;
        let handle: Arc<dyn InstanceHandle> = Arc::from(entry.handle().page(page_id).await?);
        self.hover_on(&entry, &handle, spec, timeout_ms).await
    }

    /// S9 bounded source→target drag with the standard post-action receipt.
    pub async fn drag(
        &self,
        id: &str,
        spec: &DragSpec,
        timeout_ms: u64,
    ) -> Result<InteractionReport, EngineError> {
        let entry = self.require_labeled(id, "browser")?;
        let _operation_guard = entry.lock_operation().await;
        let handle = entry.handle();
        self.drag_on(&entry, &handle, spec, timeout_ms).await
    }

    async fn drag_on(
        &self,
        entry: &Arc<Entry>,
        handle: &Arc<dyn InstanceHandle>,
        spec: &DragSpec,
        timeout_ms: u64,
    ) -> Result<InteractionReport, EngineError> {
        let deadline = OperationDeadline::new(timeout_ms);
        let previous_url = self
            .core_previous_url_on(entry, handle, &deadline, "browser drag", &spec.source)
            .await?;
        let remaining = deadline.remaining_ms();
        let result = if remaining == 0 {
            Err(deadline.interaction_timeout())
        } else {
            within_deadline_lazy(&deadline, || handle.drag(spec, remaining))
                .await
                .and_then(|result| result)
        };
        self.complete_core_interaction_on(
            entry,
            handle,
            previous_url,
            result,
            "browser drag",
            &spec.source,
            &deadline,
        )
        .await
    }

    /// Drag on an explicitly selected page under the entry operation guard.
    pub async fn drag_page(
        &self,
        id: &str,
        page_id: &str,
        spec: &DragSpec,
        timeout_ms: u64,
    ) -> Result<InteractionReport, EngineError> {
        let entry = self.require_labeled(id, "browser")?;
        let _operation_guard = entry.lock_operation().await;
        let handle: Arc<dyn InstanceHandle> = Arc::from(entry.handle().page(page_id).await?);
        self.drag_on(&entry, &handle, spec, timeout_ms).await
    }

    async fn select_option_locked(
        &self,
        entry: Arc<Entry>,
        page_id: Option<&str>,
        spec: &SelectOptionSpec,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> Result<InteractionReport, EngineError> {
        let deadline = OperationDeadline::new(timeout_ms);
        let timeout_error = || {
            reshape_interaction(
                "browser selectOption",
                &spec.selector,
                &entry.id,
                deadline.interaction_timeout(),
                "browser selectOption failed".to_string(),
            )
        };
        run_locked_with_deadline(
            &entry,
            &deadline,
            || async {
                let root = entry.handle();
                let handle: Arc<dyn InstanceHandle> = match page_id {
                    Some(page_id) => Arc::from(root.page(page_id).await?),
                    None => root,
                };
                self.select_option_on(&entry, &handle, spec, &deadline, dialog)
                    .await
            },
            timeout_error,
        )
        .await
    }

    /// Native-select interaction with the standard locked operation window and post-action receipt.
    pub async fn select_option(
        &self,
        id: &str,
        spec: &SelectOptionSpec,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> Result<InteractionReport, EngineError> {
        let entry = self.require_labeled(id, "browser")?;
        self.select_option_locked(entry, None, spec, timeout_ms, dialog)
            .await
    }

    async fn select_option_on(
        &self,
        entry: &Arc<Entry>,
        handle: &Arc<dyn InstanceHandle>,
        spec: &SelectOptionSpec,
        deadline: &OperationDeadline,
        dialog: DialogPolicy,
    ) -> Result<InteractionReport, EngineError> {
        let previous_url = self
            .core_previous_url_on(
                entry,
                handle,
                deadline,
                "browser selectOption",
                &spec.selector,
            )
            .await?;
        let remaining = deadline.remaining_ms();
        let result = if remaining == 0 {
            Err(deadline.interaction_timeout())
        } else {
            within_deadline_lazy(deadline, || handle.select_option(spec, remaining, dialog))
                .await
                .and_then(|result| result)
        };
        self.complete_core_interaction_on(
            entry,
            handle,
            previous_url,
            result,
            "browser selectOption",
            &spec.selector,
            deadline,
        )
        .await
    }

    /// Native-select interaction on an explicitly selected page under the same entry guard.
    pub async fn select_option_page(
        &self,
        id: &str,
        page_id: &str,
        spec: &SelectOptionSpec,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> Result<InteractionReport, EngineError> {
        let entry = self.require_labeled(id, "browser")?;
        self.select_option_locked(entry, Some(page_id), spec, timeout_ms, dialog)
            .await
    }

    async fn click_at_locked(
        &self,
        entry: Arc<Entry>,
        page_id: Option<&str>,
        spec: &ClickAtSpec,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> Result<InteractionReport, EngineError> {
        let deadline = OperationDeadline::new(timeout_ms);
        let target = format!("viewport ({}, {})", spec.x, spec.y);
        let timeout_error = || {
            reshape_interaction(
                "browser clickAt",
                &target,
                &entry.id,
                deadline.interaction_timeout(),
                "browser clickAt failed".to_string(),
            )
        };
        run_locked_with_deadline(
            &entry,
            &deadline,
            || async {
                let root = entry.handle();
                let handle: Arc<dyn InstanceHandle> = match page_id {
                    Some(page_id) => Arc::from(root.page(page_id).await?),
                    None => root,
                };
                self.click_at_on(&entry, &handle, spec, &deadline, dialog)
                    .await
            },
            timeout_error,
        )
        .await
    }

    /// Viewport-coordinate click with the standard locked operation window and receipt.
    pub async fn click_at(
        &self,
        id: &str,
        spec: &ClickAtSpec,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> Result<InteractionReport, EngineError> {
        let entry = self.require_labeled(id, "browser")?;
        self.click_at_locked(entry, None, spec, timeout_ms, dialog)
            .await
    }

    async fn click_at_on(
        &self,
        entry: &Arc<Entry>,
        handle: &Arc<dyn InstanceHandle>,
        spec: &ClickAtSpec,
        deadline: &OperationDeadline,
        dialog: DialogPolicy,
    ) -> Result<InteractionReport, EngineError> {
        let target = format!("viewport ({}, {})", spec.x, spec.y);
        let previous_url = self
            .core_previous_url_on(entry, handle, deadline, "browser clickAt", &target)
            .await?;
        spec.validate().map_err(|error| {
            reshape_interaction(
                "browser clickAt",
                &target,
                &entry.id,
                InteractionFailure::Other(error),
                "browser clickAt failed".to_string(),
            )
        })?;
        let remaining = deadline.remaining_ms();
        let result = if remaining == 0 {
            Err(deadline.interaction_timeout())
        } else {
            within_deadline_lazy(deadline, || handle.click_at(spec, remaining, dialog))
                .await
                .and_then(|result| result)
        };
        self.complete_core_interaction_on(
            entry,
            handle,
            previous_url,
            result,
            "browser clickAt",
            &target,
            deadline,
        )
        .await
    }

    /// Coordinate click on an explicitly selected page under the entry operation guard.
    pub async fn click_at_page(
        &self,
        id: &str,
        page_id: &str,
        spec: &ClickAtSpec,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> Result<InteractionReport, EngineError> {
        let entry = self.require_labeled(id, "browser")?;
        self.click_at_locked(entry, Some(page_id), spec, timeout_ms, dialog)
            .await
    }

    /// S9 bounded file-vector attachment with the standard post-action receipt.
    pub async fn attach_file(
        &self,
        id: &str,
        spec: &FileInputSpec,
        timeout_ms: u64,
    ) -> Result<InteractionReport, EngineError> {
        self.attach_file_with_dialog(id, spec, timeout_ms, DialogPolicy::Dismiss)
            .await
    }

    async fn attach_files_locked(
        &self,
        entry: Arc<Entry>,
        page_id: Option<&str>,
        spec: FileInputBatchSpec,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> Result<InteractionReport, EngineError> {
        let deadline = OperationDeadline::new(timeout_ms);
        let timeout_error = || {
            reshape_interaction(
                "browser attachFile",
                &spec.selector,
                &entry.id,
                deadline.interaction_timeout(),
                "browser attachFile failed".to_string(),
            )
        };
        run_locked_with_deadline(
            &entry,
            &deadline,
            || async {
                let root = entry.handle();
                let handle: Arc<dyn InstanceHandle> = match page_id {
                    Some(page_id) => Arc::from(root.page(page_id).await?),
                    None => root,
                };
                self.attach_files_on(&entry, &handle, &spec, &deadline, dialog)
                    .await
            },
            timeout_error,
        )
        .await
    }

    /// Attach with an explicit one-operation dialog policy for change handlers.
    pub async fn attach_file_with_dialog(
        &self,
        id: &str,
        spec: &FileInputSpec,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> Result<InteractionReport, EngineError> {
        let entry = self.require_labeled(id, "browser")?;
        let batch = FileInputBatchSpec {
            selector: spec.selector.clone(),
            paths: vec![spec.path.clone()],
        };
        self.attach_files_locked(entry, None, batch, timeout_ms, dialog)
            .await
    }

    /// Attach a bounded file vector on the primary page without changing the singular legacy API.
    pub async fn attach_files(
        &self,
        id: &str,
        spec: &FileInputBatchSpec,
        timeout_ms: u64,
    ) -> Result<InteractionReport, EngineError> {
        self.attach_files_with_dialog(id, spec, timeout_ms, DialogPolicy::Dismiss)
            .await
    }

    /// Attach a bounded file vector with one operation's dialog policy.
    pub async fn attach_files_with_dialog(
        &self,
        id: &str,
        spec: &FileInputBatchSpec,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> Result<InteractionReport, EngineError> {
        let entry = self.require_labeled(id, "browser")?;
        self.attach_files_locked(entry, None, spec.clone(), timeout_ms, dialog)
            .await
    }

    async fn attach_files_on(
        &self,
        entry: &Arc<Entry>,
        handle: &Arc<dyn InstanceHandle>,
        spec: &FileInputBatchSpec,
        deadline: &OperationDeadline,
        dialog: DialogPolicy,
    ) -> Result<InteractionReport, EngineError> {
        let previous_url = self
            .core_previous_url_on(
                entry,
                handle,
                deadline,
                "browser attachFile",
                &spec.selector,
            )
            .await?;
        let remaining = deadline.remaining_ms();
        let result = if remaining == 0 {
            Err(deadline.interaction_timeout())
        } else {
            if dialog == DialogPolicy::Dismiss {
                // Default-dialog calls use the additive batch seam first. A custom handle that
                // overrides only `attach_files` therefore receives one-file and multi-file batches;
                // the trait's default `attach_files` still falls back to legacy singular handles.
                within_deadline_lazy(deadline, || handle.attach_files(spec, remaining))
                    .await
                    .and_then(|result| result)
            } else {
                // Accept/prompt must reach a real dialog-capable override; never discard the policy
                // by routing it through the default-dismiss batch convenience method.
                within_deadline_lazy(deadline, || {
                    handle.attach_files_with_dialog(spec, remaining, dialog)
                })
                .await
                .and_then(|result| result)
            }
        };
        self.complete_core_interaction_on(
            entry,
            handle,
            previous_url,
            result,
            "browser attachFile",
            &spec.selector,
            deadline,
        )
        .await
    }

    /// Attach a file on an explicitly selected page under the entry operation guard.
    pub async fn attach_file_page(
        &self,
        id: &str,
        page_id: &str,
        spec: &FileInputSpec,
        timeout_ms: u64,
    ) -> Result<InteractionReport, EngineError> {
        self.attach_file_page_with_dialog(id, page_id, spec, timeout_ms, DialogPolicy::Dismiss)
            .await
    }

    /// Attach on an explicitly selected page with an explicit dialog policy.
    pub async fn attach_file_page_with_dialog(
        &self,
        id: &str,
        page_id: &str,
        spec: &FileInputSpec,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> Result<InteractionReport, EngineError> {
        let entry = self.require_labeled(id, "browser")?;
        let batch = FileInputBatchSpec {
            selector: spec.selector.clone(),
            paths: vec![spec.path.clone()],
        };
        self.attach_files_locked(entry, Some(page_id), batch, timeout_ms, dialog)
            .await
    }

    /// Attach a file vector on an explicitly selected page with the legacy singular methods kept
    /// intact for direct Rust callers.
    pub async fn attach_files_page(
        &self,
        id: &str,
        page_id: &str,
        spec: &FileInputBatchSpec,
        timeout_ms: u64,
    ) -> Result<InteractionReport, EngineError> {
        self.attach_files_page_with_dialog(id, page_id, spec, timeout_ms, DialogPolicy::Dismiss)
            .await
    }

    /// Selected-page vector attachment with one operation's dialog policy.
    pub async fn attach_files_page_with_dialog(
        &self,
        id: &str,
        page_id: &str,
        spec: &FileInputBatchSpec,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> Result<InteractionReport, EngineError> {
        let entry = self.require_labeled(id, "browser")?;
        self.attach_files_locked(entry, Some(page_id), spec.clone(), timeout_ms, dialog)
            .await
    }

    /// Read one live page's identity from the engine ledger. The operation guard keeps the
    /// primary flag stable for the whole read, and titles use the public 200-character cap.
    async fn page_info_on(
        handle: &Arc<dyn InstanceHandle>,
        page_id: Option<&str>,
    ) -> Result<PageInfo, EngineError> {
        let mut page = handle
            .pages()
            .await?
            .into_iter()
            .find(|page| match page_id {
                Some(page_id) => page.id == page_id,
                None => page.primary,
            })
            .ok_or_else(|| match page_id {
                Some(page_id) => EngineError::new(format!(
                    "browser has no page \"{page_id}\"; action \"pages\" reports the live page ids."
                )),
                None => EngineError::new("browser instance has no live primary page."),
            })?;
        page.title = truncate_title(&page.title);
        Ok(page)
    }

    async fn primary_page_id(handle: &Arc<dyn InstanceHandle>) -> Result<String, EngineError> {
        Self::page_info_on(handle, None).await.map(|page| page.id)
    }

    async fn page_receipt_on(
        &self,
        entry: &Arc<Entry>,
        handle: &Arc<dyn InstanceHandle>,
        page_id: &str,
        previous_url: String,
    ) -> Result<PageReceipt, EngineError> {
        let document = Self::report_after_interaction_on(handle, previous_url).await;
        let events = handle.operation_events();
        let primary = handle
            .pages()
            .await?
            .into_iter()
            .any(|page| page.id == page_id && page.primary);

        Ok(PageReceipt {
            browser_id: entry.id.clone(),
            page_id: page_id.to_string(),
            url: document.url,
            title: document.title,
            primary,
            blocked_navigation: handle.blocked_navigation(),
            dialog_dismissed: events.dialog_dismissed,
            dialog_accepted: events.dialog_accepted,
            popup_closed: events.popup_closed,
            download_attempts: events.download_attempts,
            popup_opened: handle.popup_opened(),
            navigating: document.navigating,
            previous_url: document.previous_url,
            url_changed: document.url_changed,
        })
    }

    /// Synchronous receipt fallback used only after a resize has committed. The previous URL is
    /// the honest no-navigation fallback; an unreadable post-commit document is never turned into
    /// a second timeout or a failed resize receipt.
    fn fallback_page_receipt_on(
        entry: &Arc<Entry>,
        handle: &Arc<dyn InstanceHandle>,
        page_id: &str,
        previous_url: String,
        primary: bool,
    ) -> PageReceipt {
        let events = handle.operation_events();
        PageReceipt {
            browser_id: entry.id.clone(),
            page_id: page_id.to_string(),
            url: previous_url.clone(),
            title: String::new(),
            primary,
            blocked_navigation: handle.blocked_navigation(),
            dialog_dismissed: events.dialog_dismissed,
            dialog_accepted: events.dialog_accepted,
            popup_closed: events.popup_closed,
            download_attempts: events.download_attempts,
            popup_opened: handle.popup_opened(),
            navigating: handle.navigation_state().pending,
            previous_url,
            url_changed: None,
        }
    }

    async fn history_on(
        &self,
        id: &str,
        page_id: Option<&str>,
        action: HistoryAction,
    ) -> Result<HistoryReport, EngineError> {
        let entry = self.require_entry(id)?;
        // Every history alias converges here; page_receipt_on reads the same window before the
        // guard drops, so no other entry operation can clear or replace it in between.
        let _operation_guard = entry.lock_operation().await;
        let handle = match page_id {
            Some(page_id) => {
                Arc::from(entry.handle().page(page_id).await?) as Arc<dyn InstanceHandle>
            }
            None => entry.handle(),
        };
        let page_id = match page_id {
            Some(page_id) => page_id.to_string(),
            None => Self::primary_page_id(&handle).await?,
        };
        let previous_url = handle.url().await.unwrap_or_default();
        let result = match action {
            HistoryAction::Back => handle.back(entry.timeout_ms).await,
            HistoryAction::Forward => handle.forward(entry.timeout_ms).await,
            HistoryAction::Reload => handle.reload(entry.timeout_ms).await,
        };
        result.map_err(|error| {
            EngineError::new(format!(
                "browser {} failed in {} / {}: {error}",
                action.as_str(),
                entry.id,
                page_id
            ))
        })?;
        let receipt = self
            .page_receipt_on(&entry, &handle, &page_id, previous_url)
            .await?;
        Ok(HistoryReport {
            action,
            page: receipt,
        })
    }

    /// Generic history entry point for the later public `page` argument. `None` selects the
    /// primary page; `Some` selects a stable page id without changing that primary.
    pub async fn history(
        &self,
        id: &str,
        page_id: Option<&str>,
        action: HistoryAction,
    ) -> Result<HistoryReport, EngineError> {
        self.history_on(id, page_id, action).await
    }

    /// Back on the primary page (the default for all legacy callers).
    pub async fn back(&self, id: &str) -> Result<HistoryReport, EngineError> {
        self.history_on(id, None, HistoryAction::Back).await
    }

    /// Forward on the primary page.
    pub async fn forward(&self, id: &str) -> Result<HistoryReport, EngineError> {
        self.history_on(id, None, HistoryAction::Forward).await
    }

    /// Reload the primary page without recreating its context.
    pub async fn reload(&self, id: &str) -> Result<HistoryReport, EngineError> {
        self.history_on(id, None, HistoryAction::Reload).await
    }

    /// Back on an explicitly selected page.
    pub async fn back_page(&self, id: &str, page_id: &str) -> Result<HistoryReport, EngineError> {
        self.history_on(id, Some(page_id), HistoryAction::Back)
            .await
    }

    /// Forward on an explicitly selected page.
    pub async fn forward_page(
        &self,
        id: &str,
        page_id: &str,
    ) -> Result<HistoryReport, EngineError> {
        self.history_on(id, Some(page_id), HistoryAction::Forward)
            .await
    }

    /// Reload an explicitly selected page.
    pub async fn reload_page(&self, id: &str, page_id: &str) -> Result<HistoryReport, EngineError> {
        self.history_on(id, Some(page_id), HistoryAction::Reload)
            .await
    }

    async fn resize_on(
        &self,
        id: &str,
        page_id: Option<&str>,
        viewport: ViewportSpec,
    ) -> Result<ResizeReport, EngineError> {
        viewport_within(&viewport).map_err(EngineError::new)?;
        let entry = self.require_entry(id)?;
        // Resize receipts include the current operation window through page_receipt_on.
        let _operation_guard = entry.lock_operation().await;
        let root = entry.handle();
        let handle = match page_id {
            Some(page_id) => Arc::from(root.page(page_id).await?),
            None => root,
        };
        self.resize_locked(&entry, handle, page_id, viewport).await
    }

    /// The validated full resize shared by complete requests and partial patches. The caller
    /// holds the entry operation guard across selection, geometry merge, resize and receipt.
    async fn resize_locked(
        &self,
        entry: &Arc<Entry>,
        handle: Arc<dyn InstanceHandle>,
        page_id: Option<&str>,
        viewport: ViewportSpec,
    ) -> Result<ResizeReport, EngineError> {
        viewport_within(&viewport).map_err(EngineError::new)?;
        let page_id = match page_id {
            Some(page_id) => page_id.to_string(),
            None => Self::primary_page_id(&handle).await?,
        };
        // Prepare every awaitable receipt value before the mutation. A successful CDP resize
        // emulates the requested geometry, so the prepared report needs no post-commit read.
        let _current_geometry = handle.current_viewport().await.unwrap_or(viewport);
        let previous_url = handle.url().await.unwrap_or_default();
        let receipt = self
            .page_receipt_on(entry, &handle, &page_id, previous_url)
            .await?;
        handle.resize(viewport).await?;
        // The generation is page-local and advances only after the fallible resize has committed.
        entry.capture_operation(Some(page_id)).advance_generation();
        Ok(ResizeReport {
            viewport,
            page: receipt,
        })
    }

    /// Deadline-aware resize shared by the public door. The outer registry timeout also covers
    /// lock/selection/receipt work; the handle deadline prevents a legacy resize future from being
    /// silently left unbounded. Cache publication remains after a successful CDP/stub resize only.
    async fn resize_locked_bounded(
        &self,
        entry: &Arc<Entry>,
        handle: Arc<dyn InstanceHandle>,
        page_id: Option<&str>,
        viewport: ViewportSpec,
        deadline: &OperationDeadline,
        committed: &AtomicBool,
    ) -> Result<ResizeReport, EngineError> {
        viewport_within(&viewport).map_err(EngineError::new)?;
        if deadline.is_expired() {
            return Err(EngineError::new(format!(
                "browser resize in {} timed out after {} ms.",
                entry.id,
                deadline.timeout_ms()
            )));
        }
        let primary_hint = page_id.is_none();
        let page_id = match page_id {
            Some(page_id) => page_id.to_string(),
            None => Self::primary_page_id(&handle).await?,
        };
        // Prepare URL/title/geometry and the complete page receipt before the mutation. If any of
        // these reads outlives the caller deadline, no resize or generation commit has occurred.
        let _current_geometry = handle.current_viewport().await.unwrap_or(viewport);
        let previous_url = handle.url().await.unwrap_or_default();
        let receipt = self
            .page_receipt_on(entry, &handle, &page_id, previous_url.clone())
            .await
            .unwrap_or_else(|_| {
                Self::fallback_page_receipt_on(entry, &handle, &page_id, previous_url, primary_hint)
            });
        handle
            .resize_with_timeout(viewport, deadline.remaining_ms())
            .await?;
        // The resize and all receipt preparation are complete. Publish the page-local generation
        // synchronously, acknowledge the commit, and return without another await or grace period.
        entry.capture_operation(Some(page_id)).advance_generation();
        committed.store(true, Ordering::Release);
        Ok(ResizeReport {
            viewport,
            page: receipt,
        })
    }

    /// Live resize on the primary page. This is distinct from the start-only `viewport` field.
    pub async fn resize(
        &self,
        id: &str,
        viewport: ViewportSpec,
    ) -> Result<ResizeReport, EngineError> {
        self.resize_on(id, None, viewport).await
    }

    /// Live resize on an explicitly selected page, preserving all other pages and context state.
    pub async fn resize_page(
        &self,
        id: &str,
        page_id: &str,
        viewport: ViewportSpec,
    ) -> Result<ResizeReport, EngineError> {
        self.resize_on(id, Some(page_id), viewport).await
    }

    /// Optional-page resize entry point for the later public action adapter.
    pub async fn resize_action(
        &self,
        id: &str,
        page_id: Option<&str>,
        viewport: ViewportSpec,
    ) -> Result<ResizeReport, EngineError> {
        self.resize_on(id, page_id, viewport).await
    }

    /// Live `browser resize` patch. Omitted width/height/DPR are read from the selected page
    /// while its entry operation guard is held, then the existing validated full resize runs.
    pub async fn resize_patch_action(
        &self,
        id: &str,
        page_id: Option<&str>,
        patch: ViewportPatch,
    ) -> Result<ResizeReport, EngineError> {
        let entry = self.require_entry(id)?;
        let _operation_guard = entry.lock_operation().await;
        let root = entry.handle();
        let handle = match page_id {
            Some(page_id) => Arc::from(root.page(page_id).await?),
            None => root,
        };
        let current = handle.current_viewport().await?;
        let viewport = patch.merged_with(current);
        self.resize_locked(&entry, handle, page_id, viewport).await
    }

    /// Door resize with one monotonic budget across lock acquisition, selected-page adaptation,
    /// current-geometry merge/read, CDP resize and final receipt. Full requests are converted to an
    /// all-present patch so both forms share exactly the same bounded path.
    async fn resize_door_with_timeout(
        &self,
        id: &str,
        page_id: Option<&str>,
        patch: ViewportPatch,
        timeout_ms: u64,
    ) -> Result<ResizeReport, EngineError> {
        let deadline = OperationDeadline::new(timeout_ms);
        let timeout_error = || {
            EngineError::new(format!(
                "browser resize in {id} timed out after {timeout_ms} ms."
            ))
        };
        if deadline.is_expired() {
            return Err(timeout_error());
        }
        let entry = self.require_entry(id)?;
        let committed = AtomicBool::new(false);
        let operation = async {
            let _operation_guard = entry.lock_operation().await;
            if deadline.is_expired() {
                return Err(timeout_error());
            }
            let root = entry.handle();
            let handle = match page_id {
                Some(page_id) => Arc::from(root.page(page_id).await?),
                None => root,
            };
            // A complete request already contains every geometry component. Avoid an unnecessary
            // receipt-stage read before the CDP mutation; patches still merge under the same guard.
            let viewport = if patch.width.is_some()
                && patch.height.is_some()
                && patch.device_scale_factor.is_some()
            {
                ViewportSpec {
                    width: patch.width.expect("complete resize width"),
                    height: patch.height.expect("complete resize height"),
                    device_scale_factor: patch
                        .device_scale_factor
                        .expect("complete resize device scale factor"),
                }
            } else {
                let current = handle.current_viewport().await?;
                patch.merged_with(current)
            };
            self.resize_locked_bounded(&entry, handle, page_id, viewport, &deadline, &committed)
                .await
        };
        await_committed(&deadline, &committed, operation, timeout_error).await
    }

    /// Caller-bounded full resize for the public action adapter.
    pub async fn resize_action_with_timeout(
        &self,
        id: &str,
        page_id: Option<&str>,
        viewport: ViewportSpec,
        timeout_ms: u64,
    ) -> Result<ResizeReport, EngineError> {
        self.resize_door_with_timeout(
            id,
            page_id,
            ViewportPatch {
                width: Some(viewport.width),
                height: Some(viewport.height),
                device_scale_factor: Some(viewport.device_scale_factor),
            },
            timeout_ms,
        )
        .await
    }

    /// Caller-bounded patch resize. Omitted components still come from the selected page while the
    /// entry operation guard is held; old unbounded registry methods and start defaults are intact.
    pub async fn resize_patch_action_with_timeout(
        &self,
        id: &str,
        page_id: Option<&str>,
        patch: ViewportPatch,
        timeout_ms: u64,
    ) -> Result<ResizeReport, EngineError> {
        self.resize_door_with_timeout(id, page_id, patch, timeout_ms)
            .await
    }

    /// Actual current primary-page geometry for later screenshot planning.
    pub async fn current_viewport(&self, id: &str) -> Result<ViewportSpec, EngineError> {
        let entry = self.require_entry(id)?;
        entry.handle().current_viewport().await
    }

    /// Actual current geometry of an explicitly selected page.
    pub async fn current_viewport_page(
        &self,
        id: &str,
        page_id: &str,
    ) -> Result<ViewportSpec, EngineError> {
        let entry = self.require_entry(id)?;
        let handle: Arc<dyn InstanceHandle> = Arc::from(entry.handle().page(page_id).await?);
        handle.current_viewport().await
    }

    /// `list`: insertion order, bounded by the cap (TS `:654-670`).
    pub async fn list(&self) -> Vec<InstanceSummary> {
        let entries: Vec<Arc<Entry>> = self.state.lock().expect("registry state").entries.to_vec();

        let mut summaries = Vec::with_capacity(entries.len());

        for entry in &entries {
            let document = Self::report_immediate(entry).await;
            let mut summary = Self::summary(entry, document);
            // `list` has never exposed the current operation's refusal window.
            summary.blocked_navigation = None;
            summaries.push(summary);
        }

        summaries
    }

    /// Kill one stable page. Nonprimary kills leave the primary alone; killing the primary
    /// promotes the oldest remaining page; killing the last page evicts and closes the instance.
    pub async fn kill_page(&self, id: &str, page_id: &str) -> Result<PageKillReport, EngineError> {
        let entry = self.require_entry(id)?;
        // Primary-page promotion must wait for operations that cloned the old primary handle.
        let _operation_guard = entry.lock_operation().await;
        let outcome: PageCloseOutcome = entry.handle().close_page(page_id).await?;

        if outcome.instance_closed {
            self.evict(&entry);
        } else if let Some(primary_id) = outcome.primary_page_id.as_deref() {
            // Replace only the registry's primary adapter. Existing method signatures and their
            // primary-default meaning stay intact, while subsequent old calls use the promotion.
            let primary: Arc<dyn InstanceHandle> =
                Arc::from(entry.handle().page(primary_id).await?);
            entry.set_handle(primary);
        }

        Ok(PageKillReport {
            browser_id: entry.id.clone(),
            page_id: outcome.page_id,
            primary_page_id: outcome.primary_page_id,
            instance_closed: outcome.instance_closed,
        })
    }

    /// `kill`: unknown id is a FAILURE, not a no-op (TS `:672-678`).
    ///
    /// # Errors
    ///
    /// The unknown-id sentence when the id is not live.
    pub async fn kill(&self, id: &str) -> Result<String, EngineError> {
        let entry = self.require_entry(id)?;

        self.close_entry(&entry).await;

        Ok(entry.id.clone())
    }

    /// `killAll`: in parallel on purpose — a hung renderer must not make the others wait
    /// (TS `:680-689`).
    pub async fn kill_all(&self) -> Vec<String> {
        let snapshot: Vec<Arc<Entry>> = self.state.lock().expect("registry state").entries.to_vec();

        let ids: Vec<String> = snapshot.iter().map(|entry| entry.id.clone()).collect();

        join_all(snapshot.iter().map(|entry| self.close_entry(entry))).await;

        ids
    }

    /// Close only entries whose original creator thread is in `thread_ids`. The snapshot is
    /// taken under the registry lock, then each entry closes through [`close_entry`] so the
    /// operation lock and eviction rules are identical to an explicit `kill`. Other threads and
    /// unowned/manual entries are untouched.
    pub async fn dispose_thread_ids(
        &self,
        thread_ids: &std::collections::HashSet<String>,
    ) -> Vec<String> {
        let snapshot: Vec<Arc<Entry>> = self
            .state
            .lock()
            .expect("registry state")
            .entries
            .iter()
            .filter(|entry| entry.owner.belongs_to(thread_ids))
            .cloned()
            .collect();

        let ids: Vec<String> = snapshot.iter().map(|entry| entry.id.clone()).collect();

        join_all(snapshot.iter().map(|entry| self.close_entry(entry))).await;

        ids
    }

    /// `dispose`: kill everything and refuse future starts (TS `:440-442`).
    pub async fn dispose(&self) {
        self.kill_all().await;

        if let Ok(mut state) = self.state.lock() {
            state.disposed = true;
        }
    }

    /// THE SYNCHRONOUS DISPOSAL HALF of [`Self::dispose`] (W4b): mark disposed and drop
    /// every entry WITHOUT closing its handle. The store's shutdown step is synchronous
    /// and cannot await a close; the server process exits moments later, taking its
    /// Chromium children with it. Per-session disposal (delete/reset) uses the async
    /// [`Self::dispose`], which kills properly.
    pub fn mark_disposed(&self) {
        if let Ok(mut state) = self.state.lock() {
            state.disposed = true;
            state.entries.clear();
        }
    }
}

const DISPOSED_SENTENCE: &str = "browser cannot start an instance: this harness is disposed, and a disposed harness does not re-spawn browsers.";

/// The unknown-id sentence (TS `unknownIdFailure`, label `browser`).
fn unknown_id_failure(label: &str, id: &str) -> String {
    format!(
        "{label} has no live instance \"{id}\"; action \"start\" opens one, action \"list\" reports the live ids."
    )
}

/// The instance handle BEHIND [`BrowserRegistry::session`] (W4): every
/// [`BrowserSession`] verb delegates to the handle's own verb of the same name — the
/// instance page IS the session the `browserId` capture arm drives. `close` tears the
/// instance down (documented on [`BrowserRegistry::session`]).
struct HandleSession {
    /// Retains the entry so session-originated mutations use the same per-instance operation lock.
    entry: Arc<Entry>,
    handle: Arc<dyn InstanceHandle>,
    /// Legacy instance sessions close the whole instance; explicit page sessions close only
    /// their selected page when a caller explicitly closes the adapter.
    close_instance: bool,
}

impl BrowserSession for HandleSession {
    fn capture(&self, spec: &CaptureSpec) -> BoxFuture<'_, Result<CapturedImage, EngineError>> {
        let entry = Arc::clone(&self.entry);
        let handle = Arc::clone(&self.handle);
        let spec = spec.clone();

        async move {
            // Direct session captures lock one rung. The live door instead holds the operation for
            // the whole ladder and marks its task-local scope, so this rung borrows that guard.
            let _operation_guard = if capture_operation_is_current(&entry) {
                None
            } else {
                Some(entry.lock_operation().await)
            };
            handle.capture(&spec).await
        }
        .boxed()
    }

    fn live_capture_operation(&self) -> Option<BrowserCaptureOperation> {
        Some(self.entry.capture_operation(self.handle.stable_page_id()))
    }

    fn capture_element(
        &self,
        spec: &ElementCaptureSpec,
    ) -> BoxFuture<'_, Result<CapturedImage, EngineError>> {
        let entry = Arc::clone(&self.entry);
        let handle = Arc::clone(&self.handle);
        let spec = spec.clone();

        async move {
            // Element measurement may scroll the selected page. Keep the entry's operation lock
            // through resolve + measure + capture so a concurrent registry verb cannot change the
            // page or its operation window underneath that measurement. A complete live ladder
            // already owns this guard and marks its scope, avoiding a non-reentrant nested lock.
            let _operation_guard = if capture_operation_is_current(&entry) {
                None
            } else {
                Some(entry.lock_operation().await)
            };
            handle.capture_element(&spec).await
        }
        .boxed()
    }

    fn settle(&self, wait: &SettleRequest) -> BoxFuture<'_, Result<(), EngineError>> {
        self.handle.settle(wait)
    }

    fn measure(&self) -> BoxFuture<'_, Result<DocumentSize, EngineError>> {
        self.handle.measure()
    }

    fn set_viewport(&self, width: u32, height: u32) -> BoxFuture<'_, Result<(), EngineError>> {
        let entry = Arc::clone(&self.entry);
        let handle = Arc::clone(&self.handle);

        async move {
            // Band fallback rungs run inside the live door's existing operation scope.
            let _operation_guard = if capture_operation_is_current(&entry) {
                None
            } else {
                Some(entry.lock_operation().await)
            };
            handle.set_viewport(width, height).await
        }
        .boxed()
    }

    fn current_viewport(&self) -> BoxFuture<'_, Result<ViewportSpec, EngineError>> {
        self.handle.current_viewport()
    }

    fn scroll_to(&self, x: f64, y: f64) -> BoxFuture<'_, Result<(), EngineError>> {
        let entry = Arc::clone(&self.entry);
        let handle = Arc::clone(&self.handle);

        async move {
            let _operation_guard = if capture_operation_is_current(&entry) {
                None
            } else {
                Some(entry.lock_operation().await)
            };
            handle.scroll_to(x, y).await
        }
        .boxed()
    }

    fn scroll_offset(&self) -> BoxFuture<'_, Result<(f64, f64), EngineError>> {
        self.handle.scroll_offset()
    }

    fn snapshot(&self, spec: &SnapshotSpec) -> BoxFuture<'_, Result<SnapshotPage, EngineError>> {
        let selector = spec.selector.clone();
        let id = self.entry.id.clone();
        let spec = spec.clone();

        async move {
            self.handle.snapshot(&spec).await.map_err(|failure| {
                reshape_interaction(
                    "browser snapshot",
                    selector.as_deref().unwrap_or(""),
                    &id,
                    failure,
                    "browser snapshot failed".to_string(),
                )
            })
        }
        .boxed()
    }

    fn scroll(&self, spec: &ScrollSpec) -> BoxFuture<'_, Result<ScrollReport, EngineError>> {
        let selector = spec.selector.clone().or_else(|| spec.container.clone());
        let entry = Arc::clone(&self.entry);
        let handle = Arc::clone(&self.handle);
        let spec = spec.clone();

        async move {
            // Session scroll opens the handle's operation window too; share the registry's guard so
            // a concurrent registry interaction cannot clear that window before this call finishes.
            // The live capture scope may already own it, in which case no nested lock is needed.
            let _operation_guard = if capture_operation_is_current(&entry) {
                None
            } else {
                Some(entry.lock_operation().await)
            };
            let id = entry.id.clone();
            handle.scroll(&spec).await.map_err(|failure| {
                reshape_interaction(
                    "browser scroll",
                    selector.as_deref().unwrap_or(""),
                    &id,
                    failure,
                    "browser scroll failed".to_string(),
                )
            })
        }
        .boxed()
    }

    fn url(&self) -> BoxFuture<'_, Result<String, EngineError>> {
        self.handle.url()
    }

    fn title(&self) -> BoxFuture<'_, Result<String, EngineError>> {
        self.handle.title()
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        let entry = Arc::clone(&self.entry);
        let handle = Arc::clone(&self.handle);
        let close_instance = self.close_instance;

        async move {
            let _operation_guard = if capture_operation_is_current(&entry) {
                None
            } else {
                Some(entry.lock_operation().await)
            };
            if close_instance {
                handle.close_instance().await;
            } else {
                handle.close().await;
            }
        }
        .boxed()
    }
}

/// Handle APIs receive the remaining whole milliseconds, while the public sentence always names
/// the original whole-operation ceiling rather than a later stage's shorter budget.
fn normalize_operation_timeout(failure: InteractionFailure, timeout_ms: u64) -> InteractionFailure {
    match failure {
        InteractionFailure::TimedOut { last, absent, .. } => InteractionFailure::TimedOut {
            timeout_ms,
            last,
            absent,
        },
        other => other,
    }
}

/// The generic interaction detail bound (TS `detailOf`, `instances.ts:101-102`):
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

/// The `interactionFailure` reshape (TS `instances.ts:143-195`): strict mode → the
/// "matched N elements" sentence, the deadline → the timeout sentence naming the
/// EFFECTIVE ceiling, anything else → the generic `opFailure` sentence carrying the
/// collapsed detail (an empty detail drops the parenthetical, TS `:122`).
pub(crate) fn reshape_interaction(
    tool: &str,
    selector: &str,
    id: &str,
    failure: InteractionFailure,
    generic_failed: String,
) -> EngineError {
    match failure {
        InteractionFailure::Multiple { count } => {
            EngineError::new(strict_mode_sentence(tool, selector, id, count))
        }
        InteractionFailure::CrossOriginFrame => {
            EngineError::new(cross_origin_frame_sentence(tool, selector, id))
        }
        InteractionFailure::CrossOriginFrameWithUrl { frame_url } => EngineError::new(
            cross_origin_frame_diagnostic_sentence(tool, selector, id, &frame_url),
        ),
        InteractionFailure::TimedOut {
            timeout_ms,
            last,
            absent,
        } => EngineError::new(actionability_timeout_sentence(
            tool,
            selector,
            id,
            timeout_ms,
            last.as_deref(),
            absent,
        )),
        InteractionFailure::Other(error) => {
            let detail = collapse_detail(&error.0);
            // Engine diagnostics already end in a sentence period. The interaction wrapper owns
            // the outer sentence period, so remove that inner one instead of emitting `.).`.
            let detail = detail.strip_suffix('.').unwrap_or(&detail);

            if detail.is_empty() {
                EngineError::new(format!("{generic_failed}."))
            } else {
                EngineError::new(format!("{generic_failed} ({detail})."))
            }
        }
    }
}

/// The local source of a request, if it carries one (TS `runLocalSource`'s input).
fn local_source(input: &InstanceRequest) -> Option<PageSource> {
    if let Some((html, base_url)) = &input.html {
        return Some(PageSource::Html {
            html: html.clone(),
            base_url: base_url.clone(),
        });
    }

    input
        .file
        .as_ref()
        .map(|path| PageSource::File(path.clone()))
}

/// The title report: cap at 200 CHARACTERS with the `…` ellipsis (TS slices UTF-16 units;
/// the char count is the honest mirror).
fn truncate_title(title: &str) -> String {
    if title.chars().count() > TITLE_REPORT_CHARS {
        format!(
            "{}…",
            title.chars().take(TITLE_REPORT_CHARS).collect::<String>()
        )
    } else {
        title.to_string()
    }
}

/// Millis since the Unix epoch (TS `Date.now()`).
fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}
