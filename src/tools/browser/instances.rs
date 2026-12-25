//! The per-harness live-instance registry (TS `createBrowserInstanceRegistry`,
//! `instances.ts:344-689`): the `browser-N` id counter, the cap, the kill switches, the
//! disconnect eviction, and the start/navigate/list verbs.
//!
//! WHY PER-HARNESS: an instance is a per-harness resource, so an id is only meaningful
//! inside the harness that issued it. Two harnesses in one process each count from
//! `browser-1`, and one harness's `dispose()` kills exactly ITS instances. The registry is
//! IN-MEMORY ONLY and never resurrects: a restored harness re-mints `browser-1` (TS
//! `:369-375`), and a disposed registry refuses to launch (TS `:31-37`).
//!
//! NO IDLE CLOSE, on purpose (TS `:22-29`): the agent named the instance and expects the
//! page to be there. The three ways an instance dies are `kill`/`killAll`, `dispose()`,
//! and Chromium dying; `max_instances` (default 4, counts in-flight launches) bounds the
//! machine while none of those has happened.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use futures_util::FutureExt;
use futures_util::future::{BoxFuture, join_all};

use super::actionability::{
    InteractionFailure, OperationDeadline, actionability_timeout_sentence,
    cross_origin_frame_sentence, strict_mode_sentence, within_deadline_lazy,
};
use super::capture::{
    CaptureSpec, PageSource, ViewportSpec, assert_file_source_readable, file_source_within,
    timeout_within, viewport_within,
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
    BrowserSession, CapturedImage, DialogPolicy, DialogRecord, DocumentSize, DragSpec, EngineError,
    FileInputSpec, HoverSpec, InstanceHandle, InstanceLauncher, KeySpec, LaunchSpec, MouseButton,
    NAVIGATION_SETTLE_TIMEOUT, NavigationState, ScrollReport, ScrollSpec, SettleRequest,
    SnapshotPage, SnapshotSpec, TypeTextSpec,
};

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
/// selector, the mouse button, the double-click flag and the op's timeout ceiling. The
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
    /// The instance id, `browser-N`.
    pub id: String,
    /// The page's current URL (`''` when unreadable).
    pub url: String,
    /// The page's title, capped at 200 characters (`''` when unreadable).
    pub title: String,
    /// Millis since the Unix epoch when the instance started.
    pub started_at: u64,
    /// The first request-gate refusal the op recorded, naming the rule.
    pub blocked_navigation: Option<String>,
    /// Dialogs dismissed during the start/navigate operation.
    pub dialog_dismissed: Vec<DialogRecord>,
    /// Dialogs accepted during the start/navigate operation.
    pub dialog_accepted: Vec<DialogRecord>,
    /// Popup URLs closed during the start/navigate operation.
    pub popup_closed: Vec<String>,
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
    /// The current PRIMARY page handle. Page-kill promotion replaces this cell without changing
    /// any existing registry method signature or making old calls follow a selected page.
    handle: Mutex<Arc<dyn InstanceHandle>>,
    /// One async operation window per browser entry. The guard covers begin_op through the final
    /// dialog/popup/navigation/blocked read; waiting callers never share that mutable window.
    operation: tokio::sync::Mutex<()>,
    started_at: u64,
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
    state: Arc<Mutex<State>>,
}

impl<L: InstanceLauncher> BrowserRegistry<L> {
    /// A registry over one launcher, the given posture and cap.
    #[must_use]
    pub fn new(launcher: Arc<L>, posture: GatePosture, max_instances: usize) -> Self {
        Self {
            launcher,
            posture,
            label: "browser".to_string(),
            // A non-positive cap is a mistake, and the honest reading is "one at a time"
            // (TS `:351-358`).
            max_instances: max_instances.max(1),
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

    /// List the stable pages of one instance. Titles use the same 200-character report cap as
    /// instance summaries; the primary flag always describes the current promotion state.
    pub async fn pages(&self, id: &str) -> Result<Vec<PageInfo>, EngineError> {
        let entry = self.require_entry(id)?;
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
    async fn close_unregistered(&self, id: &str, handle: Arc<dyn InstanceHandle>, timeout_ms: u64) {
        let entry = Arc::new(Entry {
            id: id.to_string(),
            handle: Mutex::new(handle),
            operation: tokio::sync::Mutex::new(()),
            started_at: now_ms(),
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
    async fn report_after_interaction(entry: &Arc<Entry>, previous_url: String) -> DocumentReport {
        Self::report_after_interaction_on(&entry.handle(), previous_url).await
    }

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
            blocked_navigation: handle.blocked_navigation(),
            dialog_dismissed: events.dialog_dismissed,
            dialog_accepted: events.dialog_accepted,
            popup_closed: events.popup_closed,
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
    ) -> Result<InteractionReport, EngineError> {
        let entry = self.require_labeled(id, label)?;
        // Both primary public typing doors converge here; locking once avoids a nested
        // non-reentrant lock while typing and optional Enter share one operation window.
        let _operation_guard = entry.lock_operation().await;
        let handle = entry.handle();
        self.type_text_operation_on(&entry, &handle, spec, press_enter, timeout_ms)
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
            let typing = within_deadline_lazy(&deadline, || handle.type_text(spec, remaining))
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
        self.start_mode(input, PopupPosture::Close).await
    }

    /// Start with an explicit popup posture. `Close` takes the original launch path; `Keep`
    /// launches at about:blank, installs the posture, and only then performs the first source
    /// navigation so load-time `target=_blank` popups are observable.
    pub async fn start_with_popup_posture(
        &self,
        input: InstanceRequest,
        popup_posture: PopupPosture,
    ) -> Result<InstanceSummary, EngineError> {
        self.start_mode(input, popup_posture).await
    }

    /// Short alias for callers that spell the option as a popup mode.
    pub async fn start_with_popup(
        &self,
        input: InstanceRequest,
        popup_posture: PopupPosture,
    ) -> Result<InstanceSummary, EngineError> {
        self.start_mode(input, popup_posture).await
    }

    /// Explicit kept-popup start convenience; the default [`BrowserRegistry::start`] remains D5.
    pub async fn start_keep(&self, input: InstanceRequest) -> Result<InstanceSummary, EngineError> {
        self.start_mode(input, PopupPosture::Keep).await
    }

    /// Additive options form for the later public door; the original `InstanceRequest` shape is
    /// deliberately unchanged.
    pub async fn start_with_options(
        &self,
        input: InstanceRequest,
        options: InstanceStartOptions,
    ) -> Result<InstanceSummary, EngineError> {
        self.start_mode(input, options.popup_posture).await
    }

    async fn start_mode(
        &self,
        input: InstanceRequest,
        popup_posture: PopupPosture,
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

        let result = self.run_start(input, popup_posture).await;

        if let Ok(mut state) = self.state.lock() {
            state.launching = state.launching.saturating_sub(1);
        }

        result
    }

    async fn run_start(
        &self,
        input: InstanceRequest,
        popup_posture: PopupPosture,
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

        let id = {
            let mut state = self.state.lock().expect("registry state");
            state.issued += 1;

            format!("browser-{}", state.issued)
        };

        let launch_spec = LaunchSpec {
            url: target.clone(),
            viewport: input.viewport,
            timeout_ms: input.timeout_ms,
        };
        let handle = if popup_posture == PopupPosture::Keep {
            self.launcher
                .launch_with_popup_posture(&launch_spec, PopupPosture::Keep)
                .await
        } else {
            // The original close-mode launch receives the URL exactly as before.
            self.launcher.launch(&launch_spec).await
        }
        .map_err(|error| EngineError::new(format!(
            "browser could not start an instance — action \"start\" launches a dedicated Chromium, so check that the browser is installed and the url is reachable ({error})."
        )))?;

        let handle: Arc<dyn InstanceHandle> = Arc::from(handle);

        // A launch that resolved AFTER dispose is closed, not parked (TS `:507-514`).
        if self.state.lock().expect("registry state").disposed {
            self.close_unregistered(&id, Arc::clone(&handle), input.timeout_ms)
                .await;

            return Err(EngineError::new(DISPOSED_SENTENCE));
        }

        // THE LOCAL SOURCE: navigate on the fresh handle; every failure closes it (TS
        // `:516-545`).
        if let Some(source) = local_source(&input)
            && let Err(error) = handle.navigate_source(&source, input.timeout_ms).await
        {
            self.close_unregistered(&id, Arc::clone(&handle), input.timeout_ms)
                .await;

            return Err(error);
        }

        let entry = Arc::new(Entry {
            id: id.clone(),
            handle: Mutex::new(Arc::clone(&handle)),
            operation: tokio::sync::Mutex::new(()),
            started_at: now_ms(),
            timeout_ms: input.timeout_ms,
            evicted: AtomicBool::new(false),
        });
        // Publish the entry only with its initial operation window locked, so a caller that sees
        // it through list cannot begin a click before start's summary has read that window.
        let _operation_guard = entry.lock_operation().await;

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

        let document = Self::report_after_interaction(&entry, "about:blank".to_string()).await;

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
        let entry = self.require_entry(id)?;
        let _operation_guard = entry.lock_operation().await;
        let handle = entry.handle();
        self.navigate_on(&entry, handle, input).await
    }

    /// Navigate an explicitly selected page without changing the entry's primary handle.
    async fn navigate_on(
        &self,
        entry: &Arc<Entry>,
        handle: Arc<dyn InstanceHandle>,
        input: InstanceRequest,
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
        let previous_url = handle.url().await.unwrap_or_default();

        let result = match local_source(&input).map(|source| {
            let handle = Arc::clone(&handle);

            async move { handle.navigate_source(&source, input.timeout_ms).await }
        }) {
            Some(run) => run.await,
            None => {
                handle
                    .navigate_url(target.as_deref().unwrap_or("about:blank"), input.timeout_ms)
                    .await
            }
        };

        result.map_err(|error| {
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

        let document = Self::report_after_interaction_on(&handle, previous_url).await;

        Ok(Self::summary_on(entry, &handle, document))
    }

    /// Navigate a selected page while leaving the primary page untouched.
    pub async fn navigate_page(
        &self,
        id: &str,
        page_id: &str,
        input: InstanceRequest,
    ) -> Result<InstanceSummary, EngineError> {
        let entry = self.require_entry(id)?;
        let _operation_guard = entry.lock_operation().await;
        let handle: Arc<dyn InstanceHandle> = Arc::from(entry.handle().page(page_id).await?);
        self.navigate_on(&entry, handle, input).await
    }

    /// Open a new tab in the same context, applying the same URL/file gates as start/navigate.
    pub async fn open_page(
        &self,
        id: &str,
        source: PageSource,
        timeout_ms: u64,
    ) -> Result<PageInfo, EngineError> {
        let entry = self.require_entry(id)?;
        // Opening a page navigates the new target and updates the instance popup window; keep that
        // whole operation disjoint from clicks and navigation on the entry's existing pages.
        let _operation_guard = entry.lock_operation().await;
        timeout_within(timeout_ms).map_err(EngineError::new)?;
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
        entry.handle().open_page(&source, timeout_ms).await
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
                .click_with_dialog(&spec.selector, spec.button, click_count, remaining, dialog)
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
    /// The entry retains the launch timeout because ScrollSpec has no public timeout field; the
    /// Chromium handle stores that same ceiling for its own scroll work.
    pub async fn scroll(
        &self,
        id: &str,
        spec: &ScrollSpec,
    ) -> Result<ScrollInteractionReport, EngineError> {
        let entry = self.require_labeled(id, "browser")?;
        let _operation_guard = entry.lock_operation().await;
        let handle = entry.handle();
        self.scroll_on(&entry, handle, spec).await
    }

    async fn scroll_on(
        &self,
        entry: &Arc<Entry>,
        handle: Arc<dyn InstanceHandle>,
        spec: &ScrollSpec,
    ) -> Result<ScrollInteractionReport, EngineError> {
        // The public door holds the entry window through interaction_on's final report.
        let deadline = OperationDeadline::new(entry.timeout_ms);
        let selector = spec.selector.as_deref().unwrap_or("");
        let previous_url = self
            .core_previous_url_on(entry, &handle, &deadline, "browser scroll", selector)
            .await?;

        // Bound the handle future as well as the report: the handle's stored timeout is not a
        // second full budget, and zero remaining must not invoke a third-party scroll handle.
        let remaining = deadline.remaining_ms();
        let scroll = if remaining == 0 {
            Err(deadline.interaction_timeout())
        } else {
            within_deadline_lazy(&deadline, || handle.scroll(spec))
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
        let _operation_guard = entry.lock_operation().await;
        let handle: Arc<dyn InstanceHandle> = Arc::from(entry.handle().page(page_id).await?);
        self.scroll_on(&entry, handle, spec).await
    }

    /// S3 general key press with the standard post-action receipt.
    pub async fn press_key(
        &self,
        id: &str,
        spec: &KeySpec,
        timeout_ms: u64,
    ) -> Result<InteractionReport, EngineError> {
        let entry = self.require_labeled(id, "browser")?;
        let _operation_guard = entry.lock_operation().await;
        let handle = entry.handle();
        self.press_key_on(&entry, &handle, spec, timeout_ms).await
    }

    async fn press_key_on(
        &self,
        entry: &Arc<Entry>,
        handle: &Arc<dyn InstanceHandle>,
        spec: &KeySpec,
        timeout_ms: u64,
    ) -> Result<InteractionReport, EngineError> {
        let deadline = OperationDeadline::new(timeout_ms);
        let previous_url = self
            .core_previous_url_on(entry, handle, &deadline, "browser key", "")
            .await?;
        let remaining = deadline.remaining_ms();
        let result = if remaining == 0 {
            Err(deadline.interaction_timeout())
        } else {
            within_deadline_lazy(&deadline, || handle.press_key(spec, remaining))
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
        let entry = self.require_labeled(id, "browser")?;
        let _operation_guard = entry.lock_operation().await;
        let handle: Arc<dyn InstanceHandle> = Arc::from(entry.handle().page(page_id).await?);
        self.press_key_on(&entry, &handle, spec, timeout_ms).await
    }

    /// S3 explicit or currently focused sequential typing.
    pub async fn type_text(
        &self,
        id: &str,
        spec: &TypeTextSpec,
        timeout_ms: u64,
    ) -> Result<InteractionReport, EngineError> {
        self.type_text_operation(id, "browser", spec, false, timeout_ms)
            .await
    }

    /// S3 focused/selected typing followed by optional Enter in ONE per-op window and ONE
    /// monotonic deadline. `None` types into the current focus and Enter stays on that focus;
    /// `Some` retains the legacy same-selector, no-re-scroll Enter behavior. The handle's typing
    /// leg uses the default dismiss dialog policy, matching `type_text` and `type_into`; callers
    /// needing Accept/Prompt continue through `type_into_with_dialog` for a selected selector.
    pub async fn type_text_with_enter(
        &self,
        id: &str,
        spec: &TypeTextSpec,
        press_enter: bool,
        timeout_ms: u64,
    ) -> Result<InteractionReport, EngineError> {
        self.type_text_operation(id, "userType", spec, press_enter, timeout_ms)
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
        self.type_text_operation_on(&entry, &handle, spec, false, timeout_ms)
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
        let entry = self.require_labeled(id, "userType")?;
        let _operation_guard = entry.lock_operation().await;
        let handle: Arc<dyn InstanceHandle> = Arc::from(entry.handle().page(page_id).await?);
        self.type_text_operation_on(&entry, &handle, spec, press_enter, timeout_ms)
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

    /// S9 one-file attachment with the standard post-action receipt.
    pub async fn attach_file(
        &self,
        id: &str,
        spec: &FileInputSpec,
        timeout_ms: u64,
    ) -> Result<InteractionReport, EngineError> {
        let entry = self.require_labeled(id, "browser")?;
        let _operation_guard = entry.lock_operation().await;
        let handle = entry.handle();
        self.attach_file_on(&entry, &handle, spec, timeout_ms).await
    }

    async fn attach_file_on(
        &self,
        entry: &Arc<Entry>,
        handle: &Arc<dyn InstanceHandle>,
        spec: &FileInputSpec,
        timeout_ms: u64,
    ) -> Result<InteractionReport, EngineError> {
        let deadline = OperationDeadline::new(timeout_ms);
        let previous_url = self
            .core_previous_url_on(
                entry,
                handle,
                &deadline,
                "browser attachFile",
                &spec.selector,
            )
            .await?;
        let remaining = deadline.remaining_ms();
        let result = if remaining == 0 {
            Err(deadline.interaction_timeout())
        } else {
            within_deadline_lazy(&deadline, || handle.attach_file(spec, remaining))
                .await
                .and_then(|result| result)
        };
        self.complete_core_interaction_on(
            entry,
            handle,
            previous_url,
            result,
            "browser attachFile",
            &spec.selector,
            &deadline,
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
        let entry = self.require_labeled(id, "browser")?;
        let _operation_guard = entry.lock_operation().await;
        let handle: Arc<dyn InstanceHandle> = Arc::from(entry.handle().page(page_id).await?);
        self.attach_file_on(&entry, &handle, spec, timeout_ms).await
    }

    async fn primary_page_id(handle: &Arc<dyn InstanceHandle>) -> Result<String, EngineError> {
        handle
            .pages()
            .await?
            .into_iter()
            .find(|page| page.primary)
            .map(|page| page.id)
            .ok_or_else(|| EngineError::new("browser instance has no live primary page."))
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
            popup_opened: handle.popup_opened(),
            navigating: document.navigating,
            previous_url: document.previous_url,
            url_changed: document.url_changed,
        })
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
        handle.resize(viewport).await?;
        let actual = handle.current_viewport().await.unwrap_or(viewport);
        let receipt = self
            .page_receipt_on(&entry, &handle, &page_id, previous_url)
            .await?;
        Ok(ResizeReport {
            viewport: actual,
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
        self.handle.capture(spec)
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
            let _operation_guard = entry.lock_operation().await;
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
            let _operation_guard = entry.lock_operation().await;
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
        let selector = spec.selector.clone();
        let entry = Arc::clone(&self.entry);
        let handle = Arc::clone(&self.handle);
        let spec = spec.clone();

        async move {
            // Session scroll opens the handle's operation window too; share the registry's guard so
            // a concurrent registry interaction cannot clear that window before this call finishes.
            let _operation_guard = entry.lock_operation().await;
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
            let _operation_guard = entry.lock_operation().await;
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
