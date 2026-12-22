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

use futures_util::future::{BoxFuture, join_all};

use super::actionability::{
    InteractionFailure, actionability_timeout_sentence, strict_mode_sentence,
};
use super::capture::{
    CaptureSpec, PageSource, ViewportSpec, assert_file_source_readable, file_source_within,
    timeout_within, viewport_within,
};
use super::gate::{GatePosture, gate_page_url};
use super::{
    BrowserSession, CapturedImage, DocumentSize, EngineError, InstanceHandle, InstanceLauncher,
    LaunchSpec, MouseButton, SettleRequest,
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
}

struct Entry {
    id: String,
    handle: Arc<dyn InstanceHandle>,
    started_at: u64,
    evicted: AtomicBool,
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
            handle: Arc::clone(&entry.handle),
        }))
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
    /// An already-evicted entry is not closed twice.
    async fn close_entry(&self, entry: &Arc<Entry>) {
        if entry.evicted.load(Ordering::Acquire) {
            return;
        }

        entry.evicted.store(true, Ordering::Release);
        self.evict(entry);

        let _ = tokio::time::timeout(std::time::Duration::from_secs(5), entry.handle.close()).await;
    }

    /// The reported URL/title of an entry, best-effort (`''` on a wedged page — TS
    /// `reportUrl`/`reportTitle`).
    async fn report(entry: &Arc<Entry>) -> (String, String) {
        let url = entry.handle.url().await.unwrap_or_default();
        let title = entry.handle.title().await.unwrap_or_default();

        (url, truncate_title(&title))
    }

    /// `start`: validate, gate the URL, mint the id, launch, wire the disconnect listener.
    ///
    /// # Errors
    ///
    /// The refusal sentences of TS `start` (`instances.ts:437-573`), each naming the rule.
    pub async fn start(&self, input: InstanceRequest) -> Result<InstanceSummary, EngineError> {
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

        let result = self.run_start(input).await;

        if let Ok(mut state) = self.state.lock() {
            state.launching = state.launching.saturating_sub(1);
        }

        result
    }

    async fn run_start(&self, input: InstanceRequest) -> Result<InstanceSummary, EngineError> {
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

        let handle = self
            .launcher
            .launch(&LaunchSpec {
                url: target,
                viewport: input.viewport,
                timeout_ms: input.timeout_ms,
            })
            .await
            .map_err(|error| EngineError::new(format!(
                "browser could not start an instance — action \"start\" launches a dedicated Chromium, so check that the browser is installed and the url is reachable ({error})."
            )))?;

        let handle: Arc<dyn InstanceHandle> = Arc::from(handle);

        // A launch that resolved AFTER dispose is closed, not parked (TS `:507-514`).
        if self.state.lock().expect("registry state").disposed {
            let entry = Arc::new(Entry {
                id: id.clone(),
                handle: Arc::clone(&handle),
                started_at: now_ms(),
                evicted: AtomicBool::new(false),
            });

            self.close_entry(&entry).await;

            return Err(EngineError::new(DISPOSED_SENTENCE));
        }

        // THE LOCAL SOURCE: navigate on the fresh handle; every failure closes it (TS
        // `:516-545`).
        if let Some(source) = local_source(&input)
            && let Err(error) = handle.navigate_source(&source, input.timeout_ms).await
        {
            let entry = Arc::new(Entry {
                id: id.clone(),
                handle: Arc::clone(&handle),
                started_at: now_ms(),
                evicted: AtomicBool::new(false),
            });

            self.close_entry(&entry).await;

            return Err(error);
        }

        let entry = Arc::new(Entry {
            id: id.clone(),
            handle: Arc::clone(&handle),
            started_at: now_ms(),
            evicted: AtomicBool::new(false),
        });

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

        let (url, title) = Self::report(&entry).await;

        Ok(InstanceSummary {
            id,
            url,
            title,
            started_at: entry.started_at,
            blocked_navigation: handle.blocked_navigation(),
        })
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

        let result = match local_source(&input).map(|source| {
            let handle = Arc::clone(&entry.handle);

            async move { handle.navigate_source(&source, input.timeout_ms).await }
        }) {
            Some(run) => run.await,
            None => {
                entry
                    .handle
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

        let (url, title) = Self::report(&entry).await;

        Ok(InstanceSummary {
            id: entry.id.clone(),
            url,
            title,
            started_at: entry.started_at,
            blocked_navigation: entry.handle.blocked_navigation(),
        })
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
        let entry = self.require_labeled(id, "userClick")?;

        // A double click is ONE call with click count 2 (TS `playwright.ts:2891-2898`).
        let click_count = if spec.double_click { 2 } else { 1 };

        let failure = entry
            .handle
            .click(&spec.selector, spec.button, click_count, spec.timeout_ms)
            .await
            .err();

        if let Some(failure) = failure {
            return Err(reshape_interaction(
                "userClick",
                &spec.selector,
                &entry.id,
                failure,
                format!(
                    "userClick could not click \"{}\" in {}",
                    spec.selector, entry.id
                ),
            ));
        }

        let (url, title) = Self::report(&entry).await;

        Ok(InteractionReport {
            id: entry.id.clone(),
            url,
            title,
            blocked_navigation: entry.handle.blocked_navigation(),
        })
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
        let entry = self.require_labeled(id, "userType")?;

        // The Enter leg runs only when the keystrokes landed; its failure carries the
        // SAME context (one verb, one window, one reshape). Awaited in order — a poll
        // that has not resolved is the verb running, not a future to peek at.
        let failure = match entry
            .handle
            .type_into(&spec.selector, &spec.text, spec.timeout_ms)
            .await
            .err()
        {
            Some(failure) => Some(failure),
            None if spec.press_enter => entry
                .handle
                .press_enter(&spec.selector, spec.timeout_ms)
                .await
                .err(),
            None => None,
        };

        if let Some(failure) = failure {
            return Err(reshape_interaction(
                "userType",
                &spec.selector,
                &entry.id,
                failure,
                format!(
                    "userType could not type into \"{}\" in {}",
                    spec.selector, entry.id
                ),
            ));
        }

        let (url, title) = Self::report(&entry).await;

        Ok(InteractionReport {
            id: entry.id.clone(),
            url,
            title,
            blocked_navigation: entry.handle.blocked_navigation(),
        })
    }

    /// `list`: insertion order, bounded by the cap (TS `:654-670`).
    pub async fn list(&self) -> Vec<InstanceSummary> {
        let entries: Vec<Arc<Entry>> = self.state.lock().expect("registry state").entries.to_vec();

        let mut summaries = Vec::with_capacity(entries.len());

        for entry in &entries {
            let (url, title) = Self::report(entry).await;

            summaries.push(InstanceSummary {
                id: entry.id.clone(),
                url,
                title,
                started_at: entry.started_at,
                blocked_navigation: None,
            });
        }

        summaries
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
    handle: Arc<dyn InstanceHandle>,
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
        self.handle.set_viewport(width, height)
    }

    fn scroll_to(&self, x: f64, y: f64) -> BoxFuture<'_, Result<(), EngineError>> {
        self.handle.scroll_to(x, y)
    }

    fn url(&self) -> BoxFuture<'_, Result<String, EngineError>> {
        self.handle.url()
    }

    fn title(&self) -> BoxFuture<'_, Result<String, EngineError>> {
        self.handle.title()
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        self.handle.close()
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
fn reshape_interaction(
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
        InteractionFailure::TimedOut { timeout_ms } => EngineError::new(
            actionability_timeout_sentence(tool, selector, id, timeout_ms),
        ),
        InteractionFailure::Other(error) => {
            let detail = collapse_detail(&error.0);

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
