//! Stable page identity and the additive S5 page/reception contracts.
//!
//! A browser instance owns one browser context, but its pages have independent identities.
//! [`PageRegistry`] is the small, deterministic identity ledger shared by the Chromium and
//! stub engines. It deliberately does not own a CDP `Page`: identity, ordering, promotion and
//! closed-id tombstones stay testable without a browser.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};

use super::{DialogRecord, DownloadAttempt, EngineError};

/// Maximum pages in one browser instance. Eight keeps a four-instance deployment bounded to
/// thirty-two live tabs while still allowing OAuth/payment flows to open several tabs.
pub const MAX_PAGES_PER_INSTANCE: usize = 8;

/// The popup posture selected when an instance starts.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum PopupPosture {
    /// D5 compatibility default: close an unhandled popup and report its URL.
    #[default]
    Close,
    /// Keep the popup as a new page in the same browser context.
    Keep,
}

/// Alias for callers that use popup mode rather than posture vocabulary.
pub type PopupMode = PopupPosture;

impl PopupPosture {
    /// Parse the core/public spelling without changing the existing start request shape.
    pub fn parse(value: &str) -> Result<Self, EngineError> {
        match value {
            "close" => Ok(Self::Close),
            "keep" => Ok(Self::Keep),
            _ => Err(EngineError::new(format!(
                "browser popup posture must be \"close\" or \"keep\"; received {value:?}."
            ))),
        }
    }

    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Close => "close",
            Self::Keep => "keep",
        }
    }
}

/// One bounded popup-opened receipt. The page id is stable for the life of the instance;
/// `url` is updated when a target's initial about:blank is followed by its real URL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PopupOpened {
    pub page_id: String,
    pub url: String,
}

impl PopupOpened {
    #[must_use]
    pub fn new(page_id: impl Into<String>, url: impl Into<String>) -> Self {
        Self {
            page_id: page_id.into(),
            url: url.into(),
        }
    }
}

/// Public-ready page listing row. The primary flag is computed from the instance ledger, not
/// from target creation order after explicit selection or primary-page removal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PageInfo {
    pub id: String,
    pub url: String,
    pub title: String,
    pub primary: bool,
}

/// Backwards-friendly alias for callers that call the listing rows summaries.
pub type PageSummary = PageInfo;

/// The result of closing one page inside an instance. `primary_page_id` is `None` exactly
/// when the last page closed the instance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PageCloseOutcome {
    pub page_id: String,
    pub primary_page_id: Option<String>,
    pub instance_closed: bool,
}

/// Registry-facing page kill receipt, including the owning browser instance id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PageKillReport {
    pub browser_id: String,
    pub page_id: String,
    pub primary_page_id: Option<String>,
    pub instance_closed: bool,
}

/// A truthful post-operation page receipt for history, resize and page-scoped interactions.
/// Existing `InstanceSummary`/`InteractionReport` shapes are intentionally untouched so the
/// public A4/A10/A19/A25 doors remain source-compatible.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PageReceipt {
    pub browser_id: String,
    pub page_id: String,
    pub url: String,
    pub title: String,
    pub primary: bool,
    pub blocked_navigation: Option<String>,
    pub dialog_dismissed: Vec<DialogRecord>,
    pub dialog_accepted: Vec<DialogRecord>,
    pub popup_closed: Vec<String>,
    pub download_attempts: Vec<DownloadAttempt>,
    pub popup_opened: Vec<PopupOpened>,
    pub navigating: bool,
    pub previous_url: String,
    pub url_changed: Option<bool>,
}

/// Resize receipt carrying both the operation receipt and the geometry now cached for capture
/// planning. The viewport is the requested/emulated geometry, not a restart default.
#[derive(Debug, Clone, PartialEq)]
pub struct ResizeReport {
    pub viewport: super::ViewportSpec,
    pub page: PageReceipt,
}

/// Alias for public schema adapters.
pub type ResizeReceipt = ResizeReport;
/// Alias for page-scoped operation receipts.
pub type PageOperationReceipt = PageReceipt;

/// Why page selection failed. Unknown and closed ids are deliberately different so a caller
/// can distinguish a typo from a tab that was closed earlier.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PageLookupError {
    Unknown(String),
    Closed(String),
}

impl PageLookupError {
    #[must_use]
    pub fn page_id(&self) -> &str {
        match self {
            Self::Unknown(id) | Self::Closed(id) => id,
        }
    }

    pub fn into_engine_error(self) -> EngineError {
        match self {
            Self::Unknown(id) => EngineError::new(format!(
                "browser has no page \"{id}\"; action \"pages\" reports the live page ids."
            )),
            Self::Closed(id) => EngineError::new(format!(
                "browser page \"{id}\" is closed; page ids are never reused."
            )),
        }
    }
}

struct PageEntry<T> {
    id: String,
    value: Arc<T>,
}

struct PageRegistryState<T> {
    pages: Vec<PageEntry<T>>,
    closed: HashSet<String>,
    next_id: u64,
    primary_id: Option<String>,
}

/// Internal removal result; the public outcome is constructed by the owning engine/registry.
pub(crate) struct PageRemoval<T> {
    pub(crate) page_id: String,
    pub(crate) removed: Arc<T>,
    pub(crate) primary_page_id: Option<String>,
    pub(crate) instance_closed: bool,
}

/// Internal identity ledger. Insertion order is creation order; explicit selection chooses the
/// primary and removing it promotes the oldest remaining page. Closed ids are never reused.
pub(crate) struct PageRegistry<T> {
    state: Mutex<PageRegistryState<T>>,
}

impl<T> PageRegistry<T> {
    #[must_use]
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::new(PageRegistryState {
                pages: Vec::new(),
                closed: HashSet::new(),
                next_id: 0,
                primary_id: None,
            }),
        }
    }

    /// Allocate the next stable id and insert one page. The factory receives the id so the
    /// engine can store the same identity in its handle and in the ledger.
    pub(crate) fn insert_with<F>(&self, factory: F) -> Result<(String, Arc<T>), EngineError>
    where
        F: FnOnce(String) -> T,
    {
        let mut state = self.state.lock().expect("page registry");
        if state.pages.len() >= MAX_PAGES_PER_INSTANCE {
            return Err(EngineError::new(format!(
                "browser instance keeps at most {MAX_PAGES_PER_INSTANCE} pages; close a page before opening another."
            )));
        }
        state.next_id += 1;
        let id = format!("page-{}", state.next_id);
        let page = Arc::new(factory(id.clone()));
        if state.primary_id.is_none() {
            state.primary_id = Some(id.clone());
        }
        state.pages.push(PageEntry {
            id: id.clone(),
            value: Arc::clone(&page),
        });
        Ok((id, page))
    }

    pub(crate) fn get(&self, id: &str) -> Result<Arc<T>, PageLookupError> {
        let state = self.state.lock().expect("page registry");
        if state.closed.contains(id) {
            return Err(PageLookupError::Closed(id.to_string()));
        }
        state
            .pages
            .iter()
            .find(|entry| entry.id == id)
            .map(|entry| Arc::clone(&entry.value))
            .ok_or_else(|| PageLookupError::Unknown(id.to_string()))
    }

    /// Mark an existing live page primary while holding the ledger lock. Unknown and closed ids
    /// retain the same selection errors as `get`; a failed selection leaves the old primary intact.
    pub(crate) fn select(&self, id: &str) -> Result<Arc<T>, PageLookupError> {
        let mut state = self.state.lock().expect("page registry");
        if state.closed.contains(id) {
            return Err(PageLookupError::Closed(id.to_string()));
        }
        let page = state
            .pages
            .iter()
            .find(|entry| entry.id == id)
            .map(|entry| Arc::clone(&entry.value))
            .ok_or_else(|| PageLookupError::Unknown(id.to_string()))?;
        state.primary_id = Some(id.to_string());
        Ok(page)
    }

    pub(crate) fn entries(&self) -> Vec<(String, Arc<T>)> {
        self.state
            .lock()
            .expect("page registry")
            .pages
            .iter()
            .map(|entry| (entry.id.clone(), Arc::clone(&entry.value)))
            .collect()
    }

    pub(crate) fn primary_id(&self) -> Option<String> {
        self.state.lock().expect("page registry").primary_id.clone()
    }

    pub(crate) fn len(&self) -> usize {
        self.state.lock().expect("page registry").pages.len()
    }

    /// Remove one page and perform the S5 promotion rule atomically.
    pub(crate) fn remove(&self, id: &str) -> Result<PageRemoval<T>, PageLookupError> {
        let mut state = self.state.lock().expect("page registry");
        if state.closed.contains(id) {
            return Err(PageLookupError::Closed(id.to_string()));
        }
        let index = state
            .pages
            .iter()
            .position(|entry| entry.id == id)
            .ok_or_else(|| PageLookupError::Unknown(id.to_string()))?;
        let removed = state.pages.remove(index);
        state.closed.insert(id.to_string());
        let instance_closed = state.pages.is_empty();
        if instance_closed {
            state.primary_id = None;
        } else if state.primary_id.as_deref() == Some(id) {
            // Vec order is creation order, so the first remaining entry is the oldest.
            state.primary_id = state.pages.first().map(|entry| entry.id.clone());
        }
        Ok(PageRemoval {
            page_id: id.to_string(),
            removed: removed.value,
            primary_page_id: state.primary_id.clone(),
            instance_closed,
        })
    }

    /// Mark every live page closed and return them for best-effort engine teardown.
    pub(crate) fn clear(&self) -> Vec<Arc<T>> {
        let mut state = self.state.lock().expect("page registry");
        let pages = std::mem::take(&mut state.pages);
        for entry in &pages {
            state.closed.insert(entry.id.clone());
        }
        state.primary_id = None;
        pages.into_iter().map(|entry| entry.value).collect()
    }
}
