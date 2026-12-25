//! S6 history action vocabulary and its public-ready receipt wrapper.
//!
//! History operations never navigate to a new source and never replace the instance context.
//! They act on whichever page handle the registry selected; the default registry verbs use the
//! primary page, while the `*_page` variants use an explicit stable page id.

use super::pages::PageReceipt;

/// The three S6 history operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HistoryAction {
    Back,
    Forward,
    Reload,
}

impl HistoryAction {
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "back" => Some(Self::Back),
            "forward" => Some(Self::Forward),
            "reload" => Some(Self::Reload),
            _ => None,
        }
    }

    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Back => "back",
            Self::Forward => "forward",
            Self::Reload => "reload",
        }
    }
}

/// History action plus the settled page receipt. Keeping the action beside the receipt makes
/// the core API self-describing without changing the older browser summary schema.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoryReport {
    pub action: HistoryAction,
    pub page: PageReceipt,
}

/// Receipt spelling used by schema adapters.
pub type HistoryReceipt = HistoryReport;
