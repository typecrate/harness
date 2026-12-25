//! S8 per-instance, operation-safe observability rings.
//!
//! Each instance owns independent console/error/request rings. Producers only append under a
//! mutex; readers atomically drain one kind. Entries retain insertion order even after ring
//! eviction, and sequence numbers come from this instance's monotonic counter rather than CDP
//! timestamps. No request headers, post bodies, cookies, URL userinfo, query, or fragment enter
//! the rings.

use std::collections::{HashMap, VecDeque};
use std::hash::{Hash, Hasher};
use std::sync::{Mutex, OnceLock};

use regex::Regex;
use serde::{Deserialize, Serialize};

use super::EngineError;

/// Default maximum UTF-8 JSON bytes in one drained log receipt.
pub const DEFAULT_LOG_MAX_BYTES: usize = 8 * 1024;
/// Core ceiling reserved for the later public door's `maxBytes` maximum.
pub const MAX_LOG_MAX_BYTES: usize = 256 * 1024;
/// Maximum UTF-8 bytes retained for one entry message or URL field.
pub const LOG_ENTRY_MAX_BYTES: usize = 2048;
/// Maximum retained entries in each per-instance kind ring.
pub const LOG_KIND_MAX_ENTRIES: usize = 256;
/// Maximum retained message+URL payload bytes in each per-instance kind ring (256 KiB).
pub const LOG_KIND_MAX_BYTES: usize = 256 * 1024;
/// Bound of the request-id index used to attach failure details to redacted request URLs.
pub const REQUEST_LOG_INDEX_CAPACITY: usize = 1024;

/// The three public log streams. `errors` contains both uncaught page exceptions and failed
/// network requests; `requests` contains request-start records, including requests that later
/// fail.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LogKind {
    Console,
    Errors,
    Requests,
}

impl LogKind {
    /// Parse the public-door spelling without changing any existing request structs.
    pub fn parse(value: &str) -> Result<Self, EngineError> {
        match value {
            "console" => Ok(Self::Console),
            "errors" => Ok(Self::Errors),
            "requests" => Ok(Self::Requests),
            _ => Err(EngineError::new(
                "browser log kind must be \"console\", \"errors\", or \"requests\".",
            )),
        }
    }

    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Console => "console",
            Self::Errors => "errors",
            Self::Requests => "requests",
        }
    }
}

/// One chronological log entry. `url` is always origin+pathname for HTTP(S) requests; unsupported
/// or unparseable URLs become a redaction marker rather than leaking their original contents.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BrowserLogEntry {
    pub sequence: u64,
    pub page_id: String,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    /// True when per-entry or response-bound truncation removed UTF-8 content.
    pub truncated: bool,
}

/// A drain-on-read receipt. Its serde JSON encoding is the exact response payload bounded by
/// `maxBytes`; [`BrowserLogReceipt::encoded_len`] exposes that length to the public adapter.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BrowserLogReceipt {
    pub kind: LogKind,
    pub entries: Vec<BrowserLogEntry>,
    /// Entries evicted from the ring or omitted by this response bound since the previous drain.
    pub dropped_entries: u64,
    /// Original UTF-8 message+URL payload bytes represented by `dropped_entries`.
    pub dropped_bytes: u64,
    /// True when an entry or a later entry was truncated to satisfy the response bound.
    pub truncated: bool,
}

impl BrowserLogReceipt {
    /// Exact UTF-8 JSON response size, including envelope and dropped/truncation evidence.
    #[must_use]
    pub fn encoded_len(&self) -> usize {
        serde_json::to_vec(self)
            .map(|encoded| encoded.len())
            .unwrap_or(usize::MAX)
    }
}

/// Ring limits are configurable for deterministic embedders/tests; browser instances use the
/// documented defaults above.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LogLimits {
    pub max_entries: usize,
    pub max_bytes: usize,
    pub max_entry_bytes: usize,
}

impl Default for LogLimits {
    fn default() -> Self {
        Self {
            max_entries: LOG_KIND_MAX_ENTRIES,
            max_bytes: LOG_KIND_MAX_BYTES,
            max_entry_bytes: LOG_ENTRY_MAX_BYTES,
        }
    }
}

/// Return the longest valid UTF-8 prefix no longer than `max_bytes`.
#[must_use]
pub fn truncate_utf8(value: &str, max_bytes: usize) -> String {
    if value.len() <= max_bytes {
        return value.to_string();
    }
    let mut end = max_bytes.min(value.len());
    while !value.is_char_boundary(end) {
        end = end.saturating_sub(1);
    }
    value[..end].to_string()
}

/// Redact a request URL to scheme+host+port+pathname. Queries, fragments, and userinfo never
/// survive, and non-hierarchical payloads such as `data:` are replaced wholesale.
#[must_use]
pub fn redact_request_url(raw: &str) -> String {
    let Ok(parsed) = reqwest::Url::parse(raw) else {
        return "<redacted>".to_string();
    };
    let scheme = parsed.scheme();
    match scheme {
        "http" | "https" | "ws" | "wss" | "ftp" => {
            let Some(host) = parsed.host_str() else {
                return "<redacted>".to_string();
            };
            // `url` may return an IPv6 host without brackets; origin serialization requires them.
            let host = if host.contains(':') && !host.starts_with('[') {
                format!("[{host}]")
            } else {
                host.to_string()
            };
            let mut redacted = format!("{scheme}://{host}");
            if let Some(port) = parsed.port() {
                redacted.push_str(&format!(":{port}"));
            }
            redacted.push_str(parsed.path());
            redacted
        }
        "file" => format!("file://{}", parsed.path()),
        "about" if raw == "about:blank" => raw.to_string(),
        _ => "<redacted>".to_string(),
    }
}

#[derive(Debug, Clone)]
struct RingEntry {
    entry: BrowserLogEntry,
    /// Original payload size is retained for honest dropped-byte evidence after eviction.
    payload_bytes: u64,
}

#[derive(Debug, Default)]
struct LogRing {
    entries: VecDeque<RingEntry>,
    retained_bytes: usize,
    dropped_entries: u64,
    dropped_bytes: u64,
}

impl LogRing {
    fn push(&mut self, mut entry: BrowserLogEntry, payload_bytes: u64, limits: LogLimits) {
        let message_bytes = entry.message.len();
        if message_bytes > limits.max_entry_bytes {
            entry.message = truncate_utf8(&entry.message, limits.max_entry_bytes);
            entry.truncated = true;
        }
        if let Some(url) = entry.url.as_mut()
            && url.len() > limits.max_entry_bytes
        {
            *url = truncate_utf8(url, limits.max_entry_bytes);
            entry.truncated = true;
        }
        let retained = entry.message.len() + entry.url.as_deref().map(str::len).unwrap_or(0);

        // Evict oldest entries until both the count and payload-byte ceilings hold. VecDeque
        // preserves chronological order for every survivor.
        while !self.entries.is_empty()
            && (self.entries.len() >= limits.max_entries
                || self.retained_bytes.saturating_add(retained) > limits.max_bytes)
        {
            if let Some(oldest) = self.entries.pop_front() {
                self.retained_bytes = self.retained_bytes.saturating_sub(oldest.retained_bytes());
                self.dropped_entries = self.dropped_entries.saturating_add(1);
                self.dropped_bytes = self.dropped_bytes.saturating_add(oldest.payload_bytes);
            }
        }
        if retained > limits.max_bytes {
            // Even an empty custom ring cannot retain an oversized entry. Count it as dropped
            // evidence rather than exceeding the configured byte ceiling.
            self.dropped_entries = self.dropped_entries.saturating_add(1);
            self.dropped_bytes = self.dropped_bytes.saturating_add(payload_bytes);
            return;
        }
        self.retained_bytes = self.retained_bytes.saturating_add(retained);
        self.entries.push_back(RingEntry {
            entry,
            payload_bytes,
        });
    }

    fn take(&mut self) -> DrainedRing {
        debug_assert_eq!(
            self.retained_bytes,
            self.entries
                .iter()
                .map(RingEntry::retained_bytes)
                .sum::<usize>()
        );
        self.retained_bytes = 0;
        DrainedRing {
            entries: std::mem::take(&mut self.entries).into_iter().collect(),
            dropped_entries: std::mem::take(&mut self.dropped_entries),
            dropped_bytes: std::mem::take(&mut self.dropped_bytes),
        }
    }
}

impl RingEntry {
    fn retained_bytes(&self) -> usize {
        self.entry.message.len() + self.entry.url.as_deref().map(str::len).unwrap_or(0)
    }
}

struct DrainedRing {
    entries: Vec<RingEntry>,
    dropped_entries: u64,
    dropped_bytes: u64,
}

#[derive(Default)]
struct ObservabilityState {
    next_sequence: u64,
    console: LogRing,
    errors: LogRing,
    requests: LogRing,
}

#[derive(Debug, Clone)]
struct RequestRecord {
    page_id: String,
    raw_url: String,
    redacted_url: String,
}

#[derive(Default)]
struct RequestIndex {
    records: HashMap<String, RequestRecord>,
    order: VecDeque<String>,
}

impl RequestIndex {
    fn key(page_id: &str, request_id: &str) -> String {
        // CDP ids are normally short; hashing keeps even a hostile oversized id from growing the
        // per-instance index without bound or retaining credential-like text.
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        page_id.hash(&mut hasher);
        request_id.hash(&mut hasher);
        format!("{:016x}", hasher.finish())
    }

    fn insert(&mut self, page_id: &str, request_id: &str, record: RequestRecord) {
        let key = Self::key(page_id, request_id);
        if !self.records.contains_key(&key) {
            self.order.push_back(key.clone());
        }
        self.records.insert(key, record);
        while self.records.len() > REQUEST_LOG_INDEX_CAPACITY {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            self.records.remove(&oldest);
        }
    }

    fn remove(&mut self, page_id: &str, request_id: &str) -> Option<RequestRecord> {
        let key = Self::key(page_id, request_id);
        self.order.retain(|owned| owned != &key);
        self.records.remove(&key)
    }
}

/// One instance's operation-safe log registry. Cloning an `Arc` of this value shares the rings;
/// separate instances never share entries, counters, request indexes, or sequence numbers.
pub struct BrowserObservability {
    state: Mutex<ObservabilityState>,
    requests: Mutex<RequestIndex>,
    limits: LogLimits,
}

impl Default for BrowserObservability {
    fn default() -> Self {
        Self::with_limits(LogLimits::default())
    }
}

impl BrowserObservability {
    #[must_use]
    pub fn with_limits(limits: LogLimits) -> Self {
        Self {
            state: Mutex::new(ObservabilityState::default()),
            requests: Mutex::new(RequestIndex::default()),
            limits: LogLimits {
                max_entries: limits.max_entries.max(1).min(LOG_KIND_MAX_ENTRIES),
                max_bytes: limits.max_bytes.max(1).min(LOG_KIND_MAX_BYTES),
                max_entry_bytes: limits.max_entry_bytes.max(1).min(LOG_ENTRY_MAX_BYTES),
            },
        }
    }

    /// Append one entry to a kind ring. The sequence is allocated in the same critical section as
    /// the append, so concurrent producers cannot reorder a kind's output.
    pub fn record(
        &self,
        kind: LogKind,
        page_id: &str,
        message: impl Into<String>,
        url: Option<String>,
    ) {
        let message = message.into();
        let payload_bytes = message.len() as u64 + url.as_deref().map(str::len).unwrap_or(0) as u64;
        let message_was_truncated = message.len() > LOG_ENTRY_MAX_BYTES;
        // Bound before running the URL sanitizer so a hostile console argument cannot make the
        // ring do unbounded regex work. The ring records the same honest truncation flag.
        let message = truncate_utf8(&message, LOG_ENTRY_MAX_BYTES);
        let message = sanitize_error_text(&message, "", "");
        // Public stub/embedder producers get the same privacy boundary as CDP producers: even a
        // raw URL supplied here is reduced before it can enter a ring or receipt.
        let url = url.map(|url| redact_request_url(&url));
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        state.next_sequence = state.next_sequence.saturating_add(1);
        let entry = BrowserLogEntry {
            sequence: state.next_sequence,
            page_id: truncate_utf8(page_id, LOG_ENTRY_MAX_BYTES),
            message,
            url,
            truncated: message_was_truncated,
        };
        match kind {
            LogKind::Console => &mut state.console,
            LogKind::Errors => &mut state.errors,
            LogKind::Requests => &mut state.requests,
        }
        .push(entry, payload_bytes, self.limits);
    }

    /// Record a normal request and index its raw URL only for later failure redaction.
    pub fn record_request(&self, page_id: &str, request_id: &str, method: &str, raw_url: &str) {
        let redacted_url = redact_request_url(raw_url);
        let method = method
            .chars()
            .filter(|character| character.is_ascii_alphanumeric())
            .take(16)
            .collect::<String>();
        self.record(
            LogKind::Requests,
            page_id,
            if method.is_empty() {
                "REQUEST"
            } else {
                method.as_str()
            },
            Some(raw_url.to_string()),
        );
        if let Ok(mut requests) = self.requests.lock() {
            requests.insert(
                page_id,
                request_id,
                RequestRecord {
                    page_id: truncate_utf8(page_id, LOG_ENTRY_MAX_BYTES),
                    raw_url: truncate_utf8(raw_url, LOG_ENTRY_MAX_BYTES),
                    redacted_url: truncate_utf8(&redacted_url, LOG_ENTRY_MAX_BYTES),
                },
            );
        }
    }

    /// Forget a completed request's index entry without adding another log event.
    pub fn finish_request(&self, page_id: &str, request_id: &str) {
        if let Ok(mut requests) = self.requests.lock() {
            requests.remove(page_id, request_id);
        }
    }

    /// Record a failed request in `errors`, using only the indexed redacted URL and sanitized error
    /// text. The normal request-start record remains in `requests`.
    pub fn fail_request(&self, page_id: &str, request_id: &str, error_text: &str) {
        let record = self
            .requests
            .lock()
            .ok()
            .and_then(|mut requests| requests.remove(page_id, request_id));
        let (record_page, raw_url, redacted_url) = record
            .map(|record| (record.page_id, record.raw_url, record.redacted_url))
            .unwrap_or_else(|| (page_id.to_string(), String::new(), "<redacted>".to_string()));
        let message = sanitize_error_text(error_text, &raw_url, &redacted_url);
        self.record(LogKind::Errors, &record_page, message, Some(redacted_url));
    }

    /// Atomically drain one ring and bound its exact serde JSON receipt. A response that cannot
    /// fit is truncated at UTF-8 boundaries; omitted entries are counted as dropped and are not
    /// returned by the next drain.
    pub fn drain(
        &self,
        kind: LogKind,
        max_bytes: Option<usize>,
    ) -> Result<BrowserLogReceipt, EngineError> {
        let max_bytes = max_bytes.unwrap_or(DEFAULT_LOG_MAX_BYTES);
        if max_bytes > MAX_LOG_MAX_BYTES {
            return Err(EngineError::new(format!(
                "browser log maxBytes exceeds the core ceiling of {MAX_LOG_MAX_BYTES}."
            )));
        }
        // Metadata can grow by at most twenty digits per counter. Check this upper bound BEFORE
        // draining so an undersized request never consumes the ring.
        let metadata_upper_bound = BrowserLogReceipt {
            kind,
            entries: Vec::new(),
            dropped_entries: u64::MAX,
            dropped_bytes: u64::MAX,
            truncated: false,
        }
        .encoded_len();
        if max_bytes < metadata_upper_bound {
            return Err(EngineError::new(format!(
                "browser log maxBytes {max_bytes} is below the {metadata_upper_bound}-byte receipt floor."
            )));
        }

        let mut drained = {
            let Ok(mut state) = self.state.lock() else {
                return Err(EngineError::new("browser observability state is poisoned."));
            };
            match kind {
                LogKind::Console => &mut state.console,
                LogKind::Errors => &mut state.errors,
                LogKind::Requests => &mut state.requests,
            }
            .take()
        };
        let payload_by_sequence: HashMap<u64, u64> = drained
            .entries
            .iter()
            .map(|entry| (entry.entry.sequence, entry.payload_bytes))
            .collect();
        let mut receipt = BrowserLogReceipt {
            kind,
            entries: Vec::new(),
            dropped_entries: drained.dropped_entries,
            dropped_bytes: drained.dropped_bytes,
            truncated: false,
        };
        let total = drained.entries.len();
        let mut index = 0;
        while index < total {
            let ring_entry = &drained.entries[index];
            let candidate = ring_entry.entry.clone();
            if fits(&receipt, &candidate, max_bytes) {
                receipt.entries.push(candidate);
                index += 1;
                continue;
            }

            // Preserve the complete redacted URL while shortening the message whenever possible.
            if let Some(fitted) = fit_entry(&receipt, &candidate, max_bytes, true) {
                receipt.truncated = true;
                receipt.entries.push(fitted);
                index += 1;
            } else if let Some(fitted) = fit_entry(&receipt, &candidate, max_bytes, false) {
                // The URL itself was too large; retain a valid UTF-8 origin/path prefix instead.
                receipt.truncated = true;
                receipt.entries.push(fitted);
                index += 1;
            }
            break;
        }

        if index < total {
            receipt.truncated = true;
            for omitted in drained.entries.drain(index..) {
                receipt.dropped_entries = receipt.dropped_entries.saturating_add(1);
                receipt.dropped_bytes = receipt.dropped_bytes.saturating_add(omitted.payload_bytes);
            }
        }

        // Adding omitted-entry counters can add a digit. Remove whole trailing entries until the
        // exact envelope fits again; the pre-drain upper-bound check guarantees an empty envelope
        // always fits.
        while receipt.encoded_len() > max_bytes && !receipt.entries.is_empty() {
            if let Some(omitted) = receipt.entries.pop() {
                let payload = payload_by_sequence
                    .get(&omitted.sequence)
                    .copied()
                    .unwrap_or_else(|| {
                        omitted.message.len() as u64
                            + omitted.url.as_deref().map(str::len).unwrap_or(0) as u64
                    });
                receipt.dropped_entries = receipt.dropped_entries.saturating_add(1);
                receipt.dropped_bytes = receipt.dropped_bytes.saturating_add(payload);
                receipt.truncated = true;
            }
        }
        if receipt.encoded_len() > max_bytes {
            return Err(EngineError::new(
                "browser log receipt could not satisfy maxBytes without losing count evidence.",
            ));
        }
        Ok(receipt)
    }
}

fn fits(receipt: &BrowserLogReceipt, entry: &BrowserLogEntry, max_bytes: usize) -> bool {
    let mut candidate = receipt.clone();
    candidate.entries.push(entry.clone());
    candidate.encoded_len() <= max_bytes
}

fn utf8_boundaries(value: &str) -> Vec<usize> {
    let mut boundaries = vec![0];
    boundaries.extend(value.char_indices().map(|(index, _)| index).skip(1));
    boundaries.push(value.len());
    boundaries.sort_unstable();
    boundaries.dedup();
    boundaries
}

/// Binary-search a UTF-8 prefix while retaining the complete other field. `keep_url` selects which
/// field is shortened first.
fn fit_entry(
    receipt: &BrowserLogReceipt,
    entry: &BrowserLogEntry,
    max_bytes: usize,
    keep_url: bool,
) -> Option<BrowserLogEntry> {
    let (shortened, retained): (&str, Option<String>) = if keep_url {
        (entry.message.as_str(), entry.url.clone())
    } else {
        (entry.url.as_deref().unwrap_or(""), None)
    };
    // The caller marks a response-truncated receipt as `truncated = true`; include that exact
    // envelope bit in every fit check instead of underestimating it by one JSON byte.
    let mut fitting_receipt = receipt.clone();
    fitting_receipt.truncated = true;
    let boundaries = utf8_boundaries(shortened);
    let mut low = 0;
    let mut high = boundaries.len();
    let mut best: Option<BrowserLogEntry> = None;
    while low < high {
        let middle = low + (high - low) / 2;
        let prefix = truncate_utf8(shortened, boundaries[middle]);
        let mut candidate = entry.clone();
        candidate.truncated = true;
        if keep_url {
            candidate.message = prefix;
            candidate.url = retained.clone();
        } else {
            candidate.message.clear();
            candidate.url = Some(prefix);
        }
        if fits(&fitting_receipt, &candidate, max_bytes) {
            best = Some(candidate);
            low = middle + 1;
        } else {
            high = middle;
        }
    }
    best
}

fn sanitize_error_text(error_text: &str, raw_url: &str, redacted_url: &str) -> String {
    let replaced = if raw_url.is_empty() {
        error_text.to_string()
    } else {
        error_text.replace(raw_url, redacted_url)
    };
    static URL_PATTERN: OnceLock<Regex> = OnceLock::new();
    let pattern = URL_PATTERN.get_or_init(|| {
        Regex::new(r#"(?i)\b[a-z][a-z0-9+.-]*://[^\s<>\"']+"#).expect("request URL regex")
    });
    pattern
        .replace_all(&replaced, |captures: &regex::Captures<'_>| {
            let candidate = captures.get(0).map(|found| found.as_str()).unwrap_or("");
            let trailing_len = candidate
                .chars()
                .rev()
                .take_while(|character| {
                    matches!(
                        character,
                        '.' | ',' | ';' | ':' | '!' | '?' | ')' | ']' | '}'
                    )
                })
                .count();
            let core_len = candidate.len().saturating_sub(trailing_len);
            format!(
                "{}{}",
                redact_request_url(&candidate[..core_len]),
                &candidate[core_len..]
            )
        })
        .into_owned()
}
