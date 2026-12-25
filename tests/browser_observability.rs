//! S8 deterministic ring, redaction, UTF-8, drain, and stub-contract coverage. All fixtures stay
//! below the repository-root Temp directory; no Chromium or OS temporary directory is used.

use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

use typecrate_harness::tools::browser::InstanceHandle;
use typecrate_harness::tools::browser::logs::{
    BrowserLogEntry, BrowserLogReceipt, BrowserObservability, DEFAULT_LOG_MAX_BYTES,
    LOG_ENTRY_MAX_BYTES, LOG_KIND_MAX_BYTES, LOG_KIND_MAX_ENTRIES, LogKind, LogLimits,
    MAX_LOG_MAX_BYTES, redact_request_url,
};
use typecrate_harness::tools::browser::stub::StubHandle;

static FIXTURE_SEQUENCE: AtomicUsize = AtomicUsize::new(0);

struct Fixture {
    root: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let sequence = FIXTURE_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../../Temp/A43/observability")
            .join(format!("{}-{sequence}", std::process::id()));
        std::fs::create_dir_all(&root).expect("fixture root");
        Self { root }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

#[test]
fn request_urls_keep_only_origin_and_pathname() {
    assert_eq!(
        redact_request_url(
            "https://user:password@example.com:8443/a/path?token=query-secret#fragment-secret"
        ),
        "https://example.com:8443/a/path"
    );
    assert_eq!(
        redact_request_url("http://user@example.com/path?q=secret"),
        "http://example.com/path"
    );
    assert_eq!(
        redact_request_url("file:///tmp/private.html?token=secret#fragment"),
        "file:///tmp/private.html"
    );
    assert_eq!(redact_request_url("about:blank"), "about:blank");
    assert_eq!(
        redact_request_url("data:text/plain,credential-secret"),
        "<redacted>"
    );
    assert_eq!(
        redact_request_url("not a URL credential-secret"),
        "<redacted>"
    );
}

#[test]
fn rings_evict_oldest_and_drain_chronologically_once() {
    let logs = BrowserObservability::with_limits(LogLimits {
        max_entries: 2,
        max_bytes: 1024,
        max_entry_bytes: LOG_ENTRY_MAX_BYTES,
    });
    logs.record(LogKind::Console, "page-1", "first", None);
    logs.record(LogKind::Console, "page-1", "second", None);
    logs.record(LogKind::Console, "page-1", "third", None);

    let receipt = logs.drain(LogKind::Console, None).expect("first drain");
    assert_eq!(
        receipt
            .entries
            .iter()
            .map(|entry| (entry.sequence, entry.message.as_str()))
            .collect::<Vec<_>>(),
        vec![(2, "second"), (3, "third")]
    );
    assert_eq!(receipt.dropped_entries, 1);
    assert_eq!(receipt.dropped_bytes, 5);
    assert!(!receipt.truncated);

    let empty = logs.drain(LogKind::Console, None).expect("empty drain");
    assert!(empty.entries.is_empty());
    assert_eq!(empty.dropped_entries, 0);
    assert_eq!(empty.dropped_bytes, 0);

    logs.record(LogKind::Console, "page-1", "fourth", None);
    let next = logs.drain(LogKind::Console, None).expect("next drain");
    assert_eq!(next.entries.len(), 1);
    assert_eq!(next.entries[0].sequence, 4);
    assert_eq!(next.entries[0].message, "fourth");
}

#[test]
fn byte_cap_evicts_whole_entries_and_tracks_exact_payload_bytes() {
    let logs = BrowserObservability::with_limits(LogLimits {
        max_entries: LOG_KIND_MAX_ENTRIES,
        max_bytes: 15,
        max_entry_bytes: LOG_ENTRY_MAX_BYTES,
    });
    for message in ["12345", "67890", "abcde", "fghij", "KLMNO"] {
        logs.record(LogKind::Requests, "page-1", message, None);
    }
    let receipt = logs.drain(LogKind::Requests, None).expect("drain");
    assert_eq!(
        receipt
            .entries
            .iter()
            .map(|entry| entry.message.as_str())
            .collect::<Vec<_>>(),
        vec!["abcde", "fghij", "KLMNO"]
    );
    assert_eq!(receipt.dropped_entries, 2);
    assert_eq!(receipt.dropped_bytes, 10);
}

#[test]
fn per_entry_truncation_is_utf8_safe_at_the_exact_boundary() {
    let logs = BrowserObservability::default();
    let message = format!("{}é😀", "a".repeat(LOG_ENTRY_MAX_BYTES - 2));
    logs.record(LogKind::Console, "page-1", message, None);
    let receipt = logs.drain(LogKind::Console, None).expect("drain");
    assert_eq!(receipt.entries.len(), 1);
    let entry = &receipt.entries[0];
    assert_eq!(entry.message.len(), LOG_ENTRY_MAX_BYTES);
    assert!(entry.message.ends_with('é'));
    assert!(!entry.message.contains('\u{fffd}'));
    assert!(entry.truncated);
    let encoded = serde_json::to_vec(&receipt).expect("receipt JSON");
    assert_eq!(encoded.len(), receipt.encoded_len());
}

#[test]
fn response_bound_truncates_json_and_preserves_dropped_evidence() {
    let logs = BrowserObservability::with_limits(LogLimits {
        max_entries: 2,
        max_bytes: 10_000,
        max_entry_bytes: LOG_ENTRY_MAX_BYTES,
    });
    // The first entry is evicted before the response drain, leaving a four-digit dropped-byte
    // counter. The response omission therefore does not change metadata width and the fitted entry
    // can be asserted exactly rather than inferred from an observed approximation.
    logs.record(LogKind::Errors, "page-1", "p".repeat(1000), None);
    logs.record(LogKind::Errors, "page-1", "x".repeat(2000), None);
    logs.record(LogKind::Errors, "page-1", "y".repeat(2000), None);
    let expected = BrowserLogReceipt {
        kind: LogKind::Errors,
        entries: vec![BrowserLogEntry {
            sequence: 2,
            page_id: "page-1".to_string(),
            message: "xx".to_string(),
            url: None,
            truncated: true,
        }],
        dropped_entries: 2,
        dropped_bytes: 3000,
        truncated: true,
    };
    let max_bytes = expected.encoded_len();

    let receipt = logs
        .drain(LogKind::Errors, Some(max_bytes))
        .expect("bounded drain");
    assert_eq!(receipt, expected);
    assert_eq!(receipt.encoded_len(), max_bytes);
    let encoded = serde_json::to_vec(&receipt).expect("receipt JSON");
    assert_eq!(encoded.len(), max_bytes);
    let decoded: BrowserLogReceipt = serde_json::from_slice(&encoded).expect("round trip");
    assert_eq!(decoded, receipt);

    let empty = logs.drain(LogKind::Errors, None).expect("drained ring");
    assert!(empty.entries.is_empty());
    assert_eq!(empty.dropped_entries, 0);
}

#[test]
fn undersized_response_does_not_consume_the_ring() {
    let logs = BrowserObservability::default();
    logs.record(LogKind::Console, "page-1", "retained", None);
    assert!(logs.drain(LogKind::Console, Some(1)).is_err());
    let receipt = logs.drain(LogKind::Console, None).expect("ring retained");
    assert_eq!(receipt.entries.len(), 1);
    assert_eq!(receipt.entries[0].message, "retained");
    assert!(
        logs.drain(LogKind::Console, Some(MAX_LOG_MAX_BYTES + 1))
            .is_err()
    );
}

#[test]
fn failed_request_errors_and_normal_requests_never_leak_url_credentials() {
    let logs = BrowserObservability::default();
    let raw = "https://user:password@example.com/path?token=query-secret#fragment-secret";
    logs.record_request("page-1", "request-1", "POST", raw);
    logs.fail_request("page-1", "request-1", &format!("net::ERR_FAILED {raw}"));

    let requests = logs.drain(LogKind::Requests, None).expect("requests");
    assert_eq!(requests.entries.len(), 1);
    assert_eq!(requests.entries[0].message, "POST");
    assert_eq!(
        requests.entries[0].url.as_deref(),
        Some("https://example.com/path")
    );
    let request_json = serde_json::to_string(&requests).expect("request receipt");
    for secret in ["user", "password", "query-secret", "fragment-secret"] {
        assert!(!request_json.contains(secret));
    }

    let errors = logs.drain(LogKind::Errors, None).expect("errors");
    assert_eq!(errors.entries.len(), 1);
    assert_eq!(errors.entries[0].sequence, 2);
    assert_eq!(
        errors.entries[0].url.as_deref(),
        Some("https://example.com/path")
    );
    let error_json = serde_json::to_string(&errors).expect("error receipt");
    assert!(!error_json.contains("password"));
    assert!(!error_json.contains("query-secret"));
    assert!(!error_json.contains("fragment-secret"));
}

#[tokio::test]
async fn stub_handles_expose_the_same_drain_on_read_contract() {
    let _fixture = Fixture::new();
    let handle = StubHandle::new("stub-1");
    handle.record_log(LogKind::Console, "stub-console", None);
    let receipt = handle
        .drain_logs(LogKind::Console, None)
        .await
        .expect("stub drain");
    assert_eq!(receipt.entries.len(), 1);
    assert_eq!(receipt.entries[0].page_id, "page-1");
    assert_eq!(receipt.entries[0].message, "stub-console");
    let empty = handle
        .drain_logs(LogKind::Console, None)
        .await
        .expect("stub empty drain");
    assert!(empty.entries.is_empty());
}

#[test]
fn documented_core_caps_are_explicit() {
    assert_eq!(DEFAULT_LOG_MAX_BYTES, 8192);
    assert_eq!(MAX_LOG_MAX_BYTES, 262_144);
    assert_eq!(LOG_ENTRY_MAX_BYTES, 2048);
    assert_eq!(LOG_KIND_MAX_ENTRIES, 256);
    assert_eq!(LOG_KIND_MAX_BYTES, 262_144);
}
