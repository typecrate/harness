//! Deterministic T6 download-attempt projection and catalogue contracts.

use std::sync::Arc;

use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use typecrate_harness::tools::browser::gate::GatePosture;
use typecrate_harness::tools::browser::instances::{BrowserRegistry, InstanceRequest};
use typecrate_harness::tools::browser::stub::{StubHandle, StubLauncher};
use typecrate_harness::tools::browser::{
    DOWNLOAD_FILENAME_MAX_BYTES, DOWNLOAD_URL_MAX_BYTES, DownloadAttempt, DownloadAttemptState,
    MAX_DOWNLOAD_REPORTS, OperationEvents,
};
use typecrate_harness::tools::ssrf::Resolver;
use typecrate_harness::tools::surface::SurfaceRouter;
use typecrate_harness::tools::{catalogue, user_click};

fn registry() -> (Arc<StubLauncher>, BrowserRegistry<StubLauncher>) {
    let launcher = Arc::new(StubLauncher::default());
    let registry = BrowserRegistry::new_legacy(
        Arc::clone(&launcher),
        GatePosture {
            allow_private_hosts: false,
            allowed_hosts: vec!["example.com".to_string()],
            resolver: Resolver::unavailable(),
        },
        4,
    );
    (launcher, registry)
}

fn last_handle(launcher: &StubLauncher) -> Arc<StubHandle> {
    Arc::clone(
        &launcher
            .last_handle
            .lock()
            .expect("last handle")
            .clone()
            .expect("a handle"),
    )
}

async fn click(registry: &BrowserRegistry<StubLauncher>) -> Result<Value, String> {
    user_click::click(
        registry,
        &json!({"browserId":"browser-1","selector":"#download"}),
        Some(&SurfaceRouter::new()),
        &CancellationToken::new(),
    )
    .await
}

#[test]
fn attempt_collection_deduplicates_and_enforces_the_existing_event_bound() {
    let mut events = OperationEvents::default();
    for index in 0..(MAX_DOWNLOAD_REPORTS + 4) {
        events.record_download_attempt(DownloadAttempt::new(
            format!("guid-{index}"),
            format!(
                "https://user:password@example.com/files/report-{index}.txt?token=secret-{index}#fragment-{index}"
            ),
            "../../server-name.txt",
        ));
    }
    // A repeated begin is not a second attempt and cannot replace the first observation.
    events.record_download_attempt(DownloadAttempt::new(
        "guid-0",
        "https://example.com/replacement.txt",
        "replacement.txt",
    ));

    assert_eq!(events.download_attempts.len(), MAX_DOWNLOAD_REPORTS);
    let observed: Vec<(String, Option<String>)> = events
        .download_attempts
        .iter()
        .map(|attempt| (attempt.url.clone(), attempt.suggested_filename.clone()))
        .collect();
    let expected: Vec<(String, Option<String>)> = (0..MAX_DOWNLOAD_REPORTS)
        .map(|index| {
            (
                format!("https://example.com/files/report-{index}.txt"),
                Some("server-name.txt".to_string()),
            )
        })
        .collect();
    assert_eq!(observed, expected);
}

#[test]
fn attempt_metadata_is_redacted_sanitized_and_byte_bounded() {
    let attempt = DownloadAttempt::new(
        "correlation-guid-must-not-leak",
        format!(
            "https://user:password@example.com:8443/{}?token=query-secret#fragment-secret",
            "é".repeat(DOWNLOAD_URL_MAX_BYTES)
        ),
        "../../server-name.txt",
    );
    assert_eq!(attempt.state, DownloadAttemptState::Denied);
    assert!(attempt.denied);
    assert_eq!(attempt.url.len(), DOWNLOAD_URL_MAX_BYTES);
    assert!(attempt.url.starts_with("https://example.com:8443/"));
    assert!(!attempt.url.contains("user:password"));
    assert!(!attempt.url.contains("query-secret"));
    assert!(!attempt.url.contains("fragment-secret"));
    assert_eq!(
        attempt.suggested_filename.as_deref(),
        Some("server-name.txt")
    );

    let long_name = DownloadAttempt::new(
        "long-name",
        "https://example.com/file",
        &"x".repeat(DOWNLOAD_FILENAME_MAX_BYTES + 100),
    );
    assert_eq!(
        long_name.suggested_filename.as_deref().map(str::len),
        Some(DOWNLOAD_FILENAME_MAX_BYTES)
    );

    let opaque = DownloadAttempt::new(
        "opaque",
        "data:text/plain,cookie-secret?query-secret#fragment-secret",
        "bad\nname.txt",
    );
    assert_eq!(opaque.url, "<redacted>");
    assert_eq!(opaque.suggested_filename.as_deref(), Some("bad_name.txt"));
}

#[tokio::test]
async fn public_receipt_projects_only_attempt_metadata_and_clears_next_operation() {
    let (launcher, registry) = registry();
    registry
        .start(InstanceRequest::default())
        .await
        .expect("start stub");
    let handle = last_handle(&launcher);
    let mut attempt = DownloadAttempt::new(
        "correlation-guid-must-not-leak",
        "https://user:password@example.com:8443/payload.txt?token=query-secret#fragment-secret",
        "../../server-name.txt",
    );
    attempt.state = DownloadAttemptState::Cancelled;
    // The public projection redacts again rather than trusting mutable stub/core fields.
    attempt.url =
        "https://user:password@example.com:8443/payload.txt?token=query-secret#fragment-secret"
            .to_string();
    attempt.suggested_filename = Some("../../server-name.txt".to_string());
    attempt.received_bytes = Some(0);
    attempt.total_bytes = Some(18);
    handle.script_operation_events(OperationEvents {
        download_attempts: vec![attempt],
        ..OperationEvents::default()
    });

    let value = click(&registry).await.expect("click receipt");
    assert_eq!(
        value["downloadAttempts"],
        json!([{
            "state": "cancelled",
            "denied": true,
            "url": "https://example.com:8443/payload.txt",
            "suggestedFilename": "server-name.txt",
            "receivedBytes": 0,
            "totalBytes": 18
        }])
    );
    let projected = value["downloadAttempts"].to_string();
    for secret in [
        "correlation-guid-must-not-leak",
        "user:password",
        "query-secret",
        "fragment-secret",
        "filePath",
    ] {
        assert!(!projected.contains(secret), "leaked {secret}: {projected}");
    }

    let next = click(&registry).await.expect("next click receipt");
    assert!(next.get("downloadAttempts").is_none());
}

#[test]
fn catalogue_states_denial_observability_limit_and_frame_diagnostics() {
    let browser = catalogue::find("browser").expect("browser catalogue row");
    let click = catalogue::find("userClick").expect("click catalogue row");
    let browser_schema: Value =
        serde_json::from_str(browser.parameters_json).expect("browser schema JSON");
    let click_schema: Value =
        serde_json::from_str(click.parameters_json).expect("click schema JSON");
    assert_eq!(browser_schema["additionalProperties"], json!(false));
    assert_eq!(click_schema["additionalProperties"], json!(false));
    let screenshot = catalogue::find("screenshot").expect("screenshot catalogue row");
    assert!(
        screenshot
            .description
            .contains("redacted frame URL and direct-navigation guidance")
    );
    for phrase in [
        "Browser click downloads remain denied",
        "no bytes are saved automatically",
        "only when Chromium actually reports an attempt",
        "explicit public-URL `download` tool",
        "same-origin only",
        "redacted frame URL",
        "OOPIF interaction is not supported",
    ] {
        let haystack = if phrase == "only when Chromium actually reports an attempt" {
            click.description
        } else {
            browser.description
        };
        assert!(
            haystack.contains(phrase),
            "missing catalogue phrase: {phrase}"
        );
    }
}
