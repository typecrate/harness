//! Opt-in real-Chromium regression for the public `doubleClick` door.
//!
//! Run with `HARNESS_LIVE_BROWSER=1 HARNESS_BROWSER_EXECUTABLE=/path/to/chromium`
//! (or `HARNESS_BROWSER_ENDPOINT`) and select this ignored test explicitly.

use std::path::PathBuf;
use std::sync::Arc;

use typecrate_harness::config::BrowserOptions;
use typecrate_harness::tools::browser::chromium::ChromiumInstanceLauncher;
use typecrate_harness::tools::browser::gate::GatePosture;
use typecrate_harness::tools::browser::instances::{BrowserRegistry, ClickSpec, InstanceRequest};
use typecrate_harness::tools::browser::snapshot::{SnapshotMode, SnapshotSpec};
use typecrate_harness::tools::browser::{MouseButton, PopupPosture};
use typecrate_harness::tools::ssrf::Resolver;

fn detect_chromium() -> Option<PathBuf> {
    for candidate in ["chromium", "chromium-browser", "google-chrome", "chrome"] {
        if let Ok(output) = std::process::Command::new(candidate)
            .arg("--version")
            .output()
            && output.status.success()
        {
            return Some(PathBuf::from(candidate));
        }
    }
    None
}

fn live_options() -> BrowserOptions {
    // Selecting an ignored test without the explicit opt-in must not silently pass.
    assert!(
        matches!(std::env::var("HARNESS_LIVE_BROWSER").as_deref(), Ok("1")),
        "HARNESS_LIVE_BROWSER=1 is required for the live double-click probe"
    );
    let endpoint = std::env::var("HARNESS_BROWSER_ENDPOINT")
        .ok()
        .filter(|value| !value.trim().is_empty());
    let executable = std::env::var("HARNESS_BROWSER_EXECUTABLE")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .or_else(|| detect_chromium().map(|path| path.to_string_lossy().into_owned()));
    if endpoint.is_none() && executable.is_none() {
        panic!("HARNESS_LIVE_BROWSER=1 requires Chromium or an endpoint");
    }
    BrowserOptions {
        endpoint,
        executable,
        headless: true,
        no_sandbox: true,
        allow_private_hosts: false,
        allowed_hosts: Vec::new(),
        max_bytes: 0,
        max_tiles: 4,
        timeout_ms: 30_000,
        max_concurrency: 2,
        max_instances: 4,
    }
}

fn fixture() -> PathBuf {
    std::fs::canonicalize(
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/browser/double-click.html"),
    )
    .expect("double-click browser fixture")
}

#[tokio::test]
#[ignore = "requires Chromium; opt in with HARNESS_LIVE_BROWSER=1"]
async fn public_double_click_emits_the_normal_browser_ledger() {
    let registry = BrowserRegistry::new_legacy(
        Arc::new(ChromiumInstanceLauncher::new(live_options())),
        GatePosture {
            allow_private_hosts: true,
            allowed_hosts: Vec::new(),
            resolver: Resolver::unavailable(),
        },
        4,
    );
    let mut input = InstanceRequest::default();
    input.file = Some(fixture());
    input.timeout_ms = 10_000;
    registry
        .start_with_popup_posture(input, PopupPosture::Keep)
        .await
        .expect("live double-click start");

    // The public door maps doubleClick=true to the core's clickCount=2 request.
    registry
        .click(
            "browser-1",
            &ClickSpec {
                selector: "#double-click-target".to_string(),
                button: MouseButton::Left,
                double_click: true,
                modifiers: Default::default(),
                timeout_ms: 5_000,
            },
        )
        .await
        .expect("live public double click");

    let snapshot = registry
        .snapshot(
            "browser-1",
            &SnapshotSpec {
                selector: Some("#double-click-ledger".to_string()),
                mode: SnapshotMode::Text,
                max_bytes: 100_000,
                offset: 0,
            },
        )
        .await
        .expect("double-click ledger snapshot");
    let ledger: serde_json::Value = serde_json::from_str(&snapshot.content).expect("ledger JSON");
    registry.kill("browser-1").await.expect("kill browser");

    // Chromium's normal two-click sequence has two click events and a final dblclick;
    // every mouseup/click/dblclick has no button held down.
    assert_eq!(
        ledger,
        serde_json::json!({
            "clickCount": 2,
            "events": [
                {"type": "mousedown", "detail": 1, "buttons": 1, "isTrusted": true},
                {"type": "mouseup", "detail": 1, "buttons": 0, "isTrusted": true},
                {"type": "click", "detail": 1, "buttons": 0, "isTrusted": true},
                {"type": "mousedown", "detail": 2, "buttons": 1, "isTrusted": true},
                {"type": "mouseup", "detail": 2, "buttons": 0, "isTrusted": true},
                {"type": "click", "detail": 2, "buttons": 0, "isTrusted": true},
                {"type": "dblclick", "detail": 2, "buttons": 0, "isTrusted": true}
            ]
        })
    );
}
