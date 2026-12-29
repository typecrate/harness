//! Opt-in real-Chromium proof for T3 dialog and navigation lifecycle plumbing.
//! Run with `HARNESS_LIVE_BROWSER=1 HARNESS_BROWSER_EXECUTABLE=/absolute/chrome cargo test
//! --test browser_dialog_navigation_live -- --ignored`.

use std::path::PathBuf;

use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use typecrate_harness::config::BrowserOptions;
use typecrate_harness::tools::browser::capture::{PageSource, ViewportSpec, file_url_of};
use typecrate_harness::tools::browser::chromium::ChromiumInstanceLauncher;
use typecrate_harness::tools::browser::keyboard::{KeySpec, TypeTextSpec};
use typecrate_harness::tools::browser::snapshot::{SnapshotMode, SnapshotSpec};
use typecrate_harness::tools::browser::upload::FileInputSpec;
use typecrate_harness::tools::browser::{
    DialogPolicy, InstanceHandle, InstanceLauncher, LaunchSpec, MouseButton, NavigationOptions,
    WaitUntil,
};

fn fixture(name: &str) -> PathBuf {
    std::fs::canonicalize(
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/browser")
            .join(name),
    )
    .expect("browser dialog fixture")
}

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

fn live_options() -> Option<BrowserOptions> {
    if std::env::var("HARNESS_LIVE_BROWSER").as_deref() != Ok("1") {
        return None;
    }
    let endpoint = std::env::var("HARNESS_BROWSER_ENDPOINT")
        .ok()
        .filter(|value| !value.trim().is_empty());
    let executable = std::env::var("HARNESS_BROWSER_EXECUTABLE")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .or_else(|| detect_chromium().map(|path| path.to_string_lossy().into_owned()))
        .or_else(|| {
            let full = "/home/erosire/.cache/ms-playwright/chromium-1255/chrome-linux64/chrome";
            std::path::Path::new(full)
                .is_file()
                .then(|| full.to_owned())
        });
    if endpoint.is_none() && executable.is_none() {
        panic!("HARNESS_LIVE_BROWSER=1 requires Chromium or an endpoint");
    }
    Some(BrowserOptions {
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
    })
}

async fn blank(options: BrowserOptions) -> Box<dyn InstanceHandle> {
    ChromiumInstanceLauncher::new(options)
        .launch(&LaunchSpec {
            url: None,
            viewport: ViewportSpec {
                width: 800,
                height: 600,
                device_scale_factor: 1.0,
            },
            timeout_ms: 10_000,
        })
        .await
        .expect("blank live browser")
}

async fn text(handle: &dyn InstanceHandle, selector: &str) -> String {
    handle
        .snapshot(&SnapshotSpec {
            selector: Some(selector.to_owned()),
            mode: SnapshotMode::Text,
            max_bytes: 100_000,
            offset: 0,
        })
        .await
        .unwrap_or_else(|error| panic!("text snapshot {selector}: {error}"))
        .content
}

async fn serve_start_document() -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("start document listener");
    let address = format!(
        "http://{}",
        listener.local_addr().expect("listener address")
    );
    let body = std::fs::read_to_string(fixture("dialog-navigation-start.html"))
        .expect("start dialog document");
    let server = tokio::spawn(async move {
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        );
        for _ in 0..8 {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let mut request = [0_u8; 2048];
            let _ = socket.read(&mut request).await;
            if socket.write_all(response.as_bytes()).await.is_err() {
                break;
            }
        }
    });
    (address, server)
}

#[tokio::test]
#[ignore = "requires Chromium; opt in with HARNESS_LIVE_BROWSER=1"]
async fn live_start_installs_dialog_policy_before_initial_navigation() {
    let Some(mut options) = live_options() else {
        return;
    };
    options.allow_private_hosts = true;
    let (url, server) = serve_start_document().await;
    let launcher = ChromiumInstanceLauncher::new(options.clone());
    let spec = LaunchSpec {
        url: Some(format!("{url}/start.html")),
        viewport: ViewportSpec::default(),
        timeout_ms: 10_000,
    };
    let accepted = launcher
        .launch_with_options(
            &spec,
            &NavigationOptions {
                dialog: DialogPolicy::Accept,
                ..NavigationOptions::default()
            },
        )
        .await
        .expect("accepted initial navigation");
    assert_eq!(accepted.title().await.expect("title"), "start-accepted");
    let events = accepted.operation_events();
    assert!(
        events.dialog_accepted.iter().any(|record| {
            record.r#type == "confirm" && record.responded_with.as_deref() == Some("accept")
        }),
        "accepted start dialog receipt: {events:?}"
    );
    accepted.close_instance().await;

    let dismissed = launcher.launch(&spec).await.expect("default start");
    assert_eq!(dismissed.title().await.expect("title"), "start-dismissed");
    assert!(
        dismissed
            .operation_events()
            .dialog_dismissed
            .iter()
            .any(|record| record.r#type == "confirm"),
        "default start still dismisses"
    );
    dismissed.close_instance().await;
    server.abort();
}

#[tokio::test]
#[ignore = "requires Chromium; opt in with HARNESS_LIVE_BROWSER=1"]
async fn live_key_attach_and_beforeunload_dialog_policies() {
    let Some(options) = live_options() else {
        return;
    };
    let handle = blank(options.clone()).await;
    handle
        .navigate_source(&PageSource::File(fixture("dialog-navigation.html")), 10_000)
        .await
        .expect("dialog key fixture");

    handle
        .type_into_with_dialog(
            "#selected",
            "A",
            5_000,
            DialogPolicy::Prompt("selected-response".to_owned()),
        )
        .await
        .expect("selector typing dialog");
    handle
        .click("#focused", MouseButton::Left, 1, 5_000)
        .await
        .expect("focus field");
    handle
        .type_text_with_dialog(
            &TypeTextSpec {
                selector: None,
                text: "B".to_owned(),
            },
            5_000,
            DialogPolicy::Accept,
        )
        .await
        .expect("focused typing dialog");
    handle
        .press_key_with_dialog(
            &KeySpec::parse("Enter").expect("Enter"),
            5_000,
            DialogPolicy::Accept,
        )
        .await
        .expect("key dialog");
    handle
        .attach_file_with_dialog(
            &FileInputSpec {
                selector: "#upload".to_owned(),
                path: fixture("upload-payload.txt"),
            },
            5_000,
            DialogPolicy::Accept,
        )
        .await
        .expect("attachment dialog");

    let results: serde_json::Value =
        serde_json::from_str(&text(handle.as_ref(), "#results").await).expect("dialog results");
    assert_eq!(
        results,
        json!({"selected":true,"focused":true,"key":true,"attach":true,"files":1})
    );

    let dismissed_navigation = handle
        .navigate_source_with_options(
            &PageSource::File(fixture("dialog-navigation-target.html")),
            1_000,
            &NavigationOptions::default(),
        )
        .await;
    assert!(
        dismissed_navigation.is_ok(),
        "dismissed beforeunload must preserve the current page: {dismissed_navigation:?}; events: {:?}",
        handle.operation_events()
    );
    assert_eq!(
        handle.url().await.expect("current URL"),
        file_url_of(&fixture("dialog-navigation.html"))
    );
    assert!(
        handle
            .operation_events()
            .dialog_dismissed
            .iter()
            .any(|record| { record.r#type == "beforeunload" }),
        "default beforeunload dismissal receipt"
    );

    handle.close_instance().await;
    let handle = blank(options).await;
    handle
        .navigate_source(&PageSource::File(fixture("dialog-navigation.html")), 10_000)
        .await
        .expect("fresh beforeunload fixture");
    handle
        .click("#focused", MouseButton::Left, 1, 5_000)
        .await
        .expect("activate beforeunload page");
    handle
        .navigate_source_with_options(
            &PageSource::File(fixture("dialog-navigation-target.html")),
            10_000,
            &NavigationOptions {
                dialog: DialogPolicy::Accept,
                ..NavigationOptions::default()
            },
        )
        .await
        .unwrap_or_else(|error| {
            panic!(
                "accepted beforeunload navigation: {error}; events: {:?}",
                handle.operation_events()
            )
        });
    assert_eq!(handle.title().await.expect("target title"), "Dialog target");
    assert!(
        handle
            .operation_events()
            .dialog_accepted
            .iter()
            .any(|record| {
                record.r#type == "beforeunload"
                    && record.responded_with.as_deref() == Some("accept")
            }),
        "beforeunload receipt: {:?}",
        handle.operation_events()
    );
    handle.close_instance().await;
}

#[tokio::test]
#[ignore = "requires Chromium; opt in with HARNESS_LIVE_BROWSER=1"]
async fn live_lifecycle_and_delay_cover_file_and_html_sources() {
    let Some(options) = live_options() else {
        return;
    };
    for wait_until in [WaitUntil::DomContentLoaded, WaitUntil::NetworkIdle] {
        let handle = blank(options.clone()).await;
        handle
            .navigate_source_with_options(
                &PageSource::File(fixture("dialog-lifecycle.html")),
                10_000,
                &NavigationOptions {
                    wait_until,
                    delay_ms: 150,
                    dialog: DialogPolicy::Dismiss,
                },
            )
            .await
            .expect("file lifecycle and delay");
        assert_eq!(text(handle.as_ref(), "#state").await, "settled");
        handle.close_instance().await;
    }

    let handle = blank(options).await;
    let html = std::fs::read_to_string(fixture("dialog-lifecycle.html")).expect("lifecycle HTML");
    handle
        .navigate_source_with_options(
            &PageSource::Html {
                html,
                base_url: Some(file_url_of(&fixture("dialog-lifecycle.html"))),
            },
            10_000,
            &NavigationOptions {
                wait_until: WaitUntil::Load,
                delay_ms: 150,
                dialog: DialogPolicy::Dismiss,
            },
        )
        .await
        .expect("HTML settlement and delay");
    assert_eq!(text(handle.as_ref(), "#state").await, "settled");
    handle.close_instance().await;
}
