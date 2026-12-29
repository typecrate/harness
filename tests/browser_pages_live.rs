//! Opt-in Chromium coverage for S5/S6. These tests are ignored unless explicitly selected with
//! `HARNESS_LIVE_BROWSER=1`; the default suite remains browser-free.

use std::path::PathBuf;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};

use typecrate_harness::config::BrowserOptions;
use typecrate_harness::tools::browser::capture::ViewportSpec;
use typecrate_harness::tools::browser::chromium::ChromiumInstanceLauncher;
use typecrate_harness::tools::browser::gate::GatePosture;
use typecrate_harness::tools::browser::instances::{BrowserRegistry, InstanceRequest};
use typecrate_harness::tools::browser::snapshot::{SnapshotMode, SnapshotSpec};
use typecrate_harness::tools::browser::{InstanceHandle, PageSource, PopupOpened, PopupPosture};
use typecrate_harness::tools::ssrf::Resolver;

fn options() -> Option<BrowserOptions> {
    let endpoint = std::env::var("HARNESS_BROWSER_ENDPOINT").ok();
    let executable = std::env::var("HARNESS_BROWSER_EXECUTABLE")
        .ok()
        .or_else(|| {
            ["chromium", "chromium-browser", "google-chrome", "chrome"]
                .into_iter()
                .find(|candidate| {
                    std::process::Command::new(candidate)
                        .arg("--version")
                        .output()
                        .map(|output| output.status.success())
                        .unwrap_or(false)
                })
                .map(PathBuf::from)
                .map(|path| path.to_string_lossy().into_owned())
        });
    if endpoint.is_none() && executable.is_none() {
        return None;
    }
    Some(BrowserOptions {
        endpoint,
        executable,
        headless: true,
        no_sandbox: true,
        allow_private_hosts: true,
        allowed_hosts: Vec::new(),
        max_bytes: 0,
        max_tiles: 4,
        timeout_ms: 30_000,
        max_concurrency: 2,
        max_instances: 4,
    })
}

fn fixture(name: &str) -> PathBuf {
    std::fs::canonicalize(
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/browser")
            .join(name),
    )
    .expect("browser page fixture")
}

fn posture() -> GatePosture {
    GatePosture {
        allow_private_hosts: true,
        allowed_hosts: Vec::new(),
        resolver: Resolver::unavailable(),
    }
}

async fn start(
    options: BrowserOptions,
    fixture_name: &str,
    popup: PopupPosture,
) -> BrowserRegistry<ChromiumInstanceLauncher> {
    let registry = BrowserRegistry::new_legacy(
        std::sync::Arc::new(ChromiumInstanceLauncher::new(options)),
        posture(),
        4,
    );
    let mut input = InstanceRequest::default();
    input.file = Some(fixture(fixture_name));
    input.timeout_ms = 10_000;
    registry
        .start_with_popup_posture(input, popup)
        .await
        .expect("live start");
    registry
}

async fn start_url(
    options: BrowserOptions,
    url: String,
    popup: PopupPosture,
) -> BrowserRegistry<ChromiumInstanceLauncher> {
    let registry = BrowserRegistry::new_legacy(
        std::sync::Arc::new(ChromiumInstanceLauncher::new(options)),
        posture(),
        4,
    );
    let mut input = InstanceRequest::default();
    input.url = Some(url);
    input.timeout_ms = 10_000;
    registry
        .start_with_popup_posture(input, popup)
        .await
        .expect("live URL start");
    registry
}

/// Serve the same fixtures over loopback HTTP so the shared-auth assertion exercises real
/// cookies rather than Chromium's file-cookie special cases.
async fn serve_fixtures() -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("loopback listener");
    let address = listener.local_addr().expect("listener address");
    let root = fixture("");
    let server = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let root = root.clone();
            tokio::spawn(async move {
                let mut buffer = [0_u8; 4096];
                let Ok(read) = socket.read(&mut buffer).await else {
                    return;
                };
                let request = String::from_utf8_lossy(&buffer[..read]);
                let path = request
                    .split_whitespace()
                    .nth(1)
                    .unwrap_or("/pages-start.html")
                    .trim_start_matches('/');
                let path = path.split('?').next().unwrap_or(path);
                if path.contains("..") {
                    return;
                }
                let Ok(body) = tokio::fs::read(root.join(path)).await else {
                    return;
                };
                let header = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = socket.write_all(header.as_bytes()).await;
                let _ = socket.write_all(&body).await;
            });
        }
    });
    (format!("http://{address}"), server)
}

async fn text(handle: &dyn InstanceHandle, selector: &str) -> String {
    handle
        .snapshot(&SnapshotSpec {
            selector: Some(selector.to_string()),
            mode: SnapshotMode::Text,
            max_bytes: 100_000,
            offset: 0,
        })
        .await
        .expect("snapshot")
        .content
}

#[tokio::test]
#[ignore = "requires Chromium; opt in with HARNESS_LIVE_BROWSER=1"]
async fn kept_blank_pages_share_context_and_page_kill_promotes() {
    let Some(options) = options() else { return };
    let (base, server) = serve_fixtures().await;
    let registry = start_url(
        options,
        format!("{base}/pages-start.html"),
        PopupPosture::Keep,
    )
    .await;
    for _ in 0..50 {
        if registry.pages("browser-1").await.expect("pages").len() == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let pages = registry.pages("browser-1").await.expect("pages");
    assert_eq!(pages.len(), 2);
    assert_eq!(pages[0].id, "page-1");
    assert!(pages[0].primary);
    assert_eq!(pages[1].id, "page-2");
    assert_eq!(
        registry
            .popup_opened("browser-1")
            .await
            .expect("opened receipts"),
        vec![PopupOpened::new(
            "page-2",
            format!("{base}/pages-popup.html")
        )]
    );
    let popup = registry.page("browser-1", "page-2").await.expect("popup");
    assert_eq!(text(popup.as_ref(), "#payment").await, "Payment");
    assert!(
        text(popup.as_ref(), "#cookie")
            .await
            .contains("shared_auth=yes")
    );

    let promoted = registry
        .kill_page("browser-1", "page-1")
        .await
        .expect("kill primary");
    assert_eq!(promoted.primary_page_id.as_deref(), Some("page-2"));
    assert!(registry.page("browser-1", "page-1").await.is_err());
    let last = registry
        .kill_page("browser-1", "page-2")
        .await
        .expect("kill last");
    assert!(last.instance_closed);
    assert!(registry.list().await.is_empty());
    server.abort();
}

#[tokio::test]
#[ignore = "requires Chromium; opt in with HARNESS_LIVE_BROWSER=1"]
async fn default_popup_still_closes_and_history_resize_stay_live() {
    let Some(options) = options() else { return };
    let registry = start(options.clone(), "pages-start.html", PopupPosture::Close).await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(registry.pages("browser-1").await.expect("pages").len(), 1);
    assert!(registry.list().await.iter().any(|summary| {
        summary
            .popup_closed
            .iter()
            .any(|url| url.ends_with("pages-popup.html"))
    }));
    registry.dispose().await;

    let registry = start(options.clone(), "history-a.html", PopupPosture::Close).await;
    let mut next = InstanceRequest::default();
    next.file = Some(fixture("history-b.html"));
    next.timeout_ms = 10_000;
    registry.navigate("browser-1", next).await.expect("next");
    assert!(
        registry
            .back("browser-1")
            .await
            .expect("back")
            .page
            .url
            .ends_with("history-a.html")
    );
    assert!(
        registry
            .forward("browser-1")
            .await
            .expect("forward")
            .page
            .url
            .ends_with("history-b.html")
    );
    assert!(
        registry
            .reload("browser-1")
            .await
            .expect("reload")
            .page
            .url
            .ends_with("history-b.html")
    );
    registry.dispose().await;

    let registry = start(options, "responsive.html", PopupPosture::Close).await;
    let resized = registry
        .resize(
            "browser-1",
            ViewportSpec {
                width: 700,
                height: 500,
                device_scale_factor: 2.0,
            },
        )
        .await
        .expect("resize");
    assert_eq!(resized.viewport.width, 700);
    assert_eq!(resized.viewport.device_scale_factor, 2.0);
    assert_eq!(
        registry
            .current_viewport("browser-1")
            .await
            .expect("viewport")
            .width,
        700
    );
    let primary = registry.page("browser-1", "page-1").await.expect("primary");
    let mut geometry = String::new();
    for _ in 0..50 {
        geometry = text(primary.as_ref(), "#geometry").await;
        if geometry.contains("700x500@2") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(geometry.contains("700x500@2"));
    assert!(geometry.contains("mobile"));
}

#[tokio::test]
#[ignore = "requires Chromium; opt in with HARNESS_LIVE_BROWSER=1"]
async fn popup_manager_survives_initial_page_kill_keep() {
    let Some(options) = options() else { return };
    let (base, server) = serve_fixtures().await;
    let registry = start_url(
        options,
        format!("{base}/pages-start.html"),
        PopupPosture::Keep,
    )
    .await;
    for _ in 0..50 {
        if registry.pages("browser-1").await.expect("pages").len() == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    registry
        .kill_page("browser-1", "page-1")
        .await
        .expect("kill initial page");

    registry
        .navigate_page(
            "browser-1",
            "page-2",
            InstanceRequest {
                url: Some(format!("{base}/pages-start.html")),
                timeout_ms: 10_000,
                ..InstanceRequest::default()
            },
        )
        .await
        .expect("popup from surviving page");
    for _ in 0..50 {
        if registry
            .popup_opened("browser-1")
            .await
            .expect("opened")
            .len()
            == 1
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(registry.pages("browser-1").await.expect("pages").len(), 2);
    let opened = registry.popup_opened("browser-1").await.expect("opened");
    assert_eq!(
        opened.len(),
        1,
        "manager stopped with initial page: {opened:?}"
    );
    assert!(opened[0].url.ends_with("pages-popup.html"));
    assert_ne!(opened[0].page_id, "page-2");
    registry.dispose().await;
    assert!(registry.list().await.is_empty());
    server.abort();
}

#[tokio::test]
#[ignore = "requires Chromium; opt in with HARNESS_LIVE_BROWSER=1"]
async fn popup_manager_survives_initial_page_kill_close() {
    let Some(options) = options() else { return };
    let (base, server) = serve_fixtures().await;
    let registry = start_url(
        options,
        format!("{base}/pages-start.html"),
        PopupPosture::Close,
    )
    .await;
    registry
        .open_page(
            "browser-1",
            PageSource::Html {
                html: String::new(),
                base_url: None,
            },
            5_000,
        )
        .await
        .expect("surviving second page");
    registry
        .kill_page("browser-1", "page-1")
        .await
        .expect("kill initial page");

    let report = registry
        .navigate_page(
            "browser-1",
            "page-2",
            InstanceRequest {
                url: Some(format!("{base}/pages-start.html")),
                timeout_ms: 10_000,
                ..InstanceRequest::default()
            },
        )
        .await
        .expect("close popup from surviving page");
    assert!(
        report
            .popup_closed
            .iter()
            .any(|url| url.ends_with("pages-popup.html")),
        "manager stopped with initial page: {report:?}"
    );
    assert_eq!(registry.pages("browser-1").await.expect("pages").len(), 1);
    registry.dispose().await;
    assert!(registry.list().await.is_empty());
    server.abort();
}
