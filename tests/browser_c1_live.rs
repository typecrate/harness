//! Opt-in real-Chromium C1 evidence. Run with HARNESS_LIVE_BROWSER=1 and an absolute Chrome
//! executable; the default Rust suite remains browser-free.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use typecrate_harness::config::BrowserOptions;
use typecrate_harness::tools::browser::capture::ViewportSpec;
use typecrate_harness::tools::browser::chromium::ChromiumInstanceLauncher;
use typecrate_harness::tools::browser::gate::GatePosture;
use typecrate_harness::tools::browser::instances::{BrowserRegistry, InstanceRequest};
use typecrate_harness::tools::browser::snapshot::{SnapshotMode, SnapshotSpec};
use typecrate_harness::tools::browser::{
    InstanceHandle, NavigationOptions, PageSource, PopupOpened, PopupPosture, WaitUntil,
};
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

fn posture() -> GatePosture {
    GatePosture {
        allow_private_hosts: true,
        allowed_hosts: Vec::new(),
        resolver: Resolver::unavailable(),
    }
}

fn registry(options: BrowserOptions) -> BrowserRegistry<ChromiumInstanceLauncher> {
    BrowserRegistry::new_legacy(
        Arc::new(ChromiumInstanceLauncher::new(options)),
        posture(),
        4,
    )
}

async fn start_blank(
    options: BrowserOptions,
    popup: PopupPosture,
) -> BrowserRegistry<ChromiumInstanceLauncher> {
    let registry = registry(options);
    registry
        .start_with_popup_posture(InstanceRequest::default(), popup)
        .await
        .expect("blank start");
    registry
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

async fn respond(mut socket: tokio::net::TcpStream, body: &str) {
    let header = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let _ = socket.write_all(header.as_bytes()).await;
    let _ = socket.write_all(body.as_bytes()).await;
}

/// Loopback-only fixture server for delayed networkidle and cancellation evidence.
async fn serve() -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("loopback listener");
    let address = listener.local_addr().expect("listener address");
    let server = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            tokio::spawn(async move {
                let mut buffer = [0_u8; 4096];
                let Ok(read) = socket.read(&mut buffer).await else {
                    return;
                };
                let request = String::from_utf8_lossy(&buffer[..read]);
                let path = request
                    .split_whitespace()
                    .nth(1)
                    .unwrap_or("/quiet.html")
                    .split('?')
                    .next()
                    .unwrap_or("/quiet.html")
                    .to_string();
                match path.as_str() {
                    "/network.html" => {
                        respond(
                            socket,
                            r#"<!doctype html><pre id="late">pending</pre><script>
window.addEventListener('load', () => setTimeout(() => {
  fetch('/late').then(() => { document.querySelector('#late').textContent = 'done'; });
}, 200));
</script>"#,
                        )
                        .await;
                    }
                    "/late" => {
                        tokio::time::sleep(Duration::from_millis(300)).await;
                        respond(socket, "late").await;
                    }
                    "/slow" => {
                        tokio::time::sleep(Duration::from_millis(3_000)).await;
                        respond(socket, "<p>slow</p>").await;
                    }
                    "/popup.html" => respond(socket, "<p id=\"popup\">Popup</p>").await,
                    _ => respond(socket, "<p>quiet</p>").await,
                }
            });
        }
    });
    (format!("http://{address}"), server)
}

fn geometry_html() -> String {
    r#"<!doctype html><pre id="geometry"></pre><script>
document.querySelector('#geometry').textContent =
  `${window.innerWidth}x${window.innerHeight}@${window.devicePixelRatio}`;
</script>"#
        .to_string()
}

fn popup_html(url: &str) -> PageSource {
    PageSource::Html {
        html: format!("<script>window.open({url:?}, '_blank');</script>"),
        base_url: None,
    }
}

#[tokio::test]
#[ignore = "requires Chromium; opt in with HARNESS_LIVE_BROWSER=1"]
async fn html_start_navigate_and_open_page_inherit_exact_viewport() {
    let Some(options) = options() else { return };
    let registry = registry(options);
    let initial = ViewportSpec {
        width: 900,
        height: 700,
        device_scale_factor: 1.5,
    };
    registry
        .start(InstanceRequest {
            html: Some((geometry_html(), None)),
            viewport: initial,
            timeout_ms: 10_000,
            ..InstanceRequest::default()
        })
        .await
        .expect("HTML start");
    let primary = registry.page("browser-1", "page-1").await.expect("primary");
    assert_eq!(text(primary.as_ref(), "#geometry").await, "900x700@1.5");

    let resized = ViewportSpec {
        width: 800,
        height: 600,
        device_scale_factor: 2.0,
    };
    registry
        .resize_action_with_timeout("browser-1", None, resized, 5_000)
        .await
        .expect("live resize");
    registry
        .navigate(
            "browser-1",
            InstanceRequest {
                html: Some((geometry_html(), None)),
                timeout_ms: 10_000,
                ..InstanceRequest::default()
            },
        )
        .await
        .expect("HTML replacement navigation");
    assert_eq!(text(primary.as_ref(), "#geometry").await, "800x600@2");

    let opened = registry
        .open_page(
            "browser-1",
            PageSource::Html {
                html: geometry_html(),
                base_url: None,
            },
            5_000,
        )
        .await
        .expect("HTML openPage");
    assert_eq!(opened.id, "page-2");
    let second = registry.page("browser-1", "page-2").await.expect("second");
    assert_eq!(text(second.as_ref(), "#geometry").await, "800x600@2");
    registry.dispose().await;
}

#[tokio::test]
#[ignore = "requires Chromium; opt in with HARNESS_LIVE_BROWSER=1"]
async fn networkidle_observes_late_requests_and_the_initial_quiet_window() {
    let Some(options) = options() else { return };
    let (base, server) = serve().await;
    let registry = start_blank(options, PopupPosture::Close).await;
    let navigation = NavigationOptions {
        wait_until: WaitUntil::NetworkIdle,
        delay_ms: 0,
        dialog: Default::default(),
    };

    let started = tokio::time::Instant::now();
    registry
        .navigate_with_options(
            "browser-1",
            InstanceRequest {
                url: Some(format!("{base}/network.html")),
                timeout_ms: 10_000,
                ..InstanceRequest::default()
            },
            navigation.clone(),
        )
        .await
        .expect("late-request networkidle");
    let late_elapsed = started.elapsed();
    assert!(
        late_elapsed >= Duration::from_millis(900),
        "late elapsed: {late_elapsed:?}"
    );
    let primary = registry.page("browser-1", "page-1").await.expect("primary");
    assert_eq!(text(primary.as_ref(), "#late").await, "done");

    // A second navigation proves per-navigation pumps do not accumulate or retain stale activity.
    let started = tokio::time::Instant::now();
    registry
        .navigate_with_options(
            "browser-1",
            InstanceRequest {
                url: Some(format!("{base}/quiet.html")),
                timeout_ms: 10_000,
                ..InstanceRequest::default()
            },
            navigation,
        )
        .await
        .expect("zero-request networkidle");
    let quiet_elapsed = started.elapsed();
    assert!(
        quiet_elapsed >= Duration::from_millis(450),
        "quiet elapsed: {quiet_elapsed:?}"
    );
    registry.dispose().await;
    server.abort();
}

#[tokio::test]
#[ignore = "requires Chromium; opt in with HARNESS_LIVE_BROWSER=1"]
async fn popups_during_open_page_and_html_navigation_follow_existing_posture() {
    let Some(options) = options() else { return };
    let (base, server) = serve().await;
    let popup_url = format!("{base}/popup.html");

    let kept = start_blank(options.clone(), PopupPosture::Keep).await;
    kept.open_page("browser-1", popup_html(&popup_url), 5_000)
        .await
        .expect("openPage with unrelated popup");
    for _ in 0..100 {
        if kept.pages("browser-1").await.expect("pages").len() == 3 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let pages = kept.pages("browser-1").await.expect("kept pages");
    assert_eq!(pages.len(), 3);
    assert_eq!(pages[1].id, "page-2");
    assert_eq!(pages[2].id, "page-3");
    assert_eq!(
        kept.popup_opened("browser-1").await.expect("opened"),
        vec![PopupOpened::new("page-3", popup_url.clone())]
    );

    // The same unrelated popup during a direct HTML replacement is adopted, not hidden by the
    // internal fresh-target suppression marker.
    kept.navigate_page(
        "browser-1",
        "page-1",
        InstanceRequest {
            html: Some((
                format!("<script>window.open({popup_url:?}, '_blank');</script>"),
                None,
            )),
            timeout_ms: 10_000,
            ..InstanceRequest::default()
        },
    )
    .await
    .expect("HTML navigation with popup");
    for _ in 0..100 {
        if kept.pages("browser-1").await.expect("pages").len() == 4 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(kept.pages("browser-1").await.expect("pages").len(), 4);
    assert!(
        kept.popup_opened("browser-1")
            .await
            .expect("opened after HTML")
            .iter()
            .any(|popup| popup.page_id == "page-4" && popup.url == popup_url)
    );
    kept.dispose().await;

    let closed = start_blank(options, PopupPosture::Close).await;
    closed
        .open_page("browser-1", popup_html(&popup_url), 5_000)
        .await
        .expect("openPage with closed popup");
    let second = closed.page("browser-1", "page-2").await.expect("openPage");
    for _ in 0..100 {
        if !second.operation_events().popup_closed.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(closed.pages("browser-1").await.expect("pages").len(), 2);
    assert_eq!(
        second.operation_events().popup_closed,
        vec![popup_url.clone()]
    );
    closed.dispose().await;
    server.abort();
}

#[tokio::test]
#[ignore = "requires Chromium; opt in with HARNESS_LIVE_BROWSER=1"]
async fn open_page_deadline_closes_the_partial_cdp_target_and_frees_its_slot() {
    let Some(options) = options() else { return };
    let (base, server) = serve().await;
    let registry = start_blank(options, PopupPosture::Close).await;
    let error = registry
        .open_page("browser-1", PageSource::Url(format!("{base}/slow")), 1_000)
        .await
        .expect_err("slow navigation deadline");
    assert!(error.to_string().contains("1000 ms"), "{error}");
    for _ in 0..100 {
        if registry.pages("browser-1").await.expect("pages").len() == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(registry.pages("browser-1").await.expect("pages").len(), 1);

    let opened = registry
        .open_page(
            "browser-1",
            PageSource::Html {
                html: String::new(),
                base_url: None,
            },
            5_000,
        )
        .await
        .expect("slot reusable after cancellation");
    assert_eq!(opened.id, "page-3");
    registry.dispose().await;
    server.abort();
}
