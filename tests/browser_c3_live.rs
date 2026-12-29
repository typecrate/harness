//! Opt-in real-Chromium C3 evidence. Run with HARNESS_LIVE_BROWSER=1 and an absolute Chrome
//! executable; ordinary deterministic tests remain browser-free.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::FutureExt as _;
use futures_util::future::{BoxFuture, ready};
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use typecrate_harness::config::BrowserOptions;
use typecrate_harness::ports::BrowserHost;
use typecrate_harness::tools::browser::chromium::ChromiumInstanceLauncher;
use typecrate_harness::tools::browser::gate::GatePosture;
use typecrate_harness::tools::browser::instances::{BrowserRegistry, InstanceRequest};
use typecrate_harness::tools::browser::{
    BrowserCaptureOperation, BrowserSession, CaptureSpec, CapturedImage, DocumentSize, EngineError,
    NavigationOptions, OpenRequest, PageSource, PopupPosture, SettleRequest, ViewportSpec,
    WaitUntil,
};
use typecrate_harness::tools::screenshot;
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

fn registry(options: BrowserOptions) -> Arc<BrowserRegistry<ChromiumInstanceLauncher>> {
    Arc::new(BrowserRegistry::new_legacy(
        Arc::new(ChromiumInstanceLauncher::new(options)),
        GatePosture {
            allow_private_hosts: true,
            allowed_hosts: Vec::new(),
            resolver: Resolver::unavailable(),
        },
        4,
    ))
}

async fn start_blank(
    options: BrowserOptions,
    popup: PopupPosture,
) -> Arc<BrowserRegistry<ChromiumInstanceLauncher>> {
    let registry = registry(options);
    registry
        .start_with_popup_posture(InstanceRequest::default(), popup)
        .await
        .expect("blank start");
    registry
}

fn blank() -> PageSource {
    PageSource::Html {
        html: String::new(),
        base_url: None,
    }
}

async fn respond(mut socket: tokio::net::TcpStream, body: &str) {
    let header = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let _ = socket.write_all(header.as_bytes()).await;
    let _ = socket.write_all(body.as_bytes()).await;
}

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
                        tokio::time::sleep(Duration::from_secs(3)).await;
                        respond(socket, "<p>slow</p>").await;
                    }
                    _ => respond(socket, "<p>quiet</p>").await,
                }
            });
        }
    });
    (format!("http://{address}"), server)
}

#[tokio::test]
#[ignore = "requires Chromium; opt in with HARNESS_LIVE_BROWSER=1"]
async fn caller_drop_and_cap_failure_leave_no_internal_popup_or_page() {
    let Some(options) = options() else { return };
    let (base, server) = serve().await;
    let registry = start_blank(options, PopupPosture::Close).await;

    let pending_registry = Arc::clone(&registry);
    let pending_url = format!("{base}/slow");
    let pending = tokio::spawn(async move {
        pending_registry
            .open_page("browser-1", PageSource::Url(pending_url), 10_000)
            .await
    });
    // Let Target.createTarget publish and the slow navigation enter its network pump before drop.
    tokio::time::sleep(Duration::from_millis(20)).await;
    pending.abort();
    let _ = pending.await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(registry.pages("browser-1").await.expect("pages").len(), 1);

    registry
        .open_page("browser-1", blank(), 5_000)
        .await
        .expect("slot reusable after caller drop");
    while registry.pages("browser-1").await.expect("pages").len() < 8 {
        registry
            .open_page("browser-1", blank(), 5_000)
            .await
            .expect("fill page cap");
    }
    let before = registry.popup_opened("browser-1").await.expect("opened");
    let error = registry
        .open_page("browser-1", blank(), 5_000)
        .await
        .expect_err("cap refusal");
    assert!(error.to_string().contains("at most 8 pages"), "{error}");
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(registry.pages("browser-1").await.expect("pages").len(), 8);
    assert_eq!(
        registry.popup_opened("browser-1").await.expect("opened"),
        before
    );

    let pages = registry.pages("browser-1").await.expect("pages");
    let removable = pages.last().expect("nonprimary page").id.clone();
    registry
        .kill_page("browser-1", &removable)
        .await
        .expect("free cap slot");
    registry
        .open_page("browser-1", blank(), 5_000)
        .await
        .expect("open after cap cleanup");
    assert_eq!(registry.pages("browser-1").await.expect("pages").len(), 8);
    registry.dispose().await;
    server.abort();
}

#[tokio::test]
#[ignore = "requires Chromium; opt in with HARNESS_LIVE_BROWSER=1"]
async fn dropped_networkidle_navigation_does_not_detach_the_next_navigation() {
    let Some(options) = options() else { return };
    let (base, server) = serve().await;
    let registry = start_blank(options, PopupPosture::Close).await;
    let navigation = NavigationOptions {
        wait_until: WaitUntil::NetworkIdle,
        delay_ms: 0,
        dialog: Default::default(),
    };

    let first_registry = Arc::clone(&registry);
    let first_url = format!("{base}/network.html");
    let first_navigation = navigation.clone();
    let first = tokio::spawn(async move {
        first_registry
            .navigate_with_options(
                "browser-1",
                InstanceRequest {
                    url: Some(first_url),
                    timeout_ms: 10_000,
                    ..InstanceRequest::default()
                },
                first_navigation,
            )
            .await
    });
    tokio::time::sleep(Duration::from_millis(150)).await;
    first.abort();
    let _ = first.await;

    let next_registry = Arc::clone(&registry);
    let next_url = format!("{base}/quiet.html");
    let next = tokio::spawn(async move {
        next_registry
            .navigate_with_options(
                "browser-1",
                InstanceRequest {
                    url: Some(next_url),
                    timeout_ms: 5_000,
                    ..InstanceRequest::default()
                },
                navigation,
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(2), next)
        .await
        .expect("next navigation remained bounded")
        .expect("next task")
        .expect("next navigation");
    registry.dispose().await;
    server.abort();
}

/// Forces the band primary to fail and holds the fallback capture open, giving the live test an
/// exact adverse-ordering seam without relying on screenshot ladder timing.
struct LiveBandSession {
    inner: Arc<dyn BrowserSession>,
    fallback_started: Arc<AtomicBool>,
    fallback_release: Arc<Notify>,
}

impl LiveBandSession {
    fn new(inner: Arc<dyn BrowserSession>) -> Self {
        Self {
            inner,
            fallback_started: Arc::new(AtomicBool::new(false)),
            fallback_release: Arc::new(Notify::new()),
        }
    }
}

impl BrowserSession for LiveBandSession {
    fn capture(&self, spec: &CaptureSpec) -> BoxFuture<'_, Result<CapturedImage, EngineError>> {
        let spec = spec.clone();
        let inner = Arc::clone(&self.inner);
        let started = Arc::clone(&self.fallback_started);
        let release = Arc::clone(&self.fallback_release);
        async move {
            if spec.clip.is_some() {
                return Err(EngineError::new("forced live band primary failure"));
            }
            started.store(true, Ordering::Release);
            release.notified().await;
            inner.capture(&spec).await
        }
        .boxed()
    }

    fn settle(&self, wait: &SettleRequest) -> BoxFuture<'_, Result<(), EngineError>> {
        self.inner.settle(wait)
    }

    fn measure(&self) -> BoxFuture<'_, Result<DocumentSize, EngineError>> {
        self.inner.measure()
    }

    fn set_viewport(&self, width: u32, height: u32) -> BoxFuture<'_, Result<(), EngineError>> {
        self.inner.set_viewport(width, height)
    }

    fn current_viewport(&self) -> BoxFuture<'_, Result<ViewportSpec, EngineError>> {
        self.inner.current_viewport()
    }

    fn scroll_to(&self, x: f64, y: f64) -> BoxFuture<'_, Result<(), EngineError>> {
        self.inner.scroll_to(x, y)
    }

    fn url(&self) -> BoxFuture<'_, Result<String, EngineError>> {
        self.inner.url()
    }

    fn title(&self) -> BoxFuture<'_, Result<String, EngineError>> {
        self.inner.title()
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        self.inner.close()
    }

    fn live_capture_operation(&self) -> Option<BrowserCaptureOperation> {
        self.inner.live_capture_operation()
    }
}

struct LiveBandHost {
    session: Arc<LiveBandSession>,
}

impl BrowserHost for LiveBandHost {
    fn open(
        &self,
        _request: &OpenRequest,
    ) -> BoxFuture<'_, Result<Box<dyn BrowserSession>, EngineError>> {
        ready(Err(EngineError::new(
            "one-shot open is not used by this live test",
        )))
        .boxed()
    }

    fn instance(&self, _id: &str) -> Option<Arc<dyn BrowserSession>> {
        Some(self.session.clone())
    }

    fn shutdown(&self) -> BoxFuture<'_, ()> {
        ready(()).boxed()
    }
}

#[tokio::test]
#[ignore = "requires Chromium; opt in with HARNESS_LIVE_BROWSER=1"]
async fn cancelled_live_capture_cannot_clobber_a_newer_resize() {
    let Some(options) = options() else { return };
    let registry = start_blank(options.clone(), PopupPosture::Close).await;
    let session = registry.session("browser-1").expect("live session");
    let band = Arc::new(LiveBandSession::new(session));
    let host = Arc::new(LiveBandHost {
        session: band.clone(),
    });
    let host_trait: Arc<dyn BrowserHost> = host;
    let capture_host = host_trait.clone();
    let capture_registry = registry.clone();
    let capture_options = options;
    let capture_outcome = Arc::new(Mutex::new(None));
    let outcome_slot = Arc::clone(&capture_outcome);
    let capture = tokio::spawn(async move {
        let outcome = screenshot::capture_with_registry(
            Some(&capture_host),
            Some(capture_registry.as_ref()),
            &capture_options,
            &json!({
                "browserId":"browser-1",
                "fullPage":true,
                "maxBytes":1,
                "timeoutMs":120000
            }),
            Path::new("."),
            &CancellationToken::new(),
        )
        .await;
        *outcome_slot.lock().expect("capture outcome") = Some(format!("{outcome:?}"));
    });

    for _ in 0..300 {
        if band.fallback_started.load(Ordering::Acquire) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        band.fallback_started.load(Ordering::Acquire),
        "live band fallback did not start; capture outcome: {:?}",
        capture_outcome.lock().expect("capture outcome")
    );

    // Queue the newer resize before cancellation; cleanup is queued behind it and must yield.
    let resize_registry = Arc::clone(&registry);
    let resize = tokio::spawn(async move {
        resize_registry
            .resize(
                "browser-1",
                ViewportSpec {
                    width: 900,
                    height: 650,
                    device_scale_factor: 2.0,
                },
            )
            .await
    });
    for _ in 0..2 {
        tokio::task::yield_now().await;
    }
    capture.abort();
    tokio::time::timeout(Duration::from_secs(10), resize)
        .await
        .expect("resize remained bounded")
        .expect("resize task")
        .expect("newer resize");
    let _ = capture.await;
    assert_eq!(
        registry
            .current_viewport("browser-1")
            .await
            .expect("final geometry"),
        ViewportSpec {
            width: 900,
            height: 650,
            device_scale_factor: 2.0,
        }
    );
    registry.dispose().await;
}
