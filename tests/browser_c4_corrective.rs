//! C4 deterministic pins for whole-operation receipts and page-local capture ordering.

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use typecrate_harness::config::BrowserOptions;
use typecrate_harness::tools::browser::gate::GatePosture;
use typecrate_harness::tools::browser::instances::{BrowserRegistry, InstanceRequest};
use typecrate_harness::tools::browser::stub::{StubHandle, StubLauncher, StubSession};
use typecrate_harness::tools::browser::{
    BrowserSession, CaptureScale, CaptureSpec, CaptureSpecKind, Clip, ColorScheme, EngineError,
    InstanceHandle, OpenRequest, PageSource, ViewportSpec, WaitUntil,
};
use typecrate_harness::tools::fit::CaptureSink;
use typecrate_harness::tools::screenshot;
use typecrate_harness::tools::ssrf::Resolver;

fn posture() -> GatePosture {
    GatePosture {
        allow_private_hosts: false,
        allowed_hosts: vec![],
        resolver: Resolver::unavailable(),
    }
}

fn options() -> BrowserOptions {
    BrowserOptions {
        executable: None,
        endpoint: None,
        headless: true,
        no_sandbox: true,
        allow_private_hosts: false,
        allowed_hosts: vec![],
        max_bytes: 0,
        max_tiles: 4,
        timeout_ms: 30_000,
        max_concurrency: 2,
        max_instances: 4,
    }
}

fn blank() -> PageSource {
    PageSource::Html {
        html: String::new(),
        base_url: None,
    }
}

async fn start() -> (
    Arc<StubLauncher>,
    Arc<BrowserRegistry<StubLauncher>>,
    Arc<StubHandle>,
) {
    let launcher = Arc::new(StubLauncher::default());
    let registry = Arc::new(BrowserRegistry::new_legacy(
        Arc::clone(&launcher),
        posture(),
        4,
    ));
    registry
        .start(InstanceRequest::default())
        .await
        .expect("start stub");
    let handle = Arc::clone(
        &launcher
            .last_handle
            .lock()
            .expect("last handle")
            .clone()
            .expect("handle"),
    );
    (launcher, registry, handle)
}

fn spawn_capture(
    registry: &Arc<BrowserRegistry<StubLauncher>>,
    page: Option<&str>,
) -> tokio::task::JoinHandle<Value> {
    let capture_registry = Arc::clone(registry);
    let mut request = json!({
        "browserId":"browser-1",
        "delayMs":50,
        "fullPage":true,
        "maxBytes":24,
        "timeoutMs":120000
    });
    if let Some(page) = page {
        request["page"] = json!(page);
    }
    tokio::spawn(async move {
        let _ = screenshot::capture_with_registry(
            None,
            Some(capture_registry.as_ref()),
            &options(),
            &request,
            Path::new("."),
            &CancellationToken::new(),
        )
        .await;
        Value::Null
    })
}

async fn wait_for_fallback(handle: &StubHandle) {
    for _ in 0..200 {
        if handle.captures.load(Ordering::SeqCst) == 12
            && handle
                .operation_events_log()
                .iter()
                .any(|event| event == "set_viewport:1280x360")
        {
            return;
        }
        tokio::time::advance(Duration::from_millis(10)).await;
        tokio::task::yield_now().await;
    }
    panic!(
        "band fallback did not start; captures={} log={:?}",
        handle.captures.load(Ordering::SeqCst),
        handle.operation_events_log()
    );
}

async fn drive_pair<T, U>(
    capture: &tokio::task::JoinHandle<T>,
    resize: &tokio::task::JoinHandle<U>,
) {
    for _ in 0..200 {
        if capture.is_finished() && resize.is_finished() {
            return;
        }
        tokio::time::advance(Duration::from_millis(10)).await;
        tokio::task::yield_now().await;
    }
    panic!("capture cleanup and resize did not finish within the deterministic bound");
}

async fn wait_for_restore(handle: &StubHandle) {
    for _ in 0..200 {
        if handle
            .operation_events_log()
            .iter()
            .any(|event| event == "set_viewport:1280x720")
        {
            return;
        }
        tokio::time::advance(Duration::from_millis(10)).await;
        tokio::task::yield_now().await;
    }
    panic!("owned band restoration did not run");
}

fn requested() -> ViewportSpec {
    ViewportSpec {
        width: 800,
        height: 600,
        device_scale_factor: 2.0,
    }
}

#[tokio::test(start_paused = true, flavor = "current_thread")]
async fn failed_resize_leaves_page_restoration_armed() {
    let (_launcher, registry, handle) = start().await;
    handle.script_fit_ladder_captures();
    handle.script_capture_advance(50);
    handle.clear_operation_log();
    let capture = spawn_capture(&registry, None);
    wait_for_fallback(&handle).await;

    handle.script_resize_error(EngineError::new("scripted resize failure"));
    let resize_registry = Arc::clone(&registry);
    let resize = tokio::spawn(async move {
        resize_registry
            .resize("browser-1", requested())
            .await
            .map(|_| ())
    });
    for _ in 0..3 {
        tokio::task::yield_now().await;
    }
    assert!(!resize.is_finished(), "failed resize must be queued");
    capture.abort();
    drive_pair(&capture, &resize).await;
    let _ = capture.await;
    let error = resize
        .await
        .expect("resize task")
        .expect_err("scripted resize failure");
    assert_eq!(error.to_string(), "scripted resize failure");
    assert_eq!(
        handle.current_viewport().await.expect("viewport"),
        ViewportSpec::default()
    );
    assert!(
        handle
            .operation_events_log()
            .iter()
            .any(|event| event == "set_viewport:1280x720"),
        "failed resize must not suppress stale restoration"
    );
    registry.dispose().await;
}

#[tokio::test(start_paused = true, flavor = "current_thread")]
async fn page_b_resize_does_not_suppress_page_a_restore() {
    let (_launcher, registry, root) = start().await;
    let second = registry
        .open_page("browser-1", blank(), 1_000)
        .await
        .expect("second page");
    assert_eq!(second.id, "page-2");
    let first = root.page_handle("page-1").expect("first handle");
    let second_handle = root.page_handle("page-2").expect("second handle");
    first.script_fit_ladder_captures();
    first.script_capture_advance(50);
    first.clear_operation_log();

    let capture = spawn_capture(&registry, Some("page-1"));
    wait_for_fallback(&first).await;
    let resize_registry = Arc::clone(&registry);
    let resize = tokio::spawn(async move {
        resize_registry
            .resize_page("browser-1", "page-2", requested())
            .await
            .map(|_| ())
    });
    for _ in 0..3 {
        tokio::task::yield_now().await;
    }
    capture.abort();
    drive_pair(&capture, &resize).await;
    let _ = capture.await;
    resize.await.expect("resize task").expect("page B resize");

    assert_eq!(
        first.current_viewport().await.expect("page A viewport"),
        ViewportSpec::default()
    );
    assert_eq!(
        second_handle
            .current_viewport()
            .await
            .expect("page B viewport"),
        requested()
    );
    assert!(
        first
            .operation_events_log()
            .iter()
            .any(|event| event == "set_viewport:1280x720"),
        "page B resize must not suppress page A restoration"
    );
    registry.dispose().await;
}

#[tokio::test(start_paused = true, flavor = "current_thread")]
async fn dropped_owned_capture_restores_the_complete_viewport() {
    let (_launcher, registry, handle) = start().await;
    handle.script_fit_ladder_captures();
    handle.script_capture_advance(50);
    handle.clear_operation_log();
    let capture = spawn_capture(&registry, None);
    wait_for_fallback(&handle).await;
    capture.abort();
    let _ = capture.await;
    wait_for_restore(&handle).await;
    assert_eq!(
        handle.current_viewport().await.expect("viewport"),
        ViewportSpec::default()
    );
    registry.dispose().await;
}

#[tokio::test]
async fn borrowed_band_capturer_restores_on_normal_completion() {
    let original = ViewportSpec::default();
    let session = StubSession::new(OpenRequest {
        source: blank(),
        viewport: original,
        wait_until: WaitUntil::Load,
        delay_ms: 0,
        color_scheme: ColorScheme::Light,
        timeout_ms: 30_000,
    });
    let capturer = screenshot::BandCapturer::new(
        &session,
        original,
        true,
        "borrowed normal-completion fit failure".to_string(),
    );
    let spec = CaptureSpec {
        kind: CaptureSpecKind::Png,
        scale: CaptureScale::Device,
        quality: None,
        clip: Some(Clip {
            x: 0.0,
            y: 0.0,
            width: 100.0,
            height: 50.0,
        }),
        full_page: false,
    };
    // The canned primary has no readable band geometry, so the fallback runs and its explicit
    // normal-path restore must put the borrowed session back to the complete original viewport.
    let _ = capturer.capture(&spec).await;
    assert_eq!(
        session.current_viewport().await.expect("viewport"),
        original
    );
}

#[tokio::test(start_paused = true, flavor = "current_thread")]
async fn queued_successful_resize_still_wins_over_drop_cleanup() {
    let (_launcher, registry, handle) = start().await;
    handle.script_fit_ladder_captures();
    handle.script_capture_advance(50);
    handle.clear_operation_log();
    let capture = spawn_capture(&registry, None);
    wait_for_fallback(&handle).await;

    let resize_registry = Arc::clone(&registry);
    let resize = tokio::spawn(async move {
        resize_registry
            .resize("browser-1", requested())
            .await
            .map(|_| ())
    });
    for _ in 0..3 {
        tokio::task::yield_now().await;
    }
    assert!(!resize.is_finished(), "successful resize must be queued");
    capture.abort();
    drive_pair(&capture, &resize).await;
    let _ = capture.await;
    resize.await.expect("resize task").expect("queued resize");
    assert_eq!(
        handle.current_viewport().await.expect("viewport"),
        requested()
    );
    assert!(
        !handle
            .operation_events_log()
            .iter()
            .any(|event| event == "set_viewport:1280x720"),
        "newer successful resize must suppress stale restoration"
    );
    registry.dispose().await;
}
