//! C2 deterministic corrective pins: one operation guard spans the complete live screenshot
//! ladder, primary band failures recover through fallback rungs, and other entries stay concurrent.

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use futures_util::future::{BoxFuture, FutureExt as _, ready};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use typecrate_harness::config::BrowserOptions;
use typecrate_harness::ports::BrowserHost;
use typecrate_harness::tools::browser::gate::GatePosture;
use typecrate_harness::tools::browser::instances::{BrowserRegistry, InstanceRequest};
use typecrate_harness::tools::browser::stub::{StubHandle, StubLauncher, StubSession};
use typecrate_harness::tools::browser::{
    BrowserSession, CaptureScale, CaptureSpec, CaptureSpecKind, Clip, EngineError, InstanceHandle,
    OpenRequest, ViewportSpec,
};
use typecrate_harness::tools::screenshot;
use typecrate_harness::tools::ssrf::Resolver;

fn options() -> BrowserOptions {
    BrowserOptions {
        executable: None,
        endpoint: None,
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

fn registry() -> (Arc<StubLauncher>, Arc<BrowserRegistry<StubLauncher>>) {
    let launcher = Arc::new(StubLauncher::default());
    let registry = Arc::new(BrowserRegistry::new_legacy(
        Arc::clone(&launcher),
        GatePosture {
            allow_private_hosts: false,
            allowed_hosts: Vec::new(),
            resolver: Resolver::unavailable(),
        },
        4,
    ));
    (launcher, registry)
}

async fn start(registry: &BrowserRegistry<StubLauncher>) {
    registry
        .start(InstanceRequest::default())
        .await
        .expect("start the stub instance");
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

struct RegistryHost {
    registry: Arc<BrowserRegistry<StubLauncher>>,
}

impl BrowserHost for RegistryHost {
    fn open(
        &self,
        request: &OpenRequest,
    ) -> BoxFuture<'_, Result<Box<dyn BrowserSession>, EngineError>> {
        ready(Ok(
            Box::new(StubSession::new(request.clone())) as Box<dyn BrowserSession>
        ))
        .boxed()
    }

    fn instance(&self, id: &str) -> Option<Arc<dyn BrowserSession>> {
        self.registry.session(id)
    }

    fn shutdown(&self) -> BoxFuture<'_, ()> {
        ready(()).boxed()
    }
}

fn rung(
    kind: CaptureSpecKind,
    scale: CaptureScale,
    quality: Option<u8>,
    full_page: bool,
    clip: Option<Clip>,
) -> CaptureSpec {
    CaptureSpec {
        kind,
        scale,
        quality,
        clip,
        full_page,
    }
}

async fn yield_until_finished<T>(task: &tokio::task::JoinHandle<T>) {
    for _ in 0..20 {
        if task.is_finished() {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("task did not finish without advancing the paused clock");
}

async fn drive_capture<T>(capture: &tokio::task::JoinHandle<T>) {
    for _ in 0..200 {
        if capture.is_finished() {
            return;
        }
        tokio::time::advance(Duration::from_millis(10)).await;
        tokio::task::yield_now().await;
    }
    panic!("capture did not finish within the deterministic stage budget");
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
    panic!("capture and resize did not finish within the deterministic stage budget");
}

#[tokio::test(start_paused = true, flavor = "current_thread")]
async fn complete_live_ladder_excludes_resize_and_recovers_multiple_band_rungs() {
    let (launcher, registry) = registry();
    start(&registry).await;
    let handle = last_handle(&launcher);
    handle.script_fit_ladder_captures();
    handle.script_capture_advance(10);
    handle.clear_operation_log();

    let host = Arc::new(RegistryHost {
        registry: Arc::clone(&registry),
    });
    let host_trait: Arc<dyn BrowserHost> = host;
    let capture_host = Arc::clone(&host_trait);
    let capture_task = tokio::spawn(async move {
        screenshot::capture(
            Some(&capture_host),
            &options(),
            &json!({
                "browserId":"browser-1",
                "delayMs":50,
                "fullPage":true,
                "maxBytes":24,
                "timeoutMs":120000
            }),
            Path::new("."),
            &CancellationToken::new(),
        )
        .await
        .expect("the complete fit ladder must succeed")
    });

    // The capture is inside its settlement delay while owning the entry operation. Resize cannot
    // interleave at settlement, measurement, any fit rung, or either band fallback.
    tokio::task::yield_now().await;
    tokio::task::yield_now().await;
    let resize_registry = Arc::clone(&registry);
    let resize_task = tokio::spawn(async move {
        resize_registry
            .resize(
                "browser-1",
                ViewportSpec {
                    width: 800,
                    height: 600,
                    device_scale_factor: 2.0,
                },
            )
            .await
            .expect("the competing resize");
        Value::Null
    });
    tokio::task::yield_now().await;
    tokio::task::yield_now().await;
    assert!(!resize_task.is_finished(), "resize interleaved the capture");
    assert!(!capture_task.is_finished());

    drive_pair(&capture_task, &resize_task).await;
    let value = capture_task.await.expect("capture task");
    resize_task.await.expect("resize task");

    // Ten untiled rungs miss the 24-byte target. Each of two band primaries then fails, and its
    // resize/scroll fallback returns an exact 24-byte image, producing two successful attachments.
    let mut expected_specs = vec![
        rung(CaptureSpecKind::Png, CaptureScale::Device, None, true, None),
        rung(CaptureSpecKind::Png, CaptureScale::Css, None, true, None),
    ];
    for quality in [90, 80, 70, 60] {
        expected_specs.push(rung(
            CaptureSpecKind::Jpeg,
            CaptureScale::Device,
            Some(quality),
            true,
            None,
        ));
        expected_specs.push(rung(
            CaptureSpecKind::Jpeg,
            CaptureScale::Css,
            Some(quality),
            true,
            None,
        ));
    }
    for y in [0.0, 360.0] {
        expected_specs.push(rung(
            CaptureSpecKind::Png,
            CaptureScale::Device,
            None,
            true,
            Some(Clip {
                x: 0.0,
                y,
                width: 1280.0,
                height: 360.0,
            }),
        ));
        expected_specs.push(rung(
            CaptureSpecKind::Png,
            CaptureScale::Device,
            None,
            false,
            None,
        ));
    }
    assert_eq!(handle.captured_specs(), expected_specs);
    assert_eq!(handle.captures.load(Ordering::SeqCst), 14);

    let mut expected_log = vec!["settle".to_string()];
    expected_log.extend((0..10).map(|_| "capture".to_string()));
    for y in [0, 360] {
        expected_log.push("capture".to_string());
        expected_log.push("set_viewport:1280x360".to_string());
        expected_log.push(format!("scroll_to:0,{y}"));
        expected_log.push("capture".to_string());
        expected_log.push("set_viewport:1280x720".to_string());
    }
    expected_log.push("resize:800x600x2".to_string());
    assert_eq!(handle.operation_events_log(), expected_log);

    assert_eq!(value["content"], json!(""));
    let media = value["__toolMedia"].as_array().expect("two attachments");
    assert_eq!(media.len(), 2);
    assert_eq!(media[0]["name"], json!("screenshot.png"));
    assert_eq!(media[1]["name"], json!("screenshot-2.png"));
    assert!(value.get("qualityReduced").is_none());
    assert_eq!(
        handle.current_viewport().await.expect("resized geometry"),
        ViewportSpec {
            width: 800,
            height: 600,
            device_scale_factor: 2.0,
        }
    );
    registry.dispose().await;
}

#[tokio::test(start_paused = true, flavor = "current_thread")]
async fn unrelated_instance_resize_runs_during_a_blocked_capture() {
    let (launcher, registry) = registry();
    start(&registry).await;
    let first = last_handle(&launcher);
    first.script_capture_advance(50);

    let host = Arc::new(RegistryHost {
        registry: Arc::clone(&registry),
    });
    let host_trait: Arc<dyn BrowserHost> = host;
    let capture_host = Arc::clone(&host_trait);
    let capture_task = tokio::spawn(async move {
        screenshot::capture(
            Some(&capture_host),
            &options(),
            &json!({"browserId":"browser-1","delayMs":50,"timeoutMs":120000}),
            Path::new("."),
            &CancellationToken::new(),
        )
        .await
        .expect("the first instance capture");
        Value::Null
    });
    tokio::task::yield_now().await;
    tokio::task::yield_now().await;
    assert!(!capture_task.is_finished());

    // browser-2 has a different Entry and therefore a different operation mutex.
    let start_registry = Arc::clone(&registry);
    let start_task = tokio::spawn(async move {
        start(&start_registry).await;
        Value::Null
    });
    yield_until_finished(&start_task).await;
    start_task.await.expect("second instance start");
    let second = last_handle(&launcher);

    let resize_registry = Arc::clone(&registry);
    let resize_task = tokio::spawn(async move {
        resize_registry
            .resize(
                "browser-2",
                ViewportSpec {
                    width: 800,
                    height: 600,
                    device_scale_factor: 2.0,
                },
            )
            .await
            .expect("the unrelated resize");
        Value::Null
    });
    yield_until_finished(&resize_task).await;
    resize_task.await.expect("unrelated resize task");
    assert!(!capture_task.is_finished());
    assert_eq!(
        second.current_viewport().await.expect("second geometry"),
        ViewportSpec {
            width: 800,
            height: 600,
            device_scale_factor: 2.0,
        }
    );

    drive_capture(&capture_task).await;
    capture_task.await.expect("first capture task");
    registry.dispose().await;
}

#[tokio::test(start_paused = true, flavor = "current_thread")]
async fn dropping_live_capture_releases_the_complete_operation_guard() {
    let (launcher, registry) = registry();
    start(&registry).await;
    let handle = last_handle(&launcher);
    handle.script_capture_advance(50);

    let host = Arc::new(RegistryHost {
        registry: Arc::clone(&registry),
    });
    let host_trait: Arc<dyn BrowserHost> = host;
    let capture_host = Arc::clone(&host_trait);
    let capture_task = tokio::spawn(async move {
        screenshot::capture(
            Some(&capture_host),
            &options(),
            &json!({"browserId":"browser-1","delayMs":50,"timeoutMs":120000}),
            Path::new("."),
            &CancellationToken::new(),
        )
        .await
    });
    tokio::task::yield_now().await;
    tokio::task::yield_now().await;
    capture_task.abort();
    let _ = capture_task.await;

    let resize_registry = Arc::clone(&registry);
    let resize_task = tokio::spawn(async move {
        resize_registry
            .resize("browser-1", ViewportSpec::default())
            .await
            .expect("resize after caller drop");
        Value::Null
    });
    yield_until_finished(&resize_task).await;
    resize_task.await.expect("post-cancellation resize");
    registry.dispose().await;
}

#[tokio::test(start_paused = true, flavor = "current_thread")]
async fn dropping_a_band_fallback_restores_the_complete_original_viewport() {
    let (launcher, registry) = registry();
    start(&registry).await;
    let handle = last_handle(&launcher);
    handle.script_fit_ladder_captures();
    handle.script_capture_advance(50);
    handle.clear_operation_log();

    let host = Arc::new(RegistryHost {
        registry: Arc::clone(&registry),
    });
    let host_trait: Arc<dyn BrowserHost> = host;
    let capture_host = Arc::clone(&host_trait);
    let capture_task = tokio::spawn(async move {
        screenshot::capture(
            Some(&capture_host),
            &options(),
            &json!({
                "browserId":"browser-1",
                "delayMs":50,
                "fullPage":true,
                "maxBytes":24,
                "timeoutMs":120000
            }),
            Path::new("."),
            &CancellationToken::new(),
        )
        .await
    });

    // Ten untiled rungs precede the first band. Capture 11 is its failing primary; capture 12 is
    // the fallback viewport rung, which stays pending here with the band-sized metrics installed.
    let mut fallback_started = false;
    for _ in 0..200 {
        if handle.captures.load(Ordering::SeqCst) == 12
            && handle
                .operation_events_log()
                .iter()
                .any(|event| event == "set_viewport:1280x360")
        {
            fallback_started = true;
            break;
        }
        tokio::time::advance(Duration::from_millis(10)).await;
        tokio::task::yield_now().await;
    }
    assert!(
        fallback_started,
        "the first band fallback must be in flight"
    );
    assert_eq!(
        handle.current_viewport().await.expect("band geometry"),
        ViewportSpec {
            width: 1280,
            height: 360,
            device_scale_factor: 1.0,
        }
    );

    capture_task.abort();
    let _ = capture_task.await;
    for _ in 0..20 {
        if handle
            .current_viewport()
            .await
            .expect("restoring geometry")
            .width
            == 1280
            && handle
                .current_viewport()
                .await
                .expect("restoring geometry")
                .height
                == 720
        {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(
        handle.current_viewport().await.expect("restored geometry"),
        ViewportSpec::default()
    );

    // The background restoration also releases/reacquires the entry operation without deadlock.
    let resize_registry = Arc::clone(&registry);
    let resize_task = tokio::spawn(async move {
        resize_registry
            .resize("browser-1", ViewportSpec::default())
            .await
            .expect("resize after fallback cleanup");
        Value::Null
    });
    yield_until_finished(&resize_task).await;
    resize_task.await.expect("post-fallback resize");
    registry.dispose().await;
}
