//! C3 deterministic corrective pins for commit-aware receipts, target/pump cleanup,
//! delayed viewport restoration, batch attachment dispatch, and locked action deadlines.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::FutureExt as _;
use futures_util::future::{BoxFuture, ready};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use typecrate_harness::config::BrowserOptions;
use typecrate_harness::ports::BrowserHost;
use typecrate_harness::tools::browser::gate::GatePosture;
use typecrate_harness::tools::browser::instances::{BrowserRegistry, InstanceRequest};
use typecrate_harness::tools::browser::stub::{StubHandle, StubLauncher};
use typecrate_harness::tools::browser::upload::{FileInputBatchSpec, FileInputSpec};
use typecrate_harness::tools::browser::{
    BrowserSession, CaptureSpec, CapturedImage, ClickAtSpec, DialogPolicy, DisconnectListener,
    DocumentSize, DragSpec, EngineError, HoverSpec, InstanceHandle, InstanceLauncher,
    InteractionFailure, KeyModifiers, KeySpec, LaunchSpec, MouseButton, OpenRequest, PageSource,
    ScrollReport, ScrollSpec, SelectOptionSpec, SettleRequest, TypeTextSpec, ViewportSpec,
};
use typecrate_harness::tools::screenshot;
use typecrate_harness::tools::ssrf::Resolver;

fn posture() -> GatePosture {
    GatePosture {
        allow_private_hosts: false,
        allowed_hosts: vec!["example.com".to_string(), "example.test".to_string()],
        resolver: Resolver::unavailable(),
    }
}

fn stub_registry() -> (Arc<StubLauncher>, Arc<BrowserRegistry<StubLauncher>>) {
    let launcher = Arc::new(StubLauncher::default());
    let registry = Arc::new(BrowserRegistry::new_legacy(
        Arc::clone(&launcher),
        posture(),
        4,
    ));
    (launcher, registry)
}

async fn start_with_launcher(
    registry: &BrowserRegistry<StubLauncher>,
    launcher: &StubLauncher,
) -> Arc<StubHandle> {
    registry
        .start(InstanceRequest::default())
        .await
        .expect("start stub");
    Arc::clone(
        &launcher
            .last_handle
            .lock()
            .expect("last handle")
            .clone()
            .expect("handle"),
    )
}

fn blank() -> PageSource {
    PageSource::Html {
        html: String::new(),
        base_url: None,
    }
}

struct Fixture(PathBuf);

impl Fixture {
    fn new(name: &str) -> Self {
        static COUNTER: AtomicUsize = AtomicUsize::new(0);
        let sequence = COUNTER.fetch_add(1, Ordering::Relaxed);
        let root = typecrate_harness::package_root::repo_root()
            .join("Temp/C3/tests")
            .join(format!("{}-{sequence}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).expect("fixture root");
        Self(root)
    }

    fn write(&self, name: &str, contents: &str) -> PathBuf {
        let path = self.0.join(name);
        std::fs::write(&path, contents).expect("fixture file");
        path
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[tokio::test(start_paused = true)]
async fn receipt_stage_deadlines_precede_commit_or_commit_without_extension() {
    let (launcher, registry) = stub_registry();
    let root = start_with_launcher(&registry, &launcher).await;
    let second = registry
        .open_page("browser-1", blank(), 1_000)
        .await
        .expect("second page");
    assert_eq!(second.id, "page-2");
    let second_handle = root.page_handle("page-2").expect("second handle");
    *second_handle.url.lock().expect("url") = "https://example.test/second".to_string();
    *second_handle.title.lock().expect("title") = "Second".to_string();
    let original = ViewportSpec::default();

    // A delayed receipt read expires before the primary or viewport commit. There is no grace
    // period after the deadline and no partial registry geometry.
    second_handle.script_receipt_stage(50, 50, 50);
    let error = registry
        .select_primary_page_with_timeout("browser-1", "page-2", 1)
        .await
        .expect_err("receipt-stage selection deadline");
    assert_eq!(
        error.to_string(),
        "browser selectPage in browser-1 timed out after 1 ms."
    );
    assert!(!registry.pages("browser-1").await.expect("pages")[1].primary);

    second_handle.clear_receipt_stage();
    let selected = registry
        .select_primary_page_with_timeout("browser-1", "page-2", 1)
        .await
        .expect("immediate committed selection");
    assert_eq!(selected.id, "page-2");
    assert_eq!(selected.url, "https://example.test/second");
    assert_eq!(selected.title, "Second");
    assert!(selected.primary);

    second_handle.script_receipt_stage(50, 50, 50);
    let requested = ViewportSpec {
        width: 800,
        height: 600,
        device_scale_factor: 2.0,
    };
    let error = registry
        .resize_action_with_timeout("browser-1", Some("page-2"), requested, 1)
        .await
        .expect_err("receipt-stage resize deadline");
    assert_eq!(
        error.to_string(),
        "browser resize in browser-1 timed out after 1 ms."
    );
    assert_eq!(
        second_handle.current_viewport().await.expect("viewport"),
        original
    );

    second_handle.clear_receipt_stage();
    let resized = registry
        .resize_action_with_timeout("browser-1", Some("page-2"), requested, 1)
        .await
        .expect("immediate committed resize");
    assert_eq!(resized.viewport, requested);
    assert_eq!(resized.page.url, "https://example.test/second");
    assert_eq!(resized.page.title, "Second");
    assert_eq!(
        second_handle.current_viewport().await.expect("viewport"),
        requested
    );
}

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

struct RegistryHost {
    registry: Arc<BrowserRegistry<StubLauncher>>,
}

impl BrowserHost for RegistryHost {
    fn open(
        &self,
        request: &OpenRequest,
    ) -> BoxFuture<
        '_,
        Result<Box<dyn typecrate_harness::tools::browser::BrowserSession>, EngineError>,
    > {
        ready(Ok(
            Box::new(typecrate_harness::tools::browser::stub::StubSession::new(
                request.clone(),
            )) as Box<dyn BrowserSession>,
        ))
        .boxed()
    }

    fn instance(
        &self,
        id: &str,
    ) -> Option<Arc<dyn typecrate_harness::tools::browser::BrowserSession>> {
        self.registry.session(id)
    }

    fn shutdown(&self) -> BoxFuture<'_, ()> {
        ready(()).boxed()
    }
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

#[tokio::test(start_paused = true, flavor = "current_thread")]
async fn newer_resize_wins_before_delayed_band_restore() {
    let (launcher, registry) = stub_registry();
    start_with_launcher(&registry, &launcher).await;
    let handle = Arc::clone(
        &launcher
            .last_handle
            .lock()
            .expect("last handle")
            .clone()
            .expect("handle"),
    );
    handle.script_fit_ladder_captures();
    handle.script_capture_advance(50);
    handle.clear_operation_log();

    let host = Arc::new(RegistryHost {
        registry: Arc::clone(&registry),
    });
    let host_trait: Arc<dyn BrowserHost> = host;
    let capture_host = Arc::clone(&host_trait);
    let capture_task = tokio::spawn(async move {
        let _ = screenshot::capture(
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
        .await;
        Value::Null
    });

    // Reach the pending band fallback while its complete operation guard is held.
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
    assert!(fallback_started, "band fallback must be in flight");

    // Queue the newer user resize BEFORE dropping capture. Cleanup is therefore queued behind it;
    // its generation check must suppress the stale 1280x720 restoration.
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
            .expect("newer resize");
        Value::Null
    });
    for _ in 0..3 {
        tokio::task::yield_now().await;
    }
    assert!(!resize_task.is_finished(), "resize must still be queued");
    capture_task.abort();
    drive_pair(&capture_task, &resize_task).await;
    let _ = capture_task.await;
    resize_task.await.expect("resize task");

    assert_eq!(
        handle.current_viewport().await.expect("final geometry"),
        ViewportSpec {
            width: 800,
            height: 600,
            device_scale_factor: 2.0,
        }
    );
    assert!(
        !handle
            .operation_events_log()
            .iter()
            .any(|event| event == "set_viewport:1280x720"),
        "stale capture restore must not overwrite the newer resize"
    );
    registry.dispose().await;
}

#[derive(Debug, Clone, PartialEq)]
enum AttachCall {
    Batch(String, Vec<PathBuf>, DialogPolicy),
    Singular(String, PathBuf, DialogPolicy),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum AttachMode {
    BatchOnly,
    BatchDialog,
    SingularOnly,
}

#[derive(Clone)]
struct CustomParts {
    inner: Arc<StubHandle>,
    log: Arc<Mutex<Vec<AttachCall>>>,
    dialog_capable: bool,
}

struct BatchHandle {
    parts: CustomParts,
}

struct SingularHandle {
    parts: CustomParts,
}

struct CustomLauncher {
    inner: Arc<StubHandle>,
    log: Arc<Mutex<Vec<AttachCall>>>,
    mode: AttachMode,
}

impl InstanceLauncher for CustomLauncher {
    fn launch(
        &self,
        _spec: &LaunchSpec,
    ) -> BoxFuture<'_, Result<Box<dyn InstanceHandle>, EngineError>> {
        let parts = CustomParts {
            inner: Arc::clone(&self.inner),
            log: Arc::clone(&self.log),
            dialog_capable: self.mode == AttachMode::BatchDialog,
        };
        let handle: Box<dyn InstanceHandle> = match self.mode {
            AttachMode::BatchOnly | AttachMode::BatchDialog => Box::new(BatchHandle { parts }),
            AttachMode::SingularOnly => Box::new(SingularHandle { parts }),
        };
        ready(Ok(handle)).boxed()
    }
}

macro_rules! impl_custom_handle {
    ($name:ident, {$($extra:item)*}) => {
        impl InstanceHandle for $name {
            fn navigate_url(&self, url: &str, timeout_ms: u64) -> BoxFuture<'_, Result<(), EngineError>> {
                self.parts.inner.navigate_url(url, timeout_ms)
            }

            fn navigate_source(&self, source: &PageSource, timeout_ms: u64) -> BoxFuture<'_, Result<(), EngineError>> {
                self.parts.inner.navigate_source(source, timeout_ms)
            }

            fn url(&self) -> BoxFuture<'_, Result<String, EngineError>> {
                self.parts.inner.url()
            }

            fn title(&self) -> BoxFuture<'_, Result<String, EngineError>> {
                self.parts.inner.title()
            }

            fn blocked_navigation(&self) -> Option<String> {
                self.parts.inner.blocked_navigation()
            }

            fn on_disconnect(&self, listener: DisconnectListener) {
                self.parts.inner.on_disconnect(listener);
            }

            fn close(&self) -> BoxFuture<'_, ()> {
                self.parts.inner.close()
            }

            fn capture(&self, spec: &CaptureSpec) -> BoxFuture<'_, Result<CapturedImage, EngineError>> {
                self.parts.inner.capture(spec)
            }

            fn settle(&self, wait: &SettleRequest) -> BoxFuture<'_, Result<(), EngineError>> {
                self.parts.inner.settle(wait)
            }

            fn measure(&self) -> BoxFuture<'_, Result<DocumentSize, EngineError>> {
                self.parts.inner.measure()
            }

            fn set_viewport(&self, width: u32, height: u32) -> BoxFuture<'_, Result<(), EngineError>> {
                self.parts.inner.set_viewport(width, height)
            }

            fn current_viewport(&self) -> BoxFuture<'_, Result<ViewportSpec, EngineError>> {
                self.parts.inner.current_viewport()
            }

            fn scroll_to(&self, x: f64, y: f64) -> BoxFuture<'_, Result<(), EngineError>> {
                self.parts.inner.scroll_to(x, y)
            }

            fn scroll(&self, spec: &ScrollSpec) -> BoxFuture<'_, Result<ScrollReport, InteractionFailure>> {
                self.parts.inner.scroll(spec)
            }

            fn press_key(&self, spec: &KeySpec, timeout_ms: u64) -> BoxFuture<'_, Result<(), InteractionFailure>> {
                self.parts.inner.press_key(spec, timeout_ms)
            }

            fn type_text(&self, spec: &TypeTextSpec, timeout_ms: u64) -> BoxFuture<'_, Result<(), InteractionFailure>> {
                self.parts.inner.type_text(spec, timeout_ms)
            }

            fn hover(&self, spec: &HoverSpec, timeout_ms: u64) -> BoxFuture<'_, Result<(), InteractionFailure>> {
                self.parts.inner.hover(spec, timeout_ms)
            }

            fn drag(&self, spec: &DragSpec, timeout_ms: u64) -> BoxFuture<'_, Result<(), InteractionFailure>> {
                self.parts.inner.drag(spec, timeout_ms)
            }

            fn click(&self, selector: &str, button: MouseButton, click_count: u32, timeout_ms: u64) -> BoxFuture<'_, Result<(), InteractionFailure>> {
                self.parts.inner.click(selector, button, click_count, timeout_ms)
            }

            fn type_into(&self, selector: &str, text: &str, timeout_ms: u64) -> BoxFuture<'_, Result<(), InteractionFailure>> {
                self.parts.inner.type_into(selector, text, timeout_ms)
            }

            fn press_enter(&self, selector: &str, timeout_ms: u64) -> BoxFuture<'_, Result<(), InteractionFailure>> {
                self.parts.inner.press_enter(selector, timeout_ms)
            }

            fn resize(&self, viewport: ViewportSpec) -> BoxFuture<'_, Result<(), EngineError>> {
                self.parts.inner.resize(viewport)
            }

            $($extra)*
        }
    };
}

impl_custom_handle!(BatchHandle, {
    fn attach_files(
        &self,
        spec: &FileInputBatchSpec,
        _timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.parts
            .log
            .lock()
            .expect("attach log")
            .push(AttachCall::Batch(
                spec.selector.clone(),
                spec.paths.clone(),
                DialogPolicy::Dismiss,
            ));
        ready(Ok(())).boxed()
    }

    fn attach_files_with_dialog(
        &self,
        spec: &FileInputBatchSpec,
        _timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        if !self.parts.dialog_capable && dialog != DialogPolicy::Dismiss {
            return ready(Err(InteractionFailure::Other(EngineError::new(
                "browser file attachment does not support this file count or dialog policy on this handle.",
            ))))
            .boxed();
        }
        self.parts
            .log
            .lock()
            .expect("attach log")
            .push(AttachCall::Batch(
                spec.selector.clone(),
                spec.paths.clone(),
                dialog,
            ));
        ready(Ok(())).boxed()
    }
});

impl_custom_handle!(SingularHandle, {
    fn attach_file(
        &self,
        spec: &FileInputSpec,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.parts
            .log
            .lock()
            .expect("attach log")
            .push(AttachCall::Singular(
                spec.selector.clone(),
                spec.path.clone(),
                DialogPolicy::Dismiss,
            ));
        self.parts.inner.attach_file(spec, timeout_ms)
    }

    fn attach_file_with_dialog(
        &self,
        spec: &FileInputSpec,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.parts
            .log
            .lock()
            .expect("attach log")
            .push(AttachCall::Singular(
                spec.selector.clone(),
                spec.path.clone(),
                dialog.clone(),
            ));
        self.parts
            .inner
            .attach_file_with_dialog(spec, timeout_ms, dialog)
    }
});

async fn custom_registry(
    mode: AttachMode,
) -> (
    Arc<BrowserRegistry<CustomLauncher>>,
    Arc<Mutex<Vec<AttachCall>>>,
) {
    let inner = Arc::new(StubHandle::new("custom"));
    let log = Arc::new(Mutex::new(Vec::new()));
    let launcher = Arc::new(CustomLauncher {
        inner,
        log: Arc::clone(&log),
        mode,
    });
    let registry = Arc::new(BrowserRegistry::new_legacy(launcher, posture(), 4));
    registry
        .start(InstanceRequest::default())
        .await
        .expect("custom start");
    (registry, log)
}

fn batch(selector: &str, paths: Vec<PathBuf>) -> FileInputBatchSpec {
    FileInputBatchSpec {
        selector: selector.to_string(),
        paths,
    }
}

#[tokio::test]
async fn batch_only_and_singular_only_handles_dispatch_one_many_and_dialogs() {
    let fixture = Fixture::new("attach-dispatch");
    let first = fixture.write("first.txt", "first");
    let second = fixture.write("second.txt", "second");
    let first = std::fs::canonicalize(first).expect("canonical first");
    let second = std::fs::canonicalize(second).expect("canonical second");

    let (registry, log) = custom_registry(AttachMode::BatchOnly).await;
    registry
        .attach_files("browser-1", &batch("#upload", vec![first.clone()]), 1_000)
        .await
        .expect("batch-only one file");
    registry
        .attach_files(
            "browser-1",
            &batch("#upload", vec![first.clone(), second.clone()]),
            1_000,
        )
        .await
        .expect("batch-only many files");
    assert_eq!(
        log.lock().expect("log").clone(),
        vec![
            AttachCall::Batch(
                "#upload".to_string(),
                vec![first.clone()],
                DialogPolicy::Dismiss
            ),
            AttachCall::Batch(
                "#upload".to_string(),
                vec![first.clone(), second.clone()],
                DialogPolicy::Dismiss,
            ),
        ]
    );
    for dialog in [
        DialogPolicy::Accept,
        DialogPolicy::Prompt("answer".to_string()),
    ] {
        let error = registry
            .attach_files_with_dialog(
                "browser-1",
                &batch("#upload", vec![first.clone()]),
                1_000,
                dialog,
            )
            .await
            .expect_err("batch-only handle has no dialog behavior");
        assert!(error.to_string().contains("dialog policy"));
    }
    assert_eq!(log.lock().expect("log").len(), 2);

    let (registry, log) = custom_registry(AttachMode::BatchDialog).await;
    for dialog in [
        DialogPolicy::Accept,
        DialogPolicy::Prompt("answer".to_string()),
    ] {
        registry
            .attach_files_with_dialog(
                "browser-1",
                &batch("#upload", vec![first.clone(), second.clone()]),
                1_000,
                dialog.clone(),
            )
            .await
            .expect("dialog-capable batch override");
        assert_eq!(
            log.lock().expect("log").last().expect("last call"),
            &AttachCall::Batch(
                "#upload".to_string(),
                vec![first.clone(), second.clone()],
                dialog,
            )
        );
    }

    let (registry, log) = custom_registry(AttachMode::SingularOnly).await;
    registry
        .attach_files("browser-1", &batch("#upload", vec![first.clone()]), 1_000)
        .await
        .expect("legacy singular one-file fallback");
    let error = registry
        .attach_files(
            "browser-1",
            &batch("#upload", vec![first.clone(), second.clone()]),
            1_000,
        )
        .await
        .expect_err("singular-only vector refusal");
    assert_eq!(
        error.to_string(),
        "browser attachFile failed (browser file attachment does not support this file count or dialog policy on this handle)."
    );
    for dialog in [
        DialogPolicy::Accept,
        DialogPolicy::Prompt("answer".to_string()),
    ] {
        registry
            .attach_files_with_dialog(
                "browser-1",
                &batch("#upload", vec![first.clone()]),
                1_000,
                dialog.clone(),
            )
            .await
            .expect("legacy singular dialog fallback");
        assert_eq!(
            log.lock().expect("log").last().expect("last call"),
            &AttachCall::Singular("#upload".to_string(), first.clone(), dialog)
        );
    }
    let before = log.lock().expect("log").len();
    let error = registry
        .attach_files_with_dialog(
            "browser-1",
            &batch("#upload", vec![first.clone(), second.clone()]),
            1_000,
            DialogPolicy::Accept,
        )
        .await
        .expect_err("singular-only vector with dialog");
    assert_eq!(
        error.to_string(),
        "browser attachFile failed (browser file attachment does not support this file count or dialog policy on this handle)."
    );
    assert_eq!(log.lock().expect("log").len(), before);
}

#[tokio::test(start_paused = true)]
async fn locked_wait_select_click_and_attach_deadlines_include_lock_wait() {
    let (launcher, registry) = stub_registry();
    let root = start_with_launcher(&registry, &launcher).await;
    root.open_page_advance_ms.store(5_000, Ordering::SeqCst);
    let first_registry = Arc::clone(&registry);
    let first =
        tokio::spawn(async move { first_registry.open_page("browser-1", blank(), 10_000).await });
    tokio::time::sleep(Duration::from_millis(1)).await;

    let error = registry
        .wait_action(
            "browser-1",
            None,
            SettleRequest {
                wait_for_selector: Some("#ready".to_string()),
                delay_ms: 0,
            },
            1_000,
        )
        .await
        .expect_err("wait lock deadline");
    assert_eq!(
        error.to_string(),
        "browser wait in browser-1 timed out after 1000 ms waiting for \"#ready\"."
    );

    let error = registry
        .select_option(
            "browser-1",
            &SelectOptionSpec {
                selector: "#select".to_string(),
                values: vec!["one".to_string()],
            },
            1_000,
            DialogPolicy::Dismiss,
        )
        .await
        .expect_err("selectOption lock deadline");
    assert!(error.to_string().contains("1000 ms"), "{error}");

    let error = registry
        .click_at(
            "browser-1",
            &ClickAtSpec {
                x: 10.0,
                y: 20.0,
                button: MouseButton::Left,
                double_click: false,
                modifiers: KeyModifiers::default(),
            },
            1_000,
            DialogPolicy::Dismiss,
        )
        .await
        .expect_err("clickAt lock deadline");
    assert!(error.to_string().contains("1000 ms"), "{error}");

    let fixture = Fixture::new("locked-attach");
    let path = fixture.write("one.txt", "one");
    let error = registry
        .attach_files("browser-1", &batch("#upload", vec![path]), 1_000)
        .await
        .expect_err("attach lock deadline");
    assert!(error.to_string().contains("1000 ms"), "{error}");

    assert!(root.settles.lock().expect("settles").is_empty());
    assert!(root.selections.lock().expect("selections").is_empty());
    assert!(root.click_at_specs.lock().expect("clicks").is_empty());
    assert!(root.attachments.lock().expect("attachments").is_empty());
    assert!(root.attachment_batches.lock().expect("batches").is_empty());

    tokio::time::advance(Duration::from_millis(5_000)).await;
    first.await.expect("first openPage").expect("first page");
}
