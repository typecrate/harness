//! C1 deterministic corrective pins: cancellation-safe openPage, whole-operation select/resize
//! deadlines, legacy-handle option refusal, and singular/multi-file Rust API compatibility.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures_util::FutureExt;
use futures_util::future::BoxFuture;
use typecrate_harness::tools::browser::gate::GatePosture;
use typecrate_harness::tools::browser::instances::{BrowserRegistry, InstanceRequest};
use typecrate_harness::tools::browser::stub::{StubHandle, StubLauncher};
use typecrate_harness::tools::browser::upload::{FileInputBatchSpec, FileInputSpec};
use typecrate_harness::tools::browser::{
    CaptureSpec, CapturedImage, DialogPolicy, DisconnectListener, DocumentSize, DragSpec,
    EngineError, HoverSpec, InstanceHandle, InteractionFailure, KeyModifiers, KeySpec, MouseButton,
    PageSource, ScrollReport, ScrollSpec, ScrollTarget, SettleRequest, TypeTextSpec, ViewportPatch,
    ViewportSpec,
};
use typecrate_harness::tools::ssrf::Resolver;

/// A deliberately old-style handle: it implements only the original required verbs plus singular
/// attach/resize. None of the additive modifier/dialog/container/deadline overrides is forwarded.
struct LegacyHandle {
    inner: Arc<StubHandle>,
    scroll_delay_ms: u64,
    resize_delay_ms: u64,
}

impl LegacyHandle {
    fn new(inner: Arc<StubHandle>) -> Self {
        Self {
            inner,
            scroll_delay_ms: 0,
            resize_delay_ms: 0,
        }
    }
}

impl InstanceHandle for LegacyHandle {
    fn navigate_url(&self, url: &str, timeout_ms: u64) -> BoxFuture<'_, Result<(), EngineError>> {
        self.inner.navigate_url(url, timeout_ms)
    }

    fn navigate_source(
        &self,
        source: &PageSource,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), EngineError>> {
        self.inner.navigate_source(source, timeout_ms)
    }

    fn url(&self) -> BoxFuture<'_, Result<String, EngineError>> {
        self.inner.url()
    }

    fn title(&self) -> BoxFuture<'_, Result<String, EngineError>> {
        self.inner.title()
    }

    fn blocked_navigation(&self) -> Option<String> {
        self.inner.blocked_navigation()
    }

    fn on_disconnect(&self, listener: DisconnectListener) {
        self.inner.on_disconnect(listener);
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        self.inner.close()
    }

    fn capture(&self, spec: &CaptureSpec) -> BoxFuture<'_, Result<CapturedImage, EngineError>> {
        self.inner.capture(spec)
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

    fn scroll_to(&self, x: f64, y: f64) -> BoxFuture<'_, Result<(), EngineError>> {
        self.inner.scroll_to(x, y)
    }

    fn scroll(&self, spec: &ScrollSpec) -> BoxFuture<'_, Result<ScrollReport, InteractionFailure>> {
        let spec = spec.clone();
        let delay = self.scroll_delay_ms;
        async move {
            if delay > 0 {
                tokio::time::sleep(Duration::from_millis(delay)).await;
            }
            self.inner.scroll(&spec).await
        }
        .boxed()
    }

    fn press_key(
        &self,
        spec: &KeySpec,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.inner.press_key(spec, timeout_ms)
    }

    fn type_text(
        &self,
        spec: &TypeTextSpec,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.inner.type_text(spec, timeout_ms)
    }

    fn hover(
        &self,
        spec: &HoverSpec,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.inner.hover(spec, timeout_ms)
    }

    fn drag(
        &self,
        spec: &DragSpec,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.inner.drag(spec, timeout_ms)
    }

    fn attach_file(
        &self,
        spec: &FileInputSpec,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.inner.attach_file(spec, timeout_ms)
    }

    fn click(
        &self,
        selector: &str,
        button: MouseButton,
        click_count: u32,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.inner.click(selector, button, click_count, timeout_ms)
    }

    fn type_into(
        &self,
        selector: &str,
        text: &str,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.inner.type_into(selector, text, timeout_ms)
    }

    fn press_enter(
        &self,
        selector: &str,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.inner.press_enter(selector, timeout_ms)
    }

    fn resize(&self, viewport: ViewportSpec) -> BoxFuture<'_, Result<(), EngineError>> {
        let delay = self.resize_delay_ms;
        async move {
            if delay > 0 {
                tokio::time::sleep(Duration::from_millis(delay)).await;
            }
            self.inner.resize(viewport).await
        }
        .boxed()
    }
}

fn posture() -> GatePosture {
    GatePosture {
        allow_private_hosts: false,
        allowed_hosts: vec!["example.com".to_string()],
        resolver: Resolver::unavailable(),
    }
}

fn registry() -> (Arc<StubLauncher>, Arc<BrowserRegistry<StubLauncher>>) {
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
        .expect("start");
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
            .join("Temp/C1/tests")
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
async fn open_page_timeout_and_caller_drop_remove_the_partial_ledger_entry() {
    let (launcher, registry) = registry();
    let root = start_with_launcher(&registry, &launcher).await;
    root.open_page_advance_ms.store(50, Ordering::SeqCst);

    let error = registry
        .open_page("browser-1", blank(), 1)
        .await
        .expect_err("post-insert deadline");
    assert_eq!(
        error.to_string(),
        "browser openPage in browser-1 timed out after 1 ms."
    );
    assert_eq!(registry.pages("browser-1").await.expect("pages").len(), 1);
    assert!(root.page_handle("page-2").is_none());

    // The failed id is never reused, while its cap slot is immediately available again.
    root.open_page_advance_ms.store(0, Ordering::SeqCst);
    let opened = registry
        .open_page("browser-1", blank(), 1_000)
        .await
        .expect("next page after cleanup");
    assert_eq!(opened.id, "page-3");

    root.open_page_advance_ms.store(50, Ordering::SeqCst);
    {
        let operation = registry.open_page("browser-1", blank(), 1_000);
        tokio::pin!(operation);
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_millis(10)) => {}
            _ = &mut operation => panic!("openPage finished before caller cancellation"),
        }
    }
    assert_eq!(registry.pages("browser-1").await.expect("pages").len(), 2);
    assert!(root.page_handle("page-4").is_none());
}

#[tokio::test(start_paused = true)]
async fn open_page_deadline_includes_contended_operation_lock_acquisition() {
    let (launcher, registry) = registry();
    let root = start_with_launcher(&registry, &launcher).await;
    root.open_page_advance_ms.store(100, Ordering::SeqCst);

    let first_registry = Arc::clone(&registry);
    let first =
        tokio::spawn(async move { first_registry.open_page("browser-1", blank(), 1_000).await });
    // Let the spawned operation insert page-2 and hold the entry lock in its deterministic stage.
    tokio::time::sleep(Duration::from_millis(1)).await;
    let error = registry
        .open_page("browser-1", blank(), 1)
        .await
        .expect_err("lock acquisition deadline");
    assert_eq!(
        error.to_string(),
        "browser openPage in browser-1 timed out after 1 ms."
    );
    assert!(root.page_handle("page-2").is_some());
    assert!(root.page_handle("page-3").is_none());

    let opened = first.await.expect("first task").expect("first openPage");
    assert_eq!(opened.id, "page-2");
    assert_eq!(registry.pages("browser-1").await.expect("pages").len(), 2);
}

#[tokio::test(start_paused = true)]
async fn select_and_resize_deadlines_cover_each_stage_without_partial_geometry() {
    let (launcher, registry) = registry();
    let root = start_with_launcher(&registry, &launcher).await;
    let second = registry
        .open_page("browser-1", blank(), 1_000)
        .await
        .expect("second");
    assert_eq!(second.id, "page-2");
    let second_handle = root.page_handle("page-2").expect("second handle");
    let original = ViewportSpec::default();

    root.select_primary_advance_ms.store(50, Ordering::SeqCst);
    let error = registry
        .select_primary_page_with_timeout("browser-1", "page-2", 1)
        .await
        .expect_err("selection stage deadline");
    assert_eq!(
        error.to_string(),
        "browser selectPage in browser-1 timed out after 1 ms."
    );
    root.select_primary_advance_ms.store(0, Ordering::SeqCst);
    assert!(registry.pages("browser-1").await.expect("pages")[0].primary);

    second_handle
        .viewport_read_advance_ms
        .store(50, Ordering::SeqCst);
    let error = registry
        .resize_patch_action_with_timeout(
            "browser-1",
            Some("page-2"),
            ViewportPatch {
                width: Some(800),
                ..ViewportPatch::default()
            },
            1,
        )
        .await
        .expect_err("viewport merge deadline");
    assert_eq!(
        error.to_string(),
        "browser resize in browser-1 timed out after 1 ms."
    );
    second_handle
        .viewport_read_advance_ms
        .store(0, Ordering::SeqCst);

    second_handle.resize_advance_ms.store(50, Ordering::SeqCst);
    let requested = ViewportSpec {
        width: 800,
        height: 600,
        device_scale_factor: 2.0,
    };
    let error = registry
        .resize_action_with_timeout("browser-1", Some("page-2"), requested, 1)
        .await
        .expect_err("CDP resize stage deadline");
    assert_eq!(
        error.to_string(),
        "browser resize in browser-1 timed out after 1 ms."
    );
    second_handle.resize_advance_ms.store(0, Ordering::SeqCst);
    let selected = registry
        .page("browser-1", "page-2")
        .await
        .expect("selected");
    assert_eq!(
        selected.current_viewport().await.expect("viewport"),
        original
    );

    let zero = registry
        .resize_action_with_timeout("browser-1", Some("page-2"), requested, 0)
        .await
        .expect_err("zero budget");
    assert_eq!(
        zero.to_string(),
        "browser resize in browser-1 timed out after 0 ms."
    );

    let resized = registry
        .resize_action_with_timeout("browser-1", Some("page-2"), requested, 1_000)
        .await
        .expect("resize within budget");
    assert_eq!(resized.viewport, requested);
}

#[tokio::test(start_paused = true)]
async fn legacy_handles_refuse_every_nondefault_fallback_instead_of_dropping_it() {
    let inner = Arc::new(StubHandle::new("legacy"));
    let legacy = LegacyHandle::new(Arc::clone(&inner));

    let modifiers = KeyModifiers::default();
    legacy
        .click_modified_with_dialog(
            "#go",
            MouseButton::Left,
            1,
            1_000,
            modifiers,
            DialogPolicy::Dismiss,
        )
        .await
        .expect("default modifier fallback remains compatible");
    // The fully default modified seam still performs the original click.
    assert_eq!(inner.clicks.lock().expect("clicks").len(), 1);

    let error = legacy
        .click_modified_with_dialog(
            "#go",
            MouseButton::Left,
            1,
            1_000,
            KeyModifiers {
                ctrl: true,
                ..KeyModifiers::default()
            },
            DialogPolicy::Dismiss,
        )
        .await
        .expect_err("modifier was not discarded");
    assert_eq!(
        error.to_string(),
        "browser modified click does not support these options on this legacy handle."
    );
    let error = legacy
        .click_with_dialog("#go", MouseButton::Left, 1, 1_000, DialogPolicy::Accept)
        .await
        .expect_err("accept was not dismissed");
    assert_eq!(
        error.to_string(),
        "browser click does not support a non-default dialog policy on this legacy handle."
    );
    assert_eq!(inner.clicks.lock().expect("clicks").len(), 1);

    let error = legacy
        .type_into_with_dialog(
            "#field",
            "x",
            1_000,
            DialogPolicy::Prompt("answer".to_string()),
        )
        .await
        .expect_err("typing dialog was not dismissed");
    assert_eq!(
        error.to_string(),
        "browser selector typing does not support a non-default dialog policy on this legacy handle."
    );
    let error = legacy
        .press_key_with_dialog(
            &KeySpec::parse("Enter").expect("Enter"),
            1_000,
            DialogPolicy::Accept,
        )
        .await
        .expect_err("key dialog was not dismissed");
    assert_eq!(
        error.to_string(),
        "browser keyboard input does not support a non-default dialog policy on this handle."
    );
    let error = legacy
        .type_text_with_dialog(
            &TypeTextSpec {
                selector: None,
                text: "x".to_string(),
            },
            1_000,
            DialogPolicy::Accept,
        )
        .await
        .expect_err("focused typing dialog was not dismissed");
    assert_eq!(
        error.to_string(),
        "browser focused typing does not support a non-default dialog policy on this handle."
    );
    assert!(inner.typed.lock().expect("typed").is_empty());
    assert!(inner.key_plans.lock().expect("keys").is_empty());

    let container = ScrollSpec {
        container: Some("#panel".to_string()),
        to: ScrollTarget::Bottom,
        ..ScrollSpec::default()
    };
    let error = legacy
        .scroll_with_timeout(&container, 1_000)
        .await
        .expect_err("container was not silently treated as document scroll");
    assert_eq!(
        error.to_string(),
        "browser inner-container scrolling is not supported by this legacy instance handle."
    );

    let mut delayed = LegacyHandle::new(Arc::clone(&inner));
    delayed.scroll_delay_ms = 50;
    let error = delayed
        .scroll_with_timeout(&ScrollSpec::default(), 1)
        .await
        .expect_err("scroll wrapper deadline");
    assert_eq!(error.to_string(), "timed out after 1 ms");

    delayed.resize_delay_ms = 50;
    let requested = ViewportSpec {
        width: 800,
        height: 600,
        device_scale_factor: 2.0,
    };
    let error = delayed
        .resize_with_timeout(requested, 1)
        .await
        .expect_err("resize wrapper deadline");
    assert_eq!(error.to_string(), "browser resize timed out after 1 ms.");
    assert_eq!(
        inner.current_viewport().await.expect("legacy viewport"),
        ViewportSpec::default()
    );
}

#[tokio::test]
async fn legacy_attachment_fallbacks_and_rust_spec_shapes_are_explicit() {
    let fixture = Fixture::new("upload-api");
    let first = fixture.write("first.txt", "first");
    let second = fixture.write("second.txt", "second");
    let canonical_first = std::fs::canonicalize(&first).expect("canonical first");
    let canonical_second = std::fs::canonicalize(&second).expect("canonical second");

    let singular = FileInputSpec {
        selector: "#upload".to_string(),
        path: first.clone(),
    };
    // This exact return type is the legacy Rust source-compatibility contract.
    let validated: PathBuf = singular.validate().expect("singular validation");
    assert_eq!(validated, canonical_first);
    let batch = FileInputBatchSpec {
        selector: "#upload".to_string(),
        paths: vec![first.clone(), second.clone()],
    };
    assert_eq!(
        batch.validate().expect("batch validation"),
        vec![canonical_first.clone(), canonical_second.clone()]
    );

    let inner = Arc::new(StubHandle::new("legacy-upload"));
    let legacy = LegacyHandle::new(Arc::clone(&inner));
    let error = legacy
        .attach_file_with_dialog(&singular, 1_000, DialogPolicy::Accept)
        .await
        .expect_err("attachment accept was not dismissed");
    assert_eq!(
        error.to_string(),
        "browser file attachment does not support a non-default dialog policy on this handle."
    );
    let error = legacy
        .attach_files_with_dialog(&batch, 1_000, DialogPolicy::Dismiss)
        .await
        .expect_err("multi-file vector was not silently collapsed");
    assert_eq!(
        error.to_string(),
        "browser file attachment does not support this file count or dialog policy on this handle."
    );
    assert!(inner.attachments.lock().expect("attachments").is_empty());

    let one = FileInputBatchSpec {
        selector: "#upload".to_string(),
        paths: vec![first],
    };
    legacy
        .attach_files_with_dialog(&one, 1_000, DialogPolicy::Dismiss)
        .await
        .expect("single vector delegates to legacy singular attach");
    assert_eq!(
        inner.attachments.lock().expect("attachments").clone(),
        vec![("#upload".to_string(), canonical_first)]
    );
}
