//! Public S5/S6 page integration over the deterministic stub engine. The browser core's own
//! `browser_pages.rs` pins the registry contracts; this file pins the public tool doors, including
//! selected-page capture geometry and the single live per-call timeout.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use futures_util::future::{BoxFuture, FutureExt as _, ready};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use typecrate_harness::config::BrowserOptions;
use typecrate_harness::ports::BrowserHost;
use typecrate_harness::tools::browser::gate::GatePosture;
use typecrate_harness::tools::browser::instances::{
    BrowserRegistry, InstanceRequest, InstanceStartOptions,
};
use typecrate_harness::tools::browser::stub::{StubHandle, StubLauncher, StubSession};
use typecrate_harness::tools::browser::{
    BrowserLogReceipt, BrowserObservability, BrowserSession, BrowserStateSaveReceipt,
    BrowserStorageState, CaptureSpec, CapturedImage, ColorScheme, DocumentSize, EngineError,
    InstanceHandle, InstanceLauncher, LaunchSpec, LogKind, OpenRequest, PageInfo, PageSource,
    PopupPosture, STATE_JSON_MAX_BYTES, SettleRequest, StateCookie, StateEntry, StateOrigin,
    StateSameSite, ViewportSpec, WaitUntil, read_storage_state,
};
use typecrate_harness::tools::surface::SurfaceRouter;
use typecrate_harness::tools::{
    browser_tool, screenshot, user_attach, user_click, user_press, user_type,
};

fn posture() -> GatePosture {
    GatePosture {
        allow_private_hosts: false,
        allowed_hosts: vec!["example.com".to_owned()],
        resolver: typecrate_harness::tools::ssrf::Resolver::unavailable(),
    }
}

fn registry() -> (Arc<StubLauncher>, BrowserRegistry<StubLauncher>) {
    let launcher = Arc::new(StubLauncher::default());
    let registry = BrowserRegistry::new_legacy(Arc::clone(&launcher), posture(), 4);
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

async fn token() -> CancellationToken {
    CancellationToken::new()
}

fn router() -> SurfaceRouter {
    SurfaceRouter::new()
}

fn options() -> BrowserOptions {
    BrowserOptions {
        executable: None,
        endpoint: None,
        headless: true,
        no_sandbox: false,
        allow_private_hosts: false,
        allowed_hosts: vec!["example.com".to_owned()],
        max_bytes: 0,
        max_tiles: 4,
        timeout_ms: 30_000,
        max_concurrency: 2,
        max_instances: 4,
    }
}

/// A recording session used only by the public screenshot integration tests. It delegates the
/// stub's capture mechanics while exposing the actual viewport and an optional pending capture.
struct RecordingSession {
    inner: StubSession,
    viewport: Mutex<ViewportSpec>,
    document: DocumentSize,
    captures: Mutex<Vec<CaptureSpec>>,
    settles: Mutex<Vec<SettleRequest>>,
    viewport_reads: AtomicBool,
    pending_capture: AtomicBool,
}

impl RecordingSession {
    fn new(viewport: ViewportSpec, document: DocumentSize, pending_capture: bool) -> Self {
        let request = OpenRequest {
            source: PageSource::Html {
                html: "<html><body>fixture</body></html>".to_owned(),
                base_url: None,
            },
            viewport,
            wait_until: WaitUntil::Load,
            delay_ms: 0,
            color_scheme: ColorScheme::Light,
            timeout_ms: 30_000,
        };
        Self {
            inner: StubSession::new(request),
            viewport: Mutex::new(viewport),
            document,
            captures: Mutex::new(Vec::new()),
            settles: Mutex::new(Vec::new()),
            viewport_reads: AtomicBool::new(false),
            pending_capture: AtomicBool::new(pending_capture),
        }
    }
}

impl BrowserSession for RecordingSession {
    fn capture(&self, spec: &CaptureSpec) -> BoxFuture<'_, Result<CapturedImage, EngineError>> {
        self.captures.lock().expect("captures").push(spec.clone());
        if self.pending_capture.load(Ordering::SeqCst) {
            async { std::future::pending::<Result<CapturedImage, EngineError>>().await }.boxed()
        } else {
            self.inner.capture(spec)
        }
    }

    fn settle(&self, wait: &SettleRequest) -> BoxFuture<'_, Result<(), EngineError>> {
        self.settles.lock().expect("settles").push(wait.clone());
        self.inner.settle(wait)
    }

    fn measure(&self) -> BoxFuture<'_, Result<DocumentSize, EngineError>> {
        ready(Ok::<DocumentSize, EngineError>(self.document)).boxed()
    }

    fn set_viewport(&self, width: u32, height: u32) -> BoxFuture<'_, Result<(), EngineError>> {
        if let Ok(mut viewport) = self.viewport.lock() {
            viewport.width = width;
            viewport.height = height;
        }
        self.inner.set_viewport(width, height)
    }

    fn current_viewport(&self) -> BoxFuture<'_, Result<ViewportSpec, EngineError>> {
        self.viewport_reads.store(true, Ordering::SeqCst);
        let viewport = *self.viewport.lock().expect("viewport");
        ready(Ok::<ViewportSpec, EngineError>(viewport)).boxed()
    }

    fn scroll_to(&self, x: f64, y: f64) -> BoxFuture<'_, Result<(), EngineError>> {
        self.inner.scroll_to(x, y)
    }

    fn scroll_offset(&self) -> BoxFuture<'_, Result<(f64, f64), EngineError>> {
        self.inner.scroll_offset()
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
}

struct RecordingHost {
    session: Arc<RecordingSession>,
}

impl BrowserHost for RecordingHost {
    fn open(
        &self,
        request: &OpenRequest,
    ) -> BoxFuture<'_, Result<Box<dyn BrowserSession>, EngineError>> {
        ready(Ok::<Box<dyn BrowserSession>, EngineError>(
            Box::new(StubSession::new(request.clone())) as Box<dyn BrowserSession>,
        ))
        .boxed()
    }

    fn instance(&self, _id: &str) -> Option<Arc<dyn BrowserSession>> {
        Some(self.session.clone())
    }

    fn shutdown(&self) -> BoxFuture<'_, ()> {
        ready(()).boxed()
    }
}

struct Fixture(PathBuf);

impl Fixture {
    fn new(name: &str) -> Self {
        let root = typecrate_harness::package_root::repo_root()
            .join("Temp")
            .join("typecrate-harness")
            .join("a42-public-pages")
            .join(format!("{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).expect("fixture root");
        Self(root)
    }

    fn file(&self, name: &str, bytes: &[u8]) -> PathBuf {
        let path = self.0.join(name);
        std::fs::write(&path, bytes).expect("fixture file");
        path
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A launcher that opens one kept popup during the start operation, making the public
/// `popupOpened` receipt observable without sleeping or a live Chromium.
struct PopupLauncher {
    inner: Arc<StubLauncher>,
}

impl InstanceLauncher for PopupLauncher {
    fn launch(
        &self,
        spec: &LaunchSpec,
    ) -> BoxFuture<'_, Result<Box<dyn InstanceHandle>, EngineError>> {
        self.inner.launch(spec)
    }

    fn launch_with_popup_posture(
        &self,
        spec: &LaunchSpec,
        popup_posture: PopupPosture,
    ) -> BoxFuture<'_, Result<Box<dyn InstanceHandle>, EngineError>> {
        let inner = Arc::clone(&self.inner);
        let spec = spec.clone();
        async move {
            let handle = inner
                .launch_with_popup_posture(&spec, popup_posture)
                .await?;
            if popup_posture == PopupPosture::Keep {
                let root = inner
                    .last_handle
                    .lock()
                    .expect("last handle")
                    .clone()
                    .expect("root handle");
                root.open_popup("https://example.com/popup", "Popup")
                    .await?;
            }
            Ok(handle)
        }
        .boxed()
    }
}

#[tokio::test]
async fn public_start_keep_lists_pages_and_projects_bounded_popup_opened() {
    let inner = Arc::new(StubLauncher::default());
    let launcher = Arc::new(PopupLauncher {
        inner: Arc::clone(&inner),
    });
    let registry = BrowserRegistry::new_legacy(launcher, posture(), 4);
    let started = browser_tool::run(
        &registry,
        &json!({"action":"start","popups":"keep"}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("kept start");

    assert_eq!(started["id"], json!("browser-1"));
    assert_eq!(
        started["popupOpened"],
        json!([{"pageId":"page-2","url":"https://example.com/popup"}])
    );

    let pages = browser_tool::run(
        &registry,
        &json!({"action":"pages","id":"browser-1"}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("page list");
    assert_eq!(
        pages,
        json!({"pages":[
            {"id":"page-1","url":"about:blank","title":"","primary":true},
            {"id":"page-2","url":"https://example.com/popup","title":"Popup","primary":false}
        ]})
    );
}

#[tokio::test]
async fn public_page_kill_promotes_and_distinguishes_unknown_and_closed_ids() {
    let (launcher, registry) = registry();
    registry
        .start_with_options(
            InstanceRequest::default(),
            InstanceStartOptions::with_popup_posture(PopupPosture::Keep),
        )
        .await
        .expect("start");
    let root = last_handle(&launcher);
    root.open_popup("https://example.com/two", "Two")
        .await
        .expect("second page");
    root.open_popup("https://example.com/three", "Three")
        .await
        .expect("third page");

    let killed = browser_tool::run(
        &registry,
        &json!({"action":"kill","id":"browser-1","page":"page-2"}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("nonprimary page kill");
    assert_eq!(
        killed,
        json!({"id":"browser-1","pageId":"page-2","primaryPageId":"page-1","instanceClosed":false,"killed":true})
    );

    let closed = browser_tool::run(
        &registry,
        &json!({"action":"kill","id":"browser-1","page":"page-2"}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect_err("closed page id");
    assert_eq!(
        closed,
        "browser page \"page-2\" is closed; page ids are never reused."
    );
    let unknown = browser_tool::run(
        &registry,
        &json!({"action":"kill","id":"browser-1","page":"page-99"}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect_err("unknown page id");
    assert_eq!(
        unknown,
        "browser has no page \"page-99\"; action \"pages\" reports the live page ids."
    );

    let promoted = browser_tool::run(
        &registry,
        &json!({"action":"kill","id":"browser-1","page":"page-1"}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("primary promotion");
    assert_eq!(promoted["primaryPageId"], json!("page-3"));
    assert_eq!(promoted["instanceClosed"], json!(false));

    let last = browser_tool::run(
        &registry,
        &json!({"action":"kill","id":"browser-1","page":"page-3"}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("last page closes instance");
    assert_eq!(last["primaryPageId"], Value::Null);
    assert_eq!(last["instanceClosed"], json!(true));
    assert!(registry.list().await.is_empty());
}

#[tokio::test]
async fn public_page_selection_drives_input_history_resize_and_capture() {
    let fixture = Fixture::new("selected");
    let (launcher, registry) = registry();
    registry
        .start_with_popup_posture(InstanceRequest::default(), PopupPosture::Keep)
        .await
        .expect("start");
    let root = last_handle(&launcher);
    root.open_popup("https://example.com/second", "Second")
        .await
        .expect("second page");
    let second = root.page_handle("page-2").expect("second handle");
    second
        .navigate_url("https://example.com/second", 30_000)
        .await
        .expect("second document");
    *second.title.lock().expect("title") = "Second".to_owned();
    second.script_snapshot("second document");

    let clicked = user_click::click(
        &registry,
        &json!({"browserId":"browser-1","page":"page-2","selector":"#go"}),
        Some(&router()),
        &token().await,
    )
    .await
    .expect("selected click");
    assert_eq!(clicked["pageId"], json!("page-2"));
    assert_eq!(clicked["primary"], json!(false));
    assert_eq!(clicked["url"], json!("https://example.com/second"));
    assert_eq!(second.clicks.lock().expect("clicks").len(), 1);
    assert!(root.clicks.lock().expect("root clicks").is_empty());

    let typed = user_type::type_into(
        &registry,
        &json!({"browserId":"browser-1","page":"page-2","selector":"#field","text":"x"}),
        Some(&router()),
        &token().await,
    )
    .await
    .expect("selected type");
    assert_eq!(typed["typed"], json!(true));
    assert_eq!(second.typed.lock().expect("typed").len(), 1);
    assert!(root.typed.lock().expect("root typed").is_empty());

    let pressed = user_press::press(
        &registry,
        &json!({"browserId":"browser-1","page":"page-2","key":"a"}),
        Some(&router()),
        &token().await,
    )
    .await
    .expect("selected key");
    assert_eq!(pressed["pressed"], json!(true));
    assert_eq!(second.key_plans.lock().expect("key plans").len(), 1);

    let focused = user_type::type_into(
        &registry,
        &json!({"browserId":"browser-1","page":"page-2","text":"z","pressEnter":true}),
        Some(&router()),
        &token().await,
    )
    .await
    .expect("focused typing on selected page");
    assert_eq!(focused["typed"], json!(true));
    assert_eq!(
        second.focused_typed.lock().expect("focused typed").clone(),
        vec![(None, "z".to_owned())]
    );
    assert_eq!(
        second.entered.lock().expect("entered").clone(),
        vec![String::new()]
    );

    let file = fixture.file("upload.txt", b"upload");
    let attached = user_attach::attach(
        &registry,
        &json!({"browserId":"browser-1","page":"page-2","selector":"#file","path":file}),
        Some(&router()),
        Path::new("."),
        false,
        &token().await,
    )
    .await
    .expect("selected attachment");
    assert_eq!(attached["attached"], json!(true));
    assert_eq!(second.attachments.lock().expect("attachments").len(), 1);

    let hovered = browser_tool::run(
        &registry,
        &json!({"action":"hover","id":"browser-1","page":"page-2","selector":"#hover"}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("selected hover");
    assert_eq!(hovered["hovered"], json!(true));
    assert_eq!(second.hovers.lock().expect("hovers").len(), 1);

    let dragged = browser_tool::run(
        &registry,
        &json!({"action":"drag","id":"browser-1","page":"page-2","source":"#a","target":"#b"}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("selected drag");
    assert_eq!(dragged["dragged"], json!(true));
    assert_eq!(second.drags.lock().expect("drags").len(), 1);

    second.scroll_to(10.0, 20.0).await.expect("scroll origin");
    let scrolled = browser_tool::run(
        &registry,
        &json!({"action":"scroll","id":"browser-1","page":"page-2","to":"top"}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("selected scroll");
    assert_eq!(scrolled["pageId"], json!("page-2"));
    assert_eq!(scrolled["scrollY"], json!(0.0));

    let navigated = browser_tool::run(
        &registry,
        &json!({"action":"navigate","id":"browser-1","page":"page-2","url":"https://example.com/next"}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("selected navigation");
    assert_eq!(navigated["pageId"], json!("page-2"));
    assert_eq!(navigated["url"], json!("https://example.com/next"));
    assert_eq!(root.url.lock().expect("root url").as_str(), "about:blank");

    let back = browser_tool::run(
        &registry,
        &json!({"action":"back","id":"browser-1","page":"page-2"}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("selected back");
    assert_eq!(back["url"], json!("https://example.com/second"));
    assert_eq!(back["pageId"], json!("page-2"));
    assert_eq!(back["navigating"], json!(false));
    let forward = browser_tool::run(
        &registry,
        &json!({"action":"forward","id":"browser-1","page":"page-2"}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("selected forward");
    assert_eq!(forward["url"], json!("https://example.com/next"));
    let reloaded = browser_tool::run(
        &registry,
        &json!({"action":"reload","id":"browser-1","page":"page-2"}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("selected reload");
    assert_eq!(reloaded["url"], json!("https://example.com/next"));
    assert_eq!(second.reloads.load(std::sync::atomic::Ordering::SeqCst), 1);

    let resized = browser_tool::run(
        &registry,
        &json!({"action":"resize","id":"browser-1","page":"page-2","viewport":{"width":800,"height":600,"deviceScaleFactor":2}}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("selected resize");
    assert_eq!(
        resized["viewport"],
        json!({"width":800,"height":600,"deviceScaleFactor":2.0})
    );
    assert_eq!(
        second.current_viewport().await.expect("actual viewport"),
        ViewportSpec {
            width: 800,
            height: 600,
            device_scale_factor: 2.0
        }
    );

    second.script_snapshot("second document");
    let snapshot = browser_tool::run(
        &registry,
        &json!({"action":"snapshot","id":"browser-1","page":"page-2"}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("selected snapshot");
    assert_eq!(snapshot["content"], json!("second document"));
    assert_eq!(snapshot["pageId"], json!("page-2"));

    let captured = screenshot::capture_with_registry(
        None,
        Some(&registry),
        &options(),
        &json!({"browserId":"browser-1","page":"page-2","delayMs":0,"timeoutMs":120000}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("selected capture");
    assert_eq!(captured["content"], json!(""));
    assert!(second.captures.load(std::sync::atomic::Ordering::SeqCst) > 0);
    assert_eq!(root.captures.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert_eq!(
        root.current_viewport().await.expect("primary geometry"),
        ViewportSpec::default()
    );
    assert_eq!(
        second.current_viewport().await.expect("selected geometry"),
        ViewportSpec {
            width: 800,
            height: 600,
            device_scale_factor: 2.0,
        }
    );
}

#[tokio::test]
async fn live_capture_reads_the_actual_session_viewport() {
    let viewport = ViewportSpec {
        width: 800,
        height: 600,
        device_scale_factor: 2.0,
    };
    let session = Arc::new(RecordingSession::new(
        viewport,
        DocumentSize {
            width: 800,
            height: 600,
        },
        false,
    ));
    let host = Arc::new(RecordingHost {
        session: Arc::clone(&session),
    });
    let host_trait: Arc<dyn BrowserHost> = host;
    let captured = screenshot::capture(
        Some(&host_trait),
        &options(),
        &json!({"browserId":"browser-1","delayMs":0,"timeoutMs":1000}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("live capture");

    assert_eq!(captured["content"], json!(""));
    assert!(session.viewport_reads.load(Ordering::SeqCst));
    assert_eq!(session.settles.lock().expect("settles").len(), 1);
    assert!(!session.captures.lock().expect("captures").is_empty());
}

#[tokio::test(flavor = "current_thread")]
async fn live_capture_public_timeout_bounds_the_underlying_capture() {
    tokio::time::pause();
    let session = Arc::new(RecordingSession::new(
        ViewportSpec::default(),
        DocumentSize {
            width: 1280,
            height: 720,
        },
        true,
    ));
    let host = Arc::new(RecordingHost {
        session: Arc::clone(&session),
    });
    let host_trait: Arc<dyn BrowserHost> = host;
    let error = screenshot::capture(
        Some(&host_trait),
        &options(),
        &json!({"browserId":"browser-1","delayMs":0,"timeoutMs":1000}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect_err("the public timeout must expire the pending capture");

    assert_eq!(error, "screenshot of browser-1 timed out after 1000 ms.");
    assert_eq!(session.settles.lock().expect("settles").len(), 1);
    assert!(!session.captures.lock().expect("captures").is_empty());
}

/// Start the deterministic two-page fixture used by the S8/S10 public doors.
async fn two_page_registry() -> (
    BrowserRegistry<StubLauncher>,
    Arc<StubHandle>,
    Arc<StubHandle>,
) {
    let (launcher, registry) = registry();
    registry
        .start_with_popup_posture(InstanceRequest::default(), PopupPosture::Keep)
        .await
        .expect("start two-page instance");
    let root = last_handle(&launcher);
    root.open_popup("https://example.com/second", "Second")
        .await
        .expect("second page");
    let second = root.page_handle("page-2").expect("selected page handle");
    (registry, root, second)
}

fn empty_log_receipt(kind: LogKind) -> Value {
    json!({
        "kind": kind.as_str(),
        "entries": [],
        "droppedEntries": 0,
        "droppedBytes": 0,
        "truncated": false,
    })
}

fn credential_state() -> BrowserStorageState {
    BrowserStorageState {
        cookies: vec![StateCookie {
            name: "session".to_owned(),
            value: "cookie-secret".to_owned(),
            domain: "example.com".to_owned(),
            path: "/".to_owned(),
            expires: -1.0,
            http_only: true,
            secure: true,
            same_site: Some(StateSameSite::Strict),
        }],
        origins: vec![StateOrigin {
            origin: "https://example.com".to_owned(),
            local_storage: vec![StateEntry {
                name: "token".to_owned(),
                value: "local-secret".to_owned(),
            }],
        }],
    }
}

#[tokio::test]
async fn public_logs_project_all_streams_with_redaction_and_single_drain() {
    let (_registry, root, second) = two_page_registry().await;
    let raw = "https://user:password@example.com/path?token=query-secret#fragment-secret";
    root.record_log(LogKind::Console, "first console", Some(raw.to_owned()));
    second.record_log(LogKind::Console, "second console", None);
    second.record_log(
        LogKind::Errors,
        "failed https://user:password@example.com/path?token=query-secret#fragment-secret",
        Some(raw.to_owned()),
    );
    second.record_log(LogKind::Requests, "GET", Some(raw.to_owned()));

    let console = browser_tool::run(
        &_registry,
        &json!({"action":"logs","id":"browser-1","kind":"console","page":"page-2"}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("console drain");
    assert_eq!(
        console,
        json!({
            "kind":"console",
            "entries":[
                {"sequence":1,"pageId":"page-1","message":"first console","url":"https://example.com/path","truncated":false},
                {"sequence":2,"pageId":"page-2","message":"second console","truncated":false}
            ],
            "droppedEntries":0,
            "droppedBytes":0,
            "truncated":false
        })
    );

    let errors = browser_tool::run(
        &_registry,
        &json!({"action":"logs","id":"browser-1","kind":"errors","page":"page-2"}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("selected error drain");
    assert_eq!(
        errors,
        json!({
            "kind":"errors",
            "entries":[{"sequence":3,"pageId":"page-2","message":"failed https://example.com/path","url":"https://example.com/path","truncated":false}],
            "droppedEntries":0,
            "droppedBytes":0,
            "truncated":false
        })
    );

    let requests = browser_tool::run(
        &_registry,
        &json!({"action":"logs","id":"browser-1","kind":"requests","page":"page-2"}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("selected request drain");
    assert_eq!(
        requests,
        json!({
            "kind":"requests",
            "entries":[{"sequence":4,"pageId":"page-2","message":"GET","url":"https://example.com/path","truncated":false}],
            "droppedEntries":0,
            "droppedBytes":0,
            "truncated":false
        })
    );

    let drained = browser_tool::run(
        &_registry,
        &json!({"action":"logs","id":"browser-1","kind":"console"}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("second console drain");
    assert_eq!(drained, empty_log_receipt(LogKind::Console));

    let encoded = serde_json::to_string(&json!([&console, &errors, &requests, &drained]))
        .expect("log receipts serialize");
    for secret in ["password", "query-secret", "fragment-secret"] {
        assert!(!encoded.contains(secret), "credential leaked: {secret}");
    }
}

#[tokio::test]
async fn public_logs_bound_response_and_preserve_core_argument_errors() {
    let (_registry, root, _second) = two_page_registry().await;
    root.record_log(LogKind::Errors, &"p".repeat(2000), None);
    root.record_log(LogKind::Errors, &"x".repeat(2000), None);

    // Establish the expected receipt independently through the accepted core drain API.
    let expected_observability = BrowserObservability::default();
    expected_observability.record(LogKind::Errors, "page-1", "p".repeat(2000), None);
    expected_observability.record(LogKind::Errors, "page-1", "x".repeat(2000), None);
    let expected = expected_observability
        .drain(LogKind::Errors, Some(500))
        .expect("independent bounded receipt");
    assert!(expected.encoded_len() <= 500);

    let bounded = browser_tool::run(
        &_registry,
        &json!({"action":"logs","id":"browser-1","kind":"errors","page":"page-1","maxBytes":500}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("bounded public drain");
    assert_eq!(bounded, json!(expected));
    assert!(serde_json::to_vec(&bounded).expect("bounded JSON").len() <= 500);
    let drained = browser_tool::run(
        &_registry,
        &json!({"action":"logs","id":"browser-1","kind":"errors","page":"page-1","maxBytes":500}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("drained ring");
    assert_eq!(drained, empty_log_receipt(LogKind::Errors));

    for (max_bytes, received) in [(0, "0"), (262145, "262145")] {
        let error = browser_tool::run(
            &_registry,
            &json!({"action":"logs","id":"browser-1","kind":"errors","maxBytes":max_bytes}),
            Path::new("."),
            &token().await,
        )
        .await
        .expect_err("log maxBytes bound");
        assert_eq!(
            error,
            format!("browser \"maxBytes\" must be between 1 and 262144; received {received}.")
        );
    }

    let floor_receipt = BrowserLogReceipt {
        kind: LogKind::Errors,
        entries: Vec::new(),
        dropped_entries: u64::MAX,
        dropped_bytes: u64::MAX,
        truncated: false,
    };
    let floor = floor_receipt.encoded_len();
    let error = browser_tool::run(
        &_registry,
        &json!({"action":"logs","id":"browser-1","kind":"errors","maxBytes":1}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect_err("core metadata floor");
    assert_eq!(
        error,
        format!("browser log maxBytes 1 is below the {floor}-byte receipt floor.")
    );

    let error = browser_tool::run(
        &_registry,
        &json!({"action":"logs","id":"browser-1","kind":"console","page":"page-99"}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect_err("unknown selected page");
    assert_eq!(
        error,
        "browser has no page \"page-99\"; action \"pages\" reports the live page ids."
    );

    let long_message = "z".repeat(2100);
    root.record_log(LogKind::Console, &long_message, None);
    let expected_observability = BrowserObservability::default();
    expected_observability.record(LogKind::Errors, "page-1", "p".repeat(2000), None);
    expected_observability.record(LogKind::Errors, "page-1", "x".repeat(2000), None);
    expected_observability.record(LogKind::Console, "page-1", long_message.clone(), None);
    let expected = expected_observability
        .drain(LogKind::Console, None)
        .expect("per-entry bounded receipt");
    let truncated = browser_tool::run(
        &_registry,
        &json!({"action":"logs","id":"browser-1","kind":"console"}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("per-entry public drain");
    assert_eq!(truncated, json!(expected));
    assert_eq!(
        truncated["entries"][0]["message"]
            .as_str()
            .expect("message")
            .len(),
        2048
    );
    assert_eq!(truncated["entries"][0]["truncated"], json!(true));

    for arguments in [
        json!({"action":"logs","id":"browser-1"}),
        json!({"action":"logs","id":"browser-1","kind":"invalid"}),
    ] {
        let error = browser_tool::run(&_registry, &arguments, Path::new("."), &token().await)
            .await
            .expect_err("invalid log kind");
        assert_eq!(
            error,
            "browser log kind must be \"console\", \"errors\", or \"requests\"."
        );
    }
}

#[tokio::test]
async fn public_state_save_load_project_counts_identity_without_credentials() {
    let (_registry, root, second) = two_page_registry().await;
    second
        .navigate_url("https://example.com/second", 30_000)
        .await
        .expect("selected origin");
    let state = credential_state();
    root.script_storage_state(state.clone());
    let fixture = Fixture::new("state-round-trip");
    let path = fixture.0.join("state.json");

    let saved = browser_tool::run(
        &_registry,
        &json!({"action":"state","id":"browser-1","op":"save","path":path,"page":"page-2"}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("selected state save");
    assert_eq!(
        saved,
        json!({
            "path":path,
            "cookieCount":1,
            "originCount":1,
            "localStorageCount":1,
            "pagesRead":2,
            "pagesSkipped":0,
            "filePagesSkipped":0,
            "id":"browser-1",
            "pageId":"page-2",
            "primary":false
        })
    );
    let saved_text = serde_json::to_string(&saved).expect("save receipt");
    for secret in ["cookie-secret", "local-secret"] {
        assert!(!saved_text.contains(secret));
    }
    assert_eq!(
        read_storage_state(&path).expect("saved credential file"),
        state
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let mode = std::fs::metadata(&path)
            .expect("saved state metadata")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600);
    }

    root.script_storage_state(BrowserStorageState::default());
    let loaded = browser_tool::run(
        &_registry,
        &json!({"action":"state","id":"browser-1","op":"load","path":path,"page":"page-2"}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("selected state load");
    assert_eq!(
        loaded,
        json!({
            "path":path,
            "cookieCount":1,
            "originCount":1,
            "localStorageCount":1,
            "pagesApplied":1,
            "id":"browser-1",
            "pageId":"page-2",
            "primary":false
        })
    );
    assert_eq!(root.storage_state(), state);

    root.script_storage_state(BrowserStorageState::default());
    let default_loaded = browser_tool::run(
        &_registry,
        &json!({"action":"state","id":"browser-1","op":"load","path":path}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("default state load");
    assert_eq!(default_loaded["id"], json!("browser-1"));
    assert_eq!(default_loaded["pageId"], json!("page-1"));
    assert_eq!(default_loaded["primary"], json!(true));
    assert_eq!(default_loaded["pagesApplied"], json!(1));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o640))
            .expect("existing state mode");
    }

    let default_saved = browser_tool::run(
        &_registry,
        &json!({"action":"state","id":"browser-1","op":"save","path":path}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("default state save");
    assert_eq!(
        default_saved,
        json!({
            "path":path,
            "cookieCount":1,
            "originCount":1,
            "localStorageCount":1,
            "pagesRead":2,
            "pagesSkipped":0,
            "filePagesSkipped":0,
            "id":"browser-1",
            "pageId":"page-1",
            "primary":true
        })
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let mode = std::fs::metadata(&path)
            .expect("existing state metadata")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o640);
    }
}

#[tokio::test]
async fn public_state_preserves_symlink_oversize_and_path_errors() {
    let (_registry, _root, _second) = two_page_registry().await;
    let fixture = Fixture::new("state-errors");

    let invalid = fixture.file(
        "invalid.json",
        b"{\"cookies\":[{\"name\":\"session\",\"value\":\"cookie-secret\"}",
    );
    let core_error = read_storage_state(&invalid)
        .expect_err("invalid credential JSON")
        .0;
    let error = browser_tool::run(
        &_registry,
        &json!({"action":"state","id":"browser-1","op":"load","path":invalid}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect_err("invalid state load");
    assert_eq!(error, core_error);
    assert!(!error.contains("cookie-secret"));

    let oversized = fixture.0.join("oversized.json");
    std::fs::write(&oversized, vec![b' '; STATE_JSON_MAX_BYTES + 1]).expect("oversized fixture");
    let error = browser_tool::run(
        &_registry,
        &json!({"action":"state","id":"browser-1","op":"load","path":oversized}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect_err("oversized state load");
    assert_eq!(
        error,
        format!("browser state JSON exceeds {STATE_JSON_MAX_BYTES} bytes.")
    );

    #[cfg(unix)]
    {
        let real = fixture.file("real.json", br#"{"cookies":[],"origins":[]}"#);
        let link = fixture.0.join("link.json");
        std::os::unix::fs::symlink(&real, &link).expect("state symlink");
        for op in ["load", "save"] {
            let error = browser_tool::run(
                &_registry,
                &json!({"action":"state","id":"browser-1","op":op,"path":link}),
                Path::new("."),
                &token().await,
            )
            .await
            .expect_err("symlink state path");
            assert_eq!(error, "browser state paths may not contain symbolic links.");
        }
    }

    let long_path = "x".repeat(4097);
    let error = browser_tool::run(
        &_registry,
        &json!({"action":"state","id":"browser-1","op":"save","path":long_path}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect_err("long state path");
    assert_eq!(
        error,
        "browser state path must be nonempty, at most 4096 UTF-8 bytes, and contain no NUL."
    );
    assert!(!error.contains(long_path.as_str()));

    let error = browser_tool::run(
        &_registry,
        &json!({"action":"state","id":"browser-1","op":"delete","path":"state.json"}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect_err("invalid state operation");
    assert_eq!(error, "browser state \"op\" must be \"save\" or \"load\".");

    let error = browser_tool::run(
        &_registry,
        &json!({"action":"state","id":"browser-1","op":"save"}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect_err("missing state path");
    assert_eq!(
        error,
        "browser state path must be nonempty, at most 4096 UTF-8 bytes, and contain no NUL."
    );
}

#[test]
fn public_state_save_projection_keeps_file_skip_evidence() {
    let page = PageInfo {
        id: "page-2".to_owned(),
        url: "file:///tmp/private.html".to_owned(),
        title: "Private".to_owned(),
        primary: false,
    };
    let receipt = BrowserStateSaveReceipt {
        path: PathBuf::from("state.json"),
        cookie_count: 0,
        origin_count: 0,
        local_storage_count: 0,
        pages_read: 0,
        pages_skipped: 1,
        file_pages_skipped: 1,
    };
    let projected = browser_tool::state_save_json("browser-1", &page, &receipt);
    assert_eq!(
        projected,
        json!({
            "path":"state.json",
            "cookieCount":0,
            "originCount":0,
            "localStorageCount":0,
            "pagesRead":0,
            "pagesSkipped":1,
            "filePagesSkipped":1,
            "id":"browser-1",
            "pageId":"page-2",
            "primary":false
        })
    );
    let encoded = projected.to_string();
    assert!(!encoded.contains("private.html"));
    assert!(!encoded.contains("Private"));
}

#[test]
fn public_logs_state_catalogue_bounds_and_final_docs() {
    assert_eq!(typecrate_harness::tools::catalogue::ENTRIES.len(), 48);
    let browser = typecrate_harness::tools::catalogue::find("browser").expect("browser row");
    let schema: Value = serde_json::from_str(browser.parameters_json).expect("browser schema");
    assert_eq!(
        schema["properties"]["action"]["enum"],
        json!([
            "start",
            "navigate",
            "list",
            "kill",
            "killAll",
            "snapshot",
            "scroll",
            "hover",
            "drag",
            "pages",
            "back",
            "forward",
            "reload",
            "resize",
            "logs",
            "state",
            "openPage",
            "wait",
            "selectPage",
            "selectOption",
            "clickAt"
        ])
    );
    assert_eq!(
        schema["properties"]["kind"]["enum"],
        json!(["console", "errors", "requests"])
    );
    assert_eq!(schema["properties"]["maxBytes"]["minimum"], json!(1));
    assert_eq!(schema["properties"]["maxBytes"]["maximum"], json!(262144));
    assert_eq!(schema["properties"]["maxBytes"]["default"], json!(8192));
    assert_eq!(schema["properties"]["op"]["enum"], json!(["save", "load"]));
    assert_eq!(schema["properties"]["path"]["maxLength"], json!(4096));
    for phrase in [
        "destructively drain",
        "256 entries",
        "2048-byte",
        "userinfo",
        "request headers, bodies, and cookies",
        "mode 0600",
        "8 MiB",
        "4096-byte path",
        "filePagesSkipped",
        "at most 8 pages",
        "1000-120000",
        "10000 ms",
        "512 characters",
        "16 MiB",
        "1-64 steps",
        "file://",
        "Start alone accepts the initial viewport",
        "browserId screenshot calls reject viewport",
    ] {
        assert!(
            browser.description.contains(phrase),
            "missing docs: {phrase}"
        );
    }

    let screenshot =
        typecrate_harness::tools::catalogue::find("screenshot").expect("screenshot row");
    for phrase in [
        "qualityReduced: true",
        "universal floor",
        "16,384 CSS pixels",
        "four band images",
        "20 MiB",
        "four-image",
    ] {
        assert!(
            screenshot.description.contains(phrase),
            "missing screenshot docs: {phrase}"
        );
    }
    let click = typecrate_harness::tools::catalogue::find("userClick").expect("click row");
    for phrase in ["click at detail 1", "click at detail 2", "dblclick"] {
        assert!(
            click.description.contains(phrase),
            "missing double-click docs: {phrase}"
        );
    }
}
