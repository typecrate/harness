//! Deterministic S5/S6 core tests over the stub engine. No Chromium or network is required.

use std::sync::Arc;

use typecrate_harness::tools::browser::capture::{
    CaptureScale, CaptureSpec, CaptureSpecKind, PageSource, ViewportSpec,
};
use typecrate_harness::tools::browser::gate::GatePosture;
use typecrate_harness::tools::browser::instances::{
    BrowserRegistry, ClickSpec, InstanceRequest, TypeSpec,
};
use typecrate_harness::tools::browser::snapshot::SnapshotSpec;
use typecrate_harness::tools::browser::stub::StubLauncher;
use typecrate_harness::tools::browser::{
    InstanceHandle, MAX_PAGES_PER_INSTANCE, MouseButton, PopupPosture,
};
use typecrate_harness::tools::ssrf::Resolver;

fn posture() -> GatePosture {
    GatePosture {
        allow_private_hosts: false,
        allowed_hosts: Vec::new(),
        resolver: Resolver::unavailable(),
    }
}

fn make_registry(launcher: Arc<StubLauncher>) -> BrowserRegistry<StubLauncher> {
    BrowserRegistry::new_legacy(launcher, posture(), 4)
}

fn url(value: &str) -> PageSource {
    PageSource::Url(value.to_string())
}

#[tokio::test]
async fn kept_popups_have_stable_ids_and_default_close_preserves_d5() {
    let launcher = Arc::new(StubLauncher::default());
    let registry = make_registry(Arc::clone(&launcher));
    registry
        .start_with_popup_posture(InstanceRequest::default(), PopupPosture::Keep)
        .await
        .expect("kept start");
    let root = launcher
        .last_handle
        .lock()
        .expect("root handle")
        .clone()
        .expect("root");

    let popup = root
        .open_popup("https://example.test/payment", "Payment")
        .await
        .expect("popup")
        .expect("kept popup");
    assert_eq!(popup.id, "page-2");
    assert_eq!(popup.url, "https://example.test/payment");
    assert!(!popup.primary);
    assert_eq!(
        root.popup_opened(),
        vec![typecrate_harness::tools::browser::PopupOpened::new(
            "page-2",
            "https://example.test/payment"
        )]
    );

    let pages = registry.pages("browser-1").await.expect("pages");
    assert_eq!(pages.len(), 2);
    assert_eq!(pages[0].id, "page-1");
    assert!(pages[0].primary);
    assert_eq!(pages[1].id, "page-2");

    let other = Arc::new(StubLauncher::default());
    let other_registry = make_registry(Arc::clone(&other));
    other_registry
        .start(InstanceRequest::default())
        .await
        .expect("start");
    let root = other
        .last_handle
        .lock()
        .expect("root handle")
        .clone()
        .expect("root");
    assert!(
        root.open_popup("https://example.test/closed", "Closed")
            .await
            .expect("closed popup")
            .is_none()
    );
    assert_eq!(
        root.operation_events().popup_closed,
        vec!["https://example.test/closed"]
    );
    assert_eq!(
        other_registry
            .pages("browser-1")
            .await
            .expect("pages")
            .len(),
        1
    );
}

#[tokio::test]
async fn selection_kill_promotion_and_last_close_are_distinct() {
    let launcher = Arc::new(StubLauncher::default());
    let registry = make_registry(Arc::clone(&launcher));
    registry
        .start_with_popup_posture(InstanceRequest::default(), PopupPosture::Keep)
        .await
        .expect("start");
    let root = launcher
        .last_handle
        .lock()
        .expect("root handle")
        .clone()
        .expect("root");
    root.open_popup("https://example.test/two", "Two")
        .await
        .expect("popup");
    // Keep mode is required for a retained popup; use an explicit page for the remaining
    // promotion assertions as well.
    let second = registry
        .open_page("browser-1", url("https://example.test/explicit"), 30_000)
        .await
        .expect("explicit page");
    assert_eq!(second.id, "page-3");

    let unknown = registry
        .page("browser-1", "page-99")
        .await
        .err()
        .expect("unknown");
    assert_eq!(
        unknown.to_string(),
        "browser has no page \"page-99\"; action \"pages\" reports the live page ids."
    );
    registry
        .kill_page("browser-1", "page-2")
        .await
        .expect("nonprimary kill");
    let closed = registry
        .page("browser-1", "page-2")
        .await
        .err()
        .expect("closed");
    assert_eq!(
        closed.to_string(),
        "browser page \"page-2\" is closed; page ids are never reused."
    );
    assert_ne!(unknown.to_string(), closed.to_string());
    let fourth = registry
        .open_page("browser-1", url("https://example.test/fourth"), 30_000)
        .await
        .expect("fourth page");
    assert_eq!(fourth.id, "page-4");

    let promoted = registry
        .kill_page("browser-1", "page-1")
        .await
        .expect("primary kill");
    assert_eq!(promoted.primary_page_id.as_deref(), Some("page-3"));
    assert!(!promoted.instance_closed);
    let pages = registry.pages("browser-1").await.expect("pages");
    assert_eq!(pages.len(), 2);
    assert_eq!(pages[0].id, "page-3");
    assert!(pages[0].primary);
    assert_eq!(pages[1].id, "page-4");
    registry
        .kill_page("browser-1", "page-4")
        .await
        .expect("nonprimary second kill");

    let last = registry
        .kill_page("browser-1", "page-3")
        .await
        .expect("last kill");
    assert!(last.instance_closed);
    assert_eq!(last.primary_page_id, None);
    assert!(registry.list().await.is_empty());
}

#[tokio::test]
async fn pages_isolate_documents_but_share_auth_and_history_is_per_page() {
    let launcher = Arc::new(StubLauncher::default());
    let registry = make_registry(Arc::clone(&launcher));
    let mut input = InstanceRequest::default();
    input.url = Some("https://example.test/a".to_string());
    registry.start(input).await.expect("start");
    let root = launcher
        .last_handle
        .lock()
        .expect("root handle")
        .clone()
        .expect("root");
    root.set_auth("session=shared");
    let second = registry
        .open_page("browser-1", url("https://example.test/b"), 30_000)
        .await
        .expect("second page");
    assert_eq!(second.id, "page-2");
    let second_handle = root.page_handle("page-2").expect("raw second page");
    let selected = registry.page("browser-1", "page-2").await.expect("select");
    assert_eq!(second_handle.auth(), "session=shared");
    assert_eq!(
        selected.url().await.expect("selected url"),
        "https://example.test/b"
    );

    let mut navigate = InstanceRequest::default();
    navigate.url = Some("https://example.test/a2".to_string());
    registry
        .navigate_page("browser-1", "page-2", navigate)
        .await
        .expect("navigate second");
    let primary = registry.page("browser-1", "page-1").await.expect("primary");
    assert_eq!(
        primary.url().await.expect("primary url"),
        "https://example.test/a"
    );
    assert_eq!(
        second_handle.url().await.expect("second url"),
        "https://example.test/a2"
    );

    let back = registry
        .back_page("browser-1", "page-2")
        .await
        .expect("back");
    assert_eq!(back.page.url, "https://example.test/b");
    let forward = registry
        .forward_page("browser-1", "page-2")
        .await
        .expect("forward");
    assert_eq!(forward.page.url, "https://example.test/a2");
    let reloaded = registry
        .reload_page("browser-1", "page-2")
        .await
        .expect("reload");
    assert_eq!(reloaded.page.url, "https://example.test/a2");
    assert_eq!(
        second_handle
            .reloads
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
}

#[tokio::test]
async fn resize_updates_cached_geometry_and_enforces_the_page_cap() {
    let launcher = Arc::new(StubLauncher::default());
    let registry = make_registry(Arc::clone(&launcher));
    registry
        .start(InstanceRequest::default())
        .await
        .expect("start");
    let resized = registry
        .resize(
            "browser-1",
            ViewportSpec {
                width: 800,
                height: 600,
                device_scale_factor: 2.0,
            },
        )
        .await
        .expect("resize");
    assert_eq!(resized.viewport.width, 800);
    assert_eq!(resized.viewport.height, 600);
    assert_eq!(resized.viewport.device_scale_factor, 2.0);
    assert_eq!(
        registry
            .current_viewport("browser-1")
            .await
            .expect("viewport"),
        ViewportSpec {
            width: 800,
            height: 600,
            device_scale_factor: 2.0,
        }
    );

    let invalid = registry
        .resize(
            "browser-1",
            ViewportSpec {
                width: 800,
                height: 600,
                device_scale_factor: 0.5,
            },
        )
        .await
        .expect_err("DPR bound");
    assert_eq!(
        invalid.to_string(),
        "viewport deviceScaleFactor must be between 1 and 3."
    );
    assert_eq!(
        registry
            .current_viewport("browser-1")
            .await
            .expect("viewport"),
        resized.viewport
    );

    for expected in 2..=MAX_PAGES_PER_INSTANCE {
        let page = registry
            .open_page(
                "browser-1",
                url(&format!("https://example.test/{expected}")),
                30_000,
            )
            .await
            .expect("page within cap");
        assert_eq!(page.id, format!("page-{expected}"));
    }
    let error = registry
        .open_page("browser-1", url("https://example.test/overflow"), 30_000)
        .await
        .expect_err("cap");
    assert_eq!(
        error.to_string(),
        "browser instance keeps at most 8 pages; close a page before opening another."
    );
}

#[tokio::test]
async fn selection_adapters_route_interactions_capture_and_observation() {
    let launcher = Arc::new(StubLauncher::default());
    let registry = make_registry(Arc::clone(&launcher));
    registry
        .start_with_popup_posture(InstanceRequest::default(), PopupPosture::Keep)
        .await
        .expect("start");
    let root = launcher
        .last_handle
        .lock()
        .expect("root handle")
        .clone()
        .expect("root");
    root.open_popup("https://example.test/second", "Second")
        .await
        .expect("popup");
    let second = root.page_handle("page-2").expect("second page");
    root.script_snapshot("primary");
    second.script_snapshot("second");

    registry
        .click_page(
            "browser-1",
            "page-2",
            &ClickSpec {
                selector: "#go".to_string(),
                button: MouseButton::Left,
                double_click: false,
                modifiers: Default::default(),
                timeout_ms: 1_000,
            },
        )
        .await
        .expect("selected click");
    assert_eq!(
        second.clicks.lock().expect("clicks").clone(),
        vec![("#go".to_string(), MouseButton::Left, 1)]
    );
    assert!(root.clicks.lock().expect("primary clicks").is_empty());

    registry
        .type_into_page(
            "browser-1",
            "page-2",
            &TypeSpec {
                selector: "#field".to_string(),
                text: "x".to_string(),
                press_enter: false,
                timeout_ms: 1_000,
            },
        )
        .await
        .expect("selected type");
    assert_eq!(
        second.typed.lock().expect("typed").clone(),
        vec![("#field".to_string(), "x".to_string())]
    );
    assert!(root.typed.lock().expect("primary typed").is_empty());

    let observed = registry
        .snapshot_page("browser-1", "page-2", &SnapshotSpec::default())
        .await
        .expect("selected snapshot");
    assert_eq!(observed.content, "second");
    let primary = registry
        .snapshot("browser-1", &SnapshotSpec::default())
        .await
        .expect("primary snapshot");
    assert_eq!(primary.content, "primary");

    let session = registry
        .session_for_page("browser-1", "page-2")
        .await
        .expect("selected session");
    let image = session
        .capture(&CaptureSpec {
            kind: CaptureSpecKind::Png,
            scale: CaptureScale::Device,
            quality: None,
            clip: None,
            full_page: false,
        })
        .await
        .expect("selected capture");
    assert_eq!(
        image.data,
        vec![0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A, 0]
    );
    assert_eq!(second.captures.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(root.captures.load(std::sync::atomic::Ordering::SeqCst), 0);
    registry.dispose().await;
}
