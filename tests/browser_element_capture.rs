//! T5 element-screenshot primitives and registry behavior. These tests are browser-free;
//! real Chromium decoding lives in `browser_capture_r8b.rs` behind the live opt-in.

use std::sync::Arc;
use std::time::Duration;

use futures_util::future::{BoxFuture, FutureExt as _, ready};
use serde_json::json;

use typecrate_harness::tools::browser::capture::{
    CaptureScale, CaptureSpec, CaptureSpecKind, Clip, ElementCaptureSpec, element_capture_script,
    element_clip_result, frame_selector_is_well_formed,
};
use typecrate_harness::tools::browser::gate::GatePosture;
use typecrate_harness::tools::browser::instances::{BrowserRegistry, InstanceRequest};
use typecrate_harness::tools::browser::stub::{StubHandle, StubLauncher, StubSession};
use typecrate_harness::tools::browser::{
    BrowserSession, CapturedImage, DocumentSize, EngineError, OpenRequest, PageSource,
    SettleRequest, ViewportSpec, WaitUntil,
};
use typecrate_harness::tools::ssrf::Resolver;

fn open_request() -> OpenRequest {
    OpenRequest {
        source: PageSource::Html {
            html: "<p>element</p>".to_owned(),
            base_url: None,
        },
        viewport: ViewportSpec::default(),
        wait_until: WaitUntil::Load,
        delay_ms: 0,
        color_scheme: Default::default(),
        timeout_ms: 30_000,
    }
}

fn element_spec(selector: &str) -> ElementCaptureSpec {
    ElementCaptureSpec {
        selector: selector.to_owned(),
        kind: CaptureSpecKind::Png,
        scale: CaptureScale::Device,
        quality: None,
    }
}

fn message(error: EngineError) -> String {
    error.0
}

#[test]
fn element_script_is_async_instant_and_document_relative() {
    let script = element_capture_script("#outer >> #inner");
    assert!(script.starts_with("(async () => {"), "{script}");
    assert!(
        script.contains("documentOffsetX += frameRect.left + win.scrollX"),
        "{script}"
    );
    assert!(
        script.contains("documentOffsetY += frameRect.top + win.scrollY"),
        "{script}"
    );
    assert!(script.contains("behavior: 'instant'"), "{script}");
    assert!(script.contains("requestAnimationFrame"), "{script}");
    assert!(script.contains("reason: 'moving-target'"), "{script}");
    assert!(
        script.contains("resolved.documentOffsetX + rect.left + resolved.win.scrollX"),
        "{script}"
    );
    assert!(
        script.contains("resolved.documentOffsetY + rect.top + resolved.win.scrollY"),
        "{script}"
    );
}

#[test]
fn frame_grammar_rejects_empty_segments_and_unbalanced_css() {
    assert!(frame_selector_is_well_formed(
        "#outer >> [data-x='>>'] >> #inner"
    ));
    assert!(!frame_selector_is_well_formed("#outer >> "));
    assert!(!frame_selector_is_well_formed(" >> #inner"));
    assert!(!frame_selector_is_well_formed("#outer >> >> #inner"));
    assert!(!frame_selector_is_well_formed("#outer >>> #inner"));
    assert!(!frame_selector_is_well_formed("#outer >"));
    assert!(!frame_selector_is_well_formed("[data-x='#outer]"));
    assert!(!frame_selector_is_well_formed("[data-x='unterminated]"));
}

#[test]
fn element_clip_parser_accepts_exact_geometry_and_refuses_invalid_targets() {
    let clip = element_clip_result(
        &json!({"status":"ready","x":40.5,"y":60.25,"width":320.5,"height":180.25}),
        "#target",
    )
    .expect("a finite positive clip");
    assert_eq!(
        clip,
        Clip {
            x: 40.5,
            y: 60.25,
            width: 320.5,
            height: 180.25,
        }
    );

    let cases = [
        (
            json!({"status":"absent"}),
            "screenshot selector \"#target\" did not match an element.",
        ),
        (
            json!({"status":"multiple","count":2}),
            "screenshot selector \"#target\" matched 2 elements; expected exactly one.",
        ),
        (
            json!({"status":"waiting","reason":"not-visible"}),
            "screenshot selector \"#target\" is not visible (display:none or visibility:hidden).",
        ),
        (
            json!({"status":"waiting","reason":"empty-box"}),
            "screenshot selector \"#target\" has a zero-sized bounding box.",
        ),
        (
            json!({"status":"waiting","reason":"detached"}),
            "screenshot selector \"#target\" was detached while its clip was being measured.",
        ),
        (
            json!({"status":"waiting","reason":"moving-target"}),
            "screenshot selector \"#target\" moved while its clip was being measured; retry the screenshot.",
        ),
        (
            json!({"status":"waiting","reason":"cross-origin-frame-not-supported"}),
            "screenshot selector \"#target\" crosses a cross-origin iframe; only same-origin frames are supported.",
        ),
        (
            json!({"status":"waiting","reason":"cross-origin-frame-not-supported","frameUrl":"https://user:password@other.test/child.html?token=query-secret#fragment-secret"}),
            "screenshot selector \"#target\" crosses a cross-origin iframe at \"https://other.test/child.html\"; navigate directly to the frame when appropriate, or use a same-origin iframe.",
        ),
        (
            json!({"status":"ready","x":5000,"y":0,"width":10,"height":10}),
            "screenshot selector \"#target\" resolved to a clip outside the 4096 CSS-pixel region envelope; choose a smaller or nearer element.",
        ),
        (
            json!({"status":"ready","x":0,"y":0,"width":4097,"height":10}),
            "screenshot selector \"#target\" resolved to a clip outside the 4096 CSS-pixel region envelope; choose a smaller or nearer element.",
        ),
    ];
    for (value, expected) in cases {
        assert_eq!(
            message(element_clip_result(&value, "#target").expect_err("invalid element response")),
            expected
        );
    }

    let zero = element_clip_result(
        &json!({"status":"ready","x":0,"y":0,"width":0,"height":10}),
        "#target",
    )
    .expect_err("zero width is not a capture");
    assert_eq!(
        message(zero),
        "screenshot selector \"#target\" has a zero-sized bounding box."
    );
}

#[tokio::test]
async fn stub_element_capture_records_the_exact_clip_and_encoding() {
    let session = StubSession::new(open_request());
    session.script_element_clip(Clip {
        x: 40.0,
        y: 60.0,
        width: 320.0,
        height: 180.0,
    });
    let image = session
        .capture_element(&element_spec(" #target "))
        .await
        .expect("the stub element capture");
    assert_eq!(image.mime, "image/png");
    assert_eq!(
        session.element_capture_specs(),
        vec![element_spec(" #target ")]
    );

    session.script_element_clip(Clip {
        x: 0.0,
        y: 0.0,
        width: 0.0,
        height: 100.0,
    });
    let error = session
        .capture_element(&element_spec("#empty"))
        .await
        .expect_err("zero-sized stub target");
    assert_eq!(
        message(error),
        "screenshot selector \"#empty\" has a zero-sized bounding box."
    );
}

/// A legacy session implements only the original capture contract. The additive element method
/// must refuse rather than silently returning this session's viewport capture.
struct LegacySession;

impl BrowserSession for LegacySession {
    fn capture(&self, _spec: &CaptureSpec) -> BoxFuture<'_, Result<CapturedImage, EngineError>> {
        ready(Err(EngineError::new("legacy viewport capture"))).boxed()
    }

    fn settle(&self, _wait: &SettleRequest) -> BoxFuture<'_, Result<(), EngineError>> {
        ready(Ok(())).boxed()
    }

    fn measure(&self) -> BoxFuture<'_, Result<DocumentSize, EngineError>> {
        ready(Ok(DocumentSize {
            width: 1280,
            height: 720,
        }))
        .boxed()
    }

    fn set_viewport(&self, _width: u32, _height: u32) -> BoxFuture<'_, Result<(), EngineError>> {
        ready(Ok(())).boxed()
    }

    fn scroll_to(&self, _x: f64, _y: f64) -> BoxFuture<'_, Result<(), EngineError>> {
        ready(Ok(())).boxed()
    }

    fn url(&self) -> BoxFuture<'_, Result<String, EngineError>> {
        ready(Ok("about:blank".to_owned())).boxed()
    }

    fn title(&self) -> BoxFuture<'_, Result<String, EngineError>> {
        ready(Ok(String::new())).boxed()
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        ready(()).boxed()
    }
}

#[tokio::test]
async fn legacy_sessions_receive_an_explicit_unsupported_element_refusal() {
    let error = LegacySession
        .capture_element(&element_spec("#target"))
        .await
        .expect_err("legacy sessions do not silently capture a viewport");
    assert_eq!(
        message(error),
        "browser element screenshot is not supported by this session."
    );
}

fn stub_registry() -> (Arc<BrowserRegistry<StubLauncher>>, Arc<StubLauncher>) {
    let launcher = Arc::new(StubLauncher::default());
    let registry = Arc::new(BrowserRegistry::new_legacy(
        launcher.clone(),
        GatePosture {
            allow_private_hosts: false,
            allowed_hosts: Vec::new(),
            resolver: Resolver::unavailable(),
        },
        4,
    ));
    (registry, launcher)
}

#[tokio::test(start_paused = true, flavor = "current_thread")]
async fn selected_live_element_capture_waits_for_the_entry_operation_lock() {
    let (registry, launcher) = stub_registry();
    registry
        .start(InstanceRequest::default())
        .await
        .expect("start the stub instance");
    let handle: Arc<StubHandle> = launcher
        .last_handle
        .lock()
        .expect("last handle")
        .clone()
        .expect("a handle");

    let wait_registry = registry.clone();
    let wait_task = tokio::spawn(async move {
        wait_registry
            .wait_action(
                "browser-1",
                None,
                SettleRequest {
                    wait_for_selector: Some("#ready".to_owned()),
                    delay_ms: 0,
                },
                5_000,
            )
            .await
    });
    // Let the wait task reach its pending attached-selector sleep while it owns the entry lock.
    tokio::task::yield_now().await;
    tokio::task::yield_now().await;

    let session = registry.session("browser-1").expect("the live session");
    let capture_task =
        tokio::spawn(async move { session.capture_element(&element_spec("#target")).await });
    tokio::task::yield_now().await;
    assert!(
        !capture_task.is_finished(),
        "measurement must wait for the operation lock"
    );

    handle.attach_selector("#ready");
    // Advance the stub's deterministic clock past its 100 ms attached-selector poll.
    tokio::time::sleep(Duration::from_millis(110)).await;
    wait_task
        .await
        .expect("wait task")
        .expect("the wait completes");
    capture_task
        .await
        .expect("capture task")
        .expect("the locked element capture");
    registry.dispose().await;
}
