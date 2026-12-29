//! Opt-in Chromium checks for the R8b capture ladder. The ordinary suite stays browser-free;
//! these ignored tests exercise the real `browserId` arm against the repository fixtures.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use futures_util::future::BoxFuture;
use serde_json::json;
use tokio_util::sync::CancellationToken;

use typecrate_harness::config::BrowserOptions;
use typecrate_harness::ports::BrowserHost;
use typecrate_harness::tools::browser::chromium::{ChromiumEngine, ChromiumInstanceLauncher};
use typecrate_harness::tools::browser::gate::GatePosture;
use typecrate_harness::tools::browser::instances::{BrowserRegistry, InstanceRequest};
use typecrate_harness::tools::browser::{
    BrowserEngine, BrowserSession, CaptureScale, CaptureSpec, CaptureSpecKind, Clip,
    ElementCaptureSpec, EngineError, OpenRequest, PageSource, ViewportSpec,
};
use typecrate_harness::tools::ssrf::Resolver;
use typecrate_harness::tools::{fit, result, screenshot};

/// The real host seam: one-shot opens use Chromium's engine, while `browserId` reaches the
/// registry's own live session. No handle or viewport API is added to browser core.
struct RealHost {
    engine: Arc<ChromiumEngine>,
    registry: BrowserRegistry<ChromiumInstanceLauncher>,
}

impl RealHost {
    fn new(options: BrowserOptions) -> Self {
        let engine = Arc::new(ChromiumEngine::new(options.clone()));
        let launcher = Arc::new(ChromiumInstanceLauncher::new(options));
        let registry = BrowserRegistry::new_legacy(
            launcher,
            GatePosture {
                allow_private_hosts: false,
                allowed_hosts: Vec::new(),
                resolver: Resolver::unavailable(),
            },
            4,
        );

        Self { engine, registry }
    }

    async fn start_fixture(&self, name: &str) -> String {
        let path = typecrate_harness::package_root::package_root()
            .join("tests/fixtures/browser")
            .join(name);
        let path = std::fs::canonicalize(path).expect("the R8b fixture must exist");
        let summary = self
            .registry
            .start(InstanceRequest {
                file: Some(path),
                ..InstanceRequest::default()
            })
            .await
            .expect("the live fixture must start");

        summary.id
    }

    async fn dispose(&self) {
        self.registry.dispose().await;
        self.engine.shutdown().await;
    }
}

impl BrowserHost for RealHost {
    fn open(
        &self,
        request: &OpenRequest,
    ) -> BoxFuture<'_, Result<Box<dyn BrowserSession>, EngineError>> {
        self.engine.open(request)
    }

    fn instance(&self, id: &str) -> Option<Arc<dyn BrowserSession>> {
        self.registry.session(id)
    }

    fn shutdown(&self) -> BoxFuture<'_, ()> {
        self.engine.shutdown()
    }
}

/// Live tests are opt-in through the same browser environment used by the engine tests. An
/// ignored invocation without a configured browser is a no-op rather than a false live claim.
fn live_options() -> Option<BrowserOptions> {
    let endpoint = std::env::var("HARNESS_BROWSER_ENDPOINT")
        .ok()
        .filter(|value| !value.trim().is_empty());
    let executable = std::env::var("HARNESS_BROWSER_EXECUTABLE")
        .ok()
        .filter(|value| !value.trim().is_empty());

    if endpoint.is_none() && executable.is_none() {
        if matches!(std::env::var("HARNESS_LIVE_BROWSER").as_deref(), Ok("1")) {
            panic!("HARNESS_LIVE_BROWSER=1 requires Chromium or an endpoint");
        }

        return None;
    }

    Some(BrowserOptions {
        executable,
        endpoint,
        headless: true,
        no_sandbox: true,
        allow_private_hosts: false,
        allowed_hosts: Vec::new(),
        max_bytes: 0,
        max_tiles: 4,
        timeout_ms: 30_000,
        max_concurrency: 1,
        max_instances: 4,
    })
}

async fn capture_live_arguments(
    host: &Arc<RealHost>,
    options: &BrowserOptions,
    id: &str,
    arguments: serde_json::Value,
) -> serde_json::Value {
    let host_trait: Arc<dyn BrowserHost> = host.clone();
    let signal = CancellationToken::new();
    let mut arguments = arguments;
    arguments["browserId"] = json!(id);
    arguments["delayMs"] = json!(0);

    screenshot::capture(
        Some(&host_trait),
        options,
        &arguments,
        Path::new("."),
        &signal,
    )
    .await
    .expect("the real browserId capture must complete")
}

async fn capture_live(
    host: &Arc<RealHost>,
    options: &BrowserOptions,
    id: &str,
    full_page: bool,
    max_bytes: u64,
) -> serde_json::Value {
    capture_live_arguments(
        host,
        options,
        id,
        json!({ "fullPage": full_page, "maxBytes": max_bytes }),
    )
    .await
}

#[tokio::test]
#[ignore = "requires Chromium; set HARNESS_BROWSER_EXECUTABLE or HARNESS_BROWSER_ENDPOINT"]
async fn tall_fixture_tiles_through_the_real_browser_id_arm() {
    let Some(options) = live_options() else {
        return;
    };
    let host = Arc::new(RealHost::new(options.clone()));
    let id = host.start_fixture("tall.html").await;

    // 40,000 CSS px needs three equal bands at the 16,384 px ceiling. The profile target
    // lets each band's first PNG rung succeed, so the expected shape is exactly three images.
    let value = capture_live(&host, &options, &id, true, 0).await;
    let extracted = result::unwrap_tool_result(value).expect("the media envelope");
    let media = extracted.media.expect("three attachments");

    assert_eq!(media.len(), 3);
    assert_eq!(media[0].name, "screenshot.png");
    assert_eq!(media[1].name, "screenshot-2.png");
    assert_eq!(media[2].name, "screenshot-3.png");
    assert!(!extracted.quality_reduced);

    host.dispose().await;
}

#[tokio::test]
#[ignore = "requires Chromium; set HARNESS_BROWSER_EXECUTABLE or HARNESS_BROWSER_ENDPOINT"]
async fn size_fixture_marks_a_real_target_miss() {
    let Some(options) = live_options() else {
        return;
    };
    let host = Arc::new(RealHost::new(options.clone()));
    let id = host.start_fixture("size.html").await;

    // One byte is intentionally below every real encoding. The image remains profile-valid,
    // so the raw media envelope must carry the sibling reduction marker.
    let value = capture_live(&host, &options, &id, false, 1).await;
    assert_eq!(value["qualityReduced"], json!(true));
    let extracted = result::unwrap_tool_result(value).expect("the media envelope");

    assert!(extracted.quality_reduced);
    assert_eq!(extracted.media.expect("one attachment").len(), 1);

    host.dispose().await;
}

#[tokio::test]
#[ignore = "requires Chromium; set HARNESS_BROWSER_EXECUTABLE or HARNESS_BROWSER_ENDPOINT"]
async fn region_fixture_compares_a_full_viewport_with_a_smaller_crop() {
    let Some(options) = live_options() else {
        return;
    };
    let host = Arc::new(RealHost::new(options.clone()));
    let id = host.start_fixture("region.html").await;
    let session = host.instance(&id).expect("the live fixture session");
    session
        .scroll_to(0.0, 720.0)
        .await
        .expect("scroll the fixture before cropping");
    assert_eq!(
        session
            .scroll_offset()
            .await
            .expect("the fixture scroll origin"),
        (0.0, 720.0)
    );

    let full = capture_live(&host, &options, &id, false, 0).await;
    let whole_viewport_region = capture_live_arguments(
        &host,
        &options,
        &id,
        json!({
            "fullPage": false,
            "maxBytes": 0,
            "region": { "x": 0, "y": 0, "width": 1280, "height": 720 }
        }),
    )
    .await;
    let cropped = capture_live_arguments(
        &host,
        &options,
        &id,
        json!({
            "fullPage": false,
            "maxBytes": 0,
            "region": { "x": 40, "y": 60, "width": 320, "height": 180 }
        }),
    )
    .await;

    // Decode the attachment bytes, not the base64 text, before reading the image headers.
    let decode = |value: &serde_json::Value| {
        let encoded = value["__toolMedia"][0]["data"]
            .as_str()
            .expect("the screenshot attachment data");
        let bytes = BASE64.decode(encoded).expect("canonical screenshot base64");
        let dimensions = fit::read_image_dimensions(&bytes).expect("a real PNG header");
        (dimensions.width, dimensions.height, bytes)
    };
    let (full_width, full_height, full_bytes) = decode(&full);
    let (region_width, region_height, region_bytes) = decode(&whole_viewport_region);
    let (cropped_width, cropped_height, cropped_bytes) = decode(&cropped);

    // The document is taller than the viewport, but no call asks for fullPage. After scrolling
    // to y=720, a full-viewport region must be byte-identical to the plain viewport capture.
    assert_eq!((full_width, full_height), (1280, 720));
    assert_eq!((region_width, region_height), (1280, 720));
    assert_eq!(region_bytes, full_bytes);

    // The smaller crop is a real 320x180 observation and costs fewer encoded bytes.
    assert_eq!((cropped_width, cropped_height), (320, 180));
    assert!(
        cropped_bytes.len() < full_bytes.len(),
        "the crop must reduce the common observation cost"
    );

    host.dispose().await;
}

// ---------------------------------------------------------------------------
// T5 element screenshots (gap #9), real Chromium only
// ---------------------------------------------------------------------------

async fn capture_live_result(
    host: &Arc<RealHost>,
    options: &BrowserOptions,
    id: &str,
    arguments: serde_json::Value,
) -> Result<serde_json::Value, String> {
    let host_trait: Arc<dyn BrowserHost> = host.clone();
    let signal = CancellationToken::new();
    let mut arguments = arguments;
    arguments["browserId"] = json!(id);
    arguments["delayMs"] = json!(0);
    screenshot::capture(
        Some(&host_trait),
        options,
        &arguments,
        Path::new("."),
        &signal,
    )
    .await
}

fn decoded_attachment(value: &serde_json::Value) -> (String, u64, u64, Vec<u8>) {
    let attachment = &value["__toolMedia"][0];
    let bytes = BASE64
        .decode(attachment["data"].as_str().expect("attachment data"))
        .expect("canonical screenshot base64");
    let dimensions = fit::read_image_dimensions(&bytes).expect("a real image header");
    (
        attachment["mime"].as_str().expect("image mime").to_owned(),
        dimensions.width,
        dimensions.height,
        bytes,
    )
}

#[tokio::test]
#[ignore = "requires Chromium; set HARNESS_BROWSER_EXECUTABLE or HARNESS_BROWSER_ENDPOINT"]
async fn element_fixture_decodes_png_jpeg_and_same_origin_frame_clips() {
    let Some(options) = live_options() else {
        return;
    };
    let host = Arc::new(RealHost::new(options.clone()));
    let id = host.start_fixture("element-screenshot.html").await;

    let on_screen = capture_live_arguments(
        &host,
        &options,
        &id,
        json!({"selector":"#on-screen","fullPage":false}),
    )
    .await;
    let (mime, width, height, _) = decoded_attachment(&on_screen);
    assert_eq!((mime.as_str(), width, height), ("image/png", 320, 180));

    let offscreen =
        capture_live_arguments(&host, &options, &id, json!({"selector":"#offscreen"})).await;
    let (_, width, height, _) = decoded_attachment(&offscreen);
    assert_eq!((width, height), (240, 120));

    let framed =
        capture_live_arguments(&host, &options, &id, json!({"selector":"#frame >> #inner"})).await;
    let (_, width, height, framed_bytes) = decoded_attachment(&framed);
    assert_eq!((width, height), (120, 80));
    assert!(!framed_bytes.is_empty());

    let session = host.instance(&id).expect("the live fixture session");
    // The iframe is at (70,1450), its zero border is skipped, and the child target is at
    // (10,15). A direct page-relative clip at that exact origin must be byte-identical.
    let direct_frame = session
        .capture(&CaptureSpec {
            kind: CaptureSpecKind::Png,
            scale: CaptureScale::Device,
            quality: None,
            clip: Some(Clip {
                x: 80.0,
                y: 1465.0,
                width: 120.0,
                height: 80.0,
            }),
            full_page: false,
        })
        .await
        .expect("the direct iframe clip");
    assert_eq!(framed_bytes, direct_frame.data, "iframe document offsets");

    let nested = capture_live_arguments(
        &host,
        &options,
        &id,
        json!({"selector":"#outer >> #inner >> #target"}),
    )
    .await;
    let (_, width, height, nested_bytes) = decoded_attachment(&nested);
    assert_eq!((width, height), (90, 60));
    let direct_nested = session
        .capture(&CaptureSpec {
            kind: CaptureSpecKind::Png,
            scale: CaptureScale::Device,
            quality: None,
            clip: Some(Clip {
                x: 527.0,
                y: 1491.0,
                width: 90.0,
                height: 60.0,
            }),
            full_page: false,
        })
        .await
        .expect("the direct nested iframe clip");
    assert_eq!(nested_bytes, direct_nested.data, "nested iframe offsets");

    let jpeg = session
        .capture_element(&ElementCaptureSpec {
            selector: "#offscreen".to_owned(),
            kind: CaptureSpecKind::Jpeg,
            scale: CaptureScale::Css,
            quality: Some(90),
        })
        .await
        .expect("a real JPEG element capture");
    assert_eq!(jpeg.mime, "image/jpeg");
    let dimensions = fit::read_image_dimensions(&jpeg.data).expect("a real JPEG header");
    assert_eq!((dimensions.width, dimensions.height), (240, 120));

    host.dispose().await;
}

#[tokio::test]
#[ignore = "requires Chromium; set HARNESS_BROWSER_EXECUTABLE or HARNESS_BROWSER_ENDPOINT"]
async fn element_fixture_refuses_missing_ambiguous_hidden_zero_oversize_and_cross_origin_targets() {
    let Some(options) = live_options() else {
        return;
    };
    let host = Arc::new(RealHost::new(options.clone()));
    let id = host.start_fixture("element-screenshot.html").await;
    let cases = [
        (
            "#missing",
            "screenshot selector \"#missing\" did not match an element.",
        ),
        (
            ".ambiguous",
            "screenshot selector \".ambiguous\" matched 2 elements; expected exactly one.",
        ),
        (
            "#zero",
            "screenshot selector \"#zero\" is not visible (display:none or visibility:hidden).",
        ),
        (
            "#zero-width",
            "screenshot selector \"#zero-width\" has a zero-sized bounding box.",
        ),
        (
            "#oversize",
            "screenshot selector \"#oversize\" resolved to a clip outside the 4096 CSS-pixel region envelope; choose a smaller or nearer element.",
        ),
        (
            "#cross >> #x",
            "screenshot selector \"#cross >> #x\" crosses a cross-origin iframe at \"https://example.com/cross.html\"; navigate directly to the frame when appropriate, or use a same-origin iframe.",
        ),
    ];
    for (selector, expected) in cases {
        let error = capture_live_result(&host, &options, &id, json!({"selector":selector}))
            .await
            .expect_err("invalid element target must fail");
        assert_eq!(error, expected, "selector {selector}");
    }
    host.dispose().await;
}

#[tokio::test]
#[ignore = "requires Chromium; set HARNESS_BROWSER_EXECUTABLE or HARNESS_BROWSER_ENDPOINT"]
async fn one_shot_element_capture_decodes_the_requested_png_dimensions() {
    let Some(options) = live_options() else {
        return;
    };
    let host = Arc::new(RealHost::new(options.clone()));
    let host_trait: Arc<dyn BrowserHost> = host.clone();
    let value = screenshot::capture(
        Some(&host_trait),
        &options,
        &json!({
            "html":"<html><body style='margin:0'><div id='target' style='width:137px;height:89px;margin:20px;background:#123456'></div></body></html>",
            "selector":"#target",
            "fullPage":false,
            "delayMs":0,
            "timeoutMs":5000
        }),
        Path::new("."),
        &CancellationToken::new(),
    )
    .await
    .expect("the one-shot element capture");
    let (_, width, height, _) = decoded_attachment(&value);
    assert_eq!((width, height), (137, 89));

    let high_dpi = screenshot::capture(
        Some(&host_trait),
        &options,
        &json!({
            "html":"<html><body style='margin:0'><div id='target' style='width:137px;height:89px;margin:20px'></div></body></html>",
            "selector":"#target",
            "viewport":{"width":800,"height":600,"deviceScaleFactor":2},
            "delayMs":0,
            "timeoutMs":5000
        }),
        Path::new("."),
        &CancellationToken::new(),
    )
    .await
    .expect("the high-DPI element capture");
    let (_, width, height, _) = decoded_attachment(&high_dpi);
    assert_eq!((width, height), (274, 178));

    let session = host
        .engine
        .open(&OpenRequest {
            source: PageSource::Html {
                html: "<html><body style='margin:0'><div id='target' style='width:137px;height:89px'></div></body></html>".to_owned(),
                base_url: None,
            },
            viewport: ViewportSpec {
                width: 800,
                height: 600,
                device_scale_factor: 2.0,
            },
            wait_until: Default::default(),
            delay_ms: 0,
            color_scheme: Default::default(),
            timeout_ms: 5_000,
        })
        .await
        .expect("open the high-DPI session");
    let css_jpeg = session
        .capture_element(&ElementCaptureSpec {
            selector: "#target".to_owned(),
            kind: CaptureSpecKind::Jpeg,
            scale: CaptureScale::Css,
            quality: Some(90),
        })
        .await
        .expect("the CSS-scale JPEG rung");
    assert_eq!(css_jpeg.mime, "image/jpeg");
    let dimensions = fit::read_image_dimensions(&css_jpeg.data).expect("a real JPEG header");
    assert_eq!((dimensions.width, dimensions.height), (137, 89));
    session.close().await;
    host.dispose().await;
}

#[tokio::test]
#[ignore = "requires Chromium; set HARNESS_BROWSER_EXECUTABLE or HARNESS_BROWSER_ENDPOINT"]
async fn selected_live_page_element_capture_uses_that_pages_geometry() {
    let Some(options) = live_options() else {
        return;
    };
    let host = Arc::new(RealHost::new(options.clone()));
    let id = host.start_fixture("element-screenshot.html").await;
    let selected = host
        .registry
        .open_page(
            &id,
            PageSource::Html {
                html: "<html><body style='margin:0'><div id='selected' style='width:111px;height:77px;margin:13px'></div></body></html>".to_owned(),
                base_url: None,
            },
            10_000,
        )
        .await
        .expect("open the selected page");
    let host_trait: Arc<dyn BrowserHost> = host.clone();
    let value = screenshot::capture_with_registry(
        Some(&host_trait),
        Some(&host.registry),
        &options,
        &json!({
            "browserId":id,
            "page":selected.id,
            "selector":"#selected",
            "delayMs":0
        }),
        Path::new("."),
        &CancellationToken::new(),
    )
    .await
    .expect("the selected-page element capture");
    let (_, width, height, _) = decoded_attachment(&value);
    assert_eq!((width, height), (111, 77));
    host.dispose().await;
}

#[tokio::test]
#[ignore = "requires Chromium; set HARNESS_BROWSER_EXECUTABLE or HARNESS_BROWSER_ENDPOINT"]
async fn moving_element_is_refused_instead_of_capturing_a_moving_clip() {
    let Some(options) = live_options() else {
        return;
    };
    let host = Arc::new(RealHost::new(options.clone()));
    let host_trait: Arc<dyn BrowserHost> = host.clone();
    let error = screenshot::capture(
        Some(&host_trait),
        &options,
        &json!({
            "html":"<html><body style='margin:0'><div id='moving' style='position:absolute;left:0;top:0;width:100px;height:100px;background:#ff0000'></div><script>let x=0;function move(){x+=5;document.getElementById('moving').style.left=x+'px';requestAnimationFrame(move)}requestAnimationFrame(move)</script></body></html>",
            "selector":"#moving",
            "delayMs":0,
            "timeoutMs":5000
        }),
        Path::new("."),
        &CancellationToken::new(),
    )
    .await
    .expect_err("a moving target must not produce a successful clip");
    assert_eq!(
        error,
        "screenshot selector \"#moving\" moved while its clip was being measured; retry the screenshot."
    );
    host.dispose().await;
}

#[tokio::test]
#[ignore = "requires Chromium; set HARNESS_BROWSER_EXECUTABLE or HARNESS_BROWSER_ENDPOINT"]
async fn detached_element_during_scrolling_is_an_honest_error() {
    let Some(options) = live_options() else {
        return;
    };
    let host = Arc::new(RealHost::new(options.clone()));
    let host_trait: Arc<dyn BrowserHost> = host.clone();
    let error = screenshot::capture(
        Some(&host_trait),
        &options,
        &json!({
            "html":"<html><body style='margin:0'><div id='detached' style='width:100px;height:100px'></div><script>document.getElementById('detached').scrollIntoView=()=>document.getElementById('detached').remove()</script></body></html>",
            "selector":"#detached",
            "delayMs":0,
            "timeoutMs":5000
        }),
        Path::new("."),
        &CancellationToken::new(),
    )
    .await
    .expect_err("a target removed by its scroll handler must fail");
    assert_eq!(
        error,
        "screenshot selector \"#detached\" was detached while its clip was being measured."
    );
    host.dispose().await;
}

// ---------------------------------------------------------------------------
// C2: mutation-free DPR scaling and complete-operation capture reliability
// ---------------------------------------------------------------------------

fn c2_html(height: u32) -> String {
    let target = if height == 4096 {
        "position:absolute;left:0;top:0;width:4096px;height:4096px"
    } else {
        "position:absolute;left:0;top:0;width:137px;height:89px"
    };
    // A fixed-seed noise canvas makes JPEG Q60 deterministically smaller than PNG at every DPR,
    // so the maxBytes=1 ladder has an independently known final encoding and geometry.
    let noise = if height == 1200 {
        r#"<canvas id='noise' width='800' height='1200' style='position:absolute;left:0;top:0'></canvas><script>
            const canvas = document.getElementById('noise');
            const context = canvas.getContext('2d');
            const pixels = context.createImageData(800, 1200);
            let seed = 0x12345678;
            for (let index = 0; index < pixels.data.length; index += 4) {
                seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
                pixels.data[index] = seed & 255;
                pixels.data[index + 1] = (seed >>> 8) & 255;
                pixels.data[index + 2] = (seed >>> 16) & 255;
                pixels.data[index + 3] = 255;
            }
            context.putImageData(pixels, 0, 0);
        </script>"#
    } else {
        ""
    };
    format!(
        "<html><body style='margin:0;width:800px;height:{height}px;background:repeating-linear-gradient(45deg,#000 0 2px,#fff 2px 4px,#f00 4px 6px,#00f 6px 8px)'>{noise}<div id='target' style='{target}'></div></body></html>"
    )
}

async fn open_c2_session(host: &RealHost, html: String) -> Box<dyn BrowserSession> {
    host.engine
        .open(&OpenRequest {
            source: PageSource::Html {
                html,
                base_url: None,
            },
            viewport: ViewportSpec {
                width: 800,
                height: 600,
                device_scale_factor: 2.0,
            },
            wait_until: Default::default(),
            delay_ms: 0,
            color_scheme: Default::default(),
            timeout_ms: 30_000,
        })
        .await
        .expect("open the DPR 2 capture session")
}

async fn start_c2_live(host: &RealHost, html: String) -> String {
    host.registry
        .start(InstanceRequest {
            html: Some((html, None)),
            viewport: ViewportSpec {
                width: 800,
                height: 600,
                device_scale_factor: 2.0,
            },
            ..InstanceRequest::default()
        })
        .await
        .expect("start the live DPR 2 fixture")
        .id
}

async fn png_capture(
    session: &dyn BrowserSession,
    scale: CaptureScale,
    clip: Option<Clip>,
    full_page: bool,
) -> (u64, u64, Vec<u8>) {
    let image = session
        .capture(&CaptureSpec {
            kind: CaptureSpecKind::Png,
            scale,
            quality: None,
            clip,
            full_page,
        })
        .await
        .expect("the scaled PNG capture");
    let dimensions = fit::read_image_dimensions(&image.data).expect("a real PNG header");
    (dimensions.width, dimensions.height, image.data)
}

async fn assert_c2_metrics(session: &dyn BrowserSession) {
    assert_eq!(
        session.current_viewport().await.expect("original metrics"),
        ViewportSpec {
            width: 800,
            height: 600,
            device_scale_factor: 2.0,
        }
    );
}

#[tokio::test]
#[ignore = "requires Chromium; set HARNESS_BROWSER_EXECUTABLE or HARNESS_BROWSER_ENDPOINT"]
async fn dpr2_clip_scaling_covers_viewport_region_full_page_and_element_rungs() {
    let Some(options) = live_options() else {
        return;
    };
    let host = Arc::new(RealHost::new(options.clone()));
    let session = open_c2_session(&host, c2_html(1200)).await;

    let (width, height, _) = png_capture(session.as_ref(), CaptureScale::Device, None, false).await;
    assert_eq!((width, height), (1600, 1200));
    assert_c2_metrics(session.as_ref()).await;
    let (width, height, _) = png_capture(session.as_ref(), CaptureScale::Css, None, false).await;
    assert_eq!((width, height), (800, 600));
    assert_c2_metrics(session.as_ref()).await;

    let region = Clip {
        x: 10.0,
        y: 20.0,
        width: 137.0,
        height: 89.0,
    };
    let (width, height, _) =
        png_capture(session.as_ref(), CaptureScale::Device, Some(region), false).await;
    assert_eq!((width, height), (274, 178));
    assert_c2_metrics(session.as_ref()).await;
    let (width, height, _) =
        png_capture(session.as_ref(), CaptureScale::Css, Some(region), false).await;
    assert_eq!((width, height), (137, 89));
    assert_c2_metrics(session.as_ref()).await;

    let (width, height, _) = png_capture(session.as_ref(), CaptureScale::Device, None, true).await;
    assert_eq!((width, height), (1600, 2400));
    assert_c2_metrics(session.as_ref()).await;
    let (width, height, _) = png_capture(session.as_ref(), CaptureScale::Css, None, true).await;
    assert_eq!((width, height), (800, 1200));
    assert_c2_metrics(session.as_ref()).await;

    for (scale, expected) in [
        (CaptureScale::Device, (274, 178)),
        (CaptureScale::Css, (137, 89)),
    ] {
        let image = session
            .capture_element(&ElementCaptureSpec {
                selector: "#target".to_owned(),
                kind: CaptureSpecKind::Png,
                scale,
                quality: None,
            })
            .await
            .expect("the scaled element capture");
        let dimensions = fit::read_image_dimensions(&image.data).expect("an element PNG header");
        assert_eq!((dimensions.width, dimensions.height), expected);
        assert_c2_metrics(session.as_ref()).await;
    }

    // Explicit viewport clips include the current scroll origin, preserving the old no-clip meaning.
    session
        .scroll_to(0.0, 600.0)
        .await
        .expect("scroll the fixture");
    let (_, _, viewport_bytes) =
        png_capture(session.as_ref(), CaptureScale::Device, None, false).await;
    let (_, _, region_bytes) = png_capture(
        session.as_ref(),
        CaptureScale::Device,
        Some(Clip {
            x: 0.0,
            y: 600.0,
            width: 800.0,
            height: 600.0,
        }),
        false,
    )
    .await;
    assert_eq!(viewport_bytes, region_bytes);
    assert_c2_metrics(session.as_ref()).await;

    session.close().await;
    host.dispose().await;
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "requires Chromium; set HARNESS_BROWSER_EXECUTABLE or HARNESS_BROWSER_ENDPOINT"]
async fn dpr2_errors_timeouts_and_caller_drops_never_strand_temporary_metrics() {
    let Some(options) = live_options() else {
        return;
    };
    let host = Arc::new(RealHost::new(options.clone()));
    let session: Arc<dyn BrowserSession> = Arc::from(open_c2_session(&host, c2_html(4096)).await);

    for full_page in [false, true] {
        session
            .capture(&CaptureSpec {
                kind: CaptureSpecKind::Png,
                scale: CaptureScale::Css,
                quality: None,
                clip: Some(Clip {
                    x: 0.0,
                    y: 0.0,
                    width: f64::NAN,
                    height: 89.0,
                }),
                full_page,
            })
            .await
            .expect_err("CDP must reject the non-finite clip width");
        assert_c2_metrics(session.as_ref()).await;
    }

    // Caller drop during an ordinary fullPage screenshot.
    let dropped = Arc::clone(&session);
    let drop_task = tokio::spawn(async move {
        dropped
            .capture(&CaptureSpec {
                kind: CaptureSpecKind::Png,
                scale: CaptureScale::Device,
                quality: None,
                clip: None,
                full_page: true,
            })
            .await
    });
    tokio::task::yield_now().await;
    drop_task.abort();
    let _ = drop_task.await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_c2_metrics(session.as_ref()).await;

    // The same ordinary path under an explicit timeout.
    let timed = Arc::clone(&session);
    let timeout = tokio::time::timeout(Duration::from_millis(1), async move {
        timed
            .capture(&CaptureSpec {
                kind: CaptureSpecKind::Png,
                scale: CaptureScale::Css,
                quality: None,
                clip: None,
                full_page: true,
            })
            .await
    })
    .await;
    assert!(timeout.is_err(), "the large fullPage capture must time out");
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_c2_metrics(session.as_ref()).await;

    // Element capture has the same drop and timeout guarantees at a 4096 CSS-pixel extent.
    for cancel_with_drop in [true, false] {
        let element = Arc::clone(&session);
        let capture = async move {
            element
                .capture_element(&ElementCaptureSpec {
                    selector: "#target".to_owned(),
                    kind: CaptureSpecKind::Png,
                    scale: CaptureScale::Device,
                    quality: None,
                })
                .await
        };
        if cancel_with_drop {
            let task = tokio::spawn(capture);
            tokio::task::yield_now().await;
            task.abort();
            let _ = task.await;
        } else {
            let outcome = tokio::time::timeout(Duration::from_millis(1), capture).await;
            assert!(outcome.is_err(), "the large element capture must time out");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_c2_metrics(session.as_ref()).await;
    }

    session.close().await;
    host.dispose().await;
}

async fn assert_c2_fit_attachment(
    host: &Arc<RealHost>,
    options: &BrowserOptions,
    id: &str,
    arguments: serde_json::Value,
    expected: (&str, u64, u64),
) {
    let value = capture_live_arguments(host, options, id, arguments).await;
    assert_eq!(value["qualityReduced"], json!(true));
    assert_eq!(
        value["__toolMedia"].as_array().expect("one fallback").len(),
        1
    );
    let (mime, width, height, _) = decoded_attachment(&value);
    assert_eq!((mime.as_str(), width, height), expected);
}

#[tokio::test]
#[ignore = "requires Chromium; set HARNESS_BROWSER_EXECUTABLE or HARNESS_BROWSER_ENDPOINT"]
async fn dpr2_fit_retries_preserve_metrics_for_viewport_region_element_and_full_page() {
    let Some(options) = live_options() else {
        return;
    };
    let host = Arc::new(RealHost::new(options.clone()));
    let id = start_c2_live(&host, c2_html(1200)).await;
    let session = host.instance(&id).expect("the live DPR 2 session");

    assert_c2_fit_attachment(
        &host,
        &options,
        &id,
        json!({"fullPage":false,"maxBytes":1}),
        ("image/jpeg", 800, 600),
    )
    .await;
    assert_c2_metrics(session.as_ref()).await;

    session
        .scroll_to(0.0, 0.0)
        .await
        .expect("reset the region origin");
    assert_c2_fit_attachment(
        &host,
        &options,
        &id,
        json!({
            "fullPage":false,
            "maxBytes":1,
            "region":{"x":10,"y":20,"width":137,"height":89}
        }),
        ("image/jpeg", 137, 89),
    )
    .await;
    assert_c2_metrics(session.as_ref()).await;

    session
        .scroll_to(0.0, 0.0)
        .await
        .expect("reset the element origin");
    assert_c2_fit_attachment(
        &host,
        &options,
        &id,
        json!({"selector":"#target","maxBytes":1}),
        ("image/jpeg", 137, 89),
    )
    .await;
    assert_c2_metrics(session.as_ref()).await;

    assert_c2_fit_attachment(
        &host,
        &options,
        &id,
        json!({"fullPage":true,"maxBytes":1}),
        ("image/jpeg", 800, 1200),
    )
    .await;
    assert_c2_metrics(session.as_ref()).await;

    host.dispose().await;
}
