//! Opt-in Chromium checks for the R8b capture ladder. The ordinary suite stays browser-free;
//! these ignored tests exercise the real `browserId` arm against the repository fixtures.

use std::path::Path;
use std::sync::Arc;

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
use typecrate_harness::tools::browser::{BrowserEngine, BrowserSession, EngineError, OpenRequest};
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
        let registry = BrowserRegistry::new(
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
        let path = typecrate_harness::package_root::repo_root()
            .join("tasks/fixtures/browser")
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
