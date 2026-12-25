//! Opt-in real-Chromium coverage for the S1/S2/S3/S9 core. These tests are ignored by default;
//! run with `HARNESS_LIVE_BROWSER=1 cargo test --test browser_core_live -- --ignored` (or select
//! an individual test). `HARNESS_BROWSER_ENDPOINT`/`HARNESS_BROWSER_EXECUTABLE` select Chromium.

use std::path::PathBuf;

use typecrate_harness::config::BrowserOptions;
use typecrate_harness::tools::browser::capture::{PageSource, ViewportSpec};
use typecrate_harness::tools::browser::chromium::ChromiumInstanceLauncher;
use typecrate_harness::tools::browser::keyboard::{KeySpec, TypeTextSpec};
use typecrate_harness::tools::browser::pointer::{DragSpec, HoverSpec};
use typecrate_harness::tools::browser::scroll::{ScrollSpec, ScrollTarget};
use typecrate_harness::tools::browser::snapshot::{SnapshotMode, SnapshotSpec};
use typecrate_harness::tools::browser::upload::FileInputSpec;
use typecrate_harness::tools::browser::{
    InstanceHandle, InstanceLauncher, LaunchSpec, MouseButton,
};

fn detect_chromium() -> Option<PathBuf> {
    for candidate in ["chromium", "chromium-browser", "google-chrome", "chrome"] {
        if let Ok(output) = std::process::Command::new(candidate)
            .arg("--version")
            .output()
            && output.status.success()
        {
            return Some(PathBuf::from(candidate));
        }
    }
    None
}

fn live_options() -> Option<BrowserOptions> {
    let required = matches!(std::env::var("HARNESS_LIVE_BROWSER").as_deref(), Ok("1"));
    let endpoint = std::env::var("HARNESS_BROWSER_ENDPOINT")
        .ok()
        .filter(|value| !value.trim().is_empty());
    let executable = std::env::var("HARNESS_BROWSER_EXECUTABLE")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .or_else(|| detect_chromium().map(|path| path.to_string_lossy().into_owned()));
    if endpoint.is_none() && executable.is_none() {
        if required {
            panic!("HARNESS_LIVE_BROWSER=1 requires Chromium or an endpoint");
        }
        return None;
    }
    Some(BrowserOptions {
        endpoint,
        executable,
        headless: true,
        no_sandbox: true,
        allow_private_hosts: false,
        allowed_hosts: Vec::new(),
        max_bytes: 0,
        max_tiles: 4,
        timeout_ms: 30_000,
        max_concurrency: 2,
        max_instances: 4,
    })
}

fn fixture(name: &str) -> PathBuf {
    std::fs::canonicalize(
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../../tasks/fixtures/browser")
            .join(name),
    )
    .expect("browser core fixture")
}

async fn handle(options: BrowserOptions, fixture_name: &str) -> Box<dyn InstanceHandle> {
    let launcher = ChromiumInstanceLauncher::new(options);
    let handle = launcher
        .launch(&LaunchSpec {
            url: None,
            viewport: ViewportSpec {
                width: 800,
                height: 600,
                device_scale_factor: 1.0,
            },
            timeout_ms: 10_000,
        })
        .await
        .expect("live core browser");
    handle
        .navigate_source(&PageSource::File(fixture(fixture_name)), 10_000)
        .await
        .expect("live core fixture navigation");
    handle
}

async fn text(handle: &dyn InstanceHandle, selector: &str) -> String {
    handle
        .snapshot(&SnapshotSpec {
            selector: Some(selector.to_string()),
            mode: SnapshotMode::Text,
            max_bytes: 100_000,
            offset: 0,
        })
        .await
        .unwrap_or_else(|error| panic!("text snapshot {selector}: {error}"))
        .content
}

async fn run_observation(options: BrowserOptions) {
    let handle = handle(options, "observation.html").await;
    let full = handle
        .snapshot(&SnapshotSpec {
            selector: Some("#observe".to_string()),
            max_bytes: 100_000,
            ..SnapshotSpec::default()
        })
        .await
        .expect("full text");
    assert_eq!(full.content, "Aé😀B");
    assert!(!full.truncated);
    assert_eq!(full.next_offset, 8);

    let first = handle
        .snapshot(&SnapshotSpec {
            selector: Some("#observe".to_string()),
            max_bytes: 3,
            ..SnapshotSpec::default()
        })
        .await
        .expect("first UTF-8 page");
    assert_eq!(first.content, "Aé");
    assert_eq!(first.next_offset, 3);
    assert!(first.truncated);
    let second = handle
        .snapshot(&SnapshotSpec {
            selector: Some("#observe".to_string()),
            max_bytes: 4,
            offset: first.next_offset,
            ..SnapshotSpec::default()
        })
        .await
        .expect("second UTF-8 page");
    assert_eq!(second.content, "😀");
    assert_eq!(second.next_offset, 7);

    let aria_spec = SnapshotSpec {
        selector: Some("#controls".to_string()),
        mode: SnapshotMode::Aria,
        max_bytes: 100_000,
        offset: 0,
    };
    let aria = handle.snapshot(&aria_spec).await.expect("ARIA snapshot");
    assert!(
        aria.content.contains("button \"Save\" disabled"),
        "{}",
        aria.content
    );
    assert!(aria.content.contains("[#save]"), "{}", aria.content);
    assert!(
        aria.content.contains("textbox \"Email\""),
        "{}",
        aria.content
    );

    // Paging the same ARIA text reassembles byte-for-byte and never emits a replacement scalar.
    let mut offset = 0;
    let mut paged = String::new();
    for _ in 0..100 {
        let page = handle
            .snapshot(&SnapshotSpec {
                max_bytes: 37,
                offset,
                ..aria_spec.clone()
            })
            .await
            .expect("ARIA page");
        assert!(!page.content.contains('\u{fffd}'));
        paged.push_str(&page.content);
        offset = page.next_offset;
        if !page.truncated {
            break;
        }
    }
    assert_eq!(paged, aria.content);
    handle.close().await;
}

async fn run_scroll(options: BrowserOptions) {
    let handle = handle(options, "scroll.html").await;
    let bottom = handle
        .scroll(&ScrollSpec {
            to: ScrollTarget::Bottom,
            ..ScrollSpec::default()
        })
        .await
        .expect("bottom scroll");
    assert!(bottom.scroll_y > 0.0);
    assert!(bottom.at_bottom);
    assert_eq!(bottom.viewport_height, 600.0);

    let absolute = handle
        .scroll(&ScrollSpec {
            to: ScrollTarget::To,
            y: Some(250.0),
            ..ScrollSpec::default()
        })
        .await
        .expect("absolute scroll");
    assert_eq!(absolute.scroll_y, 250.0);
    let relative = handle
        .scroll(&ScrollSpec {
            to: ScrollTarget::By,
            y: Some(-50.0),
            ..ScrollSpec::default()
        })
        .await
        .expect("relative scroll");
    assert_eq!(relative.scroll_y, 200.0);
    let centred = handle
        .scroll(&ScrollSpec {
            to: ScrollTarget::By,
            x: None,
            y: Some(0.0),
            selector: Some("#deep".to_string()),
        })
        .await
        .expect("selector-centred scroll");
    assert!(centred.scroll_y > 0.0);
    let top = handle
        .scroll(&ScrollSpec {
            to: ScrollTarget::Top,
            ..ScrollSpec::default()
        })
        .await
        .expect("top scroll");
    assert_eq!(top.scroll_y, 0.0);
    assert!(!top.at_bottom);
    handle.close().await;
}

async fn run_keyboard(options: BrowserOptions) {
    let handle = handle(options, "keyboard.html").await;
    handle
        .click("#field", MouseButton::Left, 1, 5_000)
        .await
        .expect("focus field");
    handle
        .type_text(
            &TypeTextSpec {
                selector: None,
                text: "Aé".to_string(),
            },
            5_000,
        )
        .await
        .expect("focused Unicode typing");
    assert_eq!(text(handle.as_ref(), "#typed-value").await, "Aé");

    handle
        .press_key(&KeySpec::parse("Control+a").expect("ctrl+a"), 5_000)
        .await
        .expect("select all");
    handle
        .type_text(
            &TypeTextSpec {
                selector: None,
                text: "Z".to_string(),
            },
            5_000,
        )
        .await
        .expect("replacement typing");
    handle
        .press_key(&KeySpec::parse("b").expect("plain b"), 5_000)
        .await
        .expect("modifier does not leak");
    assert_eq!(text(handle.as_ref(), "#typed-value").await, "Zb");

    handle
        .press_key(&KeySpec::parse("Escape").expect("Escape"), 5_000)
        .await
        .expect("Escape");
    handle
        .press_key(&KeySpec::parse("Tab").expect("Tab"), 5_000)
        .await
        .expect("Tab");
    handle
        .type_text(
            &TypeTextSpec {
                selector: None,
                text: "Q".to_string(),
            },
            5_000,
        )
        .await
        .expect("type into newly focused element");
    assert_eq!(text(handle.as_ref(), "#other-value").await, "Q");
    let log = text(handle.as_ref(), "#key-log").await;
    assert!(
        log.contains("keydown:Escape:false:false:false:false"),
        "{log}"
    );
    assert!(log.contains("keydown:Tab:false:false:false:false"), "{log}");

    // The empty selector is the focused-Enter sentinel used by the optional-selector registry
    // composition. It dispatches at the current focus rather than resolving an empty CSS selector.
    handle.press_enter("", 5_000).await.expect("focused Enter");
    let log = text(handle.as_ref(), "#key-log").await;
    assert!(
        log.contains("keydown:Enter:false:false:false:false"),
        "{log}"
    );
    handle.close().await;
}

async fn run_hover_drag_upload(options: BrowserOptions) {
    let hover = handle(options.clone(), "hover.html").await;
    hover
        .hover(
            &HoverSpec {
                selector: "#hover-target".to_string(),
            },
            5_000,
        )
        .await
        .expect("hover reveal");
    assert_eq!(text(hover.as_ref(), "#revealed").await, "revealed");
    hover.close().await;

    let drag = handle(options.clone(), "drag.html").await;
    drag.drag(
        &DragSpec {
            source: "#item-a".to_string(),
            target: "#item-c".to_string(),
            steps: 8,
        },
        5_000,
    )
    .await
    .expect("drag reorder");
    assert_eq!(text(drag.as_ref(), "#list").await, "item-b\nitem-c\nitem-a");
    drag.close().await;

    let upload = handle(options, "upload.html").await;
    upload
        .attach_file(
            &FileInputSpec {
                selector: "#upload".to_string(),
                path: fixture("upload-payload.txt"),
            },
            5_000,
        )
        .await
        .expect("file attachment");
    assert_eq!(
        text(upload.as_ref(), "#upload-state").await,
        "upload-payload.txt:20"
    );
    upload.close().await;
}

#[tokio::test]
#[ignore = "requires Chromium; opt in with HARNESS_LIVE_BROWSER=1"]
async fn live_text_and_aria_snapshot_paging() {
    let Some(options) = live_options() else {
        return;
    };
    run_observation(options).await;
}

#[tokio::test]
#[ignore = "requires Chromium; opt in with HARNESS_LIVE_BROWSER=1"]
async fn live_explicit_scroll_positions() {
    let Some(options) = live_options() else {
        return;
    };
    run_scroll(options).await;
}

#[tokio::test]
#[ignore = "requires Chromium; opt in with HARNESS_LIVE_BROWSER=1"]
async fn live_focused_typing_modifiers_and_navigation_keys() {
    let Some(options) = live_options() else {
        return;
    };
    run_keyboard(options).await;
}

#[tokio::test]
#[ignore = "requires Chromium; opt in with HARNESS_LIVE_BROWSER=1"]
async fn live_hover_drag_and_file_attachment() {
    let Some(options) = live_options() else {
        return;
    };
    run_hover_drag_upload(options).await;
}
