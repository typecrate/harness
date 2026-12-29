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
use typecrate_harness::tools::browser::upload::{FileInputBatchSpec, FileInputSpec};
use typecrate_harness::tools::browser::{
    ClickAtSpec, DialogPolicy, InstanceHandle, InstanceLauncher, KeyModifiers, LaunchSpec,
    MouseButton, SelectOptionSpec,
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
            .join("tests/fixtures/browser")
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

    let selected_html = handle
        .snapshot(&SnapshotSpec {
            selector: Some("#observe".to_string()),
            mode: SnapshotMode::Html,
            max_bytes: 100_000,
            offset: 0,
        })
        .await
        .expect("selected outerHTML");
    assert_eq!(selected_html.content, "<div id=\"observe\">Aé😀B</div>");
    assert_eq!(selected_html.next_offset, selected_html.content.len());
    assert!(!selected_html.truncated);

    let document_html = handle
        .snapshot(&SnapshotSpec {
            selector: None,
            mode: SnapshotMode::Html,
            max_bytes: 262_144,
            offset: 0,
        })
        .await
        .expect("document outerHTML");
    assert!(document_html.content.starts_with("<html lang=\"en\">"));
    assert!(
        document_html
            .content
            .contains("<div id=\"observe\">Aé😀B</div>")
    );
    assert_eq!(document_html.next_offset, document_html.content.len());
    assert!(!document_html.truncated);

    // The selected markup prefix is 18 bytes and Aé adds 3, so byte 21 is the emoji boundary.
    let html_first = handle
        .snapshot(&SnapshotSpec {
            selector: Some("#observe".to_string()),
            mode: SnapshotMode::Html,
            max_bytes: 21,
            offset: 0,
        })
        .await
        .expect("first HTML page");
    assert_eq!(html_first.content, "<div id=\"observe\">Aé");
    assert_eq!(html_first.next_offset, 21);
    assert!(html_first.truncated);
    let html_emoji = handle
        .snapshot(&SnapshotSpec {
            selector: Some("#observe".to_string()),
            mode: SnapshotMode::Html,
            max_bytes: 4,
            offset: html_first.next_offset,
        })
        .await
        .expect("second HTML page");
    assert_eq!(html_emoji.content, "😀");
    assert_eq!(html_emoji.next_offset, 25);
    assert!(html_emoji.truncated);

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
            container: None,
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

    // Put the WINDOW at a nonzero offset. Container resolution/scrolling must not use
    // scrollIntoView or alter either window axis, even though the container starts offscreen.
    handle
        .scroll(&ScrollSpec {
            to: ScrollTarget::To,
            y: Some(250.0),
            ..ScrollSpec::default()
        })
        .await
        .expect("nonzero document origin");
    assert_eq!(
        handle.scroll_offset().await.expect("window offset"),
        (0.0, 250.0)
    );

    let absolute = handle
        .scroll(&ScrollSpec {
            to: ScrollTarget::To,
            x: Some(100.0),
            y: Some(120.0),
            container: Some("#container".to_string()),
            ..ScrollSpec::default()
        })
        .await
        .expect("absolute two-axis container scroll");
    assert_eq!(
        absolute.scroll_y, 250.0,
        "legacy receipt remains document geometry"
    );
    let container = absolute.container.expect("container receipt");
    assert_eq!(container.scroll_left, 100.0);
    assert_eq!(container.scroll_top, 120.0);
    assert_eq!(container.scroll_width, 600.0);
    assert_eq!(container.scroll_height, 500.0);
    assert_eq!(container.client_width, 200.0);
    assert_eq!(container.client_height, 100.0);
    assert!(!container.at_right);
    assert!(!container.at_bottom);

    let relative = handle
        .scroll(&ScrollSpec {
            to: ScrollTarget::By,
            x: Some(50.0),
            y: Some(-20.0),
            container: Some("#container".to_string()),
            ..ScrollSpec::default()
        })
        .await
        .expect("relative two-axis container scroll");
    let container = relative.container.expect("relative container receipt");
    assert_eq!(
        (container.scroll_left, container.scroll_top),
        (150.0, 100.0)
    );

    let maximum = handle
        .scroll(&ScrollSpec {
            to: ScrollTarget::To,
            x: Some(9_999.0),
            y: Some(9_999.0),
            container: Some("#container".to_string()),
            ..ScrollSpec::default()
        })
        .await
        .expect("clamped container destination");
    let container = maximum.container.expect("maximum container receipt");
    assert_eq!(
        (container.scroll_left, container.scroll_top),
        (400.0, 400.0)
    );
    assert!(container.at_right);
    assert!(container.at_bottom);

    // Already clamped is a legitimate no-op and still returns actual geometry.
    let clamped = handle
        .scroll(&ScrollSpec {
            to: ScrollTarget::By,
            x: Some(100.0),
            y: Some(100.0),
            container: Some("#container".to_string()),
            ..ScrollSpec::default()
        })
        .await
        .expect("already-clamped container scroll");
    let container = clamped.container.expect("clamped container receipt");
    assert_eq!(
        (container.scroll_left, container.scroll_top),
        (400.0, 400.0)
    );

    let bottom = handle
        .scroll(&ScrollSpec {
            to: ScrollTarget::Bottom,
            container: Some("#container".to_string()),
            ..ScrollSpec::default()
        })
        .await
        .expect("container bottom");
    let container = bottom.container.expect("bottom container receipt");
    assert_eq!(
        (container.scroll_left, container.scroll_top),
        (400.0, 400.0)
    );

    let top = handle
        .scroll(&ScrollSpec {
            to: ScrollTarget::Top,
            container: Some("#container".to_string()),
            ..ScrollSpec::default()
        })
        .await
        .expect("container top");
    let container = top.container.expect("top container receipt");
    assert_eq!((container.scroll_left, container.scroll_top), (0.0, 0.0));

    let negative = handle
        .scroll(&ScrollSpec {
            to: ScrollTarget::By,
            x: Some(-50.0),
            y: Some(50.0),
            container: Some("#container".to_string()),
            ..ScrollSpec::default()
        })
        .await
        .expect("clamped negative horizontal delta");
    let container = negative.container.expect("negative container receipt");
    assert_eq!((container.scroll_left, container.scroll_top), (0.0, 50.0));
    let horizontal = handle
        .scroll(&ScrollSpec {
            to: ScrollTarget::To,
            x: Some(50.0),
            y: None,
            container: Some("#container".to_string()),
            ..ScrollSpec::default()
        })
        .await
        .expect("horizontal-only container patch");
    let container = horizontal.container.expect("horizontal container receipt");
    assert_eq!((container.scroll_left, container.scroll_top), (50.0, 50.0));

    let framed = handle
        .scroll(&ScrollSpec {
            to: ScrollTarget::To,
            x: Some(25.0),
            y: Some(75.0),
            container: Some("#scroll-frame >> #frame-container".to_string()),
            ..ScrollSpec::default()
        })
        .await
        .expect("same-origin frame container scroll");
    let container = framed.container.expect("framed container receipt");
    assert_eq!((container.scroll_left, container.scroll_top), (25.0, 75.0));
    assert_eq!(
        handle.scroll_offset().await.expect("window offset"),
        (0.0, 250.0)
    );

    let plain = handle
        .scroll(&ScrollSpec {
            to: ScrollTarget::Bottom,
            container: Some("#plain".to_string()),
            ..ScrollSpec::default()
        })
        .await
        .expect_err("non-scrollable element");
    assert_eq!(
        plain.to_string(),
        "browser scroll container \"#plain\" is not scrollable; scrollWidth/scrollHeight must exceed clientWidth/clientHeight on at least one axis."
    );
    let ambiguous = handle
        .scroll(&ScrollSpec {
            to: ScrollTarget::Top,
            container: Some(".dual-container".to_string()),
            ..ScrollSpec::default()
        })
        .await
        .expect_err("ambiguous container selector");
    assert!(matches!(
        ambiguous,
        typecrate_harness::tools::browser::InteractionFailure::Multiple { count: Some(2) }
    ));
    assert_eq!(
        handle.scroll_offset().await.expect("window offset"),
        (0.0, 250.0)
    );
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

/// Opt-in real-Chromium proof for the script's atomic select/event behavior and the complete CDP
/// file vector. The deterministic suite covers the same public plumbing without Chromium.
#[tokio::test]
#[ignore = "requires Chromium; opt in with HARNESS_LIVE_BROWSER=1"]
async fn live_native_select_and_multiple_file_vector() {
    let Some(options) = live_options() else {
        return;
    };
    let handle = handle(options.clone(), "gap-fixes.html").await;
    let select = |selector: &str, values: &[&str]| SelectOptionSpec {
        selector: selector.to_owned(),
        values: values.iter().map(|value| (*value).to_owned()).collect(),
    };
    handle
        .select_option(&select("#single", &["b"]), 5_000, DialogPolicy::Dismiss)
        .await
        .expect("single select");
    handle
        .select_option(&select("#multi", &["a", "b"]), 5_000, DialogPolicy::Dismiss)
        .await
        .expect("multi select");
    let state: serde_json::Value =
        serde_json::from_str(&text(handle.as_ref(), "#state").await).expect("selection state");
    assert_eq!(
        state,
        serde_json::json!({"single":["b"],"multi":["a","b"],"input":2,"change":2})
    );

    for (selector, values, expected) in [
        ("#wrong", &["a"][..], "HTMLSelectElement"),
        ("#disabled", &["a"][..], "enabled HTMLSelectElement"),
        ("#single", &["a", "b"][..], "exactly one value"),
        ("#single", &["missing"][..], "could not find option value"),
        ("#single", &["c"][..], "is disabled"),
        ("#ambiguous", &["a"][..], "is ambiguous"),
        (".choice", &["a"][..], "matched multiple elements"),
    ] {
        let error = handle
            .select_option(&select(selector, values), 5_000, DialogPolicy::Dismiss)
            .await
            .expect_err("invalid native selection");
        assert!(error.to_string().contains(expected), "{error}");
    }
    let missing = handle
        .select_option(&select("#missing", &["a"]), 100, DialogPolicy::Dismiss)
        .await
        .expect_err("missing selector deadline");
    assert!(missing.to_string().contains("timed out"));
    let duplicate = handle
        .select_option(
            &select("#single", &["a", "a"]),
            5_000,
            DialogPolicy::Dismiss,
        )
        .await
        .expect_err("duplicate request");
    assert!(duplicate.to_string().contains("duplicate requested value"));
    let state: serde_json::Value = serde_json::from_str(&text(handle.as_ref(), "#state").await)
        .expect("unchanged selection state");
    assert_eq!(
        state,
        serde_json::json!({"single":["b"],"multi":["a","b"],"input":2,"change":2})
    );
    let modifiers = KeyModifiers {
        ctrl: true,
        shift: true,
        alt: true,
        meta: true,
    };
    handle
        .click_at(
            &ClickAtSpec {
                x: 10.0,
                y: 310.0,
                button: MouseButton::Left,
                double_click: true,
                modifiers,
            },
            5_000,
            DialogPolicy::Dismiss,
        )
        .await
        .expect("modified viewport double click");
    let click_ledger: serde_json::Value =
        serde_json::from_str(&text(handle.as_ref(), "#click-ledger").await)
            .expect("coordinate click ledger");
    assert_eq!(
        click_ledger,
        serde_json::json!([
            {"type":"mousedown","detail":1,"buttons":1,"ctrl":true,"shift":true,"alt":true,"meta":true},
            {"type":"mouseup","detail":1,"buttons":0,"ctrl":true,"shift":true,"alt":true,"meta":true},
            {"type":"click","detail":1,"buttons":0,"ctrl":true,"shift":true,"alt":true,"meta":true},
            {"type":"mousedown","detail":2,"buttons":1,"ctrl":true,"shift":true,"alt":true,"meta":true},
            {"type":"mouseup","detail":2,"buttons":0,"ctrl":true,"shift":true,"alt":true,"meta":true},
            {"type":"click","detail":2,"buttons":0,"ctrl":true,"shift":true,"alt":true,"meta":true},
            {"type":"dblclick","detail":2,"buttons":0,"ctrl":true,"shift":true,"alt":true,"meta":true}
        ])
    );
    // Reload to clear the ledger, then prove the selector-centre path carries the same bits.
    handle
        .navigate_source(&PageSource::File(fixture("gap-fixes.html")), 5_000)
        .await
        .expect("reload coordinate fixture");
    handle
        .click_modified_with_dialog(
            "#point",
            MouseButton::Left,
            1,
            5_000,
            modifiers,
            DialogPolicy::Dismiss,
        )
        .await
        .expect("modified selector click");
    let selector_ledger: serde_json::Value =
        serde_json::from_str(&text(handle.as_ref(), "#click-ledger").await)
            .expect("selector modifier ledger");
    assert_eq!(
        selector_ledger,
        serde_json::json!([
            {"type":"mousedown","detail":1,"buttons":1,"ctrl":true,"shift":true,"alt":true,"meta":true},
            {"type":"mouseup","detail":1,"buttons":0,"ctrl":true,"shift":true,"alt":true,"meta":true},
            {"type":"click","detail":1,"buttons":0,"ctrl":true,"shift":true,"alt":true,"meta":true}
        ])
    );
    handle.close().await;

    let upload = self::handle(options, "upload-multiple.html").await;
    upload
        .attach_files(
            &FileInputBatchSpec {
                selector: "#upload".to_owned(),
                paths: vec![
                    fixture("upload-payload.txt"),
                    fixture("upload-payload-2.txt"),
                ],
            },
            5_000,
        )
        .await
        .expect("complete multi-file CDP vector");
    let uploaded: serde_json::Value =
        serde_json::from_str(&text(upload.as_ref(), "#upload-state").await)
            .expect("uploaded file receipt");
    assert_eq!(
        uploaded,
        serde_json::json!([["upload-payload.txt", 20], ["upload-payload-2.txt", 14]])
    );
    let refusal = upload
        .attach_files(
            &FileInputBatchSpec {
                selector: "#single-file".to_owned(),
                paths: vec![
                    fixture("upload-payload.txt"),
                    fixture("upload-payload-2.txt"),
                ],
            },
            5_000,
        )
        .await
        .expect_err("single-file input refuses a vector");
    assert!(refusal.to_string().contains("multiple attribute"));
    upload.close().await;
}
