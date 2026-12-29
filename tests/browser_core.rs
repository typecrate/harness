//! Browser core S1/S2/S3/S9 tests: pure UTF-8/AX/keyboard/pointer plans, upload validation,
//! deterministic stub contracts, and chromiumoxide command-param conversion. No browser or network
//! is required for this file; live Chromium coverage is opt-in in `browser_core_live.rs`.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures_util::future::{FutureExt, ready};
use serde_json::{Value, json};
use typecrate_harness::tools::browser::actionability::{
    ActionabilityFailure, InteractionFailure, poll_actionability,
};
use typecrate_harness::tools::browser::capture::{
    ColorScheme, PageSource, ViewportSpec, WaitUntil,
};
use typecrate_harness::tools::browser::chromium::{
    click_command_plan, key_event_params, mouse_event_params,
};
use typecrate_harness::tools::browser::gate::GatePosture;
use typecrate_harness::tools::browser::instances::{BrowserRegistry, TypeSpec};
use typecrate_harness::tools::browser::keyboard::{
    KeyEvent, KeyEventKind, KeySpec, TypeTextSpec, text_event_plan,
};
use typecrate_harness::tools::browser::pointer::{
    DragEvent, DragEventKind, DragSpec, HoverSpec, drag_event_plan, hover_event,
};
use typecrate_harness::tools::browser::scroll::{
    ScrollContainerReport, ScrollReport, ScrollSpec, ScrollState, ScrollTarget,
    container_metrics_script, parse_container_scroll_state, perform_container_scroll_script,
    scroll_destination,
};
use typecrate_harness::tools::browser::snapshot::{
    AxSelectorHint, AxSnapshotNode, SnapshotMode, SnapshotSpec, format_aria_snapshot,
    html_snapshot_script, page_utf8, parse_html_snapshot,
};
use typecrate_harness::tools::browser::stub::{StubHandle, StubLauncher, StubSession};
use typecrate_harness::tools::browser::upload::{
    FILE_INPUT_MAX_BYTES, FILE_INPUT_MAX_PATH_BYTES, FileInputSpec, ensure_local_cdp_filesystem,
    validate_file_input_paths,
};
use typecrate_harness::tools::browser::{
    BrowserSession, EngineError, InstanceHandle, MouseButton, OpenRequest,
};
use typecrate_harness::tools::ssrf::Resolver;

static COUNTER: AtomicUsize = AtomicUsize::new(0);

struct Fixture {
    root: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let sequence = COUNTER.fetch_add(1, Ordering::Relaxed);
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../../Temp/A19/browser-core")
            .join(format!("{}-{sequence}", std::process::id()));
        std::fs::create_dir_all(&root).expect("fixture root");
        Self { root }
    }

    fn write(&self, relative: &str, contents: &[u8]) -> PathBuf {
        let path = self.root.join(relative);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).expect("fixture parent");
        }
        std::fs::write(&path, contents).expect("fixture write");
        path
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn offline_posture() -> GatePosture {
    GatePosture {
        allow_private_hosts: false,
        allowed_hosts: Vec::new(),
        resolver: Resolver::unavailable(),
    }
}

fn open_request() -> OpenRequest {
    OpenRequest {
        source: PageSource::Html {
            html: "<p>stub</p>".to_string(),
            base_url: None,
        },
        viewport: ViewportSpec::default(),
        wait_until: WaitUntil::Load,
        delay_ms: 0,
        color_scheme: ColorScheme::Light,
        timeout_ms: 30_000,
    }
}

fn state(x: f64, y: f64) -> ScrollState {
    ScrollState {
        x,
        y,
        scroll_width: 1_000.0,
        scroll_height: 1_000.0,
        viewport_width: 800.0,
        viewport_height: 200.0,
    }
}

#[test]
fn snapshot_pages_are_exact_utf8_byte_windows() {
    // A=1, é=2, 😀=4, B=1 bytes; every expected cursor is independently calculated.
    let content = "Aé😀B";
    assert_eq!(content.len(), 8);
    assert_eq!(
        page_utf8(content, 3, 0).expect("first page"),
        typecrate_harness::tools::browser::SnapshotPage {
            content: "Aé".to_string(),
            truncated: true,
            next_offset: 3,
        }
    );
    assert_eq!(
        page_utf8(content, 4, 3).expect("emoji page"),
        typecrate_harness::tools::browser::SnapshotPage {
            content: "😀".to_string(),
            truncated: true,
            next_offset: 7,
        }
    );
    assert_eq!(
        page_utf8(content, 1, 7).expect("last page"),
        typecrate_harness::tools::browser::SnapshotPage {
            content: "B".to_string(),
            truncated: false,
            next_offset: 8,
        }
    );
    assert_eq!(
        page_utf8(content, 8, 8).expect("terminal EOF page"),
        typecrate_harness::tools::browser::SnapshotPage {
            content: String::new(),
            truncated: false,
            next_offset: 8,
        }
    );
    // A mid-codepoint request advances to the next boundary instead of emitting U+FFFD.
    assert_eq!(
        page_utf8(content, 4, 2).expect("aligned start").content,
        "😀"
    );
    assert!(page_utf8(content, 1, 3).is_err(), "a scalar cannot fit");
    assert!(page_utf8(content, 0, 0).is_err());
    assert!(page_utf8(content, 1, 9).is_err());
}

#[test]
fn html_snapshot_mode_scripts_and_utf8_pages_are_exact() {
    assert_eq!(
        SnapshotMode::parse("text").expect("text"),
        SnapshotMode::Text
    );
    assert_eq!(
        SnapshotMode::parse("aria").expect("aria"),
        SnapshotMode::Aria
    );
    assert_eq!(
        SnapshotMode::parse("html").expect("html"),
        SnapshotMode::Html
    );
    assert_eq!(SnapshotMode::Html.as_str(), "html");
    assert_eq!(
        SnapshotMode::parse("markdown").expect_err("unknown mode").0,
        "browser snapshot mode must be \"text\", \"aria\", or \"html\"; received \"markdown\"."
    );

    let document_script = html_snapshot_script(None);
    assert!(document_script.contains("document.documentElement"));
    assert!(document_script.contains("root.outerHTML"));
    assert!(!document_script.contains("innerText"));
    let selected_script = html_snapshot_script(Some("#observe >> #raw"));
    assert!(selected_script.contains("const segments ="));
    assert!(selected_script.contains("resolved.el.outerHTML"));
    assert!(!selected_script.contains("scrollIntoView"));

    let markup = "<div>Aé😀B</div>";
    let decoded = parse_html_snapshot(
        &json!({"status":"ready","content":markup}),
        Some("#observe"),
    )
    .expect("HTML evaluator response");
    assert_eq!(decoded, markup);
    assert_eq!(decoded.len(), 19);

    // <div> is 5 bytes and Aé is 3, so the emoji starts at byte 8 and ends at 12.
    let first = page_utf8(&decoded, 11, 0).expect("first HTML page");
    assert_eq!(
        first,
        typecrate_harness::tools::browser::SnapshotPage {
            content: "<div>Aé".to_string(),
            truncated: true,
            next_offset: 8,
        }
    );
    let emoji = page_utf8(&decoded, 4, first.next_offset).expect("emoji HTML page");
    assert_eq!(
        emoji,
        typecrate_harness::tools::browser::SnapshotPage {
            content: "😀".to_string(),
            truncated: true,
            next_offset: 12,
        }
    );
    let tail = page_utf8(&decoded, 7, emoji.next_offset).expect("HTML tail");
    assert_eq!(
        tail,
        typecrate_harness::tools::browser::SnapshotPage {
            content: "B</div>".to_string(),
            truncated: false,
            next_offset: 19,
        }
    );

    let too_large = parse_html_snapshot(
        &json!({"status":"ready","contentTooLarge":true,"serializationChars":4194305}),
        None,
    )
    .expect_err("oversized serialization");
    assert_eq!(
        too_large.to_string(),
        "browser snapshot HTML serialization exceeded 4194304 UTF-16 code units (4194305 reported); use a narrower selector or a smaller document."
    );
}

fn ax_node(
    id: &str,
    parent: Option<&str>,
    children: &[&str],
    role: Option<&str>,
    name: Option<&str>,
    backend: i64,
) -> AxSnapshotNode {
    AxSnapshotNode {
        id: id.to_string(),
        parent_id: parent.map(str::to_string),
        child_ids: children.iter().map(|child| child.to_string()).collect(),
        backend_node_id: Some(backend),
        ignored: false,
        role: role.map(str::to_string),
        name: name.map(str::to_string),
        value: None,
        properties: Vec::new(),
    }
}

#[test]
fn aria_format_is_compact_indented_and_selector_addressable() {
    let mut root = ax_node(
        "root",
        None,
        &["heading", "button", "field", "text"],
        Some("document"),
        None,
        1,
    );
    root.ignored = false;
    let mut heading = ax_node(
        "heading",
        Some("root"),
        &["heading-text"],
        Some("heading"),
        Some("Welcome"),
        11,
    );
    heading.properties.push(("level".to_string(), json!(1)));
    let heading_text = ax_node(
        "heading-text",
        Some("heading"),
        &[],
        Some("StaticText"),
        Some("Welcome"),
        111,
    );
    let mut button = ax_node(
        "button",
        Some("root"),
        &["button-text"],
        Some("button"),
        Some("Save"),
        12,
    );
    button
        .properties
        .push(("disabled".to_string(), json!(true)));
    let button_text = ax_node(
        "button-text",
        Some("button"),
        &[],
        Some("StaticText"),
        Some("Save"),
        121,
    );
    let mut field = ax_node(
        "field",
        Some("root"),
        &[],
        Some("textbox"),
        Some("Email"),
        13,
    );
    field.value = Some(json!("a@example.test"));
    field.properties.push(("required".to_string(), json!(true)));
    let text = ax_node(
        "text",
        Some("root"),
        &[],
        Some("StaticText"),
        Some("Hello"),
        14,
    );
    let nodes = vec![
        root,
        heading,
        heading_text,
        button,
        button_text,
        field,
        text,
    ];
    let hints = HashMap::from([
        (
            11,
            AxSelectorHint {
                id: Some("title".to_string()),
                name: Some("main-title".to_string()),
            },
        ),
        (
            12,
            AxSelectorHint {
                id: Some("save".to_string()),
                name: Some("save".to_string()),
            },
        ),
        (
            13,
            AxSelectorHint {
                id: Some("email".to_string()),
                name: Some("email".to_string()),
            },
        ),
    ]);

    assert_eq!(
        format_aria_snapshot(&nodes, Some("root"), &hints).expect("ARIA format"),
        "document\n  heading \"Welcome\" level=1 [#title][name=\"main-title\"]\n  button \"Save\" disabled [#save][name=\"save\"]\n  textbox \"Email\" value=\"a@example.test\" required [#email][name=\"email\"]\n  text \"Hello\""
    );
    assert!(format_aria_snapshot(&nodes, Some("missing"), &hints).is_err());
}

#[test]
fn keyboard_plans_distinguish_text_controls_and_modifiers() {
    let plan = KeySpec::parse("Control+Shift+a")
        .expect("Playwright modifier grammar")
        .event_plan()
        .expect("key plan");
    assert_eq!(
        plan.events,
        vec![
            KeyEvent {
                kind: KeyEventKind::RawKeyDown,
                key: "A".to_string(),
                code: "KeyA".to_string(),
                text: None,
                modifiers: 10,
                windows_virtual_key_code: 65,
                native_virtual_key_code: 65,
            },
            KeyEvent {
                kind: KeyEventKind::KeyUp,
                key: "A".to_string(),
                code: "KeyA".to_string(),
                text: None,
                modifiers: 10,
                windows_virtual_key_code: 65,
                native_virtual_key_code: 65,
            },
        ]
    );

    let shifted = KeySpec::parse("Shift+a")
        .expect("shift grammar")
        .event_plan()
        .expect("shift plan");
    assert_eq!(shifted.events[0].kind, KeyEventKind::KeyDown);
    assert_eq!(shifted.events[0].text.as_deref(), Some("A"));
    assert_eq!(shifted.events[0].modifiers, 8);

    let control = KeySpec::parse("Control+a")
        .expect("ctrl grammar")
        .event_plan()
        .expect("plan");
    assert_eq!(control.events[0].kind, KeyEventKind::RawKeyDown);
    assert_eq!(control.events[0].text, None);
    assert_eq!(control.events[0].modifiers, 2);
    assert_eq!(control.events[1].modifiers, 2);

    let escape = KeySpec::parse("Escape")
        .expect("Escape")
        .event_plan()
        .expect("plan");
    assert_eq!(escape.events[0].kind, KeyEventKind::RawKeyDown);
    assert_eq!(escape.events[0].code, "Escape");
    assert_eq!(escape.events[0].windows_virtual_key_code, 27);
    assert_eq!(escape.events[0].text, None);

    let enter = KeySpec::parse("Enter")
        .expect("Enter")
        .event_plan()
        .expect("plan");
    assert_eq!(enter.events[0].kind, KeyEventKind::KeyDown);
    assert_eq!(enter.events[0].text.as_deref(), Some("\r"));
    assert_eq!(enter.events[1].text, None);

    let f5 = KeySpec::parse("F5")
        .expect("F5")
        .event_plan()
        .expect("plan");
    assert_eq!(f5.events[0].windows_virtual_key_code, 116);
    assert_eq!(f5.events[0].text, None);

    // A physical modifier releases its own bit; the next ordinary key starts at mask zero.
    let control_key = KeySpec::parse("Control")
        .expect("Control")
        .event_plan()
        .expect("plan");
    assert_eq!(control_key.events[0].modifiers, 2);
    assert_eq!(control_key.events[1].modifiers, 0);
    let next = KeySpec::parse("b").expect("b").event_plan().expect("plan");
    assert_eq!(next.events[0].modifiers, 0);
    assert_eq!(next.events[0].text.as_deref(), Some("b"));

    let unicode = text_event_plan("é").expect("unicode text");
    assert_eq!(unicode.events.len(), 2);
    assert_eq!(unicode.events[0].text.as_deref(), Some("é"));
    assert_eq!(unicode.events[1].text, None);
    assert!(KeySpec::parse("NotAKey").is_err());
    assert!(KeySpec::parse("F13").is_err());
}

#[test]
fn scroll_destinations_and_reports_are_exact() {
    let initial = state(10.0, 100.0);
    assert_eq!(
        scroll_destination(
            &ScrollSpec {
                to: ScrollTarget::Top,
                ..ScrollSpec::default()
            },
            initial
        )
        .expect("top"),
        (0.0, 0.0)
    );
    assert_eq!(
        scroll_destination(
            &ScrollSpec {
                to: ScrollTarget::Bottom,
                ..ScrollSpec::default()
            },
            initial
        )
        .expect("bottom"),
        (10.0, 1_000.0)
    );
    assert_eq!(
        scroll_destination(
            &ScrollSpec {
                to: ScrollTarget::By,
                x: Some(5.0),
                y: Some(-50.0),
                selector: None,
                container: None,
            },
            initial,
        )
        .expect("relative"),
        (15.0, 50.0)
    );
    assert_eq!(
        scroll_destination(
            &ScrollSpec {
                to: ScrollTarget::To,
                x: Some(20.0),
                y: None,
                selector: None,
                container: None,
            },
            initial,
        )
        .expect("absolute axis patch"),
        (20.0, 100.0)
    );
    assert!(
        scroll_destination(
            &ScrollSpec {
                to: ScrollTarget::By,
                x: Some(f64::NAN),
                y: None,
                selector: None,
                container: None,
            },
            initial,
        )
        .is_err()
    );

    let bottom = state(0.0, 800.0).report();
    assert_eq!(
        bottom,
        ScrollReport {
            scroll_y: 800.0,
            scroll_height: 1_000.0,
            viewport_height: 200.0,
            at_bottom: true,
            container: None,
        }
    );
    assert!(state(0.0, 799.0).report().at_bottom);
    assert!(!state(0.0, 798.0).report().at_bottom);
}

#[test]
fn container_scroll_reuses_destination_clamping_and_element_scripts() {
    let initial = ScrollState {
        x: 100.0,
        y: 120.0,
        scroll_width: 600.0,
        scroll_height: 500.0,
        viewport_width: 200.0,
        viewport_height: 100.0,
    };
    let spec = |to, x, y| ScrollSpec {
        to,
        x,
        y,
        container: Some("#pane".to_string()),
        ..ScrollSpec::default()
    };

    // Bottom preserves the current horizontal axis exactly like the existing document model;
    // By/To address both element axes and Top resets both to the element origin.
    for (request, expected) in [
        (spec(ScrollTarget::Top, None, None), (0.0, 0.0)),
        (spec(ScrollTarget::Bottom, None, None), (100.0, 500.0)),
        (
            spec(ScrollTarget::By, Some(50.0), Some(-20.0)),
            (150.0, 100.0),
        ),
        (spec(ScrollTarget::To, Some(20.0), None), (20.0, 120.0)),
        (spec(ScrollTarget::To, None, Some(80.0)), (100.0, 80.0)),
    ] {
        assert_eq!(
            scroll_destination(&request, initial).expect("container destination"),
            expected
        );
    }

    let clamp = |request: ScrollSpec, state: ScrollState| {
        let (x, y) = scroll_destination(&request, state).expect("finite destination");
        ScrollState { x, y, ..state }
            .clamped()
            .validate_container()
            .expect("valid clamped element geometry")
    };
    let maximum = clamp(
        spec(ScrollTarget::To, Some(9_999.0), Some(9_999.0)),
        initial,
    );
    assert_eq!((maximum.x, maximum.y), (400.0, 400.0));
    assert_eq!(
        maximum.container_report("#pane"),
        ScrollContainerReport {
            selector: "#pane".to_string(),
            scroll_left: 400.0,
            scroll_top: 400.0,
            scroll_width: 600.0,
            scroll_height: 500.0,
            client_width: 200.0,
            client_height: 100.0,
            at_bottom: true,
            at_right: true,
        }
    );

    // A request beyond an already-clamped edge is a successful no-op, not a false failure.
    let at_maximum = ScrollState {
        x: 400.0,
        y: 400.0,
        ..initial
    };
    let still_maximum = clamp(spec(ScrollTarget::By, Some(100.0), Some(100.0)), at_maximum);
    assert_eq!((still_maximum.x, still_maximum.y), (400.0, 400.0));
    let bottom = clamp(spec(ScrollTarget::Bottom, None, None), initial);
    assert_eq!((bottom.x, bottom.y), (100.0, 400.0));
    let origin = clamp(spec(ScrollTarget::By, Some(-200.0), Some(-200.0)), initial);
    assert_eq!((origin.x, origin.y), (0.0, 0.0));

    let metrics = container_metrics_script("#pane");
    assert!(metrics.contains("el.scrollLeft"));
    assert!(metrics.contains("el.scrollTop"));
    assert!(metrics.contains("el.clientWidth"));
    assert!(metrics.contains("el.clientHeight"));
    assert!(!metrics.contains("scrollIntoView"));
    assert!(!metrics.contains("window.scrollTo"));
    let perform = perform_container_scroll_script("#pane", 40.0, 80.0);
    assert!(perform.contains("const segments ="));
    assert!(perform.contains("el.scrollTo({ left: 40, top: 80, behavior: 'instant' });"));
    assert!(!perform.contains("scrollIntoView"));
    assert!(!perform.contains("window.scrollTo"));

    let geometry = json!({
        "status":"ready","x":100,"y":120,"scrollWidth":600,"scrollHeight":500,
        "clientWidth":200,"clientHeight":100,"scrollable":true,"canScroll":true
    });
    assert_eq!(
        parse_container_scroll_state(&geometry, "#pane").expect("element geometry"),
        initial
    );
    let plain = json!({
        "status":"ready","x":0,"y":0,"scrollWidth":200,"scrollHeight":100,
        "clientWidth":200,"clientHeight":100,"scrollable":false,"canScroll":true
    });
    assert_eq!(
        parse_container_scroll_state(&plain, "#plain")
            .expect_err("non-scrollable element")
            .0,
        "browser scroll container \"#plain\" is not scrollable; scrollWidth/scrollHeight must exceed clientWidth/clientHeight on at least one axis."
    );
    let wrong = json!({
        "status":"ready","x":0,"y":0,"scrollWidth":600,"scrollHeight":500,
        "clientWidth":200,"clientHeight":100,"scrollable":true,"canScroll":false
    });
    assert_eq!(
        parse_container_scroll_state(&wrong, "#wrong")
            .expect_err("unsupported element")
            .0,
        "browser scroll container \"#wrong\" does not support element.scrollTo."
    );
    let mut invalid = geometry.clone();
    invalid["clientWidth"] = json!(-1);
    assert_eq!(
        parse_container_scroll_state(&invalid, "#pane")
            .expect_err("negative client width")
            .0,
        "browser scroll container geometry has a negative scroll extent or client size."
    );
    invalid["x"] = Value::Null;
    assert_eq!(
        parse_container_scroll_state(&invalid, "#pane")
            .expect_err("missing x")
            .0,
        "browser scroll container geometry is missing x."
    );

    let conflict = ScrollSpec {
        selector: Some("#target".to_string()),
        container: Some("#pane".to_string()),
        ..ScrollSpec::default()
    };
    assert_eq!(
        conflict
            .validate()
            .expect_err("selector/container conflict")
            .0,
        "browser scroll selector and container are mutually exclusive; centre selector or scroll container, not both."
    );
}

#[test]
fn pointer_plans_have_bounded_steps_and_balanced_masks() {
    assert_eq!(
        hover_event(12.5, 40.0).expect("hover"),
        DragEvent {
            kind: DragEventKind::MouseMoved,
            x: 12.5,
            y: 40.0,
            button: None,
            buttons: 0,
            click_count: 0,
        }
    );
    assert_eq!(
        drag_event_plan((0.0, 0.0), (20.0, 40.0), 2).expect("drag plan"),
        vec![
            DragEvent {
                kind: DragEventKind::MouseMoved,
                x: 0.0,
                y: 0.0,
                button: None,
                buttons: 0,
                click_count: 0
            },
            DragEvent {
                kind: DragEventKind::MousePressed,
                x: 0.0,
                y: 0.0,
                button: Some(MouseButton::Left),
                buttons: 1,
                click_count: 1
            },
            DragEvent {
                kind: DragEventKind::MouseMoved,
                x: 10.0,
                y: 20.0,
                button: Some(MouseButton::Left),
                buttons: 1,
                click_count: 0
            },
            DragEvent {
                kind: DragEventKind::MouseMoved,
                x: 20.0,
                y: 40.0,
                button: Some(MouseButton::Left),
                buttons: 1,
                click_count: 0
            },
            DragEvent {
                kind: DragEventKind::MouseReleased,
                x: 20.0,
                y: 40.0,
                button: Some(MouseButton::Left),
                buttons: 0,
                click_count: 1
            },
        ]
    );
    assert!(drag_event_plan((0.0, 0.0), (1.0, 1.0), 0).is_err());
    assert!(drag_event_plan((0.0, 0.0), (1.0, 1.0), 65).is_err());
}

#[test]
fn chromium_command_params_preserve_key_and_mouse_fields() {
    let event = KeySpec::parse("Control+a")
        .expect("key")
        .event_plan()
        .expect("plan")
        .events
        .remove(0);
    let params = key_event_params(&event).expect("CDP key params");
    assert_eq!(params.key.as_deref(), Some("a"));
    assert_eq!(params.code.as_deref(), Some("KeyA"));
    assert_eq!(params.text, None);
    assert_eq!(params.modifiers, Some(2));
    assert_eq!(params.windows_virtual_key_code, Some(65));

    let drag = drag_event_plan((0.0, 0.0), (20.0, 40.0), 1).expect("plan");
    let pressed = mouse_event_params(&drag[1]).expect("pressed params");
    assert_eq!(pressed.buttons, Some(1));
    assert_eq!(
        pressed.button,
        Some(chromiumoxide::cdp::browser_protocol::input::MouseButton::Left)
    );
    let moved = mouse_event_params(&drag[2]).expect("move params");
    assert_eq!(moved.buttons, Some(1));
    assert_eq!(
        moved.button,
        Some(chromiumoxide::cdp::browser_protocol::input::MouseButton::Left)
    );
    let released = mouse_event_params(drag.last().expect("release")).expect("release params");
    assert_eq!(released.buttons, Some(0));
}

#[test]
fn double_click_command_plan_has_two_complete_zero_release_pairs() {
    use chromiumoxide::cdp::browser_protocol::input::{
        DispatchMouseEventType, MouseButton as CdpMouseButton,
    };

    let plan = click_command_plan(10.0, 20.0, MouseButton::Right, 2).expect("double click plan");
    let observed = plan
        .iter()
        .map(|params| {
            (
                params.r#type.clone(),
                params.x,
                params.y,
                params.button.clone(),
                params.buttons,
                params.click_count,
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        observed,
        vec![
            (
                DispatchMouseEventType::MousePressed,
                10.0,
                20.0,
                Some(CdpMouseButton::Right),
                Some(2),
                Some(1),
            ),
            (
                DispatchMouseEventType::MouseReleased,
                10.0,
                20.0,
                Some(CdpMouseButton::Right),
                Some(0),
                Some(1),
            ),
            (
                DispatchMouseEventType::MousePressed,
                10.0,
                20.0,
                Some(CdpMouseButton::Right),
                Some(2),
                Some(2),
            ),
            (
                DispatchMouseEventType::MouseReleased,
                10.0,
                20.0,
                Some(CdpMouseButton::Right),
                Some(0),
                Some(2),
            ),
        ]
    );

    assert!(plan.iter().all(|params| params.modifiers.is_none()));
    let single = click_command_plan(10.0, 20.0, MouseButton::Left, 3).expect("single plan");
    assert_eq!(single.len(), 2);
    assert_eq!(single[0].click_count, Some(3));
    assert_eq!(single[0].buttons, Some(1));
    assert_eq!(single[1].click_count, Some(3));
    assert_eq!(single[1].buttons, Some(0));
}

#[test]
fn coordinate_click_plan_keeps_modifier_bits_separate_from_button_masks() {
    use typecrate_harness::tools::browser::KeyModifiers;
    use typecrate_harness::tools::browser::chromium::{
        click_command_plan_with_modifiers, mouse_move_command,
    };

    let modifiers = KeyModifiers {
        ctrl: true,
        shift: true,
        alt: true,
        meta: true,
    };
    let plan = click_command_plan_with_modifiers(7.0, 9.0, MouseButton::Left, 2, modifiers)
        .expect("modified double-click plan");
    assert_eq!(plan.len(), 4);
    assert_eq!(
        plan.iter()
            .map(|params| (params.buttons, params.click_count, params.modifiers))
            .collect::<Vec<_>>(),
        vec![
            (Some(1), Some(1), Some(15)),
            (Some(0), Some(1), Some(15)),
            (Some(1), Some(2), Some(15)),
            (Some(0), Some(2), Some(15))
        ]
    );
    let movement = mouse_move_command(7.0, 9.0, modifiers).expect("modified movement");
    assert_eq!(movement.buttons, Some(0));
    assert_eq!(movement.modifiers, Some(15));
}

#[test]
fn upload_validation_enforces_local_regular_file_and_symlink_containment() {
    let fixture = Fixture::new();
    let file = fixture.write("page/payload.txt", b"abc");
    let canonical = validate_file_input_paths(&[file.clone()]).expect("regular file");
    assert_eq!(
        canonical,
        vec![std::fs::canonicalize(file).expect("canonical")]
    );
    assert!(validate_file_input_paths(&[]).is_err());
    let many = (0..16)
        .map(|index| fixture.write(&format!("page/many-{index}.txt"), b"many"))
        .collect::<Vec<_>>();
    assert_eq!(
        validate_file_input_paths(&many)
            .expect("sixteen files")
            .len(),
        16
    );
    let seventeen = (0..17)
        .map(|index| fixture.write(&format!("page/seventeen-{index}.txt"), b"many"))
        .collect::<Vec<_>>();
    assert!(validate_file_input_paths(&seventeen).is_err());
    assert!(validate_file_input_paths(&[fixture.root.join("a"), fixture.root.join("b")]).is_err());
    assert!(
        validate_file_input_paths(&[fixture.root.clone()]).is_err(),
        "directory"
    );

    let outside = fixture.write("outside.txt", b"outside");
    let escape = fixture.root.join("page/escape.txt");
    std::os::unix::fs::symlink(&outside, &escape).expect("escape symlink");
    assert!(validate_file_input_paths(&[escape]).is_err());

    let inside_target = fixture.write("page/inside.txt", b"inside");
    let inside_link = fixture.root.join("page/inside-link.txt");
    std::os::unix::fs::symlink(&inside_target, &inside_link).expect("inside symlink");
    assert!(validate_file_input_paths(&[inside_link]).is_ok());

    let large = fixture.root.join("page/large.bin");
    let handle = std::fs::File::create(&large).expect("large file");
    handle
        .set_len(FILE_INPUT_MAX_BYTES + 1)
        .expect("sparse large file");
    assert!(validate_file_input_paths(&[large]).is_err());

    let too_long = PathBuf::from("x".repeat(FILE_INPUT_MAX_PATH_BYTES + 1));
    assert!(validate_file_input_paths(&[too_long]).is_err());
    assert!(ensure_local_cdp_filesystem(true).is_err());
    assert!(ensure_local_cdp_filesystem(false).is_ok());
}

#[tokio::test]
async fn stub_session_and_handle_expose_snapshot_scroll_keyboard_and_upload_contracts() {
    let session = StubSession::new(open_request());
    session.script_snapshot("Aé😀B");
    let page = session
        .snapshot(&SnapshotSpec {
            max_bytes: 3,
            ..SnapshotSpec::default()
        })
        .await
        .expect("stub session snapshot");
    assert_eq!(page.content, "Aé");
    assert_eq!(page.next_offset, 3);
    session.script_scroll_state(state(0.0, 0.0));
    let report = session
        .scroll(&ScrollSpec {
            to: ScrollTarget::Bottom,
            ..ScrollSpec::default()
        })
        .await
        .expect("stub session scroll");
    assert_eq!(report.scroll_y, 800.0);
    assert!(report.at_bottom);
    assert_eq!(session.scroll_offset().await.expect("offset"), (0.0, 800.0));
    let unsupported = session
        .scroll(&ScrollSpec {
            to: ScrollTarget::Bottom,
            container: Some("#pane".to_string()),
            ..ScrollSpec::default()
        })
        .await
        .expect_err("pooled stub cannot invent element geometry");
    assert_eq!(
        unsupported.0,
        "browser stub does not support container scrolling; no element scroll offset was changed."
    );
    assert_eq!(session.scroll_offset().await.expect("offset"), (0.0, 800.0));

    let handle = StubHandle::new("stub-core");
    handle.script_snapshot("Aé😀B");
    let selected = handle
        .snapshot(&SnapshotSpec {
            selector: Some("#observe".to_string()),
            mode: SnapshotMode::Aria,
            max_bytes: 4,
            offset: 3,
        })
        .await
        .expect("stub handle snapshot");
    assert_eq!(selected.content, "😀");
    assert_eq!(selected.next_offset, 7);

    handle
        .press_key(&KeySpec::parse("Control+a").expect("key"), 1_000)
        .await
        .expect("key");
    handle
        .type_text(
            &TypeTextSpec {
                selector: None,
                text: "Aé".to_string(),
            },
            1_000,
        )
        .await
        .expect("focused typing");
    assert_eq!(handle.key_plans.lock().expect("keys").len(), 1);
    assert_eq!(
        handle.focused_typed.lock().expect("typed").clone(),
        vec![(None, "Aé".to_string())]
    );

    handle
        .hover(
            &HoverSpec {
                selector: "#hover".to_string(),
            },
            1_000,
        )
        .await
        .expect("hover");
    handle
        .drag(
            &DragSpec {
                source: "#a".to_string(),
                target: "#b".to_string(),
                steps: 2,
            },
            1_000,
        )
        .await
        .expect("drag");
    assert_eq!(
        handle.hovers.lock().expect("hovers").clone(),
        vec!["#hover"]
    );
    assert_eq!(handle.drag_plans.lock().expect("drag plans").len(), 1);

    let fixture = Fixture::new();
    let upload = fixture.write("payload.txt", b"upload");
    handle
        .attach_file(
            &FileInputSpec {
                selector: "#upload".to_string(),
                path: upload.clone(),
            },
            1_000,
        )
        .await
        .expect("attachment");
    assert_eq!(
        handle.attachments.lock().expect("attachments").clone(),
        vec![(
            "#upload".to_string(),
            std::fs::canonicalize(upload).expect("canonical")
        )]
    );
}

#[tokio::test]
async fn registry_handle_session_delegates_new_observation_and_scroll_verbs() {
    let launcher = Arc::new(StubLauncher::default());
    let registry = BrowserRegistry::new_legacy(Arc::clone(&launcher), offline_posture(), 2);
    registry.start(Default::default()).await.expect("start");
    let handle = launcher
        .last_handle
        .lock()
        .expect("handle")
        .clone()
        .expect("handle");
    handle.script_snapshot("Aé😀B");
    handle.script_scroll_state(state(0.0, 0.0));
    let session = registry.session("browser-1").expect("session");
    let page = session
        .snapshot(&SnapshotSpec::default())
        .await
        .expect("snapshot");
    assert_eq!(page.content, "Aé😀B");
    let report = session
        .scroll(&ScrollSpec {
            to: ScrollTarget::To,
            y: Some(200.0),
            ..ScrollSpec::default()
        })
        .await
        .expect("scroll");
    assert_eq!(report.scroll_y, 200.0);

    // The registry-level scroll uses the same post-action document report as click/type.
    handle.script_document("file:///after-scroll", "After scroll");
    let outcome = registry
        .scroll(
            "browser-1",
            &ScrollSpec {
                to: ScrollTarget::To,
                y: Some(300.0),
                ..ScrollSpec::default()
            },
        )
        .await
        .expect("registry scroll receipt");
    assert_eq!(outcome.scroll.scroll_y, 300.0);
    assert_eq!(outcome.interaction.url, "file:///after-scroll");
    assert_eq!(outcome.interaction.title, "After scroll");
    registry.dispose().await;
}

async fn budget_registry() -> (
    Arc<StubLauncher>,
    BrowserRegistry<StubLauncher>,
    Arc<StubHandle>,
) {
    let launcher = Arc::new(StubLauncher::default());
    let registry = BrowserRegistry::new_legacy(Arc::clone(&launcher), offline_posture(), 2);
    registry.start(Default::default()).await.expect("start");
    let handle = launcher
        .last_handle
        .lock()
        .expect("handle")
        .clone()
        .expect("handle");
    (launcher, registry, handle)
}

fn budget_type(timeout_ms: u64, press_enter: bool) -> TypeSpec {
    TypeSpec {
        selector: "#field".to_string(),
        text: "x".to_string(),
        press_enter,
        timeout_ms,
    }
}

#[tokio::test]
async fn zero_actionability_budget_never_polls_the_evaluator() {
    let calls = AtomicUsize::new(0);
    let error = poll_actionability(
        |_script: String| {
            calls.fetch_add(1, Ordering::SeqCst);
            ready(Ok(json!({ "status": "ready", "x": 1.0, "y": 2.0 }))).boxed()
        },
        "#field",
        0,
    )
    .await
    .expect_err("zero budget must time out");

    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        error,
        ActionabilityFailure::TimedOut {
            timeout_ms: 0,
            last: None,
            absent: false,
        }
    );
}

#[tokio::test]
async fn type_and_optional_enter_receive_one_monotonic_budget() {
    let (_launcher, registry, handle) = budget_registry().await;
    handle.script_operation_advance(20, 0);

    registry
        .type_into("browser-1", &budget_type(1_000, true))
        .await
        .expect("type and Enter fit the shared budget");

    let type_timeouts = handle.type_timeouts.lock().expect("type timeouts").clone();
    assert_eq!(type_timeouts.len(), 1);
    let operation_budget = type_timeouts[0];
    assert!(operation_budget > 0 && operation_budget <= 1_000);
    let enter_timeouts = handle
        .enter_timeouts
        .lock()
        .expect("enter timeouts")
        .clone();
    assert_eq!(enter_timeouts.len(), 1);
    assert!(
        enter_timeouts[0] > 0 && enter_timeouts[0] < operation_budget,
        "Enter must receive only the remaining budget: {enter_timeouts:?}"
    );
    assert_eq!(handle.entered.lock().expect("entered").len(), 1);
    registry.dispose().await;
}

#[tokio::test]
async fn exhausted_enter_budget_skips_enter_and_the_report_wait() {
    let (_launcher, registry, handle) = budget_registry().await;
    handle.script_operation_advance(20, 1_000);
    handle.navigation_waits.store(0, Ordering::SeqCst);

    let error = registry
        .type_into("browser-1", &budget_type(500, true))
        .await
        .expect_err("the combined 500 ms budget is exhausted");

    assert_eq!(
        error.to_string(),
        "userType timed out after 500 ms waiting for \"#field\" in browser-1; raise \"timeoutMs\" or check the selector and the element's state."
    );
    let type_timeouts = handle.type_timeouts.lock().expect("type timeouts").clone();
    assert_eq!(type_timeouts.len(), 1);
    let operation_budget = type_timeouts[0];
    assert!(operation_budget > 0 && operation_budget <= 500);
    let enter_timeouts = handle
        .enter_timeouts
        .lock()
        .expect("enter timeouts")
        .clone();
    assert_eq!(enter_timeouts.len(), 1);
    assert!(enter_timeouts[0] > 0 && enter_timeouts[0] < operation_budget);
    assert_eq!(handle.typed.lock().expect("typed").len(), 1);
    assert!(handle.entered.lock().expect("entered").is_empty());
    assert_eq!(handle.navigation_waits.load(Ordering::SeqCst), 0);
    registry.dispose().await;
}

#[tokio::test]
async fn zero_operation_budget_performs_no_action_or_report_wait() {
    let (_launcher, registry, handle) = budget_registry().await;
    handle.navigation_waits.store(0, Ordering::SeqCst);
    let url_reads = handle.url_reads.load(Ordering::SeqCst);
    let title_reads = handle.title_reads.load(Ordering::SeqCst);

    let error = registry
        .type_into("browser-1", &budget_type(0, true))
        .await
        .expect_err("zero budget is immediate");

    assert_eq!(
        error.to_string(),
        "userType timed out after 0 ms waiting for \"#field\" in browser-1; raise \"timeoutMs\" or check the selector and the element's state."
    );
    assert!(
        handle
            .type_timeouts
            .lock()
            .expect("type timeouts")
            .is_empty()
    );
    assert!(
        handle
            .enter_timeouts
            .lock()
            .expect("enter timeouts")
            .is_empty()
    );
    assert!(handle.typed.lock().expect("typed").is_empty());
    assert!(handle.entered.lock().expect("entered").is_empty());
    assert_eq!(handle.navigation_waits.load(Ordering::SeqCst), 0);
    assert_eq!(handle.url_reads.load(Ordering::SeqCst), url_reads);
    assert_eq!(handle.title_reads.load(Ordering::SeqCst), title_reads);
    registry.dispose().await;
}

#[tokio::test]
async fn focused_type_text_with_enter_preserves_window_and_budget() {
    let (_launcher, registry, handle) = budget_registry().await;
    handle.script_operation_advance(20, 0);
    handle.script_blocked_during("allowedHosts");

    registry
        .type_text_with_enter(
            "browser-1",
            &TypeTextSpec {
                selector: None,
                text: "Aé".to_string(),
            },
            true,
            1_000,
        )
        .await
        .expect("focused typing and Enter share one operation");

    assert_eq!(
        handle.focused_typed.lock().expect("focused typed").clone(),
        vec![(None, "Aé".to_string())]
    );
    assert_eq!(
        handle.entered.lock().expect("entered").clone(),
        vec![String::new()],
        "an omitted selector stays focused instead of resolving an empty CSS selector"
    );
    assert_eq!(handle.typed_plans.lock().expect("typed plans").len(), 1);
    assert_eq!(handle.key_plans.lock().expect("key plans").len(), 1);
    assert_eq!(
        handle.blocked_navigation().as_deref(),
        Some("allowedHosts"),
        "Enter must not clear the typing operation's refusal window"
    );

    let type_timeouts = handle.type_timeouts.lock().expect("type timeouts").clone();
    assert_eq!(type_timeouts.len(), 1);
    let operation_budget = type_timeouts[0];
    assert!(operation_budget > 0 && operation_budget <= 1_000);
    let enter_timeouts = handle
        .enter_timeouts
        .lock()
        .expect("enter timeouts")
        .clone();
    assert_eq!(enter_timeouts.len(), 1);
    assert!(
        enter_timeouts[0] > 0 && enter_timeouts[0] < operation_budget,
        "Enter receives only the remaining budget: {enter_timeouts:?}"
    );
    registry.dispose().await;
}

#[tokio::test]
async fn selected_type_text_with_enter_keeps_the_same_selector() {
    let (_launcher, registry, handle) = budget_registry().await;

    registry
        .type_text_with_enter(
            "browser-1",
            &TypeTextSpec {
                selector: Some("#field".to_string()),
                text: "x".to_string(),
            },
            true,
            1_000,
        )
        .await
        .expect("selected typing and Enter");

    assert_eq!(
        handle.focused_typed.lock().expect("focused typed").clone(),
        vec![(Some("#field".to_string()), "x".to_string())]
    );
    assert_eq!(
        handle.entered.lock().expect("entered").clone(),
        vec!["#field".to_string()]
    );
    registry.dispose().await;
}

#[tokio::test]
async fn type_text_with_enter_exhaustion_skips_enter_and_report() {
    let (_launcher, registry, handle) = budget_registry().await;
    handle.script_operation_advance(20, 1_000);
    handle.navigation_waits.store(0, Ordering::SeqCst);

    let error = registry
        .type_text_with_enter(
            "browser-1",
            &TypeTextSpec {
                selector: Some("#field".to_string()),
                text: "x".to_string(),
            },
            true,
            500,
        )
        .await
        .expect_err("the shared operation budget is exhausted during Enter");

    assert_eq!(
        error.to_string(),
        "userType timed out after 500 ms waiting for \"#field\" in browser-1; raise \"timeoutMs\" or check the selector and the element's state."
    );
    assert_eq!(
        handle.typed.lock().expect("typed").clone(),
        vec![("#field".to_string(), "x".to_string())]
    );
    assert!(handle.entered.lock().expect("entered").is_empty());
    assert_eq!(handle.navigation_waits.load(Ordering::SeqCst), 0);
    registry.dispose().await;
}

#[tokio::test]
async fn registry_scroll_preserves_pending_report_shape() {
    let (_launcher, registry, handle) = budget_registry().await;
    handle.script_scroll_state(state(0.0, 0.0));
    handle.script_navigation(typecrate_harness::tools::browser::NavigationState {
        pending: true,
        committed: false,
        url: Some("file:///pending".to_string()),
    });
    let waits_before = handle.navigation_waits.load(Ordering::SeqCst);

    let outcome = registry
        .scroll(
            "browser-1",
            &ScrollSpec {
                to: ScrollTarget::Bottom,
                ..ScrollSpec::default()
            },
        )
        .await
        .expect("scroll returns the unchanged report shape");

    assert_eq!(
        outcome.scroll,
        ScrollReport {
            scroll_y: 800.0,
            scroll_height: 1_000.0,
            viewport_height: 200.0,
            at_bottom: true,
            container: None,
        }
    );
    assert_eq!(outcome.interaction.id, "browser-1");
    assert_eq!(outcome.interaction.url, "file:///pending");
    assert_eq!(outcome.interaction.title, "");
    assert!(outcome.interaction.navigating);
    assert_eq!(outcome.interaction.previous_url, "about:blank");
    assert_eq!(outcome.interaction.url_changed, Some(true));
    assert_eq!(
        handle.navigation_waits.load(Ordering::SeqCst),
        waits_before + 1
    );
    assert_eq!(handle.reads_while_pending.load(Ordering::SeqCst), 0);
    registry.dispose().await;
}

#[tokio::test]
async fn zero_budget_skips_all_new_registry_handle_verbs() {
    let (_launcher, registry, handle) = budget_registry().await;
    handle.navigation_waits.store(0, Ordering::SeqCst);
    let url_reads = handle.url_reads.load(Ordering::SeqCst);
    let title_reads = handle.title_reads.load(Ordering::SeqCst);
    let focused = TypeTextSpec {
        selector: None,
        text: "x".to_string(),
    };

    let error = registry
        .type_text_with_enter("browser-1", &focused, true, 0)
        .await
        .expect_err("zero budget is immediate");
    assert_eq!(
        error.to_string(),
        "userType timed out after 0 ms waiting for \"\" in browser-1; raise \"timeoutMs\" or check the selector and the element's state."
    );

    let error = registry
        .type_text("browser-1", &focused, 0)
        .await
        .expect_err("zero budget is immediate");
    assert_eq!(
        error.to_string(),
        "userType timed out after 0 ms waiting for \"\" in browser-1; raise \"timeoutMs\" or check the selector and the element's state."
    );

    let error = registry
        .press_key("browser-1", &KeySpec::parse("a").expect("key"), 0)
        .await
        .expect_err("zero budget is immediate");
    assert_eq!(
        error.to_string(),
        "browser key timed out after 0 ms waiting for \"\" in browser-1; raise \"timeoutMs\" or check the selector and the element's state."
    );

    let error = registry
        .hover(
            "browser-1",
            &HoverSpec {
                selector: "#h".to_string(),
            },
            0,
        )
        .await
        .expect_err("zero budget is immediate");
    assert_eq!(
        error.to_string(),
        "browser hover timed out after 0 ms waiting for \"#h\" in browser-1; raise \"timeoutMs\" or check the selector and the element's state."
    );

    let error = registry
        .drag(
            "browser-1",
            &DragSpec {
                source: "#a".to_string(),
                target: "#b".to_string(),
                steps: 1,
            },
            0,
        )
        .await
        .expect_err("zero budget is immediate");
    assert_eq!(
        error.to_string(),
        "browser drag timed out after 0 ms waiting for \"#a\" in browser-1; raise \"timeoutMs\" or check the selector and the element's state."
    );

    let error = registry
        .attach_file(
            "browser-1",
            &FileInputSpec {
                selector: "#f".to_string(),
                path: PathBuf::from("missing"),
            },
            0,
        )
        .await
        .expect_err("zero budget is immediate");
    assert_eq!(
        error.to_string(),
        "browser attachFile timed out after 0 ms waiting for \"#f\" in browser-1; raise \"timeoutMs\" or check the selector and the element's state."
    );

    assert!(
        handle
            .type_timeouts
            .lock()
            .expect("type timeouts")
            .is_empty()
    );
    assert!(
        handle
            .enter_timeouts
            .lock()
            .expect("enter timeouts")
            .is_empty()
    );
    assert!(handle.typed.lock().expect("typed").is_empty());
    assert!(
        handle
            .focused_typed
            .lock()
            .expect("focused typed")
            .is_empty()
    );
    assert!(handle.typed_plans.lock().expect("typed plans").is_empty());
    assert!(handle.key_plans.lock().expect("key plans").is_empty());
    assert!(handle.entered.lock().expect("entered").is_empty());
    assert!(handle.hovers.lock().expect("hovers").is_empty());
    assert!(handle.drags.lock().expect("drags").is_empty());
    assert!(handle.drag_plans.lock().expect("drag plans").is_empty());
    assert!(handle.attachments.lock().expect("attachments").is_empty());
    assert_eq!(handle.navigation_waits.load(Ordering::SeqCst), 0);
    assert_eq!(handle.url_reads.load(Ordering::SeqCst), url_reads);
    assert_eq!(handle.title_reads.load(Ordering::SeqCst), title_reads);
    registry.dispose().await;
}

#[allow(dead_code)]
fn assert_engine_error(error: EngineError) -> String {
    error.to_string()
}

#[allow(dead_code)]
fn assert_interaction(error: InteractionFailure) -> String {
    error.to_string()
}

#[allow(dead_code)]
fn assert_path(path: &Path) -> &Path {
    path
}

#[allow(dead_code)]
fn assert_value(value: &Value) -> &Value {
    value
}
