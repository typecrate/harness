//! R9 public-door pins for S1/S2/S3/S9. These tests use only stub registries and the repo-root
//! Temp fixture area; they are authored with the public schema/dispatch layer and are intentionally
//! run by the owning verification task while the Rust core writers are active.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use typecrate_harness::config::BrowserOptions;
use typecrate_harness::ports::{
    ToolCallOrigin, ToolExecCtx, ToolExecOutcome, ToolPolicy, ToolRuntime,
};
use typecrate_harness::tools::browser::gate::GatePosture;
use typecrate_harness::tools::browser::instances::{BrowserRegistry, InstanceRequest};
use typecrate_harness::tools::browser::stub::{StubEngine, StubHandle, StubLauncher};
use typecrate_harness::tools::browser::{
    BrowserHostMap, HostLauncher, InteractionFailure, ScrollState,
};
use typecrate_harness::tools::surface::SurfaceRouter;
use typecrate_harness::tools::{
    Options, ToolRegistry, browser_tool, catalogue, user_attach, user_press, user_type, validate,
};

fn browser_options() -> BrowserOptions {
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

fn offline_posture() -> GatePosture {
    GatePosture {
        allow_private_hosts: false,
        allowed_hosts: vec!["example.com".to_owned()],
        resolver: typecrate_harness::tools::ssrf::Resolver::unavailable(),
    }
}

fn stub_registry() -> (Arc<StubLauncher>, BrowserRegistry<StubLauncher>) {
    let launcher = Arc::new(StubLauncher::default());
    let registry = BrowserRegistry::new_legacy(Arc::clone(&launcher), offline_posture(), 4);
    (launcher, registry)
}

async fn start_one(registry: &BrowserRegistry<StubLauncher>) -> String {
    registry
        .start(InstanceRequest::default())
        .await
        .expect("start")
        .id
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

struct Fixture {
    root: PathBuf,
}

impl Fixture {
    fn new(name: &str) -> Self {
        static COUNTER: AtomicUsize = AtomicUsize::new(0);
        let sequence = COUNTER.fetch_add(1, Ordering::Relaxed);
        let root = typecrate_harness::package_root::repo_root()
            .join("Temp")
            .join("typecrate-harness")
            .join("r9-public")
            .join(format!("{}-{sequence}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).expect("fixture root");
        Self { root }
    }

    fn write(&self, relative: &str, bytes: &[u8]) -> PathBuf {
        let path = self.root.join(relative);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).expect("fixture parent");
        }
        std::fs::write(&path, bytes).expect("fixture file");
        path
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn stub_map_with(launcher: Arc<StubLauncher>) -> Arc<BrowserHostMap> {
    Arc::new(BrowserHostMap::with_seams_legacy(
        Arc::new(StubEngine::new(None, None, true)),
        HostLauncher::stub(launcher),
        offline_posture(),
        4,
    ))
}

fn stub_runtime(map: Arc<BrowserHostMap>) -> Arc<ToolRegistry> {
    ToolRegistry::with_browser_hosts(
        Options {
            web_keys: Default::default(),
            fetch_enabled: true,
            browser: Some(browser_options()),
            ..Options::default()
        },
        Some(map),
    )
}

async fn dispatch_call(
    runtime: &ToolRegistry,
    name: &str,
    arguments: Value,
    cwd: &Path,
) -> ToolExecOutcome {
    runtime
        .execute(ToolExecCtx {
            run_options: None,
            agent: Default::default(),
            thread_id: String::new(),
            run_depth: 0,
            agent_runs: None,
            name: name.to_owned(),
            arguments,
            call_id: format!("call-{name}"),
            session_id: Some("session-1".to_owned()),
            cwd: cwd.to_path_buf(),
            signal: CancellationToken::new(),
            policy: ToolPolicy::default(),
            origin: ToolCallOrigin::Manual,
            action_host: None,
            task_host: None,
            browser: None,
            ledger: None,
            discovery: None,
            delegation: None,
            run_scope: String::new(),
        })
        .await
}

fn schema(name: &str) -> Value {
    let entry = catalogue::find(name).expect("catalogue row");
    serde_json::from_str(entry.parameters_json).expect("schema JSON")
}

fn scroll_state(x: f64, y: f64) -> ScrollState {
    ScrollState {
        x,
        y,
        scroll_width: 1_000.0,
        scroll_height: 2_000.0,
        viewport_width: 800.0,
        viewport_height: 600.0,
    }
}

#[test]
fn r9_catalogue_declares_the_public_schemas_and_bounds() {
    assert_eq!(catalogue::ENTRIES.len(), 48);
    assert!(typecrate_harness::tools::BROWSER_ROWS.contains(&"userPress"));
    assert!(typecrate_harness::tools::BROWSER_ROWS.contains(&"userAttach"));
    let browser = schema("browser");
    assert_eq!(
        browser["properties"]["action"]["enum"],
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
    assert_eq!(browser["properties"]["maxBytes"]["minimum"], json!(1));
    assert_eq!(browser["properties"]["maxBytes"]["maximum"], json!(262144));
    assert_eq!(browser["properties"]["maxBytes"]["default"], json!(8192));
    assert_eq!(browser["properties"]["offset"]["minimum"], json!(0));
    assert_eq!(browser["properties"]["selector"]["maxLength"], json!(512));
    assert_eq!(browser["properties"]["steps"]["minimum"], json!(1));
    assert_eq!(browser["properties"]["steps"]["maximum"], json!(64));
    assert_eq!(browser["properties"]["steps"]["default"], json!(16));
    assert_eq!(
        browser["properties"]["to"]["enum"],
        json!(["top", "bottom", "by", "to"])
    );

    let click = schema("userClick");
    assert_eq!(click["required"], json!(["selector"]));
    let type_schema = schema("userType");
    assert_eq!(type_schema["required"], json!([]));
    assert_eq!(
        type_schema["properties"]["selector"]["maxLength"],
        json!(512)
    );

    let press = schema("userPress");
    assert_eq!(press["required"], json!(["key"]));
    assert_eq!(press["properties"]["selector"], Value::Null);
    assert_eq!(
        press["properties"]["modifiers"]["items"]["enum"],
        json!(["ctrl", "shift", "alt", "meta"])
    );
    assert_eq!(press["properties"]["timeoutMs"]["default"], json!(10000));

    let attach = schema("userAttach");
    assert_eq!(attach["required"], json!(["selector"]));
    assert_eq!(attach["properties"]["path"]["maxLength"], json!(4096));
    assert_eq!(attach["properties"]["paths"]["minItems"], json!(1));
    assert_eq!(attach["properties"]["paths"]["maxItems"], json!(16));
    assert_eq!(
        click["properties"]["modifiers"]["items"]["enum"],
        json!(["ctrl", "shift", "alt", "meta"])
    );
    assert!(
        attach["properties"]["path"]["description"]
            .as_str()
            .expect("path policy")
            .contains("16 MiB")
    );
    assert!(
        attach["properties"]["path"]["description"]
            .as_str()
            .expect("remote policy")
            .contains("Remote CDP")
    );

    let browser_entry = catalogue::find("browser").expect("browser entry");
    assert!(
        validate::against_entry(
            browser_entry,
            &json!({"action":"snapshot","id":"browser-1","maxBytes":262144,"offset":0})
        )
        .is_ok()
    );
    assert!(
        validate::against_entry(
            browser_entry,
            &json!({"action":"snapshot","id":"browser-1","maxBytes":0})
        )
        .is_err()
    );
    assert!(
        validate::against_entry(
            browser_entry,
            &json!({"action":"scroll","id":"browser-1","to":"by","x":1.5})
        )
        .is_ok()
    );

    let press_entry = catalogue::find("userPress").expect("press entry");
    assert!(
        validate::against_entry(
            press_entry,
            &json!({"browserId":"browser-1","key":"Control+Shift+a","modifiers":["alt"]})
        )
        .is_ok()
    );
    assert!(
        validate::against_entry(
            press_entry,
            &json!({"browserId":"browser-1","key":"a","modifiers":["control"]})
        )
        .is_err()
    );
    let attach_entry = catalogue::find("userAttach").expect("attach entry");
    assert!(
        validate::against_entry(
            attach_entry,
            &json!({"browserId":"browser-1","selector":"#file"})
        )
        .is_err()
    );
    assert!(
        validate::against_entry(
            attach_entry,
            &json!({"browserId":"browser-1","selector":"#file","path":["a.txt","b.txt"]})
        )
        .is_err()
    );
}

#[tokio::test]
async fn r9_snapshot_projects_identity_and_utf8_pages_without_splitting_scalars() {
    let (launcher, registry) = stub_registry();
    start_one(&registry).await;
    let handle = last_handle(&launcher);
    *handle.url.lock().expect("url") = "http://example.com/observe".to_owned();
    *handle.title.lock().expect("title") = "Observed".to_owned();
    handle.script_snapshot("Aé😀B");

    let first = browser_tool::run(
        &registry,
        &json!({"action":"snapshot","id":"browser-1","maxBytes":3}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("first snapshot page");
    assert_eq!(
        first,
        json!({
            "id":"browser-1",
            "url":"http://example.com/observe",
            "title":"Observed",
            "content":"Aé",
            "truncated":true,
            "nextOffset":3
        })
    );
    assert_eq!(first.as_object().expect("snapshot object").len(), 6);

    let second = browser_tool::run(
        &registry,
        &json!({"action":"snapshot","id":"browser-1","offset":3,"maxBytes":4}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("second snapshot page");
    assert_eq!(second["content"], json!("😀"));
    assert_eq!(second["nextOffset"], json!(7));
    assert_eq!(second["truncated"], json!(true));

    let tail = browser_tool::run(
        &registry,
        &json!({"action":"snapshot","id":"browser-1","offset":7}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("terminal snapshot page");
    assert_eq!(tail["content"], json!("B"));
    assert_eq!(tail["nextOffset"], json!(8));
    assert_eq!(tail["truncated"], json!(false));

    // ARIA and a trimmed frame selector use the same wire/page projection.
    let aria = browser_tool::run(
        &registry,
        &json!({"action":"snapshot","id":"browser-1","mode":"aria","selector":" #deep "}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("ARIA snapshot door");
    assert_eq!(aria["content"], json!("Aé😀B"));
    assert_eq!(aria["truncated"], json!(false));
}

#[tokio::test]
async fn r9_snapshot_refuses_bounds_offsets_and_unknown_ids() {
    let (_launcher, registry) = stub_registry();
    start_one(&registry).await;
    let cases = [
        (
            json!({"action":"snapshot","id":"browser-1","maxBytes":0}),
            "browser \"maxBytes\" must be between 1 and 262144; received 0.",
        ),
        (
            json!({"action":"snapshot","id":"browser-1","maxBytes":262145}),
            "browser \"maxBytes\" must be between 1 and 262144; received 262145.",
        ),
        (
            json!({"action":"snapshot","id":"browser-1","offset":-1}),
            "browser \"offset\" must be between 0 and 18446744073709551615; received -1.",
        ),
        (
            json!({"action":"snapshot","id":"browser-1","offset":1.5}),
            "browser \"offset\" must be a whole number.",
        ),
    ];
    for (arguments, expected) in cases {
        let error = browser_tool::run(&registry, &arguments, Path::new("."), &token().await)
            .await
            .expect_err("snapshot argument must be refused");
        assert_eq!(error, expected, "for {arguments}");
    }

    let long_selector = format!("#{}", "x".repeat(512));
    let error = browser_tool::run(
        &registry,
        &json!({"action":"snapshot","id":"browser-1","selector":long_selector}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect_err("selector ceiling");
    assert_eq!(
        error,
        "browser \"selector\" must be at most 512 characters."
    );

    let handle = last_handle(&_launcher);
    handle.script_snapshot("😀");
    let error = browser_tool::run(
        &registry,
        &json!({"action":"snapshot","id":"browser-1","maxBytes":1}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect_err("a four-byte scalar cannot fit in one byte");
    assert_eq!(
        error,
        "browser snapshot failed (browser snapshot maxBytes 1 is too small for the next UTF-8 code point (4 bytes))."
    );

    handle.script_snapshot("Aé😀B");
    let error = browser_tool::run(
        &registry,
        &json!({"action":"snapshot","id":"browser-1","offset":99}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect_err("offset past EOF");
    assert_eq!(
        error,
        "browser snapshot failed (browser snapshot offset 99 is past EOF (8 UTF-8 bytes))."
    );

    let error = browser_tool::run(
        &registry,
        &json!({"action":"snapshot","id":"browser-9"}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect_err("unknown id");
    assert_eq!(
        error,
        "browser has no live instance \"browser-9\"; action \"start\" opens one, action \"list\" reports the live ids."
    );
}

#[tokio::test]
async fn r9_scroll_maps_destinations_geometry_and_selector_only_center_behavior() {
    let (launcher, registry) = stub_registry();
    start_one(&registry).await;
    let handle = last_handle(&launcher);
    *handle.url.lock().expect("url") = "http://example.com/scroll".to_owned();
    *handle.title.lock().expect("title") = "Scroll".to_owned();

    handle.script_scroll_state(scroll_state(10.0, 20.0));
    let top = browser_tool::run(
        &registry,
        &json!({"action":"scroll","id":"browser-1","to":"top"}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("top scroll");
    assert_eq!(
        top,
        json!({
            "id":"browser-1","url":"http://example.com/scroll","title":"Scroll",
            "scrollY":0.0,"scrollHeight":2000.0,"viewportHeight":600.0,"atBottom":false
        })
    );

    handle.script_scroll_state(scroll_state(10.0, 20.0));
    let bottom = browser_tool::run(
        &registry,
        &json!({"action":"scroll","id":"browser-1","to":"bottom"}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("bottom scroll");
    assert_eq!(bottom["scrollY"], json!(1400.0));
    assert_eq!(bottom["atBottom"], json!(true));

    handle.script_scroll_state(scroll_state(10.0, 20.0));
    let relative = browser_tool::run(
        &registry,
        &json!({"action":"scroll","id":"browser-1","to":"by","x":5,"y":50}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("relative scroll");
    assert_eq!(relative["scrollY"], json!(70.0));

    handle.script_scroll_state(scroll_state(10.0, 20.0));
    let absolute = browser_tool::run(
        &registry,
        &json!({"action":"scroll","id":"browser-1","to":"to","x":100,"y":300}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("absolute scroll");
    assert_eq!(absolute["scrollY"], json!(300.0));
    assert_eq!(absolute["atBottom"], json!(false));

    // The core centres first and then performs By(0,0); Top would incorrectly undo that centre.
    handle.script_scroll_state(scroll_state(10.0, 20.0));
    let centred = browser_tool::run(
        &registry,
        &json!({"action":"scroll","id":"browser-1","selector":" #deep "}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("selector-only scroll");
    assert_eq!(centred["scrollY"], json!(20.0));

    for arguments in [
        json!({"action":"scroll","id":"browser-1","selector":"#deep","to":"top"}),
        json!({"action":"scroll","id":"browser-1","selector":"#deep","x":1}),
    ] {
        let error = browser_tool::run(&registry, &arguments, Path::new("."), &token().await)
            .await
            .expect_err("selector/destination conflict");
        assert_eq!(
            error,
            "browser action \"scroll\" selector is centre-only; omit \"to\", \"x\", and \"y\" when \"selector\" is supplied."
        );
    }

    let error = browser_tool::run(
        &registry,
        &json!({"action":"scroll","id":"browser-1","to":"top","x":1}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect_err("top ignores no coordinate");
    assert_eq!(
        error,
        "browser scroll to \"top\" does not use \"x\" or \"y\"."
    );

    let error = browser_tool::run(
        &registry,
        &json!({"action":"scroll","id":"browser-1","x":1}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect_err("coordinates require an explicit mode");
    assert_eq!(
        error,
        "browser action \"scroll\" needs \"to\" when \"x\" or \"y\" is supplied."
    );

    let error = browser_tool::run(
        &registry,
        &json!({"action":"scroll","id":"browser-1","to":"by"}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect_err("relative destination needs a coordinate");
    assert_eq!(
        error,
        "browser scroll to \"by\" needs a finite x or y coordinate."
    );
}

#[tokio::test]
async fn r9_user_press_covers_key_grammar_modifiers_and_receipts() {
    let (launcher, registry) = stub_registry();
    start_one(&registry).await;
    let handle = last_handle(&launcher);
    *handle.url.lock().expect("url") = "http://example.com/key".to_owned();
    *handle.title.lock().expect("title") = "Key".to_owned();

    let value = user_press::press(
        &registry,
        &json!({
            "browserId":"browser-1",
            "key":"a",
            "modifiers":["ctrl","shift","alt","meta"],
            "timeoutMs":5000
        }),
        Some(&router()),
        &token().await,
    )
    .await
    .expect("modified key");
    assert_eq!(
        value,
        json!({"browserId":"browser-1","pressed":true,"url":"http://example.com/key","title":"Key"})
    );
    let plans = handle.key_plans.lock().expect("key plans").clone();
    assert_eq!(plans.len(), 1);
    assert_eq!(plans[0].events.len(), 2);
    assert_eq!(plans[0].events[0].modifiers, 15);
    assert_eq!(plans[0].events[1].modifiers, 15);
    assert_eq!(plans[0].events[0].key, "A");

    // Inline Playwright modifiers combine with the public array rather than replacing it.
    user_press::press(
        &registry,
        &json!({"surfaceId":"browser-1","key":"Control+Shift+a","modifiers":["alt","meta"]}),
        Some(&router()),
        &token().await,
    )
    .await
    .expect("inline and public modifiers");
    let plans = handle.key_plans.lock().expect("key plans").clone();
    assert_eq!(plans[1].events[0].modifiers, 15);

    // Named, control, function, Unicode and literal-plus keys all reach the same event path.
    for key in ["Escape", "Tab", "ArrowDown", "F5", "é", "+"] {
        user_press::press(
            &registry,
            &json!({"browserId":"browser-1","key":key}),
            Some(&router()),
            &token().await,
        )
        .await
        .expect("supported key grammar");
    }
    assert_eq!(handle.key_plans.lock().expect("key plans").len(), 8);

    let error = user_press::press(
        &registry,
        &json!({"browserId":"browser-1","key":"a","modifiers":["control"]}),
        Some(&router()),
        &token().await,
    )
    .await
    .expect_err("unknown public modifier");
    assert_eq!(
        error,
        "userPress \"modifiers\" must contain only: ctrl, shift, alt, meta."
    );
    let error = user_press::press(
        &registry,
        &json!({"browserId":"browser-1","key":"F13"}),
        Some(&router()),
        &token().await,
    )
    .await
    .expect_err("unsupported function key");
    assert_eq!(
        error,
        "browser key \"F13\" is not a Playwright key name or one printable character."
    );
    let error = user_press::press(
        &registry,
        &json!({"browserId":"browser-1"}),
        Some(&router()),
        &token().await,
    )
    .await
    .expect_err("key is required");
    assert_eq!(
        error,
        "userPress \"key\" must be a non-empty Playwright key name."
    );
    let error = user_press::press(
        &registry,
        &json!({"browserId":"browser-1","key":"a","timeoutMs":0}),
        Some(&router()),
        &token().await,
    )
    .await
    .expect_err("interaction timeout bound");
    assert_eq!(
        error,
        "userPress \"timeoutMs\" must be between 1000 and 120000; received 0."
    );
}

#[tokio::test]
async fn r9_user_press_modifier_bits_are_independent() {
    let (launcher, registry) = stub_registry();
    start_one(&registry).await;
    let handle = last_handle(&launcher);

    for (modifier, expected_mask) in [("ctrl", 2), ("shift", 8), ("alt", 1), ("meta", 4)] {
        user_press::press(
            &registry,
            &json!({"browserId":"browser-1","key":"a","modifiers":[modifier]}),
            Some(&router()),
            &token().await,
        )
        .await
        .expect("one modifier");
        let plans = handle.key_plans.lock().expect("key plans").clone();
        let plan = plans.last().expect("the modifier plan");
        assert_eq!(plan.events[0].modifiers, expected_mask);
        assert_eq!(plan.events[1].modifiers, expected_mask);
    }
    assert_eq!(handle.key_plans.lock().expect("key plans").len(), 4);
}

#[tokio::test(flavor = "current_thread")]
async fn r9_focused_user_type_enter_uses_one_unified_deadline_method() {
    // Freeze the existing Tokio clock explicitly instead of relying on the macro's unavailable
    // `start_paused` builder path. The stub's scripted stage sleeps then advance this clock
    // deterministically, preserving the exact remaining-budget assertions below.
    tokio::time::pause();
    let (launcher, registry) = stub_registry();
    start_one(&registry).await;
    let handle = last_handle(&launcher);
    handle.script_operation_advance(1_000, 1_000);

    let value = user_type::type_into(
        &registry,
        &json!({"browserId":"browser-1","text":"Aé","pressEnter":true,"timeoutMs":5000}),
        Some(&router()),
        &token().await,
    )
    .await
    .expect("focused typing and Enter");
    assert_eq!(value["typed"], json!(true));
    assert_eq!(
        handle.focused_typed.lock().expect("focused typed").clone(),
        vec![(None, "Aé".to_owned())]
    );
    assert_eq!(
        handle.entered.lock().expect("entered").clone(),
        vec![String::new()]
    );
    assert_eq!(
        handle.type_timeouts.lock().expect("type timeouts").clone(),
        vec![5_000]
    );
    assert_eq!(
        handle
            .enter_timeouts
            .lock()
            .expect("enter timeouts")
            .clone(),
        vec![4_000],
        "Enter receives the remaining budget, never a second full 5000 ms operation"
    );
}

#[tokio::test]
async fn r9_hover_and_drag_dispatch_with_finite_steps_and_interaction_receipts() {
    let (launcher, registry) = stub_registry();
    start_one(&registry).await;
    let handle = last_handle(&launcher);
    *handle.url.lock().expect("url") = "http://example.com/pointer".to_owned();
    *handle.title.lock().expect("title") = "Pointer".to_owned();

    let hover = browser_tool::run(
        &registry,
        &json!({"action":"hover","id":"browser-1","selector":" #hover ","timeoutMs":5000}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("hover");
    assert_eq!(
        hover,
        json!({"id":"browser-1","hovered":true,"url":"http://example.com/pointer","title":"Pointer"})
    );
    assert_eq!(
        handle.hovers.lock().expect("hovers").clone(),
        vec!["#hover".to_owned()]
    );

    let drag = browser_tool::run(
        &registry,
        &json!({"action":"drag","id":"browser-1","source":" #a ","target":" #b "}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("default drag");
    assert_eq!(
        drag,
        json!({"id":"browser-1","dragged":true,"url":"http://example.com/pointer","title":"Pointer"})
    );
    let drags = handle.drags.lock().expect("drags").clone();
    assert_eq!(drags.len(), 1);
    assert_eq!(drags[0].source, "#a");
    assert_eq!(drags[0].target, "#b");
    assert_eq!(drags[0].steps, 16);
    assert_eq!(handle.drag_plans.lock().expect("drag plans").len(), 1);

    browser_tool::run(
        &registry,
        &json!({"action":"drag","id":"browser-1","source":"#a","target":"#b","steps":64}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("maximum drag steps");
    assert_eq!(handle.drags.lock().expect("drags").clone()[1].steps, 64);
    assert_eq!(handle.drag_plans.lock().expect("drag plans").len(), 2);

    for steps in [0, 65] {
        let error = browser_tool::run(
            &registry,
            &json!({"action":"drag","id":"browser-1","source":"#a","target":"#b","steps":steps}),
            Path::new("."),
            &token().await,
        )
        .await
        .expect_err("drag step ceiling");
        assert_eq!(
            error,
            format!("browser \"steps\" must be between 1 and 64; received {steps}.")
        );
    }

    handle.script_interaction_error(InteractionFailure::TimedOut {
        timeout_ms: 10_000,
        last: None,
        absent: false,
    });
    let error = browser_tool::run(
        &registry,
        &json!({"action":"hover","id":"browser-1","selector":"#hover"}),
        Path::new("."),
        &token().await,
    )
    .await
    .expect_err("hover uses the interaction default");
    assert_eq!(
        error,
        "browser hover timed out after 10000 ms waiting for \"#hover\" in browser-1; raise \"timeoutMs\" or check the selector and the element's state."
    );
}

#[tokio::test]
async fn r9_attach_validates_one_local_file_and_refuses_remote_cdp() {
    let (launcher, registry) = stub_registry();
    start_one(&registry).await;
    let handle = last_handle(&launcher);
    *handle.url.lock().expect("url") = "http://example.com/upload".to_owned();
    *handle.title.lock().expect("title") = "Upload".to_owned();
    let fixture = Fixture::new("attach");
    let payload = fixture.write("payload.txt", b"upload");

    let value = user_attach::attach(
        &registry,
        &json!({"browserId":"browser-1","selector":" #upload ","path":"payload.txt"}),
        Some(&router()),
        &fixture.root,
        false,
        &token().await,
    )
    .await
    .expect("local attachment");
    assert_eq!(
        value,
        json!({"browserId":"browser-1","attached":true,"url":"http://example.com/upload","title":"Upload"})
    );
    assert_eq!(
        handle.attachments.lock().expect("attachments").clone(),
        vec![(
            "#upload".to_owned(),
            std::fs::canonicalize(payload).expect("canonical payload")
        )]
    );

    let error = user_attach::attach(
        &registry,
        &json!({"browserId":"browser-1","selector":"#upload","path":"payload.txt"}),
        Some(&router()),
        &fixture.root,
        true,
        &token().await,
    )
    .await
    .expect_err("remote CDP cannot reinterpret a local path");
    assert_eq!(
        error,
        "browser file input upload is unavailable over remote CDP: DOM.setFileInputFiles paths belong to the remote browser filesystem, not this process; launch a local Chromium instead."
    );

    let error = user_attach::attach(
        &registry,
        &json!({"browserId":"browser-1","selector":"#upload","path":"."}),
        Some(&router()),
        &fixture.root,
        false,
        &token().await,
    )
    .await
    .expect_err("directory is not a regular file");
    assert_eq!(
        error,
        format!(
            "browser file input path is a directory, not a file: {}",
            fixture.root.join(".").display()
        )
    );

    let large = fixture.root.join("large.bin");
    let file = std::fs::File::create(&large).expect("large file");
    file.set_len(16 * 1024 * 1024 + 1)
        .expect("sparse large file");
    let error = user_attach::attach(
        &registry,
        &json!({"browserId":"browser-1","selector":"#upload","path":"large.bin"}),
        Some(&router()),
        &fixture.root,
        false,
        &token().await,
    )
    .await
    .expect_err("16 MiB ceiling");
    assert_eq!(
        error,
        format!(
            "browser file input exceeds 16777216 bytes: {}",
            large.display()
        )
    );

    let long_path = "x".repeat(4097);
    let error = user_attach::attach(
        &registry,
        &json!({"browserId":"browser-1","selector":"#upload","path":long_path.clone()}),
        Some(&router()),
        &fixture.root,
        false,
        &token().await,
    )
    .await
    .expect_err("path byte ceiling");
    assert_eq!(
        error,
        format!("browser file input path exceeds 4096 bytes: {long_path}.")
    );

    let error = user_attach::attach(
        &registry,
        &json!({"browserId":"browser-1","selector":"#upload","path":"payload\0.txt"}),
        Some(&router()),
        &fixture.root,
        false,
        &token().await,
    )
    .await
    .expect_err("NUL path byte");
    assert_eq!(
        error,
        format!(
            "browser file input path contains a NUL byte: {}.",
            PathBuf::from("payload\0.txt").display()
        )
    );

    let error = user_attach::attach(
        &registry,
        &json!({"browserId":"browser-1","selector":"#upload","path":"payload.txt","timeoutMs":0}),
        Some(&router()),
        &fixture.root,
        false,
        &token().await,
    )
    .await
    .expect_err("attachment timeout bound");
    assert_eq!(
        error,
        "userAttach \"timeoutMs\" must be between 1000 and 120000; received 0."
    );
}

#[tokio::test]
async fn r9_new_doors_preserve_surface_and_unknown_id_errors() {
    let (_launcher, registry) = stub_registry();
    start_one(&registry).await;

    let error = user_press::press(
        &registry,
        &json!({"browserId":"browser-1","surfaceId":"browser-1","key":"Escape"}),
        Some(&router()),
        &token().await,
    )
    .await
    .expect_err("both ids");
    assert_eq!(
        error,
        "userPress acts on one surface: pass exactly one of \"browserId\" or \"surfaceId\"."
    );
    let error = user_press::press(
        &registry,
        &json!({"key":"Escape"}),
        Some(&router()),
        &token().await,
    )
    .await
    .expect_err("missing id");
    assert_eq!(
        error,
        "userPress \"browserId\" needs an instance id like \"browser-<uuid>\"; the browser tool's action \"list\" reports the live ids."
    );
    let error = user_press::press(
        &registry,
        &json!({"surfaceId":"game-2","key":"Escape"}),
        Some(&router()),
        &token().await,
    )
    .await
    .expect_err("reserved game surface");
    assert_eq!(
        error,
        "game-2 is a game surface; game surfaces are reserved and not implemented, so no tool on this harness can act on them."
    );
    let error = user_press::press(
        &registry,
        &json!({"browserId":"browser-9","key":"Escape"}),
        Some(&router()),
        &token().await,
    )
    .await
    .expect_err("unknown browser");
    assert_eq!(
        error,
        "browser has no live instance \"browser-9\"; action \"start\" opens one, action \"list\" reports the live ids."
    );

    let fixture = Fixture::new("id-errors");
    fixture.write("payload.txt", b"upload");
    let error = user_attach::attach(
        &registry,
        &json!({"browserId":"browser-1","surfaceId":"browser-1","selector":"#file","path":"payload.txt"}),
        Some(&router()),
        &fixture.root,
        false,
        &token().await,
    )
    .await
    .expect_err("both attach ids");
    assert_eq!(
        error,
        "userAttach acts on one surface: pass exactly one of \"browserId\" or \"surfaceId\"."
    );
    let error = user_attach::attach(
        &registry,
        &json!({"browserId":"browser-9","selector":"#file","path":"payload.txt"}),
        Some(&router()),
        &fixture.root,
        false,
        &token().await,
    )
    .await
    .expect_err("unknown attach browser");
    assert_eq!(
        error,
        "browser has no live instance \"browser-9\"; action \"start\" opens one, action \"list\" reports the live ids."
    );
}

#[tokio::test]
async fn r9_new_rows_share_the_browser_unconfigured_gate() {
    let runtime = ToolRegistry::with_options(Options {
        web_keys: Default::default(),
        fetch_enabled: true,
        browser: None,
        ..Options::default()
    });
    for (name, arguments) in [
        ("userPress", json!({"browserId":"browser-1","key":"Escape"})),
        (
            "userAttach",
            json!({"browserId":"browser-1","selector":"#file","path":"payload.txt"}),
        ),
    ] {
        let outcome = dispatch_call(&runtime, name, arguments, Path::new(".")).await;
        assert!(!outcome.ok);
        assert_eq!(
            outcome.content,
            format!(
                "Tool \"{name}\" failed: {}",
                typecrate_harness::tools::BROWSER_UNCONFIGURED_HINT
            )
        );
    }
}

#[tokio::test]
async fn r9_real_dispatch_registers_new_doors_and_enforces_schema() {
    let launcher = Arc::new(StubLauncher::default());
    let map = stub_map_with(Arc::clone(&launcher));
    let runtime = stub_runtime(Arc::clone(&map));
    map.for_session("session-1")
        .registry()
        .start(InstanceRequest::default())
        .await
        .expect("dispatch fixture start");

    let pressed = dispatch_call(
        runtime.as_ref(),
        "userPress",
        json!({"browserId":"browser-1","key":"Escape"}),
        Path::new("."),
    )
    .await;
    assert!(pressed.ok, "{}", pressed.content);
    let pressed_doc: Value = serde_json::from_str(&pressed.content).expect("press receipt");
    assert_eq!(pressed_doc["pressed"], json!(true));

    let focused = dispatch_call(
        runtime.as_ref(),
        "userType",
        json!({"browserId":"browser-1","text":"focused"}),
        Path::new("."),
    )
    .await;
    assert!(focused.ok, "selector is optional: {}", focused.content);

    let snapshot = dispatch_call(
        runtime.as_ref(),
        "browser",
        json!({"action":"snapshot","id":"browser-1"}),
        Path::new("."),
    )
    .await;
    assert!(snapshot.ok, "{}", snapshot.content);
    let scroll = dispatch_call(
        runtime.as_ref(),
        "browser",
        json!({"action":"scroll","id":"browser-1","to":"top"}),
        Path::new("."),
    )
    .await;
    assert!(scroll.ok, "{}", scroll.content);
    let hover = dispatch_call(
        runtime.as_ref(),
        "browser",
        json!({"action":"hover","id":"browser-1","selector":"#hover"}),
        Path::new("."),
    )
    .await;
    assert!(hover.ok, "{}", hover.content);
    let drag = dispatch_call(
        runtime.as_ref(),
        "browser",
        json!({"action":"drag","id":"browser-1","source":"#a","target":"#b"}),
        Path::new("."),
    )
    .await;
    assert!(drag.ok, "{}", drag.content);

    let fixture = Fixture::new("dispatch-attach");
    fixture.write("payload.txt", b"upload");
    let attached = dispatch_call(
        runtime.as_ref(),
        "userAttach",
        json!({"browserId":"browser-1","selector":"#upload","path":"payload.txt"}),
        &fixture.root,
    )
    .await;
    assert!(attached.ok, "{}", attached.content);

    let bad = dispatch_call(
        runtime.as_ref(),
        "userPress",
        json!({"browserId":"browser-1","key":"a","modifiers":["control"]}),
        Path::new("."),
    )
    .await;
    assert!(!bad.ok);
    assert_eq!(
        bad.content,
        "Tool \"userPress\" received arguments that do not match its schema: property \"modifiers[0]\" must be one of \"ctrl\", \"shift\", \"alt\", \"meta\" (got \"control\")."
    );
    let bad = dispatch_call(
        runtime.as_ref(),
        "browser",
        json!({"action":"snapshot","id":"browser-1","maxBytes":0}),
        Path::new("."),
    )
    .await;
    assert!(!bad.ok);
    assert_eq!(
        bad.content,
        "Tool \"browser\" received arguments that do not match its schema: property \"maxBytes\" must be at least 1 (got 0)."
    );
}
