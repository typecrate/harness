//! Focused pins for T1 page lifecycle actions and T2 native select, coordinate/modifier clicks,
//! and bounded multi-file attachment. Deterministic behavior is driven through the stub.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use chromiumoxide::cdp::browser_protocol::input::{
    DispatchMouseEventType, MouseButton as CdpMouseButton,
};

use typecrate_harness::tools::browser::gate::GatePosture;
use typecrate_harness::tools::browser::instances::{BrowserRegistry, InstanceRequest};
use typecrate_harness::tools::browser::scroll::{ScrollSpec, ScrollState, ScrollTarget};
use typecrate_harness::tools::browser::snapshot::{SnapshotMode, SnapshotSpec};
use typecrate_harness::tools::browser::stub::{StubHandle, StubLauncher};
use typecrate_harness::tools::browser::{
    ClickAtSpec, EngineError, InstanceHandle, InteractionFailure, KeyModifiers,
    MAX_PAGES_PER_INSTANCE, MouseButton, PageSource, ScrollContainerReport, ScrollReport,
    SelectOptionSpec, SettleRequest, ViewportSpec,
};
use typecrate_harness::tools::ssrf::Resolver;
use typecrate_harness::tools::surface::SurfaceRouter;
use typecrate_harness::tools::{browser_tool, catalogue, user_attach, user_click, validate};

fn posture() -> GatePosture {
    GatePosture {
        allow_private_hosts: false,
        allowed_hosts: vec!["example.com".to_owned()],
        resolver: Resolver::unavailable(),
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

async fn start(registry: &BrowserRegistry<StubLauncher>, viewport: ViewportSpec) -> String {
    registry
        .start(InstanceRequest {
            viewport,
            ..InstanceRequest::default()
        })
        .await
        .expect("start")
        .id
}

async fn call(
    registry: &BrowserRegistry<StubLauncher>,
    arguments: Value,
    cwd: &Path,
) -> Result<Value, String> {
    browser_tool::run(registry, &arguments, cwd, &CancellationToken::new()).await
}

async fn attach(
    registry: &BrowserRegistry<StubLauncher>,
    arguments: Value,
    cwd: &Path,
    remote_cdp: bool,
) -> Result<Value, String> {
    let router = SurfaceRouter::new();
    user_attach::attach(
        registry,
        &arguments,
        Some(&router),
        cwd,
        remote_cdp,
        &CancellationToken::new(),
    )
    .await
}

struct Fixture(PathBuf);

impl Fixture {
    fn new(name: &str) -> Self {
        static COUNTER: AtomicUsize = AtomicUsize::new(0);
        let sequence = COUNTER.fetch_add(1, Ordering::Relaxed);
        let root = typecrate_harness::package_root::repo_root()
            .join("Temp")
            .join("T2")
            .join("tests")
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

#[test]
fn appended_action_schema_and_wait_bounds_are_explicit() {
    let entry = catalogue::find("browser").expect("browser catalogue row");
    let schema: Value = serde_json::from_str(entry.parameters_json).expect("browser schema");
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
    assert_eq!(schema["properties"]["delayMs"]["minimum"], json!(0));
    assert_eq!(schema["properties"]["delayMs"]["maximum"], json!(10_000));
    assert_eq!(schema["properties"]["delayMs"]["default"], json!(0));
    assert_eq!(schema["properties"]["viewport"]["required"], Value::Null);
    assert!(
        schema["properties"]["selector"]["description"]
            .as_str()
            .expect("selector documentation")
            .contains("does not support >> frame segments")
    );

    assert!(
        validate::against_entry(&entry, &json!({"action":"openPage","id":"browser-1"}),).is_ok()
    );
    assert!(
        validate::against_entry(
            &entry,
            &json!({"action":"wait","id":"browser-1","selector":"#ready","delayMs":-1}),
        )
        .is_err()
    );
}

#[tokio::test]
async fn open_page_creates_blank_and_every_source_without_changing_primary_or_cap() {
    let fixture = Fixture::new("open-page");
    let file = fixture.write("page.html", "<!doctype html><title>File</title>");
    let (launcher, registry) = registry();
    let viewport = ViewportSpec {
        width: 900,
        height: 700,
        device_scale_factor: 1.5,
    };
    assert_eq!(start(&registry, viewport).await, "browser-1");
    let root = last_handle(&launcher);
    assert_eq!(
        launcher
            .last_spec
            .lock()
            .expect("launch spec")
            .clone()
            .expect("spec")
            .viewport,
        viewport,
        "start retains its full ViewportSpec"
    );

    let blank = call(
        &registry,
        json!({"action":"openPage","id":"browser-1"}),
        &fixture.0,
    )
    .await
    .expect("blank page");
    assert_eq!(
        blank,
        json!({"id":"browser-1","pageId":"page-2","url":"about:blank","title":"","primary":false})
    );
    let second = root.page_handle("page-2").expect("blank handle");
    assert_eq!(second.current_viewport().await.expect("viewport"), viewport);
    assert_eq!(second.navigations.load(Ordering::SeqCst), 0);

    let url = call(
        &registry,
        json!({"action":"openPage","id":"browser-1","url":"https://example.com/second"}),
        &fixture.0,
    )
    .await
    .expect("URL page");
    assert_eq!(
        url,
        json!({"id":"browser-1","pageId":"page-3","url":"https://example.com/second","title":"","primary":false})
    );

    let html = call(
        &registry,
        json!({"action":"openPage","id":"browser-1","html":"<title>HTML</title>","baseUrl":"https://example.com/base/"}),
        &fixture.0,
    )
    .await
    .expect("HTML page");
    assert_eq!(
        html,
        json!({"id":"browser-1","pageId":"page-4","url":"about:blank","title":"","primary":false})
    );

    let local = call(
        &registry,
        json!({"action":"openPage","id":"browser-1","file":"page.html"}),
        &fixture.0,
    )
    .await
    .expect("file page");
    assert_eq!(
        local,
        json!({"id":"browser-1","pageId":"page-5","url":format!("file://{}",file.display()),"title":"","primary":false})
    );
    assert_eq!(
        root.page_sources.lock().expect("page sources").clone(),
        vec![
            (
                "page-2".to_owned(),
                PageSource::Html {
                    html: String::new(),
                    base_url: None,
                },
            ),
            (
                "page-3".to_owned(),
                PageSource::Url("https://example.com/second".to_owned()),
            ),
            (
                "page-4".to_owned(),
                PageSource::Html {
                    html: "<title>HTML</title>".to_owned(),
                    base_url: Some("https://example.com/base/".to_owned()),
                },
            ),
            ("page-5".to_owned(), PageSource::File(file)),
        ]
    );

    let refused = call(
        &registry,
        json!({"action":"openPage","id":"browser-1","url":"http://127.0.0.1/"}),
        &fixture.0,
    )
    .await
    .expect_err("private URL gate");
    assert_eq!(
        refused,
        "browser refuses a private or loopback URL; allow the host with the harness `browser.allowedHosts` option."
    );

    for expected in 6..=MAX_PAGES_PER_INSTANCE {
        let page = call(
            &registry,
            json!({"action":"openPage","id":"browser-1"}),
            &fixture.0,
        )
        .await
        .expect("page within cap");
        assert_eq!(page["pageId"], json!(format!("page-{expected}")));
        assert_eq!(page["primary"], json!(false));
    }
    let overflow = call(
        &registry,
        json!({"action":"openPage","id":"browser-1"}),
        &fixture.0,
    )
    .await
    .expect_err("page cap");
    assert_eq!(
        overflow,
        "browser instance keeps at most 8 pages; close a page before opening another."
    );
    let pages = registry.pages("browser-1").await.expect("page list");
    assert_eq!(pages.len(), MAX_PAGES_PER_INSTANCE);
    assert_eq!(
        pages
            .iter()
            .map(|page| (page.id.clone(), page.primary))
            .collect::<Vec<_>>(),
        (1..=MAX_PAGES_PER_INSTANCE)
            .map(|number| (format!("page-{number}"), number == 1))
            .collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn select_page_updates_primary_and_omitted_routing_but_explicit_pages_do_not() {
    let (launcher, registry) = registry();
    start(&registry, ViewportSpec::default()).await;
    let root = last_handle(&launcher);
    root.script_snapshot("root document");
    let opened = call(
        &registry,
        json!({"action":"openPage","id":"browser-1","url":"https://example.com/second"}),
        Path::new("."),
    )
    .await
    .expect("second page");
    assert_eq!(opened["pageId"], json!("page-2"));
    let second = root.page_handle("page-2").expect("second handle");
    *second.title.lock().expect("title") = "Second".to_owned();
    second.script_snapshot("second document");

    let explicit = call(
        &registry,
        json!({"action":"snapshot","id":"browser-1","page":"page-2"}),
        Path::new("."),
    )
    .await
    .expect("explicit snapshot");
    assert_eq!(explicit["content"], json!("second document"));
    assert!(registry.pages("browser-1").await.expect("pages")[0].primary);

    let selected = call(
        &registry,
        json!({"action":"selectPage","id":"browser-1","page":"page-2"}),
        Path::new("."),
    )
    .await
    .expect("select second");
    assert_eq!(
        selected,
        json!({"id":"browser-1","pageId":"page-2","url":"https://example.com/second","title":"Second","primary":true})
    );
    let pages = call(
        &registry,
        json!({"action":"pages","id":"browser-1"}),
        Path::new("."),
    )
    .await
    .expect("pages after selection");
    assert_eq!(
        pages,
        json!({"pages":[
            {"id":"page-1","url":"about:blank","title":"","primary":false},
            {"id":"page-2","url":"https://example.com/second","title":"Second","primary":true}
        ]})
    );

    let omitted = registry
        .snapshot("browser-1", &SnapshotSpec::default())
        .await
        .expect("omitted-page snapshot");
    assert_eq!(omitted.content, "second document");
    let explicit_root = registry
        .snapshot_page("browser-1", "page-1", &SnapshotSpec::default())
        .await
        .expect("explicit root snapshot");
    assert_eq!(explicit_root.content, "root document");
    let pages = registry.pages("browser-1").await.expect("pages");
    assert!(!pages[0].primary);
    assert!(pages[1].primary);

    let missing = call(
        &registry,
        json!({"action":"selectPage","id":"browser-1"}),
        Path::new("."),
    )
    .await
    .expect_err("page required");
    assert_eq!(
        missing,
        "browser action \"selectPage\" needs a \"page\" id."
    );
    let unknown = call(
        &registry,
        json!({"action":"selectPage","id":"browser-1","page":"page-99"}),
        Path::new("."),
    )
    .await
    .expect_err("unknown page");
    assert_eq!(
        unknown,
        "browser has no page \"page-99\"; action \"pages\" reports the live page ids."
    );
}

#[tokio::test]
async fn wait_forwards_attached_selector_and_zero_or_bounded_delay_per_page() {
    let (launcher, registry) = registry();
    start(&registry, ViewportSpec::default()).await;
    let root = last_handle(&launcher);
    root.attach_selector("#ready");

    let waited = call(
        &registry,
        json!({"action":"wait","id":"browser-1","selector":" #ready ","delayMs":25,"timeoutMs":1000}),
        Path::new("."),
    )
    .await
    .expect("primary wait");
    assert_eq!(
        waited,
        json!({"id":"browser-1","pageId":"page-1","url":"about:blank","title":"","primary":true,"waited":true})
    );
    assert_eq!(
        root.settles.lock().expect("settles").clone(),
        vec![SettleRequest {
            wait_for_selector: Some("#ready".to_owned()),
            delay_ms: 25,
        }]
    );

    call(
        &registry,
        json!({"action":"openPage","id":"browser-1","url":"https://example.com/second"}),
        Path::new("."),
    )
    .await
    .expect("second page");
    let second = root.page_handle("page-2").expect("second handle");
    second.attach_selector("#second");
    let selected = call(
        &registry,
        json!({"action":"wait","id":"browser-1","page":"page-2","selector":"#second"}),
        Path::new("."),
    )
    .await
    .expect("selected wait with default zero delay");
    assert_eq!(
        selected,
        json!({"id":"browser-1","pageId":"page-2","url":"https://example.com/second","title":"","primary":false,"waited":true})
    );
    assert_eq!(
        second.settles.lock().expect("second settles").clone(),
        vec![SettleRequest {
            wait_for_selector: Some("#second".to_owned()),
            delay_ms: 0,
        }]
    );
    assert!(registry.pages("browser-1").await.expect("pages")[0].primary);

    let delay = call(
        &registry,
        json!({"action":"wait","id":"browser-1","selector":"#ready","delayMs":10001}),
        Path::new("."),
    )
    .await
    .expect_err("delay ceiling");
    assert_eq!(
        delay,
        "browser \"delayMs\" must be between 0 and 10000; received 10001."
    );
}

#[tokio::test(flavor = "current_thread")]
async fn wait_applies_the_callers_deadline_to_an_absent_selector() {
    tokio::time::pause();
    let (launcher, registry) = registry();
    start(&registry, ViewportSpec::default()).await;
    let root = last_handle(&launcher);

    let error = call(
        &registry,
        json!({"action":"wait","id":"browser-1","selector":"#missing","timeoutMs":1000}),
        Path::new("."),
    )
    .await
    .expect_err("caller deadline");
    assert_eq!(
        error,
        "browser wait in browser-1 timed out after 1000 ms waiting for \"#missing\"."
    );
    assert_eq!(
        root.settles.lock().expect("settles").clone(),
        vec![SettleRequest {
            wait_for_selector: Some("#missing".to_owned()),
            delay_ms: 0,
        }]
    );
}

#[tokio::test]
async fn resize_merges_only_omitted_components_on_the_selected_page() {
    let (launcher, registry) = registry();
    start(&registry, ViewportSpec::default()).await;
    let root = last_handle(&launcher);
    assert_eq!(
        launcher
            .last_spec
            .lock()
            .expect("launch spec")
            .clone()
            .expect("spec")
            .viewport,
        ViewportSpec::default()
    );

    call(
        &registry,
        json!({"action":"resize","id":"browser-1","viewport":{"width":1000,"height":800,"deviceScaleFactor":1.25}}),
        Path::new("."),
    )
    .await
    .expect("full primary resize");
    call(
        &registry,
        json!({"action":"openPage","id":"browser-1"}),
        Path::new("."),
    )
    .await
    .expect("inheriting second page");
    let second = root.page_handle("page-2").expect("second handle");
    assert_eq!(
        second.current_viewport().await.expect("inherited viewport"),
        ViewportSpec {
            width: 1000,
            height: 800,
            device_scale_factor: 1.25,
        }
    );
    call(
        &registry,
        json!({"action":"resize","id":"browser-1","page":"page-2","viewport":{"width":800,"height":600,"deviceScaleFactor":2}}),
        Path::new("."),
    )
    .await
    .expect("full selected resize");

    let dpr = call(
        &registry,
        json!({"action":"resize","id":"browser-1","page":"page-2","viewport":{"deviceScaleFactor":2.5}}),
        Path::new("."),
    )
    .await
    .expect("DPR-only patch");
    assert_eq!(
        dpr["viewport"],
        json!({"width":800,"height":600,"deviceScaleFactor":2.5})
    );
    assert_eq!(
        second.current_viewport().await.expect("DPR viewport"),
        ViewportSpec {
            width: 800,
            height: 600,
            device_scale_factor: 2.5,
        }
    );
    assert_eq!(
        root.current_viewport().await.expect("root viewport"),
        ViewportSpec {
            width: 1000,
            height: 800,
            device_scale_factor: 1.25,
        }
    );

    let width = call(
        &registry,
        json!({"action":"resize","id":"browser-1","page":"page-2","viewport":{"width":900}}),
        Path::new("."),
    )
    .await
    .expect("width-only patch");
    assert_eq!(
        width["viewport"],
        json!({"width":900,"height":600,"deviceScaleFactor":2.5})
    );
    let height = call(
        &registry,
        json!({"action":"resize","id":"browser-1","page":"page-2","viewport":{"height":650}}),
        Path::new("."),
    )
    .await
    .expect("height-only patch");
    assert_eq!(
        height["viewport"],
        json!({"width":900,"height":650,"deviceScaleFactor":2.5})
    );
    let empty = call(
        &registry,
        json!({"action":"resize","id":"browser-1","page":"page-2","viewport":{}}),
        Path::new("."),
    )
    .await
    .expect("empty patch preserves all components");
    assert_eq!(
        empty["viewport"],
        json!({"width":900,"height":650,"deviceScaleFactor":2.5})
    );

    call(
        &registry,
        json!({"action":"selectPage","id":"browser-1","page":"page-2"}),
        Path::new("."),
    )
    .await
    .expect("select resize target");
    call(
        &registry,
        json!({"action":"resize","id":"browser-1","viewport":{"deviceScaleFactor":1.5}}),
        Path::new("."),
    )
    .await
    .expect("omitted page follows selected primary");
    assert_eq!(
        second.current_viewport().await.expect("selected viewport"),
        ViewportSpec {
            width: 900,
            height: 650,
            device_scale_factor: 1.5,
        }
    );
    assert_eq!(
        root.current_viewport()
            .await
            .expect("root remains independent"),
        ViewportSpec {
            width: 1000,
            height: 800,
            device_scale_factor: 1.25,
        }
    );

    let invalid = call(
        &registry,
        json!({"action":"resize","id":"browser-1","viewport":{"width":319}}),
        Path::new("."),
    )
    .await
    .expect_err("validation bound");
    assert_eq!(
        invalid,
        "browser \"viewport.width\" must be between 320 and 4096; received 319."
    );
    let missing = call(
        &registry,
        json!({"action":"resize","id":"browser-1"}),
        Path::new("."),
    )
    .await
    .expect_err("outer viewport required");
    assert_eq!(
        missing,
        "browser action \"resize\" needs a \"viewport\" object; omitted width, height, and deviceScaleFactor preserve the selected page."
    );
    let shape = call(
        &registry,
        json!({"action":"resize","id":"browser-1","viewport":800}),
        Path::new("."),
    )
    .await
    .expect_err("viewport object required");
    assert_eq!(
        shape,
        "browser \"viewport\" must be an object with optional \"width\", \"height\", and \"deviceScaleFactor\"."
    );
}

#[tokio::test]
async fn new_action_bodies_reject_ignored_arguments_and_kill_all_stays_separate() {
    let (launcher, registry) = registry();
    start(&registry, ViewportSpec::default()).await;

    let extra = call(
        &registry,
        json!({"action":"openPage","id":"browser-1","viewport":{"width":800}}),
        Path::new("."),
    )
    .await
    .expect_err("openPage has no viewport argument");
    assert_eq!(
        extra,
        "browser action \"openPage\" does not accept \"viewport\"."
    );
    let missing_selector = call(
        &registry,
        json!({"action":"wait","id":"browser-1"}),
        Path::new("."),
    )
    .await
    .expect_err("selector required");
    assert_eq!(
        missing_selector,
        "browser \"selector\" must be a non-empty CSS selector."
    );
    for (arguments, expected) in [
        (
            json!({"action":"list","delayMs":0}),
            "browser action \"list\" reports every live instance and takes no other argument.",
        ),
        (
            json!({"action":"kill","id":"browser-1","delayMs":0}),
            "browser action \"kill\" closes one instance by \"id\" and takes no other argument.",
        ),
    ] {
        let error = call(&registry, arguments, Path::new("."))
            .await
            .expect_err("delayMs is rejected outside start/navigate/wait");
        assert_eq!(error, expected);
    }
    let kill_all = call(
        &registry,
        json!({"action":"killAll","delayMs":0}),
        Path::new("."),
    )
    .await
    .expect_err("delay belongs only to start/navigate/wait");
    assert_eq!(
        kill_all,
        "browser action \"killAll\" closes every live instance and takes no other argument."
    );
    assert_eq!(registry.list().await.len(), 1);
    assert_eq!(last_handle(&launcher).closes.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn select_option_forwards_values_and_refuses_invalid_requests_without_partial_mutation() {
    let (launcher, registry) = registry();
    start(&registry, ViewportSpec::default()).await;
    let root = last_handle(&launcher);

    let selected = call(
        &registry,
        json!({"action":"selectOption","id":"browser-1","selector":" #choices ","values":["a","b"],"dialog":"accept"}),
        Path::new("."),
    )
    .await
    .expect("native select");
    assert_eq!(selected["selected"], json!(true));
    assert_eq!(
        root.selections.lock().expect("selections").clone(),
        vec![SelectOptionSpec {
            selector: "#choices".to_owned(),
            values: vec!["a".to_owned(), "b".to_owned()],
        }]
    );
    assert_eq!(
        root.selection_event_counts.lock().expect("events").clone(),
        vec![(1, 1)]
    );
    assert_eq!(
        *root.dialog_policy.lock().expect("dialog policy"),
        typecrate_harness::tools::browser::DialogPolicy::Accept
    );

    let duplicate = call(
        &registry,
        json!({"action":"selectOption","id":"browser-1","selector":"#choices","values":["a","a"]}),
        Path::new("."),
    )
    .await
    .expect_err("duplicate request value");
    assert_eq!(
        duplicate,
        "browser selectOption contains duplicate requested value \"a\"; each value may appear once."
    );
    let empty = call(
        &registry,
        json!({"action":"selectOption","id":"browser-1","selector":"#choices","values":[]}),
        Path::new("."),
    )
    .await
    .expect_err("empty values");
    assert_eq!(
        empty,
        "browser selectOption \"values\" must contain between 1 and 16 option values; received 0."
    );
    let overflow = call(
        &registry,
        json!({"action":"selectOption","id":"browser-1","selector":"#choices","values":(0..17).map(|index| index.to_string()).collect::<Vec<_>>()}),
        Path::new("."),
    )
    .await
    .expect_err("values ceiling");
    assert_eq!(
        overflow,
        "browser selectOption \"values\" must contain between 1 and 16 option values; received 17."
    );
    assert_eq!(root.selections.lock().expect("selections").len(), 1);
    assert_eq!(root.selection_event_counts.lock().expect("events").len(), 1);

    // A scripted wrong-element/missing/disabled/multi-value refusal follows the same atomic path:
    // the request is not recorded and no event receipt is appended.
    root.script_interaction_error(InteractionFailure::Other(EngineError::new(
        "scripted select refusal",
    )));
    let refused = call(
        &registry,
        json!({"action":"selectOption","id":"browser-1","selector":"#choices","values":["b"]}),
        Path::new("."),
    )
    .await
    .expect_err("scripted refusal");
    assert!(refused.contains("scripted select refusal"));
    root.script_interaction_error(InteractionFailure::Other(EngineError::new("clear")));
    *root.interaction_error.lock().expect("interaction error") = None;
    assert_eq!(root.selections.lock().expect("selections").len(), 1);
    assert_eq!(root.selection_event_counts.lock().expect("events").len(), 1);

    let sixteen = (0..16).map(|index| index.to_string()).collect::<Vec<_>>();
    call(
        &registry,
        json!({"action":"selectOption","id":"browser-1","selector":"#choices","values":sixteen}),
        Path::new("."),
    )
    .await
    .expect("sixteen values accepted");
    assert_eq!(root.selections.lock().expect("selections").len(), 2);
    assert_eq!(root.selection_event_counts.lock().expect("events").len(), 2);
}

#[tokio::test]
async fn click_at_and_user_click_forward_coordinates_modifiers_and_double_click_order() {
    let (launcher, registry) = registry();
    start(&registry, ViewportSpec::default()).await;
    let root = last_handle(&launcher);
    let modifiers = KeyModifiers {
        ctrl: true,
        shift: true,
        alt: true,
        meta: true,
    };

    let clicked = call(
        &registry,
        json!({"action":"clickAt","id":"browser-1","x":10.5,"y":20,"button":"right","doubleClick":true,"modifiers":["ctrl","shift","alt","meta"],"dialog":"accept"}),
        Path::new("."),
    )
    .await
    .expect("coordinate click");
    assert_eq!(clicked["clicked"], json!(true));
    assert_eq!(
        root.click_at_specs.lock().expect("clickAt specs").clone(),
        vec![ClickAtSpec {
            x: 10.5,
            y: 20.0,
            button: MouseButton::Right,
            double_click: true,
            modifiers,
        }]
    );
    let plans = root.click_at_plans.lock().expect("clickAt plans").clone();
    assert_eq!(plans.len(), 1);
    let observed = plans[0]
        .iter()
        .map(|params| {
            (
                params.r#type.clone(),
                params.x,
                params.y,
                params.button.clone(),
                params.buttons,
                params.click_count,
                params.modifiers,
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        observed,
        vec![
            (
                DispatchMouseEventType::MousePressed,
                10.5,
                20.0,
                Some(CdpMouseButton::Right),
                Some(2),
                Some(1),
                Some(15)
            ),
            (
                DispatchMouseEventType::MouseReleased,
                10.5,
                20.0,
                Some(CdpMouseButton::Right),
                Some(0),
                Some(1),
                Some(15)
            ),
            (
                DispatchMouseEventType::MousePressed,
                10.5,
                20.0,
                Some(CdpMouseButton::Right),
                Some(2),
                Some(2),
                Some(15)
            ),
            (
                DispatchMouseEventType::MouseReleased,
                10.5,
                20.0,
                Some(CdpMouseButton::Right),
                Some(0),
                Some(2),
                Some(15)
            ),
        ]
    );
    let movement = root.click_at_moves.lock().expect("clickAt moves").clone();
    assert_eq!(movement.len(), 1);
    assert_eq!(movement[0].buttons, Some(0));
    assert_eq!(movement[0].modifiers, Some(15));

    let extra = call(
        &registry,
        json!({"action":"clickAt","id":"browser-1","x":1,"y":2,"selector":"#not-allowed"}),
        Path::new("."),
    )
    .await
    .expect_err("selector is not a clickAt argument");
    assert_eq!(
        extra,
        "browser action \"clickAt\" does not accept \"selector\"."
    );
    for (arguments, expected) in [
        (
            json!({"action":"clickAt","id":"browser-1","x":-1,"y":2}),
            "browser \"x\" must be between 0 and 4096 CSS pixels; received -1.",
        ),
        (
            json!({"action":"clickAt","id":"browser-1","x":1}),
            "browser action \"clickAt\" needs a finite \"y\" coordinate.",
        ),
        (
            json!({"action":"clickAt","id":"browser-1","x":1,"y":4097}),
            "browser \"y\" must be between 0 and 4096 CSS pixels; received 4097.",
        ),
    ] {
        assert_eq!(
            call(&registry, arguments, Path::new("."))
                .await
                .expect_err("coordinate bound"),
            expected
        );
    }
    assert_eq!(root.click_at_specs.lock().expect("clickAt specs").len(), 1);

    let router = SurfaceRouter::new();
    user_click::click(
        &registry,
        &json!({"browserId":"browser-1","selector":"#link","modifiers":["ctrl","shift","alt","meta"]}),
        Some(&router),
        &CancellationToken::new(),
    )
    .await
    .expect("modified selector click");
    user_click::click(
        &registry,
        &json!({"browserId":"browser-1","selector":"#link"}),
        Some(&router),
        &CancellationToken::new(),
    )
    .await
    .expect("default selector click");
    assert_eq!(
        root.click_modifiers
            .lock()
            .expect("click modifiers")
            .clone(),
        vec![
            ("#link".to_owned(), modifiers),
            ("#link".to_owned(), KeyModifiers::default())
        ]
    );
    let invalid = user_click::click(
        &registry,
        &json!({"browserId":"browser-1","selector":"#link","modifiers":"ctrl"}),
        Some(&router),
        &CancellationToken::new(),
    )
    .await
    .expect_err("modifier shape");
    assert_eq!(
        invalid,
        "userClick \"modifiers\" must be an array containing only ctrl, shift, alt, or meta."
    );
    assert_eq!(
        root.click_modifiers.lock().expect("click modifiers").len(),
        2
    );
}

#[tokio::test]
async fn user_attach_accepts_bounded_path_vectors_and_validates_every_file_before_dispatch() {
    let fixture = Fixture::new("multi-upload");
    let mut files = Vec::new();
    for index in 0..16 {
        files.push(fixture.write(&format!("payload-{index}.txt"), &format!("payload-{index}")));
    }
    let (launcher, registry) = registry();
    start(&registry, ViewportSpec::default()).await;
    let root = last_handle(&launcher);
    root.script_multiple_file_input("#upload", true);

    let one = attach(
        &registry,
        json!({"browserId":"browser-1","selector":"#upload","paths":["payload-0.txt"]}),
        &fixture.0,
        false,
    )
    .await
    .expect("one paths entry");
    assert_eq!(one["attached"], json!(true));
    let sixteen = attach(
        &registry,
        json!({"browserId":"browser-1","selector":"#upload","paths":(0..16).map(|index| format!("payload-{index}.txt")).collect::<Vec<_>>()}),
        &fixture.0,
        false,
    )
    .await
    .expect("sixteen paths");
    assert_eq!(sixteen["attached"], json!(true));
    let singular = attach(
        &registry,
        json!({"browserId":"browser-1","selector":"#upload","path":"payload-0.txt"}),
        &fixture.0,
        false,
    )
    .await
    .expect("legacy singular path");
    assert_eq!(singular["attached"], json!(true));

    let canonical = files
        .iter()
        .map(|path| std::fs::canonicalize(path).expect("canonical fixture"))
        .collect::<Vec<_>>();
    assert_eq!(
        root.attachment_batches
            .lock()
            .expect("attachment batches")
            .clone(),
        vec![
            ("#upload".to_owned(), vec![canonical[0].clone()]),
            ("#upload".to_owned(), canonical.clone()),
            ("#upload".to_owned(), vec![canonical[0].clone()]),
        ]
    );

    for (arguments, expected) in [
        (
            json!({"browserId":"browser-1","selector":"#upload"}),
            "userAttach needs exactly one of \"path\" or \"paths\".",
        ),
        (
            json!({"browserId":"browser-1","selector":"#upload","path":"payload-0.txt","paths":["payload-1.txt"]}),
            "userAttach needs exactly one of \"path\" or \"paths\".",
        ),
        (
            json!({"browserId":"browser-1","selector":"#upload","paths":[]}),
            "userAttach \"paths\" must contain between 1 and 16 local file paths; received 0.",
        ),
        (
            json!({"browserId":"browser-1","selector":"#upload","paths":(0..17).map(|index| format!("payload-{index}.txt")).collect::<Vec<_>>()}),
            "userAttach \"paths\" must contain between 1 and 16 local file paths; received 17.",
        ),
    ] {
        assert_eq!(
            attach(&registry, arguments, &fixture.0, false)
                .await
                .expect_err("path exclusivity/count"),
            expected
        );
    }

    let invalid_later = attach(
        &registry,
        json!({"browserId":"browser-1","selector":"#upload","paths":["payload-0.txt","missing.txt"]}),
        &fixture.0,
        false,
    )
    .await
    .expect_err("invalid later path");
    assert!(invalid_later.contains("missing.txt"));
    assert_eq!(root.attachment_batches.lock().expect("batches").len(), 3);

    root.script_multiple_file_input("#upload", false);
    let non_multiple = attach(
        &registry,
        json!({"browserId":"browser-1","selector":"#upload","paths":["payload-0.txt","payload-1.txt"]}),
        &fixture.0,
        false,
    )
    .await
    .expect_err("multiple attribute required");
    assert_eq!(
        non_multiple,
        "browser attachFile failed (browser file attachment cannot attach multiple files to an input without the multiple attribute)."
    );
    assert_eq!(root.attachment_batches.lock().expect("batches").len(), 3);

    let remote = attach(
        &registry,
        json!({"browserId":"browser-1","selector":"#upload","paths":["payload-0.txt","missing.txt"]}),
        &fixture.0,
        true,
    )
    .await
    .expect_err("remote CDP refused before filesystem interpretation");
    assert_eq!(
        remote,
        "browser file input upload is unavailable over remote CDP: DOM.setFileInputFiles paths belong to the remote browser filesystem, not this process; launch a local Chromium instead."
    );
    assert_eq!(root.attachment_batches.lock().expect("batches").len(), 3);
}

#[test]
fn gap_fix_catalogue_declares_values_modifiers_and_path_vector_bounds() {
    let browser_entry = catalogue::find("browser").expect("browser entry");
    let browser: Value =
        serde_json::from_str(browser_entry.parameters_json).expect("browser schema");
    assert_eq!(browser["properties"]["values"]["minItems"], json!(1));
    assert_eq!(browser["properties"]["values"]["maxItems"], json!(16));
    assert_eq!(
        browser["properties"]["values"]["items"]["maxLength"],
        json!(4096)
    );
    assert_eq!(
        browser["properties"]["modifiers"]["items"]["enum"],
        json!(["ctrl", "shift", "alt", "meta"])
    );
    assert!(
        validate::against_entry(
            &browser_entry,
            &json!({"action":"selectOption","id":"browser-1","selector":"#choices","values":[""]})
        )
        .is_ok()
    );
    assert!(
        validate::against_entry(
            &browser_entry,
            &json!({"action":"selectOption","id":"browser-1","selector":"#choices","values":[]})
        )
        .is_err()
    );

    let click_entry = catalogue::find("userClick").expect("userClick entry");
    let click: Value = serde_json::from_str(click_entry.parameters_json).expect("click schema");
    assert_eq!(
        click["properties"]["modifiers"]["items"]["enum"],
        json!(["ctrl", "shift", "alt", "meta"])
    );
    let attach_entry = catalogue::find("userAttach").expect("userAttach entry");
    let attach: Value = serde_json::from_str(attach_entry.parameters_json).expect("attach schema");
    assert_eq!(attach["required"], json!(["selector"]));
    assert_eq!(attach["properties"]["paths"]["minItems"], json!(1));
    assert_eq!(attach["properties"]["paths"]["maxItems"], json!(16));
    assert_eq!(
        attach["allOf"][0]["oneOf"],
        json!([{"required":["path"]},{"required":["paths"]}])
    );
    assert!(
        validate::against_entry(
            &browser_entry,
            &json!({"action":"clickAt","id":"browser-1","x":1,"y":2,"modifiers":["shift"]})
        )
        .is_ok()
    );
    assert!(
        validate::against_entry(
            &browser_entry,
            &json!({"action":"clickAt","id":"browser-1","x":-1,"y":2})
        )
        .is_err()
    );
    assert!(
        validate::against_entry(
            &browser_entry,
            &json!({"action":"selectOption","id":"browser-1","selector":"#choices"})
        )
        .is_err()
    );
    assert!(
        validate::against_entry(
            &attach_entry,
            &json!({"browserId":"browser-1","selector":"#file","paths":["a.txt"]})
        )
        .is_ok()
    );
    assert!(
        validate::against_entry(
            &attach_entry,
            &json!({"browserId":"browser-1","selector":"#file","path":"a.txt","paths":["b.txt"]})
        )
        .is_err()
    );
    assert!(
        validate::against_entry(
            &attach_entry,
            &json!({"browserId":"browser-1","selector":"#file","paths":[]})
        )
        .is_err()
    );
    assert!(validate::against_entry(
        &attach_entry,
        &json!({"browserId":"browser-1","selector":"#file","paths":(0..17).map(|index| index.to_string()).collect::<Vec<_>>()})
    )
    .is_err());
}

#[test]
fn t4_html_and_container_schema_is_explicit_and_bounded() {
    let entry = catalogue::find("browser").expect("browser catalogue row");
    let schema: Value = serde_json::from_str(entry.parameters_json).expect("browser schema");
    assert_eq!(
        schema["properties"]["mode"]["enum"],
        json!(["text", "aria", "html"])
    );
    assert_eq!(schema["properties"]["container"]["maxLength"], json!(512));
    assert_eq!(schema["properties"]["container"]["minLength"], json!(1));
    let mode_description = schema["properties"]["mode"]["description"]
        .as_str()
        .expect("mode documentation");
    assert!(mode_description.contains("untrusted data"));
    assert!(mode_description.contains("does not bound transient"));
    assert!(
        validate::against_entry(
            &entry,
            &json!({"action":"snapshot","id":"browser-1","mode":"html","selector":"#raw"})
        )
        .is_ok()
    );
    assert!(validate::against_entry(
        &entry,
        &json!({"action":"scroll","id":"browser-1","container":"#pane","to":"by","x":20,"y":-10})
    )
    .is_ok());
}

#[tokio::test]
async fn t4_html_snapshot_door_pages_markup_and_retains_text_aria() {
    let (launcher, registry) = registry();
    assert_eq!(start(&registry, ViewportSpec::default()).await, "browser-1");
    let handle = last_handle(&launcher);
    handle.script_snapshot("<div>Aé😀B</div>");

    let first = call(
        &registry,
        json!({"action":"snapshot","id":"browser-1","mode":"html","maxBytes":11}),
        Path::new("."),
    )
    .await
    .expect("first raw HTML page");
    assert_eq!(
        first,
        json!({
            "id":"browser-1","url":"about:blank","title":"",
            "content":"<div>Aé","truncated":true,"nextOffset":8
        })
    );
    let emoji = call(
        &registry,
        json!({"action":"snapshot","id":"browser-1","mode":"html","selector":"#observe","offset":8,"maxBytes":4}),
        Path::new("."),
    )
    .await
    .expect("selected raw HTML emoji page");
    assert_eq!(emoji["content"], json!("😀"));
    assert_eq!(emoji["nextOffset"], json!(12));
    assert_eq!(emoji["truncated"], json!(true));
    let tail = call(
        &registry,
        json!({"action":"snapshot","id":"browser-1","mode":"html","offset":12,"maxBytes":7}),
        Path::new("."),
    )
    .await
    .expect("raw HTML tail");
    assert_eq!(tail["content"], json!("B</div>"));
    assert_eq!(tail["nextOffset"], json!(19));
    assert_eq!(tail["truncated"], json!(false));

    handle.script_snapshot("Aé😀B");
    for mode in ["text", "aria"] {
        let legacy = call(
            &registry,
            json!({"action":"snapshot","id":"browser-1","mode":mode,"selector":"#observe","maxBytes":8}),
            Path::new("."),
        )
        .await
        .unwrap_or_else(|error| panic!("legacy {mode} snapshot: {error}"));
        assert_eq!(legacy["content"], json!("Aé😀B"));
        assert_eq!(legacy["nextOffset"], json!(8));
        assert_eq!(legacy["truncated"], json!(false));
    }
    let error = call(
        &registry,
        json!({"action":"snapshot","id":"browser-1","mode":"markdown"}),
        Path::new("."),
    )
    .await
    .expect_err("unknown snapshot mode");
    assert_eq!(error, "browser \"mode\" must be one of: text, aria, html.");

    // Direct stub observation uses the same pager for the new enum variant.
    handle.script_snapshot("<div>Aé😀B</div>");
    let direct = handle
        .snapshot(&SnapshotSpec {
            mode: SnapshotMode::Html,
            max_bytes: 11,
            ..SnapshotSpec::default()
        })
        .await
        .expect("direct stub HTML snapshot");
    assert_eq!(direct.content, "<div>Aé");
    assert_eq!(direct.next_offset, 8);
    assert!(direct.truncated);
    registry.dispose().await;
}

#[tokio::test]
async fn t4_container_scroll_updates_only_element_geometry_and_preserves_legacy_scroll() {
    let (launcher, registry) = registry();
    assert_eq!(start(&registry, ViewportSpec::default()).await, "browser-1");
    let handle = last_handle(&launcher);
    *handle.url.lock().expect("url") = "http://example.com/scroll".to_string();
    *handle.title.lock().expect("title") = "Scroll".to_string();
    let document = ScrollState {
        x: 10.0,
        y: 20.0,
        scroll_width: 1_000.0,
        scroll_height: 2_000.0,
        viewport_width: 800.0,
        viewport_height: 600.0,
    };
    handle.script_scroll_state(document);
    handle.script_container_scroll_state(
        "#pane",
        ScrollState {
            x: 100.0,
            y: 120.0,
            scroll_width: 600.0,
            scroll_height: 500.0,
            viewport_width: 200.0,
            viewport_height: 100.0,
        },
    );

    let absolute = call(
        &registry,
        json!({"action":"scroll","id":"browser-1","container":"#pane","to":"to","x":9999,"y":9999}),
        Path::new("."),
    )
    .await
    .expect("clamped container destination");
    assert_eq!(
        absolute,
        json!({
            "id":"browser-1","url":"http://example.com/scroll","title":"Scroll",
            "scrollY":20.0,"scrollHeight":2000.0,"viewportHeight":600.0,"atBottom":false,
            "containerScroll":{
                "selector":"#pane","scrollLeft":400.0,"scrollTop":400.0,
                "scrollWidth":600.0,"scrollHeight":500.0,"clientWidth":200.0,"clientHeight":100.0,
                "atBottom":true,"atRight":true
            }
        })
    );
    assert_eq!(
        handle.scroll_offset().await.expect("window offset"),
        (10.0, 20.0)
    );
    assert_eq!(handle.scroll_state.lock().expect("document state").x, 10.0);
    assert_eq!(handle.scroll_state.lock().expect("document state").y, 20.0);

    let relative = call(
        &registry,
        json!({"action":"scroll","id":"browser-1","container":"#pane","to":"by","x":-500,"y":100}),
        Path::new("."),
    )
    .await
    .expect("clamped relative destination");
    assert_eq!(relative["scrollY"], json!(20.0));
    assert_eq!(relative["containerScroll"]["scrollLeft"], json!(0.0));
    assert_eq!(relative["containerScroll"]["scrollTop"], json!(400.0));
    assert_eq!(relative["containerScroll"]["atRight"], json!(false));
    assert_eq!(relative["containerScroll"]["atBottom"], json!(true));

    let top = call(
        &registry,
        json!({"action":"scroll","id":"browser-1","container":"#pane","to":"top"}),
        Path::new("."),
    )
    .await
    .expect("container top");
    assert_eq!(top["containerScroll"]["scrollLeft"], json!(0.0));
    assert_eq!(top["containerScroll"]["scrollTop"], json!(0.0));
    let bottom = call(
        &registry,
        json!({"action":"scroll","id":"browser-1","container":"#pane","to":"bottom"}),
        Path::new("."),
    )
    .await
    .expect("container bottom");
    assert_eq!(bottom["containerScroll"]["scrollLeft"], json!(0.0));
    assert_eq!(bottom["containerScroll"]["scrollTop"], json!(400.0));
    assert_eq!(
        handle.scroll_offset().await.expect("window offset"),
        (10.0, 20.0)
    );

    handle.script_container_scroll_state(
        "#plain",
        ScrollState {
            scroll_width: 200.0,
            scroll_height: 100.0,
            viewport_width: 200.0,
            viewport_height: 100.0,
            ..ScrollState::default()
        },
    );
    let plain = call(
        &registry,
        json!({"action":"scroll","id":"browser-1","container":"#plain","to":"bottom"}),
        Path::new("."),
    )
    .await
    .expect_err("non-scrollable container");
    assert_eq!(
        plain,
        "browser scroll failed (browser scroll container \"#plain\" is not scrollable; scrollWidth/scrollHeight must exceed clientWidth/clientHeight on at least one axis)."
    );
    let missing = call(
        &registry,
        json!({"action":"scroll","id":"browser-1","container":"#missing","to":"top"}),
        Path::new("."),
    )
    .await
    .expect_err("unscripted container");
    assert_eq!(
        missing,
        "browser scroll failed (browser stub has no container state for selector \"#missing\"; script the element or use Chromium)."
    );

    let conflict = call(
        &registry,
        json!({"action":"scroll","id":"browser-1","selector":"#deep","container":"#pane"}),
        Path::new("."),
    )
    .await
    .expect_err("selector/container conflict");
    assert_eq!(
        conflict,
        "browser action \"scroll\" selector and container are mutually exclusive; centre selector or scroll container, not both."
    );

    handle.script_scroll_state(document);
    let centred = call(
        &registry,
        json!({"action":"scroll","id":"browser-1","selector":" #deep "}),
        Path::new("."),
    )
    .await
    .expect("legacy selector-only centring");
    assert_eq!(centred["scrollY"], json!(20.0));
    assert!(centred.get("containerScroll").is_none());
    registry.dispose().await;
}

#[tokio::test]
async fn t4_direct_scroll_specs_and_reports_keep_container_additive() {
    let handle = StubHandle::new("browser-direct");
    let document = ScrollState {
        x: 10.0,
        y: 20.0,
        scroll_width: 1_000.0,
        scroll_height: 2_000.0,
        viewport_width: 800.0,
        viewport_height: 600.0,
    };
    handle.script_scroll_state(document);
    handle.script_container_scroll_state(
        "#pane",
        ScrollState {
            x: 100.0,
            y: 120.0,
            scroll_width: 600.0,
            scroll_height: 500.0,
            viewport_width: 200.0,
            viewport_height: 100.0,
        },
    );
    let report = handle
        .scroll(&ScrollSpec {
            to: ScrollTarget::To,
            x: Some(20.0),
            y: None,
            container: Some("#pane".to_string()),
            ..ScrollSpec::default()
        })
        .await
        .expect("direct container scroll");
    assert_eq!(
        report,
        ScrollReport {
            scroll_y: 20.0,
            scroll_height: 2_000.0,
            viewport_height: 600.0,
            at_bottom: false,
            container: Some(ScrollContainerReport {
                selector: "#pane".to_string(),
                scroll_left: 20.0,
                scroll_top: 120.0,
                scroll_width: 600.0,
                scroll_height: 500.0,
                client_width: 200.0,
                client_height: 100.0,
                at_bottom: false,
                at_right: false,
            }),
        }
    );
    assert_eq!(handle.scroll_offset().await.expect("offset"), (10.0, 20.0));
}

#[tokio::test]
async fn t4_scroll_timeout_seam_is_zero_budget_side_effect_free() {
    let (launcher, registry) = registry();
    assert_eq!(start(&registry, ViewportSpec::default()).await, "browser-1");
    let handle = last_handle(&launcher);
    let reads = handle.url_reads.load(Ordering::SeqCst);
    let error = registry
        .scroll_with_timeout("browser-1", &ScrollSpec::default(), 0)
        .await
        .expect_err("zero caller budget");
    assert_eq!(
        error.to_string(),
        "browser scroll timed out after 0 ms waiting for \"\" in browser-1; raise \"timeoutMs\" or check the selector and the element's state."
    );
    assert_eq!(handle.url_reads.load(Ordering::SeqCst), reads);
    registry.dispose().await;
}
