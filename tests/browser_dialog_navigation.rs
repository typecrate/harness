//! T3 #6/#13 deterministic coverage for dialog propagation and start/navigate lifecycle options.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use typecrate_harness::tools::browser::gate::GatePosture;
use typecrate_harness::tools::browser::instances::{BrowserRegistry, InstanceRequest};
use typecrate_harness::tools::browser::stub::{StubHandle, StubLauncher};
use typecrate_harness::tools::browser::{
    DialogPolicy, DialogRecord, InstanceHandle, NavigationOptions, OperationEvents, PopupPosture,
    SettleRequest, ViewportSpec, WaitUntil,
};
use typecrate_harness::tools::ssrf::Resolver;
use typecrate_harness::tools::surface::SurfaceRouter;
use typecrate_harness::tools::{
    browser_tool, catalogue, user_attach, user_press, user_type, validate,
};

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

fn options(wait_until: WaitUntil, delay_ms: u64, dialog: DialogPolicy) -> NavigationOptions {
    NavigationOptions {
        wait_until,
        delay_ms,
        dialog,
    }
}

fn last_launch_options(launcher: &StubLauncher) -> NavigationOptions {
    launcher
        .last_options
        .lock()
        .expect("launch options")
        .clone()
        .expect("launch options")
}

async fn call(
    registry: &BrowserRegistry<StubLauncher>,
    arguments: Value,
    cwd: &Path,
) -> Result<Value, String> {
    browser_tool::run(registry, &arguments, cwd, &CancellationToken::new()).await
}

async fn start_default(registry: &BrowserRegistry<StubLauncher>) {
    registry
        .start(InstanceRequest {
            viewport: ViewportSpec::default(),
            ..InstanceRequest::default()
        })
        .await
        .expect("default start");
}

async fn type_into(
    registry: &BrowserRegistry<StubLauncher>,
    arguments: Value,
) -> Result<Value, String> {
    let router = SurfaceRouter::new();
    user_type::type_into(
        registry,
        &arguments,
        Some(&router),
        &CancellationToken::new(),
    )
    .await
}

async fn press(
    registry: &BrowserRegistry<StubLauncher>,
    arguments: Value,
) -> Result<Value, String> {
    let router = SurfaceRouter::new();
    user_press::press(
        registry,
        &arguments,
        Some(&router),
        &CancellationToken::new(),
    )
    .await
}

async fn attach(
    registry: &BrowserRegistry<StubLauncher>,
    arguments: Value,
    cwd: &Path,
) -> Result<Value, String> {
    let router = SurfaceRouter::new();
    user_attach::attach(
        registry,
        &arguments,
        Some(&router),
        cwd,
        false,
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
            .join("T3")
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

#[tokio::test]
async fn catalogue_and_direct_bodies_validate_lifecycle_delay_and_dialog() {
    let browser_entry = catalogue::find("browser").expect("browser entry");
    let browser: Value =
        serde_json::from_str(browser_entry.parameters_json).expect("browser schema");
    assert_eq!(
        browser["properties"]["waitUntil"]["enum"],
        json!(["load", "domcontentloaded", "networkidle"])
    );
    assert_eq!(browser["properties"]["waitUntil"]["default"], json!("load"));
    assert_eq!(browser["properties"]["delayMs"]["minimum"], json!(0));
    assert_eq!(browser["properties"]["delayMs"]["maximum"], json!(10_000));
    assert_eq!(browser["properties"]["delayMs"]["default"], json!(0));
    assert!(
        browser["properties"]["dialog"]["description"]
            .as_str()
            .expect("dialog description")
            .contains("start, navigate")
    );
    for action in ["start", "navigate"] {
        for wait_until in ["load", "domcontentloaded", "networkidle"] {
            let mut body = json!({"action":action,"waitUntil":wait_until,"delayMs":10000,"dialog":"prompt:Ada"});
            if action == "navigate" {
                body["id"] = json!("browser-1");
                body["url"] = json!("https://example.com/");
            } else {
                body["url"] = json!("https://example.com/");
            }
            assert!(
                validate::against_entry(&browser_entry, &body).is_ok(),
                "schema rejected {body}"
            );
        }
    }
    assert!(
        validate::against_entry(
            &browser_entry,
            &json!({"action":"start","url":"https://example.com/","delayMs":-1})
        )
        .is_err()
    );
    assert!(
        validate::against_entry(
            &browser_entry,
            &json!({"action":"navigate","id":"browser-1","url":"https://example.com/","waitUntil":"idle"})
        )
        .is_err()
    );

    for name in ["userType", "userPress", "userAttach"] {
        let entry = catalogue::find(name).expect("user dialog entry");
        let schema: Value = serde_json::from_str(entry.parameters_json).expect("user schema");
        assert_eq!(
            schema["properties"]["dialog"]["pattern"],
            json!("^(dismiss|accept|prompt:.*)$")
        );
        assert_eq!(schema["properties"]["dialog"]["maxLength"], json!(207));
        let body = match name {
            "userType" => json!({"browserId":"browser-1","text":"x","dialog":5}),
            "userPress" => json!({"browserId":"browser-1","key":"Enter","dialog":5}),
            "userAttach" => {
                json!({"browserId":"browser-1","selector":"#file","path":"a.txt","dialog":5})
            }
            _ => unreachable!(),
        };
        assert!(
            validate::against_entry(&entry, &body).is_err(),
            "{name} accepted invalid dialog: {body}"
        );
    }

    let (_launcher, registry) = registry();
    let fixture = Fixture::new("validation");
    assert_eq!(
        call(
            &registry,
            json!({"action":"start","url":"https://example.com/","waitUntil":"idle"}),
            &fixture.0,
        )
        .await
        .expect_err("waitUntil grammar"),
        "browser \"waitUntil\" must be one of: load, domcontentloaded, networkidle."
    );
    assert_eq!(
        call(
            &registry,
            json!({"action":"start","url":"https://example.com/","delayMs":-1}),
            &fixture.0,
        )
        .await
        .expect_err("delay bound"),
        "browser \"delayMs\" must be between 0 and 10000; received -1."
    );
    assert_eq!(
        call(
            &registry,
            json!({"action":"start","html":"<p>x</p>","waitUntil":"domcontentloaded"}),
            &fixture.0,
        )
        .await
        .expect_err("HTML lifecycle refusal"),
        "browser start supports only waitUntil \"load\" with an \"html\" or blank source; use \"load\" or omit it."
    );
    assert_eq!(
        call(
            &registry,
            json!({"action":"start","waitUntil":"networkidle"}),
            &fixture.0,
        )
        .await
        .expect_err("blank lifecycle refusal"),
        "browser start supports only waitUntil \"load\" with an \"html\" or blank source; use \"load\" or omit it."
    );
    assert_eq!(
        call(
            &registry,
            json!({"action":"list","waitUntil":"load"}),
            &fixture.0,
        )
        .await
        .expect_err("waitUntil is navigation-only"),
        "browser action \"list\" reports every live instance and takes no other argument."
    );
    assert_eq!(_launcher.launches.load(Ordering::SeqCst), 0);

    assert_eq!(
        type_into(
            &registry,
            json!({"browserId":"browser-1","text":"x","dialog":"maybe"}),
        )
        .await
        .expect_err("userType dialog grammar"),
        "userType \"dialog\" must be \"dismiss\", \"accept\", or \"prompt:text\"."
    );
    assert_eq!(
        press(
            &registry,
            json!({"browserId":"browser-1","key":"Enter","dialog":"maybe"})
        )
        .await
        .expect_err("userPress dialog grammar"),
        "userPress \"dialog\" must be \"dismiss\", \"accept\", or \"prompt:text\"."
    );
}

#[tokio::test]
async fn start_forwards_defaults_lifecycle_delay_and_dialog_through_launch() {
    let fixture = Fixture::new("start-options");
    let file = fixture.write("page.html", "<title>File</title>");
    let (launcher, registry) = registry();

    call(&registry, json!({"action":"start"}), &fixture.0)
        .await
        .expect("blank default start");
    let blank = last_handle(&launcher);
    assert_eq!(last_launch_options(&launcher), NavigationOptions::default());
    assert_eq!(
        *blank.dialog_policy.lock().expect("blank policy"),
        DialogPolicy::Dismiss
    );
    assert_eq!(blank.navigations.load(Ordering::SeqCst), 0);
    assert!(blank.settles.lock().expect("blank settles").is_empty());

    let prompt = options(
        WaitUntil::DomContentLoaded,
        25,
        DialogPolicy::Prompt("Ada".to_owned()),
    );
    let started = call(
        &registry,
        json!({"action":"start","url":"https://example.com/start","waitUntil":"domcontentloaded","delayMs":25,"dialog":"prompt:Ada"}),
        &fixture.0,
    )
    .await
    .expect("URL start options");
    assert_eq!(started["url"], json!("https://example.com/start"));
    assert_eq!(last_launch_options(&launcher), prompt);
    let url_handle = last_handle(&launcher);
    assert_eq!(
        url_handle
            .navigation_options
            .lock()
            .expect("URL options")
            .clone(),
        vec![prompt.clone()]
    );
    assert_eq!(url_handle.navigations.load(Ordering::SeqCst), 1);
    assert_eq!(
        *url_handle.dialog_policy.lock().expect("URL policy"),
        DialogPolicy::Prompt("Ada".to_owned())
    );
    assert!(url_handle.settles.lock().expect("URL settles").is_empty());

    let html_options = options(WaitUntil::Load, 30, DialogPolicy::Accept);
    call(
        &registry,
        json!({"action":"start","html":"<title>HTML</title>","delayMs":30,"dialog":"accept"}),
        &fixture.0,
    )
    .await
    .expect("HTML start options");
    assert_eq!(last_launch_options(&launcher), html_options);
    let html_handle = last_handle(&launcher);
    assert_eq!(
        html_handle
            .navigation_options
            .lock()
            .expect("HTML options")
            .clone(),
        vec![html_options]
    );
    assert_eq!(
        html_handle.settles.lock().expect("HTML settles").clone(),
        vec![SettleRequest {
            wait_for_selector: None,
            delay_ms: 30,
        }]
    );
    assert_eq!(html_handle.navigations.load(Ordering::SeqCst), 1);
    assert_eq!(
        *html_handle.dialog_policy.lock().expect("HTML policy"),
        DialogPolicy::Accept
    );

    let file_options = options(WaitUntil::NetworkIdle, 5, DialogPolicy::Dismiss);
    call(
        &registry,
        json!({"action":"start","file":"page.html","waitUntil":"networkidle","delayMs":5}),
        &fixture.0,
    )
    .await
    .expect("file start options");
    assert_eq!(last_launch_options(&launcher), file_options);
    let file_handle = last_handle(&launcher);
    assert_eq!(
        file_handle
            .navigation_options
            .lock()
            .expect("file options")
            .clone(),
        vec![file_options]
    );
    assert_eq!(
        file_handle.url.lock().expect("file URL").as_str(),
        format!("file://{}", file.display())
    );
    assert!(file_handle.settles.lock().expect("file settles").is_empty());

    call(
        &registry,
        json!({"action":"kill","id":"browser-1"}),
        &fixture.0,
    )
    .await
    .expect("make room for default HTML start");
    call(
        &registry,
        json!({"action":"start","html":"<p>default</p>"}),
        &fixture.0,
    )
    .await
    .expect("default HTML start");
    assert_eq!(last_launch_options(&launcher), NavigationOptions::default());
    let default_html = last_handle(&launcher);
    assert_eq!(
        default_html
            .settles
            .lock()
            .expect("default HTML settles")
            .clone(),
        vec![SettleRequest {
            wait_for_selector: None,
            delay_ms: 0,
        }],
        "HTML start never inherits screenshot's 300 ms delay"
    );
}

#[tokio::test]
async fn kept_popup_start_forwards_options_without_repeating_launch_work() {
    let (launcher, registry) = registry();
    let expected = options(WaitUntil::DomContentLoaded, 10, DialogPolicy::Accept);
    call(
        &registry,
        json!({"action":"start","url":"https://example.com/keep","popups":"keep","waitUntil":"domcontentloaded","delayMs":10,"dialog":"accept"}),
        Path::new("."),
    )
    .await
    .expect("kept popup start options");
    assert_eq!(launcher.launches.load(Ordering::SeqCst), 1);
    assert_eq!(last_launch_options(&launcher), expected);
    let root = last_handle(&launcher);
    assert_eq!(root.popup_posture(), PopupPosture::Keep);
    assert_eq!(root.navigations.load(Ordering::SeqCst), 1);
    assert_eq!(
        root.navigation_options.lock().expect("options").clone(),
        vec![expected]
    );
    assert!(root.settles.lock().expect("settles").is_empty());
    assert_eq!(
        *root.dialog_policy.lock().expect("policy"),
        DialogPolicy::Accept
    );
}

#[tokio::test]
async fn navigate_forwards_options_once_and_resets_policy_and_html_file_behavior() {
    let fixture = Fixture::new("navigate-options");
    let file = fixture.write("next.html", "<title>Next</title>");
    let (launcher, registry) = registry();
    start_default(&registry).await;
    let root = last_handle(&launcher);

    root.script_operation_events(OperationEvents {
        dialog_accepted: vec![DialogRecord::new(
            "beforeunload",
            "Leave?",
            Some("accept".to_owned()),
        )],
        ..OperationEvents::default()
    });
    let accepted = options(WaitUntil::NetworkIdle, 20, DialogPolicy::Accept);
    let navigated = call(
        &registry,
        json!({"action":"navigate","id":"browser-1","url":"https://example.com/next","waitUntil":"networkidle","delayMs":20,"dialog":"accept"}),
        &fixture.0,
    )
    .await
    .expect("URL navigate options");
    assert_eq!(navigated["url"], json!("https://example.com/next"));
    assert_eq!(
        navigated["dialogAccepted"],
        json!([{"type":"beforeunload","message":"Leave?","respondedWith":"accept"}])
    );
    assert_eq!(
        root.navigation_options
            .lock()
            .expect("navigation options")
            .clone(),
        vec![accepted.clone()]
    );
    assert_eq!(root.navigations.load(Ordering::SeqCst), 1);
    assert_eq!(
        *root.dialog_policy.lock().expect("accepted policy"),
        DialogPolicy::Accept
    );

    let next = call(
        &registry,
        json!({"action":"navigate","id":"browser-1","url":"https://example.com/default"}),
        &fixture.0,
    )
    .await
    .expect("default navigate resets policy");
    assert!(next.get("dialogAccepted").is_none());
    assert_eq!(
        root.navigation_options
            .lock()
            .expect("default options")
            .clone(),
        vec![accepted.clone(), NavigationOptions::default()]
    );
    assert_eq!(root.navigations.load(Ordering::SeqCst), 2);
    assert_eq!(
        *root.dialog_policy.lock().expect("reset policy"),
        DialogPolicy::Dismiss
    );

    let html_options = options(WaitUntil::Load, 15, DialogPolicy::Prompt("HTML".to_owned()));
    call(
        &registry,
        json!({"action":"navigate","id":"browser-1","html":"<title>Replacement</title>","waitUntil":"load","delayMs":15,"dialog":"prompt:HTML"}),
        &fixture.0,
    )
    .await
    .expect("HTML navigate");
    assert_eq!(
        root.navigation_options
            .lock()
            .expect("HTML options")
            .clone(),
        vec![accepted, NavigationOptions::default(), html_options,]
    );
    assert_eq!(root.navigations.load(Ordering::SeqCst), 3);
    assert_eq!(
        root.settles.lock().expect("HTML settles").clone(),
        vec![SettleRequest {
            wait_for_selector: None,
            delay_ms: 15,
        }]
    );

    let file_options = options(WaitUntil::DomContentLoaded, 5, DialogPolicy::Dismiss);
    call(
        &registry,
        json!({"action":"navigate","id":"browser-1","file":"next.html","waitUntil":"domcontentloaded","delayMs":5}),
        &fixture.0,
    )
    .await
    .expect("file navigate");
    assert_eq!(
        root.url.lock().expect("file URL").as_str(),
        format!("file://{}", file.display())
    );
    assert_eq!(root.navigations.load(Ordering::SeqCst), 4);
    assert_eq!(root.settles.lock().expect("file settles").len(), 1);
    assert_eq!(
        root.navigation_options
            .lock()
            .expect("file options")
            .last()
            .expect("file option"),
        &file_options
    );

    let invalid = call(
        &registry,
        json!({"action":"navigate","id":"browser-1","html":"<p>x</p>","waitUntil":"networkidle"}),
        &fixture.0,
    )
    .await
    .expect_err("HTML networkidle refusal");
    assert_eq!(
        invalid,
        "browser navigate supports only waitUntil \"load\" with an \"html\" source; use \"load\" or omit it."
    );
    assert_eq!(root.navigations.load(Ordering::SeqCst), 4);
    assert_eq!(root.navigation_options.lock().expect("options").len(), 4);
}

#[tokio::test]
async fn typing_press_and_attach_propagate_dialog_on_primary_and_selected_pages() {
    let fixture = Fixture::new("dialog-interactions");
    fixture.write("payload.txt", "payload");
    let (launcher, registry) = registry();
    start_default(&registry).await;
    let root = last_handle(&launcher);

    type_into(
        &registry,
        json!({"browserId":"browser-1","selector":"#field","text":"A","pressEnter":true,"dialog":"prompt:Type"}),
    )
    .await
    .expect("selector typing dialog");
    assert_eq!(
        *root.dialog_policy.lock().expect("selector policy"),
        DialogPolicy::Prompt("Type".to_owned())
    );
    assert_eq!(
        root.typed.lock().expect("typed").clone(),
        vec![("#field".to_owned(), "A".to_owned())]
    );
    assert_eq!(
        root.entered.lock().expect("entered").clone(),
        vec!["#field"]
    );

    type_into(
        &registry,
        json!({"browserId":"browser-1","text":"B","pressEnter":true,"dialog":"accept"}),
    )
    .await
    .expect("focused typing dialog");
    assert_eq!(
        *root.dialog_policy.lock().expect("focused policy"),
        DialogPolicy::Accept
    );
    assert_eq!(
        root.focused_typed
            .lock()
            .expect("focused typed")
            .last()
            .expect("focused call"),
        &(None, "B".to_owned())
    );
    assert_eq!(
        root.entered
            .lock()
            .expect("focused Enter")
            .last()
            .expect("Enter"),
        ""
    );

    let default_type = type_into(&registry, json!({"browserId":"browser-1","text":"C"}))
        .await
        .expect("default typing resets policy");
    assert!(default_type.get("dialogAccepted").is_none());
    assert_eq!(
        *root.dialog_policy.lock().expect("typing reset"),
        DialogPolicy::Dismiss
    );

    press(
        &registry,
        json!({"browserId":"browser-1","key":"Enter","dialog":"prompt:Key"}),
    )
    .await
    .expect("key dialog");
    assert_eq!(
        *root.dialog_policy.lock().expect("key policy"),
        DialogPolicy::Prompt("Key".to_owned())
    );
    press(&registry, json!({"browserId":"browser-1","key":"a"}))
        .await
        .expect("default key resets policy");
    assert_eq!(
        *root.dialog_policy.lock().expect("key reset"),
        DialogPolicy::Dismiss
    );

    attach(
        &registry,
        json!({"browserId":"browser-1","selector":"#upload","path":"payload.txt","dialog":"accept"}),
        &fixture.0,
    )
    .await
    .expect("attachment dialog");
    assert_eq!(
        *root.dialog_policy.lock().expect("attach policy"),
        DialogPolicy::Accept
    );
    attach(
        &registry,
        json!({"browserId":"browser-1","selector":"#upload","path":"payload.txt"}),
        &fixture.0,
    )
    .await
    .expect("default attachment resets policy");
    assert_eq!(root.attachment_batches.lock().expect("batches").len(), 2);
    assert_eq!(
        *root.dialog_policy.lock().expect("attach reset"),
        DialogPolicy::Dismiss
    );
    assert_eq!(
        attach(
            &registry,
            json!({"browserId":"browser-1","selector":"#upload","path":"payload.txt","dialog":"maybe"}),
            &fixture.0,
        )
        .await
        .expect_err("attach dialog grammar"),
        "userAttach \"dialog\" must be \"dismiss\", \"accept\", or \"prompt:text\"."
    );
    assert_eq!(root.attachment_batches.lock().expect("batches").len(), 2);

    call(
        &registry,
        json!({"action":"openPage","id":"browser-1"}),
        &fixture.0,
    )
    .await
    .expect("second page");
    let second = root.page_handle("page-2").expect("second handle");

    type_into(
        &registry,
        json!({"browserId":"browser-1","page":"page-2","selector":"#field","text":"D","dialog":"accept"}),
    )
    .await
    .expect("selected selector typing");
    assert_eq!(
        *second.dialog_policy.lock().expect("selected type policy"),
        DialogPolicy::Accept
    );
    type_into(
        &registry,
        json!({"browserId":"browser-1","page":"page-2","text":"E","dialog":"prompt:Page"}),
    )
    .await
    .expect("selected focused typing");
    assert_eq!(
        *second
            .dialog_policy
            .lock()
            .expect("selected focused policy"),
        DialogPolicy::Prompt("Page".to_owned())
    );
    press(
        &registry,
        json!({"browserId":"browser-1","page":"page-2","key":"Enter","dialog":"accept"}),
    )
    .await
    .expect("selected key");
    assert_eq!(
        *second.dialog_policy.lock().expect("selected key policy"),
        DialogPolicy::Accept
    );
    attach(
        &registry,
        json!({"browserId":"browser-1","page":"page-2","selector":"#upload","path":"payload.txt","dialog":"prompt:File"}),
        &fixture.0,
    )
    .await
    .expect("selected attachment");
    assert_eq!(
        *second.dialog_policy.lock().expect("selected attach policy"),
        DialogPolicy::Prompt("File".to_owned())
    );
    assert_eq!(
        second
            .attachment_batches
            .lock()
            .expect("second batches")
            .len(),
        1
    );
    assert_eq!(
        *root.dialog_policy.lock().expect("primary remains default"),
        DialogPolicy::Dismiss
    );

    press(
        &registry,
        json!({"browserId":"browser-1","page":"page-2","key":"a"}),
    )
    .await
    .expect("selected default reset");
    assert_eq!(
        *second.dialog_policy.lock().expect("selected reset"),
        DialogPolicy::Dismiss
    );
}

#[tokio::test(flavor = "current_thread")]
async fn navigate_delay_shares_the_callers_deadline_and_next_call_resets() {
    tokio::time::pause();
    let (launcher, registry) = registry();
    start_default(&registry).await;
    let root = last_handle(&launcher);

    let error = call(
        &registry,
        json!({"action":"navigate","id":"browser-1","url":"https://example.com/slow","delayMs":5000,"timeoutMs":1000,"dialog":"accept"}),
        Path::new("."),
    )
    .await
    .expect_err("delay exceeds caller deadline");
    assert!(
        error.contains("browser operation timed out after 1000 ms"),
        "{error}"
    );
    assert_eq!(root.navigations.load(Ordering::SeqCst), 1);
    assert_eq!(
        root.navigation_options.lock().expect("options").clone(),
        vec![options(WaitUntil::Load, 5000, DialogPolicy::Accept)]
    );
    assert!(root.settles.lock().expect("settles").is_empty());

    call(
        &registry,
        json!({"action":"navigate","id":"browser-1","url":"https://example.com/next"}),
        Path::new("."),
    )
    .await
    .expect("next operation gets a fresh deadline and default policy");
    assert_eq!(root.navigations.load(Ordering::SeqCst), 2);
    assert_eq!(
        *root.dialog_policy.lock().expect("policy reset"),
        DialogPolicy::Dismiss
    );
}

#[tokio::test(flavor = "current_thread")]
async fn start_delay_including_html_settle_is_bounded_without_a_second_navigation() {
    tokio::time::pause();
    let (launcher, registry) = registry();
    let error = call(
        &registry,
        json!({"action":"start","html":"<p>slow</p>","delayMs":5000,"timeoutMs":1000}),
        Path::new("."),
    )
    .await
    .expect_err("HTML settle exceeds caller deadline");
    assert!(error.contains("1000 ms"), "{error}");
    let root = last_handle(&launcher);
    assert_eq!(root.navigations.load(Ordering::SeqCst), 1);
    assert_eq!(
        root.settles.lock().expect("settles").clone(),
        vec![SettleRequest {
            wait_for_selector: None,
            delay_ms: 5000,
        }]
    );
    assert!(registry.list().await.is_empty());

    let (url_launcher, url_registry) = self::registry();
    let error = call(
        &url_registry,
        json!({"action":"start","url":"https://example.com/slow","delayMs":5000,"timeoutMs":1000}),
        Path::new("."),
    )
    .await
    .expect_err("launch delay exceeds caller deadline");
    assert!(error.contains("1000 ms"), "{error}");
    let url_root = last_handle(&url_launcher);
    assert_eq!(url_root.navigations.load(Ordering::SeqCst), 1);
    assert_eq!(
        url_root.navigation_options.lock().expect("options").clone(),
        vec![options(WaitUntil::Load, 5000, DialogPolicy::Dismiss)]
    );
    assert!(url_registry.list().await.is_empty());
}
