//! Deterministic registry operation-window isolation tests. The test handle wraps the existing
//! stub's scripted begin_op/dialog/popup/navigation controls and yields after each click so two
//! callers can overlap without changing the A58-owned stub.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use futures_util::future::{BoxFuture, FutureExt, ready};
use serde_json::json;
use tokio_util::sync::CancellationToken;

use typecrate_harness::tools::browser::actionability::InteractionFailure;
use typecrate_harness::tools::browser::capture::{CaptureSpec, PageSource};
use typecrate_harness::tools::browser::gate::GatePosture;
use typecrate_harness::tools::browser::instances::{
    BrowserRegistry, ClickSpec, InstanceRequest, InteractionReport,
};
use typecrate_harness::tools::browser::keyboard::TypeTextSpec;
use typecrate_harness::tools::browser::stub::StubHandle;
use typecrate_harness::tools::browser::{
    CapturedImage, DialogPolicy, DialogRecord, DisconnectListener, DocumentSize, EngineError,
    InstanceHandle, InstanceLauncher, KeySpec, LaunchSpec, MouseButton, NavigationState,
    OperationEvents, PageInfo, PopupOpened, SettleRequest,
};
use typecrate_harness::tools::ssrf::Resolver;
use typecrate_harness::tools::surface::SurfaceRouter;
use typecrate_harness::tools::user_press;

fn offline_posture() -> GatePosture {
    GatePosture {
        allow_private_hosts: false,
        allowed_hosts: Vec::new(),
        resolver: Resolver::unavailable(),
    }
}

#[derive(Debug)]
struct ClickScript {
    events: OperationEvents,
    blocked: String,
    url: String,
    title: String,
    navigation: NavigationState,
    fail: bool,
}

fn click_script(
    events: OperationEvents,
    blocked: &str,
    url: &str,
    title: &str,
    navigation: NavigationState,
) -> ClickScript {
    ClickScript {
        events,
        blocked: blocked.to_string(),
        url: url.to_string(),
        title: title.to_string(),
        navigation,
        fail: false,
    }
}

struct TestInstance {
    handle: Arc<StubHandle>,
    scripts: Mutex<HashMap<String, ClickScript>>,
    observed: Mutex<Vec<(String, DialogPolicy)>>,
}

#[derive(Default)]
struct OperationTracker {
    active: AtomicUsize,
    maximum: AtomicUsize,
}

struct TestLauncher {
    instances: Mutex<Vec<Arc<TestInstance>>>,
    tracker: Arc<OperationTracker>,
}

impl TestLauncher {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            instances: Mutex::new(Vec::new()),
            tracker: Arc::new(OperationTracker::default()),
        })
    }

    fn instance(&self, index: usize) -> Arc<TestInstance> {
        Arc::clone(&self.instances.lock().expect("test instances")[index])
    }
}

struct TestHandle {
    instance: Arc<TestInstance>,
    tracker: Arc<OperationTracker>,
}

fn take_script(instance: &TestInstance, key: &str) -> Option<ClickScript> {
    instance.scripts.lock().expect("click scripts").remove(key)
}

fn apply_script(instance: &TestInstance, script: ClickScript) -> bool {
    let ClickScript {
        events,
        blocked,
        url,
        title,
        navigation,
        fail,
    } = script;
    instance.handle.script_operation_events(events);
    instance.handle.script_blocked_during(&blocked);
    instance.handle.script_document(&url, &title);
    instance.handle.script_navigation(navigation);
    if fail {
        instance
            .handle
            .script_interaction_error(InteractionFailure::Other(EngineError::new(
                "scripted click failure",
            )));
    }
    fail
}

impl InstanceLauncher for TestLauncher {
    fn launch(
        &self,
        spec: &LaunchSpec,
    ) -> BoxFuture<'_, Result<Box<dyn InstanceHandle>, EngineError>> {
        let handle = Arc::new(StubHandle::new("operation-isolation-stub"));
        if let Some(url) = spec.url.as_deref() {
            *handle.url.lock().expect("stub url") = url.to_string();
        }
        let instance = Arc::new(TestInstance {
            handle,
            scripts: Mutex::new(HashMap::new()),
            observed: Mutex::new(Vec::new()),
        });
        self.instances
            .lock()
            .expect("test instances")
            .push(Arc::clone(&instance));
        let result: Result<Box<dyn InstanceHandle>, EngineError> = Ok(Box::new(TestHandle {
            instance,
            tracker: Arc::clone(&self.tracker),
        }));
        ready(result).boxed()
    }
}

impl InstanceHandle for TestHandle {
    fn navigate_url(&self, url: &str, timeout_ms: u64) -> BoxFuture<'_, Result<(), EngineError>> {
        self.instance.handle.navigate_url(url, timeout_ms)
    }

    fn navigate_source(
        &self,
        source: &PageSource,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), EngineError>> {
        self.instance.handle.navigate_source(source, timeout_ms)
    }

    fn url(&self) -> BoxFuture<'_, Result<String, EngineError>> {
        self.instance.handle.url()
    }

    fn title(&self) -> BoxFuture<'_, Result<String, EngineError>> {
        self.instance.handle.title()
    }

    fn blocked_navigation(&self) -> Option<String> {
        self.instance.handle.blocked_navigation()
    }

    fn operation_events(&self) -> OperationEvents {
        self.instance.handle.operation_events()
    }

    fn navigation_state(&self) -> NavigationState {
        self.instance.handle.navigation_state()
    }

    fn wait_for_navigation(&self, timeout: std::time::Duration) -> BoxFuture<'_, ()> {
        self.instance.handle.wait_for_navigation(timeout)
    }

    fn on_disconnect(&self, listener: DisconnectListener) {
        self.instance.handle.on_disconnect(listener);
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        self.instance.handle.close()
    }

    fn close_instance(&self) -> BoxFuture<'_, ()> {
        self.instance.handle.close_instance()
    }

    fn page(&self, page_id: &str) -> BoxFuture<'_, Result<Box<dyn InstanceHandle>, EngineError>> {
        let result = if page_id == "page-1" {
            Ok(Box::new(TestHandle {
                instance: Arc::clone(&self.instance),
                tracker: Arc::clone(&self.tracker),
            }) as Box<dyn InstanceHandle>)
        } else {
            Err(EngineError::new(format!(
                "browser has no page \"{page_id}\"; action \"pages\" reports the live page ids."
            )))
        };
        ready(result).boxed()
    }

    fn pages(&self) -> BoxFuture<'_, Result<Vec<PageInfo>, EngineError>> {
        self.instance.handle.pages()
    }

    fn popup_opened(&self) -> Vec<PopupOpened> {
        self.instance.handle.popup_opened()
    }

    fn capture(&self, spec: &CaptureSpec) -> BoxFuture<'_, Result<CapturedImage, EngineError>> {
        self.instance.handle.capture(spec)
    }

    fn settle(&self, wait: &SettleRequest) -> BoxFuture<'_, Result<(), EngineError>> {
        self.instance.handle.settle(wait)
    }

    fn measure(&self) -> BoxFuture<'_, Result<DocumentSize, EngineError>> {
        self.instance.handle.measure()
    }

    fn set_viewport(&self, width: u32, height: u32) -> BoxFuture<'_, Result<(), EngineError>> {
        self.instance.handle.set_viewport(width, height)
    }

    fn scroll_to(&self, x: f64, y: f64) -> BoxFuture<'_, Result<(), EngineError>> {
        self.instance.handle.scroll_to(x, y)
    }

    fn click(
        &self,
        selector: &str,
        button: MouseButton,
        click_count: u32,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.click_with_dialog(
            selector,
            button,
            click_count,
            timeout_ms,
            DialogPolicy::Dismiss,
        )
    }

    fn click_with_dialog(
        &self,
        selector: &str,
        button: MouseButton,
        click_count: u32,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        let selector = selector.to_string();
        let instance = Arc::clone(&self.instance);
        let tracker = Arc::clone(&self.tracker);

        async move {
            // Select this call's script before the stub begins its window. The yield after the
            // stub click models a pump/report still in flight and makes an unlocked registry race.
            let fail = take_script(&instance, &selector)
                .map(|script| apply_script(&instance, script))
                .unwrap_or(false);

            let result = instance
                .handle
                .click_with_dialog(&selector, button, click_count, timeout_ms, dialog)
                .await;
            let policy = instance
                .handle
                .dialog_policy
                .lock()
                .expect("dialog policy")
                .clone();
            instance
                .observed
                .lock()
                .expect("observed clicks")
                .push((selector.clone(), policy));
            if fail {
                *instance
                    .handle
                    .interaction_error
                    .lock()
                    .expect("interaction error") = None;
            }

            // Keep the operation logically active across a yield. A per-entry lock permits only
            // one active click on this entry; separate entries can both reach this point.
            let active = tracker.active.fetch_add(1, Ordering::SeqCst) + 1;
            tracker.maximum.fetch_max(active, Ordering::SeqCst);
            tokio::task::yield_now().await;
            tracker.active.fetch_sub(1, Ordering::SeqCst);
            result
        }
        .boxed()
    }

    fn press_key(
        &self,
        spec: &KeySpec,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        let key = spec.key.clone();
        let spec = spec.clone();
        let instance = Arc::clone(&self.instance);
        let tracker = Arc::clone(&self.tracker);

        async move {
            let fail = take_script(&instance, &key)
                .map(|script| apply_script(&instance, script))
                .unwrap_or(false);
            let result = instance.handle.press_key(&spec, timeout_ms).await;
            if fail {
                *instance
                    .handle
                    .interaction_error
                    .lock()
                    .expect("interaction error") = None;
            }
            let active = tracker.active.fetch_add(1, Ordering::SeqCst) + 1;
            tracker.maximum.fetch_max(active, Ordering::SeqCst);
            tokio::task::yield_now().await;
            tracker.active.fetch_sub(1, Ordering::SeqCst);
            result
        }
        .boxed()
    }

    fn type_text(
        &self,
        spec: &TypeTextSpec,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.instance.handle.type_text(spec, timeout_ms)
    }

    fn type_into(
        &self,
        selector: &str,
        text: &str,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.instance.handle.type_into(selector, text, timeout_ms)
    }

    fn type_into_with_dialog(
        &self,
        selector: &str,
        text: &str,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.instance
            .handle
            .type_into_with_dialog(selector, text, timeout_ms, dialog)
    }

    fn press_enter(
        &self,
        selector: &str,
        timeout_ms: u64,
    ) -> BoxFuture<'_, Result<(), InteractionFailure>> {
        self.instance.handle.press_enter(selector, timeout_ms)
    }
}

fn make_registry(launcher: &Arc<TestLauncher>) -> BrowserRegistry<TestLauncher> {
    BrowserRegistry::new_legacy(Arc::clone(launcher), offline_posture(), 4)
}

async fn start(registry: &BrowserRegistry<TestLauncher>) {
    registry
        .start(InstanceRequest::default())
        .await
        .expect("the stub browser must start");
}

fn click_spec(selector: &str) -> ClickSpec {
    ClickSpec {
        selector: selector.to_string(),
        button: MouseButton::Left,
        double_click: false,
        modifiers: Default::default(),
        timeout_ms: 1_000,
    }
}

fn install_script(instance: &TestInstance, selector: &str, script: ClickScript) {
    instance
        .scripts
        .lock()
        .expect("click scripts")
        .insert(selector.to_string(), script);
}

fn expected_report(
    id: &str,
    previous_url: &str,
    url: &str,
    title: &str,
    blocked: &str,
    events: &OperationEvents,
) -> InteractionReport {
    InteractionReport {
        id: id.to_string(),
        url: url.to_string(),
        title: title.to_string(),
        blocked_navigation: Some(blocked.to_string()),
        dialog_dismissed: events.dialog_dismissed.clone(),
        dialog_accepted: events.dialog_accepted.clone(),
        popup_closed: events.popup_closed.clone(),
        download_attempts: events.download_attempts.clone(),
        navigating: false,
        previous_url: previous_url.to_string(),
        url_changed: Some(true),
    }
}

#[tokio::test(flavor = "current_thread")]
async fn same_entry_serializes_accept_and_dismiss_click_windows() {
    let launcher = TestLauncher::new();
    let registry = make_registry(&launcher);
    start(&registry).await;
    let instance = launcher.instance(0);
    let accept_url = "https://example.test/accept";
    let dismiss_url = "https://example.test/dismiss";
    let accept_events = OperationEvents {
        dialog_dismissed: Vec::new(),
        dialog_accepted: vec![DialogRecord::new(
            "confirm",
            "accept A",
            Some("accept".to_string()),
        )],
        download_attempts: Vec::new(),
        popup_closed: vec!["https://example.test/popup-a".to_string()],
    };
    let dismiss_events = OperationEvents {
        dialog_dismissed: vec![DialogRecord::new(
            "alert",
            "dismiss B",
            Some("dismiss".to_string()),
        )],
        dialog_accepted: Vec::new(),
        download_attempts: Vec::new(),
        popup_closed: vec!["https://example.test/popup-b".to_string()],
    };
    install_script(
        &instance,
        "#accept",
        click_script(
            accept_events.clone(),
            "blocked-a",
            accept_url,
            "A",
            NavigationState {
                pending: false,
                committed: true,
                url: Some(accept_url.to_string()),
            },
        ),
    );
    install_script(
        &instance,
        "#dismiss",
        click_script(
            dismiss_events.clone(),
            "blocked-b",
            dismiss_url,
            "B",
            NavigationState {
                pending: false,
                committed: true,
                url: Some(dismiss_url.to_string()),
            },
        ),
    );
    let accept_spec = click_spec("#accept");
    let dismiss_spec = click_spec("#dismiss");

    let (accept, dismiss) = tokio::join!(
        registry.click_with_dialog("browser-1", &accept_spec, DialogPolicy::Accept),
        registry.click_with_dialog("browser-1", &dismiss_spec, DialogPolicy::Dismiss),
    );
    let accept = accept.expect("the accept click must succeed");
    let dismiss = dismiss.expect("the dismiss click must succeed");

    assert_eq!(
        accept,
        expected_report(
            "browser-1",
            "about:blank",
            accept_url,
            "A",
            "blocked-a",
            &accept_events,
        )
    );
    assert_eq!(
        dismiss,
        expected_report(
            "browser-1",
            accept_url,
            dismiss_url,
            "B",
            "blocked-b",
            &dismiss_events,
        )
    );
    assert_eq!(
        instance.observed.lock().expect("observed clicks").clone(),
        vec![
            ("#accept".to_string(), DialogPolicy::Accept),
            ("#dismiss".to_string(), DialogPolicy::Dismiss),
        ]
    );
    assert_eq!(
        instance.handle.clicks.lock().expect("clicks").clone(),
        vec![
            ("#accept".to_string(), MouseButton::Left, 1),
            ("#dismiss".to_string(), MouseButton::Left, 1),
        ]
    );
    assert_eq!(launcher.tracker.maximum.load(Ordering::SeqCst), 1);
    assert_eq!(launcher.tracker.active.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "current_thread")]
async fn independent_entries_overlap_without_sharing_receipts() {
    let launcher = TestLauncher::new();
    let registry = make_registry(&launcher);
    start(&registry).await;
    start(&registry).await;
    let first = launcher.instance(0);
    let second = launcher.instance(1);
    let first_url = "https://example.test/first";
    let second_url = "https://example.test/second";
    let first_events = OperationEvents {
        dialog_dismissed: Vec::new(),
        dialog_accepted: vec![DialogRecord::new(
            "confirm",
            "first",
            Some("accept".to_string()),
        )],
        download_attempts: Vec::new(),
        popup_closed: vec!["https://example.test/first-popup".to_string()],
    };
    let second_events = OperationEvents {
        dialog_dismissed: vec![DialogRecord::new(
            "alert",
            "second",
            Some("dismiss".to_string()),
        )],
        dialog_accepted: Vec::new(),
        download_attempts: Vec::new(),
        popup_closed: vec!["https://example.test/second-popup".to_string()],
    };
    install_script(
        &first,
        "#first",
        click_script(
            first_events.clone(),
            "blocked-first",
            first_url,
            "First",
            NavigationState {
                pending: false,
                committed: true,
                url: Some(first_url.to_string()),
            },
        ),
    );
    install_script(
        &second,
        "#second",
        click_script(
            second_events.clone(),
            "blocked-second",
            second_url,
            "Second",
            NavigationState {
                pending: false,
                committed: true,
                url: Some(second_url.to_string()),
            },
        ),
    );
    let first_spec = click_spec("#first");
    let second_spec = click_spec("#second");

    let (first_report, second_report) = tokio::join!(
        registry.click_with_dialog("browser-1", &first_spec, DialogPolicy::Accept),
        registry.click_with_dialog("browser-2", &second_spec, DialogPolicy::Dismiss),
    );
    assert_eq!(
        first_report.expect("the first browser click must succeed"),
        expected_report(
            "browser-1",
            "about:blank",
            first_url,
            "First",
            "blocked-first",
            &first_events,
        )
    );
    assert_eq!(
        second_report.expect("the second browser click must succeed"),
        expected_report(
            "browser-2",
            "about:blank",
            second_url,
            "Second",
            "blocked-second",
            &second_events,
        )
    );
    assert_eq!(launcher.tracker.maximum.load(Ordering::SeqCst), 2);
    assert_eq!(launcher.tracker.active.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "current_thread")]
async fn click_errors_release_the_operation_guard() {
    let launcher = TestLauncher::new();
    let registry = make_registry(&launcher);
    start(&registry).await;
    let instance = launcher.instance(0);
    let mut failure = click_script(
        OperationEvents::default(),
        "blocked-error",
        "about:blank",
        "",
        NavigationState {
            pending: false,
            committed: true,
            url: Some("about:blank".to_string()),
        },
    );
    failure.fail = true;
    install_script(&instance, "#fail", failure);
    let after_url = "https://example.test/after-error";
    let after_events = OperationEvents {
        dialog_dismissed: vec![DialogRecord::new(
            "alert",
            "after error",
            Some("dismiss".to_string()),
        )],
        dialog_accepted: Vec::new(),
        download_attempts: Vec::new(),
        popup_closed: vec!["https://example.test/after-popup".to_string()],
    };
    install_script(
        &instance,
        "#after",
        click_script(
            after_events.clone(),
            "blocked-after",
            after_url,
            "After",
            NavigationState {
                pending: false,
                committed: true,
                url: Some(after_url.to_string()),
            },
        ),
    );

    let error = registry
        .click_with_dialog("browser-1", &click_spec("#fail"), DialogPolicy::Accept)
        .await
        .expect_err("the scripted click must fail");
    assert_eq!(
        error.to_string(),
        "userClick could not click \"#fail\" in browser-1 (scripted click failure)."
    );
    let report = registry
        .click_with_dialog("browser-1", &click_spec("#after"), DialogPolicy::Dismiss)
        .await
        .expect("the next click must acquire the released guard");
    assert_eq!(
        report,
        expected_report(
            "browser-1",
            "about:blank",
            after_url,
            "After",
            "blocked-after",
            &after_events,
        )
    );
    assert_eq!(launcher.tracker.maximum.load(Ordering::SeqCst), 1);
}

#[tokio::test(flavor = "current_thread")]
async fn timeout_releases_the_operation_guard_without_a_new_deadline() {
    tokio::time::pause();
    let launcher = TestLauncher::new();
    let registry = make_registry(&launcher);
    start(&registry).await;
    let instance = launcher.instance(0);
    instance.handle.script_operation_advance(2_000, 0);
    let error = registry
        .type_text_with_enter(
            "browser-1",
            &TypeTextSpec {
                selector: Some("#field".to_string()),
                text: "x".to_string(),
            },
            true,
            10,
        )
        .await
        .expect_err("the scripted typing stage must exceed its budget");
    assert_eq!(
        error.to_string(),
        "userType timed out after 10 ms waiting for \"#field\" in browser-1; raise \"timeoutMs\" or check the selector and the element's state."
    );

    instance.handle.script_operation_advance(0, 0);
    let after_url = "https://example.test/after-timeout";
    let after_events = OperationEvents {
        dialog_dismissed: Vec::new(),
        dialog_accepted: vec![DialogRecord::new(
            "prompt",
            "after timeout",
            Some("accept".to_string()),
        )],
        download_attempts: Vec::new(),
        popup_closed: vec!["https://example.test/timeout-popup".to_string()],
    };
    install_script(
        &instance,
        "#after-timeout",
        click_script(
            after_events.clone(),
            "blocked-timeout",
            after_url,
            "Timeout recovery",
            NavigationState {
                pending: false,
                committed: true,
                url: Some(after_url.to_string()),
            },
        ),
    );
    let report = registry
        .click_with_dialog(
            "browser-1",
            &click_spec("#after-timeout"),
            DialogPolicy::Accept,
        )
        .await
        .expect("the next operation must run after the timeout guard drops");
    assert_eq!(
        report,
        expected_report(
            "browser-1",
            "about:blank",
            after_url,
            "Timeout recovery",
            "blocked-timeout",
            &after_events,
        )
    );

    // A successful focused type + Enter proves the public door and its internal operation helper
    // do not attempt a nested non-reentrant acquisition.
    registry
        .type_text_with_enter(
            "browser-1",
            &TypeTextSpec {
                selector: Some("#field".to_string()),
                text: "y".to_string(),
            },
            true,
            1_000,
        )
        .await
        .expect("typing and Enter must share one acquired guard");
    assert_eq!(
        instance.handle.entered.lock().expect("entered").clone(),
        vec!["#field".to_string()]
    );
    assert_eq!(
        instance
            .handle
            .focused_typed
            .lock()
            .expect("focused typing")
            .clone(),
        vec![(Some("#field".to_string()), "y".to_string())]
    );
    assert_eq!(launcher.tracker.maximum.load(Ordering::SeqCst), 1);
}

#[tokio::test(flavor = "current_thread")]
async fn public_selected_page_press_uses_the_entry_guard() {
    let launcher = TestLauncher::new();
    let registry = make_registry(&launcher);
    start(&registry).await;
    let instance = launcher.instance(0);
    let first_url = "https://example.test/key-a";
    let second_url = "https://example.test/key-b";
    let first_events = OperationEvents {
        dialog_dismissed: Vec::new(),
        dialog_accepted: vec![DialogRecord::new(
            "confirm",
            "key A",
            Some("accept".to_string()),
        )],
        download_attempts: Vec::new(),
        popup_closed: vec!["https://example.test/key-popup-a".to_string()],
    };
    let second_events = OperationEvents {
        dialog_dismissed: vec![DialogRecord::new(
            "alert",
            "key B",
            Some("dismiss".to_string()),
        )],
        dialog_accepted: Vec::new(),
        download_attempts: Vec::new(),
        popup_closed: vec!["https://example.test/key-popup-b".to_string()],
    };
    install_script(
        &instance,
        "a",
        click_script(
            first_events,
            "blocked-key-a",
            first_url,
            "Key A",
            NavigationState {
                pending: false,
                committed: true,
                url: Some(first_url.to_string()),
            },
        ),
    );
    install_script(
        &instance,
        "b",
        click_script(
            second_events,
            "blocked-key-b",
            second_url,
            "Key B",
            NavigationState {
                pending: false,
                committed: true,
                url: Some(second_url.to_string()),
            },
        ),
    );

    let router = SurfaceRouter::new();
    let signal = CancellationToken::new();
    let first_arguments = json!({
        "browserId": "browser-1",
        "page": "page-1",
        "key": "a",
        "timeoutMs": 1_000
    });
    let second_arguments = json!({
        "browserId": "browser-1",
        "page": "page-1",
        "key": "b",
        "timeoutMs": 1_000
    });
    let (first, second) = tokio::join!(
        user_press::press(&registry, &first_arguments, Some(&router), &signal),
        user_press::press(&registry, &second_arguments, Some(&router), &signal),
    );
    let first = first.expect("the first selected-page key must succeed");
    let second = second.expect("the second selected-page key must succeed");

    assert_eq!(first["pressed"], json!(true));
    assert_eq!(first["pageId"], json!("page-1"));
    assert_eq!(
        first["dialogAccepted"],
        json!([{"type":"confirm","message":"key A","respondedWith":"accept"}])
    );
    assert_eq!(
        first["popupClosed"],
        json!(["https://example.test/key-popup-a"])
    );
    assert_eq!(second["pressed"], json!(true));
    assert_eq!(second["pageId"], json!("page-1"));
    assert_eq!(
        second["dialogDismissed"],
        json!([{"type":"alert","message":"key B"}])
    );
    assert_eq!(
        second["popupClosed"],
        json!(["https://example.test/key-popup-b"])
    );
    assert_eq!(launcher.tracker.maximum.load(Ordering::SeqCst), 1);
    let expected_plans = vec![
        KeySpec::parse("a")
            .expect("valid key")
            .event_plan()
            .expect("key plan"),
        KeySpec::parse("b")
            .expect("valid key")
            .event_plan()
            .expect("key plan"),
    ];
    assert_eq!(
        instance.handle.key_plans.lock().expect("key plans").clone(),
        expected_plans
    );
}
