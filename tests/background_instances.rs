//! UUID instance inventory, ownership, manual kill, and thread-scoped disposal primitives.
//! Every listener and database root is isolated below the repo-root `Temp/` tree.

use std::collections::HashSet;
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use axum::http::StatusCode;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use typecrate_harness::config::CanvasOptions;
use typecrate_harness::package_root;
use typecrate_harness::ports::{BrowserHost, ToolCallOrigin, ToolExecCtx, ToolPolicy, ToolRuntime};
use typecrate_harness::runtime;
use typecrate_harness::server;
use typecrate_harness::store::ActiveRun;
use typecrate_harness::tools::InstanceOwner;
use typecrate_harness::tools::browser::gate::GatePosture;
use typecrate_harness::tools::browser::instances::{BrowserRegistry, InstanceRequest};
use typecrate_harness::tools::browser::stub::{StubEngine, StubLauncher};
use typecrate_harness::tools::browser::{BrowserHostMap, HostLauncher, SessionBrowserHost};
use typecrate_harness::tools::canvas::CanvasHostMap;
use typecrate_harness::tools::canvas::doors::canvas as canvas_door;
use typecrate_harness::tools::canvas::registry::{CanvasBounds, CanvasRegistry, CanvasStartInput};
use typecrate_harness::tools::{Options, ToolRegistry, browser_tool, catalogue};

struct Root {
    path: PathBuf,
}

impl Root {
    fn new(test: &str) -> Self {
        let path = package_root::repo_root()
            .join("Temp/r-b/background-instances")
            .join(format!("{}-{test}", std::process::id()));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).expect("the isolated root is creatable");
        Self { path }
    }
}

impl Drop for Root {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

struct TestServer {
    base: String,
    shutdown: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<()>>,
}

impl TestServer {
    async fn start(root: &Root) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("an ephemeral port is available");
        let local: SocketAddr = listener.local_addr().expect("the bound address");
        let path = root.path.clone();
        let (sender, receiver) = oneshot::channel();
        let task = tokio::spawn(async move {
            server::serve_on(listener, path, async move {
                let _ = receiver.await;
            })
            .await
            .expect("the isolated listener serves");
        });
        let base = format!("http://{local}");

        for _ in 0..200 {
            if reqwest::Client::new()
                .get(format!("{base}/v1/harness/health"))
                .send()
                .await
                .is_ok()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        Self {
            base,
            shutdown: Some(sender),
            task: Some(task),
        }
    }

    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.base)
    }

    async fn stop(mut self) {
        if let Some(sender) = self.shutdown.take() {
            let _ = sender.send(());
        }
        if let Some(task) = self.task.take() {
            tokio::time::timeout(Duration::from_secs(5), task)
                .await
                .expect("the listener stops")
                .expect("the listener task succeeds");
        }
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.shutdown.take();
    }
}

struct Reply {
    status: StatusCode,
    body: Value,
}

async fn send(request: reqwest::RequestBuilder) -> Reply {
    let response = request.send().await.expect("the HTTP request succeeds");
    let status = response.status();
    let body = response.json().await.expect("the JSON response");
    Reply { status, body }
}

async fn get(server: &TestServer, path: &str) -> Reply {
    send(reqwest::Client::new().get(server.url(path))).await
}

async fn delete(server: &TestServer, path: &str) -> Reply {
    send(reqwest::Client::new().delete(server.url(path))).await
}

async fn create_session(server: &TestServer) -> String {
    let response = send(
        reqwest::Client::new()
            .post(server.url("/v1/harness/sessions"))
            .json(&json!({
                "harness": "instruct",
                "settings": {
                    "base_url": "http://127.0.0.1:1",
                    "api_key": "isolated-test-key",
                    "model": "mock/one"
                }
            })),
    )
    .await;
    assert_eq!(response.status, StatusCode::CREATED, "{}", response.body);
    response.body["session"]["id"]
        .as_str()
        .expect("the session id")
        .to_owned()
}

fn canvas_options() -> CanvasOptions {
    CanvasOptions {
        max_instances: 8,
        max_width: 4096,
        max_height: 4096,
        max_ops_per_call: 256,
        max_scene_ops: 4096,
        max_scene_bytes: 1024 * 1024,
        max_bytes: 0,
        executable: None,
        endpoint: None,
        headless: true,
        max_concurrency: 2,
        allow_private_hosts: false,
        allowed_hosts: Vec::new(),
    }
}

fn posture() -> GatePosture {
    GatePosture {
        allow_private_hosts: false,
        allowed_hosts: vec!["example.com".to_owned()],
        resolver: typecrate_harness::tools::ssrf::Resolver::unavailable(),
    }
}

fn install_hosts(root: &Root) -> (Arc<BrowserHostMap>, Arc<CanvasHostMap>) {
    let runtime = runtime::runtime_for(&root.path).expect("the isolated runtime");
    (
        runtime
            .store
            .browser_instance_hosts()
            .expect("the runtime browser hosts"),
        runtime
            .store
            .canvas_instance_hosts()
            .expect("the runtime canvas hosts"),
    )
}

fn install_session_hosts(browsers: &BrowserHostMap, canvases: &CanvasHostMap, session_id: &str) {
    let launcher = Arc::new(StubLauncher::default());
    let host = Arc::new(SessionBrowserHost::new(
        Arc::new(StubEngine::new(None, None, true)),
        HostLauncher::stub(launcher),
        posture(),
        8,
    ));
    browsers.replace_session_for_test(session_id, host);

    let canvas = canvas_options();
    canvases.replace_session_for_test(
        session_id,
        Arc::new(CanvasRegistry::new(
            CanvasBounds::from_options(&canvas),
            None,
            canvas.browser_options(),
        )),
    );
}

fn owner(thread: &str, call: &str, scope: &str) -> InstanceOwner {
    InstanceOwner {
        thread_id: thread.to_owned(),
        call_id: call.to_owned(),
        run_scope: scope.to_owned(),
    }
}

async fn start_browser<L: typecrate_harness::tools::browser::InstanceLauncher>(
    registry: &BrowserRegistry<L>,
    owner: InstanceOwner,
) -> typecrate_harness::tools::browser::InstanceSummary {
    registry
        .start_owned(InstanceRequest::default(), owner)
        .await
        .expect("the browser starts")
}

fn start_canvas(registry: &CanvasRegistry, owner: InstanceOwner) -> String {
    registry
        .start_owned(CanvasStartInput::default(), owner)
        .expect("the canvas starts")
        .id
}

async fn create_thread(
    store: &typecrate_harness::store::Store,
    session_id: &str,
    owner_thread_id: Option<&str>,
) -> String {
    let mut body = json!({"agent": "instruct", "origin": "host"});
    if let Some(owner) = owner_thread_id {
        body["owner_thread_id"] = json!(owner);
    }
    let (payload, _) = store
        .create_thread(session_id, &body)
        .await
        .expect("the host thread is created");
    payload["thread"]["id"]
        .as_str()
        .expect("the created thread id")
        .to_owned()
}

fn seed_branch(state: &mut typecrate_harness::store::SessionState, branch_id: &str, owner: &str) {
    state.push_branch_record(typecrate_harness::store::session::BranchRecord {
        branch_id: branch_id.to_owned(),
        kind: "fork".to_owned(),
        agent: "instruct".to_owned(),
        label: None,
        source_branch_id: None,
        source_thread_id: Some(owner.to_owned()),
        thread_id: Some(owner.to_owned()),
        call_id: Some(format!("call-{branch_id}")),
        parent_scope: None,
        fork_depth: 1,
        model: String::new(),
        allow_family_writes: false,
        status: "completed".to_owned(),
        messages: Vec::new(),
        result: Some("branch answer".to_owned()),
        error: None,
        tool_call_ids: Vec::new(),
    });
    state.create_branch_thread(branch_id, "instruct", Some(owner), None, Vec::new());
}

async fn submit_stop_and_settle(
    server: &TestServer,
    store: &typecrate_harness::store::Store,
    session_id: &str,
    thread_id: &str,
) -> String {
    let submitted = send(
        reqwest::Client::new()
            .post(server.url(&format!("/v1/harness/sessions/{session_id}/tasks")))
            .json(&json!({"input": "finish", "thread_id": thread_id})),
    )
    .await;
    assert_eq!(submitted.status, StatusCode::ACCEPTED, "{}", submitted.body);
    let turn_id = submitted.body["turn_id"]
        .as_str()
        .expect("the submitted turn id")
        .to_owned();

    // Stop whichever side of the claim race we are in: an active run is cancelled, or the queued
    // turn is dropped. Either way settlement must not dispose the thread's background entries.
    store
        .cancel_thread(session_id, thread_id)
        .await
        .expect("the thread stop settles the submitted turn");
    for _ in 0..200 {
        let turn = get(
            server,
            &format!("/v1/harness/sessions/{session_id}/turns/{turn_id}"),
        )
        .await;
        assert_eq!(turn.status, StatusCode::OK, "{}", turn.body);
        let status = turn.body["turn"]["status"]
            .as_str()
            .expect("the turn status");
        if matches!(status, "done" | "error" | "cancelled") {
            return turn_id;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("the stopped turn did not settle");
}

fn context(
    name: &str,
    arguments: Value,
    origin: ToolCallOrigin,
    thread_id: &str,
    call_id: &str,
    run_scope: &str,
) -> ToolExecCtx {
    ToolExecCtx {
        run_options: None,
        agent: Default::default(),
        thread_id: thread_id.to_owned(),
        run_depth: 0,
        agent_runs: None,
        name: name.to_owned(),
        arguments,
        call_id: call_id.to_owned(),
        session_id: Some("session-a".to_owned()),
        cwd: package_root::repo_root(),
        signal: tokio_util::sync::CancellationToken::new(),
        policy: ToolPolicy::default(),
        origin,
        action_host: None,
        task_host: None,
        browser: None,
        ledger: None,
        discovery: None,
        delegation: None,
        run_scope: run_scope.to_owned(),
    }
}

#[tokio::test]
async fn session_inventory_kills_one_instance_and_delete_disposes_the_session() {
    let root = Root::new("http");
    let server = TestServer::start(&root).await;
    let (browsers, canvases) = install_hosts(&root);
    let session_a = create_session(&server).await;
    let session_b = create_session(&server).await;
    install_session_hosts(&browsers, &canvases, &session_a);
    install_session_hosts(&browsers, &canvases, &session_b);

    let browser_a_registry = browsers.for_session(&session_a).registry().clone();
    let browser_a = start_browser(&browser_a_registry, owner("thread-a", "call-a", "run-a")).await;
    let browser_b = start_browser(&browser_a_registry, owner("thread-b", "call-b", "run-b")).await;
    let browser_manual = start_browser(&browser_a_registry, InstanceOwner::default()).await;
    let canvas_registry = canvases.for_session(&session_a);
    let canvas_a = start_canvas(&canvas_registry, owner("thread-a", "call-a", "run-a"));
    let canvas_b = start_canvas(&canvas_registry, owner("thread-b", "call-b", "run-b"));
    let canvas_manual = start_canvas(&canvas_registry, InstanceOwner::default());
    let browser_cross = start_browser(
        browsers.for_session(&session_b).registry(),
        owner("thread-c", "call-c", "run-c"),
    )
    .await;

    let browser_started = browser_a_registry.list().await;
    let canvas_started = canvas_registry.list();
    let browser_time = |id: &str| {
        browser_started
            .iter()
            .find(|row| row.id == id)
            .expect("the browser start time")
            .started_at
    };
    let canvas_time = |id: &str| {
        canvas_started
            .iter()
            .find(|row| row.id == id)
            .expect("the canvas start time")
            .started_at
    };

    let expected = json!({ "instances": [
        {
            "kind": "browser", "id": browser_a.id, "threadId": "thread-a",
            "callId": "call-a", "runScope": "run-a", "startedAt": browser_time(&browser_a.id),
            "url": "about:blank", "title": ""
        },
        {
            "kind": "browser", "id": browser_b.id, "threadId": "thread-b",
            "callId": "call-b", "runScope": "run-b", "startedAt": browser_time(&browser_b.id),
            "url": "about:blank", "title": ""
        },
        {
            "kind": "browser", "id": browser_manual.id,
            "startedAt": browser_time(&browser_manual.id), "url": "about:blank", "title": ""
        },
        {
            "kind": "canvas", "id": canvas_a, "threadId": "thread-a", "callId": "call-a",
            "runScope": "run-a", "startedAt": canvas_time(&canvas_a), "width": 1024,
            "height": 768, "revision": 0, "ops": 0
        },
        {
            "kind": "canvas", "id": canvas_b, "threadId": "thread-b", "callId": "call-b",
            "runScope": "run-b", "startedAt": canvas_time(&canvas_b), "width": 1024,
            "height": 768, "revision": 0, "ops": 0
        },
        {
            "kind": "canvas", "id": canvas_manual, "startedAt": canvas_time(&canvas_manual),
            "width": 1024, "height": 768, "revision": 0, "ops": 0
        }
    ] });

    // Simulate an active run/lane directly in the store. The dedicated inventory routes must not
    // inherit `session_tools`' busy gate.
    let runtime = runtime::runtime_for(&root.path).expect("the isolated runtime");
    {
        let mut inner = runtime.store.lock();
        let state = inner.session_mut(&session_a).expect("the live session");
        state.active.push(ActiveRun {
            turn_id: "turn-active".to_owned(),
            index: 0,
            thread_id: "thread-a".to_owned(),
            invocation_id: None,
            started_at: 0,
            cancel: tokio_util::sync::CancellationToken::new(),
            cancel_requested: false,
            steer_sender: None,
            action_sink: None,
            joiner: None,
        });
        state
            .lanes
            .entry("thread-a".to_owned())
            .or_default()
            .active_turn = Some("turn-active".to_owned());
    }

    let listed = get(
        &server,
        &format!("/v1/harness/sessions/{session_a}/background-instances"),
    )
    .await;
    assert_eq!(listed.status, StatusCode::OK, "{}", listed.body);
    assert_eq!(listed.body, expected);

    // The model-facing list receipts do not leak ownership metadata.
    let browser_receipt = browser_tool::run(
        &browser_a_registry,
        &json!({ "action": "list" }),
        Path::new("."),
        &tokio_util::sync::CancellationToken::new(),
    )
    .await
    .expect("the browser list receipt");
    for entry in browser_receipt["instances"]
        .as_array()
        .expect("browser rows")
    {
        let mut keys: Vec<&str> = entry
            .as_object()
            .expect("a browser row")
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort();
        assert_eq!(keys, vec!["id", "startedAt", "title", "url"]);
    }
    let canvas_receipt = canvas_door(&canvas_registry, &json!({ "action": "list" }))
        .await
        .expect("the canvas list receipt");
    for entry in canvas_receipt["canvases"].as_array().expect("canvas rows") {
        let mut keys: Vec<&str> = entry
            .as_object()
            .expect("a canvas row")
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort();
        assert_eq!(
            keys,
            vec![
                "background",
                "height",
                "id",
                "ops",
                "revision",
                "startedAt",
                "width"
            ]
        );
    }

    let killed = delete(
        &server,
        &format!(
            "/v1/harness/sessions/{session_a}/background-instances/browser/{}",
            browser_a.id
        ),
    )
    .await;
    assert_eq!(killed.status, StatusCode::OK, "{}", killed.body);
    assert_eq!(
        killed.body,
        json!({ "killed": true, "kind": "browser", "id": browser_a.id })
    );
    assert!(browser_a_registry.session(&browser_b.id).is_some());
    assert!(browser_a_registry.session(&browser_manual.id).is_some());

    let killed_canvas = delete(
        &server,
        &format!("/v1/harness/sessions/{session_a}/background-instances/canvas/{canvas_a}"),
    )
    .await;
    assert_eq!(
        killed_canvas.status,
        StatusCode::OK,
        "{}",
        killed_canvas.body
    );
    assert_eq!(
        killed_canvas.body,
        json!({ "killed": true, "kind": "canvas", "id": canvas_a })
    );
    assert_eq!(canvas_registry.size(), 2);

    // A id issued by session A is not addressable through session B, even though B has its own
    // live browser. Unknown and wrong-family ids take the same clear 404 path.
    let cross = delete(
        &server,
        &format!(
            "/v1/harness/sessions/{session_b}/background-instances/browser/{}",
            browser_b.id
        ),
    )
    .await;
    assert_eq!(cross.status, StatusCode::NOT_FOUND, "{}", cross.body);
    assert_eq!(
        cross.body["error"]["message"],
        json!(format!(
            "Unknown background instance \"{}\" in session \"{session_b}\".",
            browser_b.id
        ))
    );
    let wrong_family = delete(
        &server,
        &format!(
            "/v1/harness/sessions/{session_a}/background-instances/canvas/{}",
            browser_b.id
        ),
    )
    .await;
    assert_eq!(wrong_family.status, StatusCode::NOT_FOUND);
    let unknown = delete(
        &server,
        &format!("/v1/harness/sessions/{session_a}/background-instances/browser/browser-00000000-0000-4000-8000-000000000000"),
    )
    .await;
    assert_eq!(unknown.status, StatusCode::NOT_FOUND);

    // Clear the synthetic active run before the ordinary session-delete lifecycle.
    {
        let mut inner = runtime.store.lock();
        let state = inner.session_mut(&session_a).expect("the live session");
        state.active.clear();
        state.lanes.clear();
    }

    // Session deletion uses the existing registry disposal hook and leaves the other session alone.
    let deleted = delete(&server, &format!("/v1/harness/sessions/{session_a}")).await;
    assert_eq!(deleted.status, StatusCode::OK, "{}", deleted.body);
    assert!(browsers.session_if_exists(&session_a).is_none());
    assert!(canvases.session_if_exists(&session_a).is_none());
    assert!(browsers.session_if_exists(&session_b).is_some());
    assert!(
        browsers
            .for_session(&session_b)
            .registry()
            .session(&browser_cross.id)
            .is_some()
    );

    let runtime = runtime::runtime_for(&root.path).expect("the isolated runtime");
    let (browser_ids, canvas_ids) = runtime
        .store
        .dispose_background_instances_for_threads(
            &session_b,
            &HashSet::from(["thread-c".to_owned()]),
        )
        .await;
    assert_eq!(browser_ids, vec![browser_cross.id]);
    assert!(canvas_ids.is_empty());
    assert!(
        browsers
            .for_session(&session_b)
            .registry()
            .list()
            .await
            .is_empty()
    );

    server.stop().await;
}

#[test]
fn catalogue_and_surface_grammar_accept_uuid_and_legacy_ids() {
    const UUID: &str = "[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}";
    let browser_pattern = format!("^browser-(?:[0-9]+|{UUID})$");
    let canvas_pattern = format!("^canvas-(?:[0-9]+|{UUID})$");
    let surface_pattern = format!("^(?:(?:browser|canvas)-(?:[0-9]+|{UUID})|game-[0-9]+)$");

    let browser: Value = serde_json::from_str(
        catalogue::find("browser")
            .expect("the browser catalogue row")
            .parameters_json,
    )
    .expect("the browser schema");
    assert_eq!(
        browser["properties"]["id"]["pattern"],
        json!(browser_pattern.clone())
    );

    let screenshot: Value = serde_json::from_str(
        catalogue::find("screenshot")
            .expect("the screenshot catalogue row")
            .parameters_json,
    )
    .expect("the screenshot schema");
    assert_eq!(
        screenshot["properties"]["browserId"]["pattern"],
        json!(browser_pattern.clone())
    );

    let click: Value = serde_json::from_str(
        catalogue::find("userClick")
            .expect("the userClick catalogue row")
            .parameters_json,
    )
    .expect("the userClick schema");
    assert_eq!(
        click["properties"]["surfaceId"]["pattern"],
        json!(surface_pattern.clone())
    );

    let canvas: Value = serde_json::from_str(
        catalogue::find("canvas")
            .expect("the canvas catalogue row")
            .parameters_json,
    )
    .expect("the canvas schema");
    assert_eq!(
        canvas["properties"]["id"]["pattern"],
        json!(canvas_pattern.clone())
    );

    let browser_id = "browser-123e4567-e89b-42d3-a456-426614174000";
    let canvas_id = "canvas-123e4567-e89b-42d3-a456-426614174000";
    assert!(typecrate_harness::tools::surface::is_browser_id(browser_id));
    assert!(typecrate_harness::tools::surface::is_browser_id(
        "browser-1"
    ));
    assert!(typecrate_harness::tools::surface::is_surface_id(canvas_id));
    assert!(typecrate_harness::tools::surface::is_surface_id("canvas-1"));
    assert!(typecrate_harness::tools::surface::is_surface_id("game-1"));
    assert!(!typecrate_harness::tools::surface::is_surface_id(
        "game-123e4567-e89b-42d3-a456-426614174000"
    ));
    assert!(!typecrate_harness::tools::surface::is_browser_id(
        "browser-123E4567-E89B-42D3-A456-426614174000"
    ));
    assert!(!typecrate_harness::tools::surface::is_browser_id(
        "browser-123e4567-e89b-42d3-0456-426614174000"
    ));
    assert!(!typecrate_harness::tools::surface::is_browser_id(
        "browser-123e4567-e89b-12d3-a456-426614174000"
    ));
}

#[tokio::test]
async fn dispatch_captures_model_owner_and_leaves_manual_owner_empty() {
    let launcher = Arc::new(StubLauncher::default());
    let browsers = Arc::new(BrowserHostMap::with_seams(
        Arc::new(StubEngine::new(None, None, true)),
        HostLauncher::stub(launcher),
        posture(),
        8,
    ));
    let canvas = canvas_options();
    let canvases = Arc::new(CanvasHostMap::with_seams(
        None,
        CanvasBounds::from_options(&canvas),
        canvas.browser_options(),
    ));
    let browser_runtime = ToolRegistry::with_browser_hosts(
        Options {
            browser: Some(canvas.browser_options()),
            canvas: None,
            ..Options::default()
        },
        Some(Arc::clone(&browsers)),
    );
    let canvas_runtime = ToolRegistry::with_canvas_hosts(
        Options {
            browser: None,
            canvas: Some(canvas.clone()),
            ..Options::default()
        },
        Some(Arc::clone(&canvases)),
    );

    let browser_outcome = browser_runtime
        .execute(context(
            "browser",
            json!({ "action": "start" }),
            ToolCallOrigin::Model,
            "thread-a",
            "call-a",
            "run-a",
        ))
        .await;
    assert!(browser_outcome.ok, "{:?}", browser_outcome.error);
    let browser_start: Value =
        serde_json::from_str(&browser_outcome.content).expect("browser receipt");
    let browser_id = browser_start["id"].as_str().expect("browser id").to_owned();

    // The screenshot door uses the same prefix-aware UUID grammar as the browser family.
    let mut screenshot_ctx = context(
        "screenshot",
        json!({ "browserId": browser_id.clone(), "delayMs": 0 }),
        ToolCallOrigin::Model,
        "thread-a",
        "call-shot",
        "run-a",
    );
    screenshot_ctx.browser = Some(browsers.for_session("session-a") as Arc<dyn BrowserHost>);
    let screenshot = browser_runtime.execute(screenshot_ctx).await;
    assert!(screenshot.ok, "{:?}", screenshot.error);
    assert_eq!(screenshot.attachments.len(), 1);

    let canvas_outcome = canvas_runtime
        .execute(context(
            "canvas",
            json!({ "action": "start" }),
            ToolCallOrigin::Model,
            "thread-a",
            "call-a",
            "run-a",
        ))
        .await;
    assert!(canvas_outcome.ok, "{:?}", canvas_outcome.error);
    let canvas_start: Value =
        serde_json::from_str(&canvas_outcome.content).expect("canvas receipt");
    let canvas_id = canvas_start["id"].as_str().expect("canvas id").to_owned();

    let drawn = canvas_runtime
        .execute(context(
            "userDraw",
            json!({
                "surfaceId": canvas_id.clone(),
                "ops": [{ "type": "line", "x1": 0, "y1": 0, "x2": 1, "y2": 1 }]
            }),
            ToolCallOrigin::Model,
            "thread-b",
            "call-draw",
            "run-b",
        ))
        .await;
    assert!(drawn.ok, "{:?}", drawn.error);
    let drawn_receipt: Value = serde_json::from_str(&drawn.content).expect("draw receipt");
    assert_eq!(drawn_receipt["revision"], json!(1));

    let browser_rows = browsers.for_session("session-a").registry().list().await;
    assert_eq!(browser_rows.len(), 1);
    assert_eq!(browser_rows[0].id, browser_id);
    assert_eq!(browser_rows[0].owner, owner("thread-a", "call-a", "run-a"));
    let canvas_rows = canvases.for_session("session-a").list();
    assert_eq!(canvas_rows.len(), 1);
    assert_eq!(canvas_rows[0].id, canvas_id);
    assert_eq!(canvas_rows[0].owner, owner("thread-a", "call-a", "run-a"));

    let manual_browser = browser_runtime
        .execute(context(
            "browser",
            json!({ "action": "start" }),
            ToolCallOrigin::Manual,
            "",
            "manual-call",
            "",
        ))
        .await;
    assert!(manual_browser.ok, "{:?}", manual_browser.error);
    let manual_canvas = canvas_runtime
        .execute(context(
            "canvas",
            json!({ "action": "start" }),
            ToolCallOrigin::Manual,
            "",
            "manual-call",
            "",
        ))
        .await;
    assert!(manual_canvas.ok, "{:?}", manual_canvas.error);

    let browser_rows = browsers.for_session("session-a").registry().list().await;
    assert_eq!(browser_rows.len(), 2);
    assert_eq!(browser_rows[1].owner, InstanceOwner::default());
    let canvas_rows = canvases.for_session("session-a").list();
    assert_eq!(canvas_rows.len(), 2);
    assert_eq!(canvas_rows[1].owner, InstanceOwner::default());
}

#[tokio::test]
async fn host_disposal_closes_only_the_requested_threads() {
    let launcher = Arc::new(StubLauncher::default());
    let browsers = BrowserRegistry::new(Arc::clone(&launcher), posture(), 8);
    let first = start_browser(&browsers, owner("thread-a", "call-a", "run-a")).await;
    let second = start_browser(&browsers, owner("thread-b", "call-b", "run-b")).await;
    let manual = start_browser(&browsers, InstanceOwner::default()).await;

    let canvas_options = canvas_options();
    let canvases = CanvasRegistry::new(
        CanvasBounds::from_options(&canvas_options),
        None,
        canvas_options.browser_options(),
    );
    let canvas_first = start_canvas(&canvases, owner("thread-a", "call-a", "run-a"));
    let canvas_second = start_canvas(&canvases, owner("thread-b", "call-b", "run-b"));
    let canvas_manual = start_canvas(&canvases, InstanceOwner::default());

    let selected = HashSet::from(["thread-a".to_owned()]);
    assert_eq!(browsers.dispose_thread_ids(&selected).await, vec![first.id]);
    assert_eq!(
        canvases.dispose_thread_ids(&selected).await,
        vec![canvas_first]
    );

    let browser_ids: Vec<String> = browsers
        .list()
        .await
        .into_iter()
        .map(|row| row.id)
        .collect();
    assert_eq!(browser_ids, vec![second.id, manual.id]);
    let canvas_ids: Vec<String> = canvases.list().into_iter().map(|row| row.id).collect();
    assert_eq!(canvas_ids, vec![canvas_second, canvas_manual]);
}

#[tokio::test]
async fn rest_delete_awaits_family_background_disposal_and_preserves_siblings() {
    let root = Root::new("rest-thread-background-delete");
    let server = TestServer::start(&root).await;
    let (browsers, canvases) = install_hosts(&root);
    let session = create_session(&server).await;
    install_session_hosts(&browsers, &canvases, &session);
    let runtime = runtime::runtime_for(&root.path).expect("the isolated runtime");
    let store = runtime.store.as_ref();

    let parent = create_thread(store, &session, None).await;
    let child = create_thread(store, &session, Some(&parent)).await;
    let sibling = create_thread(store, &session, None).await;
    {
        let mut inner = store.lock();
        seed_branch(
            inner.session_mut(&session).expect("the session"),
            "branch-1",
            &parent,
        );
    }

    let browser_registry = browsers.for_session(&session).registry().clone();
    let canvas_registry = canvases.for_session(&session);
    let parent_browser = start_browser(
        &browser_registry,
        owner(&parent, "call-parent", "run-parent"),
    )
    .await;
    let child_browser =
        start_browser(&browser_registry, owner(&child, "call-child", "run-child")).await;
    let branch_browser = start_browser(
        &browser_registry,
        owner("branch-1", "call-branch", "run-branch"),
    )
    .await;
    let sibling_browser = start_browser(
        &browser_registry,
        owner(&sibling, "call-sibling", "run-sibling"),
    )
    .await;
    let manual_browser = start_browser(&browser_registry, InstanceOwner::default()).await;
    let parent_canvas = start_canvas(
        &canvas_registry,
        owner(&parent, "call-parent", "run-parent"),
    );
    let child_canvas = start_canvas(&canvas_registry, owner(&child, "call-child", "run-child"));
    let branch_canvas = start_canvas(
        &canvas_registry,
        owner("branch-1", "call-branch", "run-branch"),
    );
    let sibling_canvas = start_canvas(
        &canvas_registry,
        owner(&sibling, "call-sibling", "run-sibling"),
    );
    let manual_canvas = start_canvas(&canvas_registry, InstanceOwner::default());

    // Settlement and stop are not deletion: the sibling's owned entries must survive both.
    submit_stop_and_settle(&server, store, &session, &sibling).await;
    assert!(browser_registry.session(&sibling_browser.id).is_some());
    assert!(
        canvas_registry
            .list()
            .iter()
            .any(|row| row.id == sibling_canvas)
    );

    let deleted = delete(
        &server,
        &format!("/v1/harness/sessions/{session}/threads/{parent}"),
    )
    .await;
    assert_eq!(deleted.status, StatusCode::OK, "{}", deleted.body);

    // REST delete has awaited browser and canvas close before answering. The target, descendant,
    // and branch entries are gone; the sibling and manual entries remain in their original order.
    for id in [&parent_browser.id, &child_browser.id, &branch_browser.id] {
        assert!(browser_registry.session(id).is_none(), "{id} was disposed");
    }
    assert!(browser_registry.session(&sibling_browser.id).is_some());
    assert!(browser_registry.session(&manual_browser.id).is_some());
    assert_eq!(
        browser_registry
            .list()
            .await
            .into_iter()
            .map(|row| row.id)
            .collect::<Vec<_>>(),
        vec![sibling_browser.id.clone(), manual_browser.id.clone()]
    );
    assert_eq!(
        canvas_registry
            .list()
            .into_iter()
            .map(|row| row.id)
            .collect::<Vec<_>>(),
        vec![sibling_canvas.clone(), manual_canvas.clone()]
    );
    assert!(
        !canvas_registry
            .list()
            .iter()
            .any(|row| row.id == parent_canvas)
    );
    assert!(
        !canvas_registry
            .list()
            .iter()
            .any(|row| row.id == child_canvas)
    );
    assert!(
        !canvas_registry
            .list()
            .iter()
            .any(|row| row.id == branch_canvas)
    );

    // A legacy row-less orphan still closes entries owned by its id. The completed turn keeps the
    // orphan deletable after the row has been hard-detached by the old implementation.
    let orphan = create_thread(store, &session, None).await;
    let orphan_browser = start_browser(
        &browser_registry,
        owner(&orphan, "call-orphan", "run-orphan"),
    )
    .await;
    let orphan_canvas = start_canvas(
        &canvas_registry,
        owner(&orphan, "call-orphan", "run-orphan"),
    );
    submit_stop_and_settle(&server, store, &session, &orphan).await;
    {
        let mut inner = store.lock();
        inner
            .session_mut(&session)
            .expect("the session")
            .detach_thread(&orphan);
    }
    let deleted_orphan = delete(
        &server,
        &format!("/v1/harness/sessions/{session}/threads/{orphan}"),
    )
    .await;
    assert_eq!(
        deleted_orphan.status,
        StatusCode::OK,
        "{}",
        deleted_orphan.body
    );
    assert!(browser_registry.session(&orphan_browser.id).is_none());
    assert!(
        !canvas_registry
            .list()
            .iter()
            .any(|row| row.id == orphan_canvas)
    );
    assert!(browser_registry.session(&sibling_browser.id).is_some());
    assert!(browser_registry.session(&manual_browser.id).is_some());

    server.stop().await;
}

#[tokio::test]
async fn model_thread_delete_schedules_family_background_disposal() {
    let root = Root::new("model-thread-background-delete");
    let server = TestServer::start(&root).await;
    let (browsers, canvases) = install_hosts(&root);
    let session = create_session(&server).await;
    install_session_hosts(&browsers, &canvases, &session);
    let runtime = runtime::runtime_for(&root.path).expect("the isolated runtime");
    let store = runtime.store.as_ref();

    let parent = create_thread(store, &session, None).await;
    let child = create_thread(store, &session, Some(&parent)).await;
    let sibling = create_thread(store, &session, None).await;
    {
        let mut inner = store.lock();
        seed_branch(
            inner.session_mut(&session).expect("the session"),
            "branch-1",
            &parent,
        );
    }

    let browser_registry = browsers.for_session(&session).registry().clone();
    let canvas_registry = canvases.for_session(&session);
    let parent_browser = start_browser(
        &browser_registry,
        owner(&parent, "call-parent", "run-parent"),
    )
    .await;
    let child_browser =
        start_browser(&browser_registry, owner(&child, "call-child", "run-child")).await;
    let branch_browser = start_browser(
        &browser_registry,
        owner("branch-1", "call-branch", "run-branch"),
    )
    .await;
    let sibling_browser = start_browser(
        &browser_registry,
        owner(&sibling, "call-sibling", "run-sibling"),
    )
    .await;
    let manual_browser = start_browser(&browser_registry, InstanceOwner::default()).await;
    let parent_canvas = start_canvas(
        &canvas_registry,
        owner(&parent, "call-parent", "run-parent"),
    );
    let child_canvas = start_canvas(&canvas_registry, owner(&child, "call-child", "run-child"));
    let branch_canvas = start_canvas(
        &canvas_registry,
        owner("branch-1", "call-branch", "run-branch"),
    );
    let sibling_canvas = start_canvas(
        &canvas_registry,
        owner(&sibling, "call-sibling", "run-sibling"),
    );
    let manual_canvas = start_canvas(&canvas_registry, InstanceOwner::default());

    let receipt = store
        .thread_delete(&session, "", &parent, None)
        .expect("the synchronous model delete succeeds");
    assert_eq!(receipt["deleted"], json!(parent));
    assert_eq!(receipt["removedBranchIds"], json!(["branch-1"]));

    // The model port is synchronous: its cleanup is scheduled after the durable save. Poll the
    // registries until that detached task has finished, rather than assuming a sync return means
    // the browser close has already completed.
    let mut browser_rows = browser_registry.list().await;
    let mut canvas_rows = canvas_registry.list();
    for _ in 0..400 {
        if browser_rows.len() == 2 && canvas_rows.len() == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
        browser_rows = browser_registry.list().await;
        canvas_rows = canvas_registry.list();
    }
    assert_eq!(
        browser_rows
            .into_iter()
            .map(|row| row.id)
            .collect::<Vec<_>>(),
        vec![sibling_browser.id.clone(), manual_browser.id.clone()]
    );
    assert_eq!(
        canvas_rows
            .into_iter()
            .map(|row| row.id)
            .collect::<Vec<_>>(),
        vec![sibling_canvas.clone(), manual_canvas.clone()]
    );
    assert!(browser_registry.session(&parent_browser.id).is_none());
    assert!(browser_registry.session(&child_browser.id).is_none());
    assert!(browser_registry.session(&branch_browser.id).is_none());
    assert!(
        !canvas_registry
            .list()
            .iter()
            .any(|row| row.id == parent_canvas)
    );
    assert!(
        !canvas_registry
            .list()
            .iter()
            .any(|row| row.id == child_canvas)
    );
    assert!(
        !canvas_registry
            .list()
            .iter()
            .any(|row| row.id == branch_canvas)
    );

    // The host form of the same synchronous model door also retires a legacy row-less orphan and
    // schedules disposal for its ownership id even though no roster row remains.
    let orphan = create_thread(store, &session, None).await;
    let orphan_browser = start_browser(
        &browser_registry,
        owner(&orphan, "call-orphan", "run-orphan"),
    )
    .await;
    let orphan_canvas = start_canvas(
        &canvas_registry,
        owner(&orphan, "call-orphan", "run-orphan"),
    );
    submit_stop_and_settle(&server, store, &session, &orphan).await;
    {
        let mut inner = store.lock();
        inner
            .session_mut(&session)
            .expect("the session")
            .detach_thread(&orphan);
    }
    store
        .thread_delete(&session, "", &orphan, None)
        .expect("the model door retires the row-less orphan");
    for _ in 0..400 {
        if browser_registry.session(&orphan_browser.id).is_none()
            && !canvas_registry
                .list()
                .iter()
                .any(|row| row.id == orphan_canvas)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(browser_registry.session(&orphan_browser.id).is_none());
    assert!(
        !canvas_registry
            .list()
            .iter()
            .any(|row| row.id == orphan_canvas)
    );
    assert!(browser_registry.session(&sibling_browser.id).is_some());
    assert!(browser_registry.session(&manual_browser.id).is_some());

    server.stop().await;
}

#[tokio::test]
async fn model_delete_retires_descendant_only_orphan_family() {
    let root = Root::new("model-descendant-only-orphan");
    let server = TestServer::start(&root).await;
    let (browsers, canvases) = install_hosts(&root);
    let session = create_session(&server).await;
    install_session_hosts(&browsers, &canvases, &session);
    let runtime = runtime::runtime_for(&root.path).expect("the isolated runtime");
    let store = runtime.store.as_ref();

    let parent = create_thread(store, &session, None).await;
    let child = create_thread(store, &session, Some(&parent)).await;
    let browser_registry = browsers.for_session(&session).registry().clone();
    let canvas_registry = canvases.for_session(&session);
    let parent_browser = start_browser(
        &browser_registry,
        owner(&parent, "call-orphan-parent", "run-orphan-parent"),
    )
    .await;
    let child_browser = start_browser(
        &browser_registry,
        owner(&child, "call-orphan-child", "run-orphan-child"),
    )
    .await;
    let parent_canvas = start_canvas(
        &canvas_registry,
        owner(&parent, "call-orphan-parent", "run-orphan-parent"),
    );
    let child_canvas = start_canvas(
        &canvas_registry,
        owner(&child, "call-orphan-child", "run-orphan-child"),
    );

    // Only the child has a turn. Detaching the parent reproduces the legacy row-less family that
    // the model door previously refused because its root had no directly addressed turn.
    let child_turn = submit_stop_and_settle(&server, store, &session, &child).await;
    {
        let mut inner = store.lock();
        inner
            .session_mut(&session)
            .expect("the session")
            .detach_thread(&parent);
    }

    let receipt = store
        .thread_delete(&session, "", &parent, None)
        .expect("the model door retires the descendant-only orphan family");
    assert_eq!(receipt["deleted"], json!(parent));
    assert_eq!(
        receipt["removedThreadIds"],
        json!([parent.clone(), child.clone()])
    );

    for _ in 0..400 {
        if browser_registry.session(&parent_browser.id).is_none()
            && browser_registry.session(&child_browser.id).is_none()
            && !canvas_registry
                .list()
                .iter()
                .any(|row| row.id == parent_canvas)
            && !canvas_registry
                .list()
                .iter()
                .any(|row| row.id == child_canvas)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(browser_registry.session(&parent_browser.id).is_none());
    assert!(browser_registry.session(&child_browser.id).is_none());
    assert!(
        !canvas_registry
            .list()
            .iter()
            .any(|row| row.id == parent_canvas)
    );
    assert!(
        !canvas_registry
            .list()
            .iter()
            .any(|row| row.id == child_canvas)
    );

    {
        let inner = store.lock();
        let state = inner.session(&session).expect("the session");
        assert!(!state.threads.contains_key(&parent));
        assert_eq!(
            state.threads.get(&child).expect("the child row").inactive,
            Some(true)
        );
        assert_eq!(
            state.record.extra.get("inactiveThreads"),
            Some(&json!([parent.clone(), child.clone()]))
        );
        assert!(state.turn(&child_turn).is_some());
    }

    server.stop().await;
    runtime::evict_runtime(&root.path);
    let restarted = TestServer::start(&root).await;
    let restored = get(&restarted, &format!("/v1/harness/sessions/{session}")).await;
    assert_eq!(
        restored.body["session"]["inactive_thread_ids"],
        json!([parent.clone(), child.clone()]),
        "the model delete ledger survives restore"
    );
    let retained_turn = get(
        &restarted,
        &format!("/v1/harness/sessions/{session}/turns/{child_turn}"),
    )
    .await;
    assert_eq!(retained_turn.status, StatusCode::OK);
    assert_eq!(retained_turn.body["turn"]["status"], json!("cancelled"));
    let roster = get(
        &restarted,
        &format!("/v1/harness/sessions/{session}/threads"),
    )
    .await;
    assert_eq!(roster.body["items"], json!([]));
    restarted.stop().await;
}
