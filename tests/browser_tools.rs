//! W4 pins: the three browser-family doors (`browser`, `userClick`, `userType`) against
//! stub-backed registries, the engine extension the wave landed (the per-id session
//! accessor + the interaction verbs), and the W3 `browserId` gap closed end-to-end through
//! the production screenshot door over a registry-backed host.
//!
//! WHAT THIS FILE PINS
//! -------------------
//!   * the `browser` action tables: every acceptance/rejection pair (the `maxBytes`
//!     body-defense sentence, the `id`-on-start refusal, the viewport-on-navigate refusal,
//!     the unknown-id kill failure, the killAll parallel report, the `blockedNavigation`
//!     surfacing);
//!   * `userClick`/`userType`: the happy paths (post-click/post-type reports, empty-text
//!     focus-only, pressEnter), the reshaped failure sentences (strict-mode N-elements,
//!     timeout naming the EFFECTIVE ceiling, generic detail), and the five refusal
//!     families with their exact wordings (canvas/game/shape/both-ids/no-router);
//!   * the registration flip's CALLABLE half: the unconfigured dispatch refusals and the
//!     schema-gate rejections;
//!   * the engine extension: `BrowserRegistry::session` hands the live instance page over
//!     as a `BrowserSession`, and the screenshot `browserId` arm completes over a
//!     registry-backed host (the production door function, unmodified);
//!   * W4b: the PER-SESSION registry map (`BrowserHostMap`) — the build_runtime-shaped
//!     production wiring starts in one session and captures by `browserId`, each session
//!     mints its own `browser-1` and ids never cross, kill is per-session, the cap is
//!     per-session, a session-less call reaches the deployment-global bucket, and disposal
//!     kills the session's instances with the next use re-minting `browser-1`.
//!
//! Network-free by construction: the gate posture names the test hosts / runs resolver-less,
//! and every launcher and session is the stub.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use futures_util::future::{BoxFuture, FutureExt as _, ready};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use typecrate_harness::config::BrowserOptions;
use typecrate_harness::ports::{BrowserHost, ToolCallOrigin, ToolExecCtx, ToolPolicy, ToolRuntime};
use typecrate_harness::tools::browser::gate::GatePosture;
use typecrate_harness::tools::browser::instances::{
    BrowserRegistry, InstanceRequest, InstanceSummary,
};
use typecrate_harness::tools::browser::stub::{StubEngine, StubHandle, StubLauncher};
use typecrate_harness::tools::browser::{
    BrowserHostMap, BrowserSession, DialogPolicy, DialogRecord, EngineError, HostLauncher,
    MouseButton, NavigationState, OpenRequest, OperationEvents,
};
use typecrate_harness::tools::surface::SurfaceRouter;
use typecrate_harness::tools::{
    InstanceOwner, Options, ToolRegistry, browser_tool, catalogue, user_click, user_type,
};

// ---------------------------------------------------------------------------
// Fixtures
// ---------------------------------------------------------------------------

/// The deployment posture the tests run under: browser ON, the test host allowlisted, the
/// byte knobs at their defaults.
fn browser_options(max_bytes: u64) -> BrowserOptions {
    BrowserOptions {
        executable: None,
        endpoint: None,
        headless: true,
        no_sandbox: false,
        allow_private_hosts: false,
        allowed_hosts: vec!["example.com".to_owned()],
        max_bytes,
        max_tiles: 4,
        timeout_ms: 30_000,
        max_concurrency: 2,
        max_instances: 4,
    }
}

fn registry(browser: Option<BrowserOptions>) -> Arc<ToolRegistry> {
    ToolRegistry::with_options(Options {
        web_keys: Default::default(),
        fetch_enabled: true,
        browser,
        ..Options::default()
    })
}

/// The gate posture the stub registries run with: resolver-less (the resolved-address
/// check fails open, exactly as `tests/browser_engine.rs` runs) with the test host listed.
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

/// The most recent stub handle (the test's window into the scripted instance).
fn last_handle(launcher: &StubLauncher) -> Arc<StubHandle> {
    Arc::clone(
        &launcher
            .last_handle
            .lock()
            .expect("handle")
            .clone()
            .expect("a handle"),
    )
}

async fn start_one<L: typecrate_harness::tools::browser::InstanceLauncher>(
    registry: &BrowserRegistry<L>,
) -> String {
    registry
        .start(InstanceRequest::default())
        .await
        .expect("must start")
        .id
}

/// One door call with a fresh, uncancelled token.
async fn token() -> CancellationToken {
    CancellationToken::new()
}

/// One disposable fixture directory under the repo-root `Temp/` (the crate's scratch rule).
struct Fixture {
    directory: PathBuf,
}

impl Fixture {
    fn new(name: &str) -> Self {
        static COUNTER: AtomicUsize = AtomicUsize::new(0);

        let sequence = COUNTER.fetch_add(1, Ordering::Relaxed);
        let directory = typecrate_harness::package_root::repo_root()
            .join("Temp")
            .join("typecrate-harness")
            .join("w4")
            .join(format!(
                "{:0>9}-{:0>4}-{name}",
                std::process::id(),
                sequence
            ));

        let _ = std::fs::remove_dir_all(&directory);
        std::fs::create_dir_all(&directory).expect("a fixture directory is creatable");

        Self { directory }
    }

    /// Writes one file, creating parent directories, and returns its path.
    fn write(&self, relative: &str, content: &str) -> PathBuf {
        let path = self.directory.join(relative);

        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).expect("a parent directory is creatable");
        }

        std::fs::write(&path, content).expect("a fixture file is writable");

        path
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

/// One call through the REAL dispatch, with the given host wired into the context (the
/// W3 gap test's production wiring) and the fixed `session-1` identity.
async fn dispatch_call(
    runtime: &ToolRegistry,
    name: &str,
    host: Option<Arc<dyn BrowserHost>>,
    arguments: Value,
    cwd: &Path,
) -> typecrate_harness::ports::ToolExecOutcome {
    dispatch_call_in(runtime, Some("session-1"), host, name, arguments, cwd).await
}

/// The same call with the CALLING session named (`None` is the session-less global door):
/// W4b's per-session registry resolution reads `session_id` off the context.
async fn dispatch_call_in(
    runtime: &ToolRegistry,
    session_id: Option<&str>,
    host: Option<Arc<dyn BrowserHost>>,
    name: &str,
    arguments: Value,
    cwd: &Path,
) -> typecrate_harness::ports::ToolExecOutcome {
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
            session_id: session_id.map(str::to_owned),
            cwd: cwd.to_path_buf(),
            signal: CancellationToken::new(),
            policy: ToolPolicy::default(),
            // The MANUAL door: the launch gate is not this file's subject.
            origin: ToolCallOrigin::Manual,
            action_host: None,
            task_host: None,
            browser: host,
            ledger: None,
            discovery: None,
            delegation: None,
            run_scope: String::new(),
        })
        .await
}

/// THE W4b MAP OVER STUB SEAMS: the deployment-global pool is a `StubEngine`, every
/// per-session registry launches through the one stub launcher.
fn stub_map_with(launcher: Arc<StubLauncher>, max_instances: usize) -> Arc<BrowserHostMap> {
    Arc::new(BrowserHostMap::with_seams_legacy(
        Arc::new(StubEngine::new(None, None, true)),
        HostLauncher::stub(launcher),
        offline_posture(),
        max_instances,
    ))
}

fn stub_map(max_instances: usize) -> Arc<BrowserHostMap> {
    stub_map_with(Arc::new(StubLauncher::default()), max_instances)
}

/// THE BUILD_RUNTIME-SHAPED WIRING (W4b's acceptance shape): the same construction the
/// runtime build runs — a `ToolRegistry` over `Options.browser` plus the map the store
/// receives — with the launcher/engine seams scripted.
fn stub_runtime(map: Arc<BrowserHostMap>) -> Arc<ToolRegistry> {
    ToolRegistry::with_browser_hosts(
        Options {
            web_keys: Default::default(),
            fetch_enabled: true,
            browser: Some(browser_options(0)),
            ..Options::default()
        },
        Some(map),
    )
}

// ---------------------------------------------------------------------------
// The `browser` action tables
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_start_table_accepts_the_documented_shapes() {
    let (launcher, registry) = stub_registry();

    // Zero sources: the documented `about:blank` start.
    let value = browser_tool::run(
        &registry,
        &json!({ "action": "start" }),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("must start");

    assert_eq!(
        value,
        json!({ "id": "browser-1", "url": "about:blank", "title": "" })
    );

    let spec = launcher
        .last_spec
        .lock()
        .expect("spec")
        .clone()
        .expect("a spec");
    assert_eq!(spec.url, None);
    assert_eq!(spec.timeout_ms, 30_000);

    // One url source, a viewport, and an explicit timeout: all ride to the launcher.
    let value = browser_tool::run(
        &registry,
        &json!({
            "action": "start",
            "url": "http://example.com/page",
            "viewport": { "width": 800, "height": 600, "deviceScaleFactor": 2 },
            "timeoutMs": 5000,
        }),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("must start");

    assert_eq!(value["id"], json!("browser-2"));

    let spec = launcher
        .last_spec
        .lock()
        .expect("spec")
        .clone()
        .expect("a spec");
    assert_eq!(spec.url.as_deref(), Some("http://example.com/page"));
    assert_eq!(spec.viewport.width, 800);
    assert_eq!(spec.viewport.height, 600);
    assert_eq!(spec.viewport.device_scale_factor, 2.0);
    assert_eq!(spec.timeout_ms, 5000);
}

#[tokio::test]
async fn the_start_table_refuses_with_the_ts_sentences() {
    let (_launcher, registry) = stub_registry();
    let fixture = Fixture::new("start-table");
    let cwd = fixture.directory.clone();

    let cases: [(Value, &str); 11] = [
        (
            json!({ "action": "start", "id": "browser-1" }),
            "browser action \"start\" issues its own id; \"id\" names an instance to \"navigate\", \"kill\", `userClick`, or `userType`.",
        ),
        (
            json!({ "action": "start", "maxBytes": 100 }),
            "browser \"maxBytes\" belongs to `screenshot`; an action \"start\" returns an id, not an image.",
        ),
        (
            json!({ "action": "start", "url": "http://example.com/a", "html": "<p>p</p>" }),
            "browser action \"start\" accepts only one page source: pass at most one of \"url\", \"html\", or \"file\".",
        ),
        (
            json!({ "action": "start", "baseUrl": "https://example.com/" }),
            "browser \"baseUrl\" is only accepted with \"html\"; a url or file is already its own base.",
        ),
        (
            json!({ "action": "start", "html": "" }),
            "browser \"html\" must be a non-empty HTML string.",
        ),
        (
            json!({ "action": "start", "html": "<p>p</p>", "baseUrl": "not-a-url" }),
            "browser \"baseUrl\" must be an absolute http(s) URL without credentials.",
        ),
        (
            json!({ "action": "start", "url": "  " }),
            "browser \"url\" must be a non-empty http(s) URL.",
        ),
        (
            json!({ "action": "start", "timeoutMs": 500 }),
            "browser \"timeoutMs\" must be between 1000 and 120000; received 500.",
        ),
        (
            json!({ "action": "start", "timeoutMs": "3000" }),
            "browser \"timeoutMs\" must be a number between 1000 and 120000.",
        ),
        (
            json!({ "action": "start", "viewport": 800 }),
            "browser \"viewport\" must be an object with \"width\", \"height\", and optional \"deviceScaleFactor\".",
        ),
        (
            json!({ "action": "start", "file": "page.txt" }),
            "browser \"file\" must end in .html, .htm, .xhtml, or .svg.",
        ),
    ];

    for (arguments, sentence) in cases {
        let error = browser_tool::run(&registry, &arguments, &cwd, &token().await)
            .await
            .expect_err("must refuse");

        assert_eq!(error, sentence, "for {arguments}");
    }

    // The NUL refusal precedes the extension policy (TS `readLocalFileSource`'s order).
    let error = browser_tool::run(
        &registry,
        &json!({ "action": "start", "file": "page\0.html" }),
        &cwd,
        &token().await,
    )
    .await
    .expect_err("must refuse");

    assert_eq!(error, "browser \"file\" must not contain a NUL character.");

    // No case above launched anything: every refusal is argument-level.
    assert_eq!(_launcher.launches.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn the_start_table_renders_local_sources() {
    let (launcher, registry) = stub_registry();
    let fixture = Fixture::new("start-local");
    let page = fixture.write("page.html", "<html><body><p>p</p></body></html>");

    // html: the engine injects on a fresh page (the stub answers `about:blank`).
    let value = browser_tool::run(
        &registry,
        &json!({ "action": "start", "html": "<p>p</p>", "baseUrl": "https://example.com/" }),
        &fixture.directory,
        &token().await,
    )
    .await
    .expect("must start");

    assert_eq!(value["id"], json!("browser-1"));
    assert_eq!(value["url"], json!("about:blank"));

    // file: cwd-relative resolution; the stub's url is the `file://` spelling.
    let value = browser_tool::run(
        &registry,
        &json!({ "action": "start", "file": "page.html" }),
        &fixture.directory,
        &token().await,
    )
    .await
    .expect("must start");

    assert_eq!(value["id"], json!("browser-2"));
    assert_eq!(value["url"], json!(format!("file://{}", page.display())));
    assert_eq!(launcher.launches.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn the_navigate_table_moves_the_instance_and_refuses_the_rest() {
    let (_launcher, registry) = stub_registry();

    start_one(&registry).await;

    // The happy move: the stub handle's url follows the navigation.
    let value = browser_tool::run(
        &registry,
        &json!({ "action": "navigate", "id": "browser-1", "url": "http://example.com/b" }),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("must navigate");

    assert_eq!(
        value,
        json!({ "id": "browser-1", "url": "http://example.com/b", "title": "" })
    );

    // The refusals, in the TS order: id shape first, then the source count, then the
    // start-only arguments.
    let cases: [(Value, &str); 6] = [
        (
            json!({ "action": "navigate", "url": "http://example.com/b" }),
            "browser \"id\" needs an instance id like \"browser-<uuid>\"; the browser tool's action \"list\" reports the live ids.",
        ),
        (
            json!({ "action": "navigate", "id": "browser-x", "url": "http://example.com/b" }),
            "browser \"id\" must be an instance id this harness issued, like \"browser-<uuid>\"; the browser tool's action \"list\" reports the live ids.",
        ),
        (
            json!({ "action": "navigate", "id": "browser-1" }),
            "browser action \"navigate\" needs exactly one page source: pass one of \"url\", \"html\", or \"file\".",
        ),
        (
            json!({ "action": "navigate", "id": "browser-1", "url": "http://example.com/b", "html": "<p>p</p>" }),
            "browser action \"navigate\" accepts only one page source: pass one of \"url\", \"html\", or \"file\".",
        ),
        (
            json!({ "action": "navigate", "id": "browser-1", "url": "http://example.com/b", "viewport": { "width": 800, "height": 600 } }),
            "browser \"viewport\" belongs to action \"start\"; action \"navigate\" keeps the viewport the instance opened with.",
        ),
        (
            json!({ "action": "navigate", "id": "browser-9", "url": "http://example.com/b" }),
            "browser has no live instance \"browser-9\"; action \"start\" opens one, action \"list\" reports the live ids.",
        ),
    ];

    for (arguments, sentence) in cases {
        let error = browser_tool::run(&registry, &arguments, Path::new("."), &token().await)
            .await
            .expect_err("must refuse");

        assert_eq!(error, sentence, "for {arguments}");
    }

    // The cancelled navigate: the sentence names the instance.
    let cancelled = CancellationToken::new();
    cancelled.cancel();

    let error = browser_tool::run(
        &registry,
        &json!({ "action": "navigate", "id": "browser-1", "url": "http://example.com/b" }),
        Path::new("."),
        &cancelled,
    )
    .await
    .expect_err("must cancel");

    assert_eq!(error, "browser navigate in browser-1 was cancelled.");

    // The cancelled start.
    let error = browser_tool::run(
        &registry,
        &json!({ "action": "start" }),
        Path::new("."),
        &cancelled,
    )
    .await
    .expect_err("must cancel");

    assert_eq!(error, "browser start was cancelled.");
}

#[tokio::test]
async fn file_urls_and_file_sources_navigate_through_the_local_source() {
    let (launcher, registry) = stub_registry();
    let fixture = Fixture::new("d11-local-navigation");
    let first = fixture.write("page one.html", "<p>one</p>");
    let second = fixture.write("page two.html", "<p>two</p>");

    // A percent-encoded file URL is normalized to File, not sent through the HTTP URL gate.
    let first_url = typecrate_harness::tools::browser::capture::file_url_of(&first);
    let started = browser_tool::run(
        &registry,
        &json!({ "action": "start", "url": first_url }),
        &fixture.directory,
        &token().await,
    )
    .await
    .expect("the first local file URL");

    assert_eq!(started["id"], json!("browser-1"));
    assert_eq!(started["url"], json!(format!("file://{}", first.display())));
    assert_eq!(
        launcher
            .last_spec
            .lock()
            .expect("spec")
            .clone()
            .expect("launch")
            .url,
        None
    );

    // localhost is the local file-URL authority; the second page retains the same File path.
    let second_url = typecrate_harness::tools::browser::capture::file_url_of(&second).replacen(
        "file:///",
        "file://localhost/",
        1,
    );
    let navigated = browser_tool::run(
        &registry,
        &json!({ "action": "navigate", "id": "browser-1", "url": second_url }),
        &fixture.directory,
        &token().await,
    )
    .await
    .expect("the second local file URL");

    assert_eq!(
        navigated["url"],
        json!(format!("file://{}", second.display()))
    );
    assert_eq!(last_handle(&launcher).navigations.load(Ordering::SeqCst), 2);

    // The existing file argument remains a regression path alongside the URL spelling.
    let third = fixture.write("page3.html", "<p>three</p>");
    let navigated = browser_tool::run(
        &registry,
        &json!({ "action": "navigate", "id": "browser-1", "file": "page3.html" }),
        &fixture.directory,
        &token().await,
    )
    .await
    .expect("the explicit local file");

    assert_eq!(
        navigated["url"],
        json!(format!("file://{}", third.display()))
    );
    assert_eq!(last_handle(&launcher).navigations.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn local_file_url_compatibility_preserves_http_credential_rejection() {
    let (_launcher, registry) = stub_registry();
    start_one(&registry).await;

    for url in [
        "https://user:pass@example.com/page".to_owned(),
        "file://localhost/tmp/page.html?download=1".to_owned(),
        "file://remote/tmp/page.html".to_owned(),
        "file://localhost/tmp/page%ZZ.html".to_owned(),
    ] {
        let error = browser_tool::run(
            &registry,
            &json!({ "action": "navigate", "id": "browser-1", "url": url }),
            Path::new("."),
            &token().await,
        )
        .await
        .expect_err("the URL must be refused");

        assert_eq!(
            error,
            "browser \"url\" must be an absolute http(s) URL without credentials."
        );
    }
}

#[tokio::test]
async fn the_list_kill_and_killall_tables_answer_their_documents() {
    let (launcher, registry) = stub_registry();

    start_one(&registry).await;
    start_one(&registry).await;

    // list: insertion order, one bounded row per instance.
    let value = browser_tool::run(
        &registry,
        &json!({ "action": "list" }),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("must list");

    assert_eq!(value["instances"].as_array().expect("rows").len(), 2);
    assert_eq!(value["instances"][0]["id"], json!("browser-1"));
    assert_eq!(value["instances"][1]["id"], json!("browser-2"));
    assert!(
        value["instances"][0]["startedAt"]
            .as_u64()
            .expect("a stamp")
            > 0
    );

    let error = browser_tool::run(
        &registry,
        &json!({ "action": "list", "id": "browser-1" }),
        Path::new("."),
        &token().await,
    )
    .await
    .expect_err("must refuse");

    assert_eq!(
        error,
        "browser action \"list\" reports every live instance and takes no other argument."
    );

    // kill: the receipt, and the UNKNOWN-ID FAILURE (not a no-op).
    let value = browser_tool::run(
        &registry,
        &json!({ "action": "kill", "id": "browser-1" }),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("must kill");

    assert_eq!(value, json!({ "id": "browser-1", "killed": true }));

    let error = browser_tool::run(
        &registry,
        &json!({ "action": "kill", "id": "browser-7" }),
        Path::new("."),
        &token().await,
    )
    .await
    .expect_err("must refuse");

    assert_eq!(
        error,
        "browser has no live instance \"browser-7\"; action \"start\" opens one, action \"list\" reports the live ids."
    );

    let error = browser_tool::run(
        &registry,
        &json!({ "action": "kill", "id": "browser-2", "url": "http://example.com/" }),
        Path::new("."),
        &token().await,
    )
    .await
    .expect_err("must refuse");

    assert_eq!(
        error,
        "browser action \"kill\" closes one instance by \"id\" and takes no other argument."
    );

    // killAll: the parallel report, in order.
    let value = browser_tool::run(
        &registry,
        &json!({ "action": "killAll" }),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("must kill all");

    assert_eq!(value, json!({ "killed": ["browser-2"] }));

    let error = browser_tool::run(
        &registry,
        &json!({ "action": "killAll", "id": "browser-1" }),
        Path::new("."),
        &token().await,
    )
    .await
    .expect_err("must refuse");

    assert_eq!(
        error,
        "browser action \"killAll\" closes every live instance and takes no other argument."
    );

    // The handles really closed (the registry drove `close`, not a bookkeeping lie): the
    // last handle is browser-2's, closed exactly once by killAll.
    assert_eq!(last_handle(&launcher).closes.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn the_blocked_navigation_rides_the_results_as_the_note() {
    let (launcher, registry) = stub_registry();

    start_one(&registry).await;

    let handle = last_handle(&launcher);
    handle.script_blocked_during("allowedHosts");

    // The navigate the gate "refused" mid-op reports the rule, wrapped in the note.
    let value = browser_tool::run(
        &registry,
        &json!({ "action": "navigate", "id": "browser-1", "url": "http://example.com/b" }),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("must navigate");

    assert_eq!(
        value["blockedNavigation"],
        json!(
            "the browser refused a request this call triggered: allowedHosts; the instance is now on the browser's error page at http://example.com/b, and its cookies, scroll position, and form state are gone."
        )
    );

    // A CLEAN op reports nothing: the mid-op script is spent, the window opens empty and
    // the field is ABSENT.
    *handle.blocked_during.lock().expect("script") = None;

    let value = browser_tool::run(
        &registry,
        &json!({ "action": "navigate", "id": "browser-1", "url": "http://example.com/c" }),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("must navigate");

    assert!(value.get("blockedNavigation").is_none());
}

// ---------------------------------------------------------------------------
// `userClick`
// ---------------------------------------------------------------------------

fn router() -> SurfaceRouter {
    SurfaceRouter::new()
}

async fn click_via(
    registry: &BrowserRegistry<StubLauncher>,
    arguments: Value,
    with_router: bool,
) -> Result<Value, String> {
    user_click::click(
        registry,
        &arguments,
        with_router.then(router).as_ref(),
        &token().await,
    )
    .await
}

#[tokio::test]
async fn the_user_click_happy_path_reports_the_post_click_facts() {
    let (launcher, registry) = stub_registry();

    start_one(&registry).await;

    // The click reports the page AFTER it (a click can navigate): the stub's url/title
    // are whatever the page holds when the verb resolves.
    let handle = last_handle(&launcher);
    *handle.url.lock().expect("url") = "http://example.com/after".to_string();
    *handle.title.lock().expect("title") = "After".to_string();

    let value = click_via(
        &registry,
        json!({ "browserId": "browser-1", "selector": " #p " }),
        true,
    )
    .await
    .expect("must click");

    assert_eq!(
        value,
        json!({ "browserId": "browser-1", "clicked": true, "url": "http://example.com/after", "title": "After" })
    );

    // The selector is TRIMMED for the verb, and the defaults are left/1.
    assert_eq!(
        handle.clicks.lock().expect("clicks").clone(),
        vec![("#p".to_string(), MouseButton::Left, 1)]
    );

    // The `surfaceId` ALIAS spelling of a browser id: the same leg, and the result still
    // reports `browserId` whichever spelling the caller used (§5.4).
    let value = click_via(
        &registry,
        json!({ "surfaceId": "browser-1", "selector": "#p" }),
        true,
    )
    .await
    .expect("must click");

    assert_eq!(value["browserId"], json!("browser-1"));
    assert_eq!(value["clicked"], json!(true));

    // The public door still maps doubleClick=true to ONE core request with click count 2;
    // Chromium owns the normal click-1/click-2/dblclick DOM sequence and zero-button releases.
    click_via(
        &registry,
        json!({ "browserId": "browser-1", "selector": "#p", "doubleClick": true }),
        true,
    )
    .await
    .expect("must click");

    // The buttons map.
    click_via(
        &registry,
        json!({ "browserId": "browser-1", "selector": "#p", "button": "right" }),
        true,
    )
    .await
    .expect("must click");
    click_via(
        &registry,
        json!({ "browserId": "browser-1", "selector": "#p", "button": "middle" }),
        true,
    )
    .await
    .expect("must click");

    // The full log in call order: the first click, the alias-spelling click, the double,
    // then the two buttons.
    assert_eq!(
        handle.clicks.lock().expect("clicks").clone(),
        vec![
            ("#p".to_string(), MouseButton::Left, 1),
            ("#p".to_string(), MouseButton::Left, 1),
            ("#p".to_string(), MouseButton::Left, 2),
            ("#p".to_string(), MouseButton::Right, 1),
            ("#p".to_string(), MouseButton::Middle, 1),
        ]
    );
}

#[tokio::test]
async fn the_user_click_reshapes_the_two_diagnostics_and_the_generic() {
    use typecrate_harness::tools::browser::InteractionFailure;

    let (launcher, registry) = stub_registry();

    start_one(&registry).await;

    let handle = last_handle(&launcher);

    // R8 — strict mode: the count from the page, quoted selector, the fix.
    handle.script_interaction_error(InteractionFailure::Multiple { count: Some(6) });

    let error = click_via(
        &registry,
        json!({ "browserId": "browser-1", "selector": "#p" }),
        true,
    )
    .await
    .expect_err("must refuse");

    assert_eq!(
        error,
        "userClick \"#p\" matched 6 elements in browser-1; use a more specific selector."
    );

    // The countless wording.
    handle.script_interaction_error(InteractionFailure::Multiple { count: None });

    let error = click_via(
        &registry,
        json!({ "browserId": "browser-1", "selector": "#p" }),
        true,
    )
    .await
    .expect_err("must refuse");

    assert_eq!(
        error,
        "userClick \"#p\" matched more than one element in browser-1; use a more specific selector."
    );

    // R7 — the deadline, naming the EFFECTIVE timeout (the default when omitted).
    handle.script_interaction_error(InteractionFailure::TimedOut {
        timeout_ms: 10_000,
        last: None,
        absent: false,
    });

    let error = click_via(
        &registry,
        json!({ "browserId": "browser-1", "selector": "#p" }),
        true,
    )
    .await
    .expect_err("must refuse");

    assert_eq!(
        error,
        "userClick timed out after 10000 ms waiting for \"#p\" in browser-1; raise \"timeoutMs\" or check the selector and the element's state."
    );

    // A caller's own ceiling is the one the sentence names.
    handle.script_interaction_error(InteractionFailure::TimedOut {
        timeout_ms: 5_000,
        last: None,
        absent: false,
    });

    let error = click_via(
        &registry,
        json!({ "browserId": "browser-1", "selector": "#p", "timeoutMs": 5000 }),
        true,
    )
    .await
    .expect_err("must refuse");

    assert_eq!(
        error,
        "userClick timed out after 5000 ms waiting for \"#p\" in browser-1; raise \"timeoutMs\" or check the selector and the element's state."
    );

    // Anything else keeps the generic sentence with the collapsed detail.
    handle.script_interaction_error(InteractionFailure::Other(EngineError::new(
        "the   page\nclosed",
    )));

    let error = click_via(
        &registry,
        json!({ "browserId": "browser-1", "selector": "#p" }),
        true,
    )
    .await
    .expect_err("must refuse");

    assert_eq!(
        error,
        "userClick could not click \"#p\" in browser-1 (the page closed)."
    );
}

#[tokio::test]
async fn the_user_click_refusal_families_word_their_sentences_exactly() {
    let (_launcher, registry) = stub_registry();

    // BOTH ids: the body re-checks what the schema's root `oneOf` refuses.
    let error = click_via(
        &registry,
        json!({ "browserId": "browser-1", "surfaceId": "browser-1", "selector": "#p" }),
        true,
    )
    .await
    .expect_err("must refuse");

    assert_eq!(
        error,
        "userClick acts on one surface: pass exactly one of \"browserId\" or \"surfaceId\"."
    );

    // The router's SHAPE sentence (a malformed id was never a surface at all).
    let error = click_via(
        &registry,
        json!({ "surfaceId": "canvas_x", "selector": "#p" }),
        true,
    )
    .await
    .expect_err("must refuse");

    assert_eq!(
        error,
        "a surface id must look like \"browser-<uuid>\", \"canvas-<uuid>\" or \"game-1\"; got \"canvas_x\"."
    );

    // The CANVAS refusal: the point/path sentence (the router's kind answer).
    let error = click_via(
        &registry,
        json!({ "surfaceId": "canvas-1", "selector": "#p" }),
        true,
    )
    .await
    .expect_err("must refuse");

    assert_eq!(
        error,
        "userClick needs a browser surface with a CSS selector; \"canvas-1\" is a canvas surface — use userDraw to place a point or a path."
    );

    // The reserved GAME kind: the router's sentence.
    let error = click_via(
        &registry,
        json!({ "surfaceId": "game-1", "selector": "#p" }),
        true,
    )
    .await
    .expect_err("must refuse");

    assert_eq!(
        error,
        "game-1 is a game surface; game surfaces are reserved and not implemented, so no tool on this harness can act on them."
    );

    // The STANDALONE posture: no router, `browser-N` works, anything else names the
    // missing router.
    let error = click_via(
        &registry,
        json!({ "surfaceId": "canvas-1", "selector": "#p" }),
        false,
    )
    .await
    .expect_err("must refuse");

    assert_eq!(
        error,
        "userClick was built without a surface router, so \"surfaceId\" can only name a browser instance like \"browser-<uuid>\"; \"canvas-1\" needs the harness that configures the other surface kinds."
    );

    // NEITHER id: the pre-alias `readInstanceId` wording.
    let error = click_via(&registry, json!({ "selector": "#p" }), true)
        .await
        .expect_err("must refuse");

    assert_eq!(
        error,
        "userClick \"browserId\" needs an instance id like \"browser-<uuid>\"; the browser tool's action \"list\" reports the live ids."
    );

    // A malformed browserId: the identity sentence.
    let error = click_via(
        &registry,
        json!({ "browserId": "browser-x", "selector": "#p" }),
        true,
    )
    .await
    .expect_err("must refuse");

    assert_eq!(
        error,
        "userClick \"browserId\" must be an instance id this harness issued, like \"browser-<uuid>\"; the browser tool's action \"list\" reports the live ids."
    );

    // The registry's own unknown-id sentence under the `userClick` label.
    let error = click_via(
        &registry,
        json!({ "browserId": "browser-9", "selector": "#p" }),
        true,
    )
    .await
    .expect_err("must refuse");

    assert_eq!(
        error,
        "userClick needs a live browser instance: \"browser-9\" is not one, and the browser tool's action \"list\" reports the live ids."
    );
}

#[tokio::test]
async fn the_user_click_reads_its_arguments_with_the_labelled_sentences() {
    let (_launcher, registry) = stub_registry();

    start_one(&registry).await;

    // TS reads selector BEFORE button/doubleClick/timeoutMs, so each later case carries a
    // valid selector to reach its own refusal.
    let cases: [(Value, &str); 4] = [
        (
            json!({ "browserId": "browser-1", "selector": "   " }),
            "userClick \"selector\" must be a non-empty CSS selector.",
        ),
        (
            json!({ "browserId": "browser-1", "selector": "#p", "button": "up" }),
            "userClick \"button\" must be one of: left, right, middle.",
        ),
        (
            json!({ "browserId": "browser-1", "selector": "#p", "doubleClick": "yes" }),
            "userClick \"doubleClick\" must be true or false.",
        ),
        (
            json!({ "browserId": "browser-1", "selector": "#p", "timeoutMs": 0 }),
            "userClick \"timeoutMs\" must be between 1000 and 120000; received 0.",
        ),
    ];

    for (arguments, sentence) in cases {
        let error = click_via(&registry, arguments, true)
            .await
            .expect_err("must refuse");

        assert_eq!(error, sentence);
    }
}

#[tokio::test]
async fn the_user_click_surfaces_the_rule_and_answers_the_cancellation() {
    let (launcher, registry) = stub_registry();

    start_one(&registry).await;

    let handle = last_handle(&launcher);
    handle.script_blocked_during("allowedHosts");

    let value = click_via(
        &registry,
        json!({ "browserId": "browser-1", "selector": "#p" }),
        true,
    )
    .await
    .expect("must click");

    assert_eq!(
        value["blockedNavigation"],
        json!(
            "the browser refused a request this call triggered: allowedHosts; the page remained unchanged; its cookies, scroll position, and form state were retained."
        )
    );

    // The cancelled click: the sentence names the instance.
    let cancelled = CancellationToken::new();
    cancelled.cancel();

    let error = user_click::click(
        &registry,
        &json!({ "browserId": "browser-1", "selector": "#p" }),
        Some(&router()),
        &cancelled,
    )
    .await
    .expect_err("must cancel");

    assert_eq!(error, "userClick in browser-1 was cancelled.");
}

// ---------------------------------------------------------------------------
// `userType`
// ---------------------------------------------------------------------------

async fn type_via(
    registry: &BrowserRegistry<StubLauncher>,
    arguments: Value,
    with_router: bool,
) -> Result<Value, String> {
    user_type::type_into(
        registry,
        &arguments,
        with_router.then(router).as_ref(),
        &token().await,
    )
    .await
}

#[tokio::test]
async fn the_user_type_happy_paths_cover_text_enter_and_focus_only() {
    let (launcher, registry) = stub_registry();

    start_one(&registry).await;

    let handle = last_handle(&launcher);

    // The keystrokes land as text, and the report follows the page.
    *handle.url.lock().expect("url") = "http://example.com/typed".to_string();
    *handle.title.lock().expect("title") = "Typed".to_string();

    let value = type_via(
        &registry,
        json!({ "browserId": "browser-1", "selector": "#q", "text": "hello" }),
        true,
    )
    .await
    .expect("must type");

    assert_eq!(
        value,
        json!({ "browserId": "browser-1", "typed": true, "url": "http://example.com/typed", "title": "Typed" })
    );

    assert_eq!(
        handle.typed.lock().expect("typed").clone(),
        vec![("#q".to_string(), "hello".to_string())]
    );
    assert!(handle.entered.lock().expect("entered").is_empty());

    // pressEnter presses Enter on the SAME selector.
    type_via(
        &registry,
        json!({ "browserId": "browser-1", "selector": "#q", "text": "hi", "pressEnter": true }),
        true,
    )
    .await
    .expect("must type");

    assert_eq!(
        handle.entered.lock().expect("entered").clone(),
        vec!["#q".to_string()]
    );

    // An EMPTY text is the documented focus-only call: the verb still runs, with "".
    let value = type_via(
        &registry,
        json!({ "browserId": "browser-1", "selector": "#q" }),
        true,
    )
    .await
    .expect("must focus");

    assert_eq!(value["typed"], json!(true));
    assert_eq!(
        handle.typed.lock().expect("typed").clone(),
        vec![
            ("#q".to_string(), "hello".to_string()),
            ("#q".to_string(), "hi".to_string()),
            ("#q".to_string(), String::new()),
        ]
    );
}

#[tokio::test]
async fn the_user_type_text_checks_precede_the_surface_decision() {
    let (_launcher, registry) = stub_registry();

    // A non-string text with NO id at all: the text sentence wins (TS `:1934-1936`).
    let error = type_via(&registry, json!({ "text": 5 }), true)
        .await
        .expect_err("must refuse");

    assert_eq!(error, "userType \"text\" must be a string.");

    // The 4096 ceiling (4097 characters).
    let long = "x".repeat(4_097);
    let error = type_via(
        &registry,
        json!({ "browserId": "browser-1", "selector": "#q", "text": long }),
        true,
    )
    .await
    .expect_err("must refuse");

    assert_eq!(error, "userType \"text\" must be at most 4096 characters.");
}

#[tokio::test]
async fn the_user_type_reshapes_failures_under_its_own_label() {
    use typecrate_harness::tools::browser::InteractionFailure;

    let (launcher, registry) = stub_registry();

    start_one(&registry).await;

    let handle = last_handle(&launcher);

    handle.script_interaction_error(InteractionFailure::Multiple { count: Some(2) });

    let error = type_via(
        &registry,
        json!({ "browserId": "browser-1", "selector": "#q" }),
        true,
    )
    .await
    .expect_err("must refuse");

    assert_eq!(
        error,
        "userType \"#q\" matched 2 elements in browser-1; use a more specific selector."
    );

    handle.script_interaction_error(InteractionFailure::TimedOut {
        timeout_ms: 5_000,
        last: None,
        absent: false,
    });

    let error = type_via(
        &registry,
        json!({ "browserId": "browser-1", "selector": "#q", "timeoutMs": 5000 }),
        true,
    )
    .await
    .expect_err("must refuse");

    assert_eq!(
        error,
        "userType timed out after 5000 ms waiting for \"#q\" in browser-1; raise \"timeoutMs\" or check the selector and the element's state."
    );

    handle.script_interaction_error(InteractionFailure::Other(EngineError::new("page closed")));

    let error = type_via(
        &registry,
        json!({ "browserId": "browser-1", "selector": "#q" }),
        true,
    )
    .await
    .expect_err("must refuse");

    assert_eq!(
        error,
        "userType could not type into \"#q\" in browser-1 (page closed)."
    );

    // The Enter leg shares the window and the reshape: a refusal scripted for the verb
    // surfaces on the Enter leg's result too.
    handle.script_interaction_error(InteractionFailure::Multiple { count: None });

    let error = type_via(
        &registry,
        json!({ "browserId": "browser-1", "selector": "#q", "text": "hi", "pressEnter": true }),
        true,
    )
    .await
    .expect_err("must refuse");

    assert_eq!(
        error,
        "userType \"#q\" matched more than one element in browser-1; use a more specific selector."
    );
}

#[tokio::test]
async fn the_user_type_refusal_families_word_their_sentences_exactly() {
    let (_launcher, registry) = stub_registry();

    let error = type_via(
        &registry,
        json!({ "surfaceId": "canvas-1", "selector": "#q" }),
        true,
    )
    .await
    .expect_err("must refuse");

    assert_eq!(
        error,
        "userType needs a browser surface with a CSS selector; \"canvas-1\" is a canvas surface — use userDraw's \"text\" op to draw text on a canvas."
    );

    let error = type_via(
        &registry,
        json!({ "surfaceId": "game-2", "selector": "#q" }),
        true,
    )
    .await
    .expect_err("must refuse");

    assert_eq!(
        error,
        "game-2 is a game surface; game surfaces are reserved and not implemented, so no tool on this harness can act on them."
    );

    let error = type_via(
        &registry,
        json!({ "surfaceId": "canvas_1", "selector": "#q" }),
        true,
    )
    .await
    .expect_err("must refuse");

    assert_eq!(
        error,
        "a surface id must look like \"browser-<uuid>\", \"canvas-<uuid>\" or \"game-1\"; got \"canvas_1\"."
    );

    let error = type_via(
        &registry,
        json!({ "browserId": "browser-1", "surfaceId": "browser-1", "selector": "#q" }),
        true,
    )
    .await
    .expect_err("must refuse");

    assert_eq!(
        error,
        "userType acts on one surface: pass exactly one of \"browserId\" or \"surfaceId\"."
    );

    let error = type_via(
        &registry,
        json!({ "surfaceId": "canvas-1", "selector": "#q" }),
        false,
    )
    .await
    .expect_err("must refuse");

    assert_eq!(
        error,
        "userType was built without a surface router, so \"surfaceId\" can only name a browser instance like \"browser-<uuid>\"; \"canvas-1\" needs the harness that configures the other surface kinds."
    );

    let error = type_via(&registry, json!({ "selector": "#q" }), true)
        .await
        .expect_err("must refuse");

    assert_eq!(
        error,
        "userType \"browserId\" needs an instance id like \"browser-<uuid>\"; the browser tool's action \"list\" reports the live ids."
    );

    let error = type_via(
        &registry,
        json!({ "browserId": "browser-9", "selector": "#q" }),
        true,
    )
    .await
    .expect_err("must refuse");

    assert_eq!(
        error,
        "userType needs a live browser instance: \"browser-9\" is not one, and the browser tool's action \"list\" reports the live ids."
    );
}

#[tokio::test]
async fn the_user_type_surfaces_the_submit_rule_and_answers_the_cancellation() {
    let (launcher, registry) = stub_registry();

    start_one(&registry).await;

    let handle = last_handle(&launcher);
    handle.script_blocked_during("allowedHosts");

    let value = type_via(
        &registry,
        json!({ "browserId": "browser-1", "selector": "#q", "text": "hi", "pressEnter": true }),
        true,
    )
    .await
    .expect("must type");

    assert_eq!(
        value["blockedNavigation"],
        json!(
            "the browser refused a request this call triggered: allowedHosts; the page remained unchanged; its cookies, scroll position, and form state were retained."
        )
    );

    let cancelled = CancellationToken::new();
    cancelled.cancel();

    let error = user_type::type_into(
        &registry,
        &json!({ "browserId": "browser-1", "selector": "#q" }),
        Some(&router()),
        &cancelled,
    )
    .await
    .expect_err("must cancel");

    assert_eq!(error, "userType in browser-1 was cancelled.");
}

// ---------------------------------------------------------------------------
// The registration flip's CALLABLE half (through the real dispatch)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_unconfigured_host_refuses_all_three_rows_with_the_one_hint() {
    let runtime = registry(None);

    for (name, arguments) in [
        ("browser", json!({ "action": "list" })),
        (
            "userClick",
            json!({ "browserId": "browser-1", "selector": "#p" }),
        ),
        (
            "userType",
            json!({ "browserId": "browser-1", "selector": "#q" }),
        ),
    ] {
        let outcome = dispatch_call(&runtime, name, None, arguments, Path::new(".")).await;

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
async fn the_configured_host_answers_the_no_browser_calls_and_the_schema_gate() {
    let runtime = registry(Some(browser_options(0)));

    // `list` on the deployment's own (empty) registry: no Chromium, the empty document.
    let outcome = dispatch_call(
        &runtime,
        "browser",
        None,
        json!({ "action": "list" }),
        Path::new("."),
    )
    .await;

    assert!(outcome.ok);
    assert_eq!(outcome.content, r#"{"instances":[]}"#);

    // The unknown-id kill is the registry's FAILURE sentence, before any launch.
    let outcome = dispatch_call(
        &runtime,
        "browser",
        None,
        json!({ "action": "kill", "id": "browser-9" }),
        Path::new("."),
    )
    .await;

    assert!(!outcome.ok);
    assert_eq!(
        outcome.content,
        "Tool \"browser\" failed: browser has no live instance \"browser-9\"; action \"start\" opens one, action \"list\" reports the live ids."
    );

    // The declared schema is ENFORCED (the T15-F4 pattern): a bad action is a rejection.
    let outcome = dispatch_call(
        &runtime,
        "browser",
        None,
        json!({ "action": "spin" }),
        Path::new("."),
    )
    .await;

    assert!(!outcome.ok);
    assert_eq!(
        outcome.content,
        "Tool \"browser\" received arguments that do not match its schema: property \"action\" must be one of \"start\", \"navigate\", \"list\", \"kill\", \"killAll\", \"snapshot\", \"scroll\", \"hover\", \"drag\", \"pages\", \"back\", \"forward\", \"reload\", \"resize\", \"logs\", \"state\", \"openPage\", \"wait\", \"selectPage\", \"selectOption\", \"clickAt\" (got \"spin\")."
    );

    // `selector` remains required on userClick; userType now omits it for focused typing.
    let outcome = dispatch_call(
        &runtime,
        "userClick",
        None,
        json!({ "browserId": "browser-1" }),
        Path::new("."),
    )
    .await;

    assert!(!outcome.ok);
    assert_eq!(
        outcome.content,
        "Tool \"userClick\" received arguments that do not match its schema: missing required property \"selector\"."
    );

    // The canvas refusal rides the DISPATCH (the router the harness passes), with no
    // registry access behind it.
    let outcome = dispatch_call(
        &runtime,
        "userClick",
        None,
        json!({ "surfaceId": "canvas-1", "selector": "#p" }),
        Path::new("."),
    )
    .await;

    assert!(!outcome.ok);
    assert_eq!(
        outcome.content,
        "Tool \"userClick\" failed: userClick needs a browser surface with a CSS selector; \"canvas-1\" is a canvas surface — use userDraw to place a point or a path."
    );
}

// ---------------------------------------------------------------------------
// THE W3 GAP, CLOSED: the registry's session accessor and the production door over it
// ---------------------------------------------------------------------------

/// A host whose `instance` arm is the REGISTRY's own accessor — the production wiring the
/// screenshot door's `browserId` arm consumes, with the stub launcher behind it.
struct RegistryHost {
    registry: BrowserRegistry<StubLauncher>,
}

impl BrowserHost for RegistryHost {
    fn open(
        &self,
        request: &OpenRequest,
    ) -> BoxFuture<'_, Result<Box<dyn BrowserSession>, EngineError>> {
        let session: Box<dyn BrowserSession> = Box::new(
            typecrate_harness::tools::browser::stub::StubSession::new(request.clone()),
        );

        ready(Ok(session)).boxed()
    }

    fn instance(&self, id: &str) -> Option<Arc<dyn BrowserSession>> {
        self.registry.session(id)
    }

    fn shutdown(&self) -> BoxFuture<'_, ()> {
        ready(()).boxed()
    }
}

#[tokio::test]
async fn the_registry_session_accessor_hands_the_live_page_over_as_a_session() {
    let (launcher, registry) = stub_registry();

    start_one(&registry).await;

    // An id the registry never issued: None (the door-side unknown-id refusal is the
    // registry's own sentence, pinned above).
    assert!(registry.session("browser-9").is_none());

    let session = registry.session("browser-1").expect("a live session");

    // THE RUNG MODEL on the instance page: the canned capture bytes, the canned geometry,
    // the handle's own url/title.
    let capture = session
        .capture(&typecrate_harness::tools::browser::CaptureSpec {
            kind: typecrate_harness::tools::browser::CaptureSpecKind::Png,
            scale: typecrate_harness::tools::browser::CaptureScale::Device,
            quality: None,
            clip: None,
            full_page: false,
        })
        .await
        .expect("must capture");

    assert_eq!(
        capture.data,
        vec![0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A, 0]
    );
    assert_eq!(capture.mime, "image/png");

    assert_eq!(session.measure().await.expect("must measure").width, 1280);
    assert_eq!(session.url().await.expect("must read"), "about:blank");

    // THE CLOSE SEMANTICS: the session's close tears the INSTANCE down (the handle's own
    // counter), and the registry's entry is untouched by the session (the registry does
    // not own the close — the door's live arm never closes).
    let handle = last_handle(&launcher);
    session.close().await;

    assert_eq!(handle.closes.load(Ordering::SeqCst), 1);
    assert_eq!(registry.list().await.len(), 1);
}

#[tokio::test]
async fn the_screenshot_browser_id_arm_completes_over_a_registry_backed_host() {
    // THE PRODUCTION WIRING, end to end: the `browser` registry issues the id, the host's
    // `instance` arm is the registry's session accessor, and the screenshot door (the very
    // function production dispatch calls) captures the live page through it — unmodified.
    let (_launcher, instances) = stub_registry();

    start_one(&instances).await;

    let host = Arc::new(RegistryHost {
        registry: instances,
    });
    let host_check = Arc::clone(&host);
    let runtime = registry(Some(browser_options(0)));

    let outcome = dispatch_call(
        &runtime,
        "screenshot",
        Some(host),
        json!({ "browserId": "browser-1", "delayMs": 0 }),
        Path::new("."),
    )
    .await;

    assert!(
        outcome.ok,
        "the live capture must complete: {}",
        outcome.content
    );
    // THE IMAGE IS THE RESULT: empty content, one attachment of the canned bytes.
    assert_eq!(outcome.content, "");
    assert_eq!(outcome.attachments.len(), 1);
    assert_eq!(outcome.attachments[0].id, "shot-1");
    assert_eq!(outcome.attachments[0].name, "screenshot.png");
    assert_eq!(
        BASE64.decode(&outcome.attachments[0].data).expect("base64"),
        vec![0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A, 0]
    );

    // And the instance STAYS live: the live arm navigates and closes nothing.
    assert!(host_check.registry.session("browser-1").is_some());
}

// ---------------------------------------------------------------------------
// W4b: the PER-SESSION registry map — production wiring, isolation, caps, disposal
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_production_shaped_wiring_starts_in_a_session_and_captures_by_browser_id() {
    // THE W4 RESIDUAL, CLOSED: the build_runtime-shaped wiring (the same construction the
    // runtime build runs — ToolRegistry over `Options.browser` + the map the store receives)
    // with the stub launcher behind it.
    let map = stub_map(4);
    let runtime = stub_runtime(Arc::clone(&map));

    // Session A starts through the `browser` tool: the dispatch resolves A's OWN registry
    // (the stub launcher mints `browser-1` for it).
    let host_a = map.for_session("session-a");
    let outcome = dispatch_call_in(
        &runtime,
        Some("session-a"),
        Some(Arc::clone(&host_a) as Arc<dyn BrowserHost>),
        "browser",
        json!({ "action": "start" }),
        Path::new("."),
    )
    .await;

    assert!(outcome.ok, "the start must complete: {}", outcome.content);
    assert_eq!(
        outcome.content,
        r#"{"id":"browser-1","url":"about:blank","title":""}"#
    );

    // THE PRODUCTION `browserId` ARM: the screenshot door over the SAME session's host
    // captures the live instance page — the canned bytes, one attachment, empty content.
    let shot = dispatch_call_in(
        &runtime,
        Some("session-a"),
        Some(host_a as Arc<dyn BrowserHost>),
        "screenshot",
        json!({ "browserId": "browser-1", "delayMs": 0 }),
        Path::new("."),
    )
    .await;

    assert!(shot.ok, "the live capture must complete: {}", shot.content);
    assert_eq!(shot.content, "");
    assert_eq!(shot.attachments.len(), 1);
    assert_eq!(shot.attachments[0].id, "shot-1");
    assert_eq!(shot.attachments[0].name, "screenshot.png");
    assert_eq!(
        BASE64.decode(&shot.attachments[0].data).expect("base64"),
        vec![0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A, 0]
    );

    // And the instance STAYS live: the live arm navigates and closes nothing.
    assert_eq!(
        map.for_session("session-a").registry().list().await.len(),
        1
    );
}

#[tokio::test]
async fn each_session_mints_its_own_browser_1_and_ids_do_not_cross() {
    let map = stub_map(4);
    let runtime = stub_runtime(Arc::clone(&map));

    // A starts: `browser-1`. B starts: `browser-1` TOO — B's own registry, its own counter
    // (TS: ids count per harness from `browser-1`).
    let a_first = dispatch_call_in(
        &runtime,
        Some("session-a"),
        None,
        "browser",
        json!({ "action": "start" }),
        Path::new("."),
    )
    .await;
    assert_eq!(
        a_first.content,
        r#"{"id":"browser-1","url":"about:blank","title":""}"#
    );

    let b_first = dispatch_call_in(
        &runtime,
        Some("session-b"),
        None,
        "browser",
        json!({ "action": "start" }),
        Path::new("."),
    )
    .await;
    assert_eq!(
        b_first.content,
        r#"{"id":"browser-1","url":"about:blank","title":""}"#
    );

    // A's counter moves on: its second start is `browser-2` — an id B never issued.
    let a_second = dispatch_call_in(
        &runtime,
        Some("session-a"),
        None,
        "browser",
        json!({ "action": "start" }),
        Path::new("."),
    )
    .await;
    let a_second_doc: Value = serde_json::from_str(&a_second.content).expect("the start document");
    assert_eq!(a_second_doc["id"], json!("browser-2"));

    // THE CROSS-SESSION REFERENCE: B's registry has no `browser-2` — the unknown-id
    // FAILURE, exactly what TS's per-harness isolation produces (B's registry answers,
    // and the id is not live in IT).
    let cross = dispatch_call_in(
        &runtime,
        Some("session-b"),
        None,
        "browser",
        json!({ "action": "kill", "id": "browser-2" }),
        Path::new("."),
    )
    .await;
    assert!(!cross.ok);
    assert_eq!(
        cross.content,
        "Tool \"browser\" failed: browser has no live instance \"browser-2\"; action \"start\" opens one, action \"list\" reports the live ids."
    );

    // Each session's list shows ITS OWN instances only.
    let a_list = dispatch_call_in(
        &runtime,
        Some("session-a"),
        None,
        "browser",
        json!({ "action": "list" }),
        Path::new("."),
    )
    .await;
    let a_rows =
        serde_json::from_str::<Value>(&a_list.content).expect("the list document")["instances"]
            .as_array()
            .expect("rows")
            .to_vec();
    let a_ids: Vec<Value> = a_rows.iter().map(|row| row["id"].clone()).collect();
    assert_eq!(a_ids, vec![json!("browser-1"), json!("browser-2")]);

    let b_list = dispatch_call_in(
        &runtime,
        Some("session-b"),
        None,
        "browser",
        json!({ "action": "list" }),
        Path::new("."),
    )
    .await;
    let b_rows =
        serde_json::from_str::<Value>(&b_list.content).expect("the list document")["instances"]
            .as_array()
            .expect("rows")
            .to_vec();
    let b_ids: Vec<Value> = b_rows.iter().map(|row| row["id"].clone()).collect();
    assert_eq!(b_ids, vec![json!("browser-1")]);
}

#[tokio::test]
async fn kill_in_one_session_leaves_the_other_sessions_instance_untouched() {
    let map = stub_map(4);
    let runtime = stub_runtime(Arc::clone(&map));

    // Both sessions start `browser-1` (their own registries), then A kills its own.
    dispatch_call_in(
        &runtime,
        Some("session-a"),
        None,
        "browser",
        json!({ "action": "start" }),
        Path::new("."),
    )
    .await;
    dispatch_call_in(
        &runtime,
        Some("session-b"),
        None,
        "browser",
        json!({ "action": "start" }),
        Path::new("."),
    )
    .await;

    let killed = dispatch_call_in(
        &runtime,
        Some("session-a"),
        None,
        "browser",
        json!({ "action": "kill", "id": "browser-1" }),
        Path::new("."),
    )
    .await;
    assert_eq!(killed.content, r#"{"id":"browser-1","killed":true}"#);

    // A's registry is empty; B's `browser-1` is UNTOUCHED.
    let a_list = dispatch_call_in(
        &runtime,
        Some("session-a"),
        None,
        "browser",
        json!({ "action": "list" }),
        Path::new("."),
    )
    .await;
    assert_eq!(a_list.content, r#"{"instances":[]}"#);

    let b_list = dispatch_call_in(
        &runtime,
        Some("session-b"),
        None,
        "browser",
        json!({ "action": "list" }),
        Path::new("."),
    )
    .await;
    let b_rows =
        serde_json::from_str::<Value>(&b_list.content).expect("the list document")["instances"]
            .as_array()
            .expect("rows")
            .to_vec();
    assert_eq!(b_rows.len(), 1);
    assert_eq!(b_rows[0]["id"], json!("browser-1"));
}

#[tokio::test]
async fn the_cap_is_per_session() {
    let map = stub_map(2);
    let runtime = stub_runtime(Arc::clone(&map));

    // A reaches its cap...
    for _ in 0..2 {
        let outcome = dispatch_call_in(
            &runtime,
            Some("session-a"),
            None,
            "browser",
            json!({ "action": "start" }),
            Path::new("."),
        )
        .await;
        assert!(outcome.ok);
    }

    let over = dispatch_call_in(
        &runtime,
        Some("session-a"),
        None,
        "browser",
        json!({ "action": "start" }),
        Path::new("."),
    )
    .await;
    assert!(!over.ok);
    assert_eq!(
        over.content,
        "Tool \"browser\" failed: browser keeps at most 2 live instances; kill one with action \"kill\" or action \"killAll\" before starting another."
    );

    // ...and B reaches ITS OWN cap independently (the cap counts per registry).
    for _ in 0..2 {
        let outcome = dispatch_call_in(
            &runtime,
            Some("session-b"),
            None,
            "browser",
            json!({ "action": "start" }),
            Path::new("."),
        )
        .await;
        assert!(outcome.ok);
    }

    let b_over = dispatch_call_in(
        &runtime,
        Some("session-b"),
        None,
        "browser",
        json!({ "action": "start" }),
        Path::new("."),
    )
    .await;
    assert!(!b_over.ok);
    assert_eq!(
        b_over.content,
        "Tool \"browser\" failed: browser keeps at most 2 live instances; kill one with action \"kill\" or action \"killAll\" before starting another."
    );
}

#[tokio::test]
async fn a_session_less_call_reaches_the_deployment_global_bucket() {
    // "Behaves as today": an absent session reaches ONE deployment-global registry —
    // empty, unknown ids failing there — and a session's instances are invisible to it.
    let map = stub_map(4);
    let runtime = stub_runtime(Arc::clone(&map));

    dispatch_call_in(
        &runtime,
        Some("session-a"),
        None,
        "browser",
        json!({ "action": "start" }),
        Path::new("."),
    )
    .await;

    let listed = dispatch_call_in(
        &runtime,
        None,
        None,
        "browser",
        json!({ "action": "list" }),
        Path::new("."),
    )
    .await;
    assert_eq!(listed.content, r#"{"instances":[]}"#);

    let killed = dispatch_call_in(
        &runtime,
        None,
        None,
        "browser",
        json!({ "action": "kill", "id": "browser-1" }),
        Path::new("."),
    )
    .await;
    assert!(!killed.ok);
    assert_eq!(
        killed.content,
        "Tool \"browser\" failed: browser has no live instance \"browser-1\"; action \"start\" opens one, action \"list\" reports the live ids."
    );
}

#[tokio::test]
async fn disposing_a_session_kills_its_instances_and_the_next_use_re_mints_browser_1() {
    let launcher = Arc::new(StubLauncher::default());
    let map = stub_map_with(Arc::clone(&launcher), 4);

    map.for_session("session-a")
        .registry()
        .start(InstanceRequest::default())
        .await
        .expect("must start");

    let handle = last_handle(&launcher);
    assert_eq!(handle.closes.load(Ordering::SeqCst), 0);

    // THE SESSION-END DISPOSAL (the store hooks `delete_session`/`reset_session` into
    // exactly this): the registry leaves the map and its instances die — stub-observable.
    map.dispose_session("session-a").await;
    assert_eq!(handle.closes.load(Ordering::SeqCst), 1);

    // The next use mints a FRESH EMPTY registry: `browser-1` again (TS: a restored harness
    // re-mints, no persistence, no resurrection).
    let summary = map
        .for_session("session-a")
        .registry()
        .start(InstanceRequest::default())
        .await
        .expect("must re-start");
    assert_eq!(summary.id, "browser-1");

    // Disposing an id the map never held (or already dropped) is a no-op, not a panic.
    map.dispose_session("session-never-minted").await;
}

#[tokio::test]
async fn dispose_all_kills_every_sessions_instances() {
    let launcher = Arc::new(StubLauncher::default());
    let map = stub_map_with(Arc::clone(&launcher), 4);

    map.for_session("session-a")
        .registry()
        .start(InstanceRequest::default())
        .await
        .expect("must start");
    let a_handle = last_handle(&launcher);

    map.for_session("session-b")
        .registry()
        .start(InstanceRequest::default())
        .await
        .expect("must start");
    let b_handle = last_handle(&launcher);

    map.dispose_all().await;

    assert_eq!(a_handle.closes.load(Ordering::SeqCst), 1);
    assert_eq!(b_handle.closes.load(Ordering::SeqCst), 1);
    assert_eq!(
        map.for_session("session-a").registry().list().await.len(),
        0
    );
    assert_eq!(
        map.for_session("session-b").registry().list().await.len(),
        0
    );
}

// ---------------------------------------------------------------------------
// R8 public door projections, S4 dialog policy, and interaction timeout defaults
// ---------------------------------------------------------------------------

#[tokio::test]
async fn public_click_dialog_policy_is_one_call_and_bounded() {
    let (launcher, registry) = stub_registry();
    start_one(&registry).await;
    let handle = last_handle(&launcher);

    for (dialog, expected) in [
        ("dismiss", DialogPolicy::Dismiss),
        ("accept", DialogPolicy::Accept),
        ("prompt:Ada", DialogPolicy::Prompt("Ada".to_string())),
    ] {
        click_via(
            &registry,
            json!({ "browserId": "browser-1", "selector": "#p", "dialog": dialog }),
            true,
        )
        .await
        .expect("the dialog policy must reach the core");
        assert_eq!(*handle.dialog_policy.lock().expect("policy"), expected);
    }

    // The opt-in does not leak: the next call is dismiss again.
    click_via(
        &registry,
        json!({ "browserId": "browser-1", "selector": "#p" }),
        true,
    )
    .await
    .expect("the default policy must click");
    assert_eq!(
        *handle.dialog_policy.lock().expect("policy"),
        DialogPolicy::Dismiss
    );

    for dialog in [json!("maybe"), json!(5)] {
        let error = click_via(
            &registry,
            json!({ "browserId": "browser-1", "selector": "#p", "dialog": dialog }),
            true,
        )
        .await
        .expect_err("the policy spelling must be refused");
        assert_eq!(
            error,
            "userClick \"dialog\" must be \"dismiss\", \"accept\", or \"prompt:text\"."
        );
    }

    let too_long = format!("prompt:{}", "x".repeat(201));
    let error = click_via(
        &registry,
        json!({ "browserId": "browser-1", "selector": "#p", "dialog": too_long }),
        true,
    )
    .await
    .expect_err("the prompt response must be bounded");
    assert_eq!(
        error,
        "userClick \"dialog\" prompt text must be at most 200 characters."
    );

    // Exactly 200 characters (and the empty response) are valid, with no schema-only
    // assumption about the direct door path.
    let prompt = format!("prompt:{}", "x".repeat(200));
    click_via(
        &registry,
        json!({ "browserId": "browser-1", "selector": "#p", "dialog": prompt }),
        true,
    )
    .await
    .expect("the 200-character prompt must be accepted");
    assert_eq!(
        *handle.dialog_policy.lock().expect("policy"),
        DialogPolicy::Prompt("x".repeat(200))
    );

    click_via(
        &registry,
        json!({ "browserId": "browser-1", "selector": "#p", "dialog": "prompt:" }),
        true,
    )
    .await
    .expect("an explicitly empty prompt response is valid");
    assert_eq!(
        *handle.dialog_policy.lock().expect("policy"),
        DialogPolicy::Prompt(String::new())
    );
}

#[tokio::test]
async fn public_receipts_project_operation_news_and_clear_it_between_calls() {
    let (launcher, registry) = stub_registry();
    start_one(&registry).await;
    let handle = last_handle(&launcher);
    let page1 = "http://example.com/one";
    let page2 = "http://example.com/two";
    *handle.url.lock().expect("url") = page1.to_string();
    *handle.title.lock().expect("title") = "One".to_string();

    handle.script_operation_events(OperationEvents {
        dialog_dismissed: vec![DialogRecord::new(
            "alert",
            "x".repeat(250),
            Some("dismiss".to_string()),
        )],
        dialog_accepted: vec![DialogRecord::new(
            "prompt",
            "Name?",
            Some("prompt:Ada".to_string()),
        )],
        popup_closed: vec![page2.to_string()],
        download_attempts: Vec::new(),
    });
    handle.script_document(page2, "Two");
    handle.script_navigation(NavigationState {
        pending: false,
        committed: true,
        url: Some(page2.to_string()),
    });

    let value = click_via(
        &registry,
        json!({ "browserId": "browser-1", "selector": "#p", "dialog": "prompt:Ada" }),
        true,
    )
    .await
    .expect("the interaction must return its receipt");

    assert_eq!(
        value["dialogDismissed"],
        json!([{ "type": "alert", "message": "x".repeat(200) }])
    );
    assert_eq!(
        value["dialogAccepted"],
        json!([{
            "type": "prompt",
            "message": "Name?",
            "respondedWith": "prompt:Ada"
        }])
    );
    assert_eq!(value["popupClosed"], json!([page2]));
    assert!(value.get("navigating").is_none());
    assert_eq!(
        *handle.dialog_policy.lock().expect("policy"),
        DialogPolicy::Prompt("Ada".to_string())
    );

    // Every per-op window was cleared by the next click: no stale dialog, popup, or
    // navigation marker is projected into the following receipt.
    let next = click_via(
        &registry,
        json!({ "browserId": "browser-1", "selector": "#p" }),
        true,
    )
    .await
    .expect("the next interaction must succeed");
    assert!(next.get("dialogDismissed").is_none());
    assert!(next.get("dialogAccepted").is_none());
    assert!(next.get("popupClosed").is_none());
    assert!(next.get("navigating").is_none());

    // The lifecycle projection uses the same core fields on navigate.
    let page3 = "http://example.com/three";
    handle.script_operation_events(OperationEvents {
        dialog_dismissed: vec![DialogRecord::new(
            "confirm",
            "continue?",
            Some("dismiss".to_string()),
        )],
        dialog_accepted: Vec::new(),
        popup_closed: vec![page3.to_string()],
        download_attempts: Vec::new(),
    });
    handle.script_document(page3, "Three");
    handle.script_navigation(NavigationState {
        pending: false,
        committed: true,
        url: Some(page3.to_string()),
    });
    let navigated = browser_tool::run(
        &registry,
        &json!({ "action": "navigate", "id": "browser-1", "url": page3 }),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("the navigation receipt must be projected");
    assert_eq!(
        navigated["dialogDismissed"],
        json!([{ "type": "confirm", "message": "continue?" }])
    );
    assert!(navigated.get("dialogAccepted").is_none());
    assert_eq!(navigated["popupClosed"], json!([page3]));
    assert!(navigated.get("navigating").is_none());
}

#[tokio::test]
async fn public_blocked_notes_follow_the_actual_document_transition() {
    let (launcher, registry) = stub_registry();
    start_one(&registry).await;
    let handle = last_handle(&launcher);
    let original = "http://example.com/original";
    *handle.url.lock().expect("url") = original.to_string();
    *handle.title.lock().expect("title") = "Original".to_string();

    // An unchanged document explicitly retains state; it is not labelled a subresource
    // refusal merely because the URL did not move.
    handle.script_blocked_during("allowedHosts");
    let unchanged = click_via(
        &registry,
        json!({ "browserId": "browser-1", "selector": "#p" }),
        true,
    )
    .await
    .expect("the refused request still returns a receipt");
    assert_eq!(
        unchanged["blockedNavigation"],
        json!(
            "the browser refused a request this call triggered: allowedHosts; the page remained unchanged; its cookies, scroll position, and form state were retained."
        )
    );

    // A settled changed URL names the error page and warns about the lost state.
    let error_url = "chrome-error://chromewebdata/";
    handle.script_blocked_during("allowedHosts");
    handle.script_document(error_url, "");
    handle.script_navigation(NavigationState {
        pending: false,
        committed: true,
        url: Some(error_url.to_string()),
    });
    let changed = click_via(
        &registry,
        json!({ "browserId": "browser-1", "selector": "#p" }),
        true,
    )
    .await
    .expect("the error-page receipt must be returned");
    assert_eq!(
        changed["blockedNavigation"],
        json!(format!(
            "the browser refused a request this call triggered: allowedHosts; the instance is now on the browser's error page at {error_url}, and its cookies, scroll position, and form state are gone."
        ))
    );
}

#[tokio::test]
async fn public_pending_receipts_do_not_call_an_empty_title_stable() {
    let (launcher, registry) = stub_registry();
    start_one(&registry).await;
    let handle = last_handle(&launcher);
    let original = "http://example.com/original";
    let pending = "http://example.com/pending";
    *handle.url.lock().expect("url") = original.to_string();
    *handle.title.lock().expect("title") = "Original".to_string();
    handle.script_blocked_during("allowedHosts");
    handle.script_document(pending, "");
    handle.script_navigation(NavigationState {
        pending: true,
        committed: false,
        url: Some(pending.to_string()),
    });

    let value = click_via(
        &registry,
        json!({ "browserId": "browser-1", "selector": "#p" }),
        true,
    )
    .await
    .expect("a pending navigation still returns a truthful receipt");
    assert_eq!(value["url"], json!(pending));
    assert_eq!(value["title"], json!(""));
    assert_eq!(value["navigating"], json!(true));
    assert_eq!(
        value["blockedNavigation"],
        json!(
            "the browser refused a request this call triggered: allowedHosts; the main document is still navigating; its final url, title, and page state are not settled."
        )
    );
}

#[tokio::test]
async fn public_type_timeout_defaults_to_ten_seconds_and_honours_override() {
    let (launcher, registry) = stub_registry();
    start_one(&registry).await;
    let handle = last_handle(&launcher);

    handle.script_interaction_error(
        typecrate_harness::tools::browser::InteractionFailure::TimedOut {
            timeout_ms: 10_000,
            last: None,
            absent: false,
        },
    );
    let error = type_via(
        &registry,
        json!({ "browserId": "browser-1", "selector": "#q" }),
        true,
    )
    .await
    .expect_err("the default interaction deadline must be reported");
    assert_eq!(
        error,
        "userType timed out after 10000 ms waiting for \"#q\" in browser-1; raise \"timeoutMs\" or check the selector and the element's state."
    );

    handle.script_interaction_error(
        typecrate_harness::tools::browser::InteractionFailure::TimedOut {
            timeout_ms: 5_000,
            last: Some("not-hit-target".into()),
            absent: false,
        },
    );
    let error = type_via(
        &registry,
        json!({ "browserId": "browser-1", "selector": "#q", "timeoutMs": 5000 }),
        true,
    )
    .await
    .expect_err("the override must reach the core diagnostic");
    assert_eq!(
        error,
        "userType \"#q\" is covered by another element or outside the viewport in browser-1."
    );
}

#[test]
fn public_catalogue_schema_pins_r8_inputs_and_bounds() {
    let click = catalogue::ENTRIES
        .iter()
        .find(|entry| entry.name == "userClick")
        .expect("the userClick row");
    let click_schema: Value =
        serde_json::from_str(click.parameters_json).expect("the userClick schema parses");
    assert_eq!(
        click_schema["properties"]["dialog"],
        json!({
            "type": "string",
            "pattern": "^(dismiss|accept|prompt:.*)$",
            "maxLength": 207,
            "description": "One-call dialog answer: dismiss (default), accept, or prompt:text. Prompt text is at most 200 characters; the policy resets to dismiss on the next call."
        })
    );
    assert_eq!(
        click_schema["properties"]["timeoutMs"],
        json!({
            "type": "integer",
            "minimum": 1000,
            "maximum": 120000,
            "default": 10000,
            "description": "Bounds this click interaction in integer milliseconds (1000-120000). Default 10000. Expiry names the effective ceiling and the known D2 actionability cause."
        })
    );
    assert_eq!(
        click_schema["properties"]["selector"]["minLength"],
        json!(1)
    );
    assert_eq!(
        click_schema["properties"]["selector"]["maxLength"],
        json!(512)
    );

    let browser = catalogue::ENTRIES
        .iter()
        .find(|entry| entry.name == "browser")
        .expect("the browser row");
    let browser_schema: Value =
        serde_json::from_str(browser.parameters_json).expect("the browser schema parses");
    assert_eq!(
        browser_schema["properties"]["timeoutMs"]["default"],
        json!(30000)
    );
    assert_eq!(
        browser_schema["properties"]["viewport"]["description"],
        json!(
            "With start only: the initial viewport (width default 1280, height default 720, deviceScaleFactor default 1). With action resize: a required patch; omitted width, height, or deviceScaleFactor preserves the selected page's current value. Width 320-4096, height 240-4096, deviceScaleFactor 1-3."
        )
    );
    assert!(browser.tags.contains(&"tabs"));

    let type_schema: Value = serde_json::from_str(
        catalogue::ENTRIES
            .iter()
            .find(|entry| entry.name == "userType")
            .expect("the userType row")
            .parameters_json,
    )
    .expect("the userType schema parses");
    assert_eq!(
        type_schema["properties"]["timeoutMs"]["default"],
        json!(10000)
    );
    assert_eq!(type_schema["properties"]["selector"]["minLength"], json!(1));
    assert_eq!(
        type_schema["properties"]["selector"]["maxLength"],
        json!(512)
    );
}

#[test]
fn public_start_summary_projection_includes_operation_news() {
    // The start and navigate doors share this summary projector. Pin the complete public
    // shape here, including the pending-navigation and bounded-dialog cases.
    let summary = InstanceSummary {
        id: "browser-1".to_string(),
        url: "http://example.com/start".to_string(),
        title: String::new(),
        started_at: 42,
        owner: Default::default(),
        blocked_navigation: Some("allowedHosts".to_string()),
        dialog_dismissed: vec![DialogRecord::new(
            "alert",
            "x".repeat(201),
            Some("dismiss".to_string()),
        )],
        dialog_accepted: vec![DialogRecord::new(
            "confirm",
            "Continue?",
            Some("accept".to_string()),
        )],
        popup_closed: vec!["http://example.com/popup".to_string()],
        download_attempts: Vec::new(),
        navigating: true,
        previous_url: "about:blank".to_string(),
        url_changed: Some(true),
    };
    let mut object = json!({
        "id": summary.id.clone(),
        "url": summary.url.clone(),
        "title": summary.title.clone(),
    })
    .as_object()
    .expect("the summary object")
    .clone();

    typecrate_harness::tools::surface::insert_summary_extras(&mut object, &summary);

    assert_eq!(
        Value::Object(object),
        json!({
            "id": "browser-1",
            "url": "http://example.com/start",
            "title": "",
            "blockedNavigation": "the browser refused a request this call triggered: allowedHosts; the main document is still navigating; its final url, title, and page state are not settled.",
            "dialogDismissed": [{ "type": "alert", "message": "x".repeat(200) }],
            "dialogAccepted": [{
                "type": "confirm",
                "message": "Continue?",
                "respondedWith": "accept"
            }],
            "popupClosed": ["http://example.com/popup"],
            "navigating": true
        })
    );
}

#[tokio::test]
async fn public_type_receipts_project_and_clear_operation_news() {
    let (launcher, registry) = stub_registry();
    start_one(&registry).await;
    let handle = last_handle(&launcher);
    let original = "http://example.com/original";
    let next = "http://example.com/typed-next";
    let popup = "http://example.com/popup";
    *handle.url.lock().expect("url") = original.to_string();
    *handle.title.lock().expect("title") = "Original".to_string();

    handle.script_operation_events(OperationEvents {
        dialog_dismissed: vec![DialogRecord::new(
            "prompt",
            "y".repeat(201),
            Some("dismiss".to_string()),
        )],
        dialog_accepted: Vec::new(),
        popup_closed: vec![popup.to_string()],
        download_attempts: Vec::new(),
    });
    handle.script_document(next, "Next");
    handle.script_navigation(NavigationState {
        pending: false,
        committed: true,
        url: Some(next.to_string()),
    });

    let value = type_via(
        &registry,
        json!({ "browserId": "browser-1", "selector": "#q", "text": "hello" }),
        true,
    )
    .await
    .expect("the typing receipt must be projected");

    assert_eq!(value["url"], json!(next));
    assert_eq!(value["title"], json!("Next"));
    assert_eq!(
        value["dialogDismissed"],
        json!([{ "type": "prompt", "message": "y".repeat(200) }])
    );
    assert_eq!(value["popupClosed"], json!([popup]));
    assert!(value.get("dialogAccepted").is_none());
    assert!(value.get("navigating").is_none());

    // The next type opens a fresh operation window: no event from the previous call leaks.
    let next_value = type_via(
        &registry,
        json!({ "browserId": "browser-1", "selector": "#q", "text": "again" }),
        true,
    )
    .await
    .expect("the following typing call must succeed");
    assert!(next_value.get("dialogDismissed").is_none());
    assert!(next_value.get("dialogAccepted").is_none());
    assert!(next_value.get("popupClosed").is_none());
    assert!(next_value.get("navigating").is_none());
    assert_eq!(
        *handle.dialog_policy.lock().expect("policy"),
        DialogPolicy::Dismiss
    );
}

#[tokio::test]
async fn public_interaction_selector_limits_are_exact() {
    let (launcher, registry) = stub_registry();
    start_one(&registry).await;
    let handle = last_handle(&launcher);
    let selector = format!("#{}", "x".repeat(511));
    let too_long = format!("#{}", "x".repeat(512));

    click_via(
        &registry,
        json!({ "browserId": "browser-1", "selector": selector.clone() }),
        true,
    )
    .await
    .expect("a 512-character selector must reach the click core");
    assert_eq!(
        handle.clicks.lock().expect("clicks").clone(),
        vec![(selector.clone(), MouseButton::Left, 1)]
    );

    let error = click_via(
        &registry,
        json!({ "browserId": "browser-1", "selector": too_long.clone() }),
        true,
    )
    .await
    .expect_err("a 513-character selector must be refused");
    assert_eq!(
        error,
        "userClick \"selector\" must be at most 512 characters."
    );

    type_via(
        &registry,
        json!({ "browserId": "browser-1", "selector": selector.clone(), "text": "hello" }),
        true,
    )
    .await
    .expect("a 512-character selector must reach the typing core");
    assert_eq!(
        handle.typed.lock().expect("typed").clone(),
        vec![(selector, "hello".to_string())]
    );

    let error = type_via(
        &registry,
        json!({ "browserId": "browser-1", "selector": too_long, "text": "hello" }),
        true,
    )
    .await
    .expect_err("a 513-character selector must be refused");
    assert_eq!(
        error,
        "userType \"selector\" must be at most 512 characters."
    );
}

#[tokio::test]
async fn uuid_browser_ids_and_original_owner_survive_later_use() {
    let launcher = Arc::new(StubLauncher::default());
    let registry = BrowserRegistry::new(Arc::clone(&launcher), offline_posture(), 4);
    let owner = InstanceOwner {
        thread_id: "thread-a".to_owned(),
        call_id: "call-a".to_owned(),
        run_scope: "run-a".to_owned(),
    };

    let started = browser_tool::run_owned(
        &registry,
        &json!({ "action": "start" }),
        Path::new("."),
        &token().await,
        owner.clone(),
    )
    .await
    .expect("the UUID start succeeds");
    let id = started["id"].as_str().expect("the emitted id").to_owned();
    let suffix = id.strip_prefix("browser-").expect("the browser prefix");
    let parsed = uuid::Uuid::parse_str(suffix).expect("the id suffix is a UUID");
    assert_eq!(parsed.get_version_num(), 4);
    assert_eq!(parsed.to_string(), suffix);
    assert!(typecrate_harness::tools::surface::is_browser_id(&id));
    assert!(typecrate_harness::tools::surface::is_browser_id(
        "browser-1"
    ));

    browser_tool::run_owned(
        &registry,
        &json!({ "action": "navigate", "id": id, "url": "http://example.com/next" }),
        Path::new("."),
        &token().await,
        InstanceOwner {
            thread_id: "thread-b".to_owned(),
            call_id: "call-b".to_owned(),
            run_scope: "run-b".to_owned(),
        },
    )
    .await
    .expect("a later use keeps the original entry");

    let summaries = registry.list().await;
    assert_eq!(summaries.len(), 1);
    assert_eq!(summaries[0].owner, owner);

    let manual = BrowserRegistry::new(Arc::new(StubLauncher::default()), offline_posture(), 4);
    browser_tool::run(
        &manual,
        &json!({ "action": "start" }),
        Path::new("."),
        &token().await,
    )
    .await
    .expect("the manual start succeeds");
    assert_eq!(manual.list().await[0].owner, InstanceOwner::default());
}
