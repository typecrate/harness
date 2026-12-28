//! Integration tests for the tool runtime: the catalogue shape and every executable tool.
//!
//! WHAT THIS FILE PINS
//! -------------------
//!   * the `/tools` document (row count, groups, order, availability, the identified read's
//!     schema + execution gate) - the metadata the HTTP stage forwards verbatim;
//!   * each implemented tool's happy path AND its refusal sentences, against real files under a
//!     disposable fixture directory;
//!   * the three answer classes: executed-success (content + panels), executed-failure, and
//!     never-executed (a rejected call reports NO duration);
//!   * the model-facing result budget, end to end through a tool that overflows it.
//!
//! FIXTURES live in the repo-root `Temp/typecrate-harness/t4/<pid>-<test>/` and are removed on
//! `Drop`, per the repo scratch-space rule (`AGENTS.md`). Nothing here touches the network: the
//! two network tools (`fetch`, `search`) are covered in `tests/transport.rs`-style local
//! listeners, and `download` needs one too, so this file exercises the catalogue row instead.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use typecrate_harness::contract::{
    AttachmentKind, ToolAvailabilityState, ToolSourceDependency, ToolVisibility,
};
use typecrate_harness::ports::{
    ActionHost, LedgerTool, TaskHost, ToolCallOrigin, ToolDiscovery, ToolExecCtx, ToolExecOutcome,
    ToolLedger, ToolPolicy, ToolRuntime,
};
use typecrate_harness::tools::{Options, ToolRegistry, catalogue, inspect, manage, result};

/// Unique per process AND per test, so a parallel `cargo test` never shares a directory.
static COUNTER: AtomicUsize = AtomicUsize::new(0);

/// One disposable fixture directory, removed when the test ends.
struct Fixture {
    directory: PathBuf,
}

impl Fixture {
    fn new(name: &str) -> Self {
        let sequence = COUNTER.fetch_add(1, Ordering::Relaxed);

        // FIXED-WIDTH `pid` and `sequence` ONLY, on purpose: padding them (`:55`) stops a parallel
        // `cargo test` handing two tests the same directory when either gains a digit, which is the
        // collision this guards and nothing else. `-{name}` is unpadded and the `repo_root()` prefix
        // is whatever this checkout is, so a fixture path's TOTAL length is not constant across
        // tests or machines — the 120 characters this checkout measures belong to the
        // `Fixture::new("result-budget")` fixture alone. The byte-count pin that used to be hostage
        // to all this (`an_oversized_json_read_result_is_refused_rather_than_truncated`) now computes
        // its own path term at runtime, so it depends on neither the padding nor the checkout root.
        let directory = typecrate_harness::package_root::repo_root()
            .join("Temp")
            .join("typecrate-harness")
            .join("t4")
            .join(format!(
                "{pid:0>9}-{sequence:0>4}-{name}",
                pid = std::process::id()
            ));

        let _ = std::fs::remove_dir_all(&directory);
        std::fs::create_dir_all(&directory).expect("a fixture directory is creatable");

        Self { directory }
    }

    /// Writes one file, creating parent directories.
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

/// A keyless registry with synthetic no-browser/canvas-options postures. Every
/// `Options` field is explicit so this helper never calls `Options::default()`
/// and therefore never reads the machine's real `services-exa` vault artifact.
/// The separate dependency tests construct controlled `BrowserOptions` /
/// `CanvasOptions` values.
fn registry() -> std::sync::Arc<ToolRegistry> {
    ToolRegistry::with_options(Options {
        web_keys: Default::default(),
        fetch_enabled: true,
        downloads_root: None,
        tool_settings: Default::default(),
        browser: None,
        canvas: None,
    })
}

/// A controlled registry from one environment map: both loaders receive exactly
/// those values, while the explicit keyless `WebKeys` keep the vault and process
/// environment out of the test.
fn registry_from_env(env: BTreeMap<String, String>) -> std::sync::Arc<ToolRegistry> {
    let browser = typecrate_harness::config::load_browser_config(&env)
        .expect("the environment parses")
        .expect("the browser dependency posture exists");
    let canvas = typecrate_harness::config::load_canvas_config(&env)
        .expect("the environment parses")
        .expect("the canvas dependency posture exists");

    ToolRegistry::with_options(Options {
        web_keys: Default::default(),
        fetch_enabled: true,
        downloads_root: None,
        tool_settings: Default::default(),
        browser: Some(browser),
        canvas: Some(canvas),
    })
}

fn default_registry() -> std::sync::Arc<ToolRegistry> {
    registry_from_env(BTreeMap::new())
}

/// The catalogue rows THIS deployment registers, in catalogue order (T15-F3: the management
/// inventory is the live registry, not the static manifest - a missing-capability row is absent,
/// while synthetic browser/canvas no-posture rows remain listed as unconfigured).
fn live_entries() -> Vec<&'static catalogue::Entry> {
    let options = Options {
        web_keys: Default::default(),
        fetch_enabled: true,
        downloads_root: None,
        tool_settings: Default::default(),
        browser: None,
        canvas: None,
    };

    catalogue::ENTRIES
        .iter()
        .filter(|entry| {
            typecrate_harness::tools::registration_of(&options, entry)
                != typecrate_harness::tools::Registration::Absent
        })
        .collect()
}

/// Runs one call and returns the outcome, with the fixture's directory as `cwd`.
async fn call(runtime: &ToolRegistry, name: &str, arguments: Value, cwd: &Path) -> ToolExecOutcome {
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
            action_host: None,
            task_host: None,
            browser: None,
            ledger: None,
            origin: ToolCallOrigin::Manual,
            discovery: None,
            delegation: None,
            run_scope: String::new(),
        })
        .await
}

/// A port of the production `ports::ToolLedger` seam: the REAL dispatch path answers from it, so
/// these tests exercise `toolList`/`toolManage` themselves rather than a stand-in for them.
struct TestLedger {
    tools: Vec<LedgerTool>,
}

impl ToolLedger for TestLedger {
    fn created_tools(&self) -> Vec<LedgerTool> {
        self.tools.clone()
    }
}

/// Wraps created-tool rows in the trait object a `ToolExecCtx` takes.
fn ledger(tools: Vec<LedgerTool>) -> std::sync::Arc<dyn ToolLedger> {
    std::sync::Arc::new(TestLedger { tools })
}

/// Runs one call with a session created-tool ledger attached (the RUN path's shape: a real
/// session always has one, even when it is empty).
async fn call_with_ledger(
    runtime: &ToolRegistry,
    name: &str,
    arguments: Value,
    cwd: &Path,
    ledger: std::sync::Arc<dyn ToolLedger>,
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
            action_host: None,
            task_host: None,
            browser: None,
            ledger: Some(ledger),
            origin: ToolCallOrigin::Manual,
            discovery: None,
            delegation: None,
            run_scope: String::new(),
        })
        .await
}

/// One created-tool ledger row: description/tags/visibility/revision plus whatever body the test
/// supplies. `enabled` is true because a tool the model just created is enabled
/// (`harness.ts toolCreate`).
fn created_tool(name: &str, description: &str) -> LedgerTool {
    LedgerTool {
        name: name.to_owned(),
        description: description.to_owned(),
        tags: vec!["fixture".to_owned()],
        visibility: ToolVisibility::Searchable,
        enabled: true,
        source_revision: format!("rev-1-{name}"),
        ..LedgerTool::default()
    }
}

/// The `{bytes, form, fetch}` marker both entries emit, spelled once so every expectation states
/// the same executable envelope.
fn withheld(operation: &str, name: &str, field: &str, bytes: usize, form: &str) -> Value {
    json!({
        "bytes": bytes,
        "form": form,
        "fetch": {
            "tool": "toolManage",
            "arguments": { "operation": operation, "name": name, "field": field }
        }
    })
}

/// A 40-property schema of ~1 KB each: over the 32,768-byte delivery cap BY ITSELF, so no
/// assertion depends on the page order accidentally isolating a row.
fn huge_schema() -> Value {
    let mut properties = serde_json::Map::new();

    for index in 0..40 {
        properties.insert(
            format!("p{index}"),
            json!({
                "type": "string",
                "description": format!("huge field {index} {}", "s".repeat(1_000))
            }),
        );
    }

    json!({
        "type": "object",
        "properties": properties,
        "required": [],
        "additionalProperties": false
    })
}

/// The same, with a task host wired in (the `task` pass-through).
async fn call_with_task(
    runtime: &ToolRegistry,
    name: &str,
    arguments: Value,
    cwd: &Path,
    task_host: std::sync::Arc<dyn TaskHost>,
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
            action_host: None,
            task_host: Some(task_host),
            browser: None,
            ledger: None,
            origin: ToolCallOrigin::Manual,
            discovery: None,
            delegation: None,
            run_scope: String::new(),
        })
        .await
}

/// The same, with an action host wired in (the `actionRequest` round trip).
async fn call_with_action(
    runtime: &ToolRegistry,
    name: &str,
    arguments: Value,
    cwd: &Path,
    action_host: std::sync::Arc<dyn ActionHost>,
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
            action_host: Some(action_host),
            task_host: None,
            browser: None,
            ledger: None,
            origin: ToolCallOrigin::Manual,
            discovery: None,
            delegation: None,
            run_scope: String::new(),
        })
        .await
}

/// A task host that echoes its arguments — kept only to prove W9b's point that the `tasks` arm
/// never reads `ctx.task_host` any more (the door is the record engine, `src/tools/tasks.rs`).
struct EchoTaskHost;

impl TaskHost for EchoTaskHost {
    fn execute(&self, arguments: Value) -> Result<Value, String> {
        Ok(json!({ "echo": arguments, "tasks": [] }))
    }
}

/// An action host that answers with the recorded choice.
struct AnsweringActionHost;

impl ActionHost for AnsweringActionHost {
    fn request(
        &self,
        request: Value,
    ) -> futures_util::future::BoxFuture<'static, Result<Value, String>> {
        Box::pin(async move {
            Ok(json!({
                "requestId": request.get("question").and_then(Value::as_str).unwrap_or(""),
                "choice": { "kind": "option", "optionId": "b" },
                "source": "owner",
            }))
        })
    }
}

/// An action host that REFUSES. The single form must wrap the host's sentence in TS's
/// `actionRequest owner handler failed: …` prefix (D9), never expose the raw string.
struct RejectingActionHost {
    calls: AtomicUsize,
}

impl ActionHost for RejectingActionHost {
    fn request(
        &self,
        _request: Value,
    ) -> futures_util::future::BoxFuture<'static, Result<Value, String>> {
        self.calls.fetch_add(1, Ordering::SeqCst);

        Box::pin(async move { Err("the owner went offline".to_owned()) })
    }
}

// ---------------------------------------------------------------------------
// The catalogue
// ---------------------------------------------------------------------------

#[test]
fn the_catalogue_lists_every_group_in_the_published_order() {
    let runtime = registry();
    let rows = runtime.summaries();
    let names: Vec<&str> = rows.iter().map(|row| row.name.as_str()).collect();

    assert_eq!(
        rows.len(),
        43,
        "every LISTED runtime, preset, harness and web row: the 48 generated rows minus the five \
         `listed: false` rows this table carries - TS withholds FIVE runtime names with that flag, \
         and W8b/T18 ported `threadDelete`, so the table now mirrors all five"
    );
    assert_eq!(names.len(), 43);
    assert_eq!(rows[0].name, "toolRegistry");
    assert_eq!(names[0], "toolRegistry");

    // R2 (2026-12-20): the WHOLE listed table in published order - the nine re-synced rows slotted
    // at their manifest `order` (knowledge 95, sleep 145, screenshot 255, browser 256, userClick
    // 257, userType 258), plus the R9 userPress/userAttach rows; the five withheld names are gone.
    assert_eq!(
        names,
        vec![
            "toolRegistry",
            "toolRequest",
            "toolList",
            "toolManage",
            "toolCreate",
            "records",
            "tasks",
            "profiles",
            "chapters",
            "locations",
            "knowledge",
            "agentManage",
            "agentResult",
            "delegate",
            "threadFork",
            "actionRequest",
            "sleep",
            "screenshot",
            "browser",
            "userClick",
            "userType",
            "userPress",
            "userAttach",
            "canvas",
            "userDraw",
            "userView",
            "syntax",
            "read",
            "write",
            "edit",
            "files",
            "glob",
            "grep",
            "shell",
            "gitDiff",
            "download",
            "timeNow",
            "textCount",
            "diceRoll",
            "noteSearch",
            "textSummarize",
            "search",
            "fetch",
        ]
    );

    // T7b: the unlisted runtime names are absent from the listing. All five ARE rows in
    // `ENTRIES` and are withheld by `catalogue::UNLISTED` since W8b/T18 ported `threadDelete`
    // (the manifest's fifth `listed: false` runtime name, `tool-manifest.ts:2650`); that line
    // records the port in `README.md`'s "Tool catalogue" parity row, and this line pins only the
    // observable half (the listing never carries any of the five).
    for withheld in [
        "toolCancel",
        "threadDelete",
        "threadSend",
        "threadRead",
        "threadList",
    ] {
        assert!(
            !names.contains(&withheld),
            "`{withheld}` is `listed: false` in the manifest, so the server does not advertise it"
        );
    }

    // Group boundaries: core rows, then presets, then app tools, then the web pair.
    let group_of = |name: &str| {
        rows.iter()
            .find(|row| row.name == name)
            .map(|row| row.group.clone())
            .unwrap_or_default()
    };

    assert_eq!(group_of("threadFork"), "Core tools");
    assert_eq!(group_of("syntax"), "Package presets");
    assert_eq!(group_of("timeNow"), "Harness tools");
    assert_eq!(group_of("search"), "Web search");
    assert_eq!(group_of("fetch"), "Web fetch");

    // Session binding follows the SERVER rule (`harnesses/core.ts:87`). The R2 re-sync's two
    // non-session core rows are the exception the manifest itself states: `sleep` declares no
    // `sessionBound` and `screenshot` declares `sessionBound: false` (the render needs no session),
    // so every OTHER core row is session-bound.
    assert!(
        rows.iter()
            .filter(|row| row.group == "Core tools")
            .filter(|row| row.name != "sleep" && row.name != "screenshot")
            .all(|row| row.session_bound)
    );
    assert!(
        rows.iter()
            .filter(|row| matches!(row.group.as_str(), "Package presets" | "Harness tools"))
            .all(|row| !row.session_bound)
    );
    assert!(
        !rows
            .iter()
            .find(|row| row.name == "sleep")
            .expect("the sleep row")
            .session_bound
            && !rows
                .iter()
                .find(|row| row.name == "screenshot")
                .expect("the screenshot row")
                .session_bound,
        "the two manifest rows that declare no live session mirror it"
    );

    // A4: every core row states `available`, and the HINT is now the honest half. An executable core
    // row carries the session-bound sentence (`harnesses/core.ts:87`); a row this build LISTS but
    // cannot run carries the same capability sentence a call to it answers with, because a row that
    // advertises a capability this server does not have was the defect the audit found.
    let session_hint = "Runs inside a session harness: send a sessionId with the call.";

    // The fifteen core names the runtime stage actually executes (the rest of the group is
    // catalogued-only; T13 added `toolManage`, W5b-ii added `sleep`, W6/T14 added `agentManage`
    // and `agentResult` — the ledger doors, W9a/T19 added `records`, `profiles`, `chapters`
    // and `locations` — the record engine, and W10/T21 added `knowledge` — the article base), so
    // the split below is a stated set rather than an inference.
    let executable_core: Vec<&str> = rows
        .iter()
        .filter(|row| row.group == "Core tools")
        .filter(|row| {
            row.availability.as_ref().and_then(|a| a.hint.as_deref()) == Some(session_hint)
        })
        .map(|row| row.name.as_str())
        .collect();

    assert_eq!(
        executable_core,
        vec![
            "toolRequest",
            "toolList",
            "toolManage",
            "records",
            "tasks",
            "profiles",
            "chapters",
            "locations",
            "knowledge",
            "agentManage",
            "agentResult",
            "delegate",
            "threadFork",
            "actionRequest",
            "sleep"
        ],
        "exactly the core rows this build executes keep the session-bound hint"
    );

    // Two verbatim pins, one per capability family, so a drifted sentence is caught by a literal and
    // not only by the cross-check against execution. W7b/T16 moved the fork family's pin to
    // `records` (the branch runtime landed; `threadFork`'s row now carries the session hint, and
    // the thread rows are `listed: false` so they never reach this table at all); W9a/T19 moved
    // it again to `knowledge`; W10/T21 moved it a third time to `canvas` — the record engine AND
    // the article base landed, so both of those rows carry the session hint like every other
    // executable core row.
    for (name, capability) in [
        (
            "toolRegistry",
            "compiling and registering a tool from editable source (the runtime compiler)",
        ),
        (
            "toolCreate",
            "authoring a new tool body at runtime (the runtime compiler)",
        ),
    ] {
        let row = rows
            .iter()
            .find(|row| row.name == name)
            .unwrap_or_else(|| panic!("{name} is listed"));
        let availability = row
            .availability
            .clone()
            .expect("a core row states availability");

        assert_eq!(availability.state, ToolAvailabilityState::Available);
        assert_eq!(
            availability.hint.as_deref(),
            Some(format!(
                "this server does not support {capability}, so \"{name}\" cannot run here. The capability is on the port list; use the tools that are executable to make progress."
            ).as_str()),
            "{name} advertises the sentence a call to it answers"
        );
    }

    // Every OTHER catalogued-only row states the same shape, and no executable row states it.
    let stated_only: Vec<&str> = rows
        .iter()
        .filter(|row| {
            row.availability
                .as_ref()
                .and_then(|a| a.hint.as_deref())
                .is_some_and(|hint| hint.starts_with("this server does not support"))
        })
        .map(|row| row.name.as_str())
        .collect();

    assert_eq!(
        stated_only,
        vec![
            "toolRegistry",
            "toolCreate",
            // W9a/T19: `records`, `profiles`, `chapters` and `locations` LEFT this list — the
            // record engine landed, so all four rows are Live with the session-bound hint above.
            // W6/T14: `agentManage` and `agentResult` LEFT this list — the invocation ledger
            // landed, so both rows are Live with the session-bound hint above.
            // W7/T15: `delegate` LEFT it the same way — the nested-run runtime landed.
            // W7b/T16: `threadFork` LEFT it the same way — the branch runtime landed.
            // W10/T21: `knowledge` LEFT it the same way — the article base landed.
            // W11/T22: `canvas`, `userDraw` and `userView` LEFT it the same way — the canvas
            // family landed (the synthetic no-posture fixture keeps them Unconfigured, exactly
            // like the browser rows).
        ],
        "the catalogued-only rows in listing order - and only they - advertise the missing capability"
    );

    // THE POSTURE ROWS (W3/W4 + W11): the browser rows and canvas rows are Core rows whose
    // availability tracks the supplied options posture. This synthetic fixture forces both to
    // None, so all nine are Unconfigured with their dependency-surface hints. Production always
    // supplies both postures; the controlled environment tests below pin the available states.
    let posture_row = |name: &str| {
        name == "screenshot"
            || name == "browser"
            || name == "userClick"
            || name == "userType"
            || name == "userPress"
            || name == "userAttach"
            || name == "canvas"
            || name == "userDraw"
            || name == "userView"
    };

    for row in rows
        .iter()
        .filter(|row| row.group == "Core tools")
        .filter(|row| !posture_row(&row.name))
    {
        let availability = row
            .availability
            .clone()
            .expect("a core row states availability");

        assert_eq!(availability.state, ToolAvailabilityState::Available);
        assert!(
            availability.hint.is_some(),
            "{} states a hint, never an empty availability block",
            row.name
        );
    }

    // W4/R9: all SIX browser rows carry the one unconfigured block — state, environment and
    // the verbatim hint (the string the dispatch refusal answers with).
    for name in [
        "screenshot",
        "browser",
        "userClick",
        "userType",
        "userPress",
        "userAttach",
    ] {
        let row = rows.iter().find(|row| row.name == name).expect("a row");
        let availability = row
            .availability
            .clone()
            .expect("a browser row states availability");

        assert_eq!(availability.state, ToolAvailabilityState::Unconfigured);
        assert_eq!(
            availability.environment,
            Some(vec![
                "HARNESS_BROWSER_EXECUTABLE".to_owned(),
                "HARNESS_BROWSER_ENDPOINT".to_owned(),
            ]),
            "the unconfigured row names the variables that would configure it"
        );
        assert_eq!(
            availability.hint.as_deref(),
            Some(typecrate_harness::tools::BROWSER_UNCONFIGURED_HINT),
            "{name}: the hint is the one string the dispatch refusal answers with"
        );
    }

    for row in rows.iter().filter(|row| row.group == "Package presets") {
        assert!(row.availability.is_none(), "{} states nothing", row.name);
    }

    // Visibilities match the manifest, including the demoted rows.
    let visibility = |name: &str| {
        rows.iter()
            .find(|row| row.name == name)
            .map(|row| row.visibility)
            .expect("a row")
    };

    assert_eq!(visibility("toolRequest"), ToolVisibility::Core);
    assert_eq!(visibility("tasks"), ToolVisibility::Core);
    assert_eq!(visibility("read"), ToolVisibility::Core);
    assert_eq!(visibility("files"), ToolVisibility::Searchable);
    assert_eq!(visibility("toolList"), ToolVisibility::Searchable);

    // Tags come from the same table the TS runtime registers.
    let tags = |name: &str| {
        rows.iter()
            .find(|row| row.name == name)
            .map(|row| row.tags.clone())
            .unwrap_or_default()
    };

    assert_eq!(tags("timeNow"), vec!["time", "clock", "date"]);
    assert_eq!(
        tags("grep"),
        vec!["files", "grep", "search", "content", "regex", "filesystem"]
    );
    assert_eq!(tags("shell"), vec!["shell", "command", "process"]);

    // R2 (2026-12-20): every re-synced row is a Core-group SEARCHABLE row, and the two capability
    // families state their manifest tags (the pins `knowledge.md`'s catalogue section describes).
    for name in [
        "knowledge",
        "sleep",
        "screenshot",
        "browser",
        "userClick",
        "userType",
        "userPress",
        "userAttach",
        "canvas",
        "userDraw",
        "userView",
    ] {
        assert_eq!(group_of(name), "Core tools", "{name} is a runtime row");
        assert_eq!(visibility(name), ToolVisibility::Searchable, "{name}");
    }

    assert_eq!(
        tags("canvas"),
        vec![
            "canvas", "draw", "paint", "sketch", "diagram", "surface", "instance", "open", "visual"
        ]
    );
    assert_eq!(
        tags("sleep"),
        vec![
            "sleep", "wait", "delay", "timer", "pause", "seconds", "time"
        ]
    );
}

/// A4: the row a client reads and the call the client makes must tell ONE story.
///
/// Every advertised row whose `availability.hint` names a missing capability must answer a call to
/// that tool with that exact sentence inside the failed-call body, and no row that does NOT name one
/// may ever answer with it. The hint and the refusal come from the same function
/// (`tools::missing_capability_hint`); this test is the half that proves it, because a shared helper
/// can still be bypassed by a second call site.
#[tokio::test]
async fn every_advertised_availability_hint_agrees_with_what_execution_answers() {
    let runtime = registry();
    let fixture = Fixture::new("hint-parity");

    for row in runtime.summaries() {
        let hint = row
            .availability
            .as_ref()
            .and_then(|availability| availability.hint.clone())
            .unwrap_or_default();

        let outcome = call(&runtime, &row.name, json!({}), &fixture.directory).await;

        if hint.starts_with("this server does not support ") {
            assert!(
                !outcome.ok,
                "{} advertises a missing capability, so the call cannot succeed",
                row.name
            );
            assert_eq!(
                outcome.content,
                format!("Tool \"{}\" failed: {hint}", row.name),
                "{} answers the sentence its row advertises, byte for byte",
                row.name
            );
        } else {
            assert!(
                !outcome.content.contains("this server does not support"),
                "{} is executable, yet execution answered with the capability refusal: {}",
                row.name,
                outcome.content
            );
        }
    }
}

#[test]
fn the_identified_read_carries_the_schema_and_the_execution_gate() {
    let runtime = registry();

    let edit = runtime.detail("edit").expect("a catalogued row");

    assert_eq!(
        edit.summary.description,
        catalogue::find("edit").expect("row").description
    );
    assert_eq!(
        edit.parameters
            .as_ref()
            .expect("a schema")
            .pointer("/properties/edits/items/required")
            .expect("the item's required list"),
        &json!(["path", "oldString", "newString"])
    );
    assert!(edit.execution.manual, "every live entry is manual-executed");
    assert_eq!(
        serde_json::to_value(edit.execution.scope).expect("the scope spelling"),
        json!("global")
    );

    let task = runtime.detail("tasks").expect("a catalogued row");

    assert_eq!(
        serde_json::to_value(task.execution.scope).expect("the scope spelling"),
        json!("session_required")
    );

    assert!(runtime.detail("notATool").is_none());
}

#[test]
fn a_keyless_host_reports_search_available_and_never_leaks_a_credential() {
    let keyless = registry();
    let search = keyless
        .summaries()
        .into_iter()
        .find(|row| row.name == "search")
        .expect("a search row");
    let availability = search
        .availability
        .clone()
        .expect("search always states it");

    assert_eq!(availability.state, ToolAvailabilityState::Available);
    assert_eq!(
        availability.environment, None,
        "the search row names the vault credential source, not process variables"
    );
    assert_eq!(availability.hint, None);

    let configured = ToolRegistry::with_options(Options {
        web_keys: typecrate_harness::tools::web::WebKeys {
            exa: Some("super-secret".to_owned()),
            tavily: None,
            linkup: None,
            // The published provider endpoints; only the key's effect on availability is under
            // test here.
            endpoint_base: None,
            // The download SSRF/DNS seams override a production lookup; a catalogue test has none.
            ..typecrate_harness::tools::web::WebKeys::default()
        },
        fetch_enabled: false,
        ..Options::default()
    });
    let configured_search = configured
        .summaries()
        .into_iter()
        .find(|row| row.name == "search")
        .expect("a search row");

    assert_eq!(
        configured_search
            .availability
            .as_ref()
            .expect("availability")
            .state,
        ToolAvailabilityState::Available
    );

    let fetch = configured
        .summaries()
        .into_iter()
        .find(|row| row.name == "fetch")
        .expect("a fetch row");
    let fetch_availability = fetch.availability.clone().expect("fetch always states it");

    assert_eq!(
        fetch_availability.state,
        ToolAvailabilityState::Unconfigured
    );
    assert_eq!(
        fetch_availability.environment,
        Some(vec!["EXA_API_KEY".to_owned(), "LINKUP_API_KEY".to_owned()])
    );

    let document = serde_json::to_string(&configured.summaries()).expect("rows serialize");

    assert!(
        !document.contains("super-secret"),
        "names only, never values"
    );
}

#[tokio::test]
async fn the_default_environment_enables_browser_canvas_and_search() {
    let runtime = default_registry();
    let rows = runtime.summaries();
    let default_rows = [
        "screenshot",
        "browser",
        "userClick",
        "userType",
        "userPress",
        "userAttach",
        "canvas",
        "userDraw",
        "userView",
        "search",
    ];

    assert_eq!(
        default_rows
            .iter()
            .map(|name| {
                let entry = catalogue::find(name).expect("a catalogue row");
                let row = rows.iter().find(|row| row.name == *name).expect("a row");
                let availability = row.availability.clone().expect("availability");

                assert_eq!(
                    typecrate_harness::tools::registration_of(runtime.options(), entry),
                    typecrate_harness::tools::Registration::Live,
                    "{name} is registered by default"
                );
                assert_eq!(
                    availability.state,
                    ToolAvailabilityState::Available,
                    "{name} is available by default"
                );

                *name
            })
            .collect::<Vec<_>>(),
        default_rows
    );

    // Search is core-enabled independently of its optional provider key. The browser/canvas rows
    // remain searchable grants rather than standing declarations.
    let declared = runtime.declarations(&ToolPolicy::default());
    assert!(declared.iter().any(|decl| decl.name == "search"));
    for name in ["browser", "canvas"] {
        assert!(
            !declared.iter().any(|decl| decl.name == name),
            "{name} remains a searchable grant"
        );
    }

    let keyless = call(
        &runtime,
        "search",
        json!({ "query": "Rust ownership" }),
        Path::new("."),
    )
    .await;

    assert!(!keyless.ok);
    assert_eq!(
        keyless.error.as_deref(),
        Some(
            "Tool \"search\" failed: Web search has no usable Exa key in config/vault/generated/services-exa.json. Export it with `yarn workspace @config/vault export -- --consumer services-exa`, then restart the harness through `yarn workspace @typecrate/harness start` (a direct `cargo run` must export first)."
        )
    );
}

#[test]
fn the_removed_browser_and_canvas_switches_do_not_disable_rows() {
    let mut env = BTreeMap::new();
    env.insert("HARNESS_BROWSER".to_owned(), "0".to_owned());
    env.insert("HARNESS_CANVAS".to_owned(), "malformed".to_owned());
    let runtime = registry_from_env(env);
    let rows = runtime.summaries();

    for name in [
        "screenshot",
        "browser",
        "userClick",
        "userType",
        "userPress",
        "userAttach",
        "canvas",
        "userDraw",
        "userView",
        "search",
    ] {
        let entry = catalogue::find(name).expect("a catalogue row");
        let row = rows.iter().find(|row| row.name == name).expect("a row");
        let availability = row.availability.clone().expect("availability");

        assert_eq!(
            typecrate_harness::tools::registration_of(runtime.options(), entry),
            typecrate_harness::tools::Registration::Live,
            "{name} ignores the removed switch"
        );
        assert_eq!(
            availability.state,
            ToolAvailabilityState::Available,
            "{name} ignores the removed switch"
        );
    }

    assert!(runtime.browser_hosts().is_some());
    assert!(runtime.canvas_hosts().is_some());

    // UI/session withholding changes the model's view without unregistering the host row.
    let withheld = ToolPolicy {
        enabled: vec!["browser".to_owned(), "canvas".to_owned()],
        withheld: vec!["browser".to_owned(), "canvas".to_owned()],
        ..ToolPolicy::default()
    };
    let offered = runtime.declarations(&withheld);
    for name in ["browser", "canvas"] {
        assert!(
            !offered.iter().any(|declaration| declaration.name == name),
            "{name} stays out of the withheld model view"
        );
    }
}

#[test]
fn declarations_are_catalogue_ordered_and_follow_the_policy() {
    let runtime = registry();
    let policy = ToolPolicy {
        enabled: vec!["shell".to_owned()],
        declared: vec!["read".to_owned(), "grep".to_owned()],
        created: vec!["customTool".to_owned()],
        subagents: vec!["summarizer".to_owned()],
        withheld: Vec::new(),
    };

    let declarations = runtime.declarations(&policy);
    let names: Vec<&str> = declarations.iter().map(|decl| decl.name.as_str()).collect();

    assert!(names.contains(&"shell"), "enabled");
    assert!(names.contains(&"read"), "declared");
    assert!(names.contains(&"toolRequest"), "always declared");
    assert!(names.contains(&"tasks"), "always declared");
    // W7/T15 flipped `delegate`: the nested-run runtime landed, so a subagent roster BUYS the
    // declaration (the live projection carries the legal-targets enum). The same rule covers every
    // name still in `MISSING_CAPABILITY` - including one the model ENABLED, which is the case that
    // used to reach a declaration through `policy.enabled`.
    assert!(
        names.contains(&"delegate"),
        "a delegating roster declares the door"
    );
    assert!(
        !names.contains(&"customTool"),
        "a created tool is appended by the store"
    );
    assert!(
        !names.contains(&"files"),
        "searchable waits for toolRequest"
    );

    let enabled_but_unexecutable = ToolPolicy {
        enabled: vec!["canvas".to_owned(), "threadRead".to_owned()],
        ..ToolPolicy::default()
    };
    let offered = runtime.declarations(&enabled_but_unexecutable);

    // W8/T17: `threadRead` LEFT the missing-capability list, so the flipped row now EXECUTES here
    // and its core rule declares it — the enabled-but-unexecutable case is `canvas` alone
    // (W9a/T19 flipped `profiles` and W10/T21 flipped `knowledge`, the previous examples, when
    // the record engine and the article base landed).
    assert!(
        offered.iter().any(|decl| decl.name == "threadRead"),
        "the flipped read door is declared by the core rule: {:?}",
        offered.iter().map(|decl| &decl.name).collect::<Vec<_>>()
    );
    assert!(
        !offered.iter().any(|decl| decl.name == "canvas"),
        "an enabled tool this build cannot execute is offered to neither the model nor toolRequest"
    );
    assert!(
        offered.iter().any(|decl| decl.name == "toolRequest"),
        "the executable core pair is still offered, so the filter is per-row"
    );

    // Catalogue order, never policy order, so the same set sends the same bytes.
    let position = |name: &str| names.iter().position(|row| *row == name).expect("declared");

    assert!(position("read") < position("grep"));
    assert!(position("grep") < position("shell"));

    for name in names.iter() {
        let declaration = declarations
            .iter()
            .find(|decl| decl.name == *name)
            .expect("a declaration");

        assert!(!declaration.description.is_empty());
        assert!(
            declaration.parameters.is_some(),
            "{name} carries its schema"
        );
    }

    // No subagents: `delegate` is not offered.
    let alone = runtime.declarations(&ToolPolicy::default());

    assert!(!alone.iter().any(|decl| decl.name == "delegate"));
}

// ---------------------------------------------------------------------------
// The file tools
// ---------------------------------------------------------------------------

#[tokio::test]
async fn write_then_read_then_edit_round_trip_is_the_published_shape() {
    let runtime = registry();
    let fixture = Fixture::new("files-round-trip");

    let written = call(
        &runtime,
        "write",
        json!({ "files": [{ "path": "notes/a.txt", "content": "one\ntwo\n" }] }),
        &fixture.directory,
    )
    .await;

    assert!(written.ok, "{}", written.error.unwrap_or_default());

    let entries: Vec<Value> =
        serde_json::from_str(&written.content).expect("the write result is JSON");

    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0]["bytes"], json!(8));
    assert!(
        entries[0]["path"]
            .as_str()
            .unwrap_or_default()
            .ends_with("a.txt"),
        "the entry names the file it wrote"
    );

    let read = call(
        &runtime,
        "read",
        json!({ "paths": ["notes/a.txt"] }),
        &fixture.directory,
    )
    .await;
    let document: Value = serde_json::from_str(&read.content).expect("the read result is JSON");

    assert_eq!(document["files"][0]["content"], json!("one\ntwo\n"));
    assert_eq!(document["files"][0]["startLine"], json!(1));
    assert_eq!(document["files"][0]["endLine"], json!(2));
    assert_eq!(document["files"][0]["truncated"], json!(false));
    assert_eq!(document["files"][0]["nextLine"], Value::Null);
    assert_eq!(document["contentBudget"], json!(32_768));
    assert_eq!(document["bytes"], json!(8));

    let edited = call(
        &runtime,
        "edit",
        json!({ "edits": [{ "path": "notes/a.txt", "oldString": "two", "newString": "THREE" }] }),
        &fixture.directory,
    )
    .await;
    let edits: Value = serde_json::from_str(&edited.content).expect("the edit result is JSON");

    assert_eq!(edits[0]["replacements"], json!(1));
    // "one\nTHREE\n" is the file's final size: the edit changed 3 bytes of text, and `bytes`
    // reports the file, not the delta.
    assert_eq!(edits[0]["bytes"], json!(10));
    assert!(
        edited.content.contains("notes"),
        "the entry names the file it changed"
    );
    assert_eq!(
        std::fs::read_to_string(fixture.directory.join("notes/a.txt")).expect("the file exists"),
        "one\nTHREE\n"
    );
    assert_eq!(
        edits[0]["path"]
            .as_str()
            .unwrap_or_default()
            .rsplit(['\\', '/'])
            .next(),
        Some("a.txt"),
        "the entry names the file it changed"
    );

    // A CRLF file is matched through the LF view (`edit.tool.ts:309` `matchView`): the
    // documented caller habit - write oldString with `\n` even for a CRLF file - works, and
    // the file's OWN endings survive the write.
    fixture.write("windows.txt", "first\r\nsecond\r\n");

    let crlf = call(
        &runtime,
        "edit",
        json!({ "edits": [{
            "path": "windows.txt",
            "oldString": "first\nsecond",
            "newString": "ONE\nTWO"
        }] }),
        &fixture.directory,
    )
    .await;
    let crlf_edits: Value = serde_json::from_str(&crlf.content).expect("the edit result is JSON");

    assert!(crlf.ok, "{}", crlf.error.unwrap_or_default());
    assert_eq!(crlf_edits[0]["replacements"], json!(1));
    assert_eq!(crlf_edits[0]["bytes"], json!(10));
    assert!(
        crlf_edits[0].get("match").is_none(),
        "the LF view is byte-exact, so no fallback tier is reported"
    );
    assert_eq!(
        std::fs::read_to_string(fixture.directory.join("windows.txt")).expect("the file exists"),
        "ONE\r\nTWO\r\n",
        "the replacement took the matched region's CRLF endings"
    );

    // The same target twice in one batch is refused BEFORE anything is written, because the
    // second write would silently win (`write.tool.ts:158-168`). The two spellings differ
    // only by a `./` prefix, which is exactly the collision identity checking exists for.
    let twice = call(
        &runtime,
        "write",
        json!({ "files": [
            { "path": "twice.txt", "content": "a" },
            { "path": "./twice.txt", "content": "b" },
        ] }),
        &fixture.directory,
    )
    .await;
    let refusal = twice.error.clone().unwrap_or_default();

    assert!(!twice.ok);
    assert!(
        refusal.starts_with("Tool \"write\" failed: write received the same target path twice ("),
        "the sentence names the resolved target: {refusal}"
    );
    assert!(
        !fixture.directory.join("twice.txt").exists(),
        "a rejected batch writes nothing"
    );
}

#[tokio::test]
async fn read_reports_a_missing_file_per_entry_and_refuses_a_directory() {
    let runtime = registry();
    let fixture = Fixture::new("read-missing");

    fixture.write("here.txt", "present\n");

    let outcome = call(
        &runtime,
        "read",
        json!({ "paths": ["here.txt", "gone.txt"] }),
        &fixture.directory,
    )
    .await;
    let document: Value = serde_json::from_str(&outcome.content).expect("the read result is JSON");

    assert!(
        outcome.ok,
        "a missing file is a per-entry answer, not a failure"
    );
    assert_eq!(document["files"][0]["error"], Value::Null);
    assert_eq!(document["files"][1]["error"]["code"], json!("ENOENT"));
    assert_eq!(
        document["files"][1]["error"]["message"],
        json!("read could not find \"gone.txt\": no such file or directory (ENOENT).")
    );
    assert_eq!(document["files"][1]["bytes"], json!(0));

    let directory = call(
        &runtime,
        "read",
        json!({ "paths": ["."] }),
        &fixture.directory,
    )
    .await;

    assert!(!directory.ok);
    assert!(
        directory
            .error
            .unwrap_or_default()
            .contains("it is a directory, not a file. Use fileList to list its entries")
    );

    let no_paths = call(&runtime, "read", json!({ "paths": [] }), &fixture.directory).await;

    assert!(!no_paths.ok);
    assert_eq!(
        no_paths.error.as_deref(),
        Some(
            "Tool \"read\" failed: read received an empty paths array; pass at least one file path."
        )
    );
}

#[tokio::test]
async fn a_read_window_pages_by_line_and_reports_where_to_resume() {
    let runtime = registry();
    let fixture = Fixture::new("read-window");
    let text = (1..=10)
        .map(|line| format!("line {line}\n"))
        .collect::<String>();

    fixture.write("ten.txt", &text);

    let outcome = call(
        &runtime,
        "read",
        json!({ "paths": [{ "path": "ten.txt", "startLine": 4, "maxLines": 2 }] }),
        &fixture.directory,
    )
    .await;
    let document: Value = serde_json::from_str(&outcome.content).expect("JSON");
    let entry = &document["files"][0];

    assert_eq!(entry["content"], json!("line 4\nline 5\n"));
    assert_eq!(entry["startLine"], json!(4));
    assert_eq!(entry["endLine"], json!(5));
    assert_eq!(entry["truncated"], json!(true));
    assert_eq!(entry["nextLine"], json!(6));
    assert_eq!(entry["nextColumn"], json!(0));
}

#[tokio::test]
async fn an_ambiguous_edit_is_refused_and_replace_all_applies() {
    let runtime = registry();
    let fixture = Fixture::new("edit-ambiguous");

    fixture.write("dup.txt", "x\nx\n");

    let ambiguous = call(
        &runtime,
        "edit",
        json!({ "edits": [{ "path": "dup.txt", "oldString": "x", "newString": "y" }] }),
        &fixture.directory,
    )
    .await;

    assert!(!ambiguous.ok);
    assert!(
        ambiguous
            .error
            .unwrap_or_default()
            .contains("found 2 matches for oldString")
    );

    let all = call(
        &runtime,
        "edit",
        json!({ "edits": [{ "path": "dup.txt", "oldString": "x", "newString": "y", "replaceAll": true }] }),
        &fixture.directory,
    )
    .await;
    let edits: Value = serde_json::from_str(&all.content).expect("JSON");

    assert_eq!(edits[0]["replacements"], json!(2));
    assert_eq!(
        std::fs::read_to_string(fixture.directory.join("dup.txt")).expect("the file exists"),
        "y\ny\n"
    );

    let missing = call(
        &runtime,
        "edit",
        json!({ "edits": [{ "path": "nope.txt", "oldString": "a", "newString": "b" }] }),
        &fixture.directory,
    )
    .await;

    assert!(!missing.ok);
    assert!(
        missing
            .error
            .unwrap_or_default()
            .contains("edit could not read")
    );
}

#[tokio::test]
async fn file_list_pages_prefixes_and_marks_directories() {
    let runtime = registry();
    let fixture = Fixture::new("file-list");

    fixture.write("src/a.ts", "a");
    fixture.write("src/b.ts", "b");
    fixture.write("src/nested/c.ts", "c");
    fixture.write("top.md", "t");

    let outcome = call(
        &runtime,
        "files",
        json!({ "paths": ["src", "."] }),
        &fixture.directory,
    )
    .await;
    let document: Value = serde_json::from_str(&outcome.content).expect("JSON");
    let entries: Vec<&str> = document["entries"]
        .as_array()
        .expect("an array")
        .iter()
        .filter_map(Value::as_str)
        .collect();

    // Directories are visited in CALLER order and each listing is sorted by code point
    // (`fileList.tool.ts` ORDERING). `"."` contributes no prefix, so the default listing shows
    // bare names; a directory entry ends with a slash so it is distinguishable.
    assert_eq!(
        entries,
        vec!["src/a.ts", "src/b.ts", "src/nested/", "src/", "top.md"]
    );
    assert_eq!(document["limit"], json!(200));
    assert_eq!(document["contentBudget"], json!(32_768));

    let paged = call(
        &runtime,
        "files",
        json!({ "paths": ["src"], "limit": 1, "offset": 1 }),
        &fixture.directory,
    )
    .await;
    let page: Value = serde_json::from_str(&paged.content).expect("JSON");

    assert_eq!(page["entries"], json!(["src/b.ts"]));
    assert_eq!(page["truncated"], json!(true));
    assert_eq!(page["nextOffset"], json!(2));

    let missing = call(
        &runtime,
        "files",
        json!({ "paths": ["gone"] }),
        &fixture.directory,
    )
    .await;

    assert!(!missing.ok);
    assert!(
        missing
            .error
            .unwrap_or_default()
            .contains("fileList could not list")
    );
}

#[tokio::test]
async fn glob_matches_excludes_pages_and_echoes_the_patterns() {
    let runtime = registry();
    let fixture = Fixture::new("glob");

    fixture.write("src/a.ts", "a");
    fixture.write("src/a.test.ts", "a");
    fixture.write("src/b.tsx", "b");
    fixture.write("README.md", "r");

    let outcome = call(
        &runtime,
        "glob",
        json!({ "patterns": ["**/*.ts", "!**/*.test.ts"] }),
        &fixture.directory,
    )
    .await;
    let document: Value = serde_json::from_str(&outcome.content).expect("JSON");

    // Walk order, posix separators, prefixed by the root that found them: the root's own file
    // comes before the subdirectory's (`glob.ts:393` yields walk order).
    assert_eq!(document["files"], json!(["src/a.ts"]));
    assert_eq!(document["truncated"], json!(false));
    assert_eq!(document["nextOffset"], Value::Null);
    assert_eq!(document["limit"], json!(100));
    assert_eq!(document["stopReason"], json!("complete"));
    assert_eq!(document["partial"], json!(false));
    assert_eq!(document["patterns"], json!(["**/*.ts", "!**/*.test.ts"]));
    assert_eq!(document["searched"]["roots"], json!(1));
    assert_eq!(
        document["searched"]["inScope"].as_u64().expect("a count"),
        4,
        "every walked file is in scope, whether or not the patterns selected it"
    );
    assert_eq!(document["excluded"]["ignoreFilesParsed"], json!(0));
    assert!(
        document.get("note").is_none(),
        "a clean listing states nothing extra"
    );

    let paged = call(
        &runtime,
        "glob",
        json!({ "patterns": ["**/*"], "maxResults": 2 }),
        &fixture.directory,
    )
    .await;
    let page: Value = serde_json::from_str(&paged.content).expect("JSON");

    assert_eq!(page["files"].as_array().expect("an array").len(), 2);
    assert_eq!(page["truncated"], json!(true));
    assert_eq!(page["nextOffset"], json!(2));
    assert_eq!(page["stopReason"], json!("resultCap"));

    let brace = call(
        &runtime,
        "glob",
        json!({ "patterns": ["**/*.{md,tsx}"] }),
        &fixture.directory,
    )
    .await;
    let braces: Value = serde_json::from_str(&brace.content).expect("JSON");

    assert_eq!(braces["files"], json!(["README.md", "src/b.tsx"]));

    // A root that does not exist is a HARD error naming the fix, never an empty listing: a
    // typo must be told apart from a clean tree (`search.ts:268` `rootErrorMessage`).
    let missing_root = call(
        &runtime,
        "glob",
        json!({ "paths": ["gone"] }),
        &fixture.directory,
    )
    .await;
    let refusal = missing_root.error.clone().unwrap_or_default();

    assert!(!missing_root.ok);
    assert!(
        refusal.starts_with(
            "Tool \"glob\" failed: glob path \"gone\" does not exist. Roots are resolved \
             against the working directory ("
        ),
        "the sentence names the path and the working directory to check: {refusal}"
    );
    assert!(
        refusal.contains("list the parent with fileList"),
        "and the action the model can take: {refusal}"
    );

    // An empty `paths`/`patterns` array is refused rather than defaulted, because "match
    // nothing" would read as "this file does not exist" (`search.ts:532-553`).
    let empty_roots = call(&runtime, "glob", json!({ "paths": [] }), &fixture.directory).await;

    assert_eq!(
        empty_roots.error.as_deref(),
        Some(
            "Tool \"glob\" failed: glob received an empty paths array. Omit paths to use the default (\".\")."
        )
    );

    let empty_patterns = call(
        &runtime,
        "glob",
        json!({ "patterns": [] }),
        &fixture.directory,
    )
    .await;

    assert_eq!(
        empty_patterns.error.as_deref(),
        Some(
            "Tool \"glob\" failed: glob received an empty patterns array. Omit patterns to use the default (\"**/*\")."
        )
    );

    // A FILE root is presented exactly as the caller typed it - no doubled basename - and is
    // filtered on both the bare name and that spelling (`search.ts:341-363`).
    let file_root = call(
        &runtime,
        "glob",
        json!({ "paths": ["src/a.ts"], "patterns": ["*.ts"] }),
        &fixture.directory,
    )
    .await;
    let single: Value = serde_json::from_str(&file_root.content).expect("JSON");

    assert_eq!(single["files"], json!(["src/a.ts"]));
    assert_eq!(single["searched"]["roots"], json!(1));
    assert_eq!(single["searched"]["inScope"], json!(1));

    // `join` collapses a `.` segment and a trailing separator, so "./src/" names the same
    // files with the SAME prefix as "src" (`search.ts:391-394`).
    let dotted = call(
        &runtime,
        "glob",
        json!({ "paths": ["./src/"], "patterns": ["*.tsx"] }),
        &fixture.directory,
    )
    .await;
    let collapsed: Value = serde_json::from_str(&dotted.content).expect("JSON");

    assert_eq!(collapsed["files"], json!(["src/b.tsx"]));
}

#[tokio::test]
async fn grep_answers_all_three_output_modes_with_context() {
    let runtime = registry();
    let fixture = Fixture::new("grep");

    fixture.write("src/a.ts", "first\nNEEDLE here\nthird\n");
    fixture.write("src/b.ts", "nothing\nNEEDLE two\nNEEDLE three\n");

    let content = call(
        &runtime,
        "grep",
        json!({ "pattern": "NEEDLE" }),
        &fixture.directory,
    )
    .await;
    let document: Value = serde_json::from_str(&content.content).expect("JSON");

    assert_eq!(document["output"], json!("content"));
    assert_eq!(document["matches"][0]["path"], json!("src/a.ts"));
    assert_eq!(document["matches"][0]["line"], json!(2));
    assert_eq!(document["matches"][0]["text"], json!("NEEDLE here"));
    assert_eq!(document["matches"][0]["textTruncated"], json!(false));
    assert_eq!(document["matches"].as_array().expect("an array").len(), 3);
    assert_eq!(document["stopReason"], json!("complete"));
    assert_eq!(document["searched"]["scanned"], json!(2));
    assert_eq!(document["skipped"]["binary"], json!(0));

    let files = call(
        &runtime,
        "grep",
        json!({ "pattern": "NEEDLE", "output": "files" }),
        &fixture.directory,
    )
    .await;
    let found: Value = serde_json::from_str(&files.content).expect("JSON");

    assert_eq!(
        found["matches"][0],
        json!({ "path": "src/a.ts", "matchCount": null })
    );
    assert_eq!(found["matches"].as_array().expect("an array").len(), 2);

    let counts = call(
        &runtime,
        "grep",
        json!({ "pattern": "NEEDLE", "output": "count" }),
        &fixture.directory,
    )
    .await;
    let tallies: Value = serde_json::from_str(&counts.content).expect("JSON");

    assert_eq!(
        tallies["matches"][0],
        json!({ "path": "src/a.ts", "matchCount": 1 })
    );
    assert_eq!(
        tallies["matches"][1],
        json!({ "path": "src/b.ts", "matchCount": 2 })
    );

    let with_context = call(
        &runtime,
        "grep",
        json!({ "pattern": "NEEDLE two", "context": 1 }),
        &fixture.directory,
    )
    .await;
    let context_document: Value = serde_json::from_str(&with_context.content).expect("JSON");

    assert_eq!(
        context_document["matches"][0]["contextBefore"],
        json!(["nothing"])
    );
    assert_eq!(
        context_document["matches"][0]["contextAfter"],
        json!(["NEEDLE three"])
    );

    let scoped = call(
        &runtime,
        "grep",
        json!({ "pattern": "NEEDLE", "patterns": ["**/a.ts"] }),
        &fixture.directory,
    )
    .await;
    let scoped_document: Value = serde_json::from_str(&scoped.content).expect("JSON");

    assert_eq!(
        scoped_document["matches"]
            .as_array()
            .expect("an array")
            .len(),
        1
    );

    // A FILE root is displayed exactly as typed: `paths: ["src/a.ts"]` answers about
    // `src/a.ts`, never about a doubled `src/a.ts/src/a.ts` (`search.ts:341-363`).
    let one_file = call(
        &runtime,
        "grep",
        json!({ "pattern": "NEEDLE", "paths": ["src/a.ts"] }),
        &fixture.directory,
    )
    .await;
    let single: Value = serde_json::from_str(&one_file.content).expect("JSON");

    assert_eq!(
        single["matches"]
            .as_array()
            .expect("an array")
            .iter()
            .map(|hit| hit["path"].clone())
            .collect::<Vec<_>>(),
        vec![json!("src/a.ts")],
        "one root, one spelling"
    );
    assert_eq!(single["searched"]["roots"], json!(1));
    assert_eq!(single["searched"]["scanned"], json!(1));

    let bad_flag = call(
        &runtime,
        "grep",
        json!({ "pattern": "x", "flags": "z" }),
        &fixture.directory,
    )
    .await;

    assert!(!bad_flag.ok);
    assert_eq!(
        bad_flag.error.as_deref(),
        Some(
            "Tool \"grep\" failed: grep flags accepts only the JavaScript flag letters \
             \"dgimsuyv\" (\"i\" for case-insensitive is the usual one); got \"z\"."
        )
    );

    // T18-F9: a repeated flag is `Invalid flags` in JavaScript, so it is refused rather than
    // silently collapsed into one inline flag.
    let duplicate_flag = call(
        &runtime,
        "grep",
        json!({ "pattern": "x", "flags": "ii" }),
        &fixture.directory,
    )
    .await;

    assert!(!duplicate_flag.ok);
    assert_eq!(
        duplicate_flag.error.as_deref(),
        Some(
            "Tool \"grep\" failed: grep flags repeats the \"i\" flag; a JavaScript flag letter \
             may appear at most once (got \"ii\")."
        )
    );

    // THE ENGINE IS RUST'S `regex`, NOT V8 (stated in knowledge.md / docs/parity.md): lookaround and
    // backreferences are unsupported, so the call FAILS with the engine's parse error instead of
    // matching something subtly different. This is a deliberate, documented delta.
    for javascript_only in ["(?=x)", "(?<=x)", "(x)\\1"] {
        let refused = call(
            &runtime,
            "grep",
            json!({ "pattern": javascript_only }),
            &fixture.directory,
        )
        .await;

        assert!(
            !refused.ok,
            "`{javascript_only}` cannot compile on the Rust engine"
        );
        assert!(
            refused
                .error
                .as_deref()
                .is_some_and(|error| error.starts_with(&format!(
                    "Tool \"grep\" failed: grep could not compile pattern \"{javascript_only}\": regex parse error:"
                ))),
            "the refusal names the pattern and the parser: {:?}",
            refused.error
        );
    }

    // Every letter TS admits is admitted here, including the ones that change nothing for
    // a per-line test (`d`, `v`), so a ripgrep-trained caller is not punished for them.
    for flags in ["d", "g", "i", "m", "s", "u", "y", "v", "gi"] {
        let accepted = call(
            &runtime,
            "grep",
            json!({ "pattern": "nothing-matches-this", "flags": flags, "paths": ["src"] }),
            &fixture.directory,
        )
        .await;

        assert!(
            accepted.ok,
            "\"{flags}\" is a JavaScript flag set: {}",
            accepted.error.unwrap_or_default()
        );
    }
}

#[tokio::test]
async fn paths_resolve_against_the_cwd_and_reject_nul() {
    let runtime = registry();
    let fixture = Fixture::new("path-rules");

    let absolute = fixture.write("abs.txt", "absolute\n");

    let read = call(
        &runtime,
        "read",
        // An absolute path OUTSIDE the cwd is legal: the TS tools are unsandboxed and a
        // workspace agent reads real paths.
        json!({ "paths": [absolute.to_string_lossy()] }),
        &fixture.directory,
    )
    .await;

    assert!(read.ok, "{}", read.error.unwrap_or_default());

    let nul = call(
        &runtime,
        "read",
        json!({ "paths": ["bad\0path"] }),
        &fixture.directory,
    )
    .await;

    assert!(!nul.ok);
    assert_eq!(
        nul.error.as_deref(),
        Some("Tool \"read\" failed: read paths must not contain NUL characters.")
    );
    // `duration_ms` is deliberately NOT pinned here. The NUL refusal happens INSIDE the `read`
    // body, so the call goes through `failed_outcome`, whose duration is the MEASURED span of the
    // attempt (`src/tools/mod.rs:1066-1071`) — 0 on an idle machine and several milliseconds on a
    // loaded one. Only a STRUCTURAL refusal, which never reaches a tool body, reports a hard zero
    // (`src/tools/mod.rs:1076-1087`; `an_unknown_tool_and_missing_required_arguments_are_rejections`
    // below pins that one). What
    // "the call never executed" MEANS is filesystem-visible, so that is what gets pinned: the
    // refusal happened before any access, and the fixture still holds exactly the one file this
    // test created — nothing opened, created, or touched.
    let entries: Vec<String> = std::fs::read_dir(&fixture.directory)
        .expect("the fixture directory is listable")
        .map(|entry| {
            entry
                .expect("a fixture entry is readable")
                .file_name()
                .to_string_lossy()
                .to_string()
        })
        .collect();

    assert_eq!(
        entries,
        vec!["abs.txt".to_owned()],
        "the refused read touched nothing"
    );
}

#[tokio::test]
async fn a_read_result_at_the_wire_ceiling_is_delivered_rather_than_refused() {
    let runtime = registry();
    let fixture = Fixture::new("result-budget");

    // Named from the contract rather than mirrored as a literal, so a future budget change moves
    // this pin with it instead of leaving a stale number behind.
    let budget = typecrate_harness::contract::MODEL_TOOL_RESULT_BUDGET_BYTES;

    // 200 lines, each 2,047 characters of text plus a newline (the `{:0<2047}` pad and the `\n`):
    // 2,048 raw bytes per line, 2,049 PAYLOAD bytes, because a newline inside a JSON string can only
    // travel as the two-byte `\n` escape. `maxLines: 5000` keeps the line guard out of it, so the
    // window closes on BYTES. This is the shape that used to be REFUSED: `read` filled its content
    // budget, the document it returns came out bigger than the budget because the budget was
    // counted in raw bytes, and an over-budget result that parses as JSON is dropped whole
    // (`rejected: { reason: 'oversized-json' }`) instead of being cut
    // (`src/tools/result.rs`'s oversized-JSON branch).
    //
    // Both harnesses now spend the SAME currency at both ends, so the tool's ceiling IS the
    // delivery ceiling: `READ_CONTENT_BUDGET` is `MODEL_TOOL_RESULT_BUDGET_BYTES`
    // (`src/tools/files.rs:59-75`) and the window's allowance is that budget MINUS the serialized
    // cost of the document around it (`read_result_overhead`, `src/tools/files.rs:554-601`, the
    // reference's `FILE_READ_WIRE_BUDGET` / entry-shell reserve, `read.tool.ts:1697-1740`). What
    // `read` decides to cut and what the cutter decides to keep are now the same measurement, so
    // the page arrives WHOLE with its own `truncated: true` — and the refusal this test used to pin
    // stays pinned one level down, where it is still the contract, at
    // `src/tools/result.rs`'s `an_oversized_json_document_is_refused_instead_of_two_broken_halves`
    // and `a_json_document_at_exactly_the_payload_budget_is_delivered_whole`.
    let text = (0..200)
        .map(|line| format!("{:0<2047}\n", format!("line {line}")))
        .collect::<String>();

    fixture.write("big.txt", &text);

    let outcome = call(
        &runtime,
        "read",
        json!({ "paths": [{ "path": "big.txt", "maxLines": 5000 }] }),
        &fixture.directory,
    )
    .await;

    // THE RESULT IS DELIVERED, NOT REFUSED. The transcript text is the tool's own JSON document,
    // so it parses; the refusal sentence this pin used to assert is plain text and would not.
    assert!(
        outcome.ok,
        "a read page at the delivery ceiling arrives whole: {}",
        outcome.error.unwrap_or_default()
    );

    let document: Value =
        serde_json::from_str(&outcome.content).expect("the delivered result is a JSON document");

    // THE PAGE IS CLOSED BY BYTES, NOT BY LINES, AND ITS WIDTH IS DERIVED RATHER THAN FROZEN.
    //
    // 200 lines were requested with `maxLines: 5000`, so the line guard is far away and only the
    // byte allowance can close this page. The allowance is the 32,768-byte budget MINUS the
    // serialized cost of the document AROUND the window (`read_result_overhead`,
    // `src/tools/files.rs`; the entry-shell/RESULT_SHELL reserve that stands behind the reference's
    // `FILE_READ_WIRE_BUDGET`, `read.tool.ts:1697-1740`). A line costs 2,047 payload bytes of text -
    // the fixture's pad is pure ASCII, so text costs one byte per character in either currency -
    // plus 2 for its newline (`char_payload_bytes`, `src/payload.rs`): 2,049 per line. 15 lines fit
    // and the 16th does not, and the room left over is spent INSIDE line 16, which is why
    // `nextColumn` is a column rather than 0.
    //
    // The overhead is read from the crate instead of being written out as a literal: it echoes the
    // caller's path, so any frozen window width here would only be true at one checkout's path
    // length - the same reason the frozen `65864` this test used to carry was never
    // machine-independent.
    let displayed_path = fixture.directory.join("big.txt").display().to_string();
    let overhead =
        typecrate_harness::tools::files::read_result_overhead(&[(displayed_path.clone(), None)]);
    let allowance = budget - overhead;
    let full_lines = allowance / 2_049;
    let partial = allowance - (full_lines * 2_049);

    // The fixture's shape is what makes the numbers above mean anything: 15 lines fit and a 16th
    // does not, while 200 lines wait behind it.
    assert_eq!(full_lines, 15, "the allowance holds 15 whole lines");
    assert!(
        partial > 0 && partial < 2_049,
        "and {partial} bytes into the 16th, which is the mid-line cut this page must report"
    );

    let window = &document["files"][0];

    assert_eq!(
        window["path"],
        json!(displayed_path),
        "the entry echoes the caller's path in the spelling the overhead reserved"
    );
    assert_eq!(window["startLine"], json!(1), "the window starts at line 1");
    assert_eq!(
        window["endLine"],
        json!(full_lines),
        "and names the last WHOLE line it delivered: the partial line counts toward `bytes` but \
         not toward a line the model can read, which is exactly what `nextLine`/`nextColumn` are \
         for (`read.tool.ts:309-310` 'endLine is the last line represented' and `:322-326` for the \
         0-based byte offset that resumes a cut line)"
    );
    assert_eq!(
        window["bytes"],
        json!(full_lines * 2_048 + partial),
        "the entry REPORTS the UTF-8 width of its text (15 x 2,048 + the partial line) while the \
         budget spends the escaped width (15 x 2,049 + the same partial) - the two-unit split \
         `result-budget.ts`'s `spillNote` states and `src/payload.rs` keeps honest"
    );
    assert_eq!(
        window["content"]
            .as_str()
            .expect("a content window")
            .chars()
            .count(),
        full_lines * 2_048 + partial,
        "and the text itself has exactly that length"
    );
    assert_eq!(
        window["truncated"],
        json!(true),
        "the page says more remains"
    );
    assert_eq!(
        window["nextLine"],
        json!(full_lines + 1),
        "and hands back the line to resume from"
    );
    assert_eq!(
        window["nextColumn"],
        json!(partial),
        "at the byte offset inside that line where the allowance ran out"
    );
    assert_eq!(
        document["contentBudget"],
        json!(32_768),
        "the budget the page publishes is the model-facing one, not a private 64 KiB"
    );
    assert_eq!(document["truncated"], json!(true));
    assert_eq!(
        document["bytes"],
        json!(full_lines * 2_048 + partial),
        "one entry, so the document sum is the window's own width"
    );

    // THE CURRENCY PIN. What reaches the model costs at most the budget IN THE UNIT THE BUDGET IS
    // DEFINED IN - the escaped payload width `crate::payload::model_payload_bytes` measures, kept
    // in sync with the reference's `modelPayloadBytes` by `src/payload.rs`'s vectors - and it is
    // within ONE LINE of the ceiling, which is what "the tool sized the page, the cutter did not
    // have to" looks like from outside. This is the assertion that failed when the gate counted
    // payload bytes while `read` still spent raw ones: the page cost ~68.2 KB of payload against a
    // 32,768-byte budget and was dropped whole, because `read` believed it had 64 KiB to fill.
    let delivered_payload = result::model_payload_bytes(&outcome.content);

    assert!(
        delivered_payload <= budget,
        "the delivered page costs {delivered_payload} payload bytes against a {budget}-byte budget"
    );
    assert!(
        delivered_payload > budget - 2_049,
        "the page filled the ceiling instead of leaving a line of it unused: {delivered_payload} \
         payload bytes spent"
    );
    assert!(
        result::utf8_byte_length(&outcome.content) < delivered_payload,
        "the same document is {delivered_payload} payload bytes and only {} raw ones, because \
         every newline in the window serializes as an escape - the gap that used to make the raw \
         count useless as a delivery test",
        result::utf8_byte_length(&outcome.content)
    );
}

// ---------------------------------------------------------------------------
// Commands and syntax
// ---------------------------------------------------------------------------

#[tokio::test]
async fn shell_captures_exit_stdout_stderr_and_the_timeout_flags() {
    let runtime = registry();
    let fixture = Fixture::new("shell");

    let outcome = call(
        &runtime,
        "shell",
        json!({ "command": "echo harness-probe" }),
        &fixture.directory,
    )
    .await;
    let document: Value = serde_json::from_str(&outcome.content).expect("the shell result is JSON");

    assert!(outcome.ok, "{}", outcome.error.unwrap_or_default());
    assert_eq!(document["exitCode"], json!(0));
    assert!(
        document["stdout"]
            .as_str()
            .unwrap_or_default()
            .contains("harness-probe")
    );
    assert_eq!(document["timedOut"], json!(false));
    assert_eq!(document["aborted"], json!(false));
    assert_eq!(document["truncated"], json!(false));
    assert!(outcome.duration_ms > 0, "an executed call reports its span");

    let failing = call(
        &runtime,
        "shell",
        json!({ "command": "exit 3" }),
        &fixture.directory,
    )
    .await;
    let failure: Value = serde_json::from_str(&failing.content).expect("JSON");

    // A non-zero exit is DATA: the model decides what it means.
    assert!(failing.ok);
    assert_eq!(failure["exitCode"], json!(3));

    let empty = call(
        &runtime,
        "shell",
        json!({ "command": "   " }),
        &fixture.directory,
    )
    .await;

    assert!(!empty.ok);
    assert_eq!(
        empty.error.as_deref(),
        // `shell.tool.ts:196` — the reference sentence, not the older local one.
        Some("Tool \"shell\" failed: shell requires a non-empty command string.")
    );
    // The pinned sentence IS the proof that nothing ran: `shell` rejects a blank command in its
    // body before spawning `sh -c`, so this is a failed call (`src/tools/mod.rs:1066-1071`) rather
    // than a structural rejection. Its `duration_ms` is therefore the measured span of the attempt,
    // which a loaded machine can report as a few milliseconds; only a call that never reaches a
    // tool body is contracted to report 0 (`src/tools/mod.rs:1076-1087`), so no duration pin here.
}

#[tokio::test]
async fn git_diff_runs_the_command_and_reports_the_capture_document() {
    let runtime = registry();
    let fixture = Fixture::new("git-diff");

    fixture.write("changed.txt", "before\n");

    // A repository of its own, so the answer is THIS fixture's diff. Without it, `git diff
    // HEAD` walks up to the enclosing checkout and returns that working tree - over 100 KiB
    // here - which would arrive budget-wrapped instead of as the capture document.
    for command in [
        "git init -q .",
        "git add -A",
        "git -c user.email=harness@local -c user.name=harness commit -qm init",
    ] {
        let setup = call(
            &runtime,
            "shell",
            json!({ "command": command }),
            &fixture.directory,
        )
        .await;

        assert!(setup.ok, "{command}: {}", setup.error.unwrap_or_default());

        let document: Value =
            serde_json::from_str(&setup.content).expect("the shell result is JSON");

        assert_eq!(document["exitCode"], json!(0), "{command} must succeed");
    }

    // One tracked file, changed after the commit: exactly one hunk, in one diff header.
    fixture.write("changed.txt", "after\n");

    let outcome = call(
        &runtime,
        "gitDiff",
        json!({ "ref": "HEAD" }),
        &fixture.directory,
    )
    .await;
    let document: Value = serde_json::from_str(&outcome.content).expect("the diff result is JSON");

    assert!(outcome.ok, "{}", outcome.error.unwrap_or_default());
    assert_eq!(document["exitCode"], json!(0));
    assert_eq!(document["truncated"], json!(false));
    assert_eq!(document["stderrTruncated"], json!(false));
    assert_eq!(document["timedOut"], json!(false));
    assert_eq!(document["aborted"], json!(false));

    let stdout = document["stdout"].as_str().unwrap_or_default();

    assert!(
        stdout.contains("diff --git a/changed.txt b/changed.txt"),
        "the diff header names the changed file: {stdout}"
    );
    assert!(
        stdout.contains("after"),
        "the hunk carries the new text: {stdout}"
    );

    let bad_ref = call(
        &runtime,
        "gitDiff",
        json!({ "ref": "--staged" }),
        &fixture.directory,
    )
    .await;

    assert!(!bad_ref.ok);
    assert_eq!(
        bad_ref.error.as_deref(),
        Some("Tool \"gitDiff\" failed: gitDiff ref must not start with \"-\".")
    );
}

#[tokio::test]
async fn syntax_answers_the_parse_verdict_and_refuses_an_unknown_language() {
    let runtime = registry();
    let fixture = Fixture::new("syntax");

    let json_ok = call(
        &runtime,
        "syntax",
        json!({ "code": "{\"a\": [1, 2]}", "language": "json" }),
        &fixture.directory,
    )
    .await;

    assert!(json_ok.ok);
    assert_eq!(json_ok.content, "true");

    let json_bad = call(
        &runtime,
        "syntax",
        json!({ "code": "{a: 1}", "language": ".json" }),
        &fixture.directory,
    )
    .await;

    assert!(json_bad.ok, "a parse failure is a verdict, not an error");
    assert_eq!(json_bad.content, "false");

    let unbalanced = call(
        &runtime,
        "syntax",
        json!({ "code": "function f() {", "language": "JS" }),
        &fixture.directory,
    )
    .await;

    assert_eq!(unbalanced.content, "false");

    let unsupported = call(
        &runtime,
        "syntax",
        json!({ "code": "fn f() {}", "language": "rust" }),
        &fixture.directory,
    )
    .await;

    assert!(!unsupported.ok);
    assert!(unsupported.error.unwrap_or_default().contains(
        "syntax supports javascript (js), typescript (ts), tsx, jsx, json, python (py, python3)"
    ));
}

// ---------------------------------------------------------------------------
// The harness tools, discovery, and the two session hosts
// ---------------------------------------------------------------------------

#[tokio::test]
async fn time_now_returns_the_triple_and_its_declarative_panel() {
    let runtime = registry();
    let fixture = Fixture::new("time-now");

    let outcome = call(
        &runtime,
        "timeNow",
        json!({ "timezone": "UTC" }),
        &fixture.directory,
    )
    .await;
    let content: Value = serde_json::from_str(&outcome.content).expect("the model reads the JSON");

    assert!(outcome.ok);
    assert_eq!(content["timezone"], json!("UTC"));
    assert!(content["iso"].as_str().unwrap_or_default().ends_with('Z'));
    assert!(content["unix"].as_i64().unwrap_or_default() > 1_500_000_000);

    let panels = outcome
        .panels
        .expect("the toolUi envelope peeled into panels");
    let panels: Vec<Value> = serde_json::from_value(panels).expect("panel JSON");

    assert_eq!(panels.len(), 1);
    assert_eq!(panels[0]["id"], json!("timeNow"));
    assert_eq!(panels[0]["slot"], json!("right"));
    assert_eq!(panels[0]["title"], json!("Current time"));
    assert_eq!(panels[0]["blocks"][0]["type"], json!("keyValue"));
    assert_eq!(
        panels[0]["blocks"][1]["text"],
        json!("Read from the server clock at execution time.")
    );
    assert!(
        !outcome.content.contains("__toolUi"),
        "the brand never reaches the model"
    );

    let oversized = "z".repeat(65);
    let refused = call(
        &runtime,
        "timeNow",
        json!({ "timezone": oversized }),
        &fixture.directory,
    )
    .await;

    assert!(!refused.ok);
    assert_eq!(
        refused.error.as_deref(),
        Some(
            "Tool \"timeNow\" failed: timeNow timezone must be a non-empty string of at most 64 characters."
        )
    );
}

#[tokio::test]
async fn the_counting_search_and_condensing_tools_answer_their_documents() {
    let runtime = registry();
    let fixture = Fixture::new("text-tools");

    let counted = call(
        &runtime,
        "textCount",
        json!({ "text": "two words" }),
        &fixture.directory,
    )
    .await;

    assert_eq!(counted.content, "{\"words\":2,\"characters\":9}");

    let rolled = call(&runtime, "diceRoll", json!({}), &fixture.directory).await;
    let die: Value = serde_json::from_str(&rolled.content).expect("JSON");

    assert_eq!(die["sides"], json!(6));
    assert!(
        (1..=6).contains(&die["value"].as_i64().expect("a number")),
        "the documented range"
    );

    let refused = call(
        &runtime,
        "diceRoll",
        json!({ "sides": 1 }),
        &fixture.directory,
    )
    .await;

    assert_eq!(
        refused.error.as_deref(),
        Some("Tool \"diceRoll\" failed: diceRoll sides must be a whole number from 2 to 1000.")
    );

    let searched = call(
        &runtime,
        "noteSearch",
        json!({ "query": "single-property" }),
        &fixture.directory,
    )
    .await;
    let notes: Value = serde_json::from_str(&searched.content).expect("JSON");

    assert_eq!(notes.as_array().expect("an array").len(), 1);
    assert_eq!(notes[0]["title"], json!("Single-property rule"));

    let summarized = call(
        &runtime,
        "textSummarize",
        json!({ "notes": "First point. Second point. Third point that stays out." }),
        &fixture.directory,
    )
    .await;

    assert_eq!(
        summarized.content, "First point. Second point.",
        "the documented local condensation: at most two sentences"
    );
}

#[tokio::test]
async fn tool_list_pages_the_live_registry_by_name_and_description() {
    let runtime = registry();
    let fixture = Fixture::new("tool-list");
    let registry_names: Vec<&str> = live_entries().iter().map(|entry| entry.name).collect();

    // THE NAMES-ONLY PROJECTION: the whole roster in one page, each row exactly `{name}` - no
    // empty description string to skip over, no marker, and no second call needed.
    let names_only = call(
        &runtime,
        "toolList",
        json!({ "fields": "name", "limit": 100 }),
        &fixture.directory,
    )
    .await;
    assert!(names_only.ok, "{names_only:?}");

    let names_document: Value = serde_json::from_str(&names_only.content).expect("JSON");
    let expected_rows: Vec<Value> = registry_names
        .iter()
        .map(|name| json!({ "name": name }))
        .collect();

    assert_eq!(
        names_document,
        json!({
            "tools": expected_rows,
            "page": { "offset": 0, "limit": 100, "hasMore": false }
        })
    );
    assert!(inspect::payload_bytes(&names_document) <= manage::TOOL_LIST_PAGE_BUDGET_BYTES);

    // THE DEFAULT PAGE is registration order and only `name` + `description`. The envelope says
    // which bound ended it (`budgetTruncated` only when the 24 KiB byte cap did) and where to
    // resume; the walk below proves the cursor never skips a row either way.
    let default_page = call(&runtime, "toolList", json!({}), &fixture.directory).await;
    assert!(default_page.ok);

    let default_document: Value = serde_json::from_str(&default_page.content).expect("JSON");
    let carried = default_document["tools"]
        .as_array()
        .expect("a page")
        .clone();

    assert!(!carried.is_empty());
    assert!(carried.len() <= manage::TOOL_LIST_DEFAULT_LIMIT);
    assert_eq!(default_document["page"]["offset"], json!(0));
    assert_eq!(
        default_document["page"]["limit"],
        json!(manage::TOOL_LIST_DEFAULT_LIMIT)
    );
    assert_eq!(default_document["page"]["hasMore"], json!(true));
    assert_eq!(
        default_document["page"]["nextOffset"],
        json!(carried.len()),
        "the cursor is the index AFTER the last row actually carried"
    );
    assert_eq!(
        default_document["page"].get("budgetTruncated").is_some(),
        carried.len() < manage::TOOL_LIST_DEFAULT_LIMIT,
        "budgetTruncated means the BYTE CAP ended the page, never `limit`"
    );
    assert!(inspect::payload_bytes(&default_document) <= manage::TOOL_LIST_PAGE_BUDGET_BYTES);

    for (row, name) in carried.iter().zip(registry_names.iter()) {
        let entry = catalogue::find(name).expect("a catalogue row");
        let keys: Vec<&str> = row
            .as_object()
            .expect("a row")
            .keys()
            .map(String::as_str)
            .collect();

        assert_eq!(keys, vec!["name", "description"]);
        assert_eq!(row["name"], json!(name));
        assert_eq!(row["description"], json!(entry.description));
    }

    // THE WALK: following `nextOffset` (never `offset + limit`) reaches every row exactly once, in
    // registration order, with a strictly advancing cursor and no silent gap.
    let mut walked: Vec<String> = Vec::new();
    let mut offset = 0_usize;
    let mut pages = 0_usize;

    loop {
        let page = call(
            &runtime,
            "toolList",
            json!({ "offset": offset, "limit": 7 }),
            &fixture.directory,
        )
        .await;
        assert!(page.ok, "{page:?}");

        let document: Value = serde_json::from_str(&page.content).expect("JSON");
        assert!(inspect::payload_bytes(&document) <= manage::TOOL_LIST_PAGE_BUDGET_BYTES);
        assert_eq!(document["page"]["offset"], json!(offset));

        for row in document["tools"].as_array().expect("rows") {
            walked.push(row["name"].as_str().expect("a name").to_owned());
        }

        if document["page"]["hasMore"] != json!(true) {
            assert!(
                document["page"].get("nextOffset").is_none(),
                "a terminal page has no cursor"
            );
            break;
        }

        let next = document["page"]["nextOffset"]
            .as_u64()
            .expect("a cursor")
            .try_into()
            .expect("a row index");
        assert!(next > offset, "the cursor must advance");
        offset = next;
        pages += 1;
        assert!(pages <= live_entries().len(), "the walk must terminate");
    }

    assert_eq!(walked, registry_names);

    // AN OFFSET PAST THE END is a terminal empty page whose `offset` reports the clamped start.
    let past = call(
        &runtime,
        "toolList",
        json!({ "offset": 999 }),
        &fixture.directory,
    )
    .await;
    let past_document: Value = serde_json::from_str(&past.content).expect("JSON");

    assert_eq!(
        past_document,
        json!({
            "tools": [],
            "page": {
                "offset": live_entries().len(),
                "limit": manage::TOOL_LIST_DEFAULT_LIMIT,
                "hasMore": false
            }
        })
    );
}

/// The discovery seam's test double: it answers one fixed document and records what it was asked,
/// so the registry's half of the contract (the missing-session refusal, the manual/model split and
/// the launch gate) is pinned without a store. The STATE matrix lives in `tests/discovery.rs`.
struct TestDiscovery {
    document: Value,
    refusal: Option<String>,
    withheld: bool,
    seen: std::sync::Mutex<Vec<Value>>,
}

impl TestDiscovery {
    fn new(document: Value) -> std::sync::Arc<Self> {
        std::sync::Arc::new(Self {
            document,
            refusal: None,
            withheld: false,
            seen: std::sync::Mutex::new(Vec::new()),
        })
    }
}

impl ToolDiscovery for TestDiscovery {
    fn request(&self, parameters: &Value) -> Result<Value, String> {
        self.seen
            .lock()
            .expect("the argument log is uncontended")
            .push(parameters.clone());

        Ok(self.document.clone())
    }

    fn call_refusal(&self, _name: &str) -> Option<String> {
        self.refusal.clone()
    }

    fn is_withheld(&self, _name: &str) -> bool {
        self.withheld
    }
}

/// Runs one call through a chosen door with a discovery seam attached.
async fn call_with_discovery(
    runtime: &ToolRegistry,
    name: &str,
    arguments: Value,
    origin: ToolCallOrigin,
    discovery: std::sync::Arc<dyn ToolDiscovery>,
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
            cwd: std::env::current_dir().unwrap_or_default(),
            signal: CancellationToken::new(),
            policy: ToolPolicy::default(),
            action_host: None,
            task_host: None,
            browser: None,
            ledger: None,
            origin,
            discovery: Some(discovery),
            delegation: None,
            run_scope: String::new(),
        })
        .await
}

#[tokio::test]
async fn tool_request_requires_a_session_and_delegates_to_the_session_seam() {
    let runtime = registry();

    // NO SESSION: the reference's entry needs `context.harness`, and the global route refuses the
    // session-bound row with a 403 before the runtime is reached (`toolRequest.tool.ts:72-77`);
    // a direct runtime call answers the same fact as a readable rejection.
    let orphan = call(
        &runtime,
        "toolRequest",
        json!({ "tags": ["files"] }),
        &std::env::current_dir().unwrap_or_default(),
    )
    .await;

    assert!(!orphan.ok);
    assert_eq!(orphan.duration_ms, 0);
    assert_eq!(
        orphan.content,
        "toolRequest needs a session harness, and this call has none. Send the call through a session's tool route."
    );

    // WITH THE SEAM: the body hands the arguments over and returns the seam's document verbatim.
    let discovery = TestDiscovery::new(json!({
        "enabled": ["files"],
        "tools": [{"name": "files", "description": "List files.", "tags": ["files", "list"]}],
        "matched": 1,
        "omitted": 0
    }));
    let answered = call_with_discovery(
        &runtime,
        "toolRequest",
        json!({ "tags": ["files"] }),
        ToolCallOrigin::Manual,
        discovery.clone(),
    )
    .await;
    let document: Value = serde_json::from_str(&answered.content).expect("JSON");

    assert!(answered.ok, "{}", answered.content);
    assert_eq!(document["enabled"], json!(["files"]));
    assert_eq!(
        discovery
            .seen
            .lock()
            .expect("the argument log is uncontended")
            .as_slice(),
        &[json!({ "tags": ["files"] })]
    );
}

#[tokio::test]
async fn the_launch_gate_refuses_a_model_call_and_the_manual_door_bypasses_it() {
    let runtime = registry();

    // A MODEL call reads the conversation switch / capped set (`harness.ts:13120-13123`).
    let seam = std::sync::Arc::new(TestDiscovery {
        document: Value::Null,
        refusal: Some(
            "Tool \"shell\" is switched off for this conversation by its user. Calling toolRequest will not find it and asking again will not change this answer."
                .to_owned(),
        ),
        withheld: false,
        seen: std::sync::Mutex::new(Vec::new()),
    });
    let refused = call_with_discovery(
        &runtime,
        "shell",
        json!({ "command": "echo hi" }),
        ToolCallOrigin::Model,
        seam.clone(),
    )
    .await;

    assert!(!refused.ok);
    assert_eq!(refused.duration_ms, 0, "a refused launch executed nothing");
    assert_eq!(
        refused.content,
        "Tool \"shell\" is switched off for this conversation by its user. Calling toolRequest will not find it and asking again will not change this answer."
    );

    // The SAME call through the operator door runs: `harness.executeTool` and the REST execution
    // routes bypass discovery by design (`harness.ts:13116-13119`).
    let executed = call_with_discovery(
        &runtime,
        "shell",
        json!({ "command": "echo hi" }),
        ToolCallOrigin::Manual,
        seam,
    )
    .await;

    assert!(executed.ok, "{}", executed.content);
    assert!(executed.content.contains("hi"));

    // And a withheld `toolRequest` removes the discovery pointer from the unknown-tool sentence: the
    // model must not be told to call a name this conversation switched off (`harness.ts:13053-13060`).
    let withheld = std::sync::Arc::new(TestDiscovery {
        document: Value::Null,
        refusal: None,
        withheld: true,
        seen: std::sync::Mutex::new(Vec::new()),
    });
    let unknown =
        call_with_discovery(&runtime, "nope", json!({}), ToolCallOrigin::Model, withheld).await;

    assert!(!unknown.ok);
    assert!(
        !unknown.content.contains("Call toolRequest"),
        "{}",
        unknown.content
    );
}

/// W9b/T20 RE-SPUN: `tasks` stopped passing through the task board. TS's `tasks` tool is a
/// record-engine door (`tasks.tool.ts:225` routes through `executeRecords`), so the dispatch arm
/// now rides the record engine like the four wrapper doors — and a call with no live harness
/// reference answers the entry's OWN throw, which is the pin here. The host wiring is proven
/// IRRELEVANT to the answer (the arm never reads `ctx.task_host`), and the `actionRequest` half
/// below is untouched: the action board is still the legacy runtime for `actionRequest` and the
/// REST `/task`-family routes.
#[tokio::test]
async fn tasks_rides_the_record_door_and_action_request_answers_with_the_choice() {
    let runtime = registry();
    let fixture = Fixture::new("session-hosts");

    let no_harness = call(&runtime, "tasks", json!({}), &fixture.directory).await;

    assert!(!no_harness.ok);
    assert_eq!(
        no_harness.error.as_deref(),
        Some("Tool \"tasks\" failed: tasks requires the live harness reference.")
    );

    // The host half is DEAD WIRING for this row: a task host that would have echoed (and one
    // that would have refused) change nothing, because the arm reads no host.
    let with_host = call_with_task(
        &runtime,
        "tasks",
        json!({ "tasks": [{ "text": "ship T4" }] }),
        &fixture.directory,
        std::sync::Arc::new(EchoTaskHost),
    )
    .await;

    assert!(!with_host.ok);
    assert_eq!(
        with_host.error.as_deref(),
        Some("Tool \"tasks\" failed: tasks requires the live harness reference.")
    );

    let action = call_with_action(
        &runtime,
        "actionRequest",
        json!({
            "question": "Which build should ship?",
            "recommended": "b",
            "options": [
                { "id": "a", "label": "Debug" },
                { "id": "b", "label": "Release", "description": "ship the release" }
            ],
        }),
        &fixture.directory,
        std::sync::Arc::new(AnsweringActionHost),
    )
    .await;
    let answer: Value = serde_json::from_str(&action.content).expect("the answer is JSON");

    assert!(action.ok);
    // D13: the single form answers with TS's `HarnessActionResult` (`types/index.ts:2021-2027`),
    // not the recorded `HarnessActionAnswer` (`source`/`branchId`): the option is widened with the
    // label/description from the ORIGINAL question, and `answeredBy` replaces `source`.
    assert_eq!(
        answer,
        json!({
            // `AnsweringActionHost` records the question text as the request id; the projection
            // forwards the RECORDED id verbatim, exactly as TS's `actionResultOf` returns
            // `request.requestId`.
            "requestId": "Which build should ship?",
            "answeredBy": "owner",
            "choice": {
                "kind": "option",
                "optionId": "b",
                "label": "Release",
                "description": "ship the release",
            },
        }),
        "the single form is the model-facing projection, never the recorded envelope"
    );

    let unknown_option = call_with_action(
        &runtime,
        "actionRequest",
        json!({
            "question": "Which build should ship?",
            "recommended": "zzz",
            "options": [
                { "id": "a", "label": "Debug" },
                { "id": "b", "label": "Release" }
            ],
        }),
        &fixture.directory,
        std::sync::Arc::new(AnsweringActionHost),
    )
    .await;

    assert!(!unknown_option.ok);
    assert_eq!(
        unknown_option.error.as_deref(),
        Some("actionRequest recommended \"zzz\" is not one of the supplied option ids.")
    );
    assert_eq!(unknown_option.duration_ms, 0, "the host was never asked");
}

/// An action host that records each canonical request and answers it with the question's
/// recommended option, so the arguments a call hands the host can be inspected directly.
struct RecordingActionHost {
    requests: std::sync::Mutex<Vec<Value>>,
}

impl RecordingActionHost {
    fn new() -> Self {
        Self {
            requests: std::sync::Mutex::new(Vec::new()),
        }
    }

    fn requests(&self) -> Vec<Value> {
        self.requests.lock().expect("the request log").clone()
    }
}

impl ActionHost for RecordingActionHost {
    fn request(
        &self,
        request: Value,
    ) -> futures_util::future::BoxFuture<'static, Result<Value, String>> {
        let option_id = request
            .get("recommended")
            .and_then(Value::as_str)
            .unwrap_or("a")
            .to_owned();
        self.requests.lock().expect("the request log").push(request);

        Box::pin(async move {
            Ok(json!({
                "requestId": "req-recording",
                "choice": { "kind": "option", "optionId": option_id },
                "source": "owner",
            }))
        })
    }
}

/// Answers with a custom choice from an automatic owner fork. The recorded envelope carries
/// `source`/`branchId`; the model-facing projection must carry `answeredBy` and neither of those.
struct CustomAnsweringActionHost;

impl ActionHost for CustomAnsweringActionHost {
    fn request(
        &self,
        _request: Value,
    ) -> futures_util::future::BoxFuture<'static, Result<Value, String>> {
        Box::pin(async move {
            Ok(json!({
                "requestId": "req-custom",
                "choice": { "kind": "custom", "text": "keep going" },
                "source": "auto",
                "branchId": "branch-9",
            }))
        })
    }
}

/// D13: the single form's custom answer is projected to TS's `HarnessActionResult` shape with an
/// EXACT string, so key order and the absence of `source`/`branchId` are both pinned.
#[tokio::test]
async fn a_single_custom_action_answer_is_projected_to_the_typescript_result_shape() {
    let runtime = registry();
    let fixture = Fixture::new("action-single-projection");

    let outcome = call_with_action(
        &runtime,
        "actionRequest",
        json!({
            "question": "Continue?",
            "recommended": "yes",
            "options": [
                { "id": "yes", "label": "Yes" },
                { "id": "no", "label": "No" }
            ]
        }),
        &fixture.directory,
        std::sync::Arc::new(CustomAnsweringActionHost),
    )
    .await;

    assert!(outcome.ok, "{outcome:?}");
    assert_eq!(outcome.error, None);
    assert_eq!(
        outcome.content,
        json!({
            "requestId": "req-custom",
            "answeredBy": "auto",
            "choice": { "kind": "custom", "text": "keep going" },
        })
        .to_string(),
        "the recorded envelope's source/branchId must not reach the model"
    );
    assert!(
        !outcome.content.contains("branchId") && !outcome.content.contains("source"),
        "the model-facing result is the TS HarnessActionResult, not the recorded answer"
    );
}

/// The reserved per-call `async` switch is CALL-LEVEL, not an action argument: TS strips it in
/// its shared parameter resolver (`core/schema-validation.ts` `resolveToolParameters`), so the
/// TS `actionRequest` accepts `{"async": true}` (see
/// `harness.tool-async-switch.test.ts:1400-1452`). This crate has no background tool-call mode
/// (the turn loop awaits each call in order, `src/turn.rs:423-431`), so the switch is accepted
/// and IGNORED here - but it must not be rejected as an unknown action key. Every OTHER
/// undeclared key stays a rejection.
#[tokio::test]
async fn the_reserved_async_switch_is_accepted_and_stripped_before_action_validation() {
    let runtime = registry();
    let fixture = Fixture::new("action-async");
    let host = std::sync::Arc::new(RecordingActionHost::new());

    let single = call_with_action(
        &runtime,
        "actionRequest",
        json!({
            "question": "Which path?",
            "recommended": "a",
            "options": [
                { "id": "a", "label": "A" },
                { "id": "b", "label": "B" }
            ],
            "async": true,
        }),
        &fixture.directory,
        std::sync::Arc::clone(&host) as std::sync::Arc<dyn ActionHost>,
    )
    .await;

    assert!(single.ok, "{single:?}");
    assert_eq!(single.error, None);
    assert_eq!(
        single.content,
        json!({
            "requestId": "req-recording",
            "answeredBy": "owner",
            "choice": { "kind": "option", "optionId": "a", "label": "A" },
        })
        .to_string(),
        "the single form returns the projected TS result, not the recorded envelope"
    );

    let requests = host.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0],
        json!({
            "question": "Which path?",
            "recommended": "a",
            "options": [
                { "id": "a", "label": "A" },
                { "id": "b", "label": "B" }
            ],
            "allowCustom": true,
        }),
        "the reserved switch is call-level and never reaches the host as an action argument"
    );

    // The switch rides the top level of a BATCH call too; each per-question request is clean.
    let batch = call_with_action(
        &runtime,
        "actionRequest",
        json!({
            "questions": [
                {
                    "question": "One?",
                    "recommended": "a",
                    "options": [
                        { "id": "a", "label": "A" },
                        { "id": "b", "label": "B" }
                    ]
                },
                {
                    "question": "Two?",
                    "recommended": "b",
                    "options": [
                        { "id": "a", "label": "A" },
                        { "id": "b", "label": "B" }
                    ]
                }
            ],
            "async": true,
        }),
        &fixture.directory,
        std::sync::Arc::clone(&host) as std::sync::Arc<dyn ActionHost>,
    )
    .await;

    assert!(batch.ok, "{batch:?}");
    let requests = host.requests();
    assert_eq!(requests.len(), 3, "one single + two batch questions");
    assert!(
        !requests[1]
            .as_object()
            .expect("an object")
            .contains_key("async")
            && !requests[2]
                .as_object()
                .expect("an object")
                .contains_key("async"),
        "the switch never becomes part of a batch question request"
    );

    // A non-boolean switch is the reference's readable type refusal, before any host request.
    let refused = call_with_action(
        &runtime,
        "actionRequest",
        json!({
            "question": "Which path?",
            "recommended": "a",
            "options": [
                { "id": "a", "label": "A" },
                { "id": "b", "label": "B" }
            ],
            "async": "yes",
        }),
        &fixture.directory,
        std::sync::Arc::clone(&host) as std::sync::Arc<dyn ActionHost>,
    )
    .await;

    assert!(!refused.ok);
    assert_eq!(refused.duration_ms, 0, "the host was never asked");
    assert_eq!(
        refused.error.as_deref(),
        Some(
            "Tool \"actionRequest\" received arguments that do not match its schema: property \
             \"async\" must be a boolean (true for async, false for sync); received \"yes\"."
        )
    );
    assert_eq!(
        host.requests().len(),
        3,
        "the refusal never reached the host"
    );
}

/// The `actionRequest` row's two-form schema: the legacy `question/recommended/options` keys and
/// the batch `questions` array, joined by `anyOf` and closed at both levels. Pins the contract
/// C5: the catalogue description is TS `ACTION_REQUEST_METADATA.description` (`actionRequest.tool.ts`
/// `:13-28` as of the D4 fix) BYTE FOR BYTE, including the D2/D4 facts the model must know: all
/// length limits are UTF-16 code units (one astral character such as an emoji counts as 2), an
/// automatic owner fork can answer a child/delegated run's question (`answeredBy: "auto"` in the
/// result), and a pending question has no deadline and no clock. The wording deliberately avoids
/// the substring "time": discovery scores name/description substring hits and the reference pins
/// that a `{"tags":["time"]}` query must NOT surface actionRequest. The full-text equality is the
/// pin, so a future edit to either side fails here instead of silently drifting.
#[test]
fn the_action_request_description_carries_the_auto_owner_and_no_deadline_facts() {
    let entry = catalogue::find("actionRequest").expect("the actionRequest row is catalogued");
    let description = entry.description;

    assert_eq!(
        description,
        "Ask the owner bounded questions when the request is genuinely ambiguous and guessing would be unsafe or wasteful. All length limits in this schema are UTF-16 code units rather than Unicode code points, so one astral character such as an emoji counts as 2. For ONE question supply `question`, 2-8 distinct options (each an id plus a short label and optional description), and `recommended` set to the id of the option you suggest. For 1-10 INDEPENDENT questions in one go supply `questions: [...]`, each entry shaped exactly like the single form; every question becomes its own card and the run resumes only after EVERY question is answered. Never mix the two forms. The owner may still answer any question with free text, so never assume your recommendation was accepted; the tool result tells you exactly which answer was chosen. Never use this for a decision you can make safely yourself. A child or delegated run's question may be answered automatically by an owner fork (an LLM reading that owner's history); such an answer is real, and `answeredBy: \"auto\"` in the result means exactly that. A pending question has no deadline and no clock: it is settled only by an owner answer, `toolCancel`, an abort, the end of the run, or session teardown, and the run stays paused until then."
    );

    // The discovery guard, asserted on its own so the reason survives a future re-wording: neither
    // the tag list nor this description may match a `time` substring query.
    assert!(
        !description.to_ascii_lowercase().contains("time"),
        "the description must not contain the substring `time`: discovery would then surface \
         actionRequest for a tags=[\"time\"] query"
    );
    assert!(
        !entry
            .tags
            .iter()
            .any(|tag| tag.to_ascii_lowercase().contains("time"))
    );

    // D4: one sentence at the top of the description states the unit for the WHOLE schema, because
    // the runtime gate counts UTF-16 code units (`src/action_wire.rs:21-23`) while a JSON Schema
    // `maxLength` counts Unicode code points.
    assert!(
        description.contains(
            "All length limits in this schema are UTF-16 code units rather than Unicode code \
             points, so one astral character such as an emoji counts as 2."
        ),
        "the description must state the UTF-16 unit once for the whole schema"
    );
}

/// T2 mirrors from the TS side: 2-8 options per question, 1-10 questions, exact-key objects, and
/// the description that teaches "each card" / "resume after EVERY answer" / "do not mix".
#[test]
fn the_action_request_schema_declares_the_single_and_batch_forms() {
    let entry = catalogue::find("actionRequest").expect("the actionRequest row is catalogued");
    let schema: Value = serde_json::from_str(entry.parameters_json).expect("the schema parses");

    assert_eq!(schema["type"], json!("object"));
    assert_eq!(schema["additionalProperties"], json!(false));
    assert_eq!(
        schema["anyOf"],
        json!([
            { "required": ["questions"] },
            { "required": ["question", "recommended", "options"] }
        ]),
        "the top level is the either/or of the two required-key sets, in T1's literal order"
    );

    // T1's literal declares the four properties in this order; `serde_json` preserves it.
    assert_eq!(
        schema["properties"]
            .as_object()
            .expect("the properties object")
            .keys()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        vec!["question", "recommended", "options", "questions"]
    );

    // The single form's bounds and descriptions are T1's literal.
    assert_eq!(schema["properties"]["question"]["maxLength"], json!(4000));
    assert_eq!(
        schema["properties"]["question"]["description"],
        json!(
            "The one question to ask. Be specific about the decision and why it matters. Maximum 4000 UTF-16 code units (one astral character such as an emoji counts as 2)."
        )
    );
    assert_eq!(
        schema["properties"]["recommended"]["description"],
        json!(
            "Id of the option you recommend, at most 32 UTF-16 code units (one astral character such as an emoji counts as 2). MUST exactly match one of the supplied option ids; an unknown id is rejected (there is no automatic fallback)."
        )
    );
    assert_eq!(schema["properties"]["options"]["minItems"], json!(2));
    assert_eq!(schema["properties"]["options"]["maxItems"], json!(8));
    assert_eq!(
        schema["properties"]["options"]["description"],
        json!(
            "Alternative answers, 2-8 entries with unique ids. The owner can still reply with free text."
        )
    );
    assert_eq!(
        schema["properties"]["options"]["items"]["additionalProperties"],
        json!(false)
    );
    assert_eq!(
        schema["properties"]["options"]["items"]["properties"]["id"]["description"],
        json!(
            "Stable id, 1-32 UTF-16 code units of letters, digits, \"_\" or \"-\" (one astral character such as an emoji counts as 2). Unique within this request."
        )
    );
    assert_eq!(
        schema["properties"]["options"]["items"]["properties"]["label"]["description"],
        json!(
            "Short human-visible label, 1-120 UTF-16 code units (one astral character such as an emoji counts as 2)."
        )
    );
    assert_eq!(
        schema["properties"]["options"]["items"]["properties"]["description"]["description"],
        json!(
            "Optional supporting detail, at most 500 UTF-16 code units (one astral character such as an emoji counts as 2)."
        )
    );

    // The batch form: 1-10 entries (the cap is the parked-action cap), each an exact-key
    // question object with the same per-question bounds.
    let questions = &schema["properties"]["questions"];
    assert_eq!(questions["type"], json!("array"));
    assert_eq!(questions["minItems"], json!(1));
    assert_eq!(questions["maxItems"], json!(10));
    assert_eq!(
        questions["maxItems"].as_u64(),
        Some(typecrate_harness::contract::MAX_PENDING_ACTIONS as u64),
        "the batch ceiling is the SESSION-wide parked-action cap, so a full batch always fits"
    );
    assert_eq!(
        questions["description"],
        json!(
            "Batch form: 1-10 independent questions asked in ONE call. Each entry has the same {question, recommended, options} shape as the single form and the same limits in UTF-16 code units: 4000 per question, 2-8 options, 32 per id, 120 per label and 500 per option description (one astral character such as an emoji counts as 2). Every entry becomes its own card and the run resumes only after EVERY entry is answered. Do not send question/recommended/options alongside this key."
        )
    );
    assert_eq!(questions["items"]["additionalProperties"], json!(false));
    assert_eq!(
        questions["items"]["required"],
        json!(["question", "recommended", "options"])
    );
    assert_eq!(
        questions["items"]["properties"]["question"]["description"],
        json!(
            "One question of the batch. Be specific about the decision and why it matters. Maximum 4000 UTF-16 code units (one astral character such as an emoji counts as 2)."
        )
    );
    assert_eq!(
        questions["items"]["properties"]["recommended"]["description"],
        json!(
            "Id of the option you recommend for THIS question, at most 32 UTF-16 code units (one astral character such as an emoji counts as 2). MUST exactly match one of this entry's option ids; an unknown id is rejected."
        )
    );
    assert_eq!(
        questions["items"]["properties"]["options"]["description"],
        json!(
            "Alternative answers for THIS question, 2-8 entries with unique ids inside the entry. The owner can still reply with free text."
        )
    );
    assert_eq!(
        questions["items"]["properties"]["question"]["maxLength"],
        json!(4000)
    );
    assert_eq!(
        questions["items"]["properties"]["options"]["minItems"],
        json!(2)
    );
    assert_eq!(
        questions["items"]["properties"]["options"]["maxItems"],
        json!(8)
    );

    // D4 (2026-12-02): the runtime counts JS `String.length` (UTF-16 code units) while a JSON
    // Schema `maxLength` counts Unicode code points, so EVERY bounded text field states the unit
    // and the astral-character cost. The exact pins above catch wording drift; this loop states
    // the invariant directly, so a NEW bounded field cannot silently omit it.
    for pointer in [
        "/properties/question/description",
        "/properties/recommended/description",
        "/properties/options/items/properties/id/description",
        "/properties/options/items/properties/label/description",
        "/properties/options/items/properties/description/description",
        "/properties/questions/description",
        "/properties/questions/items/properties/question/description",
        "/properties/questions/items/properties/recommended/description",
        "/properties/questions/items/properties/options/items/properties/id/description",
        "/properties/questions/items/properties/options/items/properties/label/description",
        "/properties/questions/items/properties/options/items/properties/description/description",
    ] {
        let text = schema
            .pointer(pointer)
            .and_then(Value::as_str)
            .unwrap_or_default();

        assert!(
            text.contains("UTF-16 code units"),
            "{pointer} must state that its bound is counted in UTF-16 code units: {text}"
        );
        assert!(
            text.contains("one astral character such as an emoji counts as 2"),
            "{pointer} must state the astral-character cost: {text}"
        );
    }

    // The description is what the model reads: it must state the 1-10 range, the grouping, the
    // all-answers resume rule, and the no-mixing rule.
    assert!(
        entry
            .description
            .contains("For 1-10 INDEPENDENT questions in one go supply `questions: [...]`"),
        "{}",
        entry.description
    );
    assert!(
        entry
            .description
            .contains("every question becomes its own card and the run resumes only after EVERY question is answered"),
        "{}",
        entry.description
    );
    assert!(
        entry.description.contains("Never mix the two forms"),
        "{}",
        entry.description
    );
    assert!(
        !entry.description.contains("2-10")
            && !questions["description"]
                .as_str()
                .unwrap_or_default()
                .contains("2-10"),
        "the standardized range is 1-10 everywhere"
    );
    assert!(
        !entry
            .description
            .contains("Ask at most one focused question")
    );
}

/// One parked answer: the request the host was given plus the oneshot the test answers with.
type ParkedAnswer = (Value, tokio::sync::oneshot::Sender<Value>);

/// A batch host that registers every request and WAITS for the test to answer it. This is the
/// only way to observe the fan-out's two ordering promises: all N register before any answer,
/// and the tool call settles only after the LAST one.
struct ParkingBatchHost {
    parked: std::sync::Arc<std::sync::Mutex<Vec<Option<ParkedAnswer>>>>,
}

impl ParkingBatchHost {
    fn new() -> Self {
        Self {
            parked: std::sync::Arc::new(std::sync::Mutex::new(Vec::new())),
        }
    }

    fn requests(&self) -> Vec<Value> {
        self.parked
            .lock()
            .expect("the parking lot")
            .iter()
            .flatten()
            .map(|(request, _)| request.clone())
            .collect()
    }

    fn answer(&self, index: usize, answer: Value) {
        let (_, sender) = self
            .parked
            .lock()
            .expect("the parking lot")
            .get_mut(index)
            .and_then(Option::take)
            .expect("that question is still parked");
        sender.send(answer).expect("the batch is still waiting");
    }
}

impl ActionHost for ParkingBatchHost {
    fn request(
        &self,
        request: Value,
    ) -> futures_util::future::BoxFuture<'static, Result<Value, String>> {
        let parked = std::sync::Arc::clone(&self.parked);

        Box::pin(async move {
            let (sender, receiver) = tokio::sync::oneshot::channel();
            parked
                .lock()
                .expect("the parking lot")
                .push(Some((request, sender)));

            receiver
                .await
                .map_err(|_| "the test dropped this answer".to_owned())
        })
    }
}

/// A batch host that answers every request with a custom text of exactly 4,000 characters, so
/// ten answers model the largest legal batch. The per-answer prefix makes delivery order
/// observable.
struct LongAnswerBatchHost {
    calls: AtomicUsize,
}

impl ActionHost for LongAnswerBatchHost {
    fn request(
        &self,
        _request: Value,
    ) -> futures_util::future::BoxFuture<'static, Result<Value, String>> {
        let index = self.calls.fetch_add(1, Ordering::SeqCst);

        Box::pin(async move {
            Ok(json!({
                "requestId": format!("req-long-{index:02}"),
                "choice": {
                    "kind": "custom",
                    // "a0:" is 3 characters, so 3 + 3,997 = 4,000.
                    "text": format!("a{index}:{}", "x".repeat(3_997)),
                },
                "source": if index.is_multiple_of(2) { "owner" } else { "auto" },
            }))
        })
    }
}

/// Answers every question with the SAME custom text. Batch budget tests use it to pin the exact
/// bytes the result must carry: the text is chosen to be legal at the character cap while costing
/// far more (or far less) than its UTF-16 length in the serialized JSON.
struct FixedCustomBatchHost {
    text: String,
    calls: AtomicUsize,
}

impl ActionHost for FixedCustomBatchHost {
    fn request(
        &self,
        _request: Value,
    ) -> futures_util::future::BoxFuture<'static, Result<Value, String>> {
        let index = self.calls.fetch_add(1, Ordering::SeqCst);
        let text = self.text.clone();

        Box::pin(async move {
            Ok(json!({
                "requestId": format!("req-fixed-{index:02}"),
                "choice": { "kind": "custom", "text": text },
                "source": "owner",
            }))
        })
    }
}

/// A batch host that REJECTS every question whose text contains one of `failures` (each with its
/// own message) and answers the rest with option `a`. Distinct messages make the PRIMARY-failure
/// selection observable when more than one entry fails: the sentence must name the lowest index,
/// never the first one by time.
struct BatchHostWithFailures {
    failures: Vec<(&'static str, &'static str)>,
    calls: AtomicUsize,
}

impl ActionHost for BatchHostWithFailures {
    fn request(
        &self,
        request: Value,
    ) -> futures_util::future::BoxFuture<'static, Result<Value, String>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let question = request
            .get("question")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        let failure = self
            .failures
            .iter()
            .find(|(needle, _)| question.contains(*needle))
            .map(|(_, message)| (*message).to_owned());

        Box::pin(async move {
            if let Some(message) = failure {
                return Err(message);
            }

            Ok(json!({
                "requestId": format!("req-{question}"),
                "choice": { "kind": "option", "optionId": "a" },
                "source": "owner",
            }))
        })
    }
}

/// A batch host that returns `payload` for the question whose text contains `bad_answer_at` and a
/// normal option-a answer for the rest. Used to prove a `compact_batch_answer` PROJECTION failure
/// (bad envelope, unoffered option id) is reported as that question's failure - with the other
/// answers preserved - rather than as a host rejection or a partial success.
struct ProjectionFailingBatchHost {
    bad_answer_at: &'static str,
    payload: Value,
    calls: AtomicUsize,
}

impl ActionHost for ProjectionFailingBatchHost {
    fn request(
        &self,
        request: Value,
    ) -> futures_util::future::BoxFuture<'static, Result<Value, String>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let question = request
            .get("question")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        let payload = self.payload.clone();
        let bad = question.contains(self.bad_answer_at);

        Box::pin(async move {
            if bad {
                return Ok(payload);
            }

            Ok(json!({
                "requestId": format!("req-{question}"),
                "choice": { "kind": "option", "optionId": "a" },
                "source": "owner",
            }))
        })
    }
}

/// A batch host for the failure-budget test: nine 4,000-character custom answers and a rejection
/// for the last question. The recovered document is far larger than the 32 KiB failure envelope,
/// so the note must drop answers and SAY SO instead of letting `failed_outcome` cut the message.
struct LongAnswerFailingBatchHost {
    calls: AtomicUsize,
}

impl ActionHost for LongAnswerFailingBatchHost {
    fn request(
        &self,
        request: Value,
    ) -> futures_util::future::BoxFuture<'static, Result<Value, String>> {
        let index = self.calls.fetch_add(1, Ordering::SeqCst);
        let question = request
            .get("question")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();

        Box::pin(async move {
            if question.ends_with("ten?") {
                return Err("the owner went offline".to_owned());
            }

            Ok(json!({
                "requestId": format!("req-long-{index:02}"),
                "choice": {
                    "kind": "custom",
                    // "a0:" is 3 characters, so 3 + 3,997 = 4,000.
                    "text": format!("a{index}:{}", "x".repeat(3_997)),
                },
                "source": "owner",
            }))
        })
    }
}

/// A batch mints N NORMAL single-question requests: every one registers (its own pending entry,
/// its own answer), none settles the call until ALL are answered, and the result is the compact
/// `{answers:[...]}` array in INPUT order with option labels resolved from the original question.
#[tokio::test]
async fn an_action_request_batch_fans_out_waits_for_every_answer_and_returns_compact_answers() {
    let runtime = registry();
    let fixture = Fixture::new("action-batch-wait");
    let host = std::sync::Arc::new(ParkingBatchHost::new());

    let batch = json!({
        "questions": [
            {
                "question": "  Which build should ship?  ",
                "recommended": " b ",
                "options": [
                    { "id": "a", "label": " Debug " },
                    { "id": "b", "label": " Release ", "description": " ship the release " }
                ]
            },
            {
                "question": "Which channel?",
                "recommended": "beta",
                "options": [
                    { "id": "stable", "label": "Stable" },
                    { "id": "beta", "label": "Beta" }
                ]
            }
        ]
    });

    let mut call = Box::pin(call_with_action(
        &runtime,
        "actionRequest",
        batch,
        &fixture.directory,
        std::sync::Arc::clone(&host) as std::sync::Arc<dyn ActionHost>,
    ));

    // The first poll drives join_all through every host future's FIRST poll, which is where
    // StoreActionHost registers a pending question. Both are therefore live before any answer.
    assert!(
        futures_util::poll!(call.as_mut()).is_pending(),
        "the batch waits for its answers"
    );

    let parked = host.requests();
    assert_eq!(
        parked.len(),
        2,
        "both questions registered before any answer"
    );
    assert_eq!(
        parked[0],
        json!({
            "question": "Which build should ship?",
            "recommended": "b",
            "options": [
                { "id": "a", "label": "Debug" },
                { "id": "b", "label": "Release", "description": "ship the release" }
            ],
            "allowCustom": true,
        }),
        "each entry is the canonical legacy request, trimmed, with allowCustom"
    );
    assert_eq!(
        parked[1]["question"],
        json!("Which channel?"),
        "input order is preserved"
    );

    // Answering only the FIRST question must not settle the call.
    host.answer(
        0,
        json!({
            "requestId": "req-batch-1",
            "choice": { "kind": "option", "optionId": "b" },
            "source": "owner",
        }),
    );

    assert!(
        futures_util::poll!(call.as_mut()).is_pending(),
        "the call resumes only after EVERY question is answered"
    );

    // The second answer is a free-text answer from an automatic owner fork; branchId is part of the
    // recorded envelope but is deliberately absent from the compact batch entry.
    host.answer(
        1,
        json!({
            "requestId": "req-batch-2",
            "choice": { "kind": "custom", "text": "ship beta" },
            "source": "auto",
            "branchId": "branch-7",
        }),
    );

    let outcome = match futures_util::poll!(call.as_mut()) {
        std::task::Poll::Ready(outcome) => outcome,
        std::task::Poll::Pending => {
            panic!("both questions were answered, so the batch must settle")
        }
    };

    assert!(outcome.ok, "{outcome:?}");
    assert_eq!(outcome.error, None);
    assert_eq!(outcome.panels, None);
    assert_eq!(outcome.media, None);
    assert_eq!(
        outcome.content,
        json!({
            "answers": [
                {
                    "index": 1,
                    "requestId": "req-batch-1",
                    "answeredBy": "owner",
                    "choice": { "kind": "option", "optionId": "b", "label": "Release" },
                },
                {
                    "index": 2,
                    "requestId": "req-batch-2",
                    "answeredBy": "auto",
                    "choice": { "kind": "custom", "text": "ship beta" },
                }
            ]
        })
        .to_string(),
        "the compact result is ordered by input, leads with the 1-based index (TS's literal key \
         order), and carries no descriptions"
    );
}

/// A full legal batch delivers ten 4,000-character custom answers. The compact document is over
/// the ordinary 32 KiB per-result cap, so this pins the batch-only delivery budget (256 KiB since
/// C3): every answer must reach the model, none may be refused or cut.
#[tokio::test]
async fn a_ten_question_batch_delivers_ten_full_length_custom_answers() {
    let runtime = registry();
    let fixture = Fixture::new("action-batch-delivery");
    let budget = typecrate_harness::contract::ACTION_BATCH_RESULT_BUDGET_BYTES;

    assert_eq!(
        typecrate_harness::contract::MODEL_TOOL_RESULT_BUDGET_BYTES,
        32 * 1024,
        "the ordinary single-result cap is not moved"
    );
    // C3: the batch budget must cover the WORST LEGAL batch in the currency the cap is gated in
    // (`payload::model_payload_bytes`, the ESCAPED width of the document inside the model request),
    // not the ASCII approximation the old 64 KiB figure assumed. One answer is at most 4,000
    // UTF-16 code units; a control character is written as `\u00XX` in the batch JSON and that
    // backslash is escaped AGAIN in the payload, so one legal code unit costs at most 7 payload
    // bytes. Ten answers are at most 10 x (4,000 x 7 + 256) + 64. The `const` assertion beside the
    // constant pins the same arithmetic at compile time.
    assert_eq!(budget, 320 * 1024);
    assert!(
        budget >= 10 * (4_000 * 7 + 256) + 64,
        "a legal 10-question batch must fit: ten 4,000-unit control-character answers are \
         ~282 KB of payload, not the ~40 KB the old 64 KiB cap assumed"
    );
    assert!(
        typecrate_harness::contract::MODEL_TOOL_RESULTS_PER_TURN_BUDGET_BYTES < budget,
        "the 96 KiB per-turn aggregate is TS's ledger and has no production caller on this \
         build's delivery path, so the batch budget is the cap that must cover a legal batch"
    );

    let questions = (0..10)
        .map(|index| {
            json!({
                "question": format!("Question {index}?"),
                "recommended": "a",
                "options": [
                    { "id": "a", "label": "A" },
                    { "id": "b", "label": "B" }
                ]
            })
        })
        .collect::<Vec<_>>();

    let outcome = call_with_action(
        &runtime,
        "actionRequest",
        json!({ "questions": questions }),
        &fixture.directory,
        std::sync::Arc::new(LongAnswerBatchHost {
            calls: AtomicUsize::new(0),
        }),
    )
    .await;

    assert!(
        outcome.ok,
        "the batch result is delivered, not refused: {outcome:?}"
    );
    assert_eq!(outcome.error, None);

    // The premise: the compact document really is bigger than the ordinary result cap, so only the
    // batch budget can deliver it whole.
    assert!(
        outcome.content.len() > typecrate_harness::contract::MODEL_TOOL_RESULT_BUDGET_BYTES,
        "the fixture must exceed the ordinary 32 KiB cap ({} bytes)",
        outcome.content.len()
    );
    let payload = typecrate_harness::payload::model_payload_bytes(&outcome.content);
    assert!(
        payload <= budget,
        "the batch stays inside its own 320 KiB payload budget ({payload} bytes)"
    );

    let document: Value = serde_json::from_str(&outcome.content).expect("the batch result is JSON");
    let answers = document["answers"].as_array().expect("the answers array");

    assert_eq!(answers.len(), 10);
    for (index, answer) in answers.iter().enumerate() {
        assert_eq!(answer["index"], json!(index + 1), "1-based input position");
        assert_eq!(answer["requestId"], json!(format!("req-long-{index:02}")));
        assert_eq!(
            answer["answeredBy"],
            json!(if index.is_multiple_of(2) {
                "owner"
            } else {
                "auto"
            })
        );
        assert_eq!(answer["choice"]["kind"], json!("custom"));
        assert_eq!(
            answer["choice"]["text"],
            json!(format!("a{index}:{}", "x".repeat(3_997))),
            "answer {index} reaches the model in full, in input order"
        );
        assert_eq!(answer["choice"]["text"].as_str().map(str::len), Some(4_000));
    }
}

/// C3: ten answers of 2,000 emoji each are LEGAL - 2,000 astral scalars are 4,000 UTF-16 code units
/// per answer - but serialize to ~80 KB of UTF-8, above the old 64 KiB batch budget. The whole
/// document must be delivered; a refusal would lose all ten answers at once (`bound_with_reason`
/// refuses an oversized JSON document rather than slicing it).
#[tokio::test]
async fn a_ten_question_batch_delivers_emoji_answers_at_the_character_cap() {
    let runtime = registry();
    let fixture = Fixture::new("action-batch-emoji");
    let emoji = "\u{1F600}".repeat(2_000);

    // The premise: the text is legal (4,000 UTF-16 code units) and multi-byte.
    assert_eq!(emoji.encode_utf16().count(), 4_000);
    assert_eq!(emoji.len(), 8_000, "four UTF-8 bytes per astral scalar");

    let questions = (0..10)
        .map(|index| {
            json!({
                "question": format!("Question {index}?"),
                "recommended": "a",
                "options": [
                    { "id": "a", "label": "A" },
                    { "id": "b", "label": "B" }
                ]
            })
        })
        .collect::<Vec<_>>();

    let outcome = call_with_action(
        &runtime,
        "actionRequest",
        json!({ "questions": questions }),
        &fixture.directory,
        std::sync::Arc::new(FixedCustomBatchHost {
            text: emoji.clone(),
            calls: AtomicUsize::new(0),
        }),
    )
    .await;

    assert!(
        outcome.ok,
        "ten LEGAL multi-byte answers must be delivered, not refused whole: {outcome:?}"
    );
    assert_eq!(outcome.error, None);

    // The regression boundary: this document is bigger than the old 64 KiB batch budget.
    assert!(
        outcome.content.len() > 64 * 1024,
        "the fixture must exceed the old 64 KiB batch budget ({} bytes)",
        outcome.content.len()
    );
    let payload = typecrate_harness::payload::model_payload_bytes(&outcome.content);
    assert!(
        payload <= typecrate_harness::contract::ACTION_BATCH_RESULT_BUDGET_BYTES,
        "the payload stays inside the current batch budget ({payload} bytes)"
    );

    let document: Value = serde_json::from_str(&outcome.content).expect("the batch result is JSON");
    let answers = document["answers"].as_array().expect("the answers array");
    assert_eq!(answers.len(), 10);
    for (index, answer) in answers.iter().enumerate() {
        assert_eq!(answer["index"], json!(index + 1));
        assert_eq!(answer["choice"]["kind"], json!("custom"));
        assert_eq!(
            answer["choice"]["text"],
            json!(emoji),
            "answer {index} arrives in full"
        );
    }
}

/// C3, the absolute worst case: control characters (U+0001) escape to SIX JSON bytes per UTF-16
/// code unit, so a legal 10 x 4,000-unit batch is ~240 KB. It must still be delivered whole.
#[tokio::test]
async fn a_ten_question_batch_delivers_control_character_answers_at_the_character_cap() {
    let runtime = registry();
    let fixture = Fixture::new("action-batch-control");
    let control = "\u{0001}".repeat(4_000);

    assert_eq!(control.encode_utf16().count(), 4_000);

    let questions = (0..10)
        .map(|index| {
            json!({
                "question": format!("Question {index}?"),
                "recommended": "a",
                "options": [
                    { "id": "a", "label": "A" },
                    { "id": "b", "label": "B" }
                ]
            })
        })
        .collect::<Vec<_>>();

    let outcome = call_with_action(
        &runtime,
        "actionRequest",
        json!({ "questions": questions }),
        &fixture.directory,
        std::sync::Arc::new(FixedCustomBatchHost {
            text: control.clone(),
            calls: AtomicUsize::new(0),
        }),
    )
    .await;

    assert!(
        outcome.ok,
        "the widest legal escapes must fit the batch budget: {outcome:?}"
    );
    assert_eq!(outcome.error, None);
    assert!(
        outcome.content.len() > 10 * 4_000 * 5,
        "the worst-case document must really spend the escape width ({} bytes)",
        outcome.content.len()
    );

    // THE GATE IS THE PAYLOAD, NOT THE DOCUMENT: each `\u0001` is 6 document bytes and costs 7
    // payload bytes (its backslash is escaped again when the document becomes a JSON string).
    let payload = typecrate_harness::payload::model_payload_bytes(&outcome.content);
    assert!(
        payload > 10 * 4_000 * 6,
        "the payload must exceed the document-only estimate ({payload} bytes)"
    );
    assert!(
        payload <= typecrate_harness::contract::ACTION_BATCH_RESULT_BUDGET_BYTES,
        "the worst case stays inside the batch budget ({payload} bytes)"
    );

    let document: Value = serde_json::from_str(&outcome.content).expect("the batch result is JSON");
    let answers = document["answers"].as_array().expect("the answers array");
    assert_eq!(answers.len(), 10);
    for answer in answers {
        assert_eq!(answer["choice"]["text"], json!(control));
    }
}

/// D9 (2026-12-02) - one failed question still fails the whole batch (a partial `answers` array as
/// a SUCCESS would read as a complete batch), but the failure now speaks TS's vocabulary: the
/// primary failure is named 1-based (`actionRequest owner handler failed for question 2 of 3: …`),
/// and the answers that DID settle ride along in the compact `{"answers":[…]}` document inside
/// TS's obtained-answer note (D2/T-A). Every future is still awaited: all three host calls happen,
/// because this host seam has no cancellation.
#[tokio::test]
async fn a_failed_batch_question_names_its_1_based_index_and_carries_the_obtained_answers() {
    let runtime = registry();
    let fixture = Fixture::new("action-batch-failure");
    let host = std::sync::Arc::new(BatchHostWithFailures {
        failures: vec![("two", "the owner went offline")],
        calls: AtomicUsize::new(0),
    });

    let question = |label: &str| {
        json!({
            "question": format!("Question {label}?"),
            "recommended": "a",
            "options": [
                { "id": "a", "label": "A" },
                { "id": "b", "label": "B" }
            ]
        })
    };

    let outcome = call_with_action(
        &runtime,
        "actionRequest",
        json!({ "questions": [question("one"), question("two"), question("three")] }),
        &fixture.directory,
        std::sync::Arc::clone(&host) as std::sync::Arc<dyn ActionHost>,
    )
    .await;

    assert!(!outcome.ok);
    assert_eq!(
        host.calls.load(Ordering::SeqCst),
        3,
        "every question was still asked"
    );
    let expected = concat!(
        "Tool \"actionRequest\" failed: actionRequest owner handler failed for question 2 of 3: ",
        "the owner went offline\n\n",
        "The 2 answers already obtained before the failure were for questions 1, 3: ",
        "{\"answers\":[",
        "{\"index\":1,\"requestId\":\"req-Question one?\",\"answeredBy\":\"owner\",",
        "\"choice\":{\"kind\":\"option\",\"optionId\":\"a\",\"label\":\"A\"}},",
        "{\"index\":3,\"requestId\":\"req-Question three?\",\"answeredBy\":\"owner\",",
        "\"choice\":{\"kind\":\"option\",\"optionId\":\"a\",\"label\":\"A\"}}",
        "]}."
    );
    assert_eq!(outcome.error.as_deref(), Some(expected));
    assert_eq!(outcome.content, expected);
}

/// D9 - when MORE THAN ONE question fails, the sentence names the LOWEST failed input index as the
/// primary (deterministic, independent of settlement order) and lists the rest in this crate's
/// 0-based `questions[i]` spelling. The single obtained answer keeps the singular grammar.
#[tokio::test]
async fn a_batch_with_several_failures_names_the_lowest_and_lists_the_rest() {
    let runtime = registry();
    let fixture = Fixture::new("action-batch-multi-failure");
    let host = std::sync::Arc::new(BatchHostWithFailures {
        failures: vec![
            ("three", "the answer door was closed"),
            ("two", "the owner went offline"),
        ],
        calls: AtomicUsize::new(0),
    });

    let question = |label: &str| {
        json!({
            "question": format!("Question {label}?"),
            "recommended": "a",
            "options": [
                { "id": "a", "label": "A" },
                { "id": "b", "label": "B" }
            ]
        })
    };

    let outcome = call_with_action(
        &runtime,
        "actionRequest",
        json!({ "questions": [question("one"), question("two"), question("three")] }),
        &fixture.directory,
        std::sync::Arc::clone(&host) as std::sync::Arc<dyn ActionHost>,
    )
    .await;

    assert!(!outcome.ok);
    assert_eq!(
        host.calls.load(Ordering::SeqCst),
        3,
        "every question was still asked"
    );
    // The host's `failures` vector is deliberately out of index order; the SENTENCE still names
    // question 2 (index 1) as primary because the dispatch walks the input order.
    let expected = concat!(
        "Tool \"actionRequest\" failed: actionRequest owner handler failed for question 2 of 3: ",
        "the owner went offline Other questions also failed: questions[2].\n\n",
        "The answer already obtained before the failure was for question 1: ",
        "{\"answers\":[{\"index\":1,\"requestId\":\"req-Question one?\",\"answeredBy\":\"owner\",",
        "\"choice\":{\"kind\":\"option\",\"optionId\":\"a\",\"label\":\"A\"}}]}."
    );
    assert_eq!(outcome.error.as_deref(), Some(expected));
    assert_eq!(outcome.content, expected);
}

/// D9 - a `compact_batch_answer` PROJECTION failure is that question's failure, reported with the
/// same primary sentence and the other answers preserved. (The host answered; the recorded choice
/// names an option the question never offered, which is a host/runtime contract break.)
#[tokio::test]
async fn a_batch_projection_failure_is_a_question_failure_and_keeps_the_other_answers() {
    let runtime = registry();
    let fixture = Fixture::new("action-batch-projection-failure");
    let host = std::sync::Arc::new(ProjectionFailingBatchHost {
        bad_answer_at: "two",
        payload: json!({
            "requestId": "req-bad",
            "choice": { "kind": "option", "optionId": "zzz" },
            "source": "owner",
        }),
        calls: AtomicUsize::new(0),
    });

    let question = |label: &str| {
        json!({
            "question": format!("Question {label}?"),
            "recommended": "a",
            "options": [
                { "id": "a", "label": "A" },
                { "id": "b", "label": "B" }
            ]
        })
    };

    let outcome = call_with_action(
        &runtime,
        "actionRequest",
        json!({ "questions": [question("one"), question("two"), question("three")] }),
        &fixture.directory,
        std::sync::Arc::clone(&host) as std::sync::Arc<dyn ActionHost>,
    )
    .await;

    assert!(!outcome.ok);
    assert_eq!(
        host.calls.load(Ordering::SeqCst),
        3,
        "every question was still asked"
    );
    let expected = concat!(
        "Tool \"actionRequest\" failed: actionRequest owner handler failed for question 2 of 3: ",
        "the answer chose option \"zzz\", which this question never offered\n\n",
        "The 2 answers already obtained before the failure were for questions 1, 3: ",
        "{\"answers\":[",
        "{\"index\":1,\"requestId\":\"req-Question one?\",\"answeredBy\":\"owner\",",
        "\"choice\":{\"kind\":\"option\",\"optionId\":\"a\",\"label\":\"A\"}},",
        "{\"index\":3,\"requestId\":\"req-Question three?\",\"answeredBy\":\"owner\",",
        "\"choice\":{\"kind\":\"option\",\"optionId\":\"a\",\"label\":\"A\"}}",
        "]}."
    );
    assert_eq!(outcome.error.as_deref(), Some(expected));
    assert_eq!(outcome.content, expected);
}

/// The OTHER `compact_batch_answer` projection failure: an answer envelope that is not a
/// `HarnessActionAnswer` at all. It is that question's failure (TS validates an answer before
/// reporting it), and the note still carries the answers that projected cleanly. The serde tail is
/// quoted in full because it is deterministic for an in-memory `Value` input.
#[tokio::test]
async fn a_batch_bad_answer_envelope_is_a_question_failure_and_keeps_the_other_answers() {
    let runtime = registry();
    let fixture = Fixture::new("action-batch-envelope-failure");
    let host = std::sync::Arc::new(ProjectionFailingBatchHost {
        bad_answer_at: "two",
        payload: json!({ "unexpected": true }),
        calls: AtomicUsize::new(0),
    });

    let question = |label: &str| {
        json!({
            "question": format!("Question {label}?"),
            "recommended": "a",
            "options": [
                { "id": "a", "label": "A" },
                { "id": "b", "label": "B" }
            ]
        })
    };

    let outcome = call_with_action(
        &runtime,
        "actionRequest",
        json!({ "questions": [question("one"), question("two"), question("three")] }),
        &fixture.directory,
        std::sync::Arc::clone(&host) as std::sync::Arc<dyn ActionHost>,
    )
    .await;

    assert!(!outcome.ok);
    assert_eq!(
        host.calls.load(Ordering::SeqCst),
        3,
        "every question was still asked"
    );
    let expected = concat!(
        "Tool \"actionRequest\" failed: actionRequest owner handler failed for question 2 of 3: ",
        "the host returned an answer that is not a HarnessActionAnswer: missing field `requestId`",
        "\n\nThe 2 answers already obtained before the failure were for questions 1, 3: ",
        "{\"answers\":[",
        "{\"index\":1,\"requestId\":\"req-Question one?\",\"answeredBy\":\"owner\",",
        "\"choice\":{\"kind\":\"option\",\"optionId\":\"a\",\"label\":\"A\"}},",
        "{\"index\":3,\"requestId\":\"req-Question three?\",\"answeredBy\":\"owner\",",
        "\"choice\":{\"kind\":\"option\",\"optionId\":\"a\",\"label\":\"A\"}}",
        "]}."
    );
    assert_eq!(outcome.error.as_deref(), Some(expected));
    assert_eq!(outcome.content, expected);
}

/// D9 - the SINGLE form shares TS's owner-handler sentence too: a rejecting host answers exactly
/// `actionRequest owner handler failed: <message>` (`harness.ts:14954-14960`), so a caller can
/// tell an owner-handler failure from every other failed call. Before D9 the raw host string was
/// the failure message.
#[tokio::test]
async fn a_rejecting_single_action_host_uses_the_ts_owner_handler_sentence() {
    let runtime = registry();
    let fixture = Fixture::new("action-single-failure");
    let host = std::sync::Arc::new(RejectingActionHost {
        calls: AtomicUsize::new(0),
    });

    let outcome = call_with_action(
        &runtime,
        "actionRequest",
        json!({
            "question": "Which build should ship?",
            "recommended": "a",
            "options": [
                { "id": "a", "label": "Debug" },
                { "id": "b", "label": "Release" }
            ],
        }),
        &fixture.directory,
        std::sync::Arc::clone(&host) as std::sync::Arc<dyn ActionHost>,
    )
    .await;

    assert!(!outcome.ok);
    assert_eq!(
        host.calls.load(Ordering::SeqCst),
        1,
        "the single question reached the host once"
    );
    let expected = "Tool \"actionRequest\" failed: actionRequest owner handler failed: the owner \
                    went offline";
    assert_eq!(outcome.error.as_deref(), Some(expected));
    assert_eq!(outcome.content, expected);
}

/// The failure that rides the batch's 32 KiB envelope is bounded HERE, before delivery: nine
/// full-length recovered answers cannot fit, so the note keeps what fits, drops the rest from the
/// END, and says how many were omitted. The delivered failure must stay inside
/// `MODEL_TOOL_RESULT_BUDGET_BYTES` (an over-budget prose message would be head/tail cut by
/// `failed_outcome`, and a cut document would not parse).
#[tokio::test]
async fn a_failed_batch_with_large_answers_stays_inside_the_failure_budget_and_marks_truncation() {
    let runtime = registry();
    let fixture = Fixture::new("action-batch-failure-budget");
    let host = std::sync::Arc::new(LongAnswerFailingBatchHost {
        calls: AtomicUsize::new(0),
    });

    let questions = [
        "one", "two", "three", "four", "five", "six", "seven", "eight", "nine", "ten",
    ]
    .iter()
    .map(|label| {
        json!({
            "question": format!("Question {label}?"),
            "recommended": "a",
            "options": [
                { "id": "a", "label": "A" },
                { "id": "b", "label": "B" }
            ]
        })
    })
    .collect::<Vec<_>>();

    let outcome = call_with_action(
        &runtime,
        "actionRequest",
        json!({ "questions": questions }),
        &fixture.directory,
        std::sync::Arc::clone(&host) as std::sync::Arc<dyn ActionHost>,
    )
    .await;

    assert!(!outcome.ok);
    assert_eq!(
        host.calls.load(Ordering::SeqCst),
        10,
        "every question was still asked"
    );
    assert_eq!(
        outcome.error.as_deref(),
        Some(outcome.content.as_str()),
        "the failure itself is delivered, never re-cut by the result envelope"
    );
    assert!(
        typecrate_harness::payload::model_payload_bytes(&outcome.content)
            <= typecrate_harness::contract::MODEL_TOOL_RESULT_BUDGET_BYTES,
        "the capped failure must fit the ordinary 32 KiB failure envelope ({} payload bytes)",
        typecrate_harness::payload::model_payload_bytes(&outcome.content)
    );
    assert!(
        outcome.content.starts_with(
            "Tool \"actionRequest\" failed: actionRequest owner handler failed for question 10 of \
             10: the owner went offline"
        ),
        "{}",
        &outcome.content[..200]
    );

    // The note's document must still be a LEGAL array of the answers that fit, and the marker must
    // count the rest. The surviving entries are the earliest questions, in input order.
    let document_start = outcome
        .content
        .find("{\"answers\":[")
        .expect("the obtained-answer note carries its document");
    let document_end = outcome
        .content
        .find("]}.\n\n(")
        .expect("the document is followed by the omission marker")
        // The match starts at the closing `]}`, so +2 ends the document exactly there.
        + 2;
    let document: Value = serde_json::from_str(&outcome.content[document_start..document_end])
        .expect("the surviving document is never sliced");
    let kept = document["answers"]
        .as_array()
        .expect("the answers array")
        .len();
    let omitted = 9 - kept;

    assert!(
        (1..9).contains(&kept),
        "some answers fit and some do not ({kept} kept, {omitted} omitted)"
    );
    assert!(
        outcome.content.ends_with(&format!(
            "({omitted} further obtained {} {} omitted: the failure must stay inside the \
             32768-byte tool-result budget.)",
            if omitted == 1 { "answer" } else { "answers" },
            if omitted == 1 { "is" } else { "are" },
        )),
        "the marker must state how many answers were omitted: {}",
        &outcome.content[outcome.content.len() - 200..]
    );
}

/// Validation parity for both forms: exact keys at every level, the 1-10 batch range, and the
/// per-question bounds/business rules. Every case is REJECTED before a host is asked, so the
/// duration is 0.
#[tokio::test]
async fn action_request_batch_validation_mirrors_the_advertised_schema() {
    let runtime = registry();
    let fixture = Fixture::new("action-batch-validation");

    let question = |id: &str| {
        json!({
            "question": format!("Question {id}?"),
            "recommended": "a",
            "options": [
                { "id": "a", "label": "A" },
                { "id": "b", "label": "B" }
            ]
        })
    };
    let batch_of = |count: usize| {
        let entries = (0..count)
            .map(|index| question(&index.to_string()))
            .collect::<Vec<_>>();
        json!({ "questions": entries })
    };

    let cases: Vec<(Value, &str)> = vec![
        (
            json!({}),
            "actionRequest received arguments that do not match its schema: missing required property \"question\".",
        ),
        (
            json!({
                "question": "Single?",
                "recommended": "a",
                "options": [{ "id": "a", "label": "A" }, { "id": "b", "label": "B" }],
                "questions": [question("x")],
            }),
            "actionRequest parameters must declare exactly one form: question/recommended/options for ONE question, or questions for a batch of 1-10 independent questions; the two forms cannot be mixed.",
        ),
        (
            json!({ "questions": {} }),
            "actionRequest questions must be an array of question objects.",
        ),
        (
            json!({ "questions": [] }),
            "actionRequest questions must hold between 1 and 10 entries; received 0.",
        ),
        (
            batch_of(11),
            "actionRequest questions must hold between 1 and 10 entries; received 11.",
        ),
        (
            json!({ "questions": [question("x")], "extra": 1 }),
            "actionRequest has unknown property \"extra\". Allowed properties: question, recommended, options, questions.",
        ),
        (
            json!({ "questions": [{
                "question": "Question?",
                "recommended": "a",
                "options": [{ "id": "a", "label": "A" }, { "id": "b", "label": "B" }],
                "extra": 1,
            }] }),
            "actionRequest questions[0] has unknown property \"extra\". Allowed properties: question, recommended, options.",
        ),
        (
            json!({ "questions": [7] }),
            "actionRequest questions[0] must be an object.",
        ),
        (
            json!({ "questions": [{
                "question": "Question?",
                "recommended": "a",
                "options": [{ "id": "a", "label": "A" }, { "id": "a", "label": "Again" }],
            }] }),
            "actionRequest questions[0].options[1].id duplicates option id \"a\".",
        ),
        (
            json!({ "questions": [{
                "question": "Question?",
                "recommended": "a",
                "options": [{ "id": "a", "label": "A" }, { "id": "bad id", "label": "Bad" }],
            }] }),
            "actionRequest questions[0].options[1].id must be a string of letters, digits, \"_\" or \"-\" (1-32 characters).",
        ),
        (
            json!({ "questions": [{
                "question": "Question?",
                "recommended": "a",
                "options": [
                    { "id": "a", "label": "L".repeat(121) },
                    { "id": "b", "label": "B" }
                ],
            }] }),
            "actionRequest questions[0].options[0].label must be a non-empty string of at most 120 characters for \"a\".",
        ),
        (
            json!({ "questions": [{
                "question": "Question?",
                "recommended": "a",
                "options": [
                    { "id": "a", "label": "A", "description": "D".repeat(501) },
                    { "id": "b", "label": "B" }
                ],
            }] }),
            "actionRequest questions[0].options[0].description must be a string of at most 500 characters.",
        ),
        (
            json!({ "questions": [{
                "question": "Question?",
                "recommended": "x",
                "options": [{ "id": "a", "label": "A" }, { "id": "b", "label": "B" }],
            }] }),
            "actionRequest questions[0].recommended \"x\" is not one of the supplied option ids.",
        ),
        (
            json!({ "questions": [{
                "question": "   ",
                "recommended": "a",
                "options": [{ "id": "a", "label": "A" }, { "id": "b", "label": "B" }],
            }] }),
            "actionRequest questions[0].question must be a non-blank string of at most 4000 characters.",
        ),
        (
            json!({
                "question": "Single?",
                "recommended": "a",
                "options": [{ "id": "a", "label": "A" }, { "id": "b", "label": "B" }],
                "allowCustom": true,
            }),
            "actionRequest has unknown property \"allowCustom\". Allowed properties: question, recommended, options, questions.",
        ),
        (
            json!({
                "question": "q".repeat(4_001),
                "recommended": "a",
                "options": [{ "id": "a", "label": "A" }, { "id": "b", "label": "B" }],
            }),
            "actionRequest question must be a non-blank string of at most 4000 characters.",
        ),
        (
            json!({
                "question": "Single?",
                "recommended": "a",
                "options": [
                    { "id": "a", "label": "A" }, { "id": "b", "label": "B" },
                    { "id": "c", "label": "C" }, { "id": "d", "label": "D" },
                    { "id": "e", "label": "E" }, { "id": "f", "label": "F" },
                    { "id": "g", "label": "G" }, { "id": "h", "label": "H" },
                    { "id": "i", "label": "I" }
                ],
            }),
            "actionRequest options must hold between 2 and 8 entries; received 9.",
        ),
        (
            json!({
                "question": "Single?",
                "options": [{ "id": "a", "label": "A" }, { "id": "b", "label": "B" }],
            }),
            "actionRequest received arguments that do not match its schema: missing required property \"recommended\".",
        ),
    ];

    for (arguments, expected) in cases {
        let described = arguments.to_string();
        let outcome = call_with_action(
            &runtime,
            "actionRequest",
            arguments,
            &fixture.directory,
            std::sync::Arc::new(AnsweringActionHost),
        )
        .await;

        assert!(!outcome.ok, "`{described}` must be rejected");
        assert_eq!(outcome.error.as_deref(), Some(expected), "`{described}`");
        assert_eq!(
            outcome.duration_ms, 0,
            "`{described}` never reached the host"
        );
    }
}

#[tokio::test]
async fn a_catalogued_only_tool_fails_well_formed_and_never_panics() {
    let runtime = registry();
    let fixture = Fixture::new("catalogued-only");

    for name in [
        "toolRegistry",
        "toolCreate",
        // W7b/T16: `threadFork` LEFT this list — the branch runtime landed. Its registry-level
        // door is the baseline entry's own throw, pinned in `tests/thread_fork.rs`.
        // W8/T17: `threadRead` and `threadList` LEFT it too — the thread-record vocabulary landed;
        // their doors answer through `tests/thread_records.rs`.
        // W8b/T18: `threadSend` LEFT it — the write runtime landed; its door answers through
        // `tests/thread_write_doors.rs`, pinned below alongside `threadDelete`'s.
        // W9a/T19: `records`, `profiles`, `chapters` and `locations` LEFT it too — the record
        // engine landed; their doors answer through `tests/records.rs`, pinned below.
    ] {
        let outcome = call(&runtime, name, json!({}), &fixture.directory).await;

        assert!(!outcome.ok, "{name} must not report success");
        assert!(
            outcome.content.starts_with("Tool \"") && outcome.content.contains("failed"),
            "{name} answers in the failed-call shape: {}",
            outcome.content
        );
        assert!(
            outcome.content.contains("this server does not support"),
            "{name} names the missing capability"
        );
    }

    // W8b/T18: `threadSend` and `threadDelete` LEFT the list — both doors register Live. A
    // session-less manual call answers each entry's own throw (the reference's
    // `context.harness === undefined` sentences); `threadDelete`'s `{}` form answers the schema
    // gate FIRST (the required `thread` is missing — the bare-string unwrap only fires on a
    // string argument), and its dual-shape read accepts both the wrapper and the bare id.
    for (name, arguments, expected) in [
        (
            "threadSend",
            json!({ "thread": "thread-1", "message": "hi" }),
            "Tool \"threadSend\" failed: threadSend requires the live harness reference.",
        ),
        (
            "threadDelete",
            json!({ "thread": "thread-1" }),
            "Tool \"threadDelete\" failed: threadDelete requires the live harness reference.",
        ),
    ] {
        let outcome = call(&runtime, name, arguments, &fixture.directory).await;

        assert!(!outcome.ok, "{name} must not report success");
        assert_eq!(outcome.content, expected);
    }

    let send_shape = call(&runtime, "threadSend", json!({}), &fixture.directory).await;

    assert!(!send_shape.ok);
    assert_eq!(
        send_shape.content,
        "Tool \"threadSend\" received arguments that do not match its schema: missing required property \"thread\"."
    );

    let delete_shape = call(&runtime, "threadDelete", json!({}), &fixture.directory).await;

    assert!(!delete_shape.ok);
    assert_eq!(
        delete_shape.content,
        "Tool \"threadDelete\" received arguments that do not match its schema: missing required property \"thread\"."
    );

    // W9a/T19: the four record doors LEFT the list — all four register Live. A session-less manual
    // call answers the engine's own no-harness throw (the reference's `context.harness ===
    // undefined` sentence, `src/tools/{records,profiles,chapters,locations}.rs`); the three
    // wrappers' `{}` form answers the schema gate FIRST (the required `action` is missing), and a
    // well-formed `{"action": "list"}` reaches the throw.
    for (name, arguments, expected) in [
        (
            "records",
            json!({}),
            "Tool \"records\" failed: records requires the live harness reference.",
        ),
        (
            "profiles",
            json!({}),
            "Tool \"profiles\" received arguments that do not match its schema: missing required property \"action\".",
        ),
        (
            "profiles",
            json!({ "action": "list" }),
            "Tool \"profiles\" failed: profiles requires the live harness reference.",
        ),
        (
            "chapters",
            json!({}),
            "Tool \"chapters\" received arguments that do not match its schema: missing required property \"action\".",
        ),
        (
            "chapters",
            json!({ "action": "list" }),
            "Tool \"chapters\" failed: chapters requires the live harness reference.",
        ),
        (
            "locations",
            json!({}),
            "Tool \"locations\" received arguments that do not match its schema: missing required property \"action\".",
        ),
        (
            "locations",
            json!({ "action": "list" }),
            "Tool \"locations\" failed: locations requires the live harness reference.",
        ),
    ] {
        let outcome = call(&runtime, name, arguments, &fixture.directory).await;

        assert!(!outcome.ok, "{name} must not report success");
        assert_eq!(outcome.content, expected);
    }

    // W7/T15: `delegate` LEFT this list - the nested-run runtime landed. A well-formed call is no
    // longer a capability refusal: the declared-schema gate answers the missing required property
    // first (the arguments above are `{}`), and a call that clears it reaches the door's own
    // session-required refusal (a global manual call carries no delegation host).
    let delegate_outcome = call(
        &runtime,
        "delegate",
        json!({ "agent": "general", "input": "go" }),
        &fixture.directory,
    )
    .await;

    assert!(!delegate_outcome.ok);
    assert!(
        delegate_outcome
            .content
            .contains("delegate needs a session harness"),
        "the door's session-required refusal: {}",
        delegate_outcome.content
    );

    // W6/T14: `agentManage` and `agentResult` LEFT this list — the invocation ledger landed, so
    // both rows register Live and a session-less manual call answers the baseline entry's own
    // throw (the same door `toolCancel`'s baseline arm carries), not the capability sentence.
    for (name, arguments, throw) in [
        (
            "agentManage",
            json!({}),
            "agentManage requires the live harness reference.",
        ),
        (
            "agentResult",
            json!({ "agent": "general" }),
            "agentResult requires the live harness reference.",
        ),
    ] {
        let outcome = call(&runtime, name, arguments, &fixture.directory).await;

        assert!(!outcome.ok, "{name} must not report success");
        assert_eq!(outcome.content, format!("Tool \"{name}\" failed: {throw}"));
    }

    // W5b-ii: `toolCancel` LEFT this list — the control registers now. The registry-level
    // door carries the baseline entry's own throw (`toolCancel.tool.ts:88-92`): the
    // control belongs to the owning run's launch round, and a manual call has no run to
    // release from. The model-path intercept is pinned in `tests/tool_cancel_sleep.rs`.
    let cancel = call(
        &runtime,
        "toolCancel",
        json!({ "callId": "call-1" }),
        &fixture.directory,
    )
    .await;

    assert!(!cancel.ok);
    assert_eq!(
        cancel.content,
        "Tool \"toolCancel\" failed: toolCancel requires the harness run that owns the pending \
         call; call it from a model tool call."
    );

    // Its shape gate is the row's own: the required `callId` is checked before the body.
    let bare = call(&runtime, "toolCancel", json!({}), &fixture.directory).await;

    assert!(!bare.ok);
    assert_eq!(
        bare.content,
        "Tool \"toolCancel\" received arguments that do not match its schema: missing required \
         property \"callId\"."
    );

    // `search` with no credential answers with the catalogue's own hint.
    let search = call(
        &runtime,
        "search",
        json!({ "query": "anything" }),
        &fixture.directory,
    )
    .await;

    assert!(!search.ok);
    assert_eq!(
        search.error.as_deref(),
        Some(
            "Tool \"search\" failed: Web search has no usable Exa key in config/vault/generated/services-exa.json. Export it with `yarn workspace @config/vault export -- --consumer services-exa`, then restart the harness through `yarn workspace @typecrate/harness start` (a direct `cargo run` must export first)."
        ),
        "an enabled keyless search reports its invocation-time provider dependency"
    );
}

#[tokio::test]
async fn an_unknown_tool_and_missing_required_arguments_are_rejections() {
    let runtime = registry();
    let fixture = Fixture::new("rejections");

    let unknown = call(
        &runtime,
        "definitelyNotATool",
        json!({}),
        &fixture.directory,
    )
    .await;
    // Read the sentence ONCE: `error` moves out of the outcome, so a second `unwrap_or_default`
    // would be a use-after-move.
    let refusal = unknown.error.clone().unwrap_or_default();

    assert!(!unknown.ok);
    assert!(
        refusal.starts_with("Tool \"definitelyNotATool\" is not registered. Available tools: "),
        "the discovery pointer names the tool and lists what is declared: {refusal}"
    );
    assert!(
        refusal.contains("Call toolRequest with capability tags to search the catalogue."),
        "the refusal ends with the action the model can take"
    );
    assert_eq!(unknown.duration_ms, 0, "an immediate refusal executed");
    assert_eq!(unknown.panels, None);
    assert_eq!(unknown.media, None);

    let missing = call(
        &runtime,
        "write",
        json!({ "path": "x" }),
        &fixture.directory,
    )
    .await;

    assert!(!missing.ok);
    assert_eq!(
        missing.error.as_deref(),
        Some(
            "Tool \"write\" received arguments that do not match its schema: missing required property \"files\"."
        )
    );

    let not_object = call(&runtime, "read", json!("package.json"), &fixture.directory).await;

    assert!(!not_object.ok);
    assert!(
        not_object
            .error
            .unwrap_or_default()
            .contains("received arguments that are not a JSON object (string)")
    );
}

#[tokio::test]
async fn every_catalogued_row_has_a_detail_and_a_known_kind() {
    let runtime = registry();
    let fixture = Fixture::new("every-row");

    for entry in catalogue::ENTRIES.iter() {
        let detail = runtime.detail(entry.name);

        if catalogue::is_listed(entry.name) {
            let detail = detail.unwrap_or_else(|| panic!("{} details", entry.name));

            assert!(!detail.summary.description.is_empty());
            assert_eq!(
                detail.parameters.as_ref().expect("a schema")["type"],
                json!("object"),
                "{}'s schema is an object schema",
                entry.name
            );
            assert!(matches!(
                detail.summary.availability.as_ref().map(|a| a.state),
                None | Some(ToolAvailabilityState::Available)
                    | Some(ToolAvailabilityState::Unconfigured)
            ));
        } else {
            // T7b: a `listed: false` row resolves on the session toolbox and the dispatch path, but
            // NOT on the global identified read (`api.ts:1847` looks it up in `coreEntries`, which
            // `tools/descriptors.ts:290-328` already filtered).
            assert!(
                detail.is_none(),
                "{} is unlisted, so GET /tools/{{name}} must not resolve it",
                entry.name
            );
        }

        let outcome = call(&runtime, entry.name, json!({}), &fixture.directory).await;

        // Whatever the answer, the runtime ANSWERS: a call never panics and never leaves the
        // content empty for a failed call.
        if !outcome.ok {
            assert!(
                !outcome.content.is_empty(),
                "{name} explains itself",
                name = entry.name
            );
        }
    }
}

#[test]
fn the_attachment_kind_table_is_the_shared_one() {
    // `download`'s MIME policy and the composer's `kind` share one table, so an image stays an
    // image on both sides of the port.
    assert_eq!(
        typecrate_harness::tools::web::kind_for_mime("image/png"),
        AttachmentKind::Image
    );
    assert_eq!(
        typecrate_harness::tools::web::kind_for_mime("application/octet-stream"),
        AttachmentKind::File
    );
}

// ---------------------------------------------------------------------------
// The delivery currency at the file tools' own ceilings (F8)
// ---------------------------------------------------------------------------
//
// `read` above is the case that used to be REFUSED; these three are the same failure in the three
// other budgeted tools. Each fixture is sized so the TOOL closes its page on its byte allowance
// rather than on its entry cap (`maxResults`/`limit` are pushed to the published maximum so the
// allowance is the only thing that can fire), and each then asserts both halves of the F8 property:
//
//   1. the tool stopped itself and said so - `truncated`, a `nextOffset` that advances, and where
//      the row publishes it, the `stopReason` that names the budget that closed the page;
//   2. the document that stopped there is inside the model-facing cap IN THE CAP'S OWN UNIT, so
//      `crate::tools::result` never receives a result it would refuse. Before F8 the tools measured
//      their content in raw bytes while the cutter charged escaped payload bytes, so a tool that
//      believed it had filled its budget exactly arrived over the cap and a JSON document over the
//      cap is dropped whole.
//
// The page size is DERIVED from the tool's own exported allowance in every test, because the
// overhead inside that allowance echoes the caller's path and patterns: a frozen entry count here
// would be true only at this checkout's path length.

#[tokio::test]
async fn a_glob_page_closed_by_its_byte_allowance_is_delivered_rather_than_refused() {
    let runtime = registry();
    let fixture = Fixture::new("glob-wire-ceiling");

    // 400 names of IDENTICAL width, so the page's charge is the delivered count times one entry's
    // cost - and the cost is the same `entry_wire_bytes` the tool charges with, not a guess at it.
    for index in 0..400 {
        fixture.write(&format!("src/{:0<90}.ts", index), "x");
    }

    let outcome = call(
        &runtime,
        "glob",
        json!({ "patterns": ["**/*.ts"], "maxResults": 1000 }),
        &fixture.directory,
    )
    .await;
    assert!(
        outcome.ok,
        "a glob that fills its page is delivered, not refused: {}",
        outcome.error.unwrap_or_default()
    );

    let budget = typecrate_harness::contract::MODEL_TOOL_RESULT_BUDGET_BYTES;
    let patterns = vec!["**/*.ts".to_owned()];
    let allowance = typecrate_harness::tools::files::glob_page_allowance(&patterns);
    let entry_cost =
        typecrate_harness::payload::entry_wire_bytes(&json!(format!("src/{:0<90}.ts", 0)));
    let fits = allowance / entry_cost;

    // The fixture's precondition: the allowance, not the cap, is what closes this page, and the
    // walk still has names left over to withhold.
    assert!(
        fits < 400 && fits > 100,
        "the allowance holds {fits} of the 400 names at {entry_cost} payload bytes each"
    );

    let document: Value =
        serde_json::from_str(&outcome.content).expect("the delivered result is a JSON document");

    assert_eq!(
        document["files"]
            .as_array()
            .expect("an array of paths")
            .len(),
        fits,
        "the page stops one name before the name that would cross the allowance"
    );
    assert_eq!(
        document["bytes"],
        json!(fits * entry_cost),
        "`bytes` reports what the kept names charged in the delivery currency"
    );
    assert_eq!(document["truncated"], json!(true));
    assert_eq!(
        document["nextOffset"],
        json!(fits),
        "and the cursor advances, so a caller paging this sequence is not trapped"
    );
    assert_eq!(
        document["limit"],
        json!(1000),
        "the cap that did NOT close the page"
    );
    assert_eq!(
        document["stopReason"],
        json!("contentBudget"),
        "the row names the bound that closed it instead of blaming the entry cap"
    );
    assert_eq!(document["contentBudget"], json!(32_768));
    assert!(
        document["note"]
            .as_str()
            .unwrap_or_default()
            .contains("path-text allowance"),
        "and `note` states the allowance by number: {}",
        document["note"]
    );

    let delivered_payload = result::model_payload_bytes(&outcome.content);

    assert!(
        delivered_payload <= budget,
        "a glob that fills its page is inside the cap it publishes: {delivered_payload} payload \
         bytes against a {budget}-byte budget"
    );
}

#[tokio::test]
async fn a_grep_page_closed_by_its_byte_allowance_is_delivered_rather_than_refused() {
    let runtime = registry();
    let fixture = Fixture::new("grep-wire-ceiling");

    // 500 matching lines of identical width: every entry is the same snippet under the same path,
    // so the only variation in an entry's cost is how many digits its line number prints.
    let line = format!("{:0<66}needle", 0);
    let text = (0..500).map(|_| format!("{line}\n")).collect::<String>();

    fixture.write("hits.txt", &text);

    let outcome = call(
        &runtime,
        "grep",
        json!({ "pattern": "needle", "paths": ["hits.txt"], "maxResults": 1000 }),
        &fixture.directory,
    )
    .await;
    assert!(
        outcome.ok,
        "a grep that fills its page is delivered, not refused: {}",
        outcome.error.unwrap_or_default()
    );

    let budget = typecrate_harness::contract::MODEL_TOOL_RESULT_BUDGET_BYTES;
    let allowance = typecrate_harness::tools::files::grep_page_allowance();
    let document: Value =
        serde_json::from_str(&outcome.content).expect("the delivered result is a JSON document");
    let matches = document["matches"].as_array().expect("an array of hits");

    // THE NUMBER THE TOOL PUBLISHES IS THE NUMBER THE CURRENCY CHARGES. `bytes` is no longer the
    // sum of snippet text: it is what the page cost the budget, and this recomputes it from the
    // entries the page actually delivered.
    let charged: usize = matches
        .iter()
        .map(typecrate_harness::payload::entry_wire_bytes)
        .sum();

    assert_eq!(
        document["bytes"],
        json!(charged),
        "the result's `bytes` is the delivery-currency charge for exactly these {} entries",
        matches.len()
    );
    assert!(
        matches.len() >= 100 && matches.len() < 500,
        "the allowance closed the page after {} of the 500 matches",
        matches.len()
    );
    assert!(
        charged + typecrate_harness::payload::entry_wire_bytes(&matches[matches.len() - 1])
            > allowance,
        "and it stopped at {charged} of the {allowance}-byte allowance: one more of these entries \
         would not have fitted"
    );

    // An entry's OWN `bytes` stays the UTF-8 size of its snippet, which is a different number from
    // the page's charge and the unit the caller uses to judge a cut line (`grep.tool.ts:347-351`).
    assert_eq!(matches[0]["bytes"], json!(line.len()));
    assert_eq!(matches[0]["text"], json!(line));
    assert_eq!(matches[0]["line"], json!(1));
    assert_eq!(matches[0]["path"], json!("hits.txt"));

    assert_eq!(document["truncated"], json!(true));
    assert_eq!(document["nextOffset"], json!(matches.len()));
    assert_eq!(
        document["stopReason"],
        json!("contentBudget"),
        "a page the byte budget closed does not blame the result cap"
    );
    assert_eq!(document["contentBudget"], json!(32_768));

    let delivered_payload = result::model_payload_bytes(&outcome.content);

    assert!(
        delivered_payload <= budget,
        "a grep that fills its page is inside the cap it publishes: {delivered_payload} payload \
         bytes against a {budget}-byte budget"
    );
    assert!(
        delivered_payload > budget - 2_048,
        "the page used the ceiling instead of leaving a match of slack: {delivered_payload} spent"
    );
}

#[tokio::test]
async fn a_file_list_page_closed_by_its_byte_allowance_is_delivered_rather_than_refused() {
    let runtime = registry();
    let fixture = Fixture::new("file-list-wire-ceiling");

    // One flat directory, 400 entries of identical width, so the page's charge is the delivered
    // count times one entry's cost.
    for index in 0..400 {
        fixture.write(&format!("src/{:0<90}.ts", index), "x");
    }

    let outcome = call(
        &runtime,
        "files",
        json!({ "paths": ["src"], "limit": 1000 }),
        &fixture.directory,
    )
    .await;
    assert!(
        outcome.ok,
        "a listing that fills its page is delivered, not refused: {}",
        outcome.error.unwrap_or_default()
    );

    let budget = typecrate_harness::contract::MODEL_TOOL_RESULT_BUDGET_BYTES;
    let allowance = typecrate_harness::tools::files::file_list_allowance();
    let entry_cost =
        typecrate_harness::payload::entry_wire_bytes(&json!(format!("src/{:0<90}.ts", 0)));
    let fits = allowance / entry_cost;

    assert!(
        fits < 400 && fits > 100,
        "the allowance holds {fits} of the 400 entries at {entry_cost} payload bytes each"
    );

    let document: Value =
        serde_json::from_str(&outcome.content).expect("the delivered result is a JSON document");

    assert_eq!(
        document["entries"]
            .as_array()
            .expect("an array of entry names")
            .len(),
        fits,
        "the page stops one entry before the entry that would cross the allowance"
    );
    assert_eq!(
        document["bytes"],
        json!(fits * entry_cost),
        "`bytes` is what the delivered names charged the page allowance"
    );
    assert_eq!(document["truncated"], json!(true));
    assert_eq!(document["nextOffset"], json!(fits));
    assert_eq!(document["limit"], json!(1000));
    assert_eq!(document["contentBudget"], json!(32_768));

    let delivered_payload = result::model_payload_bytes(&outcome.content);

    assert!(
        delivered_payload <= budget,
        "a listing that fills its page is inside the cap it publishes: {delivered_payload} payload \
         bytes against a {budget}-byte budget"
    );
}

#[tokio::test]
async fn a_grep_match_too_large_for_any_page_is_refused_with_the_remedy() {
    let runtime = registry();
    let fixture = Fixture::new("grep-unpageable");

    // One control character is ONE byte in the file and SIX in the delivery currency (`\u0001`,
    // `src/payload.rs`), so a page of them escapes past the allowance that the same number of bytes
    // would fit - exactly the case the reference's cursor guard exists for (`grep.tool.ts:915-933`).
    // `context: 10` then puts eleven of those snippets in the FIRST match, which is more than the
    // whole page allowance: the unit cannot be returned at any offset.
    let line = format!("{}a", "\u{1}".repeat(1_000));
    let text = (0..20).map(|_| format!("{line}\n")).collect::<String>();

    fixture.write("ctrl.txt", &text);

    let budget = typecrate_harness::contract::MODEL_TOOL_RESULT_BUDGET_BYTES;
    let allowance = typecrate_harness::tools::files::grep_page_allowance();

    let outcome = call(
        &runtime,
        "grep",
        json!({ "pattern": "a", "paths": ["ctrl.txt"], "context": 10, "maxResults": 1000 }),
        &fixture.directory,
    )
    .await;

    // THE CALL IS REFUSED, NOT PAGED. An empty page with `nextOffset: 0` would send a caller paging
    // this sequence back to the same entry forever; the refusal names the three arguments that would
    // make the unit small enough to return.
    assert!(
        !outcome.ok,
        "an unpageable unit is a refusal, not an empty page: {}",
        outcome.content
    );

    // The refused unit, rebuilt exactly as `collect_matches` builds it: the matched line's snippet,
    // no `before` (line 1 has no neighbours), and ten lines of `after`. Its cost is the number the
    // sentence quotes, so the sentence is DERIVED here rather than frozen - the same discipline the
    // read refusal above follows.
    let snippet = &line[..1_001.min(line.len())];
    let refused_unit = json!({
        "path": "ctrl.txt",
        "line": 1,
        "text": snippet,
        "textTruncated": false,
        "bytes": snippet.len(),
        "contextBefore": [],
        "contextAfter": vec![json!(snippet); 10],
    });
    let unit_cost = typecrate_harness::payload::entry_wire_bytes(&refused_unit);

    assert!(
        unit_cost > allowance,
        "the fixture's premise: one match costs {unit_cost} payload bytes against a \
         {allowance}-byte page allowance"
    );

    let refusal = format!(
        "grep cannot return \"ctrl.txt\" at line 1: it costs {unit_cost} payload bytes, more than \
         the {allowance}-byte page allowance (the {budget}-byte delivery budget minus {} bytes of \
         result scaffolding). Ask for fewer \"context\" lines, \"output\": \"count\"/\"files\", \
         or read the file directly.",
        budget - allowance
    );

    // The registry prefixes a tool failure with the row that produced it; everything after that
    // prefix is the tool's own sentence, byte for byte.
    let expected = format!("Tool \"grep\" failed: {refusal}");

    assert_eq!(
        outcome.error.as_deref(),
        Some(expected.as_str()),
        "the refusal quotes the measured cost, the allowance, and the scaffolding the allowance \
         subtracted"
    );
    assert_eq!(outcome.content, expected);
    assert!(
        typecrate_harness::payload::utf8_byte_length(&outcome.content) <= budget,
        "and the refusal itself is inside the budget it enforces"
    );
}

#[tokio::test]
async fn a_glob_whose_patterns_fill_the_delivery_budget_is_refused_not_emptied() {
    let runtime = registry();
    let fixture = Fixture::new("glob-pattern-budget");

    // Two patterns of 16,384 characters each: the document echoes them, so the result's FIXED half
    // is already 32,774 bytes and the page allowance - the budget minus that scaffolding - is zero
    // (`glob.tool.ts:381-387`). The directory does not even have to exist: the guard prices only the
    // arguments, so it fires before the walk, and reaching this sentence rather than a
    // directory-not-found sentence IS the ordering proof.
    let patterns = vec![
        format!("**/{}.ts", "a".repeat(16_378)),
        format!("**/{}.ts", "b".repeat(16_378)),
    ];

    let outcome = call(
        &runtime,
        "glob",
        json!({ "patterns": patterns, "paths": ["never-created"] }),
        &fixture.directory,
    )
    .await;

    let budget = typecrate_harness::contract::MODEL_TOOL_RESULT_BUDGET_BYTES;
    let echoed = typecrate_harness::payload::utf8_byte_length(&json!(&patterns).to_string());

    assert!(
        echoed > budget,
        "the fixture's premise: the echoed patterns alone are {echoed} bytes against a \
         {budget}-byte budget"
    );

    let refusal = format!(
        "glob cannot answer this call: its own result scaffolding - {} compiled pattern(s), \
         {echoed} bytes of pattern text the result echoes - fills the whole {budget}-byte delivery \
         budget, leaving no room for a path. Pass fewer or shorter \"patterns\".",
        patterns.len()
    );

    assert!(
        !outcome.ok,
        "a call the patterns already doomed is refused, not answered with an empty listing"
    );
    // Prefixed by the registry the same way every other tool failure is.
    let expected = format!("Tool \"glob\" failed: {refusal}");

    assert_eq!(
        outcome.error.as_deref(),
        Some(expected.as_str()),
        "and the sentence says which argument to shrink, with the measured numbers"
    );
    assert_eq!(outcome.content, expected);
    assert!(
        !outcome.content.contains("never-created"),
        "the walk never ran, so the doomed call never paid for it: {refusal}"
    );
}

// ---------------------------------------------------------------------------
// toolManage's READ surface (T13): list / details / source / path over the
// static catalogue plus the session's created-tool ledger, and the bounded
// inspection contract both entries share (D1/D2).
// ---------------------------------------------------------------------------

/// The details row of one catalogue entry, spelled from the table itself so the expectation is
/// derived from the catalogue rather than echoed from the call under test.
fn catalogue_details(entry: &typecrate_harness::tools::catalogue::Entry, enabled: bool) -> Value {
    json!({
        "name": entry.name,
        "description": entry.description,
        "tags": entry.tags,
        "visibility": entry.visibility,
        "enabled": enabled,
        "hasSource": false,
        "parameters": serde_json::from_str::<Value>(entry.parameters_json).expect("the schema parses"),
    })
}

#[tokio::test]
async fn tool_manage_lists_details_rows_and_inspects_one_registration() {
    let runtime = registry();
    let fixture = Fixture::new("tool-manage-read");

    // `list` answers a page of DETAILS rows in registration order: five by default, because a
    // details row carries the whole argument schema. W9a/T19: the four record rows JOINED the
    // live inventory, and the `records` details row is heavy enough that the 24-KiB PAGE budget
    // cuts the first page at three rows — the budget half of the contract is pinned here; the
    // walk-exact half lives in `tool_manage_list_walks_the_live_inventory...`.
    let listed = call(
        &runtime,
        "toolManage",
        json!({ "operation": "list" }),
        &fixture.directory,
    )
    .await;
    assert!(listed.ok, "{listed:?}");

    let listed_document: Value = serde_json::from_str(&listed.content).expect("JSON");
    let rows = listed_document["tools"].as_array().expect("rows");
    let names: Vec<&str> = rows
        .iter()
        .map(|row| row["name"].as_str().expect("a name"))
        .collect();

    assert_eq!(
        names,
        live_entries()[..3]
            .iter()
            .map(|entry| entry.name)
            .collect::<Vec<_>>()
    );
    assert_eq!(
        listed_document["page"],
        json!({ "offset": 0, "limit": 5, "hasMore": true, "nextOffset": 3, "budgetTruncated": true })
    );

    // A page row is NOT a projection: it equals the `details` answer for the same name, key for key.
    // W9a/T19 moved the pair off `agentManage` (no longer on the first page — the budget cut it at
    // three rows) onto `toolRequest`, the first delivered row.
    let details = call(
        &runtime,
        "toolManage",
        json!({ "operation": "details", "name": "toolRequest" }),
        &fixture.directory,
    )
    .await;
    assert!(details.ok, "{details:?}");

    let details_document: Value = serde_json::from_str(&details.content).expect("JSON");
    let entry = catalogue::find("toolRequest").expect("a catalogue row");

    assert_eq!(rows[0], details_document);
    assert_eq!(details_document, catalogue_details(entry, true));
    // A SMALL answer is BYTE FOR BYTE the unbounded row: the content string is the value's own
    // compact serialization, with no marker and no extra key.
    assert_eq!(details.content, details_document.to_string());

    // W9a/T19: the row that CUT the page (`records`) answers its own details WHOLE — its row is
    // far inside the 32-KiB delivery cap, so no marker and no withheld field.
    let records_details = call(
        &runtime,
        "toolManage",
        json!({ "operation": "details", "name": "records" }),
        &fixture.directory,
    )
    .await;
    let records_document: Value = serde_json::from_str(&records_details.content).expect("JSON");
    let records_entry = catalogue::find("records").expect("a catalogue row");

    assert_eq!(
        records_document,
        catalogue_details(records_entry, false),
        "the records details row is the catalogue row's six fields plus its schema"
    );
    assert!(records_document.get("fieldsWithheld").is_none());

    // The largest registered details row still fits the delivery cap here (`toolManage`), so it is
    // returned whole. A marker on this row would mean the budget started withholding content that
    // fits.
    let large = call(
        &runtime,
        "toolManage",
        json!({ "operation": "details", "name": "toolManage" }),
        &fixture.directory,
    )
    .await;
    let large_document: Value = serde_json::from_str(&large.content).expect("JSON");
    let large_entry = catalogue::find("toolManage").expect("a catalogue row");

    assert_eq!(large_document, catalogue_details(large_entry, false));
    assert!(large_document.get("fieldsWithheld").is_none());
    assert!(inspect::payload_bytes(&large_document) <= 32_768);

    // A core-visibility row is usable whatever the enabled set says.
    let core = call(
        &runtime,
        "toolManage",
        json!({ "operation": "details", "name": "toolRequest" }),
        &fixture.directory,
    )
    .await;
    let core_document: Value = serde_json::from_str(&core.content).expect("JSON");
    assert_eq!(core_document["enabled"], json!(true));

    // An unknown name is the toolbox's own sentence, naming the operation that lists what exists.
    let unknown = call(
        &runtime,
        "toolManage",
        json!({ "operation": "details", "name": "definitelyNotATool" }),
        &fixture.directory,
    )
    .await;
    assert!(!unknown.ok);
    assert_eq!(
        unknown.error.as_deref(),
        Some(
            "Tool \"toolManage\" failed: Tool \"definitelyNotATool\" is not registered in this harness. Use operation \"list\" for the inventory."
        )
    );

    // A catalogue row was registered from a PREPARED DEFINITION: no capture exists here, and the
    // answer says so instead of fabricating bytes.
    let source = call(
        &runtime,
        "toolManage",
        json!({ "operation": "source", "name": "shell" }),
        &fixture.directory,
    )
    .await;
    assert!(!source.ok);
    assert_eq!(
        source.error.as_deref(),
        Some(
            "Tool \"toolManage\" failed: Tool \"shell\" has no editable source revision. It was registered from a prepared definition; configure a source entry or create/update one first."
        )
    );

    // `path` reports the configured folder fence honestly: this build configures none, so the list
    // is empty and nothing is invented.
    let path = call(
        &runtime,
        "toolManage",
        json!({ "operation": "path" }),
        &fixture.directory,
    )
    .await;
    assert_eq!(
        serde_json::from_str::<Value>(&path.content).expect("JSON"),
        json!({ "folders": [] })
    );

    let named_path = call(
        &runtime,
        "toolManage",
        json!({ "operation": "path", "name": "shell" }),
        &fixture.directory,
    )
    .await;
    assert_eq!(
        serde_json::from_str::<Value>(&named_path.content).expect("JSON"),
        json!({ "folders": [], "name": "shell" })
    );
}

#[tokio::test]
async fn the_management_inventory_reports_only_live_registrations() {
    let runtime = registry();
    let fixture = Fixture::new("live-inventory");

    // THE INVENTORY IS THE LIVE REGISTRY (T15-F3): every row this deployment registers, in
    // registration order - no missing-capability row, no invented row.
    let listed = call(
        &runtime,
        "toolList",
        json!({ "fields": "name", "limit": 100 }),
        &fixture.directory,
    )
    .await;
    assert!(listed.ok, "{listed:?}");

    let document: Value = serde_json::from_str(&listed.content).expect("JSON");
    let names: Vec<&str> = document["tools"]
        .as_array()
        .expect("rows")
        .iter()
        .map(|row| row["name"].as_str().expect("a name"))
        .collect();

    assert_eq!(
        names,
        live_entries()
            .iter()
            .map(|entry| entry.name)
            .collect::<Vec<_>>()
    );
    for absent in ["toolCreate", "toolRegistry"] {
        assert!(!names.contains(&absent), "{absent} is not registered here");
    }
    assert!(
        names.contains(&"timeNow"),
        "an executable control is present"
    );
    // W7b/T16: `threadFork` is a LIVE registration now (the branch runtime landed).
    assert!(
        names.contains(&"threadFork"),
        "threadFork is registered here"
    );
    // W8/T17: the thread READ doors are LIVE registrations now (the thread-record vocabulary
    // landed), so the management inventory names them.
    for registered in ["threadRead", "threadList"] {
        assert!(
            names.contains(&registered),
            "{registered} is registered here"
        );
    }

    // A never-registered name answers the toolbox's unknown-name sentence, exactly like a name the
    // catalogue never held: `details` reads the LIVE registry, not the static table. W8b/T18 moved
    // the pinned pair to `records`; W9a/T19 moved it again; W10/T21 moved it a third time —
    // `knowledge` is registered now (the article base landed), so the pair that answers "not
    // registered" is `toolRegistry` (the staged pair) and a name the catalogue never held.
    for absent in ["toolRegistry", "neverPorted"] {
        let refusal = call(
            &runtime,
            "toolManage",
            json!({ "operation": "details", "name": absent }),
            &fixture.directory,
        )
        .await;

        assert!(!refusal.ok, "{absent} must not answer a details row");

        let expected = format!(
            "Tool \"toolManage\" failed: Tool \"{absent}\" is not registered in this harness. Use operation \"list\" for the inventory."
        );

        assert_eq!(refusal.error.as_deref(), Some(expected.as_str()));
    }

    // `search` is registered and core-enabled without a credential. The provider key is checked
    // when the tool is called, not by catalogue registration.
    let search = call(
        &runtime,
        "toolManage",
        json!({ "operation": "details", "name": "search" }),
        &fixture.directory,
    )
    .await;
    assert!(search.ok, "{search:?}");

    let search_document: Value = serde_json::from_str(&search.content).expect("JSON");
    let search_entry = catalogue::find("search").expect("a catalogue row");

    assert_eq!(
        search_document,
        json!({
            "name": "search",
            "description": search_entry.description,
            "tags": search_entry.tags,
            "visibility": "core",
            "enabled": true,
            "hasSource": false,
            "parameters": serde_json::from_str::<Value>(search_entry.parameters_json).expect("the schema parses"),
        })
    );

    // An EXECUTABLE control is still enabled: the rule is per-registration, not "everything off".
    let read = call(
        &runtime,
        "toolManage",
        json!({ "operation": "details", "name": "read" }),
        &fixture.directory,
    )
    .await;
    let read_document: Value = serde_json::from_str(&read.content).expect("JSON");

    assert_eq!(read_document["enabled"], json!(true));
    assert!(read_document.get("availability").is_none());
}

#[tokio::test]
async fn the_management_schemas_reject_invalid_arguments_instead_of_clamping_them() {
    let runtime = registry();
    let fixture = Fixture::new("management-schema");

    // Every case is a REAL dispatch through `ToolRegistry::execute`, so validation, the body and the
    // rejected/never-executed classification are all exercised (T15-F4).
    let cases = [
        (
            "toolList",
            json!({ "offset": -1 }),
            "Tool \"toolList\" received arguments that do not match its schema: property \"offset\" must be at least 0 (got -1).",
        ),
        (
            "toolList",
            json!({ "limit": 2.5 }),
            "Tool \"toolList\" received arguments that do not match its schema: property \"limit\" must be an integer (got 2.5).",
        ),
        (
            "toolList",
            json!({ "limit": 0 }),
            "Tool \"toolList\" received arguments that do not match its schema: property \"limit\" must be at least 1 (got 0).",
        ),
        (
            "toolList",
            json!({ "limit": 101 }),
            "Tool \"toolList\" received arguments that do not match its schema: property \"limit\" must be at most 100 (got 101).",
        ),
        (
            "toolList",
            json!({ "fields": "names" }),
            "Tool \"toolList\" received arguments that do not match its schema: property \"fields\" must be one of \"name\", \"name+description\" (got \"names\").",
        ),
        (
            "toolList",
            json!({ "offset": "0" }),
            "Tool \"toolList\" received arguments that do not match its schema: property \"offset\" must be an integer (got \"0\").",
        ),
        (
            "toolManage",
            json!({ "operation": "enable" }),
            "Tool \"toolManage\" received arguments that do not match its schema: property \"operation\" must be one of \"list\", \"details\", \"source\", \"path\", \"create\", \"update\", \"reload\" (got \"enable\").",
        ),
        (
            "toolManage",
            json!({ "operation": "details", "name": "read", "field": "description", "startByte": "0" }),
            "Tool \"toolManage\" received arguments that do not match its schema: property \"startByte\" must be an integer (got \"0\").",
        ),
        (
            "toolManage",
            json!({ "operation": "details", "name": "read", "field": "description", "startByte": -1 }),
            "Tool \"toolManage\" received arguments that do not match its schema: property \"startByte\" must be at least 0 (got -1).",
        ),
        (
            "toolManage",
            json!({ "operation": "details", "name": "read", "field": "description", "maxBytes": 0 }),
            "Tool \"toolManage\" received arguments that do not match its schema: property \"maxBytes\" must be at least 1 (got 0).",
        ),
        (
            "toolManage",
            json!({ "operation": "details", "name": "read", "field": "description", "maxBytes": 65_537 }),
            "Tool \"toolManage\" received arguments that do not match its schema: property \"maxBytes\" must be at most 65536 (got 65537).",
        ),
        (
            "toolManage",
            json!({ "operation": "details", "name": "read", "field": "description", "extra": 1 }),
            "Tool \"toolManage\" received arguments that do not match its schema: unknown property \"extra\".",
        ),
        (
            "toolManage",
            json!({ "operation": "create", "persist": "disk" }),
            "Tool \"toolManage\" received arguments that do not match its schema: property \"persist\" must be one of \"folder\", \"runtime\" (got \"disk\").",
        ),
        (
            "toolManage",
            json!({ "operation": "create", "dependencies": [{ "path": "helper.ts" }] }),
            "Tool \"toolManage\" received arguments that do not match its schema: missing required property \"dependencies[0].text\".",
        ),
        (
            "toolManage",
            json!({ "operation": "create", "dependencies": [{ "path": "helper.ts", "text": "x", "extra": 1 }] }),
            "Tool \"toolManage\" received arguments that do not match its schema: unknown property \"dependencies[0].extra\".",
        ),
    ];

    for (name, arguments, expected) in cases {
        let outcome = call(&runtime, name, arguments.clone(), &fixture.directory).await;

        assert!(!outcome.ok, "{name} {arguments}: must be rejected");
        assert_eq!(
            outcome.error.as_deref(),
            Some(expected),
            "{name} {arguments}"
        );
        assert_eq!(
            outcome.duration_ms, 0,
            "a schema rejection never executed, so it reports no span"
        );
    }

    // The invalid supplied values above are NOT clamped into a legal page/window: a genuinely
    // omitted field still gets its documented default, which is the only default this gate leaves
    // reachable.
    let defaulted = call(&runtime, "toolList", json!({}), &fixture.directory).await;
    let document: Value = serde_json::from_str(&defaulted.content).expect("JSON");

    assert_eq!(
        document["page"]["limit"],
        json!(manage::TOOL_LIST_DEFAULT_LIMIT)
    );
    assert_eq!(document["page"]["offset"], json!(0));
}

/// T21-A1: the reserved per-call `async` switch is stripped before the management schema gate, so
/// `additionalProperties:false` cannot reject a legal wrapper. The answer is byte-identical to the
/// same call without the switch, and a non-boolean value is the reference's readable type refusal.
#[tokio::test]
async fn the_reserved_async_switch_is_stripped_before_management_validation() {
    let runtime = registry();
    let fixture = Fixture::new("management-async");

    let pairs = [
        (
            "toolList",
            json!({ "limit": 2, "async": true }),
            json!({ "limit": 2 }),
        ),
        ("toolList", json!({ "async": false }), json!({})),
        (
            "toolManage",
            json!({ "operation": "list", "limit": 2, "async": true }),
            json!({ "operation": "list", "limit": 2 }),
        ),
        (
            "toolManage",
            json!({ "operation": "details", "name": "read", "async": false }),
            json!({ "operation": "details", "name": "read" }),
        ),
    ];

    for (name, with_switch, without) in pairs {
        let supplied = call(&runtime, name, with_switch.clone(), &fixture.directory).await;
        let plain = call(&runtime, name, without.clone(), &fixture.directory).await;

        assert!(
            supplied.ok,
            "{name} {with_switch}: {}",
            supplied.error.unwrap_or_default()
        );
        assert_eq!(
            supplied.content, plain.content,
            "{name}: the reserved switch changes no observable answer"
        );
        assert_eq!(supplied.panels, plain.panels);
        assert_eq!(supplied.media, plain.media);
    }

    let bad_type = call(
        &runtime,
        "toolList",
        json!({ "async": "yes" }),
        &fixture.directory,
    )
    .await;

    assert!(!bad_type.ok);
    assert_eq!(
        bad_type.error.as_deref(),
        Some(
            "Tool \"toolList\" received arguments that do not match its schema: property \"async\" must be a boolean (true for async, false for sync); received \"yes\"."
        )
    );
    assert_eq!(bad_type.duration_ms, 0);
}

/// T21-A2: a JSON number with a zero fraction is an integer exactly as `Number.isInteger` says -
/// `2.0`, `0.0`, `1e2`, `-0.0` - and behaves as its integer value on every paging/window field.
/// `2.5` remains a rejection, and a huge/exponent value is refused by the DECLARED range without a
/// precision-unsafe cast.
#[tokio::test]
async fn integral_json_numbers_behave_as_their_integer_values() {
    let runtime = registry();
    let fixture = Fixture::new("management-integral");

    let pairs = [
        (
            "toolList",
            json!({ "limit": 2.0, "offset": 1e0 }),
            json!({ "limit": 2, "offset": 1 }),
        ),
        ("toolList", json!({ "offset": -0.0 }), json!({})),
        (
            "toolManage",
            json!({ "operation": "list", "limit": 2.0, "offset": 0.0 }),
            json!({ "operation": "list", "limit": 2, "offset": 0 }),
        ),
        (
            "toolManage",
            json!({
                "operation": "details",
                "name": "read",
                "field": "description",
                "startByte": 2.0,
                "maxBytes": 1e1
            }),
            json!({
                "operation": "details",
                "name": "read",
                "field": "description",
                "startByte": 2,
                "maxBytes": 10
            }),
        ),
    ];

    for (name, integral, plain) in pairs {
        let numeric = call(&runtime, name, integral.clone(), &fixture.directory).await;
        let integer = call(&runtime, name, plain.clone(), &fixture.directory).await;

        assert!(
            numeric.ok,
            "{name} {integral}: {}",
            numeric.error.unwrap_or_default()
        );
        assert_eq!(
            numeric.content, integer.content,
            "{name}: 2.0 must behave as 2, 1e0 as 1, -0.0 as 0"
        );
    }

    // Fractional values are still integers' opposites.
    for (name, body) in [
        ("toolList", json!({ "limit": 2.5 })),
        (
            "toolManage",
            json!({ "operation": "details", "name": "read", "field": "description", "startByte": 2.5 }),
        ),
        (
            "toolManage",
            json!({ "operation": "details", "name": "read", "field": "description", "maxBytes": 1.5 }),
        ),
    ] {
        let refused = call(&runtime, name, body.clone(), &fixture.directory).await;

        assert!(!refused.ok, "{name} {body} is not an integer");
        assert!(
            refused
                .error
                .as_deref()
                .is_some_and(|error| error.contains("must be an integer")),
            "{name} {body}: {:?}",
            refused.error
        );
    }

    // The range runs AFTER the integral test and never casts the value through a lossy integer.
    let u64_max = json!(u64::MAX);
    let i64_min = json!(i64::MIN);
    let huge = json!(1e300);
    let cases = vec![
        (
            "toolManage",
            json!({ "operation": "details", "name": "read", "field": "description", "maxBytes": 65_537.0 }),
            "Tool \"toolManage\" received arguments that do not match its schema: property \"maxBytes\" must be at most 65536 (got 65537.0).".to_owned(),
        ),
        (
            "toolManage",
            json!({ "operation": "details", "name": "read", "field": "description", "maxBytes": u64_max.clone() }),
            format!(
                "Tool \"toolManage\" received arguments that do not match its schema: property \"maxBytes\" must be at most 65536 (got {u64_max})."
            ),
        ),
        (
            "toolManage",
            json!({ "operation": "details", "name": "read", "field": "description", "maxBytes": i64_min.clone() }),
            format!(
                "Tool \"toolManage\" received arguments that do not match its schema: property \"maxBytes\" must be at least 1 (got {i64_min})."
            ),
        ),
        (
            "toolManage",
            json!({ "operation": "details", "name": "read", "field": "description", "maxBytes": huge.clone() }),
            format!(
                "Tool \"toolManage\" received arguments that do not match its schema: property \"maxBytes\" must be at most 65536 (got {huge})."
            ),
        ),
        (
            "toolList",
            json!({ "limit": huge.clone() }),
            format!(
                "Tool \"toolList\" received arguments that do not match its schema: property \"limit\" must be at most 100 (got {huge})."
            ),
        ),
        (
            "toolManage",
            json!({ "operation": "details", "name": "read", "field": "description", "maxBytes": -0.0 }),
            "Tool \"toolManage\" received arguments that do not match its schema: property \"maxBytes\" must be at least 1 (got -0.0).".to_owned(),
        ),
    ];

    for (name, body, expected) in cases {
        let refused = call(&runtime, name, body.clone(), &fixture.directory).await;

        assert!(!refused.ok, "{name} {body}");
        assert_eq!(
            refused.error.as_deref(),
            Some(expected.as_str()),
            "{name} {body}"
        );
    }
}

/// T21-A3/A4: the unknown-tool sentence lists the ACTUAL declarations of this call. A deny removes
/// a static and a created name; the session's created names join the list through the same switch;
/// an empty declaration set answers the reference's `none`, never the whole static catalogue.
#[tokio::test]
async fn the_unknown_tool_sentence_names_only_current_declarations() {
    let fixture = Fixture::new("unknown-declarations");
    let root = fixture.directory.clone();
    let settings_handle = typecrate_harness::tools::settings::ToolSettings::at(&root);

    let (denied, _) = typecrate_harness::tools::settings::set_enabled(&root, "shell", false);
    assert_eq!(denied, vec!["shell".to_owned()]);
    let (denied, _) = typecrate_harness::tools::settings::set_enabled(&root, "toolCreated", false);
    assert_eq!(denied, vec!["shell".to_owned(), "toolCreated".to_owned()]);

    let runtime = ToolRegistry::with_options(Options {
        web_keys: Default::default(),
        fetch_enabled: true,
        downloads_root: None,
        tool_settings: settings_handle,
        browser: None,
        canvas: None,
    });
    let policy = ToolPolicy {
        declared: vec!["read".to_owned()],
        enabled: vec!["shell".to_owned(), "timeNow".to_owned()],
        created: vec!["toolCreated".to_owned(), "toolLiveCreated".to_owned()],
        subagents: Vec::new(),
        withheld: Vec::new(),
    };

    let outcome = runtime
        .execute(ToolExecCtx {
            run_options: None,
            agent: Default::default(),
            thread_id: String::new(),
            run_depth: 0,
            agent_runs: None,
            name: "ghostTool".to_owned(),
            arguments: json!({}),
            call_id: "call-ghost".to_owned(),
            session_id: Some("session-1".to_owned()),
            cwd: root.clone(),
            signal: CancellationToken::new(),
            policy: policy.clone(),
            action_host: None,
            task_host: None,
            browser: None,
            ledger: None,
            origin: ToolCallOrigin::Model,
            discovery: None,
            delegation: None,
            run_scope: String::new(),
        })
        .await;

    assert!(!outcome.ok);
    // W8/T17: `threadList`/`threadRead` LEFT the missing-capability list, so the core declaration
    // rule names them in the actual set — the expected sentence moved WITH the flip. W8b/T18:
    // `threadSend`/`threadDelete` joined the same rule.
    assert_eq!(
        outcome.error.as_deref(),
        Some(
            "Tool \"ghostTool\" is not registered. Available tools: edit, fetch, glob, grep, read, search, tasks, threadDelete, threadList, threadRead, threadSend, timeNow, toolLiveCreated, toolRequest, write. Call toolRequest with capability tags to search the catalogue."
        ),
        "the denied shell/toolCreated and every non-declared catalogue row are absent"
    );

    // A bare runtime (no policy grants, default deployment options) still lists only the core
    // declarations this registry would actually offer - never the static table with delegate,
    // thread controls or missing capabilities.
    let bare = registry();
    let none = bare
        .execute(ToolExecCtx {
            run_options: None,
            agent: Default::default(),
            thread_id: String::new(),
            run_depth: 0,
            agent_runs: None,
            name: "ghostTool".to_owned(),
            arguments: json!({}),
            call_id: "call-bare".to_owned(),
            session_id: Some("session-1".to_owned()),
            cwd: fixture.directory.clone(),
            signal: CancellationToken::new(),
            policy: ToolPolicy::default(),
            action_host: None,
            task_host: None,
            browser: None,
            ledger: None,
            origin: ToolCallOrigin::Model,
            discovery: None,
            delegation: None,
            run_scope: String::new(),
        })
        .await;

    assert!(!none.ok);
    // W8/T17: the bare runtime's core declarations now carry the thread read doors (the core
    // rule declares them on an empty policy), so the expected sentence names them. W8b/T18:
    // `threadSend`/`threadDelete` joined the same rule.
    assert_eq!(
        none.error.as_deref(),
        Some(
            "Tool \"ghostTool\" is not registered. Available tools: edit, fetch, glob, grep, read, search, tasks, threadDelete, threadList, threadRead, threadSend, toolRequest, write. Call toolRequest with capability tags to search the catalogue."
        )
    );

    // Every callable name withheld: the sentence says `none` (the reference's `|| 'none'`).
    let all_withheld = veccore_withheld();
    let no_tools = bare
        .execute(ToolExecCtx {
            run_options: None,
            agent: Default::default(),
            thread_id: String::new(),
            run_depth: 0,
            agent_runs: None,
            name: "ghostTool".to_owned(),
            arguments: json!({}),
            call_id: "call-none".to_owned(),
            session_id: Some("session-1".to_owned()),
            cwd: fixture.directory.clone(),
            signal: CancellationToken::new(),
            policy: ToolPolicy {
                withheld: all_withheld,
                ..ToolPolicy::default()
            },
            action_host: None,
            delegation: None,
            run_scope: String::new(),
            task_host: None,
            browser: None,
            ledger: None,
            origin: ToolCallOrigin::Model,
            discovery: None,
        })
        .await;

    assert!(!no_tools.ok);
    assert_eq!(
        no_tools.error.as_deref(),
        Some(
            "Tool \"ghostTool\" is not registered. Available tools: none. Call toolRequest with capability tags to search the catalogue."
        )
    );
}

/// The configured core declaration names of a keyless, fetch-enabled registry.
fn veccore_withheld() -> Vec<String> {
    [
        "toolRequest",
        "tasks",
        "search",
        "fetch",
        "read",
        "write",
        "edit",
        "glob",
        "grep",
        // W8/T17: the thread read doors ride the core rule on an empty policy, so the
        // everything-withheld arm must name them for `none` to stay honest. W8b/T18: the write
        // pair joined the same rule.
        "threadList",
        "threadRead",
        "threadSend",
        "threadDelete",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect()
}

#[tokio::test]
async fn the_model_facing_declaration_carries_the_host_caveat_without_editing_the_catalogue() {
    let runtime = registry();
    let fixture = Fixture::new("host-caveat");

    let entry = catalogue::find("toolManage").expect("a catalogue row");
    let policy = ToolPolicy {
        enabled: vec!["toolManage".to_owned()],
        ..ToolPolicy::default()
    };
    let declaration = runtime
        .declarations(&policy)
        .into_iter()
        .find(|declaration| declaration.name == "toolManage")
        .expect("the row is declared here");

    // The canonical contract is still the catalogue's; the HOST sentence is appended to the
    // declaration the model is offered (T15-F5).
    assert!(!entry.description.contains("Host availability:"));
    assert_eq!(
        declaration.description,
        format!(
            "{}\n\n{}",
            entry.description,
            typecrate_harness::tools::host_caveat("toolManage").expect("a caveat")
        )
    );
    assert!(
        declaration
            .description
            .contains("only the `list`, `details`, `source` and `path` operations")
    );

    // The operator's details row is the canonical mirror: it must NOT carry the model-facing
    // sentence, so a reader can still diff it against the TypeScript manifest.
    let details = call(
        &runtime,
        "toolManage",
        json!({ "operation": "details", "name": "toolManage" }),
        &fixture.directory,
    )
    .await;
    assert!(details.ok, "{details:?}");

    let details: Value = serde_json::from_str(&details.content).expect("JSON");

    assert_eq!(details["description"], json!(entry.description));
}

#[tokio::test]
async fn tool_manage_reads_a_created_tools_captured_source_and_known_path() {
    let runtime = registry();
    let fixture = Fixture::new("tool-manage-created");

    let module_text = format!(
        "// {}\nexport const metadata = {{ name: 'toolHugeSource' }};\n",
        "\"".repeat(40_000)
    );
    let helper_text = format!("export const pad = {};", json!("y".repeat(40_000)));
    let dependencies_json =
        serde_json::json!([{ "path": "helper.ts", "text": helper_text }]).to_string();

    let mut tool = created_tool("toolHugeSource", "Huge source fixture.");
    tool.module_text = Some(module_text.clone());
    tool.dependencies = vec![ToolSourceDependency {
        path: "helper.ts".to_owned(),
        text: helper_text.clone(),
    }];
    tool.source_path = Some("tools/toolHugeSource/huge.tool.ts".to_owned());
    let ledger = ledger(vec![tool]);

    // `details` reports the captured revision facts and the real source path.
    let details = call_with_ledger(
        &runtime,
        "toolManage",
        json!({ "operation": "details", "name": "toolHugeSource" }),
        &fixture.directory,
        ledger.clone(),
    )
    .await;
    assert!(details.ok, "{details:?}");

    assert_eq!(
        serde_json::from_str::<Value>(&details.content).expect("JSON"),
        json!({
            "name": "toolHugeSource",
            "description": "Huge source fixture.",
            "tags": ["fixture"],
            "visibility": "searchable",
            "enabled": true,
            "hasSource": true,
            "sourcePath": "tools/toolHugeSource/huge.tool.ts",
            "revision": "rev-1-toolHugeSource",
            "format": "module",
            "checks": []
        })
    );

    // `source` is the captured revision. Its 40 KB module text is OVER the delivery budget, so it is
    // withheld by name - and the marker's `fetch` is directly dispatchable.
    let source = call_with_ledger(
        &runtime,
        "toolManage",
        json!({ "operation": "source", "name": "toolHugeSource" }),
        &fixture.directory,
        ledger.clone(),
    )
    .await;
    assert!(source.ok, "{source:?}");

    let source_document: Value = serde_json::from_str(&source.content).expect("JSON");

    assert!(inspect::payload_bytes(&source_document) <= 32_768);
    assert_eq!(
        source_document,
        json!({
            "name": "toolHugeSource",
            "sourcePath": "tools/toolHugeSource/huge.tool.ts",
            "format": "module",
            "revision": "rev-1-toolHugeSource",
            "checks": [],
            "fieldsWithheld": {
                "moduleText": withheld(
                    "source",
                    "toolHugeSource",
                    "moduleText",
                    module_text.len(),
                    "text"
                ),
                "dependencies": withheld(
                    "source",
                    "toolHugeSource",
                    "dependencies",
                    dependencies_json.len(),
                    "json"
                )
            },
            "budgetTruncated": true
        })
    );
    assert!(
        source_document.get("moduleText").is_none(),
        "withheld, never clipped"
    );
    assert!(
        source_document.get("dependencies").is_none(),
        "withheld, never clipped"
    );

    // The marker IS window 0: both halves used verbatim answer the explicitly addressed window.
    let marker = source_document["fieldsWithheld"]["moduleText"]["fetch"].clone();
    let via_marker = call_with_ledger(
        &runtime,
        marker["tool"].as_str().expect("a tool name"),
        marker["arguments"].clone(),
        &fixture.directory,
        ledger.clone(),
    )
    .await;
    let explicit = call_with_ledger(
        &runtime,
        "toolManage",
        json!({
            "operation": "source",
            "name": "toolHugeSource",
            "field": "moduleText"
        }),
        &fixture.directory,
        ledger.clone(),
    )
    .await;

    assert_eq!(via_marker.content, explicit.content);

    let window0: Value = serde_json::from_str(&via_marker.content).expect("JSON");

    // The module opens with `// ` then 40,000 quotes, so a 16,384-byte request escapes past the
    // budget and the window is the largest that fits: 7,834 bytes (the shrink loop is pinned in
    // `src/tools/inspect.rs`). Every unit below is derived from the fixture literal.
    assert_eq!(window0["bytes"], json!(7_834));
    assert_eq!(window0["offset"], json!(0));
    assert_eq!(window0["totalBytes"], json!(module_text.len()));
    assert_eq!(window0["hasMore"], json!(true));
    assert_eq!(
        window0["text"],
        json!(module_text.get(..7_834).expect("a character boundary"))
    );
    assert!(inspect::payload_bytes(&window0) <= 32_768);

    // Walking `nextOffset` reassembles the module text exactly.
    let mut reassembled = window0["text"].as_str().expect("text").to_owned();
    let mut cursor = window0["nextOffset"].as_u64().expect("a cursor");

    while (cursor as usize) < module_text.len() {
        let page = call_with_ledger(
            &runtime,
            "toolManage",
            json!({
                "operation": "source",
                "name": "toolHugeSource",
                "field": "moduleText",
                "startByte": cursor
            }),
            &fixture.directory,
            ledger.clone(),
        )
        .await;
        assert!(page.ok, "{page:?}");

        let document: Value = serde_json::from_str(&page.content).expect("JSON");
        assert!(inspect::payload_bytes(&document) <= 32_768);
        assert_eq!(document["offset"], json!(cursor));

        reassembled.push_str(document["text"].as_str().expect("text"));
        cursor = match document.get("nextOffset").and_then(Value::as_u64) {
            Some(next) => next,
            None => module_text.len() as u64,
        };
    }

    assert_eq!(reassembled, module_text);

    // `path` names the real captured path and the (empty) folder fence.
    let path = call_with_ledger(
        &runtime,
        "toolManage",
        json!({ "operation": "path", "name": "toolHugeSource" }),
        &fixture.directory,
        ledger,
    )
    .await;

    assert_eq!(
        serde_json::from_str::<Value>(&path.content).expect("JSON"),
        json!({
            "folders": [],
            "name": "toolHugeSource",
            "sourcePath": "tools/toolHugeSource/huge.tool.ts"
        })
    );
}

#[tokio::test]
async fn oversized_details_rows_withhold_the_largest_field_and_window_back_exactly() {
    let runtime = registry();
    let fixture = Fixture::new("tool-inspect-windows");

    let description = "Ω".repeat(20_000);
    assert_eq!(description.len(), 40_000);

    let huge_schema = huge_schema();
    let huge_schema_text = huge_schema.to_string();

    let mut huge_text = created_tool("hugeText", &description);
    huge_text.parameters = None;
    let mut huge_schema_tool = created_tool("hugeSchema", "Huge schema fixture.");
    huge_schema_tool.parameters = Some(huge_schema.clone());
    let unicode = created_tool("unicode", "a😀b");
    let ledger = ledger(vec![huge_text, huge_schema_tool, unicode]);

    // A 40,000-byte description is withheld, NEVER clipped: the row keeps its name and names the
    // omission with its byte size, its text form and the exact call that fetches it. The
    // `description` key itself is ABSENT, so no caller can mistake a preview for the value.
    let details = call_with_ledger(
        &runtime,
        "toolManage",
        json!({ "operation": "details", "name": "hugeText" }),
        &fixture.directory,
        ledger.clone(),
    )
    .await;
    assert!(details.ok, "{details:?}");

    let details_document: Value = serde_json::from_str(&details.content).expect("JSON");

    assert_eq!(
        details_document,
        json!({
            "name": "hugeText",
            "tags": ["fixture"],
            "visibility": "searchable",
            "enabled": true,
            "hasSource": false,
            "fieldsWithheld": {
                "description": withheld("details", "hugeText", "description", 40_000, "text")
            },
            "budgetTruncated": true
        })
    );
    assert!(details_document.get("description").is_none());
    assert!(inspect::payload_bytes(&details_document) <= 32_768);

    // DEFAULT WINDOW: 16,384 UTF-8 BYTES = 8,192 of the two-byte characters. The expected slices
    // are derived from the fixture literal, so the test never re-slices through the implementation.
    let window0 = call_with_ledger(
        &runtime,
        "toolManage",
        json!({ "operation": "details", "name": "hugeText", "field": "description" }),
        &fixture.directory,
        ledger.clone(),
    )
    .await;
    let window0: Value = serde_json::from_str(&window0.content).expect("JSON");

    assert_eq!(
        window0,
        json!({
            "name": "hugeText",
            "field": "description",
            "form": "text",
            "offset": 0,
            "bytes": 16_384,
            "totalBytes": 40_000,
            "hasMore": true,
            "nextOffset": 16_384,
            "text": description.chars().take(8_192).collect::<String>()
        })
    );
    assert!(inspect::payload_bytes(&window0) <= 32_768);

    // The marker's `fetch` is a real, executable call: both halves used verbatim answer exactly
    // this window.
    let marker = details_document["fieldsWithheld"]["description"]["fetch"].clone();
    let via_marker = call_with_ledger(
        &runtime,
        marker["tool"].as_str().expect("a tool name"),
        marker["arguments"].clone(),
        &fixture.directory,
        ledger.clone(),
    )
    .await;

    assert_eq!(
        serde_json::from_str::<Value>(&via_marker.content).expect("JSON"),
        window0
    );

    // The next two windows and the exact reassembly.
    let window1 = call_with_ledger(
        &runtime,
        "toolManage",
        json!({
            "operation": "details",
            "name": "hugeText",
            "field": "description",
            "startByte": 16_384
        }),
        &fixture.directory,
        ledger.clone(),
    )
    .await;
    let window1: Value = serde_json::from_str(&window1.content).expect("JSON");

    assert_eq!(
        window1,
        json!({
            "name": "hugeText",
            "field": "description",
            "form": "text",
            "offset": 16_384,
            "bytes": 16_384,
            "totalBytes": 40_000,
            "hasMore": true,
            "nextOffset": 32_768,
            "text": description
                .chars()
                .skip(8_192)
                .take(8_192)
                .collect::<String>()
        })
    );

    let window2 = call_with_ledger(
        &runtime,
        "toolManage",
        json!({
            "operation": "details",
            "name": "hugeText",
            "field": "description",
            "startByte": 32_768
        }),
        &fixture.directory,
        ledger.clone(),
    )
    .await;
    let window2: Value = serde_json::from_str(&window2.content).expect("JSON");

    assert_eq!(
        window2,
        json!({
            "name": "hugeText",
            "field": "description",
            "form": "text",
            "offset": 32_768,
            "bytes": 7_232,
            "totalBytes": 40_000,
            "hasMore": false,
            "text": description.chars().skip(16_384).collect::<String>()
        })
    );
    assert!(window2.get("nextOffset").is_none());

    assert_eq!(
        [
            window_text(&window0),
            window_text(&window1),
            window_text(&window2)
        ]
        .concat(),
        description
    );

    // A JSON field is served as its COMPACT JSON TEXT: the schema's 42 KB is withheld with
    // `form: "json"`, and concatenating the windows then parsing restores the exact value.
    let schema_details = call_with_ledger(
        &runtime,
        "toolManage",
        json!({ "operation": "details", "name": "hugeSchema" }),
        &fixture.directory,
        ledger.clone(),
    )
    .await;
    let schema_details: Value = serde_json::from_str(&schema_details.content).expect("JSON");

    assert_eq!(
        schema_details,
        json!({
            "name": "hugeSchema",
            "description": "Huge schema fixture.",
            "tags": ["fixture"],
            "visibility": "searchable",
            "enabled": true,
            "hasSource": false,
            "fieldsWithheld": {
                "parameters": withheld(
                    "details",
                    "hugeSchema",
                    "parameters",
                    huge_schema_text.len(),
                    "json"
                )
            },
            "budgetTruncated": true
        })
    );
    assert!(schema_details.get("parameters").is_none());
    assert!(inspect::payload_bytes(&schema_details) <= 32_768);

    let mut schema_json = String::new();
    let mut cursor = 0_usize;

    while cursor < huge_schema_text.len() {
        let page = call_with_ledger(
            &runtime,
            "toolManage",
            json!({
                "operation": "details",
                "name": "hugeSchema",
                "field": "parameters",
                "startByte": cursor
            }),
            &fixture.directory,
            ledger.clone(),
        )
        .await;
        let page: Value = serde_json::from_str(&page.content).expect("JSON");

        assert_eq!(page["form"], json!("json"));
        assert_eq!(page["offset"], json!(cursor));
        assert!(inspect::payload_bytes(&page) <= 32_768);

        let text = window_text(&page);
        assert!(!text.is_empty());

        schema_json.push_str(&text);
        cursor = match page.get("nextOffset").and_then(Value::as_u64) {
            Some(next) => usize::try_from(next).expect("a byte offset"),
            None => huge_schema_text.len(),
        };
    }

    assert_eq!(schema_json, huge_schema_text);
    assert_eq!(
        serde_json::from_str::<Value>(&schema_json).expect("the reassembled text parses"),
        huge_schema
    );

    // A SMALL description is returned WHOLE: no marker, no window, exactly the runtime row.
    let small = call_with_ledger(
        &runtime,
        "toolManage",
        json!({ "operation": "details", "name": "unicode" }),
        &fixture.directory,
        ledger.clone(),
    )
    .await;

    assert_eq!(
        serde_json::from_str::<Value>(&small.content).expect("JSON"),
        json!({
            "name": "unicode",
            "description": "a😀b",
            "tags": ["fixture"],
            "visibility": "searchable",
            "enabled": true,
            "hasSource": false
        })
    );

    // A FOUR-BYTE CODE POINT: byte 2 is inside the emoji, so the window starts at 'b' (byte 5) and
    // reports the offset it actually used.
    let astral = call_with_ledger(
        &runtime,
        "toolManage",
        json!({
            "operation": "details",
            "name": "unicode",
            "field": "description",
            "startByte": 2,
            "maxBytes": 16
        }),
        &fixture.directory,
        ledger.clone(),
    )
    .await;

    assert_eq!(
        serde_json::from_str::<Value>(&astral.content).expect("JSON"),
        json!({
            "name": "unicode",
            "field": "description",
            "form": "text",
            "offset": 5,
            "offsetAligned": true,
            "bytes": 1,
            "totalBytes": 6,
            "hasMore": false,
            "text": "b"
        })
    );

    // EOF is a terminal empty window; one byte past it is refused with the field's total.
    let eof = call_with_ledger(
        &runtime,
        "toolManage",
        json!({
            "operation": "details",
            "name": "unicode",
            "field": "description",
            "startByte": 6
        }),
        &fixture.directory,
        ledger.clone(),
    )
    .await;

    assert_eq!(
        serde_json::from_str::<Value>(&eof.content).expect("JSON"),
        json!({
            "name": "unicode",
            "field": "description",
            "form": "text",
            "offset": 6,
            "bytes": 0,
            "totalBytes": 6,
            "hasMore": false,
            "text": ""
        })
    );

    let past_eof = call_with_ledger(
        &runtime,
        "toolManage",
        json!({
            "operation": "details",
            "name": "unicode",
            "field": "description",
            "startByte": 7
        }),
        &fixture.directory,
        ledger,
    )
    .await;

    assert!(!past_eof.ok);
    assert_eq!(
        past_eof.error.as_deref(),
        Some(
            "Tool \"toolManage\" failed: Window offset 7 is past the end of \"description\" (6 bytes). Use an offset from 0 to 6."
        )
    );
}

#[tokio::test]
async fn tool_manage_list_pages_through_an_oversized_middle_row_without_a_dead_end_cursor() {
    let runtime = registry();
    let fixture = Fixture::new("tool-manage-page");

    // The catalogue first, then three created tools; the oversized DETAILS row sits in the middle,
    // with ordinary rows on both sides, so no assertion depends on the page order isolating it.
    let before = created_tool("toolBefore", "Before the oversized fixture.");
    let mut huge = created_tool("toolHuge", "Huge schema fixture.");
    huge.parameters = Some(huge_schema());
    let after = created_tool("toolAfter", "After the oversized fixture.");
    let ledger = ledger(vec![before.clone(), huge.clone(), after.clone()]);

    let catalogue_len = live_entries().len();
    let total = catalogue_len + 3;

    // A page that reaches the oversized row sheds WHOLE trailing rows first: the ordinary row stays,
    // the cursor names the compacted row it withheld, and the byte cap - not `limit` - ended it.
    let first = call_with_ledger(
        &runtime,
        "toolManage",
        json!({ "operation": "list", "offset": catalogue_len, "limit": 5 }),
        &fixture.directory,
        ledger.clone(),
    )
    .await;
    let first: Value = serde_json::from_str(&first.content).expect("JSON");

    assert_eq!(
        first,
        json!({
            "tools": [{
                "name": "toolBefore",
                "description": "Before the oversized fixture.",
                "tags": ["fixture"],
                "visibility": "searchable",
                "enabled": true,
                "hasSource": false
            }],
            "page": {
                "offset": catalogue_len,
                "limit": 5,
                "hasMore": true,
                "nextOffset": catalogue_len + 1,
                "budgetTruncated": true
            }
        })
    );
    assert!(inspect::payload_bytes(&first) <= manage::TOOL_MANAGE_LIST_PAGE_BUDGET_BYTES);

    // The lone oversized row is COMPACTED, not dropped: its name survives (the caller needs it to
    // address the tool again), its schema is withheld and named, and `nextOffset` advances past it.
    let second = call_with_ledger(
        &runtime,
        "toolManage",
        json!({ "operation": "list", "offset": catalogue_len + 1, "limit": 5 }),
        &fixture.directory,
        ledger.clone(),
    )
    .await;
    let second: Value = serde_json::from_str(&second.content).expect("JSON");

    assert_eq!(
        second,
        json!({
            "tools": [{
                "name": "toolHuge",
                "description": "Huge schema fixture.",
                "tags": ["fixture"],
                "visibility": "searchable",
                "enabled": true,
                "hasSource": false,
                "fieldsWithheld": {
                    "parameters": withheld(
                        "details",
                        "toolHuge",
                        "parameters",
                        huge_schema().to_string().len(),
                        "json"
                    )
                },
                "budgetTruncated": true
            }],
            "page": {
                "offset": catalogue_len + 1,
                "limit": 5,
                "hasMore": true,
                "nextOffset": catalogue_len + 2,
                "budgetTruncated": true
            }
        })
    );
    assert!(inspect::payload_bytes(&second) <= manage::TOOL_MANAGE_LIST_PAGE_BUDGET_BYTES);

    // A marker from a LIST row is directly actionable, and its byte count equals the `totalBytes`
    // the window reports, so the two can never disagree.
    let marker = second["tools"][0]["fieldsWithheld"]["parameters"]["fetch"].clone();
    let via_marker = call_with_ledger(
        &runtime,
        marker["tool"].as_str().expect("a tool name"),
        marker["arguments"].clone(),
        &fixture.directory,
        ledger.clone(),
    )
    .await;
    let window: Value = serde_json::from_str(&via_marker.content).expect("JSON");

    assert_eq!(window["totalBytes"], json!(huge_schema().to_string().len()));

    // The row after the compacted one is reachable from the returned cursor, without guessing.
    let third = call_with_ledger(
        &runtime,
        "toolManage",
        json!({ "operation": "list", "offset": catalogue_len + 2, "limit": 5 }),
        &fixture.directory,
        ledger.clone(),
    )
    .await;
    let third: Value = serde_json::from_str(&third.content).expect("JSON");

    assert_eq!(
        third["tools"],
        json!([{
            "name": "toolAfter",
            "description": "After the oversized fixture.",
            "tags": ["fixture"],
            "visibility": "searchable",
            "enabled": true,
            "hasSource": false
        }])
    );
    assert_eq!(
        third["page"],
        json!({ "offset": catalogue_len + 2, "limit": 5, "hasMore": false })
    );

    // THE WHOLE WALK: every name exactly once in registration order, every page inside the producer
    // budget, every cursor strictly advancing, and the terminal page honest (no `nextOffset`).
    let mut walked: Vec<String> = Vec::new();
    let mut offset = 0_usize;
    let mut pages = 0_usize;

    loop {
        let page = call_with_ledger(
            &runtime,
            "toolManage",
            json!({ "operation": "list", "offset": offset, "limit": 100 }),
            &fixture.directory,
            ledger.clone(),
        )
        .await;
        let page: Value = serde_json::from_str(&page.content).expect("JSON");

        assert_eq!(page["page"]["offset"], json!(offset));
        assert!(inspect::payload_bytes(&page) <= manage::TOOL_MANAGE_LIST_PAGE_BUDGET_BYTES);

        for row in page["tools"].as_array().expect("rows") {
            walked.push(row["name"].as_str().expect("a name").to_owned());
        }

        if page["page"]["hasMore"] != json!(true) {
            assert!(page["page"].get("nextOffset").is_none());
            break;
        }

        let next: usize = page["page"]["nextOffset"]
            .as_u64()
            .expect("a cursor")
            .try_into()
            .expect("a row index");

        assert!(next > offset);
        offset = next;
        pages += 1;
        assert!(pages <= total, "the walk must terminate");
    }

    let mut expected: Vec<String> = live_entries()
        .iter()
        .map(|entry| entry.name.to_owned())
        .collect();
    expected.extend(["toolBefore", "toolHuge", "toolAfter"].map(str::to_owned));

    assert_eq!(walked, expected);
}

#[tokio::test]
async fn tool_list_compacts_an_oversized_middle_description_and_keeps_the_walk_exact() {
    let runtime = registry();
    let fixture = Fixture::new("tool-list-budget");

    let description = "Ω".repeat(20_000);
    let before = created_tool("toolBefore", "Before the oversized fixture.");
    let huge = created_tool("toolHuge", &description);
    let after = created_tool("toolAfter", "After the oversized fixture.");
    let ledger = ledger(vec![before, huge, after]);

    let catalogue_len = live_entries().len();

    // Page at the ordinary row: the oversized neighbour is shed, which loses nothing a cursor cannot
    // recover.
    let first = call_with_ledger(
        &runtime,
        "toolList",
        json!({ "offset": catalogue_len, "limit": 5 }),
        &fixture.directory,
        ledger.clone(),
    )
    .await;
    let first: Value = serde_json::from_str(&first.content).expect("JSON");

    assert_eq!(
        first,
        json!({
            "tools": [{ "name": "toolBefore", "description": "Before the oversized fixture." }],
            "page": {
                "offset": catalogue_len,
                "limit": 5,
                "hasMore": true,
                "nextOffset": catalogue_len + 1,
                "budgetTruncated": true
            }
        })
    );

    // The lone oversized row: name kept, description withheld and named, cursor advances.
    let second = call_with_ledger(
        &runtime,
        "toolList",
        json!({ "offset": catalogue_len + 1, "limit": 5 }),
        &fixture.directory,
        ledger.clone(),
    )
    .await;
    let second: Value = serde_json::from_str(&second.content).expect("JSON");

    assert_eq!(
        second,
        json!({
            "tools": [{
                "name": "toolHuge",
                "fieldsWithheld": {
                    "description": withheld(
                        "details",
                        "toolHuge",
                        "description",
                        40_000,
                        "text"
                    )
                },
                "budgetTruncated": true
            }],
            "page": {
                "offset": catalogue_len + 1,
                "limit": 5,
                "hasMore": true,
                "nextOffset": catalogue_len + 2,
                "budgetTruncated": true
            }
        })
    );
    assert!(inspect::payload_bytes(&second) <= manage::TOOL_LIST_PAGE_BUDGET_BYTES);

    // The compacted description stays reachable at full fidelity through the marker.
    let marker = second["tools"][0]["fieldsWithheld"]["description"]["fetch"].clone();
    let window = call_with_ledger(
        &runtime,
        marker["tool"].as_str().expect("a tool name"),
        marker["arguments"].clone(),
        &fixture.directory,
        ledger.clone(),
    )
    .await;
    let window: Value = serde_json::from_str(&window.content).expect("JSON");

    assert_eq!(window["totalBytes"], json!(40_000));
    assert_eq!(
        window["text"],
        json!(description.chars().take(8_192).collect::<String>())
    );

    // The row after the compacted one is reachable from the returned cursor.
    let third = call_with_ledger(
        &runtime,
        "toolList",
        json!({ "offset": catalogue_len + 2, "limit": 5 }),
        &fixture.directory,
        ledger.clone(),
    )
    .await;
    let third: Value = serde_json::from_str(&third.content).expect("JSON");

    assert_eq!(
        third,
        json!({
            "tools": [{ "name": "toolAfter", "description": "After the oversized fixture." }],
            "page": { "offset": catalogue_len + 2, "limit": 5, "hasMore": false }
        })
    );

    // The names-only projection is unchanged by all of this: one page, every name, no marker and no
    // `description` key anywhere.
    let names = call_with_ledger(
        &runtime,
        "toolList",
        json!({ "fields": "name", "limit": 100 }),
        &fixture.directory,
        ledger.clone(),
    )
    .await;
    let names: Value = serde_json::from_str(&names.content).expect("JSON");

    assert_eq!(
        names["page"],
        json!({ "offset": 0, "limit": 100, "hasMore": false })
    );
    assert_eq!(
        names["tools"].as_array().expect("rows").len(),
        catalogue_len + 3
    );

    for row in names["tools"].as_array().expect("rows") {
        assert_eq!(
            row.as_object().expect("a row").keys().collect::<Vec<_>>(),
            vec!["name"]
        );
    }

    // THE WALK over the compacted registry is exact-once in registration order.
    let mut walked: Vec<String> = Vec::new();
    let mut offset = 0_usize;

    loop {
        let page = call_with_ledger(
            &runtime,
            "toolList",
            json!({ "offset": offset, "limit": 100 }),
            &fixture.directory,
            ledger.clone(),
        )
        .await;
        let page: Value = serde_json::from_str(&page.content).expect("JSON");

        assert_eq!(page["page"]["offset"], json!(offset));
        assert!(inspect::payload_bytes(&page) <= manage::TOOL_LIST_PAGE_BUDGET_BYTES);

        for row in page["tools"].as_array().expect("rows") {
            walked.push(row["name"].as_str().expect("a name").to_owned());
        }

        if page["page"]["hasMore"] != json!(true) {
            break;
        }

        offset = page["page"]["nextOffset"]
            .as_u64()
            .expect("a cursor")
            .try_into()
            .expect("a row index");
    }

    let mut expected: Vec<String> = live_entries()
        .iter()
        .map(|entry| entry.name.to_owned())
        .collect();
    expected.extend(["toolBefore", "toolHuge", "toolAfter"].map(str::to_owned));

    assert_eq!(walked, expected);
}

/// One window's text, for the reassembly walks.
fn window_text(value: &Value) -> String {
    value["text"].as_str().expect("window text").to_owned()
}

/// T8: the `records` row's metadata is the canonical TypeScript one for the D3-D7 facets.
///
/// The catalogue is a HAND-MIRRORED copy of `src/engine/tools/runtime/records.tool.ts` (and the
/// generated `tool-manifest.ts`), so these assertions are exact: the required/default sentence, the
/// typed `count` facet schema, the `getOnly` text/strings + ids-read rule, the `ids` read contract,
/// and the `drop` exclusivity paragraph. The availability half moved with W9a/T19: `records` is
/// LIVE now (the engine landed), pinned at the bottom of this test.
#[test]
fn the_records_row_mirrors_the_canonical_required_default_count_getonly_ids_and_drop_metadata() {
    let entry = catalogue::find("records").expect("the records row is catalogued");
    let schema: Value = serde_json::from_str(entry.parameters_json).expect("the schema parses");

    // (a) required+default wording: the description clause and the two field descriptions.
    assert!(
        entry.description.contains(
            "an entry with no \"id\" ADDS a record (every required field must be present UNLESS the field declares a `default`, which is then stored)"
        ),
        "the description teaches the required/default rule: {}",
        entry.description
    );
    assert!(
        !entry
            .description
            .contains("every field the collection marks required must be present"),
        "the superseded wording is gone"
    );

    let fields = &schema["properties"]["define"]["properties"]["fields"]["items"]["properties"];

    assert_eq!(
        fields["required"],
        json!({
            "type": "boolean",
            "description": "true means an ADD must supply it (non-empty for text) UNLESS the field also declares `default` - the default is then what an omitted field stores, so the requiredness is already satisfied. An explicit value still wins over the default."
        })
    );
    assert_eq!(
        fields["default"],
        json!({
            "description": "The value an ADD stores when the caller omits the field. It satisfies `required`: a required field WITH a default may be omitted on an add, and an explicit value still overrides it."
        })
    );

    // (b) typed count facet schema: a disjoint `oneOf` (the literal `true`, or `{key, complement}`).
    assert_eq!(
        fields["count"],
        json!({
            "description": "Count facets derived from the whole collection, naming the STRINGS that appear as keys of `counts` (they are output key names, never booleans): `true` on an enum (one count per declared value), or { key, complement } on a boolean. On a boolean, `key` is the counts key for records whose stored value is `true`, and `complement` (optional) is the key for `total` minus that count, so an ABSENT value counts in `complement` exactly like an explicit false. `where` is strict equality, so an absent field never matches a term (and `null` is not a term). Give the field `default: false` when a two-state boolean must keep its facet and its `where: { field: false }` filter in agreement - tasks does this for `completed`.",
            "oneOf": [
                {
                    "type": "boolean",
                    "enum": [true],
                    "description": "Enum facet: one count per declared value."
                },
                {
                    "type": "object",
                    "properties": {
                        "key": {
                            "type": "string",
                            "minLength": 1,
                            "description": "The `counts` key for records whose stored value is `true`."
                        },
                        "complement": {
                            "type": "string",
                            "minLength": 1,
                            "description": "Optional `counts` key for `total` minus the `key` count."
                        }
                    },
                    "required": ["key"],
                    "additionalProperties": false,
                    "description": "Boolean facet: { key, complement? } naming the two output keys."
                }
            ]
        })
    );

    // (c) getOnly text/strings + the ids read contract.
    assert_eq!(
        fields["getOnly"],
        json!({
            "type": "boolean",
            "description": "true withholds the field from pages AND from every mutation result (including the record a write echo returns), so a long body cannot flood an answer. Only valid on a text or strings field - any other type carrying it is refused at define. Only a read that NAMES ids returns it: an `ids` read is answered per record, so one id and several ids alike carry the `getOnly` fields whole (a chapter body arrives that way). `getOnly` is NOT a permission or a secret boundary: it is a page-projection size rule, and no write refusal discloses it either."
        })
    );
    assert_eq!(
        schema["properties"]["ids"],
        json!({
            "type": "array",
            "items": { "type": "string" },
            "description": "Record ids to read. One id answers with \"entry\" and includes fields a page withholds (a chapter body); several answer with \"entries\". A repeated id is read ONCE, so `[\"1\",\"1\"]` is one record and not two. `offset` and `limit` page THIS list, not the collection: an explicit `limit` caps how many of the ids you named this call answers with, and with no `limit` the whole list is in scope. A multi-id read is charged to the same byte budget as a page, so when the budget cannot pay for every body the answer carries the bodies that fit, `page.hasMore: true`, `page.budgetTruncated: true` and `page.nextOffset` - continue with the SAME call at `offset: page.nextOffset`, which indexes this deduplicated list in the order you named it. A single-id read is never cut by the byte budget, because the first record always fits. One record larger than the 32,768-byte ceiling the harness applies to one tool result - reachable on a `define`d collection: 16 fields at 4,000 characters each is past it - still arrives, with its trailing fields withheld and every withheld key named in `fieldsWithheld` rather than reading as cleared. This answer returns exactly the records the ids name, so a NON-MUTATING, non-empty `ids` read cannot also send `afterId` - the cursor would be ignored, and the pair is refused. `ids: []` is not a lookup (it is an ordinary keyset page), and a call that also mutates may page its result with `afterId`."
        })
    );

    // (d) drop exclusivity.
    assert_eq!(
        schema["properties"]["drop"],
        json!({
            "type": "boolean",
            "description": "true with a \"collection\" removes that collection - only if it is empty and only if an agent defined it. A built-in collection and a non-empty one are refused, because dropping them would delete history. It is answered ON ITS OWN: it takes no \"entries\", \"remove\", \"ids\", \"since\", \"offset\", \"limit\", \"afterId\", \"where\" or \"describe\" beside it, and the pair is refused as invalid input - a drop answers no page and no feed, so a control beside it could only be silently ignored. The answer confirms the drop with `dropped: true`, because an empty page alone could not be told from a read of an empty collection."
        })
    );

    // Availability: W9a/T19 flipped the row — the record engine landed, so `records` is LIVE.
    assert!(entry.session_bound);
    assert_eq!(entry.visibility, ToolVisibility::Searchable);
    assert_eq!(
        registry().registration_of(entry),
        typecrate_harness::tools::Registration::Live,
        "W9a: the metadata mirror and the engine landed together, so the row is in the live inventory"
    );
}

/// T15: the D1-D7 model-facing **D2** correction, byte-exact on both tool rows.
///
/// Independent review rewrote the resume-floor sentence in `records.tool.ts` and `tasks.tool.ts`
/// (entry description and `since` parameter). The canonical values below are copied from the
/// generated `tool-manifest.ts`; `Temp/t15/dump-canonical.ts` was the one-shot vite-node dump used
/// to produce them, so no prose here is retyped by hand. The assertions compare the WHOLE changed
/// field, not a substring: a partial or stale sentence in either row fails.
///
/// SCOPE: this pass synced these four fields. W9b/T20 (2026-12-21) then re-synced the `tasks`
/// row's ENTIRE schema byte-for-byte off the current manifest (the canonical
/// `ids`/`expects`/`afterId`/`where`/`mergeDisjoint` properties included — the `since` text pinned
/// below is unchanged by that pass, verified by parse-equality against `tool-manifest.ts`), and
/// the runtime followed: the `tasks` tool became the record-engine door. The ACTION half stays
/// legacy by decision (`actionRequest` + the REST `/task` routes, `src/store/actions.rs`).
#[test]
fn the_records_and_tasks_descriptors_carry_the_canonical_resume_floor_wording() {
    let records = catalogue::find("records").expect("the records row is catalogued");
    let records_schema: Value =
        serde_json::from_str(records.parameters_json).expect("the records schema parses");

    assert_eq!(
        records.description,
        r#"The one session store: every record the session keeps, in named collections. Built in: tasks, chapters, profiles, locations. Actions are ONE batch per call, in this fixed apply order: patches, then removals, then additions. `collection` names which collection to operate on and MUST be one that exists - an unknown name is an ERROR naming the defined collections, never an empty list, so a typo cannot read as "nothing stored". `entries` is the batch: an entry with no "id" ADDS a record (every required field must be present UNLESS the field declares a `default`, which is then stored) and an entry with a known "id" PATCHES it, leaving every field it omits unchanged; `remove` is a list of ids to delete; `ids` reads specific records - a repeated id is read once, `offset`/`limit` page that list rather than the collection, and the bodies it names are charged to the response budget like a page, so a cut `ids` read continues at `offset: page.nextOffset`; with no batch at all the call reads the current page. Pass `define` { name, fields: [{ key, type, ... }] } on its own to register a NEW collection - `define` beside a `collection` is an ERROR, never a merge that discards your `collection`, and a name that already exists is refused rather than merged, `define`d collections are dropped only when empty, and definitions persist across a restart; the answer echoes the spec the engine ACCEPTED as `definition` - validated, with the engine defaults you omitted filled in - so the caps a collection was born with are readable at birth. Pass `drop: true` with a `collection` to remove a `define`d one; the answer confirms it with `dropped: true`, because an empty page alone cannot tell a dropped collection from an empty one. Pass `describe: true` with a `collection` to read that collection's OWN definition back - every field with its type, caps, values, default, getOnly, sortable and count facet, plus maxRecords and the page budget - because a `define`d spec is otherwise invisible to the agent that wrote it. With NO `collection` the call lists every defined collection name, so discovery no longer has to trip the unknown-collection error. Every record carries `rev`, its content revision (starts at 1, bumps only when a field actually changes), plus who last edited it and when. EVERY PATCH IS ACCEPTED UNLESS IT IS STALE: there are no locks and no claims, so any agent on any thread may write any record, and the only conflict control is `expects: [{ id, rev }]` with the rev you READ - a call that has an agent identity must send it for every record it patches or removes. It guards a WRITE, so a token for an id the call neither patches nor removes is REFUSED, never ignored, and a read takes none. A stale token rejects the WHOLE call atomically and returns the CURRENT RECORD in the refusal, so you never re-read to recover; when the concurrent change touched only fields your patch leaves out, `mergeDisjoint: true` applies your patch anyway. EVERY success answers with the same envelope: { entries | entry | removed, counts, page { offset, limit, hasMore, nextOffset? or afterId?/nextAfterId?, budgetTruncated? only when the byte budget cut the page short of "limit" }, storeRev, plus the batch receipts `addedIds` / `changedIds` / `noopIds` naming every id the call minted / really patched / no-op patched - each appears whenever the call did that kind of write, at any count, so a one-add-plus-one-patch batch names BOTH ids, and beside the envelope `budgetTruncated: true` whenever the byte budget withheld ANYTHING from this answer rather than only the page - a write echo collapses to `{ id, rev }` and an `ids` read answers with the bodies that fit plus `page.nextOffset`, and a body that is WITHHELD is ABSENT, never emptied, so a record you were not given is not a record that was cleared, and `droppedEntries` { field: count } when an addition, or a patch that changed at least one field, normalized `strings` input down (entries the caller sent that did not store); a wholly no-op patch stores nothing and does not report `droppedEntries` - it is named in `noopIds` instead } - 20 per page by default, at most 100, charged against the collection's own `responseBudgetBytes` in one pass over the whole answer (the page first, then the write echoes). A SEPARATE bound caps what the harness can deliver: one tool result is held to 32,768 bytes of payload whatever your budget says, and an over-cap answer is trimmed at the delivery seam at a whole-record boundary rather than DISCARDED as a document (the generic truncator throws the whole document away instead of cutting it, which would cost you the cursor along with the body), so it still arrives with `page.hasMore` and `page.nextOffset`/`page.nextAfterId` pointing at the first row the cap withheld, `page.budgetTruncated`, `deliveryBudgetBytes: 32768` naming the CAP as the bound that fired, and `fieldsWithheld` { id: [keys] } naming every field key cut out of the one row too big to carry whole. Raising `responseBudgetBytes` cannot lift that cap - only a smaller `limit` can. Page by `offset`/`limit`, or by `afterId` (an id cursor - the walk runs in ID order, which on a collection with a sortable field is NOT the page order) when records may be removed mid-walk, and never mix the two modes inside one walk; ids are unique across ALL collections. Pass `since: storeRev` to also get `changes`, `changesHasMore`, `changesTruncated`, `oldestAvailableRev` and `droppedEvents`: that collection's events since a revision (add/update/remove) - an EVENT envelope of ids, field NAMES, revisions and who/when, with no field VALUES, so it replaces the poll for what changed but never the read of what they now say (the values still come from `entries`/`ids`); it also reports the RESUME FLOOR - the oldest revision its retained 200-event window still holds, or the current storeRev when that window is empty - and exactly how many events between your revision and that floor are gone for good, so a feed that reports `changesTruncated: true` says where the reader can resume AND how much it lost, instead of forcing a full re-read, and the floor it names is always a revision that can be polled from. Caps: 200 records per collection, 4000 characters per text field (counted as UTF-16 code units, so one astral emoji is 2 of them), 32 array entries. A cap the value breaks is named, not guessed at: `field-too-long` for text and for one over-long array entry, `field-too-many-items` for an array whose entries are too many AFTER trimming and de-duplication, and `field-out-of-range` for an integer past its `max`. In a `define` field spec, every option belongs to exactly one type and an option the type cannot use is REFUSED at `define` rather than stored and ignored: `maxLength` is for text and strings, `maxItems` for strings, `max` for integer, `values` for enum, and `sortable` is allowed on one field per collection. This tool is searchable: it can be evicted from your enabled set between turns by the session's tool cap, which costs you nothing - call toolRequest with tags like records, store or collection to bring it back. Prefer the named wrappers (tasks, chapters, profiles, locations) when one fits: they cost less context. Use records when a wrapper's schema is what stops you."#,
        "the records entry description is the canonical D2 text"
    );
    assert_eq!(
        records_schema["properties"]["since"],
        serde_json::from_str::<Value>(r#"{"type":"integer","minimum":0,"description":"Asks for that collection's change log after this revision: the result also carries \"changes\" (at most 50 entries, oldest first) with \"changesHasMore\", \"changesTruncated\", \"oldestAvailableRev\" and \"droppedEvents\" - `oldestAvailableRev` is the RESUME FLOOR: the oldest revision that collection's retained 200-event window still holds, or, when that window is EMPTY (a collection that has never written, or one dropped and re-defined), the collection's current \"storeRev\" - so the value it reports is always a legal `since` (never ahead of the store, and polling from an EMPTY window's floor answers an ordinary empty feed; a `since` below a re-defined collection's new log is refused, as `revision-epoch-reset`) - and `droppedEvents` is exactly how many events between your revision and that floor were trimmed away for good. Each entry is an EVENT ENVELOPE, not a diff: `{ rev, id, op, by?, threadId?, at, fields?, itemRev? }` - an `update` names WHICH fields moved in `fields` and never their VALUES, and an `add` or `remove` names nothing beyond the id - so the feed tells you what to re-read, and the values come from the read. There is no separate gap field, by design: `droppedEvents` (what you lost) beside `oldestAvailableRev` (where you resume) IS the disclosure, and a `since` the window still covers reports `droppedEvents: 0` with `changesTruncated: false`. `changesHasMore` is a DIFFERENT flag - the feed was cut at 50 entries or by the page budget, which withholds later events but loses nothing you were owed. (Beside a plain read of one collection, which carries `oldestAvailableRev` but no feed, `droppedEvents` is absent - there is no gap without a `since`.) Pass the \"storeRev\" of your last read. Each collection keeps its own revision and its own window, so a task reader is never woken by chapter edits - and the token you poll with must therefore come from a read of THIS collection; one copied from another is refused only when it happens to be higher, and otherwise silently reads the wrong window. Must not be ahead of the store. `since` always returns a page beside the feed, so poll cheaply with `{ since, limit: 1 }`; the feed itself is unfiltered and can be combined with `ids` but not with `where`."}"#).expect("canonical records since"),
        "the records `since` description is the canonical resume-floor contract"
    );

    let tasks = catalogue::find("tasks").expect("the tasks row is catalogued");
    let tasks_schema: Value =
        serde_json::from_str(tasks.parameters_json).expect("the tasks schema parses");

    assert_eq!(
        tasks.description,
        r#"Maintain the task list for this harness session (the `tasks` collection of the session store). Call with NO arguments (or {}) to read it. `tasks` is a list of changes: an entry with no "id" ADDS a task and must carry "text"; an entry with a known "id" PATCHES that task and every field it omits stays unchanged. `remove` is a list of task ids to delete; `ids` reads specific tasks. Unknown ids are invalid, one id may appear in only ONE of `tasks`/`remove`/`ids` per call, and the whole call is validated before anything changes - a rejected call leaves the list exactly as it was. Ids are stable strings returned by earlier calls, and unique across every collection in the session. THE LIST IS SHARED: every agent and thread in this harness writes the same records, and another agent may change one while you work. There are no locks and no claims: any thread may write any task at any time. Each record carries `rev`, its content revision (starts at 1; only a real text/completed change bumps it), plus who last edited it and when. Send `expects: [{ id, rev }]` with the rev you READ for every id you patch or remove - a call from an agent must send it, or the write is refused as a guarded write. It guards a WRITE, so a token for a task this call neither patches nor removes is refused, never ignored, and a read takes none. If the rev moved, the WHOLE call is rejected AND the refusal returns the CURRENT TASK (its fields and values), so you can retry in one step instead of re-reading; when the concurrent change touched only fields your patch leaves out, pass `mergeDisjoint: true` and your patch applies anyway. EVERY successful call returns the SAME bounded page: { tasks, counts { total, completed, pending }, page { offset, limit, hasMore, nextOffset? or afterId?/nextAfterId?, budgetTruncated? only when the byte budget cut the page short of "limit" }, storeRev, budgetTruncated? beside the envelope whenever the byte budget withheld anything else from this answer - a write echo collapsed to `{ id, rev }`, or the bodies of an `ids` read cut short and continued at `page.nextOffset` - because a page flag alone cannot tell a caller that its own write came back without its body, entry? when one record answers, removed? when exactly one record was deleted, removedIds? when two or more were deleted, addedIds? naming every id the call minted, changedIds? naming every id it really patched and noopIds? naming every patch that wrote nothing - those three id lists appear whenever the call did that kind of write, AT ANY COUNT and independently of each other, so a batch of one add plus one patch names BOTH ids; an id listed only in `noopIds` wrote nothing and bumped no rev; and a `tasks: []` beside `entry` is deliberate, because the plural key is always present while the record itself rides in the singular one } - 20 items by default, at most 100, charged against the collection's own response budget in one pass over the whole answer (the page first, then the bodies your write echoes back, so one record body is never paid for twice), and a SEPARATE bound caps what the harness can deliver: one tool result is held to 32,768 payload bytes whatever the budget says, so an over-cap answer is trimmed at the delivery seam at a whole-record boundary rather than DISCARDED as a document - it still arrives with `page.hasMore` and `page.nextOffset` pointing at its first withheld row, `page.budgetTruncated`, and `deliveryBudgetBytes: 32768` naming the cap that fired. Raising the response budget cannot lift that cap - only a smaller `limit` can. Page by `offset`/`limit`, or by `afterId` (an id cursor - the walk runs in ID order, which on a sortable collection is NOT the page order) when tasks may be removed mid-walk, and never mix the two modes inside one walk. Pass `since: storeRev` to also get `changes` with `changesHasMore`/`changesTruncated`/`oldestAvailableRev`/`droppedEvents`: the task events since that revision (add/update/remove) - an EVENT envelope of ids, field NAMES, revisions and who/when, with no field VALUES, so it replaces the poll for what changed but never the read of what they now say; the values still come from `tasks`/`ids`. It also reports the RESUME FLOOR - the oldest revision the retained window still holds, or the current storeRev when the window is empty - and exactly how many events before it are gone for good, so a truncated feed says where you can resume AND how much you lost, and the number it names is always one you can poll from. Through this wrapper `oldestAvailableRev` and `droppedEvents` ride ONLY beside `changes`: a plain `tasks` read has no feed, so it carries neither. Caps: 200 tasks, 4000 characters of text (counted as UTF-16 code units, so one astral emoji is 2 of them). If this tool is what stops you - a field you cannot name, a cap you need to escape - the same records are open through the `records` store tool (tags: records, store, collection) with no field-level restriction at all."#,
        "the tasks entry description is the canonical D2 text"
    );
    assert_eq!(
        tasks_schema["properties"]["since"],
        serde_json::from_str::<Value>(r#"{"type":"integer","minimum":0,"description":"Asks for the task change log after this revision: the result also carries \"changes\" (at most 50 entries, oldest first) with \"changesHasMore\", \"changesTruncated\", \"oldestAvailableRev\" and \"droppedEvents\" - `oldestAvailableRev` is the RESUME FLOOR: the oldest revision the retained 200-event window still holds, or, when that window is EMPTY (a collection that has never written, or one dropped and re-defined), the collection's current \"storeRev\" - so the value it reports is always a legal `since` (never ahead of the store, and polling from an EMPTY window's floor answers an ordinary empty feed; a `since` below a re-defined collection's new log is refused, as `revision-epoch-reset`) - and `droppedEvents` is exactly how many events between your revision and that floor were trimmed away for good. Each entry is an EVENT ENVELOPE, not a diff: an `update` names WHICH fields moved in `fields` and never their VALUES, and an `add`/`remove` names nothing beyond the id, so the feed tells you what to re-read and the read supplies the values. There is no separate gap field, by design: `droppedEvents` (what you lost) beside `oldestAvailableRev` (where you resume) IS the disclosure, and a `since` the window still covers reports `droppedEvents: 0` with `changesTruncated: false`. Through this `tasks` wrapper both keys ride ONLY beside `changes` - a plain read has no feed and carries neither, while the un-wrapped `records` surface reports a collection's floor on a plain read too. `changesHasMore` is a DIFFERENT flag: the feed was cut at 50 entries or by the page budget, which withholds later events but loses nothing you were owed. Pass the \"storeRev\" of your last read. Must not be ahead of the store. `storeRev` is PER COLLECTION - the token you poll with must come from a `tasks` read, never from another collection's. `since` always returns a page beside the feed, so poll cheaply with `{ since, limit: 1 }`; the feed itself is unfiltered and can be combined with `ids` but not with `where`."}"#).expect("canonical tasks since"),
        "the tasks `since` description is the canonical resume-floor contract"
    );

    // Registration: W9a/T19 flipped `records` to Live (the engine landed); `tasks` was already
    // Live (through the task host) and has been Live through the record-engine door since
    // W9b/T20 — the flip moved what a call RIDES, never its registration state.
    assert_eq!(
        registry().registration_of(records),
        typecrate_harness::tools::Registration::Live
    );
    assert_eq!(
        registry().registration_of(tasks),
        typecrate_harness::tools::Registration::Live
    );
}

/// W9b/T20 — the `tasks` row is BYTE-FAITHFUL to the current manifest's `tasks` entry: the
/// schema below is the compact JSON of `tool-manifest.ts`'s `tasks` `parameters` literal (the
/// same object the generator renders), dumped with a one-shot vite-node script
/// (`Temp/t20-w9b/dump-tasks-row.ts`) and compared STRING-FOR-STRING against the row, the
/// threadDelete/W9a precedent. The description pin lives beside it (the descriptor test above);
/// tags, visibility and `session_bound` were already at parity and did not move.
#[test]
fn the_tasks_row_schema_is_byte_faithful_to_the_current_manifest() {
    let tasks = catalogue::find("tasks").expect("the tasks row is catalogued");

    assert_eq!(
        tasks.parameters_json,
        r#"{"type":"object","properties":{"tasks":{"type":"array","description":"Changes to apply, in order. Omit \"id\" to add a task (its \"text\" is required); give a known \"id\" to patch that task, leaving omitted fields unchanged. An empty list is a read. A patch of an existing id needs its \"expects\" token.","items":{"type":"object","properties":{"id":{"type":"string","description":"Existing task id to patch. Omit it to add a new task. Unknown ids are rejected."},"text":{"type":"string","description":"Task text: required to add, and an optional rename when patching an \"id\". Trimmed, maximum 4000 characters, never blank."},"completed":{"type":"boolean","description":"true marks the task done, false reopens it. Omitted leaves the stored flag unchanged."}},"additionalProperties":false}},"remove":{"type":"array","items":{"type":"string"},"description":"Exact task ids to delete. Every id must exist; an id may not also appear in \"tasks\". A deletion needs its \"expects\" token."},"ids":{"type":"array","items":{"type":"string"},"description":"Task ids to read, for when you want one record rather than a page. One id answers with \"entry\", several with \"entries\". A repeated id is read once, and the bodies are charged to the same response budget as a page: a read the budget cannot pay for in full answers with the records that fit, `page.hasMore: true` and `page.nextOffset`, and you continue with the same call at that `offset`. A single id is never cut: the first record always fits the budget, and a task is under 13,000 bytes even with both fields filled, so a 32,768-byte ceiling the harness applies has nothing to trim. This answer returns exactly the tasks the ids name, so a NON-MUTATING, non-empty `ids` read cannot also send `afterId` - the cursor would be ignored, and the pair is refused. `ids: []` is not a lookup (it is an ordinary keyset page), and a mutating add, patch, or remove may page its result with `afterId`."},"expects":{"type":"array","description":"The revisions you READ, one { id, rev } per id this call patches or removes (required for those writes). A rev that no longer matches rejects the whole call AND returns the current task, so you re-read in the same step rather than overwriting their work; or pass `mergeDisjoint: true` when the concurrent change touched only fields your patch leaves out. A rev HIGHER than the task has ever reached is not somebody else editing under you: the refusal says the task is at revision N and nothing has changed since you read it, and names the rev to send. An id may carry at most one token.","items":{"type":"object","properties":{"id":{"type":"string","description":"Task id you read."},"rev":{"type":"integer","minimum":1,"description":"The \"rev\" that record had when you read it, copied from an earlier result."}},"required":["id","rev"],"additionalProperties":false}},"since":{"type":"integer","minimum":0,"description":"Asks for the task change log after this revision: the result also carries \"changes\" (at most 50 entries, oldest first) with \"changesHasMore\", \"changesTruncated\", \"oldestAvailableRev\" and \"droppedEvents\" - `oldestAvailableRev` is the RESUME FLOOR: the oldest revision the retained 200-event window still holds, or, when that window is EMPTY (a collection that has never written, or one dropped and re-defined), the collection's current \"storeRev\" - so the value it reports is always a legal `since` (never ahead of the store, and polling from an EMPTY window's floor answers an ordinary empty feed; a `since` below a re-defined collection's new log is refused, as `revision-epoch-reset`) - and `droppedEvents` is exactly how many events between your revision and that floor were trimmed away for good. Each entry is an EVENT ENVELOPE, not a diff: an `update` names WHICH fields moved in `fields` and never their VALUES, and an `add`/`remove` names nothing beyond the id, so the feed tells you what to re-read and the read supplies the values. There is no separate gap field, by design: `droppedEvents` (what you lost) beside `oldestAvailableRev` (where you resume) IS the disclosure, and a `since` the window still covers reports `droppedEvents: 0` with `changesTruncated: false`. Through this `tasks` wrapper both keys ride ONLY beside `changes` - a plain read has no feed and carries neither, while the un-wrapped `records` surface reports a collection's floor on a plain read too. `changesHasMore` is a DIFFERENT flag: the feed was cut at 50 entries or by the page budget, which withholds later events but loses nothing you were owed. Pass the \"storeRev\" of your last read. Must not be ahead of the store. `storeRev` is PER COLLECTION - the token you poll with must come from a `tasks` read, never from another collection's. `since` always returns a page beside the feed, so poll cheaply with `{ since, limit: 1 }`; the feed itself is unfiltered and can be combined with `ids` but not with `where`."},"offset":{"type":"integer","minimum":0,"description":"0-based index of the first returned task. Defaults to 0; use page.nextOffset from the previous page. Cannot be combined with \"afterId\"."},"limit":{"type":"integer","minimum":1,"maximum":100,"description":"Page size, 1-100. Defaults to 20. This caps the page EVERY successful call echoes - a mutation included, not just a read - so pass `limit: 1` on any add, patch or remove whose list you do not need: when the call changed exactly ONE record it also arrives in `entry` (a deletion in `removed`) whatever `limit` you sent. A batch that changed SEVERAL records answers with the page instead of `entry`, and it names what it wrote with id lists that ignore `limit` entirely: `addedIds` for every id it minted, `changedIds` for every id it really patched, and `noopIds` for every id whose patch wrote nothing - each of those three appears whenever the call did that kind of write, AT ANY COUNT and independently of the others, so a batch of one add plus one patch names BOTH ids (`entry` is only the one-record convenience and never suppresses a list). `removedIds` keeps its own rule: two or more deletions, where the singular `removed` could not name them all. So `limit: 1` stays the cheap call even for a batch - the ids of your own write arrive whatever the page says, and you never re-read the list to confirm the write landed."},"afterId":{"type":"string","pattern":"^[0-9]+$","description":"Keyset cursor: an id, and the walk it drives runs in ID ORDER - not the page order, which on a collection with a sortable field is a different order. Returns the tasks with a higher id, which cannot skip or repeat one when another agent deletes a record mid-walk, unlike \"offset\". Never mix the two modes inside one walk: switching from \"offset\" to \"afterId\" part-way (or back) can skip or repeat records, so follow one cursor throughout; if you do switch, the only safe cursor is the page.nextAfterId an offset page of a sortable collection sets to the LARGEST id it returned. Walking \"afterId\" from below the smallest id is the complete walk - ids start at 1, so `afterId: \"0\"` is that sentinel and walks every task. Sets page.nextAfterId while page.hasMore. The `page.offset` a keyset page echoes is the EFFECTIVE index, informational only: it is not a cursor you can send back beside \"afterId\". Cannot be combined with a non-mutating, non-empty `ids` read, whose answer is exactly the tasks it names (the cursor would be ignored); `ids: []` is still an ordinary keyset page, and a mutating add, patch, or remove may page its result with `afterId`."},"where":{"type":"object","description":"Equality filter for a list read: { field: value }, AND across the keys. Applied BEFORE ordering and paging, so the page and its cursors move over the matching records and \"counts\" - facets and total - describe the FILTERED set; an unfiltered read still counts the whole collection. Values are text, integer or boolean; a strings field cannot be filtered. Terms are STRICT equality: an absent field never matches and `null` is not a valid term. (`completed` defaults to false, so it always has a stored two-state value.) Cannot be combined with \"since\", because the change feed is the unfiltered log, nor with \"ids\", which answers with the records it names rather than a filtered page.","additionalProperties":{"type":["string","integer","boolean"]}},"mergeDisjoint":{"type":"boolean","description":"true applies a stale content patch anyway when every concurrent change since your read touched only fields your patch does not set; an overlapping field still rejects. Never merges a removal, and it belongs to a PATCH: a call that sends no patch - a read, a removal, an addition - is refused rather than accepting the flag and doing nothing with it."}},"additionalProperties":false}"#,
        "the canonical batch-wrapper schema, whole"
    );
}

/// W14c/T30 — the `records` row is BYTE-FAITHFUL to the current manifest's `records` entry: the
/// schema below is the compact JSON of `tool-manifest.ts`'s `records` `parameters` literal (the
/// same object the generator renders), dumped by the verifier's one-shot vite-node manifest
/// dump (`Temp/verify/dump-manifest.ts` -> `Temp/verify/manifest.clean.json`) and spliced by
/// `Temp/verify/records-gen.py`, compared STRING-FOR-STRING against the row - the
/// tasks/threadDelete precedent. The entry description is pinned whole by the descriptor test
/// above (unchanged by this pass); tags, visibility and `session_bound` were already at parity
/// and did not move.
#[test]
fn the_records_row_schema_is_byte_faithful_to_the_current_manifest() {
    let records = catalogue::find("records").expect("the records row is catalogued");

    assert_eq!(
        records.parameters_json,
        r#"{"type":"object","properties":{"collection":{"type":"string","description":"The collection to operate on: tasks, chapters, profiles, locations, or any collection this session defined. A string, not an enum, so a defined collection is reachable; the engine validates it BEFORE dispatch and refuses an unknown name naming what exists."},"entries":{"type":"array","description":"The batch: an entry with no \"id\" adds, an entry with a known \"id\" patches that record and every field it omits stays unchanged. Fields come from the collection's spec, so any field name is allowed here.","items":{"type":"object","properties":{"id":{"type":"string","description":"Existing record id to patch. Omit it to add a new record. Unknown ids are rejected."}},"required":[],"additionalProperties":true}},"remove":{"type":"array","items":{"type":"string"},"description":"Exact record ids to delete. Every id must exist, and an id may not also appear in \"entries\". A deletion needs its \"expects\" token."},"ids":{"type":"array","items":{"type":"string"},"description":"Record ids to read. One id answers with \"entry\" and includes fields a page withholds (a chapter body); several answer with \"entries\". A repeated id is read ONCE, so `[\"1\",\"1\"]` is one record and not two. `offset` and `limit` page THIS list, not the collection: an explicit `limit` caps how many of the ids you named this call answers with, and with no `limit` the whole list is in scope. A multi-id read is charged to the same byte budget as a page, so when the budget cannot pay for every body the answer carries the bodies that fit, `page.hasMore: true`, `page.budgetTruncated: true` and `page.nextOffset` - continue with the SAME call at `offset: page.nextOffset`, which indexes this deduplicated list in the order you named it. A single-id read is never cut by the byte budget, because the first record always fits. One record larger than the 32,768-byte ceiling the harness applies to one tool result - reachable on a `define`d collection: 16 fields at 4,000 characters each is past it - still arrives, with its trailing fields withheld and every withheld key named in `fieldsWithheld` rather than reading as cleared. This answer returns exactly the records the ids name, so a NON-MUTATING, non-empty `ids` read cannot also send `afterId` - the cursor would be ignored, and the pair is refused. `ids: []` is not a lookup (it is an ordinary keyset page), and a call that also mutates may page its result with `afterId`."},"expects":{"type":"array","description":"The revisions you READ, one { id, rev } per id this call patches or removes (required for those writes whenever you have an agent identity). A rev that no longer matches rejects the whole call AND returns the current record. Two different facts come back, and only one of them is a conflict: a rev the record has MOVED PAST says \"changed since revision N (now M)\", names the fields that moved and offers `mergeDisjoint`; a rev HIGHER than the record has ever reached says the record is at revision N and nothing has changed since you read it, because that revision was never reached - re-read the record and send the `rev` you are offered rather than merging.","items":{"type":"object","properties":{"id":{"type":"string","description":"Record id you read."},"rev":{"type":"integer","minimum":1,"description":"The \"rev\" that record had when you read it, copied from an earlier result."}},"required":["id","rev"],"additionalProperties":false}},"since":{"type":"integer","minimum":0,"description":"Asks for that collection's change log after this revision: the result also carries \"changes\" (at most 50 entries, oldest first) with \"changesHasMore\", \"changesTruncated\", \"oldestAvailableRev\" and \"droppedEvents\" - `oldestAvailableRev` is the RESUME FLOOR: the oldest revision that collection's retained 200-event window still holds, or, when that window is EMPTY (a collection that has never written, or one dropped and re-defined), the collection's current \"storeRev\" - so the value it reports is always a legal `since` (never ahead of the store, and polling from an EMPTY window's floor answers an ordinary empty feed; a `since` below a re-defined collection's new log is refused, as `revision-epoch-reset`) - and `droppedEvents` is exactly how many events between your revision and that floor were trimmed away for good. Each entry is an EVENT ENVELOPE, not a diff: `{ rev, id, op, by?, threadId?, at, fields?, itemRev? }` - an `update` names WHICH fields moved in `fields` and never their VALUES, and an `add` or `remove` names nothing beyond the id - so the feed tells you what to re-read, and the values come from the read. There is no separate gap field, by design: `droppedEvents` (what you lost) beside `oldestAvailableRev` (where you resume) IS the disclosure, and a `since` the window still covers reports `droppedEvents: 0` with `changesTruncated: false`. `changesHasMore` is a DIFFERENT flag - the feed was cut at 50 entries or by the page budget, which withholds later events but loses nothing you were owed. (Beside a plain read of one collection, which carries `oldestAvailableRev` but no feed, `droppedEvents` is absent - there is no gap without a `since`.) Pass the \"storeRev\" of your last read. Each collection keeps its own revision and its own window, so a task reader is never woken by chapter edits - and the token you poll with must therefore come from a read of THIS collection; one copied from another is refused only when it happens to be higher, and otherwise silently reads the wrong window. Must not be ahead of the store. `since` always returns a page beside the feed, so poll cheaply with `{ since, limit: 1 }`; the feed itself is unfiltered and can be combined with `ids` but not with `where`."},"offset":{"type":"integer","minimum":0,"description":"0-based index of the first returned record. Defaults to 0; use page.nextOffset from the previous page. Cannot be combined with \"afterId\"."},"limit":{"type":"integer","minimum":1,"maximum":100,"description":"Page size, 1-100. Defaults to 20. This caps the page EVERY successful call echoes - a mutation included, not just a read - so pass `limit: 1` on any add, patch or remove whose list you do not need: a record the call changed arrives in `entry` whatever `limit` you sent when exactly ONE changed, and EVERY record it deleted arrives in the `removed` array. A batch that changed SEVERAL records answers with the page instead of `entry`, and it names what it wrote with three id lists that ignore `limit` entirely: `addedIds` for every id it minted, `changedIds` for every id it really patched, and `noopIds` for every id whose patch wrote nothing. Each list appears whenever the call did that kind of write, AT ANY COUNT and independently of the others, so a batch of one add plus one patch names BOTH ids - and an id that appears only in `noopIds` wrote nothing and bumped no `rev`. (`removedIds` is the `tasks` wrapper's key, not this surface's, and keeps its own rule: two or more deletions, where a singular `removed` could not name them all.) So `limit: 1` stays the cheap call even for a batch - the ids of your own write arrive whatever the page says, and you never re-read the collection to confirm the write landed."},"afterId":{"type":"string","pattern":"^[0-9]+$","description":"Keyset cursor: an id, and the walk it drives runs in ID ORDER - not the page order, which on a collection with a sortable field is a different order. Returns the records of THAT collection with a higher id, which cannot skip or repeat one when another agent deletes a record mid-walk, unlike \"offset\". Never mix the two modes inside one walk: switching from \"offset\" to \"afterId\" part-way (or back) can skip or repeat records, so follow one cursor throughout; if you do switch, the only safe cursor is the page.nextAfterId an offset page of a sortable collection sets to the LARGEST id it returned. Walking \"afterId\" from below the smallest id is the complete walk - ids start at 1, so `afterId: \"0\"` is that sentinel and walks every record. Sets page.nextAfterId while page.hasMore. The `page.offset` a keyset page echoes is the EFFECTIVE index, informational only: it is not a cursor you can send back beside \"afterId\". Cannot be combined with a non-mutating, non-empty `ids` read, whose answer is exactly the records it names (the cursor would be ignored); `ids: []` is still an ordinary keyset page, and a mutating call may page its result with `afterId`."},"where":{"type":"object","description":"Equality filter for a list read: { field: value }, AND across the keys. Applied BEFORE ordering and paging, so the page and its cursors move over the matching records and \"counts\" - facets and total - describe the FILTERED set; an unfiltered read still counts the whole collection. Any declared field may be filtered, including a getOnly field a page withholds. Values are text, integer or boolean; an enum value must be one the field declares; a strings field cannot be filtered. Terms are STRICT equality: an absent field never matches and `null` is not a valid term. A boolean term matches only an explicitly stored value - a boolean facet counts stored `true`, so an optional boolean's complement includes records whose field was never set. Give the field `default: false` when a two-state boolean must keep its facet and `where: { field: false }` in agreement. Cannot be combined with \"since\", because the change feed is the unfiltered log of the whole collection, nor with \"ids\", which answers with the records it names rather than a filtered page.","additionalProperties":{"type":["string","integer","boolean"]}},"describe":{"type":"boolean","description":"true with a \"collection\" and nothing else returns that collection's own definition: every field with key, type, required, maxLength, maxItems, values, max, default, getOnly, sortable and count, plus maxRecords and responseBudgetBytes. It is the same `definition` object a `define` answer echoes - `describe` is how you read back a collection you registered in an earlier turn. Read on its own - it takes no \"entries\", \"remove\", \"ids\", \"since\", \"offset\", \"limit\", \"afterId\" or \"where\" - and it never writes."},"mergeDisjoint":{"type":"boolean","description":"true applies a stale content patch anyway when every concurrent change since your read touched only fields your patch does not set; an overlapping field still rejects. Never merges a removal, and it belongs to a PATCH: a call that sends no patch - an `ids` read, a removal, an addition - is refused rather than accepted and ignored, because the flag would be guarding nothing."},"define":{"type":"object","description":"Registers a NEW collection, on its own (no other field): a \"collection\" beside it is an error, never a merge that discards the collection you named. `name` is taken verbatim - plural is recommended, not enforced. `fields` declares each field in the order a page emits it; caps and types are enforced engine-side. A name that already exists is an error, never a redefinition. The answer echoes the spec the engine ACCEPTED as `definition` - validated, with the engine defaults you omitted (`maxRecords`, `responseBudgetBytes`) filled in - so the caps you just created are readable without a second call.","properties":{"name":{"type":"string","maxLength":200,"description":"The collection name, e.g. \"notes\" or \"locations\"."},"fields":{"type":"array","maxItems":16,"description":"The field spec, in canonical order. At least one field.","items":{"type":"object","properties":{"key":{"type":"string","description":"Field name. Never id, rev, updatedBy, updatedThreadId or updatedAt - the entry owns those."},"type":{"type":"string","enum":["text","boolean","integer","enum","strings"],"description":"The value type this field holds."},"required":{"type":"boolean","description":"true means an ADD must supply it (non-empty for text) UNLESS the field also declares `default` - the default is then what an omitted field stores, so the requiredness is already satisfied. An explicit value still wins over the default."},"maxLength":{"type":"integer","minimum":1,"maximum":4000,"description":"Character cap for a text field, or per entry for a strings field, counted as UTF-16 CODE UNITS: one astral-plane emoji is 2 of them, so a 4000-unit body holds 2000 emoji. Only valid on a text or strings field - a boolean or enum with `maxLength` is refused at define, not ignored."},"maxItems":{"type":"integer","minimum":1,"maximum":32,"description":"How many entries a strings array may carry, counted AFTER trimming and de-duplication - so `[\"x\",\"x\",\"  x  \"]` is 1 entry, and an addition, or a patch that changed at least one field, that dropped entries reports it as `droppedEntries`; a wholly no-op patch stores nothing and reports none. A blank or whitespace-only entry is REFUSED outright (`invalid-field`), never silently dropped or counted. Only valid on a strings field."},"values":{"type":"array","items":{"type":"string"},"description":"For an enum: the allowed values, in count order. Only valid on an enum field - `values` beside an integer or text field is refused at define rather than dropped."},"max":{"type":"integer","minimum":1,"description":"For an integer: the inclusive magnitude bound, checked on the signed value (a `max: 10` field refuses both 99 and -99 with `field-out-of-range`). Only valid on an integer field."},"default":{"description":"The value an ADD stores when the caller omits the field. It satisfies `required`: a required field WITH a default may be omitted on an add, and an explicit value still overrides it."},"getOnly":{"type":"boolean","description":"true withholds the field from pages AND from every mutation result (including the record a write echo returns), so a long body cannot flood an answer. Only valid on a text or strings field - any other type carrying it is refused at define. Only a read that NAMES ids returns it: an `ids` read is answered per record, so one id and several ids alike carry the `getOnly` fields whole (a chapter body arrives that way). `getOnly` is NOT a permission or a secret boundary: it is a page-projection size rule, and no write refusal discloses it either."},"sortable":{"type":"boolean","description":"true on an integer field makes it the collection's ascending sort key. At most ONE field per collection may carry it: a second is refused at define naming the field that already holds it, because two sort keys would leave the page order (and every `offset` cursor over it) undefined."},"count":{"description":"Count facets derived from the whole collection, naming the STRINGS that appear as keys of `counts` (they are output key names, never booleans): `true` on an enum (one count per declared value), or { key, complement } on a boolean. On a boolean, `key` is the counts key for records whose stored value is `true`, and `complement` (optional) is the key for `total` minus that count, so an ABSENT value counts in `complement` exactly like an explicit false. `where` is strict equality, so an absent field never matches a term (and `null` is not a term). Give the field `default: false` when a two-state boolean must keep its facet and its `where: { field: false }` filter in agreement - tasks does this for `completed`.","oneOf":[{"type":"boolean","enum":[true],"description":"Enum facet: one count per declared value."},{"type":"object","properties":{"key":{"type":"string","minLength":1,"description":"The `counts` key for records whose stored value is `true`."},"complement":{"type":"string","minLength":1,"description":"Optional `counts` key for `total` minus the `key` count."}},"required":["key"],"additionalProperties":false,"description":"Boolean facet: { key, complement? } naming the two output keys."}]}},"required":["key","type"],"additionalProperties":false}},"maxRecords":{"type":"integer","minimum":1,"maximum":200,"description":"Store bound for the collection. Defaults to 200; a larger number is refused, not clamped."},"responseBudgetBytes":{"type":"integer","minimum":1024,"maximum":65536,"description":"Byte allowance for ONE response of this collection, in bytes, charged in one pass over the whole answer rather than per key: the projected page pays first, then the bodies this call echoes back - a singular `entry`, the `removed` bodies, and the records an `ids` read names - so a 1,024-byte budget cannot answer with a page of the same record repeated. Whatever no longer fits is WITHHELD, not truncated: an echo collapses to `{ id, rev }`, an `ids` read stops at the last whole body and hands back `page.nextOffset`, and the answer carries `budgetTruncated: true` beside the envelope plus `page.budgetTruncated` on the page. The FIRST record of each kind always fits, so a budget never returns an empty page or a write with no content. The page alone is measured on its records (the fixed keys of the envelope - `counts`, cursors, `storeRev` - are absorbed by its first-row allowance), while the echoes are charged against the answer as it already stands, page and \"since\" change feed included, so the two never pay for one record twice. A feed is budgeted inside the page step, which is why a feed-bearing answer can come back a little over this number. Defaults to 65536; outside 1024-65536 is refused, not clamped. The ceiling deliberately sits ABOVE the 32,768 payload bytes the harness delivers for one tool result: this budget is what the store pages by, and an answer still over the cap is trimmed at the delivery seam at a whole-record boundary, so a page sized by a 64 KiB budget still arrives - with `page.hasMore`, `page.nextOffset`/`page.nextAfterId` pointing at the first row it withheld, `page.budgetTruncated`, and `deliveryBudgetBytes: 32768` saying the CAP, not your budget, did the cutting. Raising this number cannot lift the cap; only a smaller `limit` can. A single record larger than the cap arrives with its leading fields and every withheld field key named in `fieldsWithheld`, never as an empty page."}},"required":["name","fields"],"additionalProperties":false},"drop":{"type":"boolean","description":"true with a \"collection\" removes that collection - only if it is empty and only if an agent defined it. A built-in collection and a non-empty one are refused, because dropping them would delete history. It is answered ON ITS OWN: it takes no \"entries\", \"remove\", \"ids\", \"since\", \"offset\", \"limit\", \"afterId\", \"where\" or \"describe\" beside it, and the pair is refused as invalid input - a drop answers no page and no feed, so a control beside it could only be silently ignored. The answer confirms the drop with `dropped: true`, because an empty page alone could not be told from a read of an empty collection."}},"additionalProperties":false}"#,
        "the canonical record-store schema, whole"
    );
}

// ---------------------------------------------------------------------------
// W3 — the `screenshot` registration flip (the ON half; the OFF half is pinned inside
// `the_catalogue_lists_every_group_in_the_published_order` above, and the callable half in
// `tests/screenshot.rs`)
// ---------------------------------------------------------------------------

/// The supplied browser dependency posture: the test host allowlisted, at documented defaults.
fn configured_browser() -> typecrate_harness::config::BrowserOptions {
    typecrate_harness::config::BrowserOptions {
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

#[test]
fn the_screenshot_row_is_live_and_searchable_when_a_browser_is_configured() {
    let options = Options {
        web_keys: Default::default(),
        fetch_enabled: true,
        browser: Some(configured_browser()),
        canvas: None,
        ..Options::default()
    };
    let runtime = ToolRegistry::with_options(Options {
        web_keys: Default::default(),
        fetch_enabled: true,
        browser: Some(configured_browser()),
        canvas: None,
        ..Options::default()
    });

    let entry = catalogue::find("screenshot").expect("a row");

    // THE FLIP: registered (Live), not Absent — the row the management inventory keeps and the
    // seed may spend a cap slot on.
    assert_eq!(
        typecrate_harness::tools::registration_of(&options, entry),
        typecrate_harness::tools::Registration::Live
    );
    assert!(runtime.is_registered("screenshot"));

    // Available, with the unverified sentence (the TS `BROWSER_LOCAL_UNVERIFIED_HINT` shape):
    // startup launches no browser, so the first call is where a missing binary reports itself.
    let availability = runtime.availability_of(entry).expect("states availability");

    assert_eq!(availability.state, ToolAvailabilityState::Available);
    assert_eq!(
        availability.hint.as_deref(),
        Some(typecrate_harness::tools::screenshot::BROWSER_ENABLED_HINT)
    );

    // SEARCHABLE, not core: never auto-declared — reached through `toolRequest`/the seed.
    let alone = runtime.declarations(&ToolPolicy::default());
    assert!(
        !alone.iter().any(|decl| decl.name == "screenshot"),
        "a configured browser row is still reached by discovery, not declared"
    );

    let granted = runtime.declarations(&ToolPolicy {
        enabled: vec!["screenshot".to_owned()],
        ..ToolPolicy::default()
    });
    assert!(
        granted.iter().any(|decl| decl.name == "screenshot"),
        "the session's grant declares it"
    );

    // W4/R9: the OTHER five browser rows flip with it — Live when configured, Available with
    // the same enabled hint, searchable like `screenshot`, and OUT of the missing-capability
    // list (their hint is now `None`).
    for name in [
        "browser",
        "userClick",
        "userType",
        "userPress",
        "userAttach",
    ] {
        let entry = catalogue::find(name).expect("a row");

        assert_eq!(
            typecrate_harness::tools::registration_of(&options, entry),
            typecrate_harness::tools::Registration::Live,
            "{name} is Live when a browser is configured"
        );
        assert!(runtime.is_registered(name));
        assert!(typecrate_harness::tools::missing_capability_hint(name).is_none());

        let availability = runtime.availability_of(entry).expect("states availability");

        assert_eq!(availability.state, ToolAvailabilityState::Available);
        assert_eq!(
            availability.hint.as_deref(),
            Some(typecrate_harness::tools::screenshot::BROWSER_ENABLED_HINT)
        );
        assert_eq!(
            availability.environment,
            Some(vec![
                "HARNESS_BROWSER_EXECUTABLE".to_owned(),
                "HARNESS_BROWSER_ENDPOINT".to_owned(),
            ])
        );

        // SEARCHABLE, not core — the same discovery posture `screenshot` keeps.
        let alone = runtime.declarations(&ToolPolicy::default());
        assert!(
            !alone.iter().any(|decl| decl.name == name),
            "{name} is reached by discovery, not declared"
        );

        let granted = runtime.declarations(&ToolPolicy {
            enabled: vec![name.to_owned()],
            ..ToolPolicy::default()
        });
        assert!(
            granted.iter().any(|decl| decl.name == name),
            "the session's grant declares {name}"
        );
    }

    // The synthetic no-canvas-options posture leaves those three rows Unconfigured with the
    // dependency hint; production's loader always supplies a canvas posture.
    for name in ["canvas", "userDraw", "userView"] {
        let entry = catalogue::find(name).expect("a row");

        assert_eq!(
            typecrate_harness::tools::registration_of(&options, entry),
            typecrate_harness::tools::Registration::Unconfigured,
            "{name} is Unconfigured without synthetic canvas options"
        );

        assert!(typecrate_harness::tools::missing_capability_hint(name).is_none());

        let availability = runtime.availability_of(entry).expect("states availability");

        assert_eq!(availability.state, ToolAvailabilityState::Unconfigured);
        assert_eq!(
            availability.environment,
            Some(vec![
                "HARNESS_CANVAS_BROWSER_EXECUTABLE".to_owned(),
                "HARNESS_CANVAS_BROWSER_ENDPOINT".to_owned(),
            ])
        );
        assert_eq!(
            availability.hint.as_deref(),
            Some(typecrate_harness::tools::CANVAS_UNCONFIGURED_HINT)
        );
    }
}
