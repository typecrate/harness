//! Tool discovery (T14): the stateful `toolRequest` contract, the capped set, the conversation
//! switch, the deployment switch, reset/restore, and the launch gate.
//!
//! Every expectation is taken from the TypeScript source of record - `src/engine/harness.ts`
//! (`requestToolsFor`, `enableTools`, `applyToolSwitch`, `declared`, `launchToolCall`),
//! `src/engine/core/discovery.ts` (`selectTools`), `src/server/session-tools-deployment-deny.test.ts`
//! and `src/server/session-reset-toolbox.test.ts` - never from an observed Rust output.
//!
//! The fixture runs the REAL `ToolRegistry` and the REAL store: the whole point of this pass is that
//! the catalogue, the declarations, the rows, discovery and the launch gate read ONE state, and a
//! mock runtime could not prove that.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures_util::future::BoxFuture;
use serde_json::{Value, json};

use typecrate_harness::agents::AgentCatalogue;
use typecrate_harness::config::HarnessRuntimeSettings;
use typecrate_harness::contract::{
    CreateSessionRequest, CreateSessionToolRequest, SessionToolOrigin, ToolVisibility, TurnOutcome,
};
use typecrate_harness::events::EventHub;
use typecrate_harness::persistence;
use typecrate_harness::ports::{
    ToolCallOrigin, ToolExecCtx, ToolExecOutcome, ToolRuntime as _, TurnExecutor, TurnInput,
};
use typecrate_harness::projector::TurnProjectorFactory;
use typecrate_harness::registry::HarnessRegistry;
use typecrate_harness::store::actions::StoreTaskHost;
use typecrate_harness::store::{Store, StoreConfig};
use typecrate_harness::tools::settings::ToolSettings;
use typecrate_harness::tools::{Options, ToolRegistry, discovery, web::WebKeys};

/// Unique per process AND per test, so a parallel `cargo test` never shares a database root.
static FIXTURE: AtomicUsize = AtomicUsize::new(0);

/// The executor is never asked to run: these tests drive discovery, the rows and the launch gate
/// directly, which is the layer this pass owns.
struct NoTurns;

impl TurnExecutor for NoTurns {
    fn run(&self, _input: TurnInput) -> BoxFuture<'static, TurnOutcome> {
        Box::pin(async {
            TurnOutcome {
                usage: None,
                error: Some("this fixture runs no turns".to_owned()),
                cancelled: false,
                messages: Vec::new(),
                stop_reason: None,
                unused_steering: Vec::new(),
            }
        })
    }
}

struct Fixture {
    directory: PathBuf,
    store: Store,
    tools: Arc<ToolRegistry>,
}

impl Fixture {
    /// A synthetic no-browser/canvas-options fixture. Search remains Live and core even without a
    /// provider key; the absent rows keep the legacy 22-row searchable seed stable for these pins.
    fn new(name: &str) -> Self {
        let directory = Self::directory(name);
        let tools = ToolRegistry::with_options(Options {
            web_keys: WebKeys::default(),
            fetch_enabled: true,
            downloads_root: None,
            tool_settings: ToolSettings::at(directory.clone()),
            browser: None,
            canvas: None,
        });

        Self::with_tools(directory, tools)
    }

    /// The controlled production posture with both removed switch variables present: loaders must
    /// ignore their values and build the dependency options while search has no provider key.
    fn new_default(name: &str) -> Self {
        let directory = Self::directory(name);
        let env = std::collections::BTreeMap::from([
            ("HARNESS_BROWSER".to_owned(), "0".to_owned()),
            ("HARNESS_CANVAS".to_owned(), "malformed".to_owned()),
        ]);
        let browser = typecrate_harness::config::load_browser_config(&env)
            .expect("the environment parses")
            .expect("browser dependency posture exists");
        let canvas = typecrate_harness::config::load_canvas_config(&env)
            .expect("the environment parses")
            .expect("canvas dependency posture exists");
        let tools = ToolRegistry::with_options(Options {
            web_keys: WebKeys::default(),
            fetch_enabled: true,
            downloads_root: None,
            tool_settings: ToolSettings::at(directory.clone()),
            browser: Some(browser),
            canvas: Some(canvas),
        });

        Self::with_tools(directory, tools)
    }

    fn directory(name: &str) -> PathBuf {
        let sequence = FIXTURE.fetch_add(1, Ordering::Relaxed);
        let directory = typecrate_harness::package_root::repo_root()
            .join("Temp")
            .join("typecrate-discovery")
            .join(format!("{}-{sequence}-{name}", std::process::id()));

        let _ = std::fs::remove_dir_all(&directory);
        std::fs::create_dir_all(&directory).expect("a fixture directory is creatable");
        directory
    }

    fn with_tools(directory: PathBuf, tools: Arc<ToolRegistry>) -> Self {
        let settings = HarnessRuntimeSettings {
            base_url: "http://discovery.invalid/v1".to_owned(),
            api_key: String::new(),
            model: "discovery/model".to_owned(),
        };
        let store = Store::open(
            StoreConfig::at(&directory),
            settings.clone(),
            Arc::new(AgentCatalogue::builtin()),
            Arc::clone(&tools) as Arc<dyn typecrate_harness::ports::ToolRuntime>,
            Arc::new(NoTurns) as Arc<dyn TurnExecutor>,
            TurnProjectorFactory::new(),
            Arc::new(HarnessRegistry::shipped(&settings, Vec::new())),
            Arc::new(EventHub::new()),
            Some(Arc::new(StoreTaskHost::new())),
        );

        Self {
            directory,
            store,
            tools,
        }
    }

    /// Reopens the SAME root, which is this crate's restart (`Store::open`).
    fn reopen(&self) -> Store {
        self.reopen_with_fetch(true)
    }

    /// Reopens the same root with a DIFFERENT deployment tool configuration. The persisted
    /// `HarnessDescriptorRecord.core_tools` is the frozen statement a restored session reads
    /// (T21-C9), so a provider/config change after creation must not move its rows.
    fn reopen_with_fetch(&self, fetch_enabled: bool) -> Store {
        let settings = HarnessRuntimeSettings {
            base_url: "http://discovery.invalid/v1".to_owned(),
            api_key: String::new(),
            model: "discovery/model".to_owned(),
        };
        let tools = ToolRegistry::with_options(Options {
            web_keys: WebKeys::default(),
            fetch_enabled,
            downloads_root: None,
            tool_settings: ToolSettings::at(self.directory.clone()),
            browser: None,
            canvas: None,
        });

        Store::open(
            StoreConfig::at(&self.directory),
            settings.clone(),
            Arc::new(AgentCatalogue::builtin()),
            Arc::clone(&tools) as Arc<dyn typecrate_harness::ports::ToolRuntime>,
            Arc::new(NoTurns) as Arc<dyn TurnExecutor>,
            TurnProjectorFactory::new(),
            Arc::new(HarnessRegistry::shipped(&settings, Vec::new())),
            Arc::new(EventHub::new()),
            Some(Arc::new(StoreTaskHost::new())),
        )
    }

    async fn session(&self) -> String {
        let response = self
            .store
            .create_session(&CreateSessionRequest {
                harness: "instruct".to_owned(),
                title: Some("discovery".to_owned()),
                settings: None,
            })
            .await
            .expect("a shipped preset creates a session");

        response["session"]["id"]
            .as_str()
            .expect("the created session names its id")
            .to_owned()
    }

    /// One `toolRequest` round through the session's own port - the exact body the tool executes.
    fn request(&self, id: &str, parameters: Value) -> Value {
        // The port is built under the guard and then RUN after it is released: `request` itself
        // takes the store lock, so holding it here would deadlock (the store mutex is not
        // reentrant). This is the same contract the real call path keeps (`store/tools.rs::tool_ctx`
        // builds the seam; the adapter executes it after the route's guard is dropped).
        let port = {
            let inner = self.store.lock();
            let state = inner.session(id).expect("the fixture session");

            self.store.session_discovery(state)
        };

        port.request(&parameters).expect("discovery answers")
    }

    /// The names one discovered set declares, in catalogue order.
    fn declarations(&self, id: &str) -> Vec<String> {
        let inner = self.store.lock();
        let state = inner.session(id).expect("the fixture session");

        self.store
            .declarations_for(state)
            .into_iter()
            .map(|declaration| declaration.name)
            .collect()
    }

    /// One toolbox row's `(declared, enabled, origin, protected)` quartet.
    fn row(&self, id: &str, name: &str) -> (bool, bool, SessionToolOrigin, bool) {
        let inner = self.store.lock();
        let state = inner.session(id).expect("the fixture session");
        let (rows, _) = self
            .store
            .session_tool_rows(state, &Default::default(), u64::MAX, 0);
        let row = rows
            .into_iter()
            .find(|row| row.tool.name == name)
            .unwrap_or_else(|| panic!("no row named {name}"));

        (row.declared, row.enabled, row.origin, row.r#protected)
    }

    /// One MODEL call through the real runtime with the session's live discovery state attached.
    async fn model_call(&self, id: &str, name: &str, arguments: Value) -> ToolExecOutcome {
        let ctx = {
            let inner = self.store.lock();
            let state = inner.session(id).expect("the fixture session");
            let mut ctx = self.store.tool_ctx(state, name, arguments, "call-model");
            ctx.origin = ToolCallOrigin::Model;
            ctx.discovery = Some(self.store.session_discovery(state));

            ctx
        };

        self.tools.execute(ctx).await
    }

    /// One OPERATOR call: the REST/manual door, which bypasses the model gates by design.
    async fn manual_call(&self, id: &str, name: &str, arguments: Value) -> ToolExecOutcome {
        let ctx = {
            let inner = self.store.lock();
            let state = inner.session(id).expect("the fixture session");

            self.store.tool_ctx(state, name, arguments, "call-manual")
        };

        self.tools.execute(ctx).await
    }

    fn switch(&self, id: &str, name: &str, enabled: bool) -> Value {
        let mut inner = self.store.lock();
        let state = inner.session_mut(id).expect("the fixture session");
        let receipt =
            Store::set_session_tool_enabled(state, &self.store, name, enabled).expect("the switch");
        let mut outcome = typecrate_harness::store::CommitOutcome::default();
        outcome
            .bumps
            .push(("session_tools".to_owned(), Some(id.to_owned())));
        self.store
            .commit(&inner, id, &mut outcome)
            .expect("the toolbox commits");

        serde_json::to_value(receipt).expect("a receipt")
    }

    /// Registers one created tool through the same store kernel the REST/POST and model paths use.
    /// The live mutation is returned; a caller that needs the document calls [`Fixture::save`].
    fn register(&self, id: &str, name: &str, visibility: Option<ToolVisibility>) -> Value {
        let request = CreateSessionToolRequest {
            name: name.to_owned(),
            description: format!("{name} fixture tool."),
            tags: vec!["fixture".to_owned()],
            parameters: Some(json!({"type": "object"})),
            source: Some("export const tool = 1;".to_owned()),
            module_text: None,
            source_path: None,
            dependencies: None,
            visibility,
            replace: None,
        };
        let mut inner = self.store.lock();
        let state = inner.session_mut(id).expect("the fixture session");

        Store::create_session_tool(state, &self.store, &request, None)
            .map(|receipt| serde_json::to_value(receipt).expect("a receipt"))
            .expect("the create registers")
    }

    /// One ordinary document save (`Store::save`): the exact commit a session mutation performs,
    /// without a counter bump. T18-F1's durability tests need it because a save - not a PATCH - was
    /// the writer that used to erase `toolSettings`.
    fn save(&self) {
        let inner = self.store.lock();

        self.store.save(&inner).expect("the document saves");
    }

    /// The live created revision's persisted `enabled` mirror.
    fn created_enabled(&self, id: &str, name: &str) -> bool {
        let inner = self.store.lock();

        inner
            .session(id)
            .expect("the fixture session")
            .created_tools
            .get(name)
            .expect("the created revision")
            .enabled
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

/// The twenty-two names a keyless deployment can switch at birth, in registration order:
/// `SEEDED_NAMES` minus the catalogued-only runtime rows and the core/slotless ones. W6/T14
/// added `agentManage` and `agentResult` (the ledger doors left `MISSING_CAPABILITY`, so the
/// full-toolbox seed — every LIVE searchable registration — now names them).
// The seeded searchable set in catalogue order. W7b/T16 appended `threadFork` (the branch
// runtime landed — the row left `MISSING_CAPABILITY`), so the seed was 17 rows; W9a/T19 added
// `records`, `profiles`, `chapters` and `locations` (the record engine landed — all four
// searchable rows left `MISSING_CAPABILITY`), so the seed was 21; W10/T21 added `knowledge`
// (the article base landed — the row left `MISSING_CAPABILITY`), so the seed is 22 now.
// (`tasks` stays out: its row is CORE-visibility, and the seed is the SEARCHABLE rows.)
const SEED: [&str; 22] = [
    "toolList",
    "toolManage",
    "records",
    "profiles",
    "chapters",
    "locations",
    "knowledge",
    "agentManage",
    "agentResult",
    "threadFork",
    "actionRequest",
    "sleep",
    "syntax",
    "files",
    "shell",
    "gitDiff",
    "download",
    "timeNow",
    "textCount",
    "diceRoll",
    "noteSearch",
    "textSummarize",
];

/// The same full-toolbox seed under the controlled no-environment posture: the six browser and
/// three canvas rows join the supplied-posture list, for 31 rows below the 32-row cap.
const DEFAULT_SEED: [&str; 31] = [
    "toolList",
    "toolManage",
    "records",
    "profiles",
    "chapters",
    "locations",
    "knowledge",
    "agentManage",
    "agentResult",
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
    "files",
    "shell",
    "gitDiff",
    "download",
    "timeNow",
    "textCount",
    "diceRoll",
    "noteSearch",
    "textSummarize",
];

/// The CORE declarations this synthetic browser/canvas no-options session has: the core preset pair,
/// the core file tools, and both environment rows that remain registered (`search` without a key,
/// `fetch` when enabled).
const CORE: [&str; 9] = [
    "toolRequest",
    "tasks",
    "search",
    "fetch",
    "read",
    "write",
    "edit",
    "glob",
    "grep",
];

#[tokio::test]
async fn a_new_session_seeds_every_executable_searchable_row_in_registration_order() {
    let fixture = Fixture::new("seed");
    let id = fixture.session().await;

    let discovered = {
        let inner = fixture.store.lock();
        let state = inner.session(&id).expect("the session");

        state.discovered_tools.clone()
    };

    assert_eq!(discovered, SEED, "the server posture is `enableAllTools`");

    // Declarations are the CORE view plus the seeded set, and the catalogue's unsupported rows are
    // never declared (`MISSING_CAPABILITY`).
    let declarations = fixture.declarations(&id);

    // W7/T15: `delegate` LEFT the catalogued-only list — the nested-run runtime landed, and this
    // session's roster (`instruct` at Rank A, the other real roles at Rank B) DECLARES delegation,
    // so the core view now carries the door alongside the frozen definition's core names.
    // W8/T17: `threadList` and `threadRead` LEFT the catalogued-only list too (the thread-record
    // vocabulary landed), and the thread trio's read doors ride the core declaration rule — the
    // core view grows by those two. W8b/T18: `threadSend` and `threadDelete` joined them (the
    // write runtime landed), so the core view grows by two more — the seed itself is the
    // SEARCHABLE rows and neither write door is searchable, so `SEED` is untouched.
    assert_eq!(declarations.len(), CORE.len() + SEED.len() + 1 + 2 + 2);
    for name in CORE.iter().chain(SEED.iter()) {
        assert!(declarations.iter().any(|row| row == name), "{name}");
    }
    assert!(declarations.iter().any(|row| row == "delegate"));

    // A seeded row is `discovered`; a core row is `catalogue` (declared, no slot); a
    // catalogued-only row is neither enabled nor declared.
    assert_eq!(
        fixture.row(&id, "shell"),
        (false, true, SessionToolOrigin::Discovered, false)
    );
    assert_eq!(
        fixture.row(&id, "read"),
        (true, true, SessionToolOrigin::Catalogue, true)
    );
    assert_eq!(
        fixture.row(&id, "records"),
        // W9a/T19: `records` LEFT `MISSING_CAPABILITY` (the record engine landed), so its row is
        // a SEEDED searchable row now — the same quartet `shell` carries.
        (false, true, SessionToolOrigin::Discovered, false)
    );
    // W5b-ii + R4/T10: `toolCancel` IS registered now (the scheduler landed), so the session toolbox
    // carries its row — a pending-only control with no standing DECLARATION grant: declared false
    // (not the frozen definition's), ENABLED (the pending-only EXCEPTION in `session_tool_rows`:
    // the enabled set cannot state this row — pending-only provenance keeps it out of the frozen
    // `coreTools` and the seed — but a registered slotless control is on unless this conversation
    // switched it off, `api-reads.ts:1337`), origin catalogue, and PROTECTED (the live
    // registration's visibility is core, the kernel's own `remove` rule). The declaration WINDOW
    // (board non-empty) is the only thing that ever OFFERS it to a model, and that window is
    // pinned in `tests/tool_cancel_sleep.rs`.
    let rows: Vec<String> = {
        let inner = fixture.store.lock();
        let state = inner.session(&id).expect("the session");

        fixture
            .store
            .session_tool_rows(state, &Default::default(), u64::MAX, 0)
            .0
            .into_iter()
            .map(|row| row.tool.name)
            .collect()
    };
    assert!(
        rows.iter().any(|name| name == "toolCancel"),
        "the registered control has a session toolbox row: {rows:?}"
    );
    assert_eq!(
        fixture.row(&id, "toolCancel"),
        (false, true, SessionToolOrigin::Catalogue, true)
    );
}

#[tokio::test]
async fn the_default_environment_seeds_all_browser_and_canvas_rows() {
    let fixture = Fixture::new_default("default-seed");
    let id = fixture.session().await;
    let discovered = {
        let inner = fixture.store.lock();
        let state = inner.session(&id).expect("the session");

        state.discovered_tools.clone()
    };

    assert_eq!(discovered, DEFAULT_SEED);
    assert_eq!(discovered.len(), 31);
}

#[tokio::test]
async fn discovery_answers_the_union_by_strongest_criterion_and_reports_already_available() {
    let fixture = Fixture::new("union");
    let id = fixture.session().await;

    let named = fixture.request(&id, json!({ "names": ["shell", "files"] }));

    assert_eq!(
        named,
        json!({
            "enabled": ["shell", "files"],
            "tools": [
                {
                    "name": "shell",
                    "description": typecrate_harness::tools::catalogue::find("shell").expect("a row").description,
                    "tags": typecrate_harness::tools::catalogue::find("shell").expect("a row").tags,
                },
                {
                    "name": "files",
                    "description": typecrate_harness::tools::catalogue::find("files").expect("a row").description,
                    "tags": typecrate_harness::tools::catalogue::find("files").expect("a row").tags,
                }
            ],
            "matched": 2,
            "omitted": 0,
        }),
        "exact names keep the caller's order and are re-enabled idempotently"
    );

    // The seeded set reorders to the newest selection FIRST, then the retained rows.
    let discovered = {
        let inner = fixture.store.lock();
        inner
            .session(&id)
            .expect("the session")
            .discovered_tools
            .clone()
    };
    assert_eq!(discovered[..2], ["shell", "files"]);

    // A core name is reported, never selected or enabled; it spends no cap slot.
    let core = fixture.request(&id, json!({ "names": ["read"] }));

    assert_eq!(
        core["alreadyAvailable"],
        json!([{
            "name": "read",
            "description": typecrate_harness::tools::catalogue::find("read").expect("a row").description,
            "tags": typecrate_harness::tools::catalogue::find("read").expect("a row").tags,
        }])
    );
    assert_eq!(core["enabled"], json!([]));
    assert_eq!(core["tools"], json!([]));
    assert_eq!(core["matched"], json!(0));
    assert!(core["availableTags"].is_array());

    // A regex selects by wire name; the seeded rows stay enabled, so this is an order change only.
    let regex = fixture.request(&id, json!({ "regex": "^tool(List|Manage)$" }));

    assert_eq!(regex["matched"], json!(2));
    assert_eq!(regex["enabled"], json!(["toolList", "toolManage"]));
    assert_eq!(regex["omitted"], json!(0));

    // W7/T15: `delegate` is a CORE-visibility row this build EXECUTES now (the nested-run runtime
    // landed), and this session's roster declares delegation — so the exact-name probe answers it
    // under `alreadyAvailable` (no cap slot, no unmatched name) exactly like the other core rows.
    let delegate = fixture.request(&id, json!({ "names": ["delegate"] }));

    assert_eq!(delegate["matched"], json!(0));
    assert!(
        delegate.get("unmatchedNames").is_none(),
        "a declared core name is never unmatched: {delegate}"
    );

    let already = delegate["alreadyAvailable"]
        .as_array()
        .expect("the core declaration is already available");
    assert_eq!(already.len(), 1);
    assert_eq!(already[0]["name"], json!("delegate"));
    assert!(delegate["availableTags"].is_array());
}

#[tokio::test]
async fn discovery_rows_carry_the_host_caveat_but_the_catalogue_stays_canonical() {
    let fixture = Fixture::new("caveat");
    let id = fixture.session().await;

    let entry = typecrate_harness::tools::catalogue::find("toolManage").expect("a catalogue row");
    let caveat = typecrate_harness::tools::host_caveat("toolManage").expect("a caveat");

    // The MODEL-VISIBLE discovery row carries the host's availability sentence (T15-F5), while the
    // catalogue entry stays the exact TypeScript mirror.
    let answer = fixture.request(&id, json!({ "names": ["toolManage"] }));

    assert_eq!(
        answer["tools"][0]["description"],
        json!(format!("{}\n\n{caveat}", entry.description))
    );
    assert!(!entry.description.contains("Host availability:"));
}

#[tokio::test]
async fn discovery_reports_unmatched_tags_names_and_the_vocabulary_on_a_miss() {
    let fixture = Fixture::new("miss");
    let id = fixture.session().await;

    let miss = fixture.request(
        &id,
        json!({ "names": ["noSuchTool"], "tags": ["no-such-tag"] }),
    );

    assert_eq!(miss["enabled"], json!([]));
    assert_eq!(miss["tools"], json!([]));
    assert_eq!(miss["matched"], json!(0));
    assert_eq!(miss["omitted"], json!(0));
    assert_eq!(miss["unmatchedNames"], json!(["noSuchTool"]));
    assert_eq!(miss["unmatchedTags"], json!(["no-such-tag"]));
    assert!(
        miss["availableTags"]
            .as_array()
            .expect("the vocabulary")
            .contains(&json!("files")),
        "the retry vocabulary names the searchable capabilities"
    );
    assert!(
        !miss["availableTags"]
            .as_array()
            .expect("the vocabulary")
            .contains(&json!("discovery")),
        "a core-only tag is not offered by a catalogue that cannot enable it"
    );

    // An empty query is the vocabulary answer, byte-compatible with the reference's shape.
    let empty = fixture.request(&id, json!({}));

    assert_eq!(empty["enabled"], json!([]));
    assert_eq!(empty["tools"], json!([]));
    assert_eq!(empty["matched"], json!(0));
    assert_eq!(empty["omitted"], json!(0));
    assert!(
        empty["availableTags"]
            .as_array()
            .is_some_and(|tags| !tags.is_empty())
    );
    assert!(empty.get("unmatchedTags").is_none());
    assert!(empty.get("unmatchedNames").is_none());
}

#[tokio::test]
async fn the_capped_set_keeps_newest_first_and_evicts_the_oldest_at_the_bound() {
    let fixture = Fixture::new("cap");
    let id = fixture.session().await;

    // Fill the remaining nineteen slots with created tools, then cross the bound with one more.
    for index in 0..20 {
        let request = typecrate_harness::contract::CreateSessionToolRequest {
            name: format!("toolCap{index:02}"),
            description: format!("Cap fixture {index}."),
            tags: vec!["cap".to_owned()],
            parameters: None,
            source: Some("export const tool = 1;".to_owned()),
            module_text: None,
            source_path: None,
            dependencies: None,
            visibility: None,
            replace: None,
        };

        let mut inner = fixture.store.lock();
        let state = inner.session_mut(&id).expect("the session");

        Store::create_session_tool(state, &fixture.store, &request, None).expect("a create");
    }

    let full = {
        let inner = fixture.store.lock();
        inner
            .session(&id)
            .expect("the session")
            .discovered_tools
            .clone()
    };

    assert_eq!(full.len(), discovery::MAX_ENABLED_TOOLS);
    assert_eq!(full[0], "toolCap19", "creation is newest-first");
    assert_eq!(
        full[discovery::MAX_ENABLED_TOOLS - 1],
        "sleep",
        "the twentieth create evicted the ten oldest SEEDED rows - W6/T14 put `agentManage` and \
         `agentResult` into the seed, W7b/T16 put `threadFork` there, W9a/T19 put `records`, \
         `profiles`, `chapters` and `locations` there and W10/T21 put `knowledge` there, so the \
         bound now drops one more row than W9a's pin did"
    );
    assert!(!full.contains(&"textSummarize".to_owned()));

    // Asking for the evicted name takes the newest slot and evicts the current tail.
    let evicted = full.last().cloned().expect("the tail");
    let reordered = fixture.request(&id, json!({ "names": ["textSummarize"] }));

    assert_eq!(reordered["enabled"], json!(["textSummarize"]));
    assert_eq!(reordered["matched"], json!(1));
    assert_eq!(reordered["omitted"], json!(0));
    assert_eq!(reordered["evicted"], json!([evicted]));

    let after = {
        let inner = fixture.store.lock();
        inner
            .session(&id)
            .expect("the session")
            .discovered_tools
            .clone()
    };

    assert_eq!(after.len(), discovery::MAX_ENABLED_TOOLS);
    assert_eq!(after[0], "textSummarize");
    assert!(!after.contains(&evicted));
}

#[tokio::test]
async fn a_runs_tool_ledger_re_reads_the_session_on_every_call() {
    let fixture = Fixture::new("live-ledger");
    let id = fixture.session().await;

    // The handle a run carries is LIVE, not a turn-start copy: construction happens under the
    // fixture's guard, then every call below re-reads the session (T15-F1/F2, T16-F8).
    let ledger = {
        let inner = fixture.store.lock();
        let state = inner.session(&id).expect("the session");

        fixture.store.tool_ledger(state)
    };

    let first = ledger.snapshot();
    let first_declarations: Vec<String> = ledger
        .declarations()
        .into_iter()
        .map(|decl| decl.name)
        .collect();

    assert!(first.created.is_empty());
    assert!(first.policy.enabled.contains(&"shell".to_owned()));
    assert!(first.policy.withheld.is_empty());
    assert!(first_declarations.contains(&"shell".to_owned()));
    // W7/T15: the delegating roster declares the door (the live projection carries its enum).
    assert!(first_declarations.contains(&"delegate".to_owned()));

    // An OPERATOR switch lands while the run is live: the next read must see it, and the snapshot
    // already taken must stay a copy of the state it described. A CORE name takes the same switch.
    fixture.switch(&id, "shell", false);
    fixture.switch(&id, "read", false);

    let second = ledger.snapshot();

    assert_eq!(
        second.policy.withheld,
        vec!["read".to_owned(), "shell".to_owned()]
    );
    assert!(!second.policy.enabled.contains(&"shell".to_owned()));
    assert!(
        !ledger
            .declarations()
            .iter()
            .any(|decl| decl.name == "shell"),
        "the next provider request must not offer a switched-off name"
    );
    assert!(
        !ledger.declarations().iter().any(|decl| decl.name == "read"),
        "a withheld CORE declaration is not offered either"
    );

    // The management read answers from that same snapshot: the core row is `enabled: false` at the
    // call, and the earlier snapshot is still a copy rather than a view that mutated underneath it.
    let read_details = typecrate_harness::tools::manage::tool_manage(
        &json!({ "operation": "details", "name": "read" }),
        &second.policy,
        &second.created,
        fixture.tools.options(),
    )
    .expect("a details row");

    assert_eq!(read_details["enabled"], json!(false));
    assert!(
        first.policy.enabled.contains(&"shell".to_owned()) && first.policy.withheld.is_empty(),
        "a snapshot is a copy, not a view that mutates underneath its call"
    );

    // An OPERATOR create: `toolList`/`toolManage` describe the new registration on the very next
    // call, and the declaration set includes it.
    {
        let mut inner = fixture.store.lock();
        let state = inner.session_mut(&id).expect("the session");

        Store::create_session_tool(
            state,
            &fixture.store,
            &typecrate_harness::contract::CreateSessionToolRequest {
                name: "toolLive".to_owned(),
                description: "Live fixture.".to_owned(),
                tags: vec!["fixture".to_owned()],
                parameters: None,
                source: Some("export const tool = 1;".to_owned()),
                module_text: None,
                source_path: None,
                dependencies: None,
                visibility: None,
                replace: None,
            },
            None,
        )
        .expect("a create");
    }

    let third = ledger.snapshot();

    assert_eq!(third.created.len(), 1);
    assert_eq!(third.created[0].name, "toolLive");
    assert_eq!(third.created[0].description, "Live fixture.");
    assert!(third.created[0].enabled);
    assert!(
        ledger
            .declarations()
            .iter()
            .any(|decl| decl.name == "toolLive"),
        "a tool created while the run is live is offered on the next request"
    );

    // An OPERATOR update changes the metadata a `toolManage details` row reports.
    {
        let mut inner = fixture.store.lock();
        let state = inner.session_mut(&id).expect("the session");

        Store::update_session_tool(
            state,
            &fixture.store,
            "toolLive",
            &typecrate_harness::contract::UpdateSessionToolRequest {
                description: Some("Updated fixture.".to_owned()),
                ..Default::default()
            },
        )
        .expect("an update");
    }

    let fourth = ledger.snapshot();

    assert_eq!(fourth.created.len(), 1);
    assert_eq!(fourth.created[0].description, "Updated fixture.");
}

#[tokio::test]
async fn a_repeated_discovery_answer_is_idempotent() {
    let fixture = Fixture::new("repeat");
    let id = fixture.session().await;

    let first = fixture.request(&id, json!({ "tags": ["files", "list"] }));
    let second = fixture.request(&id, json!({ "tags": ["files", "list"] }));

    assert_eq!(first, second);
    assert_eq!(first["evicted"], Value::Null, "no row was displaced");
}

#[tokio::test]
async fn a_withheld_name_leaves_discovery_declarations_and_the_launch_gate() {
    let fixture = Fixture::new("withheld");
    let id = fixture.session().await;

    // A SEARCHABLE row: the switch removes its slot and records the decision.
    let disabled = fixture.switch(&id, "shell", false);

    assert_eq!(disabled["created"], json!(false));
    assert_eq!(disabled["replaced"], json!(false));

    let discovered: Vec<String> = {
        let inner = fixture.store.lock();
        inner
            .session(&id)
            .expect("the session")
            .discovered_tools
            .clone()
    };
    assert!(!discovered.contains(&"shell".to_owned()));
    assert!(
        !fixture.declarations(&id).contains(&"shell".to_owned()),
        "the model no longer sees it"
    );
    assert_eq!(
        fixture.row(&id, "shell"),
        (false, false, SessionToolOrigin::Catalogue, false)
    );

    // Discovery cannot find or re-enable a withheld name, by any selector.
    let named = fixture.request(&id, json!({ "names": ["shell"] }));

    assert_eq!(named["matched"], json!(0));
    assert_eq!(named["unmatchedNames"], json!(["shell"]));
    assert!(named.get("forbidden").is_none(), "a switch is not a denial");

    // A MODEL call answers the conversation sentence; the operator door still runs it.
    let refused = fixture
        .model_call(&id, "shell", json!({ "command": "printf hi" }))
        .await;

    assert!(!refused.ok);
    assert_eq!(refused.duration_ms, 0);
    assert_eq!(
        refused.content,
        "Tool \"shell\" is switched off for this conversation by its user. Calling toolRequest will not find it and asking again will not change this answer."
    );

    let manual = fixture
        .manual_call(&id, "shell", json!({ "command": "printf hi" }))
        .await;

    assert!(manual.ok, "{}", manual.content);

    // A CORE row takes the same switch, with no cap slot and no protection. T18-F5: `declared` is
    // the FROZEN definition's core membership (`api-reads.ts:1311`), not `declared()`'s current
    // offer, so it stays true under the conversation switch; the switch is the separate
    // `enabled: false` fact. The reference's rule is `declared: coreTools.has(name)`.
    fixture.switch(&id, "read", false);
    assert!(
        !fixture.declarations(&id).contains(&"read".to_owned()),
        "a withheld core declaration is not offered"
    );
    assert_eq!(
        fixture.row(&id, "read"),
        (true, false, SessionToolOrigin::Catalogue, true)
    );
    assert_eq!(
        fixture
            .model_call(&id, "read", json!({ "filePath": "nope" }))
            .await
            .content,
        "Tool \"read\" is switched off for this conversation by its user. Calling toolRequest will not find it and asking again will not change this answer."
    );

    // Re-enabling restores the declaration and the slot, and the receipt is idempotent.
    fixture.switch(&id, "read", true);
    fixture.switch(&id, "shell", true);
    assert!(fixture.declarations(&id).contains(&"read".to_owned()));
    assert_eq!(
        fixture.row(&id, "shell"),
        (false, true, SessionToolOrigin::Discovered, false)
    );
    let repeat = fixture.switch(&id, "shell", true);

    assert_eq!(repeat["created"], json!(false));
    assert_eq!(repeat["replaced"], json!(false));
}

#[tokio::test]
async fn a_deployment_deny_forbids_discovery_and_gates_the_model_but_not_the_operator() {
    let fixture = Fixture::new("deny");
    let denied =
        typecrate_harness::tools::settings::set_enabled(&fixture.directory, "shell", false).1;

    assert_eq!(denied, 1);

    let id = fixture.session().await;

    // The seed skips the deny BEFORE the pass, so the name spends no slot and the row is off.
    let discovered = {
        let inner = fixture.store.lock();
        inner
            .session(&id)
            .expect("the session")
            .discovered_tools
            .clone()
    };
    assert!(!discovered.contains(&"shell".to_owned()));
    assert_eq!(
        fixture.row(&id, "shell"),
        (false, false, SessionToolOrigin::Catalogue, false)
    );

    // Discovery answers the operator sentence, with the loop-breaker clause and an empty allowlist.
    let forbidden = fixture.request(&id, json!({ "names": ["shell"] }));

    assert_eq!(
        forbidden,
        json!({
            "enabled": [],
            "tools": [],
            "matched": 1,
            "omitted": 0,
            "forbidden": [{
                "name": "shell",
                "reason": "Tool \"shell\" is disabled on this server by the operator. Requesting it again will not change this answer — adapt to the available tools or report the limitation.",
                "allowed": [],
            }],
        })
    );

    // A model that guesses it reads the launch-gate sentence; the operator door still runs it.
    let refused = fixture
        .model_call(&id, "shell", json!({ "command": "printf hi" }))
        .await;

    assert!(!refused.ok);
    assert_eq!(
        refused.content,
        "Tool \"shell\" is disabled on this server by the operator."
    );

    let manual = fixture
        .manual_call(&id, "shell", json!({ "command": "printf hi" }))
        .await;

    assert!(manual.ok, "the reference exempts manual execution");

    // The SESSION lift is accepted (its own membership), yet the deny keeps winning for the model.
    fixture.switch(&id, "shell", true);
    assert!(fixture.row(&id, "shell").1);
    assert_eq!(
        fixture
            .model_call(&id, "shell", json!({ "command": "printf hi" }))
            .await
            .content,
        "Tool \"shell\" is disabled on this server by the operator."
    );

    // Re-enabling the deployment restores the model's view with no rebuild.
    let _ = typecrate_harness::tools::settings::set_enabled(&fixture.directory, "shell", true);
    assert!(
        fixture
            .model_call(&id, "shell", json!({ "command": "printf hi" }))
            .await
            .ok
    );
}

#[tokio::test]
async fn reset_forgets_the_conversation_switch_and_reseeds_the_toolbox() {
    let fixture = Fixture::new("reset");
    let id = fixture.session().await;

    fixture.switch(&id, "shell", false);

    let reset = fixture
        .store
        .reset_session(&id)
        .await
        .expect("an idle session resets");
    assert_eq!(reset["reset"], json!(true));

    let (discovered, withheld) = {
        let inner = fixture.store.lock();
        let state = inner.session(&id).expect("the session");

        (state.discovered_tools.clone(), state.disabled_tools.clone())
    };

    assert_eq!(discovered, SEED);
    assert!(withheld.is_empty());
    assert_eq!(
        fixture.row(&id, "shell"),
        (false, true, SessionToolOrigin::Discovered, false)
    );
}

#[tokio::test]
async fn a_restart_restores_the_capped_set_and_prunes_what_no_longer_resolves() {
    let fixture = Fixture::new("restore");
    let id = fixture.session().await;

    // A switch and a discovery order are both conversation state, so both must survive a restart.
    fixture.switch(&id, "shell", false);
    let front = fixture.request(&id, json!({ "names": ["timeNow"] }));

    assert_eq!(front["enabled"], json!(["timeNow"]));

    // Hand-edit the document the way an older/merged file could: a CORE name, a vanished name and a
    // withheld name all sit in the persisted `enabled` list, beyond the current bound's tail.
    let mut document = persistence::read_harness_database(&fixture.directory)
        .expect("the document reads")
        .expect("one session is on disk");
    {
        let session = document
            .sessions
            .iter_mut()
            .find(|session| session.id == id)
            .expect("the fixture session");
        session.core["discovery"]["enabled"] = json!(["read", "goneTool", "shell", "timeNow"]);
        session.core["discovery"]["withheld"] = json!(["shell"]);
    }
    persistence::write_harness_database(&fixture.directory, &document, &Store::write_owner())
        .expect("the edited document writes");

    let reopened = fixture.reopen();

    let (discovered, withheld) = {
        let inner = reopened.lock();
        let state = inner.session(&id).expect("the restored session");

        (state.discovered_tools.clone(), state.disabled_tools.clone())
    };

    assert_eq!(
        discovered,
        {
            // R3 (2026-12-20): the pruned survivor keeps its leading slot, and the restore's
            // auto-seed UNION appends every live seeded name the record never mentioned - the seed
            // in registration order minus the withheld `shell` and the already-named `timeNow`.
            let mut expected: Vec<String> = vec!["timeNow".to_owned()];
            expected.extend(
                SEED.iter()
                    .filter(|name| **name != "timeNow" && **name != "shell")
                    .map(|name| (*name).to_owned()),
            );
            expected
        },
        "core, vanished and withheld names lose their slots; the survivor keeps its order and the \
         union seed appends the rest"
    );
    assert!(withheld.contains("shell"));
    let declared: Vec<String> = {
        let inner = reopened.lock();
        let state = inner.session(&id).expect("the restored session");

        reopened
            .declarations_for(state)
            .into_iter()
            .map(|declaration| declaration.name)
            .collect()
    };
    assert!(
        declared.iter().any(|name| name == "timeNow"),
        "the surviving slot is a searchable name and is declared: {declared:?}"
    );
}

/// R3 (2026-12-20) AC2: the persisted capped set is a SNAPSHOT of what was enabled when the
/// document was written, so a session restored from a record that never named a live tool must
/// still come back with it ENABLED. Restore re-runs the create/reset seed as a UNION: the
/// persisted enabled order keeps its leading slots and every newly seeded name is appended after
/// it, in registration order, trimmed from the end at the cap.
#[tokio::test]
async fn a_restore_seeds_live_tools_the_persisted_record_never_named() {
    let fixture = Fixture::new("restore-autoseed");
    let id = fixture.session().await;

    // Hand-edit the document the way an OLD snapshot reads: the record names two tools and nothing
    // else the live registry now serves, and no name is withheld.
    let mut document = persistence::read_harness_database(&fixture.directory)
        .expect("the document reads")
        .expect("one session is on disk");
    {
        let session = document
            .sessions
            .iter_mut()
            .find(|session| session.id == id)
            .expect("the fixture session");
        session.core["discovery"]["enabled"] = json!(["timeNow", "textCount"]);
    }
    persistence::write_harness_database(&fixture.directory, &document, &Store::write_owner())
        .expect("the edited document writes");

    let reopened = fixture.reopen();
    let (discovered, tools) = {
        let inner = reopened.lock();
        let state = inner.session(&id).expect("the restored session");

        (state.discovered_tools.clone(), reopened.tools_for(state))
    };

    // The persisted order survives first; the seed's registration order is appended minus the two
    // the record already named.
    let mut expected: Vec<String> = vec!["timeNow".to_owned(), "textCount".to_owned()];
    expected.extend(
        SEED.iter()
            .filter(|name| **name != "timeNow" && **name != "textCount")
            .map(|name| (*name).to_owned()),
    );
    assert_eq!(
        discovered, expected,
        "union order: persisted first, seeded appended"
    );

    // The newly seeded name is on the CALL AXIS, not merely catalogued: `shell` never appears in
    // the record, yet the restored session may call it and is offered its declaration.
    assert!(
        tools.contains(&"shell".to_owned()),
        "the union seed puts the unnamed live tool on the call axis: {tools:?}"
    );
    let declarations: Vec<String> = {
        let inner = reopened.lock();
        let state = inner.session(&id).expect("the restored session");

        reopened
            .declarations_for(state)
            .into_iter()
            .map(|declaration| declaration.name)
            .collect()
    };
    assert!(
        declarations.contains(&"shell".to_owned()),
        "the union seed declares the unnamed live tool: {declarations:?}"
    );
}

/// R3 (2026-12-20) AC3: the restore union seed grants ONLY live registrations - the withheld
/// conversation switch, the deployment deny list, the missing-capability rows and the unconfigured
/// environment row all stay out even when the persisted record names nothing at all.
#[tokio::test]
async fn a_restore_seed_honors_withheld_denied_absent_and_unconfigured_names() {
    let fixture = Fixture::new("restore-autoseed-gates");
    let id = fixture.session().await;

    // Withhold `shell` for the conversation and deny `timeNow` on the deployment, then persist an
    // EMPTY capped set so the union seed is the only grant on offer.
    fixture.switch(&id, "shell", false);
    let _ = typecrate_harness::tools::settings::set_enabled(&fixture.directory, "timeNow", false);
    fixture.save();

    let mut document = persistence::read_harness_database(&fixture.directory)
        .expect("the document reads")
        .expect("one session is on disk");
    {
        let session = document
            .sessions
            .iter_mut()
            .find(|session| session.id == id)
            .expect("the fixture session");
        session.core["discovery"]["enabled"] = json!([]);
    }
    persistence::write_harness_database(&fixture.directory, &document, &Store::write_owner())
        .expect("the edited document writes");

    let reopened = fixture.reopen();
    let (discovered, withheld) = {
        let inner = reopened.lock();
        let state = inner.session(&id).expect("the restored session");

        (state.discovered_tools.clone(), state.disabled_tools.clone())
    };

    assert!(
        withheld.contains("shell"),
        "the conversation switch survives the restore: {withheld:?}"
    );
    assert_eq!(
        discovered,
        SEED.iter()
            .filter(|name| **name != "shell" && **name != "timeNow")
            .map(|name| (*name).to_owned())
            .collect::<Vec<String>>(),
        "the seed skips the withheld and the denied names"
    );

    let declarations: Vec<String> = {
        let inner = reopened.lock();
        let state = inner.session(&id).expect("the restored session");

        reopened
            .declarations_for(state)
            .into_iter()
            .map(|declaration| declaration.name)
            .collect()
    };

    for gated in ["shell", "timeNow", "browser"] {
        assert!(
            !declarations.contains(&gated.to_owned()),
            "withheld, denied and explicitly unconfigured names stay undeclared: {declarations:?}"
        );
    }

    // The R2 re-sync's catalogued-only rows are ABSENT registrations: the seed never promises them,
    // whatever the record says. W10/T21 moved `knowledge` out of this list (the article base
    // landed — it is a SEEDED searchable row now).
    for absent in ["canvas", "screenshot", "browser"] {
        assert!(
            !discovered.contains(&absent.to_owned()),
            "{absent} is a missing-capability row and no seed may promise it: {discovered:?}"
        );
        assert!(
            !declarations.contains(&absent.to_owned()),
            "{absent} is never declared: {declarations:?}"
        );
    }
}

/// R3 (2026-12-20) cap edge: a persisted capped set already AT `MAX_ENABLED_TOOLS` keeps its
/// leading names, and the restore union's seed append is trimmed from the END - the seed names
/// the creates evicted (`textCount`/`diceRoll`/`noteSearch`/`textSummarize` since W6/T14 added
/// `agentManage`/`agentResult` to the seed) do NOT come back through the seed, so nothing new is
/// enabled.
#[tokio::test]
async fn a_restore_at_the_cap_trims_the_seeds_append_from_the_end() {
    let fixture = Fixture::new("restore-cap");
    let id = fixture.session().await;

    // Twenty creates push the bound past the seed's oldest rows: the persisted set is the twenty
    // created names newest-first plus the twelve seed names the five oldest no longer hold.
    for index in 0..20 {
        fixture.register(&id, &format!("toolCap{index:02}"), None);
    }
    fixture.save();

    let reopened = fixture.reopen();
    let discovered = {
        let inner = reopened.lock();
        let state = inner.session(&id).expect("the restored session");

        state.discovered_tools.clone()
    };

    let mut expected: Vec<String> = (0..20)
        .rev()
        .map(|index| format!("toolCap{index:02}"))
        .collect();
    expected.extend(
        SEED.iter()
            .filter(|name| {
                **name != "textSummarize"
                    && **name != "noteSearch"
                    && **name != "diceRoll"
                    && **name != "textCount"
                    // W7b/T16: the seed grew to 17 rows, so the END trim now also takes
                    // `timeNow` (20 creates + 12 seed names = the 32-slot cap exactly).
                    && **name != "timeNow"
                    // W9a/T19: the seed grew to 21 rows, so the END trim takes four more -
                    // `files`, `shell`, `gitDiff` and `download` (20 creates + the first
                    // twelve seed names = the 32-slot cap exactly).
                    && **name != "files"
                    && **name != "shell"
                    && **name != "gitDiff"
                    && **name != "download"
                    // W10/T21: the seed grew to 22 rows (`knowledge`), so the END trim takes
                    // one more - `syntax` (20 creates + the first twelve seed names = the
                    // 32-slot cap exactly).
                    && **name != "syntax"
            })
            .map(|name| (*name).to_owned()),
    );

    assert_eq!(
        discovered, expected,
        "a persisted list AT the cap keeps its leading 32; the union seed's appended name is \
         trimmed from the END, so nothing new is enabled"
    );
}

#[tokio::test]
async fn a_created_tool_takes_the_newest_slot_and_is_removed_with_its_switch() {
    let fixture = Fixture::new("created");
    let id = fixture.session().await;

    let request = typecrate_harness::contract::CreateSessionToolRequest {
        name: "toolWordCount".to_owned(),
        description: "Count words.".to_owned(),
        tags: vec!["quuxword".to_owned()],
        parameters: Some(json!({"type": "object"})),
        source: Some("export const tool = 1;".to_owned()),
        module_text: None,
        source_path: None,
        dependencies: None,
        visibility: None,
        replace: None,
    };

    {
        let mut inner = fixture.store.lock();
        let state = inner.session_mut(&id).expect("the session");

        Store::create_session_tool(state, &fixture.store, &request, None)
            .expect("the create registers");
    }

    let discovered = {
        let inner = fixture.store.lock();
        inner
            .session(&id)
            .expect("the session")
            .discovered_tools
            .clone()
    };
    assert_eq!(discovered[0], "toolWordCount");
    assert_eq!(
        fixture.row(&id, "toolWordCount"),
        (false, true, SessionToolOrigin::Created, false)
    );

    // Discovery finds it by tag and keeps it enabled.
    let found = fixture.request(&id, json!({ "tags": ["quuxword"] }));

    assert_eq!(found["enabled"], json!(["toolWordCount"]));

    // A model call reaches the explicit no-implementation refusal, not an "unknown tool" answer: the
    // revision is registered, this build simply cannot compile it (`src/store/tools.rs`).
    assert_eq!(
        fixture
            .model_call(&id, "toolWordCount", json!({}))
            .await
            .content,
        "This tool has no Rust implementation in this build."
    );

    // The switch hides it from the model with the same sentence a catalogue row uses.
    fixture.switch(&id, "toolWordCount", false);
    assert!(
        !fixture
            .declarations(&id)
            .contains(&"toolWordCount".to_owned()),
        "a disabled created tool is not declared"
    );
    assert_eq!(
        fixture
            .model_call(&id, "toolWordCount", json!({}))
            .await
            .content,
        "Tool \"toolWordCount\" is switched off for this conversation by its user. Calling toolRequest will not find it and asking again will not change this answer."
    );

    // DELETE ends the created revision, its slot and its switch.
    let removed = {
        let mut inner = fixture.store.lock();
        let state = inner.session_mut(&id).expect("the session");

        Store::delete_session_tool(state, &fixture.store, "toolWordCount").expect("the removal")
    };

    assert!(removed.removed_created);
    assert!(!removed.restored_inherited);
    let after = {
        let inner = fixture.store.lock();
        let state = inner.session(&id).expect("the session");

        (
            state.created_tools.contains_key("toolWordCount"),
            state.disabled_tools.contains("toolWordCount"),
            state.discovered_tools.contains(&"toolWordCount".to_owned()),
        )
    };
    assert_eq!(after, (false, false, false));
}

#[tokio::test]
async fn a_removed_catalogue_name_keeps_the_inherited_binding_refusal() {
    let fixture = Fixture::new("delete-catalogue");
    let id = fixture.session().await;

    // `syntax` is seeded and therefore `discovered`: the session may drop its membership.
    let removed = {
        let mut inner = fixture.store.lock();
        let state = inner.session_mut(&id).expect("the session");

        Store::delete_session_tool(state, &fixture.store, "syntax").expect("the removal")
    };

    assert!(!removed.removed_created);
    assert_eq!(
        fixture.row(&id, "syntax"),
        (false, false, SessionToolOrigin::Catalogue, false),
        "the static row survives; only the session's membership is gone"
    );

    // A repeat has no session-local registration left: the store's unknown-name answer.
    let repeat = {
        let mut inner = fixture.store.lock();
        let state = inner.session_mut(&id).expect("the session");

        Store::delete_session_tool(state, &fixture.store, "syntax").unwrap_err()
    };
    assert_eq!(repeat.status, 404);

    // A CORE registration is the unregister refusal, not the switch.
    let core = {
        let mut inner = fixture.store.lock();
        let state = inner.session_mut(&id).expect("the session");

        Store::delete_session_tool(state, &fixture.store, "toolRequest").unwrap_err()
    };
    assert_eq!(core.status, 409);
}

#[tokio::test]
async fn tool_request_without_a_session_is_the_session_required_refusal() {
    let fixture = Fixture::new("no-session");

    // A GLOBAL manual call carries no discovery seam (the route refuses the session-bound row first).
    let ctx = ToolExecCtx {
        run_options: None,
        agent: Default::default(),
        thread_id: String::new(),
        run_depth: 0,
        agent_runs: None,
        name: "toolRequest".to_owned(),
        arguments: json!({ "tags": ["files"] }),
        call_id: "call-global".to_owned(),
        session_id: None,
        cwd: std::env::current_dir().unwrap_or_default(),
        signal: tokio_util::sync::CancellationToken::new(),
        policy: Default::default(),
        origin: ToolCallOrigin::Manual,
        action_host: None,
        task_host: None,
        browser: None,
        ledger: None,
        discovery: None,
        delegation: None,
        run_scope: String::new(),
    };
    let outcome = fixture.tools.execute(ctx).await;

    assert!(!outcome.ok);
    assert_eq!(outcome.duration_ms, 0);
    assert_eq!(
        outcome.content,
        "toolRequest needs a session harness, and this call has none. Send the call through a session's tool route."
    );
}

// ---------------------------------------------------------------------------
// T18: discovery correction regressions
// ---------------------------------------------------------------------------

/// T18-F3: a replacement is a NEW revision of a registered name, never a reset of the conversation's
/// switch. `acceptTool` keeps `withheldTools` intact and only reconciles the capped set, so
/// re-registering a withheld name must leave it withheld, slotless and undeclared until the operator
/// switches it back on.
#[tokio::test]
async fn re_registering_a_withheld_created_tool_keeps_it_withheld() {
    let fixture = Fixture::new("replace-withheld");
    let id = fixture.session().await;

    let first = fixture.register(&id, "toolWordCount", None);

    assert_eq!(first["created"], json!(true));
    assert!(fixture.created_enabled(&id, "toolWordCount"));
    assert!(
        fixture
            .declarations(&id)
            .contains(&"toolWordCount".to_owned())
    );

    fixture.switch(&id, "toolWordCount", false);

    // The operator's decision, before the replacement.
    let withheld_before = {
        let inner = fixture.store.lock();
        let state = inner.session(&id).expect("the session");

        (
            state.disabled_tools.contains("toolWordCount"),
            state.discovered_tools.contains(&"toolWordCount".to_owned()),
        )
    };
    assert_eq!(withheld_before, (true, false));
    assert!(!fixture.created_enabled(&id, "toolWordCount"));

    // REPLACE the implementation. The receipt says replaced, not created.
    let replaced = fixture.register(&id, "toolWordCount", None);

    assert_eq!(replaced["created"], json!(false));
    assert_eq!(replaced["replaced"], json!(true));
    assert_eq!(replaced["previous_revision"], first["source_revision"]);

    let after = {
        let inner = fixture.store.lock();
        let state = inner.session(&id).expect("the session");

        (
            state.disabled_tools.contains("toolWordCount"),
            state.discovered_tools.contains(&"toolWordCount".to_owned()),
            state
                .created_tools
                .get("toolWordCount")
                .expect("the created revision")
                .enabled,
        )
    };
    assert_eq!(
        after,
        (true, false, false),
        "the replacement never re-enables a withheld name"
    );
    assert_eq!(
        fixture.row(&id, "toolWordCount"),
        (false, false, SessionToolOrigin::Created, false)
    );
    assert!(
        !fixture
            .declarations(&id)
            .contains(&"toolWordCount".to_owned()),
        "a withheld created name is not offered"
    );
    let seeded = {
        let inner = fixture.store.lock();
        let state = inner.session(&id).expect("the session");

        fixture.store.seed_discovered_tools(state)
    };
    assert!(
        !seeded.contains(&"toolWordCount".to_owned()),
        "the reset/seed grant must not undo the switch either: {seeded:?}"
    );

    // The switch still works in the other direction after the replacement.
    fixture.switch(&id, "toolWordCount", true);
    assert_eq!(
        fixture.row(&id, "toolWordCount"),
        (false, true, SessionToolOrigin::Created, false)
    );
    assert!(fixture.created_enabled(&id, "toolWordCount"));
}

/// T18-F4: a PATCH that names both a declaration field and `enabled` is all-or-nothing. The
/// fallible registration checks run BEFORE the publish (and before the switch), so a 409 leaves the
/// created revision, the switch, the declarations, the launch gate and the document untouched.
#[tokio::test]
async fn a_refused_combined_patch_leaves_memory_document_and_gate_untouched() {
    use typecrate_harness::contract::UpdateSessionToolRequest;

    let fixture = Fixture::new("atomic-patch");
    let id = fixture.session().await;

    // A created CORE revision is harness-owned, so a source rewrite is the 409 arm.
    let first = fixture.register(&id, "toolAtomic", Some(ToolVisibility::Core));
    let revision = first["source_revision"].clone();
    fixture.save();

    let before = {
        let inner = fixture.store.lock();
        let state = inner.session(&id).expect("the session");

        (
            state.created_tool_count,
            state.disabled_tools.clone(),
            state.discovered_tools.clone(),
            serde_json::to_value(
                state
                    .created_tools
                    .get("toolAtomic")
                    .expect("the created revision"),
            )
            .expect("the revision serializes"),
        )
    };

    let refused = {
        let mut inner = fixture.store.lock();
        let state = inner.session_mut(&id).expect("the session");

        Store::update_session_tool(
            state,
            &fixture.store,
            "toolAtomic",
            &UpdateSessionToolRequest {
                description: Some("Half-applied.".to_owned()),
                enabled: Some(false),
                source: Some("export const tool = 2;".to_owned()),
                ..UpdateSessionToolRequest::default()
            },
        )
        .unwrap_err()
    };

    assert_eq!(refused.status, 409);
    assert_eq!(
        refused.message,
        "Tool \"toolAtomic\" is harness-owned; its source cannot be rewritten."
    );

    let after = {
        let inner = fixture.store.lock();
        let state = inner.session(&id).expect("the session");

        (
            state.created_tool_count,
            state.disabled_tools.clone(),
            state.discovered_tools.clone(),
            serde_json::to_value(
                state
                    .created_tools
                    .get("toolAtomic")
                    .expect("the created revision"),
            )
            .expect("the revision serializes"),
        )
    };

    assert_eq!(before, after, "a refused patch changes no in-memory fact");
    assert_eq!(
        after.3["sourceRevision"].as_str(),
        revision.as_str(),
        "no revision was minted"
    );
    assert_eq!(after.3["source"].as_str(), Some("export const tool = 1;"));
    assert_eq!(after.3["enabled"], json!(true));
    assert!(after.1.is_empty(), "the enabled half never ran");
    assert!(fixture.declarations(&id).contains(&"toolAtomic".to_owned()));
    assert_eq!(
        fixture
            .model_call(&id, "toolAtomic", json!({}))
            .await
            .content,
        "This tool has no Rust implementation in this build.",
        "the launch gate did not become the switch-off gate"
    );

    // A later ORDINARY SAVE writes the untouched state: the half-mutation must not reach the file.
    fixture.save();
    let document = persistence::read_harness_database(&fixture.directory)
        .expect("the document reads")
        .expect("the session is durable");
    let core = &document
        .sessions
        .iter()
        .find(|session| session.id == id)
        .expect("the fixture session")
        .core;

    assert_eq!(
        core["createdTools"][0]["source"],
        json!("export const tool = 1;")
    );
    assert_eq!(core["disabledTools"], json!([]));

    // The SUCCESSFUL combined patch applies both halves and persists them.
    let accepted = {
        let mut inner = fixture.store.lock();
        let state = inner.session_mut(&id).expect("the session");

        Store::update_session_tool(
            state,
            &fixture.store,
            "toolAtomic",
            &UpdateSessionToolRequest {
                description: Some("Now withheld.".to_owned()),
                enabled: Some(false),
                ..UpdateSessionToolRequest::default()
            },
        )
        .expect("a non-source combined patch is accepted")
    };

    assert!(!accepted.created);
    assert!(!accepted.replaced);
    assert_eq!(accepted.source_revision, revision);
    assert_eq!(
        fixture.row(&id, "toolAtomic"),
        (false, false, SessionToolOrigin::Created, true)
    );
    assert!(!fixture.declarations(&id).contains(&"toolAtomic".to_owned()));
    assert_eq!(
        fixture
            .model_call(&id, "toolAtomic", json!({}))
            .await
            .content,
        "Tool \"toolAtomic\" is switched off for this conversation by its user. Calling toolRequest will not find it and asking again will not change this answer."
    );

    fixture.save();
    let document = persistence::read_harness_database(&fixture.directory)
        .expect("the document reads")
        .expect("the session is durable");
    let core = &document
        .sessions
        .iter()
        .find(|session| session.id == id)
        .expect("the fixture session")
        .core;

    assert_eq!(
        core["createdTools"][0]["description"],
        json!("Now withheld.")
    );
    assert_eq!(core["disabledTools"], json!(["toolAtomic"]));
}

/// T18-F5: the deployment deny applies to CREATED revisions exactly as it applies to catalogue rows.
/// Declarations, the seed/reset grant and the model launch gate must agree, while a second session
/// (which never created the name) stays isolated from the first session's ledger.
#[tokio::test]
async fn the_deployment_deny_gates_created_searchable_and_core_tools() {
    let fixture = Fixture::new("deny-created");
    let id = fixture.session().await;

    fixture.register(&id, "toolWordCount", None);
    fixture.register(&id, "toolCoreCreated", Some(ToolVisibility::Core));

    let declarations = fixture.declarations(&id);
    assert!(declarations.contains(&"toolWordCount".to_owned()));
    assert!(declarations.contains(&"toolCoreCreated".to_owned()));

    // Deny both names at the deployment, one searchable and one core.
    let (denied, revision) =
        typecrate_harness::tools::settings::set_enabled(&fixture.directory, "toolWordCount", false);
    assert_eq!(denied, vec!["toolWordCount".to_owned()]);
    assert_eq!(revision, 1);
    assert_eq!(
        typecrate_harness::tools::settings::set_enabled(
            &fixture.directory,
            "toolCoreCreated",
            false
        )
        .0,
        vec!["toolCoreCreated".to_owned(), "toolWordCount".to_owned()]
    );

    let declarations = fixture.declarations(&id);
    assert!(
        !declarations.contains(&"toolWordCount".to_owned()),
        "a denied created searchable name is not declared"
    );
    assert!(
        !declarations.contains(&"toolCoreCreated".to_owned()),
        "a denied created core name is not declared"
    );

    for name in ["toolWordCount", "toolCoreCreated"] {
        assert_eq!(
            fixture.model_call(&id, name, json!({})).await.content,
            format!("Tool \"{name}\" is disabled on this server by the operator."),
            "the launch gate and the declaration list state the same deny"
        );
    }

    let seeded = {
        let inner = fixture.store.lock();
        let state = inner.session(&id).expect("the session");

        fixture.store.seed_discovered_tools(state)
    };
    assert_eq!(
        seeded, SEED,
        "a denied created tool spends no seed slot and is not promised to the model"
    );

    // RESET re-runs the seed: the denied created name must not come back through it.
    fixture
        .store
        .reset_session(&id)
        .await
        .expect("an idle session resets");

    let discovered = {
        let inner = fixture.store.lock();
        inner
            .session(&id)
            .expect("the session")
            .discovered_tools
            .clone()
    };
    assert!(!discovered.contains(&"toolWordCount".to_owned()));
    assert!(
        !fixture
            .declarations(&id)
            .contains(&"toolWordCount".to_owned())
    );
    assert!(
        !fixture
            .declarations(&id)
            .contains(&"toolCoreCreated".to_owned())
    );

    // SESSIONS ARE ISOLATED: the created ledger belongs to this conversation, not the deployment.
    let other = fixture.session().await;
    let other_declarations = fixture.declarations(&other);
    assert!(!other_declarations.contains(&"toolWordCount".to_owned()));
    assert!(!other_declarations.contains(&"toolCoreCreated".to_owned()));

    // LIFT the deny: the core name is slotless and returns at once; the searchable name must still
    // be discovered before it is declared, and then it is offered.
    let _ = typecrate_harness::tools::settings::set_enabled(
        &fixture.directory,
        "toolCoreCreated",
        true,
    );
    let _ =
        typecrate_harness::tools::settings::set_enabled(&fixture.directory, "toolWordCount", true);
    assert!(
        fixture
            .declarations(&id)
            .contains(&"toolCoreCreated".to_owned())
    );
    assert!(
        !fixture
            .declarations(&id)
            .contains(&"toolWordCount".to_owned()),
        "a searchable name still needs its cap slot after the deny is lifted"
    );

    let found = fixture.request(&id, json!({ "tags": ["fixture"] }));
    assert_eq!(found["enabled"], json!(["toolWordCount"]));
    assert!(
        fixture
            .declarations(&id)
            .contains(&"toolWordCount".to_owned())
    );
    assert_eq!(
        fixture
            .model_call(&id, "toolWordCount", json!({}))
            .await
            .content,
        "This tool has no Rust implementation in this build."
    );
}

/// T18-F5 (the row half): `declared` is the FROZEN definition's core membership, while `enabled` is
/// the conversation's call axis. Neither consults the deployment deny - that gate lives on the
/// declaration list and the launch door - so a denied-and-withheld core row still reads
/// `declared: true, enabled: false`.
#[tokio::test]
async fn a_core_row_separates_frozen_membership_from_the_current_offer() {
    let fixture = Fixture::new("declared-rows");
    let id = fixture.session().await;

    assert_eq!(
        fixture.row(&id, "read"),
        (true, true, SessionToolOrigin::Catalogue, true)
    );

    // The deployment deny alone: the row is still declared and still on the call axis (the row is a
    // statement about the conversation, not a capability promise); only the offer disappears.
    let (_, revision) =
        typecrate_harness::tools::settings::set_enabled(&fixture.directory, "read", false);
    assert_eq!(revision, 1);
    assert_eq!(
        fixture.row(&id, "read"),
        (true, true, SessionToolOrigin::Catalogue, true)
    );
    assert!(
        !fixture.declarations(&id).contains(&"read".to_owned()),
        "the deployment deny removes the name from the declaration list"
    );
    assert_eq!(
        fixture
            .model_call(&id, "read", json!({ "filePath": "nope" }))
            .await
            .content,
        "Tool \"read\" is disabled on this server by the operator."
    );

    // Both gates: the frozen membership still reads declared, the switch reads enabled: false, and
    // the launch gate reports the GLOBAL denial first (the reference's order).
    fixture.switch(&id, "read", false);
    assert_eq!(
        fixture.row(&id, "read"),
        (true, false, SessionToolOrigin::Catalogue, true)
    );
    assert_eq!(
        fixture
            .model_call(&id, "read", json!({ "filePath": "nope" }))
            .await
            .content,
        "Tool \"read\" is disabled on this server by the operator."
    );

    // Lifting both restores the original row and declaration.
    let _ = typecrate_harness::tools::settings::set_enabled(&fixture.directory, "read", true);
    fixture.switch(&id, "read", true);
    assert_eq!(
        fixture.row(&id, "read"),
        (true, true, SessionToolOrigin::Catalogue, true)
    );
    assert!(fixture.declarations(&id).contains(&"read".to_owned()));
}

/// T18-F6: the operator `/tools` command lists the FULL live registry, sorted - a withheld name, a
/// name evicted from the cap, a deployment-disabled name, a created revision and an unconfigured
/// conditional row all stay visible. Only `Registration::Absent` names (the missing capabilities such
/// as `delegate`/`threadRead`) are omitted, because this build never registers them. (`toolCancel`
/// LEFT this omitted set in W5b-ii: the scheduler landed and the control registers.)
#[tokio::test]
async fn the_tools_command_lists_the_whole_live_registry_sorted() {
    use typecrate_harness::store::commands;

    let fixture = Fixture::new("command-inventory");
    let id = fixture.session().await;

    fixture.register(&id, "toolWordCount", None);
    fixture.switch(&id, "shell", false);
    let _ = typecrate_harness::tools::settings::set_enabled(&fixture.directory, "timeNow", false);

    // An EVICTED name: still a live registration, no cap slot, not withheld. Removing the slot is
    // exactly what cap pressure does without touching the switch.
    {
        let mut inner = fixture.store.lock();
        let state = inner.session_mut(&id).expect("the session");
        state.discovered_tools.retain(|name| name != "syntax");
    }

    let text = {
        let inner = fixture.store.lock();
        let state = inner.session(&id).expect("the session");

        commands::tools_text(&fixture.store, state, "")
    };

    let mut expected: Vec<String> = typecrate_harness::tools::catalogue::ENTRIES
        .iter()
        .filter(|entry| typecrate_harness::tools::missing_capability(entry.name).is_none())
        .map(|entry| entry.name.to_owned())
        .collect();
    expected.push("toolWordCount".to_owned());
    expected.sort();

    let listed: Vec<String> = text
        .lines()
        .map(|line| {
            line.split_once(" — ")
                .unwrap_or_else(|| panic!("a `name — description` line, got `{line}`"))
                .0
                .to_owned()
        })
        .collect();

    assert_eq!(listed, expected);
    assert!(
        listed.contains(&"shell".to_owned()),
        "withheld stays listed"
    );
    assert!(
        listed.contains(&"syntax".to_owned()),
        "evicted stays listed"
    );
    assert!(
        listed.contains(&"timeNow".to_owned()),
        "disabled stays listed"
    );
    assert!(listed.contains(&"toolWordCount".to_owned()));
    assert!(
        listed.contains(&"search".to_owned()),
        "keyless search remains a live core listing"
    );
    // W7/T15: the delegation runtime landed, so the live-registry inventory lists the door.
    assert!(listed.contains(&"delegate".to_owned()));
    assert!(
        listed.contains(&"toolCancel".to_owned()),
        "W5b-ii: the control registers, so the live-registry inventory lists it"
    );
    // W8/T17: the thread READ doors LEFT the missing-capability list, so the live-registry
    // inventory lists them (the inventory is the registration set, and both rows register).
    assert!(listed.contains(&"threadRead".to_owned()));
    assert!(listed.contains(&"threadList".to_owned()));

    // The exact-name card reads the live registry even for a name the grant no longer offers.
    let card = {
        let inner = fixture.store.lock();
        let state = inner.session(&id).expect("the session");

        commands::tools_text(&fixture.store, state, "shell")
    };
    let shell_description = typecrate_harness::tools::catalogue::find("shell")
        .expect("the shell row")
        .description;
    assert_eq!(
        card,
        format!(
            "shell\nDescription: {shell_description}\nStatus: not enabled for this session\nInputSchema: {}",
            serde_json::to_string(
                &typecrate_harness::tools::catalogue::find("shell")
                    .expect("the shell row")
                    .parameters_json
                    .parse::<Value>()
                    .expect("the schema parses")
            )
            .expect("the schema serializes")
        )
    );

    // A miss uses the command's own sentence, not an empty listing.
    let miss = {
        let inner = fixture.store.lock();
        let state = inner.session(&id).expect("the session");

        commands::tools_text(&fixture.store, state, "no-such-registration")
    };
    assert_eq!(miss, "No tools matched 'no-such-registration'.");
}

/// T18-F10: the frozen-definition read emits the session's ACTUAL capped discovery set when it is
/// non-empty, and omits the member when it is empty (`api-reads.ts:2045-2047`). The old hard-coded
/// `None` made a live session's definition disagree with its own toolbox.
#[tokio::test]
async fn the_definition_resource_reports_the_actual_capped_set() {
    let fixture = Fixture::new("definition-discovered");
    let id = fixture.session().await;

    let definition = fixture
        .store
        .session_definition(&id)
        .await
        .expect("the definition reads");

    assert_eq!(
        definition["definition"]["discovered_tools"],
        json!(SEED),
        "the seed is the capped set the definition states"
    );

    // A switch removes the name from the capped set; the definition follows the same state.
    fixture.switch(&id, "shell", false);
    let definition = fixture
        .store
        .session_definition(&id)
        .await
        .expect("the definition reads");
    let mut remaining: Vec<String> = SEED.iter().map(|name| (*name).to_owned()).collect();
    remaining.retain(|name| name != "shell");

    assert_eq!(
        definition["definition"]["discovered_tools"],
        json!(remaining)
    );

    // Empty means ABSENT, exactly like the pre-T14 document (`harness-api.ts` non-empty rule).
    {
        let mut inner = fixture.store.lock();
        let state = inner.session_mut(&id).expect("the session");
        state.discovered_tools.clear();
    }
    let definition = fixture
        .store
        .session_definition(&id)
        .await
        .expect("the definition reads");

    assert!(
        definition["definition"].get("discovered_tools").is_none(),
        "an empty capped set omits the member: {}",
        definition["definition"]
    );
}

/// T18-F12: a restored snapshot is pruned against the LIVE registry. A withheld or discovered name
/// that no longer exists (or is no longer a registered searchable row) must lose its persisted
/// membership, so an old file cannot unknowingly hide a future registration or promise a call.
/// Created revisions restore by their own ledger and keep a valid switch.
#[tokio::test]
async fn a_restore_prunes_unknown_and_no_longer_live_tool_membership() {
    let fixture = Fixture::new("restore-prune-unknown");
    let id = fixture.session().await;

    fixture.register(&id, "toolWordCount", None);
    fixture.switch(&id, "toolWordCount", false);
    fixture.switch(&id, "syntax", false);

    // Hand-edit the document the way a merged/older snapshot can: unknown names and a currently
    // UNCONFIGURED conditional (the synthetic fixture supplies no browser options) sit in both lists,
    // a CORE name sits in the capped set, and the created mirror claims a denied enabled revision.
    let mut document = persistence::read_harness_database(&fixture.directory)
        .expect("the document reads")
        .expect("the session is durable");
    {
        let session = document
            .sessions
            .iter_mut()
            .find(|session| session.id == id)
            .expect("the fixture session");
        session.core["discovery"]["enabled"] =
            json!(["toolWordCount", "goneTool", "browser", "syntax", "read"]);
        session.core["discovery"]["withheld"] =
            json!(["toolWordCount", "syntax", "goneTool", "browser"]);
        session.core["disabledTools"] = json!(["goneTool"]);
        session.core["createdTools"][0]["enabled"] = json!(true);
    }
    persistence::write_harness_database(&fixture.directory, &document, &Store::write_owner())
        .expect("the edited document writes");

    let reopened = fixture.reopen();

    let (discovered, withheld, created_enabled, created_present) = {
        let inner = reopened.lock();
        let state = inner.session(&id).expect("the restored session");

        (
            state.discovered_tools.clone(),
            state.disabled_tools.clone(),
            state
                .created_tools
                .get("toolWordCount")
                .expect("the created revision restores")
                .enabled,
            state.created_tools.contains_key("toolWordCount"),
        )
    };

    assert_eq!(
        discovered,
        SEED.iter()
            .filter(|name| **name != "syntax")
            .map(|name| (*name).to_owned())
            .collect::<Vec<String>>(),
        "withheld, core, unconfigured and unknown names lose their slots (R3: the union seed then \
         grants every live name the two surviving switches do not deny)"
    );
    assert_eq!(
        withheld,
        ["toolWordCount".to_owned(), "syntax".to_owned()]
            .into_iter()
            .collect::<std::collections::HashSet<_>>(),
        "a stale withheld name cannot shadow a future registration; live names survive"
    );
    assert!(created_present);
    assert!(
        !created_enabled,
        "the persisted mirror is re-derived from the restored switch"
    );

    // The declarations read the same pruned state.
    let declarations = {
        let inner = reopened.lock();
        let state = inner.session(&id).expect("the restored session");

        reopened
            .declarations_for(state)
            .into_iter()
            .map(|declaration| declaration.name)
            .collect::<Vec<_>>()
    };
    assert!(!declarations.contains(&"toolWordCount".to_owned()));
    assert!(!declarations.contains(&"syntax".to_owned()));
    assert!(!declarations.contains(&"goneTool".to_owned()));
    assert!(!declarations.contains(&"browser".to_owned()));
    assert!(declarations.contains(&"search".to_owned()));
}

/// T18-F12 (pre-v1 compatibility): an old document's boolean `discovery.enabled` states no capped
/// set, while its `disabledTools` array is still the conversation's switch. Restore prunes only the
/// names the live registry knows: `read` keeps its switch, nothing invents a slot.
#[tokio::test]
async fn an_old_boolean_discovery_member_restores_without_inventing_slots() {
    let fixture = Fixture::new("restore-legacy");
    let id = fixture.session().await;

    let mut document = persistence::read_harness_database(&fixture.directory)
        .expect("the document reads")
        .expect("the session is durable");
    {
        let session = document
            .sessions
            .iter_mut()
            .find(|session| session.id == id)
            .expect("the fixture session");
        // The exact pre-T14 shape: a boolean gate and the disabledTools array, no `withheld` list.
        session.core["discovery"] = json!({ "enabled": true });
        session.core["disabledTools"] = json!(["read"]);
    }
    persistence::write_harness_database(&fixture.directory, &document, &Store::write_owner())
        .expect("the legacy document writes");

    let reopened = fixture.reopen();
    let (discovered, withheld) = {
        let inner = reopened.lock();
        let state = inner.session(&id).expect("the restored session");

        (state.discovered_tools.clone(), state.disabled_tools.clone())
    };

    assert_eq!(
        discovered,
        SEED.to_vec(),
        "a boolean records no named discovery, and the R3 union seed grants the full toolbox the \
         one withheld core name (`read`, visibility core) does not touch"
    );
    assert_eq!(
        withheld,
        ["read".to_owned()]
            .into_iter()
            .collect::<std::collections::HashSet<_>>(),
        "the old disabledTools array still restores its switch"
    );

    let row = {
        let inner = reopened.lock();
        let state = inner.session(&id).expect("the restored session");
        let (rows, _) = reopened.session_tool_rows(state, &Default::default(), u64::MAX, 0);
        let row = rows
            .into_iter()
            .find(|row| row.tool.name == "read")
            .expect("the core row");

        (row.declared, row.enabled)
    };
    assert_eq!(
        row,
        (true, false),
        "frozen core membership survives the old switch; the call axis states it"
    );
}

/// T21-C9: `declared` reads the session's FROZEN `HarnessDescriptorRecord.core_tools`, not the
/// deployment's current configured core set. A session created while `fetch` was on keeps that
/// frozen membership after a restore under a deployment where `fetch` is unconfigured; the LIVE
/// registration gate still keeps it off the call axis and the declaration list.
#[tokio::test]
async fn a_restore_keeps_frozen_core_membership_across_a_config_change() {
    let fixture = Fixture::new("frozen-core-membership");
    let id = fixture.session().await;

    assert_eq!(
        fixture.row(&id, "fetch"),
        (true, true, SessionToolOrigin::Catalogue, true),
        "fetch was registered and configured when this session was frozen"
    );

    let frozen = {
        let inner = fixture.store.lock();
        let state = inner.session(&id).expect("the session");

        state
            .record
            .definition
            .core_tools
            .clone()
            .expect("a create writes the frozen coreTools")
    };
    assert!(frozen.iter().any(|name| name == "fetch"));

    // Restore under a deployment whose `fetch` opt-in is gone. The frozen row stays declared; the
    // live registry gate makes it unavailable, and the declaration list omits it.
    let reopened = fixture.reopen_with_fetch(false);
    let (declared, enabled, origin, protected) = {
        let inner = reopened.lock();
        let state = inner.session(&id).expect("the restored session");
        let (rows, _) = reopened.session_tool_rows(state, &Default::default(), u64::MAX, 0);
        let row = rows
            .into_iter()
            .find(|row| row.tool.name == "fetch")
            .expect("the fetch row");

        (row.declared, row.enabled, row.origin, row.r#protected)
    };

    assert_eq!(
        (declared, enabled, origin, protected),
        (true, false, SessionToolOrigin::Catalogue, true)
    );
    let declarations = {
        let inner = reopened.lock();
        let state = inner.session(&id).expect("the restored session");

        reopened
            .declarations_for(state)
            .into_iter()
            .map(|declaration| declaration.name)
            .collect::<Vec<_>>()
    };
    assert!(
        !declarations.contains(&"fetch".to_owned()),
        "an unconfigured environment row is not offered"
    );
    let core = {
        let inner = reopened.lock();
        let state = inner.session(&id).expect("the restored session");

        reopened.core_declared_names(state)
    };
    assert!(
        !core.contains(&"fetch".to_owned()),
        "the call axis keeps the live registration gate"
    );
}

/// T21-C10: every refusal is checked before the first mutation, for direct Store callers too. The
/// old order removed `disabled_tools[name]` and then returned the unknown-name 404, so a refused
/// delete silently un-withheld a name that a later registration would then see enabled.
#[tokio::test]
async fn deleting_an_unknown_name_does_not_touch_the_conversation_switch() {
    let fixture = Fixture::new("delete-unknown-atomic");
    let id = fixture.session().await;

    {
        let mut inner = fixture.store.lock();
        let state = inner.session_mut(&id).expect("the session");
        state.disabled_tools.insert("toolGhost".to_owned());
    }

    let refused = {
        let mut inner = fixture.store.lock();
        let state = inner.session_mut(&id).expect("the session");

        Store::delete_session_tool(state, &fixture.store, "toolGhost").unwrap_err()
    };

    assert_eq!(refused.status, 404);
    assert_eq!(
        refused.message,
        format!("Unknown tool \"toolGhost\" in session \"{id}\".")
    );

    let after = {
        let inner = fixture.store.lock();
        let state = inner.session(&id).expect("the session");

        (
            state.disabled_tools.contains("toolGhost"),
            state.discovered_tools.contains(&"toolGhost".to_owned()),
        )
    };
    assert_eq!(
        after,
        (true, false),
        "a failed delete changes no membership"
    );
}
