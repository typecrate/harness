//! Cross-stage seams: the traits the persistent data plane defines and the later stages
//! implement or consume.
//!
//! WHY THESE LIVE IN THE DATA PLANE
//! --------------------------------
//! The session store, the turn executor, the tool runtime and the HTTP layer all need the same
//! handful of seams, and none of them may own the others: the store must be able to run a turn
//! without importing the agent runtime, a tool must be able to ask the host for an action without
//! importing the HTTP layer, and the stream layer must be able to ask "does this id exist" without
//! importing the store's internals. Each seam is therefore one trait plus the context struct it is
//! called with, declared here, where both sides can see it.
//!
//! The signatures are contractual, not incidental: workers in the next stages implement and call
//! exactly these.
//!
//! TypeScript origins
//! ------------------
//!   * `TurnInput` / `TurnOutcome` - `src/server/harnesses/toolbox.ts` (what a harness run is
//!     seeded with) plus the `Harness.run` loop in `src/harness.ts:3800+`;
//!   * `ToolRuntime` - `src/harness.ts`'s `tools` / `toolDeclarations` / `toolRequest` surface and
//!     `src/tools/catalogue.ts`'s entries;
//!   * `ActionHost` - `src/core/action.ts` + `src/server/api.ts`'s pending-action resolution (the
//!     host answers an `actionRequest` the model raised);
//!   * `TaskHost` - `src/core/task.ts` (the session-shared todo list a `task` call mutates);
//!   * `StreamExists` - `src/server/stream/mount.ts`'s subscription validity checks, which answer
//!     "is this id still here" without pulling a session into memory;
//!   * `Projector` / `ProjectorFactory` - `src/server/turn-projector.ts`'s `TurnProjector`, which
//!     the store folds every recorded event through (`sessions.ts:7107-7150`);
//!   * `Query` - the parsed query string every paged route reads (`api.ts:482-488` `paramOf`).

use std::path::PathBuf;
use std::sync::Arc;

use futures_util::future::BoxFuture;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio_util::sync::CancellationToken;

use crate::contract;

/// Which tools one session's agents may see and call
/// (`src/harness.ts`'s registration/enablement state, projected for a runtime call).
///
/// Four lists rather than one set because the rules differ: `enabled` are the names declared to
/// the model on this request, `declared` are the names the harness registered at startup,
/// `created` are the names this session authored at runtime (`toolCreate`), and `subagents` are
/// the delegation targets. A runtime that collapsed them could not answer the catalogue's
/// `declared` / `enabled` flags (`harness-api.ts:1023-1035`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ToolPolicy {
    pub enabled: Vec<String>,
    pub declared: Vec<String>,
    pub created: Vec<String>,
    pub subagents: Vec<String>,
    /// THE CONVERSATION'S SWITCHES (`harness.ts` `withheldTools`).
    ///
    /// A runtime that only unions `declared`/`enabled`/`created` cannot drop a core declaration the
    /// user switched off: the core rule is a CONFIGURATION gate, and the switch is session state the
    /// registry does not own. This list is the registry's one read of that decision, which is what
    /// makes a withheld core row disappear from the very next request with no rebuild.
    pub withheld: Vec<String>,
}

/// Everything one executed turn needs.
///
/// The system instruction and the transcript arrive pre-composed because the store owns the
/// instruction ladder (harness -> global -> catalogue) and the projector owns the transcript: a
/// turn executor must not be able to run with a different prompt than the one the store recorded
/// in `SessionTurn`/`turn_instruction_sources`.
pub struct TurnInput {
    pub session_id: String,
    pub turn_id: String,
    pub index: u64,
    pub prompt: String,
    pub thread_id: String,
    pub system_instruction: String,
    pub transcript: Vec<contract::HarnessMessage>,
    /// The turn's SEEDED declarations: what the store projected when it claimed the run.
    ///
    /// A REAL RUN DOES NOT SEND THESE ON EVERY REQUEST. The store also hands in
    /// [`TurnInput::tool_ledger`], and `src/turn.rs` resolves the declarations for every provider
    /// attempt from that live port, so a `toolRequest` executed in the same turn is offered on the
    /// very next request. This list is the fallback for a bare executor test with no session port.
    pub tools: Vec<contract::ToolDecl>,
    pub provider: contract::ProviderConfig,
    pub attachments: Vec<contract::HarnessAttachment>,
    pub signal: CancellationToken,
    /// The steering channel of THIS turn's conversation (`sessions.ts:6359` `steerIntoThread`):
    /// a submit that arrives while this run is live is folded into the run at its next safe
    /// model boundary instead of opening a second turn. `None` when the thread already has an
    /// active run (only one run per thread is ever steerable, so a second caller never gets a
    /// channel), and the executor must drain it to empty when it settles.
    ///
    /// An unbounded channel on purpose: `enqueue` never blocks on a run that may be mid-request,
    /// and the TS host's steer queue inside the runtime is likewise unbounded.
    pub steering: Option<tokio::sync::mpsc::UnboundedReceiver<String>>,
    /// The working directory a tool body runs in (`harness.ts`'s tool context `cwd`).
    ///
    /// TS tools execute with the SERVER PROCESS cwd, which for the harness service is the repo
    /// root it was started from (`packages/underload/service/server.ts`); the store therefore
    /// hands the package root's repo root, and `<root>/workspace` when that directory exists
    /// (the deployment-local scratch tree a self-hosted server runs against). See `knowledge.md`
    /// for why this is the repo root and not the database root.
    pub cwd: std::path::PathBuf,
    /// The store's event sink: every event the run emits is recorded on the turn AND fanned out
    /// to the hub, in one call.
    pub emit: Arc<dyn Fn(contract::HarnessEvent) + Send + Sync>,
    pub tool_runtime: Arc<dyn ToolRuntime>,
    /// `None` when this session has no owner-interaction hook, which is the same condition that
    /// keeps `actionRequest` unregistered in TS (`src/harness.ts`: presence registers the tool).
    pub action_host: Option<Arc<dyn ActionHost>>,
    pub task_host: Option<Arc<dyn TaskHost>>,
    /// The session's LIVE tool-registry handle, read at every call and every provider attempt.
    ///
    /// It serves three jobs, all of them the same freshness rule:
    ///   * `toolList`/`toolManage` describe the created tools the session holds AT THE CALL;
    ///   * the policy a call executes under is the conversation's current switch/enabled/created
    ///     state, never the turn-start projection;
    ///   * the declarations offered to each provider attempt are the current set, so a same-turn
    ///     `toolRequest` reaches the very next request.
    ///
    /// `None` is a run with no session registry (a bare executor test); the two entries then answer
    /// from the static catalogue alone and the declarations fall back to [`TurnInput::tools`].
    pub tool_ledger: Option<Arc<dyn ToolLedger>>,
    /// The session discovery state this run's tool calls share (`harness.ts` `runtime`): the
    /// `toolRequest` body mutates the capped enabled set through it, and the launch gate reads the
    /// same conversation switch. `None` is a run outside a session (a bare executor test), where
    /// `toolRequest` answers the session-required refusal.
    pub tool_discovery: Option<Arc<dyn ToolDiscovery>>,
    /// The tool-loop budget (`harnesses/toolbox.ts` `PRESET_MAX_ITERATIONS`) — `u64::MAX` is
    /// "no limit", which is what the store hands in; `0` falls back to the library default.
    pub max_iterations: u64,
}

/// Runs one turn to a terminal outcome.
///
/// `BoxFuture<'static, _>` because the store holds the executor behind an `Arc` and the returned
/// future must outlive the call (a cancelled turn is still draining).
pub trait TurnExecutor: Send + Sync {
    fn run(&self, input: TurnInput) -> BoxFuture<'static, contract::TurnOutcome>;
}

/// Which door a tool call came through.
///
/// THE TWO DOORS ARE GATED DIFFERENTLY ON PURPOSE (`harness.ts:13083-13123` and its manual arms):
///
///   * [`ToolCallOrigin::Model`] is a call a model requested inside a turn. The launch gate applies
///     the deployment switch, the conversation's switch, and the capped discovery set to it.
///   * [`ToolCallOrigin::Manual`] is a host/operator call (`harness.executeTool`, the REST execution
///     routes, and a tool calling a sibling). It bypasses those three gates - an operator may run a
///     tool the model cannot - which is why the adapter must know which door it is serving.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ToolCallOrigin {
    #[default]
    Model,
    Manual,
}

/// One tool invocation, as the runtime hands it to an implementation
/// (`src/harness.ts`'s per-call context: identity, arguments, cwd, cancellation, policy).
pub struct ToolExecCtx {
    pub name: String,
    pub arguments: Value,
    pub call_id: String,
    /// `None` for a GLOBAL catalogue call, which is exactly the case the contract answers
    /// `session_required` for (`harness-api.ts:660`).
    pub session_id: Option<String>,
    pub cwd: PathBuf,
    pub signal: CancellationToken,
    pub policy: ToolPolicy,
    /// Which door this call came through. The launch gate reads it; a body never does.
    pub origin: ToolCallOrigin,
    pub action_host: Option<Arc<dyn ActionHost>>,
    pub task_host: Option<Arc<dyn TaskHost>>,
    /// The session's created-tool ledger, when this call runs inside one (`None` for a GLOBAL
    /// manual call, which has no session registry to read).
    ///
    /// WHY THE READ SIDE NEEDS IT: `toolList` answers "what is registered in THIS harness" and
    /// `toolManage details|source|path` inspect one registration, and a session's registry is the
    /// catalogue PLUS the tools it created at runtime (`harness.ts` `tools` map, which `listTools`
    /// and `toolDetailsFor` both read). Without this seam those two entries could only see the
    /// static catalogue, and a created tool would be invisible to the very tools whose job is to
    /// describe it. The trait is READ-ONLY on purpose: the management MUTATIONS compile a module
    /// and publish it, which this build cannot do, so no caller of this seam can change state.
    pub ledger: Option<Arc<dyn ToolLedger>>,
    /// The SESSION discovery state, when this call runs inside one (`None` for a GLOBAL manual
    /// call). It answers `toolRequest` AND the launch gate's session-switch/discovery refusals, so
    /// both read the same live state (`harness.ts` `withheldTools` + `activeTools`).
    pub discovery: Option<Arc<dyn ToolDiscovery>>,
}

/// The live session discovery state (`harness.ts` `activeTools` / `withheldTools`, and
/// `requestToolsFor`).
///
/// A TRAIT RATHER THAN A STORE TYPE because the tool runtime must not import the store, and a test
/// may script one. The store implements it over the session it names, under the store lock; the tool
/// body runs AFTER that lock is released (`store/tools.rs` "THE LOCK"), so an implementation may
/// take it without a nested-lock deadlock.
pub trait ToolDiscovery: Send + Sync {
    /// One `toolRequest` round: read the catalogue and the session's state, apply the query, persist
    /// the new capped set, and answer the model-facing document.
    ///
    /// # Errors
    ///
    /// The refusal text a failed call reports - an invalid regex, or a session that vanished while
    /// the call was in flight.
    fn request(&self, parameters: &Value) -> Result<Value, String>;

    /// Why an agent of this conversation may not call `name` RIGHT NOW, or `None` when it may.
    ///
    /// The reference's launch gate asks the conversation switch first, then the capped set
    /// (`harness.ts:13120-13123`, `:13377-13387`). A core/created-core name is declared unless
    /// withheld, so only the switch can refuse it. An UNKNOWN name is not this seam's answer: the
    /// registry's own lookup decides that.
    fn call_refusal(&self, name: &str) -> Option<String>;

    /// Whether the conversation switched this name off. The unknown-tool sentence reads it so it
    /// never tells a model to call a tool this session cannot call.
    fn is_withheld(&self, name: &str) -> bool;
}

/// One session-authored tool as the read-only management surface sees it
/// (`harness.ts` `ActiveToolRegistry`'s `CreatedToolInfo`, narrowed to the fields
/// `toolDetailsFor`/`toolSourceForManage` report).
///
/// A SNAPSHOT RATHER THAN A BORROW: `ToolExecCtx` crosses an `await` (and `Arc<dyn ToolRuntime>`
/// is shared), so the context cannot hold a `&SessionState`. The store copies the ledger when it
/// builds the context and the tool runtime reads that copy; nothing here can mutate the session.
#[derive(Clone, Debug, PartialEq)]
pub struct LedgerTool {
    pub name: String,
    pub description: String,
    pub tags: Vec<String>,
    pub parameters: Option<Value>,
    /// The legacy async function BODY form (`toolCreate`), when the revision used it.
    pub source: Option<String>,
    /// The full module text, when the revision was registered from source.
    pub module_text: Option<String>,
    pub source_path: Option<String>,
    pub dependencies: Vec<contract::ToolSourceDependency>,
    pub visibility: contract::ToolVisibility,
    /// Whether this conversation can call it right now (the session switch, not a cap slot).
    pub enabled: bool,
    pub source_revision: String,
}

impl Default for LedgerTool {
    /// An empty declaration: a searchable, disabled, unsourced name. `ToolVisibility` has no
    /// `Default` of its own (it is a contract enum whose two values both mean something), and
    /// `Searchable` is the only safe neutral value - a blank tool is never core.
    fn default() -> Self {
        Self {
            name: String::new(),
            description: String::new(),
            tags: Vec::new(),
            parameters: None,
            source: None,
            module_text: None,
            source_path: None,
            dependencies: Vec::new(),
            visibility: contract::ToolVisibility::Searchable,
            enabled: false,
            source_revision: String::new(),
        }
    }
}

/// One consistent read of a session's tool state, taken for ONE tool call.
///
/// WHY BOTH FIELDS TOGETHER: `toolList`/`toolManage` answer `enabled` from the policy and their
/// rows from the created-tool ledger. Reading those through two separate locks could describe a
/// row the policy had already forgotten (or the reverse), which is exactly the class of stale
/// metadata T17 removes. The store's live implementation takes its lock once and copies both, and
/// the turn engine uses the same snapshot to pick the policy a call executes under - so the launch
/// gate and the row that call later reports are one state.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ToolSessionSnapshot {
    /// The registration/enablement state in force when the snapshot was taken.
    pub policy: ToolPolicy,
    /// Every created tool in CREATION order, as of the same instant.
    pub created: Vec<LedgerTool>,
}

/// The per-call read surface of one session's tool registry (`toolList`/`toolManage` read it).
///
/// TWO IMPLEMENTATIONS, ONE CONTRACT:
///
///   * the STORE's live handle (`Store::tool_ledger`'s return value) reads the session under its
///     lock on EVERY call, so a `toolRequest`, a REST create/update, or an
///     operator switch that landed between two calls is visible to the second one. A turn-start
///     snapshot must never govern response metadata;
///   * [`SnapshotToolLedger`] is the one-call copy the [`ToolExecCtx`] carries, built from the
///     snapshot above. It is what keeps a single call's policy and rows consistent even if the
///     session changes while the tool body runs.
///
/// A test may implement the trait too, which is why it lives in the data-plane seams rather than
/// the store: the tool runtime must not import the store.
pub trait ToolLedger: Send + Sync {
    /// Every created tool this session holds, in CREATION order - the order `toolList` and
    /// `toolManage list` enumerate after the catalogue. Read NOW, not at construction.
    fn created_tools(&self) -> Vec<LedgerTool>;

    /// The registration/enablement state in force NOW. The default is the library/test double
    /// posture: no session switches and no enabled set. The store overrides it with the live
    /// `tool_policy` of the session it names.
    fn policy(&self) -> ToolPolicy {
        ToolPolicy::default()
    }

    /// ONE consistent read for ONE call. The default combines [`Self::policy`] and
    /// [`Self::created_tools`]; the store overrides it so both are copied under one guard. A caller
    /// that needs both halves of a call's metadata must use this, never the two methods in
    /// sequence.
    fn snapshot(&self) -> ToolSessionSnapshot {
        ToolSessionSnapshot {
            policy: self.policy(),
            created: self.created_tools(),
        }
    }

    /// The declarations a model request is offered NOW, in catalogue order. The store overrides it
    /// with `declarations_for`, which is the same projection `ToolRuntime::declarations` sees; a
    /// bare test double has no runtime, so the honest default is empty.
    fn declarations(&self) -> Vec<contract::ToolDecl> {
        Vec::new()
    }
}

/// A one-call ledger snapshot owned by [`ToolExecCtx`].
///
/// WHY A CONCRETE TYPE: the context crosses an `await` and is moved into the runtime, so it cannot
/// hold the store's live handle without re-reading state the call was not promised. The turn
/// engine and `Store::tool_ctx` build this from their own snapshot and the body sees exactly that
/// registry for the life of the call.
#[derive(Clone, Debug, Default)]
pub struct SnapshotToolLedger {
    pub tools: Vec<LedgerTool>,
}

impl ToolLedger for SnapshotToolLedger {
    fn created_tools(&self) -> Vec<LedgerTool> {
        self.tools.clone()
    }
}

/// What a tool call settled with.
///
/// `ok` and `error` are kept separate from `content` because the contract says a failed call still
/// carries the text the model reads back (`harness-api.ts:723-731`), and `duration_ms` is reported
/// only for a call that EXECUTED (`types/index.ts:1903-1909`: an immediate validation failure
/// executed and reports nothing).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ToolExecOutcome {
    pub ok: bool,
    pub content: String,
    pub panels: Option<Value>,
    pub media: Option<Value>,
    pub error: Option<String>,
    pub duration_ms: u64,
}

/// The tool catalogue plus its executable half.
///
/// Declarations (what a model is offered) and summaries (what a UI lists) are separate methods
/// because they are separate contract shapes - `ToolDecl` vs `ToolSummary` - and only the entries
/// the CURRENT policy enables belong in a request.
pub trait ToolRuntime: Send + Sync {
    fn declarations(&self, policy: &ToolPolicy) -> Vec<contract::ToolDecl>;
    /// The rows the GLOBAL `/tools` surface lists. The four `listed: false` rows this crate
    /// carries (`tool-manifest.ts:1446, 2265, 2379, 2410`) are withheld here, exactly as
    /// `tools/descriptors.ts:290-328` withholds TS's five such runtime names - the fifth,
    /// `threadDelete` (`:2219`), has no row here at all, so there is nothing here to withhold
    /// (`api.test.ts:133-165`'s `TOOL_NAMES` has no `toolCancel`).
    fn summaries(&self) -> Vec<contract::ToolSummary>;
    /// EVERY row, listed or not (`tools/catalogue::find`'s own set). A SESSION toolbox shows them:
    /// TypeScript's `sessionToolRowsOf` reads the live harness registry
    /// (`api-reads.ts:831-836` `liveToolNames`), and that registry holds `threadRead`/`toolCancel`
    /// even though the global catalogue does not advertise them.
    fn catalogue_summaries(&self) -> Vec<contract::ToolSummary>;
    fn detail(&self, name: &str) -> Option<contract::ToolDetail>;
    /// R3: whether this DEPLOYMENT may reach one name (`harness.ts::isToolGloballyDisabled`).
    ///
    /// The default is "yes", which is the reference's absent-provider posture and every test double's
    /// honest answer. `ToolRegistry` overrides it with the live per-root switch.
    fn globally_enabled(&self, _name: &str) -> bool {
        true
    }
    /// Whether this deployment actually REGISTERS a catalogue name in its live tool set
    /// (T15-F3). Underload builds its registry from the capabilities it has: a row this build
    /// cannot execute, or an environment row whose provider is not configured, is not there.
    ///
    /// The default is `true` (a test double that scripts no registry registers what it lists).
    /// `ToolRegistry` overrides it from [`crate::tools::Registration::Live`]; discovery and the
    /// server's toolbox seed read it so they cannot enable a name the live inventory would omit.
    fn is_registered(&self, _name: &str) -> bool {
        true
    }
    /// The CORE names this deployment is configured to declare, before any session membership and
    /// before the operator's switch (`harness.ts` `visibleCoreTools`).
    ///
    /// The default is empty: a test double that registers no core rows has no always-declared view,
    /// which is what keeps `alreadyAvailable` honest for a mock catalogue made entirely of searchable
    /// rows.
    fn configured_core_names(&self, _subagents: &[String]) -> Vec<String> {
        Vec::new()
    }
    fn execute(&self, ctx: ToolExecCtx) -> BoxFuture<'static, ToolExecOutcome>;
}

/// The host's answer channel for an owner question the model raised (`src/core/action.ts`).
///
/// The request and the answer stay `Value`s: the contract's `HarnessActionRequest` is what the
/// RUNTIME parses after this seam answers, so the host may return any JSON shape (including a
/// refusal, which arrives as `Err(text)`).
pub trait ActionHost: Send + Sync {
    fn request(&self, request: Value) -> BoxFuture<'static, Result<Value, String>>;
}

/// The session's shared task list (`src/core/task.ts`), which is synchronous by construction: the
/// todo store is an in-memory table, so no await is needed to answer a `task` call.
pub trait TaskHost: Send + Sync {
    fn execute(&self, arguments: Value) -> Result<Value, String>;
}

/// Existence checks for stream subscriptions (`src/server/stream/mount.ts`).
///
/// A subscription must be validated when it is opened AND when a target disappears mid-life,
/// without the stream layer being allowed to materialize a session.
pub trait StreamExists: Send + Sync {
    fn has_session(&self, session_id: &str) -> bool;
    fn has_thread(&self, session_id: &str, thread_id: &str) -> bool;
    fn has_turn(&self, session_id: &str, turn_id: &str) -> bool;
}

/// A parsed query string (`api.ts` reads each route through `paramOf`/`enumParamOf`, which
/// trim and map an empty value to "absent"). A `BTreeMap` so a query is deterministic to
/// iterate and compare in a test; the store never needs more than string values.
pub type Query = std::collections::BTreeMap<String, String>;

/// One turn's compiled DISPLAY state (`src/server/turn-projector.ts`'s `TurnProjector`).
///
/// WHY A TRAIT AND NOT THE TYPE
/// ----------------------------
/// The projector is stage T4's implementation (`turn-projector.ts` is 3,600 lines of display
/// folding); the store owns WHEN it is folded - exactly once per recorded event, in the same
/// order the recorder stores them (`sessions.ts:7102-7150`) - and owns the caching of the
/// result (`session.projections`, `:642`). The seam is declared here so the store can compile
/// and be tested against a scripted projector while T4 replaces the mock with the real fold
/// without touching a line of store logic.
///
/// THE ONE RULE THE STORE RELIES ON: `apply` is a pure fold of the event stream, so folding a
/// restored turn's recorded events through a FRESH projector produces byte-identical rows to
/// the live run (`live == replay`, the invariant `turn-projector.ts` is built on). The store
/// therefore rebuilds a projector at restore by folding every recorded event, and never folds
/// an event twice (see `TurnState::folded`).
pub trait Projector: Send + Sync {
    /// Folds one recorded event and returns the bounded display ops it produced
    /// (`projector.apply(event, at, index)`, `sessions.ts:7150`). `index` is the event's
    /// ordinal WITHIN the turn, because a display step's id IS that ordinal as a decimal
    /// string (`harness-api.ts:1792`).
    /// `lane` is the display lane the RECORDER stamped on this event (`persistence::SessionTurnEvent`),
    /// i.e. the conversation's `contextLane` at record time, read LIVE so a mid-run compaction takes
    /// effect on the very next event (`sessions.ts:7925-7936`). `None` means lane 0
    /// (`persistence::LaneStamp` never writes a 0), and it is the ONLY lane an event-driven segment
    /// may take: the fold never invents one (`turn-projector.ts:1435 laneOfEvent`).
    fn apply(
        &mut self,
        event: &contract::HarnessEvent,
        lane: Option<u64>,
        at: u64,
        index: u64,
    ) -> Vec<serde_json::Value>;

    /// The turn's compact row, camelCase (`projector.summary()`), which is the wire
    /// `TurnSummary` verbatim apart from the prompt rename `api-reads.turnRowOf` performs
    /// (`prompt` -> `promptPreview` + `promptChars`). The store does that rename; the
    /// projector states `prompt`.
    fn summary(&self) -> serde_json::Value;

    /// The turn's compiled display tree (`projector.display()`, the `TurnDisplay` document).
    fn display(&self) -> serde_json::Value;

    /// Closes the fold at a terminal status (`turn-projector.ts`'s settle step): a turn that
    /// ended as `error`/`cancelled` must not keep streaming state in its row. `status` is the
    /// turn status string, and `at` is the terminal timestamp the row reports.
    fn settle(&mut self, status: &str, at: u64);
}

/// What the store hands a projector when it opens one turn
/// (`createTurnProjector`'s `DisplayProjectContext`, `sessions.ts:4160-4240`).
///
/// WHY A SEED RATHER THAN A RECORD
/// -------------------------------
/// Three of the context bar's segments are NOT events, so folding the event stream alone cannot
/// produce them, and a fold that started from the event stream alone would drop them on a restart:
///
///   - the ONE `system` segment, which comes from the system instructions THIS turn's agents actually
///     ran with (`record.turnInstructionSources[turnId]`, and the segment's `callId` is
///     `instructions-${sectionId}` — `turn-projector.ts:1556`);
///   - the `user` segment for the turn's prompt, whose `callId` is `transcript-${messageId}` of the
///     conversation's first user entry (`:1578`), so the block detail route can resolve it;
///   - every `steer` segment, from the merged submit list (`syncSteerBlocks`, `:1609`), which lives in
///     the turn's steer archive and never in the event stream.
///
/// All three take the lane the TURN STARTED ON (`turn.lane`, `turn-projector.ts:1441 laneOfTurn`) —
/// the pairing that makes a turn that starts after a compaction paint its prompt and its answer on the
/// SAME row. The seed also carries the SECTION ORDINAL, which is the prefix of every block id
/// (`blockIdOf`, `:1407`): ids are position-independent, so a discarded attempt can never renumber a
/// surviving segment, before or after a restart.
///
/// Every field is optional-or-empty by default so a scripted test projector can seed an empty fold and
/// the store can still compile and be tested against it.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectorSeed {
    /// The task's own id, which every op and the display document are addressed by.
    #[serde(default)]
    pub turn_id: String,
    /// The trimmed prompt text (`SessionTurn.prompt`).
    #[serde(default)]
    pub prompt: String,
    /// The lane the turn STARTED on, already normalized so 0 is absent (`LaneStamp`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lane: Option<u64>,
    /// When the turn started, which is the `at` the two non-event segments report (`:1556`/`:1578`
    /// stamp the record's own start, not an event time).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<u64>,
    /// The thread the task belongs to, and its display label.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_label: Option<String>,
    /// The agent the turn runs as, and the label the root section reports.
    #[serde(default)]
    pub agent: String,
    /// The ordinal of the conversation's section (`SectionRecord.ordinal`, 0-based). It is the
    /// `{ordinal}-` prefix of every block id and step id the fold mints.
    #[serde(default)]
    pub section_ordinal: u64,
    /// The section's id, which is the `instructions-${sectionId}` call id of the `system` segment.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub section_id: Option<String>,
    /// The id of the conversation's first user transcript entry, which is the `transcript-${id}` call
    /// id of the `user` segment. Absent for a conversation whose transcript was never readable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_message_id: Option<String>,
    /// The system instruction sources recorded for THIS turn (`turnInstructionSources[turnId]`),
    /// verbatim JSON. Empty means "no recorded source", and the fold then emits no `system` segment.
    #[serde(default)]
    pub instruction_sources: Vec<serde_json::Value>,
    /// Every accepted steered submit, merged from the audit ring and the text archive and ordered by
    /// `at` (the fold's own merge rule, `turn-projector.ts:1609-1660`). Entries are
    /// `{ id, at, prompt, threadId? }`.
    #[serde(default)]
    pub steers: Vec<serde_json::Value>,
}

/// Builds one projector per turn (`createTurnProjector`, `turn-projector.ts`). A factory is
/// needed because the projector is per-turn state, not a shared service: the store calls
/// `create` when a turn is opened (and again at restore, before folding), and the seed is what
/// lets a rebuilt fold reproduce the three non-event segments instead of dropping them.
pub trait ProjectorFactory: Send + Sync {
    fn create(&self, seed: &ProjectorSeed) -> Box<dyn Projector>;
}
