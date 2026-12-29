//! The tool runtime: the catalogue plus the half of it this build can actually execute.
//!
//! TypeScript origin: `src/harness.ts`'s tool surface (`tools`, `toolDeclarations`,
//! `launchToolCall`, `deliverTask`, `immediateResult`) and `src/tools/**` /
//! `src/server/tools/shared/**` for the bodies.
//!
//! THE THREE ANSWER CLASSES, AND WHY THEY ARE DIFFERENT
//! ---------------------------------------------------
//! [`ToolRuntime::execute`] answers every call, never panics, and classifies the answer
//! the way `harness.ts` does:
//!
//!   * **executed and succeeded** - `ok: true`, content budgeted to
//!     `MODEL_TOOL_RESULT_BUDGET_BYTES` (or, for the `actionRequest` BATCH form only,
//!     `ACTION_BATCH_RESULT_BUDGET_BYTES` - ten owner answers can exceed 32 KiB), panels/media
//!     peeled from a branded envelope, and the measured span (`deliverTask`'s `completed`
//!     branch);
//!   * **executed and failed** - `ok: false` with `Tool "<name>" failed: <message>` and
//!     its measured span (`deliverTask`'s `failed` branch);
//!   * **never executed** - `ok: false`, the explanation as content, and `duration_ms: 0`
//!     so the turn engine can state "no span exists" instead of reporting a lie
//!     (`immediateResult` with `outcome: 'rejected'`: an unknown tool, malformed
//!     arguments, or a schema mismatch).
//!
//! A tool the catalogue lists but this build cannot run (the runtime-compiler mutations,
//! the record store, delegation and the thread controls) takes the SECOND class with a
//! sentence naming the missing capability, so the model gets an actionable answer and the
//! run keeps going. Every such name is listed in [`MISSING_CAPABILITY`] and in
//! `knowledge.md`. `toolList`/`toolManage` are NOT in that list: their read surface runs
//! (`src/tools/manage.rs`), and only `toolManage`'s mutations refuse - from inside the
//! body, with a scoped sentence, because the ENTRY is executable. Those mutations are also
//! advertised to the model with an appended host-availability caveat ([`host_caveat`]), never
//! as silently successful.
//!
//! THE LIVE INVENTORY IS WHAT THIS BUILD REGISTERS (T15-F3). [`registration_of`] answers
//! `Live`/`Unconfigured`/`Absent`, and `ToolRuntime::is_registered` carries that gate to the
//! server seed and the `toolRequest` pool. A `MISSING_CAPABILITY` name is ABSENT (the management
//! inventory omits it and a call answers "not registered"); a disabled `fetch` row (or a synthetic
//! `Options` with no browser/canvas posture) is UNCONFIGURED (kept with `enabled: false`).
//! `search` is Live and core by default; a missing provider key is an invocation-time error.
//!
//! PATHS ARE UNSANDBOXED ON PURPOSE: the TS tools run with the server process's
//! permissions, and a workspace agent legitimately reads an absolute path outside the
//! session's `cwd`. What IS refused is what no filesystem accepts: an empty path and a
//! NUL byte.

pub mod agent_manage;
pub mod agent_result;
pub mod browser;
pub mod browser_gap_fixes;
pub mod browser_tool;
pub mod canvas;
pub mod catalogue;
pub mod chapters;
pub mod command;
pub mod delegate;
pub mod discovery;
pub mod files;
pub mod fit;
pub mod inspect;
pub mod knowledge;
pub mod locations;
pub mod manage;
pub mod profiles;
pub mod records;
pub mod result;
pub mod screenshot;
pub mod settings;
pub mod sleep;
pub mod ssrf;
pub mod surface;
pub mod syntax;
pub mod tasks;
pub mod text;
pub mod thread_delete;
pub mod thread_fork;
pub mod thread_list;
pub mod thread_read;
pub mod thread_regex;
pub mod thread_send;
pub mod user_attach;
pub mod user_click;
pub mod user_press;
pub mod user_type;
pub mod validate;
pub mod web;
pub mod web_vault;

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::future::BoxFuture;
use serde_json::{Value, json};

use crate::action_wire::{ActionQuestion, assert_exact_keys, validate_action_question};
use crate::contract::{
    ActionAnswerSource, HarnessActionAnswer, HarnessActionChoice, MODEL_TOOL_RESULT_BUDGET_BYTES,
    ToolAvailability, ToolAvailabilityState, ToolDecl, ToolDetail, ToolExecutionScope,
    ToolExecutionScopeKind, ToolSummary,
};
use crate::ports::{ToolCallOrigin, ToolExecCtx, ToolExecOutcome, ToolPolicy, ToolRuntime};

use catalogue::{ENTRIES, Entry, Group};
use result::ToolFailure;
use settings::ToolSettings;
use web::WebKeys;

/// The creator identity captured when a browser or canvas entry is first started. Entries keep
/// this value for their whole lifetime: later navigate/draw/view actions must not move an
/// instance to the thread that happened to use it most recently.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct InstanceOwner {
    /// The conversation that created the entry; empty for manual/sessionless creation.
    pub thread_id: String,
    /// The model tool call that created the entry; empty for manual/sessionless creation.
    pub call_id: String,
    /// The scheduler/run scope that created the entry; empty for manual/sessionless creation.
    pub run_scope: String,
}

impl InstanceOwner {
    /// Capture ownership from one dispatch context. REST/manual calls deliberately produce the
    /// empty owner even though they carry a generated call id: they have no segment to join.
    #[must_use]
    pub fn from_ctx(ctx: &ToolExecCtx) -> Self {
        if ctx.origin == ToolCallOrigin::Manual || ctx.session_id.is_none() {
            return Self::default();
        }

        Self {
            thread_id: ctx.thread_id.clone(),
            call_id: ctx.call_id.clone(),
            run_scope: ctx.run_scope.clone(),
        }
    }

    /// Whether this entry belongs to any thread in the caller-supplied deletion set. Unowned
    /// entries never match, so thread deletion cannot accidentally remove manual instances.
    #[must_use]
    pub fn belongs_to(&self, thread_ids: &std::collections::HashSet<String>) -> bool {
        !self.thread_id.is_empty() && thread_ids.contains(&self.thread_id)
    }
}

/// `harnesses/core.ts:69` `CORE_TOOL_SESSION_HINT` - the one sentence a client prints for
/// a session-bound row.
pub const CORE_TOOL_SESSION_HINT: &str =
    "Runs inside a session harness: send a sessionId with the call.";
/// The vault artifact that supplies the default Exa search credential.
pub const WEBSEARCH_CREDENTIAL_SOURCE: &str = web::WEBSEARCH_CREDENTIAL_SOURCE;
/// The enabled search row's invocation-time answer when no vault key exists.
pub const WEBSEARCH_UNCONFIGURED_HINT: &str = web::WEBSEARCH_UNCONFIGURED_HINT;
/// `harnesses/webfetch.ts:40` `WEBFETCH_ENVIRONMENT`.
pub const WEBFETCH_ENVIRONMENT: [&str; 2] = ["EXA_API_KEY", "LINKUP_API_KEY"];
/// `harnesses/webfetch.ts:44` `WEBFETCH_UNCONFIGURED_HINT`.
pub const WEBFETCH_UNCONFIGURED_HINT: &str = "Web fetch is not enabled on this server. Set `webfetch: true` (optionally with EXA_API_KEY or LINKUP_API_KEY for a hosted provider) and restart the harness server; the native provider needs no key.";
/// The dependency hint used when a caller supplies no browser posture. The `screenshot` row's hint
/// AND its dispatch refusal are this one string.
pub const BROWSER_UNCONFIGURED_HINT: &str = screenshot::BROWSER_UNCONFIGURED_HINT;

/// The four catalogue rows whose registration and availability are the DEPLOYMENT's canvas
/// posture (`activation: 'canvas'` in the TS registration literals): the three rows of the
/// canvas family (W11/T22). ONE list, so the registration gate and the availability
/// branch can never disagree about which rows the posture decides.
pub const CANVAS_ROWS: [&str; 3] = ["canvas", "userDraw", "userView"];

/// The canvas family's unconfigured hint (the A4 discipline: the row's hint AND the
/// dispatch refusal are one string), adapted to the Rust env surface.
pub const CANVAS_UNCONFIGURED_HINT: &str = canvas::CANVAS_UNCONFIGURED_HINT;
/// The canvas family's enabled hint.
pub const CANVAS_ENABLED_HINT: &str = canvas::CANVAS_ENABLED_HINT;
/// `userView`'s engine-posture hint: the look door's availability composes the canvas posture
/// with the renderer's launch target (see [`canvas_engine_configured`]).
pub const CANVAS_VIEW_UNCONFIGURED_HINT: &str = canvas::CANVAS_VIEW_UNCONFIGURED_HINT;

/// The four catalogue rows whose registration and availability are the DEPLOYMENT's browser
/// posture (`activation: 'browser'` in the TS registration literals): `screenshot` (W3), the
/// original instance rows (W4), and the S3/S9 `userPress`/`userAttach` doors. ONE list, so the
/// registration gate and the availability branch can never disagree about which rows the posture
/// decides.
pub const BROWSER_ROWS: [&str; 6] = [
    "screenshot",
    "browser",
    "userClick",
    "userType",
    "userPress",
    "userAttach",
];

/// `toolCancel.tool.ts:13` `TOOL_CANCEL_NAME` — the one spelling of the control, shared
/// by the launch-round intercept (`src/turn.rs`) and the declaration window.
pub const TOOL_CANCEL_NAME: &str = "toolCancel";

/// The baseline entry's own throw (`toolCancel.tool.ts:88-92`): the registry-level door
/// carries it verbatim, because the control belongs to the OWNING RUN's launch round
/// (`src/turn.rs`'s intercept) and a manual/registry call has no run to release from.
pub const TOOL_CANCEL_BASELINE_THROW: &str = "toolCancel requires the harness run that owns the pending call; call it from a model tool call.";

/// The model-facing DECLARATION of `toolCancel` for the pending-only window (W5b-ii):
/// the catalogue row's canonical text plus the reserved `async` switch advertised on the
/// copy ONLY (`offerDeclarations`, `harness.ts:8027-8043` — the switch is INERT on this
/// row: the control answers inline and never schedules). `None` when the catalogue row
/// is gone or its schema will not parse, which cannot happen on a generated table.
#[must_use]
pub fn pending_cancel_declaration() -> Option<(String, Option<Value>)> {
    let entry = catalogue::find("toolCancel")?;
    let mut parameters = serde_json::from_str::<Value>(entry.parameters_json).ok()?;

    // `withToolAsyncSwitch` (`core/tool.ts`): the reserved per-call key is added to the
    // model-facing copy and never to `definition.parameters` — a second property there
    // would break the single-property rule. The row does not declare `async` itself, so
    // the insert is unconditional in practice; `entry` guards a hand-edited table.
    if let Some(properties) = parameters
        .get_mut("properties")
        .and_then(Value::as_object_mut)
    {
        properties
            .entry("async".to_owned())
            .or_insert_with(|| json!({ "type": "boolean" }));
    }

    Some((entry.description.to_owned(), Some(parameters)))
}

/// THE DECLARED BACKGROUND MODE OF EACH CATALOGUE NAME (W5b-i side-table).
///
/// TS carries the mode ON the definition (`tool({ mode })`, `effectiveToolMode`,
/// `harness.ts:2268-2269`); this crate's generated [`catalogue::Entry`] rows carry no mode
/// field and the catalogue/contract files are frozen for this wave, so the mode lives HERE:
/// a name-to-mode side-table the turn loop's mode precedence (step 2,
/// `harness.ts:13424-13427`) reads through [`declared_tool_mode`]. An explicit per-call
/// `async` switch (step 1) still beats everything, and `DEFAULT_TOOL_MODE` ('sync') is the
/// answer for every name the table does not list.
///
/// EVERY EXECUTABLE TOOL IN THIS BUILD IS SYNC, with the TWO declared-async exceptions W7/W7b
/// flipped: `delegate` registers with mode 'async' (`delegate.tool.ts` `registration` — a
/// delegation is a whole child run, so the parent must stay free and the completion triggers
/// its own turn), and `threadFork` joins the table in W7b (`threadFork.tool.ts:133`
/// `mode: 'async'` — the branch is detached background work whose completion wakes the
/// requester, and a fork must never hold its origin's batch: the ONE route into the sync
/// group is an explicit per-call `async: false`, which the launch round's mode precedence
/// reads before this table). A sync name is its absence, and `declared_tool_mode("sleep")`
/// answering `false` IS the registration. The table is the only carrier that changes, never
/// `catalogue.rs` or `contract.rs`.
///
/// THE LONE-DELEGATE REFINEMENT reads this same table as its baseline marker (TS's
/// `rankProjectedDefinitions.has(definition)`, `harness.ts:13432-13440`): a name the side table
/// lists is a BASELINE row, and the launch round's step-3 refinement may flip a LONE async-resolving
/// `delegate` call to sync (`src/turn.rs`'s mode precedence). The refinement is delegate-NAMED
/// (`harness.ts:13436-13440` checks the call's name), so a lone `threadFork` is never flipped —
/// a branch is the one background shape whose whole point is that the requester keeps running.
pub(crate) static DECLARED_ASYNC_TOOLS: &[&str] = &["delegate", "threadFork"];

/// Step 2 of the mode precedence: the mode a name's DECLARATION carries, `false` (sync)
/// for every name this build executes. A name that is not registered answers `false` too —
/// an unknown name never reaches the scheduler (the launch gate answers it inline), and
/// the honest default is the crate-wide one.
#[must_use]
pub(crate) fn declared_tool_mode(name: &str) -> bool {
    DECLARED_ASYNC_TOOLS.contains(&name)
}

/// Whether the name's declared schema OWNS an `async` property (`readCallAsyncSwitch`'s
/// definition check, `harness.ts:1294`): when it does, the reserved per-call switch yields
/// to the tool's own argument and the launch loop reads "no switch". Tolerant — an
/// unparseable schema owns nothing, the same posture as every other schema read here.
#[must_use]
pub(crate) fn tool_declares_async_parameter(name: &str) -> bool {
    let Some(entry) = catalogue::find(name) else {
        return false;
    };

    serde_json::from_str::<Value>(entry.parameters_json).is_ok_and(|schema| {
        schema
            .get("properties")
            .and_then(Value::as_object)
            .is_some_and(|properties| properties.contains_key("async"))
    })
}

/// The catalogue rows this build lists but cannot execute, each with the capability the
/// model is missing (`knowledge.md` "Catalogued-only tools").
///
/// The first thirteen are ALL session-scoped: every one of them mutates or reads the live
/// registry, a per-session record store, the agent roster, or another conversation - none of
/// which the tool-runtime seam reaches. A created tool's body is the same story (`T3` registers
/// declarations, it cannot compile a body).
///
/// R2 (2026-12-20) added the nine rows the catalogue re-sync brought in: `knowledge` and
/// `sleep` (joined the manifest on 2026-11-27) and the seven browser/canvas rows the
/// underload harness grew 2026-11-28/29/30 (`screenshot`, `browser`, `userClick`, `userType`,
/// `canvas`, `userDraw`, `userView`). None has a Rust runtime here - the canvas scenes and the
/// run-waking timer are all ports this build has not made - so each is registered ABSENT
/// exactly like the fourteen: never seeded, never declared, and the LISTED rows carry the same
/// refusal sentence `dispatch` answers with.
///
/// W3 (2026-12-20) REMOVED `screenshot` from this list: the browser engine landed and the row
/// is now Live when `Options.browser` is present, Unconfigured (with the browser hint) when it
/// is not. W4 (2026-12-20) REMOVED the other three browser rows (`browser`, `userClick`,
/// `userType`) the same way — the instance registry, the interaction verbs and the three doors
/// landed; the canvas rows (`canvas`, `userDraw`, `userView`) stay Absent until the canvas wave.
///
/// W5b-ii (2026-12-20) REMOVED `toolCancel` and `sleep`: the turn-loop scheduler landed
/// (`src/scheduler.rs`, W5b-i), so the cancellation control now has the board it releases
/// and the run-waking timer has its runtime. `toolCancel` answers from the owning run's
/// launch-round intercept (`src/turn.rs`; the registry-level dispatch arm carries the
/// baseline entry's throw), and `sleep` is the sync-mode door in `src/tools/sleep.rs`.
///
/// W6/T14 (2026-12-20) REMOVED `agentManage` and `agentResult`: the invocation ledger landed
/// (`src/store/session.rs` — the ring, its hooks in the turn loop and its durable
/// `core.agentResults` half), so both session-bound doors are Live and answer through the
/// `AgentRuns` seam their catalogue rows are session-bound to.
///
/// W7/T15 (2026-12-21) REMOVED `delegate`: the nested-run host landed (`src/tools/delegate.rs` +
/// `store/turns.rs`'s `SessionDelegationHost`), so the delegation door is Live. It is declared
/// iff the session's roster declares delegation (the `ToolPolicy::subagents` non-empty, the
/// `ranks_declare_delegation` posture) and refused with the rank rule's own wording otherwise.
///
/// W7b/T16 (2026-12-21) REMOVED `threadFork`: the branch runtime landed (`src/tools/thread_fork.rs`,
/// `store/turns.rs`'s `begin_branch`/`await_branch` and `src/turn.rs`'s fork control arm), so the
/// fork door is Live and declared ASYNC (`DECLARED_ASYNC_TOOLS`): the branch is detached background
/// work, and the ONLY route into a sync batch is an explicit per-call `async: false`.
///
/// W8/T17 (2026-12-21) REMOVED `threadRead` and `threadList`: the thread-record vocabulary landed
/// (`src/store/threads.rs`'s roster/family/address resolver, the record's `stopReason`/`epoch`/
/// `inactive` fields and the turn loop's terminalization writers), so both read doors are Live and
/// answer through the `AgentRuns` seam their session-bound rows ride (`src/tools/thread_list.rs`,
/// `src/tools/thread_read.rs`).
///
/// W8b/T18 (2026-12-21) REMOVED `threadSend` AND LANDED `threadDelete` — the write runtime
/// (`src/store/threads.rs`: the ordered delivery chain, the soft-delete writer, the invocation
/// hiding and the retire-oldest cap), the two doors (`src/tools/thread_send.rs`,
/// `src/tools/thread_delete.rs`) and the 46th catalogue row (`threadDelete`, the first legitimate
/// `catalogue.rs` addition of the migration — `UNLISTED` gains its fifth member). `threadDelete`
/// was never ON this list before: it was unported entirely, so the removal reads as a straight
/// drop with the one addition the wave's own row made executable on arrival.
///
/// W9a/T19 (2026-12-21) REMOVED `records`, `profiles`, `chapters` AND `locations`: the record
/// engine landed (`src/store/records.rs` — the whole store per session: the four built-in
/// collections plus `define`d ones, the ONE id counter, the per-collection change windows,
/// CAS/`mergeDisjoint`, the byte budgets and the delivery clamp), so the four doors are Live
/// and answer through the `AgentRuns` seam (`src/tools/{records,profiles,chapters,locations}.rs`).
/// W10/T21 (2026-12-21) REMOVED `knowledge`: the deployment-scoped knowledge base landed
/// (`src/store/knowledge.rs` — the engine, the `<root>/harness/knowledge/` file store and the
/// `Store`-mounted base), so the door is Live and answers through the `AgentRuns` seam
/// (`src/tools/knowledge.rs`) — the same seam the record family rides. Five remain.
///
/// W11/T22 (2026-12-21) REMOVED `canvas`, `userDraw` AND `userView`: the canvas family
/// landed (`src/tools/canvas/**` — the scene model, the SVG projection, the per-session
/// registry, the renderer seam and the three doors), so all three rows are Live when
/// `Options.canvas` is present and Unconfigured (with the env-naming hint) when it is not
/// — the browser family's gated-row pattern. TWO remain: the staged pair.
const MISSING_CAPABILITY: [(&str, &str); 2] = [
    (
        "toolRegistry",
        "compiling and registering a tool from editable source (the runtime compiler)",
    ),
    (
        "toolCreate",
        "authoring a new tool body at runtime (the runtime compiler)",
    ),
];

/// The capability one catalogued-only row is missing, or `None` when this build can execute the name.
///
/// A4: this is the single lookup for BOTH halves of the promise. `dispatch` refuses a call with
/// [`missing_capability_hint`], and `availability_of` puts the very same sentence in the advertised
/// row's `availability.hint`, so `GET /v1/harness/tools` and a call to that tool can never answer with
/// two different stories about the same name (the audit finding this closes).
#[must_use]
pub fn missing_capability(name: &str) -> Option<&'static str> {
    MISSING_CAPABILITY
        .iter()
        .find(|(entry, _)| *entry == name)
        .map(|(_, capability)| *capability)
}

/// The sentence the runtime emits for one catalogued-only name, or `None` for an executable one.
///
/// Kept as ONE function rather than two copies of the string: the row's hint and the execution refusal
/// are the same fact, and the pin in `tests/tools.rs` compares them directly.
#[must_use]
pub fn missing_capability_hint(name: &str) -> Option<String> {
    missing_capability(name).map(|capability| {
        format!(
            "this server does not support {capability}, so \"{name}\" cannot run here. The capability \
             is on the port list; use the tools that are executable to make progress."
        )
    })
}

/// How one catalogue row participates in THIS deployment's LIVE registry.
///
/// THE LIVE INVENTORY IS NOT THE STATIC TABLE. Underload's `listTools()` walks the registry the
/// harness actually built: a name this build cannot execute, or a conditional row whose provider is
/// not configured, is simply not there. The management inventory therefore needs this three-way
/// answer rather than the old "catalogue row exists, so call it enabled" rule (T15-F3).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Registration {
    /// Executable here and configured (or unconditional): underload would have registered it.
    Live,
    /// Deliberately LISTED but unusable until its supplied posture changes (`fetch` when switched
    /// off, or a synthetic caller-owned `Options` with no browser/canvas posture). The toolbox
    /// keeps the row and states its availability; management keeps it too but never calls it enabled.
    Unconfigured,
    /// Never registered in this build because the capability is missing (`MISSING_CAPABILITY`).
    /// The live inventory omits it and `toolManage details/source` answer "not registered" - the
    /// same answer underload gives a name absent from its registry.
    Absent,
}

/// The registration state of one catalogue row for a deployment's options.
///
/// Kept a free function so `tools/manage.rs` can ask the question without owning a `ToolRegistry`
/// (the runtime passes its `Options`); [`ToolRegistry::registration_of`] delegates to it.
#[must_use]
pub fn registration_of(options: &Options, entry: &Entry) -> Registration {
    if missing_capability(entry.name).is_some() {
        return Registration::Absent;
    }

    // Search is registered independently of its optional provider key. A keyless server still
    // offers the tool; `web::search` reports the missing dependency at invocation time. `fetch`
    // keeps its explicit deployment switch.
    if entry.group == Group::WebFetch && !options.fetch_enabled {
        return Registration::Unconfigured;
    }

    // THE BROWSER ROWS (W3/W4): production always supplies `Options.browser`; `None` is a
    // synthetic/library posture or an unusable dependency setting. A missing binary remains an
    // invocation-time dependency error and does not unregister the row.
    if BROWSER_ROWS.contains(&entry.name) && options.browser.is_none() {
        return Registration::Unconfigured;
    }

    // THE CANVAS ROWS (W11/T22): production always supplies `Options.canvas`; `None` is a
    // synthetic/library posture or an unusable dependency setting. `userView` availability still
    // composes that posture with the renderer launch target ([`canvas_engine_configured`]).
    if CANVAS_ROWS.contains(&entry.name) && options.canvas.is_none() {
        return Registration::Unconfigured;
    }

    Registration::Live
}

/// Whether the canvas renderer's engine is launchable from this deployment's posture: a
/// launch target on the canvas posture (endpoint or executable — a canvas-only
/// deployment points at a running Chromium), OR the deployment's own browser posture
/// (the same machine the renderer's spine auto-detects on). Checked SYNCHRONOUSLY — the
/// engine itself launches nothing until the first `userView` render.
#[must_use]
pub fn canvas_engine_configured(options: &Options) -> bool {
    options
        .canvas
        .as_ref()
        .is_some_and(|canvas| canvas.endpoint.is_some() || canvas.executable.is_some())
        || options.browser.is_some()
}

/// The model-facing description of a catalogue row: the canonical metadata text, plus the host's
/// own availability caveat where this build implements only part of the declared contract.
///
/// WHY THIS DOES NOT EDIT THE CATALOGUE: `Entry::description` is the exact mirror of the TypeScript
/// manifest, and the operator surfaces (`GET /tools`, `toolManage details`) must keep showing that
/// canonical contract. The model is offered a DECLARATION, which is this host's statement of what
/// it can actually run, so the caveat is appended to that copy only (`ToolRuntime::declarations`,
/// `toolRequest` rows).
#[must_use]
pub fn model_description(name: &str, canonical: &str) -> String {
    match host_caveat(name) {
        Some(caveat) => format!("{canonical}\n\n{caveat}"),
        None => canonical.to_owned(),
    }
}

/// The host-availability sentence appended to a model-visible declaration when this build runs only
/// part of the entry's advertised contract (T15-F5).
///
/// `toolManage` is the one executable row with this shape: its four READ operations and the byte
/// window run here, while `create`/`update`/`reload` and `path` resolution need the editable-source
/// compiler this crate does not embed. The sentence names both halves so a model does not read the
/// mirrored advertisement as a promise this server can keep.
#[must_use]
pub fn host_caveat(name: &str) -> Option<&'static str> {
    (name == "toolManage").then_some(
        "Host availability: this server executes only the `list`, `details`, `source` and `path` \
         operations (including their byte windows). `create`, `update`, `reload` and `path` \
         resolution require the editable-source compiler, which this Rust build does not embed, so \
         they refuse without changing anything.",
    )
}

/// The knobs a deployment decides, resolved when the registry is BUILT.
/// The default Exa key/endpoint are read from the generated vault artifact
/// at that point; `.env` and process settings supply unrelated harness
/// configuration and the endpoint override only.
#[derive(Clone, Debug)]
pub struct Options {
    /// The provider credentials `search`/`fetch` may use.
    pub web_keys: WebKeys,
    /// Whether this deployment asked for `fetch` at all (`webfetch: true` in TS). The
    /// native provider needs no key, so the shipped default is enabled.
    pub fetch_enabled: bool,
    /// The directory whose per-session subfolder a `download` may write into — pass
    /// [`crate::persistence::sessions_dir(root)`], because that is the directory the journal owns
    /// and `delete_session` removes. `None` is a harness with no session store, and `download`
    /// refuses that case BEFORE transferring anything ([`web::DOWNLOAD_SESSION_REQUIRED`]).
    ///
    /// This is the crate's shape of the reference host's `downloadsDirectory` supply
    /// (`tools/webdownload/download.tool.ts:294-311`): the SERVER chooses the folder, the tool never
    /// guesses one, and a session's bytes are removed with the session.
    pub downloads_root: Option<PathBuf>,
    /// The DEPLOYMENT-WIDE tool switch (`tools/settings.rs`, `tool-settings.ts` R3).
    ///
    /// A rootless handle is the library/test posture and allows every name; `build_runtime` supplies
    /// [`ToolSettings::at`] so a switch made over `PATCH {root}/tools/{id}` reaches an already-running
    /// session's very next declaration without a rebuild (`harness.ts` "THREE consumers, one
    /// predicate").
    pub tool_settings: ToolSettings,
    /// The browser dependency posture (T10/W2): production constructs it from the remaining
    /// `HARNESS_BROWSER_*` settings; executable/endpoint are optional. `None` is a synthetic/library
    /// posture. The tool waves consume it through
    /// [`crate::tools::browser`]: W3's `screenshot` arm reads it for the capture posture,
    /// W4/R9's six browser rows gate on it (`BROWSER_ROWS`), and the `ToolRegistry` builds
    /// its per-session browser host map ([`crate::tools::browser::BrowserHostMap`], W4b)
    /// from it when present.
    pub browser: Option<crate::config::BrowserOptions>,
    /// The canvas dependency posture (T22/W11): production constructs it from the remaining
    /// `HARNESS_CANVAS_*` settings; launch target is optional. `None` is a synthetic/library
    /// posture. The three canvas rows gate on
    /// it (`CANVAS_ROWS`), and the `ToolRegistry` builds its per-session canvas registry
    /// map ([`crate::tools::canvas::CanvasHostMap`], the W4b precedent) from it when
    /// present. A canvas-only deployment points the renderer at a running Chromium
    /// through the posture's `endpoint`/`executable`; the W2 launch spine is reused.
    pub canvas: Option<crate::config::CanvasOptions>,
}

impl Default for Options {
    /// Reads the vault-backed web defaults and the remaining harness environment
    /// exactly once, at construction.
    fn default() -> Self {
        Self {
            web_keys: WebKeys::from_environment(),
            fetch_enabled: true,
            downloads_root: None,
            tool_settings: ToolSettings::default(),
            browser: crate::config::BrowserOptions::from_environment(),
            canvas: crate::config::CanvasOptions::from_environment(),
        }
    }
}

/// The catalogue and its executable half, shared by every session as one `Arc`.
pub struct ToolRegistry {
    options: Options,
    /// One pooled HTTP client for every network tool (TS builds a fresh `fetch` per
    /// call; pooling is the Rust equivalent of the keep-alive the TS runtime gets from
    /// Node's global agent).
    client: reqwest::Client,
    /// The browser host map the six browser rows drive (W4/W4b/R9): `Some` exactly when
    /// `options.browser` is present (or a caller hands a map to
    /// [`ToolRegistry::with_browser_hosts`]) — the same condition that keeps the four
    /// browser rows registered. The map owns the deployment-global one-shot pool PLUS one
    /// instance registry PER SESSION (TS `createBrowserInstanceRegistry` per harness): the
    /// dispatch arms resolve the CALLING session's registry from `ToolExecCtx.session_id`,
    /// and the store wires each session's tool contexts to its registry-bound host. `None`
    /// is the zero-behaviour-change posture: no map, no launcher, nothing constructed. The
    /// doors are generic over the launcher, so the stub-backed tests drive their bodies
    /// directly.
    browser_hosts: Option<Arc<browser::BrowserHostMap>>,
    /// The per-session canvas registry map (W11/T22, the W4b precedent): `Some` exactly
    /// when `options.canvas` is present (or a caller hands a map to
    /// [`ToolRegistry::with_canvas_hosts`]) — the same condition that keeps the three
    /// canvas rows registered. The dispatch's canvas arms resolve the CALLING session's
    /// registry from it; the store wires the session-delete disposal hook to it. `None`
    /// is the zero-behaviour-change posture: no map, nothing constructed.
    canvas_hosts: Option<Arc<canvas::CanvasHostMap>>,
}

impl Default for ToolRegistry {
    fn default() -> Self {
        Self::new_inner(Options::default(), None, None)
    }
}

impl ToolRegistry {
    /// A registry over the current environment (`createToolCatalogue()` with no explicit
    /// websearch/webfetch entry).
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::new(Self::new_inner(Options::default(), None, None))
    }

    /// A registry with the credentials and the `fetch` switch named by the caller - the
    /// seam tests and a `.env`-loading host need, because "construct after the
    /// environment" is a rule a library cannot enforce by itself.
    #[must_use]
    pub fn with_options(options: Options) -> Arc<Self> {
        Arc::new(Self::new_inner(options, None, None))
    }

    /// A registry whose browser host map is the CALLER'S (W4b's test seam and any host
    /// that brings its own seams): `Some(map)` replaces the internal production build, so
    /// the dispatch's instance arms and the store-wired hosts run over scripted launcher/
    /// engine seams. The registration gate stays [`Options::browser`]'s — a map without
    /// the posture keeps the six rows Unconfigured, exactly as before.
    #[must_use]
    pub fn with_browser_hosts(
        options: Options,
        browser_hosts: Option<Arc<browser::BrowserHostMap>>,
    ) -> Arc<Self> {
        Arc::new(Self::new_inner(options, browser_hosts, None))
    }

    /// The browser host map this registry dispatches through (W4b), for the runtime build
    /// to hand the store (`Store::set_browser_hosts`): ONE map, so the dispatch's per-
    /// session registry resolution and the store's per-session host wiring are the same
    /// registries. `None` is the no-browser posture.
    #[must_use]
    pub fn browser_hosts(&self) -> Option<&Arc<browser::BrowserHostMap>> {
        self.browser_hosts.as_ref()
    }

    /// A registry whose canvas registry map is the CALLER'S (W11's test seam and any host
    /// that brings its own seams): `Some(map)` replaces the internal production build, so
    /// the dispatch's canvas arms run over a scripted renderer. The registration gate stays
    /// [`Options::canvas`]'s — a map without the posture keeps the three rows
    /// Unconfigured, exactly as before.
    #[must_use]
    pub fn with_canvas_hosts(
        options: Options,
        canvas_hosts: Option<Arc<canvas::CanvasHostMap>>,
    ) -> Arc<Self> {
        Arc::new(Self::new_inner(options, None, canvas_hosts))
    }

    /// The canvas registry map this registry dispatches through (W11), for the runtime
    /// build to hand the store (`Store::set_canvas_hosts`) — the session-delete disposal
    /// hook and the dispatch's canvas arms are the same registries. `None` is the
    /// no-canvas posture.
    #[must_use]
    pub fn canvas_hosts(&self) -> Option<&Arc<canvas::CanvasHostMap>> {
        self.canvas_hosts.as_ref()
    }

    /// The shared construction path: one HTTP client with a connect timeout, so a dead
    /// provider cannot park a turn indefinitely. `browser_hosts` is the caller's map
    /// ([`ToolRegistry::with_browser_hosts`], the W4b test seam); `None` builds the
    /// production map from `options.browser`. `canvas_hosts` is the W11 analogue.
    fn new_inner(
        options: Options,
        browser_hosts: Option<Arc<browser::BrowserHostMap>>,
        canvas_hosts: Option<Arc<canvas::CanvasHostMap>>,
    ) -> Self {
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .redirect(reqwest::redirect::Policy::limited(5))
            .build()
            .unwrap_or_default();

        // THE BROWSER HOST MAP (W4/W4b): built from the SAME dependency posture the capture
        // engine reads. Production always supplies it; construction launches nothing (a Chromium
        // appears at the first `start`), so the synthetic absent posture pays nothing. THE CAP: `BrowserOptions` carries no `maxInstances` knob (the TS
        // `BrowserToolConfiguration.maxInstances` default), so the engine's documented
        // default (4) stands — reported as the wave's config drift.
        let browser_hosts = browser_hosts.or_else(|| {
            options
                .browser
                .as_ref()
                .map(|browser| Arc::new(browser::BrowserHostMap::new(browser)))
        });

        // THE CANVAS REGISTRY MAP (W11/T22): built from the SAME posture the three rows gate on.
        // Production always supplies it; construction launches nothing — each minted registry
        // builds its default renderer lazily on its FIRST render — so the synthetic absent posture
        // pays nothing.
        let canvas_hosts = canvas_hosts.or_else(|| {
            options
                .canvas
                .as_ref()
                .map(|canvas| Arc::new(canvas::CanvasHostMap::new(canvas)))
        });

        Self {
            options,
            client,
            browser_hosts,
            canvas_hosts,
        }
    }

    /// Whether the model is configured to summarize by delegation; carried so a later
    /// stage that adds an agent-runner seam can hand `textSummarize` its summarizer
    /// without changing this type's constructor.
    #[must_use]
    pub fn options(&self) -> &Options {
        &self.options
    }

    /// The availability state of one row, or `None` when the row has nothing to add
    /// (`harnesses/core.ts:88`, `harnesses/{websearch,webfetch}.ts:54-70`).
    ///
    /// A4 — A CATALOGUED-ONLY ROW IS HONEST ABOUT WHAT IT CANNOT DO: the `?availability=` filter is a
    /// two-value closed enum (`api.ts` `available` / `unconfigured`), so "listed but not executable"
    /// cannot be a third STATE without inventing a wire value the contract does not carry. The state
    /// therefore stays `available` — and the sentence the runtime answers a CALL with moves into the
    /// row's `availability.hint`, which is the field that exists to say exactly this. A client reading
    /// the row now learns the same thing it would learn from calling it.
    #[must_use]
    pub fn availability_of(&self, entry: &Entry) -> Option<ToolAvailability> {
        availability_of(&self.options, entry)
    }

    /// The live-registration state of one row (T15-F3): see [`Registration`].
    #[must_use]
    pub fn registration_of(&self, entry: &Entry) -> Registration {
        registration_of(&self.options, entry)
    }

    /// The wire row of one catalogue entry (`toolSummaryOf`, `api-reads.ts:1023-1035`).
    #[must_use]
    pub fn summary_of(&self, entry: &Entry) -> ToolSummary {
        ToolSummary {
            name: entry.name.to_owned(),
            group: entry.group.display().to_owned(),
            description: entry.description.to_owned(),
            tags: entry.tags.iter().map(|tag| (*tag).to_owned()).collect(),
            visibility: entry.visibility,
            availability: self.availability_of(entry),
            session_bound: entry.session_bound,
        }
    }

    /// Every name this session may call: the always-declared core set (including keyless
    /// `search`), the explicitly enabled browser/canvas grants, `delegate` when the harness has
    /// subagents, and whatever the policy enables, declares, or created
    /// (`src/harness.ts`'s `declared()`, projected through [`ToolPolicy`]).
    #[must_use]
    pub fn declared_names(&self, policy: &ToolPolicy) -> Vec<String> {
        ENTRIES
            .iter()
            .filter(|entry| self.is_declared(entry, policy))
            .map(|entry| entry.name.to_owned())
            .collect()
    }

    /// The one rule, stated per row, for whether a model is offered this tool.
    ///
    /// A row this build CANNOT execute is never offered, whatever the policy enabled
    /// (`knowledge.md` "Catalogued-only tools"): TS's `declared()` comes from the live registry, and
    /// every name in [`MISSING_CAPABILITY`] is absent from this port's registry, so offering it
    /// would send the model a tool whose call can only fail. `toolRequest` answers from this list,
    /// so it cannot surface them either. `toolList` reports the LIVE registrations (the reference's
    /// `listTools()`): every name in [`MISSING_CAPABILITY`] is absent from that registry, so the
    /// inventory omits it too (T15-F3). An unconfigured environment row stays as a deliberate
    /// listing whose details row says `unconfigured` / `enabled: false`.
    ///
    /// R3: the DEPLOYMENT switch is filtered HERE as well, live from [`ToolSettings`], so a name the
    /// operator disabled stops being declared on an existing session's very next request with no
    /// rebuild (`harness.ts::declared`'s global filter). The row stays registered and stays listed;
    /// only the model's view changes.
    #[must_use]
    pub fn is_declared(&self, entry: &Entry, policy: &ToolPolicy) -> bool {
        is_declared_with(&self.options, entry, policy)
    }

    /// The CORE rule alone, with no operator switch and no session membership: the bootstrap pair,
    /// the core file tools, keyless `search`, enabled `fetch`, and `delegate` when the roster spans
    /// ranks (`toolbox.ts:188-238`, with this Rust build's default-on search refinement).
    ///
    /// Split out so the discovery port can answer the reference's `alreadyAvailable` from the same
    /// rule: `visibleCoreTools` does NOT consult the operator's deny list, so a denied core name must
    /// still reach discovery and be reported `forbidden` there (`harness.ts:4612`, `:4653-4659`).
    #[must_use]
    fn is_core_configured(&self, entry: &Entry, subagents: &[String]) -> bool {
        is_core_configured_with(&self.options, entry, subagents)
    }
}

/// The one declaration predicate, shared by the registry, the unknown-tool sentence and the tests
/// (T21-A3/A4): the live registration gate, then the operator deny, then the conversation switch,
/// then the core rule and the session's grants.
#[must_use]
pub fn is_declared_with(options: &Options, entry: &Entry, policy: &ToolPolicy) -> bool {
    // THE LIVE REGISTRATION GATE: a name this build cannot execute is absent from the registry, and
    // an environment row whose provider is not configured was never registered
    // (`harnesses/index.ts:195-218`). Neither may be offered, whatever the policy enabled (T15-F3) -
    // the union below is a GRANT, not a substitute for a registration.
    if registration_of(options, entry) != Registration::Live {
        return false;
    }

    // The operator's deny list outranks every grant below it (`tool-settings.ts` "HOW IT COMPOSES
    // WITH THE TWO PER-RUN GATES": all three must pass).
    if !options.tool_settings.enabled(entry.name) {
        return false;
    }

    // The conversation's own switch outranks the core configuration rule: a core declaration the
    // user switched off is not offered (`harness.ts::visibleCoreTools` `isToolWithheld`).
    if policy.withheld.iter().any(|name| name == entry.name) {
        return false;
    }

    if is_core_configured_with(options, entry, &policy.subagents) {
        return true;
    }

    policy
        .enabled
        .iter()
        .chain(policy.declared.iter())
        .chain(policy.created.iter())
        .any(|name| name == entry.name)
}

/// The core rule over a deployment's Options, kept free beside [`is_declared_with`] so the
/// unknown-tool sentence can answer without constructing a second registry.
#[must_use]
fn is_core_configured_with(options: &Options, entry: &Entry, subagents: &[String]) -> bool {
    if MISSING_CAPABILITY
        .iter()
        .any(|(name, _)| *name == entry.name)
    {
        return false;
    }

    // The bootstrap pair and the session plan ride EVERY request
    // (`toolbox.ts:188-190` `CORE_TOOL_NAMES`), as do the core file tools
    // (`toolbox.ts:197-201` `CORE_PRESET_TOOL_NAMES`).
    if crate::registry::presets::CORE_TOOL_NAMES.contains(&entry.name)
        || crate::registry::presets::CORE_PRESET_TOOL_NAMES.contains(&entry.name)
    {
        return true;
    }

    // `delegate` is declared only where the harness has subagents (`toolbox.ts:228-233`). W7
    // flipped the row: the nested-run runtime landed (`src/tools/delegate.rs`), so this gate IS
    // the activation posture — a roster with a strictly-lower-ranked peer declares it (the live
    // declaration carries the legal-targets enum, re-minted per request at
    // `store/tools.rs`'s `declarations_for`), and a flat roster keeps it unregistered.
    if entry.name == crate::registry::presets::DELEGATE_TOOL_NAME {
        return !subagents.is_empty();
    }

    // W8/T17: the thread READ doors are declared like the rest of the core set. TS activates the
    // group lazily (`activation: 'threads'` — the first createThread registers, and "once
    // registered they stay"), and in practice every session of this build holds conversations by
    // the time a model asks (default conversations, delegated children, REST-created threads), so
    // the per-request read needs no activation table — the brief's stated posture. W8b extended
    // the rule to the WRITE pair: `threadSend`/`threadDelete` share the group's activation and
    // visibility, and the runtime this wave landed gates every call on arrival.
    if entry.name == "threadList"
        || entry.name == "threadRead"
        || entry.name == "threadSend"
        || entry.name == "threadDelete"
    {
        return true;
    }

    // Search is core whether or not an optional provider key is present. The body performs the
    // credential check at invocation and answers the existing provider instructions.
    if entry.name == "search" {
        return true;
    }

    if entry.name == "fetch" {
        return options.fetch_enabled;
    }

    // W3: `screenshot` is SEARCHABLE, not core — unlike `fetch`/`search` it never rides a
    // request's declarations by itself; the session reaches it through `toolRequest`/the seed.
    // Its Live/Unconfigured decision is `registration_of`'s; the fallthrough `false` below is
    // the whole declaration rule it needs.

    false
}

/// The availability state of one catalogue row for a deployment's options.
///
/// A free function so `tools/manage.rs` can add the state to an unconfigured inventory row without
/// owning a registry; [`ToolRegistry::availability_of`] delegates here.
#[must_use]
pub fn availability_of(options: &Options, entry: &Entry) -> Option<ToolAvailability> {
    match entry.group {
        Group::Core => {
            // THE BROWSER ROWS (W3/W4): production always supplies the dependency posture and is
            // Available with the unverified binary caveat. The Unconfigured branch is only a
            // synthetic caller-owned no-options posture; its hint and dispatch refusal remain one
            // string (`BROWSER_UNCONFIGURED_HINT`).
            if BROWSER_ROWS.contains(&entry.name) {
                // The remaining dependency settings exposed on the wire. The family enable switch
                // was removed and is deliberately absent here.
                let environment = Some(
                    ["HARNESS_BROWSER_EXECUTABLE", "HARNESS_BROWSER_ENDPOINT"]
                        .iter()
                        .map(|name| (*name).to_owned())
                        .collect(),
                );

                return Some(if options.browser.is_some() {
                    ToolAvailability {
                        state: ToolAvailabilityState::Available,
                        environment,
                        hint: Some(screenshot::BROWSER_ENABLED_HINT.to_owned()),
                    }
                } else {
                    ToolAvailability {
                        state: ToolAvailabilityState::Unconfigured,
                        environment,
                        hint: Some(BROWSER_UNCONFIGURED_HINT.to_owned()),
                    }
                });
            }

            // THE CANVAS ROWS (W11/T22): production always supplies the family posture. Drawing
            // rows are Available on that posture alone; `userView` ADDITIONALLY needs a launch
            // target (the canvas posture's own target, or the browser posture). The no-options
            // branch is synthetic/library-only; drawing needs no browser.
            if CANVAS_ROWS.contains(&entry.name) {
                // The remaining dependency settings exposed on the wire. The family enable switch
                // was removed and is deliberately absent here.
                let environment = Some(
                    [
                        "HARNESS_CANVAS_BROWSER_EXECUTABLE",
                        "HARNESS_CANVAS_BROWSER_ENDPOINT",
                    ]
                    .iter()
                    .map(|name| (*name).to_owned())
                    .collect(),
                );

                if entry.name == "userView" && !canvas_engine_configured(options) {
                    return Some(ToolAvailability {
                        state: ToolAvailabilityState::Unconfigured,
                        environment,
                        hint: Some(CANVAS_VIEW_UNCONFIGURED_HINT.to_owned()),
                    });
                }

                return Some(if options.canvas.is_some() {
                    ToolAvailability {
                        state: ToolAvailabilityState::Available,
                        environment,
                        hint: Some(CANVAS_ENABLED_HINT.to_owned()),
                    }
                } else {
                    ToolAvailability {
                        state: ToolAvailabilityState::Unconfigured,
                        environment,
                        hint: Some(CANVAS_UNCONFIGURED_HINT.to_owned()),
                    }
                });
            }

            Some(ToolAvailability {
                state: ToolAvailabilityState::Available,
                environment: None,
                // A4: a name with no implementation says so, instead of borrowing the session-bound
                // hint of a Core row that DOES run. `missing_capability_hint` is the same function
                // `dispatch` refuses with, which is what keeps the two answers identical.
                hint: Some(
                    missing_capability_hint(entry.name)
                        .unwrap_or_else(|| CORE_TOOL_SESSION_HINT.to_owned()),
                ),
            })
        }
        // Search is available by default. Its credential is vault data rather
        // than an environment variable, so the row deliberately names no
        // environment; a missing/unusable key remains an invocation-time
        // dependency error, not a catalogue state.
        Group::WebSearch => Some(ToolAvailability {
            state: ToolAvailabilityState::Available,
            environment: None,
            hint: None,
        }),
        Group::WebFetch => Some(if options.fetch_enabled {
            ToolAvailability {
                state: ToolAvailabilityState::Available,
                environment: Some(
                    WEBFETCH_ENVIRONMENT
                        .iter()
                        .map(|name| (*name).to_owned())
                        .collect(),
                ),
                hint: None,
            }
        } else {
            ToolAvailability {
                state: ToolAvailabilityState::Unconfigured,
                environment: Some(
                    WEBFETCH_ENVIRONMENT
                        .iter()
                        .map(|name| (*name).to_owned())
                        .collect(),
                ),
                hint: Some(WEBFETCH_UNCONFIGURED_HINT.to_owned()),
            }
        }),
        // A preset or an app tool with nothing to add omits `availability` rather than
        // repeating "available" (`api.test.ts:1155-1162`).
        Group::Package | Group::Harness => None,
    }
}

impl ToolRuntime for ToolRegistry {
    /// The declarations a model is offered, in catalogue order (never policy order, so a
    /// session that enabled the same two tools in the opposite order sends the same
    /// request bytes).
    fn declarations(&self, policy: &ToolPolicy) -> Vec<ToolDecl> {
        let declared = self.declared_names(policy);

        ENTRIES
            .iter()
            .filter(|entry| declared.iter().any(|name| name == entry.name))
            .map(|entry| ToolDecl {
                name: entry.name.to_owned(),
                // The MODEL-FACING copy: the canonical catalogue text plus this host's own
                // availability caveat where the build implements only part of the contract (T15-F5).
                // `Entry::description` itself is never edited, so the operator surfaces stay an
                // exact mirror of the TypeScript manifest.
                description: model_description(entry.name, entry.description),
                parameters: parse_schema(entry),
            })
            .collect()
    }

    /// Every row the SERVER lists, in the order `GET /tools` emits them. The five rows withheld
    /// here are the `listed: false` rows this table carries at `tool-manifest.ts:1446, 2219, 2265,
    /// 2379, 2410` (`threadDelete` joined the table in W8b/T18), exactly as
    /// `tools/descriptors.ts:290-328` withholds TS's five such runtime names from
    /// `RUNTIME_DESCRIPTORS`. `search`/`fetch` also carry the flag in the manifest and stay listed,
    /// in this build and in TS, whose server re-appends them through their own factories. They stay
    /// resolvable through [`catalogue::find`] for the session toolbox and the execution dispatch.
    fn summaries(&self) -> Vec<ToolSummary> {
        catalogue::listed_entries()
            .map(|entry| self.summary_of(entry))
            .collect()
    }

    /// Every row of the generated table, which is what a SESSION toolbox walks: TS's
    /// `sessionToolRowsOf` reads the live harness registry (`api-reads.ts:831-836`), and that
    /// registry holds the withheld rows as well — FIVE names in TS (`tool-manifest.ts:1446, 2219,
    /// 2265, 2379, 2410`), and all five exist as rows here since W8b ported `threadDelete`.
    fn catalogue_summaries(&self) -> Vec<ToolSummary> {
        ENTRIES.iter().map(|entry| self.summary_of(entry)).collect()
    }

    /// One row plus the two fields only the identified read carries: the argument schema
    /// and the execution gate (`harness-api.ts:654-665`).
    ///
    /// An unlisted row is `None` here, exactly like TS's `getToolOne`, which looks the name up in
    /// `coreEntries` (the listed runtime set) `?? catalogue.find(name)` and therefore 404s
    /// `threadRead` (`api.ts:1847`).
    fn detail(&self, name: &str) -> Option<ToolDetail> {
        if !catalogue::is_listed(name) {
            return None;
        }

        let entry = catalogue::find(name)?;

        Some(ToolDetail {
            summary: self.summary_of(entry),
            parameters: parse_schema(entry),
            execution: ToolExecutionScope {
                scope: if entry.session_bound {
                    ToolExecutionScopeKind::SessionRequired
                } else {
                    ToolExecutionScopeKind::Global
                },
                // Manual execution is the documented surface for every live entry
                // (`api-reads.ts:1206-1211`).
                manual: true,
            },
        })
    }

    /// R3: the deployment switch, read live (`harness.ts::isToolGloballyDisabled`). The default
    /// trait answer is "everything enabled", which is the library posture; this registry is the only
    /// implementation attached to a database root.
    fn globally_enabled(&self, name: &str) -> bool {
        self.options.tool_settings.enabled(name)
    }

    /// T15-F3: the live registration gate discovery and the toolbox seed read.
    ///
    /// A CREATED name has no catalogue row and is registered by its session, so it is left to the
    /// caller that owns the created ledger; only catalogue rows are decided here.
    fn is_registered(&self, name: &str) -> bool {
        catalogue::find(name).is_none_or(|entry| self.registration_of(entry) == Registration::Live)
    }

    /// The core names this deployment is CONFIGURED to declare, before any session membership and
    /// before the operator's switch (`harness.ts` `visibleCoreTools` reads no provider). The store
    /// intersects this with the frozen definition's `core_tools` to build `alreadyAvailable`.
    fn configured_core_names(&self, subagents: &[String]) -> Vec<String> {
        ENTRIES
            .iter()
            .filter(|entry| self.is_core_configured(entry, subagents))
            .map(|entry| entry.name.to_owned())
            .collect()
    }

    /// Runs one call, timed from entry to exit.
    fn execute(&self, ctx: ToolExecCtx) -> BoxFuture<'static, ToolExecOutcome> {
        // Only owned values cross the `await`: the registry itself is shared, so the
        // future must not borrow it. The declared set is computed HERE, while `self` is
        // still in scope, because `toolRequest` answers from it.
        let client = self.client.clone();
        let options = self.options.clone();
        // The browser host map (W4/W4b), cloned HERE for the same reason: the `'static`
        // future must not borrow `self` across the await.
        let browser_hosts = self.browser_hosts.clone();
        // The canvas registry map (W11/T22), cloned for the same reason.
        let canvas_hosts = self.canvas_hosts.clone();

        Box::pin(async move {
            let started = Instant::now();
            let name = ctx.name.clone();
            // The batch action form is the ONLY result delivered against the larger
            // `ACTION_BATCH_RESULT_BUDGET_BYTES` cap: ten free-text answers can legitimately
            // exceed 32 KiB. The form is read from the raw arguments before dispatch consumes
            // the context; every other call (including the legacy single question) keeps the
            // global 32 KiB budget, which is not moved.
            let action_batch = name == "actionRequest" && ctx.arguments.get("questions").is_some();
            let outcome = dispatch(
                &client,
                &options,
                browser_hosts.as_ref(),
                canvas_hosts.as_ref(),
                ctx,
            )
            .await;

            match outcome {
                Ok(value) => {
                    // THE P0 DELIVERY GATE (spec `2026-11-28-screenshot-tool.md` §2): a tool that
                    // attaches media past the download profile (20 MiB per attachment, 4 per call,
                    // 80 MiB total) fails the call with the reference's own sentence, exactly where
                    // the TS `toolMedia` throw lands in `deliverTask` - the summary never reaches
                    // the model, and the wrapped refusal is what it reads. Every other result -
                    // including every attachment-less tool - commits unchanged.
                    if let Some(message) = result::tool_media_cap_refusal(&value) {
                        return result::failed_outcome(&name, &message, started);
                    }

                    let budget = if action_batch {
                        crate::contract::ACTION_BATCH_RESULT_BUDGET_BYTES
                    } else {
                        crate::contract::MODEL_TOOL_RESULT_BUDGET_BYTES
                    };
                    result::completed_outcome_with_budget(value, started, budget)
                }
                Err(ToolFailure::Rejected(message)) => result::rejected_outcome(&message),
                Err(ToolFailure::Failed(message)) => {
                    result::failed_outcome(&name, &message, started)
                }
            }
        })
    }
}

/// Parses one entry's schema text. A generated row that failed to parse would be a build
/// bug, and the panic message names the tool so `cargo test` says which row to fix.
fn parse_schema(entry: &Entry) -> Option<Value> {
    Some(
        serde_json::from_str(entry.parameters_json).unwrap_or_else(|error| {
            panic!(
                "the generated schema for \"{}\" is not valid JSON: {error}",
                entry.name
            )
        }),
    )
}

/// The one call path: validate, resolve, dispatch, and classify every failure.
#[allow(clippy::too_many_arguments)]
async fn dispatch(
    client: &reqwest::Client,
    options: &Options,
    hosts: Option<&Arc<browser::BrowserHostMap>>,
    canvas_hosts: Option<&Arc<canvas::CanvasHostMap>>,
    ctx: ToolExecCtx,
) -> Result<Value, ToolFailure> {
    let rejected = |message: String| Err(ToolFailure::Rejected(message));
    // Capture creator metadata once per dispatch. The value is cloned only into the browser or
    // canvas start arm, so concurrent calls cannot share or overwrite an entry's owner.
    let instance_owner = InstanceOwner::from_ctx(&ctx);

    // ARGUMENTS: the runtime hands over parsed JSON; a non-object is a shape failure the
    // model can fix, and the schema is the thing to point at. THE TWO CARVE-OUTS:
    // `screenshot` keeps the `fetch` bare-string ergonomic (TS `index.ts:690-695` treats a
    // bare URL as `{url}`), `sleep` keeps its single-property bare-NUMBER unwrap
    // (`sleep.tool.ts:237-278`'s dual read: the model path's resolved arguments ARE the
    // bare number, so a number argument reaches its door, which wraps nothing), and W8b's
    // `threadDelete` keeps the SAME single-property bare-STRING unwrap its reference states
    // (`threadDelete.tool.ts:154-163`: `resolveToolParameters` unwraps a one-property tool's
    // arguments to the bare value on BOTH the model path and the direct `executeTool` path).
    let bare_string_source =
        (ctx.name == "screenshot" || ctx.name == "threadDelete") && ctx.arguments.is_string();
    let bare_number_source = ctx.name == "sleep" && ctx.arguments.is_number();

    if !(ctx.arguments.is_object()
        || ctx.arguments.is_null()
        || bare_string_source
        || bare_number_source)
    {
        return rejected(format!(
            "Tool \"{}\" received arguments that are not a JSON object ({}).",
            ctx.name,
            result::type_of(&ctx.arguments)
        ));
    }

    // The "Call toolRequest ..." hint the unknown-tool sentence ends with must be TRUE: a session
    // that switched `toolRequest` off would otherwise be told to call a tool it cannot call
    // (`harness.ts:13053-13060`). The discovery seam is the only reader of that switch here.
    let hint_withheld = ctx
        .discovery
        .as_ref()
        .is_some_and(|discovery| discovery.is_withheld("toolRequest"));

    let entry = match catalogue::find(&ctx.name) {
        Some(entry) => entry,
        None => {
            // A CREATED revision is part of the session's live registry but not the static
            // catalogue (`harness.ts` `tools` holds both). This build cannot compile one, so the
            // call settles with the explicit no-implementation refusal - AFTER the same launch gate
            // a catalogue row takes, so a switch-off is reported as the switch, not as a missing
            // capability. The ledger is attached for exactly these names (`Store::tool_ctx`).
            let created = ctx.ledger.as_deref().and_then(|ledger| {
                ledger
                    .created_tools()
                    .into_iter()
                    .find(|tool| tool.name == ctx.name)
            });

            let Some(_created) = created else {
                return Err(ToolFailure::Rejected(unknown_tool_message(
                    &ctx.name,
                    &ctx.policy,
                    options,
                    hint_withheld,
                )));
            };

            if ctx.origin == ToolCallOrigin::Model {
                if !options.tool_settings.enabled(&ctx.name) {
                    return rejected(discovery::global_disable_reason(&ctx.name));
                }

                if let Some(reason) = ctx
                    .discovery
                    .as_ref()
                    .and_then(|discovery| discovery.call_refusal(&ctx.name))
                {
                    return rejected(reason);
                }
            }

            return rejected(crate::store::tools::CREATED_TOOL_NOT_COMPILED.to_owned());
        }
    };

    // A listed capability with no implementation in this build. This is checked BEFORE the
    // argument shape: a missing capability is not something the model can fix by re-sending
    // better arguments, and the answer must name the capability every time.
    //
    // A4: the sentence comes from `missing_capability_hint`, the same function the catalogue row's
    // `availability.hint` is built from, so the advertised row and the refusal are one fact.
    if let Some(reason) = missing_capability_hint(&ctx.name) {
        return Err(ToolFailure::Failed(reason));
    }

    // THE LAUNCH GATE (model calls only). Three refusals, in the reference's order
    // (`harness.ts:13083-13123`): the deployment's switch, then the conversation's own switch,
    // then the capped discovery set. Each answers a readable tool RESULT rather than failing the
    // run, which is why they are `Rejected` (no measured span).
    //
    // A MANUAL call bypasses all three on purpose (`ToolCallOrigin::Manual`): the reference's
    // `harness.executeTool` / REST execution doors let the operator run a name the model may not,
    // and a nested `context.callTool` does the same (`harness.ts:13093-13096`, `:13116-13119`).
    // The discovery seam is where the session state lives; the registry never reads the store.
    if ctx.origin == ToolCallOrigin::Model {
        if !options.tool_settings.enabled(&ctx.name) {
            return rejected(discovery::global_disable_reason(&ctx.name));
        }

        if let Some(reason) = ctx
            .discovery
            .as_ref()
            .and_then(|discovery| discovery.call_refusal(&ctx.name))
        {
            return rejected(reason);
        }
    }

    // THE SINGLE-PROPERTY UNWRAP (W5b-ii): `sleep` declares EXACTLY ONE property, and the
    // reference's `resolveToolParameters` unwraps the model path's arguments to the bare
    // value BEFORE the required/schema checks — so the bare-number carve-out above wraps
    // back into the wrapper the gates and the body read (`sleep.tool.ts:237-278`'s dual
    // read accepts both). W8b's `threadDelete` is the second single-property row: the same
    // unwrap wraps the bare id back into `{thread}` for the gates and the body
    // (`threadDelete.tool.ts:154-163`). Every other entry keeps the parsed JSON verbatim.
    let arguments = if bare_number_source {
        json!({ "seconds": &ctx.arguments })
    } else if ctx.name == "threadDelete" && ctx.arguments.is_string() {
        json!({ "thread": &ctx.arguments })
    } else {
        ctx.arguments.clone()
    };

    // A top-level required-property check, which is the schema rule that actually fires
    // in practice (a full JSON-Schema validator is not a dependency of this crate). It runs AFTER
    // the gates so a model that guesses a withheld/evicted name reads the gate's sentence rather
    // than a schema complaint about a call it was never allowed to make.
    if let Some(missing) = missing_required(entry, &arguments) {
        return rejected(format!(
            "Tool \"{}\" received arguments that do not match its schema: missing required property \"{missing}\".",
            ctx.name
        ));
    }

    let cwd: PathBuf = ctx.cwd.clone();
    let signal = ctx.signal.clone();
    // The deployment's browser seam (W3), cloned for the `screenshot` arm like every other
    // host the dispatch reads: the context crosses the await, the body runs after it.
    let browser_host = ctx.browser.clone();

    match ctx.name.as_str() {
        // The file tools.
        "read" => files::read(&arguments, &cwd).map_err(ToolFailure::Failed),
        "write" => files::write(&arguments, &cwd).map_err(ToolFailure::Failed),
        "edit" => files::edit(&arguments, &cwd).map_err(ToolFailure::Failed),
        "files" => files::file_list(&arguments, &cwd).map_err(ToolFailure::Failed),
        "glob" => files::glob(&arguments, &cwd).map_err(ToolFailure::Failed),
        "grep" => files::grep(&arguments, &cwd).map_err(ToolFailure::Failed),

        // The command tools, run through the platform shell.
        "shell" => command::shell(&arguments, &cwd, &signal)
            .await
            .map_err(ToolFailure::Failed),
        "gitDiff" => command::git_diff(&arguments, &cwd, &signal)
            .await
            .map_err(ToolFailure::Failed),

        // The Python half runs a child process, so it takes the turn's cancellation token like the
        // command and network tools do; the other halves never yield.
        "syntax" => syntax::check(&arguments, &signal)
            .await
            .map_err(ToolFailure::Failed),

        // The app tools.
        "timeNow" => text::time_now(&arguments).map_err(ToolFailure::Failed),
        "textCount" => text::text_count(&arguments).map_err(ToolFailure::Failed),
        "diceRoll" => text::dice_roll(&arguments).map_err(ToolFailure::Failed),
        "noteSearch" => text::note_search(&arguments).map_err(ToolFailure::Failed),
        "textSummarize" => text::text_summarize(&arguments).map_err(ToolFailure::Failed),

        // THE RUN-WAKING TIMER (W5b-ii): sync mode, so the call rides the batch gate and
        // the timer expiring is what re-enters the parked run. The body owns the dual-shape
        // read, the synchronous validation and the abort-aware wait (`src/tools/sleep.rs`).
        "sleep" => sleep::run(&arguments, &signal)
            .await
            .map_err(ToolFailure::Failed),

        // THE AGENT INSPECTION PAIR (W6/T14): both rows are `session_bound: true` in the
        // catalogue and answer through the session's LIVE ledger handle (`ctx.agent_runs`,
        // the `AgentRuns` seam over `store::session`). The declared-schema gate runs first
        // (the T15-F4 pattern `screenshot`/`manage` keep — these rows advertise bounds the
        // bodies would otherwise re-derive), and a session-less call answers the baseline
        // entry's own throw, which each door module owns as its one string.
        "agentManage" => {
            validate::against_entry(entry, &arguments).map_err(ToolFailure::Rejected)?;

            agent_manage::run(&ctx)
        }
        "agentResult" => {
            validate::against_entry(entry, &arguments).map_err(ToolFailure::Rejected)?;

            agent_result::run(&ctx, &arguments)
        }

        // THE DELEGATION DOOR (W7/T15): the declared-schema gate runs first (the T15-F4 pattern
        // `agentManage`/`agentResult` keep — the row advertises bounds the body would otherwise
        // re-derive), and the body owns the ordered gates of `delegateFor` plus the child run
        // through the `DelegationHost` seam (`src/tools/delegate.rs`).
        "delegate" => {
            validate::against_entry(entry, &arguments).map_err(ToolFailure::Rejected)?;

            delegate::run(&ctx).await
        }

        // THE FORK DOOR'S REGISTRY LEVEL (W7b): the MODEL path never reaches this arm — the
        // turn loop's launch round intercepts `threadFork` and owns the branch from the
        // OWNING run (`src/turn.rs`'s fork control arm, the control marker's dispatch site).
        // What lands here is the baseline entry's own throw (`threadFork.tool.ts:141-145`):
        // a manual or registry-level call has no run whose transcript it could clone. A
        // replacement inherits nothing.
        "threadFork" => Err(ToolFailure::Failed(
            thread_fork::THREAD_FORK_BASELINE_THROW.to_owned(),
        )),

        // THE THREAD READ DOORS (W8/T17): both rows are `session_bound: true` in the catalogue
        // and answer through the session's LIVE ledger handle (`ctx.agent_runs` — the same seam
        // `agentManage`/`agentResult` ride; the store wires it for the RUN path unconditionally,
        // and `Store::tool_ctx` for the manual one). `threadRead` runs the declared-schema gate
        // first (the T15-F4 pattern `agentManage`/`agentResult` keep — the row advertises bounds
        // the body would otherwise re-derive); `threadList` declares `{}` and needs no gate.
        "threadList" => thread_list::run(&ctx),
        "threadRead" => {
            validate::against_entry(entry, &arguments).map_err(ToolFailure::Rejected)?;

            thread_read::run(&ctx, &arguments)
        }

        // THE THREAD WRITE DOORS (W8b/T18): both rows are `session_bound: true` in the catalogue
        // and answer through the same LIVE ledger handle (`Store::tool_ctx` wires it for all six
        // session-bound names from this wave — TS's manual posture RUNS the thread tools through
        // the live harness reference). The declared-schema gate runs first for both (the T15-F4
        // pattern): `threadSend` advertises two `minLength: 1` strings, `threadDelete` one — and
        // the one-property bare-string unwrap above means the gate sees the wrapper shape the
        // row declares. The bodies own the entry-side argument throws (the reference's).
        "threadSend" => {
            validate::against_entry(entry, &arguments).map_err(ToolFailure::Rejected)?;

            thread_send::run(&ctx, &arguments)
        }
        "threadDelete" => {
            validate::against_entry(entry, &arguments).map_err(ToolFailure::Rejected)?;

            thread_delete::run(&ctx, &arguments)
        }

        // THE PENDING-ONLY CONTROL (W5b-ii): the MODEL path never reaches this arm — the
        // turn loop's launch round intercepts `toolCancel` and answers it from the owning
        // run (`src/turn.rs`, the runtime-control marker's dispatch site). What lands here
        // is the baseline entry's own throw (`toolCancel.tool.ts:88-92`): a manual or
        // registry-level call has no run to release from, and the reference's standalone
        // execute says exactly that. A replacement inherits nothing (W7).
        "toolCancel" => Err(ToolFailure::Failed(TOOL_CANCEL_BASELINE_THROW.to_owned())),

        // The inspection pair, answered from the catalogue this registry owns PLUS the session's
        // created-tool ledger (`ports::ToolLedger`). `toolList` returns the paged inventory;
        // `toolManage` returns `list`/`details`/`source`/`path` and refuses its mutations with a
        // scoped capability sentence (this build has no runtime compiler).
        "toolList" => manage::tool_list(&arguments, &ledger_rows(ctx.ledger.as_deref()), options),
        "toolManage" => manage::tool_manage(
            &arguments,
            &ctx.policy,
            &ledger_rows(ctx.ledger.as_deref()),
            options,
        ),
        // `toolRequest` is the SESSION's discovery operation (`harness.ts::requestToolsFor`): it
        // mutates the capped enabled set and persists it, so it cannot answer without the session
        // handle. A GLOBAL/manual call with no session is the reference's session-bound refusal
        // (`toolRequest.tool.ts` needs `context.harness`; the global server route 403s the row),
        // stated here as a result rather than a panic.
        "toolRequest" => {
            let Some(discovery) = ctx.discovery.as_ref() else {
                return rejected(
                    "toolRequest needs a session harness, and this call has none. Send the call through \
                     a session's tool route."
                        .to_owned(),
                );
            };

            discovery.request(&arguments).map_err(ToolFailure::Failed)
        }

        // The network tools.
        "fetch" => {
            if options.fetch_enabled {
                web::fetch(client, &arguments, &options.web_keys, &signal)
                    .await
                    .map_err(ToolFailure::Failed)
            } else {
                Err(ToolFailure::Failed(WEBFETCH_UNCONFIGURED_HINT.to_owned()))
            }
        }
        "search" => web::search(client, &arguments, &options.web_keys, &signal)
            .await
            .map_err(ToolFailure::Failed),
        "download" => {
            // The destination is decided HERE, from the registry's own configuration, so the tool
            // never guesses a folder: `downloads_root` is the sessions directory, and the per-session
            // subfolder under it is what `delete_session` removes.
            web::download(
                &arguments,
                &web::DownloadContext {
                    keys: &options.web_keys,
                    sessions_root: options.downloads_root.as_deref(),
                    session_id: ctx.session_id.as_deref(),
                },
                &signal,
            )
            .await
            .map_err(ToolFailure::Failed)
        }

        // The browser render (W3): the one row whose availability is the DEPLOYMENT's browser
        // posture. The declared-schema gate runs first (the T15-F4 pattern `toolList`/`toolManage`
        // keep); the root `oneOf` exclusivity the generic gate cannot see is the BODY's check.
        "screenshot" => {
            let Some(browser) = options.browser.as_ref() else {
                // The row's hint and this refusal are ONE string (A4): a manual call on a host
                // without a browser reads the same sentence the Tools pane advertises.
                return Err(ToolFailure::Failed(BROWSER_UNCONFIGURED_HINT.to_owned()));
            };

            // The bare-string ergonomic the shape gate let through: wrap it into the one source
            // it names (TS `index.ts:690-695`). Wrapped BEFORE the schema gate so the gate sees
            // the object the body will parse.
            let arguments = if arguments.is_string() {
                json!({ "url": arguments.as_str() })
            } else {
                arguments
            };

            // THE DECLARED SCHEMA IS ENFORCED, NOT CLAMPED (the T15-F4 pattern): types, enums,
            // bounds and `additionalProperties: false` are the row's advertisement; the root
            // `oneOf` exclusivity the generic gate cannot see is the BODY's check.
            validate::against_entry(entry, &arguments).map_err(ToolFailure::Rejected)?;

            // The live arm may select a stable page through the calling session's registry. The
            // one-shot arm still uses only `browser_host`; no capture region/fit behavior changes.
            let registry = hosts.map(|hosts| hosts.registry_for(ctx.session_id.as_deref()));

            screenshot::capture_with_registry(
                browser_host.as_ref(),
                registry.as_deref(),
                browser,
                &arguments,
                &cwd,
                &signal,
            )
            .await
            .map_err(ToolFailure::Failed)
        }

        // THE BROWSER FAMILY (W4/W4b/R9): the six browser rows share `screenshot`'s
        // registration gate — the declared-schema check runs first (the T15-F4 pattern), and
        // the body owns the per-action argument tables (`browser`) and the surface resolution
        // (`userClick`/`userType`). The registry is the CALLING SESSION'S own (TS
        // `createBrowserInstanceRegistry` per harness): `registry_for` mints it lazily from
        // `ctx.session_id`, and a session-less call reaches the map's no-session bucket —
        // the deployment-global posture "behaves as today" (empty, unknown ids failing). A
        // manual call on a host without a browser reads the one string the Tools pane
        // advertises.
        "browser" => {
            let Some(_browser) = options.browser.as_ref() else {
                return Err(ToolFailure::Failed(BROWSER_UNCONFIGURED_HINT.to_owned()));
            };

            validate::against_entry(entry, &arguments).map_err(ToolFailure::Rejected)?;

            let Some(hosts) = hosts else {
                return Err(ToolFailure::Failed(BROWSER_UNCONFIGURED_HINT.to_owned()));
            };

            let instances = hosts.registry_for(ctx.session_id.as_deref());

            browser_tool::run_owned(
                instances.as_ref(),
                &arguments,
                &cwd,
                &signal,
                instance_owner.clone(),
            )
            .await
            .map_err(ToolFailure::Failed)
        }
        "userClick" => {
            let Some(_browser) = options.browser.as_ref() else {
                return Err(ToolFailure::Failed(BROWSER_UNCONFIGURED_HINT.to_owned()));
            };

            validate::against_entry(entry, &arguments).map_err(ToolFailure::Rejected)?;

            let Some(hosts) = hosts else {
                return Err(ToolFailure::Failed(BROWSER_UNCONFIGURED_HINT.to_owned()));
            };

            // THE ROUTER POSTURE (TS `harness.ts` always passes one): the kind table the
            // surface resolution reads — `canvas-<uuid>` earns the userDraw sentence, `game-N`
            // the reserved one, and a canvas registry arrives with the canvas wave.
            let router = surface::SurfaceRouter::new();

            let instances = hosts.registry_for(ctx.session_id.as_deref());

            user_click::click(instances.as_ref(), &arguments, Some(&router), &signal)
                .await
                .map_err(ToolFailure::Failed)
        }
        "userType" => {
            let Some(_browser) = options.browser.as_ref() else {
                return Err(ToolFailure::Failed(BROWSER_UNCONFIGURED_HINT.to_owned()));
            };

            validate::against_entry(entry, &arguments).map_err(ToolFailure::Rejected)?;

            let Some(hosts) = hosts else {
                return Err(ToolFailure::Failed(BROWSER_UNCONFIGURED_HINT.to_owned()));
            };

            let router = surface::SurfaceRouter::new();

            let instances = hosts.registry_for(ctx.session_id.as_deref());

            user_type::type_into(instances.as_ref(), &arguments, Some(&router), &signal)
                .await
                .map_err(ToolFailure::Failed)
        }
        // S3 focused key input; the schema gate runs before the shared surface/registry body.
        "userPress" => {
            let Some(_browser) = options.browser.as_ref() else {
                return Err(ToolFailure::Failed(BROWSER_UNCONFIGURED_HINT.to_owned()));
            };

            validate::against_entry(entry, &arguments).map_err(ToolFailure::Rejected)?;

            let Some(hosts) = hosts else {
                return Err(ToolFailure::Failed(BROWSER_UNCONFIGURED_HINT.to_owned()));
            };

            let router = surface::SurfaceRouter::new();
            let instances = hosts.registry_for(ctx.session_id.as_deref());

            user_press::press(instances.as_ref(), &arguments, Some(&router), &signal)
                .await
                .map_err(ToolFailure::Failed)
        }
        // S9 one-local-file attachment; remote CDP is refused by the door, never reinterpreted.
        "userAttach" => {
            let Some(browser) = options.browser.as_ref() else {
                return Err(ToolFailure::Failed(BROWSER_UNCONFIGURED_HINT.to_owned()));
            };

            validate::against_entry(entry, &arguments).map_err(ToolFailure::Rejected)?;

            let Some(hosts) = hosts else {
                return Err(ToolFailure::Failed(BROWSER_UNCONFIGURED_HINT.to_owned()));
            };

            let router = surface::SurfaceRouter::new();
            let instances = hosts.registry_for(ctx.session_id.as_deref());
            // A remote endpoint owns a different filesystem namespace; the door refuses that
            // reinterpretation explicitly instead of uploading this process's local path.
            let remote_cdp = browser.endpoint.is_some();

            user_attach::attach(
                instances.as_ref(),
                &arguments,
                Some(&router),
                &cwd,
                remote_cdp,
                &signal,
            )
            .await
            .map_err(ToolFailure::Failed)
        }

        // THE CANVAS FAMILY (W11/T22): the three rows share the registration gate — the
        // declared-schema check runs first (the T15-F4 pattern), and the body owns the
        // per-action argument tables (`canvas`) and the surface resolution
        // (`userDraw`/`userView`). The registry is the CALLING SESSION'S own (TS
        // `createCanvasInstanceRegistry` per harness): `registry_for` mints it lazily from
        // `ctx.session_id`, and a session-less call reaches the map's no-session bucket
        // (empty, unknown ids failing). A manual call on a synthetic/library posture that supplies
        // no canvas options reads the one string the Tools pane advertises.
        "canvas" => {
            if options.canvas.is_none() {
                return Err(ToolFailure::Failed(CANVAS_UNCONFIGURED_HINT.to_owned()));
            }

            validate::against_entry(entry, &arguments).map_err(ToolFailure::Rejected)?;

            let Some(hosts) = canvas_hosts else {
                return Err(ToolFailure::Failed(CANVAS_UNCONFIGURED_HINT.to_owned()));
            };

            let instances = hosts.registry_for(ctx.session_id.as_deref());

            canvas::doors::canvas_owned(instances.as_ref(), &arguments, instance_owner.clone())
                .await
                .map_err(ToolFailure::Failed)
        }
        "userDraw" => {
            let Some(_canvas) = options.canvas.as_ref() else {
                return Err(ToolFailure::Failed(CANVAS_UNCONFIGURED_HINT.to_owned()));
            };

            validate::against_entry(entry, &arguments).map_err(ToolFailure::Rejected)?;

            let Some(hosts) = canvas_hosts else {
                return Err(ToolFailure::Failed(CANVAS_UNCONFIGURED_HINT.to_owned()));
            };

            // THE ROUTER POSTURE (TS `harness.ts` always passes one): the kind table with
            // the CALLING SESSION'S canvas registry registered — `userDraw` resolves the
            // surface through it and the kind check owns the refusals.
            let instances = hosts.registry_for(ctx.session_id.as_deref());
            let router = surface::SurfaceRouter::with_canvas(Arc::clone(&instances));

            canvas::doors::user_draw(&router, &arguments, &signal)
                .await
                .map_err(ToolFailure::Failed)
        }
        "userView" => {
            let Some(canvas) = options.canvas.as_ref() else {
                return Err(ToolFailure::Failed(CANVAS_UNCONFIGURED_HINT.to_owned()));
            };

            validate::against_entry(entry, &arguments).map_err(ToolFailure::Rejected)?;

            let Some(hosts) = canvas_hosts else {
                return Err(ToolFailure::Failed(CANVAS_UNCONFIGURED_HINT.to_owned()));
            };

            let instances = hosts.registry_for(ctx.session_id.as_deref());
            let router = surface::SurfaceRouter::with_canvas(Arc::clone(&instances));

            canvas::doors::user_view(&router, &arguments, canvas, &signal)
                .await
                .map_err(ToolFailure::Failed)
        }

        // THE RECORD STORE (W9a/T19 + W9b/T20): the unified door plus its FOUR wrappers, each a
        // pass-through of the session's record engine through the `AgentRuns` seam. The identity
        // rides the ctx (Decision L); a session-less call answers each entry's own "requires the
        // live harness reference" throw inside its door. `tasks` JOINED this family in W9b: its
        // row used to ride the legacy action-board host (`ctx.task_host`) — the divergence the
        // catalogue header called the tasks-runtime mismatch — and TS's `tasks` tool is a
        // record-engine door (`tasks.tool.ts:225` routes through `executeRecords`), so the
        // mismatch is resolved here. The action half STAYS legacy: `actionRequest` below and the
        // REST `/task`-family routes still ride `StoreTaskHost`/`StoreActionHost`.
        "records" => records::run(&ctx, &arguments),
        "tasks" => tasks::run(&ctx, &arguments),
        "profiles" => profiles::run(&ctx, &arguments),
        "chapters" => chapters::run(&ctx, &arguments),
        "locations" => locations::run(&ctx, &arguments),

        // THE KNOWLEDGE DOOR (W10/T21): the deployment-scoped article base through the SAME
        // `AgentRuns` handle the record family rides (`src/tools/knowledge.rs`). The arm takes
        // the door's PROJECTION as the outcome's content — the single-channel mapping the door's
        // module header states — and the full engine result rides the door's second channel
        // (`DoorAnswer::machine`), which a future `ToolExecOutcome` result channel would read.
        "knowledge" => Ok(knowledge::run(&ctx, &arguments)?.projection),

        // The owner question: the host records the event and answers it. The call may carry ONE
        // question (legacy form) or a batch of up to MAX_PENDING_ACTIONS independent questions,
        // fanned out to N ordinary single-question host requests. BOTH forms answer with the
        // model-facing TS projection: the single form `{requestId, answeredBy, choice}` (with the
        // option's label/description), a batch `{answers:[...]}` with one compact answer each.
        "actionRequest" => {
            let Some(host) = ctx.action_host.as_ref() else {
                return Err(ToolFailure::Failed(
                    "actionRequest needs an owner-interaction host, and this run has none."
                        .to_owned(),
                ));
            };

            match validated_action_request(&arguments)? {
                ActionRequestForm::Single(question) => {
                    let answer = host
                        .request(question.to_request())
                        .await
                        // D9 (2026-12-02): the single form shares TS's prefix
                        // (`harness.ts:14954-14960`) instead of leaking the raw host string, so a
                        // caller can tell an owner-handler failure from every other failed call.
                        .map_err(|message| {
                            ToolFailure::Failed(format!(
                                "actionRequest owner handler failed: {message}"
                            ))
                        })?;

                    // D13: the recorded answer is an INTERNAL envelope; project it to the TS tool
                    // result before it reaches the model.
                    single_action_result(&question, answer).map_err(ToolFailure::Failed)
                }
                ActionRequestForm::Batch(questions) => {
                    dispatch_action_batch(host.as_ref(), questions).await
                }
            }
        }

        // Every other catalogued name was handled above or is a catalogue/runtime gap.
        other => Err(ToolFailure::Failed(format!(
            "tool \"{other}\" is catalogued but has no implementation in this build."
        ))),
    }
}

/// The session's created tools, mapped once per call for the two inspection entries. A GLOBAL
/// manual call has no ledger, and an empty list is then the honest answer: the catalogue is the
/// whole registry that call can see.
fn ledger_rows(ledger: Option<&dyn crate::ports::ToolLedger>) -> Vec<crate::ports::LedgerTool> {
    ledger
        .map(crate::ports::ToolLedger::created_tools)
        .unwrap_or_default()
}

/// `launchToolCall`'s unknown-tool sentence (`harness.ts:13049-13061`), with the declared set of THIS
/// call - the same `is_declared_with` predicate the provider request uses - rather than the whole
/// catalogue.
///
/// T21-A3/A4: the old list was `policy.declared + enabled + created` unfiltered, then fell back to
/// every static `ENTRIES` row when that was empty. Both halves were wrong: a deployment-denied or
/// unregistered name could be advertised to a model that cannot call it, and an empty policy
/// advertised `delegate`/`threadRead`/every missing capability. The list below is the ACTUAL current
/// declarations (catalogue rows through `is_declared_with`, then the session's created names through
/// the same deployment switch), or `none` when the model has no callable tool at all.
///
/// `tool_request_withheld` drops the discovery pointer when the conversation switched `toolRequest`
/// off: the sentence must never name a tool the model cannot call.
fn unknown_tool_message(
    name: &str,
    policy: &ToolPolicy,
    options: &Options,
    tool_request_withheld: bool,
) -> String {
    let mut available: Vec<String> = ENTRIES
        .iter()
        .filter(|entry| is_declared_with(options, entry, policy))
        .map(|entry| entry.name.to_owned())
        .collect();

    // CREATED revisions have no catalogue row. `policy.created` is already the store's effective
    // created set (switch/discovery filtered); the deployment switch still applies, exactly as it
    // does to `declarations_for`.
    for created in &policy.created {
        if options.tool_settings.enabled(created) && !available.iter().any(|name| name == created) {
            available.push(created.clone());
        }
    }

    available.sort_unstable();
    available.dedup();

    let list = if available.is_empty() {
        "none".to_owned()
    } else {
        available.join(", ")
    };

    let hint = if tool_request_withheld {
        ""
    } else {
        " Call toolRequest with capability tags to search the catalogue."
    };

    format!("Tool \"{name}\" is not registered. Available tools: {list}.{hint}")
}

/// The only schema rule applied before a body runs: the documented required properties.
///
/// A full JSON-Schema validator is not a dependency here, and the TS failure mode that
/// matters to a model is a missing property (AJV reports exactly that). Everything else is
/// the body's own validation, which carries the entry's precise wording.
///
/// The reference's reserved per-call `async` argument (`{"async":true}` = background launch,
/// `false` = sync, absence = the tool's declared mode) is NOT read by this gate: it checks only
/// `required`, so for every entry that reaches `missing_required` the key is accepted and ignored
/// with no error text. The two MANAGEMENT entries are the exception ABOVE this gate: T21-A1's
/// `tools::validate::against_entry` strips the reserved key before its declared-schema check (and
/// rejects a non-boolean), so `additionalProperties:false` never sees it; a property the tool's own
/// schema declares is not stripped (the launch loop reads it through
/// [`tool_declares_async_parameter`] instead, `harness.ts:1294`).
///
/// W5b-i UPDATE: the key is now MEANINGFUL — the turn loop resolves a call's execution mode
/// from the RAW arguments BEFORE dispatch (step 1 of `harness.ts:13416-13442`'s precedence) and
/// an `async:true` call joins no sync group; it launches on the scheduler and settles through
/// the run's delivery channel. The key is therefore consumed upstream of schema validation
/// exactly as TS reads it (`readCallAsyncSwitch` tolerates a malformed payload; the
/// authoritative parse here still reports it), and dispatch's own strips stay as they are.
/// The key is never added to the advertised schema.
fn missing_required(entry: &Entry, arguments: &Value) -> Option<String> {
    let Ok(schema) = serde_json::from_str::<Value>(entry.parameters_json) else {
        return None;
    };

    let required = schema.get("required")?.as_array()?;

    for key in required.iter().filter_map(Value::as_str) {
        match arguments.get(key) {
            None | Some(Value::Null) => return Some(key.to_owned()),
            Some(_) => {}
        }
    }

    None
}

/// Which of the two `actionRequest` forms the model used.
///
/// [`ActionQuestion`] is the SHARED canonical body (`crate::action_wire`): `requestId` is
/// deliberately absent (the host mints its own), and its `to_request` adds the runtime's
/// `allowCustom: true` envelope flag, which is what makes a batch a fan-out of N NORMAL requests.
enum ActionRequestForm {
    /// The legacy single form. Its canonical body goes to the host, and the answer is projected
    /// into the TS `HarnessActionResult` shape (`{requestId, answeredBy, choice}`).
    Single(ActionQuestion),
    /// The batch form: 1-10 validated questions in the model's own order.
    Batch(Vec<ActionQuestion>),
}

/// Builds the owner question(s) the host records (`core/action.ts`'s bounds, mirrored so a
/// malformed directive from the model becomes a readable tool result instead of a parked
/// question).
///
/// The top-level schema is an `anyOf` of the two required-key sets, so the generic
/// [`missing_required`] gate has no single `required` array to read. The validator below owns
/// every shape rule for BOTH forms and keeps the legacy form's canonical return path identical.
fn validated_action_request(arguments: &Value) -> Result<ActionRequestForm, ToolFailure> {
    let Some(object) = arguments.as_object() else {
        return Err(ToolFailure::Rejected(
            "actionRequest received arguments that do not match its schema: missing required property \"question\"."
                .to_owned(),
        ));
    };

    // THE RESERVED PER-CALL `async` SWITCH (`core/tool.ts`): it is CALL-LEVEL, not an action
    // argument, and the TS shared resolver (`core/schema-validation.ts` `resolveToolParameters`)
    // strips it before the tool's own schema is checked - so `{"async": true}` on an
    // `actionRequest` is a legal TS call. W5b-i: the switch is now HONOURED upstream — the
    // turn loop reads it from the raw arguments and launches the call in the background
    // (`async:true`), or joins its sync group (absent / `false`: `actionRequest` declares
    // sync). The strip below stays exactly as it was: it keeps the legal spelling from being
    // rejected as an unknown action argument HERE, while every OTHER undeclared key stays a
    // readable rejection. A non-boolean is the reference's readable type refusal (shared with
    // the management gate); the launch loop's tolerant pre-read answers "no switch" for it and
    // the authoritative report lands here, unchanged.
    let stripped =
        validate::strip_reserved_async("actionRequest", object).map_err(ToolFailure::Rejected)?;
    let object = &stripped;

    // The union of both forms' top-level keys, checked ONCE before form selection, exactly as
    // the TS parser's `assertExactKeys([...SINGLE_FORM_KEYS, 'questions'])` does: an unknown key
    // sees the full allowed list, not just the chosen form's.
    assert_exact_keys(
        object,
        &["question", "recommended", "options", "questions"],
        "actionRequest",
    )
    .map_err(ToolFailure::Rejected)?;

    let batch_present = object.contains_key("questions");
    let single_present = ["question", "recommended", "options"]
        .iter()
        .any(|key| object.contains_key(*key));

    // A schema made of two `required` sets cannot forbid a document that satisfies BOTH, so
    // "do not mix forms" is enforced here: the two spellings never share a call.
    if batch_present && single_present {
        return Err(ToolFailure::Rejected(
            "actionRequest parameters must declare exactly one form: question/recommended/options for ONE question, or questions for a batch of 1-10 independent questions; the two forms cannot be mixed."
                .to_owned(),
        ));
    }

    if batch_present {
        let Some(entries) = object.get("questions").and_then(Value::as_array) else {
            return Err(ToolFailure::Rejected(
                "actionRequest questions must be an array of question objects.".to_owned(),
            ));
        };

        // 10 is `MAX_PENDING_ACTIONS`: every batch entry parks one normal request, so a longer
        // batch could not register even in a run with nothing pending. The contract's array
        // range is 1-10, and a one-entry batch is a legal (if redundant) spelling.
        if entries.is_empty() || entries.len() > crate::contract::MAX_PENDING_ACTIONS {
            return Err(ToolFailure::Rejected(format!(
                "actionRequest questions must hold between 1 and {} entries; received {}.",
                crate::contract::MAX_PENDING_ACTIONS,
                entries.len()
            )));
        }

        let mut questions = Vec::with_capacity(entries.len());
        for (index, entry) in entries.iter().enumerate() {
            questions.push(validated_question(entry, Some(index))?);
        }

        return Ok(ActionRequestForm::Batch(questions));
    }

    // The legacy single form. `allowCustom` and every other stray top-level key were already
    // rejected by the union check above; `missing_required` no longer reads a top-level
    // `required`, so the old sentence is kept property by property, in the schema's own order.
    // A null value counts as missing, the same way `missing_required` treated it.
    for key in ["question", "recommended", "options"] {
        if matches!(object.get(key), None | Some(Value::Null)) {
            return Err(ToolFailure::Rejected(format!(
                "actionRequest received arguments that do not match its schema: missing required property \"{key}\"."
            )));
        }
    }

    Ok(ActionRequestForm::Single(validated_question(
        &Value::Object(object.clone()),
        None,
    )?))
}

/// Validates ONE `{question, recommended, options}` object through the SHARED action-wire gate
/// (`crate::action_wire::validate_action_question`), so the model path and the host seam
/// (`store::actions::parse_action_request`) cannot drift (D10).
///
/// `index: None` is the legacy single form (`actionRequest.…` field paths); `Some(i)` names the
/// offending batch entry (`actionRequest.questions[i].…`). The shared function returns a plain
/// sentence; this layer classifies it as the model-readable `ToolFailure::Rejected`.
fn validated_question(value: &Value, index: Option<usize>) -> Result<ActionQuestion, ToolFailure> {
    validate_action_question(value, index).map_err(ToolFailure::Rejected)
}

/// Fans a validated batch out to N ordinary single-question host requests and waits for the
/// LAST one to resolve.
///
/// WHY `join_all` IS THE FAN-OUT POINT: [`ActionHost::request`] registers its pending entry
/// synchronously on the future's FIRST poll (`StoreActionHost::request` takes the store lock to
/// push the entry, then awaits its oneshot). `join_all` polls every future once - registering
/// each question, in input order - before any of them can settle, so a full batch is live at the
/// same time and each question gets its own card and its own answer route. The call returns only
/// after ALL N futures settle: that is the contract's "the run resumes only after EVERY question
/// is answered".
///
/// WHY THE FAILURE PATH STILL SETTLES EVERY QUESTION - A HOST-DRIVEN DIFFERENCE FROM TS (D9,
/// 2026-12-02): TS's batch runs every host promise under ONE `AbortController` and aborts the
/// siblings on the first rejection (`harness.ts:14808-14912`). That works there because its
/// handler receives the signal and its promises are in-process and cooperative. [`ActionHost`]
/// has NO cancellation method ON PURPOSE: the store owns the oneshot senders and has already
/// registered a pending entry per question, so dropping a request future would leave that entry
/// (and its card) pending forever. This layer therefore awaits all N futures and reports the
/// failures afterwards. It is parity in the REPORTED contract, not in cancellation: do not claim
/// the two sides abort identically.
///
/// THE FAILURE SENTENCE IS TS'S (D9): the primary failure - the LOWEST failed INPUT index, so the
/// sentence is deterministic even when several questions fail - is named 1-based, exactly
/// `actionRequest owner handler failed for question N of M: <message>`. Any other failed
/// questions follow in TS's plural vocabulary but keep this crate's 0-based `questions[i]`
/// spelling: ` Other questions also failed: questions[a], questions[b].` (the 0-based spelling is
/// never used for the primary sentence). The answers that DID settle ride along in the same
/// compact `{"answers":[...]}` document the SUCCESS result uses (1-based `index`, option
/// descriptions omitted), inside TS's `actionObtainedAnswersNote` prose (TS D2/T-A): a failed call
/// still hands the model what it got.
///
/// THE NOTE IS CAPPED HERE because a failure is delivered through
/// [`crate::tools::result::failed_outcome`]'s ordinary [`MODEL_TOOL_RESULT_BUDGET_BYTES`] envelope
/// - only the SUCCESS batch result gets `ACTION_BATCH_RESULT_BUDGET_BYTES` - and an over-budget
///   prose message is head/tail CUT by that envelope. Answers are dropped from the END of the
///   input-ordered list until the wrapped sentence fits, and an explicit marker states how many were
///   omitted; the document that remains is never sliced, so it still parses.
async fn dispatch_action_batch(
    host: &dyn crate::ports::ActionHost,
    questions: Vec<ActionQuestion>,
) -> Result<Value, ToolFailure> {
    let total = questions.len();

    // Each future owns its canonical Value, so `questions` stays available for the label lookup
    // after the join without being borrowed across an await.
    let pending = questions
        .iter()
        .map(|question| host.request(question.to_request()))
        .collect::<Vec<_>>();

    let settled = futures_util::future::join_all(pending).await;

    let mut answers: Vec<Value> = Vec::with_capacity(total);
    let mut failures: Vec<(usize, String)> = Vec::new();

    for (index, (question, settled)) in questions.iter().zip(settled).enumerate() {
        match settled {
            Ok(answer) => match compact_batch_answer(question, index, answer) {
                Ok(compact) => answers.push(compact),
                Err(message) => failures.push((index, message)),
            },
            Err(message) => failures.push((index, message)),
        }
    }

    // The loop above walks the input order, so `failures` is ascending and `.first()` IS the
    // lowest failed index - the primary question the model must re-ask.
    if let Some((primary_index, primary_message)) = failures.first() {
        let mut sentence = format!(
            "actionRequest owner handler failed for question {} of {total}: {primary_message}",
            primary_index + 1
        );

        // TS reports only the FIRST rejection by time because it aborts the rest; this host seam
        // cannot cancel (see the doc comment), so every other failure is named too rather than
        // silently dropped. `failures[1..]` is already ascending, so the suffix is deterministic.
        if failures.len() > 1 {
            let others = failures[1..]
                .iter()
                .map(|(index, _)| format!("questions[{index}]"))
                .collect::<Vec<_>>()
                .join(", ");

            sentence.push_str(&format!(" Other questions also failed: {others}."));
        }

        return Err(ToolFailure::Failed(failure_with_obtained_answers(
            sentence, &answers,
        )));
    }

    Ok(json!({ "answers": answers }))
}

/// TS's `actionObtainedAnswersNote` (`harness.ts:14421-14438`, D2/T-A): the answers obtained before
/// a failed batch, as ONE sentence plus the compact `{"answers":[...]}` document the success
/// result uses.
///
/// The indices are read from each compact entry's own 1-based `index`, so the prose cannot drift
/// from the document. `compact_batch_answer` always writes that field; the `filter_map` is a shape
/// guard, not a branch a built batch can reach. An empty list answers an EMPTY note, exactly like
/// TS's early return.
fn obtained_answers_note(answers: &[Value]) -> String {
    if answers.is_empty() {
        return String::new();
    }

    let questions = answers
        .iter()
        .filter_map(|answer| answer.get("index").and_then(Value::as_u64))
        .map(|index| index.to_string())
        .collect::<Vec<_>>()
        .join(", ");
    let noun = if answers.len() == 1 {
        "answer".to_owned()
    } else {
        format!("{} answers", answers.len())
    };
    let verb = if answers.len() == 1 { "was" } else { "were" };
    let question = if answers.len() == 1 {
        "question"
    } else {
        "questions"
    };

    format!(
        "\n\nThe {noun} already obtained before the failure {verb} for {question} {questions}: {}.",
        json!({ "answers": answers })
    )
}

/// The truncation marker for [`failure_with_obtained_answers`]: the answers that did not fit the
/// failure's delivery envelope, counted but not named (the array is input-ordered, so they are the
/// highest-index entries).
fn omitted_answers_marker(omitted: usize) -> String {
    format!(
        "\n\n({omitted} further obtained {} {} omitted: the failure must stay inside the \
         {MODEL_TOOL_RESULT_BUDGET_BYTES}-byte tool-result budget.)",
        if omitted == 1 { "answer" } else { "answers" },
        if omitted == 1 { "is" } else { "are" },
    )
}

/// Assembles a failed-batch sentence plus its obtained-answer note so the text the MODEL receives
/// stays inside [`MODEL_TOOL_RESULT_BUDGET_BYTES`].
///
/// WHY THE WRAPPER IS INCLUDED: [`crate::tools::result::failed_outcome`] delivers exactly
/// `Tool "actionRequest" failed: <message>` and gates on [`result::model_payload_bytes`] (the
/// escaped width in the model request), not on text bytes. Measuring the wrapped sentence is the
/// only honest fit test, and it is why a quote-heavy `{"answers":[...]}` costs more than its
/// `len()`.
///
/// WHY DROP FROM THE END: the surviving note is in input order and the document stays a legal,
/// parseable `{"answers":[...]}` for exactly the questions it names. Dropping from the middle, or
/// slicing the document, would lose the pairing the model needs. If even the bare sentence does
/// not fit (a host can return an arbitrarily long message), the loop returns it at `kept == 0` and
/// the ordinary result envelope handles that pre-existing case.
fn failure_with_obtained_answers(sentence: String, answers: &[Value]) -> String {
    let mut kept = answers.len();

    loop {
        let mut candidate = sentence.clone();

        if kept > 0 {
            candidate.push_str(&obtained_answers_note(&answers[..kept]));
        }

        if kept < answers.len() {
            candidate.push_str(&omitted_answers_marker(answers.len() - kept));
        }

        let delivered = format!("Tool \"actionRequest\" failed: {candidate}");

        if result::model_payload_bytes(&delivered) <= MODEL_TOOL_RESULT_BUDGET_BYTES || kept == 0 {
            return candidate;
        }

        kept -= 1;
    }
}

/// Decodes the host's recorded [`HarnessActionAnswer`] envelope. Every answer-shaped helper starts
/// here, so a host that returns the wrong document is one failure sentence, not two spellings.
fn decode_action_answer(answer: Value) -> Result<HarnessActionAnswer, String> {
    serde_json::from_value(answer).map_err(|error| {
        format!("the host returned an answer that is not a HarnessActionAnswer: {error}")
    })
}

/// `source` -> the model-facing `answeredBy` vocabulary (`types/index.ts:2021`).
fn answered_by_of(source: ActionAnswerSource) -> &'static str {
    match source {
        ActionAnswerSource::Owner => "owner",
        ActionAnswerSource::Auto => "auto",
    }
}

/// Projects one recorded choice into the shape the requesting MODEL reads.
///
/// The LABEL (and, for the single form, the DESCRIPTION) is resolved from the ORIGINAL question,
/// because the recorded answer carries only the option id. An id the question never offered is a
/// host/runtime contract break, reported as a failure rather than guessed at.
///
/// `include_description` is `true` for the legacy single form (`HarnessActionResult`,
/// `types/index.ts:2021-2027`) and `false` for a batch entry, whose compact form deliberately drops
/// descriptions: ten answers are one tool result and the model already has the wording.
fn projected_choice(
    question: &ActionQuestion,
    choice: HarnessActionChoice,
    include_description: bool,
) -> Result<Value, String> {
    match choice {
        HarnessActionChoice::Option { option_id } => {
            let option = question
                .options
                .iter()
                .find(|option| option.id == option_id)
                .ok_or_else(|| {
                    format!(
                        "the answer chose option \"{option_id}\", which this question never offered"
                    )
                })?;

            // Built as an ordered Map so the wire keeps `kind, optionId, label[, description]`
            // (the TS object literal's order, and what the exact-string tests pin).
            let mut projected = serde_json::Map::new();
            projected.insert("kind".to_owned(), json!("option"));
            projected.insert("optionId".to_owned(), json!(option_id));
            projected.insert("label".to_owned(), json!(option.label));

            if include_description && let Some(description) = option.description.as_deref() {
                projected.insert("description".to_owned(), json!(description));
            }

            Ok(Value::Object(projected))
        }
        HarnessActionChoice::Custom { text } => Ok(json!({ "kind": "custom", "text": text })),
    }
}

/// The LEGACY single-form tool result, projected to TS's `HarnessActionResult`
/// (`types/index.ts:2021-2027`): `{requestId, answeredBy, choice}`.
///
/// D13: the recorded `HarnessActionAnswer` (which carries `source`/`branchId`) remains the host
/// promise payload and the persisted `action_answer` event - only the model-facing projection
/// changes, so `source` becomes `answeredBy`, the option is widened with its label/description, and
/// `branchId` is NOT exposed to the model (TS never puts it in the tool result).
fn single_action_result(question: &ActionQuestion, answer: Value) -> Result<Value, String> {
    let answer = decode_action_answer(answer)?;
    let answered_by = answered_by_of(answer.source);
    let choice = projected_choice(question, answer.choice, true)?;

    Ok(json!({
        "requestId": answer.request_id,
        "answeredBy": answered_by,
        "choice": choice,
    }))
}

/// The compact batch entry: `{index, requestId, answeredBy, choice}`.
///
/// Same identity/answer fields as [`single_action_result`] with the option description omitted
/// (the model already sent it), plus the 1-based `index` of the question in the call's
/// `questions[]` array (D6), so the model can pair an answer with its input even when it reads the
/// array out of order.
///
/// KEY ORDER IS THE WIRE: TS's `actionBatchAnswerOf` (`harness.ts:13968-13990`) states the batch
/// document is "exactly `{ answers: [ { index, requestId, answeredBy, choice } ] }`", with `index`
/// FIRST, and this crate builds its model-facing documents in the reference's literal key order
/// (see [`projected_choice`]'s ordered map). `index` is 1-based to match TS's directive numbering,
/// so an answer maps to `questions[index - 1]`.
fn compact_batch_answer(
    question: &ActionQuestion,
    index: usize,
    answer: Value,
) -> Result<Value, String> {
    let answer = decode_action_answer(answer)?;
    let answered_by = answered_by_of(answer.source);
    let choice = projected_choice(question, answer.choice, false)?;

    Ok(json!({
        "index": index + 1,
        "requestId": answer.request_id,
        "answeredBy": answered_by,
        "choice": choice,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_catalogue_is_the_documented_shape_in_the_documented_order() {
        let registry = ToolRegistry::with_options(Options {
            web_keys: WebKeys::default(),
            fetch_enabled: true,
            ..Options::default()
        });
        let summaries = registry.summaries();

        // The LISTED set is the TS page: 48 rows minus the five `listed: false` rows THIS table
        // carries (`toolCancel`, `threadDelete`, `threadSend`, `threadRead`, `threadList`). TS
        // withholds FIVE runtime names with that flag, and since W8b/T18 this build mirrors ALL
        // FIVE (`threadDelete` was ported: the row joined `ENTRIES` and `UNLISTED` together).
        assert_eq!(summaries.len(), ENTRIES.len() - UNLISTED_EXPECTED.len());
        assert_eq!(ENTRIES.len(), 48);
        assert_eq!(summaries[0].name, "toolRegistry");
        assert_eq!(summaries[0].group, "Core tools");

        // Wave 1: the manifest's renamed rows are the ONLY spelling this catalogue carries, and the
        // record-store row (`records`, `tool-manifest.ts` between `toolCreate` and `toolPatch`) is
        // listed like every other read-side row.
        for name in [
            "files",
            "tasks",
            "profiles",
            "chapters",
            "locations",
            "records",
        ] {
            assert!(
                summaries.iter().any(|row| row.name == name),
                "`{name}` is a current manifest row name and must be listed by GET /tools"
            );
        }

        for stale in [
            "fileList",
            "task",
            "profileManage",
            "chapterManage",
            "locationManage",
        ] {
            assert!(
                !summaries.iter().any(|row| row.name == stale),
                "`{stale}` was renamed in the manifest; a row still calling it that would advertise \
                 a name no preset, context pack or client sends anymore"
            );
        }
        // A4: a catalogued-only row advertises the capability it lacks, verbatim, while an executable
        // core row keeps the session-bound sentence. `toolRegistry` is row 0 of the catalogue, so this
        // is also the pin that the FIRST row a client sees is honest about what it cannot do.
        assert_eq!(
            summaries[0].availability,
            Some(ToolAvailability {
                state: ToolAvailabilityState::Available,
                environment: None,
                hint: missing_capability_hint("toolRegistry"),
            })
        );
        assert_eq!(
            missing_capability_hint("toolRegistry").as_deref(),
            Some(
                "this server does not support compiling and registering a tool from editable source (the runtime compiler), so \"toolRegistry\" cannot run here. The capability is on the port list; use the tools that are executable to make progress."
            ),
            "the capability sentence is pinned as a literal, not only through the helper"
        );
        assert_eq!(
            summaries
                .iter()
                .find(|row| row.name == "toolRequest")
                .expect("an executable core row")
                .availability,
            Some(ToolAvailability {
                state: ToolAvailabilityState::Available,
                environment: None,
                hint: Some(CORE_TOOL_SESSION_HINT.to_owned()),
            })
        );
        assert!(
            missing_capability_hint("toolRequest").is_none(),
            "a row the runtime stage executes has no missing capability to advertise"
        );

        let rows: Vec<(String, String)> = summaries
            .iter()
            .map(|row| (row.name.clone(), row.group.clone()))
            .collect();

        let index = |name: &str| rows.iter().position(|(row, _)| row == name).expect("a row");

        // The group boundaries the TypeScript route states (`api.test.ts:1134-1150`,
        // `server.test.ts:219`, `websearch.test.ts:112`). `threadFork` is the last LISTED runtime
        // row; `threadList` is no longer in this page at all (asserted below).
        assert!(index("threadFork") < index("syntax"));
        assert!(index("download") < index("timeNow"));
        assert!(index("textSummarize") < index("search"));
        assert_eq!(rows[index("search")].1.as_str(), "Web search");
        assert_eq!(rows[index("fetch")].1.as_str(), "Web fetch");
        assert_eq!(rows[index("read")].1, "Package presets");
        assert_eq!(rows[index("timeNow")].1, "Harness tools");

        // Names are unique, and every row the SHARED toolbox advertises is present.
        let mut names: Vec<&str> = summaries.iter().map(|row| row.name.as_str()).collect();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), summaries.len());

        for name in crate::registry::presets::SHARED_TOOL_NAMES {
            assert!(names.contains(&name), "{name} must stay catalogued");
        }

        // T7b: the four unlisted runtime rows are absent from the GLOBAL listing and its identified
        // read, while the session toolbox and the execution dispatch still resolve them.
        for name in UNLISTED_EXPECTED {
            assert!(
                !names.contains(&name),
                "{name} is `listed: false` in the manifest and must not appear in GET /tools"
            );
            assert!(
                registry.detail(name).is_none(),
                "{name} must not resolve on GET /tools/{{name}} either"
            );
            assert!(
                registry
                    .catalogue_summaries()
                    .iter()
                    .any(|row| row.name == *name),
                "{name} stays in the session toolbox, which reads the live registry"
            );
        }

        assert_eq!(registry.catalogue_summaries().len(), ENTRIES.len());
    }

    /// The five withheld names that exist as rows in this table (`toolCancel`, `threadDelete`,
    /// `threadSend`, `threadRead`, `threadList`), restated here so the test names the same set
    /// `catalogue::UNLISTED` does (a drift between the two is a catalogue bug worth failing on).
    /// The manifest marks FIVE runtime names `listed: false` - `tool-manifest.ts:1446, 2219, 2265,
    /// 2379, 2410` - and since W8b/T18 this list carries ALL FIVE (`threadDelete` (`:2219`) was
    /// ported: row, `UNLISTED` member and execution arm together).
    const UNLISTED_EXPECTED: [&str; 5] = [
        "toolCancel",
        "threadDelete",
        "threadSend",
        "threadRead",
        "threadList",
    ];

    #[test]
    fn search_states_its_environment_and_fetch_omits_nothing() {
        let keyless = ToolRegistry::with_options(Options {
            web_keys: WebKeys::default(),
            fetch_enabled: true,
            ..Options::default()
        });
        let rows = keyless
            .summaries()
            .into_iter()
            .map(|row| (row.name, row.availability))
            .collect::<Vec<_>>();
        let search = rows
            .iter()
            .find(|(name, _)| name == "search")
            .expect("a search row")
            .1
            .clone()
            .expect("search always states availability");

        assert_eq!(search.state, ToolAvailabilityState::Available);
        assert_eq!(
            search.environment, None,
            "search credentials come from the vault artifact, so the row names no environment variable"
        );
        assert_eq!(search.hint, None);

        let fetch = rows
            .iter()
            .find(|(name, _)| name == "fetch")
            .expect("a fetch row")
            .1
            .clone()
            .expect("fetch always states availability");

        assert_eq!(fetch.state, ToolAvailabilityState::Available);
        assert_eq!(
            fetch.environment,
            Some(vec!["EXA_API_KEY".to_owned(), "LINKUP_API_KEY".to_owned()])
        );

        let with_key = ToolRegistry::with_options(Options {
            web_keys: WebKeys {
                exa: Some("secret".to_owned()),
                tavily: None,
                linkup: None,
                // The published provider endpoints; only the keys are under test here.
                endpoint_base: None,
                // The download SSRF/DNS seams are test-only; production reads of the registry
                // leave them empty, which is what `Default` means here.
                ..WebKeys::default()
            },
            fetch_enabled: true,
            ..Options::default()
        });

        assert_eq!(
            with_key
                .summaries()
                .iter()
                .find(|row| row.name == "search")
                .expect("a search row")
                .availability
                .as_ref()
                .expect("availability")
                .state,
            ToolAvailabilityState::Available
        );

        // The credential never rides the row.
        let serialized = serde_json::to_string(&with_key.summaries()).expect("rows serialize");
        assert!(!serialized.contains("secret"));
    }

    #[test]
    fn the_detail_read_adds_the_schema_and_the_execution_gate() {
        let registry = ToolRegistry::new();
        let detail = registry.detail("timeNow").expect("a catalogued row");

        assert_eq!(detail.summary.group, "Harness tools");
        assert_eq!(detail.execution.scope, ToolExecutionScopeKind::Global);
        assert!(detail.execution.manual);

        let schema = detail.parameters.expect("a schema");

        assert_eq!(schema["properties"]["timezone"]["maxLength"], json!(64));
        assert_eq!(schema["required"], json!(["timezone"]));

        let core = registry.detail("tasks").expect("a catalogued row");
        assert_eq!(
            core.execution.scope,
            ToolExecutionScopeKind::SessionRequired
        );
        assert!(registry.detail("nope").is_none());
    }

    #[test]
    fn declarations_are_catalogue_ordered_and_hold_the_session_set() {
        let registry = ToolRegistry::new();
        let policy = ToolPolicy {
            enabled: vec!["shell".to_owned()],
            declared: vec!["read".to_owned(), "grep".to_owned()],
            created: vec![],
            subagents: vec!["summarizer".to_owned()],
            withheld: Vec::new(),
        };

        let names: Vec<String> = registry
            .declarations(&policy)
            .iter()
            .map(|decl| decl.name.clone())
            .collect();

        assert!(names.contains(&"shell".to_owned()));
        assert!(names.contains(&"read".to_owned()));
        assert!(names.contains(&"toolRequest".to_owned()));
        assert!(names.contains(&"tasks".to_owned()));

        // W7/T15 flipped `delegate`: the nested-run runtime landed, so a subagent roster now BUYS
        // the declaration (the live projection carries the legal-targets enum). The same rule covers
        // every name still in `MISSING_CAPABILITY`; an explicitly enabled one is the case that used
        // to leak through `policy.enabled`, and it is what `toolRequest` used to be able to surface.
        assert!(
            names.contains(&"delegate".to_owned()),
            "a delegating roster declares the door"
        );

        let enabled_only = ToolPolicy {
            enabled: vec!["canvas".to_owned(), "threadRead".to_owned()],
            ..ToolPolicy::default()
        };
        let offered: Vec<String> = registry
            .declarations(&enabled_only)
            .iter()
            .map(|decl| decl.name.clone())
            .collect();

        // The default canvas posture is enabled and executable, so an explicit grant now reaches
        // it. `threadRead` rides the declaration by the core rule, not by the enabled grant.
        assert!(
            offered.iter().any(|name| name == "canvas"),
            "the default-on canvas family accepts an explicit grant: {offered:?}"
        );
        assert!(
            offered.iter().any(|name| name == "threadRead"),
            "W8: the flipped read door is declared: {offered:?}"
        );
        assert!(offered.iter().any(|name| name == "toolRequest"));

        // The registration gate remains observable through a synthetic no-options caller posture.
        let disabled = ToolRegistry::with_options(Options {
            web_keys: WebKeys::default(),
            fetch_enabled: true,
            browser: None,
            canvas: None,
            ..Options::default()
        });
        let disabled_offered: Vec<String> = disabled
            .declarations(&enabled_only)
            .iter()
            .map(|decl| decl.name.clone())
            .collect();

        assert!(
            !disabled_offered.iter().any(|name| name == "canvas"),
            "an explicitly unconfigured row is offered to neither model nor toolRequest: {disabled_offered:?}"
        );

        // Catalogue order, not policy order.
        let position = |name: &str| names.iter().position(|row| row == name).expect("declared");
        assert!(position("read") < position("shell"));
        assert!(position("toolRequest") < position("tasks"));

        // Every declaration carries its schema.
        assert!(
            registry
                .declarations(&policy)
                .iter()
                .all(|decl| decl.parameters.is_some())
        );

        // Without subagents, `delegate` is not offered.
        let alone = registry.declarations(&ToolPolicy::default());
        assert!(
            !alone
                .iter()
                .any(|decl| decl.name == "delegate" || decl.name == "files")
        );
        assert!(alone.iter().any(|decl| decl.name == "toolRequest"));
    }

    #[test]
    fn an_unknown_tool_is_rejected_with_the_discovery_pointer() {
        let options = Options {
            web_keys: WebKeys::default(),
            fetch_enabled: true,
            ..Options::default()
        };
        let message = unknown_tool_message("nope", &ToolPolicy::default(), &options, false);

        assert!(message.starts_with("Tool \"nope\" is not registered. Available tools: "));
        assert!(message.contains("Call toolRequest with capability tags to search the catalogue."));
        assert!(message.contains("read"));
        // T21-A4: the empty-policy answer is the ACTUAL declaration set, never the static table.
        assert!(!message.contains("delegate"));
        // W8/T17: `threadRead` LEFT the missing-capability list, so the core rule now declares it
        // and the actual set names it — the pin moved WITH the flip, not around it.
        assert!(message.contains("threadRead"));
        assert!(!message.contains("records"));

        let with_policy = unknown_tool_message(
            "nope",
            &ToolPolicy {
                declared: vec!["read".to_owned()],
                ..ToolPolicy::default()
            },
            &options,
            false,
        );

        assert!(with_policy.contains("Available tools: "));
        assert!(with_policy.contains("read"));

        // A model with NOTHING callable gets the reference's `none` arm (`|| 'none'`), not the
        // whole catalogue. W8/T17: `threadList`/`threadRead` ride the core rule on an EMPTY
        // policy, so the withheld list must name them too for the arm to stay honest.
        let mut withheld: Vec<String> = ["search", "toolRequest"]
            .into_iter()
            .map(str::to_owned)
            .collect();
        withheld.extend(
            [
                "tasks",
                "fetch",
                "read",
                "write",
                "edit",
                "glob",
                "grep",
                "threadList",
                "threadRead",
                "threadSend",
                "threadDelete",
            ]
            .into_iter()
            .map(str::to_owned),
        );
        let none = unknown_tool_message(
            "nope",
            &ToolPolicy {
                withheld,
                ..ToolPolicy::default()
            },
            &options,
            true,
        );

        assert!(none.contains("Available tools: none."));
    }
}
