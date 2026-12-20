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
//! inventory omits it and a call answers "not registered"); the keyless `search` row and a disabled
//! `fetch` row are UNCONFIGURED (kept, with their availability state and `enabled: false`).
//!
//! PATHS ARE UNSANDBOXED ON PURPOSE: the TS tools run with the server process's
//! permissions, and a workspace agent legitimately reads an absolute path outside the
//! session's `cwd`. What IS refused is what no filesystem accepts: an empty path and a
//! NUL byte.

pub mod catalogue;
pub mod command;
pub mod discovery;
pub mod files;
pub mod inspect;
pub mod manage;
pub mod result;
pub mod settings;
pub mod ssrf;
pub mod syntax;
pub mod text;
pub mod validate;
pub mod web;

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

/// `harnesses/core.ts:69` `CORE_TOOL_SESSION_HINT` - the one sentence a client prints for
/// a session-bound row.
pub const CORE_TOOL_SESSION_HINT: &str =
    "Runs inside a session harness: send a sessionId with the call.";
/// `harnesses/websearch.ts:33` `WEBSEARCH_ENVIRONMENT` (names, never values).
pub const WEBSEARCH_ENVIRONMENT: [&str; 3] = web::SEARCH_ENVIRONMENT;
/// `harnesses/websearch.ts:38` `WEBSEARCH_UNCONFIGURED_HINT`.
pub const WEBSEARCH_UNCONFIGURED_HINT: &str = web::WEBSEARCH_UNCONFIGURED_HINT;
/// `harnesses/webfetch.ts:40` `WEBFETCH_ENVIRONMENT`.
pub const WEBFETCH_ENVIRONMENT: [&str; 2] = ["EXA_API_KEY", "LINKUP_API_KEY"];
/// `harnesses/webfetch.ts:44` `WEBFETCH_UNCONFIGURED_HINT`.
pub const WEBFETCH_UNCONFIGURED_HINT: &str = "Web fetch is not enabled on this server. Set `webfetch: true` (optionally with EXA_API_KEY or LINKUP_API_KEY for a hosted provider) and restart the harness server; the native provider needs no key.";

/// The catalogue rows this build lists but cannot execute, each with the capability the
/// model is missing (`knowledge.md` "Catalogued-only tools").
///
/// The first fourteen are ALL session-scoped: every one of them mutates or reads the live
/// registry, a per-session record store, the agent roster, or another conversation - none of
/// which the tool-runtime seam reaches. A created tool's body is the same story (`T3` registers
/// declarations, it cannot compile a body).
///
/// R2 (2026-12-20) added the nine rows the catalogue re-sync brought in: `knowledge` and
/// `sleep` (joined the manifest on 2026-11-27) and the seven browser/canvas rows the
/// underload harness grew 2026-11-28/29/30 (`screenshot`, `browser`, `userClick`, `userType`,
/// `canvas`, `userDraw`, `userView`). None has a Rust runtime here - the browser sessions, the
/// retained canvas scenes and the run-waking timer are all ports this build has not made - so
/// each is registered ABSENT exactly like the fourteen: never seeded, never declared, and the
/// LISTED rows carry the same refusal sentence `dispatch` answers with.
const MISSING_CAPABILITY: [(&str, &str); 23] = [
    (
        "toolRegistry",
        "compiling and registering a tool from editable source (the runtime compiler)",
    ),
    (
        "toolCreate",
        "authoring a new tool body at runtime (the runtime compiler)",
    ),
    ("records", "the session record store"),
    ("profiles", "the session profile record store"),
    ("chapters", "the session chapter record store"),
    ("locations", "the session location record store"),
    (
        "agentManage",
        "the live agent roster this session runs against",
    ),
    (
        "agentResult",
        "the agent result registry a finished run publishes",
    ),
    ("delegate", "nested agent runs (the delegation runtime)"),
    ("threadFork", "conversation forks (the branch runtime)"),
    (
        "toolCancel",
        "the background tool scheduler a cancellation would release",
    ),
    (
        "threadSend",
        "cross-conversation messaging (the thread runtime)",
    ),
    (
        "threadRead",
        "another conversation's transcript (the thread runtime)",
    ),
    (
        "threadList",
        "the session's conversation roster (the thread runtime)",
    ),
    ("knowledge", "the cross-session knowledge article store"),
    ("sleep", "the run-waking timer (the sleep runtime)"),
    (
        "screenshot",
        "the headless browser renderer (page snapshots)",
    ),
    ("browser", "the live browser session runtime"),
    ("userClick", "the live browser page's input runtime"),
    ("userType", "the live browser page's input runtime"),
    ("canvas", "the retained canvas drawing runtime"),
    ("userDraw", "the live canvas's draw runtime"),
    ("userView", "the live canvas's render runtime"),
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
    /// Deliberately LISTED but unusable until its provider is configured (`search` without a
    /// credential, `fetch` when the deployment switched it off). The toolbox keeps the row and
    /// states its availability; the management inventory keeps it too, but never calls it enabled.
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

    // The two environment rows are REGISTERED only when their provider exists
    // (`harnesses/index.ts:195-218` only adds them when configured). This build keeps their
    // catalogue rows visible so the Tools pane can say why, but they are not callable.
    if entry.group == Group::WebSearch && !options.web_keys.has_search_key() {
        return Registration::Unconfigured;
    }

    if entry.group == Group::WebFetch && !options.fetch_enabled {
        return Registration::Unconfigured;
    }

    Registration::Live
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

/// The knobs a deployment decides, resolved when the registry is BUILT
/// (`harnesses/index.ts:164-218` builds the catalogue after `.env` is loaded, so a
/// registry constructed before the environment exists would advertise the wrong state).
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
}

impl Default for Options {
    /// Reads the environment, exactly once, at construction.
    fn default() -> Self {
        Self {
            web_keys: WebKeys::from_environment(),
            fetch_enabled: true,
            downloads_root: None,
            tool_settings: ToolSettings::default(),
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
}

impl Default for ToolRegistry {
    fn default() -> Self {
        Self::new_inner(Options::default())
    }
}

impl ToolRegistry {
    /// A registry over the current environment (`createToolCatalogue()` with no explicit
    /// websearch/webfetch entry).
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::new(Self::new_inner(Options::default()))
    }

    /// A registry with the credentials and the `fetch` switch named by the caller - the
    /// seam tests and a `.env`-loading host need, because "construct after the
    /// environment" is a rule a library cannot enforce by itself.
    #[must_use]
    pub fn with_options(options: Options) -> Arc<Self> {
        Arc::new(Self::new_inner(options))
    }

    /// The shared construction path: one HTTP client with a connect timeout, so a dead
    /// provider cannot park a turn indefinitely.
    fn new_inner(options: Options) -> Self {
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .redirect(reqwest::redirect::Policy::limited(5))
            .build()
            .unwrap_or_default();

        Self { options, client }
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

    /// Every name this session may call: the always-declared core set, the two
    /// environment rows this deployment configured, `delegate` when the harness has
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
    /// the core file tools, `delegate` when the roster spans ranks, and the two environment rows when
    /// this deployment configured them (`toolbox.ts:188-238`).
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

    // `delegate` is declared only where the harness has subagents (`toolbox.ts:228-233`). It is still
    // a catalogued-only row here (no nested-run runtime), so the capability filter above removes it;
    // the gate is kept so a later delegation stage inherits the right rule.
    if entry.name == crate::registry::presets::DELEGATE_TOOL_NAME {
        return !subagents.is_empty();
    }

    // `search` needs a credential and `fetch` needs the deployment opt-in (`toolbox.ts:208`
    // `CORE_ENVIRONMENT_TOOL_NAMES`: a keyless host is offline-safe).
    if entry.name == "search" {
        return options.web_keys.has_search_key();
    }

    if entry.name == "fetch" {
        return options.fetch_enabled;
    }

    false
}

/// The availability state of one catalogue row for a deployment's options.
///
/// A free function so `tools/manage.rs` can add the state to an unconfigured inventory row without
/// owning a registry; [`ToolRegistry::availability_of`] delegates here.
#[must_use]
pub fn availability_of(options: &Options, entry: &Entry) -> Option<ToolAvailability> {
    match entry.group {
        Group::Core => Some(ToolAvailability {
            state: ToolAvailabilityState::Available,
            environment: None,
            // A4: a name with no implementation says so, instead of borrowing the session-bound
            // hint of a Core row that DOES run. `missing_capability_hint` is the same function
            // `dispatch` refuses with, which is what keeps the two answers identical.
            hint: Some(
                missing_capability_hint(entry.name)
                    .unwrap_or_else(|| CORE_TOOL_SESSION_HINT.to_owned()),
            ),
        }),
        Group::WebSearch => Some(if options.web_keys.has_search_key() {
            ToolAvailability {
                state: ToolAvailabilityState::Available,
                environment: Some(
                    WEBSEARCH_ENVIRONMENT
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
                    WEBSEARCH_ENVIRONMENT
                        .iter()
                        .map(|name| (*name).to_owned())
                        .collect(),
                ),
                hint: Some(WEBSEARCH_UNCONFIGURED_HINT.to_owned()),
            }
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

    /// Every row the SERVER lists, in the order `GET /tools` emits them. The four rows withheld
    /// here are the `listed: false` rows this table carries at `tool-manifest.ts:1446, 2265, 2379,
    /// 2410`, exactly as `tools/descriptors.ts:290-328` withholds TS's five such runtime names from
    /// `RUNTIME_DESCRIPTORS` - the fifth, `threadDelete` (`:2219`), has no row here at all, see
    /// `catalogue`'s header. `search`/`fetch` also carry the flag in the manifest and stay listed,
    /// in this build and in TS, whose server re-appends them through their own factories. They stay
    /// resolvable through [`catalogue::find`] for the session toolbox and the execution dispatch.
    fn summaries(&self) -> Vec<ToolSummary> {
        catalogue::listed_entries()
            .map(|entry| self.summary_of(entry))
            .collect()
    }

    /// Every row of the generated table, which is what a SESSION toolbox walks: TS's
    /// `sessionToolRowsOf` reads the live harness registry (`api-reads.ts:831-836`), and that
    /// registry holds the withheld rows as well - FIVE names in TS (`tool-manifest.ts:1446, 2219,
    /// 2265, 2379, 2410`), four of which exist as rows here, because `threadDelete` was never
    /// ported.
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

        Box::pin(async move {
            let started = Instant::now();
            let name = ctx.name.clone();
            // The batch action form is the ONLY result delivered against the larger
            // `ACTION_BATCH_RESULT_BUDGET_BYTES` cap: ten free-text answers can legitimately
            // exceed 32 KiB. The form is read from the raw arguments before dispatch consumes
            // the context; every other call (including the legacy single question) keeps the
            // global 32 KiB budget, which is not moved.
            let action_batch = name == "actionRequest" && ctx.arguments.get("questions").is_some();
            let outcome = dispatch(&client, &options, ctx).await;

            match outcome {
                Ok(value) => {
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
async fn dispatch(
    client: &reqwest::Client,
    options: &Options,
    ctx: ToolExecCtx,
) -> Result<Value, ToolFailure> {
    let rejected = |message: String| Err(ToolFailure::Rejected(message));

    // ARGUMENTS: the runtime hands over parsed JSON; a non-object is a shape failure the
    // model can fix, and the schema is the thing to point at.
    if !(ctx.arguments.is_object() || ctx.arguments.is_null()) {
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

    // A top-level required-property check, which is the schema rule that actually fires
    // in practice (a full JSON-Schema validator is not a dependency of this crate). It runs AFTER
    // the gates so a model that guesses a withheld/evicted name reads the gate's sentence rather
    // than a schema complaint about a call it was never allowed to make.
    if let Some(missing) = missing_required(entry, &ctx.arguments) {
        return rejected(format!(
            "Tool \"{}\" received arguments that do not match its schema: missing required property \"{missing}\".",
            ctx.name
        ));
    }

    let cwd: PathBuf = ctx.cwd.clone();
    let arguments = ctx.arguments.clone();
    let signal = ctx.signal.clone();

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

        // The session-shared todo list: a pass-through of the host's own JSON answer.
        "tasks" => {
            let Some(host) = ctx.task_host.as_ref() else {
                return Err(ToolFailure::Failed(
                    "task needs this session's task board, and this run has none.".to_owned(),
                ));
            };

            host.execute(arguments).map_err(ToolFailure::Failed)
        }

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
/// `false` = sync, absence = the tool's default) is NOT read by this gate: it checks only
/// `required`, so for every entry that reaches `missing_required` the key is accepted and ignored
/// with no error text. The two MANAGEMENT entries are the exception ABOVE this gate: T21-A1's
/// `tools::validate::against_entry` strips the reserved key before its declared-schema check (and
/// rejects a non-boolean), so `additionalProperties:false` never sees it; a property the tool's own
/// schema declares is not stripped. That split is the honest outcome rather than a shortcut because
/// a background launch needs the scheduler this crate does not have: every call settles with
/// `pending: []` (`turn.rs:708`) and `HarnessPendingTool` is never minted (`contract.rs:891-896`).
/// The key is never added to the advertised schema either, and that decision plus its scope are
/// recorded in `docs/parity.md` ("Not ported, and not claimed"). Docs only: no behavior change.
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
    // `actionRequest` is a legal TS call. This runtime has NO background tool-call mode: the
    // turn loop awaits every call in order (`src/turn.rs:423-431`) and `ToolExecCtx`
    // (`src/ports.rs:161-190`) carries no mode field, so the switch changes nothing here. It is
    // accepted and IGNORED, exactly as it was before this validator started enforcing exact
    // keys; stripping it here keeps a legal spelling from being rejected as an unknown action
    // argument while every OTHER undeclared key stays a readable rejection. A non-boolean is the
    // reference's readable type refusal (shared with the management gate).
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

        // The LISTED set is the TS page: 45 rows minus the four `listed: false` rows THIS table
        // carries (`toolCancel`, `threadSend`, `threadRead`, `threadList`). TS withholds FIVE
        // runtime names with that flag - the fifth is `threadDelete` - and this build mirrors four
        // because `threadDelete` has no row here at all (no `Entry`, no `UNLISTED` member, no
        // execution arm), so the counts differ by that one unported name rather than by drift.
        assert_eq!(summaries.len(), ENTRIES.len() - UNLISTED_EXPECTED.len());
        assert_eq!(ENTRIES.len(), 45);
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

    /// The four withheld names that exist as rows in this table (`toolCancel`, `threadSend`,
    /// `threadRead`, `threadList`), restated here so the test names the same set
    /// `catalogue::UNLISTED` does (a drift between the two is a catalogue bug worth failing on).
    /// The manifest marks FIVE runtime names `listed: false` - `tool-manifest.ts:1446, 2219, 2265,
    /// 2379, 2410` - and this list carries four because the fifth, `threadDelete` (`:2219`), was
    /// never ported as a row (see `catalogue::UNLISTED`'s doc).
    const UNLISTED_EXPECTED: [&str; 4] = ["toolCancel", "threadSend", "threadRead", "threadList"];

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

        assert_eq!(search.state, ToolAvailabilityState::Unconfigured);
        assert_eq!(
            search.environment,
            Some(vec![
                "EXA_API_KEY".to_owned(),
                "TAVILY_API_KEY".to_owned(),
                "LINKUP_API_KEY".to_owned()
            ])
        );
        assert_eq!(search.hint.as_deref(), Some(WEBSEARCH_UNCONFIGURED_HINT));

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

        // T7b: `delegate` is catalogued-only in this build (no nested-run runtime), so it is NOT
        // offered even when the harness has subagents. The same rule covers every name in
        // `MISSING_CAPABILITY`; an explicitly enabled one is the case that used to leak through
        // `policy.enabled`, and it is what `toolRequest` used to be able to surface.
        assert!(
            !names.iter().any(|name| name == "delegate"),
            "a catalogued-only name is never declared"
        );

        let enabled_only = ToolPolicy {
            enabled: vec!["profiles".to_owned(), "threadRead".to_owned()],
            ..ToolPolicy::default()
        };
        let offered: Vec<String> = registry
            .declarations(&enabled_only)
            .iter()
            .map(|decl| decl.name.clone())
            .collect();

        assert!(
            !offered
                .iter()
                .any(|name| name == "profiles" || name == "threadRead"),
            "an enabled-but-unexecutable tool is offered to neither the model nor toolRequest: {offered:?}"
        );
        // The genuinely executable core pair is still offered, so the filter removed the two
        // names and not the whole list.
        assert!(offered.iter().any(|name| name == "toolRequest"));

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
        assert!(!message.contains("threadRead"));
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
        // whole catalogue.
        let mut withheld: Vec<String> = options
            .web_keys
            .has_search_key()
            .then(|| "search".to_owned())
            .into_iter()
            .collect();
        withheld.extend(
            [
                "toolRequest",
                "tasks",
                "fetch",
                "read",
                "write",
                "edit",
                "glob",
                "grep",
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
