//! The per-database-root runtime: everything one `/v1/harness` deployment owns, built once.
//!
//! TypeScript origin: `src/server/runtime.ts` (`createHarnessRuntime` + the
//! `Map<string, HarnessRuntime>` cache behind `getHarnessRuntime`) plus the construction half of
//! `src/server/start.ts` (the standalone listener builds the same graph eagerly). The gateway
//! selects the runtime BY DATABASE ROOT (`service.ts:399-410`, `runtime.ts:287-308`: "Two
//! different roots NEVER share a runtime ... a supplied root can never be silently ignored"), and
//! this module is the port of that rule: the cache key is the canonical database root, and the
//! first request for a root pays for the `.env` load, the document read and the store open.
//!
//! WHY LAZY (`runtime.ts:3-11`): a route module must not read `.env`, build a provider catalogue,
//! or construct sessions at import time - "route modules only describe a URL and a handler". The
//! Rust equivalent is a `router()` that carries only the root, so nothing exists until a request
//! arrives, and an embedder that serves several roots keeps several isolated graphs.
//!
//! ORDER OF CONSTRUCTION IS LOAD-BEARING and is TS's (`runtime.ts:139-221`):
//!   1. `.env` load, before the configuration and before the tool catalogue, for
//!      unrelated harness settings; the default Exa search key/endpoint are read
//!      separately from the generated `services-exa` vault artifact when the
//!      catalogue is built (`knowledge.md` T4: a host that loads settings later must
//!      build the registry afterwards);
//!   2. the configuration (`load_server_config`), which validates every `HARNESS_*` value, immediately
//!      followed by the RUNTIME-SUPPORT gate (`validate_supported_execution`): an execution mode this
//!      build cannot provide is refused there, before the document is read, because the TS server
//!      aborts rather than degrading a `worker` deployment to an inline run;
//!   3. `state.json` + `agents.json`, read BEFORE any session is constructed, so the registry is
//!      rebuilt first and a session's harness resolves from its own frozen copy afterwards;
//!   4. the registry replay (tombstones first, then saved rows) and the agent overlay;
//!   5. the tool catalogue, the turn executor, the projector factory, then the store.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock, RwLock};

use crate::agents::AgentCatalogue;
use crate::config::{self, HarnessRuntimeSettings, ServerConfig};
use crate::contract::RunnerSettingsInput;
use crate::environment;
use crate::error::ApiError;
use crate::events::EventHub;
use crate::package_root;
use crate::persistence;
use crate::ports::{ProjectorFactory, StreamExists, ToolRuntime, TurnExecutor};
use crate::projector::TurnProjectorFactory;
use crate::registry::HarnessRegistry;
use crate::store::Store;
use crate::store::StoreConfig;
use crate::store::actions::StoreTaskHost;
use crate::stream;
use crate::tools::ToolRegistry;
use crate::turn::AgentExecutor;

/// The live graph one database root runs. `HarnessRuntime` in `runtime.ts:64-97`, with the two
/// members that graph holds implicitly (`defaults` + `settings`) resolved into ONE settings owner
/// plus the three credential channels the T28 rule needs.
///
/// Every collaborator is an `Arc` because the store keeps its own strong references to the same
/// objects (`Store::open` takes them by value), so a route that reaches a collaborator through the
/// runtime is touching the store's copy, not a second one - except where `knowledge.md`'s T5a
/// section records the two snapshots the store cannot advance.
pub struct HarnessRuntime {
    /// The database root this runtime persists below (`<root>/harness/state.json`).
    ///
    /// Lexically normalized, never the `\\?\`-verbatim form `std::fs::canonicalize` returns on
    /// Windows: this value appears in logs and in the store's directory names, and a printable
    /// path is what an operator can act on. The cache key is the canonical form instead.
    pub root: PathBuf,
    /// The `.env` status this runtime booted with (`environment.ts:52-57` reports it; values
    /// never live here).
    pub environment: environment::HarnessEnvironment,
    /// The EFFECTIVE provider defaults plus the deployment runtime knobs.
    ///
    /// `globalSettings` (`api.ts:822-829`): `base_url` and `model` move under `PATCH /config`, and
    /// `api_key` carries the process credential the outbound provider calls use. A write replaces
    /// the whole value, so a reader that holds the guard sees a consistent trio, never a torn pair.
    pub settings: Arc<RwLock<ServerConfig>>,
    /// The one epoch/revision plane this runtime publishes through (`runtime.ts:241`). REST and
    /// the stream read the SAME counters, which is the only way the contract's "compare a revision
    /// within one epoch" rule can hold across both transports.
    pub hub: Arc<EventHub>,
    /// The harness definition registry (`runtime.ts:168-199`), mutable because `POST/PATCH/DELETE
    /// /harnesses` write through it.
    pub registry: Arc<RwLock<HarnessRegistry>>,
    /// The trusted catalogue plus the global agent overlay (`runtime.ts:166`,
    /// `harnesses/agent-state.ts`), mutable because `PATCH/DELETE /agents/{id}` writes through it.
    pub agents: Arc<RwLock<AgentCatalogue>>,
    /// The tool catalogue and its executable half. Built AFTER the `.env` load on purpose, and
    /// therefore never rebuilt: availability is a boot-time fact (`tools/mod.rs` `Options`).
    pub tools: Arc<ToolRegistry>,
    /// The turn engine (`ports::TurnExecutor`).
    pub executor: Arc<dyn TurnExecutor>,
    /// The display projector factory (`ports::ProjectorFactory`).
    pub projector: Arc<dyn ProjectorFactory>,
    /// The session store - the single source of truth for sessions, turns, threads and
    /// transcripts. Host routes never touch a session aggregate directly.
    pub store: Arc<Store>,
    /// The live update stream's broker (`stream/mount.ts`'s `createHarnessStreamMount` broker, held by
    /// the runtime rather than by the listener because its lifetime is the RUNTIME: one epoch, one set
    /// of subscription tables, and one replay-window set per database root).
    ///
    /// It is wired to the SAME hub the REST surface publishes through, so a mutation a route commits
    /// fans out to every live stream in this process without a route importing the stream module, and a
    /// `subscription_state` revision can never disagree with the `X-Harness-Revision` a page carried
    /// (`knowledge.md` "Event hub"). It also answers `unknown_resource` through
    /// [`crate::ports::StreamExists`] on the store above.
    pub stream_broker: Arc<stream::StreamBroker>,
    /// The credential channels `api.ts:795-833` keeps separate (`globalSettings.apiKey`,
    /// `globalSettings.hasKey`, `credentialBaseURL`) plus the boot document they reset to.
    pub credentials: Mutex<CredentialState>,
    /// Serializes host-view publication (T21-B7): cloning `registry`/`agents`/`settings`, assigning
    /// the result into the store, and writing the document are ONE unit. Without it a save could
    /// clone an older host view, lose the store-lock race to a newer save, and then publish the
    /// older host members after it, erasing a completed host write.
    ///
    /// Lock order is unchanged: this gate is taken OUTSIDE the three host locks and the store lock,
    /// and no path takes it while holding either. `save`/`sync_store` are its only takers.
    save_gate: Mutex<()>,
}

/// The three credential channels of `api.ts:795-838`, in one lock.
///
/// TS splits them because conflating them was the T28 defect: the advertised defaults document
/// used to hand the literal string `'configured'` to a real provider call instead of the secret.
/// Each channel answers a different question, so each is stored separately:
///
/// * `boot_*` - the shipped state, i.e. the RESET TARGET. A `null` write to any settings key
///   restores exactly this, including the credential AND the provider it belongs to
///   (`api.ts:1428-1431`: "resetting the key restores the SHIPPED credential together with the
///   provider it belongs to - not 'no key', and not the same key pointed at an endpoint a later
///   `base_url` patch happened to move").
/// * `api_key` - the ACTUAL key this process may send. `''` means none. It is never serialized to
///   a client, only its presence is (`config.settings().api_key` is the same value, kept in step
///   so the outbound paths and the advertisement cannot disagree).
/// * `has_key` - the client-visible CLAIM (`has_api_key`). `declares_credential` is true when an
///   embedding host injected the settings channel, in which case the claim is NOT authority and
///   only the real key is (`api.ts:860-868`). A standalone process has no injected channel, so
///   its claim is its own and stands on its own.
/// * `credential_base_url` - the provider the CURRENT key was issued for. Moved ONLY by an
///   explicit `api_key` write (`api.ts:831-833`), never by a `base_url` patch: a base URL move
///   changes where sessions GO, not whose secret may travel.
#[derive(Debug, Clone)]
pub struct CredentialState {
    /// The provider base URL the process booted with (before any saved `globalSettings`).
    pub boot_base_url: String,
    /// The model id the process booted with.
    pub boot_model: String,
    /// The credential the process booted with (`bootCredential.apiKey`).
    pub boot_api_key: String,
    /// The claim that booted with it (`defaults.hasApiKey`).
    pub boot_has_key: bool,
    /// Whether an injected `settings` channel states this process's credential
    /// (`api.ts:838`). A standalone start has none, so it is `false`.
    pub declares_credential: bool,
    /// The live key (`globalSettings.apiKey`).
    pub api_key: String,
    /// The live claim (`globalSettings.hasKey`).
    pub has_key: bool,
    /// The provider the live key belongs to (`credentialBaseURL`).
    pub credential_base_url: String,
}

impl CredentialState {
    /// The boot state, from the configuration the runtime resolved
    /// (`api.ts:817-838`: `bootCredential` + `globalSettings` + `credentialBaseURL`).
    #[must_use]
    pub fn boot(config: &ServerConfig) -> Self {
        let key = config.api_key.trim().to_string();
        let has_key = !key.is_empty();

        Self {
            boot_base_url: config.base_url.clone(),
            boot_model: config.model.clone(),
            credential_base_url: config.base_url.clone(),
            boot_api_key: key.clone(),
            boot_has_key: has_key,
            // The standalone host has no injected settings channel: `HARNESS_API_KEY` IS this
            // process's statement about its own credential.
            declares_credential: false,
            api_key: key,
            has_key,
        }
    }

    /// The (key, provider) pair for ONE outbound provider call (`api.ts:875-878
    /// providerCredential`), handed to the merge as the scoping source so the scope check
    /// compares against the provider the key belongs to - never against a base URL the merge may
    /// have just moved. `model` is carried for shape only; the credential rule never reads it.
    #[must_use]
    pub fn provider_credential(&self) -> HarnessRuntimeSettings {
        HarnessRuntimeSettings {
            base_url: self.credential_base_url.clone(),
            api_key: self.api_key.clone(),
            model: String::new(),
        }
    }

    /// What `defaults.has_api_key` may honestly claim (`api.ts:860-868`): the real key when this
    /// process holds one, otherwise the deployment's own claim - but only while no injected
    /// channel overrides it, because an injected `settings` object is the authoritative statement.
    #[must_use]
    pub fn advertised_has_api_key(&self) -> bool {
        !self.api_key.trim().is_empty() || (self.has_key && !self.declares_credential)
    }

    /// Applies one COMMITTED config patch to the credential channels (`api.ts:1424-1446`), in the
    /// TS order: the reset first, then an issued key, so a body that states both ends with the
    /// issued credential and its scope, exactly as the "order-independent" comment requires.
    ///
    /// `reset_key`/`issued_key` are the two flags `patchConfig` collects while validating the
    /// candidate; `next_key` is the trimmed string the body stated.
    pub fn apply_patch(
        &mut self,
        reset_key: bool,
        issued_key: bool,
        next_key: Option<&str>,
        effective_base_url: &str,
    ) {
        if reset_key {
            self.api_key = self.boot_api_key.clone();
            self.has_key = self.boot_has_key;
            self.credential_base_url = self.boot_base_url.clone();
        }

        if issued_key {
            let key = next_key.unwrap_or_default().trim().to_string();
            self.api_key = key.clone();
            self.credential_base_url = effective_base_url.to_string();
            // The claim follows a credential this process actually issued; an explicit empty
            // string means "no key" (`api.ts:1441-1445`).
            self.has_key = !key.trim().is_empty();
        }
    }
}

/// The process-wide runtime cache (`runtime.ts:291 runtimes`), keyed by the canonical database
/// root. `''` in TS is the in-memory runtime; this crate always persists, so every key is a root.
static RUNTIMES: OnceLock<Mutex<BTreeMap<PathBuf, Arc<HarnessRuntime>>>> = OnceLock::new();

/// The cache map, created on first use. A poisoned lock is taken anyway: the map holds `Arc`s, so
/// a panic under the lock loses nothing worth recovering.
fn cache() -> &'static Mutex<BTreeMap<PathBuf, Arc<HarnessRuntime>>> {
    RUNTIMES.get_or_init(|| Mutex::new(BTreeMap::new()))
}

/// The cache key for a root: the canonical path when the directory exists, the lexically
/// normalized path when it does not (`normalizeHarnessDatabaseRoot` resolves to an absolute path
/// and refuses nothing, so both spellings of one directory must land on one runtime).
///
/// `std::fs::canonicalize` is what makes `Temp/x` and `Temp/./x` share one store instead of
/// opening two documents over the same files.
#[must_use]
pub fn canonical_root(root: &Path) -> PathBuf {
    match std::fs::canonicalize(root) {
        Ok(path) => path,
        Err(_) => package_root::normalize_lexically(root),
    }
}

/// The cache key actually used: the canonical form of a root that may not exist yet, reduced to
/// the same value a later `canonicalize` would produce for it.
///
/// A verbatim `\\?\` path and its plain spelling must never sit in the map as two entries, so the
/// prefix is compared AFTER stripping it, and a relative root keeps its `..` resolution lexical.
fn cache_key(root: &Path) -> PathBuf {
    let canonical = canonical_root(root);

    // Windows `canonicalize` adds a verbatim prefix; the same directory addressed through a
    // not-yet-created subpath has no prefix at all. Keying on the stripped form unifies both.
    let text = canonical.to_string_lossy().to_string();

    match text.strip_prefix(r"\\?\") {
        Some(stripped) => PathBuf::from(stripped),
        None => canonical,
    }
}

/// Returns the runtime for `root`, building it on first use (`getHarnessRuntime`).
///
/// The cache lock is held ACROSS the build, so two concurrent first requests for one root cannot
/// each open a store over the same `state.json` (TS is single-threaded and gets this for free).
/// Nothing here awaits, so the held lock can never span a suspension point.
///
/// A failed build is NOT cached (`runtime.ts:296-308`: "A corrupt database throws on creation and
/// is NOT replaced by an empty one: every later request for that root fails clearly until the file
/// is fixed"), so a retry after fixing the file succeeds without a restart. The unsupported
/// execution mode is one of those failures ([`validate_supported_execution`]), which is how the
/// gateway's FIRST request answers 400 instead of silently serving an inline turn.
///
/// # Errors
///
/// [`ApiError::bad_request`] (400) when a provider or runtime setting is unusable or a runtime knob
/// names a mode this build cannot provide - the `SettingsError`/`ServerRuntimeError` case, which
/// TS's dispatcher also answers 400 for - and [`ApiError::internal`] (500) for anything else: an
/// unreadable or malformed document, or a saved registry this build cannot replay, both of which TS
/// wraps in `HarnessPersistenceError` and `service.ts:517-528` surfaces as a 500 with the real
/// message.
pub fn runtime_for(root: &Path) -> Result<Arc<HarnessRuntime>, ApiError> {
    cached_or_build(root, || {
        // 1. `.env` first, and never an override (`environment.rs`, `dotenvy::from_path`).
        let environment = environment::load_harness_environment();

        // 2. Configuration + runtime knobs. A bad value is a 400 that names the variable.
        let config = config::load_server_config(&environment::harness_runtime_env())?;

        build_runtime(root, environment, config)
    })
}

/// The same runtime lookup with the caller's OWN loaded [`ServerConfig`], for an embedder that owns
/// its configuration channel and for the tests that must not write the process environment (writing
/// it is `unsafe` in edition 2024 and this crate forbids unsafe).
///
/// Only the SETTINGS are injected: the `.env` STATUS the runtime reports stays what this process
/// read, because that status is a fact about the boot, not a setting. A root that already has a
/// runtime returns it unchanged - the injected config applies when the runtime is BUILT, exactly
/// like the environment does through [`runtime_for`]. The support gate runs either way.
///
/// # Errors
///
/// Exactly the refusals of [`runtime_for`], including the 400 for an execution mode this build
/// cannot provide.
pub fn runtime_for_with(
    root: &Path,
    config: ServerConfig,
) -> Result<Arc<HarnessRuntime>, ApiError> {
    cached_or_build(root, || {
        build_runtime(root, environment::load_harness_environment(), config)
    })
}

/// The cache read-then-build-then-insert unit the two entry points above share, so the "one build
/// per root, a failed build is not cached" rule has exactly one implementation.
fn cached_or_build<F>(root: &Path, build: F) -> Result<Arc<HarnessRuntime>, ApiError>
where
    F: FnOnce() -> Result<HarnessRuntime, ApiError>,
{
    let key = cache_key(root);

    let mut guard = cache()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());

    if let Some(existing) = guard.get(&key) {
        return Ok(Arc::clone(existing));
    }

    let runtime = Arc::new(build()?);
    guard.insert(key, Arc::clone(&runtime));

    Ok(runtime)
}

// ---------------------------------------------------------------------------
// Runtime-support gate
// ---------------------------------------------------------------------------

/// The only execution mode this Rust build can actually provide.
///
/// `config.rs` accepts `inline` | `worker` because it ports the TS loader verbatim, and the loader
/// is also what a settings review uses - so acceptance is the parser's business and SUPPORT is a
/// separate fact owned here. The TS server treats `worker` as a promise it never breaks: a lane
/// that cannot be isolated aborts the start (`workers/capability.ts`, `workers/io-client.ts:282`,
/// `sessions.ts:1513-1516`) rather than running inline. This build has no worker backend at all, so
/// the honest equivalent of that promise is a refusal at the same moment, never a silent fallback.
pub const SUPPORTED_EXECUTION_MODE: &str = "inline";

/// The one sentence an unsupported knob produces, naming the field, the value, the variable that
/// set it, and the fact that no silent fallback follows.
fn unsupported_execution_issue(field: &str, variable: &str, value: &str) -> String {
    format!(
        "{field} \"{value}\" is not supported in this Rust build; only \
         \"{SUPPORTED_EXECUTION_MODE}\" is available. Unset {variable} or set it to \
         \"{SUPPORTED_EXECUTION_MODE}\" - this build never runs a \"{value}\" deployment inline \
         silently."
    )
}

/// Refuses a deployment this build cannot honour, BEFORE anything is constructed.
///
/// Deliberately NOT part of [`config::load_server_config`]: that loader is also what reports the
/// configuration back to an operator (`GET /config` prints `thread_execution`), and refusing there
/// would make a worker deployment unreportable. This gate is a separate, named support check, so a
/// host can still read what the deployment ASKED for while the runtime refuses to START on it.
///
/// Both knobs are checked in one pass and reported in one message (the same aggregation rule
/// `load_server_config` uses), so an operator who set both fixes them in one edit.
///
/// # Errors
///
/// [`ApiError::bad_request`] (400) prefixed `Invalid runtime settings: ` and naming the offending
/// environment variable, when `thread_execution` is anything but `inline` or `io_execution` is
/// anything but `inline`.
pub fn validate_supported_execution(config: &ServerConfig) -> Result<(), ApiError> {
    let mut issues: Vec<String> = Vec::new();

    if config.thread_execution != SUPPORTED_EXECUTION_MODE {
        issues.push(unsupported_execution_issue(
            "thread_execution",
            "HARNESS_THREAD_EXECUTION",
            &config.thread_execution,
        ));
    }

    if config.io_execution != SUPPORTED_EXECUTION_MODE {
        issues.push(unsupported_execution_issue(
            "io_execution",
            "HARNESS_IO_EXECUTION",
            &config.io_execution,
        ));
    }

    if issues.is_empty() {
        return Ok(());
    }

    Err(ApiError::bad_request(config::format_server_runtime_issues(
        &issues,
    )))
}

/// Drops every cached runtime. Tests use this to force a cold restart of one root (the same
/// directory read by a second runtime is how the "a saved config patch survives a restart" rule is
/// observed), and an embedder uses it to release a root it is done with.
///
/// In-flight requests keep working: each holds its own `Arc`, so this only means "the NEXT
/// request rebuilds".
pub fn clear_runtime_cache() {
    let mut guard = cache()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());

    guard.clear();
}

/// Drops one root's cached runtime, leaving every other root alone.
///
/// A test that wants to observe "a second process reading the same database" evicts ONLY its own
/// root: [`clear_runtime_cache`] would also drop the runtimes of the other tests running in
/// parallel, resetting their revision counters mid-assertion.
pub fn evict_runtime(root: &Path) {
    let mut guard = cache()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());

    guard.remove(&cache_key(root));
}

/// The cached runtime for a root, WITHOUT building one (`setHarnessRuntime`'s read side).
///
/// The shutdown checkpoint needs exactly this: a root that never served a request has no state to
/// flush, and opening a store at exit time would re-read the document it just wrote.
#[must_use]
pub fn cached_runtime(root: &Path) -> Option<Arc<HarnessRuntime>> {
    let guard = cache()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());

    guard.get(&cache_key(root)).map(Arc::clone)
}

/// Every cached runtime, for a shutdown that owns no root list.
///
/// `server::serve_on`'s shutdown arm and the standalone executable both need "close the streams of
/// whatever this process actually served", and a runtime is created lazily per database root
/// (`runtime.ts:299-308`), so the set of roots is only knowable from the cache. A root that never
/// served a request is absent, and therefore needs nothing.
#[must_use]
pub fn cached_runtimes() -> Vec<Arc<HarnessRuntime>> {
    let guard = cache()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());

    guard.values().map(Arc::clone).collect()
}

/// Builds one runtime (`createHarnessRuntime`). The error mapping is the brief's: 400 for bad
/// provider settings (already the status `load_server_config` raises) or an execution mode this
/// build cannot provide ([`validate_supported_execution`]), 500 for the disk and the replay.
///
/// The configuration is a PARAMETER rather than a read inside, so the two entry points above differ
/// only in where the settings came from, and the gate below fires for both.
fn build_runtime(
    root: &Path,
    environment: environment::HarnessEnvironment,
    config: ServerConfig,
) -> Result<HarnessRuntime, ApiError> {
    // The RUNTIME-SUPPORT gate, immediately after the settings are known and before the first
    // filesystem read: a deployment that asked for a lane worker gets the refusal without this
    // process touching `state.json`, which is the Rust shape of TS's startup abort.
    validate_supported_execution(&config)?;

    // THE STRICT BROWSER DEPENDENCY LOAD: validate the remaining executable/endpoint/performance
    // settings and aggregate every bad value into one startup refusal. There is no family enable
    // variable. A missing Chromium is not a startup error; it surfaces on the first browser call.
    let _browser_options = config::load_browser_config(&environment::harness_runtime_env())?;

    // THE STRICT CANVAS DEPENDENCY LOAD: validate the remaining scene/launch-posture settings.
    // There is no family enable variable. Missing binaries and endpoints are invocation-time
    // dependencies, while unusable configured values abort startup with the aggregated refusal.
    let _canvas_options = config::load_canvas_config(&environment::harness_runtime_env())?;

    // The BOOT document, kept aside because it is the reset target `PATCH /config` nulls point at
    // (`api.ts:789-793 shipped` + `:1384-1385`, which resets to `defaults`, i.e. the environment's
    // values - NOT to whatever a saved `globalSettings` later moved them to), and because
    // `bootCredential` is the credential `api_key: null` restores (`api.ts:1428-1431`).
    let boot_config = config.clone();
    let mut effective = config;
    let boot = effective.settings();

    // 3. The durable documents, read before any session exists.
    let database = persistence::read_harness_database(root)
        .map_err(|error| ApiError::internal(error.message))?;
    let agent_records = persistence::read_harness_agent_records(root)
        .map_err(|error| ApiError::internal(error.message))?;

    // 4a. The agent overlay is replayed BEFORE the registry reads the catalogue, because a saved
    // harness row may select a profile a later retirement took out of the selectable list
    // (`runtime.ts:162-168`: the overlay is read "at the same moment as state.json").
    let mut agents = AgentCatalogue::builtin();
    agents.apply_records(agent_records);

    // 4b. The SAVED global defaults are applied on top of the boot settings (`api.ts:840-849`,
    // `store.globalSettings`). The credential is NOT part of that record - `state.json` holds no
    // secret (`persistence.ts:1241`) - so `merge_settings` re-decides it: the boot key is kept
    // only when the saved base URL is still the provider it was issued for.
    let merged = match database
        .as_ref()
        .and_then(|database| database.global_settings.as_ref())
    {
        Some(saved) => {
            let input = RunnerSettingsInput {
                base_url: saved.base_url.clone(),
                api_key: None,
                model: saved.model.clone(),
            };

            config::merge_settings(&boot, &input)?
        }
        None => boot.clone(),
    };

    effective.base_url = merged.base_url.clone();
    effective.model = merged.model.clone();
    effective.api_key = merged.api_key.clone();
    let runtime_settings = effective.settings();
    // Kept aside because `effective` moves into the runtime's own lock, and the store needs its own
    // copy of the same loaded configuration (`Store::set_host_view`).
    let loaded_config = effective.clone();
    let settings = Arc::new(RwLock::new(effective));

    // 4c. The registry: shipped presets minus the tombstones, with the saved rows replayed onto
    // them. A row this build cannot replay aborts the whole start (TS's message verbatim).
    let registry = match database.as_ref() {
        Some(database) => HarnessRegistry::from_records(
            &runtime_settings,
            database.registry.clone(),
            database.deleted.clone().unwrap_or_default(),
            &agents,
        )
        .map_err(|error| {
            ApiError::internal(format!(
                "The saved harness registry could not be restored: {}",
                error.message
            ))
        })?,
        // A first boot: the shipped catalogue, with nothing tombstoned.
        None => HarnessRegistry::shipped(&runtime_settings, Vec::new()),
    };

    // 5. The collaborators. The catalogue resolves availability NOW, which is the point of the
    // ordering above; the executor and the projector are stateless factories.
    //
    // `downloads_root` is the ONE production wiring of the download destination: the sessions
    // directory, which is the directory the journal owns and `delete_session` removes, so a session's
    // downloaded bytes are removed with it (`tools/webdownload/download.tool.ts:294-311` is the
    // reference's same rule, supplied by its host).
    let tools = ToolRegistry::with_options(crate::tools::Options {
        downloads_root: Some(persistence::sessions_dir(root)),
        // R3: the live per-root deployment switch, so a PATCH reaches an already-running session's
        // very next declaration (`tool-settings.ts` "THREE consumers, one live provider"). The key is
        // the same normalized root the REST route uses (`HarnessRuntime::root`).
        tool_settings: crate::tools::settings::ToolSettings::at(package_root::normalize_lexically(
            root,
        )),
        ..crate::tools::Options::default()
    });
    let executor = AgentExecutor::new();
    let projector = TurnProjectorFactory::new();
    let task_host = Arc::new(StoreTaskHost::new());
    let hub = Arc::new(EventHub::new());

    // The store's host view is the live registry, not a boot copy: `sessions.ts:1827` resolves the
    // harness for a create from the store's CURRENT registry, so a `POST /harnesses` that committed
    // seconds ago has to be visible to the next `POST /sessions`.
    let store_registry = Arc::new(registry.clone());

    let store = Arc::new(Store::open(
        StoreConfig::at(root),
        runtime_settings.clone(),
        // The same rule for the catalogue: `api.ts:1707` reads the live `agentState`, so a
        // `PATCH /agents` lands in the next session's instruction ladder.
        Arc::new(agents.clone()),
        Arc::clone(&tools) as Arc<dyn ToolRuntime>,
        Arc::clone(&executor) as Arc<dyn TurnExecutor>,
        Arc::clone(&projector) as Arc<dyn ProjectorFactory>,
        store_registry,
        Arc::clone(&hub),
        Some(task_host),
    ));

    // The browser host map (W3/W4b): ONE per store, built by the tool registry only when the
    // strict load resolved a posture — the deployment-global one-shot capture pool PLUS the
    // PER-SESSION instance registries (TS `createBrowserInstanceRegistry` per harness). The
    // store hands each session's tool-context builders its OWN registry-bound host
    // (`browser_host_for`), so the `screenshot` `browserId` arm and the three instance rows
    // run over the calling session's registry in production wiring; the `screenshot` row
    // registers Live in exactly this condition.
    if let Some(browser_hosts) = tools.browser_hosts() {
        store.set_browser_hosts(Arc::clone(browser_hosts));
    }

    // The canvas registry map (W11/T22): ONE per store, built by the tool registry only
    // when the strict canvas load resolved a posture. The store's session-delete hook
    // disposes each session's scenes through it (the reset path deliberately does not —
    // the TS asymmetry), and the dispatch's canvas arms resolve the calling session's
    // registry from the same map.
    if let Some(canvas_hosts) = tools.canvas_hosts() {
        store.set_canvas_hosts(Arc::clone(canvas_hosts));
    }

    // `Store::open` can only derive the runtime knobs from the trio it is handed, so the loaded
    // `ServerConfig` goes in now: `runtime_execution` on a session resource is
    // `api-reads.ts:226 context.runtime.threadExecution`, i.e. `HARNESS_THREAD_EXECUTION`, and every
    // later host write re-pushes the view through `save` / `save_agents` (`sync_store`).
    store.set_host_view(
        Arc::new(registry.clone()),
        Arc::new(agents.clone()),
        loaded_config,
    );

    // 6. The stream broker, LAST because it reaches the store for the `unknown_resource` answer and
    // the hub for the epoch and the counters. Registering it on the hub is what makes every REST
    // mutation fan out to the live streams of this process: `stream/mount.ts:244-320`'s
    // `createStreamSources` bridge is the same seam, spelled as a listener because this crate's hub
    // already carries the published event.
    // The store answers `unknown_resource` through the trait object; the coercion is spelled with an
    // intermediate binding because `Arc::clone` would otherwise be inferred at the trait-object type.
    let store_ref: Arc<Store> = Arc::clone(&store);
    let exists: Arc<dyn StreamExists> = store_ref;
    let stream_broker = stream::StreamBroker::with_hub_listener(Arc::clone(&hub), exists);

    Ok(HarnessRuntime {
        root: package_root::normalize_lexically(root),
        environment,
        settings,
        hub,
        registry: Arc::new(RwLock::new(registry)),
        agents: Arc::new(RwLock::new(agents)),
        tools,
        executor,
        projector,
        store,
        stream_broker,
        // The boot document, not the merged one: see the `boot_config` note above.
        credentials: Mutex::new(CredentialState::boot(&boot_config)),
        save_gate: Mutex::new(()),
    })
}

impl HarnessRuntime {
    /// Builds ONE session's shipped-policy host: the bus a run loop dispatches through, the report
    /// the Plugins pane reads, and the store-backed `PluginRuntime` the handlers act through.
    ///
    /// This is the production construction point `PluginHost::run` was missing (issue 0017). The
    /// lane pump now installs it lazily through [`crate::store::Store::session_plugin_bus`] and
    /// dispatches `turn.before` / `turn.after` / `run.*` / `thread.idle` through the returned bus, so
    /// a real submitted turn reaches the summarize policy (summarize -> instruction commit -> lane
    /// raise). A caller may still construct it eagerly when it wires a session's pump; both routes
    /// install the same policies over the same settings handle.
    ///
    /// # Errors
    ///
    /// The plugin host's resolution/setup refusal, as the runtime's 500 shape.
    pub fn install_session_plugins(
        &self,
        session_id: &str,
    ) -> Result<crate::store::plugin_runtime::SessionPluginHost, ApiError> {
        crate::store::plugin_runtime::install_session_plugins(Arc::clone(&self.store), session_id)
    }

    /// The effective provider trio, read under the settings lock.
    #[must_use]
    pub fn effective_settings(&self) -> HarnessRuntimeSettings {
        let guard = self
            .settings
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        guard.settings()
    }

    /// The credential channels, cloned out of their lock so a caller never holds a `MutexGuard`
    /// across an await.
    #[must_use]
    pub fn credential_state(&self) -> CredentialState {
        let guard = self
            .credentials
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        guard.clone()
    }

    /// Commits the WHOLE durable state - every live session plus the host registry rows, the
    /// built-in tombstones and the operator's saved provider pair - in one `state.json` write. The
    /// store serializes all of it; this method supplies the runtime's live host snapshot.
    ///
    /// WHAT THE DOCUMENT CONTAINS (T21-B6, T24): the STORE is the canonical whole-document writer.
    /// `Store::database_of` builds it from ONE `StoreInner` view - the live session rows, that view's
    /// `host_registry` rows and tombstones, `host_config` as `globalSettings`, the plugin overrides,
    /// and the live `toolSettings` member - so this method no longer adds host members from outside.
    /// Its job is to move the runtime's live registry/agents/config into the store
    /// (`Store::commit_host_view`) and let that call write the whole document under one store guard.
    /// No route hand-builds a document, and an ordinary session/tool commit carries the same host
    /// members because it reads the same canonical view.
    ///
    /// PUBLICATION GATING (T21-B7): `save_gate` serializes every host publication from snapshot to
    /// write, so a save that cloned an older live view cannot publish it after a newer save. A
    /// session/tool commit does not take the gate; it reads host members and sessions under the store
    /// guard at write time, which is enough for it to publish one consistent state.
    ///
    /// TS's commit order is the same unit (`api.ts:765-779 commitAgentEdit`): the document first,
    /// the overlay file second. `save_agents` is therefore the second call.
    ///
    /// # Errors
    ///
    /// The persistence writer's refusal (an unwritable root). `commit_host_view` restores the previous
    /// store host view under the same guard before this returns, so a concurrent session commit can
    /// never publish the failed value; a route that also holds an undo point may roll its own live
    /// state back afterwards, which converges on the same previous values.
    pub fn save(&self) -> Result<(), ApiError> {
        // ONE PUBLICATION AT A TIME (T21-B7). The gate is held across the clone, the store assign
        // and the write, so a save that cloned an older host view cannot publish it AFTER a newer
        // save has already published: the later taker always clones the live state the earlier one
        // left. A session/tool commit needs no gate - it reads host and sessions from the SINGLE
        // store guard at write time.
        let _gate = self
            .save_gate
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        if !self.store.config().persist {
            // An in-memory root still has to see the host's live view; only the document is skipped.
            self.sync_store_locked();

            return Ok(());
        }

        // ONE CONSISTENT SNAPSHOT (T21-B7). Each host lock is taken and released before the store
        // lock, preserving the documented host -> store order; the store then assigns that snapshot
        // and writes the document under the SAME guard. The old shape released the store lock before
        // `write_harness_database`, so a newer session/tool commit could land in the gap and be
        // overwritten by the older document. `commit_host_view` is the one writer now.
        let registry = {
            let guard = self
                .registry
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());

            guard.clone()
        };

        let agents = {
            let guard = self
                .agents
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());

            guard.clone()
        };

        let config = {
            let guard = self
                .settings
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());

            guard.clone()
        };

        self.store
            .commit_host_view(Arc::new(registry), Arc::new(agents), config)
    }

    /// Copies the runtime's live host view into the store, in the order the lock rules require.
    ///
    /// Takes the publication gate first (T21-B7), so a sync cannot publish an older host view after
    /// a newer save. See [`HarnessRuntime::save`].
    pub fn sync_store(&self) {
        let _gate = self
            .save_gate
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        self.sync_store_locked();
    }

    /// [`HarnessRuntime::sync_store`] with the publication gate already held.
    ///
    /// Each value is CLONED out of its own lock and every lock is released BEFORE `set_host_view`
    /// takes the store mutex: the documented order is host lock -> store lock, and taking a host
    /// lock while holding the store lock is the inversion that deadlocks (`store/mod.rs` "THE LOCK").
    fn sync_store_locked(&self) {
        let registry = {
            let guard = self
                .registry
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());

            Arc::new(guard.clone())
        };

        let agents = {
            let guard = self
                .agents
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());

            Arc::new(guard.clone())
        };

        let config = {
            let guard = self
                .settings
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());

            guard.clone()
        };

        self.store.set_host_view(registry, agents, config);
    }

    /// Publishes the live stream frames as a host shutdown sees them: one `error` frame carrying
    /// `close_code` per connection, then the close (`stream/mount.ts`'s `broker.close(1001)`, and
    /// `close_all(1012)` for an epoch change).
    ///
    /// `stream::StreamBroker::close_all` is otherwise reachable only from tests: TS's start step calls
    /// it on the way out, and a stream that simply drops its socket instead gives a client no reason
    /// and no replay window to resume from.
    pub fn close_streams(&self, code: u16) {
        self.stream_broker.close_all(code);
    }

    /// The store-side shutdown step: stop claiming queued work, close the live streams, and write the
    /// final durable document.
    ///
    /// This is the honest shape of `start.ts:319-340` (`broker.close` -> `store.dispose()` ->
    /// `store.drainIo()`): the flag goes first so no pump starts new work behind the checkpoint, the
    /// sockets close second so no frame races it, and the document is written last because it is the
    /// step that can fail. `server::flush` keeps calling this on the standalone path.
    pub fn shutdown(&self) -> Result<(), ApiError> {
        self.store.begin_shutdown();
        self.close_streams(1001);

        self.save()
    }

    /// Commits the agent overlay to `<root>/harness/agents.json`
    /// (`persistence.ts:1679 writeHarnessAgentRecords`, reached through `api.ts:771`).
    ///
    /// Only what the operator CHANGED is written (`agent-state.ts:316-324`), never a copy of the
    /// catalogue text, so a restart replays decisions rather than prompts.
    pub fn save_agents(&self) -> Result<(), ApiError> {
        let records = {
            let agents = self
                .agents
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());

            agents.records()
        };

        persistence::write_harness_agent_records(&self.root, &records)?;

        // The overlay is durable, so the store reads the same decision list the next session and the
        // next turn resolve their instruction ladder from.
        self.sync_store();

        Ok(())
    }

    /// Replaces the agent catalogue with one rebuilt from `records` (the rollback half of
    /// `api.ts:765-777`: when the overlay write fails, the in-memory decision is put back before
    /// the refusal propagates, so no channel can disagree with it).
    ///
    /// A fresh `builtin()` is required because `apply_records` SETS entries without clearing them,
    /// so replaying onto the mutated catalogue would keep the decision that just failed.
    pub fn restore_agents(&self, records: Vec<persistence::HarnessAgentRecord>) {
        let mut next = AgentCatalogue::builtin();
        next.apply_records(records);

        let mut guard = self
            .agents
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        *guard = next;

        drop(guard);

        // The rollback has to reach the store too, or a failed overlay write leaves the session paths
        // resolving the decision the runtime just put back.
        self.sync_store();
    }

    /// Replaces the harness registry with a snapshot (the same rollback shape, for a definition
    /// write whose document commit failed).
    pub fn restore_registry(&self, registry: HarnessRegistry) {
        let mut guard = self
            .registry
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        *guard = registry;

        drop(guard);

        self.sync_store();
    }

    /// A snapshot of the registry, for a route that needs an undo point before mutating.
    #[must_use]
    pub fn registry_snapshot(&self) -> HarnessRegistry {
        let guard = self
            .registry
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        guard.clone()
    }

    /// This runtime's epoch (`api.epoch`, `runtime.ts:214-216`): one value for REST headers and
    /// the stream's `welcome`.
    #[must_use]
    pub fn epoch(&self) -> String {
        self.hub.epoch().to_owned()
    }

    /// The live stream broker this runtime owns (`stream/mount.ts`'s `mount.broker`).
    ///
    /// The stream upgrade takes it so a connection and a REST write share one subscription table, one
    /// set of sequences, and one set of parked replay windows; an embedder (T6's service route) reaches
    /// the same object through this accessor rather than building a second broker.
    #[must_use]
    pub fn stream_broker(&self) -> Arc<stream::StreamBroker> {
        Arc::clone(&self.stream_broker)
    }

    /// Advances one counter and publishes the change (`api.ts:1215-1221 publish` over
    /// `events.bumpRevision` + `events.publish`).
    ///
    /// The split is the contract's (`api-events.ts:299-316`): the publisher owns its counters, so
    /// a write bumps EVERY resource it moves and only then publishes, which reports where each
    /// counter stands. A route that bumps and publishes moves a counter exactly once, and a
    /// `PageMeta.revision` can therefore never disagree with a `subscription_state` frame.
    ///
    /// `bumps` is the list of `(resource, id)` pairs to advance; the same list is what the event
    /// reports.
    pub fn commit_revisions(
        &self,
        kind: &str,
        bumps: &[(&str, Option<&str>)],
        payload: serde_json::Value,
    ) {
        for (resource, id) in bumps {
            // The advance is what the publish below reports. A route that needs the figure for a
            // response header calls `hub.bump` itself, so the value here is deliberately dropped.
            let _advanced = self.hub.bump(resource, *id);
        }

        let resources: Vec<crate::events::ResourceRef> = bumps
            .iter()
            .map(|(resource, id)| crate::events::ResourceRef::new(*resource, *id))
            .collect();

        // `publish` reports the settled counters and fans the change out synchronously; the event it
        // returns is the stream layer's business, so a REST route discards it.
        let _event = self
            .hub
            .publish(kind, &resources, None, None, None, payload);
    }
}
