//! The per-session browser host map (W4b): the deployment-global one-shot capture pool
//! PLUS one instance registry per session — the Rust shape of TS's per-harness
//! `createBrowserInstanceRegistry` (`packages/underload/harness/src/engine/tools/browser/
//! instances.ts:344`, one per harness).
//!
//! WHY THE MAP EXISTS
//! ------------------
//! TS gives each session's harness its OWN registry: ids (`browser-<uuid>`) are random UUID v4
//! values and never reused, the `maxInstances` cap (default 4) counts per harness, and a
//! harness's `dispose()` kills exactly ITS instances. This crate serves every conversation
//! through ONE store, so per-harness maps to PER SESSION: this type owns
//! `session-id -> BrowserRegistry`, minted lazily at a session's first browser-family use
//! and disposed when the session ends (delete/reset) or the store shuts down. A disposed
//! (or never-minted) session id mints a FRESH EMPTY registry on next use — a restored or
//! restarted session mints fresh UUIDs (no persistence, no resurrection).
//!
//! WHAT STAYS GLOBAL: the one-shot capture pool (TS `playwright.ts`, keyed by launch
//! identity, concurrency 2, idle 60 s) is a PROCESS-level resource, not a per-session one —
//! it lives here ONCE ([`SessionBrowserHost::pool`] shared by every session host) and is
//! never moved per session. The launch spine (executable/endpoint detection) is shared
//! unchanged between the pool and the per-session registries.
//!
//! THE SEAMS: [`SessionBrowserHost`] implements [`crate::ports::BrowserHost`] over ONE
//! session's registry (`instance` is that registry's per-id accessor — the `screenshot`
//! `browserId` arm), and [`BrowserHostMap`] itself implements the same trait over the
//! NO-SESSION bucket (the deployment-global posture an absent/unknown session reaches —
//! "behaves as today": an empty registry, unknown-id sentences).
//!
//! WHY [`HostLauncher`] IS AN ENUM: the three instance doors are generic over a SIZED
//! launcher and are untouched by this wave's ownership, so the map's registries run over
//! ONE concrete launcher type that wraps the production Chromium spine or a seam test's
//! stub — the map carries both postures in one type, and the doors take its registry
//! without a bound change.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use futures_util::future::BoxFuture;

use crate::config::BrowserOptions;
use crate::ports::BrowserHost;

use super::chromium::{ChromiumEngine, ChromiumInstanceLauncher};
use super::gate::GatePosture;
use super::instances::{BrowserRegistry, InstanceSummary};
use super::stub::StubLauncher;
use super::{
    BrowserEngine, BrowserSession, EngineError, InstanceHandle, InstanceLauncher, LaunchSpec,
    OpenRequest,
};

/// The launcher the map's registries run over: the production Chromium spine, or the stub a
/// seam test injects. ONE concrete type for the whole map, so every session registry is the
/// same `BrowserRegistry<HostLauncher>` and the untouched generic doors accept it. Clone is
/// the Arc clone: the map mints one registry per session from the SAME shared spine.
#[derive(Clone)]
pub enum HostLauncher {
    /// The production spine (TS `createPlaywrightInstanceLauncher`): one Chromium per
    /// instance, endpoint winning over executable exactly as the capture spine does.
    Chromium(Arc<ChromiumInstanceLauncher>),
    /// The stub seam (tests): scripted handles, no Chromium.
    Stub(Arc<StubLauncher>),
}

impl HostLauncher {
    /// The production launcher over one posture.
    #[must_use]
    pub fn production(options: &BrowserOptions) -> Self {
        Self::Chromium(Arc::new(ChromiumInstanceLauncher::new(options.clone())))
    }

    /// The stub seam over one scripted launcher.
    #[must_use]
    pub fn stub(launcher: Arc<StubLauncher>) -> Self {
        Self::Stub(launcher)
    }
}

impl InstanceLauncher for HostLauncher {
    fn launch(
        &self,
        spec: &LaunchSpec,
    ) -> BoxFuture<'_, Result<Box<dyn InstanceHandle>, EngineError>> {
        match self {
            Self::Chromium(launcher) => launcher.launch(spec),
            Self::Stub(launcher) => launcher.launch(spec),
        }
    }
}

/// One session's browser seam: the shared deployment pool plus THAT session's registry.
///
/// The store wires this into a session's tool contexts (`Store::browser_host_for`), so the
/// `screenshot` `browserId` arm and the interaction doors answer from the CALLING session's
/// registry: `instance` is [`BrowserRegistry::session`], and `open`/`shutdown` ride the
/// process-level pool.
pub struct SessionBrowserHost {
    pool: Arc<dyn BrowserEngine>,
    registry: Arc<BrowserRegistry<HostLauncher>>,
}

impl SessionBrowserHost {
    /// A session host over the shared pool and a fresh registry for one session.
    #[must_use]
    pub fn new(
        pool: Arc<dyn BrowserEngine>,
        launcher: HostLauncher,
        posture: GatePosture,
        max_instances: usize,
    ) -> Self {
        Self::new_mode(pool, launcher, posture, max_instances, false)
    }

    /// Hidden legacy fixture host; production session hosts use [`new`](Self::new).
    #[doc(hidden)]
    #[must_use]
    pub fn new_legacy(
        pool: Arc<dyn BrowserEngine>,
        launcher: HostLauncher,
        posture: GatePosture,
        max_instances: usize,
    ) -> Self {
        Self::new_mode(pool, launcher, posture, max_instances, true)
    }

    fn new_mode(
        pool: Arc<dyn BrowserEngine>,
        launcher: HostLauncher,
        posture: GatePosture,
        max_instances: usize,
        legacy_ids: bool,
    ) -> Self {
        let registry = if legacy_ids {
            BrowserRegistry::new_legacy(Arc::new(launcher), posture, max_instances)
        } else {
            BrowserRegistry::new(Arc::new(launcher), posture, max_instances)
        };

        Self {
            pool,
            registry: Arc::new(registry),
        }
    }

    /// The session's registry — the dispatch's instance arms drive it, and a session's
    /// disposal kills through it.
    #[must_use]
    pub fn registry(&self) -> &Arc<BrowserRegistry<HostLauncher>> {
        &self.registry
    }
}

impl BrowserHost for SessionBrowserHost {
    fn open(
        &self,
        request: &OpenRequest,
    ) -> BoxFuture<'_, Result<Box<dyn BrowserSession>, EngineError>> {
        self.pool.open(request)
    }

    fn instance(&self, id: &str) -> Option<Arc<dyn BrowserSession>> {
        // THE PER-ID ACCESSOR (W4): the live page of THIS session's registry, or `None`
        // when this session never issued the id (or it died) — the door-side unknown-id
        // refusal is the registry's own sentence.
        self.registry.session(id)
    }

    fn shutdown(&self) -> BoxFuture<'_, ()> {
        self.pool.shutdown()
    }
}

/// The per-session registry map plus the deployment-global pool: one per store, built only
/// when the browser posture is present.
pub struct BrowserHostMap {
    /// The process-level one-shot capture pool, shared by every session host (never
    /// per-session — TS's pool is keyed by launch identity, not by harness).
    pool: Arc<dyn BrowserEngine>,
    /// The shared launch spine every per-session registry launches through.
    launcher: HostLauncher,
    /// The gate posture every registry is minted with (the deployment's, cloned per mint).
    posture: GatePosture,
    /// The per-session cap (TS `maxInstances`, default 4).
    max_instances: usize,
    /// Hidden legacy fixture mode; production maps always use UUID ids.
    legacy_ids: bool,
    /// The lazily minted per-session registries, keyed by session id.
    sessions: Mutex<HashMap<String, Arc<SessionBrowserHost>>>,
    /// The no-session bucket: the deployment-global registry an absent/unknown session
    /// reaches ("behaves as today" — W4's per-deployment registry, kept as the fallback).
    global: Arc<SessionBrowserHost>,
}

impl BrowserHostMap {
    /// The production map: the Chromium engine as the pool, the Chromium launcher as the
    /// shared spine, the deployment posture, and the per-session cap the deployment's
    /// `HARNESS_BROWSER_MAX_INSTANCES` resolved to (default 4 — TS `maxInstances`).
    #[must_use]
    pub fn new(options: &BrowserOptions) -> Self {
        let posture = GatePosture {
            allow_private_hosts: options.allow_private_hosts,
            allowed_hosts: options.allowed_hosts.clone(),
            resolver: crate::tools::ssrf::Resolver::default(),
        };

        Self::with_seams(
            Arc::new(ChromiumEngine::new(options.clone())),
            HostLauncher::production(options),
            posture,
            options.max_instances as usize,
        )
    }

    /// The seam constructor (tests and any host that brings its own engine/launcher): the
    /// SAME map semantics over scripted seams. `max_instances` is the per-session cap.
    #[must_use]
    pub fn with_seams(
        pool: Arc<dyn BrowserEngine>,
        launcher: HostLauncher,
        posture: GatePosture,
        max_instances: usize,
    ) -> Self {
        Self::with_seams_mode(pool, launcher, posture, max_instances, false)
    }

    /// Hidden legacy fixture map; production maps use [`with_seams`](Self::with_seams).
    #[doc(hidden)]
    #[must_use]
    pub fn with_seams_legacy(
        pool: Arc<dyn BrowserEngine>,
        launcher: HostLauncher,
        posture: GatePosture,
        max_instances: usize,
    ) -> Self {
        Self::with_seams_mode(pool, launcher, posture, max_instances, true)
    }

    fn with_seams_mode(
        pool: Arc<dyn BrowserEngine>,
        launcher: HostLauncher,
        posture: GatePosture,
        max_instances: usize,
        legacy_ids: bool,
    ) -> Self {
        let global = Arc::new(SessionBrowserHost::new_mode(
            Arc::clone(&pool),
            launcher.clone(),
            posture.clone(),
            max_instances,
            legacy_ids,
        ));

        Self {
            pool,
            launcher,
            posture,
            max_instances,
            legacy_ids,
            sessions: Mutex::new(HashMap::new()),
            global,
        }
    }

    /// The session's host, MINTED LAZILY at its first browser-family use (TS: the harness's
    /// registry exists per harness; each registry mints independent `browser-<uuid>` values).
    #[must_use]
    pub fn for_session(&self, session_id: &str) -> Arc<SessionBrowserHost> {
        let mut sessions = self.sessions.lock().expect("browser host map");

        if let Some(host) = sessions.get(session_id) {
            return Arc::clone(host);
        }

        let host = Arc::new(SessionBrowserHost::new_mode(
            Arc::clone(&self.pool),
            self.launcher.clone(),
            self.posture.clone(),
            self.max_instances,
            self.legacy_ids,
        ));

        sessions.insert(session_id.to_owned(), Arc::clone(&host));

        host
    }

    /// The no-session bucket's host: the deployment-global posture a session-less call
    /// reaches (the registry an absent session answers from — empty, unknown ids failing).
    #[must_use]
    pub fn global(&self) -> &Arc<SessionBrowserHost> {
        &self.global
    }

    /// The registry ONE call runs against: the calling session's (minted lazily), or the
    /// no-session bucket's when the call carries no session. Cap and id-minting live with
    /// the registry, so both are per-session by construction.
    #[must_use]
    pub fn registry_for(&self, session_id: Option<&str>) -> Arc<BrowserRegistry<HostLauncher>> {
        match session_id {
            None => Arc::clone(&self.global.registry),
            Some(session_id) => {
                let host = self.for_session(session_id);

                Arc::clone(host.registry())
            }
        }
    }

    /// Replace one session host with an injected seam host. This is a hidden test/embedding
    /// seam; normal runtime construction never replaces an already-minted session.
    #[doc(hidden)]
    pub fn replace_session_for_test(&self, session_id: &str, host: Arc<SessionBrowserHost>) {
        self.sessions
            .lock()
            .expect("browser host map")
            .insert(session_id.to_owned(), host);
    }

    /// Return an already-minted session host without creating an empty registry as a side effect
    /// of an inventory read or a disposal request.
    #[must_use]
    pub fn session_if_exists(&self, session_id: &str) -> Option<Arc<SessionBrowserHost>> {
        self.sessions
            .lock()
            .expect("browser host map")
            .get(session_id)
            .cloned()
    }

    /// List one session's live browser entries, including their original creator metadata. The
    /// one-shot capture pool is deliberately absent from this inventory.
    pub async fn list_session(&self, session_id: &str) -> Vec<InstanceSummary> {
        let Some(host) = self.session_if_exists(session_id) else {
            return Vec::new();
        };

        host.registry.list().await
    }

    /// Dispose only browser entries owned by `thread_ids` in one session. The registry close path
    /// awaits each entry's operation lock; no store lock is held while Chromium closes.
    pub async fn dispose_session_thread_ids(
        &self,
        session_id: &str,
        thread_ids: &std::collections::HashSet<String>,
    ) -> Vec<String> {
        let Some(host) = self.session_if_exists(session_id) else {
            return Vec::new();
        };

        host.registry.dispose_thread_ids(thread_ids).await
    }

    /// Dispose ONE session's registry (TS harness `dispose()` on teardown): the entry
    /// leaves the map and its live instances are killed. The session's NEXT use mints a
    /// fresh EMPTY registry — a restored session re-mints `browser-<uuid>` (TS `:369-375`).
    pub async fn dispose_session(&self, session_id: &str) {
        let removed = self
            .sessions
            .lock()
            .expect("browser host map")
            .remove(session_id);

        if let Some(host) = removed {
            host.registry.dispose().await;
        }
    }

    /// Dispose every session registry and close the pool: the store-shutdown door, async
    /// and complete. [`Self::shutdown`] is the synchronous caller's best-effort half.
    pub async fn dispose_all(&self) {
        let hosts: Vec<Arc<SessionBrowserHost>> = self
            .sessions
            .lock()
            .expect("browser host map")
            .drain()
            .map(|(_, host)| host)
            .collect();

        for host in &hosts {
            host.registry.dispose().await;
        }

        self.global.registry.dispose().await;
        self.pool.shutdown().await;
    }

    /// THE SYNCHRONOUS SHUTDOWN DOOR (the store's `begin_shutdown` is sync): with a runtime
    /// current, the full async disposal is spawned (the server exits moments later and the
    /// kill is best-effort); without one, every registry is marked disposed and drained —
    /// no handle can be awaited here, and the exiting process takes its Chromium children
    /// with it.
    pub fn shutdown(hosts: Arc<Self>) {
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move { hosts.dispose_all().await });

            return;
        }

        let drained: Vec<Arc<SessionBrowserHost>> = hosts
            .sessions
            .lock()
            .expect("browser host map")
            .drain()
            .map(|(_, host)| host)
            .collect();

        for host in drained {
            host.registry.mark_disposed();
        }

        hosts.global.registry.mark_disposed();
    }
}

impl BrowserHost for BrowserHostMap {
    fn open(
        &self,
        request: &OpenRequest,
    ) -> BoxFuture<'_, Result<Box<dyn BrowserSession>, EngineError>> {
        self.pool.open(request)
    }

    fn instance(&self, id: &str) -> Option<Arc<dyn BrowserSession>> {
        // The NO-SESSION bucket: a session-less call sees the deployment-global registry
        // (today's answer for an absent session — unknown ids fail there).
        self.global.instance(id)
    }

    fn shutdown(&self) -> BoxFuture<'_, ()> {
        self.pool.shutdown()
    }
}
