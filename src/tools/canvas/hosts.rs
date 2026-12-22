//! The per-session canvas registry map (the W4b precedent): one `CanvasRegistry` per
//! session, minted lazily at a session's first canvas-family use and disposed when the
//! session ends. TS gives each session's harness its OWN registry
//! (`createCanvasInstanceRegistry` per harness); this crate serves every conversation
//! through one store, so per-harness is per-session.
//!
//! THE TS ASYMMETRY, STATED (pinned by the tests): `harness.dispose()` clears the scenes,
//! and `reset()` does NOT — a canvas is data, so a session reset keeps its canvases and
//! they die with the session's DELETE (and with the store's shutdown). The browser family
//! in THIS build disposes on both (W4b's own choice); the canvas family follows TS.
//!
//! THE SEAM: [`CanvasHostMap`] carries the optional injected renderer (the test door) and
//! the launch posture the DEFAULT renderer rides; each minted registry builds its default
//! engine renderer lazily on its FIRST render, so a session that never calls `userView`
//! never constructs an engine posture.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use crate::config::{BrowserOptions, CanvasOptions};
use crate::tools::canvas::registry::{CanvasBounds, CanvasRegistry};
use crate::tools::canvas::render::CanvasRenderer;

/// The per-session registry map: one registry per session plus the no-session bucket.
pub struct CanvasHostMap {
    /// The injected renderer (the test seam), or `None` for the default engine renderer.
    renderer: Option<Arc<dyn CanvasRenderer>>,
    /// The bounds every minted registry enforces.
    bounds: CanvasBounds,
    /// The launch posture the default renderer rides.
    posture: BrowserOptions,
    /// The lazily minted per-session registries, keyed by session id.
    sessions: Mutex<HashMap<String, Arc<CanvasRegistry>>>,
    /// The no-session bucket: the deployment-global posture a session-less call reaches
    /// (empty, unknown ids failing — the W4 browser map's same posture).
    global: Arc<CanvasRegistry>,
}

impl CanvasHostMap {
    /// The production map: the default renderer (built per registry on first render) over
    /// the options' posture and bounds.
    #[must_use]
    pub fn new(options: &CanvasOptions) -> Self {
        Self::with_seams(
            None,
            CanvasBounds::from_options(options),
            options.browser_options(),
        )
    }

    /// The seam constructor (tests and any host that brings its own renderer): the SAME
    /// map semantics over an injected renderer (or none, for the default).
    #[must_use]
    pub fn with_seams(
        renderer: Option<Arc<dyn CanvasRenderer>>,
        bounds: CanvasBounds,
        posture: BrowserOptions,
    ) -> Self {
        let global = Arc::new(CanvasRegistry::new(
            bounds,
            renderer.clone(),
            posture.clone(),
        ));

        Self {
            renderer,
            bounds,
            posture,
            sessions: Mutex::new(HashMap::new()),
            global,
        }
    }

    /// The session's registry, MINTED LAZILY at its first canvas-family use (TS: the
    /// harness's registry exists per harness; ids count from `canvas-1` per harness).
    #[must_use]
    pub fn for_session(&self, session_id: &str) -> Arc<CanvasRegistry> {
        let mut sessions = self.sessions.lock().expect("canvas host map");

        if let Some(registry) = sessions.get(session_id) {
            return Arc::clone(registry);
        }

        let registry = Arc::new(CanvasRegistry::new(
            self.bounds,
            self.renderer.clone(),
            self.posture.clone(),
        ));

        sessions.insert(session_id.to_owned(), Arc::clone(&registry));

        registry
    }

    /// The registry ONE call runs against: the calling session's (minted lazily), or the
    /// no-session bucket's when the call carries no session.
    #[must_use]
    pub fn registry_for(&self, session_id: Option<&str>) -> Arc<CanvasRegistry> {
        match session_id {
            None => Arc::clone(&self.global),
            Some(session_id) => self.for_session(session_id),
        }
    }

    /// Dispose ONE session's registry (TS harness `dispose()` on teardown): the entry
    /// leaves the map and its scenes drop. The session's NEXT use mints a fresh EMPTY
    /// registry — a restored session re-mints `canvas-1` (no persistence, no
    /// resurrection). A reset does NOT call this (the TS asymmetry above).
    pub fn dispose_session(&self, session_id: &str) {
        let removed = self
            .sessions
            .lock()
            .expect("canvas host map")
            .remove(session_id);

        if let Some(registry) = removed {
            registry.dispose();
        }
    }

    /// Dispose every session registry: the store-shutdown door.
    pub fn dispose_all(&self) {
        let registries: Vec<Arc<CanvasRegistry>> = self
            .sessions
            .lock()
            .expect("canvas host map")
            .drain()
            .map(|(_, registry)| registry)
            .collect();

        for registry in &registries {
            registry.dispose();
        }

        self.global.dispose();
    }

    /// THE SYNCHRONOUS SHUTDOWN DOOR (the store's `begin_shutdown` is sync): canvas
    /// disposal has no async half — dropping the scenes IS the teardown — so this runs
    /// directly, no runtime needed.
    pub fn shutdown(hosts: Arc<Self>) {
        hosts.dispose_all();
    }
}
