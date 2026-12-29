//! The canvas family: the scene model, the SVG projection, the per-session registry, the
//! renderer seam, and the three doors (`canvas`, `userDraw`, `userView`).
//!
//! TypeScript origin: `packages/underload/harness/src/engine/tools/canvas/**` (the scene
//! types in `engine/types/index.ts:4570-4846`, the registry in `instances.ts`, the
//! projection in `svg.ts`, the seam in `render.ts`, the doors in `index.ts` +
//! `surface/index.ts`), and the `surfaceId` dispatch in `surface/router.ts`.
//!
//! WHAT THIS MODULE IS NOT: it owns NO Chromium. The engine is reached through the
//! renderer seam ([`render::CanvasRenderer`]) on the FIRST `userView` render only —
//! `canvas` and `userDraw` move a vector scene and never construct an engine posture
//! (TS §7.5's rule, kept: the default renderer is built lazily by
//! [`registry::CanvasRegistry`]).
//!
//! ---------------------------------------------------------------------------
//! THE TWO STABLE INTERFACES
//! ---------------------------------------------------------------------------
//!
//! **1. The scene** — [`scene::CanvasScene`] is the pure document: six op shapes, array
//! order IS z-order, `revision` +1 per committed mutation. [`svg::scene_to_svg`] is the
//! total projection to one self-contained SVG document; [`svg::op_geometry`] is the SAME
//! box the `bounds`/`clipped` flags report.
//!
//! **2. The registry** — [`registry::CanvasRegistry`] is per-session (the W4b precedent:
//! [`hosts::CanvasHostMap`] mints one per session): random UUID v4 `canvas-<uuid>` ids never
//! reused, the cap (default 8, floored 1), the per-entry queue serializing
//! draw/clear/render, and the batch rules. [`hosts::CanvasHostMap::dispose_session`]
//! runs on session DELETE; a reset does NOT dispose (the TS asymmetry — scenes survive
//! a reset and die with the session).
//!
//! The doors ([`doors`]) are thin: argument policy here, state and rules in the
//! registry, and the media tail in `userView` only.

pub mod doors;
pub mod hosts;
pub mod registry;
pub mod render;
pub mod scene;
pub mod svg;

pub use hosts::CanvasHostMap;
pub use registry::{
    CanvasBounds, CanvasClearResult, CanvasDrawInput, CanvasDrawResult, CanvasRegistry,
    CanvasRenderInput, CanvasRenderedImage, CanvasStartInput, CanvasStartResult, CanvasSummary,
};
pub use render::{
    CanvasRenderError, CanvasRenderRequest, CanvasRenderSession, CanvasRenderer,
    DEFAULT_CANVAS_RENDER_TIMEOUT_MS, EngineCanvasRenderer, canvas_fit_labels,
};
pub use scene::{
    CanvasOp, CanvasPoint, CanvasRect, CanvasRegion, CanvasScene, format_number, scene_bytes,
    scene_json,
};

// ---------------------------------------------------------------------------
// The availability hints (the A4 discipline: the row's hint AND the dispatch refusal
// are ONE string, re-exported through `tools::CANVAS_*`)
// ---------------------------------------------------------------------------

/// The family's hint for a synthetic no-canvas-posture caller (no `playwright` package — an
/// external Chromium/Chrome binary or a CDP endpoint supplies the dependency).
pub const CANVAS_UNCONFIGURED_HINT: &str = "Canvas tools have no canvas posture on this server. Set HARNESS_CANVAS_BROWSER_EXECUTABLE or HARNESS_CANVAS_BROWSER_ENDPOINT for the `userView` renderer and restart the harness server; drawing needs no browser.";

/// The enabled hint: drawing needs no browser, and startup launches none to confirm one
/// can start — the first `userView` call is where a missing binary reports itself (the
/// TS `BROWSER_LOCAL_UNVERIFIED_HINT` shape).
pub const CANVAS_ENABLED_HINT: &str = "Canvas tools are enabled here; drawing needs no browser, and startup does not launch one to confirm it can start — the first `userView` call is where a missing Chromium/Chrome binary reports itself.";

/// `userView`'s engine-posture hint: a supplied canvas posture without a launch target leaves
/// this one Unconfigured while drawing continues to work.
pub const CANVAS_VIEW_UNCONFIGURED_HINT: &str = "userView needs a Chromium to render with: set HARNESS_CANVAS_BROWSER_ENDPOINT or HARNESS_CANVAS_BROWSER_EXECUTABLE (or provide HARNESS_BROWSER_EXECUTABLE/HARNESS_BROWSER_ENDPOINT) and restart the harness server; `canvas` and `userDraw` keep working because drawing is a vector scene.";
