//! The browser-family shared tool layer (W4): the labelled argument readers the
//! `browser`/`userClick`/`userType` bodies share, the surface-target resolution
//! (TS `resolveSurfaceTarget`), the router's three kind sentences, and the
//! blocked-navigation note every interaction result projects.
//!
//! TypeScript origins
//! ------------------
//!   * `src/engine/tools/browser/index.ts:1036-1169` — the labelled reader set
//!     (`readInstanceNumber`/`readInstanceEnum`/`readInstanceBoolean`/
//!     `readInstanceSelector`/`readInstanceViewport`/`readInstanceId`): the `screenshot`
//!     readers hardcode their tool name and their wording is pinned, so the NEW family
//!     shares ONE labelled set instead (the file's own stated rule);
//!   * `src/engine/tools/browser/index.ts:1206-1273` — `resolveSurfaceTarget`, the one
//!     place the two interaction tools decide WHICH SURFACE a call acts on;
//!   * `src/engine/tools/surface/router.ts:60, 113-124` — the id grammar and the three
//!     sentences the router owns (shape, reserved, unconfigured);
//!   * `src/engine/tools/browser/index.ts:1773-1780, 1905-1912` — the per-verb canvas
//!     refusals;
//!   * `src/engine/tools/browser/instances.ts:218-221` — `blockedNavigationNote`.
//!
//! THE ROUTER POSTURE, STATED: TS's harness ALWAYS passes a router; this build's canvas
//! wave (W11) landed, so the router this build passes carries the KIND table PLUS the
//! canvas registration — `canvas-<uuid>` resolves to the calling session's canvas registry
//! (the W4b per-session precedent), `game-N` to the reserved sentence, and the
//! capability table is now ported so `userDraw`/`userView` check a row instead of
//! switching on a kind string. `browser-<uuid>` resolves WITHOUT a registry check: the
//! browser registry lives in the per-session host map (W4b), and the two verbs that need
//! it resolve it there. The per-verb canvas refusals (`userClick`/`userType`) are
//! unchanged: they name the VERB's need, not the registry.

use std::sync::Arc;

use serde_json::{Value, json};

use crate::tools::browser::capture::{
    DEFAULT_DEVICE_SCALE_FACTOR, DEFAULT_VIEWPORT_HEIGHT, DEFAULT_VIEWPORT_WIDTH,
    DEVICE_SCALE_FACTOR_MAX, DEVICE_SCALE_FACTOR_MIN, VIEWPORT_HEIGHT_MAX, VIEWPORT_HEIGHT_MIN,
    VIEWPORT_WIDTH_MAX, VIEWPORT_WIDTH_MIN,
};
use crate::tools::browser::instances::BrowserRegistry;
use crate::tools::browser::{
    DIALOG_MESSAGE_CHARS, DialogPolicy, DialogRecord, DownloadAttempt, DragSpec,
    FileInputBatchSpec, HoverSpec, InstanceLauncher, InstanceSummary, InteractionReport, KeySpec,
    MAX_DOWNLOAD_REPORTS, MAX_POPUP_REPORTS, PageInfo, PageReceipt, PopupOpened, TypeTextSpec,
    ViewportPatch, ViewportSpec,
};
use crate::tools::canvas::CanvasRegistry;

// ---------------------------------------------------------------------------
// The bounds and the sentences (TS index.ts:1026, :1088-1101)
// ---------------------------------------------------------------------------

/// TS `MAX_SELECTOR_CHARS` (`index.ts:164`, shared with `screenshot`'s `waitForSelector`).
pub const MAX_SELECTOR_CHARS: usize = 512;
/// TS `MAX_TEXT_CHARS` (`index.ts:1026`): a form field can be fed a whole document.
pub const MAX_TEXT_CHARS: usize = 4_096;

// ---------------------------------------------------------------------------
// The labelled readers
// ---------------------------------------------------------------------------

/// One sentence per refusal class, each naming the tool, the argument, and the bound
/// (TS `readInstanceNumber`, `index.ts:1036-1062`): absent is the fallback; a non-number
/// (or a non-finite one, which serde_json never produces) is the number sentence; a JSON
/// number that answers as neither i64 nor u64 is not whole; out of range names both
/// bounds AND the received figure, printed the way JS prints an integer. THE SHARED SET
/// IS INTEGER-ONLY (TS's one `integer: false` reader is `deviceScaleFactor`, which lives
/// in [`read_factor`]), so this reader carries no `integer` flag.
pub fn read_number(
    label: &str,
    value: Option<&Value>,
    name: &str,
    minimum: u64,
    maximum: u64,
    fallback: u64,
) -> Result<u64, String> {
    let Some(value) = value else {
        return Ok(fallback);
    };

    let Some(parsed) = value.as_f64() else {
        return Err(format!(
            "{label} \"{name}\" must be a number between {minimum} and {maximum}."
        ));
    };

    if !parsed.is_finite() {
        return Err(format!(
            "{label} \"{name}\" must be a number between {minimum} and {maximum}."
        ));
    }

    // `Number.isInteger`: a JSON number that answers as i64/u64 is whole. Held as i128
    // so a value past u64::MAX still quotes itself instead of wrapping.
    let whole = match (value.as_i64(), value.as_u64()) {
        (Some(whole), _) => whole as i128,
        (None, Some(whole)) => whole as i128,
        (None, None) => {
            return Err(format!("{label} \"{name}\" must be a whole number."));
        }
    };

    if whole < 0 {
        return Err(format!(
            "{label} \"{name}\" must be between {minimum} and {maximum}; received {whole}."
        ));
    }

    let parsed = whole as u64;

    if parsed < minimum || parsed > maximum {
        return Err(format!(
            "{label} \"{name}\" must be between {minimum} and {maximum}; received {whole}."
        ));
    }

    Ok(parsed)
}

/// TS `readInstanceEnum` (`index.ts:1064-1078`): absent is the CALLER's fallback; a
/// present value must be one of the cases. The answer is OWNED (the borrowed form ties
/// the value's lifetime to the caller's map for no caller's benefit).
pub fn read_enum(
    label: &str,
    value: Option<&Value>,
    name: &str,
    cases: &[&str],
    fallback: &str,
) -> Result<String, String> {
    match value {
        None => Ok(fallback.to_string()),
        Some(Value::String(text)) if cases.contains(&text.as_str()) => Ok(text.clone()),
        _ => Err(format!(
            "{label} \"{name}\" must be one of: {}.",
            cases.join(", ")
        )),
    }
}

/// The largest prompt response accepted by the public dialog door. The core record already
/// bounds dialog *messages* to 200 characters; applying the same bound to the response keeps
/// `respondedWith` bounded as well. The `prompt:` prefix is seven characters, so the complete
/// public spelling is at most 207 characters.
pub const MAX_DIALOG_PROMPT_CHARS: usize = DIALOG_MESSAGE_CHARS;

/// Read the one-operation JavaScript dialog policy. Omission is the safe `dismiss` default;
/// `accept` and `prompt:text` are delegated to the core parser rather than re-implemented here.
/// The prompt bound is enforced in the body too, because direct tool calls bypass the schema.
///
/// # Errors
///
/// The labelled public spelling sentence, or the exact prompt-text ceiling sentence.
pub fn read_dialog_policy(label: &str, value: Option<&Value>) -> Result<DialogPolicy, String> {
    let Some(value) = value else {
        return Ok(DialogPolicy::Dismiss);
    };

    let Some(text) = value.as_str() else {
        return Err(format!(
            "{label} \"dialog\" must be \"dismiss\", \"accept\", or \"prompt:text\"."
        ));
    };

    let policy = DialogPolicy::parse(text).map_err(|_| {
        format!("{label} \"dialog\" must be \"dismiss\", \"accept\", or \"prompt:text\".")
    })?;

    if let Some(prompt) = policy.prompt_text()
        && prompt.chars().count() > MAX_DIALOG_PROMPT_CHARS
    {
        return Err(format!(
            "{label} \"dialog\" prompt text must be at most {MAX_DIALOG_PROMPT_CHARS} characters."
        ));
    }

    Ok(policy)
}

/// TS `readInstanceBoolean` (`index.ts:1080-1086`).
pub fn read_boolean(
    label: &str,
    value: Option<&Value>,
    name: &str,
    fallback: bool,
) -> Result<bool, String> {
    match value {
        None => Ok(fallback),
        Some(Value::Bool(flag)) => Ok(*flag),
        _ => Err(format!("{label} \"{name}\" must be true or false.")),
    }
}

/// TS `readInstanceSelector` (`index.ts:1091-1101`): the bound `screenshot` puts on
/// `waitForSelector` (the two arguments name elements the same way); the TRIMMED value
/// is what the verb uses. The length verdict counts characters (the honest mirror of
/// TS's UTF-16 `.length` for the values a CSS selector carries).
pub fn read_selector(label: &str, value: Option<&Value>, name: &str) -> Result<String, String> {
    let Some(text) = value.and_then(Value::as_str) else {
        return Err(format!(
            "{label} \"{name}\" must be a non-empty CSS selector."
        ));
    };

    if text.trim().is_empty() {
        return Err(format!(
            "{label} \"{name}\" must be a non-empty CSS selector."
        ));
    }

    if text.chars().count() > MAX_SELECTOR_CHARS {
        return Err(format!(
            "{label} \"{name}\" must be at most {MAX_SELECTOR_CHARS} characters."
        ));
    }

    Ok(text.trim().to_string())
}

/// TS `readInstanceUrl` (`index.ts:1279-1289`): a STRING only — the http(s)-only rule
/// and the whole SSRF posture belong to the engine's gate, which owns the sentences.
pub fn read_url(label: &str, value: Option<&Value>, name: &str) -> Result<String, String> {
    let Some(text) = value.and_then(Value::as_str) else {
        return Err(format!(
            "{label} \"{name}\" must be a non-empty http(s) URL."
        ));
    };

    if text.trim().is_empty() {
        return Err(format!(
            "{label} \"{name}\" must be a non-empty http(s) URL."
        ));
    }

    Ok(text.trim().to_string())
}

/// TS `readInstanceViewport` (`index.ts:1106-1154`): the same bounds and defaults as a
/// capture viewport, because the instance's page renders under the same context code.
pub fn read_viewport(label: &str, value: Option<&Value>) -> Result<ViewportSpec, String> {
    let Some(value) = value else {
        return Ok(ViewportSpec::default());
    };

    // TS refuses arrays too (`Array.isArray`): a JSON array is not the object shape.
    let Some(object) = value.as_object() else {
        return Err(format!(
            "{label} \"viewport\" must be an object with \"width\", \"height\", and optional \"deviceScaleFactor\"."
        ));
    };

    Ok(ViewportSpec {
        width: read_number(
            label,
            object.get("width"),
            "viewport.width",
            u64::from(VIEWPORT_WIDTH_MIN),
            u64::from(VIEWPORT_WIDTH_MAX),
            u64::from(DEFAULT_VIEWPORT_WIDTH),
        )? as u32,
        height: read_number(
            label,
            object.get("height"),
            "viewport.height",
            u64::from(VIEWPORT_HEIGHT_MIN),
            u64::from(VIEWPORT_HEIGHT_MAX),
            u64::from(DEFAULT_VIEWPORT_HEIGHT),
        )? as u32,
        device_scale_factor: read_factor(
            label,
            object.get("deviceScaleFactor"),
            "viewport.deviceScaleFactor",
            DEVICE_SCALE_FACTOR_MIN,
            DEVICE_SCALE_FACTOR_MAX,
            DEFAULT_DEVICE_SCALE_FACTOR,
        )?,
    })
}

/// Read only the components explicitly present in a live `browser resize` viewport. Unlike
/// [`read_viewport`], omitted components stay `None`: the registry merges them from the selected
/// page while holding its operation lock instead of applying the global start defaults.
pub fn read_viewport_patch(label: &str, value: Option<&Value>) -> Result<ViewportPatch, String> {
    let Some(value) = value else {
        return Ok(ViewportPatch::default());
    };
    let Some(object) = value.as_object() else {
        return Err(format!(
            "{label} \"viewport\" must be an object with optional \"width\", \"height\", and \"deviceScaleFactor\"."
        ));
    };

    let mut patch = ViewportPatch::default();
    if object.contains_key("width") {
        patch.width = Some(read_number(
            label,
            object.get("width"),
            "viewport.width",
            u64::from(VIEWPORT_WIDTH_MIN),
            u64::from(VIEWPORT_WIDTH_MAX),
            u64::from(DEFAULT_VIEWPORT_WIDTH),
        )? as u32);
    }
    if object.contains_key("height") {
        patch.height = Some(read_number(
            label,
            object.get("height"),
            "viewport.height",
            u64::from(VIEWPORT_HEIGHT_MIN),
            u64::from(VIEWPORT_HEIGHT_MAX),
            u64::from(DEFAULT_VIEWPORT_HEIGHT),
        )? as u32);
    }
    if object.contains_key("deviceScaleFactor") {
        patch.device_scale_factor = Some(read_factor(
            label,
            object.get("deviceScaleFactor"),
            "viewport.deviceScaleFactor",
            DEVICE_SCALE_FACTOR_MIN,
            DEVICE_SCALE_FACTOR_MAX,
            DEFAULT_DEVICE_SCALE_FACTOR,
        )?);
    }
    Ok(patch)
}

/// The float half of `readInstanceNumber` (`deviceScaleFactor` is `integer: false`):
/// the range verdict on the f64, the received figure printed the way JS prints a
/// number (`2.5` stays `2.5`, `3.0` prints `3`).
fn read_factor(
    label: &str,
    value: Option<&Value>,
    name: &str,
    minimum: f64,
    maximum: f64,
    fallback: f64,
) -> Result<f64, String> {
    let Some(value) = value else {
        return Ok(fallback);
    };

    let Some(parsed) = value.as_f64() else {
        return Err(format!(
            "{label} \"{name}\" must be a number between {minimum} and {maximum}."
        ));
    };

    if !parsed.is_finite() {
        return Err(format!(
            "{label} \"{name}\" must be a number between {minimum} and {maximum}."
        ));
    }

    if parsed < minimum || parsed > maximum {
        return Err(format!(
            "{label} \"{name}\" must be between {minimum} and {maximum}; received {parsed}."
        ));
    }

    Ok(parsed)
}

/// The browser id grammar: a UUID v4 suffix for newly issued instances, plus the legacy
/// numeric suffix accepted for stored transcripts and already-open surfaces.
pub fn is_browser_id(value: &str) -> bool {
    crate::ids::is_instance_id(value, "browser-")
}

/// The stable page-id grammar shared by every page-scoped public door. The core ledger allocates
/// `page-N` ids and never reuses a closed id; the shape check happens before registry selection so
/// a malformed value cannot be mistaken for an unknown live page.
pub fn is_page_id(value: &str) -> bool {
    let Some(rest) = value.strip_prefix("page-") else {
        return false;
    };

    !rest.is_empty() && rest.bytes().all(|byte| byte.is_ascii_digit())
}

/// Read the optional stable page selector. `None` means the legacy primary-page path; a present
/// value must name one of the ids reported by `browser` action `pages`.
pub fn read_page_id(label: &str, value: Option<&Value>) -> Result<Option<String>, String> {
    let Some(value) = value else {
        return Ok(None);
    };
    let Some(page_id) = value.as_str().filter(|id| is_page_id(id)) else {
        return Err(format!(
            "{label} \"page\" must be a page id like \"page-1\"; action \"pages\" reports the live page ids."
        ));
    };

    Ok(Some(page_id.to_string()))
}

/// Resolve a surface kind by its literal prefix, never by splitting at the last hyphen: a UUID
/// suffix itself contains five hyphens. Browser/canvas accept UUID v4 and legacy numeric ids;
/// the reserved game grammar remains numeric-only.
fn surface_kind(value: &str) -> Option<SurfaceKind> {
    if let Some(rest) = value.strip_prefix("game-") {
        return (!rest.is_empty() && rest.bytes().all(|byte| byte.is_ascii_digit()))
            .then_some(SurfaceKind::Game);
    }

    for (prefix, kind) in [
        ("browser-", SurfaceKind::Browser),
        ("canvas-", SurfaceKind::Canvas),
    ] {
        if crate::ids::is_instance_id(value, prefix) {
            return Some(kind);
        }
    }

    None
}

/// The surface id grammar (TS `SURFACE_ID_EXPRESSION`, `router.ts:62`): a known kind prefix
/// followed by a UUID v4 or legacy numeric suffix, with `game-N` unchanged.
pub fn is_surface_id(value: &str) -> bool {
    surface_kind(value).is_some()
}

/// TS `readInstanceId` (`index.ts:1159-1169`): the id, shape-checked before the registry
/// is asked. An id that is not shaped `browser-<uuid>` (or legacy `browser-N`) was never issued by this harness, so
/// the honest sentence is about the IDENTITY.
pub fn read_instance_id(label: &str, value: Option<&Value>, name: &str) -> Result<String, String> {
    let Some(value) = value else {
        return Err(format!(
            "{label} \"{name}\" needs an instance id like \"browser-<uuid>\"; the browser tool's action \"list\" reports the live ids."
        ));
    };

    let Some(text) = value.as_str().filter(|id| is_browser_id(id)) else {
        return Err(format!(
            "{label} \"{name}\" must be an instance id this harness issued, like \"browser-<uuid>\"; the browser tool's action \"list\" reports the live ids."
        ));
    };

    Ok(text.to_string())
}

// ---------------------------------------------------------------------------
// The surface router (TS `router.ts` + `resolveSurfaceTarget`)
// ---------------------------------------------------------------------------

/// The three id kinds, in catalogue order (TS `SURFACE_KINDS`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SurfaceKind {
    /// A live browser instance's page.
    Browser,
    /// A retained canvas scene.
    Canvas,
    /// RESERVED — refused with the reserved sentence; no tool reaches it in v1.
    Game,
}

/// The kind's wire name (the sentence quotes it).
#[must_use]
pub const fn surface_kind_name(kind: &SurfaceKind) -> &'static str {
    match kind {
        SurfaceKind::Browser => "browser",
        SurfaceKind::Canvas => "canvas",
        SurfaceKind::Game => "game",
    }
}

/// HOW a pointer reaches a surface (TS `SurfaceCapabilities.pointer`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PointerMode {
    /// A CSS `selector` inside a page.
    Selector,
    /// Coordinates in the surface's own space.
    Coordinates,
    /// Both.
    Both,
    /// Neither.
    None,
}

/// What a surface accepts (TS `SurfaceCapabilities`). A verb checks a capability rather
/// than switching on a kind string, so the refusal it produces can name the missing
/// capability as well as the kind — and a new kind only has to appear in this table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SurfaceCapabilities {
    /// The pointer mode.
    pub pointer: PointerMode,
    /// The keyboard works.
    pub keyboard: bool,
    /// `userDraw` owns the drawing.
    pub draw: bool,
    /// The surface can be looked at.
    pub view: bool,
}

/// THE CAPABILITY TABLE (§6.4), as data:
///
///   browser — a pointer is a CSS `selector` inside a page, the keyboard works, drawing
///             has no meaning, and "view" is the `screenshot` tool's `browserId` capture.
///   canvas  — a pointer is x/y in the canvas' own space (there is no DOM to select),
///             there is no keyboard at all, `userDraw` owns the drawing, and `userView`
///             owns the look.
///   game    — reserved: `both` pointer modes and a keyboard. No tool reaches it in v1.
#[must_use]
pub const fn surface_capabilities(kind: &SurfaceKind) -> SurfaceCapabilities {
    match kind {
        SurfaceKind::Browser => SurfaceCapabilities {
            pointer: PointerMode::Selector,
            keyboard: true,
            draw: false,
            view: true,
        },
        SurfaceKind::Canvas => SurfaceCapabilities {
            pointer: PointerMode::Coordinates,
            keyboard: false,
            draw: true,
            view: true,
        },
        SurfaceKind::Game => SurfaceCapabilities {
            pointer: PointerMode::Both,
            keyboard: true,
            draw: false,
            view: true,
        },
    }
}

/// One resolved surface: the kind, the capability row, and the canvas registry when the
/// kind is canvas (the browser registry lives in the per-session host map — the router's
/// canvas registration is W11's addition).
#[derive(Debug, Clone)]
pub struct SurfaceEntry {
    /// The id the call named.
    pub id: String,
    /// The kind the id's prefix names.
    pub kind: SurfaceKind,
    /// The capability row for the kind.
    pub capabilities: SurfaceCapabilities,
    /// The canvas registry, when the kind is canvas and one is registered.
    pub canvas: Option<Arc<CanvasRegistry>>,
}

/// The per-harness surface router: the kind table PLUS the canvas registration (W11).
/// The canvas registry arrives from the CALLING SESSION's map (the W4b precedent); the
/// browser kind resolves without a registry check (its registry lives in the host map,
/// and the two verbs that need it resolve it there).
#[derive(Debug, Default)]
pub struct SurfaceRouter {
    canvas: Option<Arc<CanvasRegistry>>,
}

impl SurfaceRouter {
    /// The kind table this build passes (a harness always has one — TS `harness.ts`).
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The router with the canvas kind registered (the dispatch builds one per call over
    /// the calling session's registry).
    #[must_use]
    pub fn with_canvas(canvas: Arc<CanvasRegistry>) -> Self {
        Self {
            canvas: Some(canvas),
        }
    }

    /// Whether a kind has a registry behind it (TS `configured`).
    #[must_use]
    pub fn configured(&self, kind: &SurfaceKind) -> bool {
        match kind {
            SurfaceKind::Canvas => self.canvas.is_some(),
            // The browser kind's registry lives in the host map, not here; `game` can
            // never be configured.
            SurfaceKind::Browser => true,
            SurfaceKind::Game => false,
        }
    }

    /// THE ONE RESOLVE (TS `createSurfaceRouter().resolve`): shape first (an invented id
    /// is a different mistake from a dead one), then the reserved kind, then the
    /// registry's presence. Liveness is deliberately NOT checked here — the typed
    /// registry owns the id and its unknown-id sentence (TS's stated rule, kept: a
    /// generic router sentence in front of it would break the pins).
    ///
    /// # Errors
    ///
    /// The shape sentence, the reserved sentence, or the unconfigured sentence.
    pub fn resolve(&self, id: &Value) -> Result<SurfaceEntry, String> {
        let Some(text) = id.as_str().filter(|id| is_surface_id(id)) else {
            return Err(format!(
                "a surface id must look like \"browser-<uuid>\", \"canvas-<uuid>\" or \"game-1\"; got {}.",
                quoted(id)
            ));
        };

        let kind = surface_kind(text).unwrap_or(SurfaceKind::Game);

        if kind == SurfaceKind::Game {
            return Err(format!(
                "{text} is a game surface; game surfaces are reserved and not implemented, so no tool on this harness can act on them."
            ));
        }

        if kind == SurfaceKind::Canvas && self.canvas.is_none() {
            return Err(format!(
                "canvas surfaces are not configured on this harness; configure \"canvas\" to use {text}."
            ));
        }

        Ok(SurfaceEntry {
            id: text.to_string(),
            kind,
            capabilities: surface_capabilities(&kind),
            canvas: self.canvas.clone(),
        })
    }
}

/// Which interaction verb resolves the surface (the canvas refusal differs per verb).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InteractionVerb {
    /// `userClick` — the point/path sentence.
    Click,
    /// `userType` — the `userDraw` "text" op sentence.
    Type,
}

/// The value quoted back in a refusal (TS `router.ts:94-104` `quoted`): the JSON
/// spelling, so `"canvas_x"` and `null` both print the way `JSON.stringify` prints them.
fn quoted(value: &Value) -> String {
    json!(value).to_string()
}

/// THE ONE SURFACE DECISION (TS `resolveSurfaceTarget`, `index.ts:1206-1273`): the id
/// the call acts on, in whichever spelling it arrived. Three postures, in order:
///
///   1. `browserId` (alone, or with nothing at all): byte-identical to the pre-alias
///      tool — the `readInstanceId` sentences, including the "no id at all" case;
///   2. `surfaceId` naming a browser instance: the browser leg;
///   3. `surfaceId` naming another kind: the refusal that owns it (the per-verb canvas
///      sentence, the router's reserved sentence, the router's shape sentence, or —
///      with no router — the posture sentence).
///
/// A call with BOTH ids is refused here even though the schema's root `oneOf` refuses
/// it too: the direct `Tool` door skips validation (the same reason `screenshot`
/// repeats its source exclusivity in its body).
pub fn resolve_surface_target(
    label: &str,
    object: &serde_json::Map<String, Value>,
    surfaces: Option<&SurfaceRouter>,
    verb: InteractionVerb,
) -> Result<String, String> {
    let browser_id = object.get("browserId");
    let surface_id = object.get("surfaceId");

    if browser_id.is_some() && surface_id.is_some() {
        return Err(format!(
            "{label} acts on one surface: pass exactly one of \"browserId\" or \"surfaceId\"."
        ));
    }

    // NEITHER id, or `browserId` alone: `read_instance_id` owns both sentences, so the
    // pre-alias wording is preserved exactly.
    let Some(surface_id) = surface_id else {
        return read_instance_id(label, browser_id, "browserId");
    };

    // `surfaceId`. The shape is checked before the router is asked: an id that is not
    // `kind-<uuid>` (or legacy `kind-N`) was never a surface at all, and the ROUTER's sentence is the one that
    // names all three kinds.
    let Some(id) = surface_id.as_str().filter(|id| is_surface_id(id)) else {
        return Err(format!(
            "a surface id must look like \"browser-<uuid>\", \"canvas-<uuid>\" or \"game-1\"; got {}.",
            quoted(surface_id)
        ));
    };

    // STANDALONE POSTURE: a door built without a router has exactly one kind to offer —
    // the browser instances it was handed — so a `browser-<uuid>` (or legacy `browser-N`)
    // still works and anything else is a refusal that names what is missing.
    let Some(_surfaces) = surfaces else {
        if is_browser_id(id) {
            return Ok(id.to_string());
        }

        return Err(format!(
            "{label} was built without a surface router, so \"surfaceId\" can only name a browser instance like \"browser-<uuid>\"; \"{id}\" needs the harness that configures the other surface kinds."
        ));
    };

    // The kind is resolved by the literal prefix (the grammar above makes that total).
    match surface_kind(id) {
        // A canvas id: the per-verb refusal that sends it to the tool that owns the job.
        Some(SurfaceKind::Canvas) => Err(match verb {
            InteractionVerb::Click => format!(
                "userClick needs a browser surface with a CSS selector; \"{id}\" is a canvas surface — use userDraw to place a point or a path."
            ),
            InteractionVerb::Type => format!(
                "userType needs a browser surface with a CSS selector; \"{id}\" is a canvas surface — use userDraw's \"text\" op to draw text on a canvas."
            ),
        }),
        // A game id: the router's reserved sentence (a game registry cannot exist).
        Some(SurfaceKind::Game) => Err(format!(
            "{id} is a game surface; game surfaces are reserved and not implemented, so no tool on this harness can act on them."
        )),
        // A browser id: the browser leg (the capability check the TS rules carry is
        // unreachable with static kinds — the browser kind passes every verb's).
        _ => Ok(id.to_string()),
    }
}

// ---------------------------------------------------------------------------
// Public operation receipts and the URL-aware blocked-navigation note
// ---------------------------------------------------------------------------

/// Project dismissed dialogs without leaking the core-only `responded_with` implementation
/// detail. `DialogRecord::new` has already applied the 200-character message bound, so the
/// public projection preserves that exact value rather than truncating it a second time.
fn dismissed_dialog_json(records: &[DialogRecord]) -> Vec<Value> {
    records
        .iter()
        .map(|record| {
            json!({
                "type": record.r#type.clone(),
                "message": record.message.clone(),
            })
        })
        .collect()
}

/// Project accepted dialogs, including the actual policy used for the answer. A missing
/// response is omitted instead of inventing a policy the core did not provide.
fn accepted_dialog_json(records: &[DialogRecord]) -> Vec<Value> {
    records
        .iter()
        .map(|record| {
            let mut object = serde_json::Map::new();
            object.insert("type".to_owned(), json!(record.r#type.clone()));
            object.insert("message".to_owned(), json!(record.message.clone()));
            if let Some(responded_with) = &record.responded_with {
                object.insert("respondedWith".to_owned(), json!(responded_with));
            }
            Value::Object(object)
        })
        .collect()
}

/// Project only sanitized attempt metadata. The correlation GUID and CDP file path never cross
/// this boundary, so a receipt cannot claim an automatic session-directory save.
fn download_attempt_json(attempt: &DownloadAttempt) -> Value {
    let attempt = attempt.sanitized_for_receipt();
    let mut object = serde_json::Map::new();
    object.insert("state".to_owned(), json!(attempt.state.as_str()));
    object.insert("denied".to_owned(), json!(attempt.denied));
    object.insert("url".to_owned(), json!(attempt.url.clone()));
    if let Some(filename) = &attempt.suggested_filename {
        object.insert("suggestedFilename".to_owned(), json!(filename.clone()));
    }
    if let Some(received) = attempt.received_bytes {
        object.insert("receivedBytes".to_owned(), json!(received));
    }
    if let Some(total) = attempt.total_bytes {
        object.insert("totalBytes".to_owned(), json!(total));
    }
    Value::Object(object)
}

/// Add the per-operation fields shared by click/type and start/navigate receipts. Empty
/// event collections stay ABSENT, preserving the old receipt shape when nothing happened;
/// `navigating` is likewise a true-only marker, never a claim that an empty title is stable.
fn insert_operation_extras(
    object: &mut serde_json::Map<String, Value>,
    dialog_dismissed: &[DialogRecord],
    dialog_accepted: &[DialogRecord],
    popup_closed: &[String],
    download_attempts: &[DownloadAttempt],
    navigating: bool,
) {
    if !dialog_dismissed.is_empty() {
        object.insert(
            "dialogDismissed".to_owned(),
            json!(dismissed_dialog_json(dialog_dismissed)),
        );
    }
    if !dialog_accepted.is_empty() {
        object.insert(
            "dialogAccepted".to_owned(),
            json!(accepted_dialog_json(dialog_accepted)),
        );
    }
    if !popup_closed.is_empty() {
        // The core supplies the actual URLs in observation order. In particular, a single
        // popup is named directly; no tabs/keep-page capability is implied by this field.
        object.insert("popupClosed".to_owned(), json!(popup_closed));
    }
    if !download_attempts.is_empty() {
        object.insert(
            "downloadAttempts".to_owned(),
            json!(
                download_attempts
                    .iter()
                    .take(MAX_DOWNLOAD_REPORTS)
                    .map(download_attempt_json)
                    .collect::<Vec<_>>()
            ),
        );
    }
    if navigating {
        object.insert("navigating".to_owned(), json!(true));
    }
}

/// Project the start/navigate summary's blocked-request and operation-event fields.
pub fn insert_summary_extras(
    object: &mut serde_json::Map<String, Value>,
    summary: &InstanceSummary,
) {
    if let Some(reason) = summary.blocked_navigation.as_deref() {
        object.insert(
            "blockedNavigation".to_owned(),
            json!(blocked_navigation_note(
                reason,
                &summary.previous_url,
                &summary.url,
                summary.url_changed,
                summary.navigating,
            )),
        );
    }
    insert_operation_extras(
        object,
        &summary.dialog_dismissed,
        &summary.dialog_accepted,
        &summary.popup_closed,
        &summary.download_attempts,
        summary.navigating,
    );
}

/// Project a click/type report using the core's settled document and per-op event windows.
pub fn insert_interaction_extras(
    object: &mut serde_json::Map<String, Value>,
    report: &InteractionReport,
) {
    if let Some(reason) = report.blocked_navigation.as_deref() {
        object.insert(
            "blockedNavigation".to_owned(),
            json!(blocked_navigation_note(
                reason,
                &report.previous_url,
                &report.url,
                report.url_changed,
                report.navigating,
            )),
        );
    }
    insert_operation_extras(
        object,
        &report.dialog_dismissed,
        &report.dialog_accepted,
        &report.popup_closed,
        &report.download_attempts,
        report.navigating,
    );
}

/// Project the bounded popup-opened page/url receipts without exposing the core ledger's mutable
/// storage. The core caps this vector at `MAX_POPUP_REPORTS`; the public door preserves that bound
/// and observation order rather than inventing a second receipt buffer.
pub fn insert_popup_opened(object: &mut serde_json::Map<String, Value>, opened: &[PopupOpened]) {
    if !opened.is_empty() {
        object.insert(
            "popupOpened".to_owned(),
            json!(
                opened
                    .iter()
                    .take(MAX_POPUP_REPORTS)
                    .map(
                        |popup| json!({ "pageId": popup.page_id.clone(), "url": popup.url.clone() })
                    )
                    .collect::<Vec<_>>()
            ),
        );
    }
}

/// Add the stable page identity to an additive page-scoped receipt. Legacy receipts omit these
/// fields when no explicit page was requested, preserving their exact R9 shape.
pub fn insert_page_identity(object: &mut serde_json::Map<String, Value>, page: &PageInfo) {
    object.insert("pageId".to_owned(), json!(page.id.clone()));
    object.insert("primary".to_owned(), json!(page.primary));
}

/// Project a core `PageReceipt` for history and resize. Core-only previous-url/bookkeeping fields
/// stay private; the public receipt carries the actual document, primary state and event news.
pub fn insert_page_receipt_extras(
    object: &mut serde_json::Map<String, Value>,
    receipt: &PageReceipt,
) {
    if let Some(reason) = receipt.blocked_navigation.as_deref() {
        object.insert(
            "blockedNavigation".to_owned(),
            json!(blocked_navigation_note(
                reason,
                &receipt.previous_url,
                &receipt.url,
                receipt.url_changed,
                receipt.navigating,
            )),
        );
    }
    insert_operation_extras(
        object,
        &receipt.dialog_dismissed,
        &receipt.dialog_accepted,
        &receipt.popup_closed,
        &receipt.download_attempts,
        receipt.navigating,
    );
    insert_popup_opened(object, &receipt.popup_opened);
    // New S6 receipts always state the navigation flag, including false. Older R9 receipts keep
    // their true-only marker through `insert_operation_extras`.
    object.insert("navigating".to_owned(), json!(receipt.navigating));
}

/// THE NEWS FOR A CALL THAT SUCCEEDED: the gate can abort a request WITHOUT failing the
/// verb that caused it. The refusal RULE text is unchanged; only the document-state clause is
/// derived from the core's actual before/after URL transition. An unchanged URL is NOT
/// evidence that the refused request was a subresource — a refused main navigation can leave
/// the same document too — so the unchanged branch explicitly says that the page and its state
/// were retained rather than inferring a subresource. A settled changed URL names the error
/// page and the lost state. Pending or unknown transitions make no state-loss claim.
#[must_use]
pub fn blocked_navigation_note(
    reason: &str,
    previous_url: &str,
    url: &str,
    url_changed: Option<bool>,
    navigating: bool,
) -> String {
    let prefix = format!("the browser refused a request this call triggered: {reason}; ");

    if navigating {
        return format!(
            "{prefix}the main document is still navigating; its final url, title, and page state are not settled."
        );
    }

    let unchanged = url_changed == Some(false) && !previous_url.is_empty() && previous_url == url;
    let changed = url_changed == Some(true)
        && !previous_url.is_empty()
        && !url.is_empty()
        && previous_url != url;

    if unchanged {
        return format!(
            "{prefix}the page remained unchanged; its cookies, scroll position, and form state were retained."
        );
    }

    if changed {
        return format!(
            "{prefix}the instance is now on the browser's error page at {url}, and its cookies, scroll position, and form state are gone."
        );
    }

    format!("{prefix}the before/after document state is unavailable; no state-loss claim is made.")
}

// ---------------------------------------------------------------------------
// Selected-page handle operations
// ---------------------------------------------------------------------------

/// The public doors' selected-page operation variants. Each variant dispatches to a locked
/// BrowserRegistry selected-page method so page selection, the entry operation window, and the
/// final receipt cannot be split by another operation on the same browser entry.
pub(crate) enum SelectedPageOperation<'a> {
    PressKey(&'a KeySpec, DialogPolicy),
    TypeText(&'a TypeTextSpec, bool, DialogPolicy),
    Hover(&'a HoverSpec),
    Drag(&'a DragSpec),
    Attach(&'a FileInputBatchSpec, DialogPolicy),
}

/// Run one operation on an explicitly selected page through the locked registry methods. The
/// primary-page doors remain unchanged; this adapter preserves the selected-page receipt and
/// userType's unknown-instance wording while removing the former raw-handle bypass.
pub(crate) async fn selected_page_interaction<L: InstanceLauncher>(
    registry: &BrowserRegistry<L>,
    id: &str,
    page_id: &str,
    tool: &str,
    _selector: &str,
    timeout_ms: u64,
    operation: SelectedPageOperation<'_>,
) -> Result<InteractionReport, String> {
    let result = match operation {
        SelectedPageOperation::TypeText(spec, press_enter, dialog) => {
            registry
                .type_text_with_enter_dialog_page(
                    id,
                    page_id,
                    spec,
                    press_enter,
                    timeout_ms,
                    dialog,
                )
                .await
        }
        SelectedPageOperation::PressKey(spec, dialog) => {
            registry
                .press_key_page_with_dialog(id, page_id, spec, timeout_ms, dialog)
                .await
        }
        SelectedPageOperation::Hover(spec) => {
            registry.hover_page(id, page_id, spec, timeout_ms).await
        }
        SelectedPageOperation::Drag(spec) => {
            registry.drag_page(id, page_id, spec, timeout_ms).await
        }
        SelectedPageOperation::Attach(spec, dialog) => {
            registry
                .attach_files_page_with_dialog(id, page_id, spec, timeout_ms, dialog)
                .await
        }
    };

    result.map_err(|error| {
        if tool == "userType" && error.0.starts_with("browser has no live instance") {
            format!(
                "userType needs a live browser instance: \"{id}\" is not one, and the browser tool's action \"list\" reports the live ids."
            )
        } else {
            error.0
        }
    })
}
