//! The `userType` tool door (W4): the surface resolution, the argument reads (text FIRST
//! — an argument error must not queue behind a surface decision), and the keystroke legs
//! through the registry — typing and the optional Enter share ONE refusal window.
//!
//! TypeScript origins
//! ------------------
//!   * `src/engine/tools/browser/index.ts` `createUserTypeTool` (`:1914-1957`) — the
//!     body: the two text checks stay FIRST (`:1924-1932`), then the surface target,
//!     then selector/pressEnter/timeoutMs;
//!   * `src/engine/tools/browser/index.ts:1905-1912` — `USER_TYPE_SURFACE_RULES`: the
//!     canvas refusal is the `userDraw` "text" op sentence;
//!   * `src/engine/tools/browser/instances.ts:732-767` — the registry's `type`: both
//!     legs share one catch, so an Enter-leg strict-mode or timeout failure carries the
//!     same `userType` context;
//!   * `src/engine/tools/runtime/userType.tool.ts` — the row's registration contract
//!     (session-bound, searchable, `activation: browser`, root `oneOf` over the ids).

use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use crate::tools::browser::capture::{DEFAULT_TIMEOUT_MS, TIMEOUT_MS_MAX, TIMEOUT_MS_MIN};
use crate::tools::browser::instances::TypeSpec;
use crate::tools::browser::{BrowserRegistry, InstanceLauncher};
use crate::tools::surface::{
    self, MAX_TEXT_CHARS, blocked_navigation_note, read_boolean, read_number, read_selector,
};

/// The tool body: the text checks, the surface resolution, the argument reads, then the
/// typing verb inside the call's cancellation bound. Generic over the launcher so the
/// stub-backed tests drive the whole body.
///
/// # Errors
///
/// The refusal sentence, the cancellation sentence, or the registry's reshaped failure
/// sentence (strict mode / effective timeout / generic), verbatim.
pub async fn type_into<L: InstanceLauncher>(
    registry: &BrowserRegistry<L>,
    arguments: &Value,
    router: Option<&surface::SurfaceRouter>,
    signal: &CancellationToken,
) -> Result<Value, String> {
    // A non-object argument reaches the body only as the empty object (the dispatch gate
    // refuses other shapes first); TS's `argumentRecord` maps the same input to `{}`.
    let empty = serde_json::Map::new();
    let object = match arguments {
        Value::Object(object) => object,
        _ => &empty,
    };

    // THE TEXT CHECKS STAY FIRST (TS `:1924-1932`): a `text` mistake is an argument
    // error, and it must not queue behind a surface decision.
    let text = object.get("text");

    if let Some(text) = text
        && !text.is_string()
    {
        return Err("userType \"text\" must be a string.".to_string());
    }

    if let Some(text) = text.and_then(Value::as_str)
        && text.chars().count() > MAX_TEXT_CHARS
    {
        return Err(format!(
            "userType \"text\" must be at most {MAX_TEXT_CHARS} characters."
        ));
    }

    // THE ID SECOND (TS `:1937`), then the verb's arguments in the type input's order.
    let id = surface::resolve_surface_target(
        "userType",
        object,
        router,
        surface::InteractionVerb::Type,
    )?;

    let selector = read_selector("userType", object.get("selector"), "selector")?;
    let press_enter = read_boolean("userType", object.get("pressEnter"), "pressEnter", false)?;
    let timeout_ms = read_number(
        "userType",
        object.get("timeoutMs"),
        "timeoutMs",
        TIMEOUT_MS_MIN,
        TIMEOUT_MS_MAX,
        DEFAULT_TIMEOUT_MS,
    )?;

    let text = text.and_then(Value::as_str).unwrap_or("").to_string();

    let cancelled = format!("userType in {id} was cancelled.");

    // Bound BEFORE the select, as `user_click` documents.
    let spec = TypeSpec {
        selector,
        text,
        press_enter,
        timeout_ms,
    };

    tokio::select! {
        biased;
        () = signal.cancelled() => Err(cancelled),
        outcome = registry.type_into(&id, &spec) => outcome.map(|report| {
            // Same clause as `click`, and the more likely case of the two: `pressEnter`
            // is how a model submits a form, and a submit is a navigation this call
            // triggered (TS `:748-756`).
            let mut result = serde_json::Map::new();
            result.insert("browserId".to_owned(), json!(report.id));
            result.insert("typed".to_owned(), json!(true));
            result.insert("url".to_owned(), json!(report.url));
            result.insert("title".to_owned(), json!(report.title));

            if let Some(reason) = report.blocked_navigation.as_deref() {
                result.insert("blockedNavigation".to_owned(), json!(blocked_navigation_note(reason)));
            }

            Value::Object(result)
        }).map_err(|error| error.0),
    }
}
