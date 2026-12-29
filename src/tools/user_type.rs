//! The `userType` tool door (W4/S3): surface resolution, argument reads (text FIRST — an
//! argument error must not queue behind a surface decision), and selected/focused keystroke legs
//! through the registry — typing and optional Enter share ONE refusal window and deadline.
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

use serde_json::Value;
use tokio_util::sync::CancellationToken;

use crate::tools::browser::capture::{
    DEFAULT_INTERACTION_TIMEOUT_MS, TIMEOUT_MS_MAX, TIMEOUT_MS_MIN,
};
use crate::tools::browser::instances::TypeSpec;
use crate::tools::browser::{BrowserRegistry, InstanceLauncher, TypeTextSpec};
use crate::tools::surface::{
    self, MAX_TEXT_CHARS, read_boolean, read_dialog_policy, read_number, read_selector,
};

use super::browser_tool::{current_page, current_popup_opened, page_interaction_receipt};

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
    let page_id = surface::read_page_id("userType", object.get("page"))?;

    // An omitted selector means the element that already has focus. A supplied selector keeps
    // the legacy trimmed/frame-aware path (and its 512-character ceiling) byte-for-byte.
    let selector = if object.contains_key("selector") {
        Some(read_selector(
            "userType",
            object.get("selector"),
            "selector",
        )?)
    } else {
        None
    };
    let press_enter = read_boolean("userType", object.get("pressEnter"), "pressEnter", false)?;
    // Typing and the optional Enter leg share this one-operation policy and deadline.
    let dialog = read_dialog_policy("userType", object.get("dialog"))?;
    let timeout_ms = read_number(
        "userType",
        object.get("timeoutMs"),
        "timeoutMs",
        TIMEOUT_MS_MIN,
        TIMEOUT_MS_MAX,
        DEFAULT_INTERACTION_TIMEOUT_MS,
    )?;

    let text = text.and_then(Value::as_str).unwrap_or("").to_string();

    let cancelled = format!("userType in {id} was cancelled.");

    // Selected input retains the legacy registry operation and its exact refusal sentences.
    // Focused input uses the optional-selector operation so typing AND Enter share one monotonic
    // deadline and one operation window. An explicit page uses the core selected-page methods for
    // legacy selector input and the selected handle adapter for focused input.
    let operation_page_id = page_id.clone();
    let operation = async {
        match (operation_page_id.as_deref(), selector.as_deref()) {
            (Some(page_id), Some(selector)) => {
                let spec = TypeSpec {
                    selector: selector.to_string(),
                    text: text.clone(),
                    press_enter,
                    timeout_ms,
                };
                registry
                    .type_into_page_with_dialog(&id, page_id, &spec, dialog.clone())
                    .await
                    .map_err(|error| error.0)
            }
            (Some(page_id), None) => {
                let spec = TypeTextSpec {
                    selector: None,
                    text: text.clone(),
                };
                surface::selected_page_interaction(
                    registry,
                    &id,
                    page_id,
                    "userType",
                    "",
                    timeout_ms,
                    surface::SelectedPageOperation::TypeText(&spec, press_enter, dialog.clone()),
                )
                .await
            }
            (None, Some(selector)) => {
                let spec = TypeSpec {
                    selector: selector.to_string(),
                    text: text.clone(),
                    press_enter,
                    timeout_ms,
                };
                registry
                    .type_into_with_dialog(&id, &spec, dialog.clone())
                    .await
                    .map_err(|error| error.0)
            }
            (None, None) => {
                let spec = TypeTextSpec {
                    selector: None,
                    text: text.clone(),
                };
                registry
                    .type_text_with_enter_dialog(&id, &spec, press_enter, timeout_ms, dialog)
                    .await
                    .map_err(|error| error.0)
            }
        }
    };

    let report = tokio::select! {
        biased;
        () = signal.cancelled() => Err(cancelled),
        outcome = operation => outcome,
    }?;
    let page = match page_id.as_deref() {
        Some(page_id) => Some(current_page(registry, &id, Some(page_id)).await?),
        None => None,
    };
    let opened = current_popup_opened(registry, &id, page_id.as_deref()).await?;

    // Both paths project the same settled document, dialog, popup, refusal, and navigation facts.
    Ok(page_interaction_receipt(
        &report,
        "browserId",
        Some("typed"),
        page.as_ref(),
        &opened,
    ))
}
