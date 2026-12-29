//! The `userClick` tool door (W4): the surface resolution, the argument reads, and the
//! auto-waiting click through the registry — with the reshaped failure sentences and the
//! post-click report (a click can navigate).
//!
//! TypeScript origins
//! ------------------
//!   * `src/engine/tools/browser/index.ts` `createUserClickTool` (`:1782-1821`) — the
//!     body: the surface target FIRST (the id resolution precedes every other read),
//!     then selector/button/doubleClick/timeoutMs in the click input's own order;
//!   * `src/engine/tools/browser/index.ts:1773-1780` — `USER_CLICK_SURFACE_RULES`: the
//!     canvas refusal is the point/path sentence;
//!   * `src/engine/tools/browser/instances.ts:691-730` — the registry's `click`: the
//!     unknown-id sentence under the `userClick` label and the `interactionFailure`
//!     reshape (engine-side in this port, `tools::browser::instances`);
//!   * `src/engine/tools/runtime/userClick.tool.ts` — the row's registration contract
//!     (session-bound, searchable, `activation: browser`, root `oneOf` over the ids).

use serde_json::Value;
use tokio_util::sync::CancellationToken;

use crate::tools::browser::capture::{
    DEFAULT_INTERACTION_TIMEOUT_MS, TIMEOUT_MS_MAX, TIMEOUT_MS_MIN,
};
use crate::tools::browser::instances::ClickSpec;
use crate::tools::browser::{BrowserRegistry, InstanceLauncher, MouseButton};
use crate::tools::surface::{
    self, read_boolean, read_dialog_policy, read_enum, read_number, read_selector,
};

use super::browser_gap_fixes::read_modifiers;
use super::browser_tool::{current_page, current_popup_opened, page_interaction_receipt};

const BUTTONS: [&str; 3] = ["left", "right", "middle"];

/// The tool body: resolve the surface (the id in whichever spelling it arrived), read
/// the verb's arguments in TS's order, then run the click inside the call's cancellation
/// bound. Generic over the launcher so the stub-backed tests drive the whole body.
///
/// # Errors
///
/// The refusal sentence, the cancellation sentence, or the registry's reshaped failure
/// sentence (strict mode / effective timeout / generic), verbatim.
pub async fn click<L: InstanceLauncher>(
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

    // THE ID FIRST (TS `:1795`): the surface decision precedes every other read, so a
    // canvas/shape/both-ids refusal never queues behind an argument mistake.
    let id = surface::resolve_surface_target(
        "userClick",
        object,
        router,
        surface::InteractionVerb::Click,
    )?;
    let page_id = surface::read_page_id("userClick", object.get("page"))?;

    let selector = read_selector("userClick", object.get("selector"), "selector")?;
    let button = read_enum(
        "userClick",
        object.get("button"),
        "button",
        &BUTTONS,
        "left",
    )?;
    let double_click = read_boolean("userClick", object.get("doubleClick"), "doubleClick", false)?;
    // Modifier bits travel alongside, never inside, the pressed mouse-button mask.
    let modifiers = read_modifiers("userClick", object.get("modifiers"))?;
    // S4: the policy belongs to THIS click only. The core resets its slot at the next
    // operation, so an accept/prompt choice can never wedge a later call.
    let dialog = read_dialog_policy("userClick", object.get("dialog"))?;
    let timeout_ms = read_number(
        "userClick",
        object.get("timeoutMs"),
        "timeoutMs",
        TIMEOUT_MS_MIN,
        TIMEOUT_MS_MAX,
        DEFAULT_INTERACTION_TIMEOUT_MS,
    )?;

    let button = match button.as_str() {
        "right" => MouseButton::Right,
        "middle" => MouseButton::Middle,
        _ => MouseButton::Left,
    };

    let cancelled = format!("userClick in {id} was cancelled.");

    // Bound BEFORE the select: the future borrows the spec, and a select-arm temporary
    // would be freed while the arm's handler still runs.
    let spec = ClickSpec {
        selector,
        button,
        double_click,
        modifiers,
        timeout_ms,
    };

    let operation = async {
        match page_id.as_deref() {
            Some(page_id) => {
                registry
                    .click_page_with_dialog(&id, page_id, &spec, dialog.clone())
                    .await
            }
            None => registry.click_with_dialog(&id, &spec, dialog.clone()).await,
        }
    };
    let report = tokio::select! {
        biased;
        () = signal.cancelled() => Err(cancelled),
        outcome = operation => outcome.map_err(|error| error.0),
    }?;
    let page = match page_id.as_deref() {
        Some(page_id) => Some(current_page(registry, &id, Some(page_id)).await?),
        None => None,
    };
    let opened = current_popup_opened(registry, &id, page_id.as_deref()).await?;

    // The POST-click facts come from the core's settled document report. Dialog, popup,
    // blocked-request, and mid-navigation news ride along only when present.
    Ok(page_interaction_receipt(
        &report,
        "browserId",
        Some("clicked"),
        page.as_ref(),
        &opened,
    ))
}
