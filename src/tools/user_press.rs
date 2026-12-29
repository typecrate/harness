//! The `userPress` tool door (S3): focused Playwright key input with per-event modifiers.
//!
//! The core `KeySpec` owns the named/single-Unicode key grammar and CDP event plan. This door
//! only resolves the browser/surface identity, combines the public modifier array with any
//! Playwright `+`-separated modifiers in `key`, applies the interaction deadline, and projects
//! the same settled-document receipt as `userClick`/`userType`.

use serde_json::Value;
use tokio_util::sync::CancellationToken;

use crate::tools::browser::capture::{
    DEFAULT_INTERACTION_TIMEOUT_MS, TIMEOUT_MS_MAX, TIMEOUT_MS_MIN,
};
use crate::tools::browser::{BrowserRegistry, InstanceLauncher, KeySpec};
use crate::tools::surface::{self, read_dialog_policy, read_number};

use super::browser_gap_fixes::read_modifiers;
use super::browser_tool::{current_page, current_popup_opened, page_interaction_receipt};

/// Press one key at the current focus inside the call's cancellation bound.
///
/// # Errors
///
/// The surface/argument refusal, cancellation sentence, key-grammar error, or the registry's
/// standard interaction failure. No selector is required or consulted.
pub async fn press<L: InstanceLauncher>(
    registry: &BrowserRegistry<L>,
    arguments: &Value,
    router: Option<&surface::SurfaceRouter>,
    signal: &CancellationToken,
) -> Result<Value, String> {
    let empty = serde_json::Map::new();
    let object = match arguments {
        Value::Object(object) => object,
        _ => &empty,
    };

    // Reuse the established surface resolver: browserId/surfaceId exclusivity, malformed ids,
    // reserved game ids, and the existing canvas correction all keep their D12 wording.
    let id = surface::resolve_surface_target(
        "userPress",
        object,
        router,
        surface::InteractionVerb::Type,
    )?;
    let page_id = surface::read_page_id("userPress", object.get("page"))?;

    let key = object
        .get("key")
        .and_then(Value::as_str)
        .filter(|key| !key.is_empty())
        .ok_or_else(|| "userPress \"key\" must be a non-empty Playwright key name.".to_string())?;
    let mut spec = KeySpec::parse(key).map_err(|error| error.0)?;

    // `Control+Shift+a` and the public modifiers array are two spellings of the same mask. Combine
    // them rather than letting the array discard modifiers embedded in the key grammar.
    let public = read_modifiers("userPress", object.get("modifiers"))?;
    spec.modifiers.ctrl |= public.ctrl;
    spec.modifiers.shift |= public.shift;
    spec.modifiers.alt |= public.alt;
    spec.modifiers.meta |= public.meta;

    // The key event and any dialog it opens belong to this single operation only.
    let dialog = read_dialog_policy("userPress", object.get("dialog"))?;
    let timeout_ms = read_number(
        "userPress",
        object.get("timeoutMs"),
        "timeoutMs",
        TIMEOUT_MS_MIN,
        TIMEOUT_MS_MAX,
        DEFAULT_INTERACTION_TIMEOUT_MS,
    )?;
    let cancelled = format!("userPress in {id} was cancelled.");

    let operation = async {
        match page_id.as_deref() {
            Some(page_id) => {
                surface::selected_page_interaction(
                    registry,
                    &id,
                    page_id,
                    "browser key",
                    "",
                    timeout_ms,
                    surface::SelectedPageOperation::PressKey(&spec, dialog.clone()),
                )
                .await
            }
            None => registry
                .press_key_with_dialog(&id, &spec, timeout_ms, dialog)
                .await
                .map_err(|error| error.0),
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

    Ok(page_interaction_receipt(
        &report,
        "browserId",
        Some("pressed"),
        page.as_ref(),
        &opened,
    ))
}
