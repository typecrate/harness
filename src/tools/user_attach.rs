//! The `userAttach` tool door (S9): attach 1..=16 local regular files to a file input.
//!
//! Singular `path` remains backward compatible; `paths` is the bounded multi-file form and the two
//! are mutually exclusive. Every file keeps the 16 MiB and 4096-byte per-path policy. Relative
//! paths resolve against the CALL's working directory. A final symlink is accepted only inside its
//! own canonical parent grant. Remote CDP is refused before filesystem canonicalization because
//! this process's local paths must never be reinterpreted on the remote browser's filesystem.

use std::path::{Path, PathBuf};

use serde_json::Value;
use tokio_util::sync::CancellationToken;

use crate::tools::browser::capture::{
    DEFAULT_INTERACTION_TIMEOUT_MS, TIMEOUT_MS_MAX, TIMEOUT_MS_MIN,
};
use crate::tools::browser::upload::{
    FILE_INPUT_MAX_FILES, FILE_INPUT_MAX_PATH_BYTES, ensure_local_cdp_filesystem,
};
use crate::tools::browser::{BrowserRegistry, FileInputBatchSpec, InstanceLauncher};
use crate::tools::surface::{self, read_dialog_policy, read_number, read_selector};

use super::browser_tool::{current_page, current_popup_opened, page_interaction_receipt};

/// Resolve and validate the complete attachment vector, then project the standard interaction receipt.
///
/// # Errors
///
/// The surface/selector/path/timeout refusal, remote-filesystem refusal, cancellation sentence,
/// unknown-id failure, or standard interaction failure.
pub async fn attach<L: InstanceLauncher>(
    registry: &BrowserRegistry<L>,
    arguments: &Value,
    router: Option<&surface::SurfaceRouter>,
    cwd: &Path,
    remote_cdp: bool,
    signal: &CancellationToken,
) -> Result<Value, String> {
    let empty = serde_json::Map::new();
    let object = match arguments {
        Value::Object(object) => object,
        _ => &empty,
    };

    // Click owns the existing selector-surface correction; the label still owns userAttach's
    // missing/both-id sentences and the router owns malformed/reserved game ids.
    let id = surface::resolve_surface_target(
        "userAttach",
        object,
        router,
        surface::InteractionVerb::Click,
    )?;
    let page_id = surface::read_page_id("userAttach", object.get("page"))?;
    let selector = read_selector("userAttach", object.get("selector"), "selector")?;

    // Exactly one public spelling is required. Presence, rather than truthiness, makes null and
    // malformed values fail in their own readers instead of silently selecting the other form.
    let has_path = object.contains_key("path");
    let has_paths = object.contains_key("paths");
    if has_path == has_paths {
        return Err("userAttach needs exactly one of \"path\" or \"paths\".".to_string());
    }

    let raw_paths = if has_path {
        let raw = object
            .get("path")
            .and_then(Value::as_str)
            .filter(|path| !path.is_empty())
            .ok_or_else(|| {
                "userAttach \"path\" must be a non-empty local file path.".to_string()
            })?;
        vec![raw.to_string()]
    } else {
        let entries = object.get("paths").and_then(Value::as_array).ok_or_else(|| {
            format!(
                "userAttach \"paths\" must be an array of 1 to {FILE_INPUT_MAX_FILES} non-empty local file paths."
            )
        })?;
        if entries.is_empty() || entries.len() > FILE_INPUT_MAX_FILES {
            return Err(format!(
                "userAttach \"paths\" must contain between 1 and {FILE_INPUT_MAX_FILES} local file paths; received {}.",
                entries.len()
            ));
        }
        entries
            .iter()
            .enumerate()
            .map(|(index, entry)| {
                entry
                    .as_str()
                    .filter(|path| !path.is_empty())
                    .map(str::to_string)
                    .ok_or_else(|| {
                        format!(
                            "userAttach \"paths[{index}]\" must be a non-empty local file path."
                        )
                    })
            })
            .collect::<Result<Vec<_>, _>>()?
    };

    // Check every raw path before any filesystem work. The later core pass repeats these checks on
    // the cwd-joined spelling and canonicalizes the complete vector before returning it.
    let mut paths = Vec::with_capacity(raw_paths.len());
    for raw in raw_paths {
        let path = PathBuf::from(raw);
        let path_bytes = path.as_os_str().as_encoded_bytes();
        if path_bytes.len() > FILE_INPUT_MAX_PATH_BYTES {
            return Err(format!(
                "browser file input path exceeds {FILE_INPUT_MAX_PATH_BYTES} bytes: {}.",
                path.display()
            ));
        }
        if path_bytes.contains(&0) {
            return Err(format!(
                "browser file input path contains a NUL byte: {}.",
                path.display()
            ));
        }
        paths.push(if path.is_absolute() {
            path
        } else {
            cwd.join(path)
        });
    }

    // File-input change handlers can open a dialog during the same CDP attachment operation.
    let dialog = read_dialog_policy("userAttach", object.get("dialog"))?;
    let timeout_ms = read_number(
        "userAttach",
        object.get("timeoutMs"),
        "timeoutMs",
        TIMEOUT_MS_MIN,
        TIMEOUT_MS_MAX,
        DEFAULT_INTERACTION_TIMEOUT_MS,
    )?;

    // Refuse the remote namespace before canonicalizing or opening any local file.
    ensure_local_cdp_filesystem(remote_cdp).map_err(|error| error.0)?;
    let mut spec = FileInputBatchSpec { selector, paths };
    // No CDP operation starts until every path has passed count, containment, regular-file,
    // readability, size, NUL, UTF-8-bound, and path-length validation.
    let canonical = spec.validate().map_err(|error| error.0)?;
    if canonical.iter().any(|path| path.to_str().is_none()) {
        return Err(
            "browser file input path is not UTF-8 and cannot be sent over CDP.".to_string(),
        );
    }
    spec.paths = canonical;

    let cancelled = format!("userAttach in {id} was cancelled.");
    let operation = async {
        match page_id.as_deref() {
            Some(page_id) => {
                surface::selected_page_interaction(
                    registry,
                    &id,
                    page_id,
                    "browser attachFile",
                    &spec.selector,
                    timeout_ms,
                    surface::SelectedPageOperation::Attach(&spec, dialog.clone()),
                )
                .await
            }
            None => registry
                .attach_files_with_dialog(&id, &spec, timeout_ms, dialog)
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
        Some("attached"),
        page.as_ref(),
        &opened,
    ))
}
