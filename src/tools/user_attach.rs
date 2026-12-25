//! The `userAttach` tool door (S9): attach exactly one local regular file to a file input.
//!
//! The public policy is deliberately narrow: one file, at most 16 MiB, and at most 4096 path
//! bytes. Relative paths resolve against the CALL's working directory. A final symlink is accepted
//! only inside its own canonical parent grant. Remote CDP is refused explicitly because this
//! process's local path must never be reinterpreted as a path on the remote browser's filesystem.

use std::path::{Path, PathBuf};

use serde_json::Value;
use tokio_util::sync::CancellationToken;

use crate::tools::browser::capture::{
    DEFAULT_INTERACTION_TIMEOUT_MS, TIMEOUT_MS_MAX, TIMEOUT_MS_MIN,
};
use crate::tools::browser::upload::{FILE_INPUT_MAX_PATH_BYTES, ensure_local_cdp_filesystem};
use crate::tools::browser::{BrowserRegistry, FileInputSpec, InstanceLauncher};
use crate::tools::surface::{self, read_number, read_selector};

use super::browser_tool::{current_page, current_popup_opened, page_interaction_receipt};

/// Resolve and validate one attachment, then project the standard interaction receipt.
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

    let raw_path = object
        .get("path")
        .and_then(Value::as_str)
        .filter(|path| !path.is_empty())
        .ok_or_else(|| "userAttach \"path\" must be a non-empty local file path.".to_string())?;
    let path = PathBuf::from(raw_path);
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

    let timeout_ms = read_number(
        "userAttach",
        object.get("timeoutMs"),
        "timeoutMs",
        TIMEOUT_MS_MIN,
        TIMEOUT_MS_MAX,
        DEFAULT_INTERACTION_TIMEOUT_MS,
    )?;

    // Do not let the core's process cwd silently choose a different file from the call's cwd.
    let path = if path.is_absolute() {
        path
    } else {
        cwd.join(path)
    };
    // Refuse the remote namespace before touching the local filesystem: a remote browser must
    // never appear to accept this process's path as though it were a remote path.
    ensure_local_cdp_filesystem(remote_cdp).map_err(|error| error.0)?;
    let mut spec = FileInputSpec { selector, path };
    // Validate before dispatch so stub and third-party handles cannot bypass the one-file/16 MiB/
    // regular-file/readability policy. The Chromium handle validates its canonical path again.
    let canonical = spec.validate().map_err(|error| error.0)?;
    spec.path = canonical;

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
                    surface::SelectedPageOperation::Attach(&spec),
                )
                .await
            }
            None => registry
                .attach_file(&id, &spec, timeout_ms)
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
