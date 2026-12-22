//! The `browser` tool door (W4): the lifecycle table over the instance registry —
//! `start`/`navigate`/`list`/`kill`/`killAll`, the per-action argument tables with their
//! named-drop refusal sentences, and the result projections.
//!
//! TypeScript origins
//! ------------------
//!   * `src/engine/tools/browser/index.ts` `createBrowserTool` (`:1500-1686`) — the body:
//!     the shared reads, the five action branches in TS's order, and every refusal
//!     sentence quoted below (`:1527-1681`);
//!   * `src/engine/tools/browser/index.ts:1016` — the action vocabulary;
//!   * `src/engine/tools/browser/instances.ts:344-689` — the registry the verbs drive
//!     (already ported; this door owns the ARGUMENT policy, the registry owns the rest);
//!   * `src/engine/tools/runtime/browser.tool.ts` — the row's registration contract
//!     (session-bound, searchable, `activation: browser`).
//!
//! THE ARGUMENT TABLE IS BODY-ENFORCED, exactly as §3 does for `screenshot`: the schema
//! carries one `required: ["action"]` and a closed property set; which OTHER arguments
//! each action accepts is refused here, one sentence per rule, so a model that believed
//! an argument took effect reads the rule that dropped it. The `maxBytes` refusal is the
//! body-level defence the schema's `additionalProperties: false` cannot show: a direct
//! caller may hand the tool the argument, and the sentence still answers.

use std::path::{Path, PathBuf};

use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use crate::tools::browser::BrowserRegistry;
use crate::tools::browser::capture::{
    DEFAULT_TIMEOUT_MS, FILE_EXTENSIONS, TIMEOUT_MS_MAX, TIMEOUT_MS_MIN,
};
use crate::tools::browser::gate::normalize_page_url;
use crate::tools::browser::instances::InstanceRequest;
use crate::tools::browser::{InstanceLauncher, InstanceSummary};
use crate::tools::surface::{self, blocked_navigation_note, read_number, read_url, read_viewport};

const ACTIONS: [&str; 5] = ["start", "navigate", "list", "kill", "killAll"];

// The file-extension sentence's list, built from the engine's own list so a new extension
// cannot be accepted by the check but omitted from the sentence that teaches it (the
// `screenshot` door's `local_document_extension_text` rule, with the `browser` label).
fn file_extension_sentence() -> String {
    let mut parts = FILE_EXTENSIONS.iter();
    let last = FILE_EXTENSIONS.len() - 1;
    let joined: Vec<String> = parts
        .by_ref()
        .take(last)
        .map(|extension| format!(".{extension}"))
        .collect();

    format!(
        "browser \"file\" must end in {}, or .{}.",
        joined.join(", "),
        FILE_EXTENSIONS[last]
    )
}

// TS `readLocalFileSource` (`index.ts:1294-1316`) with the `browser` label: empty, NUL
// and extension checks BEFORE anything touches the filesystem, then the cwd-relative
// resolution. The engine owns the readability preflight and the `file://` spelling.
fn read_local_file_source(value: &str, cwd: &Path) -> Result<PathBuf, String> {
    if value.is_empty() {
        return Err(
            "browser \"file\" must be a path to a local .html, .htm, .xhtml, or .svg file."
                .to_string(),
        );
    }

    if value.contains('\0') {
        return Err("browser \"file\" must not contain a NUL character.".to_string());
    }

    let lower = value.to_lowercase();

    if !FILE_EXTENSIONS
        .iter()
        .any(|extension| lower.ends_with(&format!(".{extension}")))
    {
        return Err(file_extension_sentence());
    }

    let path = PathBuf::from(value);

    Ok(if path.is_absolute() {
        path
    } else {
        cwd.join(path)
    })
}

// TS `readBrowserHtmlSource` (`index.ts:1321-1335`): the html is a non-empty string;
// `baseUrl` is legal only beside it and must be an absolute http(s) URL without
// credentials (`fetchableUrl`'s shape rule — `normalize_page_url` is this port's).
fn read_html_source(
    object: &serde_json::Map<String, Value>,
) -> Result<Option<(String, Option<String>)>, String> {
    let Some(html) = object.get("html") else {
        return Ok(None);
    };

    let markup = html
        .as_str()
        .filter(|text| !text.is_empty())
        .ok_or("browser \"html\" must be a non-empty HTML string.")?;

    let base_url = match object.get("baseUrl") {
        None => None,
        Some(value) => {
            let raw = value.as_str().ok_or(
                "browser \"baseUrl\" must be an absolute http(s) URL without credentials.",
            )?;

            Some(
                normalize_page_url(raw)
                    .ok_or(
                        "browser \"baseUrl\" must be an absolute http(s) URL without credentials.",
                    )?
                    .to_owned(),
            )
        }
    };

    Ok(Some((markup.to_string(), base_url)))
}

// The source count of one call (TS `[args.url, args.html, args.file].filter(defined)`)
// — a JSON `null` counts as PRESENT exactly as TS's `!== undefined` counts it.
fn source_count(object: &serde_json::Map<String, Value>) -> usize {
    ["url", "html", "file"]
        .iter()
        .filter(|key| object.contains_key(**key))
        .count()
}

// The `blockedNavigation` projection (TS `blockedNavigationOf`, instances.ts:227-237):
// ABSENT-or-present, the note wrapping the rule name.
fn blocked_field(reason: Option<&str>) -> Option<Value> {
    reason.map(|reason| json!(blocked_navigation_note(reason)))
}

/// The start/navigate projection (TS `:1576-1581`, `:1628-1633`): the id is the whole
/// point, `url`/`title` ride along, and `blockedNavigation` appears ONLY when the gate
/// refused something this op triggered.
fn summary_json(summary: &InstanceSummary) -> Value {
    let mut object = serde_json::Map::new();
    object.insert("id".to_owned(), json!(summary.id));
    object.insert("url".to_owned(), json!(summary.url));
    object.insert("title".to_owned(), json!(summary.title));

    if let Some(blocked) = blocked_field(summary.blocked_navigation.as_deref()) {
        object.insert("blockedNavigation".to_owned(), blocked);
    }

    Value::Object(object)
}

// The per-action "takes no other argument" checks. TS checks id/url/html/file/baseUrl/
// viewport — `timeoutMs` is read for EVERY action and never part of these tables.
fn rejects_extras(object: &serde_json::Map<String, Value>, keys: &[&str]) -> bool {
    keys.iter().any(|key| object.contains_key(*key))
}

/// The tool body: parse the action table, then run the resolved action against the
/// registry. Generic over the launcher so the stub-backed tests drive the whole body;
/// the production dispatch passes the registry it built from `Options.browser`.
///
/// # Errors
///
/// The refusal sentence (argument policy) or the engine sentence the registry answers
/// with, verbatim.
pub async fn run<L: InstanceLauncher>(
    registry: &BrowserRegistry<L>,
    arguments: &Value,
    cwd: &Path,
    signal: &CancellationToken,
) -> Result<Value, String> {
    // A non-object argument reaches the body only as the empty object (the dispatch gate
    // refuses other shapes first); TS's `argumentRecord` maps the same input to `{}`.
    let empty = serde_json::Map::new();
    let object = match arguments {
        Value::Object(object) => object,
        _ => &empty,
    };

    // The shared reads run BEFORE the action split, exactly as TS orders them
    // (`index.ts:1511-1520`): a bad `timeoutMs` is refused even on `list`.
    let action = surface::read_enum("browser", object.get("action"), "action", &ACTIONS, "start")?
        .to_string();
    let timeout_ms = read_number(
        "browser",
        object.get("timeoutMs"),
        "timeoutMs",
        TIMEOUT_MS_MIN,
        TIMEOUT_MS_MAX,
        DEFAULT_TIMEOUT_MS,
    )?;

    match action.as_str() {
        "start" => {
            // The per-action rules, refused rather than ignored: an argument that had no
            // effect is a model believing something happened (TS `:1523-1560`).
            if object.contains_key("id") {
                return Err("browser action \"start\" issues its own id; \"id\" names an instance to \"navigate\", \"kill\", `userClick`, or `userType`.".to_string());
            }

            if object.contains_key("maxBytes") {
                return Err("browser \"maxBytes\" belongs to `screenshot`; an action \"start\" returns an id, not an image.".to_string());
            }

            // ZERO OR ONE source. Zero is the documented `about:blank` start; two would
            // make "which page did I open" a precedence question the model cannot see.
            if source_count(object) > 1 {
                return Err("browser action \"start\" accepts only one page source: pass at most one of \"url\", \"html\", or \"file\".".to_string());
            }

            // `baseUrl` is legal only with a non-empty `html`. Checked before any source
            // is resolved so a pure pairing mistake never pays for a gate or a browser.
            if object.contains_key("baseUrl") && !object.contains_key("html") {
                return Err("browser \"baseUrl\" is only accepted with \"html\"; a url or file is already its own base.".to_string());
            }

            let source = read_html_source(object)?;
            let file = match object.get("file") {
                None => None,
                Some(value) => Some(read_local_file_source(
                    value.as_str().ok_or("browser \"file\" must be a path to a local .html, .htm, .xhtml, or .svg file.")?,
                    cwd,
                )?),
            };
            let url = match object.get("url") {
                None => None,
                Some(value) => Some(read_url("browser", Some(value), "url")?),
            };
            let viewport = read_viewport("browser", object.get("viewport"))?;

            let request = InstanceRequest {
                url,
                html: source,
                file,
                viewport,
                timeout_ms,
            };

            tokio::select! {
                biased;
                () = signal.cancelled() => Err("browser start was cancelled.".to_string()),
                outcome = registry.start(request) => outcome.map(|summary| summary_json(&summary)).map_err(|error| error.0),
            }
        }

        "navigate" => {
            let id = surface::read_instance_id("browser", object.get("id"), "id")?;

            // EXACTLY ONE source. "None" and "two" have different remedies, so they keep
            // different sentences (TS `:1587-1597`).
            match source_count(object) {
                0 => {
                    return Err("browser action \"navigate\" needs exactly one page source: pass one of \"url\", \"html\", or \"file\".".to_string())
                }
                1 => {}
                _ => {
                    return Err("browser action \"navigate\" accepts only one page source: pass one of \"url\", \"html\", or \"file\".".to_string())
                }
            }

            if object.contains_key("viewport") {
                return Err("browser \"viewport\" belongs to action \"start\"; action \"navigate\" keeps the viewport the instance opened with.".to_string());
            }

            if object.contains_key("baseUrl") && !object.contains_key("html") {
                return Err("browser \"baseUrl\" is only accepted with \"html\"; a url or file is already its own base.".to_string());
            }

            let source = read_html_source(object)?;
            let file = match object.get("file") {
                None => None,
                Some(value) => Some(read_local_file_source(
                    value.as_str().ok_or("browser \"file\" must be a path to a local .html, .htm, .xhtml, or .svg file.")?,
                    cwd,
                )?),
            };
            let url = match object.get("url") {
                None => None,
                Some(value) => Some(read_url("browser", Some(value), "url")?),
            };

            let request = InstanceRequest {
                url,
                html: source,
                file,
                viewport: crate::tools::browser::ViewportSpec::default(),
                timeout_ms,
            };

            let cancelled = format!("browser navigate in {id} was cancelled.");

            tokio::select! {
                biased;
                () = signal.cancelled() => Err(cancelled),
                outcome = registry.navigate(&id, request) => outcome.map(|summary| summary_json(&summary)).map_err(|error| error.0),
            }
        }

        "list" => {
            if rejects_extras(
                object,
                &["id", "url", "html", "file", "baseUrl", "viewport"],
            ) {
                return Err("browser action \"list\" reports every live instance and takes no other argument.".to_string());
            }

            // Plain JSON, bounded by the cap: one entry per live instance, each title
            // already truncated by the registry (TS `:1636-1652`).
            let instances = registry.list().await;

            Ok(json!({
                "instances": instances
                    .iter()
                    .map(|summary| json!({
                        "id": summary.id,
                        "url": summary.url,
                        "title": summary.title,
                        "startedAt": summary.started_at,
                    }))
                    .collect::<Vec<_>>(),
            }))
        }

        "kill" => {
            let id = surface::read_instance_id("browser", object.get("id"), "id")?;

            if rejects_extras(object, &["url", "html", "file", "baseUrl", "viewport"]) {
                return Err("browser action \"kill\" closes one instance by \"id\" and takes no other argument.".to_string());
            }

            // An unknown id is a FAILURE, not a no-op (the registry's own sentence).
            let killed = registry.kill(&id).await.map_err(|error| error.0)?;

            Ok(json!({ "id": killed, "killed": true }))
        }

        // `killAll` — the escape hatch for a session that has lost track of its ids
        // (TS `:1670-1683`): the model's own kill switch, closing in parallel.
        _ => {
            if rejects_extras(
                object,
                &["id", "url", "html", "file", "baseUrl", "viewport"],
            ) {
                return Err("browser action \"killAll\" closes every live instance and takes no other argument.".to_string());
            }

            let killed = registry.kill_all().await;

            Ok(json!({ "killed": killed }))
        }
    }
}
