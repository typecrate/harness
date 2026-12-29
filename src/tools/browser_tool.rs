//! The `browser` tool door (W4): the lifecycle table over the instance registry —
//! `start`/`navigate`/`list`/`kill`/`killAll`, the S1/S2/S9 `snapshot`/`scroll`/`hover`/`drag`
//! actions, the S5/S6 `pages`/history/`resize` doors, the S8/S10 `logs`/`state` doors, and the
//! T1 `openPage`/`wait`/`selectPage` and T2 `selectOption`/`clickAt` additions. The
//! per-action argument tables retain their named-drop refusal sentences, and the result projections
//! include stable page receipts, bounded log drains, and credential-free storage-state receipts.
//!
//! TypeScript origins
//! ------------------
//!   * `src/engine/tools/browser/index.ts` `createBrowserTool` (`:1500-1686`) — the body:
//!     the shared reads, the action branches in TS's order, and every refusal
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

use crate::tools::InstanceOwner;
use crate::tools::browser::BrowserRegistry;
use crate::tools::browser::capture::{
    DEFAULT_INTERACTION_TIMEOUT_MS, DEFAULT_TIMEOUT_MS, FILE_EXTENSIONS, TIMEOUT_MS_MAX,
    TIMEOUT_MS_MIN, percent_decode_path,
};
use crate::tools::browser::gate::normalize_page_url;
use crate::tools::browser::instances::InstanceRequest;
use crate::tools::browser::{
    BrowserLogReceipt, BrowserStateLoadReceipt, BrowserStateSaveReceipt, CLICK_COORDINATE_MAX,
    ClickAtSpec, DEFAULT_DRAG_STEPS, DEFAULT_LOG_MAX_BYTES, DEFAULT_SNAPSHOT_MAX_BYTES, DragSpec,
    HistoryAction, HistoryReport, HoverSpec, InstanceLauncher, InstanceSummary, InteractionReport,
    LogKind, MAX_DRAG_STEPS, MAX_LOG_MAX_BYTES, MouseButton, NavigationOptions, PageInfo,
    PageReceipt, PageSource, PopupOpened, PopupPosture, ResizeReport,
    SELECT_OPTION_VALUE_CHARS_MAX, SELECT_OPTION_VALUES_MAX, STATE_PATH_MAX_BYTES, ScrollSpec,
    ScrollTarget, SelectOptionSpec, SettleRequest, SnapshotMode, SnapshotSpec, ViewportPatch,
    WaitUntil,
};
use crate::tools::browser_gap_fixes::read_modifiers;
use crate::tools::surface::{
    self, read_number, read_selector, read_url, read_viewport, read_viewport_patch,
};

// The original lifecycle actions keep their order; every later capability is appended. T1 adds
// openPage/wait/selectPage after `state`; resize keeps its index and only gains patch semantics.
// T2 appends selectOption/clickAt without renumbering any existing action.
const ACTIONS: [&str; 21] = [
    "start",
    "navigate",
    "list",
    "kill",
    "killAll",
    "snapshot",
    "scroll",
    "hover",
    "drag",
    "pages",
    "back",
    "forward",
    "reload",
    "resize",
    "logs",
    "state",
    "openPage",
    "wait",
    "selectPage",
    "selectOption",
    "clickAt",
];

const WAIT_DELAY_MS_MAX: u64 = 10_000;

// Public snapshot pages are deliberately capped below the harness result-delivery ceiling.
const SNAPSHOT_MAX_BYTES: u64 = 262_144;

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

// Normalize a local file URL into the existing File source before the registry sees it. The
// URL gate is HTTP(S)-only, while `InstanceRequest::file` owns the per-source directory grant.
// Remote hosts, credentials, ports, queries, fragments, malformed escapes and non-UTF-8 paths
// are rejected rather than being silently changed into a different local document.
#[must_use]
pub(crate) fn file_url_path(value: &str) -> Option<String> {
    let trimmed = value.trim();
    // Validate the original spelling before the URL parser can normalize a malformed escape.
    percent_decode_path(trimmed)?;
    let parsed = reqwest::Url::parse(trimmed).ok()?;

    if parsed.scheme() != "file"
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.port().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        return None;
    }

    let path = parsed.to_file_path().ok()?;

    // The existing file policy is string-based; refuse a lossy conversion instead of reading a
    // different path when a percent-encoded URL contains non-UTF-8 bytes.
    Some(path.to_str()?.to_owned())
}

// Read either an HTTP(S) URL or a file URL. A file URL becomes `file`, not `url`, so the
// registry's local-source branch applies its directory grant instead of `gate_page_url`.
fn read_url_or_file(
    value: Option<&Value>,
    cwd: &Path,
) -> Result<(Option<String>, Option<PathBuf>), String> {
    let Some(value) = value else {
        return Ok((None, None));
    };

    let raw = read_url("browser", Some(value), "url")?;

    if let Some(path) = file_url_path(&raw) {
        return Ok((None, Some(read_local_file_source(&path, cwd)?)));
    }

    Ok((Some(raw), None))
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

/// Resolve openPage's zero-or-one source with the same readers and file/URL gates as start and
/// navigate. No source is the explicit about:blank target; `baseUrl` remains HTML-only. Every
/// openPage source inherits the opener's current width, height and DPR; there is deliberately no
/// per-call `viewport` override (that option belongs to start/resize only).
fn read_open_page_source(
    object: &serde_json::Map<String, Value>,
    cwd: &Path,
) -> Result<PageSource, String> {
    if source_count(object) > 1 {
        return Err(
            "browser action \"openPage\" accepts only one page source: pass at most one of \"url\", \"html\", or \"file\"."
                .to_string(),
        );
    }
    if object.contains_key("baseUrl") && !object.contains_key("html") {
        return Err("browser \"baseUrl\" is only accepted with \"html\"; a url or file is already its own base.".to_string());
    }

    let html = read_html_source(object)?;
    let file = match object.get("file") {
        None => None,
        Some(value) => Some(read_local_file_source(
            value.as_str().ok_or(
                "browser \"file\" must be a path to a local .html, .htm, .xhtml, or .svg file.",
            )?,
            cwd,
        )?),
    };
    let (url, url_file) = read_url_or_file(object.get("url"), cwd)?;
    let file = url_file.or(file);

    if let Some((html, base_url)) = html {
        return Ok(PageSource::Html { html, base_url });
    }
    if let Some(file) = file {
        return Ok(PageSource::File(file));
    }
    if let Some(url) = url {
        return Ok(PageSource::Url(url));
    }
    // Empty HTML is the internal blank sentinel; the public html reader rejects an explicitly
    // supplied empty string, so this sentinel is reachable only when no source was provided.
    Ok(PageSource::Html {
        html: String::new(),
        base_url: None,
    })
}

/// The start/navigate projection (TS `:1576-1581`, `:1628-1633`): the id is the whole
/// point, `url`/`title` ride along, and operation news appears only when the core recorded
/// it. The shared projector keeps the URL-aware refusal note and dialog/popup/navigation
/// fields identical to the interaction doors.
fn summary_json(summary: &InstanceSummary) -> Value {
    let mut object = serde_json::Map::new();
    object.insert("id".to_owned(), json!(summary.id.clone()));
    object.insert("url".to_owned(), json!(summary.url.clone()));
    object.insert("title".to_owned(), json!(summary.title.clone()));
    surface::insert_summary_extras(&mut object, summary);

    Value::Object(object)
}

/// Add the additive page and popup receipts to a start/navigate summary. The old projection is
/// retained for identity/navigation when no explicit page was supplied; page-scoped calls also
/// state their primary flag and navigation flag so the receipt cannot be mistaken for a
/// primary-page observation. Popup-opened news is additive in either case.
fn summary_page_json(
    summary: &InstanceSummary,
    page: Option<&PageInfo>,
    opened: &[PopupOpened],
) -> Value {
    let mut value = summary_json(summary);
    let object = value.as_object_mut().expect("summary object");
    if let Some(page) = page {
        surface::insert_page_identity(object, page);
        object.insert("navigating".to_owned(), json!(summary.navigating));
    }
    surface::insert_popup_opened(object, opened);
    value
}

/// Project a page-scoped history/resize receipt with the public browser id and stable page id.
fn page_receipt_json(report: &PageReceipt) -> Value {
    let mut object = serde_json::Map::new();
    object.insert("id".to_owned(), json!(report.browser_id.clone()));
    object.insert("pageId".to_owned(), json!(report.page_id.clone()));
    object.insert("primary".to_owned(), json!(report.primary));
    object.insert("url".to_owned(), json!(report.url.clone()));
    object.insert("title".to_owned(), json!(report.title.clone()));
    surface::insert_page_receipt_extras(&mut object, report);

    Value::Object(object)
}

/// Project the stable identity shared by openPage, wait and selectPage. These actions do not
/// invent navigation bookkeeping; `pageId` names the stable page while `id` names its instance.
fn page_info_receipt_json(browser_id: &str, page: &PageInfo) -> Value {
    json!({
        "id": browser_id,
        "pageId": page.id.clone(),
        "url": page.url.clone(),
        "title": page.title.clone(),
        "primary": page.primary,
    })
}

fn history_json(report: &HistoryReport) -> Value {
    page_receipt_json(&report.page)
}

fn resize_json(report: &ResizeReport) -> Value {
    let mut value = page_receipt_json(&report.page);
    let object = value.as_object_mut().expect("page receipt object");
    object.insert(
        "viewport".to_owned(),
        json!({
            "width": report.viewport.width,
            "height": report.viewport.height,
            "deviceScaleFactor": report.viewport.device_scale_factor,
        }),
    );
    value
}

/// Project the standard interaction receipt without leaking core-only navigation bookkeeping.
/// Browser actions use `id`; the standalone `user*` doors use `browserId` and an operation flag.
pub(crate) fn interaction_receipt(
    report: &InteractionReport,
    id_field: &str,
    operation: Option<&str>,
) -> Value {
    let mut result = serde_json::Map::new();
    result.insert(id_field.to_owned(), json!(report.id.clone()));
    if let Some(operation) = operation {
        result.insert(operation.to_owned(), json!(true));
    }
    result.insert("url".to_owned(), json!(report.url.clone()));
    result.insert("title".to_owned(), json!(report.title.clone()));
    surface::insert_interaction_extras(&mut result, report);

    Value::Object(result)
}

/// Add explicit-page identity and popup-opened news to an interaction receipt. Page identity and
/// the explicit navigation flag are added only for an explicit `page`; omitted-page calls retain
/// the legacy identity shape while additive popup news remains visible.
pub(crate) fn page_interaction_receipt(
    report: &InteractionReport,
    id_field: &str,
    operation: Option<&str>,
    page: Option<&PageInfo>,
    opened: &[PopupOpened],
) -> Value {
    let mut result = interaction_receipt(report, id_field, operation);
    let object = result.as_object_mut().expect("interaction receipt object");
    if let Some(page) = page {
        surface::insert_page_identity(object, page);
        object.insert("navigating".to_owned(), json!(report.navigating));
    }
    surface::insert_popup_opened(object, opened);
    result
}

/// Read the registry's immediate summary/report path after an observation. Only the public id,
/// url and title are projected by the snapshot branch; `startedAt` and operation news stay private.
async fn current_summary<L: InstanceLauncher>(
    registry: &BrowserRegistry<L>,
    id: &str,
) -> Result<InstanceSummary, String> {
    registry.list().await.into_iter().find(|summary| summary.id.as_str() == id).ok_or_else(|| {
        format!(
            "browser has no live instance \"{id}\"; action \"start\" opens one, action \"list\" reports the live ids."
        )
    })
}

/// Resolve the current metadata of an explicitly selected page (or the current primary when the
/// caller needs a default-page receipt). The core page list is authoritative after promotion.
pub(crate) async fn current_page<L: InstanceLauncher>(
    registry: &BrowserRegistry<L>,
    id: &str,
    page_id: Option<&str>,
) -> Result<PageInfo, String> {
    let pages = registry.pages(id).await.map_err(|error| error.0)?;
    pages
        .into_iter()
        .find(|page| match page_id {
            Some(page_id) => page.id.as_str() == page_id,
            None => page.primary,
        })
        .ok_or_else(|| match page_id {
            Some(page_id) => format!(
                "browser has no page \"{page_id}\"; action \"pages\" reports the live page ids."
            ),
            None => "browser instance has no live primary page.".to_string(),
        })
}

/// Read popup-opened receipts from the same selected handle that performed the operation. The
/// core's receipt window is bounded; this adapter only projects it and never grows it.
pub(crate) async fn current_popup_opened<L: InstanceLauncher>(
    registry: &BrowserRegistry<L>,
    id: &str,
    page_id: Option<&str>,
) -> Result<Vec<PopupOpened>, String> {
    match page_id {
        Some(page_id) => registry
            .popup_opened_page(id, page_id)
            .await
            .map_err(|error| error.0),
        None => registry.popup_opened(id).await.map_err(|error| error.0),
    }
}

/// Optional selectors preserve the legacy non-empty/trimmed/512-character grammar when present.
fn optional_selector(object: &serde_json::Map<String, Value>) -> Result<Option<String>, String> {
    if object.contains_key("selector") {
        read_selector("browser", object.get("selector"), "selector").map(Some)
    } else {
        Ok(None)
    }
}

/// JSON numbers carry finite f64 values; the explicit check also protects direct synthetic Values.
fn read_coordinate(value: Option<&Value>, name: &str) -> Result<Option<f64>, String> {
    match value {
        None => Ok(None),
        Some(value) => value
            .as_f64()
            .filter(|coordinate| coordinate.is_finite())
            .map(Some)
            .ok_or_else(|| format!("browser \"{name}\" must be a finite CSS-pixel number.")),
    }
}

/// clickAt requires both viewport axes. Scroll keeps its optional/negative coordinate grammar;
/// this separate reader applies clickAt's non-negative viewport bound without changing scroll.
fn read_click_coordinate(
    object: &serde_json::Map<String, Value>,
    name: &str,
) -> Result<f64, String> {
    let coordinate = read_coordinate(object.get(name), name)?.ok_or_else(|| {
        format!("browser action \"clickAt\" needs a finite \"{name}\" coordinate.")
    })?;
    if !(0.0..=CLICK_COORDINATE_MAX).contains(&coordinate) {
        return Err(format!(
            "browser \"{name}\" must be between 0 and {CLICK_COORDINATE_MAX} CSS pixels; received {coordinate}."
        ));
    }
    Ok(coordinate)
}

/// Read selectOption's values-only array. Empty option values are legal; count, per-value length,
/// and duplicate requests are validated by SelectOptionSpec before any page mutation.
fn read_select_values(object: &serde_json::Map<String, Value>) -> Result<Vec<String>, String> {
    let entries = object
        .get("values")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            format!(
                "browser \"values\" must be an array of 1 to {SELECT_OPTION_VALUES_MAX} option value strings."
            )
        })?;
    entries
        .iter()
        .map(|entry| {
            entry.as_str().map(str::to_string).ok_or_else(|| {
                format!(
                    "browser selectOption values must contain only strings of at most {SELECT_OPTION_VALUE_CHARS_MAX} characters."
                )
            })
        })
        .collect()
}

/// The schema is shared by every action, so each new branch closes its own argument table. This
/// prevents a property intended for another action from being silently ignored by direct callers.
fn ensure_action_arguments(
    object: &serde_json::Map<String, Value>,
    action: &str,
    allowed: &[&str],
) -> Result<(), String> {
    if let Some(unexpected) = object
        .keys()
        .find(|key| key.as_str() != "action" && !allowed.contains(&key.as_str()))
    {
        return Err(format!(
            "browser action \"{action}\" does not accept \"{unexpected}\"."
        ));
    }
    Ok(())
}

// The per-action "takes no other argument" checks. TS checks id/url/html/file/baseUrl/
// viewport — `timeoutMs` is read for EVERY action and never part of these tables.
fn rejects_extras(object: &serde_json::Map<String, Value>, keys: &[&str]) -> bool {
    keys.iter().any(|key| object.contains_key(*key))
}

/// Parse the public log stream without adding a second grammar to the core's `LogKind` parser.
/// Missing and malformed values therefore retain the core's actionable kind sentence.
fn read_log_kind(object: &serde_json::Map<String, Value>) -> Result<LogKind, String> {
    let kind = object.get("kind").and_then(Value::as_str).unwrap_or("");
    LogKind::parse(kind).map_err(|error| error.0)
}

/// Read the required storage-state operation. The schema and this body both refuse a missing or
/// unknown operation instead of silently saving when `op` was omitted.
fn read_state_op(object: &serde_json::Map<String, Value>) -> Result<&str, String> {
    let op = object.get("op").and_then(Value::as_str).unwrap_or("");
    match op {
        "save" | "load" => Ok(op),
        _ => Err("browser state \"op\" must be \"save\" or \"load\".".to_string()),
    }
}

/// Read start/navigate lifecycle options. Omission is load plus exactly zero delay—not the
/// screenshot door's 300 ms capture default—and the dialog policy is one operation only.
fn read_navigation_options(
    object: &serde_json::Map<String, Value>,
) -> Result<NavigationOptions, String> {
    let wait_until = surface::read_enum(
        "browser",
        object.get("waitUntil"),
        "waitUntil",
        &["load", "domcontentloaded", "networkidle"],
        "load",
    )?;
    let wait_until = WaitUntil::parse(&wait_until).ok_or_else(|| {
        "browser \"waitUntil\" must be one of: load, domcontentloaded, networkidle.".to_string()
    })?;
    let delay_ms = read_number(
        "browser",
        object.get("delayMs"),
        "delayMs",
        0,
        WAIT_DELAY_MS_MAX,
        0,
    )?;
    let dialog = surface::read_dialog_policy("browser", object.get("dialog"))?;
    Ok(NavigationOptions {
        wait_until,
        delay_ms,
        dialog,
    })
}

/// Resolve one explicit local state path against the call's working directory. The raw path is
/// checked before joining `cwd`, so a long relative path cannot become legal merely because its
/// parent prefix pushes the resolved path over the core's 4096-byte ceiling. Empty paths retain
/// the core's exact basics sentence rather than becoming the working directory.
fn read_state_path(object: &serde_json::Map<String, Value>, cwd: &Path) -> Result<PathBuf, String> {
    let basics = || {
        format!(
            "browser state path must be nonempty, at most {STATE_PATH_MAX_BYTES} UTF-8 bytes, and contain no NUL."
        )
    };
    let raw = object
        .get("path")
        .and_then(Value::as_str)
        .ok_or_else(|| basics())?;
    if raw.is_empty() || raw.len() > STATE_PATH_MAX_BYTES || raw.as_bytes().contains(&0) {
        return Err(basics());
    }
    let path = PathBuf::from(raw);
    Ok(if path.is_absolute() {
        path
    } else {
        cwd.join(path)
    })
}

/// Project a drained core log receipt directly. Its serde encoding is already the bounded public
/// payload: sequence-ordered entries, request/error/console fields, and dropped/truncation evidence
/// must not be re-encoded with a second envelope that could exceed `maxBytes`.
fn log_receipt_json(receipt: &BrowserLogReceipt) -> Value {
    json!(receipt)
}

/// Add only browser/page identity to a storage-state receipt. Document credentials and origin
/// contents never enter this projection; the core receipt contributes path and counts alone.
fn insert_state_identity(object: &mut serde_json::Map<String, Value>, id: &str, page: &PageInfo) {
    object.insert("id".to_owned(), json!(id));
    surface::insert_page_identity(object, page);
}

/// Save projection: explicit path, cookie/origin/localStorage counts, page read/skip evidence,
/// and the file-origin subset. No cookie, origin, key, value, or serialized JSON is returned.
#[doc(hidden)]
pub fn state_save_json(id: &str, page: &PageInfo, receipt: &BrowserStateSaveReceipt) -> Value {
    let mut object = json!({
        "path": receipt.path,
        "cookieCount": receipt.cookie_count,
        "originCount": receipt.origin_count,
        "localStorageCount": receipt.local_storage_count,
        "pagesRead": receipt.pages_read,
        "pagesSkipped": receipt.pages_skipped,
        "filePagesSkipped": receipt.file_pages_skipped,
    })
    .as_object()
    .expect("state save receipt object")
    .clone();
    insert_state_identity(&mut object, id, page);
    Value::Object(object)
}

/// Load projection: explicit path, imported counts, and pages applied. The input document is
/// intentionally absent from both successful results and core error sentences.
fn state_load_json(id: &str, page: &PageInfo, receipt: &BrowserStateLoadReceipt) -> Value {
    let mut object = json!({
        "path": receipt.path,
        "cookieCount": receipt.cookie_count,
        "originCount": receipt.origin_count,
        "localStorageCount": receipt.local_storage_count,
        "pagesApplied": receipt.pages_applied,
    })
    .as_object()
    .expect("state load receipt object")
    .clone();
    insert_state_identity(&mut object, id, page);
    Value::Object(object)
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
    run_owned(registry, arguments, cwd, signal, InstanceOwner::default()).await
}

/// The dispatch-owned form: only a `start` action consumes `owner`; every later action resolves
/// the existing entry and therefore retains its original creator.
pub async fn run_owned<L: InstanceLauncher>(
    registry: &BrowserRegistry<L>,
    arguments: &Value,
    cwd: &Path,
    signal: &CancellationToken,
    owner: InstanceOwner,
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
    // Hover/drag are interactions (10 s default); every pre-existing action keeps the 30 s
    // launch/list timeout read, including its former argument-error ordering.
    let timeout_default = if matches!(
        action.as_str(),
        "hover" | "drag" | "selectOption" | "clickAt"
    ) {
        DEFAULT_INTERACTION_TIMEOUT_MS
    } else {
        DEFAULT_TIMEOUT_MS
    };
    let timeout_ms = read_number(
        "browser",
        object.get("timeoutMs"),
        "timeoutMs",
        TIMEOUT_MS_MIN,
        TIMEOUT_MS_MAX,
        timeout_default,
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
            if rejects_extras(
                object,
                &[
                    "selector",
                    "container",
                    "mode",
                    "offset",
                    "to",
                    "x",
                    "y",
                    "source",
                    "target",
                    "steps",
                    "page",
                    "kind",
                    "op",
                    "path",
                    "values",
                    "modifiers",
                    "button",
                    "doubleClick",
                ],
            ) {
                return Err("browser action \"start\" does not accept snapshot, scroll, hover, or drag arguments.".to_string());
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
            let (url, url_file) = read_url_or_file(object.get("url"), cwd)?;
            // A file URL is normalized into the local source so the registry retains its
            // directory grant; HTTP(S) URLs continue through the unchanged URL-only gate.
            let file = url_file.or(file);
            let viewport = read_viewport("browser", object.get("viewport"))?;
            let popup_posture = surface::read_enum(
                "browser",
                object.get("popups"),
                "popups",
                &["close", "keep"],
                "close",
            )?;
            let popup_posture = PopupPosture::parse(&popup_posture).map_err(|error| error.0)?;
            let navigation = read_navigation_options(object)?;
            if navigation.wait_until != WaitUntil::Load
                && (source.is_some() || (url.is_none() && file.is_none()))
            {
                return Err("browser start supports only waitUntil \"load\" with an \"html\" or blank source; use \"load\" or omit it.".to_string());
            }

            let request = InstanceRequest {
                url,
                html: source,
                file,
                viewport,
                timeout_ms,
            };

            let outcome = tokio::select! {
                biased;
                () = signal.cancelled() => Err("browser start was cancelled.".to_string()),
                outcome = registry.start_with_navigation_options_owned(
                    request,
                    popup_posture,
                    navigation,
                    owner,
                ) => outcome.map_err(|error| error.0),
            }?;
            let opened = registry
                .popup_opened(&outcome.id)
                .await
                .map_err(|error| error.0)?;

            Ok(summary_page_json(&outcome, None, &opened))
        }

        "navigate" => {
            let id = surface::read_instance_id("browser", object.get("id"), "id")?;
            let page_id = surface::read_page_id("browser", object.get("page"))?;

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
            if rejects_extras(
                object,
                &[
                    "selector",
                    "container",
                    "mode",
                    "maxBytes",
                    "offset",
                    "to",
                    "x",
                    "y",
                    "source",
                    "target",
                    "steps",
                    "popups",
                    "kind",
                    "op",
                    "path",
                    "values",
                    "modifiers",
                    "button",
                    "doubleClick",
                ],
            ) {
                return Err("browser action \"navigate\" does not accept snapshot, scroll, hover, or drag arguments.".to_string());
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
            let (url, url_file) = read_url_or_file(object.get("url"), cwd)?;
            // A file URL is normalized into the local source so the registry retains its
            // directory grant; HTTP(S) URLs continue through the unchanged URL-only gate.
            let file = url_file.or(file);
            let navigation = read_navigation_options(object)?;
            if navigation.wait_until != WaitUntil::Load && source.is_some() {
                return Err("browser navigate supports only waitUntil \"load\" with an \"html\" source; use \"load\" or omit it.".to_string());
            }

            let request = InstanceRequest {
                url,
                html: source,
                file,
                viewport: crate::tools::browser::ViewportSpec::default(),
                timeout_ms,
            };

            let cancelled = format!("browser navigate in {id} was cancelled.");
            let operation = async {
                match page_id.as_deref() {
                    Some(page_id) => {
                        registry
                            .navigate_page_with_options(&id, page_id, request, navigation)
                            .await
                    }
                    None => {
                        registry
                            .navigate_with_options(&id, request, navigation)
                            .await
                    }
                }
            };
            let summary = tokio::select! {
                biased;
                () = signal.cancelled() => Err(cancelled),
                outcome = operation => outcome.map_err(|error| error.0),
            }?;
            let page = match page_id.as_deref() {
                Some(page_id) => Some(current_page(registry, &id, Some(page_id)).await?),
                None => None,
            };
            let opened = current_popup_opened(registry, &id, page_id.as_deref()).await?;

            Ok(summary_page_json(&summary, page.as_ref(), &opened))
        }

        "snapshot" => {
            ensure_action_arguments(
                object,
                "snapshot",
                &[
                    "id",
                    "page",
                    "selector",
                    "mode",
                    "maxBytes",
                    "offset",
                    "timeoutMs",
                ],
            )?;
            let id = surface::read_instance_id("browser", object.get("id"), "id")?;
            let page_id = surface::read_page_id("browser", object.get("page"))?;
            let selector = optional_selector(object)?;
            let mode = surface::read_enum(
                "browser",
                object.get("mode"),
                "mode",
                &["text", "aria", "html"],
                "text",
            )?;
            let mode = SnapshotMode::parse(&mode).map_err(|error| error.0)?;
            let max_bytes = read_number(
                "browser",
                object.get("maxBytes"),
                "maxBytes",
                1,
                SNAPSHOT_MAX_BYTES,
                DEFAULT_SNAPSHOT_MAX_BYTES as u64,
            )? as usize;
            let offset = read_number("browser", object.get("offset"), "offset", 0, u64::MAX, 0)?;
            let offset = usize::try_from(offset)
                .map_err(|_| "browser \"offset\" is too large for this harness.".to_string())?;
            let spec = SnapshotSpec {
                selector,
                mode,
                max_bytes,
                offset,
            };
            spec.validate().map_err(|error| error.0)?;

            let cancelled = format!("browser snapshot in {id} was cancelled.");
            let snapshot = tokio::select! {
                biased;
                () = signal.cancelled() => return Err(cancelled),
                outcome = async {
                    match page_id.as_deref() {
                        Some(page_id) => registry.snapshot_page(&id, page_id, &spec).await,
                        None => registry.snapshot(&id, &spec).await,
                    }
                } => outcome.map_err(|error| error.0)?,
            };
            // Snapshot is read-only, but its identity still comes from the live page list rather
            // than from stale request arguments. Explicit pages retain their stable identity.
            let page = match page_id.as_deref() {
                Some(page_id) => Some(current_page(registry, &id, Some(page_id)).await?),
                None => None,
            };
            let (url, title) = match page.as_ref() {
                Some(page) => (page.url.clone(), page.title.clone()),
                None => {
                    let summary = current_summary(registry, &id).await?;
                    (summary.url, summary.title)
                }
            };
            let mut result = json!({
                "id": id,
                "url": url,
                "title": title,
                "content": snapshot.content,
                "truncated": snapshot.truncated,
                "nextOffset": snapshot.next_offset,
            });
            if let Some(page) = page.as_ref() {
                surface::insert_page_identity(
                    result.as_object_mut().expect("snapshot object"),
                    page,
                );
            }

            Ok(result)
        }

        "scroll" => {
            ensure_action_arguments(
                object,
                "scroll",
                &[
                    "id",
                    "page",
                    "to",
                    "x",
                    "y",
                    "selector",
                    "container",
                    "timeoutMs",
                ],
            )?;
            let id = surface::read_instance_id("browser", object.get("id"), "id")?;
            let page_id = surface::read_page_id("browser", object.get("page"))?;
            let selector = optional_selector(object)?;
            let container = match object.get("container") {
                None => None,
                Some(value) => Some(read_selector("browser", Some(value), "container")?),
            };
            if selector.is_some() && container.is_some() {
                return Err(
                    "browser action \"scroll\" selector and container are mutually exclusive; centre selector or scroll container, not both."
                        .to_string(),
                );
            }

            // Core centres a selector and THEN performs its destination scroll. Selector-only is
            // therefore By(0, 0): a default Top destination would undo the centre. Any explicit
            // destination/coordinate is a conflict rather than a silently ignored argument.
            if selector.is_some() && ["to", "x", "y"].iter().any(|key| object.contains_key(*key)) {
                return Err(
                    "browser action \"scroll\" selector is centre-only; omit \"to\", \"x\", and \"y\" when \"selector\" is supplied."
                        .to_string(),
                );
            }

            let x = read_coordinate(object.get("x"), "x")?;
            let y = read_coordinate(object.get("y"), "y")?;
            let to = if selector.is_some() {
                ScrollTarget::By
            } else if object.contains_key("to") {
                let target = surface::read_enum(
                    "browser",
                    object.get("to"),
                    "to",
                    &["top", "bottom", "by", "to"],
                    "top",
                )?;
                ScrollTarget::parse(&target).map_err(|error| error.0)?
            } else if x.is_some() || y.is_some() {
                return Err(
                    "browser action \"scroll\" needs \"to\" when \"x\" or \"y\" is supplied."
                        .to_string(),
                );
            } else {
                // With no destination at all, retain the core's Top default.
                ScrollTarget::Top
            };
            if matches!(to, ScrollTarget::Top | ScrollTarget::Bottom)
                && (x.is_some() || y.is_some())
            {
                return Err(format!(
                    "browser scroll to \"{}\" does not use \"x\" or \"y\".",
                    to.as_str()
                ));
            }

            let spec = ScrollSpec {
                to,
                // By(0, 0) needs explicit zero coordinates to satisfy the core's non-empty
                // relative-destination guard; both axes preserve the freshly centred geometry.
                x: if selector.is_some() { Some(0.0) } else { x },
                y: if selector.is_some() { Some(0.0) } else { y },
                selector,
                container,
            };
            spec.validate().map_err(|error| error.0)?;
            let cancelled = format!("browser scroll in {id} was cancelled.");
            let report = tokio::select! {
                biased;
                () = signal.cancelled() => return Err(cancelled),
                outcome = async {
                    match page_id.as_deref() {
                        Some(page_id) => {
                            registry
                                .scroll_page_with_timeout(&id, page_id, &spec, timeout_ms)
                                .await
                        }
                        None => registry.scroll_with_timeout(&id, &spec, timeout_ms).await,
                    }
                } => outcome.map_err(|error| error.0)?,
            };
            let page = match page_id.as_deref() {
                Some(page_id) => Some(current_page(registry, &id, Some(page_id)).await?),
                None => None,
            };
            let opened = current_popup_opened(registry, &id, page_id.as_deref()).await?;

            // The interaction half carries the settled url/title/event receipt; the scroll half
            // is actual post-action geometry, including the infinite-scroll atBottom signal.
            let mut result =
                page_interaction_receipt(&report.interaction, "id", None, page.as_ref(), &opened);
            let object = result.as_object_mut().expect("interaction receipt object");
            object.insert("scrollY".to_owned(), json!(report.scroll.scroll_y));
            object.insert(
                "scrollHeight".to_owned(),
                json!(report.scroll.scroll_height),
            );
            object.insert(
                "viewportHeight".to_owned(),
                json!(report.scroll.viewport_height),
            );
            object.insert("atBottom".to_owned(), json!(report.scroll.at_bottom));
            // Container geometry is additive and namespaced; legacy scrollY/scrollHeight/etc.
            // remain DOCUMENT values and their no-container receipt shape is byte-compatible.
            if let Some(container) = report.scroll.container.as_ref() {
                object.insert(
                    "containerScroll".to_owned(),
                    json!({
                        "selector": container.selector,
                        "scrollLeft": container.scroll_left,
                        "scrollTop": container.scroll_top,
                        "scrollWidth": container.scroll_width,
                        "scrollHeight": container.scroll_height,
                        "clientWidth": container.client_width,
                        "clientHeight": container.client_height,
                        "atBottom": container.at_bottom,
                        "atRight": container.at_right,
                    }),
                );
            }
            Ok(result)
        }

        "hover" => {
            ensure_action_arguments(object, "hover", &["id", "page", "selector", "timeoutMs"])?;
            let id = surface::read_instance_id("browser", object.get("id"), "id")?;
            let page_id = surface::read_page_id("browser", object.get("page"))?;
            let selector = read_selector("browser", object.get("selector"), "selector")?;
            let spec = HoverSpec { selector };
            let cancelled = format!("browser hover in {id} was cancelled.");
            let report = tokio::select! {
                biased;
                () = signal.cancelled() => return Err(cancelled),
                outcome = async {
                    match page_id.as_deref() {
                        Some(page_id) => surface::selected_page_interaction(
                            registry,
                            &id,
                            page_id,
                            "browser hover",
                            &spec.selector,
                            timeout_ms,
                            surface::SelectedPageOperation::Hover(&spec),
                        ).await,
                        None => registry.hover(&id, &spec, timeout_ms).await.map_err(|error| error.0),
                    }
                } => outcome?,
            };
            let page = match page_id.as_deref() {
                Some(page_id) => Some(current_page(registry, &id, Some(page_id)).await?),
                None => None,
            };
            let opened = current_popup_opened(registry, &id, page_id.as_deref()).await?;

            Ok(page_interaction_receipt(
                &report,
                "id",
                Some("hovered"),
                page.as_ref(),
                &opened,
            ))
        }

        "drag" => {
            ensure_action_arguments(
                object,
                "drag",
                &["id", "page", "source", "target", "steps", "timeoutMs"],
            )?;
            let id = surface::read_instance_id("browser", object.get("id"), "id")?;
            let page_id = surface::read_page_id("browser", object.get("page"))?;
            let source = read_selector("browser", object.get("source"), "source")?;
            let target = read_selector("browser", object.get("target"), "target")?;
            let steps = read_number(
                "browser",
                object.get("steps"),
                "steps",
                1,
                MAX_DRAG_STEPS as u64,
                DEFAULT_DRAG_STEPS as u64,
            )? as usize;
            let spec = DragSpec {
                source,
                target,
                steps,
            };
            spec.validate().map_err(|error| error.0)?;
            let cancelled = format!("browser drag in {id} was cancelled.");
            let report = tokio::select! {
                biased;
                () = signal.cancelled() => return Err(cancelled),
                outcome = async {
                    match page_id.as_deref() {
                        Some(page_id) => surface::selected_page_interaction(
                            registry,
                            &id,
                            page_id,
                            "browser drag",
                            &spec.source,
                            timeout_ms,
                            surface::SelectedPageOperation::Drag(&spec),
                        ).await,
                        None => registry.drag(&id, &spec, timeout_ms).await.map_err(|error| error.0),
                    }
                } => outcome?,
            };
            let page = match page_id.as_deref() {
                Some(page_id) => Some(current_page(registry, &id, Some(page_id)).await?),
                None => None,
            };
            let opened = current_popup_opened(registry, &id, page_id.as_deref()).await?;

            Ok(page_interaction_receipt(
                &report,
                "id",
                Some("dragged"),
                page.as_ref(),
                &opened,
            ))
        }

        "pages" => {
            ensure_action_arguments(object, "pages", &["id", "timeoutMs"])?;
            let id = surface::read_instance_id("browser", object.get("id"), "id")?;
            let pages = registry.pages(&id).await.map_err(|error| error.0)?;

            Ok(json!({
                "pages": pages
                    .iter()
                    .map(|page| json!({
                        "id": page.id.clone(),
                        "url": page.url.clone(),
                        "title": page.title.clone(),
                        "primary": page.primary,
                    }))
                    .collect::<Vec<_>>(),
            }))
        }

        "back" | "forward" | "reload" => {
            ensure_action_arguments(object, &action, &["id", "page", "timeoutMs"])?;
            let id = surface::read_instance_id("browser", object.get("id"), "id")?;
            let page_id = surface::read_page_id("browser", object.get("page"))?;
            let history_action = HistoryAction::parse(&action)
                .ok_or_else(|| format!("browser action \"{action}\" is not a history action."))?;
            let cancelled = format!("browser {action} in {id} was cancelled.");
            let report = tokio::select! {
                biased;
                () = signal.cancelled() => return Err(cancelled),
                outcome = registry.history(&id, page_id.as_deref(), history_action) => outcome.map_err(|error| error.0)?,
            };

            Ok(history_json(&report))
        }

        "resize" => {
            ensure_action_arguments(object, "resize", &["id", "page", "viewport", "timeoutMs"])?;
            let id = surface::read_instance_id("browser", object.get("id"), "id")?;
            let page_id = surface::read_page_id("browser", object.get("page"))?;
            if !object.contains_key("viewport") {
                return Err(
                    "browser action \"resize\" needs a \"viewport\" object; omitted width, height, and deviceScaleFactor preserve the selected page."
                        .to_string(),
                );
            }
            // Only this action parses a patch. Start keeps read_viewport's global defaults and
            // screenshot keeps its own full ViewportSpec implementation untouched.
            let viewport: ViewportPatch = read_viewport_patch("browser", object.get("viewport"))?;
            let cancelled = format!("browser resize in {id} was cancelled.");
            let report = tokio::select! {
                biased;
                () = signal.cancelled() => return Err(cancelled),
                outcome = registry.resize_patch_action_with_timeout(&id, page_id.as_deref(), viewport, timeout_ms) => outcome.map_err(|error| error.0)?,
            };

            Ok(resize_json(&report))
        }

        "logs" => {
            ensure_action_arguments(
                object,
                "logs",
                &["id", "kind", "maxBytes", "page", "timeoutMs"],
            )?;
            let id = surface::read_instance_id("browser", object.get("id"), "id")?;
            let page_id = surface::read_page_id("browser", object.get("page"))?;
            let kind = read_log_kind(object)?;
            let max_bytes = read_number(
                "browser",
                object.get("maxBytes"),
                "maxBytes",
                1,
                MAX_LOG_MAX_BYTES as u64,
                DEFAULT_LOG_MAX_BYTES as u64,
            )? as usize;
            let cancelled = format!("browser logs in {id} was cancelled.");
            let receipt = tokio::select! {
                biased;
                () = signal.cancelled() => Err(cancelled),
                outcome = async {
                    match page_id.as_deref() {
                        Some(page_id) => registry
                            .logs_page(&id, page_id, kind, Some(max_bytes))
                            .await,
                        None => registry.logs(&id, kind, Some(max_bytes)).await,
                    }
                } => outcome.map_err(|error| error.0),
            }?;

            // The core drained once and bounded its exact JSON receipt. Returning that receipt
            // directly preserves chronological entries and all dropped/truncated evidence.
            Ok(log_receipt_json(&receipt))
        }

        "state" => {
            ensure_action_arguments(object, "state", &["id", "op", "path", "page", "timeoutMs"])?;
            let id = surface::read_instance_id("browser", object.get("id"), "id")?;
            let page_id = surface::read_page_id("browser", object.get("page"))?;
            let op = read_state_op(object)?;
            let path = read_state_path(object, cwd)?;
            let cancelled = format!("browser state {op} in {id} was cancelled.");
            let operation = async {
                // Resolve identity before the context-wide file operation. The selected page is
                // only an adapter; save/load still operate on the instance's shared context.
                let page = current_page(registry, &id, page_id.as_deref()).await?;
                match op {
                    "save" => {
                        let receipt = match page_id.as_deref() {
                            Some(page_id) => registry.state_save_page(&id, page_id, &path).await,
                            None => registry.state_save(&id, &path).await,
                        }
                        .map_err(|error| error.0)?;
                        Ok(state_save_json(&id, &page, &receipt))
                    }
                    "load" => {
                        let receipt = match page_id.as_deref() {
                            Some(page_id) => registry.state_load_page(&id, page_id, &path).await,
                            None => registry.state_load(&id, &path).await,
                        }
                        .map_err(|error| error.0)?;
                        Ok(state_load_json(&id, &page, &receipt))
                    }
                    _ => Err("browser state \"op\" must be \"save\" or \"load\".".to_string()),
                }
            };
            tokio::select! {
                biased;
                () = signal.cancelled() => Err(cancelled),
                outcome = operation => outcome,
            }
        }

        // T1 #1 — explicit page creation. This branch must precede the killAll fallback: an
        // appended action can never be mistaken for a request to close every instance.
        "openPage" => {
            ensure_action_arguments(
                object,
                "openPage",
                &["id", "url", "html", "file", "baseUrl", "timeoutMs"],
            )?;
            let id = surface::read_instance_id("browser", object.get("id"), "id")?;
            let source = read_open_page_source(object, cwd)?;
            let cancelled = format!("browser openPage in {id} was cancelled.");
            let page = tokio::select! {
                biased;
                () = signal.cancelled() => return Err(cancelled),
                outcome = registry.open_page(&id, source, timeout_ms) => outcome.map_err(|error| error.0)?,
            };
            Ok(page_info_receipt_json(&id, &page))
        }

        // T1 #8 — real attached-selector wait through the existing SettleRequest/handle path.
        "wait" => {
            ensure_action_arguments(
                object,
                "wait",
                &["id", "page", "selector", "delayMs", "timeoutMs"],
            )?;
            let id = surface::read_instance_id("browser", object.get("id"), "id")?;
            let page_id = surface::read_page_id("browser", object.get("page"))?;
            let selector = read_selector("browser", object.get("selector"), "selector")?;
            // Unlike screenshot's 300 ms capture default, wait's omitted delay is exactly zero.
            let delay_ms = read_number(
                "browser",
                object.get("delayMs"),
                "delayMs",
                0,
                WAIT_DELAY_MS_MAX,
                0,
            )?;
            let request = SettleRequest {
                wait_for_selector: Some(selector),
                delay_ms,
            };
            let cancelled = format!("browser wait in {id} was cancelled.");
            let page = tokio::select! {
                biased;
                () = signal.cancelled() => return Err(cancelled),
                outcome = registry.wait_action(&id, page_id.as_deref(), request, timeout_ms) => outcome.map_err(|error| error.0)?,
            };
            let mut receipt = page_info_receipt_json(&id, &page);
            receipt
                .as_object_mut()
                .expect("wait receipt object")
                .insert("waited".to_owned(), json!(true));
            Ok(receipt)
        }

        // T1 #12 — change default routing, not the visible OS/browser tab activation.
        "selectPage" => {
            ensure_action_arguments(object, "selectPage", &["id", "page", "timeoutMs"])?;
            let id = surface::read_instance_id("browser", object.get("id"), "id")?;
            let page_id = surface::read_page_id("browser", object.get("page"))?
                .ok_or_else(|| "browser action \"selectPage\" needs a \"page\" id.".to_string())?;
            let cancelled = format!("browser selectPage in {id} was cancelled.");
            let page = tokio::select! {
                biased;
                () = signal.cancelled() => return Err(cancelled),
                outcome = registry.select_primary_page_with_timeout(&id, &page_id, timeout_ms) => outcome.map_err(|error| error.0)?,
            };
            Ok(page_info_receipt_json(&id, &page))
        }

        // T2 #2 — values-only native select mutation through the strict frame-aware script seam.
        "selectOption" => {
            ensure_action_arguments(
                object,
                "selectOption",
                &["id", "page", "selector", "values", "dialog", "timeoutMs"],
            )?;
            let id = surface::read_instance_id("browser", object.get("id"), "id")?;
            let page_id = surface::read_page_id("browser", object.get("page"))?;
            let selector = read_selector("browser", object.get("selector"), "selector")?;
            let spec = SelectOptionSpec {
                selector,
                values: read_select_values(object)?,
            };
            spec.validate().map_err(|error| error.0)?;
            let dialog = surface::read_dialog_policy("browser", object.get("dialog"))?;
            let cancelled = format!("browser selectOption in {id} was cancelled.");
            let operation = async {
                match page_id.as_deref() {
                    Some(page_id) => {
                        registry
                            .select_option_page(&id, page_id, &spec, timeout_ms, dialog)
                            .await
                    }
                    None => registry.select_option(&id, &spec, timeout_ms, dialog).await,
                }
            };
            let report = tokio::select! {
                biased;
                () = signal.cancelled() => return Err(cancelled),
                outcome = operation => outcome.map_err(|error| error.0)?,
            };
            let page = match page_id.as_deref() {
                Some(page_id) => Some(current_page(registry, &id, Some(page_id)).await?),
                None => None,
            };
            let opened = current_popup_opened(registry, &id, page_id.as_deref()).await?;
            Ok(page_interaction_receipt(
                &report,
                "id",
                Some("selected"),
                page.as_ref(),
                &opened,
            ))
        }

        // T2 #3/#4 — direct viewport click with the same modifier vocabulary as userClick.
        "clickAt" => {
            ensure_action_arguments(
                object,
                "clickAt",
                &[
                    "id",
                    "page",
                    "x",
                    "y",
                    "button",
                    "doubleClick",
                    "dialog",
                    "modifiers",
                    "timeoutMs",
                ],
            )?;
            let id = surface::read_instance_id("browser", object.get("id"), "id")?;
            let page_id = surface::read_page_id("browser", object.get("page"))?;
            let x = read_click_coordinate(object, "x")?;
            let y = read_click_coordinate(object, "y")?;
            let button = surface::read_enum(
                "browser",
                object.get("button"),
                "button",
                &["left", "right", "middle"],
                "left",
            )?;
            let button = match button.as_str() {
                "right" => MouseButton::Right,
                "middle" => MouseButton::Middle,
                _ => MouseButton::Left,
            };
            let double_click =
                surface::read_boolean("browser", object.get("doubleClick"), "doubleClick", false)?;
            let modifiers = read_modifiers("browser", object.get("modifiers"))?;
            let dialog = surface::read_dialog_policy("browser", object.get("dialog"))?;
            let spec = ClickAtSpec {
                x,
                y,
                button,
                double_click,
                modifiers,
            };
            spec.validate().map_err(|error| error.0)?;
            let cancelled = format!("browser clickAt in {id} was cancelled.");
            let operation = async {
                match page_id.as_deref() {
                    Some(page_id) => {
                        registry
                            .click_at_page(&id, page_id, &spec, timeout_ms, dialog)
                            .await
                    }
                    None => registry.click_at(&id, &spec, timeout_ms, dialog).await,
                }
            };
            let report = tokio::select! {
                biased;
                () = signal.cancelled() => return Err(cancelled),
                outcome = operation => outcome.map_err(|error| error.0)?,
            };
            let page = match page_id.as_deref() {
                Some(page_id) => Some(current_page(registry, &id, Some(page_id)).await?),
                None => None,
            };
            let opened = current_popup_opened(registry, &id, page_id.as_deref()).await?;
            Ok(page_interaction_receipt(
                &report,
                "id",
                Some("clicked"),
                page.as_ref(),
                &opened,
            ))
        }

        "list" => {
            if rejects_extras(
                object,
                &[
                    "id",
                    "url",
                    "html",
                    "file",
                    "baseUrl",
                    "viewport",
                    "selector",
                    "container",
                    "mode",
                    "maxBytes",
                    "offset",
                    "to",
                    "x",
                    "y",
                    "source",
                    "target",
                    "steps",
                    "page",
                    "kind",
                    "op",
                    "path",
                    "popups",
                    "waitUntil",
                    "delayMs",
                    "values",
                    "modifiers",
                    "dialog",
                    "button",
                    "doubleClick",
                ],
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
            let page_id = surface::read_page_id("browser", object.get("page"))?;

            if rejects_extras(
                object,
                &[
                    "url",
                    "html",
                    "file",
                    "baseUrl",
                    "viewport",
                    "selector",
                    "container",
                    "mode",
                    "maxBytes",
                    "offset",
                    "to",
                    "x",
                    "y",
                    "source",
                    "target",
                    "steps",
                    "popups",
                    "kind",
                    "op",
                    "path",
                    "waitUntil",
                    "delayMs",
                    "values",
                    "modifiers",
                    "dialog",
                    "button",
                    "doubleClick",
                ],
            ) {
                return Err("browser action \"kill\" closes one instance by \"id\" and takes no other argument.".to_string());
            }

            if let Some(page_id) = page_id.as_deref() {
                // A page kill is scoped to the stable page id. The core performs primary
                // promotion and last-page instance eviction before returning this receipt.
                let killed = registry
                    .kill_page(&id, page_id)
                    .await
                    .map_err(|error| error.0)?;

                return Ok(json!({
                    "id": killed.browser_id,
                    "pageId": killed.page_id,
                    "primaryPageId": killed.primary_page_id,
                    "instanceClosed": killed.instance_closed,
                    "killed": true,
                }));
            }

            // An unknown id is a FAILURE, not a no-op (the registry's own sentence). With no
            // page argument this remains the original whole-instance kill and receipt.
            let killed = registry.kill(&id).await.map_err(|error| error.0)?;

            Ok(json!({ "id": killed, "killed": true }))
        }

        // `killAll` — the escape hatch for a session that has lost track of its ids
        // (TS `:1670-1683`): the model's own kill switch, closing in parallel.
        _ => {
            if rejects_extras(
                object,
                &[
                    "id",
                    "url",
                    "html",
                    "file",
                    "baseUrl",
                    "viewport",
                    "selector",
                    "container",
                    "mode",
                    "maxBytes",
                    "offset",
                    "to",
                    "x",
                    "y",
                    "source",
                    "target",
                    "steps",
                    "page",
                    "kind",
                    "op",
                    "path",
                    "popups",
                    "waitUntil",
                    "delayMs",
                    "values",
                    "modifiers",
                    "dialog",
                    "button",
                    "doubleClick",
                ],
            ) {
                return Err("browser action \"killAll\" closes every live instance and takes no other argument.".to_string());
            }

            let killed = registry.kill_all().await;

            Ok(json!({ "killed": killed }))
        }
    }
}
