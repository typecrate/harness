//! The chromiumoxide implementation of the seams: the launch/connect spine (A), the
//! pooled one-shot sessions (B), the instance handles (C), the CDP `Fetch` gate wiring
//! (D), the actionability wiring (E) and the capture mechanics (F).
//!
//! SPINE RULES, from the TS reference and chromiumoxide's own shape:
//!   * `endpoint` WINS over `executablePath` (TS `playwright.ts:2255-2278`) — "join the
//!     browser this host already owns" is the deliberate posture; `Browser::connect`
//!     auto-resolves an http endpoint to its ws URL (chromiumoxide's own contract).
//!   * the `Handler` MUST be polled continuously or every operation hangs — it runs as a
//!     dedicated tokio task for the browser's whole life; when its stream ends the browser
//!     is gone, and that is the instance's disconnect signal.
//!   * an instance NEVER shares a browser with the pool or another instance (TS
//!     `:2255-2259`): the launcher opens one per instance and the handle closes it.
//!
//! DEVIATIONS FROM THE TS REFERENCE (deliberate, recorded for the parity doc):
//!   * `networkidle` is a best-effort heuristic — the `load` wait plus a Network-domain
//!     quiet window (no in-flight request for 500 ms) — because chromiumoxide has no
//!     Playwright `networkidle` equivalent. `load`/`domcontentloaded` are faithful
//!     (`Page.lifecycleEvent` matched by the navigation's loader id).
//!   * the instance gate attributes requests by URL only: CDP `Fetch.requestPaused`
//!     carries a frameId, but attributing every paused request to a frame costs a CDP
//!     round trip per request; the lexical + realpath grant containment still closes the
//!     disk surface. The frame-attribution refinement (TS `:2496-2549`) is left to a
//!     later wave if a userClick-driven navigation needs it.
//!   * `html` sources wait via chromiumoxide's `Page::set_content` internal navigation
//!     wait rather than an explicit `waitUntil` argument; the observable difference is
//!     settle timing, not the document.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{StreamExt, future::BoxFuture, future::FutureExt};
use serde_json::Value;
use tokio_util::sync::CancellationToken;

use chromiumoxide::browser::{Browser, BrowserConfig};
use chromiumoxide::cdp::browser_protocol::{
    accessibility::{
        AxNode, AxValue, EnableParams as AccessibilityEnableParams, GetFullAxTreeParams,
        GetPartialAxTreeParams,
    },
    browser::{
        BrowserContextId, DownloadProgressState, EventDownloadProgress, EventDownloadWillBegin,
        SetDownloadBehaviorBehavior, SetDownloadBehaviorParams,
    },
    dom::{GetDocumentParams, Node, QuerySelectorAllParams, SetFileInputFilesParams},
    emulation::{MediaFeature, SetDeviceMetricsOverrideParams, SetEmulatedMediaParams},
    fetch::{
        ContinueRequestParams, EnableParams as FetchEnableParams, EventRequestPaused,
        FailRequestParams, RequestPattern, RequestStage,
    },
    input::{
        DispatchKeyEventParams, DispatchKeyEventType, DispatchMouseEventParams,
        DispatchMouseEventType, MouseButton as CdpMouseButton,
    },
    network::{
        EnableParams as NetworkEnableParams, ErrorReason, EventLoadingFailed, EventLoadingFinished,
        EventRequestWillBeSent, LoaderId,
    },
    page::{
        AddScriptToEvaluateOnNewDocumentParams, CaptureScreenshotFormat, CaptureScreenshotParams,
        EnableParams as PageEnableParams, EventFrameNavigated, EventFrameStartedLoading,
        EventFrameStartedNavigating, EventFrameStoppedLoading, EventJavascriptDialogOpening,
        EventLifecycleEvent, EventNavigatedWithinDocument, FrameId, GetNavigationHistoryParams,
        HandleJavaScriptDialogParams, NavigateParams, NavigateToHistoryEntryParams, ReloadParams,
        RemoveScriptToEvaluateOnNewDocumentParams, ScriptIdentifier, Viewport as ClipViewport,
    },
    storage::{
        ClearCookiesParams as StorageClearCookiesParams,
        GetCookiesParams as StorageGetCookiesParams, SetCookiesParams as StorageSetCookiesParams,
    },
    target::{
        CloseTargetParams, CreateTargetParams, EventTargetCreated, EventTargetDestroyed,
        EventTargetInfoChanged, GetTargetsParams, TargetId, TargetInfo,
    },
};
use chromiumoxide::cdp::js_protocol::runtime::{
    EnableParams as RuntimeEnableParams, EventConsoleApiCalled, EventExceptionThrown, RemoteObject,
};
use chromiumoxide::layout::Point;
use chromiumoxide::{Handler, Page};

use super::actionability::{
    ActionabilityFailure, ActionabilityStatus, InteractionFailure, OperationDeadline,
    actionability_focus_script, classify_actionability, poll_actionability_with_deadline,
    selector_status_failure, within_deadline,
};
use super::capture::{
    CaptureScale, CaptureSpec, CaptureSpecKind, Clip, ColorScheme, DISABLE_ANIMATION_CSS,
    ElementCaptureSpec, GEOMETRY_SCRIPT, PageSource, SETTLEMENT_SCRIPT, ViewportSpec, WaitUntil,
    assert_file_source_readable, element_capture_script, element_clip_result, file_source_within,
    file_url_of, inject_base_href,
};
use super::gate::{GateDecision, GateMode, GatePosture, RequestGate};
use super::instances::reshape_interaction;
use super::keyboard::{
    KeyEvent, KeyEventKind, KeyEventPlan, KeySpec, TypeTextSpec, text_event_plan,
};
use super::logs::{BrowserLogReceipt, BrowserObservability, LogKind, redact_request_url};
use super::pages::{
    PageCloseOutcome, PageInfo, PageLookupError, PageRegistry, PopupOpened, PopupPosture,
};
use super::pointer::{
    ClickAtSpec, DragEvent, DragEventKind, DragSpec, HoverSpec, drag_event_plan, hover_event,
};
use super::pool::{CapturePool, Lease, PoolConfig, PooledBrowser, launch_key};
use super::scroll::{
    ScrollReport, ScrollSpec, ScrollState, center_scroll_script, container_metrics_script,
    parse_container_scroll_state, parse_scroll_state, perform_container_scroll_script,
    perform_scroll_script, scroll_destination, scroll_metrics_script,
};
use super::selection::{SelectOptionSpec, select_option_script, selection_error};
use super::snapshot::{
    AxSelectorHint, AxSnapshotNode, SnapshotPage, SnapshotSpec, format_aria_snapshot,
    html_snapshot_script, page_utf8, parse_html_snapshot, parse_text_snapshot,
    text_snapshot_script,
};
use super::state::{
    BrowserStateLoadReceipt, BrowserStateSaveReceipt, BrowserStorageState,
    LOCAL_STORAGE_READ_SCRIPT, StateOrigin, cookies_from_cdp, cookies_to_cdp,
    parse_local_storage_read, read_storage_state, storage_initialization_script,
    storage_origin_for_url, write_storage_state,
};
use super::upload::{FileInputBatchSpec, FileInputSpec, ensure_local_cdp_filesystem};
use super::{
    BrowserEngine, BrowserSession, CapturedImage, DialogPolicy, DialogRecord, DisconnectListener,
    DocumentSize, DownloadAttempt, DownloadAttemptState, EngineError, InstanceHandle,
    InstanceLauncher, KeyModifiers, LaunchSpec, MAX_DIALOG_REPORTS, MAX_POPUP_REPORTS, MouseButton,
    NavigationOptions, NavigationState, OpenRequest, OperationEvents, SettleRequest,
    scroll_offset_result,
};
use crate::config::BrowserOptions;

/// The detail bound every raw browser failure gets (TS `errorDetail`, `playwright.ts:103-104`):
/// collapsed whitespace, 200 characters — the actionable word survives the slice.
fn collapse_detail(detail: &str) -> String {
    detail
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .chars()
        .take(200)
        .collect()
}

/// Map a chromiumoxide failure into the engine sentence, keeping the collapsed detail.
fn cdp_error(context: &str, error: impl std::fmt::Display) -> EngineError {
    EngineError::new(format!(
        "{context} ({})",
        collapse_detail(&error.to_string())
    ))
}

/// Read both scroll components in one main-frame evaluation so a scrolling script cannot
/// make the x/y pair come from different positions. `window.scrollX/scrollY` are CSS-pixel
/// offsets from the document origin; this expression has no scrolling side effect.
const SCROLL_OFFSET_SCRIPT: &str = "(() => ({ x: window.scrollX, y: window.scrollY }))()";

async fn read_scroll_offset(page: &Page, context: &str) -> Result<(f64, f64), EngineError> {
    let result = page
        .evaluate(SCROLL_OFFSET_SCRIPT)
        .await
        .map_err(|error| cdp_error(context, error))?;
    let value = result
        .value()
        .ok_or_else(|| cdp_error(context, "missing scroll offset result"))?;
    let x = value.get("x").and_then(Value::as_f64);
    let y = value.get("y").and_then(Value::as_f64);

    match (x, y) {
        (Some(x), Some(y)) => scroll_offset_result(x, y, context),
        _ => Err(cdp_error(context, "expected numeric scrollX/scrollY")),
    }
}

/// Capture through CDP's explicit clip scaler without mutating device metrics. The page remains at
/// its complete original `ViewportSpec`: Device uses scale 1 (the context DPR is already active),
/// while Css uses `1 / originalDpr`. Raw `CaptureScreenshotParams` is deliberate — chromiumoxide's
/// higher-level `full_page(true)` temporarily replaces metrics with content-sized DPR 1 and only
/// clears them on success, which is unsafe on every error and cancellation path.
async fn capture_scaled_clip(
    page: &Page,
    viewport: ViewportSpec,
    spec: &CaptureSpec,
    capture_beyond_viewport: bool,
    instance: bool,
) -> Result<CapturedImage, EngineError> {
    let clip = match spec.clip {
        Some(clip) => clip,
        None if spec.full_page => {
            let context = if instance {
                "browser could not measure the full-page capture"
            } else {
                "screenshot could not measure the full-page capture"
            };
            let metrics = page
                .layout_metrics()
                .await
                .map_err(|error| cdp_error(context, error))?;
            let size = metrics.css_content_size;
            if !size.width.is_finite()
                || !size.height.is_finite()
                || size.width <= 0.0
                || size.height <= 0.0
            {
                return Err(cdp_error(context, "invalid full-page content geometry"));
            }
            Clip {
                x: 0.0,
                y: 0.0,
                width: size.width,
                height: size.height,
            }
        }
        None => {
            // A viewport clip is page-relative too. Include the current origin so a scrolled
            // viewport capture remains identical to the same explicit region.
            let context = if instance {
                "browser could not read the capture viewport origin"
            } else {
                "screenshot could not read the capture viewport origin"
            };
            let (scroll_x, scroll_y) = read_scroll_offset(page, context).await?;
            Clip {
                x: scroll_x,
                y: scroll_y,
                width: f64::from(viewport.width),
                height: f64::from(viewport.height),
            }
        }
    };

    let clip_scale = match spec.scale {
        CaptureScale::Device => 1.0,
        CaptureScale::Css => 1.0 / viewport.device_scale_factor,
    };
    let mut builder = CaptureScreenshotParams::builder()
        .format(match spec.kind {
            CaptureSpecKind::Png => CaptureScreenshotFormat::Png,
            CaptureSpecKind::Jpeg => CaptureScreenshotFormat::Jpeg,
        })
        .from_surface(true)
        .capture_beyond_viewport(capture_beyond_viewport)
        .clip(
            ClipViewport::builder()
                .x(clip.x)
                .y(clip.y)
                .width(clip.width)
                .height(clip.height)
                .scale(clip_scale)
                .build()
                .map_err(|error| {
                    cdp_error(
                        if instance {
                            "browser could not build the clip"
                        } else {
                            "screenshot could not build the clip"
                        },
                        error,
                    )
                })?,
        );
    if let Some(quality) = spec.quality.filter(|_| spec.kind == CaptureSpecKind::Jpeg) {
        builder = builder.quality(i64::from(quality));
    }

    let capture_context = if instance {
        "browser could not capture the instance page"
    } else {
        "screenshot could not capture the page"
    };
    let data = page
        .screenshot(builder.build())
        .await
        .map_err(|error| cdp_error(capture_context, error))?;

    Ok(CapturedImage {
        data,
        mime: match spec.kind {
            CaptureSpecKind::Png => "image/png",
            CaptureSpecKind::Jpeg => "image/jpeg",
        },
    })
}

/// Encode one already measured element clip beyond the viewport. No temporary DPR override exists
/// to restore: success, clip/screenshot errors, timeout, and caller drop all leave metrics intact.
async fn capture_element_clip(
    page: &Page,
    viewport: ViewportSpec,
    spec: &ElementCaptureSpec,
    clip: Clip,
    instance: bool,
) -> Result<CapturedImage, EngineError> {
    capture_scaled_clip(
        page,
        viewport,
        &CaptureSpec {
            kind: spec.kind,
            scale: spec.scale,
            quality: spec.quality,
            clip: Some(clip),
            full_page: false,
        },
        true,
        instance,
    )
    .await
}

// ---------------------------------------------------------------------------
// S1/S2 pure-script CDP adapters (shared by pooled sessions and instance handles)
// ---------------------------------------------------------------------------

fn interaction_cdp(context: &str, error: impl std::fmt::Display) -> InteractionFailure {
    InteractionFailure::Other(cdp_error(context, error))
}

async fn evaluate_interaction(
    page: &Page,
    script: String,
    context: &str,
) -> Result<Value, InteractionFailure> {
    page.evaluate(script)
        .await
        .map(|result| result.value().cloned().unwrap_or(Value::Null))
        .map_err(|error| interaction_cdp(context, error))
}

fn find_dom_node<'a>(
    node: &'a Node,
    id: chromiumoxide::cdp::browser_protocol::dom::NodeId,
) -> Option<&'a Node> {
    if node.node_id == id {
        return Some(node);
    }
    for child in node.children.iter().flatten() {
        if let Some(found) = find_dom_node(child, id) {
            return Some(found);
        }
    }
    if let Some(document) = node.content_document.as_deref()
        && let Some(found) = find_dom_node(document, id)
    {
        return Some(found);
    }
    for root in node.shadow_roots.iter().flatten() {
        if let Some(found) = find_dom_node(root, id) {
            return Some(found);
        }
    }
    if let Some(template) = node.template_content.as_deref()
        && let Some(found) = find_dom_node(template, id)
    {
        return Some(found);
    }
    None
}

/// Resolve the same strict `>>` grammar through CDP DOM node ids, including pierced iframe
/// documents. This gives ARIA and file attachment the same frame addressing without temporary
/// attributes or JavaScript-only element handles.
async fn resolve_dom_node(
    page: &Page,
    root: &Node,
    selector: &str,
) -> Result<Node, InteractionFailure> {
    let segments = super::actionability::frame_selector_segments(selector);
    let mut document = root;

    for (index, segment) in segments.iter().enumerate() {
        let response = page
            .execute(QuerySelectorAllParams::new(
                document.node_id,
                segment.clone(),
            ))
            .await
            .map_err(|error| {
                interaction_cdp("browser could not query the snapshot selector", error)
            })?;
        match response.result.node_ids.len() {
            0 => {
                return Err(InteractionFailure::Other(EngineError::new(format!(
                    "browser observation {segment:?} did not match an element."
                ))));
            }
            1 => {}
            count => {
                return Err(InteractionFailure::Multiple { count: Some(count) });
            }
        }

        let id = response.result.node_ids[0];
        let matched = find_dom_node(root, id).ok_or_else(|| {
            InteractionFailure::Other(EngineError::new(
                "browser DOM resolver lost a queried element.",
            ))
        })?;
        if index + 1 == segments.len() {
            return Ok(matched.clone());
        }
        document = matched.content_document.as_deref().ok_or_else(|| {
            InteractionFailure::Other(EngineError::new(format!(
                "browser selector frame {segment:?} has no readable content document."
            )))
        })?;
    }

    Err(InteractionFailure::Other(EngineError::new(
        "browser observation selector was empty.",
    )))
}

fn collect_selector_hints(node: &Node, hints: &mut HashMap<i64, AxSelectorHint>) {
    let attributes = node.attributes.as_deref().unwrap_or(&[]);
    let mut id = None;
    let mut name = None;
    for pair in attributes.chunks_exact(2) {
        match pair[0].as_str() {
            "id" => id = Some(pair[1].clone()),
            "name" => name = Some(pair[1].clone()),
            _ => {}
        }
    }
    if id.is_some() || name.is_some() {
        hints.insert(*node.backend_node_id.inner(), AxSelectorHint { id, name });
    }

    for child in node.children.iter().flatten() {
        collect_selector_hints(child, hints);
    }
    if let Some(document) = node.content_document.as_deref() {
        collect_selector_hints(document, hints);
    }
    for root in node.shadow_roots.iter().flatten() {
        collect_selector_hints(root, hints);
    }
    if let Some(template) = node.template_content.as_deref() {
        collect_selector_hints(template, hints);
    }
}

fn ax_scalar(value: Option<AxValue>) -> Option<Value> {
    value.and_then(|value| value.value)
}

fn ax_role(value: Option<AxValue>) -> Option<String> {
    ax_scalar(value).and_then(|value| match value {
        Value::String(role) => Some(role),
        _ => None,
    })
}

fn ax_name(value: Option<AxValue>) -> Option<String> {
    ax_scalar(value).and_then(|value| match value {
        Value::String(name) => Some(name),
        Value::Null => None,
        other => Some(other.to_string()),
    })
}

fn own_ax_node(node: AxNode) -> AxSnapshotNode {
    AxSnapshotNode {
        id: node.node_id.inner().clone(),
        parent_id: node.parent_id.map(|id| id.inner().clone()),
        child_ids: node
            .child_ids
            .unwrap_or_default()
            .into_iter()
            .map(|id| id.inner().clone())
            .collect(),
        backend_node_id: node.backend_dom_node_id.map(|id| *id.inner()),
        ignored: node.ignored,
        role: ax_role(node.role),
        name: ax_name(node.name),
        value: ax_scalar(node.value),
        properties: node
            .properties
            .unwrap_or_default()
            .into_iter()
            .map(|property| {
                (
                    property.name.as_ref().to_string(),
                    property.value.value.unwrap_or(Value::Null),
                )
            })
            .collect(),
    }
}

async fn aria_snapshot(page: &Page, selector: Option<&str>) -> Result<String, InteractionFailure> {
    page.execute(AccessibilityEnableParams::default())
        .await
        .map_err(|error| {
            interaction_cdp("browser could not enable accessibility observation", error)
        })?;

    let document = page
        .execute(GetDocumentParams::builder().depth(-1).pierce(true).build())
        .await
        .map_err(|error| interaction_cdp("browser could not read the observation DOM", error))?
        .result
        .root;
    let mut hints = HashMap::new();
    collect_selector_hints(&document, &mut hints);

    let (nodes, root_id) = if let Some(selector) = selector {
        let selected = resolve_dom_node(page, &document, selector).await?;
        let response = page
            .execute(
                GetPartialAxTreeParams::builder()
                    .node_id(selected.node_id)
                    .fetch_relatives(true)
                    .build(),
            )
            .await
            .map_err(|error| {
                interaction_cdp("browser could not read the selected ARIA tree", error)
            })?;
        let root = response
            .result
            .nodes
            .iter()
            .find(|node| node.backend_dom_node_id == Some(selected.backend_node_id))
            .or_else(|| (response.result.nodes.len() == 1).then(|| &response.result.nodes[0]))
            .ok_or_else(|| {
                InteractionFailure::Other(EngineError::new(
                    "browser ARIA snapshot did not return the selected node.",
                ))
            })?;
        let root_id = root.node_id.inner().clone();
        (response.result.nodes, Some(root_id))
    } else {
        let response = page
            .execute(GetFullAxTreeParams::default())
            .await
            .map_err(|error| interaction_cdp("browser could not read the ARIA tree", error))?;
        (response.result.nodes, None)
    };

    let nodes: Vec<AxSnapshotNode> = nodes.into_iter().map(own_ax_node).collect();
    format_aria_snapshot(&nodes, root_id.as_deref(), &hints).map_err(InteractionFailure::Other)
}

async fn snapshot_inner(page: &Page, spec: &SnapshotSpec) -> Result<String, InteractionFailure> {
    spec.validate().map_err(InteractionFailure::Other)?;
    match spec.mode {
        super::SnapshotMode::Text => {
            let value = evaluate_interaction(
                page,
                text_snapshot_script(spec.selector.as_deref()),
                "browser could not observe page text",
            )
            .await?;
            parse_text_snapshot(&value, spec.selector.as_deref())
        }
        super::SnapshotMode::Aria => aria_snapshot(page, spec.selector.as_deref()).await,
        super::SnapshotMode::Html => {
            let value = evaluate_interaction(
                page,
                html_snapshot_script(spec.selector.as_deref()),
                "browser could not serialize page HTML",
            )
            .await?;
            parse_html_snapshot(&value, spec.selector.as_deref())
        }
    }
}

async fn snapshot_result(
    page: &Page,
    spec: &SnapshotSpec,
    timeout_ms: u64,
) -> Result<SnapshotPage, InteractionFailure> {
    let content = tokio::time::timeout(
        Duration::from_millis(timeout_ms),
        snapshot_inner(page, spec),
    )
    .await
    .map_err(|_| {
        InteractionFailure::Other(EngineError::new(format!(
            "browser snapshot timed out after {timeout_ms} ms."
        )))
    })??;
    page_utf8(&content, spec.max_bytes, spec.offset).map_err(InteractionFailure::Other)
}

fn session_failure(tool: &str, selector: Option<&str>, failure: InteractionFailure) -> EngineError {
    reshape_interaction(
        tool,
        selector.unwrap_or(""),
        "the capture session",
        failure,
        format!("{tool} failed"),
    )
}

/// Poll only selector resolution and element geometry. Unlike click actionability this never
/// scrolls an offscreen target/frame into view and never requires a covered centre to be hittable.
async fn read_container_state(
    page: &Page,
    selector: &str,
    deadline: OperationDeadline,
) -> Result<ScrollState, InteractionFailure> {
    let mut absent = false;
    let mut ever_matched = false;
    let mut last: Option<Box<str>> = None;

    loop {
        if deadline.is_expired() {
            break;
        }
        let remaining = deadline.remaining();
        let evaluated = tokio::time::timeout(remaining, async {
            page.evaluate(container_metrics_script(selector))
                .await
                .map(|result| result.value().cloned().unwrap_or(Value::Null))
                .map_err(|error| error.to_string())
        })
        .await;
        if deadline.is_expired() {
            break;
        }

        if let Ok(Ok(value)) = evaluated {
            match classify_actionability(&value) {
                ActionabilityStatus::Ready { .. } => {
                    return parse_container_scroll_state(&value, selector)
                        .map_err(InteractionFailure::Other);
                }
                ActionabilityStatus::Multiple { count } => {
                    return Err(InteractionFailure::Multiple { count });
                }
                ActionabilityStatus::Absent => {
                    absent = !ever_matched;
                }
                ActionabilityStatus::Waiting { reason } => {
                    ever_matched = true;
                    absent = false;
                    if reason == super::actionability::CROSS_ORIGIN_FRAME_REASON {
                        return Err(super::actionability::cross_origin_interaction_failure(
                            &value,
                        ));
                    }
                    last = Some(reason.into_boxed_str());
                }
            }
        }

        if deadline.is_expired() {
            break;
        }
        tokio::time::sleep(deadline.remaining().min(Duration::from_millis(100))).await;
    }

    Err(InteractionFailure::from(
        deadline.actionability_timeout(last, absent),
    ))
}

async fn scroll_container_inner(
    page: &Page,
    spec: &ScrollSpec,
    selector: &str,
    timeout_ms: u64,
) -> Result<ScrollReport, InteractionFailure> {
    let deadline = OperationDeadline::new(timeout_ms);
    let before = read_container_state(page, selector, deadline).await?;
    let (x, y) = scroll_destination(spec, before).map_err(InteractionFailure::Other)?;

    let performed = evaluate_interaction(
        page,
        perform_container_scroll_script(selector, x, y),
        "browser could not scroll the container",
    )
    .await?;
    if let Some(failure) = selector_status_failure(&performed, Some(selector), "browser scroll") {
        return Err(failure);
    }

    // Read the element AGAIN after scrolling: clamping and RTL/rounding are browser decisions, so
    // the receipt must contain actual offsets rather than the requested destination.
    let after = read_container_state(page, selector, deadline).await?;
    let document = page
        .evaluate(scroll_metrics_script())
        .await
        .map(|result| result.value().cloned().unwrap_or(Value::Null))
        .map_err(|error| {
            interaction_cdp(
                "browser could not read post-container document geometry",
                error,
            )
        })?;
    let document = parse_scroll_state(&document).map_err(InteractionFailure::Other)?;
    let mut report = document.report();
    report.container = Some(after.container_report(selector));
    Ok(report)
}

async fn scroll_inner(
    page: &Page,
    spec: &ScrollSpec,
    timeout_ms: u64,
) -> Result<ScrollReport, InteractionFailure> {
    spec.validate().map_err(InteractionFailure::Other)?;

    // Container scrolling bypasses document centring entirely. The shared resolver preserves
    // strict-mode and same-origin-frame failures; only the element's own offsets are mutated.
    if let Some(container) = spec.container.as_deref() {
        return scroll_container_inner(page, spec, container, timeout_ms).await;
    }

    // D1 owns selector waiting/scrolling. A second explicit centre makes smooth-scroll pages
    // deterministic before the destination is calculated from live geometry.
    if let Some(selector) = spec.selector.as_deref() {
        wait_actionable(page, selector, timeout_ms)
            .await
            .map_err(InteractionFailure::from)?;
        let centred = evaluate_interaction(
            page,
            center_scroll_script(selector),
            "browser could not centre the scroll selector",
        )
        .await?;
        if let Some(failure) =
            selector_status_failure(&centred, spec.selector.as_deref(), "browser scroll")
        {
            return Err(failure);
        }
    }

    let before = page
        .evaluate(scroll_metrics_script())
        .await
        .map(|result| result.value().cloned().unwrap_or(Value::Null))
        .map_err(|error| interaction_cdp("browser could not read pre-scroll geometry", error))?;
    let before = parse_scroll_state(&before).map_err(InteractionFailure::Other)?;
    let (x, y) = scroll_destination(spec, before).map_err(InteractionFailure::Other)?;

    page.evaluate(perform_scroll_script(x, y))
        .await
        .map_err(|error| interaction_cdp("browser could not scroll the document", error))?;
    let after = page
        .evaluate(scroll_metrics_script())
        .await
        .map(|result| result.value().cloned().unwrap_or(Value::Null))
        .map_err(|error| interaction_cdp("browser could not read post-scroll geometry", error))?;
    let after = parse_scroll_state(&after).map_err(InteractionFailure::Other)?;
    Ok(after.report())
}

async fn scroll_result(
    page: &Page,
    spec: &ScrollSpec,
    timeout_ms: u64,
) -> Result<ScrollReport, InteractionFailure> {
    tokio::time::timeout(
        Duration::from_millis(timeout_ms),
        scroll_inner(page, spec, timeout_ms),
    )
    .await
    .map_err(|_| {
        InteractionFailure::Other(EngineError::new(format!(
            "browser scroll timed out after {timeout_ms} ms."
        )))
    })?
}

// ---------------------------------------------------------------------------
// The spine: one Chromium, launched or connected, with its Handler polled
// ---------------------------------------------------------------------------

/// One Chromium: the `Browser` handle plus its Handler task. Pooled browsers and instance
/// browsers are the same type; only the OWNER differs (pool lease vs instance handle).
pub struct ChromiumBrowser {
    inner: tokio::sync::Mutex<Browser>,
    handler: Mutex<Option<tokio::task::JoinHandle<()>>>,
    /// The disconnect signal: the registry's listener slot, fired when the Handler stream
    /// ends (the browser died by itself — TS `on('disconnected')`).
    disconnect: Arc<Mutex<Option<DisconnectListener>>>,
}

impl ChromiumBrowser {
    fn new(
        browser: Browser,
        handler: Handler,
        disconnect: Arc<Mutex<Option<DisconnectListener>>>,
    ) -> Self {
        // THE HANDLER MUST BE POLLED CONTINUOUSLY: every CDP response and event flows
        // through it, and an unpolled Handler hangs every operation. When its stream ends
        // the browser is gone — fire the disconnect listener, if one is installed.
        let disconnect_for_task = Arc::clone(&disconnect);

        let handle = tokio::spawn(async move {
            let mut handler = handler;

            while handler.next().await.is_some() {}

            if let Ok(listener) = disconnect_for_task.lock()
                && let Some(listener) = listener.clone()
            {
                listener();
            }
        });

        Self {
            inner: tokio::sync::Mutex::new(browser),
            handler: Mutex::new(Some(handle)),
            disconnect,
        }
    }

    /// Run one operation against the locked `Browser`.
    pub async fn with_browser<R>(
        &self,
        operation: impl FnOnce(&mut Browser) -> BoxFuture<'_, R>,
    ) -> R {
        let mut guard = self.inner.lock().await;

        operation(&mut guard).await
    }
}

impl PooledBrowser for ChromiumBrowser {
    fn close_quiet(self: Arc<Self>) -> BoxFuture<'static, ()> {
        async move {
            // Page/context teardown is the SESSION's job (context disposal); here the
            // browser itself closes and its Handler task is aborted with it.
            let mut browser = self.inner.lock().await;
            let _ = browser.close().await;

            if let Ok(mut handler) = self.handler.lock()
                && let Some(handle) = handler.take()
            {
                handle.abort();
            }
        }
        .boxed()
    }
}

/// Launch-or-connect per the deployment posture (endpoint wins), with the Handler task spawned.
/// Every anonymous context created from this browser denies downloads before its first target.
async fn launch_chromium(options: &BrowserOptions) -> Result<Arc<ChromiumBrowser>, EngineError> {
    let disconnect = Arc::new(Mutex::new(None));

    let (browser, handler) = if let Some(endpoint) = options.endpoint.as_deref() {
        // `Browser::connect` auto-resolves an http endpoint through `/json/version`.
        Browser::connect(endpoint).await.map_err(|error| {
            cdp_error(
                &format!("screenshot could not connect to the Chromium at \"{endpoint}\""),
                error,
            )
        })?
    } else {
        let mut builder = BrowserConfig::builder();

        if let Some(executable) = options.executable.as_deref() {
            builder = builder.chrome_executable(executable);
        }

        if !options.headless {
            builder = builder.with_head();
        }

        if options.no_sandbox {
            // Containers may opt in (spec §5); the shared-memory flag comes with it.
            builder = builder.no_sandbox().arg("--disable-dev-shm-usage");
        }

        let config = builder
            .arg("--hide-scrollbars")
            .arg("--mute-audio")
            // File iframes otherwise receive opaque origins even when their granted directory is
            // shared. This file-only posture keeps `>>` frame resolution usable without globally
            // disabling web security; RequestGate still refuses every file subresource/navigation
            // outside the active source directory before Chromium can load it. Connected endpoints
            // retain their own launch flags and filesystem/origin posture.
            // chromiumoxide prefixes custom Arg keys with `--`; passing the leading dashes here
            // would produce a fourth-dash spelling that Chromium ignores.
            .arg("allow-file-access-from-files")
            .arg("--disable-background-networking")
            .build()
            .map_err(|error| {
                cdp_error(
                    "screenshot could not build the browser configuration",
                    error,
                )
            })?;

        Browser::launch(config)
            .await
            .map_err(|error| {
                cdp_error(
                    "screenshot needs a Chromium build: install one or set HARNESS_BROWSER_EXECUTABLE / HARNESS_BROWSER_ENDPOINT",
                    error,
                )
            })?
    };

    let chromium = Arc::new(ChromiumBrowser::new(
        browser,
        handler,
        Arc::clone(&disconnect),
    ));

    // Download behavior is configured on each anonymous context below. A browser-level default
    // cannot cover contexts created later and its result must not be silently discarded.
    Ok(chromium)
}

/// Bound the complete launch/connect operation. `Browser::connect` does not apply the
/// launch timeout used by `Browser::launch`: an HTTP endpoint can accept a connection and
/// then never answer `/json/version`, and a WebSocket endpoint can stall during the
/// handshake. The launch timeout must therefore wrap this future, not only the later page
/// opening work.
async fn launch_chromium_with_timeout(
    options: &BrowserOptions,
    timeout_ms: u64,
) -> Result<Arc<ChromiumBrowser>, EngineError> {
    tokio::time::timeout(Duration::from_millis(timeout_ms), launch_chromium(options))
        .await
        .map_err(|_| {
            EngineError::new(format!(
                "screenshot could not render the page within {timeout_ms} ms."
            ))
        })?
}

/// Adopt the pre-existing targets of a CONNECTED browser (chromiumoxide tracks only
/// post-connect targets otherwise).
pub async fn adopt_existing_targets(browser: &Arc<ChromiumBrowser>) -> Result<(), EngineError> {
    browser
        .with_browser(|browser| {
            async move {
                browser
                    .fetch_targets()
                    .await
                    .map(|_| ())
                    .map_err(|error| cdp_error("browser could not adopt existing targets", error))
            }
            .boxed()
        })
        .await
}

// ---------------------------------------------------------------------------
// The gate wiring: CDP Fetch interception over the ported predicate gate
// ---------------------------------------------------------------------------

/// The first refusal a gate recorded during one operation (TS `blockedReason`).
type BlockedSlot = Arc<Mutex<Option<String>>>;

/// The gate slot: swappable per source scope on an instance, constant on a pool session.
type GateSlot = Arc<Mutex<Arc<RequestGate>>>;

/// Per-operation dialog/popup/download news shared by page pumps belonging to one page or session.
type EventSlot = Arc<Mutex<OperationEvents>>;
/// One-call dialog policy. `begin_op` resets this to `Dismiss` so a forgotten opt-in
/// cannot leak into the next operation.
type DialogPolicySlot = Arc<Mutex<DialogPolicy>>;

/// Lifecycle data is kept private because loader ids are CDP implementation details; the
/// public snapshot exposed to the registry contains only URL/pending/commit state.
#[derive(Default)]
struct NavigationStateData {
    state: NavigationState,
    loader_id: Option<LoaderId>,
}

type NavigationSlot = Arc<Mutex<NavigationStateData>>;

const EVENT_PUMP_SETTLE: Duration = Duration::from_millis(75);
const POPUP_CLOSE_DELAY: Duration = Duration::from_millis(50);
const NAVIGATION_POLL: Duration = Duration::from_millis(10);
const NETWORK_IDLE_QUIET: Duration = Duration::from_millis(500);

/// Request identity and latest relevant Network activity for one navigation's networkidle wait.
/// Request ids, rather than a bare counter, prevent unrelated completion events from decrementing
/// another request's in-flight slot.
#[derive(Default)]
struct NetworkActivity {
    requests: HashSet<String>,
    last_activity: Option<tokio::time::Instant>,
}

/// Owns one navigation's network pump for its entire lifetime. Dropping the navigation future
/// cancels and aborts every pump task; the normal completion path additionally joins them with a
/// bounded timeout, so no detached pump can outlive caller cancellation.
struct NavigationPumpGuard {
    cancel: CancellationToken,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl NavigationPumpGuard {
    fn new(cancel: CancellationToken, tasks: Vec<tokio::task::JoinHandle<()>>) -> Self {
        Self { cancel, tasks }
    }

    async fn finish(mut self) {
        self.cancel.cancel();
        for task in &mut self.tasks {
            task.abort();
        }
        let join = async {
            for task in &mut self.tasks {
                let _ = (&mut *task).await;
            }
        };
        let _ = tokio::time::timeout(Duration::from_secs(1), join).await;
    }
}

impl Drop for NavigationPumpGuard {
    fn drop(&mut self) {
        self.cancel.cancel();
        for task in &mut self.tasks {
            task.abort();
        }
    }
}

/// Lifecycle-owned child tasks keyed by their exact target/creation identity. Completed tasks
/// remove themselves, while `finish` aborts and joins every outstanding child with a bound.
#[derive(Default)]
struct OwnedTaskRegistry {
    tasks: Mutex<HashMap<String, tokio::task::JoinHandle<()>>>,
}

struct RemoveTaskOnDrop {
    registry: Arc<OwnedTaskRegistry>,
    key: String,
}

impl Drop for RemoveTaskOnDrop {
    fn drop(&mut self) {
        if let Ok(mut tasks) = self.registry.tasks.lock() {
            tasks.remove(&self.key);
        }
    }
}

impl OwnedTaskRegistry {
    fn spawn(
        self: &Arc<Self>,
        key: impl Into<String>,
        future: impl std::future::Future<Output = ()> + Send + 'static,
    ) {
        let key = key.into();
        if let Ok(mut tasks) = self.tasks.lock() {
            tasks.retain(|_, task| !task.is_finished());
            if tasks.contains_key(&key) {
                return;
            }
        }

        // The start barrier makes insertion happen before the child can remove itself. The removal
        // guard also covers panic and abort, so completed work cannot accumulate in the registry.
        let (start_tx, start_rx) = tokio::sync::oneshot::channel();
        let registry = Arc::clone(self);
        let task_key = key.clone();
        let handle = tokio::spawn(async move {
            let _remove = RemoveTaskOnDrop {
                registry: Arc::clone(&registry),
                key: task_key,
            };
            let _ = start_rx.await;
            future.await;
        });
        if let Ok(mut tasks) = self.tasks.lock() {
            tasks.insert(key, handle);
        }
        let _ = start_tx.send(());
    }

    fn abort_all(&self) {
        if let Ok(mut tasks) = self.tasks.lock() {
            for (_, task) in tasks.drain() {
                task.abort();
            }
        }
    }

    async fn finish(&self) {
        let tasks = self
            .tasks
            .lock()
            .map(|mut tasks| tasks.drain().map(|(_, task)| task).collect::<Vec<_>>())
            .unwrap_or_default();
        for task in &tasks {
            task.abort();
        }
        let join = async {
            for task in tasks {
                let _ = task.await;
            }
        };
        let _ = tokio::time::timeout(Duration::from_secs(1), join).await;
    }
}

impl Drop for OwnedTaskRegistry {
    fn drop(&mut self) {
        self.abort_all();
    }
}

/// Abort popup children when their manager is cancelled, including manager-task abort during
/// instance teardown. Normal manager completion additionally joins them through `finish`.
struct PopupChildrenGuard(Arc<OwnedTaskRegistry>);

impl Drop for PopupChildrenGuard {
    fn drop(&mut self) {
        self.0.abort_all();
    }
}

impl NetworkActivity {
    fn request_started(&mut self, request_id: String) {
        self.requests.insert(request_id);
        self.last_activity = Some(tokio::time::Instant::now());
    }

    fn request_finished(&mut self, request_id: &str) {
        if self.requests.remove(request_id) {
            self.last_activity = Some(tokio::time::Instant::now());
        }
    }

    /// The beginning of the current continuous quiet interval. Load completion is a lower bound so
    /// even a page with zero requests at `load` must remain quiet for the full 500 ms afterwards.
    fn quiet_since(&self, load_completed: tokio::time::Instant) -> Option<tokio::time::Instant> {
        if !self.requests.is_empty() {
            return None;
        }
        Some(
            self.last_activity
                .unwrap_or(load_completed)
                .max(load_completed),
        )
    }
}

/// The shared abortable fixed-delay primitive used by capture settlement and navigation options.
/// Zero returns immediately; cancellation never falls through to a successful delayed receipt.
async fn delay_elapsed(cancel: &CancellationToken, delay_ms: u64) -> bool {
    if delay_ms == 0 {
        return true;
    }
    tokio::select! {
        biased;
        _ = cancel.cancelled() => false,
        _ = tokio::time::sleep(Duration::from_millis(delay_ms)) => true,
    }
}

/// Reset an HTML target-swap marker on every exit path, including a failed fresh-page
/// creation. Retained for the screenshot-side swap owned by C2; instance popups now use exact
/// target ids instead of this global Boolean.
#[allow(dead_code)]
struct InternalPageSwapGuard(Arc<AtomicBool>);

#[allow(dead_code)]
impl InternalPageSwapGuard {
    fn new(slot: Arc<AtomicBool>) -> Self {
        slot.store(true, Ordering::Release);
        Self(slot)
    }
}

impl Drop for InternalPageSwapGuard {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

fn record_dialog(slot: &EventSlot, record: DialogRecord, accepted: bool) {
    if let Ok(mut events) = slot.lock() {
        // The bound applies to the whole per-operation receipt, not separately to each
        // answer bucket: 16 dismissed plus 16 accepted would still be an unbounded shape.
        let total = events.dialog_dismissed.len() + events.dialog_accepted.len();
        if total >= MAX_DIALOG_REPORTS {
            return;
        }
        let reports = if accepted {
            &mut events.dialog_accepted
        } else {
            &mut events.dialog_dismissed
        };
        reports.push(record);
    }
}

fn record_popup(slot: &EventSlot, url: String) {
    if url.is_empty() {
        return;
    }
    if let Ok(mut events) = slot.lock()
        && events.popup_closed.len() < MAX_POPUP_REPORTS
    {
        events.popup_closed.push(url);
    }
}

fn cdp_byte_count(value: f64) -> Option<u64> {
    (value.is_finite() && value >= 0.0 && value <= u64::MAX as f64).then_some(value as u64)
}

/// Record one begin only for this page's operation slot. Duplicate begin/progress deliveries are
/// idempotent by the global CDP GUID, and the 16-attempt bound matches the other event receipts.
fn record_download_begin(slot: &EventSlot, event: &EventDownloadWillBegin) {
    let attempt = DownloadAttempt::new(event.guid.clone(), &event.url, &event.suggested_filename);
    if let Ok(mut events) = slot.lock() {
        events.record_download_attempt(attempt);
    }
}

/// Progress can arrive only for a begin already attributed to this page. Other pages' GUIDs are
/// ignored, which also makes late progress harmless after `begin_op` clears the previous window.
fn record_download_progress(slot: &EventSlot, event: &EventDownloadProgress) {
    let state = match &event.state {
        DownloadProgressState::InProgress => DownloadAttemptState::InProgress,
        DownloadProgressState::Completed => DownloadAttemptState::Completed,
        DownloadProgressState::Canceled => DownloadAttemptState::Cancelled,
    };
    let received = cdp_byte_count(event.received_bytes);
    let total = cdp_byte_count(event.total_bytes);
    if let Ok(mut events) = slot.lock()
        && let Some(attempt) = events
            .download_attempts
            .iter_mut()
            .find(|attempt| attempt.guid == event.guid)
    {
        attempt.apply_progress(state, received, total);
    }
}

/// Observe browser-level download events without a new global router. Every page owns a filtered
/// listener pair: the main frame matches directly, while iframe downloads are accepted only when
/// chromiumoxide's existing `Page::frames()` roster contains the event's frame id. GUID progress
/// then updates only the attempt created by this page. A missing frame/listener disables only this
/// optional observation; strict per-context `Deny` enforcement is already complete.
async fn install_download_observer(
    browser: Arc<ChromiumBrowser>,
    page: Page,
    cancel: CancellationToken,
    event_slot: EventSlot,
) -> Option<tokio::task::JoinHandle<()>> {
    let main_frame = tokio::time::timeout(Duration::from_secs(1), page.mainframe())
        .await
        .ok()
        .and_then(|result| result.ok())
        .flatten()?;
    let mut begins = browser
        .with_browser(|browser| {
            async move {
                browser
                    .event_listener::<EventDownloadWillBegin>()
                    .await
                    .map_err(|error| cdp_error("browser could not listen for downloads", error))
            }
            .boxed()
        })
        .await
        .ok()?;
    let mut progress = browser
        .with_browser(|browser| {
            async move {
                browser
                    .event_listener::<EventDownloadProgress>()
                    .await
                    .map_err(|error| {
                        cdp_error("browser could not listen for download progress", error)
                    })
            }
            .boxed()
        })
        .await
        .ok()?;

    Some(tokio::spawn(async move {
        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => break,
                event = begins.next() => {
                    let Some(event) = event else { break };
                    let owned = if event.frame_id == main_frame {
                        true
                    } else {
                        page.frames()
                            .await
                            .map(|frames| frames.contains(&event.frame_id))
                            .unwrap_or(false)
                    };
                    if owned {
                        record_download_begin(&event_slot, &event);
                    }
                }
                event = progress.next() => {
                    let Some(event) = event else { break };
                    record_download_progress(&event_slot, &event);
                }
            }
        }
    }))
}

fn navigation_started(slot: &NavigationSlot, url: String, loader_id: LoaderId) {
    if let Ok(mut current) = slot.lock() {
        current.state.pending = true;
        current.state.committed = false;
        current.state.url = Some(url);
        current.loader_id = Some(loader_id);
    }
}

fn navigation_loading(slot: &NavigationSlot) {
    if let Ok(mut current) = slot.lock() {
        current.state.pending = true;
        // `frameStartedLoading` can arrive AFTER `frameNavigated`. Clearing `committed`
        // there would make a loaded document look mid-unload again.
    }
}

fn navigation_committed(slot: &NavigationSlot, url: String, loader_id: LoaderId) {
    if let Ok(mut current) = slot.lock() {
        // Commit is not load completion: keep `pending` true until the matching load or
        // frame-stopped event so an empty mid-unload title is never reported as final.
        current.state.pending = true;
        current.state.committed = true;
        current.state.url = Some(url);
        current.loader_id = Some(loader_id);
    }
}

fn navigation_finished(slot: &NavigationSlot) {
    if let Ok(mut current) = slot.lock()
        && current.state.committed
    {
        // A frame-stopped event without a commit can belong to the OLD document. Only a
        // committed navigation may be completed by that event; lifecycle `load` below has
        // a loader id and can finish a navigation whose commit event was missed.
        current.state.pending = false;
    }
}

fn navigation_load_finished(slot: &NavigationSlot, loader_id: &LoaderId) {
    if let Ok(mut current) = slot.lock()
        && current.state.pending
        && current
            .loader_id
            .as_ref()
            .map(|loader| loader == loader_id)
            .unwrap_or(true)
    {
        current.state.pending = false;
        current.state.committed = true;
    }
}

fn navigation_explicitly_finished(slot: &NavigationSlot, url: String) {
    if let Ok(mut current) = slot.lock() {
        // `navigate_and_wait` already observed the requested load lifecycle. Use that
        // authoritative result if the independent event pump has not caught up yet.
        current.state.pending = false;
        current.state.committed = true;
        current.state.url = Some(url);
    }
}

fn navigation_same_document(slot: &NavigationSlot, url: String) {
    if let Ok(mut current) = slot.lock() {
        current.state.pending = false;
        current.state.committed = true;
        current.state.url = Some(url);
    }
}

fn navigation_snapshot(slot: &NavigationSlot) -> NavigationState {
    slot.lock()
        .map(|current| current.state.clone())
        .unwrap_or_default()
}

fn reset_navigation(slot: &NavigationSlot) {
    if let Ok(mut current) = slot.lock() {
        *current = NavigationStateData::default();
    }
}

fn record_blocked(slot: &BlockedSlot, reason: &str) {
    if let Ok(mut current) = slot.lock()
        && current.is_none()
    {
        *current = Some(reason.to_string());
    }
}

/// Enable `Fetch` on one page and pump `requestPaused` through the gate slot until the
/// cancel token fires. Returns the pump task handle (the caller aborts it on close).
async fn install_gate(
    page: &Page,
    gate: GateSlot,
    blocked: BlockedSlot,
    cancel: CancellationToken,
) -> Result<tokio::task::JoinHandle<()>, EngineError> {
    let pattern = RequestPattern::builder()
        .url_pattern("*")
        .request_stage(RequestStage::Request)
        .build();

    page.execute(FetchEnableParams::builder().patterns(vec![pattern]).build())
        .await
        .map_err(|error| cdp_error("browser could not enable request interception", error))?;

    let mut events = page
        .event_listener::<EventRequestPaused>()
        .await
        .map_err(|error| cdp_error("browser could not listen for paused requests", error))?;

    let page = page.clone();

    Ok(tokio::spawn(async move {
        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => break,
                event = events.next() => {
                    let Some(event) = event else { break };

                    let gate = gate.lock().map(|gate| Arc::clone(&gate)).ok();
                    let Some(gate) = gate else { break };

                    match gate.decide(&event.request.url).await {
                        GateDecision::Continue => {
                            let _ = page.execute(ContinueRequestParams::new(event.request_id.clone())).await;
                        }
                        GateDecision::Abort(reason) => {
                            record_blocked(&blocked, &reason);

                            let _ = page
                                .execute(FailRequestParams::new(event.request_id.clone(), ErrorReason::Aborted))
                                .await;
                        }
                    }
                }
            }
        }
    }))
}

/// Convert one Runtime remote object to bounded-log input without retaining object graphs. String
/// primitives stay readable; other JSON values use their JSON representation and objects fall back
/// to CDP's description/class name. No headers, post data, or cookie fields are consulted.
fn remote_object_text(object: &RemoteObject) -> String {
    if let Some(Value::String(text)) = object.value.as_ref() {
        return text.clone();
    }
    if let Some(value) = object.value.as_ref() {
        return value.to_string();
    }
    if let Some(description) = object.description.as_ref() {
        return description.clone();
    }
    if let Some(value) = object.unserializable_value.as_ref() {
        let text: &str = value.as_ref();
        return text.to_string();
    }
    object
        .class_name
        .clone()
        .unwrap_or_else(|| "undefined".to_string())
}

/// Best-effort S8 CDP observation. Enabling/listening failure disables only observability: existing
/// navigation, gate, dialog, popup, and deadline behavior must not depend on a newer Chromium build.
async fn install_observability(
    page: &Page,
    page_id: String,
    logs: Arc<BrowserObservability>,
    cancel: CancellationToken,
) -> Option<tokio::task::JoinHandle<()>> {
    let _ = page.execute(NetworkEnableParams::default()).await;
    let _ = page.execute(RuntimeEnableParams::default()).await;
    let mut console = match page.event_listener::<EventConsoleApiCalled>().await {
        Ok(events) => events,
        Err(_) => return None,
    };
    let mut exceptions = match page.event_listener::<EventExceptionThrown>().await {
        Ok(events) => events,
        Err(_) => return None,
    };
    let mut requests = match page.event_listener::<EventRequestWillBeSent>().await {
        Ok(events) => events,
        Err(_) => return None,
    };
    let mut failed = match page.event_listener::<EventLoadingFailed>().await {
        Ok(events) => events,
        Err(_) => return None,
    };
    let mut finished = match page.event_listener::<EventLoadingFinished>().await {
        Ok(events) => events,
        Err(_) => return None,
    };
    Some(tokio::spawn(async move {
        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => break,
                event = console.next() => {
                    let Some(event) = event else { break };
                    let kind = event.r#type.as_ref();
                    let message = event.args.iter().map(remote_object_text).collect::<Vec<_>>().join(" ");
                    let message = if message.is_empty() {
                        kind.to_string()
                    } else {
                        format!("{kind}: {message}")
                    };
                    logs.record(LogKind::Console, &page_id, message, None);
                }
                event = exceptions.next() => {
                    let Some(event) = event else { break };
                    // EventStream yields `Arc<T>`; borrow the details instead of moving them out
                    // of the shared event. Console args and network events use the same Arc API.
                    let details = &event.exception_details;
                    let message = if let Some(exception) = details.exception.as_ref() {
                        remote_object_text(exception)
                    } else {
                        details.text.clone()
                    };
                    let url = details.url.as_deref().map(redact_request_url);
                    logs.record(LogKind::Errors, &page_id, message, url);
                }
                event = requests.next() => {
                    let Some(event) = event else { break };
                    logs.record_request(
                        &page_id,
                        event.request_id.as_ref(),
                        &event.request.method,
                        &event.request.url,
                    );
                }
                event = failed.next() => {
                    let Some(event) = event else { break };
                    logs.fail_request(&page_id, event.request_id.as_ref(), &event.error_text);
                }
                event = finished.next() => {
                    let Some(event) = event else { break };
                    logs.finish_request(&page_id, event.request_id.as_ref());
                }
            }
        }
    }))
}

/// Chromium builds can expose beforeunload interception even when this CDP revision has no
/// generated Rust params type. This tiny local command keeps the dialog pump honest for
/// `beforeunload` as well as alert/confirm/prompt without changing the dependency surface.
#[derive(Debug, Clone, PartialEq, Default, serde::Serialize, serde::Deserialize)]
struct SetInterceptBeforeUnloadParams {
    enabled: bool,
}

#[derive(Debug, Clone, PartialEq, Default, serde::Serialize, serde::Deserialize)]
struct SetInterceptBeforeUnloadReturns {}

impl chromiumoxide::types::Method for SetInterceptBeforeUnloadParams {
    fn identifier(&self) -> chromiumoxide::types::MethodId {
        "Page.setInterceptBeforeUnload".into()
    }
}

impl chromiumoxide::types::MethodType for SetInterceptBeforeUnloadParams {
    fn method_id() -> chromiumoxide::types::MethodId {
        "Page.setInterceptBeforeUnload".into()
    }
}

impl chromiumoxide::types::Command for SetInterceptBeforeUnloadParams {
    type Response = SetInterceptBeforeUnloadReturns;
}

/// Answer each modal according to the current one-call policy and record the answer. The
/// default remains dismiss; `Accept` and `Prompt` resume the JavaScript handler with CDP's
/// corresponding accept/prompt-text parameters.
async fn install_dialog_dismissal(
    page: &Page,
    cancel: CancellationToken,
    event_slot: EventSlot,
    policy_slot: DialogPolicySlot,
) -> Result<tokio::task::JoinHandle<()>, EngineError> {
    page.execute(PageEnableParams::default())
        .await
        .map_err(|error| cdp_error("browser could not enable the page domain", error))?;
    // Interception is required for beforeunload where the connected Chromium implements it.
    // Some headless-shell builds return -32601; ordinary dialogs still work through the listener,
    // so an unavailable optional interception command must not prevent the instance from launching.
    let _ = page
        .execute(SetInterceptBeforeUnloadParams { enabled: true })
        .await;

    let mut events = page
        .event_listener::<EventJavascriptDialogOpening>()
        .await
        .map_err(|error| cdp_error("browser could not listen for dialogs", error))?;

    let page = page.clone();

    Ok(tokio::spawn(async move {
        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => break,
                event = events.next() => {
                    let Some(event) = event else { break };
                    let policy = policy_slot.lock().map(|policy| policy.clone()).unwrap_or_default();
                    let accepted = policy.accepts();
                    let dialog_type: &str = event.r#type.as_ref();
                    let record = DialogRecord::new(
                        dialog_type,
                        event.message.clone(),
                        Some(policy.as_spec_str()),
                    );
                    let params = match policy {
                        DialogPolicy::Prompt(text) => HandleJavaScriptDialogParams::builder()
                            .accept(true)
                            .prompt_text(text)
                            .build()
                            .unwrap_or_else(|_| HandleJavaScriptDialogParams::new(true)),
                        _ => HandleJavaScriptDialogParams::new(accepted),
                    };

                    // Record only a successfully delivered answer. If an opted-in accept or
                    // prompt fails, fall back to the safe dismissal so the JavaScript handler
                    // still resumes instead of leaving the instance wedged on a modal.
                    let answered = if page.execute(params).await.is_ok() {
                        Some((record, accepted))
                    } else {
                        let fallback = DialogRecord::new(
                            dialog_type,
                            event.message.clone(),
                            Some(DialogPolicy::Dismiss.as_spec_str()),
                        );
                        if page
                            .execute(HandleJavaScriptDialogParams::new(false))
                            .await
                            .is_ok()
                        {
                            Some((fallback, false))
                        } else {
                            None
                        }
                    };
                    if let Some((record, accepted)) = answered {
                        record_dialog(&event_slot, record, accepted);
                    }
                }
            }
        }
    }))
}

/// Close every page-type target EXCEPT the one in `keep` (popups: an unhandled
/// `window.open` is a page nobody closes and a dialog nobody answers — TS
/// `context.on('page')`). `keep` is a slot because an instance's current page MOVES
/// (the html swap replaces it). A short delayed close lets `targetInfoChanged` supply the
/// final popup URL; internal HTML fresh-page targets are ignored rather than reported.
async fn install_popup_closer(
    browser: Arc<ChromiumBrowser>,
    keep: Arc<Mutex<String>>,
    cancel: CancellationToken,
    event_slot: EventSlot,
    internal_page_swap: Arc<AtomicBool>,
) -> Result<tokio::task::JoinHandle<()>, EngineError> {
    let mut created = browser
        .with_browser(|browser| {
            async move {
                browser
                    .event_listener::<EventTargetCreated>()
                    .await
                    .map_err(|error| cdp_error("browser could not listen for popups", error))
            }
            .boxed()
        })
        .await?;
    let mut changed = browser
        .with_browser(|browser| {
            async move {
                browser
                    .event_listener::<EventTargetInfoChanged>()
                    .await
                    .map_err(|error| cdp_error("browser could not listen for popup urls", error))
            }
            .boxed()
        })
        .await?;
    let pending: Arc<Mutex<HashMap<String, String>>> = Arc::new(Mutex::new(HashMap::new()));
    let children = Arc::new(OwnedTaskRegistry::default());

    Ok(tokio::spawn(async move {
        let _children_guard = PopupChildrenGuard(Arc::clone(&children));
        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => break,
                event = created.next() => {
                    let Some(event) = event else { break };
                    let info = event.target_info.clone();
                    let keep = keep.lock().map(|keep| keep.clone()).unwrap_or_default();
                    let target_key = info.target_id.inner().as_str().to_string();
                    let internal = internal_page_swap.load(Ordering::Acquire);

                    if info.r#type == "page" && target_key != keep && !internal {
                        let should_close = {
                            let mut pending = pending.lock().expect("popup targets");
                            if pending.contains_key(&target_key) {
                                false
                            } else {
                                pending.insert(
                                    target_key.clone(),
                                    if info.url.is_empty() { "about:blank".to_string() } else { info.url.clone() },
                                );
                                true
                            }
                        };

                        if should_close {
                            let target_id = info.target_id.clone();
                            let close_browser = Arc::clone(&browser);
                            let close_cancel = cancel.clone();
                            let close_events = Arc::clone(&event_slot);
                            let close_pending = Arc::clone(&pending);
                            let close_key = target_key.clone();

                            children.spawn(format!("popup-close:{close_key}"), async move {
                                tokio::select! {
                                    _ = close_cancel.cancelled() => {},
                                    _ = tokio::time::sleep(POPUP_CLOSE_DELAY) => {
                                        let url = close_pending
                                            .lock()
                                            .map(|mut pending| pending.remove(&close_key))
                                            .ok()
                                            .flatten()
                                            .unwrap_or_else(|| "about:blank".to_string());
                                        let closed = tokio::select! {
                                            _ = close_cancel.cancelled() => return,
                                            closed = tokio::time::timeout(
                                                Duration::from_secs(5),
                                                close_browser.with_browser(|browser| {
                                                    (browser.execute(CloseTargetParams::new(target_id))).boxed()
                                                }),
                                            ) => closed,
                                        };
                                        // A failed close is not a closed-popup receipt. The
                                        // URL was sampled before the close attempt; only a
                                        // successful CDP answer makes the report truthful.
                                        if matches!(closed, Ok(Ok(_))) {
                                            record_popup(&close_events, url);
                                        }
                                    }
                                }
                            });
                        }
                    }
                },
                event = changed.next() => {
                    let Some(event) = event else { break };
                    if internal_page_swap.load(Ordering::Acquire) {
                        continue;
                    }
                    let info = event.target_info.clone();
                    let key = info.target_id.inner().as_str().to_string();
                    if let Ok(mut pending) = pending.lock()
                        && let Some(url) = pending.get_mut(&key)
                        && !info.url.is_empty()
                        && info.url != "about:blank"
                    {
                        // The final non-blank URL wins over the initial about:blank target;
                        // a later about:blank info event must not overwrite that final URL.
                        *url = info.url;
                    }
                }
            }
        }
        children.finish().await;
    }))
}

/// Suppression is the union of exact internal-target membership and ledger membership. A global
/// operation Boolean must never contribute: unrelated popups remain admissible during openPage.
fn popup_target_suppressed(internal: bool, ledger_known: bool) -> bool {
    internal || ledger_known
}

fn instance_target_known(core: &ChromiumInstanceCore, target: &str) -> bool {
    let internal = core
        .targets
        .lock()
        .map(|targets| targets.suppressed(target))
        .unwrap_or(false);
    let ledger_known = core.pages.entries().into_iter().any(|(_, parts)| {
        parts
            .page
            .lock()
            .map(|page| page.target_id().inner().as_str() == target)
            .unwrap_or(false)
    });
    popup_target_suppressed(internal, ledger_known)
}

fn record_instance_popup_closed(core: &ChromiumInstanceCore, url: String) {
    let events = core.active_events.lock().ok().and_then(|slot| slot.clone());
    if let Some(events) = events {
        record_popup(&events, url);
    }
}

/// Close a popup candidate after a bounded registration wait fails. A successful CDP close gets a
/// truthful receipt; every outcome then enters the lifecycle-owned exact-target close/probe retry.
async fn close_popup_candidate(core: Arc<ChromiumInstanceCore>, target_id: TargetId, url: String) {
    let closed = tokio::select! {
        _ = core.cancel.cancelled() => return,
        closed = tokio::time::timeout(
            Duration::from_secs(5),
            core.browser.with_browser(|browser| {
                (browser.execute(CloseTargetParams::new(target_id.clone()))).boxed()
            }),
        ) => closed,
    };
    if matches!(closed, Ok(Ok(_))) {
        record_instance_popup_closed(&core, url);
    }
    spawn_target_close(core, target_id);
}

fn target_error_is_gone(error: impl std::fmt::Display) -> bool {
    let message = error.to_string().to_ascii_lowercase();
    [
        "not found",
        "no target",
        "no such target",
        "target closed",
        "destroyed",
    ]
    .iter()
    .any(|needle| message.contains(needle))
}

/// Close one exact target while retaining suppression until destruction is proved. Each close and
/// existence probe has its own bounded wait and also observes instance cancellation. An unknown
/// result starts another bounded round instead of retiring the marker or detaching an untracked
/// retry; the lifecycle registry owns the single retry task for this target.
async fn close_target_suppressed(core: Arc<ChromiumInstanceCore>, target_id: TargetId) {
    let key = target_id.inner().as_str().to_string();
    core.mark_target_closing(&key);
    loop {
        if core.cancel.is_cancelled() || !core.target_is_closing(&key) {
            return;
        }
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let closed = tokio::select! {
            _ = core.cancel.cancelled() => return,
            closed = tokio::time::timeout_at(
                deadline,
                core.browser.with_browser(|browser| {
                    (browser.execute(CloseTargetParams::new(target_id.clone()))).boxed()
                }),
            ) => closed,
        };
        let close_succeeded = matches!(&closed, Ok(Ok(_)));
        if let Ok(Err(error)) = &closed
            && target_error_is_gone(error)
        {
            core.note_target_existence(&key, TargetExistence::Absent);
            return;
        }

        loop {
            if core.cancel.is_cancelled() || !core.target_is_closing(&key) {
                return;
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                break;
            }
            let probe_target = target_id.clone();
            let probe = tokio::select! {
                _ = core.cancel.cancelled() => return,
                probe = tokio::time::timeout_at(
                    deadline,
                    core.browser.with_browser(|browser| {
                        async move { browser.get_page(probe_target).await }.boxed()
                    }),
                ) => probe,
            };
            let existence = match probe {
                Ok(Ok(_)) => TargetExistence::Present,
                Ok(Err(ref error)) if close_succeeded || target_error_is_gone(error) => {
                    TargetExistence::Absent
                }
                Ok(Err(_)) | Err(_) => TargetExistence::Unknown,
            };
            if !core.note_target_existence(&key, existence) {
                return;
            }
            let pause = remaining.min(Duration::from_millis(25));
            tokio::select! {
                _ = core.cancel.cancelled() => return,
                _ = tokio::time::sleep(pause) => {}
            }
        }
        // The round expired with existence unknown. The next iteration retries close/probes with
        // fresh bounded waits; OwnedTaskRegistry prevents a second task for the same target.
    }
}

fn spawn_target_close(core: Arc<ChromiumInstanceCore>, target_id: TargetId) {
    let key = target_id.inner().as_str().to_string();
    core.mark_target_closing(&key);
    let cleanup_tasks = Arc::clone(&core.cleanup_tasks);
    cleanup_tasks.spawn(format!("close:{key}"), async move {
        close_target_suppressed(core, target_id).await;
    });
}

/// Instance popup manager: Close retains D5's delayed close/report behavior; Keep adopts the
/// new CDP target into the stable page ledger in the SAME context and records popupOpened.
async fn install_instance_popup_manager(
    core: Arc<ChromiumInstanceCore>,
    cancel: CancellationToken,
) -> Result<tokio::task::JoinHandle<()>, EngineError> {
    let mut created = core
        .browser
        .with_browser(|browser| {
            async move {
                browser
                    .event_listener::<EventTargetCreated>()
                    .await
                    .map_err(|error| cdp_error("browser could not listen for popups", error))
            }
            .boxed()
        })
        .await?;
    let mut changed = core
        .browser
        .with_browser(|browser| {
            async move {
                browser
                    .event_listener::<EventTargetInfoChanged>()
                    .await
                    .map_err(|error| cdp_error("browser could not listen for popup urls", error))
            }
            .boxed()
        })
        .await?;
    let mut destroyed = core
        .browser
        .with_browser(|browser| {
            async move {
                browser
                    .event_listener::<EventTargetDestroyed>()
                    .await
                    .map_err(|error| cdp_error("browser could not track target destruction", error))
            }
            .boxed()
        })
        .await?;
    // target id -> (adopted page id, latest non-blank URL)
    let pending: Arc<Mutex<HashMap<String, (Option<String>, String)>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let children = Arc::new(OwnedTaskRegistry::default());

    Ok(tokio::spawn(async move {
        let _children_guard = PopupChildrenGuard(Arc::clone(&children));
        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => break,
                event = created.next() => {
                    let Some(event) = event else { break };
                    let info = event.target_info.clone();
                    let target = info.target_id.inner().as_str().to_string();
                    if info.r#type != "page" || instance_target_known(&core, &target) {
                        continue;
                    }
                    let posture = core.popup_posture.lock().map(|posture| *posture).unwrap_or_default();
                    let initial_url = if info.url.is_empty() { "about:blank".to_string() } else { info.url.clone() };
                    if posture == PopupPosture::Keep {
                        let inserted = {
                            let mut pending = pending.lock().expect("popup targets");
                            if pending.contains_key(&target) {
                                false
                            } else {
                                pending.insert(target.clone(), (None, initial_url));
                                true
                            }
                        };
                        if !inserted {
                            continue;
                        }
                        let register_core = Arc::clone(&core);
                        let register_pending = Arc::clone(&pending);
                        let register_target = target.clone();
                        let register_info = info.clone();
                        let register_key = format!("popup-register:{register_target}");
                        children.spawn(register_key, async move {
                            // Wait for any pending internal createTarget response/reconciliation before
                            // classifying this exact popup candidate.
                            if !wait_for_internal_creation(&register_core).await {
                                close_popup_candidate(
                                    Arc::clone(&register_core),
                                    register_info.target_id.clone(),
                                    register_info.url.clone(),
                                )
                                .await;
                                if let Ok(mut pending) = register_pending.lock() {
                                    pending.remove(&register_target);
                                }
                                return;
                            }
                            let registration_guard = tokio::select! {
                                _ = register_core.cancel.cancelled() => return,
                                guard = tokio::time::timeout(
                                    Duration::from_secs(5),
                                    register_core.internal_creation.lock(),
                                ) => guard,
                            };
                            let Ok(_registration_guard) = registration_guard else {
                                close_popup_candidate(
                                    Arc::clone(&register_core),
                                    register_info.target_id.clone(),
                                    register_info.url.clone(),
                                )
                                .await;
                                if let Ok(mut pending) = register_pending.lock() {
                                    pending.remove(&register_target);
                                }
                                return;
                            };
                            // Defer classification briefly so an internally-created target can publish
                            // its exact id. This is target-specific suppression, not a global window:
                            // unrelated popups during openPage/HTML setup are still adopted here.
                            tokio::select! {
                                _ = register_core.cancel.cancelled() => return,
                                _ = tokio::time::sleep(POPUP_CLOSE_DELAY) => {}
                            }
                            if instance_target_known(&register_core, &register_target) {
                                if let Ok(mut pending) = register_pending.lock() {
                                    pending.remove(&register_target);
                                }
                                return;
                            }
                            // TargetCreated can precede chromiumoxide's page-map insertion.
                            // Retry briefly instead of dropping an otherwise valid kept popup.
                            let mut page = None;
                            let probe_deadline =
                                tokio::time::Instant::now() + Duration::from_millis(500);
                            for _ in 0..20 {
                                let remaining = probe_deadline
                                    .saturating_duration_since(tokio::time::Instant::now());
                                if remaining.is_zero() || register_core.cancel.is_cancelled() {
                                    break;
                                }
                                let target_id = register_info.target_id.clone();
                                let probe = tokio::select! {
                                    _ = register_core.cancel.cancelled() => return,
                                    probe = tokio::time::timeout_at(
                                        probe_deadline,
                                        register_core.browser.with_browser(|browser| {
                                            async move { browser.get_page(target_id).await }.boxed()
                                        }),
                                    ) => probe,
                                };
                                match probe {
                                    Ok(Ok(found)) => {
                                        page = Some(found);
                                        break;
                                    }
                                    Ok(Err(_)) | Err(_) => {}
                                }
                                let pause = remaining.min(Duration::from_millis(25));
                                tokio::select! {
                                    _ = register_core.cancel.cancelled() => return,
                                    _ = tokio::time::sleep(pause) => {}
                                }
                            }
                            let Some(page) = page else {
                                close_popup_candidate(
                                    Arc::clone(&register_core),
                                    register_info.target_id.clone(),
                                    register_info.url.clone(),
                                )
                                .await;
                                if let Ok(mut pending) = register_pending.lock() {
                                    pending.remove(&register_target);
                                }
                                return;
                            };
                            // The internal creation may have finished while get_page retried. Never
                            // adopt that exact target as a popup; its openPage owner retains it.
                            if instance_target_known(&register_core, &register_target) {
                                if let Ok(mut pending) = register_pending.lock() {
                                    pending.remove(&register_target);
                                }
                                return;
                            }
                            let opener = register_info.opener_id.as_ref().and_then(|opener_id| {
                                register_core.pages.entries().into_iter().find(|(_, parts)| {
                                    parts.page.lock().map(|page| page.target_id() == opener_id).unwrap_or(false)
                                }).map(|(_, parts)| parts)
                            });
                            match create_instance_page(&register_core, page, opener).await {
                                Ok((page_id, _parts)) => {
                                    let url = register_pending
                                        .lock()
                                        .ok()
                                        .and_then(|pending| pending.get(&register_target).map(|entry| entry.1.clone()))
                                        .unwrap_or_else(|| register_info.url.clone());
                                    if let Ok(mut pending) = register_pending.lock() {
                                        pending.insert(register_target, (Some(page_id.clone()), url.clone()));
                                    }
                                    if let Ok(mut opened) = register_core.popup_opened.lock() {
                                        if opened.len() < MAX_POPUP_REPORTS {
                                            opened.push(PopupOpened::new(page_id, url));
                                        }
                                    }
                                }
                                Err(_) => {
                                    close_popup_candidate(
                                        Arc::clone(&register_core),
                                        register_info.target_id.clone(),
                                        register_info.url.clone(),
                                    )
                                    .await;
                                    if let Ok(mut pending) = register_pending.lock() {
                                        pending.remove(&register_target);
                                    }
                                }
                            }
                        });
                    } else {
                        let should_close = {
                            let mut pending = pending.lock().expect("popup targets");
                            if pending.contains_key(&target) {
                                false
                            } else {
                                pending.insert(target.clone(), (None, initial_url));
                                true
                            }
                        };
                        if should_close {
                            let close_core = Arc::clone(&core);
                            let close_pending = Arc::clone(&pending);
                            let close_target = target.clone();
                            let close_info = info.clone();
                            let close_cancel = cancel.clone();
                            children.spawn(format!("popup-close:{close_target}"), async move {
                                tokio::select! {
                                    _ = close_cancel.cancelled() => {},
                                    _ = tokio::time::sleep(POPUP_CLOSE_DELAY) => {
                                        if !wait_for_internal_creation(&close_core).await {
                                            return;
                                        }
                                        let close_guard = tokio::select! {
                                            _ = close_core.cancel.cancelled() => return,
                                            guard = tokio::time::timeout(
                                                Duration::from_secs(5),
                                                close_core.internal_creation.lock(),
                                            ) => guard,
                                        };
                                        let Ok(_close_guard) = close_guard else {
                                            return;
                                        };
                                        // Suppress only an internally-owned target. Any unrelated
                                        // popup created during the same operation follows this path.
                                        if instance_target_known(&close_core, &close_target) {
                                            if let Ok(mut pending) = close_pending.lock() {
                                                pending.remove(&close_target);
                                            }
                                            return;
                                        }
                                        let url = close_pending
                                            .lock()
                                            .ok()
                                            .and_then(|mut pending| pending.remove(&close_target))
                                            .map(|entry| entry.1)
                                            .unwrap_or_else(|| "about:blank".to_string());
                                        close_popup_candidate(
                                            Arc::clone(&close_core),
                                            close_info.target_id,
                                            url,
                                        )
                                        .await;
                                    }
                                }
                            });
                        }
                    }
                },
                event = changed.next() => {
                    let Some(event) = event else { break };
                    let info = event.target_info.clone();
                    let target = info.target_id.inner().as_str().to_string();
                    if let Ok(mut pending) = pending.lock() {
                        if let Some((page_id, url)) = pending.get_mut(&target)
                            && !info.url.is_empty()
                            && info.url != "about:blank"
                        {
                            *url = info.url.clone();
                            if let Some(page_id) = page_id.as_ref()
                                && let Ok(mut opened) = core.popup_opened.lock()
                            {
                                if let Some(receipt) = opened.iter_mut().find(|receipt| receipt.page_id == *page_id) {
                                    receipt.url = info.url.clone();
                                }
                            }
                        }
                    }
                },
                event = destroyed.next() => {
                    let Some(event) = event else { break };
                    let target = event.target_id.inner().as_str().to_string();
                    // Destruction is the terminal point for exact internal/closing attribution.
                    // A delayed info event can no longer resurrect a closing target as a popup.
                    core.mark_target_destroyed(&target);
                    if let Ok(mut pending) = pending.lock() {
                        pending.remove(&target);
                    }
                }
            }
        }
        children.finish().await;
    }))
}

/// Track actual main-frame navigation lifecycle for post-interaction receipts. The tracker
/// is installed before every interaction and before HTML `set_content`, so click-driven
/// navigations are observed without confusing a font/image settle with a navigation commit.
async fn install_navigation_tracker(
    page: &Page,
    cancel: CancellationToken,
    navigation: NavigationSlot,
) -> Result<tokio::task::JoinHandle<()>, EngineError> {
    page.execute(PageEnableParams::default())
        .await
        .map_err(|error| cdp_error("browser could not enable navigation tracking", error))?;

    let mut started = page
        .event_listener::<EventFrameStartedNavigating>()
        .await
        .map_err(|error| cdp_error("browser could not track navigation starts", error))?;
    let mut navigated = page
        .event_listener::<EventFrameNavigated>()
        .await
        .map_err(|error| cdp_error("browser could not track navigation commits", error))?;
    let mut loading = page
        .event_listener::<EventFrameStartedLoading>()
        .await
        .map_err(|error| cdp_error("browser could not track loading starts", error))?;
    let mut stopped = page
        .event_listener::<EventFrameStoppedLoading>()
        .await
        .map_err(|error| cdp_error("browser could not track loading stops", error))?;
    let mut lifecycle = page
        .event_listener::<EventLifecycleEvent>()
        .await
        .map_err(|error| cdp_error("browser could not track lifecycle events", error))?;
    let mut within_document = page
        .event_listener::<EventNavigatedWithinDocument>()
        .await
        .map_err(|error| cdp_error("browser could not track same-document navigation", error))?;

    // The main frame id is stable for a Page target. If it is temporarily unavailable,
    // frame events still provide a conservative best-effort signal.
    let main_frame = Arc::new(Mutex::new(
        tokio::time::timeout(Duration::from_secs(1), page.mainframe())
            .await
            .ok()
            .and_then(|result| result.ok())
            .flatten(),
    ));

    Ok(tokio::spawn(async move {
        let is_main = |frame_id: &FrameId| {
            main_frame
                .lock()
                .map(|main| main.as_ref().map(|main| main == frame_id).unwrap_or(true))
                .unwrap_or(true)
        };

        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => break,
                event = started.next() => {
                    let Some(event) = event else { break };
                    if is_main(&event.frame_id) {
                        navigation_started(
                            &navigation,
                            event.url.clone(),
                            event.loader_id.clone(),
                        );
                    }
                }
                event = navigated.next() => {
                    let Some(event) = event else { break };
                    if event.frame.parent_id.is_none() || is_main(&event.frame.id) {
                        if event.frame.parent_id.is_none() {
                            if let Ok(mut main) = main_frame.lock() {
                                *main = Some(event.frame.id.clone());
                            }
                        }
                        navigation_committed(
                            &navigation,
                            event.frame.url.clone(),
                            event.frame.loader_id.clone(),
                        );
                    }
                }
                event = loading.next() => {
                    let Some(event) = event else { break };
                    if is_main(&event.frame_id) {
                        navigation_loading(&navigation);
                    }
                }
                event = stopped.next() => {
                    let Some(event) = event else { break };
                    if is_main(&event.frame_id) {
                        navigation_finished(&navigation);
                    }
                }
                event = lifecycle.next() => {
                    let Some(event) = event else { break };
                    let loader_matches = navigation
                        .lock()
                        .map(|current| {
                            current.loader_id.as_ref()
                                .map(|loader| loader == &event.loader_id)
                                .unwrap_or(true)
                        })
                        .unwrap_or(true);
                    if event.name == "load" && loader_matches && is_main(&event.frame_id) {
                        navigation_load_finished(&navigation, &event.loader_id);
                    }
                }
                event = within_document.next() => {
                    let Some(event) = event else { break };
                    if is_main(&event.frame_id) {
                        navigation_same_document(&navigation, event.url.clone());
                    }
                }
            }
        }
    }))
}

// ---------------------------------------------------------------------------
// Viewport / colour-scheme / animation primitives (F)
// ---------------------------------------------------------------------------

fn device_metrics(
    width: u32,
    height: u32,
    device_scale_factor: f64,
) -> SetDeviceMetricsOverrideParams {
    SetDeviceMetricsOverrideParams::builder()
        .width(i64::from(width))
        .height(i64::from(height))
        .device_scale_factor(device_scale_factor)
        .mobile(false)
        .build()
        .unwrap_or_else(|error| {
            // A static pattern with every required field set; a build failure here is a
            // bug in THIS file, not a runtime condition.
            panic!("the device metrics pattern must build: {error}")
        })
}

async fn apply_viewport(page: &Page, viewport: &ViewportSpec) -> Result<(), EngineError> {
    page.execute(device_metrics(
        viewport.width,
        viewport.height,
        viewport.device_scale_factor,
    ))
    .await
    .map_err(|error| cdp_error("browser could not set the viewport", error))?;

    Ok(())
}

async fn apply_color_scheme(page: &Page, scheme: ColorScheme) -> Result<(), EngineError> {
    page.execute(
        SetEmulatedMediaParams::builder()
            .features(vec![MediaFeature {
                name: "prefers-color-scheme".to_string(),
                value: scheme.as_str().to_string(),
            }])
            .build(),
    )
    .await
    .map_err(|error| cdp_error("browser could not emulate the colour scheme", error))?;

    Ok(())
}

async fn disable_animations(page: &Page) -> Result<(), EngineError> {
    let script = format!(
        "(() => {{ const style = document.createElement('style'); style.textContent = {css}; document.head.appendChild(style); }})()",
        css = serde_json::json!(DISABLE_ANIMATION_CSS)
    );

    page.evaluate(script)
        .await
        .map_err(|error| cdp_error("browser could not disable animations", error))?;

    Ok(())
}

// ---------------------------------------------------------------------------
// The waitUntil machinery (F): lifecycle by loader id, networkidle heuristic
// ---------------------------------------------------------------------------

/// Which lifecycle names satisfy the request. `networkidle` rides the `load` event and
/// then runs the quiet heuristic, so it wants `load` here.
fn wait_until_wants(wait_until: WaitUntil, name: &str) -> bool {
    match wait_until {
        WaitUntil::Load => name == "load",
        WaitUntil::DomContentLoaded => name == "DOMContentLoaded",
        WaitUntil::NetworkIdle => name == "load",
    }
}

/// Whether this operation answered a beforeunload dialog with the safe default dismissal.
fn beforeunload_dismissed(events: &EventSlot) -> bool {
    events
        .lock()
        .map(|events| {
            events
                .dialog_dismissed
                .iter()
                .any(|record| record.r#type == "beforeunload")
        })
        .unwrap_or(false)
}

/// Navigate and wait for the requested lifecycle state. `load` and `domcontentloaded`
/// are faithful (`Page.lifecycleEvent` matched by the navigation's loader id, so a stale
/// about:blank event cannot satisfy the wait); `networkidle` is the documented heuristic
/// (load, then a Network-domain quiet window). The pumps it spawns end on `cancel`.
/// `Ok(false)` means a beforeunload dialog was dismissed and the previous document remains
/// current; `Ok(true)` means the requested lifecycle completed.
async fn navigate_and_wait(
    page: &Page,
    url: &str,
    wait_until: WaitUntil,
    timeout: Duration,
    cancel: &CancellationToken,
    events: &EventSlot,
) -> Result<bool, EngineError> {
    let mut lifecycle = page
        .event_listener::<EventLifecycleEvent>()
        .await
        .map_err(|error| cdp_error("browser could not listen for lifecycle events", error))?;

    // Acquire every Network stream before spawning the ordered pump. A listener-setup failure
    // therefore cannot strand a task, and every navigation joins the pump below.
    let network = if wait_until == WaitUntil::NetworkIdle {
        let _ = page.execute(NetworkEnableParams::default()).await;
        let mut requests = page
            .event_listener::<EventRequestWillBeSent>()
            .await
            .map_err(|error| cdp_error("browser could not listen for network events", error))?;
        let mut finished = page
            .event_listener::<EventLoadingFinished>()
            .await
            .map_err(|error| cdp_error("browser could not listen for network events", error))?;
        let mut failed = page
            .event_listener::<EventLoadingFailed>()
            .await
            .map_err(|error| cdp_error("browser could not listen for network events", error))?;
        let activity = Arc::new(Mutex::new(NetworkActivity::default()));
        let pump_cancel = CancellationToken::new();
        let tasks = vec![tokio::spawn({
            let activity = Arc::clone(&activity);
            let pump_cancel = pump_cancel.clone();
            async move {
                loop {
                    tokio::select! {
                        // One ordered pump preserves request-start before completion even when both
                        // streams are ready together. Independent tasks could retire an unknown id
                        // first and then leave that request permanently in flight.
                        biased;
                        _ = pump_cancel.cancelled() => break,
                        event = requests.next() => {
                            let Some(event) = event else { break };
                            if let Ok(mut activity) = activity.lock() {
                                activity.request_started(event.request_id.inner().clone());
                            }
                        }
                        event = finished.next() => {
                            let Some(event) = event else { break };
                            if let Ok(mut activity) = activity.lock() {
                                activity.request_finished(event.request_id.inner());
                            }
                        }
                        event = failed.next() => {
                            let Some(event) = event else { break };
                            if let Ok(mut activity) = activity.lock() {
                                activity.request_finished(event.request_id.inner());
                            }
                        }
                    }
                }
            }
        })];
        let pump = NavigationPumpGuard::new(pump_cancel, tasks);
        Some((activity, pump))
    } else {
        None
    };

    // An async block makes every early return and `?` produce this operation's result rather than
    // bypassing pump teardown. The pump is cancelled and JOINED before the navigation result is
    // returned, so instance-lifetime observability/download/dialog/popup pumps are untouched.
    let operation = async {
        let navigate = page.execute(NavigateParams::new(url));
        tokio::pin!(navigate);
        let navigation_deadline = tokio::time::Instant::now() + timeout;

        // Page.navigate can remain pending while beforeunload is open. Poll it alongside the dialog
        // receipt window so dismissal returns to the old document instead of waiting for the timeout.
        let returns = loop {
            if beforeunload_dismissed(events) {
                // Let CDP finish the cancelled Navigate command before releasing its future. Dropping
                // it immediately can leave the next navigation queued behind the same command.
                let remaining =
                    navigation_deadline.saturating_duration_since(tokio::time::Instant::now());
                let _ = tokio::time::timeout(remaining, &mut navigate).await;
                return Ok(false);
            }
            let remaining =
                navigation_deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(EngineError::new(format!(
                    "browser navigation timed out after {} ms.",
                    timeout.as_millis()
                )));
            }
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(EngineError::new("the browser call was cancelled.")),
                result = &mut navigate => {
                    if beforeunload_dismissed(events) {
                        return Ok(false);
                    }
                    break result.map_err(|error| cdp_error("browser could not navigate", error))?;
                }
                _ = tokio::time::sleep(NAVIGATION_POLL.min(remaining)) => {}
            }
        };

        let loader_id = returns.loader_id.clone();

        // Match the lifecycle event of THIS navigation by loader id so a stale about:blank event
        // cannot satisfy the wait. networkidle additionally rides the matching load event.
        let outcome = loop {
            if beforeunload_dismissed(events) {
                break Ok(false);
            }
            let remaining =
                navigation_deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                break Err(EngineError::new(format!(
                    "browser navigation timed out after {} ms.",
                    timeout.as_millis()
                )));
            }
            tokio::select! {
                biased;
                _ = cancel.cancelled() => break Err(EngineError::new("the browser call was cancelled.")),
                event = tokio::time::timeout(NAVIGATION_POLL.min(remaining), lifecycle.next()) => {
                    match event {
                        Ok(Some(event)) if loader_id.as_ref() == Some(&event.loader_id) && wait_until_wants(wait_until, &event.name) => break Ok(true),
                        Ok(Some(_)) => continue,
                        Ok(None) => break Err(EngineError::new("the page closed before it loaded.")),
                        Err(_) => continue,
                    }
                }
            }
        };

        let committed = outcome?;
        if !committed {
            // A dismissed beforeunload leaves the previous document current; there is no new
            // document whose network quiet window should be awaited.
            return Ok(false);
        }

        // Playwright's networkidle heuristic requires a CONTINUOUS 500 ms quiet window after load,
        // even when no request was in flight at load. Later request starts and relevant completions
        // move `last_activity`, automatically resetting that interval. The caller's original
        // navigation deadline bounds both in-flight requests and the quiet timer.
        if wait_until == WaitUntil::NetworkIdle {
            let load_completed = tokio::time::Instant::now();
            loop {
                let remaining =
                    navigation_deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() {
                    return Err(EngineError::new(format!(
                        "browser navigation timed out after {} ms.",
                        timeout.as_millis()
                    )));
                }
                let quiet_since = network
                    .as_ref()
                    .and_then(|(activity, _)| {
                        activity
                            .lock()
                            .ok()
                            .and_then(|activity| activity.quiet_since(load_completed))
                    });
                let sleep_for = match quiet_since {
                    Some(since) => {
                        let quiet_left = NETWORK_IDLE_QUIET.saturating_sub(
                            tokio::time::Instant::now().saturating_duration_since(since),
                        );
                        if quiet_left.is_zero() {
                            break;
                        }
                        quiet_left
                    }
                    None => NAVIGATION_POLL,
                };
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return Err(EngineError::new("the browser call was cancelled.")),
                    _ = tokio::time::sleep(NAVIGATION_POLL.min(remaining).min(sleep_for)) => {}
                }
            }
        }

        Ok(committed)
    }
    .await;

    if let Some((_, pump)) = network {
        pump.finish().await;
    }
    operation
}

// ---------------------------------------------------------------------------
// The pooled one-shot session (B)
// ---------------------------------------------------------------------------

/// A chromiumoxide capture session: one page in one fresh anonymous context, re-captured
/// without re-navigation, closed idempotently.
pub struct ChromiumSession {
    page: Page,
    lease: Mutex<Option<Lease<ChromiumBrowser>>>,
    context_id: Option<BrowserContextId>,
    tasks: Mutex<Vec<tokio::task::JoinHandle<()>>>,
    cancel: CancellationToken,
    closed: AtomicBool,
    viewport: Arc<Mutex<ViewportSpec>>,
    timeout_ms: u64,
    blocked: BlockedSlot,
    events: EventSlot,
}

impl ChromiumSession {
    fn stored_viewport(&self) -> ViewportSpec {
        self.viewport
            .lock()
            .map(|viewport| *viewport)
            .unwrap_or_default()
    }

    /// THE CLOSE (TS `render.ts:176-177`): idempotent, best-effort, never panics — cancel
    /// the pumps, dispose the context (which reaps the page), release the pool slot.
    async fn close_inner(&self) {
        if self.closed.swap(true, Ordering::AcqRel) {
            return;
        }

        self.cancel.cancel();

        if let Ok(mut tasks) = self.tasks.lock() {
            for task in tasks.drain(..) {
                task.abort();
            }
        }

        let context_id = self.context_id.clone();
        let lease = self
            .lease
            .lock()
            .map(|mut lease| lease.take())
            .ok()
            .flatten();

        if let (Some(context_id), Some(lease)) = (context_id, lease) {
            let browser = lease.browser.clone();

            let _ = browser
                .with_browser(|browser| {
                    async move { browser.dispose_browser_context(context_id).await }.boxed()
                })
                .await;
        }
    }

    /// The first request-gate refusal this session recorded, naming the rule (the pool
    /// path's `blockedNavigation()` equivalent — W3's canvas reads it).
    #[must_use]
    pub fn blocked_navigation(&self) -> Option<String> {
        self.blocked.lock().ok().and_then(|blocked| blocked.clone())
    }

    /// Dialog, popup, and download-attempt news recorded while this capture session was open.
    #[must_use]
    pub fn operation_events(&self) -> OperationEvents {
        self.events
            .lock()
            .map(|events| events.clone())
            .unwrap_or_default()
    }
}

impl BrowserSession for ChromiumSession {
    fn capture(
        &self,
        spec: &CaptureSpec,
    ) -> futures_util::future::BoxFuture<'_, Result<CapturedImage, EngineError>> {
        // Copy the complete rung so the boxed future owns it and cannot observe a later fit rung.
        let spec = spec.clone();

        async move {
            // Every viewport, region, and fullPage rung uses the same mutation-free clip scaler.
            // In particular, never delegate `full_page` to chromiumoxide's metrics-mutating helper.
            capture_scaled_clip(
                &self.page,
                self.stored_viewport(),
                &spec,
                spec.full_page,
                false,
            )
            .await
        }
        .boxed()
    }

    fn capture_element(
        &self,
        spec: &ElementCaptureSpec,
    ) -> futures_util::future::BoxFuture<'_, Result<CapturedImage, EngineError>> {
        let spec = spec.clone();
        let timeout_ms = self.timeout_ms;

        async move {
            spec.validate()?;
            let selector = spec.selector.trim().to_owned();
            let script = element_capture_script(&selector);
            let timeout = Duration::from_millis(timeout_ms);

            // The same caller/session budget covers measurement, scrolling, and the encoded
            // capture. The element primitive keeps fullPage false and sets
            // captureBeyondViewport(true), including for an offscreen element.
            let captured = tokio::time::timeout(timeout, async {
                let result = self.page.evaluate(script).await.map_err(|error| {
                    cdp_error("screenshot could not measure the capture element", error)
                })?;
                let value = result.value().ok_or_else(|| {
                    cdp_error(
                        "screenshot could not measure the capture element",
                        "missing clip result",
                    )
                })?;
                let clip = element_clip_result(value, &selector)?;

                capture_element_clip(&self.page, self.stored_viewport(), &spec, clip, false).await
            })
            .await
            .map_err(|_| {
                EngineError::new(format!(
                    "screenshot element capture for {selector:?} timed out after {timeout_ms} ms."
                ))
            })?;

            captured
        }
        .boxed()
    }

    fn settle(
        &self,
        wait: &SettleRequest,
    ) -> futures_util::future::BoxFuture<'_, Result<(), EngineError>> {
        // Copied out of the borrow, as `capture` documents.
        let selector = wait.wait_for_selector.clone();
        let delay_ms = wait.delay_ms;

        async move {
            let timeout = Duration::from_millis(self.timeout_ms);

            // 1. THE SELECTOR WAIT (state attached — `playwright.ts:1497-1508`).
            if let Some(selector) = &selector {
                let script = format!(
                    "document.querySelector({selector}) !== null",
                    selector = serde_json::json!(selector)
                );

                let deadline = std::time::Instant::now() + timeout;

                loop {
                    let remaining = deadline.saturating_duration_since(std::time::Instant::now());

                    let matched = tokio::select! {
                        biased;
                        _ = self.cancel.cancelled() => {
                            return Err(EngineError::new("screenshot was cancelled."));
                        }
                        outcome = tokio::time::timeout(remaining, self.page.evaluate(script.clone())) => {
                            match outcome {
                                Ok(Ok(result)) => result.value().and_then(Value::as_bool).unwrap_or(false),
                                _ => false,
                            }
                        }
                    };

                    if matched {
                        break;
                    }

                    if std::time::Instant::now() >= deadline {
                        return Err(EngineError::new(format!(
                            "screenshot \"waitForSelector\" never matched {} within {} ms.",
                            serde_json::json!(selector),
                            timeout.as_millis()
                        )));
                    }

                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }

            // 2. THE SETTLEMENT SCRIPT (fonts + image decodes; TS `:1401-1415`).
            disable_animations(&self.page).await?;

            let _ = self.page.evaluate(SETTLEMENT_SCRIPT).await;

            // 3. THE ABORTABLE DELAY (0 skips the timer entirely — TS `:1483`).
            if !delay_elapsed(&self.cancel, delay_ms).await {
                return Err(EngineError::new("screenshot was cancelled."));
            }

            Ok(())
        }
        .boxed()
    }

    fn measure(&self) -> futures_util::future::BoxFuture<'_, Result<DocumentSize, EngineError>> {
        async move {
            let result = self
                .page
                .evaluate(GEOMETRY_SCRIPT)
                .await
                .map_err(|error| cdp_error("screenshot could not measure the page", error))?;

            let value = result.value();

            Ok(DocumentSize {
                width: value
                    .and_then(|value| value.get("width"))
                    .and_then(Value::as_u64)
                    .unwrap_or(0),
                height: value
                    .and_then(|value| value.get("height"))
                    .and_then(Value::as_u64)
                    .unwrap_or(0),
            })
        }
        .boxed()
    }

    fn set_viewport(
        &self,
        width: u32,
        height: u32,
    ) -> futures_util::future::BoxFuture<'_, Result<(), EngineError>> {
        async move {
            let mut viewport = self.stored_viewport();
            viewport.width = width;
            viewport.height = height;
            self.page
                .execute(device_metrics(width, height, viewport.device_scale_factor))
                .await
                .map_err(|error| cdp_error("screenshot could not resize the viewport", error))?;
            if let Ok(mut current) = self.viewport.lock() {
                *current = viewport;
            }

            Ok(())
        }
        .boxed()
    }

    fn current_viewport(
        &self,
    ) -> futures_util::future::BoxFuture<'_, Result<ViewportSpec, EngineError>> {
        async move { Ok(self.stored_viewport()) }.boxed()
    }

    fn scroll_to(
        &self,
        x: f64,
        y: f64,
    ) -> futures_util::future::BoxFuture<'_, Result<(), EngineError>> {
        async move {
            let script = format!("window.scrollTo({x}, {y})");

            self.page
                .evaluate(script)
                .await
                .map_err(|error| cdp_error("screenshot could not scroll the page", error))?;

            Ok(())
        }
        .boxed()
    }

    fn scroll_offset(
        &self,
    ) -> futures_util::future::BoxFuture<'_, Result<(f64, f64), EngineError>> {
        async move {
            read_scroll_offset(
                &self.page,
                "screenshot could not read the page scroll offset",
            )
            .await
        }
        .boxed()
    }

    fn snapshot(
        &self,
        spec: &SnapshotSpec,
    ) -> futures_util::future::BoxFuture<'_, Result<SnapshotPage, EngineError>> {
        let spec = spec.clone();
        let timeout_ms = self.timeout_ms;

        async move {
            snapshot_result(&self.page, &spec, timeout_ms)
                .await
                .map_err(|failure| {
                    session_failure("browser snapshot", spec.selector.as_deref(), failure)
                })
        }
        .boxed()
    }

    fn scroll(
        &self,
        spec: &ScrollSpec,
    ) -> futures_util::future::BoxFuture<'_, Result<ScrollReport, EngineError>> {
        let spec = spec.clone();
        let timeout_ms = self.timeout_ms;

        async move {
            scroll_result(&self.page, &spec, timeout_ms)
                .await
                .map_err(|failure| {
                    session_failure(
                        "browser scroll",
                        spec.selector.as_deref().or(spec.container.as_deref()),
                        failure,
                    )
                })
        }
        .boxed()
    }

    fn url(&self) -> futures_util::future::BoxFuture<'_, Result<String, EngineError>> {
        async move {
            Ok(self
                .page
                .url()
                .await
                .map_err(|error| cdp_error("screenshot could not read the page url", error))?
                .unwrap_or_else(|| "about:blank".to_string()))
        }
        .boxed()
    }

    fn title(&self) -> futures_util::future::BoxFuture<'_, Result<String, EngineError>> {
        async move {
            Ok(self
                .page
                .get_title()
                .await
                .ok()
                .flatten()
                .unwrap_or_default())
        }
        .boxed()
    }

    fn close(&self) -> futures_util::future::BoxFuture<'_, ()> {
        async move {
            self.close_inner().await;
        }
        .boxed()
    }
}

// ---------------------------------------------------------------------------
// The engine (A + B)
// ---------------------------------------------------------------------------

/// The chromiumoxide capture engine: one process-level pool behind the [`BrowserEngine`]
/// seam. Build one per deployment posture from [`BrowserOptions`]; W3 wires the `Arc`.
pub struct ChromiumEngine {
    options: BrowserOptions,
    pool: CapturePool<ChromiumBrowser>,
    posture: GatePosture,
}

impl ChromiumEngine {
    /// An engine over one posture (the pool defaults: concurrency 2, idle 60 s).
    #[must_use]
    pub fn new(options: BrowserOptions) -> Self {
        Self::with_pool_config(options, PoolConfig::default())
    }

    /// An engine over one posture and pool config (the test seam).
    #[must_use]
    pub fn with_pool_config(options: BrowserOptions, pool: PoolConfig) -> Self {
        let posture = GatePosture {
            allow_private_hosts: options.allow_private_hosts,
            allowed_hosts: options.allowed_hosts.clone(),
            resolver: crate::tools::ssrf::Resolver::default(),
        };

        Self {
            options,
            pool: CapturePool::new(pool),
            posture,
        }
    }

    /// The launch identity this engine pools under (TS `launchKeyFor`).
    #[must_use]
    pub fn launch_key(&self) -> String {
        launch_key(
            self.options.endpoint.as_deref(),
            self.options.executable.as_deref(),
            self.options.headless,
        )
    }

    /// The gate posture (the instance launcher shares it).
    #[must_use]
    pub fn posture(&self) -> &GatePosture {
        &self.posture
    }
}

impl BrowserEngine for ChromiumEngine {
    fn open(
        &self,
        request: &OpenRequest,
    ) -> futures_util::future::BoxFuture<'_, Result<Box<dyn BrowserSession>, EngineError>> {
        // Owned before the block: the boxed future may only capture `self` (the trait's
        // elided output lifetime is the receiver's).
        let request = request.clone();

        async move {
            let key = self.launch_key();
            let options = self.options.clone();
            let launch_timeout_ms = request.timeout_ms;

            let lease = self
                .pool
                .acquire(&key, move || {
                    let options = options.clone();

                    async move { launch_chromium_with_timeout(&options, launch_timeout_ms).await }
                        .boxed()
                })
                .await?;

            let browser = Arc::clone(&lease.browser);

            // THE WATCHDOG: the call's timeout is the ceiling; a stalled open is bounded
            // here and its context disposed (the lease drops with the error path).
            match tokio::time::timeout(
                Duration::from_millis(request.timeout_ms),
                open_session(&browser, lease, &request, &self.posture),
            )
            .await
            {
                Ok(Ok(session)) => Ok(Box::new(session) as Box<dyn BrowserSession>),
                Ok(Err(error)) => Err(error),
                Err(_) => Err(EngineError::new(format!(
                    "screenshot could not render the page within {} ms.",
                    request.timeout_ms
                ))),
            }
        }
        .boxed()
    }

    fn shutdown(&self) -> futures_util::future::BoxFuture<'_, ()> {
        async move {
            self.pool.close_all().await;
        }
        .boxed()
    }
}

/// One session's open body: the timeout wrapper plus the failure teardown (cancel the
/// pumps, dispose whatever context exists). The lease is dropped by the caller on error.
async fn open_session(
    browser: &Arc<ChromiumBrowser>,
    lease: Lease<ChromiumBrowser>,
    request: &OpenRequest,
    posture: &GatePosture,
) -> Result<ChromiumSession, EngineError> {
    let cancel = CancellationToken::new();
    let context_slot: Arc<Mutex<Option<BrowserContextId>>> = Arc::new(Mutex::new(None));

    let outcome = tokio::time::timeout(
        Duration::from_millis(request.timeout_ms),
        build_session(browser, request, posture, lease, &cancel, &context_slot),
    )
    .await
    .unwrap_or_else(|_| {
        Err(EngineError::new(format!(
            "screenshot could not render the page within {} ms.",
            request.timeout_ms
        )))
    });

    match outcome {
        Ok(session) => Ok(session),
        Err(error) => {
            cancel.cancel();

            let taken = context_slot
                .lock()
                .map(|mut slot| slot.take())
                .ok()
                .flatten();

            if let Some(context_id) = taken {
                let _ = browser
                    .with_browser(|browser| {
                        async move { browser.dispose_browser_context(context_id).await }.boxed()
                    })
                    .await;
            }

            Err(error)
        }
    }
}

/// Create one anonymous context and deny downloads before any target can use it. The context id
/// is attached to the CDP command explicitly: the browser-level default context is not a substitute.
/// `eventsEnabled` requests download diagnostics when Chromium emits them, but no receipt is invented
/// when a denied attempt produces no CDP event.
async fn create_download_denied_context(
    browser: &ChromiumBrowser,
    open_context: &'static str,
    deny_downloads: &'static str,
    context_slot: Option<&Arc<Mutex<Option<BrowserContextId>>>>,
) -> Result<BrowserContextId, EngineError> {
    let context_slot = context_slot.cloned();
    browser
        .with_browser(|browser| {
            async move {
                let context_id = browser
                    .create_browser_context(Default::default())
                    .await
                    .map_err(|error| cdp_error(open_context, error))?;
                // Publish the id before the fallible denial command so a one-shot open failure
                // still disposes the exact context that Chromium created.
                if let Some(slot) = context_slot {
                    *slot.lock().expect("context slot") = Some(context_id.clone());
                }
                let params = SetDownloadBehaviorParams::builder()
                    .behavior(SetDownloadBehaviorBehavior::Deny)
                    .browser_context_id(context_id.clone())
                    .events_enabled(true)
                    .build()
                    .map_err(|error| cdp_error(deny_downloads, error))?;
                browser
                    .execute(params)
                    .await
                    .map_err(|error| cdp_error(deny_downloads, error))?;
                Ok(context_id)
            }
            .boxed()
        })
        .await
}

/// The build itself: context → page → gate/dialog/popup wiring → viewport → source →
/// settle. Returns the finished session; the caller owns teardown.
#[allow(clippy::too_many_arguments)]
async fn build_session(
    browser: &Arc<ChromiumBrowser>,
    request: &OpenRequest,
    posture: &GatePosture,
    lease: Lease<ChromiumBrowser>,
    cancel: &CancellationToken,
    context_slot: &Arc<Mutex<Option<BrowserContextId>>>,
) -> Result<ChromiumSession, EngineError> {
    let context_id = create_download_denied_context(
        browser,
        "browser could not open a capture context",
        "browser could not deny downloads in the capture context",
        Some(context_slot),
    )
    .await?;

    let page = browser
        .with_browser(|browser| {
            let context_id = context_id.clone();

            async move {
                browser
                    .new_page(
                        CreateTargetParams::builder()
                            .url("about:blank")
                            .browser_context_id(context_id)
                            .build()
                            .map_err(|error| {
                                cdp_error("browser could not build the target params", error)
                            })?,
                    )
                    .await
                    .map_err(|error| cdp_error("browser could not open a capture page", error))
            }
            .boxed()
        })
        .await?;

    // THE GATE (unconditional — spec §6): file mode only for a file source, inside its
    // directory; every other mode refuses every `file:` request.
    let mode = match &request.source {
        PageSource::File(path) => GateMode::File {
            directory: path
                .parent()
                .map(std::path::Path::to_path_buf)
                .unwrap_or_default(),
        },
        _ => GateMode::Url,
    };

    let gate: GateSlot = Arc::new(Mutex::new(Arc::new(RequestGate::new(
        mode,
        "screenshot",
        posture.clone(),
    ))));

    let blocked: BlockedSlot = Arc::new(Mutex::new(None));
    let events: EventSlot = Arc::new(Mutex::new(OperationEvents::default()));
    let dialog_policy: DialogPolicySlot = Arc::new(Mutex::new(DialogPolicy::Dismiss));
    let internal_page_swap = Arc::new(AtomicBool::new(false));
    let keep = Arc::new(Mutex::new(page.target_id().inner().as_str().to_string()));

    let gate_task = install_gate(&page, gate, Arc::clone(&blocked), cancel.clone()).await?;
    let dialog_task =
        install_dialog_dismissal(&page, cancel.clone(), Arc::clone(&events), dialog_policy).await?;
    let popup_task = install_popup_closer(
        Arc::clone(browser),
        keep,
        cancel.clone(),
        Arc::clone(&events),
        internal_page_swap,
    )
    .await?;
    let download_task = install_download_observer(
        Arc::clone(browser),
        page.clone(),
        cancel.clone(),
        Arc::clone(&events),
    )
    .await;

    apply_viewport(&page, &request.viewport).await?;
    apply_color_scheme(&page, request.color_scheme).await?;

    let timeout = Duration::from_millis(request.timeout_ms);

    // THE SOURCE (spec §5 steps 5-7).
    match &request.source {
        PageSource::Url(url) => {
            let _ =
                navigate_and_wait(&page, url, request.wait_until, timeout, cancel, &events).await?;
        }
        PageSource::Html { html, base_url } => {
            let document = match base_url {
                Some(base_url) => inject_base_href(html, base_url),
                None => html.clone(),
            };

            // A FRESH page has never navigated (TS `:2649-2737`): `set_content` runs
            // document.write on it and waits for the resulting navigation itself.
            page.set_content(document)
                .await
                .map_err(|error| cdp_error("screenshot could not render the html source", error))?;
        }
        PageSource::File(path) => {
            file_source_within(&path.to_string_lossy()).map_err(EngineError::new)?;
            assert_file_source_readable("screenshot", path)?;

            let _ = navigate_and_wait(
                &page,
                &file_url_of(path),
                request.wait_until,
                timeout,
                cancel,
                &events,
            )
            .await?;
        }
    }

    let mut tasks = vec![gate_task, dialog_task, popup_task];
    if let Some(task) = download_task {
        tasks.push(task);
    }

    Ok(ChromiumSession {
        page,
        lease: Mutex::new(Some(lease)),
        context_id: Some(context_id),
        tasks: Mutex::new(tasks),
        cancel: cancel.clone(),
        closed: AtomicBool::new(false),
        viewport: Arc::new(Mutex::new(request.viewport)),
        timeout_ms: request.timeout_ms,
        blocked,
        events,
    })
}

// ---------------------------------------------------------------------------
// The instance handles (C): one dedicated browser per instance, never shared
// ---------------------------------------------------------------------------

/// The live scope of one instance: the safe (url) scope, or a file grant (TS
/// `LiveSourceScope`, `playwright.ts:2333`). Every source change REPLACES it.
#[derive(Debug, Clone, PartialEq, Eq)]
enum GateScope {
    /// No file reach.
    Url,
    /// The granted directory.
    File(std::path::PathBuf),
}

/// The owned shape of a [`PageSource`] for the handle's async blocks (a borrow of the
/// caller's source cannot live inside a `BoxFuture<'_>` tied to the receiver).
enum OwnedSource {
    /// Raw HTML + optional base URL.
    Html(String, Option<String>),
    /// A local file.
    File(std::path::PathBuf),
    /// A url (refused by `navigate_source`).
    Url,
}

/// Per-page CDP state shared by a selection adapter and the instance ledger. The browser and
/// browser context are owned by [`ChromiumInstanceCore`], so every page shares cookies and the
/// same SSRF/file-gate posture while retaining independent operation/navigation state.
struct ChromiumPageParts {
    id: String,
    page: Arc<Mutex<Page>>,
    scope: Arc<Mutex<GateScope>>,
    gate: GateSlot,
    blocked: BlockedSlot,
    events: EventSlot,
    dialog_policy: DialogPolicySlot,
    navigation: NavigationSlot,
    tasks: Arc<Mutex<Vec<tokio::task::JoinHandle<()>>>>,
    viewport: Arc<Mutex<ViewportSpec>>,
    keep: Arc<Mutex<String>>,
    /// Latest S10 new-document initializer for this stable page; replacement loads remove the old
    /// identifier before registering the new script.
    state_script: Mutex<Option<ScriptIdentifier>>,
    closed: Arc<AtomicBool>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TargetExistence {
    Present,
    Absent,
    Unknown,
}

/// Exact target attribution for popup suppression. `internal` owns engine-created targets;
/// `closing` retains attribution after ledger removal until destruction is confirmed.
#[derive(Default)]
struct TargetAttribution {
    internal: HashSet<String>,
    closing: HashSet<String>,
}

impl TargetAttribution {
    fn mark_closing(&mut self, target: &str) {
        self.closing.insert(target.to_string());
    }

    fn mark_destroyed(&mut self, target: &str) {
        self.internal.remove(target);
        self.closing.remove(target);
    }

    fn suppressed(&self, target: &str) -> bool {
        self.internal.contains(target) || self.closing.contains(target)
    }

    fn is_closing(&self, target: &str) -> bool {
        self.closing.contains(target)
    }

    /// Apply one existence observation. Present and unknown retain suppression; only Absent retires
    /// both internal and closing ownership.
    fn note_existence(&mut self, target: &str, existence: TargetExistence) -> bool {
        if existence == TargetExistence::Absent {
            self.mark_destroyed(target);
        }
        self.suppressed(target)
    }

    fn clear(&mut self) {
        self.internal.clear();
        self.closing.clear();
    }
}

/// One dedicated browser/context and its stable page ledger.
struct ChromiumInstanceCore {
    browser: Arc<ChromiumBrowser>,
    context_id: BrowserContextId,
    safe_gate: Arc<RequestGate>,
    posture: GatePosture,
    file_gates: Arc<Mutex<HashMap<String, Arc<RequestGate>>>>,
    pages: PageRegistry<ChromiumPageParts>,
    popup_posture: Mutex<PopupPosture>,
    popup_opened: Mutex<Vec<PopupOpened>>,
    active_events: Mutex<Option<EventSlot>>,
    /// Exact internal/closing target attribution, retained until Target.targetDestroyed confirms
    /// teardown. Closing targets remain suppressed even after their ledger entry is removed.
    targets: Mutex<TargetAttribution>,
    /// Serializes Target.createTarget response publication/reconciliation with popup registration.
    internal_creation: Arc<tokio::sync::Mutex<()>>,
    /// Number of creates whose exact identity is not yet published/reconciled. Keep-mode children
    /// wait for this count instead of racing a just-aborted create task.
    internal_pending: AtomicUsize,
    internal_creation_done: Arc<tokio::sync::Notify>,
    /// Lifecycle-owned close and create-reconciliation children for this instance.
    cleanup_tasks: Arc<OwnedTaskRegistry>,
    /// Instance-lifetime event managers (notably the popup manager). Individual page teardown must
    /// never abort these tasks while another page survives.
    instance_tasks: Mutex<Vec<tokio::task::JoinHandle<()>>>,
    /// S8 rings are shared by every selection adapter and page in this one instance.
    observability: Arc<BrowserObservability>,
    /// Latest S10 initializer source, installed into pages opened after a load as well as pages
    /// already live at load time.
    origin_script: Mutex<Option<String>>,
    cancel: CancellationToken,
    closed: AtomicBool,
    remote_filesystem: bool,
    timeout_ms: u64,
}

impl ChromiumInstanceCore {
    /// Attribute a target to its asynchronous close before removing any ledger/internal marker.
    /// The popup manager checks this set until the destruction event or a bounded gone-target probe.
    fn mark_target_closing(&self, target: &str) {
        if let Ok(mut targets) = self.targets.lock() {
            targets.mark_closing(target);
        }
    }

    fn mark_target_internal(&self, target: &str) {
        if let Ok(mut targets) = self.targets.lock() {
            targets.internal.insert(target.to_string());
        }
    }

    fn target_is_closing(&self, target: &str) -> bool {
        self.targets
            .lock()
            .map(|targets| targets.is_closing(target))
            .unwrap_or(false)
    }

    fn note_target_existence(&self, target: &str, existence: TargetExistence) -> bool {
        self.targets
            .lock()
            .map(|mut targets| targets.note_existence(target, existence))
            .unwrap_or(false)
    }

    /// Retire exact attribution only after Chrome confirms that the target is gone.
    fn mark_target_destroyed(&self, target: &str) {
        if let Ok(mut targets) = self.targets.lock() {
            targets.mark_destroyed(target);
        }
    }

    /// Best-effort page teardown without disposing the shared context.
    async fn close_parts(&self, parts: Arc<ChromiumPageParts>) {
        parts.closed.store(true, Ordering::Release);
        let tasks = parts
            .tasks
            .lock()
            .map(|mut tasks| tasks.drain(..).collect::<Vec<_>>())
            .unwrap_or_default();
        abort_and_join_tasks(tasks).await;
        let page = parts.page.lock().map(|page| page.clone()).ok();
        if let Some(page) = page {
            let target = page.target_id().inner().as_str().to_string();
            self.mark_target_closing(&target);
            let _ = tokio::time::timeout(Duration::from_secs(5), page.close()).await;
        }
    }

    /// Close every page, then the one context and the one dedicated browser owned by the instance.
    async fn close_instance(&self) {
        if self.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        self.cancel.cancel();
        // No close/reconciliation child may outlive instance teardown. Page teardown below uses
        // its own bounded CDP close path after these lifecycle-owned children are joined.
        self.cleanup_tasks.finish().await;
        let instance_tasks = self
            .instance_tasks
            .lock()
            .map(|mut tasks| tasks.drain(..).collect::<Vec<_>>())
            .unwrap_or_default();
        abort_and_join_tasks(instance_tasks).await;
        for parts in self.pages.clear() {
            self.close_parts(parts).await;
        }
        // OpenPageCleanup may have registered its drained page tasks during the loop above.
        self.cleanup_tasks.finish().await;
        if let Ok(mut targets) = self.targets.lock() {
            targets.clear();
        }
        let context_id = self.context_id.clone();
        let _ = self
            .browser
            .with_browser(|browser| {
                async move { browser.dispose_browser_context(context_id).await }.boxed()
            })
            .await;
        Arc::clone(&self.browser).close_quiet().await;
    }

    /// Remove one stable page and apply primary promotion/last-close semantics atomically in the
    /// identity ledger before performing best-effort CDP teardown.
    async fn close_page(&self, page_id: &str) -> Result<PageCloseOutcome, EngineError> {
        if self.closed.load(Ordering::Acquire) {
            return Err(EngineError::new("browser instance is closed."));
        }
        let target = self.pages.get(page_id).ok().and_then(|parts| {
            parts
                .page
                .lock()
                .ok()
                .map(|page| page.target_id().inner().as_str().to_string())
        });
        if let Some(target) = target.as_deref() {
            self.mark_target_closing(target);
        }
        let removal = match self.pages.remove(page_id) {
            Ok(removal) => removal,
            Err(error) => {
                // Selection/close refusal did not start teardown; do not leave a stale closing marker.
                if let (Some(target), Ok(mut targets)) = (target.as_deref(), self.targets.lock()) {
                    targets.closing.remove(target);
                }
                return Err(PageLookupError::into_engine_error(error));
            }
        };
        self.close_parts(Arc::clone(&removal.removed)).await;
        if removal.instance_closed {
            self.close_instance().await;
        }
        Ok(PageCloseOutcome {
            page_id: removal.page_id,
            primary_page_id: removal.primary_page_id,
            instance_closed: removal.instance_closed,
        })
    }
}

/// Abort every not-yet-committed event pump on error or caller cancellation. Committing drains the
/// vector into the page's instance-lifetime task list, leaving this guard empty and harmless.
#[derive(Default)]
struct AbortTasksOnDrop(Vec<tokio::task::JoinHandle<()>>);

impl AbortTasksOnDrop {
    fn push(&mut self, task: tokio::task::JoinHandle<()>) {
        self.0.push(task);
    }
}

impl Drop for AbortTasksOnDrop {
    fn drop(&mut self) {
        for task in self.0.drain(..) {
            task.abort();
        }
    }
}

/// Fetch only page targets belonging to this instance's exact browser context. The context filter
/// is essential: a browser-wide target diff must never suppress another context's popup.
async fn fetch_context_target_infos(
    core: &ChromiumInstanceCore,
) -> Result<Vec<TargetInfo>, EngineError> {
    let context_id = core.context_id.clone();
    core.browser
        .with_browser(|browser| {
            async move {
                // Use the raw CDP command rather than Browser::fetch_targets: the latter also
                // recreates target objects and attaches sessions, which invalidates existing live
                // Page handles during openPage. Reconciliation must be read-only.
                let response = browser
                    .execute(GetTargetsParams { filter: None })
                    .await
                    .map_err(|error| cdp_error("browser could not reconcile targets", error))?;
                Ok(response
                    .result
                    .target_infos
                    .into_iter()
                    .filter(|info| {
                        info.r#type == "page"
                            && info.browser_context_id.as_ref() == Some(&context_id)
                    })
                    .collect())
            }
            .boxed()
        })
        .await
}

/// Reconcile blank, opener-less internal targets against the pre-create set. A lost createTarget
/// response can therefore still yield exact new IDs without suppressing unrelated popups.
fn new_internal_candidates(
    before: Option<&HashSet<String>>,
    infos: &[TargetInfo],
) -> Vec<TargetId> {
    infos
        .iter()
        .filter(|info| {
            let key = info.target_id.inner().as_str();
            info.opener_id.is_none()
                && (info.url.is_empty() || info.url == "about:blank")
                && before.map_or(true, |before| !before.contains(key))
        })
        .map(|info| info.target_id.clone())
        .collect()
}

fn finish_internal_creation(core: &ChromiumInstanceCore, pending: &AtomicBool) {
    if pending.swap(false, Ordering::AcqRel) {
        core.internal_pending.fetch_sub(1, Ordering::AcqRel);
        core.internal_creation_done.notify_waiters();
    }
}

struct InternalPendingGuard {
    core: Arc<ChromiumInstanceCore>,
    pending: Arc<AtomicBool>,
    retain: bool,
}

impl Drop for InternalPendingGuard {
    fn drop(&mut self) {
        if !self.retain {
            finish_internal_creation(&self.core, &self.pending);
        }
    }
}

/// Wait for exact createTarget publication/reconciliation without adopting an ambiguous target.
/// The wait is bounded; timeout refuses adoption rather than guessing identity.
async fn wait_for_internal_creation(core: &ChromiumInstanceCore) -> bool {
    let wait = async {
        while core.internal_pending.load(Ordering::Acquire) > 0 {
            let notified = core.internal_creation_done.notified();
            tokio::select! {
                _ = core.cancel.cancelled() => return false,
                _ = notified => {}
            }
        }
        true
    };
    tokio::time::timeout(Duration::from_secs(5), wait)
        .await
        .unwrap_or(false)
}

/// Abort and join a drained page-task list with a hard bound. The vector is owned by the caller
/// before the first await, so no std mutex guard crosses teardown.
async fn abort_and_join_tasks(tasks: Vec<tokio::task::JoinHandle<()>>) {
    for task in &tasks {
        task.abort();
    }
    let join = async {
        for task in tasks {
            let _ = task.await;
        }
    };
    let _ = tokio::time::timeout(Duration::from_secs(1), join).await;
}

/// One internally-created CDP target with cancellation-safe ownership. Target.createTarget is
/// spawned independently so dropping the caller cannot abandon a response that has already created
/// a target: Drop waits only for a bounded response in cleanup and closes the exact target id.
struct InternalTargetCreation {
    core: Arc<ChromiumInstanceCore>,
    creation:
        Arc<tokio::sync::Mutex<Option<tokio::task::JoinHandle<Result<TargetId, EngineError>>>>>,
    /// Cloneable abort handle remains usable even if the creation mutex is contended during Drop.
    abort: tokio::task::AbortHandle,
    /// Pre-create target IDs in the exact context, or None when the baseline probe was unavailable.
    before: Arc<Mutex<Option<HashSet<String>>>>,
    /// Shared with the creation task so response publication and Drop reconciliation complete the
    /// pending gate exactly once.
    response_pending: Arc<AtomicBool>,
    target: Arc<Mutex<Option<TargetId>>>,
    armed: AtomicBool,
}

impl InternalTargetCreation {
    fn new(core: Arc<ChromiumInstanceCore>, context_id: BrowserContextId) -> Self {
        core.internal_pending.fetch_add(1, Ordering::AcqRel);
        let response_pending = Arc::new(AtomicBool::new(true));
        let target: Arc<Mutex<Option<TargetId>>> = Arc::new(Mutex::new(None));
        let before: Arc<Mutex<Option<HashSet<String>>>> = Arc::new(Mutex::new(None));
        let creation: Arc<
            tokio::sync::Mutex<Option<tokio::task::JoinHandle<Result<TargetId, EngineError>>>>,
        > = Arc::new(tokio::sync::Mutex::new(None));
        let task_core = Arc::clone(&core);
        let task_target = Arc::clone(&target);
        let task_before = Arc::clone(&before);
        let task_response_pending = Arc::clone(&response_pending);
        let handle = tokio::spawn(async move {
            // Serialize response publication with popup registration. The baseline is captured in
            // the same exact context before Target.createTarget is issued.
            let _creation_guard = task_core.internal_creation.lock().await;
            let baseline = fetch_context_target_infos(&task_core).await.ok();
            if let Ok(mut slot) = task_before.lock() {
                *slot = baseline.map(|infos| {
                    infos
                        .into_iter()
                        .map(|info| info.target_id.inner().as_str().to_string())
                        .collect()
                });
            }
            task_core
                .browser
                .with_browser(|browser| {
                    let core = Arc::clone(&task_core);
                    let target = Arc::clone(&task_target);
                    async move {
                        let response = browser
                            .execute(
                                CreateTargetParams::builder()
                                    .url("about:blank")
                                    .browser_context_id(context_id)
                                    .build()
                                    .map_err(|error| {
                                        cdp_error(
                                            "browser could not build the target params",
                                            error,
                                        )
                                    })?,
                            )
                            .await
                            .map_err(|error| {
                                cdp_error("browser could not open an instance page", error)
                            })?;
                        let target_id = response.result.target_id;
                        let key = target_id.inner().as_str().to_string();
                        if let Ok(mut slot) = target.lock() {
                            *slot = Some(target_id.clone());
                        }
                        // Publish the exact id immediately after the CDP response, before page setup
                        // can yield again. Popup handling can then suppress only this target.
                        core.mark_target_internal(&key);
                        finish_internal_creation(&core, &task_response_pending);
                        Ok(target_id)
                    }
                    .boxed()
                })
                .await
        });
        let abort = handle.abort_handle();
        *creation
            .try_lock()
            .expect("new internal target creation slot is unlocked") = Some(handle);
        Self {
            core,
            creation,
            abort,
            before,
            response_pending,
            target,
            armed: AtomicBool::new(true),
        }
    }

    async fn target(&self) -> Result<TargetId, EngineError> {
        let mut slot =
            match tokio::time::timeout(Duration::from_secs(5), self.creation.lock()).await {
                Ok(slot) => slot,
                Err(_) => {
                    self.abort.abort();
                    return Err(EngineError::new(
                        "browser target creation timed out after 5000 ms.",
                    ));
                }
            };
        let handle = slot.as_mut().ok_or_else(|| {
            EngineError::new("browser internal target creation is no longer available.")
        })?;
        let result = match tokio::time::timeout(Duration::from_secs(5), &mut *handle).await {
            Ok(Ok(result)) => result,
            Ok(Err(error)) => Err(EngineError::new(format!(
                "browser target creation task failed: {error}."
            ))),
            Err(_) => {
                // Abort and join the command receiver before returning. Drop's reconciliation can
                // then inspect the exact context without racing a still-running create task.
                handle.abort();
                let _ = tokio::time::timeout(Duration::from_secs(1), &mut *handle).await;
                Err(EngineError::new(
                    "browser target creation timed out after 5000 ms.",
                ))
            }
        };
        // A JoinHandle is single-consumer. Remove the completed/aborted handle so cancellation
        // cleanup can close the published target id without polling the same task a second time.
        slot.take();
        result
    }

    /// Resolve the exact target after creation. Retries cover TargetCreated arriving just before
    /// chromiumoxide's page-map insertion; cancellation still closes the target by id meanwhile.
    async fn page(&self, target_id: &TargetId) -> Result<Page, EngineError> {
        for _ in 0..20 {
            let target_id = target_id.clone();
            let probe = tokio::select! {
                _ = self.core.cancel.cancelled() => {
                    return Err(EngineError::new("browser target creation was cancelled."));
                }
                probe = tokio::time::timeout(
                    Duration::from_millis(250),
                    self.core.browser.with_browser(|browser| {
                        async move { browser.get_page(target_id).await }.boxed()
                    }),
                ) => probe,
            };
            if let Ok(Ok(page)) = probe {
                return Ok(page);
            }
            tokio::select! {
                _ = self.core.cancel.cancelled() => {
                    return Err(EngineError::new("browser target creation was cancelled."));
                }
                _ = tokio::time::sleep(Duration::from_millis(25)) => {}
            }
        }
        Err(EngineError::new(
            "browser could not attach to the newly created instance page.",
        ))
    }

    fn disarm(&self) {
        self.armed.store(false, Ordering::Release);
        finish_internal_creation(&self.core, &self.response_pending);
    }
}

/// Reconcile a caller-dropped createTarget after its response was lost. The pre/post target diff is
/// restricted to this context and to blank opener-less internal candidates; popup targets with an
/// opener never enter this path.
async fn reconcile_internal_creation(
    core: Arc<ChromiumInstanceCore>,
    creation: Arc<
        tokio::sync::Mutex<Option<tokio::task::JoinHandle<Result<TargetId, EngineError>>>>,
    >,
    abort: tokio::task::AbortHandle,
    before: Arc<Mutex<Option<HashSet<String>>>>,
    response_pending: Arc<AtomicBool>,
    target: Arc<Mutex<Option<TargetId>>>,
) {
    let mut pending_guard = InternalPendingGuard {
        core: Arc::clone(&core),
        pending: response_pending,
        retain: true,
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let handle = {
        let slot = tokio::select! {
            _ = core.cancel.cancelled() => return,
            slot = tokio::time::timeout_at(deadline, creation.lock()) => slot,
        };
        match slot {
            Ok(mut slot) => slot.take(),
            Err(_) => {
                abort.abort();
                None
            }
        }
    };
    if let Some(mut handle) = handle {
        let completed = tokio::select! {
            _ = core.cancel.cancelled() => return,
            completed = tokio::time::timeout_at(deadline, &mut handle) => completed,
        };
        if completed.is_err() {
            handle.abort();
            abort.abort();
            let _ = tokio::time::timeout(Duration::from_secs(1), &mut handle).await;
        }
    }

    // Popup registration uses this lock too. If it cannot be acquired, retain the published exact
    // target when known and leave an unresolved creation conservative rather than adopting it.
    let _creation_guard = tokio::select! {
        _ = core.cancel.cancelled() => return,
        guard = tokio::time::timeout_at(deadline, core.internal_creation.lock()) => guard,
    };
    let Ok(_creation_guard) = _creation_guard else {
        abort.abort();
        if let Some(target_id) = target.lock().ok().and_then(|target| target.clone()) {
            core.mark_target_internal(target_id.inner().as_str());
            pending_guard.retain = false;
            spawn_target_close(Arc::clone(&core), target_id);
        }
        return;
    };

    if let Some(target_id) = target.lock().ok().and_then(|target| target.clone()) {
        core.mark_target_internal(target_id.inner().as_str());
        pending_guard.retain = false;
        spawn_target_close(Arc::clone(&core), target_id);
        return;
    }

    let baseline = before.lock().ok().and_then(|before| before.clone());
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() || core.cancel.is_cancelled() {
            return;
        }
        let infos = tokio::select! {
            _ = core.cancel.cancelled() => return,
            infos = tokio::time::timeout_at(deadline, fetch_context_target_infos(&core)) => infos,
        };
        if let Ok(Ok(infos)) = infos {
            let candidates = new_internal_candidates(baseline.as_ref(), &infos);
            if !candidates.is_empty() {
                // With a baseline every candidate is new. Without one, only a single candidate is
                // closed; multiple ambiguous candidates remain exactly suppressed, never adopted.
                pending_guard.retain = false;
                let close_candidates = baseline.is_some() || candidates.len() == 1;
                for target_id in candidates {
                    let key = target_id.inner().as_str().to_string();
                    core.mark_target_internal(&key);
                    core.mark_target_closing(&key);
                    if close_candidates {
                        spawn_target_close(Arc::clone(&core), target_id);
                    }
                }
                return;
            }
        }
        let pause = remaining.min(Duration::from_millis(25));
        tokio::select! {
            _ = core.cancel.cancelled() => return,
            _ = tokio::time::sleep(pause) => {}
        }
    }
}

impl Drop for InternalTargetCreation {
    fn drop(&mut self) {
        if self.armed.swap(false, Ordering::AcqRel) {
            let core = Arc::clone(&self.core);
            let creation = Arc::clone(&self.creation);
            let abort = self.abort.clone();
            let before = Arc::clone(&self.before);
            let response_pending = Arc::clone(&self.response_pending);
            let target = Arc::clone(&self.target);
            let key = format!("create:{:p}", Arc::as_ptr(&self.creation));
            let cleanup_tasks = Arc::clone(&core.cleanup_tasks);
            cleanup_tasks.spawn(key, async move {
                reconcile_internal_creation(
                    core,
                    creation,
                    abort,
                    before,
                    response_pending,
                    target,
                )
                .await;
            });
        }
    }
}

/// Registry-entry half of openPage cleanup. The ledger id is published synchronously immediately
/// after insertion so Drop can free the page cap slot even when CDP close must finish in background.
struct OpenPageCleanup {
    creation: InternalTargetCreation,
    page_id: Arc<Mutex<Option<String>>>,
    parts: Arc<Mutex<Option<Arc<ChromiumPageParts>>>>,
    armed: AtomicBool,
}

impl OpenPageCleanup {
    fn new(core: Arc<ChromiumInstanceCore>, context_id: BrowserContextId) -> Self {
        Self {
            creation: InternalTargetCreation::new(core, context_id),
            page_id: Arc::new(Mutex::new(None)),
            parts: Arc::new(Mutex::new(None)),
            armed: AtomicBool::new(true),
        }
    }

    fn record_parts(&self, page_id: String, parts: Arc<ChromiumPageParts>) {
        if let Ok(mut slot) = self.page_id.lock() {
            *slot = Some(page_id);
        }
        if let Ok(mut slot) = self.parts.lock() {
            *slot = Some(parts);
        }
    }

    fn disarm(&self) {
        self.armed.store(false, Ordering::Release);
        self.creation.disarm();
    }
}

impl Drop for OpenPageCleanup {
    fn drop(&mut self) {
        if !self.armed.swap(false, Ordering::AcqRel) {
            return;
        }
        let core = Arc::clone(&self.creation.core);
        let closing_target = self.parts.lock().ok().and_then(|slot| {
            slot.as_ref().and_then(|parts| {
                parts
                    .page
                    .lock()
                    .ok()
                    .map(|page| page.target_id().inner().as_str().to_string())
            })
        });
        if let Some(target) = closing_target {
            core.mark_target_closing(&target);
        }
        if let Some(page_id) = self.page_id.lock().ok().and_then(|mut slot| slot.take()) {
            let _ = core.pages.remove(&page_id);
        }
        if let Some(parts) = self.parts.lock().ok().and_then(|mut slot| slot.take()) {
            parts.closed.store(true, Ordering::Release);
            let tasks = parts
                .tasks
                .lock()
                .map(|mut tasks| tasks.drain(..).collect::<Vec<_>>())
                .unwrap_or_default();
            let key = format!("page-tasks:{:p}", Arc::as_ptr(&parts));
            let cleanup_tasks = Arc::clone(&core.cleanup_tasks);
            cleanup_tasks.spawn(key, async move {
                abort_and_join_tasks(tasks).await;
            });
        }
        // InternalTargetCreation's Drop then awaits/closes the exact CDP target.
    }
}

/// One instance's handle: context + the CURRENT page (a moving target — the html swap
/// replaces it) + the scope state + the per-op refusal window.
pub struct ChromiumInstanceHandle {
    core: Arc<ChromiumInstanceCore>,
    parts: Arc<ChromiumPageParts>,
    page_id: String,
    root: bool,
    browser: Arc<ChromiumBrowser>,
    context_id: BrowserContextId,
    page: Arc<Mutex<Page>>,
    scope: Arc<Mutex<GateScope>>,
    gate: GateSlot,
    safe_gate: Arc<RequestGate>,
    posture: GatePosture,
    file_gates: Arc<Mutex<HashMap<String, Arc<RequestGate>>>>,
    blocked: BlockedSlot,
    events: EventSlot,
    dialog_policy: DialogPolicySlot,
    navigation: NavigationSlot,
    tasks: Arc<Mutex<Vec<tokio::task::JoinHandle<()>>>>,
    cancel: CancellationToken,
    closed: Arc<AtomicBool>,
    keep: Arc<Mutex<String>>,
    /// The current geometry (W4/S6): capture rungs re-apply it and live resize updates it.
    viewport: Arc<Mutex<ViewportSpec>>,
    /// The launch op timeout (W4): the ceiling the instance page's `settle` bounds its
    /// waits with (the interaction verbs take their own per-call ceiling).
    timeout_ms: u64,
    /// A connected remote browser owns a different filesystem namespace; local upload paths
    /// must never be silently reinterpreted there.
    remote_filesystem: bool,
}

impl ChromiumInstanceHandle {
    fn stored_viewport(&self) -> ViewportSpec {
        self.viewport
            .lock()
            .map(|viewport| *viewport)
            .unwrap_or_default()
    }

    /// Build a selection adapter over an existing ledger entry. All fields are Arc clones of the
    /// same per-page state, so capture/interaction/history callers cannot diverge from the list.
    fn from_parts(
        core: Arc<ChromiumInstanceCore>,
        parts: Arc<ChromiumPageParts>,
        root: bool,
    ) -> Self {
        Self {
            page_id: parts.id.clone(),
            browser: Arc::clone(&core.browser),
            context_id: core.context_id.clone(),
            page: Arc::clone(&parts.page),
            scope: Arc::clone(&parts.scope),
            gate: Arc::clone(&parts.gate),
            safe_gate: Arc::clone(&core.safe_gate),
            posture: core.posture.clone(),
            file_gates: Arc::clone(&core.file_gates),
            blocked: Arc::clone(&parts.blocked),
            events: Arc::clone(&parts.events),
            dialog_policy: Arc::clone(&parts.dialog_policy),
            navigation: Arc::clone(&parts.navigation),
            tasks: Arc::clone(&parts.tasks),
            cancel: core.cancel.clone(),
            closed: Arc::clone(&parts.closed),
            keep: Arc::clone(&parts.keep),
            viewport: Arc::clone(&parts.viewport),
            timeout_ms: core.timeout_ms,
            remote_filesystem: core.remote_filesystem,
            core,
            parts,
            root,
        }
    }

    /// THE PER-OP WINDOW (TS `beginOp`): every verb clears the refusal window when it
    /// starts, so a subresource refused during an earlier call is never blamed on a later
    /// one; `blocked_navigation()` is what the registry reads AFTER the verb resolves.
    fn begin_op(&self) {
        if let Ok(mut opened) = self.core.popup_opened.lock() {
            opened.clear();
        }
        if let Ok(mut active) = self.core.active_events.lock() {
            *active = Some(Arc::clone(&self.events));
        }
        if let Ok(mut blocked) = self.blocked.lock() {
            *blocked = None;
        }
        if let Ok(mut events) = self.events.lock() {
            *events = OperationEvents::default();
        }
        if let Ok(mut policy) = self.dialog_policy.lock() {
            *policy = DialogPolicy::Dismiss;
        }
        reset_navigation(&self.navigation);
    }

    /// Install the requested policy only after `begin_op` has cleared the previous operation.
    fn install_dialog_policy(&self, dialog: DialogPolicy) {
        if let Ok(mut policy) = self.dialog_policy.lock() {
            *policy = dialog;
        }
    }

    /// Settle an already-loaded page without requiring it to be the handle's current ledger page.
    /// HTML replacement uses this on the fresh target before committing the swap.
    async fn settle_loaded_page(&self, page: &Page, delay_ms: u64) -> Result<(), EngineError> {
        disable_animations(page).await?;
        let _ = page.evaluate(SETTLEMENT_SCRIPT).await;
        if !delay_elapsed(&self.cancel, delay_ms).await {
            return Err(EngineError::new("browser instance settle was cancelled."));
        }
        Ok(())
    }

    /// Render HTML into the already-fresh target allocated by openPage. Unlike navigate's HTML
    /// replacement, no second target is needed: create_instance_page has already inherited and
    /// applied the opener viewport to this exact target before this method yields.
    async fn render_open_page_html(
        &self,
        html: String,
        base_url: Option<String>,
    ) -> Result<(), EngineError> {
        self.begin_op();
        self.install_dialog_policy(DialogPolicy::Dismiss);
        *self.scope.lock().expect("scope") = GateScope::Url;
        self.sync_gate();
        let page = self.live_page()?;
        let document = match base_url {
            Some(base_url) => inject_base_href(&html, &base_url),
            None => html,
        };
        page.set_content(document).await.map_err(|error| {
            cdp_error("browser could not render the injected html source", error)
        })?;
        self.settle_loaded_page(&page, 0).await?;
        navigation_explicitly_finished(&self.navigation, "about:blank".to_string());
        Ok(())
    }

    /// Shared explicit/focused typing leg. The optional selector preserves old `type_into`
    /// behavior; `None` deliberately performs no focus or scroll operation.
    async fn type_text_inner(
        &self,
        selector: Option<String>,
        text: String,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> Result<(), InteractionFailure> {
        let deadline = OperationDeadline::new(timeout_ms);
        self.begin_op();
        if let Ok(mut policy) = self.dialog_policy.lock() {
            *policy = dialog;
        }
        if deadline.is_expired() {
            return Err(deadline.interaction_timeout());
        }

        let page = self.live_page().map_err(InteractionFailure::Other)?;
        if let Some(selector) = selector.as_deref() {
            focus_and_wait(&page, selector, &deadline, true).await?;
        }
        let plan = text_event_plan(&text).map_err(InteractionFailure::Other)?;
        within_deadline(&deadline, dispatch_key_plan(&page, &plan)).await?
    }

    /// Dispatch one history operation on this page's own joint session history. The existing
    /// Fetch gate remains installed, so file and same-origin restrictions are not bypassed.
    async fn history_action(
        &self,
        action: super::history::HistoryAction,
        timeout_ms: u64,
    ) -> Result<(), EngineError> {
        self.begin_op();
        let page = self.live_page()?;
        match action {
            super::history::HistoryAction::Back | super::history::HistoryAction::Forward => {
                let history = page
                    .execute(GetNavigationHistoryParams::default())
                    .await
                    .map_err(|error| cdp_error("browser could not read the page history", error))?
                    .result;
                let forward = action == super::history::HistoryAction::Forward;
                let target_index = if forward {
                    history.current_index.checked_add(1)
                } else {
                    history.current_index.checked_sub(1)
                };
                let target_index = target_index.and_then(|index| usize::try_from(index).ok());
                let entry = target_index
                    .and_then(|index| history.entries.get(index))
                    .ok_or_else(|| {
                        EngineError::new(format!(
                            "browser page \"{}\" has no {} history.",
                            self.page_id,
                            if forward { "forward" } else { "back" }
                        ))
                    })?;
                let entry_id = entry.id;
                let target_url = entry.url.clone();
                if let Ok(mut current) = self.navigation.lock() {
                    current.state.pending = true;
                    current.state.committed = false;
                    current.state.url = Some(target_url);
                }
                page.execute(NavigateToHistoryEntryParams::new(entry_id))
                    .await
                    .map_err(|error| {
                        cdp_error("browser could not perform the history operation", error)
                    })?;
            }
            super::history::HistoryAction::Reload => {
                // Reload is a CDP command rather than a JavaScript evaluation: the execution
                // context may be destroyed as the old document unloads.
                let url = page
                    .url()
                    .await
                    .ok()
                    .flatten()
                    .unwrap_or_else(|| "about:blank".to_string());
                if let Ok(mut current) = self.navigation.lock() {
                    current.state.pending = true;
                    current.state.committed = false;
                    current.state.url = Some(url);
                }
                page.execute(ReloadParams::default())
                    .await
                    .map_err(|error| cdp_error("browser could not reload the page", error))?;
            }
        }
        self.wait_for_navigation(Duration::from_millis(timeout_ms))
            .await;
        let navigation = navigation_snapshot(&self.navigation);
        if navigation.pending {
            // The bounded wait expired mid-unload. Do not read or mark the old document as the
            // settled result; the registry will emit its truthful `navigating` receipt.
            return Ok(());
        }
        let url = page
            .url()
            .await
            .ok()
            .flatten()
            .unwrap_or_else(|| "about:blank".to_string());
        if navigation.committed {
            navigation_explicitly_finished(&self.navigation, url);
        } else if let Ok(mut current) = self.navigation.lock() {
            // No commit was observed. Keep the receipt conservative instead of inventing a
            // settled title/url from a document that may still be unloading.
            current.state.pending = true;
            current.state.committed = false;
            current.state.url = Some(url);
        }
        Ok(())
    }

    /// The recorded refusal, if the current operation has one.
    fn blocked_now(&self) -> Option<String> {
        self.blocked.lock().ok().and_then(|blocked| blocked.clone())
    }

    /// The gate for the CURRENT scope: the safe gate for non-file schemes and for the
    /// url scope, the per-directory file gate inside a file grant (TS `decide` +
    /// `fileGateFor`, `:2496-2549`, minus the frame attribution the divergence records).
    fn gate_for(&self, scope: &GateScope) -> Arc<RequestGate> {
        match scope {
            GateScope::Url => Arc::clone(&self.safe_gate),
            GateScope::File(directory) => {
                let key = directory.to_string_lossy().into_owned();

                if let Ok(mut gates) = self.file_gates.lock() {
                    if let Some(gate) = gates.get(&key) {
                        return Arc::clone(gate);
                    }

                    let gate = Arc::new(RequestGate::new(
                        GateMode::File {
                            directory: directory.clone(),
                        },
                        "browser",
                        self.posture.clone(),
                    ));

                    gates.insert(key, Arc::clone(&gate));

                    gate
                } else {
                    Arc::clone(&self.safe_gate)
                }
            }
        }
    }

    /// Swap the gate slot to the current scope (called after every scope change).
    fn sync_gate(&self) {
        let scope = self
            .scope
            .lock()
            .map(|scope| scope.clone())
            .unwrap_or(GateScope::Url);

        let gate = self.gate_for(&scope);

        if let Ok(mut slot) = self.gate.lock() {
            *slot = gate;
        }
    }

    /// The current page, or the "no live page" sentence (TS `livePage`).
    fn live_page(&self) -> Result<Page, EngineError> {
        if self.closed.load(Ordering::Acquire) || self.core.closed.load(Ordering::Acquire) {
            return Err(EngineError::new(
                "browser has no live page: this instance is no longer open.",
            ));
        }
        self.page.lock().map(|page| page.clone()).map_err(|_| {
            EngineError::new("browser has no live page: this instance is no longer open.")
        })
    }

    /// page → context → browser, each best-effort (TS `closeQuietly`). The core owns the
    /// context-wide teardown so a selection adapter cannot accidentally close only its page when
    /// the registry kills the instance.
    async fn close_inner(&self) {
        self.core.close_instance().await;
    }
}

/// Replace one page's S10 initializer and apply it to the current document. The same CDP script is
/// retained for subsequent navigations; `runImmediately` stays false so this explicit evaluation
/// is the only current-document pass.
async fn install_origin_initializer(
    page: &Page,
    parts: &ChromiumPageParts,
    source: Option<&str>,
) -> Result<bool, EngineError> {
    let previous = parts
        .state_script
        .lock()
        .map(|mut slot| slot.take())
        .unwrap_or(None);
    if let Some(identifier) = previous {
        let _ = page
            .execute(RemoveScriptToEvaluateOnNewDocumentParams::new(identifier))
            .await;
    }
    let Some(source) = source else {
        return Ok(false);
    };
    let response = page
        .execute(AddScriptToEvaluateOnNewDocumentParams::new(
            source.to_string(),
        ))
        .await
        .map_err(|_| {
            EngineError::new("browser could not register the storage-state initializer.")
        })?;
    let identifier = response.result.identifier;
    parts
        .state_script
        .lock()
        .map(|mut slot| *slot = Some(identifier))
        .map_err(|_| EngineError::new("browser page state is poisoned."))?;
    let applied = page
        .evaluate(source.to_string())
        .await
        .map_err(|_| EngineError::new("browser could not apply storage state to the live page."))?
        .value()
        .and_then(Value::as_bool)
        .unwrap_or(false);
    Ok(applied)
}

/// Create and wire one page in an existing instance context. The opener's scope and viewport are
/// inherited; all pages use the same safe/file gate cache and browser context.
async fn create_instance_page(
    core: &Arc<ChromiumInstanceCore>,
    page: Page,
    opener: Option<Arc<ChromiumPageParts>>,
) -> Result<(String, Arc<ChromiumPageParts>), EngineError> {
    create_instance_page_with_cleanup(core, page, opener, None).await
}

async fn create_instance_page_with_cleanup(
    core: &Arc<ChromiumInstanceCore>,
    page: Page,
    opener: Option<Arc<ChromiumPageParts>>,
    cleanup: Option<&OpenPageCleanup>,
) -> Result<(String, Arc<ChromiumPageParts>), EngineError> {
    let scope = opener
        .as_ref()
        .and_then(|parts| parts.scope.lock().ok().map(|scope| scope.clone()))
        .unwrap_or(GateScope::Url);
    let gate = opener
        .as_ref()
        .and_then(|parts| parts.gate.lock().ok().map(|gate| Arc::clone(&gate)))
        .unwrap_or_else(|| Arc::clone(&core.safe_gate));
    let viewport = opener
        .as_ref()
        .and_then(|parts| parts.viewport.lock().ok().map(|viewport| *viewport))
        .unwrap_or_default();
    let target = page.target_id().inner().as_str().to_string();
    let (page_id, parts) = match core.pages.insert_with(|page_id| ChromiumPageParts {
        id: page_id,
        page: Arc::new(Mutex::new(page.clone())),
        scope: Arc::new(Mutex::new(scope)),
        gate: Arc::new(Mutex::new(gate)),
        blocked: Arc::new(Mutex::new(None)),
        events: Arc::new(Mutex::new(OperationEvents::default())),
        dialog_policy: Arc::new(Mutex::new(DialogPolicy::Dismiss)),
        navigation: Arc::new(Mutex::new(NavigationStateData::default())),
        tasks: Arc::new(Mutex::new(Vec::new())),
        viewport: Arc::new(Mutex::new(viewport)),
        keep: Arc::new(Mutex::new(target.clone())),
        state_script: Mutex::new(None),
        closed: Arc::new(AtomicBool::new(false)),
    }) {
        Ok(inserted) => inserted,
        Err(error) => {
            // insert_with can refuse the page cap AFTER Target.createTarget. Keep exact target
            // attribution until destruction; the failed open has no ledger page or popup receipt.
            spawn_target_close(Arc::clone(core), page.target_id().clone());
            return Err(error);
        }
    };
    if let Some(cleanup) = cleanup {
        // No await occurs between ledger insertion and this publication, so cancellation cannot
        // slip between the cap slot and the cleanup guard's registry identity.
        cleanup.record_parts(page_id.clone(), Arc::clone(&parts));
    }

    let setup = async {
        let mut setup_tasks = AbortTasksOnDrop::default();
        setup_tasks.push(
            install_gate(
                &page,
                Arc::clone(&parts.gate),
                Arc::clone(&parts.blocked),
                core.cancel.clone(),
            )
            .await?,
        );
        setup_tasks.push(
            install_dialog_dismissal(
                &page,
                core.cancel.clone(),
                Arc::clone(&parts.events),
                Arc::clone(&parts.dialog_policy),
            )
            .await?,
        );
        setup_tasks.push(
            install_navigation_tracker(&page, core.cancel.clone(), Arc::clone(&parts.navigation))
                .await?,
        );
        if let Some(task) = install_download_observer(
            Arc::clone(&core.browser),
            page.clone(),
            core.cancel.clone(),
            Arc::clone(&parts.events),
        )
        .await
        {
            setup_tasks.push(task);
        }
        if let Some(task) = install_observability(
            &page,
            page_id.clone(),
            Arc::clone(&core.observability),
            core.cancel.clone(),
        )
        .await
        {
            setup_tasks.push(task);
        }
        let origin_source = core
            .origin_script
            .lock()
            .map(|source| source.clone())
            .unwrap_or(None);
        install_origin_initializer(&page, &parts, origin_source.as_deref()).await?;
        // Normal create-page setup always applies inherited width, height and DPR before rendering.
        apply_viewport(&page, &viewport).await?;
        apply_color_scheme(&page, ColorScheme::Light).await?;
        if let Ok(mut tasks) = parts.tasks.lock() {
            tasks.append(&mut setup_tasks.0);
        }
        Ok(())
    }
    .await;

    if let Err(error) = setup {
        if let Ok(mut tasks) = parts.tasks.lock() {
            for task in tasks.drain(..) {
                task.abort();
            }
        }
        // Remove the failed ledger slot only after exact close attribution is installed. The
        // asynchronous close may fail without leaking an unowned/adoptable live target.
        core.mark_target_closing(&target);
        let _ = core.pages.remove(&page_id);
        parts.closed.store(true, Ordering::Release);
        spawn_target_close(Arc::clone(core), page.target_id().clone());
        return Err(error);
    }
    Ok((page_id, parts))
}

impl InstanceHandle for ChromiumInstanceHandle {
    fn stable_page_id(&self) -> Option<String> {
        Some(self.page_id.clone())
    }

    fn navigate_url(
        &self,
        url: &str,
        timeout_ms: u64,
    ) -> futures_util::future::BoxFuture<'_, Result<(), EngineError>> {
        self.navigate_url_with_options(url, timeout_ms, &NavigationOptions::default())
    }

    fn navigate_url_with_options(
        &self,
        url: &str,
        timeout_ms: u64,
        options: &NavigationOptions,
    ) -> futures_util::future::BoxFuture<'_, Result<(), EngineError>> {
        // Owned before the block: the boxed future may only capture `self` and owned data.
        let url = url.to_string();
        let options = options.clone();

        async move {
            self.begin_op();
            self.install_dialog_policy(options.dialog.clone());

            // ONE URL navigation: clears any previous file grant BEFORE the request (TS
            // `navigateTo`).
            *self.scope.lock().expect("scope") = GateScope::Url;
            self.sync_gate();

            let page = self.live_page()?;

            let committed = navigate_and_wait(
                &page,
                &url,
                options.wait_until,
                Duration::from_millis(timeout_ms),
                &self.cancel,
                &self.events,
            )
            .await
            .map_err(|error| {
                // A failed navigation is not the granted document; the scope is already
                // reset, and the refusal window (if the gate aborted) is the caller's news.
                match self.blocked_now() {
                    Some(reason) => {
                        EngineError::new(format!("browser refused the page: {reason}."))
                    }
                    None => error,
                }
            })?;

            // The caller's deadline wraps this one delay; no screenshot-style default is added.
            if !delay_elapsed(&self.cancel, options.delay_ms).await {
                return Err(EngineError::new("browser navigation delay was cancelled."));
            }
            let finished_url = if committed {
                url
            } else {
                page.url()
                    .await
                    .ok()
                    .flatten()
                    .unwrap_or_else(|| "about:blank".to_string())
            };
            navigation_explicitly_finished(&self.navigation, finished_url);
            Ok(())
        }
        .boxed()
    }

    fn navigate_source(
        &self,
        source: &PageSource,
        timeout_ms: u64,
    ) -> futures_util::future::BoxFuture<'_, Result<(), EngineError>> {
        self.navigate_source_with_options(source, timeout_ms, &NavigationOptions::default())
    }

    fn navigate_source_with_options(
        &self,
        source: &PageSource,
        timeout_ms: u64,
        options: &NavigationOptions,
    ) -> futures_util::future::BoxFuture<'_, Result<(), EngineError>> {
        // Owned before the block, as `navigate_url` documents.
        let owned = match source {
            PageSource::Html { html, base_url } => {
                OwnedSource::Html(html.clone(), base_url.clone())
            }
            PageSource::File(path) => OwnedSource::File(path.clone()),
            PageSource::Url(_) => OwnedSource::Url,
        };
        let options = options.clone();

        async move {
            self.begin_op();
            self.install_dialog_policy(options.dialog.clone());
            if matches!(&owned, OwnedSource::Html(..)) && options.wait_until != WaitUntil::Load {
                return Err(EngineError::new(
                    "browser html navigation supports only waitUntil \"load\"; set_content has no separate domcontentloaded/networkidle lifecycle wait.",
                ));
            }

            match owned {
                OwnedSource::Html(html, base_url) => {
                    *self.scope.lock().expect("scope") = GateScope::Url;
                    self.sync_gate();

                    // Read and cache the opener/current geometry before creating the replacement.
                    // The fresh target receives width, height AND DPR before set_content renders.
                    let viewport = self.current_viewport().await?;
                    let previous = self.live_page()?;
                    let creation = InternalTargetCreation::new(
                        Arc::clone(&self.core),
                        self.context_id.clone(),
                    );
                    let target_id = creation.target().await?;
                    let fresh = creation.page(&target_id).await?;
                    let target = fresh.target_id().inner().as_str().to_string();

                    let document = match base_url {
                        Some(base_url) => inject_base_href(&html, &base_url),
                        None => html.clone(),
                    };
                    let mut setup_tasks = AbortTasksOnDrop::default();
                    setup_tasks.push(
                        install_dialog_dismissal(
                            &fresh,
                            self.cancel.clone(),
                            Arc::clone(&self.events),
                            Arc::clone(&self.dialog_policy),
                        )
                        .await?,
                    );
                    setup_tasks.push(
                        install_navigation_tracker(
                            &fresh,
                            self.cancel.clone(),
                            Arc::clone(&self.navigation),
                        )
                        .await?,
                    );
                    // The fresh target inherits the same request gate as the page it replaces.
                    setup_tasks.push(
                        install_gate(
                            &fresh,
                            Arc::clone(&self.gate),
                            Arc::clone(&self.blocked),
                            self.cancel.clone(),
                        )
                        .await?,
                    );
                    if let Some(task) = install_observability(
                        &fresh,
                        self.page_id.clone(),
                        Arc::clone(&self.core.observability),
                        self.cancel.clone(),
                    )
                    .await
                    {
                        setup_tasks.push(task);
                    }
                    let origin_source = self
                        .core
                        .origin_script
                        .lock()
                        .map(|source| source.clone())
                        .unwrap_or(None);
                    install_origin_initializer(&fresh, &self.parts, origin_source.as_deref()).await?;
                    if let Some(task) = install_download_observer(
                        Arc::clone(&self.browser),
                        fresh.clone(),
                        self.cancel.clone(),
                        Arc::clone(&self.events),
                    )
                    .await
                    {
                        setup_tasks.push(task);
                    }

                    // Geometry is applied before rendering, and the cached value is committed with
                    // the page only after set_content and settlement both succeed.
                    apply_viewport(&fresh, &viewport).await?;
                    fresh.set_content(document).await.map_err(|error| {
                        cdp_error("browser could not render the injected html source", error)
                    })?;
                    self.settle_loaded_page(&fresh, options.delay_ms).await?;

                    // Commit the stable page identity and all event pumps together. Before this
                    // point Drop closes only the fresh target and leaves the previous page intact.
                    *self.parts.page.lock().expect("page parts") = fresh.clone();
                    *self.page.lock().expect("page") = fresh;
                    *self.keep.lock().expect("keep") = target.clone();
                    *self.viewport.lock().expect("viewport") = viewport;
                    if let Ok(mut tasks) = self.tasks.lock() {
                        tasks.append(&mut setup_tasks.0);
                    }
                    let previous_target = previous.target_id().inner().as_str().to_string();
                    // The replacement is ledger-owned now; the old target is only closing. Retain
                    // its exact marker until destruction so a delayed event cannot adopt it.
                    self.core.mark_target_closing(&previous_target);
                    if let Ok(mut targets) = self.core.targets.lock() {
                        targets.internal.remove(&target);
                    }
                    creation.disarm();
                    spawn_target_close(Arc::clone(&self.core), previous.target_id().clone());
                }
                OwnedSource::File(path) => {
                    file_source_within(&path.to_string_lossy()).map_err(EngineError::new)?;
                    assert_file_source_readable("browser", &path)?;

                    // THE LOCAL DOCUMENT (TS `:2739-2774`): the grant is per explicit file
                    // source and REPLACES any previous one.
                    let directory = path
                        .parent()
                        .map(std::path::Path::to_path_buf)
                        .unwrap_or_default();

                    *self.scope.lock().expect("scope") = GateScope::File(directory);
                    self.sync_gate();

                    let page = self.live_page()?;
                    let url = file_url_of(&path);

                    let committed = navigate_and_wait(
                        &page,
                        &url,
                        options.wait_until,
                        Duration::from_millis(timeout_ms),
                        &self.cancel,
                        &self.events,
                    )
                    .await
                    .map_err(|error| {
                        match self.blocked_now() {
                            Some(reason) => {
                                EngineError::new(format!("browser refused the page: {reason}."))
                            }
                            None => error,
                        }
                    })?;
                    if !delay_elapsed(&self.cancel, options.delay_ms).await {
                        return Err(EngineError::new("browser navigation delay was cancelled."));
                    }
                    let finished_url = if committed {
                        url
                    } else {
                        page.url()
                            .await
                            .ok()
                            .flatten()
                            .unwrap_or_else(|| "about:blank".to_string())
                    };
                    navigation_explicitly_finished(&self.navigation, finished_url);
                }
                OwnedSource::Url => {
                    // The URL door stays `navigate` (TS `:2861-2870`); a source call with a
                    // url is refused here rather than silently navigated.
                    return Err(EngineError::new(
                        "browser \"navigateSource\" accepts an \"html\" or \"file\" source; use `navigate` for a url.",
                    ));
                }
            }

            Ok(())
        }
        .boxed()
    }

    fn url(&self) -> futures_util::future::BoxFuture<'_, Result<String, EngineError>> {
        async move {
            let page = self.live_page()?;

            Ok(page
                .url()
                .await
                .map_err(|error| cdp_error("browser could not read the page url", error))?
                .unwrap_or_else(|| "about:blank".to_string()))
        }
        .boxed()
    }

    fn title(&self) -> futures_util::future::BoxFuture<'_, Result<String, EngineError>> {
        async move {
            let page = self.live_page()?;

            Ok(page.get_title().await.ok().flatten().unwrap_or_default())
        }
        .boxed()
    }

    fn blocked_navigation(&self) -> Option<String> {
        self.blocked_now()
    }

    fn operation_events(&self) -> OperationEvents {
        self.events
            .lock()
            .map(|events| events.clone())
            .unwrap_or_default()
    }

    fn navigation_state(&self) -> NavigationState {
        navigation_snapshot(&self.navigation)
    }

    fn drain_logs(
        &self,
        kind: LogKind,
        max_bytes: Option<usize>,
    ) -> futures_util::future::BoxFuture<'_, Result<BrowserLogReceipt, EngineError>> {
        futures_util::future::ready(self.core.observability.drain(kind, max_bytes)).boxed()
    }

    fn save_state(
        &self,
        path: &std::path::Path,
    ) -> futures_util::future::BoxFuture<'_, Result<BrowserStateSaveReceipt, EngineError>> {
        let path = path.to_path_buf();
        async move {
            // Browser-endpoint Storage commands see every cookie in THIS incognito context, not
            // merely cookies applicable to the selected page's current URL.
            let mut cookies = self
                .browser
                .with_browser(|browser| {
                    let context_id = self.context_id.clone();
                    async move {
                        browser
                            .execute(
                                StorageGetCookiesParams::builder()
                                    .browser_context_id(context_id)
                                    .build(),
                            )
                            .await
                            .map(|response| cookies_from_cdp(response.result.cookies))
                            .map_err(|_| {
                                EngineError::new("browser could not read context cookies.")
                            })
                    }
                    .boxed()
                })
                .await?;
            cookies.sort_by(|left, right| {
                (&left.domain, &left.path, &left.name).cmp(&(
                    &right.domain,
                    &right.path,
                    &right.name,
                ))
            });
            let mut state = BrowserStorageState {
                cookies,
                origins: Vec::new(),
            };
            let mut pages_read = 0;
            let mut pages_skipped = 0;
            let mut file_pages_skipped = 0;

            for (_, parts) in self.core.pages.entries() {
                let page = match parts.page.lock() {
                    Ok(page) => page.clone(),
                    Err(_) => {
                        pages_skipped += 1;
                        continue;
                    }
                };
                let Ok(Some(url)) = page.url().await else {
                    pages_skipped += 1;
                    continue;
                };
                let Some(origin) = storage_origin_for_url(&url) else {
                    // file://, about:, data:, and other unsupported origins are honestly counted
                    // as skipped; their localStorage is never guessed or stringified.
                    pages_skipped += 1;
                    if reqwest::Url::parse(&url)
                        .map(|parsed| parsed.scheme() == "file")
                        .unwrap_or(false)
                    {
                        file_pages_skipped += 1;
                    }
                    continue;
                };
                let Ok(result) = page.evaluate(LOCAL_STORAGE_READ_SCRIPT.to_string()).await else {
                    pages_skipped += 1;
                    continue;
                };
                let entries =
                    match parse_local_storage_read(result.value().cloned().unwrap_or(Value::Null))?
                    {
                        Some(entries) => entries,
                        None => {
                            pages_skipped += 1;
                            continue;
                        }
                    };
                pages_read += 1;
                if !state.origins.iter().any(|owned| owned.origin == origin) {
                    state.origins.push(StateOrigin {
                        origin,
                        local_storage: entries,
                    });
                }
            }

            state
                .origins
                .sort_by(|left, right| left.origin.cmp(&right.origin));
            write_storage_state(&path, &state)?;
            Ok(BrowserStateSaveReceipt {
                path,
                cookie_count: state.cookies.len(),
                origin_count: state.origins.len(),
                local_storage_count: state.local_storage_count(),
                pages_read,
                pages_skipped,
                file_pages_skipped,
            })
        }
        .boxed()
    }

    fn load_state(
        &self,
        path: &std::path::Path,
    ) -> futures_util::future::BoxFuture<'_, Result<BrowserStateLoadReceipt, EngineError>> {
        let path = path.to_path_buf();
        async move {
            // Parse and validate the entire bounded document BEFORE mutating the live context.
            let state = read_storage_state(&path)?;
            let parameters = cookies_to_cdp(&state.cookies)?;
            let origin_script = if state.origins.is_empty() {
                None
            } else {
                Some(storage_initialization_script(&state)?)
            };

            self.browser
                .with_browser(|browser| {
                    let context_id = self.context_id.clone();
                    async move {
                        browser
                            .execute(
                                StorageClearCookiesParams::builder()
                                    .browser_context_id(context_id.clone())
                                    .build(),
                            )
                            .await
                            .map_err(|_| {
                                EngineError::new("browser could not clear context cookies.")
                            })?;
                        if !parameters.is_empty() {
                            let params = StorageSetCookiesParams::builder()
                                .cookies(parameters)
                                .browser_context_id(context_id)
                                .build()
                                .map_err(|_| {
                                    EngineError::new("browser could not build context cookies.")
                                })?;
                            browser.execute(params).await.map_err(|_| {
                                EngineError::new("browser could not import context cookies.")
                            })?;
                        }
                        Ok(())
                    }
                    .boxed()
                })
                .await?;

            // New pages created after this point install the same source in create_instance_page.
            *self
                .core
                .origin_script
                .lock()
                .map_err(|_| EngineError::new("browser instance state is poisoned."))? =
                origin_script.clone();
            let mut pages_applied = 0;
            for (_, parts) in self.core.pages.entries() {
                let page = parts
                    .page
                    .lock()
                    .map(|page| page.clone())
                    .map_err(|_| EngineError::new("browser page state is poisoned."))?;
                if install_origin_initializer(&page, &parts, origin_script.as_deref()).await? {
                    pages_applied += 1;
                }
            }

            Ok(BrowserStateLoadReceipt {
                path,
                cookie_count: state.cookies.len(),
                origin_count: state.origins.len(),
                local_storage_count: state.local_storage_count(),
                pages_applied,
            })
        }
        .boxed()
    }

    fn wait_for_navigation(&self, timeout: Duration) -> futures_util::future::BoxFuture<'_, ()> {
        async move {
            let deadline = std::time::Instant::now() + timeout;
            // Give dialog/popup pumps a short bounded window even when no navigation is
            // pending. This is event delivery only, not a substitute for lifecycle tracking.
            let initial = EVENT_PUMP_SETTLE
                .min(deadline.saturating_duration_since(std::time::Instant::now()));
            tokio::time::sleep(initial).await;

            // With no navigation at all, keep watching for the whole bounded window so a
            // renderer-delayed navigation is not mistaken for an immediate receipt. Once a
            // navigation has committed and finished loading, the receipt can return early.
            while std::time::Instant::now() < deadline {
                let state = navigation_snapshot(&self.navigation);
                if state.committed && !state.pending {
                    return;
                }
                let now = std::time::Instant::now();
                tokio::time::sleep(deadline.saturating_duration_since(now).min(NAVIGATION_POLL))
                    .await;
            }
        }
        .boxed()
    }

    fn on_disconnect(&self, listener: DisconnectListener) {
        if let Ok(mut slot) = self.browser.disconnect.lock() {
            *slot = Some(listener);
        }
    }

    fn close(&self) -> futures_util::future::BoxFuture<'_, ()> {
        async move {
            if self.root {
                self.close_inner().await;
            } else {
                let _ = self.core.close_page(&self.page_id).await;
            }
        }
        .boxed()
    }

    fn close_instance(&self) -> futures_util::future::BoxFuture<'_, ()> {
        async move { self.core.close_instance().await }.boxed()
    }

    // -----------------------------------------------------------------------
    // THE W4 EXTENSION — the capture/geometry verbs (mirroring ChromiumSession's
    // rung model on the instance page) and the interaction verbs (the
    // actionability helper behind a CDP input event).
    // -----------------------------------------------------------------------

    fn capture(
        &self,
        spec: &CaptureSpec,
    ) -> futures_util::future::BoxFuture<'_, Result<CapturedImage, EngineError>> {
        // Own the rung and resolve the selected page only when the future is first polled.
        let spec = spec.clone();

        async move {
            let page = self.live_page()?;
            // The live entry operation is held by HandleSession's complete screenshot scope. This
            // helper itself never changes metrics, so cancellation cannot strand a temporary DPR.
            capture_scaled_clip(&page, self.stored_viewport(), &spec, spec.full_page, true).await
        }
        .boxed()
    }

    fn capture_element(
        &self,
        spec: &ElementCaptureSpec,
    ) -> futures_util::future::BoxFuture<'_, Result<CapturedImage, EngineError>> {
        let spec = spec.clone();
        let timeout_ms = self.timeout_ms;

        async move {
            spec.validate()?;
            let selector = spec.selector.trim().to_owned();
            let script = element_capture_script(&selector);
            let timeout = Duration::from_millis(timeout_ms);
            let page = self.live_page()?;

            // The registry's HandleSession holds the entry operation lock around this whole
            // future. Direct handle callers retain the launch budget; screenshot's live door
            // additionally applies its own caller timeout around the complete ladder.
            let captured = tokio::time::timeout(timeout, async {
                let result = page.evaluate(script).await.map_err(|error| {
                    cdp_error("screenshot could not measure the capture element", error)
                })?;
                let value = result.value().ok_or_else(|| {
                    cdp_error(
                        "screenshot could not measure the capture element",
                        "missing clip result",
                    )
                })?;
                let clip = element_clip_result(value, &selector)?;

                capture_element_clip(&page, self.stored_viewport(), &spec, clip, true).await
            })
            .await
            .map_err(|_| {
                EngineError::new(format!(
                    "screenshot element capture for {selector:?} timed out after {timeout_ms} ms."
                ))
            })?;

            captured
        }
        .boxed()
    }

    fn settle(
        &self,
        wait: &SettleRequest,
    ) -> futures_util::future::BoxFuture<'_, Result<(), EngineError>> {
        // Copied out of the borrow, as `capture` documents.
        let selector = wait.wait_for_selector.clone();
        let delay_ms = wait.delay_ms;

        async move {
            let page = self.live_page()?;
            let timeout = Duration::from_millis(self.timeout_ms);

            // 1. THE SELECTOR WAIT (state attached), mirroring ChromiumSession::settle.
            if let Some(selector) = &selector {
                let script = format!(
                    "document.querySelector({selector}) !== null",
                    selector = serde_json::json!(selector)
                );

                let deadline = std::time::Instant::now() + timeout;

                loop {
                    let remaining = deadline.saturating_duration_since(std::time::Instant::now());

                    let matched = tokio::select! {
                        biased;
                        _ = self.cancel.cancelled() => {
                            return Err(EngineError::new("browser instance settle was cancelled."));
                        }
                        outcome = tokio::time::timeout(remaining, page.evaluate(script.clone())) => {
                            match outcome {
                                Ok(Ok(result)) => result.value().and_then(Value::as_bool).unwrap_or(false),
                                _ => false,
                            }
                        }
                    };

                    if matched {
                        break;
                    }

                    if std::time::Instant::now() >= deadline {
                        return Err(EngineError::new(format!(
                            "screenshot \"waitForSelector\" never matched {} within {} ms.",
                            serde_json::json!(selector),
                            timeout.as_millis()
                        )));
                    }

                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }

            // 2/3. SETTLEMENT SCRIPT + ABORTABLE DELAY on the selected live page.
            self.settle_loaded_page(&page, delay_ms).await
        }
        .boxed()
    }

    fn measure(&self) -> futures_util::future::BoxFuture<'_, Result<DocumentSize, EngineError>> {
        async move {
            let page = self.live_page()?;

            let result = page
                .evaluate(GEOMETRY_SCRIPT)
                .await
                .map_err(|error| cdp_error("browser could not measure the instance page", error))?;

            let value = result.value();

            Ok(DocumentSize {
                width: value
                    .and_then(|value| value.get("width"))
                    .and_then(Value::as_u64)
                    .unwrap_or(0),
                height: value
                    .and_then(|value| value.get("height"))
                    .and_then(Value::as_u64)
                    .unwrap_or(0),
            })
        }
        .boxed()
    }

    fn set_viewport(
        &self,
        width: u32,
        height: u32,
    ) -> futures_util::future::BoxFuture<'_, Result<(), EngineError>> {
        async move {
            let page = self.live_page()?;
            let mut viewport = self.stored_viewport();
            viewport.width = width;
            viewport.height = height;
            page.execute(device_metrics(width, height, viewport.device_scale_factor))
                .await
                .map_err(|error| cdp_error("browser could not resize the viewport", error))?;
            if let Ok(mut current) = self.viewport.lock() {
                *current = viewport;
            }

            Ok(())
        }
        .boxed()
    }

    fn current_viewport(
        &self,
    ) -> futures_util::future::BoxFuture<'_, Result<ViewportSpec, EngineError>> {
        async move {
            // CDP emulation is authoritative for the emulated CSS viewport. The cached value is
            // the fallback for a wedged renderer and keeps legacy band fallback restoration honest.
            let page = self.live_page()?;
            let result = page
                .evaluate(
                    "(() => ({ width: window.innerWidth, height: window.innerHeight, deviceScaleFactor: window.devicePixelRatio }))()",
                )
                .await;
            if let Ok(result) = result
                && let Some(value) = result.value()
            {
                let width = value.get("width").and_then(Value::as_f64);
                let height = value.get("height").and_then(Value::as_f64);
                let dpr = value
                    .get("deviceScaleFactor")
                    .and_then(Value::as_f64);
                if let (Some(width), Some(height), Some(dpr)) = (width, height, dpr)
                    && width.is_finite()
                    && height.is_finite()
                    && dpr.is_finite()
                    && width > 0.0
                    && height > 0.0
                    && dpr > 0.0
                {
                    let actual = ViewportSpec {
                        width: width.round().clamp(1.0, f64::from(u32::MAX)) as u32,
                        height: height.round().clamp(1.0, f64::from(u32::MAX)) as u32,
                        device_scale_factor: dpr,
                    };
                    if let Ok(mut current) = self.viewport.lock() {
                        *current = actual;
                    }
                    return Ok(actual);
                }
            }
            Ok(self.stored_viewport())
        }
        .boxed()
    }

    fn resize(
        &self,
        viewport: ViewportSpec,
    ) -> futures_util::future::BoxFuture<'_, Result<(), EngineError>> {
        async move {
            super::capture::viewport_within(&viewport).map_err(EngineError::new)?;
            let page = self.live_page()?;
            // No context recreation: only Emulation.setDeviceMetricsOverride changes, so cookies,
            // history, forms and every other page in this context remain alive.
            page.execute(device_metrics(
                viewport.width,
                viewport.height,
                viewport.device_scale_factor,
            ))
            .await
            .map_err(|error| cdp_error("browser could not resize the viewport", error))?;
            if let Ok(mut current) = self.viewport.lock() {
                *current = viewport;
            }
            Ok(())
        }
        .boxed()
    }

    fn scroll_to(
        &self,
        x: f64,
        y: f64,
    ) -> futures_util::future::BoxFuture<'_, Result<(), EngineError>> {
        async move {
            let page = self.live_page()?;
            let script = format!("window.scrollTo({x}, {y})");

            page.evaluate(script)
                .await
                .map_err(|error| cdp_error("browser could not scroll the page", error))?;

            Ok(())
        }
        .boxed()
    }

    fn scroll_offset(
        &self,
    ) -> futures_util::future::BoxFuture<'_, Result<(f64, f64), EngineError>> {
        async move {
            let page = self.live_page()?;
            read_scroll_offset(&page, "browser could not read the instance scroll offset").await
        }
        .boxed()
    }

    fn snapshot(
        &self,
        spec: &SnapshotSpec,
    ) -> futures_util::future::BoxFuture<'_, Result<SnapshotPage, InteractionFailure>> {
        let spec = spec.clone();
        let timeout_ms = self.timeout_ms;

        async move {
            let page = self.live_page().map_err(InteractionFailure::Other)?;
            snapshot_result(&page, &spec, timeout_ms).await
        }
        .boxed()
    }

    fn scroll(
        &self,
        spec: &ScrollSpec,
    ) -> futures_util::future::BoxFuture<'_, Result<ScrollReport, InteractionFailure>> {
        let spec = spec.clone();
        let timeout_ms = self.timeout_ms;

        async move {
            let page = self.live_page().map_err(InteractionFailure::Other)?;
            scroll_result(&page, &spec, timeout_ms).await
        }
        .boxed()
    }

    fn scroll_with_timeout(
        &self,
        spec: &ScrollSpec,
        timeout_ms: u64,
    ) -> futures_util::future::BoxFuture<'_, Result<ScrollReport, InteractionFailure>> {
        let spec = spec.clone();

        async move {
            let page = self.live_page().map_err(InteractionFailure::Other)?;
            scroll_result(&page, &spec, timeout_ms).await
        }
        .boxed()
    }

    fn click(
        &self,
        selector: &str,
        button: MouseButton,
        click_count: u32,
        timeout_ms: u64,
    ) -> futures_util::future::BoxFuture<'_, Result<(), InteractionFailure>> {
        self.click_modified_with_dialog(
            selector,
            button,
            click_count,
            timeout_ms,
            KeyModifiers::default(),
            DialogPolicy::Dismiss,
        )
    }

    fn click_with_dialog(
        &self,
        selector: &str,
        button: MouseButton,
        click_count: u32,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> futures_util::future::BoxFuture<'_, Result<(), InteractionFailure>> {
        self.click_modified_with_dialog(
            selector,
            button,
            click_count,
            timeout_ms,
            KeyModifiers::default(),
            dialog,
        )
    }

    fn click_modified_with_dialog(
        &self,
        selector: &str,
        button: MouseButton,
        click_count: u32,
        timeout_ms: u64,
        modifiers: KeyModifiers,
        dialog: DialogPolicy,
    ) -> futures_util::future::BoxFuture<'_, Result<(), InteractionFailure>> {
        let selector = selector.to_string();

        async move {
            let deadline = OperationDeadline::new(timeout_ms);
            self.begin_op();
            if deadline.is_expired() {
                return Err(deadline.interaction_timeout());
            }
            if let Ok(mut policy) = self.dialog_policy.lock() {
                *policy = dialog;
            }

            let page = self.live_page().map_err(InteractionFailure::Other)?;
            let (x, y) = wait_actionable_with_deadline(&page, &selector, deadline)
                .await
                .map_err(InteractionFailure::from)?;
            let commands = if modifiers.mask() == 0 {
                click_command_plan(x, y, button, click_count)
            } else {
                click_command_plan_with_modifiers(x, y, button, click_count, modifiers)
            }
            .map_err(|error| {
                InteractionFailure::Other(cdp_error("browser could not build the click", error))
            })?;

            // Preserve the legacy move_mouse fast path when no modifier was requested. Modified
            // clicks use a CDP mouseMoved event so the hover itself carries the same modifier mask.
            if modifiers.mask() == 0 {
                within_deadline(&deadline, page.move_mouse(Point { x, y }))
                    .await?
                    .map_err(|error| {
                        InteractionFailure::Other(cdp_error(
                            "browser could not move the mouse",
                            error,
                        ))
                    })?;
            } else {
                let command = mouse_move_command(x, y, modifiers).map_err(|error| {
                    InteractionFailure::Other(cdp_error(
                        "browser could not build mouse movement",
                        error,
                    ))
                })?;
                within_deadline(&deadline, page.execute(command))
                    .await?
                    .map_err(|error| {
                        InteractionFailure::Other(cdp_error(
                            "browser could not move the mouse",
                            error,
                        ))
                    })?;
            }

            // Every press/release pair shares the original monotonic operation deadline.
            for command in commands {
                within_deadline(&deadline, page.execute(command))
                    .await?
                    .map_err(|error| {
                        InteractionFailure::Other(cdp_error(
                            "browser could not dispatch the click",
                            error,
                        ))
                    })?;
            }
            Ok(())
        }
        .boxed()
    }

    fn select_option(
        &self,
        spec: &SelectOptionSpec,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> futures_util::future::BoxFuture<'_, Result<(), InteractionFailure>> {
        let spec = spec.clone();
        async move {
            let deadline = OperationDeadline::new(timeout_ms);
            self.begin_op();
            if deadline.is_expired() {
                return Err(deadline.interaction_timeout());
            }
            if let Ok(mut policy) = self.dialog_policy.lock() {
                *policy = dialog;
            }
            let page = self.live_page().map_err(InteractionFailure::Other)?;
            select_option_with_deadline(&page, &spec, deadline).await
        }
        .boxed()
    }

    fn click_at(
        &self,
        spec: &ClickAtSpec,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> futures_util::future::BoxFuture<'_, Result<(), InteractionFailure>> {
        let spec = spec.clone();
        async move {
            let deadline = OperationDeadline::new(timeout_ms);
            self.begin_op();
            if deadline.is_expired() {
                return Err(deadline.interaction_timeout());
            }
            if let Ok(mut policy) = self.dialog_policy.lock() {
                *policy = dialog;
            }
            spec.validate().map_err(InteractionFailure::Other)?;
            let page = self.live_page().map_err(InteractionFailure::Other)?;
            let click_count = if spec.double_click { 2 } else { 1 };
            let commands = click_command_plan_with_modifiers(
                spec.x,
                spec.y,
                spec.button,
                click_count,
                spec.modifiers,
            )
            .map_err(|error| {
                InteractionFailure::Other(cdp_error("browser could not build the click", error))
            })?;
            let movement = mouse_move_command(spec.x, spec.y, spec.modifiers).map_err(|error| {
                InteractionFailure::Other(cdp_error(
                    "browser could not build mouse movement",
                    error,
                ))
            })?;

            // Viewport coordinates need no selector/actionability wait. Movement, both double-click
            // pairs, and releases retain their order under one operation deadline and dialog window.
            within_deadline(&deadline, page.execute(movement))
                .await?
                .map_err(|error| {
                    InteractionFailure::Other(cdp_error("browser could not move the mouse", error))
                })?;
            for command in commands {
                within_deadline(&deadline, page.execute(command))
                    .await?
                    .map_err(|error| {
                        InteractionFailure::Other(cdp_error(
                            "browser could not dispatch the click",
                            error,
                        ))
                    })?;
            }
            Ok(())
        }
        .boxed()
    }

    fn type_into(
        &self,
        selector: &str,
        text: &str,
        timeout_ms: u64,
    ) -> futures_util::future::BoxFuture<'_, Result<(), InteractionFailure>> {
        self.type_into_with_dialog(selector, text, timeout_ms, DialogPolicy::Dismiss)
    }

    fn type_into_with_dialog(
        &self,
        selector: &str,
        text: &str,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> futures_util::future::BoxFuture<'_, Result<(), InteractionFailure>> {
        // Owned before the block, as `navigate_url` documents.
        let selector = selector.to_string();
        let text = text.to_string();

        async move {
            self.type_text_inner(Some(selector), text, timeout_ms, dialog)
                .await
        }
        .boxed()
    }

    fn press_enter(
        &self,
        selector: &str,
        timeout_ms: u64,
    ) -> futures_util::future::BoxFuture<'_, Result<(), InteractionFailure>> {
        let selector = selector.to_string();

        async move {
            // NO begin_op: Enter shares the typing operation's refusal/event window.
            let deadline = OperationDeadline::new(timeout_ms);
            if deadline.is_expired() {
                return Err(deadline.interaction_timeout());
            }
            let page = self.live_page().map_err(InteractionFailure::Other)?;
            // A non-empty selector retains the legacy same-selector focus without a second D1
            // scroll. The empty selector is the focused-Enter sentinel: typing may have moved
            // focus (for example through Tab), so do not resolve or change it again.
            if !selector.is_empty() {
                focus_and_wait(&page, &selector, &deadline, false).await?;
            }
            let plan = KeySpec {
                key: "Enter".to_string(),
                modifiers: Default::default(),
            }
            .event_plan()
            .map_err(InteractionFailure::Other)?;

            within_deadline(&deadline, dispatch_key_plan(&page, &plan)).await?
        }
        .boxed()
    }

    fn press_key(
        &self,
        spec: &KeySpec,
        timeout_ms: u64,
    ) -> futures_util::future::BoxFuture<'_, Result<(), InteractionFailure>> {
        self.press_key_with_dialog(spec, timeout_ms, DialogPolicy::Dismiss)
    }

    fn press_key_with_dialog(
        &self,
        spec: &KeySpec,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> futures_util::future::BoxFuture<'_, Result<(), InteractionFailure>> {
        let spec = spec.clone();

        async move {
            let deadline = OperationDeadline::new(timeout_ms);
            self.begin_op();
            self.install_dialog_policy(dialog);
            if deadline.is_expired() {
                return Err(deadline.interaction_timeout());
            }
            let page = self.live_page().map_err(InteractionFailure::Other)?;
            let plan = spec.event_plan().map_err(InteractionFailure::Other)?;

            within_deadline(&deadline, dispatch_key_plan(&page, &plan)).await?
        }
        .boxed()
    }

    fn type_text(
        &self,
        spec: &TypeTextSpec,
        timeout_ms: u64,
    ) -> futures_util::future::BoxFuture<'_, Result<(), InteractionFailure>> {
        self.type_text_with_dialog(spec, timeout_ms, DialogPolicy::Dismiss)
    }

    fn type_text_with_dialog(
        &self,
        spec: &TypeTextSpec,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> futures_util::future::BoxFuture<'_, Result<(), InteractionFailure>> {
        let spec = spec.clone();

        async move {
            self.type_text_inner(spec.selector, spec.text, timeout_ms, dialog)
                .await
        }
        .boxed()
    }

    fn hover(
        &self,
        spec: &HoverSpec,
        timeout_ms: u64,
    ) -> futures_util::future::BoxFuture<'_, Result<(), InteractionFailure>> {
        let spec = spec.clone();

        async move {
            let deadline = OperationDeadline::new(timeout_ms);
            self.begin_op();
            if deadline.is_expired() {
                return Err(deadline.interaction_timeout());
            }
            let page = self.live_page().map_err(InteractionFailure::Other)?;
            let (x, y) = wait_actionable_with_deadline(&page, &spec.selector, deadline)
                .await
                .map_err(InteractionFailure::from)?;
            let event = hover_event(x, y).map_err(InteractionFailure::Other)?;

            within_deadline(
                &deadline,
                dispatch_mouse_events(&page, std::slice::from_ref(&event)),
            )
            .await?
        }
        .boxed()
    }

    fn drag(
        &self,
        spec: &DragSpec,
        timeout_ms: u64,
    ) -> futures_util::future::BoxFuture<'_, Result<(), InteractionFailure>> {
        let spec = spec.clone();

        async move {
            let deadline = OperationDeadline::new(timeout_ms);
            self.begin_op();
            if deadline.is_expired() {
                return Err(deadline.interaction_timeout());
            }
            spec.validate().map_err(InteractionFailure::Other)?;
            let page = self.live_page().map_err(InteractionFailure::Other)?;
            let source = wait_actionable_with_deadline(&page, &spec.source, deadline)
                .await
                .map_err(InteractionFailure::from)?;

            // Press before waiting for the target so a below-fold target cannot leave the source
            // unpressed while actionability scrolls. Every early exit releases the left button.
            let initial = drag_event_plan(source, source, 1).map_err(InteractionFailure::Other)?;
            let initial_result =
                within_deadline(&deadline, dispatch_mouse_events(&page, &initial[..2]))
                    .await
                    .and_then(|result| result);
            if let Err(error) = initial_result {
                let _ = dispatch_mouse_events(&page, &initial[3..]).await;
                return Err(error);
            }

            let target = match wait_actionable_with_deadline(&page, &spec.target, deadline).await {
                Ok(target) => target,
                Err(failure) => {
                    let _ = dispatch_mouse_events(&page, &initial[3..]).await;
                    return Err(InteractionFailure::from(failure));
                }
            };
            let plan = match drag_event_plan(source, target, spec.steps) {
                Ok(plan) => plan,
                Err(error) => {
                    let _ = dispatch_mouse_events(&page, &initial[3..]).await;
                    return Err(InteractionFailure::Other(error));
                }
            };

            // Skip the already-dispatched source hover/press. The final plan event is the release.
            for event in plan.iter().skip(2) {
                let event_result = within_deadline(
                    &deadline,
                    dispatch_mouse_events(&page, std::slice::from_ref(event)),
                )
                .await
                .and_then(|result| result);
                if let Err(error) = event_result {
                    // Release at the last attempted point so even a failed move cannot strand the
                    // left button or drop at a stale source coordinate.
                    let release = DragEvent {
                        kind: DragEventKind::MouseReleased,
                        x: event.x,
                        y: event.y,
                        button: Some(MouseButton::Left),
                        buttons: 0,
                        click_count: 1,
                    };
                    let _ = dispatch_mouse_events(&page, std::slice::from_ref(&release)).await;
                    return Err(error);
                }
            }
            Ok(())
        }
        .boxed()
    }

    fn set_popup_posture(
        &self,
        posture: PopupPosture,
    ) -> futures_util::future::BoxFuture<'_, Result<(), EngineError>> {
        async move {
            if let Ok(mut current) = self.core.popup_posture.lock() {
                *current = posture;
            }
            Ok(())
        }
        .boxed()
    }

    fn popup_posture(&self) -> PopupPosture {
        self.core
            .popup_posture
            .lock()
            .map(|posture| *posture)
            .unwrap_or_default()
    }

    fn popup_opened(&self) -> Vec<PopupOpened> {
        self.core
            .popup_opened
            .lock()
            .map(|opened| opened.clone())
            .unwrap_or_default()
    }

    fn pages(&self) -> futures_util::future::BoxFuture<'_, Result<Vec<PageInfo>, EngineError>> {
        let core = Arc::clone(&self.core);
        async move {
            let primary = core.pages.primary_id();
            let entries = core.pages.entries();
            let mut pages = Vec::with_capacity(entries.len());
            for (id, parts) in entries {
                let page = parts
                    .page
                    .lock()
                    .map(|page| page.clone())
                    .map_err(|_| EngineError::new("browser page state is poisoned"))?;
                let url = page
                    .url()
                    .await
                    .ok()
                    .flatten()
                    .unwrap_or_else(|| "about:blank".to_string());
                let title = page.get_title().await.ok().flatten().unwrap_or_default();
                pages.push(PageInfo {
                    primary: primary.as_deref() == Some(id.as_str()),
                    id,
                    url,
                    title,
                });
            }
            Ok(pages)
        }
        .boxed()
    }

    fn page(
        &self,
        page_id: &str,
    ) -> futures_util::future::BoxFuture<'_, Result<Box<dyn InstanceHandle>, EngineError>> {
        let page_id = page_id.to_string();
        let core = Arc::clone(&self.core);
        async move {
            let parts = core
                .pages
                .get(&page_id)
                .map_err(PageLookupError::into_engine_error)?;
            Ok(Box::new(Self::from_parts(core, parts, false)) as Box<dyn InstanceHandle>)
        }
        .boxed()
    }

    fn select_primary_page(
        &self,
        page_id: &str,
    ) -> futures_util::future::BoxFuture<'_, Result<Box<dyn InstanceHandle>, EngineError>> {
        let page_id = page_id.to_string();
        let core = Arc::clone(&self.core);
        async move {
            let parts = core
                .pages
                .select(&page_id)
                .map_err(PageLookupError::into_engine_error)?;
            Ok(Box::new(Self::from_parts(core, parts, false)) as Box<dyn InstanceHandle>)
        }
        .boxed()
    }

    fn open_page(
        &self,
        source: &PageSource,
        timeout_ms: u64,
    ) -> futures_util::future::BoxFuture<'_, Result<PageInfo, EngineError>> {
        let source = source.clone();
        let core = Arc::clone(&self.core);
        let opener = Arc::clone(&self.parts);
        async move {
            if core.closed.load(Ordering::Acquire) {
                return Err(EngineError::new("browser instance is closed."));
            }
            let deadline = OperationDeadline::new(timeout_ms);
            let timeout_error = || {
                EngineError::new(format!(
                    "browser could not open an instance page within {timeout_ms} ms."
                ))
            };
            if deadline.is_expired() {
                return Err(timeout_error());
            }
            // The guard lives outside the timeout future so a late success is still cleaned up when
            // the deadline wins. It owns both the exact CDP target and any inserted registry entry.
            let cleanup = OpenPageCleanup::new(Arc::clone(&core), core.context_id.clone());
            let operation = async {
                let target_id = cleanup.creation.target().await?;
                let page = cleanup.creation.page(&target_id).await?;
                let (page_id, parts) =
                    create_instance_page_with_cleanup(&core, page, Some(opener), Some(&cleanup))
                        .await?;
                let handle = Self::from_parts(Arc::clone(&core), Arc::clone(&parts), false);
                let remaining = deadline.remaining_ms();
                match &source {
                    // Target.createTarget already opened about:blank. Empty HTML is the door's
                    // no-source sentinel, so avoid a redundant navigation and lifecycle wait.
                    PageSource::Html { html, .. } if html.is_empty() => {}
                    PageSource::Url(url) => handle.navigate_url(url, remaining).await?,
                    PageSource::Html { html, base_url } => {
                        // This target is already fresh and already has the inherited viewport. Render
                        // in place instead of allocating a second replacement target.
                        handle
                            .render_open_page_html(html.clone(), base_url.clone())
                            .await?;
                    }
                    PageSource::File(_) => handle.navigate_source(&source, remaining).await?,
                }
                let url = handle
                    .url()
                    .await
                    .unwrap_or_else(|_| "about:blank".to_string());
                let title = handle.title().await.unwrap_or_default();
                Ok(PageInfo {
                    id: page_id,
                    url,
                    title,
                    primary: false,
                })
            };
            let outcome = tokio::time::timeout(deadline.remaining(), operation).await;
            if deadline.remaining_ms() == 0 {
                return Err(timeout_error());
            }
            let page = match outcome {
                Ok(Ok(page)) => page,
                Ok(Err(error)) if deadline.remaining_ms() > 0 => return Err(error),
                Ok(Err(_)) | Err(_) => return Err(timeout_error()),
            };
            // The ledger now knows this target, so the creation-only popup suppression marker can
            // be retired. Unrelated targets created during setup were never added to this set.
            let target_key = cleanup
                .creation
                .target
                .lock()
                .ok()
                .and_then(|target| target.as_ref().map(|id| id.inner().as_str().to_string()));
            if let (Some(key), Ok(mut targets)) = (target_key, core.targets.lock()) {
                targets.internal.remove(&key);
            }
            cleanup.disarm();
            Ok(page)
        }
        .boxed()
    }

    fn close_page(
        &self,
        page_id: &str,
    ) -> futures_util::future::BoxFuture<'_, Result<PageCloseOutcome, EngineError>> {
        let page_id = page_id.to_string();
        let core = Arc::clone(&self.core);
        async move { core.close_page(&page_id).await }.boxed()
    }

    fn back(
        &self,
        timeout_ms: u64,
    ) -> futures_util::future::BoxFuture<'_, Result<(), EngineError>> {
        async move {
            self.history_action(super::history::HistoryAction::Back, timeout_ms)
                .await
        }
        .boxed()
    }

    fn forward(
        &self,
        timeout_ms: u64,
    ) -> futures_util::future::BoxFuture<'_, Result<(), EngineError>> {
        async move {
            self.history_action(super::history::HistoryAction::Forward, timeout_ms)
                .await
        }
        .boxed()
    }

    fn reload(
        &self,
        timeout_ms: u64,
    ) -> futures_util::future::BoxFuture<'_, Result<(), EngineError>> {
        async move {
            self.history_action(super::history::HistoryAction::Reload, timeout_ms)
                .await
        }
        .boxed()
    }

    fn attach_file(
        &self,
        spec: &FileInputSpec,
        timeout_ms: u64,
    ) -> futures_util::future::BoxFuture<'_, Result<(), InteractionFailure>> {
        self.attach_file_with_dialog(spec, timeout_ms, DialogPolicy::Dismiss)
    }

    fn attach_file_with_dialog(
        &self,
        spec: &FileInputSpec,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> futures_util::future::BoxFuture<'_, Result<(), InteractionFailure>> {
        let batch = FileInputBatchSpec {
            selector: spec.selector.clone(),
            paths: vec![spec.path.clone()],
        };
        self.attach_files_with_dialog(&batch, timeout_ms, dialog)
    }

    fn attach_files(
        &self,
        spec: &FileInputBatchSpec,
        timeout_ms: u64,
    ) -> futures_util::future::BoxFuture<'_, Result<(), InteractionFailure>> {
        self.attach_files_with_dialog(spec, timeout_ms, DialogPolicy::Dismiss)
    }

    fn attach_files_with_dialog(
        &self,
        spec: &FileInputBatchSpec,
        timeout_ms: u64,
        dialog: DialogPolicy,
    ) -> futures_util::future::BoxFuture<'_, Result<(), InteractionFailure>> {
        let spec = spec.clone();

        async move {
            let deadline = OperationDeadline::new(timeout_ms);
            self.begin_op();
            self.install_dialog_policy(dialog);
            if deadline.is_expired() {
                return Err(deadline.interaction_timeout());
            }
            // Remote CDP is refused before any local filesystem canonicalization. Every path is
            // then validated and UTF-8 checked before the DOM query or SetFileInputFiles dispatch.
            ensure_local_cdp_filesystem(self.remote_filesystem)
                .map_err(InteractionFailure::Other)?;
            let canonical = spec.validate().map_err(InteractionFailure::Other)?;
            let files = canonical
                .iter()
                .map(|path| {
                    path.to_str().map(str::to_string).ok_or_else(|| {
                        InteractionFailure::Other(EngineError::new(
                            "browser file input path is not UTF-8 and cannot be sent over CDP.",
                        ))
                    })
                })
                .collect::<Result<Vec<_>, _>>()?;
            let page = self.live_page().map_err(InteractionFailure::Other)?;
            let document = within_deadline(
                &deadline,
                page.execute(GetDocumentParams::builder().depth(-1).pierce(true).build()),
            )
            .await?
            .map_err(|error| interaction_cdp("browser could not read the file-input DOM", error))?
            .result
            .root;
            let node = within_deadline(
                &deadline,
                resolve_dom_node(&page, &document, &spec.selector),
            )
            .await??;
            let attributes = node.attributes.as_deref().unwrap_or(&[]);
            let file_input = node.local_name == "input"
                && attributes
                    .chunks_exact(2)
                    .any(|pair| pair[0] == "type" && pair[1] == "file");
            if !file_input {
                return Err(InteractionFailure::Other(EngineError::new(
                    "browser file attachment selector must match an <input type=\"file\">.",
                )));
            }
            let multiple = attributes
                .chunks_exact(2)
                .any(|pair| pair[0] == "multiple");
            if files.len() > 1 && !multiple {
                return Err(InteractionFailure::Other(EngineError::new(
                    "browser file attachment cannot attach multiple files to an input without the multiple attribute.",
                )));
            }

            let params = SetFileInputFilesParams::builder()
                .files(files)
                .node_id(node.node_id)
                .build()
                .map_err(|error| {
                    InteractionFailure::Other(EngineError::new(format!(
                        "browser could not build file attachment: {error}"
                    )))
                })?;

            within_deadline(&deadline, page.execute(params))
                .await?
                .map_err(|error| {
                    interaction_cdp("browser could not attach the file input", error)
                })?;
            Ok(())
        }
        .boxed()
    }
}

/// Convert one pure key event to chromiumoxide's CDP params without losing text/control semantics.
pub fn key_event_params(event: &KeyEvent) -> Result<DispatchKeyEventParams, String> {
    let kind = match event.kind {
        KeyEventKind::KeyDown => DispatchKeyEventType::KeyDown,
        KeyEventKind::RawKeyDown => DispatchKeyEventType::RawKeyDown,
        KeyEventKind::KeyUp => DispatchKeyEventType::KeyUp,
    };
    let mut builder = DispatchKeyEventParams::builder()
        .r#type(kind)
        .key(event.key.clone())
        .code(event.code.clone())
        .modifiers(event.modifiers)
        .windows_virtual_key_code(event.windows_virtual_key_code)
        .native_virtual_key_code(event.native_virtual_key_code);
    if let Some(text) = &event.text {
        builder = builder.text(text.clone());
    }
    builder.build()
}

/// Dispatch an ordered key plan; keyUp never carries text.
pub async fn dispatch_key_plan(page: &Page, plan: &KeyEventPlan) -> Result<(), InteractionFailure> {
    for event in &plan.events {
        let params = key_event_params(event)
            .map_err(|error| InteractionFailure::Other(EngineError::new(error)))?;
        page.execute(params)
            .await
            .map_err(|error| interaction_cdp("browser could not dispatch the key event", error))?;
    }
    Ok(())
}

/// Convert one pure mouse event to CDP params with its exact button mask.
pub fn mouse_event_params(event: &DragEvent) -> Result<DispatchMouseEventParams, String> {
    let kind = match event.kind {
        DragEventKind::MouseMoved => DispatchMouseEventType::MouseMoved,
        DragEventKind::MousePressed => DispatchMouseEventType::MousePressed,
        DragEventKind::MouseReleased => DispatchMouseEventType::MouseReleased,
    };
    let mut builder = DispatchMouseEventParams::builder()
        .r#type(kind)
        .x(event.x)
        .y(event.y)
        .buttons(event.buttons)
        .click_count(event.click_count);
    if let Some(button) = event.button {
        builder = builder.button(match button {
            MouseButton::Left => CdpMouseButton::Left,
            MouseButton::Right => CdpMouseButton::Right,
            MouseButton::Middle => CdpMouseButton::Middle,
        });
    }
    builder.build()
}

/// Legacy no-modifier click-plan entry point, retained for existing core callers.
pub fn click_command_plan(
    x: f64,
    y: f64,
    button: MouseButton,
    click_count: u32,
) -> Result<Vec<DispatchMouseEventParams>, String> {
    let mut plan =
        click_command_plan_with_modifiers(x, y, button, click_count, KeyModifiers::default())?;
    // Legacy callers did not serialize a modifiers field at all; preserve that exact CDP shape.
    for command in &mut plan {
        command.modifiers = None;
    }
    Ok(plan)
}

/// Build complete awaited click pairs with independent CDP modifier and pressed-button masks.
/// A double click is two pressed/released pairs with counts 1 then 2; every release clears
/// `buttons` while retaining the requested keyboard modifiers.
pub fn click_command_plan_with_modifiers(
    x: f64,
    y: f64,
    button: MouseButton,
    click_count: u32,
    modifiers: KeyModifiers,
) -> Result<Vec<DispatchMouseEventParams>, String> {
    let (cdp_button, pressed_buttons) = match button {
        MouseButton::Left => (CdpMouseButton::Left, 1),
        MouseButton::Right => (CdpMouseButton::Right, 2),
        MouseButton::Middle => (CdpMouseButton::Middle, 4),
    };
    let counts = if click_count == 2 {
        [1, 2]
    } else {
        [click_count, 0]
    };
    let pair_count = if click_count == 2 { 2 } else { 1 };
    let mut plan = Vec::with_capacity(pair_count * 2);
    for index in 0..pair_count {
        let count = i64::from(counts[index]);
        let pressed = DispatchMouseEventParams::builder()
            .r#type(DispatchMouseEventType::MousePressed)
            .x(x)
            .y(y)
            .button(cdp_button.clone())
            .buttons(pressed_buttons)
            .click_count(count)
            .modifiers(modifiers.mask())
            .build()?;
        let released = DispatchMouseEventParams::builder()
            .r#type(DispatchMouseEventType::MouseReleased)
            .x(x)
            .y(y)
            .button(cdp_button.clone())
            .buttons(0)
            .click_count(count)
            .modifiers(modifiers.mask())
            .build()?;
        plan.push(pressed);
        plan.push(released);
    }
    Ok(plan)
}

/// Build the selector/coordinate click's leading mouseMoved command. `buttons` remains zero;
/// modifier bits are carried independently and never turn into a pressed mouse button.
pub fn mouse_move_command(
    x: f64,
    y: f64,
    modifiers: KeyModifiers,
) -> Result<DispatchMouseEventParams, String> {
    DispatchMouseEventParams::builder()
        .r#type(DispatchMouseEventType::MouseMoved)
        .x(x)
        .y(y)
        .buttons(0)
        .click_count(0)
        .modifiers(modifiers.mask())
        .build()
}

/// Dispatch mouse events in plan order.
pub async fn dispatch_mouse_events(
    page: &Page,
    events: &[DragEvent],
) -> Result<(), InteractionFailure> {
    for event in events {
        let params = mouse_event_params(event)
            .map_err(|error| InteractionFailure::Other(EngineError::new(error)))?;
        page.execute(params).await.map_err(|error| {
            interaction_cdp("browser could not dispatch the mouse event", error)
        })?;
    }
    Ok(())
}

/// THE FOCUS LEG shared by the typing verbs: wait the selector to an actionable state
/// (the engine's actionability helper — the strict-mode/timeout verdicts ride with it),
/// then focus the field so the keystrokes land in it (TS `pressSequentially` focuses the
/// locator first).
async fn focus_and_wait(
    page: &Page,
    selector: &str,
    deadline: &OperationDeadline,
    allow_scroll: bool,
) -> Result<(), InteractionFailure> {
    poll_actionability_with_deadline(
        |script| {
            let page = page.clone();

            async move {
                page.evaluate(script)
                    .await
                    .map(|result| result.value().cloned().unwrap_or(Value::Null))
                    .map_err(|error| error.to_string())
            }
            .boxed()
        },
        selector,
        *deadline,
        allow_scroll,
    )
    .await
    .map_err(InteractionFailure::from)?;

    // The focus evaluation is a separate CDP stage: it gets only the remaining monotonic budget
    // and is never started after the actionability poll has exhausted that budget.
    let focused = within_deadline(
        deadline,
        page.evaluate(actionability_focus_script(selector)),
    )
    .await?
    .map_err(|error| {
        InteractionFailure::Other(cdp_error("browser could not resolve the field", error))
    })?
    .value()
    .and_then(Value::as_bool)
    .unwrap_or(false);

    if !focused {
        return Err(InteractionFailure::Other(EngineError::new(
            "browser could not resolve the field",
        )));
    }

    Ok(())
}

/// The instance launcher: one dedicated Chromium per `launch`, endpoint winning over
/// executable exactly as the capture spine does (TS `createPlaywrightInstanceLauncher`).
pub struct ChromiumInstanceLauncher {
    options: BrowserOptions,
    posture: GatePosture,
}

impl ChromiumInstanceLauncher {
    /// A launcher over one posture.
    #[must_use]
    pub fn new(options: BrowserOptions) -> Self {
        Self {
            posture: GatePosture {
                allow_private_hosts: options.allow_private_hosts,
                allowed_hosts: options.allowed_hosts.clone(),
                resolver: crate::tools::ssrf::Resolver::default(),
            },
            options,
        }
    }

    async fn launch_inner(
        &self,
        browser: &Arc<ChromiumBrowser>,
        spec: &LaunchSpec,
        options: &NavigationOptions,
    ) -> Result<ChromiumInstanceHandle, EngineError> {
        let context_id = create_download_denied_context(
            browser,
            "browser could not open an instance context",
            "browser could not deny downloads in the instance context",
            None,
        )
        .await?;

        let page = browser
            .with_browser(|browser| {
                let context_id = context_id.clone();

                async move {
                    browser
                        .new_page(
                            CreateTargetParams::builder()
                                .url("about:blank")
                                .browser_context_id(context_id)
                                .build()
                                .map_err(|error| {
                                    cdp_error("browser could not build the target params", error)
                                })?,
                        )
                        .await
                        .map_err(|error| {
                            cdp_error("browser could not open an instance page", error)
                        })
                }
                .boxed()
            })
            .await?;

        let cancel = CancellationToken::new();
        let keep = Arc::new(Mutex::new(page.target_id().inner().as_str().to_string()));

        let safe_gate = Arc::new(RequestGate::new(
            GateMode::Url,
            "browser",
            self.posture.clone(),
        ));
        let gate: GateSlot = Arc::new(Mutex::new(Arc::clone(&safe_gate)));

        // The pump writes the slot the handle reads: one `BlockedSlot` serves both.
        let blocked: BlockedSlot = Arc::new(Mutex::new(None));
        let events: EventSlot = Arc::new(Mutex::new(OperationEvents::default()));
        let dialog_policy: DialogPolicySlot = Arc::new(Mutex::new(DialogPolicy::Dismiss));
        let navigation: NavigationSlot = Arc::new(Mutex::new(NavigationStateData::default()));

        let gate_task = install_gate(
            &page,
            Arc::clone(&gate),
            Arc::clone(&blocked),
            cancel.clone(),
        )
        .await?;
        let dialog_task = install_dialog_dismissal(
            &page,
            cancel.clone(),
            Arc::clone(&events),
            Arc::clone(&dialog_policy),
        )
        .await?;
        let core = Arc::new(ChromiumInstanceCore {
            browser: Arc::clone(browser),
            context_id: context_id.clone(),
            safe_gate: Arc::clone(&safe_gate),
            posture: self.posture.clone(),
            file_gates: Arc::new(Mutex::new(HashMap::new())),
            pages: PageRegistry::new(),
            popup_posture: Mutex::new(PopupPosture::Close),
            popup_opened: Mutex::new(Vec::new()),
            active_events: Mutex::new(Some(Arc::clone(&events))),
            targets: Mutex::new(TargetAttribution::default()),
            internal_creation: Arc::new(tokio::sync::Mutex::new(())),
            internal_pending: AtomicUsize::new(0),
            internal_creation_done: Arc::new(tokio::sync::Notify::new()),
            cleanup_tasks: Arc::new(OwnedTaskRegistry::default()),
            instance_tasks: Mutex::new(Vec::new()),
            observability: Arc::new(BrowserObservability::default()),
            origin_script: Mutex::new(None),
            cancel: cancel.clone(),
            closed: AtomicBool::new(false),
            remote_filesystem: self.options.endpoint.is_some(),
            timeout_ms: spec.timeout_ms,
        });
        // Allocate the stable id BEFORE the first navigation so S8 events from that navigation
        // already carry the same page id later exposed by `pages`/`select_page`.
        let (page_id, parts) = core.pages.insert_with(|page_id| ChromiumPageParts {
            id: page_id,
            page: Arc::new(Mutex::new(page.clone())),
            scope: Arc::new(Mutex::new(GateScope::Url)),
            gate: Arc::clone(&gate),
            blocked: Arc::clone(&blocked),
            events: Arc::clone(&events),
            dialog_policy: Arc::clone(&dialog_policy),
            navigation: Arc::clone(&navigation),
            tasks: Arc::new(Mutex::new(Vec::new())),
            viewport: Arc::new(Mutex::new(spec.viewport)),
            keep: Arc::clone(&keep),
            state_script: Mutex::new(None),
            closed: Arc::new(AtomicBool::new(false)),
        })?;
        // Open the initial operation before any setup script or first navigation. The policy is
        // installed now so a beforeunload dialog during launch sees the caller's answer.
        let handle =
            ChromiumInstanceHandle::from_parts(Arc::clone(&core), Arc::clone(&parts), true);
        handle.begin_op();
        handle.install_dialog_policy(options.dialog.clone());
        let popup_task = install_instance_popup_manager(Arc::clone(&core), cancel.clone()).await?;
        let navigation_task =
            install_navigation_tracker(&page, cancel.clone(), Arc::clone(&navigation)).await?;
        let download_task = install_download_observer(
            Arc::clone(browser),
            page.clone(),
            cancel.clone(),
            Arc::clone(&events),
        )
        .await;
        let observability_task = install_observability(
            &page,
            page_id,
            Arc::clone(&core.observability),
            cancel.clone(),
        )
        .await;

        apply_viewport(&page, &spec.viewport).await?;
        apply_color_scheme(&page, ColorScheme::Light).await?;

        // THE FIRST NAVIGATION happens with the gate and observability already installed.
        if let Some(url) = &spec.url {
            let committed = navigate_and_wait(
                &page,
                url,
                options.wait_until,
                Duration::from_millis(spec.timeout_ms),
                &cancel,
                &events,
            )
            .await?;
            if !delay_elapsed(&cancel, options.delay_ms).await {
                return Err(EngineError::new("browser navigation delay was cancelled."));
            }
            let finished_url = if committed {
                url.clone()
            } else {
                page.url()
                    .await
                    .ok()
                    .flatten()
                    .unwrap_or_else(|| "about:blank".to_string())
            };
            navigation_explicitly_finished(&navigation, finished_url);
        }

        // The popup manager and its child registry belong to the instance, not the initial page.
        // Keeping this handle here preserves Keep/Close behavior after page-1 is killed and page-2
        // survives; close_instance is the only teardown point for this task.
        if let Ok(mut instance_tasks) = core.instance_tasks.lock() {
            instance_tasks.push(popup_task);
        }
        let mut tasks = vec![gate_task, dialog_task, navigation_task];
        if let Some(task) = download_task {
            tasks.push(task);
        }
        if let Some(task) = observability_task {
            tasks.push(task);
        }
        if let Ok(mut slot) = parts.tasks.lock() {
            *slot = tasks;
        }
        Ok(handle)
    }
}

impl InstanceLauncher for ChromiumInstanceLauncher {
    fn launch(
        &self,
        spec: &LaunchSpec,
    ) -> futures_util::future::BoxFuture<'_, Result<Box<dyn InstanceHandle>, EngineError>> {
        self.launch_with_options(spec, &NavigationOptions::default())
    }

    fn launch_with_options(
        &self,
        spec: &LaunchSpec,
        navigation: &NavigationOptions,
    ) -> futures_util::future::BoxFuture<'_, Result<Box<dyn InstanceHandle>, EngineError>> {
        // Owned before the block, as `BrowserEngine::open` documents.
        let spec = spec.clone();
        let navigation = navigation.clone();

        async move {
            let browser_options = self.options.clone();

            let browser = launch_chromium_with_timeout(&browser_options, spec.timeout_ms).await?;

            // R1's no-leak rule: a start that failed AFTER the browser was open closes it.
            // The launch timeout covers context/page creation and listener setup as well as
            // the initial navigation; a stalled CDP command must not leave the call pending.
            match tokio::time::timeout(
                Duration::from_millis(spec.timeout_ms),
                self.launch_inner(&browser, &spec, &navigation),
            )
            .await
            {
                Ok(Ok(handle)) => Ok(Box::new(handle) as Box<dyn InstanceHandle>),
                Ok(Err(error)) => {
                    browser.close_quiet().await;

                    Err(error)
                }
                Err(_) => {
                    browser.close_quiet().await;

                    Err(EngineError::new(format!(
                        "browser could not start an instance within {} ms.",
                        spec.timeout_ms
                    )))
                }
            }
        }
        .boxed()
    }
}

/// Evaluate the atomic native-select script until its strict selector resolves. Absent selectors
/// retain the normal actionability deadline; invalid elements/options refuse immediately without a
/// second timeout or any partial mutation.
async fn select_option_with_deadline(
    page: &Page,
    spec: &SelectOptionSpec,
    deadline: OperationDeadline,
) -> Result<(), InteractionFailure> {
    spec.validate().map_err(InteractionFailure::Other)?;
    let script = select_option_script(spec);
    let mut absent = false;
    let mut ever_matched = false;
    let mut last: Option<Box<str>> = None;

    loop {
        if deadline.is_expired() {
            break;
        }
        let evaluated =
            tokio::time::timeout(deadline.remaining(), page.evaluate(script.clone())).await;
        if deadline.is_expired() {
            break;
        }
        if let Ok(Ok(result)) = evaluated {
            let value = result.value().cloned().unwrap_or(Value::Null);
            match value.get("status").and_then(Value::as_str) {
                Some("ready") => {
                    let input_events = value.get("inputEvents").and_then(Value::as_u64);
                    let change_events = value.get("changeEvents").and_then(Value::as_u64);
                    if input_events == Some(1) && change_events == Some(1) {
                        return Ok(());
                    }
                    return Err(InteractionFailure::Other(EngineError::new(
                        "browser selectOption returned an invalid event receipt.",
                    )));
                }
                Some("error") => {
                    return Err(InteractionFailure::Other(selection_error(
                        &spec.selector,
                        &value,
                    )));
                }
                Some("multiple") => {
                    return Err(InteractionFailure::Multiple {
                        count: value
                            .get("count")
                            .and_then(Value::as_u64)
                            .map(|count| count as usize),
                    });
                }
                Some("waiting") => {
                    ever_matched = true;
                    absent = false;
                    let reason = value
                        .get("reason")
                        .and_then(Value::as_str)
                        .unwrap_or("unknown");
                    if reason == super::actionability::CROSS_ORIGIN_FRAME_REASON {
                        return Err(super::actionability::cross_origin_interaction_failure(
                            &value,
                        ));
                    }
                    last = Some(reason.into());
                }
                Some("absent") => absent = !ever_matched,
                _ => {
                    return Err(InteractionFailure::Other(EngineError::new(
                        "browser selectOption returned an invalid selector response.",
                    )));
                }
            }
        }
        if deadline.is_expired() {
            break;
        }
        tokio::time::sleep(deadline.remaining().min(Duration::from_millis(100))).await;
    }

    Err(InteractionFailure::from(
        deadline.actionability_timeout(last, absent),
    ))
}

/// The actionability wiring (E): the page's evaluator behind the poll driver.
pub async fn wait_actionable(
    page: &Page,
    selector: &str,
    timeout_ms: u64,
) -> Result<(f64, f64), ActionabilityFailure> {
    wait_actionable_with_deadline(page, selector, OperationDeadline::new(timeout_ms)).await
}

/// Deadline-aware actionability used by click/type/hover/drag so a later CDP stage receives only
/// the unexpired portion of the original operation budget.
pub(crate) async fn wait_actionable_with_deadline(
    page: &Page,
    selector: &str,
    deadline: OperationDeadline,
) -> Result<(f64, f64), ActionabilityFailure> {
    poll_actionability_with_deadline(
        |script| {
            let page = page.clone();

            async move {
                page.evaluate(script)
                    .await
                    .map(|result| result.value().cloned().unwrap_or(Value::Null))
                    .map_err(|error| error.to_string())
            }
            .boxed()
        },
        selector,
        deadline,
        true,
    )
    .await
}

#[cfg(test)]
mod c1_network_idle_tests {
    use super::NetworkActivity;
    use std::time::Duration;

    #[tokio::test(start_paused = true)]
    async fn zero_requests_still_require_the_exact_500ms_quiet_window() {
        let activity = NetworkActivity::default();
        let load = tokio::time::Instant::now();
        assert_eq!(activity.quiet_since(load), Some(load));

        tokio::time::advance(Duration::from_millis(499)).await;
        let since = activity.quiet_since(load).expect("quiet start");
        assert_eq!(
            tokio::time::Instant::now().saturating_duration_since(since),
            Duration::from_millis(499)
        );
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(
            tokio::time::Instant::now().saturating_duration_since(since),
            Duration::from_millis(500)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn late_request_activity_resets_the_continuous_quiet_window() {
        let mut activity = NetworkActivity::default();
        activity.request_started("request-a".to_string());
        activity.request_started("request-b".to_string());
        activity.request_finished("request-a");
        let load = tokio::time::Instant::now();
        assert_eq!(activity.quiet_since(load), None);

        activity.request_finished("request-b");
        let finished = tokio::time::Instant::now();
        assert_eq!(activity.quiet_since(load), Some(finished));
        tokio::time::advance(Duration::from_millis(250)).await;

        activity.request_started("late-request".to_string());
        assert_eq!(activity.quiet_since(load), None);
        activity.request_finished("late-request");
        let restarted = tokio::time::Instant::now();
        assert_eq!(activity.quiet_since(load), Some(restarted));
        tokio::time::advance(Duration::from_millis(499)).await;
        assert_eq!(
            tokio::time::Instant::now().saturating_duration_since(restarted),
            Duration::from_millis(499)
        );
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(
            tokio::time::Instant::now().saturating_duration_since(restarted),
            Duration::from_millis(500)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn unrelated_completion_does_not_reset_network_activity() {
        let mut activity = NetworkActivity::default();
        activity.request_started("known".to_string());
        let before = activity.last_activity;
        activity.request_finished("unknown");
        assert_eq!(activity.last_activity, before);
        assert!(activity.requests.contains("known"));
    }
}

#[cfg(test)]
mod c1_popup_tests {
    use super::popup_target_suppressed;

    #[test]
    fn suppression_tracks_only_internal_or_ledger_targets() {
        // The internally-created target itself stays suppressed, while an unrelated target created
        // in the same operation is not hidden by a global time window.
        assert!(popup_target_suppressed(true, false));
        assert!(!popup_target_suppressed(false, false));
        assert!(popup_target_suppressed(false, true));
        assert!(popup_target_suppressed(true, true));
    }
}

#[cfg(test)]
mod c3_cleanup_tests {
    use super::{NavigationPumpGuard, TargetAttribution, target_error_is_gone};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio_util::sync::CancellationToken;

    struct TaskDrop(Arc<AtomicBool>);

    impl Drop for TaskDrop {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }

    #[tokio::test]
    async fn dropping_navigation_pump_guard_cancels_and_aborts_the_pump() {
        let cancel = CancellationToken::new();
        let token = cancel.clone();
        let dropped = Arc::new(AtomicBool::new(false));
        let started = Arc::new(AtomicBool::new(false));
        let task_dropped = Arc::clone(&dropped);
        let task_started = Arc::clone(&started);
        let task = tokio::spawn(async move {
            task_started.store(true, Ordering::Release);
            let _drop = TaskDrop(task_dropped);
            std::future::pending::<()>().await;
        });
        let guard = NavigationPumpGuard::new(cancel, vec![task]);
        for _ in 0..10 {
            if started.load(Ordering::Acquire) {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(started.load(Ordering::Acquire), "pump did not start");
        drop(guard);
        assert!(token.is_cancelled());
        for _ in 0..10 {
            tokio::task::yield_now().await;
            if dropped.load(Ordering::Acquire) {
                break;
            }
        }
        assert!(dropped.load(Ordering::Acquire), "pump task was detached");
    }

    #[test]
    fn cap_setup_and_late_success_cleanup_retain_exact_attribution_until_destroyed() {
        let mut targets = TargetAttribution::default();
        // Cap failure: internal marker survives ledger-slot refusal and asynchronous close.
        targets.internal.insert("cap-target".to_string());
        targets.mark_closing("cap-target");
        // Setup failure: a popup candidate being torn down is suppressed without an internal marker.
        targets.mark_closing("setup-target");
        // Late HTML success: the replaced old target remains attributed after the new one commits.
        targets.internal.insert("old-target".to_string());
        targets.mark_closing("old-target");

        assert!(targets.suppressed("cap-target"));
        assert!(targets.suppressed("setup-target"));
        assert!(targets.suppressed("old-target"));
        assert!(!targets.suppressed("unrelated-popup"));

        // A failed close does not retire ownership; only confirmed destruction does.
        targets.mark_destroyed("cap-target");
        targets.mark_destroyed("setup-target");
        targets.mark_destroyed("old-target");
        assert!(!targets.suppressed("cap-target"));
        assert!(!targets.suppressed("setup-target"));
        assert!(!targets.suppressed("old-target"));
    }

    #[test]
    fn gone_target_errors_are_distinguished_from_live_close_failures() {
        assert!(target_error_is_gone("Target ... not found"));
        assert!(target_error_is_gone("No such target"));
        assert!(!target_error_is_gone("Target is still busy"));
    }
}

#[cfg(test)]
mod c4_cleanup_tests {
    use super::{OwnedTaskRegistry, TargetAttribution, TargetExistence, new_internal_candidates};
    use chromiumoxide::cdp::browser_protocol::target::{TargetId, TargetInfo};
    use std::collections::HashSet;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    fn info(id: &str, opener: Option<&str>, url: &str) -> TargetInfo {
        let mut builder = TargetInfo::builder()
            .target_id(TargetId::from(id.to_string()))
            .r#type("page")
            .title("")
            .url(url)
            .attached(true)
            .can_access_opener(false);
        if let Some(opener) = opener {
            builder = builder.opener_id(TargetId::from(opener.to_string()));
        }
        builder.build().expect("target info")
    }

    #[test]
    fn aborted_after_create_before_response_reconciles_only_new_internal_candidates() {
        let before = HashSet::from(["existing".to_string()]);
        let infos = vec![
            info("existing", None, "about:blank"),
            info("created-internal", None, "about:blank"),
            info("normal-popup", Some("existing"), "about:blank"),
            info("navigated-internal", None, "https://example.test/"),
        ];
        let candidates = new_internal_candidates(Some(&before), &infos);
        assert_eq!(
            candidates
                .iter()
                .map(|id| id.inner().as_str().to_string())
                .collect::<Vec<_>>(),
            vec!["created-internal".to_string()]
        );
    }

    #[test]
    fn unknown_close_probe_retries_retain_marker_until_coalesced_destruction() {
        let mut targets = TargetAttribution::default();
        targets.internal.insert("target".to_string());
        targets.mark_closing("target");
        // Ledger removal and repeated unknown/failed probes do not prove absence.
        targets.internal.remove("target");
        for _ in 0..3 {
            assert!(targets.note_existence("target", TargetExistence::Unknown));
            assert!(targets.is_closing("target"));
        }
        assert!(targets.note_existence("target", TargetExistence::Present));
        // A delayed/coalesced Target.targetDestroyed or an explicit absent probe is terminal proof.
        assert!(!targets.note_existence("target", TargetExistence::Absent));
        assert!(!targets.suppressed("target"));
        assert!(!targets.is_closing("target"));
    }

    #[test]
    fn delayed_destruction_event_is_distinct_from_close_failure() {
        let mut targets = TargetAttribution::default();
        targets.mark_closing("close-failure");
        // A failed close leaves an unknown live target owned by exact attribution.
        assert!(targets.note_existence("close-failure", TargetExistence::Unknown));
        assert!(targets.suppressed("close-failure"));
        // Only the later destruction event/proof releases that ownership.
        targets.mark_destroyed("close-failure");
        assert!(!targets.suppressed("close-failure"));
    }

    struct TaskDrop(Arc<AtomicBool>);

    impl Drop for TaskDrop {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }

    #[tokio::test]
    async fn detached_popup_get_page_and_close_children_are_aborted_and_joined() {
        let registry = Arc::new(OwnedTaskRegistry::default());
        let register_dropped = Arc::new(AtomicBool::new(false));
        let close_dropped = Arc::new(AtomicBool::new(false));
        let register_task_dropped = Arc::clone(&register_dropped);
        registry.spawn("popup-register:target", async move {
            let _drop = TaskDrop(register_task_dropped);
            std::future::pending::<()>().await;
        });
        let close_task_dropped = Arc::clone(&close_dropped);
        registry.spawn("popup-close:target", async move {
            let _drop = TaskDrop(close_task_dropped);
            std::future::pending::<()>().await;
        });
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        registry.finish().await;
        assert!(
            register_dropped.load(Ordering::Acquire),
            "get_page child was detached"
        );
        assert!(
            close_dropped.load(Ordering::Acquire),
            "close child was detached"
        );
        assert!(registry.tasks.lock().expect("tasks").is_empty());
    }
}
