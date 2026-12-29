//! The canvas family's three doors: `canvas` (the lifecycle table), `userDraw` (the batch
//! mutation), and `userView` (the look door with the media tail).
//!
//! TypeScript origins
//! ------------------
//!   * `src/engine/tools/canvas/index.ts` (`createCanvasTool` :330-425, `createUserDrawTool`
//!     :581-642, `createCanvasToolset` :671-692) — the argument tables, the kind-first
//!     dispatch and the shared toolset;
//!   * `src/engine/tools/surface/index.ts` (`createUserViewTool` :298-405) — the look
//!     door's body: resolve, capability, kind, registry guard, the target clamp, the
//!     render, and the `toolMedia` tail;
//!   * `src/engine/tools/browser/media.ts` `attachmentFor` (:91-108) — the attachment
//!     tail with the canvas id as the file stem (`canvas-<uuid>.png` / `canvas-<uuid>-2.png`; the
//!     `shot-` id prefix stays for every caller);
//!   * `src/engine/tools/runtime/{canvas,userDraw,userView}.tool.ts` — the rows'
//!     registration contracts (session-bound, searchable, `activation: canvas`).
//!
//! WHY THE DOORS TAKE THE REGISTRY AND THE ROUTER
//! ----------------------------------------------
//! One registry is shared by three doors (TS `createCanvasToolset`): an id `canvas`
//! reports is an id `userDraw` mutates and `userView` renders. The dispatch resolves the
//! CALLING SESSION'S registry (the W4b per-session map) and builds the router around it;
//! the doors then do exactly what the TS closures do — argument policy here, state and
//! rules in the registry.
//!
//! `userDraw` RETURNS TEXT ONLY (§2/D3, the load-bearing rule): the value is the receipt
//! of a document mutation and carries no attachment, on purpose — the context trimmer's
//! duplicate rule can only withhold calls whose ARGUMENTS are identical, and every batch
//! has different ones, so an image here would survive every turn. A test pins the shape.

use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;

use crate::config::CanvasOptions;
use crate::contract::{AttachmentKind, HarnessAttachment};
use crate::tools::InstanceOwner;
use crate::tools::browser::CapturedImage;
use crate::tools::canvas::registry::{
    CanvasDrawInput, CanvasRegistry, CanvasRenderInput, CanvasStartInput, view_cancelled_message,
};
use crate::tools::canvas::scene::CanvasRect;
use crate::tools::fit::clamp_target;
use crate::tools::result::{MAX_DOWNLOAD_ATTACHMENT_BYTES, TOOL_MEDIA_BRAND};
use crate::tools::surface::{SurfaceKind, SurfaceRouter, surface_kind_name};

// ---------------------------------------------------------------------------
// Small total helpers
// ---------------------------------------------------------------------------

/// A non-object argument reaches the body only as the empty object (the dispatch gate
/// refuses other shapes first); TS's `argumentRecord` maps the same input to `{}`.
fn argument_record(arguments: &Value) -> serde_json::Map<String, Value> {
    match arguments {
        Value::Object(object) => object.clone(),
        _ => serde_json::Map::new(),
    }
}

/// One model-facing figure the way `JSON.stringify` prints it: a whole f64 is an integer,
/// `-0` folds to `0`, and everything else is the shortest round-trip form.
fn number_value(value: f64) -> Value {
    // MAX_SAFE_INTEGER (2^53 - 1): above it the integer spelling would lose digits.
    if value.fract() == 0.0 && value.abs() < 9_007_199_254_740_992.0 {
        json!(value as i64)
    } else {
        json!(value)
    }
}

/// The bounds projection (TS `CanvasBounds`): the four figures, `round3`-ed by the
/// registry, printed the way JSON prints them.
fn bounds_json(bounds: &CanvasRect) -> Value {
    json!({
        "x": number_value(bounds.x),
        "y": number_value(bounds.y),
        "width": number_value(bounds.width),
        "height": number_value(bounds.height),
    })
}

// ---------------------------------------------------------------------------
// `canvas` — the lifecycle door (§5.1)
// ---------------------------------------------------------------------------

/// The action vocabulary (§5.1), in the order the schema lists it.
const CANVAS_ACTIONS: [&str; 5] = ["start", "list", "kill", "killAll", "clear"];

/// Which arguments each action may carry (§5.1's table, as data). `start` refuses `id`
/// because it ISSUES the id, and `list`/`killAll` refuse everything because they already
/// report or close every live canvas. Anything a model passes that the action cannot use
/// is a refusal rather than a silent ignore: an argument that had no effect leaves the
/// model believing something happened.
fn action_arguments(action: &str) -> &'static [&'static str] {
    match action {
        "start" => &["width", "height", "background"],
        "kill" | "clear" => &["id"],
        _ => &[],
    }
}

/// The four arguments the schema declares, so the body's "refuses X" check has a closed
/// list (a key outside these four is the schema's `additionalProperties: false` business).
const CANVAS_ARGUMENT_NAMES: [&str; 4] = ["id", "width", "height", "background"];

/// The tool body: parse the action table, then run the resolved action against the
/// registry. The registry owns the geometry, the background and every sentence about
/// them (one place — the schema bounds and the refusal sentences cannot disagree).
///
/// # Errors
///
/// The action-table refusal or the registry's sentence, verbatim.
pub async fn canvas(registry: &CanvasRegistry, arguments: &Value) -> Result<Value, String> {
    canvas_owned(registry, arguments, InstanceOwner::default()).await
}

/// The dispatch-owned canvas door. Ownership is consumed only by `start`; list/kill/clear keep
/// their existing model-facing receipts and later operations never reassign the entry owner.
pub async fn canvas_owned(
    registry: &CanvasRegistry,
    arguments: &Value,
    owner: InstanceOwner,
) -> Result<Value, String> {
    let object = argument_record(arguments);

    // A missing `action` is "start", the same default `browser` gives its first action:
    // the schema requires the field, but the runtime door does not enforce `required`,
    // and the first thing a caller of this tool wants is a canvas.
    let action = match object.get("action") {
        None => "start".to_string(),
        Some(value) => {
            let Some(text) = value.as_str().filter(|text| CANVAS_ACTIONS.contains(text)) else {
                return Err(format!(
                    "canvas \"action\" must be one of {}; got {}; action \"start\" opens one, action \"list\" reports the live ids.",
                    CANVAS_ACTIONS.join(", "),
                    value
                ));
            };

            text.to_string()
        }
    };

    let present: Vec<&str> = CANVAS_ARGUMENT_NAMES
        .iter()
        .filter(|name| object.get(**name).is_some())
        .copied()
        .collect();

    let allowed = action_arguments(&action);
    let extra: Vec<&str> = present
        .iter()
        .filter(|name| !allowed.contains(name))
        .copied()
        .collect();

    match action.as_str() {
        "start" => {
            if extra.contains(&"id") {
                return Err(
                    "canvas action \"start\" issues its own id; \"id\" names an existing canvas to \"kill\" or \"clear\"."
                        .to_string(),
                );
            }

            let result = registry.start_owned(
                CanvasStartInput {
                    width: object.get("width").cloned(),
                    height: object.get("height").cloned(),
                    background: object.get("background").cloned(),
                },
                owner,
            )?;

            Ok(json!({
                "id": result.id,
                "width": result.width,
                "height": result.height,
                "background": result.background,
                "revision": result.revision,
                "ops": result.ops,
            }))
        }

        "list" => {
            if !extra.is_empty() {
                return Err(drop_sentence("list", &extra));
            }

            // Plain JSON, bounded by the cap, in start order. Never media: this answers
            // "which ids do I have", not "what does the drawing look like".
            let canvases = registry
                .list()
                .into_iter()
                .map(|summary| {
                    json!({
                        "id": summary.id,
                        "width": summary.width,
                        "height": summary.height,
                        "background": summary.background,
                        "revision": summary.revision,
                        "ops": summary.ops,
                        "startedAt": summary.started_at,
                    })
                })
                .collect::<Vec<_>>();

            Ok(json!({ "canvases": canvases }))
        }

        "kill" => {
            if !extra.is_empty() {
                return Err(drop_sentence("kill", &extra));
            }

            // An unknown id is a FAILURE, not a no-op (the registry's own sentence). The
            // raw `id` value goes to the registry, which shape-checks it exactly where
            // TS does (`requireEntry` → `requireId`).
            let killed = registry
                .kill(object.get("id").unwrap_or(&Value::Null))
                .await?;

            Ok(json!({ "id": killed, "killed": true }))
        }

        "killAll" => {
            if !extra.is_empty() {
                return Err(drop_sentence("killAll", &extra));
            }

            let killed = registry.kill_all().await;

            Ok(json!({ "killed": killed }))
        }

        // `clear` — empties the scene and keeps the id (§8.5), the escape hatch for a
        // canvas that has run past `maxSceneOps`.
        _ => {
            if !extra.is_empty() {
                return Err(drop_sentence("clear", &extra));
            }

            let result = registry
                .clear(object.get("id").unwrap_or(&Value::Null))
                .await?;

            Ok(json!({
                "id": result.id,
                "cleared": true,
                "revision": result.revision,
            }))
        }
    }
}

/// The per-action "takes no other argument" refusal, naming each dropped argument.
fn drop_sentence(action: &str, extra: &[&str]) -> String {
    format!(
        "canvas action \"{action}\" {} and takes no other argument; drop {}.",
        match action {
            "list" => "reports every live canvas",
            "kill" => "closes one canvas by \"id\"",
            "killAll" => "closes every live canvas",
            _ => "empties one canvas by \"id\"",
        },
        extra
            .iter()
            .map(|name| format!("\"{name}\""))
            .collect::<Vec<_>>()
            .join(", ")
    )
}

// ---------------------------------------------------------------------------
// `userDraw` — the batch mutation (§5.2)
// ---------------------------------------------------------------------------

/// The sentence a non-canvas surface earns (§5.2, verbatim for a browser id): the kind,
/// the id, the capability this verb needs, and the tools that own the job.
fn user_draw_surface_message(kind: &str, id: &str) -> String {
    format!(
        "userDraw draws on canvas surfaces; \"{id}\" is a {kind} surface — drive it with userClick/userType, or capture it with screenshot."
    )
}

/// The capability-form refusal (§6.4: the sentence names the MISSING CAPABILITY). With
/// the v1 table only a kind with `draw: false` reaches this, which today means browser —
/// and that case is answered by the friendlier sentence above, so this one is the guard
/// for a future kind that has no drawing at all.
fn user_draw_capability_message(kind: &str, id: &str) -> String {
    format!(
        "userDraw needs a surface that accepts drawing; \"{id}\" is a {kind} surface and has no draw capability."
    )
}

/// The tool body: resolve the surface through the router, check the KIND FIRST (a
/// browser entry has `draw: false`, so a capability check first would answer every
/// browser id with the generic line and the §5.2 sentence would never be reachable),
/// then the capability guard, then the registry guard — and everything below is the
/// registry's contract, ON the canvas' own queue.
///
/// # Errors
///
/// The router's sentences, the two refusal sentences above, or the registry's.
pub async fn user_draw(
    router: &SurfaceRouter,
    arguments: &Value,
    signal: &CancellationToken,
) -> Result<Value, String> {
    let object = argument_record(arguments);

    // The router owns the shape verdict, the reserved `game-` kind, and the
    // "not configured" sentence — one source for all three.
    let entry = router.resolve(object.get("surfaceId").unwrap_or(&Value::Null))?;

    // ORDER MATTERS (§5.2 + acceptance): the KIND check runs first, because for every
    // kind in the v1 table it is the more specific diagnosis.
    if entry.kind != SurfaceKind::Canvas {
        return Err(user_draw_surface_message(
            surface_kind_name(&entry.kind),
            &entry.id,
        ));
    }

    if !entry.capabilities.draw {
        return Err(user_draw_capability_message(
            surface_kind_name(&entry.kind),
            &entry.id,
        ));
    }

    // The router guarantees a canvas entry carries the canvas registry; the guard is for
    // a hand-built entry, and it says so rather than crashing on undefined.
    let Some(registry) = entry.canvas.as_ref() else {
        return Err(format!(
            "userDraw cannot reach the canvas registry for \"{}\"; this harness resolved a canvas surface with no registry behind it.",
            entry.id
        ));
    };

    // The registry's contract, on the canvas' own queue: the whole-batch validation,
    // the `expects` guard, the scene caps, and the bounds/clipped verdict. The tool
    // deliberately does not pre-validate — a second copy of those rules in the door is a
    // second place to be wrong.
    let result = registry
        .draw(CanvasDrawInput {
            id: entry.id.clone(),
            ops: object.get("ops").cloned().unwrap_or(Value::Null),
            expects: object.get("expects").cloned(),
            signal: Some(signal.clone()),
        })
        .await?;

    // TEXT ONLY, never an attachment (§2/D3): the receipt of a document mutation.
    Ok(json!({
        "surfaceId": result.surface_id,
        "applied": result.applied,
        "revision": result.revision,
        "sceneOps": result.scene_ops,
        "bounds": result.bounds.as_ref().map(bounds_json).unwrap_or(Value::Null),
        "clipped": result.clipped,
    }))
}

// ---------------------------------------------------------------------------
// `userView` — the look door (§5.3)
// ---------------------------------------------------------------------------

/// A browser id (§5.3, verbatim). It names the tool that owns the page camera and the
/// field that field means there, so the caller does not have to guess that `screenshot`
/// has a `browserId` argument.
fn user_view_surface_message(kind: &str, id: &str) -> String {
    format!(
        "userView renders canvas surfaces; \"{id}\" is a {kind} surface — capture it with screenshot and \"browserId\"."
    )
}

/// A kind with no look capability at all. Every configured kind has `view: true` in the
/// v1 table, so this is the guard for a future kind rather than a live path.
fn user_view_capability_message(kind: &str, id: &str) -> String {
    format!(
        "userView needs a surface that can be rendered; \"{id}\" is a {kind} surface and has no view capability."
    )
}

/// The `timeoutMs` read (§5.3): absent is the documented default (a 0 would mean "no
/// time at all" to every renderer); the bound is quoted in the refusal.
fn read_timeout(value: Option<&Value>) -> Result<u64, String> {
    let Some(value) = value else {
        return Ok(crate::tools::canvas::render::DEFAULT_CANVAS_RENDER_TIMEOUT_MS);
    };

    let Some(parsed) = value.as_i64() else {
        return Err(format!(
            "userView \"timeoutMs\" must be an integer between 1000 and 120000; got {}.",
            value
        ));
    };

    if !(1000..=120_000).contains(&parsed) {
        return Err(format!(
            "userView \"timeoutMs\" is {}, outside the range 1000-120000; make it smaller to bound the render, or larger to allow a slow host.",
            value
        ));
    }

    Ok(parsed as u64)
}

/// The `maxBytes` read: `0` is meaningful ("the profile"), and `clamp_target` already
/// treats a non-positive figure as unset — refusing the shape here is about the
/// SENTENCE, which names the argument, rather than about a silent default.
fn read_max_bytes(value: Option<&Value>) -> Result<Option<u64>, String> {
    let Some(value) = value else {
        return Ok(None);
    };

    let Some(parsed) = value.as_i64() else {
        return Err(format!(
            "userView \"maxBytes\" must be an integer at or above 0; got {}.",
            value
        ));
    };

    if parsed < 0 {
        return Err(format!(
            "userView \"maxBytes\" must be an integer at or above 0; got {}.",
            value
        ));
    }

    Ok(Some(parsed as u64))
}

/// One fitted image → one validated attachment: `shot-N` ids (the prefix stays for every
/// caller), `[Image N]` markers, the CANVAS id as the file stem (`canvas-<uuid>.png` first,
/// then `canvas-<uuid>-2.png`), the decoded byte length as `size`, and the canonical base64
/// of the same bytes as `data` (TS `attachmentFor` with the file stem).
fn attachment_for(image: &CapturedImage, index: usize, stem: &str) -> HarnessAttachment {
    let at = index + 1;
    let extension = if image.mime == "image/png" {
        "png"
    } else {
        "jpeg"
    };

    HarnessAttachment {
        id: format!("shot-{at}"),
        kind: AttachmentKind::Image,
        marker: format!("[Image {at}]"),
        name: if index == 0 {
            format!("{stem}.{extension}")
        } else {
            format!("{stem}-{at}.{extension}")
        },
        mime: image.mime.to_owned(),
        size: image.data.len() as u64,
        data: BASE64.encode(&image.data),
    }
}

/// The tool body: resolve, capability, kind, registry guard, the target clamp, the
/// render ON the canvas' own queue (raced against the call's cancellation), and the
/// media tail shared with `screenshot` down to the helper.
///
/// NO VOLATILE FIELD (§2 — the load-bearing rule): every argument is stable, so two
/// calls with the same arguments ARE the same view, and that is the only reason the
/// context trimmer's duplicate rule (when enabled) can withhold the older images.
///
/// # Errors
///
/// The router's sentences, the two refusal sentences above, the argument sentences, or
/// the registry's.
pub async fn user_view(
    router: &SurfaceRouter,
    arguments: &Value,
    configuration: &CanvasOptions,
    signal: &CancellationToken,
) -> Result<Value, String> {
    let object = argument_record(arguments);

    // 1. Resolve the surface. The router answers the shape, the reserved `game-` kind,
    //    and the "not configured" verdict.
    let entry = router.resolve(object.get("surfaceId").unwrap_or(&Value::Null))?;

    if !entry.capabilities.view {
        return Err(user_view_capability_message(
            surface_kind_name(&entry.kind),
            &entry.id,
        ));
    }

    // v1 renders canvas and nothing else (D5). A browser DOES have a `view` capability —
    // through `screenshot` — which is exactly why the sentence below names that tool
    // rather than claiming the surface cannot be seen.
    if entry.kind != SurfaceKind::Canvas {
        return Err(user_view_surface_message(
            surface_kind_name(&entry.kind),
            &entry.id,
        ));
    }

    let Some(registry) = entry.canvas.as_ref() else {
        return Err(format!(
            "userView cannot reach the canvas registry for \"{}\"; this harness resolved a canvas surface with no registry behind it.",
            entry.id
        ));
    };

    // 2. The target bytes, computed the way `screenshot` computes them (§7.4 step 2):
    //    caller → configuration → profile, then clamped to the profile.
    let target_bytes = clamp_target(
        read_max_bytes(object.get("maxBytes"))?.unwrap_or(0),
        configuration.max_bytes,
        MAX_DOWNLOAD_ATTACHMENT_BYTES,
    );

    let timeout_ms = read_timeout(object.get("timeoutMs"))?;

    // 3. The render, ON the canvas' own queue, raced against the call's cancellation (the
    //    engine seam carries no token; the race is this port's answer to one).
    let rendered = tokio::select! {
        biased;
        () = signal.cancelled() => Err(view_cancelled_message(&entry.id)),
        outcome = registry.render(CanvasRenderInput {
            id: entry.id.clone(),
            region: object.get("region").cloned(),
            target_bytes,
            timeout_ms,
            signal: Some(signal.clone()),
        }) => outcome,
    };

    let rendered = rendered?;

    // The image is the observation and the summary is its identity (§5.3): four fields,
    // no prose. With a `region` the geometry is the region's own — which the registry
    // already computed, so the summary and the crop cannot drift.
    let summary = json!({
        "surfaceId": entry.id,
        "revision": rendered.revision,
        "width": rendered.width,
        "height": rendered.height,
    });

    // 4. The media tail: the geometry the summary reports, the same attachment shape the
    //    validator demands, and the canvas id as the file stem. A canvas never tiles
    //    today (4096 px is under the 16,384 px capture ceiling), so exactly one
    //    attachment comes back in v1.
    Ok(json!({
        TOOL_MEDIA_BRAND: rendered.images
            .iter()
            .enumerate()
            .map(|(index, image)| attachment_for(image, index, &entry.id))
            .collect::<Vec<HarnessAttachment>>(),
        "content": summary,
    }))
}
