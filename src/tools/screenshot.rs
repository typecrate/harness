//! The `screenshot` tool door: argument validation, both capture arms (one-shot render and
//! the live `browserId` capture), the band-capture wrapper over the engine session, and the
//! media tail. The production [`BrowserHost`] is NOT here: W4b wired
//! [`crate::tools::browser::hosts`] (`SessionBrowserHost` per session + the
//! `BrowserHostMap` no-session bucket), and the pool-only `ChromiumHost` this file used to
//! carry was removed with them (T28/W14a).
//!
//! TypeScript origins
//! ------------------
//!   * `src/engine/tools/browser/index.ts` `createScreenshotTool` (`:561-945`) — the body:
//!     exclusivity, the bounded reads, the `browserId` refusals, the source resolution, the
//!     target clamp and the `toolMedia('', attachments)` tail;
//!   * `src/engine/tools/browser/fit.ts` — the ladder, ported in [`crate::tools::fit`];
//!   * `src/engine/tools/browser/media.ts` `attachmentFor` (`:91-108`) — the attachment tail;
//!   * `src/engine/tools/browser/playwright.ts` — the band capture + fallback (`:1643-1778`),
//!     the settlement waits (`:1484-1592`, engine-side in this port), and the header readers
//!     (`:295-343`, ported in [`crate::tools::fit`]);
//!   * `src/engine/tools/browser/instances.ts:773-815` — the live `browserId` capture arm;
//!   * `src/server/harnesses/browser.ts:111-115` — the unconfigured hint (adapted to the Rust
//!     env surface below).
//!
//! THE TOOL IS A SENSOR: the image IS the result — empty content, attachments only. The
//! envelope is the `__toolMedia` brand the dispatch gate (`result::tool_media_cap_refusal`)
//! validates against the download profile before the outcome may commit; the ladder's target
//! is clamped at the same profile, so a fit that meets the target cannot then be refused.
//!
//! THE LIVE ARM'S SEAM (W4b, closed): [`crate::tools::browser::hosts::SessionBrowserHost`]
//! implements [`BrowserHost::instance`] as the CALLING session's `BrowserRegistry::session` —
//! the live page of a `browser-N` id — so the `browserId` arm captures end to end
//! (`tests/browser_tools.rs`), and the no-session bucket answers the registry's own
//! unknown-id sentence for an absent session.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use futures_util::FutureExt as _;
use futures_util::future::BoxFuture;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use crate::config::BrowserOptions;
use crate::contract::{AttachmentKind, HarnessAttachment};
use crate::ports::BrowserHost;
use crate::tools::browser::capture::{
    DEFAULT_VIEWPORT_HEIGHT, DEFAULT_VIEWPORT_WIDTH, FILE_EXTENSIONS,
};
use crate::tools::browser::gate::{GatePosture, gate_page_url, normalize_page_url};
use crate::tools::browser::{
    BrowserSession, CaptureSpec, CapturedImage, ColorScheme, DocumentSize, EngineError,
    OpenRequest, PageSource, SettleRequest, ViewportSpec, WaitUntil,
};
use crate::tools::fit::{
    CaptureSink, band_geometry_matches, band_pixel_size, clamp_target, fit_labels_for_target,
    fit_screenshot, read_image_dimensions,
};
use crate::tools::result::{MAX_DOWNLOAD_ATTACHMENT_BYTES, TOOL_MEDIA_BRAND};

// ---------------------------------------------------------------------------
// The bounds and defaults (§3), stated once — the schema repeats them, the body enforces them
// ---------------------------------------------------------------------------

// TS `MAX_SELECTOR_CHARS` (`index.ts:164`). The TS bound measures UTF-16 code units
// (`String.length`); a Rust `char` count is the honest mirror for the values a CSS selector
// actually carries.
pub const MAX_SELECTOR_CHARS: usize = 512;
/// TS `readBoundedNumber`'s ceiling for `maxBytes` (`Number.MAX_SAFE_INTEGER`).
pub const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;
/// The settle-delay default (TS `DEFAULT_DELAY_MS`).
pub const DEFAULT_DELAY_MS: u64 = 300;

// ---------------------------------------------------------------------------
// The refusal sentences — TS-verbatim (`index.ts:225-323`, `:717-891`)
// ---------------------------------------------------------------------------

const SOURCES_NONE: &str =
    "screenshot needs exactly one of \"url\", \"html\", \"file\", or \"browserId\".";
const SOURCES_MANY: &str = "screenshot accepts only one source: pass one of \"url\", \"html\", \"file\", or \"browserId\".";
const URL_INVALID: &str = "screenshot \"url\" must be an absolute http(s) URL without credentials.";
const BASEURL_WITH_URL: &str =
    "screenshot \"baseUrl\" is only accepted with \"html\"; a url is already its own base.";
const BASEURL_WITH_FILE: &str = "screenshot \"baseUrl\" is only accepted with \"html\"; a file derives its base from its own URL.";
const BASEURL_WITH_INSTANCE: &str = "screenshot \"baseUrl\" is only accepted with \"html\"; a live instance is already on its page.";
const BASEURL_INVALID: &str = "screenshot \"baseUrl\" must be an absolute http(s) URL.";
const HTML_EMPTY: &str = "screenshot \"html\" must be a non-empty HTML string.";
const FILE_EMPTY: &str =
    "screenshot \"file\" must be a path to a local .html, .htm, .xhtml, or .svg file.";
const FILE_NUL: &str = "screenshot \"file\" must not contain a NUL character.";
const VIEWPORT_SHAPE: &str = "screenshot \"viewport\" must be an object with \"width\", \"height\", and optional \"deviceScaleFactor\".";
const SELECTOR_EMPTY: &str = "screenshot \"waitForSelector\" must be a non-empty CSS selector.";
const BROWSER_ID_SHAPE: &str = "screenshot \"browserId\" must be an instance id the browser tool reported, like \"browser-1\".";
const VIEWPORT_WITH_INSTANCE: &str = "screenshot \"viewport\" is not accepted with \"browserId\"; the instance keeps the viewport `browser` action \"start\" opened it with.";
const LOAD_ARGS_WITH_INSTANCE: &str = "screenshot \"waitUntil\" and \"colorScheme\" describe a page being loaded and are not accepted with \"browserId\"; the instance is already on its page.";
// The host seam the builders wire (the `task_host` pattern's sentence shape): a deployment
// that configured the browser MUST reach one engine per run.
const HOST_NONE: &str = "screenshot needs this deployment's browser host, and this run has none.";
const CANCELLED: &str = "screenshot was cancelled.";

/// The extension list the refusal sentences quote, built from the engine's own list so a new
/// extension cannot be accepted by the check but omitted from the sentence that teaches it
/// (TS `LOCAL_DOCUMENT_EXTENSION_TEXT`, `index.ts:186`).
fn local_document_extension_text() -> String {
    let mut parts = FILE_EXTENSIONS.iter();
    let last = FILE_EXTENSIONS.len() - 1;
    let joined: Vec<String> = parts
        .by_ref()
        .take(last)
        .map(|extension| format!(".{extension}"))
        .collect();

    format!("{}, or .{}", joined.join(", "), FILE_EXTENSIONS[last])
}

fn file_extension_sentence() -> String {
    format!(
        "screenshot \"file\" must end in {}.",
        local_document_extension_text()
    )
}

// One sentence per refusal class, each naming the argument and the bound (TS
// `readBoundedNumber`/`readEnum`/`readBoolean`, `index.ts:229-277`).
fn number_sentence(name: &str, minimum: u64, maximum: u64) -> String {
    format!("screenshot \"{name}\" must be a number between {minimum} and {maximum}.")
}

fn whole_number_sentence(name: &str) -> String {
    format!("screenshot \"{name}\" must be a whole number.")
}

fn range_sentence(name: &str, minimum: u64, maximum: u64, received: &str) -> String {
    format!("screenshot \"{name}\" must be between {minimum} and {maximum}; received {received}.")
}

fn enum_sentence(name: &str, cases: &[&str]) -> String {
    format!(
        "screenshot \"{name}\" must be one of: {}.",
        cases.join(", ")
    )
}

fn boolean_sentence(name: &str) -> String {
    format!("screenshot \"{name}\" must be true or false.")
}

fn selector_long_sentence() -> String {
    format!("screenshot \"waitForSelector\" must be at most {MAX_SELECTOR_CHARS} characters.")
}

// ---------------------------------------------------------------------------
// The availability hints (TS `harnesses/browser.ts:111-115`, `:226-227`, adapted to the Rust
// env surface: no `playwright` package, no `yarn playwright install` — an external
// Chromium/Chrome binary)
// ---------------------------------------------------------------------------

/// The row's hint AND dispatch refusal for a synthetic no-browser-posture caller — the same
/// A4 discipline the web pair keeps: the listed row and the call answer one story.
pub const BROWSER_UNCONFIGURED_HINT: &str = "Browser tools have no browser posture on this server. Set HARNESS_BROWSER_EXECUTABLE or HARNESS_BROWSER_ENDPOINT (or provide chromium/google-chrome on PATH) and restart the harness server.";

/// The enabled row's hint (the TS `BROWSER_LOCAL_UNVERIFIED_HINT` shape, adapted): startup
/// launches no browser to confirm one can start, so the first call is where a missing binary
/// reports itself.
pub const BROWSER_ENABLED_HINT: &str = "Browser tools are enabled here, but startup does not launch a browser to confirm one can start; the first screenshot call is where a missing Chromium/Chrome binary reports itself.";

// ---------------------------------------------------------------------------
// The band capturer — the engine session behind the ladder's [`CaptureSink`]
// ---------------------------------------------------------------------------

/// One open session + the request's geometry, bound to the fitter's rung callback (TS
/// `createPageCapturer`, playwright.ts:1598-1782): the band PRIMARY is the document-relative
/// clip with `fullPage` (verified against the image's own header, ±1 px), the FALLBACK
/// resizes the viewport to the band, scrolls to its y, and captures the plain viewport.
pub struct BandCapturer<'a> {
    session: &'a dyn BrowserSession,
    /// The CONTEXT geometry: the DPR the `device` rung renders at, and the viewport PUT BACK
    /// after the fallback resizes it.
    viewport: ViewportSpec,
    /// The request's `fullPage`: untiled rungs capture the whole document when true.
    full_page: bool,
    /// The ladder's fit-failure sentence — the fallback's geometry verdict throws it, and a
    /// pass-through of it must not be re-wrapped.
    fit_failure: String,
}

impl<'a> BandCapturer<'a> {
    /// Bind one session. `fit_failure` is [`FitLabels::fit_failure`] of the labels the caller
    /// drives the ladder with.
    #[must_use]
    pub fn new(
        session: &'a dyn BrowserSession,
        viewport: ViewportSpec,
        full_page: bool,
        fit_failure: String,
    ) -> Self {
        Self {
            session,
            viewport,
            full_page,
            fit_failure,
        }
    }
}

impl CaptureSink for BandCapturer<'_> {
    fn capture(&self, spec: &CaptureSpec) -> BoxFuture<'_, Result<CapturedImage, EngineError>> {
        // The spec fields are COPIED OUT of the borrow: the boxed future may only capture
        // `self` and owned data (the engine's own `capture` documents the same rule).
        let kind = spec.kind;
        let scale = spec.scale;
        let quality = spec.quality;
        let clip = spec.clip;

        async move {
            // AN UNTILED RUNG has no band to verify: the request decides between the viewport
            // and the whole document, and the byte ladder is the promise (playwright.ts:1695).
            let Some(clip) = clip else {
                let spec = CaptureSpec {
                    kind,
                    scale,
                    quality,
                    clip: None,
                    full_page: self.full_page,
                };

                return self.session.capture(&spec).await;
            };

            // The pixels THIS rung promised (band size × the rung's effective scale).
            let expected = band_pixel_size(&clip, scale, self.viewport.device_scale_factor);

            // Why the primary's outcome is MEASURED rather than trusted: an accepted `clip`
            // can come back with another image's geometry, and the header readers catch a
            // viewport-clamped scrap or a whole-document duplicate (playwright.ts:1710-1736).
            let band = CaptureSpec {
                kind,
                scale,
                quality,
                clip: Some(clip),
                full_page: true,
            };

            // THE DETAIL the fallback reports when the primary did not produce the band: the
            // match answers it (or returns early on a match), so every path that reaches the
            // fallback has one.
            let primary_detail: Option<String> = match self.session.capture(&band).await {
                Ok(image) => {
                    if band_geometry_matches(&image, expected) {
                        return Ok(image);
                    }

                    let actual = read_image_dimensions(&image.data);

                    Some(format!(
                        "the clipped capture answered {} for a {}x{} band",
                        actual.map_or_else(
                            || "unreadable geometry".to_owned(),
                            |dimensions| format!("{}x{}", dimensions.width, dimensions.height)
                        ),
                        expected.width,
                        expected.height
                    ))
                }
                Err(error) => Some(error.0),
            };

            // THE FALLBACK BAND METHOD (playwright.ts:1738-1763): resize the viewport to the
            // band, scroll to its `y`, capture the viewport with NEITHER clip NOR fullPage.
            let result: Result<CapturedImage, EngineError> = async {
                self.session
                    .set_viewport(clip.width as u32, clip.height as u32)
                    .await?;
                self.session.scroll_to(0.0, clip.y).await?;

                let view = CaptureSpec {
                    kind,
                    scale,
                    quality,
                    clip: None,
                    full_page: false,
                };
                let image = self.session.capture(&view).await?;

                // THE BAND OR NOTHING: a fallback that cannot produce the promised geometry
                // is a fit failure, reported with the fitter's own remedy sentence.
                if !band_geometry_matches(&image, expected) {
                    return Err(EngineError::new(self.fit_failure.clone()));
                }

                Ok(image)
            }
            .await;

            // THE RESTORE (playwright.ts:1776-1778): the viewport goes back because the same
            // page stays open for every later rung. THE SCROLL POSITION IS NOT RESTORED — TS
            // never restores it either (`setViewportSize` is the only call in the `finally`);
            // that is known TS behavior, mirrored deliberately, not an oversight here.
            let _ = self
                .session
                .set_viewport(self.viewport.width, self.viewport.height)
                .await;

            match result {
                Ok(image) => Ok(image),
                Err(error) => {
                    // The fit failure above is already the right sentence; pass it through
                    // rather than re-wrapping it (playwright.ts:1764-1775).
                    if error.0 == self.fit_failure {
                        Err(error)
                    } else {
                        // The FIRST method's failure is the informative one.
                        Err(EngineError::new(primary_detail.unwrap_or(error.0)))
                    }
                }
            }
        }
        .boxed()
    }
}

// ---------------------------------------------------------------------------
// The media tail (media.ts:91-108)
// ---------------------------------------------------------------------------

// The attachment file extension. `image/jpeg` keeps the `jpeg` spelling rather than `jpg` so
// the name and the MIME the model reads agree character for character.
fn extension_for(mime: &str) -> &'static str {
    if mime == "image/png" { "png" } else { "jpeg" }
}

// One fitted image -> one validated attachment: `shot-N` ids, `[Image N]` markers,
// `screenshot.png` first then `screenshot-2.png`…, the DECODED byte length as `size`, and the
// canonical base64 of the same bytes as `data`.
fn attachment_for(image: &CapturedImage, index: usize) -> HarnessAttachment {
    let at = index + 1;
    let extension = extension_for(image.mime);

    HarnessAttachment {
        id: format!("shot-{at}"),
        kind: AttachmentKind::Image,
        marker: format!("[Image {at}]"),
        name: if index == 0 {
            format!("screenshot.{extension}")
        } else {
            format!("screenshot-{at}.{extension}")
        },
        mime: image.mime.to_owned(),
        size: image.data.len() as u64,
        data: BASE64.encode(&image.data),
    }
}

// `toolMedia('', attachments)` (index.ts:942): the image IS the result — empty content, one
// attachment per fitted image, and nothing else. The dispatch gate validates this envelope
// against the download profile before the outcome may commit.
fn media_envelope(images: &[CapturedImage]) -> Value {
    json!({
        TOOL_MEDIA_BRAND: images
            .iter()
            .enumerate()
            .map(|(index, image)| attachment_for(image, index))
            .collect::<Vec<HarnessAttachment>>(),
        "content": "",
    })
}

// ---------------------------------------------------------------------------
// The argument reads
// ---------------------------------------------------------------------------

// TS `readBoundedNumber` (`index.ts:229-254`), INTEGER half: absent is the fallback; a
// non-number (or a JS `NaN`/`Infinity`, which serde_json never produces) is the number
// sentence; a JSON number that answers as neither i64 nor u64 is not whole; out of range
// names both bounds AND the received figure, printed the way JS prints an integer.
fn read_bounded_integer(
    value: Option<&Value>,
    name: &str,
    minimum: u64,
    maximum: u64,
    fallback: u64,
) -> Result<u64, String> {
    let Some(value) = value else {
        return Ok(fallback);
    };

    let Some(parsed) = value.as_f64() else {
        return Err(number_sentence(name, minimum, maximum));
    };

    if !parsed.is_finite() {
        return Err(number_sentence(name, minimum, maximum));
    }

    // `Number.isInteger`: a JSON number that answers as i64/u64 is whole.
    if let Some(whole) = value.as_i64() {
        return bounded_whole(name, minimum, maximum, whole as i128);
    }

    if let Some(whole) = value.as_u64() {
        return bounded_whole(name, minimum, maximum, whole as i128);
    }

    Err(whole_number_sentence(name))
}

// The range verdict of the integer read, in i128 so a value past u64::MAX still quotes
// itself instead of wrapping.
fn bounded_whole(name: &str, minimum: u64, maximum: u64, whole: i128) -> Result<u64, String> {
    if whole < 0 {
        return Err(range_sentence(name, minimum, maximum, &whole.to_string()));
    }

    let parsed = whole as u64;

    if parsed < minimum || parsed > maximum {
        return Err(range_sentence(name, minimum, maximum, &whole.to_string()));
    }

    Ok(parsed)
}

// The FLOAT half of `readBoundedNumber` (`deviceScaleFactor` is `integer: false`): the same
// sentences, the range verdict on the f64, and the received figure printed the way JS prints
// a number (`2.5` stays `2.5`, `3.0` prints `3`).
fn read_bounded_factor(
    value: Option<&Value>,
    name: &str,
    minimum: f64,
    maximum: f64,
    fallback: f64,
) -> Result<f64, String> {
    let Some(value) = value else {
        return Ok(fallback);
    };

    let Some(parsed) = value.as_f64() else {
        return Err(number_sentence(name, minimum as u64, maximum as u64));
    };

    if !parsed.is_finite() {
        return Err(number_sentence(name, minimum as u64, maximum as u64));
    }

    if parsed < minimum || parsed > maximum {
        return Err(range_sentence(
            name,
            minimum as u64,
            maximum as u64,
            &format!("{parsed}"),
        ));
    }

    Ok(parsed)
}

// TS `readEnum` (`index.ts:256-269`): absent is the CALLER's fallback (the `?`-unwrapped
// default at each call site); a present value must be one of the cases.
fn read_enum(value: Option<&Value>, name: &str, cases: &[&str]) -> Result<Option<String>, String> {
    match value {
        None => Ok(None),
        Some(Value::String(text)) if cases.contains(&text.as_str()) => Ok(Some(text.clone())),
        _ => Err(enum_sentence(name, cases)),
    }
}

// TS `readBoolean` (`index.ts:271-277`).
fn read_boolean(value: Option<&Value>, name: &str, fallback: bool) -> Result<bool, String> {
    match value {
        None => Ok(fallback),
        Some(Value::Bool(flag)) => Ok(*flag),
        _ => Err(boolean_sentence(name)),
    }
}

// TS `readViewport` (`index.ts:282-323`): absent is the default; anything that is not an
// object is the shape sentence; each field goes through the bounded read with its own name.
fn read_viewport(value: Option<&Value>) -> Result<ViewportSpec, String> {
    let Some(value) = value else {
        return Ok(ViewportSpec::default());
    };

    let Some(object) = value.as_object() else {
        return Err(VIEWPORT_SHAPE.to_owned());
    };

    Ok(ViewportSpec {
        width: read_bounded_integer(
            object.get("width"),
            "viewport.width",
            crate::tools::browser::capture::VIEWPORT_WIDTH_MIN as u64,
            crate::tools::browser::capture::VIEWPORT_WIDTH_MAX as u64,
            DEFAULT_VIEWPORT_WIDTH as u64,
        )? as u32,
        height: read_bounded_integer(
            object.get("height"),
            "viewport.height",
            crate::tools::browser::capture::VIEWPORT_HEIGHT_MIN as u64,
            crate::tools::browser::capture::VIEWPORT_HEIGHT_MAX as u64,
            DEFAULT_VIEWPORT_HEIGHT as u64,
        )? as u32,
        device_scale_factor: read_bounded_factor(
            object.get("deviceScaleFactor"),
            "viewport.deviceScaleFactor",
            crate::tools::browser::capture::DEVICE_SCALE_FACTOR_MIN,
            crate::tools::browser::capture::DEVICE_SCALE_FACTOR_MAX,
            crate::tools::browser::capture::DEFAULT_DEVICE_SCALE_FACTOR,
        )?,
    })
}

// The `browser-N` id grammar (TS `BROWSER_ID_EXPRESSION`): the prefix plus at least one
// digit, nothing else.
fn is_browser_id(value: &str) -> bool {
    let Some(rest) = value.strip_prefix("browser-") else {
        return false;
    };

    !rest.is_empty() && rest.bytes().all(|byte| byte.is_ascii_digit())
}

// ---------------------------------------------------------------------------
// The body
// ---------------------------------------------------------------------------

/// One validated call, resolved into the arm it runs.
enum Parsed {
    /// The one-shot render: a fresh session over the source.
    OneShot {
        source: PageSource,
        viewport: ViewportSpec,
        wait_until: WaitUntil,
        color_scheme: ColorScheme,
        timeout_ms: u64,
        wait_for_selector: Option<String>,
        delay_ms: u64,
        full_page: bool,
        max_bytes: u64,
    },
    /// The live `browserId` capture: the instance's own page, no navigation.
    Live {
        id: String,
        wait_for_selector: Option<String>,
        delay_ms: u64,
        full_page: bool,
        max_bytes: u64,
    },
}

// TS `readLocalFileSource` (`index.ts:1294-1318`) with the `screenshot` label: empty, NUL and
// extension checks BEFORE anything touches the filesystem, then the cwd-relative resolution
// (`resolveFileSource`, playwright.ts:444-465). The engine owns the readability preflight and
// the `file://` spelling; the door owns the argument policy.
fn read_local_file_source(value: &str, cwd: &Path) -> Result<PathBuf, String> {
    if value.is_empty() {
        return Err(FILE_EMPTY.to_owned());
    }

    if value.contains('\0') {
        return Err(FILE_NUL.to_owned());
    }

    let lower = value.to_lowercase();

    if !FILE_EXTENSIONS
        .iter()
        .any(|extension| lower.ends_with(&format!(".{extension}")))
    {
        return Err(file_extension_sentence());
    }

    // cwd-relative or absolute (TS `path.resolve(cwd, value)`); `..` segments survive as the
    // engine's `file_url_of` encodes them, matching the TS `pathToFileURL` behavior.
    let path = PathBuf::from(value);

    Ok(if path.is_absolute() {
        path
    } else {
        cwd.join(path)
    })
}

// The exclusivity count (TS `index.ts:710-725`): `browserId` IS a source. A JSON `null`
// counts as PRESENT exactly as TS's `!== undefined` counts it — the body's own reads then
// refuse the shape with their own sentences.
fn source_count(object: &serde_json::Map<String, Value>) -> usize {
    ["url", "html", "file", "browserId"]
        .iter()
        .filter(|key| object.contains_key(**key))
        .count()
}

// Parse and resolve EVERYTHING about one call: the argument policy, the source resolution
// (including the top-level URL gate, which may resolve a name), and the arm selection. The
// arm-specific engine work runs after, inside the caller's cancellation select.
async fn parse(browser: &BrowserOptions, arguments: &Value, cwd: &Path) -> Result<Parsed, String> {
    // A non-object argument reaches the body only as the empty object (the dispatch gate
    // refuses other shapes first); TS's `execute` maps the same input to `{}`.
    let empty = serde_json::Map::new();
    let object = match arguments {
        Value::Object(object) => object,
        _ => &empty,
    };

    let url = object.get("url");
    let html = object.get("html");
    let file = object.get("file");
    let browser_id = object.get("browserId");

    let sources = source_count(object);

    if sources == 0 {
        return Err(SOURCES_NONE.to_owned());
    }

    if sources > 1 {
        return Err(SOURCES_MANY.to_owned());
    }

    // The shared reads run BEFORE the arm split, exactly as TS orders them: a bad `delayMs`
    // is refused even on the `browserId` arm (the argument is still read there).
    let viewport = read_viewport(object.get("viewport"))?;
    let full_page = read_boolean(object.get("fullPage"), "fullPage", false)?;
    let wait_until = read_enum(
        object.get("waitUntil"),
        "waitUntil",
        &["load", "domcontentloaded", "networkidle"],
    )?
    .unwrap_or_else(|| "load".to_owned());
    let color_scheme = read_enum(object.get("colorScheme"), "colorScheme", &["light", "dark"])?
        .unwrap_or_else(|| "light".to_owned());
    let delay_ms = read_bounded_integer(
        object.get("delayMs"),
        "delayMs",
        0,
        10_000,
        DEFAULT_DELAY_MS,
    )?;
    let timeout_ms = read_bounded_integer(
        object.get("timeoutMs"),
        "timeoutMs",
        crate::tools::browser::capture::TIMEOUT_MS_MIN,
        crate::tools::browser::capture::TIMEOUT_MS_MAX,
        crate::tools::browser::capture::DEFAULT_TIMEOUT_MS,
    )?;
    // A target of 0 means "no tool target": the profile ceiling still applies (`clampTarget`),
    // so 0 is a request for the harness default, not for a zero-byte image.
    let max_bytes =
        read_bounded_integer(object.get("maxBytes"), "maxBytes", 0, MAX_SAFE_INTEGER, 0)?;

    let mut wait_for_selector: Option<String> = None;

    if let Some(value) = object.get("waitForSelector") {
        let Some(text) = value.as_str() else {
            return Err(SELECTOR_EMPTY.to_owned());
        };

        let trimmed = text.trim();

        if trimmed.is_empty() {
            return Err(SELECTOR_EMPTY.to_owned());
        }

        if trimmed.chars().count() > MAX_SELECTOR_CHARS {
            return Err(selector_long_sentence());
        }

        wait_for_selector = Some(trimmed.to_owned());
    }

    // A live instance IS a source: the id replaces the render source, and the arguments that
    // describe HOW a page should be rendered have nothing to describe (TS `:759-796`).
    if let Some(browser_id) = browser_id {
        let Some(id) = browser_id.as_str().filter(|id| is_browser_id(id)) else {
            return Err(BROWSER_ID_SHAPE.to_owned());
        };

        if object.contains_key("baseUrl") {
            return Err(BASEURL_WITH_INSTANCE.to_owned());
        }

        if object.contains_key("viewport") {
            return Err(VIEWPORT_WITH_INSTANCE.to_owned());
        }

        if object.contains_key("waitUntil") || object.contains_key("colorScheme") {
            return Err(LOAD_ARGS_WITH_INSTANCE.to_owned());
        }

        return Ok(Parsed::Live {
            id: id.to_owned(),
            wait_for_selector,
            delay_ms,
            full_page,
            max_bytes,
        });
    }

    let wait_until = WaitUntil::parse(&wait_until)
        .ok_or_else(|| enum_sentence("waitUntil", &["load", "domcontentloaded", "networkidle"]))?;
    let color_scheme = match color_scheme.as_str() {
        "light" => ColorScheme::Light,
        _ => ColorScheme::Dark,
    };

    // The posture the TOP-LEVEL url gate runs under — the same one the engine's own pages
    // get (TS `createAddressResolver(configuration)` + `configuration.allowPrivateHosts`).
    let posture = GatePosture {
        allow_private_hosts: browser.allow_private_hosts,
        allowed_hosts: browser.allowed_hosts.clone(),
        resolver: crate::tools::ssrf::Resolver::default(),
    };

    let source = if let Some(url) = url {
        // `fetchableUrl` owns the SHAPE (absolute http(s), no userinfo, at most 2,048
        // characters). Checked before the posture block: a pure argument mistake must not wait
        // on a DNS lookup, and must not be masked by a posture refusal of the same URL
        // (TS `:801-831`).
        let raw = url.as_str().ok_or(URL_INVALID)?;
        let normalized = normalize_page_url(raw).ok_or(URL_INVALID)?;

        if object.contains_key("baseUrl") {
            return Err(BASEURL_WITH_URL.to_owned());
        }

        // §6, applied to the TOP-LEVEL url before a browser is paid for: Chromium reports a
        // blocked navigation as `net::ERR_FAILED`, which names neither the rule nor the
        // `allowedHosts` escape hatch — the engine's gate owns the sentences (TS `:833-855`).
        PageSource::Url(
            gate_page_url(&normalized, "screenshot", &posture)
                .await
                .map_err(|error| error.0)?,
        )
    } else if let Some(html) = html {
        // No size cap on raw HTML (§6): it is trusted host input at the same level as `read`,
        // and a document the host already holds in memory is not an amplification.
        let markup = html
            .as_str()
            .filter(|text| !text.is_empty())
            .ok_or(HTML_EMPTY)?;
        let base_url = match object.get("baseUrl") {
            None => None,
            Some(value) => {
                let raw = value.as_str().ok_or(BASEURL_INVALID)?;

                Some(normalize_page_url(raw).ok_or(BASEURL_INVALID)?.to_owned())
            }
        };

        // The `<base href>` injection is ENGINE-side (`PageSource::Html.base_url`); the door
        // only validates the shape (TS `:858-882`).
        PageSource::Html {
            html: markup.to_owned(),
            base_url,
        }
    } else {
        // The ONE local-file policy (extension, NUL, one resolution); the engine owns the
        // readability preflight and the `file://` spelling (TS `:883-891`).
        let raw = file.ok_or(FILE_EMPTY)?.as_str().ok_or(FILE_EMPTY)?;

        if object.contains_key("baseUrl") {
            return Err(BASEURL_WITH_FILE.to_owned());
        }

        PageSource::File(read_local_file_source(raw, cwd)?)
    };

    Ok(Parsed::OneShot {
        source,
        viewport,
        wait_until,
        color_scheme,
        timeout_ms,
        wait_for_selector,
        delay_ms,
        full_page,
        max_bytes,
    })
}

/// The whole call, inside the caller's cancellation bound.
#[allow(clippy::too_many_arguments)]
async fn run_one_shot(
    host: Option<&Arc<dyn BrowserHost>>,
    browser: &BrowserOptions,
    source: PageSource,
    viewport: ViewportSpec,
    wait_until: WaitUntil,
    color_scheme: ColorScheme,
    timeout_ms: u64,
    wait_for_selector: Option<String>,
    delay_ms: u64,
    full_page: bool,
    max_bytes: u64,
) -> Result<Value, String> {
    let Some(host) = host else {
        return Err(HOST_NONE.to_owned());
    };

    let request = OpenRequest {
        source,
        viewport,
        wait_until,
        // THE DELAY LIVES IN `settle`, NOT HERE: the engine consumes `delay_ms` only on the
        // session's `settle` (chromium.rs's `SettleRequest` branch); `open` never reads this
        // field, and setting it here too would double the wait the moment the engine starts
        // honouring it.
        delay_ms: 0,
        color_scheme,
        timeout_ms,
    };

    let session = host.open(&request).await.map_err(|error| error.0)?;

    // THE FINALLY (TS `:620-626`): the page, the context and the concurrency slot. The fitter
    // can throw mid-ladder, which is why the close is reached on every path; `close` is
    // best-effort (it never fails) because a capture that already failed must not be replaced
    // by a teardown error in the model's sentence.
    let outcome = async {
        session
            .settle(&SettleRequest {
                wait_for_selector,
                delay_ms,
            })
            .await
            .map_err(|error| error.0)?;

        // §5: measure the document only for a `fullPage` request. A viewport capture IS the
        // viewport by definition, and skipping the evaluation also skips a round-trip into a
        // page that could stall it.
        let measured = if full_page {
            session.measure().await.map_err(|error| error.0)?
        } else {
            DocumentSize {
                width: u64::from(viewport.width),
                height: u64::from(viewport.height),
            }
        };

        // §7's target formula, clamped against the media profile the attachment is validated
        // against, and the target-specific labels (R6): a lower effective target says
        // `maxBytes` and its number, a target clamped UP to the profile keeps the
        // attachment-limit wording.
        let target = clamp_target(max_bytes, browser.max_bytes, MAX_DOWNLOAD_ATTACHMENT_BYTES);
        let labels = fit_labels_for_target(target, MAX_DOWNLOAD_ATTACHMENT_BYTES);
        let sink = BandCapturer::new(
            session.as_ref(),
            viewport,
            full_page,
            labels.fit_failure.clone(),
        );
        let fitted = fit_screenshot(
            &sink,
            target,
            measured.width,
            measured.height,
            full_page,
            &labels,
        )
        .await?;

        Ok(media_envelope(&fitted.images))
    }
    .await;

    session.close().await;

    outcome
}

/// The live `browserId` capture (TS `instances.ts:773-815` + `index.ts:637-682`): the SAME
/// settle/ladder/media code on the instance's own page. The page is the one the instance is
/// already showing — that is the entire point of the argument — so nothing navigates and
/// nothing closes. TS hands `timeoutMs` to the instance's settle/capture; this port's
/// [`SettleRequest`] carries no timeout (the session bounds its own waits), so the argument
/// is validated by the shared reads and otherwise spent by the engine.
async fn run_live(
    host: Option<&Arc<dyn BrowserHost>>,
    browser: &BrowserOptions,
    id: &str,
    wait_for_selector: Option<String>,
    delay_ms: u64,
    full_page: bool,
    max_bytes: u64,
) -> Result<Value, String> {
    let Some(host) = host else {
        return Err(HOST_NONE.to_owned());
    };

    // The registry's own unknown-id sentence (TS `requireEntry(input.id, 'screenshot')`):
    // an id this harness never issued is a FAILURE, never a fall-through to the one-shot
    // path, which would render a different page and report it as if it were the instance.
    let Some(session) = host.instance(id) else {
        return Err(format!(
            "screenshot has no live instance \"{id}\"; action \"start\" opens one, action \"list\" reports the live ids."
        ));
    };

    session
        .settle(&SettleRequest {
            wait_for_selector,
            delay_ms,
        })
        .await
        .map_err(|error| error.0)?;

    // The box a viewport capture runs against. TS reads the INSTANCE's stored viewport
    // (`entry.viewport`); the registry does not expose one and neither does the session
    // seam, so the deployment default stands in — it only feeds the tile planner's width/height
    // on a tall or escalated `fullPage` capture, and the reported gap is W3's follow-up.
    let measured = if full_page {
        session.measure().await.map_err(|error| error.0)?
    } else {
        DocumentSize {
            width: u64::from(DEFAULT_VIEWPORT_WIDTH),
            height: u64::from(DEFAULT_VIEWPORT_HEIGHT),
        }
    };

    let target = clamp_target(max_bytes, browser.max_bytes, MAX_DOWNLOAD_ATTACHMENT_BYTES);
    let labels = fit_labels_for_target(target, MAX_DOWNLOAD_ATTACHMENT_BYTES);
    let sink = BandCapturer::new(
        session.as_ref(),
        ViewportSpec::default(),
        full_page,
        labels.fit_failure.clone(),
    );
    let fitted = fit_screenshot(
        &sink,
        target,
        measured.width,
        measured.height,
        full_page,
        &labels,
    )
    .await?;

    // The image IS the result — no summary, no url, no title (the live page's url and title
    // are the `browser` tool's to report, through action "list").
    Ok(media_envelope(&fitted.images))
}

/// The tool body: parse, then run the resolved arm inside the call's cancellation bound (the
/// engine owns the per-call watchdog; this is the CALLER's verdict, TS `fail()`'s first arm).
///
/// # Errors
///
/// The refusal or engine sentence the model reads (TS `HarnessError`'s role); the dispatch
/// turns it into `Tool "screenshot" failed: <message>`.
pub async fn capture(
    host: Option<&Arc<dyn BrowserHost>>,
    browser: &BrowserOptions,
    arguments: &Value,
    cwd: &Path,
    signal: &CancellationToken,
) -> Result<Value, String> {
    let parsed = parse(browser, arguments, cwd).await?;

    match parsed {
        Parsed::Live {
            id,
            wait_for_selector,
            delay_ms,
            full_page,
            max_bytes,
        } => tokio::select! {
            biased;
            () = signal.cancelled() => Err(format!("screenshot of {id} was cancelled.")),
            outcome = run_live(host, browser, &id, wait_for_selector, delay_ms, full_page, max_bytes) => outcome,
        },
        Parsed::OneShot {
            source,
            viewport,
            wait_until,
            color_scheme,
            timeout_ms,
            wait_for_selector,
            delay_ms,
            full_page,
            max_bytes,
        } => tokio::select! {
            biased;
            () = signal.cancelled() => Err(CANCELLED.to_owned()),
            outcome = run_one_shot(host, browser, source, viewport, wait_until, color_scheme, timeout_ms, wait_for_selector, delay_ms, full_page, max_bytes) => outcome,
        },
    }
}
