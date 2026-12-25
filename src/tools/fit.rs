//! The §7 SIZE POLICY as a pure module — the port of TS
//! `packages/underload/harness/src/engine/tools/browser/fit.ts` (the whole of that file) plus
//! the two header readers TS keeps in `playwright.ts` (`readImageDimensions` `:295-310`,
//! `bandGeometryMatches` `:331-343`) because the Rust engine exposes no equivalent and W3's
//! band ladder needs them.
//!
//! WHY A SEPARATE MODULE (the TS header's own reasoning, kept): the image is an ATTACHMENT,
//! so the 32 KiB tool-result budgets do not apply; the only hard ceiling is the media profile
//! ([`crate::tools::result::MAX_DOWNLOAD_ATTACHMENT_BYTES`], 20 MiB, 4 per call). The ladder's
//! job is to FIT the encoded image to a target without truncating it. Screenshot's best-effort
//! mode may return the smallest profile-valid rung with `quality_reduced` when the user target
//! is unattainable; the attachment profile remains a hard ceiling. The rung order is the spec's:
//! PNG at device scale → PNG at 1× → JPEG q90/80/70/60 at device then 1× →
//! tiling (fullPage only) → one actionable sentence for a genuine profile/tile failure.
//!
//! WHY NOT UNDER `tools/browser/`: the engine module's `mod.rs` is owned by the engine wave
//! and this module must not edit it; `tools/fit.rs` is declared by the tool runtime
//! (`tools/mod.rs`), which owns this wave. The module stays browser-free (no Chromium, no
//! network): it takes a [`CaptureSink`] and returns the images the ladder settled on, which
//! is what makes it testable with synthetic byte lengths — and what lets the canvas wave
//! reuse it later with its OWN labels ([`FitLabels`], the TS `CANVAS_FIT_LABELS` shape,
//! `render.ts:87-95`).
//!
//! Cross-references:
//!   - ./screenshot.rs — the caller: clamps the target, drives the ladder over a
//!     [`BandCapturer`](crate::tools::screenshot), builds the attachments
//!   - `crate::tools::browser` — the session/rung vocabulary ([`CaptureSpec`] et al.) the
//!     sink speaks; the engine re-encodes the SAME open page per rung
//!   - `crate::tools::result` — the profile the caller clamps against (read-only reuse)

use futures_util::future::BoxFuture;

use crate::tools::browser::{
    CaptureScale, CaptureSpec, CaptureSpecKind, CapturedImage, Clip, EngineError,
};
use crate::tools::result::MAX_DOWNLOAD_ATTACHMENT_BYTES;

// ---------------------------------------------------------------------------
// The ceiling the ladder plans against (fit.ts:52-75, verbatim numbers)
// ---------------------------------------------------------------------------

// Chromium's practical capture height in CSS pixels (the conventional 16k texture limit,
// TS `MAX_CAPTURE_HEIGHT_CSS_PIXELS`): above it a single capture is unreliable, so a taller
// page must tile.
pub const MAX_CAPTURE_HEIGHT_CSS_PIXELS: u64 = 16_384;

// Tiles per call. NOT a tool preference: the download profile carries 4 attachments
// (`result::MAX_DOWNLOAD_ATTACHMENTS`), so a fifth image cannot be attached at all and a
// page that needs one is a refusal with a remedy, not a silent crop (TS `MAX_TILES`).
pub const MAX_TILES: usize = 4;

// The JPEG quality ladder (TS `JPEG_QUALITY_LADDER`), highest first: four visible quality
// classes, stopping at q60 rather than degrading the sensor further.
pub const JPEG_QUALITY_LADDER: [u8; 4] = [90, 80, 70, 60];

// The one sentence every fit failure carries (TS `FIT_FAILURE_MESSAGE`, byte-identical):
// it names the ceiling, the lever the caller still owns, and the alternative posture.
pub const FIT_FAILURE_MESSAGE: &str = "screenshot could not fit the page into one image under the attachment limit; capture a section with \"fullPage\" false or a narrower \"viewport\".";

// The tile-cap sentence (TS `TILE_CAP_MESSAGE`, byte-identical): a page taller than
// 4 × 16,384 CSS px needs a fifth image, which the media profile refuses outright.
pub const TILE_CAP_MESSAGE: &str = "screenshot attaches at most 4 images, and this page needs more; capture a section with \"fullPage\" false or a narrower \"viewport\".";

// ---------------------------------------------------------------------------
// The failure labels (fit.ts:88-127) — DATA, so a non-screenshot caller (canvas)
// can pass its own pair and every existing caller keeps the defaults byte-for-byte.
// ---------------------------------------------------------------------------

/// The two sentences the ladder can throw, as one value (TS `ScreenshotFitLabels`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FitLabels {
    /// Hard failure when no usable encoding can be emitted (or the strict ladder misses its target).
    pub fit_failure: String,
    /// The page needs more than [`MAX_TILES`] bands, which the media profile cannot carry.
    pub tile_cap: String,
}

/// The screenshot family's pair (TS `DEFAULT_FIT_LABELS`).
#[must_use]
pub fn default_fit_labels() -> FitLabels {
    FitLabels {
        fit_failure: FIT_FAILURE_MESSAGE.to_owned(),
        tile_cap: TILE_CAP_MESSAGE.to_owned(),
    }
}

// THE TARGET-SPECIFIC FIT SENTENCE (fit.ts:108-109): for a strict/hard target failure the
// profile sentence is only TRUE when the effective target IS the profile; a lower per-call or
// configured target names the argument the caller actually owns.
fn target_fit_failure_message(target_bytes: u64) -> String {
    format!(
        "screenshot could not fit the page under \"maxBytes\" ({target_bytes}); raise it or narrow the viewport."
    )
}

// Pick the pair by the EFFECTIVE target (fit.ts:124-127): `0 < target < profile` is precisely
// "a lower per-call or configured target"; 0 keeps the profile wording (it is not a real
// target — the tool path clamps first). The tile cap is target-independent and never changes.
#[must_use]
pub fn fit_labels_for_target(target_bytes: u64, profile_max_bytes: u64) -> FitLabels {
    if target_bytes > 0 && target_bytes < profile_max_bytes {
        FitLabels {
            fit_failure: target_fit_failure_message(target_bytes),
            tile_cap: TILE_CAP_MESSAGE.to_owned(),
        }
    } else {
        default_fit_labels()
    }
}

// A live instance cannot accept `viewport` in the screenshot call. Its remedies therefore name
// the instance lifecycle instead of pretending that the same call can narrow its camera.
pub const LIVE_TILE_CAP_MESSAGE: &str = "screenshot attaches at most 4 images, and this live page needs more; use \"fullPage\": false or kill the instance and start it again with a smaller \"viewport\".";
pub const LIVE_PROFILE_FIT_FAILURE_MESSAGE: &str = "screenshot could not emit a valid live-page image under the attachment limit; use \"fullPage\": false or kill the instance and start it again with a smaller \"viewport\".";

// Region captures have their own lever: the caller can shrink the crop without changing the
// document camera. These sentences are used only by the S7 region sink; ordinary screenshot and
// live labels remain byte-for-byte unchanged.
pub const REGION_PROFILE_FIT_FAILURE_MESSAGE: &str = "screenshot could not emit a valid region image under the attachment limit; make the \"region\" smaller.";
pub const LIVE_REGION_PROFILE_FIT_FAILURE_MESSAGE: &str = "screenshot could not emit a valid live-region image under the attachment limit; make the \"region\" smaller or kill the instance and start it again with a smaller \"viewport\".";

fn region_target_fit_failure_message(target_bytes: u64) -> String {
    format!(
        "screenshot could not fit the region under \"maxBytes\" ({target_bytes}); raise it or make the \"region\" smaller."
    )
}

fn live_region_target_fit_failure_message(target_bytes: u64) -> String {
    format!(
        "screenshot could not fit the live region under \"maxBytes\" ({target_bytes}); no valid image fits the attachment profile. Make the \"region\" smaller or kill the instance and start it again with a smaller \"viewport\"."
    )
}

fn live_target_fit_failure_message(target_bytes: u64) -> String {
    format!(
        "screenshot could not fit the live page under \"maxBytes\" ({target_bytes}); no valid image fits the attachment profile. Use \"fullPage\": false, choose a smaller \"maxBytes\", or kill the instance and start it again with a smaller \"viewport\"."
    )
}

/// The live-instance counterpart of [`fit_labels_for_target`]. A lower target gets the target
/// number AND an explicit profile-failure clause; the profile itself never gets a fictitious
/// universal `maxBytes` floor. Both failure classes use only arguments the live call or the
/// kill/restart lifecycle can actually take.
#[must_use]
pub fn fit_labels_for_live(target_bytes: u64, profile_max_bytes: u64) -> FitLabels {
    FitLabels {
        fit_failure: if target_bytes > 0 && target_bytes < profile_max_bytes {
            live_target_fit_failure_message(target_bytes)
        } else {
            LIVE_PROFILE_FIT_FAILURE_MESSAGE.to_owned()
        },
        tile_cap: LIVE_TILE_CAP_MESSAGE.to_owned(),
    }
}

/// The one-shot region counterpart of [`fit_labels_for_target`]. The crop, not the document
/// camera, is the remedy when a target or the hard profile cannot be met.
#[must_use]
pub fn fit_labels_for_region_target(target_bytes: u64, profile_max_bytes: u64) -> FitLabels {
    FitLabels {
        fit_failure: if target_bytes > 0 && target_bytes < profile_max_bytes {
            region_target_fit_failure_message(target_bytes)
        } else {
            REGION_PROFILE_FIT_FAILURE_MESSAGE.to_owned()
        },
        tile_cap: TILE_CAP_MESSAGE.to_owned(),
    }
}

/// The live-region counterpart of [`fit_labels_for_live`]. It never recommends `fullPage`,
/// which is mutually exclusive with `region`, and names the crop as the available lever.
#[must_use]
pub fn fit_labels_for_live_region_target(target_bytes: u64, profile_max_bytes: u64) -> FitLabels {
    FitLabels {
        fit_failure: if target_bytes > 0 && target_bytes < profile_max_bytes {
            live_region_target_fit_failure_message(target_bytes)
        } else {
            LIVE_REGION_PROFILE_FIT_FAILURE_MESSAGE.to_owned()
        },
        tile_cap: LIVE_TILE_CAP_MESSAGE.to_owned(),
    }
}

// ---------------------------------------------------------------------------
// The target (fit.ts:140-155, §7's formula verbatim)
// ---------------------------------------------------------------------------

// target = min(perCall > 0 ? perCall : config > 0 ? config : profile, profile). The outer min
// makes an invented maxBytes harmless; u64 is always finite and non-negative, so TS's
// `Number.isFinite`/`Math.max(0, …)` guards collapse to the `> 0` tests.
#[must_use]
pub fn clamp_target(
    per_call_max_bytes: u64,
    configuration_max_bytes: u64,
    profile_max_bytes: u64,
) -> u64 {
    let requested = if per_call_max_bytes > 0 {
        per_call_max_bytes
    } else if configuration_max_bytes > 0 {
        configuration_max_bytes
    } else {
        profile_max_bytes
    };

    requested.min(profile_max_bytes)
}

// ---------------------------------------------------------------------------
// The tile planner (fit.ts:165-208)
// ---------------------------------------------------------------------------

// How many vertical bands a page of `page_height_css` CSS pixels needs when each band may be
// at most [`MAX_CAPTURE_HEIGHT_CSS_PIXELS`] tall. UNCAPPED on purpose (TS `tileCountFor`): the
// CALLER decides whether "5" is a refusal, and a planner that silently clamped would drop page
// content without saying so.
#[must_use]
pub fn tile_count_for(page_height_css: u64) -> usize {
    if page_height_css == 0 {
        return 1;
    }

    page_height_css
        .div_ceil(MAX_CAPTURE_HEIGHT_CSS_PIXELS)
        .max(1) as usize
}

/// One vertical band of a tiled capture, in document-relative CSS pixels (the TS
/// `ScreenshotTile`; the same rectangle [`Clip`] speaks).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Tile {
    /// X offset (always 0: bands are full width).
    pub x: f64,
    /// Y offset from the document top.
    pub y: f64,
    /// Width.
    pub width: f64,
    /// Height.
    pub height: f64,
}

// `count` bands of a `width` x `height` page, stacked from y=0, full width, none taller than
// the page (TS `planTiles`). EQUAL segments, not a fixed 16,384 stride: the 16,384 case falls
// out of the same arithmetic, and equal bands mean escalating one step halves the pixels of
// EVERY image rather than shrinking only the last. `count` is clamped to [1, MAX_TILES]
// because the attachment profile cannot carry a fifth image.
#[must_use]
pub fn plan_tiles(width: u64, height: u64, count: usize) -> Vec<Tile> {
    let bands = count.clamp(1, MAX_TILES);
    let page_width = width.max(1) as f64;
    let page_height = height.max(1);

    if bands == 1 {
        return vec![Tile {
            x: 0.0,
            y: 0.0,
            width: page_width,
            height: page_height as f64,
        }];
    }

    let band_height = page_height.div_ceil(bands as u64);
    let mut tiles: Vec<Tile> = Vec::with_capacity(bands);

    for index in 0..bands {
        let y = (index as u64) * band_height;

        if y >= page_height {
            break;
        }

        tiles.push(Tile {
            x: 0.0,
            y: y as f64,
            width: page_width,
            height: band_height.min(page_height - y) as f64,
        });
    }

    tiles
}

// ---------------------------------------------------------------------------
// The ladder (fit.ts:251-366)
// ---------------------------------------------------------------------------

/// The capture callback the fitter drives (the TS `ScreenshotCaptureCallback`): ONE open page
/// re-encoded per rung, never re-navigated. [`crate::tools::screenshot::BandCapturer`] is the
/// production implementation (it owns the band clip/fallback mechanics); a test scripts one.
pub trait CaptureSink: Send + Sync {
    /// Re-encode the page at one rung's spec. `full_page` on the spec is the SINK's to set
    /// (the rung vocabulary deliberately omits it — fit.ts:245-250); the sink adds the
    /// request's `fullPage` to untiled rungs and the band geometry to banded ones.
    fn capture(&self, spec: &CaptureSpec) -> BoxFuture<'_, Result<CapturedImage, EngineError>>;
}

/// What the ladder settled on: 1..4 images in document order, plus the tile count actually
/// used (1 for a single capture) so the caller can name the files `screenshot.png` /
/// `screenshot-2.png` consistently (TS `FittedScreenshot`). In best-effort mode the images are
/// profile-valid fallbacks rather than exact target fits, as `quality_reduced` records.
#[derive(Debug, Clone, PartialEq)]
pub struct FittedScreenshot {
    /// The images that fit, in reading order.
    pub images: Vec<CapturedImage>,
    /// The band count used (1 unless the page tiled).
    pub tiles: usize,
    /// True when the best profile-valid encoding missed the caller's `maxBytes` target.
    /// The attachment-profile ceiling is still hard; this flag never licenses an oversized image.
    pub quality_reduced: bool,
}

// The rung ORDER, as data: PNG device, PNG css, then JPEG q90/80/70/60 at device then css
// (fit.ts:287-303). `full_page` is false on every rung — the sink adds the request's geometry.
fn rung(
    kind: CaptureSpecKind,
    scale: CaptureScale,
    quality: Option<u8>,
    clip: Option<Tile>,
) -> CaptureSpec {
    CaptureSpec {
        kind,
        scale,
        quality,
        clip: clip.map(|tile| Clip {
            x: tile.x,
            y: tile.y,
            width: tile.width,
            height: tile.height,
        }),
        full_page: false,
    }
}

// One rung's attempt. ZERO bytes is broken rather than small: an attachment must decode to
// at least one byte (fit.ts:273-277). `fits_profile` is tracked separately from `fits_target`
// so best-effort mode can distinguish an unattainable user target from an unusable attachment.
// Capture ERRORS propagate; they are not target misses and never get replaced by another rung.
struct Attempt {
    image: CapturedImage,
    fits_target: bool,
    fits_profile: bool,
}

async fn attempt(
    sink: &dyn CaptureSink,
    spec: CaptureSpec,
    target_bytes: u64,
    profile_bytes: u64,
) -> Result<Attempt, EngineError> {
    let image = sink.capture(&spec).await?;
    let length = image.data.len() as u64;
    let fits_profile = !image.data.is_empty() && length <= profile_bytes;

    // The profile check is part of a target fit too. A direct caller that forgets to clamp its
    // target can never make an over-profile attachment look valid.
    let fits_target = fits_profile && length <= target_bytes;

    Ok(Attempt {
        image,
        fits_target,
        fits_profile,
    })
}

// The result of one complete sub-ladder. `fitted` is the first rung that meets the target;
// `fallback` is the smallest profile-valid rung seen while looking for that target. Equal-sized
// fallbacks keep the earlier (higher-fidelity) rung, preserving the ladder's preference order.
struct FitOne {
    fitted: Option<CapturedImage>,
    fallback: Option<CapturedImage>,
}

fn consider_attempt(
    attempt: Attempt,
    best_effort: bool,
    fallback: &mut Option<CapturedImage>,
) -> Option<CapturedImage> {
    let Attempt {
        image,
        fits_target,
        fits_profile,
    } = attempt;

    if fits_target {
        return Some(image);
    }

    if best_effort && fits_profile {
        let replace = match fallback.as_ref() {
            None => true,
            Some(best) => image.data.len() < best.data.len(),
        };

        if replace {
            *fallback = Some(image);
        }
    }

    None
}

// One image, tried through the full sub-ladder. Strict callers get only `fitted`; best-effort
// callers also get `fallback`, which lets tile escalation continue looking for an exact target
// fit before it settles for a reduced encoding.
async fn fit_one(
    sink: &dyn CaptureSink,
    target_bytes: u64,
    profile_bytes: u64,
    clip: Option<Tile>,
    best_effort: bool,
) -> Result<FitOne, EngineError> {
    // Keep the rung order as data: PNG device, PNG css, then JPEG q90/80/70/60 at device then
    // css (fit.ts:287-303). The sink adds the request's fullPage or the band clip.
    let mut specs = Vec::with_capacity(10);
    specs.push(rung(CaptureSpecKind::Png, CaptureScale::Device, None, clip));
    specs.push(rung(CaptureSpecKind::Png, CaptureScale::Css, None, clip));

    for quality in JPEG_QUALITY_LADDER {
        specs.push(rung(
            CaptureSpecKind::Jpeg,
            CaptureScale::Device,
            Some(quality),
            clip,
        ));
        specs.push(rung(
            CaptureSpecKind::Jpeg,
            CaptureScale::Css,
            Some(quality),
            clip,
        ));
    }

    let mut fallback = None;

    for spec in specs {
        let attempt = attempt(sink, spec, target_bytes, profile_bytes).await?;

        if let Some(image) = consider_attempt(attempt, best_effort, &mut fallback) {
            return Ok(FitOne {
                fitted: Some(image),
                fallback: None,
            });
        }
    }

    Ok(FitOne {
        fitted: None,
        fallback,
    })
}

/// Drive the §7 ladder (TS `fitScreenshot`). Built-in screenshot label pairs opt into graceful
/// target degradation; custom/canvas pairs keep the original strict contract. The explicit
/// [`fit_screenshot_best_effort`] entry point is available when a caller wants to choose the
/// profile ceiling and failure labels independently.
///
/// Non-`fullPage` captures NEVER tile: a viewport capture is one screen the caller framed,
/// and cutting it in half produces two half-screens the model cannot read. The strict ladder ends
/// at q60 1× and fails; best-effort mode may instead return its profile-valid fallback (the
/// tiling step remains scoped to `fullPage`, fit.ts:310-314).
///
/// # Errors
///
/// The engine's own sentence when a rung capture fails, or one of [`FitLabels`]' two
/// sentences when the page cannot be fitted at all.
pub async fn fit_screenshot(
    sink: &dyn CaptureSink,
    target_bytes: u64,
    width: u64,
    height: u64,
    full_page: bool,
    labels: &FitLabels,
) -> Result<FittedScreenshot, String> {
    // The built-in screenshot failure/tile-cap vocabulary identifies the families without
    // changing the public FitLabels shape. Canvas and custom labels therefore retain strict
    // behavior, while existing screenshot callers get best-effort semantics through this door.
    if labels.fit_failure.starts_with("screenshot")
        && (labels.tile_cap.as_str() == TILE_CAP_MESSAGE
            || labels.tile_cap.as_str() == LIVE_TILE_CAP_MESSAGE)
    {
        let profile_labels = if labels.tile_cap.as_str() == LIVE_TILE_CAP_MESSAGE {
            FitLabels::clone(labels)
        } else {
            default_fit_labels()
        };

        return fit_screenshot_best_effort(
            sink,
            target_bytes,
            MAX_DOWNLOAD_ATTACHMENT_BYTES,
            width,
            height,
            full_page,
            labels,
            &profile_labels,
        )
        .await;
    }

    fit_screenshot_strict(sink, target_bytes, width, height, full_page, labels).await
}

/// The original strict ladder, retained for custom callers and canvas rendering. It has no
/// profile-valid fallback and reports `labels.fit_failure` when no rung meets the target.
///
/// # Errors
///
/// Propagates a rung's engine error, or returns the caller's fit/tile-cap sentence.
pub async fn fit_screenshot_strict(
    sink: &dyn CaptureSink,
    target_bytes: u64,
    width: u64,
    height: u64,
    full_page: bool,
    labels: &FitLabels,
) -> Result<FittedScreenshot, String> {
    // Strict mode has no profile fallback. u64::MAX preserves the old target-only predicate;
    // the dispatch gate remains the final profile check for this legacy caller.
    fit_screenshot_impl(
        sink,
        target_bytes,
        u64::MAX,
        width,
        height,
        full_page,
        false,
        labels,
        labels,
    )
    .await
}

/// Drive the screenshot ladder with graceful `maxBytes` degradation. Every rung is still walked
/// in the usual order, but when no rung meets the user target the smallest non-empty image that
/// fits the attachment profile is retained and marked `quality_reduced`. An image above the
/// profile is never retained, and a complete set of tiles is required before one is returned.
///
/// `labels` supplies the source-correct tile-cap/target remedies; `profile_labels` supplies the
/// hard-profile failure sentence. Keeping those sentences separate prevents a target miss from
/// being reported as an inability to emit any valid image (or vice versa).
///
/// # Errors
///
/// Propagates a rung's engine error, the source-correct tile-cap sentence, or the hard-profile
/// failure sentence when no non-empty profile-valid image exists.
#[allow(clippy::too_many_arguments)]
pub async fn fit_screenshot_best_effort(
    sink: &dyn CaptureSink,
    target_bytes: u64,
    profile_bytes: u64,
    width: u64,
    height: u64,
    full_page: bool,
    labels: &FitLabels,
    profile_labels: &FitLabels,
) -> Result<FittedScreenshot, String> {
    fit_screenshot_impl(
        sink,
        target_bytes,
        profile_bytes,
        width,
        height,
        full_page,
        true,
        labels,
        profile_labels,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn fit_screenshot_impl(
    sink: &dyn CaptureSink,
    target_bytes: u64,
    profile_bytes: u64,
    width: u64,
    height: u64,
    full_page: bool,
    best_effort: bool,
    labels: &FitLabels,
    profile_labels: &FitLabels,
) -> Result<FittedScreenshot, String> {
    // The single-capture ceiling: a page taller than it cannot be captured whole, so the
    // ladder skips straight to the fixed split — the cheap rungs are not even attempted.
    let tall_for_one_capture = height > MAX_CAPTURE_HEIGHT_CSS_PIXELS;
    let mut single_fallback = None;

    if !tall_for_one_capture {
        let single = fit_one(sink, target_bytes, profile_bytes, None, best_effort)
            .await
            .map_err(|error| error.0)?;

        if let Some(image) = single.fitted {
            return Ok(FittedScreenshot {
                images: vec![image],
                tiles: 1,
                quality_reduced: false,
            });
        }

        if best_effort {
            single_fallback = single.fallback;
        }
    }

    if !full_page {
        // A viewport capture is one screen, never a reason to invent half-screens. If the
        // profile-valid fallback exists, return it with the reduction marker; otherwise the
        // profile failure is the honest hard error.
        if best_effort {
            if let Some(image) = single_fallback.take() {
                return Ok(FittedScreenshot {
                    images: vec![image],
                    tiles: 1,
                    quality_reduced: true,
                });
            }

            return Err(profile_labels.fit_failure.clone());
        }

        return Err(labels.fit_failure.clone());
    }

    // Tiling. Two entries, one rule: a page over the capture ceiling starts at the smallest
    // count that clears it; a page under it escalates 2 → 3 → 4, because the single image
    // already failed and more bands is the only lever left that keeps every pixel
    // (fit.ts:336-340).
    let counts: Vec<usize> = if tall_for_one_capture {
        vec![tile_count_for(height)]
    } else {
        vec![2, 3, MAX_TILES]
    };

    // 5+ bands at the capture ceiling: the media profile has no fifth attachment to put
    // them in, so this is a refusal with a remedy, not a fit (fit.ts:344).
    if counts[0] > MAX_TILES {
        return Err(labels.tile_cap.clone());
    }

    // Keep the first complete reduced tile set while continuing to look for an exact fit at
    // higher band counts. A single full-page fallback is preferred at the end: it avoids an
    // unnecessary four-image result when one valid image already carries the whole page.
    let mut tile_fallback = None;

    for count in counts {
        let tiles = plan_tiles(width, height, count);
        let mut images: Vec<CapturedImage> = Vec::with_capacity(tiles.len());
        let mut complete = true;
        let mut all_exact = true;

        for tile in &tiles {
            let fitted = fit_one(sink, target_bytes, profile_bytes, Some(*tile), best_effort)
                .await
                .map_err(|error| error.0)?;

            if let Some(image) = fitted.fitted {
                images.push(image);
            } else if best_effort && fitted.fallback.is_some() {
                all_exact = false;
                images.push(fitted.fallback.expect("fallback checked above"));
            } else {
                complete = false;
                break;
            }
        }

        if complete {
            if all_exact {
                return Ok(FittedScreenshot {
                    images,
                    tiles: tiles.len(),
                    quality_reduced: false,
                });
            }

            if best_effort && tile_fallback.is_none() {
                tile_fallback = Some(FittedScreenshot {
                    images,
                    tiles: tiles.len(),
                    quality_reduced: true,
                });
            }
        }
    }

    if best_effort {
        // Prefer one whole-page image over a reduced set of bands, then the first complete
        // reduced tile set. Both are profile-valid; neither is silently truncated.
        if let Some(image) = single_fallback.take() {
            return Ok(FittedScreenshot {
                images: vec![image],
                tiles: 1,
                quality_reduced: true,
            });
        }

        if let Some(fitted) = tile_fallback {
            return Ok(fitted);
        }

        // No non-empty image fit even the profile. This is a hard attachment failure, not a
        // request to merely reduce quality for the user's target.
        return Err(profile_labels.fit_failure.clone());
    }

    Err(labels.fit_failure.clone())
}

// ---------------------------------------------------------------------------
// The header readers (playwright.ts:243-343) — the band ladder's geometry verdict
// ---------------------------------------------------------------------------

/// A readable size, in the encoded image's own pixels (device pixels, i.e. AFTER any DPR
/// scaling — which is what makes it comparable to the band expectation).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ImageDimensions {
    /// Width in pixels.
    pub width: u64,
    /// Height in pixels.
    pub height: u64,
}

/// The ±1 px tolerance a band capture's header must land within (TS
/// `GEOMETRY_TOLERANCE_PX`).
pub const GEOMETRY_TOLERANCE_PX: u64 = 1;

fn read_u32_be(data: &[u8], at: usize) -> u64 {
    ((data[at] as u64) << 24)
        | ((data[at + 1] as u64) << 16)
        | ((data[at + 2] as u64) << 8)
        | data[at + 3] as u64
}

// JPEG: SOI, then markers. The size lives in a start-of-frame segment (0xC0-0xCF, minus DHT
// 0xC4, JPG 0xC8 and DAC 0xCC, which are not frames), every segment before it states its own
// length, and the scan stops at the first SOS (0xDA) — past that marker the stream is
// entropy-coded data, not metadata (TS `jpegDimensions`, ported marker for marker).
fn jpeg_dimensions(data: &[u8]) -> Option<ImageDimensions> {
    let size = data.len();
    let mut at = 2;

    while at + 4 <= size {
        // 0xFF fill bytes are legal between markers; skip them rather than give up.
        if data[at] != 0xff {
            at += 1;
            continue;
        }

        let marker = data[at + 1];

        // Standalone markers carry no length field: TEM (0x01) and the RSTn range.
        if marker == 0x01 || (0xd0..=0xd9).contains(&marker) {
            at += 2;
            continue;
        }

        let length = ((data[at + 2] as usize) << 8) | data[at + 3] as usize;

        if length < 2 {
            return None;
        }

        if (0xc0..=0xcf).contains(&marker) && marker != 0xc4 && marker != 0xc8 && marker != 0xcc {
            // SOFn: precision (1 byte), then height (2), then width (2).
            if at + 9 > size {
                return None;
            }

            return Some(ImageDimensions {
                width: ((data[at + 7] as u64) << 8) | data[at + 8] as u64,
                height: ((data[at + 5] as u64) << 8) | data[at + 6] as u64,
            });
        }

        if marker == 0xda {
            return None;
        }

        at += 2 + length;
    }

    None
}

/// The encoded size of a capture, or `None` when the bytes are not a readable PNG or JPEG
/// (TS `readImageDimensions`). A PNG's IHDR is ALWAYS the first chunk (the signature plus the
/// chunk type plus the 8 bytes of geometry is the shortest readable case, 24 bytes), and a
/// JPEG needs its SOI plus one segment header.
#[must_use]
pub fn read_image_dimensions(data: &[u8]) -> Option<ImageDimensions> {
    if data.len() >= 24
        && data[0] == 0x89
        && data[1] == 0x50
        && data[2] == 0x4e
        && data[3] == 0x47
        // `IHDR` as bytes, so a file that starts with the signature but is truncated before
        // the chunk type is unreadable rather than a wild guess at an offset.
        && data[12] == 0x49
        && data[13] == 0x48
        && data[14] == 0x44
        && data[15] == 0x52
    {
        return Some(ImageDimensions {
            width: read_u32_be(data, 16),
            height: read_u32_be(data, 20),
        });
    }

    if data.len() >= 4 && data[0] == 0xff && data[1] == 0xd8 {
        return jpeg_dimensions(data);
    }

    None
}

/// The pixels a band capture MUST return: band size × the rung's effective scale.
/// `scale: Device` renders at the CONTEXT's deviceScaleFactor and `Css` forces 1×
/// (TS `bandPixelSize`, playwright.ts:315-323).
#[must_use]
pub fn band_pixel_size(
    clip: &Clip,
    scale: CaptureScale,
    device_scale_factor: f64,
) -> ImageDimensions {
    let factor = match scale {
        CaptureScale::Device => device_scale_factor,
        CaptureScale::Css => 1.0,
    };

    ImageDimensions {
        width: (clip.width * factor).round() as u64,
        height: (clip.height * factor).round() as u64,
    }
}

/// Whether a captured band image's OWN header agrees with the expected band pixels, ±1 px
/// (TS `bandGeometryMatches`, playwright.ts:331-343). `None` — "not a readable PNG/JPEG
/// header" — is NOT measurable, and not measurable is not the same as WRONG, so the image is
/// kept; a real encoder always answers, and that answer is enforced.
#[must_use]
pub fn band_geometry_matches(image: &CapturedImage, expected: ImageDimensions) -> bool {
    let Some(actual) = read_image_dimensions(&image.data) else {
        return true;
    };

    actual.width.abs_diff(expected.width) <= GEOMETRY_TOLERANCE_PX
        && actual.height.abs_diff(expected.height) <= GEOMETRY_TOLERANCE_PX
}
