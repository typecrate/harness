//! The capture value types and the PURE page-script helpers: `<base>` injection (TS
//! `playwright.ts:1318-1358`), the settlement/geometry scripts (`:1401-1430`), the file
//! source policy (extension set, NUL refusal, preflight — `playwright.ts:511-557`), and
//! the canonical `file://` URL spelling shared by navigation and the gate's prefix check.
//!
//! No browser is required; existing-path canonicalization uses only the local filesystem.

use std::path::{Path, PathBuf};

/// The render source of one session (TS `ScreenshotLocalSource` + the url door).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PageSource {
    /// Navigate to an absolute http(s) URL.
    Url(String),
    /// Install raw HTML on a fresh page (the PNA workaround keeps it un-navigated);
    /// `base_url` injects `<base href>` when the document has none of its own.
    Html {
        /// The document text.
        html: String,
        /// The optional base URL for relative assets.
        base_url: Option<String>,
    },
    /// Navigate to a local file; the gate grants its directory (TS file-mode scope).
    File(PathBuf),
}

/// The context geometry (TS `playwright.ts:2145-2152` defaults: 1280x720 at DPR 1).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ViewportSpec {
    /// Width in CSS pixels, 320..=4096.
    pub width: u32,
    /// Height in CSS pixels, 240..=4096.
    pub height: u32,
    /// Device scale factor, 1..=3.
    pub device_scale_factor: f64,
}

impl Default for ViewportSpec {
    fn default() -> Self {
        Self {
            width: DEFAULT_VIEWPORT_WIDTH,
            height: DEFAULT_VIEWPORT_HEIGHT,
            device_scale_factor: DEFAULT_DEVICE_SCALE_FACTOR,
        }
    }
}

/// Width floor/default (the tool schema's minimum is the same number).
pub const VIEWPORT_WIDTH_MIN: u32 = 320;
/// Width ceiling.
pub const VIEWPORT_WIDTH_MAX: u32 = 4096;
/// Height floor.
pub const VIEWPORT_HEIGHT_MIN: u32 = 240;
/// Height ceiling.
pub const VIEWPORT_HEIGHT_MAX: u32 = 4096;
/// DPR floor.
pub const DEVICE_SCALE_FACTOR_MIN: f64 = 1.0;
/// DPR ceiling.
pub const DEVICE_SCALE_FACTOR_MAX: f64 = 3.0;
/// The default width (TS `DEFAULT_INSTANCE_WIDTH`).
pub const DEFAULT_VIEWPORT_WIDTH: u32 = 1280;
/// The default height (TS `DEFAULT_INSTANCE_HEIGHT`).
pub const DEFAULT_VIEWPORT_HEIGHT: u32 = 720;
/// The default DPR (TS `DEFAULT_INSTANCE_DEVICE_SCALE_FACTOR`).
pub const DEFAULT_DEVICE_SCALE_FACTOR: f64 = 1.0;
/// The op-timeout floor (tool schema `timeoutMs` minimum).
pub const TIMEOUT_MS_MIN: u64 = 1_000;
/// The op-timeout ceiling.
pub const TIMEOUT_MS_MAX: u64 = 120_000;
/// The default launch/screenshot op timeout (TS `DEFAULT_INSTANCE_TIMEOUT_MS`).
pub const DEFAULT_TIMEOUT_MS: u64 = 30_000;
/// The default click/type interaction budget. Launch and screenshot deliberately keep the
/// longer [`DEFAULT_TIMEOUT_MS`]; a user-scale action should not wait 30 seconds for a typo.
pub const DEFAULT_INTERACTION_TIMEOUT_MS: u64 = 10_000;

/// Validate a viewport against the tool schema bounds; `Ok(())` or the refusal sentence.
pub fn viewport_within(spec: &ViewportSpec) -> Result<(), String> {
    if !(VIEWPORT_WIDTH_MIN..=VIEWPORT_WIDTH_MAX).contains(&spec.width) {
        return Err(format!(
            "viewport width must be between {VIEWPORT_WIDTH_MIN} and {VIEWPORT_WIDTH_MAX}."
        ));
    }

    if !(VIEWPORT_HEIGHT_MIN..=VIEWPORT_HEIGHT_MAX).contains(&spec.height) {
        return Err(format!(
            "viewport height must be between {VIEWPORT_HEIGHT_MIN} and {VIEWPORT_HEIGHT_MAX}."
        ));
    }

    if !(DEVICE_SCALE_FACTOR_MIN..=DEVICE_SCALE_FACTOR_MAX).contains(&spec.device_scale_factor) {
        return Err(format!(
            "viewport deviceScaleFactor must be between {DEVICE_SCALE_FACTOR_MIN} and {DEVICE_SCALE_FACTOR_MAX}."
        ));
    }

    Ok(())
}

/// Validate an op timeout against the tool schema bounds.
pub fn timeout_within(timeout_ms: u64) -> Result<(), String> {
    if !(TIMEOUT_MS_MIN..=TIMEOUT_MS_MAX).contains(&timeout_ms) {
        return Err(format!(
            "timeoutMs must be between {TIMEOUT_MS_MIN} and {TIMEOUT_MS_MAX}."
        ));
    }

    Ok(())
}

/// Which lifecycle event ends the load wait (TS `waitUntil`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum WaitUntil {
    /// `Page.lifecycleEvent` name `load` — faithful.
    #[default]
    Load,
    /// `Page.lifecycleEvent` name `DOMContentLoaded` — faithful.
    DomContentLoaded,
    /// Best-effort: the load event plus a Network-event-quiet heuristic (see `chromium.rs`;
    /// TS uses Playwright's own `networkidle`, which chromiumoxide has no equivalent of).
    NetworkIdle,
}

impl WaitUntil {
    /// Parse the tool's wire spelling; `None` is the caller's refusal to shape.
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "load" => Some(Self::Load),
            "domcontentloaded" => Some(Self::DomContentLoaded),
            "networkidle" => Some(Self::NetworkIdle),
            _ => None,
        }
    }
}

/// The `prefers-color-scheme` emulation (TS context option `colorScheme`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ColorScheme {
    /// Light (the default).
    #[default]
    Light,
    /// Dark.
    Dark,
}

impl ColorScheme {
    /// The CSS value for `Emulation.setEmulatedMedia`.
    #[must_use]
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Light => "light",
            Self::Dark => "dark",
        }
    }
}

/// The capture encoding (TS `ScreenshotCaptureSpec`).
#[derive(Debug, Clone, PartialEq)]
pub struct CaptureSpec {
    /// PNG or JPEG.
    pub kind: CaptureSpecKind,
    /// Device pixels (`deviceScaleFactor` of the context) or CSS pixels (DPR 1).
    pub scale: CaptureScale,
    /// JPEG compression quality 0..=100; ignored for PNG.
    pub quality: Option<u8>,
    /// The clip rectangle in CSS pixels (W3's band rung); `None` is the whole page/viewport.
    pub clip: Option<Clip>,
    /// Capture beyond the viewport (fullPage rungs).
    pub full_page: bool,
}

/// The image format of a [`CaptureSpec`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CaptureSpecKind {
    /// PNG.
    Png,
    /// JPEG.
    Jpeg,
}

/// The pixel-ratio rung of a [`CaptureSpec`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CaptureScale {
    /// The context's `deviceScaleFactor`.
    Device,
    /// Force DPR 1 (CSS pixels).
    Css,
}

/// A clip rectangle in CSS pixels (CDP `Viewport` clip spelling).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Clip {
    /// X offset.
    pub x: f64,
    /// Y offset.
    pub y: f64,
    /// Width.
    pub width: f64,
    /// Height.
    pub height: f64,
}

/// True when the document already declares its own `<base>` (TS `hasBaseHref`,
/// `playwright.ts:1318`): a lexical scan, because the string has no document yet.
#[must_use]
pub fn has_base_href(html: &str) -> bool {
    let lower = html.to_lowercase();
    let mut from = 0;

    while let Some(at) = lower[from..].find("<base") {
        let start = from + at;
        // `<base[\s>/]` — the tag name must be followed by whitespace, `/` or `>`.
        if let Some(next) = lower.as_bytes().get(start + 5)
            && (next.is_ascii_whitespace() || *next == b'/' || *next == b'>')
        {
            return true;
        }

        from = start + 5;
    }

    false
}

/// Inject `<base href="...">` as the FIRST element of `<head>`, or right after `<html>`,
/// or at the very front (TS `injectBaseHref`, `playwright.ts:1328-1358`). The href is
/// attribute-escaped so a `"` in the configured base URL cannot close the attribute.
#[must_use]
pub fn inject_base_href(html: &str, base_url: &str) -> String {
    if has_base_href(html) {
        return html.to_string();
    }

    let escaped = base_url.replace('"', "&quot;");
    let tag = format!("<base href=\"{escaped}\">");

    // The whole OPENING TAG is the match, so the insertion point is one clean offset — an
    // attribute-bearing `<head lang="x">` lands after the `>`.
    if let Some(at) = opening_tag_end(html, "head") {
        return format!("{}{tag}{}", &html[..at], &html[at..]);
    }

    // No `<head>`: HTML5's "before head" insertion mode creates one at `<base>`.
    if let Some(at) = opening_tag_end(html, "html") {
        return format!("{}{tag}{}", &html[..at], &html[at..]);
    }

    // A fragment with no document element: a leading `<base>` is the "before html" path.
    format!("{tag}{html}")
}

/// The offset just past the opening tag `<name ...>` of `name` (case-insensitive, whole
/// tag), or `None` when the element is absent. Mirrors TS `/<head\b[^>]*>/i`.
fn opening_tag_end(html: &str, name: &str) -> Option<usize> {
    let lower = html.to_lowercase();
    let needle = format!("<{name}");
    let mut from = 0;

    while let Some(at) = lower[from..].find(&needle) {
        let start = from + at;
        let after_name = start + needle.len();

        // `\b`: the tag name must end at a non-name character.
        match lower.as_bytes().get(after_name) {
            Some(byte) if byte.is_ascii_alphanumeric() || *byte == b'-' || *byte == b'_' => {
                from = after_name;
                continue;
            }
            None => {
                from = after_name;
                continue;
            }
            _ => {}
        }

        // Then to the closing `>` (an attribute value could contain `>`; the TS regex has
        // the same caveat, so the mirror keeps it).
        if let Some(close) = lower[after_name..].find('>') {
            return Some(after_name + close + 1);
        }

        return None;
    }

    None
}

/// The §5 step-6 settlement script (TS `playwright.ts:1401-1415`): fonts.ready within
/// 2 s, every image decoded within 1 s each / 3 s total, everything wrapped so a hung
/// image still captures.
pub const SETTLEMENT_SCRIPT: &str = r#"(async () => {
    const settle = (promise, limit) => Promise.race([
        Promise.resolve(promise).catch(() => undefined),
        new Promise((resolve) => setTimeout(resolve, limit)),
    ]);

    if (document.fonts && document.fonts.ready) await settle(document.fonts.ready, 2000);

    const images = Array.prototype.slice.call(document.images || []);
    await settle(Promise.all(images.map((image) => (image.decode ? settle(image.decode(), 1000) : undefined))), 3000);

    return true;
})()"#;

/// The document geometry script in CSS pixels (TS `playwright.ts:1421-1430`): `body` is
/// folded in because a document without an explicit height reports content height there
/// in quirks mode.
pub const GEOMETRY_SCRIPT: &str = r#"(() => {
    const root = document.documentElement;
    const body = document.body;
    const width = Math.max(root ? root.scrollWidth : 0, body ? body.scrollWidth : 0, root ? root.clientWidth : 0);
    const height = Math.max(root ? root.scrollHeight : 0, body ? body.scrollHeight : 0, root ? root.clientHeight : 0);

    return { width, height };
})()"#;

/// The animation/caret disable CSS injected before a capture (spec §5 step 9).
pub const DISABLE_ANIMATION_CSS: &str = "*,*::before,*::after { animation: none !important; transition: none !important; caret-color: transparent !important; }";

/// The file extensions a local source may carry (the `browser` tool's policy: the
/// screenshot spec's `.html/.htm/.xhtml` plus `.svg`).
pub const FILE_EXTENSIONS: [&str; 4] = ["html", "htm", "xhtml", "svg"];

/// The file-source policy check: a non-empty extension in [`FILE_EXTENSIONS`] and no NUL
/// byte. Returns the refusal sentence or `Ok(())`.
pub fn file_source_within(path: &str) -> Result<(), String> {
    if path.contains('\0') {
        return Err(format!("browser \"file\" contains a NUL byte: {path}"));
    }

    let extension = Path::new(path)
        .extension()
        .and_then(|extension| extension.to_str())
        .map(|extension| extension.to_lowercase());

    match extension {
        Some(extension) if FILE_EXTENSIONS.contains(&extension.as_str()) => Ok(()),
        _ => Err(format!(
            "browser \"file\" must end in .html, .htm, .xhtml, or .svg: {path}"
        )),
    }
}

/// THE PREFLIGHT (TS `assertFileSourceReadable`, `playwright.ts:537-557`): `stat` answers
/// existence and regular-file-ness; the read-access check answers readability, which stat
/// alone cannot. A directory, socket, FIFO or device is refused as "not a regular file".
///
/// # Errors
///
/// [`EngineError`](crate::tools::browser::EngineError) with the same one-sentence-per-class
/// wording the TS reference uses, `label` naming the door.
pub fn assert_file_source_readable(
    label: &str,
    path: &Path,
) -> Result<(), crate::tools::browser::EngineError> {
    use crate::tools::browser::EngineError;

    let stats = std::fs::metadata(path).map_err(|error| {
        EngineError(file_source_failure_message(label, path, &error.to_string()))
    })?;

    if !stats.is_file() {
        return Err(EngineError(format!(
            "{label} \"file\" is not a regular file: {}",
            path.display()
        )));
    }

    // Readability: a readable METADATA entry can still refuse the open, so read one byte's
    // worth of access through the file itself (open is the honest answer here).
    std::fs::File::open(path).map_err(|error| {
        EngineError(file_source_failure_message(label, path, &error.to_string()))
    })?;

    Ok(())
}

/// One sentence per failure class (TS `fileSourceFailureMessage`, `playwright.ts:518-530`);
/// the Rust port has no errno vocabulary, so every non-existence failure takes the generic
/// class and names the path.
fn file_source_failure_message(label: &str, path: &Path, detail: &str) -> String {
    let detail = detail.to_lowercase();

    if detail.contains("no such file") || detail.contains("not a directory") {
        return format!("{label} \"file\" does not exist: {}", path.display());
    }

    if detail.contains("permission denied") {
        return format!("{label} \"file\" is not readable: {}", path.display());
    }

    format!("{label} \"file\" could not be read: {}", path.display())
}

/// The percent-encoded absolute-path spelling used by every `file://` URL here: `/` stays
/// structural, everything a URL path must not carry raw is `%XX`-encoded.
fn encode_absolute_path(absolute: &Path) -> String {
    let mut out = String::new();

    for component in absolute.components() {
        match component {
            std::path::Component::RootDir => out.push('/'),
            // Existing paths are canonicalized before encoding. This arm is the compatibility
            // fallback for nonexistent paths, whose original error behavior must not change;
            // `.` still carries no segment.
            std::path::Component::ParentDir => {
                if !out.ends_with('/') {
                    out.push('/');
                }

                out.push_str("..");
            }
            std::path::Component::CurDir => {}
            std::path::Component::Normal(part) => {
                // The separator BEFORE each name (RootDir already placed the first).
                if !out.ends_with('/') {
                    out.push('/');
                }

                for byte in part.to_string_lossy().bytes() {
                    match byte {
                        b'A'..=b'Z'
                        | b'a'..=b'z'
                        | b'0'..=b'9'
                        | b'-'
                        | b'_'
                        | b'.'
                        | b'~'
                        | b'!'
                        | b'$'
                        | b'&'
                        | b'\''
                        | b'('
                        | b')'
                        | b'*'
                        | b'+'
                        | b','
                        | b';'
                        | b'='
                        | b':'
                        | b'@' => out.push(byte as char),
                        _ => out.push_str(&format!("%{byte:02X}")),
                    }
                }
            }
            _ => {}
        }
    }

    out
}

/// The absolute form of a path against the process cwd (the tools' unsandboxed rule).
fn absolute_of(path: &Path) -> PathBuf {
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map(|cwd| cwd.join(path))
            .unwrap_or_else(|_| path.to_path_buf())
    }
}

/// Match Chromium's normalized file URL and the gate's real directory boundary. Canonicalizing
/// only existing paths resolves `.`/`..` and symlink directories while preserving the established
/// lexical spelling (and therefore the existing missing-file error) for nonexistent inputs.
fn normalized_file_path(path: &Path) -> PathBuf {
    let absolute = absolute_of(path);
    std::fs::canonicalize(&absolute).unwrap_or(absolute)
}

/// The `file://` URL spelling of a DIRECTORY, for the gate's canonical prefix check. The trailing
/// slash is kept so a sibling such as `pages-other` cannot satisfy the `pages/` grant.
#[must_use]
pub fn directory_to_file_url(directory: &Path) -> String {
    let mut url = format!(
        "file://{}",
        encode_absolute_path(&normalized_file_path(directory))
    );

    if !url.ends_with('/') {
        url.push('/');
    }

    url
}

/// Percent-DECODE a `file:` URL's path portion (TS `urlModule.fileURLToPath`'s decoding
/// step, minimal form): `%XX` sequences become their bytes, everything else passes.
/// `None` when an escape is malformed.
#[must_use]
pub fn percent_decode_path(path: &str) -> Option<String> {
    let bytes = path.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut at = 0;

    while at < bytes.len() {
        if bytes[at] == b'%' {
            if at + 2 >= bytes.len() {
                return None;
            }

            let high = (bytes[at + 1] as char).to_digit(16)?;
            let low = (bytes[at + 2] as char).to_digit(16)?;
            out.push((high * 16 + low) as u8);
            at += 3;
        } else {
            out.push(bytes[at]);
            at += 1;
        }
    }

    String::from_utf8(out).ok()
}

/// The `file://` URL of a source path, for navigation (the browser streams the file, so
/// there is no Rust-side read cap — spec §5 step 7).
#[must_use]
pub fn file_url_of(path: &Path) -> String {
    format!(
        "file://{}",
        encode_absolute_path(&normalized_file_path(path))
    )
}
