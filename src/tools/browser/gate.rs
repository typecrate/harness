//! The SSRF request gate (TS `createScreenshotRouteGate`, `playwright.ts:821-983`), ported
//! onto the crate's own `ssrf` predicates. EVERY context and page runs through it — pool
//! sessions, instance pages, canvas renders — because a browser loads subresources,
//! follows redirects and runs page JavaScript; gating only the top-level URL would leave
//! the whole surface open (spec §6).
//!
//! The rule, in TS order:
//!   * `about:` / `data:` / `blob:` — allowed unconditionally (page-internal bytes);
//!   * `file:` — legal ONLY in file mode, and only inside the active per-source grant:
//!     canonical URL prefix AND `realpath` containment (symlink escape refused);
//!   * `http` / `https` — allowlist outranks posture; then the address-FORM check; then
//!     the resolved-address check (fail-open on resolver trouble, `ssrf::resolve_public_host`);
//!   * every other scheme — aborted.
//!
//! Per-gate caches are load-bearing (one DNS answer per host, one file verdict per URL,
//! one boundary resolution), exactly as the TS closure's three maps are.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use crate::tools::ssrf::{Resolver, hostname_of, is_private_host, resolve_public_host};

use super::EngineError;
use super::capture::{directory_to_file_url, file_url_of, percent_decode_path};

/// The gate's answer (TS `ScreenshotRouteDecision`): continue, or abort with the RULE
/// text the caller reports as `blockedNavigation` (TS keeps `reason` for exactly that).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GateDecision {
    /// Let the request through.
    Continue,
    /// Refuse, naming the rule.
    Abort(String),
}

impl GateDecision {
    /// Whether the request is allowed.
    #[must_use]
    pub fn is_continue(&self) -> bool {
        matches!(self, Self::Continue)
    }
}

/// The gate's DNS + allowlist posture, shared by every gate a deployment builds.
#[derive(Debug, Clone, Default)]
pub struct GatePosture {
    /// `HARNESS_BROWSER_ALLOW_PRIVATE`: private hosts pass the address check.
    pub allow_private_hosts: bool,
    /// `HARNESS_BROWSER_ALLOWED_HOSTS`: exact hosts / `*.suffix` / `.suffix`.
    pub allowed_hosts: Vec<String>,
    /// The resolver for the resolved-address check (`ssrf::Resolver`'s injected/system split).
    pub resolver: Resolver,
}

/// Which source mode a gate runs in (TS `ScreenshotRouteGateOptions.mode`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GateMode {
    /// The safe scope: every `file:` request is refused.
    Url,
    /// The file scope: `file:` requests inside `directory` are allowed.
    File {
        /// The granted directory (`dirname(file)`).
        directory: PathBuf,
    },
}

/// The gate for ONE capture or ONE instance lifetime: pure predicates plus the three
/// caches. `decide` is async because the resolved-address check may hit the system
/// resolver; the TS gate awaits its handler too, so a slow resolver holds the request.
pub struct RequestGate {
    mode: GateMode,
    label: String,
    posture: GatePosture,
    /// One DNS verdict per hostname per gate (TS `verdicts`).
    host_verdicts: Mutex<HashMap<String, GateDecision>>,
    /// One verdict per requested file URL (TS `fileVerdicts`).
    file_verdicts: Mutex<HashMap<String, GateDecision>>,
    /// The boundary, resolved once (TS `fileBoundary`): lexical prefix + real directory.
    boundary: Mutex<Option<Option<FileBoundary>>>,
}

/// The two faces of the `file:` containment boundary (TS `FileBoundary`).
#[derive(Debug, Clone)]
struct FileBoundary {
    /// The canonical URL spelling of the directory, trailing slash kept.
    prefix: String,
    /// `canonicalize(directory)`: where the grant really is.
    real: PathBuf,
}

impl RequestGate {
    /// A gate over one mode + posture.
    #[must_use]
    pub fn new(mode: GateMode, label: impl Into<String>, posture: GatePosture) -> Self {
        Self {
            mode,
            label: label.into(),
            posture,
            host_verdicts: Mutex::new(HashMap::new()),
            file_verdicts: Mutex::new(HashMap::new()),
            boundary: Mutex::new(None),
        }
    }

    /// The four reason sentences, functions of the label exactly as TS builds them
    /// (`playwright.ts:768-779`): the SAME rule sentences reach two model-facing doors.
    fn private_host_reason(&self) -> String {
        format!(
            "the address is private or loopback, which {} refuses unless the host is in `allowedHosts`",
            self.label
        )
    }

    fn resolved_private_reason(&self) -> String {
        format!(
            "the name resolves to a private or loopback address, which {} refuses unless the host is in `allowedHosts`",
            self.label
        )
    }

    fn file_scope_reason(&self) -> String {
        if self.label == "screenshot" {
            "a file: request left the captured file's own directory".to_string()
        } else {
            "a file: request left the active file's own directory".to_string()
        }
    }

    fn scheme_reason(&self) -> String {
        if self.label == "screenshot" {
            "the request scheme is not allowed for a screenshot".to_string()
        } else {
            format!("the request scheme is not allowed for {}", self.label)
        }
    }

    /// The decision for one request URL. Mirrors the TS closure's scheme switch and its
    /// two cached sub-decisions.
    //
    // `BoxFuture` would be the crate's seam style, but `decide` is called from inside the
    // chromiumoxide event task where a plain async fn composes better; `futures_util` is
    // still the crate's future vocabulary at the trait boundaries.
    pub async fn decide(&self, url: &str) -> GateDecision {
        let scheme_end = url.find(':');
        let Some(scheme_end) = scheme_end.filter(|at| *at > 0) else {
            return GateDecision::Abort(self.scheme_reason());
        };

        let scheme = url[..scheme_end].to_lowercase();

        // Page-internal schemes carry no network or disk reach at all.
        if scheme == "about" || scheme == "data" || scheme == "blob" {
            return GateDecision::Continue;
        }

        if scheme == "file" {
            if !matches!(self.mode, GateMode::File { .. }) {
                return GateDecision::Abort(self.scheme_reason());
            }

            return self.decide_file(url).await;
        }

        if scheme != "http" && scheme != "https" {
            // ws/wss, ftp, chrome-extension, and everything else: a render has no use for
            // them, and every extra scheme is a channel the operator did not consider.
            return GateDecision::Abort(self.scheme_reason());
        }

        let Some(hostname) = hostname_of(url) else {
            return GateDecision::Abort(self.scheme_reason());
        };

        let hostname = hostname.to_lowercase();

        if let Some(cached) = self
            .host_verdicts
            .lock()
            .expect("gate cache")
            .get(&hostname)
        {
            return cached.clone();
        }

        let verdict = self.decide_http(&hostname).await;
        self.host_verdicts
            .lock()
            .expect("gate cache")
            .insert(hostname, verdict.clone());

        verdict
    }

    /// THE `file:` CONTAINMENT RULE (TS `decideFile`, `playwright.ts:881-916`). Two checks:
    ///   1. the canonical URL prefix — keeps an encoded spelling that disagrees with the grant
    ///      refused instead of silently decoding into a path;
    ///   2. the REAL PATH — decode, `canonicalize`, path-aware containment against
    ///      `canonicalize(directory)`: the symlink escape closes here. An in-grant symlink
    ///      whose target stays inside remains legal; one that escapes is refused.
    ///
    /// Fail-closed: every answer it cannot PROVE is a refusal.
    async fn decide_file(&self, url: &str) -> GateDecision {
        if let Some(cached) = self.file_verdicts.lock().expect("gate cache").get(url) {
            return cached.clone();
        }

        let verdict = self.decide_file_uncached(url).await;
        self.file_verdicts
            .lock()
            .expect("gate cache")
            .insert(url.to_string(), verdict.clone());

        verdict
    }

    async fn decide_file_uncached(&self, url: &str) -> GateDecision {
        let GateMode::File { directory } = self.mode.clone() else {
            return GateDecision::Abort(self.file_scope_reason());
        };

        let boundary = self.file_boundary(&directory).await;
        let Some(boundary) = boundary else {
            return GateDecision::Abort(self.file_scope_reason());
        };

        let Some(boundary) = boundary else {
            return GateDecision::Abort(self.file_scope_reason());
        };

        // The canonical prefix first: Chromium normalizes dot segments before this request event,
        // so both the grant and requested URL must use the same existing-path normalization.
        if !url.starts_with(&boundary.prefix) {
            return GateDecision::Abort(self.file_scope_reason());
        }

        // Then the real path: strip `file://`, percent-decode, canonicalize, contain.
        let Some(path_text) = url.strip_prefix("file://") else {
            return GateDecision::Abort(self.file_scope_reason());
        };

        let decoded = percent_decode_path(path_text);
        let Some(decoded) = decoded else {
            return GateDecision::Abort(self.file_scope_reason());
        };

        let target = Path::new(&decoded);
        let target_real = match std::fs::canonicalize(target) {
            Ok(real) => real,
            Err(_) => return GateDecision::Abort(self.file_scope_reason()),
        };

        if is_path_inside(&boundary.real, &target_real) {
            GateDecision::Continue
        } else {
            GateDecision::Abort(self.file_scope_reason())
        }
    }

    /// Resolve the boundary once (TS `resolveFileBoundary`): a directory reached through a
    /// symlink compares by where it REALLY is. `None` (unresolvable) fails closed.
    async fn file_boundary(&self, directory: &Path) -> Option<Option<FileBoundary>> {
        // Double Option: outer = "resolved?", inner = "resolved value".
        {
            let guard = self.boundary.lock().expect("gate cache");
            if let Some(cached) = guard.as_ref() {
                return Some(cached.clone());
            }
        }

        let resolved = std::fs::canonicalize(directory)
            .ok()
            .map(|real| FileBoundary {
                prefix: directory_to_file_url(directory),
                real,
            });

        *self.boundary.lock().expect("gate cache") = Some(resolved.clone());

        Some(resolved)
    }

    /// THE HTTP ORDER (TS `decideHttp`, `playwright.ts:918-932`): allowlist FIRST (an
    /// explicitly allowed host is allowed whether or not it is private), then the
    /// posture, then the address-FORM check, then the resolved-address check.
    async fn decide_http(&self, hostname: &str) -> GateDecision {
        if host_allowed(hostname, &self.posture.allowed_hosts) {
            return GateDecision::Continue;
        }

        if self.posture.allow_private_hosts {
            return GateDecision::Continue;
        }

        if is_private_host(hostname) {
            return GateDecision::Abort(self.private_host_reason());
        }

        if !self.posture.resolver.is_present() {
            return GateDecision::Continue;
        }

        let verdict = resolve_public_host(hostname, &self.posture.resolver).await;

        if verdict.blocked {
            GateDecision::Abort(self.resolved_private_reason())
        } else {
            GateDecision::Continue
        }
    }
}

/// PATH-AWARE containment (TS `isPathInside`, `playwright.ts:790-800`): `target` is
/// `directory` itself or lies below it. An absolute `directory` that differs from
/// `target`'s root is outside by construction.
#[must_use]
pub fn is_path_inside(directory: &Path, target: &Path) -> bool {
    directory == target
        || target
            .strip_prefix(directory)
            .map(|rest| !rest.as_os_str().is_empty())
            .unwrap_or(false)
}

/// The host allowlist (TS `isHostAllowed`, `playwright.ts:619-660`), verbatim rules:
/// exact host (case-insensitive, IPv6 brackets stripped, trailing dot normalised),
/// `*.suffix` matches CHILDREN ONLY (the apex must be listed separately), and a
/// leading-dot `.suffix` entry DOES take the apex (the DNS idiom).
#[must_use]
pub fn host_allowed(hostname: &str, allowed_hosts: &[String]) -> bool {
    if allowed_hosts.is_empty() {
        return false;
    }

    let host = normalize_host(hostname);

    if host.is_empty() {
        return false;
    }

    allowed_hosts.iter().any(|raw| {
        let entry = normalize_host(raw);

        if entry.is_empty() {
            return false;
        }

        if let Some(suffix) = entry.strip_prefix("*.") {
            // A child of the suffix, never the suffix itself.
            host.len() > suffix.len() + 1 && host.ends_with(&format!(".{suffix}"))
        } else if let Some(suffix) = entry.strip_prefix('.') {
            // The leading-dot idiom: this domain AND everything under it.
            host == suffix || host.ends_with(&format!(".{suffix}"))
        } else {
            host == entry
        }
    })
}

/// `trim().lowercase()`, brackets stripped, trailing dot removed — the one normalisation
/// both sides of a comparison get.
fn normalize_host(value: &str) -> String {
    let lowered = value.trim().to_lowercase();
    let unbracketed = lowered
        .strip_prefix('[')
        .and_then(|inner| inner.strip_suffix(']'))
        .unwrap_or(&lowered)
        .to_string();

    unbracketed.trim_end_matches('.').to_string()
}

/// THE TOP-LEVEL URL POSTURE (TS `gatePageUrl`, `playwright.ts:695-732`): applied BEFORE
/// a browser is paid for, so the ANSWER names the rule instead of Chromium's
/// `net::ERR_FAILED`. Same order as the gate: allowlist first, address form, resolved
/// address. Returns the normalized URL (`fetchableUrl`'s shape: absolute http(s), no
/// userinfo, at most 2048 characters) so what the caller navigates to is byte-for-byte
/// what the gate judged.
///
/// # Errors
///
/// [`EngineError`] naming the door (`label`) and the rule that refused.
pub async fn gate_page_url(
    url: &str,
    label: &str,
    posture: &GatePosture,
) -> Result<String, EngineError> {
    let normalized = normalize_page_url(url).ok_or_else(|| {
        EngineError(format!(
            "{label} \"url\" must be an absolute http(s) URL without credentials."
        ))
    })?;

    let hostname = hostname_of(&normalized)
        .map(|host| host.to_lowercase())
        .ok_or_else(|| {
            EngineError(format!(
                "{label} \"url\" must be an absolute http(s) URL without credentials."
            ))
        })?;

    if !posture.allow_private_hosts && !host_allowed(&hostname, &posture.allowed_hosts) {
        if is_private_host(&hostname) {
            return Err(EngineError(format!(
                "{label} refuses a private or loopback URL; allow the host with the harness `browser.allowedHosts` option."
            )));
        }

        if posture.resolver.is_present() {
            let verdict = resolve_public_host(&hostname, &posture.resolver).await;

            if verdict.blocked {
                return Err(EngineError(format!(
                    "{label} refuses a URL whose address resolves to a private network; allow the host with the harness `browser.allowedHosts` option."
                )));
            }
        }
    }

    Ok(normalized)
}

/// The `fetchableUrl` shape: absolute http(s), no userinfo, at most 2048 characters
/// (spec §6). `None` is the caller's refusal to shape.
#[must_use]
pub fn normalize_page_url(url: &str) -> Option<String> {
    let trimmed = url.trim();

    if trimmed.is_empty() || trimmed.chars().count() > 2048 {
        return None;
    }

    let parsed = reqwest::Url::parse(trimmed).ok()?;

    if !matches!(parsed.scheme(), "http" | "https") {
        return None;
    }

    if !parsed.username().is_empty() || parsed.password().is_some() {
        return None;
    }

    Some(parsed.as_str().to_string())
}

/// The `file://` navigation URL of a readable source path (shared with the instance
/// launcher so the gate's prefix and the navigation agree byte-for-byte).
#[must_use]
pub fn file_url(path: &Path) -> String {
    file_url_of(path)
}
