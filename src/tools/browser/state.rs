//! S10 Playwright-compatible storage-state documents and their credential-safe filesystem.
//!
//! The JSON model contains only `{cookies, origins}` with `localStorage` name/value pairs. Reads
//! are capped at 8 MiB and must be regular, non-symlink UTF-8 JSON without NUL bytes. Writes use a
//! same-directory temporary regular file, mode 0600 for new state files (existing modes are kept),
//! `sync_all`, and atomic rename. Receipts contain only the explicit path and counts—never the
//! serialized credential document.

use std::collections::{BTreeMap, HashSet};
use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::EngineError;

/// Maximum UTF-8 bytes in an explicit state path.
pub const STATE_PATH_MAX_BYTES: usize = 4096;
/// Maximum credential JSON bytes accepted or emitted by the core.
pub const STATE_JSON_MAX_BYTES: usize = 8 * 1024 * 1024;
/// Maximum cookies in one context snapshot/import.
pub const STATE_MAX_COOKIES: usize = 1024;
/// Maximum distinct web origins in one snapshot/import.
pub const STATE_MAX_ORIGINS: usize = 256;
/// Maximum localStorage entries in one origin.
pub const STATE_MAX_ENTRIES_PER_ORIGIN: usize = 1024;
/// Maximum bytes in one cookie field or localStorage name/value.
pub const STATE_FIELD_MAX_BYTES: usize = 64 * 1024;

/// Playwright's `sameSite` cookie values. Aliases accept common lower-case input while saves use
/// the canonical Playwright spelling.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum StateSameSite {
    #[serde(rename = "Strict", alias = "strict")]
    Strict,
    #[serde(rename = "Lax", alias = "lax")]
    Lax,
    #[serde(rename = "None", alias = "none")]
    None,
}

/// One Playwright-compatible cookie. Session cookies use `expires: -1`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StateCookie {
    pub name: String,
    pub value: String,
    pub domain: String,
    pub path: String,
    pub expires: f64,
    pub http_only: bool,
    pub secure: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub same_site: Option<StateSameSite>,
}

/// One localStorage name/value pair (`name` is Playwright's spelling for the key).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateEntry {
    pub name: String,
    pub value: String,
}

/// One origin's complete imported localStorage map.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StateOrigin {
    pub origin: String,
    pub local_storage: Vec<StateEntry>,
}

/// The Playwright `storageState` document shape.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct BrowserStorageState {
    pub cookies: Vec<StateCookie>,
    pub origins: Vec<StateOrigin>,
}

/// Save receipt: path and counts only; no cookie, origin, key, value, or JSON content.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BrowserStateSaveReceipt {
    pub path: PathBuf,
    pub cookie_count: usize,
    pub origin_count: usize,
    pub local_storage_count: usize,
    pub pages_read: usize,
    pub pages_skipped: usize,
    /// Subset of `pages_skipped` whose localStorage is unsupported specifically because the live
    /// document is `file://`; this makes that exclusion explicit without returning any URL/JSON.
    pub file_pages_skipped: usize,
}

/// Load receipt: path and counts only. `pages_applied` counts matching live documents; origin
/// initializers remain registered for subsequent navigations and newly opened pages.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BrowserStateLoadReceipt {
    pub path: PathBuf,
    pub cookie_count: usize,
    pub origin_count: usize,
    pub local_storage_count: usize,
    pub pages_applied: usize,
}

impl BrowserStorageState {
    /// Validate every explicit size/count/cookie/origin bound without including credential values
    /// in any error sentence.
    pub fn validate(&self) -> Result<(), EngineError> {
        if self.cookies.len() > STATE_MAX_COOKIES {
            return Err(EngineError::new(format!(
                "browser state accepts at most {STATE_MAX_COOKIES} cookies."
            )));
        }
        if self.origins.len() > STATE_MAX_ORIGINS {
            return Err(EngineError::new(format!(
                "browser state accepts at most {STATE_MAX_ORIGINS} origins."
            )));
        }

        let mut cookie_ids = HashSet::with_capacity(self.cookies.len());
        for (index, cookie) in self.cookies.iter().enumerate() {
            validate_cookie_field("name", &cookie.name, index, false)?;
            validate_cookie_field("value", &cookie.value, index, true)?;
            validate_cookie_field("domain", &cookie.domain, index, false)?;
            if !cookie.path.starts_with('/') {
                return Err(EngineError::new(format!(
                    "browser state cookie {index} has an invalid path."
                )));
            }
            validate_cookie_field("path", &cookie.path, index, true)?;
            if !cookie.expires.is_finite() || (cookie.expires < 0.0 && cookie.expires != -1.0) {
                return Err(EngineError::new(format!(
                    "browser state cookie {index} has an invalid expiry."
                )));
            }
            if cookie.same_site == Some(StateSameSite::None) && !cookie.secure {
                return Err(EngineError::new(format!(
                    "browser state cookie {index} uses SameSite=None without Secure."
                )));
            }
            if !cookie_ids.insert((
                cookie.name.clone(),
                cookie.domain.clone(),
                cookie.path.clone(),
            )) {
                return Err(EngineError::new(format!(
                    "browser state contains a duplicate cookie at index {index}."
                )));
            }
        }

        let mut origins = HashSet::with_capacity(self.origins.len());
        for (origin_index, origin) in self.origins.iter().enumerate() {
            let parsed = reqwest::Url::parse(&origin.origin).map_err(|_| {
                EngineError::new(format!(
                    "browser state origin {origin_index} is not a valid absolute URL."
                ))
            })?;
            if parsed.scheme() == "file" {
                return Err(EngineError::new(
                    "browser state does not support file:// localStorage.",
                ));
            }
            if !matches!(parsed.scheme(), "http" | "https") {
                return Err(EngineError::new(format!(
                    "browser state origin {origin_index} uses an unsupported scheme."
                )));
            }
            let canonical = parsed.origin().ascii_serialization();
            if canonical != origin.origin
                || !parsed.username().is_empty()
                || parsed.password().is_some()
                || parsed.query().is_some()
                || parsed.fragment().is_some()
                || parsed.path() != "/"
            {
                return Err(EngineError::new(format!(
                    "browser state origin {origin_index} is not a canonical origin."
                )));
            }
            if !origins.insert(origin.origin.clone()) {
                return Err(EngineError::new(format!(
                    "browser state contains a duplicate origin at index {origin_index}."
                )));
            }
            if origin.local_storage.len() > STATE_MAX_ENTRIES_PER_ORIGIN {
                return Err(EngineError::new(format!(
                    "browser state origin {origin_index} exceeds {STATE_MAX_ENTRIES_PER_ORIGIN} localStorage entries."
                )));
            }
            let mut names = HashSet::with_capacity(origin.local_storage.len());
            for (entry_index, entry) in origin.local_storage.iter().enumerate() {
                validate_state_field(&entry.name, origin_index, entry_index, "name")?;
                validate_state_field(&entry.value, origin_index, entry_index, "value")?;
                if !names.insert(entry.name.clone()) {
                    return Err(EngineError::new(format!(
                        "browser state origin {origin_index} has a duplicate localStorage entry at index {entry_index}."
                    )));
                }
            }
        }
        Ok(())
    }

    #[must_use]
    pub fn local_storage_count(&self) -> usize {
        self.origins
            .iter()
            .map(|origin| origin.local_storage.len())
            .sum()
    }
}

fn validate_cookie_field(
    field: &str,
    value: &str,
    index: usize,
    allow_empty: bool,
) -> Result<(), EngineError> {
    if (!allow_empty && value.is_empty())
        || value.len() > STATE_FIELD_MAX_BYTES
        || value.contains('\0')
    {
        return Err(EngineError::new(format!(
            "browser state cookie {index} has an invalid {field}."
        )));
    }
    Ok(())
}

fn validate_state_field(
    value: &str,
    origin_index: usize,
    entry_index: usize,
    field: &str,
) -> Result<(), EngineError> {
    if value.len() > STATE_FIELD_MAX_BYTES {
        return Err(EngineError::new(format!(
            "browser state origin {origin_index} localStorage entry {entry_index} {field} exceeds {STATE_FIELD_MAX_BYTES} bytes."
        )));
    }
    Ok(())
}

/// Return a canonical HTTP(S) origin for a live page URL, or `None` for file/about/data and other
/// unsupported schemes. Userinfo, path, query, and fragment never enter the origin key.
#[must_use]
pub fn storage_origin_for_url(raw: &str) -> Option<String> {
    let parsed = reqwest::Url::parse(raw).ok()?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return None;
    }
    Some(parsed.origin().ascii_serialization())
}

fn javascript_json_string(value: &str) -> Result<String, EngineError> {
    // JSON string escaping plus JavaScript's two historic line-separator exceptions makes every
    // injected localStorage key/value safe inside the new-document executable script.
    serde_json::to_string(value)
        .map(|encoded| {
            encoded
                .replace('\u{2028}', "\\u2028")
                .replace('\u{2029}', "\\u2029")
        })
        .map_err(|_| EngineError::new("browser state could not encode its initialization script."))
}

/// Build the new-document initializer. `JSON.parse` of a doubly encoded JSON string preserves
/// special keys such as `__proto__`; the script is additive and never evaluates key/value text as
/// code. Unsupported origins simply do not match `location.origin`.
pub fn storage_initialization_script(state: &BrowserStorageState) -> Result<String, EngineError> {
    state.validate()?;
    let mut origins: BTreeMap<String, BTreeMap<String, String>> = BTreeMap::new();
    for origin in &state.origins {
        origins.insert(
            origin.origin.clone(),
            origin
                .local_storage
                .iter()
                .map(|entry| (entry.name.clone(), entry.value.clone()))
                .collect(),
        );
    }
    let json = serde_json::to_string(&origins)
        .map_err(|_| EngineError::new("browser state could not encode localStorage."))?;
    let encoded = javascript_json_string(&json)?;
    Ok(format!(
        "(() => {{ const origins = JSON.parse({encoded}); try {{ const entries = Object.prototype.hasOwnProperty.call(origins, location.origin) ? origins[location.origin] : null; if (!entries) return false; for (const [name, value] of Object.entries(entries)) localStorage.setItem(name, value); return true; }} catch (_) {{ return false; }} }})()"
    ))
}

/// Read localStorage without serializing any key/value into executable JavaScript. The result is
/// data-only and explicitly distinguishes unsupported file/about documents from readable ones.
pub(crate) const LOCAL_STORAGE_READ_SCRIPT: &str = r#"(() => {
    if (location.protocol === 'file:') return { status: 'file' };
    if (location.protocol !== 'http:' && location.protocol !== 'https:') return { status: 'unsupported' };
    try {
        const entries = [];
        for (let index = 0; index < localStorage.length; index += 1) {
            const name = localStorage.key(index);
            if (name === null) return { status: 'unavailable' };
            const value = localStorage.getItem(name);
            if (value === null) return { status: 'unavailable' };
            entries.push([name, value]);
        }
        entries.sort((left, right) => left[0] < right[0] ? -1 : left[0] > right[0] ? 1 : 0);
        return { status: 'ok', entries };
    } catch (_) {
        return { status: 'unavailable' };
    }
})()"#;

pub(crate) fn parse_local_storage_read(
    value: Value,
) -> Result<Option<Vec<StateEntry>>, EngineError> {
    let status = value.get("status").and_then(Value::as_str).unwrap_or("");
    match status {
        "file" | "unsupported" | "unavailable" => return Ok(None),
        "ok" => {}
        _ => {
            return Err(EngineError::new(
                "browser returned a malformed localStorage read result.",
            ));
        }
    }
    let entries = value
        .get("entries")
        .and_then(Value::as_array)
        .ok_or_else(|| EngineError::new("browser localStorage read omitted its entries."))?;
    if entries.len() > STATE_MAX_ENTRIES_PER_ORIGIN {
        return Err(EngineError::new(format!(
            "browser localStorage exceeds {STATE_MAX_ENTRIES_PER_ORIGIN} entries."
        )));
    }
    let mut parsed = Vec::with_capacity(entries.len());
    for pair in entries {
        let pair = pair
            .as_array()
            .filter(|pair| pair.len() == 2)
            .ok_or_else(|| EngineError::new("browser localStorage returned a malformed entry."))?;
        let name = pair[0]
            .as_str()
            .ok_or_else(|| EngineError::new("browser localStorage returned a non-string name."))?;
        let value = pair[1]
            .as_str()
            .ok_or_else(|| EngineError::new("browser localStorage returned a non-string value."))?;
        parsed.push(StateEntry {
            name: name.to_string(),
            value: value.to_string(),
        });
    }
    Ok(Some(parsed))
}

fn validate_path_basics(path: &Path) -> Result<(), EngineError> {
    let text = path.to_str().ok_or_else(|| {
        EngineError::new("browser state path must be UTF-8 and contain no NUL byte.")
    })?;
    if text.is_empty() || text.len() > STATE_PATH_MAX_BYTES || text.as_bytes().contains(&0) {
        return Err(EngineError::new(format!(
            "browser state path must be nonempty, at most {STATE_PATH_MAX_BYTES} UTF-8 bytes, and contain no NUL."
        )));
    }
    Ok(())
}

/// Reject symlink components as well as directory/nonregular targets. For a missing save target,
/// the target slot is `None` but every existing parent must still be a real directory.
fn validate_state_path(
    path: &Path,
    require_target: bool,
) -> Result<Option<std::fs::Metadata>, EngineError> {
    validate_path_basics(path)?;
    let mut target_metadata = None;
    for ancestor in path.ancestors() {
        if ancestor.as_os_str().is_empty() {
            continue;
        }
        let is_target = ancestor == path;
        match std::fs::symlink_metadata(ancestor) {
            Ok(metadata) => {
                if metadata.file_type().is_symlink() {
                    return Err(EngineError::new(
                        "browser state paths may not contain symbolic links.",
                    ));
                }
                if is_target {
                    if !metadata.file_type().is_file() {
                        return Err(EngineError::new(
                            "browser state path must name a regular file, not a directory or special file.",
                        ));
                    }
                    target_metadata = Some(metadata);
                } else if !metadata.is_dir() {
                    return Err(EngineError::new(
                        "browser state path has a non-directory parent component.",
                    ));
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                if is_target && require_target {
                    return Err(EngineError::new(
                        "browser state file does not exist or is not a regular file.",
                    ));
                }
                if !is_target {
                    return Err(EngineError::new(
                        "browser state parent directory does not exist.",
                    ));
                }
            }
            Err(_) => {
                return Err(EngineError::new(
                    "browser state path metadata could not be read safely.",
                ));
            }
        }
    }
    if require_target && target_metadata.is_none() {
        return Err(EngineError::new("browser state file is missing."));
    }
    Ok(target_metadata)
}

fn validate_directory_chain(path: &Path) -> Result<(), EngineError> {
    for ancestor in path.ancestors() {
        if ancestor.as_os_str().is_empty() {
            continue;
        }
        let metadata = std::fs::symlink_metadata(ancestor).map_err(|_| {
            EngineError::new("browser state parent directory does not exist or is unreadable.")
        })?;
        if metadata.file_type().is_symlink() || !metadata.is_dir() {
            return Err(EngineError::new(
                "browser state parent paths must be real directories, not symlinks.",
            ));
        }
    }
    Ok(())
}

fn invalid_json(error: serde_json::Error) -> EngineError {
    // Serde's message can include a snippet; line/column alone never echoes credential content.
    EngineError::new(format!(
        "browser state JSON is invalid at line {} column {}.",
        error.line(),
        error.column()
    ))
}

/// Read and validate one bounded credential document without leaking its contents on any error.
pub fn read_storage_state(path: &Path) -> Result<BrowserStorageState, EngineError> {
    validate_state_path(path, true)?;
    let file = File::open(path)
        .map_err(|_| EngineError::new("browser state file could not be opened safely."))?;
    if !file
        .metadata()
        .map(|metadata| metadata.is_file())
        .unwrap_or(false)
    {
        return Err(EngineError::new(
            "browser state input is not a regular file.",
        ));
    }
    let mut bytes = Vec::new();
    file.take(STATE_JSON_MAX_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| EngineError::new("browser state file could not be read."))?;
    if bytes.len() > STATE_JSON_MAX_BYTES {
        return Err(EngineError::new(format!(
            "browser state JSON exceeds {STATE_JSON_MAX_BYTES} bytes."
        )));
    }
    if bytes.contains(&0) {
        return Err(EngineError::new("browser state JSON contains a NUL byte."));
    }
    let text = String::from_utf8(bytes)
        .map_err(|_| EngineError::new("browser state JSON is not UTF-8."))?;
    let state: BrowserStorageState = serde_json::from_str(&text).map_err(invalid_json)?;
    state.validate()?;
    // Detect a symlink swap between the first check and the completed read.
    validate_state_path(path, true)?;
    Ok(state)
}

static TEMP_SEQUENCE: AtomicU64 = AtomicU64::new(0);

/// A writer that stops at the credential JSON ceiling instead of allocating an unbounded serde
/// buffer when a caller supplies the maximum number of fields.
struct BoundedJsonWriter {
    bytes: Vec<u8>,
    remaining: usize,
}

impl Write for BoundedJsonWriter {
    fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
        if buffer.len() > self.remaining {
            let remaining = self.remaining;
            self.bytes.extend_from_slice(&buffer[..remaining]);
            self.remaining = 0;
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "credential JSON ceiling reached",
            ));
        }
        self.bytes.extend_from_slice(buffer);
        self.remaining -= buffer.len();
        Ok(buffer.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Atomically write a validated state document. New files are mode 0600; an existing regular
/// file's permission bits are preserved and never broadened. The temporary file lives in the same
/// directory so rename is atomic and never crosses filesystems.
pub fn write_storage_state(path: &Path, state: &BrowserStorageState) -> Result<(), EngineError> {
    state.validate()?;
    let mut output = BoundedJsonWriter {
        bytes: Vec::new(),
        remaining: STATE_JSON_MAX_BYTES,
    };
    {
        let mut serializer = serde_json::Serializer::new(&mut output);
        state.serialize(&mut serializer).map_err(|_| {
            EngineError::new(format!(
                "browser state JSON exceeds {STATE_JSON_MAX_BYTES} bytes or cannot be serialized."
            ))
        })?;
    }
    let encoded = output.bytes;
    let existing = validate_state_path(path, false)?;
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    validate_directory_chain(parent)?;

    let sequence = TEMP_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    let temporary = parent.join(format!(
        ".browser-state-{}-{sequence}.tmp",
        std::process::id()
    ));
    let result = (|| {
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            let mode = existing
                .as_ref()
                .map(|metadata| {
                    use std::os::unix::fs::PermissionsExt;
                    metadata.permissions().mode() & 0o7777
                })
                .unwrap_or(0o600);
            options.mode(mode);
        }
        let mut file = options.open(&temporary).map_err(|_| {
            EngineError::new("browser state could not create its same-directory temporary file.")
        })?;
        file.write_all(&encoded)
            .and_then(|()| file.flush())
            .map_err(|_| EngineError::new("browser state temporary write failed."))?;

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = existing
                .as_ref()
                .map(|metadata| metadata.permissions().mode() & 0o7777)
                .unwrap_or(0o600);
            file.set_permissions(std::fs::Permissions::from_mode(mode))
                .map_err(|_| EngineError::new("browser state could not set file permissions."))?;
        }
        // Safe std cannot return close(2)'s status after drop. Flush and fsync errors are checked
        // before drop; the renamed file is reopened and synced below to catch close/rename fallout.
        file.sync_all()
            .map_err(|_| EngineError::new("browser state temporary fsync failed."))?;
        drop(file);

        // Re-check immediately before rename so a symlink swap is refused rather than followed.
        validate_state_path(path, false)?;
        validate_directory_chain(parent)?;
        std::fs::rename(&temporary, path)
            .map_err(|_| EngineError::new("browser state atomic rename failed."))?;
        validate_state_path(path, true)?;
        File::open(path)
            .and_then(|file| file.sync_all())
            .map_err(|_| EngineError::new("browser state renamed file could not be synced."))?;
        #[cfg(unix)]
        File::open(parent)
            .and_then(|directory| directory.sync_all())
            .map_err(|_| EngineError::new("browser state directory fsync failed."))?;
        Ok(())
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&temporary);
    }
    result
}

/// Convert the core model to chromiumoxide's browser-context cookie parameters.
pub(crate) fn cookies_to_cdp(
    cookies: &[StateCookie],
) -> Result<Vec<chromiumoxide::cdp::browser_protocol::network::CookieParam>, EngineError> {
    use chromiumoxide::cdp::browser_protocol::network::{
        CookieParam, CookieSameSite, TimeSinceEpoch,
    };
    cookies
        .iter()
        .map(|cookie| {
            let mut parameter = CookieParam::new(cookie.name.clone(), cookie.value.clone());
            parameter.domain = Some(cookie.domain.clone());
            parameter.path = Some(cookie.path.clone());
            parameter.secure = Some(cookie.secure);
            parameter.http_only = Some(cookie.http_only);
            parameter.same_site = cookie.same_site.map(|same_site| match same_site {
                StateSameSite::Strict => CookieSameSite::Strict,
                StateSameSite::Lax => CookieSameSite::Lax,
                StateSameSite::None => CookieSameSite::None,
            });
            parameter.expires =
                (cookie.expires >= 0.0).then(|| TimeSinceEpoch::new(cookie.expires));
            Ok(parameter)
        })
        .collect()
}

/// Convert browser-context CDP cookies to the stable Playwright model, dropping CDP-only size,
/// priority, partition, and source metadata that Playwright's basic storageState does not carry.
pub(crate) fn cookies_from_cdp(
    cookies: Vec<chromiumoxide::cdp::browser_protocol::network::Cookie>,
) -> Vec<StateCookie> {
    cookies
        .into_iter()
        .map(|cookie| StateCookie {
            name: cookie.name,
            value: cookie.value,
            domain: cookie.domain,
            path: cookie.path,
            expires: if cookie.session || cookie.expires < 0.0 {
                -1.0
            } else {
                cookie.expires
            },
            http_only: cookie.http_only,
            secure: cookie.secure,
            same_site: cookie.same_site.map(|same_site| {
                let value: &str = same_site.as_ref();
                match value {
                    "Strict" => StateSameSite::Strict,
                    "Lax" => StateSameSite::Lax,
                    _ => StateSameSite::None,
                }
            }),
        })
        .collect()
}
