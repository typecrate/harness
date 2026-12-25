//! File-input attachment validation (S9).
//!
//! The future public shape is exactly `{selector, path}` for ONE local file. Validation resolves a
//! real path, confines final-symlink targets to the file's own canonical parent directory, rejects
//! directories/non-regular files, and enforces explicit size/count/path ceilings. A remote CDP
//! endpoint is refused rather than silently treating the client's path as the remote host's path.

use std::path::{Path, PathBuf};

use super::EngineError;

/// The public attachment shape carries one file, and the core enforces that count explicitly.
pub const FILE_INPUT_MAX_FILES: usize = 1;
/// Maximum bytes accepted from one file input (16 MiB).
pub const FILE_INPUT_MAX_BYTES: u64 = 16 * 1024 * 1024;
/// Maximum local path length in bytes, including non-UTF-8 Unix paths (4096 bytes).
pub const FILE_INPUT_MAX_PATH_BYTES: usize = 4096;

/// Public-ready S9 attachment arguments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileInputSpec {
    /// Strict file-input selector, including optional same-origin `>>` frame segments.
    pub selector: String,
    /// Existing local regular file to attach.
    pub path: PathBuf,
}

impl FileInputSpec {
    /// Validate count, path containment, file type, readability and size.
    pub fn validate(&self) -> Result<PathBuf, EngineError> {
        let mut paths = validate_file_input_paths(std::slice::from_ref(&self.path))?;
        // The count contract is exactly one; this indexing cannot fail after validation.
        Ok(paths.remove(0))
    }
}

#[cfg(unix)]
fn path_bytes(path: &Path) -> &[u8] {
    use std::os::unix::ffi::OsStrExt;
    path.as_os_str().as_bytes()
}

#[cfg(not(unix))]
fn path_bytes(path: &Path) -> &[u8] {
    // Non-Unix targets still receive a deterministic bound; Unix does not take this lossy arm.
    path.to_str().unwrap_or("").as_bytes()
}

/// Validate and canonicalize one-file attachment paths. The returned paths are absolute and safe
/// to pass to a LOCALLY launched Chromium's `DOM.setFileInputFiles` command.
///
/// A symlink is allowed only when its canonical target remains inside the symlink's canonical
/// parent directory. This mirrors the browser file gate's per-directory grant and rejects escapes
/// without banning harmless links to sibling files.
pub fn validate_file_input_paths(paths: &[PathBuf]) -> Result<Vec<PathBuf>, EngineError> {
    if paths.len() != FILE_INPUT_MAX_FILES {
        return Err(EngineError::new(format!(
            "browser file input accepts exactly {FILE_INPUT_MAX_FILES} local file; received {}.",
            paths.len()
        )));
    }

    paths
        .iter()
        .map(|path| validate_file_input_path(path))
        .collect()
}

fn validate_file_input_path(path: &Path) -> Result<PathBuf, EngineError> {
    let bytes = path_bytes(path);
    if bytes.len() > FILE_INPUT_MAX_PATH_BYTES {
        return Err(EngineError::new(format!(
            "browser file input path exceeds {FILE_INPUT_MAX_PATH_BYTES} bytes: {}.",
            path.display()
        )));
    }
    if bytes.contains(&0) {
        return Err(EngineError::new(format!(
            "browser file input path contains a NUL byte: {}.",
            path.display()
        )));
    }

    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map_err(|error| {
                EngineError::new(format!(
                    "browser file input could not resolve relative path {} ({error}).",
                    path.display()
                ))
            })?
            .join(path)
    };
    let parent = absolute.parent().ok_or_else(|| {
        EngineError::new(format!(
            "browser file input path has no parent directory: {}.",
            path.display()
        ))
    })?;

    // Canonicalize the grant root and target independently: a final symlink may point to a sibling
    // inside this directory, but never outside it.
    let root = std::fs::canonicalize(parent).map_err(|error| {
        EngineError::new(format!(
            "browser file input parent directory could not be resolved ({error}): {}",
            parent.display()
        ))
    })?;
    let canonical = std::fs::canonicalize(&absolute).map_err(|error| {
        EngineError::new(format!(
            "browser file input file does not exist or cannot be resolved ({error}): {}",
            path.display()
        ))
    })?;

    if !canonical.starts_with(&root) {
        return Err(EngineError::new(format!(
            "browser file input symlink escapes its directory grant: {}",
            path.display()
        )));
    }

    let metadata = std::fs::metadata(&canonical).map_err(|error| {
        EngineError::new(format!(
            "browser file input could not stat {} ({error}).",
            canonical.display()
        ))
    })?;
    if metadata.is_dir() {
        return Err(EngineError::new(format!(
            "browser file input path is a directory, not a file: {}",
            path.display()
        )));
    }
    if !metadata.is_file() {
        return Err(EngineError::new(format!(
            "browser file input path is not a regular file: {}",
            path.display()
        )));
    }
    if metadata.len() > FILE_INPUT_MAX_BYTES {
        return Err(EngineError::new(format!(
            "browser file input exceeds {FILE_INPUT_MAX_BYTES} bytes: {}",
            path.display()
        )));
    }

    // Metadata alone cannot prove read access; opening the canonical file is the honest preflight.
    std::fs::File::open(&canonical).map_err(|error| {
        EngineError::new(format!(
            "browser file input file is not readable ({error}): {}",
            canonical.display()
        ))
    })?;

    Ok(canonical)
}

/// Refuse remote filesystem reinterpretation explicitly. `DOM.setFileInputFiles` resolves paths in
/// the browser process; a connected remote browser does not share this process's local filesystem.
pub fn ensure_local_cdp_filesystem(remote_cdp: bool) -> Result<(), EngineError> {
    if remote_cdp {
        return Err(EngineError::new(
            "browser file input upload is unavailable over remote CDP: DOM.setFileInputFiles paths belong to the remote browser filesystem, not this process; launch a local Chromium instead.",
        ));
    }
    Ok(())
}
