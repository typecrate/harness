//! The deployment-wide tool switch (`underload/harness/src/server/tool-settings.ts`, R3).
//!
//! WHAT THIS MODULE OWNS
//! ---------------------
//! ONE deny list per database root, the settings counter the `PATCH {root}/tools/{id}` route quotes,
//! and the live reads the three consumers share:
//!
//!   * [`ToolSettings::enabled`] - what [`crate::tools::ToolRegistry::is_declared`] filters a
//!     request's declarations with, what [`crate::tools::ToolRegistry::execute`] refuses a MODEL
//!     call with, and what the store's discovery pool answers `forbidden` for
//!     (`harness.ts` `isToolGloballyDisabled` / `globalDisableReason` / `globalDisableDiscoveryReason`);
//!   * [`ToolSettings::disabled`] - the writer's sorted view, used by `PATCH {root}/tools/{id}`;
//!   * [`ToolSettings::revision`] - the counter that route answers with.
//!
//! WHY A PROCESS-STATIC TABLE KEYED BY ROOT
//! ----------------------------------------
//! TypeScript stores this value on the one `SessionStore` a runtime owns and hands the same live
//! object to every harness it builds. This crate's `ToolRegistry` is constructed once per runtime
//! (`src/runtime.rs` `build_runtime`) and is not rebuilt by a switch, so the live value must live
//! outside both the registry and the store: the table below is that shared provider. It is keyed by
//! the NORMALIZED database root, which is what keeps two servers (and two tests) isolated while a
//! switch still reaches an already-running session on its next request. The durable copy is the
//! document's `toolSettings` member (`persistence::TOOL_SETTINGS_MEMBER`), read once per root on
//! first use.
//!
//! PIECES PORTED VERBATIM
//! ----------------------
//!   * an empty deny list is stored as an ABSENT member, never `{ "disabled": [] }`
//!     (`tool_settings_member_value`);
//!   * a stored name is trimmed, de-duplicated and sorted, and a stale name is never an error
//!     (`persistence.ts:1517-1540`);
//!   * every listed name is switchable - core tools included - and the default is ENABLED
//!     (`tool-settings.ts` "EVERY NAME IS SWITCHABLE" / "the default is ENABLED in every direction").

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};

use crate::persistence;

/// One root's switch state: the deny list, the accepted-switch counter, and whether the document
/// has been read into memory yet.
#[derive(Debug, Default)]
struct ToolSwitchState {
    /// The deny list, a set because the only question asked of it is `contains`.
    disabled: BTreeSet<String>,
    /// `toolSettings.revision()` (`tool-settings.ts`): ONE bump per ACCEPTED switch, including one
    /// that restates the current value (`api.ts:2250-2252`).
    revision: u64,
    /// Seeded exactly once per process and root, from the document's `toolSettings` member.
    seeded: bool,
}

/// The per-root switch table, created on first use.
///
/// The mutex is a leaf: no caller holds it while taking the store lock or any host lock, so the
/// documented `host -> store` order cannot invert through this module.
static TOOL_SWITCHES: OnceLock<Mutex<BTreeMap<(bool, PathBuf), ToolSwitchState>>> = OnceLock::new();

fn tool_switches() -> &'static Mutex<BTreeMap<(bool, PathBuf), ToolSwitchState>> {
    TOOL_SWITCHES.get_or_init(|| Mutex::new(BTreeMap::new()))
}

/// The deny list the durable document states for one root, normalized exactly as the TS reader
/// normalizes it (`persistence.ts:1517-1540`).
///
/// A missing document (an ephemeral root or a fresh deployment) and a member this build cannot parse
/// both mean "nothing is denied": the document would already have failed its own load
/// (`persistence::validate_document`), so a value that reaches here is a hand edit and a stale name
/// is never fatal.
fn read_disabled_names(root: &Path) -> BTreeSet<String> {
    let Ok(Some(database)) = persistence::read_harness_database(root) else {
        return BTreeSet::new();
    };

    let Some(member) = database.extra.get(persistence::TOOL_SETTINGS_MEMBER) else {
        return BTreeSet::new();
    };

    persistence::normalize_tool_settings(member)
        .ok()
        .flatten()
        .and_then(|record| record.disabled)
        .map(|names| names.into_iter().collect())
        .unwrap_or_default()
}

/// Runs `read` under the table lock. Durable roots seed from `state.json`; memory roots start with
/// an empty switch set and never call the persistence reader. The boolean is part of the key so a
/// durable path and a memory naming hint with the same text cannot share switch state.
fn with_state<T>(root: &Path, memory: bool, read: impl FnOnce(&mut ToolSwitchState) -> T) -> T {
    // Keep the memory registration alive until the table guard is released. Its Drop prunes this
    // table, so holding it here also makes concurrent eviction safe.
    let _memory_root = memory.then(|| crate::runtime::RuntimeRoot::from_path(root));
    let mut table = tool_switches()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let key = if memory {
        crate::package_root::normalize_lexically(root)
    } else {
        root.to_path_buf()
    };
    let state = table.entry((memory, key)).or_default();

    if !state.seeded {
        state.disabled = if memory {
            BTreeSet::new()
        } else {
            read_disabled_names(root)
        };
        state.seeded = true;
    }

    read(state)
}

/// Path-only API adapters recover the root's memory representation from the runtime registry.
fn is_memory_root(root: &Path) -> bool {
    crate::runtime::RuntimeRoot::from_path(root).is_memory()
}

/// Prunes only the memory switch entry. A durable entry at the same naming hint is untouched.
pub(crate) fn evict_memory(root: &Path) {
    let key = crate::package_root::normalize_lexically(root);
    tool_switches()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .remove(&(true, key));
}

fn enabled_for(root: &Path, name: &str, memory: bool) -> bool {
    with_state(root, memory, |state| !state.disabled.contains(name))
}

/// Whether one tool is enabled for EVERY session on this deployment
/// (`toolEnablementOf(name)`, `tool-settings.ts` "everything is enabled unless it is listed").
#[must_use]
pub fn enabled(root: &Path, name: &str) -> bool {
    enabled_for(root, name, is_memory_root(root))
}

fn revision_for(root: &Path, memory: bool) -> u64 {
    with_state(root, memory, |state| state.revision)
}

/// The counter one `PATCH {root}/tools/{id}` answers with (`toolSettings.revision()`).
#[must_use]
pub fn revision(root: &Path) -> u64 {
    revision_for(root, is_memory_root(root))
}

fn set_enabled_for(root: &Path, name: &str, enabled: bool, memory: bool) -> (Vec<String>, u64) {
    with_state(root, memory, |state| {
        if enabled {
            state.disabled.remove(name);
        } else {
            state.disabled.insert(name.to_owned());
        }

        // An idempotent write still bumps: the counter counts ACCEPTED switches, not changes.
        state.revision += 1;

        (state.disabled.iter().cloned().collect(), state.revision)
    })
}

/// Applies one switch to the LIVE value and answers the sorted deny list plus the new revision.
///
/// The caller owns durability: the route writes the document under the store lock AFTER this call,
/// because a failed write must not roll the live value back (`api.ts:2224-2227`: "the sessions
/// already honour it and a rollback would claim a failure the running conversations did not have").
#[must_use]
pub fn set_enabled(root: &Path, name: &str, enabled: bool) -> (Vec<String>, u64) {
    set_enabled_for(root, name, enabled, is_memory_root(root))
}

fn disabled_for(root: &Path, memory: bool) -> Vec<String> {
    with_state(root, memory, |state| {
        state.disabled.iter().cloned().collect()
    })
}

/// The sorted deny list in force for one root, seeded from the document on first use.
#[must_use]
pub fn disabled(root: &Path) -> Vec<String> {
    disabled_for(root, is_memory_root(root))
}

/// A deployment switch handle, carried by [`crate::tools::Options`] so the registry can answer
/// `isToolGloballyDisabled` WITHOUT knowing about the durable document or the REST route.
///
/// `None` means "this registry is not attached to a database root": the library default, a unit
/// test's bare catalogue, and every run whose deployment has no store. Such a handle allows every
/// name, which is the pre-R3 behaviour byte for byte (`harness.ts` "Absent provider => nothing is
/// disabled").
#[derive(Clone, Debug, Default)]
pub struct ToolSettings {
    root: Option<PathBuf>,
    /// `false` for the durable path-backed handle, `true` for an explicitly memory-only handle.
    memory: bool,
}

impl ToolSettings {
    /// The handle for one database root. `root` is normalized by the caller (`build_runtime` does),
    /// so the same deployment never creates two table entries for one directory.
    #[must_use]
    pub fn at(root: impl Into<PathBuf>) -> Self {
        Self {
            root: Some(root.into()),
            memory: false,
        }
    }

    /// The handle for an independent memory runtime. The path is only a cache/naming hint: reads
    /// start empty and never touch `state.json`, while writes remain live for this runtime only.
    #[must_use]
    pub(crate) fn memory(root: impl Into<PathBuf>) -> Self {
        Self {
            root: Some(root.into()),
            memory: true,
        }
    }

    /// Whether this deployment may reach one tool. A handle with no root allows everything.
    #[must_use]
    pub fn enabled(&self, name: &str) -> bool {
        self.root
            .as_deref()
            .is_none_or(|root| enabled_for(root, name, self.memory))
    }

    /// The settings-store counter, or `0` for a handle with no root.
    #[must_use]
    pub fn revision(&self) -> u64 {
        self.root
            .as_deref()
            .map_or(0, |root| revision_for(root, self.memory))
    }

    /// The sorted deny list, empty for a handle with no root.
    #[must_use]
    pub fn disabled(&self) -> Vec<String> {
        self.root
            .as_deref()
            .map(|root| disabled_for(root, self.memory))
            .unwrap_or_default()
    }

    /// Applies one switch and answers `(sorted deny list, revision)`.
    ///
    /// # Errors
    ///
    /// The blank-name refusal (`tool-settings.ts` `setEnabled` rejects a blank name with 400 before
    /// mutating). An unknown name is the ROUTE's 404, not this store's: only a caller that can see
    /// the catalogue can decide it.
    pub fn set_enabled(&self, name: &str, enabled: bool) -> Result<(Vec<String>, u64), String> {
        let trimmed = name.trim();

        if trimmed.is_empty() {
            return Err("A tool switch requires a non-empty tool name.".to_owned());
        }

        let Some(root) = self.root.as_deref() else {
            // A handle with no durable root cannot persist a decision, and silently accepting one
            // would claim a switch the next read would not see. The runtime always wires a root, so
            // this is the library/test posture and an explicit refusal is the honest answer.
            return Err("This deployment has no tool-settings store.".to_owned());
        };

        Ok(set_enabled_for(root, trimmed, enabled, self.memory))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Two roots never see each other's deny list, and an absent document seeds an empty set.
    #[test]
    fn the_switch_is_per_root_and_defaults_to_enabled() {
        let base = crate::package_root::repo_root()
            .join("Temp")
            .join("typecrate-discovery")
            .join(format!("settings-{}", std::process::id()));
        let first = base.join("first");
        let second = base.join("second");

        let _ = std::fs::remove_dir_all(&base);
        std::fs::create_dir_all(&first).expect("a fixture root");
        std::fs::create_dir_all(&second).expect("a fixture root");

        assert!(enabled(&first, "shell"));
        assert_eq!(revision(&first), 0);

        let (denied, first_revision) = set_enabled(&first, "shell", false);

        assert_eq!(denied, vec!["shell".to_owned()]);
        assert_eq!(first_revision, 1);
        assert!(!enabled(&first, "shell"));
        assert!(enabled(&second, "shell"), "the other root is untouched");
        assert_eq!(revision(&second), 0);

        // An idempotent switch still bumps, and re-enabling clears the name.
        let (denied, second_revision) = set_enabled(&first, "shell", false);

        assert_eq!(denied, vec!["shell".to_owned()]);
        assert_eq!(second_revision, 2);
        assert_eq!(set_enabled(&first, "shell", true).0, Vec::<String>::new());
        assert!(enabled(&first, "shell"));

        let _ = std::fs::remove_dir_all(&base);
    }

    /// The handle's no-root posture is "everything allowed", never a silent switch.
    #[test]
    fn a_rootless_handle_allows_every_name_and_refuses_a_write() {
        let settings = ToolSettings::default();

        assert!(settings.enabled("anything"));
        assert_eq!(settings.revision(), 0);
        assert_eq!(settings.disabled(), Vec::<String>::new());
        assert!(settings.set_enabled("shell", false).is_err());
        assert!(settings.set_enabled(" ", true).is_err());
    }
}
