//! The durable harness database, v2: the shard tree (`<root>/harness/index.json` +
//! `<root>/harness/sessions/<id>/session.json` + `<root>/harness/sessions/<id>/threads/<tid>.json`)
//! plus the sibling agent overlay (`<root>/harness/agents.json`).
//!
//! TypeScript origin: `packages/underload/harness/src/server/persistence.ts`. That file is the
//! schema of record: every struct below mirrors one of its exported types, field for field, in
//! the order it WRITES them, because a Rust-written document must stay readable by the TS
//! server and vice versa.
//!
//! WHAT IS PERSISTED (`persistence.ts:1-36`, the v2 header)
//! -------------------------------------------------------
//! ONE logical document across a small directory tree: `index.json` (version, savedAt, registry,
//! `deleted`?, the three operator settings blocks, and `sessions: [{ id, ordinal }]`), one
//! `session.json` per session (exactly the session record, except every `core.threads[]` row
//! carries NO `messages`), one `threads/<tid>.json` per transcript (`{ version, sessionId, id,
//! messages }`), and `events.jsonl` co-located in the same session directory (./journal.ts).
//! The IN-MEMORY model is untouched - [`HarnessDatabase`] is still one graph - and
//! [`read_harness_database`] / [`write_harness_database`] are the shard boundary.
//!
//! THE V1 STANCE (`persistence.ts:30-33`, the design decision of this port)
//! ------------------------------------------------------------------------
//! The v1 single-file `state.json` is deliberately NEVER read, migrated, rewritten, renamed or
//! deleted. On a root carrying v1 files this store starts EMPTY beside them - exactly the
//! TypeScript posture - and the v1 bytes are left in place for an older build to still open.
//! [`legacy_database_note`] states the fact for a host that asks; [`state_file_path`] remains
//! only so the stance itself can be pinned.
//!
//! ORDERED COMMIT (`persistence.ts:68-96`, `commitShards` at `:3386-3449`)
//! -----------------------------------------------------------------------
//! Every shard is its own commit unit (staging + fsync + same-directory rename), and the commit
//! is ORDERED: thread shards first, then the session record that indexes them, then `index.json`
//! LAST, and the shards the new document no longer names LAST of all ([`erase_vanished_shards`]).
//! A crash window therefore leaves an EXTRA file the index does not name (ignored on read) rather
//! than a file the index names going missing - the index is the commit point, so a mid-sequence
//! failure leaves a consistent committed prefix with NO index bump.
//!
//! SECRETS ARE NEVER WRITTEN (`:20-26`)
//! ------------------------------------
//! `HarnessSessionSettingsRecord` and `HarnessGlobalSettingsRecord` hold `baseURL`/`model` and
//! nothing else BY CONSTRUCTION - there is no key field to set. A document that carries one is
//! refused rather than quietly stripped, mirroring `:889-893` and `:1186-1188`: silently
//! dropping a foreign writer's credential would hide the defect that put it there.
//!
//! ATOMIC WRITE (`persistence.ts:68-76`, `commitHarnessFile` at `:2458-2522`)
//! --------------------------------------------------------------------------
//! EVERY shard is one commit unit: write the shard's full payload to a staging file in the
//! SHARD'S OWN directory (`<name>.<owner>.<seq>.tmp`), fsync it, then rename over the canonical
//! name. The canonical file is never unlinked first, so a crash leaves either the old complete
//! shard or the new one. Writes are synchronous, which also serializes them. Windows adds a
//! second problem the TS writer never sees: a rename onto a file another handle still holds fails
//! with `ERROR_SHARING_VIOLATION`, so the commit retries a bounded number of times and always
//! removes its staging file.
//!
//! STATED DIVERGENCE - NO DIGEST SKIP GATE: `persistence.ts:3469-3486` (`commitShardIfChanged`)
//! skips a shard whose bytes did not change (sha256 + a size/mtime witness). This port REWRITES
//! every shard on every commit instead: the bytes are identical either way, the failure prefix is
//! identical, and v1's self-heal (an out-of-band edit is reverted by the next save) is kept for
//! free. The skip is an optimization whose witness bookkeeping is the next wave's, not this one's.
//!
//! FAILURE POLICY (`:63-69`)
//! -------------------------
//! An unknown version, malformed JSON, or a structurally invalid document is an error naming
//! the file. Nothing is reset or deleted: a silent clean slate would let a corrupt file
//! masquerade as "no sessions".
//!
//! TOLERANCE (`persistence.ts` has none of this explicitly, but every reader there defaults an
//! absent optional)
//! -------------------------------------------------------------------------------------------
//! Every record carries a `#[serde(flatten)] extra` catch-all and `#[serde(default)]` on every
//! optional/collection field, and NO record uses `deny_unknown_fields`. That is what lets a
//! document written by a newer TS build round-trip through this server without losing the
//! fields this build does not model. Field-level REASONS for a bad shape come from
//! [`validate_document`] (which walks the raw document and prints the TS sentence), never from
//! serde, so an operator sees the same diagnostic on both servers.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::contract::{
    self, AgentRank, AgentResultReference, HarnessAttachment, HarnessEvent, HarnessPrefixTurn,
    HarnessUsage,
};
use crate::error::ApiError;
use crate::events;
use crate::labels;

/// Bumped only when the on-disk document becomes incompatible (`persistence.ts:208-223`). The
/// core snapshot carries its own version; this one gates the server-owned envelope, and a
/// mismatch is an error, never a migration guess.
///
/// V2 IS THE SHARD SPLIT (`persistence.ts:212-215`): a version-1 reader walking this tree would
/// find an empty `sessions` list in `index.json` and report "no sessions" - exactly the silent
/// clean slate this gate exists to refuse. A v1 `state.json` beside it is NOT migrated (see the
/// module header's stance).
pub const HARNESS_DATABASE_VERSION: u32 = 2;

/// The namespace below the supplied database root (`persistence.ts:228`). This package owns
/// exactly one child directory and never writes at the root itself.
pub const HARNESS_DATABASE_DIR: &str = "harness";

/// The v1 single-file document (`persistence.ts:230-235`). v2 does NOT write, read, rename or
/// delete it: it survives only as the artifact an operator (or an older build) can still recover,
/// which is why the constant stays and [`legacy_database_note`] names it when it is found with no
/// v2 index beside it.
pub const HARNESS_DATABASE_FILE: &str = "state.json";

/// The v2 document header (`persistence.ts:243`): the only file whose absence means "first run".
pub const HARNESS_INDEX_FILE: &str = "index.json";

/// One session's record file (`persistence.ts:244`), inside `sessions/<id>/`.
pub const HARNESS_SESSION_FILE: &str = "session.json";

/// The per-transcript shard directory (`persistence.ts:245`), inside `sessions/<id>/`.
pub const HARNESS_THREAD_DIRECTORY: &str = "threads";

/// The durable global agent overlay, a sibling of `index.json` (`persistence.ts:3597`).
pub const HARNESS_AGENT_FILE: &str = "agents.json";

/// The journal namespace beside the checkpoint (`journal.ts:104`) - and since the v2 split the
/// session shard directory ITSELF (`persistence.ts:246`
/// `HARNESS_SESSION_DIRECTORY = HARNESS_JOURNAL_DIRECTORY`): a session's checkpoint shards, its
/// transcripts and its `events.jsonl` live in one footprint.
pub const HARNESS_SESSIONS_DIR: &str = "sessions";

/// What a `core.threads[]` row gets when the transcript file its row names is not there
/// (`persistence.ts:2737-2755` `HARNESS_MISSING_THREAD_TRANSCRIPT`). A STRING deliberately: the
/// tolerance downstream explains a broken transcript, an empty array would be silent data loss,
/// and a throw would refuse every OTHER session in the tree.
pub const HARNESS_MISSING_THREAD_TRANSCRIPT: &str = "the thread transcript file is missing";

/// The synthetic tool result a call that never finished gets (`persistence.ts:1273`
/// `INTERRUPTED_TOOL_RESULT_TEXT`). The text says the run stopped, so neither the model nor a
/// reader can mistake it for a successful result.
pub const INTERRUPTED_TOOL_RESULT_TEXT: &str =
    "The harness stopped while this tool call was running.";

/// The session-level explanation of an interrupted run (`sessions.ts:704-705`
/// `INTERRUPTED_MESSAGE`). A turn-level interruption and a session-level one are different
/// sentences, so both constants exist rather than one being overloaded.
pub const INTERRUPTED_TURN_MESSAGE: &str = "The previous run was interrupted by a server restart; it was not replayed. Review the recorded events before continuing.";

/// Marks the synthetic call id of an orphaned tool result (`<turnId>:interrupted-result:<n>`,
/// see [`interrupted_result_call_id`]).
pub const INTERRUPTED_RESULT_MARKER: &str = "interrupted-result";

/// The label the repair gives a result that had no call (brief: `kind: "interrupted_result"`).
/// The recorded event union in `contract::HarnessEvent` is closed and carries no `kind` field,
/// so the marker is reported through [`interrupted_result_call_id`] (whose prefix a reader can
/// test) and this constant; see the note in `knowledge.md`.
pub const INTERRUPTED_RESULT_KIND: &str = "interrupted_result";

/// The staging-file prefix of the checkpoint (`persistence.ts:1454-1457`).
const STAGING_SUFFIX: &str = ".tmp";

/// How many times a Windows sharing violation is retried before the write is reported. The
/// failure is real either way; the retry only covers the sub-second window in which an
/// antimalware or indexer handle is still attached to the canonical file.
const WRITE_ATTEMPTS: usize = 8;

/// Per-attempt backoff, in milliseconds. Bounded and tiny: the store treats a failed commit as
/// a 500, so a long stall would be worse than the failure it is trying to avoid.
const WRITE_BACKOFF_MS: [u64; WRITE_ATTEMPTS] = [0, 2, 5, 10, 20, 40, 80, 160];

/// Post-increment staging suffix, unique per process and write, so a stale staging file from a
/// crashed write is never reused (`persistence.ts:1405-1414` `createHarnessStagingSequence`).
static STAGING_SEQUENCE: AtomicU64 = AtomicU64::new(0);

// ---------------------------------------------------------------------------
// Path accessors (`persistence.ts:2673-2702`, `:3599-3600`, `journal.ts:432-433`)
// ---------------------------------------------------------------------------

/// `<root>/harness` - the directory this package owns (`HarnessPersistence.directory`).
#[must_use]
pub fn state_dir(root: &Path) -> PathBuf {
    root.join(HARNESS_DATABASE_DIR)
}

/// `<root>/harness/state.json` - the v1 single-file store's path. This module never reads,
/// writes, renames or deletes it anymore; the accessor stays so the v1 stance can be pinned
/// (and so a host can point an OLDER build at the file this store leaves beside its tree).
#[must_use]
pub fn state_file_path(root: &Path) -> PathBuf {
    state_dir(root).join(HARNESS_DATABASE_FILE)
}

/// `<root>/harness/index.json` - the v2 document header (`HarnessPersistence.file`).
#[must_use]
pub fn index_file_path(root: &Path) -> PathBuf {
    state_dir(root).join(HARNESS_INDEX_FILE)
}

/// `<root>/harness/agents.json` (`harnessAgentFileOf`, `persistence.ts:3599-3600`).
#[must_use]
pub fn agent_file_path(root: &Path) -> PathBuf {
    state_dir(root).join(HARNESS_AGENT_FILE)
}

/// `<root>/harness/sessions` - the journal root AND the v2 session-shard root (`journal.ts:432`
/// joins `root/sessions/<sessionId>` for one session's directory).
#[must_use]
pub fn sessions_dir(root: &Path) -> PathBuf {
    state_dir(root).join(HARNESS_SESSIONS_DIR)
}

/// `<root>/harness/sessions/<id>` - ONE session's whole footprint (`harnessSessionDirectoryOf`,
/// `persistence.ts:2673-2674`): its `session.json`, its `threads/` tree and its `events.jsonl`.
/// The id is the directory NAME, so every caller that composes it from a document-read id goes
/// through [`session_shard_name`] first (the grammar is what stops `eraseVanishedShards` from
/// deleting a tree outside this namespace).
#[must_use]
pub fn session_dir_path(root: &Path, session_id: &str) -> PathBuf {
    sessions_dir(root).join(session_id)
}

/// `<root>/harness/sessions/<id>/session.json` (`harnessSessionFileOf`, `persistence.ts:2676-2677`).
#[must_use]
pub fn session_file_path(root: &Path, session_id: &str) -> PathBuf {
    session_dir_path(root, session_id).join(HARNESS_SESSION_FILE)
}

/// `<root>/harness/sessions/<id>/threads` (`harnessThreadDirectoryOf`, `persistence.ts:2679-2680`).
#[must_use]
pub fn threads_dir_path(root: &Path, session_id: &str) -> PathBuf {
    session_dir_path(root, session_id).join(HARNESS_THREAD_DIRECTORY)
}

/// `<root>/harness/sessions/<id>/threads/<tid>.json` (`harnessThreadFileOf`,
/// `persistence.ts:2701-2702`). Grammar-checked by [`thread_shard_name`] before composition on
/// every path a document-read id takes.
#[must_use]
pub fn thread_file_path(root: &Path, session_id: &str, thread_id: &str) -> PathBuf {
    threads_dir_path(root, session_id).join(format!("{thread_id}.json"))
}

// ---------------------------------------------------------------------------
// Path grammar (`persistence.ts:252-274`, `harnessThreadShardName` / `harnessSessionShardName`)
// ---------------------------------------------------------------------------

/// `true` when `id` is a generated host-thread id (`HARNESS_THREAD_ID_PATTERN`,
/// `persistence.ts:259`: `/^thread-[1-9][0-9]*$/`). Hand-mirrored letter-for-letter: the prefix
/// is literal, then a NON-ZERO first digit, then digits only. Every id the store mints satisfies
/// it; the check is for FOREIGN bytes read back from a document.
#[must_use]
pub fn thread_id_is_grammar_ok(id: &str) -> bool {
    let Some(rest) = id.strip_prefix("thread-") else {
        return false;
    };

    let mut chars = rest.chars();

    match chars.next() {
        // `[1-9]` - the first digit is never zero (`thread-0` is not a generated id).
        Some(first) if first.is_ascii_digit() && first != '0' => {}
        _ => return false,
    }

    chars.all(|character| character.is_ascii_digit())
}

/// `true` when `id` is exactly one safe path segment (`HARNESS_SESSION_ID_PATTERN`,
/// `persistence.ts:274`: `/^[A-Za-z0-9][A-Za-z0-9._-]*$/`). Deliberately WIDER than the thread
/// grammar: a session id is whatever the record reader accepted, and v1 documents exist with ids
/// this server did not mint. What the LAYOUT requires is a leading alphanumeric (which alone
/// rules out `.`, `..` and every `../..` form) and then only characters safe in a file name on
/// every platform. Every id the store mints is a uuid, which satisfies it.
#[must_use]
pub fn session_id_is_grammar_ok(id: &str) -> bool {
    let mut chars = id.chars();

    match chars.next() {
        Some(first) if first.is_ascii_alphanumeric() => {}
        _ => return false,
    }

    chars.all(|character| character.is_ascii_alphanumeric() || matches!(character, '.' | '_' | '-'))
}

/// The thread-shard file name, grammar-checked because the id IS the name
/// (`harnessThreadShardName`, `persistence.ts:2638-2647`): an id read back from a hand-edited
/// `session.json` could otherwise address a path outside the session directory.
///
/// # Errors
///
/// [`ApiError::bad_request`] naming the id, with the reference's sentence.
pub fn thread_shard_name(id: &str) -> Result<String, ApiError> {
    if !thread_id_is_grammar_ok(id) {
        return Err(ApiError::bad_request(format!(
            "{id}: A thread shard name must be a generated host thread id (\"thread-<n>\"); \
             \"{id}\" cannot be stored as a file."
        )));
    }

    Ok(format!("{id}.json"))
}

/// The `sessions/<id>` segment, grammar-checked because the id IS the directory name
/// (`harnessSessionShardName`, `persistence.ts:2656-2665`). Throws rather than joins: at the
/// call sites that matter (`read_harness_database`) the caller wraps it in the fatal
/// `index.json` shape error, and everywhere else the id is the only useful thing the message
/// can name - a traversal id reaches `eraseVanishedShards`, which deletes RECURSIVELY.
///
/// # Errors
///
/// [`ApiError::bad_request`] naming the id, with the reference's sentence.
pub fn session_shard_name(id: &str) -> Result<String, ApiError> {
    if !session_id_is_grammar_ok(id) {
        return Err(ApiError::bad_request(format!(
            "{id}: A session directory name must be one safe path segment \
             (\"[A-Za-z0-9][A-Za-z0-9._-]*\"); \"{id}\" cannot be stored as a file."
        )));
    }

    Ok(id.to_string())
}

// ---------------------------------------------------------------------------
// Records (`persistence.ts:111-309`)
// ---------------------------------------------------------------------------

/// Serializable view of one registry entry: `HarnessPresetRecord` (`persistence.ts:111-129`),
/// i.e. a preset WITHOUT its factory.
///
/// `template`/`live` are internal replay hints (`:107-110`); they are stored so a restart can
/// reproduce the same factory kind. This Rust port has no factories (the live harness is a
/// later stage), so both fields are carried as opaque data and survive a round trip.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HarnessPresetRecord {
    pub name: String,
    pub title: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub requires_endpoint: bool,
    /// THE ENTRY AGENT (routing) - the durable replacement for `primary` (`persistence.ts:286`).
    ///
    /// TS declares this REQUIRED and refuses a row without it; this port keeps it `Option` so a
    /// pre-rank document written by an older build still RESTORES (see [`Self::primary`] for the
    /// rule). A row this crate writes always carries the key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entry: Option<String>,
    /// THE RANK MAP (authority): agent id -> A-Z letter (`persistence.ts:294`), stored RESOLVED -
    /// every member of `agents` is keyed, because the registry fills the gaps with the kernel's own
    /// rule at WRITE time (`toolbox.ts` `resolveRosterRanks`). That is what makes it part of the
    /// EXECUTABLE definition the harness is rebuilt from: an operator's rank decision survives a
    /// restart instead of being re-derived.
    ///
    /// OPTIONAL HERE, where TS makes it required: a row written before the rank pass carries no
    /// `ranks` key at all, and refusing it would refuse a store that loads fine today. The reader
    /// derives the map with the kernel's rule-1 default (entry `A`, every other member one rank
    /// below), which is the exact statement the legacy `primary`/`subagents` pair made.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ranks: Option<BTreeMap<String, AgentRank>>,
    /// LEGACY (`primary`, `persistence.ts:281-285`): the pre-rank spelling of the entry agent.
    ///
    /// TS refuses a row that still carries it (`readPresetRecord` -> `requireNoLegacyRosterKeys`).
    /// This port reads it, and a row this crate writes never carries it again: `to_record` emits the
    /// new spelling and clears both legacy keys, so a legacy document is UPGRADED by the first save
    /// after restore rather than refused.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub primary: Option<String>,
    /// LEGACY (`subagents`): the pre-rank delegation allowlist, read as a rank statement - entry
    /// above, every name here one rank below - and dropped on the next write.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subagents: Option<Vec<String>>,
    #[serde(default)]
    pub agents: Vec<String>,
    #[serde(default)]
    pub tools: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub environment_tools: Option<Vec<String>>,
    /// The operator's custom-agent instruction map (`persistence.ts:153` `customAgents`, an
    /// agent id -> text map exactly like the three maps above it, restored by `readStringMap` at
    /// `:611-613` and written at `:631`).
    ///
    /// ADDITIVE: absent means "this preset has no custom agents", and a TS preset written before
    /// the field existed stays absent on a round trip. A harness DEFINITION never writes it — the
    /// registry's create/PATCH surface has no custom-agent input — so in practice it only appears
    /// inside a saved session's own `preset` copy, which is why an uplifter that ignored it would
    /// drop a restarted session's invented agents out of the roster.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub custom_agents: Option<BTreeMap<String, String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_models: Option<BTreeMap<String, String>>,
    /// THE HARNESS-WIDE DEFAULT MODEL (T6, `persistence.ts:309-314`): the baseline every member
    /// without an explicit `agent_models` entry inherits.
    ///
    /// ADDITIVE and written only when the definition sets one, so every registry row and every
    /// frozen session saved before T6 keeps its exact pre-T6 key set - and a harness whose default
    /// was CLEARED writes no key rather than an empty string. It is EXECUTABLE state like the map
    /// above it: `presetFromRecord` hands it back to the definition, which is what keeps a restored
    /// session's agents on the baseline they were built with.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_instructions: Option<BTreeMap<String, String>>,
    /// R2's third map (`persistence.ts:131`): agent id -> CSS hex color, written only when the
    /// entry carries one, and read back with the same absent-means-empty rule (`registry.ts:793`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_colors: Option<BTreeMap<String, String>>,
    /// PER-AGENT PRESET HISTORY (U6, `persistence.ts:334`): agent id -> that member's complete
    /// ordered band of seeded `system` / `user` / `assistant` turns.
    ///
    /// ADDITIVE and written only when the map carries a key, so every registry row and every frozen
    /// session saved before U6 keeps its exact pre-U6 key set. It is EXECUTABLE state in the same
    /// sense as the four maps above it: the band is what the harness seeds a member's transcript
    /// with, so a band that did not survive a restart would silently change the transcript the model
    /// reads on turn one.
    ///
    /// ONE shape rule the reader must honour: an EMPTY band keeps its key (`{ "writer": [] }` is the
    /// statement "this member seeds no history"), so the non-empty gate is on the MAP, never on a
    /// band (`registry.ts:1016-1018`, `descriptor.ts:133-135`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_prefixes: Option<BTreeMap<String, Vec<HarnessPrefixTurn>>>,
    #[serde(default)]
    pub builtin: bool,
    #[serde(default)]
    pub editable: bool,
    /// `'live' | 'scripted' | 'flaky'` when present (`:127`, validated in `readPresetRecord`
    /// at `:481-486`). Kept as a `String` so a future spelling survives the round trip.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub template: Option<String>,
    /// The metadata a scripted template adopts when an executable patch upgrades it (`:128`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub live: Option<Value>,
    /// Unknown keys, preserved verbatim (`:509-527` builds the record from a validator, which
    /// would silently drop anything a newer build added).
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// Provider settings MINUS the credential (`HarnessSessionSettingsRecord`, `persistence.ts:134-137`).
/// Only these two fields are durable; `baseURL` decides whether the environment key may be
/// re-attached on restore.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HarnessSessionSettingsRecord {
    /// TS spells this `baseURL` - capital `URL` - which `rename_all = "camelCase"` would not
    /// produce, so the field is renamed explicitly (`persistence.ts:134-137`). `baseUrl` stays
    /// accepted as an alias for tolerance.
    #[serde(rename = "baseURL", alias = "baseUrl")]
    pub base_url: String,
    pub model: String,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// The operator's GLOBAL provider defaults, credential-free (`HarnessGlobalSettingsRecord`,
/// `persistence.ts:255-258`). Either field may appear alone, because the writer builds it as a
/// partial and a reset deletes one key rather than the whole map (`:1183-1186`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HarnessGlobalSettingsRecord {
    /// `baseURL`, capital `URL`, exactly as `sessions.ts databaseRecord` writes it.
    #[serde(rename = "baseURL", alias = "baseUrl")]
    pub base_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// The persisted shape of the operator's PLUGIN setting overrides (`HarnessPluginSettingsRecord`,
/// `persistence.ts:296`): plugin name -> setting key -> value.
///
/// Modeled as `Map<String, Value>` because `serde_json::Map` only implements `Serialize` /
/// `Deserialize` / `Clone` for the `Map<String, Value>` shape, so a nested
/// `Map<String, Map<String, Value>>` would not compile. The INVARIANT is what the type alias cannot
/// state: every member is itself an OBJECT whose values are the three JSON scalars a descriptor can
/// declare. The loader enforces that shape before anything reads it
/// ([`validate_document`]'s `pluginSettings` pass), and [`crate::plugins`] is the only other writer.
///
/// ONLY overrides, never defaults. Each built-in declares its own default in the catalogue
/// (`src/plugins.rs`, the port of the generated `src/plugin/manifest.ts`), so a release that moves a
/// default moves it for every deployment with no migration in this file, and a plugin with no entry
/// means "nothing has ever been changed about it". `null` is NOT stored: a reset DROPS the key,
/// which is the same fact in one fewer byte and keeps `values(plugin)` free of "explicitly nothing"
/// states. `Map`, not `BTreeMap`, because the writer emits CATALOGUE order with each plugin's keys
/// in DECLARED order (`plugins.ts snapshot`), and a documented key order is what makes a saved diff
/// reviewable.
pub type HarnessPluginSettingsRecord = Map<String, Value>;

/// The tool NAMES the operator switched off, deployment-wide (`persistence.ts:328`
/// `HarnessToolSettingsRecord`, the `toolSettings` member at `:390`).
///
/// A DENY list, exactly as the TypeScript states it: "everything is enabled unless it is listed",
/// so the document carries only the exceptions and a deployment that never opened the Tools pane
/// stores nothing. Names only - a stored name may legitimately stop existing between builds, so it
/// is never checked against this build's catalogue (`persistence.ts:1512-1514`).
///
/// A1 NOTE ON CUSTODY: `persistence.rs` owns this record's SHAPE (validation, normalization, and
/// the `disabled` list's sorted-set spelling), while `crate::api::tools` owns the live value and the
/// read-modify-write that puts the member into the document, because `Store` has no field for it
/// yet. See the module comment there for the one-line follow-up that moves custody into the store.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HarnessToolSettingsRecord {
    /// The disabled names, in the writer's canonical sorted order. An empty list is stored as an
    /// ABSENT member, never as `{ "disabled": [] }` (`persistence.ts:1538-1540`), so a load-save
    /// round trip of a hand-edited file lands on the same bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disabled: Option<Vec<String>>,
}

/// The document's `toolSettings` member name (`persistence.ts:390`).
pub const TOOL_SETTINGS_MEMBER: &str = "toolSettings";

/// Reads and NORMALIZES one `toolSettings` value the way the TypeScript reader does
/// (`persistence.ts:1517-1540`): shape-gate, then de-duplicate, trim, drop blanks, and sort, with
/// an empty result reported as ABSENT.
///
/// The sorted set is not cosmetic: the writer emits a sorted list, so "load then save" is only
/// byte-stable when the read lands on that order first.
///
/// # Errors
///
/// The first structural refusal, as the TS sentence - a non-object slot, an unknown field inside
/// it, or a `disabled` that is not an array of strings.
/// `validate_document` raises the same three on a whole-document pass.
pub fn normalize_tool_settings(value: &Value) -> Result<Option<HarnessToolSettingsRecord>, String> {
    let Some(entry) = value.as_object() else {
        return Err("The harness database toolSettings must be an object.".to_string());
    };

    // `Object.keys(entry).filter(key => key !== "disabled")` (`persistence.ts:1523-1528`). The
    // document is parsed with `preserve_order`, so the offenders are named in the order the file
    // states them, exactly like `Object.keys`.
    let unknown: Vec<&String> = entry
        .keys()
        .filter(|key| key.as_str() != "disabled")
        .collect();

    if !unknown.is_empty() {
        let names: Vec<&str> = unknown.iter().map(|name| name.as_str()).collect();

        return Err(format!(
            "The harness database toolSettings has unknown field(s): {}. Only \"disabled\" is defined.",
            names.join(", ")
        ));
    }

    let Some(raw) = entry.get("disabled") else {
        // `if (entry.disabled === undefined) return undefined;` - an explicit `{}` states nothing.
        return Ok(None);
    };

    let Some(names) = raw.as_array() else {
        return Err(
            "The harness database toolSettings.disabled must be an array of strings.".to_string(),
        );
    };

    let mut disabled: Vec<String> = Vec::with_capacity(names.len());

    for (index, entry) in names.iter().enumerate() {
        // `requireStringArray` (`persistence.ts:1533`): every element must be a string.
        let Some(name) = entry.as_str() else {
            return Err(format!(
                "The harness database toolSettings.disabled[{index}] must be a string."
            ));
        };

        let name = name.trim().to_string();

        // Blanks are dropped, and a name already listed is not listed twice (`:1534-1536`).
        if !name.is_empty() && !disabled.contains(&name) {
            disabled.push(name);
        }
    }

    // `.sort((left, right) => left.localeCompare(right))` - a plain byte order here, which is what
    // `deleted` and the plugin map already normalize to in this port.
    disabled.sort();

    Ok((!disabled.is_empty()).then_some(HarnessToolSettingsRecord {
        disabled: Some(disabled),
    }))
}

/// The JSON this port writes for a deny list (`persistence.ts:1562`): the member VALUE, or `None`
/// when the list is empty, because the writer never emits `{ "disabled": [] }`.
#[must_use]
pub fn tool_settings_member_value(disabled: &[String]) -> Option<Value> {
    let mut names: Vec<String> = disabled.to_vec();

    names.retain(|name| !name.trim().is_empty());
    names.sort();
    names.dedup();

    if names.is_empty() {
        return None;
    }

    Some(Value::Object(Map::from_iter([(
        "disabled".to_owned(),
        Value::Array(names.into_iter().map(Value::String).collect()),
    )])))
}

/// One trusted-catalogue agent profile as the GLOBAL override layer records it
/// (`HarnessAgentRecord`, `persistence.ts:280-287`). A record stores ONLY what the operator
/// changed plus the retirement flag - never a copy of the catalogue text - so a restart replays
/// decisions, not prompts.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HarnessAgentRecord {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instruction: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub guidelines: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retired: Option<bool>,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// One persisted unreadable transcript (`HarnessInvalidThreadRecord`, `persistence.ts:143-153`).
/// `messages` is the raw, unvalidated value EXACTLY as submitted, because it is the user's
/// broken text and normalising it here would destroy the thing being shown.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HarnessInvalidThreadRecord {
    #[serde(default)]
    pub error: String,
    /// `unknown` in TS: kept as a `Value` so an object, an array, or a bare string all survive.
    #[serde(default)]
    pub messages: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// The frozen harness definition a session reports (`HarnessDescriptorRecord`).
///
/// This is `HarnessDescriptor` as `persistence.ts:403-429` (`readDescriptor`) validates it and
/// as `protocol.ts:261-301` declares it: the scalar and list fields are typed, and `coreTools`
/// / `agentModels` / `agentInstructions` stay OPTIONAL because they are emitted only when the
/// card actually carries something (`descriptor.ts:95-106`), so an untouched card keeps its
/// exact pre-feature shape.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HarnessDescriptorRecord {
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub requires_endpoint: bool,
    /// THE ENTRY AGENT (routing) - `protocol.ts:399`. Optional for the same tolerant-read reason the
    /// preset record states it (`persistence.ts:281-286`): a session frozen before the rank pass
    /// carries `primary`/`subagents` here instead, and this port restores it. A definition this crate
    /// freezes always writes the new spelling.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entry: Option<String>,
    /// THE RANK MAP (authority) - `protocol.ts:400`, stored RESOLVED like the preset record's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ranks: Option<BTreeMap<String, AgentRank>>,
    /// LEGACY: see [`HarnessPresetRecord::primary`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub primary: Option<String>,
    /// LEGACY: see [`HarnessPresetRecord::subagents`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subagents: Option<Vec<String>>,
    #[serde(default)]
    pub agents: Vec<String>,
    #[serde(default)]
    pub tools: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub core_tools: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_models: Option<BTreeMap<String, String>>,
    /// THE HARNESS-WIDE DEFAULT MODEL (T6, `protocol.ts:412-419`): the FROZEN baseline the session
    /// was created with. Emitted only when the definition set one, under the same non-empty rule as
    /// `agent_models`, so a session frozen before T6 restores with no key at all and keeps the
    /// historical `settings.model` fallback.
    ///
    /// This copy is the CREATION-TIME statement: no session write ever rewrites it, so a later
    /// registry PATCH moves future sessions only and a `model: null` reset restores exactly this
    /// value (`api-reads.ts:1546`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_instructions: Option<BTreeMap<String, String>>,
    /// R2's third map (`persistence.ts:538-540`, `protocol.ts:301`): agent id -> CSS hex color.
    /// Stored only when the card carries one, so a session frozen before colors existed restores
    /// with no key at all (`descriptor.ts:117-119`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_colors: Option<BTreeMap<String, String>>,
    /// U6's fourth map (`protocol.ts:443-453`): agent id -> that member's seeded band, as FROZEN at
    /// creation. This is the UNTOUCHED definition statement, and the copy a `null` prefix patch
    /// restores from - no session write ever rewrites it (`api.ts:4476-4479`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_prefixes: Option<BTreeMap<String, Vec<HarnessPrefixTurn>>>,
    #[serde(default)]
    pub builtin: bool,
    #[serde(default)]
    pub editable: bool,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// One steered submit recorded on the turn that owned the running thread
/// (`SessionSteerRecord`, `protocol.ts:224-246`).
///
/// NOT `contract::SteerRecord`: that one is the bounded WIRE row (`prompt_preview` /
/// `prompt_chars`), this one is the durable audit entry with the verbatim `prompt`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SteerRecord {
    /// The submit's own durable identity (`protocol.ts:225-233`); optional because a document
    /// written before the field existed has no key and the fold derives one for it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(default)]
    pub at: u64,
    #[serde(default)]
    pub prompt: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub references: Option<Vec<AgentResultReference>>,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// One recorded event inside `session.turns[].events[]`, as the recorder wrote it
/// (`protocol.ts:252-273` `SessionTurnEvent = HarnessEvent & { lane?: number }`).
///
/// WHY THE STAMP IS THE STORE'S, NOT THE RUNTIME'S
/// ----------------------------------------------
/// `HarnessEvent` is what a harness REPORTS, and a harness has no idea what a context bar is. The
/// lane is a property of the CONVERSATION the event arrived in, and the recorder is the only step
/// that knows both (`sessions.ts:7925-7936`), so the number is written at record time, read LIVE
/// from the thread's `contextLane` — never cached at turn start, because a mid-run increment (a
/// compaction) has to take effect on the very next event for one turn's bar to show both rows.
///
///   - ABSENT means lane 0 and a lane of 0 is never written, so every event recorded before lanes
///     existed — and every event of a conversation that never compacted — keeps its exact recorded
///     bytes (`Temp/fixtures/harness/lane-compaction/durable/events.*.jsonl` index 0 has no key,
///     index 1 onwards carries one);
///   - it rides INSIDE the event object, LAST, which is what `#[serde(flatten)]` produces: the
///     flattened event's own keys first, then `lane`. The journal envelope nests this value under
///     its `event` key verbatim (`journal.ts`), and the reader keeps events opaque (`persistence.ts`),
///     so a restart replays the SAME lanes and the display fold reproduces the same rows
///     (`turn-projector.ts:1435 laneOfEvent` is the only reader of the stamp);
///   - it reaches the verbatim events page too (`api-reads.ts:456-493 turnEventRowsOf` copies the
///     record, and the spec's `HarnessEvent` object is OPEN, so the extra key is contract-valid —
///     see [`TurnEventRow`]);
///   - it is NEVER a key of a block patch, so a segment can only change lanes by being removed and
///     re-minted (`turn-display.ts ContextBlockPatch`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SessionTurnEvent {
    /// The event itself, verbatim, and the map the stamp rides in.
    #[serde(flatten)]
    pub event: HarnessEvent,
    /// The conversation's lane counter when this event was recorded (`LaneStamp` writes it only when
    /// it is non-zero).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lane: Option<u64>,
}

impl SessionTurnEvent {
    /// An event with no lane stamp — the shape every session that never moved a lane holds.
    #[must_use]
    pub fn new(event: HarnessEvent) -> Self {
        Self { event, lane: None }
    }

    /// An event stamped with the lane it was recorded on.
    ///
    /// [`LaneStamp`] decides whether the stamp is written, so passing `Some(0)` here and passing
    /// `None` produce the SAME bytes, which is the point: a reader that reports 0 and a reader
    /// that reports nothing make the same statement.
    #[must_use]
    pub fn with_lane(event: HarnessEvent, lane: Option<u64>) -> Self {
        Self {
            event,
            lane: LaneStamp::of(lane),
        }
    }
}

/// Turns a bare event list into the stored record form (`SessionTurnEvent`), with no lane stamps.
///
/// A repair, a test, or a driver that mints events by hand is stating history that was never
/// recorded on a lane, and this is the honest spelling of that: no stamp, so the reader reports
/// lane 0 and the fold paints row 0.
#[must_use]
pub fn turn_events(events: Vec<HarnessEvent>) -> Vec<SessionTurnEvent> {
    events.into_iter().map(SessionTurnEvent::new).collect()
}

/// The lane-stamp rule, spelled once: 0 and absent are the SAME statement
/// (`protocol.ts:268-273`, `sessions.ts:7933`, and `api.ts:4890` on the way out).
///
/// A writer that emitted `"lane": 0` would change every historical session's bytes on the first
/// save after this field existed, and a reader that filled in 0 would make `laneWritten` — the
/// evidence that a stamp was actually recorded — impossible to tell apart from a lane-0 default
/// (`Temp/fixtures/harness/lane-compaction/lane-evidence.json` records the two separately for
/// exactly that reason).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LaneStamp;

impl LaneStamp {
    /// The value to WRITE for a lane, or `None` when nothing should be written.
    #[must_use]
    pub fn of(lane: Option<u64>) -> Option<u64> {
        lane.filter(|lane| *lane != 0)
    }

    /// The lane a document REPORTS: the stamp it carries, or 0 when it carries none.
    #[must_use]
    pub fn read_as(lane: Option<u64>) -> u64 {
        lane.unwrap_or(0)
    }
}

/// One task submitted to a session, as the server recorded it (`SessionTurn`,
/// `protocol.ts:122-207`; validated by `persistence.ts:533-671`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionTurn {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub index: u64,
    /// The trimmed task text the harness received, not the raw request body.
    #[serde(default)]
    pub prompt: String,
    /// The persistent thread that owns this turn (`protocol.ts:127-132`); absent for a legacy
    /// `/messages` turn, which keeps its recorded shape byte-identical.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<String>,
    /// The conversation's agent-prefixed display label recorded WITH the turn (`:133-141`);
    /// validated against [`labels::AGENT_REFERENCE_LABEL_PATTERN`] on load.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_label: Option<String>,
    /// The display lane the turn STARTED on (`protocol.ts:149-165` `lane?`).
    ///
    /// 0 is never written: absence already means lane 0, which keeps every session that never moved
    /// a lane byte-identical to what this crate wrote before the field existed. The recorder stamps
    /// it from the conversation's live `contextLane` at the moment the turn starts
    /// (`sessions.ts:8871-8874` reads `contextLaneOf` THERE and `:8953` writes the field only when
    /// it is non-zero; a refused-before-start turn copies the lane it was handed,
    /// `:6727-6774`), and the projector pairs it with the lane stamped on each event to decide which
    /// stacked row of the context bar a prompt, a steer, or an answer is painted on
    /// (`turn-projector.ts:1441 laneOfTurn`, `:1449 laneFieldsOf`).
    ///
    /// The position is the TS write order (`persistence.ts:806-839`, and `:879-893` for a turn
    /// refused before it started): between `threadLabel` and `references`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lane: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub references: Option<Vec<AgentResultReference>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attachments: Option<Vec<HarnessAttachment>>,
    /// A `SessionTurnStatus` string, kept untyped so an unknown spelling is a validation
    /// message (`sessions[i].turns[j].status is not a known turn status.`) and not a
    /// deserialization failure that hides which field broke.
    #[serde(default)]
    pub status: String,
    /// Absent while `queued`; always set once the turn is running or terminal (`:158-160`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<u64>,
    #[serde(default)]
    pub updated_at: u64,
    /// Every event observed while the turn ran, in emission order (`:161`). Stored verbatim.
    ///
    /// The element is [`SessionTurnEvent`], not a bare [`HarnessEvent`], because the recorder stamps
    /// a display lane INSIDE the event object (`protocol.ts:273`), and the projector replays these
    /// very events after a restart to rebuild the turn display (`turn-projector.ts:1435 laneOfEvent`).
    /// A bare `HarnessEvent` here would deserialize the stamp away, and a post-compaction segment
    /// would paint back on row 0. The verbatim events page carries the stamp for the same reason
    /// ([`contract::TurnEventRow`]); anything that only wants the event itself maps through
    /// `.event`.
    #[serde(default)]
    pub events: Vec<SessionTurnEvent>,
    /// Epoch milliseconds parallel to `events`: entry i is when `events[i]` was recorded
    /// (`:162-167`). Optional so an older recorded turn stays valid.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_times: Option<Vec<u64>>,
    /// The turn's token tally, summed by the server from every per-request `usage` event
    /// (`:168-173`). Absent means "no request reported any", which is NOT a zero-spend turn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<HarnessUsage>,
    /// The bounded steered-submit audit ring (`:174-181`; at most
    /// [`contract::MAX_STEER_RECORDS`] entries, enforced by `readSteerRecords`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub steers: Option<Vec<SteerRecord>>,
    /// The UNBOUNDED text archive of every accepted steer (`:182-206`). Entries are
    /// `{ id, at, prompt, threadId? }` and stay opaque here: the projector owns their fold, and
    /// the only rule the loader enforces is a non-blank `id` (`persistence.ts:682-717`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub steer_texts: Option<Vec<Value>>,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// One restorable session (`HarnessSessionRecord`, `persistence.ts:157-250`).
///
/// `preset` and `definition` are FROZEN copies of the creation-time metadata, so restoring does
/// not depend on the live registry still matching (`:155-156`). Field order follows the stage
/// brief, which is the TS write order modulo the three fields TS appends last (`title`,
/// `sessionAgents`) - JSON objects are unordered, so this changes only byte layout.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HarnessSessionRecord {
    #[serde(default)]
    pub id: String,
    /// Preset name as the session reported it (`SessionSnapshot.harness`).
    #[serde(default)]
    pub harness: String,
    #[serde(default)]
    pub preset: HarnessPresetRecord,
    #[serde(default)]
    pub definition: HarnessDescriptorRecord,
    #[serde(default)]
    pub settings: HarnessSessionSettingsRecord,
    /// The session's display title (`:164-169`); absent means "no title" and stays absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// A `SessionStatus` string (`idle` | `running` | `error`), validated in
    /// [`validate_document`] rather than by serde so the message names the field.
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub created_at: u64,
    #[serde(default)]
    pub updated_at: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    #[serde(default)]
    pub turns: Vec<SessionTurn>,
    /// Ids of the pending (queued) turns, in FIFO order; references into `turns` (`:175-176`).
    #[serde(default)]
    pub queue: Vec<String>,
    /// The next turn INDEX high-water mark (`:177-181`); the loader derives it from the
    /// recorded turns when absent, so an old file stays readable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_sequence: Option<u64>,
    /// `turnId -> { code: occurrence }` label seeds (`:182-185`). Opaque: the projector owns
    /// the counters, and this map only has to survive the round trip unchanged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label_seeds: Option<Value>,
    /// Highest label occurrence ever minted per code (`:186-194`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label_high_water: Option<Value>,
    /// Stable agent-prefixed conversation labels by thread id (`:195-197`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_labels: Option<BTreeMap<String, String>>,
    /// The per-code high-water that keeps a deleted conversation's name retired (`:198`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_label_high_water: Option<BTreeMap<String, u64>>,
    /// Invocation id recorded by each THREAD turn's root run, keyed by turn id (`:199-202`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_invocations: Option<BTreeMap<String, String>>,
    /// The system-instruction text each turn's agents actually ran with, keyed by turn id
    /// (`:203-218`; `TurnInstructionSource[]` per turn). Opaque by design: an absent field
    /// means "no recorded source", and the fold then emits NO system block.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_instruction_sources: Option<Value>,
    /// Every invocation observed in a persistent conversation, `invocationId -> threadId`
    /// (`:219-222`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub invocation_threads: Option<BTreeMap<String, String>>,
    /// Conversations whose stored transcript could not be read, keyed by thread id (`:224-231`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub invalid_threads: Option<BTreeMap<String, HarnessInvalidThreadRecord>>,
    /// The plugin failures this session recorded, oldest first (`SessionRecord.pluginDiagnostics`,
    /// `protocol.ts:631-635`; read by `persistence.ts:1221-1258`, written at `:1335`).
    ///
    /// WHY A CONTAINER THAT CANNOT BREAK A SESSION
    /// -------------------------------------------
    /// The read pass is TOLERANT on purpose: `persistence.ts:1224-1257` filters out an entry that is
    /// not an object, drops a blank `kind`/`owner`/`message`, clamps `at` to 0, and keeps the NEWEST
    /// [`MAX_PLUGIN_DIAGNOSTICS`] entries. A malformed diagnostic is an operational footnote, and it
    /// would be a bad trade for one plugin's bad log line to make the whole session unreadable.
    ///
    /// The field is ADDITIVE: absent means "no plugin has failed in this session", and a session
    /// written before the feature round-trips without it. Entries stay opaque JSON because the plugin
    /// host owns their shape; what the store does enforce is the entry rule and the cap.
    ///
    /// It is read back into the session RESOURCE when non-empty (`api-reads.ts:241-256`), and never
    /// into a plugin row (`api.ts:2735-2763`): a per-plugin problem belongs to the session's log, and
    /// the one surface that can show it is the session's own problem list.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plugin_diagnostics: Option<Vec<Value>>,
    /// THIS SESSION'S OWN plugin-setting overrides, in exactly the shape the process-level
    /// [`HarnessPluginSettingsRecord`] uses (`HarnessSessionRecord.pluginSettings`,
    /// `sessions.ts:4128-4146`; read by `persistence.ts:1840-1877`).
    ///
    /// WHY THE SESSION HAS ITS OWN COPY (the R4 copy-down): a new session is seeded with the process
    /// store's overrides at creation, and after that only the three session plugin routes write it. So a
    /// `PATCH {root}/plugins/{plugin_id}` changes what a session created AFTER the write starts with and
    /// changes nothing about a session that already exists - and a session's own edit never climbs back
    /// into the template. The durable member is the ONLY record of that per-session delta, which is why
    /// a restart re-seeds from here and never from today's template.
    ///
    /// THE FIELD IS AN OPAQUE `Value`, not the typed map, and that is the tolerance rule rather than
    /// laziness: `persistence.ts:1854-1877` DROPS a non-object block, drops a non-object plugin entry,
    /// and drops a value that is not a finite number / boolean / string, because one hand-edited slot in
    /// one session must not cost the whole store every session it holds. A typed
    /// `Option<HarnessPluginSettingsRecord>` would instead fail at the serde boundary and take the whole
    /// document down (the same reason `labelSeeds` and `turnInstructionSources` are `Value`). The
    /// document-level block keeps the typed shape because ITS reader is strict
    /// ([`validate_document`]'s `pluginSettings` pass).
    ///
    /// ADDITIVE, and deliberately NOT a version bump: absent means "this session has never changed a
    /// plugin setting", the case every document written before the feature has, and the writer omits the
    /// key when the map is empty (`:4140-4146`) — so such a document keeps its exact previous bytes.
    /// [`normalize_session_plugin_settings`] canonicalizes what was read, and
    /// `SessionState::durable_record` re-derives it from the live store on every write, so the in-memory
    /// copy is never what reaches the disk.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plugin_settings: Option<Value>,
    /// The last committed core snapshot (`:232-236`; `HarnessSnapshot` from `types/index.ts`).
    /// Opaque because the core owns that schema; [`repair_interrupted_snapshot`] walks it as
    /// data, exactly as `repairInterruptedToolCalls` does.
    #[serde(default)]
    pub core: Value,
    /// Live per-agent models, recorded beside the snapshot so a PATCH accepted during a run
    /// still survives a restart (`:237-240`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_models: Option<BTreeMap<String, String>>,
    /// The agents bound at session scope by `POST /sessions/{id}/agents` (`:241-249`); values
    /// are trimmed and de-duplicated, because a duplicate entry would report one binding twice.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_agents: Option<Vec<String>>,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// The durable envelope (`HarnessDatabase`, `persistence.ts:289-309`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HarnessDatabase {
    #[serde(default)]
    pub version: u32,
    #[serde(default)]
    pub saved_at: u64,
    #[serde(default)]
    pub registry: Vec<HarnessPresetRecord>,
    /// Names of every re-seedable descriptor the operator deleted: built-in/template, required,
    /// and manifest-supplied cards (`:293-299`). Absent means "no deletions recorded" and is
    /// preserved as absent on a round trip.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deleted: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub global_settings: Option<HarnessGlobalSettingsRecord>,
    /// The operator's per-plugin setting OVERRIDES (`persistence.ts:352`, `sessions.ts:2758-2766`).
    ///
    /// ADDITIVE, and deliberately NOT a version bump: absent means "no plugin setting has ever
    /// been changed" - which is every document written before the plugin uplift - and an absent
    /// field stays absent on a round trip, so a deployment that never opened the Plugins pane keeps
    /// its exact previous document. The declared defaults these values override are NOT stored;
    /// they belong to the catalogue.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plugin_settings: Option<HarnessPluginSettingsRecord>,
    #[serde(default)]
    pub sessions: Vec<HarnessSessionRecord>,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// A conversation held by the server, as the durable roster records it (`SessionThread`,
/// `protocol.ts:415-447`).
///
/// This mirrors the persisted thread record for the store stage: the live roster lives inside
/// `HarnessSessionRecord.core`, and this typed form is what the store materialises when it
/// folds or rewrites one conversation. `messages` is the thread's committed transcript, which
/// is what [`repair_interrupted_snapshot`] pairs tool calls against inside `core`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HarnessThreadRecord {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub agent: String,
    /// `'agent' | 'host'` (`protocol.ts:418`), kept as a string for the same reason turn
    /// status is: an unknown spelling must be a named validation failure.
    #[serde(default)]
    pub origin: String,
    /// W8 vocabulary (`types/index.ts` `HarnessThreadRecord.branchId`): set ONLY on a runtime-only
    /// row that addresses a `threadFork` branch (`harness.ts` `threadRecordOfBranch` /
    /// `branchRosterRows`), and then the branch's own id (`branch-N`), which is ALSO the row's
    /// `id`. It is not redundant: the `branch-N` id shape is a convention, while this key is the
    /// declaration that the row addresses a branch record, so a caller branches on the KEY rather
    /// than matching a prefix. Absent on every real conversation row (the 0012 rule: branch on key
    /// presence). W7b's rows carry the fact through [`SessionState::branch_threads`](crate::store::SessionState::branch_threads);
    /// this field unifies the two carriers, and `create_branch_thread` stamps it. ADDITIVE.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch_id: Option<String>,
    /// `'idle' | 'running' | 'stopped'` (`:419`), plus `'paused'` since W8: the plugin-owned park
    /// at a turn boundary (`HarnessThreadStatus`, `types/index.ts:5137`) - the store's own
    /// `pause_thread` already writes it, and a TypeScript-written document round-trips it.
    #[serde(default)]
    pub status: String,
    /// W8 vocabulary (`types/index.ts` `HarnessThreadRecord.stopReason`): WHY this thread's LAST
    /// run ended short of its conclusion - a member of [`STOP_REASONS`](crate::store::threads::STOP_REASONS).
    ///
    /// PRESENT EXACTLY WHEN that run stopped early, and the writer CLEARS it when the conversation
    /// starts a fresh turn (`note_run_start`), because the reason belongs to the run that ended.
    /// PRESENCE IS KEYED TO THE EXIT, NOT TO THE STATUS: an interrupted run normally comes to rest
    /// at `idle`, so `idle` + `stopReason` is the normal shape of "cut short, waiting for its next
    /// turn". Nothing may infer a halt from the marker alone - readers gate on `status` first
    /// (W8b's `threadSend` resumption rule requires `'stopped'` AND a member of
    /// [`RESUMABLE_STOP_REASONS`](crate::store::threads::RESUMABLE_STOP_REASONS)). Absent means
    /// "never ran" or "its last run concluded". DURABLE on purpose: the one fact a cancelled run
    /// must not lose across a restart. ADDITIVE - a document written before the field restores with
    /// its exact prior meaning.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_reason: Option<String>,
    /// W8 vocabulary (`HarnessThreadRecord.inactive`): the SOFT-DELETE marker W8b's `threadDelete`
    /// writes. Only `true` is ever written by the reference's reader contract (a `false` on disk is
    /// accepted and normalized to absent); this build's writer (W8b) marks with `Some(true)`.
    /// ADDITIVE, and inert until W8b: the roster gates and the read gate both read it today, and
    /// nothing writes it yet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inactive: Option<bool>,
    /// W8 vocabulary (`HarnessThreadRecord.inactiveAt`): when the row was marked inactive, epoch
    /// milliseconds. NOT required to travel with `inactive` (the reference validates it as an
    /// integer >= 0 independently). ADDITIVE.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inactive_at: Option<u64>,
    /// Creation order, monotonic per session (`:420-421`).
    #[serde(default)]
    pub sequence: u64,
    /// The persistent parent thread - a delegated child links to its caller (`:422-423`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_thread_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    /// The conversation's CURRENT context-lane counter (`SnapshotThread.contextLane`,
    /// `types/index.ts:447-461`; validated by `core/snapshot.ts:714-732`).
    ///
    /// This is DURABLE fold state, not a wire field: `harness-api.ts:1670-1704` publishes no lane on
    /// a conversation row or resource, and `api-reads.ts` never reads it, so a client learns the lane
    /// only through the turn displays it projects. It is the counter the recorder stamps on each
    /// event and the turn start (`sessions.ts:2745 contextLaneOf`), which is why it has to survive a
    /// restart: the store materializes it from `core.threads[].contextLane` on restore and writes it
    /// back into that snapshot, and a restarted conversation that forgets it would paint a
    /// post-compaction turn's prompt back on row 0.
    ///
    /// 0 is never written (`snapshot.ts:714-732` drops it, and `persistence.ts:1201` refuses a
    /// negative or fractional number with `core.threads[].contextLane must be an integer >= 0.`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_lane: Option<u64>,
    /// The thread's committed transcript, a detached copy (`:443-446`).
    #[serde(default)]
    pub messages: Vec<crate::contract::HarnessMessage>,
    /// The transcript write revision the store carries alongside the roster entry. Absent for a
    /// document written before the transcript editor existed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transcript_revision: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_invocation_id: Option<String>,
    /// The invocation this thread is running right now (`:425`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub invocation_id: Option<String>,
    /// EVERY invocation id observed in this thread, oldest first (`:428-437`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub invocation_ids: Option<Vec<String>>,
    /// W8 vocabulary (`HarnessThreadRecord.epoch`, W19/W22): the RUN-KEY discriminator that travels
    /// with the invocation stamp - the process that minted `invocationId` in the reference, and in
    /// THIS crate (no process-epoch constant exists here) a per-thread monotonic counter string,
    /// bumped by `note_run_start` at every run start. A stated divergence with a reason: the
    /// reference's value is constant within a process and distinguishes process GENERATIONS, while
    /// this one distinguishes consecutive RUNS of the same thread - the store's only witness for
    /// which run a transcript row belongs to. Absent means "never ran" (or a pre-W8 document), and
    /// a reader must treat that as "the producer said nothing", never as a mismatch. ADDITIVE.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub epoch: Option<String>,
    /// The result blocks this thread's turns consume (`:438`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub references: Option<Vec<AgentResultReference>>,
    /// Persistent threads those blocks belong to - a reference EDGE, never ownership (`:439-442`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connected_thread_ids: Option<Vec<String>>,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

// ---------------------------------------------------------------------------
// Validation and normalization (`persistence.ts:362-1250`)
// ---------------------------------------------------------------------------

/// The five turn statuses `readTurn` accepts (`persistence.ts:537`).
pub const TURN_STATUSES: [&str; 5] = ["queued", "running", "done", "error", "cancelled"];

/// The three session statuses `readSessionRecord` accepts (`persistence.ts:901`).
pub const SESSION_STATUSES: [&str; 3] = ["idle", "running", "error"];

/// The three preset template spellings `readPresetRecord` accepts (`persistence.ts:483`).
pub const PRESET_TEMPLATES: [&str; 3] = ["live", "scripted", "flaky"];

/// Validates a parsed document the way `readHarnessDatabase` does (`persistence.ts:1122-1250`),
/// in the SAME order: version first (a future/older document must not be interpreted with
/// today's field meanings), then the two array gates, then per-record field rules, then the
/// additive collections, then duplicate session ids.
///
/// Returns the TS sentence on failure; the callers wrap it with the file path and their own
/// prefix, exactly as `HarnessPersistence.load` does (`:1568-1574`).
///
/// WHY A RAW-DOCUMENT PASS INSTEAD OF SERDE
/// ----------------------------------------
/// `readTurn` / `readSessionRecord` / `readPresetRecord` report the offending PATH on every
/// refusal (`sessions[3].turns[1].threadLabel must be a conversation label such as "RR1".`).
/// serde's message would name a different field, in a different wording, and would lose the
/// "which session" context an operator needs.
///
/// # Errors
///
/// The first structural refusal found, as the TS sentence.
pub fn validate_document(document: &Value) -> Result<(), String> {
    let Some(root) = document.as_object() else {
        return Err("The harness database must be an object.".to_string());
    };

    // `requireNumber(record.version, 'The harness database version')` + the equality gate
    // (`:1124-1130`).
    let version = require_document_number(root.get("version"), "The harness database version")?;

    if version != f64::from(HARNESS_DATABASE_VERSION) {
        return Err(format!(
            "Unsupported harness database version {}; this server reads version {}.",
            format_number(version),
            HARNESS_DATABASE_VERSION
        ));
    }

    if !root.get("registry").is_some_and(Value::is_array) {
        return Err("The harness database registry must be an array.".to_string());
    }

    if !root.get("sessions").is_some_and(Value::is_array) {
        return Err("The harness database sessions must be an array.".to_string());
    }

    for (index, entry) in root["registry"]
        .as_array()
        .expect("checked")
        .iter()
        .enumerate()
    {
        validate_preset_value(entry, &format!("registry[{index}]"))?;
    }

    // T5 deleted names (`:1150-1171`): an absent field stays absent; a present one must be an
    // array of non-blank strings. Values are NOT checked against the shipped catalogue, because a
    // tombstone may name a built-in/template, required, or manifest descriptor this build no longer
    // supplies.
    if let Some(deleted) = root.get("deleted") {
        let Some(names) = deleted.as_array() else {
            return Err(
                "The harness database deleted must be an array of harness names.".to_string(),
            );
        };

        for (index, entry) in names.iter().enumerate() {
            let Some(name) = entry.as_str() else {
                return Err(format!("deleted[{index}] must be a string."));
            };

            if name.trim().is_empty() {
                return Err(format!("deleted[{index}] must not be blank."));
            }
        }
    }

    // T16 global settings (`:1189-1228`): an `apiKey` key is REFUSED, not dropped.
    if let Some(settings) = root.get("globalSettings") {
        let Some(entry) = settings.as_object() else {
            return Err("The harness database globalSettings must be an object.".to_string());
        };

        if entry.contains_key("apiKey") {
            return Err(
                "The harness database globalSettings must not contain an API key.".to_string(),
            );
        }

        let mut stated = false;

        for key in ["baseURL", "model"] {
            if let Some(value) = entry.get(key) {
                let text = value.as_str().unwrap_or_default().trim();

                if text.is_empty() {
                    return Err(format!(
                        "The harness database globalSettings.{key} must not be blank."
                    ));
                }

                stated = true;
            }
        }

        if !stated {
            return Err(
                "The harness database globalSettings must carry at least one of baseURL or model."
                    .to_string(),
            );
        }
    }

    // T10 (R4) plugin settings (`persistence.ts:1302-1352`): STRICT about shape, LENIENT about
    // identity.
    //
    //   - OPTIONAL in both directions: an absent field stays absent, so a document from a
    //     deployment that never opened the Plugins pane keeps its exact previous shape;
    //   - the map must be an object of objects, and every value must be one of the three JSON
    //     scalars a descriptor can declare. A nested object or an array is corruption of the NAMED
    //     slot and fails the load, exactly like every other field of this document;
    //   - plugin NAMES and KEY NAMES are deliberately NOT checked against this build's catalogue -
    //     the same rule `deleted` follows above. A saved override may name a plugin this build
    //     stopped shipping or will ship again later, and `plugins::PluginSettingsStore::restore`
    //     decides what is still meaningful;
    //   - an empty map (or a map whose only entries are empty) normalizes to ABSENT in
    //     `normalize_database`, because the writer never emits `{}`: gating here is what keeps a
    //     load-save round trip byte-stable.
    if let Some(settings) = root.get("pluginSettings") {
        let Some(entries) = settings.as_object() else {
            return Err("The harness database pluginSettings must be an object.".to_string());
        };

        for (plugin, raw) in entries {
            let Some(inner) = raw.as_object() else {
                return Err(format!(
                    "The harness database pluginSettings.{plugin} must be an object."
                ));
            };

            for (key, value) in inner {
                let label = format!("The harness database pluginSettings.{plugin}.{key}");

                // The three scalars a descriptor can declare. Anything else - an object, an array,
                // or a `null` (which a RESET never persists, so it can only be a hand edit) - is
                // corruption of the NAMED slot.
                //
                // TypeScript has one more refusal here, `must be a finite number`, for a JSON
                // number that overflows to `Infinity`. `serde_json` maps such a literal to `Null`
                // while PARSING (`Number::from_f64` refuses a non-finite value), so this port
                // reports the same bad slot through the scalar sentence one step earlier. Every
                // shape the reference suite pins - a nested object, an array, a `null` - produces
                // the identical message in both builds.
                if !matches!(value, Value::Number(_) | Value::Bool(_) | Value::String(_)) {
                    return Err(format!(
                        "{label} must be a number, a string, or a boolean; plugin settings hold \
                         JSON scalars only."
                    ));
                }
            }
        }
    }

    // R3 global tool switch (`persistence.ts:1507-1540`), same discipline as the block above and
    // in one fewer dimension:
    //   - OPTIONAL in both directions - a deployment that never touched the Tools pane keeps its
    //     exact previous document;
    //   - STRICT about shape: the slot must be an object, it may name only `disabled`, and
    //     `disabled` must be an array of strings. A wrong shape is corruption of a named slot and
    //     fails the load; a stale NAME is not corruption, so names are never checked against this
    //     build's catalogue;
    //   - normalization (de-dup, trim, drop blanks, sort, empty to absent) lives in
    //     [`normalize_tool_settings`], which is the reader the API layer uses.
    if let Some(settings) = root.get(TOOL_SETTINGS_MEMBER) {
        normalize_tool_settings(settings)?;
    }

    let mut seen: Vec<&str> = Vec::new();

    for (index, entry) in root["sessions"]
        .as_array()
        .expect("checked")
        .iter()
        .enumerate()
    {
        let label = format!("sessions[{index}]");
        validate_session_value(entry, &label)?;

        // Duplicate ids would make the store's Map keep only one session (`:1231-1238`).
        let id = entry
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .trim();

        if seen.contains(&id) {
            return Err(format!(
                "The harness database lists session \"{id}\" more than once."
            ));
        }

        seen.push(id);
    }

    require_document_number(root.get("savedAt"), "The harness database savedAt")?;

    Ok(())
}

/// `readPresetRecord`'s template gate (`persistence.ts:481-486`) plus the object gate.
fn validate_preset_value(value: &Value, label: &str) -> Result<(), String> {
    let Some(record) = value.as_object() else {
        return Err(format!("{label} must be an object."));
    };

    if let Some(template) = record.get("template")
        && !template.is_null()
    {
        let spelling = template.as_str().unwrap_or_default();

        if !PRESET_TEMPLATES.contains(&spelling) {
            return Err(format!(
                "{label}.template must be \"live\", \"scripted\" or \"flaky\" when present."
            ));
        }
    }

    Ok(())
}

/// The per-session gates `readSessionRecord` runs (`persistence.ts:885-1118`): the credential
/// refusal, the known-status gates, the queue join, the core record, the label grammar, the
/// steer bound, and the session-agent name rules.
fn validate_session_value(value: &Value, label: &str) -> Result<(), String> {
    let Some(record) = value.as_object() else {
        return Err(format!("{label} must be an object."));
    };

    // ONE deliberate absence: a session's `pluginSettings` block gets NO pass here. The document-level
    // block is strict (`validate_document`'s `pluginSettings` arm prints the offending slot) because a
    // malformed TEMPLATE is a deployment defect worth naming, while a malformed per-session slot is one
    // hand edit in one conversation. TS reads the session copy tolerantly for that reason
    // (`persistence.ts:1854-1877`, "tolerant: a non-object block is dropped"), and
    // [`normalize_session_plugin_settings`] is this port's half of that read - refusing here would lose
    // every session in the document to save one map.

    // `requireRecord(record.settings, ...)` then the outright refusal of a persisted credential
    // (`:887-893`): it would mean an older/foreign writer stored one, and silently dropping it
    // would hide that defect.
    if let Some(settings) = record.get("settings") {
        let Some(entry) = settings.as_object() else {
            return Err(format!("{label}.settings must be an object."));
        };

        if entry.contains_key("apiKey") {
            return Err(format!("{label}.settings must not contain an API key."));
        }
    }

    // `readDescriptor` requires booleans for the two flags the card is built on (`:416`, `:426`).
    for field in ["requiresEndpoint", "builtin", "editable"] {
        if let Some(definition) = record.get("definition")
            && let Some(definition) = definition.as_object()
            && let Some(flag) = definition.get(field)
            && !flag.is_boolean()
        {
            return Err(format!("{label}.definition.{field} must be a boolean."));
        }
    }

    let status = record.get("status").and_then(Value::as_str);

    if status.is_some_and(|value| !SESSION_STATUSES.contains(&value)) {
        return Err(format!("{label}.status is not a known session status."));
    }

    // Turn-level gates, in `readTurn`'s order (`:533-671`).
    let turns = record.get("turns").and_then(Value::as_array);

    let mut queued: Vec<&str> = Vec::new();

    if let Some(turns) = turns {
        for (index, turn) in turns.iter().enumerate() {
            let turn_label = format!("{label}.turns[{index}]");
            let Some(turn) = turn.as_object() else {
                return Err(format!("{turn_label} must be an object."));
            };

            let Some(turn_status) = turn.get("status").and_then(Value::as_str) else {
                return Err(format!("{turn_label}.status must be a string."));
            };

            if !TURN_STATUSES.contains(&turn_status) {
                return Err(format!("{turn_label}.status is not a known turn status."));
            }

            if turn.get("threadId").is_some_and(|value| {
                value.as_str().map(str::trim) == Some("") || !value.is_string()
            }) {
                return Err(format!("{turn_label}.threadId must not be blank."));
            }

            if let Some(thread_label) = turn.get("threadLabel")
                && labels::agent_label_parts(thread_label.as_str().unwrap_or_default()).is_none()
            {
                return Err(format!(
                    "{turn_label}.threadLabel must be a conversation label such as \"RR1\"."
                ));
            }

            // DISPLAY LANE (`persistence.ts:784-818`). Optional and additive: a document written
            // before lanes exist has no key and restores to lane 0, and the writer never writes a 0,
            // so every pre-lane record keeps its bytes. A corrupt lane DOES fail the load — a lane a
            // renderer cannot sort is worse than no lane, and `ContextBlock.lane` promises an integer
            // >= 0. The PER-EVENT lanes need no rule here: the store never rewrites a recorded event,
            // so a stamped lane replays verbatim, and the projector treats anything that is not an
            // integer >= 1 as "no lane" rather than trusting a hand-edit (`turn-projector.ts:1435`).
            if let Some(lane) = turn.get("lane") {
                let lane = require_document_number(Some(lane), &format!("{turn_label}.lane"))?;

                if lane.fract() != 0.0 || lane < 0.0 {
                    return Err(format!("{turn_label}.lane must be an integer >= 0."));
                }
            }

            if turn.get("events").is_some_and(|events| !events.is_array()) {
                return Err(format!("{turn_label}.events must be an array."));
            }

            if let Some(times) = turn.get("eventTimes") {
                let Some(times) = times.as_array() else {
                    return Err(format!("{turn_label}.eventTimes must be an array."));
                };

                for (position, entry) in times.iter().enumerate() {
                    if !entry.is_number() {
                        return Err(format!(
                            "{turn_label}.eventTimes[{position}] must be a finite number."
                        ));
                    }
                }
            }

            if let Some(steers) = turn.get("steers") {
                let Some(steers) = steers.as_array() else {
                    return Err(format!("{turn_label}.steers must be an array."));
                };

                if steers.len() > contract::MAX_STEER_RECORDS {
                    return Err(format!(
                        "{turn_label}.steers cannot contain more than {} entries.",
                        contract::MAX_STEER_RECORDS
                    ));
                }
            }

            if let Some(texts) = turn.get("steerTexts") {
                let Some(texts) = texts.as_array() else {
                    return Err(format!("{turn_label}.steerTexts must be an array."));
                };

                for (position, entry) in texts.iter().enumerate() {
                    let id = entry
                        .get("id")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .trim();

                    if id.is_empty() {
                        return Err(format!(
                            "{turn_label}.steerTexts[{position}].id must not be blank."
                        ));
                    }
                }
            }

            if turn_status == "queued"
                && let Some(id) = turn.get("id").and_then(Value::as_str)
            {
                queued.push(id);
            }
        }
    }

    // Every queued id must reference a QUEUED turn in this session (`:910-923`): a dangling
    // entry would make the restored `queueDepth` lie about runnable work.
    if let Some(queue) = record.get("queue") {
        let Some(ids) = queue.as_array() else {
            return Err(format!("{label}.queue must be an array of strings."));
        };

        for entry in ids {
            let id = entry.as_str().unwrap_or_default();

            if !queued.contains(&id) {
                let known = turns.is_some_and(|turns| {
                    turns
                        .iter()
                        .any(|turn| turn.get("id").and_then(Value::as_str) == Some(id))
                });

                return Err(if known {
                    format!("{label}.queue names turn \"{id}\", which is not queued.")
                } else {
                    format!("{label}.queue names turn \"{id}\", which is not in this session.")
                });
            }
        }
    }

    // `core` is the snapshot the store restores; only its envelope is this loader's business
    // (`:925-926`) - `core.version` gates the snapshot the same way the document gates itself.
    if let Some(core) = record.get("core") {
        let Some(core) = core.as_object() else {
            return Err(format!("{label}.core must be an object."));
        };

        if core.contains_key("version") && !core["version"].is_number() {
            return Err(format!("{label}.core.version must be a finite number."));
        }
    }

    // R8 label map (`:796-816`): every key a non-blank thread id, every value a label the
    // allocator can emit.
    if let Some(map) = record.get("threadLabels") {
        let Some(entries) = map.as_object() else {
            return Err(format!("{label}.threadLabels must be an object."));
        };

        for (key, value) in entries {
            if key.trim().is_empty() {
                return Err(format!("{label}.threadLabels has a blank thread id key."));
            }

            if labels::agent_label_parts(value.as_str().unwrap_or_default()).is_none() {
                return Err(format!(
                    "{label}.threadLabels.{key} must be a conversation label such as \"RR1\"."
                ));
            }
        }
    }

    // C4 invalid transcripts (`:1010-1041`): `error` is the one field with a hard shape
    // requirement; `messages` is opaque by design.
    if let Some(map) = record.get("invalidThreads") {
        let Some(entries) = map.as_object() else {
            return Err(format!("{label}.invalidThreads must be an object."));
        };

        for (thread_id, entry) in entries {
            let Some(item) = entry.as_object() else {
                return Err(format!(
                    "{label}.invalidThreads.{thread_id} must be an object."
                ));
            };

            if item
                .get("error")
                .is_some_and(|error| error.as_str().is_none())
            {
                return Err(format!(
                    "{label}.invalidThreads.{thread_id}.error must be a string."
                ));
            }
        }
    }

    // T27 session-scoped bindings (`:1067-1086`): a blank entry corrupts the named slot,
    // because a roster member name cannot be blank.
    if let Some(names) = record.get("sessionAgents") {
        let Some(list) = names.as_array() else {
            return Err(format!(
                "{label}.sessionAgents must be an array of strings."
            ));
        };

        for (index, entry) in list.iter().enumerate() {
            if entry.as_str().map(str::trim).unwrap_or_default().is_empty() {
                return Err(format!("{label}.sessionAgents[{index}] must not be blank."));
            }
        }
    }

    Ok(())
}

/// `requireNumber` for the document's own scalars (`persistence.ts:380-386`).
fn require_document_number(value: Option<&Value>, label: &str) -> Result<f64, String> {
    let Some(number) = value.and_then(Value::as_f64) else {
        return Err(format!("{label} must be a finite number."));
    };

    Ok(number)
}

/// Renders a JSON number the way `JSON.stringify` does, so the version refusal quotes the value
/// the file carries (`999`, not `999.0`).
fn format_number(value: f64) -> String {
    if value.fract() == 0.0 && value.abs() < f64::from(u32::MAX) {
        return format!("{}", value as i64);
    }

    value.to_string()
}

/// Applies the normalizations `readHarnessDatabase` performs while decoding (`persistence.ts`
/// `:1056-1086`, `:1158-1171`, `:1199-1227`, `:629-643`, `:796-816`): trims, blank-means-absent,
/// duplicate collapse, and the allocator's canonical label spelling.
///
/// Splitting this from [`validate_document`] keeps the two jobs readable; the rules are the
/// same ones, applied after the shape is known good.
/// The newest diagnostics one session keeps, oldest dropped first (`protocol.ts:626`).
///
/// The cap exists because the journal is DURABLE: a plugin that throws on every turn would otherwise
/// grow `state.json` without bound, and the entries an operator reads are the newest ones. The
/// loader has to honour the SAME bound as the writer, because a journal that grew past the cap on
/// disk — a hand-edit, or a document written by a build with a larger cap — still has to restore to
/// a document this crate can re-write identically.
pub const MAX_PLUGIN_DIAGNOSTICS: usize = 24;

/// The four kinds a diagnostic may carry (`persistence.ts:1230`).
///
/// An UNKNOWN kind is dropped on read, which is the tolerant direction of this field: a diagnostic
/// this build cannot name is one it cannot show, and the entry beside it survives.
pub const PLUGIN_DIAGNOSTIC_KINDS: [&str; 4] = [
    "handler-threw",
    "handler-timed-out",
    "invalid-decision",
    "policy",
];

/// `readSessionRecord`'s plugin-diagnostics pass (`persistence.ts:1227-1259`), as a normalization.
///
/// An entry is kept only when it is an object, its `kind` is one of [`PLUGIN_DIAGNOSTIC_KINDS`], and
/// both `owner` and `message` are strings with a non-blank `message` — those two fields are what make
/// the entry worth reading, so an entry naming neither who failed nor what happened is noise. `at`
/// becomes 0 when it is not a finite number, `event` is kept only when it is a string, and `data`
/// only when it is a non-null object.
///
/// A list whose every entry is filtered out normalizes to ABSENT, not to `[]`: the writer never emits
/// an empty journal, so `[]` on disk would otherwise come back as `[]` and break load -> save byte
/// stability.
#[must_use]
pub fn normalize_plugin_diagnostics(entries: &Option<Vec<Value>>) -> Option<Vec<Value>> {
    let entries = entries.as_ref()?;
    let mut kept: Vec<Value> = Vec::with_capacity(entries.len());

    for entry in entries {
        let Some(entry) = entry.as_object() else {
            continue;
        };

        let kind = entry.get("kind").and_then(Value::as_str).unwrap_or("");

        if !PLUGIN_DIAGNOSTIC_KINDS.contains(&kind) {
            continue;
        }

        let owner = entry.get("owner").and_then(Value::as_str);
        let message = entry.get("message").and_then(Value::as_str);

        let (Some(owner), Some(message)) = (owner, message) else {
            continue;
        };

        if message.trim().is_empty() {
            continue;
        }

        // Field order is the TS write order (`:1244-1253`): at, kind, owner, message, then the two
        // optional keys, each present only when the document carried a usable value.
        let at = entry
            .get("at")
            .and_then(Value::as_f64)
            .filter(|value| value.is_finite())
            .map(|value| value as u64)
            .unwrap_or(0);

        let mut kept_entry = Map::new();
        kept_entry.insert("at".to_owned(), json!(at));
        kept_entry.insert("kind".to_owned(), json!(kind));
        kept_entry.insert("owner".to_owned(), json!(owner));
        kept_entry.insert("message".to_owned(), json!(message));

        if let Some(event) = entry.get("event").and_then(Value::as_str) {
            kept_entry.insert("event".to_owned(), json!(event));
        }

        if entry.get("data").and_then(Value::as_object).is_some() {
            kept_entry.insert(
                "data".to_owned(),
                entry.get("data").cloned().unwrap_or(Value::Null),
            );
        }

        kept.push(Value::Object(kept_entry));
    }

    if kept.is_empty() {
        return None;
    }

    // Newest wins: `:1258` is `kept.slice(-PLUGIN_DIAGNOSTIC_LIMIT)`.
    let start = kept.len().saturating_sub(MAX_PLUGIN_DIAGNOSTICS);

    Some(kept.split_off(start))
}

/// TOLERANT read of one session's `pluginSettings` block (`persistence.ts:1854-1877`).
///
/// Three drops, in this order, none of which may refuse the session:
///   * a block that is absent, `null`, an array, or any other non-object → no block;
///   * a plugin entry that is `null`, an array, or any other non-object → that plugin;
///   * a stored value that is not a finite number, a boolean, or a string → that key.
///
/// Names are NEVER checked against this build's catalogue: `PluginSettingsStore::restore` is what
/// decides whether a plugin or a key still means anything, so a plugin that ships again later gets its
/// stored override back. Keeping the shape check here and the meaning check there is also what keeps a
/// malformed slot from failing the serde boundary and losing every session in the document.
///
/// NORMALIZATION is what makes a load -> save round trip byte-stable: entries are re-emitted in the
/// document's own key order (the writer emits catalogue order, and `serde_json`'s `preserve_order` keeps
/// it), an entry whose values were all dropped disappears, and a block that ends up empty - absent,
/// `{}`, or all-dropped - normalizes to ABSENT, which is exactly what the writer emits for "this session
/// changed nothing".
#[must_use]
pub fn normalize_session_plugin_settings(block: &Option<Value>) -> Option<Value> {
    let entries = block.as_ref()?.as_object()?;

    let mut kept = Map::new();

    for (plugin, raw) in entries {
        let Some(values) = raw.as_object() else {
            continue;
        };

        let mut settings = Map::new();

        for (key, value) in values {
            let keep = match value {
                // `Number.isFinite`: an `Infinity`/`NaN` written by hand would otherwise come back as
                // the value the row paints, and JSON cannot even spell it.
                Value::Number(number) => number.as_f64().is_some_and(f64::is_finite),
                Value::Bool(_) | Value::String(_) => true,
                _ => false,
            };

            if keep {
                settings.insert(key.clone(), value.clone());
            }
        }

        if !settings.is_empty() {
            kept.insert(plugin.clone(), Value::Object(settings));
        }
    }

    (!kept.is_empty()).then(|| Value::Object(kept))
}

fn normalize_database(database: &mut HarnessDatabase) {
    if let Some(deleted) = &database.deleted {
        let mut names: Vec<String> = Vec::with_capacity(deleted.len());

        for entry in deleted {
            let name = entry.trim().to_string();

            if !name.is_empty() && !names.contains(&name) {
                names.push(name);
            }
        }

        database.deleted = Some(names);
    }

    if let Some(settings) = &mut database.global_settings {
        settings.base_url = settings
            .base_url
            .take()
            .map(|value| value.trim().to_string());
        settings.model = settings.model.take().map(|value| value.trim().to_string());
    }

    // T10 plugin settings (`persistence.ts:1341-1349`): an EMPTY plugin map states nothing, so it
    // is not carried forward, and a map whose every entry is empty normalizes to ABSENT. The writer
    // never emits `{}`, so gating here is what makes load -> save byte-stable for a document a
    // hand-edit left an empty slot in.
    if let Some(entries) = &mut database.plugin_settings {
        entries.retain(|_, value| value.as_object().is_some_and(|values| !values.is_empty()));

        if entries.is_empty() {
            database.plugin_settings = None;
        }
    }

    for session in &mut database.sessions {
        // `title`: trim, plus "blank means no title" (`:1056-1062`). The 200-character cap is
        // the WRITER's (`sessions.ts renameSession`) and is deliberately not enforced here -
        // throwing on a long hand-edited name would drop the whole session.
        session.title = session.title.take().map(|value| value.trim().to_string());

        // `pluginDiagnostics` (`persistence.ts:1227-1259`): the tolerant filter + newest-24 cap, run
        // on the DESERIALIZED value so a journal a hand-edit grew past the cap restores to a document
        // this crate can re-write identically. Nothing here can refuse the session.
        session.plugin_diagnostics = normalize_plugin_diagnostics(&session.plugin_diagnostics);

        // R1: the session's OWN plugin overrides, tolerant-read and normalized (see the reader). The
        // store then seeds `SessionState::plugins` from THIS and never from the process store, which is
        // what makes a per-session edit survive a restart while a later template edit does not reach it.
        session.plugin_settings = normalize_session_plugin_settings(&session.plugin_settings);

        if session.title.as_deref().is_some_and(str::is_empty) {
            session.title = None;
        }

        if session.last_error.as_deref().is_some_and(str::is_empty) {
            session.last_error = None;
        }

        // `sessionAgents`: trimmed, blank-rejected (above), duplicates collapsed because they
        // name one binding (`:1070-1086`).
        if let Some(names) = &mut session.session_agents {
            let mut trimmed: Vec<String> = Vec::with_capacity(names.len());

            for entry in names.iter() {
                let name = entry.trim().to_string();

                if !name.is_empty() && !trimmed.contains(&name) {
                    trimmed.push(name);
                }
            }

            *names = trimmed;
        }

        for turn in &mut session.turns {
            turn.prompt = turn.prompt.trim_end().to_string();

            // `threadLabel` is NORMALISED to the allocator's uppercase form (`:641`), never
            // merely accepted, so a persisted `rr3` and a freshly minted `RR3` compare equal.
            if let Some(label) = &turn.thread_label
                && let Some(parts) = labels::agent_label_parts(label)
            {
                turn.thread_label = Some(parts.label);
            }
        }

        if let Some(map) = &mut session.thread_labels {
            let canonical: BTreeMap<String, String> = map
                .iter()
                .map(|(key, value)| {
                    let parts = labels::agent_label_parts(value);
                    (
                        key.clone(),
                        parts.map_or_else(|| value.clone(), |parts| parts.label),
                    )
                })
                .collect();

            *map = canonical;
        }
    }
}

// ---------------------------------------------------------------------------
// The shard footprint (`persistence.ts:2997-3002`): what this writer last committed
// ---------------------------------------------------------------------------

/// Which sessions have a `session.json`, and which conversations have a `threads/<id>.json` - the
/// two sets `eraseVanishedShards` compares the committed document against. TS keeps this on the
/// `HarnessPersistence` INSTANCE; this crate has one writer per root per process (the store is
/// single-instance per root - the README's "one root serves ONE runtime"), so the same state
/// lives in a process table keyed by the lexically-normalized root.
#[derive(Default)]
struct ShardFootprint {
    sessions: BTreeSet<String>,
    threads: BTreeMap<String, BTreeSet<String>>,
}

static ROOT_FOOTPRINTS: OnceLock<Mutex<BTreeMap<PathBuf, ShardFootprint>>> = OnceLock::new();

fn footprints() -> &'static Mutex<BTreeMap<PathBuf, ShardFootprint>> {
    ROOT_FOOTPRINTS.get_or_init(|| Mutex::new(BTreeMap::new()))
}

/// The footprint this process last committed (or loaded) for `root`, or the empty one.
fn take_footprint(root: &Path) -> ShardFootprint {
    let key = crate::package_root::normalize_lexically(root);

    footprints()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .remove(&key)
        .unwrap_or_default()
}

fn set_footprint(root: &Path, footprint: ShardFootprint) {
    let key = crate::package_root::normalize_lexically(root);

    footprints()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert(key, footprint);
}

// ---------------------------------------------------------------------------
// Read (`persistence.ts:3139-3365` `load` + `attachThreadTranscripts`)
// ---------------------------------------------------------------------------

/// The shape-error wrapper: the v1 wording, one directory deeper - an operator comparing a
/// message with the directory sees the same sentence they saw before sharding, naming the file
/// that actually failed (`harnessShapeError`, `persistence.ts:2734-2735`).
fn shape_error(file: &Path, reason: &str) -> ApiError {
    ApiError::bad_request(format!(
        "{}: The harness database has an invalid shape or version: {reason}",
        display(file)
    ))
}

/// The header fields of a parsed `index.json` WITHOUT its `sessions` list - exactly the input
/// `validate_document` needs to gate the header, and the object the merged document is built
/// from (`harnessHeaderFieldsOf`, `persistence.ts:2722-2730`). Key order mirrors the writer's,
/// which is what keeps a load -> save cycle byte-stable.
fn harness_header_fields_of(header: &Map<String, Value>) -> Map<String, Value> {
    let mut fields = Map::new();

    for key in ["version", "savedAt", "registry"] {
        if let Some(value) = header.get(key) {
            fields.insert(key.to_string(), value.clone());
        }
    }

    for key in [
        "deleted",
        "globalSettings",
        "pluginSettings",
        TOOL_SETTINGS_MEMBER,
    ] {
        if let Some(value) = header.get(key) {
            fields.insert(key.to_string(), value.clone());
        }
    }

    fields
}

/// Reads and validates the shard tree under `root`, reassembling the ONE object graph the rest
/// of this package has always received (`load`, `persistence.ts:3151-3301`): sessions in
/// `index.json` order, each `core.threads[]` row carrying the `messages` that live in
/// `threads/<id>.json`, and the identical validation on the merged result.
///
/// An absent `index.json` is `Ok(None)` - "first run", or a root that only holds a v1 store (the
/// v1 file is never opened: see [`legacy_database_note`]). The blast radius is v1's, not a new
/// policy: an unreadable, unparseable, wrong-version or structurally invalid HEADER throws naming
/// `index.json`, and so does a session record that cannot be read, parsed or attached; only a
/// THREAD shard is tolerated, through the marker below.
///
/// # Errors
///
/// [`ApiError::bad_request`] naming the file and the TS sentence for a malformed header, a bad
/// index entry, or a merged shape failure; [`ApiError::internal`] for a failed open or a session
/// record file the header names but the tree does not hold.
#[must_use = "the result says whether the database exists and is readable"]
pub fn read_harness_database(root: &Path) -> Result<Option<HarnessDatabase>, ApiError> {
    let index = index_file_path(root);

    let text = match read_shard_text(&index, "the harness database")? {
        None => {
            // First run (nothing was ever written here), or a root that only holds a v1 store.
            // Either way the caller gets `None` and builds an empty database, and the footprint
            // resets - a load that never saw a tree primes nothing to erase.
            set_footprint(root, ShardFootprint::default());

            return Ok(None);
        }
        Some(text) => text,
    };

    let parsed: Value = serde_json::from_str(&text).map_err(|error| {
        ApiError::bad_request(format!(
            "{}: The harness database is not valid JSON: {error}",
            display(&index)
        ))
    })?;

    let header = parsed
        .as_object()
        .ok_or_else(|| shape_error(&index, "The harness database must be an object."))?;

    // The `sessions` list is the ONLY thing `validate_document` cannot check here: the header's
    // list is `[{ id, ordinal }]`, not records, so its array-ness is checked here and its
    // CONTENTS are what the loop below opens.
    let entries = header
        .get("sessions")
        .and_then(Value::as_array)
        .ok_or_else(|| shape_error(&index, "The harness database sessions must be an array."))?;

    // The header's own fields - version FIRST, then the registry and the operator blocks - go
    // through the validator that already owns them, with an empty session list standing in for
    // the shards (`:3205-3209`). A v1/v3/999 header is therefore refused before a single field
    // is interpreted with today's meanings.
    let header_fields = harness_header_fields_of(header);
    let mut header_document = header_fields.clone();
    header_document.insert("sessions".to_string(), Value::Array(Vec::new()));

    validate_document(&Value::Object(header_document))
        .map_err(|reason| shape_error(&index, &reason))?;

    let mut sessions: Vec<Value> = Vec::with_capacity(entries.len());
    let mut session_ids: BTreeSet<String> = BTreeSet::new();
    let mut thread_ids: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();

    for (position, entry) in entries.iter().enumerate() {
        let label = format!("sessions[{position}]");
        let listed = entry.as_object();
        let id = listed
            .and_then(|row| row.get("id"))
            .and_then(Value::as_str)
            .filter(|id| !id.trim().is_empty());

        let Some(id) = id else {
            return Err(shape_error(
                &index,
                &format!("{label} must name a session id."),
            ));
        };

        // v1 caught a duplicated id in `readHarnessDatabase`; here it would be two records under
        // one path, so it is refused with the same message first (`:3221-3225`).
        if session_ids.contains(id) {
            return Err(shape_error(
                &index,
                &format!("The harness database lists session \"{id}\" more than once."),
            ));
        }

        // The id is a DIRECTORY NAME, so it goes through the same grammar a thread id gets: a
        // hand-edited `../../x` here would address - and on the next commit
        // `eraseVanishedShards` would recursively DELETE - a tree outside this namespace
        // (`:3227-3242`). Refused HERE, fatally, naming `index.json`.
        if !session_id_is_grammar_ok(id) {
            return Err(shape_error(
                &index,
                &format!(
                    "{label} names session \"{id}\", which is not one safe path segment \
                     (\"[A-Za-z0-9][A-Za-z0-9._-]*\") and so has no shard directory."
                ),
            ));
        }

        session_ids.insert(id.to_string());

        let session_file = session_file_path(root, id);
        let session_text = match read_shard_text(&session_file, "the harness session record")? {
            Some(text) => text,
            None => {
                // A session file CAN be gone: the ordered commit makes that an external deletion,
                // same shape as a half-written document in v1 (`:3247-3254`).
                return Err(ApiError::internal(format!(
                    "{}: Could not read the harness session record: {HARNESS_INDEX_FILE} lists \
                     session \"{id}\" at position {position}, but its record file is missing. \
                     The shard was removed after the header was committed; nothing was deleted \
                     by this build.",
                    display(&session_file)
                )));
            }
        };

        let mut document: Value = serde_json::from_str(&session_text).map_err(|error| {
            ApiError::bad_request(format!(
                "{}: The harness session record is not valid JSON: {error}",
                display(&session_file)
            ))
        })?;

        attach_thread_transcripts(
            root,
            id,
            &mut document,
            thread_ids.entry(id.to_string()).or_default(),
        )?;

        sessions.push(document);
    }

    // One validation of one merged graph - the same call, the same messages (`sessions[<position>]`
    // is the position in `index.json`'s order) and the same all-or-nothing outcome the v1 document
    // had (`:3275-3294`). The footprint moves only AFTER it: nothing may erase bytes this reader
    // never accepted.
    let mut merged = header_fields;
    merged.insert("sessions".to_string(), Value::Array(sessions));

    validate_document(&Value::Object(merged.clone()))
        .map_err(|reason| shape_error(&index, &reason))?;

    let mut database: HarnessDatabase = serde_json::from_value(Value::Object(merged))
        .map_err(|error| shape_error(&index, &error.to_string()))?;

    normalize_database(&mut database);
    set_footprint(
        root,
        ShardFootprint {
            sessions: session_ids,
            threads: thread_ids,
        },
    );

    Ok(Some(database))
}

/// Puts every thread transcript back on the rows that index it, IN THE ORDER `session.json` lists
/// those rows (`attachThreadTranscripts`, `persistence.ts:3317-3365`), and records the shard
/// footprint's owners as it goes.
///
/// Torn-set rule: a row whose shard file is NOT there gets [`HARNESS_MISSING_THREAD_TRANSCRIPT`]
/// as its transcript - a marker STRING the downstream tolerance explains - and its id deliberately
/// does NOT join `owners` (there is no file on disk to erase on the next commit). An unparseable
/// shard, or one that is not an envelope, hands back its RAW TEXT, so the bytes survive in
/// `invalidThreads.messages` for the editor to show. A foreign id (not a generated host thread id)
/// keeps its row inline: `split_session_record` never moved it, and the snapshot's own reader
/// refuses it with the precise reason on restore.
fn attach_thread_transcripts(
    root: &Path,
    session_id: &str,
    document: &mut Value,
    owners: &mut BTreeSet<String>,
) -> Result<(), ApiError> {
    let Some(rows) = document
        .get_mut("core")
        .and_then(|core| core.get_mut("threads"))
        .and_then(Value::as_array_mut)
    else {
        return Ok(());
    };

    for row in rows.iter_mut() {
        let Some(row) = row.as_object_mut() else {
            continue;
        };

        let Some(id) = row.get("id").and_then(Value::as_str).map(str::to_string) else {
            continue;
        };

        if !thread_id_is_grammar_ok(&id) {
            continue;
        }

        let file = thread_file_path(root, session_id, &id);

        match read_shard_text(&file, "the harness thread shard")? {
            None => {
                row.insert(
                    "messages".to_string(),
                    json!(HARNESS_MISSING_THREAD_TRANSCRIPT),
                );
            }
            Some(text) => {
                owners.insert(id);
                row.insert("messages".to_string(), thread_transcript_of(&text));
            }
        }
    }

    Ok(())
}

/// The transcript one thread shard carries (`harnessThreadTranscriptOf`, `persistence.ts:2766-2776`).
///
/// A well-formed envelope hands back `messages` EXACTLY as stored - including a value that is not
/// a message array at all, because the tolerance component is what explains a broken transcript,
/// and its message must be the one the operator reads. Anything else - not JSON, a bare array, an
/// object with no `messages` key - hands back the RAW TEXT.
fn thread_transcript_of(text: &str) -> Value {
    if let Ok(envelope) = serde_json::from_str::<Value>(text)
        && let Some(messages) = envelope.as_object().and_then(|row| row.get("messages"))
    {
        return messages.clone();
    }

    Value::String(text.to_string())
}

/// The stable text of a failed open on a missing document. Node spells this
/// `ENOENT: no such file or directory`; the Rust port states the same fact without leaking a
/// platform error string into a test.
pub const MISSING_FILE_MESSAGE: &str = "no such file or directory";

/// Reads one shard's bytes, or `None` when the file is simply not there. ONLY a missing file
/// counts as absent: any other open failure is a real failure and throws naming the shard
/// (`readShardText`, `persistence.ts:3066-3077`).
fn read_shard_text(file: &Path, label: &str) -> Result<Option<String>, ApiError> {
    match fs::read_to_string(file) {
        Ok(text) => Ok(Some(text)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(ApiError::internal(format!(
            "{}: Could not read {label}: {error}",
            display(file)
        ))),
    }
}

/// The v1 store beside this tree, reported once and never touched (rule: no migration -
/// `noteLegacyHarnessDatabase`, `persistence.ts:3105-3125`). `None` when there is no v1 file.
#[must_use]
pub fn legacy_database_note(root: &Path) -> Option<String> {
    let legacy = state_file_path(root);

    if !legacy.exists() {
        return None;
    }

    Some(format!(
        "The harness database at {} is the single-file v1 store, which this build (database \
         version {HARNESS_DATABASE_VERSION}) cannot read; it is not read, rewritten, renamed or \
         deleted, so an older build can still open it. This build starts empty and writes its \
         own v2 layout ({HARNESS_INDEX_FILE} plus {HARNESS_SESSIONS_DIR}/<sessionId>/**) beside it.",
        display(&legacy)
    ))
}

// ---------------------------------------------------------------------------
// Write (`persistence.ts:3367-3551` `save` + `commitShards` + `eraseVanishedShards`)
// ---------------------------------------------------------------------------

/// Splits one session record into the bytes that belong in `session.json` and the transcripts
/// that belong in `threads/<tid>.json` (`splitHarnessSessionRecord`, `persistence.ts:2821-2859`).
///
/// WHY A COPY AND NOT AN EDIT: the record handed in is the LIVE one, and the store keeps using
/// its `core` after this call returns. A row whose id is not a generated host thread id KEEPS its
/// `messages` inline: it has no safe file name, and dropping the transcript would lose bytes the
/// record stored. Such a row is refused by the snapshot's own reader on restore anyway, so
/// inline is the option that cannot make the situation worse.
///
/// Returns the stored `core` (rows stripped) and the transcripts in `core.threads` array order -
/// the order the shard set is written and the reader re-attaches them in.
#[must_use]
pub fn split_session_record(record: &HarnessSessionRecord) -> (Value, Vec<(String, Value)>) {
    let mut core = record.core.clone();
    let mut transcripts: Vec<(String, Value)> = Vec::new();

    let Some(rows) = core.get_mut("threads").and_then(Value::as_array_mut) else {
        return (core, transcripts);
    };

    for row in rows.iter_mut() {
        let Some(object) = row.as_object() else {
            continue;
        };

        let Some(id) = object.get("id").and_then(Value::as_str).map(str::to_string) else {
            continue;
        };

        // Nothing to move: a row without `messages` is the torn state the reader produces, and
        // an id that cannot be a file name stays inline (`:2839-2841`).
        if !thread_id_is_grammar_ok(&id) || !object.contains_key("messages") {
            continue;
        }

        transcripts.push((id, row.get("messages").cloned().unwrap_or(Value::Null)));

        if let Some(object) = row.as_object_mut() {
            object.remove("messages");
        }
    }

    (core, transcripts)
}

/// The bytes of one transcript shard: `{ version, sessionId, id, messages }`, compact
/// (`serializeHarnessShard`, `persistence.ts:2865-2882`). A transcript DOES carry the version and
/// its session: the file is the smallest unit a recovery tool (or a human) picks up alone, and
/// `sessionId` is what ties it back to the record that indexes it.
#[must_use]
pub fn thread_shard_payload(session_id: &str, thread_id: &str, messages: &Value) -> Value {
    json!({
        "version": HARNESS_DATABASE_VERSION,
        "sessionId": session_id,
        "id": thread_id,
        "messages": messages,
    })
}

/// The document-level fields of a database, as the bytes `index.json` holds
/// (`harnessIndexDocumentOf`, `persistence.ts:2790-2807`). `saved_at` is stamped HERE exactly
/// like the v1 serializer stamped it, and it is the ONLY wall-clock stamp in the layout: a
/// session or a thread shard is content. The `deleted` array covers every built-in/template,
/// required, and manifest-supplied descriptor whose re-seeding must be suppressed. Key order is
/// fixed and mirrors the writer's, so a load -> save cycle lands on the same bytes. `toolSettings`
/// rides the document's flattened `extra` (where `Store::database_of` puts it) and is emitted in
/// the writer's slot.
#[must_use]
pub fn serialize_index_document(database: &HarnessDatabase, saved_at: u64) -> Value {
    let mut document = Map::new();

    document.insert("version".to_string(), json!(HARNESS_DATABASE_VERSION));
    document.insert("savedAt".to_string(), json!(saved_at));
    document.insert(
        "registry".to_string(),
        serde_json::to_value(&database.registry).unwrap_or(Value::Array(Vec::new())),
    );

    if let Some(deleted) = &database.deleted {
        document.insert("deleted".to_string(), json!(deleted));
    }

    if let Some(settings) = &database.global_settings {
        document.insert(
            "globalSettings".to_string(),
            serde_json::to_value(settings).unwrap_or(Value::Null),
        );
    }

    if let Some(settings) = &database.plugin_settings {
        document.insert("pluginSettings".to_string(), json!(settings));
    }

    if let Some(tools) = database.extra.get(TOOL_SETTINGS_MEMBER) {
        document.insert(TOOL_SETTINGS_MEMBER.to_string(), tools.clone());
    }

    // Live-map insertion order, preserved verbatim: the order v1's document carried, and the
    // order `load()` restores in. `ordinal` is INFORMATIONAL - the array order is the order.
    document.insert(
        "sessions".to_string(),
        Value::Array(
            database
                .sessions
                .iter()
                .enumerate()
                .map(|(position, record)| json!({ "id": record.id, "ordinal": position + 1 }))
                .collect(),
        ),
    );

    Value::Object(document)
}

/// The ordered shard commit (`save` -> `commitShards`, `persistence.ts:3386-3449`): per session,
/// the thread shards FIRST, then that session's `session.json` (the file that indexes them),
/// then `index.json` once every session is durable, and the shards the new document no longer
/// names LAST of all ([`erase_vanished_shards`]). A crash between any two steps therefore leaves
/// a footprint the committed header does not name (an extra session directory, an extra
/// transcript file: ignored on read), and never a file the header names while missing. The index
/// is the COMMIT POINT: a mid-sequence failure leaves the committed prefix consistent with no
/// index bump.
///
/// `owner` is the identity baked into every staging file name (`persistence.ts:2417-2428`): the
/// process id, which keeps two writers' staging names apart - the property the retry loop in
/// [`write_file_atomic`] depends on.
///
/// Durability boundary, stated exactly as `persistence.ts:2438-2441` does: when this returns,
/// each shard's payload bytes are fsynced and its directory ENTRY is replaced. The directory
/// entry is fsynced too where the platform allows it, and skipped where it does not.
///
/// # Errors
///
/// [`ApiError::internal`] naming the canonical file and the failing step, after the bounded
/// retry budget is spent; the committed prefix stays consistent and the index is NOT bumped.
pub fn write_harness_database(
    root: &Path,
    database: &HarnessDatabase,
    owner: &str,
) -> Result<(), ApiError> {
    let directory = state_dir(root);
    let index = index_file_path(root);
    let saved_at = events::now_millis();

    let mut sessions_now: BTreeSet<String> = BTreeSet::new();
    let mut threads_now: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();

    for record in &database.sessions {
        // The grammar backstop every other call site has (`save()` reaches
        // `harnessSessionShardName` for every id it writes): a store-minted id always passes, a
        // foreign one is refused HERE rather than written to a directory the next erase pass
        // would then delete recursively.
        session_shard_name(&record.id)?;

        // Split, never mutate: `record` is the live one the store keeps using.
        let (stored_core, transcripts) = split_session_record(record);

        sessions_now.insert(record.id.clone());
        let ids = threads_now.entry(record.id.clone()).or_default();

        for (thread_id, messages) in &transcripts {
            ids.insert(thread_id.clone());

            let file = thread_file_path(root, &record.id, thread_id);
            let payload =
                serde_json::to_string(&thread_shard_payload(&record.id, thread_id, messages))
                    .unwrap_or_else(|_| "{}".to_string());

            write_file_atomic(
                &threads_dir_path(root, &record.id),
                &file,
                &payload,
                owner,
                &staging_prefix(&file),
            )?;
        }

        let mut stored = serde_json::to_value(record).unwrap_or(Value::Null);

        if let Some(object) = stored.as_object_mut() {
            object.insert("core".to_string(), stored_core);
        }

        let file = session_file_path(root, &record.id);
        let payload = serde_json::to_string(&stored).unwrap_or_else(|_| "{}".to_string());

        write_file_atomic(
            &session_dir_path(root, &record.id),
            &file,
            &payload,
            owner,
            &staging_prefix(&file),
        )?;
    }

    // The index LAST, once every session is durable: the commit point.
    let payload = serde_json::to_string(&serialize_index_document(database, saved_at))
        .unwrap_or_else(|_| "{}".to_string());

    write_file_atomic(&directory, &index, &payload, owner, &staging_prefix(&index))?;

    // The shards the new document no longer names, LAST of all.
    let previous = take_footprint(root);
    erase_vanished_shards(root, &previous, &sessions_now, &threads_now);
    set_footprint(
        root,
        ShardFootprint {
            sessions: sessions_now,
            threads: threads_now,
        },
    );

    Ok(())
}

/// Staging prefix for a shard commit: the shard's OWN canonical file name
/// (`session.json.<owner>.<n>.tmp`, `thread-7.json.<owner>.<n>.tmp`, `index.json.<owner>.<n>.tmp`),
/// because a shard directory holds many files and one flat family named after a file that is not
/// there would be unreadable (`commitHarnessFile`'s `path.basename(file)`,
/// `persistence.ts:2451-2457`, `writeHarnessShardFile` at `:2947-2951`).
fn staging_prefix(file: &Path) -> String {
    file.file_name()
        .map_or_else(String::new, |name| name.to_string_lossy().into_owned())
}

/// Erases the shards the committed header no longer names (`eraseVanishedShards`,
/// `persistence.ts:3501-3528`): a session that left the map loses its `session.json` and its
/// whole `threads/` tree - the session DIRECTORY and its `events.jsonl` are KEPT (v1's outcome,
/// and what the store's own `remove()` counts on). A transcript retired by the cap loses its file.
///
/// Best-effort, deliberately: the header is already durable, so the COMMITTED state is correct
/// whatever a failed unlink does to the leftover bytes - a stale shard is ignored by the reader
/// (the index is authoritative) and a stale `session.json` costs disk, not correctness.
fn erase_vanished_shards(
    root: &Path,
    previous: &ShardFootprint,
    sessions_now: &BTreeSet<String>,
    threads_now: &BTreeMap<String, BTreeSet<String>>,
) {
    for id in &previous.sessions {
        if sessions_now.contains(id) {
            continue;
        }

        let _ = fs::remove_file(session_file_path(root, id));
        let _ = fs::remove_dir_all(threads_dir_path(root, id));
    }

    for (id, previous_threads) in &previous.threads {
        // A vanished session already removed its whole `threads/` tree above.
        if !sessions_now.contains(id) {
            continue;
        }

        let kept = threads_now.get(id);

        for thread_id in previous_threads {
            if kept.is_some_and(|kept| kept.contains(thread_id)) {
                continue;
            }

            let _ = fs::remove_file(thread_file_path(root, id, thread_id));
        }
    }
}

/// Reads the global agent overlay (`readHarnessAgentRecords`, `persistence.ts:1621-1662`).
///
/// An absent file means "no decisions recorded" - every pre-T19 database - and is `Ok(vec![])`.
/// A corrupt or foreign file is a LOUD failure naming the path: a silently ignored overlay would
/// let a restart resurrect a retired agent while claiming durability.
///
/// # Errors
///
/// As [`read_harness_database`]: [`ApiError::bad_request`] for a bad document, [`ApiError::internal`]
/// for a failed open.
pub fn read_harness_agent_records(root: &Path) -> Result<Vec<HarnessAgentRecord>, ApiError> {
    let file = agent_file_path(root);

    let text = match fs::read_to_string(&file) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => {
            return Err(ApiError::internal(format!(
                "{}: Could not read the harness agent overlay: {error}",
                display(&file)
            )));
        }
    };

    parse_harness_agent_records(&text).map_err(|error| {
        ApiError::new(
            error.status,
            format!("{}: {}", display(&file), error.message),
        )
    })
}

/// Commits the overlay with the same staging+fsync+rename discipline as every other shard
/// (`writeHarnessAgentRecords`, `persistence.ts:3652-3669`).
///
/// The staging prefix is this file's own name - see the note in [`write_file_atomic`].
///
/// # Errors
///
/// As [`write_harness_database`].
pub fn write_harness_agent_records(
    root: &Path,
    records: &[HarnessAgentRecord],
) -> Result<(), ApiError> {
    let directory = state_dir(root);
    let file = agent_file_path(root);
    let payload = serde_json::to_string_pretty(&serialize_agent_records(records))
        .unwrap_or_else(|_| "{}".to_string());

    write_file_atomic(&directory, &file, &payload, "agents", HARNESS_AGENT_FILE)
}

/// The overlay document: a BARE ARRAY of agent records.
///
/// This is the shape TS writes (`persistence.ts:3663` `JSON.stringify([...records], null, 2)`) and
/// the shape its reader requires - `readHarnessAgentRecords` throws
/// `The harness agent overlay must be an array of agent records.` on anything else
/// (`:3630-3632`). The `{ version, records }` envelope an earlier build of THIS crate wrote is
/// therefore not read either: same stance as `state.json`, and a root carrying one gets the loud
/// refusal the reference gives, naming the file.
#[must_use]
pub fn serialize_agent_records(records: &[HarnessAgentRecord]) -> Value {
    let entries: Vec<Value> = records
        .iter()
        .map(|record| serde_json::to_value(record).unwrap_or(Value::Null))
        .collect();

    Value::Array(entries)
}

/// Parses the overlay text: a BARE ARRAY of records, or the reference's refusal
/// (`readHarnessAgentRecords` + `readAgentRecord`, `persistence.ts:3605-3646`, `:917-958`).
///
/// # Errors
///
/// [`ApiError::bad_request`] with the TS sentence (`The harness agent overlay ...` /
/// `agents[i].<field> ...`); the caller prepends the file path.
pub fn parse_harness_agent_records(text: &str) -> Result<Vec<HarnessAgentRecord>, ApiError> {
    let parsed: Value = serde_json::from_str(text).map_err(|error| {
        ApiError::bad_request(format!(
            "The harness agent overlay is not valid JSON: {error}"
        ))
    })?;

    // `if (!Array.isArray(parsed)) throw new TypeError('The harness agent overlay must be an
    // array of agent records.')` (`:3630-3632`) - the envelope this crate used to write is a
    // FOREIGN document here, and is refused rather than translated.
    let Some(list) = parsed.as_array() else {
        return Err(ApiError::bad_request(
            "The harness agent overlay must be an array of agent records.",
        ));
    };

    let entries = list.clone();

    let mut records: Vec<HarnessAgentRecord> = Vec::with_capacity(entries.len());
    let mut seen: Vec<String> = Vec::with_capacity(entries.len());

    for (index, entry) in entries.iter().enumerate() {
        let label = format!("agents[{index}]");
        let record = read_agent_value(entry, &label)?;

        if seen.contains(&record.name) {
            return Err(ApiError::bad_request(format!(
                "The harness agent overlay lists agent \"{}\" more than once.",
                record.name
            )));
        }

        seen.push(record.name.clone());
        records.push(record);
    }

    Ok(records)
}

/// `readAgentRecord` (`persistence.ts:436-477`): a stated override field must be a string,
/// `guidelines` must be a list of non-blank strings, `retired` is the tombstone, and a record
/// with NO override and NO tombstone is accepted as "the shipped profile".
fn read_agent_value(value: &Value, label: &str) -> Result<HarnessAgentRecord, ApiError> {
    let Some(record) = value.as_object() else {
        return Err(ApiError::bad_request(format!("{label} must be an object.")));
    };

    let name = record
        .get("name")
        .and_then(Value::as_str)
        .ok_or_else(|| ApiError::bad_request(format!("{label}.name must be a string.")))?
        .trim();

    if name.is_empty() {
        return Err(ApiError::bad_request(format!(
            "{label}.name must not be blank."
        )));
    }

    // Built field by field (not through serde) so every refusal carries THIS label; a
    // `from_value` failure would print serde's wording and lose `agents[i].<field>`.
    let mut parsed = HarnessAgentRecord {
        name: name.to_string(),
        ..HarnessAgentRecord::default()
    };

    for field in ["title", "description", "instruction"] {
        if let Some(entry) = record.get(field) {
            let Some(text) = entry.as_str() else {
                return Err(ApiError::bad_request(format!(
                    "{label}.{field} must be a string."
                )));
            };

            match field {
                "title" => parsed.title = Some(text.to_string()),
                "description" => parsed.description = Some(text.to_string()),
                _ => parsed.instruction = Some(text.to_string()),
            }
        }
    }

    if let Some(lines) = record.get("guidelines") {
        let Some(list) = lines.as_array() else {
            return Err(ApiError::bad_request(format!(
                "{label}.guidelines must be an array of strings."
            )));
        };

        let mut kept: Vec<String> = Vec::with_capacity(list.len());

        for (index, entry) in list.iter().enumerate() {
            let Some(text) = entry.as_str() else {
                return Err(ApiError::bad_request(format!(
                    "{label}.guidelines[{index}] must be a string."
                )));
            };

            if text.trim().is_empty() {
                return Err(ApiError::bad_request(format!(
                    "{label}.guidelines[{index}] must not be blank."
                )));
            }

            kept.push(text.to_string());
        }

        parsed.guidelines = Some(kept);
    }

    if let Some(retired) = record.get("retired") {
        let Some(flag) = retired.as_bool() else {
            return Err(ApiError::bad_request(format!(
                "{label}.retired must be a boolean."
            )));
        };

        // TS only writes the key when it is true (`toRecords`, `agent-state.ts:323`), and an
        // explicit `false` means the same thing as absent, so both normalize to "no tombstone".
        parsed.retired = if flag { Some(true) } else { None };
    }

    // Anything the record carries beyond the modelled fields survives the round trip.
    let mut extra = record.clone();

    for field in [
        "name",
        "title",
        "description",
        "instruction",
        "guidelines",
        "retired",
    ] {
        let _ = extra.remove(field);
    }

    parsed.extra = extra;

    Ok(parsed)
}

/// The shared atomic commit: create the directory, write a staging file, fsync it, rename it
/// over the canonical path, fsync the directory where the platform supports it.
///
/// `staging_prefix` is the canonical file's own name, so the staging entry always sorts next to
/// the file it replaces. TS reuses `state.json.` for BOTH files (`persistence.ts:1680-1683`),
/// which works but makes an `agents.json` staging file look like an abandoned checkpoint; naming
/// each commit after its own target removes that ambiguity and cannot collide, since the two
/// prefixes differ.
///
/// The retry loop is the Windows half of `writeHarnessDatabaseFile`: a rename onto a file that a
/// scanner still holds fails with a sharing violation, and TS never sees it because POSIX
/// renames silently displace an open file. Every attempt removes its staging file, so a failed
/// commit leaves no partial document (`:1501-1507`).
fn write_file_atomic(
    directory: &Path,
    file: &Path,
    payload: &str,
    owner: &str,
    staging_prefix: &str,
) -> Result<(), ApiError> {
    fs::create_dir_all(directory).map_err(|error| {
        ApiError::internal(format!(
            "{}: Could not create the harness database directory: {error}",
            display(file)
        ))
    })?;

    let mut last_error = String::new();

    for (attempt, backoff) in WRITE_BACKOFF_MS.iter().enumerate() {
        if attempt > 0 {
            std::thread::sleep(Duration::from_millis(*backoff));
        }

        let sequence = STAGING_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let staging = directory.join(format!(
            "{staging_prefix}.{owner}.{sequence}{STAGING_SUFFIX}"
        ));

        match commit_attempt(&staging, file, payload) {
            Ok(()) => return Ok(()),
            Err(error) => {
                // A partial staging file is not a commit: remove it so a later run cannot
                // confuse it with a real document (the canonical file is kept).
                let _ = fs::remove_file(&staging);
                last_error = error.to_string();

                if !is_transient(&error) {
                    break;
                }
            }
        }
    }

    Err(ApiError::internal(format!(
        "{}: Could not write the harness database: {last_error}",
        display(file)
    )))
}

/// One staging write + rename + directory fence.
fn commit_attempt(staging: &Path, file: &Path, payload: &str) -> std::io::Result<()> {
    // `create_new`, never `append`: a staging file must be exactly this payload, and a name that
    // is somehow already taken is a reason to pick the next sequence number, not to concatenate.
    let mut handle = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(staging)?;

    let written = (|| -> std::io::Result<()> {
        handle.write_all(payload.as_bytes())?;
        // The OS buffer must be flushed into the file before fsync can make it durable.
        handle.flush()?;
        // fsync BEFORE the rename: the rename may be durable while the bytes are not, which
        // would publish an empty/truncated canonical file (`persistence.ts:1484-1487`).
        handle.sync_all()
    })();

    drop(handle);
    written?;

    // Same-directory rename: atomic on the platforms this server targets (`:1490-1491`).
    fs::rename(staging, file)?;

    // The directory fence: Node's writer never fsyncs the directory either (`:1436-1439`), and
    // Windows cannot open a directory as a file, so a failure here is ignored on purpose.
    if let Some(parent) = file.parent() {
        let _ = File::open(parent).map(|directory| directory.sync_all());
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// Interrupted-run recovery
// ---------------------------------------------------------------------------

/// The synthetic call id of an orphaned tool result: `<turnId>:interrupted-result:<index>`
/// (brief; the index is the result's position in the turn's event list).
///
/// An orphan has no real call id to key on, and every later join - the projector's step map, the
/// transcript pairing - addresses a step by call id. A minted id in this shape is stable across
/// restarts (the turn id and the position are both durable) and cannot collide with a provider
/// call id.
#[must_use]
pub fn interrupted_result_call_id(turn_id: &str, index: usize) -> String {
    format!("{turn_id}:{INTERRUPTED_RESULT_MARKER}:{index}")
}

/// The message an interrupted turn reports (`sessions.ts:704-705`).
#[must_use]
pub const fn interrupted_turn_message() -> &'static str {
    INTERRUPTED_TURN_MESSAGE
}

/// One recorded `tool_result` whose `tool_call` is missing, captured as owned data so the
/// repair pass can rewrite the event list it came from (see
/// [`repair_interrupted_tool_calls`], step 3).
#[derive(Debug, Clone)]
struct OrphanResult {
    /// Position in the turn's ORIGINAL event list - the `<index>` of the synthetic call id.
    index: usize,
    agent: String,
    name: String,
    call_id: Option<String>,
    content: String,
    is_error: bool,
    outcome: Option<contract::HarnessToolOutcome>,
    /// The invocation identity, carried as a `Value` because `contract::HarnessThread` has to be
    /// re-decoded after the borrow on the event list ends.
    thread: Option<Value>,
}

/// Marks an in-flight turn as interrupted and closes its dangling tool calls.
///
/// The recovery policy is the user-approved one, stated at `sessions.ts:700-705` and
/// `persistence.ts:1262-1268`: never execute a tool again, never trim completed evidence. For
/// this record that means, per turn whose status is still `running`:
///
///   1. the turn becomes an `error` row stamped `now`, and the SESSION becomes an error row with
///      [`INTERRUPTED_TURN_MESSAGE`] - one sentence per interrupted run (`sessions.ts:3007-3013`
///      and `:3036-3043`);
///   2. every `tool_call` with no matching `tool_result` gets EXACTLY ONE terminal record: a
///      failed `tool_result` carrying [`INTERRUPTED_TOOL_RESULT_TEXT`]. `isError` stays
///      `outcome != completed` (`types/index.ts:1882`), so the pair is `isError: true` +
///      `outcome: cancelled` - cancelled because the call was cut short, not because it ran and
///      reported a failure;
///   3. a `tool_result` with no matching `tool_call` (the call event was lost, or the result was
///      recorded for a call this build never saw) is marked with a synthetic call id from
///      [`interrupted_result_call_id`] and the same failed/cancelled pair, so it can never be
///      mistaken for an executed call's answer.
///
/// Pure and idempotent: a repaired turn has every call answered and no orphan, so a second call
/// changes nothing and returns 0.
///
/// Returns the number of individual repairs applied (turns closed + records synthesized).
pub fn repair_interrupted_tool_calls(record: &mut HarnessSessionRecord) -> usize {
    let restored_at = events::now_millis();
    let mut repairs = 0;

    for turn in &mut record.turns {
        if turn.status != "running" {
            continue;
        }

        // (1) The turn keeps its recorded events; only its status and clock move.
        turn.status = "error".to_string();
        turn.updated_at = restored_at;
        repairs += 1;

        // (2) Calls without a result, in call order, so the appended records follow the order the
        // model asked for them (`persistence.ts:1312-1322`).
        let answered: Vec<String> = turn
            .events
            .iter()
            .filter_map(|entry| match &entry.event {
                HarnessEvent::ToolResult { call_id, .. } => call_id.clone(),
                _ => None,
            })
            .collect();

        let requested: Vec<(String, String, String, Option<Value>)> = turn
            .events
            .iter()
            .filter_map(|entry| match &entry.event {
                HarnessEvent::ToolCall {
                    agent,
                    call,
                    thread,
                    ..
                } => Some((
                    agent.clone(),
                    call.id.clone(),
                    call.name.clone(),
                    thread
                        .as_ref()
                        .map(|value| serde_json::to_value(value).unwrap_or(Value::Null)),
                )),
                _ => None,
            })
            .collect();

        for (agent, call_id, name, thread) in requested {
            if answered.contains(&call_id) {
                continue;
            }

            repairs += 1;
            // The synthetic result is an event the REPAIR minted, and it carries no lane: the turn it
            // belongs to is already terminal, and a repair must not restamp history.
            turn.events
                .push(SessionTurnEvent::new(synthetic_result_event(
                    &agent,
                    &name,
                    Some(call_id),
                    thread.as_ref(),
                )));
        }

        // (3) Results without a call. The call list is snapshotted first because the scan below
        // is followed by mutations to the list it is walking.
        let calls: Vec<String> = turn
            .events
            .iter()
            .filter_map(|entry| match &entry.event {
                HarnessEvent::ToolCall { call, .. } => Some(call.id.clone()),
                _ => None,
            })
            .collect();

        // Owned copies, so the mutation pass never holds a borrow into `turn.events` while it
        // writes one back.
        let mut orphans: Vec<OrphanResult> = Vec::new();

        for (index, entry) in turn.events.iter().enumerate() {
            let HarnessEvent::ToolResult {
                agent,
                name,
                call_id,
                content,
                is_error,
                outcome,
                thread,
                ..
            } = &entry.event
            else {
                continue;
            };

            let owned = call_id.clone();

            if owned.as_ref().is_some_and(|id| calls.contains(id)) {
                continue;
            }

            orphans.push(OrphanResult {
                index,
                agent: agent.clone(),
                name: name.clone(),
                call_id: owned,
                content: content.clone(),
                is_error: *is_error,
                outcome: *outcome,
                thread: thread
                    .as_ref()
                    .map(|value| serde_json::to_value(value).unwrap_or(Value::Null)),
            });
        }

        // Reverse order, so rewriting entry `index` never shifts an entry still to be rewritten.
        for orphan in orphans.into_iter().rev() {
            // A result that never had an identity needs one to stay addressable; an unmatched id
            // it DID carry is evidence, so it is kept and only the pairing is marked.
            let needs_identity = orphan
                .call_id
                .as_deref()
                .is_none_or(|id| id.trim().is_empty());

            let call_id = if needs_identity {
                interrupted_result_call_id(&turn.id, orphan.index)
            } else {
                orphan.call_id.clone().unwrap_or_default()
            };

            // A `tool_result` event is terminal by construction, so an orphan whose call event is
            // gone cannot be trusted as a success: it becomes an interrupted result
            // ([`INTERRUPTED_RESULT_KIND`], addressable through the synthetic call id above) while
            // its recorded text is preserved verbatim, because trimming it would discard evidence
            // the run already produced (`persistence.ts:1263-1267`).
            if !orphan.is_error || orphan.outcome != Some(contract::HarnessToolOutcome::Cancelled) {
                repairs += 1;
            }

            turn.events[orphan.index] = SessionTurnEvent::new(HarnessEvent::ToolResult {
                agent: orphan.agent,
                name: orphan.name,
                content: orphan.content,
                is_error: true,
                call_id: Some(call_id),
                outcome: Some(contract::HarnessToolOutcome::Cancelled),
                ui: Vec::new(),
                media: Vec::new(),
                duration_ms: None,
                pending: None,
                thread: thread_from_value(&orphan.thread),
            });
        }
    }

    if repairs > 0 {
        // The session mirrors its turn: an interrupted run is an error row whose explanation is
        // the fixed sentence, never a per-turn message (`sessions.ts:3036-3043`).
        record.status = "error".to_string();
        record.updated_at = restored_at;

        if record.last_error.as_deref().is_none_or(str::is_empty) {
            record.last_error = Some(INTERRUPTED_TURN_MESSAGE.to_string());
        }
    }

    repairs
}

/// Builds the one synthetic terminal record a dangling call gets (`isError` + `cancelled` +
/// the interrupted text), reusing the call's own agent, tool name and invocation identity.
fn synthetic_result_event(
    agent: &str,
    name: &str,
    call_id: Option<String>,
    thread: Option<&Value>,
) -> HarnessEvent {
    HarnessEvent::ToolResult {
        agent: agent.to_string(),
        name: name.to_string(),
        content: INTERRUPTED_TOOL_RESULT_TEXT.to_string(),
        is_error: true,
        call_id,
        outcome: Some(contract::HarnessToolOutcome::Cancelled),
        ui: Vec::new(),
        media: Vec::new(),
        duration_ms: None,
        pending: None,
        thread: thread_from_value(&thread.cloned()),
    }
}

/// Re-decodes the invocation identity that was carried through the repair as a `Value`.
///
/// `contract::HarnessThread` is `Serialize + Deserialize`, and the repair has to move the value
/// through a `Value` because the event list is borrowed while it is being scanned. A decode
/// failure can only mean the entry was never a thread, in which case "no invocation identity" is
/// the honest answer.
fn thread_from_value(value: &Option<Value>) -> Option<contract::HarnessThread> {
    value
        .as_ref()
        .and_then(|value| serde_json::from_value(value.clone()).ok())
}

/// Repairs the persisted CORE snapshot the way `repairInterruptedToolCalls` does
/// (`persistence.ts:1334-1374`), in place, over the snapshot's `Value`.
///
/// WHY THIS IS SEPARATE FROM [`repair_interrupted_tool_calls`]
/// ----------------------------------------------------------
/// The two fix different records. The function above closes the server's TURN rows; this one
/// fixes the agent and thread TRANSCRIPTS inside `HarnessSessionRecord.core`, which is what the
/// next provider request is built from. A mutation-boundary snapshot taken after an assistant
/// message committed but before its tools appended results is schema-valid yet UNMATCHED for a
/// strict provider (`:1256-1260`), and restoring it without this repair would make the endpoint
/// reject the transcript.
///
/// Rules, verbatim from `repairAgentMessages` (`:1278-1330`): keep every contiguous tool result
/// that is already there - matched or not, because they are evidence, not something to discard -
/// and append ONE explicit non-success synthetic result for each call id that has no result yet,
/// immediately after the existing block so the provider sees one coherent exchange.
///
/// Returns the number of transcripts that were changed.
pub fn repair_interrupted_snapshot(core: &mut Value) -> usize {
    let mut changed = 0;

    // `snapshot.agents` is an object of `{ ..., messages }` records (`types/index.ts`).
    if let Some(agents) = core.get_mut("agents").and_then(Value::as_object_mut) {
        for agent in agents.values_mut() {
            if let Some(messages) = agent.get_mut("messages").and_then(Value::as_array_mut)
                && repair_transcript(messages)
            {
                changed += 1;
            }
        }
    }

    // `snapshot.threads` needs the SAME repair (`:1350-1365`): a thread left mid-call would
    // otherwise make the next provider request for that conversation invalid.
    if let Some(threads) = core.get_mut("threads").and_then(Value::as_array_mut) {
        for thread in threads {
            if let Some(messages) = thread.get_mut("messages").and_then(Value::as_array_mut)
                && repair_transcript(messages)
            {
                changed += 1;
            }
        }
    }

    changed
}

/// `repairAgentMessages` over raw transcript entries. Returns true when entries were appended.
fn repair_transcript(messages: &mut Vec<Value>) -> bool {
    let mut output: Vec<Value> = Vec::with_capacity(messages.len());
    let mut changed = false;
    let mut cursor = 0;

    while cursor < messages.len() {
        let message = messages[cursor].clone();
        output.push(message.clone());
        cursor += 1;

        // Only an assistant message can own tool calls.
        if message.get("role").and_then(Value::as_str) != Some("assistant") {
            continue;
        }

        let Some(calls) = message.get("toolCalls").and_then(Value::as_array) else {
            continue;
        };

        if calls.is_empty() {
            continue;
        }

        let wanted: Vec<String> = calls
            .iter()
            .filter_map(|call| call.get("id").and_then(Value::as_str).map(str::to_string))
            .collect();
        let mut answered: Vec<String> = Vec::new();

        // Consume the contiguous tool-result block that follows this message.
        while cursor < messages.len()
            && messages[cursor].get("role").and_then(Value::as_str) == Some("tool")
        {
            let result = messages[cursor].clone();
            cursor += 1;

            if let Some(id) = result.get("toolCallId").and_then(Value::as_str)
                && wanted.iter().any(|call| call == id)
            {
                answered.push(id.to_string());
            }

            output.push(result);
        }

        // Append the missing results in call order.
        for call in calls {
            let id = call.get("id").and_then(Value::as_str).unwrap_or_default();

            if answered.iter().any(|done| done == id) {
                continue;
            }

            // The synthetic entry is appended in call order, immediately after the block that
            // was just consumed, so the provider sees one coherent exchange (`:1310-1322`).
            changed = true;
            output.push(json!({
                "role": "tool",
                "content": INTERRUPTED_TOOL_RESULT_TEXT,
                "toolCallId": id,
                "name": call.get("name").and_then(Value::as_str).unwrap_or_default(),
            }));
        }
    }

    if changed {
        *messages = output;
    }

    changed
}

// ---------------------------------------------------------------------------
// Small shared helpers
// ---------------------------------------------------------------------------

/// `true` for the failures a retry can plausibly clear: a sharing/lock violation, an access
/// denial, a name that already exists, or a directory that is not yet empty.
///
/// Windows spells a sharing violation ERROR_SHARING_VIOLATION (32) / ERROR_LOCK_VIOLATION (33),
/// and std does not give either its own `ErrorKind`, so the raw codes are checked as well as the
/// kinds. The brief's EPERM/EACCES/EBUSY/EEXIST/ENOTEMPTY set is the POSIX spelling of the same
/// list, and `raw_os_error` carries those too (1, 13, 16, 17, 39 / 66 on macOS).
fn is_transient(error: &std::io::Error) -> bool {
    if matches!(
        error.kind(),
        std::io::ErrorKind::PermissionDenied
            | std::io::ErrorKind::AlreadyExists
            | std::io::ErrorKind::DirectoryNotEmpty
            | std::io::ErrorKind::WouldBlock
            | std::io::ErrorKind::TimedOut
            | std::io::ErrorKind::ResourceBusy
    ) {
        return true;
    }

    matches!(
        error.raw_os_error(),
        Some(5) | Some(32) | Some(33) | Some(145) | Some(183) // Windows
            | Some(1) | Some(13) | Some(16) | Some(17) | Some(39) | Some(66) // POSIX
    )
}

/// Formats a path the way the TS errors do: the string the operator typed, with the platform
/// separator, never a debug-quoted form.
fn display(path: &Path) -> String {
    path.display().to_string()
}

/// Keeps the module's private map type name reachable for readers of the public records.
pub type ExtraFields = Map<String, Value>;
