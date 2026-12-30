//! Native deployment-manifest parsing and composition for the chat listener.
//!
//! TypeScript origin: `packages/underload/chat/src/server/presets.ts` (`createNativeDeploymentManifest`
//! and its shallow `assertNativeDeploymentManifest`). Rust definition authority comes from
//! `registry/presets.rs` and `registry/descriptor.rs`; plugin authority comes from `plugins.rs`.
//!
//! A9 writes `CHAT_ASSISTANT_DEPLOYMENT_MANIFEST` as JSON text, not as a filename. The host must
//! call [`NativeDeploymentManifest::parse`] once, before listener readiness, and then call
//! [`NativeDeploymentManifest::compose`] with the durable registry tombstones. [`parse_and_compose`]
//! is the one-parse convenience entry point for a host that does not need the intermediate value.
//!
//! # Composition contract
//!
//! The active `chat` card is seeded first, whether or not the manifest mentions it. Rust's shipped
//! catalogue supplies shipped presets when `include_shipped` is true, and also supplies an active
//! required shipped preset when `include_shipped` is false. Manifest descriptors then replace by
//! exact name without moving an existing position, just like the TypeScript `Map` handoff. A
//! descriptor marked `nativeBuiltin:true` is only a compatibility placeholder: the Rust shipped
//! definition is authoritative. An active chat descriptor is always replaced by Rust's complete
//! built-in chat definition, including its `instruct`/Rank-A roster, empty toolbox, and exact
//! `CHAT_SYSTEM_PROMPT`; a weaker generated chat card cannot erase that prompt.
//!
//! Required names are trimmed like the A2 registry, duplicate supplied names are rejected, and
//! `chat` is added to the effective required metadata set automatically. Required names remain in
//! the DTO but do not make cards undeletable. Tombstones are trimmed and de-duplicated in input
//! order, and every tombstone—including required names—suppresses its descriptor during restoration.
//! `include_shipped:false` excludes nonrequired shipped presets without excluding custom descriptors
//! unless their tombstone is present. A durable deletion tombstone suppresses an ordinary or
//! required custom manifest descriptor as well as a shipped one; an explicit registry recreate
//! clears that tombstone and is the re-supply path.
//!
//! # Unknown fields and executable behavior
//!
//! Top-level manifest keys are closed. Unknown keys inside a preset or plugin metadata object are
//! retained verbatim in [`NativePreset::document`] / [`NativePlugin::document`], so a newer sender
//! cannot have its metadata silently dropped. They are not executable behavior. Callback-shaped
//! keys (`create`, `setup`, `factory`, `callback`, `handler`, `execute`, and related names) are
//! rejected recursively instead of being preserved as inert data. Only the four Rust catalogue
//! plugins are accepted; arbitrary TypeScript `setup` functions and unknown executable plugin
//! behavior therefore fail before provider or listener work. `include_shipped` controls presets,
//! never invents plugin callbacks.
//!
//! The composed [`NativeDeployment::descriptors`] and [`NativeDeployment::plugin_metadata`]
//! accessors are the host boundary. Raw documents remain available for forward-compatible metadata
//! and diagnostics; the typed descriptors and canonical plugin metadata are the executable view.
//!
//! ```ignore
//! // A29 host wiring, before listener readiness (no environment read happens in this module):
//! let agents = typecrate_harness::agents::AgentCatalogue::builtin();
//! let manifest = typecrate_harness::deployment::NativeDeploymentManifest::parse_with_agents(
//!     raw_json_text,
//!     &agents,
//! )?;
//! let deployment = manifest.compose(&durable_deleted_names)?;
//! let descriptors = deployment.descriptors();       // registry/runtime adapter input
//! let records = deployment.preset_records();         // durable-record adapter input
//! let plugins = deployment.plugin_metadata();        // canonical native plugin descriptors
//! ```

use std::collections::BTreeMap;
use std::fmt;

use serde_json::{Map, Value};

use crate::agents::AgentCatalogue;
use crate::contract::{self, AgentRank, DeleteHarnessResult, HarnessPrefixTurn, PluginSettingType};
use crate::error::ApiError;
use crate::persistence::HarnessPresetRecord;
use crate::plugin::CHAT_PRELOAD_PLUGIN_NAME;
use crate::plugins::{self, PluginMetadata, PluginSettingDescriptor};
use crate::registry::{self, HarnessDescriptor, presets};

/// Environment variable carrying A9's JSON-text manifest (the value is not a filename).
pub const CHAT_ASSISTANT_DEPLOYMENT_MANIFEST: &str = "CHAT_ASSISTANT_DEPLOYMENT_MANIFEST";
/// Compatibility spelling used by the TypeScript host configuration.
pub const CHAT_ASSISTANT_DEPLOYMENT_MANIFEST_VARIABLE: &str = CHAT_ASSISTANT_DEPLOYMENT_MANIFEST;
/// The only deployment-manifest schema version understood by this module.
pub const NATIVE_DEPLOYMENT_MANIFEST_VERSION: u64 = 1;
/// The chat name included in every native deployment's required metadata set.
/// This metadata does not prevent deletion or durable tombstoning.
pub const REQUIRED_CHAT_PRESET: &str = "chat";

/// A clear, host-friendly refusal from native manifest parsing or composition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeDeploymentError {
    message: String,
    status: u16,
}

impl NativeDeploymentError {
    /// Construct an error with a stable, human-readable sentence.
    #[must_use]
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            status: 400,
        }
    }

    /// Construct a conflict refusal for a host adapter.
    #[must_use]
    pub fn conflict(message: impl Into<String>) -> Self {
        Self::with_status(409, message)
    }

    /// Construct a not-found refusal for an unknown preset name.
    #[must_use]
    pub fn not_found(message: impl Into<String>) -> Self {
        Self::with_status(404, message)
    }

    /// Construct a refusal with an explicit HTTP status for host adapters.
    #[must_use]
    pub fn with_status(status: u16, message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            status,
        }
    }

    /// HTTP status suitable for the host's error envelope.
    #[must_use]
    pub fn status(&self) -> u16 {
        self.status
    }

    /// The refusal sentence, suitable for a startup diagnostic or an HTTP error envelope.
    #[must_use]
    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for NativeDeploymentError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for NativeDeploymentError {}

impl From<NativeDeploymentError> for ApiError {
    fn from(error: NativeDeploymentError) -> Self {
        Self::new(error.status, error.message)
    }
}

impl From<ApiError> for NativeDeploymentError {
    fn from(error: ApiError) -> Self {
        Self {
            message: error.message,
            status: error.status,
        }
    }
}

/// One validated preset plus its original flattened JSON object.
///
/// `document` is deliberately retained even when a known field is mapped into `descriptor` or an
/// unknown field is not executable. This is the no-silent-dropping boundary for forward-compatible
/// descriptor metadata. [`std::ops::Deref`] lets hosts read the usual descriptor fields directly.
#[derive(Debug, Clone, PartialEq)]
pub struct NativePreset {
    /// The strongly mapped current Rust harness definition.
    pub descriptor: HarnessDescriptor,
    /// The complete flattened descriptor object, including unknown metadata keys.
    pub document: Map<String, Value>,
    /// Whether this entry denotes a Rust shipped definition rather than a custom factory-free card.
    pub native_builtin: bool,
}

impl std::ops::Deref for NativePreset {
    type Target = HarnessDescriptor;

    fn deref(&self) -> &Self::Target {
        &self.descriptor
    }
}

/// Fields consumed by the native preset mapper. Every other key is forward-compatible metadata.
const PRESET_KNOWN_FIELDS: &[&str] = &[
    "name",
    "title",
    "description",
    "requiresEndpoint",
    "entry",
    "ranks",
    "agents",
    "tools",
    "environmentTools",
    "agentModels",
    "defaultModel",
    "agentInstructions",
    "agentColors",
    "agentPrefixes",
    "builtin",
    "editable",
    "template",
    "live",
    "native",
    "nativeDescriptor",
    "nativeBuiltin",
];

fn is_known_preset_field(key: &str) -> bool {
    PRESET_KNOWN_FIELDS.contains(&key)
}

impl NativePreset {
    /// Unknown descriptor metadata, cloned without interpreting it as executable behavior.
    #[must_use]
    pub fn extra(&self) -> Map<String, Value> {
        self.document
            .iter()
            .filter(|(key, _)| !is_known_preset_field(key))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect()
    }
}

/// One known native plugin and its original flattened metadata object.
///
/// `metadata` is the Rust catalogue authority. `document` preserves any additional display or
/// settings metadata supplied by the sender; executable callback keys never reach this type.
#[derive(Debug, Clone)]
pub struct NativePlugin {
    /// The known Rust plugin name.
    pub name: String,
    /// The exact Rust built-in descriptor, including `source_id` for `chat-preload`.
    pub metadata: &'static PluginMetadata,
    /// The complete flattened plugin metadata object, including unknown display metadata.
    pub document: Map<String, Value>,
}

impl PartialEq for NativePlugin {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name && self.document == other.document
    }
}

impl Eq for NativePlugin {}

/// A validated A9 deployment document.
///
/// Use [`Self::parse`] for the environment variable's JSON text. The parsed value owns all data;
/// no filename, filesystem read, provider request, or listener startup occurs here.
#[derive(Debug, Clone, PartialEq)]
pub struct NativeDeploymentManifest {
    include_shipped: bool,
    // Effective required names: chat first, then the sender's normalized names.
    required_presets: Vec<String>,
    presets: Vec<NativePreset>,
    plugins: Vec<NativePlugin>,
    // The complete validated JSON value is retained for diagnostics and forward compatibility.
    document: Value,
}

impl NativeDeploymentManifest {
    /// Parse JSON text exactly once and validate the complete native descriptor graph.
    ///
    /// # Errors
    ///
    /// Returns a clear refusal for malformed JSON, non-finite numbers, missing/wrongly typed top-level
    /// fields, invalid native descriptors, duplicate names, and unsupported executable callbacks.
    pub fn parse(raw: &str) -> Result<Self, NativeDeploymentError> {
        let agents = AgentCatalogue::builtin();
        Self::parse_with_agents(raw, &agents)
    }

    /// Parse with the host's current agent catalogue, including durable retirement overlays.
    ///
    /// This is the host-ready variant for a restored runtime. [`Self::parse`] remains the simple
    /// built-in-catalogue entry point and performs the same single JSON text parse.
    pub fn parse_with_agents(
        raw: &str,
        agents: &AgentCatalogue,
    ) -> Result<Self, NativeDeploymentError> {
        let value = serde_json::from_str(raw).map_err(|error| {
            NativeDeploymentError::new(format!(
                "Native deployment manifest must contain valid JSON: {error}"
            ))
        })?;
        Self::from_value_with_agents(value, agents)
    }

    /// Validate an already decoded JSON value without performing a second text parse.
    ///
    /// This is useful for hosts that already own a `serde_json::Value`; [`Self::parse`] remains the
    /// environment-variable entry point and still performs the only JSON text parse.
    pub fn from_value(value: Value) -> Result<Self, NativeDeploymentError> {
        let agents = AgentCatalogue::builtin();
        Self::from_value_with_agents(value, &agents)
    }

    /// Validate an already decoded value against a host-supplied agent catalogue.
    pub fn from_value_with_agents(
        value: Value,
        agents: &AgentCatalogue,
    ) -> Result<Self, NativeDeploymentError> {
        validate_finite_json(&value, "manifest")?;
        let document = value.as_object().cloned().ok_or_else(|| {
            NativeDeploymentError::new("Native deployment manifest must be a JSON object.")
        })?;

        for key in [
            "version",
            "include_shipped",
            "required_presets",
            "presets",
            "plugins",
        ] {
            if !document.contains_key(key) {
                return Err(NativeDeploymentError::new(
                    "Native deployment manifest requires version, include_shipped, required_presets, presets, and plugins.",
                ));
            }
        }
        if let Some(key) = document.keys().find(|key| {
            !matches!(
                key.as_str(),
                "version" | "include_shipped" | "required_presets" | "presets" | "plugins"
            )
        }) {
            return Err(NativeDeploymentError::new(format!(
                "Native deployment manifest contains unknown top-level field \"{key}\"; top-level fields are closed."
            )));
        }

        if document.get("version").and_then(Value::as_f64)
            != Some(NATIVE_DEPLOYMENT_MANIFEST_VERSION as f64)
        {
            return Err(NativeDeploymentError::new(
                "Native deployment manifest version must be 1.",
            ));
        }
        let include_shipped = document
            .get("include_shipped")
            .and_then(Value::as_bool)
            .ok_or_else(|| {
                NativeDeploymentError::new(
                    "Native deployment manifest include_shipped must be a boolean.",
                )
            })?;
        let required_values = document
            .get("required_presets")
            .and_then(Value::as_array)
            .ok_or_else(|| {
                NativeDeploymentError::new(
                    "Native deployment manifest required_presets must be an array of strings.",
                )
            })?;
        let preset_values = document
            .get("presets")
            .and_then(Value::as_array)
            .ok_or_else(|| {
                NativeDeploymentError::new("Native deployment manifest presets must be an array.")
            })?;
        let plugin_values = document
            .get("plugins")
            .and_then(Value::as_array)
            .ok_or_else(|| {
                NativeDeploymentError::new("Native deployment manifest plugins must be an array.")
            })?;

        // A2 required-set semantics: trim and ignore blank names. The native validator is stricter
        // about duplicates; chat is inserted by composition before every sender-supplied name.
        let mut required_presets = vec![REQUIRED_CHAT_PRESET.to_string()];
        let mut supplied_required: Vec<String> = Vec::new();
        for (index, value) in required_values.iter().enumerate() {
            let path = format!("manifest.required_presets[{index}]");
            let name = value
                .as_str()
                .ok_or_else(|| NativeDeploymentError::new(format!("{path} must be a string.")))?;
            let name = name.trim();
            if name.is_empty() {
                continue;
            }
            if !presets::is_valid_harness_name(name) {
                return Err(NativeDeploymentError::new(format!(
                    "{path} contains invalid harness name \"{name}\"."
                )));
            }
            if name.eq_ignore_ascii_case(REQUIRED_CHAT_PRESET) && name != REQUIRED_CHAT_PRESET {
                return Err(NativeDeploymentError::new(format!(
                    "Duplicate required preset name \"{name}\" at {path}; required chat is always implicit."
                )));
            }
            if supplied_required
                .iter()
                .any(|required| required.eq_ignore_ascii_case(name))
            {
                return Err(NativeDeploymentError::new(format!(
                    "Duplicate required preset name \"{name}\" at {path}."
                )));
            }
            supplied_required.push(name.to_string());
            if name != REQUIRED_CHAT_PRESET {
                required_presets.push(name.to_string());
            }
        }

        let shipped = presets::shipped_presets();
        let mut presets = Vec::with_capacity(preset_values.len());
        let mut preset_names: Vec<String> = Vec::with_capacity(preset_values.len());
        for (index, value) in preset_values.iter().enumerate() {
            let path = format!("manifest.presets[{index}]");
            let preset = parse_preset(value, &path, &shipped, agents)?;
            if preset_names
                .iter()
                .any(|name| name.eq_ignore_ascii_case(&preset.descriptor.name))
            {
                return Err(NativeDeploymentError::new(format!(
                    "Duplicate native preset name \"{}\" at {path}.",
                    preset.descriptor.name
                )));
            }
            preset_names.push(preset.descriptor.name.clone());
            presets.push(preset);
        }

        let mut plugins = Vec::with_capacity(plugin_values.len());
        let mut plugin_names: Vec<String> = Vec::with_capacity(plugin_values.len());
        for (index, value) in plugin_values.iter().enumerate() {
            let path = format!("manifest.plugins[{index}]");
            let plugin = parse_plugin(value, &path)?;
            if plugin_names.contains(&plugin.name) {
                return Err(NativeDeploymentError::new(format!(
                    "Duplicate native plugin name \"{}\" at {path}.",
                    plugin.name
                )));
            }
            plugin_names.push(plugin.name.clone());
            plugins.push(plugin);
        }

        Ok(Self {
            include_shipped,
            required_presets,
            presets,
            plugins,
            document: value,
        })
    }

    /// Whether Rust should seed its nonrequired shipped preset catalogue.
    #[must_use]
    pub fn include_shipped(&self) -> bool {
        self.include_shipped
    }

    /// Effective required names, with `chat` guaranteed to be first.
    #[must_use]
    pub fn required_presets(&self) -> &[String] {
        &self.required_presets
    }

    /// Validated sender preset descriptors, before shipped-catalogue composition.
    #[must_use]
    pub fn presets(&self) -> &[NativePreset] {
        &self.presets
    }

    /// Validated known native plugin descriptors.
    #[must_use]
    pub fn plugins(&self) -> &[NativePlugin] {
        &self.plugins
    }

    /// The complete validated source document, including all preserved unknown metadata.
    #[must_use]
    pub fn as_value(&self) -> &Value {
        &self.document
    }

    /// Compose presets and tombstones without starting a provider or listener.
    ///
    /// `deleted_builtins` uses durable-registry semantics for every re-seedable descriptor. Required
    /// names are tombstoned like any other card; custom and required descriptors are suppressed by
    /// their tombstone, so deletion wins over manifest re-supply until an explicit recreate clears it.
    pub fn compose(
        &self,
        deleted_builtins: &[String],
    ) -> Result<NativeDeployment, NativeDeploymentError> {
        compose_manifest(self, deleted_builtins)
    }

    /// Compose with no durable tombstones.
    pub fn compose_without_tombstones(&self) -> Result<NativeDeployment, NativeDeploymentError> {
        self.compose(&[])
    }
}

/// Parse and compose in one call, performing exactly one JSON text parse.
pub fn parse_and_compose(
    raw: &str,
    deleted_builtins: &[String],
) -> Result<NativeDeployment, NativeDeploymentError> {
    NativeDeploymentManifest::parse(raw)?.compose(deleted_builtins)
}

/// Parse the environment-variable document without composing it.
pub fn parse_native_deployment_manifest(
    raw: &str,
) -> Result<NativeDeploymentManifest, NativeDeploymentError> {
    NativeDeploymentManifest::parse(raw)
}

/// The executable view produced before listener readiness.
#[derive(Debug, Clone, PartialEq)]
pub struct NativeDeployment {
    /// Composed presets in stable registry order; an active chat is index zero.
    pub presets: Vec<NativePreset>,
    /// The sender's known native plugins, in sender order.
    pub plugins: Vec<NativePlugin>,
    /// Effective required metadata, with chat first. Required names remain deletable.
    pub required_presets: Vec<String>,
    /// Normalized durable tombstones for every re-seedable descriptor, including required names.
    pub deleted_builtins: Vec<String>,
    /// Names supplied as ordinary or required (non-native-builtin) manifest descriptors.
    ///
    /// This origin list is compositional metadata, not a durable record field. It lets the host
    /// registry distinguish a manifest card from an unrelated user-created saved row when it
    /// decides which deletions need a restart tombstone.
    pub manifest_custom: Vec<String>,
}

impl NativeDeployment {
    /// Clone the strongly mapped descriptors for a registry/runtime adapter.
    #[must_use]
    pub fn descriptors(&self) -> Vec<HarnessDescriptor> {
        self.presets
            .iter()
            .map(|preset| preset.descriptor.clone())
            .collect()
    }

    /// Project composed presets onto the existing durable registry record shape.
    #[must_use]
    pub fn preset_records(&self) -> Vec<HarnessPresetRecord> {
        self.presets
            .iter()
            .map(|preset| {
                let mut record = preset.descriptor.to_record();
                // Durable records have their own flatten-extra channel; use it so forward-compatible
                // descriptor metadata survives the host adapter as well as the raw document.
                record.extra.extend(preset.extra());
                record
            })
            .collect()
    }

    /// Every composed preset name in listing order.
    #[must_use]
    pub fn names(&self) -> Vec<String> {
        self.presets
            .iter()
            .map(|preset| preset.descriptor.name.clone())
            .collect()
    }

    /// Find a composed preset by its direct (not alias-resolved) name.
    #[must_use]
    pub fn find(&self, name: &str) -> Option<&NativePreset> {
        self.presets
            .iter()
            .find(|preset| preset.descriptor.name == name)
    }

    /// Find the strongly mapped descriptor by direct name.
    #[must_use]
    pub fn descriptor(&self, name: &str) -> Option<&HarnessDescriptor> {
        self.find(name).map(|preset| &preset.descriptor)
    }

    /// Canonical Rust metadata for the composed plugin list.
    #[must_use]
    pub fn plugin_metadata(&self) -> Vec<&'static PluginMetadata> {
        self.plugins.iter().map(|plugin| plugin.metadata).collect()
    }

    /// Whether a name carries this deployment's required metadata. Required cards are deletable.
    #[must_use]
    pub fn is_required(&self, name: &str) -> bool {
        self.required_presets
            .iter()
            .any(|required| required == name)
    }

    /// Compatibility no-op retained for hosts that called the old required-card guard.
    ///
    /// Required names no longer have an undeletable policy; deletion is handled by [`Self::delete`]
    /// and its durable tombstones.
    pub fn require_not_deleted(&self, _name: &str) -> Result<(), NativeDeploymentError> {
        Ok(())
    }

    /// Delete one composed preset and tombstone it when composition can re-seed it.
    ///
    /// The position lookup deliberately precedes mutation, so an unknown or already deleted name is
    /// a 404-like refusal. Required metadata does not change this behavior.
    pub fn delete(&mut self, name: &str) -> Result<DeleteHarnessResult, NativeDeploymentError> {
        let position = self
            .presets
            .iter()
            .position(|preset| preset.descriptor.name == name)
            .ok_or_else(|| {
                NativeDeploymentError::not_found(
                    if self.deleted_builtins.iter().any(|deleted| deleted == name) {
                        format!("Harness \"{name}\" has already been deleted.")
                    } else {
                        format!("Unknown harness \"{name}\".")
                    },
                )
            })?;
        let removed = self.presets.remove(position);
        let manifest_supplied = removed.descriptor.builtin || !removed.native_builtin;
        if manifest_supplied && !self.deleted_builtins.iter().any(|deleted| deleted == name) {
            self.deleted_builtins.push(name.to_string());
        }
        let tombstoned =
            manifest_supplied && self.deleted_builtins.iter().any(|deleted| deleted == name);
        Ok(DeleteHarnessResult {
            deleted: true,
            harness_name: name.to_string(),
            tombstoned,
            // This composition-only type has no durable root to commit its tombstone. Every
            // re-seedable descriptor would return on a fresh no-tombstone composition unless the
            // host persists `deleted_builtins`; the full registry route supplies that durable-root
            // context and computes the final receipt after its save.
            restored_by_restart: tombstoned,
        })
    }
}

// ---------------------------------------------------------------------------
// JSON and descriptor primitives
// ---------------------------------------------------------------------------

fn validate_finite_json(value: &Value, path: &str) -> Result<(), NativeDeploymentError> {
    match value {
        Value::Number(number) => {
            if number.as_f64().map_or(true, |number| !number.is_finite()) {
                return Err(NativeDeploymentError::new(format!(
                    "Native manifest {path} contains a non-finite number."
                )));
            }
        }
        Value::Array(entries) => {
            for (index, entry) in entries.iter().enumerate() {
                validate_finite_json(entry, &format!("{path}[{index}]"))?;
            }
        }
        Value::Object(entries) => {
            for (key, entry) in entries {
                validate_finite_json(entry, &format!("{path}.{key}"))?;
            }
        }
        Value::Null | Value::Bool(_) | Value::String(_) => {}
    }
    Ok(())
}

fn callback_key(key: &str) -> bool {
    key.ends_with("Callback")
        || key.ends_with("Handler")
        || key.ends_with("Factory")
        || key.ends_with("Fn")
        || matches!(
            key,
            "create"
                | "setup"
                | "factory"
                | "callback"
                | "callbacks"
                | "handler"
                | "handlers"
                | "execute"
                | "executor"
                | "previewTranscript"
                | "stateChange"
                | "interaction"
                | "diagnostic"
                | "on"
        )
}

fn reject_executable_callbacks(value: &Value, path: &str) -> Result<(), NativeDeploymentError> {
    match value {
        Value::Object(entries) => {
            for (key, entry) in entries {
                if callback_key(key) {
                    return Err(NativeDeploymentError::new(format!(
                        "{path}.{key} is an unsupported executable callback; native JSON descriptors cannot carry TypeScript factories or setup functions."
                    )));
                }
                reject_executable_callbacks(entry, &format!("{path}.{key}"))?;
            }
        }
        Value::Array(entries) => {
            for (index, entry) in entries.iter().enumerate() {
                reject_executable_callbacks(entry, &format!("{path}[{index}]"))?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn required_value<'a>(
    object: &'a Map<String, Value>,
    key: &str,
    path: &str,
) -> Result<&'a Value, NativeDeploymentError> {
    object
        .get(key)
        .ok_or_else(|| NativeDeploymentError::new(format!("{path}.{key} is required.")))
}

fn required_string(
    object: &Map<String, Value>,
    key: &str,
    path: &str,
) -> Result<String, NativeDeploymentError> {
    required_value(object, key, path)?
        .as_str()
        .map(str::to_string)
        .ok_or_else(|| NativeDeploymentError::new(format!("{path}.{key} must be a string.")))
}

fn optional_string(
    object: &Map<String, Value>,
    key: &str,
    path: &str,
    default: &str,
) -> Result<String, NativeDeploymentError> {
    match object.get(key) {
        None => Ok(default.to_string()),
        Some(value) => value
            .as_str()
            .map(str::to_string)
            .ok_or_else(|| NativeDeploymentError::new(format!("{path}.{key} must be a string."))),
    }
}

fn optional_bool(
    object: &Map<String, Value>,
    key: &str,
    path: &str,
    default: bool,
) -> Result<bool, NativeDeploymentError> {
    match object.get(key) {
        None => Ok(default),
        Some(value) => value
            .as_bool()
            .ok_or_else(|| NativeDeploymentError::new(format!("{path}.{key} must be a boolean."))),
    }
}

fn string_array(
    value: &Value,
    path: &str,
    allow_empty: bool,
) -> Result<Vec<String>, NativeDeploymentError> {
    let entries = value.as_array().ok_or_else(|| {
        NativeDeploymentError::new(format!("{path} must be an array of strings."))
    })?;
    if !allow_empty && entries.is_empty() {
        return Err(NativeDeploymentError::new(format!(
            "{path} must name at least one entry."
        )));
    }
    let mut result = Vec::with_capacity(entries.len());
    for (index, entry) in entries.iter().enumerate() {
        let text = entry.as_str().ok_or_else(|| {
            NativeDeploymentError::new(format!("{path}[{index}] must be a string."))
        })?;
        if text.is_empty() {
            return Err(NativeDeploymentError::new(format!(
                "{path}[{index}] must be a non-empty string."
            )));
        }
        if result.iter().any(|existing| existing == text) {
            return Err(NativeDeploymentError::new(format!(
                "{path} contains duplicate entry \"{text}\"."
            )));
        }
        result.push(text.to_string());
    }
    Ok(result)
}

fn string_map(
    value: &Value,
    path: &str,
) -> Result<BTreeMap<String, String>, NativeDeploymentError> {
    let entries = value.as_object().ok_or_else(|| {
        NativeDeploymentError::new(format!("{path} must be an object of strings."))
    })?;
    let mut result = BTreeMap::new();
    for (key, value) in entries {
        let text = value
            .as_str()
            .ok_or_else(|| NativeDeploymentError::new(format!("{path}.{key} must be a string.")))?;
        result.insert(key.clone(), text.to_string());
    }
    Ok(result)
}

fn normalize_title(value: &str, path: &str) -> Result<String, NativeDeploymentError> {
    let title = value.trim();
    if title.is_empty() {
        return Err(NativeDeploymentError::new(format!(
            "{path} cannot be empty."
        )));
    }
    if title.encode_utf16().count() > presets::MAX_TITLE_LENGTH {
        return Err(NativeDeploymentError::new(format!(
            "{path} cannot exceed {} characters.",
            presets::MAX_TITLE_LENGTH
        )));
    }
    Ok(title.to_string())
}

fn normalize_description(value: &str, path: &str) -> Result<String, NativeDeploymentError> {
    let description = value.trim();
    if description.encode_utf16().count() > presets::MAX_DESCRIPTION_LENGTH {
        return Err(NativeDeploymentError::new(format!(
            "{path} cannot exceed {} characters.",
            presets::MAX_DESCRIPTION_LENGTH
        )));
    }
    Ok(description.to_string())
}

fn normalize_model(value: &str, path: &str) -> Result<String, NativeDeploymentError> {
    let model = value.trim();
    if model.is_empty() {
        return Err(NativeDeploymentError::new(format!(
            "{path} cannot be empty."
        )));
    }
    if model.encode_utf16().count() > presets::MAX_MODEL_ID_LENGTH {
        return Err(NativeDeploymentError::new(format!(
            "{path} cannot exceed {} characters.",
            presets::MAX_MODEL_ID_LENGTH
        )));
    }
    if !presets::is_model_id(model) {
        return Err(NativeDeploymentError::new(format!(
            "{path} contains control characters."
        )));
    }
    Ok(model.to_string())
}

fn normalize_instruction(value: &str, path: &str) -> Result<String, NativeDeploymentError> {
    let instruction = value.trim();
    if instruction.is_empty() {
        return Err(NativeDeploymentError::new(format!(
            "{path} cannot be empty."
        )));
    }
    if instruction.encode_utf16().count() > presets::MAX_INSTRUCTION_LENGTH {
        return Err(NativeDeploymentError::new(format!(
            "{path} cannot exceed {} characters.",
            presets::MAX_INSTRUCTION_LENGTH
        )));
    }
    if !presets::is_instruction_text(instruction) {
        return Err(NativeDeploymentError::new(format!(
            "{path} contains control characters."
        )));
    }
    Ok(instruction.to_string())
}

fn normalize_color(value: &str, path: &str) -> Result<String, NativeDeploymentError> {
    let color = value.trim();
    if color.is_empty() {
        return Err(NativeDeploymentError::new(format!(
            "{path} cannot be empty."
        )));
    }
    if !presets::is_agent_color(color) {
        return Err(NativeDeploymentError::new(format!(
            "{path} must be a CSS hex color (#rgb, #rgba, #rrggbb or #rrggbbaa)."
        )));
    }
    Ok(color.to_string())
}

fn validate_roster(
    roster: &[String],
    path: &str,
    agents: &AgentCatalogue,
) -> Result<(), NativeDeploymentError> {
    if roster.is_empty() {
        return Err(NativeDeploymentError::new(format!(
            "{path} must name at least one agent."
        )));
    }
    if roster.len() > presets::MAX_ROSTER_AGENTS {
        return Err(NativeDeploymentError::new(format!(
            "{path} cannot exceed {} entries.",
            presets::MAX_ROSTER_AGENTS
        )));
    }
    for (index, name) in roster.iter().enumerate() {
        if agents.shipped(name).is_none() {
            return Err(NativeDeploymentError::new(format!(
                "{path}[{index}] names unknown agent \"{name}\"."
            )));
        }
        if agents.is_retired(name) {
            return Err(NativeDeploymentError::new(format!(
                "{path}[{index}] names retired agent \"{name}\"."
            )));
        }
    }
    Ok(())
}

fn validate_member_map(
    map: &BTreeMap<String, String>,
    roster: &[String],
    path: &str,
) -> Result<(), NativeDeploymentError> {
    for agent in map.keys() {
        if !roster.contains(agent) {
            return Err(NativeDeploymentError::new(format!(
                "{path} names \"{agent}\", which is not a member of this harness."
            )));
        }
    }
    Ok(())
}

fn parse_ranks(
    value: &Value,
    roster: &[String],
    entry: &str,
    path: &str,
) -> Result<BTreeMap<String, AgentRank>, NativeDeploymentError> {
    let entries = value.as_object().ok_or_else(|| {
        NativeDeploymentError::new(format!("{path} must be an object mapping agents to ranks."))
    })?;
    let mut stated = BTreeMap::new();
    for (agent, rank) in entries {
        if !roster.contains(agent) {
            return Err(NativeDeploymentError::new(format!(
                "{path} names \"{agent}\", which is not a member of this harness."
            )));
        }
        let rank = rank
            .as_str()
            .and_then(contract::agent_rank_of_text)
            .ok_or_else(|| {
                NativeDeploymentError::new(format!(
                    "{path}.{agent} must be one upper-case rank letter from A to Z."
                ))
            })?;
        stated.insert(agent.clone(), rank);
    }
    Ok(presets::resolve_roster_ranks(roster, entry, Some(&stated)))
}

fn parse_prefix_turns(
    value: &Value,
    path: &str,
    member: &str,
) -> Result<Vec<HarnessPrefixTurn>, NativeDeploymentError> {
    let entries = value.as_array().ok_or_else(|| {
        NativeDeploymentError::new(format!("{path} must be an array of preset-history turns."))
    })?;
    for (index, turn) in entries.iter().enumerate() {
        let turn_path = format!("{path}[{index}]");
        let object = turn
            .as_object()
            .ok_or_else(|| NativeDeploymentError::new(format!("{turn_path} must be an object.")))?;
        for key in object.keys() {
            if key != "role" && key != "content" {
                return Err(NativeDeploymentError::new(format!(
                    "{turn_path}.{key} is unknown; preset-history turns contain only role and content."
                )));
            }
        }
    }
    registry::require_prefix_turns(value, path, member).map_err(NativeDeploymentError::from)
}

fn parse_prefixes(
    value: &Value,
    roster: &[String],
    path: &str,
) -> Result<BTreeMap<String, Vec<HarnessPrefixTurn>>, NativeDeploymentError> {
    let entries = value.as_object().ok_or_else(|| {
        NativeDeploymentError::new(format!("{path} must be an object of preset-history bands."))
    })?;
    let mut result = BTreeMap::new();
    for (agent, band) in entries {
        if !roster.contains(agent) {
            return Err(NativeDeploymentError::new(format!(
                "{path} names \"{agent}\", which is not a member of this harness."
            )));
        }
        result.insert(agent.clone(), parse_prefix_turns(band, path, agent)?);
    }
    Ok(result)
}

// ---------------------------------------------------------------------------
// Flattened preset descriptor mapping
// ---------------------------------------------------------------------------

fn parse_preset(
    value: &Value,
    path: &str,
    shipped: &[HarnessDescriptor],
    agents: &AgentCatalogue,
) -> Result<NativePreset, NativeDeploymentError> {
    // A required chat card and shipped placeholders may be sparse compatibility cards. Detect both
    // the explicit nativeBuiltin marker and the marker-less shape emitted by the TypeScript
    // shippedDescriptor helper. Fill missing routing/card fields from Rust, run the same strict
    // mapper, then restore the original object so no sender metadata is lost.
    let source_object = value.as_object().cloned();
    if let Some(source_object) = source_object {
        let native_builtin_marker_absent = !source_object.contains_key("nativeBuiltin");
        let native_builtin = source_object
            .get("nativeBuiltin")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let name = source_object
            .get("name")
            .and_then(Value::as_str)
            .map(str::trim);
        let builtin = name.and_then(|name| shipped.iter().find(|preset| preset.name == name));
        let is_chat = name == Some(REQUIRED_CHAT_PRESET);
        let sparse = ["title", "entry", "ranks", "agents", "tools"]
            .iter()
            .any(|key| !source_object.contains_key(*key));
        let compatibility_shape = name.is_some_and(|name| {
            source_object.get("title").and_then(Value::as_str) == Some(name)
                && source_object.get("entry").and_then(Value::as_str) == Some("instruct")
                && source_object
                    .get("agents")
                    .and_then(Value::as_array)
                    .is_some_and(|agents| {
                        agents.len() == 1 && agents[0].as_str() == Some("instruct")
                    })
                && source_object
                    .get("tools")
                    .and_then(Value::as_array)
                    .is_some_and(|tools| tools.is_empty())
                && source_object
                    .get("ranks")
                    .and_then(Value::as_object)
                    .is_some_and(|ranks| {
                        ranks.len() == 1
                            && ranks.get("instruct").and_then(Value::as_str) == Some("A")
                    })
        });
        let builtin_flag = source_object
            .get("builtin")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let placeholder = native_builtin
            || is_chat
            || (native_builtin_marker_absent
                && builtin_flag
                && builtin.is_some()
                && (sparse || compatibility_shape));
        if placeholder {
            if let Some(builtin) = builtin {
                let merged_value = if sparse {
                    let mut merged = serde_json::to_value(builtin.to_record())
                        .map_err(|error| {
                            NativeDeploymentError::new(format!(
                                "Could not project Rust shipped preset \"{}\": {error}",
                                builtin.name
                            ))
                        })?
                        .as_object()
                        .cloned()
                        .unwrap_or_default();
                    for (key, value) in &source_object {
                        merged.insert(key.clone(), value.clone());
                    }
                    Value::Object(merged)
                } else {
                    value.clone()
                };
                // Placeholders describe Rust shipped definitions, so their compatibility roster is
                // validated against the trusted built-in catalogue rather than a durable overlay.
                let placeholder_agents = AgentCatalogue::builtin();
                let mut parsed =
                    parse_preset_full(&merged_value, path, shipped, &placeholder_agents)?;
                // The shipped definition, not the compatibility card, is authoritative for every
                // placeholder (including a marker-less one).
                parsed.descriptor = builtin.clone();
                parsed.native_builtin = true;
                parsed.document = source_object.clone();
                return Ok(parsed);
            }
        }
    }
    parse_preset_full(value, path, shipped, agents)
}

fn parse_preset_full(
    value: &Value,
    path: &str,
    shipped: &[HarnessDescriptor],
    agents: &AgentCatalogue,
) -> Result<NativePreset, NativeDeploymentError> {
    reject_executable_callbacks(value, path)?;
    let object = value
        .as_object()
        .ok_or_else(|| NativeDeploymentError::new(format!("{path} must be a JSON object.")))?;
    if object.contains_key("primary") || object.contains_key("subagents") {
        return Err(NativeDeploymentError::new(format!(
            "{path} uses legacy primary/subagents; native descriptors require entry, ranks, and agents."
        )));
    }
    if object.contains_key("descriptor") {
        return Err(NativeDeploymentError::new(format!(
            "{path}.descriptor is unsupported; preset fields must be flattened."
        )));
    }
    for key in ["customAgents", "coreTools"] {
        if object.contains_key(key) {
            return Err(NativeDeploymentError::new(format!(
                "{path}.{key} is not a native HarnessDescriptor field; refusing to drop its executable meaning."
            )));
        }
    }

    let native = optional_bool(object, "native", path, false)?;
    if !native {
        return Err(NativeDeploymentError::new(format!(
            "{path} must set native:true; TypeScript factory callbacks are not executable from JSON."
        )));
    }
    if object.contains_key("nativeDescriptor")
        && !optional_bool(object, "nativeDescriptor", path, true)?
    {
        return Err(NativeDeploymentError::new(format!(
            "{path}.nativeDescriptor must be true when present."
        )));
    }
    let native_builtin = optional_bool(object, "nativeBuiltin", path, false)?;

    let name = required_string(object, "name", path)?;
    let name = name.trim().to_string();
    if !presets::is_valid_harness_name(&name) {
        return Err(NativeDeploymentError::new(format!(
            "{path}.name \"{name}\" is not a valid harness name."
        )));
    }
    if presets::is_reserved_alias(&name) {
        return Err(NativeDeploymentError::new(format!(
            "{path}.name \"{name}\" is reserved as a legacy preset alias."
        )));
    }
    let title = normalize_title(
        &required_string(object, "title", path)?,
        &format!("{path}.title"),
    )?;
    let description = normalize_description(
        &optional_string(object, "description", path, "")?,
        &format!("{path}.description"),
    )?;
    let requires_endpoint = optional_bool(object, "requiresEndpoint", path, true)?;
    let builtin = optional_bool(object, "builtin", path, false)?;
    let editable = optional_bool(object, "editable", path, true)?;

    let roster = string_array(
        required_value(object, "agents", path)?,
        &format!("{path}.agents"),
        false,
    )?;
    validate_roster(&roster, &format!("{path}.agents"), agents)?;
    let entry = required_string(object, "entry", path)?;
    if !roster.contains(&entry) {
        return Err(NativeDeploymentError::new(format!(
            "{path}.entry names \"{entry}\", which is not a member of this harness."
        )));
    }
    let ranks = parse_ranks(
        required_value(object, "ranks", path)?,
        &roster,
        &entry,
        &format!("{path}.ranks"),
    )?;
    let tools = string_array(
        required_value(object, "tools", path)?,
        &format!("{path}.tools"),
        true,
    )?;
    let environment_tools = match object.get("environmentTools") {
        Some(value) => string_array(value, &format!("{path}.environmentTools"), true)?,
        None => Vec::new(),
    };

    let agent_models = match object.get("agentModels") {
        Some(value) => string_map(value, &format!("{path}.agentModels"))?,
        None => BTreeMap::new(),
    };
    validate_member_map(&agent_models, &roster, &format!("{path}.agentModels"))?;
    let agent_models = agent_models
        .into_iter()
        .map(|(agent, model)| {
            normalize_model(&model, &format!("{path}.agentModels.{agent}"))
                .map(|model| (agent, model))
        })
        .collect::<Result<BTreeMap<_, _>, _>>()?;

    let default_model = match object.get("defaultModel") {
        None | Some(Value::Null) => None,
        Some(Value::String(model)) => {
            let model = model.trim();
            if model.is_empty() {
                None
            } else {
                Some(normalize_model(model, &format!("{path}.defaultModel"))?)
            }
        }
        Some(_) => {
            return Err(NativeDeploymentError::new(format!(
                "{path}.defaultModel must be a model id string or null."
            )));
        }
    };

    let agent_instructions = match object.get("agentInstructions") {
        Some(value) => string_map(value, &format!("{path}.agentInstructions"))?,
        None => BTreeMap::new(),
    };
    validate_member_map(
        &agent_instructions,
        &roster,
        &format!("{path}.agentInstructions"),
    )?;
    let agent_instructions = agent_instructions
        .into_iter()
        .map(|(agent, instruction)| {
            normalize_instruction(&instruction, &format!("{path}.agentInstructions.{agent}"))
                .map(|instruction| (agent, instruction))
        })
        .collect::<Result<BTreeMap<_, _>, _>>()?;

    let agent_colors = match object.get("agentColors") {
        Some(value) => string_map(value, &format!("{path}.agentColors"))?,
        None => BTreeMap::new(),
    };
    validate_member_map(&agent_colors, &roster, &format!("{path}.agentColors"))?;
    let agent_colors = agent_colors
        .into_iter()
        .map(|(agent, color)| {
            normalize_color(&color, &format!("{path}.agentColors.{agent}"))
                .map(|color| (agent, color))
        })
        .collect::<Result<BTreeMap<_, _>, _>>()?;

    let agent_prefixes = match object.get("agentPrefixes") {
        Some(value) => parse_prefixes(value, &roster, &format!("{path}.agentPrefixes"))?,
        None => BTreeMap::new(),
    };

    let template = match object.get("template") {
        None => Some("live".to_string()),
        Some(Value::Null) => None,
        Some(Value::String(template)) if template == "live" => Some("live".to_string()),
        Some(Value::String(template)) => {
            return Err(NativeDeploymentError::new(format!(
                "{path}.template \"{template}\" is unsupported; native JSON has no TypeScript factory callback."
            )));
        }
        Some(_) => {
            return Err(NativeDeploymentError::new(format!(
                "{path}.template must be \"live\" or null."
            )));
        }
    };
    let live = object.get("live").cloned();

    if native_builtin {
        let builtin = shipped
            .iter()
            .find(|preset| preset.name == name)
            .ok_or_else(|| {
                NativeDeploymentError::new(format!(
                    "{path} marks unknown native builtin \"{name}\"."
                ))
            })?;
        return Ok(NativePreset {
            descriptor: builtin.clone(),
            document: object.clone(),
            native_builtin: true,
        });
    }

    Ok(NativePreset {
        descriptor: HarnessDescriptor {
            name,
            title,
            description,
            requires_endpoint,
            entry,
            ranks,
            agents: roster,
            tools,
            environment_tools,
            agent_models,
            default_model,
            agent_instructions,
            agent_colors,
            agent_prefixes,
            builtin,
            editable,
            template,
            live,
        },
        document: object.clone(),
        native_builtin: false,
    })
}

// ---------------------------------------------------------------------------
// Known native plugin metadata validation
// ---------------------------------------------------------------------------

fn setting_json(setting: &PluginSettingDescriptor) -> Value {
    let mut object = Map::new();
    object.insert("key".to_string(), Value::String(setting.key.to_string()));
    object.insert(
        "label".to_string(),
        Value::String(setting.label.to_string()),
    );
    object.insert(
        "type".to_string(),
        Value::String(
            match setting.kind {
                PluginSettingType::Number => "number",
                PluginSettingType::String => "string",
                PluginSettingType::Boolean => "boolean",
            }
            .to_string(),
        ),
    );
    object.insert("default".to_string(), setting.default.to_json());
    if let Some(min) = setting.min {
        object.insert("min".to_string(), plugins::number_to_json(min));
    }
    if let Some(max) = setting.max {
        object.insert("max".to_string(), plugins::number_to_json(max));
    }
    if let Some(step) = setting.step {
        object.insert("step".to_string(), plugins::number_to_json(step));
    }
    if let Some(description) = setting.description {
        object.insert(
            "description".to_string(),
            Value::String(description.to_string()),
        );
    }
    Value::Object(object)
}

fn settings_json(metadata: &PluginMetadata) -> Value {
    Value::Array(metadata.settings.iter().map(setting_json).collect())
}

fn strings_json(values: &[&str]) -> Value {
    Value::Array(
        values
            .iter()
            .map(|value| Value::String((*value).to_string()))
            .collect(),
    )
}

fn expect_metadata_field(
    object: &Map<String, Value>,
    key: &str,
    expected: Value,
    path: &str,
) -> Result<(), NativeDeploymentError> {
    if let Some(actual) = object.get(key)
        && actual != &expected
    {
        return Err(NativeDeploymentError::new(format!(
            "{path}.{key} does not match the Rust built-in descriptor; expected {expected}."
        )));
    }
    Ok(())
}

fn metadata_values_equal(actual: &Value, expected: &Value) -> bool {
    if actual == expected {
        return true;
    }
    // JSON has one numeric value space. Accept an integral float spelling (600000.0) when it is
    // exactly the same finite number as the catalogue's integer spelling (600000).
    match (actual.as_f64(), expected.as_f64()) {
        (Some(actual), Some(expected)) => {
            actual.is_finite() && expected.is_finite() && actual == expected
        }
        _ => false,
    }
}

fn validate_setting_metadata(
    actual: &Value,
    expected: &Value,
    path: &str,
) -> Result<(), NativeDeploymentError> {
    let actual_entries = actual.as_array().ok_or_else(|| {
        NativeDeploymentError::new(format!("{path} must be an array of setting descriptors."))
    })?;
    let expected_entries = expected
        .as_array()
        .expect("settings_json always emits an array");
    if actual_entries.len() != expected_entries.len() {
        return Err(NativeDeploymentError::new(format!(
            "{path} does not match the Rust built-in settings descriptor."
        )));
    }
    for (index, (actual, expected)) in actual_entries.iter().zip(expected_entries).enumerate() {
        let setting_path = format!("{path}[{index}]");
        let actual_object = actual.as_object().ok_or_else(|| {
            NativeDeploymentError::new(format!("{setting_path} must be an object."))
        })?;
        let expected_object = expected
            .as_object()
            .expect("setting_json always emits an object");
        for key in [
            "key",
            "label",
            "type",
            "default",
            "min",
            "max",
            "step",
            "description",
        ] {
            match (actual_object.get(key), expected_object.get(key)) {
                (Some(actual), Some(expected)) if metadata_values_equal(actual, expected) => {}
                (None, None) => {}
                _ => {
                    return Err(NativeDeploymentError::new(format!(
                        "{setting_path}.{key} does not match the Rust built-in setting descriptor."
                    )));
                }
            }
        }
        // Display-only group/parentKey metadata is preserved in `document`; it has no runtime
        // semantics and therefore cannot alter the canonical settings store.
        if let Some(group) = actual_object.get("group") {
            let group = group.as_object().ok_or_else(|| {
                NativeDeploymentError::new(format!("{setting_path}.group must be an object."))
            })?;
            if group.get("id").and_then(Value::as_str).is_none()
                || group.get("title").and_then(Value::as_str).is_none()
            {
                return Err(NativeDeploymentError::new(format!(
                    "{setting_path}.group requires string id and title."
                )));
            }
        }
        if let Some(parent) = actual_object.get("parentKey") {
            if parent.as_str().is_none() {
                return Err(NativeDeploymentError::new(format!(
                    "{setting_path}.parentKey must be a string."
                )));
            }
        }
    }
    Ok(())
}

fn parse_plugin(value: &Value, path: &str) -> Result<NativePlugin, NativeDeploymentError> {
    reject_executable_callbacks(value, path)?;
    let object = value
        .as_object()
        .ok_or_else(|| NativeDeploymentError::new(format!("{path} must be a JSON object.")))?;
    if object.contains_key("metadata") {
        return Err(NativeDeploymentError::new(format!(
            "{path}.metadata is unsupported; plugin metadata must be flattened."
        )));
    }
    for key in [
        "module",
        "modulePath",
        "path",
        "runtime",
        "implementation",
        "implementationPath",
        "entry",
        "executable",
        "behavior",
        "behaviorPath",
        "handlerPath",
        "callbackPath",
        "setupPath",
        "main",
        "tools",
        "agents",
        "commands",
    ] {
        if object.contains_key(key) {
            return Err(NativeDeploymentError::new(format!(
                "{path}.{key} is unknown executable plugin behavior; only Rust built-in plugin descriptors and settings metadata are supported."
            )));
        }
    }
    if !optional_bool(object, "native", path, false)? {
        return Err(NativeDeploymentError::new(format!(
            "{path} must set native:true."
        )));
    }
    let name = required_string(object, "name", path)?;
    let metadata = plugins::metadata_of(&name).ok_or_else(|| {
        NativeDeploymentError::new(format!(
            "Unknown native plugin \"{name}\"; only Rust built-in plugin descriptors are supported."
        ))
    })?;

    expect_metadata_field(
        object,
        "title",
        Value::String(metadata.title.to_string()),
        path,
    )?;
    expect_metadata_field(
        object,
        "description",
        Value::String(metadata.description.to_string()),
        path,
    )?;
    expect_metadata_field(
        object,
        "version",
        Value::String(metadata.version.to_string()),
        path,
    )?;
    expect_metadata_field(object, "tags", strings_json(metadata.tags), path)?;
    expect_metadata_field(object, "hooks", strings_json(metadata.hooks), path)?;
    let builtin = name.as_str() != CHAT_PRELOAD_PLUGIN_NAME;
    expect_metadata_field(object, "builtin", Value::Bool(builtin), path)?;
    if let Some(prompt) = plugins::system_prompt_of(&name) {
        expect_metadata_field(
            object,
            "systemPrompt",
            Value::String(prompt.to_string()),
            path,
        )?;
    } else if object.contains_key("systemPrompt") {
        return Err(NativeDeploymentError::new(format!(
            "{path}.systemPrompt is not declared by the Rust built-in plugin."
        )));
    }

    // Validate supplied settings even when their values happen to be equal after JSON number
    // normalization. This keeps malformed metadata from being hidden by canonical metadata.
    if let Some(settings) = object.get("settings") {
        validate_setting_metadata(
            settings,
            &settings_json(metadata),
            &format!("{path}.settings"),
        )?;
    }

    Ok(NativePlugin {
        name,
        metadata,
        document: object.clone(),
    })
}

// ---------------------------------------------------------------------------
// Stable insertion-ordered composition and A2 tombstone restoration
// ---------------------------------------------------------------------------

fn normalize_names(names: &[String]) -> Vec<String> {
    let mut normalized = Vec::new();
    for name in names {
        let name = name.trim();
        if !name.is_empty() && !normalized.iter().any(|existing| existing == name) {
            normalized.push(name.to_string());
        }
    }
    normalized
}

fn shipped_named(shipped: &[HarnessDescriptor], name: &str) -> Option<HarnessDescriptor> {
    shipped.iter().find(|preset| preset.name == name).cloned()
}

fn empty_preset(descriptor: HarnessDescriptor, native_builtin: bool) -> NativePreset {
    NativePreset {
        descriptor,
        document: Map::new(),
        native_builtin,
    }
}

fn insert_or_replace(
    entries: &mut Vec<NativePreset>,
    preset: NativePreset,
) -> Result<(), NativeDeploymentError> {
    let name = preset.descriptor.name.clone();
    if let Some(position) = entries
        .iter()
        .position(|entry| entry.descriptor.name == name)
    {
        // Vec assignment is the Rust equivalent of Map.set: replacement never changes order.
        entries[position] = preset;
        return Ok(());
    }
    if entries
        .iter()
        .any(|entry| entry.descriptor.name.eq_ignore_ascii_case(&name))
    {
        return Err(NativeDeploymentError::new(format!(
            "Native preset name \"{name}\" conflicts case-insensitively with an existing preset."
        )));
    }
    entries.push(preset);
    Ok(())
}

fn compose_manifest(
    manifest: &NativeDeploymentManifest,
    deleted_builtins: &[String],
) -> Result<NativeDeployment, NativeDeploymentError> {
    let required = manifest.required_presets.clone();
    // Required metadata does not erase a durable deletion. Keep required names in the tombstone
    // set so composition, restore, and recomposition all honor the operator's decision.
    let deleted = normalize_names(deleted_builtins);
    // Keep origin metadata even for descriptors suppressed by a tombstone. The registry uses it
    // after a restart to recognize the same manifest cards when an explicit recreate is requested.
    let manifest_custom = manifest
        .presets
        .iter()
        .filter(|preset| !preset.native_builtin)
        .map(|preset| preset.descriptor.name.clone())
        .collect::<Vec<String>>();
    let shipped = presets::shipped_presets();
    let mut entries: Vec<NativePreset> = Vec::new();

    // An active required chat is inserted first and is always the exact Rust built-in definition.
    // A durable chat tombstone suppresses this seed just like every other built-in deletion.
    if !deleted.iter().any(|name| name == REQUIRED_CHAT_PRESET) {
        let chat = shipped_named(&shipped, REQUIRED_CHAT_PRESET).ok_or_else(|| {
            NativeDeploymentError::new(
                "Rust shipped catalogue is missing the required chat preset.",
            )
        })?;
        insert_or_replace(&mut entries, empty_preset(chat, true))?;
    }

    // Seed shipped definitions only when requested or explicitly required. Tombstones suppress
    // shipped entries before manifest/saved-row replacements are applied, matching A2 restore order.
    for preset in &shipped {
        if preset.name == REQUIRED_CHAT_PRESET {
            continue;
        }
        let required_preset = required.iter().any(|name| name == &preset.name);
        if (!manifest.include_shipped && !required_preset) || deleted.contains(&preset.name) {
            continue;
        }
        insert_or_replace(&mut entries, empty_preset(preset.clone(), true))?;
    }

    // Apply sender descriptors after shipped seeding. Native builtin placeholders remain subject to
    // include_shipped/tombstones; ordinary custom descriptors are saved-row-like replacements.
    for preset in &manifest.presets {
        let name = &preset.descriptor.name;
        let required_preset = required.iter().any(|required| required == name);
        if name.as_str() == REQUIRED_CHAT_PRESET {
            // A tombstoned sender chat must not reinsert the built-in after the initial seed was
            // suppressed. DELETE therefore wins over both composition paths.
            if deleted.contains(name) {
                continue;
            }
            // The generated card is validated above, but Rust's complete built-in card wins. Keep
            // its raw document so the weaker sender card is not silently lost from diagnostics.
            let mut authoritative = empty_preset(
                shipped_named(&shipped, REQUIRED_CHAT_PRESET).ok_or_else(|| {
                    NativeDeploymentError::new("Rust shipped catalogue is missing chat.")
                })?,
                true,
            );
            authoritative.document = preset.document.clone();
            insert_or_replace(&mut entries, authoritative)?;
            continue;
        }
        if preset.native_builtin {
            if (!manifest.include_shipped && !required_preset) || deleted.contains(name) {
                continue;
            }
            let descriptor = shipped_named(&shipped, name).ok_or_else(|| {
                NativeDeploymentError::new(format!(
                    "Native builtin placeholder \"{name}\" has no Rust shipped definition."
                ))
            })?;
            let mut placeholder = empty_preset(descriptor, true);
            placeholder.document = preset.document.clone();
            insert_or_replace(&mut entries, placeholder)?;
            continue;
        }
        if (preset.descriptor.builtin || !preset.native_builtin) && deleted.contains(name) {
            // DELETE wins over manifest re-supply. A custom descriptor is not a saved-row update:
            // its tombstone is the durable operator decision and must survive composition. An
            // explicit POST /harnesses recreate clears that tombstone in HarnessRegistry::create.
            continue;
        }
        insert_or_replace(&mut entries, preset.clone())?;
    }

    // An active required custom name cannot be satisfied by include_shipped alone; fail clearly
    // instead of silently dropping it. A tombstoned required name is intentionally absent and must
    // not make an otherwise valid deletion/composition fail.
    for name in &required {
        if deleted.contains(name) {
            continue;
        }
        if !entries.iter().any(|entry| &entry.descriptor.name == name) {
            return Err(NativeDeploymentError::new(format!(
                "Required preset \"{name}\" has no native descriptor and is not a Rust shipped preset."
            )));
        }
    }

    Ok(NativeDeployment {
        presets: entries,
        plugins: manifest.plugins.clone(),
        required_presets: required,
        deleted_builtins: deleted,
        manifest_custom,
    })
}
