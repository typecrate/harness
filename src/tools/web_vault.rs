//! Narrow `services-exa` vault loader for web-search credentials.
//!
//! The artifact contract is the same one `packages/typecrate/provider/src/vault.rs`
//! implements for the wider provider scope, reduced to the one vendor this harness
//! consumes: vendor `exa`, key slot `exa_api_keys`, endpoint slot
//! `exa_api_endpoints`, and consumer `services-exa`. Values are parsed and selected
//! at runtime from the generated JSON; neither the key nor the endpoint is baked
//! into Rust. The fixed artifact path matches `build.rs`'s
//! `rerun-if-changed` target.

use std::path::{Path, PathBuf};

use serde::Deserialize;

/// The exact generated scope this harness is allowed to read.
pub const CONSUMER: &str = "services-exa";
/// The one vendor in that scope.
pub const VENDOR: &str = "exa";
/// The secret credential slot.
pub const KEY_SLOT: &str = "exa_api_keys";
/// The public endpoint slot.
pub const ENDPOINT_SLOT: &str = "exa_api_endpoints";
/// The package identity every vault artifact must carry.
pub const PACKAGE_NAME: &str = "@config/vault";
/// The only artifact schema version understood here.
pub const SCHEMA_VERSION: u32 = 1;
/// The exact least-privilege regeneration command quoted by failures and docs.
pub const REGENERATION_COMMAND: &str =
    "yarn workspace @config/vault export -- --consumer services-exa";
/// Manifest-relative generated artifact. `build.rs` watches this same file.
pub const DEFAULT_ARTIFACT: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../../config/vault/generated/services-exa.json"
);

/// A credential that must not reach a formatted diagnostic by accident.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize)]
#[serde(transparent)]
struct Secret(String);

impl Secret {
    fn expose(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Debug for Secret {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("Secret(\"<redacted>\")")
    }
}

/// The five classes emitted by `config/vault`; this loader only treats `valid`
/// key entries as usable credentials.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Validity {
    Valid,
    Keyless,
    Placeholder,
    Invalid,
    Empty,
}

impl Validity {
    fn as_str(self) -> &'static str {
        match self {
            Self::Valid => "valid",
            Self::Keyless => "keyless",
            Self::Placeholder => "placeholder",
            Self::Invalid => "invalid",
            Self::Empty => "empty",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum SlotKind {
    Keys,
    Endpoints,
    Usernames,
    ServiceEndpoints,
}

impl SlotKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Keys => "keys",
            Self::Endpoints => "endpoints",
            Self::Usernames => "usernames",
            Self::ServiceEndpoints => "service_endpoints",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Nesting {
    Flat,
    Nested,
}

impl Nesting {
    fn as_str(self) -> &'static str {
        match self {
            Self::Flat => "flat",
            Self::Nested => "nested",
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
struct Sentinels {
    keyless: Vec<String>,
    invalid: Vec<String>,
    placeholder: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
struct Entry {
    label: String,
    value: Option<Secret>,
    validity: Validity,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
struct Slot {
    id: String,
    kind: SlotKind,
    secret: bool,
    optional: bool,
    retired: bool,
    nesting: Nesting,
    entries: Vec<Entry>,
    r#default: Option<Secret>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
struct Vendor {
    id: String,
    slots: Vec<Slot>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
struct Document {
    schema_version: u32,
    package: String,
    consumers: Vec<String>,
    sentinels: Sentinels,
    vendors: Vec<Vendor>,
}

/// The two values this narrow scope can activate. Both preserve the source
/// document's order and take the first entry whose validated class is `valid`.
#[derive(Clone, PartialEq, Eq)]
pub struct WebVault {
    pub key: String,
    pub endpoint: Option<String>,
}

impl std::fmt::Debug for WebVault {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("WebVault { key: Secret(\"<redacted>\"), endpoint: ")?;
        formatter.write_str(&format!("{:?}", self.endpoint))?;
        formatter.write_str(" }")
    }
}

/// Why the artifact could not supply web-search configuration. Every message is
/// structural: names, labels, kinds and classes, never an entry value.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{cause}")]
pub struct WebVaultProblem {
    /// `missing` for an absent unreadable artifact; `invalid` for a document
    /// that exists but failed the contract.
    pub failure: WebVaultFailure,
    cause: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WebVaultFailure {
    /// The generated file is absent or unreadable (normal on a fresh standalone
    /// checkout before the first explicit export).
    Missing,
    /// The file exists but is not a trustworthy `services-exa` document.
    Invalid,
}

impl WebVaultProblem {
    #[must_use]
    pub fn failure(&self) -> WebVaultFailure {
        self.failure
    }

    #[must_use]
    pub fn message(&self) -> &str {
        &self.cause
    }
}

/// Reads the fixed manifest-relative artifact. The path is injected by callers
/// for pure tests; production uses [`DEFAULT_ARTIFACT`].
///
/// # Errors
///
/// [`WebVaultFailure::Missing`] when the file cannot be read, or
/// [`WebVaultFailure::Invalid`] when its bytes violate the `services-exa`
/// contract. Messages contain no credential value.
pub fn load_from_path(path: impl AsRef<Path>) -> Result<WebVault, WebVaultProblem> {
    let path = path.as_ref();
    let text = std::fs::read_to_string(path).map_err(|error| WebVaultProblem {
        failure: WebVaultFailure::Missing,
        cause: format!("could not read config/vault/generated/{CONSUMER}.json: {error}"),
    })?;

    load_from_str(&text)
}

/// Parses and validates an artifact held in memory. This is the pure seam used
/// by focused tests; it reads neither the filesystem nor the process environment.
///
/// # Errors
///
/// A value-free [`WebVaultProblem`] describing every safe structural problem.
pub fn load_from_str(text: &str) -> Result<WebVault, WebVaultProblem> {
    let document: Document = serde_json::from_str(text).map_err(|_| WebVaultProblem {
        failure: WebVaultFailure::Invalid,
        cause: format!(
            "the artifact is not a valid {CONSUMER} vault document with the expected shape"
        ),
    })?;

    let problems = validate(&document);

    if !problems.is_empty() {
        return Err(WebVaultProblem {
            failure: WebVaultFailure::Invalid,
            cause: format!(
                "the {CONSUMER} vault artifact was rejected: {}",
                problems.join("; ")
            ),
        });
    }

    let vendor = document
        .vendors
        .iter()
        .find(|vendor| vendor.id == VENDOR)
        .expect("validation found the only exa vendor");
    let keys = vendor
        .slot(KEY_SLOT)
        .expect("validation found the key slot");
    let endpoints = vendor
        .slot(ENDPOINT_SLOT)
        .expect("validation found the endpoint slot");

    let key = first_valid(keys)
        .map(|entry| entry.value.as_ref().expect("validated").expose().to_owned())
        .ok_or_else(|| WebVaultProblem {
            failure: WebVaultFailure::Invalid,
            cause: format!("the {KEY_SLOT} slot has no usable valid entry"),
        })?;

    Ok(WebVault {
        key,
        endpoint: first_valid(endpoints)
            .map(|entry| entry.value.as_ref().expect("validated").expose().to_owned()),
    })
}

fn validate(document: &Document) -> Vec<String> {
    let mut problems = Vec::new();

    if document.schema_version != SCHEMA_VERSION {
        problems.push(format!(
            "schema_version {} is not {SCHEMA_VERSION}",
            document.schema_version
        ));
    }
    if document.package != PACKAGE_NAME {
        problems.push(format!(
            "package {} is not {PACKAGE_NAME}",
            document.package
        ));
    }
    if document
        .consumers
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>()
        != [CONSUMER]
    {
        problems.push(format!(
            "consumers must be exactly [\"{CONSUMER}\"], got {}",
            document.consumers.len()
        ));
    }

    validate_sentinels(&document.sentinels, &mut problems);

    if document.vendors.len() != 1 || document.vendors[0].id != VENDOR {
        problems.push(format!(
            "vendors must contain exactly one vendor `{VENDOR}`"
        ));
    }

    if let Some(vendor) = document.vendors.iter().find(|vendor| vendor.id == VENDOR) {
        if vendor.slots.len() != 2 {
            problems.push(format!(
                "vendor `{VENDOR}` must carry exactly the {KEY_SLOT} and {ENDPOINT_SLOT} slots"
            ));
        }

        validate_slot(
            vendor,
            KEY_SLOT,
            SlotKind::Keys,
            true,
            false,
            &document.sentinels,
            &mut problems,
        );
        validate_slot(
            vendor,
            ENDPOINT_SLOT,
            SlotKind::Endpoints,
            false,
            true,
            &document.sentinels,
            &mut problems,
        );
    }

    problems
}

fn validate_sentinels(sentinels: &Sentinels, problems: &mut Vec<String>) {
    if sentinels.keyless.is_empty() {
        problems.push("sentinels.keyless is empty".to_owned());
    }
    if sentinels.invalid.is_empty() {
        problems.push("sentinels.invalid is empty".to_owned());
    }

    for (name, values) in [
        ("sentinels.keyless", &sentinels.keyless),
        ("sentinels.invalid", &sentinels.invalid),
        ("sentinels.placeholder", &sentinels.placeholder),
    ] {
        let mut seen = std::collections::HashSet::new();

        for (index, value) in values.iter().enumerate() {
            if value.trim().is_empty() {
                problems.push(format!("{name}[{index}] is empty"));
            }
            if !seen.insert(value.as_str()) {
                problems.push(format!("{name}[{index}] repeats `{value}`"));
            }
        }
    }
}

fn validate_slot(
    vendor: &Vendor,
    id: &str,
    kind: SlotKind,
    secret: bool,
    optional: bool,
    sentinels: &Sentinels,
    problems: &mut Vec<String>,
) {
    let Some(slot) = vendor.slot(id) else {
        problems.push(format!("vendor `{VENDOR}` has no {id} slot"));
        return;
    };

    if slot.kind != kind {
        problems.push(format!(
            "{id} kind is `{}` but the contract requires `{}`",
            slot.kind.as_str(),
            kind.as_str()
        ));
    }
    if slot.secret != secret {
        problems.push(format!(
            "{id} secret is {secret} but the kind-derived contract requires {secret}"
        ));
    }
    if slot.optional != optional {
        problems.push(format!(
            "{id} optional is {optional} but the kind-derived contract requires {optional}"
        ));
    }
    if slot.retired {
        problems.push(format!("{id} is retired although {CONSUMER} reads it"));
    }
    if slot.nesting != Nesting::Flat {
        problems.push(format!(
            "{id} nesting is `{}` but this scope requires `flat`",
            slot.nesting.as_str()
        ));
    }
    if slot.entries.is_empty() {
        problems.push(format!("{id} has no entries"));
        return;
    }

    let mut labels = std::collections::HashSet::new();

    for (index, entry) in slot.entries.iter().enumerate() {
        let path = format!("{id} entries[{index}] (`{}`)", entry.label);

        if entry.label.trim().is_empty() {
            problems.push(format!("{id} entries[{index}] has an empty label"));
        }
        if !labels.insert(entry.label.as_str()) {
            problems.push(format!("{path} repeats a sibling label"));
        }

        let Some(value) = entry.value.as_ref() else {
            problems.push(format!("{path} has value null in a flat slot"));
            continue;
        };
        let expected = classify(value.expose(), sentinels);

        if entry.validity != expected {
            problems.push(format!(
                "{path} declares validity `{}` but its vocabulary classifies it `{}`",
                entry.validity.as_str(),
                expected.as_str()
            ));
        }
    }

    let Some(head) = slot.entries.first() else {
        return;
    };
    let head_value = head.value.as_ref();

    match (slot.r#default.as_ref(), head_value) {
        (Some(default), Some(head)) if default != head => {
            problems.push(format!("{id} default disagrees with entries[0].value"));
        }
        _ => {}
    }
}

impl Vendor {
    fn slot(&self, id: &str) -> Option<&Slot> {
        self.slots.iter().find(|slot| slot.id == id)
    }
}

fn first_valid(slot: &Slot) -> Option<&Entry> {
    slot.entries
        .iter()
        .find(|entry| entry.validity == Validity::Valid)
}

fn classify(value: &str, sentinels: &Sentinels) -> Validity {
    let trimmed = value.trim();

    if trimmed.is_empty() {
        return Validity::Empty;
    }
    if contains(trimmed, &sentinels.keyless) || trimmed == "none" {
        return Validity::Keyless;
    }
    if contains(trimmed, &sentinels.invalid)
        || ["NotAvailable", "error", "null", "undefined"].contains(&trimmed)
    {
        return Validity::Invalid;
    }
    if trimmed.ends_with("_PLACEHOLDER") || contains(trimmed, &sentinels.placeholder) {
        return Validity::Placeholder;
    }
    Validity::Valid
}

fn contains(value: &str, values: &[String]) -> bool {
    values.iter().any(|candidate| candidate.trim() == value)
}

/// The path used by the production runtime. Exposed so callers and tests can
/// name the same fixed artifact without duplicating the manifest-relative rule.
#[must_use]
pub fn default_artifact_path() -> PathBuf {
    PathBuf::from(DEFAULT_ARTIFACT)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn fixture(key_value: serde_json::Value, key_validity: &'static str) -> String {
        fixture_with_key(key_value, key_validity).to_string()
    }

    fn fixture_with_key(
        key_value: serde_json::Value,
        key_validity: &'static str,
    ) -> serde_json::Value {
        json!({
            "schema_version": 1,
            "package": "@config/vault",
            "consumers": ["services-exa"],
            "sentinels": {
                "keyless": ["none"],
                "invalid": ["NotAvailable", "error", "null", "undefined"],
                "placeholder": ["EXA_API_KEY_PLACEHOLDER"]
            },
            "vendors": [{
                "id": "exa",
                "slots": [
                    {
                        "id": "exa_api_keys",
                        "kind": "keys",
                        "secret": true,
                        "optional": false,
                        "retired": false,
                        "nesting": "flat",
                        "entries": [{
                            "label": "Primary",
                            "value": key_value,
                            "validity": key_validity
                        }],
                        "default": key_value
                    },
                    {
                        "id": "exa_api_endpoints",
                        "kind": "endpoints",
                        "secret": false,
                        "optional": true,
                        "retired": false,
                        "nesting": "flat",
                        "entries": [{
                            "label": "STANDARD",
                            "value": "https://api.exa.ai/search",
                            "validity": "valid"
                        }],
                        "default": "https://api.exa.ai/search"
                    }
                ]
            }]
        })
    }

    #[test]
    fn a_valid_document_selects_the_first_valid_key_and_endpoint() {
        let vault = load_from_str(&fixture(json!("fake-exa-key"), "valid")).expect("valid");

        assert_eq!(vault.key, "fake-exa-key");
        assert_eq!(vault.endpoint.as_deref(), Some("https://api.exa.ai/search"));
        assert!(!format!("{vault:?}").contains("fake-exa-key"));
    }

    #[test]
    fn an_unusable_head_falls_through_to_the_next_valid_entry_in_document_order() {
        let mut document = fixture_with_key(json!("EXA_API_KEY_PLACEHOLDER"), "placeholder");
        document["vendors"][0]["slots"][0]["entries"]
            .as_array_mut()
            .expect("entries")
            .push(json!({
                "label": "Secondary",
                "value": "fake-second-exa-key",
                "validity": "valid"
            }));

        let vault =
            load_from_str(&document.to_string()).expect("the valid second entry activates search");

        assert_eq!(vault.key, "fake-second-exa-key");
    }

    #[test]
    fn an_unusable_key_fails_closed_without_echoing_its_value() {
        for (value, validity) in [
            (json!("   "), "empty"),
            (json!("EXA_API_KEY_PLACEHOLDER"), "placeholder"),
            (json!("NotAvailable"), "invalid"),
        ] {
            let expected = value.to_string();
            let problem = load_from_str(&fixture(value, validity))
                .expect_err("an unusable key must not activate search");

            assert!(!problem.message().contains("fake-exa-key"));
            assert!(!problem.message().contains(&expected));
        }
    }

    #[test]
    fn wrong_scope_vendor_or_slot_is_rejected() {
        let mut wrong_scope = fixture_with_key(json!("fake-exa-key"), "valid");
        wrong_scope["consumers"] = json!(["all"]);

        let wrong_vendor = {
            let mut document = fixture_with_key(json!("fake-exa-key"), "valid");
            document["vendors"][0]["id"] = json!("other");
            document
        };

        let wrong_slot = {
            let mut document = fixture_with_key(json!("fake-exa-key"), "valid");
            document["vendors"][0]["slots"][0]["id"] = json!("wrong_api_keys");
            document
        };

        for document in [wrong_scope, wrong_vendor, wrong_slot] {
            assert!(load_from_str(&document.to_string()).is_err());
        }
    }

    #[test]
    fn a_missing_artifact_is_distinct_from_an_invalid_artifact() {
        let problem = load_from_path(
            PathBuf::from(
                std::env::var("CARGO_MANIFEST_DIR").expect("cargo supplies the manifest directory"),
            )
            .join("../../no-such-services-exa.json"),
        )
        .expect_err("a fresh standalone checkout has no generated artifact");

        assert_eq!(problem.failure(), WebVaultFailure::Missing);
    }

    #[test]
    fn malformed_json_does_not_echo_a_quoted_value() {
        let problem = load_from_str(r#"{"package":"fake-secret-value"}"#)
            .expect_err("a partial document is malformed");

        assert_eq!(problem.failure(), WebVaultFailure::Invalid);
        assert!(!problem.message().contains("fake-secret-value"));
    }

    #[test]
    fn secret_debug_is_redacted() {
        let secret = Secret("fake-exa-secret".to_owned());

        assert_eq!(format!("{secret:?}"), "Secret(\"<redacted>\")");
    }
}
