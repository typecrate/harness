//! A49 host-adapter tests for composed native registry and plugin catalogues.
//!
//! These tests use only the accepted JSON fixtures and deterministic in-memory records. They do not
//! start a provider, listener, or filesystem store.

use serde_json::{Map, json};
use typecrate_harness::agents::AgentCatalogue;
use typecrate_harness::config::ServerConfig;
use typecrate_harness::deployment::NativeDeploymentManifest;
use typecrate_harness::persistence::HarnessPresetRecord;
use typecrate_harness::plugins::PluginSettingsStore;
use typecrate_harness::registry::{HarnessDescriptor, HarnessRegistry, presets};
use typecrate_harness::runtime::{self as harness_runtime, RuntimeRoot};

const DEFAULT_A9: &str = include_str!("fixtures/deployment/default-a9.json");
const CUSTOM_REQUIRED: &str = include_str!("fixtures/deployment/custom-required.json");

// The runtime cache and deployment registry are process-static; serialize only the tests that
// construct runtimes in this integration binary.
static RUNTIME_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn strings(values: &[&str]) -> Vec<String> {
    values.iter().map(|value| (*value).to_string()).collect()
}

fn manifest(raw: &str) -> NativeDeploymentManifest {
    NativeDeploymentManifest::parse(raw).expect("the accepted native fixture parses")
}

fn record_of(
    descriptor: &HarnessDescriptor,
    name: &str,
    title: &str,
    builtin: bool,
) -> HarnessPresetRecord {
    let mut record = descriptor.to_record();
    record.name = name.to_owned();
    record.title = title.to_owned();
    record.builtin = builtin;
    record
}

fn shipped_named(name: &str) -> HarnessDescriptor {
    presets::shipped_presets()
        .into_iter()
        .find(|preset| preset.name == name)
        .expect("the Rust shipped fixture exists")
}

#[test]
fn native_composition_replaces_host_cards_and_preserves_unrelated_durable_state() {
    let deployment = manifest(DEFAULT_A9)
        .compose(&strings(&["general", "retired-card"]))
        .expect("the default A9 deployment composes");
    assert_eq!(deployment.names(), strings(&["chat", "pure", "extra"]));

    let chat = deployment.descriptor("chat").expect("required chat");
    assert_eq!(chat, &shipped_named("chat"));
    assert_eq!(chat.agents, strings(&["instruct"]));
    assert_eq!(chat.entry, "instruct");
    assert_eq!(
        chat.ranks.get("instruct"),
        Some(&typecrate_harness::contract::AgentRank::A)
    );
    assert!(chat.tools.is_empty());
    assert!(chat.environment_tools.is_empty());
    assert_eq!(
        chat.agent_instructions.get("instruct").map(String::as_str),
        Some(presets::CHAT_SYSTEM_PROMPT)
    );

    let saved_chat = record_of(chat, "chat", "Obsolete chat", true);
    let saved_extra = record_of(
        deployment.descriptor("extra").expect("composed extra"),
        "extra",
        "Obsolete extra",
        false,
    );
    let saved_general = record_of(
        &shipped_named("general"),
        "general",
        "Obsolete general",
        true,
    );
    let mut saved_instruct = record_of(
        &shipped_named("instruct"),
        "instruct",
        "Excluded shipped row",
        true,
    );
    // This row is not composed (include_shipped:false) and is not tombstoned. Its stale roster must
    // not be validated or allowed to abort the native restore; the merge drops the shipped identity.
    saved_instruct.agents = vec!["missing-agent".to_owned()];
    saved_instruct.entry = Some("missing-agent".to_owned());
    saved_instruct.ranks = Some(std::collections::BTreeMap::from([(
        "missing-agent".to_owned(),
        typecrate_harness::contract::AgentRank::A,
    )]));
    let mut saved_user = record_of(
        deployment.descriptor("pure").expect("composed pure"),
        "saved-user",
        "Saved user",
        false,
    );
    saved_user
        .extra
        .insert("futureMetadata".to_owned(), json!({ "saved": true }));

    let settings = ServerConfig::default().settings();
    let agents = AgentCatalogue::builtin();
    let mut registry = HarnessRegistry::from_native(
        &settings,
        &deployment,
        vec![
            saved_chat,
            saved_extra,
            saved_general,
            saved_instruct,
            saved_user,
        ],
        &agents,
    )
    .expect("native registry restore succeeds");

    assert_eq!(
        registry.names(),
        strings(&["chat", "pure", "extra", "saved-user"]),
        "host cards keep composed order and the unrelated user row is appended"
    );
    assert_eq!(
        registry.deleted_names(),
        strings(&["general", "retired-card"])
    );
    assert_eq!(registry.get("chat"), Some(&shipped_named("chat")));
    assert_eq!(
        registry.get("extra").map(|entry| entry.title.as_str()),
        Some("Extra")
    );
    assert!(registry.get("general").is_none());

    let records = registry.to_records();
    let extra = records
        .iter()
        .find(|record| record.name == "extra")
        .expect("the native extra record survives projection");
    assert_eq!(extra.extra["futureMetadata"], json!({ "preserved": true }));
    let user = records
        .iter()
        .find(|record| record.name == "saved-user")
        .expect("the unrelated user record survives projection");
    assert_eq!(user.extra["futureMetadata"], json!({ "saved": true }));

    // A second restore over the projection is stable: host cards stay authoritative and the
    // unrelated user row/tombstones are not recreated or dropped.
    let restarted =
        HarnessRegistry::from_native(&settings, &deployment, registry.to_records(), &agents)
            .expect("the native projection restarts consistently");
    assert_eq!(restarted.names(), registry.names());
    assert_eq!(restarted.deleted_names(), registry.deleted_names());
    assert_eq!(
        restarted
            .to_records()
            .iter()
            .find(|record| record.name == "extra")
            .expect("extra survives restart")
            .extra["futureMetadata"],
        json!({ "preserved": true })
    );

    // Required chat is an ordinary durable deletion too; the receipt is durably rooted here.
    let chat = registry.delete("chat").expect("required chat is deletable");
    assert_eq!(
        chat,
        typecrate_harness::contract::DeleteHarnessResult {
            deleted: true,
            harness_name: "chat".to_string(),
            tombstoned: true,
            restored_by_restart: false,
        }
    );
    assert!(registry.get("chat").is_none());
    assert_eq!(
        registry.deleted_names(),
        strings(&["general", "retired-card", "chat"])
    );

    // An unrelated user-created row still needs no tombstone: deleting its row is the whole decision.
    let before = registry.deleted_names();
    let user = registry
        .delete("saved-user")
        .expect("the unrelated saved row deletes");
    assert!(!user.tombstoned);
    assert!(!user.restored_by_restart);
    assert_eq!(registry.deleted_names(), before);
    assert!(registry.get("saved-user").is_none());
}

#[test]
fn deleted_custom_manifest_cards_stay_gone_on_a_fresh_native_restore() {
    let settings = ServerConfig::default().settings();
    let agents = AgentCatalogue::builtin();
    let deployment = manifest(DEFAULT_A9)
        .compose_without_tombstones()
        .expect("the native manifest composes");
    let mut registry = HarnessRegistry::from_native(&settings, &deployment, Vec::new(), &agents)
        .expect("the initial native registry restores");
    // Keep the pre-delete rows deliberately: restore must honor the tombstones even if an older
    // document still contains the rows that deletion would normally have removed.
    let saved_rows = registry.to_records();

    let pure = registry.delete("pure").expect("pure can be deleted");
    let extra = registry.delete("extra").expect("extra can be deleted");
    assert!(pure.tombstoned);
    assert!(extra.tombstoned);
    assert!(!pure.restored_by_restart);
    assert!(!extra.restored_by_restart);
    assert_eq!(registry.names(), strings(&["chat"]));
    assert_eq!(registry.deleted_names(), strings(&["pure", "extra"]));

    // A fresh composition reads the durable tombstones before from_native merges saved rows.
    let restarted_deployment = manifest(DEFAULT_A9)
        .compose(&registry.deleted_names())
        .expect("the fresh native process composes with deletion tombstones");
    let restarted =
        HarnessRegistry::from_native(&settings, &restarted_deployment, saved_rows, &agents)
            .expect("the fresh native registry restores");

    assert_eq!(restarted.names(), strings(&["chat"]));
    assert_eq!(restarted.deleted_names(), strings(&["pure", "extra"]));
    assert!(restarted.get("pure").is_none());
    assert!(restarted.get("extra").is_none());
}

#[test]
fn required_custom_and_chat_deletions_survive_a_fresh_native_restore() {
    let settings = ServerConfig::default().settings();
    let agents = AgentCatalogue::builtin();
    let deployment = manifest(CUSTOM_REQUIRED)
        .compose(&strings(&["general"]))
        .expect("active required custom composition succeeds");
    assert_eq!(deployment.names(), strings(&["chat", "pure"]));

    let mut registry = HarnessRegistry::from_native(&settings, &deployment, Vec::new(), &agents)
        .expect("required custom registry restores");
    assert_eq!(registry.names(), strings(&["chat", "pure"]));
    // Required names remain internal composition metadata, never public card fields.
    for card in registry.cards() {
        let wire = serde_json::to_value(card).expect("card JSON");
        assert!(
            wire.get("required").is_none(),
            "public card omits `required`"
        );
    }
    assert!(registry.is_required("chat"));
    assert!(
        registry.is_required("pure"),
        "required composition metadata is independent of builtin provenance and deletion"
    );
    assert_eq!(
        registry.required_presets().to_vec(),
        strings(&["chat", "pure"])
    );
    assert_eq!(registry.deleted_names(), strings(&["general"]));
    let saved_rows = registry.to_records();

    let chat = registry.delete("chat").expect("required chat is deletable");
    let pure = registry
        .delete("pure")
        .expect("required custom descriptor is deletable");
    assert!(chat.tombstoned);
    assert!(pure.tombstoned);
    assert!(!chat.restored_by_restart);
    assert!(!pure.restored_by_restart);
    assert_eq!(registry.names(), Vec::<String>::new());
    assert_eq!(
        registry.deleted_names(),
        strings(&["general", "chat", "pure"])
    );

    // Recompose from the durable names and replay the pre-delete rows. Neither required card may
    // be resurrected by the manifest or by an older saved row.
    let restarted_deployment = manifest(CUSTOM_REQUIRED)
        .compose(&registry.deleted_names())
        .expect("tombstoned required names pass final validation");
    assert_eq!(restarted_deployment.names(), Vec::<String>::new());
    let restarted =
        HarnessRegistry::from_native(&settings, &restarted_deployment, saved_rows, &agents)
            .expect("the fresh native registry restores");
    assert_eq!(restarted.names(), Vec::<String>::new());
    assert_eq!(
        restarted.deleted_names(),
        strings(&["general", "chat", "pure"])
    );
    assert!(restarted.get("chat").is_none());
    assert!(restarted.get("pure").is_none());

    // Explicit recreation clears each tombstone. Native composition re-supplies its authoritative
    // descriptors; a recreated custom row does not silently replace the manifest definition.
    let mut recreated = restarted;
    let recreate = |registry: &mut HarnessRegistry, name: &str| {
        registry
            .create(
                typecrate_harness::contract::CreateHarnessRequest {
                    name: name.to_string(),
                    title: None,
                    description: None,
                    agents: Some(json!(["instruct"])),
                    entry: Some(json!("instruct")),
                    ranks: None,
                    agent_prefixes: None,
                    agent_models: None,
                    default_model: None,
                    agent_instructions: None,
                    agent_colors: None,
                },
                &agents,
            )
            .expect("the required identity can be recreated");
    };
    recreate(&mut recreated, "pure");
    assert!(!recreated.deleted_names().contains(&"pure".to_string()));
    let pure_only = manifest(CUSTOM_REQUIRED)
        .compose(&recreated.deleted_names())
        .expect("the active required custom card is validated after recreate");
    assert_eq!(pure_only.names(), strings(&["pure"]));

    recreate(&mut recreated, "chat");
    assert!(!recreated.deleted_names().contains(&"chat".to_string()));
    let recomposed = manifest(CUSTOM_REQUIRED)
        .compose(&recreated.deleted_names())
        .expect("both recreated required names compose");
    assert_eq!(recomposed.names(), strings(&["chat", "pure"]));
    assert_eq!(recomposed.descriptor("chat"), Some(&shipped_named("chat")));
    assert_eq!(
        recomposed
            .descriptor("pure")
            .expect("manifest pure descriptor")
            .title,
        "Pure required"
    );
    let recomposed_registry =
        HarnessRegistry::from_native(&settings, &recomposed, recreated.to_records(), &agents)
            .expect("recreated rows recompose through native authority");
    assert_eq!(recomposed_registry.names(), strings(&["chat", "pure"]));
    assert_eq!(
        recomposed_registry.get("chat"),
        Some(&shipped_named("chat"))
    );
    assert_eq!(
        recomposed_registry
            .get("pure")
            .expect("native pure row")
            .title,
        "Pure required"
    );
}

#[test]
fn native_plugin_catalogue_is_explicit_and_default_catalogue_is_unchanged() {
    let deployment = manifest(DEFAULT_A9)
        .compose_without_tombstones()
        .expect("default plugin metadata composes");
    let selected = PluginSettingsStore::with_catalogue(deployment.plugin_metadata());
    assert_eq!(
        selected
            .rows()
            .iter()
            .map(|row| row.name.as_str())
            .collect::<Vec<_>>(),
        vec!["chat-preload"]
    );
    assert!(selected.row_of("async-ping").is_none());
    assert_eq!(
        selected.values("chat-preload")["source_id"],
        json!(""),
        "the canonical chat-preload setting remains available"
    );

    let mut empty = PluginSettingsStore::with_catalogue(Vec::new());
    assert_eq!(empty.rows().len(), 0);
    let error = empty
        .update("chat-preload", &Map::new())
        .expect_err("an explicit empty catalogue rejects a patch");
    assert_eq!(error.status, 404);
    assert_eq!(
        error.message,
        "Unknown plugin \"chat-preload\". This build ships: none."
    );

    let default = PluginSettingsStore::default();
    assert_eq!(
        default
            .rows()
            .iter()
            .map(|row| row.name.as_str())
            .collect::<Vec<_>>(),
        vec![
            "async-ping",
            "context-compaction",
            "context-trimmer",
            "chat-preload"
        ]
    );
}

#[tokio::test]
async fn memory_delete_receipt_reports_manifest_restore() {
    let _slot = RUNTIME_TEST_LOCK.lock().await;
    harness_runtime::clear_runtime_cache();
    let root = RuntimeRoot::memory_with_hint("Temp/r-c-memory-delete-receipt");
    harness_runtime::prepare_chat_deployment_text(&root, DEFAULT_A9)
        .expect("the manifest registers for the isolated memory root");
    let rt = harness_runtime::runtime_for_chat_root(&root, ServerConfig::default())
        .expect("the memory runtime builds");

    let chat = rt
        .delete_harness("chat")
        .expect("required built-in chat deletes in memory");
    assert!(chat.tombstoned);
    assert!(
        chat.restored_by_restart,
        "a memory root cannot durably retain the built-in chat tombstone"
    );

    let receipt = rt.delete_harness("pure").expect("pure deletes");
    assert!(receipt.tombstoned);
    assert!(
        receipt.restored_by_restart,
        "a memory root cannot durably retain the manifest tombstone"
    );

    harness_runtime::evict_runtime_root(&root);
    drop(rt);
    drop(root);
}

#[tokio::test]
async fn native_runtime_reports_inert_metadata_without_executing_it() {
    let _slot = RUNTIME_TEST_LOCK.lock().await;
    // Eviction below detaches both the runtime and the deployment registration before the next boot.
    harness_runtime::clear_runtime_cache();
    let root = RuntimeRoot::memory_with_hint("Temp/a49-native-diagnostics");
    harness_runtime::prepare_chat_deployment_text(&root, DEFAULT_A9)
        .expect("the default A9 manifest registers for the memory chat root");
    let runtime = harness_runtime::runtime_for_chat_root(&root, ServerConfig::default())
        .expect("the native memory runtime builds without a durable store");

    assert_eq!(
        runtime.store.lock().host_registry.names(),
        strings(&["chat", "pure", "extra"])
    );
    assert_eq!(
        runtime
            .store
            .plugin_rows()
            .iter()
            .map(|row| row.name.as_str())
            .collect::<Vec<_>>(),
        vec!["chat-preload"]
    );
    assert_eq!(
        runtime.store.diagnostics(),
        vec![
            "Native deployment preset \"extra\" field \"futureMetadata\" is inert metadata ({\"preserved\":true}); no TypeScript callback was executed.".to_owned(),
            "Native deployment plugin \"chat-preload\" field \"displayNote\" is inert metadata (\"preserved metadata\"); no TypeScript callback was executed.".to_owned(),
        ]
    );

    harness_runtime::evict_runtime_root(&root);
    drop(runtime);
    drop(root);
}

#[tokio::test]
async fn native_plugin_order_and_replacement_are_runtime_facts() {
    let _slot = RUNTIME_TEST_LOCK.lock().await;
    harness_runtime::clear_runtime_cache();
    let mut document: serde_json::Value =
        serde_json::from_str(DEFAULT_A9).expect("the default A9 fixture is JSON");
    // Minimal known descriptors are sufficient: the accepted parser compares supplied canonical
    // fields when present and retains the Rust metadata authority. Deliberately use a non-catalogue
    // order so the host resolver cannot hide behind its historical built-ins-first ordering.
    document["plugins"] = json!([
        { "name": "context-trimmer", "native": true, "builtin": true },
        { "name": "chat-preload", "native": true, "builtin": false },
        { "name": "async-ping", "native": true, "builtin": true },
        { "name": "context-compaction", "native": true, "builtin": true }
    ]);
    let raw = document.to_string();
    let root = RuntimeRoot::memory_with_hint("Temp/a49-native-plugin-order");
    harness_runtime::prepare_chat_deployment_text(&root, &raw)
        .expect("the ordered native plugin manifest registers");
    let runtime = harness_runtime::runtime_for_chat_root(&root, ServerConfig::default())
        .expect("the ordered native runtime builds");

    assert_eq!(
        runtime
            .store
            .plugin_rows()
            .iter()
            .map(|row| row.name.as_str())
            .collect::<Vec<_>>(),
        vec![
            "context-trimmer",
            "chat-preload",
            "async-ping",
            "context-compaction",
        ]
    );

    let created = runtime
        .store
        .create_session(&typecrate_harness::contract::CreateSessionRequest {
            harness: "pure".to_owned(),
            title: None,
            settings: None,
        })
        .await
        .expect("the native custom preset creates a session");
    let session_id = created["session"]["id"]
        .as_str()
        .expect("the created session has an id")
        .to_owned();
    let host = runtime
        .install_session_plugins(&session_id)
        .expect("the manifest-selected plugin host installs");
    let provenance: Vec<(String, bool)> = host
        .report
        .names()
        .iter()
        .map(|name| (name.clone(), host.report.is_builtin(name)))
        .collect();
    assert_eq!(
        provenance,
        vec![
            ("context-trimmer".to_owned(), true),
            ("chat-preload".to_owned(), false),
            ("async-ping".to_owned(), true),
            ("context-compaction".to_owned(), true),
        ]
    );

    // A second memory identity gets its own deployment graph; neither root can reuse the other's
    // registry or plugin catalogue.
    let other_root = RuntimeRoot::memory_with_hint("Temp/a49-native-other-root");
    harness_runtime::prepare_chat_deployment_text(&other_root, CUSTOM_REQUIRED)
        .expect("the second root registers its own manifest");
    let other = harness_runtime::runtime_for_chat_root(&other_root, ServerConfig::default())
        .expect("the second root builds independently");
    assert_eq!(
        other.store.lock().host_registry.names(),
        strings(&["chat", "pure"])
    );
    assert_eq!(
        other.store.plugin_rows(),
        Vec::<typecrate_harness::contract::PluginSummary>::new()
    );
    assert_eq!(
        runtime
            .store
            .plugin_rows()
            .iter()
            .map(|row| row.name.as_str())
            .collect::<Vec<_>>(),
        vec![
            "context-trimmer",
            "chat-preload",
            "async-ping",
            "context-compaction",
        ]
    );
    harness_runtime::evict_runtime_root(&other_root);
    drop(other);
    drop(other_root);
    drop(host);
    drop(runtime);

    // Explicit text replacement evicts the old graph and registration. The required custom card
    // remains, while the empty plugin list installs and lists no policies at all.
    harness_runtime::prepare_chat_deployment_text(&root, CUSTOM_REQUIRED)
        .expect("the replacement manifest registers");
    let replacement = harness_runtime::runtime_for_chat_root(&root, ServerConfig::default())
        .expect("the replacement native runtime builds");
    assert_eq!(
        replacement.store.lock().host_registry.names(),
        strings(&["chat", "pure"])
    );
    assert_eq!(
        replacement.store.plugin_rows(),
        Vec::<typecrate_harness::contract::PluginSummary>::new()
    );
    let created = replacement
        .store
        .create_session(&typecrate_harness::contract::CreateSessionRequest {
            harness: "pure".to_owned(),
            title: None,
            settings: None,
        })
        .await
        .expect("the required custom preset still creates a session");
    let session_id = created["session"]["id"]
        .as_str()
        .expect("the replacement session has an id")
        .to_owned();
    let host = replacement
        .install_session_plugins(&session_id)
        .expect("an empty native plugin list installs an empty host");
    assert_eq!(host.report.names().to_vec(), Vec::<String>::new());

    harness_runtime::evict_runtime_root(&root);
    drop(host);
    drop(replacement);
    drop(root);
}
