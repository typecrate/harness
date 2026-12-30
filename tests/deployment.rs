//! WP-08 native deployment manifest tests. All inputs are deterministic JSON fixtures; no server,
//! provider, filesystem database, or listener is started.

use serde_json::{Value, json};
use typecrate_harness::agents::AgentCatalogue;
use typecrate_harness::contract::{AgentRank, HarnessPrefixTurn, PrefixTurnRole};
use typecrate_harness::deployment::{
    NativeDeploymentManifest, parse_and_compose, parse_native_deployment_manifest,
};
use typecrate_harness::persistence::HarnessAgentRecord;
use typecrate_harness::plugins;
use typecrate_harness::registry::presets;

const DEFAULT_A9: &str = include_str!("fixtures/deployment/default-a9.json");
const CUSTOM_REQUIRED: &str = include_str!("fixtures/deployment/custom-required.json");
const NATIVE_BUILTIN: &str = include_str!("fixtures/deployment/native-builtin.json");

fn strings(values: &[&str]) -> Vec<String> {
    values.iter().map(|value| (*value).to_string()).collect()
}

fn document() -> Value {
    serde_json::from_str(DEFAULT_A9).expect("the A9 fixture is valid JSON")
}

fn parse(value: Value) -> NativeDeploymentManifest {
    NativeDeploymentManifest::from_value(value).expect("the deployment fixture is valid")
}

fn composed(value: Value) -> typecrate_harness::deployment::NativeDeployment {
    parse(value)
        .compose_without_tombstones()
        .expect("composition succeeds")
}

fn shipped(name: &str) -> typecrate_harness::registry::HarnessDescriptor {
    presets::shipped_presets()
        .into_iter()
        .find(|preset| preset.name == name)
        .expect("the requested shipped preset exists")
}

fn pure(name: &str, title: &str) -> Value {
    json!({
        "name": name,
        "title": title,
        "entry": "instruct",
        "ranks": { "instruct": "A" },
        "agents": ["instruct"],
        "tools": [],
        "native": true
    })
}

#[test]
fn default_a9_composes_exact_rust_chat_and_preload() {
    let deployment = parse_and_compose(DEFAULT_A9, &[]).expect("default A9 manifest composes");

    assert_eq!(
        deployment.names(),
        strings(&["chat", "pure", "extra"]),
        "chat is first and include_shipped:false excludes every nonrequired shipped card"
    );
    assert_eq!(deployment.descriptor("chat"), Some(&shipped("chat")));
    let chat = deployment.descriptor("chat").expect("required chat exists");
    assert_eq!(chat.entry, "instruct");
    assert_eq!(chat.ranks.get("instruct"), Some(&AgentRank::A));
    assert!(chat.tools.is_empty());
    assert!(chat.environment_tools.is_empty());
    assert_eq!(
        chat.agent_instructions.get("instruct").map(String::as_str),
        Some(presets::CHAT_SYSTEM_PROMPT)
    );

    assert_eq!(deployment.plugins.len(), 1);
    assert_eq!(deployment.plugins[0].name, "chat-preload");
    assert_eq!(deployment.plugins[0].metadata.name, "chat-preload");
    let source = plugins::descriptor_of("chat-preload", "source_id")
        .expect("chat-preload retains its durable source_id setting");
    assert_eq!(source.key, "source_id");
    assert_eq!(source.default.to_json(), json!(""));
    assert_eq!(
        deployment.plugins[0].document["displayNote"],
        json!("preserved metadata")
    );
    let records = deployment.preset_records();
    let extra = records
        .iter()
        .find(|record| record.name == "extra")
        .expect("extra durable record");
    assert_eq!(extra.extra["futureMetadata"], json!({ "preserved": true }));
}

#[test]
fn required_descriptors_keep_metadata_but_honor_tombstones() {
    let manifest =
        NativeDeploymentManifest::parse(CUSTOM_REQUIRED).expect("custom required fixture");
    let expected_required = strings(&["chat", "pure"]);
    assert_eq!(manifest.required_presets(), expected_required.as_slice());

    let active = manifest
        .compose(&strings(&["general"]))
        .expect("active required descriptors compose");
    assert_eq!(active.names(), strings(&["chat", "pure"]));
    assert_eq!(active.descriptor("chat"), Some(&shipped("chat")));
    assert_eq!(
        active
            .descriptor("pure")
            .expect("required custom card")
            .title,
        "Pure required"
    );
    assert_eq!(active.deleted_builtins, strings(&["general"]));
    assert!(active.is_required("chat"));
    assert!(active.is_required("pure"));
    assert!(active.require_not_deleted("chat").is_ok());
    assert!(active.require_not_deleted("pure").is_ok());

    let deleted = manifest
        .compose(&strings(&[" chat ", "pure", "general", "pure"]))
        .expect("required tombstones compose without a presence error");
    assert_eq!(deleted.names(), Vec::<String>::new());
    assert!(deleted.descriptor("chat").is_none());
    assert!(deleted.descriptor("pure").is_none());
    assert_eq!(
        deleted.deleted_builtins,
        strings(&["chat", "pure", "general"])
    );
}

#[test]
fn deleting_required_chat_records_a_restart_tombstone() {
    let manifest = parse(document());
    let mut deployment = composed(document());
    let receipt = deployment
        .delete("chat")
        .expect("required chat is deletable");

    assert_eq!(
        receipt,
        typecrate_harness::contract::DeleteHarnessResult {
            deleted: true,
            harness_name: "chat".to_string(),
            tombstoned: true,
            restored_by_restart: true,
        }
    );
    assert_eq!(deployment.names(), strings(&["pure", "extra"]));
    assert_eq!(deployment.deleted_builtins, strings(&["chat"]));

    let restarted = manifest
        .compose(&deployment.deleted_builtins)
        .expect("the chat tombstone composes on a fresh process");
    assert_eq!(restarted.names(), strings(&["pure", "extra"]));
    assert!(restarted.descriptor("chat").is_none());
    assert_eq!(restarted.deleted_builtins, strings(&["chat"]));
}

#[test]
fn deleted_custom_manifest_descriptor_stays_tombstoned() {
    let manifest = parse(document());
    let deployment = manifest
        .compose(&strings(&["extra", "general"]))
        .expect("the durable deletion tombstones compose");
    assert!(deployment.descriptor("extra").is_none());
    assert_eq!(deployment.deleted_builtins, strings(&["extra", "general"]));
    assert_eq!(
        deployment.manifest_custom,
        strings(&["pure", "extra"]),
        "origin metadata survives even when the descriptor is suppressed"
    );
}

#[test]
fn deleting_a_custom_manifest_descriptor_records_its_restart_tombstone() {
    let manifest = parse(document());
    let mut deployment = composed(document());
    let receipt = deployment.delete("pure").expect("pure is deletable");

    assert!(receipt.deleted);
    assert!(receipt.tombstoned);
    assert!(
        receipt.restored_by_restart,
        "a composition-only custom delete has no durable root of its own"
    );
    assert!(!deployment.names().contains(&"pure".to_string()));
    assert_eq!(deployment.deleted_builtins, strings(&["pure"]));

    let restarted = manifest
        .compose(&deployment.deleted_builtins)
        .expect("the tombstone composes on a fresh process");
    assert!(!restarted.names().contains(&"pure".to_string()));
    assert!(restarted.descriptor("extra").is_some());
}

#[test]
fn deleting_required_custom_descriptor_survives_recomposition() {
    let manifest = NativeDeploymentManifest::parse(CUSTOM_REQUIRED).expect("custom fixture");
    let mut deployment = manifest
        .compose_without_tombstones()
        .expect("required custom composition succeeds");
    let receipt = deployment
        .delete("pure")
        .expect("required custom descriptor is deletable");

    assert!(receipt.deleted);
    assert!(receipt.tombstoned);
    assert!(receipt.restored_by_restart);
    assert_eq!(deployment.names(), strings(&["chat"]));
    assert_eq!(deployment.deleted_builtins, strings(&["pure"]));

    let restarted = manifest
        .compose(&deployment.deleted_builtins)
        .expect("the required custom tombstone composes");
    assert_eq!(restarted.names(), strings(&["chat"]));
    assert!(restarted.descriptor("pure").is_none());
    assert_eq!(restarted.deleted_builtins, strings(&["pure"]));
}

#[test]
fn include_shipped_true_and_replacement_keep_chat_and_registry_positions() {
    let mut input = document();
    input["include_shipped"] = json!(true);
    input["presets"]
        .as_array_mut()
        .expect("preset array")
        .push(pure("general", "Replacement General"));

    let deployment = composed(input);
    assert_eq!(
        deployment.names(),
        strings(&[
            "chat",
            "general",
            "instruct",
            "research",
            "workspace",
            "reviewer",
            "planner",
            "debugger",
            "pure",
            "extra",
        ])
    );
    assert_eq!(
        deployment
            .descriptor("general")
            .expect("replacement exists")
            .title,
        "Replacement General"
    );
    assert_eq!(deployment.descriptor("chat"), Some(&shipped("chat")));
}

#[test]
fn native_builtin_placeholders_use_exact_rust_shipped_definitions() {
    let deployment =
        composed(serde_json::from_str(NATIVE_BUILTIN).expect("native builtin fixture is JSON"));
    assert_eq!(deployment.names(), strings(&["chat", "general"]));
    assert_eq!(deployment.descriptor("chat"), Some(&shipped("chat")));
    assert_eq!(deployment.descriptor("general"), Some(&shipped("general")));
    assert!(
        deployment
            .find("general")
            .expect("placeholder exists")
            .native_builtin
    );

    let mut marker_less: Value =
        serde_json::from_str(NATIVE_BUILTIN).expect("native builtin fixture");
    marker_less["presets"][0]
        .as_object_mut()
        .expect("object")
        .remove("nativeBuiltin");
    let marker_less = composed(marker_less);
    assert_eq!(marker_less.descriptor("general"), Some(&shipped("general")));
}

#[test]
fn sparse_required_chat_placeholder_still_uses_the_complete_rust_card() {
    let mut input = document();
    input["presets"] = json!([{ "name": "chat", "title": "marker", "native": true }]);
    let deployment = composed(input);
    assert_eq!(deployment.names(), strings(&["chat"]));
    assert_eq!(deployment.descriptor("chat"), Some(&shipped("chat")));
}

#[test]
fn host_agent_overlay_cannot_tombstone_the_required_builtin_chat_roster() {
    let mut agents = AgentCatalogue::builtin();
    agents.apply_records(vec![HarnessAgentRecord {
        name: "instruct".to_string(),
        retired: Some(true),
        ..HarnessAgentRecord::default()
    }]);
    let mut input = document();
    let chat = input["presets"][0].clone();
    input["presets"] = json!([chat]);
    input["plugins"] = json!([]);
    let manifest = NativeDeploymentManifest::from_value_with_agents(input, &agents)
        .expect("required shipped chat uses the trusted built-in roster");
    let deployment = manifest.compose_without_tombstones().expect("compose");
    assert_eq!(deployment.descriptor("chat"), Some(&shipped("chat")));
}

#[test]
fn weaker_chat_card_cannot_replace_prompt_roster_ranks_or_toolbox() {
    let mut input = document();
    let chat = &mut input["presets"][0];
    chat["ranks"] = json!({ "instruct": "B" });
    chat["tools"] = json!(["read"]);
    chat["agentInstructions"] = json!({ "instruct": "a weaker prompt" });

    let deployment = composed(input);
    assert_eq!(deployment.descriptor("chat"), Some(&shipped("chat")));
    let raw = &deployment.find("chat").expect("raw chat exists").document;
    assert_eq!(raw["tools"], json!(["read"]));
    assert_eq!(
        raw["agentInstructions"]["instruct"],
        json!("a weaker prompt")
    );
}

#[test]
fn camel_case_descriptor_fields_map_without_dropping_prefix_bands_or_extras() {
    let deployment = composed(document());
    let extra = deployment.descriptor("extra").expect("extra descriptor");
    assert_eq!(extra.entry, "general");
    assert_eq!(extra.agents, strings(&["general", "instruct"]));
    assert_eq!(extra.ranks.get("general"), Some(&AgentRank::A));
    assert_eq!(extra.ranks.get("instruct"), Some(&AgentRank::B));
    assert_eq!(extra.tools, strings(&["read"]));
    assert_eq!(extra.environment_tools, strings(&["search"]));
    assert_eq!(
        extra.agent_models.get("general").map(String::as_str),
        Some("native/general")
    );
    assert_eq!(extra.default_model.as_deref(), Some("native/default"));
    assert_eq!(
        extra.agent_instructions.get("general").map(String::as_str),
        Some("General instruction.")
    );
    assert_eq!(
        extra.agent_colors.get("instruct").map(String::as_str),
        Some("#aabbcc")
    );
    assert_eq!(
        extra.agent_prefixes.get("general"),
        Some(&vec![
            HarnessPrefixTurn {
                role: PrefixTurnRole::System,
                content: "Seeded system turn.".to_string(),
            },
            HarnessPrefixTurn {
                role: PrefixTurnRole::User,
                content: String::new(),
            },
        ])
    );
    assert_eq!(
        extra.agent_prefixes.get("instruct"),
        Some(&Vec::<HarnessPrefixTurn>::new())
    );
    assert_eq!(
        deployment.find("extra").expect("raw extra exists").document["futureMetadata"],
        json!({ "preserved": true })
    );
}

#[test]
fn malformed_version_missing_duplicate_and_unknown_top_level_inputs_fail_clearly() {
    let malformed = NativeDeploymentManifest::parse("{not-json").expect_err("malformed JSON");
    assert!(
        malformed
            .message()
            .starts_with("Native deployment manifest must contain valid JSON:")
    );

    let mut wrong_version = document();
    wrong_version["version"] = json!(2);
    assert_eq!(
        NativeDeploymentManifest::from_value(wrong_version)
            .expect_err("version two is unsupported")
            .message(),
        "Native deployment manifest version must be 1."
    );

    let mut missing = document();
    missing
        .as_object_mut()
        .expect("object")
        .remove("include_shipped");
    assert_eq!(
        NativeDeploymentManifest::from_value(missing)
            .expect_err("required top-level field is missing")
            .message(),
        "Native deployment manifest requires version, include_shipped, required_presets, presets, and plugins."
    );

    let mut unknown = document();
    unknown["future"] = json!(true);
    assert_eq!(
        NativeDeploymentManifest::from_value(unknown)
            .expect_err("top-level fields are closed")
            .message(),
        "Native deployment manifest contains unknown top-level field \"future\"; top-level fields are closed."
    );
}

#[test]
fn duplicate_preset_and_plugin_names_are_rejected() {
    let mut duplicate_preset = document();
    let duplicate = duplicate_preset["presets"][1].clone();
    duplicate_preset["presets"]
        .as_array_mut()
        .expect("array")
        .push(duplicate);
    assert_eq!(
        NativeDeploymentManifest::from_value(duplicate_preset)
            .expect_err("duplicate preset")
            .message(),
        "Duplicate native preset name \"pure\" at manifest.presets[3]."
    );

    let mut duplicate_plugin = document();
    let duplicate = duplicate_plugin["plugins"][0].clone();
    duplicate_plugin["plugins"]
        .as_array_mut()
        .expect("array")
        .push(duplicate);
    assert_eq!(
        NativeDeploymentManifest::from_value(duplicate_plugin)
            .expect_err("duplicate plugin")
            .message(),
        "Duplicate native plugin name \"chat-preload\" at manifest.plugins[1]."
    );

    let mut duplicate_required = document();
    duplicate_required["required_presets"] = json!(["chat", "pure", " pure "]);
    assert_eq!(
        NativeDeploymentManifest::from_value(duplicate_required)
            .expect_err("duplicate required name")
            .message(),
        "Duplicate required preset name \"pure\" at manifest.required_presets[2]."
    );
}

#[test]
fn typescript_callbacks_and_unknown_executable_plugins_are_refused_before_composition() {
    let mut preset_callback = document();
    preset_callback["presets"][1]["create"] = json!("() => ({})");
    let error = NativeDeploymentManifest::from_value(preset_callback)
        .expect_err("preset factory callback is not JSON-native");
    assert_eq!(
        error.message(),
        "manifest.presets[1].create is an unsupported executable callback; native JSON descriptors cannot carry TypeScript factories or setup functions."
    );

    let mut plugin_callback = document();
    plugin_callback["plugins"][0]["setup"] = json!("(api) => {}");
    let error = NativeDeploymentManifest::from_value(plugin_callback)
        .expect_err("plugin setup callback is not JSON-native");
    assert_eq!(
        error.message(),
        "manifest.plugins[0].setup is an unsupported executable callback; native JSON descriptors cannot carry TypeScript factories or setup functions."
    );

    let mut unknown_plugin = document();
    unknown_plugin["plugins"][0]["name"] = json!("probe-plugin");
    assert_eq!(
        NativeDeploymentManifest::from_value(unknown_plugin)
            .expect_err("unknown executable plugin")
            .message(),
        "Unknown native plugin \"probe-plugin\"; only Rust built-in plugin descriptors are supported."
    );

    let mut unknown_behavior = document();
    unknown_behavior["plugins"][0]["module"] = json!("./probe.js");
    assert_eq!(
        NativeDeploymentManifest::from_value(unknown_behavior)
            .expect_err("unknown executable module")
            .message(),
        "manifest.plugins[0].module is unknown executable plugin behavior; only Rust built-in plugin descriptors and settings metadata are supported."
    );
}

#[test]
fn non_finite_numbers_are_refused_recursively() {
    let raw = DEFAULT_A9.replacen(
        "\"native\": true",
        "\"native\": true, \"live\": { \"bad\": 1e400 }",
        1,
    );
    let error = NativeDeploymentManifest::parse(&raw).expect_err("non-finite JSON number");
    assert_eq!(
        error.message(),
        "Native manifest manifest.presets[0].live.bad contains a non-finite number."
    );
}

#[test]
fn known_builtin_metadata_is_canonical_and_settings_must_match() {
    let mut minimal = document();
    minimal["plugins"] = json!([{ "name": "async-ping", "native": true }]);
    let deployment = composed(minimal);
    assert_eq!(deployment.plugin_metadata().len(), 1);
    assert_eq!(deployment.plugin_metadata()[0].name, "async-ping");

    let mut wrong_settings = document();
    wrong_settings["plugins"][0]["settings"][0]["default"] = json!("not-empty");
    assert_eq!(
        NativeDeploymentManifest::from_value(wrong_settings)
            .expect_err("settings descriptor differs from Rust")
            .message(),
        "manifest.plugins[0].settings[0].default does not match the Rust built-in setting descriptor."
    );
}

#[test]
fn include_shipped_does_not_invent_plugins() {
    let deployment = parse(serde_json::from_str(CUSTOM_REQUIRED).expect("custom fixture"))
        .compose_without_tombstones()
        .expect("compose");
    assert!(deployment.plugins.is_empty());
    assert!(deployment.descriptor("chat").is_some());
}

#[test]
fn missing_required_custom_descriptor_and_invalid_native_shapes_fail() {
    let mut missing_required = document();
    missing_required["required_presets"] = json!(["chat", "not-present"]);
    assert_eq!(
        parse(missing_required.clone())
            .compose_without_tombstones()
            .expect_err("active required custom card is absent")
            .message(),
        "Required preset \"not-present\" has no native descriptor and is not a Rust shipped preset."
    );
    let tombstoned = parse(missing_required)
        .compose(&strings(&["not-present"]))
        .expect("a tombstoned required name does not fail final validation");
    assert_eq!(tombstoned.names(), strings(&["chat", "pure", "extra"]));
    assert_eq!(tombstoned.deleted_builtins, strings(&["not-present"]));

    let mut not_native = document();
    not_native["presets"][1]
        .as_object_mut()
        .expect("object")
        .remove("native");
    assert_eq!(
        NativeDeploymentManifest::from_value(not_native)
            .expect_err("native marker is required")
            .message(),
        "manifest.presets[1] must set native:true; TypeScript factory callbacks are not executable from JSON."
    );

    let mut unknown_agent = document();
    unknown_agent["presets"][1]["agents"] = json!(["not-an-agent"]);
    unknown_agent["presets"][1]["entry"] = json!("not-an-agent");
    unknown_agent["presets"][1]["ranks"] = json!({ "not-an-agent": "A" });
    assert_eq!(
        NativeDeploymentManifest::from_value(unknown_agent)
            .expect_err("unknown agent")
            .message(),
        "manifest.presets[1].agents[0] names unknown agent \"not-an-agent\"."
    );
}

#[test]
fn parse_entry_point_retains_the_complete_source_document() {
    let manifest = parse_native_deployment_manifest(DEFAULT_A9).expect("parse entry point");
    assert_eq!(manifest.as_value()["version"], json!(1));
    assert_eq!(manifest.presets().len(), 3);
    assert_eq!(manifest.plugins().len(), 1);
}
