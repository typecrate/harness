//! The machine-readable parity manifest: the mounted surface, as one JSON document.
//!
//! WHY THIS EXISTS: the next wave drives this crate over a real socket and compares it against the
//! TypeScript reference route by route. Doing that from `--help` output or from a scraped HTML page
//! means parsing prose, so the crate emits the facts instead: the templates, the verbs, the operation
//! names, the counts, and the delivery-surface paths that are NOT operations. `parity-manifest` in
//! `src/bin/server.rs` writes this document to a file or to stdout.
//!
//! IT IS RENDERED, NOT MAINTAINED. Every value below comes from one of three places the dispatcher
//! itself reads: `api::ROUTES` (the 59 native templates x 81 operations `src/api/mod.rs` owns), `contract`
//! (the mount, the stream path, the service name), and `listen`/`static_files` (the
//! delivery surface). There is no second copy of any list, so the manifest cannot claim an operation
//! the router does not mount - which is the same argument `api.ts:623-625` gives for compiling its own
//! table from the generated templates.
//!
//! THE OPERATION NAMES. Each row carries `Operation`'s variant name via `Debug`, which for a
//! fieldless enum IS the variant identifier. The variants are named after the contract's operation
//! ids (`harness-api.ts`'s `GetSessionPlugins` and friends, see `api::Operation`), so the name printed
//! here is the contract id - and if that ever stops being true, `tests/delivery_surface.rs` pins the
//! whole list and says so loudly.
//!
//! EXTENSION POINTS, for the wave that fills this in rather than inventing it:
//!   * `routes[].operations[].request` / `.response` - the Rust-owned request/response schema names;
//!     JSON `null` explicitly records an absent mapping instead of omitting the field;
//!   * `records[]` - the 48-table durable schema and its migrations, which `persistence.rs` owns;
//!   * `websocket` - the `harness.v1` frame vocabulary and scope tables, emitted from
//!     `stream/protocol.rs` so the TypeScript generator never falls back to the stale Swagger copy;
//!   * `contract_sources` - the Rust source text parsed by the Vite generator. Keeping the source in
//!     the manifest makes `contract.rs` the single DTO authority instead of duplicating schemas here.

use std::path::Path;

use serde_json::{Value, json};

use crate::api;
use crate::contract;
use crate::listen;
use crate::projector;
use crate::static_files;
use crate::stream::protocol as stream_protocol;

/// The verbs the contract declares, in the split order `tests/routes.rs` pins (GET, POST, PATCH,
/// DELETE, PUT). A verb this build does not use still appears, with 0, so a comparison against the
/// reference sees the same key set on both sides.
pub const METHODS: [&str; 5] = ["GET", "POST", "PATCH", "DELETE", "PUT"];

/// The manifest for one listener.
///
/// `static_root` is the mirror this process actually serves, or `None` for an API-only listener - the
/// manifest reports the truth of the process that emits it, because a probe that started the server
/// with a mirror wants the path back so it can write fixtures into the right place.
#[must_use]
pub fn manifest_document(static_root: Option<&Path>) -> Value {
    let operation_count = api::ROUTES
        .iter()
        .map(|route| route.operations.len())
        .sum::<usize>();

    let methods: Vec<Value> = METHODS
        .iter()
        .map(|method| {
            let count = api::ROUTES
                .iter()
                .flat_map(|route| route.operations.iter())
                .filter(|(declared, _)| declared == method)
                .count();

            json!({ "method": method, "operations": count })
        })
        .collect();

    let routes: Vec<Value> = api::ROUTES
        .iter()
        .map(|route| {
            let operations: Vec<Value> = route
                .operations
                .iter()
                .map(|(method, operation)| {
                    // The route authority owns both schema names. `None` is emitted as an explicit
                    // JSON null so absent request/response mappings cannot be confused with drift.
                    let (request, response) = operation.request_response();
                    json!({
                        "method": method,
                        // `Debug` on a fieldless enum is the variant name, i.e. the contract id.
                        "operation": format!("{operation:?}"),
                        "request": request,
                        "response": response,
                    })
                })
                .collect();

            json!({
                "id": route.id,
                "template": route.template,
                "operations": operations,
            })
        })
        .collect();

    // Serialize the enforced limits rather than restating their numbers in the manifest. The
    // TypeScript generator consumes these exact values for its `satisfies` constants.
    let service_limits = serde_json::to_value(contract::service_limits())
        .expect("service limits are serializable by construction");
    let service_capabilities = serde_json::to_value(contract::service_capabilities())
        .expect("service capabilities are serializable by construction");
    let ws_limits = serde_json::to_value(contract::ws_stream_limits())
        .expect("WebSocket limits are serializable by construction");
    let display_ops: Vec<Value> = contract::DISPLAY_OP_KINDS
        .iter()
        .map(|kind| serde_json::to_value(kind).expect("display op tags are serializable"))
        .collect();
    let tunable_bounds: Vec<Value> = stream_protocol::ws_tunable_bounds()
        .iter()
        .map(|(name, bound)| {
            json!({
                "name": name,
                "min": bound.min,
                "max": bound.max,
            })
        })
        .collect();

    json!({
        "service": contract::SERVICE_NAME,
        "version": crate::version(),
        "api_root": contract::HARNESS_API_ROOT,
        "stream_path": contract::HARNESS_WS_STREAM_PATH,
        "headers": {
            "epoch": contract::HARNESS_EPOCH_HEADER,
            "revision": contract::HARNESS_REVISION_HEADER,
            "expose": [contract::HARNESS_EPOCH_HEADER, contract::HARNESS_REVISION_HEADER],
            "error_envelope": "ErrorBody",
        },
        "paging": {
            "min": contract::PAGE_LIMIT_MIN,
            "default": contract::PAGE_LIMIT_DEFAULT,
            "max": contract::PAGE_LIMIT_MAX,
            "cursor": "opaque-base64url-position",
            "next_cursor": "string-or-null",
        },
        "service_limits": service_limits,
        "service_capabilities": service_capabilities,
        "websocket": {
            "subprotocol": contract::HARNESS_WS_SUBPROTOCOL,
            "path": contract::HARNESS_WS_STREAM_PATH,
            "scopes": contract::HARNESS_WS_SCOPES,
            "resource_kinds": contract::HARNESS_STREAM_RESOURCE_KINDS,
            "client_message_types": contract::HARNESS_WS_CLIENT_MESSAGE_TYPES,
            "server_message_types": contract::HARNESS_WS_SERVER_MESSAGE_TYPES,
            "update_kinds": contract::HARNESS_WS_UPDATE_KINDS,
            "protocol_codes": contract::HARNESS_WS_PROTOCOL_CODES,
            "limits": ws_limits,
            "tunable_bounds": tunable_bounds,
            "frames": stream_protocol::stream_frame_schema(),
        },
        "display": {
            "op_kinds": display_ops,
            "preview_chars": projector::PREVIEW_CHARS,
            "args_preview_chars": projector::ARGS_PREVIEW_CHARS,
            "notice_chars": projector::NOTICE_CHARS,
            "error_chars": projector::ERROR_CHARS,
            "block_preview_chars": projector::BLOCK_PREVIEW_CHARS,
            "panel_title_chars": projector::PANEL_TITLE_CHARS,
            "panel_preview_chars": projector::PANEL_PREVIEW_CHARS,
            "node_preview_chars": projector::NODE_PREVIEW_CHARS,
            "panels_per_step": projector::PANELS_PER_STEP,
            "media_per_step": projector::MEDIA_PER_STEP,
            "source": include_str!("projector.rs"),
        },
        "contract_sources": {
            "rest": include_str!("contract.rs"),
            "stream": include_str!("stream/protocol.rs"),
            "persistence": include_str!("persistence.rs"),
        },
        "counts": {
            "templates": api::ROUTES.len(),
            "operations": operation_count,
            "methods": methods,
        },
        "routes": routes,
        // The delivery surface, separated from the contract on purpose: none of these paths is an
        // operation, and a parity probe that compared them against the swagger would find nothing to
        // compare (`harness-server.swagger.yaml` declares /v1/harness paths only).
        "delivery_surface": {
            "static_mirror": {
                "served": static_root.is_some(),
                "root": static_root.map(|root| root.display().to_string()),
                "immutable_directory": static_files::ASSETS_DIRECTORY,
                "cache_immutable": static_files::CACHE_IMMUTABLE,
                "cache_default": static_files::CACHE_NO_CACHE,
                "media_types": static_files::MIME_TYPES
                    .iter()
                    .map(|(extension, media_type)| json!({ "extension": extension, "media_type": media_type }))
                    .collect::<Vec<Value>>(),
            },
            "not_found": {
                "content_type": static_files::NOT_FOUND_TYPE,
                "body": static_files::NOT_FOUND_BODY,
                "note": "the terminal answer of a listener that serves a mirror; a mount-relative 404 is the dispatcher's JSON sentence that names /v1/harness",
            },
        },
        "listen": {
            "default_host": listen::DEFAULT_HOST,
            "default_port": listen::DEFAULT_PORT,
            "auto_port": listen::AUTO_PORT,
            "max_port": listen::MAX_PORT,
            "port_env": listen::PORT_ENV,
            "host_env": listen::HOST_ENV,
            "static_root_env": listen::STATIC_ROOT_ENV,
            "listen_marker": listen::LISTENING,
        },
    })
}

/// The manifest as pretty-printed text, which is what `parity-manifest --out <path>` writes: a file a
/// human diffs against the TypeScript reference's own table, and `serde_json::from_str` reads back.
#[must_use]
pub fn manifest_text(static_root: Option<&Path>) -> String {
    let pretty = serde_json::to_string_pretty(&manifest_document(static_root))
        .expect("the manifest document is serializable by construction");

    format!("{pretty}\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The counts are the same pins `tests/routes.rs` holds for the dispatcher, restated here so a
    /// manifest that disagrees with the router fails in the crate rather than in the next wave.
    #[test]
    fn the_manifest_counts_the_mounted_surface() {
        let document = manifest_document(None);

        assert_eq!(document["service"], json!("noobscript-harness"));
        assert_eq!(document["api_root"], json!("/v1/harness"));
        assert_eq!(document["stream_path"], json!("/v1/harness/stream"));
        assert_eq!(document["version"], json!(crate::version()));
        assert_eq!(document["counts"]["templates"], json!(59));
        assert_eq!(document["counts"]["operations"], json!(81));

        // The verb split, in the contract's split order.
        assert_eq!(
            document["counts"]["methods"]
                .as_array()
                .expect("a method split")
                .iter()
                .map(|row| format!(
                    "{}={}",
                    row["method"].as_str().expect("a method"),
                    row["operations"].as_u64().expect("a count")
                ))
                .collect::<Vec<String>>(),
            vec!["GET=43", "POST=20", "PATCH=11", "DELETE=6", "PUT=1"]
        );
    }

    /// The first and last rows, spelled out: the table order is load-bearing (it is what `matchRoute`
    /// resolves first), so a manifest that re-sorted it would silently break a diff.
    #[test]
    fn the_routes_are_in_the_contracts_declaration_order() {
        let document = manifest_document(None);
        let routes = document["routes"].as_array().expect("a route list");

        assert_eq!(routes.len(), 59);
        assert_eq!(
            routes.first().expect("the first row"),
            &json!({
                "id": "root",
                "template": "/v1/harness",
                "operations": [{
                    "method": "GET",
                    "operation": "GetRoot",
                    "request": null,
                    "response": "ServiceInfo",
                }],
            })
        );
        assert_eq!(
            routes.get(1).expect("the health row"),
            &json!({
                "id": "health",
                "template": "/v1/harness/health",
                "operations": [{
                    "method": "GET",
                    "operation": "GetHealth",
                    "request": null,
                    "response": "HealthResponse",
                }],
            })
        );
        assert_eq!(
            routes.last().expect("the last row")["template"],
            json!("/v1/harness/stream")
        );
        // And every row's ids are the enum's own names, i.e. the contract's operation ids.
        assert_eq!(
            routes.get(2).expect("the config row")["operations"]
                .as_array()
                .expect("config operations")
                .iter()
                .map(|row| format!(
                    "{} {}",
                    row["method"].as_str().expect("a method"),
                    row["operation"].as_str().expect("an operation id")
                ))
                .collect::<Vec<String>>(),
            vec!["GET GetConfig", "PATCH PatchConfig"]
        );
    }

    #[test]
    fn the_manifest_carries_the_rust_owned_generator_inputs() {
        let document = manifest_document(None);

        assert_eq!(document["headers"]["epoch"], json!("X-Harness-Epoch"));
        assert_eq!(document["headers"]["revision"], json!("X-Harness-Revision"));
        assert_eq!(document["paging"]["default"], json!(25));
        assert_eq!(
            document["service_limits"]["body_bytes"],
            json!(contract::UNBOUNDED_LIMIT)
        );
        assert_eq!(
            document["service_limits"]["submit_body_bytes"],
            json!(contract::UNBOUNDED_LIMIT)
        );
        assert_eq!(document["websocket"]["subprotocol"], json!("harness.v1"));
        assert_eq!(
            document["websocket"]["limits"]["ops_per_update_frame"],
            json!(32)
        );
        assert_eq!(
            document["websocket"]["frames"]["client_frames"]
                .as_array()
                .expect("client frame schemas")
                .len(),
            6
        );
        assert!(
            document["display"]["op_kinds"]
                .as_array()
                .expect("display op tags")
                .contains(&json!("pending:set"))
        );
        assert!(
            document["contract_sources"]["rest"]
                .as_str()
                .expect("Rust REST source")
                .contains("pub struct TurnSummary")
        );
        assert!(
            document["contract_sources"]["stream"]
                .as_str()
                .expect("Rust stream source")
                .contains("pub fn stream_frame_schema")
        );
    }

    #[test]
    fn the_manifest_emits_every_operation_schema_mapping() {
        let document = manifest_document(None);
        let operations: Vec<Value> = document["routes"]
            .as_array()
            .expect("route rows")
            .iter()
            .flat_map(|route| {
                route["operations"]
                    .as_array()
                    .expect("operation rows")
                    .clone()
            })
            .collect();

        assert_eq!(operations.len(), 81);
        for operation in &operations {
            let row = operation.as_object().expect("operation object");
            assert!(row.contains_key("request"), "missing request mapping");
            assert!(row.contains_key("response"), "missing response mapping");
        }

        let find = |name: &str| {
            operations
                .iter()
                .find(|operation| operation["operation"] == json!(name))
                .unwrap_or_else(|| panic!("missing operation {name}"))
        };

        assert_eq!(find("GetRoot")["request"], Value::Null);
        assert_eq!(find("GetRoot")["response"], json!("ServiceInfo"));
        assert_eq!(find("StreamRoute")["request"], Value::Null);
        assert_eq!(find("StreamRoute")["response"], Value::Null);
        assert_eq!(
            find("PostKnowledgeCall")["request"],
            json!("KnowledgeCallRequest")
        );
        assert_eq!(
            find("PostKnowledgeCall")["response"],
            json!("KnowledgeCallResponse")
        );
        assert_eq!(
            find("GetKnowledgeSnapshot")["response"],
            json!("KnowledgeSnapshotResponse")
        );
        assert_eq!(
            find("PostKnowledgeFlush")["response"],
            json!("KnowledgeFlushResponse")
        );
        assert_eq!(
            find("PostKnowledgeDispose")["response"],
            json!("KnowledgeDisposeResponse")
        );
        assert_eq!(
            find("PatchSessionAgentInstruction")["request"],
            json!("UpdateSessionAgentInstructionRequest")
        );
        assert_eq!(find("PostThreadResume")["response"], json!("TaskReceipt"));
        assert_eq!(
            find("PatchSessionTurnBlock")["response"],
            json!("TurnBlockWriteReceipt")
        );
    }

    #[test]
    fn the_manifest_reports_the_delivery_surface_as_a_separate_plane() {
        let with_mirror = manifest_document(Some(Path::new("/srv/ui/dist")));

        // Wave W2: there is no `docs_page` entry, because the reference answers no `/docs`
        // (`api.ts:6149-6320` publishes no HTML route and `start.ts:404-414` answers the rest with the
        // mirror or `sendNotFound`). Sorted so the claim does not depend on the map's ordering.
        let mut surface_keys: Vec<String> = with_mirror["delivery_surface"]
            .as_object()
            .expect("the delivery surface")
            .keys()
            .cloned()
            .collect();

        surface_keys.sort();

        assert_eq!(surface_keys, vec!["not_found", "static_mirror"]);
        assert_eq!(
            with_mirror["delivery_surface"]["static_mirror"]["served"],
            json!(true)
        );
        assert_eq!(
            with_mirror["delivery_surface"]["static_mirror"]["root"],
            json!("/srv/ui/dist")
        );
        assert_eq!(
            with_mirror["delivery_surface"]["static_mirror"]["cache_immutable"],
            json!("public, max-age=31536000, immutable")
        );
        assert_eq!(
            with_mirror["delivery_surface"]["not_found"]["body"],
            json!("Not found")
        );
        // The media-type table travels with the manifest, so a probe can check the headers against the
        // same list the handler uses.
        assert_eq!(
            with_mirror["delivery_surface"]["static_mirror"]["media_types"]
                .as_array()
                .expect("a media type table")
                .len(),
            11
        );

        // An API-only listener says so instead of printing a null root it claims to serve.
        let without = manifest_document(None);

        assert_eq!(
            without["delivery_surface"]["static_mirror"]["served"],
            json!(false)
        );
        assert_eq!(
            without["delivery_surface"]["static_mirror"]["root"],
            json!(null)
        );
    }

    #[test]
    fn the_text_form_parses_back_and_ends_with_one_newline() {
        let text = manifest_text(Some(Path::new("/srv/ui/dist")));

        assert!(text.ends_with("}\n"));
        assert!(
            text.lines().count() > 200,
            "a pretty document is line-per-key"
        );

        let parsed: Value = serde_json::from_str(&text).expect("the written text is JSON");

        assert_eq!(parsed, manifest_document(Some(Path::new("/srv/ui/dist"))));
    }
}
