//! The route table, pinned against the TypeScript contract (T9; the held-back set closed by T27).
//!
//! `crate::api::ROUTES` is the HTTP surface of this build: **61 native templates and 83
//! operations** (the 57/79 TypeScript contract plus four Typecrate knowledge controls). The session
//! plugin trio that used to be held back closed as of C3 (the per-session settings store is
//! `Store::session_plugin_rows` and friends in `src/store/mod.rs`), and T27
//! closed the LAST three - the Host EXTENSIONS this file used to pin as held:
//!
//! * `POST /v1/harness/sessions/{session_id}/threads/{thread_id}/regenerate` (W1, 2026-12-06):
//!   mounts as `api::regenerate::post_thread_regenerate` - a preview generation over the crate's own
//!   turn engine (`store/turns.rs` `preview_turn_input`) plus the SSE writer (`api/mod.rs`
//!   `SseStream`), ending in the guarded single-entry write (`replace_thread_transcript_entry`).
//! * `POST /v1/harness/sessions/{session_id}/sample` (R4) - `sessionsBySessionIdSample`: the
//!   write-free JSON sample (`api::sample::post_session_sample`), running a real turn over the
//!   conversation's history through the same preview seam.
//! * `POST /v1/harness/sessions/{session_id}/sample/stream` (R4, `harness-api.ts:101`) -
//!   `sessionsBySessionIdSampleStream`: the SSE arm of the same sample (`SampleStreamFrame`).
//!
//! The held-back set is now EMPTY: every template and operation of the contract is mounted in
//! `ROUTES`, and the last test below re-reads the TypeScript contract and pins exactly that - a new
//! contract route (or a gap that reopens) still fails it.
//!
//! Every number and every path below is copied from the TypeScript source of record
//! (`packages/loadscript/harness/src/shared/harness-api.ts`, the marked `HARNESS_PATH_TEMPLATES`
//! and `HARNESS_OPERATIONS` generated blocks), NOT observed from this Rust build, and the list is
//! deliberately duplicated here: a table that silently loses a route, gains one, or REORDERS one
//! changes which handler answers an ambiguous path (`api.ts` `matchRoute` returns the FIRST fit in
//! template-table order), and nothing else in the suite notices. The last test re-reads the marked
//! generated blocks and pins the exact gap, so it is a checked fact rather than a comment.
//!
//! This file is also the answer to the verification finding "no test references `ROUTES`": the boot
//! document's link map, the 405 sentences and the playground listing all read this table, and until
//! now only their downstream effects were pinned.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use typecrate_harness::api::ROUTES;
use typecrate_harness::contract;

/// The 57 contract `(route id, template)` pairs plus four native knowledge templates.
/// (`shared/harness-api.ts:54-108`), in the order the generated table lists them. The order is part
/// of the contract, so the expected value is an ORDERED list and the comparison is positional.
///
/// `plugins` and `pluginsByPluginId` are the T10 uplift: the Harness Plugin System's two routes,
/// which the contract places between `toolsByToolIdExecutions` and `models`.
///
/// `sessionsBySessionIdPlugins` and `sessionsBySessionIdPluginsByPluginId` are the C3 uplift: the
/// SESSION-scoped pair the contract places at `harness-api.ts:90-91`, immediately after
/// `sessionsBySessionIdToolsByToolIdExecutions` and before `sessionsBySessionIdThreads`. They sit in
/// that exact position in `ROUTES` for the same reason `matchRoute` uses it - template order is the
/// tie-break, so a session route moved past a more specific one is a different router.
///
/// The last three - regenerate, sample and its stream arm - are the T27 uplift, at the contract's
/// own position (`harness-api.ts:99-101`): between `sessionsBySessionIdThreadsByThreadIdTranscriptDocument`
/// and `sessionsBySessionIdTurns`.
const EXPECTED_TEMPLATES: [(&str, &str); 61] = [
    ("root", "/v1/harness"),
    ("health", "/v1/harness/health"),
    ("config", "/v1/harness/config"),
    ("harnesses", "/v1/harness/harnesses"),
    (
        "harnessesByHarnessName",
        "/v1/harness/harnesses/{harness_name}",
    ),
    (
        "harnessesByHarnessNameInstructions",
        "/v1/harness/harnesses/{harness_name}/instructions",
    ),
    (
        "harnessesByHarnessNameInstructionsByAgentId",
        "/v1/harness/harnesses/{harness_name}/instructions/{agent_id}",
    ),
    ("agents", "/v1/harness/agents"),
    ("agentsByAgentId", "/v1/harness/agents/{agent_id}"),
    ("tools", "/v1/harness/tools"),
    ("toolsByToolId", "/v1/harness/tools/{tool_id}"),
    (
        "toolsByToolIdExecutions",
        "/v1/harness/tools/{tool_id}/executions",
    ),
    ("plugins", "/v1/harness/plugins"),
    ("pluginsByPluginId", "/v1/harness/plugins/{plugin_id}"),
    ("models", "/v1/harness/models"),
    ("knowledgeCall", "/v1/harness/knowledge/call"),
    ("knowledgeSnapshot", "/v1/harness/knowledge/snapshot"),
    ("knowledgeFlush", "/v1/harness/knowledge/flush"),
    ("knowledgeDispose", "/v1/harness/knowledge/dispose"),
    ("sessions", "/v1/harness/sessions"),
    ("sessionsBySessionId", "/v1/harness/sessions/{session_id}"),
    (
        "sessionsBySessionIdDefinition",
        "/v1/harness/sessions/{session_id}/definition",
    ),
    (
        "sessionsBySessionIdUsage",
        "/v1/harness/sessions/{session_id}/usage",
    ),
    (
        "sessionsBySessionIdCommands",
        "/v1/harness/sessions/{session_id}/commands",
    ),
    (
        "sessionsBySessionIdRecords",
        "/v1/harness/sessions/{session_id}/records",
    ),
    (
        "sessionsBySessionIdQueue",
        "/v1/harness/sessions/{session_id}/queue",
    ),
    (
        "sessionsBySessionIdTasks",
        "/v1/harness/sessions/{session_id}/tasks",
    ),
    (
        "sessionsBySessionIdReset",
        "/v1/harness/sessions/{session_id}/reset",
    ),
    (
        "sessionsBySessionIdCancel",
        "/v1/harness/sessions/{session_id}/cancel",
    ),
    (
        "sessionsBySessionIdActions",
        "/v1/harness/sessions/{session_id}/actions",
    ),
    (
        "sessionsBySessionIdActionsByRequestIdAnswer",
        "/v1/harness/sessions/{session_id}/actions/{request_id}/answer",
    ),
    (
        "sessionsBySessionIdAgents",
        "/v1/harness/sessions/{session_id}/agents",
    ),
    (
        "sessionsBySessionIdAgentsByAgentId",
        "/v1/harness/sessions/{session_id}/agents/{agent_id}",
    ),
    (
        "sessionsBySessionIdAgentsByAgentIdInstruction",
        "/v1/harness/sessions/{session_id}/agents/{agent_id}/instruction",
    ),
    (
        "sessionsBySessionIdAgentsByAgentIdPrefix",
        "/v1/harness/sessions/{session_id}/agents/{agent_id}/prefix",
    ),
    (
        "sessionsBySessionIdTools",
        "/v1/harness/sessions/{session_id}/tools",
    ),
    (
        "sessionsBySessionIdToolsByToolId",
        "/v1/harness/sessions/{session_id}/tools/{tool_id}",
    ),
    (
        "sessionsBySessionIdToolsByToolIdSource",
        "/v1/harness/sessions/{session_id}/tools/{tool_id}/source",
    ),
    (
        "sessionsBySessionIdToolsByToolIdExecutions",
        "/v1/harness/sessions/{session_id}/tools/{tool_id}/executions",
    ),
    (
        "sessionsBySessionIdBackgroundInstances",
        "/v1/harness/sessions/{session_id}/background-instances",
    ),
    (
        "sessionsBySessionIdBackgroundInstancesByKindByInstanceId",
        "/v1/harness/sessions/{session_id}/background-instances/{kind}/{instance_id}",
    ),
    // C3: the SESSION plugin pair, at `harness-api.ts:90-91` — between the session TOOL executions
    // route and the thread routes, which is exactly where `matchRoute` looks for it.
    (
        "sessionsBySessionIdPlugins",
        "/v1/harness/sessions/{session_id}/plugins",
    ),
    (
        "sessionsBySessionIdPluginsByPluginId",
        "/v1/harness/sessions/{session_id}/plugins/{plugin_id}",
    ),
    (
        "sessionsBySessionIdThreads",
        "/v1/harness/sessions/{session_id}/threads",
    ),
    (
        "sessionsBySessionIdThreadsByThreadId",
        "/v1/harness/sessions/{session_id}/threads/{thread_id}",
    ),
    (
        "sessionsBySessionIdThreadsByThreadIdCancel",
        "/v1/harness/sessions/{session_id}/threads/{thread_id}/cancel",
    ),
    (
        "sessionsBySessionIdThreadsByThreadIdResume",
        "/v1/harness/sessions/{session_id}/threads/{thread_id}/resume",
    ),
    (
        "sessionsBySessionIdThreadsByThreadIdTranscript",
        "/v1/harness/sessions/{session_id}/threads/{thread_id}/transcript",
    ),
    (
        "sessionsBySessionIdThreadsByThreadIdTranscriptMessages",
        "/v1/harness/sessions/{session_id}/threads/{thread_id}/transcript/messages",
    ),
    (
        "sessionsBySessionIdThreadsByThreadIdTranscriptDocument",
        "/v1/harness/sessions/{session_id}/threads/{thread_id}/transcript/document",
    ),
    // T27: the three Host-extension routes, at the contract's position
    // (`harness-api.ts:99-101` - after the transcript-document read, before the turns roster).
    (
        "sessionsBySessionIdThreadsByThreadIdRegenerate",
        "/v1/harness/sessions/{session_id}/threads/{thread_id}/regenerate",
    ),
    (
        "sessionsBySessionIdSample",
        "/v1/harness/sessions/{session_id}/sample",
    ),
    (
        "sessionsBySessionIdSampleStream",
        "/v1/harness/sessions/{session_id}/sample/stream",
    ),
    (
        "sessionsBySessionIdTurns",
        "/v1/harness/sessions/{session_id}/turns",
    ),
    (
        "sessionsBySessionIdTurnsByTurnId",
        "/v1/harness/sessions/{session_id}/turns/{turn_id}",
    ),
    (
        "sessionsBySessionIdTurnsByTurnIdDisplay",
        "/v1/harness/sessions/{session_id}/turns/{turn_id}/display",
    ),
    (
        "sessionsBySessionIdTurnsByTurnIdEvents",
        "/v1/harness/sessions/{session_id}/turns/{turn_id}/events",
    ),
    (
        "sessionsBySessionIdTurnsByTurnIdStepsByStepId",
        "/v1/harness/sessions/{session_id}/turns/{turn_id}/steps/{step_id}",
    ),
    (
        "sessionsBySessionIdTurnsByTurnIdBlocksByBlockId",
        "/v1/harness/sessions/{session_id}/turns/{turn_id}/blocks/{block_id}",
    ),
    (
        "sessionsBySessionIdTurnsByTurnIdAttachmentsByAttachmentId",
        "/v1/harness/sessions/{session_id}/turns/{turn_id}/attachments/{attachment_id}",
    ),
    ("stream", "/v1/harness/stream"),
];

/// The 83 native operations counted BY VERB, i.e. the row a reader should be able to check against the
/// TypeScript table without re-deriving it: `Object.keys(table)` of every route is what the 405
/// sentence prints (`api.ts:4007`), so the per-verb totals are wire-visible facts. The plugin pair
/// is the T10 uplift: one more GET (the catalogue) and one more PATCH (the settings write). The
/// Wave 1 uplift adds `GET .../records` (one more GET), `POST .../resume` (one more POST) and the
/// `PATCH /tools/{tool_id}` plus `PATCH .../blocks/{block_id}` writes (two more PATCHes). The C3
/// uplift is the SESSION plugin trio: `GET .../sessions/{id}/plugins` and
/// `GET .../sessions/{id}/plugins/{plugin_id}` (two more GETs) and
/// `PATCH .../sessions/{id}/plugins/{plugin_id}` (one more PATCH), which closes the gap. The T27
/// uplift is the three extension POSTs: regenerate, sample and its stream arm (three more POSTs).
const OPERATIONS_BY_METHOD: [(&str, usize); 5] = [
    ("GET", 44),
    ("POST", 20),
    ("PATCH", 11),
    ("DELETE", 7),
    ("PUT", 1),
];

/// 1. Every generated template is present, with the contract's id, at the contract's position.
#[test]
fn the_table_carries_the_61_native_templates_in_the_contracts_order() {
    let actual: Vec<(&str, &str)> = ROUTES
        .iter()
        .map(|route| (route.id, route.template))
        .collect();

    assert_eq!(ROUTES.len(), 61, "the native surface has 61 path templates");
    assert_eq!(actual.len(), EXPECTED_TEMPLATES.len());

    // Positional: a reordered table is a different router, not an equivalent one.
    for (index, expected) in EXPECTED_TEMPLATES.iter().enumerate() {
        assert_eq!(
            actual[index], *expected,
            "route #{index} must be `{}` -> `{}`; the table order is `matchRoute`'s tie-break",
            expected.0, expected.1
        );
    }
}

/// 2. The operation count and its per-verb split, exactly as the TypeScript table adds up.
#[test]
fn the_table_declares_eighty_three_operations_with_the_native_verb_split() {
    let mut per_method: BTreeMap<&str, usize> = BTreeMap::new();

    for route in ROUTES.iter() {
        for (method, _) in route.operations {
            *per_method.entry(method).or_insert(0) += 1;
        }
    }

    let total: usize = per_method.values().sum();

    assert_eq!(total, 83, "the native surface declares 83 operations");

    // Exactly the five verbs the contract's `MethodTable` allows (`api.ts:3923`).
    let verbs: Vec<&&str> = per_method.keys().collect();

    assert_eq!(
        verbs,
        vec![&"DELETE", &"GET", &"PATCH", &"POST", &"PUT"],
        "an unexpected verb would answer 405 with a sentence no client can satisfy"
    );

    for (method, expected) in OPERATIONS_BY_METHOD {
        assert_eq!(
            per_method[method], expected,
            "`{method}` must appear {expected} times, like the TypeScript route table"
        );
    }

    // Cross-check the aggregate against the per-route sums, so the constant above cannot drift from
    // the table without this line moving too.
    let declared: usize = ROUTES.iter().map(|route| route.operations.len()).sum();

    assert_eq!(declared, 83);
}

/// 3. All 83 operations are reachable from the table, each exactly once: no variant is dead, no
///    variant is mounted twice, and no `(path, method)` pair is declared twice.
#[test]
fn every_operation_is_reachable_from_the_table_exactly_once() {
    let mut names: BTreeSet<String> = BTreeSet::new();
    let mut mounts: BTreeSet<(&str, &str)> = BTreeSet::new();
    let mut ids: BTreeSet<&str> = BTreeSet::new();
    let mut mentions = 0usize;

    for route in ROUTES.iter() {
        assert!(
            ids.insert(route.id),
            "route id `{}` is declared twice",
            route.id
        );

        for (method, operation) in route.operations {
            mentions += 1;

            // `Operation`'s `Debug` IS the variant name, which is the only stable handle the table
            // exposes for the "one variant per operation" rule.
            assert!(
                names.insert(format!("{operation:?}")),
                "operation `{operation:?}` is mounted more than once"
            );
            assert!(
                mounts.insert((route.template, method)),
                "`{method} {}` is declared twice",
                route.template
            );
        }
    }

    assert_eq!(
        names.len(),
        83,
        "the table must reach 83 distinct operations"
    );
    assert_eq!(mentions, 83, "and reach each of them exactly once");
    assert_eq!(mounts.len(), 83, "no path is mounted twice for one verb");
    assert_eq!(
        ids.len(),
        61,
        "and the 61 template ids are all different (a duplicate id would shadow a route)"
    );
}

/// 4. The three paths the standalone banner and the discovered route bridge advertise are table
///    entries with the verbs those mounts actually serve, so a banner can never name an unmounted
///    path.
#[test]
fn the_mount_paths_the_host_advertises_are_in_the_table() {
    let operations_of = |pathname: &str| -> Vec<&'static str> {
        ROUTES
            .iter()
            .filter(|route| route.template == pathname)
            .flat_map(|route| route.operations.iter().map(|(method, _)| *method))
            .collect()
    };

    assert_eq!(
        operations_of(contract::HARNESS_API_ROOT),
        vec!["GET"],
        "the boot document is a GET, and a POST to it is a contract 405"
    );
    assert_eq!(
        operations_of(contract::HARNESS_WS_STREAM_PATH),
        vec!["GET"],
        "the stream mount is the GET-with-upgrade the bridge registers"
    );
    assert_eq!(operations_of("/v1/harness/health"), vec!["GET"]);

    // The route bridge mounts exactly these three URL shapes
    // (`endpoint/harness/harness-route.rs`), and every one of them resolves through this table.
    assert!(
        ROUTES
            .iter()
            .any(|route| route.template == contract::HARNESS_API_ROOT)
    );
    assert!(
        ROUTES
            .iter()
            .any(|route| route.template == contract::HARNESS_WS_STREAM_PATH)
    );
}

/// 5. A mounted template never escapes the dispatcher's own matchers: every `{param}` segment is
///    lower-snake and every template is mount-relative, which is what `mount_segments` + `match_route`
///    assume when they answer 404 versus 405.
#[test]
fn every_template_is_mount_relative_with_snake_case_parameters() {
    let mount = contract::HARNESS_API_ROOT;

    for route in ROUTES.iter() {
        assert!(
            route.template == mount || route.template.starts_with(&format!("{mount}/")),
            "`{}` must live under the canonical mount",
            route.template
        );

        for segment in route.template[mount.len()..].split('/') {
            let Some(inner) = segment.strip_prefix('{') else {
                assert!(
                    !segment.contains('{'),
                    "`{segment}` mixes a literal and a parameter"
                );

                continue;
            };

            let name = inner
                .strip_suffix('}')
                .unwrap_or_else(|| panic!("`{}` has an unterminated parameter", route.template));

            assert!(
                !name.is_empty()
                    && name
                        .chars()
                        .all(|ch| ch.is_ascii_lowercase() || ch == '_' || ch.is_ascii_digit()),
                "parameter `{name}` of `{}` must be lower snake_case, like the OpenAPI spec's",
                route.template
            );
        }
    }
}

/// 6. The operation enum's variant names are pinned as a set, so "83 variants" is a checkable
///    statement rather than a comment. One variant per operation, and no variant without an operation.
#[test]
fn the_eighty_three_operation_names_are_the_ones_the_native_surface_describes() {
    let expected: BTreeSet<String> = [
        // host: root / health / config
        "GetRoot",
        "GetHealth",
        "GetConfig",
        "PatchConfig",
        // host: harness definitions
        "GetHarnesses",
        "PostHarness",
        "GetHarness",
        "PatchHarness",
        "DeleteHarness",
        "GetHarnessInstructions",
        "GetHarnessInstructionText",
        // host: global agents
        "GetAgents",
        "GetAgent",
        "PatchAgent",
        "DeleteAgent",
        // host: tool catalogue
        "GetTools",
        "GetTool",
        "PatchTool",
        "PostToolExecution",
        // host: built-in plugin catalogue
        "GetPlugins",
        "PatchPlugin",
        // host: model discovery
        "PostModels",
        // native knowledge control (Typecrate extension)
        "PostKnowledgeCall",
        "GetKnowledgeSnapshot",
        "PostKnowledgeFlush",
        "PostKnowledgeDispose",
        // sessions
        "GetSessions",
        "PostSession",
        "GetSession",
        "PatchSession",
        "DeleteSession",
        "GetSessionDefinition",
        "GetSessionUsage",
        "GetSessionCommands",
        "GetSessionRecords",
        "GetSessionQueue",
        "PostSessionTask",
        "PostSessionReset",
        "PostSessionCancel",
        // actions
        "GetSessionActions",
        "PostActionAnswer",
        // session agents
        "GetSessionAgents",
        "PostSessionAgent",
        "GetSessionAgent",
        "PatchSessionAgent",
        "DeleteSessionAgent",
        "GetSessionAgentInstruction",
        "PatchSessionAgentInstruction",
        "GetSessionAgentPrefix",
        // session tools
        "GetSessionTools",
        "PostSessionTool",
        "GetSessionTool",
        "PatchSessionTool",
        "DeleteSessionTool",
        "GetSessionToolSource",
        "PostSessionToolExecution",
        // session background instances
        "GetSessionBackgroundInstances",
        "DeleteSessionBackgroundInstance",
        // session plugins — C3: the SESSION-scoped plugin trio. `GetSessionPlugins` is the session's
        // own catalogue page, `GetSessionPlugin` one row of it, and `PatchSessionPlugin` the write that
        // changes what THIS conversation runs with and no other (`api.ts:3132-3231`).
        "GetSessionPlugins",
        "GetSessionPlugin",
        "PatchSessionPlugin",
        // threads
        "GetSessionThreads",
        "PostSessionThread",
        "GetSessionThread",
        "DeleteSessionThread",
        "PostThreadCancel",
        "PostThreadResume",
        // T27: the one REST route that streams (W1's regenerate).
        "PostThreadRegenerate",
        // transcripts
        "GetTranscriptMetadata",
        "PutTranscript",
        "GetTranscriptMessages",
        "GetTranscriptDocument",
        // T27: the two no-write sample routes (R4).
        "PostSessionSample",
        "PostSessionSampleStream",
        // turns
        "GetSessionTurns",
        "GetSessionTurn",
        "GetSessionTurnDisplay",
        "GetSessionTurnEvents",
        "GetSessionTurnStep",
        "GetSessionTurnBlock",
        "PatchSessionTurnBlock",
        "GetSessionTurnAttachment",
        // stream
        "StreamRoute",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();

    let mounted: BTreeSet<String> = ROUTES
        .iter()
        .flat_map(|route| route.operations.iter())
        .map(|(_, operation)| format!("{operation:?}"))
        .collect();

    assert_eq!(expected.len(), 83);
    assert_eq!(
        mounted, expected,
        "the table must reach exactly the operations the contract describes"
    );

    // The exhaustive `match` in `api/mod.rs` refuses to compile if a variant is missing, so the set
    // equality above is the runtime half of the same guarantee.
    let one_operation_per_name: usize = ROUTES
        .iter()
        .flat_map(|route| route.operations.iter())
        .count();

    assert_eq!(one_operation_per_name, 83);
}

// ---------------------------------------------------------------------------
// The gap, pinned against the contract source instead of remembered
// ---------------------------------------------------------------------------

/// The current TypeScript authority for both generated route blocks.
const CONTRACT_AUTHORITY: &str = "packages/loadscript/harness/src/shared/harness-api.ts";

/// Reads one file out of the TypeScript source of record. The path is repo-root relative, and the
/// pin fails loudly (rather than skipping) when the file is missing: a silent skip is how a contract
/// pin becomes a comment.
fn reference_text(relative: &str) -> String {
    let path = typecrate_harness::package_root::repo_root().join(relative);

    std::fs::read_to_string(&path).unwrap_or_else(|error| {
        panic!(
            "`{relative}` is the authority for this pin: {error} \
             (check out the reference repository at `packages/loadscript/harness`)"
        )
    })
}

/// Returns the body between a generated contract block's START and END markers.
///
/// The markers, rather than TypeScript declaration syntax, delimit the authority. This keeps the
/// parser independent of the `as const`/`satisfies` suffixes emitted by the generator.
fn generated_block<'a>(text: &'a str, name: &str) -> &'a str {
    let start_marker = format!("/* RUST-CONTRACT:{name}:START */");
    let end_marker = format!("/* RUST-CONTRACT:{name}:END */");
    let start = text.find(&start_marker).unwrap_or_else(|| {
        panic!("the contract is missing the `{name}` generated block start marker")
    });
    let body = &text[start + start_marker.len()..];
    let end = body
        .find(&end_marker)
        .unwrap_or_else(|| panic!("the contract's `{name}` generated block has no end marker"));

    &body[..end]
}

/// Finds the closing delimiter of a generated JSON-style literal.
///
/// Delimiters inside quoted strings are ignored, and nested delimiters of the same kind are counted.
/// The returned index is a byte offset suitable for slicing the original TypeScript text.
fn matching_delimiter(literal: &str, open: char, close: char) -> usize {
    let mut depth = 0_usize;
    let mut in_string = false;
    let mut escaped = false;

    for (index, ch) in literal.char_indices() {
        if in_string {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_string = false;
            }

            continue;
        }

        match ch {
            '"' => in_string = true,
            ch if ch == open => depth += 1,
            ch if ch == close => {
                depth = depth
                    .checked_sub(1)
                    .expect("the generated literal closes before it opens");

                if depth == 0 {
                    return index;
                }
            }
            _ => {}
        }
    }

    panic!("the generated literal is missing its closing `{close}` delimiter")
}

/// Extracts only the object or array literal from a marked generated block.
///
/// The assignment's suffix (`as const`, optionally followed by `satisfies`) is deliberately excluded
/// by stopping at the matching closing delimiter.
fn generated_literal<'a>(block: &'a str, open: char, close: char, name: &str) -> &'a str {
    let assignment = block
        .find('=')
        .unwrap_or_else(|| panic!("the `{name}` generated block has no assignment"));
    let expression = &block[assignment + 1..];
    let start = expression.find(open).unwrap_or_else(|| {
        panic!("the `{name}` generated block has no opening `{open}` delimiter")
    });
    let literal = &expression[start..];
    let end = matching_delimiter(literal, open, close);

    &literal[..end + close.len_utf8()]
}

/// Converts the generator's trailing-comma TypeScript literals to JSON without touching strings.
///
/// `serde_json` accepts the quoted keys and values emitted by the generator, but not the trailing
/// commas before `}` or `]`. Looking ahead past whitespace also handles nested operation objects.
fn strip_trailing_commas(literal: &str) -> String {
    let mut output = String::with_capacity(literal.len());
    let mut in_string = false;
    let mut escaped = false;

    for (index, ch) in literal.char_indices() {
        if in_string {
            output.push(ch);

            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_string = false;
            }

            continue;
        }

        match ch {
            '"' => {
                in_string = true;
                output.push(ch);
            }
            ',' => {
                let tail = &literal[index + ch.len_utf8()..];
                let next = tail.chars().find(|ch| !ch.is_whitespace());

                // A comma immediately before either closing delimiter is TypeScript-only syntax.
                if !matches!(next, Some('}') | Some(']')) {
                    output.push(ch);
                }
            }
            _ => output.push(ch),
        }
    }

    output
}

/// Parses one marked generated block as JSON, preserving its declaration order through serde_json's
/// `preserve_order` feature.
fn parse_generated_json(block: &str, open: char, close: char, name: &str) -> serde_json::Value {
    let literal = generated_literal(block, open, close, name);
    let json = strip_trailing_commas(literal);

    serde_json::from_str(&json).unwrap_or_else(|error| {
        panic!(
            "the `{name}` generated block is not valid JSON after TypeScript cleanup: {error}\n{json}"
        )
    })
}

/// The `(route id, template)` pairs of `HARNESS_PATH_TEMPLATES`, in generated declaration order.
///
/// `serde_json` with `preserve_order` retains object insertion order, so the resulting `Vec` remains
/// positional rather than being sorted by a map.
fn contract_templates(text: &str) -> Vec<(String, String)> {
    let block = generated_block(text, "PATH-TEMPLATES");
    let value = parse_generated_json(block, '{', '}', "PATH-TEMPLATES");
    let templates = value
        .as_object()
        .expect("HARNESS_PATH_TEMPLATES must be a JSON object");

    templates
        .iter()
        .map(|(id, template)| {
            let template = template
                .as_str()
                .unwrap_or_else(|| panic!("the path template `{id}` must be a JSON string"));

            (id.clone(), template.to_owned())
        })
        .collect()
}

/// The `(route id, verb)` pairs in `HARNESS_OPERATIONS`, in generated declaration order.
///
/// Every array row is retained: an unknown method must reach the exact verb-split assertion below,
/// rather than being silently discarded by the parser.
fn contract_operations(text: &str) -> Vec<(String, String)> {
    let block = generated_block(text, "OPERATIONS");
    let value = parse_generated_json(block, '[', ']', "OPERATIONS");
    let operations = value
        .as_array()
        .expect("HARNESS_OPERATIONS must be a JSON array");

    operations
        .iter()
        .enumerate()
        .map(|(index, operation)| {
            let object = operation
                .as_object()
                .unwrap_or_else(|| panic!("operation #{index} must be a JSON object"));
            let route = object
                .get("route")
                .and_then(|value| value.as_str())
                .unwrap_or_else(|| panic!("operation #{index} has no string `route`"));
            let method = object
                .get("method")
                .and_then(|value| value.as_str())
                .unwrap_or_else(|| panic!("operation #{index} has no string `method`"));

            (route.to_owned(), method.to_owned())
        })
        .collect()
}

/// 7. The contract, re-read: this build mounts EVERY contract template under the contract's id.
///    The held-back set is EMPTY - the session plugin trio closed with the per-session settings
///    store, and T27 closed the last three Host extensions (W1 regenerate, R4 sample and its
///    sample/stream SSE arm) with the crate's own turn engine (the preview-run seam in
///    `store/turns.rs`) and the SSE writer in `api/mod.rs`. Both lists below are the EMPTY set, so
///    a NEW contract route (or a gap that reopens) still fails here.
#[test]
fn this_build_mounts_every_contract_operation() {
    let text = reference_text(CONTRACT_AUTHORITY);
    let templates = contract_templates(&text);
    let operations = contract_operations(&text);

    // The contract's own totals, measured from the source of record: W1 moved 52/74 to 53/75,
    // R4's sample route moved it to 54/76, and R4's sample/stream route (`harness-api.ts:101`,
    // added in the 2026-12-12 contract uplift) moved it again to 57/79.
    assert_eq!(
        templates.len(),
        57,
        "HARNESS_PATH_TEMPLATES declares 57 templates"
    );
    assert_eq!(
        operations.len(),
        79,
        "the routes table declares 79 operations"
    );

    let mut by_verb: BTreeMap<&str, usize> = BTreeMap::new();

    for (_, verb) in operations.iter() {
        *by_verb.entry(verb.as_str()).or_insert(0) += 1;
    }

    assert_eq!(
        by_verb,
        BTreeMap::from([
            ("DELETE", 7_usize),
            ("GET", 43),
            ("PATCH", 11),
            // 17, not 14: W1's regenerate POST plus R4's write-free sample POST and its
            // sample/stream SSE POST - all three mounted as of T27.
            ("POST", 17),
            ("PUT", 1),
        ]),
        "the contract's per-verb split is the sum a client sees across every 405 sentence"
    );

    // Every CONTRACT route must carry the contract's template under the contract's id. The four
    // Typecrate knowledge extensions are checked separately below as an exact native allow-list;
    // they are not silently treated as TypeScript contract routes.
    let contract_by_id: BTreeMap<&str, &str> = templates
        .iter()
        .map(|(id, template)| (id.as_str(), template.as_str()))
        .collect();
    let native_ids = BTreeSet::from([
        "knowledgeCall",
        "knowledgeSnapshot",
        "knowledgeFlush",
        "knowledgeDispose",
    ]);

    for route in ROUTES.iter() {
        if let Some(expected) = contract_by_id.get(route.id) {
            assert_eq!(
                Some(expected),
                Some(&route.template),
                "`{}` must mount the contract's template for that route id",
                route.id
            );
        } else {
            assert!(
                native_ids.contains(route.id),
                "unexpected native route id `{}`",
                route.id
            );
        }
    }

    // THE HELD-BACK SET, in contract order (`harness-api.ts:99-101` when it was non-empty:
    // regenerate, then sample and its stream arm). T27 mounted all three, so the set is EMPTY:
    // the two assertions below fail on any template or operation this build stops mounting.
    let mounted_ids: BTreeSet<&str> = ROUTES.iter().map(|route| route.id).collect();
    let missing_templates: Vec<&str> = templates
        .iter()
        .filter(|(id, _)| !mounted_ids.contains(id.as_str()))
        .map(|(id, _)| id.as_str())
        .collect();

    assert_eq!(
        missing_templates,
        Vec::<&str>::new(),
        "every template the contract declares is mounted: the held-back set (regenerate, sample, \
         sample/stream - closed by T27 with the crate's own turn engine and the SSE writer) is EMPTY."
    );

    // The held-back operations, in contract order. Two GETs and one PATCH used to sit here (the
    // session plugin trio) and closed with the per-session settings store; the three extension
    // POSTs closed with T27, so the mounted 79 IS the contract's 79.
    let mounted_rows: BTreeSet<(&str, &str)> = ROUTES
        .iter()
        .flat_map(|route| {
            route
                .operations
                .iter()
                .map(move |(verb, _)| (route.id, *verb))
        })
        .collect();

    let missing_operations: Vec<(&str, &str)> = operations
        .iter()
        .filter(|(id, verb)| !mounted_rows.contains(&(id.as_str(), verb.as_str())))
        .map(|(id, verb)| (id.as_str(), verb.as_str()))
        .collect();

    assert_eq!(
        missing_operations,
        Vec::<(&str, &str)>::new(),
        "the mounted 79 equals the contract's 79: every operation is mounted"
    );

    // The Typecrate extension is equally strict: exactly these four native operations, with no
    // additional or missing route/method pair hiding behind the TypeScript parity assertion.
    let native_operations: BTreeSet<(&str, &str)> = ROUTES
        .iter()
        .filter(|route| native_ids.contains(route.id))
        .flat_map(|route| {
            route
                .operations
                .iter()
                .map(move |(verb, _)| (route.id, *verb))
        })
        .collect();
    assert_eq!(
        native_operations,
        BTreeSet::from([
            ("knowledgeCall", "POST"),
            ("knowledgeSnapshot", "GET"),
            ("knowledgeFlush", "POST"),
            ("knowledgeDispose", "POST"),
        ])
    );
}
