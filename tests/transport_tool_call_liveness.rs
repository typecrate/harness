//! Tool-call composition liveness pins — the Rust mirror of
//! `packages/underload/harness/src/engine/transport/openai.tool-call-liveness.test.ts`
//! (the 2026-11-19 fixes: D1 name echo, D2 minted ids, D3 de-multiplexing, D4
//! completeToolRound / truncation exemption).
//!
//! Every pin reads the STREAMED OUTCOME of one scripted body against a local listener; the
//! id-pairing pin additionally replays the minted ids through `wire_messages` and reads the
//! exact request bytes, because a wire id is only honest where it leaves the process.
//!
//! The TS timeout probes of that file (`:656`, `:742`, `:809`) have NO Rust counterpart:
//! this transport carries no provider timers at all (the header of `src/transport.rs`), so
//! there is nothing to pin there.

use std::collections::BTreeMap;
use std::sync::Arc;

use axum::extract::State;
use axum::response::Response;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use typecrate_harness::contract::{HarnessMessage, HarnessToolCall, ProviderConfig, ToolDecl};
use typecrate_harness::transport::{self, StreamResult, TransportError};

// ---------------------------------------------------------------------------
// The scripted provider (the same shape tests/transport.rs uses)
// ---------------------------------------------------------------------------

/// The one answer to give: content type plus the exact body bytes.
#[derive(Debug, Clone)]
struct Script {
    content_type: &'static str,
    body: String,
}

/// What the provider received.
#[derive(Debug)]
struct Provider {
    script: Script,
}

async fn handle(State(state): State<Arc<Provider>>) -> Response {
    Response::builder()
        .header("content-type", state.script.content_type)
        .body(axum::body::Body::from(state.script.body.clone()))
        .expect("a response made from a script")
}

/// Starts one scripted provider and returns its base URL.
async fn provider(body: String) -> String {
    let state = Arc::new(Provider {
        script: Script {
            content_type: "text/event-stream",
            body,
        },
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("an ephemeral port is available");
    let address = listener.local_addr().expect("a bound address");

    tokio::spawn(async move {
        let app = axum::Router::new()
            .route("/chat/completions", axum::routing::post(handle))
            .with_state(state);

        axum::serve(listener, app)
            .await
            .expect("the scripted listener serves");
    });

    format!("http://{address}")
}

fn config(base: &str) -> ProviderConfig {
    ProviderConfig {
        base_url: base.to_owned(),
        api_key: Some("secret-key".to_owned()),
        model: "model-of-the-hour".to_owned(),
        headers: BTreeMap::new(),
        sampling: None,
    }
}

/// Runs one request against a scripted body.
async fn ask(body: String) -> Result<StreamResult, TransportError> {
    let base = provider(body).await;
    let client = transport::OpenAiClient::new(config(&base));
    let signal = CancellationToken::new();
    let mut events: Vec<transport::StreamEvent> = Vec::new();

    client
        .stream_chat(
            &[HarnessMessage::User {
                content: "launch the batteries".to_owned(),
                attachments: vec![],
                included: None,
                message_id: None,
            }],
            &[ToolDecl {
                name: "delegate".to_owned(),
                description: String::new(),
                parameters: None,
            }],
            &signal,
            &mut |event| events.push(event),
        )
        .await
}

// ---------------------------------------------------------------------------
// Stream shapes
// ---------------------------------------------------------------------------

fn frame(value: Value) -> String {
    format!(
        "data: {}\n\n",
        serde_json::to_string(&value).expect("a frame serializes")
    )
}

/// One `delta.tool_calls[]` fragment frame.
fn tool(fragment: Value) -> String {
    frame(json!({ "choices": [{ "delta": { "tool_calls": [fragment] } }] }))
}

fn text(content: &str) -> String {
    frame(json!({ "choices": [{ "delta": { "content": content } }] }))
}

fn finish(reason: &str) -> String {
    frame(json!({ "choices": [{ "delta": {}, "finish_reason": reason }] }))
}

/// A whole stream that CLOSES: every frame, then `[DONE]`.
fn closed(frames: &[String]) -> String {
    let mut body = frames.join("");

    body.push_str("data: [DONE]\n\n");

    body
}

/// A whole stream that closes WITHOUT the sentinel and without a finish reason — the
/// early-close body the liveness fix exists for (`openai.ts:2500-2511`).
fn silent_close(frames: &[String]) -> String {
    frames.join("")
}

// ---------------------------------------------------------------------------
// D1 — the name rule: pieces concatenate, echoes do not.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn concatenates_a_name_the_provider_streams_in_pieces() {
    // `openai.tool-call-liveness.test.ts:304`: OpenAI's shape — the name arrives split
    // across deltas, all BEFORE the first argument byte. Those pieces MUST concatenate.
    let result = ask(closed(&[
        tool(json!({"index": 0, "id": "call_1", "function": {"name": "deleg"}})),
        tool(json!({"index": 0, "function": {"name": "ate", "arguments": "{\"t\":"}})),
        tool(json!({"index": 0, "function": {"arguments": "\"a\"}"}})),
        finish("tool_calls"),
    ]))
    .await
    .expect("a complete tool round");

    assert_eq!(
        result.tool_calls,
        vec![typecrate_harness::contract::ToolCall {
            id: "call_1".to_owned(),
            name: "delegate".to_owned(),
            arguments: "{\"t\":\"a\"}".to_owned(),
        }],
        "`deleg` + `ate` is `delegate`, the real tool — never a drop"
    );
    assert_eq!(result.stop_reason.as_deref(), Some("tool_calls"));
}

#[tokio::test]
async fn ignores_the_full_name_a_relay_echoes_on_every_delta() {
    // `:333`: a relay that repeats `id` + `function.name` on EVERY delta of the block. An
    // unconditional append would give `delegatedelegate`, which resolves to no tool and
    // fails the WHOLE multi-call block. The echo is the ONLY drop the rule makes.
    let result = ask(closed(&[
        tool(json!({"index": 0, "id": "call_1", "function": {"name": "delegate", "arguments": ""}})),
        tool(json!({"index": 0, "id": "call_1", "function": {"name": "delegate", "arguments": "{\"agents\":["}})),
        tool(json!({"index": 0, "id": "call_1", "function": {"name": "delegate", "arguments": "]}"}})),
        finish("tool_calls"),
    ]))
    .await
    .expect("a complete tool round");

    assert_eq!(
        result.tool_calls,
        vec![typecrate_harness::contract::ToolCall {
            id: "call_1".to_owned(),
            name: "delegate".to_owned(),
            arguments: "{\"agents\":[]}".to_owned(),
        }],
        "one `delegate`, the arguments intact: every echo is dropped"
    );
}

#[tokio::test]
async fn takes_a_late_name_while_the_slot_is_unnamed_then_ignores_every_echo() {
    // `:371`: arguments arrived first with NO name at all, so the FIRST late name is taken
    // (an unresolvable `''` is worse than a late name) and the second one is an echo.
    let result = ask(closed(&[
        tool(json!({"index": 1, "function": {"arguments": "{\"a\":1}"}})),
        tool(json!({"index": 1, "function": {"name": "delegate"}})),
        tool(json!({"index": 1, "function": {"name": "delegate"}})),
        finish("tool_calls"),
    ]))
    .await
    .expect("a complete tool round");

    assert_eq!(
        result.tool_calls,
        vec![typecrate_harness::contract::ToolCall {
            id: "harness-call-1".to_owned(),
            name: "delegate".to_owned(),
            arguments: "{\"a\":1}".to_owned(),
        }]
    );
}

#[tokio::test]
async fn concatenates_a_name_piece_that_arrives_after_the_first_argument_byte() {
    // `:400` (review F2): the echo guard used to ALSO drop every name once the slot had
    // taken an argument byte. That clause regressed a shape the OpenAI schema permits —
    // `deleg`, one argument byte, `ate` — and plain concatenation gives the correct
    // `delegate`. The F2 revision has NO argument-length clause.
    let result = ask(closed(&[
        tool(json!({"index": 0, "id": "call_split", "function": {"name": "deleg"}})),
        tool(json!({"index": 0, "function": {"arguments": "{\"a\":1}"}})),
        tool(json!({"index": 0, "function": {"name": "ate"}})),
        finish("tool_calls"),
    ]))
    .await
    .expect("a complete tool round");

    assert_eq!(
        result.tool_calls,
        vec![typecrate_harness::contract::ToolCall {
            id: "call_split".to_owned(),
            name: "delegate".to_owned(),
            arguments: "{\"a\":1}".to_owned(),
        }],
        "`deleg` + `ate` across an argument byte is still `delegate`"
    );
}

// ---------------------------------------------------------------------------
// D4 — completeToolRound and the truncation-guard exemption.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn keeps_a_complete_tool_round_when_the_body_closes_without_a_sentinel() {
    // `:447`: THE fix for the reported stall. A relay leg withholds the whole tool region
    // and closes with one final frame, so a body ending with no sentinel and no
    // finish_reason can still hold a FULLY generated block. It launches like any round.
    let result = ask(silent_close(&[
        text("."),
        tool(json!({"index": 0, "id": "call_1", "function": {"name": "delegate", "arguments": "{\"t\":\"x\"}"}})),
    ]))
    .await
    .expect("a complete tool round survives the silent close");

    assert_eq!(
        result.tool_calls,
        vec![typecrate_harness::contract::ToolCall {
            id: "call_1".to_owned(),
            name: "delegate".to_owned(),
            arguments: "{\"t\":\"x\"}".to_owned(),
        }],
        "the same calls the code gives when `[DONE]` DOES arrive"
    );
    assert_eq!(
        result.stop_reason.as_deref(),
        Some("tool_calls"),
        "a complete tool round is a tool round, sentinel or not"
    );
}

#[tokio::test]
async fn still_fails_a_half_written_tool_block() {
    // `:481`: the truncation guard survives for the case it exists for — `arguments`
    // stopped mid-JSON, so the call is NOT executable and the request stays retryable.
    let error = ask(silent_close(&[
        text("."),
        tool(json!({"index": 0, "id": "call_1", "function": {"name": "delegate", "arguments": "{\"agents\":[{\"task\""}})),
    ]))
    .await
    .expect_err("a half-written block still fails the guard");

    assert_eq!(error, TransportError::Truncated);
}

#[tokio::test]
async fn does_not_treat_arguments_that_parse_to_a_non_object_as_a_completed_round() {
    // `:506`: the completeness test is "parses to a JSON OBJECT" — the same rule the
    // outbound wire applies. A block the transport would have to repair (`[]` → `''`) is
    // never declared finished.
    let error = ask(silent_close(&[tool(json!({
        "index": 0,
        "id": "call_1",
        "function": {"name": "stats", "arguments": "[]"}
    }))]))
    .await
    .expect_err("an array round is not a completed round");

    assert_eq!(error, TransportError::Truncated);
}

#[tokio::test]
async fn empty_arguments_keep_the_conervative_retry() {
    // `openai.ts:2495-2498`: a no-argument call whose provider streamed `arguments: ''`
    // (or nothing) does NOT count as complete — `''` is not a JSON object and the
    // transport cannot tell "no arguments" from "cut before the first argument byte".
    let error = ask(silent_close(&[tool(json!({
        "index": 0,
        "id": "call_1",
        "function": {"name": "timeNow", "arguments": ""}
    }))]))
    .await
    .expect_err("`''` arguments keep the retry they always kept");

    assert_eq!(error, TransportError::Truncated);
}

// ---------------------------------------------------------------------------
// D3 — de-multiplexing: index, then id, then the streaming slot.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn sends_an_indexless_continuation_to_the_slot_being_streamed_not_to_slot_zero() {
    // `:531`: `?? 0` merged EVERY index-less fragment into slot 0. Here the provider drops
    // `index` on the continuation of call #1; the late index-less NAME `beta` follows slot
    // 1, and slot 1 already holds that name, so it is an echo and changes nothing.
    let result = ask(closed(&[
        tool(
            json!({"index": 0, "id": "c0", "function": {"name": "alpha", "arguments": "{\"q\":"}}),
        ),
        tool(json!({"index": 0, "function": {"arguments": "\"news\"}"}})),
        tool(json!({"index": 1, "id": "c1", "function": {"name": "beta", "arguments": "{\"q\":"}})),
        tool(json!({"function": {"arguments": "\"x\"}"}})),
        tool(json!({"function": {"name": "beta"}})),
        finish("tool_calls"),
    ]))
    .await
    .expect("a complete tool round");

    assert_eq!(
        result.tool_calls,
        vec![
            typecrate_harness::contract::ToolCall {
                id: "c0".to_owned(),
                name: "alpha".to_owned(),
                arguments: "{\"q\":\"news\"}".to_owned(),
            },
            typecrate_harness::contract::ToolCall {
                id: "c1".to_owned(),
                name: "beta".to_owned(),
                arguments: "{\"q\":\"x\"}".to_owned(),
            },
        ],
        "the late fragments follow the slot the provider is on"
    );
}

#[tokio::test]
async fn keeps_a_provider_that_never_sends_an_index_on_slot_zero() {
    // `:564`: no `index`, no `id` anywhere — the single-call shape the old `?? 0` was
    // written for. The accumulator's only slot is 0 and the fragments still concatenate.
    let result = ask(closed(&[
        tool(json!({"function": {"name": "alpha", "arguments": "{\"q\":"}})),
        tool(json!({"function": {"arguments": "\"news\"}"}})),
        finish("tool_calls"),
    ]))
    .await
    .expect("a complete tool round");

    assert_eq!(
        result.tool_calls,
        vec![typecrate_harness::contract::ToolCall {
            id: "harness-call-0".to_owned(),
            name: "alpha".to_owned(),
            arguments: "{\"q\":\"news\"}".to_owned(),
        }]
    );
}

#[tokio::test]
async fn opens_its_own_slot_for_an_unseen_id_and_returns_to_a_known_one() {
    // `:591`: a gateway that sends ids but NO indexes is still describing parallel calls.
    // Merging them into slot 0 would give `name: 'alphabeta'` over `'{}{}'`. The third
    // fragment re-uses `c0`, and an id names exactly one call, so it goes back to slot 0.
    let result = ask(closed(&[
        tool(json!({"id": "c0", "function": {"name": "alpha", "arguments": "{}"}})),
        tool(json!({"id": "c1", "function": {"name": "beta", "arguments": "{}"}})),
        tool(json!({"id": "c0", "function": {"arguments": ""}})),
        finish("tool_calls"),
    ]))
    .await
    .expect("a complete tool round");

    assert_eq!(
        result.tool_calls,
        vec![
            typecrate_harness::contract::ToolCall {
                id: "c0".to_owned(),
                name: "alpha".to_owned(),
                arguments: "{}".to_owned(),
            },
            typecrate_harness::contract::ToolCall {
                id: "c1".to_owned(),
                name: "beta".to_owned(),
                arguments: "{}".to_owned(),
            },
        ],
        "an unseen id OPENS a slot one past the highest in use"
    );
}

// ---------------------------------------------------------------------------
// D2 — the minted id, and the pairing it protects.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn mints_a_distinct_id_per_anonymous_call_in_slot_order() {
    // `:866`: two parallel `delegate` calls with no id anywhere — the case that made the
    // transcript unpairable. The mint is deterministic: the fragments fully determine it.
    let result = ask(closed(&[
        tool(json!({"index": 0, "function": {"name": "delegate", "arguments": "{\"t\":\"1\"}"}})),
        tool(json!({"index": 1, "function": {"name": "delegate", "arguments": "{\"t\":\"2\"}"}})),
        finish("tool_calls"),
    ]))
    .await
    .expect("a complete tool round");

    let ids: Vec<&str> = result
        .tool_calls
        .iter()
        .map(|call| call.id.as_str())
        .collect();

    assert_eq!(ids, vec!["harness-call-0", "harness-call-1"]);

    let unique: std::collections::HashSet<&&str> = ids.iter().collect();

    assert_eq!(unique.len(), 2, "no two calls in one block share a key");
}

#[tokio::test]
async fn never_mints_an_id_that_duplicates_one_the_provider_really_sent() {
    // `:948`: a provider that uses the transport's own prefix on slot 0 must not receive a
    // second `harness-call-1` on the anonymous slot 1 — a duplicate key would put the
    // transcript back in the unpairable state the mint exists to prevent. The bump walks.
    let result = ask(closed(&[
        tool(json!({"index": 0, "id": "harness-call-1", "function": {"name": "alpha", "arguments": "{}"}})),
        tool(json!({"index": 1, "function": {"name": "beta", "arguments": "{}"}})),
        finish("tool_calls"),
    ]))
    .await
    .expect("a complete tool round");

    assert_eq!(
        result.tool_calls,
        vec![
            typecrate_harness::contract::ToolCall {
                id: "harness-call-1".to_owned(),
                name: "alpha".to_owned(),
                arguments: "{}".to_owned(),
            },
            typecrate_harness::contract::ToolCall {
                id: "harness-call-1-1".to_owned(),
                name: "beta".to_owned(),
                arguments: "{}".to_owned(),
            },
        ],
        "the collision bumps the mint, never the provider's own id"
    );
}

#[tokio::test]
async fn the_minted_id_pairs_on_both_sides_of_the_replay() {
    // `:885`: the minted id is the ONE string on the assistant message
    // (`tool_calls[].id`) and on the matching result (`tool_call_id`) — both sides are
    // built from the same [`ToolCall`] the transport returned, so the pairing is complete
    // both ways: every issued id is answered, and every answer names an issued id.
    let result = ask(closed(&[
        tool(json!({"index": 0, "function": {"name": "delegate", "arguments": "{\"t\":\"1\"}"}})),
        tool(json!({"index": 1, "function": {"name": "delegate", "arguments": "{\"t\":\"2\"}"}})),
        finish("tool_calls"),
    ]))
    .await
    .expect("a complete tool round");

    // The transcript the runtime holds after this turn: the calls commit VERBATIM onto
    // the assistant entry, and every result answers with the call's own id.
    let mut messages = vec![
        HarnessMessage::User {
            content: "launch the batteries".to_owned(),
            attachments: vec![],
            included: None,
            message_id: None,
        },
        HarnessMessage::Assistant {
            content: String::new(),
            tool_calls: result
                .tool_calls
                .iter()
                .map(|call| HarnessToolCall {
                    id: call.id.clone(),
                    name: call.name.clone(),
                    arguments: call.arguments.clone(),
                })
                .collect(),
            reasoning: None,
            included: None,
            reasoning_included: None,
            message_id: None,
        },
    ];

    for call in &result.tool_calls {
        messages.push(HarnessMessage::Tool {
            content: format!("ok {}", call.id),
            tool_call_id: call.id.clone(),
            name: call.name.clone(),
            attachments: vec![],
            outcome: None,
            included: None,
            message_id: None,
        });
    }

    let wire = transport::wire_messages(&messages, false).expect("the replay wires");

    // The exact bytes of the replay request: `tool_calls[].id` and `tool_call_id` carry
    // the SAME synthetic ids, so the provider — and every later replay — can pair them.
    assert_eq!(
        wire,
        vec![
            json!({"role": "user", "content": "launch the batteries"}),
            json!({
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {"id": "harness-call-0", "type": "function", "function": {"name": "delegate", "arguments": "{\"t\":\"1\"}"}},
                    {"id": "harness-call-1", "type": "function", "function": {"name": "delegate", "arguments": "{\"t\":\"2\"}"}},
                ]
            }),
            json!({"role": "tool", "tool_call_id": "harness-call-0", "content": "ok harness-call-0", "name": "delegate"}),
            json!({"role": "tool", "tool_call_id": "harness-call-1", "content": "ok harness-call-1", "name": "delegate"}),
        ],
        "both sides of every pair read the SAME minted string"
    );

    let issued: Vec<&str> = wire[1]["tool_calls"]
        .as_array()
        .expect("tool calls")
        .iter()
        .map(|call| call["id"].as_str().expect("an id"))
        .collect();
    let answered: Vec<&str> = wire[2..]
        .iter()
        .map(|message| message["tool_call_id"].as_str().expect("a tool_call_id"))
        .collect();

    assert_eq!(answered, issued, "the pairing is complete both ways");
}
