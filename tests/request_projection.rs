//! W12a — the REQUEST PROJECTION: the inclusion flags become real, and `messageId` is minted
//! at canonical creation.
//!
//! Everything pinned below is read off `packages/underload/harness` (the TS source of record),
//! not observed from this build:
//!
//! * `src/engine/core/agent.ts:476-503` (`withIncluded`) + `:518-526`
//!   (`withoutWithheldReasoning`) — the request copy: `messageId` always stripped, a flag key
//!   kept only when exactly `false`, and a reasoning-withheld assistant's thinking text
//!   resolved OUT of the copy;
//! * `src/engine/harness.ts:12150-12292` (`projectTranscript`) — the per-entry verdict (R8:
//!   `:12164-12169` "no promotion step"), the pure skip (`:12191-12194`), the withheld-result
//!   set (`:12178-12184`), the withheld placeholder (`:12235-12248`, the note word for word),
//!   and ownerless results when the OWNER is the withheld entry (`:12115-12123`);
//! * `src/engine/core/message-id.ts` — the `msg-<n>` mint (`:88-105`), the allocator's
//!   copy-never-rermint rule (`:113-146`), and the last-key-slot write (`:156-160`).
//!
//! THE CASCADE RULE, stated once because the brief asks for it: there IS NO write-side cascade.
//! A `false` on ONE entry withholds THAT entry only; the pairing invariant survives because the
//! projection fills a switched-off result's slot with the `withheld` placeholder, and a withheld
//! assistant block's results keep riding as ownerless entries. The write side fans out nothing
//! (`types/index.ts:7899-7905`).

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::Response;
use futures_util::future::BoxFuture;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use typecrate_harness::contract::{
    HarnessMessage, ProviderConfig, ToolDecl, ToolSummary, TurnOutcome,
};
use typecrate_harness::ports::{
    ToolExecCtx, ToolExecOutcome, ToolPolicy, ToolRuntime, TurnExecutor, TurnInput,
};
use typecrate_harness::turn;

// ---------------------------------------------------------------------------
// The scripted provider (the shape tests/turn.rs runs on)
// ---------------------------------------------------------------------------

/// One scripted provider answer body.
struct Provider {
    answers: Mutex<VecDeque<String>>,
    seen: Mutex<Vec<Value>>,
}

/// Records the request body and replays the next answer (the last one repeats).
async fn handle(State(state): State<Arc<Provider>>, request: axum::Json<Value>) -> Response {
    state
        .seen
        .lock()
        .expect("the request lock is uncontended")
        .push(request.0);

    let body = {
        let mut queue = state
            .answers
            .lock()
            .expect("the answer lock is uncontended");

        if queue.len() > 1 {
            queue.pop_front().expect("a non-empty queue")
        } else {
            queue.front().cloned().unwrap_or_default()
        }
    };

    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "text/event-stream")
        .body(axum::body::Body::from(body))
        .expect("a response made from a script")
}

/// Starts a provider and returns its `baseURL` plus its state.
async fn provider(answers: Vec<String>) -> (String, Arc<Provider>) {
    let state = Arc::new(Provider {
        answers: Mutex::new(VecDeque::from(answers)),
        seen: Mutex::new(Vec::new()),
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("an ephemeral port is available");
    let address = listener.local_addr().expect("a bound address");
    let served = Arc::clone(&state);

    tokio::spawn(async move {
        let app = axum::Router::new()
            .route("/chat/completions", axum::routing::post(handle))
            .with_state(served);

        axum::serve(listener, app)
            .await
            .expect("the scripted listener serves");
    });

    (format!("http://{address}"), state)
}

/// A tool-requesting answer: one call, `finish_reason: tool_calls`.
fn tool_turn(id: &str, name: &str, arguments: &str) -> String {
    let mut body = format!(
        "data: {}\n\n",
        serde_json::to_string(&json!({"choices": [{
            "delta": {"tool_calls": [{
                "index": 0,
                "id": id,
                "type": "function",
                "function": {"name": name, "arguments": arguments},
            }]},
            "finish_reason": "tool_calls",
        }]}))
        .expect("a frame serializes")
    );

    body.push_str("data: [DONE]\n\n");

    body
}

/// A text answer with its usage block, as a provider delivers it.
fn answered(text: &str) -> String {
    let mut body = format!(
        "data: {}\n\n",
        serde_json::to_string(&json!({"choices": [{"delta": {"content": text}}]}))
            .expect("a frame serializes")
    );

    body.push_str(&format!(
        "data: {}\n\n",
        serde_json::to_string(&json!({
            "choices": [{"delta": {}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2}
        }))
        .expect("a frame serializes")
    ));
    body.push_str("data: [DONE]\n\n");

    body
}

// ---------------------------------------------------------------------------
// The bare-executor harness
// ---------------------------------------------------------------------------

/// A tool runtime with no catalogue rows and one successful answer per call.
struct QuietRuntime;

impl ToolRuntime for QuietRuntime {
    fn declarations(&self, _policy: &ToolPolicy) -> Vec<ToolDecl> {
        vec![]
    }

    fn summaries(&self) -> Vec<ToolSummary> {
        vec![]
    }

    fn catalogue_summaries(&self) -> Vec<ToolSummary> {
        vec![]
    }

    fn detail(&self, _name: &str) -> Option<typecrate_harness::contract::ToolDetail> {
        None
    }

    fn execute(&self, _ctx: ToolExecCtx) -> BoxFuture<'static, ToolExecOutcome> {
        Box::pin(async {
            ToolExecOutcome {
                result_ok: None,
                ok: true,
                content: "answered".to_owned(),
                panels: None,
                media: None,
                attachments: Vec::new(),
                error: None,
                duration_ms: 1,
            }
        })
    }
}

/// One finished bare run: the outcome plus the request bodies the provider saw.
struct Finished {
    outcome: TurnOutcome,
    requests: Vec<Value>,
}

/// Runs one turn against a scripted provider with the given seed transcript.
async fn run(prompt: &str, transcript: Vec<HarnessMessage>, answers: Vec<String>) -> Finished {
    let (base, state) = provider(answers).await;
    let signal = CancellationToken::new();

    let input = TurnInput {
        run_options: None,
        remote_callback: None,
        session_id: "session-1".to_owned(),
        turn_id: "turn-1".to_owned(),
        index: 0,
        prompt: prompt.to_owned(),
        append_prompt: true,
        thread_id: "thread-1".to_owned(),
        agent: Default::default(),
        agent_runs: None,
        agent_ledger: None,
        system_instruction: "Answer briefly.".to_owned(),
        transcript,
        tools: vec![],
        provider: ProviderConfig {
            base_url: base,
            api_key: Some("secret-key".to_owned()),
            model: "model-of-the-hour".to_owned(),
            headers: Default::default(),
            sampling: None,
        },
        attachments: vec![],
        signal,
        steering: None,
        cwd: std::env::current_dir().unwrap_or_default(),
        emit: Arc::new(|_event| {}),
        tool_runtime: Arc::new(QuietRuntime),
        action_host: None,
        task_host: None,
        browser_host: None,
        tool_ledger: None,
        tool_discovery: None,
        max_iterations: 4,
        scheduler: typecrate_harness::scheduler::RunBoard::new(),
        plugin_bus: None,
        delegation: None,
        run_seed: None,
    };

    let outcome = turn::AgentExecutor::new().run(input).await;

    Finished {
        outcome,
        requests: state
            .seen
            .lock()
            .expect("the request lock is uncontended")
            .clone(),
    }
}

/// A user entry, unflagged and id-less (the seed shape a legacy row carries).
fn user(content: &str) -> HarnessMessage {
    HarnessMessage::User {
        content: content.to_owned(),
        attachments: vec![],
        included: None,
        message_id: None,
    }
}

/// The wire messages of request `n`.
fn messages_of(finished: &Finished, n: usize) -> Vec<Value> {
    finished.requests[n]["messages"]
        .as_array()
        .cloned()
        .expect("every request carries a messages array")
}

// ---------------------------------------------------------------------------
// The skip filter
// ---------------------------------------------------------------------------

#[tokio::test]
async fn an_included_false_entry_is_omitted_from_the_request_and_kept_in_the_transcript() {
    // The flag the PATCH route and the plugin writes both store: only `false` has a stored
    // form (`types/index.ts:126-139`). The seed carries it on ONE entry; the projection skips
    // that entry and nothing else (`harness.ts:12191-12194`).
    let mut withheld = user("withheld");

    match &mut withheld {
        HarnessMessage::User { included, .. } => *included = Some(false),
        _ => unreachable!(),
    }

    let finished = run("go", vec![user("kept"), withheld], vec![answered("ok")]).await;

    assert_eq!(
        messages_of(&finished, 0),
        vec![
            json!({"role": "system", "content": "Answer briefly."}),
            json!({"role": "user", "content": "kept"}),
            json!({"role": "user", "content": "go"}),
        ],
        "the flagged entry is OUT of the request projection"
    );

    // REQUEST-ONLY: the persisted transcript keeps it, flags and all. The seed is the
    // caller's object (the store's restore backfill mints its ids at claim, `build_input`);
    // the bare posture hands it through untouched, and the prompt mints against it as msg-1.
    assert_eq!(
        finished.outcome.messages,
        vec![
            user("kept"),
            HarnessMessage::User {
                content: "withheld".to_owned(),
                attachments: vec![],
                included: Some(false),
                message_id: None,
            },
            HarnessMessage::User {
                content: "go".to_owned(),
                attachments: vec![],
                included: None,
                message_id: Some("msg-1".to_owned()),
            },
            HarnessMessage::Assistant {
                content: "ok".to_owned(),
                tool_calls: vec![],
                reasoning: None,
                included: None,
                reasoning_included: None,
                message_id: Some("msg-2".to_owned()),
            },
        ],
        "the transcript the store keeps carries every entry, flagged or not"
    );
}

#[tokio::test]
async fn a_reasoning_withheld_assistant_keeps_its_content_and_loses_only_its_thinking() {
    // `withoutWithheldReasoning` (`core/agent.ts:518-526`): the entry still travels, in the
    // same position, with its content untouched; only the `reasoning` key resolves out of the
    // copy, and the flag key goes with it (absence is the transport's echo signal).
    let seed = vec![HarnessMessage::Assistant {
        content: "answer".to_owned(),
        tool_calls: vec![],
        reasoning: Some("because".to_owned()),
        included: None,
        reasoning_included: Some(false),
        message_id: None,
    }];

    let finished = run("go", seed, vec![answered("ok")]).await;

    assert_eq!(
        messages_of(&finished, 0),
        vec![
            json!({"role": "system", "content": "Answer briefly."}),
            json!({"role": "assistant", "content": "answer"}),
            json!({"role": "user", "content": "go"}),
        ],
        "no `reasoning_content` key: the thinking was resolved out of the copy"
    );

    // Canonical state keeps the text AND the flag, so re-enabling restores the byte. The seed
    // entry is the caller's object (its id is the store's restore backfill's business).
    assert_eq!(
        finished.outcome.messages[0],
        HarnessMessage::Assistant {
            content: "answer".to_owned(),
            tool_calls: vec![],
            reasoning: Some("because".to_owned()),
            included: None,
            reasoning_included: Some(false),
            message_id: None,
        },
        "the withheld reasoning survives in canonical state"
    );
}

#[tokio::test]
async fn an_unflagged_assistant_keeps_its_reasoning_on_the_wire() {
    // The default case is byte-identical to the pre-flag wire: thinking rides when nothing
    // withholds it (`transport.rs`'s echo rule reads PRESENCE).
    let seed = vec![HarnessMessage::Assistant {
        content: "answer".to_owned(),
        tool_calls: vec![],
        reasoning: Some("because".to_owned()),
        included: None,
        reasoning_included: None,
        message_id: None,
    }];

    let finished = run("go", seed, vec![answered("ok")]).await;

    assert_eq!(
        messages_of(&finished, 0),
        vec![
            json!({"role": "system", "content": "Answer briefly."}),
            json!({"role": "assistant", "content": "answer", "reasoning_content": "because"}),
            json!({"role": "user", "content": "go"}),
        ]
    );
}

// ---------------------------------------------------------------------------
// The unit cascade: the withheld placeholder and ownerless results
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_withheld_result_routes_its_call_to_the_withheld_placeholder() {
    // THE WITHHELD-RESULT ARM (`harness.ts:12231-12248`): the owner block travels, the result
    // is switched off, so the call's slot carries the `withheld` placeholder - the note word
    // for word - and the real content never rides. The pair stays intact: no half-answered
    // `tool_calls[]`.
    let seed = vec![
        HarnessMessage::Assistant {
            content: String::new(),
            tool_calls: vec![typecrate_harness::contract::HarnessToolCall {
                id: "call-1".to_owned(),
                name: "read".to_owned(),
                arguments: "{}".to_owned(),
            }],
            reasoning: None,
            included: None,
            reasoning_included: None,
            message_id: None,
        },
        HarnessMessage::Tool {
            content: "the secret".to_owned(),
            tool_call_id: "call-1".to_owned(),
            name: "read".to_owned(),
            attachments: vec![],
            outcome: None,
            included: Some(false),
            message_id: None,
        },
    ];

    let finished = run("go", seed, vec![answered("ok")]).await;

    let messages = messages_of(&finished, 0);

    assert_eq!(messages.len(), 4, "system, block, placeholder, prompt");
    assert_eq!(messages[1]["role"], json!("assistant"));
    assert_eq!(messages[2]["role"], json!("tool"));
    assert_eq!(messages[2]["tool_call_id"], json!("call-1"));

    let placeholder: Value =
        serde_json::from_str(messages[2]["content"].as_str().expect("JSON content"))
            .expect("the placeholder content is JSON");

    assert_eq!(
        placeholder,
        json!({
            "status": "withheld",
            "callId": "call-1",
            "name": "read",
            "note": "The result of this tool call is withheld from your context, so its content is not available to you. The call already finished; do not re-run it just because the answer is missing.",
        }),
        "TS's sentence word for word (`harness.ts:12240-12245`)"
    );

    assert!(
        !messages_of(&finished, 0)
            .iter()
            .any(|message| message["content"] == json!("the secret")),
        "the switched-off result's content never rides"
    );

    // Canonical state keeps both entries; the prompt mints against the id-less seed as msg-1
    // and the final answer follows as msg-2.
    assert_eq!(finished.outcome.messages.len(), 4);
    assert!(finished.outcome.messages[1].is_withheld());
    assert_eq!(finished.outcome.messages[2].message_id(), Some("msg-1"));
    assert_eq!(finished.outcome.messages[3].message_id(), Some("msg-2"));
}

#[tokio::test]
async fn a_withheld_assistant_block_keeps_its_results_riding_as_ownerless_entries() {
    // THE R8 CASCADE (`harness.ts:12115-12123` + `types/index.ts:7899-7902`): withholding the
    // assistant entry of a tool-call block withholds THAT request only - the results keep
    // riding, ownerless, exactly what a hand-edited transcript already produced. No placeholder
    // is minted for them (their call never travelled).
    let seed = vec![
        HarnessMessage::Assistant {
            content: String::new(),
            tool_calls: vec![typecrate_harness::contract::HarnessToolCall {
                id: "call-1".to_owned(),
                name: "read".to_owned(),
                arguments: "{}".to_owned(),
            }],
            reasoning: None,
            included: Some(false),
            reasoning_included: None,
            message_id: None,
        },
        HarnessMessage::Tool {
            content: "the answer".to_owned(),
            tool_call_id: "call-1".to_owned(),
            name: "read".to_owned(),
            attachments: vec![],
            outcome: None,
            included: None,
            message_id: None,
        },
    ];

    let finished = run("go", seed, vec![answered("ok")]).await;

    assert_eq!(
        messages_of(&finished, 0),
        vec![
            json!({"role": "system", "content": "Answer briefly."}),
            json!({"role": "tool", "tool_call_id": "call-1", "content": "the answer", "name": "read"}),
            json!({"role": "user", "content": "go"}),
        ],
        "the ownerless result rides; the withheld request does not"
    );
}

#[tokio::test]
async fn the_default_projection_carries_no_flag_and_no_id_key() {
    // `withIncluded` strips `messageId` from every copy and a `true`/absent flag never rides
    // (`core/agent.ts:447-454`): with no flag anywhere the wire is exactly the pre-flag shape.
    let finished = run("go", vec![user("earlier")], vec![answered("ok")]).await;

    assert_eq!(
        messages_of(&finished, 0),
        vec![
            json!({"role": "system", "content": "Answer briefly."}),
            json!({"role": "user", "content": "earlier"}),
            json!({"role": "user", "content": "go"}),
        ]
    );

    for message in messages_of(&finished, 0) {
        assert!(message.get("messageId").is_none());
        assert!(message.get("included").is_none());
        assert!(message.get("reasoningIncluded").is_none());
    }
}

// ---------------------------------------------------------------------------
// The minting
// ---------------------------------------------------------------------------

#[tokio::test]
async fn every_canonical_creation_mints_a_sequential_message_id() {
    // A tool round exercises four creation points: the prompt, the assistant commit, the tool
    // result (`insertToolMessage`), and the final assistant. Each mints against the transcript
    // as it stands BEFORE the append (`core/message-id.ts:148-155`), so the ids run msg-1..4.
    let finished = run(
        "go",
        vec![],
        vec![tool_turn("call-1", "read", "{}"), answered("done")],
    )
    .await;

    let ids: Vec<Option<&str>> = finished
        .outcome
        .messages
        .iter()
        .map(|message| message.message_id())
        .collect();

    assert_eq!(
        ids,
        vec![Some("msg-1"), Some("msg-2"), Some("msg-3"), Some("msg-4")]
    );

    // The request objects stay flag- and id-free on every attempt.
    for request in &finished.requests {
        for message in request["messages"].as_array().expect("messages") {
            assert!(message.get("messageId").is_none());
            assert!(message.get("included").is_none());
            assert!(message.get("reasoningIncluded").is_none());
        }
    }
}

#[test]
fn the_mint_derives_from_the_transcript_it_enters() {
    // `nextMessageIdOf` (`core/message-id.ts:88-105`): one above the highest numeric id,
    // skipping anything present verbatim; an opaque host id is carried and never counted.
    assert_eq!(turn::next_message_id(&[]), "msg-1");
    assert_eq!(turn::next_message_id(&[user("a")]), "msg-1");

    let mut seeded = user("a");

    match &mut seeded {
        HarnessMessage::User { message_id, .. } => *message_id = Some("msg-3".to_owned()),
        _ => unreachable!(),
    }

    assert_eq!(turn::next_message_id(&[seeded.clone()]), "msg-4");
    assert_eq!(turn::next_message_id(&[user("a"), seeded.clone()]), "msg-4");

    // A hand-written opaque id: carried verbatim, ignored by the max scan.
    let mut opaque = user("a");

    match &mut opaque {
        HarnessMessage::User { message_id, .. } => *message_id = Some("host-x".to_owned()),
        _ => unreachable!(),
    }

    assert_eq!(turn::next_message_id(&[opaque]), "msg-1");

    // `assignMessageId` writes the id LAST (`core/message-id.ts:156-160`).
    let assigned = turn::assign_message_id(user("x"), &[]);

    assert_eq!(assigned.message_id(), Some("msg-1"));
    assert_eq!(
        serde_json::to_string(&assigned).expect("serializes"),
        r#"{"role":"user","content":"x","messageId":"msg-1"}"#
    );
}

#[test]
fn the_backfill_mints_only_the_missing_ids_and_carries_the_rest() {
    // `createMessageIdAllocator` (`core/message-id.ts:113-146`), the snapshot reader's walk
    // (`core/snapshot.ts:300-332`): an entry that carries one keeps it (and moves the
    // ceiling); an entry without one gets the next free id in walk order.
    let mut carried = user("middle");

    match &mut carried {
        HarnessMessage::User { message_id, .. } => *message_id = Some("msg-7".to_owned()),
        _ => unreachable!(),
    }

    let backfilled = turn::backfill_message_ids(vec![user("first"), carried, user("last")]);

    assert_eq!(
        backfilled
            .iter()
            .map(|message| message.message_id())
            .collect::<Vec<_>>(),
        vec![Some("msg-8"), Some("msg-7"), Some("msg-9")],
        "the walk starts above the highest PRESENT id (msg-7), so the first mint is msg-8"
    );

    // Idempotent: a second walk changes nothing (`restore -> snapshot` hands back the same
    // document, `core/message-id.ts:107-112`).
    let again = turn::backfill_message_ids(backfilled.clone());

    assert_eq!(again, backfilled);
}
