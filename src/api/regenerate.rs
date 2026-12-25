//! `POST {root}/sessions/{session_id}/threads/{thread_id}/regenerate` (T27, TS W1) - the one REST
//! route that streams.
//!
//! TypeScript origin: `src/server/api.ts` `postThreadRegenerate` (`:5671-5976`) plus the pure
//! helpers of `src/server/regenerate.ts` - `projectRegeneratePrefix`, `regenerateReplacementOf`
//! and `regenerateErrorOf` - all ported below (the sample routes of `api/sample.rs` share the
//! projection through [`project_regenerate_prefix`]).
//!
//! WHAT THIS ROUTE IS, EXACTLY (the TS header, `api.ts:5630-5670`):
//!   - a coordinator-side PREVIEW generation: a HISTORY-FREE sibling brain of the conversation's
//!     registered agent, the body's model override when one is named, and `turn({ transcript:
//!     prefix, tools: [], signal })` - the transcript REPLACES the request's message list for this
//!     request only, so "only the prefix is model context" is enforced without touching the source
//!     conversation (`store/turns.rs` `preview_turn_input` is the crate's carrier of that seam);
//!   - not a recorded turn: no `SessionTurn`, no display ops, no journal, no tool loop. The one
//!     visible effect is the transcript entry swap;
//!   - replace-only: no version history and no delete. An empty answer is an error, never a
//!     removal of the row.
//!
//! VALIDATION HAPPENS BEFORE THE STREAM OPENS, so those refusals are ordinary JSON errors with a
//! status (400 malformed body / unknown field / blank `message_id` / blank `model`; 404 unknown
//! session, thread or `message_id`; 409 a running thread; 422 an unreadable transcript, a target
//! that is not an assistant entry, or a target with tool calls). Everything after that is a FRAME,
//! because the status line is already sent: a retry emits `reset`, a provider failure emits
//! `error`, a concurrent transcript edit emits `error` with `code: 'transcript-conflict'`, and a
//! consumer disconnect aborts the turn before the write.
//!
//! STATED DIVERGENCES (each where it lives):
//!   * the worker-lane 409 (`store.workerExecution`) has no carrier here - this build REFUSES a
//!     worker deployment at boot (`runtime::validate_supported_execution`), so the guard could
//!     never fire;
//!   * the preview shaper is the store's LIVE chat-preload policy, invoked once before
//!     `preview_turn_input`; a `Stop` becomes the terminal `preload-unavailable` frame;
//!   * the transcript guard is TWO counters, not three: the hub `transcript` counter (TS's
//!     `expectedRevision`) and the record's `transcriptRevision` (this port's carrier of the
//!     in-memory GENERATION). TS's third guard - the canonical digest - catches writes that bypass
//!     the store; every writer here rides the store seam (`store/turns.rs`
//!     `replace_thread_transcript_entry` states this).

use std::sync::Arc;

use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use crate::api::{Ctx, SseStream};
use crate::contract::{self, HarnessAssistantMessage, HarnessEvent, HarnessMessage};
use crate::core_pruning::is_context_overflow_error;
use crate::error::ApiError;

use super::sessions::{require_session, require_thread, session_of};

/// The two request-only tool placeholders the harness projector owns (`harness.ts`
/// `projectTranscript`, copied byte for byte by `server/regenerate.ts`).
const WITHHELD_TOOL_NOTE: &str = "The result of this tool call is withheld from your context, so its content is not available to you. The call already finished; do not re-run it just because the answer is missing.";
const PENDING_TOOL_NOTE: &str = "This tool call has not produced a result yet.";

// ---------------------------------------------------------------------------
// The pure half (server/regenerate.ts)
// ---------------------------------------------------------------------------

/// One request-only tool response standing in for a result the transcript withholds.
fn withheld_tool_placeholder(call: &contract::HarnessToolCall) -> HarnessMessage {
    HarnessMessage::Tool {
        content: json!({
            "status": "withheld",
            "callId": call.id,
            "name": call.name,
            "note": WITHHELD_TOOL_NOTE,
        })
        .to_string(),
        tool_call_id: call.id.clone(),
        name: call.name.clone(),
        attachments: Vec::new(),
        outcome: None,
        included: None,
        message_id: None,
    }
}

/// One request-only tool response standing in for a call that has no committed result.
fn pending_tool_placeholder(call: &contract::HarnessToolCall) -> HarnessMessage {
    HarnessMessage::Tool {
        content: json!({
            "status": "pending",
            "callId": call.id,
            "name": call.name,
            "note": PENDING_TOOL_NOTE,
        })
        .to_string(),
        tool_call_id: call.id.clone(),
        name: call.name.clone(),
        attachments: Vec::new(),
        outcome: None,
        included: None,
        message_id: None,
    }
}

/// The provider shape of one INCLUDED tool entry: `outcome` is a server-side classification the
/// provider never reads, and the canonical address/flag fields never travel (`toolWireEntry`,
/// `regenerate.ts:81-93`).
fn tool_wire_entry(message: &HarnessMessage) -> HarnessMessage {
    match message {
        HarnessMessage::Tool {
            content,
            tool_call_id,
            name,
            attachments,
            ..
        } => HarnessMessage::Tool {
            content: content.clone(),
            tool_call_id: tool_call_id.clone(),
            name: name.clone(),
            attachments: attachments.clone(),
            outcome: None,
            included: None,
            message_id: None,
        },
        _ => message.clone(),
    }
}

/// `projectRegeneratePrefix` (`regenerate.ts:129-238`): the provider-facing projection of the
/// transcript prefix (or, for the sample routes, the COMPLETE history - the rules are not
/// target-specific).
///
///   - an entry flagged `included === false` is withheld entirely (nothing cascades);
///   - `included`, `messageId` and `reasoningIncluded` never travel to a provider;
///   - an assistant entry with `reasoningIncluded === false` still travels, without the text;
///   - a tool entry carries only its wire fields plus recorded media; `outcome` is dropped;
///   - user attachments are kept verbatim;
///   - TOOL PAIRING is preserved request-only: every emitted call is answered exactly once - its
///     real INCLUDED result when the prefix holds one AFTER the call, the `withheld` placeholder
///     when the result exists but is `included: false`, else its `pending` placeholder; an included
///     result with no answering call keeps its own position (the ownerless-result rule).
///
/// The input is never mutated and every emitted entry is detached.
#[must_use]
pub fn project_regenerate_prefix(prefix: &[HarnessMessage]) -> Vec<HarnessMessage> {
    use std::collections::{HashMap, HashSet};

    let projected: Vec<HarnessMessage> = Vec::with_capacity(prefix.len());

    // One pass classifies every tool result by its answering call id: an excluded result means
    // "the call finished and its answer is withheld"; an included result is remembered by position
    // so an assistant entry can emit it directly after its call. A result BEFORE its call is not
    // paired (the harness projects forward history).
    let mut withheld_call_ids: HashSet<String> = HashSet::new();
    let mut result_index_by_call_id: HashMap<String, usize> = HashMap::new();

    for (index, message) in prefix.iter().enumerate() {
        let HarnessMessage::Tool {
            tool_call_id,
            included,
            ..
        } = message
        else {
            continue;
        };

        if included.as_ref() == Some(&false) {
            withheld_call_ids.insert(tool_call_id.clone());
            continue;
        }

        // FIRST included result wins; a duplicate answer to one call is already transcript-invalid.
        result_index_by_call_id
            .entry(tool_call_id.clone())
            .or_insert(index);
    }

    // Included tool entries already emitted beside their answering assistant call.
    let mut consumed_results: HashSet<usize> = HashSet::new();
    let mut out = projected;

    for (index, message) in prefix.iter().enumerate() {
        // The per-entry inclusion verdict is the only exclusion rule; nothing cascades.
        if message.is_withheld() {
            continue;
        }

        match message {
            HarnessMessage::Assistant {
                content,
                tool_calls,
                reasoning,
                reasoning_included,
                ..
            } => {
                out.push(HarnessMessage::Assistant {
                    content: content.clone(),
                    // Present ONLY when the turn requested tools; an empty array was never stored.
                    tool_calls: tool_calls.clone(),
                    // A withheld-thinking entry still travels, just without the text.
                    reasoning: match reasoning {
                        Some(text) if reasoning_included.as_ref() != Some(&false) => {
                            Some(text.clone())
                        }
                        _ => None,
                    },
                    included: None,
                    reasoning_included: None,
                    message_id: None,
                });

                // Answer every emitted call exactly once, in call order. `tools: []` means this
                // operation never RUNS one; the entries below are context-only.
                if !tool_calls.is_empty() {
                    for call in tool_calls.iter() {
                        let found = result_index_by_call_id
                            .get(&call.id)
                            .copied()
                            .filter(|found| *found > index);

                        if let Some(found) = found {
                            consumed_results.insert(found);
                            out.push(tool_wire_entry(&prefix[found]));
                            continue;
                        }

                        out.push(if withheld_call_ids.contains(&call.id) {
                            withheld_tool_placeholder(call)
                        } else {
                            pending_tool_placeholder(call)
                        });
                    }
                }
            }

            HarnessMessage::Tool { .. } => {
                // A result already emitted beside its answering assistant call is not emitted
                // again; an included result with no answering call keeps its own position.
                if consumed_results.contains(&index) {
                    continue;
                }

                out.push(tool_wire_entry(message));
            }

            HarnessMessage::User {
                content,
                attachments,
                ..
            } => out.push(HarnessMessage::User {
                content: content.clone(),
                attachments: attachments.clone(),
                included: None,
                message_id: None,
            }),

            // `system` is the only remaining variant: role + content, nothing canonical.
            HarnessMessage::System { content, .. } => out.push(HarnessMessage::System {
                content: content.clone(),
                included: None,
                message_id: None,
            }),
        }
    }

    out
}

/// `regenerateReplacementOf` (`regenerate.ts:248-266`): the single transcript entry a successful
/// generation writes back. Identity is the target's - `messageId`, `included: false` and
/// `reasoningIncluded: false` are copied, never re-minted - and `toolCalls` are deliberately
/// absent because the route refuses a target that had any. Reasoning is stored only when the model
/// produced text (an empty thinking block is omitted, never stored as `""`).
#[must_use]
pub fn regenerate_replacement_of(
    target: &HarnessMessage,
    answer: &HarnessAssistantMessage,
) -> HarnessMessage {
    let (included, reasoning_included, message_id) = match target {
        HarnessMessage::Assistant {
            included,
            reasoning_included,
            message_id,
            ..
        } => (
            // The flags are `Copy`; only the address needs the clone.
            *included,
            *reasoning_included,
            message_id.clone(),
        ),
        _ => (None, None, None),
    };

    HarnessMessage::Assistant {
        content: answer.content.clone(),
        reasoning: (!answer.reasoning.is_empty()).then(|| answer.reasoning.clone()),
        tool_calls: Vec::new(),
        // The storage rule is "only `false` is stored": copying the target's exact `false`
        // preserves the two independent exclusion axes without inventing a `true` key.
        included: (included == Some(false)).then_some(false),
        reasoning_included: (reasoning_included == Some(false)).then_some(false),
        message_id,
    }
}

/// `regenerateErrorOf` (`regenerate.ts:296-313`): the total mapper from a failure to the terminal
/// `error` payload. THIS PORT'S CARRIER: the engine's failures are MESSAGE-ONLY here
/// (`HarnessErrorInfo` has no code channel and the transport emits no attempt-diagnostics codes),
/// so the machine class is derived the way `core_pruning` already derives it: the context-length
/// refusal keeps `context-overflow`, the provider-family codes (`provider-timeout` /
/// `-connection` / `-rejected` / `-aborted` / `-transit`) have no carrier and stay CODELESS - the
/// original sentence still explains the cause - and `fallback_code` (the route's own class for a
/// store refusal: `transcript-conflict`, `thread-running`, `transcript-unsupported`,
/// `unknown-thread`) rides when the caller has one.
#[must_use]
pub fn regenerate_error_of(
    message: &str,
    fallback_code: Option<&str>,
) -> contract::StreamErrorPayload {
    if is_context_overflow_error(message) {
        return contract::StreamErrorPayload {
            message: message.to_owned(),
            code: Some("context-overflow".to_owned()),
        };
    }

    contract::StreamErrorPayload {
        message: message.to_owned(),
        code: fallback_code.map(str::to_owned),
    }
}

// ---------------------------------------------------------------------------
// The route
// ---------------------------------------------------------------------------

/// `POST {root}/sessions/{session_id}/threads/{thread_id}/regenerate` (`api.ts:5671-5976`).
///
/// The validation leg is the handler's (`Result<SseStream, ApiError>` - a refusal before the
/// stream opens is the ordinary JSON envelope); the generation leg runs in a spawned task that
/// owns the frame channel and the abort token.
pub async fn post_thread_regenerate(ctx: &mut Ctx) -> Result<SseStream, ApiError> {
    let session_id = session_of(ctx);
    let thread_id = ctx.param("thread_id").to_owned();

    require_session(ctx, &session_id)?;

    let body = ctx.body_object().await?;

    crate::api::require_body_fields(&body, &["message_id", "model"])?;

    // `message_id`: a non-empty STRING (`api.ts:5678-5680`). The blank test is the TRIMMED value;
    // the lookup itself uses the value as given.
    let message_id = match body.get("message_id") {
        Some(Value::String(value)) if !value.trim().is_empty() => value.clone(),
        _ => {
            return Err(ApiError::bad_request(
                "A regenerate request requires a non-empty \"message_id\" string.",
            ));
        }
    };

    // `model`: the optional one-shot override, non-blank when present (`api.ts:5682-5684`).
    let model = match body.get("model") {
        None | Some(Value::Null) => None,
        Some(Value::String(value)) if !value.trim().is_empty() => Some(value.trim().to_owned()),
        Some(_) => {
            return Err(ApiError::bad_request(
                "\"model\" must be a non-empty string when present.",
            ));
        }
    };

    require_thread(ctx, &session_id, &thread_id)?;

    // THE VALIDATION LEG, one guard region: the unreadable transcript, the running gate, the
    // target's identity and shape, the registered brain, the prefix snapshot and the guard pair -
    // everything TS collects before it returns `{ kind: 'stream' }`.
    let prepared = {
        let store = ctx.runtime.store.as_ref();
        let inner = store.lock();
        let state = inner
            .session(&session_id)
            .ok_or_else(|| store.unknown_session(&session_id))?;

        // An UNREADABLE conversation has no live transcript to address (`api.ts:5688-5702`).
        if state.invalid_threads.contains_key(&thread_id) {
            return Err(ApiError::new(
                422,
                format!(
                    "Thread \"{thread_id}\" has an unreadable transcript; repair it before \
                     regenerating a message."
                ),
            ));
        }

        let Some(thread) = state.thread(&thread_id).cloned() else {
            // `requireThread` admitted this id through the invalid map only; there is no live
            // transcript to address (`api.ts:5690-5695`).
            return Err(ApiError::new(
                422,
                format!(
                    "Thread \"{thread_id}\" has an unreadable transcript; repair it before \
                     regenerating a message."
                ),
            ));
        };

        // The live-work gate the whole-document PUT applies: a queued run is allowed (the write
        // lands before it starts), a RUNNING one owns the transcript (`api.ts:5714-5719`).
        if thread.status == "running"
            || state
                .lanes
                .get(&thread_id)
                .and_then(|lane| lane.active_turn.as_ref())
                .is_some()
        {
            return Err(ApiError::conflict(format!(
                "Thread \"{thread_id}\" is running; stop it before regenerating a message."
            )));
        }

        // The target is resolved against the LIVE transcript: an assistant entry with no tool
        // calls, no fallback to "the last assistant" and no index (`api.ts:5721-5745`).
        let messages = thread.messages.clone();
        let target_index = messages
            .iter()
            .position(|entry| entry.message_id().is_some_and(|id| id == message_id))
            .ok_or_else(|| crate::api::missing_in("message", &message_id, &session_id))?;

        match &messages[target_index] {
            HarnessMessage::Assistant { tool_calls, .. } if tool_calls.is_empty() => {}
            HarnessMessage::Assistant { .. } => {
                return Err(ApiError::new(
                    422,
                    format!(
                        "Message \"{message_id}\" has tool calls; regenerating it alone would break \
                         tool pairing."
                    ),
                ));
            }
            _ => {
                return Err(ApiError::new(
                    422,
                    format!(
                        "Message \"{message_id}\" is not an assistant message; only an assistant \
                         entry can be regenerated."
                    ),
                ));
            }
        }

        // The conversation's brain must be a registered member (`api.ts:5747-5754`).
        let agent = thread.agent.clone();

        if !state.roster().contains(&agent) {
            return Err(ApiError::new(
                422,
                format!(
                    "Thread \"{thread_id}\" names agent \"{agent}\", which is not registered in \
                     this session."
                ),
            ));
        }

        // THE PREFIX SNAPSHOT + THE GUARD PAIR (`api.ts:5756-5767`): captured now, re-compared
        // synchronously immediately before the commit.
        let prefix = project_regenerate_prefix(&messages[..target_index]);
        let expected_hub_revision = store.transcript_revision_of(&session_id, &thread_id);
        let expected_record_revision = store.stored_transcript_revision_of(state, &thread_id);

        (
            agent,
            prefix,
            expected_hub_revision,
            expected_record_revision,
            messages,
            target_index,
        )
    };

    let (
        agent,
        prefix,
        expected_hub_revision,
        expected_record_revision,
        prefix_source,
        target_index,
    ) = prepared;

    // THE TARGET ENTRY, re-read from the same snapshot the guards approved (the replacement
    // copies its identity from THIS value).
    let target = prefix_source[target_index].clone();

    let (frames_tx, frames_rx) = tokio::sync::mpsc::unbounded_channel();
    let cancel = CancellationToken::new();

    // THE GENERATION LEG. TS runs it from `start(emit, signal)` AFTER the status line; the spawn
    // owns every frame from here, and the token is the consumer-gone abort (the SSE body's Drop).
    let store = ctx.runtime.store.clone();
    let executor = ctx.runtime.executor.clone();
    let task_cancel = cancel.clone();

    tokio::spawn(async move {
        // The done payload is the FINAL attempt's complete answer; the deltas are only for live
        // painting (`api.ts:5874-5879`). The emit closure is `Fn`, so the capture is a mutex.
        let done: Arc<std::sync::Mutex<Option<HarnessAssistantMessage>>> =
            Arc::new(std::sync::Mutex::new(None));

        let emit = {
            let frames_tx = frames_tx.clone();
            let done = Arc::clone(&done);

            Arc::new(move |event: HarnessEvent| {
                // The frame union's legs (`api.ts:5858-5884`): text is a delta, a retry is a
                // reset, the done payload is captured for the write; reasoning deltas and usage
                // have no frame in this union and are ignored deliberately.
                let frame = match &event {
                    HarnessEvent::Text { delta, .. } => {
                        Some(contract::RegenerateStreamFrame::Delta {
                            delta: delta.clone(),
                        })
                    }
                    HarnessEvent::Retry { .. } => Some(contract::RegenerateStreamFrame::Reset),
                    HarnessEvent::Done { message, .. } => {
                        if let Ok(mut slot) = done.lock() {
                            *slot = Some(message.clone());
                        }

                        None
                    }
                    _ => None,
                };

                if let Some(frame) = frame {
                    let _ = frames_tx.send(serde_json::to_value(frame).unwrap_or(Value::Null));
                }
            }) as Arc<dyn Fn(HarnessEvent) + Send + Sync>
        };

        // Re-check the live gate first: the thread can have started between the handler's check
        // and this call (`api.ts:5773-5791`).
        {
            let inner = store.lock();

            if let Some(state) = inner.session(&session_id) {
                let live = state.thread(&thread_id);

                let refusal = match live {
                    None => Some(contract::StreamErrorPayload {
                        message: format!("Unknown thread \"{thread_id}\"."),
                        code: Some("unknown-thread".to_owned()),
                    }),
                    Some(thread)
                        if thread.status == "running"
                            || state
                                .lanes
                                .get(&thread_id)
                                .and_then(|lane| lane.active_turn.as_ref())
                                .is_some() =>
                    {
                        Some(contract::StreamErrorPayload {
                            message: format!(
                                "Thread \"{thread_id}\" is running; stop it before regenerating a \
                                 message."
                            ),
                            code: Some("thread-running".to_owned()),
                        })
                    }
                    _ => None,
                };

                if let Some(error) = refusal {
                    let _ = frames_tx.send(
                        serde_json::to_value(contract::RegenerateStreamFrame::Error { error })
                            .unwrap_or(Value::Null),
                    );

                    return;
                }
            }
        }

        if task_cancel.is_cancelled() {
            return;
        }

        // THE PREVIEW SHAPER runs once, before the history-free preview input is built. A stop is
        // a terminal SSE refusal (the headers are already out) and never reaches the provider.
        let prefix = match crate::store::Store::shape_preview_transcript_for_agent(
            &store,
            &session_id,
            &agent,
            &prefix,
        ) {
            crate::plugin::ChatPreloadPreviewResult::Transcript(prefix) => prefix,
            crate::plugin::ChatPreloadPreviewResult::Stop(reason) => {
                if !task_cancel.is_cancelled() {
                    let _ = frames_tx.send(
                        serde_json::to_value(contract::RegenerateStreamFrame::Error {
                            error: contract::StreamErrorPayload {
                                message: reason,
                                code: Some("preload-unavailable".to_owned()),
                            },
                        })
                        .unwrap_or(Value::Null),
                    );
                }

                return;
            }
        };

        let input = {
            let inner = store.lock();

            store.preview_turn_input(
                &inner,
                &session_id,
                &agent,
                prefix,
                model.as_deref(),
                emit,
                task_cancel.clone(),
            )
        };

        // A panic inside the executor becomes a failed run in the pump; here the task simply dies
        // and the frame channel closes - the consumer sees the stream end (the same terminal shape
        // a disconnect produces).
        let _outcome = executor.run(input).await;

        if task_cancel.is_cancelled() {
            return;
        }

        let done = done.lock().map(|slot| slot.clone()).unwrap_or(None);

        let Some(done) = done else {
            let _ = frames_tx.send(
                serde_json::to_value(contract::RegenerateStreamFrame::Error {
                    error: contract::StreamErrorPayload {
                        message: "The model completed without producing an answer.".to_owned(),
                        code: Some("generation-failed".to_owned()),
                    },
                })
                .unwrap_or(Value::Null),
            );

            return;
        };

        // An empty answer is an ERROR, never a delete (`api.ts:5905-5917`).
        if done.content.trim().is_empty() {
            let _ = frames_tx.send(
                serde_json::to_value(contract::RegenerateStreamFrame::Error {
                    error: contract::StreamErrorPayload {
                        message:
                            "The model returned an empty answer; the transcript was not changed."
                                .to_owned(),
                        code: Some("empty-answer".to_owned()),
                    },
                })
                .unwrap_or(Value::Null),
            );

            return;
        }

        let replacement = regenerate_replacement_of(&target, &done);

        // ONE durable write, guarded by the pair captured before the model call (`api.ts:5919-5952`).
        let committed = {
            let mut inner = store.lock();

            match store.replace_thread_transcript_entry(
                &mut inner,
                &session_id,
                &thread_id,
                &message_id,
                &replacement,
                expected_hub_revision,
                expected_record_revision,
            ) {
                Ok((revision, _outcome)) => Some(revision),
                Err(refusal) => {
                    let _ = frames_tx.send(
                        serde_json::to_value(contract::RegenerateStreamFrame::Error {
                            error: regenerate_error_of(&refusal.message, refusal.code.as_deref()),
                        })
                        .unwrap_or(Value::Null),
                    );

                    None
                }
            }
        };

        let Some(revision) = committed else {
            return;
        };

        let _ = frames_tx.send(
            serde_json::to_value(contract::RegenerateStreamFrame::Done {
                revision,
                message: super::sample::sample_answer_of(&done),
            })
            .unwrap_or(Value::Null),
        );
    });

    Ok(SseStream {
        frames: frames_rx,
        cancel,
    })
}
