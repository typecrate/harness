//! `POST {root}/sessions/{session_id}/sample` and `POST .../sample/stream` (T27, TS R4) - the two
//! no-write sample routes.
//!
//! TypeScript origin: `src/server/api.ts` `prepareSessionSample` (`:6033-6120`), `postSessionSample`
//! (`:6124-6165`) and `postSessionSampleStream` (`:6173-6262`), plus the pure helpers of
//! `src/server/sample.ts` - `sampleMessagesOf`, `sampleTranscriptOf`, `sampleAnswerOf` and
//! `sampleFailureOf` - all ported below. The transcript projection is
//! [`crate::api::regenerate::project_regenerate_prefix`], the SAME read the regenerate route uses
//! (`sample.ts` "the shared projection rules").
//!
//! WHAT THESE ROUTES ANSWER: "if this conversation had these extra entries appended, what would
//! the assistant say next?" The request-only transcript is the addressed conversation's COMPLETE
//! committed history projected by the regenerate preview rules, plus the caller's `messages`
//! appended VERBATIM. The preview brain is a history-free sibling of the conversation's own agent
//! (`store/turns.rs` `preview_turn_input`, the seam `postThreadRegenerate` uses) and the host's
//! preview shaper is applied once through the store's LIVE preload policy before the brain runs.
//!
//! THE ONE PROMISE THESE ROUTES MAKE: nothing is written. There is deliberately no turn record,
//! transcript write, display op, journal row, attachment, or revision bump; the appended entries
//! and the generated answer live only inside this request. That is also why NO live-work /
//! worker-lane refusal applies: a running conversation is merely a snapshot of committed messages.
//!
//! THE ONLY DIFFERENCE IS DELIVERY. The JSON arm answers one document and reports every failure as
//! an error envelope (`sampleFailureOf` owns the status family). The stream arm opens SSE only
//! AFTER the same pre-generation assembly succeeded; after the headers are out a retry emits
//! `reset`, a provider failure emits `error`, an empty answer emits `error` with
//! `code: 'empty-answer'` (never a `done` with empty content), and a consumer disconnect aborts the
//! turn silently (the SSE body's Drop cancels the run's token). No frame carries a revision because
//! nothing was written to repaint.
//!
//! STATED DIVERGENCES (each where it lives):
//!   * the preview shaper is the same LIVE chat-preload policy as regenerate, invoked once in the
//!     shared preparation leg; `{ stop }` is the pre-stream HTTP 422 refusal;
//!   * `sampleFailureOf`'s provider-family 502 branch has no code carrier (`HarnessErrorInfo` is
//!     message-only and the transport emits no attempt-diagnostics codes): the context-length
//!     refusal keeps 422 via `core_pruning::is_context_overflow_error`, and every other failure is
//!     the unclassified 500 - [`sample_failure_of`] states it.

use std::sync::{Arc, Mutex};

use serde_json::Value;
use tokio_util::sync::CancellationToken;

use crate::api::{ApiResult, Ctx, SseStream};
use crate::contract::{self, HarnessAssistantMessage, HarnessEvent, HarnessMessage};
use crate::core_pruning::is_context_overflow_error;
use crate::error::ApiError;

use super::regenerate::{project_regenerate_prefix, regenerate_error_of};
use super::sessions::{require_session, require_thread, session_of};

// ---------------------------------------------------------------------------
// The pure half (server/sample.ts)
// ---------------------------------------------------------------------------

/// `sampleMessagesOf` (`sample.ts:49-84`): the closed `messages` array of a `SampleThreadRequest`.
/// Required and an array - an EMPTY array is legal ("continue the history"); every entry is an
/// OBJECT with EXACTLY `role` and `content` (unknown keys are refused, the field path names the
/// index); `role` is `user` or `assistant` only; `content` is any string, including a blank one,
/// copied VERBATIM.
///
/// # Errors
///
/// [`ApiError::bad_request`] with the reference's sentence for every malformed shape.
pub fn sample_messages_of(value: &Value) -> Result<Vec<contract::SampleThreadMessage>, ApiError> {
    let Some(entries) = value.as_array() else {
        return Err(ApiError::bad_request(
            "A sample request requires a \"messages\" array.",
        ));
    };

    let mut out = Vec::with_capacity(entries.len());

    for (index, entry) in entries.iter().enumerate() {
        // A non-object entry - including an array and `null` - is the object sentence.
        let Some(record) = entry.as_object() else {
            return Err(ApiError::bad_request(format!(
                "\"messages[{index}]\" must be an object with \"role\" and \"content\"."
            )));
        };

        // Per-entry closed object, in the entry's OWN key order (serde_json's `preserve_order` is
        // the client's insertion order), repeating the allowed set.
        for key in record.keys() {
            if key != "role" && key != "content" {
                return Err(ApiError::bad_request(format!(
                    "Unknown field \"{key}\" in \"messages[{index}]\". Allowed fields: role, content."
                )));
            }
        }

        let role = match record.get("role").and_then(Value::as_str) {
            Some("user") => contract::SampleThreadMessageRole::User,
            Some("assistant") => contract::SampleThreadMessageRole::Assistant,
            _ => {
                return Err(ApiError::bad_request(format!(
                    "\"messages[{index}].role\" must be \"user\" or \"assistant\"."
                )));
            }
        };

        let Some(content) = record.get("content").and_then(Value::as_str) else {
            return Err(ApiError::bad_request(format!(
                "\"messages[{index}].content\" must be a string."
            )));
        };

        out.push(contract::SampleThreadMessage {
            role,
            content: content.to_owned(),
        });
    }

    Ok(out)
}

/// `sampleTranscriptOf` (`sample.ts:104-110`): the projected committed history, then the caller's
/// entries in order. Nothing is trimmed, merged, reordered or dropped; the result is detached.
#[must_use]
pub fn sample_transcript_of(
    history: &[HarnessMessage],
    messages: &[contract::SampleThreadMessage],
) -> Vec<HarnessMessage> {
    let mut out = project_regenerate_prefix(history);

    out.extend(messages.iter().map(|message| match message.role {
        contract::SampleThreadMessageRole::User => HarnessMessage::User {
            content: message.content.clone(),
            attachments: Vec::new(),
            included: None,
            message_id: None,
        },
        contract::SampleThreadMessageRole::Assistant => HarnessMessage::Assistant {
            content: message.content.clone(),
            tool_calls: Vec::new(),
            reasoning: None,
            included: None,
            reasoning_included: None,
            message_id: None,
        },
    }));

    out
}

/// `sampleAnswerOf` (`sample.ts:127-135`): the completed preview answer projected into the
/// response's `message` object - the regenerate `done.message` shape (reasoning only when produced,
/// the model ALWAYS, usage only when reported). Shared with the regenerate route's `done` frame.
#[must_use]
pub fn sample_answer_of(answer: &HarnessAssistantMessage) -> contract::SampleThreadAnswer {
    contract::SampleThreadAnswer {
        content: answer.content.clone(),
        reasoning: (!answer.reasoning.is_empty()).then(|| answer.reasoning.clone()),
        model: answer.model.clone(),
        usage: answer.usage.clone(),
    }
}

/// `sampleFailureOf` (`sample.ts:161-176`): the thrown preview-generation failure mapped to the
/// status and message of the JSON error envelope. THIS PORT'S CARRIER: the engine's failures are
/// message-only here, so the provider-family code set (`provider-timeout` / `-connection` /
/// `-rejected` / `-aborted` / `-transit`) has no producer and its 502 branch stays unreachable;
/// the context-length refusal keeps 422 (the caller's remedy is a shorter request), and every
/// other failure is the UNCLASSIFIED server failure - 500, never a retryable conflict.
#[must_use]
pub fn sample_failure_of(message: &str) -> (u16, String) {
    if is_context_overflow_error(message) {
        return (422, message.to_owned());
    }

    (500, message.to_owned())
}

// ---------------------------------------------------------------------------
// The shared pre-generation assembly (api.ts `prepareSessionSample`)
// ---------------------------------------------------------------------------

/// What [`prepare_session_sample`] hands a route: the validated addresses, the shaper-approved
/// request transcript, and the preview brain's model (the override lives on the brain only).
struct PreparedSessionSample {
    thread_id: String,
    agent: String,
    transcript: Vec<HarnessMessage>,
    model: Option<String>,
}

/// Everything both sample routes do BEFORE the first provider request: body validation,
/// source-state refusals, the request-only transcript, and the preview brain's configuration.
///
/// A refusal here is an ordinary JSON error envelope on BOTH routes (400/404/422): the stream arm
/// calls this before it returns `{kind:'stream'}`, so the headers have not been sent yet.
async fn prepare_session_sample(
    ctx: &mut Ctx,
) -> Result<(String, PreparedSessionSample), ApiError> {
    let session_id = session_of(ctx);

    require_session(ctx, &session_id)?;

    let body = ctx.body_object().await?;

    crate::api::require_body_fields(&body, &["thread_id", "messages", "model"])?;

    // `thread_id`: a non-empty STRING, trimmed once for the blank test and used AS GIVEN for the
    // lookup (`api.ts:6036-6038`, `:6051`).
    let thread_id = match body.get("thread_id") {
        Some(Value::String(value)) if !value.trim().is_empty() => value.clone(),
        _ => {
            return Err(ApiError::bad_request(
                "A sample request requires a non-empty \"thread_id\" string.",
            ));
        }
    };

    // The same optional one-shot model override regenerate accepts (`api.ts:6040-6045`).
    let model = match body.get("model") {
        None | Some(Value::Null) => None,
        Some(Value::String(value)) if !value.trim().is_empty() => Some(value.trim().to_owned()),
        Some(_) => {
            return Err(ApiError::bad_request(
                "\"model\" must be a non-empty string when present.",
            ));
        }
    };

    // THE NESTED ARRAY IS VALIDATED BEFORE THE CONVERSATION IS RESOLVED, matching the regenerate
    // route's body-first order (`api.ts:6047-6050`).
    let appended = sample_messages_of(body.get("messages").unwrap_or(&Value::Null))?;

    require_thread(ctx, &session_id, &thread_id)?;

    // THE VALIDATION LEG's second half: the unreadable transcript and the registered brain, then
    // the transcript snapshot (`api.ts:6055-6079`). No revision guard follows - there is no write
    // to protect.
    let mut prepared = {
        let store = ctx.runtime.store.as_ref();
        let inner = store.lock();
        let state = inner
            .session(&session_id)
            .ok_or_else(|| store.unknown_session(&session_id))?;

        if state.invalid_threads.contains_key(&thread_id) || state.thread(&thread_id).is_none() {
            return Err(ApiError::new(
                422,
                format!(
                    "Thread \"{thread_id}\" has an unreadable transcript; repair it before sampling \
                     a reply."
                ),
            ));
        }

        let thread = state.thread(&thread_id).cloned().expect("just checked");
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

        let transcript = sample_transcript_of(&thread.messages, &appended);

        PreparedSessionSample {
            thread_id,
            agent,
            transcript,
            model,
        }
    };

    // Both sample arms share this ONE shaping chance, before the brain/provider request and before
    // the stream arm opens SSE. The source read is request-only; a stop is an ordinary HTTP 422.
    let unshaped = std::mem::take(&mut prepared.transcript);

    prepared.transcript = match crate::store::Store::shape_preview_transcript_for_agent(
        &ctx.runtime.store,
        &session_id,
        &prepared.agent,
        &unshaped,
    ) {
        crate::plugin::ChatPreloadPreviewResult::Transcript(transcript) => transcript,
        crate::plugin::ChatPreloadPreviewResult::Stop(reason) => {
            return Err(ApiError::new(422, reason));
        }
    };

    Ok((session_id, prepared))
}

// ---------------------------------------------------------------------------
// The JSON arm
// ---------------------------------------------------------------------------

/// `POST {root}/sessions/{session_id}/sample` (`api.ts:6124-6165`): one answer document, every
/// failure an error envelope. `tools: []` disables the tool loop - a sample never executes a tool.
pub async fn post_session_sample(ctx: &mut Ctx) -> ApiResult {
    let (session_id, prepared) = prepare_session_sample(ctx).await?;

    let store = ctx.runtime.store.as_ref();
    let executor = ctx.runtime.executor.clone();

    // The capture the JSON arm needs: the done payload, and nothing else (there are no deltas to
    // reset, so `retry` needs no handling).
    let done: Arc<Mutex<Option<HarnessAssistantMessage>>> = Arc::new(Mutex::new(None));

    let emit = {
        let done = Arc::clone(&done);

        Arc::new(move |event: HarnessEvent| {
            // A let chain (edition 2024): the done payload is captured, and nothing else is.
            if let HarnessEvent::Done { message, .. } = &event
                && let Ok(mut slot) = done.lock()
            {
                *slot = Some(message.clone());
            }
        }) as Arc<dyn Fn(HarnessEvent) + Send + Sync>
    };

    let input = {
        let inner = store.lock();

        store.preview_turn_input(
            &inner,
            &session_id,
            &prepared.agent,
            prepared.transcript,
            prepared.model.as_deref(),
            emit,
            CancellationToken::new(),
        )
    };

    let outcome = executor.run(input).await;

    // `turn` THROWS on a failed request; the outcome's `error` is this port's carrier of that
    // throw (`sample.ts:6139-6143`).
    if let Some(message) = outcome.error.as_deref() {
        let (status, message) = sample_failure_of(message);

        return Err(ApiError::new(status, message));
    }

    let Some(done) = done.lock().map(|slot| slot.clone()).unwrap_or(None) else {
        return Err(ApiError::new(
            422,
            "The model completed without producing an answer.",
        ));
    };

    // An empty answer is a REFUSAL, never a preview of nothing (`api.ts:6149-6154`).
    if done.content.trim().is_empty() {
        return Err(ApiError::new(422, "The model returned an empty answer."));
    }

    let response = contract::SampleThreadResponse {
        session_id,
        thread_id: prepared.thread_id,
        message: sample_answer_of(&done),
    };

    // No revision header: a sample changes no counter, and claiming one would tell a watcher
    // something moved when nothing did (`api.ts:6162-6164`).
    Ok(crate::api::json(
        200,
        serde_json::to_value(response).unwrap_or(Value::Null),
    ))
}

// ---------------------------------------------------------------------------
// The stream arm
// ---------------------------------------------------------------------------

/// `POST {root}/sessions/{session_id}/sample/stream` (`api.ts:6173-6262`): the same assembly
/// delivered as `SampleStreamFrame` SSE. The pre-generation assembly above already passed, so from
/// here the status is 200 and every failure is a frame; the event mapping is the regenerate
/// route's, minus the write.
pub async fn post_session_sample_stream(ctx: &mut Ctx) -> Result<SseStream, ApiError> {
    let (session_id, prepared) = prepare_session_sample(ctx).await?;

    let store = ctx.runtime.store.clone();
    let executor = ctx.runtime.executor.clone();
    let (frames_tx, frames_rx) = tokio::sync::mpsc::unbounded_channel();
    let cancel = CancellationToken::new();
    let task_cancel = cancel.clone();

    // THE DONE CAPTURE, as the regenerate arm keeps it.
    let done: Arc<Mutex<Option<HarnessAssistantMessage>>> = Arc::new(Mutex::new(None));

    tokio::spawn(async move {
        let emit = {
            let frames_tx = frames_tx.clone();
            let done = Arc::clone(&done);

            Arc::new(move |event: HarnessEvent| {
                // `text` becomes `delta`, `retry` becomes `reset` (every delta since the last
                // boundary belongs to the failed attempt), `done` supplies the aggregate, and
                // `reasoning`/`progress` are ignored - no frame in this union carries them.
                let frame = match &event {
                    HarnessEvent::Text { delta, .. } => Some(contract::SampleStreamFrame::Delta {
                        delta: delta.clone(),
                    }),
                    HarnessEvent::Retry { .. } => Some(contract::SampleStreamFrame::Reset),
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

        let input = {
            let inner = store.lock();

            store.preview_turn_input(
                &inner,
                &session_id,
                &prepared.agent,
                prepared.transcript,
                prepared.model.as_deref(),
                emit,
                task_cancel.clone(),
            )
        };

        let _outcome = executor.run(input).await;

        // A consumer disconnect aborts the run through the token (the SSE body's Drop); there is
        // nobody to tell and NOTHING may be written.
        if task_cancel.is_cancelled() {
            return;
        }

        // The provider-failure leg (`api.ts:6219-6228`): a failure is an `error` frame using the
        // regenerate code vocabulary. `turn` THROWS on a failed request; the outcome's `error` is
        // this port's carrier of that throw.
        if let Some(message) = _outcome.error.as_deref() {
            let _ = frames_tx.send(
                serde_json::to_value(contract::SampleStreamFrame::Error {
                    error: regenerate_error_of(message, None),
                })
                .unwrap_or(Value::Null),
            );

            return;
        }

        let Some(done) = done.lock().map(|slot| slot.clone()).unwrap_or(None) else {
            let _ = frames_tx.send(
                serde_json::to_value(contract::SampleStreamFrame::Error {
                    error: contract::StreamErrorPayload {
                        message: "The model completed without producing an answer.".to_owned(),
                        code: Some("generation-failed".to_owned()),
                    },
                })
                .unwrap_or(Value::Null),
            );

            return;
        };

        // An empty answer is an ERROR frame, never a `done` with empty content (`api.ts:6240-6249`).
        if done.content.trim().is_empty() {
            let _ = frames_tx.send(
                serde_json::to_value(contract::SampleStreamFrame::Error {
                    error: contract::StreamErrorPayload {
                        message: "The model returned an empty answer.".to_owned(),
                        code: Some("empty-answer".to_owned()),
                    },
                })
                .unwrap_or(Value::Null),
            );

            return;
        }

        // The addresses ride on `done` exactly as they ride on the JSON response. No revision:
        // this route wrote nothing, so nothing moved.
        let _ = frames_tx.send(
            serde_json::to_value(contract::SampleStreamFrame::Done {
                session_id,
                thread_id: prepared.thread_id,
                message: sample_answer_of(&done),
            })
            .unwrap_or(Value::Null),
        );
    });

    Ok(SseStream {
        frames: frames_rx,
        cancel,
    })
}
