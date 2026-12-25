//! The `chat-preload` policy: live source resolution, visible-history shaping, and the two
//! priorities that make request-only preload visible to budget writers without committing it.
//!
//! The pure resolver and preview entry points live here so a future regenerate/sample shape-once
//! integration can reuse exactly the same policy as the `turn.before` handlers. The store adapter
//! is deliberately behind [`ChatPreloadRuntime`]: this module does not name `SessionStore`.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use serde_json::{Map, Value, json};

use crate::contract::HarnessMessage;
use crate::core_pruning::estimate_context_tokens;
use crate::plugin::diagnostics::DiagnosticEvent;
use crate::plugin::event::{Contribution, TurnDecision};
use crate::plugin::hooks::{HandlerCall, HandlerFailure, HandlerResult, HookOptions};
use crate::plugin::host::{HostError, Plugin, PluginApi};
use crate::plugin::settings::{SettingsProvider, SettingsView};
use crate::plugins::{self, PluginMetadata};

/// The plugin id used by global and session plugin routes.
pub const CHAT_PRELOAD_PLUGIN_NAME: &str = "chat-preload";
/// The sole declared preload setting; blank means no source.
pub const CHAT_PRELOAD_SOURCE_KEY: &str = "source_id";
/// Injection runs after every default-priority budget writer.
pub const CHAT_PRELOAD_HOOK_PRIORITY: i64 = -1000;
/// Reservation runs before every default-priority budget writer.
pub const CHAT_PRELOAD_RESERVE_PRIORITY: i64 = 1000;

/// The live source metadata needed for host-thread ranking. `message_count: None` requests the
/// fallback per-thread read; production supplies the cached roster count and never clones every
/// candidate transcript merely to rank it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChatPreloadThread {
    pub id: String,
    pub sequence: u64,
    pub host: bool,
    pub active: bool,
    pub message_count: Option<usize>,
    pub unreadable: bool,
}

/// The store-facing half of live preload resolution. Each method reads current state at call time;
/// no source snapshot is captured when the plugin is installed.
pub trait ChatPreloadRuntime: Send + Sync {
    /// The live target session for this exact per-session settings provider, or `None` when the
    /// provider is detached from the attached runtime.
    fn target_id(&self, provider: &dyn SettingsProvider) -> Option<String>;
    /// Whether this preset can expand a source. Other presets fail clear instead of silently
    /// ignoring a configured preload.
    fn supports_chat_preload(&self, target_id: &str) -> bool;
    fn source_exists(&self, source_id: &str) -> bool;
    fn host_threads(&self, source_id: &str) -> Result<Vec<ChatPreloadThread>, String>;
    fn thread_messages(
        &self,
        source_id: &str,
        thread_id: &str,
    ) -> Result<Vec<HarnessMessage>, String>;
    fn entry_instructions(&self, source_id: &str) -> Result<Vec<String>, String>;
}

/// Closed fail-clear vocabulary shared by hook and preview callers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChatPreloadFailureCode {
    Unattached,
    Invalid,
    SelfReference,
    Missing,
    Unreadable,
    ReadFailed,
    Unsupported,
}

impl ChatPreloadFailureCode {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Unattached => "unattached",
            Self::Invalid => "invalid",
            Self::SelfReference => "self",
            Self::Missing => "missing",
            Self::Unreadable => "unreadable",
            Self::ReadFailed => "read-failed",
            Self::Unsupported => "unsupported",
        }
    }
}

/// One live resolution. A ready block is always a fresh request-only value; the source's own
/// `source_id` is never consulted, which makes indirect cycles one level by construction.
#[derive(Debug, Clone, PartialEq)]
pub enum ChatPreloadResolution {
    Disabled,
    Ready {
        source_session_id: String,
        source_thread_id: Option<String>,
        block: Vec<HarnessMessage>,
    },
    Failed {
        code: ChatPreloadFailureCode,
        reason: String,
    },
}

/// Preview shaping result for the later regenerate/sample shape-once integration.
#[derive(Debug, Clone, PartialEq)]
pub enum ChatPreloadPreviewResult {
    Transcript(Vec<HarnessMessage>),
    Stop(String),
}

fn failed(code: ChatPreloadFailureCode, reason: impl Into<String>) -> ChatPreloadResolution {
    ChatPreloadResolution::Failed {
        code,
        reason: format!("[chat-preload] {}", reason.into()),
    }
}

fn unsupported_reason(source_id: &str) -> String {
    // `failed` adds the plugin prefix for resolver diagnostics; the unsupported preview shaper
    // adds the same prefix at its own Stop boundary. Keep the reason bare so neither path doubles it.
    format!(
        "Preload source \"{source_id}\" is configured, but this conversation's preset does not support chat-preload: only the chat preset expands the source. Clear the preload source or start the conversation from the chat preset."
    )
}

#[derive(Debug, Clone, PartialEq)]
enum SourceSetting {
    Unset,
    Set(String),
    Invalid(Value),
}

/// Reads the raw stored value rather than the declared-only row projection. Hand-edited documents
/// and custom providers can therefore still produce the required invalid-reference diagnostic.
fn source_setting_of(provider: &dyn SettingsProvider) -> SourceSetting {
    let raw = provider.stored().get(CHAT_PRELOAD_SOURCE_KEY).cloned();

    match raw {
        None | Some(Value::Null) => SourceSetting::Unset,
        Some(Value::String(text)) => {
            let id = text.trim().to_owned();

            if id.is_empty() {
                SourceSetting::Unset
            } else {
                SourceSetting::Set(id)
            }
        }
        Some(other) => SourceSetting::Invalid(other),
    }
}

/// The framework gate's raw-value coercion, shared by the preview policy. A provider that cannot
/// answer is fail-open, just as the hook bus's delivery gate is fail-open. In particular an empty
/// or unrecognised stored string is fail-open; it is not the settings view's `Boolean('')` false.
pub fn chat_preload_enabled(provider: &dyn SettingsProvider) -> bool {
    SettingsView::live(provider).boolean(plugins::PLUGIN_ENABLED_KEY, true)
}

/// The normal-send string coercion used by the unsupported-preset policy.
fn configured_source_of(provider: &dyn SettingsProvider) -> String {
    match provider.stored().get(CHAT_PRELOAD_SOURCE_KEY) {
        Some(Value::String(text)) => text.trim().to_owned(),
        Some(Value::Number(number)) => number
            .as_f64()
            .map(plugins::format_number)
            .unwrap_or_else(|| number.to_string())
            .trim()
            .to_owned(),
        Some(Value::Bool(flag)) => flag.to_string(),
        _ => String::new(),
    }
}

/// Complete visible source history. Excluded placeholders, tool-only rows, blank rows, assistant
/// tool calls and reasoning never enter the hidden block; user attachments are shallow-cloned.
#[must_use]
pub fn visible_chat_history_of(messages: &[HarnessMessage]) -> Vec<HarnessMessage> {
    let mut block = Vec::new();

    for message in messages {
        if message.is_withheld() || matches!(message, HarnessMessage::Tool { .. }) {
            continue;
        }

        match message {
            HarnessMessage::System { content, .. } => {
                if content.trim().is_empty() {
                    continue;
                }

                block.push(HarnessMessage::System {
                    content: content.clone(),
                    included: None,
                    message_id: None,
                });
            }
            HarnessMessage::Assistant { content, .. } => {
                if content.trim().is_empty() {
                    continue;
                }

                // Text is the visible assistant history; toolCalls/reasoning remain canonical-only.
                block.push(HarnessMessage::Assistant {
                    content: content.clone(),
                    tool_calls: Vec::new(),
                    reasoning: None,
                    included: None,
                    reasoning_included: None,
                    message_id: None,
                });
            }
            HarnessMessage::User {
                content,
                attachments,
                ..
            } => {
                if content.trim().is_empty() && attachments.is_empty() {
                    continue;
                }

                block.push(HarnessMessage::User {
                    content: content.clone(),
                    attachments: attachments.clone(),
                    included: None,
                    message_id: None,
                });
            }
            HarnessMessage::Tool { .. } => unreachable!("tool rows were filtered above"),
        }
    }

    block
}

/// Insert the hidden block after every leading target system message. The input is never mutated.
#[must_use]
pub fn inject_chat_preload(
    messages: &[HarnessMessage],
    block: &[HarnessMessage],
) -> Vec<HarnessMessage> {
    if block.is_empty() {
        return messages.to_vec();
    }

    let index = messages
        .iter()
        .take_while(|message| matches!(message, HarnessMessage::System { .. }))
        .count();
    let mut shaped = Vec::with_capacity(messages.len() + block.len());

    shaped.extend_from_slice(&messages[..index]);
    shaped.extend_from_slice(block);
    shaped.extend_from_slice(&messages[index..]);

    shaped
}

#[derive(Debug)]
struct Candidate {
    thread: ChatPreloadThread,
    count: usize,
    unreadable: bool,
}

/// Select the active host thread by populated count, sequence descending, then id ascending. Only
/// the chosen transcript is read for the block; fallback reads used for ranking are discarded.
fn select_source_thread(
    runtime: &dyn ChatPreloadRuntime,
    source_id: &str,
) -> Result<Option<(ChatPreloadThread, Option<Vec<HarnessMessage>>)>, ChatPreloadResolution> {
    let threads = runtime.host_threads(source_id).map_err(|error| {
        failed(
            ChatPreloadFailureCode::ReadFailed,
            format!("The selected preload source conversation \"{source_id}\" could not be read: {error}"),
        )
    })?;

    let mut candidates = Vec::new();

    for thread in threads
        .into_iter()
        .filter(|thread| thread.host && thread.active)
    {
        let unreadable = thread.unreadable;
        let count = if unreadable {
            0
        } else if let Some(count) = thread.message_count {
            count
        } else {
            match runtime.thread_messages(source_id, &thread.id) {
                Ok(messages) => messages.len(),
                Err(_) => {
                    // An unreadable fallback candidate participates only as an empty candidate;
                    // if it wins, the final live read below still fails clear.
                    0
                }
            }
        };

        candidates.push(Candidate {
            thread,
            count,
            unreadable,
        });
    }

    if candidates.is_empty() {
        return Ok(None);
    }

    let populated = candidates.iter().any(|candidate| candidate.count > 0);

    candidates.retain(|candidate| !populated || candidate.count > 0);
    candidates.sort_by(|left, right| {
        right
            .count
            .cmp(&left.count)
            .then_with(|| right.thread.sequence.cmp(&left.thread.sequence))
            .then_with(|| left.thread.id.cmp(&right.thread.id))
    });

    let chosen = candidates.remove(0);

    if chosen.unreadable {
        return Err(failed(
            ChatPreloadFailureCode::Unreadable,
            format!(
                "The selected preload source conversation \"{source_id}\" has an unreadable transcript. Repair or clear the preload source before sending."
            ),
        ));
    }

    match runtime.thread_messages(source_id, &chosen.thread.id) {
        Ok(messages) => Ok(Some((chosen.thread, Some(messages)))),
        Err(_) => Err(failed(
            ChatPreloadFailureCode::Unreadable,
            format!(
                "The selected preload source conversation \"{source_id}\" has an unreadable transcript. Repair or clear the preload source before sending."
            ),
        )),
    }
}

/// Resolve one provider LIVE against the attached runtime. No source setting is read recursively:
/// A -> B -> A therefore expands exactly one level, while a direct self reference is rejected.
#[must_use]
pub fn resolve_chat_preload(
    runtime: Option<&dyn ChatPreloadRuntime>,
    provider: &dyn SettingsProvider,
) -> ChatPreloadResolution {
    let setting = source_setting_of(provider);

    let source_id = match setting {
        SourceSetting::Unset => return ChatPreloadResolution::Disabled,
        SourceSetting::Set(id) => id,
        SourceSetting::Invalid(raw) => {
            // The deployment's unsupported-preset handler uses the settings view's string
            // coercion, which treats an unusable raw shape as "no source". A supported chat
            // target instead reports the invalid reference fail-clear.
            if runtime.is_some_and(|runtime| {
                runtime
                    .target_id(provider)
                    .is_some_and(|target_id| !runtime.supports_chat_preload(&target_id))
            }) {
                let source = configured_source_of(provider);

                return if source.is_empty() {
                    ChatPreloadResolution::Disabled
                } else {
                    failed(
                        ChatPreloadFailureCode::Unsupported,
                        unsupported_reason(&source),
                    )
                };
            }

            return failed(
                ChatPreloadFailureCode::Invalid,
                format!(
                    "The stored preload source reference is not a conversation id ({}). Clear the preload source before sending.",
                    display_raw(&raw)
                ),
            );
        }
    };

    let Some(runtime) = runtime else {
        return failed(
            ChatPreloadFailureCode::Unattached,
            format!(
                "The preload source \"{source_id}\" is stored, but this conversation's runtime is not attached for live resolution. Restart the chat server before sending."
            ),
        );
    };

    let Some(target_id) = runtime.target_id(provider) else {
        return failed(
            ChatPreloadFailureCode::Unattached,
            format!(
                "The preload source \"{source_id}\" is stored, but this conversation is not a live session of the attached runtime. Reload the conversation before sending."
            ),
        );
    };

    if !runtime.supports_chat_preload(&target_id) {
        return failed(
            ChatPreloadFailureCode::Unsupported,
            unsupported_reason(&source_id),
        );
    }

    if source_id == target_id {
        return failed(
            ChatPreloadFailureCode::SelfReference,
            format!(
                "The selected preload source is this same conversation (\"{source_id}\"). Choose a different conversation before sending."
            ),
        );
    }

    if !runtime.source_exists(&source_id) {
        return failed(
            ChatPreloadFailureCode::Missing,
            format!(
                "The selected preload source conversation \"{source_id}\" no longer exists. Clear the preload source before sending."
            ),
        );
    }

    match select_source_thread(runtime, &source_id) {
        Ok(None) => {
            // The instruction fallback is part of the same live source read. A refusal must stop
            // the request rather than silently sending an empty hidden block.
            let instructions = match runtime.entry_instructions(&source_id) {
                Ok(instructions) => instructions,
                Err(error) => {
                    return failed(
                        ChatPreloadFailureCode::ReadFailed,
                        format!(
                            "The selected preload source conversation \"{source_id}\" could not be read: {error}"
                        ),
                    );
                }
            };
            let block = instructions
                .into_iter()
                .filter(|instruction| !instruction.trim().is_empty())
                .map(|content| HarnessMessage::System {
                    content,
                    included: None,
                    message_id: None,
                })
                .collect();

            ChatPreloadResolution::Ready {
                source_session_id: source_id,
                source_thread_id: None,
                block,
            }
        }
        Ok(Some((thread, Some(messages)))) => ChatPreloadResolution::Ready {
            source_session_id: source_id,
            source_thread_id: Some(thread.id),
            block: visible_chat_history_of(&messages),
        },
        Ok(Some((_thread, None))) => failed(
            ChatPreloadFailureCode::Unreadable,
            format!(
                "The selected preload source conversation \"{source_id}\" has an unreadable transcript. Repair or clear the preload source before sending."
            ),
        ),
        Err(resolution) => resolution,
    }
}

fn display_raw(raw: &Value) -> String {
    match raw {
        // The reference uses JSON.stringify only for a string here; every other invalid shape
        // goes through JavaScript's String(value), including its object/array coercions.
        Value::String(text) => Value::String(text.clone()).to_string(),
        _ => js_string(raw),
    }
}

/// JavaScript's `String(value)` for the JSON-shaped values a hand-edited settings document can
/// contain. Arrays join with commas and null array entries become empty fields; objects stringify
/// as `[object Object]`, not as JSON.
fn js_string(value: &Value) -> String {
    match value {
        Value::Null => "null".to_owned(),
        Value::Bool(flag) => flag.to_string(),
        Value::Number(number) => number
            .as_f64()
            .map(plugins::format_number)
            .unwrap_or_else(|| number.to_string()),
        Value::String(text) => text.clone(),
        Value::Array(values) => values
            .iter()
            .map(|value| match value {
                Value::Null => String::new(),
                _ => js_string(value),
            })
            .collect::<Vec<_>>()
            .join(","),
        Value::Object(_) => "[object Object]".to_owned(),
    }
}

fn diagnostic_source(provider: &dyn SettingsProvider) -> Value {
    match source_setting_of(provider) {
        SourceSetting::Unset => json!({ "kind": "unset" }),
        SourceSetting::Set(id) => json!({ "kind": "set", "id": id }),
        SourceSetting::Invalid(raw) => json!({ "kind": "invalid", "raw": raw }),
    }
}

fn report_policy(
    api: &PluginApi,
    resolution: &ChatPreloadResolution,
    provider: &dyn SettingsProvider,
) {
    if let ChatPreloadResolution::Failed { code, reason } = resolution {
        let mut data = Map::new();

        data.insert("code".to_owned(), Value::String(code.as_str().to_owned()));
        data.insert(
            "source_id".to_owned(),
            if *code == ChatPreloadFailureCode::Unsupported {
                // The deployment's unsupported-preset policy reports the scalar source id, not
                // the supported resolver's `{kind,id}` diagnostic envelope.
                Value::String(configured_source_of(provider))
            } else {
                diagnostic_source(provider)
            },
        );
        api.report(DiagnosticEvent::policy(reason.clone(), Some(data)));
    }
}

/// Shape a preview with the same enabled gate, live resolution and injection point as normal send.
/// This is the reusable policy seam; regenerate/sample routes can call it once without owning a
/// second implementation of the preload rules.
#[must_use]
pub fn shape_chat_preload_preview(
    runtime: Option<&dyn ChatPreloadRuntime>,
    provider: &dyn SettingsProvider,
    transcript: &[HarnessMessage],
) -> ChatPreloadPreviewResult {
    if !chat_preload_enabled(provider) {
        return ChatPreloadPreviewResult::Transcript(transcript.to_vec());
    }

    match resolve_chat_preload(runtime, provider) {
        ChatPreloadResolution::Disabled => {
            ChatPreloadPreviewResult::Transcript(transcript.to_vec())
        }
        ChatPreloadResolution::Failed { reason, .. } => ChatPreloadPreviewResult::Stop(reason),
        ChatPreloadResolution::Ready { block, .. } => {
            ChatPreloadPreviewResult::Transcript(inject_chat_preload(transcript, &block))
        }
    }
}

/// The deployment default for presets that do not support expansion. It mirrors the normal-send
/// unsupported stop and never resolves a source while disabled or unset.
#[must_use]
pub fn shape_unsupported_chat_preload_preview(
    provider: Option<&dyn SettingsProvider>,
    transcript: &[HarnessMessage],
) -> ChatPreloadPreviewResult {
    let Some(provider) = provider else {
        return ChatPreloadPreviewResult::Transcript(transcript.to_vec());
    };

    if !chat_preload_enabled(provider) {
        return ChatPreloadPreviewResult::Transcript(transcript.to_vec());
    }

    let source = configured_source_of(provider);

    if source.is_empty() {
        ChatPreloadPreviewResult::Transcript(transcript.to_vec())
    } else {
        ChatPreloadPreviewResult::Stop(format!("[chat-preload] {}", unsupported_reason(&source)))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct RoundKey {
    thread_id: String,
    actor_key: String,
    iteration: u64,
}

impl RoundKey {
    fn of(call: &HandlerCall) -> Option<Self> {
        let payload = call.turn_payload()?;

        Some(Self {
            thread_id: payload.thread_id.clone(),
            actor_key: payload.actor_key.clone(),
            iteration: payload.iteration,
        })
    }
}

fn paused(call: &HandlerCall) -> bool {
    let control_status = call.turn().and_then(|turn| turn.thread_status());
    let payload_status = call
        .turn_payload()
        .and_then(|payload| payload.thread_status.clone());

    control_status.or(payload_status).as_deref() == Some("paused")
}

fn clear_actor(blocks: &mut HashMap<String, (u64, f64)>, _thread_id: &str, actor_key: &str) {
    // The anchor belongs to the actor, not to one round. Removing it here also makes a disabled,
    // parked, failed, or empty round block-free for the next ordinary request.
    blocks.remove(actor_key);
}

/// The executable host plugin. Accounting is priority +1000 and injection is priority -1000; both
/// handlers share one resolution cache keyed by thread/actor/iteration.
pub struct ChatPreloadPlugin {
    runtime: Option<Arc<dyn ChatPreloadRuntime>>,
}

impl ChatPreloadPlugin {
    #[must_use]
    pub fn new(runtime: Option<Arc<dyn ChatPreloadRuntime>>) -> Self {
        Self { runtime }
    }

    #[must_use]
    pub fn bound(runtime: Arc<dyn ChatPreloadRuntime>) -> Self {
        Self::new(Some(runtime))
    }
}

impl Plugin for ChatPreloadPlugin {
    fn metadata(&self) -> &'static PluginMetadata {
        plugins::metadata_of(CHAT_PRELOAD_PLUGIN_NAME)
            .expect("chat-preload ships in the settings catalogue")
    }

    fn setup(&self, api: &PluginApi) -> Result<(), HostError> {
        let Some(provider) = api.settings_provider() else {
            // A host that did not supply the per-session provider cannot identify its target;
            // leave the deployment's unsupported policy in control rather than inventing one.
            return Ok(());
        };

        let runtime = self.runtime.clone();
        let rounds: Arc<Mutex<HashMap<RoundKey, ChatPreloadResolution>>> =
            Arc::new(Mutex::new(HashMap::new()));
        // The last block is actor-scoped; the round key is only for the two handlers' shared
        // resolution cache. Keeping the iteration beside the weight makes a gap reserve afresh.
        let blocks: Arc<Mutex<HashMap<String, (u64, f64)>>> = Arc::new(Mutex::new(HashMap::new()));

        // 1) ACCOUNTING: measure the live block before every budget writer, but never rewrite the
        // transcript here. The cache makes the injector's resolution the same live read.
        {
            let scope = api.clone();
            let provider = Arc::clone(&provider);
            let runtime = runtime.clone();
            let rounds = Arc::clone(&rounds);
            let blocks = Arc::clone(&blocks);

            api.on(
                "turn.before",
                move |call: &HandlerCall| -> HandlerResult {
                    let Some(turn) = call.turn() else {
                        return Ok(Contribution::nothing());
                    };
                    let Some(payload) = call.turn_payload() else {
                        return Ok(Contribution::nothing());
                    };
                    let Some(key) = RoundKey::of(call) else {
                        return Ok(Contribution::nothing());
                    };

                    if paused(call) || !scope.is_enabled() {
                        clear_actor(
                            &mut blocks
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner),
                            &payload.thread_id,
                            &payload.actor_key,
                        );

                        return Ok(Contribution::nothing());
                    }

                    let resolution = resolve_chat_preload(runtime.as_deref(), provider.as_ref());

                    rounds
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .insert(key.clone(), resolution.clone());

                    let ChatPreloadResolution::Ready { block, .. } = &resolution else {
                        clear_actor(
                            &mut blocks
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner),
                            &payload.thread_id,
                            &payload.actor_key,
                        );

                        return Ok(Contribution::nothing());
                    };

                    if block.is_empty() {
                        clear_actor(
                            &mut blocks
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner),
                            &payload.thread_id,
                            &payload.actor_key,
                        );

                        return Ok(Contribution::nothing());
                    }

                    let block_tokens = estimate_context_tokens(block, &[]);
                    let previous = blocks
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .get(&payload.actor_key)
                        .copied();
                    let previous_tokens = previous
                        .filter(|(iteration, _)| iteration.saturating_add(1) == key.iteration)
                        .map(|(_, tokens)| tokens)
                        .unwrap_or(0.0);
                    let growth = (block_tokens - previous_tokens).max(0.0);

                    if growth > 0.0 {
                        turn.reserve_request_tokens(growth)
                            .map_err(|error| HandlerFailure::new(error.to_string()))?;
                    }

                    blocks
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .insert(payload.actor_key.clone(), (key.iteration, block_tokens));

                    Ok(Contribution::nothing())
                },
                HookOptions {
                    priority: CHAT_PRELOAD_RESERVE_PRIORITY,
                    ..HookOptions::default()
                },
            )?;
        }

        // 2) INJECTION: run after compaction/trimming and apply the cached resolution to the
        // request-only projection. A park raised by an earlier writer is observed live here.
        {
            let scope = api.clone();
            let provider = Arc::clone(&provider);
            let runtime = runtime.clone();

            api.on(
                "turn.before",
                move |call: &HandlerCall| -> HandlerResult {
                    let Some(turn) = call.turn() else {
                        return Ok(Contribution::nothing());
                    };
                    let Some(payload) = call.turn_payload() else {
                        return Ok(Contribution::nothing());
                    };
                    let Some(key) = RoundKey::of(call) else {
                        return Ok(Contribution::nothing());
                    };

                    if paused(call) || !scope.is_enabled() {
                        rounds
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .remove(&key);
                        clear_actor(
                            &mut blocks.lock().unwrap_or_else(std::sync::PoisonError::into_inner),
                            &payload.thread_id,
                            &payload.actor_key,
                        );

                        return Ok(Contribution::nothing());
                    }

                    let cached = rounds
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .remove(&key);
                    let resolution = cached
                        .unwrap_or_else(|| resolve_chat_preload(runtime.as_deref(), provider.as_ref()));

                    match &resolution {
                        ChatPreloadResolution::Disabled => {
                            clear_actor(
                                &mut blocks.lock().unwrap_or_else(std::sync::PoisonError::into_inner),
                                &payload.thread_id,
                                &payload.actor_key,
                            );

                            Ok(Contribution::nothing())
                        }
                        ChatPreloadResolution::Failed { .. } => {
                            clear_actor(
                                &mut blocks.lock().unwrap_or_else(std::sync::PoisonError::into_inner),
                                &payload.thread_id,
                                &payload.actor_key,
                            );
                            report_policy(&scope, &resolution, provider.as_ref());

                            let reason = match &resolution {
                                ChatPreloadResolution::Failed { reason, .. } => reason.clone(),
                                _ => unreachable!(),
                            };

                            Ok(Contribution::with_decision(TurnDecision::Stop {
                                reason: Some(reason),
                            }))
                        }
                        ChatPreloadResolution::Ready { block, .. } => {
                            if block.is_empty() {
                                clear_actor(
                                    &mut blocks.lock().unwrap_or_else(std::sync::PoisonError::into_inner),
                                    &payload.thread_id,
                                    &payload.actor_key,
                                );

                                return Ok(Contribution::nothing());
                            }

                            let shaped = inject_chat_preload(&turn.current_messages(), block);

                            if let Err(error) = turn.set_transcript(&shaped) {
                                let reason = format!(
                                    "[chat-preload] The preload could not be applied: {error}. Clear the preload source before sending."
                                );
                                // An application failure is not a source-resolution failure: the
                                // reference diagnostic carries only the stable read-failed code.
                                let mut data = Map::new();
                                data.insert(
                                    "code".to_owned(),
                                    Value::String(
                                        ChatPreloadFailureCode::ReadFailed
                                            .as_str()
                                            .to_owned(),
                                    ),
                                );
                                scope.report(DiagnosticEvent::policy(reason.clone(), Some(data)));

                                return Ok(Contribution::with_decision(TurnDecision::Stop {
                                    reason: Some(reason),
                                }));
                            }

                            // The executor uses this weight to anchor the NEXT round on the request
                            // base, not on a request that already contained this same hidden block.
                            turn.mark_request_overlay_chars(
                                crate::core_pruning::transcript_chars(block, &[]) as f64,
                            );

                            Ok(Contribution::nothing())
                        }
                    }
                },
                HookOptions {
                    priority: CHAT_PRELOAD_HOOK_PRIORITY,
                    ..HookOptions::default()
                },
            )?;
        }

        Ok(())
    }
}
