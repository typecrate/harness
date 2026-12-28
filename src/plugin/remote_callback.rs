//! Native fail-closed lifecycle bridge to the configured loopback host.
//!
//! Registration order is owned by the store installer: this plugin is appended after the native
//! context plugins. Its three handlers use fail-closed hook options so transport, timeout and
//! malformed Critic policy responses cannot disappear into the historical fail-open default.

use std::sync::Arc;

use serde_json::{Map, Value, json};

use crate::config::RemoteCallbackConfig;
use crate::plugin::event::{Contribution, LifecycleEvent, Payload};
use crate::plugin::hooks::{HandlerCall, HandlerFailure, HandlerResult, HookOptions};
use crate::plugin::host::{HostError, Plugin, PluginApi};
use crate::plugins::PluginMetadata;
use crate::remote_callback::{lifecycle_envelope, turn_decision_from_response};

pub const REMOTE_CALLBACK_PLUGIN_NAME: &str = "remote-callback";

static METADATA: PluginMetadata = PluginMetadata {
    name: REMOTE_CALLBACK_PLUGIN_NAME,
    title: "Native Remote Callback",
    description: "Bridges native turn and tool lifecycle hooks to the configured loopback host.",
    version: "1.0.0",
    tags: &["native", "remote", "lifecycle"],
    hooks: &["turn.before", "turn.after", "tool.after"],
    settings: &[],
};

#[derive(Clone)]
pub struct RemoteCallbackPlugin {
    transport: crate::remote_callback::RemoteCallbackTransport,
}

impl RemoteCallbackPlugin {
    #[must_use]
    pub fn new(config: RemoteCallbackConfig) -> Self {
        Self {
            transport: crate::remote_callback::RemoteCallbackTransport::new(config),
        }
    }

    fn options() -> HookOptions {
        HookOptions {
            // The bridge is enabled by server configuration, not by an unrelated plugin switch.
            // A disabled Critic must never be silently skipped while the run reports success.
            enabled: Some(Arc::new(|| true)),
            fail_closed: true,
            ..HookOptions::default()
        }
    }

    async fn post(
        &self,
        envelope: Value,
        signal: Option<tokio_util::sync::CancellationToken>,
    ) -> Result<Value, HandlerFailure> {
        let response = self
            .transport
            .post_json(&envelope, signal)
            .await
            .map_err(HandlerFailure::new)?;
        if let Some(error) = response.get("error").filter(|error| !error.is_null()) {
            let message = match error {
                Value::String(text) => text.clone(),
                other => other.to_string(),
            };
            return Err(HandlerFailure::new(message));
        }
        Ok(response)
    }

    fn acknowledge(response: &Value, event: &str) -> Result<(), HandlerFailure> {
        let Some(object) = response.as_object() else {
            return Err(HandlerFailure::new(format!(
                "Remote callback {event} acknowledgement must be a JSON object with ok:true."
            )));
        };
        if object.get("ok").and_then(Value::as_bool) != Some(true) {
            return Err(HandlerFailure::new(format!(
                "Remote callback {event} acknowledgement must be a strict success envelope with ok:true."
            )));
        }
        Ok(())
    }

    async fn turn_before(&self, call: Arc<HandlerCall>) -> HandlerResult {
        let Some(payload) = call.turn_payload().cloned() else {
            return Ok(Contribution::nothing());
        };
        let messages = call
            .turn()
            .map(|turn| turn.current_messages())
            .unwrap_or_default();
        let mut request = serde_json::to_value(&payload).unwrap_or(Value::Null);
        if let Value::Object(fields) = &mut request {
            fields.insert(
                "messages".to_owned(),
                serde_json::to_value(messages).unwrap_or(Value::Null),
            );
        }
        // An empty payload id is the explicit legacy exact-active path; non-empty ids use the exact
        // lookup below without a newest-turn fallback.
        let context = call
            .controls
            .runtime()
            .current_remote_run_for_turn(&payload.thread_id, &payload.turn_id)
            .ok_or_else(|| {
                if payload.turn_id.is_empty() {
                    HandlerFailure::new("Remote callback turn.before payload has no exact turn_id.")
                } else {
                    HandlerFailure::new(format!(
                        "Remote callback could not resolve exact turn \"{}\" for thread \"{}\".",
                        payload.turn_id, payload.thread_id
                    ))
                }
            })?;
        let envelope = lifecycle_envelope(
            LifecycleEvent::TurnBefore.as_str(),
            context.options.as_ref(),
            &context,
            request,
            None,
        );
        let signal = call
            .controls
            .runtime()
            .current_run_cancellation(&payload.thread_id, &payload.turn_id);
        let response = self.post(envelope, signal).await?;

        match turn_decision_from_response(&response) {
            Some(contribution) => Ok(contribution),
            None => Ok(Contribution::invalid_decision(response, None)),
        }
    }

    async fn turn_after(&self, call: Arc<HandlerCall>) -> HandlerResult {
        let Payload::TurnAfter(payload) = &call.payload else {
            return Ok(Contribution::nothing());
        };
        let thread_id = payload.run.thread_id.clone().unwrap_or_default();
        // Empty run ids use the explicit legacy exact-active path; non-empty ids require an exact
        // active/queued match and never fall back to the newest turn.
        let context = call
            .controls
            .runtime()
            .current_remote_run_for_turn(&thread_id, &payload.run.turn_id)
            .ok_or_else(|| {
                if payload.run.turn_id.is_empty() {
                    HandlerFailure::new("Remote callback turn.after payload has no exact turn_id.")
                } else {
                    HandlerFailure::new(format!(
                        "Remote callback could not resolve exact turn \"{}\" for thread \"{}\".",
                        payload.run.turn_id, thread_id
                    ))
                }
            })?;
        let request = json!({"run": payload.run});
        let result = json!({"message": payload.message});
        let envelope = lifecycle_envelope(
            LifecycleEvent::TurnAfter.as_str(),
            context.options.as_ref(),
            &context,
            request,
            Some(result),
        );
        let signal = call
            .controls
            .runtime()
            .current_run_cancellation(&thread_id, &payload.run.turn_id);
        let response = self.post(envelope, signal).await?;
        Self::acknowledge(&response, LifecycleEvent::TurnAfter.as_str())?;
        Ok(Contribution::nothing())
    }

    async fn tool_after(&self, call: Arc<HandlerCall>) -> HandlerResult {
        let Payload::ToolAfter(payload) = &call.payload else {
            return Ok(Contribution::nothing());
        };
        let thread_id = payload.run.thread_id.clone().unwrap_or_default();
        // Empty run ids use the explicit legacy exact-active path; non-empty ids require an exact
        // active/queued match and never fall back to the newest turn.
        let context = call
            .controls
            .runtime()
            .current_remote_run_for_turn(&thread_id, &payload.run.turn_id)
            .ok_or_else(|| {
                if payload.run.turn_id.is_empty() {
                    HandlerFailure::new("Remote callback tool.after payload has no exact turn_id.")
                } else {
                    HandlerFailure::new(format!(
                        "Remote callback could not resolve exact turn \"{}\" for thread \"{}\".",
                        payload.run.turn_id, thread_id
                    ))
                }
            })?;
        let request = json!({
            "run": payload.run,
            "call": payload.call,
            "call_id": payload.call_id,
        });
        let mut result = Map::new();
        result.insert("content".to_owned(), Value::String(payload.content.clone()));
        result.insert("is_error".to_owned(), Value::Bool(payload.is_error));
        result.insert(
            "outcome".to_owned(),
            serde_json::to_value(payload.outcome).unwrap_or(Value::Null),
        );
        result.insert("duration_ms".to_owned(), json!(payload.duration_ms));
        if let Some(result_ok) = payload.result_ok {
            result.insert("result_ok".to_owned(), Value::Bool(result_ok));
        }
        let envelope = lifecycle_envelope(
            LifecycleEvent::ToolAfter.as_str(),
            context.options.as_ref(),
            &context,
            request,
            Some(Value::Object(result)),
        );
        let signal = call
            .controls
            .runtime()
            .current_run_cancellation(&thread_id, &payload.run.turn_id);
        let response = self.post(envelope, signal).await?;
        Self::acknowledge(&response, LifecycleEvent::ToolAfter.as_str())?;
        Ok(Contribution::nothing())
    }
}

impl Plugin for RemoteCallbackPlugin {
    fn metadata(&self) -> &'static PluginMetadata {
        &METADATA
    }

    fn setup(&self, api: &PluginApi) -> Result<(), HostError> {
        if let Some(error) = self.transport.validation_error() {
            return Err(HostError::SetupFailed {
                name: REMOTE_CALLBACK_PLUGIN_NAME.to_owned(),
                message: error.to_owned(),
            });
        }

        let before = self.clone();
        api.on_deferred(
            LifecycleEvent::TurnBefore.as_str(),
            move |call| {
                let plugin = before.clone();
                Box::pin(async move { plugin.turn_before(call).await })
            },
            Self::options(),
        )?;

        let after = self.clone();
        api.on_deferred(
            LifecycleEvent::TurnAfter.as_str(),
            move |call| {
                let plugin = after.clone();
                Box::pin(async move { plugin.turn_after(call).await })
            },
            Self::options(),
        )?;

        let tool = self.clone();
        api.on_deferred(
            LifecycleEvent::ToolAfter.as_str(),
            move |call| {
                let plugin = tool.clone();
                Box::pin(async move { plugin.tool_after(call).await })
            },
            Self::options(),
        )?;
        Ok(())
    }
}
