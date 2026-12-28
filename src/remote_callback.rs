//! Generic native loopback bridge for host-owned tools and lifecycle callbacks.
//!
//! Remote declarations live only in [`crate::contract::RunOptions`]. They never enter the native
//! CreatedTool store and are not capped by its 32-row limit. Native names continue through the
//! wrapped registry; only names present in the caller's immutable snapshot use HTTP.

use std::sync::Arc;
use std::time::Duration;

use futures_util::future::BoxFuture;
use serde_json::{Map, Value};
use tokio_util::sync::CancellationToken;

use crate::config::RemoteCallbackConfig;
use crate::contract::{RemoteRunContext, RunOptions, ToolDecl};
use crate::ports::{ToolExecCtx, ToolExecOutcome, ToolPolicy, ToolRuntime};

/// Maximum bytes read from one callback response before JSON parsing. The native tool result cap
/// is smaller, but lifecycle envelopes and media descriptors need headroom; this bound is independent
/// of the model-result budget and prevents an untrusted loopback peer from forcing an unbounded read.
pub const REMOTE_CALLBACK_MAX_RESPONSE_BYTES: usize = 1024 * 1024;

/// A reusable, bounded callback client. Redirect following and proxy use are disabled at construction
/// so no redirect or environment proxy can turn the loopback-only boundary into an external request.
#[derive(Clone)]
pub struct RemoteCallbackTransport {
    config: RemoteCallbackConfig,
    client: Option<reqwest::Client>,
    error: Option<String>,
}

impl RemoteCallbackTransport {
    #[must_use]
    pub fn new(config: RemoteCallbackConfig) -> Self {
        let validation = config.validate().err();
        let client = if validation.is_none() {
            reqwest::Client::builder()
                .timeout(Duration::from_millis(config.timeout_ms))
                .redirect(reqwest::redirect::Policy::none())
                .no_proxy()
                .build()
                .ok()
        } else {
            None
        };
        let error = validation.or_else(|| {
            client
                .is_none()
                .then(|| "Remote callback client could not be built.".to_owned())
        });
        Self {
            config,
            client,
            error,
        }
    }

    #[must_use]
    pub fn validation_error(&self) -> Option<&str> {
        self.error.as_deref()
    }

    /// One callback POST, with no retry loop. Cancellation is selected around both the request and
    /// every body chunk, so a cancelled lifecycle POST cannot continue reading in the background.
    pub async fn post_json(
        &self,
        body: &Value,
        signal: Option<CancellationToken>,
    ) -> Result<Value, String> {
        if let Some(error) = &self.error {
            return Err(error.clone());
        }
        let client = self
            .client
            .as_ref()
            .ok_or_else(|| "Remote callback client is unavailable.".to_owned())?;
        let token = self
            .config
            .token
            .as_deref()
            .map(str::trim)
            .filter(|token| !token.is_empty())
            .ok_or_else(|| {
                "Remote callback requires an explicit non-empty bearer token.".to_owned()
            })?;
        let request = client.post(&self.config.url).bearer_auth(token).json(body);

        let response = match signal.clone() {
            Some(signal) => tokio::select! {
                biased;
                () = signal.cancelled() => {
                    return Err("Remote callback was cancelled.".to_owned());
                }
                response = request.send() => response,
            },
            None => request.send().await,
        }
        .map_err(|error| format!("Remote callback request failed: {error}"))?;

        let status = response.status();
        let mut response = response;
        if response
            .content_length()
            .is_some_and(|length| length > REMOTE_CALLBACK_MAX_RESPONSE_BYTES as u64)
        {
            return Err(format!(
                "Remote callback response exceeds {REMOTE_CALLBACK_MAX_RESPONSE_BYTES} bytes."
            ));
        }
        let bytes = read_bounded(&mut response, signal).await?;

        if !status.is_success() {
            let excerpt = String::from_utf8_lossy(&bytes)
                .chars()
                .take(2_048)
                .collect::<String>();
            return Err(format!(
                "Remote callback answered HTTP {}: {excerpt}",
                status.as_u16()
            ));
        }
        if bytes.iter().all(u8::is_ascii_whitespace) {
            return Ok(Value::Object(Map::new()));
        }

        serde_json::from_slice(&bytes).map_err(|error| {
            format!(
                "Remote callback returned invalid JSON: {error}; body: {}",
                String::from_utf8_lossy(&bytes)
                    .chars()
                    .take(2_048)
                    .collect::<String>()
            )
        })
    }
}

async fn read_bounded(
    response: &mut reqwest::Response,
    signal: Option<CancellationToken>,
) -> Result<Vec<u8>, String> {
    let mut bytes = Vec::new();
    loop {
        let chunk = match signal.clone() {
            Some(signal) => tokio::select! {
                biased;
                () = signal.cancelled() => {
                    return Err("Remote callback was cancelled.".to_owned());
                }
                chunk = response.chunk() => chunk,
            },
            None => response.chunk().await,
        }
        .map_err(|error| format!("Remote callback response failed: {error}"))?;
        let Some(chunk) = chunk else {
            break;
        };
        if bytes.len().saturating_add(chunk.len()) > REMOTE_CALLBACK_MAX_RESPONSE_BYTES {
            return Err(format!(
                "Remote callback response exceeds {REMOTE_CALLBACK_MAX_RESPONSE_BYTES} bytes."
            ));
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

/// Compatibility wrapper for callers that do not own a reusable transport. Production runtimes and
/// plugins own one transport and reuse it for the lifetime of the decorator/plugin.
pub async fn post_json(
    config: &RemoteCallbackConfig,
    body: &Value,
    signal: Option<CancellationToken>,
) -> Result<Value, String> {
    RemoteCallbackTransport::new(config.clone())
        .post_json(body, signal)
        .await
}

/// Builds the raw tool-call envelope. Correlation is available both nested and flattened so a
/// loopback host can consume either conventional projection without losing any Storyline fields.
#[must_use]
pub fn tool_request_value(ctx: &ToolExecCtx, options: &RunOptions) -> Value {
    let context = context_from_tool(ctx, options);
    let correlation = crate::run_options::correlation_value(Some(options), &context);
    let mut envelope = Map::new();
    envelope.insert("event".to_owned(), Value::String("tool.call".to_owned()));
    envelope.insert("call_id".to_owned(), Value::String(ctx.call_id.clone()));
    envelope.insert("name".to_owned(), Value::String(ctx.name.clone()));
    envelope.insert("parameters".to_owned(), ctx.arguments.clone());
    envelope.insert("correlation".to_owned(), correlation.clone());
    if let Value::Object(fields) = correlation {
        for (key, value) in fields {
            envelope.entry(key).or_insert(value);
        }
    }
    Value::Object(envelope)
}

#[must_use]
pub fn context_from_tool(ctx: &ToolExecCtx, options: &RunOptions) -> RemoteRunContext {
    RemoteRunContext {
        session_id: ctx.session_id.clone().unwrap_or_default(),
        turn_id: ctx.run_scope.clone(),
        thread_id: ctx.thread_id.clone(),
        run_scope: ctx.run_scope.clone(),
        options: Some(options.clone()),
    }
}

/// Converts a resolved/thrown callback response into the native tool outcome. `ok` describes native
/// delivery only; `result_ok` is preserved verbatim as the host's boolean verdict.
#[must_use]
pub fn tool_outcome_from_response(response: Value, duration_ms: u64) -> ToolExecOutcome {
    tool_outcome_from_response_named(response, duration_ms, "")
}

fn tool_outcome_from_response_named(
    response: Value,
    duration_ms: u64,
    name: &str,
) -> ToolExecOutcome {
    fn failure(message: impl Into<String>, duration_ms: u64) -> ToolExecOutcome {
        let message = message.into();
        ToolExecOutcome {
            ok: false,
            content: message.clone(),
            panels: None,
            media: None,
            attachments: Vec::new(),
            error: Some(message),
            duration_ms,
            result_ok: None,
        }
    }

    if !response.is_object() {
        return failure(
            "Remote callback response must be a JSON object.",
            duration_ms,
        );
    }

    // A thrown host failure is distinct from a resolved value. The latter carries the raw Storyline
    // verdict separately from native delivery and must not be reclassified as a thrown error.
    if let Some(error) = response.get("error").filter(|error| !error.is_null()) {
        return failure(error_text(error), duration_ms);
    }

    let Some(result_ok) = response.get("result_ok").and_then(Value::as_bool) else {
        return failure("Remote callback result_ok must be a boolean.", duration_ms);
    };
    let Some(value) = response.get("value").cloned() else {
        return failure(
            "Remote callback response must contain value or error.",
            duration_ms,
        );
    };

    // Remote calls bypass ToolRegistry::execute, so apply the same media download-profile gate
    // before the native result commit. The raw Storyline verdict remains independent of this
    // native refusal, exactly as it is for an oversized result document.
    // The cap gate runs first (including its established malformed-envelope sentence), then the
    // native attachment grammar validates every decoded marker/id/name/MIME/base64/signature/size.
    // Both refusals fail the native call while preserving the host's independent result_ok verdict.
    let media_refusal = crate::tools::result::tool_media_cap_refusal(&value)
        .or_else(|| crate::tools::result::tool_media_grammar_refusal(&value));
    if let Some(message) = media_refusal {
        let mut outcome = if name.is_empty() {
            failure(message, duration_ms)
        } else {
            crate::tools::result::failed_outcome(name, &message, std::time::Instant::now())
        };
        outcome.duration_ms = duration_ms;
        outcome.result_ok = Some(result_ok);
        return outcome;
    }

    // Use the native delivery boundary for nulls, the 32 KiB cap, __toolMedia/__toolUi panels and
    // attachments. Only the measured span and the independent raw verdict are added afterwards.
    let mut outcome = crate::tools::result::completed_outcome_with_budget(
        value,
        std::time::Instant::now(),
        crate::contract::MODEL_TOOL_RESULT_BUDGET_BYTES,
    );
    outcome.duration_ms = duration_ms;
    outcome.result_ok = Some(result_ok);
    outcome
}

fn error_text(error: &Value) -> String {
    match error {
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

/// One name-keyed declaration projection shared by the decorator and the turn's live-ledger path.
/// Later native rows replace earlier duplicates; an explicit remote row replaces an ordinary native
/// row (including Storyline's `delegate`), while reserved native controls always keep native ownership.
#[must_use]
pub fn project_declarations(native: Vec<ToolDecl>, options: &RunOptions) -> Vec<ToolDecl> {
    let mut projected: Vec<ToolDecl> = Vec::new();

    for declaration in native {
        if let Some(existing) = projected
            .iter_mut()
            .find(|existing| existing.name == declaration.name)
        {
            *existing = declaration;
        } else {
            projected.push(declaration);
        }
    }

    for declaration in &options.remote_tools {
        // These three doors belong to the native control plane. In particular, a remote row cannot
        // accidentally replace toolCancel/threadFork/threadSend with an HTTP declaration.
        if RunOptions::is_native_control(&declaration.name) {
            continue;
        }

        if let Some(existing) = projected
            .iter_mut()
            .find(|existing| existing.name == declaration.name)
        {
            *existing = declaration.clone();
        } else {
            projected.push(declaration.clone());
        }
    }

    projected
        .into_iter()
        .filter(|declaration| options.allows(&declaration.name))
        .collect()
}

/// ToolRuntime decorator installed per native turn. The snapshot is cloned into this decorator and
/// is never mutated by `toolRequest`, session switches, or CreatedTool persistence.
pub struct RemoteToolRuntime {
    native: Arc<dyn ToolRuntime>,
    callback: Option<RemoteCallbackTransport>,
    options: RunOptions,
}

impl RemoteToolRuntime {
    #[must_use]
    pub fn new(
        native: Arc<dyn ToolRuntime>,
        callback: Option<RemoteCallbackConfig>,
        options: RunOptions,
    ) -> Self {
        Self {
            native,
            callback: callback.map(RemoteCallbackTransport::new),
            options,
        }
    }

    fn remote_declaration(&self, name: &str) -> Option<&ToolDecl> {
        if RunOptions::is_native_control(name) {
            return None;
        }

        self.options
            .remote_tools
            .iter()
            .find(|declaration| declaration.name == name)
    }

    fn refused(_name: &str, message: String) -> ToolExecOutcome {
        ToolExecOutcome {
            ok: false,
            content: message.clone(),
            panels: None,
            media: None,
            attachments: Vec::new(),
            error: Some(message),
            duration_ms: 0,
            result_ok: None,
        }
    }
}

impl ToolRuntime for RemoteToolRuntime {
    fn declarations(&self, policy: &ToolPolicy) -> Vec<ToolDecl> {
        project_declarations(self.native.declarations(policy), &self.options)
    }

    fn summaries(&self) -> Vec<crate::contract::ToolSummary> {
        self.native.summaries()
    }

    fn catalogue_summaries(&self) -> Vec<crate::contract::ToolSummary> {
        self.native.catalogue_summaries()
    }

    fn detail(&self, name: &str) -> Option<crate::contract::ToolDetail> {
        self.native.detail(name)
    }

    fn globally_enabled(&self, name: &str) -> bool {
        self.native.globally_enabled(name)
    }

    fn is_registered(&self, name: &str) -> bool {
        self.remote_declaration(name).is_some() || self.native.is_registered(name)
    }

    fn configured_core_names(&self, subagents: &[String]) -> Vec<String> {
        self.native.configured_core_names(subagents)
    }

    fn execute(&self, mut ctx: ToolExecCtx) -> BoxFuture<'static, ToolExecOutcome> {
        let callback = self.callback.clone();
        let snapshot = self.options.clone();
        let native = Arc::clone(&self.native);

        Box::pin(async move {
            // A steer may replace the immutable carrier while this run is alive. Prefer the call's
            // current carrier over the decorator's construction snapshot; ordinary runs are unchanged.
            let options = ctx.run_options.clone().unwrap_or_else(|| snapshot.clone());
            let is_remote = !RunOptions::is_native_control(&ctx.name)
                && options
                    .remote_tools
                    .iter()
                    .any(|declaration| declaration.name == ctx.name);

            ctx.run_options = Some(options.clone());

            // The scope gate precedes native dispatch as well as remote dispatch: an opted-out
            // control must refuse a guessed call instead of reaching the native registry.
            if !options.allows(&ctx.name) {
                return Self::refused(&ctx.name, options.scope_refusal(&ctx.name));
            }

            // Reserved native doors never become HTTP tools, even when a remote declaration collides.
            if RunOptions::is_native_control(&ctx.name) {
                return native.execute(ctx).await;
            }
            if !is_remote {
                return native.execute(ctx).await;
            }

            let Some(callback) = callback else {
                return Self::refused(
                    &ctx.name,
                    "The native remote callback bridge is not configured.".to_owned(),
                );
            };
            let started = std::time::Instant::now();
            let body = tool_request_value(&ctx, &options);
            let response = callback.post_json(&body, Some(ctx.signal.clone())).await;
            let duration_ms = started.elapsed().as_millis() as u64;

            match response {
                Ok(response) => tool_outcome_from_response_named(response, duration_ms, &ctx.name),
                Err(message) => Self::refused(&ctx.name, message),
            }
        })
    }
}

/// Wraps a turn runtime only when a host carrier is present. With no run options the exact native
/// Arc is retained, preserving all existing consumers and allocation behavior.
#[must_use]
pub fn decorate_runtime(
    native: Arc<dyn ToolRuntime>,
    callback: Option<RemoteCallbackConfig>,
    options: Option<RunOptions>,
) -> Arc<dyn ToolRuntime> {
    match options {
        Some(options) => Arc::new(RemoteToolRuntime::new(native, callback, options)),
        None => native,
    }
}

/// Creates an envelope shared by the lifecycle plugin. `request` and `result` are separate JSON
/// objects; correlation is nested and flattened for loopback consumers.
#[must_use]
pub fn lifecycle_envelope(
    event: &str,
    options: Option<&RunOptions>,
    context: &RemoteRunContext,
    request: Value,
    result: Option<Value>,
) -> Value {
    let correlation = crate::run_options::correlation_value(options, context);
    let mut envelope = Map::new();
    envelope.insert("event".to_owned(), Value::String(event.to_owned()));
    envelope.insert("correlation".to_owned(), correlation.clone());
    envelope.insert("request".to_owned(), request);
    if let Some(result) = result {
        envelope.insert("result".to_owned(), result);
    }
    if let Value::Object(fields) = correlation {
        for (key, value) in fields {
            envelope.entry(key).or_insert(value);
        }
    }
    Value::Object(envelope)
}

/// Parses the loopback Critic's `turn.before` response into native channels.
///
/// The canonical success envelope is `{ok:true, result:{decision, reason?, transcript?}}`; the
/// equivalent top-level `{ok:true, decision, reason?, transcript?}` form is accepted as well. A
/// transcript-only success (`transcript` or the `messages` alias) contributes messages and leaves
/// `decision` absent. `continue`, `pause`, and `stop` keep that transcript channel independent;
/// `replace` is the only decision that consumes it and therefore requires a non-empty message list.
/// Empty transcripts are no-ops for every other decision. Legacy bare decisions and the historical
/// null/empty acknowledgements remain readable, but every present `ok` must be boolean and `false`
/// is always a failure—even when `decision` is `continue` or `result` is null. Malformed envelopes,
/// decisions, message lists, host errors, and explicit false verdicts return `None`; the fail-closed
/// plugin registration turns that rejection into a sticky run error rather than a successful no-op
/// or a cleared earlier Stop/Pause.
#[must_use]
pub fn turn_decision_from_response(response: &Value) -> Option<crate::plugin::event::Contribution> {
    use crate::plugin::event::Contribution;
    use crate::plugin::event::decision_of_value;

    fn parse_transcript(
        object: &Map<String, Value>,
    ) -> Result<Option<Vec<crate::contract::HarnessMessage>>, ()> {
        let transcript = object.get("transcript");
        let messages = object.get("messages");
        let value = match (transcript, messages) {
            (Some(left), Some(right)) => {
                // The two wire aliases are independent inputs, not permission to silently discard
                // one. Identical duplicates are harmless; conflicting lists are malformed.
                if left != right {
                    return Err(());
                }
                left
            }
            (Some(value), None) | (None, Some(value)) => value,
            (None, None) => return Ok(None),
        };
        let messages =
            serde_json::from_value::<Vec<crate::contract::HarnessMessage>>(value.clone())
                .map_err(|_| ())?;
        Ok(Some(messages))
    }

    fn combine_transcript(
        outer: Option<Vec<crate::contract::HarnessMessage>>,
        inner: Option<Vec<crate::contract::HarnessMessage>>,
    ) -> Result<Option<Vec<crate::contract::HarnessMessage>>, ()> {
        match (outer, inner) {
            (Some(left), Some(right)) if left != right => Err(()),
            (Some(left), _) | (None, Some(left)) => Ok(Some(left)),
            (None, None) => Ok(None),
        }
    }

    // JavaScript `undefined` crosses HTTP as no body, JSON null, or an empty acknowledgement.
    // These historical forms are true no-ops and never clear an earlier native Stop/Pause.
    if response.is_null() {
        return Some(Contribution::nothing());
    }
    let envelope = response.as_object()?;
    if envelope.is_empty() {
        return Some(Contribution::nothing());
    }

    // A host-thrown error and an explicit false verdict both fail closed before any decision or
    // transcript can be merged. In particular, do not let result:null turn ok:false into a no-op.
    if envelope.get("error").is_some_and(|error| !error.is_null()) {
        return None;
    }
    match envelope.get("ok") {
        Some(Value::Bool(false)) => return None,
        Some(Value::Bool(true)) => {}
        Some(_) => return None,
        None => {}
    }

    // `result` is the canonical nested payload. Null retains the historical no-op/decision-null
    // behavior, while non-object results are malformed rather than silently ignored.
    let payload = match envelope.get("result") {
        None | Some(Value::Null) => envelope,
        // An empty nested result is an acknowledgement only when the outer envelope has no
        // contribution of its own; otherwise the outer decision/transcript remains authoritative.
        Some(Value::Object(result)) if result.is_empty() => envelope,
        Some(Value::Object(result)) => result,
        Some(_) => return None,
    };
    // The nested result has the same fail-closed envelope contract. In particular, a false verdict
    // cannot be hidden behind an outer ok:true or a null result.
    if payload.get("error").is_some_and(|error| !error.is_null()) {
        return None;
    }
    match payload.get("ok") {
        Some(Value::Bool(false)) => return None,
        Some(Value::Bool(true)) => {}
        Some(_) => return None,
        None => {}
    }
    if payload.is_empty() {
        return Some(Contribution::nothing());
    }

    // Transcript fields may ride on either the outer success envelope or its nested result. Merge
    // those sources before parsing the decision so a Continue/Stop cannot silently discard one.
    let envelope_messages = parse_transcript(envelope).ok()?;
    let payload_messages = parse_transcript(payload).ok()?;
    let mut messages = combine_transcript(envelope_messages, payload_messages).ok()?;
    let decision_value = match payload.get("decision") {
        Some(Value::Null) => None,
        Some(decision) => Some(decision.clone()),
        None if payload.contains_key("action") => Some(Value::Object(payload.clone())),
        // A nested result may carry only the transcript while the outer success envelope carries
        // the decision. Preserve that decision instead of silently reducing the response to a
        // transcript-only contribution.
        None => match envelope.get("decision") {
            Some(Value::Null) => None,
            Some(decision) => Some(decision.clone()),
            None if envelope.contains_key("action") => Some(Value::Object(envelope.clone())),
            None => None,
        },
    };

    // A decision object can carry its own transcript too. Merge the two sources without dropping
    // either channel; conflicting duplicate aliases are rejected instead of guessed.
    if let Some(Value::Object(decision_object)) = decision_value.as_ref() {
        // A decision object is not allowed to smuggle a second failure verdict past the envelope
        // checks; false (or a non-boolean ok) is malformed just like it is at either envelope leg.
        if decision_object
            .get("ok")
            .is_some_and(|ok| ok != &Value::Bool(true))
            || decision_object
                .get("error")
                .is_some_and(|error| !error.is_null())
        {
            return None;
        }
        messages = combine_transcript(messages, parse_transcript(decision_object).ok()?).ok()?;
    }

    let Some(decision_value) = decision_value else {
        // A transcript-only response is deliberately NOT sugar for `replace` on this wire bridge:
        // it contributes the request transcript and leaves the native decision channel untouched.
        if let Some(messages) = messages {
            return Some(Contribution::with_transcript(messages));
        }
        if payload
            .keys()
            .all(|key| matches!(key.as_str(), "ok" | "result" | "error" | "decision"))
        {
            return Some(Contribution::nothing());
        }
        return None;
    };

    let mut normalized = match decision_value {
        Value::String(action) => {
            let mut object = Map::new();
            object.insert("action".to_owned(), Value::String(action));
            if let Some(reason) = payload.get("reason").or_else(|| envelope.get("reason")) {
                object.insert("reason".to_owned(), reason.clone());
            }
            Value::Object(object)
        }
        other => other,
    };
    if let Value::Object(object) = &mut normalized
        && !object.contains_key("reason")
        && let Some(reason) = envelope.get("reason")
    {
        object.insert("reason".to_owned(), reason.clone());
    }

    // `replace` reads the native transcript field. Supply the independently parsed outer/messages
    // contribution when the decision itself omitted it; Continue/Stop/Pause never lose their own
    // transcript because it is attached to the contribution below instead of the decision object.
    if let Value::Object(object) = &mut normalized
        && object.get("action").and_then(Value::as_str) == Some("replace")
        && let Some(messages) = messages.as_ref()
        && !messages.is_empty()
        && let Ok(value) = serde_json::to_value(messages)
    {
        object.insert("transcript".to_owned(), value);
    }

    let decision = decision_of_value(&normalized)?;
    if matches!(decision, crate::plugin::event::TurnDecision::Replace { .. }) {
        return Some(Contribution::with_decision(decision));
    }

    Some(Contribution {
        transcript: messages.filter(|messages| !messages.is_empty()),
        decision: Some(decision),
        invalid_decision: None,
        error: None,
    })
}
