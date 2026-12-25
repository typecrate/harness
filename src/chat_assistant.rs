//! The standalone `/v1/chat-assistant` compatibility facade.
//!
//! This module is the Rust translation layer between the public chat conversation vocabulary and
//! the existing `/v1/harness` dispatcher. It deliberately has no listener or route-table edit:
//! A6 mounts [`handle`] (or calls [`handle_request`] directly) with a [`ChatAssistantMount`]. The
//! mount carries the chat database root and the ACTUAL bound port; health is answered before the
//! first runtime lookup, so a corrupt store cannot hide the service identity.
//!
//! Every data operation prepares the chat provider profile on a cold root and is then delegated
//! directly to the one existing `api::handle_request` dispatcher. The sample routes therefore
//! reuse the existing preview engine, store, validation and SSE abort token. Only the public
//! projection lives here: session/thread addresses become
//! `conversation_id`, and the facade never creates or deletes conversations itself.
//!
//! Mount contract for A6:
//! ```text
//! let mount = ChatAssistantMount::new(chat_root, listener.local_addr()?.port());
//! Router::new()
//!     .route("/v1/chat-assistant", any(chat_assistant::handle))
//!     .route("/v1/chat-assistant/{*rest}", any(chat_assistant::handle))
//!     .with_state(mount)
//! ```
//! `is_chat_assistant_path` is available to adapters that must decline paths outside this
//! namespace. The module applies the chat CORS/PNA/expose policy and answers OPTIONS preflights;
//! a host's outer CORS layer may replace those headers with its equivalent wildcard policy.

use std::cmp::Ordering;
use std::collections::{HashSet, VecDeque};
use std::path::PathBuf;
use std::pin::Pin;
use std::task::{Context, Poll};

use axum::body::{Body, Bytes};
use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use futures_util::Stream;
use http_body_util::BodyExt;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::api;
use crate::contract;
use crate::error::ApiError;
use crate::events;
use crate::ports::Query;
use crate::runtime::{self, RuntimeRoot};
use crate::server;

// ---------------------------------------------------------------------------
// Public identity and mount context
// ---------------------------------------------------------------------------

/// The public root. It is intentionally distinct from the internal `/v1/harness` mount.
pub const CHAT_ASSISTANT_ROOT: &str = "/v1/chat-assistant";
/// The fixed service identity reported by `/health`.
pub const CHAT_ASSISTANT_SERVICE_NAME: &str = "noobscript-chat-assistant";
/// The public API version.
pub const CHAT_ASSISTANT_API_VERSION: &str = "v1";
/// The harness preset which owns a public conversation.
pub const CHAT_PRESET_NAME: &str = "chat";
/// Maximum roster pages walked while resolving one sample thread.
pub const CHAT_ASSISTANT_MAX_PAGES: usize = 500;
/// Internal roster page size, matching the TypeScript facade's guard.
pub const CHAT_ASSISTANT_THREAD_PAGE_SIZE: u64 = 100;
/// Prefix of the implicit per-agent conversation used when no host row exists.
pub const CHAT_ASSISTANT_ENTRY_THREAD_PREFIX: &str = "agent:";

/// Deployment identity needed to build the early health document.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChatAssistantHealthIdentity {
    /// The port read back from the bound listener, never a requested port of zero.
    pub port: u16,
    /// The serving process epoch, identical to `X-Harness-Epoch`.
    pub epoch: String,
}

/// Build the exact six-field health identity. There is deliberately no revision member.
#[must_use]
pub fn chat_assistant_health_of(identity: ChatAssistantHealthIdentity) -> Value {
    json!({
        "ok": true,
        "service": CHAT_ASSISTANT_SERVICE_NAME,
        "api_version": CHAT_ASSISTANT_API_VERSION,
        "api_root": CHAT_ASSISTANT_ROOT,
        "port": identity.port,
        "epoch": identity.epoch,
    })
}

/// The two facts A6 must supply when mounting the facade.
///
/// `database_root` selects the existing chat runtime/store; `port` is the actual bound listener
/// port. No provider credential or second session store is carried here.
#[derive(Debug, Clone)]
pub struct ChatAssistantMount {
    /// The naming hint retained for compatibility with existing embedders. Memory roots use a
    /// unique logical identity here; durable roots keep their original path unchanged.
    pub database_root: PathBuf,
    pub port: u16,
}

impl ChatAssistantMount {
    #[must_use]
    pub fn new(database_root: impl Into<RuntimeRoot>, port: u16) -> Self {
        Self {
            database_root: database_root.into().into_path(),
            port,
        }
    }

    /// Health is pure identity work and does not call `runtime_for` or touch the store.
    #[must_use]
    pub fn health_document(&self) -> Value {
        chat_assistant_health_of(ChatAssistantHealthIdentity {
            port: self.port,
            epoch: events::process_epoch().to_owned(),
        })
    }
}

/// Boundary-safe namespace test for adapters which decline foreign paths before dispatch.
#[must_use]
pub fn is_chat_assistant_path(pathname: &str) -> bool {
    pathname == CHAT_ASSISTANT_ROOT || pathname.starts_with(&format!("{CHAT_ASSISTANT_ROOT}/"))
}

// ---------------------------------------------------------------------------
// Public thread projection and deterministic ranking
// ---------------------------------------------------------------------------

/// The roster fields the facade reads. Missing optional fields are legal for older projections.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ChatThreadRow {
    pub id: String,
    pub origin: Option<String>,
    pub status: Option<String>,
    pub sequence: Option<u64>,
    pub agent: Option<String>,
    pub message_count: Option<u64>,
    pub chars: Option<u64>,
    pub has_transcript: Option<bool>,
    pub transcript_state: Option<String>,
    pub transcript_error: Option<String>,
}

fn is_host(row: &ChatThreadRow) -> bool {
    row.origin.as_deref() != Some("agent")
}

fn is_readable(row: &ChatThreadRow) -> bool {
    is_host(row) && row.transcript_state.as_deref() != Some("unreadable")
}

fn status_rank(row: &ChatThreadRow) -> u8 {
    match row.status.as_deref() {
        Some("idle" | "running") => 0,
        _ => 1,
    }
}

fn transcript_rank(row: &ChatThreadRow) -> u8 {
    u8::from(row.has_transcript != Some(true))
}

fn message_rank(row: &ChatThreadRow) -> u8 {
    u8::from(row.message_count.unwrap_or(0) == 0)
}

/// Compare rows in the public priority order: live status, transcript richness, message count,
/// characters, sequence (newest first), then id ascending. The input is never mutated.
fn compare_chat_threads(left: &ChatThreadRow, right: &ChatThreadRow) -> Ordering {
    status_rank(left)
        .cmp(&status_rank(right))
        .then_with(|| transcript_rank(left).cmp(&transcript_rank(right)))
        .then_with(|| message_rank(left).cmp(&message_rank(right)))
        .then_with(|| {
            right
                .message_count
                .unwrap_or(0)
                .cmp(&left.message_count.unwrap_or(0))
        })
        .then_with(|| right.chars.unwrap_or(0).cmp(&left.chars.unwrap_or(0)))
        .then_with(|| right.sequence.unwrap_or(0).cmp(&left.sequence.unwrap_or(0)))
        .then_with(|| left.id.cmp(&right.id))
}

/// Select the readable host row a sample must use, or `None` when only agent/unreadable rows exist.
#[must_use]
pub fn select_chat_thread(threads: &[ChatThreadRow]) -> Option<&ChatThreadRow> {
    threads
        .iter()
        .filter(|row| is_readable(row))
        .min_by(|left, right| compare_chat_threads(left, right))
}

/// Return unreadable host rows, which may justify a 422 but never an entry fallback.
#[must_use]
pub fn unreadable_chat_threads(threads: &[ChatThreadRow]) -> Vec<ChatThreadRow> {
    threads
        .iter()
        .filter(|row| is_host(row) && row.transcript_state.as_deref() == Some("unreadable"))
        .cloned()
        .collect()
}

// ---------------------------------------------------------------------------
// CORS and response envelopes
// ---------------------------------------------------------------------------

const CORS_ALLOW_METHODS: &str = "GET, HEAD, POST, PATCH, PUT, DELETE, OPTIONS";
const PRIVATE_NETWORK_ALLOW_HEADER: &str = "access-control-allow-private-network";

/// Apply the unrestricted chat policy to an actual response. The epoch/revision expose list is
/// shared with the harness even though this facade itself stamps only the epoch.
pub fn apply_cors_headers(response: &mut Response) {
    let headers = response.headers_mut();
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_ORIGIN,
        HeaderValue::from_static("*"),
    );
    headers.insert(
        HeaderName::from_static(PRIVATE_NETWORK_ALLOW_HEADER),
        HeaderValue::from_static("true"),
    );
    headers.insert(
        header::ACCESS_CONTROL_EXPOSE_HEADERS,
        HeaderValue::from_static(server::HARNESS_EXPOSE_HEADERS),
    );
    headers.remove(header::ACCESS_CONTROL_ALLOW_CREDENTIALS);
}

/// TypeScript's preflight predicate: every OPTIONS request in this namespace is answered early.
#[must_use]
pub fn is_cors_preflight(request: &Request) -> bool {
    request.method() == Method::OPTIONS
}

fn valid_header_name_token(raw: &str) -> bool {
    !raw.is_empty()
        && raw.bytes().all(|byte| {
            byte.is_ascii_alphanumeric()
                || matches!(
                    byte,
                    b'!' | b'#'
                        | b'$'
                        | b'%'
                        | b'&'
                        | b'\''
                        | b'*'
                        | b'+'
                        | b'-'
                        | b'.'
                        | b'^'
                        | b'_'
                        | b'`'
                        | b'|'
                        | b'~'
                )
        })
}

/// Echo legal requested header names in request order, falling back to `*` for an absent or
/// malformed list. This is the standalone chat preflight contract; no `Vary` header is invented.
#[must_use]
pub fn requested_cors_headers(headers: &HeaderMap) -> String {
    let Some(raw) = headers
        .get(header::ACCESS_CONTROL_REQUEST_HEADERS)
        .and_then(|value| value.to_str().ok())
    else {
        return "*".to_owned();
    };

    let names: Vec<&str> = raw
        .split(',')
        .map(str::trim)
        .filter(|name| valid_header_name_token(name))
        .collect();

    if names.is_empty() {
        "*".to_owned()
    } else {
        names.join(", ")
    }
}

/// Answer one facade preflight with the fixed method union and validated requested headers.
#[must_use]
pub fn answer_cors_preflight(headers: &HeaderMap) -> Response {
    let mut response = StatusCode::NO_CONTENT.into_response();
    apply_cors_headers(&mut response);
    response.headers_mut().insert(
        header::ACCESS_CONTROL_ALLOW_METHODS,
        HeaderValue::from_static(CORS_ALLOW_METHODS),
    );
    if let Ok(value) = HeaderValue::from_str(&requested_cors_headers(headers)) {
        response
            .headers_mut()
            .insert(header::ACCESS_CONTROL_ALLOW_HEADERS, value);
    }
    response
}

fn json_response(status: u16, body: Value) -> Response {
    let text = serde_json::to_string(&body).unwrap_or_else(|_| "{}".to_owned());

    Response::builder()
        .status(StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR))
        .header(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json; charset=utf-8"),
        )
        .header(header::CACHE_CONTROL, HeaderValue::from_static("no-store"))
        .header(header::CONTENT_LENGTH, text.len().to_string())
        .body(Body::from(text))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

fn error_response(error: &ApiError) -> Response {
    json_response(
        error.status,
        json!({ "error": { "message": error.message.clone() } }),
    )
}

/// Stamp the facade's one contract header on every JSON/SSE result, including early errors.
/// `X-Harness-Revision` belongs to the internal harness and is deliberately not re-exported.
fn finalize_response(mut response: Response) -> Response {
    if let Ok(epoch) = HeaderValue::from_str(events::process_epoch()) {
        response
            .headers_mut()
            .insert(contract::HARNESS_EPOCH_HEADER, epoch);
    }
    response
        .headers_mut()
        .remove(contract::HARNESS_REVISION_HEADER);
    apply_cors_headers(&mut response);
    response
}

// ---------------------------------------------------------------------------
// Internal dispatcher delegation
// ---------------------------------------------------------------------------

fn encode_component(raw: &str) -> String {
    let mut encoded = String::with_capacity(raw.len());

    for byte in raw.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            encoded.push(char::from(byte));
        } else {
            use std::fmt::Write as _;
            let _ = write!(encoded, "%{byte:02X}");
        }
    }

    encoded
}

/// `encodeURIComponent` leaves these additional punctuation characters unescaped. Keeping them
/// verbatim makes re-delegated ids round-trip through the dispatcher's percent decoder.
fn encode_path_segment(raw: &str) -> String {
    let mut encoded = String::with_capacity(raw.len());

    for byte in raw.bytes() {
        if byte.is_ascii_alphanumeric()
            || matches!(
                byte,
                b'-' | b'_' | b'.' | b'~' | b'!' | b'\'' | b'(' | b')' | b'*'
            )
        {
            encoded.push(char::from(byte));
        } else {
            use std::fmt::Write as _;
            let _ = write!(encoded, "%{byte:02X}");
        }
    }

    encoded
}

fn session_path(id: &str, suffix: &str) -> String {
    format!(
        "{}/sessions/{}{}",
        contract::HARNESS_API_ROOT,
        encode_path_segment(id),
        suffix
    )
}

async fn harness_raw(
    mount: &ChatAssistantMount,
    method: &str,
    path: String,
    query: Option<String>,
    body: Option<Value>,
) -> Result<Response, ApiError> {
    let method = Method::from_bytes(method.as_bytes())
        .map_err(|error| ApiError::internal(format!("Invalid internal method: {error}")))?;
    let uri = match query {
        Some(query) if !query.is_empty() => format!("{path}?{query}"),
        _ => path,
    };
    let mut builder = Request::builder().method(method).uri(uri);
    let body = if let Some(body) = body {
        builder = builder.header(header::CONTENT_TYPE, "application/json");
        Body::from(
            serde_json::to_vec(&body).map_err(|error| ApiError::internal(error.to_string()))?,
        )
    } else {
        Body::empty()
    };
    let request = builder
        .body(body)
        .map_err(|error| ApiError::internal(error.to_string()))?;

    // Prepare the chat profile only on a cold root. Once the runtime exists, delegate directly to
    // the one dispatcher without re-reading provider environment or constructing another engine.
    if runtime::cached_runtime(&mount.database_root).is_none() {
        server::prepare_chat_runtime(&mount.database_root)?;
    }
    Ok(api::handle_request(mount.database_root.clone(), request).await)
}

fn is_sse(response: &Response) -> bool {
    response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.to_ascii_lowercase().contains("text/event-stream"))
}

async fn decode_json_response(response: Response) -> Result<(u16, Value), ApiError> {
    if is_sse(&response) {
        return Err(ApiError::internal(
            "The chat-assistant facade received an unexpected stream response.",
        ));
    }

    let status = response.status().as_u16();
    let collected = response.into_body().collect().await.map_err(|error| {
        ApiError::internal(format!("The internal response could not be read: {error}"))
    })?;
    let bytes = collected.to_bytes();
    let body = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap_or(Value::Null)
    };

    Ok((status, body))
}

fn envelope_message(body: &Value) -> String {
    if let Some(record) = body.as_object() {
        if let Some(error) = record.get("error") {
            if let Some(message) = error
                .as_object()
                .and_then(|error| error.get("message"))
                .and_then(Value::as_str)
            {
                if !message.is_empty() {
                    return message.to_owned();
                }
            }
            if let Some(message) = error.as_str().filter(|message| !message.is_empty()) {
                return message.to_owned();
            }
        }
        if let Some(message) = record
            .get("message")
            .and_then(Value::as_str)
            .filter(|message| !message.is_empty())
        {
            return message.to_owned();
        }
    }

    "The chat-assistant service failed.".to_owned()
}

fn ensure_success(status: u16, body: &Value) -> Result<(), ApiError> {
    if (200..300).contains(&status) {
        Ok(())
    } else {
        Err(ApiError::new(status, envelope_message(body)))
    }
}

async fn harness_json_status(
    mount: &ChatAssistantMount,
    method: &str,
    path: String,
    query: Option<String>,
    body: Option<Value>,
) -> Result<(u16, Value), ApiError> {
    let response = harness_raw(mount, method, path, query, body).await?;
    decode_json_response(response).await
}

async fn harness_json(
    mount: &ChatAssistantMount,
    method: &str,
    path: String,
    query: Option<String>,
    body: Option<Value>,
) -> Result<Value, ApiError> {
    let (status, body) = harness_json_status(mount, method, path, query, body).await?;
    ensure_success(status, &body)?;
    Ok(body)
}

async fn harness_stream(
    mount: &ChatAssistantMount,
    path: String,
    body: Value,
) -> Result<Response, ApiError> {
    let response = harness_raw(mount, "POST", path, None, Some(body)).await?;

    if is_sse(&response) {
        return Ok(response);
    }

    let (status, body) = decode_json_response(response).await?;
    if !(200..300).contains(&status) {
        return Err(ApiError::new(status, envelope_message(&body)));
    }

    Err(ApiError::internal(
        "The chat-assistant facade received an unexpected JSON response.",
    ))
}

// ---------------------------------------------------------------------------
// Conversation projections and route operations
// ---------------------------------------------------------------------------

fn conversation_of(session: &Value) -> Option<Value> {
    let id = session.get("id")?.as_str()?;
    let model = session.get("model")?.as_str()?;
    let status = session.get("status")?.as_str()?;
    let created_at = session.get("created_at")?.as_u64()?;
    let updated_at = session.get("updated_at")?.as_u64()?;
    let turn_count = session.get("turn_count")?.as_u64()?;
    let thread_count = session.get("thread_count")?.as_u64()?;
    let title = session
        .get("title")
        .and_then(Value::as_str)
        .filter(|title| !title.trim().is_empty());
    let mut conversation = Map::new();
    conversation.insert("id".to_owned(), json!(id));
    if let Some(title) = title {
        conversation.insert("title".to_owned(), json!(title));
    }
    conversation.insert("model".to_owned(), json!(model));
    conversation.insert("status".to_owned(), json!(status));
    conversation.insert("created_at".to_owned(), json!(created_at));
    conversation.insert("updated_at".to_owned(), json!(updated_at));
    conversation.insert("turn_count".to_owned(), json!(turn_count));
    conversation.insert("thread_count".to_owned(), json!(thread_count));
    Some(Value::Object(conversation))
}

fn unknown_conversation(id: &str) -> ApiError {
    ApiError::not_found(format!("Unknown chat-assistant conversation \"{id}\"."))
}

async fn chat_session_of(mount: &ChatAssistantMount, id: &str) -> Result<Option<Value>, ApiError> {
    let (status, body) =
        harness_json_status(mount, "GET", session_path(id, ""), None, None).await?;

    if status == 404 {
        return Ok(None);
    }
    ensure_success(status, &body)?;

    let session = body.get("session").cloned().unwrap_or(Value::Null);
    if session.get("harness").and_then(Value::as_str) != Some(CHAT_PRESET_NAME) {
        return Ok(None);
    }

    Ok(Some(session))
}

async fn require_chat_session(mount: &ChatAssistantMount, id: &str) -> Result<Value, ApiError> {
    chat_session_of(mount, id)
        .await?
        .ok_or_else(|| unknown_conversation(id))
}

async fn list_conversations(
    mount: &ChatAssistantMount,
    query: &Query,
) -> Result<Response, ApiError> {
    let mut forwarded = vec!["harness=chat".to_owned()];
    for key in ["limit", "cursor"] {
        if let Some(value) = query.get(key) {
            forwarded.push(format!("{key}={}", encode_component(value)));
        }
    }

    let page = harness_json(
        mount,
        "GET",
        format!("{}/sessions", contract::HARNESS_API_ROOT),
        Some(forwarded.join("&")),
        None,
    )
    .await?;
    let items = page.get("items").and_then(Value::as_array).ok_or_else(|| {
        ApiError::internal("The chat-assistant service returned an invalid conversation page.")
    })?;
    let mut projected = Vec::with_capacity(items.len());
    for item in items {
        let conversation = conversation_of(item).ok_or_else(|| {
            ApiError::internal("The chat-assistant service returned an invalid conversation page.")
        })?;
        projected.push(conversation);
    }

    let mut body = Map::new();
    body.insert("items".to_owned(), Value::Array(projected));
    body.insert(
        "next_cursor".to_owned(),
        page.get("next_cursor").cloned().unwrap_or(Value::Null),
    );
    body.insert(
        "limit".to_owned(),
        page.get("limit").cloned().unwrap_or(Value::Null),
    );
    body.insert(
        "observed_at".to_owned(),
        page.get("observed_at").cloned().unwrap_or(Value::Null),
    );
    body.insert(
        "revision".to_owned(),
        page.get("revision").cloned().unwrap_or(Value::Null),
    );

    Ok(json_response(200, Value::Object(body)))
}

async fn get_conversation(mount: &ChatAssistantMount, id: &str) -> Result<Response, ApiError> {
    let session = require_chat_session(mount, id).await?;
    let conversation = conversation_of(&session).ok_or_else(|| {
        ApiError::internal("The chat-assistant service returned an invalid conversation response.")
    })?;
    Ok(json_response(200, json!({ "conversation": conversation })))
}

async fn object_body(reader: &mut api::BodyReader) -> Result<Map<String, Value>, ApiError> {
    let value = reader.read().await?;
    contract::require_object(&value).cloned()
}

async fn patch_conversation(
    mount: &ChatAssistantMount,
    id: &str,
    reader: &mut api::BodyReader,
) -> Result<Response, ApiError> {
    let body = object_body(reader).await?;
    api::require_body_fields(&body, &["model"])?;
    let model = match body.get("model") {
        Some(Value::String(model)) if !model.trim().is_empty() => model.trim().to_owned(),
        _ => {
            return Err(ApiError::bad_request(
                "\"model\" must be a non-empty string.",
            ));
        }
    };

    require_chat_session(mount, id).await?;
    let definition =
        harness_json(mount, "GET", session_path(id, "/definition"), None, None).await?;
    let entry = definition
        .pointer("/definition/entry")
        .and_then(Value::as_str)
        .filter(|entry| !entry.trim().is_empty())
        .ok_or_else(|| ApiError::new(422, "This conversation does not name a valid entry agent."))?
        .to_owned();
    // The public `model` is persisted through the existing session PATCH, keyed by the frozen
    // definition's entry agent rather than by a hardcoded chat member name.
    let mut agent_models = Map::new();
    agent_models.insert(entry, json!(model));
    let patched = harness_json(
        mount,
        "PATCH",
        session_path(id, ""),
        None,
        Some(json!({ "agent_models": Value::Object(agent_models) })),
    )
    .await?;
    let session = patched.get("session").cloned().unwrap_or(Value::Null);
    let conversation = conversation_of(&session).ok_or_else(|| {
        ApiError::internal("The chat-assistant service returned an invalid conversation response.")
    })?;

    Ok(json_response(200, json!({ "conversation": conversation })))
}

async fn list_models(mount: &ChatAssistantMount) -> Result<Response, ApiError> {
    let models = harness_json(
        mount,
        "POST",
        format!("{}/models", contract::HARNESS_API_ROOT),
        None,
        Some(json!({})),
    )
    .await?;
    if !models.get("models").is_some_and(Value::is_array)
        || !models.get("observed_at").is_some_and(Value::is_number)
    {
        return Err(ApiError::internal(
            "The chat-assistant service returned an invalid model catalog.",
        ));
    }

    let config = harness_json(
        mount,
        "GET",
        format!("{}/config", contract::HARNESS_API_ROOT),
        None,
        None,
    )
    .await?;
    let default_model = config
        .pointer("/defaults/model")
        .and_then(Value::as_str)
        .filter(|model| !model.trim().is_empty());
    let mut body = Map::new();
    body.insert(
        "models".to_owned(),
        models.get("models").cloned().unwrap_or(Value::Null),
    );
    if let Some(model) = default_model {
        body.insert("default_model".to_owned(), json!(model));
    }
    body.insert(
        "observed_at".to_owned(),
        models.get("observed_at").cloned().unwrap_or(Value::Null),
    );

    Ok(json_response(200, Value::Object(body)))
}

// ---------------------------------------------------------------------------
// Host-thread resolution and sample projection
// ---------------------------------------------------------------------------

async fn read_all_threads(
    mount: &ChatAssistantMount,
    session_id: &str,
) -> Result<Vec<ChatThreadRow>, ApiError> {
    let mut rows = Vec::new();
    let mut seen_ids = HashSet::new();
    let mut seen_cursors = HashSet::new();
    let mut cursor: Option<String> = None;

    for _page in 0..CHAT_ASSISTANT_MAX_PAGES {
        let mut query = format!("limit={CHAT_ASSISTANT_THREAD_PAGE_SIZE}");
        if let Some(cursor) = &cursor {
            query.push_str("&cursor=");
            query.push_str(&encode_component(cursor));
        }
        let page = harness_json(
            mount,
            "GET",
            session_path(session_id, "/threads"),
            Some(query),
            None,
        )
        .await?;
        let items = page.get("items").and_then(Value::as_array).ok_or_else(|| {
            ApiError::internal(
                "The chat-assistant service returned an invalid conversation roster.",
            )
        })?;

        for entry in items {
            let Ok(row) = serde_json::from_value::<ChatThreadRow>(entry.clone()) else {
                continue;
            };
            if row.id.is_empty() || !seen_ids.insert(row.id.clone()) {
                continue;
            }
            rows.push(row);
        }

        let next = page
            .get("next_cursor")
            .and_then(Value::as_str)
            .filter(|cursor| !cursor.is_empty())
            .map(str::to_owned);
        let Some(next) = next else {
            return Ok(rows);
        };
        if !seen_cursors.insert(next.clone()) {
            return Ok(rows);
        }
        cursor = Some(next);
    }

    Err(ApiError::internal(
        "The chat-assistant service returned too many conversation pages.",
    ))
}

/// Materialize the implicit `agent:<entry>` row through the store's own resolver. Rust creates
/// that row lazily (unlike the TypeScript harness's pre-created rows), and the existing sample
/// validator requires its address even when the session has no seed or host rows. This changes no
/// transcript, turn, label-visible host count, or revision; it only supplies the existing implicit
/// conversation identity to the delegated preview route.
fn materialize_entry_thread(
    mount: &ChatAssistantMount,
    session_id: &str,
    entry: &str,
) -> Result<(), ApiError> {
    let active = runtime::cached_runtime(&mount.database_root).ok_or_else(|| {
        ApiError::internal("The chat-assistant service could not resolve its runtime.")
    })?;
    let store = active.store.as_ref();
    let mut inner = store.lock();
    let state = inner
        .session_mut(session_id)
        .ok_or_else(|| store.unknown_session(session_id))?;
    state.resolve_thread(None, entry).map(|_| ())
}

async fn resolve_chat_thread(
    mount: &ChatAssistantMount,
    session_id: &str,
) -> Result<String, ApiError> {
    let threads = read_all_threads(mount, session_id).await?;
    if let Some(selected) = select_chat_thread(&threads) {
        return Ok(selected.id.clone());
    }

    let unreadable = unreadable_chat_threads(&threads);
    if let Some(row) = unreadable.first() {
        let reason = row
            .transcript_error
            .as_deref()
            .map(str::trim)
            .filter(|reason| !reason.is_empty())
            .unwrap_or("transcript state: unreadable");
        return Err(ApiError::new(
            422,
            format!(
                "This conversation has host threads with unreadable transcripts ({reason}); no readable host conversation is available to sample."
            ),
        ));
    }

    // Only a genuinely empty host roster may use the frozen definition's entry agent.
    let definition = harness_json(
        mount,
        "GET",
        session_path(session_id, "/definition"),
        None,
        None,
    )
    .await?;
    let entry = definition
        .pointer("/definition/entry")
        .and_then(Value::as_str)
        .filter(|entry| !entry.trim().is_empty());
    let agents = definition
        .pointer("/definition/agents")
        .and_then(Value::as_array);
    let valid = entry.is_some_and(|entry| {
        agents.is_none_or(|agents| agents.iter().any(|agent| agent.as_str() == Some(entry)))
    });
    if !valid {
        return Err(ApiError::new(
            422,
            "This conversation has no host conversation and its definition does not name a valid entry agent.",
        ));
    }

    let entry = entry.expect("validated entry");
    materialize_entry_thread(mount, session_id, entry)?;
    Ok(format!("{CHAT_ASSISTANT_ENTRY_THREAD_PREFIX}{entry}"))
}

fn sample_request_body(body: &Map<String, Value>, thread_id: &str) -> Value {
    let mut sample = Map::new();
    sample.insert("thread_id".to_owned(), json!(thread_id));
    sample.insert(
        "messages".to_owned(),
        body.get("messages").cloned().unwrap_or(Value::Null),
    );
    if let Some(model) = body.get("model") {
        sample.insert("model".to_owned(), model.clone());
    }
    Value::Object(sample)
}

async fn prepare_sample(
    mount: &ChatAssistantMount,
    id: &str,
    reader: &mut api::BodyReader,
) -> Result<Value, ApiError> {
    let body = object_body(reader).await?;
    api::require_body_fields(&body, &["messages", "model"])?;
    require_chat_session(mount, id).await?;
    let thread_id = resolve_chat_thread(mount, id).await?;
    Ok(sample_request_body(&body, &thread_id))
}

fn sample_message(message: &Value) -> Option<Value> {
    let content = message.get("content")?.as_str()?;
    let mut projected = Map::new();
    projected.insert("content".to_owned(), json!(content));
    if let Some(reasoning) = message.get("reasoning").and_then(Value::as_str) {
        projected.insert("reasoning".to_owned(), json!(reasoning));
    }
    if let Some(model) = message.get("model").and_then(Value::as_str) {
        projected.insert("model".to_owned(), json!(model));
    }
    // JavaScript's `typeof` includes arrays as objects; retain that exact optional-usage rule.
    if let Some(usage) = message
        .get("usage")
        .filter(|usage| usage.is_object() || usage.is_array())
    {
        projected.insert("usage".to_owned(), usage.clone());
    }
    Some(Value::Object(projected))
}

fn sample_result_of(conversation_id: &str, body: &Value) -> Result<Value, ApiError> {
    let message = body
        .get("message")
        .and_then(|message| sample_message(message))
        .ok_or_else(|| {
            ApiError::internal(
                "The chat-assistant service returned an invalid generation response.",
            )
        })?;
    Ok(json!({ "conversation_id": conversation_id, "message": message }))
}

async fn sample_conversation(
    mount: &ChatAssistantMount,
    id: &str,
    reader: &mut api::BodyReader,
) -> Result<Response, ApiError> {
    let request = prepare_sample(mount, id, reader).await?;
    let sampled = harness_json(
        mount,
        "POST",
        session_path(id, "/sample"),
        None,
        Some(request),
    )
    .await?;
    Ok(json_response(200, sample_result_of(id, &sampled)?))
}

/// Project one internal sample frame. Delta/reset/error pass through; `done` drops the internal
/// session/thread addresses and names the public conversation instead.
#[must_use]
pub fn sample_stream_frame_of(conversation_id: &str, frame: &Value) -> Result<Value, ApiError> {
    match frame.get("type").and_then(Value::as_str) {
        Some("delta" | "reset" | "error") => Ok(frame.clone()),
        Some("done") => {
            let result = sample_result_of(conversation_id, frame)?;
            let mut projected = Map::new();
            projected.insert("type".to_owned(), json!("done"));
            if let Value::Object(result) = result {
                projected.extend(result);
            }
            Ok(Value::Object(projected))
        }
        _ => Err(ApiError::internal(
            "The chat-assistant service returned an invalid generation response.",
        )),
    }
}

// ---------------------------------------------------------------------------
// SSE projection without collecting the stream
// ---------------------------------------------------------------------------

struct ProjectSampleStream {
    inner: Pin<Box<dyn Stream<Item = Result<Bytes, axum::Error>> + Send>>,
    buffer: Vec<u8>,
    output: VecDeque<Bytes>,
    conversation_id: String,
    ended: bool,
}

impl ProjectSampleStream {
    fn new(body: Body, conversation_id: String) -> Self {
        Self {
            inner: Box::pin(body.into_data_stream()),
            buffer: Vec::new(),
            output: VecDeque::new(),
            conversation_id,
            ended: false,
        }
    }

    fn project_event(&self, event: Vec<u8>) -> Result<Vec<u8>, axum::Error> {
        if !event.starts_with(b"data: ") || event.len() < 8 {
            return Ok(event);
        }
        let payload_end = event.len().saturating_sub(2);
        let payload = &event[6..payload_end];
        let Ok(frame) = serde_json::from_slice::<Value>(payload) else {
            // Non-JSON SSE comments/data are transported verbatim; the harness producer only emits
            // JSON data frames, so this is a defensive pass-through rather than a new refusal.
            return Ok(event);
        };
        if frame.get("type").and_then(Value::as_str) != Some("done") {
            return Ok(event);
        }

        let projected = sample_stream_frame_of(&self.conversation_id, &frame).map_err(|error| {
            axum::Error::new(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                error.message,
            ))
        })?;
        let payload = serde_json::to_vec(&projected).map_err(|error| {
            axum::Error::new(std::io::Error::new(std::io::ErrorKind::InvalidData, error))
        })?;
        let mut encoded = b"data: ".to_vec();
        encoded.extend_from_slice(&payload);
        encoded.extend_from_slice(b"\n\n");
        Ok(encoded)
    }

    fn drain_complete_events(&mut self) -> Result<(), axum::Error> {
        while let Some(position) = self.buffer.windows(2).position(|window| window == b"\n\n") {
            let event: Vec<u8> = self.buffer.drain(..position + 2).collect();
            let projected = self.project_event(event)?;
            self.output.push_back(Bytes::from(projected));
        }
        Ok(())
    }

    fn finish_buffer(&mut self) -> Result<(), axum::Error> {
        if !self.buffer.is_empty() {
            let event = std::mem::take(&mut self.buffer);
            let projected = self.project_event(event)?;
            self.output.push_back(Bytes::from(projected));
        }
        self.ended = true;
        Ok(())
    }
}

impl Stream for ProjectSampleStream {
    type Item = Result<Bytes, axum::Error>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();

        loop {
            if let Some(frame) = this.output.pop_front() {
                return Poll::Ready(Some(Ok(frame)));
            }
            if this.ended {
                return Poll::Ready(None);
            }

            match this.inner.as_mut().poll_next(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Some(Err(error))) => {
                    this.ended = true;
                    return Poll::Ready(Some(Err(error)));
                }
                Poll::Ready(Some(Ok(bytes))) => {
                    this.buffer.extend_from_slice(&bytes);
                    if let Err(error) = this.drain_complete_events() {
                        this.ended = true;
                        return Poll::Ready(Some(Err(error)));
                    }
                }
                Poll::Ready(None) => {
                    if let Err(error) = this.finish_buffer() {
                        return Poll::Ready(Some(Err(error)));
                    }
                }
            }
        }
    }
}

fn project_sample_stream_response(response: Response, conversation_id: &str) -> Response {
    let (parts, body) = response.into_parts();
    let stream = ProjectSampleStream::new(body, conversation_id.to_owned());
    // Owning the inner BodyDataStream is the abort seam: dropping this response body drops the
    // harness SseBody, whose Drop cancels the preview run's CancellationToken.
    Response::from_parts(parts, Body::from_stream(stream))
}

async fn sample_conversation_stream(
    mount: &ChatAssistantMount,
    id: &str,
    reader: &mut api::BodyReader,
) -> Result<Response, ApiError> {
    let request = prepare_sample(mount, id, reader).await?;
    let response = harness_stream(mount, session_path(id, "/sample/stream"), request).await?;
    Ok(project_sample_stream_response(response, id))
}

// ---------------------------------------------------------------------------
// Public request dispatcher
// ---------------------------------------------------------------------------

fn relative_segments(pathname: &str) -> Option<Vec<String>> {
    if !is_chat_assistant_path(pathname) {
        return None;
    }

    // Reuse the harness decoder (including its malformed-escape fallback) by translating only the
    // mount prefix. The returned segments are the same percent-decoded values as the TS facade.
    let rest = if pathname == CHAT_ASSISTANT_ROOT {
        ""
    } else {
        &pathname[CHAT_ASSISTANT_ROOT.len()..]
    };
    let translated = format!("{}{rest}", contract::HARNESS_API_ROOT);
    api::mount_segments(&translated)
}

fn unknown_route(method: &str, pathname: &str) -> ApiError {
    ApiError::not_found(format!(
        "Unknown chat-assistant route: {method} {pathname}. This server serves the chat-assistant API at {CHAT_ASSISTANT_ROOT}/conversations (the generic harness is {}).",
        contract::HARNESS_API_ROOT
    ))
}

fn method_not_allowed(method: &str, pathname: &str, allowed: &str) -> ApiError {
    ApiError::method_not_allowed(format!("Use {allowed} for {pathname} (got {method})."))
}

/// Resolve the mount for a locally refused route. The service adapter in TypeScript resolves its
/// chat runtime before every non-health dispatch, so a corrupt store wins over a local 404/405;
/// the exact GET /health arm above is the sole early, store-independent exception.
async fn ensure_runtime(mount: &ChatAssistantMount) -> Result<(), ApiError> {
    harness_json(
        mount,
        "GET",
        format!("{}/health", contract::HARNESS_API_ROOT),
        None,
        None,
    )
    .await
    .map(|_| ())
}

async fn local_refusal(mount: &ChatAssistantMount, refusal: ApiError) -> ApiError {
    match ensure_runtime(mount).await {
        Ok(()) => refusal,
        Err(runtime_error) => runtime_error,
    }
}

async fn dispatch(
    mount: &ChatAssistantMount,
    method: &str,
    pathname: &str,
    segments: Option<Vec<String>>,
    query: &Query,
    reader: &mut api::BodyReader,
) -> Result<Response, ApiError> {
    let Some(segments) = segments else {
        return Err(local_refusal(mount, unknown_route(method, pathname)).await);
    };

    // Health is FIRST and store-independent. In particular, no conversation lookup or runtime
    // construction occurs on this arm, even when the supplied database root is corrupt.
    if segments.len() == 1 && segments[0] == "health" {
        if method != "GET" {
            return Err(local_refusal(mount, method_not_allowed(method, pathname, "GET")).await);
        }
        return Ok(json_response(200, mount.health_document()));
    }

    if segments.len() == 1 && segments[0] == "conversations" {
        if method != "GET" {
            return Err(local_refusal(mount, method_not_allowed(method, pathname, "GET")).await);
        }
        return list_conversations(mount, query).await;
    }

    if segments.len() == 1 && segments[0] == "models" {
        if method != "GET" {
            return Err(local_refusal(mount, method_not_allowed(method, pathname, "GET")).await);
        }
        return list_models(mount).await;
    }

    if segments.len() == 2 && segments[0] == "conversations" {
        let id = &segments[1];
        return match method {
            "GET" => get_conversation(mount, id).await,
            "PATCH" => patch_conversation(mount, id, reader).await,
            _ => {
                Err(local_refusal(mount, method_not_allowed(method, pathname, "GET, PATCH")).await)
            }
        };
    }

    if segments.len() == 3 && segments[0] == "conversations" && segments[2] == "sample" {
        if method != "POST" {
            return Err(local_refusal(mount, method_not_allowed(method, pathname, "POST")).await);
        }
        return sample_conversation(mount, &segments[1], reader).await;
    }

    if segments.len() == 4
        && segments[0] == "conversations"
        && segments[2] == "sample"
        && segments[3] == "stream"
    {
        if method != "POST" {
            return Err(local_refusal(mount, method_not_allowed(method, pathname, "POST")).await);
        }
        return sample_conversation_stream(mount, &segments[1], reader).await;
    }

    Err(local_refusal(mount, unknown_route(method, pathname)).await)
}

/// Transport-neutral facade entry point. A6/service adapters can call this with an axum request;
/// the returned response already carries the public JSON/SSE shapes and contract headers.
pub async fn handle_request(mount: &ChatAssistantMount, request: Request) -> Response {
    let (parts, body) = request.into_parts();
    let method = parts.method.as_str().to_ascii_uppercase();
    let pathname = parts.uri.path().to_owned();

    if is_chat_assistant_path(&pathname) && method == "OPTIONS" {
        // Preflight is answered before runtime resolution and before body parsing, like the
        // standalone TypeScript extension. It intentionally carries no epoch/revision header.
        return answer_cors_preflight(&parts.headers);
    }

    let query = api::parse_query(parts.uri.query());
    let segments = relative_segments(&pathname);
    let mut reader = api::BodyReader::pending(body, &parts.headers);
    let result = dispatch(mount, &method, &pathname, segments, &query, &mut reader).await;

    // Early 404/405 responses must still drain an in-flight request body so hyper does not reset
    // the connection instead of delivering the public envelope.
    reader.drain_pending().await;

    match result {
        Ok(response) => finalize_response(response),
        Err(error) => finalize_response(error_response(&error)),
    }
}

/// Axum state adapter for A6's route files. Mount this handler with `ChatAssistantMount` as state.
pub async fn handle(State(mount): State<ChatAssistantMount>, request: Request) -> Response {
    handle_request(&mount, request).await
}
