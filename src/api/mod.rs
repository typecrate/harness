//! The `/v1/harness` dispatcher: route table, request context, body policy, response envelope.
//!
//! TypeScript origin: `src/server/api.ts` - `compilePattern`/`matchRoute` (`:616-687`),
//! `relativeSegments` (`:689-705`), `bodyLimitFor` (`:707-723`), the route table
//! (`:3925-3974`), `dispatch` (`:3980-4028`), the error envelope (`:4030-4064`),
//! `withHeaders`/`json` (`:1224-1233`), and the body/param helpers `queryOf`, `paramOf`,
//! `enumParamOf`, `requireKnownFields`, `requireObjectBody`, `readEmptyBody` (`:455-531`) - plus
//! the transport-side body reading of `src/server/handler.ts` (`readJson`, `:97-137`) and
//! `src/server/service.ts` (`readBoundedBody`, `:357-396`, and the declared-length fast refusal at
//! `:343-349`), because the Rust port has ONE adapter (axum) instead of two.
//!
//! WHAT THIS FILE IS THE SINGLE OWNER OF
//! -------------------------------------
//! 1. **The route table.** `HARNESS_PATH_TEMPLATES` (`shared/harness-api.ts:54-108`) declares
//!    **57** path templates and the `routes` object of `api.ts:6792-6868` declares **79** operations
//!    over them (GET 43 / POST 17 / PATCH 11 / DELETE 7 / PUT 1). This crate mounts **all of them**,
//!    plus four Typecrate knowledge extensions: `ROUTES` below is 61 templates and 83 operations
//!    (GET 44 / POST 20 / PATCH 11 / DELETE 7 / PUT 1), and the held-back set `tests/routes.rs` pins
//!    is EMPTY. The last three to arrive were T27's regenerate + the two sample routes - they needed
//!    the crate's OWN turn engine (the preview-run seam: a history-free sibling brain over
//!    `AgentExecutor`, `store/turns.rs` `preview_turn_input`) plus the SSE writer this module grew
//!    with T27 (`SseStream` / `sse_response`, TS's `createHarnessSseResponse`). The three before
//!    those were the session plugin trio
//!    (`GET .../sessions/{session_id}/plugins`, `GET .../plugins/{plugin_id}` and its PATCH), which
//!    needed the PER-SESSION settings store the contract describes - TS `liveSession(id).plugins`, a
//!    `HarnessPluginSettingsStore` seeded from the process scope at session creation, with its own
//!    revision and a durable commit before the answer (`sessions.ts:2702`
//!    `updateSessionPluginSettings`) - and that store is now `SessionState::plugins`, durable as the
//!    additive `pluginSettings` member of the session record (`src/persistence.rs`).
//!
//!    Earlier gaps that were closed the same way are worth naming for the next reader, because the
//!    reason a route was missing was always "the state behind it does not exist here yet", never a
//!    handler nobody wrote: the session agent PREFIX read answers from the FROZEN harness definition's
//!    `agent_prefixes` plus the session's own preset copy (`src/store/agents.rs` `session_agent_prefix`),
//!    which is what the rank/prefix wire vocabulary made possible, and its write half is the binding
//!    PATCH's `prefix` field (`src/api/session_agents.rs`). What still has no counterpart here is the
//!    in-process brain a live TS session runs - there is no live band to read, so the record is the
//!    authority - and `rank` on the same PATCH body, which needs the contract's `SessionAgentBinding.rank`
//!    projection that no read model here carries yet.
//!
//!    `api.ts:623-625` states why the table is compiled from the GENERATED template strings rather
//!    than typed out by hand: "a route cannot drift from the contract by being typed out by hand
//!    here". The same reason holds here, so `ROUTES` below carries each template verbatim next to its
//!    operations, and the counts above are wire-visible facts pinned by `tests/routes.rs` (table
//!    size, template list, operation list, per-verb split, and the reachability-of-every-operation
//!    rule), so adding an operation on one side without the other moves a pin and names the side.
//! 2. **`Ctx`.** Every handler - this stage's host handlers and T5b's session handlers - has the
//!    one shape `async fn(&mut Ctx) -> ApiResult`. The route table maps a path + verb onto one of
//!    those functions, so adding an operation never changes the dispatch mechanism.
//! 3. **The body policy.** Bodies are read LAZILY, per route, with NO byte cap: the
//!    unrestricted-admission wave removed the per-route `bodyLimitFor` limits (`api.ts:707-723`)
//!    because the deployment is a trusted-LAN, unauthenticated control plane. "A route that
//!    rejects before looking at the body (an unknown id) never consumes it" (`api.ts:4022-4024`)
//!    still holds, and a 405 must not drain a body an adapter may still want (`api.ts:4009`).
//!    Media-type and JSON-shape refusals are preserved; size alone is never refused.
//! 4. **The response envelope.** `{"error":{"message": ...}}` for every failure, and the contract
//!    headers on every JSON response (`api.ts:1224-1230`, `harness-api.ts:15-18`).

use std::collections::BTreeMap;
use std::path::PathBuf;

use axum::body::Body;
use axum::extract::Request;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use http_body_util::BodyExt;
use serde::Serialize;
use serde_json::{Map, Value};

use crate::contract;
use crate::error::ApiError;
use crate::events;
use crate::paging;
use crate::ports::Query;
use crate::runtime::{self, HarnessRuntime};
use crate::stream;

pub mod actions;
pub mod agents;
pub mod background_instances;
pub mod config;
pub mod harnesses;
pub mod knowledge;
pub mod models;
pub mod plugins;
pub mod queue;
/// Wave 1: the record-store bootstrap read (`getSessionRecords`, `api.ts:2736`).
pub mod records;
// T27: the regenerate route + its pure helpers (the prefix projection, the replacement builder,
// the frame error mapper), beside the sample route that shares the projection.
pub mod regenerate;
pub mod root;
pub mod sample;
pub mod session_agents;
pub mod session_tools;
pub mod sessions;
pub mod threads;
pub mod tools;
pub mod transcript;
pub mod turns;
pub mod usage;

// ---------------------------------------------------------------------------
// The result shape
// ---------------------------------------------------------------------------

/// One successful dispatch result: the status, the JSON body, and the resource revision a
/// `X-Harness-Revision` header quotes when there is one (`HarnessApiResult`'s `kind: 'json'` arm,
/// `api.ts:384-386`, with the header values `withHeaders` puts on `headers` at `:1224-1230`).
#[derive(Debug, Clone)]
pub struct ApiResponse {
    pub status: u16,
    pub body: Value,
    /// `Some(n)` stamps `X-Harness-Revision`. `None` means the contract's "a receipt without a
    /// revision simply carries none" (`api.ts:1640-1643`).
    pub revision: Option<u64>,
}

/// What every handler returns. `ApiError` is this crate's one refusal type, and its `status` is
/// the whole story of the error path, so a handler never builds an error response itself.
pub type ApiResult = Result<ApiResponse, ApiError>;

/// What one DISPATCHED operation produced (`api.ts`'s `HarnessApiResult`, `:459-462`): the JSON
/// document every route answers with, or the SSE frame conversation the two streaming routes
/// (`postThreadRegenerate`, `postSessionSampleStream`) answer with. The stream arm's validation ran
/// BEFORE the status line - a refusal here is still the ordinary JSON envelope.
pub enum ApiOutcome {
    /// The JSON dispatcher's answer, for every operation but the two streaming ones.
    Json(ApiResult),
    /// A streaming route's answer: the frame channel plus the consumer-gone token.
    Stream(Result<SseStream, ApiError>),
}

/// A streaming route's approved assembly: the frames it will emit, and the token its run aborts
/// with when the consumer is gone (`createHarnessSseResponse`'s cancel -> abort wiring,
/// `service.ts:180-190`).
pub struct SseStream {
    /// The frame channel the route's generation task writes into; the body ends when it closes.
    pub frames: tokio::sync::mpsc::UnboundedReceiver<Value>,
    /// Cancelled when the SSE body is dropped (consumer gone) or the run ends.
    pub cancel: tokio_util::sync::CancellationToken,
}

/// The SSE body: the leading `: connected` comment frame, then one `data: <json>` frame per item
/// (`service.ts:148-158` - the encoding the shipped UI parser reads). Dropping the body cancels
/// the run: that is this port's carrier of the writer's `cancel()` -> abort rule.
struct SseBody {
    frames: Option<tokio::sync::mpsc::UnboundedReceiver<Value>>,
    cancel: tokio_util::sync::CancellationToken,
    connected: bool,
}

impl futures_util::Stream for SseBody {
    type Item = Result<axum::body::Bytes, std::convert::Infallible>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        use std::task::Poll;

        // The writer's leading frame goes out before the first data frame (`service.ts:222`).
        if !self.connected {
            self.connected = true;

            return Poll::Ready(Some(Ok(axum::body::Bytes::from_static(b": connected\n\n"))));
        }

        let Some(frames) = self.frames.as_mut() else {
            return Poll::Ready(None);
        };

        match frames.poll_recv(cx) {
            std::task::Poll::Ready(Some(frame)) => {
                let json = serde_json::to_string(&frame).unwrap_or_default();

                Poll::Ready(Some(Ok(axum::body::Bytes::from(format!(
                    "data: {json}\n\n"
                )))))
            }
            // The generation task ended: the conversation is over.
            std::task::Poll::Ready(None) => Poll::Ready(None),
            std::task::Poll::Pending => Poll::Pending,
        }
    }
}

impl Drop for SseBody {
    fn drop(&mut self) {
        // Consumer gone (tab closed, fetch aborted): the run's own abort boundary reads this token
        // (`TurnInput::signal`), exactly as the writer's `stop()` aborts TS's controller.
        self.cancel.cancel();
    }
}

/// Turns an approved [`SseStream`] into the wire response: `200` with the frame contract's headers
/// (`service.ts:262-272` - the writer's own contract headers win, and the epoch/revision pair a
/// JSON answer stamps does not ride an SSE body).
fn sse_response(stream: SseStream) -> Response {
    let body = SseBody {
        frames: Some(stream.frames),
        cancel: stream.cancel,
        connected: false,
    };

    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/event-stream; charset=utf-8")
        .header(header::CACHE_CONTROL, "no-cache, no-transform")
        .header(header::CONNECTION, "keep-alive")
        .header("x-accel-buffering", "no")
        .body(axum::body::Body::from_stream(body))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

// ---------------------------------------------------------------------------
// The request context
// ---------------------------------------------------------------------------

/// Everything a handler may read about one request (`Ctx`, `api.ts:1239-1248`).
///
/// `mount` is absent on purpose: the mount is always [`contract::HARNESS_API_ROOT`] on this
/// adapter (`api.ts:3987-3989` refuses every other mount, so a handler can never observe one), and
/// the two messages that quote the mount build it from the request path instead.
pub struct Ctx {
    /// The runtime for this request's database root.
    pub runtime: std::sync::Arc<HarnessRuntime>,
    /// Upper-cased verb (`api.ts:3981`).
    pub method: String,
    /// The path the client asked for, INCLUDING the mount prefix, because "an error message can
    /// quote the URL the caller actually used" (`api.ts:351-352`).
    pub pathname: String,
    /// The parsed query string (`queryOf`, `api.ts:455-479`). A repeated key keeps its FIRST value
    /// here, exactly where TS's `URLSearchParams.get` keeps the FIRST (`parse_query` skips a key
    /// the map already holds); the two agree on every single-keyed request and on a repeated one.
    pub query: Query,
    /// The path parameters the matched template captured, keyed by the TEMPLATE name
    /// (`session_id`, not `:0`) so "a handler reads a stable key regardless of the value in the
    /// path" (`api.ts:670-673`).
    pub params: BTreeMap<String, String>,
    /// The request headers (the body's content-type rule reads these).
    pub headers: HeaderMap,
    /// The lazily-read body.
    pub body: BodyReader,
}

impl Ctx {
    /// The parsed JSON body, or `{}` when the request carried none (`readJson`'s empty-chunks arm,
    /// `handler.ts:120-123`). Caches the value so a second read costs nothing (TS's `readBody` is
    /// called by one route at most, but `body_object` and `body_value` both route through here).
    pub async fn body_value(&mut self) -> Result<Value, ApiError> {
        self.body.read().await
    }

    /// A body that must be a JSON object (`requireObjectBody`, `api.ts:512-518`): an array, a
    /// scalar, or `null` is the same 400, whichever route asked.
    pub async fn body_object(&mut self) -> Result<Map<String, Value>, ApiError> {
        let value = self.body.read().await?;

        contract::require_object(&value).cloned()
    }

    /// A body decoded into a typed request (`decode_body`, `contract.rs:3003`), so a shape or type
    /// mismatch is a 400 naming what serde reported, never a 500 from an unwrap.
    pub async fn body_typed<T>(&mut self) -> Result<T, ApiError>
    where
        T: serde::de::DeserializeOwned,
    {
        let value = self.body.read().await?;

        contract::decode_body(value)
    }

    /// A route documented as body-less (`readEmptyBody`, `api.ts:520-531`): the body IS still read,
    /// because a malformed one must be refused rather than ignored; anything other than an absent
    /// body, `null`, or `{}` is then a 400.
    ///
    /// NOT used by any route today: the TypeScript server never calls `readEmptyBody` (it is defined
    /// and left uncalled), and its GET/DELETE handlers never touch `ctx.body()` - so a body on those
    /// verbs is ignored rather than refused. See [`Ctx::ignore_body`] and `knowledge.md` "T7b".
    pub async fn require_empty_body(&mut self) -> Result<(), ApiError> {
        let value = self.body.read().await?;

        contract::require_empty_body(&value)
    }

    /// The GET/DELETE/reset rule: TypeScript never reads the body on these verbs, so a body is
    /// IGNORED - not parsed (a malformed one stays a success) and not refused.
    ///
    /// The stream is still drained, which is the adapter's own requirement rather than the
    /// contract's: the answer is flushed the moment the handler returns, and a client still writing
    /// its upload would read a connection reset instead of the JSON document
    /// (`drain_unread_body`'s note). Awaiting here also keeps every handler's signature uniform, so
    /// the dispatcher's table stays data.
    pub async fn ignore_body(&mut self) {
        self.body.drain_pending().await;
    }

    /// One raw query value, untrimmed (`ctx.query.get(name)`, which the paging routes hand straight
    /// to `resolveLimit`/`decodeCursor`; those two do their own trimming).
    #[must_use]
    pub fn query_str(&self, key: &str) -> Option<&str> {
        self.query.get(key).map(String::as_str)
    }

    /// `resolveLimit(ctx.query.get('limit'))` (`api.ts:1489` and every other paginated route).
    ///
    /// # Errors
    ///
    /// [`ApiError::bad_request`] `Query parameter "limit" must be an integer between 1 and 100.`
    pub fn limit(&self) -> Result<u64, ApiError> {
        paging::resolve_limit(self.query_str("limit"))
    }

    /// `decodeCursor(ctx.query.get('cursor'))` (`api.ts:1490`), stamped with THIS runtime's epoch,
    /// which is what makes a cursor from a previous process a refusal rather than an off-by-epoch
    /// page.
    ///
    /// # Errors
    ///
    /// [`ApiError::bad_request`] for a token this server did not issue, or a stale/foreign one.
    pub fn cursor(&self) -> Result<u64, ApiError> {
        paging::decode_cursor(self.runtime.hub.epoch(), self.query_str("cursor"))
    }

    /// One captured path parameter.
    #[must_use]
    pub fn param(&self, name: &str) -> &str {
        self.params.get(name).map_or("", String::as_str)
    }

    /// The current counter of one resource (`events.getRevision`, which every identified read
    /// stamps on its response header).
    #[must_use]
    pub fn revision(&self, resource: &str, id: Option<&str>) -> u64 {
        self.runtime.hub.revision(resource, id)
    }
}

// ---------------------------------------------------------------------------
// The body reader
// ---------------------------------------------------------------------------

/// The request body, read at most once, with no byte cap.
///
/// Two live states because the read is lazy AND its outcome is sticky: a route that refuses before
/// touching the body must leave the stream alone (`api.ts:4009`, `:4022-4024`), and a route that
/// reads a rejected body twice must report the SAME refusal rather than an empty second read.
///
/// The unrestricted-admission wave removed the per-route `limit` and the declared-length arm: a
/// request is never refused for its SIZE. What remains is the contract's content rule - a non-empty
/// body must declare `application/json` and must parse as JSON.
pub enum BodyReader {
    /// Not read yet: the stream and the declared content type.
    Pending {
        body: Option<Body>,
        content_type: Option<String>,
    },
    /// Read and parsed (or genuinely absent, which is `{}`), or refused with the sticky error.
    Ready(Result<Value, ApiError>),
}

impl BodyReader {
    /// A body that has not been read yet.
    #[must_use]
    pub fn pending(body: Body, headers: &HeaderMap) -> Self {
        Self::Pending {
            body: Some(body),
            content_type: headers
                .get(header::CONTENT_TYPE)
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned),
        }
    }
}

impl BodyReader {
    /// Throws away an unread body WITHOUT parsing it: no media-type check, no JSON decode. This is
    /// what a body-less verb does with a body the contract never documents ([`Ctx::ignore_body`]),
    /// and it is also the dispatcher's sweep after a handler that refused before looking at the
    /// stream.
    ///
    /// The state becomes `Ready({})` so a later sweep does not read the same (now empty) stream
    /// twice; the parsed value is deliberately never produced, because the whole point is that these
    /// bytes are not interpreted.
    pub async fn drain_pending(&mut self) {
        if matches!(self, Self::Pending { .. }) {
            drain(pending_stream(self), BODY_DRAIN_GRACE_BYTES).await;

            *self = Self::Ready(Ok(Value::Object(serde_json::Map::new())));
        }
    }

    /// Reads, type-checks and parses the stream (`readJson`).
    pub async fn read(&mut self) -> Result<Value, ApiError> {
        let outcome = match self {
            Self::Ready(outcome) => return outcome.clone(),
            Self::Pending { body, content_type } => {
                // Everything the read needs is copied out first, so no borrow of `self` is held
                // across the await while the state is still `Pending`.
                let stream = body.take().unwrap_or_else(Body::empty);
                let content_type = content_type.clone();

                read_json(stream, content_type.as_deref()).await
            }
        };

        *self = Self::Ready(outcome.clone());

        outcome
    }
}

/// Bytes the adapter is willing to DISCARD after an early semantic refusal, so the refusal reaches
/// the caller as its 404/405/415 rather than as a reset connection.
///
/// Hyper ends the connection once the handler answers with the request body still arriving, and a
/// client still writing into that socket gets `ConnectionReset` instead of the contract's envelope.
/// TypeScript's gateway cancels the reader and lets node absorb it (`service.ts:378-381`, "stop the
/// transfer rather than drain a body nobody will read"); the equivalent here is to keep reading and
/// throw the bytes away. The budget is a DRAIN budget only - it never rejects a request, because a
/// valid request's bytes have already been consumed by the time an early refusal runs. A client that
/// streams an arbitrary amount past the budget is dropped, which is exactly what TS's cancel does
/// to it.
const BODY_DRAIN_GRACE_BYTES: usize = 32 * 1024 * 1024;

/// Reads and discards the rest of `body`, up to `budget` bytes, then gives up.
async fn drain(mut body: Body, mut budget: usize) {
    while budget > 0 {
        match body.frame().await {
            None => return,
            Some(Err(_)) => return,
            Some(Ok(frame)) => {
                if let Some(data) = frame.data_ref() {
                    budget = budget.saturating_sub(data.len());
                }
            }
        }
    }
}

/// Streams `body` to its end and parses it as JSON - with NO byte cap.
///
/// * a body of zero bytes (or whitespace only) is `{}` - the value TS resolves for a request that
///   carried no chunks, which is what keeps the "object body" rules unchanged for a GET
///   (`handler.ts:120-123`, `service.ts:361`);
/// * a non-empty body must declare `application/json` (the contract's 415; TS's Node adapter
///   inherits the check from its loader and the gateway from its pre-parse, so the sentence is
///   this port's, stated in the same voice as the two messages above);
/// * text that is not JSON is the 400 `handler.ts:128` and `service.ts:393` both print;
/// * SIZE IS NEVER A REFUSAL. The retired `MAX_BODY_BYTES` / `MAX_SUBMIT_BODY_BYTES` caps and the
///   declared-length fast refusal were removed on 2026-12-11, so a multi-gigabyte document is
///   bounded only by memory rather than by a 413.
async fn read_json(mut body: Body, content_type: Option<&str>) -> Result<Value, ApiError> {
    let mut bytes: Vec<u8> = Vec::new();

    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(|error| {
            ApiError::internal(format!("The request body could not be read: {error}"))
        })?;

        if let Some(data) = frame.data_ref() {
            bytes.extend_from_slice(data);
        }
    }

    if bytes.iter().all(u8::is_ascii_whitespace) {
        return Ok(Value::Object(Map::new()));
    }

    require_json_content_type(content_type)?;

    serde_json::from_slice(&bytes)
        .map_err(|_| ApiError::bad_request("The request body must be valid JSON."))
}

/// The media-type rule for a non-empty body: the contract documents 415 for a request body, and a
/// missing declaration is accepted exactly as TS accepts it (its adapters hand over already-parsed
/// JSON, which never says what it was).
fn require_json_content_type(content_type: Option<&str>) -> Result<(), ApiError> {
    let Some(raw) = content_type else {
        return Ok(());
    };

    if raw.to_ascii_lowercase().contains("application/json") {
        return Ok(());
    }

    Err(ApiError::unsupported_media_type(format!(
        "A request body must be application/json (content-type \"{raw}\" is not supported)."
    )))
}

// ---------------------------------------------------------------------------
// Path matching
// ---------------------------------------------------------------------------

/// The mount a request addressed. `api.ts:3987-3989` refuses a mount other than the canonical root
/// by NAME - "an alias would keep the old surface alive behind a flag nobody can see" - so a stale
/// `/api/...` client is told which root this server actually serves. On this adapter the mount is
/// the first path segment when the path is not already under the canonical root (`/api/x` names
/// `/api`, and `/` names `/`).
#[must_use]
pub fn requested_mount(pathname: &str) -> String {
    if pathname == contract::HARNESS_API_ROOT
        || pathname.starts_with(&format!("{}/", contract::HARNESS_API_ROOT))
    {
        return contract::HARNESS_API_ROOT.to_owned();
    }

    let first = pathname
        .trim_start_matches('/')
        .split('/')
        .next()
        .unwrap_or_default();

    if first.is_empty() {
        "/".to_owned()
    } else {
        format!("/{first}")
    }
}

/// The mount-relative segments of a path, percent-decoded, or `None` when the path is not below the
/// canonical root at all (`relativeSegments`, `api.ts:689-705`).
///
/// A segment that fails to decode is kept verbatim, which is TS's `try { decodeURIComponent }
/// catch { segment }`.
#[must_use]
pub fn mount_segments(pathname: &str) -> Option<Vec<String>> {
    let root = contract::HARNESS_API_ROOT;

    if pathname != root && !pathname.starts_with(&format!("{root}/")) {
        return None;
    }

    let rest = if pathname == root {
        ""
    } else {
        &pathname[root.len()..]
    };

    Some(
        rest.split('/')
            .filter(|segment| !segment.is_empty())
            .map(percent_decode)
            .collect(),
    )
}

/// Minimal `decodeURIComponent`: `%XX` runs and `+` (a query value only, so the caller decides).
/// A malformed escape is kept verbatim rather than refused, exactly like the TS fallbacks.
#[must_use]
fn percent_decode(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut index = 0;

    while index < bytes.len() {
        if bytes[index] == b'%'
            && index + 2 < bytes.len()
            && bytes[index + 1].is_ascii_hexdigit()
            && bytes[index + 2].is_ascii_hexdigit()
        {
            let hex = &raw[index + 1..index + 3];

            // A `%` that is not followed by two hex digits is emitted verbatim, which is what TS's
            // `catch { segment }` does for the whole segment.
            if let Ok(byte) = u8::from_str_radix(hex, 16) {
                out.push(byte);
                index += 3;
                continue;
            }
        }

        out.push(bytes[index]);
        index += 1;
    }

    String::from_utf8(out).unwrap_or_else(|_| raw.to_owned())
}

/// One route: its generated template plus the operations the contract declares for it.
///
/// `operations` is in the TS table's DECLARATION ORDER (`api.ts:3925-3974`), because that order is
/// what the 405 sentence prints (`Object.keys(table)`, `api.ts:4007`).
pub struct Route {
    /// The generated route id (`HARNESS_PATH_TEMPLATES`'s key).
    pub id: &'static str,
    /// The generated template, verbatim, including the `{root}` prefix.
    pub template: &'static str,
    /// `(METHOD, operation)` pairs, in declaration order. An empty list means the path exists in
    /// the template table but this build declares no verb for it, which still answers 405 with
    /// `Use GET for ...` (`api.ts:4007-4013`).
    pub operations: &'static [(&'static str, Operation)],
}

/// The 83 operations this crate mounts, one variant each - every operation the contract's `routes`
/// table declares (`api.ts:6792-6868`), plus the four native knowledge controls. The last three to arrive were T27's
/// regenerate + the two sample routes, described in this module's header.
///
/// An enum rather than 83 function pointers so the table stays `static` (an `async fn`'s future
/// type cannot be named) while the call site stays one exhaustive `match` that cannot silently miss
/// an operation when a variant is added.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Operation {
    // ---- host: root / health / config ---------------------------------------
    GetRoot,
    GetHealth,
    GetConfig,
    PatchConfig,
    // ---- host: harness definitions ------------------------------------------
    GetHarnesses,
    PostHarness,
    GetHarness,
    PatchHarness,
    DeleteHarness,
    GetHarnessInstructions,
    GetHarnessInstructionText,
    // ---- host: global agents -------------------------------------------------
    GetAgents,
    GetAgent,
    PatchAgent,
    DeleteAgent,
    // ---- host: tool catalogue ------------------------------------------------
    GetTools,
    GetTool,
    PostToolExecution,
    // Wave 1: the harness-wide enable switch (`patchTool`, `api.ts:2228`).
    PatchTool,
    // ---- host: built-in plugin catalogue --------------------------------------
    GetPlugins,
    PatchPlugin,
    // ---- host: model discovery -----------------------------------------------
    PostModels,
    // ---- native knowledge control (Typecrate extension for Storyline) ---------
    PostKnowledgeCall,
    GetKnowledgeSnapshot,
    PostKnowledgeFlush,
    PostKnowledgeDispose,
    // ---- sessions -------------------------------------------------------------
    GetSessions,
    PostSession,
    GetSession,
    PatchSession,
    DeleteSession,
    GetSessionDefinition,
    GetSessionUsage,
    GetSessionCommands,
    GetSessionQueue,
    // Wave 1: the record-store bootstrap read (`api.ts:2736`), keyed by session.
    GetSessionRecords,
    PostSessionTask,
    PostSessionReset,
    PostSessionCancel,
    // ---- actions --------------------------------------------------------------
    GetSessionActions,
    PostActionAnswer,
    // ---- session agents -------------------------------------------------------
    GetSessionAgents,
    PostSessionAgent,
    GetSessionAgent,
    PatchSessionAgent,
    DeleteSessionAgent,
    GetSessionAgentInstruction,
    PatchSessionAgentInstruction,
    // U6: one member's preset history (`sessionsBySessionIdAgentsByAgentIdPrefix`), read-only.
    GetSessionAgentPrefix,
    // ---- session tools --------------------------------------------------------
    GetSessionTools,
    PostSessionTool,
    GetSessionTool,
    PatchSessionTool,
    DeleteSessionTool,
    GetSessionToolSource,
    PostSessionToolExecution,
    // ---- session background instances (browser + canvas inventory) -------------
    GetSessionBackgroundInstances,
    DeleteSessionBackgroundInstance,
    // ---- session plugins (R1: the session-scoped trio) --------------------------
    // The same catalogue at session scope (`SessionState::plugins`), and the three operations that
    // closed the C2 gap: `GET .../plugins`, `GET .../plugins/{plugin_id}`, and its PATCH
    // (`harness-api.ts`'s `GetSessionPlugins` / `GetSessionPlugin` / `PatchSessionPlugin`).
    GetSessionPlugins,
    GetSessionPlugin,
    PatchSessionPlugin,
    // ---- threads --------------------------------------------------------------
    GetSessionThreads,
    PostSessionThread,
    GetSessionThread,
    DeleteSessionThread,
    PostThreadCancel,
    // Wave 1: re-queues the thread's stopped turn (`postThreadResume`, `api.ts:2867`).
    PostThreadResume,
    // T27: the one REST route that streams - one assistant entry regenerated in place from the
    // prefix before it (`postThreadRegenerate`, `api.ts:5671`).
    PostThreadRegenerate,
    // ---- transcripts ----------------------------------------------------------
    GetTranscriptMetadata,
    PutTranscript,
    GetTranscriptMessages,
    GetTranscriptDocument,
    // ---- sample (T27) ---------------------------------------------------------
    // The two no-write sample routes (`api.ts:6124` / `:6173`): the JSON arm answers one document,
    // the `/sample/stream` arm is the same assembly as `SampleStreamFrame` SSE.
    PostSessionSample,
    PostSessionSampleStream,
    // ---- turns ----------------------------------------------------------------
    GetSessionTurns,
    GetSessionTurn,
    GetSessionTurnDisplay,
    GetSessionTurnEvents,
    GetSessionTurnStep,
    GetSessionTurnBlock,
    // Wave 1: the segment inclusion write (`patchSessionTurnBlock`, `api.ts:4597`).
    PatchSessionTurnBlock,
    GetSessionTurnAttachment,
    // ---- stream ---------------------------------------------------------------
    StreamRoute,
}

impl Operation {
    /// Rust-owned request/response schema names for every mounted operation.
    /// None means that the operation has no JSON schema in that position.
    pub fn request_response(self) -> (Option<&'static str>, Option<&'static str>) {
        match self {
            Operation::GetRoot => (None, Some("ServiceInfo")),
            Operation::GetHealth => (None, Some("HealthResponse")),
            Operation::GetConfig => (None, Some("GlobalConfigDocument")),
            Operation::PatchConfig => (
                Some("GlobalConfigUpdateRequest"),
                Some("GlobalConfigDocument"),
            ),
            Operation::GetHarnesses => (None, Some("HarnessCardPage")),
            Operation::PostHarness => (
                Some("CreateHarnessRequest"),
                Some("HarnessDefinitionResponse"),
            ),
            Operation::GetHarness => (None, Some("HarnessDefinitionResponse")),
            Operation::PatchHarness => (
                Some("UpdateHarnessRequest"),
                Some("HarnessDefinitionResponse"),
            ),
            Operation::DeleteHarness => (None, Some("DeleteHarnessResult")),
            Operation::GetHarnessInstructions => (None, Some("HarnessInstructionIndexResponse")),
            Operation::GetHarnessInstructionText => (None, Some("HarnessInstructionTextResponse")),
            Operation::GetAgents => (None, Some("AgentSummaryPage")),
            Operation::GetAgent => (None, Some("AgentProfileResponse")),
            Operation::PatchAgent => (Some("UpdateAgentRequest"), Some("AgentProfileResponse")),
            Operation::DeleteAgent => (None, Some("DeleteAgentResult")),
            Operation::GetTools => (None, Some("ToolSummaryPage")),
            Operation::GetTool => (None, Some("ToolDetailEntryResponse")),
            Operation::PatchTool => (
                Some("PatchHarnessToolRequest"),
                Some("ToolDetailEntryResponse"),
            ),
            Operation::PostToolExecution => {
                (Some("GlobalToolExecutionRequest"), Some("ToolCallResult"))
            }
            Operation::GetPlugins => (None, Some("PluginSummaryPage")),
            Operation::PatchPlugin => (Some("PluginSettingsUpdate"), Some("PluginDetailResponse")),
            Operation::PostModels => (Some("ModelDiscoveryRequest"), Some("ModelIndex")),
            Operation::PostKnowledgeCall => {
                (Some("KnowledgeCallRequest"), Some("KnowledgeCallResponse"))
            }
            Operation::GetKnowledgeSnapshot => (None, Some("KnowledgeSnapshotResponse")),
            Operation::PostKnowledgeFlush => (
                Some("KnowledgeLifecycleRequest"),
                Some("KnowledgeFlushResponse"),
            ),
            Operation::PostKnowledgeDispose => (
                Some("KnowledgeLifecycleRequest"),
                Some("KnowledgeDisposeResponse"),
            ),
            Operation::GetSessions => (None, Some("SessionSummaryPage")),
            Operation::PostSession => (Some("CreateSessionRequest"), Some("SessionResponse")),
            Operation::GetSession => (None, Some("SessionResponse")),
            Operation::PatchSession => (Some("UpdateSessionRequest"), Some("SessionResponse")),
            Operation::DeleteSession => (None, Some("DeleteSessionResult")),
            Operation::GetSessionDefinition => (None, Some("SessionDefinitionResponse")),
            Operation::GetSessionUsage => (None, Some("SessionUsageResponse")),
            Operation::GetSessionCommands => (None, Some("CommandPage")),
            Operation::GetSessionRecords => (None, Some("RecordsSnapshotResponse")),
            Operation::GetSessionQueue => (None, Some("QueuedTaskPage")),
            Operation::PostSessionTask => (Some("SubmitTaskRequest"), Some("TaskReceipt")),
            Operation::PostSessionReset => (None, Some("ResetSessionResult")),
            Operation::PostSessionCancel => {
                (Some("CancelSessionRequest"), Some("CancelSessionResult"))
            }
            Operation::GetSessionActions => (None, Some("PendingActionListResponse")),
            Operation::PostActionAnswer => {
                (Some("AnswerActionRequest"), Some("AnswerActionResult"))
            }
            Operation::GetSessionAgents => (None, Some("SessionAgentListResponse")),
            Operation::PostSessionAgent => (
                Some("CreateSessionAgentRequest"),
                Some("SessionAgentResponse"),
            ),
            Operation::GetSessionAgent => (None, Some("SessionAgentResponse")),
            Operation::PatchSessionAgent => (
                Some("UpdateSessionAgentRequest"),
                Some("SessionAgentResponse"),
            ),
            Operation::DeleteSessionAgent => (None, Some("DeleteSessionAgentResult")),
            Operation::GetSessionAgentInstruction => (None, Some("SessionInstructionTextResponse")),
            Operation::PatchSessionAgentInstruction => (
                Some("UpdateSessionAgentInstructionRequest"),
                Some("SessionInstructionTextResponse"),
            ),
            Operation::GetSessionAgentPrefix => (None, Some("SessionPrefixTurnsResponse")),
            Operation::GetSessionTools => (None, Some("SessionToolPage")),
            Operation::PostSessionTool => (
                Some("CreateSessionToolRequest"),
                Some("SessionToolRegistrationResponse"),
            ),
            Operation::GetSessionTool => (None, Some("SessionToolResponse")),
            Operation::PatchSessionTool => (
                Some("UpdateSessionToolRequest"),
                Some("SessionToolRegistrationResponse"),
            ),
            Operation::DeleteSessionTool => (None, Some("DeleteSessionToolResult")),
            Operation::GetSessionToolSource => (None, Some("SessionToolSourceResponse")),
            Operation::PostSessionToolExecution => {
                (Some("SessionToolExecutionRequest"), Some("ToolCallResult"))
            }
            Operation::GetSessionBackgroundInstances => {
                (None, Some("BackgroundInstanceListResponse"))
            }
            Operation::DeleteSessionBackgroundInstance => {
                (None, Some("DeleteBackgroundInstanceResult"))
            }
            Operation::GetSessionPlugins => (None, Some("PluginSummaryPage")),
            Operation::GetSessionPlugin => (None, Some("PluginDetailResponse")),
            Operation::PatchSessionPlugin => {
                (Some("PluginSettingsUpdate"), Some("PluginDetailResponse"))
            }
            Operation::GetSessionThreads => (None, Some("ThreadSummaryPage")),
            Operation::PostSessionThread => {
                (Some("CreateSessionThreadRequest"), Some("ThreadResponse"))
            }
            Operation::GetSessionThread => (None, Some("ThreadResponse")),
            Operation::DeleteSessionThread => (None, Some("DeleteThreadResult")),
            Operation::PostThreadCancel => (None, Some("CancelThreadResult")),
            Operation::PostThreadResume => (None, Some("TaskReceipt")),
            Operation::GetTranscriptMetadata => (None, Some("TranscriptMetadataResponse")),
            Operation::PutTranscript => (
                Some("UpdateThreadTranscriptRequest"),
                Some("TranscriptWriteReceipt"),
            ),
            Operation::GetTranscriptMessages => (None, Some("TranscriptMessagePage")),
            Operation::GetTranscriptDocument => (None, Some("TranscriptDocumentResponse")),
            Operation::PostThreadRegenerate => (
                Some("RegenerateThreadMessageRequest"),
                Some("RegenerateStreamFrame"),
            ),
            Operation::PostSessionSample => {
                (Some("SampleThreadRequest"), Some("SampleThreadResponse"))
            }
            Operation::PostSessionSampleStream => {
                (Some("SampleThreadRequest"), Some("SampleStreamFrame"))
            }
            Operation::GetSessionTurns => (None, Some("TurnSummaryPage")),
            Operation::GetSessionTurn => (None, Some("TurnResponse")),
            Operation::GetSessionTurnDisplay => (None, Some("TurnDisplayResponse")),
            Operation::GetSessionTurnEvents => (None, Some("TurnEventPage")),
            Operation::GetSessionTurnStep => (None, Some("TurnStepDetailResponse")),
            Operation::GetSessionTurnBlock => (None, Some("TurnBlockDetailResponse")),
            Operation::PatchSessionTurnBlock => {
                (Some("PatchTurnBlockRequest"), Some("TurnBlockWriteReceipt"))
            }
            Operation::GetSessionTurnAttachment => (None, Some("AttachmentResponse")),
            Operation::StreamRoute => (None, None),
        }
    }
}

/// `(METHOD, operation)` in one place per route, so a template and its verbs cannot drift apart
/// (which is what `api.ts:613-615` protects against).
const fn operations(
    items: &'static [(&'static str, Operation)],
) -> &'static [(&'static str, Operation)] {
    items
}

/// The route table: all 57 generated templates, four native knowledge templates, and all 83 operations.
///
/// ORDER IS LOAD-BEARING: `matchRoute` (`api.ts:657-687`) returns the FIRST pattern whose segment
/// count and literal segments fit, in template-table order, so an ambiguous pair resolves the way
/// the generated table lists it. The table below is in that exact order.
pub static ROUTES: [Route; 61] = [
    Route {
        id: "root",
        template: contract::HARNESS_API_ROOT,
        operations: operations(&[("GET", Operation::GetRoot)]),
    },
    Route {
        id: "health",
        template: "/v1/harness/health",
        operations: operations(&[("GET", Operation::GetHealth)]),
    },
    Route {
        id: "config",
        template: "/v1/harness/config",
        operations: operations(&[
            ("GET", Operation::GetConfig),
            ("PATCH", Operation::PatchConfig),
        ]),
    },
    Route {
        id: "harnesses",
        template: "/v1/harness/harnesses",
        operations: operations(&[
            ("GET", Operation::GetHarnesses),
            ("POST", Operation::PostHarness),
        ]),
    },
    Route {
        id: "harnessesByHarnessName",
        template: "/v1/harness/harnesses/{harness_name}",
        operations: operations(&[
            ("GET", Operation::GetHarness),
            ("PATCH", Operation::PatchHarness),
            ("DELETE", Operation::DeleteHarness),
        ]),
    },
    Route {
        id: "harnessesByHarnessNameInstructions",
        template: "/v1/harness/harnesses/{harness_name}/instructions",
        operations: operations(&[("GET", Operation::GetHarnessInstructions)]),
    },
    Route {
        id: "harnessesByHarnessNameInstructionsByAgentId",
        template: "/v1/harness/harnesses/{harness_name}/instructions/{agent_id}",
        operations: operations(&[("GET", Operation::GetHarnessInstructionText)]),
    },
    Route {
        id: "agents",
        template: "/v1/harness/agents",
        operations: operations(&[("GET", Operation::GetAgents)]),
    },
    Route {
        id: "agentsByAgentId",
        template: "/v1/harness/agents/{agent_id}",
        operations: operations(&[
            ("GET", Operation::GetAgent),
            ("PATCH", Operation::PatchAgent),
            ("DELETE", Operation::DeleteAgent),
        ]),
    },
    Route {
        id: "tools",
        template: "/v1/harness/tools",
        operations: operations(&[("GET", Operation::GetTools)]),
    },
    Route {
        id: "toolsByToolId",
        template: "/v1/harness/tools/{tool_id}",
        operations: operations(&[
            ("GET", Operation::GetTool),
            // Wave 1: the harness-wide enable switch (`api.ts:4785`).
            ("PATCH", Operation::PatchTool),
        ]),
    },
    Route {
        id: "toolsByToolIdExecutions",
        template: "/v1/harness/tools/{tool_id}/executions",
        operations: operations(&[("POST", Operation::PostToolExecution)]),
    },
    // T10 (R1): the two plugin routes, in contract order - `HARNESS_PATH_TEMPLATES` lists
    // `plugins` and `pluginsByPluginId` between `toolsByToolIdExecutions` and `models`
    // (`shared/harness-api.ts:66-69`), and table order is `matchRoute`'s tie-break.
    Route {
        id: "plugins",
        template: "/v1/harness/plugins",
        operations: operations(&[("GET", Operation::GetPlugins)]),
    },
    Route {
        id: "pluginsByPluginId",
        template: "/v1/harness/plugins/{plugin_id}",
        operations: operations(&[("PATCH", Operation::PatchPlugin)]),
    },
    Route {
        id: "models",
        template: "/v1/harness/models",
        operations: operations(&[("POST", Operation::PostModels)]),
    },
    // Typecrate native knowledge control: one deployment base, no second production engine.
    Route {
        id: "knowledgeCall",
        template: "/v1/harness/knowledge/call",
        operations: operations(&[("POST", Operation::PostKnowledgeCall)]),
    },
    Route {
        id: "knowledgeSnapshot",
        template: "/v1/harness/knowledge/snapshot",
        operations: operations(&[("GET", Operation::GetKnowledgeSnapshot)]),
    },
    Route {
        id: "knowledgeFlush",
        template: "/v1/harness/knowledge/flush",
        operations: operations(&[("POST", Operation::PostKnowledgeFlush)]),
    },
    Route {
        id: "knowledgeDispose",
        template: "/v1/harness/knowledge/dispose",
        operations: operations(&[("POST", Operation::PostKnowledgeDispose)]),
    },
    Route {
        id: "sessions",
        template: "/v1/harness/sessions",
        operations: operations(&[
            ("GET", Operation::GetSessions),
            ("POST", Operation::PostSession),
        ]),
    },
    Route {
        id: "sessionsBySessionId",
        template: "/v1/harness/sessions/{session_id}",
        operations: operations(&[
            ("GET", Operation::GetSession),
            ("PATCH", Operation::PatchSession),
            ("DELETE", Operation::DeleteSession),
        ]),
    },
    Route {
        id: "sessionsBySessionIdDefinition",
        template: "/v1/harness/sessions/{session_id}/definition",
        operations: operations(&[("GET", Operation::GetSessionDefinition)]),
    },
    Route {
        id: "sessionsBySessionIdUsage",
        template: "/v1/harness/sessions/{session_id}/usage",
        operations: operations(&[("GET", Operation::GetSessionUsage)]),
    },
    Route {
        id: "sessionsBySessionIdCommands",
        template: "/v1/harness/sessions/{session_id}/commands",
        operations: operations(&[("GET", Operation::GetSessionCommands)]),
    },
    Route {
        id: "sessionsBySessionIdRecords",
        template: "/v1/harness/sessions/{session_id}/records",
        operations: operations(&[("GET", Operation::GetSessionRecords)]),
    },
    Route {
        id: "sessionsBySessionIdQueue",
        template: "/v1/harness/sessions/{session_id}/queue",
        operations: operations(&[("GET", Operation::GetSessionQueue)]),
    },
    Route {
        id: "sessionsBySessionIdTasks",
        template: "/v1/harness/sessions/{session_id}/tasks",
        operations: operations(&[("POST", Operation::PostSessionTask)]),
    },
    Route {
        id: "sessionsBySessionIdReset",
        template: "/v1/harness/sessions/{session_id}/reset",
        operations: operations(&[("POST", Operation::PostSessionReset)]),
    },
    Route {
        id: "sessionsBySessionIdCancel",
        template: "/v1/harness/sessions/{session_id}/cancel",
        operations: operations(&[("POST", Operation::PostSessionCancel)]),
    },
    Route {
        id: "sessionsBySessionIdActions",
        template: "/v1/harness/sessions/{session_id}/actions",
        operations: operations(&[("GET", Operation::GetSessionActions)]),
    },
    Route {
        id: "sessionsBySessionIdActionsByRequestIdAnswer",
        template: "/v1/harness/sessions/{session_id}/actions/{request_id}/answer",
        operations: operations(&[("POST", Operation::PostActionAnswer)]),
    },
    Route {
        id: "sessionsBySessionIdAgents",
        template: "/v1/harness/sessions/{session_id}/agents",
        operations: operations(&[
            ("GET", Operation::GetSessionAgents),
            ("POST", Operation::PostSessionAgent),
        ]),
    },
    Route {
        id: "sessionsBySessionIdAgentsByAgentId",
        template: "/v1/harness/sessions/{session_id}/agents/{agent_id}",
        operations: operations(&[
            ("GET", Operation::GetSessionAgent),
            ("PATCH", Operation::PatchSessionAgent),
            ("DELETE", Operation::DeleteSessionAgent),
        ]),
    },
    Route {
        id: "sessionsBySessionIdAgentsByAgentIdInstruction",
        template: "/v1/harness/sessions/{session_id}/agents/{agent_id}/instruction",
        operations: operations(&[
            ("GET", Operation::GetSessionAgentInstruction),
            ("PATCH", Operation::PatchSessionAgentInstruction),
        ]),
    },
    Route {
        // The generated contract declares this template with ONE operation - the read. The write half
        // of the feature is a field of the binding PATCH, so a client editing a band and a client
        // reading one never disagree about which call owns the change (`getSessionAgentPrefix`,
        // `api.ts:4442-4448`).
        id: "sessionsBySessionIdAgentsByAgentIdPrefix",
        template: "/v1/harness/sessions/{session_id}/agents/{agent_id}/prefix",
        operations: operations(&[("GET", Operation::GetSessionAgentPrefix)]),
    },
    Route {
        id: "sessionsBySessionIdTools",
        template: "/v1/harness/sessions/{session_id}/tools",
        operations: operations(&[
            ("GET", Operation::GetSessionTools),
            ("POST", Operation::PostSessionTool),
        ]),
    },
    Route {
        id: "sessionsBySessionIdToolsByToolId",
        template: "/v1/harness/sessions/{session_id}/tools/{tool_id}",
        operations: operations(&[
            ("GET", Operation::GetSessionTool),
            ("PATCH", Operation::PatchSessionTool),
            ("DELETE", Operation::DeleteSessionTool),
        ]),
    },
    Route {
        id: "sessionsBySessionIdToolsByToolIdSource",
        template: "/v1/harness/sessions/{session_id}/tools/{tool_id}/source",
        operations: operations(&[("GET", Operation::GetSessionToolSource)]),
    },
    Route {
        id: "sessionsBySessionIdToolsByToolIdExecutions",
        template: "/v1/harness/sessions/{session_id}/tools/{tool_id}/executions",
        operations: operations(&[("POST", Operation::PostSessionToolExecution)]),
    },
    Route {
        id: "sessionsBySessionIdBackgroundInstances",
        template: "/v1/harness/sessions/{session_id}/background-instances",
        operations: operations(&[("GET", Operation::GetSessionBackgroundInstances)]),
    },
    Route {
        id: "sessionsBySessionIdBackgroundInstancesByKindByInstanceId",
        template: "/v1/harness/sessions/{session_id}/background-instances/{kind}/{instance_id}",
        operations: operations(&[("DELETE", Operation::DeleteSessionBackgroundInstance)]),
    },
    // R1 (the C2 gap, closed): the session-scoped plugin pair. Same generated row schema as the two
    // global plugin routes above, one different scope - `SessionState::plugins` instead of
    // `StoreInner::plugins` (`api.ts:6179-6183`).
    Route {
        id: "sessionsBySessionIdPlugins",
        template: "/v1/harness/sessions/{session_id}/plugins",
        operations: operations(&[("GET", Operation::GetSessionPlugins)]),
    },
    Route {
        id: "sessionsBySessionIdPluginsByPluginId",
        template: "/v1/harness/sessions/{session_id}/plugins/{plugin_id}",
        operations: operations(&[
            ("GET", Operation::GetSessionPlugin),
            ("PATCH", Operation::PatchSessionPlugin),
        ]),
    },
    Route {
        id: "sessionsBySessionIdThreads",
        template: "/v1/harness/sessions/{session_id}/threads",
        operations: operations(&[
            ("GET", Operation::GetSessionThreads),
            ("POST", Operation::PostSessionThread),
        ]),
    },
    Route {
        id: "sessionsBySessionIdThreadsByThreadId",
        template: "/v1/harness/sessions/{session_id}/threads/{thread_id}",
        operations: operations(&[
            ("GET", Operation::GetSessionThread),
            ("DELETE", Operation::DeleteSessionThread),
        ]),
    },
    Route {
        id: "sessionsBySessionIdThreadsByThreadIdCancel",
        template: "/v1/harness/sessions/{session_id}/threads/{thread_id}/cancel",
        operations: operations(&[("POST", Operation::PostThreadCancel)]),
    },
    Route {
        id: "sessionsBySessionIdThreadsByThreadIdResume",
        template: "/v1/harness/sessions/{session_id}/threads/{thread_id}/resume",
        operations: operations(&[("POST", Operation::PostThreadResume)]),
    },
    Route {
        id: "sessionsBySessionIdThreadsByThreadIdTranscript",
        template: "/v1/harness/sessions/{session_id}/threads/{thread_id}/transcript",
        operations: operations(&[
            ("GET", Operation::GetTranscriptMetadata),
            ("PUT", Operation::PutTranscript),
        ]),
    },
    Route {
        id: "sessionsBySessionIdThreadsByThreadIdTranscriptMessages",
        template: "/v1/harness/sessions/{session_id}/threads/{thread_id}/transcript/messages",
        operations: operations(&[("GET", Operation::GetTranscriptMessages)]),
    },
    Route {
        id: "sessionsBySessionIdThreadsByThreadIdTranscriptDocument",
        template: "/v1/harness/sessions/{session_id}/threads/{thread_id}/transcript/document",
        operations: operations(&[("GET", Operation::GetTranscriptDocument)]),
    },
    // T27: the three Host-extension routes, at the contract's own position (`harness-api.ts:99-101`
    // - between the transcript-document read and the turns roster).
    Route {
        id: "sessionsBySessionIdThreadsByThreadIdRegenerate",
        template: "/v1/harness/sessions/{session_id}/threads/{thread_id}/regenerate",
        operations: operations(&[("POST", Operation::PostThreadRegenerate)]),
    },
    Route {
        id: "sessionsBySessionIdSample",
        template: "/v1/harness/sessions/{session_id}/sample",
        operations: operations(&[("POST", Operation::PostSessionSample)]),
    },
    Route {
        id: "sessionsBySessionIdSampleStream",
        template: "/v1/harness/sessions/{session_id}/sample/stream",
        operations: operations(&[("POST", Operation::PostSessionSampleStream)]),
    },
    Route {
        id: "sessionsBySessionIdTurns",
        template: "/v1/harness/sessions/{session_id}/turns",
        operations: operations(&[("GET", Operation::GetSessionTurns)]),
    },
    Route {
        id: "sessionsBySessionIdTurnsByTurnId",
        template: "/v1/harness/sessions/{session_id}/turns/{turn_id}",
        operations: operations(&[("GET", Operation::GetSessionTurn)]),
    },
    Route {
        id: "sessionsBySessionIdTurnsByTurnIdDisplay",
        template: "/v1/harness/sessions/{session_id}/turns/{turn_id}/display",
        operations: operations(&[("GET", Operation::GetSessionTurnDisplay)]),
    },
    Route {
        id: "sessionsBySessionIdTurnsByTurnIdEvents",
        template: "/v1/harness/sessions/{session_id}/turns/{turn_id}/events",
        operations: operations(&[("GET", Operation::GetSessionTurnEvents)]),
    },
    Route {
        id: "sessionsBySessionIdTurnsByTurnIdStepsByStepId",
        template: "/v1/harness/sessions/{session_id}/turns/{turn_id}/steps/{step_id}",
        operations: operations(&[("GET", Operation::GetSessionTurnStep)]),
    },
    Route {
        id: "sessionsBySessionIdTurnsByTurnIdBlocksByBlockId",
        template: "/v1/harness/sessions/{session_id}/turns/{turn_id}/blocks/{block_id}",
        operations: operations(&[
            ("GET", Operation::GetSessionTurnBlock),
            // Wave 1: the segment inclusion write (`api.ts:4829`).
            ("PATCH", Operation::PatchSessionTurnBlock),
        ]),
    },
    Route {
        id: "sessionsBySessionIdTurnsByTurnIdAttachmentsByAttachmentId",
        template: "/v1/harness/sessions/{session_id}/turns/{turn_id}/attachments/{attachment_id}",
        operations: operations(&[("GET", Operation::GetSessionTurnAttachment)]),
    },
    Route {
        id: "stream",
        template: "/v1/harness/stream",
        operations: operations(&[("GET", Operation::StreamRoute)]),
    },
];

/// `{param}` is the ONLY matching syntax (`api.ts:623-625`), so a literal segment is compared
/// exactly and a braced segment captures under its own name.
#[must_use]
fn segment_matches(expected: &str, actual: &str) -> Option<Option<String>> {
    if let Some(name) = expected
        .strip_prefix('{')
        .and_then(|value| value.strip_suffix('}'))
    {
        return Some(Some(name.to_owned()));
    }

    if expected == actual {
        return Some(None);
    }

    None
}

/// A matched route: the entry plus the parameters its template captured (`matchRoute`).
pub struct Matched<'a> {
    pub route: &'a Route,
    pub params: BTreeMap<String, String>,
}

/// Matches mount-relative segments against the table, first match wins.
#[must_use]
pub fn match_route(segments: &[String]) -> Option<Matched<'_>> {
    for route in ROUTES.iter() {
        let template = &route.template[contract::HARNESS_API_ROOT.len()..];
        let expected: Vec<&str> = template
            .split('/')
            .filter(|segment| !segment.is_empty())
            .collect();

        if expected.len() != segments.len() {
            continue;
        }

        let mut params = BTreeMap::new();
        let mut matched = true;

        for (index, pattern) in expected.iter().enumerate() {
            match segment_matches(pattern, &segments[index]) {
                // A literal segment that agrees captures nothing.
                Some(None) => {}
                Some(Some(name)) => {
                    params.insert(name, segments[index].clone());
                }
                None => {
                    matched = false;
                    break;
                }
            }
        }

        if matched {
            return Some(Matched { route, params });
        }
    }

    None
}

/// The operations one route declares, in table order - the list the 405 sentence prints.
#[must_use]
fn allowed_methods(route: &Route) -> Vec<&'static str> {
    route.operations.iter().map(|(method, _)| *method).collect()
}

// ---------------------------------------------------------------------------
// Response helpers
// ---------------------------------------------------------------------------

/// A JSON success with no revision header (`json(status, body)`, `api.ts:1232-1233`).
#[must_use]
pub fn json(status: u16, body: Value) -> ApiResponse {
    ApiResponse {
        status,
        body,
        revision: None,
    }
}

/// A JSON success that also stamps `X-Harness-Revision` (`json(status, body, revision)`, which
/// every identified read and every page uses).
#[must_use]
pub fn with_revision(status: u16, body: Value, revision: u64) -> ApiResponse {
    ApiResponse {
        status,
        body,
        revision: Some(revision),
    }
}

/// The 404 for one missing subresource (`missing`, `api.ts:605-607`), worded so a client can tell
/// WHICH id it got wrong.
#[must_use]
pub fn missing(what: &str, id: &str) -> ApiError {
    ApiError::not_found(format!("Unknown {what} \"{id}\"."))
}

/// The same 404 when the id lives inside a session (`api.ts:607`'s third arm).
#[must_use]
pub fn missing_in(what: &str, id: &str, session_id: &str) -> ApiError {
    ApiError::not_found(format!(
        "Unknown {what} \"{id}\" in session \"{session_id}\"."
    ))
}

/// A trimmed query value, absent when blank (`paramOf`, `api.ts:481-488`). The empty-is-absent
/// rule is load-bearing: `?q=` must not filter on an empty substring.
#[must_use]
pub fn param_of<'q>(query: &'q Query, key: &str) -> Option<&'q str> {
    query
        .get(key)
        .map(String::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
}

/// An enum-valued filter (`enumParamOf`, `api.ts:489-501`): an unrecognized value is a 400 naming
/// the parameter and every accepted spelling.
///
/// # Errors
///
/// [`ApiError::bad_request`] `Query parameter "<key>" must be one of: <list>.`
pub fn enum_param<'q>(
    query: &'q Query,
    key: &str,
    allowed: &[&'q str],
) -> Result<Option<&'q str>, ApiError> {
    let Some(value) = param_of(query, key) else {
        return Ok(None);
    };

    if allowed.contains(&value) {
        return Ok(Some(value));
    }

    Err(ApiError::bad_request(format!(
        "Query parameter \"{key}\" must be one of: {}.",
        allowed.join(", ")
    )))
}

/// The current counter of one resource, for a handler that stamps its own header
/// (`events.getRevision(resource, id)`).
#[must_use]
pub fn revision_of(ctx: &Ctx, resource: &str, id: Option<&str>) -> u64 {
    ctx.runtime.hub.revision(resource, id)
}

/// 403 that states the capability that is off, so a refusal answers WHY
/// (`capabilityDenied`, `api-errors.ts:21-23`):
/// `<operation> is not available: this deployment does not support <capability>.`
#[must_use]
pub fn capability_denied(operation: &str, capability: &str) -> ApiError {
    ApiError::forbidden(format!(
        "{operation} is not available: this deployment does not support {capability}."
    ))
}

/// `requireKnownFields` over an already-parsed object map (`api.ts:504-510`), so a handler that
/// pulled the object out of the body with [`Ctx::body_object`] can still name its own allowed set
/// and print the contract's sentence.
///
/// This is the map-shaped twin of [`contract::require_known_fields`], which takes a `Value`; the
/// two produce the same message because both report the FIRST unknown key in document order
/// (`serde_json`'s `preserve_order` is on, so that is the client's own key order - see
/// `knowledge.md` "T2").
pub fn require_body_fields(fields: &Map<String, Value>, allowed: &[&str]) -> Result<(), ApiError> {
    for key in fields.keys() {
        if !allowed.contains(&key.as_str()) {
            return Err(ApiError::bad_request(format!(
                "Unknown field \"{key}\". Allowed fields: {}.",
                allowed.join(", ")
            )));
        }
    }

    Ok(())
}

/// The same check for a nested block that must itself be an object; `where` is the path the
/// contract names in its refusal (`api.ts:534-542`, ``"<where>.settings" must be an object.``).
pub fn require_block<'v>(value: &'v Value, path: &str) -> Result<&'v Map<String, Value>, ApiError> {
    match value {
        Value::Object(fields) => Ok(fields),
        _ => Err(ApiError::bad_request(format!(
            "\"{path}\" must be an object."
        ))),
    }
}

/// A 200 page body with the collection revision on the header (`pageMeta` + `json(200, result,
/// result.revision)`, `api.ts:1488-1510`, `:1696-1704`).
///
/// `limit` echoes the EFFECTIVE page size and `next_cursor` is `null` at the end of the collection,
/// both of which `paging` already guarantees.
#[must_use]
pub fn page_response<T: Serialize>(
    ctx: &Ctx,
    revision: u64,
    slice: paging::PageSlice<T>,
) -> ApiResponse {
    let body = paging::page_slice_body(
        ctx.runtime.hub.epoch(),
        slice,
        revision,
        events::now_millis(),
    );

    with_revision(StatusCode::OK.as_u16(), body, revision)
}

/// Turns a response header map into the wire response: `content-type: application/json`,
/// `cache-control: no-store`, and the epoch/revision headers `withHeaders` stamps
/// (`api.ts:1224-1230`; `handler.ts:86` is where the content type is set).
///
/// `epoch` is `Option` because the contract stamps the epoch ONLY on a success: an error goes out
/// through a bare `Response.json` in TS (`api.ts:4030-4064`, `handler.ts:284-286`), so it carries
/// neither `X-Harness-Epoch` nor `X-Harness-Revision`. [`write_error`] passes `None` for that
/// reason; every success path passes the runtime's epoch.
#[must_use]
fn write_response(response: &ApiResponse, epoch: Option<&str>) -> Response {
    let mut builder = Response::builder()
        .status(StatusCode::from_u16(response.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR))
        .header(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json; charset=utf-8"),
        )
        .header(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));

    if let Some(epoch) = epoch {
        builder = builder.header(contract::HARNESS_EPOCH_HEADER, epoch);
    }

    if let Some(revision) = response.revision {
        builder = builder.header(contract::HARNESS_REVISION_HEADER, revision.to_string());
    }

    let body = serde_json::to_string(&response.body).unwrap_or_else(|_| "{}".to_string());

    builder
        .header(header::CONTENT_LENGTH, body.len().to_string())
        .body(Body::from(body))
        // The builder only fails on a header name/value that is not representable on the wire, and
        // every value here is generated from ASCII or a number - so this arm is unreachable in
        // practice. The honest answer when it does happen is a status-only 500, because the
        // generated body is the thing that failed.
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

/// The single error envelope, WITHOUT the contract headers (`api.ts:4030-4064` +
/// `handler.ts:284-286`).
///
/// TS's adapter answers a failure with a bare `Response.json`: `withHeaders` is applied by the
/// dispatcher's `json()` helper, and the catch arm never reaches it. So an error body carries
/// `content-type`, `cache-control` and `content-length` only - no `X-Harness-Epoch` and no
/// `X-Harness-Revision`. Wave 1 closed this port's old deviation (the epoch used to ride on every
/// JSON response, error included), which is what lets a client treat "the header is absent" as
/// "this answer is a refusal" rather than as a second protocol.
///
/// `_epoch` stays in the signature because every call site already holds the value it stamps on
/// the success arm of the same route; the error arm simply does not send it.
#[must_use]
fn write_error(error: &ApiError, _epoch: &str) -> Response {
    let response = json(
        error.status,
        serde_json::json!({ "error": { "message": error.message } }),
    );

    write_response(&response, None)
}

// ---------------------------------------------------------------------------
// The dispatcher
// ---------------------------------------------------------------------------

/// Dispatches one REST request (`api` + `dispatch`, `api.ts:3980-4064`).
///
/// The order is TS's minus the retired origin gate, and every remaining step is a contract rule
/// rather than an implementation detail:
///
/// 1. the per-root runtime, created on first use for this database root (`service.ts:515-528`);
/// 2. the mount guard, so a stale prefix names the canonical root (`api.ts:3987-3989`);
/// 3. the route match (`:3991-4001`), then the verb (`:4003-4014`);
/// 4. the handler, with the body read only if the handler asks for it (and never refused for size).
///
/// The CORS/origin policy lives at the listener edge (`server.rs`'s wildcard layer), not here: the
/// adoption decision is that every origin is admitted, so the dispatcher has no origin question to
/// ask. The services bridge supplies its own wildcard outer CORS and does not call this router's
/// layer, which is why no header here would be duplicated there.
pub async fn handle_request(root: PathBuf, request: Request) -> Response {
    let (parts, body) = request.into_parts();
    let headers = parts.headers;
    let pathname = parts.uri.path().to_owned();
    let query = parse_query(parts.uri.query());
    let method = parts.method.as_str().to_ascii_uppercase();

    // 1. The runtime for this root.
    let runtime = match runtime::runtime_for(&root) {
        Ok(runtime) => runtime,
        Err(error) => return write_error(&error, events::process_epoch()),
    };

    let epoch = runtime.epoch();
    let mount = requested_mount(&pathname);

    // 2. T13 removed the second mount: an adapter addressed at anything else is a 404 that NAMES
    // the canonical root (`api.ts:3987-3989`).
    if mount != contract::HARNESS_API_ROOT {
        return write_error(
            &ApiError::not_found(format!(
                "This server serves {}; \"{mount}\" is not mounted.",
                contract::HARNESS_API_ROOT
            )),
            &epoch,
        );
    }

    let Some(segments) = mount_segments(&pathname) else {
        return write_error(
            &ApiError::not_found(format!("Unknown API route: {method} {pathname}")),
            &epoch,
        );
    };

    // 3. The path, then the verb.
    let Some(matched) = match_route(&segments) else {
        return write_error(
            &ApiError::not_found(format!("Unknown API route: {method} {pathname}")),
            &epoch,
        );
    };

    let operation = matched
        .route
        .operations
        .iter()
        .find(|(declared, _)| *declared == method)
        .map(|(_, operation)| *operation);

    let Some(operation) = operation else {
        let allowed = allowed_methods(matched.route);
        let verb = if allowed.is_empty() {
            "GET".to_owned()
        } else {
            allowed.join(", ")
        };

        // The path is re-joined from the REQUEST segments, not from the template, exactly as
        // `api.ts:4012` prints `mount` + the caller's own path.
        let joined = if segments.is_empty() {
            mount.clone()
        } else {
            format!("{mount}/{}", segments.join("/"))
        };

        // The contract's laziness rule says a wrong verb does not PARSE the body
        // (`api.ts:4009`), and that is what this arm honours: no media-type check and no JSON decode
        // happens here. The stream is still drained, because a 405 written over a body that is
        // mid-flight makes hyper reset the socket and the client would read a connection error
        // instead of the contract's sentence - node's adapter gets that drain for free, this one
        // takes it deliberately, and in both cases the bytes are discarded rather than interpreted.
        drain(body, BODY_DRAIN_GRACE_BYTES).await;

        return write_error(
            &ApiError::method_not_allowed(format!("Use {verb} for {joined}.")),
            &epoch,
        );
    };

    // 4. The handler reads the body itself when it needs it. There is no per-route byte cap and no
    // declared-length fast refusal anymore: the unrestricted-admission wave removed both, so a
    // huge-but-well-formed document reaches the same domain validation a small one does.
    let reader = BodyReader::pending(body, &headers);
    let mut ctx = Ctx {
        runtime,
        method,
        pathname,
        query,
        params: matched.params,
        headers,
        body: reader,
    };

    let outcome = dispatch_operation(operation, &mut ctx).await;

    // The drain runs BEFORE the answer is flushed, which is the whole point of it.
    drain_unread_body(&mut ctx.body).await;

    match outcome {
        ApiOutcome::Json(Ok(response)) => write_response(&response, Some(&ctx_epoch(&ctx))),
        ApiOutcome::Json(Err(error)) => write_error(&error, &ctx_epoch(&ctx)),
        // The streaming routes: their handler already read (and validated) the body, so the drain
        // above is a no-op for them; the frames flow from the handler's own task.
        ApiOutcome::Stream(Ok(stream)) => sse_response(stream),
        ApiOutcome::Stream(Err(error)) => write_error(&error, &ctx_epoch(&ctx)),
    }
}

/// The stream still sitting in a reader nobody consumed.
fn pending_stream(reader: &mut BodyReader) -> Body {
    match reader {
        BodyReader::Pending { body, .. } => body.take().unwrap_or_else(Body::empty),
        BodyReader::Ready(_) => Body::empty(),
    }
}

/// Drains a body a handler refused WITHOUT parsing it.
///
/// The contract's laziness rule (`api.ts:4022-4024`, `:4009`) says a route that refuses before
/// looking at the body - an unknown id, a withheld capability - must not consume it, and this port
/// honours that literally: no media-type check and no JSON decode. TypeScript never sees the
/// problem because its Node adapter hands the handler an ALREADY-parsed body and the gateway
/// cancels the reader otherwise (`service.ts:378-381`, "stop the transfer rather than drain a body
/// nobody will read"). Hyper has no such luxury: the answer is flushed the moment the handler
/// returns, and a client still writing its upload reads `ConnectionReset` instead of the envelope -
/// which is what the old 16 MiB boundary proof hit when a session-domain stub answered a 2 MB body.
/// The bytes are therefore read and thrown away, bounded by the same drain grace the 405 arm uses,
/// so a client always receives its 400/404/405/415 even when its body is larger than the grace.
async fn drain_unread_body(reader: &mut BodyReader) {
    reader.drain_pending().await;
}

fn ctx_epoch(ctx: &Ctx) -> String {
    ctx.runtime.epoch()
}

/// The stream mount (`api.ts:3906-3912` + `handler.ts:245-250` + `stream/{transport,mount}.ts`).
///
/// T5c owns the whole upgrade now, so the body is one delegation: the gates, the subprotocol echo, the
/// `X-Harness-Epoch` header on the 101 and the frame conversation all live in [`crate::stream`]. The
/// honest non-upgrade answer is still TypeScript's own 400 sentence, which `crate::stream::upgrade`
/// prints for a GET that never sent the upgrade tokens - the one `queue.test.ts:1090` and
/// `view.test.ts:779` pin.
pub async fn handle_stream(root: PathBuf, request: Request) -> Response {
    stream::upgrade(root, request).await
}

/// Routes one matched operation to its handler. This is the only place a handler is named, so the
/// table above stays data.
async fn dispatch_operation(operation: Operation, ctx: &mut Ctx) -> ApiOutcome {
    match operation {
        Operation::GetRoot => ApiOutcome::Json(self::root::get_root(ctx).await),
        Operation::GetHealth => ApiOutcome::Json(self::root::get_health(ctx).await),
        Operation::GetConfig => ApiOutcome::Json(self::config::get_config(ctx).await),
        Operation::PatchConfig => ApiOutcome::Json(self::config::patch_config(ctx).await),

        Operation::GetHarnesses => ApiOutcome::Json(self::harnesses::get_harnesses(ctx).await),
        Operation::PostHarness => ApiOutcome::Json(self::harnesses::post_harness(ctx).await),
        Operation::GetHarness => ApiOutcome::Json(self::harnesses::get_harness(ctx).await),
        Operation::PatchHarness => ApiOutcome::Json(self::harnesses::patch_harness(ctx).await),
        Operation::DeleteHarness => ApiOutcome::Json(self::harnesses::delete_harness(ctx).await),
        Operation::GetHarnessInstructions => {
            ApiOutcome::Json(self::harnesses::get_harness_instructions(ctx).await)
        }
        Operation::GetHarnessInstructionText => {
            ApiOutcome::Json(self::harnesses::get_harness_instruction_text(ctx).await)
        }

        Operation::GetAgents => ApiOutcome::Json(self::agents::get_agents(ctx).await),
        Operation::GetAgent => ApiOutcome::Json(self::agents::get_agent(ctx).await),
        Operation::PatchAgent => ApiOutcome::Json(self::agents::patch_agent(ctx).await),
        Operation::DeleteAgent => ApiOutcome::Json(self::agents::delete_agent(ctx).await),

        Operation::GetTools => ApiOutcome::Json(self::tools::get_tools(ctx).await),
        Operation::GetTool => ApiOutcome::Json(self::tools::get_tool(ctx).await),
        Operation::PatchTool => ApiOutcome::Json(self::tools::patch_tool(ctx).await),
        Operation::PostToolExecution => {
            ApiOutcome::Json(self::tools::post_tool_execution(ctx).await)
        }

        Operation::GetPlugins => ApiOutcome::Json(self::plugins::get_plugins(ctx).await),
        Operation::PatchPlugin => ApiOutcome::Json(self::plugins::patch_plugin(ctx).await),

        Operation::PostModels => ApiOutcome::Json(self::models::post_models(ctx).await),

        Operation::PostKnowledgeCall => ApiOutcome::Json(self::knowledge::post_call(ctx).await),
        Operation::GetKnowledgeSnapshot => {
            ApiOutcome::Json(self::knowledge::get_snapshot(ctx).await)
        }
        Operation::PostKnowledgeFlush => ApiOutcome::Json(self::knowledge::post_flush(ctx).await),
        Operation::PostKnowledgeDispose => {
            ApiOutcome::Json(self::knowledge::post_dispose(ctx).await)
        }

        Operation::GetSessions => ApiOutcome::Json(self::sessions::get_sessions(ctx).await),
        Operation::PostSession => ApiOutcome::Json(self::sessions::post_session(ctx).await),
        Operation::GetSession => ApiOutcome::Json(self::sessions::get_session(ctx).await),
        Operation::PatchSession => ApiOutcome::Json(self::sessions::patch_session(ctx).await),
        Operation::DeleteSession => ApiOutcome::Json(self::sessions::delete_session(ctx).await),
        Operation::GetSessionDefinition => {
            ApiOutcome::Json(self::sessions::get_session_definition(ctx).await)
        }
        Operation::GetSessionUsage => {
            ApiOutcome::Json(self::sessions::get_session_usage(ctx).await)
        }
        Operation::GetSessionCommands => {
            ApiOutcome::Json(self::sessions::get_session_commands(ctx).await)
        }
        Operation::GetSessionQueue => {
            ApiOutcome::Json(self::sessions::get_session_queue(ctx).await)
        }
        Operation::GetSessionRecords => {
            ApiOutcome::Json(self::records::get_session_records(ctx).await)
        }
        Operation::PostSessionTask => {
            ApiOutcome::Json(self::sessions::post_session_task(ctx).await)
        }
        Operation::PostSessionReset => {
            ApiOutcome::Json(self::sessions::post_session_reset(ctx).await)
        }
        Operation::PostSessionCancel => {
            ApiOutcome::Json(self::sessions::post_session_cancel(ctx).await)
        }

        Operation::GetSessionActions => {
            ApiOutcome::Json(self::actions::get_session_actions(ctx).await)
        }
        Operation::PostActionAnswer => {
            ApiOutcome::Json(self::actions::post_action_answer(ctx).await)
        }

        Operation::GetSessionAgents => {
            ApiOutcome::Json(self::session_agents::get_session_agents(ctx).await)
        }
        Operation::PostSessionAgent => {
            ApiOutcome::Json(self::session_agents::post_session_agent(ctx).await)
        }
        Operation::GetSessionAgent => {
            ApiOutcome::Json(self::session_agents::get_session_agent(ctx).await)
        }
        Operation::PatchSessionAgent => {
            ApiOutcome::Json(self::session_agents::patch_session_agent(ctx).await)
        }
        Operation::DeleteSessionAgent => {
            ApiOutcome::Json(self::session_agents::delete_session_agent(ctx).await)
        }
        Operation::GetSessionAgentInstruction => {
            ApiOutcome::Json(self::session_agents::get_session_agent_instruction(ctx).await)
        }
        Operation::PatchSessionAgentInstruction => {
            ApiOutcome::Json(self::session_agents::patch_session_agent_instruction(ctx).await)
        }
        Operation::GetSessionAgentPrefix => {
            ApiOutcome::Json(self::session_agents::get_session_agent_prefix(ctx).await)
        }

        Operation::GetSessionTools => {
            ApiOutcome::Json(self::session_tools::get_session_tools(ctx).await)
        }
        Operation::PostSessionTool => {
            ApiOutcome::Json(self::session_tools::post_session_tool(ctx).await)
        }
        Operation::GetSessionTool => {
            ApiOutcome::Json(self::session_tools::get_session_tool(ctx).await)
        }
        Operation::PatchSessionTool => {
            ApiOutcome::Json(self::session_tools::patch_session_tool(ctx).await)
        }
        Operation::DeleteSessionTool => {
            ApiOutcome::Json(self::session_tools::delete_session_tool(ctx).await)
        }
        Operation::GetSessionToolSource => {
            ApiOutcome::Json(self::session_tools::get_session_tool_source(ctx).await)
        }
        Operation::PostSessionToolExecution => {
            ApiOutcome::Json(self::session_tools::post_session_tool_execution(ctx).await)
        }

        Operation::GetSessionBackgroundInstances => ApiOutcome::Json(
            self::background_instances::get_session_background_instances(ctx).await,
        ),
        Operation::DeleteSessionBackgroundInstance => ApiOutcome::Json(
            self::background_instances::delete_session_background_instance(ctx).await,
        ),

        // R1: the session-scoped plugin trio. Same handlers' rules as the two global plugin routes,
        // against THIS session's store (`api/plugins.rs`'s session section for the three differences:
        // the in-session 404 sentence, the stamped header on the list, and the per-session counter).
        Operation::GetSessionPlugins => {
            ApiOutcome::Json(self::plugins::get_session_plugins(ctx).await)
        }
        Operation::GetSessionPlugin => {
            ApiOutcome::Json(self::plugins::get_session_plugin(ctx).await)
        }
        Operation::PatchSessionPlugin => {
            ApiOutcome::Json(self::plugins::patch_session_plugin(ctx).await)
        }

        Operation::GetSessionThreads => {
            ApiOutcome::Json(self::threads::get_session_threads(ctx).await)
        }
        Operation::PostSessionThread => {
            ApiOutcome::Json(self::threads::post_session_thread(ctx).await)
        }
        Operation::GetSessionThread => {
            ApiOutcome::Json(self::threads::get_session_thread(ctx).await)
        }
        Operation::DeleteSessionThread => {
            ApiOutcome::Json(self::threads::delete_session_thread(ctx).await)
        }
        Operation::PostThreadCancel => {
            ApiOutcome::Json(self::threads::post_thread_cancel(ctx).await)
        }
        // Wave 1: `postThreadResume` is a thread-lane write like its sibling above, but it lives
        // in `turns.rs` because that is the file this wave owns (see the note at its top).
        Operation::PostThreadResume => ApiOutcome::Json(self::turns::post_thread_resume(ctx).await),
        // T27: the one REST route that streams (W1's regenerate, `api.ts:5671`).
        Operation::PostThreadRegenerate => {
            ApiOutcome::Stream(self::regenerate::post_thread_regenerate(ctx).await)
        }

        Operation::GetTranscriptMetadata => {
            ApiOutcome::Json(self::transcript::get_transcript_metadata(ctx).await)
        }
        Operation::PutTranscript => ApiOutcome::Json(self::transcript::put_transcript(ctx).await),
        Operation::GetTranscriptMessages => {
            ApiOutcome::Json(self::transcript::get_transcript_messages(ctx).await)
        }
        Operation::GetTranscriptDocument => {
            ApiOutcome::Json(self::transcript::get_transcript_document(ctx).await)
        }
        // T27: the two no-write sample routes (R4, `api.ts:6124` / `:6173`).
        Operation::PostSessionSample => {
            ApiOutcome::Json(self::sample::post_session_sample(ctx).await)
        }
        Operation::PostSessionSampleStream => {
            ApiOutcome::Stream(self::sample::post_session_sample_stream(ctx).await)
        }

        Operation::GetSessionTurns => ApiOutcome::Json(self::turns::get_session_turns(ctx).await),
        Operation::GetSessionTurn => ApiOutcome::Json(self::turns::get_session_turn(ctx).await),
        Operation::GetSessionTurnDisplay => {
            ApiOutcome::Json(self::turns::get_session_turn_display(ctx).await)
        }
        Operation::GetSessionTurnEvents => {
            ApiOutcome::Json(self::turns::get_session_turn_events(ctx).await)
        }
        Operation::GetSessionTurnStep => {
            ApiOutcome::Json(self::turns::get_session_turn_step(ctx).await)
        }
        Operation::GetSessionTurnBlock => {
            ApiOutcome::Json(self::turns::get_session_turn_block(ctx).await)
        }
        Operation::PatchSessionTurnBlock => {
            ApiOutcome::Json(self::turns::patch_session_turn_block(ctx).await)
        }
        Operation::GetSessionTurnAttachment => {
            ApiOutcome::Json(self::turns::get_session_turn_attachment(ctx).await)
        }

        Operation::StreamRoute => ApiOutcome::Json(self::root::stream_route(ctx).await),
    }
}

/// Compile-time proof that the dispatcher's future is `Send` - the bound axum's `Handler` impl
/// requires, and the reason no async helper may hold a `&Ctx` across an await: `Ctx` is `Send` but NOT
/// `Sync` (its body reader is a boxed `HttpBody`, which is `Send`-only), so `&Ctx` is not `Send`.
/// Every session-domain helper therefore either takes `&mut Ctx` or awaits nothing.
#[cfg(test)]
#[allow(dead_code)]
fn assert_dispatch_future_is_send(operation: Operation, ctx: &mut Ctx) {
    fn requires_send<F: Send>(_: &F) {}

    requires_send(&dispatch_operation(operation, ctx));
}

// ---------------------------------------------------------------------------
// Query parsing
// ---------------------------------------------------------------------------

/// `queryOf` (`api.ts:455-479`) for an axum request: the raw query string, split on `&`/`=` and
/// percent-decoded. An empty key or value survives as the empty string, which is what the
/// `param_of`/`resolve_limit` layers then treat as absent - the same shape `URLSearchParams` gives
/// `?limit=` and `?q=`.
#[must_use]
pub fn parse_query(raw: Option<&str>) -> Query {
    let mut query = Query::new();

    let Some(raw) = raw.filter(|value| !value.is_empty()) else {
        return query;
    };

    for pair in raw.split('&').filter(|pair| !pair.is_empty()) {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        let key = decode_component(key, true);

        if key.is_empty() {
            continue;
        }

        // THE REPEATED-KEY RULE: `URLSearchParams.get` answers the FIRST occurrence, so a key the
        // map already holds is SKIPPED, never overwritten (`api.ts:455-479`'s `queryOf` keeps
        // every occurrence in the URLSearchParams; `get` reads the first). This port kept the LAST
        // until T27 closed the divergence.
        query
            .entry(key)
            .or_insert_with(|| decode_component(value, true));
    }

    query
}

/// Percent-decoding for one query component; `+` is a space in a query string only
/// (`URLSearchParams` semantics, which the contract's `?q=a+b` filter depends on).
fn decode_component(raw: &str, plus_as_space: bool) -> String {
    let replaced = if plus_as_space {
        raw.replace('+', " ")
    } else {
        raw.to_owned()
    };

    percent_decode(&replaced)
}
