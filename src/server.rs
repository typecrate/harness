//! The axum surface: one mount, one router factory, one graceful-shutdown serve helper.
//!
//! TypeScript origin: the two ADAPTERS of `src/server/api.ts`, merged into one because the Rust port
//! has one transport: `src/server/handler.ts` (`createHarnessHandler`, the standalone node:http
//! adapter) and `src/server/service.ts` (`createHarnessServiceHandler`, the gateway adapter). Both
//! do the same four things, and `service.ts:553-556` states the ordering rule this file copies -
//! "a 413 must not require a store, but reading a stream needs no store either - the order only
//! matters because a rejected runtime creation should answer before any body work" - which is why
//! nothing here touches the filesystem: the root is carried as data and `api::handle_request`
//! resolves the runtime per request.
//!
//! THE ONE MOUNT (`harness-api.ts:39`, `api.ts:282-283`): `STANDALONE_MOUNT` and `SERVICE_MOUNT` are
//! the same constant, so the paths below are the paths the contract publishes. There is no `/api`
//! alias and no second mount (`api.ts:3984-3989`), and everything outside the mount is a 404 that
//! NAMES `/v1/harness` - which the fallback route does by handing the request to the same
//! dispatcher rather than by inventing a second 404 message.
//!
//! THE DELIVERY SURFACE (added by the C3 port of `src/server/start.ts:396-414` + `src/server/static.ts`)
//! -----------------------------------------------------------------------------------------------------
//! A standalone listener answers three things, in this order, and the order comes straight out of
//! `start.ts:404-414`:
//!
//! ```text
//!   1. the dispatcher        - every path under /v1/harness (`handler.ts:277` takes the mount and
//!                              hands over everything else)
//!   2. the static mirror     - GET/HEAD inside a directory the HOST named (`static.ts:72`)
//!   3. plain `Not found`     - `start.ts:165-174`, text/plain, 10 bytes, no mention of the mount
//! ```
//!
//! Those three steps are the whole surface: `Delivery` carries the assets root and nothing else,
//! because the reference has no HTML document of its own - `api.ts:6149-6320` publishes the route
//! list, `start.ts:404-414` answers the rest with the mirror or `sendNotFound`, and
//! `static.ts:21-25` has no `/docs` arm. `docs_page`/`GET /docs` was a crate invention and is gone.
//! The delivery half defaults to OFF, so `router()` - the shape the `packages/typecrate/services`
//! gateway mounts - keeps serving exactly the contract surface it served before, including step 3's
//! replacement by the dispatcher's mount sentence.

use std::future::Future;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use axum::Router;
use axum::body::Body;
use axum::extract::{DefaultBodyLimit, Request, State};
use axum::http::{HeaderName, HeaderValue, Method, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::any;
use tokio::net::TcpListener;

use crate::api;
use crate::contract;
use crate::error::ApiError;
use crate::runtime::{self, RuntimeRoot};
use crate::static_files::{self, StaticMirror};

/// The non-contract half of one listener: the built UI mirror, and nothing else.
///
/// BOTH ARE OFF BY DEFAULT, and that default is the reference's, not a convenience: `start.ts:396-402`
/// states that "this server no longer carries a default" for the static root and `dev.ts:123` passes
/// `staticRoot: null`, so an API-only host - the `packages/typecrate/services` gateway mount above all
/// - gets exactly the surface it had before this type existed.
///
/// It is data rather than a live handler for the same reason the database root is data: the router is
/// built once per process and a mirror is a directory, not a resource.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Delivery {
    /// The directory to serve outside the API mount (`start.ts:400-402`'s resolved `staticRoot`).
    /// `None` is the mirror being OFF, which is the reference's contract for a bare listener.
    pub static_root: Option<PathBuf>,
}

impl Delivery {
    /// A listener that serves the mirror at `root` and nothing else.
    #[must_use]
    pub fn with_static_root(root: impl Into<PathBuf>) -> Self {
        Self {
            static_root: Some(root.into()),
        }
    }

    /// True when this listener answers anything outside the mount, which is what decides the terminal
    /// 404: a listener with a delivery surface ends at `start.ts:165-174`'s plain-text `Not found`,
    /// and a pure API listener keeps the dispatcher's JSON sentence naming `/v1/harness`.
    #[must_use]
    pub fn serves_outside_mount(&self) -> bool {
        self.static_root.is_some()
    }
}

/// The frozen state one router carries: the root it dispatches against plus the built mirror.
#[derive(Clone)]
struct Surface {
    /// Durable path or independent memory identity used by every dispatcher and the facade.
    database_root: RuntimeRoot,
    /// The built UI mirror, already rooted at a normalised directory (`static.ts:31-32`).
    mirror: Option<StaticMirror>,
    /// True when this listener serves ANYTHING outside the mount, which is what picks the terminal
    /// 404: the reference's plain `Not found` here, the dispatcher's mount sentence otherwise.
    serves_outside: bool,
    /// Selects the chat-first provider environment while reusing the same dispatcher and static
    /// mirror. The generic surface keeps the process's ordinary Harness environment.
    chat: bool,
    /// The actual bound listener port reported by the chat-assistant health document. Keeping this
    /// beside the root leaves the later memory-root handle independent of listener identity.
    chat_port: u16,
}

impl Surface {
    fn with_profile(
        database_root: RuntimeRoot,
        delivery: &Delivery,
        chat: bool,
        chat_port: u16,
    ) -> Self {
        Self {
            database_root,
            // Built once, like `createStaticHandler(root)` (`static.ts:31`): the root is normalised at
            // construction so every request's containment test compares two clean paths.
            mirror: delivery
                .static_root
                .as_ref()
                .map(|root| StaticMirror::new(root.clone())),
            serves_outside: delivery.serves_outside_mount(),
            chat,
            chat_port,
        }
    }

    /// Dispatches the public facade without preparing the Harness runtime. In particular, the
    /// early `/health` arm stays store-independent; only facade data operations reach the shared
    /// chat dispatcher through `handle_chat_request`.
    async fn facade(&self, request: Request) -> Response {
        let mount = crate::chat_assistant::ChatAssistantMount::new(
            self.database_root.clone(),
            self.chat_port,
        );

        crate::chat_assistant::handle_request(&mount, request).await
    }

    /// Dispatches REST through the selected runtime configuration. Chat pre-builds the root with
    /// `runtime_for_with`; the subsequent dispatcher lookup then reuses that exact cached runtime.
    async fn rest(&self, request: Request) -> Response {
        if self.chat {
            handle_chat_request(self.database_root.clone(), request).await
        } else {
            api::handle_request(self.database_root.clone().into_path(), request).await
        }
    }

    /// Dispatches the WebSocket upgrade through the same selected runtime as REST.
    async fn stream(&self, request: Request) -> Response {
        if self.chat {
            handle_chat_stream(self.database_root.clone(), request).await
        } else {
            api::handle_stream(self.database_root.clone().into_path(), request).await
        }
    }
}

// ---------------------------------------------------------------------------
// The unrestricted cross-origin policy (standalone listener)
// ---------------------------------------------------------------------------
//
// The deployment decision of 2026-12-11 is that this listener is a trusted-LAN, unauthenticated
// control plane: every origin, every port and every path is admitted, and the browser-origin gates
// that used to live in `api/mod.rs` and `stream/mod.rs` are gone. What a browser still needs is a
// permissive CORS answer, so this router carries ONE outermost layer that:
//
//   * answers every CORS preflight (`OPTIONS` + `Access-Control-Request-Method`) with a header-only
//     `204` before routing, so a preflight to a REST path, the stream mount, a static mirror path or
//     the terminal 404 all succeed;
//   * decorates EVERY other response - success, error, static file, plain `Not found` and the
//     WebSocket 101 - with `Access-Control-Allow-Origin: *`,
//     `Access-Control-Allow-Methods: *`, `Access-Control-Allow-Headers: *, Authorization` and
//     `Access-Control-Allow-Private-Network: true`.
//
// `Access-Control-Allow-Headers` names `Authorization` explicitly because the wildcard does not
// cover that header under the Fetch spec: a page that sends a bearer token on a preflight would be
// blocked even with `*`, and this deployment has no credential to protect anyway. `Authorization`
// is therefore advertised, never required.
//
// NO `Access-Control-Allow-Credentials`: the policy admits every origin, and combining credentials
// with a wildcard is both forbidden by the Fetch spec and unnecessary here.
//
// The services gateway already mounts its own wildcard outer CORS (`packages/typecrate/services/
// src/server/mod.rs`), and its harness bridge calls `api::handle_request` directly rather than this
// router, so no header is added twice there and the dispatcher itself stays header-neutral.

/// The Chrome-specified `Access-Control-Allow-Private-Network` header is not in the `http` crate's
/// static table, so the compile-time name is spelled once here.
const PRIVATE_NETWORK_ALLOW_HEADER: HeaderName =
    HeaderName::from_static("access-control-allow-private-network");

/// The wildcard used by the three `Access-Control-Allow-*` headers.
const CORS_ALLOW_ALL: &str = "*";

/// The allow-headers value: the wildcard plus the one header the Fetch spec refuses to wildcard.
const CORS_ALLOW_HEADERS: &str = "*, Authorization";

/// The response headers a browser may read from the harness REST and stream surfaces.
///
/// This is intentionally an explicit list rather than `*`: clients use the epoch for stale-read
/// rejection and the revision for page/replay reconciliation, and the contract names both headers.
pub const HARNESS_EXPOSE_HEADERS: &str = "X-Harness-Epoch, X-Harness-Revision";

/// Adds the listener's cross-origin headers to `response`, replacing anything a handler set for
/// them so the advertised policy is the transport's and no route can quietly narrow it.
#[must_use]
fn with_cors_headers(mut response: Response) -> Response {
    let headers = response.headers_mut();
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_ORIGIN,
        HeaderValue::from_static(CORS_ALLOW_ALL),
    );
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_METHODS,
        HeaderValue::from_static(CORS_ALLOW_ALL),
    );
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_HEADERS,
        HeaderValue::from_static(CORS_ALLOW_HEADERS),
    );
    // Name the two harness identity headers explicitly. A wildcard would also expose implementation
    // headers and would hide the epoch/revision contract from clients that enumerate this value.
    headers.insert(
        header::ACCESS_CONTROL_EXPOSE_HEADERS,
        HeaderValue::from_static(HARNESS_EXPOSE_HEADERS),
    );
    // PNA is answered `true` rather than echoed: a client that did not ask ignores it, and a client
    // that did (a public page fetching a LAN address) must not re-negotiate after a redirect.
    headers.insert(
        PRIVATE_NETWORK_ALLOW_HEADER,
        HeaderValue::from_static("true"),
    );
    // A wildcard origin cannot be combined with credentials; never leave a route-authored value.
    headers.remove(header::ACCESS_CONTROL_ALLOW_CREDENTIALS);

    response
}

/// A CORS preflight: an `OPTIONS` that declares the verb it wants to send next. A plain `OPTIONS`
/// with no `Access-Control-Request-Method` is not a preflight and keeps flowing to the router (which
/// answers the dispatcher's 405 or the mirror's 404), exactly as the services gateway documents.
#[must_use]
fn is_cors_preflight(request: &Request) -> bool {
    request.method() == Method::OPTIONS
        && request
            .headers()
            .contains_key(header::ACCESS_CONTROL_REQUEST_METHOD)
}

/// The outermost layer of the standalone router: a preflight `204` before routing, otherwise the
/// routed response with [`with_cors_headers`] applied.
///
/// The chat profile is supplied explicitly so a generic router never adopts the facade's policy
/// merely because a request happens to use the `/v1/chat-assistant` path. The facade answers EVERY
/// OPTIONS in its namespace (including a bare OPTIONS without `Access-Control-Request-Method`),
/// so its fixed method union and validated header echo must be returned before the generic outer
/// decorator can replace them with the harness wildcard values.
async fn cors_policy(State(chat): State<bool>, request: Request, next: Next) -> Response {
    if chat
        && crate::chat_assistant::is_chat_assistant_path(request.uri().path())
        && crate::chat_assistant::is_cors_preflight(&request)
    {
        return crate::chat_assistant::answer_cors_preflight(request.headers());
    }

    if is_cors_preflight(&request) {
        // Body-less by definition, and no media type is claimed: the CORS answer IS the response.
        return with_cors_headers(StatusCode::NO_CONTENT.into_response());
    }

    with_cors_headers(next.run(request).await)
}

/// The whole HTTP surface, frozen with the database root it serves and no delivery surface.
///
/// The root is the router's only state, and it is a `PathBuf` rather than a live runtime: the store
/// is created on the FIRST request for that root (`src/server/runtime.ts:299-308`, and the same
/// lazy rule `runtime.ts:3-11` states for the route modules - "route modules only describe a URL and
/// a handler"). A process that serves several roots therefore registers several of these routers,
/// each with its own store, registry and epoch, and `--database-root` is just the single-root case.
///
/// * `ANY {root}` - the bootstrap document plus every host route (`api.ts:3925-3974`);
/// * `ANY {root}/stream` - the realtime upgrade (`api.ts:3906-3912` until T5c takes it over);
/// * `ANY {root}/{*rest}` - every mount-relative path, including the 404 and 405 answers;
/// * fallback - anything outside the mount, which the dispatcher answers with the mount sentence.
///
/// `any` rather than a per-verb registration is deliberate: the 405 sentence names the allowed
/// verbs of the matched ROUTE (`api.ts:4006-4013`), which only the dispatcher can print, so axum
/// must not answer the verb test itself.
///
/// No `#[must_use]` on this factory: `axum::Router` is itself `#[must_use]` (axum-0.8.9
/// `src/routing/router.rs`), and restating it is `clippy::double_must_use` - the same rule
/// `packages/typecrate/services/src/server/mod.rs:289-291` documents for its own `app()`.
pub fn router(database_root: impl Into<RuntimeRoot>) -> Router {
    // The API-only shape: the mount plus the same CORS layer every listener carries. Which 404
    // answers an out-of-mount path is unchanged (the dispatcher's mount sentence), and this is the
    // shape the standalone executable binds before it adds a mirror. The `typecrate-services`
    // gateway does NOT call this factory - it mounts `api::handle_request` in its own router and
    // supplies its own outer CORS - so no header is applied twice there.
    router_with(database_root, Delivery::default())
}

/// The same surface plus the delivery half: the static mirror.
///
/// THE ORDER IS THE REFERENCE'S (`start.ts:404-414`):
///
/// ```text
///   api(request)              -> the mount, always first; `handler.ts:277` hands over everything else
///   mirror(request)           -> GET/HEAD inside the mirror root only (`static.ts:72`)
///   plain `Not found`         -> `start.ts:165-174`, text/plain, does NOT name the mount
/// ```
///
/// The mount keeps its registrations, so a request under `/v1/harness` never reaches the mirror -
/// which is what keeps `GET /v1/harness/health` a dispatcher answer even on a listener whose mirror
/// happens to contain a `v1` directory.
pub fn router_with(database_root: impl Into<RuntimeRoot>, delivery: Delivery) -> Router {
    router_with_profile(
        database_root.into(),
        delivery,
        false,
        crate::listen::DEFAULT_PORT,
    )
}

/// The chat profile of [`router_with`]: the Harness mount, stream, static mirror and public
/// `/v1/chat-assistant` facade share one listener, with `CHAT_ASSISTANT_*` provider mapping applied
/// when each root is first built.
///
/// The declared default port is used only for direct router construction. Servers with an already
/// bound socket use [`chat_router_with_port`] so `/v1/chat-assistant/health` reports the actual port,
/// including an OS-assigned port from `--port 0`/`auto`.
pub fn chat_router_with(database_root: impl Into<RuntimeRoot>, delivery: Delivery) -> Router {
    chat_router_with_port(database_root, delivery, crate::listen::CHAT_DEFAULT_PORT)
}

/// Builds the chat router with the listener's actual bound port for facade health identity.
pub fn chat_router_with_port(
    database_root: impl Into<RuntimeRoot>,
    delivery: Delivery,
    chat_port: u16,
) -> Router {
    router_with_profile(database_root.into(), delivery, true, chat_port)
}

/// API-only chat router, the counterpart of [`router`].
pub fn chat_router(database_root: impl Into<RuntimeRoot>) -> Router {
    chat_router_with(database_root, Delivery::default())
}

fn router_with_profile(
    database_root: RuntimeRoot,
    delivery: Delivery,
    chat: bool,
    chat_port: u16,
) -> Router {
    let mount = contract::HARNESS_API_ROOT;
    let facade_mount = crate::chat_assistant::CHAT_ASSISTANT_ROOT;

    let router = Router::new()
        .route(mount, any(rest))
        .route(contract::HARNESS_WS_STREAM_PATH, any(stream))
        .route(&format!("{mount}/{{*rest}}"), any(rest));

    // The facade is chat-only. Register it beside the Harness mount on the SAME router so REST,
    // SSE and the WebSocket stream retain the existing dispatcher, static mirror and CORS layer.
    let router = if chat {
        router
            .route(facade_mount, any(facade))
            .route(&format!("{facade_mount}/{{*rest}}"), any(facade))
    } else {
        router
    };

    router
        // One fallback for everything outside the API mounts. Registering the mirror as a `get(...)`
        // route instead would make axum answer a `POST /index.html` with its own 405, while the
        // reference answers that request with the plain 404 (`static.ts:72` declines a write verb and
        // `start.ts:409` then sends `Not found`). One handler keeps the verb answers the reference's.
        .fallback(delivery_fallback)
        // `DefaultBodyLimit::disable()` keeps every FUTURE extractor unbounded too: the dispatcher
        // streams the body itself and never consults this layer, but a route added later that uses
        // `Json`/`Bytes` must not silently reintroduce a 2 MB framework cap (axum's default) after
        // the contract stopped publishing one.
        .layer(DefaultBodyLimit::disable())
        // The cross-origin policy is OUTERMOST, so it wraps the routes, the fallback, the body
        // limit's own rejection and every handler answer. `.layer` after `.with_state` would erase
        // the state type this router does not mention; the order above is the one that keeps
        // `cors_policy` above everything.
        // The boolean is middleware-local state, not the Surface router state: generic and chat
        // routers share this function without changing their public factory signatures.
        .layer(middleware::from_fn_with_state(chat, cors_policy))
        .with_state(Surface::with_profile(
            database_root,
            &delivery,
            chat,
            chat_port,
        ))
}

async fn rest(State(surface): State<Surface>, request: Request) -> Response {
    surface.rest(request).await
}

async fn stream(State(surface): State<Surface>, request: Request) -> Response {
    surface.stream(request).await
}

async fn facade(State(surface): State<Surface>, request: Request) -> Response {
    surface.facade(request).await
}

/// Builds (or reuses) the chat runtime for `database_root` with the mapped provider settings.
///
/// `runtime_for_with` is the existing injected-configuration seam: the first chat request owns the
/// chat environment, while the generic listener can independently build its own root from
/// `HARNESS_*`. Later requests reuse the cached runtime and do not construct another engine.
///
/// # Errors
///
/// Returns the ordinary Harness configuration/support refusal before the dispatcher sees the request.
pub fn prepare_chat_runtime(database_root: &Path) -> Result<(), ApiError> {
    prepare_chat_runtime_root(&RuntimeRoot::from_path(database_root))
}

/// Parses and composes the chat deployment manifest for one root without opening its store.
///
/// Standalone and Services call this before their first bind; data requests call the same idempotent
/// preparation through [`prepare_chat_runtime_root`]. Generic Harness entry points never read the
/// chat manifest variable.
pub fn prepare_chat_deployment_root(database_root: &RuntimeRoot) -> Result<(), ApiError> {
    runtime::prepare_chat_deployment(database_root)
}

/// Prepares a chat runtime for either root representation with the mapped provider settings.
pub fn prepare_chat_runtime_root(database_root: &RuntimeRoot) -> Result<(), ApiError> {
    prepare_chat_deployment_root(database_root)?;
    let environment = crate::environment::harness_runtime_env();
    let config = crate::listen::chat_server_config(&environment)?;

    runtime::runtime_for_chat_root(database_root, config).map(|_| ())
}

/// The chat-first REST adapter used by both the standalone chat router and the services bridge.
pub async fn handle_chat_request(
    database_root: impl Into<RuntimeRoot>,
    request: Request,
) -> Response {
    let database_root = database_root.into();
    if let Err(error) = prepare_chat_runtime_root(&database_root) {
        return runtime_error(error);
    }

    api::handle_request(database_root.into_path(), request).await
}

/// The chat-first WebSocket adapter, sharing the same cached runtime as [`handle_chat_request`].
pub async fn handle_chat_stream(
    database_root: impl Into<RuntimeRoot>,
    request: Request,
) -> Response {
    let database_root = database_root.into();
    if let Err(error) = prepare_chat_runtime_root(&database_root) {
        return runtime_error(error);
    }

    api::handle_stream(database_root.into_path(), request).await
}

/// Writes a runtime-preparation refusal with the dispatcher's error envelope and no epoch/revision
/// headers. The outer CORS layer still decorates it like every other response.
fn runtime_error(error: ApiError) -> Response {
    let ApiError { status, message } = error;
    let body = serde_json::json!({ "error": { "message": message } });
    let text = serde_json::to_string(&body).unwrap_or_else(|_| "{}".to_string());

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

/// Every path outside the API mount, in the reference's order.
async fn delivery_fallback(State(surface): State<Surface>, request: Request) -> Response {
    let path = request.uri().path();

    // `handler.ts:277` decides by `pathname.startsWith(STANDALONE_MOUNT)`, NOT by segment: a path
    // like `/v1/harnessXYZ` is the DISPATCHER's (it 404s the mount sentence there), and the mirror
    // must not turn it into the entry document. The router only registers the exact mount and
    // `{mount}/{*rest}`, so this is where the remaining prefix-shaped paths are routed.
    if path.starts_with(contract::HARNESS_API_ROOT) {
        return surface.rest(request).await;
    }

    // 1. The mirror owns everything outside the mount (`handler.ts:277`), for the two verbs it
    //    accepts (`static.ts:72`). A decline is not an answer: it falls through.
    if let Some(mirror) = &surface.mirror
        && let Some(reply) = mirror.handle(request.method(), path)
    {
        return reply.into_response();
    }

    // 2. A listener that serves a mirror ends where `start.ts:409` ends: the plain `Not found`.
    //    This is also the answer a POST/PUT/PATCH/DELETE to a mirror path gets - NOT a 405,
    //    because nothing in the reference 405s an unmounted path.
    if surface.serves_outside {
        return plain_not_found();
    }

    // 3. No delivery surface at all: the dispatcher's mount sentence, unchanged from before.
    surface.rest(request).await
}

/// `start.ts:165-174`: 404, `text/plain; charset=utf-8`, body `Not found`, and no mention of the
/// mount. Kept here rather than in `static_files` because this is the listener's terminal answer.
fn plain_not_found() -> Response {
    Response::builder()
        .status(StatusCode::NOT_FOUND)
        .header(header::CONTENT_TYPE, static_files::NOT_FOUND_TYPE)
        .header(header::CONTENT_LENGTH, static_files::NOT_FOUND_BODY.len())
        .body(Body::from(static_files::NOT_FOUND_BODY))
        .expect("a literal header set builds")
}

/// Binds `addr` and serves the API-only router until `shutdown` resolves.
pub async fn serve<F>(database_root: PathBuf, addr: SocketAddr, shutdown: F) -> std::io::Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    let listener = TcpListener::bind(addr).await?;

    serve_on(listener, database_root, shutdown).await
}

/// Binds `addr` and serves the router PLUS a delivery surface (the mirror) until `shutdown` resolves.
pub async fn serve_with<F>(
    database_root: PathBuf,
    addr: SocketAddr,
    delivery: Delivery,
    shutdown: F,
) -> std::io::Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    let listener = TcpListener::bind(addr).await?;

    serve_on_with(listener, database_root, delivery, shutdown).await
}

/// Serves an already-bound listener, which is what lets the executable print the address it REALLY
/// got (`--port 0` asks for any free port, so the requested address is not the answer) and what
/// lets a test hold a socket on `127.0.0.1:0`.
///
/// The shutdown arm runs the stream half of the host's close step BEFORE the listener finishes
/// draining (`start.ts:319-340` closes the mount, then disposes the store): every live connection
/// gets its `error` frame plus close `1001` while the socket is still open, and the store stops
/// claiming queued work so a turn that has not started cannot start behind the drain. An upgraded
/// WebSocket is an in-flight request to hyper, so a stream that is never told to leave would hold
/// graceful shutdown open until the client's own timeout.
pub async fn serve_on<F>(
    listener: TcpListener,
    database_root: PathBuf,
    shutdown: F,
) -> std::io::Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    serve_on_with(listener, database_root, Delivery::default(), shutdown).await
}

/// [`serve_on`] for a listener that also serves the built UI mirror. The
/// WebSocket upgrade wiring is identical either way: `listen` needs nothing beyond this router to
/// accept an upgrade at `/v1/harness/stream`, because the stream route is registered on the same
/// listener (`start.ts:416-419` attaches the upgrade to the ONE server that answers the REST mount).
pub async fn serve_on_with<F>(
    listener: TcpListener,
    database_root: impl Into<RuntimeRoot>,
    delivery: Delivery,
    shutdown: F,
) -> std::io::Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    serve_on_profile_with(listener, database_root.into(), delivery, shutdown, false).await
}

/// [`serve_on_with`] with the chat runtime profile and the same graceful-shutdown ordering.
pub async fn serve_chat_on_with<F>(
    listener: TcpListener,
    database_root: impl Into<RuntimeRoot>,
    delivery: Delivery,
    shutdown: F,
) -> std::io::Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    serve_on_profile_with(listener, database_root.into(), delivery, shutdown, true).await
}

async fn serve_on_profile_with<F>(
    listener: TcpListener,
    database_root: RuntimeRoot,
    delivery: Delivery,
    shutdown: F,
    chat: bool,
) -> std::io::Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    let closing = database_root.clone();
    let router = if chat {
        // Read the socket's bound port, not the requested `0`/`auto` sentinel, before the listener
        // is moved into axum. This is the identity the facade health document must publish.
        let chat_port = listener.local_addr()?.port();
        chat_router_with_port(database_root, delivery, chat_port)
    } else {
        router_with(database_root, delivery)
    };

    axum::serve(listener, router)
        .with_graceful_shutdown(async move {
            shutdown.await;

            begin_shutdown_root(&closing);
        })
        .await
}

/// Stops claiming queued work and closes every live stream of `database_root` with `1001`
/// (`start.ts:319-327`'s mount close, and `sessions.ts:8638 dispose`'s `shuttingDown` flag).
///
/// A root with no runtime yet served no request and holds no socket, so this answers quietly. The
/// durable checkpoint stays a separate step ([`flush`]), because that is the part that can fail and
/// the part an embedder may want to order differently — the `typecrate-services` gateway owns its own
/// listener, so it calls this from its own process-exit path rather than from `serve_on`.
pub fn begin_shutdown(database_root: &Path) {
    begin_shutdown_root(&RuntimeRoot::from_path(database_root));
}

/// Begins shutdown for one durable or memory runtime identity. Cached `Arc` clones keep in-flight
/// requests alive; no root directory is removed by this operation.
pub fn begin_shutdown_root(database_root: &RuntimeRoot) {
    let Some(active) = runtime::cached_runtime_root(database_root) else {
        return;
    };

    active.store.begin_shutdown();
    active.close_streams(STREAM_SHUTDOWN_CODE);
    if active.store.is_memory() {
        // Memory has no durable checkpoint, but its live host view still synchronizes before the
        // cache identity is pruned. In-flight Arcs remain alive; only the cache entry is removed.
        let _ = active.save();
        runtime::evict_runtime_root(database_root);
    }
}

/// [`begin_shutdown`] for EVERY root this process cached, for a host that serves several roots and
/// owns the listener (`typecrate-services`' executable).
pub fn begin_shutdown_all() {
    for active in runtime::cached_runtimes() {
        active.store.begin_shutdown();
        active.close_streams(STREAM_SHUTDOWN_CODE);
        if active.store.is_memory() {
            let _ = active.save();
        }
    }
    // The final flush remains responsible for durable checkpoints. Memory cache identities and
    // streams are already closed here, so prune them without changing durable cache ownership.
    runtime::evict_memory_runtimes();
}

/// The close code a graceful host shutdown sends (`stream/protocol.ts`'s `GOING_AWAY` arm: 1001,
/// which the connection turns into an `error` frame with that `close_code` and then the close).
pub const STREAM_SHUTDOWN_CODE: u16 = 1001;

/// Writes the final durable document for `database_root` on the way out: the live sessions, the
/// registry rows, the tombstones and the saved provider pair.
///
/// This is the honest form of TS's `store.dispose()` + `store.drainIo()` close step
/// (`start.ts:328-340`): the TS store queues its graceful document and awaits the IO drain, while
/// this crate's store writes every document synchronously inside the mutation that produced it
/// (`knowledge.md` "T3": durability gates the receipt), so there is no queue left to drain - and a
/// final checkpoint is still what turns "the last write was acknowledged" into "the last write is on
/// disk". An in-memory-only root (`persist: false`) answers `Ok` without touching the disk.
///
/// A root with no runtime yet has nothing to flush: no request ever created state to lose.
pub fn flush(database_root: &Path) -> Result<(), ApiError> {
    flush_root(&RuntimeRoot::from_path(database_root))
}

/// Flushes one runtime identity. Memory runtimes still drain their streams and host state, but
/// `HarnessRuntime::save` skips the durable document and agent overlay writes.
pub fn flush_root(database_root: &RuntimeRoot) -> Result<(), ApiError> {
    let Some(active) = runtime::cached_runtime_root(database_root) else {
        return Ok(());
    };

    // `begin_shutdown` already ran in `serve_on`'s arm for a standalone listener; repeating it is
    // what makes this callable on its own (an embedder that never went through `serve_on`), and both
    // steps are idempotent.
    let result = active.shutdown();
    if active.store.is_memory() {
        // The durable checkpoint is unchanged. A memory root has no document to flush, so its cache
        // entry and switch state can be pruned after the live host view has been synchronized.
        runtime::evict_runtime_root(database_root);
    }
    result
}

/// Flushes every cached runtime after all listeners have drained.
///
/// Services can serve the generic root and the chat child root from one process. `begin_shutdown_all`
/// closes their streams first; this final checkpoint must then visit both roots, not just the root
/// named by the default listener. Failures are aggregated so one bad root cannot hide another.
///
/// # Errors
///
/// Returns an internal error containing every root's checkpoint failure message.
pub fn flush_all() -> Result<(), ApiError> {
    let failures: Vec<String> = runtime::cached_runtimes()
        .iter()
        .filter_map(|active| active.shutdown().err())
        .map(|error| error.message)
        .collect();

    // Memory entries have no durable checkpoint to retain. Prune them after every cached Arc has
    // had its shutdown/save attempt; durable entries remain cached exactly as before.
    runtime::evict_memory_runtimes();

    if failures.is_empty() {
        Ok(())
    } else {
        Err(ApiError::internal(failures.join("; ")))
    }
}
