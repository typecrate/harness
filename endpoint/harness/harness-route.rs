//! Route bridge for the generic and chat `/v1/harness` mounts.
//!
//! The default listener keeps the original Harness root and environment. The chat groups declare
//! port 5182 and select `<AppState.database_root>/chat`; both profiles call the same Rust dispatcher
//! and WebSocket implementation. The chat groups also mount the existing `/v1/chat-assistant`
//! facade on that listener, without creating a second generation engine.
//!
//! The static `/v1/harness/stream` route must continue to win over `{*rest}` so the `harness.v1`
//! upgrade reaches `api::handle_stream`. `ANY` is deliberate: the dispatcher and stream own their
//! verb-specific 400/405 responses.

use axum::extract::{Request, State};
use axum::response::Response;

/// `ANY /v1/harness` on the generic listener.
pub async fn harness_root(
    State(state): State<crate::server::AppState>,
    request: Request,
) -> Response {
    typecrate_harness::api::handle_request(state.harness_runtime_root().into_path(), request).await
}

/// `ANY /v1/harness/stream` on the generic listener.
pub async fn harness_stream(
    State(state): State<crate::server::AppState>,
    request: Request,
) -> Response {
    typecrate_harness::api::handle_stream(state.harness_runtime_root().into_path(), request).await
}

/// `ANY /v1/harness/{*rest}` on the generic listener.
pub async fn harness_api(
    State(state): State<crate::server::AppState>,
    request: Request,
) -> Response {
    typecrate_harness::api::handle_request(state.harness_runtime_root().into_path(), request).await
}

/// Chat REST root on port 5182, using the isolated child root and chat-first provider settings.
pub async fn chat_harness_root(
    State(state): State<crate::server::AppState>,
    request: Request,
) -> Response {
    typecrate_harness::server::handle_chat_request(state.chat_runtime_root(), request).await
}

/// Chat WebSocket upgrade on port 5182, sharing the chat root's cached runtime with REST.
pub async fn chat_harness_stream(
    State(state): State<crate::server::AppState>,
    request: Request,
) -> Response {
    typecrate_harness::server::handle_chat_stream(state.chat_runtime_root(), request).await
}

/// Chat REST resources on port 5182, using the same isolated root as the other two mounts.
pub async fn chat_harness_api(
    State(state): State<crate::server::AppState>,
    request: Request,
) -> Response {
    typecrate_harness::server::handle_chat_request(state.chat_runtime_root(), request).await
}

/// The existing public facade on the chat listener. Constructing the mount is pure identity work;
/// `handle_request` answers early health before it resolves the chat runtime.
pub async fn chat_assistant_facade(
    State(state): State<crate::server::AppState>,
    request: Request,
) -> Response {
    let mount = request
        .extensions()
        .get::<typecrate_harness::chat_assistant::ChatAssistantMount>()
        .cloned()
        .unwrap_or_else(|| {
            typecrate_harness::chat_assistant::ChatAssistantMount::new(
                state.chat_runtime_root(),
                crate::server::CHAT_SERVICE_PORT,
            )
        });

    typecrate_harness::chat_assistant::handle_request(&mount, request).await
}

crate::service_routes! {
    // Generic listener: unchanged root and runtime independence.
    "/v1/harness" => {
        ANY: harness_root, "Underload harness service document";
    };

    "/v1/harness/stream" => {
        ANY: harness_stream, "Underload harness realtime stream (harness.v1 WebSocket)";
    };

    "/v1/harness/{*rest}" => {
        ANY: harness_api, "Underload harness API resources";
    };

    // Chat listener: the same three mounts, a distinct port and the child `chat` root.
    "/v1/harness" => {
        ANY: chat_harness_root, "Chat Harness service document on port 5182";
    }, port: 5182;

    "/v1/harness/stream" => {
        ANY: chat_harness_stream, "Chat Harness realtime stream on port 5182 (harness.v1 WebSocket)";
    }, port: 5182;

    "/v1/harness/{*rest}" => {
        ANY: chat_harness_api, "Chat Harness API resources on port 5182";
    }, port: 5182;

    // The public facade shares the chat listener and child root. Its early health arm does not
    // resolve the store; data operations delegate through the same chat dispatcher as above.
    "/v1/chat-assistant" => {
        ANY: chat_assistant_facade, "Chat assistant service document on port 5182";
    }, port: 5182;

    "/v1/chat-assistant/{*rest}" => {
        ANY: chat_assistant_facade, "Chat assistant API resources on port 5182";
    }, port: 5182;
}

// Memory-root integration remains separate: A3's Store::open_memory work will replace the durable
// root handle at the runtime/server boundary without changing these listener or facade mounts.
