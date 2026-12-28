//! Native knowledge control routes under `/v1/harness/knowledge`.
//!
//! These Typecrate-owned extensions expose the deployment's ONE `KnowledgeBase` without creating
//! a second engine. The request envelope separates trusted caller metadata (`context.owner`) from
//! the native six-verb `operation` DTO. Responses use snake_case REST fields, while `operation`
//! and the nested native snapshot keep their established domain camelCase spelling.

use serde::Serialize;
use serde_json::{Map, Value};

use crate::api::{self, ApiResult, Ctx};
use crate::contract;
use crate::error::ApiError;
use crate::store::knowledge::{
    KnowledgeRejection, KnowledgeStatus as NativeKnowledgeStatus, MAX_TAG,
};

/// Maps the engine's coded rejection onto the existing HTTP status/error-envelope conventions.
fn knowledge_error(rejection: KnowledgeRejection) -> ApiError {
    match rejection.code {
        "EKNOWLEDGE_NOT_FOUND" => ApiError::not_found(rejection.message),
        "EKNOWLEDGE_REV" => ApiError::conflict(rejection.message),
        // Input, id, limit and reference failures are malformed call/operation rejections.
        _ => ApiError::bad_request(rejection.message),
    }
}

/// Converts the store's atomic status into the public snake_case DTO.
fn control_status(status: NativeKnowledgeStatus) -> contract::KnowledgeControlStatus {
    contract::KnowledgeControlStatus {
        store_rev: status.store_rev,
        persistent: status.persistent,
        pending: status.pending,
        diagnostics: status.diagnostics,
    }
}

/// Serializes one typed response without changing the dispatcher's JSON/error conventions.
fn response<T: Serialize>(body: T) -> Result<Value, ApiError> {
    serde_json::to_value(body).map_err(|error| ApiError::internal(error.to_string()))
}

/// Reads the optional trusted owner from `context.owner`. Blank, non-string, unknown-field and
/// over-long owners are refused instead of silently becoming unowned or leaking into operation data.
fn context_owner(fields: &Map<String, Value>) -> Result<Option<String>, ApiError> {
    let Some(context) = fields.get("context") else {
        return Ok(None);
    };
    let context = api::require_block(context, "body.context")?;
    api::require_body_fields(context, &["owner"])?;

    let Some(owner) = context.get("owner") else {
        return Ok(None);
    };
    let Some(owner) = owner.as_str() else {
        return Err(ApiError::bad_request(
            "\"body.context.owner\" must be a string.",
        ));
    };
    let owner = owner.trim();

    if owner.is_empty() {
        return Err(ApiError::bad_request(
            "\"body.context.owner\" must not be blank when provided.",
        ));
    }
    if owner.encode_utf16().count() > MAX_TAG {
        return Err(ApiError::bad_request(format!(
            "\"body.context.owner\" is over the {MAX_TAG}-character knowledge owner limit."
        )));
    }

    Ok(Some(owner.to_owned()))
}

/// `POST /v1/harness/knowledge/call` — executes one existing native six-verb operation.
pub async fn post_call(ctx: &mut Ctx) -> ApiResult {
    let body = ctx.body_object().await?;
    api::require_body_fields(&body, &["context", "operation"])?;

    let owner = context_owner(&body)?;
    let operation = body.get("operation").cloned().ok_or_else(|| {
        ApiError::bad_request("The knowledge call body requires an \"operation\" object.")
    })?;
    if !operation.is_object() {
        return Err(ApiError::bad_request(
            "\"body.operation\" must be an object.",
        ));
    }

    let outcome = ctx
        .runtime
        .store
        .knowledge()
        .call_scoped(&operation, owner.as_deref())
        .map_err(knowledge_error)?;

    Ok(api::json(
        200,
        response(contract::KnowledgeCallResponse {
            result: outcome.result,
            status: control_status(outcome.status),
        })?,
    ))
}

/// One optional snapshot query filter, using the route table's trimmed/empty-as-absent convention.
fn snapshot_filter(ctx: &Ctx, key: &str) -> Result<Option<String>, ApiError> {
    let Some(value) = api::param_of(&ctx.query, key) else {
        return Ok(None);
    };
    if value.encode_utf16().count() > MAX_TAG {
        return Err(ApiError::bad_request(format!(
            "Query parameter \"{key}\" is over the {MAX_TAG}-character knowledge filter limit."
        )));
    }

    Ok(Some(value.to_owned()))
}

/// `GET /v1/harness/knowledge/snapshot` — returns the complete native snapshot DTO, optionally
/// narrowed by exact owner and/or case-insensitive tag. Per-story roots remain authoritative.
pub async fn get_snapshot(ctx: &mut Ctx) -> ApiResult {
    ctx.ignore_body().await;

    let owner = snapshot_filter(ctx, "owner")?;
    let tag = snapshot_filter(ctx, "tag")?;
    let outcome = ctx
        .runtime
        .store
        .knowledge()
        .snapshot_scoped(owner.as_deref(), tag.as_deref());

    Ok(api::json(
        200,
        response(contract::KnowledgeSnapshotResponse {
            snapshot: outcome.snapshot,
            status: control_status(outcome.status),
        })?,
    ))
}

/// Reads and validates the context-only lifecycle body shared by flush and dispose.
async fn lifecycle_owner(ctx: &mut Ctx) -> Result<Option<String>, ApiError> {
    let body = ctx.body_object().await?;
    api::require_body_fields(&body, &["context"])?;

    context_owner(&body)
}

/// A pending commit failure is the durability barrier's error, never a simulated successful flush.
fn flush_error(status: &NativeKnowledgeStatus) -> ApiError {
    let message = if status.diagnostics.is_empty() {
        "Knowledge durability is still pending.".to_owned()
    } else {
        status.diagnostics.join("; ")
    };

    ApiError::internal(message)
}

/// `POST /v1/harness/knowledge/flush` — retries a carried failed commit and reports native
/// diagnostics honestly. Successful repeated calls are identical no-ops.
pub async fn post_flush(ctx: &mut Ctx) -> ApiResult {
    let _owner = lifecycle_owner(ctx).await?;
    let status = ctx.runtime.store.knowledge().flush();

    if status.pending {
        return Err(flush_error(&status));
    }

    Ok(api::json(
        200,
        response(contract::KnowledgeFlushResponse {
            ok: true,
            status: control_status(status),
        })?,
    ))
}

/// `POST /v1/harness/knowledge/dispose` — the same durability barrier as flush, scoped to one
/// client's close lifecycle. It deliberately does NOT disable the shared base or kill the child.
pub async fn post_dispose(ctx: &mut Ctx) -> ApiResult {
    let _owner = lifecycle_owner(ctx).await?;
    let status = ctx.runtime.store.knowledge().flush();

    if status.pending {
        return Err(flush_error(&status));
    }

    Ok(api::json(
        200,
        response(contract::KnowledgeDisposeResponse {
            ok: true,
            disposed: true,
            status: control_status(status),
        })?,
    ))
}
