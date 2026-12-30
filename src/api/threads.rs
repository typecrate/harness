//! `{root}/sessions/{session_id}/threads` - the conversation roster.
//!
//! TypeScript origin: `src/server/api.ts` - `threadRowsOf` (`:3350-3369`), `getSessionThreads`
//! (`:3371-3391`), `getSessionThread` (`:3393-3413`), `postSessionThread` (`:3415-3462`),
//! `deleteSessionThread` (`:3464-3503`), `isDescendant` (`:3505-3520`) and `postThreadCancel`
//! (`:3522-3552`).
//!
//! THE COUNTER SPLIT (`api.ts:934-944`)
//! -----------------------------------
//! The store signals `thread.upsert` / `thread.removed`, which moves `threads` and the per
//! conversation counters; the ROUTE owns the session row (`api.ts:3483`, `:3536`) and, for a create,
//! the roster bump itself (`:3444`). Each handler therefore stamps exactly the figure TS stamps: the
//! roster counter for a create, `thread:<session>:<thread>` for a cancel, and the row's own
//! `revision` member for the identified read.
//!
//! WHY THE ROSTER PAGE IS BUILT HERE AND NOT IN THE STORE
//! -----------------------------------------------------
//! `api.ts:3378-3381` filters soft-deleted rows, then `agent` and `status`, BEFORE slicing, so the
//! page and `next_cursor` describe the FILTERED collection. The store's `list_threads` pages the
//! whole roster, so this route
//! projects the rows itself through the same `store::read::thread_row_of` the create reads back
//! through - one projection, so a create and a later list can never state one conversation
//! differently (`api.ts:3451-3455`).

use serde_json::{Map, Value, json};

use crate::api::{self, ApiResult, Ctx};
use crate::contract;
use crate::error::ApiError;
use crate::events::now_millis;
use crate::paging;
use crate::store::read::thread_row_of;

use super::sessions::{require_session, require_thread, session_of, thread_key};

/// The three `status` spellings `GET .../threads` accepts (`api.ts:3376`).
const THREAD_STATUSES: [&str; 3] = ["idle", "running", "stopped"];

/// The fields `POST .../threads` accepts (`api.ts:3419`).
///
/// `origin` is deliberately absent: the contract's REST body has no origin field, and the route
/// creates a HOST conversation (`api.ts:3435` calls `harness.createThread`, whose rows are host rows;
/// the roster read filters `origin === 'host'`, `api.ts:3351`). The handler therefore injects an
/// `origin` member carrying `host` into the store call rather than accepting it from the wire.
const CREATE_THREAD_FIELDS: [&str; 3] = ["agent", "label", "owner_thread_id"];

/// `GET {root}/sessions/{session_id}/threads` (`api.ts:3371-3391`).
pub async fn get_session_threads(ctx: &mut Ctx) -> ApiResult {
    ctx.ignore_body().await;

    let session_id = session_of(ctx);

    require_session(ctx, &session_id)?;

    let limit = ctx.limit()?;
    let cursor = ctx.cursor()?;
    let agent = api::param_of(&ctx.query, "agent");
    let status = api::enum_param(&ctx.query, "status", &THREAD_STATUSES)?;
    // R7 raw export: retained inactive rows are available only on the explicit raw projection.
    // Canonical roster reads keep their existing live-only meaning and filtered totals/cursors.
    let include_inactive = match api::param_of(&ctx.query, "include_inactive") {
        Some("true") => true,
        Some("false") | None => false,
        Some(_) => {
            return Err(ApiError::bad_request(
                "Query parameter \"include_inactive\" must be true or false.",
            ));
        }
    };

    let store = ctx.runtime.store.as_ref();
    let inner = store.lock();
    let state = inner
        .session(&session_id)
        .ok_or_else(|| store.unknown_session(&session_id))?;

    // Creation order (`sequence`), which is the roster's stable order (`api.ts:3353`). Soft-deleted
    // rows stay in the retained store for identified reads, but are NOT canonical roster members.
    // Filter the ids before projecting and BEFORE the slice: `total` and `next_cursor` therefore
    // describe the selected collection, just like the agent/status filters below
    // (`store/threads.rs::list_threads` is the matching precedent). The raw/export flag admits the
    // retained rows so their signals and identified transcript reads survive a lossless export.
    let wanted = status.map(thread_lifecycle_of);
    let mut rows: Vec<contract::ThreadSummary> = state
        .thread_ids()
        .into_iter()
        .filter(|thread_id| {
            state
                .thread(thread_id)
                .is_some_and(|thread| include_inactive || thread.inactive != Some(true))
        })
        .filter_map(|thread_id| thread_row_of(state, &thread_id))
        .filter(|row| {
            agent.is_none_or(|wanted| row.agent == wanted)
                && wanted.is_none_or(|wanted| row.status == wanted)
        })
        .collect();

    // `thread_ids` keeps live roster order and appends retained rows after it. A raw export is the
    // whole conversation history, so restore the durable sequence across BOTH families; the
    // canonical live-only page keeps its existing order and cursor positions untouched.
    if include_inactive {
        rows.sort_by_key(|row| row.sequence);
    }

    let total = rows.len();
    let slice = paging::slice_page(rows, cursor, limit, Some(total));

    let revision = ctx.revision("threads", Some(&session_id));
    let body = paging::page_slice_body(ctx.runtime.hub.epoch(), slice, revision, now_millis());

    Ok(api::with_revision(200, body, revision))
}

/// `POST {root}/sessions/{session_id}/threads` (`api.ts:3415-3462`): `201 {thread}`.
///
/// The agent must be a MEMBER of this session (`:3425-3427`) - a 400, not the store's 404 - and a
/// named `owner_thread_id` must exist (`:3429`). Nothing runs: opening a conversation is free.
pub async fn post_session_thread(ctx: &mut Ctx) -> ApiResult {
    let session_id = session_of(ctx);

    require_session(ctx, &session_id)?;

    let body = ctx.body_object().await?;

    api::require_body_fields(&body, &CREATE_THREAD_FIELDS)?;

    let agent = body
        .get("agent")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|agent| !agent.is_empty())
        .ok_or_else(|| ApiError::bad_request("A conversation requires an \"agent\"."))?
        .to_owned();

    // The member check is the route's, with TS's sentence (`api.ts:3426`), and it runs before the
    // store's lookup so a non-member is a 400 rather than a 404.
    let store = ctx.runtime.store.as_ref();
    let member = {
        let inner = store.lock();

        inner
            .session(&session_id)
            .map(|state| state.roster().iter().any(|member| member == &agent))
            .unwrap_or(false)
    };

    if !member {
        return Err(ApiError::bad_request(format!(
            "Agent \"{agent}\" is not a member of session \"{session_id}\"."
        )));
    }

    if let Some(owner) = body.get("owner_thread_id").filter(|owner| !owner.is_null()) {
        let owner = owner
            .as_str()
            .ok_or_else(|| ApiError::bad_request("\"owner_thread_id\" must be a string."))?;

        require_thread(ctx, &session_id, owner)?;
    }

    // `origin: host` is what makes this the same conversation a `POST` from the view creates; the
    // contract's body has no such field, so the route supplies it (`knowledge.md` "T3").
    let mut payload = Map::clone(&body);
    payload.insert("origin".to_owned(), json!("host"));

    let (created, _session_revision) = store
        .create_thread(&session_id, &Value::Object(payload))
        .await?;

    // Read the row back through the SAME projection the roster and the identified read use
    // (`api.ts:3451-3458`), so the create answers the resource, not the summary.
    let thread_id = created
        .pointer("/thread/id")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let body = store.get_thread(&session_id, &thread_id).await?;
    let revision = ctx.revision("threads", Some(&session_id));

    Ok(api::with_revision(201, body, revision))
}

/// `GET {root}/sessions/{session_id}/threads/{thread_id}` (`api.ts:3393-3413`).
pub async fn get_session_thread(ctx: &mut Ctx) -> ApiResult {
    ctx.ignore_body().await;

    let session_id = session_of(ctx);
    let thread_id = ctx.param("thread_id").to_owned();

    require_session(ctx, &session_id)?;
    require_thread(ctx, &session_id, &thread_id)?;

    let body = ctx
        .runtime
        .store
        .get_thread(&session_id, &thread_id)
        .await?;

    // The resource carries its own `thread:<session>:<thread>` figure (`api-reads.ts:566`), which is
    // the exact number TS stamps (`api.ts:3412`).
    let revision = body
        .pointer("/thread/revision")
        .and_then(Value::as_u64)
        .unwrap_or(0);

    Ok(api::with_revision(200, body, revision))
}

/// The DELETE guard is deliberately wider than `requireThread`: a legacy hard-detach can leave
/// turn records for an id whose roster row is gone. Those turns are precisely what the orphan
/// cleanup must be able to retire; every other route keeps the original row/invalid-transcript
/// existence rule.
fn require_delete_thread(ctx: &Ctx, session_id: &str, thread_id: &str) -> Result<(), ApiError> {
    let store = ctx.runtime.store.as_ref();
    let inner = store.lock();
    let state = inner
        .session(session_id)
        .ok_or_else(|| store.unknown_session(session_id))?;

    let orphan = state.thread(thread_id).is_none();
    let has_orphan_turns = orphan && crate::store::threads::orphan_has_turns(state, thread_id);

    if !orphan || state.invalid_threads.contains_key(thread_id) || has_orphan_turns {
        return Ok(());
    }

    Err(api::missing_in("thread", thread_id, session_id))
}

/// `DELETE {root}/sessions/{session_id}/threads/{thread_id}` (`api.ts:3464-3503`).
///
/// The store performs the shared soft delete and returns the retired-set counts alongside its
/// internal receipt. The wire shape stays the generated `DeleteThreadResult`: no new response
/// field is introduced, and `revision` remains the roster counter.
pub async fn delete_session_thread(ctx: &mut Ctx) -> ApiResult {
    let session_id = session_of(ctx);
    let thread_id = ctx.param("thread_id").to_owned();

    require_session(ctx, &session_id)?;
    require_delete_thread(ctx, &session_id, &thread_id)?;

    let store = ctx.runtime.store.as_ref();
    let deleted = store
        .delete_thread(&session_id, &thread_id)
        .await
        .map_err(|error| {
            if error.status == 404 && error.message == format!("Unknown thread \"{thread_id}\".") {
                api::missing_in("thread", &thread_id, &session_id)
            } else {
                error
            }
        })?;

    let descendants = deleted
        .get("removedDescendants")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let removed_turns = deleted
        .get("removedTurns")
        .and_then(Value::as_u64)
        .unwrap_or(0);

    // The store bumped this counter in the same commit as the inactive ledger and roster events.
    let revision = ctx.revision("threads", Some(&session_id));
    let result = contract::DeleteThreadResult {
        deleted: true,
        thread_id,
        session_id,
        removed_descendants: descendants,
        removed_turns,
        revision,
    };

    Ok(api::with_revision(
        200,
        serde_json::to_value(result).unwrap_or(Value::Null),
        revision,
    ))
}

/// `POST {root}/sessions/{session_id}/threads/{thread_id}/cancel` (`api.ts:3522-3552`).
///
/// The stop is a STATE, not a deletion. The receipt's `revision` is the CONVERSATION counter
/// (`api.ts:3534`), not the session's, and the session row is the bump only a request can make
/// (`:3536`) - the store's own signal moved the conversation and roster counters.
pub async fn post_thread_cancel(ctx: &mut Ctx) -> ApiResult {
    let session_id = session_of(ctx);
    let thread_id = ctx.param("thread_id").to_owned();

    require_session(ctx, &session_id)?;
    require_thread(ctx, &session_id, &thread_id)?;

    // `api.ts:3528` counts THIS conversation's backlog before the stop clears it.
    let dropped = {
        let store = ctx.runtime.store.as_ref();
        let inner = store.lock();

        inner
            .session(&session_id)
            .and_then(|state| state.lanes.get(&thread_id))
            .map(|lane| u64::try_from(lane.queue.len()).unwrap_or(u64::MAX))
            .unwrap_or(0)
    };

    let store = ctx.runtime.store.as_ref();
    let mut body = store.cancel_thread(&session_id, &thread_id).await?;

    // The store reports the SESSION figure in its receipt (`store/threads.rs:640`); the contract's
    // figure is the conversation's, which its own `thread.upsert` signal moved.
    let revision = ctx.revision("thread", Some(&thread_key(&session_id, &thread_id)));

    if let Some(map) = body.as_object_mut() {
        map.insert("revision".to_owned(), json!(revision));
        map.insert("dropped_queued_tasks".to_owned(), json!(dropped));
    }

    let _ = store.bump_session(&session_id);

    Ok(api::with_revision(200, body, revision))
}

/// The enum form of one `status` filter value. `api::enum_param` already proved the spelling is one
/// of the three, so the fall-through arm is unreachable in practice and maps to `Idle`, the same
/// value the wire spelling `idle` carries.
#[must_use]
fn thread_lifecycle_of(raw: &str) -> contract::ThreadLifecycle {
    match raw {
        "running" => contract::ThreadLifecycle::Running,
        "stopped" => contract::ThreadLifecycle::Stopped,
        _ => contract::ThreadLifecycle::Idle,
    }
}
