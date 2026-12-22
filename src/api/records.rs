//! `GET {root}/sessions/{session_id}/records` - the record-store read surface.
//!
//! TypeScript origin: `src/server/api.ts` - `getSessionRecords` (`:3620-3644`), with the two
//! response shapes it answers (`engine/shared/harness-api.ts:2847` `RecordsSnapshotResponse`
//! and `:2880` `RecordsDeltaResponse`), the projections that build them
//! (`src/server/api-reads.ts:1178-1214` `recordsSnapshotOf`/`recordsDeltaOf`, with
//! `recordFieldRowOf`/`recordEntryRowOf`/`recordChangeRowOf` at `:1113-1160`), and the signal
//! every live panel is woken by (`:2909` `RecordsSignal`).
//!
//! WHAT THIS ROUTE ANSWERS (`api.ts:3620-3644`)
//! --------------------------------------------
//! One path, two answers. With no `since`, the response is the WHOLE store: every collection with
//! its entries and field spec, plus the retained store-wide change feed, next to the two
//! watermarks (`store_rev`, `collections_rev`) every later delta is compared against. With
//! `?since=N`, the response is the feed after position `N` and nothing else - and when `N` is no
//! longer answerable (the retained window trimmed past it, or the store was replaced by a reset,
//! a restore, or a restart) the answer is still a 200 with `reset: true`, because a stale cursor is
//! a normal race and the honest recovery is a re-bootstrap, not an error.
//!
//! THE ENGINE BEHIND IT (W9b)
//! --------------------------
//! The A1 placeholder this route carried is GONE: the record engine's observation plane landed
//! (`src/store/records.rs`'s `view()`/`changes_since()` - the port of records.ts:5179-5259), and
//! `Store::records_view`/`records_delta` are the one lock-and-project step the route reads. The
//! projection is `recordsSnapshotOf`/`recordsDeltaOf` key for key: `revision` is the hub's
//! `records` counter for this session - the same figure a `records.updated` frame quotes - and the
//! frame itself is published by the WRITE side (`Store::records_call`'s commit and the reset
//! path), never by this read: the route is READ-ONLY by construction, exactly as TS's is
//! (`api.ts:3614-3618` - a browser polling this route moves no revision, writes no journal event,
//! and cannot disturb the model's context).
//!
//! The delta's `reset` flag is the ENGINE's decision (`changes_since`), never this projection's -
//! a client comparing two revision numbers cannot see a trimmed gap. The engine's `oldestAvailableRev`
//! rides the delta struct but NOT this wire: `recordsDeltaOf` maps
//! `session_id/revision/store_rev/collections_rev/changes/reset` and nothing else.

use serde_json::Value;

use crate::api::{self, ApiResult, Ctx};
use crate::contract::{
    RecordChangeOp, RecordChangeRow, RecordCollectionRow, RecordEntryRow, RecordFieldDescriptor,
    RecordFieldType, RecordsDeltaResponse, RecordsSnapshotResponse,
};
use crate::error::ApiError;
use crate::store::records::{FieldSpec, RecordOp, RecordStoreChange, ViewCollection};

use super::sessions::{require_session, session_of};

/// The one query parameter the route answers for (`api.ts:3627`): a non-negative integer cursor
/// into the retained feed. An absent parameter is the snapshot form, not a zero.
const SINCE_PARAM: &str = "since";

/// `GET {root}/sessions/{session_id}/records` (`api.ts:3620-3644`).
///
/// The gates run in TS's order - session, then query - because "a route that rejects before looking
/// at the query never validates it" is the same laziness rule the dispatcher applies to bodies
/// (`api.ts:4022-4024`).
pub async fn get_session_records(ctx: &mut Ctx) -> ApiResult {
    ctx.ignore_body().await;

    let session_id = session_of(ctx);

    require_session(ctx, &session_id)?;

    // The cursor gate (`api.ts:3629-3641`): absent is the snapshot form; a malformed digit string
    // is a 400 (a CALLER error); a digit string past the safe-integer range is the OTHER 400, so a
    // client can tell "junk" from "impossible position".
    let since = parse_since(&ctx.query)?;

    // The hub's `records` counter for this session - the figure a `records.updated` frame quotes,
    // stamped on the response so a read can be ordered against a subscription (`api.ts:3622`).
    let revision = ctx.revision("records", Some(&session_id));
    let store = ctx.runtime.store.as_ref();

    let body = match since {
        None => {
            let view = store
                .records_view(&session_id)
                .map_err(ApiError::internal)?;

            serde_json::to_value(RecordsSnapshotResponse {
                session_id: session_id.clone(),
                revision,
                store_rev: view.store_rev,
                collections_rev: view.collections_rev,
                collections: view.collections.iter().map(collection_row).collect(),
                changes: view.changes.iter().map(change_row).collect(),
            })
            .map_err(|error| ApiError::internal(error.to_string()))?
        }
        Some(since) => {
            let delta = store
                .records_delta(&session_id, since)
                .map_err(ApiError::internal)?;

            serde_json::to_value(RecordsDeltaResponse {
                session_id: session_id.clone(),
                revision,
                store_rev: delta.store_rev,
                collections_rev: delta.collections_rev,
                changes: delta.changes.iter().map(change_row).collect(),
                reset: delta.reset,
            })
            .map_err(|error| ApiError::internal(error.to_string()))?
        }
    };

    Ok(api::with_revision(200, body, revision))
}

/// The largest position the feed can hold, i.e. JavaScript's `Number.MAX_SAFE_INTEGER`
/// (`api.ts:3638`'s `Number.isSafeInteger`). The check is spelled in Rust because this port counts
/// in `u64`; the NUMBER is the contract's, so a cursor that is a digit string but not a real store
/// position is refused rather than clamped into a `reset` the client never asked for.
const MAX_SAFE_CURSOR: u64 = (1_u64 << 53) - 1;

/// The `since` cursor, read the way TS reads it (`api.ts:3627-3641`): absent means the snapshot
/// form, anything that is not a bare digit string is a 400, and a digit string too large to be a
/// safe integer is a 400 with a DIFFERENT sentence, so a caller can tell "junk" from "impossible
/// position".
///
/// The digit test is spelled out rather than delegated to `u64::from_str`, because Rust's parser
/// accepts a leading `+` (`"+7".parse::<u64>() == Ok(7)`) while TS's `/^\d+$/` does not - and the
/// wire contract is TS's.
///
/// # Errors
///
/// [`ApiError::bad_request`] for either of the two cursor sentences.
fn parse_since(query: &crate::ports::Query) -> Result<Option<u64>, ApiError> {
    let Some(raw) = api::param_of(query, SINCE_PARAM) else {
        return Ok(None);
    };

    if raw.is_empty() || !raw.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(ApiError::bad_request(format!(
            "Query parameter \"{SINCE_PARAM}\" must be a non-negative integer."
        )));
    }

    // A 20+ digit string overflows `u64` and a 17-digit one passes 2^53; both are the second
    // sentence, so the two paths deliberately share a refusal.
    raw.parse::<u64>()
        .ok()
        .filter(|value| *value <= MAX_SAFE_CURSOR)
        .map(Some)
        .ok_or_else(|| {
            ApiError::bad_request(format!(
                "Query parameter \"{SINCE_PARAM}\" must be a non-negative integer within the safe \
                 integer range."
            ))
        })
}

/// One collection of the snapshot (`RecordCollectionRow`, `api-reads.ts:1187-1193`): the whole
/// collection, its field spec, and its entries projected exactly like a list page.
fn collection_row(collection: &ViewCollection) -> RecordCollectionRow {
    RecordCollectionRow {
        name: collection.name.clone(),
        store_rev: collection.store_rev,
        count: collection.count,
        fields: collection.fields.iter().map(field_row).collect(),
        entries: collection
            .entries
            .iter()
            .map(|entry| entry_row(entry, &collection.fields))
            .collect(),
    }
}

/// One declared field (`RecordFieldDescriptor`, `recordFieldRowOf`, `api-reads.ts:1113-1128`):
/// key, type, the plain-boolean `required` (an absent flag is `false`, never a missing key), and
/// the closed value set of an `enum` ONLY - absent for every other type, and an EMPTY declared set
/// is absent too (`field.values.length === 0`).
fn field_row(field: &FieldSpec) -> RecordFieldDescriptor {
    RecordFieldDescriptor {
        key: field.key.clone(),
        r#type: match field.field_type {
            crate::store::records::FieldType::Text => RecordFieldType::Text,
            crate::store::records::FieldType::Boolean => RecordFieldType::Boolean,
            crate::store::records::FieldType::Integer => RecordFieldType::Integer,
            crate::store::records::FieldType::Enum => RecordFieldType::Enum,
            crate::store::records::FieldType::Strings => RecordFieldType::Strings,
        },
        required: field.required == Some(true),
        values: field
            .values
            .as_ref()
            .filter(|values| !values.is_empty())
            .cloned(),
    }
}

/// One stored entry (`RecordEntryRow`, `recordEntryRowOf`, `api-reads.ts:1132-1160`): the declared
/// fields the engine's list projection emitted (a `getOnly` body is ABSENT, never emptied), the
/// identity and CAS keys, and the attribution keys while the store holds them. The engine's wire
/// copy carries ONLY declared fields plus the five reserved keys, so the split is by name and the
/// canonical field order is the collection's own.
fn entry_row(entry: &Value, fields: &[FieldSpec]) -> RecordEntryRow {
    let object = entry.as_object().expect("the engine projects objects");

    let mut extra = serde_json::Map::new();

    for field in fields {
        if let Some(value) = object.get(&field.key) {
            extra.insert(field.key.clone(), value.clone());
        }
    }

    RecordEntryRow {
        id: object
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned(),
        rev: object
            .get("rev")
            .and_then(Value::as_u64)
            .unwrap_or_default(),
        updated_by: object
            .get("updatedBy")
            .and_then(Value::as_str)
            .map(str::to_owned),
        updated_thread_id: object
            .get("updatedThreadId")
            .and_then(Value::as_str)
            .map(str::to_owned),
        updated_at: object
            .get("updatedAt")
            .and_then(Value::as_str)
            .map(str::to_owned),
        extra,
    }
}

/// One feed entry (`RecordChangeRow`, `recordChangeRowOf`, `api-reads.ts:1160-1169`): `rev` inside
/// stays the COLLECTION's revision while `seq` is the store-wide position the client cursors on -
/// the two are deliberately kept apart rather than flattened into one number, because a
/// per-collection log is what a `records since:` read answers with.
fn change_row(change: &RecordStoreChange) -> RecordChangeRow {
    RecordChangeRow {
        seq: change.seq,
        collection: change.collection.clone(),
        rev: change.rev,
        id: change.id.clone(),
        op: match change.op {
            RecordOp::Add => RecordChangeOp::Add,
            RecordOp::Update => RecordChangeOp::Update,
            RecordOp::Remove => RecordChangeOp::Remove,
        },
        by: change.by.clone(),
        thread_id: change.thread_id.clone(),
        at: change.at.clone(),
        fields: change.fields.clone(),
        item_rev: change.item_rev,
    }
}
