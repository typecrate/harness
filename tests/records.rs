//! W9a/T19 — the record engine (`src/store/records.rs`), the four doors' seam, and the
//! `core.records` persistence key.
//!
//! TypeScript origin, audited per test: `engine/core/records.ts` (the bounds `:209-267`, the
//! rejection codes `:283-337`, `readPlan`'s five steps and the guarded-write rule `:2379-2958`,
//! `executeCollection`'s apply order `:3789-4389`, the wrappers `:4655-4969`, the delivery clamp
//! `:716-971`), `core/snapshot-validation.ts` (the restore readers), and the four collection
//! specs (`core/task.ts`, `core/chapter.ts`, `core/profile.ts`, `core/location.ts`). Every
//! expected value here is the reference's contract, derived from those anchors — never from an
//! observed Rust output.
//!
//! THE FIXTURE RUNS REAL MACHINERY for the store-side pins: a `Store` over a `Temp/` directory,
//! a created `instruct` session, and the session's own `records_call` — the same route the record
//! doors ride — plus full `ToolExecCtx` door calls through the `AgentRuns` seam (W9a's `records`
//! door, W9b's `tasks` door: the batch-wrapper shape, the guarded-write rule and the identity
//! stamps, pinned through the dispatch arm itself).

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures_util::future::BoxFuture;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use typecrate_harness::agents::AgentCatalogue;
use typecrate_harness::config::HarnessRuntimeSettings;
use typecrate_harness::contract::{AgentRank, CreateSessionRequest, TurnOutcome};
use typecrate_harness::events::EventHub;
use typecrate_harness::ports::{
    AgentIdentity, ToolCallOrigin, ToolExecCtx, ToolPolicy, ToolRuntime, TurnExecutor, TurnInput,
};
use typecrate_harness::projector::TurnProjectorFactory;
use typecrate_harness::registry::HarnessRegistry;
use typecrate_harness::store::actions::StoreTaskHost;
use typecrate_harness::store::records::{CallerIdentity, RecordsStore};
use typecrate_harness::store::session::SessionAgentRuns;
use typecrate_harness::store::{Store, StoreConfig};
use typecrate_harness::tools::settings::ToolSettings;
use typecrate_harness::tools::{Options, ToolRegistry, web::WebKeys};

static FIXTURE: AtomicUsize = AtomicUsize::new(0);

/// THE ONE STAMP a pinned call passes: `execute` takes the call's single ISO-8601 stamp as an
/// argument (records.ts:4097-4098), so attribution pins are exact.
const AT: &str = "2026-12-21T00:00:00.000Z";

struct NoTurns;

impl TurnExecutor for NoTurns {
    fn run(&self, _input: TurnInput) -> BoxFuture<'static, TurnOutcome> {
        Box::pin(async {
            TurnOutcome {
                usage: None,
                error: Some("this fixture runs no turns".to_owned()),
                cancelled: false,
                messages: Vec::new(),
                stop_reason: None,
                unused_steering: Vec::new(),
            }
        })
    }
}

/// An agent-identity caller (the guarded-write and attribution rules read `by`).
fn identity() -> CallerIdentity {
    CallerIdentity {
        by: Some("eros".to_owned()),
        thread_id: Some("t1".to_owned()),
    }
}

/// The identity-less caller: a blind write is legal for it (records.ts:2874-2876's rule).
fn anonymous() -> CallerIdentity {
    CallerIdentity {
        by: None,
        thread_id: None,
    }
}

/// One engine call under the agent identity; panics on a rejection (the rejection pins call
/// [`RecordsStore::execute`] directly).
fn call(store: &mut RecordsStore, tool: &str, parameters: Value) -> Value {
    store
        .execute(tool, &parameters, &identity(), AT)
        .expect("the call is accepted")
        .result
}

/// The engine-side fixture: a fresh store per test.
fn engine() -> RecordsStore {
    RecordsStore::fresh()
}

// ---------------------------------------------------------------------------
// The fresh engine and the collection list
// ---------------------------------------------------------------------------

#[test]
fn a_fresh_engine_lists_the_four_builtins_sorted() {
    let mut store = engine();

    // R6/T6.2: a `records` call naming NO collection lists the defined names.
    assert_eq!(
        call(&mut store, "records", json!({})),
        json!({
            "entries": [],
            "counts": { "total": 4 },
            "page": { "offset": 0, "limit": 20, "hasMore": false },
            "storeRev": 0,
            "collections": ["chapters", "locations", "profiles", "tasks"],
        })
    );
}

#[test]
fn an_unknown_collection_is_an_error_naming_what_exists() {
    let mut store = engine();
    let error = store
        .execute("records", &json!({ "collection": "nope" }), &identity(), AT)
        .expect_err("an unknown name is refused");

    assert_eq!(error.code, "unknown-collection");
    assert_eq!(
        error.message,
        "unknown-collection: records has no collection \"nope\"; defined collections: tasks, chapters, profiles, locations. Pass \"define\" to create a new one."
    );
}

// ---------------------------------------------------------------------------
// The batch: apply order, atomicity, the id lists
// ---------------------------------------------------------------------------

#[test]
fn one_batch_applies_patches_then_removals_then_additions() {
    let mut store = engine();

    call(
        &mut store,
        "records",
        json!({ "collection": "tasks", "entries": [{ "text": "one" }, { "text": "two" }, { "text": "three" }] }),
    );

    // ONE call: patch "1", remove "2", add one. The order is the contract (Decision P): the
    // removal frees the slot before the additions append, so the appended records never shift.
    // (Both writes carry their tokens — the agent identity guards every patch and removal.)
    let result = call(
        &mut store,
        "records",
        json!({
            "collection": "tasks",
            "expects": [{ "id": "1", "rev": 1 }, { "id": "2", "rev": 1 }],
            "entries": [
                { "id": "1", "text": "one-patched" },
                { "text": "four" },
            ],
            "remove": ["2"],
        }),
    );

    assert_eq!(
        result["entries"],
        json!([
            { "id": "1", "text": "one-patched", "completed": false, "rev": 2,
              "updatedBy": "eros", "updatedThreadId": "t1", "updatedAt": AT },
            { "id": "3", "text": "three", "completed": false, "rev": 1,
              "updatedBy": "eros", "updatedThreadId": "t1", "updatedAt": AT },
            { "id": "4", "text": "four", "completed": false, "rev": 1,
              "updatedBy": "eros", "updatedThreadId": "t1", "updatedAt": AT },
        ]),
        "the patched record keeps its place, the removed id is gone, the additions append in caller order"
    );
    assert_eq!(result["addedIds"], json!(["4"]));
    assert_eq!(result["changedIds"], json!(["1"]));
    assert!(result.get("noopIds").is_none());
    // Six real events: the three setup adds, then this call's patch + removal + addition.
    assert_eq!(result["storeRev"], json!(6));
    assert_eq!(
        result["counts"],
        json!({ "total": 3, "completed": 0, "pending": 3 })
    );
}

#[test]
fn a_rejected_batch_touches_nothing() {
    let mut store = engine();

    call(
        &mut store,
        "records",
        json!({ "collection": "tasks", "entries": [{ "text": "one" }] }),
    );

    // The unknown id poisons the WHOLE call — the add beside it never lands (the plan is
    // validated before anything mutates).
    let error = store
        .execute(
            "records",
            &json!({
                "collection": "tasks",
                "entries": [{ "id": "9", "text": "x" }, { "text": "two" }],
            }),
            &identity(),
            AT,
        )
        .expect_err("the batch is refused");

    assert_eq!(error.code, "unknown-record");
    assert_eq!(
        error.message,
        "unknown-record: tasks has no task with id \"9\"."
    );

    // The store is exactly as it was — and the id counter never spent "2" on the refused add.
    let after = call(&mut store, "records", json!({ "collection": "tasks" }));
    assert_eq!(after["entries"].as_array().expect("entries").len(), 1);
    assert_eq!(after["storeRev"], json!(1));

    let added = call(
        &mut store,
        "records",
        json!({ "collection": "tasks", "entries": [{ "text": "two" }] }),
    );
    assert_eq!(added["addedIds"], json!(["2"]));
}

#[test]
fn a_noop_patch_is_a_success_that_changes_nothing() {
    let mut store = engine();

    call(
        &mut store,
        "records",
        json!({ "collection": "tasks", "entries": [{ "text": "one" }] }),
    );

    // Restating the stored value: a SUCCESS, no rev bump, no attribution, no event (0012).
    let result = call(
        &mut store,
        "records",
        json!({
            "collection": "tasks",
            "expects": [{ "id": "1", "rev": 1 }],
            "entries": [{ "id": "1", "text": "one" }],
        }),
    );

    assert_eq!(result["noopIds"], json!(["1"]));
    assert!(result.get("changedIds").is_none());
    assert!(result.get("addedIds").is_none());
    assert_eq!(result["storeRev"], json!(1));
    assert_eq!(result["entries"][0]["rev"], json!(1));
}

// ---------------------------------------------------------------------------
// Guarded writes and CAS
// ---------------------------------------------------------------------------

#[test]
fn an_agent_write_needs_its_expects_token_and_an_identityless_write_may_go_blind() {
    let mut store = engine();

    call(
        &mut store,
        "records",
        json!({ "collection": "tasks", "entries": [{ "text": "one" }] }),
    );

    // The agent identity WITHOUT a token is refused as a guarded write (records.ts:2874-2886).
    let guarded = store
        .execute(
            "records",
            &json!({ "collection": "tasks", "entries": [{ "id": "1", "text": "renamed" }] }),
            &identity(),
            AT,
        )
        .expect_err("the unguarded agent write is refused");

    assert_eq!(guarded.code, "guarded-write");
    assert_eq!(
        guarded.message,
        "guarded-write: guarded write: pass \"expects\" [{ id, rev }] for task \"1\" (read it first). current: {\"id\":\"1\",\"text\":\"one\",\"completed\":false,\"rev\":1,\"updatedBy\":\"eros\",\"updatedThreadId\":\"t1\",\"updatedAt\":\"2026-12-21T00:00:00.000Z\"}"
    );
    assert_eq!(
        guarded
            .details
            .as_ref()
            .and_then(|details| details.get("id")),
        Some(&json!("1"))
    );
    assert_eq!(
        guarded
            .details
            .as_ref()
            .and_then(|details| details.get("projected")),
        Some(&json!(false)),
        "a small, body-less record is NOT projected — the refusal shows it whole"
    );
    assert_eq!(
        guarded
            .details
            .as_ref()
            .and_then(|details| details.get("entry")),
        Some(
            &json!({ "id": "1", "text": "one", "completed": false, "rev": 1,
                       "updatedBy": "eros", "updatedThreadId": "t1", "updatedAt": AT })
        ),
        "the refusal carries the record's wire form"
    );

    // The identity-less caller may write blind — the same record, same call shape.
    let blind = store
        .execute(
            "records",
            &json!({ "collection": "tasks", "entries": [{ "id": "1", "text": "renamed" }] }),
            &anonymous(),
            AT,
        )
        .expect("the blind write applies");

    assert_eq!(blind.result["changedIds"], json!(["1"]));
    assert_eq!(blind.result["entries"][0]["text"], json!("renamed"));
}

#[test]
fn a_stale_token_is_refused_and_carries_the_current_record() {
    let mut store = engine();

    call(
        &mut store,
        "records",
        json!({ "collection": "tasks", "entries": [{ "text": "one" }] }),
    );

    // The record moves under the reader (rev 1 -> 2) — by ANOTHER call, the concurrency the CAS
    // exists for.
    call(
        &mut store,
        "records",
        json!({
            "collection": "tasks",
            "expects": [{ "id": "1", "rev": 1 }],
            "entries": [{ "id": "1", "completed": true }],
        }),
    );

    // The reader retries its STALE token: refused, and the refusal carries the CURRENT record.
    let stale = store
        .execute(
            "records",
            &json!({
                "collection": "tasks",
                "expects": [{ "id": "1", "rev": 1 }],
                "entries": [{ "id": "1", "text": "late rename" }],
            }),
            &identity(),
            AT,
        )
        .expect_err("the stale token is refused");

    assert_eq!(stale.code, "stale-record");

    let details = stale.details.expect("the refusal carries details");
    assert_eq!(details["id"], json!("1"));
    assert_eq!(details["expectedRev"], json!(1));
    assert_eq!(details["currentRev"], json!(2));
    assert_eq!(details["updatedBy"], json!("eros"));
    assert_eq!(details["updatedAt"], json!(AT));
    assert_eq!(
        details["entry"],
        json!({ "id": "1", "text": "one", "completed": true, "rev": 2,
                "updatedBy": "eros", "updatedThreadId": "t1", "updatedAt": AT }),
        "the CURRENT record rides the refusal, so the retry is one step"
    );
}

#[test]
fn merge_disjoint_applies_a_patch_whose_concurrent_changes_touched_only_other_fields() {
    let mut store = engine();

    call(
        &mut store,
        "records",
        json!({ "collection": "tasks", "entries": [{ "text": "one" }] }),
    );

    // A concurrent change to `text` (rev 1 -> 2); the caller patches ONLY `completed` with its
    // stale token and the disjoint flag: every change since the read touched a field the patch
    // does not set, so the patch applies anyway (records.ts:2106-2133).
    call(
        &mut store,
        "records",
        json!({
            "collection": "tasks",
            "expects": [{ "id": "1", "rev": 1 }],
            "entries": [{ "id": "1", "text": "moved under" }],
        }),
    );

    let merged = call(
        &mut store,
        "records",
        json!({
            "collection": "tasks",
            "expects": [{ "id": "1", "rev": 1 }],
            "mergeDisjoint": true,
            "entries": [{ "id": "1", "completed": true }],
        }),
    );

    assert_eq!(merged["changedIds"], json!(["1"]));
    assert_eq!(merged["entries"][0]["text"], json!("moved under"));
    assert_eq!(merged["entries"][0]["completed"], json!(true));
}

#[test]
fn merge_disjoint_refuses_a_clash_and_a_call_that_sends_no_patch() {
    let mut store = engine();

    call(
        &mut store,
        "records",
        json!({ "collection": "tasks", "entries": [{ "text": "one" }] }),
    );

    // rev 1 read; a concurrent change moves `completed` (rev 1 -> 2).
    call(
        &mut store,
        "records",
        json!({
            "collection": "tasks",
            "expects": [{ "id": "1", "rev": 1 }],
            "entries": [{ "id": "1", "completed": true }],
        }),
    );

    // The caller patches `completed` TOO, with the stale token and the flag: the clash is
    // refused, and the refusal names the field both sides set.
    let clash = store
        .execute(
            "records",
            &json!({
                "collection": "tasks",
                "expects": [{ "id": "1", "rev": 1 }],
                "mergeDisjoint": true,
                "entries": [{ "id": "1", "completed": false }],
            }),
            &identity(),
            AT,
        )
        .expect_err("the clash is refused");

    assert_eq!(clash.code, "stale-record");
    assert_eq!(
        clash
            .details
            .as_ref()
            .and_then(|details| details.get("clash")),
        Some(&json!(["completed"])),
        "the refusal names the contested field"
    );

    // R11: `mergeDisjoint` guards ONE thing — a content patch. Beside a removal it is refused.
    let beside_remove = store
        .execute(
            "records",
            &json!({
                "collection": "tasks",
                "expects": [{ "id": "1", "rev": 2 }],
                "mergeDisjoint": true,
                "remove": ["1"],
            }),
            &identity(),
            AT,
        )
        .expect_err("the flag has nothing to merge");

    assert_eq!(beside_remove.code, "invalid-input");
    assert_eq!(
        beside_remove.message,
        "invalid-input: tasks \"mergeDisjoint\" applies to a patch whose record changed under it; this call sends no patch, so there is nothing for it to merge."
    );
}

// ---------------------------------------------------------------------------
// The change window
// ---------------------------------------------------------------------------

#[test]
fn the_window_keeps_200_events_and_a_result_carries_50() {
    let mut store = engine();

    // 201 events on ONE collection: an add (rev 1) plus 200 real patches (rev 2..=201). The
    // store holds one record, so the FIFO window — not the store cap — is what the trim proves.
    call(
        &mut store,
        "records",
        json!({ "collection": "tasks", "entries": [{ "text": "one" }] }),
    );

    for rev in 1..=200 {
        // Alternating values keep every patch a REAL change (a restated value is a noop).
        let text = if rev % 2 == 0 { "even" } else { "odd" };
        call(
            &mut store,
            "records",
            json!({
                "collection": "tasks",
                "expects": [{ "id": "1", "rev": rev }],
                "entries": [{ "id": "1", "text": text }],
            }),
        );
    }

    // `since: 0` asks for everything: the feed is capped at 50, the floor says where the window
    // starts, and `droppedEvents` says exactly what the trim took.
    let result = call(
        &mut store,
        "records",
        json!({ "collection": "tasks", "since": 0 }),
    );

    assert_eq!(result["changes"].as_array().expect("changes").len(), 50);
    assert_eq!(result["changes"][0]["rev"], json!(2), "rev 1 aged out");
    assert_eq!(result["changes"][49]["rev"], json!(51));
    assert_eq!(result["changesHasMore"], json!(true));
    assert_eq!(result["changesTruncated"], json!(true));
    assert_eq!(result["droppedEvents"], json!(1));
    assert_eq!(result["oldestAvailableRev"], json!(2));

    // A `since` the window covers reports the gap exactly.
    let recent = call(
        &mut store,
        "records",
        json!({ "collection": "tasks", "since": 200 }),
    );
    assert_eq!(recent["changes"].as_array().expect("changes").len(), 1);
    assert_eq!(recent["changes"][0]["rev"], json!(201));
    assert_eq!(recent["changesHasMore"], json!(false));
    assert_eq!(recent["changesTruncated"], json!(false));
    assert_eq!(recent["droppedEvents"], json!(0));
    assert_eq!(recent["oldestAvailableRev"], json!(2));
}

#[test]
fn an_event_names_its_fields_and_never_their_values() {
    let mut store = engine();

    call(
        &mut store,
        "records",
        json!({ "collection": "tasks", "entries": [{ "text": "one" }] }),
    );
    call(
        &mut store,
        "records",
        json!({
            "collection": "tasks",
            "expects": [{ "id": "1", "rev": 1 }],
            "entries": [{ "id": "1", "text": "two", "completed": true }],
        }),
    );

    let result = call(
        &mut store,
        "records",
        json!({ "collection": "tasks", "since": 0 }),
    );
    let changes = result["changes"].as_array().expect("changes");

    // The event ENVELOPE: an update names WHICH fields moved, an add names nothing beyond the
    // id, and the values come from the read.
    assert_eq!(
        changes[0],
        json!({ "rev": 1, "id": "1", "op": "add", "by": "eros", "threadId": "t1", "at": AT, "itemRev": 1 })
    );
    assert_eq!(
        changes[1],
        json!({ "rev": 2, "id": "1", "op": "update", "by": "eros", "threadId": "t1", "at": AT,
                "fields": ["text", "completed"], "itemRev": 2 })
    );
}

#[test]
fn a_since_below_a_redefined_collections_floor_is_an_epoch_reset() {
    let mut store = engine();

    call(
        &mut store,
        "records",
        json!({ "define": { "name": "notes", "fields": [{ "key": "body", "type": "text" }] } }),
    );
    call(
        &mut store,
        "records",
        json!({ "collection": "notes", "entries": [{ "body": "first epoch" }] }),
    );

    // Empty the collection, then drop and re-define it: the high-water mark survives the drop
    // (rev 2 after the removal), so the NEW log's first revision is 3.
    call(
        &mut store,
        "records",
        json!({
            "collection": "notes",
            "expects": [{ "id": "1", "rev": 1 }],
            "remove": ["1"],
        }),
    );
    call(
        &mut store,
        "records",
        json!({ "collection": "notes", "drop": true }),
    );

    let defined = call(
        &mut store,
        "records",
        json!({ "define": { "name": "notes", "fields": [{ "key": "body", "type": "text" }] } }),
    );
    assert_eq!(defined["storeRev"], json!(3));

    let stale = store
        .execute(
            "records",
            &json!({ "collection": "notes", "since": 1 }),
            &identity(),
            AT,
        )
        .expect_err("the old epoch's token is below the new floor");

    assert_eq!(stale.code, "revision-epoch-reset");
}

// ---------------------------------------------------------------------------
// The one id counter and the attribution stamps
// ---------------------------------------------------------------------------

#[test]
fn one_id_counter_spans_every_collection() {
    let mut store = engine();

    // F3: ids are globally unique ACROSS collections — one counter for the whole store.
    let profile = call(
        &mut store,
        "profiles",
        json!({ "action": "add", "name": "A", "description": "d" }),
    );
    let task = call(&mut store, "tasks", json!({ "tasks": [{ "text": "t" }] }));
    let chapter = call(
        &mut store,
        "chapters",
        json!({ "action": "add", "title": "T", "summary": "s" }),
    );

    assert_eq!(profile["profile"]["id"], json!("1"));
    assert_eq!(task["addedIds"], json!(["2"]));
    assert_eq!(chapter["chapter"]["id"], json!("3"));
}

#[test]
fn attribution_stamps_come_from_the_identity_and_the_call_stamp() {
    let mut store = engine();

    let stamped = call(
        &mut store,
        "records",
        json!({ "collection": "tasks", "entries": [{ "text": "one" }] }),
    );

    assert_eq!(
        stamped["entries"][0],
        json!({ "id": "1", "text": "one", "completed": false, "rev": 1,
                "updatedBy": "eros", "updatedThreadId": "t1", "updatedAt": AT })
    );

    // An identity-less call writes blind: NO by/thread stamps (the call stamp still rides).
    let blind = store
        .execute(
            "records",
            &json!({ "collection": "tasks", "entries": [{ "text": "two" }] }),
            &anonymous(),
            AT,
        )
        .expect("the blind add applies")
        .result;

    assert_eq!(
        blind["entries"][1],
        json!({ "id": "2", "text": "two", "completed": false, "rev": 1, "updatedAt": AT })
    );
}

// ---------------------------------------------------------------------------
// Paging: offset vs afterId, ordering, where
// ---------------------------------------------------------------------------

#[test]
fn keyset_and_offset_pages_agree_and_keyset_pages_carry_their_cursor() {
    let mut store = engine();

    call(
        &mut store,
        "records",
        json!({ "collection": "tasks", "entries": [{ "text": "a" }, { "text": "b" }, { "text": "c" }] }),
    );

    // The keyset cursor: strictly-after the named id.
    let keyed = call(
        &mut store,
        "records",
        json!({ "collection": "tasks", "afterId": "1" }),
    );
    assert_eq!(
        keyed["page"],
        json!({ "offset": 1, "limit": 20, "hasMore": false, "afterId": "1" })
    );
    assert_eq!(
        keyed["entries"].as_array().expect("entries").len(),
        2,
        "ids 2 and 3"
    );

    // A keyset page cut by `limit` names the resume cursor.
    let cut = call(
        &mut store,
        "records",
        json!({ "collection": "tasks", "afterId": "1", "limit": 1 }),
    );
    assert_eq!(
        cut["page"],
        json!({ "offset": 1, "limit": 1, "hasMore": true, "afterId": "1", "nextAfterId": "2" })
    );

    // The offset page: the plain window, plus `nextOffset`.
    let offset = call(
        &mut store,
        "records",
        json!({ "collection": "tasks", "offset": 1, "limit": 1 }),
    );
    assert_eq!(offset["page"]["offset"], json!(1));
    assert_eq!(offset["page"]["hasMore"], json!(true));
    assert_eq!(offset["page"]["nextOffset"], json!(2));

    // The two cursors together have not decided: refused.
    let both = store
        .execute(
            "records",
            &json!({ "collection": "tasks", "offset": 0, "afterId": "1" }),
            &identity(),
            AT,
        )
        .expect_err("the pair is refused");
    assert_eq!(both.code, "invalid-input");
    assert_eq!(
        both.message,
        "invalid-input: tasks \"afterId\" and \"offset\" cannot be combined."
    );
}

#[test]
fn a_sortable_collections_offset_page_hands_back_its_maximum_delivered_id() {
    let mut store = engine();

    // `order` is chapters' sort key: id "1" carries order 5, id "2" carries order 3, so the
    // ordered view is ["2", "1"].
    call(
        &mut store,
        "records",
        json!({ "collection": "chapters", "entries": [{ "title": "T5", "summary": "s", "order": 5 }, { "title": "T3", "summary": "s", "order": 3 }] }),
    );

    let page = call(
        &mut store,
        "records",
        json!({ "collection": "chapters", "limit": 1 }),
    );
    assert_eq!(
        page["entries"][0]["title"],
        json!("T3"),
        "ordered chapters list first"
    );
    assert_eq!(page["entries"][0]["id"], json!("2"));
    assert_eq!(
        page["page"]["nextAfterId"],
        json!(2),
        "R2/T2.1: an OFFSET page on a sortable collection carries the MAXIMUM delivered id"
    );
}

#[test]
fn where_is_strict_equality_and_an_absent_field_never_matches() {
    let mut store = engine();

    // Profile A carries notes; profile B never wrote the field (no default on `notes`).
    call(
        &mut store,
        "profiles",
        json!({ "action": "add", "name": "A", "description": "d", "notes": "x" }),
    );
    call(
        &mut store,
        "profiles",
        json!({ "action": "add", "name": "B", "description": "d" }),
    );

    let matched = call(
        &mut store,
        "profiles",
        json!({ "action": "list", "where": { "notes": "x" } }),
    );
    assert_eq!(matched["counts"], json!({ "total": 1 }));
    assert_eq!(matched["profiles"][0]["name"], json!("A"));

    // A text term is trimmed to meet the stored trim; a misspelled field is refused naming the
    // filterable ones.
    let bad_field = store
        .execute(
            "profiles",
            &json!({ "action": "list", "where": { "nope": "x" } }),
            &identity(),
            AT,
        )
        .expect_err("the term names no field");
    assert_eq!(bad_field.code, "invalid-input");
    assert_eq!(
        bad_field.message,
        "invalid-input: profiles \"where\" has no field \"nope\"; filterable fields: name, description, traits, notes."
    );

    // F3 — `where` cannot meet `ids`: the pair is refused.
    let pair = store
        .execute(
            "records",
            &json!({ "collection": "profiles", "where": { "name": "A" }, "ids": ["1"] }),
            &identity(),
            AT,
        )
        .expect_err("the pair is refused");
    assert_eq!(pair.code, "invalid-input");
}

// ---------------------------------------------------------------------------
// The field and store bounds
// ---------------------------------------------------------------------------

#[test]
fn the_field_caps_reject_with_their_own_codes() {
    let mut store = engine();

    // Text: 4000 UTF-16 units fit; 4001 is refused with the field's own code.
    let long = store
        .execute(
            "tasks",
            &json!({ "tasks": [{ "text": "x".repeat(4001) }] }),
            &identity(),
            AT,
        )
        .expect_err("the text is over the cap");
    assert_eq!(long.code, "field-too-long");

    // Strings: traits are capped at 32 items of 200 characters — the count is the NORMALIZED
    // one, so the cap needs 33 DISTINCT entries (duplicates collapse first).
    let many = store
        .execute(
            "profiles",
            &json!({
                "action": "add",
                "name": "A",
                "description": "d",
                "traits": (0..33).map(|index| format!("t{index}")).collect::<Vec<_>>(),
            }),
            &identity(),
            AT,
        )
        .expect_err("the array is over the item cap");
    assert_eq!(many.code, "field-too-many-items");

    // Integer: chapters' `order` magnitude limit is 1,000,000.
    let ranged = store
        .execute(
            "chapters",
            &json!({ "action": "add", "title": "T", "summary": "s", "order": 1_000_001 }),
            &identity(),
            AT,
        )
        .expect_err("the integer is out of range");
    assert_eq!(ranged.code, "field-out-of-range");

    // An undeclared field is refused, not ignored.
    let unknown = store
        .execute(
            "tasks",
            &json!({ "tasks": [{ "text": "x", "nope": 1 }] }),
            &identity(),
            AT,
        )
        .expect_err("the field is undeclared");
    assert_eq!(unknown.code, "unknown-field");

    // 16 fields is the define ceiling; 17 is refused.
    let fields: Vec<Value> = (0..17)
        .map(|index| json!({ "key": format!("f{index}"), "type": "text" }))
        .collect();
    let too_many = store
        .execute(
            "records",
            &json!({ "define": { "name": "wide", "fields": fields } }),
            &identity(),
            AT,
        )
        .expect_err("the definition is over the field cap");
    assert_eq!(too_many.code, "definition-invalid");
}

#[test]
fn the_store_cap_refuses_the_201st_record_and_names_the_fix() {
    let mut store = engine();

    let entries: Vec<Value> = (0..200)
        .map(|index| json!({ "text": format!("t{index}") }))
        .collect();
    call(
        &mut store,
        "records",
        json!({ "collection": "tasks", "entries": entries }),
    );

    let full = store
        .execute(
            "records",
            &json!({ "collection": "tasks", "entries": [{ "text": "one too many" }] }),
            &identity(),
            AT,
        )
        .expect_err("the store is full");

    assert_eq!(full.code, "store-full");
    assert_eq!(
        full.message,
        "store-full: tasks would hold 201 tasks; the maximum is 200. Remove one before adding."
    );
}

#[test]
fn strings_normalize_trim_dedupe_first_wins_and_the_count_is_the_normalized_one() {
    let mut store = engine();

    let added = call(
        &mut store,
        "profiles",
        json!({ "action": "add", "name": "A", "description": "d", "traits": [" brave ", "loyal", "brave"] }),
    );

    assert_eq!(
        added["profile"]["traits"],
        json!(["brave", "loyal"]),
        "trimmed, first-wins de-duplicated"
    );
}

// ---------------------------------------------------------------------------
// define / drop / describe
// ---------------------------------------------------------------------------

#[test]
fn define_echoes_the_accepted_spec_with_the_engine_defaults_filled() {
    let mut store = engine();

    let defined = call(
        &mut store,
        "records",
        json!({ "define": { "name": "notes", "fields": [{ "key": "body", "type": "text", "maxLength": 10 }] } }),
    );

    assert_eq!(
        defined,
        json!({
            "entries": [],
            "counts": { "total": 0 },
            "page": { "offset": 0, "limit": 20, "hasMore": false },
            "storeRev": 0,
            "collection": "notes",
            "definition": {
                "name": "notes",
                "fields": [{ "key": "body", "type": "text", "maxLength": 10 }],
                "maxRecords": 200,
                "responseBudgetBytes": 65536,
            },
        })
    );

    // The new name is reachable and listed.
    let listed = call(&mut store, "records", json!({}));
    assert_eq!(
        listed["collections"],
        json!(["chapters", "locations", "notes", "profiles", "tasks"])
    );
}

#[test]
fn define_and_collection_together_are_refused_and_a_duplicate_name_never_merges() {
    let mut store = engine();

    let pair = store
        .execute(
            "records",
            &json!({ "collection": "tasks", "define": { "name": "notes", "fields": [] } }),
            &identity(),
            AT,
        )
        .expect_err("the pair is refused ahead of the define short-circuit");
    assert_eq!(pair.code, "invalid-input");
    assert_eq!(
        pair.message,
        "invalid-input: records \"define\" registers a NEW collection, so it takes no \"collection\" beside it."
    );

    let duplicate = store
        .execute(
            "records",
            &json!({ "define": { "name": "tasks", "fields": [{ "key": "body", "type": "text" }] } }),
            &identity(),
            AT,
        )
        .expect_err("the name exists");
    assert_eq!(duplicate.code, "collection-exists");
    assert_eq!(
        duplicate.message,
        "collection-exists: A collection named \"tasks\" is already defined; a re-define is refused rather than merged, because it would silently change a live contract."
    );
}

#[test]
fn drop_is_empty_and_agent_defined_only_and_answers_on_its_own() {
    let mut store = engine();

    // A built-in is permanent.
    let builtin = store
        .execute(
            "records",
            &json!({ "collection": "tasks", "drop": true }),
            &identity(),
            AT,
        )
        .expect_err("the built-in is permanent");
    assert_eq!(builtin.code, "collection-permanent");

    // A crowded drop is refused.
    call(
        &mut store,
        "records",
        json!({ "define": { "name": "notes", "fields": [{ "key": "body", "type": "text" }] } }),
    );
    let crowded = store
        .execute(
            "records",
            &json!({ "collection": "notes", "drop": true, "limit": 5 }),
            &identity(),
            AT,
        )
        .expect_err("the drop is crowded");
    assert_eq!(crowded.code, "invalid-input");
    assert_eq!(
        crowded.message,
        "invalid-input: records \"drop\" removes a collection on its own; send it without \"entries\", \"remove\", \"ids\", \"since\", \"offset\", \"limit\", \"afterId\", \"where\" or \"describe\"."
    );

    // A non-empty defined collection is refused, naming the count.
    call(
        &mut store,
        "records",
        json!({ "collection": "notes", "entries": [{ "body": "kept" }] }),
    );
    let held = store
        .execute(
            "records",
            &json!({ "collection": "notes", "drop": true }),
            &identity(),
            AT,
        )
        .expect_err("the collection is not empty");
    assert_eq!(held.code, "collection-not-empty");
    assert_eq!(
        held.message,
        "collection-not-empty: records cannot drop \"notes\": it still holds 1 record. Remove them first — dropping a non-empty collection would delete history."
    );

    // Empty it, then the drop confirms with `dropped: true`.
    call(
        &mut store,
        "records",
        json!({
            "collection": "notes",
            "expects": [{ "id": "1", "rev": 1 }],
            "remove": ["1"],
        }),
    );
    let dropped = call(
        &mut store,
        "records",
        json!({ "collection": "notes", "drop": true }),
    );
    assert_eq!(dropped["dropped"], json!(true));
    assert_eq!(dropped["collection"], json!("notes"));

    // The name is gone from the listing.
    let listed = call(&mut store, "records", json!({}));
    assert_eq!(
        listed["collections"],
        json!(["chapters", "locations", "profiles", "tasks"])
    );
}

#[test]
fn describe_reads_the_collection_spec_on_its_own() {
    let mut store = engine();

    let described = call(
        &mut store,
        "records",
        json!({ "collection": "tasks", "describe": true }),
    );

    assert_eq!(described["collection"], json!("tasks"));
    assert_eq!(
        described["counts"],
        json!({ "total": 0, "completed": 0, "pending": 0 })
    );
    assert_eq!(described["storeRev"], json!(0));
    assert_eq!(
        described["definition"],
        json!({
            "name": "tasks",
            "fields": [
                { "key": "text", "type": "text", "required": true, "maxLength": 4000 },
                { "key": "completed", "type": "boolean", "default": false,
                  "count": { "key": "completed", "complement": "pending" } },
            ],
            "maxRecords": 200,
            "responseBudgetBytes": 65536,
            "wrapper": { "tool": "tasks", "plural": "tasks", "singular": "task", "style": "batch" },
        })
    );

    // A crowded describe is refused.
    let crowded = store
        .execute(
            "records",
            &json!({ "collection": "tasks", "describe": true, "limit": 5 }),
            &identity(),
            AT,
        )
        .expect_err("the describe is crowded");
    assert_eq!(crowded.code, "invalid-input");
    assert_eq!(
        crowded.message,
        "invalid-input: tasks \"describe\" reads a collection's definition on its own; send it without \"entries\", \"remove\", \"ids\", \"since\", \"offset\", \"limit\", \"afterId\" or \"where\"."
    );
}

// ---------------------------------------------------------------------------
// The wrappers: action semantics and the counts facets
// ---------------------------------------------------------------------------

#[test]
fn the_chapters_wrapper_carries_counts_facets_and_withholds_the_body_from_lists() {
    let mut store = engine();

    let added = call(
        &mut store,
        "chapters",
        json!({ "action": "add", "title": "T", "summary": "s", "content": "the body" }),
    );

    // `content` is getOnly: the add echo (a projection) never carries it, and neither does a list.
    assert!(added["chapter"].get("content").is_none());

    let listed = call(&mut store, "chapters", json!({ "action": "list" }));
    assert_eq!(
        listed["counts"],
        json!({ "total": 1, "planned": 1, "draft": 0, "complete": 0 })
    );
    assert!(listed["chapters"][0].get("content").is_none());

    // `get` is the one read that pays for the body — and the body rides BESIDE the singular
    // key (the summary/body split is the action-wrapper contract), never inside it.
    let fetched = call(
        &mut store,
        "chapters",
        json!({ "action": "get", "id": "1" }),
    );
    assert_eq!(fetched["content"], json!("the body"));
    assert!(fetched["chapter"].get("content").is_none());
    assert_eq!(
        fetched["counts"],
        json!({ "total": 1, "planned": 1, "draft": 0, "complete": 0 })
    );
}

#[test]
fn the_profiles_wrapper_trims_notes_on_update_and_an_empty_string_clears_them() {
    let mut store = engine();

    call(
        &mut store,
        "profiles",
        json!({ "action": "add", "name": "A", "description": "d", "notes": "kept" }),
    );

    // The wrapper's update needs its token (the engine's guarded-write rule, agent identity).
    let guarded = store
        .execute(
            "profiles",
            &json!({ "action": "update", "id": "1", "notes": "new" }),
            &identity(),
            AT,
        )
        .expect_err("the unguarded wrapper write is refused");
    assert_eq!(guarded.code, "guarded-write");

    let updated = call(
        &mut store,
        "profiles",
        json!({ "action": "update", "id": "1", "notes": "new", "expects": [{ "id": "1", "rev": 1 }] }),
    );
    assert_eq!(updated["profile"]["notes"], json!("new"));

    // An empty string CLEARS notes — the stored value BECOMES '' (the wire shows it empty,
    // never absent); omitting the field leaves it unchanged.
    let cleared = call(
        &mut store,
        "profiles",
        json!({ "action": "update", "id": "1", "notes": "", "expects": [{ "id": "1", "rev": 2 }] }),
    );
    assert_eq!(cleared["profile"]["notes"], json!(""));

    let removed = call(
        &mut store,
        "profiles",
        json!({ "action": "remove", "id": "1", "expects": [{ "id": "1", "rev": 3 }] }),
    );
    assert_eq!(removed["removed"]["id"], json!("1"));
    assert_eq!(removed["counts"], json!({ "total": 0 }));
}

#[test]
fn the_tasks_wrapper_keeps_its_batch_shape_and_counts_facets() {
    let mut store = engine();

    let result = call(
        &mut store,
        "tasks",
        json!({ "tasks": [{ "text": "one" }, { "text": "two", "completed": true }] }),
    );

    assert_eq!(
        result["counts"],
        json!({ "total": 2, "completed": 1, "pending": 1 })
    );
    assert_eq!(result["addedIds"], json!(["1", "2"]));
    assert_eq!(result["tasks"].as_array().expect("tasks").len(), 2);

    // A single-id read answers `entry` (entries DELETED — R1/T1.1).
    let single = call(&mut store, "tasks", json!({ "ids": ["1"] }));
    assert!(single.get("entries").is_none());
    assert_eq!(single["entry"]["id"], json!("1"));
}

// ---------------------------------------------------------------------------
// The delivery clamp
// ---------------------------------------------------------------------------

#[test]
fn an_oversized_record_arrives_with_its_trailing_fields_withheld_and_named() {
    let mut store = engine();

    // 16 fields at 4,000 characters each is past the 32,768-byte ceiling — reachable only on a
    // `define`d collection (the built-ins cannot hold that much).
    let fields: Vec<Value> = (0..16)
        .map(|index| json!({ "key": format!("f{index}"), "type": "text" }))
        .collect();
    call(
        &mut store,
        "records",
        json!({ "define": { "name": "huge", "fields": fields } }),
    );

    let text = "x".repeat(4000);
    let entry: Value = (0..16)
        .map(|index| json!({ format!("f{index}"): text }))
        .fold(json!({}), |mut acc, pair| {
            acc.as_object_mut()
                .expect("an object")
                .extend(pair.as_object().expect("an object").clone());
            acc
        });
    call(
        &mut store,
        "records",
        json!({ "collection": "huge", "entries": [entry] }),
    );

    // A single-id read is the one read that pays for the body — and the one the ceiling still
    // reaches: the record arrives, its trailing fields WITHHELD and every withheld key NAMED.
    let result = call(
        &mut store,
        "records",
        json!({ "collection": "huge", "ids": ["1"] }),
    );

    assert!(
        typecrate_harness::tools::inspect::payload_bytes(&result) <= 32_768,
        "the delivery seam held the cap"
    );
    assert_eq!(result["budgetTruncated"], json!(true));
    assert_eq!(result["deliveryBudgetBytes"], json!(32_768));

    let ledger = result["fieldsWithheld"]["1"]
        .as_array()
        .expect("the withheld ledger names the record");
    assert!(
        !ledger.is_empty(),
        "every withheld key is named: {ledger:?}"
    );
    assert_eq!(result["entry"]["id"], json!("1"));
    assert_eq!(result["entry"]["rev"], json!(1));

    // `id` and `rev` are never candidates: they survive every withhold.
    for key in ledger {
        let key = key.as_str().expect("a key");
        assert_ne!(key, "id");
        assert_ne!(key, "rev");
    }
}

// ---------------------------------------------------------------------------
// The store route: persistence, restart, reset — `core.records`
// ---------------------------------------------------------------------------

struct Fixture {
    directory: PathBuf,
    store: Store,
    tools: Arc<ToolRegistry>,
}

impl Fixture {
    fn new(name: &str) -> Self {
        let sequence = FIXTURE.fetch_add(1, Ordering::Relaxed);
        let directory = typecrate_harness::package_root::repo_root()
            .join("Temp")
            .join("typecrate-records")
            .join(format!("{}-{sequence}-{name}", std::process::id()));

        let _ = std::fs::remove_dir_all(&directory);
        std::fs::create_dir_all(&directory).expect("a fixture directory is creatable");

        let settings = HarnessRuntimeSettings {
            base_url: "http://records.invalid/v1".to_owned(),
            api_key: String::new(),
            model: "records/model".to_owned(),
        };
        let tools = ToolRegistry::with_options(Options {
            web_keys: WebKeys::default(),
            fetch_enabled: true,
            downloads_root: None,
            tool_settings: ToolSettings::at(directory.clone()),
            browser: None,
            canvas: None,
        });
        let store = Store::open(
            StoreConfig::at(&directory),
            settings.clone(),
            Arc::new(AgentCatalogue::builtin()),
            Arc::clone(&tools) as Arc<dyn ToolRuntime>,
            Arc::new(NoTurns) as Arc<dyn TurnExecutor>,
            TurnProjectorFactory::new(),
            Arc::new(HarnessRegistry::shipped(&settings, Vec::new())),
            Arc::new(EventHub::new()),
            Some(Arc::new(StoreTaskHost::new())),
        );

        Self {
            directory,
            store,
            tools,
        }
    }

    /// Reopens the SAME root — this fixture's restart.
    fn reopen(&self) -> Store {
        let settings = HarnessRuntimeSettings {
            base_url: "http://records.invalid/v1".to_owned(),
            api_key: String::new(),
            model: "records/model".to_owned(),
        };
        let tools = ToolRegistry::with_options(Options {
            web_keys: WebKeys::default(),
            fetch_enabled: true,
            downloads_root: None,
            tool_settings: ToolSettings::at(self.directory.clone()),
            browser: None,
            canvas: None,
        });

        Store::open(
            StoreConfig::at(&self.directory),
            settings.clone(),
            Arc::new(AgentCatalogue::builtin()),
            Arc::clone(&tools) as Arc<dyn ToolRuntime>,
            Arc::new(NoTurns) as Arc<dyn TurnExecutor>,
            TurnProjectorFactory::new(),
            Arc::new(HarnessRegistry::shipped(&settings, Vec::new())),
            Arc::new(EventHub::new()),
            Some(Arc::new(StoreTaskHost::new())),
        )
    }

    async fn session(&self) -> String {
        let response = self
            .store
            .create_session(&CreateSessionRequest {
                harness: "instruct".to_owned(),
                title: Some("records".to_owned()),
                settings: None,
            })
            .await
            .expect("a shipped preset creates a session");

        response["session"]["id"]
            .as_str()
            .expect("the created session names its id")
            .to_owned()
    }

    /// One record call over the session's live handle — the four doors' whole route.
    fn records(&self, id: &str, tool: &str, parameters: Value) -> Result<Value, String> {
        self.store
            .records_call(id, tool, &parameters, Some("eros"), Some("t1"))
    }

    /// The persisted `core.records` block — the DOCUMENT's fold (`durable_record` is what the
    /// writer serializes; the in-memory `record` map is only synced on explicit `sync_core`).
    fn persisted(&self, id: &str) -> Value {
        let inner = self.store.lock();
        let state = inner.session(id).expect("the session");

        state
            .durable_record()
            .core
            .get("records")
            .cloned()
            .expect("a fresh session's document states the records key")
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

#[tokio::test]
async fn core_records_round_trips_a_restart_and_reset_reseeds_the_engine() {
    let fixture = Fixture::new("round-trip");
    let id = fixture.session().await;

    // A fresh session's document states the key unconditionally (harness.ts:19630): the four
    // empty built-ins and the counter at 1.
    let fresh = fixture.persisted(&id);
    assert_eq!(fresh["nextId"], json!(1));
    assert_eq!(
        fresh["collections"]
            .as_object()
            .expect("collections")
            .keys()
            .cloned()
            .collect::<Vec<String>>(),
        vec!["tasks", "chapters", "profiles", "locations"],
        "the document's own key order is DECLARATION order (the sorted listing is the list call)"
    );

    // Two writes through the session route (each commits its own save).
    fixture
        .records(&id, "tasks", json!({ "tasks": [{ "text": "one" }] }))
        .expect("the add applies");
    fixture
        .records(&id, "tasks", json!({ "tasks": [{ "text": "two" }] }))
        .expect("the add applies");

    let persisted = fixture.persisted(&id);
    assert_eq!(persisted["nextId"], json!(3));
    assert_eq!(
        persisted["collections"]["tasks"]["items"]
            .as_array()
            .expect("items")
            .len(),
        2
    );

    // The RESTART reads the same state back: the ids continue, the records are all there.
    let reopened = fixture.reopen();
    let read = reopened
        .records_call(&id, "tasks", &json!({}), Some("eros"), Some("t1"))
        .expect("the restored session answers");
    assert_eq!(
        read["counts"],
        json!({ "total": 2, "completed": 0, "pending": 2 })
    );
    assert_eq!(read["storeRev"], json!(2));

    let added = reopened
        .records_call(
            &id,
            "tasks",
            &json!({ "tasks": [{ "text": "three" }] }),
            None,
            None,
        )
        .expect("the add applies");
    assert_eq!(
        added["addedIds"],
        json!(["3"]),
        "the counter survived the restart"
    );

    // Reset rewinds EVERYTHING: the next session-shaped conversation sees ids from 1.
    reopened
        .reset_session(&id)
        .await
        .expect("an idle session resets");

    let after_reset = reopened
        .records_call(&id, "tasks", &json!({}), None, None)
        .expect("the reset session answers");
    assert_eq!(after_reset["counts"]["total"], json!(0));
    assert_eq!(after_reset["storeRev"], json!(0));

    let reseeded = reopened
        .records_call(
            &id,
            "tasks",
            &json!({ "tasks": [{ "text": "fresh" }] }),
            None,
            None,
        )
        .expect("the reseeded add applies");
    assert_eq!(reseeded["addedIds"], json!(["1"]));
}

#[tokio::test]
async fn the_door_rides_the_agent_runs_seam_and_stamps_the_calling_agent() {
    let fixture = Fixture::new("door");
    let id = fixture.session().await;

    let runs: Arc<dyn typecrate_harness::ports::AgentRuns> = {
        let inner = fixture.store.lock();
        let state = inner.session(&id).expect("the session");

        Arc::new(SessionAgentRuns::new(&fixture.store, state.id()))
    };

    // The `records` DOOR (the `tasks` name is the LEGACY action-based host's — a different
    // runtime, deliberately untouched by this wave), through the same seam the four doors ride.
    let ctx = ToolExecCtx {
        run_options: None,
        name: "records".to_owned(),
        arguments: json!({ "collection": "tasks", "entries": [{ "text": "through the door" }] }),
        call_id: "call-records-door".to_owned(),
        agent: AgentIdentity {
            name: "model-a".to_owned(),
            rank: AgentRank::A,
            model: "records/model".to_owned(),
            ..AgentIdentity::default()
        },
        thread_id: "t9".to_owned(),
        run_depth: 0,
        session_id: Some(id.clone()),
        cwd: fixture.directory.clone(),
        signal: CancellationToken::new(),
        policy: ToolPolicy::default(),
        origin: ToolCallOrigin::Model,
        action_host: None,
        task_host: None,
        browser: None,
        ledger: None,
        discovery: None,
        agent_runs: Some(runs),
        delegation: None,
        run_scope: String::new(),
    };

    let outcome = fixture.tools.execute(ctx).await;
    assert!(outcome.ok, "{outcome:?}");

    let result: Value = serde_json::from_str(&outcome.content).expect("JSON");
    assert_eq!(result["addedIds"], json!(["1"]));
    assert_eq!(
        result["entries"][0]["updatedBy"],
        json!("model-a"),
        "attribution is the ctx identity, not an argument (Decision L)"
    );
    assert_eq!(result["entries"][0]["updatedThreadId"], json!("t9"));
}

// ---------------------------------------------------------------------------
// W9b/T20 — the `tasks` DOOR: the batch wrapper over the record engine
// ---------------------------------------------------------------------------

/// One `tasks` door call through the dispatch arm: the ctx carries the calling identity
/// (`model-a`/`t9`), the seam is the session's `AgentRuns`, and the store stamps the call's own
/// wall-clock ISO time (non-deterministic — each pin CAPTURES it from the first answer and the
/// rest of the document is exact around it).
async fn tasks_door(
    fixture: &Fixture,
    id: &str,
    runs: &Arc<dyn typecrate_harness::ports::AgentRuns>,
    arguments: Value,
) -> Value {
    let ctx = ToolExecCtx {
        run_options: None,
        name: "tasks".to_owned(),
        arguments,
        call_id: "call-tasks-door".to_owned(),
        agent: AgentIdentity {
            name: "model-a".to_owned(),
            rank: AgentRank::A,
            model: "records/model".to_owned(),
            ..AgentIdentity::default()
        },
        thread_id: "t9".to_owned(),
        run_depth: 0,
        session_id: Some(id.to_owned()),
        cwd: fixture.directory.clone(),
        signal: CancellationToken::new(),
        policy: ToolPolicy::default(),
        origin: ToolCallOrigin::Model,
        action_host: None,
        task_host: None,
        browser: None,
        ledger: None,
        discovery: None,
        agent_runs: Some(Arc::clone(runs)),
        delegation: None,
        run_scope: String::new(),
    };

    let outcome = fixture.tools.execute(ctx).await;

    assert!(outcome.ok, "{outcome:?}");

    serde_json::from_str(&outcome.content).expect("JSON")
}

#[tokio::test]
async fn the_tasks_door_carries_the_batch_wrapper_shape_and_the_identity_stamps() {
    let fixture = Fixture::new("tasks-door");
    let id = fixture.session().await;

    let runs: Arc<dyn typecrate_harness::ports::AgentRuns> = {
        let inner = fixture.store.lock();
        let state = inner.session(&id).expect("the session");

        Arc::new(SessionAgentRuns::new(&fixture.store, state.id()))
    };

    // 1. ADD — one record: the singular `entry` rides beside the page (a mutation keeps its
    // page; only a single-id READ deletes `entries`), the plural key stays present, and the id
    // list names what the call minted. The counts facet is the collection's boolean facet:
    // `{ total, completed, pending }` (core/task.ts:74).
    let added = tasks_door(
        &fixture,
        &id,
        &runs,
        json!({ "tasks": [{ "text": "ship T20" }] }),
    )
    .await;
    let at = added["entry"]["updatedAt"]
        .as_str()
        .expect("the write stamps its call time")
        .to_owned();
    let entry = json!({
        "id": "1",
        "text": "ship T20",
        "completed": false,
        "rev": 1,
        "updatedBy": "model-a",
        "updatedThreadId": "t9",
        "updatedAt": at,
    });

    assert_eq!(
        added,
        json!({
            "tasks": [entry],
            "counts": { "total": 1, "completed": 0, "pending": 1 },
            "page": { "offset": 0, "limit": 20, "hasMore": false },
            "storeRev": 1,
            "entry": entry,
            "addedIds": ["1"],
        }),
        "the batch envelope under the plural key, the receipt lists, and the ctx identity"
    );

    // 2. READ with NO arguments — the documented no-argument read (`tasks.tool.ts:61`): the
    // current page, no receipt keys.
    let read = tasks_door(&fixture, &id, &runs, json!({})).await;

    assert_eq!(
        read,
        json!({
            "tasks": [entry],
            "counts": { "total": 1, "completed": 0, "pending": 1 },
            "page": { "offset": 0, "limit": 20, "hasMore": false },
            "storeRev": 1,
        }),
        "the no-argument read answers the page and nothing else"
    );

    // 3. A single-id `ids` read answers `entry` and the plural key stays an EMPTY list (the
    // engine deletes `entries` for the one-id lookup; the wrapper's plural key is always
    // present — tasks.tool.ts's "`tasks: []` beside `entry` is deliberate").
    let one = tasks_door(&fixture, &id, &runs, json!({ "ids": ["1"] })).await;

    assert_eq!(
        one,
        json!({
            "tasks": [],
            "counts": { "total": 1, "completed": 0, "pending": 1 },
            "page": { "offset": 0, "limit": 20, "hasMore": false },
            "storeRev": 1,
            "entry": entry,
        }),
        "one id answers with \"entry\" (R1/T1.1's closure), the plural key empty"
    );

    // 4. PATCH with its `expects` token: the rev moves, the facet flips, `changedIds` names it.
    let patched = tasks_door(
        &fixture,
        &id,
        &runs,
        json!({
            "tasks": [{ "id": "1", "completed": true }],
            "expects": [{ "id": "1", "rev": 1 }],
        }),
    )
    .await;
    let patched_at = patched["entry"]["updatedAt"]
        .as_str()
        .expect("the patch stamps its own call time")
        .to_owned();
    let completed = json!({
        "id": "1",
        "text": "ship T20",
        "completed": true,
        "rev": 2,
        "updatedBy": "model-a",
        "updatedThreadId": "t9",
        "updatedAt": patched_at,
    });

    assert_eq!(
        patched,
        json!({
            "tasks": [completed],
            "counts": { "total": 1, "completed": 1, "pending": 0 },
            "page": { "offset": 0, "limit": 20, "hasMore": false },
            "storeRev": 2,
            "entry": completed,
            "changedIds": ["1"],
        }),
        "a guarded patch lands and the facet counts follow"
    );

    // 5. The guarded-write rule THROUGH the door: the ctx carries an identity, so a patch with
    // no token is refused with the reference's own sentence (the tail carries the current
    // record; the stamps are this call's wall clock, so the pin is the exact head).
    let guarded = fixture
        .tools
        .execute(ToolExecCtx {
            run_options: None,
            name: "tasks".to_owned(),
            arguments: json!({ "tasks": [{ "id": "1", "text": "renamed" }] }),
            call_id: "call-tasks-guarded".to_owned(),
            agent: AgentIdentity {
                name: "model-a".to_owned(),
                rank: AgentRank::A,
                model: "records/model".to_owned(),
                ..AgentIdentity::default()
            },
            thread_id: "t9".to_owned(),
            run_depth: 0,
            session_id: Some(id.clone()),
            cwd: fixture.directory.clone(),
            signal: CancellationToken::new(),
            policy: ToolPolicy::default(),
            origin: ToolCallOrigin::Model,
            action_host: None,
            task_host: None,
            browser: None,
            ledger: None,
            discovery: None,
            agent_runs: Some(Arc::clone(&runs)),
            delegation: None,
            run_scope: String::new(),
        })
        .await;

    assert!(!guarded.ok);
    assert_eq!(
        guarded.error.as_deref(),
        Some(
            format!(
                "Tool \"tasks\" failed: guarded-write: guarded write: pass \"expects\" \
                 [{{ id, rev }}] for task \"1\" (read it first). current: {{\"id\":\"1\",\"text\":\"ship T20\",\"completed\":true,\"rev\":2,\"updatedBy\":\"model-a\",\"updatedThreadId\":\"t9\",\"updatedAt\":\"{patched_at}\"}}"
            )
            .as_str()
        ),
        "the refusal is R-0009's sentence with the CURRENT record's whole wire as the tail"
    );

    // 6. The `since` feed through the wrapper: the envelope keys, `fields` naming what moved,
    // and the resume floor beside it. `limit: 1` keeps the page cheap (the manifest's own advice).
    let feed = tasks_door(&fixture, &id, &runs, json!({ "since": 0, "limit": 1 })).await;

    assert_eq!(
        feed["changes"],
        json!([
            { "rev": 1, "id": "1", "op": "add", "by": "model-a", "threadId": "t9", "at": at, "itemRev": 1 },
            { "rev": 2, "id": "1", "op": "update", "by": "model-a", "threadId": "t9", "at": patched_at, "fields": ["completed"], "itemRev": 2 },
        ]),
        "the event envelopes: field NAMES, never values (records.ts:526-535)"
    );
    assert_eq!(feed["changesHasMore"], json!(false));
    assert_eq!(feed["changesTruncated"], json!(false));
    assert_eq!(feed["oldestAvailableRev"], json!(1));
    assert_eq!(feed["droppedEvents"], json!(0));
    assert_eq!(
        feed["page"],
        json!({ "offset": 0, "limit": 1, "hasMore": false })
    );
    assert_eq!(feed["storeRev"], json!(2));

    // 7. The durable `core.records` key GAINS the tasks rows: the write went through the door
    // like every other write, and a restart reads the same records back.
    let persisted = fixture.persisted(&id);

    assert_eq!(
        persisted["collections"]["tasks"]["items"],
        json!([completed]),
        "the snapshot carries the whole stored entry (getOnly included, none here)"
    );
    assert_eq!(persisted["nextId"], json!(2));

    let reopened = fixture.reopen();
    let restored = reopened
        .records_call(&id, "tasks", &json!({}), Some("eros"), Some("t1"))
        .expect("the restored session answers");

    assert_eq!(
        restored["counts"],
        json!({ "total": 1, "completed": 1, "pending": 0 })
    );
    assert_eq!(restored["storeRev"], json!(2));

    let next = reopened
        .records_call(
            &id,
            "tasks",
            &json!({ "tasks": [{ "text": "after the restart" }] }),
            None,
            None,
        )
        .expect("the add applies");

    assert_eq!(
        next["addedIds"],
        json!(["2"]),
        "the counter survived the restart"
    );
}
