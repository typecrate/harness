//! W10/T21 — the knowledge engine (`src/store/knowledge.rs`), its durable file half, the
//! deployment-scoped mount, and the door (`src/tools/knowledge.rs`).
//!
//! TypeScript origin, audited per test: `engine/core/knowledge.ts` (the bounds `:148-219`, the
//! codes `:236-266`, the readers `:388-948`, the apply order `:59-78` + `:2131-2433`, the
//! dangling survey `:1607-1629`, the ranking `:1631-1746`, the paging `:1748-1876`),
//! `server/knowledge-file-store.ts` (the layout `:18-32`, the commit order `:96-104`), and
//! `engine/tools/runtime/knowledge.tool.ts` (the unwrap `:52-69`, the projection `:599-953`).
//! Every expected value here is the reference's contract, derived from those anchors.
//!
//! THE FIXTURE RUNS REAL MACHINERY: a `Store` over a `Temp/` directory (the records.rs posture),
//! the store's own deployment-scoped `knowledge_call` (the route every door rides), and full
//! `ToolExecCtx` door calls through the `AgentRuns` seam.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use typecrate_harness::agents::AgentCatalogue;
use typecrate_harness::config::HarnessRuntimeSettings;
use typecrate_harness::contract::{CreateSessionRequest, TurnOutcome};
use typecrate_harness::events::EventHub;
use typecrate_harness::ports::{
    AgentRuns, ToolCallOrigin, ToolExecCtx, ToolPolicy, ToolRuntime, TurnExecutor, TurnInput,
};
use typecrate_harness::projector::TurnProjectorFactory;
use typecrate_harness::registry::HarnessRegistry;
use typecrate_harness::store::actions::StoreTaskHost;
use typecrate_harness::store::knowledge::KnowledgeEngine;
use typecrate_harness::store::{Store, StoreConfig};
use typecrate_harness::tools::settings::ToolSettings;
use typecrate_harness::tools::{Options, ToolRegistry, knowledge as door, web::WebKeys};

use futures_util::future::BoxFuture;

static FIXTURE: AtomicUsize = AtomicUsize::new(0);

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

/// The scripted double for the door pins: the `AgentRuns` handle over one bare base — the same
/// posture `SessionAgentRuns` keeps, minus the session (the base is deployment state).
struct BaseRuns {
    base: Arc<typecrate_harness::store::knowledge::KnowledgeBase>,
}

impl AgentRuns for BaseRuns {
    fn manage(&self) -> Result<Value, String> {
        Err("the fixture scripts no roster".to_owned())
    }

    fn result(&self, _parameters: &Value) -> Result<Value, String> {
        Err("the fixture scripts no ledger".to_owned())
    }

    fn knowledge(&self, parameters: &Value) -> Result<Value, String> {
        self.base.call(parameters)
    }

    fn knowledge_with_options(
        &self,
        parameters: &Value,
        knowledge_owner: Option<&str>,
    ) -> Result<Value, String> {
        self.base.call_with_owner(parameters, knowledge_owner)
    }
}

/// One engine call; panics on a rejection (the rejection pins call `execute` directly).
fn call(engine: &mut KnowledgeEngine, parameters: Value) -> Value {
    engine.execute(&parameters).expect("the call is accepted")
}

/// A fresh engine: uuid v4 ids, the system clock, watermark 0.
fn engine() -> KnowledgeEngine {
    KnowledgeEngine::new()
}

/// One paragraph of `chars` ASCII `a`s — the deterministic text the bounds and the cut pins use.
fn text_of(chars: usize) -> String {
    "a".repeat(chars)
}

/// The article id of a create result.
fn article_id(result: &Value) -> String {
    result["article"]["id"]
        .as_str()
        .expect("an article id")
        .to_owned()
}

/// The paragraph ids of a create result, in order.
fn paragraph_ids(result: &Value) -> Vec<String> {
    result["createdIds"]
        .as_array()
        .expect("createdIds")
        .iter()
        .map(|id| id.as_str().expect("an id").to_owned())
        .collect()
}

/// The first paragraph's id of a created article.
fn first_paragraph(result: &Value) -> String {
    paragraph_ids(result)
        .into_iter()
        .next()
        .expect("a paragraph id")
}

// ---------------------------------------------------------------------------
// The constants and the code space (knowledge.ts:148-266)
// ---------------------------------------------------------------------------

#[test]
fn the_engine_constants_are_the_reference_figures() {
    use typecrate_harness::store::knowledge as constants;

    assert_eq!(constants::MAX_ARTICLES, 100);
    assert_eq!(constants::MAX_PARAGRAPHS, 64);
    assert_eq!(constants::MAX_TEXT, 4_000);
    assert_eq!(constants::MAX_NOTE, 500);
    assert_eq!(constants::MAX_TITLE, 200);
    assert_eq!(constants::MAX_TAGS, 16);
    assert_eq!(constants::MAX_TAG, 64);
    assert_eq!(constants::MAX_REFS, 16);
    assert_eq!(constants::MAX_ITEMS, 64);
    assert_eq!(constants::MAX_SEARCH, 50);
    assert_eq!(constants::LIST_DEFAULT_LIMIT, 20);
    assert_eq!(constants::LIST_MAX_LIMIT, 100);
    assert_eq!(constants::RESPONSE_BUDGET_BYTES, 24_576);
    assert_eq!(constants::STALE_PAYLOAD_BUDGET_BYTES, 8_192);

    // The published sets, enumerated ONCE (knowledge.ts:247-266, :2494-2501).
    assert_eq!(
        constants::ERROR_CODES,
        [
            "EKNOWLEDGE_INPUT",
            "EKNOWLEDGE_ID",
            "EKNOWLEDGE_REV",
            "EKNOWLEDGE_LIMIT",
            "EKNOWLEDGE_REF",
            "EKNOWLEDGE_NOT_FOUND"
        ]
    );
    assert_eq!(
        constants::VERBS,
        ["list", "search", "read", "create", "modify", "remove"]
    );
}

#[test]
fn a_fresh_store_lists_nothing_and_answers_the_default_page_shape() {
    let mut store = engine();

    assert_eq!(
        call(&mut store, json!({ "verb": "list" })),
        json!({
            "articles": [],
            "counts": { "total": 0 },
            "page": { "offset": 0, "limit": 20, "hasMore": false },
        })
    );
    assert_eq!(store.store_rev(), 0);
}

// ---------------------------------------------------------------------------
// Ids: uuid v4, canonicalized (knowledge.ts:21-26, :294-304)
// ---------------------------------------------------------------------------

#[test]
fn created_ids_are_uuid_v4_text() {
    let mut store = engine();
    let created = call(
        &mut store,
        json!({ "verb": "create", "title": "Ids", "content": ["one"] }),
    );

    let id = article_id(&created);

    assert_eq!(id.len(), 36);
    assert_eq!(&id[8..9], "-");
    assert_eq!(&id[13..14], "-");
    assert_eq!(&id[18..19], "-");
    // The version nibble of a uuid v4 is `4`; every other position is lowercase hex.
    assert_eq!(&id[14..15], "4");
    assert!(
        id.chars()
            .enumerate()
            .all(|(index, ch)| [8, 13, 18, 23].contains(&index) || ch.is_ascii_hexdigit())
    );

    // Every paragraph id is unique across the WHOLE store (knowledge.ts:22-25).
    let paragraph = first_paragraph(&created);

    assert_ne!(paragraph, id);
    assert_eq!(&paragraph[14..15], "4");
}

// ---------------------------------------------------------------------------
// The two-revision discipline (knowledge.ts:27-32)
// ---------------------------------------------------------------------------

#[test]
fn a_tags_only_modify_bumps_the_article_but_not_the_paragraph() {
    let mut store = engine();
    let created = call(
        &mut store,
        json!({ "verb": "create", "title": "Revs", "content": ["one"] }),
    );
    let id = article_id(&created);

    let modified = call(
        &mut store,
        json!({ "verb": "modify", "id": id, "addTags": ["costs"] }),
    );

    assert_eq!(modified["article"]["rev"], json!(2));
    assert_eq!(modified["articleFields"], json!(["tags"]));
    // An ARTICLE tags edit touches no paragraph: no changedIds, and the paragraph rev stands.
    assert!(modified.get("changedIds").is_none());

    let read = call(&mut store, json!({ "verb": "read", "id": id }));

    assert_eq!(read["paragraphs"][0]["rev"], json!(1));
    assert!(read["paragraphs"][0].get("tags").is_none());
    assert_eq!(read["tags"], json!(["costs"]));
}

#[test]
fn a_text_change_bumps_both_revisions_and_a_move_bumps_only_the_article() {
    let mut store = engine();
    let created = call(
        &mut store,
        json!({ "verb": "create", "title": "Revs", "content": ["one", "two", "three"] }),
    );
    let id = article_id(&created);
    let [p1, p2, p3] = <[String; 3]>::try_from(paragraph_ids(&created)).expect("three paragraphs");

    // A move: the article token moves, the paragraph tokens do not (knowledge.ts:29-32).
    let moved = call(
        &mut store,
        json!({ "verb": "modify", "id": id, "moveParagraphs": [{ "id": p3, "before": p1 }] }),
    );

    assert_eq!(moved["article"]["rev"], json!(2));
    assert_eq!(moved["movedIds"], json!([p3]));
    assert_eq!(
        moved["article"]["content"].as_array().map(|rows| rows
            .iter()
            .map(|row| row["id"].as_str().unwrap())
            .collect::<Vec<_>>()),
        Some(vec![p3.as_str(), p1.as_str(), p2.as_str()])
    );
    assert_eq!(moved["article"]["content"][0]["rev"], json!(1));
    assert_eq!(moved["article"]["content"][1]["rev"], json!(1));
    assert_eq!(moved["article"]["content"][2]["rev"], json!(1));

    // A text change: both move.
    let changed = call(
        &mut store,
        json!({ "verb": "modify", "id": id, "setParagraphs": [{ "id": p2, "text": "rewritten" }] }),
    );

    assert_eq!(changed["article"]["rev"], json!(3));
    assert_eq!(changed["changedIds"], json!([p2]));

    let read = call(&mut store, json!({ "verb": "read", "id": id }));

    assert_eq!(read["paragraphs"][0]["rev"], json!(1));
    assert_eq!(read["paragraphs"][1]["rev"], json!(1));
    assert_eq!(read["paragraphs"][2]["rev"], json!(2));
}

// ---------------------------------------------------------------------------
// The fixed apply order (knowledge.ts:59-74)
// ---------------------------------------------------------------------------

#[test]
fn one_modify_applies_title_tags_set_add_move_remove_in_the_fixed_order() {
    let mut store = engine();
    let created = call(
        &mut store,
        json!({ "verb": "create", "title": "Order", "tags": ["old"], "content": ["one", "two", "three"] }),
    );
    let id = article_id(&created);
    let [p1, p2, p3] = <[String; 3]>::try_from(paragraph_ids(&created)).expect("three paragraphs");

    let modified = call(
        &mut store,
        json!({
            "verb": "modify",
            "id": id,
            "title": "Order 2",
            "addTags": ["a"],
            "removeTags": ["old"],
            "setParagraphs": [{ "id": p2, "text": "two2" }],
            "addContent": ["four"],
            "moveParagraphs": [{ "id": p1, "before": p3 }],
            "removeParagraphs": [p3],
        }),
    );

    // title -> tags: both article fields moved, in that order.
    assert_eq!(modified["articleFields"], json!(["title", "tags"]));
    assert_eq!(modified["article"]["title"], json!("Order 2"));
    assert_eq!(modified["article"]["tags"], json!(["a"]));
    // setParagraphs rewrites in place; addContent APPENDS after what existed; the move reorders
    // what steps 3+4 produced ([p1,p2,p3,p4] -> move p1 before p3 -> [p2,p1,p3,p4]); the removal
    // drops p3 -> [p2,p1,p4].
    assert_eq!(modified["changedIds"], json!([p2]));
    assert_eq!(modified["createdIds"].as_array().map(Vec::len), Some(1));
    assert_eq!(modified["movedIds"], json!([p1]));
    assert_eq!(modified["removedIds"], json!([p3]));
    assert_eq!(
        modified["article"]["content"].as_array().map(|rows| rows
            .iter()
            .map(|row| row["id"].as_str().unwrap())
            .collect::<Vec<_>>()),
        Some(vec![
            p2.as_str(),
            p1.as_str(),
            paragraph_ids(&modified)[0].as_str()
        ])
    );
    assert_eq!(modified["noop"], json!(false));
    assert_eq!(modified["article"]["rev"], json!(2));
}

// ---------------------------------------------------------------------------
// No-op commits nothing (knowledge.ts:76-78)
// ---------------------------------------------------------------------------

#[test]
fn a_call_that_changes_nothing_commits_nothing() {
    let mut store = engine();
    let created = call(
        &mut store,
        json!({ "verb": "create", "title": "Noop", "content": ["one"] }),
    );
    let id = article_id(&created);
    let paragraph = first_paragraph(&created);

    // A tags edit that changes nothing: the same tag, case-folded equal.
    let modified = call(
        &mut store,
        json!({ "verb": "modify", "id": id, "setParagraphs": [{ "id": paragraph, "text": "one" }] }),
    );

    assert_eq!(modified["noop"], json!(true));
    assert_eq!(modified["noopIds"], json!([paragraph]));
    assert_eq!(modified["article"]["rev"], json!(1));
    // No watermark advance, no store change (knowledge.ts:2400-2412): the create's pending is
    // taken first (the file layer consumes it in production), and the noop leaves nothing.
    assert!(store.take_pending().is_some());
    assert_eq!(store.store_rev(), 1);
    assert!(store.take_pending().is_none());
}

// ---------------------------------------------------------------------------
// CAS: article grain, the stale refusal carries the current article (knowledge.ts:33-36)
// ---------------------------------------------------------------------------

#[test]
fn a_stale_token_refuses_the_whole_call_and_carries_the_current_article() {
    let mut store = engine();
    let created = call(
        &mut store,
        json!({ "verb": "create", "title": "Cas", "content": ["one"] }),
    );
    let id = article_id(&created);

    call(
        &mut store,
        json!({ "verb": "modify", "id": id, "expects": [{ "id": id, "rev": 1 }], "title": "Cas 2" }),
    );

    let error = store
        .execute(&json!({ "verb": "modify", "id": id, "expects": [{ "id": id, "rev": 1 }], "title": "Cas 3" }))
        .expect_err("a stale token refuses");

    assert_eq!(error.code, "EKNOWLEDGE_REV");
    assert!(error.message.starts_with("EKNOWLEDGE_REV: "));
    // The message names the sent token, the held token and the retry, and carries the CURRENT
    // article (knowledge.ts:1342-1350).
    assert!(
        error
            .message
            .contains(&format!("refused article \"{id}\" at revision 1"))
    );
    assert!(error.message.contains("the store holds revision 2"));
    assert!(
        error
            .message
            .contains(&format!("\"expects\" [{{ id: \"{id}\", rev: 2 }}]"))
    );
    assert!(error.message.contains("current: {"));

    let details = error.details.as_ref().expect("details");

    assert_eq!(details["id"], json!(id));
    assert_eq!(details["expectedRev"], json!(1));
    assert_eq!(details["currentRev"], json!(2));
    assert_eq!(details["projected"], json!(false));
    assert_eq!(details["article"]["title"], json!("Cas 2"));
    assert_eq!(details["article"]["rev"], json!(2));
}

#[test]
fn a_stale_payload_over_the_8kib_budget_degrades_to_the_outline() {
    let mut store = engine();
    let big = text_of(3_000);
    let created = call(
        &mut store,
        json!({ "verb": "create", "title": "Big", "content": [big.clone(), big.clone(), big.clone()] }),
    );
    let id = article_id(&created);

    // Three 3000-character paragraphs serialize past the 8 KiB stale budget.
    call(
        &mut store,
        json!({ "verb": "modify", "id": id, "title": "Big 2" }),
    );

    let error = store
        .execute(&json!({ "verb": "modify", "id": id, "expects": [{ "id": id, "rev": 1 }] }))
        .expect_err("a stale token refuses");

    let details = error.details.as_ref().expect("details");

    assert_eq!(details["projected"], json!(true));
    assert_eq!(details["note"], json!("paragraph text omitted"));
    // The degradation is a STATED fact in the message too (knowledge.ts:1349).
    assert!(error.message.contains("(paragraph text omitted)"));
    // The outline carries every paragraph id and rev the retry needs, with no text.
    let outline = details["article"]["outline"]
        .as_array()
        .expect("an outline");

    assert_eq!(outline.len(), 3);
    assert_eq!(outline[0]["chars"], json!(3_000));
    assert_eq!(outline[0]["rev"], json!(1));
    assert!(outline[0].get("text").is_none());
    // The structured twin IS the message's payload — one projection (knowledge.ts:1312-1315).
    assert!(details["article"].get("content").is_none());
}

#[test]
fn expects_names_one_article_and_two_tokens_for_one_are_refused() {
    let mut store = engine();
    let created = call(
        &mut store,
        json!({ "verb": "create", "title": "Token", "content": ["one"] }),
    );
    let id = article_id(&created);
    let other = article_id(&call(
        &mut store,
        json!({ "verb": "create", "title": "Other", "content": ["one"] }),
    ));

    // A token naming a DIFFERENT article is an input refusal (knowledge.ts:2118-2123).
    let error = store
        .execute(&json!({ "verb": "modify", "id": id, "expects": [{ "id": other, "rev": 1 }] }))
        .expect_err("a foreign token refuses");

    assert_eq!(error.code, "EKNOWLEDGE_INPUT");
    assert!(error.message.contains(&format!(
        "\"expects\" may only name that id; it named \"{other}\""
    )));

    // Two DIFFERENT tokens for one article are an id refusal (knowledge.ts:932-938).
    let error = store
        .execute(&json!({ "verb": "modify", "id": id, "expects": [{ "id": id, "rev": 1 }, { "id": id, "rev": 2 }] }))
        .expect_err("two tokens refuse");

    assert_eq!(error.code, "EKNOWLEDGE_ID");
    assert!(error.message.contains("two different tokens (1 and 2)"));
}

// ---------------------------------------------------------------------------
// Refs: validated on write, never cascaded (knowledge.ts:46-51, :1562-1629)
// ---------------------------------------------------------------------------

#[test]
fn a_reference_to_a_missing_article_or_paragraph_refuses_on_write() {
    let mut store = engine();
    let created = call(
        &mut store,
        json!({ "verb": "create", "title": "Refs", "content": ["one"] }),
    );
    let id = article_id(&created);
    let paragraph = first_paragraph(&created);

    // The target article does not exist.
    let ghost = "00000000-0000-4000-8000-000000000000";
    let error = store
        .execute(&json!({
            "verb": "modify", "id": id,
            "setParagraphs": [{ "id": paragraph, "refs": [{ "articleId": ghost }] }]
        }))
        .expect_err("a missing article refuses");

    assert_eq!(error.code, "EKNOWLEDGE_REF");
    assert!(error.message.contains(&format!(
        "to article \"{ghost}\", which this store does not hold"
    )));

    // The target article exists but the paragraph does not.
    let other = article_id(&call(
        &mut store,
        json!({ "verb": "create", "title": "Other", "content": ["one"] }),
    ));
    let error = store
        .execute(&json!({
            "verb": "modify", "id": id,
            "setParagraphs": [{ "id": paragraph, "refs": [{ "articleId": other, "paragraphId": ghost }] }]
        }))
        .expect_err("a missing paragraph refuses");

    assert_eq!(error.code, "EKNOWLEDGE_REF");
    assert!(
        error
            .message
            .contains(&format!("to paragraph \"{ghost}\" of article \"{other}\""))
    );
}

#[test]
fn a_reference_may_target_a_paragraph_the_same_call_appended() {
    let mut store = engine();
    let id = article_id(&call(
        &mut store,
        json!({ "verb": "create", "title": "Recipe", "content": ["first"] }),
    ));
    let pin = "11111111-1111-4111-8111-111111111111";

    // The recipe shape (knowledge.ts:66-72): a reference may point at a paragraph another step of
    // the SAME call appended — the second addContent links the first's pinned paragraph.
    let modified = call(
        &mut store,
        json!({
            "verb": "modify", "id": id,
            "addContent": [
                { "text": "appended", "id": pin },
                { "text": "links", "refs": [{ "articleId": id, "paragraphId": pin }] }
            ]
        }),
    );

    assert_eq!(modified["createdIds"][0], json!(pin));
    assert_eq!(
        modified["createdIds"].as_array().map(|rows| rows.len()),
        Some(2)
    );
    assert_eq!(
        modified["article"]["content"][2]["refs"][0]["paragraphId"],
        json!(pin)
    );
}

#[test]
fn removal_never_cascades_and_the_dangling_survey_reports_the_base() {
    let mut store = engine();
    let target_created = call(
        &mut store,
        json!({ "verb": "create", "title": "Target", "content": ["one"] }),
    );
    let target_id = article_id(&target_created);
    let target_paragraph_id = first_paragraph(&target_created);

    // A reader article links the target's paragraph AND the target by article only.

    let reader = article_id(&call(
        &mut store,
        json!({
            "verb": "create", "title": "Reader",
            "content": [{ "text": "links", "refs": [
                { "articleId": target_id, "paragraphId": target_paragraph_id },
                { "articleId": target_id }
            ] }]
        }),
    ));

    // The removed article's own refs die with it; the readers' survive and READ BACK dangling
    // (knowledge.ts:2460-2468) — the survey reports BOTH missing ids, sorted.
    let removed = call(&mut store, json!({ "verb": "remove", "id": target_id }));

    // The survey is deduped and SORTED (knowledge.ts:1607-1618), so the expected pair is sorted.
    let mut surveyed = vec![target_id.clone(), target_paragraph_id.clone()];
    surveyed.sort();

    assert_eq!(removed["removed"]["id"], json!(target_id));
    assert_eq!(removed["danglingRefs"], json!(surveyed));

    let read = call(&mut store, json!({ "verb": "read", "id": reader }));

    assert_eq!(read["danglingRefs"], json!(surveyed));
    // The reader's rev did NOT move (knowledge.ts:47-49).
    assert_eq!(read["rev"], json!(1));
}

// ---------------------------------------------------------------------------
// Search: the title lane short-circuits the text lane; the rank ceiling is 50
// (knowledge.ts:1631-1746)
// ---------------------------------------------------------------------------

#[test]
fn search_ranks_the_title_lane_first_and_reports_which_lane_answered() {
    let mut store = engine();

    call(
        &mut store,
        json!({ "verb": "create", "title": "Lane retries", "content": ["body"] }),
    );
    call(
        &mut store,
        json!({ "verb": "create", "title": "About lane retries", "content": ["body"] }),
    );
    // The text-only hit loses to BOTH title hits (knowledge.ts:1637-1641).
    call(
        &mut store,
        json!({ "verb": "create", "title": "Unrelated", "content": ["lane retries appear here"] }),
    );

    let found = call(
        &mut store,
        json!({ "verb": "search", "query": "lane retries" }),
    );

    assert_eq!(found["matchedIn"], json!("title"));
    assert_eq!(found["counts"]["total"], json!(2));
    assert_eq!(
        found["articles"].as_array().map(|rows| rows
            .iter()
            .map(|row| row["title"].as_str().unwrap())
            .collect::<Vec<_>>()),
        Some(vec!["Lane retries", "About lane retries"])
    );
    // A page row is metadata only — never the body (knowledge.ts:1003-1005).
    assert!(found["articles"][0].get("content").is_none());
}

#[test]
fn search_falls_back_to_the_text_lane_when_no_title_matches() {
    let mut store = engine();

    // Score 2 (two occurrences) outranks score 1; the tiebreak is never reached.
    call(
        &mut store,
        json!({ "verb": "create", "title": "First", "content": ["zztoken twice zztoken here"] }),
    );
    call(
        &mut store,
        json!({ "verb": "create", "title": "Second", "content": ["once zztoken"] }),
    );
    call(
        &mut store,
        json!({ "verb": "create", "title": "Third", "content": ["nothing relevant"] }),
    );

    let found = call(&mut store, json!({ "verb": "search", "query": "zztoken" }));

    assert_eq!(found["matchedIn"], json!("text"));
    assert_eq!(
        found["articles"].as_array().map(|rows| rows
            .iter()
            .map(|row| row["title"].as_str().unwrap())
            .collect::<Vec<_>>()),
        Some(vec!["First", "Second"])
    );
}

#[test]
fn search_pages_past_rank_fifty_is_refused() {
    let mut store = engine();

    for index in 0..10 {
        call(
            &mut store,
            json!({ "verb": "create", "title": format!("Ranked {index}"), "content": ["zztoken"] }),
        );
    }

    // offset + limit <= 50 (knowledge.ts:1735-1746): 40 + 20 = 60 is past the ceiling.
    let error = store
        .execute(&json!({ "verb": "search", "query": "zztoken", "offset": 40, "limit": 20 }))
        .expect_err("the rank ceiling refuses");

    assert_eq!(error.code, "EKNOWLEDGE_LIMIT");
    assert!(
        error
            .message
            .contains("asks for rank 41-60, past the KNOWLEDGE_MAX_SEARCH ceiling of 50 results")
    );

    // 30 + 20 = 50 exactly is legal.
    let page = call(
        &mut store,
        json!({ "verb": "search", "query": "zztoken", "offset": 30, "limit": 20 }),
    );

    assert_eq!(page["counts"]["total"], json!(10));
    assert_eq!(page["page"]["offset"], json!(30));
}

// ---------------------------------------------------------------------------
// Every error-code leg (knowledge.ts:236-266) and the bounds
// ---------------------------------------------------------------------------

#[test]
fn a_malformed_call_refuses_with_the_input_code() {
    let mut store = engine();

    // An unknown key on a legal verb: a refusal naming the key, never a silent drop.
    let error = store
        .execute(&json!({ "verb": "list", "bogus": 1 }))
        .expect_err("an unknown key refuses");

    assert_eq!(error.code, "EKNOWLEDGE_INPUT");
    assert!(error.message.contains(
        "has no field \"bogus\"; it takes \"verb\", \"search\", \"tag\", \"limit\", \"offset\""
    ));

    // A non-object operation.
    let error = store.execute(&json!(7)).expect_err("a number refuses");

    assert_eq!(error.code, "EKNOWLEDGE_INPUT");
    assert!(
        error
            .message
            .starts_with("EKNOWLEDGE_INPUT: knowledge takes a JSON object; received number.")
    );

    // An unknown verb.
    let error = store
        .execute(&json!({ "verb": "nope" }))
        .expect_err("an unknown verb refuses");

    assert_eq!(error.code, "EKNOWLEDGE_INPUT");
    assert!(error.message.contains("knowledge operations have a \"verb\" of \"list\", \"search\", \"read\", \"create\", \"modify\", \"remove\"; received nope."));
}

#[test]
fn a_bad_id_refuses_with_the_id_code() {
    let mut store = engine();
    let created = call(
        &mut store,
        json!({ "verb": "create", "title": "Ids", "content": ["one"] }),
    );
    let paragraph = first_paragraph(&created);

    // A non-uuid id argument.
    let error = store
        .execute(&json!({ "verb": "read", "id": "not-a-uuid" }))
        .expect_err("a non-uuid refuses");

    assert_eq!(error.code, "EKNOWLEDGE_ID");
    assert!(
        error
            .message
            .contains("\"id\" is \"not-a-uuid\", which is not a uuid")
    );

    // The same paragraph id twice in one call.
    let error = store
        .execute(&json!({ "verb": "read", "id": article_id(&created), "paragraphs": [paragraph.clone(), paragraph] }))
        .expect_err("a repeated id refuses");

    assert_eq!(error.code, "EKNOWLEDGE_ID");
    assert!(
        error
            .message
            .contains(&format!("names \"{paragraph}\" twice"))
    );
}

#[test]
fn a_bound_refuses_with_the_limit_code_and_quotes_the_size() {
    let mut store = engine();

    // Title over 200.
    let error = store
        .execute(&json!({ "verb": "create", "title": text_of(201), "content": ["one"] }))
        .expect_err("a long title refuses");

    assert_eq!(error.code, "EKNOWLEDGE_LIMIT");
    assert!(
        error
            .message
            .contains("\"title\" is 201 characters, over the KNOWLEDGE_MAX_TITLE limit of 200")
    );

    // Paragraph text over 4000.
    let error = store
        .execute(&json!({ "verb": "create", "title": "T", "content": [text_of(4_001)] }))
        .expect_err("a long paragraph refuses");

    assert_eq!(error.code, "EKNOWLEDGE_LIMIT");
    assert!(
        error
            .message
            .contains("over the KNOWLEDGE_MAX_TEXT limit of 4000")
    );

    // The paragraph bound: 64 existing + 1 appended is past 64 (knowledge.ts:2284-2297).
    let content: Vec<Value> = (0..64)
        .map(|index| json!(text_of(10 + index % 5)))
        .collect();
    let id = article_id(&call(
        &mut store,
        json!({ "verb": "create", "title": "Full", "content": content }),
    ));

    let error = store
        .execute(&json!({ "verb": "modify", "id": id, "addContent": ["one more"] }))
        .expect_err("the 65th paragraph refuses");

    assert_eq!(error.code, "EKNOWLEDGE_LIMIT");
    assert!(error.message.contains("would leave 65 paragraphs"));

    // The store bound: 100 articles ("Full" + 99), and the 101st refuses.
    for index in 0..99 {
        call(
            &mut store,
            json!({ "verb": "create", "title": format!("Article {index}"), "content": ["one"] }),
        );
    }

    let error = store
        .execute(&json!({ "verb": "create", "title": "One too many", "content": ["one"] }))
        .expect_err("the 101st article refuses");

    assert_eq!(error.code, "EKNOWLEDGE_LIMIT");
    assert!(error.message.contains("the store holds 100 articles"));
}

#[test]
fn a_missing_article_or_paragraph_refuses_with_the_not_found_code() {
    let mut store = engine();
    let created = call(
        &mut store,
        json!({ "verb": "create", "title": "Found", "content": ["one"] }),
    );
    let id = article_id(&created);

    let error = store
        .execute(&json!({ "verb": "read", "id": "22222222-2222-4222-8222-222222222222" }))
        .expect_err("an unknown article refuses");

    assert_eq!(error.code, "EKNOWLEDGE_NOT_FOUND");
    assert!(
        error
            .message
            .contains("found no article \"22222222-2222-4222-8222-222222222222\"")
    );

    let error = store
        .execute(&json!({
            "verb": "modify", "id": id,
            "setParagraphs": [{ "id": "33333333-3333-4333-8333-333333333333", "text": "x" }]
        }))
        .expect_err("an unknown paragraph refuses");

    assert_eq!(error.code, "EKNOWLEDGE_NOT_FOUND");
    assert!(
        error
            .message
            .contains("does not hold. Use \"addContent\" to append a paragraph")
    );
}

// ---------------------------------------------------------------------------
// The read projections (knowledge.ts:1794-1958)
// ---------------------------------------------------------------------------

#[test]
fn a_read_window_reports_its_bounds_and_a_selection_is_a_window() {
    let mut store = engine();
    let created = call(
        &mut store,
        json!({ "verb": "create", "title": "Window", "content": ["one", "two", "three", "four"] }),
    );
    let id = article_id(&created);
    let [p1, p2, p3, _p4] =
        <[String; 4]>::try_from(paragraph_ids(&created)).expect("four paragraphs");

    // A window: from/limit/totalParagraphs/truncated ride together.
    let windowed = call(
        &mut store,
        json!({ "verb": "read", "id": id, "from": 1, "limit": 2 }),
    );

    assert_eq!(windowed["from"], json!(1));
    assert_eq!(windowed["limit"], json!(2));
    assert_eq!(windowed["totalParagraphs"], json!(4));
    assert_eq!(windowed["truncated"], json!(true));
    assert_eq!(windowed["paragraphCount"], json!(4));
    assert_eq!(windowed["paragraphs"][0]["id"], json!(p2));

    // A full read is not a subset: the window keys are ABSENT.
    let whole = call(&mut store, json!({ "verb": "read", "id": id }));

    assert!(whole.get("from").is_none());
    assert!(whole.get("truncated").is_none());
    assert_eq!(whole["paragraphCount"], json!(4));

    // A selection is returned in the ARTICLE's order, and `from` is the first stored index.
    let selected = call(
        &mut store,
        json!({ "verb": "read", "id": id, "paragraphs": [p3, p1] }),
    );

    assert_eq!(selected["from"], json!(0));
    assert_eq!(selected["limit"], json!(2));
    assert_eq!(selected["truncated"], json!(true));
    assert_eq!(selected["paragraphs"][0]["id"], json!(p1));
    assert_eq!(selected["paragraphs"][1]["id"], json!(p3));

    // Selection + window is a contradiction (knowledge.ts:1907-1914).
    let error = store
        .execute(&json!({ "verb": "read", "id": id, "paragraphs": [p1], "from": 1 }))
        .expect_err("selection + window refuses");

    assert_eq!(error.code, "EKNOWLEDGE_INPUT");
    assert!(
        error
            .message
            .contains("takes \"paragraphs\" or \"from\"/\"limit\", not both")
    );
}

#[test]
fn an_outline_answers_ids_revs_and_sizes_with_no_text() {
    let mut store = engine();
    let created = call(
        &mut store,
        json!({ "verb": "create", "title": "Outline", "content": ["one", "two"] }),
    );
    let id = article_id(&created);
    let [p1, p2] = <[String; 2]>::try_from(paragraph_ids(&created)).expect("two paragraphs");

    let outlined = call(
        &mut store,
        json!({ "verb": "read", "id": id, "outline": true }),
    );

    assert_eq!(
        outlined["outline"],
        json!([
            { "id": p1, "rev": 1, "updatedAt": outlined["outline"][0]["updatedAt"], "chars": 3 },
            { "id": p2, "rev": 1, "updatedAt": outlined["outline"][1]["updatedAt"], "chars": 3 },
        ])
    );
    assert!(outlined.get("paragraphs").is_none());
}

// ---------------------------------------------------------------------------
// The door (knowledge.tool.ts:52-69, :599-953, :989-994)
// ---------------------------------------------------------------------------

/// A door fixture: a real `Temp/typecrate-knowledge/` directory (the crate's fixture
/// convention) with its base, Drop-cleaned.
struct DoorFixture {
    directory: PathBuf,
    base: Arc<typecrate_harness::store::knowledge::KnowledgeBase>,
}

impl DoorFixture {
    fn new(name: &str) -> Self {
        let sequence = FIXTURE.fetch_add(1, Ordering::Relaxed);
        let directory = typecrate_harness::package_root::repo_root()
            .join("Temp")
            .join("typecrate-knowledge")
            .join(format!("{}-{sequence}-{name}", std::process::id()));

        let _ = std::fs::remove_dir_all(&directory);
        std::fs::create_dir_all(&directory).expect("a fixture directory is creatable");

        let (base, diagnostics) = typecrate_harness::store::knowledge::KnowledgeBase::open(
            directory.join("harness").join("knowledge"),
        );

        assert!(
            diagnostics.is_empty(),
            "a fresh base loads clean: {diagnostics:?}"
        );

        Self {
            directory,
            base: Arc::new(base),
        }
    }
}

impl Drop for DoorFixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

/// One door call over a bare base's seam.
fn door_call(
    base: &Arc<typecrate_harness::store::knowledge::KnowledgeBase>,
    arguments: Value,
) -> Result<door::DoorAnswer, typecrate_harness::tools::result::ToolFailure> {
    door_call_with_owner(base, arguments, None)
}

fn door_call_with_owner(
    base: &Arc<typecrate_harness::store::knowledge::KnowledgeBase>,
    arguments: Value,
    knowledge_owner: Option<&str>,
) -> Result<door::DoorAnswer, typecrate_harness::tools::result::ToolFailure> {
    let ctx = ToolExecCtx {
        run_options: knowledge_owner.map(|owner| typecrate_harness::contract::RunOptions {
            knowledge_owner: Some(owner.to_owned()),
            ..Default::default()
        }),
        name: door::NAME.to_owned(),
        arguments,
        call_id: "call-knowledge".to_owned(),
        agent: Default::default(),
        thread_id: String::new(),
        run_depth: 0,
        agent_runs: Some(Arc::new(BaseRuns {
            base: Arc::clone(base),
        })),
        session_id: Some("session-1".to_owned()),
        cwd: PathBuf::from("."),
        signal: CancellationToken::new(),
        policy: ToolPolicy::default(),
        action_host: None,
        task_host: None,
        browser: None,
        ledger: None,
        origin: ToolCallOrigin::Manual,
        discovery: None,
        delegation: None,
        run_scope: String::new(),
    };

    door::run(&ctx, &ctx.arguments)
}

/// One MANUAL-channel call (T28/W14a): the door's `manual` read over the same bare base —
/// the full engine result, bounded exactly as the runtime bounds every manual value.
fn door_manual(
    base: &Arc<typecrate_harness::store::knowledge::KnowledgeBase>,
    arguments: Value,
) -> Result<Value, typecrate_harness::tools::result::ToolFailure> {
    let ctx = ToolExecCtx {
        run_options: None,
        name: door::NAME.to_owned(),
        arguments,
        call_id: "call-knowledge".to_owned(),
        agent: Default::default(),
        thread_id: String::new(),
        run_depth: 0,
        agent_runs: Some(Arc::new(BaseRuns {
            base: Arc::clone(base),
        })),
        session_id: Some("session-1".to_owned()),
        cwd: PathBuf::from("."),
        signal: CancellationToken::new(),
        policy: ToolPolicy::default(),
        action_host: None,
        task_host: None,
        browser: None,
        ledger: None,
        origin: ToolCallOrigin::Manual,
        discovery: None,
        delegation: None,
        run_scope: String::new(),
    };

    door::manual(&ctx, &ctx.arguments)
}

#[test]
fn an_empty_call_is_the_default_list_and_the_unwrap_reads_both_spellings() {
    let fixture = DoorFixture::new("door");
    let base = &fixture.base;

    // `{}` means `list` (knowledge.tool.ts:61-66).
    let answer = door_call(base, json!({})).expect("the default case answers");

    assert_eq!(
        answer.projection,
        json!({
            "total": 0,
            "page": { "offset": 0, "limit": 20, "hasMore": false },
            "articles": [],
        })
    );

    // The WRAPPER spelling and the FLAT spelling land in the same place (knowledge.tool.ts:52-60).
    base.call(&json!({ "verb": "create", "title": "Wrapped", "content": ["one"] }))
        .expect("a create");

    let wrapped = door_call(base, json!({ "operation": { "verb": "list" } })).expect("the wrapper");
    let flat = door_call(base, json!({ "verb": "list" })).expect("the flat keys");

    assert_eq!(wrapped.projection, flat.projection);
    assert_eq!(wrapped.projection["total"], json!(1));
    assert_eq!(wrapped.machine["articles"][0]["title"], json!("Wrapped"));
}

#[test]
fn knowledge_owner_is_isolated_per_story_and_survives_modification() {
    let fixture = DoorFixture::new("story-owners");
    let base = &fixture.base;
    let first = door_call_with_owner(
        base,
        json!({"verb":"create","title":"First","content":["first story"]}),
        Some("  story-one  "),
    )
    .expect("the first story create");
    let second = door_call_with_owner(
        base,
        json!({"verb":"create","title":"Second","content":["second story"]}),
        Some("story-two"),
    )
    .expect("the second story create");
    let first_id = article_id(&first.machine);
    let second_id = article_id(&second.machine);

    let snapshot = base.snapshot();
    let articles = snapshot["articles"].as_array().expect("articles");
    assert_eq!(articles.len(), 2);
    assert_eq!(articles[0]["id"], json!(first_id));
    assert_eq!(articles[0]["harness"], json!("story-one"));
    assert_eq!(articles[1]["id"], json!(second_id));
    assert_eq!(articles[1]["harness"], json!("story-two"));

    // A different story may modify the shared article, but ownership remains the creator's fact.
    door_call_with_owner(
        base,
        json!({"verb":"modify","id":first_id,"addContent":["second story edit"]}),
        Some("story-two"),
    )
    .expect("the cross-story modification");
    let snapshot = base.snapshot();
    let articles = snapshot["articles"].as_array().expect("articles");
    let first = articles
        .iter()
        .find(|article| article["id"] == json!(first_id))
        .expect("the first article");
    let second = articles
        .iter()
        .find(|article| article["id"] == json!(second_id))
        .expect("the second article");
    assert_eq!(first["harness"], json!("story-one"));
    assert_eq!(second["harness"], json!("story-two"));
}

#[test]
fn expects_carries_at_most_one_token_at_the_door() {
    let fixture = DoorFixture::new("expects");
    let base = &fixture.base;

    let created = base
        .call(&json!({ "verb": "create", "title": "Token", "content": ["one"] }))
        .expect("a create");
    let id = article_id(&created);

    // The schema's ceiling (knowledge.tool.ts:495-514), enforced at the door: a REJECTED schema
    // sentence — the class the dispatch's `missing_required` answers with, never an engine code.
    let error = door_call(
        base,
        json!({
            "operation": { "verb": "modify", "id": id, "expects": [{ "id": id, "rev": 1 }, { "id": id, "rev": 1 }] }
        }),
    )
    .expect_err("two tokens refuse");

    let typecrate_harness::tools::result::ToolFailure::Rejected(message) = error else {
        panic!("the ceiling is a schema rejection");
    };

    assert_eq!(
        message,
        "Tool \"knowledge\" received arguments that do not match its schema: \"operation.expects\" carries 2 tokens, over its maximum of 1 — one call guards one article."
    );
}

#[test]
fn a_call_with_no_seam_refuses_with_the_input_code() {
    // The entry's own refusal (knowledge.tool.ts:989-994): no base means no store, and the code
    // folds into the single-string outcome as its first token.
    let ctx = ToolExecCtx {
        run_options: None,
        name: door::NAME.to_owned(),
        arguments: json!({}),
        call_id: "call-knowledge".to_owned(),
        agent: Default::default(),
        thread_id: String::new(),
        run_depth: 0,
        agent_runs: None,
        session_id: Some("session-1".to_owned()),
        cwd: PathBuf::from("."),
        signal: CancellationToken::new(),
        policy: ToolPolicy::default(),
        action_host: None,
        task_host: None,
        browser: None,
        ledger: None,
        origin: ToolCallOrigin::Manual,
        discovery: None,
        delegation: None,
        run_scope: String::new(),
    };

    let error = door::run(&ctx, &ctx.arguments).expect_err("no seam refuses");

    let typecrate_harness::tools::result::ToolFailure::Failed(message) = error else {
        panic!("the no-seam refusal is a failed call");
    };

    assert_eq!(message, door::NO_SEAM_THROW);
    assert!(message.starts_with("EKNOWLEDGE_INPUT: "));
    assert!(message.contains("knowledge requires a knowledge base, and this harness has none"));
}

#[test]
fn the_projection_cuts_at_24576_via_halving_and_the_machine_result_is_retained() {
    // Six 3900-character paragraphs: the engine's own read budget keeps all six (24,407 bytes,
    // under 24,576), while the projection's note-reserved threshold (24,576 - 512 = 24,064) cuts
    // by HALVING — six rows price past it, three fit (knowledge.tool.ts:637-674).
    let fixture = DoorFixture::new("cut");
    let base = &fixture.base;
    let paragraph = text_of(3_900);
    let content: Vec<Value> = (0..6).map(|_| json!(paragraph)).collect();

    let created = base
        .call(&json!({ "verb": "create", "title": "Cut", "content": content }))
        .expect("a create");
    let id = article_id(&created);

    let answer = door_call(base, json!({ "verb": "read", "id": id })).expect("a read");

    // The MODEL content is cut: halving drops the tail and says so.
    let rows = answer.projection["paragraphs"]
        .as_array()
        .expect("paragraphs");

    assert_eq!(rows.len(), 3, "the halving cut: {} rows", rows.len());
    assert!(
        typecrate_harness::payload::model_payload_bytes(
            &serde_json::to_string(&answer.projection).expect("serializes")
        ) <= 24 * 1024
    );
    assert_eq!(
        answer.projection["note"],
        json!(
            "Projection cut for the 24576-byte model budget: 3 of 6 paragraphs not shown (the tail was dropped); ask for the next window (from/limit) or the paragraph ids you still need"
        )
    );
    assert_eq!(answer.projection["omitted"], json!(3));

    // The FULL engine result is retained on the door's second channel — every body intact.
    let machine_paragraphs = answer.machine["paragraphs"]
        .as_array()
        .expect("the machine paragraphs");

    assert_eq!(machine_paragraphs.len(), 6);
    assert_eq!(machine_paragraphs[0]["text"], json!(paragraph));

    // And the base still holds the article whole.
    let snapshot = base.snapshot();

    assert_eq!(
        snapshot["articles"][0]["content"]
            .as_array()
            .map(|rows| rows.len()),
        Some(6)
    );
}

#[tokio::test]
async fn the_dispatch_arm_answers_the_default_case_over_a_live_registry() {
    let fixture = DoorFixture::new("dispatch");
    let base = fixture.base.clone();

    let registry = ToolRegistry::with_options(Options {
        web_keys: WebKeys::default(),
        fetch_enabled: true,
        downloads_root: None,
        tool_settings: ToolSettings::default(),
        browser: None,
        canvas: None,
    });

    let runtime: Arc<dyn ToolRuntime> = registry;
    let ctx = ToolExecCtx {
        run_options: None,
        name: door::NAME.to_owned(),
        arguments: json!({}),
        call_id: "call-knowledge".to_owned(),
        agent: Default::default(),
        thread_id: String::new(),
        run_depth: 0,
        agent_runs: Some(Arc::new(BaseRuns { base })),
        session_id: Some("session-1".to_owned()),
        cwd: PathBuf::from("."),
        signal: CancellationToken::new(),
        policy: ToolPolicy::default(),
        action_host: None,
        task_host: None,
        browser: None,
        ledger: None,
        origin: ToolCallOrigin::Manual,
        discovery: None,
        delegation: None,
        run_scope: String::new(),
    };

    let outcome = runtime.execute(ctx).await;

    assert!(outcome.ok);
    assert_eq!(
        outcome.content,
        "{\"total\":0,\"page\":{\"offset\":0,\"limit\":20,\"hasMore\":false},\"articles\":[]}"
    );
}

#[test]
fn the_knowledge_row_left_the_missing_capability_list() {
    // MISSING_CAPABILITY 6 -> 5 (W10/T21): the row is Live, so neither the capability lookup nor
    // the hint sentence answers for it. W11/T21 flipped the canvas family (5 -> 2), so the
    // still-missing example is `toolRegistry` — the staged pair.
    assert!(typecrate_harness::tools::missing_capability("knowledge").is_none());
    assert!(typecrate_harness::tools::missing_capability_hint("knowledge").is_none());
    assert!(typecrate_harness::tools::missing_capability("toolRegistry").is_some());
}

// ---------------------------------------------------------------------------
// The store route + the durable half (knowledge-file-store.ts:18-32, :96-104)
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
            .join("typecrate-knowledge")
            .join(format!("{}-{sequence}-{name}", std::process::id()));

        let _ = std::fs::remove_dir_all(&directory);
        std::fs::create_dir_all(&directory).expect("a fixture directory is creatable");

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
            settings(),
            Arc::new(AgentCatalogue::builtin()),
            Arc::clone(&tools) as Arc<dyn ToolRuntime>,
            Arc::new(NoTurns) as Arc<dyn TurnExecutor>,
            TurnProjectorFactory::new(),
            Arc::new(HarnessRegistry::shipped(&settings(), Vec::new())),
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
            settings(),
            Arc::new(AgentCatalogue::builtin()),
            Arc::clone(&tools) as Arc<dyn ToolRuntime>,
            Arc::new(NoTurns) as Arc<dyn TurnExecutor>,
            TurnProjectorFactory::new(),
            Arc::new(HarnessRegistry::shipped(&settings(), Vec::new())),
            Arc::new(EventHub::new()),
            Some(Arc::new(StoreTaskHost::new())),
        )
    }

    async fn session(&self) -> String {
        let response = self
            .store
            .create_session(&CreateSessionRequest {
                harness: "instruct".to_owned(),
                title: Some("knowledge".to_owned()),
                settings: None,
            })
            .await
            .expect("a shipped preset creates a session");

        response["session"]["id"]
            .as_str()
            .expect("the created session names its id")
            .to_owned()
    }

    /// The knowledge directory: `<databaseRoot>/harness/knowledge/`.
    fn knowledge_directory(&self) -> PathBuf {
        self.directory.join("harness").join("knowledge")
    }

    /// One knowledge call over the store's deployment-scoped base — the route every door rides.
    fn knowledge(&self, parameters: Value) -> Result<Value, String> {
        self.store.knowledge_call(&parameters)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

fn settings() -> HarnessRuntimeSettings {
    HarnessRuntimeSettings {
        base_url: "http://knowledge.invalid/v1".to_owned(),
        api_key: String::new(),
        model: "knowledge/model".to_owned(),
    }
}

#[test]
fn the_commit_writes_one_file_per_article_and_the_index_rides_last() {
    let fixture = Fixture::new("files");

    let first = fixture
        .knowledge(json!({ "verb": "create", "title": "First", "content": ["one"] }))
        .expect("a create");
    let second = fixture
        .knowledge(json!({ "verb": "create", "title": "Second", "content": ["one"] }))
        .expect("a create");

    let directory = fixture.knowledge_directory();
    let mut names: Vec<String> = std::fs::read_dir(&directory)
        .expect("the directory")
        .flatten()
        .map(|entry| entry.file_name().to_string_lossy().to_string())
        .collect();
    names.sort();

    // ONE `<id>.json` per article + the accelerator — and NO staging leftover (the commit is
    // atomic: staging is renamed, and a failure removes it). Both lists are sorted, so the pin
    // does not depend on which uuid happens to sort first.
    let mut expected = vec![
        format!("{}.json", article_id(&first)),
        format!("{}.json", article_id(&second)),
        "index.json".to_owned(),
    ];
    expected.sort();

    assert_eq!(names, expected);

    // The index is the read accelerator: one row per article, the file name a BASENAME, plus the
    // ONE non-derivable field (knowledge-file-store.ts:342-368).
    let index: Value = serde_json::from_str(
        &std::fs::read_to_string(directory.join("index.json")).expect("the index"),
    )
    .expect("the index parses");

    assert_eq!(index["version"], json!(1));
    assert_eq!(index["storeRev"], json!(2));
    assert!(index["savedAt"].as_str().is_some());
    assert_eq!(index["articles"].as_array().map(|rows| rows.len()), Some(2));

    let row = index["articles"][0].as_object().expect("a row");

    assert_eq!(
        row.keys().collect::<Vec<_>>(),
        vec!["id", "title", "updatedAt", "file"]
    );
    assert_eq!(
        row["file"],
        json!(format!(
            "{}.json",
            index["articles"][0]["id"].as_str().expect("an id")
        ))
    );

    // The ARTICLE FILES are the record: `{version, article}` with the engine's exact article.
    let file: Value = serde_json::from_str(
        &std::fs::read_to_string(directory.join(format!("{}.json", article_id(&first))))
            .expect("the file"),
    )
    .expect("the file parses");

    assert_eq!(file["version"], json!(1));
    assert_eq!(
        file["article"],
        fixture.store.knowledge().snapshot()["articles"][0]
    );
    assert_eq!(file["article"]["title"], json!("First"));
}

#[test]
fn a_store_restart_rehydrates_from_disk() {
    let fixture = Fixture::new("restart");

    let created = fixture
        .knowledge(json!({ "verb": "create", "title": "Survivor", "tags": ["costs"], "content": ["one", "two"] }))
        .expect("a create");

    let before = fixture.store.knowledge().snapshot();
    let reopened = fixture.reopen();

    // The second store over the SAME root reads the articles back (knowledge-file-store.ts:11-16).
    let listed = reopened
        .knowledge_call(&json!({ "verb": "list" }))
        .expect("a list");

    assert_eq!(listed["counts"]["total"], json!(1));
    assert_eq!(listed["articles"][0]["id"], json!(article_id(&created)));
    assert_eq!(listed["articles"][0]["title"], json!("Survivor"));
    assert_eq!(listed["articles"][0]["tags"], json!(["costs"]));

    // The snapshot round-trips byte-for-byte, watermark included.
    assert_eq!(reopened.knowledge().snapshot(), before);
}

#[tokio::test]
async fn a_session_delete_and_reset_leave_the_base_intact() {
    let fixture = Fixture::new("lifetime");
    let id = fixture.session().await;

    fixture
        .knowledge(json!({ "verb": "create", "title": "Deployment", "content": ["one"] }))
        .expect("a create");

    // The base is DEPLOYMENT state (knowledge.ts:549-555; harness.ts:5054-5063): the session's
    // deletion must not take articles.
    fixture.store.delete_session(&id).await.expect("a delete");

    let listed = fixture
        .knowledge(json!({ "verb": "list" }))
        .expect("a list");

    assert_eq!(listed["counts"]["total"], json!(1));
    assert_eq!(listed["articles"][0]["title"], json!("Deployment"));

    // A reset is a session fact too — the base stands.
    let id = fixture.session().await;
    fixture.store.reset_session(&id).await.expect("a reset");

    let listed = fixture
        .knowledge(json!({ "verb": "list" }))
        .expect("a list");

    assert_eq!(listed["counts"]["total"], json!(1));
}

#[test]
fn a_noop_modify_writes_no_bytes_and_the_accelerator_round_trips_an_edit() {
    let fixture = Fixture::new("roundtrip");

    let created = fixture
        .knowledge(json!({ "verb": "create", "title": "Edit", "content": ["one"] }))
        .expect("a create");
    let id = article_id(&created);
    let paragraph = first_paragraph(&created);

    let directory = fixture.knowledge_directory();
    let index_before = std::fs::read_to_string(directory.join("index.json")).expect("the index");
    let file_before =
        std::fs::read_to_string(directory.join(format!("{id}.json"))).expect("the file");

    // A no-op commits NOTHING: no index rewrite, no file rewrite (knowledge.ts:76-78).
    fixture
        .knowledge(json!({
            "verb": "modify", "id": id,
            "setParagraphs": [{ "id": paragraph, "text": "one" }]
        }))
        .expect("a noop modify");

    assert_eq!(
        std::fs::read_to_string(directory.join("index.json")).expect("the index"),
        index_before
    );
    assert_eq!(
        std::fs::read_to_string(directory.join(format!("{id}.json"))).expect("the file"),
        file_before
    );

    // A real edit: the article file and the accelerator row both move.
    fixture
        .knowledge(json!({ "verb": "modify", "id": id, "title": "Edit 2" }))
        .expect("a modify");

    let index: Value = serde_json::from_str(
        &std::fs::read_to_string(directory.join("index.json")).expect("the index"),
    )
    .expect("the index parses");

    assert_eq!(index["storeRev"], json!(2));
    assert_eq!(index["articles"][0]["title"], json!("Edit 2"));

    let file: Value = serde_json::from_str(
        &std::fs::read_to_string(directory.join(format!("{id}.json"))).expect("the file"),
    )
    .expect("the file parses");

    assert_eq!(file["article"]["title"], json!("Edit 2"));
    assert_eq!(file["article"]["rev"], json!(2));
}

#[tokio::test]
async fn the_manual_door_reaches_the_deployment_base_through_the_store_ctx() {
    let fixture = Fixture::new("manual-door");
    let id = fixture.session().await;

    // `Store::tool_ctx` wires the seam for `knowledge` (store/tools.rs), so a REST manual call
    // runs the deployment base exactly like a model call.
    let ctx = {
        let inner = fixture.store.lock();
        let state = inner.session(&id).expect("the session");

        fixture.store.tool_ctx(
            state,
            "knowledge",
            json!({ "verb": "list" }),
            "call-knowledge",
        )
    };

    let outcome = fixture.tools.execute(ctx).await;

    assert!(outcome.ok);
    assert_eq!(
        outcome.content,
        "{\"total\":0,\"page\":{\"offset\":0,\"limit\":20,\"hasMore\":false},\"articles\":[]}"
    );
}

// ---------------------------------------------------------------------------
// The engine's snapshot seam (knowledge.ts:2565-2605)
// ---------------------------------------------------------------------------

#[test]
fn a_restore_validates_into_copies_and_a_reset_clears() {
    let mut store = engine();
    let created = call(
        &mut store,
        json!({ "verb": "create", "title": "Snap", "content": ["one"] }),
    );
    let id = article_id(&created);

    let snapshot = store.snapshot();

    // A fresh engine restores the whole store, watermark included.
    let mut restored = engine();
    restored.restore(&snapshot).expect("a restore");

    assert_eq!(restored.snapshot(), snapshot);
    assert_eq!(restored.store_rev(), 1);

    // A rejected restore leaves the live store exactly as it was (knowledge.ts:2574-2575).
    let corrupted = json!({ "storeRev": 0, "articles": [], "extra": 1 });

    let error = restored
        .restore(&corrupted)
        .expect_err("an unknown key refuses");

    assert_eq!(error.code, "EKNOWLEDGE_INPUT");
    assert!(error.message.contains("has an unknown field \"extra\""));
    assert_eq!(restored.snapshot(), snapshot);

    // Reset: a clean start, watermark 0.
    restored.reset();

    assert_eq!(restored.store_rev(), 0);
    assert_eq!(
        restored.snapshot()["articles"]
            .as_array()
            .map(|rows| rows.len()),
        Some(0)
    );

    // The restored row names the article the ORIGINAL minted.
    assert_eq!(snapshot["articles"][0]["id"], json!(id));
}

/// T28/W14a — `toolText`'s MACHINE channel on the manual-execution answer
/// (`api.ts` `successfulToolResult`/`boundToolValue`): the manual read answers the FULL
/// engine result — the engine's own document, budget fields and all — bounded exactly as the
/// runtime bounds every manual value, and NOT the door's bounded prose.
#[test]
fn the_manual_channel_answers_the_full_engine_result_not_the_projection() {
    let fixture = DoorFixture::new("manual-channel");
    let base = &fixture.base;

    base.call(&json!({"verb": "create", "title": "Cas", "content": ["a paragraph"]}))
        .expect("a create");
    let listed = base.call(&json!({"verb": "list"})).expect("the list");
    let id = listed["articles"][0]["id"]
        .as_str()
        .expect("the listed article's id")
        .to_owned();

    // The machine document WHOLE: the engine's own answer, not the bounded prose.
    let machine = door_manual(base, json!({"verb": "read", "id": id.clone()}))
        .expect("the manual read answers");
    let engine_read = base
        .call(&json!({"verb": "read", "id": id.clone()}))
        .expect("the engine's answer");

    assert_eq!(machine, engine_read);

    // The two channels are NOT the same document: the projection is the door's bounded prose.
    let answer = door_call(base, json!({"verb": "read", "id": id})).expect("the door");
    assert_ne!(machine, answer.projection);

    // The machine document is the engine's OWN answer — its article object with the engine's
    // fields (the F-CUTTER leg of `manual` guards a hand-built machine the engine seam cannot
    // produce — the engine's own 24 KiB response budget paginates below the shared cap — so
    // that leg stays a guard, not a pin).
    assert_eq!(machine["title"], json!("Cas"));
    assert_eq!(machine["paragraphCount"], json!(1));
}
