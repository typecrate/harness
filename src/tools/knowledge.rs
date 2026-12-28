//! `knowledge` — the model-facing door to the deployment-scoped knowledge base (W10/T21).
//!
//! TypeScript origin: `engine/tools/runtime/knowledge.tool.ts` (1,105 lines) — the schema
//! (`:209-521`: ONE object-valued `operation` property, NOT required, the flat six-verb key set
//! strict at both levels), the single-property unwrap (`:52-60`, `:61-69`: `{}` means `list`), the
//! no-seam refusal (`:989-994`, code `EKNOWLEDGE_INPUT`), and the bounded projection
//! (`:599-953`: model prose cut to 24,576 escaped payload bytes via HALVING with a cut note,
//! returned through `toolText(content, projection)` so the API keeps the full engine result).
//! The ENGINE is `src/store/knowledge.rs`; this module is the DOOR, thin on purpose.
//!
//! THE SEAM: `ctx.agent_runs` (`ports::AgentRuns::knowledge`) — the W6/W8 handle pattern the
//! record doors ride, with the W7b/W9a stated-deviation precedent (the tool runtime must not
//! import the store; a scripted double carries no base). The turn path wires it unconditionally
//! (`store/turns.rs` `build_input`); `Store::tool_ctx` wires it for this name too, so the REST
//! manual door reaches the same deployment base.
//!
//! THE `toolText` MAPPING (stated — the crate's outcome shape has ONE text channel). TS returns
//! `toolText(result, projection)`: `content` is the machine view the API keeps, the projection is
//! the transcript prose. `ToolExecOutcome` (ports.rs:1028) carries exactly one string (`content`,
//! which the transcript AND the manual route both read), and `src/turn.rs`/`src/tools/result.rs`
//! are frozen for this wave — so the pair maps onto the OUTCOME as:
//!   * `outcome.content` = the PROJECTION (the model pays the bounded prose — the side the
//!     description and the acceptance criteria make load-bearing);
//!   * the FULL engine result is the door's SECOND channel: [`DoorAnswer::machine`], which the
//!     dispatch arm drops onto the single-channel outcome for the MODEL path. The MANUAL
//!     execution route reads it through [`manual`] (T28/W14a): TS's manual handler keeps the
//!     tool's actual value (`api.ts` `successfulToolResult`), and this crate's session route
//!     answers a `knowledge` call with the machine document, bounded like every manual value.
//!     The deployment-scoped engine holds the truth either way — the article survives on the base.
//!
//! THE ARGUMENTS. `operation` is ONE object-valued property, so the harness's single-property
//! rule delivers the operation itself; the door prefers a nested `operation` object when the
//! caller hands the wrapper verbatim (a host calling `execute` directly), else reads the flat
//! keys — TS's `:1042-1050` shape. `verb` is optional on the wire: an absent one defaults to
//! `list` here, one step before the engine (`:1052-1062`), every other key riding along.
//! `expects` is the ONE property where the schema is the TIGHTER half (`maxItems: 1`, `:495-514`):
//! one call guards one article. The dispatch has no full schema validator for this row, so the
//! door enforces the ceiling itself (a REJECTED schema sentence — the same class the dispatch's
//! `missing_required` answers with).
//!
//! ERRORS ARE THE ENGINE'S: every engine refusal is a `KnowledgeRejection` whose message already
//! carries its code as the first token (`store/knowledge.rs`), and this door catches NOTHING —
//! relabelling would launder `EKNOWLEDGE_REV`'s carried article, the mistake the TS header
//! (`:44-50`) exists to avoid.

use serde_json::{Value, json};

use crate::ports::ToolExecCtx;
use crate::tools::result::ToolFailure;

/// `KNOWLEDGE_NAME` (knowledge.tool.ts:147) — the one spelling, shared by the dispatch arm.
pub const NAME: &str = "knowledge";

/// The entry's own refusal when the call carries no base (`knowledge.tool.ts:989-994`): a
/// host-configuration statement, not an empty store. TS carries the `EKNOWLEDGE_INPUT` code on
/// the error; this crate's single-string outcome folds it in as the first token, the same splice
/// every engine rejection uses — so the code stays greppable for the model.
pub const NO_SEAM_THROW: &str = "EKNOWLEDGE_INPUT: knowledge requires a knowledge base, and this harness has none (no Harness.knowledge seam).";

/// The door's answer pair: the PROJECTION (the model content) and the FULL engine result (the
/// machine view `toolText`'s `content` half — see the module header for the outcome mapping).
#[derive(Debug)]
pub struct DoorAnswer {
    /// The bounded model prose.
    pub projection: Value,
    /// The untouched engine result.
    pub machine: Value,
}

/// One `knowledge` call: the unwrap, the default-to-`list`, the engine through the seam, and the
/// projection.
///
/// # Errors
///
/// [`ToolFailure::Failed`] with [`NO_SEAM_THROW`] when the call carries no seam, with the
/// `expects` schema sentence when the token array is over its ceiling of one, or with the
/// engine's `code: message` refusal when the call itself is refused.
pub fn run(ctx: &ToolExecCtx, arguments: &Value) -> Result<DoorAnswer, ToolFailure> {
    let Some(runs) = ctx.agent_runs.as_ref() else {
        return Err(ToolFailure::Failed(NO_SEAM_THROW.to_owned()));
    };

    // A no-argument call arrives as null; `{}` is the documented default case (`:61-66`).
    let source = match arguments {
        Value::Object(map) => map.clone(),
        _ => Default::default(),
    };

    // WHICH OBJECT IS THE OPERATION (`:1029-1050`): a nested `operation` object wins when present
    // (the wrapper shape a direct caller hands over; `operation` is a key of NO verb, so
    // preferring it is unambiguous); anything else — including a non-object `operation` — reads
    // the flat keys. A non-object argument is dropped rather than forwarded: the entry's
    // behaviour stays total.
    let fields = match source.get("operation") {
        Some(Value::Object(nested)) => nested.clone(),
        _ => source,
    };

    // `verb` is OPTIONAL on the wire: the published default for an omitted verb is `list`
    // (`:1052-1062`), applied HERE, one step before the engine; every other key rides along.
    let mut normalized = fields;

    if !normalized.get("verb").is_some_and(Value::is_string) {
        normalized.insert("verb".into(), json!("list"));
    }

    // THE ONE DELIBERATELY TIGHTER BOUND (`:481-514`): `expects` carries at most ONE token — the
    // schema's `maxItems: 1`, enforced at the door because this row has no full validator arm.
    if let Some(expects) = normalized.get("expects").and_then(Value::as_array)
        && expects.len() > 1
    {
        return Err(ToolFailure::Rejected(format!(
            "Tool \"{}\" received arguments that do not match its schema: \"operation.expects\" carries {} tokens, over its maximum of 1 — one call guards one article.",
            NAME,
            expects.len()
        )));
    }

    let machine = runs
        .knowledge_with_options(
            &Value::Object(normalized.clone()),
            ctx.run_options
                .as_ref()
                .and_then(|options| options.knowledge_owner.as_deref()),
        )
        .map_err(ToolFailure::Failed)?;
    let verb = normalized
        .get("verb")
        .and_then(Value::as_str)
        .unwrap_or("list");

    Ok(DoorAnswer {
        projection: project_result(verb, &machine),
        machine,
    })
}

/// The MANUAL-execution answer of one `knowledge` call (T28/W14a — `toolText`'s API contract,
/// `api.ts`'s `successfulToolResult`/`boundToolValue`): the FULL engine result — the machine
/// view `toolText`'s `content` half — bounded by the shared cap exactly as the runtime bounds
/// every manual value. The dispatch arm serves the MODEL path (the projection); this is the
/// operator path's read, so the machine value reaches the wire whole instead of the prose.
///
/// # Errors
/// [`ToolFailure::Failed`] with the door's own failure, or with the F-CUTTER's refusal
/// sentence when the document is oversized (an oversized JSON document is REFUSED whole,
/// never sliced — the manual route answers that with its ordinary `ok: false` shape).
pub fn manual(ctx: &ToolExecCtx, arguments: &Value) -> Result<Value, ToolFailure> {
    let machine = run(ctx, arguments)?.machine;
    let text = crate::tools::result::serialize_value(&machine);
    let bounded = crate::tools::result::bound_tool_result(
        &text,
        crate::contract::MODEL_TOOL_RESULT_BUDGET_BYTES,
    );

    if let Some(rejection) = bounded.rejected {
        return Err(ToolFailure::Failed(rejection.message));
    }

    // The bounded text IS the machine document: an exact fit parses back to the value; a cut
    // of a JSON document cannot happen (F-CUTTER refuses it above), so the only parse failure
    // left is a hand-built non-JSON machine — which travels as its own text, TS's
    // `JSON.parse` fallback's shape.
    let value: Value =
        serde_json::from_str(&bounded.content).unwrap_or_else(|_| Value::String(bounded.content));

    Ok(value)
}

// ---------------------------------------------------------------------------
// The projection budget (knowledge.tool.ts:583-679 — the literals restated)
// ---------------------------------------------------------------------------

/// `KNOWLEDGE_PROJECTION_BUDGET_BYTES` (`:599`): `KNOWLEDGE_RESPONSE_BUDGET_BYTES` restated as a
/// literal — the cap the prose is cut to.
const PROJECTION_BUDGET_BYTES: usize = 24 * 1024;

/// `KNOWLEDGE_PROJECTION_NOTE_RESERVE_BYTES` (`:604`): the cut note is priced into EVERY estimate,
/// so adding the real note afterwards cannot push the object back over the cap.
const NOTE_RESERVE_BYTES: usize = 512;

/// `KNOWLEDGE_PROJECTION_NOTE_SAMPLE` (`:607-608`): the representative note the estimate prices.
const NOTE_SAMPLE: &str = "Projection cut for the 24576-byte model budget: 12 of 64 articles not shown (the tail was dropped); narrow the call or ask for the next window.";

/// `KNOWLEDGE_PROJECTION_MIN_ROWS` (`:613`): one row always survives the cut.
const MIN_ROWS: usize = 1;

/// `fitProjectionRows` (`:642-674`): the halving cut — keeps the FIRST `kept` projected rows
/// (the engine's order, so a cut page still reads as a prefix of it) until the projection, priced
/// WITH a note and WITH the verb's other fields, fits the cap. Rows drop from the TAIL and the
/// count is reported.
fn fit_projection_rows(
    rows: &[Value],
    list_key: &str,
    shell: &serde_json::Map<String, Value>,
) -> (Vec<Value>, usize) {
    let estimate = |count: usize| {
        let mut priced = shell.clone();

        priced.insert(
            list_key.into(),
            json!(rows.iter().take(count).collect::<Vec<_>>()),
        );
        priced.insert("note".into(), json!(NOTE_SAMPLE));

        crate::payload::model_payload_bytes(
            &serde_json::to_string(&Value::Object(priced)).expect("a projection serializes"),
        )
    };

    let mut kept = rows.len();

    // Halving converges in log2(rows) steps — at most 6 measurements at the 64-row bound.
    while kept > MIN_ROWS && estimate(kept) > PROJECTION_BUDGET_BYTES - NOTE_RESERVE_BYTES {
        kept = std::cmp::max(MIN_ROWS, kept / 2);
    }

    (rows.iter().take(kept).cloned().collect(), rows.len() - kept)
}

/// `cutNoteOf` (`:678-679`): the cut note itself — it names the remedy.
fn cut_note(omitted: usize, total: usize, list_key: &str, remedy: &str) -> String {
    format!(
        "Projection cut for the {PROJECTION_BUDGET_BYTES}-byte model budget: {omitted} of {total} {list_key} not shown (the tail was dropped); {remedy}"
    )
}

// ---------------------------------------------------------------------------
// Per-verb projections (knowledge.tool.ts:681-953)
// ---------------------------------------------------------------------------

/// The paging fields, projected as the engine answers them (`:626-635`): `hasMore` always,
/// `nextOffset` and `budgetTruncated` only when set.
fn page_info_of(page: &Value) -> Value {
    let mut map = serde_json::Map::new();

    for key in ["offset", "limit", "hasMore"] {
        if let Some(value) = page.get(key) {
            map.insert(key.into(), value.clone());
        }
    }

    for key in ["nextOffset", "budgetTruncated"] {
        if let Some(value) = page.get(key).filter(|value| !value.is_null()) {
            map.insert(key.into(), value.clone());
        }
    }

    Value::Object(map)
}

/// One reference, with the link target but not the prose reason (`:615-624`).
fn ref_targets_of(refs: &Value) -> Option<Value> {
    let entries = refs.as_array()?;

    Some(Value::Array(
        entries
            .iter()
            .map(|entry| {
                let mut map = serde_json::Map::new();

                if let Some(article_id) = entry.get("articleId") {
                    map.insert("articleId".into(), article_id.clone());
                }

                if let Some(paragraph_id) = entry.get("paragraphId") {
                    map.insert("paragraphId".into(), paragraph_id.clone());
                }

                Value::Object(map)
            })
            .collect(),
    ))
}

/// `projectPage` (`:692-726`): one row per article plus the whole-matched-set count.
fn project_page(result: &Value, matched_in: Option<&str>) -> Value {
    let mut shell = serde_json::Map::new();

    if let Some(matched_in) = matched_in {
        shell.insert("matchedIn".into(), json!(matched_in));
    }

    shell.insert(
        "total".into(),
        result.pointer("/counts/total").cloned().unwrap_or(json!(0)),
    );

    if let Some(page) = result.get("page") {
        shell.insert("page".into(), page_info_of(page));
    }

    let articles = result
        .get("articles")
        .and_then(Value::as_array)
        .map(|entries| {
            entries
                .iter()
                .map(|article| {
                    let mut row = serde_json::Map::new();

                    for key in ["id", "title", "tags", "rev", "paragraphCount"] {
                        if let Some(value) = article.get(key) {
                            row.insert(key.into(), value.clone());
                        }
                    }

                    Value::Object(row)
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();

    let (rows, omitted) = fit_projection_rows(&articles, "articles", &shell);
    let total = articles.len();

    let mut out = shell;

    if omitted > 0 {
        out.insert(
            "note".into(),
            json!(cut_note(
                omitted,
                total,
                "articles",
                "narrow the call or ask for the next window (offset)"
            )),
        );
        out.insert("omitted".into(), json!(omitted));
    }

    out.insert("articles".into(), json!(rows));

    Value::Object(out)
}

/// `projectRead` (`:735-821`): the article identity first (id + rev are the write guard), then
/// whatever text the call asked for. The three response modes are distinguished exactly as the
/// engine shapes them.
fn project_read(result: &Value) -> Value {
    let mut identity = serde_json::Map::new();

    for key in ["id", "title", "tags", "rev", "paragraphCount"] {
        if let Some(value) = result.get(key) {
            identity.insert(key.into(), value.clone());
        }
    }

    for key in [
        "truncated",
        "budgetTruncated",
        "totalParagraphs",
        "from",
        "limit",
    ] {
        if let Some(value) = result.get(key).filter(|value| !value.is_null()) {
            identity.insert(key.into(), value.clone());
        }
    }

    if let Some(dangling) = result
        .get("danglingRefs")
        .and_then(Value::as_array)
        .filter(|entries| !entries.is_empty())
    {
        identity.insert("danglingRefs".into(), json!(dangling));
    }

    let identity = Value::Object(identity);
    let identity_map = identity.as_object().expect("an object").clone();

    // An outline answer: ids, revs and sizes only — that IS the point of the mode.
    if let Some(outline) = result.get("outline").and_then(Value::as_array) {
        let rows: Vec<Value> = outline
            .iter()
            .map(|entry| {
                let mut row = serde_json::Map::new();

                for key in ["id", "rev", "chars"] {
                    if let Some(value) = entry.get(key) {
                        row.insert(key.into(), value.clone());
                    }
                }

                if let Some(tags) = entry.get("tags") {
                    row.insert("tags".into(), tags.clone());
                }

                Value::Object(row)
            })
            .collect();

        let (rows, omitted) = fit_projection_rows(&rows, "outline", &identity_map);
        let mut out = identity_map;

        if omitted > 0 {
            out.insert(
                "note".into(),
                json!(cut_note(
                    omitted,
                    rows.len() + omitted,
                    "outline rows",
                    "read paragraphs by id or with from/limit"
                )),
            );
            out.insert("omitted".into(), json!(omitted));
        }

        out.insert("outline".into(), json!(rows));

        return Value::Object(out);
    }

    // A text answer: the paragraph bodies are the payload. `chars` is dropped; `refs` keeps only
    // its targets.
    let paragraphs = result.get("paragraphs").and_then(Value::as_array);
    let paragraphs = paragraphs.cloned().unwrap_or_default();
    let rows: Vec<Value> = paragraphs
        .iter()
        .map(|paragraph| {
            let mut row = serde_json::Map::new();

            for key in ["id", "rev", "text"] {
                if let Some(value) = paragraph.get(key) {
                    row.insert(key.into(), value.clone());
                }
            }

            if let Some(tags) = paragraph.get("tags") {
                row.insert("tags".into(), tags.clone());
            }

            if let Some(refs) = ref_targets_of(paragraph) {
                row.insert("refs".into(), refs);
            }

            Value::Object(row)
        })
        .collect();

    let (rows, omitted) = fit_projection_rows(&rows, "paragraphs", &identity_map);
    let mut out = identity_map;

    if omitted > 0 {
        out.insert(
            "note".into(),
            json!(cut_note(
                omitted,
                rows.len() + omitted,
                "paragraphs",
                "ask for the next window (from/limit) or the paragraph ids you still need"
            )),
        );
        out.insert("omitted".into(), json!(omitted));
    }

    // `paragraphs` is absent when the ENGINE's answer had none (an outline-only shape carries no
    // paragraphs key; `:819`).
    if result.get("paragraphs").is_some() {
        out.insert("paragraphs".into(), json!(rows));
    }

    Value::Object(out)
}

/// `projectWrite` (`:830-864`): the committed identity plus the id lists. The article BODIES are
/// not in the projection at all.
fn project_write(
    article: &Value,
    changes: &serde_json::Map<String, Value>,
    created_ids: Option<&[Value]>,
) -> Value {
    let mut shell = serde_json::Map::new();

    for key in ["id", "title", "tags", "rev"] {
        if let Some(value) = article.get(key) {
            shell.insert(key.into(), value.clone());
        }
    }

    let paragraph_count = article
        .get("content")
        .and_then(Value::as_array)
        .map_or(0, Vec::len);
    shell.insert("paragraphCount".into(), json!(paragraph_count));

    for (key, value) in changes {
        shell.insert(key.clone(), value.clone());
    }

    let Some(created_ids) = created_ids else {
        return Value::Object(shell);
    };

    // The change lists are id lists (at most 64 uuids each), so the fit exists to prove it.
    let (rows, omitted) = fit_projection_rows(created_ids, "createdIds", &shell);
    let mut out = shell;

    if omitted > 0 {
        out.insert(
            "note".into(),
            json!(cut_note(
                omitted,
                created_ids.len(),
                "createdIds",
                "read the article for the rest"
            )),
        );
        out.insert("omitted".into(), json!(omitted));
        out.insert("createdCount".into(), json!(created_ids.len()));
    }

    out.insert("createdIds".into(), json!(rows));

    Value::Object(out)
}

/// `projectModify` (`:870-885`): ONE KEY PER KIND of change, forwarded rather than flattened.
fn project_modify(result: &Value) -> Value {
    let mut changes = serde_json::Map::new();

    for key in [
        "articleFields",
        "changedIds",
        "noopIds",
        "movedIds",
        "removedIds",
    ] {
        if let Some(value) = result.get(key) {
            changes.insert(key.into(), value.clone());
        }
    }

    changes.insert(
        "noop".into(),
        result.get("noop").cloned().unwrap_or(json!(false)),
    );

    if let Some(dangling) = result
        .get("danglingRefs")
        .and_then(Value::as_array)
        .filter(|entries| !entries.is_empty())
    {
        changes.insert("danglingRefs".into(), json!(dangling));
    }

    let article = result.get("article").cloned().unwrap_or_default();
    let created = result.get("createdIds").and_then(Value::as_array).cloned();

    project_write(&article, &changes, created.as_deref())
}

/// `projectRemove` (`:896-925`): the deleted article as a summary, plus the store's WHOLE standing
/// set of unresolvable reference targets — a survey, not a diff.
fn project_remove(result: &Value) -> Value {
    let removed = result.get("removed").cloned().unwrap_or_default();
    let dangling = result
        .get("danglingRefs")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();

    let mut shell = serde_json::Map::new();
    let mut removed_row = serde_json::Map::new();

    for key in ["id", "title", "tags", "rev", "paragraphCount"] {
        if let Some(value) = removed.get(key) {
            removed_row.insert(key.into(), value.clone());
        }
    }

    shell.insert("removed".into(), Value::Object(removed_row));
    shell.insert("danglingCount".into(), json!(dangling.len()));

    let (rows, omitted) = fit_projection_rows(&dangling, "danglingRefs", &shell);
    let mut out = shell;

    if omitted > 0 {
        out.insert(
            "note".into(),
            json!(cut_note(
                omitted,
                dangling.len(),
                "danglingRefs",
                "the full list is in the machine result"
            )),
        );
        out.insert("omitted".into(), json!(omitted));
    }

    if !dangling.is_empty() {
        out.insert("danglingRefs".into(), json!(rows));
    }

    Value::Object(out)
}

/// `projectResult` (`:931-953`): engine result -> the prose the transcript carries.
fn project_result(verb: &str, result: &Value) -> Value {
    match verb {
        "list" => project_page(result, None),
        "search" => project_page(result, result.get("matchedIn").and_then(Value::as_str)),
        "read" => project_read(result),
        "create" => {
            let article = result.get("article").cloned().unwrap_or_default();
            let created = result.get("createdIds").and_then(Value::as_array).cloned();

            project_write(&article, &serde_json::Map::new(), created.as_deref())
        }
        "modify" => project_modify(result),
        // The remove default (`:950-952`).
        _ => project_remove(result),
    }
}
