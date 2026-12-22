//! The two EXECUTABLE registry-inspection entries: `toolList` and `toolManage`.
//!
//! TypeScript origin (2026-12-01 tree, `packages/underload/harness/src/engine/tools/runtime/`):
//!
//! | entry            | TS file                | what this module owns                                  |
//! |------------------|------------------------|--------------------------------------------------------|
//! | `toolList`       | `toolList.tool.ts`     | the paged inventory: `name` / `name+description` only   |
//! | `toolManage`     | `toolManage.tool.ts`   | `list`/`details`/`source`/`path` over the same registry |
//!
//! and the shared bound both lean on is [`super::inspect`] (`core/tool-inspect.ts`).
//!
//! WHAT THIS BUILD CAN AND CANNOT DO (stated where the code makes the decision)
//! ---------------------------------------------------------------------------
//! * `toolList`, and `toolManage`'s four READ operations, execute here. They answer from the
//!   static catalogue this crate ships plus the session's created-tool ledger
//!   ([`crate::ports::ToolLedger`]), which is the live registry this build's session posture
//!   exposes.
//! * `toolManage`'s MUTATIONS (`create`/`update`/`reload`) do not: a mutation compiles a
//!   TypeScript module and publishes it through the same kernel as `toolCreate`/`toolRegistry`,
//!   and this crate has no runtime compiler (`src/lib.rs` "STILL TO PORT"). Each one answers with
//!   a scoped capability refusal and mutates nothing - it never pretends a dynamic tool is
//!   callable.
//! * `toolManage path` reports the configured folder list and any KNOWN source path. There are no
//!   configured `toolFolders` in this build, so it answers `{folders: []}` (or the named tool's
//!   real `sourcePath`), never an invented path; resolving a caller-supplied `path` needs the
//!   Node source compiler and is refused.
//! * A catalogue row was registered from a PREPARED DEFINITION, so it never captured module text.
//!   `toolManage source` says exactly that instead of fabricating bytes; only a session-created
//!   tool whose ledger entry carries `moduleText`/`source` can be windowed.
//! * THE INVENTORY IS THE LIVE REGISTRY, NOT THE STATIC MANIFEST (T15-F3). A catalogue row whose
//!   capability is missing (`MISSING_CAPABILITY`) is never registered here, so `toolList` omits it
//!   and `details`/`source` answer the toolbox's "not registered" sentence. An environment row whose
//!   provider is unconfigured (`search` keyless, `fetch` switched off) stays as a DELIBERATE listing:
//!   its details row carries the explicit `availability` block and `enabled: false`.
//! * THE DECLARED SCHEMA IS ENFORCED (T15-F4). `tools/validate.rs` rejects a supplied value outside
//!   the entry's schema before any body runs; the direct-caller clamps in [`inspect`] are therefore
//!   reached only for OMITTED fields (or by an internal caller that already validated).
//!
//! PAGE CURRENCY AND THE TWO BUDGETS
//! ---------------------------------
//! Both page producers reserve 24 KiB (`TOOL_LIST_PAGE_BUDGET_BYTES`, 8 KiB under the 32,768-byte
//! delivery cap) and measure in `modelPayloadBytes`, the escaped currency the delivery rule gates
//! on. `details`/`source` rows and field windows are single answers, so their bound is the delivery
//! cap itself ([`super::inspect::INSPECTION_DELIVERY_BUDGET_BYTES`]).
//!
//! `nextOffset` is the index AFTER the last row actually carried - never `offset + limit`, the
//! mistake that skips every row a budget cut withheld. A page cut only by `limit` carries no
//! `budgetTruncated`; a cut by the byte cap does, and so does a compacted lone row.

use serde_json::{Map, Value, json};

use crate::contract::{MODEL_TOOL_RESULT_BUDGET_BYTES, ToolVisibility};
use crate::ports::{LedgerTool, ToolPolicy};
use crate::tools::catalogue::{self, Entry};
use crate::tools::result::{self, ToolFailure};
use crate::tools::{Options, Registration, availability_of, inspect, registration_of, validate};

/// `toolList`'s default page size (`toolList.tool.ts:56`).
pub const TOOL_LIST_DEFAULT_LIMIT: usize = 10;
/// `toolList`'s page ceiling (`toolList.tool.ts:57`).
pub const TOOL_LIST_MAX_LIMIT: usize = 100;
/// The producer budget every `toolList` page must stay under (`toolList.tool.ts:58`).
pub const TOOL_LIST_PAGE_BUDGET_BYTES: usize = 24 * 1024;

/// `toolManage list`'s default page size (`toolManage.tool.ts:85`). Five, not ten: a details row
/// carries the tool's whole `parameters` schema, so the schedule is a budget decision.
pub const TOOL_MANAGE_LIST_DEFAULT_LIMIT: usize = 5;
/// `toolManage list`'s page ceiling (`toolManage.tool.ts:86`).
pub const TOOL_MANAGE_LIST_MAX_LIMIT: usize = 100;
/// The producer budget every `toolManage list` page must stay under (`toolManage.tool.ts:87`).
pub const TOOL_MANAGE_LIST_PAGE_BUDGET_BYTES: usize = 24 * 1024;

/// Whether an entry reads the session's created-tool ledger at all.
///
/// The store uses this to decide whether a `ToolExecCtx` needs a ledger SNAPSHOT: the snapshot clones
/// every created tool (up to `MAX_CREATED_TOOLS` module bodies), and a `read`/`shell` call has no use
/// for it. The knowledge lives here, beside the two entries that do.
#[must_use]
pub fn reads_ledger(name: &str) -> bool {
    matches!(name, "toolList" | "toolManage")
}

/// One live registry row: a catalogue entry or a tool this session created.
///
/// Created names are disjoint from the catalogue in practice (`Store::create_session_tool` refuses
/// a name the catalogue already owns), but a hand-edited durable document can carry one. The
/// ledger WINS in that case - the installed registration is the created one - so the inventory
/// removes the shadowed catalogue row rather than listing one name twice
/// (`session_tool_rows`, `src/store/tools.rs`, applies the same rule).
enum Live<'a> {
    Catalogue(&'static Entry),
    Created(&'a LedgerTool),
}

impl Live<'_> {
    /// The row's wire name. Used by the inventory tests and by no production path (the projection
    /// reads the concrete variant), so it is compiled only for tests.
    #[cfg(test)]
    fn name(&self) -> &str {
        match self {
            Self::Catalogue(entry) => entry.name,
            Self::Created(tool) => &tool.name,
        }
    }
}

/// Every LIVE row, in registration order: the catalogue rows this deployment actually registers
/// (which is this crate's registration order) first, then the session's created tools in creation
/// order.
///
/// A catalogue row whose capability is missing is NOT in the live registry underload's `listTools`
/// would walk, so the inventory omits it (T15-F3). An unconfigured environment row stays: it is a
/// deliberate listing (the Tools pane explains why), and its details row states the availability
/// state with `enabled: false`.
fn inventory<'a>(ledger: &'a [LedgerTool], options: &Options) -> Vec<Live<'a>> {
    let mut rows: Vec<Live<'a>> = Vec::with_capacity(catalogue::ENTRIES.len() + ledger.len());

    for entry in &catalogue::ENTRIES {
        if registration_of(options, entry) == Registration::Absent {
            continue;
        }

        if ledger.iter().any(|tool| tool.name == entry.name) {
            continue;
        }

        rows.push(Live::Catalogue(entry));
    }

    for tool in ledger {
        rows.push(Live::Created(tool));
    }

    rows
}

/// Whether a catalogue row is usable right now, the reference's `toolDetailsFor` rule
/// (`harness.ts:3540-3550`): the row must be a LIVE registration, the conversation has not switched
/// it off, AND it is either core-visibility (always in context) or holds a place in the session's
/// enabled set.
///
/// THE FIRST CLAUSE IS THE T15-F3 FIX. The old rule read only the visibility and the policy, so
/// `delegate` (catalogued-only, no delegation runtime here) and `search` (core-visibility, but no
/// provider configured) both answered `enabled: true` while dispatch could only refuse them. A
/// deployment that did not register the name cannot call it enabled.
fn catalogue_enabled(entry: &Entry, policy: &ToolPolicy, options: &Options) -> bool {
    registration_of(options, entry) == Registration::Live
        && !policy.withheld.iter().any(|name| name == entry.name)
        && (entry.visibility == ToolVisibility::Core
            || policy.enabled.iter().any(|name| name == entry.name))
}

/// `toolDetailsFor` (`harness.ts:3519-3572`) for a catalogue row: the six unconditional fields plus
/// the argument schema. A catalogue row has no captured source revision, so `hasSource` is `false`
/// and `revision`/`format`/`checks` are ABSENT rather than invented.
fn catalogue_details(entry: &Entry, policy: &ToolPolicy, options: &Options) -> Map<String, Value> {
    let registration = registration_of(options, entry);

    let mut row = Map::new();
    row.insert("name".to_owned(), json!(entry.name));
    // The CANONICAL catalogue text: the management read is the operator's mirror, not the
    // model-facing declaration (the host caveat is appended only by `declarations`/`toolRequest`).
    row.insert("description".to_owned(), json!(entry.description));
    row.insert("tags".to_owned(), json!(entry.tags));
    row.insert("visibility".to_owned(), json!(entry.visibility));
    row.insert(
        "enabled".to_owned(),
        json!(catalogue_enabled(entry, policy, options)),
    );
    row.insert("hasSource".to_owned(), json!(false));

    if let Ok(parameters) = serde_json::from_str::<Value>(entry.parameters_json) {
        row.insert("parameters".to_owned(), parameters);
    }

    // An UNCONFIGURED row is kept intentionally, and says why: the state and hint the catalogue
    // summary already carries travel here too, so `enabled: false` is not an unexplained denial
    // (T15-F3). A live row keeps the canonical details shape, with no extra keys.
    if registration == Registration::Unconfigured
        && let Some(availability) = availability_of(options, entry)
    {
        row.insert(
            "availability".to_owned(),
            serde_json::to_value(availability).unwrap_or(Value::Null),
        );
    }

    row
}

/// The canonical format label of a captured revision (`toolSourceForManage`'s `format`): a module
/// text revision is `module`, the legacy async-body form is `function-body`.
fn ledger_format(tool: &LedgerTool) -> &'static str {
    if tool.module_text.is_some() {
        "module"
    } else {
        "function-body"
    }
}

/// Whether a ledger row carries an editable source revision at all.
fn ledger_has_source(tool: &LedgerTool) -> bool {
    tool.module_text.is_some() || tool.source.is_some()
}

/// `toolDetailsFor` for a session-created tool. `revision`/`format`/`checks` ride only when a
/// source revision was captured; `checks` is always empty here because this build never compiled
/// the body (a claim of checks would invent results the crate never ran).
fn created_details(tool: &LedgerTool) -> Map<String, Value> {
    let has_source = ledger_has_source(tool);

    let mut row = Map::new();
    row.insert("name".to_owned(), json!(tool.name));
    row.insert("description".to_owned(), json!(tool.description));
    row.insert("tags".to_owned(), json!(tool.tags));
    row.insert("visibility".to_owned(), json!(tool.visibility));
    row.insert("enabled".to_owned(), json!(tool.enabled));
    row.insert("hasSource".to_owned(), json!(has_source));

    if let Some(parameters) = tool.parameters.clone() {
        row.insert("parameters".to_owned(), parameters);
    }

    if let Some(source_path) = tool.source_path.as_ref() {
        row.insert("sourcePath".to_owned(), json!(source_path));
    }

    if has_source {
        row.insert("revision".to_owned(), json!(tool.source_revision));
        row.insert("format".to_owned(), json!(ledger_format(tool)));
        row.insert("checks".to_owned(), json!([]));
    }

    row
}

/// `toolSourceForManage` (`harness.ts:3574-3597`) for a session-created tool.
///
/// `dependencies` is always present (an empty list is a real answer: "this module captured no local
/// helpers"), and the two source forms are mutually exclusive by construction
/// (`Store::create_session_tool` records whichever the request carried).
fn created_source(tool: &LedgerTool) -> Map<String, Value> {
    let mut row = Map::new();
    row.insert("name".to_owned(), json!(tool.name));

    if let Some(source_path) = tool.source_path.as_ref() {
        row.insert("sourcePath".to_owned(), json!(source_path));
    }

    if let Some(module_text) = tool.module_text.as_ref() {
        row.insert("moduleText".to_owned(), json!(module_text));
    }

    if let Some(source) = tool.source.as_ref() {
        row.insert("source".to_owned(), json!(source));
    }

    row.insert("dependencies".to_owned(), json!(tool.dependencies));
    row.insert("format".to_owned(), json!(ledger_format(tool)));
    row.insert("revision".to_owned(), json!(tool.source_revision));
    // No compiled revision exists, so the honest check list is EMPTY rather than absent: the
    // reference always carries the key, and an empty list is its "nothing was checked" answer.
    row.insert("checks".to_owned(), json!([]));

    row
}

/// Builds the `{tools, page}` document from the CURRENT row set, so the envelope can never
/// disagree with the array it ships (`toolList.tool.ts:231-240`).
///
/// `hasMore` counts against the FULL registry; `nextOffset` is the index after the last row
/// actually carried; `budgetTruncated` appears only when the byte cap - not `limit` - ended the
/// page.
fn page_document(
    rows: &[Value],
    offset: usize,
    limit: usize,
    total: usize,
    budget_truncated: bool,
) -> Value {
    let consumed = offset + rows.len();
    let has_more = consumed < total;

    let mut page = Map::new();
    page.insert("offset".to_owned(), json!(offset));
    page.insert("limit".to_owned(), json!(limit));
    page.insert("hasMore".to_owned(), json!(has_more));

    if has_more {
        page.insert("nextOffset".to_owned(), json!(consumed));
    }

    if budget_truncated {
        page.insert("budgetTruncated".to_owned(), json!(true));
    }

    let mut document = Map::new();
    document.insert("tools".to_owned(), Value::Array(rows.to_vec()));
    document.insert("page".to_owned(), Value::Object(page));

    Value::Object(document)
}

/// The shared page producer: drop WHOLE trailing rows until the document fits `budget`, then - if a
/// single row still does not fit - COMPACT that row instead of dropping it (`toolList.tool.ts:218-288`,
/// `toolManage.tool.ts:431-489`).
///
/// Why rows and never a mid-document cut: the delivery rule refuses a JSON document it cannot fit,
/// so a page that crossed the cap would be discarded outright and the model would get a refusal
/// with no cursor. Why the lone row is compacted rather than dropped: dropping it would either lose
/// the row silently (a `nextOffset` that advances past it is only honest if the row can be fetched
/// later) or stall the walk. `withhold_fields` keeps the name, so `nextOffset` advances past a row
/// that is still reachable by its `fieldsWithheld` markers.
fn paged(
    mut rows: Vec<Value>,
    offset: usize,
    limit: usize,
    total: usize,
    budget: usize,
    operation: &str,
) -> Value {
    let mut budget_truncated = false;
    let mut document = page_document(&rows, offset, limit, total, budget_truncated);

    while rows.len() > 1 && inspect::payload_bytes(&document) > budget {
        rows.pop();
        budget_truncated = true;
        document = page_document(&rows, offset, limit, total, budget_truncated);
    }

    if !rows.is_empty() && inspect::payload_bytes(&document) > budget {
        budget_truncated = true;

        let first = rows.remove(0);
        let first = match first {
            Value::Object(map) => map,
            // A row is always an object here; a non-object would be a build bug, and re-inserting
            // it unchanged keeps the answer honest rather than panicking.
            other => {
                rows.insert(0, other);

                return page_document(&rows, offset, limit, total, budget_truncated);
            }
        };

        let name = first
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        let mut first = first;

        inspect::withhold_fields(&mut first, operation, &name, |candidate| {
            let mut candidate_rows: Vec<Value> = Vec::with_capacity(rows.len() + 1);
            candidate_rows.push(Value::Object(candidate.clone()));
            candidate_rows.extend(rows.iter().cloned());

            inspect::payload_bytes(&page_document(&candidate_rows, offset, limit, total, true))
                <= budget
        });

        rows.insert(0, Value::Object(first));
        document = page_document(&rows, offset, limit, total, budget_truncated);
    }

    document
}

/// Bounds ONE `details`/`source` answer: a row inside the delivery budget is returned BYTE FOR BYTE
/// (no marker, no extra key), and an oversized row has its largest fields withheld and NAMED
/// (`toolManage.tool.ts:299-312`).
fn bounded_answer(mut row: Map<String, Value>, operation: &str, name: &str) -> Value {
    if inspect::payload_bytes(&Value::Object(row.clone())) <= MODEL_TOOL_RESULT_BUDGET_BYTES {
        return Value::Object(row);
    }

    inspect::withhold_fields(&mut row, operation, name, |candidate| {
        inspect::payload_bytes(&Value::Object(candidate.clone())) <= MODEL_TOOL_RESULT_BUDGET_BYTES
    });

    Value::Object(row)
}

/// One window request's answer (`toolManage.tool.ts:288-361` `inspectResultFor`).
///
/// The window arguments are honoured for `details`/`source` ONLY (checked in [`tool_manage`]
/// before the operation switch), and the field set is the ROW's own keys - never a second enum that
/// could drift from it. A field the row does not carry is refused with the names it does carry, so
/// an unavailable field (e.g. `moduleText` on a prepared definition, or `parameters` on a tool with
/// no schema) is a clean, actionable error rather than an empty window.
fn inspection_answer(
    operation: &str,
    arguments: &Value,
    mut row: Map<String, Value>,
) -> Result<Value, ToolFailure> {
    let has_window_argument = ["field", "startByte", "maxBytes"]
        .iter()
        .any(|key| arguments.get(*key).is_some());

    if !has_window_argument {
        let name = row
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();

        return Ok(bounded_answer(row, operation, &name));
    }

    // `startByte`/`maxBytes` without `field` is a caller mistake, not an inert key: there is no
    // implicit field for a window to start in.
    let Some(requested_field) = arguments.get("field") else {
        return Err(ToolFailure::Failed(
            "toolManage `startByte`/`maxBytes` window one field and require `field` (details/source only)."
                .to_owned(),
        ));
    };

    let field = match requested_field {
        Value::String(field) if !field.is_empty() => field.clone(),
        _ => {
            return Err(ToolFailure::Failed(
                "toolManage `field` must be a non-empty string naming one field of the details/source answer."
                    .to_owned(),
            ));
        }
    };

    if !row.contains_key(&field) {
        let available: Vec<&str> = row.keys().map(String::as_str).collect();

        return Err(ToolFailure::Failed(format!(
            "toolManage {operation} has no field \"{field}\". Available fields: {}.",
            available.join(", ")
        )));
    }

    // Cursor clamping mirrors `offset`/`limit`: the model path is schema-gated in TS and the
    // direct-caller path gets the nearest legal window. An offset PAST the end is deliberately NOT
    // clamped - `inspect::window` refuses it with `totalBytes`, because an empty window would read
    // as an empty field.
    let start = inspect::page_cursor(arguments.get("startByte"), 0, 0, usize::MAX);
    let max_bytes = inspect::page_cursor(
        arguments.get("maxBytes"),
        inspect::INSPECTION_WINDOW_DEFAULT_BYTES,
        1,
        inspect::INSPECTION_WINDOW_MAX_BYTES,
    );
    let name = row
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let value = row.remove(&field).unwrap_or(Value::Null);

    inspect::window(&name, &field, &value, start, max_bytes).map_err(ToolFailure::Failed)
}

/// The toolbox's unknown-name sentence, shared by `details` and `source` so a name absent from the
/// live registry reads the same way in both operations.
fn not_registered(name: &str) -> String {
    format!(
        "Tool \"{name}\" is not registered in this harness. Use operation \"list\" for the inventory."
    )
}

/// Resolves one live row's details. The ledger wins over the catalogue for a shadowed name, which
/// is the same precedence [`inventory`] applies.
fn details_row(
    name: &str,
    policy: &ToolPolicy,
    ledger: &[LedgerTool],
    options: &Options,
) -> Result<Map<String, Value>, ToolFailure> {
    if let Some(tool) = ledger.iter().find(|tool| tool.name == name) {
        return Ok(created_details(tool));
    }

    // A catalogue row this build never registers is NOT a live row: underload's `toolDetailsFor`
    // looks the name up in the registry, so `delegate`/`threadRead` answer the unknown-name
    // sentence here rather than a row claiming `enabled: false` for a name that is not there
    // (T15-F3). An UNCONFIGURED row is present and reaches `catalogue_details` with its
    // availability state.
    if let Some(entry) = catalogue::find(name)
        && registration_of(options, entry) != Registration::Absent
    {
        return Ok(catalogue_details(entry, policy, options));
    }

    Err(ToolFailure::Failed(not_registered(name)))
}

/// Resolves one live row's captured source revision.
///
/// A catalogue row was registered from a PREPARED DEFINITION: the crate never captured its module
/// text, so the answer is the reference's own sentence (`harness.ts:3578-3582`) rather than
/// fabricated bytes. Only a ledger entry that carries `moduleText`/`source` can be windowed.
fn source_row(
    name: &str,
    ledger: &[LedgerTool],
    options: &Options,
) -> Result<Map<String, Value>, ToolFailure> {
    if let Some(tool) = ledger.iter().find(|tool| tool.name == name) {
        if ledger_has_source(tool) {
            return Ok(created_source(tool));
        }

        return Err(ToolFailure::Failed(format!(
            "Tool \"{name}\" has no editable source revision. It was registered from a prepared definition; configure a source entry or create/update one first."
        )));
    }

    // A registered catalogue row was built from a prepared definition, so it has no captured
    // bytes. A catalogue row this build never REGISTERS is not a live tool at all and takes the
    // unknown-name sentence instead (T15-F3).
    if catalogue::find(name)
        .is_some_and(|entry| registration_of(options, entry) != Registration::Absent)
    {
        return Err(ToolFailure::Failed(format!(
            "Tool \"{name}\" has no editable source revision. It was registered from a prepared definition; configure a source entry or create/update one first."
        )));
    }

    // A name this harness does not hold gets the toolbox's unknown-name sentence rather than a
    // claim that it exists without source. The reference answers the generic source sentence here
    // (it has one record map and no separate existence check); this build knows the difference and
    // states it, which is the more useful error and never a claim of bytes.
    Err(ToolFailure::Failed(not_registered(name)))
}

/// `toolList` (`toolList.tool.ts:190-291`): the live registry, paged, as `name` (+ `description`)
/// rows only. Listing never implies the grant - `toolRequest` is what makes a searchable tool
/// callable - and a row is exactly `{name}` or `{name, description}`, never tags, schema or source.
///
/// # Errors
///
/// A page producer never fails; the signature keeps the dispatch table uniform.
pub fn tool_list(
    arguments: &Value,
    ledger: &[LedgerTool],
    options: &Options,
) -> Result<Value, ToolFailure> {
    // THE DECLARED SCHEMA IS ENFORCED, NOT CLAMPED (T15-F4). A supplied `offset: -1`,
    // `limit: 2.5`, `fields: "names"` or an undeclared key is a caller error, exactly as
    // underload's schema gate rejects it. Defaults below therefore apply only to OMITTED fields.
    validate::against_entry(
        catalogue::find("toolList")
            .ok_or_else(|| ToolFailure::Failed(not_registered("toolList")))?,
        arguments,
    )
    .map_err(ToolFailure::Rejected)?;

    let live = inventory(ledger, options);
    let total = live.len();
    let wants_description = result::optional_text(arguments, "fields").as_deref() != Some("name");
    let limit = inspect::page_cursor(
        arguments.get("limit"),
        TOOL_LIST_DEFAULT_LIMIT,
        1,
        TOOL_LIST_MAX_LIMIT,
    );
    // `offset` may legitimately point past the end (a caller paging to exhaustion asks for one page
    // too many); the answer is an empty page, `hasMore: false`, and no `nextOffset`, so the walk
    // terminates instead of looping.
    let offset = inspect::page_cursor(arguments.get("offset"), 0, 0, total);

    let rows: Vec<Value> = live
        .iter()
        .skip(offset)
        .take(limit)
        .map(|row| match row {
            Live::Catalogue(entry) if wants_description => {
                json!({ "name": entry.name, "description": entry.description })
            }
            Live::Catalogue(entry) => json!({ "name": entry.name }),
            Live::Created(tool) if wants_description => {
                json!({ "name": tool.name, "description": tool.description })
            }
            Live::Created(tool) => json!({ "name": tool.name }),
        })
        .collect();

    // A compacted row's marker points at the toolManage call that windows the omitted description,
    // which is the `details` operation (the reference passes the same target, `toolList.tool.ts:283-285`).
    Ok(paged(
        rows,
        offset,
        limit,
        total,
        TOOL_LIST_PAGE_BUDGET_BYTES,
        "details",
    ))
}

/// One `toolManage list` row: the FULL details row, so paging never silently projects it
/// (`toolManage.tool.ts:499-508`: a page row equals the `details` answer key for key).
fn details_rows(policy: &ToolPolicy, ledger: &[LedgerTool], options: &Options) -> Vec<Value> {
    inventory(ledger, options)
        .iter()
        .map(|row| match row {
            Live::Catalogue(entry) => Value::Object(catalogue_details(entry, policy, options)),
            Live::Created(tool) => Value::Object(created_details(tool)),
        })
        .collect()
}

/// `toolManage` (`toolManage.tool.ts:363-492`): inspect a live registration.
///
/// Executable operations: `list`, `details`, `source`, `path`. Refused without mutating anything:
/// `create`, `update`, `reload` (no runtime compiler), and any operation outside the schema's
/// enum.
///
/// # Errors
///
/// Every refusal is a `Failed` outcome carrying the reference's sentence (or this build's scoped
/// capability sentence), never a fabricated answer.
pub fn tool_manage(
    arguments: &Value,
    policy: &ToolPolicy,
    ledger: &[LedgerTool],
    options: &Options,
) -> Result<Value, ToolFailure> {
    // The same strict schema gate as `toolList` (T15-F4): the operation enum, every supplied
    // integer's range, the `fields`/`persist`/`visibility` enums and `additionalProperties: false`.
    // Nothing here clamps an invalid supplied value; a refusal happens before any state is touched.
    validate::against_entry(
        catalogue::find("toolManage")
            .ok_or_else(|| ToolFailure::Failed(not_registered("toolManage")))?,
        arguments,
    )
    .map_err(ToolFailure::Rejected)?;

    let Some(operation) = arguments.get("operation").and_then(Value::as_str) else {
        return Err(ToolFailure::Failed(
            "toolManage requires a string `operation`. Use list, details, source, path, create, update, or reload."
                .to_owned(),
        ));
    };

    // The window arguments belong to details/source and are REFUSED elsewhere. `offset`/`limit`
    // keep their documented "ignored outside list" behaviour, but an ignored `field` would read as
    // "project this row to one field", which is a different call than the one this tool would make.
    let windowing = ["field", "startByte", "maxBytes"]
        .iter()
        .any(|key| arguments.get(*key).is_some());

    if operation != "details" && operation != "source" && windowing {
        return Err(ToolFailure::Failed(
            "toolManage `field`/`startByte`/`maxBytes` apply to operation \"details\" or \"source\" only; use `offset`/`limit` for a \"list\" page."
                .to_owned(),
        ));
    }

    match operation {
        "list" => {
            let rows = details_rows(policy, ledger, options);
            let total = rows.len();
            let limit = inspect::page_cursor(
                arguments.get("limit"),
                TOOL_MANAGE_LIST_DEFAULT_LIMIT,
                1,
                TOOL_MANAGE_LIST_MAX_LIMIT,
            );
            let offset = inspect::page_cursor(arguments.get("offset"), 0, 0, total);
            let page: Vec<Value> = rows.into_iter().skip(offset).take(limit).collect();

            Ok(paged(
                page,
                offset,
                limit,
                total,
                TOOL_MANAGE_LIST_PAGE_BUDGET_BYTES,
                "details",
            ))
        }
        "details" => {
            let Some(name) = arguments
                .get("name")
                .and_then(Value::as_str)
                .filter(|name| !name.is_empty())
            else {
                return Err(ToolFailure::Failed(
                    "toolManage details requires `name`.".to_owned(),
                ));
            };

            inspection_answer(
                "details",
                arguments,
                details_row(name, policy, ledger, options)?,
            )
        }
        "source" => {
            let Some(name) = arguments
                .get("name")
                .and_then(Value::as_str)
                .filter(|name| !name.is_empty())
            else {
                return Err(ToolFailure::Failed(
                    "toolManage source requires `name`.".to_owned(),
                ));
            };

            inspection_answer("source", arguments, source_row(name, ledger, options)?)
        }
        "path" => path_answer(arguments, ledger),
        // THE THREE MUTATIONS. A mutation compiles a TypeScript module and publishes it through the
        // same kernel as toolCreate/toolRegistry; this build has no runtime compiler, so each one
        // refuses BEFORE touching any state. The sentence names the capability, says nothing
        // changed, and lists the operations that DO work - the model can act on it.
        "create" | "update" => Err(ToolFailure::Failed(format!(
            "toolManage {operation} compiles and publishes a tool module, so this server cannot run it: it does not support compiling and registering a tool from editable source (the runtime compiler). Nothing was created and no registration changed; list, details, source and path still answer for the tools this build has."
        ))),
        "reload" => Err(ToolFailure::Failed(
            "toolManage reload recompiles an installed source revision, so this server cannot run it: it does not support compiling and registering a tool from editable source (the runtime compiler). Nothing was reloaded and the installed declaration is unchanged; this build registers created tools as declarations and cannot compile a body.".to_owned(),
        )),
        other => Err(ToolFailure::Failed(format!(
            "toolManage operation \"{other}\" is not supported. Use list, details, source, path, create, update, or reload."
        ))),
    }
}

/// `toolManage path` (`harness.ts:3916-3970`): inspect the configured write fence without mutating
/// anything.
///
/// This build has NO configured `toolFolders`, so a pathless call answers `{folders: []}` - the
/// honest empty list, never an invented folder - plus the named tool's real `sourcePath` when the
/// ledger holds one. `createPath` is absent for the same reason: a pathless create has no last
/// configured entry to target here.
fn path_answer(arguments: &Value, ledger: &[LedgerTool]) -> Result<Value, ToolFailure> {
    // Resolving a caller-supplied path is the Node source compiler's job
    // (`harness.ts:3919-3925`). Refused with the reference's first sentence plus what this build
    // can answer instead.
    if arguments
        .get("path")
        .and_then(Value::as_str)
        .is_some_and(|path| !path.is_empty())
    {
        return Err(ToolFailure::Failed(
            "toolManage path resolution requires the Node source compiler, which this Rust build does not embed. Nothing was resolved or written; call `path` without `path` to read the (empty) configured folder list and any known source path.".to_owned(),
        ));
    }

    let mut answer = Map::new();
    answer.insert("folders".to_owned(), json!([]));

    let Some(name) = arguments
        .get("name")
        .and_then(Value::as_str)
        .filter(|name| !name.is_empty())
    else {
        return Ok(Value::Object(answer));
    };

    answer.insert("name".to_owned(), json!(name));

    if let Some(tool) = ledger.iter().find(|tool| tool.name == name)
        && let Some(source_path) = tool.source_path.as_ref()
    {
        answer.insert("sourcePath".to_owned(), json!(source_path));
    }

    Ok(Value::Object(answer))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contract::ToolSourceDependency;

    /// A ledger row with only the fields each test needs; `CreatedTool` carries more bookkeeping
    /// (timestamps, provenance) that no read operation here reports.
    fn ledger_tool(name: &str, description: &str) -> LedgerTool {
        LedgerTool {
            name: name.to_owned(),
            description: description.to_owned(),
            tags: vec!["fixture".to_owned()],
            visibility: ToolVisibility::Searchable,
            enabled: true,
            source_revision: format!("rev-1-{name}"),
            ..LedgerTool::default()
        }
    }

    fn policy(enabled: &[&str]) -> ToolPolicy {
        ToolPolicy {
            enabled: enabled.iter().map(|name| (*name).to_owned()).collect(),
            ..ToolPolicy::default()
        }
    }

    /// The test deployment: keyless search and `fetch` enabled, exactly like `tests/tools.rs`.
    fn options() -> Options {
        Options {
            web_keys: crate::tools::web::WebKeys::default(),
            fetch_enabled: true,
            downloads_root: None,
            tool_settings: crate::tools::settings::ToolSettings::default(),
            browser: None,
            canvas: None,
        }
    }

    /// The catalogue rows this deployment actually registers, in catalogue order.
    fn live_entries() -> Vec<&'static Entry> {
        let options = options();

        catalogue::ENTRIES
            .iter()
            .filter(|entry| registration_of(&options, entry) != Registration::Absent)
            .collect()
    }

    #[test]
    fn the_inventory_is_the_live_catalogue_then_the_created_tools() {
        let created = vec![ledger_tool("toolWordCount", "Counts words.")];
        let live = inventory(&created, &options());
        let names: Vec<&str> = live.iter().map(Live::name).collect();
        let expected = live_entries();

        assert_eq!(names.len(), expected.len() + 1);
        assert_eq!(
            names[0], "toolRequest",
            "toolRegistry is not registered here"
        );
        // W7b flipped `threadFork` (the branch runtime landed): it is a LIVE row now, so the
        // inventory carries it like every other registered name.
        assert!(
            names.contains(&"threadFork"),
            "the flipped row is live (W7b)"
        );
        assert_eq!(names[names.len() - 1], "toolWordCount");
        assert_eq!(
            names[..expected.len()],
            expected.iter().map(|entry| entry.name).collect::<Vec<_>>()
        );
    }

    #[test]
    fn a_created_tool_shadows_a_catalogue_row_it_repeats() {
        // A hand-edited durable document can name a catalogue tool; the installed created row wins
        // and the catalogue row is not listed twice.
        let created = vec![ledger_tool("shell", "A session-local shell tool.")];
        let live = inventory(&created, &options());
        let names: Vec<&str> = live.iter().map(Live::name).collect();

        assert_eq!(names.iter().filter(|name| **name == "shell").count(), 1);
        assert_eq!(names.len(), live_entries().len());
    }

    #[test]
    fn a_names_only_page_is_the_whole_roster_with_no_descriptions_and_no_markers() {
        let page =
            tool_list(&json!({"fields": "name", "limit": 100}), &[], &options()).expect("a page");
        let tools = page["tools"].as_array().expect("rows");
        let expected = live_entries();

        assert_eq!(tools.len(), expected.len());
        assert_eq!(
            page["page"],
            json!({"offset": 0, "limit": 100, "hasMore": false})
        );

        for (row, entry) in tools.iter().zip(expected.iter()) {
            assert_eq!(row, &json!({ "name": entry.name }));
        }

        // The names-only roster is far inside the 24 KiB producer budget by construction.
        assert!(inspect::payload_bytes(&page) <= TOOL_LIST_PAGE_BUDGET_BYTES);
    }

    #[test]
    fn a_default_page_reports_the_bound_that_actually_ended_it() {
        let page = tool_list(&json!({}), &[], &options()).expect("a page");
        let tools = page["tools"].as_array().expect("rows").len();
        let total = live_entries().len();

        // This catalogue's descriptions fit ten rows inside the 24 KiB producer budget (the
        // reference's own, longer table does not - its default page stops at eight), so the page is
        // ended by `limit` and carries NO `budgetTruncated`. The rule under test is the SPLIT: the
        // flag appears exactly when the byte cap - not `limit` - shaped the page.
        assert!(tools <= TOOL_LIST_DEFAULT_LIMIT);
        assert!(tools > 0);
        assert_eq!(page["page"]["offset"], json!(0));
        assert_eq!(page["page"]["limit"], json!(TOOL_LIST_DEFAULT_LIMIT));
        assert_eq!(page["page"]["hasMore"], json!(tools < total));
        assert_eq!(page["page"]["nextOffset"], json!(tools));
        assert_eq!(
            page["page"].get("budgetTruncated").is_some(),
            tools < TOOL_LIST_DEFAULT_LIMIT,
            "budgetTruncated means the BYTE CAP ended the page, never `limit`"
        );
        assert!(inspect::payload_bytes(&page) <= TOOL_LIST_PAGE_BUDGET_BYTES);

        // Every carried row is exactly the two allowed fields.
        for row in page["tools"].as_array().expect("rows") {
            let keys: Vec<&str> = row
                .as_object()
                .expect("a row")
                .keys()
                .map(String::as_str)
                .collect();
            assert_eq!(keys, vec!["name", "description"]);
        }
    }

    #[test]
    fn the_page_producer_compacts_an_oversized_row_at_the_first_middle_or_last_position() {
        let huge = json!({
            "name": "toolHuge",
            "description": "Ω".repeat(20_000),
        });
        let small = |name: &str| json!({ "name": name, "description": "small" });

        // FIRST: the page's only candidate is oversized, so it is compacted in place and the cursor
        // moves past it; the row after it is still one call away.
        let first = paged(
            vec![huge.clone(), small("toolAfter")],
            0,
            5,
            2,
            TOOL_MANAGE_LIST_PAGE_BUDGET_BYTES,
            "details",
        );

        assert_eq!(first["tools"][0]["name"], json!("toolHuge"));
        assert_eq!(
            first["tools"][0]["fieldsWithheld"]["description"]["bytes"],
            json!(40_000)
        );
        assert_eq!(first["tools"][0]["budgetTruncated"], json!(true));
        assert_eq!(
            first["page"],
            json!({"offset": 0, "limit": 5, "hasMore": true, "nextOffset": 1, "budgetTruncated": true})
        );
        assert!(inspect::payload_bytes(&first) <= TOOL_MANAGE_LIST_PAGE_BUDGET_BYTES);

        // MIDDLE/LAST: a trailing oversized row is SHED whole (`nextOffset` still names it), which
        // is cheaper than compacting it because a cursor can recover it.
        let last = paged(
            vec![small("toolBefore"), huge],
            0,
            5,
            2,
            TOOL_MANAGE_LIST_PAGE_BUDGET_BYTES,
            "details",
        );

        assert_eq!(
            last["tools"],
            json!([{ "name": "toolBefore", "description": "small" }])
        );
        assert_eq!(
            last["page"],
            json!({"offset": 0, "limit": 5, "hasMore": true, "nextOffset": 1, "budgetTruncated": true})
        );

        // A terminal page of one oversized row is compacted too, and carries no `nextOffset`.
        let terminal = paged(
            vec![json!({ "name": "toolHuge", "description": "Ω".repeat(20_000) })],
            1,
            5,
            2,
            TOOL_MANAGE_LIST_PAGE_BUDGET_BYTES,
            "details",
        );

        assert_eq!(
            terminal["page"],
            json!({"offset": 1, "limit": 5, "hasMore": false, "budgetTruncated": true})
        );
        assert!(terminal["page"].get("nextOffset").is_none());
    }

    #[test]
    fn an_offset_past_the_end_is_a_terminal_empty_page() {
        assert_eq!(
            tool_list(&json!({"offset": 999}), &[], &options()).expect("a page"),
            json!({
                "tools": [],
                "page": {
                    "offset": live_entries().len(),
                    "limit": TOOL_LIST_DEFAULT_LIMIT,
                    "hasMore": false
                }
            })
        );
    }

    #[test]
    fn a_lone_oversized_row_is_compacted_and_the_next_cursor_advances_past_it() {
        // Two ordinary rows around one 40,000-byte description: the row cannot be delivered whole,
        // so the page carries it with the description WITHHELD (never clipped) and the cursor moves.
        let huge = "Ω".repeat(20_000);
        let created = vec![
            ledger_tool("toolAlpha", "Before."),
            ledger_tool("toolHuge", &huge),
            ledger_tool("toolOmega", "After."),
        ];
        let total = live_entries().len() + created.len();
        let offset = total - 2;

        let page = tool_list(&json!({"offset": offset, "limit": 1}), &created, &options())
            .expect("a page");

        assert_eq!(
            page["page"],
            json!({
                "offset": offset,
                "limit": 1,
                "hasMore": true,
                "nextOffset": offset + 1,
                "budgetTruncated": true
            })
        );
        assert_eq!(
            page["tools"],
            json!([{
                "name": "toolHuge",
                "fieldsWithheld": {
                    "description": {
                        "bytes": 40_000,
                        "form": "text",
                        "fetch": {
                            "tool": "toolManage",
                            "arguments": {
                                "operation": "details",
                                "name": "toolHuge",
                                "field": "description"
                            }
                        }
                    }
                },
                "budgetTruncated": true
            }])
        );
        assert!(inspect::payload_bytes(&page) <= TOOL_LIST_PAGE_BUDGET_BYTES);

        // The row after the compacted one is still reachable from the returned cursor.
        let next = tool_list(
            &json!({"offset": offset + 1, "limit": 1}),
            &created,
            &options(),
        )
        .expect("a page");

        assert_eq!(
            next["tools"],
            json!([{ "name": "toolOmega", "description": "After." }])
        );
        assert_eq!(
            next["page"],
            json!({"offset": offset + 1, "limit": 1, "hasMore": false})
        );
    }

    #[test]
    fn the_details_row_of_a_catalogue_entry_carries_the_schema_and_no_invented_source() {
        let row = details_row("shell", &policy(&[]), &[], &options()).expect("a catalogue row");

        assert_eq!(row["name"], json!("shell"));
        assert_eq!(row["visibility"], json!("searchable"));
        assert_eq!(row["enabled"], json!(false));
        assert_eq!(row["hasSource"], json!(false));
        assert!(row.get("sourcePath").is_none());
        assert!(row.get("revision").is_none());
        assert!(row.get("format").is_none());
        assert!(row.get("checks").is_none());
        assert_eq!(
            row["parameters"],
            serde_json::from_str::<Value>(catalogue::find("shell").expect("row").parameters_json)
                .expect("the schema parses")
        );

        // A core-visibility row is always usable, whatever the enabled set says.
        let core =
            details_row("toolRequest", &policy(&[]), &[], &options()).expect("a catalogue row");
        assert_eq!(core["enabled"], json!(true));

        // A MISSING-CAPABILITY row is not a live registration: `toolManage details <absent>` is
        // the toolbox's unknown-name sentence, never a row claiming `enabled: false` for a name
        // that is not in the registry (T15-F3). W7 flipped `delegate`, W7b flipped `threadFork`,
        // W8 flipped the thread read pair, W8b flipped `threadSend`/`threadDelete`, W9a flipped
        // `records`/`profiles`/`chapters`/`locations` (the record engine landed), W10 flipped
        // `knowledge` (the article base landed) and W11 flipped `canvas`/`userDraw`/`userView`
        // (the canvas family landed), so the absent example is `toolRegistry` — the staged pair
        // is all that is left.
        let absent =
            details_row("toolRegistry", &policy(&[]), &[], &options()).expect_err("absent");
        assert_eq!(
            absent.message(),
            "Tool \"toolRegistry\" is not registered in this harness. Use operation \"list\" for the inventory."
        );
    }

    #[test]
    fn a_created_tools_details_row_reports_the_captured_revision() {
        let mut tool = ledger_tool("toolWordCount", "Counts words.");
        tool.parameters = Some(json!({"type": "object"}));
        tool.module_text = Some("export const tool = 1;".to_owned());
        tool.source_path = Some("tools/toolWordCount/word-count.tool.ts".to_owned());

        let row = created_details(&tool);
        assert_eq!(row["name"], json!("toolWordCount"));
        assert_eq!(row["enabled"], json!(true));
        assert_eq!(row["hasSource"], json!(true));
        assert_eq!(row["revision"], json!("rev-1-toolWordCount"));
        assert_eq!(row["format"], json!("module"));
        assert_eq!(row["checks"], json!([]));
        assert_eq!(
            row["sourcePath"],
            json!("tools/toolWordCount/word-count.tool.ts")
        );

        // A declaration with no captured body says so and reports no revision facts.
        let bare = created_details(&ledger_tool("toolBare", "No body."));
        assert_eq!(bare["hasSource"], json!(false));
        assert!(bare.get("revision").is_none());
        assert!(bare.get("format").is_none());
    }

    #[test]
    fn source_is_the_captured_revision_or_a_precise_unavailable_error() {
        let mut tool = ledger_tool("toolWordCount", "Counts words.");
        tool.module_text = Some("export const tool = 1;".to_owned());
        tool.dependencies = vec![ToolSourceDependency {
            path: "helper.ts".to_owned(),
            text: "export const pad = 1;".to_owned(),
        }];

        assert_eq!(
            Value::Object(
                source_row("toolWordCount", std::slice::from_ref(&tool), &options())
                    .expect("a row")
            ),
            json!({
                "name": "toolWordCount",
                "moduleText": "export const tool = 1;",
                "dependencies": [{"path": "helper.ts", "text": "export const pad = 1;"}],
                "format": "module",
                "revision": "rev-1-toolWordCount",
                "checks": []
            })
        );

        // The LEGACY function-body form reports its own format and carries `source`, never
        // `moduleText` - the two forms are mutually exclusive by construction.
        let mut legacy = ledger_tool("toolLegacy", "A legacy body.");
        legacy.source = Some("return args.toUpperCase();".to_owned());
        assert_eq!(
            Value::Object(
                source_row("toolLegacy", std::slice::from_ref(&legacy), &options()).expect("a row")
            ),
            json!({
                "name": "toolLegacy",
                "source": "return args.toUpperCase();",
                "dependencies": [],
                "format": "function-body",
                "revision": "rev-1-toolLegacy",
                "checks": []
            })
        );

        // A registered catalogue row was never captured: the sentence names the prepared definition
        // rather than inventing bytes.
        let error = source_row("shell", &[], &options()).expect_err("no captured source");
        assert_eq!(
            error.message(),
            "Tool \"shell\" has no editable source revision. It was registered from a prepared definition; configure a source entry or create/update one first."
        );

        // A MISSING-CAPABILITY name is not a live registration at all, and neither is a name this
        // harness never held: both answer the toolbox's unknown-name sentence (T15-F3). W9a moved
        // the example off `records` (Live); W10 moved it again — `knowledge` is Live now (the
        // article base landed); W11 flipped `canvas` (the canvas family landed), so the pair
        // that answers "not registered" is `toolRegistry` (the staged pair) and a name the
        // catalogue never held.
        for absent in ["toolRegistry", "definitelyNotATool"] {
            let unknown = source_row(absent, &[], &options()).expect_err("not registered");
            assert_eq!(
                unknown.message(),
                format!(
                    "Tool \"{absent}\" is not registered in this harness. Use operation \"list\" for the inventory."
                )
            );
        }
    }

    #[test]
    fn path_reports_the_empty_folder_list_and_refuses_to_resolve_a_path() {
        let mut tool = ledger_tool("toolWordCount", "Counts words.");
        tool.source_path = Some("tools/toolWordCount/word-count.tool.ts".to_owned());

        assert_eq!(
            tool_manage(
                &json!({"operation": "path"}),
                &policy(&[]),
                std::slice::from_ref(&tool),
                &options(),
            )
            .expect("a path answer"),
            json!({ "folders": [] })
        );
        assert_eq!(
            tool_manage(
                &json!({"operation": "path", "name": "toolWordCount"}),
                &policy(&[]),
                std::slice::from_ref(&tool),
                &options(),
            )
            .expect("a path answer"),
            json!({ "folders": [], "name": "toolWordCount", "sourcePath": "tools/toolWordCount/word-count.tool.ts" })
        );

        // Resolving a caller-supplied path needs the compiler this build does not embed.
        let refusal = tool_manage(
            &json!({"operation": "path", "path": "src/other.tool.ts"}),
            &policy(&[]),
            &[],
            &options(),
        )
        .expect_err("refused");
        assert!(
            matches!(&refusal, ToolFailure::Failed(message) if message.starts_with("toolManage path resolution requires the Node source compiler"))
        );
    }

    #[test]
    fn the_mutations_and_unknown_operations_refuse_without_touching_anything() {
        for operation in ["create", "update"] {
            let refusal = tool_manage(
                &json!({"operation": operation, "name": "toolX", "moduleText": "export const tool = 1;"}),
                &policy(&[]),
                &[],
                &options(),
            )
            .expect_err("refused");
            assert!(
                matches!(
                    &refusal,
                    ToolFailure::Failed(message)
                        if message.contains("does not support compiling and registering a tool from editable source")
                            && message.contains("Nothing was created")
                ),
                "{operation}: {refusal:?}"
            );
        }

        let reload = tool_manage(
            &json!({"operation": "reload", "name": "records"}),
            &policy(&[]),
            &[],
            &options(),
        )
        .expect_err("refused");
        assert!(
            matches!(&reload, ToolFailure::Failed(message) if message.contains("Nothing was reloaded")),
            "{reload:?}"
        );

        // An operation outside the declared enum is a SCHEMA rejection (T15-F4), not the body's
        // old "not supported" arm: underload's AJV gate refuses it before dispatch.
        assert_eq!(
            tool_manage(
                &json!({"operation": "enable"}),
                &policy(&[]),
                &[],
                &options()
            )
            .expect_err("refused")
            .message(),
            "Tool \"toolManage\" received arguments that do not match its schema: property \"operation\" must be one of \"list\", \"details\", \"source\", \"path\", \"create\", \"update\", \"reload\" (got \"enable\")."
        );
    }

    #[test]
    fn window_arguments_outside_details_and_source_are_refused() {
        assert_eq!(
            tool_manage(
                &json!({"operation": "list", "field": "description"}),
                &policy(&[]),
                &[],
                &options(),
            )
            .expect_err("refused")
            .message(),
            "toolManage `field`/`startByte`/`maxBytes` apply to operation \"details\" or \"source\" only; use `offset`/`limit` for a \"list\" page."
        );
        assert_eq!(
            tool_manage(
                &json!({"operation": "details", "name": "shell", "startByte": 0}),
                &policy(&[]),
                &[],
                &options(),
            )
            .expect_err("refused")
            .message(),
            "toolManage `startByte`/`maxBytes` window one field and require `field` (details/source only)."
        );
        assert_eq!(
            tool_manage(
                &json!({"operation": "details", "name": "shell", "field": ""}),
                &policy(&[]),
                &[],
                &options(),
            )
            .expect_err("refused")
            .message(),
            "toolManage `field` must be a non-empty string naming one field of the details/source answer."
        );
        assert_eq!(
            tool_manage(
                &json!({"operation": "details", "name": "shell", "field": "moduleText"}),
                &policy(&[]),
                &[],
                &options(),
            )
            .expect_err("refused")
            .message(),
            "toolManage details has no field \"moduleText\". Available fields: name, description, tags, visibility, enabled, hasSource, parameters."
        );
    }

    #[test]
    fn a_details_window_fetches_a_schema_by_byte_and_reassembles_it() {
        let entry = catalogue::find("toolManage").expect("a catalogue row");
        let (whole, form) = inspect::field_text(
            &serde_json::from_str::<Value>(entry.parameters_json).expect("the schema parses"),
        );
        assert_eq!(form, inspect::Form::Json);

        let mut cursor = 0;
        let mut reassembled = String::new();
        let mut pages = 0;

        while cursor < whole.len() {
            let answer = tool_manage(
                &json!({
                    "operation": "details",
                    "name": "toolManage",
                    "field": "parameters",
                    "startByte": cursor,
                    "maxBytes": 1_024
                }),
                &policy(&[]),
                &[],
                &options(),
            )
            .expect("a window");

            let text = answer["text"].as_str().expect("window text").to_owned();

            assert_eq!(answer["name"], json!("toolManage"));
            assert_eq!(answer["field"], json!("parameters"));
            assert_eq!(answer["form"], json!("json"));
            assert_eq!(answer["offset"], json!(cursor));
            assert!(inspect::payload_bytes(&answer) <= MODEL_TOOL_RESULT_BUDGET_BYTES);

            reassembled.push_str(&text);
            cursor = match answer.get("nextOffset").and_then(Value::as_u64) {
                Some(next) => usize::try_from(next).expect("a byte offset"),
                None => whole.len(),
            };
            pages += 1;
        }

        assert!(pages > 1, "a schema this size needs more than one window");
        assert_eq!(reassembled, whole);
        assert_eq!(
            serde_json::from_str::<Value>(&reassembled).expect("the reassembled text parses"),
            serde_json::from_str::<Value>(entry.parameters_json).expect("the schema parses")
        );
    }
}
