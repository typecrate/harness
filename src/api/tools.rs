//! `{root}/tools` - the tool catalogue read, and the global manual call.
//!
//! TypeScript origin: `src/server/api.ts` - `getTools` (`:1815-1843`), `getToolOne`
//! (`:1845-1854`), and `postToolExecution` (`:1859-1904`), with the two outcome builders
//! `successfulToolResult` (`:585-603`) and `toolCallFailure`.
//!
//! WHY THERE IS NO GLOBAL WRITE SURFACE (`api.ts:1856-1858`): global execution resolves through
//! the DEPLOYMENT catalogue only - "there is no session field to reach another session's registry,
//! and a harness-owned control tool has no standalone implementation at all (hence 403, not 400 -
//! it is a policy refusal)". The catalogue itself is built once at boot (`runtime.rs`), so the only
//! verbs here are reads plus one manual call.

use serde_json::{Map, Value};

use crate::api::{self, ApiResult, Ctx, missing};
use crate::contract::{self, ToolAvailabilityState};
use crate::error::ApiError;
use crate::events;
use crate::ids;
use crate::persistence;
use crate::ports::{ActionHost, TaskHost, ToolCallOrigin, ToolExecCtx, ToolPolicy, ToolRuntime};
use crate::store::Store;

// ---------------------------------------------------------------------------
// The deployment-wide enable switch (`tool-settings.ts`, R3)
// ---------------------------------------------------------------------------

/// The deny-list holder lives in [`crate::tools::settings`] so the TOOL RUNTIME can read it live:
/// declarations, the launch gate and discovery all consult the same per-root table the REST route
/// writes. The route keeps only the durable half (the `toolSettings` member) here.
///
/// The counter the PATCH answers with (`toolSettings.revision()`) and the live value are read through
/// [`crate::tools::settings`], which seeds itself from the document on first use for a root.
fn tool_enabled(ctx: &Ctx, name: &str) -> bool {
    crate::tools::settings::enabled(&ctx.runtime.root, name)
}

/// The counter the PATCH answers with (`toolSettings.revision()`).
fn tool_switch_revision(ctx: &Ctx) -> u64 {
    crate::tools::settings::revision(&ctx.runtime.root)
}

/// Applies one switch (`store.updateToolEnabled`, `sessions.ts:2018`): the live value first, then
/// the durable document, and a failed write is reported WITHOUT rolling the value back
/// (`api.ts:2224-2227`: "the sessions already honour it and a rollback would claim a failure the
/// running conversations did not have").
///
/// Returns the settings-store revision the response header quotes.
///
/// # Errors
///
/// The persistence writer's refusal, surfaced by the route as a 500.
fn set_tool_enabled(ctx: &Ctx, name: &str, enabled: bool) -> Result<u64, ApiError> {
    let root = ctx.runtime.root.clone();

    // 1. The live switch, under the settings holder's own lock. The store lock is NOT taken while
    // that lock is held, so the crate's `registry -> store` lock order cannot invert here.
    //
    // T18-F1: the returned list is intentionally IGNORED. `database_of` now carries the live
    // per-root member, so re-inserting this call's snapshot would let a concurrent PATCH for a
    // second tool land after this list was read and be overwritten by the stale copy. The document
    // must state the value in force under the store lock, not this thread's earlier read.
    let (_disabled, _) = crate::tools::settings::set_enabled(&root, name, enabled);

    // 2. The document, under the store lock so a session commit cannot interleave and lose the
    // member. `database_of` assembles the CURRENT store state AND the live `toolSettings` member
    // (T18-F1), so this is one atomic snapshot rather than a read-modify-write of the file.
    if ctx.runtime.store.config().persist {
        let inner = ctx.runtime.store.lock();
        let database = ctx.runtime.store.database_of(&inner);

        persistence::write_harness_database(&root, &database, &Store::write_owner())?;
    }

    Ok(tool_switch_revision(ctx))
}

/// The two filter vocabularies `GET /tools` accepts (`api.ts:1819`'s `enumParamOf` list). The
/// group filter is free text on purpose: the groups are the catalogue's own, and a typo answers an
/// empty page rather than a refusal, exactly as TS does.
const AVAILABILITY_FILTERS: [&str; 2] = ["available", "unconfigured"];

/// `GET {root}/tools` (`api.ts:1815-1843`): the deployment catalogue, paged, with an optional
/// `group` and `availability` filter.
///
/// `availability` is compared the way TS compares it - an entry that carries no availability block
/// is `available` (`entry?.availability?.state ?? 'available'`, `:1826`) - and `/tools` names
/// environment VARIABLES only, never their values, so the page cannot leak a credential
/// (`knowledge.md` T4).
pub async fn get_tools(ctx: &mut Ctx) -> ApiResult {
    let limit = ctx.limit()?;
    let cursor = ctx.cursor()?;

    let group = api::param_of(&ctx.query, "group");
    let availability = api::enum_param(&ctx.query, "availability", &AVAILABILITY_FILTERS)?;

    let revision = ctx.revision("tools", None);

    // R3: every row states whether this deployment runs it, so the Tools pane can draw the switch
    // without a second call (`toolSummaryOf(entry, name, undefined, toolEnablementOf(name))`,
    // `api.ts:2190`). The LIST itself is unfiltered by the switch - a disabled tool stays
    // registered and stays listed (`tool-settings.ts` "what disabled does not mean").
    let mut rows: Vec<contract::ToolListEntry> = ctx
        .runtime
        .tools
        .summaries()
        .into_iter()
        .map(|row| {
            let enabled = tool_enabled(ctx, &row.name);

            contract::ToolListEntry {
                summary: row,
                enabled,
            }
        })
        .collect();

    if let Some(group) = group {
        rows.retain(|row| row.summary.group == group);
    }

    if let Some(availability) = availability {
        let wanted = availability_state(availability);

        rows.retain(|row| availability_of_row(&row.summary) == wanted);
    }

    let total = rows.len();
    let slice = crate::paging::slice_page(rows, cursor, limit, Some(total));

    Ok(api::page_response(ctx, revision, slice))
}

/// The state one row's filter comparison uses: `entry?.availability?.state ?? 'available'`
/// (`api.ts:1826`). A row with NO availability block is therefore `available`, which keeps it OFF the
/// `unconfigured` page - `is_none_or` would have let it match both filters at once.
fn availability_of_row(row: &contract::ToolSummary) -> ToolAvailabilityState {
    row.availability
        .as_ref()
        .map_or(ToolAvailabilityState::Available, |entry| entry.state)
}

/// The enum form of one `availability` filter value (`api::enum_param` already guarantees the
/// spelling is one of the two).
fn availability_state(raw: &str) -> ToolAvailabilityState {
    if raw == "unconfigured" {
        ToolAvailabilityState::Unconfigured
    } else {
        ToolAvailabilityState::Available
    }
}

/// `GET {root}/tools/{tool_id}` (`api.ts:1845-1854`): the entry plus its argument schema, the
/// `{scope, manual}` execution gate, and the deployment-wide enable switch
/// (`toolDetailOf(entry, name, toolEnablementOf(name))`, `api.ts:2256`). No revision header - TS
/// stamps none on this read.
pub async fn get_tool(ctx: &mut Ctx) -> ApiResult {
    let name = ctx.param("tool_id");

    let detail = ctx
        .runtime
        .tools
        .detail(name)
        .ok_or_else(|| missing("tool", name))?;

    let enabled = tool_enabled(ctx, name);

    let response = contract::ToolDetailEntryResponse {
        tool: contract::ToolDetailEntry { detail, enabled },
    };

    Ok(api::json(
        200,
        serde_json::to_value(response).unwrap_or_default(),
    ))
}

/// `PATCH {root}/tools/{tool_id}` (`patchTool`, `api.ts:2228-2260`): the harness-wide switch.
///
/// The gates, in TS's order, and each one is a contract rule:
///
/// 1. IDENTITY FIRST (`api.ts:2231-2235`): an unknown name is the 404 `Unknown tool "<id>".`, and
///    it is raised before any word about the body, so a typo never produces a 400 about a body the
///    client has not sent yet.
/// 2. `requireKnownFields(body, ["enabled"])` (`:2237`) - one field, and only that one.
/// 3. The value must be a BOOLEAN (`:2239-2241`). A missing field, a `null`, and a string all
///    answer the same sentence, because the contract states one refusal for the whole class.
/// 4. NO protected-name exception (R5, `:2244-2250`) and NO idle gate (R1, `:2216-2226`): the
///    switch gates what an AGENT may reach, so a harness-owned core tool takes this write exactly
///    like a catalogue entry, and a run in flight keeps the declarations it was already given.
/// 5. DURABLE BEFORE THE ANSWER (`:2224-2227`): the commit runs, then the answer. A failed write is
///    a 500 and the in-process value STAYS applied, because the sessions already honour it.
///
/// The answer is the whole identified read (`ToolDetailResponse`), and the header quotes the
/// SETTINGS store's counter - one bump per accepted switch, including an idempotent one - not the
/// catalogue's hub revision, because no registration changed (`:2254-2259`).
pub async fn patch_tool(ctx: &mut Ctx) -> ApiResult {
    // Owned: `ctx.param(..)` borrows `ctx` for the caller's lifetime, and the body read needs
    // `&mut ctx`.
    let name = ctx.param("tool_id").to_owned();

    // 1. Identity first, with the same lookup the GET uses.
    let detail = ctx
        .runtime
        .tools
        .detail(&name)
        .ok_or_else(|| missing("tool", &name))?;

    let body = ctx.body_object().await?;

    // 2. The one field this contract accepts.
    api::require_body_fields(&body, &["enabled"])?;

    // 3. The value, through the DTO so the refusal is the contract's sentence and not serde's
    //    (`contract::PatchHarnessToolRequest` keeps the value untyped for exactly that reason).
    let request: contract::PatchHarnessToolRequest =
        contract::decode_body(Value::Object(body.clone()))?;

    let enabled = request.enabled_boolean()?;

    // 4-5. Apply, persist, then answer.
    let revision = set_tool_enabled(ctx, &name, enabled)?;

    let response = contract::ToolDetailEntryResponse {
        tool: contract::ToolDetailEntry { detail, enabled },
    };

    Ok(api::with_revision(
        200,
        serde_json::to_value(response).unwrap_or_default(),
        revision,
    ))
}

/// `POST {root}/tools/{tool_id}/executions` (`api.ts:1859-1904`): one manual call against the
/// DEPLOYMENT catalogue.
///
/// Both refusals are 403 policy statements, and a tool failure is DATA: a listed-but-unrunnable
/// entry answers `200 {ok: false}` with the catalogue hint (variable names, never values), because
/// "the invocation succeeded and the tool answered" is what the contract distinguishes
/// (`contract::ToolCallResult`).
pub async fn post_tool_execution(ctx: &mut Ctx) -> ApiResult {
    // Owned: this handler reads a body, and `ctx.param(..)` borrows `ctx` for the caller's
    // lifetime, which would collide with the `&mut self` read.
    let name = ctx.param("tool_id").to_owned();

    let detail = ctx
        .runtime
        .tools
        .detail(&name)
        .ok_or_else(|| missing("tool", &name))?;

    let body = ctx.body_object().await?;

    api::require_body_fields(&body, &["parameters"])?;

    // A session-bound tool cannot run here: the session is not in the path (`api.ts:1871-1876`). The
    // test is the ENTRY flag, not the projected `{scope, manual}` object - TS reads
    // `entry.sessionBound === true`, and the two only coincide because `toolDetailOf` derives
    // `session_required` from that same flag (`api-reads.ts:1582`).
    if detail.summary.session_bound {
        return Err(ApiError::forbidden(format!(
            "Tool \"{name}\" runs inside a session; call it through {}/sessions/{{session_id}}/tools/{name}/executions.",
            contract::HARNESS_API_ROOT
        )));
    }

    // `parameters` is optional on this contract; an absent field is an empty argument box, exactly
    // like `{"parameters": {}}` (`api.ts:1878-1882`).
    let parameters = body
        .get("parameters")
        .filter(|value| !value.is_null())
        .cloned()
        .unwrap_or_else(|| Value::Object(Map::new()));

    let started = events::now_millis();

    // Listed but not executable on this build: the catalogue hint is the message, and the answer is
    // still a well-formed 200 (`api.ts:1884-1891`).
    if !detail.execution.manual {
        let hint = detail
            .summary
            .availability
            .as_ref()
            .and_then(|entry| entry.hint.clone().filter(|hint| !hint.trim().is_empty()));

        let message =
            hint.unwrap_or_else(|| format!("Tool \"{name}\" is not configured on this server."));

        return Ok(api::json(200, failure(message, started)));
    }

    let outcome = ctx
        .runtime
        .tools
        .execute(tool_ctx(ctx, name.clone(), parameters))
        .await;

    let duration_ms = events::now_millis().saturating_sub(started);

    if outcome.ok {
        let mut body = Map::new();
        body.insert("ok".to_owned(), Value::Bool(true));
        body.insert("result".to_owned(), Value::String(outcome.content));

        // The branded `toolUi(...)`/`toolMedia(...)` envelopes were peeled by the runtime
        // (`tools/result.rs`), so what is left travels verbatim - and an empty list is TS's
        // "absent", which `ToolCallSuccess` skips.
        if let Some(panels) = outcome.panels.filter(|panels| !panels.is_null()) {
            body.insert("panels".to_owned(), panels);
        }

        if let Some(media) = outcome.media.filter(|media| !media.is_null()) {
            body.insert("media".to_owned(), media);
        }

        body.insert(
            "duration_ms".to_owned(),
            Value::from(duration_ms.max(outcome.duration_ms)),
        );

        return Ok(api::json(200, Value::Object(body)));
    }

    // A failed call reports the same sentence in `content` and `error`, and the measured span
    // (`knowledge.md` T4, "the three outcome classes").
    let message = outcome.error.unwrap_or(outcome.content).trim().to_string();

    Ok(api::json(
        200,
        failure(
            if message.is_empty() {
                format!("Tool \"{name}\" failed.")
            } else {
                message
            },
            started,
        ),
    ))
}

/// The `ok: false` arm of the manual-call contract (`toolCallFailure`, `api.ts:1887-1890`).
fn failure(message: impl Into<String>, started: u64) -> Value {
    let response = contract::ToolCallFailure {
        ok: false,
        error: contract::HarnessErrorInfo {
            message: message.into(),
        },
        duration_ms: events::now_millis().saturating_sub(started),
    };

    serde_json::to_value(response).unwrap_or_default()
}

/// The per-call context of a GLOBAL manual execution: no session, the deployment cwd, a fresh
/// cancellation token (the request is the run's whole life), the default policy (a manual call is
/// not restricted by a session's enablement list), and the deployment's own task board so a global
/// `task` call reads and writes the same rows the store's sessions see.
fn tool_ctx(ctx: &Ctx, name: String, arguments: Value) -> ToolExecCtx {
    // `Store::task_host()` hands back `Option<&Arc<StoreTaskHost>>`; cloning the concrete Arc and
    // coercing is what `store/tools.rs:603-620` does for a session call, and the trait object is
    // the shape `ToolExecCtx` takes.
    let task_host: Option<std::sync::Arc<dyn TaskHost>> = ctx
        .runtime
        .store
        .task_host()
        .map(|host| std::sync::Arc::clone(host) as std::sync::Arc<dyn TaskHost>);

    let action_host: Option<std::sync::Arc<dyn ActionHost>> = None;

    ToolExecCtx {
        run_options: None,
        name,
        arguments,
        call_id: ids::new_request_id(),
        // THE UNRESOLVED IDENTITY (W6): a global manual call addresses no agent and no
        // conversation — the empty name / lowest rank / empty thread / top-level depth the
        // `AgentIdentity` default states, and no ledger handle (the session-bound doors refuse
        // here with their baseline throw, exactly as `toolRequest`'s row does above).
        agent: crate::ports::AgentIdentity::default(),
        thread_id: String::new(),
        run_depth: 0,
        session_id: None,
        cwd: ctx.runtime.store.cwd(),
        signal: tokio_util::sync::CancellationToken::new(),
        policy: ToolPolicy::default(),
        // The GLOBAL manual door: an operator execution through the deployment catalogue. It is
        // never gated as a model call (`harness.ts` "A manual host execution ... is NOT gated here").
        origin: ToolCallOrigin::Manual,
        action_host,
        task_host,
        // The deployment's browser seam (W3), read lock-free from the store: a GLOBAL manual
        // `screenshot` call runs the same body a session call does.
        browser: ctx.runtime.store.browser_host(),
        // A GLOBAL manual call has no session and therefore no created-tool registry to read: the
        // catalogue-only reading is the honest one here (`api.ts:1856-1858`, "there is no session
        // field to reach another session's registry").
        ledger: None,
        // `toolRequest` is session-bound and this route refuses that row before it reaches the
        // runtime, so a global call never carries a discovery seam.
        discovery: None,
        // The same refusal posture for the W6 agent doors: no session, no ledger handle.
        agent_runs: None,
        // The same posture for the W7 delegation door: a global call has no roster and no child
        // machinery, so `delegate` answers its session-required refusal here.
        delegation: None,
        // A global manual call owns no run scope (the trace door keys on an empty one).
        run_scope: String::new(),
    }
}
