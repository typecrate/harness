//! `{root}/sessions/{session_id}/tools**` - the session toolbox.
//!
//! TypeScript origin: `src/server/api.ts` - `getSessionTools` (`:2839-2873`), `getSessionTool`
//! (`:2875-2886`), `getSessionToolSource` (`:2888-2902`), `assertIdleForToolMutation`
//! (`:2909-2920`), `setSessionToolEnabled` (`:2926-2989`), `registerSessionTool` (`:2994-3144`),
//! `postSessionTool` (`:3146-3171`), `patchSessionTool` (`:3173-3232`), `deleteSessionTool`
//! (`:3238-3309`) and `postSessionToolExecution` (`:3315-3346`).
//!
//! WHAT THE ROUTE OWNS (`api.ts:934-944`)
//! --------------------------------------
//! `session_tools` is a REST-owned counter: a toolbox write bumps exactly that one figure and stamps
//! it on the header. The busy gate (`assertIdleForToolMutation`) and the `protected` refusal are the
//! route's as well, because both are POLICY statements about the session rather than domain rules - a
//! harness-owned control tool is not a user-level edit, and a lane in flight would silently disagree
//! with an enable switch the coordinator applied after it started.
//!
//! A TOOL FAILURE IS DATA: manual execution answers `200 {ok: false}` for a call that executed and
//! failed, and reserves 404/409 for "this name is not callable here" (`api.ts:3338-3345`).
//!
//! THE TWO PLACES THIS FILE STILL DIFFERS FROM `api.ts`, stated in `knowledge.md`
//! ------------------------------------------------------------------------------
//! Registration is DECLARATION-ONLY here: T3 records the declaration (name, description, tags,
//! schema, source text) and never compiles a body, so `checks` is omitted (TS emits the kernel's
//! compile results, `api.ts:3122`) and a POST create over a CATALOGUE or harness-owned name stays a
//! refusal, because this port's toolbox ledger has no override row for an inherited binding. A
//! repeated CREATED name follows TypeScript exactly: `201 {created: false, replaced: true,
//! previous_revision}` and no creation slot spent.

use serde_json::{Map, Value, json};

use crate::api::{self, ApiResult, Ctx, missing_in};
use crate::contract::{self, SessionToolOrigin};
use crate::error::{ApiError, HarnessResult};
use crate::events::now_millis;
use crate::ids;
use crate::paging;
use crate::ports::{Query, ToolRuntime as _};
use crate::store::{self, CommitOutcome};

use super::sessions::{empty_patch, plain, require_session, session_of, store_of};

/// The fields `POST .../tools` accepts (`api.ts:3150-3161`).
const CREATE_FIELDS: [&str; 10] = [
    "name",
    "description",
    "tags",
    "parameters",
    "source",
    "module_text",
    "source_path",
    "dependencies",
    "visibility",
    "replace",
];

/// The fields `PATCH .../tools/{tool_id}` accepts (`api.ts:3177-3187`).
const PATCH_FIELDS: [&str; 9] = [
    "description",
    "tags",
    "parameters",
    "visibility",
    "enabled",
    "source",
    "module_text",
    "dependencies",
    "replace",
];

/// The three `origin` spellings the toolbox page filters on (`api.ts:2844`).
const ORIGINS: [&str; 3] = ["catalogue", "discovered", "created"];

/// `GET {root}/sessions/{session_id}/tools` (`api.ts:2839-2873`).
///
/// The `enabled` filter is a strict boolean STRING (`:2848-2853`) and `origin` is a closed enum, both
/// refused before a row is built. The page carries the creation `budget` beside the paging meta, which
/// is why this route assembles its own body rather than reusing a store page.
pub async fn get_session_tools(ctx: &mut Ctx) -> ApiResult {
    ctx.ignore_body().await;

    let session_id = session_of(ctx);

    require_session(ctx, &session_id)?;

    let limit = ctx.limit()?;
    let cursor = ctx.cursor()?;

    let enabled = match api::param_of(&ctx.query, "enabled") {
        Some("true") => Some(true),
        Some("false") => Some(false),
        Some(_) => {
            return Err(ApiError::bad_request(
                "Query parameter \"enabled\" must be true or false.",
            ));
        }
        None => None,
    };

    let origin = api::enum_param(&ctx.query, "origin", &ORIGINS)?.map(origin_of);

    let store = store_of(ctx);
    let inner = store.lock();
    let state = inner
        .session(&session_id)
        .ok_or_else(|| store.unknown_session(&session_id))?;

    // `u64::MAX` asks the store for the WHOLE filtered collection, so the two filters this route owns
    // (`enabled`, `origin`) run before the slice and `next_cursor` describes the filtered collection.
    let (rows, _total) = store.session_tool_rows(state, &ctx.query, u64::MAX, 0);

    let budget = Store::tool_budget(state);

    let rows: Vec<contract::SessionToolSummary> = rows
        .into_iter()
        .filter(|row| {
            enabled.is_none_or(|wanted| row.enabled == wanted)
                && origin.is_none_or(|wanted| row.origin == wanted)
        })
        .collect();

    drop(inner);

    let total = rows.len();
    let slice = paging::slice_page(rows, cursor, limit, Some(total));

    let revision = ctx.revision("session_tools", Some(&session_id));
    let mut body = paging::page_slice_body(ctx.runtime.hub.epoch(), slice, revision, now_millis());

    if let Some(map) = body.as_object_mut() {
        map.insert(
            "budget".to_owned(),
            json!({ "used": budget.used, "limit": budget.limit }),
        );
    }

    Ok(api::with_revision(200, body, revision))
}

/// `POST {root}/sessions/{session_id}/tools` (`api.ts:3146-3171`): `201 {registration}`.
///
/// Registration goes through the SAME kernel the model's `toolCreate` uses, so validation, the
/// lifetime creation budget and immediate enablement are identical - and a registration compiles the
/// candidate and NEVER runs it.
pub async fn post_session_tool(ctx: &mut Ctx) -> ApiResult {
    let session_id = session_of(ctx);

    require_session(ctx, &session_id)?;

    let body = ctx.body_object().await?;

    api::require_body_fields(&body, &CREATE_FIELDS)?;

    // `api.ts:3163-3168`: this deployment registers with the kernel's own replace rule (a repeated
    // name IS the replace, `api.ts:3064-3095`), so an explicit replace-on-create flag is refused as
    // a capability rather than silently ignored - and the refusal runs BEFORE the body is decoded,
    // exactly where the TypeScript handler places it.
    if body.get("replace").and_then(Value::as_bool) == Some(true) {
        return Err(api::capability_denied(
            &format!(
                "POST {root}/sessions/{session_id}/tools with \"replace\"",
                root = contract::HARNESS_API_ROOT
            ),
            "an atomic replace-on-create registration",
        ));
    }

    require_create_tool_fields(&body)?;

    let request: contract::CreateSessionToolRequest = contract::decode_body(Value::Object(body))?;

    let tool_name = request.name.clone();
    let registration = mutate_tool(ctx, &session_id, move |state, host| {
        Store::create_session_tool(state, host, &request, None)
            .map(|registration| serde_json::to_value(registration).unwrap_or(Value::Null))
    })?;

    // THE FRAME (`api.ts:4839-4844`, the create arm of `registerSessionTool`): `{name, created}`, after
    // the counter and the document. A refused candidate throws above and never reaches this line, which
    // is the reference's own ordering and the reason a 400/409 posts nothing.
    publish_tool_update(
        ctx,
        &session_id,
        json!({
            "name": registration_name(&registration, &tool_name),
            "created": registration_created(&registration),
        }),
    );

    let revision = ctx.revision("session_tools", Some(&session_id));

    Ok(api::with_revision(
        201,
        json!({ "registration": registration }),
        revision,
    ))
}

/// `GET {root}/sessions/{session_id}/tools/{tool_id}` (`api.ts:2875-2886`).
///
/// Existence is decided by the ROW set (a catalogue name the session can see is addressable even
/// though it created nothing), and the detail adds the argument schema plus the `{scope, manual}`
/// gate. `json(200, response)` - TS stamps no header here (`:2885`).
pub async fn get_session_tool(ctx: &mut Ctx) -> ApiResult {
    ctx.ignore_body().await;

    let session_id = session_of(ctx);
    let name = ctx.param("tool_id").to_owned();

    require_session(ctx, &session_id)?;

    let store = store_of(ctx);
    let inner = store.lock();
    let state = inner
        .session(&session_id)
        .ok_or_else(|| store.unknown_session(&session_id))?;

    let detail = store.session_tool_detail(state, &name)?;

    drop(inner);

    plain(json!({ "tool": detail }))
}

/// `GET {root}/sessions/{session_id}/tools/{tool_id}/source` (`api.ts:2888-2902`).
///
/// The store's 404 is already the contract's sentence - `Tool "x" has no installed source revision in
/// session "y".` (`api.ts:2893-2896`) - and the response is the source object itself, not an envelope.
pub async fn get_session_tool_source(ctx: &mut Ctx) -> ApiResult {
    ctx.ignore_body().await;

    let session_id = session_of(ctx);
    let name = ctx.param("tool_id").to_owned();

    require_session(ctx, &session_id)?;

    let store = store_of(ctx);
    let inner = store.lock();
    let state = inner
        .session(&session_id)
        .ok_or_else(|| store.unknown_session(&session_id))?;

    let source = store.session_tool_source(state, &name)?;

    drop(inner);

    plain(serde_json::to_value(source).unwrap_or(Value::Null))
}

/// `PATCH {root}/sessions/{session_id}/tools/{tool_id}` (`api.ts:3173-3232`).
///
/// Two domain paths behind one verb: a patch that names ONLY `enabled` is the reversible discovery
/// gate, and one that names a declaration half goes through the registration kernel - which enables
/// the name at once, so a patch restating BOTH applies the gate AFTER the registration, because the
/// caller's `enabled` is the later, more specific instruction. The registration envelope stays the
/// answer either way.
pub async fn patch_session_tool(ctx: &mut Ctx) -> ApiResult {
    let session_id = session_of(ctx);
    let name = ctx.param("tool_id").to_owned();

    require_session(ctx, &session_id)?;

    let body = ctx.body_object().await?;

    api::require_body_fields(&body, &PATCH_FIELDS)?;

    if body.is_empty() {
        return Err(empty_patch());
    }

    // `api.ts:3191-3193`: the test is `typeof body.enabled !== 'boolean'`, so a stated `null` is
    // the SAME refusal as a string - it is not "absent".
    if let Some(enabled) = body.get("enabled")
        && !enabled.is_boolean()
    {
        return Err(ApiError::bad_request("\"enabled\" must be a boolean."));
    }

    // `api.ts:3009-3012` guards the update path with the same sentence: `body.tags !== undefined`
    // makes a stated `null` a refusal too, and a non-string member is refused before the candidate
    // reaches the registration kernel.
    if body.get("tags").is_some_and(|tags| !is_string_array(tags)) {
        return Err(ApiError::bad_request(
            "\"tags\" must be an array of strings.",
        ));
    }

    // `api.ts:3199-3203`: a patch whose only key is the gate is a runtime write, not a registration.
    if body.keys().all(|key| key == "enabled") {
        let enabled = body_enabled(&body).unwrap_or(false);

        return set_session_tool_enabled(ctx, &session_id, &name, enabled, true);
    }

    let request: contract::UpdateSessionToolRequest =
        contract::decode_body(Value::Object(Map::clone(&body)))?;

    let registration = mutate_tool(ctx, &session_id, {
        let name = name.clone();

        move |state, host| {
            Store::update_session_tool(state, host, &name, &request)
                .map(|registration| serde_json::to_value(registration).unwrap_or(Value::Null))
        }
    })?;

    // THE FRAME (`api.ts:4839-4844`, the update arm of `registerSessionTool`): ONE frame for this verb,
    // `{name, created}` — and it is published BEFORE the gate half runs, exactly as the reference publishes
    // inside `registerSessionTool` and only then applies `enabled` (`api.ts:4947` then `:4962-4980`). A
    // patch that restates BOTH therefore moves the toolbox counter twice and publishes ONCE: the combined
    // arm's own `bumpRevision('session_tools', ...)` at `:4977` carries no `publish` call, so a second
    // frame here would be a kind the reference never emits for this request.
    publish_tool_update(
        ctx,
        &session_id,
        json!({
            "name": registration_name(&registration, &name),
            "created": registration_created(&registration),
        }),
    );

    // A patch that restates both applies the gate after the registration (`api.ts:3207-3229`), and the
    // gate's own bump is the figure the header quotes.
    if let Some(enabled) = body_enabled(&body) {
        set_session_tool_enabled(ctx, &session_id, &name, enabled, false)?;
    }

    let revision = ctx.revision("session_tools", Some(&session_id));

    Ok(api::with_revision(
        200,
        json!({ "registration": registration }),
        revision,
    ))
}

/// `DELETE {root}/sessions/{session_id}/tools/{tool_id}` (`api.ts:3238-3309`).
///
/// Three refusals, kept distinct because they mean different things to a client: no such row -> 404;
/// a `protected` entry (a harness-owned control tool, or a name the frozen definition declares) -> 403
/// because it is not a user-level edit at all; a name this session merely INHERITS, with no
/// session-local registration -> 400 because there is nothing to remove (`:3245-3268`).
pub async fn delete_session_tool(ctx: &mut Ctx) -> ApiResult {
    let session_id = session_of(ctx);
    let name = ctx.param("tool_id").to_owned();

    require_session(ctx, &session_id)?;

    let row =
        tool_row(ctx, &session_id, &name).ok_or_else(|| missing_in("tool", &name, &session_id))?;

    if row.r#protected {
        return Err(ApiError::forbidden(format!(
            "Tool \"{name}\" is harness-owned in session \"{session_id}\"; a protected entry cannot be unregistered."
        )));
    }

    let installed = {
        let store = store_of(ctx);
        let inner = store.lock();

        inner
            .session(&session_id)
            .is_some_and(|state| state.created_tools.contains_key(&name))
    };

    if !installed && row.origin != SessionToolOrigin::Discovered {
        return Err(ApiError::bad_request(format!(
            "Tool \"{name}\" is inherited by session \"{session_id}\" and has no session-local registration to remove."
        )));
    }

    assert_idle_for_tool_mutation(
        ctx,
        &session_id,
        &format!(
            "DELETE {root}/sessions/{session_id}/tools/{name}",
            root = contract::HARNESS_API_ROOT
        ),
    )?;

    // The frame's name, taken BEFORE the write closure moves it: the reference's payload names the route's
    // own `name` figure (`api.ts:5085-5088`), not the receipt's.
    let tool_name = name.clone();
    let removed = mutate_tool(ctx, &session_id, move |state, host| {
        Store::delete_session_tool(state, host, &name)
            .map(|result| serde_json::to_value(result).unwrap_or(Value::Null))
    })?;

    let revision = ctx.revision("session_tools", Some(&session_id));

    // THE FRAME (`api.ts:5085-5088`): an unregister publishes `{name, removed: true}` — the shape that says
    // the name is GONE rather than switched off, which is the difference a warm lane acts on.
    publish_tool_update(
        ctx,
        &session_id,
        json!({ "name": tool_name, "removed": true }),
    );

    // `restored_inherited` is the store's honest `false` (the T27 disclosure, `api.ts:3296-3306`).
    Ok(api::with_revision(200, removed, revision))
}

/// `POST {root}/sessions/{session_id}/tools/{tool_id}/executions` (`api.ts:3315-3346`).
///
/// EVERY name resolves in this session's LIVE registry, so a replaced preset, a created tool and a
/// session-owned control tool all run the implementation that session actually holds. The store's
/// guard is RELEASED before the await - it is never held across one (`knowledge.md` "T3", rule 1) -
/// and a failed call is `200 {ok: false}`, never a 5xx.
pub async fn post_session_tool_execution(ctx: &mut Ctx) -> ApiResult {
    let session_id = session_of(ctx);
    let name = ctx.param("tool_id").to_owned();

    require_session(ctx, &session_id)?;

    let body = ctx.body_object().await?;

    api::require_body_fields(&body, &["parameters"])?;

    let store = store_of(ctx);

    // `api.ts:3322-3330`: an unknown name is a request failure, not tool data. The DETAIL read is the
    // authority on both the existence and the `{scope, manual}` gate, and its 404 is the contract's
    // `Unknown tool "x" in session "y".` (`store::tools::unknown_tool`).
    let gate = {
        let inner = store.lock();
        let state = inner
            .session(&session_id)
            .ok_or_else(|| store.unknown_session(&session_id))?;

        store.session_tool_detail(state, &name)?.execution
    };

    // This port's session surface declares every live entry manually callable
    // (`store/tools.rs:296-299`), so the refusal below is the case TS states and no other: a name the
    // gate closes answers `Tool "x" is not callable manually.` (`api.ts:3328-3330`).
    if !gate.is_some_and(|gate| gate.manual) {
        return Err(ApiError::forbidden(format!(
            "Tool \"{name}\" is not callable manually."
        )));
    }

    // `parameters` is optional; an absent field is an empty argument box, exactly like the global
    // route's (`api.ts:3335`, `api/tools.rs:132-138`).
    let parameters = body
        .get("parameters")
        .filter(|value| !value.is_null())
        .cloned()
        .unwrap_or_else(|| Value::Object(Map::new()));

    let started = now_millis();

    let call = {
        let inner = store.lock();
        let state = inner
            .session(&session_id)
            .ok_or_else(|| store.unknown_session(&session_id))?;

        // A manual mutation must not race a streaming run (`api.ts:3311-3313`; the store owns the
        // sentence, and `store::session_busy_error` is this port's single wording for that gate).
        if state.record.status == "running"
            || state.lanes.values().any(|lane| lane.active_turn.is_some())
        {
            return Err(store::session_busy_error(&session_id, "run a tool"));
        }

        store.tool_ctx(state, &name, parameters, &ids::new_request_id())
    };

    // THE MACHINE CHANNEL (T28/W14a — `toolText`'s API contract): `knowledge` is this crate's
    // one `toolText` tool, and the manual response keeps the FULL engine result (TS's
    // `successfulToolResult` bounds the tool's actual value; the transcript's prose is the
    // projection side the model path pays). The dispatch arm serves the model path, so this
    // route reads the door directly — the same gates the arm would run (a Manual call passes
    // the launch gates, the row has no required property, and the door owns its own unwrap and
    // `expects` ceiling) — and the measured span stays this route's own.
    if name == crate::tools::knowledge::NAME {
        let duration_ms = now_millis().saturating_sub(started);

        return Ok(api::json(
            200,
            match crate::tools::knowledge::manual(&call, &call.arguments) {
                Ok(machine) => {
                    let mut map = Map::new();

                    map.insert("ok".to_owned(), json!(true));
                    map.insert("result".to_owned(), machine);
                    map.insert("duration_ms".to_owned(), json!(duration_ms));

                    Value::Object(map)
                }
                Err(failure) => {
                    let message = failure.message().trim().to_string();

                    serde_json::to_value(contract::ToolCallFailure {
                        ok: false,
                        error: contract::HarnessErrorInfo {
                            message: if message.is_empty() {
                                format!("Tool \"{name}\" failed.")
                            } else {
                                message
                            },
                        },
                        duration_ms,
                    })
                    .unwrap_or(Value::Null)
                }
            },
        ));
    }

    let outcome = ctx.runtime.tools.execute(call).await;
    let duration_ms = now_millis().saturating_sub(started);

    let body = if outcome.ok {
        let mut map = Map::new();

        map.insert("ok".to_owned(), json!(true));
        map.insert("result".to_owned(), json!(outcome.content));

        // `panels`/`media` were peeled off the tool's branded envelope by the runtime, and an empty
        // list is TS's "absent" (`api.ts:596-601`).
        if let Some(panels) = outcome.panels.filter(|panels| !panels.is_null()) {
            map.insert("panels".to_owned(), panels);
        }

        if let Some(media) = outcome.media.filter(|media| !media.is_null()) {
            map.insert("media".to_owned(), media);
        }

        map.insert(
            "duration_ms".to_owned(),
            json!(duration_ms.max(outcome.duration_ms)),
        );

        Value::Object(map)
    } else {
        // A FAILED call reports the same sentence in `content` and `error` and the measured span
        // (`knowledge.md` "T4"); the wire contract carries `error`.
        let message = outcome.error.unwrap_or(outcome.content).trim().to_string();

        let failure = contract::ToolCallFailure {
            ok: false,
            error: contract::HarnessErrorInfo {
                message: if message.is_empty() {
                    format!("Tool \"{name}\" failed.")
                } else {
                    message
                },
            },
            duration_ms,
        };

        serde_json::to_value(failure).unwrap_or(Value::Null)
    };

    Ok(api::json(200, body))
}

// ---------------------------------------------------------------------------
// The shared write recipe
// ---------------------------------------------------------------------------

/// The store handle, spelled once so the three write verbs below read as domain calls.
type Store = store::Store;

/// Runs one toolbox mutation through the store's commit boundary: undo point, mutation, durable
/// write, ONE `session_tools` bump, then the rollback if the write failed (`api.ts:3097-3101` +
/// `:3103`).
///
/// WHY A CLOSURE: all three write verbs need the same guard choreography, and the borrow of the
/// session must END before `commit` serializes the whole store through that same guard.
fn mutate_tool<T>(ctx: &Ctx, session_id: &str, write: T) -> Result<Value, ApiError>
where
    T: FnOnce(&mut store::SessionState, &Store) -> HarnessResult<Value>,
{
    let store = store_of(ctx);
    let mut inner = store.lock();

    let before = {
        let state = inner
            .session(session_id)
            .ok_or_else(|| store.unknown_session(session_id))?;

        state.durable_record()
    };

    let value = {
        let state = inner
            .session_mut(session_id)
            .ok_or_else(|| store.unknown_session(session_id))?;

        write(state, store)?
    };

    let mut commit = CommitOutcome::default();

    commit
        .bumps
        .push(("session_tools".to_owned(), Some(session_id.to_owned())));

    if let Err(error) = store.commit(&inner, session_id, &mut commit) {
        store.rollback_state(&mut inner, session_id, &before);

        return Err(error);
    }

    Ok(value)
}

/// Publishes one toolbox change on the live hub: `publish('tool.registry_updated',
/// [{resource: 'session_tools', id}], payload)` (`api.ts:4686`, `:4841`, `:5085`).
///
/// WHY IT IS A SEPARATE STEP AND NOT PART OF [`mutate_tool`]: the reference publishes AFTER the durable
/// commit and after the counter bump (`bumpRevision` at `:4684`/`:4839`/`:5083`, then `publish` on the
/// next lines), which is the hub's standing rule that a publisher bumps first and publishing only reports
/// (`api-events.ts:302-306`, ported at `events.rs` and enforced by `Store::commit`). It also publishes
/// from ONE arm of the PATCH, never twice: a patch that restates the declaration AND the gate runs the
/// gate without a second frame (the reference's combined arm at `api.ts:4962-4980` bumps `session_tools`
/// and pushes tool state but calls no `publish`), so the payload — and only the payload — decides which
/// of the three shapes this becomes.
///
/// The kind is one of the two the `session` scope publishes
/// (`harness-stream.ts HARNESS_WS_SCOPE_PUBLISHES`, `stream/protocol::scope_publishes`), and its counter
/// set is `session_tools` (`protocol::kind_resources`). Payloads are the reference's three invalidation
/// receipts — `{name, enabled}`, `{name, created}`, `{name, removed: true}` — not the registration
/// envelope: the swagger's `WsUpdateToolRegistry` is PURE INVALIDATION with `additionalProperties: false`.
fn publish_tool_update(ctx: &Ctx, session_id: &str, payload: Value) {
    store_of(ctx).publish(
        "tool.registry_updated",
        &[("session_tools", Some(session_id))],
        session_id,
        None,
        None,
        payload,
    );
}

/// The `created` member of one registration envelope, which is what the reference puts in the frame next
/// to the name (`api.ts:4841-4844` reads `registered.created`). Absent reads as `false`: a replaced
/// registration and a gate change both state `created: false`.
fn registration_created(registration: &Value) -> bool {
    registration
        .get("created")
        .and_then(Value::as_bool)
        .unwrap_or(false)
}

/// The name the frame carries: the name the registration row reports, i.e. the trimmed name the kernel
/// installed (`api.ts:4841` uses the route's own `name` figure, which is the same string).
fn registration_name(registration: &Value, fallback: &str) -> String {
    registration
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or(fallback)
        .to_owned()
}

/// envelope a source update uses. A gate change never mints a source revision, so `source_revision`
/// restates the installed one and `created`/`replaced` are both false.
///
/// It is NOT `async`: `Ctx` is `Send` but not `Sync` (its body reader is a boxed `HttpBody`, which is
/// `Send` only), so an async helper holding `&Ctx` across an await would make the dispatcher's future
/// non-`Send` - the exact bound axum's `Handler` impl requires. Nothing here awaits.
///
/// `publish` says whether THIS call owns the frame. The `enabled`-only route does (`api.ts:4684-4688`
/// publishes `{name, enabled}`); the combined PATCH arm does NOT (`api.ts:4962-4980` bumps and reconciles
/// without publishing, because `registerSessionTool` already published this request's one frame).
fn set_session_tool_enabled(
    ctx: &Ctx,
    session_id: &str,
    name: &str,
    enabled: bool,
    publish: bool,
) -> ApiResult {
    tool_row(ctx, session_id, name).ok_or_else(|| missing_in("tool", name, session_id))?;

    // T6: there is NO 403 here and NO idle gate. The route's whole subject is the conversation's own
    // switch, and the kernel accepts EVERY registered name (`harness.ts::applyToolSwitch`): a
    // `visibility: "core"` declaration moves through the withheld set instead of a cap slot, so
    // switching `write` off is a reversible, per-conversation act. The row's `protected` figure is
    // the UNREGISTER axis and belongs to DELETE alone; consulting it here made a core row look
    // unclickable. A name that stopped being registered between the row read and this write is the
    // store's 404, which is the one remaining refusal this route can produce.
    let registration = mutate_tool(ctx, session_id, move |state, host| {
        Store::set_session_tool_enabled(state, host, name, enabled)
            .map(|registration| serde_json::to_value(registration).unwrap_or(Value::Null))
    })?;

    let revision = ctx.revision("session_tools", Some(session_id));

    // THE FRAME (`api.ts:4686-4689`): the switch is published AFTER the counter moved and the document
    // wrote, with the gate's own value. Only when this call is the verb itself — see the `publish` arm.
    if publish {
        publish_tool_update(ctx, session_id, json!({ "name": name, "enabled": enabled }));
    }

    Ok(api::with_revision(
        200,
        json!({ "registration": registration }),
        revision,
    ))
}

/// `assertIdleForToolMutation` (`api.ts:2909-2920`), sentence for sentence: the route names itself, and
/// the reason distinguishes "lanes are running" from "a run is in progress".
fn assert_idle_for_tool_mutation(ctx: &Ctx, session_id: &str, route: &str) -> Result<(), ApiError> {
    let store = store_of(ctx);
    let inner = store.lock();
    let state = inner
        .session(session_id)
        .ok_or_else(|| store.unknown_session(session_id))?;

    let active_lanes = state
        .lanes
        .values()
        .filter(|lane| lane.active_turn.is_some())
        .count();

    if state.record.status == "running" || active_lanes > 0 {
        let reason = if active_lanes > 0 {
            format!("{active_lanes} conversation lane(s) are running")
        } else {
            "a run is in progress".to_owned()
        };

        return Err(ApiError::conflict(format!(
            "{route} needs the session idle: {reason}. Stop or wait for the work in flight, then retry."
        )));
    }

    Ok(())
}

/// One toolbox row (`sessionToolRowsOf(record, context).find(..)`, `api.ts:2932` / `:3241`).
#[must_use]
fn tool_row(ctx: &Ctx, session_id: &str, name: &str) -> Option<contract::SessionToolSummary> {
    let store = store_of(ctx);
    let inner = store.lock();
    let state = inner.session(session_id)?;

    let (rows, _total) = store.session_tool_rows(state, &Query::new(), u64::MAX, 0);

    rows.into_iter().find(|row| row.tool.name == name)
}

/// The enum form of one `origin` filter value (`api::enum_param` already proved the spelling).
#[must_use]
fn origin_of(raw: &str) -> SessionToolOrigin {
    match raw {
        "discovered" => SessionToolOrigin::Discovered,
        "created" => SessionToolOrigin::Created,
        _ => SessionToolOrigin::Catalogue,
    }
}

/// The `enabled` member as the contract states it: absent is "no instruction about the gate".
#[must_use]
fn body_enabled(body: &Map<String, Value>) -> Option<bool> {
    body.get("enabled").and_then(Value::as_bool)
}

/// Whether a value is a JSON array whose every member is a string (`api.ts:3010`'s
/// `Array.isArray(tags) && tags.some(tag => typeof tag !== 'string')`, inverted).
#[must_use]
fn is_string_array(value: &Value) -> bool {
    value.is_array()
        && value
            .as_array()
            .is_some_and(|list| list.iter().all(Value::is_string))
}

/// The three create-mode presences `registerSessionTool` states BEFORE the candidate reaches the
/// kernel (`api.ts:3000-3018`), in that order, with the handler's own sentences: a missing field
/// must print `A created tool requires ...`, never serde's `missing field ...`.
///
/// `name` keeps TS's laxness (`String(body.name ?? '')`): absent, `null` and an empty string are
/// the refusals, while a non-string travels to the typed decode (TS coerces it and the kernel then
/// refuses the name grammar - the same 400 with a different sentence, and this port has no JS
/// `String()` semantics to copy). `description` is stricter, because that is what the handler
/// tests: `typeof body.description === 'string'`.
fn require_create_tool_fields(body: &Map<String, Value>) -> Result<(), ApiError> {
    // `String(body.name ?? '')` is the TypeScript test (`api.ts:3000-3002`): absent, `null` and an
    // EMPTY string are all the same refusal, while a non-string is coerced (this port lets the
    // typed decode answer for it, which is the same 400 with a different sentence).
    let name_absent = match body.get("name") {
        None | Some(Value::Null) => true,
        Some(Value::String(text)) => text.is_empty(),
        Some(_) => false,
    };

    if name_absent {
        return Err(ApiError::bad_request("A created tool requires a \"name\"."));
    }

    if !matches!(body.get("description"), Some(Value::String(_))) {
        return Err(ApiError::bad_request(
            "A created tool requires a \"description\".",
        ));
    }

    // Tags are REQUIRED on create: an untagged tool could never be discovered (`api.ts:3014-3017`).
    match body.get("tags") {
        None => Err(ApiError::bad_request("A created tool requires \"tags\".")),
        Some(tags) if is_string_array(tags) => Ok(()),
        Some(_) => Err(ApiError::bad_request(
            "\"tags\" must be an array of strings.",
        )),
    }
}
