//! `tasks` — the task-list wrapper door (W9b/T20).
//!
//! TypeScript origin: `engine/tools/runtime/tasks.tool.ts` — `TASKS_NAME` (`:20`), the schema and
//! the batch-wrapper contract (`:67-200`: `tasks`/`remove`/`ids`/`expects`/`since`/`offset`/`limit`/
//! `afterId`/`where`/`mergeDisjoint`), the entry's own throw (`:222-224`: `context.harness ===
//! undefined` refuses) and the routed call (`:225`: `context.harness.runtime.executeRecords(
//! TASKS_NAME, context)` — Decision A, the ONE way a record tool writes). The ENGINE half is
//! `src/store/records.rs` (`tasks_collection`, core/task.ts:42-77's spec: `text` required ≤4000,
//! `completed` default false with the `{ total, completed, pending }` facet, `maxRecords` 200, the
//! 64 KiB page budget, the `batch` wrapper); this module is the DOOR, thin on purpose.
//!
//! WHY THIS DOOR EXISTED AS A PASS-THROUGH AND STOPPED: the row used to ride the legacy
//! action-board host (`ctx.task_host`, `StoreTaskHost`), a deliberate divergence the catalogue
//! header called the known tasks-runtime mismatch. The full-parity mandate (T20) reunified it: TS's
//! `tasks` TOOL is a record-engine door over the `tasks` COLLECTION, while the action routes and
//! the `actionRequest` tool ride the legacy action board — that half is untouched.
//!
//! THE SEAM: `ctx.agent_runs` (`ports::AgentRuns::records`, keyed by this tool's wire name) — the
//! same seam the `records`/`profiles`/`chapters`/`locations` doors ride. A session-less call
//! answers the entry's own throw verbatim. The identity reads the ctx (Decision L: attribution is
//! an immutable fact from the ToolContext, never from arguments); the store's empty spellings
//! ("unresolved" name, "no conversation" thread) become ABSENT, so an identity-less call writes
//! blind exactly like TS's direct `tool()` call.
//!
//! BARE SHAPE: none. Unlike `threadDelete`/`sleep`, this row declares MANY properties, so
//! `resolveToolParameters` hands the whole object over and dispatch's null allowance covers the
//! no-argument call — which IS the documented read ("Call with NO arguments (or {}) to read it",
//! tasks.tool.ts:61).
//!
//! REGISTRATION (verified against the catalogue row, not edited): `visibility: core` (Decision I —
//! the one store tool the demotion list keeps declared), `session_bound: true`, `listed: true`.
//! The row was already executable (through the host), so `MISSING_CAPABILITY` never named it and
//! this wave moves no registration state — only what a call rides.

use serde_json::Value;

use crate::ports::ToolExecCtx;
use crate::tools::result::ToolFailure;

/// `tasks.tool.ts:20` `TASKS_NAME` — the one spelling, shared by the dispatch arm.
pub const NAME: &str = "tasks";

/// The baseline entry's own throw (`tasks.tool.ts:223-224`): the engine is harness-owned
/// state, so a call with no live harness reference is refused with this sentence.
pub const NO_HARNESS_THROW: &str = "tasks requires the live harness reference.";

/// One `tasks` call: the batch wrapper over the session store's `tasks` collection.
///
/// # Errors
///
/// [`ToolFailure::Failed`] with [`NO_HARNESS_THROW`] when the call carries no session, or with
/// the engine's `code: message` refusal sentence (Decision O) when the call itself is refused.
pub fn run(ctx: &ToolExecCtx, arguments: &Value) -> Result<Value, ToolFailure> {
    let Some(runs) = ctx.agent_runs.as_ref() else {
        return Err(ToolFailure::Failed(NO_HARNESS_THROW.to_owned()));
    };

    // A no-argument call arrives as null and is the documented READ; every other shape
    // dispatch has already gated.
    let parameters = if arguments.is_null() {
        &serde_json::json!({})
    } else {
        arguments
    };

    runs.records(
        NAME,
        parameters,
        (!ctx.agent.name.is_empty()).then_some(ctx.agent.name.as_str()),
        (!ctx.thread_id.is_empty()).then_some(ctx.thread_id.as_str()),
    )
    .map_err(ToolFailure::Failed)
}
