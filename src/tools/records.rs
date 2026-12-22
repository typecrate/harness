//! `records` — the unified session-store door (W9a/T19).
//!
//! TypeScript origin: `engine/tools/runtime/records.tool.ts` — the schema (`:52-372`:
//! `collection`, `entries`, `remove`, `ids`, `expects`, `since`, `offset`/`limit`/`afterId`,
//! `where`, `describe`, `mergeDisjoint`, `define`, `drop`), the entry's own throw
//! (`:396-399`: `context.harness === undefined` refuses), and the routed write
//! (`:396-399`: `context.harness.runtime.executeRecords(RECORDS_NAME, context)` — Decision A,
//! the ONE way a record tool writes). The ENGINE is `src/store/records.rs`; this module is
//! the DOOR, and the door is thin on purpose: the store reads and mutates the session's live
//! state, which only the store's `AgentRuns` handle can see (the posture `agentManage` and
//! the thread doors keep).
//!
//! THE SEAM: `ctx.agent_runs` (`ports::AgentRuns::records`, keyed by this tool's wire name).
//! A session-less call answers the entry's own throw verbatim. The identity is read from the
//! ctx — `ctx.agent.name` and `ctx.thread_id` (Decision L: attribution is an immutable fact
//! from the ToolContext, never from arguments); the store's empty spellings ("unresolved"
//! name, "no conversation" thread) become ABSENT, so an identity-less call writes blind
//! exactly like TS's direct `tool()` call.
//!
//! BARE SHAPE: none. Unlike `threadDelete`/`sleep`, this row declares MANY properties, so
//! `resolveToolParameters` hands the whole object over and dispatch's null allowance covers
//! the no-argument call — which IS the documented read (the list of defined collections,
//! records.ts:5013-5023).
//!
//! REGISTRATION (verified against the catalogue row, not edited): `visibility: Searchable`,
//! `session_bound: true`, `listed: true`. The row left `MISSING_CAPABILITY` in this wave
//! (`src/tools/mod.rs`), so `registration_of` answers Live and the searchable seed may spend
//! a cap slot on it.

use serde_json::Value;

use crate::ports::ToolExecCtx;
use crate::tools::result::ToolFailure;

/// `records.tool.ts:19` `RECORDS_NAME` — the one spelling, shared by the dispatch arm.
pub const NAME: &str = "records";

/// The baseline entry's own throw (`records.tool.ts:396-398`): the engine is harness-owned
/// state, so a call with no live harness reference is refused with this sentence.
pub const NO_HARNESS_THROW: &str = "records requires the live harness reference.";

/// One `records` call: the engine, through the live session handle.
///
/// # Errors
///
/// [`ToolFailure::Failed`] with [`NO_HARNESS_THROW`] when the call carries no session, or
/// with the engine's `code: message` refusal sentence (Decision O) when the call itself is
/// refused.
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
