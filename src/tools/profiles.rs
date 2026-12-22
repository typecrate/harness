//! `profiles` — the character/profile wrapper door (W9a/T19).
//!
//! TypeScript origin: `engine/tools/runtime/profiles.tool.ts` — the schema (`:36-122`:
//! `action` enum add/list/get/update/remove, `id`, `name` ≤200, `description` ≤4000,
//! `traits` ≤32×≤200, `notes` ≤4000, `expects`, `mergeDisjoint`, `offset`/`limit`, `where`),
//! the entry's own throw (`:143-146`) and the routed call
//! (`context.harness.runtime.executeRecords(PROFILES_NAME, context)`). The wrapper is
//! STATELESS (Decision E): the collection spec lives in `src/store/records.rs`
//! (`profiles_collection`, ported from `core/profile.ts:37-59`), the action mapping and the
//! `{ profile, counts }` / `{ removed, counts }` reshape in the engine's `to_collection_input`
//! / `to_wrapper_result`, and this module is only the DOOR.
//!
//! THE SEAM: `ctx.agent_runs` (`ports::AgentRuns::records`, keyed by this tool's wire name);
//! the identity reads the ctx (Decision L). A session-less call answers the entry's own throw.
//!
//! REGISTRATION: `visibility: Searchable` (Decision I / F14), `session_bound: true`,
//! `listed: true`. The row left `MISSING_CAPABILITY` in this wave, so `registration_of`
//! answers Live.

use serde_json::Value;

use crate::ports::ToolExecCtx;
use crate::tools::result::ToolFailure;

/// `profiles.tool.ts:14` `PROFILES_NAME` — the one spelling, shared by the dispatch arm.
pub const NAME: &str = "profiles";

/// The baseline entry's own throw (`profiles.tool.ts:143-145`).
pub const NO_HARNESS_THROW: &str = "profiles requires the live harness reference.";

/// One `profiles` call: the wrapper over the session store's `profiles` collection.
///
/// # Errors
///
/// [`ToolFailure::Failed`] with [`NO_HARNESS_THROW`] when the call carries no session, or
/// with the engine's `code: message` refusal sentence when the call itself is refused.
pub fn run(ctx: &ToolExecCtx, arguments: &Value) -> Result<Value, ToolFailure> {
    let Some(runs) = ctx.agent_runs.as_ref() else {
        return Err(ToolFailure::Failed(NO_HARNESS_THROW.to_owned()));
    };

    runs.records(
        NAME,
        arguments,
        (!ctx.agent.name.is_empty()).then_some(ctx.agent.name.as_str()),
        (!ctx.thread_id.is_empty()).then_some(ctx.thread_id.as_str()),
    )
    .map_err(ToolFailure::Failed)
}
