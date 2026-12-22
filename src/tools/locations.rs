//! `locations` — the places wrapper door (W9a/T19).
//!
//! TypeScript origin: `engine/tools/runtime/locations.tool.ts` — the schema (`:35-114`:
//! `action` enum, `id`, `name` ≤200, `description` ≤4000, `notes` ≤4000, `expects`,
//! `mergeDisjoint`, `offset`/`limit`, `where`), the entry's own throw (`:135-138`) and the
//! routed call. The delta against `profiles.tool.ts` is exactly one field, `traits` — the
//! same delta the F1 audit measured between the two original store modules. The wrapper is
//! STATELESS (Decision E): the spec lives in `src/store/records.rs` (`locations_collection`,
//! ported from `core/location.ts:21-35`), and the `{ location, counts }` / `{ removed, counts }`
//! reshape in the engine's `to_wrapper_result`.
//!
//! THE SEAM: `ctx.agent_runs` (`ports::AgentRuns::records`, keyed by this tool's wire name);
//! the identity reads the ctx (Decision L). A session-less call answers the entry's own throw.
//!
//! REGISTRATION: `visibility: Searchable`, `session_bound: true`, `listed: true`. The row left
//! `MISSING_CAPABILITY` in this wave, so `registration_of` answers Live.

use serde_json::Value;

use crate::ports::ToolExecCtx;
use crate::tools::result::ToolFailure;

/// `locations.tool.ts:13` `LOCATIONS_NAME` — the one spelling, shared by the dispatch arm.
pub const NAME: &str = "locations";

/// The baseline entry's own throw (`locations.tool.ts:135-137`).
pub const NO_HARNESS_THROW: &str = "locations requires the live harness reference.";

/// One `locations` call: the wrapper over the session store's `locations` collection.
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
