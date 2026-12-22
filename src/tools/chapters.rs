//! `chapters` — the chapter-tracker wrapper door (W9a/T19).
//!
//! TypeScript origin: `engine/tools/runtime/chapters.tool.ts` — the schema (`:38-130`:
//! `action` enum, `id`, `title` ≤200, `summary` ≤4000, `content` ≤4000 (getOnly), `status`
//! enum planned/draft/complete, `order` ±1,000,000 sortable, `expects`, `mergeDisjoint`,
//! `offset`/`limit`, `where`), the entry's own throw (`:151-154`) and the routed call. The
//! wrapper is STATELESS (Decision E): the spec lives in `src/store/records.rs`
//! (`chapters_collection`, ported from `core/chapter.ts:39-70`), and the chapter-specific
//! behaviours are DECLARED there — `content` is `getOnly` (only `get` returns the body, and
//! `to_wrapper_result` moves it BESIDE the singular key: `{ chapter, content, counts }`),
//! `order` is the ascending sort key, `status`'s enum values are the count facets
//! (`{ total, planned, draft, complete }`).
//!
//! THE SEAM: `ctx.agent_runs` (`ports::AgentRuns::records`, keyed by this tool's wire name);
//! the identity reads the ctx (Decision L). A session-less call answers the entry's own throw.
//!
//! REGISTRATION: `visibility: Searchable`, `session_bound: true`, `listed: true`. The row left
//! `MISSING_CAPABILITY` in this wave, so `registration_of` answers Live.

use serde_json::Value;

use crate::ports::ToolExecCtx;
use crate::tools::result::ToolFailure;

/// `chapters.tool.ts:15` `CHAPTERS_NAME` — the one spelling, shared by the dispatch arm.
pub const NAME: &str = "chapters";

/// The baseline entry's own throw (`chapters.tool.ts:151-153`).
pub const NO_HARNESS_THROW: &str = "chapters requires the live harness reference.";

/// One `chapters` call: the wrapper over the session store's `chapters` collection.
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
