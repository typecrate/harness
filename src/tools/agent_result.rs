//! `agentResult` — paged retrieval of one invocation's recorded answer (W6/T14).
//!
//! TypeScript origin: `src/engine/tools/runtime/agentResult.tool.ts` (the whole entry: schema
//! `:138-198` — required `agent`, optional `invocationId`/`message`/`offset`/`limit` with the
//! page bounds 4000/8000; the baseline entry's own throw `:216-220`; registration
//! `always`/`sessionBound: true`/`listed`). The SELECTOR it reaches is `agentResultFor`
//! (`engine/harness.ts:6254-6600`): explicit id resolved with the generation preference and
//! scoped to the named agent (a foreign id refuses NAMING the true owners, `:6225-6249`);
//! omitted id → newest TERMINAL record by `completedOrder` (completed first, else
//! failed/cancelled, `:6300-6334`); the `message` selector's three distinct refusals
//! (`:6189-6207`); paging with the strict-overshoot clamp note (`:6156-6157`); and the four
//! status envelopes (`empty`/`running`/`failed|cancelled`/`completed`). All of it — the ring
//! reads, the page arithmetic, the clamp note and every refusal sentence — lives in
//! `store::session` beside the ledger itself; this module is the DOOR, and the door is thin on
//! purpose: the selector reads the session's live ledger, which only the store's `AgentRuns`
//! handle can see.
//!
//! THE SEAM: `ctx.agent_runs` (`ports::AgentRuns`) — the `toolRequest`/`ctx.discovery` wiring.
//! A session-less call answers the entry's own throw verbatim (`agentResult.tool.ts:217-219`).
//!
//! THE LEAK BOUNDARY, restated because it is this door's contract: the answer rule reads the
//! RECORDED answer (and the recorded candidate texts) only — never transcript messages, tool
//! arguments or tool bodies (0020's boundary; a tool-bearing run's tool results stay in its
//! transcript, readable through `threadRead`, not here).
//!
//! THE CATALOGUE ROW'S FLAGS (verified, not edited): `session_bound: true`,
//! `visibility: Searchable`, listed, `Group::Core` — seeded, searchable, and its
//! `availability.hint` is the session-bound sentence (it left `MISSING_CAPABILITY` in this
//! wave: `tools/mod.rs`). The declared-schema gate runs in the dispatch arm BEFORE this body
//! (the T15-F4 pattern), so the bounds the schema advertises (minLength/minimum/maximum) are
//! enforced, never re-derived here.

use serde_json::Value;

use crate::ports::ToolExecCtx;
use crate::tools::result::ToolFailure;

/// `agentResult.tool.ts:5` `AGENT_RESULT_NAME` — the one spelling, shared by the dispatch arm.
pub const NAME: &str = "agentResult";

/// The baseline entry's own throw (`agentResult.tool.ts:217-219`): the registry is harness-owned
/// state, so a call with no live harness reference is refused with this sentence.
pub const NO_HARNESS_THROW: &str = "agentResult requires the live harness reference.";

/// One `agentResult` call: the selector over the session's ledger, through the live handle.
///
/// # Errors
///
/// [`ToolFailure::Failed`] with [`NO_HARNESS_THROW`] when the call carries no session, and the
/// selector's own refusal text otherwise — the unregistered-agent sentence, the foreign/unknown
/// id refusal (naming the true owners), or the `message`-selector refusal.
pub fn run(ctx: &ToolExecCtx, arguments: &Value) -> Result<Value, ToolFailure> {
    let Some(runs) = ctx.agent_runs.as_ref() else {
        return Err(ToolFailure::Failed(NO_HARNESS_THROW.to_owned()));
    };

    runs.result(arguments).map_err(ToolFailure::Failed)
}
