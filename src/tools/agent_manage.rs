//! `agentManage` — the roster listing + result previews of the session's invocation ledger (W6/T14).
//!
//! TypeScript origin: `src/engine/tools/runtime/agentManage.tool.ts` (the whole entry: schema
//! `:94-98` — `{properties: {}, additionalProperties: false}`, no arguments by design; the
//! baseline entry's own throw `:116-120`; registration `always`/`sessionBound: true`/
//! `listed`). The VIEW it reaches is `agentManageView` (`engine/harness.ts:6084-6140`): every
//! configured agent appears — even with no results — each with `{name, rank, model,
//! invocationCount, results}` where `results` are the ≤5 newest previews (`invocationPreviewOf`,
//! `harness.ts:5845-5902`), plus the ring-wide `{totalResults, activeResults, hiddenResults,
//! truncated}` block. The ring math, the preview clip (200 chars, `truncated`/`contentLength`)
//! and the running-row `startedAt`/`ageMs` pair all live in `store::session` beside the ledger
//! itself — this module is the DOOR, and the door is thin on purpose: the computation reads the
//! session's live state, which only the store's `AgentRuns` handle can see.
//!
//! THE SEAM: `ctx.agent_runs` (`ports::AgentRuns`, the store's `SessionAgentRuns`) — the same
//! session-bound wiring `toolRequest` keeps for `ctx.discovery`. A GLOBAL/manual call with no
//! session answers the entry's own throw, verbatim, because that is what TS's standalone
//! `execute` does (`agentManage.tool.ts:117-119`).
//!
//! THE CATALOGUE ROW'S FLAGS (verified, not edited): `session_bound: true`,
//! `visibility: Searchable`, listed, `Group::Core` — so the row is seeded into a new session's
//! toolbox, offered through `toolRequest`, and its `availability.hint` is the session-bound
//! sentence (it left `MISSING_CAPABILITY` in this wave: `tools/mod.rs`).

use serde_json::Value;

use crate::ports::ToolExecCtx;
use crate::tools::result::ToolFailure;

/// `agentManage.tool.ts:13` `AGENT_MANAGE_NAME` — the one spelling, shared by the dispatch arm.
pub const NAME: &str = "agentManage";

/// The baseline entry's own throw (`agentManage.tool.ts:117-119`): the listing is harness-owned
/// state, so a call with no live harness reference is refused with this sentence — the door's
/// whole refusal surface (every other refusal is the ledger's own).
pub const NO_HARNESS_THROW: &str = "agentManage requires the live harness reference.";

/// One `agentManage` call: the session's roster view, through the live ledger handle.
///
/// # Errors
///
/// [`ToolFailure::Failed`] with [`NO_HARNESS_THROW`] when the call carries no session, and the
/// ledger's own refusal text otherwise (the view itself is total — an empty roster simply
/// lists every configured agent with `invocationCount: 0`).
pub fn run(ctx: &ToolExecCtx) -> Result<Value, ToolFailure> {
    let Some(runs) = ctx.agent_runs.as_ref() else {
        return Err(ToolFailure::Failed(NO_HARNESS_THROW.to_owned()));
    };

    runs.manage().map_err(ToolFailure::Failed)
}
