//! `threadList` — the roster door (W8/T17).
//!
//! TypeScript origin: `engine/tools/runtime/threadList.tool.ts` — the schema `{}` (`:56-60`), the
//! entry's own throw (`:87-90`) and the registration literal (`activation: 'threads'`,
//! `order: 270`, `listed: false`). The ROSTER it reaches is `threadRoster` + `modelThreadRosterOf`
//! (`harness.ts:8606-8677`), projected in `store::threads::model_thread_roster`; this module is
//! the DOOR, and the door is thin on purpose: the roster reads the session's live state, which
//! only the store's `AgentRuns` handle can see (the same posture `agentManage`/`agentResult`
//! keep — see `src/tools/agent_manage.rs`).
//!
//! THE SEAM: `ctx.agent_runs` (`ports::AgentRuns::thread_roster`). A session-less call answers
//! the entry's own throw verbatim; a call with no conversation of its own passes the empty string
//! (the store's "no conversation" spelling), which is the HOST VIEW — every row visible, `actOn`
//! absent.
//!
//! REGISTRATION (verified against the catalogue row, not edited): `visibility: Core`,
//! `session_bound: true`, `listed: false` (`catalogue::UNLISTED`), `parameters: {}`. The row left
//! `MISSING_CAPABILITY` in this wave (`src/tools/mod.rs`), so `registration_of` answers Live; the
//! declaration side rides the thread trio's core rule there. TS registers lazily on the first
//! createThread; every session of this build has conversations by the time a model asks (the
//! default conversations and the REST-created ones), so the lazy half is stated in `mod.rs` and
//! the per-request read needs no activation table.

use crate::ports::ToolExecCtx;
use crate::tools::result::ToolFailure;

/// `threadList.tool.ts:7` `THREAD_LIST_NAME` — the one spelling, shared by the dispatch arm.
pub const NAME: &str = "threadList";

/// The baseline entry's own throw (`threadList.tool.ts:87-90`): the roster is harness-owned
/// state, so a call with no live harness reference is refused with this sentence — the door's
/// whole refusal surface (the roster itself is total).
pub const NO_HARNESS_THROW: &str = "threadList requires the live harness reference.";

/// One `threadList` call: the session's roster, through the live ledger handle.
///
/// # Errors
///
/// [`ToolFailure::Failed`] with [`NO_HARNESS_THROW`] when the call carries no session. The
/// roster view itself is total — a session with no conversations answers `{threads: []}` (plus
/// `currentThreadId`/`actOn` when the caller has a thread).
pub fn run(ctx: &ToolExecCtx) -> Result<serde_json::Value, ToolFailure> {
    let Some(runs) = ctx.agent_runs.as_ref() else {
        return Err(ToolFailure::Failed(NO_HARNESS_THROW.to_owned()));
    };

    runs.thread_roster(&ctx.thread_id)
        .map_err(ToolFailure::Failed)
}
