//! `threadDelete` — the model-facing release of one finished conversation (W8b/T18).
//!
//! TypeScript origin: `engine/tools/runtime/threadDelete.tool.ts` — the schema (`:89-105`: ONE
//! property, `thread`, string `minLength: 1`), the dual argument shape (`:148-167`: the
//! single-property unwrap means the live call hands over the BARE id string, and the wrapper
//! object is still read for a hand-built context), and the ordered chain (`threadDeleteFor`,
//! `harness.ts:10212-10266` + `deleteThread`/`purgeThread`, `:9943-10057`, ported in
//! `store::threads::thread_delete`). This module is the DOOR, and the door is thin on purpose:
//! the soft delete reads and marks the session's live state, which only the store's `AgentRuns`
//! handle can see (the posture `threadList`/`threadRead` keep).
//!
//! THE SEAM: `ctx.agent_runs` (`ports::AgentRuns::thread_delete`). A session-less call answers the
//! entry's own throw verbatim (`threadDelete.tool.ts:143-147`). A call with no conversation of its
//! own passes the empty string — the HOST VIEW, which may release any terminal conversation. The
//! caller's BRANCH CLAIM rides `ctx.agent.branch` (the W7b carrier of TS's third argument, the
//! caller's BRAIN): the branch-write guard reads it FIRST, never a model argument.
//!
//! THE BARE-STRING UNWRAP is dispatch's (`src/tools/mod.rs`: the `sleep`/`toolCancel` precedent —
//! a single-property row's arguments arrive unwrapped to the bare value on BOTH the model path
//! and the direct `executeTool` path, so the carve-out wraps it back into the wrapper the gates
//! and this body read).
//!
//! REGISTRATION (verified against the catalogue row, not edited): `visibility: Core`,
//! `session_bound: true`, `listed: false` (`catalogue::UNLISTED` — the FIFTH withheld runtime
//! name, which this wave PORTED: the row is an `Entry`, a member of `UNLISTED`, and an execution
//! arm). The row is NOT in `MISSING_CAPABILITY`, so `registration_of` answers Live.

use serde_json::Value;

use crate::ports::ToolExecCtx;
use crate::tools::result::ToolFailure;

/// `threadDelete.tool.ts:72` `THREAD_DELETE_NAME` — the one spelling, shared by the dispatch arm.
pub const NAME: &str = "threadDelete";

/// The baseline entry's own throw (`threadDelete.tool.ts:143-147`): the runtime reference is the
/// door's whole precondition, and a call with no session reads exactly this sentence.
pub const NO_HARNESS_THROW: &str = "threadDelete requires the live harness reference.";

/// The entry-side argument throw (`threadDelete.tool.ts:165-167`): `thread` is the model's ONLY
/// argument and unlike `threadRead` there is no honest fallback — defaulting to the caller's own
/// thread would aim the delete at the conversation the caller is running in, which the runtime
/// refuses anyway, so an absent, blank or whitespace-only id is this sentence.
pub const NEEDS_THREAD_THROW: &str =
    "threadDelete needs a thread: pass \"thread\" (see threadList).";

/// One `threadDelete` call: the entry-side argument read, then the release through the live
/// ledger handle.
///
/// # Errors
///
/// [`ToolFailure::Failed`] with [`NO_HARNESS_THROW`] when the call carries no session,
/// [`NEEDS_THREAD_THROW`] for an absent/blank target, or any refusal the store's ordered chain
/// raises (its sentences are the reference's).
pub fn run(ctx: &ToolExecCtx, arguments: &Value) -> Result<Value, ToolFailure> {
    // The dual read (`threadDelete.tool.ts:161-163`): the dispatch unwrap guarantees the wrapper
    // shape by the time this runs; the raw-string and wrapper-object forms are read here too so
    // a hand-built context keeps working.
    let wrapped = if arguments.is_object() {
        arguments.get("thread")
    } else {
        Some(arguments)
    };

    let target = wrapped
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or_default();

    if target.is_empty() {
        return Err(ToolFailure::Failed(NEEDS_THREAD_THROW.to_owned()));
    }

    let Some(runs) = ctx.agent_runs.as_ref() else {
        return Err(ToolFailure::Failed(NO_HARNESS_THROW.to_owned()));
    };

    runs.thread_delete(&ctx.thread_id, target, ctx.agent.branch.as_ref())
        .map_err(ToolFailure::Failed)
}
