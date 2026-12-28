//! `threadSend` — the cross-thread chat door (W8b/T18).
//!
//! TypeScript origin: `engine/tools/runtime/threadSend.tool.ts` — the schema (`:103-127`:
//! `thread` and `message`, both string `minLength: 1`, `additionalProperties: false`), the
//! entry-side argument reads and the sender identity (`harness.ts:8688-8744` `threadSendFor`:
//! an empty target and a blank message are entry-side throws; the sender is runtime-derived,
//! never a parameter), and the delivery chain itself (`postThreadMessage`,
//! `harness.ts:8836-9209`, ported in `store::threads::thread_send`). This module is the DOOR,
//! and the door is thin on purpose: every gate reads the session's live state, which only the
//! store's `AgentRuns` handle can see (the posture `threadList`/`threadRead` keep).
//!
//! THE SEAM: `ctx.agent_runs` (`ports::AgentRuns::thread_send`). A session-less call answers the
//! entry's own throw verbatim (`threadSend.tool.ts:145-148`); a call with no conversation of its
//! own passes the empty string (the store's "no conversation" spelling), which is the HOST VIEW —
//! unscoped lineage, and the store resolves an unresolved sender name to the entry agent (the
//! `hostActor()` posture, `harness.ts:8708-8725`). The sender's BRANCH CLAIM rides `ctx.agent.branch`
//! (`ports::AgentIdentity::branch`, the W7b carrier of TS's `agentBranchOf(caller)`): the
//! sender-branch write gate and the attributed content read it, never a model argument.
//!
//! REGISTRATION (verified against the catalogue row, not edited): `visibility: Core`,
//! `session_bound: true`, `listed: false` (`catalogue::UNLISTED`). The row left
//! `MISSING_CAPABILITY` in this wave (`src/tools/mod.rs`), so `registration_of` answers Live; the
//! declaration side rides the thread group's core rule there.

use serde_json::Value;

use crate::ports::ToolExecCtx;
use crate::tools::result::ToolFailure;

/// `threadSend.tool.ts:11` `THREAD_SEND_NAME` — the one spelling, shared by the dispatch arm.
pub const NAME: &str = "threadSend";

/// The baseline entry's own throw (`threadSend.tool.ts:145-148`): the runtime reference is the
/// door's whole precondition, and a call with no session reads exactly this sentence.
pub const NO_HARNESS_THROW: &str = "threadSend requires the live harness reference.";

/// One `threadSend` call: the entry-side argument reads, then the delivery through the live
/// ledger handle.
///
/// # Errors
///
/// [`ToolFailure::Failed`] with [`NO_HARNESS_THROW`] when the call carries no session; the
/// entry-side argument throws (`harness.ts:8696-8702`: an empty target and a blank message);
/// or any refusal the store's ordered chain raises (its sentences are the reference's).
pub fn run(ctx: &ToolExecCtx, arguments: &Value) -> Result<Value, ToolFailure> {
    // The entry's own reads (`threadSendFor`, `harness.ts:8693-8702`): the target is TRIMMED
    // before the empty check (an address is whitespace-tolerant), the message is checked for a
    // blank body but delivered VERBATIM (the trim is the check, not the content).
    let target = arguments
        .get("thread")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or_default();

    if target.is_empty() {
        return Err(ToolFailure::Failed(
            "threadSend requires a non-empty target thread id.".to_owned(),
        ));
    }

    let message = arguments
        .get("message")
        .and_then(Value::as_str)
        .unwrap_or_default();

    if message.trim().is_empty() {
        return Err(ToolFailure::Failed(
            "threadSend requires a non-empty message.".to_owned(),
        ));
    }

    let Some(runs) = ctx.agent_runs.as_ref() else {
        return Err(ToolFailure::Failed(NO_HARNESS_THROW.to_owned()));
    };

    runs.thread_send_with_options(
        &ctx.thread_id,
        &ctx.agent.name,
        ctx.agent.branch.as_ref(),
        target,
        message,
        ctx.run_options.as_ref(),
    )
    .map_err(ToolFailure::Failed)
}
