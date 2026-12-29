//! Cross-stage seams: the traits the persistent data plane defines and the later stages
//! implement or consume.
//!
//! WHY THESE LIVE IN THE DATA PLANE
//! --------------------------------
//! The session store, the turn executor, the tool runtime and the HTTP layer all need the same
//! handful of seams, and none of them may own the others: the store must be able to run a turn
//! without importing the agent runtime, a tool must be able to ask the host for an action without
//! importing the HTTP layer, and the stream layer must be able to ask "does this id exist" without
//! importing the store's internals. Each seam is therefore one trait plus the context struct it is
//! called with, declared here, where both sides can see it.
//!
//! The signatures are contractual, not incidental: workers in the next stages implement and call
//! exactly these.
//!
//! TypeScript origins
//! ------------------
//!   * `TurnInput` / `TurnOutcome` - `src/server/harnesses/toolbox.ts` (what a harness run is
//!     seeded with) plus the `Harness.run` loop in `src/harness.ts:3800+`;
//!   * `ToolRuntime` - `src/harness.ts`'s `tools` / `toolDeclarations` / `toolRequest` surface and
//!     `src/tools/catalogue.ts`'s entries;
//!   * `ActionHost` - `src/core/action.ts` + `src/server/api.ts`'s pending-action resolution (the
//!     host answers an `actionRequest` the model raised);
//!   * `TaskHost` - `src/core/task.ts` (the session-shared todo list a `task` call mutates);
//!   * `StreamExists` - `src/server/stream/mount.ts`'s subscription validity checks, which answer
//!     "is this id still here" without pulling a session into memory;
//!   * `Projector` / `ProjectorFactory` - `src/server/turn-projector.ts`'s `TurnProjector`, which
//!     the store folds every recorded event through (`sessions.ts:7107-7150`);
//!   * `Query` - the parsed query string every paged route reads (`api.ts:482-488` `paramOf`).

use std::path::PathBuf;
use std::sync::Arc;

use futures_util::future::BoxFuture;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio_util::sync::CancellationToken;

use crate::contract;

/// Which tools one session's agents may see and call
/// (`src/harness.ts`'s registration/enablement state, projected for a runtime call).
///
/// Four lists rather than one set because the rules differ: `enabled` are the names declared to
/// the model on this request, `declared` are the names the harness registered at startup,
/// `created` are the names this session authored at runtime (`toolCreate`), and `subagents` are
/// the delegation targets. A runtime that collapsed them could not answer the catalogue's
/// `declared` / `enabled` flags (`harness-api.ts:1023-1035`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ToolPolicy {
    pub enabled: Vec<String>,
    pub declared: Vec<String>,
    pub created: Vec<String>,
    pub subagents: Vec<String>,
    /// THE CONVERSATION'S SWITCHES (`harness.ts` `withheldTools`).
    ///
    /// A runtime that only unions `declared`/`enabled`/`created` cannot drop a core declaration the
    /// user switched off: the core rule is a CONFIGURATION gate, and the switch is session state the
    /// registry does not own. This list is the registry's one read of that decision, which is what
    /// makes a withheld core row disappear from the very next request with no rebuild.
    pub withheld: Vec<String>,
}

/// THE CALLER'S AGENT IDENTITY (W6, the seam W7's `delegate`/`threadSend`/`threadFork` consume).
///
/// TypeScript origin: `ToolContext.agent`'s brain (`src/engine/types/index.ts` — `name`,
/// `rankOf(brain)`, `brain.model()`). The store RESOLVES the trio at turn claim
/// (`store/turns.rs build_input`: the thread's own agent binding, else the definition's entry
/// agent; rank through `read::session_agent_rank`; model through `read::agent_model`) and the
/// turn loop flows it onto [`ToolExecCtx`] beside the thread id and the run depth.
///
/// THE DEFAULT IS "UNRESOLVED", and the two halves say so honestly: an empty name (the turn
/// loop's [`crate::turn::PRIMARY_AGENT`] fallback stands in for events and the ledger) and
/// [`contract::LOWEST_AGENT_RANK`] — a caller nothing ranked has no authority, never the
/// highest letter the `Default` derive would hand out. A tool that ignores identity never
/// reads this struct; W7's doors read `name` (the brief's owner), `rank` (the delegation
/// arithmetic `contract::is_lower_rank` needs) and `model` (the child's baseline).
#[derive(Clone, Debug)]
pub struct AgentIdentity {
    /// The agent name, as the session binds it. Empty means "unresolved" (a bare executor
    /// test with no session); the reader applies its own default (`PRIMARY_AGENT`).
    pub name: String,
    /// The authority letter the session's rank ladder resolves for this agent.
    pub rank: contract::AgentRank,
    /// The model this agent runs with (the `read::agent_model` ladder's answer).
    pub model: String,
    /// THE ANCESTRY CHAIN (W7): the agents of the runs ABOVE this one, oldest first — the
    /// Rust spelling of TS's `RunState.lineage` (`runAgent`'s `ancestors = parent?.lineage`).
    /// A root run carries NONE; a delegation child carries its caller's chain plus nothing
    /// of its own (the child's own name joins the chain only in ITS children's copies).
    /// The `delegate` door's cycle guard reads it (`harness.ts:18776-18780`: the target must
    /// not already be in the chain) and the depth ceiling reads the chain's length.
    pub lineage: Vec<String>,
    /// THE BRANCH CLAIM (W7b): `Some` exactly when this identity belongs to a `threadFork`
    /// BRANCH run — the Rust carrier of TS's `agentBranchOf(caller)` branch metadata
    /// (`engine/core/branch.ts:137`). The three write doors (`delegate` here; `threadSend`/
    /// `threadDelete` in W8) read it for the branch-write refusal (`harness.ts:7103-7110`:
    /// a branch may not write into the conversation that forked it unless the fork passed
    /// `allowFamilyWrites: true`). A root run and a delegated child carry NONE.
    pub branch: Option<BranchClaim>,
}

/// THE BRANCH CLAIM (`AgentIdentity::branch`, W7b): the identity facts a branch run's tool
/// contexts carry about the branch they run inside — TS's `agentBranchOf(brain)` plus the
/// branch record's opt-in flag and owner linkage (`harness.ts:9495-9560`). The delegate
/// door's FIRST gate reads it (`branchWriteRefusalFor`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BranchClaim {
    /// The branch id — the `branch-N` string that doubles as the invocation id and the
    /// `threadRead` address.
    pub branch_id: String,
    /// The fork's `allowFamilyWrites: true` opt-in, recorded at creation (`harness.ts:14601-14603`:
    /// strictly `=== true`; absence is `false`).
    pub allow_family_writes: bool,
    /// The persistent conversation the branch forked from (`HarnessBranchSummary.threadId`):
    /// what the refusal sentence names. Absent for a threadless requester.
    pub owner_thread_id: Option<String>,
    /// The branch is still RUNNING — the refusal's third condition (`harness.ts:9551`: a
    /// terminal branch has no run to speak through). Stamped `true` at seed time; the claim
    /// only ever rides a live branch run.
    pub running: bool,
}

impl Default for AgentIdentity {
    /// Unresolved: empty name, LOWEST rank, no model, no ancestry, no branch claim. See the struct note.
    fn default() -> Self {
        Self {
            name: String::new(),
            rank: contract::LOWEST_AGENT_RANK,
            model: String::new(),
            lineage: Vec::new(),
            branch: None,
        }
    }
}

/// THE NESTED-RUN SEED (W7): what a delegated child's [`TurnInput`] carries BEYIDES the
/// prompt, so the child's own turn loop registers its ledger row under the RIGHT kind and
/// the RIGHT identity, and its tool contexts state the ancestry and depth TS's `RunState`
/// would (`harness.ts:18689+ runAgent`'s parameters). `None` is the root-run posture: the
/// turn loop mints a [`contract::AgentRunKind::Root`] row under a fresh uuid, exactly as
/// before W7.
///
/// The [`AgentRunStart`](crate::ports::AgentRunStart) parent pair is threaded onto the
/// child's ledger row (`parentCallId`/`parentScope`, TS's record fields), and the child's
/// [`ToolExecCtx::run_depth`](crate::ports::ToolExecCtx) reads `depth`.
#[derive(Clone, Debug)]
pub struct RunSeed {
    /// The invocation id the child's ledger row carries — minted by the HOST (the W7
    /// identity carrier: the child writes its own id out through the seed, so the delegating
    /// door addresses its record instead of guessing one).
    pub invocation_id: String,
    /// What the child IS on the ledger (`AgentRunKind::Delegation` / `Fork`).
    pub kind: AgentRunKind,
    /// The parent tool call's id and scheduler scope (the ledger record's `parentCallId` /
    /// `parentScope` pair — a call id is unique only within one run, so the pair is what
    /// identifies the child exactly).
    pub parent_call_id: Option<String>,
    pub parent_scope: Option<String>,
    /// The ancestry chain the child's own contexts carry (its caller's chain plus the
    /// caller's name — [`AgentIdentity::lineage`]).
    pub lineage: Vec<String>,
    /// The child's run depth (the caller's depth plus one; TS's `(parent?.depth ?? 0) + 1`).
    pub depth: u32,
    /// THE CHILD'S TOOL ALLOWLIST (`scope.tools`, `harness.ts` `toolScope`): `None` is the
    /// historical unrestricted child. The child's launch round gates every call against it
    /// (`harness.ts:13338-13341`) and its declarations are filtered through it
    /// (`harness.ts:4723-4735`); `toolRequest` always survives (the escape hatch,
    /// `isScopeEscapeHatch`).
    pub tool_scope: Option<Vec<String>>,
    /// The per-child turn bound (`maxTurns`, `harness.ts` `RunState.maxTurns`): `None` means
    /// "inherit the harness-wide bound". The claim path floors the run's iteration budget
    /// with it — it can only LOWER what the child may do.
    pub max_turns: Option<u64>,
    /// THE LINKED SIGNAL (W7, `harness.ts:7388` `linkSignals(caller, timeout)`): the host's
    /// child token. The claim path mints the run's cancellation token as a CHILD of it, so the
    /// `toolCancel` cascade (the calling task's token) and the timeout watcher both reach the
    /// child run through one link. `None` is the root-run posture (a fresh token).
    pub link: Option<CancellationToken>,
    /// THE BRANCH CLAIM (W7b): `Some` for a `threadFork` branch run — the branch identity the
    /// turn loop stamps onto `AgentIdentity::branch` at claim (`build_input`), which is what the
    /// branch's own `delegate` door reads for the branch-write refusal. `None` everywhere else.
    pub branch: Option<BranchClaim>,
}

/// What one invocation IS on the ledger (`AgentInvocationKind`, `types/index.ts:5798`).
///
/// W6 writes [`AgentRunKind::Root`] only — every run this port starts is the session's own
/// root flow. W7's delegation/fork records join with `Delegation`/`Fork`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AgentRunKind {
    /// The session's own root run (this build's only writer today).
    #[default]
    Root,
    /// A `delegate` child (W7).
    Delegation,
    /// A `threadFork` branch (W7/W8).
    Fork,
    /// An automatic answer run (TS's `autoanswer`).
    Autoanswer,
}

/// One invocation's ledger status (`AgentInvocationRecord.status`, the runtime half of
/// `types/index.ts`). TS's durable snapshot excludes `Running` by construction — an unfinished
/// run has no answer yet — and this port keeps that split: only terminal rows persist.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AgentRunStatus {
    /// Started, not settled. Never evicted by the retention policy, never snapshotted.
    #[default]
    Running,
    /// Answered. `content` + `answerMessageIndex`/`answerCandidates` are this row's alone.
    Completed,
    /// Ended without answering, with an error. `partialContent` is its forensic text.
    Failed,
    /// Ended without answering by cancellation — the same forensic pair as `Failed`.
    Cancelled,
}

/// One substantive tool-free turn a completed run produced BESIDES its answer
/// (`HarnessAnswerCandidate`, `types/index.ts:5764-5779`): the address, the captured text,
/// and the flag that says the capture cap (not the run) cut it. `content` is capped at
/// [`crate::store::session::AGENT_ANSWER_CANDIDATE_CHARS`] UTF-16 units at capture.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentAnswerCandidate {
    /// 0-based index of the turn within the run's own committed transcript.
    pub message_index: u64,
    /// The committed text, verbatim, cut at the capture cap when it ran over.
    pub content: String,
    /// True when the CAP cut this text (stored content is a prefix of the committed message).
    pub truncated: bool,
}

/// A bounded tool tally on a stopped run's record (`HarnessToolActivity`,
/// `types/index.ts:1800-1832`): counts and tool NAMES only — never arguments or result
/// bodies. `by_name` is omitted when the run registered no calls (absence is the fact).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentToolActivity {
    /// Calls that became scheduled work (a refused call never counts).
    pub calls: u64,
    /// Of those, how many reached a terminal state and had the outcome handled.
    pub settled: u64,
    /// The busiest names (`TOOL_ACTIVITY_NAME_CAP` = 8), calls descending, name ascending.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub by_name: Vec<AgentToolName>,
    /// True when the cap closed `by_name` (a top-N, not an inventory).
    pub truncated: bool,
}

/// One name/count pair of an [`AgentToolActivity`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentToolName {
    pub name: String,
    pub calls: u64,
}

/// What [`AgentLedger::register`] needs at run start (`registerInvocation`,
/// `engine/harness.ts:5573-5605`): the minted invocation id, the caller's resolved identity,
/// the kind, the start stamp and (when the run owns one) the thread.
#[derive(Clone, Debug)]
pub struct AgentRunStart {
    pub invocation_id: String,
    pub agent: String,
    pub rank: contract::AgentRank,
    pub kind: AgentRunKind,
    /// Epoch milliseconds, read from the run's own clock (`RunBoard::now_ms`).
    pub started_at: u64,
    pub thread_id: Option<String>,
    /// THE PARENT CALL'S IDENTITY (W7, `AgentInvocationRecord.parentCallId`/`parentScope`):
    /// set on a delegated/fork child's row by the turn loop's seed, absent on a root row.
    /// It is what lets the delegation find ITS OWN record while a sibling delegation to the
    /// same agent is in flight.
    pub parent_call_id: Option<String>,
    pub parent_scope: Option<String>,
}

/// What [`AgentLedger::finish`] carries at terminalization. ONE struct rather than an enum
/// per status because every arm reads most of the same fields: `status` picks the terminal
/// row (`Completed` / `Failed` / `Cancelled`), `content` is the completed answer, and the
/// forensic pair (`error`/`partial_content`/`cancelled_at_message`) belongs to the two
/// unfinished statuses exactly as TS's `finishInvocation` writes them.
#[derive(Clone, Debug, Default)]
pub struct AgentRunOutcome {
    /// The terminal status the caller settled on (`Running` is never a finish).
    pub status: AgentRunStatus,
    /// The completed answer text (empty on an unfinished run, which keeps its text in
    /// `partial_content`).
    pub content: String,
    pub error: Option<String>,
    /// The last assistant text the unfinished run committed (absent when it said nothing).
    pub partial_content: Option<String>,
    /// Assistant turns the unfinished run had committed (absent when it committed none).
    pub cancelled_at_message: Option<u64>,
    /// 0-based index of the answer message within the run's own committed transcript
    /// (completed rows only).
    pub answer_message_index: Option<u64>,
    /// The run's substantive tool-free turns besides the answer, oldest first, ≤4
    /// (completed rows only; empty means the row omits the key).
    pub answer_candidates: Vec<AgentAnswerCandidate>,
    /// Raw tally inputs; the ledger projects the capped [`AgentToolActivity`] itself.
    pub tool_calls: u64,
    pub tool_settled: u64,
    pub tool_names: Vec<(String, u64)>,
    pub duration_ms: u64,
}

/// THE READ HALF OF THE INVOCATION LEDGER — `harness.runtime.agentManage()` /
/// `harness.runtime.agentResult()` (`engine/harness.ts:6084-6600`), reached from the two
/// catalogue doors through [`ToolExecCtx::agent_runs`].
///
/// A TRAIT RATHER THAN A STORE TYPE because the tool runtime must not import the store, and
/// a test may script one — the same posture [`ToolDiscovery`] keeps. The store implements it
/// over the session it names (`store::session::SessionAgentRuns`), under its lock.
///
/// Both answers are the TS shapes verbatim: `manage` the `agentManageView` document (roster +
/// ring math), `result` the `agentResultFor` envelope (all four status shapes + the selector
/// refusals). `Err` is the refusal text a FAILED tool result reports (TS's `HarnessError`).
pub trait AgentRuns: Send + Sync {
    /// The `agentManage` listing: every configured agent plus the ring-wide counters.
    fn manage(&self) -> Result<Value, String>;

    /// One `agentResult` read. `parameters` is the model's parsed argument object.
    fn result(&self, parameters: &Value) -> Result<Value, String>;

    /// W8: the `threadList` roster for ONE caller thread (`store::threads::model_thread_roster`).
    /// `caller` is the store's "no conversation" spelling when the calling run has no thread.
    /// The default is the entry's own throw - a scripted double carries no session to roster, and
    /// the honest answer is the sentence the door itself throws with.
    fn thread_roster(&self, _caller: &str) -> Result<Value, String> {
        Err("threadList requires the live harness reference.".to_owned())
    }

    /// W8: one `threadRead` read - `address` (id or label), `caller` (the lineage the inactive
    /// gate consults) and the model's parsed argument object; the answer is
    /// `store::threads::read_thread_transcript`'s document. Same default posture as
    /// [`Self::thread_roster`].
    fn thread_read(
        &self,
        _address: &str,
        _caller: &str,
        _parameters: &Value,
    ) -> Result<Value, String> {
        Err("threadRead requires the live harness reference.".to_owned())
    }

    /// W8b: one `threadSend` delivery (`postThreadMessage`, `harness.ts:8836-9209`). `caller` is
    /// the sender's persistent thread (the store's "no conversation" spelling for the host view),
    /// `sender_agent` the runtime-derived sender identity (empty means "unresolved" - the store
    /// applies its entry-agent default, the `hostActor()` posture), `branch` the sender's branch
    /// claim when the calling run is a `threadFork` branch (the sender-branch write gate and the
    /// attributed content read it), `target` the address (id or label) and `message` the body.
    /// The answer is the receipt document (`{threadId, delivered, sender, senderThreadId?, note?}`);
    /// `Err` is the refusal sentence a FAILED tool result reports. Same default posture as
    /// [`Self::thread_roster`].
    fn thread_send(
        &self,
        _caller: &str,
        _sender_agent: &str,
        _branch: Option<&BranchClaim>,
        _target: &str,
        _message: &str,
    ) -> Result<Value, String> {
        Err("threadSend requires the live harness reference.".to_owned())
    }

    /// Option-carrying twin of [`Self::thread_send`]. Existing scripted runtimes keep the old
    /// method; the store override forwards the caller's immutable run carrier to a dormant child.
    fn thread_send_with_options(
        &self,
        caller: &str,
        sender_agent: &str,
        branch: Option<&BranchClaim>,
        target: &str,
        message: &str,
        run_options: Option<&contract::RunOptions>,
    ) -> Result<Value, String> {
        // A legacy custom runtime cannot persist an immutable host snapshot on a dormant child.
        // Refuse that carrier explicitly instead of silently executing without its remote tools.
        if run_options.is_some() {
            return Err(
                "threadSend run options require an option-aware AgentRuns implementation."
                    .to_owned(),
            );
        }

        self.thread_send(caller, sender_agent, branch, target, message)
    }

    /// W8b: one `threadDelete` release (`threadDeleteFor` + `deleteThread`, `harness.ts:10212+`
    /// and `:9943+`). `caller` scopes the door (the "no conversation" spelling is the HOST view,
    /// which may release any terminal conversation), `target` the address (id or label), `branch`
    /// the caller's branch claim (the branch-write guard reads it FIRST). The answer is the
    /// receipt document (`{deleted, removedThreadIds, removedInvocationIds, removedBranchIds}`);
    /// `Err` is the refusal sentence. Same default posture as [`Self::thread_roster`].
    fn thread_delete(
        &self,
        _caller: &str,
        _target: &str,
        _branch: Option<&BranchClaim>,
    ) -> Result<Value, String> {
        Err("threadDelete requires the live harness reference.".to_owned())
    }

    /// W9a: one RECORD-ENGINE call — the four session-store doors (`records`, `profiles`,
    /// `chapters`, `locations`) share this one method, keyed by the tool's wire name.
    /// `parameters` is the model's parsed argument object; `by`/`thread_id` are the ctx
    /// identity (the W6 seam — Decision L reads them, never arguments). The answer is the
    /// delivered envelope; `Err` is the refusal sentence a FAILED tool result reports (the
    /// engine's `code: message`, records.ts:343-351). The default is each entry's own
    /// "requires the live harness reference" throw — a scripted double carries no session,
    /// and the honest answer is the sentence the door itself throws with.
    fn records(
        &self,
        tool: &str,
        _parameters: &Value,
        _by: Option<&str>,
        _thread_id: Option<&str>,
    ) -> Result<Value, String> {
        Err(format!("{tool} requires the live harness reference."))
    }

    /// W10: one KNOWLEDGE call — the deployment-scoped article base (`store::knowledge`), reached
    /// through the SAME handle the record doors ride. `parameters` is the door-normalized operation
    /// (the unwrap and the default-to-`list` are the DOOR's; the engine reads them verbatim). The
    /// answer is the engine's FULL result — the door projects it (TS's `toolText` split); `Err` is
    /// the engine's `code: message` refusal. The default is the entry's own no-seam throw: a
    /// scripted double carries no base, and the honest answer is the sentence the door itself
    /// throws with (the W9a `records` default's posture, verbatim shape).
    fn knowledge(&self, _parameters: &Value) -> Result<Value, String> {
        Err("knowledge requires a knowledge base, and this harness has none (no Harness.knowledge seam).".to_owned())
    }

    /// Option-carrying knowledge call. The owner is trusted host attribution, never an operation
    /// field. Legacy runtimes fail explicitly when it is present rather than dropping story ownership.
    fn knowledge_with_options(
        &self,
        parameters: &Value,
        knowledge_owner: Option<&str>,
    ) -> Result<Value, String> {
        if knowledge_owner.is_some() {
            return Err(
                "knowledge run options require an option-aware AgentRuns implementation."
                    .to_owned(),
            );
        }

        self.knowledge(parameters)
    }

    /// Issue 0019's CHILD PROBE (`delegatedRecordOf`, `harness.ts:12938-12941`): the child row
    /// a `(parent scope, parent call)` pair stamps — `(invocation id, conversation)`, RUNNING
    /// rows INCLUDED (a door may close while the child still runs; AC1 puts the content's
    /// source of truth in the ledger, not in a second store of answer text). `None` is "this
    /// call started no child" — the probe that tells an owed account from an ordinary dropped
    /// tool. The default is the bare-executor posture: no ledger, nothing owed.
    fn owed_child(
        &self,
        parent_scope: &str,
        parent_call_id: &str,
    ) -> Option<(String, Option<String>)> {
        let _ = (parent_scope, parent_call_id);
        None
    }

    /// Issue 0019's PAYMENT-TIME ACCOUNT (`owedAccountOf`, `harness.ts:13009-13060`): the
    /// ledger row the debt points at — value first (the row carrying `invocation_id`), the
    /// `(parent scope, parent call)` pair as fallback — and the delegate envelope the live
    /// delivery would have inserted, rebuilt from the settled row at the default page width.
    /// `None` means "nothing to report": the row is gone, the child is STILL running (its own
    /// delivery answers the call when it lands), or a cancelled child produced no text (its
    /// "account" would rewrite the clean rollback a cancelled run leaves behind). The default
    /// is the bare-executor posture: nothing is owed.
    fn owed_account(
        &self,
        invocation_id: &str,
        parent_scope: &str,
        parent_call_id: &str,
    ) -> Option<String> {
        let _ = (invocation_id, parent_scope, parent_call_id);
        None
    }
}

/// THE WRITE HALF OF THE INVOCATION LEDGER — `registerInvocation` / `finishInvocation`
/// (`engine/harness.ts:5573-5605` + the terminal transition), carried by
/// [`TurnInput::agent_ledger`] and driven by the turn loop's own start/terminal points.
///
/// THE W7 CONTRACT (delegate/threadFork consume this): a child run registers under its own
/// minted invocation id with [`AgentRunKind::Delegation`] / `Fork` and its PARENT'S call id
/// threaded through the record; a `toolCancel` of a delegation call marks that child's record
/// `Cancelled` (this port's root-run analogue is the turn's own cancelled terminalization —
/// see `store/session.rs`). Retention is 64 terminal rows with running rows never evicted;
/// `finish` stamps `completedOrder` itself (the caller never orders).
pub trait AgentLedger: Send + Sync {
    /// Rows one invocation at run start (status `Running`, the start stamp, the identity).
    fn register(&self, start: &AgentRunStart);

    /// Commits one run's terminal row. `invocation_id` names the registered row; an unknown
    /// id is a no-op (the run's own record died with its prune window, honestly nothing).
    fn finish(&self, invocation_id: &str, outcome: AgentRunOutcome);

    /// W8 vocabulary, run-start half: bump the thread record's `epoch` run-key discriminator and
    /// CLEAR its `stopReason` (the reason belongs to the run that ended - TS's "the runtime clears
    /// the key when the conversation starts a fresh turn"). A no-op for a threadless run and for
    /// a scripted double; the store's handle writes the record under its lock.
    fn note_run_start(&self, _thread_id: &str) {}

    /// W8 vocabulary, terminalization half: write the run's stop cause onto the thread record
    /// (`HarnessThreadRecord.stopReason`). `reason` is the turn loop's classification when it can
    /// name the exit (`turn-cap`, `api-error`, `retries-exhausted`, `provider-network`); `None`
    /// means a CANCELLED exit, which the implementation classifies from the record's status the
    /// way `classifyRunStopReason` does (`stopped` -> `user-stopped`, `paused` -> `plugin-parked`,
    /// otherwise `caller-released`). A no-op for a threadless run and for a scripted double.
    fn note_stop(&self, _thread_id: &str, _reason: Option<&str>) {}
}

/// One roster member as the DELEGATION DOOR sees it (W7): the rank the session's ladder
/// resolves for the member, plus the member's `delegate` opt-out state (TS's `nonDelegatable`
/// set — `addAgent(…, { delegate: false })`, `harness.ts:7167-7176`). The door reads this
/// through [`DelegationHost::roster`] for the rank rule; the store implements it over the
/// session under its lock, exactly like [`AgentRuns`].
#[derive(Clone, Debug)]
pub struct DelegationRosterEntry {
    pub name: String,
    pub rank: contract::AgentRank,
    /// `false` when the member opted out of delegation (`delegate: false`); the opt-out is
    /// enforced at the refusal site too, not only by the declaration's honest absence.
    pub delegatable: bool,
}

/// One delegation the door hands the host (W7, `delegateFor`'s run leg —
/// `harness.ts:7391-7406`): everything the host needs to resolve the child's conversation,
/// seed its run and await its settlement. The rank rule, the input gates, the page clamp and
/// the scope notes are the DOOR's (they answer before any child exists); the host owns the
/// guards TS's `runAgent` owns (cycle, depth ceiling, stopped thread) and the child run.
#[derive(Clone, Debug)]
pub struct DelegationRequest {
    /// The target agent's name (already resolved as registered and strictly lower-ranked).
    pub target: String,
    /// The brief — the child run's prompt.
    pub input: String,
    /// The normalized page bound the door reports (`maxChars`, floored and clamped).
    pub limit: u64,
    /// THE WALL-CLOCK BOUND (`timeoutMs`, `harness.ts:7359-7378`): `Some` arms the child's
    /// timer, `None` is the unbounded default (POLICY 2026-11-09 — no timer is armed).
    pub timeout_ms: Option<u64>,
    /// The per-child turn bound (`maxTurns`, `harness.ts:7383-7386`): `None` inherits the
    /// harness-wide bound. The host floors the child's iteration budget with it.
    pub max_turns: Option<u64>,
    /// The child's tool allowlist (`scope.tools`); `None` is unrestricted.
    pub scope_tools: Option<Vec<String>>,
    /// The CALLING conversation (`ToolExecCtx::thread_id`; empty is the store's "no
    /// conversation" spelling). Its ORIGIN decides the child's thread: a host-origin caller
    /// mints a new host thread owned by it; anything else re-enters the target's default
    /// conversation (`agent:<name>`, `harness.ts:18822-18841`).
    pub caller_thread_id: String,
    /// The calling tool call's id + the calling run's scheduler scope — the pair the child's
    /// ledger row stamps as (`parentCallId`, `parentScope`).
    pub parent_call_id: String,
    pub parent_scope: String,
    /// The caller's ANCESTRY (its `AgentIdentity::lineage`, oldest first) — the cycle guard's
    /// subject. The host appends the caller's name for the child's own chain.
    pub lineage: Vec<String>,
    /// The CALLER's agent name — the head the host pushes onto the child's chain (the child's
    /// contexts carry the chain INCLUDING this run's agent, so a grandchild's cycle guard sees
    /// the whole ancestry).
    pub caller_agent: String,
    /// The caller's run depth (`ToolExecCtx::run_depth`); the child runs one deeper.
    pub depth: u32,
    /// THE LINKED SIGNAL (W7, `harness.ts:7388` `linkSignals(callerSignal, timeout)`): the
    /// calling tool's TASK token. The host links the child's token to it, so a `toolCancel` of
    /// this call cascades into the child run and the child aborts at its own boundaries. A
    /// never-cancelled token is the unbounded posture.
    pub signal: CancellationToken,
}

/// What one delegated child settled with (W7): the ledger row's terminal facts (addressed by
/// the seeded invocation id, TS's D1 rule — never guessed) plus the run's own outcome when the
/// row is absent. `record_found` is the identity-key switch of the envelope: the content and
/// paging fields stay exact either way, but an identity the runtime did not observe is never
/// invented (`types/index.ts:1876-1890`).
#[derive(Clone, Debug)]
pub struct DelegationOutcome {
    /// True when the child's ledger row was found terminal at read time.
    pub record_found: bool,
    pub invocation_id: String,
    /// The conversation the child ran in (the resolved/minted thread's id).
    pub thread_id: String,
    pub status: AgentRunStatus,
    /// The completed answer text (empty on an unfinished run).
    pub content: String,
    pub error: Option<String>,
    pub partial_content: Option<String>,
    pub cancelled_at_message: Option<u64>,
    pub tool_activity: Option<AgentToolActivity>,
    pub duration_ms: u64,
    /// True when the child's timer (not the caller) is what stopped it — the door's timeout
    /// sentence keys on it (`harness.ts:7432-7436`).
    pub timed_out: bool,
}

/// THE NESTED-RUN HOST (W7): the seam the `delegate` door rides, over the store's lane
/// machinery (`store/turns.rs`'s `SessionDelegationHost`). The trait lives here — not on the
/// store — for the same reason [`AgentLedger`] and [`AgentRuns`] do: the tool runtime must not
/// import the store, and a test may script one.
///
/// THE W7b CONTRACT (`threadFork` rides this host DETACHED, as this note promised): the
/// branch reuses the seed, the ledger kind and the await, and skips the ONE leg the branch is
/// not — thread resolution (the branch's thread row is minted UP FRONT as `branch-N`, not
/// resolved from the caller's origin). W7b therefore widened the trait with the two fork
/// methods below (`begin_branch` / `await_branch`) rather than overloading `run_child`: the
/// creation leg answers SYNCHRONOUSLY (its refusals are the fork call's rejected result), and
/// the await leg rides the scheduled task, so the requester is never held.
pub trait DelegationHost: Send + Sync {
    /// The session's roster as the door sees it: every member with the rank the ladder
    /// resolves and the `delegate` opt-out state. Read per call, never cached (a binding
    /// made between two calls is the second call's truth).
    fn roster(&self) -> Vec<DelegationRosterEntry>;

    /// Runs ONE delegated child to settlement and answers with its terminal facts.
    ///
    /// `Err` is a refusal that starts NO child (the cycle guard, the depth ceiling, a stopped
    /// conversation, a vanished session) — the door reports it as the call's failure, exactly
    /// as TS rethrows when the child "never STARTED" and registered no invocation
    /// (`harness.ts:7419-7454`).
    fn run_child(
        &self,
        request: DelegationRequest,
    ) -> BoxFuture<'_, Result<DelegationOutcome, String>>;

    /// Option-aware child launch. Existing custom hosts keep the original method; a host snapshot
    /// is refused explicitly when that host cannot persist it on the queued child turn.
    fn run_child_with_options(
        &self,
        request: DelegationRequest,
        run_options: Option<contract::RunOptions>,
    ) -> BoxFuture<'_, Result<DelegationOutcome, String>> {
        if run_options.is_some() {
            return Box::pin(async {
                Err(
                    "Delegation run options require an option-aware DelegationHost implementation."
                        .to_owned(),
                )
            });
        }

        self.run_child(request)
    }

    /// BROACH one fork branch (W7b, `launchThreadFork`'s creation leg): the concurrency gate
    /// (`forks.maxConcurrent` live branches, `branch.ts:384-403`), the depth gate
    /// (`MAX_FORK_DEPTH`, `branch.ts:369-380`), the branch-id mint, the transcript
    /// materialization (`core/branch.ts` `materializeBranchHistory`), the branch thread row,
    /// the queued turn + run seed, the branch record and the lane enqueue — everything UP TO
    /// the pump. `Err` is a refusal that starts NOTHING (every sentence the fork call's
    /// rejected result reports verbatim, `harness.ts:14608-14612` + `:14634-14638`).
    fn begin_branch(&self, request: ForkRequest) -> BoxFuture<'_, Result<BranchHandle, String>>;

    /// Option-aware fork creation. The store attaches the carrier to the branch's queued turn;
    /// legacy hosts reject a supplied snapshot instead of silently dropping remote semantics.
    fn begin_branch_with_options(
        &self,
        request: ForkRequest,
        run_options: Option<contract::RunOptions>,
    ) -> BoxFuture<'_, Result<BranchHandle, String>> {
        if run_options.is_some() {
            return Box::pin(async {
                Err(
                    "Fork run options require an option-aware DelegationHost implementation."
                        .to_owned(),
                )
            });
        }

        self.begin_branch(request)
    }

    /// RIDE one broached branch to its settlement (W7b's detached leg): the timeout watcher
    /// (armed only when `timeout_ms` is finite — `armWallClock`'s rule, `harness.ts:1044`),
    /// the task-token cascade, the idempotent terminal transition on the branch record, and
    /// the terminal facts. The scheduled fork task's body is this one await; the branch's
    /// own lane runs it, so the requester is never held.
    fn await_branch(
        &self,
        handle: BranchHandle,
        task_signal: CancellationToken,
        timeout_ms: Option<u64>,
    ) -> BoxFuture<'_, BranchOutcome>;
}

/// WHAT ONE FORK BRANCH SETTLED WITH (W7b): the branch record's terminal facts plus the
/// run's own outcome when the record is absent. `content` is the branch's final answer text
/// TRIMMED (empty when it produced nothing substantive — the host classifies that as a
/// failure); the timeout/cancel/failed arms carry the sentence the caller reads.
#[derive(Clone, Debug)]
pub struct BranchOutcome {
    pub branch_id: String,
    pub status: AgentRunStatus,
    /// The completed answer text (empty on an unfinished run).
    pub content: String,
    pub error: Option<String>,
    pub partial_content: Option<String>,
    /// True when the branch's OWN clock (not the caller) stopped it — the failed-delivery
    /// sentence's abort reason is the timeout's (`harness.ts:1044-1060 armWallClock`).
    pub timed_out: bool,
}

/// WHAT THE FORK DOOR HANDS THE HOST (W7b, `launchThreadFork`'s creation leg —
/// `harness.ts:14552-14680`): everything the branch runtime needs BEFORE the detached launch.
/// The transcript is the caller's COMMITTED history at the request instant (the turn loop's
/// `Run::history` — never the live queue), and the call identity is the pair the fork map and
/// the branch record stamp.
#[derive(Clone, Debug)]
pub struct ForkRequest {
    /// The caller's committed transcript at the request instant — the materializer clones it.
    pub transcript: Vec<contract::HarnessMessage>,
    /// The creating `threadFork` call's id — the self-call marker's subject and the branch
    /// record's `callId`.
    pub call_id: String,
    /// The calling run's scheduler scope (the fork map's first key half).
    pub scope: String,
    /// The trimmed task — the branch run's prompt.
    pub input: String,
    /// The display label (trimmed; whitespace-only is absent).
    pub label: Option<String>,
    /// The `allowFamilyWrites: true` opt-in, decided at creation and recorded on the record.
    pub allow_family_writes: bool,
    /// The branch's OWN wall clock (`timeoutMs`, resolved against the harness configuration):
    /// `Some` arms the watcher, `None` is unbounded.
    pub timeout_ms: Option<u64>,
    /// The caller's conversation (`ToolExecCtx::thread_id`; empty is the threadless spelling):
    /// the branch record's owner linkage and the refusal sentence's subject.
    pub thread_id: String,
    /// The caller's agent name — a branch is a separate actor with the SAME rank, so the
    /// branch thread row binds this agent.
    pub agent: String,
    /// The caller's model (the record's `model` field — the branch's baseline).
    pub model: String,
    /// The caller's OWN branch id when it runs inside one (the nesting-depth subject; TS's
    /// `sourceBranchId`). Absent for a root or delegated caller.
    pub source_branch_id: Option<String>,
    /// The caller's run depth (the branch's run depth is this plus one).
    pub depth: u32,
    /// The caller's ancestry (the branch's children carry it plus the caller's name).
    pub lineage: Vec<String>,
}

/// ONE BROACHED BRANCH (W7b): what `DelegationHost::begin_branch` hands back before the
/// detached launch — the identity the fork map records, the child token the timeout watcher
/// and the `toolCancel` cascade reach, and the settlement receiver the lane pump's `settle_turn`
/// feeds. Moved into the scheduled fork task's body, which rides it into `await_branch`.
pub struct BranchHandle {
    /// The `branch-N` id — also the invocation id and the `threadRead` address.
    pub branch_id: String,
    /// The branch's turn id (the waiter key).
    pub turn_id: String,
    /// The host's child token: the claim path mints the run's token as its child, so the
    /// watcher's cancel and the task token cascade both reach the branch run.
    pub child_token: CancellationToken,
    /// The timeout flag the watcher sets when the branch's own clock fires.
    pub timed_out: Arc<std::sync::atomic::AtomicBool>,
    /// The settlement channel: `Some(outcome)` when the turn settled, `None` when the lane
    /// drained without settling it (the never-started shape).
    pub settled: tokio::sync::mpsc::UnboundedReceiver<Option<contract::TurnOutcome>>,
}

/// Everything one executed turn needs.
///
/// The system instruction and the transcript arrive pre-composed because the store owns the
/// instruction ladder (harness -> global -> catalogue) and the projector owns the transcript: a
/// turn executor must not be able to run with a different prompt than the one the store recorded
/// in `SessionTurn`/`turn_instruction_sources`.
pub struct TurnInput {
    pub session_id: String,
    pub turn_id: String,
    pub index: u64,
    pub prompt: String,
    /// WHETHER `prompt` ENTERS THE TRANSCRIPT (`core/agent.ts:67-70`: "turn() does NOT append a
    /// user message"). A SUBMITTED turn is `stream()`-shaped - the prompt is the new user entry the
    /// model answers, so the store claims runs with this `true`. A PREVIEW run (the regenerate and
    /// sample routes, `api.ts` `postThreadRegenerate`/`prepareSessionSample`) calls `turn()` with a
    /// request-only transcript that REPLACES the message list for that request, and TS's `turn()`
    /// appends nothing - so those runs hand in `false` and their transcript is the whole request
    /// context. A `false` run with a non-empty prompt keeps the prompt on the IDENTITY metadata
    /// only (`HarnessThread::input`, the `start` event), never in `history`.
    pub append_prompt: bool,
    pub thread_id: String,
    /// THE RESOLVED CALLER IDENTITY (W6): the thread's own agent binding when the run owns a
    /// conversation, else the definition's entry agent — name, rank and model resolved by the
    /// store at claim. The default (empty name, lowest rank) is the bare-executor posture; the
    /// turn loop reads `name` through its `PRIMARY_AGENT` fallback and flows the whole struct
    /// onto every [`ToolExecCtx`]. W7's `delegate`/`threadSend` read it for the same reason.
    pub agent: AgentIdentity,
    pub system_instruction: String,
    pub transcript: Vec<contract::HarnessMessage>,
    /// The turn's SEEDED declarations: what the store projected when it claimed the run.
    ///
    /// A REAL RUN DOES NOT SEND THESE ON EVERY REQUEST. The store also hands in
    /// [`TurnInput::tool_ledger`], and `src/turn.rs` resolves the declarations for every provider
    /// attempt from that live port, so a `toolRequest` executed in the same turn is offered on the
    /// very next request. This list is the fallback for a bare executor test with no session port.
    pub tools: Vec<contract::ToolDecl>,
    pub provider: contract::ProviderConfig,
    pub attachments: Vec<contract::HarnessAttachment>,
    pub signal: CancellationToken,
    /// The steering channel of THIS turn's conversation (`sessions.ts:6359` `steerIntoThread`):
    /// a submit that arrives while this run is live is folded into the run at its next safe
    /// model boundary instead of opening a second turn. `None` when the thread already has an
    /// active run (only one run per thread is ever steerable, so a second caller never gets a
    /// channel), and the executor must drain it to empty when it settles.
    ///
    /// An unbounded channel on purpose: `enqueue` never blocks on a run that may be mid-request,
    /// and the TS host's steer queue inside the runtime is likewise unbounded.
    pub steering: Option<tokio::sync::mpsc::UnboundedReceiver<String>>,
    /// The working directory a tool body runs in (`harness.ts`'s tool context `cwd`).
    ///
    /// TS tools execute with the SERVER PROCESS cwd, which for the harness service is the repo
    /// root it was started from (`packages/underload/service/server.ts`); the store therefore
    /// hands the package root's repo root, and `<root>/workspace` when that directory exists
    /// (the deployment-local scratch tree a self-hosted server runs against). See `knowledge.md`
    /// for why this is the repo root and not the database root.
    pub cwd: std::path::PathBuf,
    /// The store's event sink: every event the run emits is recorded on the turn AND fanned out
    /// to the hub, in one call.
    pub emit: Arc<dyn Fn(contract::HarnessEvent) + Send + Sync>,
    pub tool_runtime: Arc<dyn ToolRuntime>,
    /// `None` when this session has no owner-interaction hook, which is the same condition that
    /// keeps `actionRequest` unregistered in TS (`src/harness.ts`: presence registers the tool).
    pub action_host: Option<Arc<dyn ActionHost>>,
    pub task_host: Option<Arc<dyn TaskHost>>,
    /// The CALLING session's browser host (W3/W4b), the store's `browser_host_for` wired per
    /// run: this session's registry-bound seam over the deployment-global capture pool.
    /// `None` only for a synthetic/library run without the production browser posture.
    pub browser_host: Option<Arc<dyn BrowserHost>>,
    /// The session's LIVE tool-registry handle, read at every call and every provider attempt.
    ///
    /// It serves three jobs, all of them the same freshness rule:
    ///   * `toolList`/`toolManage` describe the created tools the session holds AT THE CALL;
    ///   * the policy a call executes under is the conversation's current switch/enabled/created
    ///     state, never the turn-start projection;
    ///   * the declarations offered to each provider attempt are the current set, so a same-turn
    ///     `toolRequest` reaches the very next request.
    ///
    /// `None` is a run with no session registry (a bare executor test); the two entries then answer
    /// from the static catalogue alone and the declarations fall back to [`TurnInput::tools`].
    pub tool_ledger: Option<Arc<dyn ToolLedger>>,
    /// The session discovery state this run's tool calls share (`harness.ts` `runtime`): the
    /// `toolRequest` body mutates the capped enabled set through it, and the launch gate reads the
    /// same conversation switch. `None` is a run outside a session (a bare executor test), where
    /// `toolRequest` answers the session-required refusal.
    pub tool_discovery: Option<Arc<dyn ToolDiscovery>>,
    /// The session's LIVE invocation-ledger read handle (W6), wired per run exactly like
    /// `tool_discovery`: the `agentManage`/`agentResult` doors answer through it
    /// ([`AgentRuns`]). `None` is a bare executor test with no session; those doors then answer
    /// their entry's own "requires the live harness reference" throw.
    pub agent_runs: Option<Arc<dyn AgentRuns>>,
    /// The session's LIVE invocation-ledger WRITE handle (W6): the turn loop registers its root
    /// invocation at start and commits its terminal row at terminalization ([`AgentLedger`]).
    /// `None` is the bare-executor posture — the ledger hooks stay silent, exactly like the
    /// plugin-bus hooks.
    pub agent_ledger: Option<Arc<dyn AgentLedger>>,
    /// The tool-loop budget (`harnesses/toolbox.ts` `PRESET_MAX_ITERATIONS`) — `u64::MAX` is
    /// "no limit", which is what the store hands in; `0` falls back to the library default.
    pub max_iterations: u64,
    /// The run's BACKGROUND BOARD (W5b-i): the store's shared [`crate::scheduler::RunBoard`],
    /// built once per store and wired per run exactly like `browser_host`. The turn loop
    /// schedules every tool call on it (one scope per run: the turn id), delivers settlements
    /// through its own channel, and registers its parked-run notify under its scheduler
    /// identity so the board's `on_wake` reaches THIS run and never starts a second turn
    /// (the single-flight invariant lives in `store/turns.rs`'s lane pump, untouched).
    pub scheduler: Arc<crate::scheduler::RunBoard>,
    /// The session's plugin hook bus (`store::session_plugin_bus`), read by the turn loop for
    /// the per-call `tool.before`/`tool.after` hooks and the `async.pending`/`async.drained`
    /// announcements (every site is `bus.has(...)`-guarded, so `None` costs nothing). `None`
    /// for a bare executor test with no session port; the store fills it in `pump_loop`
    /// (the bus installer takes the store lock, which `build_input` cannot).
    pub plugin_bus: Option<Arc<crate::plugin::hooks::HookBus>>,
    /// THE NESTED-RUN HOST (W7), wired per run exactly like `agent_runs`/`agent_ledger`: a
    /// run's `delegate` calls reach the store's child-run machinery through it. `None` is the
    /// bare-executor posture — the `delegate` door then answers its session-required refusal.
    pub delegation: Option<Arc<dyn DelegationHost>>,
    /// THE RUN SEED (W7): `Some` for a DELEGATED child (the host's `RunSeed` — invocation id,
    /// ledger kind, parent pair, ancestry, depth, tool scope, turn bound), `None` for a root
    /// run. The turn loop registers its ledger row through the seed and flows its ancestry and
    /// depth onto every tool context; `build_input` moves it off the turn state at claim.
    pub run_seed: Option<RunSeed>,
    /// Optional per-run host carrier restored from `SessionTurn.extra` by the store.
    pub run_options: Option<contract::RunOptions>,
    /// Explicit loopback callback configuration for the native remote ToolRuntime decorator.
    pub remote_callback: Option<crate::config::RemoteCallbackConfig>,
}

/// Runs one turn to a terminal outcome.
///
/// `BoxFuture<'static, _>` because the store holds the executor behind an `Arc` and the returned
/// future must outlive the call (a cancelled turn is still draining).
pub trait TurnExecutor: Send + Sync {
    fn run(&self, input: TurnInput) -> BoxFuture<'static, contract::TurnOutcome>;

    /// Whether this executor dispatches `turn.before` and emits `turn.after` at each actual model
    /// round. The default preserves custom executors' existing pump-level boundaries; AgentExecutor
    /// overrides it and drives both events from its own tool loop.
    fn supports_model_round_hooks(&self) -> bool {
        false
    }
}

/// Which door a tool call came through.
///
/// THE TWO DOORS ARE GATED DIFFERENTLY ON PURPOSE (`harness.ts:13083-13123` and its manual arms):
///
///   * [`ToolCallOrigin::Model`] is a call a model requested inside a turn. The launch gate applies
///     the deployment switch, the conversation's switch, and the capped discovery set to it.
///   * [`ToolCallOrigin::Manual`] is a host/operator call (`harness.executeTool`, the REST execution
///     routes, and a tool calling a sibling). It bypasses those three gates - an operator may run a
///     tool the model cannot - which is why the adapter must know which door it is serving.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ToolCallOrigin {
    #[default]
    Model,
    Manual,
}

/// One tool invocation, as the runtime hands it to an implementation
/// (`src/harness.ts`'s per-call context: identity, arguments, cwd, cancellation, policy).
pub struct ToolExecCtx {
    pub name: String,
    pub arguments: Value,
    pub call_id: String,
    /// THE CALLING AGENT'S IDENTITY (W6, the W7-facing seam): the thread's bound agent, else
    /// the session's entry agent — `name`/`rank`/`model` as [`TurnInput::agent`] states them,
    /// with the turn loop's `PRIMARY_AGENT` fallback applied to an empty name. `delegate`
    /// (W7) reads `rank` for the `is_lower_rank` arithmetic and `name` for the child's owner;
    /// `threadSend` reads `name` for the roster gate. The default (empty name, lowest rank) is
    /// the unresolved posture a global/manual call with no session carries.
    pub agent: AgentIdentity,
    /// The conversation this call runs in (`ToolContext.threadId`, runtime-supplied): the
    /// store's spelling of "no conversation" is the EMPTY string — a threadless turn (a slash
    /// command) and a REST manual call both carry it. `threadSend`/`threadDelete` (W7/W8)
    /// address a call's thread through it.
    pub thread_id: String,
    /// The run-depth counter (`ToolContext.runDepth`, `types/index.ts`): 0 for every top-level
    /// run this port starts. A W7 delegation raises it for the child's contexts (the fork
    /// nesting bound reads it); nothing else writes it today.
    pub run_depth: u32,
    /// `None` for a GLOBAL catalogue call, which is exactly the case the contract answers
    /// `session_required` for (`harness-api.ts:660`).
    pub session_id: Option<String>,
    pub cwd: PathBuf,
    pub signal: CancellationToken,
    pub policy: ToolPolicy,
    /// Which door this call came through. The launch gate reads it; a body never does.
    pub origin: ToolCallOrigin,
    pub action_host: Option<Arc<dyn ActionHost>>,
    pub task_host: Option<Arc<dyn TaskHost>>,
    /// The CALLING session's browser host (W3/W4b): `None` only for a synthetic/library run
    /// without the production browser posture. The builders wire it from the store
    /// (`browser_host_for` — this session's
    /// registry-bound seam over the deployment-global pool); the `screenshot` body's
    /// `browserId` arm is its reader, and W4's instance verbs join it through the dispatch's
    /// per-session registry resolution.
    pub browser: Option<Arc<dyn BrowserHost>>,
    /// The session's created-tool ledger, when this call runs inside one (`None` for a GLOBAL
    /// manual call, which has no session registry to read).
    ///
    /// WHY THE READ SIDE NEEDS IT: `toolList` answers "what is registered in THIS harness" and
    /// `toolManage details|source|path` inspect one registration, and a session's registry is the
    /// catalogue PLUS the tools it created at runtime (`harness.ts` `tools` map, which `listTools`
    /// and `toolDetailsFor` both read). Without this seam those two entries could only see the
    /// static catalogue, and a created tool would be invisible to the very tools whose job is to
    /// describe it. The trait is READ-ONLY on purpose: the management MUTATIONS compile a module
    /// and publish it, which this build cannot do, so no caller of this seam can change state.
    pub ledger: Option<Arc<dyn ToolLedger>>,
    /// The SESSION discovery state, when this call runs inside one (`None` for a GLOBAL manual
    /// call). It answers `toolRequest` AND the launch gate's session-switch/discovery refusals, so
    /// both read the same live state (`harness.ts` `withheldTools` + `activeTools`).
    pub discovery: Option<Arc<dyn ToolDiscovery>>,
    /// The session's LIVE invocation-ledger read handle (W6), when this call runs inside one:
    /// the `agentManage`/`agentResult` doors answer through it ([`AgentRuns`], the store's
    /// `SessionAgentRuns`). `None` is the global/manual posture, and those two entries answer
    /// their baseline entry's own "requires the live harness reference" throw — the same door
    /// `toolRequest` keeps for a session-less call.
    pub agent_runs: Option<Arc<dyn AgentRuns>>,
    /// THE NESTED-RUN HOST (W7), when this call runs inside a session: the `delegate` door
    /// reads the roster through it and runs its child through it. `None` is the global/manual
    /// posture without a delegation runtime, and `delegate` answers its session-required
    /// refusal — the same door `toolRequest` keeps.
    pub delegation: Option<Arc<dyn DelegationHost>>,
    /// The CALLING run's scheduler scope (`ToolContext`'s run identity — the turn id in this
    /// crate's spelling): the `delegate` door keys its call trace by `(run_scope, call_id)`,
    /// the pair the child's ledger row stamps as. EMPTY for a manual/REST call, which owns no
    /// run scope (and registers no trace, exactly like a host `runtime.delegate` with neither).
    pub run_scope: String,
    /// The immutable host carrier for this call, including correlation, remote declarations,
    /// scope, toolRequest suppression and the knowledge owner. Manual/global calls use `None`.
    pub run_options: Option<contract::RunOptions>,
}

/// The live session discovery state (`harness.ts` `activeTools` / `withheldTools`, and
/// `requestToolsFor`).
///
/// A TRAIT RATHER THAN A STORE TYPE because the tool runtime must not import the store, and a test
/// may script one. The store implements it over the session it names, under the store lock; the tool
/// body runs AFTER that lock is released (`store/tools.rs` "THE LOCK"), so an implementation may
/// take it without a nested-lock deadlock.
pub trait ToolDiscovery: Send + Sync {
    /// One `toolRequest` round: read the catalogue and the session's state, apply the query, persist
    /// the new capped set, and answer the model-facing document.
    ///
    /// # Errors
    ///
    /// The refusal text a failed call reports - an invalid regex, or a session that vanished while
    /// the call was in flight.
    fn request(&self, parameters: &Value) -> Result<Value, String>;

    /// Why an agent of this conversation may not call `name` RIGHT NOW, or `None` when it may.
    ///
    /// The reference's launch gate asks the conversation switch first, then the capped set
    /// (`harness.ts:13120-13123`, `:13377-13387`). A core/created-core name is declared unless
    /// withheld, so only the switch can refuse it. An UNKNOWN name is not this seam's answer: the
    /// registry's own lookup decides that.
    fn call_refusal(&self, name: &str) -> Option<String>;

    /// Whether the conversation switched this name off. The unknown-tool sentence reads it so it
    /// never tells a model to call a tool this session cannot call.
    fn is_withheld(&self, name: &str) -> bool;
}

/// One session-authored tool as the read-only management surface sees it
/// (`harness.ts` `ActiveToolRegistry`'s `CreatedToolInfo`, narrowed to the fields
/// `toolDetailsFor`/`toolSourceForManage` report).
///
/// A SNAPSHOT RATHER THAN A BORROW: `ToolExecCtx` crosses an `await` (and `Arc<dyn ToolRuntime>`
/// is shared), so the context cannot hold a `&SessionState`. The store copies the ledger when it
/// builds the context and the tool runtime reads that copy; nothing here can mutate the session.
#[derive(Clone, Debug, PartialEq)]
pub struct LedgerTool {
    pub name: String,
    pub description: String,
    pub tags: Vec<String>,
    pub parameters: Option<Value>,
    /// The legacy async function BODY form (`toolCreate`), when the revision used it.
    pub source: Option<String>,
    /// The full module text, when the revision was registered from source.
    pub module_text: Option<String>,
    pub source_path: Option<String>,
    pub dependencies: Vec<contract::ToolSourceDependency>,
    pub visibility: contract::ToolVisibility,
    /// Whether this conversation can call it right now (the session switch, not a cap slot).
    pub enabled: bool,
    pub source_revision: String,
}

impl Default for LedgerTool {
    /// An empty declaration: a searchable, disabled, unsourced name. `ToolVisibility` has no
    /// `Default` of its own (it is a contract enum whose two values both mean something), and
    /// `Searchable` is the only safe neutral value - a blank tool is never core.
    fn default() -> Self {
        Self {
            name: String::new(),
            description: String::new(),
            tags: Vec::new(),
            parameters: None,
            source: None,
            module_text: None,
            source_path: None,
            dependencies: Vec::new(),
            visibility: contract::ToolVisibility::Searchable,
            enabled: false,
            source_revision: String::new(),
        }
    }
}

/// One consistent read of a session's tool state, taken for ONE tool call.
///
/// WHY BOTH FIELDS TOGETHER: `toolList`/`toolManage` answer `enabled` from the policy and their
/// rows from the created-tool ledger. Reading those through two separate locks could describe a
/// row the policy had already forgotten (or the reverse), which is exactly the class of stale
/// metadata T17 removes. The store's live implementation takes its lock once and copies both, and
/// the turn engine uses the same snapshot to pick the policy a call executes under - so the launch
/// gate and the row that call later reports are one state.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ToolSessionSnapshot {
    /// The registration/enablement state in force when the snapshot was taken.
    pub policy: ToolPolicy,
    /// Every created tool in CREATION order, as of the same instant.
    pub created: Vec<LedgerTool>,
}

/// The per-call read surface of one session's tool registry (`toolList`/`toolManage` read it).
///
/// TWO IMPLEMENTATIONS, ONE CONTRACT:
///
///   * the STORE's live handle (`Store::tool_ledger`'s return value) reads the session under its
///     lock on EVERY call, so a `toolRequest`, a REST create/update, or an
///     operator switch that landed between two calls is visible to the second one. A turn-start
///     snapshot must never govern response metadata;
///   * [`SnapshotToolLedger`] is the one-call copy the [`ToolExecCtx`] carries, built from the
///     snapshot above. It is what keeps a single call's policy and rows consistent even if the
///     session changes while the tool body runs.
///
/// A test may implement the trait too, which is why it lives in the data-plane seams rather than
/// the store: the tool runtime must not import the store.
pub trait ToolLedger: Send + Sync {
    /// Every created tool this session holds, in CREATION order - the order `toolList` and
    /// `toolManage list` enumerate after the catalogue. Read NOW, not at construction.
    fn created_tools(&self) -> Vec<LedgerTool>;

    /// The registration/enablement state in force NOW. The default is the library/test double
    /// posture: no session switches and no enabled set. The store overrides it with the live
    /// `tool_policy` of the session it names.
    fn policy(&self) -> ToolPolicy {
        ToolPolicy::default()
    }

    /// ONE consistent read for ONE call. The default combines [`Self::policy`] and
    /// [`Self::created_tools`]; the store overrides it so both are copied under one guard. A caller
    /// that needs both halves of a call's metadata must use this, never the two methods in
    /// sequence.
    fn snapshot(&self) -> ToolSessionSnapshot {
        ToolSessionSnapshot {
            policy: self.policy(),
            created: self.created_tools(),
        }
    }

    /// The declarations a model request is offered NOW, in catalogue order. The store overrides it
    /// with `declarations_for`, which is the same projection `ToolRuntime::declarations` sees; a
    /// bare test double has no runtime, so the honest default is empty.
    fn declarations(&self) -> Vec<contract::ToolDecl> {
        Vec::new()
    }
}

/// A one-call ledger snapshot owned by [`ToolExecCtx`].
///
/// WHY A CONCRETE TYPE: the context crosses an `await` and is moved into the runtime, so it cannot
/// hold the store's live handle without re-reading state the call was not promised. The turn
/// engine and `Store::tool_ctx` build this from their own snapshot and the body sees exactly that
/// registry for the life of the call.
#[derive(Clone, Debug, Default)]
pub struct SnapshotToolLedger {
    pub tools: Vec<LedgerTool>,
}

impl ToolLedger for SnapshotToolLedger {
    fn created_tools(&self) -> Vec<LedgerTool> {
        self.tools.clone()
    }
}

/// What a tool call settled with.
///
/// `ok` and `error` are kept separate from `content` because the contract says a failed call still
/// carries the text the model reads back (`harness-api.ts:723-731`), and `duration_ms` is reported
/// only for a call that EXECUTED (`types/index.ts:1903-1909`: an immediate validation failure
/// executed and reports nothing).
///
/// TWO media channels, deliberately (P0 delivery fix, `docs/tasks/2026-11-28-screenshot-tool.md`
/// §2): `media` is the byte-free DESCRIPTOR projection for events and HTTP (what the event and the
/// direct route may show), while `attachments` carries the BYTES for the transcript/model channel -
/// `turn.rs` commits it on `HarnessMessage::Tool` and the transport flushes it to the provider as a
/// labelled `image_url`/file part. It is empty for every attachment-less tool, and `tools::mod`'s
/// dispatch refuses an over-cap list (the download profile: 20 MiB per attachment, 4 per call) via
/// [`crate::tools::result::tool_media_cap_refusal`] BEFORE a completed outcome can carry it.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ToolExecOutcome {
    pub ok: bool,
    pub content: String,
    pub panels: Option<Value>,
    pub media: Option<Value>,
    /// The tool's media WITH its base64 bytes (`HarnessAttachment::data`), the transcript/model
    /// half of the delivery. Peeled from the `__toolMedia` envelope by `completed_outcome`.
    pub attachments: Vec<contract::HarnessAttachment>,
    pub error: Option<String>,
    pub duration_ms: u64,
    /// Raw host verdict carried by a resolved remote call. This is intentionally separate from
    /// native execution failure.
    pub result_ok: Option<bool>,
}

/// The tool catalogue plus its executable half.
///
/// Declarations (what a model is offered) and summaries (what a UI lists) are separate methods
/// because they are separate contract shapes - `ToolDecl` vs `ToolSummary` - and only the entries
/// the CURRENT policy enables belong in a request.
pub trait ToolRuntime: Send + Sync {
    fn declarations(&self, policy: &ToolPolicy) -> Vec<contract::ToolDecl>;
    /// The rows the GLOBAL `/tools` surface lists. The four `listed: false` rows this crate
    /// carries (`tool-manifest.ts:1446, 2265, 2379, 2410`) are withheld here, exactly as
    /// `tools/descriptors.ts:290-328` withholds TS's five such runtime names - the fifth,
    /// `threadDelete` (`:2219`), has no row here at all, so there is nothing here to withhold
    /// (`api.test.ts:133-165`'s `TOOL_NAMES` has no `toolCancel`).
    fn summaries(&self) -> Vec<contract::ToolSummary>;
    /// EVERY row, listed or not (`tools/catalogue::find`'s own set). A SESSION toolbox shows them:
    /// TypeScript's `sessionToolRowsOf` reads the live harness registry
    /// (`api-reads.ts:831-836` `liveToolNames`), and that registry holds `threadRead`/`toolCancel`
    /// even though the global catalogue does not advertise them.
    fn catalogue_summaries(&self) -> Vec<contract::ToolSummary>;
    fn detail(&self, name: &str) -> Option<contract::ToolDetail>;
    /// R3: whether this DEPLOYMENT may reach one name (`harness.ts::isToolGloballyDisabled`).
    ///
    /// The default is "yes", which is the reference's absent-provider posture and every test double's
    /// honest answer. `ToolRegistry` overrides it with the live per-root switch.
    fn globally_enabled(&self, _name: &str) -> bool {
        true
    }
    /// Whether this deployment actually REGISTERS a catalogue name in its live tool set
    /// (T15-F3). Underload builds its registry from the capabilities it has: a row this build
    /// cannot execute, or an environment row whose provider is not configured, is not there.
    ///
    /// The default is `true` (a test double that scripts no registry registers what it lists).
    /// `ToolRegistry` overrides it from [`crate::tools::Registration::Live`]; discovery and the
    /// server's toolbox seed read it so they cannot enable a name the live inventory would omit.
    fn is_registered(&self, _name: &str) -> bool {
        true
    }
    /// The CORE names this deployment is configured to declare, before any session membership and
    /// before the operator's switch (`harness.ts` `visibleCoreTools`).
    ///
    /// The default is empty: a test double that registers no core rows has no always-declared view,
    /// which is what keeps `alreadyAvailable` honest for a mock catalogue made entirely of searchable
    /// rows.
    fn configured_core_names(&self, _subagents: &[String]) -> Vec<String> {
        Vec::new()
    }
    fn execute(&self, ctx: ToolExecCtx) -> BoxFuture<'static, ToolExecOutcome>;
}

/// The host's answer channel for an owner question the model raised (`src/core/action.ts`).
///
/// The request and the answer stay `Value`s: the contract's `HarnessActionRequest` is what the
/// RUNTIME parses after this seam answers, so the host may return any JSON shape (including a
/// refusal, which arrives as `Err(text)`).
pub trait ActionHost: Send + Sync {
    fn request(&self, request: Value) -> BoxFuture<'static, Result<Value, String>>;

    /// R1 hold read (`harness.ts:14126-14134` `ownsUnsettledActionRequest`): does the run
    /// owning `turn_id` still own an UNSETTLED question? The turn loop's head re-parks on it
    /// (`harness.ts:17389-17424`), so a soft wake (an async sibling's completion, a steer, the
    /// heartbeat) cannot re-project the run's own open question as a `{"status":"pending"}`
    /// placeholder. The default is `false` — a host with no ledger (a test double, a manual
    /// door) owns no hold, and the loop head stays await-free on that path exactly as TS's
    /// predicate guard keeps an unanswered-question-free round await-free.
    fn owns_unsettled_question(&self, turn_id: &str) -> bool {
        let _ = turn_id;
        false
    }
}

/// The session's shared task list (`src/core/task.ts`), which is synchronous by construction: the
/// todo store is an in-memory table, so no await is needed to answer a `task` call.
pub trait TaskHost: Send + Sync {
    fn execute(&self, arguments: Value) -> Result<Value, String>;
}

/// The deployment's browser engine seam (W3, `docs/tasks/2026-11-28-screenshot-tool.md`): the
/// `screenshot` body's only route to a Chromium, built ONCE per store when the browser config
/// is present and `None` otherwise (the `task_host`/`action_host` pattern, one field further).
///
/// WHY A SEAM RATHER THAN THE ENGINE ITSELF: the tool runtime must not import the deployment's
/// Chromium, and a test may script one — [`crate::tools::browser::stub`] backs the whole
/// lifecycle without a browser. The two capture paths are the two methods: `open` mints the
/// pooled one-shot session (the engine's own pool/gate/watchdog live behind it), and
/// `instance` reaches a LIVE `browserId` page.
pub trait BrowserHost: Send + Sync {
    /// Open ONE capture session over [`OpenRequest`](crate::tools::browser::OpenRequest).
    fn open(
        &self,
        request: &crate::tools::browser::OpenRequest,
    ) -> BoxFuture<
        '_,
        Result<Box<dyn crate::tools::browser::BrowserSession>, crate::tools::browser::EngineError>,
    >;

    /// The live page of one `browser-<uuid>` instance, or `None` when this harness has no such
    /// instance. TS reaches it through the instance registry's `capture`; W4b wires the
    /// per-session host map's `SessionBrowserHost`, whose `instance` is the session's own
    /// `BrowserRegistry::session` accessor — an id this session never issued (or one that
    /// died) answers `None` and the door refuses with the registry's own sentence.
    fn instance(&self, id: &str) -> Option<Arc<dyn crate::tools::browser::BrowserSession>>;

    /// Close every pooled browser (the shutdown door; TS `closeScreenshotBrowsers`).
    fn shutdown(&self) -> BoxFuture<'_, ()>;
}

/// Existence checks for stream subscriptions (`src/server/stream/mount.ts`).
///
/// A subscription must be validated when it is opened AND when a target disappears mid-life,
/// without the stream layer being allowed to materialize a session.
pub trait StreamExists: Send + Sync {
    fn has_session(&self, session_id: &str) -> bool;
    fn has_thread(&self, session_id: &str, thread_id: &str) -> bool;
    fn has_turn(&self, session_id: &str, turn_id: &str) -> bool;
}

/// A parsed query string (`api.ts` reads each route through `paramOf`/`enumParamOf`, which
/// trim and map an empty value to "absent"). A `BTreeMap` so a query is deterministic to
/// iterate and compare in a test; the store never needs more than string values.
pub type Query = std::collections::BTreeMap<String, String>;

/// One turn's compiled DISPLAY state (`src/server/turn-projector.ts`'s `TurnProjector`).
///
/// WHY A TRAIT AND NOT THE TYPE
/// ----------------------------
/// The projector is stage T4's implementation (`turn-projector.ts` is 3,600 lines of display
/// folding); the store owns WHEN it is folded - exactly once per recorded event, in the same
/// order the recorder stores them (`sessions.ts:7102-7150`) - and owns the caching of the
/// result (`session.projections`, `:642`). The seam is declared here so the store can compile
/// and be tested against a scripted projector while T4 replaces the mock with the real fold
/// without touching a line of store logic.
///
/// THE ONE RULE THE STORE RELIES ON: `apply` is a pure fold of the event stream, so folding a
/// restored turn's recorded events through a FRESH projector produces byte-identical rows to
/// the live run (`live == replay`, the invariant `turn-projector.ts` is built on). The store
/// therefore rebuilds a projector at restore by folding every recorded event, and never folds
/// an event twice (see `TurnState::folded`).
///
/// `Any` lets the store's normal-turn settlement downcast to the concrete projector when it needs
/// the op-returning terminal fold; scripted `Projector` doubles keep the legacy unit-returning seam.
pub trait Projector: Send + Sync + std::any::Any {
    /// Folds one recorded event and returns the bounded display ops it produced
    /// (`projector.apply(event, at, index)`, `sessions.ts:7150`). `index` is the event's
    /// ordinal WITHIN the turn, because a display step's id IS that ordinal as a decimal
    /// string (`harness-api.ts:1792`).
    /// `lane` is the display lane the RECORDER stamped on this event (`persistence::SessionTurnEvent`),
    /// i.e. the conversation's `contextLane` at record time, read LIVE so a mid-run compaction takes
    /// effect on the very next event (`sessions.ts:7925-7936`). `None` means lane 0
    /// (`persistence::LaneStamp` never writes a 0), and it is the ONLY lane an event-driven segment
    /// may take: the fold never invents one (`turn-projector.ts:1435 laneOfEvent`).
    fn apply(
        &mut self,
        event: &contract::HarnessEvent,
        lane: Option<u64>,
        at: u64,
        index: u64,
    ) -> Vec<serde_json::Value>;

    /// The turn's compact row, camelCase (`projector.summary()`), which is the wire
    /// `TurnSummary` verbatim apart from the prompt rename `api-reads.turnRowOf` performs
    /// (`prompt` -> `promptPreview` + `promptChars`). The store does that rename; the
    /// projector states `prompt`.
    fn summary(&self) -> serde_json::Value;

    /// The turn's compiled display tree (`projector.display()`, the `TurnDisplay` document).
    fn display(&self) -> serde_json::Value;

    /// Closes the fold at a terminal status (`turn-projector.ts`'s settle step): a turn that
    /// ended as `error`/`cancelled` must not keep streaming state in its row. `status` is the
    /// turn status string, and `at` is the terminal timestamp the row reports.
    fn settle(&mut self, status: &str, at: u64);
}

/// What the store hands a projector when it opens one turn
/// (`createTurnProjector`'s `DisplayProjectContext`, `sessions.ts:4160-4240`).
///
/// WHY A SEED RATHER THAN A RECORD
/// -------------------------------
/// Three of the context bar's segments are NOT events, so folding the event stream alone cannot
/// produce them, and a fold that started from the event stream alone would drop them on a restart:
///
///   - the ONE `system` segment, which comes from the system instructions THIS turn's agents actually
///     ran with (`record.turnInstructionSources[turnId]`, and the segment's `callId` is
///     `instructions-${sectionId}` — `turn-projector.ts:1556`);
///   - the `user` segment for the turn's prompt, whose `callId` is `transcript-${messageId}` of the
///     conversation's first user entry (`:1578`), so the block detail route can resolve it;
///   - every `steer` segment, from the merged submit list (`syncSteerBlocks`, `:1609`), which lives in
///     the turn's steer archive and never in the event stream.
///
/// All three take the lane the TURN STARTED ON (`turn.lane`, `turn-projector.ts:1441 laneOfTurn`) —
/// the pairing that makes a turn that starts after a compaction paint its prompt and its answer on the
/// SAME row. The seed also carries the SECTION ORDINAL, which is the prefix of every block id
/// (`blockIdOf`, `:1407`): ids are position-independent, so a discarded attempt can never renumber a
/// surviving segment, before or after a restart.
///
/// Every field is optional-or-empty by default so a scripted test projector can seed an empty fold and
/// the store can still compile and be tested against it.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectorSeed {
    /// The task's own id, which every op and the display document are addressed by.
    #[serde(default)]
    pub turn_id: String,
    /// The trimmed prompt text (`SessionTurn.prompt`).
    #[serde(default)]
    pub prompt: String,
    /// The lane the turn STARTED on, already normalized so 0 is absent (`LaneStamp`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lane: Option<u64>,
    /// When the turn started, which is the `at` the two non-event segments report (`:1556`/`:1578`
    /// stamp the record's own start, not an event time).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<u64>,
    /// The thread the task belongs to, and its display label.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_label: Option<String>,
    /// The agent the turn runs as, and the label the root section reports.
    #[serde(default)]
    pub agent: String,
    /// The ordinal of the conversation's section (`SectionRecord.ordinal`, 0-based). It is the
    /// `{ordinal}-` prefix of every block id and step id the fold mints.
    #[serde(default)]
    pub section_ordinal: u64,
    /// The section's id, which is the `instructions-${sectionId}` call id of the `system` segment.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub section_id: Option<String>,
    /// The id of the conversation's first user transcript entry, which is the `transcript-${id}` call
    /// id of the `user` segment. Absent for a conversation whose transcript was never readable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_message_id: Option<String>,
    /// The system instruction sources recorded for THIS turn (`turnInstructionSources[turnId]`),
    /// verbatim JSON. Empty means "no recorded source", and the fold then emits no `system` segment.
    #[serde(default)]
    pub instruction_sources: Vec<serde_json::Value>,
    /// Every accepted steered submit, merged from the audit ring and the text archive and ordered by
    /// `at` (the fold's own merge rule, `turn-projector.ts:1609-1660`). Entries are
    /// `{ id, at, prompt, threadId? }`.
    #[serde(default)]
    pub steers: Vec<serde_json::Value>,
}

/// Builds one projector per turn (`createTurnProjector`, `turn-projector.ts`). A factory is
/// needed because the projector is per-turn state, not a shared service: the store calls
/// `create` when a turn is opened (and again at restore, before folding), and the seed is what
/// lets a rebuilt fold reproduce the three non-event segments instead of dropping them.
pub trait ProjectorFactory: Send + Sync {
    fn create(&self, seed: &ProjectorSeed) -> Box<dyn Projector>;
}
