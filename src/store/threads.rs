//! Conversations: the roster a session's work is addressed at, and its lifecycle.
//!
//! TypeScript origin: `packages/underload/harness/src/server/api.ts`'s `/sessions/:id/threads` routes and
//! the conversation half of `sessions.ts` (`createThread`, `threadRowsOf`, `deleteThread`). The rows
//! themselves are [`read::thread_row_of`] / [`read::thread_resource_of`]; this module owns the roster:
//! minting an id and a label, admitting a task to a conversation, and removing one.
//!
//! WHY A CONVERSATION IS A RECORD, NOT A RUN
//! -----------------------------------------
//! A [`HarnessThreadRecord`] is durable: it carries the conversation's committed transcript and its
//! transcript revision, so the transcript editor (`transcript.rs`) and a restarted store read the same
//! object a live run writes. The RUN half lives in [`SessionState::lanes`] and is rebuilt on restore,
//! which is why deleting a conversation only has to refuse while a lane is busy.
//!
//! Two counters, deliberately apart (`persistence.rs:177-181` names the durable one `threadSequence`
//! while it counts TURNS): [`SessionState::thread_seq`] mints conversation ordinals and
//! [`SessionState::turn_seq`] mints turn ordinals. See knowledge.md "Decisions".

use serde_json::{Value, json};

use crate::contract::{self, HarnessMessage, ThreadLifecycle, ThreadOrigin};
use crate::error::{ApiError, HarnessResult};
use crate::ids;
use crate::paging;
use crate::persistence::{HarnessThreadRecord, LaneStamp};
use crate::ports::Query;
use crate::store::{
    self, SessionState, SessionStore, read, session::paging_query, session_busy_error,
};

/// Conversations one session may hold (`contract::MAX_THREAD_RECORDS`, `persistence.ts:107`
/// `threadRecords: 256`). Each route states the refusal ITS OWN way, and the two codes are different:
/// the roster route answers [`thread_cap_roster_error`] (500, the runtime sentence unwrapped) and an
/// unfocused submit answers [`thread_cap_submit_error`] (429, the sentence wrapped in the store's
/// context). Neither is a conflict, and the difference is the reference's, not a choice here.
pub const MAX_THREADS: usize = crate::contract::MAX_THREAD_RECORDS;

/// A conversation the caller named that this session does not have (`api.ts:2500`), byte-identical.
#[must_use]
pub fn unknown_thread(thread_id: &str) -> ApiError {
    ApiError::not_found(format!("Unknown thread \"{thread_id}\"."))
}

/// Maps the model door's string refusals onto the REST route's status contract without changing
/// the model-facing sentences. Running work is a conflict, permanent defaults/branch addresses and
/// ambiguous labels are bad requests, and an unknown target remains a 404.
fn rest_delete_error(thread_id: &str, message: String) -> ApiError {
    if message == thread_not_available(thread_id) {
        unknown_thread(thread_id)
    } else if message.contains("is running") || message.contains("still has live work") {
        ApiError::conflict(message)
    } else if message.contains("agent's own conversation")
        || message.contains("fork record")
        || message.contains("Thread label")
    {
        ApiError::bad_request(message)
    } else {
        ApiError::conflict(message)
    }
}

/// The roster is full, as the ROSTER route answers it (`POST /sessions/{id}/threads`): **500** carrying
/// the runtime's own remedy sentence, UNWRAPPED.
///
/// This is the reference's answer, not a classification this build makes. The chain, verified at
/// `packages/underload/harness` @ `e66bce87777cb5f53504dbc47ad38ebd2c0ca6ff`:
///   * `server/api.ts:5258-5304` `postSessionThread` calls `record.harness.createThread(...)` at
///     `:5277-5281` with NO `try`/`catch` around it — of the 21 `catch` blocks in that file none
///     covers this route — so the kernel's capacity `HarnessError`
///     (`engine/harness.ts:8052-8056`, the same sentence [`thread_cap_submit_error`] quotes) escapes
///     the dispatcher as a plain non-`HttpError` throw;
///   * the listener then answers it as an uncaught error: `server/handler.ts:319` is
///     `error instanceof HttpError ? error.status : 500`, and `:320` sends
///     `sendJson(response, status, { error: { message: messageOf(error) } })`, i.e.
///     `application/json; charset=utf-8` and the message VERBATIM (`start.ts:176-189` `sendFailure`
///     is the same envelope for the same throw on the programmatic listener);
///   * the swagger agrees: `POST /sessions/{id}/threads` declares 201/400/404/413/**500** and has no
///     409 and no 429 arm (`harness-server.swagger.yaml:2544-2638`).
///
/// WHY THE SUBMIT GETS 429 AND THIS ROUTE GETS 500: only `server/sessions.ts:10318-10338`
/// (`createSubmitThread` → `threadError`) classifies the refusal, and it runs on the submit path alone.
/// Two routes, two codes, one sentence — so 500 here is the reference's, and "fixing" it to 429 would
/// be a change the reference does not make. The remedy text is what makes the 500 actionable anyway:
/// it names the count, says which conversation to delete, and states the bound.
///
/// `count` is THIS build's roster size, i.e. the figure the gate compared against; see
/// [`thread_cap_submit_error`] for why the two builds' counters agree today and can only ever diverge
/// EARLY once default conversations are materialized.
#[must_use]
pub fn thread_cap_roster_error(count: usize) -> ApiError {
    ApiError::internal(format!(
        "This session already has {count} independent threads; delete a terminal one before creating \
         another (maximum {MAX_THREADS})."
    ))
}

/// The roster is full, as an UNFOCUSED SUBMIT answers it: **429**, with the runtime's own remedy sentence
/// wrapped in the store's context.
///
/// The reference's chain is exact (`packages/underload/harness` @ `e66bce87777cb5f53504dbc47ad38ebd2c0ca6ff`):
///   * the kernel refuses at 256 ACTIVE conversations with
///     `` `This session already has ${n} independent threads; delete a terminal one before creating
///        another (maximum ${MAX_THREAD_RECORDS}).` `` (`engine/harness.ts:8052-8056`,
///     `engine/core/thread.ts:52` `MAX_THREAD_RECORDS = 256`);
///   * the session layer wraps that refusal as `Could not open a new thread: <runtime sentence>` and maps
///     it to **429** by regex (`server/sessions.ts:10318-10323` `createSubmitThread` → `:10326-10338`
///     `threadError`, whose `/already has \d+ independent threads|delete a terminal one/i` arm is a
///     `SessionError(429, ...)`). Any OTHER runtime refusal about a thread is a 400, so this arm is about
///     capacity alone;
///   * the dispatcher answers a `SessionError` with its own status (`server/api.ts:6266-6277`), so 429 is
///     the code on the wire, and the swagger's `POST /sessions/{id}/tasks` declares 429
///     (`harness-server.swagger.yaml:1488-1573`) alongside the pending-task cap's 429.
///
/// WHY NOT THE 500 ABOVE: capacity is retryable once somebody deletes a terminal conversation, which
/// is what 429 says and what 500 does not. The reference calls this out at `sessions.ts:10315-10317`
/// ("the runtime's host-thread bound is a lifecycle failure, not a server bug. It becomes an
/// actionable 429"). The roster route never runs that classification, so it keeps the bare 500; the
/// two codes are the reference's own split, not a coincidence.
///
/// `count` is THIS build's roster size, i.e. the figure its own cap gate compared against. WHAT THE
/// TWO COUNTERS ACTUALLY COUNT — restated, because the first reading of this delta was wrong:
///   * retired (inactive) rows are NOT a difference. The reference filters them out of its own count
///     (`engine/harness.ts:8049`, `state.record.inactive !== true`) and this build never STORES one —
///     [`SessionState::detach_thread`] removes the row instead of marking it — so neither side counts
///     what the other has already dropped, and the delta from this source is exactly zero;
///   * the one real difference is `origin: 'agent'` rows: the reference keeps a default conversation
///     per agent in the same map (a plugin-added agent gets one at `engine/harness.ts:2304-2316`) but
///     leaves it out of the bound, whose filter admits only `origin === 'host'`
///     (`engine/harness.ts:8047-8050`), while this build's gate counts `state.threads.len()` over every
///     row it holds;
///   * those rows are UNREACHABLE today. The only producer is [`SessionState::resolve_thread`], which
///     has no callers, and `POST {root}/sessions/{id}/threads` forces `origin: "host"` itself
///     (`api/threads.rs:134-137`) behind a field gate that admits no other spelling
///     (`api/threads.rs:44`). The observable difference right now is therefore **0**, on every route.
///
/// So this is a FORWARD-LOOKING gap, not present-tense behaviour: the day default conversations are
/// materialized, a session that reaches the bound through them refuses EARLY by at most A rows (A = the
/// agent's own default conversations), and it can never refuse LATE. Until then the sentence and the
/// number agree across the two builds.
#[must_use]
pub fn thread_cap_submit_error(count: usize) -> ApiError {
    ApiError::too_many_requests(format!(
        "Could not open a new thread: This session already has {count} independent threads; delete a \
         terminal one before creating another (maximum {MAX_THREADS})."
    ))
}

/// The lifecycle a conversation reports while it holds a live run (`protocol.ts:419`).
#[must_use]
pub fn lifecycle_status(lifecycle: ThreadLifecycle) -> &'static str {
    store::lifecycle_str(lifecycle)
}

/// The origin spelling a roster row carries (`protocol.ts:418`).
#[must_use]
pub fn origin_status(origin: ThreadOrigin) -> &'static str {
    store::origin_str(origin)
}

impl SessionState {
    /// The next conversation ordinal, without taking it (`sessions.ts:5846`).
    #[must_use]
    pub fn peek_thread_id(&self) -> String {
        ids::host_thread_id(self.thread_seq + 1)
    }

    /// Mints the conversation's durable row (`sessions.ts:5850 createThread`).
    ///
    /// `agent` must already be a roster member: a conversation runs AS an agent the harness knows, and
    /// the label allocator refuses an agent it has never seen. The transcript starts empty, and the
    /// transcript revision starts at `None` so a reader can tell "never written" from "written empty".
    pub fn create_thread(
        &mut self,
        agent: &str,
        origin: ThreadOrigin,
        owner_thread_id: Option<&str>,
        label: Option<&str>,
    ) -> HarnessThreadRecord {
        self.thread_seq += 1;

        let sequence = self.thread_seq;
        let id = ids::host_thread_id(sequence);
        let label = label
            .map(str::to_owned)
            .or_else(|| self.thread_labels.get(&id).cloned())
            .unwrap_or_else(|| self.labels.next(agent));

        // A caller-supplied label still has to reserve its ordinal, or a later mint could hand the same
        // name to a different conversation (`labels.rs:166 reserve`).
        self.labels.reserve(&label);
        self.thread_labels.insert(id.clone(), label.clone());

        let record = HarnessThreadRecord {
            id: id.clone(),
            agent: agent.to_owned(),
            origin: origin_status(origin).to_owned(),
            status: lifecycle_status(ThreadLifecycle::Idle).to_owned(),
            sequence,
            owner_thread_id: owner_thread_id.map(str::to_owned),
            label: Some(label),
            messages: Vec::new(),
            transcript_revision: None,
            ..Default::default()
        };

        self.threads.insert(id.clone(), record.clone());
        self.thread_order.push(id);
        self.lanes
            .entry(record.id.clone())
            .or_insert_with(|| store::ThreadLane {
                thread_id: record.id.clone(),
                active_turn: None,
                queue: Vec::new(),
                // A fresh lane is idle until `spawn_pump` takes the flag.
                pumping: false,
                stop_requested: false,
                pump_generation: 0,
            });

        record
    }

    /// Mints the BRANCH thread row a `threadFork` broaches (W7b, TS's `branchThreadOf` +
    /// `createBranchRecord`'s row): the id is the `branch-N` string (the process mint, NOT a
    /// `thread-N` ordinal), the origin is `agent`, the status is `running` (the row a running
    /// branch shows in the roster — W8's `threadList` reads it as a `branch-N` row you may
    /// read but never post into), the owner linkage is the requester's conversation, and the
    /// messages are the MATERIALIZED clone (`core/branch.ts` `materializeBranchHistory`).
    ///
    /// EPHEMERAL: the id joins [`SessionState::branch_threads`], which is what the durable
    /// writer filters (`write_core_into`) and what `detach_thread` drops with the row. The
    /// transcript revision starts at `None` like every fresh row.
    pub fn create_branch_thread(
        &mut self,
        branch_id: &str,
        agent: &str,
        owner_thread_id: Option<&str>,
        label: Option<&str>,
        messages: Vec<crate::contract::HarnessMessage>,
    ) -> HarnessThreadRecord {
        self.thread_seq += 1;

        let sequence = self.thread_seq;
        let label = label
            .map(str::to_owned)
            .unwrap_or_else(|| self.labels.next(agent));

        // A caller-supplied label still reserves its ordinal (`create_thread`'s rule).
        self.labels.reserve(&label);
        self.thread_labels
            .insert(branch_id.to_owned(), label.clone());

        let record = HarnessThreadRecord {
            id: branch_id.to_owned(),
            agent: agent.to_owned(),
            origin: origin_status(ThreadOrigin::Agent).to_owned(),
            // W8 vocabulary unification: the row's `branchId` key declares what its `branch-N`
            // id shape only suggests (TS `threadRecordOfBranch`), so the two carriers of the
            // branch fact - this field and [`SessionState::branch_threads`] - can never disagree.
            branch_id: Some(branch_id.to_owned()),
            status: lifecycle_status(ThreadLifecycle::Running).to_owned(),
            sequence,
            owner_thread_id: owner_thread_id.map(str::to_owned),
            label: Some(label),
            messages,
            transcript_revision: None,
            ..Default::default()
        };

        self.threads.insert(record.id.clone(), record.clone());
        self.thread_order.push(record.id.clone());
        self.lanes
            .entry(record.id.clone())
            .or_insert_with(|| store::ThreadLane {
                thread_id: record.id.clone(),
                active_turn: None,
                queue: Vec::new(),
                pumping: false,
                stop_requested: false,
                pump_generation: 0,
            });
        self.branch_threads.insert(record.id.clone());

        record
    }

    /// The conversation a task lands in (`sessions.ts:5890 ensureThreadFor`): the one the client named, or
    /// this session's default conversation for `agent`, created on first use.
    /// `Err(unknown_thread)` only for a name the client INVENTED; the default conversation is named
    /// `agent:<name>`, which is why a session that never created one still accepts work.
    pub fn resolve_thread(
        &mut self,
        requested: Option<&str>,
        agent: &str,
    ) -> Result<String, ApiError> {
        if let Some(requested) = requested {
            if self.threads.contains_key(requested) {
                return Ok(requested.to_owned());
            }

            return Err(unknown_thread(requested));
        }

        // The default conversation is the agent's own; TS names it after the agent so a host can point a
        // follow-up task at it without knowing the minted id (`sessions.ts:5899 defaultThreadId`).
        let default_id = format!("agent:{agent}");

        if self.threads.contains_key(&default_id) {
            return Ok(default_id);
        }

        // Live rows only (`engine/harness.ts:8047-8050`): a soft-deleted row holds no slot.
        let live = self
            .threads
            .values()
            .filter(|thread| thread.inactive != Some(true))
            .count();

        if live >= MAX_THREADS {
            // The submit-side refusal: this is the conversation a TASK is trying to land in, so the
            // code is the submit route's 429 with the wrapped remedy, not the roster route's 500.
            return Err(thread_cap_submit_error(live));
        }

        // THE CREATION LEG (T28/W14a): the default conversation materializes with its OWN id
        // verbatim — [`SessionState::ensure_agent_thread`], the same materializer the session
        // seed rides. The leg used to go through `create_thread`, which mints a `thread-<n>` id
        // and reads `Some(&default_id)` as the LABEL: a delegated child of an agent-default
        // caller (the one live caller — `run_child`'s resolution leg, `turns.rs`) then landed on
        // an ordinal row LABELED `agent:<name>` instead of re-entering the `agent:<name>`
        // conversation TS states (`harness.ts:18822-18841`). The cap refusal above stays this
        // resolver's own (the 429 sentence); `ensure_agent_thread`'s debug assert agrees with it.
        Ok(self.ensure_agent_thread(agent))
    }

    /// The DEFAULT conversation `agent:<name>`, MATERIALIZED ON FIRST USE with that id verbatim.
    ///
    /// TS's harness keeps one per configured agent on a freshly built harness (`harness.ts`'s
    /// `threads()` note - the row `api.ts:3402-3406`'s seed targets "exists on every session this
    /// route can create"); this crate materializes it the first time a route needs it, which today
    /// is the session-create seed (`api/sessions.rs`). The row is the agent-origin default: id
    /// `agent:<name>`, the label allocator's name for the agent, an empty transcript, and a
    /// `None` transcript revision ("never written", the same spelling a fresh row carries).
    ///
    /// NOT the same shape as [`SessionState::resolve_thread`]'s creation leg since T28/W14a:
    /// that leg now MATERIALIZES through here too (its `thread-<n>`-minting creation leg was
    /// the latent inconsistency the delegation host exposed — a child of an agent-default
    /// caller landed on an ordinal row labeled `agent:<name>` instead of the
    /// `agent:<name>` conversation), so both legs spell the default with its id verbatim and
    /// the label allocator's name for the agent.
    pub fn ensure_agent_thread(&mut self, agent: &str) -> String {
        let default_id = format!("agent:{agent}");

        if self.threads.contains_key(&default_id) {
            return default_id;
        }

        // The same live-row ceiling `resolve_thread` states: a hand-built default still counts.
        let live = self
            .threads
            .values()
            .filter(|thread| thread.inactive != Some(true))
            .count();

        debug_assert!(
            live < MAX_THREADS,
            "the seed runs on a session below the ceiling"
        );

        let label = self.labels.next(agent);

        // A caller-supplied label still has to reserve its ordinal (`create_thread`'s rule).
        self.labels.reserve(&label);
        self.thread_labels.insert(default_id.clone(), label.clone());

        let record = HarnessThreadRecord {
            id: default_id.clone(),
            agent: agent.to_owned(),
            origin: origin_status(ThreadOrigin::Agent).to_owned(),
            status: lifecycle_status(ThreadLifecycle::Idle).to_owned(),
            // The id is NOT an ordinal, so the sequence counter is peeked, never taken.
            sequence: self.thread_seq,
            owner_thread_id: None,
            label: Some(label),
            messages: Vec::new(),
            transcript_revision: None,
            ..Default::default()
        };

        self.threads.insert(record.id.clone(), record);
        self.thread_order.push(default_id.clone());
        self.lanes
            .entry(default_id.clone())
            .or_insert_with(|| store::ThreadLane {
                thread_id: default_id.clone(),
                active_turn: None,
                queue: Vec::new(),
                pumping: false,
                stop_requested: false,
                pump_generation: 0,
            });

        default_id
    }

    /// The conversation's transcript, verbatim (`api-reads.ts:490 messages`).
    #[must_use]
    pub fn transcript_of(&self, thread_id: &str) -> Option<&[HarnessMessage]> {
        self.threads
            .get(thread_id)
            .map(|thread| thread.messages.as_slice())
    }

    /// Marks a conversation running or idle (`sessions.ts:6004 updateThreadStatus`).
    pub fn set_thread_status(&mut self, thread_id: &str, lifecycle: ThreadLifecycle) {
        if let Some(thread) = self.threads.get_mut(thread_id) {
            thread.status = lifecycle_status(lifecycle).to_owned();
        }
    }

    /// Drops a conversation and everything addressed at it (`sessions.ts:8345 deleteThread`), returning the
    /// turn ids that were waiting on it so the caller can drop their rows too.
    pub fn detach_thread(&mut self, thread_id: &str) -> Vec<String> {
        let mut dropped = Vec::new();

        self.threads.remove(thread_id);
        self.thread_order.retain(|existing| existing != thread_id);
        self.thread_labels.remove(thread_id);
        self.invalid_threads.remove(thread_id);
        // The ephemeral branch marker goes with the row (W7b): a purged branch leaves no
        // marker behind for the durable writer's filter to chase.
        self.branch_threads.remove(thread_id);

        if let Some(lane) = self.lanes.remove(thread_id) {
            dropped = lane.queue;
        }

        // The legacy queue carries the same backlog, addressed by the turn's own thread id.
        self.queue.retain(|turn_id| {
            let keep = self
                .turns
                .get(turn_id)
                .and_then(|turn| turn.record.thread_id.as_deref())
                .is_none_or(|owner| owner != thread_id);

            if !keep {
                dropped.push(turn_id.clone());
            }

            keep
        });

        self.steer_mailbox.remove(thread_id);
        self.steer_tx.remove(thread_id);
        dropped.sort();
        dropped.dedup();

        if self.active_thread.as_deref() == Some(thread_id) {
            // The default conversation is the next one in creation order, which is what TS's
            // `activeThreadId` falls back to after a delete (`sessions.ts:8372`).
            self.active_thread = self.thread_ids().into_iter().find(|candidate| {
                self.threads
                    .get(candidate)
                    .is_some_and(|thread| thread.inactive != Some(true))
            });
        }

        dropped
    }
}

/// Clears the work that a released conversation can no longer execute.
///
/// The turn records themselves are durable and stay in `turns`; only their backlog positions and
/// live steering channels are released. The returned ids are the queued turns that must be
/// cancelled by the caller's common settlement pass.
fn clear_thread_backlog(state: &mut SessionState, thread_id: &str) -> Vec<String> {
    let mut dropped = Vec::new();

    if let Some(lane) = state.lanes.get_mut(thread_id) {
        dropped.extend(std::mem::take(&mut lane.queue));
        // A pump between two turns still owns the lane flag. Keep that flag from admitting a new
        // turn after the release; an idle lane is removed by `release_thread_resources`.
        lane.stop_requested = true;
    }

    // The legacy queue is the pre-lane backlog. It can still name a turn whose roster row was
    // detached by an older build, so the turn record (not the roster) is the authority here.
    state.queue.retain(|turn_id| {
        let addressed_here = state
            .turns
            .get(turn_id)
            .and_then(|turn| turn.record.thread_id.as_deref())
            .is_some_and(|owner| owner == thread_id);

        if addressed_here {
            dropped.push(turn_id.clone());
        }

        !addressed_here
    });

    if let Some(pending) = state.steer_mailbox.remove(thread_id) {
        let count = u64::try_from(pending.len()).unwrap_or(u64::MAX);
        state.steer_active = state.steer_active.saturating_sub(count);
    }
    state.steer_tx.remove(thread_id);

    dropped
}

/// Releases the live roster handles while retaining the durable conversation row.
///
/// `thread_order` loses the id from the LIVE roster, while `threads` and the sequence-sorted
/// durable projection retain the row and its transcript shard. Labels and idle lanes must not keep
/// a deleted address or queue alive; an active pump is left as a single-flight tombstone until
/// `end_pump` drains it.
fn release_thread_resources(state: &mut SessionState, thread_id: &str) {
    // Remove the id from the LIVE roster order. `thread_ids()` still appends this retained row
    // from `threads` for lineage reads, and `thread_records_in_order` serializes it for durability.
    state.thread_order.retain(|existing| existing != thread_id);
    state.thread_labels.remove(thread_id);

    if state.lanes.get(thread_id).is_some_and(|lane| !lane.pumping) {
        state.lanes.remove(thread_id);
    }

    if state.active_thread.as_deref() == Some(thread_id) {
        // Pick the first LIVE conversation, never another retained inactive row. If the family was
        // the whole roster, the session correctly has no default conversation.
        state.active_thread = state.thread_ids().into_iter().find(|candidate| {
            state
                .threads
                .get(candidate)
                .is_some_and(|thread| thread.inactive != Some(true))
        });
    }
}

/// Persists the deletion evidence even when a row was pruned or an older hard-detach left only
/// turns behind. The reader unions this ledger with row markers, so both representations converge
/// on the same sorted `inactive_thread_ids` after a restart.
fn mark_inactive_ledger(state: &mut SessionState, thread_ids: &[String]) {
    let mut ledger = read::inactive_thread_ids_of(state).unwrap_or_default();
    ledger.extend(thread_ids.iter().cloned());
    ledger.sort();
    ledger.dedup();

    state
        .record
        .extra
        .insert("inactiveThreads".to_owned(), json!(ledger));
}

/// Undo data for host resume's revival of one soft-deleted row.
///
/// The whole live-order/label/active-thread projections are cheap bounded snapshots and make a
/// failed resume write restore every revival side effect, not just the row's two marker fields.
#[derive(Clone, Debug)]
pub(crate) struct ThreadReactivationUndo {
    inactive: Option<bool>,
    inactive_at: Option<u64>,
    order: Vec<String>,
    labels: std::collections::BTreeMap<String, String>,
    ledger: Option<Value>,
    active_thread: Option<String>,
    lane: Option<store::ThreadLane>,
}

/// Revives a soft-deleted conversation for the host resume route.
///
/// Returns `None` for an already-live row (the route's no-op case) or a missing row. A live row
/// always wins over a stale ledger entry: the row marker is cleared, its original sequence position
/// is restored, its label is rebound, and only this id is removed from the durable ledger.
pub(crate) fn reactivate_thread(
    state: &mut SessionState,
    thread_id: &str,
) -> Option<ThreadReactivationUndo> {
    let (sequence, label) = {
        let thread = state.threads.get(thread_id)?;
        if thread.inactive != Some(true) {
            return None;
        }
        (thread.sequence, thread.label.clone())
    };

    let undo = ThreadReactivationUndo {
        inactive: state
            .threads
            .get(thread_id)
            .and_then(|thread| thread.inactive),
        inactive_at: state
            .threads
            .get(thread_id)
            .and_then(|thread| thread.inactive_at),
        order: state.thread_order.clone(),
        labels: state.thread_labels.clone(),
        ledger: state.record.extra.get("inactiveThreads").cloned(),
        active_thread: state.active_thread.clone(),
        lane: state.lanes.get(thread_id).cloned(),
    };

    if let Some(thread) = state.threads.get_mut(thread_id) {
        thread.inactive = None;
        thread.inactive_at = None;
    }

    // Restore creation order among LIVE rows. `thread_ids()` still appends retained inactive rows
    // for lineage/durability, but this vector is the canonical visible roster order.
    state.thread_order.retain(|existing| existing != thread_id);
    let insertion = state
        .thread_order
        .iter()
        .position(|existing| {
            state
                .threads
                .get(existing)
                .is_some_and(|thread| thread.sequence > sequence)
        })
        .unwrap_or(state.thread_order.len());
    state.thread_order.insert(insertion, thread_id.to_owned());

    if let Some(label) = label {
        state.thread_labels.insert(thread_id.to_owned(), label);
    }
    clear_inactive_ledger(state, thread_id);

    // If deletion left no usable default, the revived conversation is the new default. An existing
    // live selection is left untouched when other conversations survive.
    let active_is_missing = state.active_thread.as_deref().is_none_or(|active| {
        state
            .threads
            .get(active)
            .is_none_or(|thread| thread.inactive == Some(true))
    });
    if active_is_missing {
        state.active_thread = Some(thread_id.to_owned());
    }

    // Deletion leaves a between-turn pump behind with `pumping = true` and `stop_requested = true`.
    // A genuinely active pump must keep its generation: it will claim the requeued row after its
    // current turn settles. A stale between-turn pump is instead fenced by a fresh generation, so it
    // cannot claim or clear the replacement pump's single-flight flag.
    let run_attached = state
        .lanes
        .get(thread_id)
        .is_some_and(|lane| lane.active_turn.is_some())
        || state.active.iter().any(|run| run.thread_id == thread_id);
    if let Some(lane) = state.lanes.get_mut(thread_id) {
        lane.stop_requested = false;
        if !run_attached && lane.pumping {
            let generation = lane.pump_generation.wrapping_add(1);
            *lane = store::ThreadLane {
                thread_id: thread_id.to_owned(),
                active_turn: None,
                // Deletion already dropped the old backlog. The resume route appends the one row it
                // is requeueing after this reset; no cancelled queue entry may leak back.
                queue: Vec::new(),
                pumping: false,
                stop_requested: false,
                pump_generation: generation,
            };
        }
    }

    Some(undo)
}

/// Restores every projection changed by [`reactivate_thread`] after a failed resume write.
pub(crate) fn rollback_thread_reactivation(
    state: &mut SessionState,
    thread_id: &str,
    undo: &ThreadReactivationUndo,
) {
    if let Some(thread) = state.threads.get_mut(thread_id) {
        thread.inactive = undo.inactive;
        thread.inactive_at = undo.inactive_at;
    }
    state.thread_order = undo.order.clone();
    state.thread_labels = undo.labels.clone();
    state.active_thread = undo.active_thread.clone();

    // The lane reset is part of the same undo transaction. Restoring the old generation also lets
    // a still-draining pre-revival pump finish its own cleanup after a failed resume write.
    if let Some(lane) = &undo.lane {
        state.lanes.insert(thread_id.to_owned(), lane.clone());
    } else {
        state.lanes.remove(thread_id);
    }

    if let Some(ledger) = &undo.ledger {
        state
            .record
            .extra
            .insert("inactiveThreads".to_owned(), ledger.clone());
    } else {
        state.record.extra.remove("inactiveThreads");
    }
}

/// Removes one revived id from the durable retirement ledger, dropping the key when empty.
fn clear_inactive_ledger(state: &mut SessionState, thread_id: &str) {
    let remove_key = if let Some(value) = state.record.extra.get_mut("inactiveThreads") {
        if let Some(ids) = value.as_array_mut() {
            ids.retain(|id| id.as_str() != Some(thread_id));
            ids.is_empty()
        } else {
            true
        }
    } else {
        false
    };

    if remove_key {
        state.record.extra.remove("inactiveThreads");
    }
}

impl SessionStore {
    // ------------------------------------------------------------------
    // The DISPLAY LANE (`setThreadContextLane`, `harness.ts:10951-10979`)
    // ------------------------------------------------------------------
    //
    // This pair is the writer the compaction plugin's `PluginRuntime` adapter calls and the reader
    // the store's recorder already consults (`SessionState::context_lane_of`,
    // `sessions.ts:2745`). Keeping both on the STORE (rather than on the plugin) is what makes the
    // lane one authority: a live event's stamp and a restored document's fold read the same field.
    //
    // Unknown conversations REFUSE (`threadStateOf` throws in TS), which is why these return
    // `Result`: the compaction plugin turns a refusal into a diagnostic and keeps the compaction
    // running, exactly as `bumpLane`'s try/catch does.

    /// One conversation's CURRENT display lane (`getContextLane`), `None` for lane 0.
    ///
    /// `Some(0)` is never returned: [`LaneStamp`] normalizes a stored 0 to absence, which is the
    /// rule that keeps a never-compacted session byte-identical to the pre-lane document.
    ///
    /// # Errors
    ///
    /// [`unknown_thread`] for a conversation this session does not hold - the same `HarnessError`
    /// shape every other thread member raises.
    pub fn thread_context_lane(
        &self,
        session_id: &str,
        thread_id: &str,
    ) -> Result<Option<u64>, ApiError> {
        let inner = self.lock();
        let state = inner
            .session(session_id)
            .ok_or_else(|| store::session_not_found(session_id))?;

        if state.thread(thread_id).is_none() {
            return Err(unknown_thread(thread_id));
        }

        Ok(state.context_lane_of(Some(thread_id)))
    }

    /// Whether one session still holds a LIVE conversation (`api.threads.getContextLane`'s lookup
    /// half, hoisted so a plugin can drop an undo marker for a purged conversation without
    /// inventing a write). Soft-deleted rows remain readable by id for audit, but are not live
    /// execution targets and must not keep plugin undo state alive.
    #[must_use]
    pub fn has_thread(&self, session_id: &str, thread_id: &str) -> bool {
        self.lock().session(session_id).is_some_and(|state| {
            state
                .thread(thread_id)
                .is_some_and(|thread| thread.inactive != Some(true))
        })
    }

    /// Moves one conversation's display lane (`setThreadContextLane`).
    ///
    /// The write is a REAL durable commit: the lane lives on `HarnessThreadRecord.context_lane`,
    /// which `SessionState::write_core_into` serializes into `core.threads[].contextLane`, so the
    /// next event the recorder stamps and the fold a restart rebuilds see one number. A lane of 0
    /// clears the key rather than writing it (`LaneStamp`), matching TS's
    /// `delete target.record.contextLane`.
    ///
    /// NOTHING IS PUBLISHED. The lane is internal-only (issue 0017 "Out of scope": no lane REST
    /// route and no lane on a conversation row), so TS's `notifyStateChange('thread')` is a
    /// PERSISTENCE signal, not a wire event; this crate's persistence is the commit below. The
    /// session counter still moves because every commit reports one revision.
    ///
    /// # Errors
    ///
    /// [`unknown_thread`] before anything mutates, and the persistence writer's refusal (with the
    /// prior state restored under the same guard) when the document cannot be written.
    pub fn set_thread_context_lane(
        &self,
        session_id: &str,
        thread_id: &str,
        lane: u64,
    ) -> Result<(), ApiError> {
        let mut inner = self.lock();
        let state = inner
            .session_mut(session_id)
            .ok_or_else(|| store::session_not_found(session_id))?;

        if state.thread(thread_id).is_none() {
            return Err(unknown_thread(thread_id));
        }

        // The undo point a failed document write rolls back to; `durable_record` is what every
        // other thread mutation snapshots before it mutates (`store/threads.rs`'s delete/cancel).
        let before = state.durable_record();

        if let Some(thread) = state.thread_mut(thread_id) {
            thread.context_lane = LaneStamp::of(Some(lane));
        }

        let mut outcome = store::CommitOutcome::touch(session_id);

        self.commit(&inner, session_id, &mut outcome)
            .map(|_revision| ())
            .inspect_err(|_error| {
                self.rollback_state(&mut inner, session_id, &before);
            })
    }

    // ------------------------------------------------------------------
    // The run-loop plugin seam (`turn.before`'s write half)
    // ------------------------------------------------------------------
    //
    // The four operations below are the store's answers to `plugin::TurnControls`: the transcript
    // rewrite compaction commits, the owner-checked park/unpark pair, and the run-terminal lift. TS
    // keeps the park owner on the thread state (`harness.ts:8444 parkOwner`) and the transcript on
    // the agent's live messages array; this crate keeps the owner beside the sessions in
    // `StoreInner` (in-memory only, like `steer_tx`) and the transcript on the thread record, which
    // is the same place the recorder and the fold already read.
    //
    // None of these publishes a lane or a transcript ROW on the wire: issue 0017 keeps the lane
    // internal, and `replace_history` is a persistence notification in TS (`agent_message`), not a
    // public thread event. They do bump the hub counters a client watches for staleness.

    /// Replaces one conversation's committed transcript (`turn.before`'s `replaceHistory`).
    ///
    /// Unlike the host's transcript editor there is NO live-work guard: the caller IS the run,
    /// sitting at its own boundary, and refusing the write would make context compaction impossible
    /// (`harness.ts:10626-10640` states the same exception). The write is a real durable commit and
    /// the previous record is restored when the document cannot be written.
    ///
    /// # Errors
    ///
    /// [`unknown_thread`] before anything mutates, and the persistence writer's refusal.
    pub fn replace_thread_transcript(
        &self,
        session_id: &str,
        thread_id: &str,
        messages: &[HarnessMessage],
    ) -> Result<(), ApiError> {
        let mut inner = self.lock();
        let state = inner
            .session_mut(session_id)
            .ok_or_else(|| store::session_not_found(session_id))?;

        if state.thread(thread_id).is_none() {
            return Err(unknown_thread(thread_id));
        }

        let before = state.durable_record();
        state.set_transcript(thread_id, messages.to_vec());

        // The transcript is its own counter (`api-events.ts:302-306`: the writer owns the bump), and
        // the session counter still moves because every commit reports one revision.
        let key = store::thread_key(session_id, thread_id);
        let mut outcome = store::CommitOutcome::touch(session_id);
        outcome
            .bumps
            .push(("transcript".to_owned(), Some(key.clone())));
        outcome.bumps.push(("thread".to_owned(), Some(key)));

        self.commit(&inner, session_id, &mut outcome)
            .map(|_revision| ())
            .inspect_err(|_error| {
                self.rollback_state(&mut inner, session_id, &before);
            })
    }

    /// Parks a conversation under `owner` (`pauseThreadState`, `harness.ts:10278-10298`).
    ///
    /// It is a roster status, not a suspension: the run inside the hook keeps going, and a second
    /// park is an idempotent no-op that does NOT transfer ownership. A park taken here survives
    /// until the same owner resumes it or the run loop lifts it at the run-terminal boundary.
    ///
    /// # Errors
    ///
    /// [`unknown_thread`] before anything mutates, and the persistence writer's refusal.
    pub fn pause_thread(
        &self,
        session_id: &str,
        thread_id: &str,
        owner: &str,
    ) -> Result<(), ApiError> {
        let mut inner = self.lock();
        let state = inner
            .session_mut(session_id)
            .ok_or_else(|| store::session_not_found(session_id))?;

        let Some(thread) = state.thread(thread_id) else {
            return Err(unknown_thread(thread_id));
        };

        if thread.status == "paused" {
            // A second park is a no-op and never steals the existing owner.
            return Ok(());
        }

        let before = state.durable_record();
        state.set_thread_status(thread_id, ThreadLifecycle::Paused);

        let row = read::thread_row_of(state, thread_id);

        // The `state` borrow ends at its last use above; the owner table is a sibling field of the
        // same guarded store, so it is touched only after that read. An EMPTY owner stays absent:
        // that is TS's ownerless park (`parkOwner === undefined`), which any caller may lift.
        if !owner.is_empty() {
            inner.park_owners.insert(
                (session_id.to_owned(), thread_id.to_owned()),
                owner.to_owned(),
            );
        }

        let mut outcome = store::CommitOutcome::touch(session_id);

        outcome = outcome.with_event(read_thread_emit(
            "thread.upsert",
            session_id,
            thread_id,
            &json!({ "thread": row }),
        ));

        self.commit(&inner, session_id, &mut outcome)
            .map(|_revision| ())
            .inspect_err(|_error| {
                self.rollback_state(&mut inner, session_id, &before);
            })
    }

    /// Lifts a park (`resumeThreadState`, `harness.ts:10300-10320`).
    ///
    /// `owner` is `Some` only for a plugin lifting its own park; a host/run-loop lift passes `None`
    /// and reaches whatever park is there, which is the escape hatch the host send path also uses.
    /// The target status is `running` while this conversation still has a live run attached and
    /// `idle` otherwise, exactly the pair TS chooses.
    ///
    /// Returns `false` for a conversation that is not parked, or a park owned by a different plugin.
    ///
    /// # Errors
    ///
    /// [`unknown_thread`] for a conversation this session does not hold, and the persistence
    /// writer's refusal.
    pub fn resume_thread(
        &self,
        session_id: &str,
        thread_id: &str,
        owner: Option<&str>,
    ) -> Result<bool, ApiError> {
        let mut inner = self.lock();
        let key = (session_id.to_owned(), thread_id.to_owned());

        // The holder is read from the sibling field BEFORE the session borrow starts: the owner
        // check must answer without touching the session twice, and the table and the sessions are
        // disjoint members of the same guarded store.
        let holder = inner.park_owners.get(&key).cloned();

        let state = inner
            .session_mut(session_id)
            .ok_or_else(|| store::session_not_found(session_id))?;

        let parked = state
            .thread(thread_id)
            .is_some_and(|thread| thread.status == "paused");

        if !parked {
            return Ok(false);
        }

        if let (Some(holder), Some(caller)) = (holder.as_deref(), owner)
            && holder != caller
        {
            return Ok(false);
        }

        let running = state
            .lanes
            .get(thread_id)
            .is_some_and(|lane| lane.active_turn.is_some())
            || state.active.iter().any(|run| run.thread_id == thread_id);

        let before = state.durable_record();
        state.set_thread_status(
            thread_id,
            if running {
                ThreadLifecycle::Running
            } else {
                ThreadLifecycle::Idle
            },
        );

        let row = read::thread_row_of(state, thread_id);

        // `state` is no longer borrowed; clear the owner on the sibling field.
        inner.park_owners.remove(&key);
        let mut outcome = store::CommitOutcome::touch(session_id);

        outcome = outcome.with_event(read_thread_emit(
            "thread.upsert",
            session_id,
            thread_id,
            &json!({ "thread": row }),
        ));

        self.commit(&inner, session_id, &mut outcome)
            .map(|_revision| true)
            .inspect_err(|_error| {
                self.rollback_state(&mut inner, session_id, &before);
            })
    }

    /// Lifts a PLUGIN park left on a conversation at the END of one run.
    ///
    /// This is the run loop's half of the rule the compaction plugin's `turn.after` performs inside
    /// TS (`unpark(threadId)`, `context-compaction.plugin.ts:2831`): a summarize pass parks for the
    /// boundary and must not leave the conversation parked once the answer arrived or the run died.
    /// The lift is ownerless on purpose - the run loop is the host, and TS's `unpark` calls the
    /// ownerless `api.threads.resume` too.
    ///
    /// A park with NO recorded owner is deliberately left alone: it is either a host/decision park
    /// (TS lets it outlive the run until a host send resumes it) or a park restored from a document.
    /// A conversation that is not parked, or holds only an ownerless park, is a no-op.
    pub fn resume_plugin_park(&self, session_id: &str, thread_id: &str) {
        let owned = self
            .lock()
            .park_owners
            .contains_key(&(session_id.to_owned(), thread_id.to_owned()));

        if owned {
            let _ = self.resume_thread(session_id, thread_id, None);
        }
    }

    /// One conversation's row, as a detached copy - what `thread.idle` delivers.
    #[must_use]
    pub fn thread_record(&self, session_id: &str, thread_id: &str) -> Option<HarnessThreadRecord> {
        self.lock()
            .session(session_id)
            .and_then(|state| state.thread(thread_id))
            .cloned()
    }

    /// `POST /sessions/{id}/threads` (`api.ts:2482-2520`): bind a new conversation.
    pub async fn create_thread(&self, id: &str, body: &Value) -> HarnessResult<(Value, u64)> {
        let agent = body
            .get("agent")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|agent| !agent.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| {
                let inner = self.lock();

                inner
                    .session(id)
                    .map(SessionState::primary_agent)
                    .unwrap_or_default()
            });
        let label = body
            .get("label")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|label| !label.is_empty())
            .map(str::to_owned);

        let mut inner = self.lock();
        let state = inner
            .session_mut(id)
            .ok_or_else(|| store::session_not_found(id))?;

        if !state.roster().contains(&agent) {
            return Err(ApiError::not_found(format!(
                "Agent \"{agent}\" is not a member of session \"{id}\"."
            )));
        }

        // The bound counts LIVE rows only (`engine/harness.ts:8047-8050` filters `inactive !==
        // true`): W8b's soft delete MARKS instead of removing, and a marked row holds no slot —
        // freeing it is the whole point of the release.
        let live = state
            .threads
            .values()
            .filter(|thread| thread.inactive != Some(true))
            .count();

        if live >= MAX_THREADS {
            // 500, not 409 and not 429: the reference wraps NOTHING around the kernel's refusal on
            // this route, so the throw reaches the listener's uncaught handler
            // (`handler.ts:319-320`), which is where 500 + `{error:{message}}` comes from. The
            // sentence is the runtime's own, quoted with the count this gate compared against.
            return Err(thread_cap_roster_error(live));
        }

        let at = crate::events::now_millis();
        let before = state.durable_record();
        let host = body
            .get("origin")
            .and_then(Value::as_str)
            .is_some_and(|origin| origin == "host");
        // The contract's REST spelling is snake_case `owner_thread_id` (`contract::CreateSessionThreadRequest`);
        // the camelCase half is accepted too, because the TS route reads a camelCase body and an old
        // client must keep working.
        let owner_thread_id = body
            .get("owner_thread_id")
            .or_else(|| body.get("ownerThreadId"))
            .and_then(Value::as_str);
        let record = state.create_thread(
            &agent,
            if host {
                ThreadOrigin::Host
            } else {
                ThreadOrigin::Agent
            },
            owner_thread_id,
            label.as_deref(),
        );
        let thread_id = record.id.clone();

        state.touch_idle(at, self.config.idle_ms);

        let row = read::thread_row_of(state, &thread_id);
        // `total` is the ROSTER's size, and a soft-deleted row is off the roster (the reference's
        // `threadRoster` filters `inactive !== true`), so the figure counts live rows.
        let total = state
            .threads
            .values()
            .filter(|thread| thread.inactive != Some(true))
            .count();
        // The stream contract carries exactly one `thread` row (no roster `total` member). Keep the
        // store's legacy create receipt total separate from the wire event payload.
        let event_payload = json!({ "thread": row.clone() });
        let payload = json!({
            "thread": row,
            "total": u64::try_from(total).unwrap_or(u64::MAX),
        });

        // `with_event` owns the roster and conversation bumps; adding `threads` here as well would
        // advance the roster twice for one create and make REST/stream revisions disagree.
        let mut outcome = store::CommitOutcome::touch(id);
        outcome = outcome.with_event(read_thread_emit(
            "thread.upsert",
            id,
            &thread_id,
            &event_payload,
        ));

        let revision = self
            .commit(&inner, id, &mut outcome)
            .inspect_err(|_error| {
                self.rollback_state(&mut inner, id, &before);
            })?;

        Ok((payload, revision))
    }

    /// `GET /sessions/{id}/threads` (`api.ts:2440-2462`): the roster, paged, in creation order.
    pub async fn list_threads(&self, id: &str, query: &Query) -> Result<Value, ApiError> {
        let epoch = self.hub().epoch().to_string();
        let page = paging_query(query, &epoch)?;
        let inner = self.lock();
        let state = inner
            .session(id)
            .ok_or_else(|| store::session_not_found(id))?;

        // A soft-deleted row is OFF the roster (`threadRoster`, `harness.ts:8628-8631`, filters
        // `inactive !== true`; the handle plane and this route share it): the row survives for a
        // host read by id, and the page never names it.
        let rows: Vec<contract::ThreadSummary> = state
            .thread_ids()
            .into_iter()
            .filter(|thread_id| {
                state
                    .threads
                    .get(thread_id)
                    .is_some_and(|thread| thread.inactive != Some(true))
            })
            .filter_map(|thread_id| read::thread_row_of(state, &thread_id))
            .collect();
        let total = rows.len();
        let slice = paging::slice_page(rows, page.cursor, page.limit, Some(total));

        Ok(paging::page_slice_body(
            &epoch,
            slice,
            self.hub().revision("threads", Some(&state.record.id)),
            crate::events::now_millis(),
        ))
    }

    /// `GET /sessions/{id}/threads/{threadId}` (`api.ts:2464-2480`).
    pub async fn get_thread(&self, id: &str, thread_id: &str) -> Result<Value, ApiError> {
        let inner = self.lock();
        let state = inner
            .session(id)
            .ok_or_else(|| store::session_not_found(id))?;

        if state.thread(thread_id).is_none() {
            return Err(unknown_thread(thread_id));
        }

        // The document size is part of the resource (`api-reads.ts:566 transcript_bytes`), and an
        // unreadable conversation states none (`thread_messages` is the live transcript only).
        let transcript_bytes = state
            .thread_messages(thread_id)
            .map(|messages| read::document_bytes(&messages));

        Ok(json!({
            "thread": read::thread_resource_of(state, thread_id, self.hub(), transcript_bytes),
        }))
    }

    /// `DELETE /sessions/{id}/threads/{threadId}` (`api.ts:2522-2560`).
    ///
    /// A conversation with work in flight refuses, because the run would outlive the roster row its events
    /// address; its BACKLOG is dropped by the delete, which is what "cancelled" means here.
    pub async fn delete_thread(&self, id: &str, thread_id: &str) -> Result<Value, ApiError> {
        let (
            revision,
            released_ids,
            deleted_thread_ids,
            descendants,
            removed_turns,
            dropped_queued,
        ) = {
            let mut inner = self.lock();
            let state = inner
                .session_mut(id)
                .ok_or_else(|| store::session_not_found(id))?;

            let orphan = state.thread(thread_id).is_none();
            let has_orphan_turns = orphan && orphan_has_turns(state, thread_id);

            // A row-less legacy branch is still a branch address, not a conversation to soft-delete.
            if orphan && let Some(branch) = state.branch_record_of(thread_id) {
                return Err(rest_delete_error(thread_id, branch_delete_refusal(branch)));
            }

            if state
                .thread(thread_id)
                .is_some_and(|thread| thread.inactive == Some(true))
                || (orphan
                    && (!has_orphan_turns
                        || read::inactive_thread_ids_of(state)
                            .is_some_and(|ids| ids.iter().any(|id| id == thread_id))))
            {
                // REST does not make an already-retired id idempotent: the protocol's 404 tells the
                // caller that the conversation is no longer discoverable. The model door retains its
                // separate idempotent receipt behavior.
                return Err(unknown_thread(thread_id));
            }

            if orphan && !has_orphan_turns {
                return Err(unknown_thread(thread_id));
            }

            if state.active_run_of(thread_id).is_some() {
                return Err(ApiError::conflict(format!(
                    "Thread \"{thread_id}\" still has live work; wait for it to stop before deleting it."
                )));
            }

            // A conversation the store is still pumping has a lane with an active turn even when the run
            // itself has already been handed to the executor.
            if state
                .lanes
                .get(thread_id)
                .and_then(|lane| lane.active_turn.as_ref())
                .is_some()
            {
                return Err(session_busy_error(id, "delete this conversation"));
            }

            let at = crate::events::now_millis();
            let before = state.durable_record();
            let previous_lanes = state.lanes.clone();
            let previous_steer_tx = state.steer_tx.clone();
            let previous_branch_records = state.branch_records.clone();
            let previous_branch_threads = state.branch_threads.clone();

            // Count the retired set BEFORE the mutation. Turns are retained, so these are retirement
            // counts rather than destruction counts; the family includes branches whose rows may have
            // been detached by the legacy implementation.
            let family = delete_family(state, thread_id);
            let descendants = descendant_threads(state, thread_id)
                .into_iter()
                .filter(|candidate| {
                    state.thread(candidate).is_some_and(|thread| {
                        thread.origin == store::origin_str(contract::ThreadOrigin::Host)
                    })
                })
                .count();
            let removed_turns = state
                .turn_ids()
                .into_iter()
                .filter(|turn_id| {
                    state.turn(turn_id).is_some_and(|turn| {
                        turn.record
                            .thread_id
                            .as_deref()
                            .is_some_and(|owner| family.iter().any(|candidate| candidate == owner))
                    })
                })
                .count();
            let dropped_queued = state
                .queue
                .iter()
                .chain(state.lanes.values().flat_map(|lane| lane.queue.iter()))
                .filter(|turn_id| {
                    state.turn(turn_id).is_some_and(|turn| {
                        turn.record
                            .thread_id
                            .as_deref()
                            .is_some_and(|owner| family.iter().any(|candidate| candidate == owner))
                    })
                })
                .count();

            // Both REST and the model door use the same soft-delete mutation. REST asks it to retain
            // branch rows as inactive audit records instead of performing the model door's hard purge.
            let receipt = if orphan {
                delete_orphan_thread(state, thread_id, true)
            } else {
                delete_thread_with_options(state, thread_id, true)
            }
            .map_err(|message| rest_delete_error(thread_id, message))?;

            let mut released_ids = receipt["removedThreadIds"]
                .as_array()
                .cloned()
                .unwrap_or_default()
                .into_iter()
                .filter_map(|value| value.as_str().map(str::to_owned))
                .collect::<Vec<String>>();
            released_ids.extend(
                receipt["removedBranchIds"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default()
                    .into_iter()
                    .filter_map(|value| value.as_str().map(str::to_owned)),
            );
            if released_ids.is_empty() {
                released_ids.push(thread_id.to_owned());
            }
            // The durable family and the receipt's actual cascade are both needed: legacy pruning can
            // remove a row while invocation-linked branches still need their owned instances closed.
            let deleted_thread_ids = collect_deleted_thread_ids(&family, thread_id, &receipt);

            state.touch_idle(at, self.config.idle_ms);

            // Publish one roster invalidation per released id. Retained rows carry their inactive
            // marker in a contract-valid full `thread` payload; row-less legacy/branch orphans use the
            // pure `thread.removed` invalidation. Bumps are explicit and unique per resource, so a
            // cascaded delete cannot move the roster counter once per descendant.
            let mut outcome = store::CommitOutcome::default();
            outcome
                .bumps
                .push(("threads".to_owned(), Some(id.to_owned())));
            outcome
                .bumps
                .push(("turns".to_owned(), Some(id.to_owned())));
            outcome
                .bumps
                .push(("queue".to_owned(), Some(id.to_owned())));
            outcome
                .bumps
                .push(("session".to_owned(), Some(id.to_owned())));

            for released in &released_ids {
                let key = store::thread_key(id, released);
                outcome.bumps.push(("thread".to_owned(), Some(key)));

                if let Some(row) = read::thread_row_of(state, released) {
                    outcome.events.push(read_thread_emit(
                        "thread.upsert",
                        id,
                        released,
                        &json!({ "thread": row }),
                    ));
                } else {
                    outcome.events.push(read_thread_emit(
                        "thread.removed",
                        id,
                        released,
                        &json!({ "thread_id": released }),
                    ));
                }
            }

            let descendants = u64::try_from(descendants).unwrap_or(u64::MAX);
            let removed_turns = u64::try_from(removed_turns).unwrap_or(u64::MAX);
            let dropped_queued = u64::try_from(dropped_queued).unwrap_or(u64::MAX);
            let revision = self
                .commit(&inner, id, &mut outcome)
                .inspect_err(|_error| {
                    // `rollback_state` deliberately preserves live lanes/channels from the current
                    // state. Put the pre-delete handles back first so a failed write cannot lose an
                    // idle lane or a live steering channel while rebuilding the durable record.
                    if let Some(state) = inner.sessions.get_mut(id) {
                        state.lanes = previous_lanes.clone();
                        state.steer_tx = previous_steer_tx.clone();
                    }
                    self.rollback_state(&mut inner, id, &before);
                    if let Some(state) = inner.sessions.get_mut(id) {
                        state.lanes = previous_lanes.clone();
                        state.steer_tx = previous_steer_tx.clone();
                        state.branch_records = previous_branch_records.clone();
                        state.branch_threads = previous_branch_threads.clone();
                    }
                })?;

            (
                revision,
                released_ids,
                deleted_thread_ids,
                descendants,
                removed_turns,
                dropped_queued,
            )
        };

        // POST-COMMIT CLEANUP: the scoped store guard is released before either host's asynchronous
        // close. Awaiting here gives REST callers a completion guarantee: when DELETE returns,
        // every browser/canvas entry owned by the deleted family has finished disposal. A commit
        // failure returns above this seam, so rollback can never lose live instances.
        let _disposed = self
            .dispose_background_instances_for_threads(id, &deleted_thread_ids)
            .await;

        Ok(json!({
            "deleted": true,
            "threadId": thread_id,
            "sessionId": id,
            "droppedQueued": dropped_queued,
            "removedDescendants": descendants,
            "removedTurns": removed_turns,
            "releasedThreadIds": released_ids,
            "revision": revision,
        }))
    }

    /// Schedules the synchronous model door's post-commit host cleanup.
    ///
    /// REST deletion awaits the same primitive directly. `threadDelete` cannot await without
    /// changing its public synchronous port, so it spawns onto the current Tokio runtime and
    /// returns after the durable save; cleanup is therefore best-effort asynchronous from that
    /// caller's perspective. Outside a runtime, a short-lived current-thread runtime on a dedicated
    /// thread provides the same safe fallback instead of dropping the cleanup.
    fn schedule_background_instance_disposal(
        &self,
        session_id: &str,
        thread_ids: std::collections::HashSet<String>,
    ) {
        let session_id = session_id.to_owned();

        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let store = self.clone();
            handle.spawn(async move {
                store
                    .dispose_background_instances_for_threads(&session_id, &thread_ids)
                    .await;
            });
            return;
        }

        let store = self.clone();
        std::thread::spawn(move || {
            let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            else {
                return;
            };
            runtime
                .block_on(store.dispose_background_instances_for_threads(&session_id, &thread_ids));
        });
    }
}

/// One hub event addressed at a conversation (`api-events.ts:320`'s target set).
#[must_use]
pub(crate) fn read_thread_emit(
    kind: &str,
    session_id: &str,
    thread_id: &str,
    payload: &Value,
) -> store::HubEmit {
    store::HubEmit {
        kind: kind.to_owned(),
        targets: vec![
            ("threads".to_owned(), Some(session_id.to_owned())),
            (
                "thread".to_owned(),
                Some(store::thread_key(session_id, thread_id)),
            ),
        ],
        thread_id: Some(thread_id.to_owned()),
        turn_id: None,
        payload: payload.clone(),
        ops: Vec::new(),
    }
}

/// Every conversation whose OWNER chain reaches `root` (`sessions.ts:7590 isDescendantThread`).
///
/// The walk is transitive on purpose: `harness.stopThread` cascades to a delegated child, so a stop
/// that named only the parent would abort the child's run while its lane kept claiming work.
#[must_use]
fn descendant_threads(state: &SessionState, root: &str) -> Vec<String> {
    let mut found: Vec<String> = Vec::new();
    let mut frontier: Vec<String> = vec![root.to_owned()];

    while let Some(parent) = frontier.pop() {
        for thread_id in state.thread_ids() {
            if found.iter().any(|seen| seen == &thread_id) || thread_id == root {
                continue;
            }

            let owned = state
                .thread(&thread_id)
                .is_some_and(|thread| thread.owner_thread_id.as_deref() == Some(parent.as_str()));

            if owned {
                found.push(thread_id.clone());
                frontier.push(thread_id);
            }
        }
    }

    found
}

/// The complete persistent/branch family touched by a delete, including an orphan whose root row
/// is already gone. Branch ownership is expanded to a fixed point so nested forks cannot escape
/// the cascade merely because their immediate parent was detached by an older build.
fn delete_family(state: &SessionState, root: &str) -> Vec<String> {
    let mut family = vec![root.to_owned()];
    family.extend(descendant_threads(state, root));

    loop {
        let before = family.len();
        for branch in &state.branch_records {
            let owned = branch
                .thread_id
                .as_deref()
                .is_some_and(|owner| family.iter().any(|id| id == owner))
                || branch
                    .source_thread_id
                    .as_deref()
                    .is_some_and(|owner| family.iter().any(|id| id == owner))
                || branch
                    .source_branch_id
                    .as_deref()
                    .is_some_and(|owner| family.iter().any(|id| id == owner))
                || family.contains(&branch.branch_id);

            if owned && !family.contains(&branch.branch_id) {
                family.push(branch.branch_id.clone());
            }
        }

        if family.len() == before {
            break;
        }
    }

    family
}

/// The complete ownership set for background-instance disposal.
///
/// `family` is captured BEFORE the mutation (retained inactive rows and pruned legacy rows still
/// matter), while the receipt supplies invocation-linked branch ids found during the actual cascade.
/// The root is always included so a row-less turn-only orphan still closes its own entries.
fn collect_deleted_thread_ids(
    family: &[String],
    root: &str,
    receipt: &Value,
) -> std::collections::HashSet<String> {
    let mut ids: std::collections::HashSet<String> = family.iter().cloned().collect();
    ids.insert(root.to_owned());

    for key in ["removedThreadIds", "removedBranchIds", "releasedThreadIds"] {
        if let Some(values) = receipt.get(key).and_then(Value::as_array) {
            ids.extend(values.iter().filter_map(Value::as_str).map(str::to_owned));
        }
    }

    ids
}

/// Whether a row-less delete target owns work anywhere in its persistent or branch family.
///
/// The REST guard and the store share this predicate so a legacy hard-detach cannot hide a
/// descendant's turns behind a false `Unknown thread` response. The family walk is bounded by the
/// roster/branch maps themselves and is cycle-safe because ids are deduplicated.
pub(crate) fn orphan_has_turns(state: &SessionState, thread_id: &str) -> bool {
    let family = delete_family(state, thread_id);

    state.turns.values().any(|turn| {
        turn.record
            .thread_id
            .as_deref()
            .is_some_and(|owner| family.iter().any(|candidate| candidate == owner))
    })
}

/// Expands one conversation's branch cascade to a fixed point.
///
/// A fork can be created from another fork. Including each newly found branch in the linkage set
/// makes the next pass claim its children through `thread_id`, `source_thread_id`, or
/// `source_branch_id`, while the invocation predicates preserve the original defensive fallbacks.
fn branch_cascade(state: &SessionState, root: &str, owned_invocations: &[String]) -> Vec<String> {
    let mut family = vec![root.to_owned()];
    let mut cascade = Vec::new();

    loop {
        let before = family.len();

        for branch in &state.branch_records {
            if cascade.contains(&branch.branch_id) {
                continue;
            }

            let owned = branch.branch_id == root
                || owned_invocations.contains(&branch.branch_id)
                || branch
                    .thread_id
                    .as_deref()
                    .is_some_and(|owner| family.iter().any(|id| id == owner))
                || branch.source_thread_id.as_deref().is_some_and(|owner| {
                    family.iter().any(|id| id == owner)
                        || owned_invocations.iter().any(|id| id == owner)
                })
                || branch
                    .source_branch_id
                    .as_deref()
                    .is_some_and(|owner| family.iter().any(|id| id == owner));

            if owned {
                family.push(branch.branch_id.clone());
                cascade.push(branch.branch_id.clone());
            }
        }

        if family.len() == before {
            break;
        }
    }

    cascade
}

impl SessionStore {
    /// `POST /sessions/{id}/threads/{threadId}/cancel` (`api.ts:3487-3517` +
    /// `sessions.ts:7618-7730 cancelThread`).
    ///
    /// The stop is a STATE, not a deletion: the conversation stays in the roster as `stopped`, its
    /// queued turns end as `cancelled` rows (the record is append-only until a reset, so a reload still
    /// shows what was stopped), and only THIS conversation's owner questions expire — a sibling lane may
    /// still be waiting for its owner.
    ///
    /// `cancelled` reports whether live work was aborted or a queued turn dropped; an idle conversation
    /// is still marked stopped and the call is still a success (`sessions.ts:7612-7613`).
    pub async fn cancel_thread(&self, id: &str, thread_id: &str) -> Result<Value, ApiError> {
        let mut inner = self.lock();
        // The cancellation and every dropped row share one post-lock timestamp, after any recorder
        // that won the guard has stamped its last event.
        let at = crate::events::now_millis();
        let state = inner
            .session_mut(id)
            .ok_or_else(|| store::session_not_found(id))?;

        if state.thread(thread_id).is_none() {
            return Err(unknown_thread(thread_id));
        }

        // The thread plus everything its stop cascades to (`sessions.ts:7636-7639`).
        let stopped: Vec<String> = {
            let mut names = vec![thread_id.to_owned()];
            names.extend(descendant_threads(state, thread_id));

            names
        };

        let mut cancelled = false;
        let mut dropped: Vec<String> = Vec::new();
        let mut dropped_terminal_ops: Vec<(String, Vec<Value>)> = Vec::new();

        // Signal OUR classification BEFORE aborting (`sessions.ts:7641-7649`): the executor rejects the
        // run with its own cancel error, and `cancel_requested` is what records the turn as `cancelled`
        // rather than `error`. An idle lane needs no flag.
        for target in &stopped {
            if let Some(lane) = state
                .lanes
                .get_mut(target)
                .filter(|lane| lane.active_turn.is_some())
            {
                lane.stop_requested = true;
            }
        }

        for run in &mut state.active {
            if stopped.iter().any(|target| target == &run.thread_id) {
                run.cancel_requested = true;
                run.cancel.cancel();
                cancelled = true;
            }
        }

        // The backlogs: every cascaded lane, then the legacy queue entries addressed at one of them
        // (`sessions.ts:7674-7707`).
        for target in &stopped {
            if let Some(lane) = state.lanes.get_mut(target) {
                dropped.extend(std::mem::take(&mut lane.queue));
            }
        }

        let legacy: Vec<String> = state.queue.clone();

        for turn_id in legacy {
            let addressed_here = state
                .turns
                .get(&turn_id)
                .and_then(|turn| turn.record.thread_id.clone())
                .is_some_and(|owner| stopped.iter().any(|target| target == &owner));

            if addressed_here {
                state.queue.retain(|existing| existing != &turn_id);
                dropped.push(turn_id);
            }
        }

        for turn_id in &dropped {
            if let Some(ops) = store::turns::settle_dropped_turn(state, turn_id, at) {
                cancelled = true;
                dropped_terminal_ops.push((turn_id.clone(), ops));
            }
        }

        // A run whose conversation is stopped but that has not settled yet keeps the session `running`
        // until its abort lands; the terminal settle frame then fixes the aggregate
        // (`sessions.ts:7715-7717`).
        // The questions this stop settled, in settlement order; the announce loop below turns each one
        // into an `action.closed`.
        let mut closed_actions: Vec<String> = Vec::new();

        for target in &stopped {
            state.set_thread_status(target, ThreadLifecycle::Stopped);

            // T16: the stop settled that conversation's unanswered questions, so each one announces
            // itself (`sessions.ts:2325-2335`); a sibling lane's questions stay open because the expiry
            // is scoped to THIS thread.
            closed_actions.extend(state.expire_actions(
                crate::store::session::ACTION_CANCELLED_MESSAGE,
                Some(target),
            ));
        }

        state.record.updated_at = at;
        state.touch_idle(at, self.config.idle_ms);

        let dropped_queued_tasks = u64::try_from(dropped.len()).unwrap_or(u64::MAX);

        // Every conversation in the stop cascade gets a full roster row, not a status-only hint.
        // The row is read after all statuses are stamped, and each conversation counter is bumped
        // once while the roster counter moves once for the whole commit.
        let mut outcome = store::CommitOutcome::touch(id);
        outcome
            .bumps
            .push(("threads".to_owned(), Some(id.to_owned())));
        outcome
            .bumps
            .push(("turns".to_owned(), Some(id.to_owned())));
        outcome
            .bumps
            .push(("queue".to_owned(), Some(id.to_owned())));

        for target in &stopped {
            outcome
                .bumps
                .push(("thread".to_owned(), Some(store::thread_key(id, target))));
            let row = read::thread_row_of(state, target).map_or(Value::Null, |row| json!(row));
            outcome.events.push(read_thread_emit(
                "thread.upsert",
                id,
                target,
                &json!({ "thread": row }),
            ));
        }

        // A dropped queued row was already visible as `queued` to this or another subscriber. Emit
        // its terminal row, display fold and usage patch in the same order as run settlement.
        for (turn_id, ops) in dropped_terminal_ops {
            store::turns::append_terminal_turn_outcome(
                &mut outcome,
                self,
                state,
                id,
                &turn_id,
                ops,
            );
        }

        // T16: one `action.closed` per question this stop settled, each moving the `actions` counter
        // once (`api.ts:1126-1138`).
        for request_id in &closed_actions {
            outcome = outcome.event(
                "action.closed",
                &[("actions", Some(id))],
                Some(thread_id),
                None,
                json!({
                    "action_closed": {
                        "request_id": request_id,
                        "reason": store::actions::action_closed_reason(
                            crate::store::session::ACTION_CANCELLED_MESSAGE,
                        ),
                    }
                }),
            );
        }

        // The queue and aggregate header are part of the same commit. The session counter was
        // touched by `CommitOutcome::touch` and queue was bumped above, so this event adds no second
        // bump; its payload revision is reconciled by the publisher after the bump phase.
        let session_patch = json!({
            "session": read::session_state_patch_of(state, &self.hub),
        });
        outcome.events.push(store::HubEmit {
            kind: "session.updated".to_owned(),
            targets: vec![
                ("session".to_owned(), Some(id.to_owned())),
                ("queue".to_owned(), Some(id.to_owned())),
            ],
            thread_id: Some(thread_id.to_owned()),
            turn_id: None,
            payload: session_patch,
            ops: Vec::new(),
        });

        // The abort ALREADY happened, exactly as in TS, where `harness.stopThread` runs before
        // `persistOrThrow` (`sessions.ts:7652/7722`): a failed write means the stop is not durable, and
        // the run's own settle path reports the terminal status. Nothing is un-cancelled — a
        // `CancellationToken` has no undo, and pretending otherwise would lie about the live run.
        self.commit(&inner, id, &mut outcome)?;

        Ok(serde_json::to_value(contract::CancelThreadResult {
            cancelled,
            thread_id: thread_id.to_owned(),
            session_id: id.to_owned(),
            status: ThreadLifecycle::Stopped,
            dropped_queued_tasks,
            revision: outcome.revision,
        })
        .unwrap_or(Value::Null))
    }
}

/// The stream layer's existence checks (`ports::StreamExists`, `stream/mount.ts`).
///
/// A subscription is validated when it opens AND while it lives, and the stream may never materialize a
/// session to do it — these three reads walk the already-live maps and take the guard for one lookup
/// each. An EXPIRED or deleted session answers `false`, which is what makes the stream drop the
/// subscription instead of spinning on it (`stream/mount.ts:410-430`).
impl crate::ports::StreamExists for SessionStore {
    fn has_session(&self, session_id: &str) -> bool {
        self.lock().session(session_id).is_some()
    }

    fn has_thread(&self, session_id: &str, thread_id: &str) -> bool {
        self.lock().session(session_id).is_some_and(|state| {
            state
                .thread(thread_id)
                .is_some_and(|thread| thread.inactive != Some(true))
        })
    }

    fn has_turn(&self, session_id: &str, turn_id: &str) -> bool {
        self.lock()
            .session(session_id)
            .is_some_and(|state| state.turn(turn_id).is_some())
    }
}

// ---------------------------------------------------------------------------
// W8 — the thread RECORD VOCABULARY (`HarnessRunStopReason` + the roster/read doors)
// ---------------------------------------------------------------------------
//
// TypeScript origin: `types/index.ts` `HarnessRunStopReason` (`:5062-5119`, the CLOSED ten-member
// set), `harness.ts` `RESUMMABLE_RUN_STOP_REASONS` (`:964-977`) + `isResumableStopReason`
// (`:981-982`), `threadFamilyOf` (`:9399+`) + `familyOfCaller` (`:9567+`), `threadRoster`
// (`:8606-8633`), `modelThreadRosterOf` (`:8650-8677`), `branchRosterRows` + `threadRecordOfBranch`
// (`:9649+`), and the address resolver `threadAddressOf` (`:8493+`).
//
// THE W8b CONTRACT (what the next wave's gates read):
//   * `HarnessThreadRecord.stop_reason` is written by the turn loop's terminalization
//     (`src/turn.rs` -> `AgentLedger::note_stop`), one member of [`STOP_REASONS`] per exit, and
//     CLEARED at every run start (`AgentLedger::note_run_start`);
//   * `HarnessThreadRecord.inactive` / `inactive_at` are FIELDS ONLY until W8b's soft-delete
//     writer lands - the roster gate below and the read gate already read them, so W8b writes and
//     the doors react with no further change here;
//   * `threadSend` (W8b) resumes a `stopped` row ONLY on `Some(reason)` where
//     [`is_resumable_stop_reason`] is true; `threadDelete` (W8b) walks descendants and marks
//     inactive;
//   * [`thread_family`] is the ONE lineage rule both write doors and the read gate share (TS's
//     `threadFamilyOf`, applied in one place).

/// The CLOSED run-stop vocabulary (`HarnessRunStopReason`, `types/index.ts:5062-5119`), in the
/// reference's declaration order. Every member names a cause this harness can actually reach;
/// a consumer branches on it without a fallback arm.
pub const STOP_REASONS: [&str; 10] = [
    "caller-released",
    "user-stopped",
    "timeout",
    "turn-cap",
    "budget-exhausted",
    "api-error",
    "retries-exhausted",
    "provider-network",
    "parent-closed",
    "plugin-parked",
];

/// The RESUMABLE subset (`RESUMMABLE_RUN_STOP_REASONS`, `harness.ts:964-977`): a `stopped` row
/// whose `stopReason` is one of these may be continued by a peer's `threadSend` (W8b's gate).
/// Deliberately excluded: `user-stopped` (the host's intent), `plugin-parked` (the park belongs
/// to the plugin that took it) and an ABSENT reason (unknown is not evidence of safety).
pub const RESUMABLE_STOP_REASONS: [&str; 8] = [
    "caller-released",
    "timeout",
    "turn-cap",
    "budget-exhausted",
    "api-error",
    "retries-exhausted",
    "provider-network",
    "parent-closed",
];

/// `isResumableStopReason` (`harness.ts:981-982`): whether a `stopped` conversation may be
/// continued by a peer's message. `None` is excluded (the closed set, stated once).
#[must_use]
pub fn is_resumable_stop_reason(reason: Option<&str>) -> bool {
    reason.is_some_and(|reason| RESUMABLE_STOP_REASONS.contains(&reason))
}

/// `threadAddressOf` (`harness.ts:8493-8512`): resolve one ADDRESS to the id the roster is keyed
/// by. An id is one map hit; otherwise the text is a LABEL, matched exactly over the live records
/// (no case folding, no prefix); a label held by TWO conversations is refused rather than guessed
/// (the reference's sentence, byte-for-byte), and anything else passes through unchanged so the
/// caller's own not-found sentence names what was typed.
///
/// # Errors
///
/// The label-ambiguity refusal, verbatim.
pub fn thread_address_of(state: &SessionState, address: &str) -> Result<String, String> {
    let wanted = address.trim();

    if state.threads.contains_key(wanted) {
        return Ok(wanted.to_owned());
    }

    // A label scan over the live rows' labels (the reference's `threadAddressCandidates` map):
    // `thread_labels` is id -> label, so the inverse walk collects every id holding the name.
    let held: Vec<String> = state
        .thread_labels
        .iter()
        .filter(|(_, label)| label.as_str() == wanted)
        .map(|(id, _)| id.clone())
        .collect();

    match held.len() {
        0 => Ok(address.to_owned()),
        1 => Ok(held.into_iter().next().expect("one hit")),
        _ => {
            let mut ids = held;
            ids.sort();

            Err(format!(
                "Thread label \"{}\" is held by {} conversations in this harness ({}); address one by its id instead.",
                wanted,
                ids.len(),
                ids.join(", ")
            ))
        }
    }
}

/// `threadFamilyOf` + `familyOfCaller` (`harness.ts:9339-9470`, `:9567-9572`): THE lineage rule,
/// in the reference's five steps - the caller's own id; the ancestor chain (`ownersOf`, up the
/// `ownerThreadId` links); the descendant subtree (downward BFS, cycle-guarded by the set itself);
/// the DEFAULTS of the agents the family spans (plus a default first ADOPTED by a family thread -
/// the run-start site's first-wins owner link); and the transient reply target of the run attached
/// to the caller's conversation.
///
/// STEP 5's REPLY TARGET HAS NO CARRIER HERE: TS reads `state.run?.replyThreadId`, and this crate's
/// [`ActiveRun`](crate::store::ActiveRun) records no reply thread (the reply route is W8b's
/// `threadSend` territory). The family therefore reverts on its own terms - a stated gap, not a
/// choice.
///
/// `None` when the caller resolves to NOTHING (`familyOfCaller`'s answer for an unknown id) - the
/// roster omits `actOn` for that caller exactly like a threadless host, and the read gate reads
/// "not in your lineage". An EMPTY caller (the store's "no conversation" spelling) is also `None`:
/// the same host-view posture.
#[must_use]
pub fn thread_family(state: &SessionState, caller: &str) -> Option<Vec<String>> {
    let caller_id = if caller.is_empty() {
        return None;
    } else {
        state
            .threads
            .contains_key(caller)
            .then(|| caller.to_owned())?
    };

    let mut family: Vec<String> = vec![caller_id.clone()];
    let mut seen: Vec<String> = family.clone();

    // (2) The ancestor chain, up the owner links (`ownersOf`, `:9339-9353`): a missing owner
    // BREAKS the walk (the chain stops where the table does), exactly like the reference.
    let mut current = state
        .threads
        .get(&caller_id)
        .and_then(|thread| thread.owner_thread_id.clone());

    while let Some(owner) = current {
        if seen.contains(&owner) {
            break;
        }

        let Some(record) = state.threads.get(&owner) else {
            break;
        };

        seen.push(owner.clone());
        family.push(owner.clone());
        current = record.owner_thread_id.clone();
    }

    // (3) The descendants, walked DOWNWARD from the caller: one pass per level over the table,
    // the `family` set is the cycle guard.
    let mut frontier: Vec<String> = vec![caller_id];

    while let Some(parent) = frontier.pop() {
        for (id, record) in &state.threads {
            if record.owner_thread_id.as_deref() != Some(parent.as_str()) {
                continue;
            }

            if seen.contains(id) {
                continue;
            }

            seen.push(id.clone());
            family.push(id.clone());
            frontier.push(id.clone());
        }
    }

    // (4) The defaults of the agents this family spans, plus a default first ADOPTED by a family
    // thread (the run-start site's first-wins owner link, read from the RECORD).
    let mut agents: Vec<String> = Vec::new();

    for id in &family {
        if let Some(record) = state.threads.get(id)
            && !agents.contains(&record.agent)
        {
            agents.push(record.agent.clone());
        }
    }

    for (id, record) in &state.threads {
        if record.origin == "agent" {
            if agents.contains(&record.agent) {
                if !seen.contains(id) {
                    seen.push(id.clone());
                    family.push(id.clone());
                }

                continue;
            }

            if let Some(owner) = &record.owner_thread_id
                && seen.contains(owner)
                && !seen.contains(id)
            {
                seen.push(id.clone());
                family.push(id.clone());
            }
        }
    }

    Some(family)
}

/// One row of the roster: the detached record's wire form (`threadRecordCopy` is a spread copy,
/// `harness.ts:8485`), so every record key rides - `messages` included, `stopReason` and
/// `branchId` where written.
fn roster_row_of(record: &HarnessThreadRecord) -> Value {
    serde_json::to_value(record).unwrap_or(Value::Null)
}

/// The MODEL plane's branch rows (`branchRosterRows`, `harness.ts:9649-9653` ->
/// `threadRecordOfBranch`, `:9600+`): every ledger record whose status is `running`, in ledger
/// order, as the synthesized row the reference publishes - `origin: 'host'` (a branch is not an
/// agent default), the branch's own id as BOTH `id` and `branchId` and `invocationId`, `status`
/// `running`, the ledger position plus one as `sequence`, and the requester's conversation as
/// `ownerThreadId` when it has one.
///
/// THE `activeBranches` HALF OF THE REFERENCE'S FILTER has no separate carrier here: a ledger
/// record reaches `running` only through `push_branch_record` (born running) and leaves it only
/// through the idempotent `finish_branch_record` terminal transition, so `status == "running"` IS
/// the live-branch test in this build. Documented, not hidden.
fn branch_roster_rows(state: &SessionState) -> Vec<Value> {
    state
        .branch_records
        .iter()
        .enumerate()
        .filter(|(_, record)| record.status == crate::tools::thread_fork::BRANCH_STATUS_RUNNING)
        .map(|(index, record)| {
            let mut row = serde_json::Map::new();
            row.insert("id".into(), json!(record.branch_id));
            row.insert("agent".into(), json!(record.agent));
            row.insert("origin".into(), json!("host"));
            row.insert("branchId".into(), json!(record.branch_id));
            row.insert("status".into(), json!("running"));
            // The ledger position plus one - the SAME derived value `threadRecordOfBranch` has
            // always published (`harness.ts:9605`).
            row.insert("sequence".into(), json!(index as u64 + 1));

            if let Some(thread_id) = &record.thread_id {
                row.insert("ownerThreadId".into(), json!(thread_id));
            }

            row.insert("invocationId".into(), json!(record.branch_id));

            Value::Object(row)
        })
        .collect()
}

/// `threadRoster` (`harness.ts:8606-8633`) projected through `modelThreadRosterOf`
/// (`:8650-8677`) - the `threadList` tool's whole answer:
///
///   * `currentThreadId` — the caller's own thread, present exactly when the caller HAS one;
///   * `actOn` — the caller's family MINUS inactive rows, SORTED (the reference's default
///     lexicographic `.sort()`), absent for a caller with no thread of its own;
///   * `threads` — every non-inactive record sorted by `sequence` (creation order), with the
///     RUNNING branch rows APPENDED after them in ledger order;
///   * the model-plane strips: `epoch` off every row, and `ownerThreadId` off an `origin: 'agent'`
///     row only (F1-2: the default's adoption link is a ledger fact the model has no door for).
#[must_use]
pub fn model_thread_roster(state: &SessionState, caller: &str) -> Value {
    let family = thread_family(state, caller);

    let mut document = serde_json::Map::new();

    // `currentThreadId` rides whenever the caller HAS one (`threadRoster` spreads the parameter
    // as given - an unknown caller still sees its own echo, with `actOn` absent).
    if !caller.is_empty() {
        document.insert("currentThreadId".into(), json!(caller));
    }

    if let Some(family) = family {
        // IT19 R2: a soft-deleted row is dropped from BOTH sets - `actOn` advertises doors a
        // caller may walk, and W8b's write doors refuse an inactive target.
        let mut actable: Vec<String> = family
            .into_iter()
            .filter(|id| {
                state
                    .threads
                    .get(id)
                    .is_some_and(|record| record.inactive != Some(true))
            })
            .collect();

        // The reference's `.sort()` is the default UTF-16 lexicographic order; Rust's `String`
        // Ord is byte-lexicographic, which agrees on every address this store mints (ASCII ids
        // and `agent:<name>` defaults) - stated, not hidden.
        actable.sort();
        document.insert("actOn".into(), json!(actable));
    }

    let mut rows: Vec<(u64, Value)> = state
        .thread_ids()
        .into_iter()
        .filter_map(|id| state.threads.get(&id))
        .filter(|record| record.inactive != Some(true))
        .map(|record| (record.sequence, roster_row_of(record)))
        .collect();

    // Creation order, oldest first (the reference's `sequence` sort; ties never happen - the
    // counter is monotonic per session).
    rows.sort_by_key(|(sequence, _)| *sequence);

    let mut rows: Vec<Value> = rows.into_iter().map(|(_, row)| row).collect();
    rows.extend(branch_roster_rows(state));

    for row in &mut rows {
        let Some(object) = row.as_object_mut() else {
            continue;
        };

        // THE MODEL PLANE KEEPS THE STRIPS (W19/F1-2): the model has no epoch parameter and no
        // door for a default's adoption link, so neither token rides its page. The record and the
        // host seam keep both.
        object.remove("epoch");

        if object.get("origin").and_then(Value::as_str) == Some("agent") {
            object.remove("ownerThreadId");
        }
    }

    document.insert("threads".into(), Value::Array(rows));

    Value::Object(document)
}

/// What `threadRead`'s identity block reports (`threadRead.ts` `ThreadReadResult.thread`,
/// `:271-280`) plus the transcript the reader pages: one conversation, resolved from the live
/// roster, a retained `inactive` row, or the branch ledger.
pub struct ReadTarget {
    /// The identity block's fields, exactly the seven keys the result reports.
    pub identity: Value,
    /// The detached transcript (a branch's is the ledger's frozen clone; TS's `cloneMessages`).
    pub messages: Vec<crate::contract::HarnessMessage>,
}

/// The identity block of one record (`threadRead.ts:1247-1255`): the seven keys, the optional two
/// present only when the record carries them.
fn read_identity_of(
    id: &str,
    agent: &str,
    origin: &str,
    status: &str,
    sequence: u64,
    owner_thread_id: Option<&str>,
    label: Option<&str>,
) -> Value {
    let mut block = serde_json::Map::new();
    block.insert("id".into(), json!(id));
    block.insert("agent".into(), json!(agent));
    block.insert("origin".into(), json!(origin));
    block.insert("status".into(), json!(status));
    block.insert("sequence".into(), json!(sequence));

    if let Some(owner) = owner_thread_id {
        block.insert("ownerThreadId".into(), json!(owner));
    }

    if let Some(label) = label {
        block.insert("label".into(), json!(label));
    }

    Value::Object(block)
}

/// The read seam's resolution (`threadMessages` + `threadReadRecord`, `harness.ts:10559-10620`):
/// one address to one readable transcript, under the SAME admission test for both halves.
///
/// The order is the reference's: the live/retained roster first (an id resolves there before the
/// ledger is consulted), then the BRANCH FALLBACK (a finished fork's `branch-N` transcript, whose
/// only pointer lives in the branch ledger), then the canonical not-found sentence - one sentence
/// for "never created" and "deleted" alike (issue 0034).
///
/// THE INACTIVE GATE (`refuseUnreadableThread`, `:10530-10556`): a soft-deleted row is readable
/// only inside the lineage that released it - the caller with no thread at all (the host view) and
/// any caller whose family contains the row pass; anyone else takes the reference's sentence.
/// Inert until W8b writes `inactive`, implemented now so the writers need no door change.
///
/// # Errors
///
/// The address resolver's label-ambiguity refusal, the inactive sentence, or the canonical
/// not-found sentence.
pub fn resolve_read_target(
    state: &SessionState,
    address: &str,
    caller: &str,
) -> Result<ReadTarget, String> {
    let id = thread_address_of(state, address)?;

    if let Some(record) = state.threads.get(&id) {
        if record.inactive == Some(true) {
            let readable = caller.is_empty()
                || thread_family(state, caller).is_some_and(|family| family.contains(&id));

            if !readable {
                return Err(format!(
                    "Thread \"{}\" is inactive (deleted); its transcript is retained, but it is no longer \
                     part of this session's roster, and it is not in your lineage, so threadRead cannot \
                     answer it from a conversation (see threadList). The conversation that released it — \
                     and any conversation in that lineage — still can, and a host can always read it by id.",
                    record.id
                ));
            }
        }

        return Ok(ReadTarget {
            identity: read_identity_of(
                &record.id,
                &record.agent,
                &record.origin,
                &record.status,
                record.sequence,
                record.owner_thread_id.as_deref(),
                record.label.as_deref(),
            ),
            messages: record.messages.clone(),
        });
    }

    // B1: the branch fallback, before the not-found error (`harness.ts:10583-10585`).
    if let Some(branch) = state.branch_record_of(&id) {
        let sequence = state
            .branch_records
            .iter()
            .position(|record| record.branch_id == id)
            .map_or(0, |index| index as u64 + 1);

        return Ok(ReadTarget {
            // `threadRecordOfBranch`'s shape: origin 'host', the ledger position + 1, the
            // requester's conversation as the owner link, and NO label (the synthesized record
            // never carries one).
            identity: read_identity_of(
                &branch.branch_id,
                &branch.agent,
                "host",
                if branch.status == crate::tools::thread_fork::BRANCH_STATUS_RUNNING {
                    "running"
                } else {
                    "idle"
                },
                sequence,
                branch.thread_id.as_deref(),
                None,
            ),
            messages: branch.messages.clone(),
        });
    }

    Err(format!(
        "Thread \"{}\" is not available in this harness; it was never created, or it was deleted.",
        address
    ))
}

// ---------------------------------------------------------------------------
// W8b — THE WRITE DOORS' RUNTIME: `threadSend` delivery + the soft delete
// ---------------------------------------------------------------------------
//
// TypeScript origin, audited per gate: `postThreadMessage` (`harness.ts:8836-9209` — the ordered
// refusal chain, the attributed content `:8976-8992`, the state-aware delivery `:9082-9208`,
// `liveSiblingNoteFor` `:9025-9069`), `threadSendFor` (`:8688-8744` — the entry-side argument
// reads and the sender identity), `threadDeleteFor` + `deleteThread` + `purgeThread`
// (`:10212-10266`, `:9943-10057`, `:9878-9934`), `recordIsInactiveOwned` (`:5916-5918`),
// `capRetiredThreadRecords` (`:1022-1042`), and the branch-write guard (`:9528-9560`).
//
// THE RECEIPTS ARE THE TS SHAPES VERBATIM: `{threadId, delivered, sender, senderThreadId?, note?}`
// (`types/index.ts:5359`) and `{deleted, removedThreadIds, removedInvocationIds, removedBranchIds}`
// (`:1476-1481`). `Err` is the refusal sentence a FAILED tool result reports (TS's `HarnessError`).

/// `capRetiredThreadRecords` (`harness.ts:1022-1042`): the RETIREMENT half of the roster bound,
/// applied where a row list is PRODUCED (the durable writer, `store/mod.rs`'s `write_core_into` —
/// the reference's server writer `capThreadRecords`, `sessions.ts:4787`).
///
/// Past [`MAX_THREADS`] the OLDEST `inactive` rows retire (by `sequence` — the order the input is
/// already in, and never by the `inactive_at` wall clock, so a restored session retires the same
/// rows), until the excess is spent. An ACTIVE row is never retired, and when nothing is inactive
/// the input rides untouched — an over-cap all-active document survives to fail loudly at the
/// reader instead of silently losing transcripts. The LIVE map keeps every row: the reference's
/// cap is a producer-side filter at both call sites, not a map mutation.
#[must_use]
pub fn cap_retired_thread_records(rows: Vec<&HarnessThreadRecord>) -> Vec<&HarnessThreadRecord> {
    if rows.len() <= MAX_THREADS {
        return rows;
    }

    let mut excess = rows.len() - MAX_THREADS;
    let mut doomed: Vec<String> = Vec::new();

    for row in &rows {
        if row.inactive != Some(true) {
            continue;
        }

        doomed.push(row.id.clone());
        excess -= 1;

        if excess == 0 {
            break;
        }
    }

    if doomed.is_empty() {
        return rows;
    }

    rows.into_iter()
        .filter(|row| !doomed.contains(&row.id))
        .collect()
}

/// `inactiveThreadError` (`harness.ts:993-997`): the one sentence every AGENT-FACING write door
/// gives a soft-deleted conversation. `attempt` is the door's wire name.
fn inactive_thread_error(thread_id: &str, attempt: &str) -> String {
    format!(
        "Thread \"{thread_id}\" is inactive: it was deleted, so {attempt} cannot run in it. Its record and \
         transcript are retained and stay readable by id; start a new thread, or have a host restore it."
    )
}

/// The canonical not-found sentence (`threadStateOf`, shared with [`resolve_read_target`]'s tail):
/// one sentence for "never created" and "host-deleted" alike (issue 0034).
fn thread_not_available(thread_id: &str) -> String {
    format!(
        "Thread \"{thread_id}\" is not available in this harness; it was never created, or it was deleted."
    )
}

/// `branchDeleteRefusal` (`harness.ts:9475-9483`): the delete door's answer for a branch address —
/// it states the actual rule (a branch is not a conversation, nothing to release, and here is when
/// it does leave) instead of the false "never created" sentence.
fn branch_delete_refusal(branch: &crate::store::session::BranchRecord) -> String {
    format!(
        "Thread \"{}\" is a fork record, not a conversation: it holds no thread slot, so there is nothing \
         to release{}The branch ledger keeps only its newest {} records.",
        branch.branch_id,
        match &branch.thread_id {
            Some(owner) => format!(
                " — it goes when the conversation that forked it (\"{owner}\") is deleted. "
            ),
            None => ". ".to_owned(),
        },
        crate::tools::thread_fork::MAX_BRANCH_RECORDS
    )
}

/// `threadNotOwnedError` (`harness.ts:10205-10210`): the refusal the scoped delete door gives a
/// caller that named an address it does not own. One helper so a live thread and a branch can
/// never drift into two different sentences.
fn thread_not_owned(thread_id: &str, caller_id: &str) -> String {
    format!(
        "Thread \"{thread_id}\" is not one of the conversations \"{caller_id}\" created; threadDelete \
         releases your own descendants (see threadList) — never your current thread, an ancestor, a \
         sibling, or another agent's conversation."
    )
}

/// `ownerChainReaches` (`harness.ts:10187-10201`): whether the persistent owner chain walked UP
/// from `from_owner` reaches `caller_id`. The first link IS `from_owner` (seeding it with the
/// caller would reject the direct-parent case); the visited set is only a cycle guard.
fn owner_chain_reaches(state: &SessionState, caller_id: &str, from_owner: Option<&str>) -> bool {
    let mut seen: Vec<String> = Vec::new();
    let mut current = from_owner.map(str::to_owned);

    while let Some(id) = current {
        if seen.contains(&id) {
            break;
        }

        seen.push(id.clone());

        if id == caller_id {
            return true;
        }

        current = state
            .threads
            .get(&id)
            .and_then(|record| record.owner_thread_id.clone());
    }

    false
}

/// `defaultFamilyClauseOf` (`harness.ts:9713-9726`): the one out-of-family address the caller can
/// FIX, appended to a lineage refusal for a DEFAULT conversation target only (a non-default target
/// keeps the base sentence byte for byte). The cause is hedged (never-in-the-lineage OR left when
/// the last conversation running that agent was deleted); the remedy is unconditional.
fn default_family_clause(state: &SessionState, thread_id: &str) -> Option<String> {
    let target = state.threads.get(thread_id)?;

    if target.origin != "agent" {
        return None;
    }

    let agent = &target.agent;

    Some(format!(
        " The cause is specific: \"{thread_id}\" is agent \"{agent}\"'s default conversation, so either it \
         was never in your lineage or it left when the last of your conversations running \"{agent}\" was \
         deleted. Delegate to \"{agent}\" again — the conversation it mints re-admits this address, and \
         threadRead/threadSend reach it from then on."
    ))
}

/// `recordIsInactiveOwned` (`harness.ts:5916-5918`): whether one ledger row belongs to a
/// soft-deleted conversation. The row SURVIVES the release (readable by id, still persisted); the
/// predicate is what takes it out of the per-agent DISCOVERY surfaces (`records_for_agent`) while
/// an explicit `agentResult(id)` keeps answering it — TS's `agentResultRefusalFor` scan
/// deliberately carries NO such filter, and neither does this crate's.
pub(crate) fn record_is_inactive_owned(
    state: &SessionState,
    record: &crate::store::session::AgentInvocationRecord,
) -> bool {
    record.thread_id.as_deref().is_some_and(|thread_id| {
        state
            .threads
            .get(thread_id)
            .is_some_and(|thread| thread.inactive == Some(true))
    })
}

/// The attributed content of one delivered message (`harness.ts:8976-8992`), byte-exact: the
/// sender identity the runtime derived, the sender's thread (and BRANCH when the sender is a
/// `threadFork` branch run), then the body under a newline. A threadless sender prints no
/// parenthesis; a branch without a thread prints only the branch.
fn attributed_content(
    sender: &str,
    sender_thread: &str,
    sender_branch: Option<&str>,
    message: &str,
) -> String {
    let attribution = if sender_thread.is_empty() {
        match sender_branch {
            Some(branch_id) => format!(" (branch {branch_id})"),
            None => String::new(),
        }
    } else {
        match sender_branch {
            Some(branch_id) => format!(" (thread {sender_thread}, branch {branch_id})"),
            None => format!(" (thread {sender_thread})"),
        }
    };

    format!("from agent \"{sender}\"{attribution}:\n{message}")
}

/// `liveSiblingNoteFor` (`harness.ts:9025-9069`): the optional receipt `note`, computed for a
/// DEFAULT-conversation target only — the one address whose meaning is ambiguous. Candidates are
/// the OTHER running conversations of the target's agent that the SENDER's family reaches (a
/// threadless caller is unscoped and keeps every candidate); a candidate owned by the sender
/// wins, else the newest by `sequence`. ABSENT BY CONSTRUCTION when the addressed default IS the
/// live run making the call (`entry.record.id !== target.record.id` excludes it — the note is a
/// redirect, and there is nowhere to redirect).
///
/// DIVERGENCE, STATED: the candidate scan skips EPHEMERAL branch rows (`branch_threads`) — the
/// reference scans `threadStates`, which never holds a branch, while this crate's roster rows do.
fn live_sibling_note(
    state: &SessionState,
    target_id: &str,
    sender: &str,
    sender_thread: &str,
) -> Option<String> {
    let target = state.threads.get(target_id)?;

    if target.origin != "agent" {
        return None;
    }

    let family = thread_family(state, sender_thread);

    let candidates: Vec<&HarnessThreadRecord> = state
        .thread_ids()
        .into_iter()
        .filter_map(|id| state.threads.get(&id))
        .filter(|record| {
            record.id != target.id
                && record.agent == target.agent
                && record.status == "running"
                && !state.branch_threads.contains(&record.id)
                && family
                    .as_ref()
                    .is_none_or(|family| family.contains(&record.id))
        })
        .collect();

    if candidates.is_empty() {
        return None;
    }

    let owned_by_sender = if sender_thread.is_empty() {
        None
    } else {
        candidates
            .iter()
            .find(|record| record.owner_thread_id.as_deref() == Some(sender_thread))
            .copied()
    };

    // The newest by `sequence` (`right.sequence > left.sequence ? right : left` — the reduce keeps
    // the FIRST on a tie; `max_by` keeps the LAST, so the fold is explicit).
    let live = owned_by_sender.unwrap_or_else(|| {
        candidates.iter().skip(1).fold(
            *candidates.first().expect("non-empty"),
            |best, candidate| {
                if candidate.sequence > best.sequence {
                    *candidate
                } else {
                    best
                }
            },
        )
    });

    let _ = sender;

    Some(format!(
        "\"{target_id}\" is {}'s default conversation, and this message went there. The live {} \
         conversation is thread \"{}\"; address that id to reach the turn in flight.",
        target.agent, target.agent, live.id
    ))
}

/// Immutable inputs for one cross-thread delivery. Grouping the sender, address, and optional run
/// carrier keeps the store seam readable without changing the public thread-send DTOs.
pub struct ThreadSendRequest<'a> {
    pub session_id: &'a str,
    pub caller: &'a str,
    pub sender_agent: &'a str,
    pub branch_claim: Option<&'a crate::ports::BranchClaim>,
    pub target: &'a str,
    pub message: &'a str,
    pub run_options: Option<&'a crate::contract::RunOptions>,
}

impl SessionStore {
    /// W8b's `threadSend` delivery (`threadSendFor` + `postThreadMessage`). One lock step for the
    /// whole ordered chain: the branch-address refusal, the sender-branch write gate, the
    /// canonical not-found, the inactive refusal FIRST, the stopped refusal + the resumable lift,
    /// the lineage gate, the attributed content, and the state-aware delivery — then the receipt.
    ///
    /// THE DELIVERY MACHINERY:
    ///   * `running` (with the run's steer channel open) or `paused` → the steer path:
    ///     [`SessionStore::steer_into_thread`] carries the attributed content to the live run
    ///     (a PARKED run stays parked and consumes it as a steer — the wake releases the park's
    ///     gates, never the park itself). A closed channel (a park that outlived its run) lands
    ///     in the durable steer mailbox — the accepted-but-undelivered carrier the next run
    ///     drains at its first boundary, exactly like TS's `target.queue.push`.
    ///   * dormant (`idle`, or a `stopped` row the lift moved to `idle`) → the fire-and-forget
    ///     start: [`SessionStore::enqueue_thread_message_turn`] queues a turn on the TARGET's own
    ///     lane (single-flight holds) and the pump claims it; this call returns before the
    ///     target's first model request exists. The receipt's value is the CAPTURED `resumable`
    ///     flag — the status has already moved, so a re-read would answer `started` for the very
    ///     case `resumed` exists to name.
    ///   * THE GENERATION BUMP has no carrier here (TS's `state.generation` invalidates queued
    ///     `sendThreadInput`s; this crate's invalidation is the lane's `stop_requested` flag,
    ///     which the delete does not need to set because a terminal target claims nothing). The
    ///     queue clear below is the reference's.
    ///
    /// # Errors
    ///
    /// Any refusal in the ordered chain (the reference's sentences, verbatim), the address
    /// resolver's label-ambiguity refusal, or a start/mailbox persistence refusal.
    pub fn thread_send(
        &self,
        session_id: &str,
        caller: &str,
        sender_agent: &str,
        branch_claim: Option<&crate::ports::BranchClaim>,
        target: &str,
        message: &str,
    ) -> Result<Value, String> {
        self.thread_send_with_options(ThreadSendRequest {
            session_id,
            caller,
            sender_agent,
            branch_claim,
            target,
            message,
            run_options: None,
        })
    }

    /// Option-carrying delivery used by `ToolExecCtx::run_options`; the original method remains a
    /// compatibility wrapper for embedders that do not have a host carrier.
    pub fn thread_send_with_options(
        &self,
        request: ThreadSendRequest<'_>,
    ) -> Result<Value, String> {
        let ThreadSendRequest {
            session_id,
            caller,
            sender_agent,
            branch_claim,
            target,
            message,
            run_options,
        } = request;

        // THE SENDER IDENTITY is runtime-derived: an unresolved name is the host actor, which
        // this crate spells as the session's entry agent (`hostActor()`'s registered-brain case).
        let sender = {
            let inner = self.lock();
            let state = inner
                .session(session_id)
                .ok_or_else(|| store::session_not_found(session_id).to_string())?;

            if sender_agent.is_empty() {
                state.primary_agent()
            } else {
                sender_agent.to_owned()
            }
        };

        // THE SENDER'S BRANCH WRITE GATE (`harness.ts:8877-8882`): a branch run may not write
        // into its owner's family unless the fork opted in. Read BEFORE the target resolves —
        // a branch that may not send at all has no reason to learn which targets are stopped.
        if let Some(refusal) =
            crate::tools::thread_fork::branch_write_refusal(branch_claim, "threadSend")
        {
            return Err(refusal);
        }

        // THE ORDERED CHAIN, one guard region. The decision carries everything the delivery
        // phases need, so no state borrow outlives the lock.
        enum Delivery {
            Steer { content: String },
            Start { content: String, resumed: bool },
        }

        let (delivery, receipt_note, target_id) = {
            let mut inner = self.lock();
            let state = inner
                .session_mut(session_id)
                .ok_or_else(|| store::session_not_found(session_id).to_string())?;

            // CANONICALIZE FIRST (`harness.ts:8847`): every fact below is stated in IDS.
            let target_id = thread_address_of(state, target)?;

            // 1. A BRANCH ADDRESS IS NOT A POSTBOX (`harness.ts:8863-8875`).
            if let Some(branch) = state.branch_record_of(&target_id) {
                let still = if branch.status == crate::tools::thread_fork::BRANCH_STATUS_RUNNING {
                    " still "
                } else {
                    " "
                };
                let owner = branch
                    .thread_id
                    .as_deref()
                    .unwrap_or("its owner conversation");

                return Err(format!(
                    "Thread \"{target_id}\" is a threadFork branch, not a conversation: it has no queue \
                     and no turn to wake, so threadSend cannot post into it. It is{still}working, and its \
                     transcript is readable with threadRead by that id; the answer (including the partial \
                     of a branch that was cancelled, failed or timed out) is readable with agentResult \
                     using it as invocationId. To speak with the conversation that owns it, address \
                     \"{owner}\" (see threadList)."
                ));
            }

            // 2. The target must EXIST (`threadStateOf`).
            let Some(record) = state.threads.get(&target_id) else {
                return Err(thread_not_available(&target_id));
            };

            // 3. INACTIVE FIRST (`harness.ts:8890-8892`): `inactive` and `status` are orthogonal,
            // and queueing text behind a run that can never start again is the ordering's point.
            if record.inactive == Some(true) {
                return Err(inactive_thread_error(&target_id, "threadSend"));
            }

            // 4. THE STOPPED GATE (`harness.ts:8913-8940`): a cut-short stop is resumable, an
            // intended stop is not, and the refusal mutates nothing.
            let resumable_stop = record.status == "stopped"
                && is_resumable_stop_reason(record.stop_reason.as_deref());

            if record.status == "stopped" && !resumable_stop {
                return Err(format!(
                    "Thread \"{target_id}\" is stopped; it cannot receive messages until a host resumes \
                     or deletes it."
                ));
            }

            // 5. THE LINEAGE GATE (`harness.ts:8959-8974`): a threadless caller is unscoped (the
            // host view); an unresolved caller id is treated as unscoped too (`familyOfCaller`).
            if !caller.is_empty()
                && caller != target_id
                && thread_family(state, caller).is_some_and(|family| !family.contains(&target_id))
            {
                return Err(format!(
                    "Thread \"{target_id}\" is not one thread \"{caller}\" can address: threadSend reaches \
                     your own thread, an ancestor, one of your descendants, or a default conversation \
                     (agent:<name>) your roster lists (see threadList). The id exists — it is simply \
                     outside your lineage.{}",
                    default_family_clause(state, &target_id).unwrap_or_default()
                ));
            }

            let sender_branch = branch_claim.map(|claim| claim.branch_id.as_str());
            let content = attributed_content(&sender, caller, sender_branch, message);

            // 6. THE STATE-AWARE DECISION. A parked target queues and STAYS parked (the holder of
            // the park owns the only resume); a running target with its steer channel open takes
            // the steer. A `running` record whose channel is gone falls through to the dormant
            // start — the pair is written and cleared together, so the combination is not
            // reachable, and starting a run is the safe reading (TS's own note, `:9141-9145`).
            let run_attached = state.steer_tx.contains_key(&target_id);
            let status = record.status.clone();

            let note = live_sibling_note(state, &target_id, &sender, caller);

            let delivery = if status == "paused" || (status == "running" && run_attached) {
                Delivery::Steer { content }
            } else {
                // B4's dormant refusals (`harness.ts:9126-9136`): the caller may not START its own
                // conversation — its own thread (it is standing in that turn) or this agent's idle
                // default (a second turn of the agent that is asking).
                let own_thread = !caller.is_empty() && caller == target_id;
                let own_default = record.origin == "agent" && record.agent == sender;

                if own_thread || own_default {
                    return Err(if own_thread {
                        format!(
                            "Thread \"{target_id}\" is the conversation this message comes from; it is \
                             already running this turn, so threadSend would only queue behind it. Answer \
                             in this turn, or send to a thread you do not stand in."
                        )
                    } else {
                        format!(
                            "\"{target_id}\" is agent \"{sender}\"'s own conversation and is idle: a \
                             message into it would start a second turn of the agent that is asking. Use \
                             this turn, or address a thread you created (see threadList)."
                        )
                    });
                }

                // IT19 R5: the resumable stop IS lifted HERE, before the start — `runAgent`
                // refuses a model-driven run in a `stopped` conversation, and this call arrives
                // as a thread-bound run. The `stopReason` is NOT cleared here: the run's own
                // start (`note_run_start`) drops it, and if no run starts the marker beside an
                // `idle` status is the documented shape of "cut short".
                if resumable_stop {
                    let Some(lifted) = state.thread_mut(&target_id) else {
                        return Err(thread_not_available(&target_id));
                    };

                    lifted.status = "idle".to_owned();
                }

                Delivery::Start {
                    content,
                    resumed: resumable_stop,
                }
            };

            (delivery, note, target_id)
        };

        // THE DELIVERY, past the gate region.
        match &delivery {
            Delivery::Steer { content } => {
                let mut inner = self.lock();
                let Some(state) = inner.session_mut(session_id) else {
                    return Err(store::session_not_found(session_id).to_string());
                };

                // The live-run steer; a closed channel or the no-owner conflict degrades to the
                // durable mailbox (the accepted-but-undelivered carrier), never to a refusal —
                // TS's `target.queue.push` never fails either.
                let steered = self
                    .steer_into_thread(
                        state,
                        &target_id,
                        content,
                        None,
                        crate::events::now_millis(),
                        run_options,
                    )
                    .map_err(|error| error.to_string());

                match steered {
                    Ok(Some(_)) => {
                        // Steering is delivered to a LIVE run and is lost on restart by definition,
                        // so the audit record is a BEST-EFFORT write (`sessions.ts:6490-6494`).
                        let _ = self.save(&inner);
                    }
                    _ => {
                        // The live channel disappeared before the steer could be consumed. Preserve
                        // the exact per-submission marker on the durable mailbox path too, including
                        // the optionless entry, so the next claim cannot borrow a later snapshot.
                        crate::run_options::register_steer(
                            session_id,
                            &target_id,
                            content,
                            run_options,
                        );

                        let attributed = Self::owning_turn_of(state, &target_id)
                            .and_then(|owning| state.turns.get(&owning))
                            .and_then(|turn| turn.record.thread_id.clone())
                            .filter(|owner| owner != &target_id);

                        let record = store::steer_record(
                            ids::new_id(),
                            crate::events::now_millis(),
                            content.clone(),
                            attributed,
                            None,
                        );

                        state
                            .steer_mailbox
                            .entry(target_id.clone())
                            .or_default()
                            .push(record);
                        state.steer_active = state.steer_active.saturating_add(1);

                        // The failed live send has already restored the old owner's options. Commit
                        // that restoration together with the mailbox handoff so a restart cannot
                        // resurrect the rejected snapshot B or lose the accepted guidance.
                        self.save(&inner).map_err(|error| error.to_string())?;
                    }
                }
            }
            Delivery::Start { content, .. } => {
                // FIRE-AND-FORGET: the turn is queued on the target's own lane and the pump is
                // started (or joined) under this call's guard; nothing here awaits it. A later
                // failure is deliberately not surfaced to the sender (TS `:9160-9164`): the run
                // reports its own failure through the settle path. A save refusal unwinds the
                // queued turn inside the helper, so the sender reads the refusal and nothing was
                // queued.
                let mut inner = self.lock();
                self.enqueue_thread_message_turn(
                    &mut inner,
                    session_id,
                    &target_id,
                    content,
                    run_options.cloned(),
                )?;
            }
        }

        // THE RECEIPT (`harness.ts:9009-9018`): every field is the target plus the SENDER's own
        // identity; only `delivered` varies by state — the operation the gate region performed.
        let delivered = match &delivery {
            Delivery::Steer { .. } => "queued",
            Delivery::Start { resumed, .. } => {
                if *resumed {
                    "resumed"
                } else {
                    "started"
                }
            }
        };

        let mut receipt = serde_json::Map::new();
        receipt.insert("threadId".into(), json!(target_id));
        receipt.insert("delivered".into(), json!(delivered));
        receipt.insert("sender".into(), json!(sender));

        if !caller.is_empty() {
            receipt.insert("senderThreadId".into(), json!(caller));
        }

        if let Some(note) = receipt_note {
            receipt.insert("note".into(), json!(note));
        }

        Ok(Value::Object(receipt))
    }

    /// W8b's `threadDelete` release (`threadDeleteFor` + `deleteThread` + `purgeThread`). The
    /// ordered chain: the branch-write guard FIRST (a branch that may not delete at all is not
    /// told which targets are running), the host view for a threadless caller, the address
    /// canonicalization, the branch-address check BEFORE the thread table (a fork's id resolves
    /// for `threadRead`, so the honest refusal is the branch sentence, laundered through the
    /// owner-chain test for a scoped caller), the descendant gate, and then the shared
    /// `deleteThread` refusals — agent defaults, running targets, and the idempotent re-delete
    /// that RESTATES the first receipt.
    ///
    /// THE SOFT DELETE (`purgeThread`, `harness.ts:9878-9934`): the record and its transcript
    /// SURVIVE; `inactive` + `inactive_at` are stamped, the steer queue and mailbox clear, the
    /// ledger rows of the released conversations are HIDDEN (`record_is_inactive_owned` takes
    /// them out of `records_for_agent`, never out of the ring), the branch records of the
    /// released family are cascaded out (the one genuinely removed set), and the roster stops
    /// naming every released row.
    ///
    /// # Errors
    ///
    /// Any refusal in the ordered chain, the address resolver's label-ambiguity refusal, or the
    /// commit's persistence refusal (the prior state is restored under the same guard).
    pub fn thread_delete(
        &self,
        session_id: &str,
        caller: &str,
        target: &str,
        branch_claim: Option<&crate::ports::BranchClaim>,
    ) -> Result<Value, String> {
        // THE BRANCH-WRITE GUARD (`harness.ts:10222-10227`): first, because a branch that may not
        // delete at all should not be told which of its targets are running.
        if let Some(refusal) =
            crate::tools::thread_fork::branch_write_refusal(branch_claim, "threadDelete")
        {
            return Err(refusal);
        }

        let mut inner = self.lock();
        let state = inner
            .session_mut(session_id)
            .ok_or_else(|| store::session_not_found(session_id).to_string())?;

        // Resolve the target and capture the complete family BEFORE mutation. The host view may
        // release any terminal conversation; scoped callers still pass through the lineage gate.
        let (target_id, family) = if caller.is_empty() {
            let target_id = thread_address_of(state, target)?;
            let family = delete_family(state, &target_id);
            (target_id, family)
        } else {
            // Canonicalize once, up front (`harness.ts:10234`): the branch ledger, the owner-chain
            // walk and every sentence below work in ids.
            let target_id = thread_address_of(state, target)?;

            // The branch check BEFORE the thread table (`harness.ts:10243-10253`): the door still
            // refuses, but with the truthful branch sentence — and the descendant gate is NOT
            // laundered away by the branch ledger (a caller that does not own the fork's requester
            // still gets the lineage refusal).
            if let Some(branch) = state.branch_record_of(&target_id) {
                if !owner_chain_reaches(state, caller, branch.thread_id.as_deref()) {
                    return Err(thread_not_owned(&target_id, caller));
                }

                return Err(branch_delete_refusal(branch));
            }

            let record = state
                .threads
                .get(&target_id)
                .ok_or_else(|| thread_not_available(&target_id))?;
            let caller_record = state
                .threads
                .get(caller)
                .ok_or_else(|| thread_not_available(caller))?;

            // THE DESCENDANT GATE (`harness.ts:10258-10263`): the target's persistent owner chain
            // must reach the caller — its own thread, an ancestor, a sibling and another agent's
            // conversation are all refused with the reason.
            if !owner_chain_reaches(state, caller, record.owner_thread_id.as_deref()) {
                return Err(thread_not_owned(&target_id, caller_record.id.as_str()));
            }

            let family = delete_family(state, &target_id);
            (target_id, family)
        };

        let before = state.durable_record();
        let previous_lanes = state.lanes.clone();
        let previous_steer_tx = state.steer_tx.clone();
        let previous_branch_records = state.branch_records.clone();
        let previous_branch_threads = state.branch_threads.clone();
        let receipt = delete_thread(state, &target_id)?;

        // The model door is synchronous, but its write is still durable before cleanup is
        // scheduled. A failed save rolls back the mutation and leaves every instance alive.
        if let Err(error) = self.save(&inner) {
            if let Some(state) = inner.sessions.get_mut(session_id) {
                state.lanes = previous_lanes.clone();
                state.steer_tx = previous_steer_tx.clone();
            }
            self.rollback_state(&mut inner, session_id, &before);
            if let Some(state) = inner.sessions.get_mut(session_id) {
                state.lanes = previous_lanes;
                state.steer_tx = previous_steer_tx;
                state.branch_records = previous_branch_records;
                state.branch_threads = previous_branch_threads;
            }
            return Err(error.message);
        }

        let deleted_thread_ids = collect_deleted_thread_ids(&family, &target_id, &receipt);
        drop(inner);
        self.schedule_background_instance_disposal(session_id, deleted_thread_ids);

        Ok(receipt)
    }
}

/// The shared `deleteThread` (`harness.ts:9943-10057`): both doors release exactly the same set.
/// The caller's scoping already happened (or the caller is the host); everything below is the
/// unscoped release.
fn delete_thread(state: &mut SessionState, thread_id: &str) -> Result<Value, String> {
    // The model door retains its historical branch purge. REST opts into retained branch rows so
    // the same soft-delete transaction can preserve their transcripts and turns as well.
    delete_thread_with_options(state, thread_id, false)
}

/// The shared soft-delete mutation. `retain_branches` is the REST distinction: branch ledger
/// entries still leave, but their ephemeral roster rows become inactive instead of being detached.
fn delete_thread_with_options(
    state: &mut SessionState,
    thread_id: &str,
    retain_branches: bool,
) -> Result<Value, String> {
    // A BRANCH address is a refusal, not a delete (the host path's first gate).
    if let Some(branch) = state.branch_record_of(thread_id) {
        return Err(branch_delete_refusal(branch));
    }

    let id = thread_address_of(state, thread_id)?;

    let Some(record) = state.threads.get(&id) else {
        // A legacy hard-detach removed the row but left its turn records. Those turns are still a
        // real deletion target: retire the orphan family through the same ledger rather than
        // reporting a false 404 and letting the rows reappear on every restore.
        if orphan_has_turns(state, &id) {
            return delete_orphan_thread(state, &id, retain_branches);
        }

        return Err(thread_not_available(&id));
    };

    // Agent defaults are permanent (`harness.ts:9968-9972`). The model door rejects every
    // agent-origin row; REST still accepts an ordinal row created through the store (the historical
    // route's host projection normally supplies `host`), while the actual `agent:<name>` default is
    // always permanent.
    let default_agent = record.origin == "agent" && id == format!("agent:{}", record.agent);
    if record.origin == "agent" && (!retain_branches || default_agent) {
        return Err(format!(
            "Thread \"{id}\" is the agent's own conversation and cannot be deleted; use reset() to \
             clear the session."
        ));
    }

    // A RUNNING target is refused (`harness.ts:9974-9976`) — the record's status OR a live lane.
    let run_attached = state
        .lanes
        .get(&id)
        .is_some_and(|lane| lane.active_turn.is_some())
        || state.active.iter().any(|run| run.thread_id == id);

    if record.status == "running" || run_attached {
        return Err(format!(
            "Thread \"{id}\" is running; stop it before deleting it."
        ));
    }

    // THE IDEMPOTENT RE-DELETE (`harness.ts:9978-10062`): nothing mutates — no re-mark, no
    // refreshed `inactive_at`, and the two sets that describe RETAINED-but-hidden state are
    // restated in FULL (a hidden conversation is still hidden, which is the fact a retry
    // reports); `removedBranchIds` is the one set that means "newly by this call", so an empty
    // array there is a true statement.
    if record.inactive == Some(true) {
        let mut released_ids: Vec<String> = vec![id.clone()];
        let mut family: Vec<String> = vec![id.clone()];
        let mut pending: Vec<String> = vec![id.clone()];

        while let Some(current) = pending.pop() {
            for candidate in state.thread_ids() {
                if candidate == current {
                    continue;
                }

                let owned = state.threads.get(&candidate).is_some_and(|thread| {
                    thread.owner_thread_id.as_deref() == Some(current.as_str())
                });

                if !owned || released_ids.contains(&candidate) {
                    continue;
                }

                released_ids.push(candidate.clone());
                family.push(candidate.clone());
                pending.push(candidate);
            }
        }

        let mut still_hidden: Vec<String> = Vec::new();

        for invocation in &state.agent_results {
            match invocation.thread_id.as_deref() {
                None => {
                    // The owner's most recent run can predate the `threadId` field; it is matched
                    // by the record's own back-pointer, exactly like the first release did.
                    let back_pointer = state
                        .threads
                        .get(&id)
                        .and_then(|thread| thread.invocation_id.clone());

                    if back_pointer.is_some_and(|pointer| pointer == invocation.invocation_id) {
                        still_hidden.push(invocation.invocation_id.clone());
                    }
                }
                Some(owner) => {
                    if !released_ids.contains(&owner.to_owned()) {
                        continue;
                    }

                    // Only a row whose OWNING conversation is released is hidden — the shared
                    // predicate `agentManage` uses. A child created after the release is active,
                    // so its rows are still listed and must not be claimed by this receipt.
                    if !record_is_inactive_owned(state, invocation) {
                        continue;
                    }

                    still_hidden.push(invocation.invocation_id.clone());
                }
            }
        }

        // The thread set is the family that is ACTUALLY hidden, in the first receipt's order
        // (`thread_ids()` is creation order, the same order the first walk scanned).
        let removed_thread_ids: Vec<String> = family
            .into_iter()
            .filter(|candidate| {
                state
                    .threads
                    .get(candidate)
                    .is_some_and(|thread| thread.inactive == Some(true))
            })
            .collect();

        return Ok(delete_receipt(
            &id,
            removed_thread_ids,
            still_hidden,
            Vec::new(),
        ));
    }

    // A linked child cannot outlive the conversation that owns it: collect EVERY descendant
    // first and refuse the whole delete if any of them is running, so a partial removal is
    // impossible (`harness.ts:10064-10091`). EPHEMERAL branch rows are NOT descendants here —
    // the reference's descendant walk never sees them (branch records are a separate ledger);
    // this crate's roster carries them, so the walk skips `branch_threads` and the branch
    // cascade below owns them.
    let mut descendants: Vec<String> = Vec::new();
    let mut seen: Vec<String> = vec![id.clone()];
    let mut pending: Vec<String> = vec![id.clone()];

    while let Some(current) = pending.pop() {
        for candidate in state.thread_ids() {
            if candidate == current || seen.contains(&candidate) {
                continue;
            }

            if state.branch_threads.contains(&candidate) {
                continue;
            }

            let owned = state
                .threads
                .get(&candidate)
                .is_some_and(|thread| thread.owner_thread_id.as_deref() == Some(current.as_str()));

            if !owned {
                continue;
            }

            seen.push(candidate.clone());
            descendants.push(candidate.clone());
            pending.push(candidate);
        }
    }

    for child in &descendants {
        let child_running = state
            .threads
            .get(child)
            .is_some_and(|thread| thread.status == "running")
            || state
                .lanes
                .get(child)
                .is_some_and(|lane| lane.active_turn.is_some())
            || state.active.iter().any(|run| &run.thread_id == child);

        if child_running {
            return Err(format!(
                "Thread \"{child}\" is running; stop it before deleting \"{id}\"."
            ));
        }
    }

    // The released set: owner first, then cascade children in creation order; a conversation
    // the caller had ALREADY released is excluded from every set (no double report, no re-mark,
    // its original `inactive_at` survives).
    let mut purged: Vec<String> = vec![id.clone()];
    purged.extend(descendants.iter().cloned());

    let releasing: Vec<String> = purged
        .into_iter()
        .filter(|candidate| {
            state
                .threads
                .get(candidate)
                .is_some_and(|thread| thread.inactive != Some(true))
        })
        .collect();

    let removed_thread_ids: Vec<String> = releasing.clone();
    let mut removed_invocation_ids: Vec<String> = Vec::new();
    let mut removed_branch_ids: Vec<String> = Vec::new();
    let now = crate::events::now_millis();
    let mut dropped_turns: Vec<String> = Vec::new();

    for released in &releasing {
        // PHASE A — release the backlog through the same helper used by the orphan cleanup. The
        // turn rows remain durable; only their queue positions and steering channels are released.
        dropped_turns.extend(clear_thread_backlog(state, released));

        // PHASE B — THE MARK + THE INVALIDATION (`purgeThread`, `harness.ts:9881-9886`):
        // `inactive` + the wall clock, and the generation bump — which has no carrier here (see
        // [`SessionStore::thread_send`]'s note); a terminal target claims nothing. The owned
        // invocation set is read under the same borrow: the rows whose OWNING conversation is
        // this one, plus the record's own back-pointer run. The rows are NOT removed — they are
        // hidden (`record_is_inactive_owned`) and stay readable by id.
        let owned_invocations = {
            let Some(record) = state.threads.get_mut(released) else {
                continue;
            };

            record.inactive = Some(true);
            record.inactive_at = Some(now);

            let back_pointer = record.invocation_id.clone();

            state
                .agent_results
                .iter()
                .filter(|invocation| {
                    invocation
                        .thread_id
                        .as_deref()
                        .is_some_and(|owner| owner == released.as_str())
                        || back_pointer
                            .as_deref()
                            .is_some_and(|pointer| pointer == invocation.invocation_id.as_str())
                })
                .map(|invocation| invocation.invocation_id.clone())
                .collect::<Vec<String>>()
        };

        removed_invocation_ids.extend(owned_invocations.iter().cloned());

        // PHASE C — THE BRANCH CASCADE (M2, `harness.ts:9904-9929`): purge branches by their
        // PERSISTENT owner (`threadId`), the addressed id itself, and the invocation-id
        // predicates the reference keeps as defensive fallbacks. A purged branch cannot hold a
        // lane slot, and its EPHEMERAL roster row leaves the roster with its ledger entry —
        // `removedBranchIds` is the one set genuinely removed, because a branch is a bounded
        // audit-ledger entry, not a conversation. The detach is a whole-state call, so it runs
        // after PHASE B's record borrow has ended.
        let cascade = branch_cascade(state, released, &owned_invocations);

        if !cascade.is_empty() {
            state
                .branch_records
                .retain(|branch| !cascade.contains(&branch.branch_id));

            for branch_id in &cascade {
                if retain_branches {
                    // REST retains the branch row as an inactive audit record. Removing the
                    // ephemeral marker lets the durable writer keep its transcript shard, while
                    // the inactive roster filter hides it from every live listing.
                    if let Some(branch) = state.threads.get_mut(branch_id) {
                        branch.inactive = Some(true);
                        branch.inactive_at = Some(now);
                    }
                    state.branch_threads.remove(branch_id);
                    dropped_turns.extend(clear_thread_backlog(state, branch_id));
                    release_thread_resources(state, branch_id);
                } else {
                    // The model door's historical branch purge remains a hard detach of the
                    // ephemeral row and its ledger entry.
                    dropped_turns.extend(state.detach_thread(branch_id));
                }
                removed_branch_ids.push(branch_id.clone());
            }
        }

        // The persistent row leaves the live `thread_order`, but remains in `threads` for durability;
        // its label and idle lane no longer admit work.
        release_thread_resources(state, released);
    }

    // Keep the ids even if the retirement cap later removes a row. This is also what makes a
    // branch-only or legacy orphan deletion hide its retained turns after a restart.
    let mut ledger_ids = removed_thread_ids.clone();
    ledger_ids.extend(removed_branch_ids.iter().cloned());
    mark_inactive_ledger(state, &ledger_ids);

    // The dropped turn rows settle `cancelled`, like every other path that ends a backlog.
    for turn_id in &dropped_turns {
        if let Some(turn) = state.turn_mut(turn_id) {
            turn.record.status =
                store::turn_status_str(contract::SessionTurnStatus::Cancelled).to_owned();
            turn.record.updated_at = now;
            turn.projector.settle("cancelled", now);
        }
    }

    Ok(delete_receipt(
        &id,
        removed_thread_ids,
        removed_invocation_ids,
        removed_branch_ids,
    ))
}

/// Retires a legacy row-less family. The old REST hard-detach left exactly this shape: turns and
/// sometimes descendants/branches still name an id that no longer has a roster row. There is no
/// record to mark, so the durable inactive ledger is the deletion marker and the turns stay intact.
fn delete_orphan_thread(
    state: &mut SessionState,
    thread_id: &str,
    retain_branches: bool,
) -> Result<Value, String> {
    let family = delete_family(state, thread_id);
    let has_turns = family.iter().any(|candidate| {
        state
            .turns
            .values()
            .any(|turn| turn.record.thread_id.as_deref() == Some(candidate.as_str()))
    });

    if !has_turns {
        return Err(thread_not_available(thread_id));
    }

    // Apply the same whole-family live-work guard as the record-backed path before mutating any
    // row. Queued turns are backlog, not live work, and are cancelled below.
    for candidate in &family {
        let branch = state.branch_threads.contains(candidate)
            || state
                .branch_records
                .iter()
                .any(|record| record.branch_id == *candidate);
        let running = !branch
            && state
                .threads
                .get(candidate)
                .is_some_and(|thread| thread.status == "running")
            || state
                .lanes
                .get(candidate)
                .is_some_and(|lane| lane.active_turn.is_some())
            || state.active.iter().any(|run| &run.thread_id == candidate)
            || state.turns.values().any(|turn| {
                turn.record.thread_id.as_deref() == Some(candidate.as_str())
                    && turn.record.status == "running"
            });

        if running {
            return Err(if candidate == thread_id {
                format!("Thread \"{candidate}\" is running; stop it before deleting it.")
            } else {
                format!(
                    "Thread \"{candidate}\" is running; stop it before deleting \"{thread_id}\"."
                )
            });
        }
    }

    let now = crate::events::now_millis();
    let mut removed_thread_ids = vec![thread_id.to_owned()];
    let mut removed_invocation_ids = Vec::new();
    let mut removed_branch_ids = Vec::new();
    let mut dropped_turns = Vec::new();

    for candidate in &family {
        let branch = state.branch_threads.contains(candidate)
            || state
                .branch_records
                .iter()
                .any(|record| record.branch_id == *candidate);
        let owned_invocations = state
            .threads
            .get(candidate)
            .map(|record| {
                let back_pointer = record.invocation_id.clone();
                state
                    .agent_results
                    .iter()
                    .filter(|invocation| {
                        invocation
                            .thread_id
                            .as_deref()
                            .is_some_and(|owner| owner == candidate.as_str())
                            || back_pointer
                                .as_deref()
                                .is_some_and(|pointer| pointer == invocation.invocation_id.as_str())
                    })
                    .map(|invocation| invocation.invocation_id.clone())
                    .collect::<Vec<String>>()
            })
            .unwrap_or_default();
        removed_invocation_ids.extend(owned_invocations.iter().cloned());

        if branch {
            removed_branch_ids.push(candidate.clone());
            state
                .branch_records
                .retain(|record| record.branch_id != *candidate);

            if retain_branches {
                if let Some(record) = state.threads.get_mut(candidate) {
                    record.inactive = Some(true);
                    record.inactive_at = Some(now);
                }
                state.branch_threads.remove(candidate);
                dropped_turns.extend(clear_thread_backlog(state, candidate));
                release_thread_resources(state, candidate);
            } else {
                dropped_turns.extend(state.detach_thread(candidate));
            }
            continue;
        }

        if let Some(record) = state.threads.get_mut(candidate) {
            record.inactive = Some(true);
            record.inactive_at = Some(now);
            if candidate != thread_id {
                removed_thread_ids.push(candidate.clone());
            }
        }
        dropped_turns.extend(clear_thread_backlog(state, candidate));
        release_thread_resources(state, candidate);
    }

    dropped_turns.sort();
    dropped_turns.dedup();
    for turn_id in &dropped_turns {
        if let Some(turn) = state.turn_mut(turn_id) {
            turn.record.status =
                store::turn_status_str(contract::SessionTurnStatus::Cancelled).to_owned();
            turn.record.updated_at = now;
            turn.projector.settle("cancelled", now);
        }
    }

    mark_inactive_ledger(state, &family);

    Ok(delete_receipt(
        thread_id,
        removed_thread_ids,
        removed_invocation_ids,
        removed_branch_ids,
    ))
}

/// The receipt document (`harness.ts:10154-10159`): `deleted` is the id the CALLER named (a
/// refusal throws, so reaching a receipt means the conversation went); the three sets always
/// ride — empty means "nothing went", not "this build does not say".
fn delete_receipt(
    deleted: &str,
    removed_thread_ids: Vec<String>,
    removed_invocation_ids: Vec<String>,
    removed_branch_ids: Vec<String>,
) -> Value {
    let mut receipt = serde_json::Map::new();
    receipt.insert("deleted".into(), json!(deleted));
    receipt.insert("removedThreadIds".into(), json!(removed_thread_ids));
    receipt.insert("removedInvocationIds".into(), json!(removed_invocation_ids));
    receipt.insert("removedBranchIds".into(), json!(removed_branch_ids));

    Value::Object(receipt)
}
