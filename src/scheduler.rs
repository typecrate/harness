//! Background task scheduler (T3) — the pure core of the board.
//!
//! TypeScript origin: `packages/underload/harness/src/engine/core/scheduler.ts` (the whole
//! file, 1-359), ported with tokio idioms. The harness uses this board to run tool calls
//! CONCURRENTLY and to keep the run open while any of them is still in flight. It is
//! deliberately small and transport-free:
//!
//!   * [`TaskScheduler::schedule`] starts the task immediately and records when it started,
//!     so the pending views can report elapsed time;
//!   * every task owns a [`CancellationToken`] linked to the calling run's parent token (the
//!     TS `AbortController` linked to the run's `AbortSignal`), so one call can be cancelled
//!     without touching its siblings and a run abort reaches all of them;
//!   * a task settles EXACTLY ONCE. [`TaskScheduler::cancel`] marks it dead and notifies the
//!     owner; a later resolution is data on a dead task — recorded for inspection, never
//!     delivered twice;
//!   * the board owns NO timer (R4). The recurring "you still have work running" heartbeat is
//!     a policy of the async-ping plugin, which drives [`TaskScheduler::wake`] on its own
//!     schedule. The board only answers "who is pending right now" and "notify them now".
//!
//! WHY NOT A THREAD PER TASK: a tool is an arbitrary closure captured by the host (file
//! access, fetch, a nested run). Concurrency here is async scheduling, not parallel CPU
//! execution — the TS file says the same (`scheduler.ts:22-26`).
//!
//! DIVERGENCES FROM THE TS ORIGINAL (documented for the integration wave):
//!   * `schedule` takes `self: &Arc<Self>` and spawns the body with `tokio::spawn`: the TS
//!     promise starts eagerly inside a closure, and the Rust body needs an owning handle to
//!     the board (for the settle removal) and a `'static` future. Calling `schedule` outside
//!     a runtime context panics in `tokio::spawn`, exactly where the TS eager start would
//!     have run.
//!   * The parent→child abort link is a watcher task selecting on the parent token against a
//!     per-task `detached` token, because tokio has no `AbortSignal` listener list. The
//!     `detached` token is cancelled on every settle path — the Rust stand-in for TS's
//!     `removeEventListener` (`scheduler.ts:183-192`), so a long run still accumulates no
//!     forwarding work per finished tool.
//!   * `error` is `unknown` in TS; here both the result and the error are stored type-erased
//!     (`Arc<dyn Any + Send + Sync>`) and read back with [`ScheduledTask::stored_result`] /
//!     [`ScheduledTask::stored_error`]. A thrown unit stays a failure: `failed` is
//!     INDEPENDENT of the error payload (`scheduler.ts:58-62`).
//!   * `wake(None)` groups pending agents from a `HashMap`, so the CROSS-AGENT call order of
//!     `on_wake` is unspecified (the TS `Map`/`Set` preserve insertion order). Per-agent
//!     delivery is unchanged: one wake per agent that HAS pending work, never a false claim.
//!   * Scope naming is deliberately NOT here: TS mints `String(++runSequence)`; the Rust
//!     scope is whatever string the owning run passes (the key type is `(String, String)`),
//!     decided by the wave that wires the board.
//!
//! Cross-references:
//!   * `crate::contract::HarnessPendingTool` — the wire view of a task (`contract.rs:991-997`)
//!   * `crate::turn` — the run loop that consumes this board (W5b-i): one board PER STORE,
//!     one SCOPE per run (the turn id), delivered through the run's delivery channel;
//!   * [`RunBoard`] below — the integration bundle (store-built board + parked-run wake
//!     registry) that `ports::TurnInput::scheduler` carries;
//!   * the async-ping plugin — the ONLY timer for the background wake (R4); it drives
//!     `wake()` and reads the pending views (wiring is W5b-ii).

use std::any::Any;
use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tokio_util::sync::CancellationToken;

use crate::contract::HarnessPendingTool;

/// A task's lifecycle (`scheduler.ts:38-43`). Only [`ScheduledTaskStatus::Pending`] appears
/// in the public pending views.
///
///   * `Pending` — running, cancelable, reported;
///   * `Completed` — settled naturally (a result OR a failure are both "finished work");
///   * `Cancelled` — released by `toolCancel`; the owner was notified, a late result is data;
///   * `Abandoned` — released by a run/board teardown; nobody is notified.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScheduledTaskStatus {
    Pending,
    Completed,
    Cancelled,
    Abandoned,
}

/// The error `schedule` returns when the board already holds this `(scope, call_id)`
/// (`scheduler.ts:173-181`). The sentence is TS's, verbatim: the board refuses to alias a
/// second task onto a key the cancel/pending views resolve by.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DuplicateToolCall {
    /// The call id that is already running in this scope.
    pub call_id: String,
}

impl fmt::Display for DuplicateToolCall {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "Tool call id \"{}\" is already running in this run; refusing to overwrite an in-flight task.",
            self.call_id
        )
    }
}

impl std::error::Error for DuplicateToolCall {}

/// The failure a task settles with when its launch was already cancelled
/// (`scheduler.ts:240-243` — TS throws `controller.signal.reason`, a DOMException
/// `AbortError`; the Rust stand-in carries the same fact and no payload).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskAborted;

impl fmt::Display for TaskAborted {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("The operation was aborted.")
    }
}

impl std::error::Error for TaskAborted {}

/// The wake hook: called once per agent that HAS pending work, on every `wake()` call
/// (`scheduler.ts:118-126`).
type WakeHook = Arc<dyn Fn(&str, &[HarnessPendingTool]) + Send + Sync>;
/// The injectable clock (`scheduler.ts:124-125`): milliseconds on a constructor-chosen
/// epoch.
type Clock = Arc<dyn Fn() -> u64 + Send + Sync>;
/// The settlement callback (`scheduler.ts:86-88`), type-erased over the task handle.
type NotifyCallback = Box<dyn FnOnce(&ScheduledTask) + Send>;

/// One task on the board: the identity the views and the cancel path key on, the token the
/// tool sees, and the guarded settlement state. The TS `ScheduledTask` record
/// (`scheduler.ts:45-73`) minus the fields this port stores type-erased.
struct TaskSlot {
    /// `${scope}\u0000${callId}` (`scheduler.ts:171`): unique within the board. Kept for
    /// diagnostics; the map keys on the tuple directly.
    id: String,
    scope: String,
    agent: String,
    call_id: String,
    name: String,
    /// The injectable clock's reading at launch. elapsed is `now - started_at_ms`.
    started_at_ms: u64,
    /// The task's own token: a targeted cancel aborts THIS and only this.
    token: CancellationToken,
    /// Cancelled on every settle path so the parent watcher drops its link
    /// (`scheduler.ts:211-213` `_detach`).
    detached: CancellationToken,
    state: Mutex<SlotState>,
}

/// The mutable settlement state, guarded per task.
struct SlotState {
    status: ScheduledTaskStatus,
    /// Type-erased natural result, recorded on a dead task too ("data on a dead task",
    /// `scheduler.ts:12-15`).
    result: Option<Arc<dyn Any + Send + Sync>>,
    /// True when the body failed. INDEPENDENT of `error`: a payload-less failure is still a
    /// failure (`scheduler.ts:58-62`).
    failed: bool,
    /// Type-erased failure payload, recorded on a dead task too.
    error: Option<Arc<dyn Any + Send + Sync>>,
    /// The settlement callback, taken exactly once (by the settle winner, by `cancel`, or by
    /// nobody when the scope is abandoned).
    notify: Option<NotifyCallback>,
}

/// The typed handle the board hands back. Cheap: one `Arc`.
#[derive(Clone)]
pub struct ScheduledTask {
    inner: Arc<TaskSlot>,
}

impl fmt::Debug for ScheduledTask {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ScheduledTask")
            .field("id", &self.inner.id)
            .field("status", &lock(&self.inner.state).status)
            .field("failed", &lock(&self.inner.state).failed)
            .finish()
    }
}

impl ScheduledTask {
    /// `${scope}\u0000${callId}` (`scheduler.ts:171`).
    #[must_use]
    pub fn id(&self) -> &str {
        &self.inner.id
    }

    /// The owning run this task was scheduled under.
    #[must_use]
    pub fn scope(&self) -> &str {
        &self.inner.scope
    }

    /// The scheduler identity (the agent) the wake views group by.
    #[must_use]
    pub fn agent(&self) -> &str {
        &self.inner.agent
    }

    #[must_use]
    pub fn call_id(&self) -> &str {
        &self.inner.call_id
    }

    #[must_use]
    pub fn name(&self) -> &str {
        &self.inner.name
    }

    /// The injectable clock's reading at launch (`scheduler.ts:53-54`).
    #[must_use]
    pub fn started_at_ms(&self) -> u64 {
        self.inner.started_at_ms
    }

    /// The task's OWN cancellation token — what the tool body observes. Aborting it (via
    /// `cancel`, the parent run, or `abandon_scope`) is observable here while the board's
    /// status is the authority.
    #[must_use]
    pub fn token(&self) -> &CancellationToken {
        &self.inner.token
    }

    #[must_use]
    pub fn status(&self) -> ScheduledTaskStatus {
        lock(&self.inner.state).status
    }

    /// True when the body failed, independently of the error payload.
    #[must_use]
    pub fn failed(&self) -> bool {
        lock(&self.inner.state).failed
    }

    /// The stored result, type-erased; `downcast_ref::<T>()` on it reads the scheduled
    /// task's own type. `None` until the body settles (or ever, for an abandoned task).
    #[must_use]
    pub fn stored_result(&self) -> Option<Arc<dyn Any + Send + Sync>> {
        lock(&self.inner.state).result.clone()
    }

    /// The stored failure payload, type-erased. `None` on a payload-less failure — which is
    /// why `failed()` is the only honest record (`scheduler.ts:58-62`).
    #[must_use]
    pub fn stored_error(&self) -> Option<Arc<dyn Any + Send + Sync>> {
        lock(&self.inner.state).error.clone()
    }
}

/// The one board a run owns (`createTaskScheduler`, `scheduler.ts:130-359`). `Mutex`-guarded
/// so a delivery handler or a tool body can reach it from any task; every public method
/// takes its locks in the board-then-slot order the settle path never inverts.
pub struct TaskScheduler {
    /// `(scope, call_id)` → slot. TS keys the same pair as one `Map` string
    /// (`scheduler.ts:132,171`).
    tasks: Mutex<HashMap<(String, String), Arc<TaskSlot>>>,
    /// Called once per agent that HAS pending work, on every `wake()` call
    /// (`scheduler.ts:118-126`). The harness routes it through its per-agent mailbox, so it
    /// is never called concurrently with a completion delivery for the same agent. There is
    /// no interval option: the board never schedules anything itself, it only wakes when
    /// asked (R4).
    on_wake: WakeHook,
    /// The clock (`scheduler.ts:124-125`): injectable so tests pin elapsed values, default
    /// to a monotonic reading at construction.
    now: Clock,
}

/// What [`TaskScheduler::new`] takes. One board per harness, so the wake callback can never
/// reach another harness's board (`scheduler.ts:128-129`).
pub struct TaskSchedulerOptions {
    /// The wake hook (required): the integration wave routes it into its mailbox/notify path.
    pub on_wake: WakeHook,
    /// Clock injection for deterministic tests (`scheduler.ts:124-125`). Defaults to a
    /// monotonic reading taken at construction.
    pub now: Option<Clock>,
}

/// The identity fields of one launch (`ScheduleSpec`, `scheduler.ts:75-89`), minus `run` and
/// `on_settled`, which are generic and ride [`TaskScheduler::schedule`]'s arguments.
#[derive(Clone, Debug)]
pub struct ScheduleSpec {
    /// Owning run id. TS mints `String(++runSequence)`; this port leaves the naming to the
    /// integrator (the wave that owns `turn.rs` decides), and the board only requires that
    /// two agents — or two concurrent runs — may legally reuse one model call id under
    /// different scopes.
    pub scope: String,
    /// The scheduler identity the pending views and wakes group by.
    pub agent: String,
    /// The model call id, unique within the scope.
    pub call_id: String,
    /// The tool name the pending views report.
    pub name: String,
    /// The calling run's token. The task's own token aborts when this does
    /// (`scheduler.ts:81-82`).
    pub parent: Option<CancellationToken>,
}

/// The default clock: milliseconds since the board was built.
fn default_clock() -> Arc<dyn Fn() -> u64 + Send + Sync> {
    let epoch = std::time::Instant::now();

    Arc::new(move || epoch.elapsed().as_millis() as u64)
}

/// Poison-tolerant lock: the board is control-plane state, and one panic inside a delivery
/// handler must not brick every later view (the crate's convention, `plugin/hooks.rs:80`).
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl TaskScheduler {
    /// Builds one board. A harness owns exactly one (`scheduler.ts:128-129`).
    #[must_use]
    pub fn new(options: TaskSchedulerOptions) -> Arc<Self> {
        Arc::new(Self {
            tasks: Mutex::new(HashMap::new()),
            on_wake: options.on_wake,
            now: options.now.unwrap_or_else(default_clock),
        })
    }

    /// Starts one task and records it (`schedule`, `scheduler.ts:170-272`).
    ///
    /// The body starts immediately (a `tokio::spawn`, so this must run inside a runtime
    /// context) and receives the task's own token: a tool sees THIS one, so a targeted
    /// cancel is observable while the run token stays shared. `on_settled` is called
    /// EXACTLY ONCE for a natural settlement or a targeted cancel — never for
    /// [`TaskScheduler::abandon_scope`] / [`TaskScheduler::dispose`], which mean "nobody
    /// wants the answer" (`scheduler.ts:86-88`).
    ///
    /// # Errors
    ///
    /// [`DuplicateToolCall`] when `(scope, call_id)` is already on the board: a second task
    /// under the same id would silently alias the first (the cancel/pending views key on
    /// it, and its late result could be attributed to the wrong call).
    pub fn schedule<T, E, F, Fut>(
        self: &Arc<Self>,
        spec: ScheduleSpec,
        run: F,
        on_settled: impl FnOnce(&ScheduledTask) + Send + 'static,
    ) -> Result<ScheduledTask, DuplicateToolCall>
    where
        T: Any + Send + Sync + 'static,
        E: Any + Send + Sync + 'static,
        F: FnOnce(CancellationToken) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Result<T, E>> + Send + 'static,
    {
        let key = (spec.scope.clone(), spec.call_id.clone());

        // Defensive uniqueness (`scheduler.ts:173-181`): the harness validates tool-call ids
        // before launching; this is the board's own guarantee for any caller.
        if lock(&self.tasks).contains_key(&key) {
            return Err(DuplicateToolCall {
                call_id: spec.call_id.clone(),
            });
        }

        let token = CancellationToken::new();

        // Forward a run-level abort into the per-call token. The watcher is dropped on
        // settle (via `detached`) so a long run with many calls does not accumulate one
        // forwarding task per finished tool (`scheduler.ts:183-192`). An ALREADY-aborted
        // parent cancels synchronously here, exactly like TS's `if (parent.aborted)` branch:
        // the body then sees a cancelled token and must not start.
        let detached = CancellationToken::new();

        if let Some(parent) = spec.parent.clone() {
            if parent.is_cancelled() {
                token.cancel();
            } else {
                let watched = token.clone();
                let watcher_detached = detached.clone();

                tokio::spawn(async move {
                    tokio::select! {
                        biased;
                        _ = watcher_detached.cancelled() => {}
                        _ = parent.cancelled() => watched.cancel(),
                    }
                });
            }
        }

        let slot = Arc::new(TaskSlot {
            id: format!("{}\u{0}{}", spec.scope, spec.call_id),
            scope: spec.scope,
            agent: spec.agent,
            call_id: spec.call_id,
            name: spec.name,
            started_at_ms: (self.now)(),
            token: token.clone(),
            detached: detached.clone(),
            state: Mutex::new(SlotState {
                status: ScheduledTaskStatus::Pending,
                result: None,
                failed: false,
                error: None,
                notify: Some(Box::new(on_settled)),
            }),
        });

        lock(&self.tasks).insert(key, Arc::clone(&slot));

        let task = ScheduledTask {
            inner: Arc::clone(&slot),
        };

        let board = Arc::clone(self);
        let body_slot = Arc::clone(&slot);

        tokio::spawn(async move {
            // A call launched into an already-aborted run must not start. The harness checks
            // this too; the board keeps that guarantee even for a future direct caller
            // (`scheduler.ts:240-243`), and the run closure is NEVER invoked.
            if body_slot.token.is_cancelled() {
                let notify = {
                    let mut state = lock(&body_slot.state);

                    state.status = ScheduledTaskStatus::Completed;
                    state.failed = true;
                    state.error = Some(Arc::new(TaskAborted));
                    state.notify.take()
                };

                settle_tail(&board, &body_slot, notify);

                return;
            }

            // The body runs to completion regardless of a cancel: a resolution that lands
            // after `cancel()` is DATA ON A DEAD TASK — kept for inspection, never notified
            // twice (`scheduler.ts:12-15, 244-268`).
            match run(body_slot.token.clone()).await {
                Ok(result) => {
                    let notify = {
                        let mut state = lock(&body_slot.state);

                        if state.status != ScheduledTaskStatus::Pending {
                            state.result = Some(Arc::new(result));

                            return;
                        }

                        // A thrown-or-not success is still COMPLETED work; `failed` stays
                        // false and the result is the payload the delivery layer reads.
                        state.status = ScheduledTaskStatus::Completed;
                        state.result = Some(Arc::new(result));
                        state.notify.take()
                    };

                    settle_tail(&board, &body_slot, notify);
                }
                Err(error) => {
                    let notify = {
                        let mut state = lock(&body_slot.state);

                        // Keep the late failure inspectable too. `failed` is the only honest
                        // record when the failure itself carries no payload.
                        state.failed = true;

                        if state.status != ScheduledTaskStatus::Pending {
                            state.error = Some(Arc::new(error));

                            return;
                        }

                        // A thrown tool is still COMPLETED work: the delivery layer turns it
                        // into a failed tool result the model can read (`scheduler.ts:264-267`).
                        state.status = ScheduledTaskStatus::Completed;
                        state.error = Some(Arc::new(error));
                        state.notify.take()
                    };

                    settle_tail(&board, &body_slot, notify);
                }
            }
        });

        Ok(task)
    }

    /// Find a pending task by scope + call id (`find`, `scheduler.ts:274-279`). Completed,
    /// cancelled and abandoned tasks are removed from the map, so a caller can never
    /// "cancel" something that already settled.
    #[must_use]
    pub fn find(&self, scope: &str, call_id: &str) -> Option<ScheduledTask> {
        let slot = lock(&self.tasks)
            .get(&(scope.to_owned(), call_id.to_owned()))
            .cloned()?;

        let is_pending = lock(&slot.state).status == ScheduledTaskStatus::Pending;

        is_pending.then_some(ScheduledTask { inner: slot })
    }

    /// Cancel one pending task (`cancel`, `scheduler.ts:281-298`).
    ///
    /// The order is the contract: mark it dead FIRST so a late resolution cannot notify,
    /// then cancel the token (a tool may throw synchronously on abort and that must not
    /// look like a natural settlement), detach the parent watcher, remove it from the views,
    /// and notify LAST so the owner sees a consistent board. A late resolution is "data on
    /// a dead task" (`scheduler.ts:12-15`).
    #[must_use]
    pub fn cancel(&self, scope: &str, call_id: &str) -> Option<ScheduledTask> {
        // The board lock is taken, the slot cloned, and the lock RELEASED before the slot
        // state is touched: the settle path inverts this order (slot, then board) and must
        // never deadlock against it.
        let slot = lock(&self.tasks)
            .get(&(scope.to_owned(), call_id.to_owned()))
            .cloned()?;
        let task = ScheduledTask {
            inner: Arc::clone(&slot),
        };

        let notify = {
            let mut state = lock(&slot.state);

            if state.status != ScheduledTaskStatus::Pending {
                return None;
            }

            state.status = ScheduledTaskStatus::Cancelled;
            state.notify.take()
        };

        if !slot.token.is_cancelled() {
            slot.token.cancel();
        }

        slot.detached.cancel();
        release(self, &slot);

        if let Some(notify) = notify {
            notify(&task);
        }

        Some(task)
    }

    /// Release every task of one run WITHOUT notifying (`abandonScope`,
    /// `scheduler.ts:300-311`): used when a run fails, rolls back, exhausts its iteration
    /// budget, or is cancelled. A synthetic result would mutate a transcript nobody will
    /// read, so `on_settled` is dropped and the bodies' late resolutions stay silent.
    pub fn abandon_scope(&self, scope: &str) {
        let slots: Vec<Arc<TaskSlot>> = lock(&self.tasks)
            .values()
            .filter(|slot| slot.scope == scope)
            .cloned()
            .collect();

        for slot in slots {
            let mut state = lock(&slot.state);

            state.status = ScheduledTaskStatus::Abandoned;
            state.notify = None;

            drop(state);

            if !slot.token.is_cancelled() {
                slot.token.cancel();
            }

            slot.detached.cancel();
            release(self, &slot);
        }
    }

    /// Teardown: every task is released (no notifications) and the board is empty
    /// (`dispose`, `scheduler.ts:313-325`). A wake after dispose is a no-op — the pending
    /// set is empty — which is what keeps a late plugin tick from waking a dead board.
    pub fn dispose(&self) {
        let slots: Vec<Arc<TaskSlot>> = lock(&self.tasks).values().cloned().collect();

        for slot in slots {
            let mut state = lock(&slot.state);

            state.status = ScheduledTaskStatus::Abandoned;
            state.notify = None;

            drop(state);

            if !slot.token.is_cancelled() {
                slot.token.cancel();
            }

            slot.detached.cancel();
        }

        lock(&self.tasks).clear();
    }

    /// The wire view of one scope's pending tasks (`pendingOfScope`, `scheduler.ts:350-351`):
    /// `toolCancel` is scoped this way so a caller can never cancel a sibling run's work.
    #[must_use]
    pub fn pending_of_scope(&self, scope: &str) -> Vec<HarnessPendingTool> {
        self.pending_view(|slot| slot.scope == scope)
    }

    /// The wire view of one agent's pending tasks (`pendingList`, `scheduler.ts:145-154`).
    /// `None` reports every agent.
    #[must_use]
    pub fn pending(&self, agent: Option<&str>) -> Vec<HarnessPendingTool> {
        self.pending_view(|slot| agent.is_none_or(|wanted| slot.agent == wanted))
    }

    /// Trigger a wake NOW (`wake`, `scheduler.ts:327-345`). `Some(agent)` narrows to one
    /// conversation's board; an unknown or drained agent changes nothing. `None` wakes every
    /// agent that has pending work right now. The pending set is read LIVE, so a wake
    /// racing a drain simply finds nothing, and an agent with nothing pending is skipped: a
    /// wake claims "you have work waiting", and a false claim would cost a model turn.
    pub fn wake(&self, agent: Option<&str>) {
        match agent {
            Some(agent) => {
                let pending = self.pending(Some(agent));

                if !pending.is_empty() {
                    (self.on_wake)(agent, &pending);
                }
            }
            None => {
                // One wake per agent WITH pending work. The cross-agent order is the map's
                // (unspecified — a documented divergence: the TS Set preserves insertion
                // order); per-agent delivery is exact.
                let agents = self.agents_with_pending_work();

                for agent in agents {
                    let pending = self.pending(Some(&agent));

                    if !pending.is_empty() {
                        (self.on_wake)(&agent, &pending);
                    }
                }
            }
        }
    }

    /// The pending slots, in launch order, projected to the wire view. The sort is
    /// `started_at_ms` (`scheduler.ts:145-154`): the map order is unspecified, so the sort
    /// is what makes the view deterministic (ties at one clock reading are unspecified).
    fn pending_view(&self, keep: impl Fn(&TaskSlot) -> bool) -> Vec<HarnessPendingTool> {
        let now = (self.now)();

        let mut slots: Vec<Arc<TaskSlot>> = lock(&self.tasks)
            .values()
            .filter(|slot| lock(&slot.state).status == ScheduledTaskStatus::Pending && keep(slot))
            .cloned()
            .collect();

        slots.sort_by_key(|slot| slot.started_at_ms);

        slots
            .into_iter()
            .map(|slot| HarnessPendingTool {
                call_id: slot.call_id.clone(),
                name: slot.name.clone(),
                // `Math.max(0, at - startedAt)` (`scheduler.ts:153`); the injected clock is
                // the only thing that can make `now` older than a launch, and it clamps.
                elapsed_ms: now.saturating_sub(slot.started_at_ms),
            })
            .collect()
    }

    /// The distinct agents with pending work, in first-seen map order.
    fn agents_with_pending_work(&self) -> Vec<String> {
        let mut agents: Vec<String> = Vec::new();

        for slot in lock(&self.tasks).values() {
            if lock(&slot.state).status != ScheduledTaskStatus::Pending {
                continue;
            }

            if !agents.contains(&slot.agent) {
                agents.push(slot.agent.clone());
            }
        }

        agents
    }
}

impl TaskScheduler {
    /// W5b-i GAP FILL (documented): the current clock reading on the board's own epoch.
    ///
    /// The delivery layer of the turn loop (`crate::turn`) classifies a settled task into a
    /// tool result, and a cancelled/failed delivery reports its span the way TS does
    /// (`deliverTask`'s `Math.max(0, Date.now() - task.startedAt)`, `harness.ts:12570`) —
    /// which needs "now" on the SAME clock the board stamped `started_at_ms` with. The
    /// pending views already read the clock internally; this exposes exactly that reading
    /// and nothing else. A board built with the default clock reads monotonic milliseconds.
    #[must_use]
    pub fn now_ms(&self) -> u64 {
        (self.now)()
    }
}

// ---------------------------------------------------------------------------
// The integration bundle (W5b-i): the parked-run wake registry + the board.
//
// WHY THIS LIVES HERE AND NOT IN THE STORE: the board's `on_wake` hook ("notify the agent
// that has pending work", `scheduler.ts:118-126`) must reach a PARKED RUN, and a run parks
// on its own `tokio::sync::Notify`. The store constructs the board once (`Store::open`),
// the run registers itself under its scheduler identity while live, and the hook is just
// "wake everyone registered under this agent". Keeping the registry beside the board
// keeps that routing inside the module that owns the wake contract, and the turn loop and
// the store see one handle (`ports::TurnInput::scheduler`).
// ---------------------------------------------------------------------------

/// The parked-run notify map: scheduler identity → the live run's notify handle.
///
/// One agent key names at most one live run in this crate (a conversation's lane is
/// single-flight, `store/turns.rs` `spawn_pump`), so one wake on a key reaches exactly
/// the run that registered it — see [`WakeRegistry::wake`] for the permit choice. A wake
/// is a NOTIFICATION, never a decision: the run re-reads the real state (board,
/// deliveries, steering) after every release.
#[derive(Default)]
pub struct WakeRegistry {
    waiters: Mutex<HashMap<String, Arc<tokio::sync::Notify>>>,
}

impl WakeRegistry {
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Registers the run parked under `agent`. A second registration under the same key
    /// REPLACES the first (two live runs of one agent cannot exist in a single-flight
    /// lane; replacing keeps the map bounded rather than accumulating).
    pub fn attach(&self, agent: &str, notify: &Arc<tokio::sync::Notify>) {
        lock(&self.waiters).insert(agent.to_owned(), Arc::clone(notify));
    }

    /// Removes `agent`'s entry only when it is STILL this notify: a late detach of a
    /// settled run must never evict the next run that attached under the same key.
    pub fn detach(&self, agent: &str, notify: &Arc<tokio::sync::Notify>) {
        let mut waiters = lock(&self.waiters);

        if waiters
            .get(agent)
            .is_some_and(|existing| Arc::ptr_eq(existing, notify))
        {
            waiters.remove(agent);
        }
    }

    /// The `on_wake` routing: wake the run registered under `agent`. An unknown or drained
    /// agent is a no-op (the board's own `wake` already skips a drained agent).
    ///
    /// `notify_one`, NOT `notify_waiters`: a lane owns at most one live run (single
    /// flight), and the one-permit form is what closes the lost-wake race — a wake that
    /// lands between the run's last state read and its `notified()` registration STORES a
    /// permit the next park consumes immediately, exactly like TS's `dirty` flag surviving
    /// the gap (`harness.ts:17375-17387`). Broadcast would drop it.
    pub fn wake(&self, agent: &str) {
        if let Some(notify) = lock(&self.waiters).get(agent) {
            notify.notify_one();
        }
    }
}

/// One store's background board: the shared [`TaskScheduler`] plus the wake registry its
/// `on_wake` hook routes through. Built once per store (`Store::open`), handed to every
/// run through [`crate::ports::TurnInput`], and scoped per run by the TURN id
/// (`format!("{}", turn_id)` — turn ids are unique, which is all TS's monotonic
/// `runSequence` counter existed to guarantee: a key no two runs collide on).
pub struct RunBoard {
    /// The shared board. `pub` so the turn loop can `schedule`/`pending_of_scope`/
    /// `abandon_scope` without an accessor hop.
    pub board: Arc<TaskScheduler>,
    wake: Arc<WakeRegistry>,
}

impl RunBoard {
    /// Builds the pair: the registry first, then the board whose `on_wake` closure holds
    /// a clone of it. No clock injection: the delivery layer reads `board.now_ms()`, and
    /// the default monotonic clock is the honest production reading.
    #[must_use]
    pub fn new() -> Arc<Self> {
        let wake = WakeRegistry::new();
        let sink = Arc::clone(&wake);

        let board = TaskScheduler::new(TaskSchedulerOptions {
            on_wake: Arc::new(move |agent, _pending| sink.wake(agent)),
            now: None,
        });

        Arc::new(Self { board, wake })
    }

    /// The wake half: attach/detach the parked run, and the external wake door (a steer
    /// routes through here — TS's `markRunDirty` releases every parked gate on a steer).
    #[must_use]
    pub fn wake(&self) -> &Arc<WakeRegistry> {
        &self.wake
    }
}

/// The settle tail shared by every settlement path: detach the parent watcher, remove the
/// slot from the views, and notify — IN THAT ORDER. "A delivery handler that reads the
/// pending list must never see the call it is delivering as still pending"
/// (`scheduler.ts:230-232`).
fn settle_tail(board: &Arc<TaskScheduler>, slot: &Arc<TaskSlot>, notify: Option<NotifyCallback>) {
    slot.detached.cancel();
    release(board, slot);

    if let Some(notify) = notify {
        notify(&ScheduledTask {
            inner: Arc::clone(slot),
        });
    }
}

/// Removes the slot from the board map, identity-checked: the entry is removed only when it
/// is still THIS slot, so a settling slot can never evict a later task that reused its key.
fn release(board: &TaskScheduler, slot: &Arc<TaskSlot>) {
    let key = (slot.scope.clone(), slot.call_id.clone());
    let mut tasks = lock(&board.tasks);

    if tasks
        .get(&key)
        .is_some_and(|existing| Arc::ptr_eq(existing, slot))
    {
        tasks.remove(&key);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use tokio::sync::oneshot;

    use super::*;

    /// One recorded `on_settled` delivery: the call it delivered, the status, and `failed`.
    type Delivery = (String, ScheduledTaskStatus, bool);

    /// The wake log: one `(agent, pending list)` entry per `on_wake` call.
    type WakeLog = Arc<Mutex<Vec<(String, Vec<HarnessPendingTool>)>>>;

    /// What the delivery handler saw of the board from INSIDE the notification.
    type Seen = Arc<Mutex<Vec<(Vec<HarnessPendingTool>, bool)>>>;

    /// A board plus its wake log and its fake clock, so a pin can assert EXACTLY which
    /// agents were woken with which pending lists, at EXACT elapsed readings.
    fn board() -> (Arc<TaskScheduler>, WakeLog, Arc<Mutex<u64>>) {
        board_with(1_000)
    }

    /// [`board`] with a chosen starting reading; the clock handle is returned so a test can
    /// move time between launches (elapsed values are then pinned exactly, R4-style).
    fn board_with(start: u64) -> (Arc<TaskScheduler>, WakeLog, Arc<Mutex<u64>>) {
        let wakes: WakeLog = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&wakes);
        let clock: Arc<Mutex<u64>> = Arc::new(Mutex::new(start));
        let reader = Arc::clone(&clock);

        (
            TaskScheduler::new(TaskSchedulerOptions {
                on_wake: Arc::new(move |agent, pending| {
                    sink.lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .push((agent.to_owned(), pending.to_vec()));
                }),
                now: Some(Arc::new(move || *lock(&reader)) as Clock),
            }),
            wakes,
            clock,
        )
    }

    /// Waits (without a timer of the board's own — R4) until a settlement lands, so every
    /// assertion below is on a settled board and exact.
    async fn settles_within<F: Fn() -> bool>(condition: F) {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while !condition() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the board settles without a timer");
    }

    fn spec(scope: &str, agent: &str, call_id: &str, name: &str) -> ScheduleSpec {
        ScheduleSpec {
            scope: scope.to_owned(),
            agent: agent.to_owned(),
            call_id: call_id.to_owned(),
            name: name.to_owned(),
            parent: None,
        }
    }

    // -------------------------------------------------------------------------
    // Settle-once, and the pending list a delivery handler reads.
    // -------------------------------------------------------------------------

    #[tokio::test]
    async fn a_task_settles_exactly_once_with_its_result() {
        let (board, _wakes, _clock) = board();
        let deliveries: Arc<Mutex<Vec<Delivery>>> = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&deliveries);

        let task = board
            .schedule(
                spec("run-1", "alpha", "call-1", "delegate"),
                |_token| async { Ok::<u32, String>(7) },
                move |task| {
                    sink.lock().unwrap_or_else(PoisonError::into_inner).push((
                        task.call_id().to_owned(),
                        task.status(),
                        task.failed(),
                    ));
                },
            )
            .expect("a fresh key schedules");

        settles_within(|| {
            deliveries
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .len()
                == 1
        })
        .await;

        assert_eq!(
            *lock(&deliveries),
            vec![("call-1".to_owned(), ScheduledTaskStatus::Completed, false)],
            "one delivery, completed and not failed"
        );
        assert_eq!(
            task.stored_result()
                .and_then(|stored| stored.downcast_ref::<u32>().copied()),
            Some(7),
            "the result is recorded on the task"
        );
        assert!(!task.failed());
        assert_eq!(
            board.pending(None),
            vec![],
            "a settled task is out of every view"
        );
        assert!(board.find("run-1", "call-1").is_none());
    }

    #[tokio::test]
    async fn the_delivered_call_is_already_out_of_the_pending_list() {
        let (board, _wakes, _clock) = board();
        // The delivery handler reads the board FROM INSIDE the notification: the pin is
        // that it never sees the call it is delivering as still pending.
        let seen: Seen = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&seen);
        let reader = Arc::clone(&board);

        board
            .schedule(
                spec("run-1", "alpha", "call-1", "delegate"),
                |_token| async { Ok::<(), String>(()) },
                move |task| {
                    sink.lock().unwrap_or_else(PoisonError::into_inner).push((
                        reader.pending(None),
                        reader.find("run-1", task.call_id()).is_some(),
                    ));
                },
            )
            .expect("a fresh key schedules");

        settles_within(|| seen.lock().unwrap_or_else(PoisonError::into_inner).len() == 1).await;

        assert_eq!(
            *lock(&seen),
            vec![(vec![], false)],
            "the pending view is empty and find answers None inside the delivery"
        );
    }

    #[tokio::test]
    async fn a_duplicate_call_id_in_one_scope_is_refused() {
        let (board, _wakes, _clock) = board();
        let (release_tx, release_rx) = oneshot::channel::<()>();
        let parked = async move {
            let _ = release_rx.await;

            Ok::<(), String>(())
        };

        let first = board.schedule(
            spec("run-1", "alpha", "call-1", "delegate"),
            move |_token| parked,
            |_| {},
        );

        assert!(first.is_ok(), "the first launch is accepted");

        // The second task under the SAME (scope, call id) would alias the first: refused.
        let duplicate = board.schedule(
            spec("run-1", "alpha", "call-1", "delegate"),
            |_token| async { Ok::<(), String>(()) },
            |_| {},
        );

        let duplicate = duplicate.expect_err("an in-flight id is refused");

        assert_eq!(
            duplicate,
            DuplicateToolCall {
                call_id: "call-1".to_owned()
            }
        );
        assert_eq!(
            duplicate.to_string(),
            "Tool call id \"call-1\" is already running in this run; refusing to \
             overwrite an in-flight task.",
            "the refusal sentence is TS's, verbatim"
        );

        // Two agents (or two concurrent runs) may legally reuse one model call id: the key
        // is the PAIR, and `run-2` is a different scope.
        let (second_release_tx, second_release_rx) = oneshot::channel::<()>();
        let second_parked = async move {
            let _ = second_release_rx.await;

            Ok::<(), String>(())
        };

        assert!(
            board
                .schedule(
                    spec("run-2", "alpha", "call-1", "delegate"),
                    move |_token| second_parked,
                    |_| {},
                )
                .is_ok(),
            "the same call id under another scope is a different task"
        );

        let _ = release_tx.send(());
        let _ = second_release_tx.send(());
    }

    // -------------------------------------------------------------------------
    // abandon_scope: release WITHOUT notifying.
    // -------------------------------------------------------------------------

    #[tokio::test]
    async fn abandon_scope_releases_without_notifying() {
        let (board, _wakes, _clock) = board();
        let deliveries: Arc<Mutex<Vec<Delivery>>> = Arc::new(Mutex::new(Vec::new()));
        // One recorder factory, one clone per task: the notify closure must own its sink
        // (it is boxed and `'static`), so each schedule gets a fresh `Arc`.
        let recorder = |deliveries: Arc<Mutex<Vec<Delivery>>>| {
            move |task: &ScheduledTask| {
                deliveries
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push((task.call_id().to_owned(), task.status(), task.failed()));
            }
        };

        let (first_tx, first_rx) = oneshot::channel::<()>();
        let first_started = Arc::new(AtomicBool::new(false));
        let first_flag = Arc::clone(&first_started);
        let first_body = async move {
            // The body signals it has STARTED (parked on the channel) before the test
            // cancels/abandons it: a body that has not been polled yet would take the
            // aborted-launch path instead of parking, and the pin would measure nothing.
            first_flag.store(true, Ordering::SeqCst);
            let _ = first_rx.await;

            Ok::<u32, String>(11)
        };
        let first = board
            .schedule(
                spec("run-1", "alpha", "call-1", "delegate"),
                move |_token| first_body,
                recorder(Arc::clone(&deliveries)),
            )
            .expect("a fresh key schedules");

        let (second_tx, second_rx) = oneshot::channel::<()>();
        let second_started = Arc::new(AtomicBool::new(false));
        let second_flag = Arc::clone(&second_started);
        let second_body = async move {
            second_flag.store(true, Ordering::SeqCst);
            let _ = second_rx.await;

            Ok::<u32, String>(22)
        };
        let second = board
            .schedule(
                spec("run-1", "beta", "call-2", "shell"),
                move |_token| second_body,
                recorder(Arc::clone(&deliveries)),
            )
            .expect("a fresh key schedules");

        settles_within(|| {
            first_started.load(Ordering::SeqCst) && second_started.load(Ordering::SeqCst)
        })
        .await;

        // A sibling run's task, untouched by the abandon below.
        let (_sibling_tx, sibling_rx) = oneshot::channel::<()>();
        let sibling_body = async move {
            let _ = sibling_rx.await;

            Ok::<(), String>(())
        };

        board
            .schedule(
                spec("run-2", "alpha", "call-9", "read"),
                move |_token| sibling_body,
                |_| {},
            )
            .expect("a fresh key schedules");

        board.abandon_scope("run-1");

        assert_eq!(
            *lock(&deliveries),
            vec![],
            "nobody wants the answer: abandon notifies no one"
        );
        assert_eq!(first.status(), ScheduledTaskStatus::Abandoned);
        assert_eq!(second.status(), ScheduledTaskStatus::Abandoned);
        assert!(first.token().is_cancelled() && second.token().is_cancelled());
        assert_eq!(board.pending_of_scope("run-1"), vec![]);
        assert_eq!(
            board.pending(None),
            vec![HarnessPendingTool {
                call_id: "call-9".to_owned(),
                name: "read".to_owned(),
                elapsed_ms: 0,
            }],
            "the sibling run's task is still pending"
        );

        // The abandoned bodies still finish: their resolutions are data on dead tasks —
        // recorded, never delivered.
        let _ = first_tx.send(());
        let _ = second_tx.send(());

        settles_within(|| first.stored_result().is_some() && second.stored_result().is_some())
            .await;

        assert_eq!(
            first
                .stored_result()
                .and_then(|stored| stored.downcast_ref::<u32>().copied()),
            Some(11)
        );
        assert_eq!(
            second
                .stored_result()
                .and_then(|stored| stored.downcast_ref::<u32>().copied()),
            Some(22)
        );
        assert_eq!(
            *lock(&deliveries),
            vec![],
            "a late resolution never resurrects the abandoned delivery"
        );
    }

    // -------------------------------------------------------------------------
    // The parent token cascade, and the already-cancelled launch.
    // -------------------------------------------------------------------------

    #[tokio::test]
    async fn a_parent_abort_cascades_into_every_child_token() {
        let (board, _wakes, _clock) = board();
        let parent = CancellationToken::new();

        let (first_tx, first_rx) = oneshot::channel::<()>();
        let first_body = async move {
            let _ = first_rx.await;

            Ok::<(), String>(())
        };
        let first = board
            .schedule(
                ScheduleSpec {
                    parent: Some(parent.clone()),
                    ..spec("run-1", "alpha", "call-1", "delegate")
                },
                move |_token| first_body,
                |_| {},
            )
            .expect("a fresh key schedules");

        let (second_tx, second_rx) = oneshot::channel::<()>();
        let second_body = async move {
            let _ = second_rx.await;

            Ok::<(), String>(())
        };
        let second = board
            .schedule(
                ScheduleSpec {
                    parent: Some(parent.clone()),
                    ..spec("run-1", "alpha", "call-2", "delegate")
                },
                move |_token| second_body,
                |_| {},
            )
            .expect("a fresh key schedules");

        parent.cancel();

        settles_within(|| first.token().is_cancelled() && second.token().is_cancelled()).await;

        // The watcher dropped its link on the way through: the cascade is done, and a
        // targeted cancel of one child leaves the sibling's token untouched by THAT call.
        assert!(first.token().is_cancelled());
        assert!(second.token().is_cancelled());

        let _ = first_tx.send(());
        let _ = second_tx.send(());
    }

    #[tokio::test]
    async fn a_launch_into_an_already_cancelled_run_never_starts() {
        let (board, _wakes, _clock) = board();
        let parent = CancellationToken::new();

        parent.cancel();

        let started = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&started);
        let deliveries: Arc<Mutex<Vec<Delivery>>> = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&deliveries);

        let task = board
            .schedule(
                ScheduleSpec {
                    parent: Some(parent),
                    ..spec("run-1", "alpha", "call-1", "delegate")
                },
                move |_token| {
                    flag.store(true, Ordering::SeqCst);

                    async { Ok::<(), String>(()) }
                },
                move |task| {
                    sink.lock().unwrap_or_else(PoisonError::into_inner).push((
                        task.call_id().to_owned(),
                        task.status(),
                        task.failed(),
                    ));
                },
            )
            .expect("a fresh key schedules");

        settles_within(|| {
            deliveries
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .len()
                == 1
        })
        .await;

        assert!(
            !started.load(Ordering::SeqCst),
            "the run closure is NEVER invoked into a cancelled run"
        );
        assert_eq!(
            *lock(&deliveries),
            vec![("call-1".to_owned(), ScheduledTaskStatus::Completed, true)],
            "a dead launch is completed work that FAILED"
        );
        assert!(task.failed());
        assert_eq!(
            task.stored_error().and_then(|stored| stored
                .downcast_ref::<TaskAborted>()
                .map(|error| error.to_string())),
            Some("The operation was aborted.".to_owned())
        );
        assert_eq!(board.pending(None), vec![]);
    }

    // -------------------------------------------------------------------------
    // The pending views: launch order and elapsed.
    // -------------------------------------------------------------------------

    #[tokio::test]
    async fn the_pending_views_sort_by_launch_and_report_elapsed() {
        let (board, _wakes, clock) = board_with(1_000);
        // Three launches at three clock readings; the bodies park so every task stays
        // pending while the views are read.
        let (_a_tx, a_rx) = oneshot::channel::<()>();
        let a_body = async move {
            let _ = a_rx.await;

            Ok::<(), String>(())
        };
        let (_b_tx, b_rx) = oneshot::channel::<()>();
        let b_body = async move {
            let _ = b_rx.await;

            Ok::<(), String>(())
        };
        let (_c_tx, c_rx) = oneshot::channel::<()>();
        let c_body = async move {
            let _ = c_rx.await;

            Ok::<(), String>(())
        };

        board
            .schedule(
                spec("run-1", "alpha", "call-a", "delegate"),
                move |_token| a_body,
                |_| {},
            )
            .expect("launches at 1000");

        *lock(&clock) = 1_050;

        board
            .schedule(
                spec("run-1", "alpha", "call-b", "shell"),
                move |_token| b_body,
                |_| {},
            )
            .expect("launches at 1050");

        *lock(&clock) = 1_200;

        board
            .schedule(
                spec("run-2", "beta", "call-c", "read"),
                move |_token| c_body,
                |_| {},
            )
            .expect("launches at 1200");

        // elapsed at now = 1_500: 500 / 450 / 300 — exact per launch reading, and the
        // launch order (a, b, c) is the sort the view pins.
        *lock(&clock) = 1_500;

        assert_eq!(
            board.pending(None),
            vec![
                HarnessPendingTool {
                    call_id: "call-a".to_owned(),
                    name: "delegate".to_owned(),
                    elapsed_ms: 500,
                },
                HarnessPendingTool {
                    call_id: "call-b".to_owned(),
                    name: "shell".to_owned(),
                    elapsed_ms: 450,
                },
                HarnessPendingTool {
                    call_id: "call-c".to_owned(),
                    name: "read".to_owned(),
                    elapsed_ms: 300,
                },
            ],
            "the whole pending list, sorted by launch, with exact elapsed"
        );
        assert_eq!(
            board.pending(Some("alpha")),
            vec![
                HarnessPendingTool {
                    call_id: "call-a".to_owned(),
                    name: "delegate".to_owned(),
                    elapsed_ms: 500,
                },
                HarnessPendingTool {
                    call_id: "call-b".to_owned(),
                    name: "shell".to_owned(),
                    elapsed_ms: 450,
                },
            ],
            "the agent view is exact"
        );
        assert_eq!(
            board.pending_of_scope("run-2"),
            vec![HarnessPendingTool {
                call_id: "call-c".to_owned(),
                name: "read".to_owned(),
                elapsed_ms: 300,
            }],
            "the scope view is exact"
        );
        assert_eq!(
            board.pending(Some("gamma")),
            vec![],
            "an unknown agent claims nothing"
        );

        // A stale clock reading clamps to zero (`Math.max(0, at - startedAt)`).
        *lock(&clock) = 900;

        assert_eq!(
            board
                .pending(Some("alpha"))
                .iter()
                .map(|entry| entry.elapsed_ms)
                .collect::<Vec<u64>>(),
            vec![0, 0],
            "elapsed never goes negative"
        );
    }

    // -------------------------------------------------------------------------
    // find / cancel: only pending, and the late resolution.
    // -------------------------------------------------------------------------

    #[tokio::test]
    async fn find_returns_only_pending_tasks() {
        let (board, _wakes, _clock) = board();
        let (release_tx, release_rx) = oneshot::channel::<()>();
        let body = async move {
            let _ = release_rx.await;

            Ok::<(), String>(())
        };

        board
            .schedule(
                spec("run-1", "alpha", "call-1", "delegate"),
                move |_token| body,
                |_| {},
            )
            .expect("a fresh key schedules");

        let found = board
            .find("run-1", "call-1")
            .expect("a pending task is findable");

        assert_eq!(found.call_id(), "call-1");
        assert_eq!(found.name(), "delegate");
        assert_eq!(found.scope(), "run-1");
        assert_eq!(found.agent(), "alpha");
        assert_eq!(found.status(), ScheduledTaskStatus::Pending);
        assert!(
            board.find("run-1", "call-9").is_none(),
            "an unknown key answers None"
        );

        let cancelled = board
            .cancel("run-1", "call-1")
            .expect("a pending task is cancelable");

        assert_eq!(cancelled.status(), ScheduledTaskStatus::Cancelled);
        assert!(
            board.find("run-1", "call-1").is_none(),
            "a cancelled task is not pending"
        );
        assert!(
            board.cancel("run-1", "call-1").is_none(),
            "cancel twice answers None"
        );

        let _ = release_tx.send(());
    }

    #[tokio::test]
    async fn a_late_resolution_after_cancel_is_data_on_a_dead_task() {
        let (board, _wakes, _clock) = board();
        let deliveries: Arc<Mutex<Vec<Delivery>>> = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&deliveries);

        let (release_tx, release_rx) = oneshot::channel::<Result<u32, String>>();
        let started = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&started);
        let body = async move {
            // The body signals it has STARTED (parked on the channel) before the cancel:
            // an unpolled body would take the aborted-launch path and the late-resolution
            // pin would measure nothing.
            flag.store(true, Ordering::SeqCst);
            release_rx.await.expect("the test releases the body")
        };
        let task = board
            .schedule(
                spec("run-1", "alpha", "call-1", "delegate"),
                move |_token| body,
                move |task| {
                    sink.lock().unwrap_or_else(PoisonError::into_inner).push((
                        task.call_id().to_owned(),
                        task.status(),
                        task.failed(),
                    ));
                },
            )
            .expect("a fresh key schedules");

        settles_within(|| started.load(Ordering::SeqCst)).await;

        let cancelled = board
            .cancel("run-1", "call-1")
            .expect("a pending task is cancelable");

        assert_eq!(cancelled.status(), ScheduledTaskStatus::Cancelled);
        assert!(task.token().is_cancelled());
        assert!(board.pending(None).is_empty());

        settles_within(|| {
            deliveries
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .len()
                == 1
        })
        .await;

        // The body resolves LATE, after the cancel: the result is recorded on the dead
        // task and the delivery is never repeated.
        let _ = release_tx.send(Ok(7));

        settles_within(|| task.stored_result().is_some()).await;

        assert_eq!(
            task.stored_result()
                .and_then(|stored| stored.downcast_ref::<u32>().copied()),
            Some(7),
            "the late result is kept for inspection"
        );
        assert_eq!(
            task.status(),
            ScheduledTaskStatus::Cancelled,
            "the status stays dead"
        );
        assert_eq!(
            *lock(&deliveries),
            vec![("call-1".to_owned(), ScheduledTaskStatus::Cancelled, false)],
            "exactly one notification, the cancel's"
        );

        // The failure leg too: a late failure sets `failed` and records the payload, and
        // still never notifies.
        let (failure_tx, failure_rx) = oneshot::channel::<Result<(), String>>();
        let failure_started = Arc::new(AtomicBool::new(false));
        let failure_flag = Arc::clone(&failure_started);
        let failure_body = async move {
            failure_flag.store(true, Ordering::SeqCst);
            failure_rx.await.expect("the test releases the body")
        };
        let failed_sink = Arc::clone(&deliveries);
        let failed_task = board
            .schedule(
                spec("run-1", "alpha", "call-2", "shell"),
                move |_token| failure_body,
                move |task| {
                    failed_sink
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .push((task.call_id().to_owned(), task.status(), task.failed()));
                },
            )
            .expect("a fresh key schedules");

        settles_within(|| failure_started.load(Ordering::SeqCst)).await;
        board.cancel("run-1", "call-2").expect("cancelable");
        let _ = failure_tx.send(Err("late failure".to_owned()));

        settles_within(|| failed_task.stored_error().is_some()).await;

        assert!(failed_task.failed(), "a thrown unit is still a failure");
        assert_eq!(
            failed_task
                .stored_error()
                .and_then(|stored| stored.downcast_ref::<String>().cloned()),
            Some("late failure".to_owned())
        );
        assert_eq!(failed_task.status(), ScheduledTaskStatus::Cancelled);
        assert_eq!(
            *lock(&deliveries),
            vec![
                ("call-1".to_owned(), ScheduledTaskStatus::Cancelled, false),
                ("call-2".to_owned(), ScheduledTaskStatus::Cancelled, false),
            ],
            "the late failure is silent"
        );
    }

    // -------------------------------------------------------------------------
    // The wake hook.
    // -------------------------------------------------------------------------

    #[tokio::test]
    async fn wake_claims_only_agents_that_have_pending_work() {
        let (board, wakes, _clock) = board();
        let (release_tx, release_rx) = oneshot::channel::<()>();
        let body = async move {
            let _ = release_rx.await;

            Ok::<(), String>(())
        };

        board
            .schedule(
                spec("run-1", "alpha", "call-1", "delegate"),
                move |_token| body,
                |_| {},
            )
            .expect("a fresh key schedules");

        board.wake(None);

        assert_eq!(
            *lock(&wakes),
            vec![(
                "alpha".to_owned(),
                vec![HarnessPendingTool {
                    call_id: "call-1".to_owned(),
                    name: "delegate".to_owned(),
                    elapsed_ms: 0,
                }]
            )],
            "one wake, for the one agent with work, with its exact pending list"
        );

        // A narrowed wake for an agent with nothing pending is a NO-OP: a false claim
        // would cost that agent a model turn.
        board.wake(Some("beta"));

        assert_eq!(lock(&wakes).len(), 1, "an empty agent is never woken");

        // Once the work drains, a board-wide wake claims nothing either.
        let _ = release_tx.send(());

        settles_within(|| board.pending(None).is_empty()).await;
        board.wake(None);

        assert_eq!(lock(&wakes).len(), 1, "a drained board wakes nobody");
    }
}
